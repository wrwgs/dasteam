# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Two-phase crash-safe attempt runner (`_run` + `_gate`) with portable nice, timeout, and containment."""

from __future__ import annotations

import errno
import json
import math
import os
import re
import resource
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from ..adapters.base import without_agent_identity
from ..config import CREDENTIAL_ENV, SECRET_WORDS
from ..platform.containment import (
    ContainmentBackend,
    apply_process_nice,
    backend_for_unit,
    disable_transparent_hugepages,
)
from ..platform.metrics import add_run_delay, mapped_file_sample, memory_sum_words, ru_maxrss_gib
from ..platform.process import started as process_started
from ..util import atomic_write_text, host_name, now_ts
from . import archive, checkouts, gittree, results, rewrite, source
from .scheduler import KEYS_GONE_EXIT, TIMEOUT_EXIT, TREE_REWRITE_EXIT, TREE_UNUSABLE_EXIT
from .speed import AttemptTimeout

# The variables the queue sets for one shard (the dispatcher's `_build_shard_env`, a worker's
# `shard_env`, the submitter here). They describe that shard alone: a shard never inherits them
# from the process that runs the queue, which may itself run in a shard (a dispatcher under test
# in a queued suite) and would otherwise hand its own job, token or worker name down.
SHARD_ENV = (
    "QUEUE_ID", "QUEUE_SHARD", "QUEUE_ATTEMPT", "QUEUE_JOBS", "QUEUE_TOKEN", "QUEUE_OUT", "QUEUE_WORKER",
    "QUEUE_WHO", "VQ_ID", "VQ_SHARD", "VQ_JOBS", "VQ_OUT", source.SNAPSHOT_ENV, source.SNAPSHOT_BASE_ENV,
)


# How often the runner reads the waits of a unit's threads for a core (`add_run_delay`).
RUN_DELAY_EVERY_S = 1.0


def secret_env(names: Iterable[str], drop: Iterable[str], keep: Iterable[str]) -> set[str]:
    """Which of the variables `names` hold the host's secrets, by name alone: dasteam's own
    credentials, always, and those with a word of `drop` (`[machine] drop_env`) among the
    `_`-separated words of the name, plural or not, in either case, but not those named in `keep` (`pass_env`)."""
    words = "|".join(re.escape(w) for w in drop)
    secret = re.compile(rf"(?:^|_)(?:{words})S?(?:_|$)", re.IGNORECASE) if words else None
    kept, own = set(keep), {*CREDENTIAL_ENV, gittree.GIT_TOKEN_ENV}
    return {n for n in names if n in own or (secret is not None and n not in kept and secret.search(n))}


def inherited_env(host_env: Mapping[str, str], spec: dict[str, Any]) -> dict[str, str]:
    """What a shard's command, a pack and a fetch keep of the environment of the worker that runs
    them: not the agent session that started it, not the queue's per-shard variables
    (`SHARD_ENV`), not the worker's secrets (`secret_env`, by the spec's `drop_env` and
    `pass_env`), and none of the project's variables its submitter did not have (the spec's
    `unset_env`, from `QueueGraph.carry_project_env`): a host's own value of one of those never
    reaches the job. The spec's `env` is applied on top of this, whatever its names."""
    drop = spec.get("drop_env")
    unset = {str(k) for k in spec.get("unset_env") or []}
    unset |= secret_env(host_env, SECRET_WORDS if drop is None else drop, spec.get("pass_env") or [])
    return {k: v for k, v in without_agent_identity(host_env).items() if k not in SHARD_ENV and k not in unset}


class RunSeries:
    """A run's resource use over time, in at most `cap` slots of `interval_s` seconds each.

    A slot holds the largest memory sampled in it and the CPU seconds used in it (a sample's CPU
    since the one before is spread evenly over that time). When the run outgrows `cap` slots,
    adjacent pairs merge (memory: max, CPU: summed, i.e. their mean in cores) and the interval
    doubles, so a run of any length takes between `cap / 2` and `cap` slots. A slot no sample
    fell in (the sampler stalled) takes the memory of the sample that ends the gap.
    """

    def __init__(self, interval_s: float = 1.0, cap: int = 240) -> None:
        if interval_s <= 0 or cap < 2:
            raise ValueError("RunSeries needs interval_s > 0 and cap >= 2")
        self.interval_s = float(interval_s)
        self.cap = int(cap)
        self._mem: list[float] = []
        self._cpu: list[float] = []  # CPU seconds used in each slot
        self._last_t = 0.0  # time of the last sample, seconds since the run started
        self._last_cpu_s = 0.0
        self._last_pid_cpu_s: dict[int, float] | None = None

    def add(self, t: float, mem_gib: float, cpu_s: float, pid_cpu_s: dict[int, float] | None = None) -> None:
        """One sample `t` seconds into the run: private memory and cumulative CPU seconds of the
        unit. With per-process CPU (`pid_cpu_s`) a process that exits does not hide the CPU the
        others used since the last sample; without it, a drop of the total counts as no CPU."""
        t = max(t, self._last_t)
        if pid_cpu_s is not None and self._last_pid_cpu_s is not None:
            used = sum(max(0.0, c - self._last_pid_cpu_s.get(p, 0.0)) for p, c in pid_cpu_s.items())
        else:
            used = max(0.0, cpu_s - self._last_cpu_s)
        slot = int(t // self.interval_s)
        while slot >= self.cap:
            self._merge()
            slot = int(t // self.interval_s)
        while len(self._mem) <= slot:
            self._mem.append(mem_gib)
            self._cpu.append(0.0)
        self._mem[slot] = max(self._mem[slot], mem_gib)
        self._spread_cpu(self._last_t, t, used)
        self._last_t = t
        self._last_cpu_s = cpu_s
        self._last_pid_cpu_s = pid_cpu_s

    def _spread_cpu(self, t0: float, t1: float, used: float) -> None:
        if used <= 0.0:
            return
        if t1 <= t0:
            self._cpu[int(t1 // self.interval_s)] += used
            return
        rate = used / (t1 - t0)
        slot = int(t0 // self.interval_s)
        while True:
            end = min(t1, (slot + 1) * self.interval_s)
            self._cpu[slot] += rate * (end - max(t0, slot * self.interval_s))
            if end >= t1:
                break
            slot += 1

    def _merge(self) -> None:
        self._mem = [max(self._mem[i : i + 2]) for i in range(0, len(self._mem), 2)]
        self._cpu = [sum(self._cpu[i : i + 2]) for i in range(0, len(self._cpu), 2)]
        self.interval_s *= 2.0

    def to_json(self) -> dict[str, Any] | None:
        """`{"interval_s", "mem_gib", "cpu_cores"}`, rounded; the last slot may be partial (its
        CPU is averaged over the part sampled). None without a sample."""
        if not self._mem:
            return None
        n = len(self._mem)
        last_len = self._last_t - (n - 1) * self.interval_s
        cores = [c / self.interval_s for c in self._cpu[:-1]]
        cores.append(self._cpu[-1] / last_len if last_len > 0 else 0.0)
        return {
            "interval_s": round(self.interval_s, 3),
            "mem_gib": [round(m, 3) for m in self._mem],
            "cpu_cores": [round(c, 3) for c in cores],
        }


def _backend_from_unit(unit: dict[str, Any]) -> ContainmentBackend:
    return backend_for_unit(unit)


def _substitute_jobs(cmd: list[str] | str, cores: int) -> list[str]:
    if isinstance(cmd, str):
        rendered = cmd.replace("{jobs}", str(cores))
        return ["bash", "-c", rendered]
    return [c.replace("{jobs}", str(cores)) for c in cmd]


def run_gate(argv: list[str]) -> int:
    """Wait for 1-byte release signal on fd 3 (or stdin), apply nice/cgroup/THP, then exec target command."""
    if len(argv) < 2:
        return 64
    spec_path = Path(argv[0])
    spec = json.loads(spec_path.read_text(encoding="utf-8"))

    # Wait for parent to durably record claim before running user code
    gate_byte = os.read(0, 1)
    if gate_byte != b"g":
        return 125

    # Redirect stdin to /dev/null for the real command
    devnull = os.open(os.devnull, os.O_RDONLY)
    os.dup2(devnull, 0)
    os.close(devnull)

    apply_process_nice(int(spec.get("nice", 12)))
    unit = spec.get("unit") or {}
    backend = _backend_from_unit(unit)
    backend.attach_current_process(unit)
    # The shard and everything it starts run without transparent huge pages: Lean's allocator
    # asks for huge pages on its arenas, and the kernel's synchronous compaction for them (which
    # mostly fails) cost the shard kernel time. The flag survives the exec below and is inherited
    # by the shard's children. A failure is reported once in the shard's log and the shard runs.
    thp_err = disable_transparent_hugepages()
    if thp_err is not None:
        print(f"dasteam thp: cannot disable transparent huge pages: {thp_err}", flush=True)

    tree = spec.get("tree")
    claim_path = Path(spec["claim_path"])
    try:
        claim_data = json.loads(claim_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        # `run_gate` is also exercised directly, without a parent runner's claim. A normal
        # `run_attempt` always creates it before opening the gate.
        claim_data = None

    tree_prep_record = None
    source_tree = None
    withhold: list[str] = []
    tree_ident = None
    if tree:
        # The parent's preparation deadline starts before the gated child. Use its start for
        # duration accounting too, so process startup and gate delay cannot hide preparation time.
        prep_start = (float(claim_data["start_mono"]) if claim_data is not None and "start_mono" in claim_data
                      else time.monotonic())
        prep_started_at = (float(claim_data["started_at"]) if claim_data is not None and "started_at" in claim_data
                           else now_ts())
        prep_path = Path(str(spec["receipt_path"]) + ".tree-prep")
        # A shard of a job placed on this worker runs in a checkout of its commit (`checkouts`),
        # the checkout root mapped into the run. Until a shard of the job has finished in it, a
        # shard leases and prepares it; after that it must be the checkout its job's shards ran in.
        try:
            got = _checkout_run(tree, spec)
        except checkouts.KeysGone as e:
            # The outputs another job's build left here are gone: they are built here instead.
            print(f"dasteam tree: {e}", flush=True)
            atomic_write_text(prep_path, json.dumps({"duration_s": round(time.monotonic() - prep_start, 3),
                              "file_count": None, "reason": str(e), "ok": False}))
            return KEYS_GONE_EXIT
        except rewrite.RewriteError as e:
            # A path into the workspace survives the rewrite on every worker: fail the shard with
            # the real reason instead of marking the host's checkout unusable.
            print(f"dasteam tree: cannot rewrite run spec for a checkout of {(tree.get('source') or {}).get('commit')}: {e}",
                  flush=True)
            atomic_write_text(prep_path, json.dumps({"duration_s": round(time.monotonic() - prep_start, 3),
                              "file_count": None, "reason": str(e), "ok": False}))
            return TREE_REWRITE_EXIT
        if isinstance(got, str):
            print(f"dasteam tree: cannot use a checkout of {(tree.get('source') or {}).get('commit')}: {got}",
                  flush=True)
            atomic_write_text(prep_path, json.dumps({"duration_s": round(time.monotonic() - prep_start, 3),
                              "file_count": None, "reason": got, "ok": False}))
            return TREE_UNUSABLE_EXIT
        spec, rec, how = got
        spent: dict[str, float] = rec["spent"]
        tree_ident = rec.get("ident")
        withhold = rec.get("withhold") or []
        wb = spec.get("writes_back")
        why = _checkout_before(tree, spec, wb, rec["path"], spent) if isinstance(wb, dict) else None
        if why is not None:
            print(f"dasteam tree: cannot bring the results before {spec.get('shard_id')} into "
                  f"{rec['path']}: {why}", flush=True)
            atomic_write_text(prep_path, json.dumps({"duration_s": round(time.monotonic() - prep_start, 3),
                              "file_count": None, "reason": why, "ok": False}))
            return TREE_UNUSABLE_EXIT
        source_tree = rewrite.source_tree_id(rec.get("source_tree"))
        print(f"dasteam tree: {rec.get('path') or tree['path']} snapshot {rec['snapshot']} {how}", flush=True)
        tree_prep_record = {"duration_s": round(time.monotonic() - prep_start, 3),
                            "started_at": round(prep_started_at, 3), "ended_at": round(now_ts(), 3),
                            "file_count": rec.get("file_count"), "action": how, "ok": True,
                            "snapshot_bytes": rec.get("snapshot_bytes"), "source_bytes_copied": 0,
                            "path": rec["path"], "snapshot": rec["snapshot"],
                            # Of its duration (`CheckoutPool.spent`); a step it did not take is absent.
                            **{k: round(v, 3) for k, v in sorted(spent.items()) if v >= 0.001}}

    # The source identity of the tree it runs in, for archive transfer (`archive`, `gittree`): a
    # checkout's is its job's commit tree (the same Git tree of the whole workspace, taken at
    # submit); the workspace's is as it is now. Recorded beside the receipt (`run_attempt`).
    ident: str | None = None
    if spec.get("source_identity"):
        if tree:
            ident = tree_ident if isinstance(tree_ident, str) and tree_ident else None
        else:  # with the job's second repositories (`source_repositories`) as they are now
            ident, why = gittree.identity(str(spec.get("source_root") or spec.get("cwd") or os.getcwd()))
            parts: dict[str, str | None] = {}
            for name, root in sorted((spec.get("source_repositories") or {}).items()):
                parts[name], more = gittree.identity(str(root))
                why = why or (f"repository {name}: {more}" if more else None)
            ident = gittree.joined_identity(ident, parts)
            if ident is None:
                print(f"dasteam archive: no source identity: {why}", flush=True)
        atomic_write_text(Path(str(spec["receipt_path"]) + ".source"), json.dumps({"ident": ident}))
    if spec.get("output_paths") is not None:  # a build's outputs where it runs, measured at its end
        atomic_write_text(Path(str(spec["receipt_path"]) + ".outputs"), json.dumps(
            [os.path.join(str(spec.get("cwd") or os.getcwd()), str(p)) for p in spec["output_paths"]]))

    cwd = spec.get("cwd") or os.getcwd()
    os.chdir(cwd)
    if spec.get("archive"):  # a pack or fetch of build outputs, run here (`archive`)
        kept = inherited_env(os.environ, spec)  # as a shard's command: what it starts gets no secret
        os.environ.clear()
        os.environ.update(kept)
        if ident is not None:
            os.environ[archive.IDENT_ENV] = ident
        else:
            os.environ.pop(archive.IDENT_ENV, None)
        argv = [str(a) for a in spec["cmd"]]
        if spec["archive"] == "pack":  # into this server's archive directory
            return archive.main([argv[1], "--dir", str(spec.get("archive_dir") or ""), *argv[2:]])
        # From the server that packed it (`archive_from`: what its worker publishes).
        return archive.main([argv[1], "--from", json.dumps(spec.get("archive_from") or {}), *argv[2:]])
    if spec.get("apply"):  # a writer's result applied to the submitter's workspace, run here (`results`)
        ap = spec["apply"]
        fetch_start = write_start = time.monotonic()
        try:
            with tempfile.TemporaryDirectory() as td:
                bare = str(ap.get("bare") or "")
                if ap.get("url"):  # on a worker: fetched from its machine's git server, as `queue apply` does
                    bare = results.reader(str(ap["root"]), td)
                    results.fetch(bare, str(ap["url"]), str(ap["commit"]), _git_token())
                write_start = time.monotonic()
                got = results.apply_result(str(ap["root"]), bare, str(ap["commit"]), job=str(ap["job"]),
                                           shard=str(ap["shard"]), paths=[str(p) for p in ap["paths"]])
        except (results.ResultError, gittree.GitError, KeyError) as e:
            got = {"state": "error", "error": str(e)}
        # For the log only: the dispatcher takes them off before it stores the outcome.
        got["steps"] = {"fetch_s": round(write_start - fetch_start, 3),
                        "write_s": round(time.monotonic() - write_start, 3)}
        print(f"dasteam results: {ap.get('shard')}: {got['state']}"
              + (f", clash in {', '.join(got.get('clashes') or [])}" if got.get("clashes") else "")
              + (f": {got.get('error')}" if got.get("error") else ""), flush=True)
        atomic_write_text(Path(str(spec["receipt_path"]) + ".apply"), json.dumps(got))
        return 0 if got["state"] != "error" else 1
    cmd = _substitute_jobs(spec["cmd"], int(spec.get("cores", 1)))
    # The job is not the agent session that started the dispatcher: what it submits is credited to
    # the job's submitter (a token from before the spec carried one has none to set). The shard's
    # own queue variables come from its spec only (`SHARD_ENV`).
    env = inherited_env(os.environ, spec)
    if spec.get("who"):
        env["QUEUE_WHO"] = str(spec["who"])
    for k, v in (spec.get("env") or {}).items():
        env[str(k)] = str(v)
    own_tmp_dir: str | None = None
    if not env.get("TMPDIR"):
        # Set TMPDIR to a short attempt-local dir under the system temp dir when unset or empty,
        # so commands expanding "$TMPDIR/..." do not target "/..." and Unix sockets stay short.
        own_tmp_dir = tempfile.mkdtemp(prefix="q-")
        env["TMPDIR"] = own_tmp_dir
    env.pop(rewrite.SOURCE_TREE_ENV, None)
    if source_tree is not None:
        env[rewrite.SOURCE_TREE_ENV] = source_tree
    if withhold:
        # A build rooted in a second repository is keyed by that repository alone
        # (`scheduler.repository_keys`) and shared by jobs at other commits of the workspace: it
        # gets no variable that names another repository, so one that needs it fails here
        # instead of leaving outputs other jobs would take for theirs.
        gone = sorted(k for k, v in env.items() if any(archive.names_tree(v, t) for t in withhold))
        for k in [*gone, rewrite.SOURCE_TREE_ENV]:
            env.pop(k, None)
        if gone:
            print(f"dasteam tree: built from its own repository alone, without {', '.join(gone)}", flush=True)
            if tree_prep_record is not None:  # said again after a failure (`run_attempt`)
                tree_prep_record["withheld"] = gone
    if tree_prep_record is not None:
        tree_prep_record["command_start_mono"] = time.monotonic()
        atomic_write_text(prep_path, json.dumps(tree_prep_record))
    # The claim is durable before the gate opens. Add the actual exec point atomically so the
    # parent can distinguish worker/startup and tree preparation from the command itself.
    if claim_data is not None:
        if own_tmp_dir is not None:
            claim_data["tmpdir"] = own_tmp_dir
        claim_data["exec_at"] = round(now_ts(), 3)
        atomic_write_text(claim_path, json.dumps(claim_data))
    os.execvpe(cmd[0], cmd, env)
    return 127  # unreachable


def _git_token() -> str | None:
    """The store server's token for the git commands of this runner against an http(s) git server,
    as its worker hands it over (`gittree.GIT_TOKEN_ENV`; `QueueWorker._runner_env`)."""
    return os.environ.get(gittree.GIT_TOKEN_ENV) or None


def _checkout_run(tree: dict[str, Any], spec: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], str] | str:
    """The run `spec` mapped into its job's checkout, the checkout's record (`path`, `snapshot`:
    the commit, `source_tree`) and how it was had (`checkouts.CheckoutPool.prepare`); or why
    there is none."""
    src = tree.get("source") or {}
    repos = src.get("repositories") or {}
    pool = checkouts.CheckoutPool(tree["checkouts"], str(tree["url"]), int(tree.get("limit") or 0), token=_git_token())
    ident = gittree.joined_identity(src.get("tree"), {n: repos[n].get("tree") for n in repos})
    # A job that returns no results shares its checkouts here with the others of its source identity
    # and build recipe (`scheduler.checkout_key`, sent as `lease`; from an older dispatcher, of the
    # identity): the workspace's and each second repository's, all by the same name, so that only
    # those jobs hold one at once and a checkout taken for others drops its keys; each the one
    # that holds the outputs the job relies on in it. A second repository named in
    # `repository_leases` is leased by its own tree and builds instead (`scheduler.repository_keys`)
    # and shared by every job of both, one that returns results included.
    lease = str(src.get("lease") or "") or ident
    share = bool(tree.get("share"))
    repo_need = tree.get("repository_need_keys") or {}
    repo_leases = src.get("repository_leases") or {}
    try:
        path, how = pool.prepare(str(tree["job"]), str(src.get("project")), str(src.get("commit")),
                                 sync=bool(tree.get("sync")), tree=lease, share=share,
                                 need_keys=[str(k) for k in tree.get("need_keys") or []])
        mapped = rewrite.rewrite_run_spec(spec, str(src.get("root")), str(path))
        trees = {"": [str(src.get("root")), str(path)]}  # by repository: its root at submit and here
        for name in sorted(repos):  # each second repository in its own checkout, its root mapped there
            r = repos[name]
            rpath, _ = pool.prepare(str(tree["job"]), str(r.get("project")), str(r.get("commit")),
                                    sync=bool(tree.get("sync")), repository=str(name),
                                    tree=str(repo_leases.get(name) or lease), share=share or name in repo_leases,
                                    need_keys=[str(k) for k in repo_need.get(name) or []])
            mapped = rewrite.rewrite_run_spec(mapped, str(r.get("root")), str(rpath))
            trees[str(name)] = [str(r.get("root")), str(rpath)]
    except (checkouts.KeysGone, rewrite.RewriteError):
        raise  # a miss or an unrewritable spec, not an unusable checkout (`run_gate`)
    except (checkouts.CheckoutError, gittree.GitError, OSError) as e:
        return str(e)
    return mapped, {"path": str(path), "snapshot": src.get("commit"), "source_tree": src.get("tree"),
                    "ident": ident, "spent": pool.spent,
                    # Of a build rooted in one repository: the trees of the others, which it runs without.
                    "withhold": [t for name, ts in trees.items() if name != src["rooted_in"] for t in ts]
                    if src.get("rooted_in") else []}, how


def _checkout_before(tree: dict[str, Any], spec: dict[str, Any], wb: dict[str, Any], path: str,
                     spent: dict[str, float] | None = None) -> str | None:
    """Before a shard of a job with a commit runs in its checkout (`results`): the results of the
    writers it runs after, not yet applied to this checkout, are fetched and applied, and a
    writer's declared paths are restored to the checkout's index (a retried attempt does not see
    the partial writes of the one before). The shard's start is recorded on the lease. None, or
    why it could not be done. `spent`: where its lock waits and fetches are added (`CheckoutPool.spent`)."""
    src = tree.get("source") or {}
    pool = checkouts.CheckoutPool(tree["checkouts"], str(tree["url"]), int(tree.get("limit") or 0), token=_git_token())
    if spent is not None:
        pool.spent = spent
    try:
        job, paths = str(tree["job"]), [str(p) for p in wb.get("paths") or []]
        todo = _not_applied(pool, job, wb.get("overlays") or [])
        # Into the mirror, under its fetch lock: no shard waits for the checkout meanwhile.
        for ov in todo:
            pool.fetch(str(src.get("project")), str(ov["commit"]))

        def begin(cid: str, applied: list[str]) -> None:
            pool.note(cid, applied=applied, run=(_run_name(spec), now_ts(), None),
                      declared=(str(spec.get("job_id")), [str(p) for p in wb.get("job_paths") or []]))

        if not todo:
            # With nothing to change, as at most first attempts, it waits for no reader of the checkout.
            with pool.job_lock(job, shared=True) as cid:
                if not results.needs_reset(path, paths):
                    begin(cid, [])
                    return None
        with pool.job_lock(job) as cid:
            todo = _not_applied(pool, job, todo)  # another shard may have applied them meanwhile
            results.apply_overlays(path, todo)
            begin(cid, [str(ov["commit"]) for ov in todo])
            results.reset_paths(path, paths)
    except (checkouts.CheckoutError, gittree.GitError, OSError) as e:
        return str(e)
    return None


def _not_applied(pool: checkouts.CheckoutPool, job: str, overlays: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Those of `overlays` not yet applied to job `job`'s checkout."""
    done = pool.applied(job) if overlays else set()
    return [ov for ov in overlays if str(ov.get("commit")) not in done]


def _run_name(spec: dict[str, Any]) -> str:
    """A run's name on its checkout's lease: its job and shard, since the jobs of one source
    identity share a checkout (`checkouts`)."""
    return f"{spec.get('job_id')}/{spec.get('shard_id')}"


def _shard_of(name: str, spec: dict[str, Any]) -> str:
    """A run on the lease (`_run_name`) as the report of `spec`'s undeclared writes names it: the
    shard of its own job, else `<job>/<shard>`."""
    job, _, shard = name.partition("/")
    return shard if job == str(spec.get("job_id")) and shard else name


def _writes_back(spec: dict[str, Any], receipt: dict[str, Any], prep: dict[str, Any] | None, log_path: Path) -> None:
    """After the command of a shard of a job with commit in a checkout (`results`): a writer's
    result, made from the checkout and pushed to the git server (`receipt["result"]`), and the
    writes outside the job's declared ones, each reported once per lease (`receipt["undeclared"]`).
    A result that cannot be made or returned fails the attempt (`results.RESULT_EXIT`); when the
    checkout is what is broken (`checkouts.broken`) it is removed, and the receipt says so
    (`checkout_broken`) for the dispatcher to run the shard again in another."""
    wb = spec["writes_back"]
    tree = spec.get("tree") or {}
    if not tree.get("checkout"):
        return
    top = str((prep or {}).get("path") or "")
    paths = [str(p) for p in wb.get("paths") or []]
    note: list[str] = []
    cid = ""  # the checkout the job holds, once its lock is taken
    pool = checkouts.CheckoutPool(tree["checkouts"], str(tree["url"]), int(tree.get("limit") or 0), token=_git_token())
    url = source.project_url(pool.url, str((tree.get("source") or {}).get("project")))
    try:
        if not top:
            raise results.ResultError("the tree it ran in is unknown")
        with tempfile.TemporaryDirectory(prefix="queue-result-") as made:
            # Under the lock it reads the checkout, no more: the push, over the network, comes after it.
            with pool.job_lock(str(tree["job"]), shared=True) as held:
                cid = held
                if paths:
                    receipt["result"] = results.commit_result(
                        top, made, commit=str(wb["commit"]),
                        overlays=list(wb.get("overlays") or []), paths=paths, job=str(spec.get("job_id")),
                        shard=str(spec.get("shard_id")), max_file_bytes=int(wb["max_file_bytes"]),
                        max_total_bytes=int(wb["max_total_bytes"]),
                        outputs=[str(p) for p in wb.get("build_paths") or []])
                    if receipt["result"].get("ignored"):
                        note.append(f"dasteam results: {receipt['result']['n_ignored']} ignored files under the "
                                    "declared writes, not returned: " + ", ".join(receipt["result"]["ignored"][:20]))
                end = now_ts()
                rec = pool.lease_record(cid)
                # What any job holding the checkout declared is no undeclared write (`checkouts`: the
                # jobs of one source identity share it).
                declared = {str(p) for paths in (rec.get("declared") or {}).values() for p in paths}
                declared |= {str(p) for p in wb.get("job_paths") or []}
                found = results.undeclared(top, sorted(declared))
                me = _run_name(spec)
                start = float(((rec.get("runs") or {}).get(me) or [end])[0])
                beside = sorted(_shard_of(s, spec) for s, (st, en) in (rec.get("runs") or {}).items()
                                if s != me and float(st) < end and (en is None or float(en) > start))
                found = pool.note(cid, run=(me, start, end), undeclared=found)
                if spec.get("build_key") and receipt.get("exit_code") == 0:
                    # Its outputs are in the checkouts of the repositories they lie in now.
                    pool.note_key(str(tree["job"]), [str(n) for n in spec.get("build_key_checkouts") or [""]],
                                  str(spec["build_key"]))
                if found:
                    receipt["undeclared"] = {"paths": found[:results.LIST_MAX], "n": len(found), "beside": beside}
                    note.append(f"dasteam results: {len(found)} undeclared writes in the checkout, not returned: "
                                + ", ".join(found[:20]))
            if paths:
                results.push_result(top, made, receipt["result"], url=url, ref=str(wb["ref"]), token=pool.token)
    except (results.ResultError, checkouts.CheckoutError, gittree.GitError, OSError, KeyError, ValueError) as e:
        receipt.pop("result", None)
        receipt["result_error"] = str(e)
        receipt["exit_code"] = results.RESULT_EXIT
        note.append(f"dasteam results: the writes of {spec.get('shard_id')} did not come back: {e}")
        why = checkouts.broken(top) if top and cid else None
        if why is not None:
            # The checkout, not the result, is at fault: it goes (`CheckoutPool.quarantine`) and
            # the dispatcher runs the shard again in another. The exit code stays the failure an
            # older dispatcher records.
            receipt["checkout_broken"] = {"id": cid, "path": top, "reason": why}
            note.append(f"dasteam results: checkout {cid} is broken ({why}); it is removed and the "
                        f"shard {spec.get('shard_id')} runs again in another")
            try:
                pool.quarantine(cid)
            except (checkouts.CheckoutError, gittree.GitError, OSError) as q:
                note.append(f"dasteam results: checkout {cid} could not be removed: {q}")
    if note:
        try:
            with log_path.open("a", encoding="utf-8") as log:
                log.write("".join(f"{n}\n" for n in note))
        except OSError:
            pass


def _log_line(log_path: Path, line: str) -> None:
    """Append one line of the runner's own to the attempt's log (the command has ended)."""
    try:
        with log_path.open("a", encoding="utf-8") as log:
            log.write(line + "\n")
    except OSError:
        pass


# A failed Lake restore over a read-only artifact prints `permission denied (error code: 13)`
# and, on the next line, `  file: <path>`. The tree is cleaned after the failure, so the state of
# those files is recorded when the command ends (bug 8384).
PERM_DENIED_MARK = "permission denied (error code: 13)"
PERM_DENIED_FILE = re.compile(r"^\s+file: (.+?)\s*$")
PERM_DENIED_MAX_PATHS = 8
PERM_DENIED_LOG_TAIL_BYTES = 8 * 1024 * 1024


def _log_tail(log_path: Path) -> str:
    """The last `PERM_DENIED_LOG_TAIL_BYTES` of the attempt's log ('' where unreadable)."""
    try:
        with log_path.open("rb") as log:
            size = log.seek(0, os.SEEK_END)
            log.seek(max(0, size - PERM_DENIED_LOG_TAIL_BYTES))
            return log.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


def perm_denied_paths(text: str) -> list[str]:
    """The distinct paths named by the `  file: <path>` lines that follow a `permission denied
    (error code: 13)` line, in order of appearance, at most `PERM_DENIED_MAX_PATHS`."""
    paths: list[str] = []
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if PERM_DENIED_MARK not in line:
            continue
        for follow in lines[i + 1:]:
            m = PERM_DENIED_FILE.match(follow)
            if m is None:
                break
            if m.group(1) not in paths:
                paths.append(m.group(1))
                if len(paths) >= PERM_DENIED_MAX_PATHS:
                    return paths
    return paths


def _lstat_record(path: str) -> dict[str, Any]:
    """What `lstat` says of `path` (not followed): mode, links, inode, owner, mtime, size and
    whether it is a symlink; `absent` where it does not exist; `error` where it cannot be read."""
    if not os.path.isabs(path) or "\0" in path:
        return {"error": "not an absolute path"}
    try:
        st = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return {"absent": True}
    except OSError as exc:
        return {"error": exc.strerror or errno.errorcode.get(exc.errno or 0, "unknown")}
    return {"mode": f"{stat.S_IMODE(st.st_mode):04o}", "nlink": st.st_nlink, "ino": st.st_ino,
            "uid": st.st_uid, "mtime": int(st.st_mtime), "size": st.st_size,
            "symlink": stat.S_ISLNK(st.st_mode)}


def _perm_denied_words(rec: dict[str, Any]) -> str:
    if rec.get("absent"):
        return "absent"
    if "error" in rec:
        return f"unreadable ({rec['error']})"
    return (f"mode={rec['mode']} nlink={rec['nlink']} ino={rec['ino']} uid={rec['uid']} "
            f"mtime={rec['mtime']} size={rec['size']} symlink={'yes' if rec['symlink'] else 'no'}")


def record_perm_denied(log_path: Path, exit_code: int) -> list[dict[str, Any]]:
    """For a failed command whose log has a Lake `permission denied (error code: 13)`: the state
    of each file it names and of that file's directory, one `dasteam: perm_denied` line each in
    the log, and the records for the receipt. Read-only and best effort: only what `lstat`
    reports, no contents; `[]` for a command that succeeded or a log without the error."""
    if exit_code == 0:
        return []
    records: list[dict[str, Any]] = []
    for path in perm_denied_paths(_log_tail(log_path)):
        parent = os.path.dirname(path) or "."
        rec = {"path": path, **_lstat_record(path), "parent": {"path": parent, **_lstat_record(parent)}}
        records.append(rec)
        _log_line(log_path, f"dasteam: perm_denied {path} {_perm_denied_words(rec)}; "
                            f"directory {parent} {_perm_denied_words(rec['parent'])}")
    return records


def _work_name(name: object) -> bool:
    return (isinstance(name, str) and name.isprintable() and name == name.strip()
            and 0 < len(name.encode("utf-8")) <= 64)


def _read_build_outcome(data: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
    """`work_done`, `build_mode` and the old `built_modules`: valid together or not at all."""
    outcome: dict[str, Any] = {}
    work_done = data.get("work_done")
    if "work_done" in data:
        if type(work_done) is not bool:
            return {}, "work_done must be a boolean"
        outcome["work_done"] = work_done
    if "build_mode" in data:
        mode = data["build_mode"]
        if mode not in ("full", "incremental", "unknown") or (mode != "unknown" and not work_done):
            return {}, "build_mode must be full, incremental or unknown, and known mode requires work_done"
        outcome["build_mode"] = mode
    if "built_modules" in data:
        count = data["built_modules"]
        if type(count) is not int or count < 0 or (count and not work_done):
            return {}, "built_modules must be a nonnegative integer, zero for no work"
        outcome["built_modules"] = count
    return outcome, None


def _read_quantities(data: dict[str, Any], built_modules: int | None) -> tuple[dict[str, Any], str | None]:
    """The measured `quantities`, the old `built_modules` read as `modules_built`. The shape alone
    is checked; no name is read."""
    quantities = data.get("quantities", {})
    if not isinstance(quantities, dict):
        return {}, "quantities must be an object"
    work = dict(quantities)
    if built_modules is not None:
        if "modules_built" in work:
            return {}, "quantities: modules_built given twice (as quantities.modules_built and built_modules)"
        work["modules_built"] = built_modules
    if len(work) > 32 or not all(map(_work_name, work)):
        return {}, "quantities must have at most 32 printable names of 1 to 64 bytes"
    if not all(type(v) in (int, float) and 0 <= v <= sys.float_info.max for v in work.values()):
        return {}, "quantities values must be finite nonnegative numbers"
    return work, None


def _read_work_outcome(path: Path) -> tuple[dict[str, Any], str | None]:
    """Read the versioned recipe outcome; absent or invalid is unknown (treated as work). The
    build fields and the measured quantities (`work`) are dropped apart when invalid; their
    errors share one line."""
    try:
        if path.stat().st_size > 65536:
            return {}, "outcome.json exceeds 64 KiB"
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}, None
    except (OSError, UnicodeError, ValueError) as exc:
        return {}, f"invalid outcome.json: {exc}"
    if not isinstance(data, dict) or type(data.get("version")) is not int or data["version"] != 1:
        return {}, "invalid outcome.json: unknown or missing version"
    outcome, build_error = _read_build_outcome(data)
    work, work_error = _read_quantities(data, outcome.pop("built_modules", None))
    if work:
        outcome["work"] = work
    errors = [e for e in (build_error, work_error) if e]
    return outcome, ("invalid outcome.json: " + "; ".join(errors)) if errors else None


def run_attempt(token_path: str | Path) -> int:
    """Claim attempt atomically, spawn gated child, monitor timeout/rusage, write receipt."""
    tpath = Path(token_path)
    spec = json.loads(tpath.read_text(encoding="utf-8"))
    claim_path = Path(spec["claim_path"])
    receipt_path = Path(spec["receipt_path"])
    log_path = Path(spec["log_path"])
    unit = spec.get("unit") or {}
    backend = _backend_from_unit(unit)

    # Atomic exclusive claim (prevents duplicate runner execution)
    claim_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(str(claim_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        os.close(fd)
    except FileExistsError:
        return 0

    log_path.parent.mkdir(parents=True, exist_ok=True)
    out_dir = (spec.get("env") or {}).get("QUEUE_OUT")
    outcome_path = Path(out_dir) / "outcome.json" if out_dir else None
    outcome_error = None
    if outcome_path is not None:
        try:
            outcome_path.unlink(missing_ok=True)
        except OSError as exc:
            # An old result could otherwise be mistaken for this attempt's outcome.
            outcome_error = f"cannot clear outcome.json: {exc}"
            outcome_path = None
    r_pipe, w_pipe = os.pipe()
    os.set_inheritable(r_pipe, True)

    start_ts = now_ts()
    start_mono = time.monotonic()
    timeout_s = spec.get("timeout_s")
    timed_out = False
    prep_path = Path(str(receipt_path) + ".tree-prep")
    tree_preparation = None
    command_start_mono = None if spec.get("tree") else start_mono
    prep_limit = float(spec.get("tree_prepare_timeout_s", 600.0))
    # How the dispatcher scaled both limits for this machine (`speed.py`); None from an older one.
    scaled = AttemptTimeout.from_record(spec.get("timeout"))

    with log_path.open("wb") as logf:
        child = subprocess.Popen(
            [sys.executable, "-m", "dasteam.queue.runner", "_gate", str(tpath), "--"],
            stdin=r_pipe,
            stdout=logf,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
        )
    os.close(r_pipe)

    pgid = child.pid  # start_new_session=True makes pid == pgid == sid
    claim_data = {
        "token": spec["token"],
        "runner_pid": os.getpid(),
        # What tells this runner from a later process with its pid: a worker restarted while it
        # runs knows from it whether the attempt still runs (`QueueWorker._runner_runs`).
        "runner_started": process_started(os.getpid()),
        "child_pid": child.pid,
        "pgid": pgid,
        "host": host_name(),
        "started_at": start_ts,
        "start_mono": start_mono,
    }
    atomic_write_text(claim_path, json.dumps(claim_data))

    # Release gate
    try:
        os.write(w_pipe, b"g")
    finally:
        os.close(w_pipe)

    peak_gib = 0.0
    mapped_peak_gib = 0.0
    mapped_complete = True
    mapped_sampled = False
    peak_at_s: float | None = None  # when the sampled peak was reached
    mem_gib_s = 0.0  # memory held, integrated over the run
    last_sample = start_mono
    series = RunSeries()
    cpu_s = 0.0
    exit_code = 1
    # The threads' waits for a core, where the kernel counts none for the unit (no PSI).
    run_delay: dict[tuple[int, str], int] = {}
    run_delay_at = -math.inf if "stall_us" not in backend.unit_cpu_contention(unit) else math.inf

    try:
        while True:
            if spec.get("tree") and tree_preparation is None:
                try:
                    tree_preparation = json.loads(prep_path.read_text(encoding="utf-8"))
                    command_start_mono = tree_preparation.pop("command_start_mono", None)
                except (OSError, ValueError):
                    pass
            rc = child.poll()
            if rc is not None:
                exit_code = int(rc)
                break
            st = backend.unit_stats(unit, pid=child.pid, pgid=pgid)
            if st.mem_gib > peak_gib:
                peak_gib = st.mem_gib
                peak_at_s = time.monotonic() - start_mono
            if st.pids:
                mapped, complete = mapped_file_sample(st.pids)
                mapped_complete = mapped_complete and complete
                if mapped is not None:
                    mapped_sampled = True
                    mapped_peak_gib = max(mapped_peak_gib, mapped)
            sampled = time.monotonic()
            if sampled - run_delay_at >= RUN_DELAY_EVERY_S:
                add_run_delay(run_delay, st.pids)
                run_delay_at = sampled
            mem_gib_s += st.mem_gib * (sampled - last_sample)
            last_sample = sampled
            series.add(sampled - start_mono, st.mem_gib, st.cpu_s, st.pid_cpu_s)
            if st.cpu_s > cpu_s:
                cpu_s = st.cpu_s
            if spec.get("tree") and tree_preparation is None and (time.monotonic() - start_mono) >= prep_limit:
                tree_preparation = {"duration_s": round(time.monotonic() - start_mono, 3),
                                    "file_count": None, "ok": False,
                                    "reason": f"tree preparation exceeded {prep_limit:g}s limit"
                                              + ("" if scaled is None else
                                                 f" (tree_prepare_timeout_s x{scaled.factor:.2f} on {scaled.machine})")}
                backend.kill_unit(unit, pid=child.pid, pgid=pgid, grace_s=5.0)
                try:
                    child.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                exit_code = TREE_UNUSABLE_EXIT
                break
            if timeout_s is not None and command_start_mono is not None and (time.monotonic() - command_start_mono) >= float(timeout_s):
                timed_out = True
                ran_s = time.monotonic() - command_start_mono
                backend.kill_unit(unit, pid=child.pid, pgid=pgid, grace_s=5.0)
                try:
                    child.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                exit_code = TIMEOUT_EXIT
                _log_line(log_path, f"dasteam timeout: killed after {ran_s:.0f} s: "
                          + (scaled.words() if scaled is not None else f"timeout {float(timeout_s):g} s"))
                break
            try:
                child.wait(timeout=0.25)  # its exit ends the wait at once
            except subprocess.TimeoutExpired:
                pass
    finally:
        wall_s = max(0.01, time.monotonic() - start_mono)
        # When the command's exit was seen (by the wait above, or after a kill): the
        # final reap starts here too (only `getrusage` and the unit's CPU counters lie between), so it
        # has no time of its own.
        exit_at = now_ts()
        private_peak_gib = peak_gib
        rss_available = False
        try:
            ru = resource.getrusage(resource.RUSAGE_CHILDREN)
            ru_gib = ru_maxrss_gib(ru.ru_maxrss)
            rss_available = True
            # If mapped memory is unavailable, count all RSS as private: it is conservative.
            private_peak_gib = max(private_peak_gib, ru_gib - mapped_peak_gib
                                   if mapped_sampled and mapped_complete else ru_gib)
            if ru_gib > peak_gib:
                peak_gib = ru_gib
            ru_cpu = float(ru.ru_utime + ru.ru_stime)
            if ru_cpu > cpu_s:
                cpu_s = ru_cpu
        except Exception:
            pass
        # Over the command's run, as `wall_s` and `cpu_s` are, so before the reap of survivors.
        cpu_contention = {**backend.unit_cpu_contention(unit), **backend.unit_mem_stall(unit)}
        if run_delay:
            cpu_contention["run_delay_us"] = sum(run_delay.values()) // 1000

        # Reap any detached survivors and inspect OOM events before cleaning up the cgroup
        backend.kill_unit(unit, pid=child.pid, pgid=pgid, grace_s=float(spec.get("reap_grace_s", 10.0)))
        unit_oom, oom_killed = backend.unit_oom_events(unit)
        cgroup_peak_gib = backend.unit_memory_peak_gib(unit)
        backend.cleanup_unit(unit)
        try:
            saved_tmpdir = json.loads(claim_path.read_text(encoding="utf-8")).get("tmpdir")
            if isinstance(saved_tmpdir, str) and saved_tmpdir:
                shutil.rmtree(saved_tmpdir, ignore_errors=True)
        except Exception:
            pass
        reap_end_at = now_ts()
        if oom_killed and exit_code != 0 and not timed_out:
            cap_gib = float(spec["cap_gib"]) if spec.get("cap_gib") is not None else None
            scope = "shard cgroup memory cap" if unit_oom else "cgroup"
            mapped_known = mapped_sampled and mapped_complete
            sizes = memory_sum_words(private_peak_gib, mapped_peak_gib if mapped_known else None, cap_gib)
            if sizes is None:
                sizes = f"peak {peak_gib:.2f} GiB" + ("" if cap_gib is None else f", cap {cap_gib:.2f} GiB")
            _log_line(log_path, f"dasteam oom: killed by kernel OOM ({scope}; {sizes}, exit {exit_code})")
        # Before the receipt is delivered and its checkout released: the files are still there.
        perm_denied = record_perm_denied(log_path, exit_code)

        sampled_s = last_sample - start_mono
        outcome: dict[str, Any] = {}
        if outcome_path is not None:
            outcome, outcome_error = _read_work_outcome(outcome_path)
        if exit_code != 0 or timed_out or unit_oom or oom_killed:
            # The work done before the end stays; the no-op and the build mode are a success's.
            outcome = {k: v for k, v in outcome.items() if k == "work"}
        if outcome_error:
            try:
                with log_path.open("a", encoding="utf-8") as log:
                    log.write(f"dasteam: {outcome_error}\n")
            except OSError:
                pass
        receipt = {
            "token": spec["token"],
            "work_done": None,
            **outcome,
            "exit_code": exit_code,
            "timed_out": timed_out,
            "unit_oom": unit_oom,
            "oom_killed": oom_killed,
            "wall_s": round(wall_s, 3),
            "peak_gib": round(peak_gib, 4),
            "memory_v1": {"private_peak_gib": round(private_peak_gib, 4),
                          "mapped_peak_gib": round(mapped_peak_gib, 4) if mapped_sampled and mapped_complete else None,
                          "source": ("sampled_only" if not rss_available else
                                     "rss_adjusted" if mapped_sampled and mapped_complete else "rss_conservative")},
            # The unit cgroup's own kernel peak (`memory.peak`, anonymous and file pages: what
            # its `memory.max` counts); absent where the backend has none.
            **({} if cgroup_peak_gib is None else {"cgroup_peak_gib": round(cgroup_peak_gib, 4)}),
            # Lake's `permission denied (error code: 13)`: the state of the files it names (`record_perm_denied`).
            **({"perm_denied": perm_denied} if perm_denied else {}),
            # The cap the unit was created with, which the dispatcher reports for the attempt.
            **({} if spec.get("cap_gib") is None else {"cap_gib": float(spec["cap_gib"])}),
            # averaged over the sampled time; a run too short for a sample has none
            "mean_gib": round(min(peak_gib, mem_gib_s / sampled_s), 4) if sampled_s > 0 else None,
            "peak_at_s": None if peak_at_s is None else round(peak_at_s, 2),
            "cpu_s": round(cpu_s, 3),
            **cpu_contention,
            # The unit's own CPU limit in cores (its `cpu.max`), which `nr_throttled` and
            # `throttled_us` are measured against; null: it had none.
            "cap_cores": unit.get("cap_cores"),
            "ended_at": now_ts(),
        }
        if spec.get("tree"):
            if tree_preparation is None:
                try:
                    tree_preparation = json.loads(prep_path.read_text(encoding="utf-8"))
                    tree_preparation.pop("command_start_mono", None)
                except (OSError, ValueError):
                    tree_preparation = {"duration_s": round(wall_s, 3), "file_count": None,
                                        "ok": False, "reason": "tree preparation ended without a result"}
            withheld = tree_preparation.pop("withheld", None)
            receipt["tree_preparation"] = tree_preparation
            if withheld and exit_code != 0:
                try:
                    with log_path.open("a", encoding="utf-8") as log:
                        log.write(f"dasteam tree: {', '.join(withheld)} withheld from this build: its checkout is shared "
                                  "by the repository's tree, so it runs without the job's other repositories "
                                  "(docs/scheduling.md, \"Build outputs per machine\")\n")
                except OSError:
                    pass
        if spec.get("source_identity"):
            try:
                receipt["source_ident"] = json.loads(
                    Path(str(receipt_path) + ".source").read_text(encoding="utf-8")).get("ident")
            except (OSError, ValueError, AttributeError):
                receipt["source_ident"] = None
        if spec.get("output_paths") is not None and exit_code == 0:
            # What a pack or fetch of them will move (`archive.first_estimate_s`), where it ran.
            try:
                paths = json.loads(Path(str(receipt_path) + ".outputs").read_text(encoding="utf-8"))
                receipt["output_bytes"] = archive.output_bytes([str(p) for p in paths])
            except (OSError, ValueError, TypeError):
                receipt["output_bytes"] = None
        series_json = series.to_json()
        if series_json is not None:
            receipt["series"] = series_json
        # The attempt's start and end, by this host's clock (`docs/queue.md`, "Attempt times");
        # the worker and the dispatcher add theirs.
        attempt_times = dict(spec.get("times") or {})
        attempt_times["runner_start_at"] = round(start_ts, 3)
        try:
            exec_at = json.loads(claim_path.read_text(encoding="utf-8")).get("exec_at")
        except (OSError, ValueError):
            exec_at = None
        if exec_at is not None:
            attempt_times["exec_at"] = exec_at
        attempt_times.update({"exit_at": round(exit_at, 3), "reap_end_at": round(reap_end_at, 3),
                              "receipt_at": round(now_ts(), 3)})
        receipt["times"] = attempt_times
        if isinstance(spec.get("writes_back"), dict) and exit_code not in (TREE_UNUSABLE_EXIT, KEYS_GONE_EXIT, TREE_REWRITE_EXIT):
            _writes_back(spec, receipt, tree_preparation, log_path)
            attempt_times["writes_back_at"] = round(now_ts(), 3)
        if spec.get("apply"):  # an apply row's outcome (`results.apply_result`), from its gate
            try:
                receipt["apply"] = json.loads(Path(str(receipt_path) + ".apply").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                receipt["apply"] = {"state": "error", "error": "the apply ended without an outcome"}
        atomic_write_text(receipt_path, json.dumps(receipt))

    return 0


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "_gate":
        raise SystemExit(run_gate(sys.argv[2:]))
    if len(sys.argv) >= 3 and sys.argv[1] == "_run":
        raise SystemExit(run_attempt(sys.argv[2]))
    raise SystemExit(64)
