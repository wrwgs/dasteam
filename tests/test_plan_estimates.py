"""The scheduler's estimates through the dispatcher's real ticks (`Dispatcher.tick()`): a running
shard keeps the estimate made at its start, which its `start` event records (`est`) and a
restarted dispatcher reads back with the shadow's predictions; under `default` the scheduling
is what it was (the control)."""

from __future__ import annotations

import contextlib
import functools
import io
import json
import random
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import dispatcher as dispatcher_mod
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.model_weights import Dims, write_weights
from dasteam.queue.predictor import weights_path
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore

QUEUE = "default"
TINY = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
# A receipt of the repeated command X: 100 s at 4 cores, 3 GiB peak, 2 GiB held on average.
X_RECEIPT = {"exit_code": 0, "wall_s": 100.0, "cpu_s": 400.0, "peak_gib": 3.0, "mean_gib": 2.0}


def metrics(headroom_gib: float = 1.6) -> HostMetrics:
    """The dispatcher's host: with `mem_reserve_gib` 1.0, 0.6 GiB of room, so it starts only a
    shard declaring less (the home build), never a task of unknown memory."""
    return HostMetrics(
        cores_total=16, cores_effective=16.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=headroom_gib,
    )


def params(dims: Dims, seed: int) -> list[float]:
    rng = random.Random(seed)
    return [struct.unpack("<f", struct.pack("<f", rng.uniform(-0.5, 0.5)))[0] for _ in range(dims.param_count)]


class FakeWorker:
    """A remote `queue worker` driven by a script: an attempt of a shard runs (an alive unit) for
    `ticks` of the worker's ticks after the one that started it, then ends with its receipt (None:
    until killed); `script(shard, attempt)` gives `(ticks, receipt)`. With `trees` it keeps host
    trees (the job's snapshot `snap-1`), so builds `per_host` get an instance on it."""

    def __init__(self, store: LocalStore, name: str, script: Callable[[str, int], tuple[int, dict | None]], *,
                 trees: bool = False, cpu_budget: float = 8.0, room_gib: float = 20.0, max_starts: int = 4) -> None:
        self.store, self.name, self.script, self.trees = store, name, script, trees
        self.cpu_budget, self.room_gib, self.max_starts = cpu_budget, room_gib, max_starts
        self.units: dict[str, dict[str, Any]] = {}
        self.receipts: dict[str, dict[str, Any]] = {}
        self.seen: set[str] = set()
        self.attempts: dict[str, int] = {}
        self.started: list[str] = []
        self.killed: list[str] = []

    def tick(self) -> None:
        cmd = self.store.get_queue_meta(QUEUE, worker_cmd_key(self.name)) or {}
        for tok in cmd.get("ack_receipts") or []:
            self.receipts.pop(tok, None)
        for tok in cmd.get("kill") or []:
            if tok in self.units:
                self.killed.append(self.units.pop(tok)["shard"])
        for tok in list(self.units):
            u = self.units[tok]
            if u["receipt"] is None:
                continue
            u["left"] -= 1
            if u["left"] <= 0:
                self.receipts[tok] = {"exit_code": 0, "wall_s": 2.0, "peak_gib": 0.1, "cpu_s": 1.0, **u["receipt"]}
                del self.units[tok]
        for tok, run in sorted((cmd.get("run") or {}).items(), key=lambda kv: kv[1]["shard_id"]):
            if tok in self.seen:
                continue
            self.seen.add(tok)
            sid = str(run["shard_id"])
            n = self.attempts.get(sid, 0)
            self.attempts[sid] = n + 1
            ticks, receipt = self.script(sid, n)
            self.units[tok] = {"shard": sid, "left": ticks, "receipt": receipt}
            self.started.append(sid)
        state: dict[str, Any] = {
            "name": self.name, "t": time.time(), "seen_cmd_t": float(cmd.get("t") or 0.0), "accepts": ["task"],
            "containment": "fake", "cpu_budget": self.cpu_budget, "mem_avail_gib": self.room_gib,
            "avail_room_gib": self.room_gib, "backpressure": None, "max_starts_per_tick": self.max_starts,
            "units": {tok: {"alive": True, "mem_gib": 0.1, "cpu_s": 0.5, "ema_cores": 1.0} for tok in self.units},
            "receipts": dict(self.receipts),
        }
        if self.trees:
            state.update(host_trees=f"/trees/{self.name}", trees={job: "snap-1" for job in Harness.JOBS})
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), state)


class Harness:
    """A dispatcher on a fresh home, its fake workers, and the record of each tick: the running
    views `plan()` got and what it started where."""

    JOBS = ("j-mix", "j-x", "j-f", "j-a", "j-b", "j-e", "j-h")

    def __init__(self, root: Path, qcfg: QueueConfig, *, weights: bool = False,
                 write: Callable[[Path], None] | None = None) -> None:
        self.root = root
        self.ws = root / "ws"
        self.ws.mkdir(exist_ok=True)
        self.cfg = load_config(home=root / "home", allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = qcfg
        if weights:
            self.cfg.home.mkdir(parents=True, exist_ok=True)
            write_weights(weights_path(self.cfg.home, QUEUE), TINY, params(TINY, 9), written_at=time.time(), steps=11)
        if write is not None:
            self.cfg.home.mkdir(parents=True, exist_ok=True)
            write(weights_path(self.cfg.home, QUEUE))
        self.store = LocalStore(self.cfg)
        self.workers: dict[str, FakeWorker] = {}
        self.plans: list[dict[str, Any]] = []
        self.err = io.StringIO()
        self.disp = self.new_dispatcher()

    def new_dispatcher(self) -> Dispatcher:
        return Dispatcher(self.store, self.cfg, queue_name=QUEUE, containment=PosixPgidBackend())

    def submit(self, job_id: str, shards: list[dict], *, prio: str = "medium", who: str = "alice") -> None:
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE))
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, who=who, team="default", prio=prio,
                              label=job_id, manifest=manifest)

    def _spy_plan(self, fn: Callable) -> Callable:
        @functools.wraps(fn)
        def spy(*a: Any, **k: Any) -> Any:
            res = fn(*a, **k)
            self.plans.append({
                "running": {r.shard_id: r for r in k["running"]},
                "starts": [(c.shard_id, c.worker) for c in res.starts],
                "blocked": dict(res.blocked_reasons),
            })
            return res
        return spy

    def local_settled(self) -> bool:
        """Every local running shard has ended (its receipt is written)."""
        for job_id in self.JOBS:
            job = self.store.get_job(job_id)
            if job is None:
                continue
            for sh in job["shards"]:
                if sh["state"] != "running" or str(sh.get("attempt_host") or "").startswith(REMOTE_HOST_PREFIX):
                    continue
                if not self.disp._attempt_paths(job_id, sh["shard_id"], int(sh["attempts"]))[2].is_file():
                    return False
        return True

    def tick(self, *, workers: bool = True) -> dict:
        deadline = time.time() + 30.0
        while not self.local_settled():
            if time.time() > deadline:
                raise AssertionError("a local shard did not end")
            time.sleep(0.02)
        with mock.patch.object(dispatcher_mod, "plan", self._spy_plan(dispatcher_mod.plan)), \
                mock.patch.object(self.disp.sampler, "sample", return_value=metrics()), \
                contextlib.redirect_stderr(self.err):
            summary = self.disp.tick()
        if workers:
            for w in self.workers.values():
                w.tick()
        return summary

    def decisions(self) -> list[Any]:
        """What the last tick decided: each job's shard states and blocked reasons, and the shards
        each worker is told to run."""
        jobs = []
        for job_id in self.JOBS:
            job = self.store.get_job(job_id)
            if job is not None:
                jobs.append((job_id, job["state"], sorted((s["shard_id"], s["state"], s.get("blocked_why") or "")
                                                          for s in job["shards"])))
        cmds = {w: sorted(r["shard_id"] for r in ((self.store.get_queue_meta(QUEUE, worker_cmd_key(w)) or {})
                                                   .get("run") or {}).values()) for w in sorted(self.workers)}
        return [jobs, cmds]

    def events(self) -> list[dict]:
        return [json.loads(x) for x in self.disp.events.path.read_text().splitlines()]

    def shadow_lines(self) -> list[dict]:
        p = self.cfg.logs_dir / f"queue-{QUEUE}-shadow.jsonl"
        return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []

    def close(self) -> None:
        self.disp._release_lock()
        self.disp._predictor_switch.close()
        self.store.close()


def x_shard(sid: str, **kw: Any) -> dict:
    """A task of the repeated command X (same command, so one history key)."""
    return {"id": sid, "kind": "task", "cmd": [sys.executable, "-c", "x = 1"], "cores": 2, "expected_s": 60, **kw}


# ------------------------------------------------------------------
# Test 2 (control): under `default` the scheduling of a mixed trace is main's
# ------------------------------------------------------------------

def mixed_trace(root: Path, detail: list[Any] | None = None) -> list[Any]:
    """A multi-tick trace under `default`: two host-tree workers starting two shards a tick each,
    a per_host build B (its instances `B@w1`, `B@w2`, the home build on the dispatcher's host), task
    T after it, and eight tasks of one command X, two of which end while the others run, so the
    history of X grows under running shards. The decisions of each tick; with `detail`, also each
    tick's running views (the estimates `plan()` got) and the workers' counted CPU. B and T
    declare profiles, so the history of the home build's real run is not X's family."""
    h = Harness(root, QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8))
    try:
        for name in ("w1", "w2"):
            h.workers[name] = FakeWorker(
                h.store, name, lambda sid, n: ((1 if sid in ("X0", "X1") else 3), X_RECEIPT) if sid.startswith("X") else (1, {}),
                trees=True, cpu_budget=32.0, max_starts=2)
        for w in h.workers.values():
            w.tick()
        build = [sys.executable, "-c", "pass"]
        h.submit("j-mix", [
            {"id": "B", "kind": "build", "per_host": True, "idempotent": True, "outputs": ["out"], "cmd": build,
             "cores": 1, "mem_gib": 0.5, "expected_s": 30, "profile": "bld"},
            {"id": "T", "kind": "task", "after": ["B"], "cmd": [sys.executable, "-c", "t = 1"], "cores": 1,
             "mem_gib": 2.0, "expected_s": 30, "profile": "tst"},
            *[x_shard(f"X{i}") for i in range(8)],
        ])
        trace = []
        for _ in range(14):
            summary = h.tick()
            trace.append(h.decisions())
            if detail is not None:
                p = h.plans[-1]
                detail.append({
                    "running": {s: [r.worker, r.typical_gib, r.bound_gib, r.mean_gib, round(r.counted_cores, 3),
                                    r.expected_s] for s, r in sorted(p["running"].items())},
                    "cpu_used": {w: v["cpu_used"] for w, v in sorted((summary.get("workers") or {}).items())},
                })
        return trace
    finally:
        h.close()


# Main's trace of `mixed_trace` (dasteam main 42dab6d): the decisions only. The estimates of the
# running shards differ by design (frozen at the start, see the PR); the decisions do not.
MIXED_TRACE_MAIN: list[Any] = json.loads((Path(__file__).parent / "plan_estimates_trace.json").read_text()) \
    if (Path(__file__).parent / "plan_estimates_trace.json").exists() else []


class TestDefaultUnchanged(unittest.TestCase):
    def test_2_a_mixed_trace_under_default_decides_as_main(self) -> None:
        """Test 2, the control: passes on main."""
        with tempfile.TemporaryDirectory() as td:
            trace = mixed_trace(Path(td))
        self.assertTrue(MIXED_TRACE_MAIN)
        self.assertEqual(json.loads(json.dumps(trace)), MIXED_TRACE_MAIN)


# ------------------------------------------------------------------
# Test 5: a restart keeps the running shards' estimates and their shadow lines
# ------------------------------------------------------------------

class TestRestart(unittest.TestCase):
    def test_5_a_restarted_dispatcher_plans_with_the_start_estimates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = Harness(Path(td), QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, predictor_shadow=True),
                        weights=True)
            h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: (1, X_RECEIPT) if sid == "X0" else (10**6, None))
            try:
                with contextlib.redirect_stderr(h.err):
                    h.disp._acquire_lock()
                h.workers["w1"].tick()
                h.submit("j-x", [x_shard("X0"), x_shard("X1")])
                h.tick()  # both start on w1
                self.assertEqual(sorted(h.plans[-1]["starts"]), [("X0", "w1"), ("X1", "w1")])
                for _ in range(3):  # X0 ends; its run enters the history the next tick plans with
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["shards"][0]["state"], "done")
                start = next(e for e in h.events() if e["ev"] == "start" and e["shard"] == "X1")
                est = start["est"]
                self.assertEqual((est["src"], est["raw"], est["expected_s"], est["cores"], est["mean"]),
                                 ("default", None, 60.0, 2.0, None))
                self.assertEqual(sorted(start["shadow"]), ["default", "model", "raw", "steps"])
                # The history of X now says 100 s, 4 cores, a mean of 2 GiB (one run: no mean yet
                # under 3 runs); X1 keeps what it started with.
                x1 = h.plans[-1]["running"]["X1"]
                self.assertEqual((x1.expected_s, x1.counted_cores, x1.typical_gib, x1.bound_gib),
                                 (60.0, 2.0, est["typical"], est["bound"]))
                h.disp._release_lock()

                # A restart: a second dispatcher on the same home reads the starts back.
                h.disp = h.new_dispatcher()
                with contextlib.redirect_stderr(h.err):
                    h.disp._acquire_lock()
                h.tick()
                self.assertIn("queue default: est_restored 1/1", h.err.getvalue())
                x1 = h.plans[-1]["running"]["X1"]
                self.assertEqual((x1.expected_s, x1.counted_cores, x1.typical_gib, x1.bound_gib, x1.mean_gib),
                                 (60.0, 2.0, est["typical"], est["bound"], None))
                # X1 ends after the restart: its shadow line is written with the start's predictions.
                w1 = h.workers["w1"]
                tok = next(iter(w1.units))
                w1.units[tok].update(left=1, receipt=X_RECEIPT)
                for _ in range(2):
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["state"], "done")
                lines = {x["shard"]: x for x in h.shadow_lines()}
                self.assertEqual(sorted(lines), ["X0", "X1"])
                self.assertEqual({k: lines["X1"][k] for k in ("steps", "model", "raw", "default")}, start["shadow"])
                self.assertEqual((lines["X1"]["attempt"], lines["X1"]["machine"], lines["X1"]["state"]), (1, "w1", "done"))
            finally:
                h.close()


if __name__ == "__main__":
    if sys.argv[1:2] == ["--dump-trace"]:  # write main's decisions (run against main's source)
        with tempfile.TemporaryDirectory() as td:
            out = mixed_trace(Path(td))
        Path(sys.argv[2]).write_text(json.dumps(out, indent=1) + "\n")
    elif sys.argv[1:2] == ["--dump-detail"]:  # the estimates of each tick, for the PR's trace diff
        with tempfile.TemporaryDirectory() as td:
            detail: list[Any] = []
            mixed_trace(Path(td), detail)
        Path(sys.argv[2]).write_text("\n".join(json.dumps(d, sort_keys=True) for d in detail) + "\n")
    else:
        unittest.main()
