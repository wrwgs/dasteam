# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Checks at submission and hints at completion: a project's `[[submit.rule]]` table, `long`
declarations against history, serial submissions, recurring commands without a `profile`, and
what a finished job's shards used against what they declared."""

from __future__ import annotations

import functools
import math
import os
import re
import shlex
from collections import deque
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from ..util import UsageError
from .manifest import paths_inside, paths_overlap
from .scheduler import fetched_needed, job_roots, run_host, shard_specs

RULE_ACTIONS = ("refuse", "warn", "prio")
RULE_KEYS = frozenset({"match", "unless", "label", "action", "prio", "message",
                       "no_build_ancestry", "no_build_ancestry_any_kind", "require_env"})
# A rule may lower a job's default class; `high` needs a reason and an architect's approval.
RULE_PRIOS = ("medium", "low")

# A declared `long` is dropped when the command's typical run is under this fraction of `long_step_s`.
LONG_UNNEEDED_FRACTION = 0.3
# The same submitter's jobs of one command family within this window count as a serial submission.
SERIAL_WINDOW_S = 600.0
SERIAL_HINT_AT = 3
# Result hints: a shard is judged on its cores once it ran this long; a single-shard job this short
# need not have gone through the queue.
CORES_MIN_WALL_S = 30.0
TINY_WALL_S = 10.0
# A shard without `profile` is noted when its command has fewer runs than PROFILE_HINT_EXACT_RUNS in
# the history window while its family has at least PROFILE_HINT_FAMILY_RUNS runs spread over at
# least PROFILE_HINT_FAMILY_KEYS commands: a recurring command whose history fragments.
PROFILE_HINT_EXACT_RUNS = 3
PROFILE_HINT_FAMILY_RUNS = 20
PROFILE_HINT_FAMILY_KEYS = 5
PROFILE_HINT_FAMILIES_SHOWN = 3


@dataclass(frozen=True)
class SubmitRule:
    """One `[[submit.rule]]` of a project's `queue.toml`."""

    action: str
    message: str
    match: re.Pattern[str] | None = None
    unless: re.Pattern[str] | None = None
    label: re.Pattern[str] | None = None
    prio: str | None = None
    no_build_ancestry: bool = False
    no_build_ancestry_any_kind: bool = False
    require_env: tuple[tuple[str, str], ...] = ()

    def env_met(self, shard: dict[str, Any]) -> bool:
        """Whether the shard sets every `require_env` variable to its value: in its environment
        (recipe and submit), or in assignment words at the very start of a command string
        (`KEY=value cmd ...`). It guards against forgetting, not against a command that unsets or
        changes the variable later."""
        env = {k: str(v) for k, v in (shard.get("env") or {}).items() if k not in (shard.get("unset_env") or ())}
        cmd = shard["cmd"]
        if isinstance(cmd, str):
            # The first line only: an assignment reaches just the command written after it.
            try:
                words = shlex.split(cmd.replace("\\\n", " ").partition("\n")[0])
            except ValueError:
                words = []
            leading: dict[str, str] = {}
            for word in words:
                name, eq, value = word.partition("=")
                if not eq or not name.isidentifier():
                    if not word.startswith((";", "&", "|", "<", ">", "(", ")")):
                        env.update(leading)
                    break
                leading[name] = value
        return all(env.get(k) == v for k, v in self.require_env)

    def applies(self, cmd_text: str, job_label: str) -> bool:
        if self.match is not None and not self.match.search(cmd_text):
            return False
        if self.label is not None and not self.label.search(job_label):
            return False
        return not (self.unless is not None and self.unless.search(cmd_text))


def _compile(where: str, key: str, val: Any) -> re.Pattern[str] | None:
    if val is None:
        return None
    if not isinstance(val, str) or not val:
        raise UsageError(f"{where}: '{key}' must be a non-empty regex string")
    try:
        return re.compile(val)
    except re.error as e:
        raise UsageError(f"{where}: bad '{key}' regex {val!r}: {e}") from e


def parse_submit_rules(raw: Any, source: str) -> list[SubmitRule]:
    """Validate the `[submit]` table of a `queue.toml` and return its rules in order."""
    if raw is None:
        return []
    if not isinstance(raw, dict) or set(raw) - {"rule"}:
        raise UsageError(f"{source}: [submit] holds only [[submit.rule]] entries")
    items = raw.get("rule") or []
    if not isinstance(items, list):
        raise UsageError(f"{source}: submit.rule must be an array of tables ([[submit.rule]])")
    rules: list[SubmitRule] = []
    for i, item in enumerate(items):
        where = f"{source}: submit.rule[{i}]"
        if not isinstance(item, dict):
            raise UsageError(f"{where}: must be a table")
        unknown = sorted(set(item) - RULE_KEYS)
        if unknown:
            raise UsageError(f"{where}: unknown key(s) {', '.join(unknown)} (allowed: {', '.join(sorted(RULE_KEYS))})")
        action = item.get("action")
        if action not in RULE_ACTIONS:
            raise UsageError(f"{where}: action must be one of {', '.join(RULE_ACTIONS)} (got {action!r})")
        match = _compile(where, "match", item.get("match"))
        label = _compile(where, "label", item.get("label"))
        if match is None and label is None:
            raise UsageError(f"{where}: needs 'match' (command) or 'label' (job label)")
        prio = item.get("prio")
        if action == "prio":
            if prio not in RULE_PRIOS:
                raise UsageError(f"{where}: action 'prio' needs prio = {' or '.join(map(repr, RULE_PRIOS))}")
        elif prio is not None:
            raise UsageError(f"{where}: 'prio' is only for action 'prio'")
        message = item.get("message")
        if action != "prio" and (not isinstance(message, str) or not message.strip()):
            raise UsageError(f"{where}: action {action!r} needs a 'message'")
        conditions = {}
        for key in ("no_build_ancestry", "no_build_ancestry_any_kind"):
            value = item.get(key, False)
            if not isinstance(value, bool):
                raise UsageError(f"{where}: '{key}' must be a boolean")
            conditions[key] = value
        require = item.get("require_env", {})
        if not isinstance(require, dict) or not all(
                k.isidentifier() and isinstance(v, str) for k, v in require.items()) or ("require_env" in item and not require):
            raise UsageError(f'{where}: \'require_env\' must be a non-empty table of variable = "value"')
        if require and action == "prio":
            raise UsageError(f"{where}: 'require_env' is for actions 'refuse' and 'warn'")
        rules.append(SubmitRule(
            action=action,
            require_env=tuple(require.items()),
            message=" ".join(str(message or "").split()),
            match=match,
            unless=_compile(where, "unless", item.get("unless")),
            label=label,
            prio=prio,
            no_build_ancestry=conditions["no_build_ancestry"],
            no_build_ancestry_any_kind=conditions["no_build_ancestry_any_kind"],
        ))
    return rules


def cmd_text(cmd: list[str] | str) -> str:
    """The command a rule's regexes see: a string as given, an argv joined by spaces."""
    return cmd if isinstance(cmd, str) else " ".join(cmd)


def _has_build_ancestor(manifest: dict[str, Any]) -> dict[str, bool]:
    """For each shard, whether a build is among its direct or transitive `after` ancestors.

    The manifest has already been validated, so every shard is reached and every ancestor's flag is
    known before its descendants are visited.
    """
    shards = manifest.get("shards", [])
    by_id = {s["id"]: s for s in shards}
    children = {s["id"]: [] for s in shards}
    indegree = {}
    for sh in shards:
        after = sh.get("after") or []
        indegree[sh["id"]] = len(after)
        for dep in after:
            children[dep].append(sh["id"])

    pending = deque(s["id"] for s in shards if indegree[s["id"]] == 0)
    has_build_ancestor: dict[str, bool] = {}
    while pending:
        sid = pending.popleft()
        sh = by_id[sid]
        has_build_ancestor[sid] = any(
            by_id[dep].get("kind") == "build" or has_build_ancestor[dep]
            for dep in sh.get("after") or []
        )
        for child in children[sid]:
            indegree[child] -= 1
            if indegree[child] == 0:
                pending.append(child)
    return has_build_ancestor


@dataclass
class RuleOutcome:
    prio: str | None  # the class a `prio` rule gives the job, when the submitter gave none
    notes: list[str]  # warn rules' messages, one line each
    allowed: list[str]  # refuse rules overridden by --allow


def apply_submit_rules(
    rules: list[SubmitRule], manifest: dict[str, Any], *, label: str, prio_given: bool, allow: str | None
) -> RuleOutcome:
    """Check every shard of `manifest` against the project's rules. A `refuse` rule fails the
    submission unless `allow` (a reason) is given; `warn` rules return their messages; the first
    matching `prio` rule names the job's class when the submitter passed none."""
    out = RuleOutcome(prio=None, notes=[], allowed=[])
    build_ancestor = (_has_build_ancestor(manifest)
                      if any(rule.no_build_ancestry or rule.no_build_ancestry_any_kind for rule in rules) else {})
    for rule in rules:
        hits = [s["id"] for s in manifest.get("shards", [])
                if rule.applies(cmd_text(s["cmd"]), label)
                and not (rule.require_env and rule.env_met(s))
                and (not rule.no_build_ancestry
                     or (s.get("kind") != "build" and not build_ancestor[s["id"]]))
                and (not rule.no_build_ancestry_any_kind or not build_ancestor[s["id"]])]
        if not hits:
            continue
        more = f" (and {len(hits) - 1} more shards)" if len(hits) > 1 else ""
        if rule.action == "refuse":
            if not allow:
                raise UsageError(f"shard {hits[0]}{more}: {rule.message} "
                                 '(refused by a queue.toml rule; override with --allow "<reason>")')
            out.allowed.append(f"shard {hits[0]}{more}: {rule.message}")
        elif rule.action == "warn":
            out.notes.append(f"shard {hits[0]}{more}: {rule.message}")
        elif rule.action == "prio" and not prio_given and out.prio is None:
            out.prio = rule.prio
    return out


def drop_unneeded_long(manifest: dict[str, Any], history: Any, long_step_s: float) -> list[str]:
    """Drop `long` from shards whose history says they typically run well under `long_step_s`;
    return one note per dropped declaration. Without history a declaration stands."""
    notes: list[str] = []
    limit = LONG_UNNEEDED_FRACTION * long_step_s
    for sh in manifest.get("shards", []):
        if not sh.get("long"):
            continue
        typical = history.typical_s(sh["key_exact"], sh["key_family"])
        if typical is not None and typical < limit:
            sh["long"] = None
            notes.append(f"shard {sh['id']}: declares long but typically runs {typical:.0f}s "
                         f"(under {limit:.0f}s): 'long' dropped")
    return notes


def _families(manifest: dict[str, Any]) -> frozenset[str]:
    return frozenset(str(s.get("key_family") or "") for s in manifest.get("shards", []))


def _ordinal(n: int) -> str:
    suffix = "th" if 10 <= n % 100 <= 20 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suffix}"


def serial_hint(recent_jobs: list[dict[str, Any]], *, who: str, manifest: dict[str, Any], now: float) -> str | None:
    """A hint when `who` submits the third (or a later) job of the same command families within
    SERIAL_WINDOW_S: independent runs belong in one manifest, one shard each."""
    fams = _families(manifest)
    similar = sum(
        1 for j in recent_jobs
        if str(j.get("who") or "").lower() == who.lower()
        and now - float(j.get("created_at") or 0.0) <= SERIAL_WINDOW_S
        and _families(j.get("manifest") or {}) == fams
    )
    n = similar + 1
    if n < SERIAL_HINT_AT:
        return None
    return (f"{_ordinal(n)} similar job in {SERIAL_WINDOW_S / 60:.0f} min: "
            "submit independent runs together as one manifest (one shard each)")


def fragmenting_family(spec: dict[str, Any], history: Any) -> tuple[int, int] | None:
    """For a shard without `profile` whose command has few runs while its family recurs under many
    commands: the family's (runs, commands) in the history window; else None."""
    if spec.get("profile") or history.exact_runs(spec["key_exact"]) >= PROFILE_HINT_EXACT_RUNS:
        return None
    runs, keys = history.family_spread(spec["key_family"])
    if runs < PROFILE_HINT_FAMILY_RUNS or keys < PROFILE_HINT_FAMILY_KEYS:
        return None
    return runs, keys


def profile_hint(manifest: dict[str, Any], history: Any) -> str | None:
    """Mark each shard of `manifest` that `fragmenting_family` picks (`unprofiled`, logged with its
    start) and return one note naming the largest of their families, or None."""
    fams: dict[str, tuple[int, int]] = {}
    n = 0
    for sh in manifest.get("shards", []):
        spread = fragmenting_family(sh, history)
        if spread is None:
            continue
        sh["unprofiled"] = True
        fams[sh["key_family"]] = spread
        n += 1
    if not n:
        return None
    top = sorted(fams.items(), key=lambda kv: (-kv[1][0], kv[0]))
    named = [f"{fam}: {runs} runs under {keys} keys" for fam, (runs, keys) in top[:PROFILE_HINT_FAMILIES_SHOWN]]
    if len(top) > PROFILE_HINT_FAMILIES_SHOWN:
        named.append(f"{len(top) - PROFILE_HINT_FAMILIES_SHOWN} more families")
    if n > 1:
        what, them, their = f"{n} shards run recurring commands", "them", "their"
    else:
        what, them, their = "1 shard runs a recurring command", "it", "its"
    return (f"{what} without a profile ({'; '.join(named)}): "
            f"declare `profile` on {them} so {their} runs share one history")


def repository_roots(manifest: dict[str, Any]) -> list[str]:
    """The trees of the job's repositories (`job_roots`) and the workspace as given, resolved."""
    return [os.path.realpath(r) for r in (*job_roots(manifest).values(), str(manifest.get("workspace") or "")) if r]


def _outside(path: str, roots: list[str]) -> bool:
    """Whether `path`, its symlinks resolved, lies in none of the resolved `roots`: a path spelled
    through a symlink into one is inside, one through a symlink that leaves it is not."""
    return not any(paths_inside(os.path.realpath(path), r) for r in roots)


def outside_repositories(manifest: dict[str, Any]) -> dict[str, str]:
    """The shards whose working directory or a declared write lies in none of the job's
    repositories (`repository_roots`), by id, each with the first such path named: no host's
    checkouts hold it."""
    roots = repository_roots(manifest)
    got: dict[str, str] = {}
    for s in manifest.get("shards") or []:
        for what, path in [("its working directory", str(s.get("cwd") or manifest.get("workspace") or "")),
                           *(("a write", str(w)) for w in s.get("writes") or [])]:
            if not path or _outside(path, roots):
                got[s["id"]] = f"{what} {path}"
                break
    return got


HostPaths = dict[str, dict[str, str]]  # by shard id and variable: a path of this machine


def host_paths(manifest: dict[str, Any], names: Iterable[str], shell: Mapping[str, str] | None = None) -> HostPaths:
    """The paths of this machine that the shards' `env` gives the project's variables (`names`,
    `QueueGraph.project_env_names`): the absolute paths that exist here. Any other value is the
    project's business. `shell`: the submitter's values a recipe's compilation gave every shard
    (`QueueGraph.compile_raw`), left out: no shard states them."""
    declared, here = list(names), functools.cache(lambda p: os.path.isabs(p) and os.path.exists(p))
    got: HostPaths = {}
    for s in manifest.get("shards") or []:
        env = s.get("env") or {}
        paths = {n: str(env[n]) for n in declared
                 if env.get(n) and here(str(env[n])) and str(env[n]) != (shell or {}).get(n)}
        if paths:
            got[s["id"]] = paths
    return got


def env_refusals(stated: HostPaths, roots: Iterable[str]) -> list[str]:
    """Why submit refuses the shards that state a path of this machine outside the job's
    repositories, whose trees are `roots`, for a project variable (`stated`, from `host_paths`
    before the submitter's values are carried): another machine that runs the shard has no such
    file. One line per shard, naming the variables and what to change."""
    trees = [os.path.realpath(r) for r in roots if r]
    out = functools.cache(lambda p: _outside(p, trees))
    return [f"shard {sid}: its env states {', '.join(bad)}, outside the job's repositories, which only this machine "
            "has: delete it from the shard's env if the shard does not need it, or name a path in the job's checkout "
            "(a file the job builds there, or one of a repository named in queue.toml's [repositories]); a "
            "per-machine path is a variable of the machine's config ([machine] env)"
            for sid, paths in stated.items() if (bad := [f"{n}={p}" for n, p in paths.items() if out(p)])]


def carried_env_note(paths: HostPaths, stated: HostPaths, roots: Iterable[str]) -> str | None:
    """One note naming the variables among `paths` (`host_paths` of the job as it is queued) that no
    shard states and whose path lies outside the job's repositories (`roots`): the submitter's shell
    holds them. No refusal: a shard may not read them, or set its own."""
    trees = [os.path.realpath(r) for r in roots if r]
    carried = {(n, p) for sid, got in paths.items() for n, p in got.items() if n not in stated.get(sid, {})}
    bad = [f"{n}={p}" for n, p in sorted(carried) if _outside(p, trees)]
    if not bad:
        return None
    return (f"carried from your shell, outside the job's repositories: {', '.join(bad)}; a shard that reads it finds "
            "it on this machine only: point it at the job's trees, or unset it")


def submit_refusals(manifest: dict[str, Any], unreturned: dict[str, str],
                    stated: HostPaths) -> list[str]:
    """Why submit refuses a job with a commit, one line per shard and reason, each naming what to change:
    a working directory or a write outside the job's repositories (`outside_repositories`: a
    per-machine directory is a variable of the machine's config, a second repository is named in
    queue.toml), a project variable stated as a path of this machine outside them (`stated`,
    `env_refusals`), and a task whose writes cannot come back as a result (`unreturned`, from
    `results.classify_writes`: one the checkout's ignore rules exclude, or one in a second
    repository). Empty: the job may be queued."""
    outside = outside_repositories(manifest)
    lines = [f"shard {sid}: {where} lies outside the job's repositories (its workspace's and its queue.toml's "
             "[repositories]): use a variable of the machine's config for a per-machine directory such as a "
             "cache ([machine] env), or name the repository in queue.toml's [repositories]"
             for sid, where in outside.items()]
    lines += env_refusals(stated, repository_roots(manifest))
    for sid, why in sorted(unreturned.items()):
        if sid in outside:
            continue
        if why == "writes-ignored":
            lines.append(f"shard {sid}: it declares a write that the checkout's ignore rules exclude, which no result "
                         "carries back: declare it a build (kind = \"build\", its outputs stay with the host that "
                         "built it) or stop ignoring the path")
        else:
            lines.append(f"shard {sid}: it declares a write in a second repository, and results come back only into "
                         "the job's own repository: declare it a build (kind = \"build\") if those are build "
                         "outputs, or write into the job's repository")
    return lines


def writes_holder(job: dict[str, Any], shard_id: str) -> str | None:
    """For a shard waiting for what another writes or reads: the running shard of its job it waits for,
    as words, else None (they exclude each other only within one job's tree on one host): a declared
    write of both, or a fetched build both need, which one of them may make again (`fetched_before`)."""
    specs = shard_specs(job)
    mine = list((specs.get(shard_id) or {}).get("writes") or [])
    for sh in job.get("shards", []):
        if sh.get("state") != "running" or sh["shard_id"] == shard_id:
            continue
        for t in (specs.get(sh["shard_id"]) or {}).get("writes") or []:
            m = next((m for m in mine if paths_overlap(m, t)), None)
            if m is not None:
                return f"waits for {sh['shard_id']}, which writes {t} (this writes {m})"
    needed = fetched_needed(job, specs[shard_id]) if shard_id in specs else {}
    for sh in job.get("shards", []) if needed else ():
        if sh.get("state") != "running" or sh["shard_id"] == shard_id or sh["shard_id"] not in specs:
            continue
        spec, host = specs[sh["shard_id"]], run_host(sh.get("attempt_host"))
        both = needed.get(host, frozenset()) & fetched_needed(job, spec).get(host, frozenset())
        if both and "build" in (spec.get("kind"), specs[shard_id].get("kind")):
            does = "may write" if spec.get("kind") == "build" else "reads"
            return f"waits for {sh['shard_id']}, which {does} the outputs of {min(both)} fetched to {host}"
    return None


def result_hints(job: dict[str, Any], long_step_s: float) -> list[str]:
    """At most three short lines on how a finished job used the queue, each only when it applies:
    shards far off their declared cores, shards over `long_step_s` without `long`, and a single
    successful shard too short to need the queue."""
    specs = shard_specs(job)
    ran = [(sh, specs.get(sh["shard_id"]) or {}) for sh in job.get("shards", [])
           if sh.get("state") in ("done", "failed") and sh.get("wall_s")]
    hints: list[str] = []

    off: list[tuple[float, str, int, float, bool]] = []
    for sh, spec in ran:
        wall = float(sh["wall_s"])
        if wall < CORES_MIN_WALL_S or sh.get("cpu_s") is None or not spec.get("cores"):
            continue
        declared, used = int(spec["cores"]), float(sh["cpu_s"]) / wall
        under = declared > 1 and used < declared / 2.0  # one core is the least a shard declares
        over = used > declared * 2.0
        if under or over:
            off.append((abs(math.log(max(used, 0.01) / declared)), sh["shard_id"], declared, used, under))
    if off:
        _, sid, declared, used, _ = max(off)
        worst = f"{sid} declared {declared}, used {used:.1f}"
        if len(off) == 1:
            hints.append(f"cores: {worst}")
        else:
            n_under = sum(1 for o in off if o[4])
            hints.append(f"cores: {len(off)} shards off their declared cores "
                         f"({n_under} under half, {len(off) - n_under} over twice); worst: {worst}")

    over_long = [(float(sh["wall_s"]), sh["shard_id"]) for sh, spec in ran
                 if float(sh["wall_s"]) > long_step_s and not spec.get("long")]
    if over_long:
        wall, sid = max(over_long)
        n = len(over_long)
        hints.append(f"long: {n} shard{'s' if n > 1 else ''} ran over {long_step_s:.0f}s without declaring long, "
                     f"e.g. {sid} {wall:.0f}s")

    shards = job.get("shards", [])
    if (len(shards) == 1 and job.get("state") == "done" and shards[0].get("wall_s") is not None
            and float(shards[0]["wall_s"]) < TINY_WALL_S):
        hints.append(f"ran {float(shards[0]['wall_s']):.0f}s: a command this short need not go through the queue")
    return hints
