"""Checks at submission and hints at completion: a project's `[[submit.rule]]` table, `long`
declarations against history, serial submissions, recurring commands without a `profile`, writes
that overlap another job's, and what a finished job's shards used against what they declared."""

from __future__ import annotations

import math
import os
import re
from collections import deque
from dataclasses import dataclass
from typing import Any

from ..util import UsageError
from .manifest import paths_inside, paths_overlap
from .scheduler import job_roots, shard_specs

RULE_ACTIONS = ("refuse", "warn", "prio")
RULE_KEYS = frozenset({"match", "unless", "label", "action", "prio", "message",
                       "no_build_ancestry", "no_build_ancestry_any_kind"})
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
MAX_OVERLAP_LINES = 3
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
        rules.append(SubmitRule(
            action=action,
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


def _overlap_words(mine: str, theirs: str, job_id: str) -> str:
    """Two overlapping paths: equal, or the shorter one is the ancestor."""
    a, b = os.path.normpath(mine), os.path.normpath(theirs)
    if a == b:
        return f"writes {mine} as job {job_id} does"
    if len(a) < len(b):
        return f"writes {mine} contains job {job_id}'s {theirs}"
    return f"writes {mine} is inside job {job_id}'s {theirs}"


def write_overlaps(manifest: dict[str, Any], active_jobs: list[dict[str, Any]]) -> list[str]:
    """One line for each other active job with a queued or running shard whose writes overlap a
    write of `manifest` (an ancestor, a descendant or the same path): such shards never run
    together."""
    mine = [(s["id"], w) for s in manifest.get("shards", []) for w in s.get("writes") or []]
    if not mine:
        return []
    multi = len(manifest.get("shards", [])) > 1
    lines: list[str] = []
    for job in active_jobs:
        live = {s["shard_id"] for s in job.get("shards", []) if s.get("state") in ("pending", "ready", "running")}
        theirs = [w for s in (job.get("manifest") or {}).get("shards", []) if s["id"] in live for w in s.get("writes") or []]
        hit = next(((sid, m, t) for sid, m in mine for t in theirs if paths_overlap(m, t)), None)
        if hit:
            sid, m, t = hit
            lines.append(f"{f'shard {sid} ' if multi else ''}{_overlap_words(m, t, job['id'])}: they will not run together")
    if len(lines) > MAX_OVERLAP_LINES:
        lines = lines[:MAX_OVERLAP_LINES] + [f"... and {len(lines) - MAX_OVERLAP_LINES} more jobs"]
    return lines


def outside_repositories(manifest: dict[str, Any]) -> dict[str, str]:
    """The shards whose working directory or a declared write lies in none of the job's
    repositories (`job_roots`, and the workspace as given), by id, each with the first such path
    named: no host's checkouts hold it."""
    roots = [*job_roots(manifest).values(), str(manifest.get("workspace") or "")]
    roots = [r for r in roots if r]
    got: dict[str, str] = {}
    for s in manifest.get("shards") or []:
        for what, path in [("its working directory", str(s.get("cwd") or manifest.get("workspace") or "")),
                           *(("a write", str(w)) for w in s.get("writes") or [])]:
            if not any(paths_inside(path, r) for r in roots):
                got[s["id"]] = f"{what} {path}"
                break
    return got


def submit_refusals(manifest: dict[str, Any], unreturned: dict[str, str]) -> list[str]:
    """Why submit refuses a job with a commit, one line per shard, each naming what to change:
    a working directory or a write outside the job's repositories (`outside_repositories`: a
    per-machine directory is a variable of the machine's config, a second repository is named in
    queue.toml), and a task whose writes cannot come back as a result (`unreturned`, from
    `results.classify_writes`: one the checkout's ignore rules exclude, or one in a second
    repository). Empty: the job may be queued."""
    outside = outside_repositories(manifest)
    lines = [f"shard {sid}: {where} lies outside the job's repositories (its workspace's and its queue.toml's "
             "[repositories]): use a variable of the machine's config for a per-machine directory such as a "
             "cache ([machine] env), or name the repository in queue.toml's [repositories]"
             for sid, where in outside.items()]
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


def writes_holder(job: dict[str, Any], shard_id: str, active_jobs: list[dict[str, Any]]) -> str | None:
    """For a shard waiting on `writes`: the running shard it waits for, as words, else None."""
    mine = list((shard_specs(job).get(shard_id) or {}).get("writes") or [])
    for other in active_jobs:
        specs = shard_specs(other)
        for sh in other.get("shards", []):
            if sh.get("state") != "running" or (other["id"], sh["shard_id"]) == (job["id"], shard_id):
                continue
            for t in (specs.get(sh["shard_id"]) or {}).get("writes") or []:
                m = next((m for m in mine if paths_overlap(m, t)), None)
                if m is not None:
                    return f"waits for job {other['id']}/{sh['shard_id']}, which writes {t} (this writes {m})"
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
