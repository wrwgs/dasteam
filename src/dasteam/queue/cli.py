# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Compact-by-default `queue` CLI (queue.toml-parameterized, low-token outputs)."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Collection, Mapping, Sequence

from dataclasses import asdict, replace

from ..config import DasteamConfig, load_config
from ..file_links import dashboard_base_url, link_host, linkify_terminal_refs, stamp_local_paths
from ..machine_names import MachineNames, display_names, read_names
from ..msg.service import LISTENER_RETRY_ERRORS, WaitBackoff
from ..platform.metrics import HostSampler
from ..store.client import open_store
from ..store.db import LocalStore
from ..subagents import unserved
from .. import identity
from ..cli_common import StrictParser, run
from ..util import (
    host_name,
    EX_BUSY,
    EX_TEMPFAIL,
    EX_UNAVAILABLE,
    VALID_QUEUE_PRIOS,
    Conflict,
    NotFound,
    UnknownMethod,
    UsageError,
    flatten_one_line,
    fmt_age,
    fmt_ts,
    now_ts,
    wait_slice_s,
)
from . import attempt_files, blocked, build_estimates, cache_prune, capabilities, checks, results, source
from .dispatcher import BUSY_STALE_S, REMOTE_HOST_PREFIX, TICK_JOBS, Dispatcher
from .gittree import toplevel
from .graph import QueueGraph, discover_queue_file
from .manifest import (
    REMOTE_IGNORED,
    load_manifest_data,
    normalize_cmd_tokens,
    single_shard_manifest,
    size_inputs,
    validate_manifest,
)
from .calibration import Calibrator
from .eventlog import QueueEventLog, outcome_log_path
from .predictor import Predictor, PredictorSwitch, ShardQuery, weights_path
from .model_status import panel, text_lines
from .outcomes import OutcomeScore, accuracy_lines, doubt_counts, memory_line
from .train_status import read_status, status_path
from .rundata import log_files, rebuild
from .runstore import RunStoreError, RunStoreReader, rebuild_owed, runs_path
from .scheduler import (MEMORY_KILL_EXIT, TIMEOUT_EXIT, History, after_closure, effective_prio, extract_error_lines,
                        result_writers, shard_specs)
from .speed import META_KEY as SPEED_KEY, AttemptTimeout, SpeedTable, planning_timeout_s
from .submit_history import SubmitHistory
from .workload_model import shard_tokens
from .worker import WORKER_STALE_S, QueueWorker


class StrictQueueParser(StrictParser):
    name = "queue"


WHO_HELP = "who acts: your own name (or prefix the command with QUEUE_WHO=NAME); default: your CLI session"


def _wait_slice(store: Any, args: argparse.Namespace) -> float:
    """The slice of `queue wait` (`wait_slice_s`). `--slice` or `DASTEAM_WAIT_SLICE` decides it
    without an identity; otherwise the waiter's identity does (a sub-agent's default slice), so an
    ambiguous CLI session is refused, while no identity at all waits without a slice."""
    if args.slice is not None or os.environ.get("DASTEAM_WAIT_SLICE"):
        return wait_slice_s(None, args.slice)
    return wait_slice_s(_known_who(store, args.who))


def _known_who(store: Any, explicit: str | None) -> str | None:
    """Who acts (`identity.known_who`: --who, QUEUE_WHO, the CLI session, DASTEAM_AS), when any
    source names someone; None when none does. Only a command that uses the identity calls this:
    a read-only command (list, show, status, workers, ...) never resolves one, so it is never
    refused for an ambiguous session."""
    return identity.known_who(store, explicit, flag="--who", env="QUEUE_WHO")


def _resolve_who(store: Any, explicit: str | None) -> str:
    """Resolve the submitter once for ownership, refusals, approvals and default result mail
    (`_known_who`); refused when no source names one."""
    if who := _known_who(store, explicit):
        return who
    raise UsageError(
        "submitter unknown: pass --who NAME or prefix the command with QUEUE_WHO=NAME "
        "(or set DASTEAM_AS, or submit from a joined msg session)"
    )


def _teams_of(store: Any, agent: str) -> list[str]:
    """The teams of `agent`'s active session; a sub-agent without its own, its parent's."""
    sess = store.get_session(agent=agent) if agent else None
    topics = list((sess or {}).get("topics") or [])
    if not topics and "." in agent:
        parent = store.get_session(agent=agent.split(".", 1)[0])
        topics = list((parent or {}).get("topics") or [])
    return topics


def _team(store: Any, args: argparse.Namespace, who: str) -> str:
    """The job's team: --team, else the submitter's team; `default` for a submitter in none."""
    if args.team:
        return args.team
    teams = _teams_of(store, who)
    if len(teams) > 1:
        raise UsageError(f"{who} is in {', '.join(teams)}: pass --team")
    return teams[0] if teams else "default"


def _notify_target(store: Any, args: argparse.Namespace, who: str, team: str) -> tuple[str | None, str | None]:
    """Who gets the job's result as mail, and in which topic. By default the submitter, when it
    is a joined team member and does not block on the job with --wait; the topic defaults to the
    job's team when the recipient is in it, else the recipient's one team."""
    if getattr(args, "no_notify", False):
        return None, None
    to = args.notify or (None if args.wait else who)
    if not to:
        return None, None
    topic = args.notify_topic
    if not topic:
        first = to.split(",")[0].strip()
        teams = _teams_of(store, first)
        if team in teams or len(teams) == 1:
            topic = team if team in teams else teams[0]
        elif teams:
            raise UsageError(f"{first} is in {', '.join(teams)}: pass --notify-topic")
        elif args.notify:
            raise UsageError(f"--notify {to}: no session to take the topic from; pass --notify-topic")
    return (to, topic) if topic else (None, None)


def _notify_on(args: argparse.Namespace) -> str:
    """When the result is mailed: `fail` (failures only); `terminal` (each result at once: an
    explicit --notify or --each-result); else `batch` (a failure at once, successes together
    once the submitter has no other job queued or running in the queue, see the dispatcher)."""
    if args.on_fail_only:
        return "fail"
    return "terminal" if (args.notify or args.each_result) else "batch"


EACH_RESULT_HELP = ("mail this job's result as soon as it ends (default: a success waits for your other jobs in the "
                    "queue and comes in one mail with theirs, at most 60s later; --notify implies this)")

EXCLUSIVE_HELP = ("why the job needs its host to itself (exclusive shards wait for an architect's approval; "
                  "required when the job has exclusive shards)")
REASON_HELP = ("why the job needs high priority (required with --prio high; it runs as medium "
               "until an architect approves)")
ALLOW_HELP = "why a queue.toml submit rule that refuses this job does not apply (stored with the job)"
UNPINNED_HELP = ("take this second repository (queue.toml [repositories]) as it is, not at the commit the "
                 "workspace pins: for work on that repository itself (repeatable); needs --unpinned-reason")
AFTER_HELP = ("with --no-writes: the command needs no build (its shard states after = []); a command that "
              "needs a build goes in a recipe or a manifest with that build shard")


def single_after_missing(label: str) -> str:
    """The refusal of a single command whose shard is no build (`--no-writes`) and that states no
    `after`: the one option that states it, and where a command that needs a build goes."""
    job = f"job {label!r}" if label else "its job (no label)"
    return (f"shard 'main' of {job} states no 'after': pass --after none if the command needs no build; "
            "a command that needs a build goes in a recipe or a manifest with that build shard")


def _exclusive_shards(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    return [s for s in manifest.get("shards", []) if (s.get("pools") or {}).get("exclusive", 0) > 0]


def _approval(store: Any, *, reason: str | None, exclusive_reason: str | None, manifest: dict[str, Any],
              who: str, team: str, prio: str, as_owner: bool = False) -> tuple[str | None, str | None]:
    """(approval, approved_by) for a job in class `prio`, asked by `who`: at submit, and when
    `queue prio` raises a job to high. An exclusive shard holds its host and a `high` job runs
    ahead of everyone's, both of which the team's architect signs off (one approval covers
    both): the request needs a reason (`reason` for high, `exclusive_reason` for exclusive
    shards), and stays pending until `queue approve` unless `who` is an architect of the team, or
    `as_owner`: the owner at the dashboard (`change_prio` from its job menu; never the CLI, whose
    `--who` is unverified), who decides it alone."""
    exclusive = bool(_exclusive_shards(manifest))
    if exclusive_reason and not exclusive:
        raise UsageError("--exclusive: the job has no exclusive shard (`pools = { exclusive = 1 }`)")
    if exclusive and not (exclusive_reason or "").strip():
        raise UsageError('exclusive shards hold their host and need an architect\'s approval: '
                         'say why with --exclusive "<reason>" (A/B comparisons interleaved in one job need no quiet machine)')
    if reason is not None and prio != "high":
        raise UsageError("--reason: only for --prio high")
    if prio == "high" and not (reason or "").strip():
        raise UsageError('high priority needs an architect\'s approval: say why with --reason "<reason>" '
                         "(until approved the job runs as medium)")
    if not exclusive and prio != "high":
        return None, None
    if as_owner:
        return "approved", who
    architects = store.team_architects(topic=team)
    if who.lower() in {a.lower() for a in architects}:
        return "approved", who
    if not architects:
        what = "exclusive shards" if exclusive else "high priority"
        raise UsageError(f"{what} need an architect's approval and team {team} has none")
    return "pending", None


def _asks(job: dict[str, Any]) -> tuple[bool, bool]:
    """(asks for high priority, has exclusive shards): what an approval of `job` decides."""
    return job.get("prio") == "high", bool(_exclusive_shards(job["manifest"]))


def _asked_words(job: dict[str, Any]) -> str:
    high, excl = _asks(job)
    return " and ".join(w for w, on in (("high priority", high), ("a whole host", excl)) if on)


def _linkify_tty(config: DasteamConfig, text: str) -> str:
    if not text or not sys.stdout.isatty():
        return text
    return linkify_terminal_refs(text, dashboard_base_url(config), enabled=True)


def _request_approval(store: Any, queue_name: str, job: dict[str, Any], asker: str | None = None,
                      *, machine: str | None = None) -> None:
    """Ask the team's architects to decide on `job`'s exclusive shards and/or its high priority,
    on behalf of `asker` (default: the job's submitter; else whoever raised it with `queue prio`)."""
    team = job["team"]
    asker = asker or job["who"]
    high, excl = _asks(job)
    reasons = job["manifest"].get("reasons") or {}
    shards = _exclusive_shards(job["manifest"]) if excl else job["manifest"].get("shards", [])
    minutes = sum(float(s.get("expected_s") or 0.0) for s in shards) / 60.0
    lines: list[str] = []
    if excl:
        lines.append(f"{asker} asks for exclusive use of the machine for job {job['id']} ({job['label']}): "
                     f"{len(shards)} exclusive shard(s), about {minutes:.0f} min in all, during which nothing else runs.")
    if high:
        until = (_BUSY_PENDING if job.get("busy_admission") == "admitted" else "until approved it runs as medium")
        lines.append(f"{asker} asks for high priority for job {job['id']} ({job['label']}); {until}.")
    for key, on in (("exclusive", excl), ("high", high)):
        if on:
            lines.append(f"Why{f' {key}' if high and excl else ''}: {flatten_one_line(str(reasons.get(key) or ''))}")
    deny_note = "" if excl else " (it then stays at medium)"
    if job.get("busy_admission") == "admitted":
        deny_note = " (while the queue is busy, this refuses the job)"
    lines.append(f"Approve: queue approve {job['id']}\nDeny: queue deny {job['id']} \"<reason>\"{deny_note}")
    body = "\n".join(lines)
    if machine:
        body = stamp_local_paths(body, machine)
    route = store.route_recipients(topic=team, agents=store.team_architects(topic=team))
    msg = store.send_message(
        topic=team,
        sender=f"queue.{queue_name}",
        to=route["to"],
        kind="approval",
        subject=f"[queue] {asker} asks for {_asked_words(job)}: job {job['id']}",
        body=body,
        job_id=job["id"],
    )
    if msg and msg.get("id") is not None:
        try:
            store.set_approval_message(job_id=job["id"], message_id=int(msg["id"]))
        except UnknownMethod:
            pass


def _tell_managers_of_pin(store: Any, queue_name: str, job: dict[str, Any], *, machine: str | None = None) -> str:
    """Tell the managers of the pinned `job`'s team of its pin: one passive mail (fyi: it wakes no
    one) from the queue for the job, naming who pinned it, the job, the host and the reason.
    Returns the submit's note: to whom it went, or why to no one (the job has no team, its team
    no manager, or the mail failed; the job is queued either way)."""
    team, pin = job["team"], job["manifest"]["pin"]
    try:
        managers = store.route_recipients(topic=team, agents=[], managers=True)["to"]
        if not managers:
            why = "the job has no team" if team == "default" else f"team {team} has no manager"
            return f"pinned to {pin['host']}; no manager is told of the pin: {why}"
        body = f"{job['who']} pinned job {job['id']} ({job['label']}) to {pin['host']}: {pin['reason']}"
        if machine:
            body = stamp_local_paths(body, machine)
        store.send_message(
            topic=team,
            sender=f"queue.{queue_name}",
            to=managers,
            kind="queue-pin",
            priority="fyi",
            subject=f"[queue] {job['who']} pinned job {job['id']} to {pin['host']}",
            body=body,
            job_id=job["id"],
        )
    except Exception as e:  # the job is queued: a mail that failed does not undo it
        return f"pinned to {pin['host']}; the managers of team {team} were not told of the pin: {e}"
    return f"pinned to {pin['host']}; told {', '.join(managers)} (manager{'s' if len(managers) > 1 else ''} of {team})"


# A high job admitted while the queue is busy (`busy_admission = admitted`) waits for the decision.
_BUSY_PENDING = "the queue is busy: it starts nothing until approved, and a denial while it is busy refuses it"


def _pending_words(job: dict[str, Any]) -> str:
    high, excl = _asks(job)
    if job.get("busy_admission") == "admitted":
        return f"; {_BUSY_PENDING}"
    if excl:
        return "; its exclusive shards wait for an architect's approval" + (" (it runs as medium until then)" if high else "")
    return "; it runs as medium until an architect approves high"


def _decide(store: Any, queue_name: str, args: argparse.Namespace, approve: bool, *, machine: str | None = None) -> int:
    job = store.get_job(job_id=args.job_id)
    if not job:
        raise UsageError(f"job {args.job_id!r} not found")
    me = _resolve_who(store, args.who)
    if me.lower() not in {a.lower() for a in store.team_architects(topic=job["team"])}:
        raise UsageError(f"only an architect of team {job['team']} decides on approvals")
    high, excl = _asks(job)
    # A job admitted only because it asked for high while the queue was busy is refused as busy
    # when denied while the queue still is; denied once the queue has room, the present rule holds.
    refuse = not approve and job.get("busy_admission") == "admitted" and _busy_now(store, job["queue_name"]) is not None
    store.approve_job(job_id=job["id"], by=me, approve=approve, cancel=excl, refuse_busy=refuse)
    words = (args.note if approve else " ".join(args.reason)).strip()
    if approve:
        verdict = "approved"
    elif refuse:
        _add_room_waiter(store, job["queue_name"], job["who"], job["team"], job["label"])
        verdict = ("denied (the queue is busy: the job is refused and not run; you get one queue_room mail "
                   "when the queue has room, then submit it again)")
    else:
        verdict = "denied (the job is cancelled)" if excl else "denied (the job runs as medium)"
    what = " and ".join(w for w, on in (("high priority", high), ("the exclusive shards", excl)) if on)
    body = f"{me} {verdict} {what} of job {job['id']} ({job['label']})" + (f": {words}" if words else ".")
    if machine:
        body = stamp_local_paths(body, machine)
    route = store.route_recipients(topic=job["team"], agents=[job["notify_to"] or job["who"]])
    store.send_message(
        topic=job["notify_topic"] or job["team"],
        sender=f"queue.{queue_name}",
        to=route["to"],
        kind="approval",
        subject=f"[queue] job {job['id']} {verdict.split(' ')[0]} by {me}",
        body=body,
    )
    print(f"{job['id']} {verdict.split(' ')[0]}")
    return 0


def change_prio(store: Any, queue_name: str, *, job_id: str, prio: str, who: str,
                reason: str | None = None, as_owner: bool = False, machine: str | None = None) -> dict[str, Any]:
    """Move a queued or running job to class `prio` on behalf of `who`: `queue prio`, and the
    dashboard's job menu for the owner. The dispatcher schedules the job's shards that have not
    started in it from its next plan; running shards keep their CPU share. Raising to high asks
    the team's architect exactly as a submit with `--prio high` does (`_approval`,
    `_request_approval`; `reason` says why): until approved the job runs as medium; an architect
    of the team decides it alone. Lowering, and a change between medium and low, need no
    approval. Who may change the job (its submitter, or a manager or architect of its team) is
    checked by the store with the change. `as_owner`: `who` is the owner at the dashboard, behind
    its page token (`Dashboard.change_job_prio`), who changes any job and raises it to high
    without an architect; the CLI never sets it, whatever `--who` names. Raises NotFound for no such job,
    Conflict for a job that has ended, is in `prio` already or waits for an architect's decision.
    Returns the job (`approval`: pending while an architect decides)."""
    if prio not in VALID_QUEUE_PRIOS:
        raise UsageError(f"invalid prio {prio!r} (expected one of {', '.join(VALID_QUEUE_PRIOS)})")
    job = store.get_job(job_id=job_id)
    if not job:
        raise NotFound(f"job {job_id!r} not found")
    jid, old, new = job["id"], job["prio"], prio
    if job["state"] not in ("queued", "running"):
        raise Conflict(f"job {jid} is {job['state']}: only a queued or running job changes class")
    if new == old:
        raise Conflict(f"job {jid} is {old} already")
    if job.get("busy_admission") == "admitted" and job.get("approval") == "pending":
        raise Conflict(f"job {jid} was admitted while the queue was busy because it asks for high: "
                       "it keeps its class until an architect decides")
    exclusive = bool(_exclusive_shards(job["manifest"]))
    if new == "high":
        if exclusive:
            raise UsageError(f"job {jid} has exclusive shards, which their approval decides on: "
                             "submit it with --prio high to ask for both")
        approval, approved_by = _approval(store, reason=reason, exclusive_reason=None, manifest=job["manifest"],
                                          who=who, team=job["team"], prio=new, as_owner=as_owner)
    else:
        if reason is not None:
            raise UsageError("--reason: only for high")
        # An exclusive job's approval stays: it decides on its exclusive shards. Else nothing of
        # the job needs an approval any more.
        approval, approved_by = (job.get("approval"), job.get("approved_by")) if exclusive else (None, None)
    job = store.change_job_prio(job_id=jid, prio=new, old=old, by=who, approval=approval, approved_by=approved_by,
                                reason=reason if new == "high" else None, as_owner=as_owner)
    if approval == "pending" and new == "high":
        _request_approval(store, queue_name, job, asker=who, machine=machine)
    return job


def _change_prio(store: Any, queue_name: str, args: argparse.Namespace, *, machine: str | None = None) -> int:
    """`queue prio` (`change_prio`), as `--who`."""
    job = change_prio(store, queue_name, job_id=args.job_id, prio=args.prio, who=_resolve_who(store, args.who),
                      reason=args.reason, machine=machine)
    if args.json:
        print(json.dumps(job, indent=2))
    else:
        change = job["manifest"]["prio_changes"][-1]
        pend = _pending_words(job) if change["approval"] == "pending" and change["new"] == "high" else ""
        print(f"{job['id']} {change['old']} -> {change['new']}{pend}")
    return 0


def _snapshot_repositories(store: Any, queue_name: str, qcfg: Any, remote: str, snap: source.Snapshot,
                           named: dict[str, str], manifest: dict[str, Any], token: str | None = None,
                           pins: Mapping[str, str] | None = None, unpinned: Collection[str] = (),
                           ) -> tuple[dict[str, source.Snapshot] | None, str | None]:
    """The commits of the job's second repositories (`named`: name -> variable,
    `source.snapshot_repositories`), each of the checkout its variable names in the job's shards;
    None and the reason when the job has none: one cannot be taken, or the shards name two values
    of one variable."""
    values: dict[str, str] = {}
    for name, var in named.items():
        seen = {str(v) for sh in manifest["shards"] if (v := (sh.get("env") or {}).get(var))}
        if len(seen) > 1:
            return None, f"repository {name}: the shards name {len(seen)} values of {var}: " + ", ".join(sorted(seen))
        if seen:
            values[var] = seen.pop()
    return source.snapshot_repositories(
        snap, named, values, remote, ensure_project=lambda p: _queue_project(store, queue_name, p),
        has_commit=lambda p, c: _queue_has_commit(store, queue_name, p, c),
        max_untracked_bytes=int(qcfg.submit_untracked_max_mib * 2**20),
        max_untracked_total_bytes=int(qcfg.submit_untracked_total_mib * 2**20), token=token,
        pins=pins, unpinned=unpinned, dirs=build_estimates.working_dirs(manifest))


def _state_unpinned(raw: dict[str, Any], args: argparse.Namespace) -> None:
    """The flags `--unpinned` and `--unpinned-reason` state the manifest's keys."""
    if args.unpinned is not None:
        raw["unpinned"] = args.unpinned
    if args.unpinned_reason is not None:
        raw["unpinned_reason"] = args.unpinned_reason


def _rules_graph(args: argparse.Namespace, bg: QueueGraph | None, workspace: str) -> QueueGraph | None:
    """The queue.toml whose submit rules apply: --file, else the one found from the job's workspace."""
    if args.queue_file:
        return bg
    found = discover_queue_file(Path(workspace))
    if not found:
        return None
    if bg is not None and bg.path == found.resolve():
        return bg
    return QueueGraph.load(found)


def _busy_of(tick: dict[str, Any] | None) -> dict[str, Any] | None:
    """The busy record of `tick` (`last_tick.busy`) while the queue is busy, from a tick at most
    `BUSY_STALE_S` old: with the dispatcher down, a stale flag refuses nothing."""
    busy = (tick or {}).get("busy")
    if not isinstance(busy, dict) or not busy.get("active"):
        return None
    return busy if now_ts() - float((tick or {}).get("t") or 0.0) <= BUSY_STALE_S else None


def _busy_now(store: Any, queue_name: str) -> dict[str, Any] | None:
    """The queue's busy record while it is busy (see `_busy_of`)."""
    return _busy_of(store.get_queue_meta(queue_name=queue_name, key="last_tick"))


def _add_room_waiter(store: Any, queue_name: str, who: str, team: str, label: str) -> dict[str, Any]:
    """Subscribe the submitter of a job the busy queue refused to one `queue_room` mail, in the
    job's team when it is in it, else in its one team."""
    teams = _teams_of(store, who)
    topic = team if team in teams or not teams else teams[0]
    return store.add_room_waiter(queue_name=queue_name, who=who, topic=topic, label=label)


def _busy_words(busy: dict[str, Any]) -> str:
    parts: list[str] = []
    has_flags = "active_core_h" in busy or "active_shards" in busy
    if busy.get("active_core_h") or not has_flags:
        parts.append(
            f"{float(busy.get('waiting_core_h') or 0.0):.1f} core-h waiting "
            f"(busy above {float(busy.get('busy_core_h') or 0.0):g}, room at {float(busy.get('room_core_h') or 0.0):g})"
        )
    if busy.get("active_shards"):
        parts.append(
            f"{int(busy.get('waiting_shards') or 0)} shards waiting "
            f"(busy above {int(busy.get('busy_shards') or 0)}, room at {int(busy.get('room_shards') or 0)})"
        )
    return ", ".join(parts)


def _queue_project(store: Any, queue_name: str, project: str) -> str | None:
    """Have the coordinator create `project`'s repository (`queue_project`): why it could not, or
    None. A store daemon from before it is refused: the submit stops, as its job would carry no
    commit."""
    try:
        return store.queue_project(queue_name=queue_name, project=project)
    except UnknownMethod:
        raise UsageError("the store daemon has no queue_project, which creates a job's repository on the "
                         "coordinator: restart it on the current dasteam; nothing was submitted") from None


def _queue_has_commit(store: Any, queue_name: str, project: str, commit: str) -> bool:
    """Whether the coordinator's repository of `project` holds `commit` (`queue_has_commit`); a
    store daemon from before it answers no, and the commit is pushed."""
    try:
        return bool(store.queue_has_commit(queue_name=queue_name, project=project, commit=commit))
    except UnknownMethod:
        return False


def _submit_manifest(
    store: Any,
    args: argparse.Namespace,
    *,
    queue_name: str,
    qcfg: Any,
    remote: str | None,
    machine: str,
    manifest: dict[str, Any],
    token: str | None = None,
    label: str | None,
    hist: SubmitHistory,
    rules_graph: QueueGraph | None,
    remote_ignored: bool,
    submitted: dict[str, Any],
    shell_env: Mapping[str, str] | None = None,
    began: float,
    recipe: str | None = None,
) -> int:
    """Check and queue a validated manifest (`queue run`, `queue submit`): the project's submit
    rules, the approval a high or exclusive job needs, and hints on stderr; then wait or print.
    `submitted` is the manifest as submitted, before validation, which the job keeps for audit
    (`jobs.submitted`). `machine`: this machine's name (`[machine] name`), where the job's
    results are applied (`source["machine"]`). `token`: the store server's, for an http(s) `remote`
    (`gittree.remote_env`). `shell_env`: the submitter's variables a recipe's compilation put into
    every shard (`QueueGraph.compile_raw`), which the shards do not state. Waiting, it reads the
    machine names before it queues (`display_names`: the brief names the pin's host by its current
    name). `began`: when the command began, and `recipe`, the target of `queue run`: with the times of
    the submission's steps the manifest's `submit`, for the `submitted` event."""
    compiled = now_ts()
    names = display_names(store, "queue") if args.wait else None
    who = _resolve_who(store, args.who)
    if "." in who and (why := unserved(store, who, store.get_session(agent=who))):
        raise UsageError(f"{why}; the job is not queued")
    team = _team(store, args, who)
    notify_to, notify_topic = _notify_target(store, args, who, team)
    if args.allow is not None and not args.allow.strip():
        raise UsageError('--allow needs a reason: --allow "<reason>"')
    rules = rules_graph.submit_rules if rules_graph else []
    outcome = checks.apply_submit_rules(rules, manifest, label=label or "", prio_given=args.prio is not None, allow=args.allow)
    if args.allow and not outcome.allowed:
        raise UsageError("--allow: no queue.toml submit rule refuses this job")
    prio = args.prio or outcome.prio or "medium"
    approval, approved_by = _approval(store, reason=args.reason, exclusive_reason=args.exclusive,
                                      manifest=manifest, who=who, team=team, prio=prio)
    if not remote:
        raise UsageError("a job runs from a commit of its workspace, and this machine names no git server: "
                         "set [machine] remote in its config; the job is not queued")
    pins = rules_graph.repository_pins if rules_graph is not None else {}
    waived = manifest.pop("unpinned", None) or {"repositories": [], "reason": ""}  # kept in `source.repositories`
    unknown = [n for n in waived["repositories"] if n not in pins]
    if unknown:
        raise UsageError(f"unpinned {', '.join(unknown)}: queue.toml's [repositories] pins no such repository "
                         f"(pinned: {', '.join(sorted(pins)) or 'none'}); the job is not queued")
    # Admission control: while the queue is busy only a high job is admitted, at once when approved,
    # else to wait for the decision without starting (`busy_admission`); everything else is refused.
    busy = _busy_now(store, queue_name)
    busy_admission = None
    if busy and prio == "high" and approval == "pending":
        busy_admission = "admitted"
    elif busy and not (prio == "high" and approval == "approved"):
        sub = _add_room_waiter(store, queue_name, who, team, label or "")
        if args.json:
            print(json.dumps({"refused": "busy", "busy": busy, **sub}, indent=2))
        print(f"queue busy: {_busy_words(busy)}; the job is not queued. You get one queue_room mail when the "
              "queue has room: then submit it once, with anything else you held back", file=sys.stderr)
        return EX_BUSY
    notes = [REMOTE_IGNORED] if remote_ignored else []
    notes += (rules_graph.notes if rules_graph else []) + outcome.notes + checks.drop_unneeded_long(manifest, hist, qcfg.long_step_s)
    serial = checks.serial_hint(
        store.list_jobs(queue_name=queue_name, who=who, include_archived=True, limit=50),
        who=who, manifest=manifest, now=now_ts(),
    )
    if serial:
        notes.append(serial)
    unprofiled = checks.profile_hint(manifest, hist)
    if unprofiled:
        notes.append(unprofiled)
    reasons = {"high": args.reason if prio == "high" else None, "exclusive": args.exclusive, "allow": args.allow}
    reasons = {k: flatten_one_line(v) for k, v in reasons.items() if v}
    if reasons:
        manifest["reasons"] = reasons
    env_names = rules_graph.project_env_names() if rules_graph is not None else []
    stated = checks.host_paths(manifest, env_names, shell_env)
    if rules_graph is not None:  # the project's variables as the submitter has them, or absent
        rules_graph.carry_project_env(manifest, os.environ)
    size_inputs(manifest)  # once, here: the dispatcher never reads the inputs
    # The job's commit on the git server (`queue/source.py`), before the job exists.
    commit_from = now_ts()
    snap, why = source.snapshot(manifest["workspace"], remote,
                                ensure_project=lambda p: _queue_project(store, queue_name, p),
                                has_commit=lambda p, c: _queue_has_commit(store, queue_name, p, c),
                                max_untracked_bytes=int(qcfg.submit_untracked_max_mib * 2**20),
                                max_untracked_total_bytes=int(qcfg.submit_untracked_total_mib * 2**20),
                                token=token, read=sorted(set(pins.values())),
                                dirs=build_estimates.working_dirs(manifest))
    named = rules_graph.repositories if rules_graph is not None else {}
    repos: dict[str, source.Snapshot] = {}
    if snap is not None and named:  # the second repositories' commits (`[repositories]`)
        got, why = _snapshot_repositories(store, queue_name, qcfg, remote, snap, named, manifest, token,
                                          pins=pins, unpinned=waived["repositories"])
        if got is None:
            snap = None
        else:
            repos = got
    if snap is None:
        raise UsageError(f"no commit for this job ({why}): a job runs from a commit of its workspace; "
                         "the job is not queued")
    manifest["submit"] = {"at": round(began, 3), "compile_s": round(compiled - began, 3),
                          "commit_s": round(now_ts() - commit_from, 3), **({"recipe": recipe} if recipe else {})}
    manifest["source"] = {**snap.manifest_source(), "machine": machine}
    if repos:
        manifest["source"]["repositories"] = {
            n: {"env": named[n], **r.manifest_source(),
                **({} if r.pin is None else {"pinned": False, "unpinned_reason": waived["reason"]}
                   if n in waived["repositories"] else {"pinned": True})}
            for n, r in repos.items()}
    build_estimates.stamp_inputs(manifest, {d: t for s in (snap, *repos.values()) for d, t in s.trees.items()})
    try:  # which writes come back as results (`results`)
        unreturned = results.classify_writes(manifest, snap.root)
    except source.GitError as e:
        raise UsageError(f"cannot tell which of the job's writes come back as results ({e}); "
                         "the job is not queued") from None
    refused = checks.submit_refusals(manifest, unreturned, stated)
    if refused:
        raise UsageError("; ".join(refused) + "; the job is not queued")
    carried = checks.carried_env_note(checks.host_paths(manifest, env_names), stated, checks.repository_roots(manifest))
    if carried:
        notes.append(carried)
    stamp_host = link_host()
    if label:
        label = stamp_local_paths(label, stamp_host)
    job = store.submit_job(
        queue_name=queue_name,
        who=who,
        team=team,
        prio=prio,
        label=label,
        manifest=manifest,
        submitted=submitted,
        notify_to=notify_to,
        notify_topic=notify_topic,
        notify_on=_notify_on(args),
        approval=approval,
        approved_by=approved_by,
        busy_admission=busy_admission,
    )
    jid = job["id"]  # the store assigns the id
    # The coordinator names the job's commit (the incoming ref keeps it until the sweep).
    why = store.queue_promote(queue_name=queue_name, job_id=jid, incoming=snap.incoming or "")
    if why is not None:
        notes.append(f"the job's commit stays under {snap.incoming or snap.commit}: {why}")
    for name, r in sorted(repos.items()):
        why = store.queue_promote(queue_name=queue_name, job_id=jid, incoming=r.incoming or "", repository=name)
        if why is not None:
            notes.append(f"the commit of repository {name} stays under {r.incoming or r.commit}: {why}")
    if approval == "pending":
        _request_approval(store, queue_name, job, machine=stamp_host)
    if manifest.get("pin"):
        notes.append(_tell_managers_of_pin(store, queue_name, job, machine=stamp_host))
    for note in notes:
        print(f"queue: {note}", file=sys.stderr)
    if names is not None:
        rc, final = _wait_for_job(store, jid, names=names, quiet=args.json, long_step_s=qcfg.long_step_s,
                                  slice_s=wait_slice_s(who),
                                  backoff=WaitBackoff(store, name="queue wait", reread=not args.token))
        if args.json:
            print(json.dumps(final, indent=2))
        return rc
    if args.json:
        print(json.dumps(job, indent=2))
    else:
        pend = _pending_words(job) if approval == "pending" else ""
        print(f"{jid} ({len(manifest['shards'])} shards){pend}")
    return 0


def _waiting_words(tick: dict[str, Any]) -> str:
    """` [BUSY] 9.3 core-h waiting` for `queue list` and `queue load`: the work the admitted jobs
    have not started, marked while the queue is busy (and the flag is fresh, see `_busy_of`)."""
    busy = tick.get("busy") if isinstance(tick.get("busy"), dict) else None
    if busy is None:
        return ""
    mark = " [BUSY]" if _busy_of(tick) else ""
    shards = f" ({int(busy['waiting_shards'])} shards)" if busy.get("active_shards") else ""
    return f"{mark} {float(busy.get('waiting_core_h') or 0.0):.1f} core-h waiting{shards}"


def _parse_kv_params(items: list[str] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items or []:
        if "=" not in item:
            raise UsageError(f"invalid --param {item!r} (expected key=value)")
        k, v = item.split("=", 1)
        out[k.strip()] = v.strip()
    return out


# How the priority column marks a job's approval: awaiting an architect, denied, or lapsed.
_APPROVAL_MARKS = {"pending": "?", "denied": "✗", "lapsed": "-"}


def _class_shown(job: dict[str, Any]) -> str:
    """The job's class as scheduled; `high?` while its high priority awaits approval."""
    eff = effective_prio(job)
    return "high?" if job.get("prio") == "high" and job.get("approval") == "pending" else eff


def _prio_shown(job: dict[str, Any]) -> str:
    """The priority column: `excl` for a job with exclusive shards, which hold their host
    above every class (`excl?` while awaiting approval, `excl✗` once denied, `excl-` once lapsed);
    else its class."""
    if _exclusive_shards(job["manifest"]):
        return "excl" + _APPROVAL_MARKS.get(str(job.get("approval")), "")
    return _class_shown(job)


def _pinned_to(host: str, who: str, reason: str) -> str:
    """How `queue show`, `list` and `load` show a pin."""
    return f"pinned to {host} by {who}: {reason}"


def _pin_words(job: dict[str, Any], names: MachineNames) -> str | None:
    """`pinned to <host> by <who>: <reason>` for a pinned job (`queue show`, `list`), else None.
    The host is the machine by its current name (`machine_at` at the job's creation; the stored
    pin stays as written): a rename needs a drained queue, so only an ended job's pin can differ."""
    pin = (job.get("manifest") or {}).get("pin")
    if not pin:
        return None
    return _pinned_to(names.machine_at(str(pin["host"]), float(job["created_at"])), job["who"], pin["reason"])


def _reason_lines(job: dict[str, Any], names: MachineNames) -> list[str]:
    """Why the job asked for high priority, a whole host or past a submit rule, and the decision."""
    reasons = (job.get("manifest") or {}).get("reasons") or {}
    status = {
        "pending": "awaiting an architect's approval",
        "approved": f"approved by {job.get('approved_by')}",
        "denied": f"denied by {job.get('approved_by')}",
        "lapsed": f"approval lapsed: job {job.get('state')}",
    }.get(str(job.get("approval")), "")
    # An exclusive job's priority column says `excl`: its class is spelled out here.
    lines = [f"  class: {_class_shown(job)}"] if _exclusive_shards(job["manifest"]) else []
    for key in ("high", "exclusive"):
        if reasons.get(key):
            lines.append(f"  {key}: {reasons[key]}" + (f" ({status})" if status else ""))
    pinned = _pin_words(job, names)
    if pinned:  # its shards run only on that host
        lines.append(f"  {pinned}")
    if reasons.get("allow"):
        lines.append(f"  allowed: {reasons['allow']}")
    source_of = (job.get("manifest") or {}).get("source") or {}
    for name, r in sorted((source_of.get("repositories") or {}).items()):
        if r.get("pinned") is False:
            lines.append(f"  repository {name}: unpinned, at {str(r.get('base') or r['commit'])[:12]} "
                         f"({'clean' if r.get('clean') else 'dirty'}), the tree pins {r['pin'][:12]}: {r['unpinned_reason']}")
    for ch in (job.get("manifest") or {}).get("prio_changes") or []:
        lines.append(f"  prio: {ch['old']} -> {ch['new']} by {ch['by']}, {fmt_age(now_ts() - float(ch['t']))} ago")
    return lines


def _format_job_oneline(job: dict[str, Any]) -> str:
    """The job's line."""
    shards = [s for s in job["shards"] if not s.get("instance_of")]  # nor instance rows (a build run again elsewhere)
    total = len(shards)
    done_n = sum(1 for s in shards if s["state"] == "done")
    run_n = sum(1 for s in shards if s["state"] == "running")
    fail_n = sum(1 for s in shards if s["state"] == "failed")
    age = fmt_age(now_ts() - float(job["created_at"]))
    why_set = blocked.job_reasons(shards)
    why_s = f" {blocked.glyphs(why_set)} wait={','.join(blocked.label(r) for r in why_set)}" if why_set else ""
    extra = f" fail={fail_n}" if fail_n else ""
    return (
        f"{job['id']}  {job['state']:<9} {_prio_shown(job):<6} {job['who']:<14} "
        f"{done_n}/{total} (R={run_n}{extra}) {age:>5}  {job['label']}{why_s}"
    )


def _gone(owner: str | None) -> bool:
    """Whether the `queue apply` process `owner` (`queue apply:<host>:<pid>`) of this host is gone,
    so that its claim on a result may be taken over (`claim_result_apply`)."""
    parts = (owner or "").split(":")
    if len(parts) != 3 or parts[0] != "queue apply" or parts[1] != host_name():
        return False
    try:
        os.kill(int(parts[2]), 0)
    except ProcessLookupError:
        return True
    except (OSError, ValueError):
        return False
    return False


def _apply_results(store: Any, remote: str | None, args: argparse.Namespace, token: str | None = None) -> int:
    """`queue apply`: each kept result of the job (or of `--shard`), fetched from the git server
    this machine names (`remote`, its `[machine] remote`) and applied to its workspace by the same
    check as the dispatcher's apply (`results.apply_result`), on this host; the outcome is
    recorded on the writer's row. `--diff` prints the patches instead. Exit 1 when a result still
    clashes, expired or cannot be applied."""
    job = store.get_job(job_id=args.job_id)
    if not job:
        raise UsageError(f"job {args.job_id!r} not found")
    src = job["manifest"].get("source")
    if not isinstance(src, dict):
        raise UsageError(f"job {args.job_id} has no commit on a git server: it has no results")
    if not remote:
        raise UsageError(f"this machine names no git server ([machine] remote): the results of job {args.job_id} "
                         "cannot be fetched here")
    with tempfile.TemporaryDirectory(prefix="queue-apply-") as td:
        bare = results.reader(str(src["root"]), td)
        return _apply_fetched(store, job, src, bare, source.project_url(remote, str(src["project"])), args, token)


def _apply_fetched(store: Any, job: dict[str, Any], src: dict[str, Any], bare: str, url: str,
                   args: argparse.Namespace, token: str | None = None) -> int:
    """`_apply_results` with each result fetched from `url` (with the store server's `token`, for an
    http(s) URL) into the reader `bare` before use."""
    rows = [sh for sh in job["shards"] if not sh.get("instance_of") and isinstance(sh.get("result"), dict)
            and sh["result"].get("commit") and not sh["result"].get("home")]
    unknown = sorted(set(args.shard) - {sh["shard_id"] for sh in rows})
    if unknown:
        raise UsageError(f"job {args.job_id} has no result of {', '.join(unknown)}")
    if args.shard:
        rows = [sh for sh in rows if sh["shard_id"] in args.shard]
    else:
        rows = [sh for sh in rows if (sh["result"].get("apply") or {}).get("state") != "applied"]
    if not rows:
        print(f"queue: job {args.job_id} has no result to apply")
        return 0
    specs = shard_specs(job)  # a writer after another applies after it
    rows.sort(key=lambda sh: len(after_closure(specs, sh["shard_id"])))
    rc = 0
    for sh in rows:
        sid, commit = sh["shard_id"], str(sh["result"]["commit"])
        try:
            results.fetch(bare, url, commit, token)
        except source.GitError as e:
            print(f"{sid}: the result {commit[:12]} expired on the git server, or it cannot be reached: {e}",
                  file=sys.stderr)
            rc = 1
            continue
        paths = list(result_writers(job).get(sid) or [])
        if args.diff:
            try:
                for line in results.leftover_lines(str(src["root"]), bare, commit, job=str(job["id"]),
                                                   shard=sid, paths=paths):
                    print(line, file=sys.stderr)
            except results.ResultError as e:
                print(f"{sid}: cannot report interrupted-apply leftovers: {e}", file=sys.stderr)
                rc = 1
                continue
            sys.stdout.buffer.write(results.diff_text(bare, commit))
            sys.stdout.flush()
            continue
        owner = f"queue apply:{host_name()}:{os.getpid()}"
        held = (sh["result"].get("apply") or {}).get("owner")
        claimed = store.claim_result_apply(job_id=job["id"], shard_id=sid, owner=owner,
                                           take_over=held if _gone(held) else None)
        if claimed is None:
            print(f"{sid}: being applied by {held or 'another apply'}; try again when it ended", file=sys.stderr)
            rc = 1
            continue
        try:
            for line in results.leftover_lines(str(src["root"]), bare, commit, job=str(job["id"]),
                                               shard=sid, paths=paths):
                print(line, file=sys.stderr)
            got = results.apply_result(str(src["root"]), bare, commit, job=str(job["id"]), shard=sid,
                                       paths=paths, force=args.force)
        except results.ResultError as e:
            store.record_result_apply(job_id=job["id"], shard_id=sid, owner=owner,
                                      apply={"state": "error", "error": str(e), "by": "queue apply"})
            print(f"{sid}: cannot apply: {e}", file=sys.stderr)
            rc = 1
            continue
        store.record_result_apply(job_id=job["id"], shard_id=sid, apply={**got, "by": "queue apply"}, owner=owner)
        if got["state"] == "applied":
            line = f"{sid}: applied {got['files']} files"
            if got.get("already"):
                line += f" ({got['already']} were so already)"
            if got.get("overwritten"):
                line += f"; overwritten, their edits lost: {', '.join(got['overwritten'])}"
            print(line)
        else:
            print(f"{sid}: still clashes: {', '.join(got['clashes'])} (--force writes them, --diff shows the patch)")
            rc = 1
    return rc


def _format_job_brief(job: dict[str, Any], *, long_step_s: float, names: MachineNames, tail_lines: int = 8,
                      waits: dict[str, str] | None = None, store: Any = None) -> str:
    """The job's line, its reasons (its pin's host read through `names`), running and failed
    shards (with error lines of their logs as the coordinator keeps them, read from `store`), what
    shards waiting on writes wait for (`waits`), and, once it ended, its result hints."""
    lines = [_format_job_oneline(job), *_reason_lines(job, names)]
    for sid, words in (waits or {}).items():
        lines.append(f"  {sid} {words}")
    for sh in job["shards"]:  # waiting for a host with the capabilities it requires, its pinned host, or only-skipped
        why = str(sh.get("blocked_why") or "")
        if sh["state"] == "ready" and why.startswith(("needs:", "needs-all:", "pinned:", "only:", "doubt:")):
            lines.append(f"  {sh['shard_id']} {blocked.describe(why)[1]}")
    for sh in job["shards"]:
        st = sh["state"]
        if st in ("running", "failed"):
            rc_s = f" rc={sh['exit_code']}" if sh.get("exit_code") is not None else ""
            mem_s = f" {sh['peak_gib']:.1f}G" if sh.get("peak_gib") else ""
            wall_s = f" {sh['wall_s']:.0f}s" if sh.get("wall_s") else ""
            why = f": {blocked.describe(sh['blocked_why'])[1]}" if st == "failed" and sh.get("blocked_why") else ""
            lines.append(f"  {sh['shard_id']} [{st}{rc_s}{mem_s}{wall_s}]{why}")
            tw = _timeout_words(sh)
            if tw:
                lines.append(f"    {tw}")
            if st == "failed" and store is not None:
                for err in extract_error_lines(attempt_files.log_text(store, job["id"], sh), max_lines=tail_lines):
                    lines.append(f"    | {err}")
    if job["state"] in ("done", "failed", "cancelled"):
        lines.extend(f"  {h}" for h in checks.result_hints(job, long_step_s))
    return "\n".join(lines)


def _timeout_words(sh: dict[str, Any]) -> str:
    """The timeout of a shard row's attempt (`speed.AttemptTimeout`), `timeout 900 s x1.47 = 1323 s
    on adagio`, when it was scaled or raised (`AttemptTimeout.scaled`) or its kill ended the attempt (then with `timed
    out:` before it); empty otherwise and for an attempt placed before the scaling, so a queue
    without a reference shows nothing more than before."""
    rec = AttemptTimeout.from_record(sh.get("attempt_timeout"))
    if rec is None or sh.get("state") not in ("running", "failed", "done", "cancelled"):
        return ""
    timed_out = sh.get("exit_code") == TIMEOUT_EXIT
    if not rec.scaled and not timed_out:
        return ""
    return ("timed out: " if timed_out else "") + rec.words()


def _defined_capabilities(store: Any, queue_name: str) -> dict[str, str]:
    """The capabilities the queue's dispatcher defines (its `[capabilities]`, which it publishes
    at its start): name -> probe. None defined while no dispatcher has published them."""
    meta = store.get_queue_meta(queue_name=queue_name, key=capabilities.META_KEY) or {}
    probes = meta.get("probes") if isinstance(meta, dict) else None
    return {str(k): str(v) for k, v in probes.items()} if isinstance(probes, dict) else {}


def _queue_hosts(store: Any, queue_name: str) -> set[str]:
    """The names of the queue's hosts a pin may name: every registered worker's, online or not."""
    hosts: set[str] = set()
    for row in store.list_queue_meta(queue_name=queue_name, prefix="worker:"):
        parts = str(row.get("key") or "").split(":")
        if len(parts) == 3 and parts[2] == "state":
            hosts.add(parts[1])
    return hosts


def _capability_words(published: Any, probes: dict[str, str]) -> str:
    """A host's capabilities for `queue workers`: `has=a,b` (`-`: none), `probing` while its
    probes of the dispatcher's current set run, and each absent name with its reason."""
    if not probes:
        return ""
    if not isinstance(published, dict) or published.get("probes") != probes:
        return " capabilities=probing"
    has = ",".join(sorted(capabilities.host_set(published, probes))) or "-"
    absent = "; ".join(f"no {n}: {why}" for n, why in sorted((published.get("absent") or {}).items()))
    return f" has={has}" + (f" ({absent})" if absent else "")


def _writes_waits(job: dict[str, Any]) -> dict[str, str]:
    """For each of the job's shards waiting for what another writes or reads: the running shard it waits for."""
    waiting = [sh["shard_id"] for sh in job["shards"]
               if sh["state"] == "ready" and sh.get("blocked_why") in ("writes", "outputs-read", "outputs-written")]
    out = {}
    for sid in waiting:
        words = checks.writes_holder(job, sid)
        if words:
            out[sid] = words
    return out


def _wait_for_job(store: Any, job_id: str, *, names: MachineNames, long_step_s: float, quiet: bool = False,
                  poll_s: float = 1.0, slice_s: float = 0.0,
                  backoff: WaitBackoff | None = None) -> tuple[int, dict[str, Any]]:
    """Block until the job ends; print its brief (its pin's host read through `names`, which the
    caller reads before it waits) and return its exit code. With `slice_s`, return `EX_TEMPFAIL`
    after that long with one line of progress and the command to run again. A store restart or
    token change on the way is waited out (`backoff`)."""
    start = time.monotonic()
    backoff = backoff or WaitBackoff(store, name="queue wait")
    while True:
        try:
            job = store.get_job(job_id=job_id)
            brief = (_format_job_brief(job, long_step_s=long_step_s, names=names, store=store)
                     if job and not quiet and job["state"] in ("done", "failed", "cancelled") else "")
            backoff.on_success()
        except LISTENER_RETRY_ERRORS as e:
            delay = backoff.on_error(e)
            if slice_s and time.monotonic() - start >= slice_s:
                print(f"{job_id}: the store is not reachable yet: run `queue wait {job_id}` again "
                      "(nothing else in between)", file=sys.stderr)
                return EX_TEMPFAIL, {"id": job_id}
            time.sleep(delay)
            continue
        if not job:
            raise UsageError(f"job {job_id!r} not found")
        if job["state"] in ("done", "failed", "cancelled"):
            if job["state"] == "done":
                rc = 0
            elif job.get("busy_admission") == "refused":  # denied while the queue was busy
                rc = EX_BUSY
            elif any(s.get("exit_code") == MEMORY_KILL_EXIT for s in job["shards"]):
                rc = MEMORY_KILL_EXIT
            else:
                rc = 1
            if not quiet:
                print(brief)
            if rc == EX_BUSY:
                print(f"queue busy: job {job_id} was denied high while the queue was busy and is refused; you get "
                      "one queue_room mail when the queue has room: then submit it once", file=sys.stderr)
            return rc, job
        if slice_s and time.monotonic() - start >= slice_s:
            by: dict[str, int] = {}
            for s in job["shards"]:
                by[s["state"]] = by.get(s["state"], 0) + 1
            print(f"{job_id} still {job['state']}: {by.get('done', 0)}/{len(job['shards'])} shards done, "
                  f"{by.get('running', 0)} running: run `queue wait {job_id}` again (nothing else in between)",
                  file=sys.stderr)
            return EX_TEMPFAIL, job
        time.sleep(poll_s)


def _add_global_options(p: argparse.ArgumentParser, *, suppress: bool = False) -> None:
    """Options accepted before or after the subcommand. On subcommands they default to SUPPRESS,
    so a value given before the subcommand survives."""
    kw: dict[str, Any] = {"default": argparse.SUPPRESS} if suppress else {}
    p.add_argument("--queue", "-q", help="queue name (default from queue.toml or 'default')",
                   **(kw or {"default": None}))
    p.add_argument("--file", "-f", dest="queue_file", help="path to queue.toml", **kw)
    p.add_argument("--home", help="override DASTEAM_HOME", **kw)
    p.add_argument("--url", help="override DASTEAM_URL", **kw)
    p.add_argument("--token", help="override DASTEAM_TOKEN for daemon RPC auth", **kw)
    p.add_argument("--json", action="store_true", help="JSON output", **kw)


def build_parser() -> StrictQueueParser:
    p = StrictQueueParser(prog="queue", description="dasteam manifest-driven DAG job scheduler")
    _add_global_options(p)

    sub = p.add_subparsers(dest="cmd", required=True)

    # run (1-call queue.toml target execution!)
    pr = sub.add_parser("run", help="compile a queue.toml recipe/node and submit (1-call workflow)")
    pr.add_argument("target", help="recipe, generator, or node name from queue.toml")
    pr.add_argument("--param", action="append", default=[], help="generator param key=value (repeatable)")
    pr.add_argument("--who", help=WHO_HELP)
    pr.add_argument("--team", help="the job's team (default: yours; `default` if you are in none)")
    pr.add_argument("--prio", choices=("high", "medium", "low"), help="default medium, or a queue.toml rule's")
    pr.add_argument("--reason", metavar="WHY", help=REASON_HELP)
    pr.add_argument("--label", help="override job label")
    pr.add_argument("--wait", action="store_true", help="wait until terminal state")
    pr.add_argument("--notify", help="agent(s) to mail the result to (default: you, unless --wait)")
    pr.add_argument("--no-notify", action="store_true", help="mail the result to no one")
    pr.add_argument("--notify-topic", help="topic for completion notification")
    pr.add_argument("--on-fail-only", action="store_true")
    pr.add_argument("--each-result", action="store_true", help=EACH_RESULT_HELP)
    pr.add_argument("--exclusive", metavar="WHY", help=EXCLUSIVE_HELP)
    pr.add_argument("--allow", metavar="WHY", help=ALLOW_HELP)
    pr.add_argument("--unpinned", action="append", metavar="NAME", help=UNPINNED_HELP)
    pr.add_argument("--unpinned-reason", metavar="WHY", help="why (required with --unpinned)")
    pr.add_argument("--local-only", action="store_true", help=argparse.SUPPRESS)  # accepted, ignored

    # submit
    ps = sub.add_parser("submit", help="submit a Job Manifest or single command")
    ps.add_argument("--manifest", "-m", help="manifest JSON/TOML path or '-' for stdin")
    ps.add_argument("--who", help=WHO_HELP)
    ps.add_argument("--team", help="the job's team (default: yours; `default` if you are in none)")
    ps.add_argument("--prio", choices=("high", "medium", "low"), help="default medium, or a queue.toml rule's")
    ps.add_argument("--reason", metavar="WHY", help=REASON_HELP)
    ps.add_argument("--cores", type=int, default=4)
    ps.add_argument("--cwd", default=".")
    ps.add_argument("--label", default="")
    ps.add_argument("--expected", type=float, default=60.0)
    ps.add_argument("--timeout", type=float)
    ps.add_argument("--mem", type=float, dest="mem_gib", help="expected peak memory in GiB; bounds the historical estimate and is enforced")
    ps.add_argument("--mem-cap", type=float, dest="mem_cap")
    ps.add_argument("--profile", help="explicit history profile name for resource learning")
    ps.add_argument("--writes", action="append", default=[])
    ps.add_argument("--no-writes", action="store_true")
    ps.add_argument("--after", choices=("none",), help=AFTER_HELP)
    ps.add_argument("--requires", action="append", default=[], metavar="NAME",
                    help="installed software the command needs, a capability the dispatcher's [capabilities] "
                         "defines (repeatable): the job runs only on a host that has it")
    ps.add_argument("--idempotent", action="store_true")
    ps.add_argument("--long", dest="long_reason")
    ps.add_argument("--pool", action="append", default=[], help="named pool requirement, e.g. gpu=1")
    ps.add_argument("--exclusive", metavar="WHY", help=EXCLUSIVE_HELP + "; for a single command, its shard is exclusive")
    ps.add_argument("--pin", metavar="HOST",
                    help="place the job's shards only on this host (a trial, a diagnosis or a manager's "
                         "stopgap, never to get a faster machine); needs --pin-reason, which says which")
    ps.add_argument("--pin-reason", metavar="WHY", help="why the job is pinned (required with --pin)")
    ps.add_argument("--local-only", action="store_true", help=argparse.SUPPRESS)  # accepted, ignored
    ps.add_argument("--allow", metavar="WHY", help=ALLOW_HELP)
    ps.add_argument("--unpinned", action="append", metavar="NAME", help=UNPINNED_HELP)
    ps.add_argument("--unpinned-reason", metavar="WHY", help="why (required with --unpinned)")
    ps.add_argument("--wait", action="store_true")
    ps.add_argument("--notify", help="agent(s) to mail the result to (default: you, unless --wait)")
    ps.add_argument("--no-notify", action="store_true", help="mail the result to no one")
    ps.add_argument("--notify-topic")
    ps.add_argument("--on-fail-only", action="store_true")
    ps.add_argument("--each-result", action="store_true", help=EACH_RESULT_HELP)
    ps.add_argument("--verbose", action="store_true", help="print non-fatal validation notes")
    ps.add_argument("command", nargs=argparse.REMAINDER)

    # validate
    pv = sub.add_parser("validate", help="validate a Job Manifest and print DAG plan")
    pv.add_argument("file", help="manifest path or '-'")
    pv.add_argument("--no-check-paths", action="store_true")

    # graph
    pg = sub.add_parser("graph", help="inspect queue.toml or dry-run compile a target")
    pg.add_argument("target", nargs="?")
    pg.add_argument("--param", action="append", default=[])
    pg.add_argument("--print", dest="print_manifest", action="store_true")

    # list
    pl = sub.add_parser("list", help="compact active queue view")
    pl.add_argument("--who", help="only this submitter's jobs (a filter: list needs no identity)")
    pl.add_argument("--shards", action="store_true")
    pl.add_argument("--all", action="store_true")

    # show
    psh = sub.add_parser("show", help="show job summary (brief + focused error lines by default)")
    psh.add_argument("target", help="JOB_ID or JOB_ID/SHARD")
    psh.add_argument("--full", action="store_true")
    psh.add_argument("--tail", type=int, default=8)

    # out
    pout = sub.add_parser("out", help="the files an attempt wrote to $QUEUE_OUT, as the coordinator keeps them: "
                                       "their list, or one file's bytes")
    pout.add_argument("job_id")
    pout.add_argument("shard_id")
    pout.add_argument("name", nargs="?", default="", help="a file's path in $QUEUE_OUT (none: list them)")
    pout.add_argument("--attempt", type=int, default=0, help="the attempt (default: the shard's last)")

    # status
    pst = sub.add_parser("status", help="single-line job status")
    pst.add_argument("job_id")

    # wait
    pw = sub.add_parser("wait", help="wait for job completion")
    pw.add_argument("job_id")
    pw.add_argument("--quiet", action="store_true")
    pw.add_argument("--slice", type=float, metavar="S",
                    help="return after S seconds if still running (exit 75: run the same command again); "
                         "default for a sub-agent, whose CLI cuts long foreground commands; 0: never")
    pw.add_argument("--who", help=WHO_HELP + " (decides the default --slice)")

    # cancel
    pc = sub.add_parser("cancel", help="request cancellation of job or shard",
                        description="Request cancellation as the job's submitter, its parent (for a sub-agent), "
                                    "or a manager or architect of its team.")
    pc.add_argument("target", help="JOB_ID or JOB_ID/SHARD")
    pc.add_argument("--who", help=WHO_HELP)

    # apply
    pap = sub.add_parser("apply", help="apply a job's kept results (writes) to its workspace")
    pap.add_argument("job_id")
    pap.add_argument("--shard", action="append", default=[], metavar="W",
                     help="only writer W's result (repeatable); default: every result not applied")
    pap.add_argument("--force", action="store_true",
                     help="write the clashing files too (their edits since submit are lost; each is named)")
    pap.add_argument("--diff", action="store_true",
                     help="print the result as `git diff --binary` (for `git apply --3way`), apply nothing")

    # unpin
    pun = sub.add_parser("unpin", help="take a pinned job's pin off",
                         description="Take the pin (--pin) off a queued or running job: its shards that have not "
                                     "started are placed on any host from the next plan. The job's submitter, its "
                                     "parent (for a sub-agent), or a manager or architect of its team, may do it. "
                                     "Of a job without a pin, or of a shard, it has no effect.")
    pun.add_argument("target", help="JOB_ID")
    pun.add_argument("--note", default="")
    pun.add_argument("--who")

    # prio
    ppr = sub.add_parser("prio", help="move a queued or running job to another class",
                         description="Change the class of a queued or running job: its shards that have not "
                                     "started are scheduled in it from the next plan; running shards keep their "
                                     "CPU share. high needs --reason and an architect's approval, as at submit "
                                     "(until then the job runs as medium). The job's submitter, its parent "
                                     "(for a sub-agent), or a manager or architect of its team, may change it.")
    ppr.add_argument("job_id")
    ppr.add_argument("prio", choices=("high", "medium", "low"))
    ppr.add_argument("--reason", metavar="WHY", help=REASON_HELP)
    ppr.add_argument("--who", help=WHO_HELP)

    # approve / deny (architects)
    pa = sub.add_parser("approve", help="architect: grant a job's exclusive shards or high priority")
    pa.add_argument("job_id")
    pa.add_argument("--note", default="", help="a word for the submitter")
    pa.add_argument("--who", help=WHO_HELP)
    pdn = sub.add_parser("deny", help="architect: refuse a job's exclusive shards (the job is cancelled) "
                                      "or high priority (it runs as medium)")
    pdn.add_argument("job_id")
    pdn.add_argument("reason", nargs="+")
    pdn.add_argument("--who", help=WHO_HELP)

    # serve
    psv = sub.add_parser("serve", help="run single-writer queue dispatcher")
    psv.add_argument("--interval", type=float, default=5.0)
    psv.add_argument("--once", action="store_true")
    psv.add_argument("--drain", action="store_true", help="admit nothing; exit once the running shards are done")

    # worker / workers
    pwk = sub.add_parser("worker", help="run headless remote queue worker (connects via DASTEAM_URL)")
    pwk.add_argument("--name", help="worker name (default: [machine] name)")
    pwk.add_argument("--target-cpu", type=float, dest="target_cpu", help="override target CPU utilization fraction")
    pwk.add_argument("--cpu-limit", type=float, dest="cpu_limit", help="override cgroup CPU core ceiling")
    pwk.add_argument("--mem-limit", type=float, dest="mem_limit", help="override cgroup memory ceiling in GiB")
    pwk.add_argument("--mem-reserve", type=float, dest="mem_reserve", help="override host memory reserve in GiB")
    pwk.add_argument("--mem-cgroup-reserve", type=float, dest="mem_cgroup_reserve", help="override cgroup memory cushion in GiB")
    pwk.add_argument("--mem-kill", type=float, dest="mem_kill", help="override host memory kill floor in GiB")
    pwk.add_argument("--max-starts", type=int, dest="max_starts", help="override max starts per tick")
    pwk.add_argument("--interval", type=float, default=2.0, help="heartbeat interval in seconds (default: 2.0)")
    pwk.add_argument("--once", action="store_true", help="run one worker tick and exit")
    pwk.add_argument("--stop-shards", action="store_true", help="kill running shards on worker exit")
    pwk.add_argument("--host-cgroups", dest="host_cgroups", action="store_true",
                     help="this worker owns its host's queue cgroups (as `[local] host_cgroups = true` in its home's config)")
    pwk.add_argument("--checkouts", dest="checkouts_dir", metavar="DIR",
                     help="where the checkouts live: every shard runs in a checkout of its job's commit, fetched from "
                          "the git server of this machine's [machine] remote")
    pwk.add_argument("--cache-dir", dest="cache_dirs", action="append", metavar="DIR",
                     help="a Lake cache of this host, pruned every 10 minutes under --cache-cap (repeatable)")
    pwk.add_argument("--cache-cap", dest="cache_cap", type=float, default=None, metavar="GIB",
                     help="size cap of each --cache-dir's artifacts in GiB (default: %(default)s)")
    pwk.add_argument("--checkout-limit", dest="checkout_limit", type=int, metavar="N",
                     help="ready checkouts kept from one job to the next "
                          "(default: the queue config's checkout_limit)")

    sub.add_parser("workers", help="list registered remote workers for this queue")

    # run-data: the per-shard ring of recent runs (see runstore.py)
    prd = sub.add_parser("run-data", help="the run-data file: show it, or rebuild it from the logs")
    prd_sub = prd.add_subparsers(dest="run_data_cmd", required=True)
    prr = prd_sub.add_parser("rebuild", help="rebuild it from the event and series logs (no dispatcher may write it)")
    prr.add_argument("--out", type=Path, help="write this file instead of the queue's run-data file")
    prs = prd_sub.add_parser("show", help="the newest stored runs, or one shard's (by its exact key)")
    prs.add_argument("key", nargs="?", default="")
    prs.add_argument("--limit", type=int, default=10)
    for sp in (prr, prs):  # the loop below reaches only the first level of subcommands
        _add_global_options(sp, suppress=True)

    # hold / resume
    ph = sub.add_parser("hold", help="hold queue admission (requires --reason)")
    ph.add_argument("--reason", required=True)
    ph.add_argument("--allow", action="append", default=[])
    ph.add_argument("--who", help=WHO_HELP)
    pr = sub.add_parser("resume", help="clear queue hold")
    pr.add_argument("--who", help=WHO_HELP)

    # load
    sub.add_parser("load", help="compact host & queue load snapshot")

    # history
    phi = sub.add_parser("history", help="inspect learned shard resource bounds")
    phi.add_argument("pattern", nargs="?", default="")
    phi.add_argument("--limit", type=int, default=20, help="maximum entries to show (default: 20; 0: all)")

    # predictor / train-serve
    ppr = sub.add_parser("predictor", help="the model's status (state, accuracy against the default, training) "
                                           "and what the predictor in force predicts for the running shards")
    ppr.add_argument("--window", choices=("hour", "day"), default="hour", help="the accuracy's window (default: hour)")
    ppr.add_argument("--machines", action="store_true", help="the accuracy for each machine too")
    ppr.add_argument("--details", action="store_true", help="the exact figures, for developers")
    pts = sub.add_parser("train-serve", help="run the queue's model trainer (needs the extra dasteam[train])")
    pts.add_argument("--interval", type=float, default=10.0, help="seconds between looks for finished runs")
    pti = sub.add_parser("train-init", help="train the queue's model afresh on its logs and write the weights "
                                            "(needs the extra dasteam[train]; refused while train-serve runs)")
    pti.add_argument("--epochs", type=int, default=3, help="passes over the runs (default: 3)")
    pti.add_argument("--batch", type=int, default=32, help="runs per gradient step (default: 32)")
    pti.add_argument("--shuffle", type=int, default=4096, help="runs held to shuffle the order (default: 4096)")
    pti.add_argument("--lr", type=float, default=1e-3, help="Adam's learning rate (default: 0.001)")
    pti.add_argument("--include-unmatched", action="store_true",
                     help="also learn from runs that started before the event log (with no neighbours)")
    ptr = sub.add_parser("train-range", help="give the queue's weights the trained range of the runs of its logs, "
                                             "without training (parameters unchanged; needs the extra "
                                             "dasteam[train]; refused while train-serve runs)")
    pte = sub.add_parser("train-eval", help="score a training setting on the most recent runs of the queue's logs, "
                                            "read-only (needs the extra dasteam[train])")
    pte.add_argument("--half-life", type=float, default=None,
                     help="hours in which a run's weight halves (default: the queue's train_half_life_h; 0: none)")
    pte.add_argument("--replay", type=int, default=None,
                     help="older runs replayed per online step (default: the queue's train_replay; 0: none)")
    pte.add_argument("--holdout", type=float, default=0.2,
                     help="without --cutoff: the most recent fraction of runs scored (default: 0.2)")
    pte.add_argument("--cutoff", default=None,
                     help="score the runs started at or after this time (ISO 8601 with offset, or epoch seconds), "
                          "train on the earlier ones")
    pte.add_argument("--logs", default=None,
                     help="read the event and series logs from this directory (a frozen copy) instead of the queue's")
    pte.add_argument("--machine-vectors", choices=("config", "off", "on", "switch"), default="config",
                     help="off: machine-generic; on: a vector per machine; switch: machine-generic up to the cutoff, "
                          "per machine from there (default: the queue's predictor_per_machine)")
    pte.add_argument("--epochs", type=int, default=3, help="train-init passes (default: 3)")
    pte.add_argument("--batch", type=int, default=32, help="train-init runs per step (default: 32)")
    pte.add_argument("--shuffle", type=int, default=4096, help="train-init shuffle buffer (default: 4096)")
    pte.add_argument("--lr", type=float, default=1e-3, help="Adam's learning rate (default: 0.001)")
    pte.add_argument("--seed", type=int, default=0, help="seed of the model, the shuffle and the replay (default: 0)")


    # The global options work after the subcommand too (`queue show ID --json`).
    for action in p._actions:
        if isinstance(action, argparse._SubParsersAction):
            for sp in dict.fromkeys(action.choices.values()):
                _add_global_options(sp, suppress=True)
    return p


def _time_arg(flag: str, text: str) -> float:
    """A time option: epoch seconds, or ISO 8601 with its offset (a time without one is refused)."""
    try:
        return float(text)
    except ValueError:
        pass
    try:
        t = datetime.fromisoformat(text)
    except ValueError:
        raise UsageError(f"{flag} takes epoch seconds or an ISO 8601 time with offset, not {text!r}") from None
    if t.tzinfo is None:
        raise UsageError(f"{flag} needs an offset (e.g. 2026-12-13T20:00:00-08:00), not {text!r}")
    return t.timestamp()


def _run_data(config: DasteamConfig, queue_name: str, args: argparse.Namespace, store: Any) -> int:
    """`queue run-data rebuild|show`."""
    path = runs_path(config.home, queue_name)
    archive = config.logs_dir / "archive"
    try:
        if args.run_data_cmd == "rebuild":
            out = args.out or path
            events = log_files(config.logs_dir / f"queue-{queue_name}.jsonl", archive)
            series = log_files(config.logs_dir / f"queue-{queue_name}-series.jsonl", archive)
            names = read_names(store)
            stored, dropped = rebuild(out, events, series, names, queue_name)
            renamed = f", machine names as of the rename at {fmt_ts(names.newest_at())}" if names.renames else ""
            print(f"{out}: {stored} runs stored, {dropped} too large, from {len(events)} event and "
                  f"{len(series)} series log files{renamed}")
            return 0
        with RunStoreReader(path) as r:
            recs = [(0, x) for x in r.runs(args.key)] if args.key else r.records()
            recs = recs[-args.limit:] if args.limit > 0 else recs
            if args.json:
                print(json.dumps([{"seq": seq, **asdict(x)} for seq, x in recs]))
                return 0
            sets, ways, ring, slot = r.geometry
            print(f"{path}: {sets * ways} shards x {ring} runs, {slot} B slots; {r.dropped()} dropped")
            for seq, x in recs:
                print(f"{seq:>8} {fmt_ts(x.start)} {x.machine:<10} {x.status:<9} {x.wall_s:7.1f}s "
                      f"{len(x.mem_gib):3d}x{x.interval_s:g}s {len(x.neighbours):3d}nb  {x.key_exact}")
        return 0
    except FileNotFoundError as e:
        print(f"queue: {e}", file=sys.stderr)
        return 1
    except RunStoreError as e:
        print(f"queue: {e}", file=sys.stderr)
        return 1


def _running_needs(jobs: Sequence[Mapping[str, Any]], predictor: Predictor, now: float,
                  names: MachineNames, queue_name: str) -> list[dict[str, Any]]:
    """What `predictor` says each running shard of `jobs` needs, the shards on one machine asked
    together: one row per shard (`job`, `shard`, `machine`, `elapsed_s` and the `ShardNeed`)."""
    by_machine: dict[str, list[tuple[str, str, ShardQuery]]] = {}
    for job in jobs:
        specs = shard_specs(job)
        for sh in job["shards"]:
            if sh["state"] != "running" or sh["shard_id"] not in specs:
                continue
            # The deadline arithmetic takes the attempt's effective timeout (`speed.py`).
            spec = {**specs[sh["shard_id"]], "timeout_s": planning_timeout_s(sh, specs[sh["shard_id"]])}
            host = str(sh.get("attempt_host") or "")
            machine = names.run_machine(queue_name, host[len(REMOTE_HOST_PREFIX):] if host.startswith(REMOTE_HOST_PREFIX)
                                        else None, float(sh.get("started_at") or now))
            cmd = spec.get("cmd")
            tokens = tuple(shard_tokens(spec, normalize_cmd_tokens(cmd) if cmd else ()))
            elapsed = max(0.0, now - float(sh.get("started_at") or now))
            by_machine.setdefault(machine, []).append((job["id"], sh["shard_id"], ShardQuery(spec, tokens, elapsed)))
    rows: list[dict[str, Any]] = []
    for machine, items in sorted(by_machine.items()):
        for (jid, sid, q), need in zip(items, predictor.need([q for _, _, q in items], machine)):
            rows.append({"job": jid, "shard": sid, "machine": machine, "elapsed_s": round(q.elapsed_s, 1),
                         **{k: round(v, 2) for k, v in vars(need).items()}})
    return rows


def _load_graph_if_any(args: argparse.Namespace) -> QueueGraph | None:
    if args.queue_file:
        return QueueGraph.load(args.queue_file)
    p = discover_queue_file()
    return QueueGraph.load(p) if p else None


def cmd_graph(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`graph`."""
    if not bg:
        raise UsageError("no queue.toml found (pass --file PATH)")
    if not args.target:
        s = bg.summary()
        if args.json:
            print(json.dumps(s, indent=2))
        else:
            print(f"project={s['project']} queue={s['queue']} ({s['path']})")
            print(f"  recipes:    {', '.join(s['recipes']) or '-'}")
            print(f"  generators: {', '.join(s['generators']) or '-'}")
            print(f"  nodes:      {', '.join(s['nodes']) or '-'}")
            if s["required_env"]:
                print(f"  env req:    {', '.join(s['required_env'])}")
        return 0
    hist = SubmitHistory(store, queue_name, qcfg)
    defined = _defined_capabilities(store, queue_name)
    manifest, warns = bg.compile_target(
        args.target,
        params=_parse_kv_params(args.param),
        queue_cfg=qcfg,
        history_lookup=hist,
        capabilities=defined,
    )
    if args.json or args.print_manifest:
        print(json.dumps(manifest, indent=2))
    else:
        print(f"{manifest['label']} ({len(manifest['shards'])} shards):")
        for sh in manifest["shards"]:
            deps = f" after={','.join(sh['after'])}" if sh["after"] else ""
            print(f"  {sh['id']:<18} {sh['kind']:<5} cores={sh['cores']}{deps}")
        for w in warns:
            print(f"  note: {w}", file=sys.stderr)
    return 0


def _env_refusals(manifest: dict[str, Any], graph: QueueGraph | None) -> list[str]:
    """Why submit would refuse the paths of this machine that `manifest`, not submitted, states for
    the variables of `graph` (`checks.env_refusals`): the job's repositories are the checkouts that
    hold its workspace and the values of the `[repositories]` variables, stated or the submitter's."""
    stated = checks.host_paths(manifest, graph.project_env_names() if graph is not None else ())
    if graph is None or not stated:
        return []
    named = {str(v) for var in graph.repositories.values()
             for v in (os.environ.get(var), *((sh.get("env") or {}).get(var) for sh in manifest["shards"])) if v}
    workspace = str(manifest["workspace"])
    return checks.env_refusals(stated, [workspace, *(top for p in (workspace, *sorted(named)) if (top := toplevel(p)[0]))])


def cmd_validate(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`validate`."""
    raw, base = load_manifest_data(args.file)
    hist = SubmitHistory(store, queue_name, qcfg)
    norm, warns = validate_manifest(
        raw,
        base_dir=base,
        queue_cfg=qcfg,
        check_paths=not args.no_check_paths,
        history_lookup=hist,
        capabilities=_defined_capabilities(store, queue_name),
    )
    refused = [] if args.no_check_paths else _env_refusals(norm, _rules_graph(args, bg, norm["workspace"]))
    if refused:
        raise UsageError("; ".join(refused) + "; submit would refuse the job")
    if args.json:
        print(json.dumps({"manifest": norm, "warnings": warns}, indent=2))
    else:
        print(f"valid: {norm.get('label') or 'manifest'} ({len(norm['shards'])} shards)")
        for sh in norm["shards"]:
            deps = f" after={','.join(sh['after'])}" if sh["after"] else ""
            print(f"  {sh['id']:<18} {sh['kind']:<5} cores={sh['cores']}{deps}")
        for w in warns:
            print(f"  note: {w}", file=sys.stderr)
    return 0


def cmd_run(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`run`."""
    if not bg:
        raise UsageError("no queue.toml found (pass --file PATH)")
    began = now_ts()
    hist = SubmitHistory(store, queue_name, qcfg)
    defined = _defined_capabilities(store, queue_name)
    raw = bg.compile_raw(args.target, params=_parse_kv_params(args.param), capabilities=defined)
    _state_unpinned(raw, args)
    manifest, warns = validate_manifest(
        raw, base_dir=bg.path.parent, queue_cfg=qcfg, history_lookup=hist, label=args.label or None,
        capabilities=defined,
    )
    return _submit_manifest(
        store, args, queue_name=queue_name, qcfg=qcfg, remote=config.machine.remote,
        token=config.daemon_token, machine=config.machine.name, manifest=manifest,
        label=args.label or manifest.get("label") or args.target, hist=hist, rules_graph=bg,
        remote_ignored=args.local_only or REMOTE_IGNORED in warns, submitted=raw, shell_env=raw["env"],
        began=began, recipe=args.target,
    )


def cmd_submit(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`submit`."""
    began = now_ts()
    hist = SubmitHistory(store, queue_name, qcfg)
    if args.manifest:
        raw, base = load_manifest_data(args.manifest)
    else:
        cmd = list(args.command or [])
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if not cmd:
            raise UsageError("provide --manifest FILE|- or `-- COMMAND...`")
        pools = {k: int(v) for k, v in _parse_kv_params(args.pool).items()}
        if args.exclusive:
            pools["exclusive"] = 1
        raw = single_shard_manifest(
            cmd=cmd,
            cwd=args.cwd,
            cores=args.cores,
            expected_s=args.expected,
            writes=args.writes or None,
            no_writes=args.no_writes,
            idempotent=args.idempotent,
            long_reason=args.long_reason,
            timeout_s=args.timeout,
            mem_cap_gib=args.mem_cap,
            mem_gib=args.mem_gib,
            profile=args.profile,
            pools=pools or None,
            label=args.label,
            after=[] if args.after == "none" else None,
            requires=args.requires or None,
        )
        if raw["shards"][0]["kind"] != "build" and args.after is None:
            raise UsageError(single_after_missing(raw["label"]))
        base = Path(args.cwd).expanduser().resolve()
    if args.pin is not None:  # the flags state the manifest's pin
        raw["pin"] = args.pin
    if args.pin_reason is not None:
        raw["pin_reason"] = args.pin_reason
    _state_unpinned(raw, args)

    pinned = raw.get("pin") is not None
    if pinned:  # refuse before taking and sending the workspace snapshot
        qcfg = replace(qcfg, pin_teams=store.queue_pin_teams(queue_name=queue_name))
    manifest, warns = validate_manifest(
        raw, base_dir=base, queue_cfg=qcfg, history_lookup=hist, label=args.label or None,
        capabilities=_defined_capabilities(store, queue_name),
        hosts=_queue_hosts(store, queue_name) if pinned else None,
        team=_team(store, args, _resolve_who(store, args.who)) if pinned else None,
    )
    if args.verbose:
        for w in warns:
            if w != REMOTE_IGNORED:  # `_submit_manifest` prints it
                print(f"note: {w}", file=sys.stderr)
    return _submit_manifest(
        store, args, queue_name=queue_name, qcfg=qcfg, remote=config.machine.remote,
        token=config.daemon_token, machine=config.machine.name, manifest=manifest,
        label=args.label or manifest.get("label"), hist=hist,
        rules_graph=_rules_graph(args, bg, manifest["workspace"]),
        remote_ignored=args.local_only or REMOTE_IGNORED in warns, submitted=raw, began=began,
    )


def _attempt_machine(sh: Mapping[str, Any], names: MachineNames) -> str | None:
    """The machine a shard's latest attempt ran on, by its current name (`machine_at` at the
    attempt's start); None for an attempt without a worker. The shard id (`B@H`) stays as stored."""
    host = str(sh.get("attempt_host") or "")
    if not host.startswith(REMOTE_HOST_PREFIX):
        return None
    return names.machine_at(host[len(REMOTE_HOST_PREFIX):], float(sh.get("started_at") or 0.0))


def cmd_list(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`list`."""
    jobs = store.list_jobs(
        queue_name=queue_name,
        who=args.who,
        active_only=not args.all,
        include_archived=args.all,
    )
    tick = store.get_queue_meta(queue_name=queue_name, key="last_tick")
    hold = store.get_queue_meta(queue_name=queue_name, key="hold")
    hold_s = ""
    if hold and hold.get("active"):
        who = f" by {hold['who']}" if hold.get("who") else ""
        reason = f": {hold['reason']}" if hold.get("reason") else ""
        hold_s = f" [HOLD{who}{reason}]"
    if args.json:
        print(json.dumps({"queue": queue_name, "tick": tick, "hold": hold, "jobs": jobs}, indent=2))
        return 0
    if tick:
        hold_s = hold_s or (" [HOLD]" if tick.get("hold") else "")
        hold_s += _waiting_words(tick)
        # The workers' together (`last_tick.workers`): the scheduler's counted cores of their
        # budgets, and their memory available.
        workers_map = [w for w in (tick.get("workers") or {}).values() if isinstance(w, dict)]
        used = sum(float(w.get("cpu_used") or 0.0) for w in workers_map)
        budget = sum(float(w.get("cpu_budget") or 0.0) for w in workers_map)
        avail = sum(float(w.get("mem_avail_gib") or 0.0) for w in workers_map)
        print(
            f"queue={queue_name}{hold_s} | running={tick.get('running_shards', 0)} "
            f"| cpu {used:.1f}/{budget:.1f} | mem {avail:.1f}G avail | workers={len(workers_map)}"
        )
    elif hold_s:
        print(f"queue={queue_name}{hold_s}")
    if not jobs:
        print("(queue idle)")
        return 0
    names = display_names(store, "queue")
    for j in jobs:
        print(_format_job_oneline(j))
        pinned = _pin_words(j, names)
        if pinned:
            print(f"  {pinned}")
        if args.shards:
            for sh in j["shards"]:
                why = f" ({blocked.label(sh['blocked_why'])})" if sh.get("blocked_why") else ""
                mem = f" {sh['peak_gib']:.1f}G" if sh.get("peak_gib") else ""
                machine = _attempt_machine(sh, names)
                loc = f" @{machine}" if machine else ""
                print(f"    {sh['shard_id']:<18} {sh['state']:<9}{mem}{loc}{why}")
    return 0


def cmd_out(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`out`."""
    job = store.get_job(job_id=args.job_id)
    sh = next((s for s in (job or {}).get("shards") or [] if s["shard_id"] == args.shard_id), None)
    if sh is None:
        raise UsageError(f"no shard {args.shard_id!r} of job {args.job_id!r}")
    attempt = args.attempt or int(sh.get("attempts") or 0)
    if not args.name:
        for f in store.list_attempt_files(job_id=args.job_id, shard_id=args.shard_id, attempt=attempt):
            if str(f["name"]).startswith("out/"):
                print(f"{f['name'][4:]}\t{f['size']}" + (f"\t{f['note']}" if f.get("note") else ""))
        return 0
    got = store.get_attempt_file(args.job_id, args.shard_id, attempt, f"out/{args.name}")
    if got is None:
        raise UsageError(f"no out file {args.name!r} of {args.job_id}/{args.shard_id} attempt {attempt}")
    sys.stdout.buffer.write(bytes(got["data"]))
    sys.stdout.flush()
    return 0


def cmd_show(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`show`."""
    jid, sid = (args.target.split("/", 1) + [None])[:2]
    job = store.get_job(job_id=jid)
    if not job:
        raise UsageError(f"job {jid!r} not found")
    if args.json:
        print(json.dumps(job, indent=2))
        return 0
    out_lines: list[str] = []
    if args.full or sid:
        out_lines.append(_format_job_oneline(job))
        names = display_names(store, "queue")
        if not sid:
            ended = job["state"] in ("done", "failed", "cancelled")
            hints = checks.result_hints(job, qcfg.long_step_s) if ended else []
            for ln in [*_reason_lines(job, names), *(f"  {h}" for h in hints),
                       *(f"  {r}" for r in results.summaries(job))]:
                out_lines.append(ln)
        for sh in job["shards"]:
            if sid and sh["shard_id"] != sid:
                continue
            machine = _attempt_machine(sh, names)
            out_lines.append(
                f"  {sh['shard_id']} state={sh['state']} att={sh['attempts']} "
                f"rc={sh.get('exit_code')} peak={sh.get('peak_gib')}G "
                f"wall={sh.get('wall_s')}s" + (f" on={machine}" if machine else "")
            )
            tw = _timeout_words(sh)
            if tw:
                out_lines.append(f"    {tw}")
            log = attempt_files.log_text(store, jid, sh)  # the coordinator's copy
            for ln in (log or "").splitlines()[-args.tail:]:
                out_lines.append(f"    | {ln}")
    else:
        out_lines.append(_format_job_brief(job, long_step_s=qcfg.long_step_s, names=display_names(store, "queue"),
                                           tail_lines=args.tail, waits=_writes_waits(job), store=store))
        for ln in results.summaries(job):
            out_lines.append(f"  {ln}")
    print(_linkify_tty(config, "\n".join(out_lines)))
    return 0


def cmd_status(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`status`."""
    job = store.get_job(job_id=args.job_id)
    if not job:
        raise UsageError(f"job {args.job_id!r} not found")
    if args.json:
        print(json.dumps(job, indent=2))
    else:
        print(_format_job_oneline(job))
        for ln in results.summaries(job):
            print(f"  {ln}")
    return 0


def cmd_wait(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`wait`."""
    backoff = WaitBackoff(store, name="queue wait", reread=not args.token)
    while True:
        try:
            names, slice_s = display_names(store, "queue"), _wait_slice(store, args)
            break
        except LISTENER_RETRY_ERRORS as e:
            time.sleep(backoff.on_error(e))
    rc, final = _wait_for_job(store, args.job_id, names=names, quiet=args.quiet or args.json,
                              long_step_s=qcfg.long_step_s, slice_s=slice_s, backoff=backoff)
    if args.json:
        print(json.dumps(final, indent=2))
    return rc


def cmd_cancel(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`cancel`."""
    jid, sid = (args.target.split("/", 1) + [None])[:2]
    res = store.request_cancel(job_id=jid, shard_id=sid, by=_resolve_who(store, args.who))
    print(json.dumps(res) if args.json else f"cancel requested: {args.target}")
    return 0


def cmd_apply(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`apply`."""
    return _apply_results(store, config.machine.remote, args, config.daemon_token)


def cmd_unpin(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`unpin`: take a job's pin off (`--pin`); of anything else, no effect, for old scripts."""
    if (((store.get_job(job_id=args.target) if "/" not in args.target else None) or {}).get("manifest") or {}).get("pin"):
        res = store.remove_job_pin(job_id=args.target, by=_resolve_who(store, args.who))
        if res["removed"]:
            print(f"{args.target} is no longer pinned to {res['host']}")
            return 0
    print(f"queue: {REMOTE_IGNORED}", file=sys.stderr)
    return 0


def cmd_prio(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`prio`."""
    return _change_prio(store, queue_name, args, machine=link_host())


def cmd_approve_deny(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`approve`, `deny`."""
    return _decide(store, queue_name, args, approve=args.cmd == "approve", machine=link_host())


def cmd_serve(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`serve`."""
    if not isinstance(store, LocalStore):
        raise UsageError("`queue serve` must run on the host owning state.db (unset DASTEAM_URL)")
    disp = Dispatcher(store, config, queue_name=queue_name)
    try:
        return disp.serve(interval_s=args.interval, once=args.once, drain=args.drain)
    except RuntimeError as e:  # another dispatcher, or shards running on another host
        print(f"queue serve: {e}", file=sys.stderr)
        return 1


def cmd_worker(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`worker`."""
    wcfg = replace(qcfg)
    if args.target_cpu is not None:
        wcfg.target_cpu = float(args.target_cpu)
    if args.cpu_limit is not None:
        wcfg.cpu_limit_cores = float(args.cpu_limit) if args.cpu_limit > 0 else None
    if args.mem_limit is not None:
        wcfg.mem_limit_gib = float(args.mem_limit) if args.mem_limit > 0 else None
    if args.mem_reserve is not None:
        wcfg.mem_reserve_gib = float(args.mem_reserve)
    if args.mem_cgroup_reserve is not None:
        wcfg.mem_cgroup_reserve_gib = float(args.mem_cgroup_reserve)
    if args.mem_kill is not None:
        wcfg.mem_kill_gib = float(args.mem_kill)
    if args.max_starts is not None:
        wcfg.max_starts_per_tick = int(args.max_starts)
    wk = QueueWorker(
        store,
        config,
        name=args.name,
        queue_name=queue_name,
        qcfg_override=wcfg,
        stop_shards_on_exit=bool(args.stop_shards),
        checkouts_dir=args.checkouts_dir,
        cache_dirs=args.cache_dirs,
        cache_cap_gib=args.cache_cap,
        host_cgroups=bool(args.host_cgroups),
        checkout_limit=args.checkout_limit,
    )
    try:
        return wk.serve(interval_s=args.interval, once=args.once)
    except RuntimeError as e:
        print(f"queue worker: {e}", file=sys.stderr)
        return 1


def cmd_workers(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`workers`."""
    now = now_ts()
    probes = _defined_capabilities(store, queue_name)
    rows = store.list_queue_meta(queue_name=queue_name, prefix="worker:")
    # The factor as the dispatcher fixes it at placement: the stored speeds against the reference
    # the dispatcher last recorded with them.
    speeds = SpeedTable.from_record(store.get_queue_meta(queue_name=queue_name, key=SPEED_KEY))
    reference = speeds.reference
    items: list[dict[str, Any]] = []
    for row in rows:
        k = str(row.get("key") or "")
        val = row.get("value")
        parts = k.split(":")
        if len(parts) != 3 or parts[2] != "state" or not isinstance(val, dict):
            continue
        updated_at = float(row.get("updated_at") or val.get("t") or 0.0)
        age_s = max(0.0, now - updated_at)
        online = age_s <= WORKER_STALE_S
        items.append({
            "name": parts[1],
            "online": online,
            "age_s": round(age_s, 1),
            "host": val.get("host"),
            "commit": val.get("commit"),  # of the dasteam code it runs
            "platform": val.get("platform"),  # archives are fetched only between workers of the same
            "containment": val.get("containment"),
            "running": len(val.get("units") or {}),
            "cpu_budget": val.get("cpu_budget"),
            "queue_busy_cores": val.get("queue_busy_cores"),
            "mem_avail_gib": val.get("mem_avail_gib"),
            "avail_room_gib": val.get("avail_room_gib"),
            "backpressure": val.get("backpressure"),
            "pressure_reason": val.get("pressure_reason"),
            "capabilities": val.get("capabilities"),
            "only": val.get("only") or [],  # it takes only shards that require one of these
            "secret_env": val.get("secret_env"),  # how many variables it keeps from its shards as secrets
            # Its single-thread speed (the stored minimum; before the dispatcher stored one, what
            # its worker measured), its timeout factor and that factor before its bounds (`speed.py`).
            "bench_s": speeds.bench(parts[1]) or val.get("bench_s"),
            "timeout_factor": round(speeds.factor(parts[1], reference), 3),
            "bench_ratio": None if (ratio := speeds.ratio(parts[1], reference)) is None else round(ratio, 3),
        })
        if val.get("cache_prune"):
            items[-1]["cache_prune"] = val["cache_prune"]
        if isinstance(val.get("checkouts"), dict):  # its checkout pool and the git URL it uses
            items[-1]["checkouts"] = val["checkouts"]
    if args.json:
        print(json.dumps({"queue": queue_name, "capabilities": probes, "timeout_reference": reference,
                          "workers": items}, indent=2))
        return 0
    if probes:
        print(f"capabilities: {', '.join(sorted(probes))} (the dispatcher's [capabilities])")
    if reference:
        ref_bench = speeds.bench(reference)
        print(f"timeouts in seconds of {reference} (bench "
              + (f"{ref_bench:.3f}s" if ref_bench else "not measured yet: factor 1 everywhere") + ")")
    if not items:
        print(f"(no workers registered for queue {queue_name})")
        return 0
    for it in items:
        st = "online" if it["online"] else f"stale({fmt_age(it['age_s'])})"
        bp = f" [{it['backpressure']}]" if it.get("backpressure") else ""
        pr = f" [PRESSURE:{it['pressure_reason']}]" if it.get("pressure_reason") else ""
        co = it.get("checkouts") or {}
        cos = (f" checkouts={co.get('ready', 0)}/{co.get('checkouts', 0)}/{co.get('limit', 0)} ready"
               f" from {co.get('url')}") if co.get("url") else ""
        code = f" code={str(it['commit'])[:12]}" if it.get("commit") else ""
        only = f" only={','.join(it['only'])}" if it["only"] else ""
        plat = f" {it['platform']}" if it.get("platform") else ""
        sec = f" secret-env={it['secret_env']}" if it.get("secret_env") is not None else ""  # None: an older worker
        capped = (f" (cap; bench is {it['bench_ratio']:.1f}x)"
                  if (it["bench_ratio"] or 0.0) > it["timeout_factor"] else "")
        bench = (f" bench={float(it['bench_s']):.3f}s x{it['timeout_factor']:.2f}{capped}" if it.get("bench_s")
                 else " bench=measuring")
        print(
            f"{it['name']:<14} {st:<12}{code}{plat}{bench} run={it['running']} "
            f"cpu={float(it.get('queue_busy_cores') or 0):.1f}/{float(it.get('cpu_budget') or 0):.1f} "
            f"mem={float(it.get('mem_avail_gib') or 0):.1f}G ({float(it.get('avail_room_gib') or 0):.1f}G room) "
            f"({it.get('containment') or '-'}){bp}{pr}{_capability_words(it.get('capabilities'), probes)}{only}{sec}{cos}"
        )
        for result in it.get("cache_prune", []):
            age = fmt_age(max(0.0, now - result["at"]))
            size = result["size_gib"]
            used = "unknown" if size is None else f"{size:.2f} GiB"
            error = f" error: {result['error']}" if result["error"] else ""
            print(f"  prune {result['cache']} {age} ago: {used} (cap {result['cap_gib']:g} GiB), "
                  f"removed {result['removed']} entries ({result['freed_gib']:.2f} GiB){error}")
    return 0


def cmd_run_data(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`run-data`."""
    return _run_data(config, queue_name, args, store)


def cmd_hold(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`hold`."""
    who = store.authorize_queue_hold(by=_resolve_who(store, args.who), action="hold")
    meta = {"active": True, "reason": args.reason, "allow": list(args.allow), "who": who, "at": now_ts()}
    store.set_queue_meta(queue_name=queue_name, key="hold", value=meta)
    QueueEventLog(config.logs_dir, queue_name).event(
        "hold", meta["at"], by=who, reason=args.reason, allow=list(args.allow))
    store.create_alert(
        kind="queue_hold",
        detail=f"queue {queue_name} placed on HOLD by {who}: {args.reason} (allow={args.allow})",
    )
    print(json.dumps(meta) if args.json else f"queue {queue_name} HOLD active by {who}: {args.reason}")
    return 0


def cmd_resume(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`resume`."""
    who = store.authorize_queue_hold(by=_resolve_who(store, args.who), action="resume")
    hold = store.get_queue_meta(queue_name=queue_name, key="hold") or {}
    ts = now_ts()
    store.delete_queue_meta(queue_name=queue_name, key="hold")
    QueueEventLog(config.logs_dir, queue_name).event("resume", ts, by=who, held_by=hold.get("who"))
    if args.json:
        print(json.dumps({"queue": queue_name, "active": False, "who": who, "held_by": hold.get("who"), "at": ts}))
    else:
        print(f"queue {queue_name} resumed by {who}")
    return 0


def _queue_tick_if_reachable(
    config: DasteamConfig | None,
    args: argparse.Namespace,
    queue_name: str,
    store: Any = None,
) -> dict[str, Any] | None:
    """Read the queue's last_tick when the store is reachable; None when a sandbox or offline store blocks it."""
    opened = False
    try:
        if store is None:
            cfg = config if config is not None else load_config(home=args.home, url=args.url, token=args.token)
            store = open_store(cfg)
            opened = True
        return store.get_queue_meta(queue_name=queue_name, key="last_tick")
    except (OSError, sqlite3.Error, RuntimeError):
        return None
    finally:
        if opened and isinstance(store, LocalStore):
            store.close()


def cmd_load(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`load`."""
    m = HostSampler().sample(0.25)
    if not queue_name:
        if bg is None:
            if args.queue_file:
                bg = _load_graph_if_any(args)
            else:
                try:
                    bg = _load_graph_if_any(args)
                except OSError:
                    bg = None
        queue_name = bg.queue_name if bg else "default"
    tick = _queue_tick_if_reachable(config, args, queue_name, store)
    if args.json:
        print(json.dumps({"host": m.to_dict(), "tick": tick}, indent=2))
    else:
        print(
            f"cpu busy={m.cpu_busy_pct:.0f}% idle={m.cpu_idle_pct:.0f}% ({m.cores_effective:g}c runq={m.runq}) | "
            f"mem {m.mem_summary()} | "
            f"swap_out={m.swap_out_mib_s:.1f}MiB/s [{m.pressure_level}]"
            + (f" | queue={queue_name}{_waiting_words(tick)}" if tick else "")
        )
        # A pin bypasses placement: each queued or running pinned job, as the dispatcher's last tick
        # published it, is shown with who made it and why.
        for p in (tick or {}).get("pinned") or []:
            print(f"{p['job']} {_pinned_to(p['host'], p['who'], p['reason'])}")
    return 0


def cmd_history(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`history`."""
    if args.limit < 0:
        raise UsageError("--limit must be 0 or greater")
    rows = store.load_shard_history(queue_name=queue_name)
    hist = History(rows, qcfg)
    seen_keys: dict[str, str] = {}
    for r in rows:
        if args.pattern and args.pattern.lower() not in r["key_exact"].lower():
            continue
        seen_keys[r["key_exact"]] = r["key_family"]
    all_keys = list(seen_keys.items())
    total = len(all_keys)
    selected = all_keys if args.limit == 0 else all_keys[: args.limit]
    truncated = total > len(selected)
    items = []
    for ek, fk in selected:
        typical, bound, src = hist.mem_profile_gib(ek, fk)
        size = hist.doubt_size_gib({"key_exact": ek, "key_family": fk})
        doubt = None if size is None or max(typical, size) >= bound else round(max(typical, size), 3)
        exp = hist.expected_s(ek, fk, 60.0)
        mc = hist.mean_cores(ek, fk, 1.0)
        items.append({"key": ek, "mem_gib": bound, "source": src, "wall_s": round(exp, 1), "cores": round(mc, 2),
                      **({} if doubt is None else {"doubt_gib": doubt})})
    if args.json:
        print(json.dumps({
            "queue": queue_name,
            "items": items,
            "total": total,
            "limit": args.limit,
            "truncated": truncated,
        }, indent=2))
    else:
        for it in items:
            print(f"{it['mem_gib']:5.2f}G ({it['source']:<10}) {it['wall_s']:5.0f}s {it['cores']:4.1f}c  {it['key']}"
                  + (f"  (doubt {it['doubt_gib']:.2f}G where a cgroup caps it)" if "doubt_gib" in it else ""))
        if truncated:
            print(f"(showing {len(items)} of {total} entries; pass --limit 0 for all or a pattern to filter)")
    return 0


def _dispatcher_holder(store: Any, queue_name: str) -> dict[str, Any] | None:
    """The dispatcher lock's holder as the store reports it; None when not running or unavailable."""
    name = f"dispatcher-{queue_name}.lock"
    try:
        holders = store.lock_holders(names=[name])
    except Exception:
        return None
    val = holders.get(name) if isinstance(holders, dict) else None
    return val if isinstance(val, dict) else None


def _remote_predictor_notice(config: DasteamConfig, store: Any, dispatcher_host: str | None,
                             here: str) -> str | None:
    """Why this host is not reading the dispatcher's weights and outcome log; None when reading locally.

    Reads locally iff the dispatcher's lock holder is this host, or no holder is known and the store
    is local.
    """
    is_remote = bool(config.url) or not isinstance(store, LocalStore)
    if (dispatcher_host and dispatcher_host == here) or (not dispatcher_host and not is_remote):
        return None
    if dispatcher_host:
        prefix = (f"store is remote ({config.url or 'remote'}) and dispatcher runs on {dispatcher_host}"
                  if is_remote else f"dispatcher runs on {dispatcher_host}, not {here}")
        return (f"{prefix}; not reading its weights or outcome log on this host — "
                f"run `queue predictor` on {dispatcher_host}")
    remote = config.url or "remote"
    return (f"store is remote ({remote}); "
            "not reading the dispatcher's weights or outcome log on this host — "
            "run `queue predictor` on the dispatcher's host")


def _tick_model_line(model: Mapping[str, Any], dispatcher_host: str | None) -> str:
    """One compact line for `last_tick["model"]` when `queue predictor` runs off the dispatcher host."""
    who = f" on {dispatcher_host}" if dispatcher_host else ""
    setting = model.get("setting")
    if model.get("predictor") == "model":
        parts = []
        if model.get("memory_predictor") == "history":
            parts.append("history memory")
        if "steps" in model:
            parts.append(f"{int(model['steps']):,} steps")
        extra = f" ({', '.join(parts)})" if parts else ""
        return f"last tick{who}: model planning{extra}"
    if setting == "model":
        why = f" ({model['reason']})" if model.get("reason") else ""
        return f"last tick{who}: model configured, default planning{why}"
    if "steps" in model:
        return f"last tick{who}: default planning (model shadowing, {int(model['steps']):,} steps)"
    return f"last tick{who}: default planning (model off)"


def cmd_predictor(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`predictor`."""
    now = now_ts()
    holder = _dispatcher_holder(store, queue_name)
    dispatcher_host = str(holder["host"]) if holder and holder.get("host") else None
    notice = _remote_predictor_notice(config, store, dispatcher_host, host_name())
    if notice is not None:
        tick = store.get_queue_meta(queue_name=queue_name, key="last_tick")
        tick_model = tick.get("model") if isinstance(tick, dict) and isinstance(tick.get("model"), dict) else None
        if args.json:
            print(json.dumps({
                "queue": queue_name,
                "local": False,
                "notice": notice,
                "remote_store": config.url,
                "dispatcher_host": dispatcher_host,
                "predictor": f"unavailable ({notice})",
                "model": tick_model,
                "accuracy": {},
                "training": None,
                "panel": None,
                "running": [],
            }, indent=2))
        else:
            print(f"queue {queue_name}: {notice}")
            if tick_model is not None:
                print(f"  {_tick_model_line(tick_model, dispatcher_host)}")
        return 0
    switch = PredictorSwitch(qcfg, weights_path(config.home, queue_name), lambda _line: None,  # status says why
                             Calibrator(source=outcome_log_path(config.logs_dir, queue_name)))
    names = read_names(store)
    try:
        status = switch.status(now)
        info = switch.info(now)
        pred, _ = switch.plan_predictor(History(store.load_shard_history(queue_name=queue_name), qcfg), now)
        rows = _running_needs(store.tick_jobs(queue_name=queue_name, limit=TICK_JOBS), pred, now,
                              names, queue_name)
    finally:
        switch.close()
    training = read_status(status_path(config.home, queue_name))
    score = OutcomeScore(outcome_log_path(config.logs_dir, queue_name), names)
    accuracy = score.summary(now, born=(training or {}).get("born"))
    status_panel = panel(info, accuracy, score.hourly(), training, score.live_since(), now, config.timezone)
    doubt = doubt_counts(outcome_log_path(config.logs_dir, queue_name))
    mode = "per machine" if qcfg.predictor_per_machine else "machine-generic"
    weights = (f"{info['steps']} steps, written {fmt_age(max(0.0, now - info['written_at']))} ago"
               if "steps" in info else info.get("reason", ""))
    if args.json:
        print(json.dumps({"queue": queue_name, "local": True, "predictor": status, "model": info,
                          "accuracy": accuracy, "training": training, "panel": status_panel,
                          "doubt": doubt, "running": rows}, indent=2))
    else:
        print(f"queue {queue_name}: predictor {status}")
        if any(accuracy.values()) or "steps" in info or training:
            for line in text_lines(status_panel, window=args.window, machines=args.machines):
                print(f"  {line}")
        if args.details and any(accuracy.values()):
            print(f"  details: model ({mode}; {weights}) against the default, from the outcome log: "
                  f"model|default median absolute error, share at or below the high prediction")
            for line in accuracy_lines(accuracy):
                print(f"    {line}")
            print(f"    {memory_line(accuracy, qcfg.memory_predictor)}")
        if any(doubt.values()) or not qcfg.mem_doubt:
            print(f"  doubt runs{'' if qcfg.mem_doubt else ' (mem_doubt off)'}: {doubt['start']} started, "
                  f"{doubt['kill']} killed past their reservation, {doubt['passed']} of those passed when run again")
        for r in rows:
            print(f"  {r['job']}/{r['shard']} on {r['machine']} at {r['elapsed_s']:.0f}s: "
                  f"mem {r['mem_gib']:.2f}-{r['mem_hi_gib']:.2f}G cpu {r['cores']:.1f}-{r['cores_hi']:.1f}c "
                  f"left {r['remaining_s']:.0f}-{r['remaining_hi_s']:.0f}s "
                  f"peak {r['peak_gib']:.2f}-{r['peak_hi_gib']:.2f}G")
    return 0


def cmd_train(*, args, bg, config, qcfg, queue_name, store) -> int | None:
    """`train-serve`, `train-init`, `train-range`, `train-eval`. The logs' machine names are read through the
    store's renames; train-serve refuses a run-data file made before the newest rename."""
    names = read_names(store)
    if args.cmd == "train-serve":
        owed = rebuild_owed(runs_path(config.home, queue_name), names.newest_at())
        if owed is not None:
            print(f"queue: train-serve refused: {owed}", file=sys.stderr)
            return 1
    try:  # imports PyTorch: only here
        from ..train.holdout import run_train_eval
        from ..train.init import run_train_init, run_train_range
        from ..train.serve import run_train_serve
    except ImportError as e:
        print(f"queue: {args.cmd} needs PyTorch (pip install 'dasteam[train]'): {e}", file=sys.stderr)
        return EX_UNAVAILABLE
    if args.cmd == "train-serve":
        return run_train_serve(config.home, config.logs_dir, qcfg, names, interval_s=args.interval)
    if args.cmd == "train-range":
        return run_train_range(config.home, config.logs_dir, queue_name, names, qcfg)
    if args.cmd == "train-eval":
        return run_train_eval(
            Path(args.logs) if args.logs else config.logs_dir, queue_name, names, qcfg,
            half_life_h=qcfg.train_half_life_h if args.half_life is None else args.half_life,
            replay=qcfg.train_replay if args.replay is None else args.replay,
            cutoff=None if args.cutoff is None else _time_arg("--cutoff", args.cutoff), holdout=args.holdout,
            epochs=args.epochs, batch=args.batch, shuffle=args.shuffle, lr=args.lr, seed=args.seed,
            machine_vectors=args.machine_vectors, as_json=bool(args.json))
    return run_train_init(config.home, config.logs_dir, queue_name, names, qcfg,
                          epochs=args.epochs, batch=args.batch, shuffle=args.shuffle, lr=args.lr,
                          include_unmatched=args.include_unmatched)


# Each command's function, by command name.
COMMANDS = {
    "graph": cmd_graph,
    "validate": cmd_validate,
    "run": cmd_run,
    "submit": cmd_submit,
    "list": cmd_list,
    "out": cmd_out,
    "show": cmd_show,
    "status": cmd_status,
    "wait": cmd_wait,
    "cancel": cmd_cancel,
    "apply": cmd_apply,
    "unpin": cmd_unpin,
    "prio": cmd_prio,
    "approve": cmd_approve_deny,
    "deny": cmd_approve_deny,
    "serve": cmd_serve,
    "worker": cmd_worker,
    "workers": cmd_workers,
    "run-data": cmd_run_data,
    "hold": cmd_hold,
    "resume": cmd_resume,
    "load": cmd_load,
    "history": cmd_history,
    "predictor": cmd_predictor,
    "train-serve": cmd_train,
    "train-init": cmd_train,
    "train-range": cmd_train,
    "train-eval": cmd_train,
}


def run_cli(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return run("queue", lambda: _run(args))


def _run(args: argparse.Namespace) -> int:
    if args.cmd == "load":
        return cmd_load(args=args, bg=None, config=None, qcfg=None, queue_name=args.queue, store=None) or 0
    config = load_config(home=args.home, url=args.url, token=args.token)
    store = open_store(config)
    bg = _load_graph_if_any(args)
    queue_name = args.queue or (bg.queue_name if bg else "default")
    qcfg = config.queue_config(queue_name)
    return COMMANDS[args.cmd](args=args, bg=bg, config=config, qcfg=qcfg, queue_name=queue_name, store=store) or 0


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
