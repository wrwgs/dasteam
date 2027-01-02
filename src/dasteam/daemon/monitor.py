# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Non-LLM SLA & host-health monitor (replaces 10-min manager LLM polls, watchdogs & mem-watchdog)."""

from __future__ import annotations

import math
import os
import re
import sys
import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Any

from .. import github_usage, scratch
from ..adapters.screen import RESET_MAX, sanitize_line
from ..adapters.transcript import session_outage
from ..config import DasteamConfig
from ..fans.install import START as FAN_SERVICE_START
from ..levels import format_free, normalize_free
from ..managed.limits import LIMITS_KEPT_S, account_limits, account_name, account_of, holders, is_named, reset_text
from ..managed.sessions import published_codex_servers, published_sessions
from ..managed.team import published_state
from ..platform.metrics import DiskSpace, GIB, HostSampler
from ..platform.notify import notify_owner
from ..platform.session_cgroup import ALERT_SHARE
from ..queue import cache_prune, speed, start_check
from ..scratch import size as scratch_size
from ..scratch.report import fmt_size
from ..store.alerts import AlertRouter
from ..store.client import RemoteStore
from ..store.common import LIVE_STATES
from ..store.db import LocalStore
from ..subagents import add_task_hint
from ..util import (
    CAPACITY_EXEMPT_ROLES,
    WAITING_STATUS_RE,
    StoreBusy,
    StoreUnavailable,
    UnknownMethod,
    UsageError,
    fmt_age,
    fmt_ts,
    handle_stop_signals,
    host_name,
    now_ts,
)
from . import storewatch
from .github import QUOTA_FLOOR, GitHubWatcher, PollResult, configured_interval


# How long after a usage limit's reset a member still stopped is reported again: the time it
# takes someone who saw the first alert to continue it.
DOWN_RESET_GRACE_S = 600.0

# At the default 30-second interval, a line for every check would add 2,880 lines a day. Log slow
# checks individually and the distribution every 100 checks instead (about one summary per 50 minutes).
SLOW_CHECK_S = 1.0
CHECK_SUMMARY_EVERY = 100

# Task states that alert (`task_stuck`) when a task stays in them without change for task_stuck_s,
# with what its owner should do.
STUCK_TASK_STATES = ("in_progress", "blocked", "acked")

# Managed pane watcher (`_managed_panes`, docs/managed.md, "Pane watching"): consecutive looks
# required before telling (2 looks at 120 s each so a prompt answered within two minutes raises
# nothing), alert kinds, and the states that also raise an optionless owner question.
PANE_MIN_LOOKS = 2
PANE_ALERT_KINDS = frozenset({
    "managed_pane_permission",
    "managed_pane_limit",
    "managed_pane_login",
    "managed_pane_unresponsive",
})
PANE_QUESTION_STATES = frozenset({"permission", "limit", "login"})

# A managed session that holds more than `ALERT_SHARE` of its memory limit for this long (`_session_memory`).
SESSION_MEMORY_KIND = "session_memory"
SESSION_MEMORY_S = 120.0

# The fans of the machines (`_fans`, docs/fans.md): a safety rule in effect, by the fan service's word
# for it, and a service that does not run where its config is. A worker that has not reported for
# `FAN_STALE_S` says nothing about now; a restart of the service takes less than `FAN_DOWN_GRACE_S`.
FAN_SAFETY_KIND = "fan_safety"
FAN_DOWN_KIND = "fan_service_down"
FAN_RULES = {"hot": "too hot", "blind": "no temperature", "stall": "stalled", "write": "cannot be set"}
FAN_STALE_S = 30.0
FAN_DOWN_GRACE_S = 60.0

# An account's limit alerts from this percentage of a window used (`_account_limits`), once: managers
# get no reminder, since nothing but the reset clears it.
LIMIT_ALERT_KIND = "account_limit"
LIMIT_ALERT_PERCENT = 90.0

# Alerts reporting an event rather than a condition: nothing clears them, so they are resolved
# once this old (minutes). `[monitor.alert_ttl_minutes]` in config.toml overrides or adds kinds.
EVENT_ALERT_TTL_MIN: dict[str, float] = {
    "swap_thrash": 5.0,
    "host_low_mem": 5.0,
    "local_server_stopped": 5.0,
    "codex_wake_failed": 5.0,
    "mem_kill": 30.0,
    "checkout_broken": 30.0,
    "queue_memory": 30.0,
    "service_restarted": 30.0,
    speed.ALERT_KIND: 30.0,  # a machine's measured speed moved (`queue/speed.py`)
}


class TeamMonitor:
    """Deterministic Python monitor that wakes managers ONLY when an SLA actually trips.

    One monitor serves every team on the mailbox: an alert about a team's members, tasks or jobs
    goes to that team's active managers or to the member who answers for it, in the team's topic
    (who gets which kind: docs/monitor.md, "Alerts"); a machine-wide alert goes to the managers
    of every live team. Routine alerts never go to an architect; only `member_down` of a manager
    does. The monitor's own `manager` (in its `topic`) gets what would otherwise reach nobody.
    Alerts deduplicate across monitors, so an extra monitor does no harm."""

    def __init__(
        self,
        store: LocalStore | RemoteStore,
        config: DasteamConfig,
        *,
        manager: str | None = None,
        topic: str | None = None,
        mem_alert_gib: float = 6.0,
        listener_grace_s: float = 120.0,
        dispatcher_grace_s: float = 60.0,
        store_grace_s: float | None = None,
        github: GitHubWatcher | None = None,
        stall_s: float = 300.0,
        subagent_idle_s: float = 3600.0,
        member_idle_s: float = 1800.0,
        unresponsive_deliveries: int = 3,
        task_stuck_s: float = 4 * 3600.0,
        scratch_grace_s: float = 1800.0,
        subagent_join_s: float = 300.0,
        _clock: Callable[[], float] | None = None,
        _wall_clock: Callable[[], float] | None = None,
        _notify_owner: Callable[[str, str], bool] | None = None,
    ) -> None:
        self.store = store
        self.config = config
        self.manager = manager
        self.topic = topic
        memory_topic = config.monitor.get("queue_memory_topic")
        memory_to = config.monitor.get("queue_memory_to")
        if bool(memory_topic) != bool(memory_to) or (memory_to is not None and
                (not isinstance(memory_to, list) or not all(isinstance(x, str) and x for x in memory_to))):
            raise UsageError("[monitor] queue_memory_topic and queue_memory_to must name a topic and recipients")
        self.mem_alert_gib = float(mem_alert_gib)
        try:
            self.disk_alert_gib = float(config.monitor.get("disk_alert_gib", 150))
            if not math.isfinite(self.disk_alert_gib) or self.disk_alert_gib < 0:
                raise ValueError
        except (TypeError, ValueError):
            raise UsageError("[monitor] disk_alert_gib must be a nonnegative number") from None
        self.listener_grace_s = float(listener_grace_s)
        self.dispatcher_grace_s = float(dispatcher_grace_s)
        self.store_grace_s = storewatch.configured_store_grace_s(config, store_grace_s)
        notifier = _notify_owner or notify_owner
        clock_fn = _clock or time.monotonic
        wall_fn = _wall_clock or now_ts
        local_host = host_name()
        self._store_outage = storewatch.OutageTracker(
            threshold_s=self.store_grace_s,
            host=local_host,
            timezone=config.timezone,
            clock=clock_fn,
            wall_clock=wall_fn,
            notify=notifier,
        )
        self._daemon_outage = storewatch.OutageTracker(
            threshold_s=self.store_grace_s,
            host=local_host,
            timezone=config.timezone,
            clock=clock_fn,
            wall_clock=wall_fn,
            notify=notifier,
        )
        self.sampler = HostSampler()
        self._low_mem_streak = 0
        self._session_over: dict[str, float] = {}  # since when, by alert key (`_session_memory`)
        self._check_durations: deque[float] = deque(maxlen=CHECK_SUMMARY_EVERY)
        self._check_count = 0
        self.github = github
        self.stall_s = float(stall_s)  # 0: no stalled-shard alerts
        self.subagent_idle_s = float(subagent_idle_s)  # 0: never remove leftover sub-agents
        self.member_idle_s = float(member_idle_s)  # 0: no member_idle alerts
        self.unresponsive_deliveries = int(unresponsive_deliveries)  # 0: no member_unresponsive alerts
        self.task_stuck_s = float(task_stuck_s)  # 0: no task_stuck alerts
        self.scratch_grace_s = float(scratch_grace_s)
        self.subagent_join_s = float(subagent_join_s)  # how long a started sub-agent has to register
        self._orphan_since: dict[str, float] = {}  # scratch tree -> when it was first seen orphaned
        self.scratch_sizes = scratch_size.Sizes(config.scratch_root) if config.scratch_root else None
        try:
            self.escalate_s = float(config.monitor.get("escalate_minutes", 30)) * 60.0
            if not math.isfinite(self.escalate_s) or self.escalate_s < 0:
                raise ValueError
        except (TypeError, ValueError):
            raise UsageError("[monitor] escalate_minutes must be a nonnegative number") from None
        # Lake caches pruned under a cap (`[monitor] lake_caches`, `lake_cache_cap_gib`; see
        # `queue.cache_prune`), on the pruner's own thread.
        caches = config.monitor.get("lake_caches") or []
        if not isinstance(caches, list) or not all(isinstance(d, str) and d for d in caches):
            raise UsageError("[monitor] lake_caches must be a list of directories")
        try:
            cap_gib = float(config.monitor.get("lake_cache_cap_gib", cache_prune.DEFAULT_CAP_GIB))
            if not math.isfinite(cap_gib) or cap_gib < 0:
                raise ValueError
        except (TypeError, ValueError):
            raise UsageError("[monitor] lake_cache_cap_gib must be a nonnegative number") from None
        self.cache_pruner = cache_prune.CachePruner(
            caches, int(cap_gib * cache_prune.GIB), log_path=config.logs_dir / "lake-cache-prune.log",
            name="dasteam monitor") if caches else None
        ttl = dict(EVENT_ALERT_TTL_MIN)
        ttl.update({str(k): float(v) for k, v in (config.monitor.get("alert_ttl_minutes") or {}).items()})
        self.alert_ttl_s = {k: v * 60.0 for k, v in ttl.items() if v > 0}  # 0: kept until resolved by hand
        self._active_jobs: list[dict[str, Any]] = []  # read once per pass (`check_once`)
        self.start_check_topic = config.monitor.get("start_check_topic") or topic
        self._start_checks: dict[str, start_check.StartCheck] = {}  # by queue, each once seen active
        self._start_check_errors: dict[str, str] = {}  # the last one told, by queue

    def _down_detail(self, m: dict[str, Any], out: dict[str, Any], reset_passed: bool) -> str:
        """What a `member_down` alert says: the failure, what the member holds, what to do."""
        agent, key = m["agent"], m["agent_key"]
        until = out.get("until")
        head = f"{agent} is down: {out['cause']}"
        if until:
            head += f" (resets {fmt_ts(float(until), self.config.timezone)})"
        tasks = self.store.list_tasks(owner=key, states=["open"])
        jobs = [j for j in self._active_jobs
                if str(j.get("who") or "").lower() == key or str(j.get("who") or "").lower().startswith(key + ".")]
        trees = scratch.owned(self.store, self.config.scratch_root, key) if self.config.scratch_root else []
        held = [part for part in (
            ("tasks " + ", ".join(f"#{t['id']}" for t in tasks)) if tasks else "",
            ("jobs " + ", ".join(str(j["id"]) for j in jobs)) if jobs else "",
            ("scratch trees " + scratch.listing(trees)) if trees else "",
        ) if part]
        holds = "It holds " + "; ".join(held) + "." if held else "It holds no open task, job or scratch tree."
        takeover = f"`msg takeover {agent} --to <successor>`"
        if reset_passed:
            todo = (f"The limit reset and {agent} is still stopped: ask the owner to continue it in its "
                    f"terminal, or hand its work on with {takeover}.")
        elif until:
            todo = (f"It does not resume by itself: once the limit resets, the owner continues it in its "
                    f"terminal. For a longer outage, hand its work on with {takeover}.")
        else:
            todo = (f"It needs the owner to continue, log in, or move it to another model or CLI in its "
                    f"terminal; meanwhile hand its work on with {takeover} if it cannot wait.")
        return f"{head}. {holds} {todo}"

    @staticmethod
    def _stuck_detail(t: dict[str, Any], age_s: float) -> str:
        """What a `task_stuck` alert says: the task, its state and for how long, what to do."""
        head = f"task #{t['id']} ({t['title']}) owned by {t['owner_disp']}"
        hours = f"{int(age_s // 3600)}h"
        if t["state"] == "blocked":
            return (f"{head} has been blocked without an update for {hours}: {t['owner_disp']} says what it waits on "
                    f"in its summary (`msg task update {t['id']} --summary \"waiting on ...\"`) or hands it on "
                    f"(`msg task update {t['id']} --owner NAME`)")
        if t["state"] == "acked":
            return (f"{head} has been acked without an update for {hours}: {t['owner_disp']} starts it "
                    f"(`msg task update {t['id']} --state in_progress`) or gives it back "
                    f"(`msg task update {t['id']} --owner {t['assigner_disp']}`)")
        return f"{head} has been in progress without an update for {hours}"

    @staticmethod
    def _parent_session_ended(sub: dict[str, Any], tops: dict[str, dict[str, Any]]) -> bool:
        """Whether the parent session that started sub-agent `sub` has ended: the parent re-joined
        in a new session, left or retired. Unknown (False) for a sub-agent joined before schema 19."""
        started_by = sub.get("parent_session")
        if not started_by:
            return False
        parent = tops.get(str(sub.get("parent") or ""))
        return parent is None or parent.get("session_id") != started_by or parent["state"] in ("done", "retired")

    @staticmethod
    def _waits_on(key: str, everyone: list[dict[str, Any]], watched: set[str], blocked: set[str]) -> bool:
        """Whether member `key` has something open that a "waiting" status can wait on, besides a
        job (checked before): a registered sub-agent, a watched PR or workflow run, or a blocked
        task, its own or one of its sub-agents'."""
        def mine(who: str) -> bool:
            return who == key or who.startswith(key + ".")
        return (any(r.get("parent") == key and r["state"] not in ("done", "retired") for r in everyone)
                or any(mine(w) for w in watched) or any(mine(o) for o in blocked))

    @staticmethod
    def _down_owner(m: dict[str, Any], everyone: list[dict[str, Any]], down: set[str]) -> str | None:
        """Who answers a `member_down` alert first: the team's managers (None) unless the member
        down is a manager, then a live architect of its team who is not down himself."""
        return TeamMonitor._team_architect(m, everyone, down) if m.get("role") == "manager" else None

    @staticmethod
    def _team_architect(m: dict[str, Any], everyone: list[dict[str, Any]], down: set[str]) -> str | None:
        """The name of a live architect of one of member `m`'s teams who is not down himself."""
        teams = set(m.get("topics") or [])
        for r in everyone:
            if (r.get("role") == "architect" and not r.get("parent") and r["state"] in LIVE_STATES
                    and r["agent_key"] not in down and teams & set(r.get("topics") or [])):
                return str(r["agent"])
        return None

    def _emit_alert(
        self,
        *,
        kind: str,
        dedup_key: str,
        detail: str,
        teams: list[str] | None = None,
        agent: str | None = None,
        owner: str | None = None,
        managers: bool = False,
        items: list[str] | None = None,
        mail_subject: str | None = None,
        mail_detail: str | None = None,
    ) -> dict[str, Any]:
        """Record an alert; `create_alert` gives a new one its documented immediate route."""
        teams = list(dict.fromkeys(t for t in (teams or []) if t))
        return self.store.create_alert(
            kind=kind,
            dedup_key=dedup_key,
            detail=detail,
            topic=teams[0] if teams else None,
            agent=agent,
            owner=owner,
            items=items,
            teams=teams,
            managers=managers,
            fallback_manager=self.manager,
            fallback_topic=self.topic,
            mail_subject=mail_subject,
            mail_detail=mail_detail,
        )

    def _notify(self, kind: str, detail: str, teams: list[str], *, owner: str | None = None,
                managers: bool = False, agent: str | None = None, subject_kind: str | None = None,
                subject: str | None = None) -> None:
        """Escalations use the same recipient router as immediate delivery."""
        AlertRouter(self.store, manager=self.manager, topic=self.topic).notify(
            kind, detail, teams, owner=owner, managers=managers, agent=agent, subject_kind=subject_kind,
            subject=subject,
        )

    def _escalate(self, ts: float) -> None:
        """Mail the team's managers about each alert that is still open and not dismissed after
        `escalate_s` (whether it went to its owner or to them first), then after twice as long each
        time. Events that expire are left out."""
        if self.escalate_s <= 0:
            return
        for a in self.store.list_alerts(open_only=True, include_dismissed=False, limit=200):
            if a["kind"] in self.alert_ttl_s or a["kind"] == LIMIT_ALERT_KIND:
                continue
            n = int(a.get("escalations") or 0)
            since = float(a.get("escalated_at") or a["created_at"])
            if ts - since < self.escalate_s * 2 ** n:
                continue
            if not self.store.claim_alert_escalation(alert_id=a["id"], escalations=n):
                continue
            age = fmt_age(ts - float(a["created_at"]))
            detail = (
                f"still unresolved after {age} (reminder {n + 1}): {a['detail']} "
                f"-- dismiss it on the dashboard or with `dasteam alerts --resolve {a['id']}` once handled"
            )
            safe_subject: str | None = None
            if a["kind"] in PANE_ALERT_KINDS:
                trusted_head = str(a["detail"]).split("Terminal text (untrusted):", 1)[0].strip()
                safe_subject = f"still unresolved after {age} (reminder {n + 1}): {trusted_head}"
            self._notify(a["kind"], detail, [a["topic"]] if a.get("topic") else [],
                         agent=a.get("agent"), subject_kind=f"{a['kind']} escalated", subject=safe_subject)

    def _active_teams(self) -> list[str]:
        """Teams with a member who has not left or retired (a finished team has none)."""
        return sorted({
            t for r in self.store.who(topic=None, include_all=False)
            if r["state"] not in ("done", "retired") for t in (r.get("topics") or [])
        })

    def _github_watch_topics(self) -> set[str]:
        """Topics that currently hold at least one active PR or workflow run watch."""
        return {
            str(w["topic"])
            for kind in ("pr", "run")
            for w in self.store.list_github_watches(kind=kind)
            if w.get("topic")
        }

    @staticmethod
    def _github_watch_label(kinds: set[str] | None) -> str:
        if kinds == {"run"}:
            return "workflow run watches"
        if kinds == {"pr", "run"}:
            return "GitHub watches"
        return "pull request watches"

    def check_once(self) -> list[dict[str, Any]]:
        fired: list[dict[str, Any]] = []
        ts = now_ts()

        # Queue events are durably recorded by the dispatcher, so incidents that occur
        # between monitor passes or while the monitor restarts are not lost.
        for event in self.store.list_alerts(open_only=True, limit=10000):
            if event.get("kind") != "queue_memory_event":
                continue
            alert = self._emit_alert(kind="queue_memory", detail=event["detail"],
                                     dedup_key=f"queue_memory:{event['id']}")
            self.store.resolve_alert(event["id"])
            fired.append(alert)

        # 1. Overdue unacked tasks (+ auto-resolve cleared ack_overdue alerts). A finished team's
        # leftover tasks alert nobody: the team is gone (its tasks stay in the store).
        active_teams = set(self._active_teams())
        overdue = [t for t in self.store.overdue_tasks() if t["topic"] in active_teams]
        overdue_keys = {f"ack_overdue:task:{t['id']}" for t in overdue}
        for task in overdue:
            age_m = int((ts - float(task["assigned_at"])) / 60.0)
            a = self._emit_alert(
                kind="ack_overdue",
                dedup_key=f"ack_overdue:task:{task['id']}",
                detail=(
                    f"task #{task['id']} ({task['title']}) assigned to {task['owner_disp']} "
                    f"is unacked after {age_m}m"
                ),
                teams=[task["topic"]],
                agent=task["owner"],
                owner=task["owner_disp"],
                managers=True,
            )
            fired.append(a)

        # 2. Active top-level sessions missing a live listener past grace period, in every
        # team: one monitor serves them all, alerting each member's own team's managers.
        roster = self.store.who(topic=None, include_all=False)
        healthy_agents: set[str] = set()
        for member in roster:
            if "." in member["agent_key"]:
                continue  # sub-agents don't require persistent listeners
            if member["state"] == "done" or member["listening"]:
                healthy_agents.add(member["agent_key"])
                continue
            if float(member["age_s"]) >= self.listener_grace_s:
                a = self._emit_alert(
                    kind="listener_dead",
                    dedup_key=f"listener_dead:{member['agent_key']}:{int(member['heartbeat_at'])}",
                    detail=(
                        f"{member['agent']} ({member['cli']} on {member['host']}) has no live listener "
                        f"(last seen {int(member['age_s'])}s ago; status: {member['status']})"
                    ),
                    teams=member["topics"],  # every team the member is in
                    agent=member["agent_key"],
                )
                fired.append(a)

        # 3. Queues with active jobs whose dispatcher stopped renewing its lease. The
        # dispatcher renews it every tick and deletes it on a clean exit, so a stale or
        # missing lease means waiting jobs make no progress.
        dead_keys: set[str] = set()
        for qname in self.store.active_queue_names():
            lease = self.store.get_queue_meta(qname, "dispatcher_lease")
            lease_t = float(lease["t"]) if lease else None
            if lease_t is not None and ts - lease_t < self.dispatcher_grace_s:
                continue
            dedup_key = f"dispatcher_dead:{qname}:{int(lease_t) if lease_t is not None else 'none'}"
            dead_keys.add(dedup_key)
            if lease is None:
                detail = f"queue {qname!r} has active jobs but no dispatcher (start `queue serve`)"
            else:
                detail = (
                    f"queue {qname!r} dispatcher (pid {lease.get('pid')} on {lease.get('host')}) "
                    f"has not renewed its lease for {int(ts - float(lease_t))}s; jobs are not being scheduled"
                )
            fired.append(
                self._emit_alert(
                    kind="dispatcher_dead",
                    dedup_key=dedup_key,
                    detail=detail,
                )
            )

        # 3b. Running shards that have used next to no CPU for stall_s (e.g. a deadlocked
        # build cache): they make no progress but keep their memory reservations. The
        # dispatcher reports since when each is idle; only a live dispatcher's report counts.
        stalled_keys: set[str] = set()
        if self.stall_s > 0:
            topics = {t["name"] for t in self.store.list_topics()}
            for qname in self.store.active_queue_names():
                tick = self.store.get_queue_meta(qname, "last_tick") or {}
                if not tick or ts - float(tick.get("t") or 0.0) >= self.dispatcher_grace_s:
                    continue
                for sh in tick.get("stalled") or []:
                    idle_s = float(tick["t"]) - float(sh["idle_since"])
                    if idle_s < self.stall_s:
                        continue
                    key = f"shard_stalled:{sh['job_id']}:{sh['shard_id']}:{int(sh['idle_since'])}"
                    stalled_keys.add(key)
                    team = str(sh.get("team") or "")
                    team = team if team.lower() in topics else None
                    fired.append(
                        self._emit_alert(
                            kind="shard_stalled",
                            dedup_key=key,
                            detail=(
                                f"shard {sh['job_id']}/{sh['shard_id']} ({sh['who']}: {sh['label'][:60]}) has used "
                                f"~0 CPU for {fmt_age(idle_s)} while reserving {sh['bound_gib']:.1f}G "
                                f"(using {sh['mem_gib']:.1f}G); check what it waits on (e.g. a hung build cache "
                                f"or lock) before restarting anything"
                            ),
                            teams=[team] if team else [],
                            agent=str(sh["who"]).lower(),
                            owner=str(sh["who"]),
                        )
                    )

        # 3c. Leftover sub-agents: registered, no listener, no running job and no activity for
        # subagent_idle_s. A finished sub-agent whose SubagentStop or retire never arrived is
        # removed (its open tasks go to its parent) and its parent told, without waking it —
        # even when keyed by its CLI's sub-agent id and its parent kept the same session id
        # across restarts. If the parent session that started it has ended, the notice says so.
        everyone = self.store.who(topic=None, include_all=True)
        tops = {r["agent_key"]: r for r in everyone if not r.get("parent")}
        self._active_jobs = self.store.list_jobs(active_only=True, limit=500)  # this pass's (`_down_detail`)
        active_who = {str(j["who"]).lower() for j in self._active_jobs}
        if self.subagent_idle_s > 0:
            for sub in everyone:
                if not sub.get("parent") or sub["state"] in ("done", "retired") or sub["listening"]:
                    continue
                orphaned = self._parent_session_ended(sub, tops)
                if float(sub["age_s"]) < self.subagent_idle_s or sub["agent_key"] in active_who:
                    continue
                moved = self.store.leave_session(agent=sub["agent"], notify_parent=False).get("tasks") or []  # told below
                parent = str(sub["agent"]).split(".", 1)[0]
                parent_row = tops.get(parent.lower())
                topic = ((parent_row or {}).get("topics") or sub["topics"] or [None])[0]
                to = self.store.route_recipients(topic=topic, agents=[parent])["to"] if topic else []
                if to:
                    tasks_s = (" Its open tasks are yours now: " + ", ".join(f"#{t['id']} ({t['title']})" for t in moved) + "."
                               if moved else "")
                    try:
                        self.store.send_message(
                            topic=topic,
                            sender="dasteam.monitor",
                            to=to,
                            kind="note",
                            priority="fyi",
                            subject=f"removed sub-agent {sub['agent']}: no activity for {int(sub['age_s'] // 60)}m",
                            body=(
                                f"{sub['agent']} had no listener, no running job and no activity for "
                                f"{int(sub['age_s'] // 60)}m"
                                + (", and the session of yours that started it has ended" if orphaned else "")
                                + f", so it was removed from the roster.{tasks_s} Sub-agents retire as soon as "
                                f"their result is delivered (`msg retire`)."
                            ),
                        )
                    except Exception as e:
                        print(f"dasteam monitor: could not tell {parent} about {sub['agent']}: {e}", file=sys.stderr, flush=True)

        # 3c1. Sub-agents a member's CLI started (its SubagentStart hook) that have not registered:
        # nobody on the team sees their work. Tells the parent and its team's managers.
        unregistered_keys: set[str] = set()
        for sub in self.store.unregistered_subagents():
            age = ts - float(sub["started_at"])
            if age < self.subagent_join_s:
                continue
            dedup = f"subagent_unregistered:{sub['agent_id']}"
            unregistered_keys.add(dedup)
            fired.append(
                self._emit_alert(
                    kind="subagent_unregistered",
                    dedup_key=dedup,
                    detail=(
                        f"{sub['parent']} runs a sub-agent that has not registered for {int(age // 60)}m "
                        f"({sub['cli']} {sub['agent_type']}, id {sub['agent_id']}). {sub['parent']}: stop it, or give it a "
                        f"task ({add_task_hint(sub['parent'] + '.<name>')}) and tell it to run `msg brief <task-id>`."
                    ),
                    teams=sub["topics"],
                    agent=str(sub["parent"]).lower(),
                    owner=sub["parent"],
                    managers=True,
                )
            )

        # 3c2. Members down: a member's CLI stopped on a failure it does not recover from by
        # itself (a usage limit, an expired login, the API unavailable), read from the end of its
        # transcript (`session_outage`) and recorded on its session for the roster. Tells the
        # team's managers what it holds (a manager's own, the architect of its team); once a known reset time has passed and it is still
        # stopped, tells them again (a new alert): someone has to continue it in its terminal.
        down_keys: set[str] = set()
        down_members: set[str] = set()
        for m in everyone:
            if m.get("parent") or m["state"] in ("done", "retired") or not m.get("transcript_path") or not m.get("session_id"):
                continue
            out = session_outage(str(m.get("cli") or ""), str(m["transcript_path"]))
            was = (m.get("down"), m.get("down_until"))
            now_down = (out["cause"], out.get("until")) if out else (None, None)
            if now_down != was:
                self.store.set_session_down(session_id=m["session_id"], cause=now_down[0], until=now_down[1],
                                            at=out.get("at") if out else None)
            if not out:
                continue
            key = m["agent_key"]
            down_members.add(key)
            until = out.get("until")
            reset_passed = until is not None and ts >= float(until) + DOWN_RESET_GRACE_S
            dedup = f"member_down:{key}:{out['cause']}:{int(until or 0)}:{'reset' if reset_passed else 'down'}"
            down_keys.add(dedup)
            fired.append(
                self._emit_alert(
                    kind="member_down",
                    dedup_key=dedup,
                    detail=self._down_detail(m, out, reset_passed),
                    teams=m["topics"],
                    agent=key,
                    owner=self._down_owner(m, everyone, down_members),
                )
            )

        # 3d. Idle members: no activity, no status change, no running job (their own or a
        # sub-agent's) and no live sub-agent for member_idle_s, unless a manager told them to
        # stand by (`msg standby`). A status saying it waits holds while there is something to
        # wait on (`_waits_on`). Tells their team's managers.
        idle_keys: set[str] = set()
        watched: set[str] | None = None
        blocked: set[str] = set()
        if self.member_idle_s > 0:
            live_subs = {
                str(r["parent"]) for r in everyone
                if r.get("parent") and r["state"] not in ("done", "retired") and float(r["age_s"]) < 600
            }
            for m in everyone:
                if (m.get("parent") or m["state"] in ("done", "retired") or m.get("role") == "manager"
                        or m.get("standby") or m["agent_key"] in down_members):
                    continue
                key = m["agent_key"]
                last = max(float(m.get("last_turn_at") or 0.0), float(m.get("status_at") or 0.0))
                if ts - last < self.member_idle_s or key in live_subs:
                    continue
                if any(w == key or w.startswith(key + ".") for w in active_who):
                    continue
                waiting = bool(WAITING_STATUS_RE.match(str(m.get("status") or "")))
                if waiting:
                    if watched is None:  # read once a pass, only when needed
                        watched = {str(w["agent"]) for kind in ("pr", "run")
                                   for w in self.store.list_github_watches(kind=kind)}
                        blocked = {str(t["owner"]) for t in self.store.list_tasks(states=["blocked"])}
                    if self._waits_on(key, everyone, watched, blocked):
                        continue
                dedup = f"member_idle:{key}:{int(last)}"
                idle_keys.add(dedup)
                why = ("status says waiting, but no job, sub-agent, watch or blocked task is open" if waiting else
                       "no activity, no status change, no running job and no sub-agent")
                fired.append(
                    self._emit_alert(
                        kind="member_idle",
                        dedup_key=dedup,
                        detail=(
                            f"{m['agent']} has been idle for {int((ts - last) // 60)}m: {why} (status: {m['status']})"
                        ),
                        teams=m["topics"],
                        agent=key,
                    )
                )

        # 3d1. Spare capacity: a member has free slots (`msg status --free L6=1`) and no manager has
        # answered, by assigning it work or telling it to stand by. Tells their team's managers,
        # naming the free levels; escalates like any open alert. New free slots are a new alert.
        # A manager's own free slots go to that manager, who finds itself work: they are routine,
        # not the architect's.
        capacity_keys: set[str] = set()
        for m in everyone:
            if m.get("parent") or m["state"] not in LIVE_STATES or m.get("role") in CAPACITY_EXEMPT_ROLES:
                continue
            levels = normalize_free(m.get("free_levels"))
            if not levels or m.get("standby"):
                continue
            key = m["agent_key"]
            free = format_free(levels)
            dedup = f"member_capacity:{key}:{free}"
            capacity_keys.add(dedup)
            alert = self._emit_alert(
                kind="member_capacity",
                dedup_key=dedup,
                detail=(
                    f"{m['agent']} has free slots {free}: a slot takes a task of its level or below "
                    f"(status: {m['status']}). Assign work (`msg task add --to {m['agent']}`) or "
                    f"answer `msg standby {m['agent']}`."
                ),
                teams=m["topics"],
                agent=key,
                owner=m["agent"] if m.get("role") == "manager" else None,
            )
            if not alert.get("suppressed"):
                fired.append(alert)

        # 3d2. Unresponsive members: repeated background `msg wait` deliveries with no turn end,
        # reply, ack, check, or status update (e.g. a session stuck in a runaway tool loop).
        unresp_keys: set[str] = set()
        if self.unresponsive_deliveries > 0:
            for m in everyone:
                if m.get("parent") or m["state"] in ("done", "retired"):
                    continue
                wd = int(m.get("wait_deliveries") or 0)
                if wd < self.unresponsive_deliveries:
                    continue
                key = m["agent_key"]
                last = max(float(m.get("last_turn_at") or 0.0), float(m.get("status_at") or 0.0))
                dedup = f"member_unresponsive:{key}:{int(last)}"
                unresp_keys.add(dedup)
                fired.append(
                    self._emit_alert(
                        kind="member_unresponsive",
                        dedup_key=dedup,
                        detail=(
                            f"{m['agent']} received {wd} mailbox deliveries via `msg wait` without any "
                            f"turn end, reply, ack, check, or status change for {fmt_age(max(0.0, ts - last))} "
                            f"(status: {m['status']}); session may be stuck in a loop"
                        ),
                        teams=m["topics"],
                        agent=key,
                    )
                )

        # 3e. Tasks in progress, blocked or acked without any change for task_stuck_s: tell the
        # task's owner and the team's managers, with what the owner should do; not the assigner as
        # such (an architect who assigned it gets no routine alert). Any change of the task
        # resolves it.
        stuck_keys: set[str] = set()
        if self.task_stuck_s > 0:
            for t in self.store.list_tasks(states=list(STUCK_TASK_STATES)):
                if t["topic"] not in active_teams or ts - float(t["updated_at"]) < self.task_stuck_s:
                    continue
                dedup = f"task_stuck:{t['id']}:{int(float(t['updated_at']))}"
                stuck_keys.add(dedup)
                fired.append(
                    self._emit_alert(
                        kind="task_stuck",
                        dedup_key=dedup,
                        detail=self._stuck_detail(t, ts - float(t["updated_at"])),
                        teams=[t["topic"]],
                        agent=t["owner"],
                        owner=t["owner_disp"],
                        managers=True,
                    )
                )

        # 3f. Scratch trees whose owner ended (a finished sub-agent, a retired member) for
        # scratch_grace_s: tell the member who answers for them, once per member until none is left,
        # and again when trees the alert did not cover are orphaned (a dismissal covers its trees only).
        # A tree is a finding by what it holds on disk: those under scratch_size.FLOOR_BYTES are only
        # counted, and one not measured yet waits for a later check.
        orphan_keys: set[str] = set()
        if self.scratch_sizes is not None:
            states = {a["agent"]: a for a in self.store.agent_states()}
            found = scratch.orphans(self.store, self.config.scratch_root, list(states.values()))
            seen = {t for trees in found.values() for t in trees}
            self._orphan_since = {t: self._orphan_since.get(t, ts) for t in seen}
            overdue = {m: [t for t in trees if ts - self._orphan_since[t] >= self.scratch_grace_s]
                       for m, trees in sorted(found.items())}
            sizes = self.scratch_sizes.poll(t for trees in overdue.values() for t in trees)
            for member, trees in overdue.items():
                due = [t for t in trees if sizes.get(t, 0) >= scratch_size.FLOOR_BYTES]
                if not due:
                    continue
                small = [sizes[t] for t in trees if t in sizes and t not in due]
                remains = f" Small remains: {len(small)} folders, total {fmt_size(sum(small))}." if small else ""
                largest = [f"{t} ({fmt_size(sizes[t])})" for t in sorted(due, key=lambda t: (-sizes[t], t))]
                st = states[member]
                who = st["agent_disp"]
                dedup = f"scratch_orphans:{member}"
                orphan_keys.add(dedup)
                answer = (f"{who} retired leaving them; hand on those still needed by renaming them to a member's name"
                          if st["state"] == "done" else
                          f"their sub-agents have finished, so {who} answers for them; rename those kept to {who}-<purpose>")
                fired.append(
                    self._emit_alert(
                        kind="scratch_orphans",
                        dedup_key=dedup,
                        detail=(f"{len(due)} scratch trees under {self.config.scratch_root} outlived their owner: "
                                f"{scratch.listing(largest, 8)}.{remains} Remove those nobody needs; {answer}."),
                        teams=st["topics"],
                        agent=member,
                        owner=who,
                        items=due,
                    )
                )

        fired.extend(self._prune_caches())
        fired.extend(self._check_starts(ts))

        disk = DiskSpace.sample(self.config.home)
        if disk and disk.free < self.disk_alert_gib * GIB:
            fired.append(self._emit_alert(
                kind="host_low_disk", dedup_key="host_low_disk",
                detail=f"Low disk space on {self.config.home}: {disk.summary()} (alert below {self.disk_alert_gib:g} GiB).",
            ))

        exited_keys, unknown_teams = self._managed_exits(fired)
        pane_keys, unknown_pane_teams = self._managed_panes(fired, everyone)
        limit_keys = self._account_limits(fired, ts)
        session_keys, session_hosts = self._session_memory(fired, ts)
        store_unreachable_keys = self._check_daemon_health(fired, sorted(active_teams))
        fan_keys, fans_unknown = self._fans(fired, ts)
        bridge_collision_keys = {
            f"bridge_name_collision:{svc['name'][len('bridge_collision:'):]}"
            for svc in self.store.current_services(prefix="bridge_collision:")
            if str(svc.get("name") or "").startswith("bridge_collision:")
        }

        # Auto-resolve alerts whose underlying condition has cleared
        for open_a in self.store.list_alerts(open_only=True, limit=200):
            akind = open_a.get("kind")
            if akind in ("listener_dead", "stop_hook_giveup") and open_a.get("agent") in healthy_agents:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "ack_overdue" and open_a.get("dedup_key") not in overdue_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "dispatcher_dead" and open_a.get("dedup_key") not in dead_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "shard_stalled" and open_a.get("dedup_key") not in stalled_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "member_idle" and open_a.get("dedup_key") not in idle_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "subagent_unregistered" and open_a.get("dedup_key") not in unregistered_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "member_capacity" and open_a.get("dedup_key") not in capacity_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "member_down" and open_a.get("dedup_key") not in down_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "member_unresponsive" and open_a.get("dedup_key") not in unresp_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "task_stuck" and open_a.get("dedup_key") not in stuck_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "scratch_orphans" and open_a.get("dedup_key") not in orphan_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif (akind == "managed_session_exited" and open_a.get("dedup_key") not in exited_keys
                  and open_a.get("topic") not in unknown_teams):
                self.store.resolve_alert(alert_id=open_a["id"])
            elif (akind in PANE_ALERT_KINDS and open_a.get("dedup_key") not in pane_keys
                  and open_a.get("topic") not in unknown_pane_teams):
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == LIMIT_ALERT_KIND and open_a.get("dedup_key") not in limit_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif (akind == SESSION_MEMORY_KIND and open_a.get("dedup_key") not in session_keys
                  and str(open_a.get("dedup_key")).split(":")[1] in session_hosts):
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "host_low_disk":
                if self.disk_alert_gib == 0 or (disk and disk.free >= self.disk_alert_gib * GIB):
                    self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "bridge_name_collision" and open_a.get("dedup_key") not in bridge_collision_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif (akind in (FAN_SAFETY_KIND, FAN_DOWN_KIND) and open_a.get("dedup_key") not in fan_keys
                  and str(open_a.get("dedup_key")).split(":")[1] not in fans_unknown):
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == storewatch.KIND and open_a.get("dedup_key") not in store_unreachable_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind in self.alert_ttl_s and ts - float(open_a["created_at"]) >= self.alert_ttl_s[akind]:
                self.store.resolve_alert(alert_id=open_a["id"])  # an event, now old

        # 4. Portable host memory floor alert (replaces broken Linux-only mem-watchdog)
        # Compared on headroom (available without reclaimable slab), like queue admission and
        # the kill floor; mem_avail_gib > 0 only tells that the platform reported memory at all.
        m = self.sampler.sample(0.0)
        headroom = float(m.mem_headroom_gib or 0.0)
        if m.mem_avail_gib > 0 and headroom < self.mem_alert_gib:
            self._low_mem_streak += 1
            if self._low_mem_streak >= 2:
                a = self._emit_alert(
                    kind="host_low_mem",
                    dedup_key=f"host_low_mem:{int(ts // 300)}",
                    detail=(
                        f"host memory headroom low: {headroom:.1f}G (avail {m.mem_avail_gib:.1f}G) "
                        f"/ {m.mem_total_gib:.1f}G "
                        f"(threshold {self.mem_alert_gib:.1f}G, pressure={m.pressure_level})"
                    ),
                )
                fired.append(a)
        else:
            self._low_mem_streak = 0

        # 5. Watched GitHub pull requests and workflow runs. Failures to reach GitHub raise
        # one alert per topic whose watches failed (listing only that topic's watches),
        # resolved by that topic's next working poll or once it has no watches left; the
        # watching members are not woken.
        if self.github is not None:
            unattributed_error: str | None = None
            try:
                poll_res = self.github.poll()
            except (StoreBusy, StoreUnavailable):
                raise
            except Exception as e:  # never let GitHub stop the SLA checks
                poll_res = PollResult()
                unattributed_error = f"{type(e).__name__}: {e}"

            errors_by_topic: dict[str, list[str]] = {
                t: list(errs) for t, errs in poll_res.errors_by_topic.items() if t and errs
            }
            error_kinds_by_topic: dict[str, set[str]] = {
                t: set(ks) for t, ks in poll_res.error_kinds_by_topic.items() if t
            }
            watch_topics_cache: set[str] | None = None

            def watch_topics() -> set[str]:
                nonlocal watch_topics_cache
                if watch_topics_cache is None:
                    watch_topics_cache = self._github_watch_topics()
                return watch_topics_cache

            if unattributed_error is not None:
                try:
                    fallback_topics = watch_topics()
                except (StoreBusy, StoreUnavailable):
                    raise
                except Exception:
                    fallback_topics = set()
                if fallback_topics:
                    for topic in sorted(fallback_topics):
                        errors_by_topic.setdefault(topic, []).append(unattributed_error)
                        error_kinds_by_topic.setdefault(topic, set()).update(("pr", "run"))
                    unattributed_error = None

            for topic in sorted(errors_by_topic):
                topic_errors = errors_by_topic[topic]
                label = self._github_watch_label(error_kinds_by_topic.get(topic))
                fired.append(
                    self._emit_alert(
                        kind="github_unavailable",
                        dedup_key=f"github_unavailable:{topic}",
                        detail=f"{label} cannot reach GitHub: {topic_errors[0]}"
                        + (f" (+{len(topic_errors) - 1} more)" if len(topic_errors) > 1 else ""),
                        teams=[topic],
                    )
                )
            if unattributed_error is not None:
                fired.append(
                    self._emit_alert(
                        kind="github_unavailable",
                        dedup_key="github_unavailable",
                        detail=f"pull request watches cannot reach GitHub: {unattributed_error}",
                    )
                )

            open_gh_alerts = [
                a for a in self.store.list_alerts(open_only=True, limit=200)
                if a.get("kind") in ("github_unavailable", "github_quota_low")
            ]
            for open_a in open_gh_alerts:
                if open_a.get("kind") != "github_unavailable":
                    continue
                open_topic = open_a.get("topic")
                if not open_topic:
                    if unattributed_error is None:
                        self.store.resolve_alert(alert_id=open_a["id"])
                elif open_topic in errors_by_topic:
                    continue
                elif open_topic in poll_res.polled_topics or open_topic not in watch_topics():
                    self.store.resolve_alert(alert_id=open_a["id"])

            # The token's REST quota below the floor: one alert per topic with active watches,
            # resolved once the quota is back or the topic has no watches left (the watcher
            # polls less often, or not at all, until the reset).
            low = self.github.quota()
            if low is not None:
                remaining, reset = low
                interval = self.github.interval_now()
                pace = (f"pull request watches poll every {interval:.0f}s until then" if interval is not None
                        else "pull request watches are paused until then")
                detail = (f"GitHub REST quota low: {remaining} calls left, resets "
                          f"{fmt_ts(reset, self.config.timezone, include_date=False)}; {pace}")
                quota_keys: set[str] = set()
                for topic in sorted(watch_topics()):
                    key = f"github_quota_low:{topic}"
                    quota_keys.add(key)
                    fired.append(self._emit_alert(
                        kind="github_quota_low",
                        dedup_key=key,
                        detail=detail,
                        teams=[topic],
                    ))
                for open_a in open_gh_alerts:
                    if open_a.get("kind") == "github_quota_low" and open_a.get("dedup_key") not in quota_keys:
                        self.store.resolve_alert(alert_id=open_a["id"])
            else:
                for open_a in open_gh_alerts:
                    if open_a.get("kind") == "github_quota_low":
                        self.store.resolve_alert(alert_id=open_a["id"])

        # 6. Remind the managers of alerts nobody has resolved or dismissed.
        self._escalate(ts)
        return fired

    def _account_limits(self, fired: list[dict[str, Any]], ts: float) -> set[str]:
        """Alert the managers of the teams whose managed members use a CLI account with a window at
        `LIMIT_ALERT_PERCENT` or more; the account's last reading counts until the window's reset, also
        while its host is offline. For a provider account the alert also names the members on it and that
        provider's accounts that have room. Returns the keys of the windows there now."""
        limits = account_limits(self.store, ts, max_age_s=LIMITS_KEPT_S)
        teams: dict[tuple[str, str], list[str]] = {}
        members: dict[tuple[str, str], list[str]] = {}
        held = holders(self.store) if limits else {}
        for team in self.store.list_managed_teams() if limits else []:
            for m in self.store.list_managed_members(topic=team["topic"]):
                account = account_of(str(team["host"]), m, held)
                if account not in limits:
                    continue
                members.setdefault(account, []).append(str(m["name"]))
                if team["topic"] not in teams.setdefault(account, []):
                    teams[account].append(str(team["topic"]))
        keys: set[str] = set()
        for (host, cli), topics in sorted(teams.items()):
            for w in limits[host, cli]:
                if w["used_percent"] < LIMIT_ALERT_PERCENT:
                    continue
                key = f"{LIMIT_ALERT_KIND}:{host}:{cli}:{w['window']}:{w.get('scope') or ''}"
                keys.add(key)
                name = account_name((host, cli))
                scope = f" ({w['scope']})" if w.get("scope") else ""
                resets = reset_text(w.get("resets_at"), self.config.timezone)
                detail = f"{name}: {w['window']}{scope} {w['used_percent']:.0f}%" + (f", resets {resets}" if resets else "")
                if is_named((host, cli)):
                    on, room = members[host, cli], self._accounts_with_room(cli, ts)
                    detail += f"; used by {', '.join(on[:8])}" + (f" and {len(on) - 8} more" if len(on) > 8 else "") + \
                        (f"; room on {', '.join(room[:5])}" if room else f"; no other {cli.split('/')[0]} account known to have room")
                fired.append(self._emit_alert(kind=LIMIT_ALERT_KIND, dedup_key=key, teams=topics, detail=detail))
        return keys

    def _accounts_with_room(self, account: str, ts: float) -> list[str]:
        """The other accounts of `account`'s provider whose recent reading is below `LIMIT_ALERT_PERCENT` in
        every window, the one with most room first, with its most used window."""
        found = []
        for key, windows in account_limits(self.store, ts).items():
            if is_named(key) and key[1] != account and key[1].split("/")[0] == account.split("/")[0] and windows:
                top = max(windows, key=lambda w: float(w["used_percent"]))
                if top["used_percent"] < LIMIT_ALERT_PERCENT:
                    found.append((float(top["used_percent"]), f"{account_name(key)} ({top['window']} {top['used_percent']:.0f}%)"))
        return [text for _, text in sorted(found)]

    def _session_memory(self, fired: list[dict[str, Any]], ts: float) -> tuple[set[str], set[str]]:
        """Alert a managed member whose session has held more than `ALERT_SHARE` of its memory limit for
        `SESSION_MEMORY_S`, then (on escalation) its managers, naming the largest process; the member
        whose process the host ended at the limit (`managed.sessions.Relief`); and the member and its
        managers when the CLI itself holds the session at the limit, since it then hangs. The same for the
        shared Codex server of a host, for the member whose process it is. Returns the
        keys of what holds now, sessions above the share however long, so that a monitor's restart
        resolves no open alert, and the hosts that report: the alerts of the others stay."""
        rows, hosts = published_sessions(self.store)
        servers = published_codex_servers(self.store)
        members: dict[tuple[str, str], dict[str, Any]] = {}
        for t in self.store.list_managed_teams() if rows or servers else []:
            for m in self.store.list_managed_members(topic=t["topic"]):
                members[str(t["topic"]), str(m["name"]).lower()] = {**m, "on": m.get("host") or t["host"]}
        over: dict[str, float] = {}
        told: set[str] = set()

        def process(p: dict[str, Any]) -> str:
            return f"{sanitize_line(str(p['command']))} in {sanitize_line(str(p.get('cwd') or '?'))}, {p['gib']:.1f} GiB"

        def check(key: str, what: str, hangs: str, restart: str, r: dict[str, Any],
                  to: Callable[[dict[str, Any] | None], dict[str, Any]]) -> None:
            """`what` is limited, and `hangs` with it; `to`: whom an alert about a process of it concerns."""
            for e in r.get("ended") or []:
                ended_key = f"{key}:ended:{int(e['at'])}"
                told.add(ended_key)
                head = (f"{what} hung at its {e['limit_gib']:g} GiB memory limit, {hangs} included: "
                        "the largest process of its tool commands was ended")
                fired.append(self._emit_alert(
                    kind=SESSION_MEMORY_KIND, dedup_key=ended_key, mail_subject=head, **to(e),
                    detail=f"{head} ({process(e)}; {e['signal']}). Do not start it again in the session: "
                           "builds and tests go through the queue (`queue run`)."))
            if r.get("stuck"):
                told.add(f"{key}:stuck")
                head = f"{what} hangs at its memory limit, {hangs} included, and its largest process is not a tool command's"
                fired.append(self._emit_alert(
                    kind=SESSION_MEMORY_KIND, dedup_key=f"{key}:stuck", mail_subject=head, **{**to(None), "managers": True},
                    detail=f"{head} ({process(r['stuck'])}), which is never ended. {restart}"))
            limit = r.get("high_gib")
            if not limit or r["mem_gib"] <= ALERT_SHARE * limit:
                return
            over[key] = self._session_over.get(key, ts)
            if ts - over[key] < SESSION_MEMORY_S:
                return
            head = (f"{what} holds {r['mem_gib']:.1f} GiB of its {limit:g} GiB memory limit; "
                    "at the limit it hangs, and the largest process of its tool commands is ended")
            big = f" Largest process: {process(r['largest'])}." if r.get("largest") else ""
            fired.append(self._emit_alert(
                kind=SESSION_MEMORY_KIND, dedup_key=key, mail_subject=head, **to(r.get("largest")),
                detail=f"{head}.{big} Builds and tests go through the queue (`queue run`): end the ones that run in the session."))

        for (topic, member), r in rows.items():
            if (topic, member) not in members:
                continue  # another store's, or removed since
            route = {"teams": [topic], "agent": member, "owner": r["member"]}
            check(f"{SESSION_MEMORY_KIND}:{r['host']}:{topic}:{member}", f"{r['member']}'s session on {r['host']}", "CLI",
                  f"`dasteam managed restart {r['member']} --team {topic}` resumes it.", r, lambda _p, route=route: route)
        for r in servers:
            users = sorted({topic for (topic, _), m in members.items() if m["cli"] == "codex" and m["on"] == r["host"]})

            def whose(p: dict[str, Any] | None, users: list[str] = users) -> dict[str, Any]:
                """The member a process runs for, by its environment; else the managers of the teams that use the server."""
                topic, _, name = str((p or {}).get("of") or "").rpartition("/")
                m = members.get((topic, name.lower()))
                return ({"teams": [topic], "agent": name.lower(), "owner": m["name"]} if m
                        else {"teams": users, "managers": True})

            check(f"{SESSION_MEMORY_KIND}:{r['host']}:codex-server", f"The shared Codex server on {r['host']}",
                  "every Codex member there", "It has to be restarted by hand, which ends the running turn of every Codex "
                  "member there.", r, whose)
        self._session_over = over
        return set(over) | told, set(hosts)

    def _managed_exits(self, fired: list[dict[str, Any]]) -> tuple[set[str], set[str]]:
        """Managed teams: alert a team's managers when a member's CLI has exited (its pane shows
        the exit status) while the member has not retired. The host's published state tells; a
        team whose host is offline is unknown, and its open alerts stay. Returns the keys of the
        exits now and the unknown teams."""
        keys: set[str] = set()
        unknown: set[str] = set()
        for team in self.store.list_managed_teams():
            state = published_state(self.store, team)
            if state is None:
                unknown.add(team["topic"])
                continue
            sessions = {str(k).lower(): v for k, v in (state.get("sessions") or {}).items()}
            for m in self.store.list_managed_members(topic=team["topic"]):
                pane = sessions.get(m["name"].lower())
                if not pane or pane.get("running"):
                    continue
                live = self.store.get_session(agent=m["name"])
                if live is None or team["topic"] not in (live.get("topics") or []):
                    continue  # retired (or never joined): an ended CLI is expected
                key = f"managed_session_exited:{team['topic']}:{m['name'].lower()}"
                keys.add(key)
                fired.append(self._emit_alert(
                    kind="managed_session_exited", dedup_key=key, teams=[team["topic"]], agent=m["name"].lower(),
                    detail=(f"{m['name']}'s CLI ({m['cli']}) in managed team {team['topic']} on {team['host']} exited "
                            f"(status {pane.get('exit_status')}) while {m['name']} has not retired: Start on its card, "
                            f"or `dasteam managed start {m['name']} --team {team['topic']}` on {team['host']}, resumes it"),
                ))
        return keys, unknown

    def _managed_panes(
        self, fired: list[dict[str, Any]], everyone: list[dict[str, Any]]
    ) -> tuple[set[str], set[str]]:
        """Managed teams: act on pane states published by each host's bridge (`screens` in
        `managed:<host>:<topic>:state`, docs/managed.md, "Pane watching").

        Each state must hold for at least `PANE_MIN_LOOKS` (2) consecutive looks so a prompt
        answered within two minutes raises nothing. `permission`, `limit` and `login` alert the
        team's managers and raise an optionless owner question on the dashboard (withdrawn once
        cleared; answered only in the terminal). `unresponsive` alerts the team's managers only.
        Untrusted terminal text is quoted and labelled in bodies only, never in subjects.
        """
        keys: set[str] = set()
        unknown: set[str] = set()
        active_in_topic: set[tuple[str, str]] = set()
        ended_in_topic: set[tuple[str, str]] = set()
        for r in everyone:
            if r.get("parent"):
                continue
            target = ended_in_topic if r["state"] in ("done", "retired") else active_in_topic
            for topic in r.get("topics") or []:
                target.add((str(topic), str(r["agent_key"])))
        retired_in_topic = ended_in_topic - active_in_topic

        open_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for q in self.store.owner_questions(state="open", asker="dasteam.monitor"):
            if q.get("asker_key") == "dasteam.monitor" and not q.get("options"):
                if str(q.get("subject") or "").startswith(storewatch.OWNER_QUESTION_PREFIX):
                    continue
                open_by_key.setdefault((str(q["topic"]), str(q["subject"])), []).append(q)
        active_q_keys: set[tuple[str, str]] = set()
        pending_q: list[tuple[tuple[str, str], float, str]] = []

        for team in self.store.list_managed_teams():
            topic = str(team["topic"])
            host = str(team["host"])
            state = published_state(self.store, team)
            if state is None or not isinstance(state.get("screens"), dict):
                unknown.add(topic)
                continue
            sessions = {str(k).lower(): v for k, v in (state.get("sessions") or {}).items()}
            screens = {str(k).lower(): v for k, v in state["screens"].items() if isinstance(v, dict)}
            for m in self.store.list_managed_members(topic=topic):
                mname = str(m["name"])
                mkey = mname.lower()
                if (topic, mkey) in retired_in_topic:
                    continue
                pane = sessions.get(mkey)
                if not pane or not pane.get("running"):
                    continue
                entry = screens.get(mkey)
                if not entry:
                    continue
                pstate = str(entry.get("state") or "")
                if pstate not in ("permission", "limit", "login", "unresponsive"):
                    continue
                looks = int(entry.get("looks") or 0)
                if looks < PANE_MIN_LOOKS:
                    continue
                since = float(entry.get("since") or 0.0)
                since_hm = fmt_ts(since, self.config.timezone, include_date=False)
                cli = str(m["cli"])
                line = sanitize_line(str(entry.get("line") or ""))
                reset_at = sanitize_line(str(entry.get("reset_at") or ""), max_len=RESET_MAX)
                quoted = f'Terminal text (untrusted): "{line}"' if line else ""
                reset_note = f" (resets {reset_at})" if reset_at else ""

                q_text: str | None = None
                if pstate == "permission":
                    safe_subj = f"{mname} ({cli}, host {host}) waiting at a permission prompt since {since_hm}"
                    detail = (
                        f"{mname} ({cli}, host {host}) has waited at a permission prompt since {since_hm}. "
                        f"The owner answers it in its terminal (`dasteam managed attach {mname} --team {topic}`)."
                        + (f" {quoted}" if quoted else "")
                    )
                    q_text = (
                        f"{mname} ({cli}, host {host}) has waited at a permission prompt since {since_hm}. "
                        f"Answer it in its terminal: `dasteam managed attach {mname} --team {topic}`"
                        + (f"\n\n{quoted}" if quoted else "")
                    )
                elif pstate == "limit":
                    safe_subj = f"{mname} ({cli}, host {host}) at a usage limit since {since_hm}"
                    detail = (
                        f"{mname} ({cli}, host {host}) hit a usage limit since {since_hm}{reset_note}. "
                        f"Inspect it in its terminal (`dasteam managed attach {mname} --team {topic}`)."
                        + (f" {quoted}" if quoted else "")
                    )
                    q_text = (
                        f"{mname} ({cli}, host {host}) hit a usage limit since {since_hm}{reset_note}. "
                        f"Inspect or continue it in its terminal: `dasteam managed attach {mname} --team {topic}`"
                        + (f"\n\n{quoted}" if quoted else "")
                    )
                elif pstate == "login":
                    safe_subj = f"{mname} ({cli}, host {host}) signed out since {since_hm}"
                    detail = (
                        f"{mname} ({cli}, host {host}) is signed out since {since_hm}. "
                        f"The owner signs in in its terminal (`dasteam managed attach {mname} --team {topic}`)."
                        + (f" {quoted}" if quoted else "")
                    )
                    q_text = (
                        f"{mname} ({cli}, host {host}) is signed out since {since_hm}. "
                        f"Sign in in its terminal: `dasteam managed attach {mname} --team {topic}`"
                        + (f"\n\n{quoted}" if quoted else "")
                    )
                else:
                    safe_subj = f"{mname} ({cli}, host {host}) unresponsive at an unrecognised screen since {since_hm}"
                    detail = (
                        f"{mname} ({cli}, host {host}) has been unresponsive at an unrecognised screen since "
                        f"{since_hm} (screen unchanged across {looks} consecutive looks with no live listener). "
                        f"Inspect it in its terminal (`dasteam managed attach {mname} --team {topic}`)."
                    )

                dedup = f"managed_pane:{pstate}:{topic}:{mkey}:{int(since)}"
                keys.add(dedup)
                fired.append(self._emit_alert(
                    kind=f"managed_pane_{pstate}",
                    dedup_key=dedup,
                    teams=[topic],
                    agent=mkey,
                    detail=detail,
                    mail_subject=safe_subj,
                ))
                if pstate in PANE_QUESTION_STATES and q_text is not None:
                    qkey = (topic, safe_subj)
                    active_q_keys.add(qkey)
                    if qkey not in open_by_key:
                        pending_q.append((qkey, since, q_text))

        if pending_q:
            # Never re-file a prompt episode the owner already dismissed from the dashboard.
            # Filter by monitor asker, topics, subjects, recent `created_at`, and `latest=True`
            # so historical closed questions (>200 rows) cannot hide a recent dismissal, while
            # monitor withdrawals (`closed_by == "dasteam.monitor"`) or older days at the same
            # HH:MM never suppress a new prompt.
            dismissed: dict[tuple[str, str], float] = {}
            for q in self.store.owner_questions(
                state="withdrawn",
                topics=sorted({qkey[0] for qkey, _, _ in pending_q}),
                asker="dasteam.monitor",
                subjects=sorted({qkey[1] for qkey, _, _ in pending_q}),
                since=min(since for _, since, _ in pending_q) - 60.0,
                latest=True,
                limit=max(200, len(pending_q) * 4),
            ):
                if q.get("options"):
                    continue
                closed_by = str(q.get("closed_by") or "").strip().lower()
                if not closed_by or closed_by == "dasteam.monitor":
                    continue
                k = (str(q["topic"]), str(q["subject"]))
                created = float(q.get("created_at") or 0.0)
                if k not in dismissed or created > dismissed[k]:
                    dismissed[k] = created
            for qkey, since, q_text in pending_q:
                if qkey in open_by_key:
                    continue
                if qkey in dismissed and dismissed[qkey] >= since - 60.0:
                    continue
                try:
                    created_q = self.store.ask_owner(
                        topic=qkey[0],
                        sender="dasteam.monitor",
                        text=q_text,
                        options=[],
                        subject=qkey[1],
                    )
                    open_by_key.setdefault(qkey, []).append(created_q)
                except UsageError:
                    pass  # no [web] as owner configured: manager alert still fired

        for qkey, qs in list(open_by_key.items()):
            if qkey[0] in unknown or qkey in active_q_keys:
                continue
            for q in qs:
                try:
                    self.store.withdraw_owner_question(
                        question_id=int(q["id"]),
                        by="dasteam.monitor",
                        reason="pane prompt cleared",
                    )
                except Exception as e:
                    print(f"dasteam monitor: could not withdraw question #{q['id']}: {e}", file=sys.stderr, flush=True)

        return keys, unknown

    def _fans(self, fired: list[dict[str, Any]], ts: float) -> tuple[set[str], set[str]]:
        """The machine-wide alerts about fans, from what each machine's worker reports: the keys of
        those that hold, and the machines of which nothing is known now, whose open alerts stay. A
        machine without a report any more has none that hold."""
        keys: set[str] = set()
        unknown: set[str] = set()
        try:
            states = self.store.fan_states()
        except UnknownMethod:  # a store server older than this monitor, until its restart
            states = []
        for state in states:
            name, fans = state["machine"], state["fans"]
            if ts - state["t"] >= FAN_STALE_S or (fans and fans["running"] is None):
                unknown.add(name)
            elif fans and not fans["running"]:
                key = f"{FAN_DOWN_KIND}:{name}"
                keys.add(key)
                if ts - fans["since"] >= FAN_DOWN_GRACE_S:
                    fired.append(self._emit_alert(
                        kind=FAN_DOWN_KIND, dedup_key=key,
                        detail=(f"{name}: the fan service does not run, but its config is there; read "
                                f"`journalctl -u dasteam-fand` there, then start it with `{FAN_SERVICE_START}`"),
                    ))
            elif fans:
                for a in fans["alerts"]:
                    if a["kind"] not in FAN_RULES:
                        continue
                    where = f"fan {a['channel']} " if a["channel"] else ""
                    key = f"{FAN_SAFETY_KIND}:{name}:{a['kind']}" + (f":{a['channel']}" if a["channel"] else "")
                    keys.add(key)
                    fired.append(self._emit_alert(
                        kind=FAN_SAFETY_KIND, dedup_key=key,
                        detail=(f"{name}: {where}{FAN_RULES[a['kind']]}: {a['detail']} "
                                f"(`dasteam fans --host {name} status`; docs/fans.md, Safety rules)"),
                    ))
        return keys, unknown

    def _store_target(self) -> str:
        return str(getattr(self.store, "url", None) or self.config.url or self.config.db_path)

    def _probe_daemon_health(self, url: str) -> dict[str, Any]:
        return RemoteStore(self.config, url).health(timeout=5.0)

    def _check_daemon_health(self, fired: list[dict[str, Any]], active_teams: list[str]) -> set[str]:
        """On the store's host (`LocalStore`), probe `[daemon] listen` `/health` so a crashed or
        hung store server alerts the owner after `store_grace_s` and auto-resolves on recovery."""
        keys: set[str] = set()
        if not isinstance(self.store, LocalStore) or self.store_grace_s <= 0:
            return keys
        url = storewatch.daemon_health_url(self.config)
        if url is None:
            return keys
        open_store_qs = [
            q for q in self.store.owner_questions(state="open", asker="dasteam.monitor")
            if q.get("asker_key") == "dasteam.monitor"
            and not q.get("options")
            and str(q.get("subject") or "").startswith(storewatch.OWNER_QUESTION_PREFIX)
        ]
        try:
            self._probe_daemon_health(url)
        except (*storewatch.TRANSIENT_STORE_ERRORS, OSError, RuntimeError) as e:
            ev = self._daemon_outage.on_failure(e, target=url)
            if ev is not None:
                dedup = f"{storewatch.KIND}:{url}"
                keys.add(dedup)
                fired.append(
                    self._emit_alert(
                        kind=storewatch.KIND,
                        dedup_key=dedup,
                        detail=ev["detail"],
                        teams=active_teams,
                    )
                )
                subj = f"{storewatch.OWNER_QUESTION_PREFIX}{url})"
                q_topic = active_teams[0] if active_teams else self.topic
                if ev["newly_alerted"] and q_topic and not any(str(q.get("subject") or "") == subj for q in open_store_qs):
                    try:
                        self.store.ask_owner(
                            topic=q_topic,
                            sender="dasteam.monitor",
                            text=(
                                f"{ev['detail']}\n\n"
                                f"Check the store daemon on {host_name()} (`dasteam status daemon` / "
                                f"`dasteam restart daemon`, or `scripts/restart-store-container` if containerized)."
                            ),
                            options=[],
                            subject=subj,
                        )
                    except UsageError:
                        pass  # no [web] as owner configured: alert + OS notification still fired
            return keys

        self._daemon_outage.on_success(target=url)
        for q in open_store_qs:
            try:
                self.store.withdraw_owner_question(
                    question_id=int(q["id"]),
                    by="dasteam.monitor",
                    reason="store server reachable again",
                )
            except Exception as e:
                print(
                    f"dasteam monitor: could not withdraw store_unreachable question #{q['id']}: {e}",
                    file=sys.stderr,
                    flush=True,
                )
        return keys

    def _prune_caches(self) -> list[dict[str, Any]]:
        """Start a pruning run of the Lake caches when one is due, and act on the results of one
        that finished: one alert per cache the run could not bring under its cap, resolved by a
        run that does."""
        if self.cache_pruner is None:
            return []
        fired: list[dict[str, Any]] = []
        for r in self.cache_pruner.poll():
            key = f"{cache_prune.ALERT_KIND}:{r.cache}"
            if r.over:
                fired.append(self._emit_alert(kind=cache_prune.ALERT_KIND, dedup_key=key,
                                              detail=cache_prune.alert_detail(r, "")))
            elif r.error is None:
                for a in self.store.list_alerts(open_only=True, limit=200):
                    if a.get("dedup_key") == key:
                        self.store.resolve_alert(alert_id=a["id"])
        return fired

    def _check_starts(self, ts: float) -> list[dict[str, Any]]:
        """Judge the shard starts logged since the last pass (`start_check`): at most one alert a day
        and queue about those that lacked a build, to the managers of `[monitor] start_check_topic`,
        else of the monitor's own topic, else machine-wide. An event: it stays open until resolved.
        Only where the event log is, on the store's host. An error stops no other check, and the
        next pass reads on from the same place."""
        if not isinstance(self.store, LocalStore):
            return []
        fired: list[dict[str, Any]] = []
        for queue in sorted({*self._start_checks, *self.config.queues, *self.store.active_queue_names()}):
            if queue not in self._start_checks:
                self._start_checks[queue] = start_check.StartCheck(self.store, self.config.logs_dir, queue)
            check = self._start_checks[queue]
            try:
                check.poll()
                alert = check.due(ts, self.config.timezone)
                if alert is not None:
                    topic = str(self.start_check_topic or "").lower()
                    known = topic in {t["name"] for t in self.store.list_topics()}
                    fired.append(self._emit_alert(kind=start_check.KIND, teams=[topic] if known else [], **alert))
                    check.reported(ts)
                self._start_check_errors.pop(queue, None)
            except Exception as e:
                error = f"{type(e).__name__}: {e}"
                if self._start_check_errors.get(queue) != error:
                    self._start_check_errors[queue] = error
                    print(f"dasteam monitor: info: the starts of queue {queue} cannot be checked now: {error}",
                          file=sys.stderr, flush=True)
        return fired

    def _record_check_duration(self, duration_s: float, fired: int) -> None:
        self._check_durations.append(duration_s)
        self._check_count += 1
        if duration_s > SLOW_CHECK_S:
            print(f"dasteam monitor: check took {duration_s:.2f} s (fired {fired})",
                  file=sys.stderr, flush=True)
        if self._check_count % CHECK_SUMMARY_EVERY == 0:
            samples = sorted(self._check_durations)
            p50 = samples[math.ceil(0.50 * len(samples)) - 1]
            p90 = samples[math.ceil(0.90 * len(samples)) - 1]
            print(f"dasteam monitor: {len(samples)} checks: p50 {p50:.2f} s, "
                  f"p90 {p90:.2f} s, max {samples[-1]:.2f} s", file=sys.stderr, flush=True)

    def run(self, *, interval_s: float = 30.0, once: bool = False, stop: threading.Event | None = None) -> int:
        """Check every `interval_s` until SIGTERM or SIGINT (from the main thread), or until `stop` is set."""
        if self.github is not None:
            self.github.check_interval_s = max(5.0, interval_s)
            self.github.warn_if_unusable()
        stop = stop if stop is not None else threading.Event()
        with handle_stop_signals(stop.set):
            while not stop.is_set():
                try:
                    started = time.monotonic()
                    fired = self.check_once()
                    self._record_check_duration(time.monotonic() - started, len(fired))
                    self._store_outage.on_success(target=self._store_target())
                except StoreBusy as e:
                    if once:
                        raise
                    print(f"dasteam monitor: store busy, retrying next check: {e}", file=sys.stderr, flush=True)
                except storewatch.TRANSIENT_STORE_ERRORS as e:
                    if once:
                        raise
                    self._store_outage.on_failure(e, target=self._store_target())
                if once:
                    if self.cache_pruner is not None:  # report the run this check started
                        self.cache_pruner.join()
                        self._prune_caches()
                    return 0
                # Finish the current check on a signal, or wake at once when one arrives during the wait.
                stop.wait(max(5.0, interval_s))
        return 0


def configured_monitor(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    *,
    manager: str | None = None,
    topic: str | None = None,
    github: bool = True,
    github_interval: float | None = None,
    github_quota_floor: int = QUOTA_FLOOR,
    **settings: Any,
) -> TeamMonitor:
    """The monitor `config.toml` describes (`[monitor]`), with `manager` and `topic` overriding its
    fallback manager and `settings` the other `TeamMonitor` arguments: `dasteam monitor` with its
    flags, `dasteam serve` with none."""
    manager = manager or config.monitor.get("manager")
    topic = topic or config.monitor.get("topic")
    if bool(manager) != bool(topic):
        raise UsageError("the monitor's fallback manager takes both a manager and its topic ([monitor] manager, topic)")
    watcher = GitHubWatcher(
        store, interval_s=configured_interval(config.monitor, github_interval), quota_floor=github_quota_floor,
        call_log=os.environ.get(github_usage.LOG_DIR_ENV) or config.monitor.get("github_call_log")) if github else None
    return TeamMonitor(store, config, manager=manager, topic=topic, github=watcher, **settings)
