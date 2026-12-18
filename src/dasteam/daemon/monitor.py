"""Non-LLM SLA & host-health monitor (replaces 10-min manager LLM polls, watchdogs & mem-watchdog)."""

from __future__ import annotations

import math
import re
import sys
import time
from typing import Any

from .. import scratch
from ..adapters.subagent_hook import keyed_by_subagent_id
from ..adapters.transcript import session_outage
from ..config import DasteamConfig
from ..levels import format_free, normalize_free
from ..managed.team import state_name as managed_state_name
from ..platform.metrics import DiskSpace, GIB, HostSampler
from ..queue import cache_prune
from ..store.client import RemoteStore
from ..store.db import LIVE_STATES, LocalStore
from ..util import CAPACITY_EXEMPT_ROLES, StoreBusy, UsageError, fmt_age, fmt_ts, now_ts, owner_name
from .github import GitHubWatcher


# How long after a usage limit's reset a member still stopped is reported again: the time it
# takes someone who saw the first alert to continue it.
DOWN_RESET_GRACE_S = 600.0

# A status saying its member waits (see the team skill): not idle while it waits on something the
# monitor can see (`_waits_on`).
WAITING_STATUS_RE = re.compile(r"\s*(?:waiting|blocked on|standing by)\b", re.IGNORECASE)

# Task states that alert (`task_stuck`) when a task stays in them without change for task_stuck_s,
# with what its owner should do.
STUCK_TASK_STATES = ("in_progress", "blocked", "acked")

# Alerts reporting an event rather than a condition: nothing clears them, so they are resolved
# once this old (minutes). `[monitor.alert_ttl_minutes]` in config.toml overrides or adds kinds.
EVENT_ALERT_TTL_MIN: dict[str, float] = {
    "swap_thrash": 5.0,
    "host_low_mem": 5.0,
    "local_server_stopped": 5.0,
    "codex_wake_failed": 5.0,
    "mem_kill": 30.0,
    "queue_memory": 30.0,
    "service_restarted": 30.0,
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
        github: GitHubWatcher | None = None,
        stall_s: float = 300.0,
        subagent_idle_s: float = 3600.0,
        member_idle_s: float = 1800.0,
        unresponsive_deliveries: int = 3,
        task_stuck_s: float = 4 * 3600.0,
        scratch_grace_s: float = 1800.0,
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
        self.sampler = HostSampler()
        self._low_mem_streak = 0
        self.github = github
        self.stall_s = float(stall_s)  # 0: no stalled-shard alerts
        self.subagent_idle_s = float(subagent_idle_s)  # 0: never remove leftover sub-agents
        self.member_idle_s = float(member_idle_s)  # 0: no member_idle alerts
        self.unresponsive_deliveries = int(unresponsive_deliveries)  # 0: no member_unresponsive alerts
        self.task_stuck_s = float(task_stuck_s)  # 0: no task_stuck alerts
        self.scratch_grace_s = float(scratch_grace_s)
        self._orphan_since: dict[str, float] = {}  # scratch tree -> when it was first seen orphaned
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

    def _down_detail(self, m: dict[str, Any], out: dict[str, Any], reset_passed: bool) -> str:
        """What a `member_down` alert says: the failure, what the member holds, what to do."""
        agent, key = m["agent"], m["agent_key"]
        until = out.get("until")
        head = f"{agent} is down: {out['cause']}"
        if until:
            head += f" (resets {fmt_ts(float(until), self.config.timezone)})"
        tasks = self.store.list_tasks(owner=key, states=["open"])
        jobs = [j for j in self.store.list_jobs(active_only=True, limit=500)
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
    ) -> dict[str, Any]:
        """Record an alert about `teams` (filed under the first; none: machine-wide). The first
        time it fires, wake its `owner` (with `managers`, also each team's managers; without an
        owner, each team's managers), as resolved now (see `route_recipients`); a machine-wide
        alert, the managers of every active team. When none of them is there, the monitor's own
        manager; when nobody is, say so on stderr."""
        teams = list(dict.fromkeys(t for t in (teams or []) if t))
        alert = self.store.create_alert(kind=kind, dedup_key=dedup_key, detail=detail,
                                        topic=teams[0] if teams else None, agent=agent, owner=owner,
                                        items=items)
        if alert.get("deduplicated"):
            return alert
        self._notify(kind, detail, teams, owner=owner, managers=managers, agent=agent)
        return alert

    def _manager_name(self, key: str) -> str | None:
        """The name of member `key` if it is a manager, else None."""
        return next((str(r["agent"]) for r in self.store.who(topic=None, include_all=False)
                     if r["agent_key"] == key and r.get("role") == "manager"), None)

    def _notify_about_manager(self, label: str, detail: str, teams: list[str], manager: str) -> None:
        """Mail about manager `manager` (its name) who has no listener, so cannot act on it: in
        each of its teams to the owner (`[web] as`), with kind `block`, which reaches a low-traffic
        member, and to the team's other managers as any alert; not to an architect as such, for whom it
        is routine. A team with nobody else to tell mails the manager, who reads it when it
        listens again."""
        try:
            owner = owner_name(self.config.web["as"]) if self.config.web.get("as") else None
        except UsageError:
            owner = None  # `ui_settings` reports the bad value when the dashboard starts
        for team in teams:
            def others(names: list[str]) -> list[str]:
                return [n for n in names if n.lower() != manager.lower()]

            above = others([owner] if owner else [])
            peers = others(self.store.route_recipients(topic=team, agents=[], managers=True)["to"])
            sent = self._send_alert(team, above, label, detail, mail_kind="block")
            sent |= self._send_alert(team, peers, label, detail)
            if not sent:
                print(f"dasteam monitor: manager {manager} of {team} has no listener, the team has no other manager "
                      f"and [web] as names no owner: {detail[:160]}", file=sys.stderr, flush=True)
                self._send_alert(team, [manager], label, detail)

    def _notify(self, kind: str, detail: str, teams: list[str], *, owner: str | None = None,
                managers: bool = False, agent: str | None = None, subject_kind: str | None = None) -> None:
        """Mail an alert to its `owner` in each team (or the owner's stand-in, see
        `route_recipients`), with `managers` also to each team's managers, and without an owner
        to each team's managers; without teams, the managers of every active team; when none of
        them is there, the monitor's own manager. `agent`: who the alert is about; a manager
        without a listener is reported to the owner and the other managers
        (`_notify_about_manager`)."""
        live = False
        label = subject_kind or kind
        manager = self._manager_name(agent) if kind == "listener_dead" and agent and teams else None
        if manager:
            self._notify_about_manager(label, detail, teams, manager)
            return
        owner = owner if teams else None  # a machine-wide alert has no team to find its owner in
        for team in teams or self._active_teams():
            route = self.store.route_recipients(topic=team, agents=[owner] if owner else [],
                                                managers=managers or not owner)
            if self._send_alert(team, route["to"], label, detail):
                live |= route["live"]
        if not live and self.manager and self.topic:
            route = self.store.route_recipients(topic=self.topic, agents=[self.manager])
            if self._send_alert(self.topic, route["to"], label, detail):
                live = route["live"]
        if not live:
            print(f"dasteam monitor: alert {kind} reached nobody who is there: {detail[:160]}", file=sys.stderr, flush=True)

    def _escalate(self, ts: float) -> None:
        """Mail the team's managers about each alert that is still open and not dismissed after
        `escalate_s` (whether it went to its owner or to them first), then after twice as long each
        time. Events that expire are left out."""
        if self.escalate_s <= 0:
            return
        for a in self.store.list_alerts(open_only=True, include_dismissed=False, limit=200):
            if a["kind"] in self.alert_ttl_s:
                continue
            n = int(a.get("escalations") or 0)
            since = float(a.get("escalated_at") or a["created_at"])
            if ts - since < self.escalate_s * 2 ** n:
                continue
            if not self.store.claim_alert_escalation(alert_id=a["id"], escalations=n):
                continue
            detail = (
                f"still unresolved after {fmt_age(ts - float(a['created_at']))} (reminder {n + 1}): {a['detail']} "
                f"-- dismiss it on the dashboard or with `dasteam alerts --resolve {a['id']}` once handled"
            )
            self._notify(a["kind"], detail, [a["topic"]] if a.get("topic") else [],
                         agent=a.get("agent"), subject_kind=f"{a['kind']} escalated")

    def _active_teams(self) -> list[str]:
        """Teams with a member who has not left or retired (a finished team has none)."""
        return sorted({
            t for r in self.store.who(topic=None, include_all=False)
            if r["state"] not in ("done", "retired") for t in (r.get("topics") or [])
        })

    def _send_alert(self, topic: str, to: list[str], kind: str, detail: str, *, mail_kind: str = "alert") -> bool:
        if not to:
            return False
        try:
            self.store.send_message(
                topic=topic,
                sender="dasteam.monitor",
                to=to,
                kind=mail_kind,
                priority="urgent",
                subject=f"[monitor:{kind}] {detail[:100]}",
                body=detail,
            )
            return True
        except Exception as e:
            print(f"dasteam monitor: alert {kind} to {', '.join(to)} in {topic} not sent: {e}", file=sys.stderr, flush=True)
            return False

    def check_once(self) -> list[dict[str, Any]]:
        fired: list[dict[str, Any]] = []
        ts = now_ts()

        # Queue events are durably recorded by the dispatcher, so incidents that occur
        # between monitor passes or while the monitor restarts are not lost.
        for event in self.store.list_alerts(open_only=True, limit=10000):
            if event.get("kind") != "queue_memory_event":
                continue
            alert = self.store.create_alert(kind="queue_memory", detail=event["detail"],
                                            dedup_key=f"queue_memory:{event['id']}")
            if not alert.get("deduplicated"):
                topic = self.config.monitor.get("queue_memory_topic")
                recipients = self.config.monitor.get("queue_memory_to")
                if topic and isinstance(recipients, list) and recipients:
                    sent = self._send_alert(str(topic), recipients, "queue_memory", event["detail"],
                                            mail_kind="block")
                    if not sent:
                        self._notify("queue_memory", event["detail"], [])
                else:
                    self._notify("queue_memory", event["detail"], [])
            self.store.resolve_alert(event["id"])
            fired.append(alert)

        # 1. Overdue unacked tasks (+ auto-resolve cleared ack_overdue alerts). A finished team's
        # leftover tasks alert nobody: the team is gone (its tasks stay in the store).
        active_teams = set(self._active_teams())
        overdue = [t for t in self.store.overdue_tasks() if t["topic"] in active_teams]
        overdue_keys = {f"ack_overdue:task:{t['id']}" for t in overdue}
        for task in overdue:
            age_m = int((ts - float(task["created_at"])) / 60.0)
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
        # subagent_idle_s. A finished sub-agent that never retired is removed (its open tasks go to
        # its parent) and its parent told, without waking it. One keyed by its CLI's sub-agent id
        # only once the parent session that started it has ended (`_parent_session_ended`): until
        # then SubagentStop removes it when it ends, and it may be working quietly (a long build, a
        # long turn); after that no SubagentStop of a live session will come for it.
        everyone = self.store.who(topic=None, include_all=True)
        tops = {r["agent_key"]: r for r in everyone if not r.get("parent")}
        active_who = {str(j["who"]).lower() for j in self.store.list_jobs(active_only=True, limit=500)}
        if self.subagent_idle_s > 0:
            for sub in everyone:
                if not sub.get("parent") or sub["state"] in ("done", "retired") or sub["listening"]:
                    continue
                orphaned = self._parent_session_ended(sub, tops)
                if keyed_by_subagent_id(sub) and not orphaned:
                    continue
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
            fired.append(
                self._emit_alert(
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
            )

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
        orphan_keys: set[str] = set()
        if self.config.scratch_root:
            states = {a["agent"]: a for a in self.store.agent_states()}
            found = scratch.orphans(self.store, self.config.scratch_root, list(states.values()))
            seen = {t for trees in found.values() for t in trees}
            self._orphan_since = {t: self._orphan_since.get(t, ts) for t in seen}
            for member, trees in sorted(found.items()):
                due = [t for t in trees if ts - self._orphan_since[t] >= self.scratch_grace_s]
                if not due:
                    continue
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
                                f"{scratch.listing(due)}. Remove those nobody needs; {answer}."),
                        teams=st["topics"],
                        agent=member,
                        owner=who,
                        items=due,
                    )
                )

        fired.extend(self._prune_caches())

        disk = DiskSpace.sample(self.config.home)
        if disk and disk.free < self.disk_alert_gib * GIB:
            fired.append(self._emit_alert(
                kind="host_low_disk", dedup_key="host_low_disk",
                detail=f"Low disk space on {self.config.home}: {disk.summary()} (alert below {self.disk_alert_gib:g} GiB).",
            ))

        exited_keys, unknown_teams = self._managed_exits(fired)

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
            elif akind == "host_low_disk":
                if self.disk_alert_gib == 0 or (disk and disk.free >= self.disk_alert_gib * GIB):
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

        # 5. Watched GitHub pull requests. Failures to reach GitHub are one machine-wide
        # alert, resolved by the next poll that works; the watching members are not woken.
        if self.github is not None:
            try:
                _, errors = self.github.poll_once()
            except StoreBusy:
                raise
            except Exception as e:  # never let GitHub stop the SLA checks
                errors = [f"{type(e).__name__}: {e}"]
            if errors:
                fired.append(
                    self.store.create_alert(
                        kind="github_unavailable",
                        dedup_key="github_unavailable",
                        detail=f"pull request watches cannot reach GitHub: {errors[0]}"
                        + (f" (+{len(errors) - 1} more)" if len(errors) > 1 else ""),
                    )
                )
            else:
                for open_a in self.store.list_alerts(open_only=True, limit=200):
                    if open_a.get("kind") == "github_unavailable":
                        self.store.resolve_alert(alert_id=open_a["id"])
            # The token's REST quota below the floor: one alert to the managers, resolved once
            # the quota is back (the watcher polls less often, or not at all, until the reset).
            low = self.github.quota()
            if low is not None:
                remaining, reset = low
                interval = self.github.interval_now()
                pace = (f"pull request watches poll every {interval:.0f}s until then" if interval is not None
                        else "pull request watches are paused until then")
                fired.append(self._emit_alert(
                    kind="github_quota_low",
                    dedup_key="github_quota_low",
                    detail=(f"GitHub REST quota low: {remaining} calls left, resets "
                            f"{fmt_ts(reset, self.config.timezone, include_date=False)}; {pace}"),
                ))
            else:
                for open_a in self.store.list_alerts(open_only=True, limit=200):
                    if open_a.get("kind") == "github_quota_low":
                        self.store.resolve_alert(alert_id=open_a["id"])

        # 6. Remind the managers of alerts nobody has resolved or dismissed.
        self._escalate(ts)
        return fired

    def _managed_exits(self, fired: list[dict[str, Any]]) -> tuple[set[str], set[str]]:
        """Managed teams: alert a team's managers when a member's CLI has exited (its pane shows
        the exit status) while the member has not retired. The host's published state tells; a
        team whose host is offline is unknown, and its open alerts stay. Returns the keys of the
        exits now and the unknown teams."""
        keys: set[str] = set()
        unknown: set[str] = set()
        for team in self.store.list_managed_teams():
            name = managed_state_name(team["host"])
            state = next((r for r in self.store.current_services(prefix=name) if r.get("name") == name), None)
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
                            f"or `dasteam managed start {m['name']}` on {team['host']}, resumes it"),
                ))
        return keys, unknown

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

    def run(self, *, interval_s: float = 30.0, once: bool = False) -> int:
        if self.github is not None:
            self.github.check_interval_s = max(5.0, interval_s)
            self.github.warn_if_unusable()
        while True:
            try:
                self.check_once()
            except StoreBusy as e:
                if once:
                    raise
                print(f"dasteam monitor: store busy, retrying next check: {e}", file=sys.stderr, flush=True)
            if once:
                if self.cache_pruner is not None:  # report the run this check started
                    self.cache_pruner.join()
                    self._prune_caches()
                return 0
            time.sleep(max(5.0, interval_s))
