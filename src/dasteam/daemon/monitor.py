"""Non-LLM SLA & host-health monitor (replaces 10-min manager LLM polls, watchdogs & mem-watchdog)."""

from __future__ import annotations

import sys
import time
from typing import Any

from ..config import DasteamConfig
from ..platform.metrics import HostSampler
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, fmt_age, now_ts, validate_topic
from .github import GitHubWatcher


# Alerts reporting an event rather than a condition: nothing clears them, so they are resolved
# once this old (minutes). `[monitor.alert_ttl_minutes]` in config.toml overrides or adds kinds.
EVENT_ALERT_TTL_MIN: dict[str, float] = {
    "swap_thrash": 5.0,
    "host_low_mem": 5.0,
    "local_server_stopped": 5.0,
    "codex_wake_failed": 5.0,
    "mem_kill": 30.0,
    "service_restarted": 30.0,
}


class TeamMonitor:
    """Deterministic Python monitor that wakes managers ONLY when an SLA actually trips.

    One monitor serves every team on the mailbox: alerts about a team's members or jobs go to
    that team's managers (over the team channel when it is not the monitor's own `topic`);
    machine-wide alerts go to the monitor's `manager`. Alerts deduplicate across monitors, so
    an extra monitor does no harm."""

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
        task_stuck_s: float = 4 * 3600.0,
    ) -> None:
        self.store = store
        self.config = config
        self.manager = manager
        self.topic = topic
        self.mem_alert_gib = float(mem_alert_gib)
        self.listener_grace_s = float(listener_grace_s)
        self.dispatcher_grace_s = float(dispatcher_grace_s)
        self.sampler = HostSampler()
        self._low_mem_streak = 0
        self.github = github
        self.stall_s = float(stall_s)  # 0: no stalled-shard alerts
        self.subagent_idle_s = float(subagent_idle_s)  # 0: never remove leftover sub-agents
        self.member_idle_s = float(member_idle_s)  # 0: no member_idle alerts
        self.task_stuck_s = float(task_stuck_s)  # 0: no task_stuck alerts
        ttl = dict(EVENT_ALERT_TTL_MIN)
        ttl.update({str(k): float(v) for k, v in (config.monitor.get("alert_ttl_minutes") or {}).items()})
        self.alert_ttl_s = {k: v * 60.0 for k, v in ttl.items() if v > 0}  # 0: kept until resolved by hand

    def _emit_alert(
        self,
        *,
        kind: str,
        dedup_key: str,
        detail: str,
        topic: str | None = None,
        agent: str | None = None,
        notify_to: str | None = None,
        notify_team: str | None = None,
    ) -> dict[str, Any]:
        alert = self.store.create_alert(
            kind=kind,
            dedup_key=dedup_key,
            detail=detail,
            topic=topic or self.topic,
            agent=agent,
        )
        # Only wake manager/assigner the first time this alert fires (deduplicated!)
        if not alert.get("deduplicated"):
            # Another team's alert goes to that team's managers over the team channel.
            if notify_team and self.topic and validate_topic(notify_team)[0] != validate_topic(self.topic)[0]:
                try:
                    self.store.send_team_message(
                        topic=self.topic,
                        sender="dasteam.monitor",
                        team=notify_team,
                        kind="alert",
                        priority="urgent",
                        subject=f"[monitor:{kind}] {detail[:100]}",
                        body=detail,
                    )
                    return alert
                except Exception:
                    pass  # no such team or no manager there: tell our own manager
            target = notify_to or self.manager
            tname = topic or self.topic
            if target and tname:
                try:
                    self.store.send_message(
                        topic=tname,
                        sender="dasteam.monitor",
                        to=[target],
                        kind="alert",
                        priority="urgent",
                        subject=f"[monitor:{kind}] {detail[:100]}",
                        body=detail,
                    )
                except Exception:
                    pass
        return alert

    def check_once(self) -> list[dict[str, Any]]:
        fired: list[dict[str, Any]] = []
        ts = now_ts()

        # 1. Overdue unacked tasks (+ auto-resolve cleared ack_overdue alerts)
        overdue = self.store.overdue_tasks()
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
                topic=task["topic"],
                agent=task["owner"],
                notify_to=task["assigner_disp"],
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
                topics = member["topics"] or []
                own = self.topic.lower() if self.topic else None
                t_notify = own if own in topics else (topics[0] if topics else self.topic)
                a = self._emit_alert(
                    kind="listener_dead",
                    dedup_key=f"listener_dead:{member['agent_key']}:{int(member['heartbeat_at'])}",
                    detail=(
                        f"{member['agent']} ({member['cli']} on {member['host']}) has no live listener "
                        f"(last seen {int(member['age_s'])}s ago; status: {member['status']})"
                    ),
                    topic=t_notify,
                    agent=member["agent_key"],
                    notify_team=t_notify,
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
                            topic=team,
                            agent=str(sh["who"]).lower(),
                            notify_team=team,
                        )
                    )

        # 3c. Leftover sub-agents: registered, no listener, no running job and no activity for
        # subagent_idle_s. A finished sub-agent that never retired (Codex and Antigravity have
        # no stop hook for sub-agents) is removed and its parent told, without waking it.
        everyone = self.store.who(topic=None, include_all=True)
        active_who = {str(j["who"]).lower() for j in self.store.list_jobs(active_only=True, limit=500)}
        if self.subagent_idle_s > 0:
            for sub in everyone:
                if not sub.get("parent") or sub["state"] in ("done", "retired") or sub["listening"]:
                    continue
                if float(sub["age_s"]) < self.subagent_idle_s or sub["agent_key"] in active_who:
                    continue
                self.store.leave_session(agent=sub["agent"])
                if sub["topics"]:
                    try:
                        self.store.send_message(
                            topic=sub["topics"][0],
                            sender="dasteam.monitor",
                            to=[str(sub["agent"]).split(".", 1)[0]],
                            kind="note",
                            priority="fyi",
                            subject=f"removed sub-agent {sub['agent']}: no activity for {int(sub['age_s'] // 60)}m",
                            body=(
                                f"{sub['agent']} had no listener, no running job and no activity for "
                                f"{int(sub['age_s'] // 60)}m, so it was removed from the roster. Sub-agents "
                                f"retire as soon as their result is delivered (`msg retire`)."
                            ),
                        )
                    except Exception:
                        pass

        # 3d. Idle members: no activity, no status change, no running job (their own or a
        # sub-agent's) and no live sub-agent for member_idle_s. Tells their team's managers.
        idle_keys: set[str] = set()
        if self.member_idle_s > 0:
            live_subs = {
                str(r["parent"]) for r in everyone
                if r.get("parent") and r["state"] not in ("done", "retired") and float(r["age_s"]) < 600
            }
            for m in everyone:
                if m.get("parent") or m["state"] in ("done", "retired") or m.get("role") == "manager":
                    continue
                key = m["agent_key"]
                last = max(float(m.get("last_turn_at") or 0.0), float(m.get("status_at") or 0.0))
                if ts - last < self.member_idle_s or key in live_subs:
                    continue
                if any(w == key or w.startswith(key + ".") for w in active_who):
                    continue
                dedup = f"member_idle:{key}:{int(last)}"
                idle_keys.add(dedup)
                team = (m["topics"] or [self.topic])[0]
                fired.append(
                    self._emit_alert(
                        kind="member_idle",
                        dedup_key=dedup,
                        detail=(
                            f"{m['agent']} has been idle for {int((ts - last) // 60)}m: no activity, no status "
                            f"change, no running job and no sub-agent (status: {m['status']})"
                        ),
                        topic=team,
                        agent=key,
                        notify_team=team,
                    )
                )

        # 3e. Tasks in progress without any change for task_stuck_s: tell the assigner.
        stuck_keys: set[str] = set()
        if self.task_stuck_s > 0:
            for t in self.store.list_tasks(states=["in_progress"]):
                if ts - float(t["updated_at"]) < self.task_stuck_s:
                    continue
                dedup = f"task_stuck:{t['id']}:{int(float(t['updated_at']))}"
                stuck_keys.add(dedup)
                fired.append(
                    self._emit_alert(
                        kind="task_stuck",
                        dedup_key=dedup,
                        detail=(
                            f"task #{t['id']} ({t['title']}) owned by {t['owner_disp']} has been in progress "
                            f"without an update for {int((ts - float(t['updated_at'])) // 3600)}h"
                        ),
                        topic=t["topic"],
                        agent=t["owner"],
                        notify_to=t["assigner_disp"],
                    )
                )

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
            elif akind == "task_stuck" and open_a.get("dedup_key") not in stuck_keys:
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
                return 0
            time.sleep(max(5.0, interval_s))
