"""Non-LLM SLA & host-health monitor (replaces 10-min manager LLM polls, watchdogs & mem-watchdog)."""

from __future__ import annotations

import sys
import time
from typing import Any

from ..config import DasteamConfig
from ..platform.metrics import HostSampler
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, now_ts


class TeamMonitor:
    """Deterministic Python monitor that wakes managers ONLY when an SLA actually trips."""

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

    def _emit_alert(
        self,
        *,
        kind: str,
        dedup_key: str,
        detail: str,
        topic: str | None = None,
        agent: str | None = None,
        notify_to: str | None = None,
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

        # 2. Active top-level sessions missing a live listener past grace period
        roster = self.store.who(topic=self.topic, include_all=False)
        healthy_agents: set[str] = set()
        for member in roster:
            if "." in member["agent_key"]:
                continue  # sub-agents don't require persistent listeners
            if member["state"] == "done" or member["listening"]:
                healthy_agents.add(member["agent_key"])
                continue
            if float(member["age_s"]) >= self.listener_grace_s:
                t_notify = self.topic or (member["topics"][0] if member["topics"] else None)
                a = self._emit_alert(
                    kind="listener_dead",
                    dedup_key=f"listener_dead:{member['agent_key']}:{int(member['heartbeat_at'])}",
                    detail=(
                        f"{member['agent']} ({member['cli']} on {member['host']}) has no live listener "
                        f"(last seen {int(member['age_s'])}s ago; status: {member['status']})"
                    ),
                    topic=t_notify,
                    agent=member["agent_key"],
                )
                fired.append(a)

        # 3. Queues with active jobs whose dispatcher stopped renewing its lease. The
        # dispatcher renews it every tick and deletes it on a clean exit, so a stale or
        # missing lease means waiting jobs make no progress.
        stalled_keys: set[str] = set()
        for qname in self.store.active_queue_names():
            lease = self.store.get_queue_meta(qname, "dispatcher_lease")
            lease_t = float(lease["t"]) if lease else None
            if lease_t is not None and ts - lease_t < self.dispatcher_grace_s:
                continue
            dedup_key = f"dispatcher_dead:{qname}:{int(lease_t) if lease_t is not None else 'none'}"
            stalled_keys.add(dedup_key)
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

        # Auto-resolve alerts whose underlying condition has cleared
        for open_a in self.store.list_alerts(open_only=True, limit=200):
            akind = open_a.get("kind")
            if akind in ("listener_dead", "stop_hook_giveup") and open_a.get("agent") in healthy_agents:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "ack_overdue" and open_a.get("dedup_key") not in overdue_keys:
                self.store.resolve_alert(alert_id=open_a["id"])
            elif akind == "dispatcher_dead" and open_a.get("dedup_key") not in stalled_keys:
                self.store.resolve_alert(alert_id=open_a["id"])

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

        return fired

    def run(self, *, interval_s: float = 30.0, once: bool = False) -> int:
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
