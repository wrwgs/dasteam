"""Immediate, documented recipient routing for newly created alerts."""

from __future__ import annotations

import sys
from typing import Any

from ..util import UsageError, owner_name

# Alerts about a member go to the managers of every team that member belongs to, not just the
# first team recorded on the alert. Other kinds use their recorded team (or machine-wide routing).
MEMBER_TEAM_ALERTS = frozenset({
    "codex_wake_failed",
    "listener_dead",
    "member_capacity",
    "member_down",
    "member_idle",
    "member_unresponsive",
    "stop_hook_giveup",
})

# A stalled shard is actionable by its job team's managers. Its owner remains on the stored alert
# as context, but is not its immediate recipient.
MANAGER_ONLY_ALERTS = frozenset({"shard_stalled"})

# The dispatcher's durable record is turned into queue_memory by the monitor; it is not an alert
# delivery in its own right.
UNDELIVERED_ALERTS = frozenset({"queue_memory_event"})


class AlertRouter:
    """Route alert mail through the store's recipient rules, with per-kind delivery controls."""

    def __init__(
        self,
        store: Any,
        *,
        manager: str | None = None,
        topic: str | None = None,
    ) -> None:
        self.store = store
        self.config = store.config
        self.manager = manager if manager is not None else self.config.monitor.get("manager")
        self.topic = topic if topic is not None else self.config.monitor.get("topic")

    def _active_teams(self) -> list[str]:
        return sorted({
            topic
            for member in self.store.who(topic=None, include_all=False)
            if member["state"] not in ("done", "retired")
            for topic in (member.get("topics") or [])
        })

    def _manager_name(self, key: str) -> str | None:
        return next((
            str(member["agent"])
            for member in self.store.who(topic=None, include_all=False)
            if member["agent_key"] == key and member.get("role") == "manager"
        ), None)

    def _send_alert(
        self,
        topic: str,
        to: list[str],
        kind: str,
        detail: str,
        *,
        mail_kind: str = "alert",
        priority: str = "urgent",
    ) -> bool:
        if not to:
            return False
        try:
            self.store.send_message(
                topic=topic,
                sender="dasteam.monitor",
                to=to,
                kind=mail_kind,
                priority=priority,
                subject=f"[monitor:{kind}] {detail[:100]}",
                body=detail,
            )
            return True
        except Exception as exc:
            print(
                f"dasteam monitor: alert {kind} to {', '.join(to)} in {topic} not sent: {exc}",
                file=sys.stderr,
                flush=True,
            )
            return False

    def _notify_about_manager(self, label: str, detail: str, teams: list[str], manager: str) -> None:
        """A manager without a listener cannot act on its own listener_dead alert."""
        try:
            owner = owner_name(self.config.web["as"]) if self.config.web.get("as") else None
        except UsageError:
            owner = None  # ui_settings reports the bad value when the dashboard starts
        for team in teams:
            def others(names: list[str]) -> list[str]:
                return [name for name in names if name.lower() != manager.lower()]

            above = others([owner] if owner else [])
            peers = others(self.store.route_recipients(topic=team, agents=[], managers=True)["to"])
            sent = self._send_alert(team, above, label, detail, mail_kind="block")
            sent |= self._send_alert(team, peers, label, detail)
            if not sent:
                print(
                    f"dasteam monitor: manager {manager} of {team} has no listener, the team has no "
                    f"other manager and [web] as names no owner: {detail[:160]}",
                    file=sys.stderr,
                    flush=True,
                )
                self._send_alert(team, [manager], label, detail)

    def _teams(self, kind: str, teams: list[str], agent: str | None) -> list[str]:
        teams = list(dict.fromkeys(team for team in teams if team))
        if kind not in MEMBER_TEAM_ALERTS or not agent:
            return teams
        member_teams = [
            topic
            for member in self.store.who(topic=None, include_all=False)
            if member["agent_key"] == agent.lower() and not member.get("parent")
            for topic in (member.get("topics") or [])
        ]
        return list(dict.fromkeys([*teams, *member_teams]))

    def notify(
        self,
        kind: str,
        detail: str,
        teams: list[str],
        *,
        owner: str | None = None,
        managers: bool = False,
        agent: str | None = None,
        subject_kind: str | None = None,
        priority: str = "urgent",
    ) -> None:
        """Deliver an alert now; escalation uses this same route with a different subject kind."""
        if kind in UNDELIVERED_ALERTS:
            return
        teams = self._teams(kind, teams, agent)
        if kind in MANAGER_ONLY_ALERTS:
            owner = None
            managers = True
        label = subject_kind or kind

        if kind == "queue_memory" and not teams and subject_kind is None:
            topic = self.config.monitor.get("queue_memory_topic")
            recipients = self.config.monitor.get("queue_memory_to")
            if topic and isinstance(recipients, list) and recipients:
                if self._send_alert(str(topic), recipients, label, detail, mail_kind="block", priority=priority):
                    return

        manager = self._manager_name(agent) if kind == "listener_dead" and agent and teams else None
        if manager:
            self._notify_about_manager(label, detail, teams, manager)
            return
        owner = owner if teams else None  # a machine-wide alert has no team to find its owner in
        live = False
        for team in teams or self._active_teams():
            route = self.store.route_recipients(
                topic=team,
                agents=[owner] if owner else [],
                managers=managers or not owner,
            )
            if self._send_alert(team, route["to"], label, detail, priority=priority):
                live |= route["live"]
        if not live and self.manager and self.topic:
            route = self.store.route_recipients(topic=self.topic, agents=[self.manager])
            if self._send_alert(self.topic, route["to"], label, detail, priority=priority):
                live = route["live"]
        if not live:
            print(
                f"dasteam monitor: alert {kind} reached nobody who is there: {detail[:160]}",
                file=sys.stderr,
                flush=True,
            )
