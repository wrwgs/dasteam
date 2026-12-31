# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Alerts: their immediate, documented recipient routing (`AlertRouter`), and the store's alert,
stop-hook state and GitHub watch tables (`AlertsMixin`, a mixin of `LocalStore`)."""

from __future__ import annotations

import json
import sqlite3
import sys
import urllib.parse
from collections.abc import Mapping
from typing import Any

from ..util import Conflict, UsageError, flatten_one_line, now_ts, owner_name, validate_agent, validate_repo, validate_topic
from .common import _row_dict

# How long a `bridge_collision:<machine>` heartbeat stays fresh after a refused colliding
# registration, so `TeamMonitor` keeps the alert open while collisions repeat and auto-resolves
# it once the colliding host stops or changes `[machine] name`.
BRIDGE_COLLISION_FRESH_S = 180.0


def _url_host(url: str) -> str:
    try:
        return (urllib.parse.urlparse(url).hostname or "").strip().lower()
    except ValueError:
        return ""


def _is_loopback_host(host: str) -> bool:
    return host in ("127.0.0.1", "localhost", "::1")


def _valid_boot_id(value: Any) -> str:
    s = str(value or "").strip()
    return "" if not s or s == "unknown" else s


def _bridge_endpoint_label(data: Mapping[str, Any]) -> str:
    url = str(data.get("url") or "").strip() or "<no-url>"
    host_bits: list[str] = []
    os_host = str(data.get("os_host") or "").strip()
    m_host = str(data.get("managed_host") or "").strip()
    if os_host:
        host_bits.append(os_host)
    if m_host and m_host != os_host:
        host_bits.append(f"managed_host={m_host}")
    return f"{url} ({', '.join(host_bits)})" if host_bits else url


def _bridge_owner_conflict(existing: Mapping[str, Any], incoming: Mapping[str, Any]) -> str | None:
    """Return a short conflict reason when `incoming` is from a different host/endpoint than active
    `existing`, or None when `incoming` is the same bridge instance or a legitimate same-host restart."""
    ex_inst = str(existing.get("instance_id") or "").strip()
    in_inst = str(incoming.get("instance_id") or "").strip()
    if ex_inst and in_inst and ex_inst == in_inst:
        return None

    reasons: list[str] = []
    for field in ("os_host", "managed_host", "home"):
        ev = str(existing.get(field) or "").strip()
        iv = str(incoming.get(field) or "").strip()
        if ev and iv and ev != iv:
            reasons.append(f"{field} differs")

    ex_url = str(existing.get("url") or "").strip()
    in_url = str(incoming.get("url") or "").strip()
    if ex_url != in_url:
        reasons.append("url differs")
    else:
        ex_boot = _valid_boot_id(existing.get("boot_id"))
        in_boot = _valid_boot_id(incoming.get("boot_id"))
        if ex_boot and in_boot and ex_boot != in_boot and _is_loopback_host(_url_host(in_url)):
            reasons.append("different boot on loopback address")

    return ", ".join(reasons) if reasons else None


def _bridge_clear_allowed(existing: Mapping[str, Any], incoming: Mapping[str, Any]) -> bool:
    """Whether a shutdown/offline clear `incoming` may expire an active `bridge:<machine>` row."""
    ex_inst = str(existing.get("instance_id") or "").strip()
    in_inst = str(incoming.get("instance_id") or "").strip()
    if ex_inst:
        return bool(in_inst) and in_inst == ex_inst
    owner_url = str(incoming.get("owner_url") or incoming.get("url") or "").strip()
    ex_url = str(existing.get("url") or "").strip()
    if owner_url and ex_url and owner_url != ex_url:
        return False
    for field in ("os_host", "managed_host", "home"):
        ev = str(existing.get(field) or "").strip()
        iv = str(incoming.get(field) or "").strip()
        if ev and iv and ev != iv:
            return False
    return True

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
        subject: str | None = None,
    ) -> bool:
        if not to:
            return False
        subj_body = (subject if subject is not None else detail)[:100]
        try:
            self.store.send_message(
                topic=topic,
                sender="dasteam.monitor",
                to=to,
                kind=mail_kind,
                priority=priority,
                subject=f"[monitor:{kind}] {subj_body}",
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

    def _notify_about_manager(
        self, label: str, detail: str, teams: list[str], manager: str, *, subject: str | None = None
    ) -> None:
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
            sent = self._send_alert(team, above, label, detail, mail_kind="block", subject=subject)
            sent |= self._send_alert(team, peers, label, detail, subject=subject)
            if not sent:
                print(
                    f"dasteam monitor: manager {manager} of {team} has no listener, the team has no "
                    f"other manager and [web] as names no owner: {detail[:160]}",
                    file=sys.stderr,
                    flush=True,
                )
                self._send_alert(team, [manager], label, detail, subject=subject)

    def _notify_owner_and_managers(
        self, label: str, detail: str, teams: list[str], *, subject: str | None = None
    ) -> None:
        """A store-server outage goes to the owner (`[web] as`, as `block`) and team managers."""
        try:
            owner = owner_name(self.config.web["as"]) if self.config.web.get("as") else None
        except UsageError:
            owner = None
        sent = False
        live = False
        owner_topic = teams[0] if teams else self.topic
        if owner and owner_topic:
            sent |= self._send_alert(owner_topic, [owner], label, detail, mail_kind="block", subject=subject)
        for team in teams:
            route = self.store.route_recipients(topic=team, agents=[], managers=True)
            if self._send_alert(team, route["to"], label, detail, subject=subject):
                sent = True
                live |= route["live"]
        if not live and self.manager and self.topic:
            route = self.store.route_recipients(topic=self.topic, agents=[self.manager])
            if self._send_alert(self.topic, route["to"], label, detail, subject=subject):
                sent = True
                live = route["live"]
        if not (sent or live):
            print(
                f"dasteam monitor: alert {label} reached nobody who is there: {detail[:160]}",
                file=sys.stderr,
                flush=True,
            )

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
        subject: str | None = None,
    ) -> None:
        """Deliver an alert now; escalation uses this same route with a different subject kind."""
        if kind in UNDELIVERED_ALERTS:
            return
        teams = self._teams(kind, teams, agent)
        label = subject_kind or kind

        if kind == "queue_memory" and not teams and subject_kind is None:
            topic = self.config.monitor.get("queue_memory_topic")
            recipients = self.config.monitor.get("queue_memory_to")
            if topic and isinstance(recipients, list) and recipients:
                if self._send_alert(str(topic), recipients, label, detail, mail_kind="block", priority=priority, subject=subject):
                    return

        manager = self._manager_name(agent) if kind == "listener_dead" and agent and teams else None
        if manager:
            self._notify_about_manager(label, detail, teams, manager, subject=subject)
            return
        if kind == "store_unreachable":
            self._notify_owner_and_managers(label, detail, teams or self._active_teams(), subject=subject)
            return
        owner = owner if teams else None  # a machine-wide alert has no team to find its owner in
        live = False
        for team in teams or self._active_teams():
            route = self.store.route_recipients(
                topic=team,
                agents=[owner] if owner else [],
                managers=managers or not owner,
            )
            if self._send_alert(team, route["to"], label, detail, priority=priority, subject=subject):
                live |= route["live"]
        if not live and self.manager and self.topic:
            route = self.store.route_recipients(topic=self.topic, agents=[self.manager])
            if self._send_alert(self.topic, route["to"], label, detail, priority=priority, subject=subject):
                live = route["live"]
        if not live:
            print(
                f"dasteam monitor: alert {kind} reached nobody who is there: {detail[:160]}",
                file=sys.stderr,
                flush=True,
            )


class AlertsMixin:
    # ------------------------------------------------------------------
    # Stop-Hook State & Alerts
    # ------------------------------------------------------------------

    def get_stop_hook_state(self, session_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as conn:
            return _row_dict(
                conn.execute("SELECT * FROM stop_hook_state WHERE session_id = ?", (session_id,)).fetchone()
            )

    def set_stop_hook_state(
        self, session_id: str, blocks: int, prev_unread: int, prev_listener: int,
        gave_up_ids: list[int] | None = None,
    ) -> None:
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO stop_hook_state(session_id, blocks, prev_unread, prev_listener, updated_at, gave_up_ids)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    blocks = excluded.blocks,
                    prev_unread = excluded.prev_unread,
                    prev_listener = excluded.prev_listener,
                    updated_at = excluded.updated_at,
                    gave_up_ids = excluded.gave_up_ids
                """,
                (session_id, blocks, prev_unread, prev_listener, ts, json.dumps(gave_up_ids) if gave_up_ids else None),
            )

    def clear_stop_hook_state(self, session_id: str) -> None:
        with self._tx(write=True) as conn:
            conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", (session_id,))

    def create_alert(
        self,
        *,
        kind: str,
        detail: str,
        topic: str | None = None,
        agent: str | None = None,
        dedup_key: str | None = None,
        owner: str | None = None,
        items: list[str] | None = None,
        teams: list[str] | None = None,
        managers: bool = False,
        fallback_manager: str | None = None,
        fallback_topic: str | None = None,
        mail_priority: str = "urgent",
        mail_detail: str | None = None,
        mail_subject: str | None = None,
    ) -> dict[str, Any]:
        """Record an alert unless one with `dedup_key` is open, and mail a new alert immediately.

        `owner`: the member who answers for it first (display name); escalation goes to the team's
        managers. `teams` preserves every team's route when the alert is filed under the first;
        `AlertRouter` applies the per-kind recipient controls in docs/monitor.md. `items`: what the
        alert is about (say, scratch trees); while one with the key is open, an alert that adds
        items to those it covered replaces it (and alerts again, even after a dismissal), and one
        with the same or fewer items is the open one.
        """
        ts = now_ts()
        with self._tx(write=True) as conn:
            if kind == "member_capacity" and agent and self._on_standby(conn, agent, ts):
                return {
                    "suppressed": True,
                    "deduplicated": True,
                    "kind": kind,
                    "agent": agent,
                    "dedup_key": dedup_key,
                }
            alert: dict[str, Any] | None = None
            if dedup_key:
                existing = conn.execute(
                    "SELECT * FROM alerts WHERE dedup_key = ? AND resolved_at IS NULL",
                    (dedup_key,),
                ).fetchone()
                if existing:
                    alert = self._alert_dict(existing)
                    if items is None or set(items) <= set(alert["items"] or []):
                        alert["deduplicated"] = True
                    else:
                        conn.execute("UPDATE alerts SET resolved_at = ? WHERE id = ?", (ts, alert["id"]))
                        alert = None
            if alert is None:
                cur = conn.execute(
                    "INSERT INTO alerts(topic, agent, kind, dedup_key, detail, created_at, owner, items) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (topic, agent, kind, dedup_key, flatten_one_line(detail, 500), ts, owner,
                     json.dumps(sorted(set(items))) if items is not None else None),
                )
                alert = self._alert_dict(
                    conn.execute("SELECT * FROM alerts WHERE id = ?", (cur.lastrowid,)).fetchone()
                )
                alert["deduplicated"] = False
        if not alert["deduplicated"]:
            route_teams = list(dict.fromkeys(team for team in (teams or ([topic] if topic else [])) if team))
            AlertRouter(self, manager=fallback_manager, topic=fallback_topic).notify(
                kind,
                mail_detail or detail,
                route_teams,
                owner=owner,
                managers=managers,
                agent=agent,
                priority=mail_priority,
                subject=mail_subject,
            )
        return alert

    @staticmethod
    def _alert_dict(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["items"] = json.loads(d["items"]) if d.get("items") else None
        return d

    # ------------------------------------------------------------------
    # GitHub pull request watches
    # ------------------------------------------------------------------

    @staticmethod
    def _watch_dict(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["snapshot"] = json.loads(d.pop("snapshot_json")) if d.get("snapshot_json") else None
        d["etags"] = json.loads(d.pop("etags_json") or "{}")
        return d

    @staticmethod
    def _watch_table(kind: str) -> str:
        if kind == "pr":
            return "pr_watches"
        if kind == "run":
            return "run_watches"
        raise UsageError(f"unknown GitHub watch kind {kind!r}")

    def add_github_watch(self, *, kind: str = "pr", repo: str, number: int, agent: str, topic: str) -> dict[str, Any]:
        """Watch `repo#number` for `agent`, mailing it in `topic`. Re-adding keeps what was seen."""
        table = self._watch_table(kind)
        agent_key, agent_disp = validate_agent(agent)
        slug, _ = validate_topic(topic)
        repo_key = validate_repo(repo)
        if int(number) <= 0:
            raise UsageError(f"invalid GitHub watch number {number!r}")
        with self._tx(write=True) as conn:
            if not conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone():
                raise UsageError(f"unknown topic {topic!r}")
            conn.execute(
                f"""
                INSERT INTO {table}(repo, number, agent, agent_disp, topic, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(repo, number, agent) DO UPDATE SET
                    agent_disp = excluded.agent_disp, topic = excluded.topic
                """,
                (repo_key, int(number), agent_key, agent_disp, slug, now_ts()),
            )
            row = conn.execute(
                f"SELECT * FROM {table} WHERE repo = ? AND number = ? AND agent = ?",
                (repo_key, int(number), agent_key),
            ).fetchone()
            return self._watch_dict(row)

    def remove_github_watch(self, *, kind: str = "pr", repo: str, number: int, agent: str | None = None) -> int:
        """Stop watching `repo#number` for `agent`, or for everyone without one; returns the count."""
        table = self._watch_table(kind)
        repo_key = validate_repo(repo)
        sql, params = f"DELETE FROM {table} WHERE repo = ? AND number = ?", [repo_key, int(number)]
        if agent:
            sql += " AND agent = ?"
            params.append(validate_agent(agent)[0])
        with self._tx(write=True) as conn:
            return conn.execute(sql, params).rowcount

    def list_github_watches(self, *, kind: str = "pr", agent: str | None = None) -> list[dict[str, Any]]:
        table = self._watch_table(kind)
        sql, params = f"SELECT * FROM {table}", []
        if agent:
            sql += " WHERE agent = ?"
            params.append(validate_agent(agent)[0])
        with self._tx(write=False) as conn:
            rows = conn.execute(sql + " ORDER BY repo, number, agent", params).fetchall()
            return [self._watch_dict(r) for r in rows]

    def claim_github_watches(self, *, kind: str = "pr", interval_s: float, limit: int = 100) -> list[dict[str, Any]]:
        """Every watch of each pull request (or run) that has a watch not polled for
        `interval_s`, up to `limit` pull requests, marked polled now in the same transaction, so
        concurrent monitors never poll the same watch twice in one interval and the watches of
        one pull request are polled together (one read serves them all)."""
        table = self._watch_table(kind)
        ts = now_ts()
        with self._tx(write=True) as conn:
            due = conn.execute(
                f"SELECT repo, number, MIN(polled_at) AS since FROM {table} WHERE polled_at <= ? "
                "GROUP BY repo, number ORDER BY since LIMIT ?",
                (ts - float(interval_s), int(limit)),
            ).fetchall()
            rows = [r for d in due for r in conn.execute(
                f"SELECT * FROM {table} WHERE repo = ? AND number = ? ORDER BY id", (d["repo"], d["number"])
            ).fetchall()]
            conn.executemany(
                f"UPDATE {table} SET polled_at = ? WHERE id = ?", [(ts, r["id"]) for r in rows]
            )
            return [self._watch_dict(r) for r in rows]

    def save_github_watch(self, *, kind: str = "pr", watch_id: int, snapshot: dict[str, Any], etags: dict[str, str]) -> bool:
        """Record what a poll saw; False if the watch was removed meanwhile."""
        table = self._watch_table(kind)
        with self._tx(write=True) as conn:
            cur = conn.execute(
                f"UPDATE {table} SET snapshot_json = ?, etags_json = ? WHERE id = ?",
                (json.dumps(snapshot, sort_keys=True), json.dumps(etags, sort_keys=True), int(watch_id)),
            )
            return cur.rowcount > 0

    def delete_github_watch(self, *, kind: str = "pr", watch_id: int) -> bool:
        table = self._watch_table(kind)
        with self._tx(write=True) as conn:
            return conn.execute(f"DELETE FROM {table} WHERE id = ?", (int(watch_id),)).rowcount > 0

    # Preserve the PR-only RPCs used by existing clients.
    add_pr_watch = add_github_watch
    remove_pr_watch = remove_github_watch
    list_pr_watches = list_github_watches
    claim_pr_watches = claim_github_watches
    save_pr_watch = save_github_watch
    delete_pr_watch = delete_github_watch

    @staticmethod
    def _check_bridge_service_tx(
        conn: sqlite3.Connection, *, name: str, data: Mapping[str, Any], fresh_s: float, ts: float
    ) -> tuple[str, str, list[str]] | None:
        """Atomically verify ownership of an active `bridge:<machine>` registration inside a write tx.

        Returns None when the write is allowed, `("clear", detail, [])` when a non-owner tries to
        expire an active registration, or `("collision", detail, items)` when a different live host
        tries to overwrite an active registration.
        """
        row = conn.execute(
            "SELECT data_json, fresh_until FROM service_status WHERE name = ?",
            (name,),
        ).fetchone()
        if row is None or float(row["fresh_until"]) < ts:
            return None
        try:
            existing = json.loads(row["data_json"])
        except (TypeError, ValueError):
            return None
        if not isinstance(existing, dict) or not existing.get("url") or existing.get("offline"):
            return None

        incoming_clear = float(fresh_s) < 0 or bool(data.get("offline")) or not data.get("url")
        if incoming_clear:
            if _bridge_clear_allowed(existing, data):
                return None
            return (
                "clear",
                f"{name} is actively held by {_bridge_endpoint_label(existing)}; "
                "refusing clear from another host or bridge instance",
                [],
            )

        reason = _bridge_owner_conflict(existing, data)
        if reason is None:
            return None
        owner_label = _bridge_endpoint_label(existing)
        incoming_label = _bridge_endpoint_label(data)
        detail = (
            f"{name} is already held by {owner_label}; refusing registration from {incoming_label} ({reason}). "
            "Give each host/container a unique DASTEAM_HOST_NAME or hostname (or set [files] enabled = false)."
        )
        return "collision", detail, sorted({owner_label, incoming_label})

    def report_service(self, *, name: str, data: dict[str, Any], fresh_s: float) -> None:
        """Record a background service's state, current for `fresh_s`; drops reports a day stale."""
        ts = now_ts()
        collision: tuple[str, str, list[str]] | None = None
        with self._tx(write=True) as conn:
            if name.startswith("bridge:"):
                refusal = self._check_bridge_service_tx(conn, name=name, data=data, fresh_s=fresh_s, ts=ts)
                if refusal is not None:
                    kind, detail, items = refusal
                    if kind == "clear":
                        raise Conflict(detail)
                    machine = name[len("bridge:"):]
                    conn.execute(
                        """
                        INSERT INTO service_status(name, data_json, updated_at, fresh_until) VALUES (?, ?, ?, ?)
                        ON CONFLICT(name) DO UPDATE SET
                            data_json = excluded.data_json, updated_at = excluded.updated_at,
                            fresh_until = excluded.fresh_until
                        """,
                        (
                            f"bridge_collision:{machine}",
                            json.dumps({"machine": machine, "items": items, "detail": detail}, sort_keys=True),
                            ts,
                            ts + BRIDGE_COLLISION_FRESH_S,
                        ),
                    )
                    collision = (machine, detail, items)
            if collision is None:
                conn.execute(
                    """
                    INSERT INTO service_status(name, data_json, updated_at, fresh_until) VALUES (?, ?, ?, ?)
                    ON CONFLICT(name) DO UPDATE SET
                        data_json = excluded.data_json, updated_at = excluded.updated_at,
                        fresh_until = excluded.fresh_until
                    """,
                    (name, json.dumps(data, sort_keys=True), ts, ts + float(fresh_s)),
                )
            conn.execute("DELETE FROM service_status WHERE fresh_until < ?", (ts - 86400.0,))
        if collision is not None:
            machine, detail, items = collision
            try:
                self.create_alert(
                    kind="bridge_name_collision",
                    dedup_key=f"bridge_name_collision:{machine}",
                    detail=detail,
                    items=items,
                )
            except Exception as e:
                print(
                    f"dasteam store: failed to record bridge_name_collision alert for {machine}: {e}",
                    file=sys.stderr,
                    flush=True,
                )
            raise Conflict(detail)

    def current_services(self, *, prefix: str) -> list[dict[str, Any]]:
        """The services under `prefix` whose report is still current, freshest first."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM service_status WHERE name LIKE ? AND fresh_until >= ? ORDER BY updated_at DESC",
                (prefix.replace("%", "") + "%", now_ts()),
            ).fetchall()
        out = []
        for r in rows:
            d = json.loads(r["data_json"])
            d.update(name=r["name"], updated_at=r["updated_at"])
            out.append(d)
        return out

    def list_alerts(
        self,
        *,
        open_only: bool = True,
        limit: int = 50,
        topics: list[str] | None = None,
        include_dismissed: bool = True,
    ) -> list[dict[str, Any]]:
        """Newest alerts first. With `topics`, those teams' alerts and the machine-wide ones (no topic).
        Without `include_dismissed`, leave out the open alerts a person has dismissed."""
        conds: list[str] = []
        params: list[Any] = []
        if open_only:
            conds.append("resolved_at IS NULL")
        if not include_dismissed:
            conds.append("dismissed_at IS NULL")
        if topics:
            slugs = [validate_topic(t)[0] for t in topics]
            conds.append(f"(topic IS NULL OR topic IN ({','.join('?' * len(slugs))}))")
            params.extend(slugs)
        where = f"WHERE {' AND '.join(conds)}" if conds else ""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM alerts {where} ORDER BY created_at DESC LIMIT ?", (*params, int(limit))
            ).fetchall()
            return [self._alert_dict(r) for r in rows]

    def resolve_alert(self, alert_id: int) -> dict[str, Any]:
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute("UPDATE alerts SET resolved_at = ? WHERE id = ?", (ts, int(alert_id)))
            return {"resolved": True, "id": int(alert_id)}

    def dismiss_alert(self, alert_id: int) -> dict[str, Any]:
        """A person clears an alert. One with a dedup key stays open but hidden, so that it is not
        raised again while its condition holds; its creator resolves it once the condition clears,
        and a later recurrence (a new key or a resolved one) alerts again. One without a key only
        reports an event, so it resolves now."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                "UPDATE alerts SET dismissed_at = COALESCE(dismissed_at, ?), "
                "resolved_at = CASE WHEN dedup_key IS NULL THEN COALESCE(resolved_at, ?) ELSE resolved_at END "
                "WHERE id = ?",
                (ts, ts, int(alert_id)),
            )
            return {"dismissed": True, "id": int(alert_id)}

    def claim_alert_escalation(self, alert_id: int, escalations: int) -> bool:
        """Count one more escalation of an open, undismissed alert that has had `escalations`
        so far. False when it resolved, was dismissed or another monitor escalated it first."""
        with self._tx(write=True) as conn:
            cur = conn.execute(
                "UPDATE alerts SET escalations = escalations + 1, escalated_at = ? "
                "WHERE id = ? AND escalations = ? AND resolved_at IS NULL AND dismissed_at IS NULL",
                (now_ts(), int(alert_id), int(escalations)),
            )
            return cur.rowcount == 1
