# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Sessions, presence and listeners (and topics: `Topics` stays in `LocalStore`). A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from typing import Any

from ..file_links import MACHINE_RE
from ..levels import (
    clean_effort,
    format_free,
    free_json,
    level_fields,
    load_free,
    normalize_free,
    session_level,
)
from ..offers import LIVE_SUBAGENT_S, computed_free_from_offers, load_offers, offers_by
from ..util import (
    host_name,
    CAPACITY_EXEMPT_ROLES,
    flatten_one_line,
    normalize_role,
    now_ts,
    OPEN_TASK_STATES,
    OWN_SLOT_ROLES,
    STAFFING_ROLES,
    UsageError,
    VALID_ROLES,
    WAITING_STATUS_RE,
    validate_agent,
    validate_kind,
    validate_topic,
)
from .tasks import TasksMixin
from .common import (
    ABSENCE_ALERTS,
    ASSIGNED_WIP_STATES,
    LIVE_STATES,
    STATUS_HISTORY_KEEP_S,
    SUBAGENT_START_KEEP_S,
    WIP_STATES,
    _pid_alive_local,
    classify_peer_listeners,
)


class SessionsMixin:
    # ------------------------------------------------------------------
    # Sessions, Presence & Listeners
    # ------------------------------------------------------------------

    def join_session(
        self,
        *,
        session_id: str,
        agent: str,
        topics: list[str],
        cli: str = "script",
        role: str = "member",
        thread_id: str | None = None,
        host: str | None = None,
        pid: int | None = None,
        status: str = "",
        from_now: bool = False,
        create_topics: bool = False,
        proxy: bool = False,
        model: str | None = None,
        effort: str | None = None,
        level: int | None = None,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        """Register a session. A dotted name `<member>.<name>` is a sub-agent of `<member>`.
        `model` and `effort`: what it runs on and at, when known; `level`: the level it declares,
        which counts where the level table has none for its model (`session_level`); `cli_pid`:
        its CLI's process, when the join runs in it (as `touch_turn` records it).

        A sub-agent needs its parent to be an active top-level member, joins as a plain
        member, and inherits the parent's topics when none are given. With `proxy` its
        mail is also delivered to the parent, for sub-agents whose CLI cannot listen.
        Its session lives only while it is registered: leaving deletes it.
        """
        agent_key, agent_disp = validate_agent(agent)
        parent_agent = agent_key.split(".", 1)[0] if "." in agent_key else None
        role = normalize_role(role)
        if role not in VALID_ROLES:
            raise UsageError(f"invalid role {role!r} (expected {'|'.join(VALID_ROLES)})")
        if parent_agent is None and proxy:
            raise UsageError("--proxy applies only to a sub-agent (<member>.<name>)")
        if parent_agent is not None and role == "manager":
            raise UsageError("a sub-agent cannot be a manager")
        if effort is not None and clean_effort(effort) is None:
            raise UsageError(f"invalid effort {effort!r} (expected low|medium|high|xhigh|max)")
        effort = clean_effort(effort)
        if level is not None:
            level = self.config.levels.parse_level(f"L{level}" if isinstance(level, int) else str(level))

        canon_topics: list[str] = []
        for t in topics:
            slug, _ = validate_topic(t)
            if slug not in canon_topics:
                canon_topics.append(slug)

        host_val = host or host_name()
        ts = now_ts()
        parent_session = None
        with self._tx(write=True) as conn:
            if parent_agent is not None:
                prow = conn.execute(
                    "SELECT session_id, topics_json FROM sessions WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
                    "ORDER BY heartbeat_at DESC LIMIT 1",
                    (parent_agent,),
                ).fetchone()
                if prow is None:
                    raise UsageError(f"sub-agent {agent_disp}: parent {parent_agent!r} is not an active member")
                parent_session = prow["session_id"]
                if not canon_topics:
                    canon_topics = list(json.loads(prow["topics_json"] or "[]"))
            if not canon_topics:
                raise UsageError("at least one --topic is required")
            for slug in canon_topics:
                exists = conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone()
                if not exists:
                    if create_topics:
                        conn.execute(
                            "INSERT INTO topics(name, display, description, created_at) VALUES (?, ?, '', ?)",
                            (slug, slug, ts),
                        )
                    else:
                        raise UsageError(
                            f"topic {slug!r} does not exist (run `msg topic create {slug}` or pass --create)"
                        )

            existing = conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if existing and existing["agent"] != agent_key and existing["state"] == "active":
                raise UsageError(
                    f"session {session_id} is already registered as {existing['agent_disp']}; run `msg leave` first"
                )

            # A sub-agent new to the roster takes a slot of its parent at its level (`_follow_subagents`):
            # its model's in the level table, else the one it declares; a re-join, or a join that
            # replaces its own earlier session, takes none and keeps the level of the slot it holds.
            slot_level = None
            new_subagent = False
            if parent_agent is not None:
                prev = conn.execute("SELECT slot_level FROM sessions WHERE agent = ? AND state = 'active' LIMIT 1",
                                    (agent_key,)).fetchone()
                new_subagent = prev is None
                slot_level = (session_level(self.config.levels, {"model": model, "effort": effort, "level": level})
                              if new_subagent else prev["slot_level"])

            # The write transaction transfers ownership before any other join or
            # listener can observe it. Keep name-owned work, standby, and mail cursors.
            prev_standby: tuple[int | None, float | None, str | None] = (None, None, None)
            if parent_agent is None:
                ps = conn.execute(
                    "SELECT state, standby_free, standby_at, standby_by FROM sessions "
                    "WHERE agent = ? AND parent_agent IS NULL "
                    "ORDER BY state = 'active' DESC, heartbeat_at DESC LIMIT 1",
                    (agent_key,),
                ).fetchone()
                if ps is not None and ps["state"] in ("active", "retired") and ps["standby_at"] is not None:
                    prev_standby = (ps["standby_free"], ps["standby_at"], ps["standby_by"])
            old = conn.execute(
                "SELECT session_id FROM sessions WHERE agent = ? AND state = 'active' AND session_id != ?",
                (agent_key, session_id),
            ).fetchall()
            for row in old:
                sid = (row["session_id"],)
                conn.execute("INSERT OR IGNORE INTO replaced_sessions VALUES (?)", sid)
                conn.execute("DELETE FROM listeners WHERE session_id = ?", sid)
                conn.execute("DELETE FROM listener_waiters WHERE session_id = ?", sid)
                conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", sid)
                conn.execute("DELETE FROM sessions WHERE session_id = ?", sid)
            conn.execute("DELETE FROM replaced_sessions WHERE session_id = ?", (session_id,))
            conn.execute("DELETE FROM subagent_starts WHERE agent_id = ?", (session_id,))
            if parent_agent is not None and "/" in session_id:
                conn.execute("DELETE FROM subagent_starts WHERE agent_id = ?", (session_id.split("/", 1)[0],))

            merged_topics = list(canon_topics)
            if existing and existing["agent"] == agent_key and existing["state"] == "active":
                for prev in json.loads(existing["topics_json"] or "[]"):
                    if prev not in merged_topics:
                        merged_topics.append(prev)

            conn.execute(
                """
                INSERT INTO sessions(
                    session_id, agent, agent_disp, parent_agent, cli, role, topics_json,
                    thread_id, host, pid, status, state, last_turn_at, heartbeat_at, retired_at, proxy, status_at, model, joined_at,
                    parent_session, effort, level, slot_level, cli_pid, standby_free, standby_at, standby_by
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    joined_at = excluded.joined_at,
                    agent = excluded.agent,
                    agent_disp = excluded.agent_disp,
                    parent_agent = excluded.parent_agent,
                    cli = excluded.cli,
                    role = excluded.role,
                    topics_json = excluded.topics_json,
                    thread_id = COALESCE(excluded.thread_id, sessions.thread_id),
                    host = excluded.host,
                    pid = COALESCE(excluded.pid, sessions.pid),
                    status = CASE WHEN excluded.status != '' THEN excluded.status ELSE sessions.status END,
                    status_at = CASE WHEN excluded.status != '' THEN excluded.status_at ELSE sessions.status_at END,
                    state = 'active',
                    last_turn_at = excluded.last_turn_at,
                    heartbeat_at = excluded.heartbeat_at,
                    retired_at = NULL,
                    proxy = excluded.proxy,
                    model = COALESCE(excluded.model, sessions.model),
                    effort = COALESCE(excluded.effort, sessions.effort),
                    level = COALESCE(excluded.level, sessions.level),
                    slot_level = excluded.slot_level,
                    cli_pid = COALESCE(excluded.cli_pid, sessions.cli_pid),
                    wait_deliveries = 0,
                    parent_session = excluded.parent_session,
                    standby_free = COALESCE(sessions.standby_free, excluded.standby_free),
                    standby_at = COALESCE(sessions.standby_at, excluded.standby_at),
                    standby_by = COALESCE(sessions.standby_by, excluded.standby_by)
                """,
                (
                    session_id,
                    agent_key,
                    agent_disp,
                    parent_agent,
                    cli,
                    role,
                    json.dumps(merged_topics),
                    thread_id,
                    host_val,
                    pid,
                    flatten_one_line(status) if status else "",
                    ts,
                    ts,
                    1 if proxy else 0,
                    ts if status else None,
                    model,
                    ts,
                    parent_session,
                    effort,
                    level,
                    slot_level,
                    cli_pid,
                    *prev_standby,
                ),
            )
            if status:
                self._record_status(conn, session_id=session_id, agent_key=agent_key, agent_disp=agent_disp,
                                    topics_json=json.dumps(merged_topics), status=flatten_one_line(status), ts=ts)
            if new_subagent:
                computed = self._effective_offers_free(conn, parent_agent, ts)
                standby_total = sum(computed.values()) if computed is not None else None
                self._follow_subagents(conn, parent_agent, slot_level, 1, standby_total=standby_total)

            # Initialize cursors for each joined topic
            for slug in canon_topics:
                cur = conn.execute(
                    "SELECT * FROM cursors WHERE agent = ? AND topic = ?", (agent_key, slug)
                ).fetchone()
                if cur is None:
                    max_seq = (
                        conn.execute(
                            "SELECT COALESCE(MAX(seq), 0) FROM messages WHERE topic = ?", (slug,)
                        ).fetchone()[0]
                        if from_now
                        else 0
                    )
                    conn.execute(
                        "INSERT INTO cursors(agent, topic, last_seq, last_fyi_seq, updated_at) VALUES (?, ?, ?, ?, ?)",
                        (agent_key, slug, max_seq, max_seq, ts),
                    )
                elif from_now:
                    max_seq = conn.execute(
                        "SELECT COALESCE(MAX(seq), 0) FROM messages WHERE topic = ?", (slug,)
                    ).fetchone()[0]
                    conn.execute(
                        "UPDATE cursors SET last_seq = ?, last_fyi_seq = ?, updated_at = ? WHERE agent = ? AND topic = ?",
                        (max_seq, max_seq, ts, agent_key, slug),
                    )

            row = dict(
                conn.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            )
            row["topics"] = json.loads(row["topics_json"])
            return row

    def leave_session(
        self,
        *,
        session_id: str | None = None,
        agent: str | None = None,
        done_status: str | None = None,
        tasks: str | None = None,
        notify_parent: bool = True,
    ) -> dict[str, Any]:
        """Leave a session. A sub-agent's session is deleted; a member's ends (see `_finish`):
        `done_status` retires it (state `done`), else it is left (state `retired`) for a restart.
        `left` is False when there was no such session to end.

        Open tasks: a member retires only once it owns none, its sub-agents' included, unless
        `tasks` hands them all on: `backlog`, or the name of a member of their teams (mailed the
        list, once per team). A sub-agent's go to its parent unless `tasks` says otherwise, named
        in one passive notice to the parent (`_hand_to_parent`; `notify_parent=False`: the caller
        tells the parent itself, as the monitor does). The result's `tasks` lists the tasks moved
        and `tasks_to` where (None: the backlog)."""
        ts = now_ts()
        state = "done" if done_status is not None else "retired"
        status_str = f"[DONE] {flatten_one_line(done_status)}" if done_status is not None else ""
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            if session_id:
                row = conn.execute(
                    "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
                if not row:
                    return {"left": False}
                agent_key, agent_disp, sub = row["agent"], row["agent_disp"], row["parent_agent"] is not None
                rows = [row]
            elif agent:
                agent_key, agent_disp = validate_agent(agent)
                sub = "." in agent_key
                rows = conn.execute(
                    "SELECT * FROM sessions WHERE agent = ?" + ("" if sub else " AND state = 'active'"), (agent_key,)
                ).fetchall()
            else:
                raise UsageError("session_id or agent required")
            res: dict[str, Any] = {"left": bool(rows), "agent": agent_disp, "state": "removed" if sub else state}
            if session_id:
                res["session_id"] = session_id
            if tasks is not None and not sub and done_status is None:
                raise UsageError("--tasks goes with retiring (`msg retire` or `msg leave --done`)")
            moved: list[dict[str, Any]] = []
            to: tuple[str, str] | None = None
            if rows and (sub or done_status is not None):
                # A sub-agent's own tasks; a retiring member's and its sub-agents' (they end with it).
                open_rows = self._open_tasks(conn, agent_key, subagents=not sub)
                if tasks is not None:
                    to = self._task_target(conn, tasks, agent_key, open_rows)
                    moved = self._hand_on(conn, open_rows, to=to, actor=agent_disp,
                                          reason=f"{agent_disp} {'retired' if done_status is not None else 'left'}",
                                          ts=ts, reset=True)
                elif sub:
                    to = (str(agent_key).split(".", 1)[0], agent_disp.split(".", 1)[0])
                elif open_rows:
                    raise UsageError(self._tasks_refusal(agent_disp, agent_key, open_rows))
            if sub:
                moved += self._drop_sessions(conn, "session_id = ?" if session_id else "agent = ?",
                                             (session_id or agent_key,), status=status_str or "[LEFT]", ts=ts,
                                             notify=notify_parent)
            else:
                for row in rows:
                    self._finish(conn, row, state=state, status=status_str, ts=ts)
                if not session_id:
                    conn.execute("DELETE FROM listeners WHERE agent = ?", (agent_key,))  # also those without a session
                    conn.execute("DELETE FROM listener_waiters WHERE agent = ?", (agent_key,))
        if moved:
            res["tasks"] = moved
            res["tasks_to"] = to[1] if to else None
            if to and tasks is not None and tasks.strip().lower() != "backlog":
                res["over_limit"] = self.wip_over_limit(agent=to[1], topics=sorted({t["topic"] for t in moved}))
                res["message_ids"] = self._mail_handed_on(
                    moved, sender=agent_disp, to=to[1], why="retired" if done_status is not None else "left")
        return res

    # Open task states, as SQL placeholders and parameters.
    _OPEN_SQL = ",".join("?" for _ in OPEN_TASK_STATES)

    @staticmethod
    def _open_tasks(conn: sqlite3.Connection, agent_key: str, *, subagents: bool) -> list[sqlite3.Row]:
        """The open tasks of `agent_key`, with `subagents` also those of its sub-agents' names."""
        where, params = "owner = ?", [agent_key]
        if subagents:
            where += " OR substr(owner, 1, ?) = ?"
            params += [len(agent_key) + 1, agent_key + "."]
        return conn.execute(
            f"SELECT * FROM tasks WHERE state IN ({SessionsMixin._OPEN_SQL}) AND ({where}) ORDER BY id",
            (*OPEN_TASK_STATES, *params),
        ).fetchall()

    @staticmethod
    def _tasks_refusal(agent_disp: str, agent_key: str, rows: list[sqlite3.Row]) -> str:
        """The one-line refusal of a member that would retire while owning open tasks `rows`."""
        listing = ", ".join(
            f"#{r['id']} {r['state']}" + (f" ({r['owner_disp']})" if r["owner"] != agent_key else "") for r in rows[:12]
        ) + (f" and {len(rows) - 12} more" if len(rows) > 12 else "")
        return (f"{agent_disp} still owns open tasks: {listing}; close or hand on each (`msg task update <id> "
                f"--state done|cancelled` or `--owner NAME`), or retire with `msg retire --tasks backlog|<Member> \"outcome\"`")

    def _task_target(
        self, conn: sqlite3.Connection, to: str, leaver_key: str, rows: list[sqlite3.Row],
    ) -> tuple[str, str] | None:
        """Where `--tasks` hands tasks `rows` of `leaver_key` on: None for `backlog`, else an
        active member (not a sub-agent, not the leaver) joined to each of their teams."""
        if to.strip().lower() == "backlog":
            return None
        key, disp = validate_agent(to)
        if "." in key:
            raise UsageError(f"{disp} is a sub-agent: hand tasks to a member")
        if key == leaver_key:
            raise UsageError(f"{disp} cannot hand its tasks to itself: name another member, or the backlog")
        for topic in sorted({r["topic"] for r in rows}):
            if not self._joined(conn, key, topic):
                raise UsageError(f"{disp} is not an active member of {topic}, where tasks are to be handed on")
        row = conn.execute(
            "SELECT agent_disp FROM sessions WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
            "ORDER BY heartbeat_at DESC LIMIT 1", (key,),
        ).fetchone()
        if not row:
            raise UsageError(f"{disp} is not an active member")
        return key, row["agent_disp"]

    @staticmethod
    def _hand_on(
        conn: sqlite3.Connection, rows: list[sqlite3.Row], *, to: tuple[str, str] | None, actor: str, reason: str,
        ts: float, reset: bool,
    ) -> list[dict[str, Any]]:
        """Move open tasks `rows` to member `to` (key, display name), keeping their state, or with
        `to` None to the backlog (no owner, state `backlog`); each gets an event naming `reason`.
        An unacked task's ACK deadline starts again for its new owner, as long as it was.
        With `reset`, the new owner was given work (`_reset_capacity`). Returns the tasks moved."""
        out: list[dict[str, Any]] = []
        for t in rows:
            was = t["owner_disp"] or "-"
            if to is None:
                conn.execute(
                    "UPDATE tasks SET owner = '', owner_disp = '', state = 'backlog', ack_due_at = NULL, updated_at = ? "
                    "WHERE id = ?", (ts, t["id"]))
                change = f"owner {was} -> backlog, state {t['state']} -> backlog ({reason})"
            else:
                due = t["ack_due_at"]
                if t["state"] == "assigned" and due is not None:
                    due = ts + (due - TasksMixin._assigned_at(conn, t))
                conn.execute("UPDATE tasks SET owner = ?, owner_disp = ?, ack_due_at = ?, updated_at = ? WHERE id = ?",
                             (to[0], to[1], due, ts, t["id"]))
                change = f"owner {was} -> {to[1]} ({reason})"
            conn.execute("UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                         (ts, f"ack_overdue:task:{int(t['id'])}"))
            TasksMixin._task_event(conn, int(t["id"]), actor, change)
            out.append({"id": int(t["id"]), "topic": t["topic"], "title": t["title"], "priority": t["priority"],
                        "state": "backlog" if to is None else t["state"], "was": was})
        if out and to is not None and reset:
            SessionsMixin._reset_capacity(conn, to[0], ts)
        return out

    def _mail_handed_on(self, tasks: list[dict[str, Any]], *, sender: str, to: str, why: str) -> list[int]:
        """Tell member `to` once per team which of `tasks` are now its own."""
        ids: list[int] = []
        for topic in sorted({t["topic"] for t in tasks}):
            mine = [t for t in tasks if t["topic"] == topic]
            lines = [f"{sender} {why}: {len(mine)} open task{'s' if len(mine) != 1 else ''} now yours. Take each on, "
                     f"or hand it on (`msg task update <id> --owner NAME` or `--state backlog`)."]
            lines += [f"- #{t['id']} [{t['state']} {t['priority']}] {t['title']}" for t in mine]
            sent = self.record_message(topic=topic, sender=sender, to=[to], kind="handover",
                                       subject=f"{len(mine)} tasks of {sender} are yours", body="\n".join(lines))
            ids.append(int(sent["id"]))
        return ids

    def hand_on_tasks(self, *, agent: str, to: str, actor: str, reason: str) -> dict[str, Any]:
        """Move the open tasks of `agent` and of its sub-agents to `to` (`backlog`, or a member of
        their teams), each with an event naming `reason`; the new owner is not mailed (the caller
        tells it). Returns `tasks` (moved), `to` (None: the backlog) and `over_limit` (see
        `wip_over_limit`)."""
        agent_key, _ = validate_agent(agent)
        actor_disp = validate_agent(actor)[1]
        ts = now_ts()
        with self._tx(write=True) as conn:
            rows = self._open_tasks(conn, agent_key, subagents="." not in agent_key)
            target = self._task_target(conn, to, agent_key, rows)
            moved = self._hand_on(conn, rows, to=target, actor=actor_disp, reason=flatten_one_line(reason), ts=ts,
                                  reset=True)
        over = self.wip_over_limit(agent=target[1], topics=sorted({t["topic"] for t in moved})) if target and moved else []
        return {"tasks": moved, "to": target[1] if target else None, "over_limit": over}

    @staticmethod
    def _finish(conn: sqlite3.Connection, row: sqlite3.Row, *, state: str, status: str, ts: float) -> None:
        """End member session `row` (state `done`: retired, or `retired`: left), however it ends
        (`msg leave`, `msg retire`, a `[DONE]` status): its sub-agents leave with it, its listeners
        and Stop-hook state go, and its open alerts about being absent or idle resolve. Retiring
        also removes the PR watches of the member and its sub-agents: nobody reads their mail any
        more. A plain leave keeps them for the session that rejoins (a restart)."""
        SessionsMixin._drop_sessions(conn, "parent_agent = ?", (row["agent"],), status="[LEFT]", ts=ts, notify=False)
        conn.execute(
            """
            UPDATE sessions
            SET state = ?, retired_at = ?, heartbeat_at = ?, wait_deliveries = 0,
                status = CASE WHEN ? != '' THEN ? ELSE status END,
                status_at = CASE WHEN ? != '' THEN ? ELSE status_at END
            WHERE session_id = ?
            """,
            (state, ts, ts, status, status, status, ts, row["session_id"]),
        )
        SessionsMixin._record_status(conn, session_id=row["session_id"], agent_key=row["agent"], agent_disp=row["agent_disp"],
                                  topics_json=row["topics_json"], status=status or "[LEFT]", ts=ts)
        conn.execute("DELETE FROM listeners WHERE session_id = ?", (row["session_id"],))
        conn.execute("DELETE FROM listener_waiters WHERE session_id = ?", (row["session_id"],))
        conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", (row["session_id"],))
        conn.execute(
            f"UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND agent = ? "
            f"AND kind IN ({','.join('?' for _ in ABSENCE_ALERTS)})",
            (ts, row["agent"], *ABSENCE_ALERTS),
        )
        if state == "done":
            SessionsMixin._drop_member_records(conn, row["agent"])

    @staticmethod
    def _drop_member_records(conn: sqlite3.Connection, agent_key: str) -> None:
        """Remove what is kept for a member only until it retires: its and its sub-agents' PR and
        run watches, and its list of Markdown files."""
        for table in ("pr_watches", "run_watches"):
            conn.execute(f"DELETE FROM {table} WHERE agent = ? OR agent LIKE ? || '.%'", (agent_key, agent_key))
        conn.execute("DELETE FROM member_md_files WHERE root_agent_key = ?", (agent_key,))

    @staticmethod
    def _record_status(
        conn: sqlite3.Connection, *, session_id: str | None, agent_key: str, agent_disp: str, topics_json: str | None,
        status: str, ts: float, free: dict[int, int] | None = None,
    ) -> None:
        """Add a status change to `status_history` (`free`: the free slots by level declared with
        it) and drop what is older than STATUS_HISTORY_KEEP_S (an index range: cheap when there is
        nothing to drop)."""
        conn.execute(
            "INSERT INTO status_history(session_id, agent, agent_disp, topics_json, at, status, free, free_levels) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (session_id, agent_key, agent_disp, topics_json or "[]", ts, status,
             sum(free.values()) if free is not None else None, free_json(free) if free is not None else None),
        )
        conn.execute("DELETE FROM status_history WHERE at < ?", (ts - STATUS_HISTORY_KEEP_S,))

    def _apply_status(
        self, conn: sqlite3.Connection, *, agent_key: str, session_id: str | None, status: str, ts: float,
        touch_turn: bool = True, free: dict[int, int] | None = None,
    ) -> tuple[str, int]:
        """Set the status of session `session_id` (which may revive it: the session itself speaks),
        else of `agent_key`'s active sessions, and record it (`free`: the capacity declared with it).
        A `[DONE] ...` status retires them (`_finish`); like `leave_session`, a member owning open
        tasks is refused, and a sub-agent's go to its parent. Returns the new state and how many
        sessions it set."""
        state = "done" if status.upper().startswith("[DONE]") else "active"
        if session_id:
            rows = conn.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM sessions WHERE agent = ? AND state = 'active'", (agent_key,)).fetchall()
        for row in rows:
            if state == "done":
                sub = row["parent_agent"] is not None
                open_rows = self._open_tasks(conn, row["agent"], subagents=not sub)
                if open_rows and not sub:
                    raise UsageError(self._tasks_refusal(row["agent_disp"], row["agent"], open_rows))
                if sub:
                    self._hand_to_parent(conn, row, open_rows, why="retired", ts=ts)
                else:
                    self._finish(conn, row, state="done", status=status, ts=ts)
                    conn.execute("UPDATE sessions SET last_turn_at = CASE WHEN ? THEN ? ELSE last_turn_at END WHERE session_id = ?",
                                 (1 if touch_turn else 0, ts, row["session_id"]))
                    continue
            conn.execute(
                """
                UPDATE sessions
                SET status = ?, status_at = ?, state = ?, heartbeat_at = ?, wait_deliveries = 0,
                    last_turn_at = CASE WHEN ? THEN ? ELSE last_turn_at END,
                    retired_at = CASE WHEN ? = 'done' THEN ? ELSE NULL END
                WHERE session_id = ?
                """,
                (status, ts, state, ts, 1 if touch_turn else 0, ts, state, ts, row["session_id"]),
            )
            self._record_status(conn, session_id=row["session_id"], agent_key=row["agent"], agent_disp=row["agent_disp"],
                                topics_json=row["topics_json"], status=status, ts=ts, free=free)
            if row["parent_agent"] is not None and (row["state"] == "active") != (state == "active"):
                # A sub-agent's finish returns its slot; a finished one that speaks again takes one.
                computed = self._effective_offers_free(conn, row["parent_agent"], ts)
                standby_total = sum(computed.values()) if computed is not None else None
                self._follow_subagents(
                    conn, row["parent_agent"], row["slot_level"], 1 if state == "active" else -1,
                    standby_total=standby_total,
                )
        return state, len(rows)

    @staticmethod
    def _hand_to_parent(
        conn: sqlite3.Connection, sub: sqlite3.Row, rows: list[sqlite3.Row], *, why: str, ts: float, notify: bool = True,
    ) -> list[dict[str, Any]]:
        """Sub-agent `sub` ended (`why`: retired or left): its open tasks `rows` go to its parent,
        each with an event, and with `notify` the parent gets one passive notice (fyi: it wakes no
        one) naming them, so it closes what is finished and its WIP count stays true. Returns the
        tasks moved."""
        parent = (sub["parent_agent"], sub["agent_disp"].split(".", 1)[0])
        moved = SessionsMixin._hand_on(conn, rows, to=parent, actor=sub["agent_disp"],
                                    reason=f"{sub['agent_disp']} {why}", ts=ts, reset=False)
        if moved and notify:
            prow = conn.execute(
                "SELECT agent_disp, topics_json FROM sessions WHERE agent = ? AND parent_agent IS NULL "
                "ORDER BY state = 'active' DESC, heartbeat_at DESC LIMIT 1", (parent[0],),
            ).fetchone()
            joined = json.loads(prow["topics_json"] or "[]") if prow else []
            teams = [t["topic"] for t in moved]
            topic = next((t for t in teams if t in joined), teams[0])
            several = len(set(teams)) > 1
            n = len(moved)
            lines = [f"{sub['agent_disp']} {why}: {n} open task{'s' if n != 1 else ''} now yours. Close each that is "
                     f"finished (`msg task update <id> --state done`), or take it on or hand it on."]
            lines += [f"- #{t['id']} [{t['state']} {t['priority']}] {t['title']}" + (f" ({t['topic']})" if several else "")
                      for t in moved]
            SessionsMixin._post_notice(conn, topic=topic, sender=sub["agent_disp"],
                                    to=(parent[0], prow["agent_disp"] if prow else parent[1]), kind="handover",
                                    subject=f"{n} open task{'s' if n != 1 else ''} of {sub['agent_disp']} {'are' if n != 1 else 'is'} yours",
                                    body="\n".join(lines), ts=ts)
        return moved

    @staticmethod
    def _post_notice(
        conn: sqlite3.Connection, *, topic: str, sender: str, to: tuple[str, str], kind: str, subject: str, body: str,
        ts: float,
    ) -> int:
        """Record a passive notice (priority fyi: it wakes no one) from `sender` to one member `to`
        (key, display name) in team `topic`, inside the transaction of the change it reports, so the
        change and its notice commit together. Returns the message id."""
        sender_key, sender_disp = validate_agent(sender)
        seq = conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE topic = ?", (topic,)).fetchone()[0]
        cur = conn.execute(
            "INSERT INTO messages(topic, seq, sender, sender_disp, kind, priority, subject, body, reply_to, thread_id, "
            "task_id, job_id, broadcast, created_at, origin_topic) "
            "VALUES (?, ?, ?, ?, ?, 'fyi', ?, ?, NULL, 0, NULL, NULL, 0, ?, NULL)",
            (topic, seq, sender_key, sender_disp, validate_kind(kind), flatten_one_line(subject), body.rstrip(), ts),
        )
        msg_id = int(cur.lastrowid)
        conn.execute("UPDATE messages SET thread_id = ? WHERE id = ?", (msg_id, msg_id))
        conn.execute(
            "INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, ?, ?, 'to')",
            (msg_id, to[0], to[1]),
        )
        return msg_id

    @staticmethod
    def _drop_sessions(
        conn: sqlite3.Connection, where: str, params: tuple[Any, ...], *, status: str, ts: float, notify: bool,
    ) -> list[dict[str, Any]]:
        """Delete sub-agent sessions matching `where` with their listeners and hook state, record
        their end (`status`) and give their open tasks to their parent (`_hand_to_parent`; with
        `notify`, named in a passive notice to it). Returns the tasks moved.

        Messages and read cursors stay, so history keeps its sender and a reused name
        resumes where it left off.
        """
        rows = conn.execute(
            f"SELECT session_id, agent, agent_disp, parent_agent, topics_json, state, slot_level FROM sessions "
            f"WHERE parent_agent IS NOT NULL AND {where}", params
        ).fetchall()
        moved: list[dict[str, Any]] = []
        ended: dict[tuple[str, int | None], int] = {}  # (parent, slot level) -> its live sub-agents that end here
        for r in rows:
            if r["state"] == "active":
                k = (r["parent_agent"], r["slot_level"])
                ended[k] = ended.get(k, 0) + 1
            SessionsMixin._record_status(conn, session_id=r["session_id"], agent_key=r["agent"], agent_disp=r["agent_disp"],
                                      topics_json=r["topics_json"], status=status, ts=ts)
            why = "retired" if status.upper().startswith("[DONE]") else "left"
            moved += SessionsMixin._hand_to_parent(conn, r, SessionsMixin._open_tasks(conn, r["agent"], subagents=False),
                                                why=why, ts=ts, notify=notify)
            conn.execute("DELETE FROM listeners WHERE session_id = ? OR agent = ?", (r["session_id"], r["agent"]))
            conn.execute("DELETE FROM listener_waiters WHERE session_id = ? OR agent = ?", (r["session_id"], r["agent"]))
            conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", (r["session_id"],))
            conn.execute("DELETE FROM sessions WHERE session_id = ?", (r["session_id"],))
        for (parent, level), n in ended.items():
            SessionsMixin._follow_subagents(conn, parent, level, -n)
        return moved

    @staticmethod
    def _with_proxies(conn: sqlite3.Connection, recips: list[tuple[str, str]]) -> list[tuple[str, str]]:
        """Add the parent of every proxied sub-agent recipient, with the same delivery."""
        out = list(recips)
        keys = {k for k, _ in recips}
        for key, _ in recips:
            if "." not in key:
                continue
            row = conn.execute(
                "SELECT s.parent_agent, p.agent_disp FROM sessions s "
                "JOIN sessions p ON p.agent = s.parent_agent AND p.parent_agent IS NULL "
                "WHERE s.agent = ? AND s.state = 'active' AND s.proxy = 1 "
                "ORDER BY p.heartbeat_at DESC LIMIT 1",
                (key,),
            ).fetchone()
            if row and row["parent_agent"] not in keys:
                keys.add(row["parent_agent"])
                out.append((row["parent_agent"], row["agent_disp"]))
        return out

    @staticmethod
    def _check_replaced(conn: sqlite3.Connection, session_id: str | None) -> None:
        if session_id and conn.execute(
            "SELECT 1 FROM replaced_sessions WHERE session_id = ?", (session_id,)
        ).fetchone():
            raise UsageError("this session was replaced by a new join under the same name")

    def get_session(self, session_id: str | None = None, *, agent: str | None = None, reject_replaced: bool = False) -> dict[str, Any] | None:
        """A session by id, or the freshest active session of `agent`."""
        with self._tx(write=False) as conn:
            if session_id:
                row = conn.execute(
                    "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
            elif agent:
                row = conn.execute(
                    "SELECT * FROM sessions WHERE agent = ? AND state = 'active' ORDER BY heartbeat_at DESC LIMIT 1",
                    (validate_agent(agent)[0],),
                ).fetchone()
            else:
                raise UsageError("session_id or agent required")
            if not row:
                if reject_replaced:
                    self._check_replaced(conn, session_id)
                return None
            d = dict(row)
            d["topics"] = json.loads(d["topics_json"] or "[]")
            return d

    def update_status(
        self,
        *,
        agent: str,
        status: str,
        session_id: str | None = None,
        topic: str | None = None,
        touch_turn: bool = True,
        free: dict[Any, int] | None = None,
    ) -> dict[str, Any]:
        """Set a status (see `_apply_status`). An agent without an active session gets a light
        session row, unless it has ended one: a finished member rejoins (`msg join`) instead.
        `free`: the member's free slots by level now, level -> count (see `_apply_free`)."""
        agent_key, agent_disp = validate_agent(agent)
        clean = flatten_one_line(status)
        if free is not None:
            free = self._clean_free(agent_key, free)
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            state, n = self._apply_status(conn, agent_key=agent_key, session_id=session_id, status=clean, ts=ts,
                                          touch_turn=touch_turn, free=free)
            applied_sid = session_id
            if n == 0 and session_id:
                applied_sid = None
                state, n = self._apply_status(conn, agent_key=agent_key, session_id=None, status=clean, ts=ts,
                                              touch_turn=touch_turn, free=free)
            if n == 0:
                if conn.execute("SELECT 1 FROM sessions WHERE agent = ?", (agent_key,)).fetchone():
                    raise UsageError(f"{agent_disp} has no active session; `msg join` to come back")
                sid = session_id or f"adhoc-{agent_key}-{uuid.uuid4().hex[:8]}"
                topics_list = [validate_topic(topic)[0]] if topic else []
                parent = agent_key.split(".", 1)[0] if "." in agent_key else None
                conn.execute(
                    """
                    INSERT INTO sessions(
                        session_id, agent, agent_disp, parent_agent, cli, role, topics_json,
                        host, pid, status, state, last_turn_at, heartbeat_at, retired_at, status_at
                    ) VALUES (?, ?, ?, ?, 'script', 'member', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (sid, agent_key, agent_disp, parent, json.dumps(topics_list), host_name(), os.getpid(),
                     clean, state, ts, ts, ts if state == "done" else None, ts),
                )
                self._record_status(conn, session_id=sid, agent_key=agent_key, agent_disp=agent_disp,
                                    topics_json=json.dumps(topics_list), status=clean, ts=ts, free=free)
                applied_sid = sid
            res: dict[str, Any] = {"agent": agent_disp, "status": clean, "state": state, "updated_at": ts}
            if free is not None and state == "active":
                res["standby"], own = self._apply_free(conn, agent_key=agent_key, session_id=applied_sid, free=free, ts=ts)
                res["free"] = format_free(own or free)
                res["own_slot"] = bool(own)
            return res

    def _clean_free(self, agent_key: str, free: Any) -> dict[int, int]:
        """Declared free slots as level -> count (`levels.normalize_free`; 0: none), at levels of
        the table; a sub-agent declares none (its parent does)."""
        if free == 0 and not isinstance(free, bool):
            free = {}
        if not isinstance(free, dict):
            raise UsageError("free slots are declared by level: --free L6=1 (several: L7=1,L6=2; none: 0)")
        out = normalize_free(free)
        known = self.config.levels.levels()
        if bad := [lv for lv in out if lv not in known]:
            raise UsageError(f"L{bad[0]} is no level: the levels are {', '.join(f'L{lv}' for lv in known)}")
        if "." in agent_key:
            raise UsageError(f"a sub-agent's free slots are its parent's to declare ({agent_key.split('.', 1)[0]})")
        return out

    def declare_free(self, *, agent: str, free: dict[Any, int], session_id: str | None = None) -> dict[str, Any]:
        """Record the member's free slots by level (level -> count) without changing its status
        (`msg wait --free`); see `_apply_free`."""
        agent_key, agent_disp = validate_agent(agent)
        free = self._clean_free(agent_key, free)
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            sid = session_id if session_id and conn.execute(
                "SELECT 1 FROM sessions WHERE session_id = ? AND state = 'active'", (session_id,)).fetchone() else None
            standby, own = self._apply_free(conn, agent_key=agent_key, session_id=sid, free=free, ts=ts)
        return {"agent": agent_disp, "free": format_free(own or free), "standby": standby, "own_slot": bool(own)}

    # A new total of free slots, and the standby rule with it: a manager's standby (`set_standby`)
    # holds while the member has no more free slots than its standby total (offers total, or
    # declared limits' total); it ends when the member exceeds it (or when a task owned by the
    # member itself closes, `_end_standby`). Its three standby parameters are all the
    # checked total (`_set_free_params`).
    _SET_FREE_SQL = (
        "free_slots = ?, "
        "standby_at = CASE WHEN ? > COALESCE(standby_free, -1) THEN NULL ELSE standby_at END, "
        "standby_by = CASE WHEN ? > COALESCE(standby_free, -1) THEN NULL ELSE standby_by END, "
        "standby_free = CASE WHEN ? > COALESCE(standby_free, -1) THEN NULL ELSE standby_free END"
    )

    @staticmethod
    def _set_free_params(free: int, standby_total: int | None = None) -> tuple[int, ...]:
        check = free if standby_total is None else standby_total
        return (free, check, check, check)

    def _offers_total(self, conn: sqlite3.Connection, agent_key: str) -> int | None:
        """Total offered slots for `agent_key`, or None when no offers are recorded."""
        row = conn.execute(
            "SELECT offers FROM managed_members WHERE LOWER(name) = ? AND offers IS NOT NULL "
            "ORDER BY COALESCE(offers_updated_at, created_at) DESC LIMIT 1",
            (agent_key,),
        ).fetchone()
        if not row:
            return None
        parsed_off = load_offers(row["offers"])
        return None if parsed_off is None else sum(parsed_off.values())

    def _effective_offers_free(self, conn: sqlite3.Connection, agent_key: str, ts: float) -> dict[int, int] | None:
        """For a member with recorded `offers`, compute its free slots by level from `offers`
        minus live sub-agents (matching `who()`). Returns None when no offers are recorded."""
        row = conn.execute(
            "SELECT offers FROM managed_members WHERE LOWER(name) = ? AND offers IS NOT NULL "
            "ORDER BY COALESCE(offers_updated_at, created_at) DESC LIMIT 1",
            (agent_key,),
        ).fetchone()
        if not row:
            return None
        parsed_off = load_offers(row["offers"])
        if parsed_off is None:
            return None
        models = [
            r["model"] for r in conn.execute(
                "SELECT model FROM sessions WHERE parent_agent = ? AND state = 'active' AND heartbeat_at >= ?",
                (agent_key, ts - LIVE_SUBAGENT_S),
            ).fetchall()
        ]
        return computed_free_from_offers(self.config.levels, parsed_off, models)

    @staticmethod
    def _work_in_hand(conn: sqlite3.Connection, ts: float, agent_key: str | None = None) -> dict[str, set[str]]:
        """What decides whether a member's own slot is free (`_own_slot`), as sets of member keys
        (only `agent_key` when given): `parents` have a live sub-agent, `given` a task assigned and
        not yet accepted, `working` one acked or in progress, `waits` a queued or running job or a
        watched PR or workflow run of their own, `full` as many tasks as their WIP limit allows."""
        def keys(sql: str, col: str, *params: Any) -> set[str]:
            if agent_key is not None:
                sql, params = f"{sql} AND {col} = ?", (*params, agent_key)
            return {str(r[0]) for r in conn.execute(sql, params).fetchall()}

        wip = ",".join("?" for _ in WIP_STATES)
        return {
            "parents": keys("SELECT DISTINCT parent_agent FROM sessions WHERE parent_agent IS NOT NULL "
                            "AND state = 'active' AND heartbeat_at >= ?", "parent_agent", ts - LIVE_SUBAGENT_S),
            "given": keys("SELECT DISTINCT owner FROM tasks WHERE state = 'assigned'", "owner"),
            "working": keys(f"SELECT DISTINCT owner FROM tasks WHERE state IN ({wip})", "owner", *WIP_STATES),
            "waits": keys("SELECT DISTINCT LOWER(who) FROM jobs WHERE state IN ('queued', 'running')", "LOWER(who)")
            | keys("SELECT DISTINCT agent FROM pr_watches WHERE 1", "agent")
            | keys("SELECT DISTINCT agent FROM run_watches WHERE 1", "agent"),
            "full": keys("SELECT DISTINCT l.agent FROM wip_limits l WHERE l.wip_limit <= (SELECT COUNT(*) FROM tasks t "
                         f"WHERE t.owner = l.agent AND t.topic = l.topic AND t.state IN ({wip}))", "l.agent", *WIP_STATES),
        }

    def _own_slot(self, session: dict[str, Any], work: dict[str, set[str]]) -> dict[int, int]:
        """The own slot of a member that works alone, `{its level: 1}`, when it is free, else `{}`.
        Free: its role does assigned work (OWN_SLOT_ROLES), it has no live sub-agent and no task
        assigned, acked or in progress. A blocked task does not hold the slot; nor does one in
        progress while the member's status says it waits and a job or watch of its own is open,
        within its WIP limit. A member that is down, or whose level is unknown, offers none."""
        key = session["agent"]
        if (session.get("parent_agent") or "." in key or session.get("state") != "active" or session.get("down_cause")
                or (session.get("role") or "member") not in OWN_SLOT_ROLES
                or key in work["parents"] or key in work["given"] or key in work["full"]):
            return {}
        if key in work["working"] and not (
                key in work["waits"] and WAITING_STATUS_RE.match(str(session.get("status") or ""))):
            return {}
        level = session_level(self.config.levels, session)
        return {} if level is None else {level: 1}

    def _own_slot_now(self, conn: sqlite3.Connection, agent_key: str, ts: float,
                      session_id: str | None = None) -> dict[int, int]:
        """`_own_slot` of one member: of session `session_id`, else of its newest active one."""
        row = conn.execute(
            "SELECT * FROM sessions WHERE agent = ? AND state = 'active' AND (? IS NULL OR session_id = ?) "
            "ORDER BY joined_at DESC, rowid DESC LIMIT 1", (agent_key, session_id, session_id)).fetchone()
        return self._own_slot(dict(row), self._work_in_hand(conn, ts, agent_key)) if row else {}

    def _apply_free(self, conn: sqlite3.Connection, *, agent_key: str, session_id: str | None, free: dict[int, int],
                    ts: float) -> tuple[bool, dict[int, int]]:
        """Record that the member has the free slots `free` (level -> count) now, with the standby
        rule on their total (`_SET_FREE_SQL`). For a member with recorded `offers`, the standby rule
        compares against its offers-computed total rather than the manual declaration so re-arming
        `msg wait --free` does not undo standby. The declaration also fixes the member's slot limits:
        at each level its free slots plus its live sub-agents there now, which sub-agents that end
        return their slots up to (`_follow_subagents`). A member that works alone and declares none
        while its own slot is free offers that slot all the same (`_own_slot`): the roster shows it
        and the standby rule counts it. Returns whether the member is still on standby, and that
        slot (`{}` when it does not apply)."""
        where, params = ("session_id = ?", (session_id,)) if session_id else ("agent = ? AND state = 'active'", (agent_key,))
        live = SessionsMixin._live_subagents(conn, agent_key)
        limits = {lv: free.get(lv, 0) + live.get(lv, 0) for lv in {*free, *live}}
        computed = self._effective_offers_free(conn, agent_key, ts)
        own = {} if (free if computed is None else computed) else self._own_slot_now(conn, agent_key, ts, session_id)
        standby_total = sum(own.values()) if own else sum(computed.values()) if computed is not None else None
        conn.execute(
            f"UPDATE sessions SET {SessionsMixin._SET_FREE_SQL}, free_levels = ?, free_at = ?, slot_limits = ? "
            f"WHERE parent_agent IS NULL AND {where}",
            (*SessionsMixin._set_free_params(sum(free.values()), standby_total), free_json(free), ts, free_json(limits), *params),
        )
        row = conn.execute(f"SELECT MAX(standby_at IS NOT NULL) FROM sessions WHERE parent_agent IS NULL AND {where}",
                           params).fetchone()
        return bool(row and row[0]), own

    @staticmethod
    def _live_subagents(conn: sqlite3.Connection, parent_key: str) -> dict[int, int]:
        """How many sub-agents (`<parent>.<name>`) of member `parent_key` are registered and active,
        by the level of the slot each took (those without a level hold none): a range of the
        `(agent, state)` index."""
        return {int(r[0]): int(r[1]) for r in conn.execute(
            "SELECT slot_level, COUNT(*) FROM sessions WHERE agent > ? AND agent < ? AND state = 'active' "
            "AND slot_level IS NOT NULL GROUP BY slot_level",
            (parent_key + ".", parent_key + "/"),
        ).fetchall()}

    @staticmethod
    def _wip_room(conn: sqlite3.Connection, agent_key: str, topics: list[str]) -> int | None:
        """How many more tasks member `agent_key` may work on before its work-in-progress limit
        (`set_wip_limit`) in the tightest of its teams `topics` that has one; None: no limit."""
        room: int | None = None
        for topic in topics:
            row = conn.execute("SELECT wip_limit FROM wip_limits WHERE topic = ? AND agent = ?",
                               (topic, agent_key)).fetchone()
            if row:
                left = max(0, int(row["wip_limit"]) - SessionsMixin._task_count(conn, topic, agent_key, WIP_STATES))
                room = left if room is None else min(room, left)
        return room

    @staticmethod
    def _follow_subagents(
        conn: sqlite3.Connection, parent_key: str, level: int | None, delta: int, *,
        standby_total: int | None = None,
    ) -> None:
        """Member `parent_key` has `delta` more live sub-agents at slot level `level` (fewer when
        negative): its free slots at that level follow. A sub-agent that joins takes a slot (not
        below 0); one that ends (retires, leaves, removed by its hook or the monitor) returns its
        slot, capped by the slot limit at its level of the member's last declaration less the
        sub-agents still live there, and by the room its WIP limit leaves where one is set: the
        WIP limit counts tasks, not levels, so it caps the member's free slots in total. A return
        never lowers the count; a sub-agent without a level holds no slot. A member that never
        declared counts its state before the first change as its declaration. The standby rule
        holds as for a declaration (comparing against `standby_total` when the member has recorded
        `offers`, so a sub-agent joining does not wipe standby while offers still leave free slots),
        so a returned slot is the monitor's spare capacity again (`member_capacity`). Architects
        declare no free slots: theirs do not change."""
        if not delta or level is None:
            return
        rows = conn.execute(
            "SELECT session_id, role, topics_json, free_levels, slot_limits FROM sessions "
            "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL", (parent_key,),
        ).fetchall()
        if not rows:
            return
        live = SessionsMixin._live_subagents(conn, parent_key)
        for row in rows:
            if (row["role"] or "member") in CAPACITY_EXEMPT_ROLES:
                continue
            free = load_free(row["free_levels"])
            if row["slot_limits"] is not None:
                limits = load_free(row["slot_limits"])
            else:
                before = {**live, level: live.get(level, 0) - delta}
                limits = {lv: free.get(lv, 0) + before.get(lv, 0) for lv in {*free, *before}}
            have = free.get(level, 0)
            if delta > 0:
                new = max(0, have - delta)
            else:
                cap = limits.get(level, 0) - live.get(level, 0)
                room = SessionsMixin._wip_room(conn, parent_key, json.loads(row["topics_json"] or "[]"))
                if room is not None:
                    cap = min(cap, room - (sum(free.values()) - have))
                new = max(have, min(have - delta, cap))
            if new == have:  # the count stands, and with it any standby
                conn.execute("UPDATE sessions SET slot_limits = ? WHERE session_id = ?",
                             (free_json(limits), row["session_id"]))
                continue
            free[level] = new
            conn.execute(
                f"UPDATE sessions SET {SessionsMixin._SET_FREE_SQL}, free_levels = ?, slot_limits = ? WHERE session_id = ?",
                (*SessionsMixin._set_free_params(sum(free.values()), standby_total), free_json(free), free_json(limits), row["session_id"]),
            )

    @staticmethod
    def _reset_capacity(conn: sqlite3.Connection, agent_key: str, ts: float) -> None:
        """Work was assigned to `agent_key`: its declared spare capacity resets (it declares what
        is left once it has taken the work on) and its capacity alert resolves. Standby is kept
        until a task owned by the member itself closes (`_end_standby`)."""
        conn.execute(
            "UPDATE sessions SET free_slots = 0, free_levels = NULL, free_at = ? "
            "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL",
            (ts, agent_key),
        )
        conn.execute(
            "UPDATE alerts SET resolved_at = ? WHERE kind = 'member_capacity' AND agent = ? AND resolved_at IS NULL",
            (ts, agent_key),
        )

    @staticmethod
    def _end_standby(conn: sqlite3.Connection, agent_key: str, ts: float) -> None:
        """A task owned by `agent_key` closed (`done` or `cancelled`): if that top-level member
        was put on standby before `ts`, standby ends so its free slots alert again. A sub-agent's
        task closing never ends its parent's standby."""
        if not agent_key or "." in agent_key:
            return
        conn.execute(
            "UPDATE sessions SET standby_free = NULL, standby_at = NULL, standby_by = NULL "
            "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
            "AND standby_at IS NOT NULL AND standby_at <= ?",
            (agent_key, ts),
        )

    def _on_standby(self, conn: sqlite3.Connection, agent_key: str, ts: float) -> bool:
        """True if `agent_key` has an active top-level session currently on standby (matching `who()`)."""
        row = conn.execute(
            "SELECT * FROM sessions WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
            "ORDER BY joined_at DESC, rowid DESC LIMIT 1",
            (agent_key,),
        ).fetchone()
        if not row or row["standby_at"] is None:
            return False
        if row["standby_free"] is None:
            return True
        computed = self._effective_offers_free(conn, agent_key, ts)
        free_levels_val = computed if computed is not None else load_free(row["free_levels"])
        own_slot = self._own_slot(dict(row), self._work_in_hand(conn, ts, agent_key)) if not free_levels_val else {}
        if computed is not None or own_slot:
            total = sum((free_levels_val or own_slot).values())
            return total <= int(row["standby_free"])
        return True

    def set_session_down(
        self, *, session_id: str, cause: str | None, until: float | None = None, at: float | None = None,
    ) -> None:
        """Record the failure the session stopped on (`cause`, a fixed label; `until`: when it
        resets, if known; `at`: when it happened), or that it has none (`cause=None`)."""
        with self._tx(write=True) as conn:
            conn.execute(
                "UPDATE sessions SET down_cause = ?, down_until = ?, down_at = ? WHERE session_id = ?",
                (flatten_one_line(cause)[:80] if cause else None, until if cause else None, at if cause else None,
                 session_id),
            )

    def set_standby(self, *, agent: str, by: str) -> dict[str, Any]:
        """A manager (`by`) has no work for member `agent` now: it stands by covering all of its
        slots (`standby_free` is the offers total, or without offers its declared `slot_limits`
        total). Its `member_capacity` and `member_idle` alerts resolve, and neither is raised
        again until capacity exceeds `standby_free` or a task owned by the member itself closes
        (`_end_standby`)."""
        agent_key, agent_disp = validate_agent(agent)
        _, by_disp = validate_agent(by)
        if "." in agent_key:
            raise UsageError(f"{agent_disp} is a sub-agent: its parent ({agent_key.split('.', 1)[0]}) stands by")
        ts = now_ts()
        with self._tx(write=True) as conn:
            offers_total = self._offers_total(conn, agent_key)
            computed = self._effective_offers_free(conn, agent_key, ts)
            declared = conn.execute("SELECT MAX(free_slots) FROM sessions WHERE agent = ? AND state = 'active' "
                                    "AND parent_agent IS NULL", (agent_key,)).fetchone()[0]
            if not (declared if computed is None else computed):
                computed = self._own_slot_now(conn, agent_key, ts) or computed
            if computed is not None:
                own_total = sum(computed.values())
                standby_total = max(offers_total, own_total) if offers_total is not None else own_total
                n = conn.execute(
                    "UPDATE sessions SET standby_free = ?, standby_at = ?, standby_by = ? "
                    "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL",
                    (standby_total, ts, by_disp, agent_key),
                ).rowcount
                if not n:
                    raise UsageError(f"{agent_disp} has no active session")
                free_disp = format_free(computed)
            else:
                rows = conn.execute(
                    "SELECT session_id, free_slots, free_levels, slot_limits FROM sessions "
                    "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL",
                    (agent_key,),
                ).fetchall()
                if not rows:
                    raise UsageError(f"{agent_disp} has no active session")
                for r in rows:
                    if r["slot_limits"] is not None:
                        limits_total = max(sum(load_free(r["slot_limits"]).values()), int(r["free_slots"] or 0))
                    else:
                        limits_total = int(r["free_slots"] or 0)
                    conn.execute(
                        "UPDATE sessions SET standby_free = ?, standby_at = ?, standby_by = ? WHERE session_id = ?",
                        (limits_total, ts, by_disp, r["session_id"]),
                    )
                best = max(rows, key=lambda r: int(r["free_slots"] or 0))
                free_disp = format_free(load_free(best["free_levels"]))
            conn.execute(
                "UPDATE alerts SET resolved_at = ? WHERE kind IN ('member_capacity', 'member_idle') AND agent = ? "
                "AND resolved_at IS NULL",
                (ts, agent_key),
            )
        return {"agent": agent_disp, "free": free_disp, "standby_at": ts,
                "standby_by": by_disp}

    def touch_turn(
        self, *, session_id: str | None = None, agent: str | None = None, model: str | None = None,
        transcript: str | None = None, effort: str | None = None, cli_pid: int | None = None,
    ) -> None:
        """A turn ended: activity now; `model` is the one the session ran it on and `effort` its
        reasoning effort, `transcript` the path of its CLI's transcript, `cli_pid` its CLI's
        process, when known."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            if session_id:
                conn.execute(
                    "UPDATE sessions SET last_turn_at = ?, heartbeat_at = ?, model = COALESCE(?, model), "
                    "effort = COALESCE(?, effort), transcript_path = COALESCE(?, transcript_path), "
                    "cli_pid = COALESCE(?, cli_pid), wait_deliveries = 0 WHERE session_id = ?",
                    (ts, ts, model, clean_effort(effort), transcript, cli_pid, session_id),
                )
            elif agent:
                agent_key, _ = validate_agent(agent)
                conn.execute(
                    "UPDATE sessions SET last_turn_at = ?, heartbeat_at = ?, wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                    (ts, ts, agent_key),
                )

    def end_turn(self, *, session_id: str) -> None:
        """The Stop hook let a turn of the session end (it did not continue it): the member is
        between turns until its next one starts."""
        with self._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET turn_end_at = ? WHERE session_id = ?", (now_ts(), session_id))

    def cli_session(self, *, agent: str, cli: str) -> dict[str, Any] | None:
        """The newest top-level session of `agent` on CLI `cli`, in any state: the conversation a
        managed member's CLI resumes (`dasteam managed start`), with its process and host."""
        agent_key, _ = validate_agent(agent)
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT * FROM sessions WHERE agent = ? AND cli = ? AND parent_agent IS NULL "
                "ORDER BY last_turn_at DESC LIMIT 1", (agent_key, cli),
            ).fetchone()
            if row is None:
                return None
            d = dict(row)
            d["topics"] = json.loads(d["topics_json"] or "[]")
            return d

    def route_recipients(self, *, topic: str, agents: list[str], managers: bool = False) -> dict[str, Any]:
        """Who receives mail for `agents` in team `topic` now (`managers`: also the team's managers).

        A recipient with an active session keeps it (it reads its mail when back); one who is not
        there (see LIVE_STATES) is also represented: a sub-agent by its parent, a member by the
        team's managers. A sub-agent that is gone goes to its parent; a member who left (a restart)
        keeps it and is represented, one who retired goes to the managers; a name that never joined
        keeps it (like `msg send`). Managers are the live ones, else the active ones. Returns `to`
        (display names, deduplicated) and `live`: whether any of them is there."""
        roster = {r["agent_key"]: r for r in self.who(topic=topic, include_all=False)}
        live = {k for k, r in roster.items() if r["state"] in LIVE_STATES}
        mgrs = [k for k, r in roster.items() if r.get("role") == "manager" and not r.get("parent")]
        mgrs = [k for k in mgrs if k in live] or mgrs
        out: list[str] = []

        def add(key: str) -> None:
            if key not in out:
                out.append(key)

        def stand_in(key: str) -> None:
            parent = roster.get(key, {}).get("parent") or (key.split(".", 1)[0] if "." in key else None)
            if parent and parent in roster:
                add(parent)
                if parent in live:
                    return
            for m in mgrs:
                add(m)

        names = {k: r["agent"] for k, r in roster.items()}
        topic_slug = validate_topic(topic)[0]
        for a in agents:
            key, disp = validate_agent(a)
            if key in roster:
                add(key)
            elif "." not in key:
                with self._tx(write=False) as conn:
                    last = conn.execute(
                        "SELECT state FROM sessions WHERE agent = ? ORDER BY heartbeat_at DESC LIMIT 1", (key,)
                    ).fetchone()
                if last is None or last["state"] == "retired":
                    names.setdefault(key, disp)
                    add(key)
                    if last is None:
                        continue  # never joined: nobody to stand in for
            else:
                # A silent active sub-agent is hidden from `who(include_all=False)` but still has an
                # active session: keep its own mailbox (while `stand_in` below also adds its parent).
                with self._tx(write=False) as conn:
                    active = conn.execute(
                        "SELECT agent_disp, topics_json FROM sessions WHERE agent = ? AND state = 'active' "
                        "ORDER BY heartbeat_at DESC LIMIT 1",
                        (key,),
                    ).fetchone()
                if active is not None:
                    atopics = json.loads(active["topics_json"] or "[]")
                    if not atopics or topic_slug in atopics:
                        names.setdefault(key, active["agent_disp"])
                        add(key)
            if key not in live:
                stand_in(key)
        if managers:
            for m in mgrs:
                add(m)
        return {"to": [names[k] for k in out], "live": any(k in live for k in out)}

    @staticmethod
    def _joined(conn: sqlite3.Connection, agent_key: str, topic_slug: str) -> sqlite3.Row | None:
        """The active session (its `role`) of `agent_key` in team `topic_slug`, if it is joined."""
        return conn.execute(
            "SELECT s.role FROM sessions s, json_each(s.topics_json) t "
            "WHERE s.agent = ? AND s.state = 'active' AND t.value = ? ORDER BY s.heartbeat_at DESC LIMIT 1",
            (agent_key, topic_slug),
        ).fetchone()

    @staticmethod
    def _quiet_members(conn: sqlite3.Connection, topic_slug: str) -> dict[str, str]:
        """The low-traffic members of team `topic_slug` (key -> display name): those marked with
        `set_quiet`, and those joined as `architect`."""
        out = {r["agent"]: r["agent_disp"] for r in conn.execute(
            "SELECT agent, agent_disp FROM quiet_members WHERE topic = ?", (topic_slug,))}
        for r in conn.execute(
            "SELECT s.agent, s.agent_disp FROM sessions s, json_each(s.topics_json) t "
            "WHERE s.state = 'active' AND s.role = 'architect' AND s.parent_agent IS NULL AND t.value = ?",
            (topic_slug,),
        ):
            out.setdefault(r["agent"], r["agent_disp"])
        return out

    def set_quiet(self, *, topic: str, agent: str, by: str, quiet: bool = True) -> dict[str, Any]:
        """Mark member `agent` of team `topic` low-traffic (or, `quiet=False`, no longer): mail
        from the team's members reaches it only when it needs it (see `send_message`). Only a
        manager or architect of the team (`by`) sets it; the mark stays with the name. Returns
        `agent`, `topic`, `quiet` (in effect now) and `architect` (low-traffic by role)."""
        slug, _ = validate_topic(topic)
        key, disp = validate_agent(agent)
        by_key, by_disp = validate_agent(by)
        with self._tx(write=True) as conn:
            row = self._joined(conn, by_key, slug)
            if not row or row["role"] not in STAFFING_ROLES:
                raise UsageError(f"only a manager or architect of {slug} marks a member low-traffic")
            seen = conn.execute(
                "SELECT s.agent_disp FROM sessions s, json_each(s.topics_json) t WHERE s.agent = ? AND t.value = ? "
                "ORDER BY s.heartbeat_at DESC LIMIT 1",
                (key, slug),
            ).fetchone()
            if not seen:
                raise UsageError(f"{disp} never joined {slug}")
            disp = seen["agent_disp"]
            if quiet:
                conn.execute(
                    "INSERT OR REPLACE INTO quiet_members(topic, agent, agent_disp, set_by, set_at) VALUES (?, ?, ?, ?, ?)",
                    (slug, key, disp, by_disp, now_ts()),
                )
            else:
                conn.execute("DELETE FROM quiet_members WHERE topic = ? AND agent = ?", (slug, key))
            architect = bool(conn.execute(
                "SELECT 1 FROM sessions s, json_each(s.topics_json) t WHERE s.agent = ? AND s.state = 'active' "
                "AND s.role = 'architect' AND s.parent_agent IS NULL AND t.value = ?",
                (key, slug),
            ).fetchone())
        return {"agent": disp, "topic": slug, "quiet": quiet or architect, "architect": architect}

    def set_wip_limit(self, *, topic: str, agent: str, by: str, limit: int) -> dict[str, Any]:
        """Limit how many tasks member `agent` works on at once in team `topic` (WIP_STATES); 0
        removes the limit. Only a manager or architect of the team (`by`) sets it; it stays with
        the name. Returns `agent`, `topic`, `limit` (None: none) and `working` (its count now)."""
        slug, _ = validate_topic(topic)
        key, disp = validate_agent(agent)
        by_key, by_disp = validate_agent(by)
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            raise UsageError(f"limit must be a whole number, not {limit!r}") from None
        if limit < 0:
            raise UsageError("limit must be 0 (none) or more")
        with self._tx(write=True) as conn:
            row = self._joined(conn, by_key, slug)
            if not row or row["role"] not in STAFFING_ROLES:
                raise UsageError(f"only a manager or architect of {slug} sets a member's limit")
            seen = conn.execute(
                "SELECT s.agent_disp FROM sessions s, json_each(s.topics_json) t WHERE s.agent = ? AND t.value = ? "
                "ORDER BY s.heartbeat_at DESC LIMIT 1",
                (key, slug),
            ).fetchone()
            if not seen:
                raise UsageError(f"{disp} never joined {slug}")
            disp = seen["agent_disp"]
            if limit:
                conn.execute(
                    "INSERT OR REPLACE INTO wip_limits(topic, agent, agent_disp, wip_limit, set_by, set_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (slug, key, disp, limit, by_disp, now_ts()),
                )
            else:
                conn.execute("DELETE FROM wip_limits WHERE topic = ? AND agent = ?", (slug, key))
            working = self._task_count(conn, slug, key, WIP_STATES)
        return {"agent": disp, "topic": slug, "limit": limit or None, "working": working}

    @staticmethod
    def _task_count(conn: sqlite3.Connection, topic_slug: str, agent_key: str, states: tuple[str, ...]) -> int:
        return int(conn.execute(
            f"SELECT COUNT(*) FROM tasks WHERE topic = ? AND owner = ? AND state IN ({','.join('?' for _ in states)})",
            (topic_slug, agent_key, *states),
        ).fetchone()[0])

    @staticmethod
    def _over_limit(conn: sqlite3.Connection, topic_slug: str, agent_key: str) -> dict[str, Any] | None:
        """When member `agent_key` has more open tasks given to it in team `topic_slug` (assigned,
        acked, in progress) than its limit there: `agent`, `topic`, `open`, `limit`."""
        row = conn.execute("SELECT agent_disp, wip_limit FROM wip_limits WHERE topic = ? AND agent = ?",
                           (topic_slug, agent_key)).fetchone()
        if not row:
            return None
        n = SessionsMixin._task_count(conn, topic_slug, agent_key, ASSIGNED_WIP_STATES)
        if n <= int(row["wip_limit"]):
            return None
        return {"agent": row["agent_disp"], "topic": topic_slug, "open": n, "limit": int(row["wip_limit"])}

    def wip_over_limit(self, *, agent: str, topics: list[str]) -> list[dict[str, Any]]:
        """The teams among `topics` where member `agent` is over its limit (see `_over_limit`)."""
        key, _ = validate_agent(agent)
        with self._tx(write=False) as conn:
            return [o for t in topics if (o := self._over_limit(conn, validate_topic(t)[0], key))]

    def status_history(
        self, *, agent: str | None = None, topic: str | None = None, since_s: float | None = None, limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Status changes (see `_record_status`), oldest first, the newest `limit` of them: `at`,
        `agent` (display name), `session_id`, `topics`, `status`, `free` (the capacity declared
        with it, else None) and `prev_age_s`: how old the member's previous status was when this
        one replaced it (None for the first recorded). Filtered by `agent`, `topic` and the last
        `since_s` seconds."""
        clauses: list[str] = []
        params: list[Any] = []
        if agent:
            clauses.append("h.agent = ?")
            params.append(validate_agent(agent)[0])
        if topic:
            clauses.append("EXISTS (SELECT 1 FROM json_each(h.topics_json) t WHERE t.value = ?)")
            params.append(validate_topic(topic)[0])
        if since_s is not None:
            clauses.append("h.at >= ?")
            params.append(now_ts() - float(since_s))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT h.*, (SELECT p.at FROM status_history p WHERE p.agent = h.agent AND p.id < h.id "
                f"ORDER BY p.id DESC LIMIT 1) AS prev_at FROM status_history h {where} ORDER BY h.id DESC LIMIT ?",
                (*params, max(1, int(limit))),
            ).fetchall()
        return [
            {"at": r["at"], "agent": r["agent_disp"], "session_id": r["session_id"],
             "topics": json.loads(r["topics_json"] or "[]"), "status": r["status"],
             "free": format_free(load_free(r["free_levels"])) if r["free_levels"] is not None
             else (None if r["free"] is None else str(r["free"])),
             "prev_age_s": round(r["at"] - r["prev_at"], 1) if r["prev_at"] is not None else None}
            for r in reversed(rows)
        ]

    def subagent_sessions(self, *, parent: str) -> list[dict[str, Any]]:
        """The active sub-agent sessions of member `parent`: `session_id` (the CLI's sub-agent id), `agent`,
        `cli`, `model`, `effort`, `joined_at`, `parent_session` (the CLI conversation it runs in)."""
        parent_key, _ = validate_agent(parent)
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT session_id, agent_disp AS agent, cli, model, effort, joined_at, parent_session, heartbeat_at FROM sessions "
                "WHERE parent_agent = ? AND state = 'active'",
                (parent_key,),
            ).fetchall()
            return [dict(r) for r in rows]

    def subagent_started(self, *, agent_id: str, parent_session: str, cli: str, agent_type: str) -> None:
        """Record that the CLI of session `parent_session` started sub-agent `agent_id`, unless it is
        registered already; `join_session` with that id, or `subagent_ended`, removes the record."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute("DELETE FROM subagent_starts WHERE started_at < ?", (ts - SUBAGENT_START_KEEP_S,))
            conn.execute(
                "INSERT OR REPLACE INTO subagent_starts(agent_id, parent_session, cli, agent_type, started_at) "
                "SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM sessions WHERE session_id = ? AND state = 'active')",
                (agent_id, parent_session, cli, agent_type, ts, agent_id),
            )

    def subagent_ended(self, *, agent_id: str | None = None, parent_session: str | None = None) -> None:
        """Drop the record of a started sub-agent that never registered, or all of them for
        `parent_session` when `agent_id` is omitted."""
        if not agent_id and not parent_session:
            raise UsageError("agent_id or parent_session required")
        with self._tx(write=True) as conn:
            if agent_id and parent_session:
                conn.execute(
                    "DELETE FROM subagent_starts WHERE agent_id = ? AND parent_session = ?",
                    (agent_id, parent_session),
                )
            elif agent_id:
                conn.execute("DELETE FROM subagent_starts WHERE agent_id = ?", (agent_id,))
            else:
                conn.execute("DELETE FROM subagent_starts WHERE parent_session = ?", (parent_session,))

    def unregistered_subagents(self) -> list[dict[str, Any]]:
        """The sub-agents that live members' CLIs started and that have not registered: `agent_id`,
        `cli`, `agent_type`, `started_at`, their `parent` (display name) and its `topics`."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT u.agent_id, u.cli, u.agent_type, u.started_at, s.agent_disp AS parent, s.topics_json "
                "FROM subagent_starts u JOIN sessions s ON s.session_id = u.parent_session "
                "WHERE s.state = 'active' AND u.started_at >= ? ORDER BY u.started_at",
                (now_ts() - SUBAGENT_START_KEEP_S,),
            ).fetchall()
        return [{k: r[k] for k in ("agent_id", "cli", "agent_type", "started_at", "parent")}
                | {"topics": json.loads(r["topics_json"] or "[]")} for r in rows]

    def conversation_sessions(self, *, conversation: str) -> list[dict[str, Any]]:
        """The active sub-agent sessions joined from inside CLI conversation `conversation` (their ids
        are `<conversation>/<name>`, see `msg join --subagent`): `session_id`, `agent`, `cli`, `model`."""
        prefix = f"{conversation}/"
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT session_id, agent_disp AS agent, cli, model FROM sessions "
                "WHERE substr(session_id, 1, ?) = ? AND parent_agent IS NOT NULL AND state = 'active'",
                (len(prefix), prefix),
            ).fetchall()
            return [dict(r) for r in rows]

    def agent_states(self) -> list[dict[str, Any]]:
        """Every agent with a session row: `agent` (canonical), `agent_disp`, `parent`, `topics`, `state`:
        `active` when any of its sessions is, else that of its latest session (`retired` after a
        leave, `done` after a retire). A finished sub-agent has no row."""
        rank = {"active": 2}
        out: dict[str, dict[str, Any]] = {}
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT agent, agent_disp, parent_agent, topics_json, state FROM sessions ORDER BY heartbeat_at"
            ).fetchall()
        for r in rows:
            prev = out.get(r["agent"])
            if prev and rank.get(prev["state"], 0) > rank.get(r["state"], 0):
                continue
            out[r["agent"]] = {"agent": r["agent"], "agent_disp": r["agent_disp"], "parent": r["parent_agent"],
                               "topics": json.loads(r["topics_json"] or "[]"), "state": r["state"]}
        return list(out.values())

    def set_session_models(self, *, models: dict[str, str], efforts: dict[str, str] | None = None) -> int:
        """Record the model each session (by id) runs on, and the effort where `efforts` names one,
        without counting it as activity."""
        efforts = efforts or {}
        with self._tx(write=True) as conn:
            n = 0
            for sid, model in models.items():
                n += conn.execute("UPDATE sessions SET model = ?, effort = COALESCE(?, effort) WHERE session_id = ?",
                                  (str(model), clean_effort(efforts.get(sid)), str(sid))).rowcount
            return n

    def seen_models(self, *, cli: str, limit: int = 30) -> list[dict[str, Any]]:
        """The models sessions of `cli` ran on, as recorded (`set_session_models`), newest first: each
        `model` once per gateway, with the `effort` and time (`last_seen`) of its latest session and
        `proxy`, the LLM gateway of the managed member of that name and CLI (None: none, or no
        managed member). At most `limit` rows (1 to 200). Reads the sessions table only."""
        limit = max(1, min(int(limit), 200))
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT s.model AS model, s.effort AS effort, MAX(s.last_turn_at, s.heartbeat_at) AS last_seen, "
                "(SELECT m.proxy FROM managed_members m WHERE lower(m.name) = s.agent AND m.cli = s.cli "
                " ORDER BY m.created_at DESC LIMIT 1) AS proxy "
                "FROM sessions s WHERE s.cli = ? AND s.model IS NOT NULL AND s.model != '' "
                "ORDER BY last_seen DESC, s.session_id", (str(cli),)).fetchall()
        out: dict[tuple[str, str | None], dict[str, Any]] = {}
        for r in rows:
            key = (r["model"], r["proxy"])
            if key not in out:
                out[key] = {"model": r["model"], "effort": r["effort"], "last_seen": r["last_seen"], "proxy": r["proxy"]}
                if len(out) >= limit:
                    break
        return list(out.values())

    def register_listener(
        self,
        *,
        listener_id: str,
        agent: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        host: str | None = None,
        pid: int | None = None,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        with self._tx(write=True) as conn:
            return self._register_listener(
                conn, listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                session_id=session_id, host=host, pid=pid, cli_pid=cli_pid,
            )

    def _register_listener(
        self,
        conn: sqlite3.Connection,
        *,
        listener_id: str,
        agent: str,
        topics: list[str],
        mode: str,
        session_id: str | None,
        host: str | None,
        pid: int | None,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        """`register_listener` inside the caller's write transaction. `cli_pid`: the process of the
        CLI the listener runs in, recorded on its session as `touch_turn` records it at a turn end,
        so a member that does not end a turn can still be moved (`dasteam managed add`)."""
        agent_key, _ = validate_agent(agent)
        canon_topics = [validate_topic(t)[0] for t in topics]
        host_val = host or host_name()
        pid_val = pid if pid is not None else os.getpid()
        ts = now_ts()
        self._check_replaced(conn, session_id)
        # Refuse to arm listener for a [DONE] session
        if session_id:
            srow = conn.execute(
                "SELECT state, status FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if srow and srow["state"] == "done":
                raise UsageError(
                    f"session {session_id} is marked [DONE]; update status before listening again"
                )
        else:
            srow = conn.execute(
                "SELECT state FROM sessions WHERE agent = ? ORDER BY heartbeat_at DESC LIMIT 1",
                (agent_key,),
            ).fetchone()
            if srow and srow["state"] == "done":
                raise UsageError(
                    f"agent {agent} is marked [DONE]; run `msg status` or `msg join` before listening again"
                )
        # Ensure session_id exists before FK bind
        sid_fk = None
        if session_id:
            exists = conn.execute(
                "SELECT 1 FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if exists:
                sid_fk = session_id
        conn.execute(
            """
            INSERT INTO listeners(
                listener_id, session_id, agent, topics_json, mode, host, pid, started_at, heartbeat_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(listener_id) DO UPDATE SET
                topics_json = excluded.topics_json,
                mode = excluded.mode,
                host = excluded.host,
                pid = excluded.pid,
                heartbeat_at = excluded.heartbeat_at
            """,
            (listener_id, sid_fk, agent_key, json.dumps(canon_topics), mode, host_val, pid_val, ts, ts),
        )
        # Refresh session heartbeat (NOT last_turn_at — waiting does not warm prompt cache!)
        if sid_fk:
            conn.execute("UPDATE sessions SET heartbeat_at = ?, cli_pid = COALESCE(?, cli_pid) WHERE session_id = ?",
                         (ts, cli_pid, sid_fk))
        # Auto-resolve open listener_dead / stop_hook_giveup alerts now that this agent is listening again
        conn.execute(
            """
            UPDATE alerts
            SET resolved_at = ?
            WHERE resolved_at IS NULL AND agent = ? AND kind IN ('listener_dead', 'stop_hook_giveup')
            """,
            (ts, agent_key),
        )
        # Prune long-dead listener rows from crashed/SIGKILLed processes
        conn.execute("DELETE FROM listeners WHERE heartbeat_at < ?", (ts - 600.0,))
        return {
            "listener_id": listener_id,
            "agent": agent_key,
            "topics": canon_topics,
            "mode": mode,
            "host": host_val,
            "pid": pid_val,
            "heartbeat_at": ts,
        }

    def claim_listener(
        self,
        *,
        listener_id: str,
        agent: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        host: str | None = None,
        pid: int | None = None,
        require_session: bool = False,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        """Become the listener of `agent` (like `register_listener`) unless a live listener already
        covers this one, in one write transaction so that two claims cannot both succeed.

        Returns `status`: `claimed` (registered; `narrower` lists the live listeners it supersedes),
        `queued` (a live listener `listener` covers it: this one now waits behind it, and calling
        again refreshes that and claims once it is gone), or `full` (a live listener covers it and
        another waiter is already queued: only one may wait). A claim that succeeds leaves the
        queue. `require_session` (a queued wait of a joined member): `gone` when that session is
        no longer active. `cli_pid`: as for `register_listener`."""
        agent_key, _ = validate_agent(agent)
        host_val = host or host_name()
        pid_val = pid if pid is not None else os.getpid()
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            if require_session:
                key, value = ("session_id", session_id) if session_id else ("agent", agent_key)
                row = conn.execute(
                    f"SELECT state FROM sessions WHERE {key} = ? ORDER BY heartbeat_at DESC LIMIT 1", (value,)
                ).fetchone()
                if row is None or row["state"] != "active":
                    return {"status": "gone"}
            live = self._live_listeners(conn, agent=agent_key)
            covering, narrower = classify_peer_listeners(
                live, listener_id=listener_id, session_id=session_id, mode=mode, topics=topics,
                allow_newer_covering=True,
            )
            if covering is None:
                res = self._register_listener(
                    conn, listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                    session_id=session_id, host=host_val, pid=pid_val, cli_pid=cli_pid,
                )
                conn.execute("DELETE FROM listener_waiters WHERE waiter_id = ?", (listener_id,))
                return {"status": "claimed", "narrower": narrower, "listener_id": res["listener_id"]}
            conn.execute("DELETE FROM listener_waiters WHERE heartbeat_at < ?", (ts - self.config.listener_stale_s,))
            others = []
            for r in conn.execute(
                "SELECT * FROM listener_waiters WHERE agent = ? AND waiter_id != ?", (agent_key, listener_id)
            ).fetchall():
                if r["host"] == host_name() and not _pid_alive_local(r["pid"]):
                    conn.execute("DELETE FROM listener_waiters WHERE waiter_id = ?", (r["waiter_id"],))
                elif not session_id or r["session_id"] in (session_id, None, ""):
                    others.append(r)
            if others:
                return {"status": "full", "listener": covering}
            conn.execute(
                """
                INSERT INTO listener_waiters(waiter_id, session_id, agent, host, pid, queued_at, heartbeat_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(waiter_id) DO UPDATE SET heartbeat_at = excluded.heartbeat_at
                """,
                (listener_id, session_id or None, agent_key, host_val, pid_val, ts, ts),
            )
            return {"status": "queued", "listener": covering}

    def release_listener_waiter(self, waiter_id: str) -> dict[str, Any]:
        """Leave the queue behind a listener (a wait that ended, timed out or was stopped)."""
        with self._tx(write=True) as conn:
            cur = conn.execute("DELETE FROM listener_waiters WHERE waiter_id = ?", (waiter_id,))
            return {"removed": cur.rowcount > 0}

    def heartbeat_listener(self, listener_id: str) -> dict[str, Any]:
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT session_id, agent FROM listeners WHERE listener_id = ?", (listener_id,)
            ).fetchone()
            if not row:
                return {"ok": False}
            conn.execute(
                "UPDATE listeners SET heartbeat_at = ? WHERE listener_id = ?", (ts, listener_id)
            )
            if row["session_id"]:
                conn.execute(
                    "UPDATE sessions SET heartbeat_at = ? WHERE session_id = ?",
                    (ts, row["session_id"]),
                )
            else:
                conn.execute(
                    "UPDATE sessions SET heartbeat_at = ? WHERE agent = ? AND state = 'active'",
                    (ts, row["agent"]),
                )
            return {"ok": True, "heartbeat_at": ts}

    def unregister_listener(self, listener_id: str) -> dict[str, Any]:
        with self._tx(write=True) as conn:
            cur = conn.execute("DELETE FROM listeners WHERE listener_id = ?", (listener_id,))
            return {"removed": cur.rowcount > 0}

    def active_listeners(
        self,
        *,
        session_id: str | None = None,
        agent: str | None = None,
        stale_s: float | None = None,
    ) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return self._live_listeners(conn, session_id=session_id, agent=agent, stale_s=stale_s)

    def _live_listeners(
        self,
        conn: sqlite3.Connection,
        *,
        session_id: str | None = None,
        agent: str | None = None,
        stale_s: float | None = None,
    ) -> list[dict[str, Any]]:
        cutoff = now_ts() - (stale_s if stale_s is not None else self.config.listener_stale_s)
        local_host = host_name()
        clauses = ["heartbeat_at >= ?"]
        params: list[Any] = [cutoff]
        if session_id:
            clauses.append("session_id = ?")
            params.append(session_id)
        if agent:
            clauses.append("agent = ?")
            params.append(validate_agent(agent)[0])
        rows = conn.execute(
            f"SELECT * FROM listeners WHERE {' AND '.join(clauses)} ORDER BY heartbeat_at DESC",
            params,
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["topics"] = json.loads(d["topics_json"] or "[]")
            # Verify PID locally if on same host
            if d["host"] == local_host and not _pid_alive_local(d["pid"]):
                continue
            out.append(d)
        return out

    def who(
        self,
        *,
        topic: str | None = None,
        name: str | None = None,
        since_s: float = 43200.0,
        stale_s: float | None = None,
        include_all: bool = False,
    ) -> list[dict[str, Any]]:
        ts = now_ts()
        stale_thresh = stale_s if stale_s is not None else self.config.who_stale_s
        min_ts = ts - since_s
        topic_slug = validate_topic(topic)[0] if topic else None
        name_key = validate_agent(name)[0] if name else None

        # One row represents each name. A listener can keep heartbeating an old
        # session after a restart. Rank active sessions by registration, using
        # insertion order for databases that predate joined_at. For a name with
        # only ended sessions retain the existing most-recent activity order.
        order = ("ORDER BY (state = 'active') DESC, "
                 "CASE WHEN state = 'active' THEN joined_at ELSE heartbeat_at END DESC, rowid DESC")
        with self._tx(write=False) as conn:
            if name_key:
                srows = conn.execute(f"SELECT * FROM sessions WHERE agent = ? {order}", (name_key,)).fetchall()
            else:
                srows = conn.execute(
                    f"SELECT * FROM sessions WHERE heartbeat_at >= ? OR state = 'active' {order}", (min_ts,)
                ).fetchall()
            lrows = conn.execute(
                "SELECT * FROM listeners WHERE heartbeat_at >= ?",
                (ts - self.config.listener_stale_s,),
            ).fetchall()
            # An agent whose queue job is queued or running is working, though it may be blocked in
            # `queue wait` with no heartbeat for as long as the job takes.
            on_job = {r[0] for r in conn.execute(
                "SELECT DISTINCT LOWER(who) FROM jobs WHERE state IN ('queued', 'running')").fetchall()}
            marked_quiet = {(r[0], r[1]) for r in conn.execute("SELECT topic, agent FROM quiet_members").fetchall()}
            limits = {(r[0], r[1]): int(r[2]) for r in conn.execute("SELECT topic, agent, wip_limit FROM wip_limits")}
            working = {(r[0], r[1]): int(r[2]) for r in conn.execute(
                f"SELECT topic, owner, COUNT(*) FROM tasks WHERE state IN ({','.join('?' for _ in WIP_STATES)}) "
                f"GROUP BY topic, owner", WIP_STATES)} if limits else {}
            offers_by_agent: dict[str, tuple[dict[str, int], float | None, str | None]] = {}
            for r in conn.execute(
                "SELECT name, offers, offers_updated_at, offers_history FROM managed_members WHERE offers IS NOT NULL "
                "ORDER BY COALESCE(offers_updated_at, created_at) ASC"
            ).fetchall():
                parsed_off = load_offers(r["offers"])
                if parsed_off is not None:
                    offers_by_agent[str(r["name"]).lower()] = (parsed_off, r["offers_updated_at"], offers_by(r["offers_history"]))
            sub_models_by_parent: dict[str, list[str | None]] = {}
            if offers_by_agent:
                for r in conn.execute(
                    "SELECT parent_agent, model FROM sessions WHERE parent_agent IS NOT NULL AND state = 'active' "
                    "AND heartbeat_at >= ?", (ts - LIVE_SUBAGENT_S,)
                ).fetchall():
                    sub_models_by_parent.setdefault(str(r["parent_agent"]).lower(), []).append(r["model"])
            in_hand = self._work_in_hand(conn, ts, name_key)

        local_host = host_name()
        live_listeners_by_agent: dict[str, list[dict[str, Any]]] = {}
        for lr in lrows:
            ld = dict(lr)
            if ld["host"] == local_host and not _pid_alive_local(ld["pid"]):
                continue
            ld["topics"] = json.loads(ld["topics_json"] or "[]")
            live_listeners_by_agent.setdefault(ld["agent"], []).append(ld)

        by_agent: dict[str, dict[str, Any]] = {}
        for sr in srows:
            sd = dict(sr)
            sd["topics"] = json.loads(sd["topics_json"] or "[]")
            if topic_slug and sd["topics"] and topic_slug not in sd["topics"]:
                continue
            ag = sd["agent"]
            if ag in by_agent:
                continue  # already selected the representative session
            listeners = [l for l in live_listeners_by_agent.get(ag, [])
                         if l["session_id"] in (None, sd["session_id"])]
            if topic_slug:
                listening = any(topic_slug in l["topics"] for l in listeners)
            else:
                listening = len(listeners) > 0
            age = max(0.0, ts - sd["heartbeat_at"])
            if sd["state"] in ("done", "retired"):
                eff_state = sd["state"]
            elif listening:
                eff_state = "listening"
            elif age <= stale_thresh or ag in on_job:
                eff_state = "alive"
            else:
                eff_state = "silent"

            is_sub = sd["parent_agent"] is not None or "." in ag
            if not name_key and not include_all:
                if eff_state in ("done", "retired"):
                    continue
                if is_sub and eff_state == "silent":
                    continue

            if not is_sub and ag in offers_by_agent:
                off_map, off_ts, offers_who = offers_by_agent[ag]
                free_levels_val = computed_free_from_offers(
                    self.config.levels, off_map, sub_models_by_parent.get(ag, ())
                )
                free_computed = True
                offers_val: dict[str, int] | None = off_map
                offers_at_val: float | None = off_ts
            else:
                free_levels_val = load_free(sd.get("free_levels"))
                free_computed = False
                offers_val = offers_who = None
                offers_at_val = None
            own_slot = self._own_slot(sd, in_hand) if not free_levels_val and eff_state in LIVE_STATES else {}
            free_levels_val = free_levels_val or own_slot

            by_agent[ag] = {
                "agent": sd["agent_disp"],
                "agent_key": ag,
                "session_id": sd["session_id"],
                "parent": sd["parent_agent"],
                "proxy": bool(sd.get("proxy")),
                "cli": sd["cli"],
                "role": sd["role"],
                "host": sd["host"],
                "topics": sd["topics"],
                "state": eff_state,
                "listening": listening,
                "status": sd["status"],
                "status_at": sd.get("status_at"),
                "model": sd.get("model"),
                **level_fields(self.config.levels, sd),
                "age_s": round(age, 1),
                "heartbeat_at": sd["heartbeat_at"],
                "last_turn_at": sd["last_turn_at"],
                "wait_deliveries": int(sd.get("wait_deliveries") or 0),
                "cache_warm": (ts - sd["last_turn_at"]) <= self.config.cache_warm_s,
                "free": sum(free_levels_val.values()),
                "free_levels": free_levels_val,
                "free_at": sd.get("free_at"),
                "free_computed": free_computed,
                "own_slot": bool(own_slot),
                "offers": offers_val,
                "offers_updated_at": offers_at_val,
                "offers_by": offers_who,
                "standby": (
                    sd.get("standby_at") is not None
                    and not (
                        (free_computed or own_slot)
                        and sd.get("standby_free") is not None
                        and sum(free_levels_val.values()) > int(sd["standby_free"])
                    )
                ),
                "standby_by": sd.get("standby_by"),
                "transcript_path": sd.get("transcript_path"),
                "down": sd.get("down_cause"),
                "down_until": sd.get("down_until"),
                "down_at": sd.get("down_at"),
                "parent_session": sd.get("parent_session"),
            }

        # Include agents with a live listener (e.g. `dasteam watch` started before `msg join`)
        missing_listeners = {
            ag: llist for ag, llist in live_listeners_by_agent.items() if ag not in by_agent
        }
        if missing_listeners:
            with self._tx(write=False) as conn:
                for ag, llist in missing_listeners.items():
                    if name_key and ag != name_key:
                        continue
                    freshest = max(llist, key=lambda x: x["heartbeat_at"])
                    ltopics = list(freshest["topics"])
                    if topic_slug and topic_slug not in ltopics:
                        continue
                    disp_row = conn.execute(
                        """
                        SELECT recipient_disp AS disp, acked_at AS t FROM message_recipients
                        WHERE recipient = ? AND acked_at IS NOT NULL
                        UNION ALL
                        SELECT sender_disp AS disp, created_at AS t FROM messages
                        WHERE sender = ?
                        ORDER BY t DESC LIMIT 1
                        """,
                        (ag, ag),
                    ).fetchone()
                    disp = disp_row["disp"] if disp_row else ag
                    last_t = float(disp_row["t"]) if (disp_row and disp_row["t"]) else float(freshest["started_at"])
                    cli = "codex" if str(freshest["listener_id"]).startswith("codex-watch-") else "script"
                    age = max(0.0, ts - float(freshest["heartbeat_at"]))
                    by_agent[ag] = {
                        "agent": disp,
                        "agent_key": ag,
                        "parent": ag.split(".", 1)[0] if "." in ag else None,
                        "proxy": False,
                        "cli": cli,
                        "role": "member",  # a role comes with a session (`msg join`), not with a listener
                        "host": freshest["host"],
                        "topics": ltopics,
                        "state": "listening",
                        "listening": True,
                        "status": "(listener active)",
                        "status_at": None,
                        "model": None, "effort": None, "level": None, "model_label": None,
                        "age_s": round(age, 1),
                        "heartbeat_at": freshest["heartbeat_at"],
                        "last_turn_at": last_t,
                        "wait_deliveries": 0,
                        "cache_warm": (ts - last_t) <= self.config.cache_warm_s,
                        "free": 0,
                        "free_levels": {},
                        "free_at": None,
                        "standby": False,
                        "standby_by": None,
                        "transcript_path": None,
                        "down": None,
                        "down_until": None,
                        "down_at": None,
                        "parent_session": None,
                    }

        # Low-traffic (see `set_quiet`): an architect, or marked in this team (any of its teams).
        for r in by_agent.values():
            teams = [topic_slug] if topic_slug else r["topics"]
            r["quiet"] = (r["role"] == "architect" and not r["parent"]) or any((t, r["agent_key"]) in marked_quiet for t in teams)
            # Work-in-progress limits (see `set_wip_limit`): the count now and the limit, per team that has one.
            r["wip"] = [{"topic": t, "working": working.get((t, r["agent_key"]), 0), "limit": limits[(t, r["agent_key"])]}
                        for t in teams if (t, r["agent_key"]) in limits]

        # Freshest first, each member followed by its sub-agents.
        rows = sorted(by_agent.values(), key=lambda x: x["heartbeat_at"], reverse=True)
        tops = [r for r in rows if not r["parent"]]
        top_keys = {r["agent_key"] for r in tops}
        out: list[dict[str, Any]] = []
        for t in tops:
            out.append(t)
            out.extend(r for r in rows if r["parent"] == t["agent_key"])
        out.extend(r for r in rows if r["parent"] and r["parent"] not in top_keys)
        return out

    # ------------------------------------------------------------------
    # Per-member Markdown files (PostToolUse hook)
    # ------------------------------------------------------------------

    MEMBER_MD_FILES_CAP = 50
    _MD_FILE_OPS = frozenset({"create", "write", "read"})

    @staticmethod
    def _md_file_dict(row: sqlite3.Row) -> dict[str, Any]:
        root_key = str(row["root_agent_key"])
        disp = str(row["member_disp"])
        is_sub = disp.lower() != root_key
        return {
            "member": root_key,
            "member_disp": disp,
            "subagent": disp if is_sub else None,
            "machine": str(row["machine"]),
            "path": str(row["path"]),
            "last_write_at": float(row["last_write_at"]) if row["last_write_at"] is not None else None,
            "last_read_at": float(row["last_read_at"]) if row["last_read_at"] is not None else None,
            "created": bool(row["created"]),
            "updated_at": float(row["updated_at"]),
        }

    def record_member_md_file(
        self,
        *,
        agent: str,
        machine: str,
        path: str,
        op: str,
        at: float | None = None,
        parent: str | None = None,
    ) -> dict[str, Any]:
        """Record a written, created, or read `.md`/`.markdown` file for `agent` (grouped under
        its root member), keeping `last_write_at` and `last_read_at` independently and capping at
        `MEMBER_MD_FILES_CAP` newest rows per root member."""
        agent_key, agent_disp = validate_agent(agent)
        if parent:
            root_key = validate_agent(parent)[0].split(".", 1)[0]
        else:
            root_key = agent_key.split(".", 1)[0]
        if not isinstance(machine, str) or not MACHINE_RE.fullmatch(machine):
            raise UsageError(f"invalid machine name {machine!r}")
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or path.startswith("//")
            or "\0" in path
            or "\r" in path
            or "\n" in path
        ):
            raise UsageError(f"invalid absolute path {path!r}")
        if op not in self._MD_FILE_OPS:
            raise UsageError(f"invalid op {op!r} (expected create|write|read)")
        ts = now_ts() if at is None else float(at)
        with self._tx(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM member_md_files WHERE root_agent_key = ? AND machine = ? AND path = ?",
                (root_key, machine, path),
            ).fetchone()
            if existing is not None:
                prev_write = float(existing["last_write_at"]) if existing["last_write_at"] is not None else None
                prev_read = float(existing["last_read_at"]) if existing["last_read_at"] is not None else None
                if op in ("create", "write"):
                    last_write = ts if prev_write is None else max(prev_write, ts)
                    last_read = prev_read
                else:
                    last_write = prev_write
                    last_read = ts if prev_read is None else max(prev_read, ts)
                created = 1 if (op == "create" or int(existing["created"])) else 0
                updated = max(v for v in (last_write, last_read, ts, float(existing["updated_at"])) if v is not None)
                disp = agent_disp if ts >= float(existing["updated_at"]) else str(existing["member_disp"])
                conn.execute(
                    """
                    UPDATE member_md_files
                    SET member_disp = ?, last_write_at = ?, last_read_at = ?, created = ?, updated_at = ?
                    WHERE root_agent_key = ? AND machine = ? AND path = ?
                    """,
                    (disp, last_write, last_read, created, updated, root_key, machine, path),
                )
            else:
                last_write = ts if op in ("create", "write") else None
                last_read = ts if op == "read" else None
                created = 1 if op == "create" else 0
                conn.execute(
                    """
                    INSERT INTO member_md_files(
                        root_agent_key, member_disp, machine, path, last_write_at, last_read_at, created, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (root_key, agent_disp, machine, path, last_write, last_read, created, ts),
                )
                conn.execute(
                    """
                    DELETE FROM member_md_files
                    WHERE root_agent_key = ?
                      AND rowid NOT IN (
                          SELECT rowid FROM member_md_files
                          WHERE root_agent_key = ?
                          ORDER BY updated_at DESC, rowid DESC
                          LIMIT ?
                      )
                    """,
                    (root_key, root_key, self.MEMBER_MD_FILES_CAP),
                )
            row = conn.execute(
                "SELECT * FROM member_md_files WHERE root_agent_key = ? AND machine = ? AND path = ?",
                (root_key, machine, path),
            ).fetchone()
            assert row is not None
            return self._md_file_dict(row)

    def list_member_md_files(self, *, agent: str, limit: int = 50) -> list[dict[str, Any]]:
        """List recorded `.md`/`.markdown` files for `agent`'s root member, newest `updated_at` first."""
        root_key = validate_agent(agent)[0].split(".", 1)[0]
        lim = max(0, min(int(limit), self.MEMBER_MD_FILES_CAP))
        if lim == 0:
            return []
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM member_md_files WHERE root_agent_key = ? ORDER BY updated_at DESC, rowid DESC LIMIT ?",
                (root_key, lim),
            ).fetchall()
            return [self._md_file_dict(r) for r in rows]

    def clear_member_md_files(self, *, agent: str) -> int:
        """Delete all recorded `.md`/`.markdown` rows for `agent`'s root member."""
        root_key = validate_agent(agent)[0].split(".", 1)[0]
        with self._tx(write=True) as conn:
            cur = conn.execute("DELETE FROM member_md_files WHERE root_agent_key = ?", (root_key,))
            return int(cur.rowcount)
