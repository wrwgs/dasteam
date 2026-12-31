# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tasks and handoffs. A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
import re
import sqlite3
from typing import Any

from ..util import (
    BRIEF_REQUIRED,
    clean_brief,
    flatten_one_line,
    now_ts,
    OPEN_TASK_STATES,
    STAFFING_ROLES,
    task_text,
    UsageError,
    VALID_QUEUE_PRIOS,
    VALID_TASK_KINDS,
    VALID_TASK_STATES,
    validate_agent,
    validate_topic,
)
from .common import ASSIGNED_WIP_STATES

# A task event that gives the task to an owner or returns it to `assigned`. These changes lead the
# event (after a move between teams), so text that follows, such as a summary, is never read as one.
ASSIGNMENT_EVENT_RE = re.compile(r"(?:topic \S+ -> \S+; )?(?:owner \S+ -> |state \S+ -> assigned\b)")


class TasksMixin:
    # ------------------------------------------------------------------
    # Tasks / Handoffs
    # ------------------------------------------------------------------

    @staticmethod
    def _task_event(conn: sqlite3.Connection, task_id: int, actor: str, change: str) -> None:
        conn.execute(
            "INSERT INTO task_events(task_id, at, actor, change) VALUES (?, ?, ?, ?)",
            (int(task_id), now_ts(), actor or "?", flatten_one_line(change, 300)),
        )

    @staticmethod
    def _assigned_at(conn: sqlite3.Connection, task: Any) -> float:
        """When assigned `task` (its row) was given to its present owner: its last assignment event,
        or its creation when it was created with that owner."""
        for event in conn.execute(
            "SELECT at, change FROM task_events WHERE task_id = ? ORDER BY id DESC", (task["id"],)
        ):
            if ASSIGNMENT_EVENT_RE.match(event["change"]):
                return float(event["at"])
        return float(task["created_at"])

    @staticmethod
    def _task_dict(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["brief"] = json.loads(d["brief"]) if d.get("brief") else {}
        return d

    @staticmethod
    def _task_tag(task: dict[str, Any]) -> str:
        """The subject prefix of mail about a task: `[task #4 bug high]`."""
        kind = "" if task["kind"] == "task" else f"{task['kind']} "
        return f"[task #{task['id']} {kind}{task['priority']}]"

    def _task_level(self, conn: sqlite3.Connection, level: Any, actor_key: str, topic_slug: str) -> int | None:
        """A task's level (`L6`, or None for any), which only a manager or architect of its team sets."""
        if level is None or level == "":
            return None
        lv = self.config.levels.parse_level(f"L{level}" if isinstance(level, int) else str(level))
        row = self._joined(conn, actor_key, topic_slug)
        if not row or row["role"] not in STAFFING_ROLES:
            raise UsageError(f"only a manager or architect of {topic_slug} sets a task's level")
        return lv

    def _insert_task(
        self, conn: sqlite3.Connection, *, slug: str, title: str, owner: tuple[str, str], assigner: tuple[str, str],
        priority: str, ack_due: float | None, summary: str, kind: str, pr: str | None, ts: float,
        brief: dict[str, str] | None = None, level: int | None = None,
    ) -> int:
        """Insert a task (state `assigned`, or `backlog` without an owner) with its creation event; its
        title and summary as `task_text` gives them."""
        (owner_key, owner_disp), (assigner_key, assigner_disp) = owner, assigner
        cur = conn.execute(
            """
            INSERT INTO tasks(
                topic, title, owner, owner_disp, assigner, assigner_disp,
                priority, state, ack_due_at, summary, created_at, updated_at, kind, pr, brief, level
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                slug, title, owner_key, owner_disp, assigner_key, assigner_disp,
                priority, "assigned" if owner_key else "backlog", ack_due, summary, ts, ts, kind,
                pr or None, json.dumps(brief) if brief else None, level,
            ),
        )
        task_id = int(cur.lastrowid)
        self._task_event(
            conn, task_id, assigner_disp,
            f"created ({kind}, {priority}" + (f", L{level}" if level is not None else "") + ")"
            + (f", assigned to {owner_disp}" if owner_key else ", backlog") + (f", PR {pr}" if pr else ""),
        )
        if owner_key and owner_key != assigner_key:
            self._reset_capacity(conn, owner_key, ts)
        return task_id

    def _notify_owner(self, task: dict[str, Any], sender_disp: str) -> int:
        """Mail a task to its new owner; the mail's `msg ack` accepts the task."""
        prio = task["priority"]
        kind = "" if task["kind"] == "task" else f"{task['kind']} "
        msg = self.record_message(
            topic=task["topic"],
            sender=sender_disp,
            to=[task["owner_disp"]],
            kind="task",
            priority="urgent" if prio == "high" else "normal",
            subject=f"{self._task_tag(task)} {task['title']}",
            body=(
                f"Assigned {kind}task #{task['id']} ({prio}): {task['title']}\n"
                + (f"{task['summary']}\n" if task["summary"] else "")
                + (f"PR: {task['pr']}\n" if task.get("pr") else "")
                + "".join(f"{k}: {v}\n" for k, v in (task.get("brief") or {}).items() if v)
                + "Accept with: msg ack <msg-id> (non-waking)"
            ),
            task_id=task["id"],
        )
        return int(msg["id"])

    def add_task(
        self,
        *,
        topic: str,
        title: str,
        owner: str | None,
        assigner: str,
        priority: str = "medium",
        ack_minutes: float | None = 10.0,
        summary: str = "",
        notify: bool = True,
        kind: str = "task",
        pr: str | None = None,
        brief: dict[str, Any] | None = None,
        level: Any = None,
    ) -> dict[str, Any]:
        """A task for `owner`, or without one a backlog item (state `backlog`, no ACK deadline).
        `brief`: what the owner must know to start (`util.BRIEF_FIELDS`); `level` (`L6`): the least
        level of a free slot that can take it, set by a manager or architect of the team."""
        title, summary, brief = task_text("title", title), task_text("summary", summary), clean_brief(brief)
        slug, _ = validate_topic(topic)
        owner_key, owner_disp = validate_agent(owner) if owner else ("", "")
        assigner_key, assigner_disp = validate_agent(assigner)
        prio = (priority or "medium").lower()
        if prio not in VALID_QUEUE_PRIOS:
            raise UsageError(f"invalid task priority {priority!r} (expected high|medium|low)")
        kind = (kind or "task").lower()
        if kind not in VALID_TASK_KINDS:
            raise UsageError(f"invalid task kind {kind!r} (expected {'|'.join(VALID_TASK_KINDS)})")
        ts = now_ts()
        # A sub-agent gets its task from its brief (`msg brief`) when it starts: no mail to a
        # member who has not joined yet, while the ACK deadline still alerts if it never starts.
        if "." in owner_key:
            notify = False
        ack_due = (ts + ack_minutes * 60.0) if (owner_key and ack_minutes and ack_minutes > 0) else None
        with self._tx(write=True) as conn:
            if not conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone():
                raise UsageError(f"topic {slug!r} does not exist")
            lv = self._task_level(conn, level, assigner_key, slug)
            task_id = self._insert_task(
                conn, slug=slug, title=title, owner=(owner_key, owner_disp), assigner=(assigner_key, assigner_disp),
                priority=prio, ack_due=ack_due, summary=summary, kind=kind, pr=pr, ts=ts, brief=brief, level=lv,
            )
            task = self._task_dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone())
            over = self._over_limit(conn, slug, owner_key) if owner_key else None
            task["over_limit"] = [over] if over else []

        if notify and owner_key and owner_key != assigner_key:
            task["message_id"] = self._notify_owner(task, assigner_disp)
        return task

    def move_tasks(
        self, *, task_ids: list[int], topic: str, actor: str, owner: str | None = None, backlog: bool = False,
    ) -> list[dict[str, Any]]:
        """Move the entire selection in one transaction, checking authority in every source."""
        if not task_ids:
            raise UsageError("name at least one task to move")
        if backlog and owner is not None:
            raise UsageError("use --owner or --backlog, not both")
        dest, _ = validate_topic(topic)
        key, display = validate_agent(actor)
        replacement = validate_agent(owner) if owner is not None else None
        moved = []
        notifications = []
        with self._tx(write=True) as conn:
            if not conn.execute("SELECT 1 FROM topics WHERE name = ? AND archived_at IS NULL", (dest,)).fetchone():
                raise UsageError(f"topic missing or archived: {dest}")
            ts = now_ts()
            for tid in dict.fromkeys(task_ids):
                row = conn.execute("SELECT * FROM tasks WHERE id = ?", (tid,)).fetchone()
                if not row:
                    raise UsageError(f"task #{tid} not found")
                source = row["topic"]
                member = self._joined(conn, key, source)
                if not member or member["role"] not in STAFFING_ROLES:
                    raise UsageError(f"only a manager or architect of {source} can move task #{tid}")
                if source == dest:
                    raise UsageError(f"task #{tid} already belongs to {dest}")
                if "." in row["owner"] and row["state"] in OPEN_TASK_STATES:
                    brief = self._task_dict(row)["brief"]
                    if all(brief.get(field) for field in BRIEF_REQUIRED):
                        raise UsageError(f"task #{tid} is an open sub-agent brief")
                target, name = replacement or (row["owner"], row["owner_disp"])
                closed = row["state"] in ("done", "cancelled")
                if not closed and not backlog and target and not self._joined(conn, target, dest):
                    raise UsageError(f"{name} is not joined to {dest}: use --owner MEMBER or --backlog")
                task, notify = self._update_task_in_tx(
                    conn, row, ts, actor=display, topic=dest,
                    owner=None if closed else owner, backlog=backlog and not closed,
                )
                moved.append(task)
                if notify:
                    notifications.append(task)
        for task in notifications:
            task["message_id"] = self._notify_owner(task, display)
        return moved

    def update_task(
        self,
        *,
        task_id: int,
        state: str | None = None,
        owner: str | None = None,
        summary: str | None = None,
        kind: str | None = None,
        priority: str | None = None,
        title: str | None = None,
        pr: str | None = None,
        actor: str | None = None,
        ack_minutes: float | None = 10.0,
        notify: bool = True,
        brief: dict[str, Any] | None = None,
        level: Any = None,
    ) -> dict[str, Any]:
        """Change a task and record it. Giving a backlog task an owner assigns it: the ACK
        deadline starts and the owner is mailed. A new owner of an unacked task gets a new deadline.
        `pr=""` removes the PR link. `brief` sets the given brief fields (an empty value removes
        one). `level` (`L6`): see `add_task`."""
        brief = clean_brief(brief)
        title = task_text("title", title) if title is not None else None
        summary = task_text("summary", summary) if summary is not None else None
        ts = now_ts()
        actor_disp = validate_agent(actor)[1] if actor else "?"
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
            if not row:
                raise UsageError(f"task #{task_id} not found")
            task, assigned = self._update_task_in_tx(
                conn, row, ts, actor=actor, state=state, owner=owner, summary=summary, kind=kind,
                priority=priority, title=title, pr=pr, ack_minutes=ack_minutes, brief=brief, level=level,
            )
        if notify and assigned:
            task["message_id"] = self._notify_owner(task, actor_disp if actor else task["assigner_disp"])
        return task

    def _update_task_in_tx(
        self, conn: sqlite3.Connection, row: sqlite3.Row, ts: float, *, actor: str | None,
        state: str | None = None, owner: str | None = None, summary: str | None = None,
        kind: str | None = None, priority: str | None = None, title: str | None = None,
        pr: str | None = None, ack_minutes: float | None = 10.0, brief: dict[str, Any] | None = None,
        level: Any = None, topic: str | None = None, backlog: bool = False,
    ) -> tuple[dict[str, Any], bool]:
        """Record one change and return whether to mail the new owner after commit."""
        actor_disp = validate_agent(actor)[1] if actor else "?"
        task_id = row["id"]
        old = dict(row)
        new: dict[str, Any] = {}
        changes: list[str] = []
        if topic is not None:
            new["topic"] = topic
            changes.append(f"topic {old['topic']} -> {topic}")
        if backlog:
            new.update(owner="", owner_disp="", ack_due_at=None)
            if old["owner"]:
                changes.append(f"owner {old['owner_disp']} -> backlog")
            state = "backlog"
        elif owner is not None:
            ok, od = validate_agent(owner)
            if ok != old["owner"]:
                new.update(owner=ok, owner_disp=od)
                changes.append(f"owner {old['owner_disp'] or '-'} -> {od}")
                if old["state"] == "backlog" and state is None:
                    state = "assigned"
        if state is not None:
            st = state.strip().lower()
            if st not in VALID_TASK_STATES:
                raise UsageError(f"invalid task state {state!r}")
            if st != "backlog" and not (new.get("owner") or old["owner"]):
                raise UsageError(f"task #{task_id} has no owner: assign it with --owner")
            if st != old["state"]:
                new["state"] = st
                changes.append(f"state {old['state']} -> {st}")
        reassigned = new.get("state", old["state"]) == "assigned" and ("state" in new or "owner" in new)
        if reassigned:
            new["ack_due_at"] = (ts + ack_minutes * 60.0) if ack_minutes and ack_minutes > 0 else None
        if level is not None:
            lv = self._task_level(conn, level, validate_agent(actor)[0] if actor else "", old["topic"])
            if lv != old["level"]:
                new["level"] = lv
                changes.append(f"level {'L' + str(old['level']) if old['level'] is not None else '-'} -> L{lv}")
        if kind is not None:
            k = kind.strip().lower()
            if k not in VALID_TASK_KINDS:
                raise UsageError(f"invalid task kind {kind!r} (expected {'|'.join(VALID_TASK_KINDS)})")
            if k != old["kind"]:
                new["kind"] = k
                changes.append(f"kind {old['kind']} -> {k}")
        if priority is not None:
            pv = priority.strip().lower()
            if pv not in VALID_QUEUE_PRIOS:
                raise UsageError(f"invalid task priority {priority!r} (expected high|medium|low)")
            if pv != old["priority"]:
                new["priority"] = pv
                changes.append(f"priority {old['priority']} -> {pv}")
        if title is not None and title != old["title"]:
            new["title"] = title
            changes.append("title changed")
        if pr is not None and (pr or None) != old["pr"]:
            new["pr"] = pr or None
            changes.append(f"PR {pr}" if pr else "PR link removed")
        if summary is not None and summary != old["summary"]:
            new["summary"] = summary
            changes.append("summary: " + new["summary"])
        if brief:
            was = json.loads(old["brief"]) if old.get("brief") else {}
            now = {k: v for k, v in {**was, **brief}.items() if v}
            if now != was:
                new["brief"] = json.dumps(now) if now else None
                changes.append("brief: " + ", ".join(k for k in brief if brief[k] != was.get(k, "")))
        if new:
            new["updated_at"] = ts
            conn.execute(
                f"UPDATE tasks SET {', '.join(f'{k} = ?' for k in new)} WHERE id = ?",
                [*new.values(), int(task_id)],
            )
            self._task_event(conn, int(task_id), actor_disp, "; ".join(changes))
            if actor:
                conn.execute(
                    "UPDATE sessions SET wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                    (validate_agent(actor)[0],),
                )
        if reassigned or new.get("state", old["state"]) != "assigned":
            conn.execute(
                "UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                (ts, f"ack_overdue:task:{int(task_id)}"),
            )
        task = self._task_dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
        actor_key = validate_agent(actor)[0] if actor else None
        assigned = "owner" in new and task["state"] == "assigned" and new["owner"] != actor_key
        if assigned:
            self._reset_capacity(conn, new["owner"], ts)
        if new.get("state") in ("done", "cancelled") and old["state"] not in ("done", "cancelled"):
            owner_key = new.get("owner", old["owner"])
            if owner_key:
                self._end_standby(conn, owner_key, ts)
        over = (self._over_limit(conn, task["topic"], new["owner"])
                if "owner" in new and task["state"] in ASSIGNED_WIP_STATES else None)
        task["over_limit"] = [over] if over else []
        return task, assigned

    def get_task(self, *, task_id: int) -> dict[str, Any]:
        """A task with its history (`events`, oldest first)."""
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
            if not row:
                raise UsageError(f"task #{task_id} not found")
            task = self._task_dict(row)
            task["events"] = [
                dict(r) for r in conn.execute(
                    "SELECT at, actor, change FROM task_events WHERE task_id = ? ORDER BY id", (int(task_id),)
                ).fetchall()
            ]
            return task

    def close_tasks_for_pr(self, *, pr: str, actor: str, note: str) -> list[int]:
        """Mark the open tasks linked to `pr` done (its merge); returns their ids."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            rows = conn.execute(
                "SELECT id, owner FROM tasks WHERE pr = ? AND state NOT IN ('done', 'cancelled')", (pr,)
            ).fetchall()
            ids = [int(r["id"]) for r in rows]
            for r in rows:
                tid = int(r["id"])
                conn.execute("UPDATE tasks SET state = 'done', updated_at = ? WHERE id = ?", (ts, tid))
                conn.execute(
                    "UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                    (ts, f"ack_overdue:task:{tid}"),
                )
                self._task_event(conn, tid, actor, note)
                if r["owner"]:
                    self._end_standby(conn, r["owner"], ts)
            return ids

    def list_tasks(
        self,
        *,
        topic: str | None = None,
        owner: str | None = None,
        assigner: str | None = None,
        states: list[str] | None = None,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if topic:
            clauses.append("topic = ?")
            params.append(validate_topic(topic)[0])
        if owner:
            clauses.append("owner = ?")
            params.append(validate_agent(owner)[0])
        if assigner:
            clauses.append("assigner = ?")
            params.append(validate_agent(assigner)[0])
        if kind:
            clauses.append("kind = ?")
            params.append(kind.strip().lower())
        if states:
            expanded: list[str] = []
            for st in states:
                if st == "open":
                    expanded.extend(OPEN_TASK_STATES)
                elif st == "unacked":
                    expanded.append("assigned")
                else:
                    expanded.append(st)
            clauses.append(f"state IN ({','.join('?' for _ in expanded)})")
            params.extend(expanded)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM tasks {where} ORDER BY CASE priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, id ASC",
                params,
            ).fetchall()
            return [self._task_dict(r) for r in rows]

    def overdue_tasks(self) -> list[dict[str, Any]]:
        """The assigned tasks past their ACK deadline, each with `assigned_at`: when its present
        owner got it."""
        ts = now_ts()
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM tasks WHERE state = 'assigned' AND ack_due_at IS NOT NULL AND ack_due_at < ?",
                (ts,),
            ).fetchall()
            return [{**dict(r), "assigned_at": self._assigned_at(conn, r)} for r in rows]
