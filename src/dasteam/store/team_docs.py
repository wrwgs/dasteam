# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Team mission and team rules documents with history. A mixin of `LocalStore` (`store/db.py`)."""

from __future__ import annotations

import sqlite3
from typing import Any

from ..util import NotFound, UsageError, now_ts, validate_agent

TEAM_MISSION_INLINE_LIMIT = 2000
TEAM_RULES_INLINE_LIMIT = 6000


def _mission_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "topic": row["topic"],
        "body": row["body"],
        "version": int(row["version"]),
        "updated_by": row["updated_by"],
        "updated_at": float(row["updated_at"]),
    }


def _mission_history_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "topic": row["topic"],
        "version": int(row["version"]),
        "body": row["body"],
        "changed_by": row["changed_by"],
        "changed_at": float(row["changed_at"]),
    }


def _rule_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "topic": row["topic"],
        "rule_num": int(row["rule_num"]),
        "text": row["text"],
        "source": row["source"],
        "added_by": row["added_by"],
        "added_at": float(row["added_at"]),
        "dropped_by": row["dropped_by"],
        "dropped_at": float(row["dropped_at"]) if row["dropped_at"] is not None else None,
        "drop_reason": row["drop_reason"],
    }


def _rule_history_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "topic": row["topic"],
        "rule_num": int(row["rule_num"]),
        "action": row["action"],
        "text": row["text"],
        "source": row["source"],
        "why": row["why"],
        "changed_by": row["changed_by"],
        "changed_at": float(row["changed_at"]),
    }


class TeamDocsMixin:
    """Store methods for per-team mission and rules documents (with history and announcements)."""

    def _require_team_topic(self, conn: sqlite3.Connection, topic: str) -> str:
        name = str(topic or "").strip()
        if not name:
            raise UsageError("topic must be a non-empty string")
        row = conn.execute("SELECT name FROM topics WHERE name = ?", (name,)).fetchone()
        if not row:
            raise NotFound(f"unknown topic: {name}")
        return str(row["name"])

    def _announce_team_doc(self, *, topic: str, sender: str, subject: str, body: str) -> None:
        """Broadcast a single announcement when mission or rules change."""
        try:
            self._send(
                topic=topic,
                sender=sender,
                to_list=[],
                cc_list=[],
                broadcast=True,
                kind="decision",
                subject=subject,
                body=body,
                priority="normal",
                reply_to=None,
                task_id=None,
                job_id=None,
                status=None,
                session_id=None,
                attachments=None,
                create_topic=False,
                run_watch_id=None,
                force="",
                new_task="",
                joined_only=False,
            )
        except Exception:
            # Never fail a committed doc update if broadcast cannot be sent.
            pass

    def get_team_mission(self, *, topic: str) -> dict[str, Any] | None:
        """Return the current team mission for `topic`, or None if unset."""
        name = str(topic or "").strip()
        if not name:
            raise UsageError("topic must be a non-empty string")
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM team_mission WHERE topic = ?", (name,)).fetchone()
            return _mission_dict(row) if row else None

    def set_team_mission(
        self,
        *,
        topic: str,
        body: str,
        changed_by: str,
        announce: bool = True,
    ) -> dict[str, Any]:
        """Replace the team mission for `topic`, recording a new history entry."""
        _, actor = validate_agent(changed_by)
        text = str(body or "").strip()
        if not text:
            raise UsageError("mission text must be non-empty")
        ts = now_ts()
        with self._tx(write=True) as conn:
            tname = self._require_team_topic(conn, topic)
            cur_row = conn.execute(
                "SELECT version FROM team_mission WHERE topic = ?", (tname,)
            ).fetchone()
            version = int(cur_row["version"]) + 1 if cur_row else 1
            conn.execute(
                """
                INSERT INTO team_mission(topic, body, version, updated_by, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(topic) DO UPDATE SET
                    body = excluded.body,
                    version = excluded.version,
                    updated_by = excluded.updated_by,
                    updated_at = excluded.updated_at
                """,
                (tname, text, version, actor, ts),
            )
            conn.execute(
                """
                INSERT INTO team_mission_history(topic, version, body, changed_by, changed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (tname, version, text, actor, ts),
            )
            row = conn.execute("SELECT * FROM team_mission WHERE topic = ?", (tname,)).fetchone()
            result = _mission_dict(row)
        if announce:
            self._announce_team_doc(
                topic=tname,
                sender=actor,
                subject=f"Team mission updated (v{result['version']})",
                body=f"{actor} updated the team mission for {tname} to v{result['version']}. Run `msg team mission` to read it.",
            )
        return result

    def team_mission_history(self, *, topic: str, limit: int = 20) -> list[dict[str, Any]]:
        """Return mission change history for `topic`, newest first."""
        name = str(topic or "").strip()
        if not name:
            raise UsageError("topic must be a non-empty string")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise UsageError(f"limit must be a positive integer, not {limit!r}")
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM team_mission_history WHERE topic = ? ORDER BY version DESC LIMIT ?",
                (name, limit),
            ).fetchall()
            return [_mission_history_dict(r) for r in rows]

    def list_team_rules(self, *, topic: str, include_dropped: bool = False) -> list[dict[str, Any]]:
        """Return team rules for `topic`, ordered by rule number."""
        name = str(topic or "").strip()
        if not name:
            raise UsageError("topic must be a non-empty string")
        where = "topic = ?" if include_dropped else "topic = ? AND dropped_at IS NULL"
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM team_rules WHERE {where} ORDER BY rule_num ASC",
                (name,),
            ).fetchall()
            return [_rule_dict(r) for r in rows]

    def add_team_rule(
        self,
        *,
        topic: str,
        text: str,
        added_by: str,
        source: str | None = None,
        announce: bool = True,
    ) -> dict[str, Any]:
        """Append a new numbered team rule for `topic` and record history."""
        _, actor = validate_agent(added_by)
        rule_text = str(text or "").strip()
        if not rule_text:
            raise UsageError("rule text must be non-empty")
        src = str(source).strip() if source is not None and str(source).strip() else None
        ts = now_ts()
        with self._tx(write=True) as conn:
            tname = self._require_team_topic(conn, topic)
            max_row = conn.execute(
                "SELECT COALESCE(MAX(rule_num), 0) AS m FROM team_rules WHERE topic = ?", (tname,)
            ).fetchone()
            rule_num = int(max_row["m"]) + 1
            conn.execute(
                """
                INSERT INTO team_rules(topic, rule_num, text, source, added_by, added_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (tname, rule_num, rule_text, src, actor, ts),
            )
            conn.execute(
                """
                INSERT INTO team_rules_history(topic, rule_num, action, text, source, why, changed_by, changed_at)
                VALUES (?, ?, 'add', ?, ?, NULL, ?, ?)
                """,
                (tname, rule_num, rule_text, src, actor, ts),
            )
            row = conn.execute(
                "SELECT * FROM team_rules WHERE topic = ? AND rule_num = ?", (tname, rule_num)
            ).fetchone()
            result = _rule_dict(row)
        if announce:
            src_note = f" ({src})" if src else ""
            self._announce_team_doc(
                topic=tname,
                sender=actor,
                subject=f"Team rule #{rule_num} added",
                body=f"{actor} added team rule #{rule_num}{src_note} for {tname}. Run `msg team rules` to view.",
            )
        return result

    def drop_team_rule(
        self,
        *,
        topic: str,
        rule_num: int,
        dropped_by: str,
        why: str,
        announce: bool = True,
    ) -> dict[str, Any]:
        """Drop an active numbered team rule for `topic` and record history."""
        _, actor = validate_agent(dropped_by)
        if isinstance(rule_num, bool) or not isinstance(rule_num, int) or rule_num <= 0:
            raise UsageError(f"rule number must be a positive integer, not {rule_num!r}")
        reason = str(why or "").strip()
        if not reason:
            raise UsageError("--why is required when dropping a team rule")
        ts = now_ts()
        with self._tx(write=True) as conn:
            tname = self._require_team_topic(conn, topic)
            existing = conn.execute(
                "SELECT * FROM team_rules WHERE topic = ? AND rule_num = ?",
                (tname, rule_num),
            ).fetchone()
            if not existing:
                raise NotFound(f"team rule #{rule_num} not found for {tname}")
            if existing["dropped_at"] is not None:
                raise UsageError(f"team rule #{rule_num} is already dropped")
            conn.execute(
                """
                UPDATE team_rules
                SET dropped_by = ?, dropped_at = ?, drop_reason = ?
                WHERE topic = ? AND rule_num = ?
                """,
                (actor, ts, reason, tname, rule_num),
            )
            conn.execute(
                """
                INSERT INTO team_rules_history(topic, rule_num, action, text, source, why, changed_by, changed_at)
                VALUES (?, ?, 'drop', ?, ?, ?, ?, ?)
                """,
                (tname, rule_num, existing["text"], existing["source"], reason, actor, ts),
            )
            row = conn.execute(
                "SELECT * FROM team_rules WHERE topic = ? AND rule_num = ?", (tname, rule_num)
            ).fetchone()
            result = _rule_dict(row)
        if announce:
            self._announce_team_doc(
                topic=tname,
                sender=actor,
                subject=f"Team rule #{rule_num} dropped",
                body=f"{actor} dropped team rule #{rule_num} for {tname}: {reason}. Run `msg team rules` to view.",
            )
        return result

    def team_rules_history(self, *, topic: str, limit: int = 50) -> list[dict[str, Any]]:
        """Return rule add/drop history for `topic`, newest first."""
        name = str(topic or "").strip()
        if not name:
            raise UsageError("topic must be a non-empty string")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise UsageError(f"limit must be a positive integer, not {limit!r}")
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM team_rules_history WHERE topic = ? ORDER BY id DESC LIMIT ?",
                (name, limit),
            ).fetchall()
            return [_rule_history_dict(r) for r in rows]

    def unacked_messages(
        self,
        *,
        agent: str,
        topics: list[str],
        kinds: list[str] | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Return unacknowledged direct messages (ids, kinds, subjects ONLY — never bodies)."""
        agent_key, _ = validate_agent(agent)
        if not topics:
            return []
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise UsageError(f"limit must be a positive integer, not {limit!r}")
        t_placeholders = ",".join("?" for _ in topics)
        params: list[Any] = [agent_key, *topics]
        kind_clause = ""
        if kinds:
            k_placeholders = ",".join("?" for _ in kinds)
            kind_clause = f"AND m.kind IN ({k_placeholders})"
            params.extend(kinds)
        params.append(limit)
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"""
                SELECT m.id, m.topic, m.kind, m.subject, m.created_at
                FROM message_recipients r
                JOIN messages m ON m.id = r.message_id
                WHERE r.recipient = ?
                  AND r.delivery = 'to'
                  AND r.acked_at IS NULL
                  AND m.topic IN ({t_placeholders})
                  {kind_clause}
                ORDER BY m.id DESC
                LIMIT ?
                """,
                params,
            ).fetchall()
            return [
                {
                    "id": int(r["id"]),
                    "topic": r["topic"],
                    "kind": r["kind"],
                    "subject": r["subject"],
                    "created_at": float(r["created_at"]),
                }
                for r in rows
            ]
