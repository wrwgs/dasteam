# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Compaction event recording and listing. A mixin of `LocalStore` (`store/db.py`)."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from ..util import UsageError, now_ts, validate_agent

VALID_COMPACTION_TRIGGERS = ("manual", "automatic")
# Window for pairing a SessionStart(compact) row with its sibling PostCompact row for the
# same session_id, regardless of which hook fires first.
COMPACTION_PAIR_WINDOW_S = 60.0


def _opt_nonneg_int(name: str, value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise UsageError(f"{name} must be a non-negative integer, not {value!r}")
    return value


def _compaction_dict(row: sqlite3.Row) -> dict[str, Any]:
    raw_meta = row["metadata_json"]
    try:
        metadata = json.loads(raw_meta) if raw_meta else None
    except json.JSONDecodeError:
        metadata = None
    return {
        "id": int(row["id"]),
        "member": row["member"],
        "member_disp": row["member_disp"],
        "cli": row["cli"],
        "trigger": row["trigger"],
        "summary_size": row["summary_size"],
        "restore_size": row["restore_size"],
        "tokens_before": row["tokens_before"],
        "tokens_after": row["tokens_after"],
        "session_id": row["session_id"],
        "step_index": row["step_index"],
        "metadata": metadata,
        "created_at": float(row["created_at"]),
    }


def _clear_pending_restore(conn: sqlite3.Connection, sid: str) -> None:
    """Clear any `pending_restore` flags on compaction rows for `sid`."""
    rows = conn.execute(
        """
        SELECT id, metadata_json FROM compactions
        WHERE session_id = ? AND metadata_json LIKE '%"pending_restore": true%'
        """,
        (sid,),
    ).fetchall()
    for r in rows:
        try:
            m = json.loads(r["metadata_json"]) if r["metadata_json"] else {}
        except json.JSONDecodeError:
            continue
        if isinstance(m, dict) and m.pop("pending_restore", None) is not None:
            conn.execute(
                "UPDATE compactions SET metadata_json = ? WHERE id = ?",
                (json.dumps(m, sort_keys=True), int(r["id"])),
            )


class CompactionsMixin:
    """Store methods for recording and listing context compaction events."""

    def record_compaction(
        self,
        *,
        member: str,
        cli: str,
        trigger: str,
        summary_size: int | None = None,
        restore_size: int | None = None,
        tokens_before: int | None = None,
        tokens_after: int | None = None,
        session_id: str | None = None,
        step_index: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Record one compaction event and return it as a JSON-serializable dict."""
        member_key, member_disp = validate_agent(member)
        cli_val = str(cli or "").strip().lower()
        if not cli_val:
            raise UsageError("cli must be a non-empty string")
        trigger_val = str(trigger or "").strip().lower()
        if trigger_val not in VALID_COMPACTION_TRIGGERS:
            raise UsageError(
                f"invalid trigger {trigger!r} (expected {'|'.join(VALID_COMPACTION_TRIGGERS)})"
            )
        summary_sz = _opt_nonneg_int("summary_size", summary_size)
        restore_sz = _opt_nonneg_int("restore_size", restore_size)
        tok_before = _opt_nonneg_int("tokens_before", tokens_before)
        tok_after = _opt_nonneg_int("tokens_after", tokens_after)
        step_idx = _opt_nonneg_int("step_index", step_index)
        sid = str(session_id).strip() if session_id is not None and str(session_id).strip() else None
        if metadata is not None and not isinstance(metadata, dict):
            raise UsageError("metadata must be a dict or None")
        meta_json = json.dumps(metadata, sort_keys=True) if metadata is not None else None
        ts = now_ts()

        with self._tx(write=True) as conn:
            # If SessionStart(compact) ran before PostCompact (e.g. Claude Code), it inserted a
            # `compact-hook` row with summary_size=NULL. Merge this PostCompact event into that
            # recent row instead of inserting a duplicate pair.
            if sid and (metadata is None or metadata.get("source") == "post-compact"):
                cutoff = ts - COMPACTION_PAIR_WINDOW_S
                pair = conn.execute(
                    """
                    SELECT * FROM compactions
                    WHERE session_id = ? AND summary_size IS NULL AND created_at >= ?
                    ORDER BY id DESC LIMIT 1
                    """,
                    (sid, cutoff),
                ).fetchone()
                if pair is not None:
                    raw_meta = pair["metadata_json"]
                    try:
                        pair_meta = json.loads(raw_meta) if raw_meta else {}
                    except json.JSONDecodeError:
                        pair_meta = {}
                    if not isinstance(pair_meta, dict):
                        pair_meta = {}
                    if pair_meta.get("source") == "compact-hook":
                        merged_meta = dict(pair_meta)
                        if metadata:
                            merged_meta.update(metadata)
                        merged_res = pair["restore_size"] if pair["restore_size"] is not None else restore_sz
                        if merged_res is not None:
                            merged_meta.pop("pending_restore", None)
                        merged_tok_before = pair["tokens_before"] if pair["tokens_before"] is not None else tok_before
                        merged_tok_after = pair["tokens_after"] if pair["tokens_after"] is not None else tok_after
                        merged_step = pair["step_index"] if pair["step_index"] is not None else step_idx
                        conn.execute(
                            """
                            UPDATE compactions
                            SET trigger = ?, summary_size = ?, restore_size = ?,
                                tokens_before = ?, tokens_after = ?, step_index = ?,
                                metadata_json = ?
                            WHERE id = ?
                            """,
                            (
                                trigger_val,
                                summary_sz,
                                merged_res,
                                merged_tok_before,
                                merged_tok_after,
                                merged_step,
                                json.dumps(merged_meta, sort_keys=True),
                                int(pair["id"]),
                            ),
                        )
                        updated = conn.execute("SELECT * FROM compactions WHERE id = ?", (int(pair["id"]),)).fetchone()
                        return _compaction_dict(updated)

            cur = conn.execute(
                """
                INSERT INTO compactions(
                    member, member_disp, cli, trigger,
                    summary_size, restore_size, tokens_before, tokens_after,
                    session_id, step_index, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    member_key,
                    member_disp,
                    cli_val,
                    trigger_val,
                    summary_sz,
                    restore_sz,
                    tok_before,
                    tok_after,
                    sid,
                    step_idx,
                    meta_json,
                    ts,
                ),
            )
            row = conn.execute("SELECT * FROM compactions WHERE id = ?", (cur.lastrowid,)).fetchone()
            return _compaction_dict(row)

    def list_compactions(
        self,
        *,
        member: str | None = None,
        cli: str | None = None,
        since: float | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """List recorded compaction events, newest first."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise UsageError(f"limit must be a positive integer, not {limit!r}")
        clauses: list[str] = []
        params: list[Any] = []
        if member is not None:
            member_key, _ = validate_agent(member)
            clauses.append("member = ?")
            params.append(member_key)
        if cli is not None:
            cli_val = str(cli).strip().lower()
            if not cli_val:
                raise UsageError("cli must be a non-empty string")
            clauses.append("cli = ?")
            params.append(cli_val)
        if since is not None:
            clauses.append("created_at >= ?")
            params.append(float(since))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM compactions {where} ORDER BY id DESC LIMIT ?",
                params,
            ).fetchall()
            return [_compaction_dict(r) for r in rows]

    def update_compaction_restore(
        self,
        *,
        session_id: str,
        restore_size: int | None = None,
        elapsed_ms: int | None = None,
        timed_out: bool = False,
        member: str | None = None,
        cli: str | None = None,
        trigger: str = "automatic",
        compaction_id: int | None = None,
    ) -> dict[str, Any] | None:
        """Record `restore_size`, `elapsed_ms`, and `timed_out` for a compaction restore run.

        When `compaction_id` is given, updates that exact row for `session_id` regardless of age.
        Otherwise updates the newest compaction row for `session_id` without a recorded
        `restore_size` inside `COMPACTION_PAIR_WINDOW_S`; if none exists, inserts a new
        `compact-hook` compaction row when `member` and `cli` are provided.
        Always clears any `pending_restore` mark for `session_id` so a restore is delivered once.
        """
        sid = str(session_id or "").strip()
        if not sid:
            raise UsageError("session_id must be a non-empty string")
        restore_sz = _opt_nonneg_int("restore_size", restore_size)
        elapsed = _opt_nonneg_int("elapsed_ms", elapsed_ms)
        timed = bool(timed_out)
        cid = _opt_nonneg_int("compaction_id", compaction_id)

        ts = now_ts()
        cutoff = ts - COMPACTION_PAIR_WINDOW_S

        with self._tx(write=True) as conn:
            if cid is not None:
                row = conn.execute(
                    "SELECT * FROM compactions WHERE id = ? AND session_id = ?",
                    (cid, sid),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT * FROM compactions
                    WHERE session_id = ? AND restore_size IS NULL AND created_at >= ?
                    ORDER BY id DESC LIMIT 1
                    """,
                    (sid, cutoff),
                ).fetchone()
            if row is not None:
                raw_meta = row["metadata_json"]
                try:
                    meta = json.loads(raw_meta) if raw_meta else {}
                except json.JSONDecodeError:
                    meta = {}
                if not isinstance(meta, dict):
                    meta = {}
                meta.pop("pending_restore", None)
                if elapsed is not None:
                    meta["restore_elapsed_ms"] = elapsed
                meta["restore_timed_out"] = timed
                conn.execute(
                    """
                    UPDATE compactions
                    SET restore_size = ?, metadata_json = ?
                    WHERE id = ?
                    """,
                    (restore_sz, json.dumps(meta, sort_keys=True), int(row["id"])),
                )
                _clear_pending_restore(conn, sid)
                updated = conn.execute("SELECT * FROM compactions WHERE id = ?", (int(row["id"]),)).fetchone()
                return _compaction_dict(updated)

            _clear_pending_restore(conn, sid)
            if cid is not None or not member or not cli:
                return None
            member_key, member_disp = validate_agent(member)
            cli_val = str(cli).strip().lower()
            trigger_val = str(trigger or "automatic").strip().lower()
            if trigger_val not in VALID_COMPACTION_TRIGGERS:
                trigger_val = "automatic"
            meta = {"source": "compact-hook", "restore_timed_out": timed}
            if elapsed is not None:
                meta["restore_elapsed_ms"] = elapsed
            cur = conn.execute(
                """
                INSERT INTO compactions(
                    member, member_disp, cli, trigger,
                    summary_size, restore_size, tokens_before, tokens_after,
                    session_id, step_index, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, NULL, ?, NULL, NULL, ?, NULL, ?, ?)
                """,
                (member_key, member_disp, cli_val, trigger_val, restore_sz, sid, json.dumps(meta, sort_keys=True), now_ts()),
            )
            created = conn.execute("SELECT * FROM compactions WHERE id = ?", (cur.lastrowid,)).fetchone()
            return _compaction_dict(created)

    def claim_pending_compaction_restore(self, *, session_id: str) -> dict[str, Any] | None:
        """Atomically consume any pending post-compact restore mark for `session_id`.

        Uses a read-only fast path so the common case (no pending mark) takes no write lock.
        When one or more rows are marked, clears `pending_restore` from all of them and returns
        the newest row dict so the standing-context block is printed at most once.
        """
        sid = str(session_id or "").strip()
        if not sid:
            raise UsageError("session_id must be a non-empty string")
        cutoff = now_ts() - 3 * 86400
        with self._tx(write=False) as conn:
            hit = conn.execute(
                """
                SELECT 1 FROM compactions
                WHERE created_at >= ? AND session_id = ? AND metadata_json LIKE '%"pending_restore": true%'
                LIMIT 1
                """,
                (cutoff, sid),
            ).fetchone()
            if hit is None:
                return None
        with self._tx(write=True) as conn:
            rows = conn.execute(
                """
                SELECT * FROM compactions
                WHERE created_at >= ? AND session_id = ? AND metadata_json LIKE '%"pending_restore": true%'
                ORDER BY id DESC
                """,
                (cutoff, sid),
            ).fetchall()
            if not rows:
                return None
            target_dict: dict[str, Any] | None = None
            for r in rows:
                try:
                    m = json.loads(r["metadata_json"]) if r["metadata_json"] else {}
                except json.JSONDecodeError:
                    continue
                if not isinstance(m, dict) or not m.get("pending_restore"):
                    continue
                m.pop("pending_restore", None)
                conn.execute(
                    "UPDATE compactions SET metadata_json = ? WHERE id = ?",
                    (json.dumps(m, sort_keys=True), int(r["id"])),
                )
                if target_dict is None:
                    d = _compaction_dict(r)
                    d["metadata"] = m
                    target_dict = d
            return target_dict
