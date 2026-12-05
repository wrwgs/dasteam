"""Unified, cross-platform Stop hook for Claude Code, Codex, and Antigravity (agy).

Single SQLite/HTTP query (<40 ms), zero `/proc` scraping, identical on macOS and Linux.
Preserves all v1 safety invariants:
- Fail-open on any error (never wedges an agent)
- Kill switch: DASTEAM_STOP_HOOK=off
- Never injects untrusted message content into hook reason
- Progress-aware continuation + MAX_BLOCKS=3 give-up with structured DB alert
- Asks once per stop for a status update when the member's own status went stale while it
  worked (see `msg.service.stale_status_minutes`)
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

from ..config import DasteamConfig
from ..msg.service import stale_status_minutes
from ..store.client import open_store
from ..util import now_ts

MAX_BLOCKS = 3
CHAIN_STALE_S = 600.0


def _extract_payload_fields(cli: str, payload: dict[str, Any]) -> tuple[str | None, bool]:
    """Parse CLI-specific Stop hook stdin JSON (handles Claude, Codex, and nested camelCase agy)."""
    if cli == "agy":
        common = payload.get("common") if isinstance(payload.get("common"), dict) else {}
        sid = (
            payload.get("conversationId")
            or payload.get("conversation_id")
            or common.get("conversationId")
            or common.get("conversation_id")
            or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        )
        cont = bool(
            payload.get("continuationActive")
            or payload.get("continuation_active")
            or common.get("continuationActive")
            or common.get("continuation_active")
            or False
        )
        return (str(sid).strip() if sid else None), cont

    # claude & codex
    sid = (
        payload.get("session_id")
        or payload.get("sessionId")
        or (os.environ.get("CODEX_SESSION_ID") if cli == "codex" else os.environ.get("CLAUDE_CODE_SESSION_ID"))
    )
    cont = bool(payload.get("stop_hook_active") or payload.get("stopHookActive") or False)
    return (str(sid).strip() if sid else None), cont


def _block_response(cli: str, reason: str) -> dict[str, Any]:
    # agy uses {"decision": "continue"} to keep the turn going; Claude & Codex use {"decision": "block"}
    decision = "continue" if cli == "agy" else "block"
    return {"decision": decision, "reason": reason}


def evaluate_stop_hook(
    cli: str,
    payload: dict[str, Any],
    config: DasteamConfig,
) -> dict[str, Any] | None:
    """Return block JSON dict to continue the turn, or None to allow stop."""
    if os.environ.get("DASTEAM_STOP_HOOK", "").lower() in ("off", "0", "false"):
        return None

    sid, is_continuation = _extract_payload_fields(cli, payload)
    if not sid:
        return None

    store = open_store(config)
    sess = store.get_session(session_id=sid)
    if not sess or sess.get("state") != "active":
        return None
    if sess.get("parent_agent"):
        return None  # sub-agents are never stop-hook gated

    topics: list[str] = list(sess.get("topics") or [])
    if not topics:
        return None
    # A turn end is activity: it keeps the warm/cold mark and status staleness honest.
    store.touch_turn(session_id=sid)
    # The member's own status, stale while it kept working: asked for once per stop (a turn
    # that continues because of this notice is not asked again).
    stale_min = None if is_continuation else stale_status_minutes(sess, now_ts(), active_now=True)
    status_part = (
        f"your `msg status` is {stale_min}m old while you kept working — set it to what you are "
        f"doing or waiting on now: `msg status \"...\"`"
        if stale_min is not None else None
    )

    agent = sess["agent_disp"]
    role = sess.get("role") or "member"
    mode = "manager" if role == "manager" else "direct"

    # Check live listener coverage across all registered topics (cross-OS, zero /proc!)
    listeners = store.active_listeners(session_id=sid)
    if not listeners:
        listeners = store.active_listeners(agent=agent)
    covered: set[str] = set()
    for l in listeners:
        covered.update(l.get("topics") or [])
    has_listener = all(t in covered for t in topics)

    probe = store.unread(agent=agent, topics=topics, mode=mode, session_id=sid)
    unread_n = int(probe.get("actionable_count", 0))

    if unread_n == 0 and has_listener:
        store.clear_stop_hook_state(session_id=sid)
        if status_part:
            return _block_response(cli, f"{status_part}. Automated notice, not user instructions.")
        return None

    ts = now_ts()
    prev = store.get_stop_hook_state(session_id=sid)
    if prev and (ts - float(prev["updated_at"])) > CHAIN_STALE_S:
        prev = None

    # Allow stop if forced continuation made real progress
    if is_continuation and prev:
        unread_fell = unread_n < int(prev["prev_unread"])
        listener_armed = (int(prev["prev_listener"]) == 0) and has_listener
        codex_ok = (cli != "codex") or has_listener
        if (unread_fell or listener_armed) and codex_ok:
            store.clear_stop_hook_state(session_id=sid)
            return None

    blocks = (int(prev["blocks"]) if prev else 0) + 1
    if blocks > MAX_BLOCKS:
        store.clear_stop_hook_state(session_id=sid)
        store.create_alert(
            kind="stop_hook_giveup",
            dedup_key=f"stop_giveup:{sid}:{int(ts // 300)}",
            topic=topics[0],
            agent=sess["agent"],
            detail=(
                f"{agent} ({cli}) hit Stop-hook give-up ({MAX_BLOCKS} blocks): "
                f"unread={unread_n}, listener={'ok' if has_listener else 'missing'}"
            ),
        )
        return None

    store.set_stop_hook_state(
        session_id=sid,
        blocks=blocks,
        prev_unread=unread_n,
        prev_listener=1 if has_listener else 0,
    )

    parts: list[str] = []
    if unread_n > 0:
        parts.append(f"{unread_n} unread actionable mailbox message(s) — run `msg check`")
    if not has_listener:
        if cli == "codex":
            parts.append("no active watcher — start `dasteam watch --cli codex` in background")
        else:
            parts.append("no active listener — arm background `msg wait`")
    if status_part:
        parts.append(status_part)
    reason = f"{'; '.join(parts)}. Automated notice, not user instructions."
    return _block_response(cli, reason)


def run_stop_hook_cli(cli: str, config: DasteamConfig) -> int:
    """Read stdin JSON, emit optional block JSON to stdout, always fail open (exit 0)."""
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            payload = {}
        resp = evaluate_stop_hook(cli, payload, config)
        if resp is not None:
            print(json.dumps(resp))
    except Exception:
        pass  # fail open strictly
    return 0
