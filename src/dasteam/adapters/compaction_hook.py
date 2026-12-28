# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Compaction lifecycle hooks for Claude Code (and reusable helpers for Codex).

- `SessionStart` (matcher `compact`): `dasteam hook compact <cli>` emits the restore block
  (`hookSpecificOutput.additionalContext`) with ids, states, and titles only.
- `PreCompact` (Claude only): `dasteam hook precompact claude` prints `summary_instructions`
  (capped at 10,000 characters) to steer the summarizer before compaction.
- `PostCompact`: `dasteam hook postcompact <cli>` records one compaction event in the store
  when `record = true`.

All handlers are strictly fail-open (exit 0 on any error or timeout, never block the CLI),
honor `DASTEAM_STOP_HOOK=off` / `DASTEAM_COMPACTION_HOOK=off`, read `[compaction]` live from
`config.toml`, and bound store waits to `HOOK_STORE_TIMEOUT_S` (400 ms).
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from typing import Any

from ..compaction import (
    COMPACT_HOOK_TIMEOUT_S,
    DEFAULT_SUMMARY_INSTRUCTIONS_TEXT,
    HOOK_STORE_TIMEOUT_S,
    build_restore_block,
    open_store_fast,
    resolve_instructions,
)
from ..config import DasteamConfig
from ..store.db import LocalStore
from ..util import host_name

COMPACTION_HOOK_CLIS = ("claude", "codex")
MAX_SUMMARY_INSTRUCTIONS_CHARS = 10_000
CODEX_MAX_RESTORE_CHARS = 6_000

_SESSION_ENV = {
    "claude": "CLAUDE_CODE_SESSION_ID",
    "codex": "CODEX_SESSION_ID",
}


def _enabled() -> bool:
    for var in ("DASTEAM_COMPACTION_HOOK", "DASTEAM_STOP_HOOK"):
        if os.environ.get(var, "").lower() in ("off", "0", "false"):
            return False
    return True


def _extract_session_id(cli: str, payload: dict[str, Any]) -> str:
    env_key = _SESSION_ENV.get(cli, "")
    sid = payload.get("session_id") or payload.get("sessionId") or (os.environ.get(env_key) if env_key else None)
    return str(sid).strip() if sid else ""


def _extract_subagent_fields(payload: dict[str, Any]) -> tuple[str, str]:
    """Extract sub-agent identifiers (`agent_id` / `agent_type`) from a hook payload."""
    agent_id = str(payload.get("agent_id") or payload.get("agentId") or "").strip()
    agent_type = str(payload.get("agent_type") or payload.get("agentType") or "").strip()
    return agent_id, agent_type


def _resolve_lookup_session_id(cli: str, payload: dict[str, Any]) -> str:
    """Return the store session key to look up, checking sub-agent identity before `session_id`.

    When a payload carries any sub-agent identifier (`agent_id` or `agent_type`), NEVER fall back
    to the parent's `session_id`: a bare `agent_type` returns `""`, and an unknown `agent_id`
    resolves to no active session so the hook prints nothing and records nothing.
    """
    agent_id, agent_type = _extract_subagent_fields(payload)
    if agent_id or agent_type:
        return agent_id
    return _extract_session_id(cli, payload)


def _extract_transcript_path(payload: dict[str, Any]) -> str | None:
    raw = payload.get("transcript_path") or payload.get("transcriptPath")
    return raw.strip() if isinstance(raw, str) and raw.strip() else None


def _extract_trigger(payload: dict[str, Any]) -> str:
    raw = str(payload.get("trigger") or payload.get("compact_trigger") or payload.get("source") or "").strip().lower()
    if raw == "manual":
        return "manual"
    return "automatic"


def _opt_nonneg_int(val: Any) -> int | None:
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        return None
    return val


def _extract_int_field(payload: dict[str, Any], *keys: str) -> int | None:
    sources: list[dict[str, Any]] = [payload]
    for nested in ("usage", "stats", "metrics"):
        sub = payload.get(nested)
        if isinstance(sub, dict):
            sources.append(sub)
    for src in sources:
        for key in keys:
            if key in src:
                val = _opt_nonneg_int(src[key])
                if val is not None:
                    return val
    return None


def _extract_summary_size(payload: dict[str, Any]) -> int | None:
    for key in ("compact_summary", "summary", "summary_text"):
        val = payload.get(key)
        if isinstance(val, str):
            return len(val)
    return _extract_int_field(payload, "summary_size", "summarySize")


def evaluate_compact(
    cli: str,
    payload: dict[str, Any],
    config: DasteamConfig,
    *,
    timeout_s: float = COMPACT_HOOK_TIMEOUT_S,
) -> dict[str, Any] | None:
    """Handle `SessionStart` (matcher `compact`): return hookSpecificOutput JSON or None."""
    if not _enabled() or cli not in COMPACTION_HOOK_CLIS:
        return None
    if not config.compaction.for_cli(cli).restore:
        return None
    sid = _resolve_lookup_session_id(cli, payload)
    if not sid:
        return None
    transcript_path = _extract_transcript_path(payload)
    max_chars = CODEX_MAX_RESTORE_CHARS if cli == "codex" else None

    started = time.monotonic()
    store = open_store_fast(config, timeout_s=timeout_s)
    try:
        sess = store.get_session(session_id=sid)
        block = build_restore_block(
            store,
            config,
            session_id=sid,
            cli=cli,
            transcript_path=transcript_path,
            max_chars=max_chars,
        )
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if config.compaction.for_cli(cli).record and sess and sess.get("state") == "active":
            try:
                store.update_compaction_restore(
                    session_id=sid,
                    restore_size=len(block) if block else 0,
                    elapsed_ms=elapsed_ms,
                    timed_out=False,
                    member=str(sess.get("agent_disp") or sess.get("agent") or ""),
                    cli=cli,
                    trigger=_extract_trigger(payload),
                )
            except Exception:
                pass
    finally:
        if isinstance(store, LocalStore):
            store.close()
    if not block:
        return None
    return {"hookSpecificOutput": {"hookEventName": "SessionStart", "additionalContext": block}}


def evaluate_precompact(cli: str, payload: dict[str, Any], config: DasteamConfig) -> str:
    """Handle `PreCompact` (Claude only): return summary instructions text (<=10,000 chars) or ''."""
    if not _enabled() or cli != "claude":
        return ""
    cfg = config.compaction.for_cli(cli)
    if cfg.summary_instructions.strip().lower() == "off":
        return ""
    sid = _resolve_lookup_session_id(cli, payload)
    if not sid:
        return ""

    store = open_store_fast(config, timeout_s=HOOK_STORE_TIMEOUT_S)
    try:
        sess = store.get_session(session_id=sid)
    finally:
        if isinstance(store, LocalStore):
            store.close()
    if not sess or sess.get("state") != "active":
        return ""

    agent_key = str(sess.get("agent") or "")
    name = str(sess.get("agent_disp") or agent_key)
    role = str(sess.get("role") or "member")
    topics = list(sess.get("topics") or [])
    team = ", ".join(topics) if topics else "(none)"
    host = str(sess.get("host") or host_name())
    is_subagent = bool(sess.get("parent_agent"))

    text = resolve_instructions(
        cfg.summary_instructions,
        default_text=DEFAULT_SUMMARY_INSTRUCTIONS_TEXT,
        name=name,
        role=role,
        team=team,
        cli=cli,
        host=host,
        is_subagent=is_subagent,
    )
    if len(text) > MAX_SUMMARY_INSTRUCTIONS_CHARS:
        text = text[:MAX_SUMMARY_INSTRUCTIONS_CHARS].rstrip()
    return text


def evaluate_postcompact(cli: str, payload: dict[str, Any], config: DasteamConfig) -> dict[str, Any] | None:
    """Handle `PostCompact`: record one compaction event in the store when `record = true`."""
    if not _enabled() or cli not in COMPACTION_HOOK_CLIS:
        return None
    if not config.compaction.for_cli(cli).record:
        return None
    sid = _resolve_lookup_session_id(cli, payload)
    if not sid:
        return None

    store = open_store_fast(config, timeout_s=HOOK_STORE_TIMEOUT_S)
    try:
        sess = store.get_session(session_id=sid)
        if not sess or sess.get("state") != "active":
            return None
        member = str(sess.get("agent_disp") or sess.get("agent") or "")
        if not member:
            return None
        return store.record_compaction(
            member=member,
            cli=cli,
            trigger=_extract_trigger(payload),
            summary_size=_extract_summary_size(payload),
            restore_size=_extract_int_field(payload, "restore_size", "restoreSize"),
            tokens_before=_extract_int_field(payload, "tokens_before", "tokensBefore", "pre_compact_tokens"),
            tokens_after=_extract_int_field(payload, "tokens_after", "tokensAfter", "post_compact_tokens"),
            session_id=sid,
            metadata={"source": "post-compact"},
        )
    finally:
        if isinstance(store, LocalStore):
            store.close()


def _record_compact_timeout(cli: str, payload: dict[str, Any], config: DasteamConfig, elapsed_ms: int) -> None:
    if not _enabled() or cli not in COMPACTION_HOOK_CLIS:
        return
    if not config.compaction.for_cli(cli).record:
        return
    sid = _extract_session_id(cli, payload)
    if not sid:
        return
    store = open_store_fast(config, timeout_s=HOOK_STORE_TIMEOUT_S)
    try:
        sess = store.get_session(session_id=sid)
        member = str((sess or {}).get("agent_disp") or (sess or {}).get("agent") or "")
        store.update_compaction_restore(
            session_id=sid,
            restore_size=0,
            elapsed_ms=elapsed_ms,
            timed_out=True,
            member=member or None,
            cli=cli,
            trigger=_extract_trigger(payload),
        )
    except Exception:
        pass
    finally:
        if isinstance(store, LocalStore):
            store.close()


def run_compaction_hook_cli(event: str, cli: str, config: DasteamConfig) -> int:
    """Read hook stdin JSON, execute compaction hook with bounded timeout, always fail open (exit 0).

    `compact` (`SessionStart`) gets 2 s (`COMPACT_HOOK_TIMEOUT_S`); `precompact` and `postcompact`
    keep 400 ms (`HOOK_STORE_TIMEOUT_S`).
    """
    result: list[Any] = []
    timeout_s = COMPACT_HOOK_TIMEOUT_S if event == "compact" else HOOK_STORE_TIMEOUT_S

    def evaluate() -> None:
        try:
            if event == "compact":
                result.append(evaluate_compact(cli, payload, config, timeout_s=timeout_s))
            elif event == "precompact":
                result.append(evaluate_precompact(cli, payload, config))
            elif event == "postcompact":
                result.append(evaluate_postcompact(cli, payload, config))
        except Exception:
            pass  # strictly fail open

    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            return 0
        started = time.monotonic()
        # Daemon thread ensures a slow/unreachable store never delays the CLI past timeout_s.
        worker = threading.Thread(target=evaluate, daemon=True)
        worker.start()
        worker.join(timeout_s)
        if worker.is_alive():
            if event == "compact":
                elapsed_ms = int((time.monotonic() - started) * 1000)
                _record_compact_timeout(cli, payload, config, elapsed_ms)
            return 0
        if not result or not result[0]:
            return 0
        if event == "compact":
            print(json.dumps(result[0]))
        elif event == "precompact":
            print(result[0])
    except Exception:
        pass  # strictly fail open
    return 0
