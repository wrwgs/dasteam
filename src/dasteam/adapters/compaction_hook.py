# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Compaction lifecycle hooks for Claude Code, Codex, and agy.

- `SessionStart` (matcher `compact`): `dasteam hook compact <cli>` emits the restore block
  (`hookSpecificOutput.additionalContext`) with ids, states, and titles only.
- `PreInvocation` (agy): `dasteam hook compact agy` detects a new `CHECKPOINT` in
  `transcriptPath`, records compaction metrics once, and emits `injectSteps`.
- `PreCompact` (Claude only): `dasteam hook precompact claude` prints `summary_instructions`
  (capped at 10,000 characters) to steer the summarizer before compaction.
- `PostCompact`: `dasteam hook postcompact <cli>` records one compaction event in the store
  when `record = true`.

All handlers are strictly fail-open (exit 0 on any error or timeout, never block the CLI),
honor `DASTEAM_STOP_HOOK=off` / `DASTEAM_COMPACTION_HOOK=off`, read `[compaction]` live from
`config.toml`, and bound store waits to `HOOK_STORE_TIMEOUT_S` (400 ms) or
`COMPACT_HOOK_TIMEOUT_S` (2 s for `compact`).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any

from ..compaction import (
    CODEX_MAX_RESTORE_CHARS,
    COMPACT_HOOK_TIMEOUT_S,
    DEFAULT_SUMMARY_INSTRUCTIONS_TEXT,
    HOOK_STORE_TIMEOUT_S,
    build_restore_block,
    open_store_fast,
    resolve_instructions,
)
from ..config import DasteamConfig
from ..store.db import LocalStore
from ..util import atomic_write_text, host_name

COMPACTION_HOOK_CLIS = ("claude", "codex", "agy")
MAX_SUMMARY_INSTRUCTIONS_CHARS = 10_000
MAX_COMPACT_TRACE_BYTES = 262_144
AGY_TRANSCRIPT_TAIL_BYTES = 65_536
AGY_FULL_TRANSCRIPT_TAIL_BYTES = 262_144
_SAFE_STATE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,120}$")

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
    sid = (
        payload.get("session_id")
        or payload.get("sessionId")
        or (payload.get("conversationId") or payload.get("conversation_id") if cli == "agy" else None)
        or (os.environ.get(env_key) if env_key else None)
    )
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


def _agy_state_path(config: DasteamConfig, conversation_id: str) -> Path:
    safe_id = (
        conversation_id
        if _SAFE_STATE_ID_RE.match(conversation_id)
        else hashlib.sha256(conversation_id.encode("utf-8")).hexdigest()[:32]
    )
    return config.home / "compaction_state" / f"agy-{safe_id}.json"


def _read_agy_last_checkpoint(path: Path) -> int | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    return _opt_nonneg_int(data.get("last_checkpoint_step_index"))


def _write_agy_last_checkpoint(path: Path, step_index: int) -> None:
    try:
        atomic_write_text(path, json.dumps({"last_checkpoint_step_index": int(step_index)}) + "\n")
    except OSError:
        pass


def _read_tail_records(path: Path, tail_bytes: int) -> list[dict[str, Any]]:
    """Read and parse complete JSON object lines from the tail of `path` (fail-open)."""
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            start = max(0, size - tail_bytes)
            fh.seek(start)
            raw = fh.read()
    except OSError:
        return []
    if start > 0:
        nl = raw.find(b"\n")
        raw = raw[nl + 1:] if nl >= 0 else b""
    records: list[dict[str, Any]] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line.decode("utf-8", errors="replace"))
        except ValueError:
            continue
        if isinstance(obj, dict):
            records.append(obj)
    return records


def _extract_agy_text_len(rec: dict[str, Any]) -> int | None:
    for key in ("content", "summary", "text"):
        val = rec.get(key)
        if isinstance(val, str):
            return len(val)
    return None


def _extract_agy_tokens_before(rec: dict[str, Any]) -> int | None:
    sources: list[dict[str, Any]] = [rec]
    for nested in ("usage", "stats", "metrics"):
        sub = rec.get(nested)
        if isinstance(sub, dict):
            sources.append(sub)
    for src in sources:
        inp = _opt_nonneg_int(src.get("input_tokens"))
        cache = _opt_nonneg_int(src.get("cache_read_tokens"))
        if inp is not None or cache is not None:
            return (inp or 0) + (cache or 0)
    return None


def _agy_full_checkpoint_content_len(transcript_path: Path, step_index: int) -> int | None:
    if transcript_path.name != "transcript.jsonl":
        return None
    full_path = transcript_path.with_name("transcript_full.jsonl")
    if not full_path.is_file():
        return None
    for rec in reversed(_read_tail_records(full_path, AGY_FULL_TRANSCRIPT_TAIL_BYTES)):
        if rec.get("type") == "CHECKPOINT" and _opt_nonneg_int(rec.get("step_index")) == step_index:
            return _extract_agy_text_len(rec)
    return None


def _agy_prev_is_manual_compact(prev: dict[str, Any] | None) -> bool:
    if not prev or prev.get("type") != "USER_INPUT":
        return False
    for key in ("content", "text", "user_input", "message"):
        val = prev.get(key)
        if isinstance(val, str) and "/compact" in val:
            return True
    try:
        return "/compact" in json.dumps(prev)
    except (TypeError, ValueError):
        return False


def _find_latest_agy_checkpoint(transcript_path: str | None) -> dict[str, Any] | None:
    """Return metadata for the newest `CHECKPOINT` in the tail of `transcript_path`, or None."""
    if not transcript_path:
        return None
    tp = Path(transcript_path)
    records = _read_tail_records(tp, AGY_TRANSCRIPT_TAIL_BYTES)
    if not records:
        return None
    for idx in range(len(records) - 1, -1, -1):
        rec = records[idx]
        if rec.get("type") != "CHECKPOINT":
            continue
        step_index = _opt_nonneg_int(rec.get("step_index"))
        if step_index is None:
            return None
        summary_size = _agy_full_checkpoint_content_len(tp, step_index)
        if summary_size is None:
            summary_size = _extract_agy_text_len(rec)
        prev = records[idx - 1] if idx > 0 else None
        trigger = "manual" if _agy_prev_is_manual_compact(prev) else "automatic"
        return {
            "step_index": step_index,
            "summary_size": summary_size,
            "tokens_before": _extract_agy_tokens_before(rec),
            "trigger": trigger,
        }
    return None


def evaluate_compact_agy(
    payload: dict[str, Any],
    config: DasteamConfig,
    *,
    timeout_s: float = COMPACT_HOOK_TIMEOUT_S,
) -> dict[str, Any] | None:
    """Handle `agy` `PreInvocation`: detect a new `CHECKPOINT`, record once, emit `injectSteps`."""
    if not _enabled():
        return None
    cid = _resolve_lookup_session_id("agy", payload)
    if not cid:
        return None
    transcript_path = _extract_transcript_path(payload)
    ckpt = _find_latest_agy_checkpoint(transcript_path)
    if ckpt is None:
        return None
    state_path = _agy_state_path(config, cid)
    last_idx = _read_agy_last_checkpoint(state_path)
    if last_idx is not None and ckpt["step_index"] <= last_idx:
        return None

    cfg = config.compaction.for_cli("agy")
    if not cfg.restore and not cfg.record:
        return None

    started = time.monotonic()
    store = open_store_fast(config, timeout_s=timeout_s)
    try:
        sess = store.get_session(session_id=cid)
        if not sess or sess.get("state") != "active":
            return None
        block = ""
        elapsed_ms = 0
        if cfg.restore:
            block = build_restore_block(
                store,
                config,
                session_id=cid,
                cli="agy",
                transcript_path=transcript_path,
            )
            elapsed_ms = int((time.monotonic() - started) * 1000)
        if cfg.record:
            member = str(sess.get("agent_disp") or sess.get("agent") or "")
            if member:
                meta: dict[str, Any] = {"source": "pre-invocation", "restore_timed_out": False}
                if cfg.restore:
                    meta["restore_elapsed_ms"] = elapsed_ms
                try:
                    store.record_compaction(
                        member=member,
                        cli="agy",
                        trigger=ckpt["trigger"],
                        summary_size=ckpt["summary_size"],
                        restore_size=len(block) if block else 0,
                        tokens_before=ckpt["tokens_before"],
                        session_id=cid,
                        step_index=ckpt["step_index"],
                        metadata=meta,
                    )
                except Exception:
                    pass
    finally:
        if isinstance(store, LocalStore):
            store.close()
    _write_agy_last_checkpoint(state_path, ckpt["step_index"])
    if not (cfg.restore and block):
        return None
    return {"injectSteps": [{"systemMessage": {"systemMessage": block}}]}


def _compact_trace_path(config: DasteamConfig) -> Path:
    return config.home / "compaction_state" / "compact-trace.jsonl"


def _trace_compact_skip(
    config: DasteamConfig,
    *,
    cli: str,
    reason: str,
    payload: dict[str, Any],
    sess: dict[str, Any] | None = None,
) -> None:
    """Append a metadata-only early-return record for `evaluate_compact()` (fail-open).

    Records only names and boolean flags — never session ids, tokens, prompts, or bodies.
    """
    try:
        agent_id, agent_type = _extract_subagent_fields(payload)
        raw_sid = _extract_session_id(cli, payload)
        rec: dict[str, Any] = {
            "ts": round(time.time(), 3),
            "cli": cli,
            "reason": reason,
            "has_sid": bool(raw_sid),
            "has_agent_id": bool(agent_id),
            "has_agent_type": bool(agent_type),
            "has_session": sess is not None,
            "is_subagent": bool(sess and sess.get("parent_agent")),
            "session_active": bool(sess and sess.get("state") == "active"),
            "payload_keys": sorted(str(k) for k in payload.keys()),
        }
        path = _compact_trace_path(config)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            if path.is_file() and path.stat().st_size > MAX_COMPACT_TRACE_BYTES:
                path.unlink()
        except OSError:
            pass
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, sort_keys=True) + "\n")
    except OSError:
        pass


def evaluate_compact(
    cli: str,
    payload: dict[str, Any],
    config: DasteamConfig,
    *,
    timeout_s: float = COMPACT_HOOK_TIMEOUT_S,
) -> dict[str, Any] | None:
    """Handle `SessionStart` (matcher `compact`) or `agy` `PreInvocation`."""
    if cli == "agy":
        return evaluate_compact_agy(payload, config, timeout_s=timeout_s)
    if not _enabled() or cli not in COMPACTION_HOOK_CLIS:
        return None
    if not config.compaction.for_cli(cli).restore:
        return None
    sid = _resolve_lookup_session_id(cli, payload)
    if not sid:
        _trace_compact_skip(config, cli=cli, reason="no_lookup_sid", payload=payload)
        return None
    transcript_path = _extract_transcript_path(payload)
    max_chars = CODEX_MAX_RESTORE_CHARS if cli == "codex" else None

    started = time.monotonic()
    store = open_store_fast(config, timeout_s=timeout_s)
    try:
        sess = store.get_session(session_id=sid)
        if not sess:
            _trace_compact_skip(config, cli=cli, reason="session_not_found", payload=payload, sess=None)
            return None
        if sess.get("state") != "active":
            _trace_compact_skip(config, cli=cli, reason="session_inactive", payload=payload, sess=sess)
            return None
        block = build_restore_block(
            store,
            config,
            session_id=sid,
            cli=cli,
            transcript_path=transcript_path,
            max_chars=max_chars,
        )
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if config.compaction.for_cli(cli).record:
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
        _trace_compact_skip(config, cli=cli, reason="empty_block", payload=payload, sess=sess)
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
    if not _enabled() or cli not in ("claude", "codex"):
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
        restore_size = _extract_int_field(payload, "restore_size", "restoreSize")
        meta: dict[str, Any] = {"source": "post-compact"}
        if (
            sess.get("parent_agent")
            and restore_size is None
            and config.compaction.for_cli(cli).restore
        ):
            meta["pending_restore"] = True
        return store.record_compaction(
            member=member,
            cli=cli,
            trigger=_extract_trigger(payload),
            summary_size=_extract_summary_size(payload),
            restore_size=restore_size,
            tokens_before=_extract_int_field(payload, "tokens_before", "tokensBefore", "pre_compact_tokens"),
            tokens_after=_extract_int_field(payload, "tokens_after", "tokensAfter", "post_compact_tokens"),
            session_id=sid,
            metadata=meta,
        )
    finally:
        if isinstance(store, LocalStore):
            store.close()


def _record_compact_timeout(cli: str, payload: dict[str, Any], config: DasteamConfig, elapsed_ms: int) -> None:
    if not _enabled() or cli not in ("claude", "codex"):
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
    emit_empty_obj = event == "compact" and cli == "agy"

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
            if emit_empty_obj:
                print("{}")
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
            if emit_empty_obj:
                print("{}")
            return 0
        if not result or not result[0]:
            if emit_empty_obj:
                print("{}")
            return 0
        if event == "compact":
            print(json.dumps(result[0]))
        elif event == "precompact":
            print(result[0])
    except Exception:
        if emit_empty_obj:
            print("{}")
    return 0
