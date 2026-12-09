"""Detect the current agent CLI and its session."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

MODEL_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._:/@()+-]{0,79}")
SUPPORTED_CLIS = ("claude", "codex", "agy", "grok")


@dataclass
class CliSessionContext:
    cli: str                   # supported CLI name or script
    session_id: str | None     # top-level session identifier
    thread_id: str | None      # per-thread identifier (Codex)


def detect_cli_session() -> CliSessionContext:
    """Detect active agent CLI and session/thread IDs from environment variables."""
    if sid := os.environ.get("GROK_SESSION_ID", "").strip():
        return CliSessionContext(cli="grok", session_id=sid, thread_id=None)
    if os.environ.get("CLAUDE_CODE_SESSION_ID"):
        return CliSessionContext(
            cli="claude",
            session_id=os.environ["CLAUDE_CODE_SESSION_ID"].strip(),
            thread_id=None,
        )
    if os.environ.get("ANTIGRAVITY_CONVERSATION_ID"):
        return CliSessionContext(
            cli="agy",
            session_id=os.environ["ANTIGRAVITY_CONVERSATION_ID"].strip(),
            thread_id=None,
        )
    if os.environ.get("CODEX_SESSION_ID") or os.environ.get("CODEX_THREAD_ID"):
        sid = (os.environ.get("CODEX_SESSION_ID") or os.environ.get("CODEX_THREAD_ID") or "").strip()
        tid = (os.environ.get("CODEX_THREAD_ID") or "").strip() or None
        return CliSessionContext(cli="codex", session_id=sid or None, thread_id=tid)
    if os.environ.get("DASTEAM_SESSION_ID"):
        return CliSessionContext(
            cli=os.environ.get("DASTEAM_CLI", "script").strip() or "script",
            session_id=os.environ["DASTEAM_SESSION_ID"].strip(),
            thread_id=None,
        )
    return CliSessionContext(cli="script", session_id=None, thread_id=None)
