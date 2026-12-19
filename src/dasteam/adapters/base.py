"""Detect the current agent CLI and its session."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

MODEL_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._:/@()+-]{0,79}")
SUPPORTED_CLIS = ("claude", "codex", "agy", "grok")


@dataclass
class CliSessionContext:
    cli: str                   # supported CLI name or script
    session_id: str | None     # top-level session identifier
    thread_id: str | None      # per-thread identifier (Codex)
    is_subagent: bool = False  # a child sharing its parent's top-level session identifier


# The variables `detect_cli_session` reads: they name the agent session a process runs in.
AGENT_SESSION_ENV = (
    "GROK_SESSION_ID",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_CHILD_SESSION",
    "ANTIGRAVITY_CONVERSATION_ID",
    "CODEX_SESSION_ID",
    "CODEX_THREAD_ID",
    "DASTEAM_SESSION_ID",
    "DASTEAM_CLI",
)
# What else names an agent to `queue` and `msg`: the explicit identity override.
AGENT_IDENTITY_ENV = (*AGENT_SESSION_ENV, "DASTEAM_AS")


def without_agent_identity(env: Mapping[str, str]) -> dict[str, str]:
    """A copy of `env` that names no agent session or identity: for jobs and services, which
    run on their own and must not act as the agent that happened to start them."""
    return {k: v for k, v in env.items() if k not in AGENT_IDENTITY_ENV}


def detect_cli_session() -> CliSessionContext:
    """Detect active agent CLI and session/thread IDs from environment variables."""
    env = {k: os.environ.get(k, "") for k in AGENT_SESSION_ENV}  # a variable missing from the list fails here
    if sid := env["GROK_SESSION_ID"].strip():
        return CliSessionContext(cli="grok", session_id=sid, thread_id=None)
    if env["CLAUDE_CODE_SESSION_ID"]:
        return CliSessionContext(cli="claude", session_id=env["CLAUDE_CODE_SESSION_ID"].strip(), thread_id=None,
                                 is_subagent=bool(env["CLAUDE_CODE_CHILD_SESSION"]))
    if env["ANTIGRAVITY_CONVERSATION_ID"]:
        return CliSessionContext(cli="agy", session_id=env["ANTIGRAVITY_CONVERSATION_ID"].strip(), thread_id=None)
    if env["CODEX_SESSION_ID"] or env["CODEX_THREAD_ID"]:
        sid = (env["CODEX_SESSION_ID"] or env["CODEX_THREAD_ID"]).strip()
        tid = env["CODEX_THREAD_ID"].strip() or None
        return CliSessionContext(cli="codex", session_id=sid or None, thread_id=tid)
    if env["DASTEAM_SESSION_ID"]:
        return CliSessionContext(
            cli=env["DASTEAM_CLI"].strip() or "script",
            session_id=env["DASTEAM_SESSION_ID"].strip(),
            thread_id=None,
        )
    return CliSessionContext(cli="script", session_id=None, thread_id=None)
