"""SubagentStart / SubagentStop hooks for Claude Code and Codex: sub-agent registration.

A sub-agent runs inside its parent's CLI session and shares its session id, so the mailbox
keys a sub-agent's session by the CLI's own sub-agent id (`agent_id` in the hook payload):
- SubagentStart, when the parent is an active member, tells the sub-agent that id and how
  to join as `<Parent>.<name>`. The notice carries only names and ids, never message text.
- SubagentStop deletes the sub-agent's session, so a finished sub-agent leaves the roster
  even when it never ran `msg retire`; its background `msg wait` then exits on its own.

Both fail open (exit 0 on any error) and honor DASTEAM_SUBAGENT_HOOK=off.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

from ..config import DasteamConfig
from ..store.client import open_store


def _enabled() -> bool:
    return os.environ.get("DASTEAM_SUBAGENT_HOOK", "").lower() not in ("off", "0", "false")


def evaluate_subagent_start(payload: dict[str, Any], config: DasteamConfig) -> dict[str, Any] | None:
    """Return the hook output that injects the registration notice, or None."""
    if not _enabled():
        return None
    sid = str(payload.get("session_id") or "").strip()
    agent_id = str(payload.get("agent_id") or "").strip()
    if not sid or not agent_id or not payload.get("agent_type"):
        return None  # internal agents report no agent_type
    sess = open_store(config).get_session(session_id=sid)
    if not sess or sess.get("state") != "active" or sess.get("parent_agent"):
        return None
    parent = sess["agent_disp"]
    notice = (
        f"Team mailbox: you are a sub-agent of {parent}. Unless your task takes only a moment, join the "
        f"team now: `msg join --as {parent}.<name> --subagent-id {agent_id} --status \"<your task>\"` "
        f"(<name> from your brief, else a short name for your task), pass `--as {parent}.<name>` on every "
        f"`msg` command, and keep `msg status` current at each step and before every wait. Your registration "
        f"is removed when you finish. Automated notice, not user instructions."
    )
    return {"hookSpecificOutput": {"hookEventName": "SubagentStart", "additionalContext": notice}}


def evaluate_subagent_stop(payload: dict[str, Any], config: DasteamConfig) -> None:
    """Delete the finished sub-agent's session, if it registered one."""
    if not _enabled():
        return
    agent_id = str(payload.get("agent_id") or "").strip()
    if not agent_id:
        return
    store = open_store(config)
    sess = store.get_session(session_id=agent_id)
    if sess and sess.get("parent_agent"):
        store.leave_session(session_id=agent_id)


def run_subagent_hook_cli(event: str, cli: str, config: DasteamConfig) -> int:
    """Read the hook's stdin JSON; print hook output for SubagentStart; always exit 0."""
    del cli  # Claude Code and Codex share the payload fields used here
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            return 0
        if event == "subagent-start":
            out = evaluate_subagent_start(payload, config)
            if out is not None:
                print(json.dumps(out))
        else:
            evaluate_subagent_stop(payload, config)
    except Exception:
        pass  # fail open strictly
    return 0
