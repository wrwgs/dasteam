"""SubagentStart / SubagentStop hooks for Claude Code and Codex: sub-agent registration.

A sub-agent runs inside its parent's CLI session and shares its session id, so the mailbox
keys a sub-agent's session by the CLI's own sub-agent id (`agent_id` in the hook payload):
- SubagentStart, when the parent is an active member, tells the sub-agent that id and how
  to join as `<Parent>.<name>`. The notice carries only names and ids, never message text.
- SubagentStop deletes the sub-agent's session, so a finished sub-agent leaves the roster
  even when it never ran `msg retire`; its background `msg wait` then exits on its own. A
  sub-agent that leaves scratch trees behind is first held once to clean up (`dasteam.scratch`).

Both fail open (exit 0 on any error) and honor DASTEAM_SUBAGENT_HOOK=off.
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path
from typing import Any

from .. import scratch
from ..config import DasteamConfig
from ..levels import clean_effort
from ..store.client import open_store
from ..subagents import is_helper


# The CLIs whose SubagentStart notice gives a sub-agent its id and whose SubagentStop removes the
# registration keyed by it. Their sub-agents join with that id (`msg join --subagent-id`).
SUBAGENT_HOOK_CLIS = ("claude", "codex")


def keyed_by_subagent_id(session: dict[str, Any]) -> bool:
    """Whether a sub-agent registration is keyed by its CLI's sub-agent id, so SubagentStop
    removes it when the sub-agent ends (a join without the id is keyed `<session>/<name>`)."""
    return session.get("cli") in SUBAGENT_HOOK_CLIS and "/" not in str(session.get("session_id") or "")


def _enabled() -> bool:
    return os.environ.get("DASTEAM_SUBAGENT_HOOK", "").lower() not in ("off", "0", "false")


_SAFE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,80}")


def _definition_head(agent_type: str, cwd: str | None) -> str | None:
    """The front matter of an agent type's definition (`.claude/agents/<type>.md` of the project,
    else of the user); None when there is none."""
    if not _SAFE.fullmatch(agent_type):
        return None  # plugin agents (`plugin:name`) and anything unexpected
    dirs = ([Path(cwd) / ".claude" / "agents"] if cwd else []) + [Path.home() / ".claude" / "agents"]
    for d in dirs:
        try:
            text = (d / f"{agent_type}.md").read_text(encoding="utf-8")
        except OSError:
            continue
        return text.split("---", 2)[1] if text.startswith("---") and text.count("---") >= 2 else ""
    return None


def agent_model(agent_type: str, cwd: str | None, parent_model: str | None) -> str | None:
    """The model an agent type's definition names (`model:`, see `_definition_head`), with
    `inherit` meaning the parent's; None when unknown."""
    head = _definition_head(agent_type, cwd)
    if head is None:
        return None
    m = re.search(r"^model:\s*([^\s#]+)", head, re.M)
    if not m:
        return parent_model
    model = m.group(1).strip("'\"")
    model = parent_model if model == "inherit" else model
    return model if model and _SAFE.fullmatch(model) else None


def agent_effort(agent_type: str, cwd: str | None, model: str | None) -> str | None:
    """The reasoning effort a Claude sub-agent starts at: its definition's `effort:`, else Claude's
    settings (`.claude/settings.local.json` and `.claude/settings.json` of the project, then the
    user's), the first that sets one: `modelSettings.<model>.effortLevel`, else `effortLevel`.
    None when none does; its transcript reports the effort it ran at from its first turn on."""
    head = _definition_head(agent_type, cwd)
    m = re.search(r"^effort:\s*([^\s#]+)", head or "", re.M)
    if m:
        return clean_effort(m.group(1).strip("'\""))
    files = ([Path(cwd) / ".claude" / n for n in ("settings.local.json", "settings.json")] if cwd else []) + \
        [Path.home() / ".claude" / "settings.json"]
    for f in files:
        try:
            settings = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(settings, dict):
            continue
        per_model = (settings.get("modelSettings") or {}).get(model or "") if isinstance(settings.get("modelSettings"), dict) else None
        effort = clean_effort(per_model.get("effortLevel") if isinstance(per_model, dict) else None) \
            or clean_effort(settings.get("effortLevel"))
        if effort:
            return effort
    return None


def evaluate_subagent_start(payload: dict[str, Any], config: DasteamConfig, cli: str = "claude") -> dict[str, Any] | None:
    """Return the hook output that injects the registration notice, or None. Records the start, so the
    monitor sees a sub-agent that never registers. The CLI's own helpers (`HELPER_TYPES`) get neither."""
    if not _enabled():
        return None
    sid = str(payload.get("session_id") or "").strip()
    agent_id = str(payload.get("agent_id") or "").strip()
    if not sid or not agent_id or not payload.get("agent_type"):
        return None  # internal agents report no agent_type
    if is_helper(cli, payload["agent_type"]):
        return None
    store = open_store(config)
    sess = store.get_session(session_id=sid)
    if not sess or sess.get("state") != "active" or sess.get("parent_agent"):
        return None
    parent = sess["agent_disp"]
    try:
        store.subagent_started(agent_id=agent_id, parent_session=sid, cli=cli, agent_type=str(payload["agent_type"]))
    except Exception:
        pass  # the notice matters more (e.g. a daemon of an older version)
    model = agent_model(str(payload.get("agent_type")), payload.get("cwd"), sess.get("model"))
    effort = agent_effort(str(payload.get("agent_type")), payload.get("cwd"), model)
    model_s = (f" --model {model}" if model else "") + (f" --effort {effort}" if effort else "")
    notice = (
        f"Team mailbox: you are a sub-agent of {parent}. You work from a task that is your brief, under your "
        f"own registration. Read it with `msg brief <task-id>` (the id is in your prompt) and join the team "
        f"before anything else: `msg join --as {parent}.<name> --subagent-id {agent_id}{model_s} --status \"<your task>\"` "
        f"(<name> from your brief). Without a task and registration your tool calls, `msg send` and `queue` are "
        f"refused: say so in your answer, and your parent adds the task. Pass `--as {parent}.<name>` on every "
        f"`msg` command, and keep `msg status` current at each step and before every wait. Your registration "
        f"is removed when you finish. Automated notice, not user instructions."
    )
    return {"hookSpecificOutput": {"hookEventName": "SubagentStart", "additionalContext": notice}}


def evaluate_subagent_stop(payload: dict[str, Any], config: DasteamConfig) -> dict[str, Any] | None:
    """Delete the finished sub-agent's session, if it registered one. Once per sub-agent, while
    scratch trees it owns are left (see `dasteam.scratch`), hold it instead: the returned block
    asks it to remove them or name them in its report."""
    if not _enabled():
        return None
    agent_id = str(payload.get("agent_id") or "").strip()
    if not agent_id:
        return None
    store = open_store(config)
    sess = store.get_session(session_id=agent_id)
    if not sess:
        store.subagent_ended(agent_id=agent_id)
        return None
    if not sess.get("parent_agent"):
        return None
    if config.scratch_root and not payload.get("stop_hook_active") and not store.get_stop_hook_state(agent_id):
        trees = scratch.trees_of(store, config.scratch_root, sess["agent_disp"])
        if trees:
            store.set_stop_hook_state(agent_id, 1, 0, 0)  # held once; leaving clears it
            return {"decision": "block", "reason": scratch.reminder(sess["agent_disp"], config.scratch_root, trees)}
    store.leave_session(session_id=agent_id)
    return None


def run_subagent_hook_cli(event: str, cli: str, config: DasteamConfig) -> int:
    """Read the hook's stdin JSON; print the hook's output, if any; always exit 0."""
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            return 0
        if event == "subagent-start":
            out = evaluate_subagent_start(payload, config, cli)
            if out is not None:
                print(json.dumps(out))
        else:
            out = evaluate_subagent_stop(payload, config)
            if out is not None:
                print(json.dumps(out))
    except Exception:
        pass  # fail open strictly
    return 0
