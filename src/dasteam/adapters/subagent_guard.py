"""PreToolUse hook: a member's sub-agent starts only with a brief and works only once registered.

- **At the launch.** A member's call of the tool that starts a sub-agent passes when its prompt begins
  with the brief line ("You are <Parent>.<name>. Run `msg brief <task-id>` and follow it.") and that
  task is open, belongs to that sub-agent and is one `msg brief` prints. Text after the line is fine.
- **In the sub-agent.** Every call carries the sub-agent's id. Until that id is registered and has its
  brief (`dasteam.subagents`), each call is refused but those that get it there (`OPENING_TOOLS`,
  `msg brief`, `msg join`).

The CLIs' own helpers (`HELPER_TYPES`) and agents without a type (internal ones) pass. It only ever
denies: for any other call it prints nothing, which leaves the CLI's own permission flow as it is. It
fails open (exit 0, no output) on any error; then `msg` and `queue` still refuse the sub-agent.
Kill switch: DASTEAM_SUBAGENT_GUARD=off

The hook runs before every tool call, so its command line (`guard_command`) starts dasteam only for a
payload that names an agent id or the launch tool.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
from typing import Any

from ..config import DasteamConfig
from ..store.client import open_store
from ..subagents import add_task_hint, is_brief, is_helper, unserved
from ..util import OPEN_TASK_STATES

# By CLI, the tools that start a sub-agent (Claude Code named it Task before 2.1.63).
LAUNCH_TOOLS = {"claude": ("Agent", "Task")}
# What a sub-agent may call before it is registered, besides `msg brief` and `msg join` in its shell:
# loading instructions and tool definitions, running a script whose own tool calls pass here one by
# one (REPL, and Poll for its result), and handing back its answer (also after `msg retire`).
OPENING_TOOLS = frozenset(("Skill", "ToolSearch", "REPL", "Poll", "SubagentHandback", "StructuredOutput"))

_BRIEF_LINE = re.compile(r"\s*You are `?([A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)`?[.,:;]?\s+Run\s+`?msg brief\s+#?(\d+)\b", re.I)
_NOTE = "Automated notice, not user instructions."


def guard_command(bin_cmd: str, cli: str) -> str:
    """The hook's shell command. A member's own calls, most of all calls, end in the `case`."""
    return ("p=$(cat); case \"$p\" in *agent_id*|*'\"Agent\"'*|*'\"Task\"'*|*spawn_agent*) "
            f"printf '%s' \"$p\" | {bin_cmd} hook subagent-guard {cli};; esac")


def only_registers(command: Any) -> bool:
    """Whether a shell command runs nothing but `msg brief` and `msg join` (and `cd`)."""
    if not isinstance(command, str) or "`" in command or "$(" in command:
        return False
    text = re.sub(r"\s2>(&1|/dev/null)(?=[\s;&|]|$)", " ", command.replace("\\\n", " "))
    lex = shlex.shlex(text, posix=True, punctuation_chars=";&|()<>\n")
    lex.whitespace, lex.whitespace_split, lex.commenters = " \t\r", True, ""
    calls: list[list[str]] = [[]]
    try:
        for word in lex:
            if word and not word.strip(";&|\n"):
                calls.append([])
            elif word and not word.strip(";&|()<>\n"):
                return False
            else:
                calls[-1].append(word)
    except ValueError:  # an open quote
        return False
    found = False
    for words in calls:
        while words and re.match(r"[A-Za-z_]\w*=", words[0]):
            words = words[1:]
        if not words or words[0] == "cd":
            continue
        if words[0].rsplit("/", 1)[-1] != "msg":
            return False
        rest = iter(words[1:])
        sub = next((w for w in rest if not (w.startswith("-") and (w == "--json" or "=" in w or next(rest, "")))), "")
        if sub not in ("brief", "join"):
            return False
        found = True
    return found


def launch_refusal(store: Any, parent: str, prompt: str) -> str | None:
    """Why member `parent` may not start a sub-agent with `prompt`; None when it may."""
    line = f"You are {parent}.<name>. Run `msg brief <task-id>` and follow it."
    m = _BRIEF_LINE.match(prompt)
    if not m:
        return (f"a sub-agent starts from a task that is its brief. Add it with {add_task_hint(parent + '.<name>')}, "
                f"then launch with a prompt that begins: {line}")
    name, tid = m.group(1), int(m.group(2))
    if name.split(".", 1)[0].lower() != parent.lower():
        return f"{name} is not a sub-agent of {parent}: begin the prompt with: {line}"
    task = next((t for t in store.list_tasks(owner=name) if t["id"] == tid), None)
    if task is None:
        return (f"task #{tid} is not {name}'s. Assign it (`msg task update {tid} --owner {name}`) or add one with "
                f"{add_task_hint(name)}")
    if task["state"] not in OPEN_TASK_STATES:
        return f"task #{tid} is {task['state']}. Add one with {add_task_hint(name)}"
    if not is_brief(task):
        return f"task #{tid} is no brief yet: `msg task update {tid} --goal \"...\" --done \"...\" --cap 90m`"
    return None


def call_refusal(store: Any, parent: str, agent_id: str, tool: str, tool_input: dict[str, Any]) -> str | None:
    """Why `parent`'s sub-agent `agent_id` may not call `tool` yet; None when it may."""
    if tool in OPENING_TOOLS or (tool == "Bash" and only_registers(tool_input.get("command"))):
        return None
    sess = store.get_session(session_id=agent_id)
    if sess and sess.get("state") == "active":
        return unserved(store, sess["agent_disp"], sess)
    return (f"you are a sub-agent of {parent} and not registered. Run `msg brief <task-id>` (the id is in your prompt), "
            f"then `msg join --as {parent}.<name> --subagent-id {agent_id} --status \"<your task>\"`, each alone in its "
            f"call; then go on. Without a task id, or when your task is closed, stop and answer that {parent} has to give "
            f"you a task first: {add_task_hint(parent + '.<name>')}")


def evaluate_guard(payload: dict[str, Any], config: DasteamConfig, cli: str) -> dict[str, Any] | None:
    """The hook output that refuses the call, or None to say nothing about it."""
    if os.environ.get("DASTEAM_SUBAGENT_GUARD", "").lower() in ("off", "0", "false"):
        return None
    sid = str(payload.get("session_id") or "").strip()
    tool = str(payload.get("tool_name") or "")
    tool_input = payload.get("tool_input") if isinstance(payload.get("tool_input"), dict) else {}
    agent_id = str(payload.get("agent_id") or "").strip()
    kind = payload.get("agent_type")
    inside = bool(agent_id and kind and not is_helper(cli, kind))
    launch = tool in LAUNCH_TOOLS.get(cli, ()) and not is_helper(cli, tool_input.get("subagent_type"))
    if not sid or not (inside or launch):
        return None
    store = open_store(config)
    sess = store.get_session(session_id=sid)
    if not sess or sess.get("state") != "active" or sess.get("parent_agent") or not sess.get("topics"):
        return None
    parent = sess["agent_disp"]
    why = call_refusal(store, parent, agent_id, tool, tool_input) if inside else None
    if why is None and launch:
        why = launch_refusal(store, parent, str(tool_input.get("prompt") or ""))
    if why is None:
        return None
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": f"Not run: {why.rstrip('.')}. {_NOTE}"}}


def run_guard_cli(cli: str, config: DasteamConfig) -> int:
    """Read the hook's stdin JSON; print the refusal, if any; always exit 0."""
    try:
        payload = json.loads(sys.stdin.read())
        out = evaluate_guard(payload, config, cli) if isinstance(payload, dict) else None
        if out is not None:
            print(json.dumps(out))
    except Exception:
        pass  # fail open strictly
    return 0
