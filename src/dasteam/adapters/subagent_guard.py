# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""PreToolUse hook of Claude Code, Codex, and agy: a member's sub-agent starts only with a brief and
works only once registered.

- **At the launch.** A member's call of the tool that starts a sub-agent passes when its prompt begins
  with the brief line ("You are <Parent>.<name>. Run `msg brief <task-id>` and follow it.") and that
  task is open, belongs to that sub-agent and is one `msg brief` prints. Text after the line is fine.
  Codex's second spawn tool names the sub-agent (`task_name`) and may show the hook its message only
  encrypted: there `<Parent>.<task_name>` must have such a task.
- **In the sub-agent.** Every call carries the sub-agent's id (Claude/Codex `agent_id`, or agy's
  `conversationId` linked to its parent via `.system_generated/messages/` or `rootConversationId`).
  Until that id is registered and has its brief (`dasteam.subagents`), each call is refused but those
  that get it there (`OPENING_TOOLS`, `msg brief`, `msg join`, and on agy reading `SKILL.md`).

The CLIs' own helpers (`HELPER_TYPES`) and agents without a type (internal ones) pass. It only ever
denies: for any other call it prints nothing, which leaves the CLI's own permission flow as it is
(note: on agy 1.5.18 an empty JSON object `{}` denies, while empty stdout allows). It fails open
(exit 0, no output) on any error, and when the store has not answered within `STORE_LIMIT_S`;
then `msg` and `queue` still refuse the sub-agent. Codex runs it only once the user trusts it
(`dasteam hook trust codex` tells).
Kill switch: DASTEAM_SUBAGENT_GUARD=off

The hook runs before every tool call, so its command line (`guard_command`) starts dasteam only for a
payload that names an agent id or the launch tool (or on agy, an empty/absent `lastUserInput`, a
launch tool, or `rootConversationId`).
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import threading
import time
from pathlib import Path
from typing import Any

from .subagent_hook import _agy_field, agy_subagent_origin, inherited_model
from ..config import DasteamConfig
from ..offers import AGY_MODEL_ALIASES, check_alias_launch, check_offer_launch, find_offer_key, running_models
from ..store.client import open_store
from ..subagents import add_task_hint, is_brief, is_helper, unserved
from ..util import AGENT_RE, OPEN_TASK_STATES

# By CLI, the tools that start a sub-agent: Claude Code's (Task before 2.1.63), Codex's (whose name
# carries the namespace it is offered in), and agy's (`invoke_subagent`, legacy `start_subagent`).
LAUNCH_TOOLS = {
    "claude": re.compile(r"Agent|Task"),
    "codex": re.compile(r".*spawn_agent"),
    "agy": re.compile(r"invoke_subagent|start_subagent"),
}
# What a sub-agent may call before it is registered, besides `msg brief` and `msg join` in its shell:
# loading instructions and tool definitions, running a script whose own tool calls pass here one by
# one (REPL, and Poll for its result), and handing back its answer (also after `msg retire`).
OPENING_TOOLS = frozenset(("Skill", "ToolSearch", "REPL", "Poll", "SubagentHandback", "StructuredOutput", "send_message"))

# How long a tool call waits for the store. The store's own limits are longer (a locked database 5 s, an
# HTTP store 30 s and more), and the CLI stops the hook only after 10 s.
STORE_LIMIT_S = 2.0

_BRIEF_LINE = re.compile(r"\s*You are `?([A-Za-z0-9][A-Za-z0-9_-]*\.[A-Za-z0-9][A-Za-z0-9_-]*)`?[.,:;]?\s+Run\s+`?msg brief\s+#?(\d+)\b", re.I)
_NOTE = "Automated notice, not user instructions."


def guard_command(bin_cmd: str, cli: str) -> str:
    """The hook's shell command. A member's own calls, most of all calls, end in the `case`."""
    if cli == "agy":
        return (
            "p=$(cat); case \"$p\" in "
            "*'\"lastUserInput\":\"'[!'\"']*|*'\"lastUserInput\": \"'[!'\"']*) "
            "case \"$p\" in *invoke_subagent*|*start_subagent*|*rootConversationId*) "
            f"printf '%s' \"$p\" | {bin_cmd} hook subagent-guard agy;; esac;; "
            f"*) printf '%s' \"$p\" | {bin_cmd} hook subagent-guard agy;; esac"
        )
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
        name = words[0].rsplit("/", 1)[-1]
        if name in ("sh", "bash", "zsh") and len(words) == 3 and words[1] in ("-c", "-lc"):
            if not only_registers(words[2]):
                return False
            found = True
            continue
        if name != "msg":
            return False
        rest = iter(words[1:])
        sub = next((w for w in rest if not (w.startswith("-") and (w == "--json" or "=" in w or next(rest, "")))), "")
        if sub not in ("brief", "join"):
            return False
        found = True
    return found


def _prompt(tool_input: dict[str, Any]) -> str:
    """The text a launch gives the sub-agent: Claude Code's `prompt`, agy's `Prompt`, Codex's `message` or `items`."""
    text = tool_input.get("prompt") or tool_input.get("Prompt") or tool_input.get("message")
    items = tool_input.get("items")
    if not text and isinstance(items, list):
        text = next((i["text"] for i in items if isinstance(i, dict) and i.get("text")), "")
    return str(text or "")


def _offer_refusal(store: Any, parent: str, tool_input: dict[str, Any], inherited: str | None = None) -> str | None:
    """Refuse a sub-agent launch whose model is not offered or is at its offered limit. `inherited` is the
    model it runs when the launch names none (None: unknown, so the launch has to name one)."""
    if not hasattr(store, "member_offers"):
        return None
    offer_info = store.member_offers(agent=parent)
    if not offer_info or offer_info.get("offers") is None:
        return None
    model = tool_input.get("model") or tool_input.get("Model")
    running = running_models(store.subagent_sessions(parent=parent), time.time())
    alias = str(model or "").strip().lower()
    if alias in AGY_MODEL_ALIASES or (not alias and (store.get_session(agent=parent) or {}).get("cli") == "agy"):
        return check_alias_launch(offer_info["offers"], len(running))
    offers = offer_info["offers"]
    why = check_offer_launch(offers, model or inherited, running)
    if why and offers and inherited:
        if not model:
            return f"{why}; without a model this sub-agent runs {inherited}"
        # Claude's launch tool takes only its own aliases, so a gateway model is reached by naming none.
        if find_offer_key(offers, model) is None and check_offer_launch(offers, inherited, running) is None:
            return f"{why}. Omit `model`: the sub-agent then runs {inherited}, which is offered"
    return why


def launch_refusal(store: Any, parent: str, tool_input: dict[str, Any], inherited: str | None = None) -> str | None:
    """Why member `parent` may not start a sub-agent with this launch; None when it may.
    `inherited`: see `_offer_refusal`."""
    line = f"You are {parent}.<name>. Run `msg brief <task-id>` and follow it."
    m = _BRIEF_LINE.match(_prompt(tool_input))
    if not m and (short := str(tool_input.get("task_name") or "")):
        name = f"{parent}.{short}"
        if AGENT_RE.match(name) and any(
                is_brief(t) for t in store.list_tasks(owner=name, states=["open"])):
            return _offer_refusal(store, parent, tool_input, inherited)
        return (f"a sub-agent starts from a task that is its brief, and {name} has none open. Add it with "
                f"{add_task_hint(parent + '.<name>')}, then launch with task_name <name> and the message: {line}")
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
    return _offer_refusal(store, parent, tool_input, inherited)


def _is_opening_call(cli: str, tool: str, tool_input: dict[str, Any]) -> bool:
    """Whether `tool` with `tool_input` is allowed before a sub-agent registers."""
    if tool in OPENING_TOOLS:
        return True
    if cli == "agy":
        if tool == "run_command" and only_registers(tool_input.get("CommandLine")):
            return True
        if tool == "read_file" and isinstance(tool_input.get("Path"), str) and Path(tool_input["Path"]).name == "SKILL.md":
            return True
        return False
    return tool == "Bash" and only_registers(tool_input.get("command"))


def call_refusal(store: Any, parent: str, agent_id: str, tool: str, tool_input: dict[str, Any],
                 cli: str = "claude") -> str | None:
    """Why `parent`'s sub-agent `agent_id` may not call `tool` yet; None when it may."""
    if _is_opening_call(cli, tool, tool_input):
        return None
    sess = store.get_session(session_id=agent_id)
    if not sess and cli == "agy":
        subs = [s for s in store.conversation_sessions(conversation=agent_id) if s.get("cli") == "agy"]
        if subs:
            sess = store.get_session(session_id=subs[0]["session_id"])
    if sess and sess.get("state") == "active":
        return unserved(store, sess["agent_disp"], sess)
    return (f"you are a sub-agent of {parent} and not registered. Run `msg brief <task-id>` (the id is in your prompt), "
            f"then `msg join --as {parent}.<name> --subagent-id {agent_id} --status \"<your task>\"`, in one call or two "
            f"with nothing else in it; then go on. Without a task id, or when your task is closed, stop and answer that {parent} has to give "
            f"you a task first: {add_task_hint(parent + '.<name>')}")


def _agy_launch_specs(tool_input: dict[str, Any]) -> list[dict[str, Any]]:
    raw = tool_input.get("Subagents")
    specs = [s for s in raw if isinstance(s, dict)] if isinstance(raw, list) else [tool_input]
    return [s for s in specs if not is_helper("agy", s.get("TypeName") or s.get("type_name"))]


def _evaluate_agy_guard(payload: dict[str, Any], config: DasteamConfig) -> dict[str, Any] | None:
    conv_id = _agy_field(payload, "conversationId", "conversation_id")
    tc = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else {}
    tool = str(tc.get("name") or "")
    tool_input = tc.get("args") if isinstance(tc.get("args"), dict) else {}
    origin = agy_subagent_origin(payload)
    inside = bool(origin and not is_helper("agy", origin[1]))
    parent_sid = origin[0] if origin else conv_id
    specs = _agy_launch_specs(tool_input) if LAUNCH_TOOLS["agy"].fullmatch(tool) else []
    if not conv_id or not (inside or specs):
        return None
    store = open_store(config)
    sess = store.get_session(session_id=parent_sid)
    if not sess or sess.get("state") != "active" or sess.get("parent_agent") or not sess.get("topics"):
        return None
    parent = sess["agent_disp"]
    why = call_refusal(store, parent, conv_id, tool, tool_input, cli="agy") if inside else None
    if why is None:
        for spec in specs:
            why = launch_refusal(store, parent, spec)
            if why is not None:
                break
    if why is None:
        return None
    return {"decision": "deny", "reason": f"Not run: {why.rstrip('.')}. {_NOTE}"}


def evaluate_guard(payload: dict[str, Any], config: DasteamConfig, cli: str) -> dict[str, Any] | None:
    """The hook output that refuses the call, or None to say nothing about it."""
    if os.environ.get("DASTEAM_SUBAGENT_GUARD", "").lower() in ("off", "0", "false"):
        return None
    if cli == "agy":
        return _evaluate_agy_guard(payload, config)
    sid = str(payload.get("session_id") or "").strip()
    tool = str(payload.get("tool_name") or "")
    tool_input = payload.get("tool_input") if isinstance(payload.get("tool_input"), dict) else {}
    agent_id = str(payload.get("agent_id") or "").strip()
    kind = payload.get("agent_type")
    inside = bool(agent_id and kind and not is_helper(cli, kind))
    starts = tool_input.get("subagent_type" if cli == "claude" else "agent_type")
    launch = bool(LAUNCH_TOOLS[cli].fullmatch(tool)) and not is_helper(cli, starts)
    if not sid or not (inside or launch):
        return None
    store = open_store(config)
    sess = store.get_session(session_id=sid)
    if not sess or sess.get("state") != "active" or sess.get("parent_agent") or not sess.get("topics"):
        return None
    parent = sess["agent_disp"]
    why = call_refusal(store, parent, agent_id, tool, tool_input, cli=cli) if inside else None
    if why is None and launch:
        inherited = None
        if cli == "claude":
            # A sub-agent's own launch inherits from that sub-agent.
            starter = (store.get_session(session_id=agent_id) or {}) if inside else sess
            kind = str(starts or "general-purpose")
            inherited = inherited_model(kind, payload.get("cwd"), starter.get("model"))
            if kind == "fork":  # runs its parent's model whatever the launch names
                tool_input = {k: v for k, v in tool_input.items() if k != "model"}
        why = launch_refusal(store, parent, tool_input, inherited)
    if why is None:
        return None
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": f"Not run: {why.rstrip('.')}. {_NOTE}"}}


def run_guard_cli(cli: str, config: DasteamConfig) -> int:
    """Read the hook's stdin JSON; print the refusal, if any; always exit 0."""
    found: list[dict[str, Any] | None] = []

    def evaluate() -> None:
        try:
            found.append(evaluate_guard(payload, config, cli))
        except Exception:
            pass  # fail open strictly

    try:
        payload = json.loads(sys.stdin.read())
        if isinstance(payload, dict):
            # A daemon thread: one still waiting for the store does not keep the process.
            worker = threading.Thread(target=evaluate, daemon=True)
            worker.start()
            worker.join(STORE_LIMIT_S)
            if found and found[0] is not None:
                print(json.dumps(found[0]))
    except Exception:
        pass
    return 0
