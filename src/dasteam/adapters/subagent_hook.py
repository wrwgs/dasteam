# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""SubagentStart / SubagentStop hooks (Claude Code, Codex) and SessionStart / PostToolUse hooks (agy): sub-agent registration.

A sub-agent runs inside its parent's CLI session (Claude Code, Codex) or in its own conversation
linked to its parent (agy), so the mailbox keys a sub-agent's session by the CLI's sub-agent id
(`agent_id` on Claude Code/Codex, `conversationId` on agy):
- SubagentStart (Claude Code/Codex) or SessionStart (agy), when the parent is an active member,
  tells the sub-agent that id and how to join as `<Parent>.<name>`, and records the start so the
  monitor sees a sub-agent that never registers. The notice carries only names and ids, never
  message text.
- SubagentStop (Claude Code/Codex) deletes the sub-agent's session, so a finished sub-agent leaves
  the roster even when it never ran `msg retire`; its background `msg wait` then exits on its own. A
  sub-agent that leaves scratch trees behind is first held once to clean up (`dasteam.scratch`).
  One that has an unfinished queue job or a PR or run watch is kept registered instead: SubagentStop
  also fires when it ends its turn to wait on them, and the CLI resumes it when they finish.
  agy has no SubagentStop event (its Stop fires after every turn), so registered agy sub-agents
  leave via `msg retire`, parent leave, the monitor's idle sweep, or the parent's `PostToolUse`
  hook on `manage_subagents` (`kill` / `kill_all`), which also clears pending `subagent_starts` rows
  because agy does not fire `Stop` on a killed child.

All fail open (exit 0 on any error) and honor DASTEAM_SUBAGENT_HOOK=off.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import threading
from pathlib import Path
from typing import Any

from .base import MODEL_NAME_RE
from .transcript import codex_session_model_effort, transcript_model_effort
from .. import scratch
from ..config import DasteamConfig
from ..levels import clean_effort
from ..store.client import open_store
from ..store.db import LocalStore
from ..subagents import is_helper


# The CLIs whose SubagentStart notice gives a sub-agent its id and whose SubagentStop removes the
# registration keyed by it. Their sub-agents join with that id (`msg join --subagent-id`).
SUBAGENT_HOOK_CLIS = ("claude", "codex")

# How long a hook call waits for the store before failing open.
STORE_LIMIT_S = 2.0


def keyed_by_subagent_id(session: dict[str, Any]) -> bool:
    """Whether a sub-agent registration is keyed by its CLI's sub-agent id, so SubagentStop
    removes it when the sub-agent ends (a join without the id is keyed `<session>/<name>`)."""
    return session.get("cli") in SUBAGENT_HOOK_CLIS and "/" not in str(session.get("session_id") or "")


def _enabled() -> bool:
    return os.environ.get("DASTEAM_SUBAGENT_HOOK", "").lower() not in ("off", "0", "false")


_SAFE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,80}")
_AGY_LAUNCH_RE = re.compile(r"invoke_subagent|start_subagent")


def _agy_field(payload: dict[str, Any], *keys: str) -> str:
    common = payload.get("common") if isinstance(payload.get("common"), dict) else {}
    for src in (payload, common):
        for k in keys:
            v = src.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
    return ""


def _agy_type_from_args(raw_args: Any) -> str:
    args = raw_args
    if isinstance(raw_args, str):
        try:
            args = json.loads(raw_args)
        except ValueError:
            return "subagent"
    if not isinstance(args, dict):
        return "subagent"
    t = args.get("TypeName") or args.get("type_name")
    if not t and isinstance(args.get("Subagents"), list):
        for spec in args["Subagents"]:
            if isinstance(spec, dict) and (spec.get("TypeName") or spec.get("type_name")):
                t = spec.get("TypeName") or spec.get("type_name")
                break
    return str(t).strip() if isinstance(t, str) and t.strip() else "subagent"


def agy_subagent_origin(payload: dict[str, Any]) -> tuple[str, str] | None:
    """Return `(parent_conversation_id, agent_type)` when an agy hook payload belongs to a sub-agent,
    else None. Reads the launch message written to `<artifactDirectoryPath>/.system_generated/messages/`
    (present from SessionStart onward on agy 1.5.18+), falling back to `rootConversationId` (1.5.22+)."""
    conv_id = _agy_field(payload, "conversationId", "conversation_id")
    art = _agy_field(payload, "artifactDirectoryPath", "artifact_directory_path")
    if art:
        mdir = Path(art) / ".system_generated" / "messages"
        if mdir.is_dir():
            files: list[Path] = []
            for d in (mdir, mdir / "undelivered"):
                if d.is_dir():
                    files.extend(p for p in d.iterdir() if p.is_file() and p.suffix == ".json" and p.name != "read.json")
            files.sort(key=lambda p: (p.stat().st_mtime if p.exists() else 0.0, p.name))
            for p in files[:32]:
                try:
                    data = json.loads(p.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if not isinstance(data, dict):
                    continue
                if conv_id and data.get("recipient") and str(data["recipient"]).strip() != conv_id:
                    continue
                sm = data.get("sourceMetadata") if isinstance(data.get("sourceMetadata"), dict) else {}
                tool_meta = sm.get("tool") if isinstance(sm.get("tool"), dict) else {}
                tc = tool_meta.get("toolCall") if isinstance(tool_meta.get("toolCall"), dict) else {}
                if not _AGY_LAUNCH_RE.fullmatch(str(tc.get("name") or "")):
                    continue
                parent_sid = str(tool_meta.get("conversationId") or data.get("sender") or "").strip()
                if parent_sid and parent_sid != conv_id:
                    return parent_sid, _agy_type_from_args(tc.get("argumentsJson"))
    root_id = _agy_field(payload, "rootConversationId", "root_conversation_id")
    if conv_id and root_id and root_id != conv_id:
        kind = _agy_field(payload, "agentType", "agent_type") or "subagent"
        return root_id, kind
    return None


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
    `inherit` meaning the parent's and none named the default; None when unknown."""
    head = _definition_head(agent_type, cwd)
    if head is None:
        return None
    m = re.search(r"^model:\s*([^\s#]+)", head, re.M)
    if not m:
        return _default_model(parent_model)
    model = m.group(1).strip("'\"")
    model = parent_model if model == "inherit" else model
    return model if model and _SAFE.fullmatch(model) else None


def _default_model(parent_model: str | None) -> str | None:
    """What a Claude sub-agent runs when neither its launch nor its definition names a model."""
    env = os.environ.get("CLAUDE_CODE_SUBAGENT_MODEL", "").strip()
    return env if env and env != "inherit" else parent_model


def inherited_model(agent_type: str, cwd: str | None, parent_model: str | None) -> str | None:
    """The model a Claude sub-agent runs when its launch names none: its definition's, and for Claude's
    own general types, which have no definition file, the default. None when unknown."""
    if agent_type == "fork":
        return parent_model
    if agent_type in ("general-purpose", "claude") and _definition_head(agent_type, cwd) is None:
        return _default_model(parent_model)
    return agent_model(agent_type, cwd, parent_model)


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


def _format_model_flags(model: str | None, effort: str | None) -> str:
    return (f" --model {shlex.quote(model)}" if model else "") + (f" --effort {effort}" if effort else "")


def _agy_start_model_effort(payload: dict[str, Any]) -> tuple[str | None, str | None]:
    """An agy sub-agent's own model from its SessionStart payload or local transcript, when concrete.
    Never falls back to the parent's model or `'auto'` so `msg join` can read the sub-agent's real
    model from its transcript."""
    tpath = _agy_field(payload, "transcriptPath", "transcript_path")
    if not tpath:
        art = _agy_field(payload, "artifactDirectoryPath", "artifact_directory_path")
        if art:
            cand = Path(art) / ".system_generated" / "logs" / "transcript.jsonl"
            if cand.is_file():
                tpath = str(cand)
    if tpath:
        model, effort = transcript_model_effort(tpath)
        if model:
            return model, effort
    model = _agy_field(payload, "modelName", "model_name")
    if model and model.lower() != "auto" and MODEL_NAME_RE.fullmatch(model):
        return model, None
    return None, None


def _codex_start_model_effort(
    payload: dict[str, Any], agent_id: str, sess: dict[str, Any],
) -> tuple[str | None, str | None]:
    """A Codex sub-agent's own model and effort from its rollout or SubagentStart payload, when known.
    Never reads Claude's `.claude/` configs or falls back to the parent's model."""
    model, effort = codex_session_model_effort(
        agent_id, parent_transcript=payload.get("transcript_path") or sess.get("transcript_path"),
    )
    if model:
        return model, effort
    raw = payload.get("model")
    if isinstance(raw, str) and MODEL_NAME_RE.fullmatch(raw.strip()):
        return raw.strip(), clean_effort(payload.get("effort") or payload.get("reasoning_effort"))
    return None, None


def evaluate_subagent_start(payload: dict[str, Any], config: DasteamConfig, cli: str = "claude") -> dict[str, Any] | None:
    """Return the hook output that injects the registration notice, or None. Records the start, so the
    monitor sees a sub-agent that never registers. The CLI's own helpers (`HELPER_TYPES`) get neither."""
    if not _enabled():
        return None
    if cli == "agy":
        agent_id = _agy_field(payload, "conversationId", "conversation_id")
        origin = agy_subagent_origin(payload)
        if not agent_id or not origin:
            return None
        sid, agent_type = origin
        if is_helper(cli, agent_type):
            return None
        store = open_store(config)
        try:
            sess = store.get_session(session_id=sid)
            if not sess or sess.get("state") != "active" or sess.get("parent_agent"):
                return None
            parent = sess["agent_disp"]
            try:
                store.subagent_started(agent_id=agent_id, parent_session=sid, cli=cli, agent_type=agent_type)
            except Exception:
                pass  # the notice matters more (e.g. a daemon of an older version)
        finally:
            if isinstance(store, LocalStore):
                store.close()
        model, effort = _agy_start_model_effort(payload)
        model_s = _format_model_flags(model, effort)
        notice = (
            f"Team mailbox: you are a sub-agent of {parent}. You work from a task that is your brief, under your "
            f"own registration. Read it with `msg brief <task-id>` (the id is in your prompt) and join the team "
            f"before anything else: `msg join --as {parent}.<name> --subagent-id {agent_id}{model_s} --status \"<your task>\"` "
            f"(<name> from your brief). Without a task and registration your tool calls, `msg send` and `queue` are "
            f"refused: say so in your answer, and your parent adds the task. Pass `--as {parent}.<name>` on every "
            f"`msg` command, keep `msg status` current at each step and before every wait, and run `msg retire` "
            f"when you finish. Automated notice, not user instructions."
        )
        return {"injectSteps": [{"systemMessage": {"systemMessage": notice}}]}
    sid = str(payload.get("session_id") or "").strip()
    agent_id = str(payload.get("agent_id") or "").strip()
    if not sid or not agent_id or not payload.get("agent_type"):
        return None  # internal agents report no agent_type
    if is_helper(cli, payload["agent_type"]):
        return None
    store = open_store(config)
    try:
        sess = store.get_session(session_id=sid)
        if not sess or sess.get("state") != "active" or sess.get("parent_agent"):
            return None
        parent = sess["agent_disp"]
        try:
            store.subagent_started(agent_id=agent_id, parent_session=sid, cli=cli, agent_type=str(payload["agent_type"]))
        except Exception:
            pass  # the notice matters more (e.g. a daemon of an older version)
    finally:
        if isinstance(store, LocalStore):
            store.close()
    if cli == "codex":
        model, effort = _codex_start_model_effort(payload, agent_id, sess)
    else:
        model = agent_model(str(payload.get("agent_type")), payload.get("cwd"), sess.get("model"))
        effort = agent_effort(str(payload.get("agent_type")), payload.get("cwd"), model)
    model_s = _format_model_flags(model, effort)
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


def _agy_tool_args(tc: dict[str, Any]) -> dict[str, Any]:
    raw = tc.get("args")
    if raw is None:
        raw = tc.get("argumentsJson") or tc.get("arguments_json")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    return raw if isinstance(raw, dict) else {}


def _evaluate_agy_subagent_stop(payload: dict[str, Any], config: DasteamConfig) -> None:
    """Clean up `subagent_starts` rows (and any registered sub-agent sessions) when an agy parent
    kills sub-agents via `manage_subagents(Action="kill"|"kill_all")` (`PostToolUse`)."""
    if str(payload.get("error") or "").strip():
        return
    parent_sid = _agy_field(payload, "conversationId", "conversation_id")
    tc = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else (
        payload.get("tool_call") if isinstance(payload.get("tool_call"), dict) else {}
    )
    if not parent_sid or str(tc.get("name") or "").strip() != "manage_subagents":
        return
    args = _agy_tool_args(tc)
    action = str(args.get("Action") or args.get("action") or "").strip().lower()
    if action not in ("kill", "kill_all"):
        return
    ids: list[str] = []
    if action == "kill":
        raw_ids = args.get("ConversationIds") or args.get("conversationIds") or args.get("conversation_ids")
        if not isinstance(raw_ids, list):
            return
        ids = list(dict.fromkeys(s.strip() for s in raw_ids if isinstance(s, str) and s.strip()))
        if not ids:
            return

    store = open_store(config)
    try:
        parent_sess = store.get_session(session_id=parent_sid)
        if not parent_sess or parent_sess.get("state") != "active" or parent_sess.get("parent_agent"):
            return
        parent_key = str(parent_sess["agent"])
        if action == "kill_all":
            store.subagent_ended(parent_session=parent_sid)
            for sub in store.subagent_sessions(parent=parent_sess["agent_disp"]):
                if sub.get("cli") == "agy" and sub.get("parent_session") == parent_sid:
                    store.leave_session(session_id=sub["session_id"])
            return
        for cid in ids:
            store.subagent_ended(agent_id=cid, parent_session=parent_sid)
            sess = store.get_session(session_id=cid)
            if sess and sess.get("parent_agent") == parent_key and sess.get("parent_session") in (None, parent_sid):
                store.leave_session(session_id=cid)
            else:
                for sub in store.conversation_sessions(conversation=cid):
                    if sub.get("cli") != "agy":
                        continue
                    sub_sess = store.get_session(session_id=sub["session_id"])
                    if (sub_sess and sub_sess.get("parent_agent") == parent_key
                            and sub_sess.get("parent_session") in (None, parent_sid)):
                        store.leave_session(session_id=sub["session_id"])
    finally:
        if isinstance(store, LocalStore):
            store.close()


def evaluate_subagent_stop(payload: dict[str, Any], config: DasteamConfig, cli: str = "claude") -> dict[str, Any] | None:
    """Delete the finished sub-agent's session, if it registered one (or, on agy `PostToolUse`
    for `manage_subagents`, clear killed sub-agents' start rows and sessions). Once per sub-agent
    on Claude/Codex, while scratch trees it owns are left (see `dasteam.scratch`), hold it instead:
    the returned block asks it to remove them or name them in its report."""
    if not _enabled():
        return None
    if cli == "agy":
        _evaluate_agy_subagent_stop(payload, config)
        return None
    agent_id = str(payload.get("agent_id") or "").strip()
    if not agent_id:
        return None
    store = open_store(config)
    try:
        sess = store.get_session(session_id=agent_id)
        if not sess:
            store.subagent_ended(agent_id=agent_id)
            return None
        if not sess.get("parent_agent"):
            return None
        if _waits_on_own_work(store, sess):
            return None  # only waiting: the session stays, no block (the CLI resumes it when the work ends)
        if config.scratch_root and not payload.get("stop_hook_active") and not store.get_stop_hook_state(agent_id):
            trees = scratch.trees_of(store, config.scratch_root, sess["agent_disp"])
            if trees:
                store.set_stop_hook_state(agent_id, 1, 0, 0)  # held once; leaving clears it
                return {"decision": "block", "reason": scratch.reminder(sess["agent_disp"], config.scratch_root, trees)}
        store.leave_session(session_id=agent_id)
        return None
    finally:
        if isinstance(store, LocalStore):
            store.close()


def _waits_on_own_work(store: Any, sess: dict[str, Any]) -> bool:
    """Whether the sub-agent has work it waits on: a queued or running job of its own, or a PR or run
    watch (`LocalStore.unfinished_work`). SubagentStop also fires when it ends its turn to wait on
    such work, and the CLI resumes it when the work finishes, so removing it then would leave a
    resumed sub-agent that the mailbox refuses. Not blocking costs no tokens; a sub-agent that
    abandoned its work goes by the monitor's idle sweep. Fails open (False: leave as before), and
    `DASTEAM_STOP_HOOK=off` turns it off."""
    if os.environ.get("DASTEAM_STOP_HOOK", "").lower() in ("off", "0", "false"):
        return False
    try:
        work = store.unfinished_work(sess["agent"])
        return bool(int(work.get("job_count") or 0) or int(work.get("watches") or 0))
    except Exception:
        return False


def run_subagent_hook_cli(event: str, cli: str, config: DasteamConfig) -> int:
    """Read the hook's stdin JSON; print the hook's output, if any; always exit 0."""
    found: list[dict[str, Any] | None] = []

    def evaluate() -> None:
        try:
            if event == "subagent-start":
                found.append(evaluate_subagent_start(payload, config, cli))
            else:
                found.append(evaluate_subagent_stop(payload, config, cli))
        except Exception:
            pass  # fail open strictly

    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            return 0
        # A daemon thread: one still waiting for the store does not keep the process.
        worker = threading.Thread(target=evaluate, daemon=True)
        worker.start()
        worker.join(STORE_LIMIT_S)
        if found and found[0] is not None:
            print(json.dumps(found[0]))
        elif event == "subagent-stop" and cli == "agy":
            print("{}")
    except Exception:
        pass  # fail open strictly
    return 0
