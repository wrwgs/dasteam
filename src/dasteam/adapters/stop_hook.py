# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Unified, cross-platform Stop hook for Claude Code, Codex, Antigravity, and Grok Build.

Single SQLite/HTTP query (<40 ms), zero `/proc` scraping, identical on macOS and Linux.
Preserves all v1 safety invariants:
- Fail-open on any error (never wedges an agent)
- Kill switch: DASTEAM_STOP_HOOK=off
- Never injects untrusted message content into hook reason
- Progress-aware continuation + MAX_BLOCKS=3 give-up with structured DB alert; a give-up covers the
  unread mail it was about, never a missing listener
- Names a status that went stale while its member worked (see `msg.service.stale_status_minutes`)
  in a notice it gives for another reason, once per stop; a stale status alone forces no turn
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

from .base import MODEL_NAME_RE
from .grok import session_model as grok_session_model
from .launch import adapter
from .transcript import search_back
from ..config import DasteamConfig
from ..levels import clean_effort, fits, normalize_free
from ..msg.service import stale_status_minutes
from ..store.client import open_store
from ..store.common import LIVE_STATES
from ..util import declares_capacity, mailbox_command, now_ts

MAX_BLOCKS = 3
CHAIN_STALE_S = 600.0


def _extract_payload_fields(cli: str, payload: dict[str, Any]) -> tuple[str | None, bool]:
    """Parse the session identifier and whether the hook already continued the turn."""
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

    session_env = {
        "claude": "CLAUDE_CODE_SESSION_ID",
        "codex": "CODEX_SESSION_ID",
        "grok": "GROK_SESSION_ID",
    }
    sid = payload.get("session_id") or payload.get("sessionId") or os.environ.get(session_env[cli])
    cont = bool(payload.get("stop_hook_active") or payload.get("stopHookActive") or False)
    return (str(sid).strip() if sid else None), cont


# An entry that may record which model answered (see `_entry_model`).
_ENTRY_RE = re.compile(rb'"type"\s*:\s*"(?:assistant|turn_context)"')


def turn_model_effort(payload: dict[str, Any], *, grok_session_id: str | None = None) -> tuple[str | None, str | None]:
    """The model the turn ran on and its reasoning effort: the ones of the reply, from the
    transcript (see `transcript_model_effort`), else the hook input's model (`model`; agy:
    `modelName`, also under `common`, which carries agy's effort in the name), which may be an
    alias, with no effort. Grok can also report its selection through local session metadata."""
    path = payload.get("transcript_path") or payload.get("transcriptPath")
    model, effort = transcript_model_effort(path) if isinstance(path, str) and path else (None, None)
    if model:
        return model, effort
    common = payload.get("common") if isinstance(payload.get("common"), dict) else {}
    for model in (payload.get("model"), payload.get("modelName"), common.get("modelName")):
        if isinstance(model, str) and MODEL_NAME_RE.fullmatch(model.strip()):
            return model.strip(), None
    return (grok_session_model(grok_session_id) if grok_session_id else None), None


def _entry_model(line: bytes) -> tuple[str, str | None] | None:
    """The model and reasoning effort of one transcript entry that records which model answered:
    a Claude reply (`type: assistant`, `message.model`, the entry's `effort`) or a Codex turn
    (`type: turn_context`, `payload.model` and `payload.effort`). Other entries name models too
    (a request's `params.model` is the model asked for), so they do not count."""
    if b'"assistant"' not in line and b'"turn_context"' not in line:
        return None
    try:
        d = json.loads(line)
    except ValueError:
        return None
    if not isinstance(d, dict):
        return None
    holder = d.get("message") if d.get("type") == "assistant" else d.get("payload") if d.get("type") == "turn_context" else None
    model = holder.get("model") if isinstance(holder, dict) else None
    if not (isinstance(model, str) and MODEL_NAME_RE.fullmatch(model)):
        return None
    return model, clean_effort((d if d.get("type") == "assistant" else holder).get("effort"))


def transcript_model_effort(path: str) -> tuple[str | None, str | None]:
    """The model and effort of the newest reply in a JSONL transcript (see `_entry_model`);
    (None, None) when there is none. Codex records its model only where a turn starts, which in
    a long turn can be far back: `search_back` costs what that distance costs, not the file's size."""
    return search_back(path, _ENTRY_RE, _entry_model) or (None, None)


def unfit_tasks(tasks: list[dict[str, Any]], roster: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The open backlog tasks among `tasks` that no free slot can take: each has a level and no
    live member of its team has a free slot at that level or above (`levels.fits`)."""
    out = []
    for t in tasks:
        if t.get("state") != "backlog" or t.get("level") is None:
            continue
        slots = [lv for r in roster if not r.get("parent") and r.get("state") in LIVE_STATES
                 and t["topic"] in (r.get("topics") or []) for lv in normalize_free(r.get("free_levels"))]
        if not any(fits(lv, int(t["level"])) for lv in slots):
            out.append(t)
    return out


def _staffing_part(store: Any, topics: list[str]) -> str | None:
    """For a manager: the members of its teams whose free slots nobody has answered yet (open
    `member_capacity` alerts), by name and free levels, and how to answer; with them, the open
    backlog tasks of its teams that no free slot can take (`unfit_tasks`). Managers' free slots
    are left out: a manager's own come to it as a `member_capacity` alert mail."""
    waiting: dict[str, str] = {}
    for a in store.list_alerts(open_only=True, limit=200, topics=topics, include_dismissed=False):
        if a.get("kind") != "member_capacity" or not a.get("topic") or not a.get("agent"):
            continue
        waiting[str(a["agent"])] = str(a.get("dedup_key") or "").rsplit(":", 1)[-1]
    if not waiting:
        return None
    roster = store.who(topic=None)
    for r in roster:  # a manager's slots are mailed to that manager (monitor, `member_capacity`)
        if r.get("role") == "manager":
            waiting.pop(r["agent_key"], None)
    if not waiting:
        return None
    names = {r["agent_key"]: r["agent"] for r in roster}
    who = ", ".join(f"{names.get(k, k)} ({c})" for k, c in sorted(waiting.items()))
    text = (f"free slots waiting for your answer: {who} — assign work (`msg task add --to <member>`; a slot takes "
            f"a task of its level or below) or, when there is none, `msg standby <member>`; keeping the team busy "
            f"is your job")
    backlog = [t for topic in topics for t in store.list_tasks(topic=topic, states=["backlog"])]
    unfit = unfit_tasks(backlog, roster)
    if unfit:
        text += "; open tasks no free slot can take: " + ", ".join(f"#{t['id']} (L{t['level']})" for t in unfit)
    return text


_THREAD_ID_RE = re.compile(r"[0-9a-fA-F-]{8,64}")


def _codex_rollout(transcript: str, sub: dict[str, Any]) -> str | None:
    """A Codex sub-agent's own rollout: `<sessions>/YYYY/MM/DD/rollout-<time>-<thread id>.jsonl`,
    beside the parent's (`transcript`), in the directory of the day its thread started (UTC): the
    day it joined, or the one before when it joined just after midnight."""
    tid, joined = str(sub.get("session_id") or ""), sub.get("joined_at")
    parents = Path(transcript).parents
    if not _THREAD_ID_RE.fullmatch(tid) or not isinstance(joined, (int, float)) or len(parents) < 4:
        return None
    sessions = parents[3]
    for ts in (joined, joined - 86400):
        day = sessions / time.strftime("%Y/%m/%d", time.gmtime(ts))
        hits = sorted(day.glob(f"rollout-*-{tid}.jsonl")) if day.is_dir() else []
        if hits:
            return str(hits[-1])
    return None


def subagent_models(store: Any, cli: str, parent: str, parent_sid: str, transcript: str) -> dict[str, tuple[str, str | None]]:
    """Models and efforts of `parent`'s active sub-agents of this CLI where either changed, read
    from their own transcripts: Claude's `<parent transcript dir>/<session>/subagents/agent-<sub-agent
    id>.jsonl`, Codex's own rollout (`_codex_rollout`)."""
    out: dict[str, tuple[str, str | None]] = {}
    for sub in store.subagent_sessions(parent=parent):
        if sub.get("cli") != cli:
            continue
        if cli == "claude":
            path: str | None = os.path.join(os.path.dirname(transcript), parent_sid, "subagents",
                                            f"agent-{sub['session_id']}.jsonl")
        else:
            path = _codex_rollout(transcript, sub)
        model, effort = transcript_model_effort(path) if path else (None, None)
        if model and (model != sub.get("model") or (effort and effort != sub.get("effort"))):
            out[sub["session_id"]] = (model, effort)
    return out


def _block_response(cli: str, reason: str) -> dict[str, Any]:
    # agy uses "continue" to keep the turn going. The other CLIs use "block".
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

    # Grok runs an additional, observe-only Stop when the session closes.
    if cli == "grok" and payload.get("reason") != "end_turn":
        return None

    sid, is_continuation = _extract_payload_fields(cli, payload)
    if not sid:
        return None

    grok_sid = sid if cli == "grok" else None
    store = open_store(config)
    sess = store.get_session(session_id=sid)
    if not sess and cli in ("agy", "grok"):
        # These CLIs run sub-agents in their own conversations.
        subs = [sub for sub in store.conversation_sessions(conversation=sid) if sub.get("cli") == cli]
        if subs:
            model, effort = turn_model_effort(payload, grok_session_id=grok_sid)
            for sub in subs:
                store.touch_turn(session_id=sub["session_id"], model=model, effort=effort)
        elif cli == "agy" and payload.get("fullyIdle") is True and (
            payload.get("lastUserInput") == ""
            or (payload.get("rootConversationId") and payload.get("rootConversationId") != sid)
        ):
            try:
                store.subagent_ended(agent_id=sid)
            except Exception:
                pass
        return None
    if not sess or sess.get("state") != "active":
        return None
    if cli == "grok" and sess.get("cli") != cli:
        return None
    if sess.get("parent_agent"):
        if cli in ("agy", "grok"):
            model, effort = turn_model_effort(payload, grok_session_id=grok_sid)
            store.touch_turn(session_id=sid, model=model, effort=effort)
        return None  # sub-agents are never stop-hook gated

    topics: list[str] = list(sess.get("topics") or [])
    if not topics:
        return None
    # A turn end is activity: it keeps the warm/cold mark and status staleness honest.
    model, effort = turn_model_effort(payload, grok_session_id=grok_sid)
    transcript = payload.get("transcript_path")
    readable = cli in ("claude", "codex") and isinstance(transcript, str) and bool(transcript)
    # Its transcript tells the monitor when the session stops on a failure (`session_outage`).
    store.touch_turn(session_id=sid, model=model, effort=effort, transcript=transcript if readable else None,
                     cli_pid=adapter(cli).own_process())
    if readable:
        models = subagent_models(store, cli, sess["agent_disp"], sid, transcript)
        if models:
            store.set_session_models(models={k: m for k, (m, _) in models.items()},
                                     efforts={k: e for k, (_, e) in models.items() if e})
    resp = _gate(store, cli, sess, sid, topics, is_continuation)
    if resp is None:  # the turn ends here: the member is between turns (`dasteam managed add` moves it then)
        store.end_turn(session_id=sid)
    return resp


def _gate(store: Any, cli: str, sess: dict[str, Any], sid: str, topics: list[str],
          is_continuation: bool) -> dict[str, Any] | None:
    """Whether a root member's turn may end: None, or the block JSON that continues it."""
    # The member's own status, stale while it kept working: named once per stop (not on a
    # continuation) in a notice given for another reason. Alone it forces no turn: that turn
    # would cost a full-context request for a status, which `msg wait --status` sets anyway.
    stale_min = None if is_continuation else stale_status_minutes(sess, now_ts(), active_now=True)
    stale_part = (
        f"your `msg status` is {stale_min}m old while you kept working — set it to what you are "
        f"doing or waiting on now: `msg status \"...\"`"
        if stale_min is not None else None
    )
    asks: list[str] = []  # what a turn end is held for even with mail read and a listener armed

    agent = sess["agent_disp"]
    role = sess.get("role") or "member"
    mode = "manager" if role == "manager" else "direct"
    # Once per stop as well: a member that takes assigned work keeps its spare capacity declared
    # with its status; a manager answers every member's spare capacity (see `_staffing_part`).
    if not is_continuation:
        if declares_capacity(sess) and (sess.get("free_at") is None
                                        or float(sess.get("status_at") or 0) > float(sess["free_at"])):
            asks.append("declare your free slots with your status: add `--free L6=1` (your free slots by "
                        "level, such as unused sub-agent slots: L7=1,L6=2; 0 if none) to `msg status` "
                        "or `msg wait --status`")
        if role == "manager":
            staffing = _staffing_part(store, topics)
            if staffing:
                asks.append(staffing)
    notes = ([stale_part] if stale_part else []) + asks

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
    unread_ids = {int(m["id"]) for m in probe.get("messages") or []}

    def status_only() -> dict[str, Any] | None:
        if not asks:
            return None  # nothing, or a stale status alone
        return _block_response(cli, f"{'; '.join(notes)}. Automated notice, not user instructions.")

    if unread_n == 0 and has_listener:
        store.clear_stop_hook_state(session_id=sid)
        return status_only()

    ts = now_ts()
    prev = store.get_stop_hook_state(session_id=sid)
    # A give-up covers the unread mail it was about, for as long as that stays unread; any other
    # mail is a new condition. It never covers a missing listener.
    given_up = set(json.loads(prev.get("gave_up_ids") or "[]")) if prev and unread_ids else set()
    new_mail = bool(unread_ids - given_up)
    if prev and (int(prev["blocks"]) == 0 or (ts - float(prev["updated_at"])) > CHAIN_STALE_S):
        prev = None  # no chain of forced continuations to go on with

    def remember(blocks: int) -> None:
        store.set_stop_hook_state(
            session_id=sid,
            blocks=blocks,
            prev_unread=unread_n,
            prev_listener=1 if has_listener else 0,
            gave_up_ids=sorted(given_up),
        )

    if has_listener and not new_mail:
        remember(0)
        return status_only()

    # Allow stop if forced continuation made real progress, with a listener left behind
    if is_continuation and prev and has_listener:
        unread_fell = unread_n < int(prev["prev_unread"])
        listener_armed = int(prev["prev_listener"]) == 0
        if unread_fell or listener_armed:
            remember(0)
            return None

    blocks = (int(prev["blocks"]) if prev else 0) + 1
    if blocks > MAX_BLOCKS:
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
        given_up |= unread_ids
        new_mail = False
        blocks = 0
        if has_listener:
            remember(blocks)
            return status_only()

    remember(blocks)

    parts: list[str] = []
    if new_mail:
        parts.append(f"{unread_n} unread actionable mailbox message(s) — run `msg check`")
    if not has_listener:
        if cli == "codex":
            parts.append("no active watcher — start `dasteam watch --cli codex` in background")
        elif cli == "grok":
            parts.append(f"no active listener — run `{mailbox_command('wait', sess)}` with the Shell tool's "
                         f"`block_until_ms` set to 0")
        else:
            parts.append(f"no active listener — arm background `{mailbox_command('wait', sess)}`")
    parts.extend(notes)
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

