# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Per-CLI chat transcript adapter seam.

Each adapter provides two things only:
1. Where the session's transcript file lives (validated strictly under the CLI's transcript root).
2. `parse_record`: converts one parsed JSONL record dict into common chat events:
   - `{"kind": "user", "text": str, "ts": float | None}`
   - `{"kind": "assistant", "text": str, "ts": float | None}`
   - `{"kind": "tool_call", "id": str, "name": str, "summary": str, "input": str, "ts": float | None, "waiting": bool}`
   - `{"kind": "tool_result", "tool_use_id": str, "content": str, "is_error": bool, "ts": float | None}`
   - `{"kind": "notice", "notice_kind": str, "label": str, "summary": str, "detail": str, "ts": float | None}`
     (or legacy `{"kind": "notice", "text": str, "ts": float | None}`): `label` names the notice,
     `summary` is its one line, `detail` the text shown when it is opened.
   - `{"kind": "queue", "op": "enqueue" | "remove" | "popAll", "text": str, "ts": float | None}`: the CLI
     queued a message the user sent while it worked, delivered it within the turn, or gave it back to its
     input box. Only for text that would show as a `user` event.
   - `{"kind": "turn", "state": "start" | "end", "ts": float | None}`: the CLI began or finished a turn.

Grok Build's transcript has no results and no turn ends: its adapter also reads the session's other
files (`SessionReader`).

Claude Code, Codex, agy and Grok Build are registered; any other CLI returns None from `get_chat_adapter`.
"""

from __future__ import annotations

import html
import json
import os
import re
import stat
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

from ..levels import clean_effort
from . import grok
from .base import MODEL_NAME_RE
from .screen import strip_ansi

# Maximum characters kept in a tool call's expanded input or result text.
TOOL_INPUT_MAX = 8192
TOOL_RESULT_MAX = 16384
COMPACTION_DETAIL_MAX = 65536
SUMMARY_MAX = 120
# Bounds on interactive user-question cards (`ask` field of waiting tool_call events).
ASK_MAX_QUESTIONS = 4
ASK_MAX_OPTIONS = 8
ASK_HEADER_MAX = 80
ASK_LABEL_MAX = 120
ASK_QUESTION_MAX = 512
ASK_DESC_MAX = 512
ASK_FREE_TEXT_MAX = 1024
_TMUX_KEY_NAMES = frozenset({"Down", "Up", "Enter", "Space"})
_COMPACTION_RESTORE_MARKER = "Your context was compacted; this is your state from the store."

_SESSION_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_CAVEAT_RE = re.compile(r"<local-command-caveat(?:\s[^>]*)?>.*?</local-command-caveat>", re.IGNORECASE | re.DOTALL)
# Claude Code records a pasted part of a prompt between these tags; both carry the same id.
_PASTE = r'<pasted_content id="(?P<paste_id>[^"\n]+)">\n(?P<pasted>.*?)\n</pasted_content id="(?P=paste_id)">'
_PASTE_RE = re.compile(_PASTE, re.DOTALL)
# Whichever starts first wins, so a reminder quoted in a paste is part of the paste.
_PASTE_OR_REMINDER_RE = re.compile(
    _PASTE + r"|(?i:<system-reminder(?:\s[^>]*)?>.*?</system-reminder>)", re.DOTALL,
)
_XML_BLOCK_RE = re.compile(
    r"<([a-z][a-z0-9_-]*)(?:\s+([^>]*))?>(.*?)</\1(?:\s+[^>]*)?>",
    re.IGNORECASE | re.DOTALL,
)
_TEAM_MAIL_HEADER_RE = re.compile(
    r"(?:^|\n)\s*#\d+\s+\[[^\]]+\]\s+\S+(?:\s+\S+)?\s+"
    r"([A-Za-z0-9._-]+)\s*->\s*([A-Za-z0-9._-]+)(?:\s*\([^)]*\))?:\s*(.+)",
)
_TEAM_MAIL_SIMPLE_RE = re.compile(
    r"^\s*(?:team\s+mail\s*:\s*|\[team\s+mail\]\s*)?"
    r"([A-Za-z0-9._-]+)\s*->\s*([A-Za-z0-9._-]+)\s*:\s*(.+?)\s*$",
    re.IGNORECASE | re.DOTALL,
)
_ATTR_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_-]*)\s*=\s*"([^"]*)"')
_INTERRUPTED_RE = re.compile(r"\[Request interrupted by user[^\]\n]*\]")
_QUEUE_OPS = frozenset({"enqueue", "remove", "popAll"})
_TURN_START_SOURCES = frozenset({"typed", "queued", "system"})
_COMMAND_TAGS = frozenset({"command-name", "command-message", "command-args", "local-command-stdout", "local-command-stderr"})
_TEAM_MAIL_TAGS = frozenset({"team-mail", "teammate-message", "cross-session-message"})


def _xml_child(body: str, tag: str) -> str:
    m = re.search(rf"<{tag}(?:\s[^>]*)?>(.*?)</{tag}>", body, re.IGNORECASE | re.DOTALL)
    if not m:
        return ""
    return html.unescape(m.group(1)).strip()


def _xml_attrs(raw: str | None) -> dict[str, str]:
    if not raw:
        return {}
    return {k.lower(): html.unescape(v).strip() for k, v in _ATTR_RE.findall(raw)}


def _extract_team_mail_label(text: str) -> str | None:
    s = html.unescape(text or "").strip()
    if not s:
        return None
    m = _TEAM_MAIL_HEADER_RE.search(s)
    if m:
        sender, recipient, subject = m.group(1), m.group(2), m.group(3)
        return _one_line(f"{sender} -> {recipient}: {subject}")
    m = _TEAM_MAIL_SIMPLE_RE.match(s)
    if m:
        sender, recipient, subject = m.group(1), m.group(2), m.group(3)
        return _one_line(f"{sender} -> {recipient}: {subject}")
    return None


def _first_line(text: str) -> str:
    return next((ln.strip() for ln in text.splitlines() if ln.strip()), "")


def _notice_event(notice_kind: str, label: str, summary: str, detail: str, ts: float | None) -> dict[str, Any]:
    return {
        "kind": "notice",
        "notice_kind": notice_kind,
        "label": _one_line(label) if label else notice_kind,
        "summary": _one_line(summary) if summary else "",
        "detail": _truncate(detail.strip(), TOOL_RESULT_MAX) if detail else "",
        "ts": ts,
    }


def _is_compaction_restore(text: str) -> bool:
    return bool(text) and _COMPACTION_RESTORE_MARKER in text


def _compaction_size_kb(nbytes: int) -> str:
    return f"{nbytes / 1024:.1f} KB"


def _compaction_event(
    text: str,
    ts: float | None,
    *,
    step_index: int | None = None,
    trigger: str | None = None,
    pre_tokens: int | None = None,
) -> dict[str, Any]:
    raw = text.strip()
    nbytes = len(raw.encode("utf-8")) if raw else 0
    ev: dict[str, Any] = {
        "kind": "notice",
        "notice_kind": "compaction",
        "label": "Context compacted",
        "summary": _compaction_size_kb(nbytes) if nbytes else "",
        "detail": _truncate(raw, COMPACTION_DETAIL_MAX) if raw else "",
        "bytes": nbytes,
        "ts": ts,
    }
    if isinstance(step_index, int) and not isinstance(step_index, bool):
        ev["step_index"] = step_index
    if isinstance(trigger, str) and trigger.strip():
        ev["trigger"] = trigger.strip()
    if isinstance(pre_tokens, int) and not isinstance(pre_tokens, bool) and pre_tokens >= 0:
        ev["pre_tokens"] = pre_tokens
    return ev


def _compaction_restore_event(text: str, ts: float | None) -> dict[str, Any]:
    raw = text.strip()
    nbytes = len(raw.encode("utf-8")) if raw else 0
    return {
        "kind": "notice",
        "notice_kind": "compaction_restore",
        "label": "State restored",
        "summary": _compaction_size_kb(nbytes) if nbytes else "",
        "detail": _truncate(raw, TOOL_RESULT_MAX) if raw else "",
        "bytes": nbytes,
        "ts": ts,
    }


def _is_scheduled_task_user(rec: Mapping[str, Any]) -> bool:
    return (
        rec.get("promptSource") == "system"
        or rec.get("turnOrigin") == "scheduled"
        or rec.get("wakeupSource") == "schedule_wakeup"
    )


def _scheduled_task_fire_event(rec: Mapping[str, Any], ts: float | None) -> dict[str, Any]:
    prompt = str(rec.get("prompt") or "").strip()
    content = str(rec.get("content") or "").strip()
    task_id = str(rec.get("taskId") or "").strip()
    cron = str(rec.get("cron") or "").strip()
    detail_lines: list[str] = []
    if content:
        detail_lines.append(content)
    if task_id:
        detail_lines.append(f"Task ID: {task_id}")
    if cron:
        detail_lines.append(f"Cron: {cron}")
    if prompt:
        detail_lines.append(prompt)
    summary = _first_line(prompt) or content
    return _notice_event("scheduled_task", "Scheduled task", summary, "\n".join(detail_lines), ts)


_TASK_STATUS_LABELS = {
    "": "Background task finished",
    "completed": "Background task finished",
    "finished": "Background task finished",
    "failed": "Background task failed",
    "killed": "Background task stopped",
    "stopped": "Background task stopped",
}


def _parse_task_notification(body: str, ts: float | None) -> dict[str, Any]:
    task_id = _xml_child(body, "task-id")
    output_file = _xml_child(body, "output-file")
    status = _xml_child(body, "status") or "finished"
    summary = _xml_child(body, "summary")
    result = _xml_child(body, "result")

    detail_lines: list[str] = []
    if task_id:
        detail_lines.append(f"Task ID: {task_id}")
    if output_file:
        detail_lines.append(f"Output file: {output_file}")
    if status:
        detail_lines.append(f"Status: {status}")
    if summary:
        detail_lines.append(f"Summary: {summary}")
    if result:
        detail_lines.append(f"Result: {result}")
    detail = "\n".join(detail_lines) or html.unescape(body).strip()

    mail_label = _extract_team_mail_label(summary) or _extract_team_mail_label(result)
    if mail_label:
        return _notice_event("team_mail", "Team mail", mail_label, detail, ts)

    label = _TASK_STATUS_LABELS.get(status.lower(), f"Background task {status}")
    return _notice_event("task_notification", label, summary, detail, ts)


def _parse_system_reminder(body: str, ts: float | None) -> dict[str, Any]:
    text = html.unescape(body).strip()
    return _notice_event("system_reminder", "System reminder", _first_line(text), text, ts)


def _parse_command_blocks(blocks: list[tuple[str, str]], ts: float | None) -> dict[str, Any]:
    fields: dict[str, str] = {}
    for tag, inner in blocks:
        # Command output is written as the terminal got it, styling included.
        fields[tag.lower()] = strip_ansi(html.unescape(inner)).strip()

    raw_name = fields.get("command-name", "")
    raw_msg = fields.get("command-message", "")
    raw_args = fields.get("command-args", "")
    stdout = fields.get("local-command-stdout", "")
    stderr = fields.get("local-command-stderr", "")

    if raw_name or raw_msg:
        name = raw_name or raw_msg
        if not name.startswith("/"):
            name = "/" + name
        detail_lines: list[str] = []
        if raw_msg and raw_msg != name.lstrip("/"):
            detail_lines.append(f"Message: {raw_msg}")
        if raw_args:
            detail_lines.append(f"Args: {raw_args}")
        if stdout:
            detail_lines.append(f"Output:\n{stdout}")
        if stderr:
            detail_lines.append(f"Error:\n{stderr}")
        summary = raw_args or _first_line(stdout or stderr)
        return _notice_event("command", name, summary, "\n".join(detail_lines), ts)

    out_text = stdout or stderr
    return _notice_event("command_output", "Command output", _first_line(out_text), out_text, ts)


def _parse_team_mail_block(tag: str, attr_str: str | None, body: str, ts: float | None) -> dict[str, Any]:
    attrs = _xml_attrs(attr_str)
    text = html.unescape(body).strip()
    sender = _xml_child(body, "sender") or _xml_child(body, "from") or attrs.get("sender") or attrs.get("from") or ""
    recipient = _xml_child(body, "recipient") or _xml_child(body, "to") or attrs.get("recipient") or attrs.get("to") or ""
    subject = _xml_child(body, "subject") or attrs.get("subject") or ""
    if sender and recipient:
        label = f"{sender} -> {recipient}: {subject}" if subject else f"{sender} -> {recipient}"
        return _notice_event("team_mail", "Team mail", label, text, ts)
    mail_label = _extract_team_mail_label(text)
    if mail_label:
        return _notice_event("team_mail", "Team mail", mail_label, text, ts)
    return _notice_event("xml", f"<{tag}>", _first_line(text), text, ts)


def _parse_user_text(raw: str, ts: float | None) -> list[dict[str, Any]]:
    """Parse a Claude Code `type=user` text string into user and/or notice events.

    A `<pasted_content>` block is replaced by the text the user pasted, whatever that text holds."""
    text = _CAVEAT_RE.sub("", raw).strip()
    if not text:
        return []

    # Collect top-level XML blocks when the entire text is markup.
    blocks: list[tuple[str, str | None, str]] = []
    pos = 0
    wholly_xml = True
    while pos < len(text):
        while pos < len(text) and text[pos].isspace():
            pos += 1
        if pos >= len(text):
            break
        m = None if _PASTE_RE.match(text, pos) else _XML_BLOCK_RE.match(text, pos)
        if not m:
            wholly_xml = False
            break
        blocks.append((m.group(1), m.group(2), m.group(3)))
        pos = m.end()

    if wholly_xml and blocks:
        events: list[dict[str, Any]] = []
        cmd_batch: list[tuple[str, str]] = []

        def _flush_cmd() -> None:
            if cmd_batch:
                events.append(_parse_command_blocks(cmd_batch, ts))
                cmd_batch.clear()

        for tag, attr_str, body in blocks:
            tlow = tag.lower()
            if tlow in _COMMAND_TAGS:
                cmd_batch.append((tlow, body))
                continue
            _flush_cmd()
            if tlow == "task-notification":
                events.append(_parse_task_notification(body, ts))
            elif tlow == "system-reminder":
                events.append(_parse_system_reminder(body, ts))
            elif tlow in _TEAM_MAIL_TAGS:
                events.append(_parse_team_mail_block(tag, attr_str, body, ts))
            elif tlow == "local-command-caveat":
                continue
            else:
                inner = html.unescape(body).strip()
                mail_label = _extract_team_mail_label(inner)
                if mail_label:
                    events.append(_notice_event("team_mail", "Team mail", mail_label, inner, ts))
                else:
                    events.append(_notice_event("xml", f"<{tag}>", _first_line(inner), inner, ts))
        _flush_cmd()
        return events

    # Real user text: unwrap pastes, strip embedded <system-reminder> blocks (and caveats, already
    # removed). Blank lines are collapsed only where a reminder was cut: the page finds a sent message
    # by its text, so the user's own lines stay as they are.
    pasted = reminded = False

    def _clean(m: re.Match[str]) -> str:
        nonlocal pasted, reminded
        if m.group("paste_id") is not None:
            pasted = True
            return m.group("pasted")
        reminded = True
        return ""

    cleaned = _PASTE_OR_REMINDER_RE.sub(_clean, text)
    if reminded:
        cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    cleaned = cleaned.strip()
    if not cleaned:
        return []
    if pasted:
        return [{"kind": "user", "text": cleaned, "ts": ts}]

    # Standalone raw dasteam mailbox header line -> compact team_mail notice.
    if len(cleaned.splitlines()) <= 3:
        m = _TEAM_MAIL_HEADER_RE.search(cleaned)
        if m and cleaned.lstrip().startswith("#"):
            sender, recipient, subject = m.group(1), m.group(2), m.group(3)
            return [_notice_event("team_mail", "Team mail", f"{sender} -> {recipient}: {subject}", cleaned, ts)]

    # The CLI's own marker of an interrupted turn, written as a user record.
    if _INTERRUPTED_RE.fullmatch(cleaned):
        return [_notice_event("interrupted", "Interrupted", "", "", ts)]

    if _is_compaction_restore(cleaned):
        return [_compaction_restore_event(cleaned, ts)]

    return [{"kind": "user", "text": cleaned, "ts": ts}]


def _parse_queue_operation(rec: dict[str, Any], ts: float | None) -> list[dict[str, Any]]:
    """A queue record of the CLI, as a `queue` event when its content is a message of the user."""
    op = rec.get("operation")
    content = rec.get("content")
    if op not in _QUEUE_OPS or not isinstance(content, str):
        return []
    parsed = _parse_user_text(content, ts)
    if len(parsed) != 1 or parsed[0].get("kind") != "user":
        return []
    return [{"kind": "queue", "op": op, "text": parsed[0]["text"], "ts": ts}]


def _parse_attachment(rec: dict[str, Any], ts: float | None) -> list[dict[str, Any]]:
    """A message the CLI held in its queue and delivered within a turn (`queued_command`), or a
    compaction restore block delivered by a SessionStart hook."""
    att = rec.get("attachment")
    if not isinstance(att, dict):
        return []
    att_ts = _iso_ts(att.get("timestamp")) or ts
    if att.get("type") == "queued_command" and not att.get("isMeta"):
        prompt = _extract_text_content(att.get("prompt"))
        if not prompt.strip():
            return []
        return _parse_user_text(prompt, att_ts)
    for key in ("additionalContext", "content", "text", "prompt"):
        val = att.get(key)
        text = _extract_text_content(val) if val is not None else ""
        if _is_compaction_restore(text):
            return [_compaction_restore_event(text, att_ts)]
    return []


def _iso_ts(value: Any) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _one_line(text: str, *, max_len: int = SUMMARY_MAX) -> str:
    s = " ".join(text.split())
    if len(s) > max_len:
        return s[: max_len - 1].rstrip() + "…"
    return s


def _truncate(text: str, limit: int) -> str:
    if len(text) > limit:
        return text[:limit] + "\n… [truncated]"
    return text


def _clean_ask_text(value: Any, max_len: int) -> str:
    """Sanitize a question-card string: strip ANSI, collapse whitespace, drop control chars, cap length."""
    if not isinstance(value, str):
        return ""
    s = strip_ansi(value)
    s = "".join(ch if ch == " " or ch == "\t" or (ord(ch) >= 32 and ord(ch) != 127) else " " for ch in s)
    return _one_line(s, max_len=max_len)


def _parse_ask(inp: Any, *, cli: str) -> list[dict[str, Any]]:
    """Extract the common `ask` question list from a CLI's question tool input.

    Shape: list of `{header, question, multi, options: [{label, description}]}`,
    at most `ASK_MAX_QUESTIONS` questions and `ASK_MAX_OPTIONS` options each;
    every string is sanitized and capped, and everything else is dropped.
    """
    if not isinstance(inp, Mapping):
        return []
    raw_questions = inp.get("questions")
    if not isinstance(raw_questions, list):
        return []
    out: list[dict[str, Any]] = []
    for raw_q in raw_questions:
        if len(out) >= ASK_MAX_QUESTIONS:
            break
        if not isinstance(raw_q, Mapping):
            continue
        question = _clean_ask_text(raw_q.get("prompt" if cli == "grok" else "question"), ASK_QUESTION_MAX)
        if not question:
            continue
        if cli == "claude":
            header = _clean_ask_text(raw_q.get("header"), ASK_HEADER_MAX)
            multi = bool(raw_q.get("multiSelect", False))
        elif cli == "agy":
            header = ""
            multi = bool(raw_q.get("is_multi_select", False))
        elif cli == "grok":
            header = ""
            multi = bool(raw_q.get("allow_multiple", False))
        else:
            continue
        raw_opts = raw_q.get("options")
        options: list[dict[str, str]] = []
        if isinstance(raw_opts, list):
            for raw_opt in raw_opts:
                if len(options) >= ASK_MAX_OPTIONS:
                    break
                if cli in ("claude", "grok") and isinstance(raw_opt, Mapping):
                    label = _clean_ask_text(raw_opt.get("label"), ASK_LABEL_MAX)
                    desc = _clean_ask_text(raw_opt.get("description"), ASK_DESC_MAX)
                elif cli == "agy" and isinstance(raw_opt, str):
                    label = _clean_ask_text(raw_opt, ASK_LABEL_MAX)
                    desc = ""
                else:
                    continue
                if label:
                    options.append({"label": label, "description": desc})
        if not options:
            continue
        out.append({
            "header": header,
            "question": question,
            "multi": multi,
            "options": options,
        })
    return out


def _no_answer_keys(_ask: Any, _answers: Any) -> list[str] | None:
    """Default adapter handler: no verified key table for this CLI."""
    return None


def _is_valid_index(value: Any, count: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value < count


def _clean_free_answer(value: Any) -> str | None:
    """Validate a free-text answer before sending it as literal tmux keys."""
    if not isinstance(value, str):
        return None
    if not value.strip() or len(value) > ASK_FREE_TEXT_MAX:
        return None
    # Reject control chars (including CR/LF/NUL/ESC) and exact tmux key names to avoid ambiguity.
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        return None
    text = value.strip()
    if text in _TMUX_KEY_NAMES:
        return None
    return text


def _ask_shape_supported(ask: Any, *, key_spec: Mapping[str, Any] | None) -> bool:
    """True when `ask` matches a shape whose key sequence is verified for the CLI."""
    if key_spec is None or not isinstance(ask, list) or not (1 <= len(ask) <= ASK_MAX_QUESTIONS):
        return False
    for q in ask:
        if not isinstance(q, Mapping):
            return False
        opts = q.get("options")
        if not isinstance(opts, list) or not (1 <= len(opts) <= ASK_MAX_OPTIONS):
            return False
    if len(ask) == 1:
        return True
    # Multi-question: only all-single-select was probed.
    return all(not bool(q.get("multi")) for q in ask)


def _build_ask_keys(spec: Mapping[str, Any], ask: Any, answers: Any) -> list[str] | None:
    """Convert structured `answers` into a verified tmux key sequence using CLI key-table `spec`.

    Returns `None` for any unprobed, unsupported, or invalid shape/input.
    """
    if not _ask_shape_supported(ask, key_spec=spec):
        return None
    if not isinstance(answers, list) or len(answers) != len(ask):
        return None

    # Single question
    if len(ask) == 1:
        q = ask[0]
        n = len(q["options"])
        ans = answers[0]
        if q.get("multi"):
            # Probed shape: non-empty list of unique 0-based option indices (no free text).
            if not isinstance(ans, list) or not ans:
                return None
            if not all(_is_valid_index(i, n) for i in ans):
                return None
            indices = sorted(set(ans))
            if len(indices) != len(ans):
                return None
            keys: list[str] = []
            cur = 0
            for idx in indices:
                keys.extend(["Down"] * (idx - cur))
                keys.append("Space")
                cur = idx
            if spec["multi_has_submit_row"]:
                keys.extend(["Down"] * (n + 1 - cur))
            keys.append("Enter")
            return keys
        # Single-select: either int index `k` or single-element list `[k]`.
        if isinstance(ans, str):
            text = _clean_free_answer(ans)
            if text is None:
                return None
            keys = ["Down"] * n
            if spec["free_text_enter_before"]:
                keys.append("Enter")
            keys.append(text)
            keys.append("Enter")
            return keys
        idx_val: Any = ans[0] if isinstance(ans, list) and len(ans) == 1 else ans
        if not _is_valid_index(idx_val, n):
            return None
        return ["Down"] * idx_val + ["Enter"]

    # Multi-question (all single-select, option index per question).
    keys = []
    for q, ans in zip(ask, answers):
        n = len(q["options"])
        idx_val = ans[0] if isinstance(ans, list) and len(ans) == 1 else ans
        if not _is_valid_index(idx_val, n):
            return None
        keys.extend(["Down"] * idx_val)
        keys.append("Enter")
    if spec["multi_q_confirm_enter"]:
        keys.append("Enter")
    return keys


# Verified in private tmux server probe (`probe-11458.md`, 2026-12-29):
# - Claude Code v2.1.358 (`AskUserQuestion`)
# - agy v1.5.18 (`ask_question`)
# Codex: 0 calls in 3 real rollout files; left out (returns None).
# `selection_markers` and `ticked_markers` guard `Bridge._handle_chat_answer`: keys count Down from
# option 1, so answering is refused when the cursor moved or a multi-select box is already ticked.
_CLAUDE_ASK_KEYS: dict[str, Any] = {
    "free_text_enter_before": False,
    "multi_has_submit_row": True,
    "multi_q_confirm_enter": True,
    "selection_markers": ("❯", ">", "›"),
    "ticked_markers": ("[x]", "[X]", "[✓]", "[✔]"),
}
_AGY_ASK_KEYS: dict[str, Any] = {
    "free_text_enter_before": True,
    "multi_has_submit_row": False,
    "multi_q_confirm_enter": False,
    "selection_markers": ("❯", ">", "›"),
    "ticked_markers": ("[x]", "[X]", "[✓]", "[✔]"),
}


def claude_answer_keys(ask: Any, answers: Any) -> list[str] | None:
    """Verified tmux key sequence for Claude Code v2.1.358 `AskUserQuestion`, or None."""
    return _build_ask_keys(_CLAUDE_ASK_KEYS, ask, answers)


def agy_answer_keys(ask: Any, answers: Any) -> list[str] | None:
    """Verified tmux key sequence for agy v1.5.18 `ask_question`, or None."""
    return _build_ask_keys(_AGY_ASK_KEYS, ask, answers)


def _format_claude_tool_use_result(rec: Mapping[str, Any]) -> str:
    """Recover answer text from top-level `toolUseResult.answers` when `tool_result.content` is empty."""
    tur = rec.get("toolUseResult")
    if not isinstance(tur, Mapping):
        return ""
    answers = tur.get("answers")
    if not isinstance(answers, Mapping) or not answers:
        return ""
    parts: list[str] = []
    for k, v in answers.items():
        ks = _clean_ask_text(str(k), ASK_QUESTION_MAX)
        vs = _clean_ask_text(str(v), ASK_FREE_TEXT_MAX)
        if ks or vs:
            parts.append(f'"{ks}"="{vs}"')
    return ", ".join(parts)


def _extract_text_content(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict) and item.get("type") == "text":
                t = item.get("text")
                if isinstance(t, str):
                    parts.append(t)
        return "\n".join(parts)
    return ""


def _tool_summary(name: str, inp: Any) -> str:
    if isinstance(inp, dict):
        for key in ("command", "file_path", "path", "pattern", "query", "url", "description", "prompt"):
            val = inp.get(key)
            if isinstance(val, str) and val.strip():
                return _one_line(val)
        questions = inp.get("questions")
        if isinstance(questions, list) and questions and isinstance(questions[0], dict):
            q = questions[0].get("question")
            if isinstance(q, str) and q.strip():
                return _one_line(q)
        try:
            return _one_line(json.dumps(inp, ensure_ascii=False))
        except (TypeError, ValueError):
            return ""
    if isinstance(inp, str):
        return _one_line(inp)
    return ""


def _format_tool_input(inp: Any) -> str:
    if isinstance(inp, str):
        return _truncate(inp, TOOL_INPUT_MAX)
    # A shell command reads best as the command itself; its other fields repeat it or tune the call.
    if isinstance(inp, dict) and isinstance(inp.get("command"), str) and inp["command"].strip():
        return _truncate(inp["command"], TOOL_INPUT_MAX)
    try:
        return _truncate(json.dumps(inp, indent=2, ensure_ascii=False), TOOL_INPUT_MAX)
    except (TypeError, ValueError):
        return _truncate(str(inp), TOOL_INPUT_MAX)


class ChatParser(Protocol):
    """Turns one tail of a transcript into common chat events, record by record. It may keep state
    between records (agy pairs a call with its result by position); a new one is made whenever the
    file is read again from its start."""

    def feed(self, rec: dict[str, Any]) -> list[dict[str, Any]]: ...


class _RecordParser:
    """A parser for a CLI whose records need no state: each is converted by itself."""

    def __init__(self, parse_record: Callable[[dict[str, Any]], list[dict[str, Any]]]) -> None:
        self._parse_record = parse_record

    def feed(self, rec: dict[str, Any]) -> list[dict[str, Any]]:
        return self._parse_record(rec)


class SessionReader:
    """What a CLI records of a session outside its transcript. A new one is made whenever the
    transcript is read again from its start."""

    def read(self, more: bool) -> list[dict[str, Any]]:
        """The chat events since the last call, which follow those of the transcript; `more`: the
        transcript had some. The first call gives the results and the state that its history needs."""
        raise NotImplementedError

    def context(self) -> dict[str, Any] | None:
        """As `ContextMeter.value`."""
        raise NotImplementedError


@dataclass(frozen=True)
class ChatAdapter:
    """Adapter seam for reading a CLI session's transcript as common chat events.

    `find_transcript(session_id, known_path)` takes the two fields of the session row and returns a
    regular file inside `transcript_root()`, or None. `make_parser()` returns a `ChatParser`.
    `input` says what the CLI's input box does, for the page to offer only that (JSON, sent with the
    chat-available frame; the page holds no rule per CLI):

    - `queues`: a message entered while a turn runs is held and delivered later (None: not established).
    - `queue_reported`: the transcript records a held message before it is delivered.
    - `send_now`: `{"keys"}` that deliver the held messages at once, or None. `interrupts: False` says
      the keys leave the turn running: the messages are read after the step under way.
    - `held`: `{"until", "joined"}` where the CLI holds a message until its turn ends ("turn_end") and
      records all it held as one message, one below the other; None: it takes each at its next step.
    - `edit`: `{"take_back", "clear_line", "takes_all"}`: the keys that return the held messages to the
      CLI's box, the keys that clear one line of it, and whether all held messages come back; or None.
    - `stop`: `{"keys", "safe_on_prompt"}`: the keys that interrupt a turn, and whether they are
      harmless while the CLI asks for a permission; or None.
    - `compact`: `{"command", "text", "answers"}`: the slash command that compacts the conversation,
      whether a line of text after it says what to keep, and whether the CLI also answers that text
      once it has compacted; or None. The page enters it only between turns.

    `make_meter()` returns a `ContextMeter`, which reads the context's fill from the same records, and
    `make_usage(model, effort)` a `UsageReader`, which reads what each reply cost in tokens.

    For a CLI whose transcript leaves things out, `open_session(transcript)` returns a `SessionReader`,
    which also gives the context's fill, and `session_usage(transcript, effort)` all the session's
    usage; both read other files of the session.
    """

    cli: str
    transcript_root: Callable[[], Path]
    find_transcript: Callable[[str | None, str | None], Path | None]
    make_parser: Callable[[], ChatParser]
    input: Mapping[str, Any]
    make_meter: Callable[[], ContextMeter]
    make_usage: Callable[[str | None, str | None], UsageReader]
    answer_keys: Callable[[Any, Any], list[str] | None] = _no_answer_keys
    ask_key_spec: Mapping[str, Any] | None = None
    open_session: Callable[[Path], SessionReader] | None = None
    session_usage: Callable[[Path, str | None], list[Usage]] | None = None

    def supports_ask(self, ask: Any) -> bool:
        """True when `ask` has a verified key sequence for this CLI."""
        return _ask_shape_supported(ask, key_spec=self.ask_key_spec)


def _count(value: Any) -> int | None:
    """A token count of a transcript: a whole number from 0, else None."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


class ContextMeter:
    """How near a session is to the point where its CLI compacts by itself, from the records of its
    transcript, read in order; each CLI has its own `feed`.

    `tokens` is what the context holds now (None: not known), `window` the model's, `seen` the largest
    fill at which the transcript shows the CLI compacting by itself, and `usual` where the CLI does so
    by default, for as long as none is seen."""

    def __init__(self) -> None:
        self.tokens: int | None = None
        self.window: int | None = None
        self.seen: int | None = None
        self.usual: int | None = None

    def feed(self, rec: dict[str, Any]) -> None:
        raise NotImplementedError

    def compacted_at(self, tokens: int | None) -> None:
        self.seen = max(tokens or 0, self.seen or 0) or None

    def value(self) -> dict[str, Any] | None:
        """`{tokens, window, compact_at, about}` for the page, `about` when `compact_at` is the
        default and not seen; None: no figure."""
        if self.tokens is None:
            return None
        return {"tokens": self.tokens, "window": self.window, "compact_at": self.seen or self.usual, "about": self.seen is None}


class NoContextMeter(ContextMeter):
    """For a CLI whose transcript has no figure."""

    def feed(self, rec: dict[str, Any]) -> None:
        pass


@dataclass(frozen=True)
class Usage:
    """The tokens of one model request, each counted once: `new` input, input read from the cache, input
    written to it (for an hour: `written_1h`), and output with its reasoning. Where a CLI records only
    sums, of `requests` requests."""

    at: float
    model: str | None
    effort: str | None
    new: int
    cached: int
    written: int
    written_1h: int
    out: int
    requests: int = 1


class UsageReader:
    """The tokens of each model request, from the records of a transcript, read in order; each CLI has
    its own `feed`. `model` and `effort` are the session's, for requests before a record names them.

    Only a line that contains one of `marks` can matter to `feed`, so a caller parses no other."""

    marks: tuple[bytes, ...] = ()

    def __init__(self, model: str | None = None, effort: str | None = None) -> None:
        self.model, self.effort = model, effort

    def feed(self, rec: dict[str, Any]) -> Usage | None:
        raise NotImplementedError

    def ran_on(self, model: Any, effort: Any) -> None:
        if isinstance(model, str) and MODEL_NAME_RE.fullmatch(model):
            self.model, self.effort = model, clean_effort(effort)

    def usage(self, at: Any, new: int | None, cached: Any, out: Any, written: int = 0, written_1h: int = 0) -> Usage | None:
        ts = _iso_ts(at)
        if ts is None or new is None:
            return None
        return Usage(ts, self.model, self.effort, new, _count(cached) or 0, written, written_1h, _count(out) or 0)


_CLAUDE_EXIT_RE = re.compile(r"\AExit code (\d+)\b")


def _exit_code(text: str, pattern: re.Pattern[str]) -> int | None:
    """The non-zero exit code `pattern` finds in a tool result, or None."""
    m = pattern.search(text[:2048])
    if not m:
        return None
    try:
        code = int(m.group(1))
    except ValueError:
        return None
    return code or None


def claude_transcript_root() -> Path:
    """Directory holding Claude Code project JSONL transcripts."""
    cfg = os.environ.get("CLAUDE_CONFIG_DIR", "").strip()
    base = Path(cfg).expanduser() if cfg else Path.home() / ".claude"
    return base / "projects"


def _is_safe_regular_under(candidate: Path, root_real: Path) -> Path | None:
    try:
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if not resolved.is_relative_to(root_real):
        return None
    try:
        st = os.stat(resolved)
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode):
        return None
    return resolved


def claude_find_transcript(session_id: str | None = None, known_path: str | None = None) -> Path | None:
    """Return the validated real path of a Claude Code session transcript, or None.

    Only regular files resolving strictly inside `claude_transcript_root()` are returned;
    symlinks escaping that root are rejected.
    """
    root_raw = claude_transcript_root()
    try:
        root_real = root_raw.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if not root_real.is_dir():
        return None

    sid = str(session_id or "").strip()
    if sid and (not _SESSION_ID_RE.fullmatch(sid) or sid in (".", "..")):
        return None

    if isinstance(known_path, str) and known_path.strip() and "\0" not in known_path:
        p = Path(known_path.strip())
        if p.is_absolute():
            safe = _is_safe_regular_under(p, root_real)
            if safe is not None and safe.suffix == ".jsonl":
                if not sid or safe.stem == sid:
                    return safe

    if not sid:
        return None

    best: tuple[float, Path] | None = None
    target_name = f"{sid}.jsonl"
    try:
        with os.scandir(root_real) as it:
            for entry in it:
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                except OSError:
                    continue
                cand = Path(entry.path) / target_name
                safe = _is_safe_regular_under(cand, root_real)
                if safe is None:
                    continue
                try:
                    mtime = safe.stat().st_mtime
                except OSError:
                    continue
                if best is None or mtime > best[0]:
                    best = (mtime, safe)
    except OSError:
        return None
    return best[1] if best is not None else None


def claude_parse_record(rec: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert one parsed Claude Code JSONL record into 0 or more common chat events."""
    if not isinstance(rec, dict):
        return []
    if rec.get("isSidechain"):
        return []
    kind = rec.get("type")
    ts = _iso_ts(rec.get("timestamp"))
    if rec.get("isMeta"):
        if kind == "user":
            msg = rec.get("message")
            raw = _extract_text_content(msg.get("content")) if isinstance(msg, dict) else ""
            if _is_compaction_restore(raw):
                return [_compaction_restore_event(raw, ts)]
            if _is_scheduled_task_user(rec):
                parsed = _parse_user_text(raw, ts)
                if len(parsed) == 1 and parsed[0].get("kind") == "user":
                    meta_events: list[dict[str, Any]] = []
                    if rec.get("promptSource") in _TURN_START_SOURCES:
                        meta_events.append({"kind": "turn", "state": "start", "ts": ts})
                    meta_events.append({"kind": "queue", "op": "remove", "text": parsed[0]["text"], "ts": ts})
                    return meta_events
        return []
    if kind == "queue-operation":
        return _parse_queue_operation(rec, ts)
    if kind == "attachment":
        return _parse_attachment(rec, ts)
    if kind == "system":
        subtype = rec.get("subtype")
        if subtype == "turn_duration":
            return [{"kind": "turn", "state": "end", "ts": ts}]
        if subtype == "scheduled_task_fire":
            return [_scheduled_task_fire_event(rec, ts)]
        if subtype == "compact_boundary":
            meta = rec.get("compactMetadata") if isinstance(rec.get("compactMetadata"), dict) else {}
            trigger = meta.get("trigger") if isinstance(meta.get("trigger"), str) else None
            pre_tokens = meta.get("preTokens") if isinstance(meta.get("preTokens"), int) else None
            return [_compaction_event("", ts, trigger=trigger, pre_tokens=pre_tokens)]
        return []
    if kind not in ("user", "assistant"):
        return []
    msg = rec.get("message")
    if not isinstance(msg, dict):
        return []
    content = msg.get("content")
    if kind == "user" and rec.get("isCompactSummary"):
        summary_text = _extract_text_content(content)
        return [_compaction_event(summary_text, ts)]
    events: list[dict[str, Any]] = []

    if kind == "user":
        if rec.get("promptSource") in _TURN_START_SOURCES:
            events.append({"kind": "turn", "state": "start", "ts": ts})
        if isinstance(content, str):
            events.extend(_parse_user_text(content, ts))
        elif isinstance(content, list):
            for block in content:
                if not isinstance(block, dict):
                    continue
                btype = block.get("type")
                if btype == "text":
                    events.extend(_parse_user_text(str(block.get("text") or ""), ts))
                elif btype == "tool_result":
                    tuid = str(block.get("tool_use_id") or "")
                    if not tuid:
                        continue
                    body = _truncate(_extract_text_content(block.get("content")), TOOL_RESULT_MAX)
                    if not body:
                        recovered = _format_claude_tool_use_result(rec)
                        if recovered:
                            body = _truncate(recovered, TOOL_RESULT_MAX)
                    failed = bool(block.get("is_error"))
                    events.append({
                        "kind": "tool_result",
                        "tool_use_id": tuid,
                        "content": body,
                        "is_error": failed,
                        "exit": _exit_code(body, _CLAUDE_EXIT_RE) if failed else None,
                        "ts": ts,
                    })
    elif kind == "assistant":
        if isinstance(content, str):
            text = content.strip()
            if text:
                events.append({"kind": "assistant", "text": text, "ts": ts})
        elif isinstance(content, list):
            for block in content:
                if not isinstance(block, dict):
                    continue
                btype = block.get("type")
                if btype == "text":
                    text = str(block.get("text") or "").strip()
                    if text:
                        events.append({"kind": "assistant", "text": text, "ts": ts})
                elif btype == "tool_use":
                    tid = str(block.get("id") or "")
                    name = str(block.get("name") or "tool")
                    inp = block.get("input")
                    ev: dict[str, Any] = {
                        "kind": "tool_call",
                        "id": tid,
                        "name": name,
                        "summary": _tool_summary(name, inp),
                        "input": _format_tool_input(inp),
                        "ts": ts,
                        "waiting": name == "AskUserQuestion",
                    }
                    if name == "AskUserQuestion":
                        ask = _parse_ask(inp, cli="claude")
                        if ask:
                            ev["ask"] = ask
                    events.append(ev)
    return events


# The context window by model family: the transcript names the model and not its window. From Claude
# Code's model configuration page (2026-12): these run with 1M by default. The 4.6 models have 1M only
# through a `[1m]` suffix that the transcript leaves out, so theirs, like any other model's, is not known.
# A session with CLAUDE_CODE_DISABLE_1M_CONTEXT=1 has 200k, which the transcript does not say either.
_CLAUDE_WINDOWS = {
    "claude-fable-5": 1_000_000,
    "claude-opus-5": 1_000_000,
    "claude-opus-4-7": 1_000_000,
    "claude-opus-4-8": 1_000_000,
    "claude-sonnet-5": 1_000_000,
    "claude-haiku-5-5": 1_000_000,
}
# Where Claude Code compacts these by default (the same page; 366k to 372k in transcripts).
_CLAUDE_COMPACTS_AT = 367_000
# It also compacts a session left idle, at any fill: some 54 minutes after the last reply, where a full
# context is compacted within minutes. The record does not say which it was.
_CLAUDE_IDLE_S = 30 * 60


def _claude_window(model: Any) -> int | None:
    if not isinstance(model, str):
        return None
    return next((n for family, n in _CLAUDE_WINDOWS.items() if model == family or model.startswith(family + "-")), None)


class ClaudeContextMeter(ContextMeter):
    """From a reply's `message.usage` (new, cache-read and cache-written input tokens) and a
    compaction's `compactMetadata`."""

    def __init__(self) -> None:
        super().__init__()
        self._replied: float | None = None

    def feed(self, rec: dict[str, Any]) -> None:
        if rec.get("isSidechain"):
            return
        ts = _iso_ts(rec.get("timestamp"))
        if rec.get("type") == "system" and rec.get("subtype") == "compact_boundary":
            meta = rec.get("compactMetadata")
            meta = meta if isinstance(meta, dict) else {}
            self.tokens = _count(meta.get("postTokens"))
            took_s = (_count(meta.get("durationMs")) or 0) / 1000
            idle = ts is not None and self._replied is not None and ts - took_s - self._replied >= _CLAUDE_IDLE_S
            if meta.get("trigger") == "auto" and not idle:
                self.compacted_at(_count(meta.get("preTokens")))
            return
        msg = rec.get("message")
        if rec.get("type") != "assistant" or not isinstance(msg, dict) or msg.get("model") == "<synthetic>":
            return
        self._replied = ts or self._replied
        usage = msg.get("usage")
        new = _count(usage.get("input_tokens")) if isinstance(usage, dict) else None
        if new is None:
            return
        self.tokens = new + sum(_count(usage.get(k)) or 0 for k in ("cache_read_input_tokens", "cache_creation_input_tokens"))
        self.window = _claude_window(msg.get("model"))
        self.usual = _CLAUDE_COMPACTS_AT if self.window else None


class ClaudeUsageReader(UsageReader):
    """From a reply's `message.usage`. A reply is one record per content block, each with the whole
    reply's usage, so a message id counts once. A reply in fast mode, which has its own price, counts for
    the model `<id>-fast`."""

    marks = (b'"usage"',)

    def __init__(self, model: str | None = None, effort: str | None = None) -> None:
        super().__init__(model, effort)
        self._seen: deque[str] = deque(maxlen=64)

    def feed(self, rec: dict[str, Any]) -> Usage | None:
        msg = rec.get("message")
        if rec.get("type") != "assistant" or not isinstance(msg, dict) or msg.get("model") == "<synthetic>":
            return None
        usage, mid = msg.get("usage"), str(msg.get("id") or "")
        new = _count(usage.get("input_tokens")) if isinstance(usage, dict) else None
        if new is None or (mid and mid in self._seen):
            return None
        self._seen.append(mid)
        self.ran_on(f"{msg.get('model')}-fast" if usage.get("speed") == "fast" else msg.get("model"), rec.get("effort"))
        written, split = _count(usage.get("cache_creation_input_tokens")) or 0, usage.get("cache_creation")
        hour = min(written, _count(split.get("ephemeral_1h_input_tokens")) or 0) if isinstance(split, dict) else 0
        return self.usage(rec.get("timestamp"), new, usage.get("cache_read_input_tokens"), usage.get("output_tokens"),
                          written - hour, hour)


CLAUDE_CHAT_ADAPTER = ChatAdapter(
    cli="claude",
    transcript_root=claude_transcript_root,
    find_transcript=claude_find_transcript,
    make_parser=lambda: _RecordParser(claude_parse_record),
    # Observed on Claude Code 2.1.358: Esc interrupts the turn and submits what is held; Up returns
    # every held message to the box, and Ctrl+U with Backspace clears one line of it. Esc on a
    # permission prompt was not tried, so Stop is not declared safe there.
    input={
        "queues": True,
        "queue_reported": True,
        "send_now": {"keys": "\x1b"},
        "held": None,
        "edit": {"take_back": "\x1b[A", "clear_line": "\x15\x7f", "takes_all": True},
        "stop": {"keys": "\x1b", "safe_on_prompt": False},
        # Documented: `/compact [instructions]`.
        "compact": {"command": "/compact", "text": True, "answers": False},
    },
    make_meter=ClaudeContextMeter,
    make_usage=ClaudeUsageReader,
    answer_keys=claude_answer_keys,
    ask_key_spec=_CLAUDE_ASK_KEYS,
)


# --- Codex: the thread's rollout file ------------------------------------------------------------

CODEX_WAKE_PREFIX = "Agent notification"
_CODEX_CMD_RE = re.compile(r'\bcmd:\s*("(?:[^"\\]|\\.)*")')
_CODEX_EXIT_RE = re.compile(r"(?i)\b(?:exited with code|exit code:?)\s+(-?\d+)")
_CODEX_CALL_TYPES = frozenset({"custom_tool_call", "function_call"})
_CODEX_OUTPUT_TYPES = frozenset({"custom_tool_call_output", "function_call_output"})


def codex_transcript_root() -> Path:
    """Directory holding Codex rollout files: `$CODEX_HOME/sessions` (default `~/.codex/sessions`)."""
    home = os.environ.get("CODEX_HOME", "").strip()
    base = Path(home).expanduser() if home else Path.home() / ".codex"
    return base / "sessions"


def _resolved_root(root: Path) -> Path | None:
    try:
        real = root.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    return real if real.is_dir() else None


def _clean_session_id(session_id: str | None) -> str | None:
    """The session id when it is safe in a file name, "" when there is none, None when it is not."""
    sid = str(session_id or "").strip()
    if sid and (not _SESSION_ID_RE.fullmatch(sid) or sid in (".", "..")):
        return None
    return sid


def _known_file(known_path: str | None, root_real: Path) -> Path | None:
    if not (isinstance(known_path, str) and known_path.strip() and "\0" not in known_path):
        return None
    p = Path(known_path.strip())
    return _is_safe_regular_under(p, root_real) if p.is_absolute() else None


def codex_find_transcript(session_id: str | None = None, known_path: str | None = None) -> Path | None:
    """The validated real path of a Codex thread's rollout
    (`<sessions>/YYYY/MM/DD/rollout-<local time>-<thread id>.jsonl`), or None. The day directory is
    the thread's start day in local time, so the search by id covers every day directory."""
    root_real = _resolved_root(codex_transcript_root())
    sid = _clean_session_id(session_id)
    if root_real is None or sid is None:
        return None
    safe = _known_file(known_path, root_real)
    if safe is not None and safe.suffix == ".jsonl" and safe.name.startswith("rollout-"):
        if not sid or safe.stem.endswith("-" + sid):
            return safe
    if not sid:
        return None
    best: tuple[float, Path] | None = None
    try:
        hits = list(root_real.glob(f"*/*/*/rollout-*-{sid}.jsonl"))
    except OSError:
        return None
    for cand in hits:
        safe = _is_safe_regular_under(cand, root_real)
        if safe is None:
            continue
        try:
            mtime = safe.stat().st_mtime
        except OSError:
            continue
        if best is None or mtime > best[0]:
            best = (mtime, safe)
    return best[1] if best is not None else None


def _codex_text(content: Any) -> str:
    """The text of a Codex content value: a string, or a list of `{type, text}` parts."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = [str(part.get("text") or "") for part in content if isinstance(part, dict)]
        return "\n".join(x for x in parts if x)
    return ""


def _codex_call(payload: dict[str, Any], ts: float | None) -> list[dict[str, Any]]:
    call_id = str(payload.get("call_id") or "")
    if not call_id:
        return []
    name = str(payload.get("name") or "tool")
    commands: list[str] = []
    if payload.get("type") == "custom_tool_call":
        # Code mode: the input is a script that can run several commands.
        raw = str(payload.get("input") or "")
        for quoted in _CODEX_CMD_RE.findall(raw):
            try:
                commands.append(str(json.loads(quoted)))
            except ValueError:
                continue
        summary = _one_line(commands[0]) if commands else _one_line(raw)
        if len(commands) > 1:
            summary = _one_line(f"{commands[0]} (+{len(commands) - 1} more)")
        shown = commands[0] if len(commands) == 1 else _truncate(raw, TOOL_INPUT_MAX)
    else:
        raw = payload.get("arguments")
        args: Any = raw
        if isinstance(raw, str):
            try:
                args = json.loads(raw)
            except ValueError:
                args = raw
        cmd = args.get("cmd") if isinstance(args, dict) else None
        if isinstance(cmd, str) and cmd.strip():
            summary, shown = _one_line(cmd), _truncate(cmd, TOOL_INPUT_MAX)
        else:
            summary, shown = _tool_summary(name, args), _format_tool_input(args)
    return [{
        "kind": "tool_call",
        "id": call_id,
        "name": name,
        "summary": summary,
        "input": shown,
        "ts": ts,
        "waiting": name == "request_user_input",
    }]


def _codex_output(payload: dict[str, Any], ts: float | None) -> list[dict[str, Any]]:
    call_id = str(payload.get("call_id") or "")
    if not call_id:
        return []
    body = _codex_text(payload.get("output"))
    code = _exit_code(body, _CODEX_EXIT_RE)
    return [{
        "kind": "tool_result",
        "tool_use_id": call_id,
        "content": _truncate(body, TOOL_RESULT_MAX),
        "is_error": code is not None,
        "exit": code,
        "ts": ts,
    }]


def codex_parse_record(rec: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert one record of a Codex rollout into 0 or more common chat events.

    A text is in the file twice (`response_item` and `event_msg`/`item_completed`): the user's and the
    CLI's texts are taken from `item_completed`, which leaves out the injected context records; calls
    and results from `response_item`, which pairs them by `call_id`."""
    if not isinstance(rec, dict):
        return []
    payload = rec.get("payload")
    if not isinstance(payload, dict):
        return []
    ts = _iso_ts(rec.get("timestamp"))
    kind = rec.get("type")
    if kind == "compacted":
        summary = (
            _codex_text(payload.get("message"))
            or _codex_text(payload.get("summary"))
            or _codex_text(payload.get("content"))
        )
        return [_compaction_event(summary, ts)]
    ptype = payload.get("type")
    if kind == "response_item":
        if ptype in _CODEX_CALL_TYPES:
            return _codex_call(payload, ts)
        if ptype in _CODEX_OUTPUT_TYPES:
            return _codex_output(payload, ts)
        return []
    if kind != "event_msg":
        return []
    if ptype == "context_compacted":
        summary = (
            _codex_text(payload.get("message"))
            or _codex_text(payload.get("summary"))
            or _codex_text(payload.get("content"))
        )
        return [_compaction_event(summary, ts)]
    if ptype == "task_started":
        return [{"kind": "turn", "state": "start", "ts": ts}]
    if ptype == "task_complete":
        return [{"kind": "turn", "state": "end", "ts": ts}]
    if ptype == "turn_aborted":
        events: list[dict[str, Any]] = []
        if payload.get("reason") == "interrupted":
            events.append(_notice_event("interrupted", "Interrupted", "", "", ts))
        events.append({"kind": "turn", "state": "end", "ts": ts})
        return events
    if ptype != "item_completed":
        return []
    item = payload.get("item")
    if not isinstance(item, dict):
        return []
    itype = item.get("type")
    text = _codex_text(item.get("content")).strip()
    if itype == "UserMessage":
        if not text:
            return []
        if _is_compaction_restore(text):
            return [_compaction_restore_event(text, ts)]
        if text.startswith(CODEX_WAKE_PREFIX):
            # A wake written by the team's own watcher: nearly every user record of a member.
            rest = text[len(CODEX_WAKE_PREFIX):].lstrip(": ")
            return [_notice_event("wake", CODEX_WAKE_PREFIX, _first_line(rest), _truncate(text, TOOL_RESULT_MAX), ts)]
        return [{"kind": "user", "text": text, "ts": ts}]
    if itype == "AgentMessage":
        return [{"kind": "assistant", "text": text, "ts": ts}] if text else []
    if itype == "HookPrompt":
        if _is_compaction_restore(text):
            return [_compaction_restore_event(text, ts)]
        return [_notice_event("hook", "Hook", _first_line(text), _truncate(text, TOOL_RESULT_MAX), ts)]
    return []


class CodexContextMeter(ContextMeter):
    """From a `token_count` event: the last request's tokens and the model's window. The window it
    reports is 95 % of the raw one, and its default limit 90 % of the raw one. A compaction
    leaves the fill unknown until the next one; its record does not say whether the CLI compacted by
    itself."""

    def feed(self, rec: dict[str, Any]) -> None:
        if rec.get("type") == "compacted":
            self.tokens = None
            return
        payload = rec.get("payload")
        if rec.get("type") != "event_msg" or not isinstance(payload, dict) or payload.get("type") != "token_count":
            return
        info = payload.get("info")
        last = info.get("last_token_usage") if isinstance(info, dict) else None
        if not isinstance(last, dict):
            return  # only the account's limits
        self.tokens = _count(last.get("total_tokens"))
        self.window = _count(info.get("model_context_window")) or None
        self.usual = self.window * 90 // 95 if self.window else None


class CodexUsageReader(UsageReader):
    """From a `token_count` event's `last_token_usage`: its input includes what was read from the
    cache and written to it, its output the reasoning. An event that repeats the thread's total (new account limits only) is no request."""

    marks = (b'"token_count"', b'"turn_context"')

    def __init__(self, model: str | None = None, effort: str | None = None) -> None:
        super().__init__(model, effort)
        self._total: Any = None

    def feed(self, rec: dict[str, Any]) -> Usage | None:
        payload = rec.get("payload")
        if not isinstance(payload, dict):
            return None
        if rec.get("type") == "turn_context":
            self.ran_on(payload.get("model"), payload.get("effort"))
            return None
        info = payload.get("info") if rec.get("type") == "event_msg" and payload.get("type") == "token_count" else None
        last = info.get("last_token_usage") if isinstance(info, dict) else None
        if not isinstance(last, dict):
            return None
        total = info.get("total_token_usage")
        if total is not None and total == self._total:
            return None
        self._total = total
        whole, cached = _count(last.get("input_tokens")), _count(last.get("cached_input_tokens")) or 0
        written = _count(last.get("cache_write_input_tokens")) or 0
        return self.usage(rec.get("timestamp"), None if whole is None else max(0, whole - cached - written), cached,
                          last.get("output_tokens"), written)


CODEX_CHAT_ADAPTER = ChatAdapter(
    cli="codex",
    transcript_root=codex_transcript_root,
    find_transcript=codex_find_transcript,
    make_parser=lambda: _RecordParser(codex_parse_record),
    # Observed on codex 0.180.0: Enter while a turn runs holds the message until the next tool call
    # and nothing is written until it is delivered; Esc interrupts and delivers it (sending the text
    # again would deliver it twice); a held message cannot be taken back; Esc on a permission prompt
    # declines the request.
    input={
        "queues": True,
        "queue_reported": False,
        "send_now": {"keys": "\x1b"},
        "held": None,
        "edit": None,
        "stop": {"keys": "\x1b", "safe_on_prompt": False},
        # From the source of 0.180.0: `/compact` takes no text (with one, the line is sent to the model
        # as a message) and is refused while a turn runs.
        "compact": {"command": "/compact", "text": False, "answers": False},
    },
    make_meter=CodexContextMeter,
    make_usage=CodexUsageReader,
)


# --- agy: the conversation's transcript_full.jsonl ------------------------------------------------

_AGY_LOG_NAMES = ("transcript_full.jsonl", "transcript.jsonl")
_AGY_PRODUCTS = ("antigravity-cli", "antigravity", "antigravity-ide")
_AGY_BLOCK_RE = re.compile(r"<(USER_REQUEST|ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>(.*?)</\1>", re.DOTALL)
_AGY_MESSAGE_RE = re.compile(r"\A\[Message\]\s.*?\bsender=(\S+)\s.*?\bcontent=(.*)\Z", re.DOTALL)
_AGY_EXIT_RE = re.compile(r"(?i)\bexited with code (-?\d+)")
_AGY_SESSION_START = "The following system message was injected by a SessionStart hook:"
_AGY_STOP_HOOK = "Stop hook blocked termination:"


def agy_transcript_root() -> Path:
    """The directory that holds agy's conversations: `$ANTIGRAVITY_APP_DATA_DIR/brain` when that is
    set, else the first `~/.gemini/<product>/brain` that exists, in `agy_transcript_path`'s order.

    The root is the `brain` directory itself, not `~/.gemini` above it: a host may keep `brain` as a
    symlink to shared storage, and a transcript is then under the link's target, outside `~/.gemini`.
    Transcripts are confined to the resolved root, so the root must be what the link points to."""
    env_dir = os.environ.get("ANTIGRAVITY_APP_DATA_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser() / "brain"
    brains = [Path.home() / ".gemini" / prod / "brain" for prod in _AGY_PRODUCTS]
    return next((b for b in brains if b.is_dir()), brains[0])


def agy_find_transcript(session_id: str | None = None, known_path: str | None = None) -> Path | None:
    """The validated real path of an agy conversation's transcript, or None: `transcript_full.jsonl`
    (nothing cut, arguments as JSON values) and else `transcript.jsonl` beside it. The session row
    holds the conversation id and no path, so the file is found from the id."""
    root_real = _resolved_root(agy_transcript_root())
    sid = _clean_session_id(session_id)
    if root_real is None or sid is None:
        return None
    places: list[Path] = []
    if sid:
        places = [root_real / sid / ".system_generated" / "logs"]
    else:
        safe = _known_file(known_path, root_real)
        if safe is not None and safe.name in _AGY_LOG_NAMES:
            places = [safe.parent]
    for logs in places:
        for name in _AGY_LOG_NAMES:
            safe = _is_safe_regular_under(logs / name, root_real)
            if safe is not None:
                return safe
    return None


def _agy_arg(value: Any) -> Any:
    """An argument value: `transcript.jsonl` holds each as a JSON-encoded string, the full file as itself."""
    if isinstance(value, str) and value[:1] in ('"', "[", "{"):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def agy_read_full_checkpoint(
    transcript_path: Path | None,
    step_index: int,
    *,
    root_real: Path | None = None,
) -> str | None:
    """Read the untruncated `CHECKPOINT.content` at `step_index` from `transcript_full.jsonl` beside
    `transcript_path`, strictly confined under `root_real` (or `agy_transcript_root()`). Returns None
    when missing, outside the root, or on any error."""
    if transcript_path is None or not isinstance(step_index, int) or isinstance(step_index, bool):
        return None
    root = root_real if root_real is not None else _resolved_root(agy_transcript_root())
    if root is None:
        return None
    full_path = _is_safe_regular_under(transcript_path.parent / "transcript_full.jsonl", root)
    if full_path is None:
        return None
    try:
        with full_path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if '"CHECKPOINT"' not in line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if (
                    isinstance(rec, dict)
                    and rec.get("type") == "CHECKPOINT"
                    and rec.get("step_index") == step_index
                    and isinstance(rec.get("content"), str)
                ):
                    return rec["content"]
    except OSError:
        return None
    return None


def _agy_system_notice(content: str, ts: float | None) -> dict[str, Any]:
    end = content.rfind("</SYSTEM_MESSAGE>")
    start = content.rfind("<SYSTEM_MESSAGE>", 0, end) if end >= 0 else -1
    inner = (content[start + len("<SYSTEM_MESSAGE>"):end] if start >= 0 else content).strip()
    if _is_compaction_restore(inner):
        return _compaction_restore_event(inner, ts)
    detail = _truncate(inner, TOOL_RESULT_MAX)
    if inner.startswith(_AGY_SESSION_START):
        return _notice_event("hook", "Session start", _first_line(inner[len(_AGY_SESSION_START):].strip()), detail, ts)
    if inner.startswith(_AGY_STOP_HOOK):
        return _notice_event("hook", "Stop hook", _first_line(inner[len(_AGY_STOP_HOOK):].strip()), detail, ts)
    m = _AGY_MESSAGE_RE.match(inner)
    if m:
        body = m.group(2).strip()
        lines = [ln.strip() for ln in body.splitlines() if ln.strip()]
        if body.startswith("Task id ") and lines and "finished" in lines[0]:
            return _notice_event("task", "Background task finished", lines[1] if len(lines) > 1 else "", detail, ts)
        return _notice_event("message", "Agent message", _first_line(body), detail, ts)
    return _notice_event("system", "System message", _first_line(inner), detail, ts)


class AgyChatParser:
    """Converts the records of an agy transcript into common chat events.

    A tool call has no id. The calls of the `PLANNER_RESPONSE` at step `S` get the ids `agy-S-0`,
    `agy-S-1`, ...; their results are the `GENERIC` records at the steps `S+1`, `S+2`, ... in order.
    Any other record ends the pairing (a restart skips the calls that did not run)."""

    def __init__(self) -> None:
        self._base: int | None = None
        self._count = 0
        self._bare_compact = False  # a `/compact` without text awaits its checkpoint

    def feed(self, rec: dict[str, Any]) -> list[dict[str, Any]]:
        if not isinstance(rec, dict):
            return []
        typ = rec.get("type")
        step = rec.get("step_index")
        ts = _iso_ts(rec.get("created_at"))
        content = rec.get("content")
        text = content if isinstance(content, str) else ""
        if typ == "GENERIC":
            base = self._base
            if base is None or not isinstance(step, int) or isinstance(step, bool) or not base < step <= base + self._count:
                return []
            failed = rec.get("status") == "ERROR"
            code = _exit_code(text, _AGY_EXIT_RE)
            return [{
                "kind": "tool_result",
                "tool_use_id": f"agy-{base}-{step - base - 1}",
                "content": _truncate(text, TOOL_RESULT_MAX),
                "is_error": failed or code is not None,
                "exit": code,
                "ts": ts,
            }]
        self._base = None
        self._count = 0
        if typ == "USER_INPUT":
            blocks = _AGY_BLOCK_RE.findall(text)
            asked = "\n\n".join(body.strip() for tag, body in blocks if tag == "USER_REQUEST")
            if not blocks:
                asked = text.strip()
            self._bare_compact = asked.strip() == "/compact"
            events: list[dict[str, Any]] = [{"kind": "turn", "state": "start", "ts": ts}]
            if asked:
                events.append({"kind": "user", "text": asked, "ts": ts})
            return events
        if typ == "SYSTEM_MESSAGE":
            # An injected message starts a turn, as the user's does.
            return [{"kind": "turn", "state": "start", "ts": ts}, _agy_system_notice(text, ts)]
        if typ == "CHECKPOINT":
            sidx = step if isinstance(step, int) and not isinstance(step, bool) else None
            events = [_compaction_event(text, ts, step_index=sidx)]
            # No reply follows a bare `/compact`, so its checkpoint is all that ends the turn. With
            # text the agent goes on to act on it, and its own reply ends the turn.
            if self._bare_compact:
                events.append({"kind": "turn", "state": "end", "ts": ts})
                self._bare_compact = False
            return events
        if typ != "PLANNER_RESPONSE":
            return []
        self._bare_compact = False
        events = []
        if text.strip():
            events.append({"kind": "assistant", "text": text.strip(), "ts": ts})
        calls = rec.get("tool_calls")
        calls = [c for c in calls if isinstance(c, dict)] if isinstance(calls, list) else []
        if calls and isinstance(step, int) and not isinstance(step, bool):
            self._base, self._count = step, len(calls)
            for i, call in enumerate(calls):
                name = str(call.get("name") or "tool")
                raw = call.get("args")
                args = {str(k): _agy_arg(v) for k, v in raw.items()} if isinstance(raw, dict) else raw
                # The argument names differ by tool: the first text argument says what the call is about.
                texts = [v for v in args.values() if isinstance(v, str) and v.strip()] if isinstance(args, dict) else []
                ev = {
                    "kind": "tool_call",
                    "id": f"agy-{step}-{i}",
                    "name": name,
                    "summary": _one_line(texts[0]) if texts else _tool_summary(name, args),
                    "input": _truncate(texts[0], TOOL_INPUT_MAX) if len(texts) == 1 == len(args or ()) else _format_tool_input(args),
                    "ts": ts,
                    "waiting": name == "ask_question",
                }
                if name == "ask_question":
                    ask = _parse_ask(args, cli="agy")
                    if ask:
                        ev["ask"] = ask
                events.append(ev)
        elif not calls:
            # A reply that calls no tool is the last step of its turn: the transcript has no other mark.
            events.append({"kind": "turn", "state": "end", "ts": ts})
        return events


# Where agy 1.5.18 compacts by itself (508k to 517k in transcripts); its documentation has no number.
_AGY_COMPACTS_AT = 513_000


class AgyContextMeter(ContextMeter):
    """From a `PLANNER_RESPONSE`: its new and cache-read input tokens. The transcript names no window.
    A compaction leaves the fill unknown until the next response; one that a `/compact` asked for is
    not one of the CLI's own."""

    def __init__(self) -> None:
        super().__init__()
        self.usual = _AGY_COMPACTS_AT
        self._asked = False

    def feed(self, rec: dict[str, Any]) -> None:
        typ = rec.get("type")
        if typ == "USER_INPUT":
            text = str(rec.get("content") or "")
            asked = [body for tag, body in _AGY_BLOCK_RE.findall(text) if tag == "USER_REQUEST"] or [text]
            self._asked = any(re.match(r"\s*/compact\b", body) for body in asked)
        elif typ == "CHECKPOINT":
            if not self._asked:
                self.compacted_at(self.tokens)
            self.tokens, self._asked = None, False
        elif typ == "PLANNER_RESPONSE":
            self._asked = False
            new = _count(rec.get("input_tokens"))
            if new is not None:
                self.tokens = new + (_count(rec.get("cache_read_tokens")) or 0)


class AgyUsageReader(UsageReader):
    """From a `PLANNER_RESPONSE`, and from a `CHECKPOINT`: the request that compacted, which names no
    model, so it counts for the last one."""

    marks = (b'"input_tokens"',)

    def feed(self, rec: dict[str, Any]) -> Usage | None:
        if rec.get("type") not in ("PLANNER_RESPONSE", "CHECKPOINT"):
            return None
        if str(rec.get("model") or "").lower() != "auto":
            self.ran_on(rec.get("model"), rec.get("effort"))
        return self.usage(rec.get("created_at"), _count(rec.get("input_tokens")), rec.get("cache_read_tokens"), rec.get("output_tokens"))


AGY_CHAT_ADAPTER = ChatAdapter(
    cli="agy",
    transcript_root=agy_transcript_root,
    find_transcript=agy_find_transcript,
    make_parser=AgyChatParser,
    # Observed on agy 1.5.18 (`queuedMessages` at its default): a message entered while a turn runs is
    # held, unrecorded, until the turn ends; all held arrive as one message. Alt-M on the empty box
    # sends them into the running turn (a draft typed in the box goes with them), to be read after the
    # current step; with nothing held, or at a question, it does nothing. Taking a message back and
    # stopping the turn were not tried, so neither is offered.
    input={
        "queues": True,
        "queue_reported": False,
        "send_now": {"keys": "\x1bm", "interrupts": False},
        "held": {"until": "turn_end", "joined": True},
        "edit": None,
        "stop": None,
        # Documented: the text guides the summary, and the agent then acts on it in the same turn.
        "compact": {"command": "/compact", "text": True, "answers": True},
    },
    make_meter=AgyContextMeter,
    make_usage=AgyUsageReader,
    answer_keys=agy_answer_keys,
    ask_key_spec=_AGY_ASK_KEYS,
)

# --- Grok Build: the transcript its agent host writes, and the session's own files ----------------

_GROK_QUERY_RE = re.compile(r"<user_query>\n?(.*?)\n?</user_query>", re.DOTALL)
_GROK_TIME_RE = re.compile(r"<timestamp>\w+, (\w{3} \d{1,2}, \d{4}, \d{1,2}:\d{2} [AP]M) \(UTC(?:([+-])(\d{1,2})(?::(\d{2}))?)?\)</timestamp>")
_GROK_EXIT_RE = re.compile(r"\Aexit: (\d+)\b")
# Grok Build puts this ahead of what it kept when it compacts.
_GROK_COMPACTED = "<available_subagent_types>"
# Documented: it compacts by itself at 85 % of the window (`[session] auto_compact_threshold_percent`).
_GROK_COMPACTS_AT = 0.85


def grok_transcript_root() -> Path:
    """The directory with Grok Build's transcripts, one directory per working directory."""
    return grok.agent_host_dir() / "projects"


def grok_find_transcript(session_id: str | None = None, known_path: str | None = None) -> Path | None:
    """The validated real path of a session's transcript, `<directory>/agent-transcripts/<id>/<id>.jsonl`,
    or None. Found from the id: the directory's name is made from the working directory, not reversibly."""
    root_real = _resolved_root(grok_transcript_root())
    sid = _clean_session_id(session_id)
    if root_real is None or not sid:
        return None
    try:
        with os.scandir(root_real) as it:
            places = [Path(e.path) / "agent-transcripts" / sid / f"{sid}.jsonl" for e in it if e.is_dir(follow_symlinks=False)]
    except OSError:
        return None
    found = [p for place in places if (p := _is_safe_regular_under(place, root_real)) is not None]
    return max(found, key=lambda p: p.stat().st_mtime, default=None)


def _grok_ts(text: str) -> float | None:
    """When a message was sent. The transcript has the minute; this is its last second, or now within
    it, so that a message is never dated before the page sent it."""
    m = _GROK_TIME_RE.search(text)
    if not m:
        return None
    try:
        at = datetime.strptime(m.group(1), "%b %d, %Y, %I:%M %p").replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None
    offset = int(m.group(3) or 0) * 3600 + int(m.group(4) or 0) * 60
    at += offset if m.group(2) == "-" else -offset
    return max(at, min(at + 59, time.time()))


class GrokChatParser:
    """Converts the records of a Grok Build transcript into common chat events.

    They have the messages and the calls, no results and no turn ends, and only the user's have a time:
    `GrokSession` reads the rest. After a compaction the last message is there a second time."""

    def __init__(self) -> None:
        self._asked: str | None = None
        self._compacted = False

    def feed(self, rec: dict[str, Any]) -> list[dict[str, Any]]:
        message = rec.get("message")
        content = message.get("content") if isinstance(message, dict) else None
        blocks = [b for b in content if isinstance(b, dict)] if isinstance(content, list) else []
        if rec.get("role") == "user":
            return self._user("\n".join(str(b.get("text") or "") for b in blocks if b.get("type") == "text"))
        if rec.get("role") != "assistant":
            return []
        self._compacted = False
        events: list[dict[str, Any]] = []
        for b in blocks:
            if b.get("type") == "text" and str(b.get("text") or "").strip():
                events.append({"kind": "assistant", "text": str(b["text"]).strip(), "ts": None})
            elif b.get("type") == "tool_use":
                name, args = str(b.get("name") or "tool"), b.get("input")
                ask = _parse_ask(args, cli="grok") if name == "AskQuestion" else []
                events.append({
                    "kind": "tool_call",
                    "id": str(b.get("id") or ""),
                    "name": name,
                    "summary": _one_line(ask[0]["question"]) if ask else _tool_summary(name, args),
                    "input": _format_tool_input(args),
                    "ts": None,
                    "waiting": name == "AskQuestion",
                    **({"ask": ask} if ask else {}),
                })
        return events

    def _user(self, text: str) -> list[dict[str, Any]]:
        ts = _grok_ts(text)
        if text.startswith(_GROK_COMPACTED):
            self._compacted = True
            return [_compaction_event("", ts)]
        found = _GROK_QUERY_RE.search(text)
        asked = found.group(1) if found else _GROK_TIME_RE.sub("", text).strip()
        repeated = self._compacted and asked == self._asked
        self._asked, self._compacted = asked, False
        return [] if repeated else _parse_user_text(asked, ts)


class GrokSession(SessionReader):
    """Tool results, turns, compactions and the context's fill, from the session's own files."""

    def __init__(self, transcript: Path) -> None:
        self._files = grok.session_files(transcript)
        self._running: bool | None = None
        self._compactions = self._files.compactions()

    def read(self, more: bool) -> list[dict[str, Any]]:
        first, now = self._running is None, time.time()
        running = self._files.running()
        events: list[dict[str, Any]] = []
        for r in self._files.new_results():
            code = _exit_code(r.text, _GROK_EXIT_RE)
            events.append({"kind": "tool_result", "tool_use_id": r.call_id, "content": _truncate(r.text, TOOL_RESULT_MAX),
                           "is_error": r.is_error or code is not None, "exit": code, "ts": None if first else now})
        compactions = self._files.compactions()
        if compactions > self._compactions:
            events.append(_compaction_event("", now))
        self._compactions = compactions
        # A reply that is read once its turn has ended would look like a new turn: the end follows it.
        if running != self._running or (more and not running):
            at = self._files.last_active() if first else now
            events.append({"kind": "turn", "state": "start" if running else "end", "ts": at})
        self._running = running
        return events

    def context(self) -> dict[str, Any] | None:
        if self._files.context is None:
            return None
        tokens, window = self._files.context
        return {"tokens": tokens, "window": window, "compact_at": int(window * _GROK_COMPACTS_AT), "about": True}


def grok_session_usage(transcript: Path, effort: str | None) -> list[Usage]:
    """What each turn cost, from the session's `usage.json`; a turn counts at its end. `inputTokens`
    includes the tokens read from and written to the cache, `outputTokens` the reasoning."""
    try:
        turns = json.loads((grok.session_files(transcript).directory / "usage.json").read_bytes())["turns"]
    except (OSError, KeyError, TypeError, ValueError):
        return []
    out: list[Usage] = []
    for turn in turns if isinstance(turns, list) else []:
        at = _iso_ts(turn.get("endedAt")) if isinstance(turn, dict) else None
        models = turn.get("modelUsage") if at is not None else None
        for model, used in models.items() if isinstance(models, dict) else ():
            if at is None or not isinstance(used, dict) or not MODEL_NAME_RE.fullmatch(model):
                continue
            cached, written = _count(used.get("cachedReadTokens")) or 0, _count(used.get("cacheCreationTokens")) or 0
            out.append(Usage(at, model, clean_effort(effort), max(0, (_count(used.get("inputTokens")) or 0) - cached - written),
                             cached, written, 0, _count(used.get("outputTokens")) or 0, requests=_count(used.get("modelCalls")) or 1))
    return out


GROK_CHAT_ADAPTER = ChatAdapter(
    cli="grok",
    transcript_root=grok_transcript_root,
    find_transcript=grok_find_transcript,
    make_parser=GrokChatParser,
    # Observed on Grok Build 2.0.15: a message entered while a turn runs is held, unrecorded, until the
    # turn ends; all held arrive as one message. Enter on the empty box cancels the turn and sends them;
    # with nothing held it does nothing. Ctrl-C cancels a turn (between turns, pressed twice, it quits);
    # at a question it was not tried. Taking a message back was not tried either.
    input={
        "queues": True,
        "queue_reported": False,
        "send_now": {"keys": "\r"},
        "held": {"until": "turn_end", "joined": True},
        "edit": None,
        "stop": {"keys": "\x03", "safe_on_prompt": False},
        # Documented without a text.
        "compact": {"command": "/compact", "text": False, "answers": False},
    },
    make_meter=NoContextMeter,
    make_usage=UsageReader,
    open_session=GrokSession,
    session_usage=grok_session_usage,
)

CHAT_ADAPTERS: dict[str, ChatAdapter] = {
    "claude": CLAUDE_CHAT_ADAPTER,
    "codex": CODEX_CHAT_ADAPTER,
    "agy": AGY_CHAT_ADAPTER,
    "grok": GROK_CHAT_ADAPTER,
}


def get_chat_adapter(cli: str | None) -> ChatAdapter | None:
    """Return the chat transcript adapter for `cli`, or None when unsupported."""
    if not cli:
        return None
    return CHAT_ADAPTERS.get(str(cli).strip().lower())


__all__ = [
    "AGY_CHAT_ADAPTER",
    "AgyChatParser",
    "CHAT_ADAPTERS",
    "CLAUDE_CHAT_ADAPTER",
    "CODEX_CHAT_ADAPTER",
    "ChatAdapter",
    "ChatParser",
    "ContextMeter",
    "agy_find_transcript",
    "agy_answer_keys",
    "agy_read_full_checkpoint",
    "agy_transcript_root",
    "GROK_CHAT_ADAPTER",
    "GrokChatParser",
    "SessionReader",
    "grok_find_transcript",
    "grok_transcript_root",
    "claude_answer_keys",
    "claude_find_transcript",
    "claude_parse_record",
    "claude_transcript_root",
    "codex_find_transcript",
    "codex_parse_record",
    "codex_transcript_root",
    "get_chat_adapter",
]
