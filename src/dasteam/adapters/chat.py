# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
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

Only Claude Code is registered in this prototype; other CLIs return None from `get_chat_adapter`.
"""

from __future__ import annotations

import html
import json
import os
import re
import stat
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

# Maximum characters kept in a tool call's expanded input or result text.
TOOL_INPUT_MAX = 8192
TOOL_RESULT_MAX = 16384
SUMMARY_MAX = 120

_SESSION_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_CAVEAT_RE = re.compile(r"<local-command-caveat(?:\s[^>]*)?>.*?</local-command-caveat>", re.IGNORECASE | re.DOTALL)
_SYSTEM_REMINDER_RE = re.compile(r"<system-reminder(?:\s[^>]*)?>(.*?)</system-reminder>", re.IGNORECASE | re.DOTALL)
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
        fields[tag.lower()] = html.unescape(inner).strip()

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
    """Parse a Claude Code `type=user` text string into user and/or notice events."""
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
        m = _XML_BLOCK_RE.match(text, pos)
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

    # Real user text: strip embedded <system-reminder> blocks (and caveats, already removed).
    cleaned = _SYSTEM_REMINDER_RE.sub("", text)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    if not cleaned:
        return []

    # Standalone raw dasteam mailbox header line -> compact team_mail notice.
    if len(cleaned.splitlines()) <= 3:
        m = _TEAM_MAIL_HEADER_RE.search(cleaned)
        if m and cleaned.lstrip().startswith("#"):
            sender, recipient, subject = m.group(1), m.group(2), m.group(3)
            return [_notice_event("team_mail", "Team mail", f"{sender} -> {recipient}: {subject}", cleaned, ts)]

    # The CLI's own marker of an interrupted turn, written as a user record.
    if _INTERRUPTED_RE.fullmatch(cleaned):
        return [_notice_event("interrupted", "Interrupted", "", "", ts)]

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
    """A message the CLI held in its queue and delivered within a turn (`queued_command`)."""
    att = rec.get("attachment")
    if not isinstance(att, dict) or att.get("type") != "queued_command" or att.get("isMeta"):
        return []
    prompt = _extract_text_content(att.get("prompt"))
    if not prompt.strip():
        return []
    return _parse_user_text(prompt, _iso_ts(att.get("timestamp")) or ts)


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
        if name == "AskUserQuestion":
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


@dataclass(frozen=True)
class ChatAdapter:
    """Adapter seam for reading a CLI session's transcript as common chat events."""

    cli: str
    transcript_root: Callable[[], Path]
    find_transcript: Callable[[str | None, str | None], Path | None]
    parse_record: Callable[[dict[str, Any]], list[dict[str, Any]]]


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
    if rec.get("isSidechain") or rec.get("isMeta"):
        return []
    kind = rec.get("type")
    ts = _iso_ts(rec.get("timestamp"))
    if kind == "queue-operation":
        return _parse_queue_operation(rec, ts)
    if kind == "attachment":
        return _parse_attachment(rec, ts)
    if kind == "system":
        if rec.get("subtype") == "turn_duration":
            return [{"kind": "turn", "state": "end", "ts": ts}]
        return []
    if kind not in ("user", "assistant"):
        return []
    msg = rec.get("message")
    if not isinstance(msg, dict):
        return []
    content = msg.get("content")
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
                    events.append({
                        "kind": "tool_result",
                        "tool_use_id": tuid,
                        "content": body,
                        "is_error": bool(block.get("is_error")),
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
                    events.append({
                        "kind": "tool_call",
                        "id": tid,
                        "name": name,
                        "summary": _tool_summary(name, inp),
                        "input": _format_tool_input(inp),
                        "ts": ts,
                        "waiting": name == "AskUserQuestion",
                    })
    return events


CLAUDE_CHAT_ADAPTER = ChatAdapter(
    cli="claude",
    transcript_root=claude_transcript_root,
    find_transcript=claude_find_transcript,
    parse_record=claude_parse_record,
)

CHAT_ADAPTERS: dict[str, ChatAdapter] = {
    "claude": CLAUDE_CHAT_ADAPTER,
}


def get_chat_adapter(cli: str | None) -> ChatAdapter | None:
    """Return the chat transcript adapter for `cli`, or None when unsupported."""
    if not cli:
        return None
    return CHAT_ADAPTERS.get(str(cli).strip().lower())


__all__ = [
    "CHAT_ADAPTERS",
    "CLAUDE_CHAT_ADAPTER",
    "ChatAdapter",
    "claude_find_transcript",
    "claude_parse_record",
    "claude_transcript_root",
    "get_chat_adapter",
]
