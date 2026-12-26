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

Only Claude Code is registered in this prototype; other CLIs return None from `get_chat_adapter`.
"""

from __future__ import annotations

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
    if kind not in ("user", "assistant"):
        return []
    msg = rec.get("message")
    if not isinstance(msg, dict):
        return []
    content = msg.get("content")
    ts = _iso_ts(rec.get("timestamp"))
    events: list[dict[str, Any]] = []

    if kind == "user":
        if isinstance(content, str):
            text = content.strip()
            if text:
                events.append({"kind": "user", "text": text, "ts": ts})
        elif isinstance(content, list):
            for block in content:
                if not isinstance(block, dict):
                    continue
                btype = block.get("type")
                if btype == "text":
                    text = str(block.get("text") or "").strip()
                    if text:
                        events.append({"kind": "user", "text": text, "ts": ts})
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
