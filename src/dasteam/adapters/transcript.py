# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Reading a CLI session's JSONL transcript from its end: the newest entry of a kind, and whether
the session stopped on a failure it cannot recover from by itself (`session_outage`).

Claude Code records a failed request as a reply flagged `isApiErrorMessage`, with a category
(`error`, sometimes a finer `apiError`) and a text that names the reset time of a usage limit.
Codex keeps no error entries, but each turn's `token_count` event carries its rate-limit state.
Only fixed labels and parsed times leave this module: transcript text never reaches mail.
"""

from __future__ import annotations

import json
import mmap
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .base import MODEL_NAME_RE
from ..levels import clean_effort

# The first window of a backwards search, doubling after each window without a hit.
WINDOW = 1 << 20


def search_back(path: str, pattern: re.Pattern[bytes], fn: Callable[[bytes], Any]) -> Any:
    """The first non-None `fn(line)` over the lines of the file at `path` that match `pattern`,
    newest first; None when there is none or the file cannot be read. The file is searched
    backwards, memory-mapped, in line-aligned windows that double in size: the cost follows how
    far back the hit is, not the file's size."""
    try:
        with open(path, "rb") as fh:
            if os.fstat(fh.fileno()).st_size == 0:
                return None
            with mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ) as mm:
                hi, size = len(mm), WINDOW
                while hi > 0:
                    lo = mm.rfind(b"\n", 0, max(0, hi - size)) + 1  # a line start, below hi
                    parsed = -1
                    for m in reversed(list(pattern.finditer(mm, lo, hi))):
                        nl = mm.rfind(b"\n", lo, m.start())
                        start = nl + 1 if nl >= 0 else lo
                        if start == parsed:
                            continue  # another match in a line already read
                        parsed = start
                        stop = mm.find(b"\n", m.end(), hi)
                        got = fn(mm[start:stop if stop >= 0 else hi])
                        if got is not None:
                            return got
                    hi, size = lo, size * 2
    except (OSError, ValueError):
        return None
    return None


def _json(line: bytes) -> dict[str, Any] | None:
    try:
        d = json.loads(line)
    except ValueError:
        return None
    return d if isinstance(d, dict) else None


def _iso_ts(value: Any) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


# "resets 5pm (UTC)", "resets Dec 3, 5:30pm (America/Los_Angeles)"
_RESETS_RE = re.compile(
    r"resets\s+(?:(?P<mon>[A-Z][a-z]{2})\s+(?P<day>\d{1,2}),?\s+)?(?P<h>\d{1,2})(?::(?P<m>\d{2}))?\s*(?P<ap>am|pm)"
    r"(?:\s*\((?P<tz>[A-Za-z0-9_+\-/]{1,40})\))?",
    re.I,
)
_MONTHS = {m: i for i, m in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"), 1)}


def reset_time(text: str, at: float) -> float | None:
    """When the limit named in `text` ("... resets Dec 3, 5pm (UTC)") resets, as the first such
    moment after `at` (the time the text was written); None when it names none."""
    m = _RESETS_RE.search(text)
    if not m:
        return None
    try:
        tz: Any = ZoneInfo(m["tz"]) if m["tz"] else timezone.utc
    except (ZoneInfoNotFoundError, ValueError):
        tz = timezone.utc
    hour = int(m["h"]) % 12 + (12 if m["ap"].lower() == "pm" else 0)
    minute = int(m["m"] or 0)
    if hour > 23 or minute > 59:
        return None
    base = datetime.fromtimestamp(at, tz)
    try:
        if m["mon"]:
            month = _MONTHS.get(m["mon"].lower())
            if not month:
                return None
            when = base.replace(month=month, day=int(m["day"]), hour=hour, minute=minute, second=0, microsecond=0)
            if when.timestamp() < at - 86400:  # a date early in the next year
                when = when.replace(year=when.year + 1)
        else:
            when = base.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if when.timestamp() <= at:
                when += timedelta(days=1)
    except ValueError:
        return None
    return when.timestamp()


_BUDGET_RE = re.compile(r"budget", re.I)
_CATEGORY_RE = re.compile(r"[a-z_]{1,40}")


def _claude_cause(d: dict[str, Any]) -> str:
    """A fixed label for a Claude Code API error entry."""
    error, api_error = d.get("error"), d.get("apiError")
    content = (d.get("message") or {}).get("content")
    text = content[0].get("text", "") if isinstance(content, list) and content and isinstance(content[0], dict) else ""
    if api_error == "usage_limit_reached":
        return "usage limit"
    if api_error == "model_requires_usage_credits":
        return "model limit (needs usage credits or another model)"
    if error == "authentication_failed":
        return "login expired (needs /login)"
    if error == "rate_limit":
        return "rate limited"
    if error == "server_error" or api_error == "connection_failed":
        return "API unavailable"
    if error == "model_not_found":
        return "model unavailable"
    if error == "max_output_tokens":
        return "output token limit"
    if isinstance(text, str) and "prompt is too long" in text.lower():
        return "context full"
    if isinstance(text, str) and _BUDGET_RE.search(text):
        return "budget exceeded"
    if isinstance(error, str) and _CATEGORY_RE.fullmatch(error):
        return f"API error ({error})"
    return "API error"


_CLAUDE_ENTRY_RE = re.compile(rb'"type"\s*:\s*"(?:assistant|user)"')


def _claude_outage(line: bytes) -> dict[str, Any] | bool | None:
    d = _json(line)
    if not d or d.get("type") not in ("assistant", "user") or d.get("isSidechain"):
        return None
    if d.get("type") == "assistant" and d.get("isApiErrorMessage"):
        at = _iso_ts(d.get("timestamp"))
        content = (d.get("message") or {}).get("content")
        text = content[0].get("text", "") if isinstance(content, list) and content and isinstance(content[0], dict) else ""
        until = reset_time(text, at) if (at and isinstance(text, str)) else None
        return {"cause": _claude_cause(d), "until": until, "at": at}
    return False  # the newest exchange is not a failure


_CODEX_ENTRY_RE = re.compile(rb'"type"\s*:\s*"token_count"')


def _codex_outage(line: bytes) -> dict[str, Any] | bool | None:
    d = _json(line)
    payload = d.get("payload") if d else None
    if not isinstance(payload, dict) or payload.get("type") != "token_count":
        return None
    limits = payload.get("rate_limits")
    if not isinstance(limits, dict):
        return False
    full = [w for w in (limits.get("primary"), limits.get("secondary"))
            if isinstance(w, dict) and float(w.get("used_percent") or 0) >= 100.0]
    credits = limits.get("credits") if isinstance(limits.get("credits"), dict) else {}
    out_of_credits = not (credits.get("has_credits") or credits.get("unlimited"))
    if not limits.get("rate_limit_reached_type") and not (full and out_of_credits):
        return False
    resets = [float(w["resets_at"]) for w in full if isinstance(w.get("resets_at"), (int, float))]
    return {"cause": "usage limit", "until": max(resets) if resets else None, "at": _iso_ts(d.get("timestamp"))}


def session_outage(cli: str, path: str) -> dict[str, Any] | None:
    """Whether the session whose transcript is at `path` stopped on a failure: `{"cause": label,
    "until": reset time or None, "at": when}`, else None. A Claude session failed when its newest
    exchange is an API error reply; a Codex session when its newest turn reports a reached usage
    limit (a full window without credits to continue). Other CLIs: None."""
    if cli == "claude":
        got = search_back(path, _CLAUDE_ENTRY_RE, _claude_outage)
    elif cli == "codex":
        got = search_back(path, _CODEX_ENTRY_RE, _codex_outage)
    else:
        return None
    return got if isinstance(got, dict) else None


# An entry that may record which model answered (see `_entry_model`).
_MODEL_ENTRY_RE = re.compile(
    rb'"type"\s*:\s*"(?:assistant|turn_context|thread_settings_applied|PLANNER_RESPONSE)"'
)
_THREAD_ID_RE = re.compile(r"[0-9a-fA-F-]{8,64}")
_CONV_ID_RE = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}")


def _entry_model(line: bytes) -> tuple[str, str | None] | None:
    """The model and reasoning effort of one transcript entry that records which model answered:
    a Claude reply (`type: assistant`, `message.model`, the entry's `effort`), a Codex turn
    (`type: turn_context`, `payload.model` and `payload.effort`), a Codex thread-settings event
    (`type: event_msg`, `payload.type: thread_settings_applied`, `payload.thread_settings.model`
    and `reasoning_effort`), or an agy planner response (`type: PLANNER_RESPONSE`, `model`).
    Other entries name models too (a request's `params.model` is the model asked for), so they do
    not count."""
    if (
        b'"assistant"' not in line
        and b'"turn_context"' not in line
        and b'"thread_settings_applied"' not in line
        and b'"PLANNER_RESPONSE"' not in line
    ):
        return None
    d = _json(line)
    if not d:
        return None
    kind = d.get("type")
    if kind == "assistant":
        holder = d.get("message")
        effort_src: Any = d
        effort_key = "effort"
    elif kind == "turn_context":
        holder = d.get("payload")
        effort_src = holder
        effort_key = "effort"
    elif kind == "event_msg":
        payload = d.get("payload")
        if not isinstance(payload, dict) or payload.get("type") != "thread_settings_applied":
            return None
        holder = payload.get("thread_settings")
        effort_src = holder
        effort_key = "reasoning_effort"
    elif kind == "PLANNER_RESPONSE":
        holder = d
        effort_src = d
        effort_key = "effort"
    else:
        return None
    model = holder.get("model") if isinstance(holder, dict) else None
    if not (isinstance(model, str) and MODEL_NAME_RE.fullmatch(model)):
        return None
    if kind == "PLANNER_RESPONSE" and model.lower() == "auto":
        return None
    effort = clean_effort(effort_src.get(effort_key)) if isinstance(effort_src, dict) else None
    return model, effort


def transcript_model_effort(path: str) -> tuple[str | None, str | None]:
    """The model and effort of the newest reply in a JSONL transcript (see `_entry_model`);
    (None, None) when there is none. Codex records its model only where a turn starts, which in
    a long turn can be far back: `search_back` costs what that distance costs, not the file's size."""
    return search_back(path, _MODEL_ENTRY_RE, _entry_model) or (None, None)


def codex_rollout_path(
    thread_id: str,
    *,
    parent_transcript: str | None = None,
    ref_ts: float | None = None,
) -> str | None:
    """A Codex thread's own rollout: `<sessions>/YYYY/MM/DD/rollout-<time>-<thread id>.jsonl`,
    in the directory of the UTC day `ref_ts` (default now) or the day before (midnight crossing).
    Searches `parent_transcript`'s sessions root first when given, then `$CODEX_HOME/sessions`
    (default `~/.codex/sessions`)."""
    tid = str(thread_id or "").strip()
    if not _THREAD_ID_RE.fullmatch(tid):
        return None
    roots: list[Path] = []
    if isinstance(parent_transcript, str) and parent_transcript:
        parents = Path(parent_transcript).parents
        if len(parents) >= 4:
            roots.append(parents[3])
    codex_home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex").expanduser()
    default_sessions = codex_home / "sessions"
    if default_sessions not in roots:
        roots.append(default_sessions)
    base_ts = time.time() if ref_ts is None else float(ref_ts)
    for sessions in roots:
        if not sessions.is_dir():
            continue
        for ts in (base_ts, base_ts - 86400):
            day = sessions / time.strftime("%Y/%m/%d", time.gmtime(ts))
            hits = sorted(day.glob(f"rollout-*-{tid}.jsonl")) if day.is_dir() else []
            if hits:
                return str(hits[-1])
    return None


def codex_session_model_effort(
    thread_id: str,
    *,
    parent_transcript: str | None = None,
    ref_ts: float | None = None,
) -> tuple[str | None, str | None]:
    """Read `(model, effort)` from a Codex thread's local rollout JSONL; `(None, None)` when absent."""
    path = codex_rollout_path(thread_id, parent_transcript=parent_transcript, ref_ts=ref_ts)
    return transcript_model_effort(path) if path else (None, None)


def agy_brain_dir(payload: dict[str, Any]) -> Path | None:
    """The `<app_data>/brain` directory derived from an agy hook payload's `artifactDirectoryPath`
    or `transcriptPath`, else None."""
    common = payload.get("common") if isinstance(payload.get("common"), dict) else {}
    for src in (payload, common):
        for k in ("artifactDirectoryPath", "artifact_directory_path"):
            v = src.get(k)
            if isinstance(v, str) and v.strip():
                return Path(v.strip()).expanduser().parent
        for k in ("transcriptPath", "transcript_path"):
            v = src.get(k)
            if isinstance(v, str) and v.strip():
                p = Path(v.strip()).expanduser()
                if len(p.parents) >= 4 and p.parent.name == "logs" and p.parents[1].name == ".system_generated":
                    return p.parents[3]
    return None


def agy_transcript_path(conversation_id: str, *, brain_dir: str | Path | None = None) -> str | None:
    """An agy conversation's local JSONL transcript:
    `<app_data>/brain/<conversation_id>/.system_generated/logs/transcript.jsonl`.
    Searches `brain_dir` first when given, then `$ANTIGRAVITY_APP_DATA_DIR/brain`, or the default
    `~/.gemini/{antigravity-cli,antigravity,antigravity-ide}/brain` roots when the env var is unset."""
    conv = str(conversation_id or "").strip()
    if not _CONV_ID_RE.fullmatch(conv) or conv in (".", ".."):
        return None
    roots: list[Path] = []
    if brain_dir:
        roots.append(Path(brain_dir).expanduser())
    env_dir = os.environ.get("ANTIGRAVITY_APP_DATA_DIR", "").strip()
    if env_dir:
        roots.append(Path(env_dir).expanduser() / "brain")
    else:
        gemini = Path.home() / ".gemini"
        for prod in ("antigravity-cli", "antigravity", "antigravity-ide"):
            roots.append(gemini / prod / "brain")
    seen: set[Path] = set()
    for root in roots:
        if root in seen:
            continue
        seen.add(root)
        cand = root / conv / ".system_generated" / "logs" / "transcript.jsonl"
        if cand.is_file():
            return str(cand)
    return None


def agy_session_model_effort(
    conversation_id: str,
    *,
    brain_dir: str | Path | None = None,
) -> tuple[str | None, str | None]:
    """Read `(model, effort)` from an agy conversation's local transcript JSONL; `(None, None)` when absent."""
    path = agy_transcript_path(conversation_id, brain_dir=brain_dir)
    return transcript_model_effort(path) if path else (None, None)
