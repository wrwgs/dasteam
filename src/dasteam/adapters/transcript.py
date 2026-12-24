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
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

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
