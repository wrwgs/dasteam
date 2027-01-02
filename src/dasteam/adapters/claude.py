# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Claude Code adapter: the account's limits, from its `/usage` report."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .limits import LIMITS_TIMEOUT_S, at, check_free, dicts, iso_time, kept, limit, run_cli_detail

# A local command, no model turn: its result has `num_turns` 0 and no tokens. No settings, so no hooks
# or plugins; no MCP servers; no session file.
USAGE_ARGV = ["claude", "-p", "/usage", "--output-format", "stream-json", "--verbose", "--setting-sources", "",
              "--no-session-persistence", "--strict-mcp-config"]
WINDOWS = {"session": "5h", "five_hour": "5h", "weekly": "week", "seven_day": "week"}


def parse_limits(record: dict[str, Any]) -> list[dict[str, Any]] | None:
    """The limits of a stream-json record's `usage_report`; None when it has none."""
    found = []
    for row in dicts(at(record, "usage_report", "rate_limits", "limits")):
        kind, group = row.get("kind"), row.get("group")
        window = next((WINDOWS[k] for k in (group, kind) if isinstance(k, str) and k in WINDOWS), kind)
        found.append(limit(window, row.get("percent"), iso_time(row.get("resets_at")),
                           at(row, "scope", "model", "display_name")))
    return kept(found)


def limits_detail(cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S,
                  env: Mapping[str, str] | None = None) -> tuple[list[dict[str, Any]] | None, str | None]:
    records, err = run_cli_detail(USAGE_ARGV, cwd, timeout_s, env=env)
    if err is not None:
        return None, err
    found = None
    for record in records:
        if record.get("type") == "result":
            check_free(record)
        found = found or parse_limits(record)
    return (found, None) if found is not None else (None, "parse error (no usage_report limits)")


def limits(cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S) -> list[dict[str, Any]] | None:
    return limits_detail(cwd, timeout_s=timeout_s)[0]
