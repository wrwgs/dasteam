# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""agy adapter: the account's limits, from its `/usage` command."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .limits import LIMITS_TIMEOUT_S, at, check_free, dicts, iso_time, kept, limit, run_cli_detail

USAGE_ARGV = ["agy", "-p", "/usage", "--output-format", "json"]  # no model turn, no conversation


def parse_limits(record: dict[str, Any]) -> list[dict[str, Any]] | None:
    """The limits of the command's answer, a bucket per window and group of models; None when it has none."""
    found = []
    for group in dicts(at(record, "command", "data", "groups")):
        for bucket in dicts(group.get("buckets")):
            left, window = bucket.get("remaining_fraction"), bucket.get("window")
            if isinstance(left, bool) or not isinstance(left, (int, float)):
                continue
            found.append(limit("week" if window == "weekly" else window, 100.0 * (1.0 - left),
                               iso_time(bucket.get("reset_time")), group.get("name")))
    return kept(found)


def limits_detail(cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S) -> tuple[list[dict[str, Any]] | None, str | None]:
    records, err = run_cli_detail(USAGE_ARGV, cwd, timeout_s)
    if err is not None:
        return None, err
    found = None
    for record in records:
        check_free(record)
        found = found or parse_limits(record)
    return (found, None) if found is not None else (None, "parse error (no usage limits)")


def limits(cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S) -> list[dict[str, Any]] | None:
    return limits_detail(cwd, timeout_s=timeout_s)[0]
