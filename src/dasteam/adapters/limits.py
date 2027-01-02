# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""What the CLI adapters share to read their account's limits (`claude.limits`, `codex.limits`, `agy.limits`).

A limit is `{"window", "used_percent", "resets_at", "scope"}`: the window by its length (`5h`, `week`)
or the CLI's own kind, the reset as epoch seconds (None: not known), and the models it covers (None:
all). Nothing else of a CLI's answer is kept: it can name the account.
"""

from __future__ import annotations

import json
import math
import os
import signal
import subprocess
from collections.abc import Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from .base import without_agent_identity
from .screen import sanitize_line

# A CLI starts to answer: 13-26 s on a host with load 18-30, more when it is busier still.
LIMITS_TIMEOUT_S = 120.0
# What one CLI's answer may hold: windows kept, and the length of a window's or scope's name.
LIMITS_MAX = 20
NAME_MAX = 40
RESETS_MAX = 1e11  # epoch seconds, some 3000 years ahead


class SpentTokens(Exception):
    """A CLI took the usage request for a prompt and ran a model turn: it must not be asked again."""


def window_name(minutes: Any) -> str | None:
    """A window by its length in minutes: `5h`, `week`, else in days, hours or minutes."""
    if isinstance(minutes, bool) or not isinstance(minutes, (int, float)) or not math.isfinite(minutes) or minutes < 1:
        return None
    m = int(minutes)
    if m == 7 * 1440:
        return "week"
    return f"{m // 1440}d" if m % 1440 == 0 else f"{m // 60}h" if m % 60 == 0 else f"{m}m"


def iso_time(value: Any) -> float | None:
    """An ISO time as epoch seconds; None for none, and for the epoch itself (agy's "no reset")."""
    if not isinstance(value, str):
        return None
    try:
        at = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return at.timestamp() if at.tzinfo is not None and at.timestamp() > 0 else None


def limit(window: Any, used_percent: Any, resets_at: float | None, scope: Any = None) -> dict[str, Any] | None:
    """One limit, or None when its window or percentage is not one."""
    if not isinstance(window, str) or not (name := _name(window)):
        return None
    if (used := _number(used_percent)) is None:
        return None
    covers = _name(scope) if isinstance(scope, str) else ""
    return {"window": name, "used_percent": round(max(0.0, used), 1), "resets_at": resets_at,
            "scope": covers or None}


def _name(text: str) -> str:
    """A window's or scope's name as stored: one printable line, without what UTF-8 cannot hold."""
    return sanitize_line(text.encode("utf-8", "ignore").decode("utf-8"), max_len=NAME_MAX)


def _number(value: Any) -> float | None:
    """A finite JSON number as a float; None for anything else."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def reply_line(cli: str, cwd: Path, *, env: Mapping[str, str] | None = None) -> str:
    """What `dasteam managed limits` prints: this host's answer for `cli`, as one JSON line."""
    try:
        found, err = read_limits_detail(cli, cwd, env=env)
    except SpentTokens:
        return json.dumps({"spent": True})
    if found is None and err:
        return json.dumps({"limits": None, "error": _error_text(err)})
    return json.dumps({"limits": found})


def _error_text(text: str) -> str:
    """A failure reason as logged or sent: one printable line, capped, no raw stderr."""
    return sanitize_line(text.encode("utf-8", "ignore").decode("utf-8"), max_len=120)


def parse_reply_detail(data: bytes) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Like `parse_reply`, also returning a sanitized failure reason when no limits were found."""
    try:
        reply = json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError):
        return None, "parse error (invalid reply)"
    if not isinstance(reply, dict):
        return None, "parse error (unexpected reply)"
    if reply.get("spent") is True:
        raise SpentTokens
    found = []
    for w in dicts(reply.get("limits")):
        resets_at = _number(w.get("resets_at"))
        # A time no calendar holds would break whoever formats it.
        if resets_at is not None and not 0 < resets_at < RESETS_MAX:
            resets_at = None
        found.append(limit(w.get("window"), w.get("used_percent"), resets_at, w.get("scope")))
    if result := kept(found):
        return result, None
    if isinstance(reply.get("error"), str) and (err := _error_text(reply["error"])):
        return None, err
    return None, "no limits returned"


def parse_reply(data: bytes) -> list[dict[str, Any]] | None:
    """Another host's `reply_line`, checked like a CLI's own answer (it is another machine's output):
    the limits, or None when they are not known. Raises `SpentTokens` when that host says so."""
    return parse_reply_detail(data)[0]


def dicts(value: Any) -> Iterator[dict[str, Any]]:
    """The objects of a JSON list; nothing for any other value."""
    return (v for v in value if isinstance(v, dict)) if isinstance(value, list) else iter(())


def at(value: Any, *keys: str) -> Any:
    """The value under `keys` in nested JSON objects; None when one is missing or is no object."""
    for key in keys:
        value = value.get(key) if isinstance(value, dict) else None
    return value


def kept(found: list[dict[str, Any] | None]) -> list[dict[str, Any]] | None:
    """The limits found, at most `LIMITS_MAX`; None (unknown) when there are none."""
    return [f for f in found if f is not None][:LIMITS_MAX] or None


def check_free(record: Mapping[str, Any]) -> None:
    """Raise `SpentTokens` when a CLI's result record counts a model turn or tokens."""
    usage = record.get("usage")
    counts = [record.get("num_turns"), *((usage.get(k) for k in ("input_tokens", "output_tokens"))
                                         if isinstance(usage, dict) else ())]
    if any(isinstance(n, (int, float)) and n > 0 for n in counts):
        raise SpentTokens


def cli_env(more: Mapping[str, str] | None = None) -> dict[str, str]:
    """The environment of a usage request: no agent's identity, no Stop hook, and `more`, the variables
    of a provider account (docs/accounts.md)."""
    env = without_agent_identity(os.environ)
    env.pop("CLAUDECODE", None)
    return {**env, **(more or {}), "DASTEAM_STOP_HOOK": "off"}


def kill_group(proc: subprocess.Popen[Any]) -> None:
    """Kill the process group `proc` leads (it was started with `start_new_session`)."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def run_cli_detail(argv: list[str], cwd: Path, timeout_s: float, *,
                   env: Mapping[str, str] | None = None) -> tuple[list[dict[str, Any]], str | None]:
    """The JSON objects `argv` prints, one per line or one in all, and a sanitized reason when none
    could be read (cannot run, non-zero exit, timeout after `timeout_s`, or unparsable output)."""
    try:
        proc = subprocess.Popen(argv, cwd=cwd, env=cli_env(env), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, start_new_session=True)
    except OSError as e:
        return [], _error_text(f"cannot run {argv[0]}: {e.strerror or type(e).__name__}")
    with proc:
        try:
            out, _ = proc.communicate(timeout=timeout_s)
        except subprocess.TimeoutExpired:
            return [], f"timeout after {timeout_s:g} s"
        finally:
            if proc.returncode is None:
                kill_group(proc)
    if proc.returncode != 0:
        return [], f"exit {proc.returncode}"
    text = out.decode("utf-8", "replace")
    for chunks in ([text], text.splitlines()):
        found = []
        for chunk in chunks:
            try:
                found.append(json.loads(chunk))
            except ValueError:
                continue
        if records := list(dicts(found)):
            return records, None
    return [], "parse error (no JSON records)"


def run_cli(argv: list[str], cwd: Path, timeout_s: float) -> list[dict[str, Any]]:
    """The JSON objects `argv` prints, one per line or one in all; none when it cannot run, fails or
    takes longer than `timeout_s`, when its process group is killed."""
    return run_cli_detail(argv, cwd, timeout_s)[0]


def read_limits_detail(cli: str, cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S,
                       env: Mapping[str, str] | None = None) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Like `read_limits`, also returning a sanitized failure reason when limits are not known. `env`: the
    variables that point the CLI at a provider account, None for the login it finds."""
    from . import agy, claude, codex

    read = {"claude": claude.limits_detail, "codex": codex.limits_detail, "agy": agy.limits_detail}.get(cli)
    if read is None:
        return None, f"unsupported cli {cli}"
    return read(cwd, timeout_s=timeout_s, **({"env": env} if env else {}))  # agy has no accounts


def read_limits(cli: str, cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S) -> list[dict[str, Any]] | None:
    """The limits of the account `cli` is signed in to here; None when they are not known. No model
    turn; raises `SpentTokens` when the CLI ran one all the same."""
    return read_limits_detail(cli, cwd, timeout_s=timeout_s)[0]


LIMIT_CLIS = ("claude", "codex", "agy")
