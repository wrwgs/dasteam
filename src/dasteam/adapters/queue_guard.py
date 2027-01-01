# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""PreToolUse hook for Claude Code, Codex, and agy: refuse commands a project's `queue.toml`
declares queue-only when run outside a queue shard.

In a project's `queue.toml`:
    [hooks]
    queue_only = ["build-tool", "test-tool run", "scripts/run-tests.py ... --run"]

Pattern syntax:
- Each entry is split into shell tokens (`shlex.split`).
- The first token is the command: a bare name (no `/`) matches the invoked command's basename
  (e.g. `build-tool` matches `/opt/bin/build-tool`); a path containing `/` matches after normalizing
  leading `./` and redundant slashes, either exactly or as a trailing path suffix
  (e.g. `scripts/run-tests.py` matches `./scripts/run-tests.py` and `/repo/scripts/run-tests.py`,
  not `other_scripts/run-tests.py`).
- Literal tokens match in order as a prefix after the command.
- The wildcard token `...` matches zero or more intervening tokens, so later tokens can be
  required anywhere after the command (e.g. `scripts/run-tests.py ... --run` refuses
  `scripts/run-tests.py --suite unit --run` and allows `scripts/run-tests.py --suite unit`).
- Commands invoked through a `python`/`python3` interpreter prefix (including versioned names like
  `python3.12` and interpreter flags such as `-u`, `-B`, `-W <arg>`, `-X <arg>`) also match the
  script path and its arguments; `-c` and `-m` are not unwrapped.
- Leading `...` is rejected by `queue.toml` validation (`QueueGraph.load`).

- **Inside a queue shard (`QUEUE_SHARD` or `QUEUE_ID` set):** allowed immediately.
- **Outside a queue shard:** any simple command matching an entry in `[hooks] queue_only`
  (including after `cd`, env assignments, `env`/`nohup`/`exec`/etc., or inside
  `sh -c`/`bash -c`/`zsh -c`) is refused with the one-line reason
  `run it with queue run/submit`.
- **Covers sub-agents:** no store lookup is needed, so every session and sub-agent working under
  that `queue.toml` is covered with minimal latency.
- **Fail-open strictly:** always exits 0, prints nothing when allowing or on any error (malformed
  JSON, unreadable shell command, missing/invalid `queue.toml`).
- **Kill switch:** `DASTEAM_QUEUE_GUARD=off` (or `0`, `false`).
"""

from __future__ import annotations

import json
import os
import posixpath
import re
import shlex
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .rm_guard import _ASSIGNMENT, _BEFORE, _Lexer

QUEUE_GUARD_CLIS = ("claude", "codex", "agy")

_CODEX_SHELL_TOOLS = frozenset({"bash", "shell", "shell_command", "local_shell", "exec_command"})
_SHELL_WRAPPERS = frozenset({"sh", "bash", "zsh"})
_MAX_SHELL_DEPTH = 3
_WILDCARD = "..."
_PYTHON_RE = re.compile(r"^python(?:\d+(?:\.\d+)*)?$")
_PYTHON_BOOL_FLAGS = re.compile(r"^-[bBdEiIOOPqsSuvx]+$")
_PYTHON_VALUE_FLAGS = frozenset({"-W", "-X", "--check-hash-based-pycs"})
_PYTHON_STOP_FLAGS = frozenset({"-c", "-m", "-h", "--help", "-V", "--version", "-"})


def queue_guard_command(bin_cmd: str, cli: str) -> str:
    """The hook's shell command. Inside a queue shard it exits before starting Python."""
    if cli == "codex":
        return (
            '[ -n "$QUEUE_SHARD$QUEUE_ID" ] || { p=$(cat); case "$p" in '
            '*\"command\"*|*\"cmd\"*) '
            f"printf '%s' \"$p\" | {bin_cmd} hook queue-guard {cli};; esac; }}"
        )
    return f'[ -n "$QUEUE_SHARD$QUEUE_ID" ] || {bin_cmd} hook queue-guard {cli}'


def in_queue_shard(env: Mapping[str, str] | None = None) -> bool:
    """Whether this process runs inside a queue shard (`QUEUE_SHARD` or `QUEUE_ID` set)."""
    e = os.environ if env is None else env
    return bool(e.get("QUEUE_SHARD") or e.get("QUEUE_ID"))


def _enabled(env: Mapping[str, str] | None = None) -> bool:
    e = os.environ if env is None else env
    return e.get("DASTEAM_QUEUE_GUARD", "").lower() not in ("off", "0", "false")


def _discover_queue_file(start: Path, env: Mapping[str, str]) -> Path | None:
    env_g = env.get("QUEUE_FILE")
    if env_g:
        try:
            p = Path(env_g).expanduser().resolve()
            return p if p.is_file() else None
        except OSError:
            return None
    try:
        cur = start.resolve()
    except OSError:
        return None
    for d in (cur, *cur.parents):
        cand = d / "queue.toml"
        if cand.is_file():
            return cand
        if (d / ".git").exists():
            break
    return None


def _load_queue_only(path: Path) -> list[tuple[str, list[str]]]:
    """Read `[hooks].queue_only` from `path`, failing open to [] on any error."""
    try:
        with path.open("rb") as f:
            raw = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return []
    hooks = raw.get("hooks") if isinstance(raw, dict) else None
    items = hooks.get("queue_only") if isinstance(hooks, dict) else None
    if not isinstance(items, list):
        return []
    out: list[tuple[str, list[str]]] = []
    for entry in items:
        if not isinstance(entry, str):
            continue
        text = entry.strip()
        if not text:
            continue
        try:
            tokens = shlex.split(text)
        except ValueError:
            continue
        if tokens and tokens[0] != _WILDCARD:
            out.append((text, tokens))
    return out


def _norm_cmd(token: str) -> str:
    return posixpath.normpath(token)


def _match_command(cmd_tok: str, pat_tok: str) -> bool:
    pat_norm = _norm_cmd(pat_tok)
    cmd_norm = _norm_cmd(cmd_tok)
    if "/" in pat_norm:
        return cmd_norm == pat_norm or cmd_norm.endswith("/" + pat_norm)
    return cmd_norm.rsplit("/", 1)[-1] == pat_norm


def _match_pattern(cmd_tokens: list[str], pat_tokens: list[str]) -> bool:
    if not cmd_tokens or not pat_tokens or pat_tokens[0] == _WILDCARD:
        return False
    segments: list[list[str]] = [[]]
    for tok in pat_tokens:
        if tok == _WILDCARD:
            if segments[-1]:
                segments.append([])
        else:
            segments[-1].append(tok)
    if not segments[-1]:
        segments.pop()
    first = segments[0]
    if len(cmd_tokens) < len(first):
        return False
    if not _match_command(cmd_tokens[0], first[0]):
        return False
    if cmd_tokens[1 : len(first)] != first[1:]:
        return False
    pos = len(first)
    for seg in segments[1:]:
        n = len(seg)
        found = -1
        for i in range(pos, len(cmd_tokens) - n + 1):
            if cmd_tokens[i : i + n] == seg:
                found = i + n
                break
        if found < 0:
            return False
        pos = found
    return True


def _strip_python_prefix(words: list[str]) -> list[str] | None:
    """If `words` invokes a script through a `python`/`python3` interpreter, return the script
    and its arguments; otherwise return None."""
    if not words:
        return None
    interp = words[0].rsplit("/", 1)[-1]
    if not _PYTHON_RE.match(interp):
        return None
    i = 1
    n = len(words)
    while i < n:
        tok = words[i]
        if tok == "--":
            i += 1
            break
        if tok in _PYTHON_STOP_FLAGS:
            return None
        if tok in _PYTHON_VALUE_FLAGS:
            i += 2
            continue
        if tok.startswith(("-W", "-X", "--check-hash-based-pycs=")):
            i += 1
            continue
        if _PYTHON_BOOL_FLAGS.match(tok):
            i += 1
            continue
        if tok.startswith("-"):
            return None
        break
    if i >= n:
        return None
    return words[i:]


def _cd_target(words: list[str], cur_dir: Path) -> Path | None:
    """Resolve a literal `cd <dir>` target relative to `cur_dir`, or None."""
    target: str | None = None
    for w in words[1:]:
        if w == "--":
            continue
        if w.startswith("-"):
            continue
        target = w
        break
    if not target or "$" in target:
        return None
    try:
        p = Path(target).expanduser()
        return p if p.is_absolute() else (cur_dir / p)
    except OSError:
        return None


def _find_match(
    command: str,
    base_cwd: Path,
    env: Mapping[str, str],
    file_cache: dict[Path, Path | None],
    rules_cache: dict[Path, list[tuple[str, list[str]]]],
    *,
    depth: int = 0,
) -> tuple[str, Path] | None:
    """Return `(matched_pattern, queue_toml_path)` for the first queue-only command, or None."""
    if depth > _MAX_SHELL_DEPTH or not command.strip():
        return None
    lexer = _Lexer(command)
    lexer.commands()
    cur_dir = base_cwd
    for _, words in sorted(lexer.found, key=lambda f: f[0]):
        while words and (words[0] in _BEFORE or _ASSIGNMENT.match(words[0])):
            words = words[1:]
        if not words:
            continue
        name = words[0].rsplit("/", 1)[-1]
        if name == "cd":
            nxt = _cd_target(words, cur_dir)
            if nxt is not None:
                cur_dir = nxt
            continue
        if name in _SHELL_WRAPPERS and len(words) >= 3 and words[1] in ("-c", "-lc"):
            hit = _find_match(words[2], cur_dir, env, file_cache, rules_cache, depth=depth + 1)
            if hit is not None:
                return hit
            continue
        if cur_dir not in file_cache:
            file_cache[cur_dir] = _discover_queue_file(cur_dir, env)
        qpath = file_cache[cur_dir]
        if qpath is None:
            continue
        if qpath not in rules_cache:
            rules_cache[qpath] = _load_queue_only(qpath)
        patterns = rules_cache[qpath]
        if not patterns:
            continue
        candidates = [words]
        script_words = _strip_python_prefix(words)
        if script_words is not None:
            candidates.append(script_words)
        for cand in candidates:
            for pat_text, pat_tokens in patterns:
                if _match_pattern(cand, pat_tokens):
                    return pat_text, qpath
    return None


def _is_codex_shell_tool(tool_name: str) -> bool:
    low = tool_name.strip().lower()
    if low in _CODEX_SHELL_TOOLS:
        return True
    tail = low.rsplit(".", 1)[-1]
    return tail in _CODEX_SHELL_TOOLS


def _extract_command_and_cwd(payload: dict[str, Any], cli: str) -> tuple[str | None, Path | None]:
    """Extract `(shell_command, base_cwd)` from a CLI's PreToolUse payload, or `(None, None)`."""
    if cli == "agy":
        tc = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else {}
        if str(tc.get("name") or "") != "run_command":
            return None, None
        args = tc.get("args") if isinstance(tc.get("args"), dict) else {}
        cmd = args.get("CommandLine")
        if not isinstance(cmd, str):
            return None, None
        raw_cwd = args.get("Cwd") or args.get("cwd") or payload.get("cwd")
        if not raw_cwd:
            ws = payload.get("workspacePaths")
            if isinstance(ws, list) and ws and isinstance(ws[0], str):
                raw_cwd = ws[0]
        return cmd, (Path(raw_cwd) if isinstance(raw_cwd, str) and raw_cwd.strip() else Path.cwd())

    tool_name = str(payload.get("tool_name") or "")
    if cli == "claude":
        if tool_name != "Bash":
            return None, None
    elif cli == "codex":
        if not _is_codex_shell_tool(tool_name):
            return None, None
    else:
        return None, None

    tool_input = payload.get("tool_input")
    if not isinstance(tool_input, dict):
        return None, None
    raw_cmd = tool_input.get("command")
    if raw_cmd is None:
        raw_cmd = tool_input.get("cmd")
    if isinstance(raw_cmd, list) and all(isinstance(x, str) for x in raw_cmd):
        cmd = shlex.join(raw_cmd)
    elif isinstance(raw_cmd, str):
        cmd = raw_cmd
    else:
        return None, None
    raw_cwd = payload.get("cwd") or tool_input.get("workdir") or tool_input.get("cwd")
    return cmd, (Path(raw_cwd) if isinstance(raw_cwd, str) and raw_cwd.strip() else Path.cwd())


def evaluate_queue_guard(
    payload: dict[str, Any],
    cli: str,
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any] | None:
    """The hook output that refuses the command, or None to say nothing about it."""
    e = os.environ if env is None else env
    if not _enabled(e) or in_queue_shard(e):
        return None
    command, base_cwd = _extract_command_and_cwd(payload, cli)
    if not command or base_cwd is None:
        return None
    hit = _find_match(command, base_cwd, e, {}, {})
    if hit is None:
        return None
    matched, _qpath = hit
    reason = f"Not run (`{matched}` is queue-only): run it with queue run/submit."
    if cli == "agy":
        return {"decision": "deny", "reason": reason}
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": reason,
        }
    }


def run_queue_guard_cli(cli: str) -> int:
    """Read the hook's stdin JSON; print the refusal, if any; always exit 0."""
    try:
        payload = json.loads(sys.stdin.read())
        out = evaluate_queue_guard(payload, cli) if isinstance(payload, dict) else None
        if out is not None:
            print(json.dumps(out))
    except Exception:
        pass  # fail open strictly
    return 0
