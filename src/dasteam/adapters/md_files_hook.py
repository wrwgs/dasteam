# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""PostToolUse hook for Claude Code and Codex: record `.md`/`.markdown` files written or read.

- **Zero overhead on non-`.md` or non-file tool calls:** its installed shell command
  (`md_files_command`) checks both for `.md`/`.markdown` and for a handled JSON `tool_name` with
  pure POSIX `sh` before ever starting Python.
- **Claude Code:** matches `Write|Edit|Read` (excluding `NotebookEdit`).
- **Codex:** matches patch/write and read tools (`apply_patch` Add/Update/Move lines, `read_file`, etc.).
- **Fail-open strictly:** always exits 0, prints nothing, never blocks a tool call, and waits at
  most `STORE_LIMIT_S` (2 s) for the store.
- **Kill switch:** `DASTEAM_MD_HOOK=off` (or `0`, `false`).
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..file_links import link_host
from ..store.client import open_store
from ..store.db import LocalStore

MD_HOOK_CLIS = ("claude", "codex")
MD_SUFFIXES = frozenset({".md", ".markdown"})

# How long a tool call waits for the store. The store's own limits are longer (a locked database 5 s, an
# HTTP store 30 s and more), and the CLI stops the hook only after 10 s.
STORE_LIMIT_S = 2.0

_CODEX_PATCH_LINE_RE = re.compile(r"^\*\*\*\s+(Add File|Update File|Move to):\s*(.+?)\s*$", re.M)
_CODEX_WRITE_TOOLS = frozenset({"write", "write_file", "create_file", "edit", "edit_file", "multiedit"})
_CODEX_READ_TOOLS = frozenset({"read", "read_file", "view_file", "open_file"})
_CODEX_TAIL_TOOLS = tuple(sorted({"patch", *_CODEX_WRITE_TOOLS, *_CODEX_READ_TOOLS}))


def _ci_glob(word: str) -> str:
    return "".join(f"[{c.lower()}{c.upper()}]" if c.isalpha() else c for c in word)


def _tool_case_pattern(cli: str) -> str:
    if cli == "claude":
        return "Read|Edit|Write"
    pats = [f"*{_ci_glob('apply_patch')}*"]
    pats.extend(f"*.{_ci_glob(name)}" for name in _CODEX_TAIL_TOOLS)
    return "|".join(pats)


def md_files_command(bin_cmd: str, cli: str) -> str:
    """Shell-filtered PostToolUse command: starts Python only for handled tools whose stdin names `.md`/`.markdown`."""
    match_target = '"$t"' if cli == "claude" else '".$t"'
    tool_pat = _tool_case_pattern(cli)
    # Keep '{' out of ${p#...}: zsh parses unquoted '{' inside a parameter expansion as nested braces.
    return (
        'p=$(cat); case "$p" in *.[mM][dD]*|*.[mM][aA][rR][kK][dD][oO][wW][nN]*) '
        "o='{'; "
        't=${p#*[$o, ]\'"tool_name"\'}; '
        'if [ "$t" != "$p" ]; then '
        't=${t#"${t%%[! ]*}"}; '
        'case "$t" in :*) '
        't=${t#:}; t=${t#"${t%%[! ]*}"}; '
        'case "$t" in \'"\'*) '
        't=${t#\'"\'}; t=${t%%\'"\'*}; '
        f'case {match_target} in {tool_pat}) '
        f"printf '%s' \"$p\" | {bin_cmd} hook md-files {cli};; esac;; "
        'esac;; esac; fi;; esac'
    )


def _enabled() -> bool:
    return os.environ.get("DASTEAM_MD_HOOK", "").lower() not in ("off", "0", "false")


def _is_md_path(raw: Any) -> bool:
    if not isinstance(raw, str):
        return False
    s = raw.strip()
    if not s or s.endswith("/") or "\0" in s or "\r" in s or "\n" in s:
        return False
    return Path(s).suffix.lower() in MD_SUFFIXES


def _canonical_path(raw: str, cwd: str | None) -> str | None:
    s = raw.strip()
    if not _is_md_path(s):
        return None
    p = Path(os.path.expanduser(s))
    if not p.is_absolute():
        base = Path(os.path.expanduser(cwd)) if isinstance(cwd, str) and cwd.strip() else Path.cwd()
        p = base / p
    try:
        resolved = str(p.resolve(strict=False))
    except OSError:
        resolved = os.path.normpath(os.path.abspath(str(p)))
    if not resolved.startswith("/") or resolved.startswith("//") or not _is_md_path(resolved):
        return None
    return resolved


def _claude_write_op(tool_response: Any) -> str:
    if isinstance(tool_response, dict):
        rtype = str(tool_response.get("type") or "").lower()
        if rtype == "create":
            return "create"
        if rtype in ("update", "overwrite", "edit"):
            return "write"
        if "originalFile" in tool_response:
            return "create" if tool_response["originalFile"] is None else "write"
    return "create"


def _extract_codex_patch_events(text: str, cwd: str | None) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for m in _CODEX_PATCH_LINE_RE.finditer(text):
        kind, raw_path = m.group(1), m.group(2)
        canon = _canonical_path(raw_path, cwd)
        if canon is None:
            continue
        out.append((canon, "create" if kind == "Add File" else "write"))
    return out


def extract_md_events(payload: dict[str, Any], cli: str) -> list[tuple[str, str]]:
    """Extract `(canonical_abs_path, op)` pairs for `.md`/`.markdown` files touched by this tool call."""
    tool = str(payload.get("tool_name") or "").strip()
    if not tool or tool == "NotebookEdit":
        return []
    raw_input = payload.get("tool_input")
    tool_input = raw_input if isinstance(raw_input, dict) else {}
    cwd = payload.get("cwd") if isinstance(payload.get("cwd"), str) else None

    if cli == "claude":
        if tool == "Read":
            op = "read"
        elif tool == "Edit":
            op = "write"
        elif tool == "Write":
            op = _claude_write_op(payload.get("tool_response"))
        else:
            return []
        raw_path = tool_input.get("file_path") or tool_input.get("path")
        if not isinstance(raw_path, str):
            return []
        canon = _canonical_path(raw_path, cwd)
        return [(canon, op)] if canon else []

    # Codex: patch tools, write/edit tools, and read tools.
    low = tool.lower()
    tail = low.rsplit(".", 1)[-1]
    if "apply_patch" in low or tail == "patch":
        events: list[tuple[str, str]] = []
        patch_text = (
            raw_input if isinstance(raw_input, str)
            else tool_input.get("patch") or tool_input.get("input") or tool_input.get("diff") or tool_input.get("command")
        )
        if isinstance(patch_text, str) and patch_text:
            events.extend(_extract_codex_patch_events(patch_text, cwd))
        if not events:
            raw_path = tool_input.get("file_path") or tool_input.get("path")
            if isinstance(raw_path, str):
                canon = _canonical_path(raw_path, cwd)
                if canon:
                    events.append((canon, "write"))
        return events

    if tail in _CODEX_WRITE_TOOLS:
        raw_path = tool_input.get("file_path") or tool_input.get("path")
        if not isinstance(raw_path, str):
            return []
        canon = _canonical_path(raw_path, cwd)
        if not canon:
            return []
        op = "create" if tail in ("create_file", "write", "write_file") else "write"
        return [(canon, op)]

    if tail in _CODEX_READ_TOOLS:
        raw_path = tool_input.get("file_path") or tool_input.get("path")
        if not isinstance(raw_path, str):
            return []
        canon = _canonical_path(raw_path, cwd)
        return [(canon, "read")] if canon else []

    return []


def evaluate_md_files(payload: dict[str, Any], config: DasteamConfig, cli: str) -> int:
    """Record any `.md`/`.markdown` files touched by an active member or sub-agent session.
    Returns the number of recorded events (0 when ignored)."""
    if not _enabled() or cli not in MD_HOOK_CLIS:
        return 0
    events = extract_md_events(payload, cli)
    if not events:
        return 0

    agent_id = str(payload.get("agent_id") or "").strip()
    sid = str(payload.get("session_id") or "").strip()
    if not agent_id and not sid:
        return 0

    store = open_store(config)
    try:
        sess = store.get_session(session_id=agent_id) if agent_id else store.get_session(session_id=sid)
        if not sess or sess.get("state") != "active":
            return 0

        agent_disp = str(sess["agent_disp"])
        parent = sess.get("parent_agent")
        machine = link_host()
        recorded = 0
        for path, op in events:
            store.record_member_md_file(
                agent=agent_disp,
                machine=machine,
                path=path,
                op=op,
                parent=str(parent) if parent else None,
            )
            recorded += 1
        return recorded
    finally:
        if isinstance(store, LocalStore):
            store.close()


def run_md_files_hook_cli(cli: str, config: DasteamConfig) -> int:
    """Read the PostToolUse hook's stdin JSON, record matching `.md` files, and always exit 0."""
    def evaluate() -> None:
        try:
            evaluate_md_files(payload, config, cli)
        except Exception:
            pass  # strictly fail open

    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if isinstance(payload, dict):
            # A daemon thread: one still waiting for the store does not keep the process.
            worker = threading.Thread(target=evaluate, daemon=True)
            worker.start()
            worker.join(STORE_LIMIT_S)
    except Exception:
        pass  # strictly fail open
    return 0
