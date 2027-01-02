# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`dasteam managed serve`: the terminal bridge of a host with managed teams.

One process on one port serves every managed team of the host (`HostBridge`), each through a `Bridge`
of its own; a request is for the team whose bridge token it carries, and names it (`?team=T`). It attaches WebSocket connections to member sessions (`/attach/<NAME>`: a tmux client in a new
pseudo-terminal, bytes relayed both ways, resize messages applied), runs the lifecycle controls
and `add` with the code of the `dasteam managed` commands (`/control/<NAME>`, `/add`), serves
the files a member's terminal names (`/file/<NAME>`: read text or save an eligible edit; `/raw/<NAME>`: the
images a Markdown file shows; `/list/<NAME>`: a directory, for the file explorer), a member's prompt
draft (`/prompt/<NAME>`: read or save the one file the bridge names for that member), and those a
cross-machine link names (`/host/file`: read or save; `/host/raw`; `/host/list`: a directory), lists host
subdirectory names for the add-member picker (`/dirs`) and the models its form suggests (`/models`), opens, attaches and closes plain shells,
which are no members (`/shells`, `/shells/<N>`, `/shells/<N>/close`), and publishes the host's state every
STATE_INTERVAL_S, with whether the code it runs is still its checkout's (`Bridge.code_state`), and
the limits of the CLI accounts its members use (`limits.LimitPoller`). It
never starts a tmux server: it holds only tmux clients, so restarting it detaches viewers and
nothing else. Every request carries the team's bridge token (`Authorization: Bearer ...`).
"""

from __future__ import annotations

import base64
import errno
import fcntl
import hashlib
import json
import os
import re
import secrets
import signal
import stat
import struct
import subprocess
import sys
import termios
import threading
import time
import pty
import queue
import select
import urllib.parse
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, NamedTuple

from ..adapters.author_paths import AS_OF_RE, author_path, is_plain_relative
from ..adapters.chat import (
    COMPACTION_DETAIL_MAX,
    ChatAdapter,
    ChatParser,
    ContextMeter,
    SessionReader,
    agy_read_full_checkpoint,
    get_chat_adapter,
)
from ..adapters.limits import kill_group
from ..adapters.screen import RESET_MAX, ScreenState, classify_screen, sanitize_line
from ..config import DasteamConfig, load_config
from ..file_links import machine_name
from ..offers import normalize_offers
from ..platform.metrics import boot_id
from ..util import Conflict, NotFound, StoreBusy, UsageError, host_name, now_ts, owner_name, serve_until_signalled
from . import sessions, websocket
from .limits import LimitPoller
from .tokens import TokenCollector
from .models import AmbiguousModel, ModelSuggestions
from .team import CONTROLS, DIR_LIST_MAX, MOVE_WAIT_S, STATE_INTERVAL_S, Managed, managed_host, shell_number, shell_session
from .tmux import FIELD_SEP, TmuxControlWatcher, TmuxError

DEFAULT_LISTEN = "127.0.0.1:8767"
BRIDGE_SERVICE_FRESH_S = 300.0
BRIDGE_CONFLICT_RETRY_S = 30.0
# Confirmation / fallback look interval for live managed member panes (read-only `capture-pane -p`),
# debounce settle delay after a tmux control-mode change event, per-member minimum interval between
# event-driven looks, and how many consecutive unchanged unrecognised looks without a live listener
# count as unresponsive.
SCREEN_INTERVAL_S = 120.0
SCREEN_SETTLE_S = 1.0
SCREEN_MIN_INTERVAL_S = 10.0
UNRESPONSIVE_LOOKS = 3
# Chat transcript tailing over an attached terminal's WebSocket.
CHAT_POLL_S = 0.25
CHAT_TAIL_BYTES = 256 * 1024
CHAT_LINE_MAX_BYTES = 16 * 1024 * 1024
CHAT_HISTORY_MAX = 80
# How far back the first read of a transcript may go to find that many events.
CHAT_HISTORY_BYTES_MAX = 8 * 1024 * 1024
# How far back it may go for the last typed prompt when that history holds none.
CHAT_PROMPT_BYTES_MAX = 32 * 1024 * 1024
# Team mail in the chat view: the attached member's own mail, read while its chat view is open.
CHAT_MAIL_POLL_S = 2.0
# Pause after each Enter that advances a multi-question dialog so the CLI can redraw.
CHAT_ANSWER_REDRAW_DELAY_S = 0.3
# The chat relay of a member with an execution host (`RemoteChatTail`): the largest frame it takes (a
# record of CHAT_LINE_MAX_BYTES with its bytes escaped), the frames it holds for a slow card, and the
# wait before a lost connection is tried again, doubled up to the maximum.
CHAT_RELAY_LINE_MAX_BYTES = 2 * CHAT_LINE_MAX_BYTES
CHAT_RELAY_FRAMES = 64
CHAT_RELAY_RETRY_S = 2.0
CHAT_RELAY_RETRY_MAX_S = 30.0
CHAT_MAIL_LIMIT = 40
CHAT_MAIL_BODY_MAX = 4000
_CHAT_SKIPPED_RECORD_EVENT: dict[str, Any] = {
    "kind": "notice",
    "text": "record too large, skipped",
    "ts": None,
}
BODY_MAX = 65536
# The bytes of a file the board shows; the rest is cut off.
FILE_MAX = 1 << 20
# The wire format can use six JSON bytes per UTF-8 byte in the text, plus path and metadata.
FILE_BODY_MAX = 6 * FILE_MAX + BODY_MAX
# Optional TextMate grammar (`*.tmLanguage.json`) overlay discovered walking up from an opened file.
TMLANG_SUFFIX = ".tmlanguage.json"
TMLANG_MAX_BYTES = 256 * 1024
TMLANG_MAX_PARENTS = 16
TMLANG_MAX_FILES = 32
TMLANG_MAX_PATTERNS = 500
TMLANG_MAX_MATCH_LEN = 4096
_TMLANG_SCOPE_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
# A member's prompt draft (`/prompt/<NAME>`): the one file `<home>/prompts/<topic>/<member>/prompt.md`
# on the bridge's host, which the chat view's composer opens, and its largest size.
PROMPT_DIR = "prompts"
PROMPT_NAME = "prompt.md"
PROMPT_MAX = 256 * 1024
PROMPT_BODY_MAX = 6 * PROMPT_MAX + BODY_MAX
# The images a file card or a Markdown file shows (`/raw/<NAME>`), by extension, and their largest size.
RAW_TYPES = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
             ".webp": "image/webp", ".svg": "image/svg+xml"}
RAW_MAX = 10 << 20
# The entries of a directory the explorer shows; the rest are cut off.
LIST_MAX = 5000
# Bounded writes-only `.md`/`.markdown` fallback scan (`GET /md-files/<NAME>`).
MD_SCAN_SKIP_DIRS = frozenset({
    ".git", "node_modules", "target", ".lake", ".venv", "__pycache__",
    ".mypy_cache", ".pytest_cache", ".ruff_cache", ".tox", "dist", "build",
})
MD_SCAN_MAX_DEPTH = 6
MD_SCAN_MAX_ENTRIES = 5000
MD_SCAN_LIMIT = 50
# The subdirectory names one add-member picker listing shows.
# What an image may do when opened by itself: nothing (an SVG runs no script, loads nothing).
RAW_CSP = "default-src 'none'; style-src 'unsafe-inline'; sandbox"
# Make the pseudo-terminal the controlling terminal of the tmux client (so it gets SIGWINCH on a
# resize), then become the client.
_CTTY = "import fcntl, os, sys, termios; fcntl.ioctl(0, termios.TIOCSCTTY, 0); os.execvp(sys.argv[1], sys.argv[1:])"
WILDCARD_HOSTS = ("", "0.0.0.0", "::")
# A plain shell's routes, by its number: `/shells/<N>` (its terminal), `/shells/<N>/close`.
SHELL_PATH = r"/shells/([1-9][0-9]{0,5})"
FILE_PATH = r"/file/([A-Za-z0-9][A-Za-z0-9_-]*)"
PROMPT_PATH = r"/prompt/([A-Za-z0-9][A-Za-z0-9_-]*)"
MD_FILES_PATH = re.compile(
    r"/md-files/(?:([A-Za-z0-9][A-Za-z0-9._-]{0,119})/)?([A-Za-z0-9][A-Za-z0-9_-]*)"
)


def lock_name(host: str) -> str:
    """One bridge per host: it serves the tmux servers of all its managed teams."""
    return f"managed-{host}.lock"


def files_lock_name(host: str) -> str:
    """One file-only bridge per host when no managed team runs there."""
    return f"files-{host}.lock"


def parse_listen(spec: str, source: str = "[managed] listen") -> tuple[str, int]:
    """The address and port `spec` names; `source` is where it was given, for the error."""
    m = re.fullmatch(r"(?:\[([^\]]+)\]|([^:]*)):(\d+)|(\d+)", spec.strip())
    if not m:
        raise UsageError(f"{source} takes PORT or HOST:PORT, not {spec!r}")
    host = m.group(1) if m.group(1) is not None else (m.group(2) if m.group(2) is not None else "127.0.0.1")
    if host in WILDCARD_HOSTS:
        raise UsageError(f"{source}: the bridge listens on localhost or one address (the host's tailnet "
                         "address), never on all interfaces")
    return host, int(m.group(3) or m.group(4))


def configured_listen(managed: Mapping[str, Any], host: str) -> str:
    """Where the bridge of `host` (its managed host key) listens: `[managed.hosts.<host>] listen`,
    else `[managed] listen`, else DEFAULT_LISTEN. The address taken is checked here, so a bad one
    is a config error naming its table; entries of other hosts are not read."""
    hosts = managed.get("hosts", {})
    if not isinstance(hosts, Mapping):
        raise UsageError("[managed.hosts] must be a table of host tables")
    entry = hosts.get(host, {})
    if not isinstance(entry, Mapping):
        raise UsageError(f"[managed.hosts.{host}] must be a table")
    for source, value in ((f"[managed.hosts.{host}] listen", entry.get("listen")),
                          ("[managed] listen", managed.get("listen"))):
        if value is not None and str(value) != "":
            parse_listen(str(value), source)
            return str(value)
    return DEFAULT_LISTEN


def configured_files_listen(files: Mapping[str, Any], managed: Mapping[str, Any], host: str) -> str:
    """Where a file-only bridge listens: `[files] listen`, else `configured_listen(managed, host)`."""
    value = files.get("listen")
    if value is not None and str(value) != "":
        parse_listen(str(value), "[files] listen")
        return str(value)
    return configured_listen(managed, host)


def code_files() -> dict[str, tuple[int, int]]:
    """The source files of the dasteam modules this process has loaded, each with its
    modification time and size: what the process runs, as long as the files keep them."""
    files = {}
    for name, module in list(sys.modules.items()):
        path = getattr(module, "__file__", None)
        if (name == "dasteam" or name.startswith("dasteam.")) and path:
            try:
                st = os.stat(path)
            except OSError:
                continue
            files[path] = (st.st_mtime_ns, st.st_size)
    return files


def set_size(fd: int, cols: int, rows: int) -> None:
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", max(1, rows), max(1, cols), 0, 0))


def open_directory(path: Path) -> int:
    """Open an absolute, resolved path one component at a time without following new links."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:]:
            next_fd = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def list_directories(path: str, host: str) -> dict[str, Any]:
    """Subdirectory names for the add-member picker, without following symbolic links (`dasteam
    managed dirs` prints this; the bridge answers with it for its own host).

    Opening each component relative to its parent keeps the whole walk inside real directories
    the user can read. The entry scan never stats a symlink target or reads a file.
    """
    if "\0" in path:
        raise UsageError("invalid path")
    p = Path(path) if path else Path.home()
    if not p.is_absolute():
        raise UsageError("an absolute directory path is required")
    p = Path(os.path.normpath(p))
    fd: int | None = None
    try:
        fd = open_directory(p)
        entries: list[str] = []
        with os.scandir(fd) as found:
            for entry in found:
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                except OSError:  # one removed meanwhile does not end the listing
                    continue
                entries.append(entry.name)
        entries.sort(key=str.casefold)
        return {"host": host, "path": str(p), "parent": None if p.parent == p else str(p.parent),
                "entries": entries[:DIR_LIST_MAX], "truncated": len(entries) > DIR_LIST_MAX}
    except OSError as e:
        if e.errno in (errno.ENOTDIR, errno.ELOOP):
            raise UsageError(f"{p} is not a directory without symbolic links") from e
        raise NotFound(f"{p}: {e.strerror}") from e
    finally:
        if fd is not None:
            os.close(fd)


def _scan_md_files(
    roots: list[Path],
    *,
    since: float,
    max_depth: int = MD_SCAN_MAX_DEPTH,
    max_entries: int = MD_SCAN_MAX_ENTRIES,
) -> tuple[list[tuple[str, float]], bool]:
    """Bounded read-only scan of `roots` for `.md`/`.markdown` files modified at or after `since`.
    Skips large VCS/build dirs and any symlink resolving outside its root."""
    queue: list[tuple[Path, int, Path]] = []
    seen_roots: set[Path] = set()
    for r in roots:
        try:
            real = r.resolve(strict=True)
        except (OSError, RuntimeError):
            continue
        if real.is_dir() and real not in seen_roots:
            seen_roots.add(real)
            queue.append((real, 0, real))

    found: dict[str, float] = {}
    entries_seen = 0
    truncated = False
    visited_dirs: set[tuple[int, int]] = set()
    idx = 0
    while idx < len(queue):
        cur, depth, root_real = queue[idx]
        idx += 1
        try:
            dir_st = os.stat(cur)
        except OSError:
            continue
        dir_key = (dir_st.st_dev, dir_st.st_ino)
        if dir_key in visited_dirs:
            continue
        visited_dirs.add(dir_key)
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    entries_seen += 1
                    if entries_seen > max_entries:
                        truncated = True
                        break
                    name = entry.name
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            if name in MD_SCAN_SKIP_DIRS or depth >= max_depth:
                                continue
                            queue.append((Path(entry.path), depth + 1, root_real))
                            continue
                    except OSError:
                        continue
                    low = name.lower()
                    if not (low.endswith(".md") or low.endswith(".markdown")):
                        continue
                    try:
                        if entry.is_symlink():
                            target = Path(entry.path).resolve(strict=True)
                            if not target.is_relative_to(root_real):
                                continue
                            st = os.stat(target)
                            canon = str(target)
                        else:
                            st = entry.stat(follow_symlinks=False)
                            canon = str(Path(entry.path).resolve(strict=False))
                    except (OSError, RuntimeError):
                        continue
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    mtime = float(st.st_mtime)
                    if mtime >= since:
                        prev = found.get(canon)
                        if prev is None or mtime > prev:
                            found[canon] = mtime
        except OSError:
            continue
        if truncated:
            break
    ordered = sorted(found.items(), key=lambda kv: kv[1], reverse=True)
    return ordered[:MD_SCAN_LIMIT], truncated


def file_signature(st: os.stat_result) -> tuple[int, int, int, int, int]:
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _file_etag(
    path: Path, size: int, truncated: bool, digest: str, edit_error: str | None, *, grammar_digest: str = "",
) -> str:
    """Strong ETag covering path, total size, truncation, preview digest, editability, and grammar."""
    raw = f"{path}\0{size}\0{int(truncated)}\0{digest}\0{edit_error or ''}\0{grammar_digest}".encode()
    return f'"{hashlib.sha256(raw).hexdigest()}"'


def _image_etag(path: str, data: bytes) -> str:
    """Strong ETag of an image: its path and bytes."""
    return f'"{hashlib.sha256(path.encode("utf-8", "surrogateescape") + bytes(1) + data).hexdigest()}"'


def _etag_matches(if_none_match: str | None, etag: str) -> bool:
    """Whether an `If-None-Match` header matches entity tag `etag` (RFC 9110 §13.1.2)."""
    if not if_none_match:
        return False
    for raw in if_none_match.split(","):
        tag = raw.strip()
        if not tag:
            continue
        if tag == "*":
            return True
        if tag.startswith("W/"):
            tag = tag[2:].strip()
        if tag == etag:
            return True
    return False


def check_file_text(path: Path, data: bytes) -> None:
    if len(data) > FILE_MAX:
        raise UsageError(f"{path} is larger than {FILE_MAX >> 20} MiB")
    if b"\0" in data:
        raise UsageError(f"{path} is not a text file")
    try:
        data.decode("utf-8")
    except UnicodeDecodeError as e:
        raise UsageError(f"{path} is not UTF-8 text") from e


def read_regular_file(path: Path, limit: int, *, parent_fd: int | None = None) -> tuple[os.stat_result, bytes]:
    # Rule out special files before opening them. Nonblocking open and fstat cover a late FIFO
    # replacement, whose open can otherwise block before we get a chance to check its type.
    entry = path.name if parent_fd is not None else path
    st = os.stat(entry, dir_fd=parent_fd, follow_symlinks=parent_fd is None)
    if not stat.S_ISREG(st.st_mode):
        raise UsageError(f"{path} is not a file")
    flags = os.O_RDONLY | os.O_NONBLOCK
    if parent_fd is not None:
        flags |= os.O_NOFOLLOW
    fd = os.open(entry, flags, dir_fd=parent_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise UsageError(f"{path} is not a file")
        with open(fd, "rb", closefd=False) as f:
            return st, f.read(limit + 1)
    finally:
        os.close(fd)


def _normalize_filetype(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    ft = value.strip().lstrip(".").lower()
    if not ft or len(ft) > 64 or "/" in ft or "\\" in ft or "\0" in ft:
        return None
    return ft


_TMLANG_UNBOUNDED_BRACE_RE = re.compile(r"^\{\d+,\s*\}")


def _is_safe_tmlang_pattern(pattern: str) -> bool:
    """Reject regex constructs that can backtrack catastrophically in JS RegExp:
    unescaped `*`, `+`, or `{n,}` quantifiers outside character classes,
    numeric backreferences (`\\1`..`\\9`), and lookbehinds (`(?<=`, `(?<!`)."""
    in_class = False
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "\\":
            if i + 1 >= n:
                return False
            nxt = pattern[i + 1]
            if not in_class and "1" <= nxt <= "9":
                return False
            i += 2
            continue
        if in_class:
            if ch == "]":
                in_class = False
            i += 1
            continue
        if ch == "[":
            in_class = True
        elif ch in ("*", "+"):
            return False
        elif ch == "{" and _TMLANG_UNBOUNDED_BRACE_RE.match(pattern[i:]):
            return False
        elif ch == "(" and pattern[i : i + 3] == "(?<" and i + 3 < n and pattern[i + 3] in ("=", "!"):
            return False
        i += 1
    return True


def sanitize_tmlanguage(raw: object) -> dict[str, Any] | None:
    """Validate and return only the safe subset of a parsed TextMate (*.tmLanguage.json) grammar."""
    if not isinstance(raw, dict):
        return None
    scope = raw.get("scopeName")
    if not isinstance(scope, str):
        return None
    scope = scope.strip()
    if not scope or len(scope) > 128 or not _TMLANG_SCOPE_RE.fullmatch(scope):
        return None
    raw_ft = raw.get("fileTypes")
    if not isinstance(raw_ft, list):
        return None
    file_types: list[str] = []
    seen_ft: set[str] = set()
    for item in raw_ft:
        ft = _normalize_filetype(item)
        if ft and ft not in seen_ft:
            seen_ft.add(ft)
            file_types.append(ft)
    if not file_types:
        return None
    raw_patterns = raw.get("patterns")
    if not isinstance(raw_patterns, list):
        return None
    patterns: list[dict[str, str]] = []
    for entry in raw_patterns:
        if len(patterns) >= TMLANG_MAX_PATTERNS:
            break
        if not isinstance(entry, dict):
            continue
        match = entry.get("match")
        name = entry.get("name")
        if not isinstance(match, str) or not match or len(match) > TMLANG_MAX_MATCH_LEN:
            continue
        if not _is_safe_tmlang_pattern(match):
            continue
        if not isinstance(name, str):
            continue
        name = name.strip()
        if not name or not _TMLANG_SCOPE_RE.fullmatch(name):
            continue
        patterns.append({"match": match, "name": name})
    if not patterns:
        return None
    return {"scopeName": scope, "fileTypes": file_types, "patterns": patterns}


def _tmlanguage_digest(grammar: dict[str, Any] | None) -> str:
    if not grammar:
        return ""
    return hashlib.sha256(json.dumps(grammar, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _match_filetype_len(filename_lower: str, file_types: list[str]) -> int:
    best = 0
    for ft in file_types:
        if filename_lower == ft or filename_lower.endswith("." + ft):
            if len(ft) > best:
                best = len(ft)
    return best


def find_tmlanguage_for_file(
    target: Path,
    *,
    allowed_roots: list[Path] | None = None,
    max_parents: int = TMLANG_MAX_PARENTS,
) -> dict[str, Any] | None:
    """Walk up from `target`'s directory to find the best matching `*.tmLanguage.json` grammar.

    Bounded by `max_parents`, stops at a directory containing `.git`, and never leaves
    `allowed_roots` when supplied. Symlinks, non-regular files, oversized files (>256 KiB),
    and malformed JSON are skipped silently so a bad grammar never breaks file viewing.
    """
    filename_lower = target.name.lower()
    if not filename_lower:
        return None
    cur = target.parent
    roots = [r.resolve(strict=False) for r in allowed_roots] if allowed_roots is not None else None
    best_grammar: dict[str, Any] | None = None
    best_len = 0

    for _ in range(max_parents + 1):
        if roots is not None and not any(cur.is_relative_to(r) for r in roots):
            break
        dir_fd: int | None = None
        has_git = False
        try:
            dir_fd = open_directory(cur)
            try:
                names = sorted(os.listdir(dir_fd))
            except OSError:
                names = []
            has_git = ".git" in names
            candidates = [n for n in names if n.lower().endswith(TMLANG_SUFFIX)][:TMLANG_MAX_FILES]
            for name in candidates:
                try:
                    st = os.lstat(name, dir_fd=dir_fd)
                    if not stat.S_ISREG(st.st_mode) or st.st_size > TMLANG_MAX_BYTES:
                        continue
                    _fst, data = read_regular_file(cur / name, TMLANG_MAX_BYTES, parent_fd=dir_fd)
                    if len(data) > TMLANG_MAX_BYTES or b"\0" in data:
                        continue
                    parsed = json.loads(data.decode("utf-8"))
                except (OSError, UnicodeDecodeError, ValueError, UsageError):
                    continue
                sanitized = sanitize_tmlanguage(parsed)
                if not sanitized:
                    continue
                match_len = _match_filetype_len(filename_lower, sanitized["fileTypes"])
                # Strict `>` keeps the closer directory (and earlier sorted filename) on ties.
                if match_len > best_len:
                    best_len = match_len
                    best_grammar = sanitized
        except OSError:
            break
        finally:
            if dir_fd is not None:
                os.close(dir_fd)
        if has_git or cur.parent == cur:
            break
        cur = cur.parent

    return best_grammar


def _save_request(req: dict[str, Any]) -> tuple[str, str, str, str, bytes]:
    """The checked path, text, version, dashboard user and UTF-8 bytes of a file save."""
    path, text, version, actor = (req.get(k) for k in ("path", "text", "version", "as"))
    if not isinstance(path, str) or not path or "\0" in path:
        raise UsageError("a valid file path is required")
    if not isinstance(version, str) or not re.fullmatch(r"[0-9a-f]{64}", version):
        raise UsageError("a file version is required")
    if not isinstance(actor, str) or not actor:
        raise UsageError("a dashboard user is required")
    actor = owner_name(actor)
    if not isinstance(text, str):
        raise UsageError("text is a string")
    try:
        data = text.encode("utf-8")
    except UnicodeEncodeError as e:
        raise UsageError("saved text must be valid UTF-8") from e
    check_file_text(Path(path), data)
    return path, text, version, actor, data


def _replace_file(path: Path, target: Path, parent_fd: int, version: str, data: bytes,
                  resolve: Callable[[], Path]) -> None:
    """Replace `target` (in the open directory `parent_fd`) if its text is still `version`.
    `resolve` maps the request's path to its editable file again, just before the rename."""
    original, current = read_regular_file(target, FILE_MAX, parent_fd=parent_fd)
    check_file_text(path, current)
    changed = f"{path} changed since it was read"
    if hashlib.sha256(current).hexdigest() != version:
        raise Conflict(changed)

    temp = ".dasteam-save-" + secrets.token_hex(16)
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent_fd)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(data)
            output.flush()
            st = os.fstat(fd)
            if (st.st_uid, st.st_gid) != (original.st_uid, original.st_gid):
                os.fchown(fd, original.st_uid, original.st_gid)
            os.fchmod(fd, stat.S_IMODE(original.st_mode))
            os.fsync(fd)
        # Check that the request still names this directory and the file remains as opened.
        if resolve() != target:
            raise Conflict(changed)
        checked_parent_fd = open_directory(target.parent)
        try:
            if not os.path.samestat(os.fstat(parent_fd), os.fstat(checked_parent_fd)):
                raise Conflict(changed)
        finally:
            os.close(checked_parent_fd)
        checked_file = os.stat(target.name, dir_fd=parent_fd, follow_symlinks=False)
        if file_signature(checked_file) != file_signature(original):
            raise Conflict(changed)
        os.replace(temp, target.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
    except BaseException:
        try:
            os.unlink(temp, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        raise


def _log_file_save(where: dict[str, Any], target: Path, data: bytes, actor: str) -> None:
    event = {"time": datetime.now(timezone.utc).isoformat(), **where, "path": str(target),
             "bytes": len(data), "as": actor}
    print("dasteam managed serve: file save " + json.dumps(event), file=sys.stderr, flush=True)


def _saved_response(path: Path, text: str, data: bytes) -> dict[str, Any]:
    return {"path": str(path), "size": len(data), "truncated": False, "text": text,
            "version": hashlib.sha256(data).hexdigest()}


@dataclass
class _PaneTracker:
    """Per-member pane-watch state kept by the bridge across looks."""

    state: str | None = None
    since: float = 0.0
    looks: int = 0
    line: str = ""
    reset_at: str | None = None
    last_hash: str | None = None
    same_hash_looks: int = 0
    last_confirmed_at: float = 0.0


class _WakeEvent(threading.Event):
    """Stop event that also wakes a companion event immediately on `set()`."""

    def __init__(self, on_set: Callable[[], None]) -> None:
        super().__init__()
        self._on_set = on_set

    def set(self) -> None:
        super().set()
        self._on_set()


def _bridge_service_identity(config: DasteamConfig, *, instance_id: str, boot: str) -> dict[str, Any]:
    """Host and instance identity carried on `bridge:<machine>` registrations and clears so the
    store can distinguish same-host restarts from another live VM sharing `[machine] name`."""
    return {
        "instance_id": instance_id,
        "os_host": host_name(),
        "managed_host": managed_host(os.environ),
        "boot_id": boot,
        "home": str(config.home.resolve()),
        "pid": os.getpid(),
    }


def _clear_bridge_machine(
    store: Any,
    config: DasteamConfig,
    machine: str,
    *,
    owner_url: str | None,
    instance_id: str,
    boot: str,
) -> None:
    """Expire `bridge:<machine>` for this bridge instance only; silently ignored if not owner."""
    try:
        store.report_service(
            name=f"bridge:{machine}",
            data={
                "host": machine,
                "url": "",
                "owner_url": owner_url or "",
                "token": "",
                "managed": False,
                "offline": True,
                **_bridge_service_identity(config, instance_id=instance_id, boot=boot),
            },
            fresh_s=-1.0,
        )
    except Exception:
        pass


_COMPACTION_NOTICE_KINDS = frozenset({"compaction", "compaction_restore"})


def _filter_and_enrich_compaction(
    events: list[dict[str, Any]],
    *,
    cli: str,
    show_notice: bool,
    current_path: Path | None,
    root_real: Path | None,
) -> list[dict[str, Any]]:
    """Apply `[compaction] notice` filtering and, for agy `transcript.jsonl`, replace truncated
    `CHECKPOINT.content` with the full text from `transcript_full.jsonl` when present."""
    if not show_notice:
        return [
            ev for ev in events
            if not (ev.get("kind") == "notice" and ev.get("notice_kind") in _COMPACTION_NOTICE_KINDS)
        ]
    if cli != "agy" or current_path is None or current_path.name != "transcript.jsonl":
        return events
    for ev in events:
        if ev.get("kind") != "notice" or ev.get("notice_kind") != "compaction":
            continue
        sidx = ev.get("step_index")
        if not isinstance(sidx, int) or isinstance(sidx, bool):
            continue
        full = agy_read_full_checkpoint(current_path, sidx, root_real=root_real)
        if not full:
            continue
        raw = full.strip()
        nbytes = len(raw.encode("utf-8"))
        ev["bytes"] = nbytes
        ev["summary"] = f"{nbytes / 1024:.1f} KB" if nbytes else ""
        ev["detail"] = raw[:COMPACTION_DETAIL_MAX] + "\n… [truncated]" if len(raw) > COMPACTION_DETAIL_MAX else raw
    return events


def _parse_chat_lines(parser: ChatParser, data: bytes, meter: ContextMeter | None = None) -> list[dict[str, Any]]:
    """Parse complete JSONL lines into common chat events, skipping malformed lines. `parser` belongs
    to this tail of the file: it may pair a record with an earlier one. `meter` sees each record too."""
    events: list[dict[str, Any]] = []
    for raw_line in data.splitlines():
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        try:
            rec = json.loads(raw_line)
        except ValueError:
            continue
        if isinstance(rec, dict):
            events.extend(parser.feed(rec))
            if meter is not None:
                meter.feed(rec)
    return events


def _last_prompt(adapter: ChatAdapter, target: Path, root_real: Path) -> dict[str, Any] | None:
    """The latest `user` event of the last CHAT_PROMPT_BYTES_MAX of the transcript, or None."""
    _, _, data, _, _ = _read_transcript_slice(
        target, root_real, 0, initial=True, tail_bytes=CHAT_PROMPT_BYTES_MAX,
    )
    for line in reversed(data.splitlines()):
        for ev in reversed(_parse_chat_lines(adapter.make_parser(), line)):
            if ev.get("kind") == "user":
                return ev
    return None


def _with_last_prompt(events: list[dict[str, Any]], prompt: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The history with the last typed prompt ahead of it, when it lies further back than the history:
    a long turn would else leave the page without the message it answers."""
    if prompt is None:
        return events
    # A prompt as new as the history's start was written after it was read: the next poll brings it.
    first = next((ev["ts"] for ev in events if ev.get("ts") is not None), None)
    if first is not None and prompt.get("ts") is not None and prompt["ts"] >= first:
        return events
    return [prompt, {"kind": "notice", "label": "Earlier steps not shown", "ts": None}, *events]


def _read_transcript_slice(
    target: Path,
    root_real: Path,
    offset: int,
    *,
    tail_bytes: int = CHAT_TAIL_BYTES,
    line_max_bytes: int = CHAT_LINE_MAX_BYTES,
    initial: bool = False,
    skipping: bool = False,
) -> tuple[tuple[int, int] | None, int, bytes, int, bool]:
    """Open `target` without following symlinks and read new complete `\n`-terminated lines.

    Lines longer than `tail_bytes` are read across multiple chunks up to `line_max_bytes`.
    A line exceeding `line_max_bytes` is discarded up to its terminating `\n`; the caller
    should emit one notice per skipped line and pass the returned `skipping` flag back on
    the next poll if the oversized line has not ended yet.

    Returns `(file_key, new_offset, complete_bytes, skipped_lines, still_skipping)` where
    `file_key` is `(st_dev, st_ino)`. Returns `(None, 0, b"", 0, False)` if the file
    vanished or fails safety checks.
    """
    parent_fd: int | None = None
    fd: int | None = None
    try:
        resolved = target.resolve(strict=True)
        if not resolved.is_relative_to(root_real):
            return None, 0, b"", 0, False
        parent_fd = open_directory(resolved.parent)
        fd = os.open(resolved.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent_fd)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None, 0, b"", 0, False
        key = (st.st_dev, st.st_ino)
        size = st.st_size
        if initial:
            start = max(0, size - tail_bytes)
            skip_partial = start > 0
            skipping = False
        else:
            start = offset
            skip_partial = False
        if start >= size:
            return key, start, b"", 0, skipping
        os.lseek(fd, start, os.SEEK_SET)
        # Bounded however far back the read starts: each line cut off `buf` copies what is left of it.
        read_size = max(1, min(tail_bytes, CHAT_TAIL_BYTES))
        pos = start
        buf = b""
        skipped = 0
        complete_parts: list[bytes] = []
        pending = bytearray()
        line_start = start

        # On an initial tail starting mid-file (or resuming after an oversized line),
        # discard bytes until the next newline without buffering them.
        if skip_partial or skipping:
            while True:
                chunk = os.read(fd, read_size)
                if not chunk:
                    return key, pos, b"", 0, skipping
                nl = chunk.find(b"\n")
                if nl < 0:
                    pos += len(chunk)
                    continue
                pos += len(chunk)
                buf = chunk[nl + 1:]
                line_start = pos - len(buf)
                skipping = False
                break

        while True:
            if not buf:
                buf = os.read(fd, read_size)
                if not buf:
                    # EOF: keep offset at line_start so a partial line under the cap is retried.
                    return key, line_start, b"".join(complete_parts), skipped, skipping
                pos += len(buf)

            if skipping:
                nl = buf.find(b"\n")
                if nl < 0:
                    line_start = pos
                    buf = b""
                    continue
                skipping = False
                line_start = pos - len(buf) + nl + 1
                buf = buf[nl + 1:]
                continue

            nl = buf.find(b"\n")
            if nl >= 0:
                end_of_line = pos - len(buf) + nl + 1
                if pending:
                    pending.extend(buf[: nl + 1])
                    if len(pending) > line_max_bytes:
                        skipped += 1
                    else:
                        complete_parts.append(bytes(pending))
                    pending.clear()
                else:
                    line = buf[: nl + 1]
                    if len(line) > line_max_bytes:
                        skipped += 1
                    else:
                        complete_parts.append(line)
                line_start = end_of_line
                buf = buf[nl + 1:]
                continue

            # No newline in `buf`; accumulate until newline, EOF, or cap.
            if len(pending) + len(buf) > line_max_bytes:
                pending.clear()
                skipped += 1
                skipping = True
                line_start = pos
                buf = b""
                continue
            pending.extend(buf)
            buf = b""
    except OSError:
        return None, 0, b"", 0, False
    finally:
        if fd is not None:
            os.close(fd)
        if parent_fd is not None:
            os.close(parent_fd)


def _chat_mail_rows(msgs: list[dict[str, Any]], member: str) -> list[dict[str, Any]]:
    """`member`'s mail (the store's `mail_of`, oldest first) as the chat view's rows.

    A row: `{"id", "dir": "in" | "out", "who": [names], "from", "from_team", "to": [names], "kind",
    "subject", "body", "body_cut", "ts", "task", "thread", "state", "ref", "by"}`. `who` is the sender
    of a mail that came in and the recipients of one that went out; `from` and `to` are both ends
    whatever the direction (`to`: everyone addressed, `member` too), and `from_team` is the sender's
    team for a mail from another team, else None. `state` is what the store records today:
    - `answered`: a later mail of the same thread went the other way; `ref` is its id.
    - `acked`: for a mail that came in, `member` acknowledged it; for one that went out, `by` did.
    - `waiting`: a mail that came in and has neither. A mail that went out and has neither has no state.
    A mail that is neither from nor to `member` (it was only skipped for it) is left out.
    """
    me = member.lower()
    rows: list[dict[str, Any]] = []
    for i, msg in enumerate(msgs):
        sender = str(msg.get("sender_disp") or msg.get("sender") or "")
        addressed = [str(n) for n in list(msg.get("to") or []) + list(msg.get("cc") or [])]
        outgoing = sender.lower() == me
        if not outgoing and me not in {n.lower() for n in addressed}:
            continue
        others = {n.lower() for n in addressed} if outgoing else {sender.lower()}
        ref: int | None = None
        for later in msgs[i + 1:]:
            if later.get("thread_id") != msg.get("thread_id"):
                continue
            later_sender = str(later.get("sender_disp") or later.get("sender") or "").lower()
            if (later_sender in others) if outgoing else (later_sender == me):
                ref = int(later["id"])
                break
        acks = [a for a in msg.get("acks") or [] if isinstance(a, dict)]
        by = [str(a.get("agent") or "") for a in acks if outgoing or str(a.get("agent") or "").lower() == me]
        state = "answered" if ref is not None else "acked" if by else "" if outgoing else "waiting"
        body = str(msg.get("body") or "")
        rows.append({
            "id": int(msg["id"]),
            "dir": "out" if outgoing else "in",
            "who": [n for n in addressed if n.lower() != me] if outgoing else [sender],
            "from": sender,
            "from_team": str(origin) if (origin := msg.get("origin_topic")) and origin != msg.get("topic") else None,
            "to": list(dict.fromkeys(addressed)),
            "kind": str(msg.get("kind") or ""),
            "subject": str(msg.get("subject") or ""),
            "body": body[:CHAT_MAIL_BODY_MAX],
            "body_cut": len(body) > CHAT_MAIL_BODY_MAX,
            "ts": msg.get("created_at") if isinstance(msg.get("created_at"), (int, float)) else None,
            "task": msg.get("task_id") if isinstance(msg.get("task_id"), int) else None,
            "thread": msg.get("thread_id") if isinstance(msg.get("thread_id"), int) else None,
            "state": state,
            "ref": ref,
            "by": by if state == "acked" and outgoing else [],
        })
    return rows


def _update_pending_questions(
    pending: set[str],
    events: list[dict[str, Any]],
    asks: dict[str, list[dict[str, Any]]] | None = None,
) -> None:
    """Track unresolved `AskUserQuestion`/`ask_question` tool call IDs (and optional `ask` payloads)."""
    for ev in events:
        if ev.get("kind") == "tool_call" and ev.get("waiting") and ev.get("id"):
            tid = str(ev["id"])
            pending.add(tid)
            if asks is not None:
                raw_ask = ev.get("ask")
                if isinstance(raw_ask, list) and raw_ask:
                    asks[tid] = raw_ask
        elif ev.get("kind") == "tool_result" and ev.get("tool_use_id"):
            tid = str(ev["tool_use_id"])
            pending.discard(tid)
            if asks is not None:
                asks.pop(tid, None)


def _check_question_screen(
    screen: str | None,
    question: Any,
    markers: tuple[str, ...],
    ticked_markers: tuple[str, ...],
) -> str | None:
    """Return a refusal reason if `question`'s dialog is not ready at option 1 on `screen`, else None."""
    first_opts = question.get("options") if isinstance(question, dict) else None
    first_label = (
        first_opts[0].get("label")
        if isinstance(first_opts, list) and first_opts and isinstance(first_opts[0], dict)
        else ""
    )
    if not isinstance(screen, str) or not first_label or first_label not in screen:
        return "question dialog is not on screen"
    stripped_lines = [ln.lstrip() for ln in screen.splitlines()]
    candidate_idxs = [i for i, s in enumerate(stripped_lines) if first_label in s]
    if not candidate_idxs:
        return "question dialog is not on screen"
    opt1_idxs = [
        i for i in candidate_idxs
        if (markers and stripped_lines[i].startswith(markers)) or re.match(r"^1\.\s", stripped_lines[i])
    ]
    first_idx = opt1_idxs[-1] if opt1_idxs else candidate_idxs[-1]
    if markers and not stripped_lines[first_idx].startswith(markers):
        return "the dialog was moved: answer in the terminal"
    if question.get("multi") and ticked_markers:
        if any(tm in ln for ln in stripped_lines[first_idx:] for tm in ticked_markers):
            return "the dialog was moved: answer in the terminal"
    return None


def _session_of(store: Any, agent: str) -> tuple[str | None, str | None]:
    """The session id and transcript path of `agent`'s session, each None when not known."""
    try:
        sess = store.get_session(agent=agent)
    except Exception:
        return None, None
    if not isinstance(sess, dict):
        return None, None
    return (str(sess["session_id"]) if sess.get("session_id") else None,
            str(sess["transcript_path"]) if sess.get("transcript_path") else None)


class ChatTarget(NamedTuple):
    """Whose transcript a card's chat view shows: here by its session, or (`remote`: the member's team
    and execution host) on the machine that holds it, which finds the session itself."""
    adapter: ChatAdapter
    session_id: str | None
    path: str | None
    remote: tuple[str, str] | None = None


class TranscriptTail:
    """Reads a session's transcript JSONL on the machine that holds it, as frames of common events.

    `session` looks up the current session on each refresh so an attached card follows a rejoin."""

    def __init__(self, adapter: ChatAdapter, session_id: str | None, known_path: str | None, *,
                 show_notice: bool = True,
                 session: Callable[[], tuple[str | None, str | None]] = lambda: (None, None)) -> None:
        self.adapter = adapter
        self.session_id = session_id
        self.known_path = known_path
        self.show_notice = show_notice
        self._session = session
        self._path: Path | None = None
        self._pending_questions: set[str] = set()
        self._question: bool | None = None  # as last told
        self._context: dict[str, Any] | None = None  # as last told
        self._refresh_at = 0.0
        self._parser = adapter.make_parser()
        self._meter = adapter.make_meter()
        self._beside: SessionReader | None = None  # the session's files other than the transcript
        self._restart()

    def _restart(self) -> None:
        """The next read is a first one."""
        self._key: tuple[int, int] | None = None
        self._offset = 0
        self._skipping_line = False
        self._initialized = False
        # What was read, from `_base` on (None: not one stretch), to know it again in a new file.
        self._base: int | None = None
        self._read_len = 0
        self._read_hash = hashlib.sha256()

    def _note_read(self, data: bytes, skipped: int) -> None:
        self._read_len += len(data)
        self._read_hash.update(data)
        if skipped or self._skipping_line:
            self._base = None

    def _continued(self, root_real: Path) -> bytes | None:
        """The new lines of a file that took the transcript's place and starts with all that was read, as
        when a CLI writes the whole transcript again to add to it; None when it is another text."""
        if self._base is None or self._path is None:
            return None
        key, offset, data, skipped, skipping = _read_transcript_slice(self._path, root_real, self._base)
        if key is None or skipped or skipping or hashlib.sha256(data[:self._read_len]).digest() != self._read_hash.digest():
            return None
        self._key, self._offset = key, offset
        return data[self._read_len:]

    def _find(self) -> None:
        # A member can rejoin while this card stays attached. A failed lookup
        # leaves the last pair intact, but a new id never inherits the old path.
        sid, path = self._session()
        changed = bool(sid and sid != self.session_id)
        if changed:
            self.session_id, self.known_path = sid, path
        elif path:
            self.known_path = path
        found = self.adapter.find_transcript(self.session_id, self.known_path)
        if changed or found != self._path:
            self._parser = self.adapter.make_parser()
            self._path = found
            self._beside = None
            self._meter = self.adapter.make_meter()
            self._restart()
            self._pending_questions.clear()

    def poll(self) -> list[dict[str, Any]]:
        """What is new since the last call, at most one frame: `events` (with `reset`, the history from
        its start), `context` (the header's context meter; None: no figure) and `question` (the CLI
        waits for an answer to one), each only when it changed."""
        now_m = time.monotonic()
        previous_id = self.session_id
        if self._path is None or now_m >= self._refresh_at:
            self._refresh_at = now_m + 2.0
            self._find()
        reset, events = self._read()
        # Drop the previous session's questions even before the new file exists.
        if previous_id and previous_id != self.session_id:
            reset = True
        if self._beside is not None:
            if not reset:  # read as they are written: that is their time where the transcript has none
                now = time.time()
                events = [{**ev, "ts": now} if ev.get("ts") is None else ev for ev in events]
            more = self._beside.read(bool(events))
            if not self.show_notice:
                more = [ev for ev in more if ev.get("notice_kind") not in _COMPACTION_NOTICE_KINDS]
            _update_pending_questions(self._pending_questions, more)
            if any(ev["kind"] == "turn" and ev["state"] == "end" for ev in more):
                self._pending_questions.clear()
            events = events + more
        frame: dict[str, Any] = {}
        if reset:
            frame["reset"] = True
        if events or reset:
            frame["events"] = events
        context = self._beside.context() if self._beside is not None else self._meter.value()
        if reset or context != self._context:
            frame["context"] = self._context = context
        question = bool(self._pending_questions)
        if question != self._question:
            frame["question"] = self._question = question
        return [frame] if frame else []

    def _read(self) -> tuple[bool, list[dict[str, Any]]]:
        """Whether the file is read from its start, and its new events."""
        if self._path is None:
            return False, []
        try:
            root_real = self.adapter.transcript_root().resolve(strict=True)
        except (OSError, RuntimeError):
            return False, []
        reset = False
        try:
            # Detect rotation or truncation before reading.
            st = os.stat(self._path)
            stat_key = (st.st_dev, st.st_ino)
            added = self._continued(root_real) if self._initialized and self._key != stat_key else None
            if added is not None:
                new_key, data, skipped = self._key, added, 0
            elif not self._initialized or self._key != stat_key or st.st_size < self._offset:
                reset = True
                # Read again from the start: the parser's pairing state starts again too.
                self._restart()
                self._parser = self.adapter.make_parser()
                self._meter = self.adapter.make_meter()
                self._beside = self.adapter.open_session(self._path) if self.adapter.open_session else None
                self._pending_questions.clear()
                self._key = stat_key
                self._initialized = True
                # The history is counted in events, not bytes: records that are no chat
                # event (request logs, some of 85 kB) can fill the last 256 kB alone. The
                # first read doubles its window until it holds the history or the limit.
                tail = CHAT_TAIL_BYTES
                while True:
                    new_key, self._offset, data, skipped, self._skipping_line = _read_transcript_slice(
                        self._path, root_real, 0, initial=True, tail_bytes=tail,
                    )
                    if new_key is None or tail >= st.st_size or tail >= CHAT_HISTORY_BYTES_MAX:
                        break
                    if len(_parse_chat_lines(self.adapter.make_parser(), data)) + skipped >= CHAT_HISTORY_MAX:
                        break
                    tail = min(tail * 2, CHAT_HISTORY_BYTES_MAX)
                self._base = self._offset - len(data)
            else:
                new_key, self._offset, data, skipped, self._skipping_line = _read_transcript_slice(
                    self._path, root_real, self._offset, initial=False, skipping=self._skipping_line,
                )
            if new_key is None:
                self._path = None
                self._restart()
                return reset, []
            self._note_read(data, skipped)
            events = _parse_chat_lines(self._parser, data, self._meter) if data else []
            events = _filter_and_enrich_compaction(
                events, cli=self.adapter.cli, show_notice=self.show_notice, current_path=self._path, root_real=root_real,
            )
            events += [dict(_CHAT_SKIPPED_RECORD_EVENT) for _ in range(skipped)]
            if reset:
                events = events[-CHAT_HISTORY_MAX:]
            _update_pending_questions(self._pending_questions, events)
            if reset and not any(ev.get("kind") == "user" for ev in events):
                events = _with_last_prompt(events, _last_prompt(self.adapter, self._path, root_real))
            return reset, events
        except OSError:
            self._path = None
            self._restart()
            return reset, []

    def close(self) -> None:
        """Nothing is held between two calls."""


def _relay_frame(line: bytes) -> dict[str, Any] | None:
    """The frame in one line of `dasteam managed chat`, or None: it is another machine's output."""
    if not line.endswith(b"\n") or len(line) > CHAT_RELAY_LINE_MAX_BYTES:
        return None
    try:
        frame = json.loads(line)
    except ValueError:
        return None
    if not isinstance(frame, dict):
        return None
    shape = {"available": bool, "reset": bool, "question": bool, "events": list, "context": (dict, type(None))}
    kept = {k: frame[k] for k in shape if k in frame}
    if not all(isinstance(v, shape[k]) for k, v in kept.items()) or not all(isinstance(e, dict) for e in kept.get("events", [])):
        return None
    return kept


class RemoteChatTail:
    """The frames of a member's `TranscriptTail` on its execution host: `dasteam managed chat` there
    (`serve_chat`), over one ssh process that lives as long as the card is attached.

    The first frame is `available`. A lost connection is tried again, waiting longer each time, and
    starts over with the history. A host that cannot serve it (older code, no dasteam) or answers
    something else is not asked again: `available` false, if it was offered."""

    def __init__(self, argv: Callable[[], list[str]], say: Callable[[str], None]) -> None:
        self._argv = argv
        self._say = say
        self._proc: subprocess.Popen[bytes] | None = None
        self._reader: threading.Thread | None = None
        self._frames: queue.Queue[dict[str, Any] | str] = queue.Queue(maxsize=CHAT_RELAY_FRAMES)
        self._closed = threading.Event()
        self._gave_up = False
        self._offered = False
        self._started_at = self._retry_at = 0.0
        self._wait_s = CHAT_RELAY_RETRY_S

    def poll(self) -> list[dict[str, Any]]:
        if self._proc is None and not self._gave_up and time.monotonic() >= self._retry_at:
            try:
                self._start()
            except (UsageError, OSError) as e:
                return self._give_up(str(e))
        frames: list[dict[str, Any]] = []
        while True:
            try:
                item = self._frames.get_nowait()
            except queue.Empty:
                return frames
            if isinstance(item, dict):
                self._offered = self._offered or item.get("available") is True
                frames.append(item)
                continue
            rc = self._end(0.0 if item == "other" else 1.0)
            if item == "other" or rc in (2, 64, 127):
                why = ("answered `managed chat` with something else" if item == "other" else "no dasteam on its PATH"
                       if rc == 127 else "older dasteam code there: it has no `managed chat` (update it)")
                return frames + self._give_up(why)
            now_m = time.monotonic()
            if now_m - self._started_at > CHAT_RELAY_RETRY_MAX_S:  # it worked for a while
                self._wait_s = CHAT_RELAY_RETRY_S
            self._retry_at = now_m + self._wait_s
            self._wait_s = min(self._wait_s * 2, CHAT_RELAY_RETRY_MAX_S)
            return frames

    def _give_up(self, why: str) -> list[dict[str, Any]]:
        self._gave_up = True
        self._say(why)
        return [{"available": False}] if self._offered else []

    def _start(self) -> None:
        self._started_at = time.monotonic()
        # Its stdin is held open and never written: however this process ends, the other end reads
        # the end of it and stops (an idle ssh would not notice that its output is not read).
        self._proc = subprocess.Popen(self._argv(), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.DEVNULL, start_new_session=True)
        self._reader = threading.Thread(target=self._read, args=(self._proc,), name="chat-relay", daemon=True)
        self._reader.start()

    def _read(self, proc: subprocess.Popen[bytes]) -> None:
        assert proc.stdout is not None
        while True:
            try:
                line = proc.stdout.readline(CHAT_RELAY_LINE_MAX_BYTES + 1)
            except (OSError, ValueError):
                line = b""
            frame = _relay_frame(line)
            item: dict[str, Any] | str = "end" if not line else "other" if frame is None else frame
            while not self._closed.is_set():
                try:
                    self._frames.put(item, timeout=0.2)
                    break
                except queue.Full:
                    continue
            if self._closed.is_set() or isinstance(item, str):
                return

    def _end(self, wait_s: float = 1.0) -> int:
        """End the ssh process, which has `wait_s` to exit by itself; its exit code."""
        proc, self._proc = self._proc, None
        assert proc is not None and proc.stdin is not None and proc.stdout is not None
        proc.stdin.close()
        try:
            rc = proc.wait(wait_s)
        except subprocess.TimeoutExpired:
            kill_group(proc)
            rc = proc.wait()
        if self._reader is not None:
            self._reader.join(2)
        proc.stdout.close()
        return rc

    def close(self) -> None:
        self._closed.set()
        self._gave_up = True
        if self._proc is not None:
            kill_group(self._proc)
            self._end()


def _reader_gone(stdin: int, stdout: int, wait_s: float) -> bool:
    """Whether, within `wait_s`, `stdin` ended or no one reads `stdout` any more."""
    if select.select([stdin], [], [], wait_s)[0] and not os.read(stdin, 4096):
        return True
    poller = select.poll()
    poller.register(stdout, select.POLLOUT)
    return any(ev & (select.POLLERR | select.POLLHUP | select.POLLNVAL) for _, ev in poller.poll(0))


def _compaction_notice(config: Any, cli: str) -> bool:
    """`[compaction] notice` for `cli`: whether the chat view shows its compactions."""
    comp_cfg = getattr(config, "compaction", None)
    return bool(comp_cfg.for_cli(cli).notice) if comp_cfg is not None else True


def serve_chat(store: Any, config: Any, topic: str, name: str, *, stdin: int = 0, stdout: int = 1,
               poll_s: float = CHAT_POLL_S) -> int:
    """`dasteam managed chat NAME --team T` on a member's execution host: its chat view's frames, one
    JSON object per line, for the bridge of the team's host (`RemoteChatTail`). The caller names the
    member only; which session and transcript that is, this host's store says. It ends with its
    caller: when `stdin` ends or `stdout` is closed."""
    member = store.managed_member(topic=topic, name=name)
    if member is None:
        raise UsageError(f"{name} is not a member of managed team {topic}")
    adapter = get_chat_adapter(str(member.get("cli") or ""))
    if adapter is None:
        raise UsageError(f"{name}'s CLI has no chat view")
    session = lambda: _session_of(store, str(member["name"]))
    tail = TranscriptTail(adapter, *session(), show_notice=_compaction_notice(config, adapter.cli), session=session)
    frames: list[dict[str, Any]] = [{"available": True}]
    try:
        with open(stdout, "wb", closefd=False) as out:
            while True:
                for frame in frames:
                    out.write(json.dumps(frame).encode() + b"\n")
                out.flush()
                if _reader_gone(stdin, stdout, poll_s):
                    return 0
                frames = tail.poll()
    except BrokenPipeError:
        return 0


def _chat_offer(adapter: ChatAdapter) -> dict[str, Any]:
    """The frame that tells the page a card has a chat view, and what its CLI's input box does."""
    return {"available": True, "cli": adapter.cli, "input": dict(adapter.input)}


class Bridge:
    """What the host's bridge does for one managed team: the one `managed` is on."""

    file_only: bool = False
    _file_token: str | None = None
    _server: ThreadingHTTPServer | None = None
    _publish_host_service: bool = True

    def __init__(self, store: Any, config: DasteamConfig, *, managed: Managed | None = None,
                 interval_s: float = STATE_INTERVAL_S, screen_interval_s: float = SCREEN_INTERVAL_S,
                 screen_settle_s: float = SCREEN_SETTLE_S,
                 screen_min_interval_s: float = SCREEN_MIN_INTERVAL_S,
                 classifier: Callable[[str, str], ScreenState | None] = classify_screen,
                 file_only: bool = False, publish_host_service: bool = True) -> None:
        self.store = store
        self.config = config
        self.mg = managed or Managed(store, config)
        # What the Add member form suggests as models, with this bridge's kept live answers.
        self.model_suggestions = ModelSuggestions(store, lambda: self.config.levels, lambda: self.config.managed)
        self.mg.list_models = self.model_suggestions.live  # an add resolves a short model name against the same list
        self.file_only = bool(file_only)
        self._publish_host_service = bool(publish_host_service)
        self._file_token: str | None = secrets.token_urlsafe(24)
        self._instance_id: str = secrets.token_hex(8)
        self._boot_id: str = boot_id() if self._publish_host_service else ""
        self._published_machine: str | None = None
        self._bridge_conflict: str | None = None
        self._bridge_conflict_at: float = 0.0
        self._bridge_conflict_machine: str | None = None
        self._server: ThreadingHTTPServer | None = None
        self._shutdown_requested = False
        self.interval_s = interval_s
        self.screen_interval_s = float(screen_interval_s)
        self.screen_settle_s = max(0.0, float(screen_settle_s))
        self.screen_min_interval_s = max(0.0, float(screen_min_interval_s))
        self._classifier = classifier
        self.team: dict[str, Any] | None = None
        self.url: str | None = None
        self._wake = threading.Event()
        self.stop: threading.Event = _WakeEvent(self._wake.set)
        self._controls: dict[str, threading.Lock] = {}
        self._controls_lock = threading.Lock()
        self._shells_lock = threading.Lock()
        self._file_save_lock = threading.Lock()
        self._copy_mode_lock = threading.Lock()
        self._in_copy_mode: set[str] = set()
        self._screen_state: dict[str, _PaneTracker] = {}
        self._screens: dict[str, dict[str, Any]] = {}
        self._last_screen_look: float | None = None
        self._watcher: TmuxControlWatcher | None = None
        self._dirty_due: dict[str, tuple[float, float]] = {}
        self._confirm_at: dict[str, float] = {}
        self._last_event_look: dict[str, float] = {}
        self._known_sessions: set[str] = set()
        self._cached_members: list[dict[str, Any]] | None = None
        self._cached_listening: dict[str, bool] | None = None
        self._cached_roster_topic: str | None = None
        self._cached_roster_at: float | None = None
        self._last_state_publish: float | None = None
        self.started = now_ts()
        self.code = code_files()  # the code this process runs, as it started
        self.config_mtime = self._config_mtime()
        self.refresh()

    def _config_mtime(self) -> int | None:
        try:
            return (self.config.home / "config.toml").stat().st_mtime_ns
        except OSError:
            return None

    def reload_config(self) -> None:
        """Read `[managed]`, `[scratch]`, `[files]` and `[machine]` again when config.toml changed,
        so that an add checks its execution host against the SSH hosts configured now and file
        access follows the configured roots. A file that does not load (half written) keeps the
        configuration in use."""
        mtime = self._config_mtime()
        if mtime == self.config_mtime:
            return
        try:
            current = load_config(home=self.config.home, allow_unsafe_fs=self.config.allow_unsafe_fs)
        except Exception as e:
            print(f"dasteam managed serve: config.toml: {e}", file=sys.stderr, flush=True)
            return
        self.config_mtime = mtime
        self.config.managed = current.managed
        self.config.levels = current.levels
        self.config.scratch_root = current.scratch_root
        self.config.files = current.files
        self.config.machine = current.machine

    def code_state(self) -> dict[str, Any]:
        """Whether the code this bridge runs is still its checkout's: `current` is false once a
        loaded source file changed (an update of the checkout), and the bridge needs a restart
        (`dasteam restart serve`) to serve the dashboard of the new code."""
        return {"current": code_files().items() >= self.code.items(), "started": self.started}

    def bridge_token(self) -> str | None:
        if self._file_token:
            return self._file_token
        return str(self.team["bridge_token"]) if self.team is not None else None

    def publish_bridge_service(self, *, fresh_s: float = BRIDGE_SERVICE_FRESH_S) -> None:
        """Publish this host's file-bridge endpoint (`bridge:<host>`) to the shared store, recording
        its configured worker name (`[machine] name`) in metadata for legacy shared-name resolution."""
        token = self.bridge_token()
        if not self.url or not token:
            return
        if not self._boot_id:
            self._boot_id = boot_id()
        bridge_host = self.mg.host
        worker_machine = machine_name(self.config)
        prev = self._published_machine
        self.store.report_service(
            name=f"bridge:{bridge_host}",
            data={
                "host": bridge_host,
                "machine": worker_machine,
                "url": self.url,
                "token": token,
                "managed": (not self.file_only and self.team is not None),
                "started": self.started,
                "code": self.code_state(),
                **_bridge_service_identity(self.config, instance_id=self._instance_id, boot=self._boot_id),
            },
            fresh_s=fresh_s,
        )
        self._published_machine = bridge_host
        self._bridge_conflict = None
        self._bridge_conflict_machine = None
        if prev and prev != bridge_host:
            _clear_bridge_machine(
                self.store, self.config, prev, owner_url=self.url, instance_id=self._instance_id, boot=self._boot_id
            )

    def _publish_bridge_service_managed(self) -> None:
        """Best-effort `bridge:<host>` publish for a managed bridge: never lets a duplicate host
        name take down managed-team terminals, logs once per conflict, and retries after
        `BRIDGE_CONFLICT_RETRY_S`."""
        bridge_host = self.mg.host
        if (
            self._bridge_conflict is not None
            and bridge_host == self._bridge_conflict_machine
            and (time.monotonic() - self._bridge_conflict_at) < BRIDGE_CONFLICT_RETRY_S
        ):
            return
        try:
            self.publish_bridge_service()
        except Conflict as e:
            self._bridge_conflict_at = time.monotonic()
            self._bridge_conflict_machine = bridge_host
            msg = str(e)
            if msg != self._bridge_conflict:
                self._bridge_conflict = msg
                print(f"dasteam managed serve: {msg}", file=sys.stderr, flush=True)

    def clear_bridge_service(self) -> None:
        """Expire `bridge:<machine>` immediately on clean shutdown so dashboards see it offline."""
        machine = self._published_machine
        if not self.url or not machine:
            return
        self._published_machine = None
        _clear_bridge_machine(
            self.store, self.config, machine, owner_url=self.url, instance_id=self._instance_id, boot=self._boot_id
        )

    def refresh(self) -> None:
        """Read the team again (it may be created, re-created or destroyed meanwhile) and record
        where this bridge listens in it; and the configuration, when it changed."""
        self.reload_config()
        if self.file_only:
            team = self.store.managed_team(host=self.mg.host)
            if team is not None and self.config.managed.get("enabled", True) is not False:
                # A managed team was created on this host: yield so the managed bridge takes the port.
                self.stop.set()
                if self._server is not None and not self._shutdown_requested:
                    self._shutdown_requested = True
                    threading.Thread(target=self._server.shutdown, name="files-yield", daemon=True).start()
                return
            self.team = None
            if self._publish_host_service and not self.stop.is_set():
                self.publish_bridge_service()
            return
        if self.mg.topic is None:
            team = self.store.managed_team(host=self.mg.host)
        else:
            team = self.store.managed_team(topic=self.mg.topic)
            if team is not None and team["host"] != self.mg.host:
                team = None
        if team is not None and self.url and team.get("bridge_url") != self.url:
            team = self.store.update_managed_team(host=self.mg.host, topic=team["topic"], bridge_url=self.url)
        if team is not None:
            self.mg.bind(team)  # its server may have moved to the team's own socket
        self.team = team
        if self._publish_host_service and self.team is not None and not self.stop.is_set():
            self._publish_bridge_service_managed()

    def _clear_roster_cache(self) -> None:
        self._cached_members = None
        self._cached_listening = None
        self._cached_roster_topic = None
        self._cached_roster_at = None

    def _refresh_roster_cache(self, topic: str, ts: float) -> tuple[list[dict[str, Any]], dict[str, bool]]:
        members = list(self.store.list_managed_members(topic=topic))
        roster = self.store.who(topic=topic, include_all=False)
        listening = {str(r["agent_key"]): bool(r.get("listening")) for r in roster if not r.get("parent")}
        self._cached_members = members
        self._cached_listening = listening
        self._cached_roster_topic = topic
        self._cached_roster_at = ts
        return members, listening

    def look_screens(
        self,
        *,
        now: float | None = None,
        only: set[str] | frozenset[str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Read live managed member panes read-only (`Tmux.screen`), classify the bottom lines
        on this host, and track consecutive looks (and 3-look unchanged unrecognised screens when
        the member has no live listener). When `only` is given, only those changed or scheduled
        member keys are read while other live members retain their current state, reusing the
        cached member list and listening roster from the last heartbeat refresh without store
        calls; dead or missing panes are always pruned. Full looks (`only is None`) always read
        fresh members and roster and refresh the cache. Only state, timestamps, look count and
        one sanitized 120-char line leave the host."""
        ts = now_ts() if now is None else float(now)
        target_keys = {k.lower() for k in only} if only is not None else None
        if target_keys is None:
            self._last_screen_look = ts
        if self.team is None or not self.mg.tmux.running():
            self._screen_state.clear()
            self._confirm_at.clear()
            self._dirty_due.clear()
            self._last_event_look.clear()
            self._known_sessions.clear()
            if self.team is None:
                self._clear_roster_cache()
            self._screens = {}
            return {}
        topic = str(self.team["topic"])
        panes_by_key = {name.lower(): (name, pane) for name, pane in self.mg.tmux.panes().items()}
        if (
            target_keys is not None
            and self._cached_roster_topic == topic
            and self._cached_members is not None
            and self._cached_listening is not None
        ):
            members = self._cached_members
            listening = self._cached_listening
        else:
            members, listening = self._refresh_roster_cache(topic, ts)

        seen: set[str] = set()
        published: dict[str, dict[str, Any]] = {}
        existing_by_key = {name.lower(): (name, dict(val)) for name, val in self._screens.items()}
        for m in members:
            name = str(m["name"])
            key = name.lower()
            entry = panes_by_key.get(key)
            if entry is None or entry[1].dead:
                self._screen_state.pop(key, None)
                self._confirm_at.pop(key, None)
                self._dirty_due.pop(key, None)
                self._last_event_look.pop(key, None)
                continue
            seen.add(key)
            if target_keys is not None and key not in target_keys:
                prev_item = existing_by_key.get(key)
                if prev_item is not None:
                    published[prev_item[0]] = prev_item[1]
                continue
            raw = self.mg.tmux.screen(entry[0])
            if raw is None:
                self._screen_state.pop(key, None)
                self._confirm_at.pop(key, None)
                continue
            hit = self._classifier(str(m["cli"]), raw)
            tr = self._screen_state.get(key) or _PaneTracker()
            if hit is not None:
                line = sanitize_line(hit.line)
                reset_at = sanitize_line(hit.reset_at, max_len=RESET_MAX) if hit.reset_at else None
                if tr.state == hit.state:
                    if target_keys is None or (ts - tr.last_confirmed_at) >= self.screen_interval_s - 1e-6:
                        tr.looks += 1
                        tr.last_confirmed_at = ts
                    tr.line = line
                    tr.reset_at = reset_at
                else:
                    tr.state = hit.state
                    tr.since = ts
                    tr.looks = 1
                    tr.last_confirmed_at = ts
                    tr.line = line
                    tr.reset_at = reset_at
                tr.last_hash = None
                tr.same_hash_looks = 0
                self._screen_state[key] = tr
                if tr.looks < 2:
                    self._confirm_at[key] = tr.last_confirmed_at + self.screen_interval_s
                else:
                    self._confirm_at.pop(key, None)
                item: dict[str, Any] = {"state": tr.state, "since": tr.since, "looks": tr.looks, "line": tr.line}
                if tr.reset_at:
                    item["reset_at"] = tr.reset_at
                published[name] = item
                continue

            if listening.get(key, False):
                # Idle or working at an unrecognised screen with a live listener is normal.
                self._screen_state.pop(key, None)
                self._confirm_at.pop(key, None)
                continue

            digest = hashlib.sha256(raw.encode("utf-8", "replace")).hexdigest()
            if tr.state in (None, "unresponsive") and tr.last_hash == digest:
                if target_keys is None or (ts - tr.last_confirmed_at) >= self.screen_interval_s - 1e-6:
                    tr.same_hash_looks += 1
                    tr.last_confirmed_at = ts
            else:
                tr.state = None
                tr.since = ts
                tr.looks = 0
                tr.line = ""
                tr.reset_at = None
                tr.last_hash = digest
                tr.same_hash_looks = 1
                tr.last_confirmed_at = ts
            if tr.same_hash_looks >= UNRESPONSIVE_LOOKS:
                tr.state = "unresponsive"
                tr.looks = tr.same_hash_looks
                self._confirm_at.pop(key, None)
                published[name] = {"state": "unresponsive", "since": tr.since, "looks": tr.looks, "line": ""}
            else:
                self._confirm_at[key] = tr.last_confirmed_at + self.screen_interval_s
            self._screen_state[key] = tr

        for stale in list(self._screen_state):
            if stale not in seen:
                del self._screen_state[stale]
        for stale in list(self._confirm_at):
            if stale not in seen:
                del self._confirm_at[stale]
        for stale in list(self._dirty_due):
            if stale not in seen:
                del self._dirty_due[stale]
        for stale in list(self._last_event_look):
            if stale not in panes_by_key:
                del self._last_event_look[stale]
        if target_keys is None:
            self._known_sessions = set(panes_by_key)
        else:
            self._known_sessions = (self._known_sessions | target_keys) & set(panes_by_key)
        self._screens = published
        return dict(published)

    def _stop_watcher(self) -> None:
        watcher = self._watcher
        self._watcher = None
        if watcher is not None:
            watcher.stop()

    def _sync_watcher(self, *, has_sessions: bool) -> None:
        if self.file_only or self.team is None or self.stop.is_set():
            self._stop_watcher()
            return
        sock_path = self.mg.tmux.socket_path()
        if self._watcher is not None and self._watcher.socket_path != sock_path:
            self._stop_watcher()
        if not has_sessions:
            if self._watcher is not None and not sock_path.exists():
                self._stop_watcher()
            return
        if self._watcher is None:
            self._watcher = TmuxControlWatcher(self.mg.tmux, on_event=self._wake.set)
        self._watcher.ensure_connected()

    def _schedule_dirty(self, names: set[str] | frozenset[str], ts: float) -> None:
        settle = self.screen_settle_s
        max_settle = max(settle * 4.0, settle)
        min_interval = self.screen_min_interval_s
        for raw in names:
            if shell_number(raw) is not None:
                continue
            key = raw.lower()
            last = self._last_event_look.get(key)
            window_end = (last + min_interval) if (last is not None and min_interval > 0.0) else None
            if window_end is not None and ts < window_end:
                prev = self._dirty_due.get(key)
                if prev is None or prev[0] > window_end:
                    self._dirty_due[key] = (window_end, window_end)
                continue
            prev = self._dirty_due.get(key)
            if prev is None:
                self._dirty_due[key] = (ts + settle, ts + max_settle)
            else:
                _, cap = prev
                self._dirty_due[key] = (min(ts + settle, cap), cap)

    def _due_screen_keys(self, ts: float) -> tuple[set[str], set[str]]:
        dirty_due: set[str] = set()
        for key, (due_ts, _cap) in list(self._dirty_due.items()):
            if ts >= due_ts:
                dirty_due.add(key)
                del self._dirty_due[key]
        confirm_due: set[str] = set()
        for key, confirm_ts in list(self._confirm_at.items()):
            if ts >= confirm_ts:
                confirm_due.add(key)
                del self._confirm_at[key]
        return dirty_due, confirm_due

    def _next_publisher_wait(self) -> float:
        ts = now_ts()
        wait_s = self.interval_s
        if self._last_state_publish is not None:
            wait_s = min(wait_s, max(0.0, (self._last_state_publish + self.interval_s) - ts))
        for due_ts, _cap in self._dirty_due.values():
            wait_s = min(wait_s, max(0.0, due_ts - ts))
        for confirm_ts in self._confirm_at.values():
            wait_s = min(wait_s, max(0.0, confirm_ts - ts))
        return wait_s

    def publish(self, *, use_watcher: bool = False) -> None:
        if not use_watcher:
            self.refresh()
            if not self.file_only and self.team is not None:
                ts = now_ts()
                if self._last_screen_look is None or (ts - self._last_screen_look) >= self.screen_interval_s:
                    self.look_screens(now=ts)
                self.mg.publish_state(code=self.code_state(), screens=self._screens)
            return

        ts = now_ts()
        structural = False
        watcher = self._watcher
        if watcher is not None:
            changed, removed, w_structural, seen = watcher.drain()
            structural = w_structural
            if changed:
                self._schedule_dirty(changed, ts)
            if removed:
                for raw in removed:
                    k = raw.lower()
                    self._dirty_due.pop(k, None)
                    self._confirm_at.pop(k, None)
                    self._screen_state.pop(k, None)
                    self._last_event_look.pop(k, None)
                    self._known_sessions.discard(k)
            if watcher.connected:
                unseen = {s for s in seen if shell_number(s) is None and s.lower() not in self._known_sessions}
                if unseen:
                    self._schedule_dirty(unseen, ts)

        heartbeat_due = self._last_state_publish is None or (ts - self._last_state_publish) >= self.interval_s
        if heartbeat_due or structural or self.team is None:
            self.refresh()
        if self.file_only or self.team is None:
            self._stop_watcher()
            self._clear_roster_cache()
            self._last_event_look.clear()
            self._last_state_publish = ts
            return

        watcher_active = self._watcher is not None and self._watcher.connected
        prev_screens = dict(self._screens)
        if watcher_active:
            topic = str(self.team["topic"])
            if heartbeat_due or structural:
                roster_stale = (
                    self._cached_roster_topic != topic
                    or self._cached_roster_at is None
                    or structural
                    or (ts - self._cached_roster_at) >= self.screen_interval_s
                )
                if roster_stale:
                    self._refresh_roster_cache(topic, ts)
            dirty_due, confirm_due = self._due_screen_keys(ts)
            due_keys = dirty_due | confirm_due
            if due_keys:
                previously_known = set(self._known_sessions)
                self.look_screens(now=ts, only=due_keys)
                for key in dirty_due:
                    if key in previously_known and key in self._known_sessions:
                        self._last_event_look[key] = ts
            elif structural and self._screens:
                self.look_screens(now=ts, only=set())
        else:
            if self._last_screen_look is None or (ts - self._last_screen_look) >= self.screen_interval_s:
                self.look_screens(now=ts)

        screens_changed = self._screens != prev_screens
        if heartbeat_due or structural or screens_changed:
            state = self.mg.publish_state(code=self.code_state(), screens=self._screens)
            self._last_state_publish = ts
            has_sessions = bool(state.get("server")) and bool(state.get("sessions"))
            self._sync_watcher(has_sessions=has_sessions)

    def run_publisher(self) -> None:
        try:
            while not self.stop.is_set():
                self._wake.clear()
                failed = False
                try:
                    self.publish(use_watcher=True)
                except StoreBusy:
                    failed = True
                except Exception as e:  # never let one bad tick end the bridge
                    failed = True
                    print(f"dasteam managed serve: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
                if self.stop.is_set():
                    break
                wait_s = self.interval_s if failed else self._next_publisher_wait()
                if wait_s > 0:
                    self._wake.wait(wait_s)
        finally:
            self._stop_watcher()

    def authorized(self, header: str | None) -> bool:
        team = self.team
        if team is None:
            return False
        given = (header or "").removeprefix("Bearer ").strip()
        return bool(given) and secrets.compare_digest(given, str(team["bridge_token"]))

    def authorized_host(self, header: str | None) -> bool:
        """Whether `header` authorizes host-level `/host/file`, `/host/raw`, or file-only `/state`:
        accepts this bridge's dedicated `_file_token` or a managed team's `bridge_token`."""
        given = (header or "").removeprefix("Bearer ").strip()
        if not given:
            return False
        if self._file_token and secrets.compare_digest(given, self._file_token):
            return True
        return not self.file_only and self.authorized(header)

    def for_request(self, authorization: str | None, topic: str | None) -> Bridge | None:
        """This team's bridge when the request carries its token and names no other team."""
        if not self.authorized(authorization) or (topic and topic.lower() != (self.team or {}).get("topic")):
            return None
        return self

    def serves_a_team(self) -> bool:
        return not self.file_only and self.team is not None

    def control_lock(self, name: str) -> threading.Lock:
        with self._controls_lock:
            return self._controls.setdefault(name.lower(), threading.Lock())

    def control(self, name: str, action: str, fresh: bool) -> dict[str, Any]:
        """Start, stop, restart, reset or remove a member, one control at a time per member (`fresh`:
        of start and restart). Remove retires a member that has not retired: its open tasks go to the backlog."""
        if action not in CONTROLS:
            raise UsageError(f"unknown control {action!r} ({', '.join(CONTROLS)})")
        lock = self.control_lock(name)
        if not lock.acquire(blocking=False):
            raise Conflict(f"a control of {name} is running")
        try:
            if action == "remove":
                member = self.mg.member(name)["name"]
                self.mg.store.hand_on_tasks(agent=member, to="backlog", actor=member, reason="removed by the owner")
                return self.mg.remove(name, force=True)
            if action == "stop":
                return self.mg.stop(name)
            if action == "reset":
                return self.mg.reset(name, start_server=False)
            return getattr(self.mg, action)(name, fresh=fresh, start_server=False)
        finally:
            lock.release()

    def open_shell(self, host: str | None = None) -> dict[str, Any]:
        """A new plain shell (`Managed.open_shell`), here or on a member's execution `host`; one open at
        a time, so each takes its own number."""
        with self._shells_lock:
            return self.mg.open_shell(host)

    def close_shell(self, number: int, force: bool) -> dict[str, Any]:
        with self._shells_lock:
            return self.mg.close_shell(number, force=force)

    def add(self, req: dict[str, Any]) -> dict[str, Any]:
        args = req.get("args") or []
        if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
            raise UsageError("args is a list of strings")
        fields = {k: req.get(k) for k in ("name", "cli", "role", "cwd", "model", "prompt", "proxy", "host")}
        if not all(isinstance(fields[k], str) and fields[k] for k in ("cli", "role", "cwd")):
            raise UsageError("cli, role and cwd are required")
        if any(fields[k] is not None and not isinstance(fields[k], str)
               for k in ("name", "model", "prompt", "proxy", "host")):
            raise UsageError("name, model, prompt, proxy and host are strings or null")
        wait = req.get("wait_s", MOVE_WAIT_S)
        if not isinstance(wait, (int, float)) or not 0 <= wait <= MOVE_WAIT_S * 6:
            raise UsageError("wait_s is a number of seconds")
        move = req.get("move", False)
        if not isinstance(move, bool):
            raise UsageError("move is a boolean")
        offers = normalize_offers(req.get("offers"))  # refused before anything starts

        def add(name: str | None) -> dict[str, Any]:
            return self.mg.add(name, cli=str(fields["cli"]), role=str(fields["role"]), cwd=str(fields["cwd"]),
                               model=fields["model"] or None, prompt=fields["prompt"] or None, args=args,
                               proxy=fields["proxy"] or None, host=fields["host"],
                               start_server=False, wait_s=float(wait), move=move, offers=offers)

        name = str(fields["name"] or "").strip()
        if not name:  # the model names it: a new name, which no control can be running on
            return add(None)
        lock = self.control_lock(name)
        if not lock.acquire(blocking=False):
            raise Conflict(f"a control of {name} is running")
        try:
            return add(name)
        finally:
            lock.release()

    def models(self, req: dict[str, Any]) -> dict[str, Any]:
        """The models the Add member form suggests (`managed.models`) for `cli`, `proxy` (the LLM
        gateway, absent or empty: none) and `host` (an execution host of the team, absent or empty:
        this machine). `live` (`1`): ask the CLI or the gateway now, bounded; without it the answer
        is immediate and `pending` says that such a call would ask. Only these four fields are read."""
        unknown = sorted(set(req) - {"cli", "proxy", "host", "live"})
        if unknown:
            raise UsageError(f"unknown field {unknown[0]!r} (cli, proxy, host, live)")
        if any(not isinstance(req.get(k, ""), str) for k in ("cli", "proxy", "host", "live")):
            raise UsageError("cli, proxy, host and live are strings")
        if req.get("live", "") not in ("", "0", "1"):
            raise UsageError("live is 1 or absent")
        host = self.mg.remote_host(self.mg.team()["topic"], req["host"]) if req.get("host") else None
        return self.model_suggestions.suggest(req.get("cli"), req.get("proxy") or None, host, live=req.get("live") == "1")

    def resolve(self, name: str, path: str) -> Path:
        """`path` absolute, `~`-relative, or relative to member `name`'s working directory (empty:
        that directory). The bridge reads nothing the member's own shell could not, so no further
        root confines it."""
        return self._member_path(Path(self._local_member(name)["cwd"]), path)

    def _local_member(self, name: str) -> dict[str, Any]:
        """Member `name`, whose files this host may write. A member with an execution host has its
        files on that host: the bridge reads them there (`_remote_read`) and writes none."""
        member = self.mg.member(name)
        if member.get("host"):
            raise UsageError(f"{name} runs on {member['host']}: the dashboard shows its files but does not "
                             f"edit them there")
        return member

    def _remote_read(self, member: dict[str, Any], kind: str, path: str, as_of: str | None = None) -> dict[str, Any]:
        """`path` as the member's execution host sees it: the same absolute path on this host may be
        another machine's file, or none. The member's transcript is there too (`as_of`)."""
        author = None
        if as_of is not None and is_plain_relative(path):
            session_id, transcript = _session_of(self.store, str(member["name"]))
            author = {"cli": str(member.get("cli") or ""), "session": session_id or "", "transcript": transcript or "", "as-of": as_of}
        return self.mg.remote_read(member["topic"], member["host"], kind, member["cwd"], path, author)

    def _linked_path(self, member: dict[str, Any], path: str, as_of: str | None) -> Path:
        """The file that a link to `path` in local `member`'s chat view or terminal means (`linked_path`)."""
        if as_of is None or not is_plain_relative(path):
            return self._member_path(Path(member["cwd"]), path)
        session_id, transcript = _session_of(self.store, str(member["name"]))
        return linked_path(str(member.get("cli") or ""), session_id, transcript, str(member["cwd"]), path, as_of,
                           (self.mg.host, machine_name(self.config)))

    @staticmethod
    def _member_path(cwd: Path, path: str) -> Path:
        if "\0" in path:
            raise UsageError("invalid path")
        return cwd / Path(os.path.expanduser(path))

    def listing(self, name: str, path: str, *, as_of: str | None = None) -> dict[str, Any]:
        """A directory's entries, directories first, each with its size if a file. `as_of`: see `linked_path`."""
        member = self.mg.member(name)
        if member.get("host"):
            return self._remote_read(member, "list", path, as_of)
        return self.list_entries(self._linked_path(member, path, as_of))

    def member_md_files(self, name: str, *, since: float | None = None) -> dict[str, Any]:
        """Writes-only fallback scan of `.md`/`.markdown` files under `name`'s working directory and
        matching `[scratch] root` trees (`<Member>-*` / `<Member>.*`) modified since join."""
        member = self.mg.member(name)
        member_name = str(member["name"])
        if member.get("host"):
            return {"machine": str(member["host"]), "since": since, "truncated": False, "files": [], "scanned": False}
        if since is None:
            sess = self.store.get_session(agent=member_name)
            if sess and sess.get("joined_at") is not None:
                since = float(sess["joined_at"])
            elif member.get("created_at") is not None:
                since = float(member["created_at"])
            else:
                since = 0.0
        roots: list[Path] = [Path(str(member["cwd"])).expanduser()]
        if self.config.scratch_root is not None and self.config.scratch_root.is_absolute():
            try:
                scratch_real = self.config.scratch_root.resolve(strict=True)
            except (OSError, RuntimeError):
                scratch_real = None
            if scratch_real is not None and scratch_real.is_dir():
                prefix = member_name.lower()
                try:
                    with os.scandir(scratch_real) as it:
                        for entry in it:
                            low = entry.name.lower()
                            if not (low == prefix or low.startswith(prefix + "-") or low.startswith(prefix + ".")):
                                continue
                            try:
                                if entry.is_dir(follow_symlinks=False):
                                    roots.append(Path(entry.path))
                            except OSError:
                                continue
                except OSError:
                    pass
        found, truncated = _scan_md_files(roots, since=float(since))
        host_label = self.mg.host
        return {
            "machine": host_label,
            "since": float(since),
            "truncated": truncated,
            "scanned": True,
            "files": [
                {
                    "member": member_name.lower(),
                    "member_disp": member_name,
                    "subagent": None,
                    "machine": host_label,
                    "path": p,
                    "last_write_at": mtime,
                    "last_read_at": None,
                    "created": False,
                    "updated_at": mtime,
                    "source": "scan",
                }
                for p, mtime in found
            ],
        }

    @staticmethod
    def list_entries(d: Path) -> dict[str, Any]:
        """What `listing` answers for directory `d` of this host."""
        try:
            found = list(os.scandir(d))
        except NotADirectoryError as e:
            raise UsageError(f"{d} is not a directory") from e
        except OSError as e:
            raise NotFound(f"{d}: {e.strerror}") from e
        entries = []
        for e in found:
            try:
                is_dir = e.is_dir()
                size = None if is_dir else e.stat().st_size
            except OSError:  # a broken link, or one removed meanwhile
                is_dir, size = False, None
            entries.append({"name": e.name, "dir": is_dir, "size": size})
        entries.sort(key=lambda x: (not x["dir"], x["name"].casefold()))
        return {"path": str(d), "entries": entries[:LIST_MAX], "truncated": len(entries) > LIST_MAX}

    def directories(self, path: str, host: str | None = None) -> dict[str, Any]:
        """The picker's listing: on this host, or (`host`) on an execution host of the team, over ssh."""
        if host:
            return self.mg.remote_dirs(self.mg.team()["topic"], host, path)
        return list_directories(path, self.mg.host)

    @staticmethod
    def _read_preview(path: Path, limit: int) -> tuple[int, bytes]:
        try:
            st, data = read_regular_file(path, limit)
            return st.st_size, data
        except OSError as e:
            raise NotFound(f"{path}: {e.strerror}") from e

    def file_response(self, name: str, path: str, *, if_none_match: str | None = None,
                      as_of: str | None = None) -> tuple[str, dict[str, Any] | None]:
        """A text preview and its ETag; payload is None when `if_none_match` matches. `as_of`: see `linked_path`."""
        if not path:
            raise UsageError("a file path is required")
        member = self.mg.member(name)
        if member.get("host"):
            result = self._remote_read(member, "file", path, as_of)
            text = result["text"].encode("utf-8", "replace")
            grammar = sanitize_tmlanguage(result.get("highlight")) if "highlight" in result else None
            if grammar is not None:
                result["highlight"] = grammar
            else:
                result.pop("highlight", None)
            etag = _file_etag(
                Path(result["path"]), result["size"], result["truncated"],
                hashlib.sha256(text).hexdigest(), result["edit_error"],
                grammar_digest=_tmlanguage_digest(grammar),
            )
            return etag, None if _etag_matches(if_none_match, etag) else result
        cwd = Path(member["cwd"])
        p = self._linked_path(member, path, as_of)
        size, data = self._read_preview(p, FILE_MAX)
        if b"\0" in data[:8192]:
            raise UsageError(f"{p} is not a text file")
        truncated = len(data) > FILE_MAX
        preview = data[:FILE_MAX]
        digest = hashlib.sha256(preview).hexdigest()
        edit_error: str | None = None
        try:
            check_file_text(p, data)
            self._editable_path(p, cwd)
        except UsageError as e:
            edit_error = str(e)
        except OSError as e:
            edit_error = f"cannot resolve {p}: {e.strerror}"
        try:
            grammar = find_tmlanguage_for_file(p.resolve(strict=True))
        except (OSError, RuntimeError):
            grammar = None
        etag = _file_etag(p, size, truncated, digest, edit_error, grammar_digest=_tmlanguage_digest(grammar))
        if _etag_matches(if_none_match, etag):
            return etag, None
        result: dict[str, Any] = {
            "path": str(p), "size": size, "truncated": truncated,
            "text": preview.decode("utf-8", "replace"),
        }
        if edit_error is not None:
            result["edit_error"] = edit_error
        else:
            result["version"] = digest
        if grammar is not None:
            result["highlight"] = grammar
        result["in_read_root"] = self._in_host_read_roots(str(p))
        return etag, result

    def file(self, name: str, path: str) -> dict[str, Any]:
        """A text preview, with a version when the whole file is eligible for editing."""
        _etag, result = self.file_response(name, path)
        assert result is not None
        return result

    def _editable_roots(self, cwd: Path) -> tuple[list[Path], bool]:
        """Resolved roots whose files may be edited: the member's working directory and, when
        configured and present on this host, `[scratch] root`."""
        try:
            roots = [cwd.resolve(strict=True)]
        except RuntimeError as e:  # Python 3.11 and 3.12 report symlink loops this way
            raise UsageError(f"cannot resolve {cwd}: {e}") from e
        has_scratch = False
        if self.config.scratch_root is not None and self.config.scratch_root.is_absolute():
            try:
                scratch = self.config.scratch_root.resolve(strict=True)
            except (OSError, RuntimeError):
                scratch = None
            if scratch is not None and scratch.is_dir():
                has_scratch = True
                if scratch not in roots:
                    roots.append(scratch)
        return roots, has_scratch

    def _editable_path(self, path: Path, cwd: Path) -> Path:
        try:
            target = path.resolve(strict=True)
        except RuntimeError as e:  # Python 3.11 and 3.12 report symlink loops this way
            raise UsageError(f"cannot resolve {path}: {e}") from e
        roots, has_scratch = self._editable_roots(cwd)
        if not any(target.is_relative_to(root) for root in roots):
            where = "working directory or scratch folder" if has_scratch else "working directory"
            raise UsageError(f"{path} is outside the member's {where}")
        if any(target == root for root in roots):
            raise UsageError(f"{path} is not a file")
        return target

    def save_file(self, name: str, req: dict[str, Any]) -> dict[str, Any]:
        """Save an existing file if its guarded text still matches the version read by the page.

        The bridge serializes saves and rechecks the path and file just before the rename. A process
        outside the bridge can still write in the final check-to-rename interval and lose its change.
        """
        path, text, version, actor, data = _save_request(req)

        # Keep the pathname/version check and rename together across all dashboard saves, including
        # two members viewing the same directory. Processes outside the bridge do not share this lock.
        with self._file_save_lock:
            member = self._local_member(name)
            cwd = Path(member["cwd"])
            p = self._member_path(cwd, path)
            try:
                target = self._editable_path(p, cwd)
                parent_fd = open_directory(target.parent)
                try:
                    _replace_file(p, target, parent_fd, version, data, lambda: self._editable_path(p, cwd))
                finally:
                    os.close(parent_fd)
            except FileNotFoundError as e:
                raise NotFound(f"{p}: {e.strerror}") from e
            except OSError as e:
                raise UsageError(f"cannot save {p}: {e.strerror}") from e
            _log_file_save({"team": member["topic"], "member": member["name"]}, target, data, actor)
        return _saved_response(p, text, data)

    def _prompt_place(self, name: str) -> tuple[dict[str, Any], Path, list[str]]:
        """Member `name`, the bridge's resolved home, and the directories under it that hold the
        member's prompt draft: `prompts/<topic>/<member>`, both from the team's record in lower
        case. The request gives the member's name and nothing else of the path."""
        member = self.mg.member(name)
        parts = [PROMPT_DIR, str(member["topic"]).lower(), str(member["name"]).lower()]
        if any(not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", part) for part in parts[1:]):
            raise UsageError(f"{name} has no prompt file: its team or name is not a directory name")
        try:
            home = self.config.home.resolve(strict=True)
        except (OSError, RuntimeError) as e:
            raise UsageError(f"cannot resolve {self.config.home}: {e}") from e
        return member, home, parts

    @staticmethod
    def _prompt_open(home: Path, parts: list[str], *, create: bool) -> int | None:
        """The open directory `home/<parts>`, each part opened in its parent without following a
        link, and made (mode 0700) when `create`; None when it is not there."""
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = open_directory(home)
        try:
            for part in parts:
                if create:
                    try:
                        os.mkdir(part, 0o700, dir_fd=fd)
                    except FileExistsError:
                        pass
                try:
                    next_fd = os.open(part, flags, dir_fd=fd)
                except FileNotFoundError:
                    if create:
                        raise
                    os.close(fd)
                    return None
                os.close(fd)
                fd = next_fd
            return fd
        except BaseException:
            try:
                os.close(fd)
            except OSError:
                pass
            raise

    @staticmethod
    def _prompt_read(path: Path, parent_fd: int | None) -> bytes:
        """The draft's bytes: none while there is no file. A link, a special file, a file over
        PROMPT_MAX or one that is not UTF-8 text is refused."""
        if parent_fd is None:
            return b""
        try:
            _st, data = read_regular_file(path, PROMPT_MAX, parent_fd=parent_fd)
        except FileNotFoundError:
            return b""
        if len(data) > PROMPT_MAX:
            raise UsageError(f"{path} is larger than {PROMPT_MAX >> 10} KiB")
        check_file_text(path, data)
        return data

    def prompt_response(self, name: str, *, if_none_match: str | None = None) -> tuple[str, dict[str, Any] | None]:
        """Member `name`'s prompt draft and its ETag, as `file_response` answers for a file; the
        payload is None when `if_none_match` matches. No file yet is the empty draft. The file is
        on this host, also for a member with an execution host: it is the draft of the person at
        the page, and the member's CLI never reads it."""
        _member, home, parts = self._prompt_place(name)
        path = home.joinpath(*parts) / PROMPT_NAME
        try:
            fd = self._prompt_open(home, parts, create=False)
            try:
                data = self._prompt_read(path, fd)
            finally:
                if fd is not None:
                    os.close(fd)
        except OSError as e:
            raise UsageError(f"cannot read {path}: {e.strerror}") from e
        digest = hashlib.sha256(data).hexdigest()
        etag = _file_etag(path, len(data), False, digest, None)
        if _etag_matches(if_none_match, etag):
            return etag, None
        return etag, {"path": str(path), "size": len(data), "truncated": False,
                      "text": data.decode("utf-8"), "version": digest}

    def save_prompt(self, name: str, req: dict[str, Any]) -> dict[str, Any]:
        """Write member `name`'s prompt draft (`text`) if it still is `version`, the digest the page
        read (no file: that of the empty text). Only `text`, `version` and `as` are read: the
        bridge names the file."""
        text, version, actor = (req.get(k) for k in ("text", "version", "as"))
        if not isinstance(version, str) or not re.fullmatch(r"[0-9a-f]{64}", version):
            raise UsageError("a file version is required")
        if not isinstance(actor, str) or not actor:
            raise UsageError("a dashboard user is required")
        actor = owner_name(actor)
        if not isinstance(text, str):
            raise UsageError("text is a string")
        try:
            data = text.encode("utf-8")
        except UnicodeEncodeError as e:
            raise UsageError("saved text must be valid UTF-8") from e
        if len(data) > PROMPT_MAX:
            raise UsageError(f"{PROMPT_NAME} is larger than {PROMPT_MAX >> 10} KiB")
        with self._file_save_lock:
            member, home, parts = self._prompt_place(name)
            path = home.joinpath(*parts) / PROMPT_NAME
            check_file_text(path, data)
            try:
                fd = self._prompt_open(home, parts, create=True)
                assert fd is not None
                try:
                    if hashlib.sha256(self._prompt_read(path, fd)).hexdigest() != version:
                        raise Conflict(f"{path} changed since it was read")
                    temp = ".dasteam-save-" + secrets.token_hex(16)
                    out = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd)
                    try:
                        with os.fdopen(out, "wb") as output:
                            output.write(data)
                            output.flush()
                            os.fsync(out)
                        # The rename replaces a link put there meanwhile; it does not follow it.
                        os.replace(temp, PROMPT_NAME, src_dir_fd=fd, dst_dir_fd=fd)
                    except BaseException:
                        try:
                            os.unlink(temp, dir_fd=fd)
                        except FileNotFoundError:
                            pass
                        raise
                finally:
                    os.close(fd)
            except OSError as e:
                raise UsageError(f"cannot save {path}: {e.strerror}") from e
            _log_file_save({"team": member["topic"], "member": member["name"]}, path, data, actor)
        return _saved_response(path, text, data)

    def raw(self, name: str, path: str, *, as_of: str | None = None) -> tuple[str, bytes, str]:
        """An image, by its extension (RAW_TYPES), of at most RAW_MAX bytes: its type, bytes and path.
        `as_of`: see `linked_path`."""
        ctype = RAW_TYPES.get(Path(path).suffix.lower())
        if ctype is None:
            raise UsageError(f"{path} is not an image ({', '.join(sorted(RAW_TYPES))})")
        member = self.mg.member(name)
        if member.get("host"):
            res = self._remote_read(member, "raw", path, as_of)
            return ctype, base64.b64decode(res["data"]), res.get("path") or path
        p = self._linked_path(member, path, as_of)
        return ctype, self.read_raw(p), str(p)

    @classmethod
    def read_raw(cls, p: Path) -> bytes:
        size, data = cls._read_preview(p, RAW_MAX)
        if size > RAW_MAX or len(data) > RAW_MAX:
            raise UsageError(f"{p} is larger than {RAW_MAX >> 20} MiB")
        return data

    def _host_read_roots(self) -> list[Path]:
        """Resolved real directories readable via host-level `/host/file` and `/host/raw`:
        local managed members' cwds across all managed teams on this host, `[scratch] root`,
        `[machine] checkouts`, and `[files] roots`."""
        team = getattr(self, "team", None)
        extra = (str(team["topic"]),) if team is not None else ()
        return _collect_host_read_roots(
            self.store, self.config, self.mg.host, file_only=self.file_only, extra_topics=extra,
        )

    def _host_readable_path(self, path: str) -> Path:
        """Resolve `path` strictly and verify its real path lies strictly inside `_host_read_roots()`."""
        return _resolve_host_readable_path(self.config, self._host_read_roots(), path, host_label=self.mg.host)

    def _in_host_read_roots(self, path: str) -> bool:
        """Whether `path` would be readable via this host's `/host/file` and `/host/raw` endpoints."""
        return _path_in_host_read_roots(self.config, self._host_read_roots(), path, host_label=self.mg.host)

    @staticmethod
    def _read_real_file(target: Path, limit: int) -> tuple[os.stat_result, bytes]:
        """Read a strictly resolved real file without following symlinks on any component."""
        return _read_real_file(target, limit)

    def host_file_response(self, path: str, *, if_none_match: str | None = None) -> tuple[str, dict[str, Any] | None]:
        """Host-level text preview and ETag; payload is None when `if_none_match` matches."""
        return _host_file_response(
            self.config, self._host_read_roots(), path, if_none_match=if_none_match, host_label=self.mg.host
        )

    def host_file_identity(self, path: str) -> str:
        return _host_file_identity(self.config, self._host_read_roots(), path, host_label=self.mg.host)

    def save_host_file(self, req: dict[str, Any]) -> dict[str, Any]:
        """Host-level save for `/host/file` (`_save_host_file`), one at a time with the other saves here."""
        with self._file_save_lock:
            return _save_host_file(self.config, self._host_read_roots, req, host_label=self.mg.host)

    def host_raw(self, path: str) -> tuple[str, bytes, str]:
        """Host-level read-only image bytes for `/host/raw`, confined to `_host_read_roots()`."""
        return _host_raw(self.config, self._host_read_roots(), path, host_label=self.mg.host)

    def host_list(self, path: str) -> tuple[str, dict[str, Any]]:
        """Host-level directory listing for `/host/list`, confined to `_host_read_roots()`."""
        return _host_list(self.config, self._host_read_roots(), path, host_label=self.mg.host)

    def _chat_target(self, member_name: str | None) -> ChatTarget | None:
        """Where the transcript of managed member `member_name` is read, or None: it has no chat view."""
        if not member_name:
            return None
        try:
            member = self.mg.member(member_name)
        except Exception:
            return None
        adapter = get_chat_adapter(str(member.get("cli") or ""))
        if adapter is None:
            return None
        if member.get("host"):
            return ChatTarget(adapter, None, None, (str(member["topic"]), str(member["host"])))
        return ChatTarget(adapter, *_session_of(self.store, str(member["name"])))

    def _chat_pane_waiting(self, member_name: str) -> bool:
        """True when the bridge's pane-watch tracker already sees `permission` for `member_name`."""
        want = member_name.lower()
        for name, info in list(self._screens.items()):
            if name.lower() == want and isinstance(info, dict) and info.get("state") == "permission":
                return True
        return False

    def _tail_mail(
        self,
        ws: websocket.WebSocket,
        stop: threading.Event,
        wanted: threading.Event,
        member_name: str,
        *,
        poll_s: float = CHAT_MAIL_POLL_S,
    ) -> None:
        """While the card's chat view is open (`wanted`), read the attached member's own mail from the
        store, at most once per `poll_s`, and push the rows over `ws` when they changed."""
        sent: list[dict[str, Any]] | None = None
        while not stop.is_set():
            if not wanted.is_set():
                stop.wait(min(poll_s, 0.25))
                continue
            try:
                rows = _chat_mail_rows(self.store.mail_of(agent=member_name, limit=CHAT_MAIL_LIMIT), member_name)
            except Exception:  # noqa: BLE001 - the store may be away; the transcript does not depend on it
                rows = None
            if rows is not None and rows != sent:
                try:
                    ws.send_text(json.dumps({"chat": {"mail": rows}}))
                except OSError:
                    return
                sent = rows
            stop.wait(poll_s)

    def _handle_chat_answer(
        self,
        ws: websocket.WebSocket,
        session: str,
        adapter: ChatAdapter,
        pending_asks: dict[str, list[dict[str, Any]]],
        pending_lock: threading.Lock,
        payload: Any,
    ) -> bool:
        """Turn a page's `{"chat_answer": {"id": ..., "answers": [...]}}` into pane keys when safe.

        Sends keys only if (a) the tool id is still pending in the transcript at this moment,
        (b) the pane's current screen shows the first option's label with the CLI's selection
        marker on that line, and (c) for multi-select questions, no checkbox is ticked yet on the
        dialog. Otherwise sends nothing and replies `{"chat_answer": {"id": ..., "refused": "<why>"}}`.
        """
        if not isinstance(payload, dict):
            return False
        tool_id = payload.get("id")
        answers = payload.get("answers")
        if not isinstance(tool_id, str) or not tool_id:
            return False

        def refuse(reason: str) -> bool:
            try:
                ws.send_text(json.dumps({"chat_answer": {"id": tool_id, "refused": reason}}))
            except OSError:
                pass
            return False

        with pending_lock:
            ask = pending_asks.get(tool_id)
        if not ask:
            return refuse("question is no longer pending")
        keys = adapter.answer_keys(ask, answers)
        if keys is None:
            return refuse("unsupported question shape")
        screen = self.mg.tmux.screen(session)
        spec = adapter.ask_key_spec or {}
        markers = tuple(spec.get("selection_markers") or ())
        ticked_markers = tuple(spec.get("ticked_markers") or ())
        err = _check_question_screen(screen, ask[0], markers, ticked_markers)
        if err is not None:
            return refuse(err)
        if len(ask) == 1:
            self.mg.tmux.leave_copy_mode(session)
            if not self.mg.tmux.send_answer_keys(session, keys):
                return refuse("failed to send keys to pane")
            return True
        # Multi-question: send each question as a step so we pause after each Enter that moves
        # to the next question and verify its first option is shown before sending more keys.
        steps: list[list[str]] = []
        cur: list[str] = []
        for k in keys:
            cur.append(k)
            if k == "Enter":
                steps.append(cur)
                cur = []
        if cur:
            steps.append(cur)
        if len(steps) < len(ask):
            return refuse("unsupported question shape")
        self.mg.tmux.leave_copy_mode(session)
        for i, q in enumerate(ask):
            if i > 0:
                time.sleep(CHAT_ANSWER_REDRAW_DELAY_S)
                err = _check_question_screen(self.mg.tmux.screen(session), q, markers, ticked_markers)
                if err is not None:
                    return refuse(err)
            if not self.mg.tmux.send_answer_keys(session, steps[i]):
                return refuse("failed to send keys to pane")
        for extra in steps[len(ask):]:
            time.sleep(CHAT_ANSWER_REDRAW_DELAY_S)
            if not self.mg.tmux.send_answer_keys(session, extra):
                return refuse("failed to send keys to pane")
        return True

    def _tail_chat(
        self,
        ws: websocket.WebSocket,
        stop: threading.Event,
        member_name: str,
        adapter: ChatAdapter,
        session_id: str | None,
        known_path: str | None,
        *,
        remote: tuple[str, str] | None = None,
        poll_s: float = CHAT_POLL_S,
        pending_asks: dict[str, list[dict[str, Any]]] | None = None,
        pending_lock: threading.Lock | None = None,
    ) -> None:
        """Tail the attached member's transcript, here or (`remote`: its team and execution host) on
        its host, and push safe common events over `ws`."""
        tail: TranscriptTail | RemoteChatTail
        if remote is not None:
            topic, host = remote
            tail = RemoteChatTail(
                lambda: self.mg.chat_argv(topic, host, member_name),
                lambda why: print(f"dasteam managed serve: no chat view of {member_name} on {host}: {why}",
                                  file=sys.stderr, flush=True))
        else:
            tail = TranscriptTail(adapter, session_id, known_path, session=lambda: _session_of(self.store, member_name),
                                  show_notice=_compaction_notice(getattr(self, "config", None), adapter.cli))
        offered = remote is None  # `attach` has offered a local member's already
        question = False
        tracked_pending: set[str] = set()
        last_waiting: tuple[bool, str | None] | None = None if offered else (False, None)
        try:
            while not stop.is_set() and not ws.ended.is_set():
                for frame in tail.poll() or [{}]:
                    if "available" in frame:
                        offered = frame["available"]
                        ws.send_text(json.dumps({"chat": _chat_offer(adapter) if offered else {"available": False}}))
                        continue
                    events = frame.get("events")
                    if isinstance(events, list):
                        for ev in events:
                            if isinstance(ev, dict) and ev.get("kind") == "tool_call" and ev.get("waiting") and isinstance(ev.get("ask"), list) and ev["ask"]:
                                ev["ask_ok"] = adapter.supports_ask(ev["ask"])
                        if pending_asks is not None:
                            if pending_lock is not None:
                                with pending_lock:
                                    if frame.get("reset"):
                                        tracked_pending.clear()
                                        pending_asks.clear()
                                    _update_pending_questions(tracked_pending, events, pending_asks)
                            else:
                                if frame.get("reset"):
                                    tracked_pending.clear()
                                    pending_asks.clear()
                                _update_pending_questions(tracked_pending, events, pending_asks)
                    elif frame.get("reset") and pending_asks is not None:
                        if pending_lock is not None:
                            with pending_lock:
                                tracked_pending.clear()
                                pending_asks.clear()
                        else:
                            tracked_pending.clear()
                            pending_asks.clear()
                    question = frame.pop("question", question)
                    # What the pane shows is seen here, on the team's host, for every member.
                    waiting = ((True, "permission") if self._chat_pane_waiting(member_name)
                               else (True, "question") if question else (False, None))
                    if offered and (frame or waiting != last_waiting):
                        ws.send_text(json.dumps({"chat": {"waiting": waiting[0], "wait_reason": waiting[1], **frame}}))
                        last_waiting = waiting
                stop.wait(poll_s)
        except OSError:
            pass  # the card is gone
        finally:
            tail.close()

    def attach(
        self,
        ws: websocket.WebSocket,
        session: str,
        cols: int,
        rows: int,
        *,
        active: bool = True,
        member_name: str | None = None,
    ) -> None:
        """Relay a tmux client of `session`, in a new pseudo-terminal, over `ws` until either ends."""
        master, slave = pty.openpty()
        slave_tty = os.ttyname(slave)
        cur_size = (max(1, cols), max(1, rows))
        set_size(master, *cur_size)
        active = bool(active)
        ignore_size = not active and self.mg.tmux.has_client(session)
        flags = "ignore-size" if ignore_size else None
        env = {k: v for k, v in self.mg.tmux.env.items() if k != "TMUX"}
        env["TERM"] = "xterm-256color"
        try:
            proc = subprocess.Popen(
                [sys.executable, "-c", _CTTY, *self.mg.tmux.attach_argv(session, flags=flags)],
                stdin=slave, stdout=slave, stderr=slave, env=env, start_new_session=True,
                close_fds=True,
            )
        finally:
            os.close(slave)

        def clear_ignore_size() -> None:
            nonlocal ignore_size
            if not ignore_size:
                return
            deadline = time.monotonic() + 2.0
            while proc.poll() is None:
                p = self.mg.tmux.run("refresh-client", "-t", slave_tty, "-f", "!ignore-size", check=False)
                if p.returncode == 0:
                    ignore_size = False
                    return
                if time.monotonic() >= deadline:
                    return
                time.sleep(0.02)

        def apply_size(new_cols: int, new_rows: int, *, nudge: bool) -> None:
            nonlocal cur_size
            target = (max(1, new_cols), max(1, new_rows))
            if nudge and target == cur_size:
                win = self.mg.tmux.run(
                    "display-message", "-p", "-t", f"={session}:", "#{window_width}x#{window_height}", check=False,
                ).stdout.strip()
                if win and win != f"{target[0]}x{target[1]}":
                    nudge_cols = target[0] - 1 if target[0] > 1 else target[0] + 1
                    set_size(master, nudge_cols, target[1])
                    deadline = time.monotonic() + 0.3
                    while proc.poll() is None and time.monotonic() < deadline:
                        cl = self.mg.tmux.run(
                            "list-clients", "-t", f"={session}", "-F", f"#{{client_tty}}{FIELD_SEP}#{{client_width}}",
                            check=False,
                        ).stdout
                        if any(line == f"{slave_tty}{FIELD_SEP}{nudge_cols}" for line in cl.splitlines()):
                            break
                        time.sleep(0.01)
            set_size(master, *target)
            cur_size = target

        def out() -> None:
            try:
                while True:
                    data = os.read(master, 65536)
                    if not data:
                        break
                    ws.send_binary(data)
            except OSError:
                pass
            finally:
                ws.close()

        alt_on = self.mg.tmux.alternate_on(session)
        if isinstance(alt_on, bool):
            try:
                ws.send_text(json.dumps({"alternate_on": alt_on}))
            except OSError:
                pass
        chat_target = self._chat_target(member_name)
        chat_stop = threading.Event()
        chat_open = threading.Event()  # set while the card shows its chat view
        pending_asks: dict[str, list[dict[str, Any]]] = {}
        pending_lock = threading.Lock()
        chat_thread: threading.Thread | None = None
        mail_thread: threading.Thread | None = None
        if chat_target is not None:
            adapter, sid, tpath, remote = chat_target
            if remote is None:  # else once its host has answered (`_tail_chat`)
                try:
                    ws.send_text(json.dumps({"chat": _chat_offer(adapter)}))
                except OSError:
                    pass
            chat_thread = threading.Thread(
                target=self._tail_chat,
                args=(ws, chat_stop, str(member_name), adapter, sid, tpath),
                kwargs={"remote": remote, "pending_asks": pending_asks, "pending_lock": pending_lock},
                name=f"chat-{session}",
                daemon=True,
            )
            chat_thread.start()
            mail_thread = threading.Thread(
                target=self._tail_mail,
                args=(ws, chat_stop, chat_open, str(member_name)),
                name=f"chat-mail-{session}",
                daemon=True,
            )
            mail_thread.start()
        reader = threading.Thread(target=out, name=f"attach-{session}", daemon=True)
        reader.start()
        websocket.keepalive(ws)  # a dashboard gone silent ends this client too
        needs_nudge = not active
        try:
            while (msg := ws.recv()) is not None:
                opcode, payload = msg
                if opcode == websocket.OP_BINARY:
                    if payload:
                        with self._copy_mode_lock:
                            in_copy = session in self._in_copy_mode
                            self._in_copy_mode.discard(session)
                        if in_copy:
                            self.mg.tmux.leave_copy_mode(session)
                    view = memoryview(payload)
                    while view:
                        view = view[os.write(master, view):]
                    continue
                try:
                    ctl = json.loads(payload)
                    if "active" in ctl:
                        if type(ctl["active"]) is not bool:
                            raise TypeError("active must be a boolean")
                        # Only an inactive attach starts with `ignore-size` (when another client is
                        # already attached), cleared on activation. Turning an already-active client
                        # inactive never adds `ignore-size`: that would hand the window to another
                        # attached client, however idle, while `window-size latest` keeps it with
                        # the client used last.
                        new_active = ctl["active"]
                        if new_active:
                            if not active:
                                needs_nudge = True
                            clear_ignore_size()
                        else:
                            needs_nudge = True
                        active = new_active
                        continue
                    if "chat_view" in ctl:
                        if type(ctl["chat_view"]) is not bool:
                            raise TypeError("chat_view must be a boolean")
                        if ctl["chat_view"]:
                            chat_open.set()
                        else:
                            chat_open.clear()
                        continue
                    if "chat_answer" in ctl:
                        if chat_target is not None:
                            self._handle_chat_answer(
                                ws, session, chat_target.adapter, pending_asks, pending_lock, ctl["chat_answer"],
                            )
                        continue
                    if "scroll" in ctl:
                        lines = ctl["scroll"]
                        if type(lines) is not int:
                            raise TypeError("scroll must be an integer")
                        clamped = max(-100, min(100, lines))
                        if clamped:
                            scrolled = self.mg.tmux.scroll(session, clamped)
                            if clamped < 0 and scrolled:
                                with self._copy_mode_lock:
                                    self._in_copy_mode.add(session)
                        continue
                    if not active:
                        continue  # an inactive client never changes the tmux size
                    cols, rows = ctl["resize"]
                    apply_size(int(cols), int(rows), nudge=needs_nudge)
                    needs_nudge = False
                except (ValueError, KeyError, TypeError, OSError):
                    continue  # an unknown control message changes nothing
        except OSError:
            pass
        finally:
            chat_stop.set()
            if proc.poll() is None:
                proc.send_signal(signal.SIGHUP)  # this client detaches; the session runs on
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            if chat_thread is not None:
                chat_thread.join(2)
            if mail_thread is not None:
                mail_thread.join(2)
            reader.join(5)
            os.close(master)


def _collect_host_read_roots(
    store: Any,
    config: DasteamConfig,
    host: str,
    *,
    file_only: bool = False,
    extra_topics: tuple[str, ...] = (),
) -> list[Path]:
    """Resolved real directories readable via host-level `/host/file` and `/host/raw`:
    local managed members' cwds across all managed teams on `host`, `[scratch] root`,
    `[machine] checkouts`, and `[files] roots`."""
    candidates: list[Path] = []
    if not file_only:
        topics: list[str] = []
        for t in store.list_managed_teams():
            if t.get("host") == host and t.get("topic"):
                topic = str(t["topic"])
                if topic not in topics:
                    topics.append(topic)
        for topic in extra_topics:
            if topic and topic not in topics:
                topics.append(topic)
        for topic in topics:
            for m in store.list_managed_members(topic=topic):
                if not m.get("host") and m.get("cwd"):
                    candidates.append(Path(str(m["cwd"])).expanduser())
    if config.scratch_root is not None and config.scratch_root.is_absolute():
        candidates.append(config.scratch_root)
    if config.machine.checkouts:
        candidates.append(Path(config.machine.checkouts).expanduser())
    for entry in (config.files.get("roots") or []):
        if isinstance(entry, str) and entry.strip():
            candidates.append(Path(entry.strip()).expanduser())
    roots: list[Path] = []
    for cand in candidates:
        if not cand.is_absolute():
            continue
        try:
            resolved = cand.resolve(strict=True)
        except (OSError, RuntimeError):
            continue
        if resolved.is_dir() and resolved not in roots:
            roots.append(resolved)
    return roots


def _resolve_host_readable_path(
    config: DasteamConfig, roots: list[Path], path: str, *, host_label: str | None = None, allow_root: bool = False
) -> Path:
    """Resolve `path` strictly and verify its real path lies strictly inside `roots` (or, with
    `allow_root`, is one of them)."""
    if not path:
        raise UsageError("a file path is required")
    if "\0" in path:
        raise UsageError("invalid path")
    p = Path(path)
    if not p.is_absolute():
        raise UsageError("an absolute file path is required")
    label = (host_label or "").strip() or managed_host(os.environ)

    def out_of_scope() -> PermissionError:
        return PermissionError(
            f"{p} is outside the allowed read roots on {label} "
            f"(add its directory to [files] roots in config.toml)"
        )

    def in_roots(candidate: Path) -> bool:
        return any(candidate.is_relative_to(r) for r in roots)

    try:
        target = p.resolve(strict=True)
    except RuntimeError as e:
        raise UsageError(f"cannot resolve {p}: {e}") from e
    except OSError as e:
        if e.errno == errno.ELOOP:
            raise UsageError(f"cannot resolve {p}: {e.strerror}") from e
        try:
            approx = p.resolve(strict=False)
        except (OSError, RuntimeError) as e2:
            raise UsageError(f"cannot resolve {p}: {e2}") from e2
        if not in_roots(approx):
            raise out_of_scope() from e
        if isinstance(e, FileNotFoundError):
            raise NotFound(f"{p}: {e.strerror}") from e
        raise UsageError(f"{p}: {e.strerror}") from e

    if not in_roots(target):
        raise out_of_scope()
    if not allow_root and any(target == r for r in roots):
        raise UsageError(f"{p} is not a file")
    return target


def _path_in_host_read_roots(
    config: DasteamConfig, roots: list[Path], path: str, *, host_label: str | None = None
) -> bool:
    """Whether `_resolve_host_readable_path` allows reading `path` under `roots`."""
    try:
        _resolve_host_readable_path(config, roots, path, host_label=host_label)
    except (PermissionError, UsageError, NotFound):
        return False
    return True


def _read_real_file(target: Path, limit: int) -> tuple[os.stat_result, bytes]:
    """Read a strictly resolved real file without following symlinks on any component."""
    parent_fd: int | None = None
    try:
        parent_fd = open_directory(target.parent)
        return read_regular_file(target, limit, parent_fd=parent_fd)
    except FileNotFoundError as e:
        raise NotFound(f"{target}: {e.strerror}") from e
    except OSError as e:
        if e.errno in (errno.ENOTDIR, errno.ELOOP):
            raise UsageError(f"{target}: {e.strerror}") from e
        raise NotFound(f"{target}: {e.strerror}") from e
    finally:
        if parent_fd is not None:
            os.close(parent_fd)


def _host_file_response(
    config: DasteamConfig,
    roots: list[Path],
    path: str,
    *,
    if_none_match: str | None = None,
    host_label: str | None = None,
) -> tuple[str, dict[str, Any] | None]:
    """Host-level text preview and ETag; payload is None when `if_none_match` matches."""
    target = _resolve_host_readable_path(config, roots, path, host_label=host_label)
    st, data = _read_real_file(target, FILE_MAX)
    if b"\0" in data[:8192]:
        raise UsageError(f"{target} is not a text file")
    size = st.st_size
    truncated = len(data) > FILE_MAX
    preview = data[:FILE_MAX]
    digest = hashlib.sha256(preview).hexdigest()
    edit_error: str | None = None
    try:
        check_file_text(target, data)
        _check_host_editable(config, target)
    except UsageError as e:
        edit_error = str(e)
    grammar = find_tmlanguage_for_file(target, allowed_roots=roots)
    etag = _file_etag(target, size, truncated, digest, edit_error, grammar_digest=_tmlanguage_digest(grammar))
    if _etag_matches(if_none_match, etag):
        return etag, None
    payload: dict[str, Any] = {
        "path": str(target),
        "size": size,
        "truncated": truncated,
        "text": preview.decode("utf-8", "replace"),
        **({"version": digest} if edit_error is None else {"edit_error": edit_error}),
    }
    if grammar is not None:
        payload["highlight"] = grammar
    return etag, payload


def _host_file_identity(config: DasteamConfig, roots: list[Path], path: str, *, host_label: str | None = None) -> str:
    """Which file `path` is here: hosts that share the disk answer the same, separate copies do not."""
    target = _resolve_host_readable_path(config, roots, path, host_label=host_label)
    return hashlib.sha256(repr(file_signature(target.stat())).encode()).hexdigest()


def _host_list(
    config: DasteamConfig, roots: list[Path], path: str, *, host_label: str | None = None
) -> tuple[str, dict[str, Any]]:
    """The identity and entries of a directory for `/host/list`, confined to `roots`. A symbolic
    link is listed as what it names when that lies inside `roots`, and left out otherwise. `root` is
    the topmost directory above it that may be listed too."""
    target = _resolve_host_readable_path(config, roots, path, host_label=host_label, allow_root=True)
    entries: list[dict[str, Any]] = []
    fd: int | None = None
    try:
        fd = open_directory(target)
        here = os.fstat(fd)
        with os.scandir(fd) as found:
            for e in found:
                try:
                    if e.is_symlink():
                        real = (target / e.name).resolve(strict=True)
                        if not any(real.is_relative_to(r) for r in roots):
                            continue
                        st = real.lstat()
                    else:
                        st = e.stat(follow_symlinks=False)
                except (OSError, RuntimeError):  # a broken or looping link, or one removed meanwhile
                    continue
                is_dir = stat.S_ISDIR(st.st_mode)
                entries.append({"name": e.name, "dir": is_dir, "size": None if is_dir else st.st_size})
    except OSError as e:
        if e.errno in (errno.ENOTDIR, errno.ELOOP):
            raise UsageError(f"{target} is not a directory") from e
        raise NotFound(f"{target}: {e.strerror}") from e
    finally:
        if fd is not None:
            os.close(fd)
    entries.sort(key=lambda x: (not x["dir"], x["name"].casefold()))
    root = min((r for r in roots if target.is_relative_to(r)), key=lambda r: len(r.parts))
    # Not the times: an entry written between two hosts' answers would make one directory look like two.
    identity = hashlib.sha256(repr((here.st_dev, here.st_ino)).encode()).hexdigest()
    return identity, {"path": str(target), "root": str(root), "entries": entries[:LIST_MAX],
                      "truncated": len(entries) > LIST_MAX}


def _check_host_editable(config: DasteamConfig, target: Path) -> None:
    """Refuse an edit of the readable real file `target` under `[machine] checkouts`, the queue's
    trees, also where these lie inside another root. Every other read root is editable."""
    if not config.machine.checkouts:
        return
    try:
        checkouts = Path(config.machine.checkouts).expanduser().resolve(strict=True)
    except FileNotFoundError:
        return  # no such directory, so nothing is inside it
    except (OSError, RuntimeError) as e:
        raise UsageError(f"{target} cannot be edited: [machine] checkouts does not resolve: {e}") from e
    if target.is_relative_to(checkouts):
        raise UsageError(f"{target} is in this machine's checkouts")


def _save_host_file(
    config: DasteamConfig,
    read_roots: Callable[[], list[Path]],
    req: dict[str, Any],
    *,
    host_label: str | None = None,
) -> dict[str, Any]:
    """Save an existing readable and editable file if its text still matches the version read.
    The path is the real one the preview returned: a symlink in it is refused, not followed."""
    path, text, version, actor, data = _save_request(req)
    p = Path(path)

    def resolve() -> Path:
        target = _resolve_host_readable_path(config, read_roots(), path, host_label=host_label)
        if str(target) != path:
            raise UsageError(f"{path} is not a real path (a symlink is not followed)")
        _check_host_editable(config, target)
        return target

    target = resolve()
    try:
        parent_fd = open_directory(target.parent)
        try:
            _replace_file(p, target, parent_fd, version, data, resolve)
        finally:
            os.close(parent_fd)
    except FileNotFoundError as e:
        raise NotFound(f"{p}: {e.strerror}") from e
    except OSError as e:
        if e.errno is None:  # `resolve`: no longer inside the read roots
            raise
        raise UsageError(f"cannot save {p}: {e.strerror}") from e
    _log_file_save({"machine": (host_label or "").strip() or machine_name(config)}, target, data, actor)
    return _saved_response(target, text, data)


def _host_raw(
    config: DasteamConfig, roots: list[Path], path: str, *, host_label: str | None = None
) -> tuple[str, bytes, str]:
    """Host-level read-only image for `/host/raw`, confined to `roots`: its type, bytes and real path."""
    target = _resolve_host_readable_path(config, roots, path, host_label=host_label)
    ctype = RAW_TYPES.get(target.suffix.lower())
    if ctype is None:
        raise UsageError(f"{target} is not an image ({', '.join(sorted(RAW_TYPES))})")
    st, data = _read_real_file(target, RAW_MAX)
    if st.st_size > RAW_MAX or len(data) > RAW_MAX:
        raise UsageError(f"{target} is larger than {RAW_MAX >> 20} MiB")
    return ctype, data, str(target)


class HostBridge:
    """The bridge of a host: a `Bridge` per managed team there, all on one address. The teams are
    read again every `interval_s`, so one created or destroyed meanwhile is served or dropped. Each
    team's state is published by a thread of its own: a tmux server that does not answer delays its
    team only."""

    file_only: bool = False
    _file_token: str | None = None
    _server: ThreadingHTTPServer | None = None

    def __init__(self, store: Any, config: DasteamConfig, *, host: str | None = None,
                 interval_s: float = STATE_INTERVAL_S, managed: Callable[[str], Managed] | None = None,
                 yield_when_empty: bool = False) -> None:
        self.store = store
        self.config = config
        self.host = host or managed_host(os.environ)
        self._managed = managed or (lambda topic: Managed(store, config, topic=topic, host=self.host))
        self._yield_when_empty = bool(yield_when_empty)
        self._had_teams = False
        self._shutdown_requested = False
        self.interval_s = interval_s
        self.url: str | None = None
        self._file_token: str | None = secrets.token_urlsafe(24)
        self._instance_id: str = secrets.token_hex(8)
        self._boot_id: str = boot_id()
        self._published_machine: str | None = None
        self._bridge_conflict: str | None = None
        self._bridge_conflict_at: float = 0.0
        self._bridge_conflict_machine: str | None = None
        self._server: ThreadingHTTPServer | None = None
        self.stop = threading.Event()
        self.started = now_ts()
        self.code = code_files()
        self.config_mtime = self._config_mtime()
        self._file_save_lock = threading.Lock()  # one for all teams: their members can share a directory
        self._lock = threading.Lock()
        self.bridges: dict[str, Bridge] = {}
        self._publishers: dict[str, threading.Thread] = {}
        self.refresh()

    def _config_mtime(self) -> int | None:
        try:
            return (self.config.home / "config.toml").stat().st_mtime_ns
        except OSError:
            return None

    def reload_config(self) -> None:
        """Read `[managed]`, `[scratch]`, `[files]` and `[machine]` again when config.toml changed."""
        mtime = self._config_mtime()
        if mtime == self.config_mtime:
            return
        try:
            current = load_config(home=self.config.home, allow_unsafe_fs=self.config.allow_unsafe_fs)
        except Exception as e:
            print(f"dasteam managed serve: config.toml: {e}", file=sys.stderr, flush=True)
            return
        self.config_mtime = mtime
        self.config.managed = current.managed
        self.config.levels = current.levels
        self.config.scratch_root = current.scratch_root
        self.config.files = current.files
        self.config.machine = current.machine

    def code_state(self) -> dict[str, Any]:
        return {"current": code_files().items() >= self.code.items(), "started": self.started}

    def publish_bridge_service(self, *, fresh_s: float = BRIDGE_SERVICE_FRESH_S) -> None:
        """Publish this host's file-bridge endpoint (`bridge:<host>`) to the shared store, recording
        its configured worker name (`[machine] name`) in metadata for legacy shared-name resolution."""
        if not self.url or not self._file_token:
            return
        bridge_host = self.host
        worker_machine = machine_name(self.config)
        prev = self._published_machine
        self.store.report_service(
            name=f"bridge:{bridge_host}",
            data={
                "host": bridge_host,
                "machine": worker_machine,
                "url": self.url,
                "token": self._file_token,
                "managed": self.serves_a_team(),
                "started": self.started,
                "code": self.code_state(),
                **_bridge_service_identity(self.config, instance_id=self._instance_id, boot=self._boot_id),
            },
            fresh_s=fresh_s,
        )
        self._published_machine = bridge_host
        self._bridge_conflict = None
        self._bridge_conflict_machine = None
        if prev and prev != bridge_host:
            _clear_bridge_machine(
                self.store, self.config, prev, owner_url=self.url, instance_id=self._instance_id, boot=self._boot_id
            )

    def _publish_bridge_service_managed(self) -> None:
        """Best-effort `bridge:<host>` publish for `HostBridge`: never lets a duplicate host name
        take down managed-team terminals, logs once per conflict, and retries after
        `BRIDGE_CONFLICT_RETRY_S`."""
        bridge_host = self.host
        if (
            self._bridge_conflict is not None
            and bridge_host == self._bridge_conflict_machine
            and (time.monotonic() - self._bridge_conflict_at) < BRIDGE_CONFLICT_RETRY_S
        ):
            return
        try:
            self.publish_bridge_service()
        except Conflict as e:
            self._bridge_conflict_at = time.monotonic()
            self._bridge_conflict_machine = bridge_host
            msg = str(e)
            if msg != self._bridge_conflict:
                self._bridge_conflict = msg
                print(f"dasteam managed serve: {msg}", file=sys.stderr, flush=True)

    def clear_bridge_service(self) -> None:
        """Expire `bridge:<machine>` immediately on clean shutdown so dashboards see it offline."""
        machine = self._published_machine
        if not self.url or not machine:
            return
        self._published_machine = None
        _clear_bridge_machine(
            self.store, self.config, machine, owner_url=self.url, instance_id=self._instance_id, boot=self._boot_id
        )

    def _request_yield(self) -> None:
        """Stop this bridge and its HTTP server so `Role('files')` can take over cleanly."""
        self.stop.set()
        if self._server is not None and not self._shutdown_requested:
            self._shutdown_requested = True
            threading.Thread(target=self._server.shutdown, name="managed-yield", daemon=True).start()

    def refresh(self) -> None:
        """Serve the host's managed teams as they are now; yield cleanly when none remain."""
        self.reload_config()
        topics = [t["topic"] for t in self.store.list_managed_teams() if t["host"] == self.host]
        if topics:
            self._had_teams = True
        should_yield = (
            (not topics and (self._yield_when_empty or self._had_teams))
            or (self._yield_when_empty and self.config.managed.get("enabled", True) is False)
        )
        dropped: list[threading.Thread] = []
        with self._lock:
            if should_yield:
                for gone in list(self.bridges):
                    self.bridges.pop(gone).stop.set()
                    if (pub := self._publishers.pop(gone, None)) is not None:
                        dropped.append(pub)
            else:
                for topic in topics:
                    bridge = self.bridges.get(topic)
                    if bridge is None:
                        bridge = Bridge(
                            self.store, self.config, managed=self._managed(topic),
                            interval_s=self.interval_s, publish_host_service=False,
                        )
                        # The process's own, whenever the team was made.
                        bridge.started, bridge.code = self.started, self.code
                        bridge._file_save_lock = self._file_save_lock
                        self.bridges[topic] = bridge
                    if bridge.url != self.url:
                        bridge.url = self.url
                        bridge.refresh()
                for gone in [t for t in self.bridges if t not in topics]:
                    self.bridges.pop(gone).stop.set()
                    if (pub := self._publishers.pop(gone, None)) is not None:
                        dropped.append(pub)
        for thread in dropped:
            thread.join(5)
        if should_yield:
            self._request_yield()
            return
        if self.url and not self.stop.is_set():
            self._publish_bridge_service_managed()

    def authorized_host(self, header: str | None) -> bool:
        """Whether `header` authorizes host-level `/host/file` or `/host/raw`: accepts this
        host bridge's dedicated `_file_token` or any managed team's `bridge_token` here."""
        given = (header or "").removeprefix("Bearer ").strip()
        if not given:
            return False
        if self._file_token and secrets.compare_digest(given, self._file_token):
            return True
        with self._lock:
            bridges = list(self.bridges.values())
        return any(b.authorized(header) for b in bridges)

    def _host_read_roots(self) -> list[Path]:
        """Resolved real directories readable via host-level `/host/file` and `/host/raw`
        across all managed teams served by this host."""
        with self._lock:
            known = tuple(self.bridges)
        return _collect_host_read_roots(
            self.store, self.config, self.host, file_only=False, extra_topics=known,
        )

    def host_file_response(self, path: str, *, if_none_match: str | None = None) -> tuple[str, dict[str, Any] | None]:
        """Host-level text preview and ETag; payload is None when `if_none_match` matches."""
        return _host_file_response(
            self.config, self._host_read_roots(), path, if_none_match=if_none_match, host_label=self.host
        )

    def host_file_identity(self, path: str) -> str:
        return _host_file_identity(self.config, self._host_read_roots(), path, host_label=self.host)

    def save_host_file(self, req: dict[str, Any]) -> dict[str, Any]:
        """Host-level save for `/host/file` (`_save_host_file`), one at a time with the other saves here."""
        with self._file_save_lock:
            return _save_host_file(self.config, self._host_read_roots, req, host_label=self.host)

    def host_raw(self, path: str) -> tuple[str, bytes, str]:
        """Host-level read-only image bytes for `/host/raw`, confined to `_host_read_roots()`."""
        return _host_raw(self.config, self._host_read_roots(), path, host_label=self.host)

    def host_list(self, path: str) -> tuple[str, dict[str, Any]]:
        """Host-level directory listing for `/host/list`, confined to `_host_read_roots()`."""
        return _host_list(self.config, self._host_read_roots(), path, host_label=self.host)

    def for_request(self, authorization: str | None, topic: str | None) -> Bridge | None:
        """The team a request is for: the one whose token it carries, which is the one it names (a
        dashboard from before teams shared a host names none)."""
        with self._lock:
            bridges = list(self.bridges.values())
        return next((b for b in bridges if b.for_request(authorization, topic) is not None), None)

    def serves_a_team(self) -> bool:
        with self._lock:
            return any(b.serves_a_team() for b in self.bridges.values())

    def run_publisher(self) -> None:
        """Until `stop`: keep up with the host's teams, with a publisher running for each."""
        while not self.stop.is_set():
            try:
                self.refresh()
            except StoreBusy:
                pass
            except Exception as e:  # never let one bad tick end the bridge
                print(f"dasteam managed serve: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            if self.stop.is_set():
                break
            with self._lock:
                for topic, bridge in self.bridges.items():
                    if topic not in self._publishers:
                        thread = threading.Thread(target=bridge.run_publisher, name=f"managed-state-{topic}", daemon=True)
                        self._publishers[topic] = thread
                        thread.start()
            self.stop.wait(self.interval_s)
        with self._lock:
            for bridge in self.bridges.values():
                bridge.stop.set()
            publishers = list(self._publishers.values())
        for thread in publishers:
            thread.join(5)


def linked_path(cli: str, session_id: str | None, transcript: str | None, cwd: str, path: str, as_of: str,
                machines: tuple[str, ...]) -> Path:
    """The file that relative `path` means in a text of a member's chat view or terminal: the one its
    own tool calls and messages up to `as_of` (AS_OF_RE) name (`author_path`), else the one in its working
    directory. When neither is there it is not known which copy is meant, and none is picked."""
    if not AS_OF_RE.fullmatch(as_of):
        raise UsageError(f"invalid as_of {as_of!r}")
    adapter = get_chat_adapter(cli)
    named = author_path(adapter, session_id, transcript, cwd, path, as_of, machines) if adapter is not None else None
    if named is not None:
        return Path(named)
    p = Bridge._member_path(Path(cwd), path)
    if not os.path.lexists(p):
        raise NotFound(f"cannot tell which copy of {path} is meant: "
                       + ("" if as_of == "none" else "no earlier tool call or message of the member names it, and ")
                       + f"{p} does not exist")
    return p


def read_for_bridge(kind: str, cwd: str, path: str, author: dict[str, str] | None = None,
                    machines: tuple[str, ...] = ()) -> dict[str, Any]:
    """`dasteam managed read`: what another host's bridge shows of a file here (`Bridge._remote_read`).
    `author`: the member's `cli`, `session`, `transcript` and `as_of`, for a relative path of its own text;
    `machines`: this host's names."""
    if author is not None and is_plain_relative(path):
        p = linked_path(author["cli"], author["session"] or None, author["transcript"] or None, cwd, path, author["as_of"], machines)
    else:
        p = Bridge._member_path(Path(cwd), path)
    if kind == "list":
        return Bridge.list_entries(p)
    if kind == "raw":
        return {"path": str(p), "data": base64.b64encode(Bridge.read_raw(p)).decode("ascii")}
    size, data = Bridge._read_preview(p, FILE_MAX)
    if b"\0" in data[:8192]:
        raise UsageError(f"{p} is not a text file")
    return {"path": str(p), "size": size, "truncated": len(data) > FILE_MAX,
            "text": data[:FILE_MAX].decode("utf-8", "replace"),
            "edit_error": "files of a member on another host are shown read-only"}


def make_handler(served: Bridge | HostBridge) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "dasteam-bridge"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            pass

        def _json(self, obj: Any, code: int = 200, *, etag: str | None = None, identity: str | None = None) -> None:
            body = json.dumps(obj, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if etag:
                self.send_header("ETag", etag)
            if identity:
                self.send_header("X-File-Identity", identity)
            self.end_headers()
            self.wfile.write(body)

        def _not_modified(self, etag: str | None = None, *, identity: str | None = None) -> None:
            self.send_response(304)
            self.send_header("Cache-Control", "no-store")
            if etag:
                self.send_header("ETag", etag)
            if identity:
                self.send_header("X-File-Identity", identity)
            self.end_headers()

        def _image(
            self,
            ctype: str,
            data: bytes,
            path: str,
            *,
            identity: str | None = None,
            in_read_root: bool | None = None,
        ) -> None:
            """An image with its ETag and, percent-encoded in `X-File-Path`, its path; a 304 when the client has it."""
            etag = _image_etag(path, data)
            if _etag_matches(self.headers.get("If-None-Match"), etag):
                self._not_modified(etag, identity=identity)
                return
            self.send_response(200)
            if identity:
                self.send_header("X-File-Identity", identity)
            if in_read_root is not None:
                self.send_header("X-File-In-Read-Root", "1" if in_read_root else "0")
            for k, v in (("Content-Type", ctype), ("Content-Length", str(len(data))), ("Cache-Control", "no-store"),
                         ("ETag", etag), ("X-File-Path", urllib.parse.quote(path, errors="surrogateescape")),
                         ("X-Content-Type-Options", "nosniff"), ("Content-Security-Policy", RAW_CSP)):
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def _host_authorized(self) -> bool:
            if not served.authorized_host(self.headers.get("Authorization")):
                self.close_connection = True
                self._json({"error": "bridge token required"}, 403)
                return False
            return True

        def _bridge(self, topic_override: str | None = None) -> Bridge | None:
            """The bridge of the team the request is for; None when it was refused here."""
            if getattr(served, "file_only", False) or not served.serves_a_team():
                self.close_connection = True
                self._json({"error": "this host has no managed team"}, 503)
                return None
            q_topic = (urllib.parse.parse_qs(self.path.partition("?")[2]).get("team") or [None])[0]
            if topic_override and q_topic and topic_override.lower() != q_topic.lower():
                self.close_connection = True
                self._json({"error": "bridge token required"}, 403)
                return None
            topic = topic_override or q_topic
            bridge = served.for_request(self.headers.get("Authorization"), topic)
            if bridge is None:
                self.close_connection = True
                self._json({"error": "bridge token required"}, 403)
            return bridge

        def do_GET(self) -> None:  # noqa: N802 (http.server API)
            path, _, query = self.path.partition("?")
            if path in ("/host/file", "/host/raw", "/host/list"):
                if not self._host_authorized():
                    return
                want = (urllib.parse.parse_qs(query).get("path") or [""])[0]
                try:
                    if path == "/host/file":
                        etag, payload = served.host_file_response(
                            want, if_none_match=self.headers.get("If-None-Match"),
                        )
                        identity = served.host_file_identity(want)
                        if payload is None:
                            self._not_modified(etag, identity=identity)
                        else:
                            self._json(payload, etag=etag, identity=identity)
                    elif path == "/host/list":
                        identity, listing = served.host_list(want)
                        self._json(listing, identity=identity)
                    else:
                        ctype, data, real = served.host_raw(want)
                        self._image(ctype, data, real, identity=served.host_file_identity(want))
                except PermissionError as e:
                    self._json({"error": str(e)}, 403)
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            if path == "/state" and getattr(served, "file_only", False):
                if not self._host_authorized():
                    return
                host_label = served.mg.host if isinstance(served, Bridge) else served.host
                self._json({
                    "host": host_label,
                    "machine": machine_name(served.config),
                    "file_only": True,
                    "code": served.code_state(),
                })
                return
            md_match = MD_FILES_PATH.fullmatch(path)
            bridge = self._bridge(topic_override=md_match.group(1) if md_match else None)
            if bridge is None:
                return
            if path == "/state":
                self._json(bridge.mg.local_state())
                return
            if path == "/dirs":
                params = urllib.parse.parse_qs(query)
                want = (params.get("path") or [""])[0]
                try:
                    self._json(bridge.directories(want, (params.get("host") or [""])[0] or None))
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            if path == "/models":
                try:
                    # `team` chose the bridge (`_bridge`); the rest is the request
                    self._json(bridge.models({k: v[0] for k, v in urllib.parse.parse_qs(query).items() if k != "team"}))
                except (UsageError, ValueError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            if m := re.fullmatch(r"/(file|raw|list)/([A-Za-z0-9][A-Za-z0-9_-]*)", path):
                params = urllib.parse.parse_qs(query)
                want, as_of = (params.get("path") or [""])[0], (params.get("as_of") or [None])[0]
                try:
                    if m.group(1) == "file":
                        etag, payload = bridge.file_response(
                            m.group(2), want, if_none_match=self.headers.get("If-None-Match"), as_of=as_of,
                        )
                        if payload is None:
                            self._not_modified(etag)
                        else:
                            self._json(payload, etag=etag)
                    elif m.group(1) == "list":
                        self._json(bridge.listing(m.group(2), want, as_of=as_of))
                    else:
                        ctype, data, real = bridge.raw(m.group(2), want, as_of=as_of)
                        member = bridge.mg.member(m.group(2))
                        in_read_root = None if member.get("host") else bridge._in_host_read_roots(real)
                        self._image(ctype, data, real, in_read_root=in_read_root)
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            if m := re.fullmatch(PROMPT_PATH, path):
                try:
                    etag, payload = bridge.prompt_response(m.group(1), if_none_match=self.headers.get("If-None-Match"))
                    if payload is None:
                        self._not_modified(etag)
                    else:
                        self._json(payload, etag=etag)
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            if md_match:
                params = urllib.parse.parse_qs(query)
                raw_since = (params.get("since") or [""])[0]
                try:
                    since_val = float(raw_since) if raw_since else None
                except ValueError:
                    self._json({"error": f"invalid since {raw_since!r}"}, 400)
                    return
                try:
                    self._json(bridge.member_md_files(md_match.group(2), since=since_val))
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            # A member's terminal (`/attach/<NAME>`) or a plain shell's (`/shells/<N>`).
            m = re.fullmatch(r"/attach/([A-Za-z0-9][A-Za-z0-9_-]*)", path)
            shell = re.fullmatch(SHELL_PATH, path)
            if not (m or shell) or not websocket.is_upgrade(self.headers):
                self._json({"error": "not found"}, 404)
                return
            if shell:
                member_name: str | None = None
                session = shell_session(int(shell.group(1)))
                if session not in bridge.mg.tmux.panes():
                    self._json({"error": f"no plain shell shell-{shell.group(1)}"}, 404)
                    return
            else:
                member_name = m.group(1)
                session = bridge.mg.tmux.session_name(member_name)
                if session is None:
                    self._json({"error": f"no session {member_name}"}, 404)
                    return
            params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
            try:
                cols, rows = int(params.get("cols", 80)), int(params.get("rows", 24))
            except ValueError:
                cols, rows = 80, 24
            active = params.get("active", "").lower() not in ("0", "false")
            try:
                ws = websocket.server_accept(self)
            except websocket.WebSocketError as e:
                self._json({"error": str(e)}, e.status or 400)
                return
            bridge.attach(ws, session, cols, rows, active=active, member_name=member_name)

        def do_POST(self) -> None:  # noqa: N802 (http.server API)
            self.close_connection = True
            path = self.path.split("?", 1)[0]
            host_save = path == "/host/file"
            if host_save:
                if not self._host_authorized():
                    return
            elif (bridge := self._bridge()) is None:
                return
            save = re.fullmatch(FILE_PATH, path)
            prompt = re.fullmatch(PROMPT_PATH, path)
            try:
                size = int(self.headers.get("Content-Length") or 0)
                if not 0 < size <= (FILE_BODY_MAX if save or host_save else PROMPT_BODY_MAX if prompt else BODY_MAX):
                    raise UsageError("empty or too long request")
                req = json.loads(self.rfile.read(size))
                if not isinstance(req, dict):
                    raise UsageError("expected a JSON object")
                if m := re.fullmatch(r"/control/([A-Za-z0-9][A-Za-z0-9_-]*)", path):
                    self._json(bridge.control(m.group(1), str(req.get("action") or ""), bool(req.get("fresh"))))
                elif save or host_save:
                    saved = served.save_host_file(req) if host_save else bridge.save_file(save.group(1), req)
                    etag = _file_etag(Path(saved["path"]), saved["size"], False, saved["version"], None)
                    self._json(saved, etag=etag)
                elif prompt:
                    saved = bridge.save_prompt(prompt.group(1), req)
                    self._json(saved, etag=_file_etag(Path(saved["path"]), saved["size"], False, saved["version"], None))
                elif path == "/add":
                    self._json(bridge.add(req))
                elif path == "/shells":
                    self._json(bridge.open_shell(req.get("host")))
                elif m := re.fullmatch(SHELL_PATH + "/close", path):
                    force = req.get("force", False)
                    if not isinstance(force, bool):
                        raise UsageError("force is true or false")
                    self._json(bridge.close_shell(int(m.group(1)), force))
                else:
                    self._json({"error": "not found"}, 404)
            except PermissionError as e:
                self._json({"error": str(e)}, 403)
            except NotFound as e:
                self._json({"error": str(e)}, 404)
            except Conflict as e:
                self._json({"error": str(e)}, 409)
            except AmbiguousModel as e:  # the form offers them
                self._json({"error": str(e), "choices": e.choices}, 400)
            except (UsageError, ValueError) as e:
                self._json({"error": str(e)}, 400)
            except (TmuxError, StoreBusy) as e:
                self._json({"error": str(e)}, 503)

    return Handler


def make_server(bridge: Bridge | HostBridge, listen: str) -> ThreadingHTTPServer:
    host, port = parse_listen(listen)
    server = ThreadingHTTPServer((host, port), make_handler(bridge))
    server.daemon_threads = True
    name = f"[{host}]" if ":" in host else host
    bridge._server = server
    bridge.url = f"http://{name}:{server.server_address[1]}"
    try:
        bridge.refresh()
    except BaseException:
        bridge._server = None
        bridge.url = None
        server.server_close()
        raise
    return server


def serve_bridge(store: Any, config: DasteamConfig, listen: str, *, stop: threading.Event | None = None,
                 file_only: bool = False, yield_when_empty: bool = False) -> int:
    bridge: Bridge | HostBridge = (
        Bridge(store, config, file_only=True)
        if file_only
        else HostBridge(store, config, yield_when_empty=yield_when_empty)
    )
    if bridge.stop.is_set():
        return 0
    server = make_server(bridge, listen)
    publisher = threading.Thread(target=bridge.run_publisher, name="files-state" if file_only else "managed-state", daemon=True)
    publisher.start()
    # Also without a team here: members of other hosts' teams run here over SSH.
    threading.Thread(target=sessions.run_publisher, name="managed-sessions", daemon=True,
                     args=(store, bridge.host if isinstance(bridge, HostBridge) else bridge.mg.host, config, bridge.stop)).start()
    if isinstance(bridge, HostBridge):
        # A daemon thread, not joined: a CLI it waits for ends by itself.
        mg = Managed(store, config)
        poller = LimitPoller(store, bridge.host, config.home, ask=mg.remote_limits, ask_detail=mg.remote_limits_detail,
                             accounts=mg.accounts)
        threading.Thread(target=poller.run, args=(bridge.stop,), name="managed-limits", daemon=True).start()
        tokens = TokenCollector(store, bridge.host, config.timezone, config.prices)
        threading.Thread(target=tokens.run, args=(bridge.stop,), name="managed-tokens", daemon=True).start()
    who = "file-only" if file_only else f"teams: {', '.join(bridge.bridges) or 'none yet'}"
    try:
        serve_until_signalled(
            server, ready=lambda: print(f"dasteam managed serve: {bridge.url} ({who})", flush=True), stop=stop,
        )
    finally:
        bridge.stop.set()
        server.server_close()
        publisher.join(10)
        bridge.clear_bridge_service()
    return 0


__all__ = [
    "Bridge", "DEFAULT_LISTEN", "HostBridge", "SCREEN_INTERVAL_S", "SCREEN_MIN_INTERVAL_S",
    "SCREEN_SETTLE_S", "UNRESPONSIVE_LOOKS",
    "configured_files_listen", "configured_listen", "files_lock_name", "lock_name", "make_server", "serve_bridge",
]
