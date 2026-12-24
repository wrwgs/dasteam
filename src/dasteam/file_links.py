# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Shared cross-machine file-link formatting, parsing, and dashboard URL helpers."""

from __future__ import annotations

import os
import re
import urllib.parse
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

from .util import host_name

if TYPE_CHECKING:
    from .config import DasteamConfig

HOST_NAME_ENV = "DASTEAM_HOST_NAME"
MACHINE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_LINE_FRAG_RE = re.compile(r"^L([1-9][0-9]*)$")
_DEFAULT_WEB_LISTEN = "127.0.0.1:8765"
_FENCE_OPEN_RE = re.compile(r"^[ ]{0,3}(`{3,}|~{3,})(.*)$")
_FENCE_CLOSE_RE = re.compile(r"^[ ]{0,3}(`{3,}|~{3,})[ \t]*$")
_TRAILING_PUNCT = ".,;:!?)]}>\"'"
_STAMP_INLINE_RE = re.compile(
    r"(?P<code>(`+)[^`\n]+?\2)"
    r"|(?P<mdlink>(?P<mdprefix>\[[^\]\n]+\]\()(?P<mdtarget>[^)\s\n]+)\))"
    r"|(?P<fileurl>(?<![A-Za-z0-9._~:/\\=$}%#+-])file:///(?!/)[^\s<>\"'`]+)"
    r"|(?P<url>[A-Za-z][A-Za-z0-9+.-]*://[^\s<>\"'`]+|mailto:[^\s<>\"'`]+)"
    r"|(?P<stamped>[A-Za-z0-9][A-Za-z0-9._-]{0,63}:/(?!/)[^\s<>\"'`]+)"
    r"|(?P<bare>(?<![A-Za-z0-9._~:/\\=$}%#+-])/(?!/)[^\s<>\"'`]+)"
)
_OSC8_OR_CSI_RE = re.compile(
    r"(\033\]8;[^\033\007]*(?:\033\\|\007).*?\033\]8;;(?:\033\\|\007)|\033\[[0-9;]*m)",
    re.DOTALL,
)
_TERM_REF_RE = re.compile(
    r"(?P<url>[A-Za-z][A-Za-z0-9+.-]*://[^\s<>\"'`\033]+)"
    r"|(?P<ref>(?<![A-Za-z0-9._~:/\\=-])[A-Za-z0-9][A-Za-z0-9._-]{0,63}:/(?!/)[^\s<>\"'`\033]+)"
)


def link_host(env: Mapping[str, str] | None = None) -> str:
    """This host/container's canonical link and bridge name: `$DASTEAM_HOST_NAME` when set,
    else `host_name()` (`socket.gethostname()`). Unlike `[machine] name` (the shared worker
    name), this identifies the specific host or container a session runs on."""
    src = os.environ if env is None else env
    return (src.get(HOST_NAME_ENV) or "").strip() or host_name()


def machine_name(config: DasteamConfig) -> str:
    """This machine's configured worker name (`[machine] name`, else `host_name()`)."""
    return (config.machine.name or "").strip() or host_name()


def _validate_ref_parts(machine: str, path: str, line: int | None) -> None:
    if not isinstance(machine, str) or not MACHINE_RE.fullmatch(machine):
        raise ValueError(f"invalid machine name {machine!r}")
    if (
        not isinstance(path, str)
        or not path.startswith("/")
        or path.startswith("//")
        or "\0" in path
        or "\r" in path
        or "\n" in path
    ):
        raise ValueError(f"invalid absolute file path {path!r}")
    if line is not None and (type(line) is not int or line <= 0):
        raise ValueError(f"line number must be a positive integer, not {line!r}")


def format_file_ref(machine: str, path: str, line: int | None = None) -> str:
    """Format a canonical cross-machine file reference: `<machine>:<path>[#L<line>]`."""
    _validate_ref_parts(machine, path, line)
    return f"{machine}:{path}#L{line}" if line is not None else f"{machine}:{path}"


def parse_file_ref(text: str) -> tuple[str, str, int | None] | None:
    """Parse `<machine>:<absolute-path>[#L<line>]`, returning None on any invalid input."""
    if not isinstance(text, str) or not text or "\0" in text or "\r" in text or "\n" in text:
        return None
    machine, sep, rest = text.partition(":")
    if not sep or not MACHINE_RE.fullmatch(machine):
        return None
    path, has_hash, frag = rest.partition("#")
    if not path.startswith("/") or path.startswith("//"):
        return None
    line: int | None = None
    if has_hash:
        m = _LINE_FRAG_RE.fullmatch(frag)
        if not m:
            return None
        line = int(m.group(1))
    return machine, path, line


def format_file_url(dashboard_url: str, machine: str, path: str, line: int | None = None) -> str:
    """Format a dashboard URL for a cross-machine file: `<dashboard>/#file=<machine>:<encoded>[#L<line>]`."""
    _validate_ref_parts(machine, path, line)
    encoded = urllib.parse.quote(path, safe="/")
    suffix = f"#L{line}" if line is not None else ""
    return f"{dashboard_url.rstrip('/')}/#file={machine}:{encoded}{suffix}"


def parse_file_hash(fragment: str) -> tuple[str, str, int | None] | None:
    """Parse `#file=<machine>:<encoded-path>[#L<line>]` (with or without leading `#`)."""
    if not isinstance(fragment, str) or not fragment or "\0" in fragment or "\r" in fragment or "\n" in fragment:
        return None
    s = fragment[1:] if fragment.startswith("#") else fragment
    if not s.startswith("file="):
        return None
    body = s[len("file="):]
    machine, sep, rest = body.partition(":")
    if not sep or not MACHINE_RE.fullmatch(machine):
        return None
    raw_path, has_hash, frag = rest.partition("#")
    line: int | None = None
    if has_hash:
        m = _LINE_FRAG_RE.fullmatch(frag)
        if not m:
            return None
        line = int(m.group(1))
    path = urllib.parse.unquote(raw_path)
    if not path.startswith("/") or path.startswith("//") or "\0" in path or "\r" in path or "\n" in path:
        return None
    return machine, path, line


def dashboard_base_url(config: DasteamConfig) -> str:
    """Base URL of the dashboard: `[web] url` when configured, else derived from `[web] listen`."""
    configured = config.web.get("url")
    if isinstance(configured, str) and configured.strip():
        return configured.strip().rstrip("/")
    from .tui.web import page_url, parse_listen

    listen = str(config.web.get("listen") or _DEFAULT_WEB_LISTEN)
    return page_url(*parse_listen(listen)).rstrip("/")


def _split_local_path_line(token: str) -> tuple[str, int | None] | None:
    if not token or "\0" in token or "\r" in token or "\n" in token:
        return None
    path, has_hash, frag = token.partition("#")
    if not path.startswith("/") or path.startswith("//") or path == "/" or path.endswith("/"):
        return None
    if has_hash:
        m = _LINE_FRAG_RE.fullmatch(frag)
        if not m:
            return None
        return path, int(m.group(1))
    return path, None


def _safe_is_file(path: str, is_file: Callable[[str], bool]) -> bool:
    try:
        return bool(is_file(path))
    except OSError:
        return False


def _stamp_candidate(
    raw: str, machine: str, is_file: Callable[[str], bool], *, peel_trailing: bool
) -> str | None:
    cand = raw
    trailing = ""
    while cand:
        parsed = _split_local_path_line(cand)
        if parsed is not None:
            path, line = parsed
            if _safe_is_file(path, is_file):
                return format_file_ref(machine, path, line) + trailing
        if not peel_trailing or cand[-1] not in _TRAILING_PUNCT:
            return None
        trailing = cand[-1] + trailing
        cand = cand[:-1]
    return None


def _stamp_inline(line: str, machine: str, is_file: Callable[[str], bool]) -> str:
    def _replace(m: re.Match[str]) -> str:
        if m.group("code") or m.group("url") or m.group("stamped"):
            return m.group(0)
        if m.group("mdlink"):
            target = m.group("mdtarget")
            if target.startswith("file:///") and not target.startswith("file:////"):
                stamped = _stamp_candidate(target[len("file://"):], machine, is_file, peel_trailing=False)
            elif target.startswith("/") and not target.startswith("//"):
                stamped = _stamp_candidate(target, machine, is_file, peel_trailing=False)
            else:
                return m.group(0)
            return f"{m.group('mdprefix')}{stamped})" if stamped is not None else m.group(0)
        if m.group("fileurl"):
            stamped = _stamp_candidate(m.group("fileurl")[len("file://"):], machine, is_file, peel_trailing=True)
            return stamped if stamped is not None else m.group(0)
        stamped = _stamp_candidate(m.group("bare"), machine, is_file, peel_trailing=True)
        return stamped if stamped is not None else m.group(0)

    return _STAMP_INLINE_RE.sub(_replace, line)


def stamp_local_paths(
    text: str, machine: str, *, is_file: Callable[[str], bool] = os.path.isfile
) -> str:
    """Stamp existing local absolute file paths in `text` with `<machine>:` (outside code blocks/spans)."""
    if not text or not isinstance(machine, str) or not MACHINE_RE.fullmatch(machine):
        return text
    out: list[str] = []
    fence_char = ""
    fence_len = 0
    for line in text.splitlines(keepends=True):
        stripped = line.rstrip("\r\n")
        if fence_char:
            out.append(line)
            m_close = _FENCE_CLOSE_RE.match(stripped)
            if m_close and m_close.group(1)[0] == fence_char and len(m_close.group(1)) >= fence_len:
                fence_char = ""
                fence_len = 0
            continue
        m_open = _FENCE_OPEN_RE.match(stripped)
        if m_open:
            marker, info = m_open.group(1), m_open.group(2)
            if marker[0] == "~" or "`" not in info:
                fence_char = marker[0]
                fence_len = len(marker)
                out.append(line)
                continue
        out.append(_stamp_inline(line, machine, is_file))
    return "".join(out)


def _trim_ref_trailing(raw: str) -> tuple[str, str]:
    cand = raw
    trailing = ""
    while cand and cand[-1] in _TRAILING_PUNCT:
        ch = cand[-1]
        if ch == ")" and cand.count("(") >= cand.count(")"):
            break
        if ch == "]" and cand.count("[") >= cand.count("]"):
            break
        if ch == "}" and cand.count("{") >= cand.count("}"):
            break
        trailing = ch + trailing
        cand = cand[:-1]
    return cand, trailing


def _linkify_plain_chunk(chunk: str, dashboard_url: str) -> str:
    def _replace(m: re.Match[str]) -> str:
        if m.group("url"):
            return m.group(0)
        cand, trailing = _trim_ref_trailing(m.group("ref"))
        parsed = parse_file_ref(cand)
        if parsed is None:
            return m.group(0)
        machine, path, line = parsed
        url = format_file_url(dashboard_url, machine, path, line)
        return f"\033]8;;{url}\033\\{cand}\033]8;;\033\\{trailing}"

    return _TERM_REF_RE.sub(_replace, chunk)


def linkify_terminal_refs(text: str, dashboard_url: str, *, enabled: bool) -> str:
    """Wrap `<machine>:/abs/path[#L<n>]` tokens as OSC 8 dashboard hyperlinks when `enabled` is True."""
    if not enabled or not text or not isinstance(dashboard_url, str) or not dashboard_url.strip():
        return text
    parts = _OSC8_OR_CSI_RE.split(text)
    for i in range(0, len(parts), 2):
        if parts[i]:
            parts[i] = _linkify_plain_chunk(parts[i], dashboard_url)
    return "".join(parts)


__all__ = [
    "HOST_NAME_ENV",
    "MACHINE_RE",
    "dashboard_base_url",
    "format_file_ref",
    "format_file_url",
    "link_host",
    "linkify_terminal_refs",
    "machine_name",
    "parse_file_hash",
    "parse_file_ref",
    "stamp_local_paths",
]
