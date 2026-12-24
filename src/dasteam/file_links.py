"""Shared cross-machine file-link formatting, parsing, and dashboard URL helpers."""

from __future__ import annotations

import re
import urllib.parse
from typing import TYPE_CHECKING

from .util import host_name

if TYPE_CHECKING:
    from .config import DasteamConfig

MACHINE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_LINE_FRAG_RE = re.compile(r"^L([1-9][0-9]*)$")
_DEFAULT_WEB_LISTEN = "127.0.0.1:8765"


def machine_name(config: DasteamConfig) -> str:
    """This machine's canonical link name (`[machine] name`, else `host_name()`)."""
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


__all__ = [
    "MACHINE_RE",
    "dashboard_base_url",
    "format_file_ref",
    "format_file_url",
    "machine_name",
    "parse_file_hash",
    "parse_file_ref",
]
