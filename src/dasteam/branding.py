"""Canonical visual identity constants and terminal fallback helpers (`docs/branding.md`)."""

from __future__ import annotations

import locale
import os
import sys
from collections.abc import Mapping
from typing import Any

# Mathematical Bold Script "Das" + Mathematical Sans-Serif Bold "Team".
WORDMARK = "\U0001d4d3\U0001d4ea\U0001d4fc\U0001d5e7\U0001d5f2\U0001d5ee\U0001d5fa"  # 𝓓𝓪𝓼𝗧𝗲𝗮𝗺
BRAND_NAME = "DasTeam"
PLAIN_BRAND_ENV = "DASTEAM_PLAIN_BRAND"

_FALSY = frozenset({"", "0", "false", "no", "off"})


def _env_disables_wordmark(env: Mapping[str, str]) -> bool:
    """True when an environment switch or dumb terminal asks for ASCII fallback."""
    for key in (PLAIN_BRAND_ENV, "NO_UNICODE"):
        val = str(env.get(key) or "").strip().lower()
        if val not in _FALSY:
            return True
    return str(env.get("TERM") or "").strip().lower() == "dumb"


def _is_utf8_name(name: str | None) -> bool:
    norm = str(name or "").strip().lower().replace("-", "").replace("_", "")
    return "utf8" in norm


def _is_utf8_locale(env: Mapping[str, str]) -> bool:
    """True when the effective locale (LC_ALL > LC_CTYPE > LANG, else system default) is UTF-8."""
    for var in ("LC_ALL", "LC_CTYPE", "LANG"):
        val = env.get(var)
        if val:
            return _is_utf8_name(val)
    return _is_utf8_name(locale.getpreferredencoding(False))


def use_wordmark(
    stream: Any = None,
    *,
    plain: bool = False,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Whether `stream` should render `WORDMARK` instead of plain `BRAND_NAME`."""
    if plain:
        return False
    env_map = os.environ if env is None else env
    if _env_disables_wordmark(env_map):
        return False
    target = sys.stdout if stream is None else stream
    if not bool(getattr(target, "isatty", lambda: False)()):
        return False
    if not _is_utf8_name(getattr(target, "encoding", None)):
        return False
    return _is_utf8_locale(env_map)


def terminal_brand(
    stream: Any = None,
    *,
    plain: bool = False,
    env: Mapping[str, str] | None = None,
) -> str:
    """Return `WORDMARK` on a UTF-8 TTY unless plain fallback is requested, else `BRAND_NAME`."""
    return WORDMARK if use_wordmark(stream, plain=plain, env=env) else BRAND_NAME
