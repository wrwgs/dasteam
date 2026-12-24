# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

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


def config_forces_plain(config: Any = None, env: Mapping[str, str] | None = None) -> bool:
    """True when `DASTEAM_PLAIN_BRAND` (when non-empty) or `config.plain_brand` asks for plain ASCII.

    An explicit non-empty `DASTEAM_PLAIN_BRAND` takes precedence over `config.plain_brand` so a
    caller can temporarily override the config file (`DASTEAM_PLAIN_BRAND=0` or `=1`).
    """
    env_map = os.environ if env is None else env
    raw_env = str(env_map.get(PLAIN_BRAND_ENV) or "").strip().lower()
    if raw_env:
        return raw_env not in _FALSY
    return bool(getattr(config, "plain_brand", False))


def _env_disables_wordmark(env: Mapping[str, str], *, config: Any = None) -> bool:
    """True when config, an environment switch, or a dumb terminal asks for ASCII fallback."""
    if config_forces_plain(config, env):
        return True
    no_unicode = str(env.get("NO_UNICODE") or "").strip().lower()
    if no_unicode not in _FALSY:
        return True
    return str(env.get("TERM") or "").strip().lower() == "dumb"


def _is_utf8_name(name: str | None) -> bool:
    norm = str(name or "").strip().lower().replace("-", "").replace("_", "")
    return "utf8" in norm


def _is_utf8_locale(env: Mapping[str, str]) -> bool:
    """True when the effective locale (LC_ALL > LC_CTYPE > LANG, else system default) is UTF-8."""
    for var in ("LC_ALL", "LC_CTYPE", "LANG"):
        val = str(env.get(var) or "").strip()
        if val:
            return _is_utf8_name(val)
    return _is_utf8_name(locale.getpreferredencoding(False))


def use_wordmark(
    stream: Any = None,
    *,
    plain: bool = False,
    config: Any = None,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Whether `stream` should render `WORDMARK` instead of plain `BRAND_NAME`."""
    if plain:
        return False
    env_map = os.environ if env is None else env
    if _env_disables_wordmark(env_map, config=config):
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
    config: Any = None,
    env: Mapping[str, str] | None = None,
) -> str:
    """Return `WORDMARK` on a UTF-8 TTY unless plain fallback is requested, else `BRAND_NAME`."""
    return WORDMARK if use_wordmark(stream, plain=plain, config=config, env=env) else BRAND_NAME
