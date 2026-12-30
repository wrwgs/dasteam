# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Sub-agent offers: what models (and how many at once) a member may run.

Offers are stored on `managed_members` as a JSON object mapping lower-cased model
names/substrings to positive integer counts (e.g. `{"opus": 2, "sonnet": 3}`).
A SQL NULL (`None` in Python) means no offers have been recorded for the member
(manual `--free` declarations continue to apply and the sub-agent guard does not
restrict by model). An empty object `{}` means offers were explicitly cleared
(no sub-agents may run).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

from .levels import LevelTable
from .util import UsageError

OFFERS_FORM = "e.g. opus=2,sonnet=3 (0 or none: no sub-agents)"
_MODEL_KEY_RE = re.compile(r"^[A-Za-z0-9._@/-]+$")
_OFFER_ITEM_RE = re.compile(r"^\s*([A-Za-z0-9._@/-]+)\s*=\s*(\d+)\s*$")


def parse_offers(text: str) -> dict[str, int]:
    """Parse `opus=2,sonnet=3` into `{"opus": 2, "sonnet": 3}`. `0` or `none` -> `{}`."""
    s = str(text or "").strip()
    if not s or s.lower() in ("0", "none"):
        return {}
    out: dict[str, int] = {}
    for part in s.split(","):
        m = _OFFER_ITEM_RE.fullmatch(part)
        if not m:
            raise UsageError(f"invalid sub-agent allowance {s!r}: expected model=count pairs, {OFFERS_FORM}")
        key = m.group(1).strip().lower()
        count = int(m.group(2))
        if count > 0:
            out[key] = out.get(key, 0) + count
    return out


def normalize_offers(raw: Mapping[Any, Any] | str | None) -> dict[str, int] | None:
    """Normalize an offers value to `dict[str, int]` (positive counts only), or `None` if unset."""
    if raw is None:
        return None
    if isinstance(raw, str):
        s = raw.strip()
        if s.startswith("{"):
            try:
                parsed = json.loads(s)
            except ValueError as e:
                raise UsageError(f"invalid sub-agent allowance JSON: {e}") from None
            return normalize_offers(parsed)
        return parse_offers(s)
    if not isinstance(raw, Mapping):
        raise UsageError(f"a sub-agent allowance is a model->count mapping or string: {OFFERS_FORM}")
    out: dict[str, int] = {}
    for k, v in raw.items():
        key = str(k or "").strip().lower()
        if not key or not _MODEL_KEY_RE.fullmatch(key):
            raise UsageError(f"invalid sub-agent model {k!r}: {OFFERS_FORM}")
        if isinstance(v, bool) or not isinstance(v, int):
            try:
                if isinstance(v, bool):
                    raise ValueError("bool")
                count = int(v)
            except (TypeError, ValueError):
                raise UsageError(f"invalid sub-agent count {v!r} for {key!r}: expected non-negative integer") from None
        else:
            count = v
        if count < 0:
            raise UsageError(f"sub-agent count for {key!r} must be 0 or more, not {count}")
        if count > 0:
            out[key] = out.get(key, 0) + count
    return out


def format_offers(offers: Mapping[str, int] | None) -> str:
    """Format offers as `opus=2, sonnet=3` (alphabetical), `none` for `{}`, `""` for `None`."""
    if offers is None:
        return ""
    norm = normalize_offers(offers) or {}
    if not norm:
        return "none"
    return ", ".join(f"{k}={norm[k]}" for k in sorted(norm))


def allowance_text(offers: Mapping[str, int] | None) -> str:
    """The allowance as a member reads it: `opus=2, sonnet=3`, `no sub-agents` for `{}`, `""` for `None`."""
    return "no sub-agents" if offers is not None and not normalize_offers(offers) else format_offers(offers)


def allowance_line(offers: Mapping[str, int] | None) -> str:
    """The line that ends a managed member's prompts; `""` when no allowance is recorded."""
    return "" if offers is None else f"Sub-agent allowance: {allowance_text(offers)} (query: `msg offers`)."


def offers_json(offers: Mapping[str, int] | None) -> str | None:
    """Serialize offers for SQLite storage (`None` -> SQL NULL)."""
    norm = normalize_offers(offers)
    if norm is None:
        return None
    return json.dumps(norm, sort_keys=True)


def load_offers(text: str | None) -> dict[str, int] | None:
    """Deserialize stored offers JSON back to `dict[str, int]`, or `None` when unset/invalid."""
    if text is None:
        return None
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    try:
        return normalize_offers(data)
    except UsageError:
        return None


def offers_by(history: str | None) -> str | None:
    """Who made the last change in a stored `offers_history`; None for whoever added the member."""
    try:
        return json.loads(history or "[]")[-1].get("by")
    except (AttributeError, IndexError, TypeError, ValueError):
        return None


def find_offer_key(offers: Mapping[str, int], model: str | None) -> str | None:
    """Return the most specific offer key matching `model` (case-insensitive substring), else None."""
    name = str(model or "").strip().lower()
    if not name or not offers:
        return None
    matches = [k for k in offers if k.lower() in name]
    if not matches:
        return None
    return max(matches, key=len)


# A sub-agent that ended without leaving stays `active` in the store; without a sign of life for this long
# it no longer counts against its parent's allowance.
LIVE_SUBAGENT_S = 3600.0


def running_models(rows: Iterable[Mapping[str, Any]], now: float) -> list[str | None]:
    """The models of those of `rows` (`subagent_sessions`) heard from within LIVE_SUBAGENT_S."""
    return [r.get("model") for r in rows
            if r.get("heartbeat_at") is None or now - float(r["heartbeat_at"]) <= LIVE_SUBAGENT_S]


# What agy's launch tool takes as a model: an alias of its own, which names no model an allowance could match.
# Such a launch is checked against the number of sub-agents allowed in all.
AGY_MODEL_ALIASES = ("inherit", "flash_lite", "flash", "pro")


def check_alias_launch(offers: Mapping[str, int], running: int) -> str | None:
    """`check_offer_launch` for a launch that names no model: only the total counts."""
    total = sum(int(n) for n in offers.values())
    if running < total:
        return None
    return f"at the sub-agent allowance ({running}/{total} running; {format_offers(offers) or 'none allowed'})"


def count_running_by_offer(offers: Mapping[str, int], running_models: Iterable[str | None]) -> dict[str, int]:
    """Count running sub-agents matched to each offer key.

    When `offers` has a single entry, a running sub-agent with no recorded model counts against
    that entry so it cannot hide from the allowance.
    """
    used: dict[str, int] = {}
    sole_key = next(iter(offers)) if len(offers) == 1 else None
    for model in running_models:
        if sole_key is not None and not str(model or "").strip():
            used[sole_key] = used.get(sole_key, 0) + 1
            continue
        key = find_offer_key(offers, model)
        if key is not None:
            used[key] = used.get(key, 0) + 1
    return used


def computed_free_from_offers(
    table: LevelTable,
    offers: Mapping[str, int],
    running_models: Iterable[str | None],
) -> dict[int, int]:
    """Compute free slots by level from `offers` minus `running_models`.

    Each offered model's remaining slots (`max(0, offered - used)`) are mapped to a
    level via `table.level_of(model_key)`. Models with no level in the table are
    omitted from the level map; zero-count levels are omitted.
    """
    used = count_running_by_offer(offers, running_models)
    free: dict[int, int] = {}
    for key, cap in offers.items():
        rem = max(0, int(cap) - used.get(key, 0))
        if rem <= 0:
            continue
        lv = table.level_of(key)
        if lv is not None:
            free[lv] = free.get(lv, 0) + rem
    return free


def check_offer_launch(
    offers: Mapping[str, int] | None,
    model: str | None,
    running_models: Iterable[str | None],
) -> str | None:
    """Return a 1-line refusal reason if launching `model` violates `offers`, else None."""
    if offers is None:
        return None
    if not offers:
        return "no sub-agents are offered for this member"
    if not model or not str(model).strip():
        return f"sub-agent launch must specify a model (offered: {format_offers(offers)})"
    key = find_offer_key(offers, model)
    if key is None:
        return f"model {str(model).strip()!r} is not offered (offered: {format_offers(offers)})"
    running_list = list(running_models)
    used = count_running_by_offer(offers, running_list).get(key, 0)
    limit = int(offers[key])
    # With multiple offer entries, a running sub-agent with no recorded model might belong to any entry.
    unknown = sum(1 for m in running_list if not str(m or "").strip()) if len(offers) > 1 else 0
    if used + unknown >= limit:
        shown = used + unknown
        suffix = f", {unknown} model unknown" if unknown else ""
        return f"model {key!r} is at its offered limit ({shown}/{limit} running{suffix})"
    total = sum(int(n) for n in offers.values())
    if len(running_list) >= total:
        return f"at the sub-agent allowance ({len(running_list)}/{total} running; {format_offers(offers)})"
    return None


def has_recorded_offers(store: Any, agent: str | None) -> bool:
    """Whether `agent` has explicit `offers` recorded in `managed_members`."""
    if not agent or not hasattr(store, "member_offers"):
        return False
    info = store.member_offers(agent=agent)
    return bool(info and info.get("offers") is not None)


def format_offers_date(ts: float | None) -> str:
    """Format an offers timestamp as UTC `YYYY-MM-DD`, or `""` when missing."""
    if ts is None:
        return ""
    try:
        return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%d")
    except (TypeError, ValueError, OSError):
        return ""
