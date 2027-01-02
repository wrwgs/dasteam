# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Levels: what work a session can be given, from the model it runs on and its reasoning effort.

The table (`[levels]` in the config, else `DEFAULT_LEVELS`) is authoritative: each level lists
entries `model` or `model@effort`. An entry's model matches a session's model as whole parts of it
(`has_part`: `sol` is in `gpt-6.2-sol`, not in `solar-1`), case ignored; its effort, when it names one, must equal the session's. The most specific match
wins: an entry with an effort before one without, then the longer model name, then the
higher level. A session whose model no entry matches has the level it declared (`msg join
--level`), else none.

Free slots are declared by level (`--free L7=1,L6=2`, `0` when none is free) and stored as a
map level -> count without zero counts. A slot fits a task when its level is at least the task's.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Mapping

from .util import UsageError

EFFORTS = ("low", "medium", "high", "xhigh", "max")

# The table until the config sets one: models as examples, no effort-specific rows.
DEFAULT_LEVELS: dict[int, tuple[str, ...]] = {
    8: ("fable",),
    7: ("astra",),
    6: ("opus", "neon", "carbon"),
    5: ("kimi", "sol", "grok-4.7", "helium"),
    4: ("sonnet", "terra"),
}

_LEVEL_RE = re.compile(r"[Ll](\d{1,2})")
_FREE_ITEM_RE = re.compile(r"\s*[Ll](\d{1,2})\s*=\s*(\d+)\s*")
# An effort a model name carries (agy: `Gemini 4 Neon (Medium)`; also `...-high`).
_NAME_EFFORT_RE = re.compile(r"(?:\(\s*(" + "|".join(EFFORTS) + r")\s*\)|[-_ ](" + "|".join(EFFORTS) + r"))\s*$",
                             re.IGNORECASE)

FREE_FORM = "--free L6=1 (several: --free L7=1,L6=2; none free: --free 0)"


def level_name(level: int) -> str:
    return f"L{int(level)}"


def clean_effort(effort: Any) -> str | None:
    """A reasoning effort (EFFORTS, case ignored), else None."""
    e = str(effort or "").strip().lower()
    return e if e in EFFORTS else None


def has_part(model: str, short: str) -> bool:
    """Whether `short` is one or more whole consecutive parts of the name `model`, case ignored. The
    parts are what dashes, dots, slashes and any other character but letters and digits separate."""
    model, short = model.lower(), short.lower()
    at = model.find(short) if short else -1
    while at >= 0:
        end = at + len(short)
        if not (at and model[at - 1].isalnum() and short[0].isalnum()) and not (
                end < len(model) and model[end].isalnum() and short[-1].isalnum()):
            return True
        at = model.find(short, at + 1)
    return False


def effort_in_model(model: str | None) -> str | None:
    """The effort a model name carries at its end (`Gemini 4 Neon (Medium)` -> medium), else None."""
    m = _NAME_EFFORT_RE.search(model or "")
    return (m.group(1) or m.group(2)).lower() if m else None


@dataclass(frozen=True)
class LevelTable:
    # (level, model name or part of one in lower case, effort or None), as configured.
    entries: tuple[tuple[int, str, str | None], ...]

    @classmethod
    def from_config(cls, raw: Any) -> "LevelTable":
        """The table of a `[levels]` section (`L6 = ["opus", "opus@max"]`), else the default.
        An invalid level or effort is refused: the table is what the team works by."""
        if raw is None:
            raw = {level_name(k): list(v) for k, v in DEFAULT_LEVELS.items()}
        if not isinstance(raw, dict):
            raise ValueError("[levels]: expected a table of levels, e.g. L6 = [\"opus\"]")
        entries: list[tuple[int, str, str | None]] = []
        for key, models in raw.items():
            m = _LEVEL_RE.fullmatch(str(key).strip())
            if not m:
                raise ValueError(f"[levels]: {key!r} is no level (expected L<n>, e.g. L6)")
            if not isinstance(models, list):
                raise ValueError(f"[levels] {key}: expected a list of models, e.g. [\"opus\", \"opus@max\"]")
            for item in models:
                model, _, effort = str(item).strip().partition("@")
                if not model or (effort and clean_effort(effort) is None):
                    raise ValueError(f"[levels] {key}: {item!r} is not `model` or `model@effort` "
                                     f"(effort: {'|'.join(EFFORTS)})")
                entries.append((int(m.group(1)), model.lower(), clean_effort(effort)))
        return cls(tuple(entries))

    def levels(self) -> list[int]:
        """The levels the table defines, highest first."""
        return sorted({lv for lv, _, _ in self.entries}, reverse=True)

    def level_of(self, model: str | None, effort: str | None = None) -> int | None:
        """The level of `model` at `effort` (see the module docstring), else None."""
        name = (model or "").lower()
        if not name:
            return None
        effort = clean_effort(effort) or effort_in_model(model)
        best: tuple[bool, int, int] | None = None
        for lv, sub, eff in self.entries:
            if has_part(name, sub) and (eff is None or eff == effort):
                rank = (eff is not None, len(sub), lv)
                best = rank if best is None or rank > best else best
        return best[2] if best else None

    def parse_level(self, text: str) -> int:
        """`L6` (case ignored) -> 6, a level of the table; else a UsageError naming the levels."""
        m = _LEVEL_RE.fullmatch(str(text or "").strip())
        if not m or int(m.group(1)) not in self.levels():
            raise UsageError(f"{text!r} is no level: the levels are {', '.join(map(level_name, self.levels()))}")
        return int(m.group(1))

    def parse_free(self, text: str) -> dict[int, int]:
        """`--free L7=1,L6=2` -> {7: 1, 6: 2}; `0` -> {} (none free). A plain number other than 0
        is refused with the form shown, as is a level the table does not define."""
        s = str(text or "").strip()
        if s == "0":
            return {}
        if s.isdigit():
            raise UsageError(f"--free takes levels, not a plain number: {FREE_FORM}")
        out: dict[int, int] = {}
        for part in s.split(","):
            m = _FREE_ITEM_RE.fullmatch(part)
            if not m:
                raise UsageError(f"--free {s!r}: expected levels, {FREE_FORM}")
            lv = self.parse_level("L" + m.group(1))
            out[lv] = out.get(lv, 0) + int(m.group(2))
        return normalize_free(out)


def normalize_free(free: Mapping[Any, Any] | None) -> dict[int, int]:
    """Free slots as level -> count without zero counts; keys may be `6`, `"6"` or `"L6"` (as JSON
    carries them). A negative count is refused."""
    out: dict[int, int] = {}
    for k, v in (free or {}).items():
        ks = str(k).strip()
        m = _LEVEL_RE.fullmatch(ks)
        lv = int(m.group(1)) if m else int(ks)
        n = int(v)
        if n < 0:
            raise UsageError("--free counts free slots: 0 or more at each level")
        if n:
            out[lv] = out.get(lv, 0) + n
    return out


def format_free(free: Mapping[Any, Any] | None) -> str:
    """`L7=1,L6=2`, highest level first, zero levels dropped; `0` when none is free."""
    f = normalize_free(free)
    return ",".join(f"{level_name(lv)}={f[lv]}" for lv in sorted(f, reverse=True)) or "0"


def free_json(free: Mapping[Any, Any] | None) -> str:
    """The stored form of free slots: a JSON object with string keys (`{}` when none)."""
    f = normalize_free(free)
    return json.dumps({str(lv): f[lv] for lv in sorted(f, reverse=True)})


def load_free(text: str | None) -> dict[int, int]:
    """The stored form back (`free_json`); {} for none."""
    if not text:
        return {}
    try:
        return normalize_free(json.loads(text))
    except (ValueError, TypeError, UsageError):
        return {}


def fits(slot_level: int, task_level: int | None) -> bool:
    """Whether a free slot at `slot_level` can take a task of `task_level` (None: any slot)."""
    return task_level is None or slot_level >= task_level


def model_label(model: str | None, effort: str | None, level: int | None) -> str:
    """`claude-opus-5-5@high L6`: the model, its effort when known, its level when it has one."""
    s = (model or "?") + (f"@{effort}" if effort else "")
    return s + (f" {level_name(level)}" if level is not None else "")


def session_level(table: LevelTable, session: Mapping[str, Any]) -> int | None:
    """A session's level: the table's for its model and effort (`LevelTable.level_of`), else the
    level it declared (`msg join --level`), else None."""
    level = table.level_of(session.get("model"), session.get("effort"))
    return level if level is not None else (int(session["level"]) if session.get("level") is not None else None)


def level_fields(table: LevelTable, session: Mapping[str, Any]) -> dict[str, Any]:
    """A roster row's `effort` (recorded, else the one its model name carries), `level`
    (`session_level`) and `model_label` (`claude-opus-5-5@high L6`; None without model or level)."""
    effort = clean_effort(session.get("effort")) or effort_in_model(session.get("model"))
    level = session_level(table, session)
    label = model_label(session.get("model"), effort, level) if session.get("model") or level is not None else None
    return {"effort": effort, "level": level, "model_label": label}
