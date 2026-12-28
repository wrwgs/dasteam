# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""List prices: what a model request would cost at its vendor's published API price.

An equivalent cost, to compare models by; not a bill (a subscription is not charged by it). Prices are
US dollars per million tokens, at the standard tier. A built-in row is for that model id alone, with or
without a date, an effort or the CLI's spelling of it (`Gemini 4 Neon (Medium)`), so that a new version
has no price until it has a row. `[prices."<model>"]` in the config (`input`, `cached`, `cache_write`,
`output`) wins over them; as in `[levels]`, its model is matched as a substring, the longest first.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from typing import Any, Mapping, Sequence

from .levels import EFFORTS


@dataclass(frozen=True)
class Price:
    input: float
    cached: float
    output: float
    write: float  # into the cache, for the vendor's shorter time
    write_1h: float
    # The price of a request whose whole prompt is over `long_above` tokens.
    long_above: int | None = None
    long: Price | None = None

    def dollars(self, tokens: Sequence[int], *, long: bool = False) -> float:
        """The cost of `[new input, read from the cache, written to it, written for 1 h, output]`."""
        p = self.long if long and self.long else self
        return sum(n * rate for n, rate in zip(tokens, (p.input, p.cached, p.write, p.write_1h, p.output), strict=True)) / 1e6


def _claude(input: float, cached: float, output: float) -> Price:
    """Anthropic: a cache write costs 1.25 times the input for 5 minutes, twice for an hour."""
    return Price(input, cached, output, 1.25 * input, 2 * input)


def _openai(input: float, cached: float, output: float) -> Price:
    """OpenAI: a cache write costs 1.25 times the input for 30 minutes. A request over 272,000 input
    tokens costs twice as much, its output 1.5 times."""
    p = Price(input, cached, output, 1.25 * input, 1.25 * input)
    return replace(p, long_above=272_000, long=Price(2 * input, 2 * cached, 1.5 * output, 2.5 * input, 2.5 * input))


def _gemini(input: float, cached: float, output: float) -> Price:
    """Google: a cache write costs what input does (1.25 times from 2027-01-12 on Gemini 4; agy does not
    report writes)."""
    return Price(input, cached, output, input, input)


PRICES: dict[str, Price] = {
    # Every row of this block: https://platform.claude.com/docs/en/about-claude/pricing, "Model pricing",
    # read 2026-12-27.
    "claude-fable-5-2": _claude(8, 0.20, 40),
    "claude-fable-5-1": _claude(10, 0.25, 50),
    "claude-fable-5": _claude(10, 1, 50),
    "claude-opus-5-6": _claude(4, 0.20, 20),
    "claude-opus-5-5": _claude(4, 0.20, 20),
    "claude-opus-5": _claude(5, 0.50, 25),
    "claude-opus-4-8": _claude(5, 0.50, 25),
    "claude-opus-4-7": _claude(5, 0.50, 25),
    "claude-opus-4-6": _claude(5, 0.50, 25),
    "claude-sonnet-5-6": _claude(2, 0.10, 10),
    "claude-sonnet-5-5": _claude(2, 0.10, 10),
    "claude-sonnet-5": _claude(2, 0.20, 10),
    "claude-sonnet-4-6": _claude(3, 0.30, 15),
    "claude-haiku-5-5": replace(_claude(0.10, 0.01, 0.50), long_above=100_000, long=_claude(0.50, 0.05, 2.50)),
    "claude-haiku-4-5": _claude(1, 0.10, 5),
    # Every row of this block: the same page, "Fast mode pricing" (the cache multipliers apply on top),
    # read 2026-12-27. `-fast` is this program's mark of a reply in fast mode.
    "claude-fable-5-2-fast": _claude(16, 0.40, 80),
    "claude-opus-5-6-fast": _claude(8, 0.40, 40),
    "claude-opus-5-5-fast": _claude(8, 0.40, 40),
    "claude-opus-5-fast": _claude(10, 1, 50),
    # Every row of this block: https://developers.openai.com/api/docs/pricing, standard tier, text tokens,
    # read 2026-12-27.
    "gpt-6.3-astra": _openai(8, 0.40, 40),
    "gpt-6.2-astra": _openai(8, 0.40, 40),
    "gpt-6-astra": _openai(10, 1, 50),
    "gpt-6.2-sol": _openai(2, 0.10, 10),
    "gpt-6.1-sol": _openai(2, 0.10, 10),
    "gpt-6-sol": _openai(2, 0.20, 10),
    "gpt-6.1-terra": _openai(1, 0.05, 5),
    "gpt-6-luna": _openai(0.10, 0.01, 0.50),
    "gpt-5.6-sol": _openai(5, 0.50, 30),
    "gpt-5.6-terra": _openai(2, 0.20, 12),
    "gpt-5.6-luna": _openai(0.20, 0.02, 1.20),
    # Every row of this block: https://aistudio.google.com/docs/pricing, paid tier, standard, read
    # 2026-12-27.
    "gemini-4-carbon": _gemini(4, 0.20, 20),
    "gemini-4-neon": _gemini(3, 0.15, 15),
    "gemini-helium": _gemini(1.50, 0.075, 7.50),
    "gemini-4-hydrogen": _gemini(1.50, 0.075, 7.50),
}

_SUFFIX_RE = re.compile(r"(?:-\d{8})?(?:-(?:" + "|".join(EFFORTS) + r"))?$")
_KEYS = ("input", "cached", "cache_write", "output")


def _model_id(model: str) -> str:
    """`Gemini 4 Neon (Medium)` -> `gemini-4-neon`; a date or an effort at the end goes."""
    name = re.sub(r"\s+", "-", re.sub(r"[()]", " ", model.lower()).strip())
    return _SUFFIX_RE.sub("", name)


@dataclass(frozen=True)
class PriceTable:
    configured: tuple[tuple[str, Price], ...] = ()  # (model substring in lower case, price), longest first

    @classmethod
    def from_config(cls, raw: Any) -> PriceTable:
        """The built-in prices with those of `[prices."<model>"]`. An incomplete or invalid price is
        refused, since a guess would show as a cost; `cache_write` alone may be missing (it is then
        the input's price), and is that of every write."""
        if raw is None:
            return cls()
        if not isinstance(raw, Mapping):
            raise ValueError('[prices]: expected tables, e.g. [prices."gpt-6-sol"]')
        rows = []
        for model, row in raw.items():
            where = f'[prices."{model}"]'
            if not isinstance(row, Mapping) or not model or set(row) - set(_KEYS) or not {"input", "cached", "output"} <= set(row):
                raise ValueError(f"{where}: expected input, cached and output, and optionally cache_write (dollars per million tokens)")
            if not all(type(v) in (int, float) and 0 <= v < float("inf") for v in row.values()):
                raise ValueError(f"{where}: a price is a number of dollars per million tokens")
            write = float(row.get("cache_write", row["input"]))
            rows.append((str(model).lower(), Price(float(row["input"]), float(row["cached"]), float(row["output"]), write, write)))
        return cls(tuple(sorted(rows, key=lambda r: -len(r[0]))))

    def price_of(self, model: str | None) -> Price | None:
        """The list price of `model`, or None: it is not known."""
        if not model:
            return None
        name = model.lower()
        return next((p for sub, p in self.configured if sub in name), None) or PRICES.get(_model_id(model))

    def is_long(self, model: str | None, prompt: int) -> bool:
        """Whether a request with a prompt of `prompt` tokens, cached ones included, has `model`'s
        higher price."""
        p = self.price_of(model)
        return p is not None and p.long_above is not None and prompt > p.long_above
