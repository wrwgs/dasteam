# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The private typical each past run would have been planned with: what the private spread scores
its peak against (`MemSpread`, `scheduler.History`).

The rule is that of `History.private_admission_profile`: the median of the last `WINDOW` private
peaks before it of the run's workload, where its memory is planned by that, and else of its command
(`History._memory_levels`: each with the peaks it must have), when that key has them and a run with an adjusted
mapped figure before it; else those of its family, when it has `FAMILY_LEAST` of them and such a figure;
else none, and the run is not scored. The median is floored at 0.25 GiB and rounded to 3 decimals,
as a planned typical is.

A history only adds runs at its end and drops them at its start. A typical is made when it is
asked and kept with the oldest run it was made from (`oldest`): it stands while that run is held.
Runs added later never enter it, and a key that did not qualify does not come to qualify by a drop.
So a drop costs the runs dropped and the typicals made from them, not the history.

Cost: a typical is two binary searches and a median of at most `WINDOW` values; `advance` is
O(runs added and dropped), plus moving the remaining entries of the lists that lost runs at their
front; the first question is one pass over the history. Memory: a position per run, and per private
peak and mapped figure one entry under each key it is filed under."""

from __future__ import annotations

import bisect
import math
import statistics
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Sequence

Row = dict[str, Any]
WINDOW = 20
FAMILY_LEAST = 3


@dataclass
class _Key:
    """What the held runs filed under one key add to later typicals, by their positions, ascending."""

    at: list[int] = field(default_factory=list)  # of each private peak
    peaks: list[float] = field(default_factory=list)  # its size, beside `at`
    mapped: list[int] = field(default_factory=list)  # of each run with an adjusted mapped figure

    def drop_before(self, first: int) -> None:
        k = bisect.bisect_left(self.at, first)
        del self.at[:k], self.peaks[:k]
        del self.mapped[:bisect.bisect_left(self.mapped, first)]

    def typical(self, at: int, least: int) -> tuple[float, int] | None:
        """The typical of a run at `at` from the runs before it here and the position of the oldest
        it was made from; None when the key does not qualify."""
        n, m = bisect.bisect_left(self.at, at), bisect.bisect_left(self.mapped, at)
        if not m or n < least:
            return None
        start = max(0, n - WINDOW)
        value = max(0.25, round(float(statistics.median(self.peaks[start:n])), 3))
        return value, min(self.at[start], self.mapped[m - 1])


class PrivateTypicals:
    """The private typicals of the runs of one history. `keys_of(row)`: the keys it is filed under;
    `levels_of(row)`: those its typical is made from, in the order they are asked, each with the
    private peaks it must have; `adds(row)`: its private peak, if it adds one, and whether it adds an
    adjusted mapped figure."""

    def __init__(self, keys_of: Callable[[Row], Sequence[str]],
                 levels_of: Callable[[Row], Sequence[tuple[str, int]]],
                 adds: Callable[[Row], tuple[float | None, bool]]) -> None:
        self._keys_of = keys_of
        self._levels_of = levels_of
        self._adds = adds
        self._exact: dict[str, _Key] = {}
        self._family: dict[str, _Key] = {}
        self._at: dict[int, int] = {}  # id(row) -> its position in the order recorded
        self._kept: dict[int, tuple[float | None, float]] = {}  # id(row) -> (typical, oldest)
        self.first = 0  # the position of the first run held
        self._next = 0  # the position of the next run added
        self.built = False

    def build(self, rows: Iterable[Row]) -> None:
        """Take the history's runs, once, at the first question."""
        self.built = True
        self._add(rows)

    def _filed(self, r: Row) -> list[tuple[dict[str, _Key], str]]:
        """Where `r` is filed: under its keys and its family."""
        return [*((self._exact, k) for k in self._keys_of(r)), (self._family, r["key_family"])]

    def _add(self, rows: Iterable[Row]) -> None:
        for r in rows:
            at, self._next = self._next, self._next + 1
            self._at[id(r)] = at
            peak, mapped = self._adds(r)
            if peak is None and not mapped:
                continue
            for by, k in self._filed(r):
                key = by.get(k)
                if key is None:
                    key = by[k] = _Key()
                if peak is not None:
                    key.at.append(at)
                    key.peaks.append(peak)
                if mapped:
                    key.mapped.append(at)

    def advance(self, dropped: Sequence[Row], added: Sequence[Row]) -> None:
        """The history dropped `dropped` at its start and added `added` at its end."""
        if not self.built:
            return
        self.first += len(dropped)
        for r in dropped:
            del self._at[id(r)]
            self._kept.pop(id(r), None)
            for by, k in self._filed(r):
                key = by.get(k)
                if key is not None:
                    key.drop_before(self.first)
                    if not key.at and not key.mapped:
                        del by[k]
        self._add(added)

    def _of(self, row: Row) -> tuple[float | None, float]:
        """The typical of `row` and the position of the oldest run it was made from."""
        at = self._at.get(id(row))
        if at is None:  # not a run held
            return None, math.inf
        got = self._kept.get(id(row))
        if got is None or got[1] < self.first:
            got = self._kept[id(row)] = self._make(row, at)
        return got

    def _make(self, row: Row, at: int) -> tuple[float | None, float]:
        for key, least in (*((self._exact.get(k), least) for k, least in self._levels_of(row)),
                           (self._family.get(row["key_family"]), FAMILY_LEAST)):
            got = None if key is None else key.typical(at, least)
            if got is not None:
                return got
        return None, math.inf

    def typical(self, row: Row) -> float | None:
        return self._of(row)[0]

    def oldest(self, row: Row) -> float:
        """The position of the oldest run the typical of `row` was made from: the typical stands
        while that is at least `first`."""
        return self._of(row)[1]
