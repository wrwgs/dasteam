# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Two declared write sets overlap when a path of one is, or lies below, a path of the other
(`manifest.write_sets_overlap`), at a cost in the sum of their sizes."""

from __future__ import annotations

import random
import sys
import unittest
from typing import Any

from dasteam.queue.manifest import paths_overlap, write_sets_overlap


class TestWriteSets(unittest.TestCase):
    def test_it_is_the_comparison_of_every_pair(self) -> None:
        rng = random.Random(1)
        parts = ["a", "ab", "b", "a.b", "..", ".", ""]
        seen = {True: 0, False: 0}

        def path() -> str:
            return rng.choice(["/", "/", "/", "", "//"]) + "/".join(rng.choice(parts) for _ in range(rng.randrange(1, 5)))

        for _ in range(20000):
            a, b = ([path() for _ in range(rng.randrange(0, 4))] for _ in range(2))
            want = any(paths_overlap(x, y) for x in a for y in b)
            self.assertEqual(write_sets_overlap(a, b), want, (a, b))
            seen[want] += 1
        self.assertGreater(min(seen.values()), 2000, seen)

    def test_large_sets_cost_their_sum_not_their_product(self) -> None:
        n = 400
        a, b = ([f"/ws/{side}/pkg{i}/out" for i in range(n)] for side in ("left", "right"))
        calls = 0

        def count(_frame: Any, event: str, _arg: Any) -> None:
            nonlocal calls
            calls += event in ("call", "c_call")

        old = sys.getprofile()
        sys.setprofile(count)
        try:
            self.assertFalse(write_sets_overlap(a, b))
        finally:
            sys.setprofile(old)
        self.assertLess(calls, 50 * 2 * n)  # every pair: 160,000 comparisons
        self.assertTrue(write_sets_overlap(a, [*b, "/ws/left"]))
        self.assertTrue(write_sets_overlap([*a, "/ws/right/pkg7/out/x"], b))


if __name__ == "__main__":
    unittest.main()
