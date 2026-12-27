# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The memory spread per command (`queue/mem_spread.py`, `History.mem_reservation_gib`): a memory
kill widens its command's reservation, not its typical peak."""

from __future__ import annotations

import math
import random
import unittest
from unittest import mock

from dasteam.config import QueueConfig, _merge_queue_cfg
from dasteam.queue import mem_spread
from dasteam.queue.calibration import Calibrator
from dasteam.queue.predictor import ModelPredictor
from dasteam.queue.scheduler import MEMORY_KILL_EXIT, History

SPEC_C = {"key_exact": "p|tool c", "key_family": "p|tool", "expected_s": 30.0, "cores": 1}
# A roll of the model: memory, memory high, CPU, CPU high, remaining s, remaining high s, peak, peak high.
ROLL = (3.0, 4.4, 1.0, 1.0, 30.0, 30.0, 4.0, 4.4)


class Unbounded:
    """The weights of a model with no trained range: every output is an answer."""

    def answered(self, outputs: object) -> tuple[bool, ...]:
        return (True,) * 8


def _row(i: int, key: str, fam: str, peak: float, typ: float | None, censored: bool = False) -> dict:
    return {"id": i, "queue_name": "q", "key_exact": key, "key_family": fam, "anon_gib": peak, "mean_gib": None,
            "mean_cores": 1.0, "wall_s": 10.0, "exit_code": MEMORY_KILL_EXIT if censored else 0,
            "recorded_at": 1000.0 + i, "typ_gib": typ, "censored": 1 if censored else 0}


def _background(rng: random.Random, start: int = 0) -> list[dict]:
    """100 runs of 10 other commands in 10 other families, near their planned typical."""
    return [_row(start + i, f"o{i % 10}|run x", f"o{i % 10}|run", 2.0 * math.exp(rng.gauss(0.0, 0.05)), 2.0)
            for i in range(100)]


def _command(rng: random.Random, key: str, fam: str, n: int, start: int, typ: float = 4.0) -> list[dict]:
    return [_row(start + i, key, fam, typ * math.exp(rng.gauss(0.0, 0.05)), typ) for i in range(n)]


def _uncapped(h: History, key: str, fam: str) -> float:
    """The bound `h` gives `key` without the cap of its family's bound (`mem_spread.key_bound`,
    which `tests/test_key_bound.py` covers): a kill ends a family's bound in a window this short, and
    with it the cap of every command of the family, which is not the shrinkage this test measures."""
    typ = h.mem_profile_gib(key, fam)[0]
    f = h.mem_spread(key, fam)
    assert f is not None
    return max(typ, min(mem_spread.reservation_gib(typ, f._replace(cap_gib=None), h.spread.alpha), h.mem_cap_gib(key, fam)))


def _spread_only(h: History, key: str, fam: str, typ: float) -> float:
    """The reservation `h` gives a run of `key` planned at `typ` without the command's floor."""
    f = h.mem_spread(key, fam)
    assert f is not None
    spread = mem_spread.reservation_gib(typ, f._replace(floor_gib=None), h.spread.alpha)
    return max(typ, min(spread, h.mem_cap_gib(key, fam)))


class TestKillWidensTheBound(unittest.TestCase):
    def setUp(self) -> None:
        rng = random.Random(7)
        self.base = _background(rng) + _command(rng, "p|tool c", "p|tool", 40, 1000) \
            + _command(rng, "p|tool d", "p|tool", 40, 2000)
        self.kill = _row(9000, "p|tool c", "p|tool", 9.0, 4.0, censored=True)

    def _model(self, history: History):
        return ModelPredictor(Unbounded(), history, Calibrator(), 0.0).from_roll(ROLL, SPEC_C)  # type: ignore[arg-type]

    def test_a_kill_widens_its_commands_bound_and_leaves_its_typical(self) -> None:
        before, after = History(self.base), History([*self.base, self.kill])
        typ0, bound0, _ = before.mem_profile_gib("p|tool c", "p|tool")
        typ1, bound1, _ = after.mem_profile_gib("p|tool c", "p|tool")
        self.assertEqual(typ1, typ0)
        # The t fit takes one kill among 40 tight runs as a tail event: it widens the spread, by
        # less than the normal would (here 4.74 -> 4.78 GiB; the normal: 4.46 -> 5.53); the floor
        # of 41 runs is their largest size, the kill's 9 GiB (`TestFloor`).
        self.assertGreater(bound1, bound0)
        self.assertEqual(bound1, 9.0)
        # the model predictor plans with the same spread on its own typical
        m0, m1 = self._model(before), self._model(after)
        self.assertEqual((m0.typical_gib, m1.typical_gib), (4.0, 4.0))
        self.assertGreater(m1.bound_gib, m0.bound_gib)
        # each further kill widens the spread further
        spreads = [_spread_only(History([*self.base, *[_row(9000 + i, "p|tool c", "p|tool", 9.0, 4.0, censored=True)
                                                       for i in range(k)]]), "p|tool c", "p|tool", 4.0) for k in (1, 2, 5)]
        self.assertEqual(spreads, sorted(set(spreads)))

    def test_many_kills_do_not_move_the_typical(self) -> None:
        kills = [_row(9000 + i, "p|tool c", "p|tool", 8.0, 4.0, censored=True) for i in range(40)]
        before, after = History(self.base), History([*self.base, *kills])
        self.assertEqual(after.mem_profile_gib("p|tool c", "p|tool")[0], before.mem_profile_gib("p|tool c", "p|tool")[0])
        self.assertGreater(after.mem_profile_gib("p|tool c", "p|tool")[1], 8.0)

    def test_b_an_unkilled_command_keeps_its_bound_up_to_the_shrinkage(self) -> None:
        before, after = History(self.base), History([*self.base, self.kill])
        # another family: only through the global fit, which the family is shrunk to by N0 runs
        o0, o1 = before.mem_profile_gib("o3|run x", "o3|run")[1], after.mem_profile_gib("o3|run x", "o3|run")[1]
        self.assertLess(abs(o1 - o0) / o0, 0.002)
        # the same family: through the family's fit, which the command is shrunk to by N0 of its
        # 40 + N0 runs; the killed command itself moves by more than 10 %
        d0, d1 = _uncapped(before, "p|tool d", "p|tool"), _uncapped(after, "p|tool d", "p|tool")
        self.assertGreaterEqual(d1, d0)
        self.assertLess((d1 - d0) / d0, 0.02)
        self.assertEqual(before.mem_profile_gib("p|tool d", "p|tool")[0], after.mem_profile_gib("p|tool d", "p|tool")[0])


class TestFloor(unittest.TestCase):
    """The per-command floor (`mem_spread.floor_gib`): the reservation is at least the smallest size
    that at most `floor(alpha * n)` of the command's last `W_CMD` runs went above."""

    def _hist(self, n_runs: int, extra: list[dict], seed: int = 7) -> History:
        rng = random.Random(seed)
        return History(_background(rng) + _command(rng, "p|tool c", "p|tool", n_runs, 1000) + extra)

    @staticmethod
    def _kills(n: int, size: float, start: int = 9000) -> list[dict]:
        return [_row(start + i, "p|tool c", "p|tool", size, 4.0, censored=True) for i in range(n)]

    def test_a_five_kills_in_45_runs_lift_the_reservation_to_their_size(self) -> None:
        h = self._hist(40, self._kills(5, 9.0))
        # the spread alone puts the 5 kills into its tail: 4.87 GiB
        self.assertLess(_spread_only(h, "p|tool c", "p|tool", 4.0), 5.0)
        self.assertGreaterEqual(h.mem_reservation_gib("p|tool c", "p|tool", 4.0), 9.0)
        self.assertGreaterEqual(h.mem_profile_gib("p|tool c", "p|tool")[1], 9.0)

    def test_b_a_command_without_kills_keeps_its_spread_reservation(self) -> None:
        """This pins the case of `W_CMD` (50) runs of a tight distribution: the floor (the second
        largest of the 50) lets 1 run above it and is below the reservation without the floor (at
        50 clean runs the order-statistic bound, the largest size), which stands unchanged; with 40
        runs the floor is their largest, below the t's reservation too."""
        for n in (mem_spread.W_CMD, 40):
            h = self._hist(n, [])
            f = h.mem_spread("p|tool c", "p|tool")
            assert f is not None and f.floor_gib is not None
            sizes = [r["anon_gib"] for r in h._by_exact["p|tool c"]]
            self.assertLessEqual(sum(s > f.floor_gib for s in sizes), math.floor(0.02 * n))
            spread = _spread_only(h, "p|tool c", "p|tool", 4.0)
            self.assertLess(f.floor_gib, spread)
            self.assertEqual(h.mem_reservation_gib("p|tool c", "p|tool", 4.0), spread)

    def test_c_one_kill_in_50_runs_does_not_lift_it(self) -> None:
        h = self._hist(49, self._kills(1, 9.0))
        f = h.mem_spread("p|tool c", "p|tool")
        assert f is not None
        self.assertLess(f.floor_gib, 5.0)  # the largest of the 49 runs that finished
        res = h.mem_reservation_gib("p|tool c", "p|tool", 4.0)
        self.assertEqual(res, _spread_only(h, "p|tool c", "p|tool", 4.0))
        self.assertLess(res, 9.0)

    def test_d_edges_of_the_rank(self) -> None:
        floor = mem_spread.floor_gib
        self.assertIsNone(floor([], 0.02))
        sizes = [float(i) for i in range(1, 101)]
        self.assertEqual(floor(sizes[:49], 0.02), 49.0)  # n < 1/alpha: the largest
        self.assertEqual(floor(sizes[:50], 0.02), 49.0)  # n = 50: one may be above, the second largest
        self.assertEqual(floor(sizes, 0.02), 98.0)  # n = 100: two may be above
        self.assertEqual(floor([3.0] * 48 + [5.0, 5.0], 0.02), 5.0)  # a tie at the top: none is above 5
        self.assertEqual(floor([1.0] * 71 + [2.0] * 29, 0.29), 1.0)  # 0.29 * 100 is 29 runs, not 28
        # through the history: a peak of 9 GiB (not a kill) among 49 runs is the floor; at the
        # 50th run it may be the one run above the floor (the reservation stays at 9 GiB: at 50
        # clean runs the order-statistic bound is the largest size, `TestRankSize`)
        h49 = self._hist(48, [_row(9000, "p|tool c", "p|tool", 9.0, 4.0)])
        self.assertGreaterEqual(h49.mem_reservation_gib("p|tool c", "p|tool", 4.0), 9.0)
        h50 = self._hist(48, [_row(9000, "p|tool c", "p|tool", 9.0, 4.0), _row(9001, "p|tool c", "p|tool", 4.0, 4.0)])
        f50 = h50.mem_spread("p|tool c", "p|tool")
        assert f50 is not None and f50.floor_gib is not None
        self.assertLess(f50.floor_gib, 9.0)
        # the window is the fit's: a kill followed by W_CMD runs no longer counts
        old = self._hist(0, [*self._kills(1, 9.0, 900), *_command(random.Random(1), "p|tool c", "p|tool", 50, 1000)])
        f = old.mem_spread("p|tool c", "p|tool")
        assert f is not None and f.floor_gib is not None
        self.assertLess(f.floor_gib, 5.0)

    def test_e_a_killed_or_preempted_run_counts_at_the_size_it_reached(self) -> None:
        h = self._hist(40, self._kills(1, 7.5))
        self.assertEqual(h.mem_reservation_gib("p|tool c", "p|tool", 4.0), 7.5)
        pre = _row(9000, "p|tool c", "p|tool", 6.5, 4.0, censored=True)
        pre["exit_code"] = 137  # preempted: a signal, not the memory-kill exit, after 10 s
        h = self._hist(40, [pre])
        self.assertEqual(h.mem_reservation_gib("p|tool c", "p|tool", 4.0), 6.5)


class TestRankBound(unittest.TestCase):
    """The order-statistic bound (`mem_spread.rank_bound`): once a command's window holds enough
    clean runs, `r = ceil((1 - alpha) (n + 1))`, the `r`-th smallest of its peak sizes (`Fit.
    rank_size_gib`) is the reservation in place of the t quantile and the floor. `TestRankSize`
    pins why the size bound replaced the score bound."""

    KEY, FAM = "p|tool c", "p|tool"

    def _hist(self, rows: list[dict]) -> History:
        return History(_background(random.Random(7)) + rows)

    def _t_reservation(self, h: History, typ: float) -> float:
        """What the t gives with the same fit and floor (the reservation below 49 clean runs)."""
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None
        t = mem_spread.reservation_gib(typ, f._replace(rank_size_gib=None), h.spread.alpha)
        return max(typ, min(t, h.mem_cap_gib(self.KEY, self.FAM)))

    def test_a_fifty_clean_runs_reserve_their_order_statistic(self) -> None:
        runs = _command(random.Random(1), self.KEY, self.FAM, 50, 1000)
        h = self._hist(runs)
        # n = 50, alpha 2 %: r = ceil(0.98 * 51) = ceil(49.98) = 50, the largest size
        sizes = sorted(r["anon_gib"] for r in runs)
        expected = max(4.0, sizes[50 - 1])
        got = h.mem_reservation_gib(self.KEY, self.FAM, 4.0)
        self.assertAlmostEqual(got, expected, places=12)
        self.assertLess(got, self._t_reservation(h, 4.0))
        # Updated from #115 (which reserved the largest score scaled from the planned typical,
        # 5.61 GiB here): planned at 5 GiB, above every size, the reservation is the typical
        self.assertLess(sizes[-1], 5.0)
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 5.0), 5.0)

    def test_command_fit_computes_only_the_peak_size_bound(self) -> None:
        runs = _command(random.Random(1), self.KEY, self.FAM, 50, 1000)
        h = self._hist(runs)
        with mock.patch.object(mem_spread, "rank_bound", wraps=mem_spread.rank_bound) as bound:
            f = h.mem_spread(self.KEY, self.FAM)
        self.assertEqual(bound.call_count, 2)  # the family's bound that caps the command (`key_bound`), and its own
        for sizes, censored_count, alpha in (c.args for c in bound.call_args_list):
            self.assertCountEqual(sizes, [r["anon_gib"] for r in runs])
            self.assertEqual(censored_count, 0)
            self.assertEqual(alpha, h.spread.alpha)
        sizes = bound.call_args.args[0]
        assert f is not None
        self.assertEqual(f.rank_size_gib, max(sizes))

    def test_b_48_clean_runs_keep_the_t(self) -> None:
        h = self._hist(_command(random.Random(1), self.KEY, self.FAM, 48, 1000))
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None
        self.assertIsNone(f.rank_size_gib)  # r = ceil(0.98 * 49) = 49 > 48
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 4.0), self._t_reservation(h, 4.0))

    def test_c_one_kill_in_the_window_keeps_the_t(self) -> None:
        kill = _row(9000, self.KEY, self.FAM, 4.3, 4.0, censored=True)
        h = self._hist([*_command(random.Random(1), self.KEY, self.FAM, 49, 1000), kill])
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None and f.n == 50
        self.assertIsNone(f.rank_size_gib)  # r = 50 > 49 uncensored: the kill counts as +inf
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 4.0), self._t_reservation(h, 4.0))
        # once the kill has left the window (50 clean runs after it), the bound is back
        later = self._hist([kill, *_command(random.Random(2), self.KEY, self.FAM, 50, 10000)])
        self.assertIsNotNone(later.mem_spread(self.KEY, self.FAM).rank_size_gib)  # type: ignore[union-attr]

    def test_d_the_floor_is_under_the_size_bound(self) -> None:
        """Updated from #115 ("the floor still applies": planned at 3 GiB the score bound scaled
        from the typical gave about 3.2 GiB and the floor, the second largest size, lifted it).
        The size bound is the `r`-th smallest size, `r = 50`, and the floor the
        `floor(alpha * n) + 1`-th largest: never above it, so no floor is applied on top."""
        runs = _command(random.Random(1), self.KEY, self.FAM, 50, 1000)
        h = self._hist(runs)
        sizes = sorted(r["anon_gib"] for r in runs)
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None and f.floor_gib is not None
        self.assertEqual(f.floor_gib, sizes[-2])
        self.assertLessEqual(f.floor_gib, sizes[50 - 1])
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 3.0), sizes[50 - 1])

    def test_e_coverage_without_a_tail_assumption(self) -> None:
        """400 commands, each with 50 runs whose scores are drawn from a skewed Pareto (tail index
        1.5, which the symmetric t does not model; the t with the floor passes 3.6 % to 4.1 % here),
        then 50 more runs each against its reservation. For exchangeable scores a run passes the
        order-statistic bound of 50 with a chance of exactly 1 / 51 = 1.96 %. The share past is
        within alpha +- 0.5 %: the sd of the share is about 0.14 % (0.10 % from the bound's
        spread across commands, sd 1.9 % / sqrt(400); 0.10 % binomial on 20,000 runs)."""
        rng = random.Random(13)

        def draw() -> float:
            return math.expm1(math.log1p(4.0) + 0.05 * (rng.random() ** (-1.0 / 1.5) - 1.0))
        rows = [_row(c * 50 + i, f"s|cmd {c}", f"s|fam {c}", draw(), 4.0) for c in range(400) for i in range(50)]
        h = History(rows, QueueConfig(mem_exceed_target=0.02))
        past = total = 0
        for c in range(400):
            bound = h.mem_reservation_gib(f"s|cmd {c}", f"s|fam {c}", 4.0)
            assert bound is not None
            for _ in range(50):
                past += draw() > bound
                total += 1
        share = past / total
        self.assertLessEqual(share, 0.02 + 0.005)
        self.assertGreaterEqual(share, 0.02 - 0.005)

    def test_f_the_bound_is_made_once_per_run_end(self) -> None:
        """A command fit caches the size bound until the next run is recorded."""
        h = self._hist(_command(random.Random(1), self.KEY, self.FAM, 60, 1000))
        calls = [0]
        real = mem_spread.rank_bound

        def counting(*a, **k):
            calls[0] += 1
            return real(*a, **k)
        with mock.patch.object(mem_spread, "rank_bound", counting):
            first = h.mem_reservation_gib(self.KEY, self.FAM, 4.0)
            self.assertEqual(calls[0], 2)  # the family's bound that caps the command, and its own
            for _ in range(100):
                self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 4.0), first)
            self.assertEqual(calls[0], 2)  # nothing recorded: no sort, the cached bounds
            h.advance([_row(h.rows[-1]["id"] + 1, self.KEY, self.FAM, 9.0, 4.0)], 0.0)
            self.assertAlmostEqual(h.mem_reservation_gib(self.KEY, self.FAM, 4.0), 9.0, places=12)  # the new largest size
            self.assertEqual(calls[0], 4)

    def test_g_edges_of_the_rank(self) -> None:
        rb = mem_spread.rank_bound
        peaks = [float(i) for i in range(1, 101)]
        self.assertIsNone(rb([], 0, 0.02))
        self.assertIsNone(rb(peaks[:48], 0, 0.02))  # r = 49 > 48
        self.assertEqual(rb(peaks[:49], 0, 0.02), 49.0)  # r = ceil(0.98 * 50) = 49: the largest
        self.assertEqual(rb(peaks[:50], 0, 0.02), 50.0)  # r = 50: the largest
        self.assertIsNone(rb(peaks[:49], 1, 0.02))  # n = 50, a censored peak: r = 50 > 49
        self.assertEqual(rb(peaks, 0, 0.02), 99.0)  # n = 100: r = ceil(98.98) = 99, the second largest
        self.assertEqual(rb(peaks[:99], 1, 0.02), 99.0)  # the censored one is the largest; r = 99 <= 99
        self.assertEqual(rb(list(reversed(peaks[:50])), 0, 0.02), 50.0)  # order of the runs does not matter
        self.assertEqual(rb(peaks[:19], 0, 0.05), 19.0)  # alpha 5 %: n >= 19, r = ceil(0.95 * 20) = 19


class TestRankSize(unittest.TestCase):
    """The size bound (`Fit.rank_size_gib`): once a command's window holds enough clean runs (`n
    >= 49` at alpha 2 %, no censored run), the reservation is the `r`-th smallest of its peak
    sizes, `r = ceil((1 - alpha) (n + 1))`, at least the typical and capped at the shard's cap;
    no scaling from the typical and no floor. A key that mixes no-op runs and real builds has a
    typical that does not predict a run's size; scaling the largest score from it reserved up to
    the cap. Every expected value is computed here from the sizes (and, on the t path, from the
    fit's location and scale), not by `mem_spread`."""

    KEY, FAM = "v|lake build VerexIR VerexSL", "v|lake build"
    ALPHA = 0.02

    def _bimodal(self, n: int, seed: int = 5, start: int = 1000) -> list[dict]:
        """`n` runs of one key, about 60 % no-ops (0.14 GiB) and the rest real builds (5 to 7
        GiB), each planned at the typical of the no-ops (0.14 GiB) or of the builds (6 GiB)."""
        rng = random.Random(seed)
        rows = []
        for i in range(n):
            peak = 0.14 if rng.random() < 0.6 else rng.uniform(5.0, 7.0)
            rows.append(_row(start + i, self.KEY, self.FAM, peak, rng.choice((0.14, 6.0))))
        return rows

    def _hist(self, rows: list[dict]) -> History:
        return History(_background(random.Random(7)) + rows, QueueConfig(mem_exceed_target=self.ALPHA))

    def _r(self, n: int) -> int:
        return math.ceil((1.0 - self.ALPHA) * (n + 1) - 1e-9)

    def _score_reservation(self, rows: list[dict], typ: float, cap: float) -> float:
        """The reservation of #115 for clean runs: the `r`-th smallest score scaled from `typ`, at
        least the floor, never below `typ`, capped."""
        n = len(rows)
        s_r = sorted(math.log1p(r["anon_gib"]) - math.log1p(r["typ_gib"]) for r in rows)[self._r(n) - 1]
        floor = sorted(r["anon_gib"] for r in rows)[n - 1 - math.floor(self.ALPHA * n + 1e-9)]
        return max(typ, min(max(typ, floor, math.expm1(math.log1p(typ) + max(0.0, s_r))), cap))

    def _t_reservation(self, h: History, rows: list[dict], typ: float) -> float:
        """The t path with the floor (unchanged from main): the t quantile at `1 - alpha` on the
        fit's location and scale, the floor from the sizes, never below `typ`, capped."""
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None
        n = len(rows)
        floor = sorted(r["anon_gib"] for r in rows)[n - 1 - math.floor(self.ALPHA * n + 1e-9)]
        q = f.loc + mem_spread.t_quantile(1.0 - self.ALPHA, mem_spread.NU) * f.scale
        res = max(typ, floor, math.expm1(math.log1p(typ) + max(0.0, q)))
        return max(typ, min(res, h.mem_cap_gib(self.KEY, self.FAM)))

    def test_a_a_bimodal_key_reserves_its_largest_real_size(self) -> None:
        rows = self._bimodal(50)
        h = self._hist(rows)
        sizes = sorted(r["anon_gib"] for r in rows)
        self.assertEqual(self._r(50), 50)
        size_r = sizes[self._r(50) - 1]
        self.assertGreater(size_r, 5.0)  # the window holds real builds
        self.assertEqual(sizes[0], 0.14)  # and no-ops
        cap = h.mem_cap_gib(self.KEY, self.FAM)
        for typ in (0.14, 1.0, 4.0):
            got = h.mem_reservation_gib(self.KEY, self.FAM, typ)
            assert got is not None
            self.assertAlmostEqual(got, max(typ, size_r), places=12)
            self.assertLess(got, cap)
        # #115 scaled the largest score (a build planned at the no-ops' 0.14 GiB) from the typical:
        # the same at 0.14 GiB, above it at any larger typical
        self.assertAlmostEqual(self._score_reservation(rows, 0.14, cap), size_r, places=12)
        for typ in (1.0, 4.0):
            self.assertLess(h.mem_reservation_gib(self.KEY, self.FAM, typ), self._score_reservation(rows, typ, cap))
        # planned at the typical of a real build, #115 reserved the cap; the size bound does not
        self.assertEqual(self._score_reservation(rows, 4.0, cap), cap)

    def test_b_a_kill_in_the_window_keeps_the_t_path(self) -> None:
        rows = [*self._bimodal(49), _row(9000, self.KEY, self.FAM, 6.5, 6.0, censored=True)]
        h = self._hist(rows)
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None and f.n == 50
        self.assertIsNone(f.rank_size_gib)
        for typ in (0.14, 1.0, 4.0):
            self.assertAlmostEqual(h.mem_reservation_gib(self.KEY, self.FAM, typ), self._t_reservation(h, rows, typ),
                                   places=12)

    def test_c_48_clean_runs_reserve_about_their_largest_size_not_the_cap(self) -> None:
        """One run short of the order-statistic bound, the t scaled the builds' ratio to the no-ops'
        typical from the builds' typical and reserved the cap (24 GiB for runs of at most 7)."""
        rows = self._bimodal(48)
        h = self._hist(rows)
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None and f.n == 48
        self.assertEqual(self._r(48), 49)  # r > n: undefined
        self.assertIsNone(f.rank_size_gib)
        largest = max(r["anon_gib"] for r in rows)
        few = largest * math.sqrt(1.0 / (49 * self.ALPHA))  # tail index 2: 1.01 times the largest
        self.assertEqual(self._t_reservation(h, rows, 4.0), h.mem_cap_gib(self.KEY, self.FAM))
        for typ in (0.14, 1.0, 4.0):
            self.assertAlmostEqual(h.mem_reservation_gib(self.KEY, self.FAM, typ),
                                   max(typ, min(few, self._t_reservation(h, rows, typ))), places=12)
        self.assertLess(h.mem_reservation_gib(self.KEY, self.FAM, 4.0), 7.1)
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 9.0), 9.0)  # never below the typical

    def test_d_fifty_runs_reserve_the_largest_size_at_least_the_typical_at_most_the_cap(self) -> None:
        rows = self._bimodal(50, seed=9)
        h = self._hist(rows)
        largest = max(r["anon_gib"] for r in rows)
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 2.0), largest)  # r = 50: the largest
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, largest + 1.0), largest + 1.0)  # at least typ
        # a manifest cap below the largest size caps the reservation
        cap = largest - 1.0
        self.assertEqual(h.mem_reservation_gib(self.KEY, self.FAM, 2.0, override_cap_gib=cap), cap)
        self.assertEqual(h.shard_reservation_gib({"key_exact": self.KEY, "key_family": self.FAM, "mem_cap_gib": cap}, 2.0),
                         cap)
        f = h.mem_spread(self.KEY, self.FAM)
        assert f is not None and f.rank_size_gib is not None
        self.assertEqual(f.rank_size_gib, largest)

    def test_e_the_size_bound_uses_the_last_fifty_scored_runs(self) -> None:
        for n in (49, 50, 60):
            with self.subTest(n=n):
                rows = self._bimodal(n, seed=n)
                rows[0]["anon_gib"] = 10.0  # the largest peak leaves the window at n = 60
                f = self._hist(rows).mem_spread(self.KEY, self.FAM)
                assert f is not None
                self.assertEqual(f.rank_size_gib, max(row["anon_gib"] for row in rows[-50:]))


class TestFewRuns(unittest.TestCase):
    """The bound of a command's 5 to 48 clean runs (`mem_spread.few_runs_bound`)."""

    def test_the_margin_falls_to_one_where_the_order_statistic_begins(self) -> None:
        bound = mem_spread.few_runs_bound
        self.assertIsNone(bound([4.0] * 4, 0, 0.02))
        margins = [bound([1.0] * n, 0, 0.02) for n in range(5, 60)]
        self.assertEqual(margins, sorted(margins, reverse=True))  # type: ignore[type-var]
        for n, margin in ((5, 2.887), (10, 2.132), (20, 1.543), (46, 1.031), (49, 1.0), (59, 1.0)):
            self.assertAlmostEqual(bound([1.0] * n, 0, 0.02), margin, places=3)  # type: ignore[arg-type]
        self.assertIsNone(mem_spread.rank_bound([1.0] * 48, 0, 0.02))
        self.assertIsNotNone(mem_spread.rank_bound([1.0] * 49, 0, 0.02))

    def test_a_kill_keeps_the_t(self) -> None:
        self.assertIsNone(mem_spread.few_runs_bound([4.0] * 30, 1, 0.02))

    def test_the_share_of_runs_past_it_is_the_target_for_a_tail_as_heavy_as_the_t(self) -> None:
        rng = random.Random(3)
        for n in (5, 12, 30):
            passed = 0
            for _ in range(20000):
                # Pareto sizes of index 2, the tail the margin assumes
                sizes = [rng.paretovariate(2.0) for _ in range(n + 1)]
                passed += sizes[-1] > mem_spread.few_runs_bound(sizes[:-1], 0, 0.02)  # type: ignore[operator]
            self.assertLess(passed / 20000, 0.025, n)


class TestFallbackChain(unittest.TestCase):
    def test_c_a_new_command_takes_its_familys_spread_then_the_global(self) -> None:
        rng = random.Random(3)
        rows = _background(rng) + [_row(1000 + i, f"w|wide {i % 3}", "w|wide", 4.0 * math.exp(rng.gauss(0.0, 0.4)), 4.0)
                                   for i in range(30)]
        h = History(rows)
        g = h.spread.global_fit(h.rows, h._valid_mem_row)[1]
        fam = h.spread.family_fit("w|wide", h._by_family["w|wide"], h.spread.global_fit(h.rows, h._valid_mem_row),
                                  h._valid_mem_row)[1]
        self.assertEqual(h.mem_spread("w|wide new", "w|wide"), fam)
        self.assertEqual(h.mem_spread("z|new x", "z|new"), g)
        self.assertGreater(fam.scale, g.scale)  # the wide family, not the global
        self.assertGreater(h.mem_profile_gib("w|wide new", "w|wide")[1], 0.0)
        # a family with fewer than FAM_MIN scored runs gives the global
        h2 = History(_background(random.Random(3)) + [_row(5000, "y|one x", "y|one", 9.0, 2.0)])
        self.assertEqual(h2.mem_spread("y|one other", "y|one"), h2.spread.global_fit(h2.rows, h2._valid_mem_row)[1])

    def test_no_spread_before_the_global_has_enough_scored_runs(self) -> None:
        """At a deploy no run has a planned typical: the predictor's own high estimate applies."""
        rows = [_row(i, "p|tool c", "p|tool", 4.0, None) for i in range(60)]
        h = History(rows)
        self.assertIsNone(h.mem_spread("p|tool c", "p|tool"))
        self.assertIsNone(h.mem_reservation_gib("p|tool c", "p|tool", 4.0))
        self.assertEqual(ModelPredictor(Unbounded(), h, Calibrator(), 0.0).from_roll(ROLL, SPEC_C).bound_gib, 4.4)  # type: ignore[arg-type]


class TestExceedanceTarget(unittest.TestCase):
    def test_d_the_share_of_runs_past_the_bound_is_the_target(self) -> None:
        """Scores from a t with NU degrees of freedom (location 0.05, scale 0.1) for 120 commands:
        each fitted on 48 runs (fewer than the 49 clean runs of the order-statistic bound: the t
        applies); 50 more runs each against the reservation. The share past it is 2 % within
        [1.2 %, 3.2 %] (binomial sd 0.2 % on 6,000 runs; the rest is the fit's error on 48 runs and
        the shrinkage)."""
        rng = random.Random(11)
        nu = mem_spread.NU

        def t_draw() -> float:
            z = rng.gauss(0.0, 1.0)
            v = sum(rng.gauss(0.0, 1.0) ** 2 for _ in range(int(nu))) if nu else float("nan")
            return z / math.sqrt(v / nu) if nu else z
        rows, i = [], 0
        for c in range(120):
            for _ in range(48):
                rows.append(_row(i, f"s|cmd {c}", f"s|fam {c}", 4.0 * math.exp(0.05 + 0.1 * t_draw()) - 0.0, 4.0))
                i += 1
        h = History(rows, QueueConfig(mem_exceed_target=0.02))
        past = total = 0
        for c in range(120):
            bound = h.mem_reservation_gib(f"s|cmd {c}", f"s|fam {c}", 4.0)
            assert bound is not None
            self.assertIsNone(h.mem_spread(f"s|cmd {c}", f"s|fam {c}").rank_size_gib)  # type: ignore[union-attr]
            for _ in range(50):
                peak = math.expm1(math.log1p(4.0) + 0.05 + 0.1 * t_draw())
                past += peak > bound
                total += 1
        share = past / total
        self.assertGreater(share, 0.012)
        self.assertLess(share, 0.032)


class TestCensoredFit(unittest.TestCase):
    def test_e_kills_at_the_kill_point_widen_more_than_plain_peaks(self) -> None:
        """All runs above 6 GiB were killed there: as censored scores the bound is wider than with
        the same sizes taken as peaks."""
        rng = random.Random(5)
        bg = _background(rng)
        sizes = [4.0 * math.exp(rng.gauss(0.0, 0.3)) for _ in range(50)]

        def hist(censor: bool) -> History:
            return History(bg + [_row(1000 + i, "k|kill x", "k|kill", min(s, 6.0), 4.0, censored=censor and s >= 6.0)
                                 for i, s in enumerate(sizes)])
        self.assertTrue(any(s >= 6.0 for s in sizes))
        cens, plain = hist(True), hist(False)
        self.assertGreater(cens.mem_reservation_gib("k|kill x", "k|kill", 4.0),
                           plain.mem_reservation_gib("k|kill x", "k|kill", 4.0))
        # and the censored runs are not the typical: its median comes from the runs that finished
        self.assertLess(cens.mem_profile_gib("k|kill x", "k|kill")[0], plain.mem_profile_gib("k|kill x", "k|kill")[0])


class TestLookupCost(unittest.TestCase):
    def _rows_read(self, n_other: int) -> tuple[int, int, int]:
        """Rows the spread reads: at the first lookup of a command, at 100 more lookups with
        nothing recorded, and after one run of it is recorded, with `n_other` runs of other commands."""
        rng = random.Random(2)
        rows = [_row(i, f"o{i % 50}|run x", f"o{i % 50}|run", 2.0 * math.exp(rng.gauss(0.0, 0.05)), 2.0)
                for i in range(n_other)]
        rows += _command(rng, "p|tool c", "p|tool", 60, n_other + 10)  # ids up to n_other + 69
        h = History(rows)
        read = [0]
        real = mem_spread.scored

        def counting(rs, limit, valid, upto=None, **k):
            got = real(rs, limit, valid, upto, **k)
            read[0] += len(got[0]) + len(got[1])
            return got
        real_recent = History._recent

        def counting_recent(self, *a, **k):
            got = real_recent(self, *a, **k)
            read[0] += len(self._by_exact.get(a[0], []))  # the command's rows it reads
            return got
        with mock.patch.object(mem_spread, "scored", counting), mock.patch.object(History, "_recent", counting_recent):
            h.inputs_version("p|tool c", "p|tool")
            h.mem_reservation_gib("p|tool c", "p|tool", 4.0)
            first, read[0] = read[0], 0
            for _ in range(100):
                h.inputs_version("p|tool c", "p|tool")
                h.mem_reservation_gib("p|tool c", "p|tool", 4.0)  # what a tick's model estimate asks
            again, read[0] = read[0], 0
            # the next run (its id within the same `GLOBAL_EVERY` block: the global fit stays)
            h.advance([_row(h.rows[-1]["id"] + 1, "p|tool c", "p|tool", 4.1, 4.0)], 0.0)
            h.inputs_version("p|tool c", "p|tool")
            h.mem_reservation_gib("p|tool c", "p|tool", 4.0)
            after_run = read[0]
        return first, again, after_run

    def test_f_no_lookup_work_grows_with_the_runs(self) -> None:
        small, large = self._rows_read(1_000), self._rows_read(20_000)
        self.assertEqual((small[1], large[1]), (0, 0))  # nothing recorded: no row read
        # one run recorded: its command's and its family's fits again (at most W_CMD + W_FAM rows)
        # and its peak (the command's rows): none of it depends on the runs of other commands
        self.assertEqual(small[2], large[2])
        self.assertLessEqual(large[2], mem_spread.W_CMD + mem_spread.W_FAM + 61)
        # the first lookup reads the global window, which is bounded too
        self.assertLessEqual(large[0], mem_spread.W_ALL + mem_spread.W_CMD + mem_spread.W_FAM + 61)


class TestSettings(unittest.TestCase):
    def test_the_target_replaces_mem_tail_k(self) -> None:
        qc = _merge_queue_cfg("default", {"mem_tail_k": 0.7, "mem_exceed_target": 0.05})
        self.assertEqual(qc.mem_exceed_target, 0.05)
        self.assertFalse(hasattr(qc, "mem_tail_k"))
        self.assertIn("mem_exceed_target", qc.ignored["mem_tail_k"])  # named once at the dispatcher's start
        self.assertEqual(_merge_queue_cfg("default", {}).ignored, {})
        with self.assertRaises(ValueError):
            _merge_queue_cfg("default", {"mem_exceed_target": 0.0})
        # the target is what the reservations are at
        self.assertEqual(History([], qc).spread.alpha, 0.05)


class TestGlobalFit(unittest.TestCase):
    def test_the_global_fit_is_a_function_of_the_runs_held(self) -> None:
        rng = random.Random(4)
        rows = _background(rng) + _command(rng, "p|tool c", "p|tool", 150, 100)  # ids 0..249
        kept = History(rows[:190])
        v0 = kept.inputs_version("p|tool c", "p|tool")
        kept.advance(rows[190:199], 0.0)  # ids up to 198: the same block of 200 ids
        self.assertEqual(kept.inputs_version("p|tool c", "p|tool")[-1], v0[-1])
        kept.advance(rows[199:], 0.0)  # past id 200: the global fit is made again
        self.assertNotEqual(kept.inputs_version("p|tool c", "p|tool")[-1], v0[-1])
        rebuilt = History(rows)
        self.assertEqual(kept.inputs_version("p|tool c", "p|tool"), rebuilt.inputs_version("p|tool c", "p|tool"))
        self.assertEqual(kept.mem_profile_gib("p|tool c", "p|tool"), rebuilt.mem_profile_gib("p|tool c", "p|tool"))


class TestStudentT(unittest.TestCase):
    def test_the_t_functions(self) -> None:
        self.assertAlmostEqual(mem_spread.t_sf(2.0, 4.0), 0.0580583, places=6)
        self.assertAlmostEqual(mem_spread.t_quantile(0.98, 2.0), 4.848732, places=5)
        self.assertAlmostEqual(mem_spread.t_quantile(0.98, None), 2.053749, places=5)
        # the censored moments against numeric integration
        for nu in (2.0, 4.0, None):
            for a in (-1.0, 0.5, 3.0):
                eu, euz, euz2 = mem_spread._censored_moments(a, nu)
                n, hi = 40000, a + 200.0
                h = (hi - a) / n
                s0 = s1 = s2 = z0 = 0.0
                for i in range(n):
                    z = a + (i + 0.5) * h
                    f = mem_spread.t_pdf(z, nu) * h
                    u = 1.0 if nu is None else (nu + 1.0) / (nu + z * z)
                    z0 += f
                    s0 += u * f
                    s1 += u * z * f
                    s2 += u * z * z * f
                self.assertAlmostEqual(eu, s0 / z0, places=2)
                self.assertAlmostEqual(euz, s1 / z0, places=2)
                self.assertAlmostEqual(euz2 / (s2 / z0), 1.0, places=1)


if __name__ == "__main__":
    unittest.main()
