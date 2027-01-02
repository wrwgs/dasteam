# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Only a run ended by a memory path is censored (a lower bound); a run that failed otherwise is
an ordinary run for memory. A censored run floors the next reservations of its command."""
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, load_config
from dasteam.queue.scheduler import (
    MEMORY_KILL_EXIT,
    History,
    default_plan_estimate,
    model_plan_estimate,
    private_plan_memory,
)
from dasteam.store.db import LocalStore
from test_private_memory import _prior, _row, _spec, _stamp


def _killed(key: str, family: str, *, anon: float, private: float | None = None,
            mapped: float | None = None, source: str | None = None) -> dict:
    """A run ended by a memory path, as the dispatcher records it."""
    row = _row(key, family, anon=anon, private=private, mapped=mapped, source=source)
    row.update(exit_code=MEMORY_KILL_EXIT, censored=1)
    return row


class CensoredReservationTests(unittest.TestCase):
    def test_failed_non_memory_run_is_an_ordinary_run_for_memory(self):
        """A run that failed by its exit code is not censored: no floor, and its private peak
        is one of its command's peaks like a success's."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        good = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        failed = _row('k|child', 'k|f', anon=9, private=7, mapped=2, source='rss_adjusted')
        failed.update(exit_code=1, censored=0)
        history = History(_stamp(_prior() + [good, failed]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertEqual(history.censored_floor_gib(spec), 0)
        self.assertEqual(history.censored_private_floor_gib(spec), 0)
        profile = history.shard_private_profile(spec)
        self.assertIsNotNone(profile)
        self.assertEqual((profile[0], profile[2], profile[3]), (4.0, 'exact(2)', 2.0))
        estimate = default_plan_estimate(history, {**spec, 'mem_gib': 0.5})
        self.assertEqual(estimate.src, 'private')
        self.assertIsNotNone(estimate.mapped_gib)

    def test_short_failure_is_neither_a_floor_nor_a_sample(self):
        """A run that failed in under 2 s without a memory path adds nothing: no floor, no level."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        failed = _row('k|child', 'k|f', anon=12, private=None, mapped=None, source=None)
        failed.update(exit_code=1, wall_s=0.5, censored=0)
        history = History(_stamp(_prior() + [failed]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertIsNone(history._level_private([failed]))
        self.assertEqual(history.censored_floor_gib(spec), 0)
        self.assertEqual(history.censored_private_floor_gib(spec), 0)
        self.assertEqual(history.shard_private_profile(spec)[2], 'global(60)')

    def test_split_less_kill_floors_private_at_its_total_size(self):
        """A run ended by a memory path without a private/mapped split floors the private bound
        at the total size it reached, under the cap, and the command takes its level as any
        command does: exact, family or global."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        good = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        siblings = [_row('k|sibling', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
                    for _ in range(5)]
        cases = {'exact(1)': ('k|f', [good]), 'family(5)': ('k|f', siblings), 'global(60)': ('new|f', [])}
        for level, (family, rows) in cases.items():
            with self.subTest(level=level):
                killed = _killed('k|child', family, anon=11)
                history = History(_stamp(_prior() + rows + [killed]), cfg=cfg)
                spec = {**_spec('/tmp'), 'key_family': family, 'workspace': '/tmp'}
                profile = history.shard_private_profile(spec)
                self.assertIsNotNone(profile)
                self.assertEqual((profile[1], profile[2]), (11, level))
                self.assertEqual(history.censored_private_floor_gib(spec), 11)
                self.assertLess(profile[1], cfg.max_shard_mem_cap_gib)
                estimate = default_plan_estimate(history, spec)
                self.assertEqual(estimate.src, 'private')
                self.assertEqual(estimate.bound_gib, 11)
                self.assertIsNotNone(estimate.mapped_gib)
                self.assertEqual(history.private_admission_profile(spec)[2], level)

    def test_completed_history_does_not_remove_prior_kill_floor(self):
        cfg = QueueConfig(name='q', private_memory_admission=True)
        killed = _killed('k|child', 'k|f', anon=18)
        success = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        history = History(_stamp(_prior() + [killed, success]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertEqual(history.censored_floor_gib(spec), 18)
        self.assertGreaterEqual(default_plan_estimate(history, spec).bound_gib, 18)
        raw = [1, 1, 1, 1, 1, 1, 1, 1]
        self.assertGreaterEqual(model_plan_estimate(raw, raw, {**spec, 'mem_gib': 0.5}, history).bound_gib, 18)
        self.assertGreaterEqual(history.shard_private_profile(spec)[1], 18)

    def test_kill_with_split_floors_private_at_its_private_peak(self):
        cfg = QueueConfig(name='q', private_memory_admission=True)
        good = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        killed = _killed('k|child', 'k|f', anon=9, private=7, mapped=2, source='rss_adjusted')
        history = History(_stamp(_prior() + [good, killed]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertEqual(history.censored_private_floor_gib(spec), 7)
        estimate = default_plan_estimate(history, {**spec, 'mem_gib': 0.5})
        self.assertEqual(estimate.src, 'private')
        self.assertGreaterEqual(estimate.bound_gib, 7)
        self.assertIsNotNone(estimate.mapped_gib)

    def test_kill_with_split_without_exact_success_takes_family_level_floored(self):
        """A command whose only run was killed with a split takes its family's level (the levels
        are ordered, exact > family > global), floored at the killed run's private peak."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        siblings = [_row('k|sibling', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
                    for _ in range(5)]
        killed = _killed('k|child', 'k|f', anon=4, private=3, mapped=3, source='rss_adjusted')
        history = History(_stamp(_prior() + siblings + [killed]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertEqual(history.censored_private_floor_gib(spec), 3)
        profile = history.shard_private_profile(spec)
        self.assertIsNotNone(profile)
        self.assertEqual((profile[0], profile[2], profile[3]), (1.0, 'family(5)', 3.0))
        estimate = default_plan_estimate(history, spec)
        self.assertEqual(estimate.src, 'private')
        self.assertGreaterEqual(estimate.bound_gib, 3)

    def test_unseen_command_reserves_the_global_private_level(self):
        """A command with no runs of its own and no private level in its family takes the
        global private level (the other commands' peaks) instead of the combined cap."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        history = History(_stamp(_prior()), cfg=cfg)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}
        profile = history.shard_private_profile(spec)
        self.assertIsNotNone(profile)
        typical, bound, source, mapped = profile
        self.assertEqual((typical, bound, source, mapped), (1.0, 2.0, 'global(60)', 1.0))
        self.assertLess(bound, cfg.max_shard_mem_cap_gib)
        estimate = default_plan_estimate(history, spec)
        self.assertEqual(estimate.src, 'private')
        self.assertEqual(estimate.bound_gib, bound)
        self.assertEqual(history.private_admission_profile(spec)[2], 'global(60)')

    def test_killed_unseen_command_reruns_at_least_at_its_kill_size(self):
        """The rerun of a command killed on its first run stays on the global level, floored
        at the private size the kill recorded."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        killed = _row('new|child', 'new|f', anon=8, private=7, mapped=1, source='rss_adjusted')
        killed.update(exit_code=MEMORY_KILL_EXIT, censored=1)
        history = History(_stamp(_prior() + [killed]), cfg=cfg)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}
        self.assertEqual(history.censored_private_floor_gib(spec), 7)
        profile = history.shard_private_profile(spec)
        self.assertIsNotNone(profile)
        self.assertEqual(profile[2], 'global(60)')
        self.assertGreaterEqual(profile[1], 7)
        estimate = default_plan_estimate(history, spec)
        self.assertEqual(estimate.src, 'private')
        self.assertGreaterEqual(estimate.bound_gib, 7)

    def test_global_private_level_reserves_max_window_p99_or_two_gib(self):
        """A skewed global private-peak window reserves p99 directly when >= 2.0 GiB
        (not p95 or a within-command spread on the median), clamped by cap and floored
        by any censored kill."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = (
            [_row(f'light|{i}', 'light|f', anon=0.2, private=0.1, mapped=0.1, source='rss_adjusted')
             for i in range(98)]
            + [_row('mid|0', 'mid|f', anon=6.0, private=5.25, mapped=0.75, source='rss_adjusted')]
            + [_row('heavy|0', 'heavy|f', anon=9.0, private=8.0, mapped=1.0, source='rss_adjusted')]
        )
        history = History(_stamp(rows), cfg=cfg)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}
        profile = history.private_admission_profile(spec)
        self.assertIsNotNone(profile)
        self.assertEqual(profile, (0.25, 5.25, 'global(100)', 1.0))

        capped = history.private_admission_profile({**spec, 'mem_cap_gib': 3.0})
        self.assertEqual(capped, (0.25, 3.0, 'global(100)', 1.0))

        killed = _killed('new|child', 'new|f', anon=10.0, private=9.0, mapped=1.0, source='rss_adjusted')
        history_killed = History(_stamp(rows + [killed]), cfg=cfg)
        floored = history_killed.private_admission_profile(spec)
        self.assertEqual(floored, (0.25, 9.0, 'global(100)', 1.0))

    def test_global_private_level_floors_p99_at_two_gib(self):
        """When the W_ALL window p99 is below 2.0 GiB, global(n) reserves 2.0 GiB,
        still clamped by cap and floored by any censored kill."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = [
            _row(f'light|{i}', 'light|f', anon=1.0, private=0.5, mapped=0.5, source='rss_adjusted')
            for i in range(60)
        ]
        history = History(_stamp(rows), cfg=cfg)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}
        self.assertEqual(history.private_admission_profile(spec), (0.5, 2.0, 'global(60)', 0.5))

        capped = history.private_admission_profile({**spec, 'mem_cap_gib': 1.5})
        self.assertEqual(capped, (0.5, 1.5, 'global(60)', 0.5))

        killed = _killed('new|child', 'new|f', anon=4.5, private=3.5, mapped=1.0, source='rss_adjusted')
        history_killed = History(_stamp(rows + [killed]), cfg=cfg)
        self.assertEqual(history_killed.private_admission_profile(spec), (0.5, 3.5, 'global(60)', 1.0))

    def test_global_private_level_bypasses_lower_combined_bound(self):
        """An unseen command on global(n) is not cut by a lower combined_bound_gib:
        with combined_bound_gib=1.1 it reserves max(p99, 2.0)."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}

        low_rows = [
            _row(f'light|{i}', 'light|f', anon=1.0, private=0.5, mapped=0.5, source='rss_adjusted')
            for i in range(60)
        ]
        low_history = History(_stamp(low_rows), cfg=cfg)
        low_private = private_plan_memory(low_history, spec, combined_bound_gib=1.1)
        self.assertIsNotNone(low_private)
        self.assertEqual(low_private[1], 2.0)

        skewed_rows = (
            [_row(f'light|{i}', 'light|f', anon=0.2, private=0.1, mapped=0.1, source='rss_adjusted')
             for i in range(98)]
            + [_row('mid|0', 'mid|f', anon=6.0, private=5.25, mapped=0.75, source='rss_adjusted')]
            + [_row('heavy|0', 'heavy|f', anon=9.0, private=8.0, mapped=1.0, source='rss_adjusted')]
        )
        skewed_history = History(_stamp(skewed_rows), cfg=cfg)
        skewed_private = private_plan_memory(skewed_history, spec, combined_bound_gib=1.1)
        self.assertIsNotNone(skewed_private)
        self.assertEqual(skewed_private[1], 5.25)

    def test_global_private_level_is_none_without_global_spread_fit(self):
        """Without a global private spread fit, an unseen command still returns None."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = [
            _row(f'other|{i}', 'other|f', anon=4.0, private=peak, mapped=1.0, source='rss_adjusted')
            for i, peak in enumerate((1.0, 2.0, 4.0, 6.0, 8.0))
        ]
        history = History(_stamp(rows), cfg=cfg)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}
        self.assertIsNone(history.private_admission_profile(spec))

    def test_store_records_censored_as_the_dispatcher_classifies_it(self):
        """The store keeps the dispatcher's classification: a memory-path end is censored and
        floors the reload; a failure by exit code is not."""
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td), allow_unsafe_fs=True)
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            store.record_shard_history(queue_name='default', key_exact='k|child', key_family='k|f',
                                       anon_gib=9.75, mean_cores=1, wall_s=30, exit_code=MEMORY_KILL_EXIT,
                                       censored=True)
            store.record_shard_history(queue_name='default', key_exact='k|child', key_family='k|f',
                                       anon_gib=12.5, mean_cores=1, wall_s=30, exit_code=1)
            rows = store.load_shard_history(queue_name='default')
            self.assertEqual([r['censored'] for r in rows], [1, 0])
            store.close()
            reopened = LocalStore(cfg)
            self.addCleanup(reopened.close)
            history = History(reopened.load_shard_history(queue_name='default'), cfg=QueueConfig(name='default'))
            self.assertEqual(history.censored_floor_gib(_spec('/tmp')), 9.75)

    def test_family_private_p99_small_homogeneous_no_two_gib_floor(self):
        """A small homogeneous family has no universal 2.0 GiB minimum."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = _prior() + [
            _row(f'small|{i}', 'small|f', anon=0.6, private=0.35, mapped=0.25, source='rss_adjusted')
            for i in range(6)
        ]
        history = History(_stamp(rows), cfg=cfg)
        spec = {**_spec('/tmp', key='small|new'), 'key_family': 'small|f', 'workspace': '/tmp'}
        profile = history.private_admission_profile(spec)
        self.assertIsNotNone(profile)
        typical, upper, source, mapped = profile
        self.assertEqual((typical, source, mapped), (0.35, 'family(6)', 0.25))
        self.assertGreaterEqual(upper, 0.35)
        self.assertLess(upper, 2.0)

    def test_family_private_p99_mixed_tail_and_window_and_uncensored(self):
        """Family-only admission floors at nearest-rank p99 of the latest W_FAM raw valid
        uncensored private peaks; older spikes outside W_FAM and censored peaks are excluded."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        old_spike = [_row('mix|old', 'mix|f', anon=15.0, private=14.0, mapped=1.0, source='rss_adjusted')]
        recent = (
            [_row(f'mix|low{i}', 'mix|f', anon=0.4, private=0.15, mapped=0.25, source='rss_adjusted')
             for i in range(197)]
            + [_row(f'mix|mid{i}', 'mix|f', anon=6.0, private=5.25, mapped=0.75, source='rss_adjusted')
               for i in range(2)]
            + [_row('mix|hi', 'mix|f', anon=9.0, private=8.0, mapped=1.0, source='rss_adjusted')]
        )
        censored = [_killed('mix|oom', 'mix|f', anon=13.0, private=12.0, mapped=1.0, source='rss_adjusted')]
        history = History(_stamp(old_spike + recent + censored), cfg=cfg)
        spec = {**_spec('/tmp', key='mix|new'), 'key_family': 'mix|f', 'workspace': '/tmp'}
        self.assertEqual(history.family_private_p99_gib(spec), 5.25)
        profile = history.private_admission_profile(spec)
        self.assertIsNotNone(profile)
        typical, upper, source, mapped = profile
        self.assertEqual((typical, source, mapped), (0.25, 'family(20)', 1.0))
        self.assertGreaterEqual(upper, 5.25)

    def test_family_private_p99_cap_declaration_and_censored_floor(self):
        """The family p99 floor is bounded by shard cap and mem_gib declaration, while a
        censored private floor for the command is preserved above both."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = _prior() + (
            [_row(f'fam|low{i}', 'fam|f', anon=0.4, private=0.15, mapped=0.25, source='rss_adjusted')
             for i in range(98)]
            + [_row('fam|mid', 'fam|f', anon=6.0, private=5.25, mapped=0.75, source='rss_adjusted')]
            + [_row('fam|hi', 'fam|f', anon=9.0, private=8.0, mapped=1.0, source='rss_adjusted')]
        )
        history = History(_stamp(rows), cfg=cfg)
        spec = {**_spec('/tmp', key='fam|new'), 'key_family': 'fam|f', 'workspace': '/tmp'}
        capped = history.private_admission_profile({**spec, 'mem_cap_gib': 3.0})
        self.assertIsNotNone(capped)
        self.assertEqual(capped[1], 3.0)

        declared = private_plan_memory(history, {**spec, 'mem_gib': 2.0}, combined_bound_gib=1.1)
        self.assertIsNotNone(declared)
        self.assertEqual(declared[1], 2.0)

        killed = _killed('fam|new', 'fam|f', anon=10.0, private=9.0, mapped=1.0, source='rss_adjusted')
        history_killed = History(_stamp(rows + [killed]), cfg=cfg)
        floored_profile = history_killed.private_admission_profile({**spec, 'mem_cap_gib': 3.0})
        self.assertIsNotNone(floored_profile)
        self.assertEqual(floored_profile[1], 9.0)
        floored_plan = private_plan_memory(history_killed, {**spec, 'mem_gib': 2.0}, combined_bound_gib=1.1)
        self.assertIsNotNone(floored_plan)
        self.assertEqual(floored_plan[1], 9.0)

    def test_family_private_p99_returns_none_without_spread_fit(self):
        """Without a global private spread fit, family-only admission still returns None."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = [
            _row(f'only|{i}', 'only|f', anon=4.0, private=peak, mapped=1.0, source='rss_adjusted')
            for i, peak in enumerate((1.0, 2.0, 4.0, 6.0, 8.0))
        ]
        history = History(_stamp(rows), cfg=cfg)
        spec = {**_spec('/tmp', key='only|new'), 'key_family': 'only|f', 'workspace': '/tmp'}
        self.assertIsNone(history.private_admission_profile(spec))

    def test_family_private_p99_cache_expires_on_family_history_change(self):
        """family_private_p99_gib is cached by family history version and updates when a
        new row of that family is appended."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = _stamp(_prior() + [
            _row(f'c|{i}', 'c|f', anon=0.5, private=0.25, mapped=0.25, source='rss_adjusted')
            for i in range(5)
        ])
        history = History(rows, cfg=cfg)
        spec = {**_spec('/tmp', key='c|new'), 'key_family': 'c|f', 'workspace': '/tmp'}
        self.assertEqual(history.family_private_p99_gib(spec), 0.25)

        calls = 0
        orig = history._family_private_p99

        def counting(fam_rows):
            nonlocal calls
            calls += 1
            return orig(fam_rows)

        history._family_private_p99 = counting
        # Unchanged version hits cache.
        self.assertEqual(history.family_private_p99_gib(spec), 0.25)
        self.assertEqual(calls, 0)

        # Appending a row of this family expires the cache.
        new_row = _row('c|big', 'c|f', anon=8.0, private=7.0, mapped=1.0, source='rss_adjusted')
        new_row['recorded_at'] = rows[-1]['recorded_at'] + 1.0
        new_row['id'] = len(rows) + 1
        self.assertTrue(history.advance([new_row], 0.0))
        self.assertEqual(history.family_private_p99_gib(spec), 7.0)
        self.assertEqual(calls, 1)

    def test_family_private_p99_survives_smaller_combined_bound(self):
        """For family(n), the W_FAM p99 floor survives a smaller combined_bound_gib, while a
        higher spread estimate is still clipped down to max(combined_bound_gib, floor). Exact
        commands remain clipped by combined_bound_gib."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        rows = _prior() + (
            [_row(f'clip|low{i}', 'clip|f', anon=0.4, private=0.15, mapped=0.25, source='rss_adjusted')
             for i in range(98)]
            + [_row('clip|mid', 'clip|f', anon=6.0, private=5.25, mapped=0.75, source='rss_adjusted')]
            + [_row('clip|hi', 'clip|f', anon=9.0, private=8.0, mapped=1.0, source='rss_adjusted')]
        )
        history = History(_stamp(rows), cfg=cfg)
        fam_spec = {**_spec('/tmp', key='clip|new'), 'key_family': 'clip|f', 'workspace': '/tmp'}
        self.assertEqual(history.family_private_p99_gib(fam_spec), 5.25)
        fam_plan = private_plan_memory(history, fam_spec, combined_bound_gib=1.1)
        self.assertIsNotNone(fam_plan)
        self.assertEqual(fam_plan[1], 5.25)

        exact_spec = {**_spec('/tmp', key='clip|mid'), 'key_family': 'clip|f', 'workspace': '/tmp'}
        exact_plan = private_plan_memory(history, exact_spec, combined_bound_gib=1.1)
        self.assertIsNotNone(exact_plan)
        self.assertEqual(exact_plan[1], 1.1)

if __name__ == '__main__':
    unittest.main()
