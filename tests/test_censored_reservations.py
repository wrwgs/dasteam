"""Failed/preempted runs are lower bounds, never completed workload samples."""
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, load_config
from dasteam.queue.scheduler import History, default_plan_estimate, model_plan_estimate
from dasteam.store.db import LocalStore
from test_private_memory import _prior, _row, _spec, _stamp


class CensoredReservationTests(unittest.TestCase):
    def test_failed_only_cannot_qualify_private_and_floor_survives_all_plans(self):
        cfg = QueueConfig(name='q', private_memory_admission=True)
        failed = _row('k|child', 'k|f', anon=12, private=None, mapped=None, source=None)
        failed.update(exit_code=1, wall_s=0.5, censored=0)
        history = History(_stamp(_prior() + [failed]), cfg=cfg)
        spec = _spec('/tmp')
        self.assertIsNone(history._level_private([failed]))
        self.assertEqual(history.censored_floor_gib(spec), 12)
        estimate = default_plan_estimate(history, spec)
        self.assertGreaterEqual(estimate.bound_gib, 12)
        self.assertNotEqual(estimate.src, 'private')
        self.assertIsNone(estimate.mapped_gib)
        raw = [1, 1, 1, 1, 1, 1, 1, 1]
        estimate = model_plan_estimate(raw, raw, {**spec, 'mem_gib': 0.5}, history)
        self.assertGreaterEqual(estimate.bound_gib, 12)
        self.assertEqual(history.private_shadow(spec, 12, 'model')['status'], 'unavailable')

    def test_completed_history_does_not_remove_prior_failure_floor(self):
        cfg = QueueConfig(name='q', private_memory_admission=True)
        failed = _row('k|child', 'k|f', anon=18, private=None, mapped=None, source=None)
        failed.update(exit_code=-9, censored=1)
        success = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        history = History(_stamp(_prior() + [failed, success]), cfg=cfg)
        self.assertEqual(history.censored_floor_gib(_spec('/tmp')), 18)
        self.assertGreaterEqual(default_plan_estimate(history, _spec('/tmp')).bound_gib, 18)
        self.assertIsNone(history.shard_private_profile(_spec('/tmp')))

    def test_failed_split_floors_private_without_bypassing_it(self):
        cfg = QueueConfig(name='q', private_memory_admission=True)
        good = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        failed = _row('k|child', 'k|f', anon=9, private=7, mapped=2, source='rss_adjusted')
        failed.update(exit_code=1, censored=0)
        history = History(_stamp(_prior() + [good, failed]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertEqual(history.censored_private_floor_gib(spec), (7, False))
        estimate = default_plan_estimate(history, {**spec, 'mem_gib': 0.5})
        self.assertEqual(estimate.src, 'private')
        self.assertGreaterEqual(estimate.bound_gib, 7)
        self.assertIsNotNone(estimate.mapped_gib)

    def test_failed_split_without_exact_success_takes_family_level_floored(self):
        """A command whose only run failed with a split takes its family's level (the levels
        are ordered, exact > family > global), floored at the failed run's private peak."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        siblings = [_row('k|sibling', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
                    for _ in range(5)]
        failed = _row('k|child', 'k|f', anon=4, private=3, mapped=3, source='rss_adjusted')
        failed.update(exit_code=1, censored=0)
        history = History(_stamp(_prior() + siblings + [failed]), cfg=cfg)
        spec = {**_spec('/tmp'), 'workspace': '/tmp'}
        self.assertEqual(history.censored_private_floor_gib(spec), (3, False))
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
        self.assertEqual((typical, source, mapped), (1.0, 'global(60)', 1.0))
        self.assertLess(bound, cfg.max_shard_mem_cap_gib)
        estimate = default_plan_estimate(history, spec)
        self.assertEqual(estimate.src, 'private')
        self.assertEqual(estimate.bound_gib, bound)
        self.assertEqual(history.private_shadow(spec, 24, 'default')['source'], 'global(60)')

    def test_killed_unseen_command_reruns_at_least_at_its_kill_size(self):
        """The rerun of a command killed on its first run stays on the global level, floored
        at the private size the kill recorded."""
        cfg = QueueConfig(name='q', private_memory_admission=True)
        killed = _row('new|child', 'new|f', anon=8, private=7, mapped=1, source='rss_adjusted')
        killed.update(exit_code=-9, censored=1)
        history = History(_stamp(_prior() + [killed]), cfg=cfg)
        spec = {**_spec('/tmp', key='new|child'), 'key_family': 'new|f', 'workspace': '/tmp'}
        self.assertEqual(history.censored_private_floor_gib(spec), (7, False))
        profile = history.shard_private_profile(spec)
        self.assertIsNotNone(profile)
        self.assertEqual(profile[2], 'global(60)')
        self.assertGreaterEqual(profile[1], 7)
        estimate = default_plan_estimate(history, spec)
        self.assertEqual(estimate.src, 'private')
        self.assertGreaterEqual(estimate.bound_gib, 7)

    def test_preemption_without_split_uses_combined_floor(self):
        cfg = QueueConfig(name='q', private_memory_admission=True)
        good = _row('k|child', 'k|f', anon=2, private=1, mapped=1, source='rss_adjusted')
        killed = _row('k|child', 'k|f', anon=11, private=None, mapped=None, source=None)
        killed.update(exit_code=-9, censored=1)
        history = History(_stamp(_prior() + [good, killed]), cfg=cfg)
        estimate = default_plan_estimate(history, _spec('/tmp'))
        self.assertNotEqual(estimate.src, 'private')
        self.assertGreaterEqual(estimate.bound_gib, 11)
        self.assertIsNone(estimate.mapped_gib)

    def test_store_reload_preserves_censored_floor(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td), allow_unsafe_fs=True)
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            store.record_shard_history(queue_name='default', key_exact='k|child', key_family='k|f',
                                       anon_gib=9.75, mean_cores=1, wall_s=0.1, exit_code=1)
            rows = store.load_shard_history(queue_name='default')
            self.assertEqual(rows[-1]['censored'], 1)
            store.close()
            reopened = LocalStore(cfg)
            self.addCleanup(reopened.close)
            history = History(reopened.load_shard_history(queue_name='default'), cfg=QueueConfig(name='default'))
            self.assertEqual(history.censored_floor_gib(_spec('/tmp')), 9.75)


if __name__ == '__main__':
    unittest.main()
