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
        failed = _row('k|child', 'k|f', anon=12, private=1, mapped=2, source='rss_adjusted')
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
