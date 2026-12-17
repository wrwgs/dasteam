import math
import unittest

from dasteam.queue.spread_simulation import TaskDuration, qualifies, simulate


class SpreadSimulationTests(unittest.TestCase):
    def setUp(self):
        self.cold = [{'job': str(i), 'duration_s': 10, 'cold': True, 'success': True, 'single_host': True, 'host': 'h', 'closure': 'c'}
                     for i in range(5)]
        self.tasks = [TaskDuration('a', 100, 100), TaskDuration('b', 100, 100)]

    def test_estimate_charges_snapshot_and_rebuild_before_second_host_work(self):
        result = simulate([0], [0], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold)
        self.assertEqual((result.bound_finish_s, result.spread_finish_s, result.cold_rebuild_p90_s), (200, 115, 10))
        self.assertTrue(qualifies([0], [0], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold))
        self.assertFalse(qualifies([0], [0], self.tasks, snapshot_s=15, host='h', closure='c', cold_samples=self.cold))

    def test_busy_hosts_and_unused_slots_do_not_distort_completion(self):
        result = simulate([0, 1000], [0], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold)
        self.assertEqual((result.bound_finish_s, result.spread_finish_s), (200, 115))
        result = simulate([0], [500], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold)
        self.assertFalse(qualifies([0], [500], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold))
        self.assertGreater(result.spread_finish_s, result.bound_finish_s)

    def test_unknown_or_invalid_inputs_are_not_qualified(self):
        self.assertIsNone(simulate([0], [0], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold[:4]))
        self.assertIsNone(simulate([0], [0], self.tasks, snapshot_s=math.inf, host='h', closure='c', cold_samples=self.cold))
        self.assertIsNone(simulate([0], [], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold))
        self.assertIsNone(simulate([0], [0], [self.tasks[0], self.tasks[0]], snapshot_s=5, host='h', closure='c', cold_samples=self.cold))
        self.assertIsNone(simulate([10 ** 1000], [0], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=self.cold))
        self.assertIsNone(simulate([0], [0], self.tasks, snapshot_s=5, host='h', closure='c', cold_samples=None))


if __name__ == '__main__':
    unittest.main()
