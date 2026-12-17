import math
from pathlib import Path
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor

from dasteam.queue.spread import (SpreadEstimate, SpreadGate, build_closure, cold_rebuild_p90, distinct_host_sessions,
                                 host_closure_ready, manifest_eligible,
                                 preparation_worth_considering, worthwhile)
from dasteam.config import _merge_queue_cfg, load_config
from dasteam.queue.scheduler import LOCAL_HOST
from dasteam.store.db import LocalStore
from dasteam.util import Conflict, UsageError


class SpreadDecisionTests(unittest.TestCase):
    def test_host_aliases_and_unknown_boots_cannot_be_second_hosts(self):
        primary = {'host': 'allegro', 'boot': 'boot-a'}
        self.assertTrue(distinct_host_sessions(primary, {'host': 'moderato', 'boot': 'boot-b'}))
        self.assertFalse(distinct_host_sessions(primary, {'host': 'ALLEGRO', 'boot': 'boot-b'}))
        self.assertFalse(distinct_host_sessions(primary, {'host': 'alias', 'boot': 'boot-a'}))
        self.assertFalse(distinct_host_sessions(primary, {'host': 'moderato', 'boot': 'unknown'}))
        self.assertFalse(distinct_host_sessions(primary, {'host': 'moderato'}))

    def test_two_distinct_consecutive_qualifying_plans_and_cooldown(self):
        gate = SpreadGate(cooldown_s=30)
        good = SpreadEstimate(500, 100, 100, 5)
        bad = SpreadEstimate(200, 100, 100, 5)
        self.assertFalse(gate.consider('j', 'h', tick=1, now=1, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h', tick=1, now=1, estimate=good, active_secondary=False))
        self.assertTrue(gate.consider('j', 'h', tick=2, now=2, estimate=good, active_secondary=False))
        gate.release('j')
        self.assertFalse(gate.consider('j', 'h', tick=3, now=3, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h', tick=10, now=33, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h', tick=11, now=34, estimate=bad, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h', tick=12, now=35, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h', tick=14, now=36, estimate=good, active_secondary=False))
        self.assertTrue(gate.consider('j', 'h', tick=15, now=37, estimate=good, active_secondary=False))
        gate.forget('j')
        self.assertFalse(gate.consider('j', 'h', tick=16, now=38, estimate=good, active_secondary=False))

    def test_at_most_one_secondary_even_after_cooldown_and_restart(self):
        gate = SpreadGate(cooldown_s=30)
        good = SpreadEstimate(500, 100, 100, 5)
        self.assertFalse(gate.consider('j', 'h1', tick=1, now=1, estimate=good, active_secondary=False))
        self.assertTrue(gate.consider('j', 'h1', tick=2, now=2, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h2', tick=3, now=40, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h2', tick=4, now=41, estimate=good, active_secondary=False))
        recovered = SpreadGate()
        self.assertFalse(recovered.consider('j', 'h2', tick=1, now=40, estimate=good, active_secondary=True))
        self.assertFalse(recovered.consider('j', 'h2', tick=2, now=41, estimate=good, active_secondary=True))
        gate.release('j')
        self.assertFalse(gate.consider('j', 'h2', tick=5, now=42, estimate=good, active_secondary=False))
        self.assertTrue(gate.consider('j', 'h2', tick=6, now=43, estimate=good, active_secondary=False))

    def test_observing_a_secondary_clears_other_hosts_prior_plan(self):
        gate = SpreadGate()
        good = SpreadEstimate(500, 100, 100, 5)
        self.assertFalse(gate.consider('j', 'h2', tick=1, now=1, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h1', tick=1, now=1, estimate=good, active_secondary=True))
        self.assertFalse(gate.consider('j', 'h2', tick=2, now=2, estimate=good, active_secondary=False))
        self.assertFalse(gate.consider('j', 'h2', tick=3, now=3, estimate=good, active_secondary=None))

    def test_cold_p90_requires_independent_complete_cold_observations(self):
        samples = [{'job': str(i), 'duration_s': i * 10, 'cold': True, 'success': True, 'single_host': True, 'host': 'h', 'closure': 'c'}
                   for i in range(1, 6)]
        self.assertEqual(cold_rebuild_p90(samples, host='h', closure='c'), (50.0, 5))
        self.assertEqual(cold_rebuild_p90(samples[:4], host='h', closure='c'), (None, 4))
        self.assertEqual(cold_rebuild_p90(samples + [samples[0]], host='h', closure='c'), (None, 4))
        self.assertEqual(cold_rebuild_p90(samples, host='other', closure='c'), (None, 0))
        self.assertEqual(cold_rebuild_p90(samples, host='h', closure='other'), (None, 0))
        self.assertEqual(cold_rebuild_p90(samples, host='', closure='c'), (None, 0))
        samples[0]['cold'] = None
        self.assertEqual(cold_rebuild_p90(samples, host='h', closure='c'), (None, 4))

    def test_preparation_size_gate_is_only_a_necessary_condition(self):
        self.assertFalse(preparation_worth_considering([120]))
        self.assertFalse(preparation_worth_considering([30, 30]))
        self.assertTrue(preparation_worth_considering([31, 30]))
        self.assertFalse(preparation_worth_considering([float('nan'), 90]))

    def test_build_closure_is_transitive_and_rejects_cycles_and_missing_nodes(self):
        m = {'shards': [{'id': 'a', 'kind': 'build', 'after': []},
                        {'id': 'b', 'kind': 'build', 'after': ['a']},
                        {'id': 'test', 'kind': 'task', 'after': ['b']}]}
        self.assertEqual(build_closure(m, 'test'), frozenset({'a', 'b'}))
        m['shards'][0]['after'] = ['test']
        self.assertIsNone(build_closure(m, 'test'))
        m['shards'][0]['after'] = ['missing']
        self.assertIsNone(build_closure(m, 'test'))

    def test_only_one_success_per_build_on_the_matching_host_and_snapshot_qualifies(self):
        required = frozenset({'a', 'b'})
        rows = [{'build_id': name, 'host': 'worker', 'snapshot': 'sha', 'tree': 'tree1', 'state': 'done'} for name in required]
        self.assertTrue(host_closure_ready(required, rows, host='worker', snapshot='sha', tree='tree1'))
        self.assertFalse(host_closure_ready(required, rows, host='worker', snapshot='other', tree='tree1'))
        self.assertFalse(host_closure_ready(required, rows, host='worker', snapshot='sha', tree='tree2'))
        self.assertFalse(host_closure_ready(required, rows, host='other', snapshot='sha', tree='tree1'))
        self.assertFalse(host_closure_ready(required, rows + [rows[0]], host='worker', snapshot='sha', tree='tree1'))
        rows[0]['state'] = 'failed'
        self.assertFalse(host_closure_ready(required, rows, host='worker', snapshot='sha', tree='tree1'))

    def test_manifest_requires_rebuildable_idempotent_work_without_task_writes(self):
        manifest = {'workspace': '/work/tree', 'shards': [
            {'id': 'build', 'kind': 'build', 'idempotent': True, 'after': [],
             'cwd': '/work/tree', 'writes': ['/work/tree/target']},
            {'id': 'test', 'kind': 'task', 'idempotent': True, 'after': ['build'],
             'cwd': '/work/tree', 'writes': []},
        ]}
        self.assertTrue(manifest_eligible(manifest))
        manifest['shards'][1]['inputs'] = ['/shared/mutable-input']
        self.assertFalse(manifest_eligible(manifest))
        manifest['shards'][1]['inputs'] = ['/work/tree/input']
        self.assertTrue(manifest_eligible(manifest))
        manifest['shards'][1]['writes'] = ['/work/tree/results']
        self.assertFalse(manifest_eligible(manifest))
        manifest['shards'][1]['writes'] = []
        manifest['shards'][0]['after'] = ['test']
        self.assertFalse(manifest_eligible(manifest))

    def test_no_build_job_cannot_be_prepared_for_spreading(self):
        manifest = {'workspace': '/work/tree', 'shards': [
            {'id': 'a', 'kind': 'task', 'idempotent': True, 'writes': []},
            {'id': 'b', 'kind': 'task', 'idempotent': True, 'writes': []},
        ]}
        self.assertFalse(manifest_eligible(manifest))

    def test_saving_must_exceed_cold_rebuild_cost_and_margin(self):
        self.assertFalse(worthwhile(SpreadEstimate(400, 140, 100, 5)))
        self.assertTrue(worthwhile(SpreadEstimate(401, 140, 100, 5)))
        self.assertFalse(worthwhile(SpreadEstimate(401, 140, 100, 5), margin_s=90))

    def test_unknown_or_sparse_cost_never_spreads(self):
        self.assertFalse(worthwhile(SpreadEstimate(1000, 10, 100, 4)))
        for value in (math.nan, math.inf, -1):
            self.assertFalse(worthwhile(SpreadEstimate(1000, 10, value, 100)))
