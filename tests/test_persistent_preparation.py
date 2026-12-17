from pathlib import Path
import tempfile
import unittest

from dasteam.config import QueueConfig, _merge_queue_cfg, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.queue import mirror
from dasteam.queue.persistent_lake import qualified_source_identity
from dasteam.queue.persistent_prepare import prepare
from dasteam.queue.persistent_preparation import preparation_job_id, reconcile_preparation, reconcile_jobs
from dasteam.queue.scheduler import History
from dasteam.store.db import LocalStore
from dasteam.util import UsageError


class PersistentPreparationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.workspace = self.root / 'source'
        self.workspace.mkdir()
        (self.workspace / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
        self.cfg = load_config(home=self.root / 'home', allow_unsafe_fs=True)
        self.qcfg = QueueConfig(name='default', persistent_trees_enabled=True,
                                persistent_lake_targets=['+Verex'])
        self.cfg.queues['default'] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        raw = {'version': 1, 'persistent_tree': True, 'workspace': str(self.workspace), 'shards': [
            {'id': 'build', 'kind': 'build', 'cmd': ['lake', 'build', '+Verex'],
             'outputs': ['.lake'], 'idempotent': True},
            {'id': 'test', 'kind': 'task', 'cmd': ['true'], 'after': ['build'], 'idempotent': True}]}
        manifest, _ = validate_manifest(raw, queue_cfg=self.qcfg)
        self.store.submit_job(job_id='j', queue_name='default', who='Alice', team='default', prio='medium',
                              manifest=manifest)

    def reconcile(self):
        return reconcile_preparation(self.store, self.store.get_job('j'), self.cfg, self.qcfg, [])

    def test_no_persistent_worker_does_not_start_preparation(self):
        sources, blocked = reconcile_jobs(self.store, [self.store.get_job('j')], self.cfg, self.qcfg,
                                          History(), allow_new=False)
        self.assertEqual(sources, {})
        self.assertEqual(blocked, set())
        self.assertIsNone(self.store.get_persistent_preparation(job_id='j'))

    def test_qualified_single_host_job_prepares_without_spread_cost_gate(self):
        prep = self.reconcile()
        self.assertEqual(prep['state'], 'running')
        self.assertIsNotNone(self.store.get_job(preparation_job_id('j')))
        self.assertEqual(self.reconcile()['token'], prep['token'])

    def test_lake_identity_is_committed_with_exact_snapshot_and_survives_restart(self):
        self.assertEqual(self.reconcile()['state'], 'running')
        child = preparation_job_id('j')
        self.assertIn('--lake-identity', self.store.get_job(child)['manifest']['shards'][0]['cmd'])
        out = self.cfg.home / 'attempts' / 'default' / child / 'snapshot.1.out'
        out.mkdir(parents=True)
        dest = mirror.job_trees_dir(self.cfg.home / 'persistent-sources', 'j') / 'source'
        self.addCleanup(lambda: mirror.remove_tree(dest) if dest.exists() else None)
        receipt = prepare(root=str(self.cfg.home / 'persistent-mirror'), workspace=str(self.workspace), dest=str(dest),
                          job='j', out=out, max_files=100, lake_identity=True)
        self.store.update_job_state(job_id=child, state='done',
                                    shards=[{'shard_id': 'snapshot', 'state': 'done', 'attempts': 1}])
        prep = self.reconcile()
        self.assertEqual(prep['state'], 'done')
        identity = qualified_source_identity(self.store, queue='default', job='j', preparation=prep)
        self.assertEqual(identity, receipt['lake_compatibility'])
        self.assertIsNone(qualified_source_identity(self.store, queue='default', job='j',
                                                    preparation={**prep, 'snapshot': 'other'}))
        reopened = LocalStore(self.cfg)
        self.addCleanup(reopened.close)
        self.assertEqual(qualified_source_identity(reopened, queue='default', job='j', preparation=prep), identity)

    def test_disabled_or_unapproved_job_does_not_prepare(self):
        self.qcfg.persistent_trees_enabled = False
        self.assertIsNone(self.reconcile())
        self.qcfg.persistent_trees_enabled = True
        self.qcfg.persistent_lake_targets = ['+Other']
        self.assertIsNone(self.reconcile())
        self.assertIsNone(self.store.get_persistent_preparation(job_id='j'))

    def test_disabling_cancels_unbound_preparation(self):
        self.assertEqual(self.reconcile()['state'], 'running')
        self.qcfg.persistent_trees_enabled = False
        self.assertIsNone(self.reconcile())
        self.assertEqual(self.store.get_persistent_preparation(job_id='j')['state'], 'cancelled')

    def test_invalid_identity_receipt_cannot_complete_preparation(self):
        prep = self.reconcile()
        bad = {'job': 'j', 'snapshot': 'snapshot', 'path': str(self.root / 'frozen'),
               'duration_s': 1.0, 'source_bytes_copied': 1, 'snapshot_bytes': 1,
               'lake_compatibility': 'lake:not-a-digest'}
        with self.assertRaises(UsageError):
            self.store.finish_persistent_preparation(job_id='j', token=prep['token'], result=bad)
        self.assertEqual(self.store.get_persistent_preparation(job_id='j')['state'], 'running')

    def test_target_allowlist_configuration_is_explicit(self):
        self.assertEqual(_merge_queue_cfg('q', {}).persistent_lake_targets, [])
        self.assertEqual(_merge_queue_cfg('q', {'persistent_lake_targets': ['B', 'A', 'B']}).persistent_lake_targets,
                         ['A', 'B'])
        for value in ('A', [''], [1]):
            with self.assertRaises(ValueError):
                _merge_queue_cfg('q', {'persistent_lake_targets': value})


if __name__ == '__main__':
    unittest.main()
