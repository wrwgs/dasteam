from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import unittest

from dasteam.config import QueueConfig, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from dasteam.util import UsageError


class PersistentReservationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.workspace = self.root / 'source'
        self.workspace.mkdir()
        self.cfg = load_config(home=self.root / 'home', allow_unsafe_fs=True)
        self.qcfg = QueueConfig(name='default', persistent_trees_enabled=True, persistent_lake_targets=['+Verex'])
        self.cfg.queues['default'] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        raw = {'version': 1, 'persistent_tree': True, 'workspace': str(self.workspace), 'shards': [
            {'id': 'build', 'kind': 'build', 'cmd': ['lake', 'build', '+Verex'],
             'outputs': ['.lake'], 'idempotent': True},
            {'id': 'test', 'kind': 'task', 'cmd': ['true'], 'after': ['build'], 'idempotent': True}]}
        manifest, _ = validate_manifest(raw, queue_cfg=self.qcfg)
        self.store.submit_job(job_id='j', queue_name='default', who='Alice', team='default', prio='medium', manifest=manifest)
        self.assertTrue(self.store.create_persistent_preparation(job_id='j'))
        self.assertTrue(self.store.claim_persistent_preparation(job_id='j', token='prep'))
        self.compat = 'lake:' + 'a' * 64
        receipt = {'job': 'j', 'snapshot': 'source', 'path': str(self.root / 'frozen'), 'duration_s': 1,
                   'source_bytes_copied': 2, 'snapshot_bytes': 3, 'source_tree': 'b' * 40, 'lake_compatibility': self.compat}
        self.assertTrue(self.store.finish_persistent_preparation(job_id='j', token='prep', result=receipt))
        self.state('remote', 'host-a', 'boot-a')

    def state(self, worker, host, boot, reservations=None):
        self.store.set_queue_meta('default', worker_state_key(worker),
                                  {'host': host, 'boot': boot, 'host_trees': '/local/trees', 'persistent_trees': True,
                                   'persistent_reservations': reservations or {}})

    def claim(self, worker='remote', host='host-a', boot='boot-a'):
        return self.store.claim_persistent_reservation(job_id='j', worker=worker, host=host, boot=boot)

    @staticmethod
    def receipt(record, generation='a' * 32):
        return {'state': 'leased', 'generation': generation, 'lease_token': record['token'],
                **{k: record[k] for k in ('job', 'checkout', 'compatibility', 'host', 'boot')}}

    def test_job_deletion_cascades_preparation_and_reservation(self):
        self.assertIsNotNone(self.claim())
        with self.store._tx(write=True) as conn:
            conn.execute("DELETE FROM jobs WHERE id='j'")
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM persistent_preparations WHERE job_id='j'").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM persistent_attempt_tokens WHERE job_id='j'").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM queue_meta WHERE key LIKE 'persistent:%'").fetchone()[0], 0)

    def test_claim_is_durable_idempotent_and_ack_is_session_fenced(self):
        record = self.claim()
        self.assertIsNone(record['generation'])
        self.assertEqual(self.claim(), record)
        self.state('other', 'host-b', 'boot-b')
        self.assertIsNone(self.claim(worker='other', host='host-b', boot='boot-b'))
        bad = {**self.receipt(record), 'snapshot': 'ignored', 'boot': 'wrong'}
        self.state('remote', 'host-a', 'boot-a', {record['token']: bad})
        self.assertIsNone(self.store.acknowledge_persistent_reservation(job_id='j'))
        good = self.receipt(record)
        self.state('remote', 'host-a', 'boot-a', {record['token']: good})
        ack = self.store.acknowledge_persistent_reservation(job_id='j')
        self.assertEqual(ack['generation'], 'a' * 32)
        reopened = LocalStore(self.cfg)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.get_persistent_reservation(job_id='j'), ack)
        changed = self.receipt(record, generation='b' * 32)
        self.state('remote', 'host-a', 'boot-a', {record['token']: changed})
        self.assertIsNone(self.store.acknowledge_persistent_reservation(job_id='j'))
        self.state('remote', 'host-a', 'boot-new', {record['token']: good})
        self.assertIsNone(self.store.acknowledge_persistent_reservation(job_id='j'))

    def test_concurrent_hosts_cannot_reserve_one_job_twice(self):
        self.state('other', 'host-b', 'boot-b')
        choices = [('remote', 'host-a', 'boot-a'), ('other', 'host-b', 'boot-b')]
        with ThreadPoolExecutor(max_workers=2) as pool:
            rows = list(pool.map(lambda args: self.claim(*args), choices))
        self.assertEqual(sum(row is not None for row in rows), 1)
        self.assertEqual(self.store.get_persistent_reservation(job_id='j')['worker'], choices[rows.index(next(r for r in rows if r))][0])

    def test_placement_estimate_is_validated_and_survives_reopen(self):
        estimate = {'host': 'remote', 'wait_s': 1.5, 'run_s': 3.0,
                    'finish_s': {'remote': 4.5, 'other': None}, 'decided_at': 42.0}
        args = dict(job_id='j', worker='remote', host='host-a', boot='boot-a')
        with self.assertRaises(UsageError):
            self.store.claim_persistent_reservation(**args, placement={**estimate, 'wait_s': float('nan')})
        with self.assertRaises(UsageError):
            self.store.claim_persistent_reservation(**args, placement={**estimate, 'host': 'other'})
        record = self.store.claim_persistent_reservation(**args, placement=estimate)
        reopened = LocalStore(self.cfg)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.get_persistent_reservation(job_id='j')['placement'], estimate)
        self.assertEqual(self.store.claim_persistent_reservation(**args, placement=estimate), record)

    def test_unqualified_or_disabled_source_cannot_request_a_lease(self):
        self.qcfg.persistent_trees_enabled = False
        self.assertIsNone(self.claim())
        self.qcfg.persistent_trees_enabled = True
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE persistent_preparations SET compatibility=NULL WHERE job_id='j'")
        self.assertIsNone(self.claim())

    def test_cancelled_job_cannot_acknowledge(self):
        record = self.claim()
        self.state('remote', 'host-a', 'boot-a', {record['token']: self.receipt(record)})
        self.store.request_cancel(job_id='j')
        self.assertIsNone(self.store.acknowledge_persistent_reservation(job_id='j'))

    def test_changed_qualification_cannot_be_acknowledged(self):
        record = self.claim()
        self.state('remote', 'host-a', 'boot-a', {record['token']: self.receipt(record)})
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE persistent_preparations SET compatibility=? WHERE job_id='j'", ('lake:' + 'b' * 64,))
        self.assertIsNone(self.store.acknowledge_persistent_reservation(job_id='j'))

    def test_unbound_reservation_cannot_ack_after_approval_removed(self):
        record = self.claim()
        self.state('remote', 'host-a', 'boot-a', {record['token']: self.receipt(record)})
        self.qcfg.persistent_lake_targets = []
        self.assertIsNone(self.store.acknowledge_persistent_reservation(job_id='j'))

    def test_worker_must_advertise_support(self):
        self.store.set_queue_meta('default', worker_state_key('remote'),
                                  {'host': 'host-a', 'boot': 'boot-a', 'host_trees': '/local/trees'})
        self.assertIsNone(self.claim())


if __name__ == '__main__':
    unittest.main()
