import json
import io
import os
from contextlib import redirect_stdout
from pathlib import Path
import socket
import sqlite3
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from dasteam.config import QueueConfig, _merge_queue_cfg, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics, boot_id
from dasteam.queue import mirror
from dasteam.queue.persistent_lake import lake_source_identity
from dasteam.queue.persistent_pool import PersistentTreePool
from dasteam.queue.runner import run_gate
from dasteam.queue.scheduler import TREE_UNUSABLE_EXIT
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore


class PersistentWorkerTests(unittest.TestCase):
    def test_worker_reports_ready_size_after_background_scan(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            qcfg = QueueConfig(persistent_trees_enabled=True)
            worker = QueueWorker(store, cfg, name='w', qcfg_override=qcfg,
                                 containment=PosixPgidBackend(), work_home=root / 'work')
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0:
                HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False))
            pool = PersistentTreePool(root / 'pool', max_trees=2)
            worker._persistent_pool = pool
            owner, boot = worker._persistent_owner(), boot_id()
            row = pool.reserve(checkout='/checkout', compatibility='lake:example', owner=owner,
                               job='job', token='lease', boot=boot)
            tree = pool.root / row['id']
            tree.mkdir()
            (tree / 'file').write_bytes(b'abc')
            (pool.root / (row['id'] + '.json')).write_text(json.dumps(
                {'job': 'job', 'compatibility': 'lake:example', 'snapshot': 'snap'}))
            self.assertTrue(pool.release(generation=row['id'], owner=owner, job='job', token='lease',
                                         boot=boot, valid=True, size_bytes=0))
            try:
                worker._start_persistent_maintenance(pool)
                worker._persistent_maintenance_thread.join(timeout=10)
                self.assertFalse(worker._persistent_maintenance_thread.is_alive())
                state = worker.tick()
                self.assertEqual(state['persistent_pool']['ready_logical_bytes'], 3)
                self.assertEqual(state['persistent_pool']['ready_size_unknown'], 0)
                if worker._persistent_maintenance_thread:
                    worker._persistent_maintenance_thread.join(timeout=10)
            finally:
                worker._release_lock()
                store.close()

    def test_workers_cli_reports_measured_persistent_pool_size(self):
        from dasteam.queue.cli import run_cli
        from dasteam.queue.worker import worker_state_key
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            pool = {'generations': 2, 'ready': 1, 'ready_size_known': 1,
                    'ready_size_unknown': 0, 'ready_logical_bytes': 1024 ** 3}
            store.set_queue_meta('default', worker_state_key('w'), {'t': time.time(), 'persistent_pool': pool})
            try:
                with (mock.patch.dict(os.environ, {'DASTEAM_URL': '', 'DASTEAM_TOKEN': ''}),
                      redirect_stdout(io.StringIO()) as output):
                    self.assertEqual(run_cli(['workers', '--home', str(cfg.home), '--json']), 0)
                self.assertEqual(json.loads(output.getvalue())['workers'][0]['persistent_pool'], pool)
                with (mock.patch.dict(os.environ, {'DASTEAM_URL': '', 'DASTEAM_TOKEN': ''}),
                      redirect_stdout(io.StringIO()) as output):
                    self.assertEqual(run_cli(['workers', '--home', str(cfg.home)]), 0)
                self.assertIn('1.00GiB logical (0 unmeasured)', output.getvalue())
            finally:
                store.close()

    def test_waiting_reservation_evicts_oldest_idle_generation_off_tick(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            qcfg = QueueConfig(persistent_trees_enabled=True, persistent_tree_limit=1)
            store = LocalStore(cfg)
            backend = PosixPgidBackend()
            backend.name = 'cgroupv2'
            worker = QueueWorker(store, cfg, name='worker', qcfg_override=qcfg, containment=backend,
                                 work_home=root / 'work', host_trees=root / 'trees', mirror_root=str(root / 'mirror'))
            request = {'job': 'old', 'checkout': str(root / 'old'), 'compatibility': 'lake:' + 'a' * 64,
                       'host': socket.gethostname(), 'boot': boot_id()}
            try:
                first = worker._persistent_reservations({'old-lease': request})['old-lease']
                self.assertEqual(first['state'], 'leased')
                pool = worker._get_persistent_pool(create=False)
                gen = first['generation']
                (pool.root / gen).mkdir()
                (pool.root / (gen + '.json')).write_text(json.dumps(
                    {'job': 'old', 'compatibility': request['compatibility'], 'snapshot': 'snapshot'}))
                self.assertTrue(pool.release(generation=gen, owner=worker._persistent_owner(), job='old',
                                             token='old-lease', boot=boot_id(), valid=True, size_bytes=0))
                new = {**request, 'job': 'new', 'checkout': str(root / 'new')}
                self.assertEqual(worker._persistent_reservations({'new-lease': new})['new-lease']['state'], 'waiting')
                worker._persistent_maintenance_thread.join(timeout=10)
                self.assertFalse(worker._persistent_maintenance_thread.is_alive())
                self.assertFalse((pool.root / gen).exists())
                result = worker._persistent_reservations({'new-lease': new})['new-lease']
                self.assertEqual(result['state'], 'leased')
                self.assertNotEqual(result['generation'], gen)
            finally:
                worker._release_lock()
                store.close()

    def test_completed_attempt_unpins_only_with_exact_fence(self):
        from dasteam.queue.persistent_pool import persistent_attachment_evidence
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'work')
            lease = {'generation': 'a' * 32, 'owner': 'owner', 'job': 'job', 'token': 'lease',
                     'attempt_token': 'attempt', 'boot': 'boot'}
            unit = {'backend': 'cgroupv2', 'cgroup': '/sys/fs/cgroup/example'}
            identity = {'device': 1, 'inode': 2}
            evidence = persistent_attachment_evidence(unit, 'attempt', lease, identity)
            receipt = {'token': 'attempt', 'tree_preparation': {'persistent_attachment': evidence}}
            held, proc, pool = mock.Mock(), mock.Mock(), mock.Mock()
            held.stopped.return_value = True
            proc.poll.return_value = 0
            pool.unpin_attempt.return_value = True
            entry = {'token': 'attempt', 'unit': unit, 'persistent_lease': lease,
                     'held_cgroup': held, 'runner_proc': proc}
            try:
                with mock.patch.object(worker, '_get_persistent_pool', return_value=pool):
                    self.assertTrue(worker._unpin_completed_attempt(entry, receipt))
                    pool.unpin_attempt.assert_called_once()
                    pool.reset_mock()
                    proc.poll.return_value = None
                    self.assertFalse(worker._unpin_completed_attempt(entry, receipt))
                    proc.poll.return_value = 0
                    wrong = {**evidence, 'lease_hash': '0' * 64}
                    self.assertFalse(worker._unpin_completed_attempt(entry, {**receipt,
                        'tree_preparation': {'persistent_attachment': wrong}}))
                    held.stopped.return_value = False
                    self.assertFalse(worker._unpin_completed_attempt(entry, receipt))
                    self.assertFalse(worker._unpin_completed_attempt({**entry, 'runner_proc': None}, receipt))
                    pool.unpin_attempt.assert_not_called()
            finally:
                worker._release_lock()
                store.close()

    def test_lease_released_only_after_terminal_job_and_no_pins(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'work')
            pool = PersistentTreePool(root / 'pool', max_trees=2)
            worker._persistent_pool = pool
            owner, boot = worker._persistent_owner(), boot_id()
            lease = pool.reserve(checkout='/checkout', compatibility='lake:example', owner=owner,
                                 job='job', token='lease', boot=boot)
            pin = {'generation': lease['id'], 'checkout': '/checkout', 'compatibility': 'lake:example',
                   'owner': owner, 'job': 'job', 'token': 'lease', 'attempt_token': 'attempt', 'boot': boot}
            self.assertTrue(pool.pin_attempt(**pin))
            (pool.root / lease['id']).mkdir()
            (pool.root / (lease['id'] + '.json')).write_text(json.dumps(
                {'job': 'job', 'compatibility': 'lake:example', 'snapshot': 'snap'}))
            try:
                with mock.patch.object(store, 'get_job', return_value={'queue_name': 'default', 'state': 'done'}):
                    worker._release_terminal_persistent_lease()
                    self.assertEqual(pool.list()[0]['state'], 'leased')
                    self.assertTrue(pool.unpin_attempt(generation=lease['id'], owner=owner, token='lease',
                                                       attempt_token='attempt', boot=boot))
                with mock.patch.object(store, 'get_job', return_value={'queue_name': 'default', 'state': 'running'}):
                    worker._release_terminal_persistent_lease()
                    self.assertEqual(pool.list()[0]['state'], 'leased')
                with mock.patch.object(store, 'get_job', return_value={'queue_name': 'other', 'state': 'done'}):
                    worker._release_terminal_persistent_lease()
                    self.assertEqual(pool.list()[0]['state'], 'leased')
                with mock.patch.object(store, 'get_job', return_value={'queue_name': 'default', 'state': 'done'}):
                    worker._release_terminal_persistent_lease()
                    self.assertEqual(pool.list()[0]['state'], 'ready')
            finally:
                worker._release_lock()
                store.close()

    def test_failed_and_cancelled_jobs_release_clean_generations(self):
        for terminal in ('failed', 'cancelled'):
            with self.subTest(terminal=terminal), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
                store = LocalStore(cfg)
                worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'work')
                pool = PersistentTreePool(root / 'pool', max_trees=1)
                worker._persistent_pool = pool
                owner, boot = worker._persistent_owner(), boot_id()
                lease = pool.reserve(checkout='/checkout', compatibility='lake:example', owner=owner,
                                     job='job', token='lease', boot=boot)
                (pool.root / lease['id']).mkdir()
                (pool.root / (lease['id'] + '.json')).write_text(json.dumps(
                    {'job': 'job', 'compatibility': 'lake:example', 'snapshot': 'snap'}))
                try:
                    with mock.patch.object(store, 'get_job', return_value={'queue_name': 'default', 'state': terminal}):
                        worker._release_terminal_persistent_lease()
                    self.assertEqual(pool.list()[0]['state'], 'ready')
                finally:
                    worker._release_lock()
                    store.close()

    def test_runner_leaves_persistent_unit_for_worker_cleanup(self):
        from dasteam.queue.runner import run_attempt
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for persistent in (False, True):
                with self.subTest(persistent=persistent):
                    prefix = 'persistent' if persistent else 'ordinary'
                    spec = {'token': prefix, 'claim_path': str(root / (prefix + '.claim')),
                            'receipt_path': str(root / (prefix + '.receipt')), 'log_path': str(root / (prefix + '.log')),
                            'cmd': [sys.executable, '-c', 'pass'], 'cwd': str(root), 'cores': 1,
                            'unit': {'backend': 'posix', 'token': prefix}}
                    if persistent:
                        spec['tree'] = {'persistent': True}
                    token = root / (prefix + '.token')
                    token.write_text(json.dumps(spec))
                    backend = PosixPgidBackend()
                    with (mock.patch('dasteam.queue.runner._backend_from_unit', return_value=backend),
                          mock.patch.object(backend, 'cleanup_unit') as cleanup):
                        self.assertEqual(run_attempt(token), 0)
                    self.assertEqual(cleanup.call_count, 0 if persistent else 1)
                    self.assertTrue((root / (prefix + '.receipt')).is_file())

    def test_completed_attempt_closes_held_cgroup_handle(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'work')
            metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
            receipt = root / 'receipt.json'
            receipt.write_text(json.dumps({'token': 'done', 'exit_code': 0, 'cpu_s': 0}))
            held = mock.Mock()
            worker._units['done'] = {'token': 'done', 'job_id': 'j', 'shard_id': 's', 'attempt': 1,
                'unit': {'backend': 'posix'}, 'claim_path': str(root / 'claim'), 'receipt_path': str(receipt),
                'log_path': str(root / 'log'), 'token_path': str(root / 'token'),
                'wreceipt_path': str(root / 'wreceipt'), 'shared_io': True, 'held_cgroup': held}
            backend = mock.Mock()
            order = []
            backend.kill_unit.side_effect = lambda *args, **kwargs: order.append('kill')
            held.close.side_effect = lambda: order.append('close')
            backend.cleanup_unit.side_effect = lambda *args: order.append('cleanup')
            try:
                with mock.patch('dasteam.queue.worker.backend_for_unit', return_value=backend):
                    worker.tick()
                held.close.assert_called_once()
                self.assertEqual(order, ['kill', 'close', 'cleanup'])
                self.assertNotIn('done', worker._units)
                self.assertIn('done', worker._receipts)
            finally:
                worker._release_lock()
                store.close()

    def test_completed_persistent_attempt_unpins_before_cgroup_cleanup(self):
        from dasteam.queue.persistent_pool import persistent_attachment_evidence
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'work')
            metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
            lease = {'generation': 'a' * 32, 'owner': 'owner', 'job': 'job', 'token': 'lease',
                     'attempt_token': 'done', 'boot': 'boot'}
            unit = {'backend': 'cgroupv2', 'cgroup': '/sys/fs/cgroup/example'}
            evidence = persistent_attachment_evidence(unit, 'done', lease, {'device': 1, 'inode': 2})
            receipt = root / 'receipt.json'
            receipt.write_text(json.dumps({'token': 'done', 'exit_code': 0, 'cpu_s': 0,
                                            'tree_preparation': {'persistent_attachment': evidence}}))
            held, proc, backend, pool = mock.Mock(), mock.Mock(), mock.Mock(), mock.Mock()
            proc.poll.return_value = 0
            order = []
            backend.kill_unit.side_effect = lambda *args, **kwargs: order.append('kill')
            held.stopped.side_effect = lambda **kwargs: order.append('stopped') or True
            pool.unpin_attempt.side_effect = lambda **kwargs: order.append('unpin') or True
            held.close.side_effect = lambda: order.append('close')
            backend.cleanup_unit.side_effect = lambda *args: order.append('cleanup')
            pool.list.return_value = []
            worker._units['done'] = {'token': 'done', 'job_id': 'job', 'shard_id': 's', 'attempt': 1,
                'unit': unit, 'claim_path': str(root / 'claim'), 'receipt_path': str(receipt),
                'log_path': str(root / 'log'), 'token_path': str(root / 'token'),
                'wreceipt_path': str(root / 'wreceipt'), 'shared_io': True, 'held_cgroup': held,
                'persistent_lease': lease, 'runner_proc': proc}
            try:
                with (mock.patch('dasteam.queue.worker.backend_for_unit', return_value=backend),
                      mock.patch.object(worker, '_get_persistent_pool', return_value=pool)):
                    worker.tick()
                self.assertEqual(order, ['kill', 'stopped', 'unpin', 'close', 'cleanup'])
            finally:
                worker._release_lock()
                store.close()

    def test_worker_refuses_missing_handle_and_closes_it_on_spawn_failure(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            workspace = root / 'workspace'
            workspace.mkdir()
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            qcfg = QueueConfig(persistent_trees_enabled=True)
            worker = QueueWorker(store, cfg, name='w', qcfg_override=qcfg, containment=PosixPgidBackend(),
                                 work_home=root / 'work', host_trees=root / 'trees', mirror_root=str(root / 'mirror'))
            pool = mock.Mock()
            pool.root = root / 'pool'
            pool.pin_attempt.return_value = True
            pool.environment_key.return_value = b'k' * 32
            marker = {'generation': 'a' * 32, 'checkout': os.path.realpath(workspace),
                      'compatibility': 'lake:' + 'a' * 64, 'host': socket.gethostname(), 'boot': boot_id(),
                      'lease_token': 'lease'}
            spec = {'token': 'no-handle', 'job_id': 'job', 'shard_id': 'build', 'cmd': ['true'],
                    'cwd': str(workspace), 'tree': 'host', 'tree_sync': True, 'workspace': str(workspace),
                    'frozen_source': str(root / 'frozen'), 'frozen_snapshot': 'snapshot',
                    'frozen_tree_id': 'tree', 'persistent_tree': marker}
            try:
                with (mock.patch.object(worker, '_get_persistent_pool', return_value=pool),
                      mock.patch('dasteam.queue.persistent_pool.HeldCgroup.open', return_value=None),
                      mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn):
                    worker._spawn_attempt(spec, time.time())
                spawn.assert_not_called()
                self.assertEqual(worker._receipts['no-handle']['exit_code'], TREE_UNUSABLE_EXIT)
                held = mock.Mock(identity={'device': 1, 'inode': 2})
                with (mock.patch.object(worker, '_get_persistent_pool', return_value=pool),
                      mock.patch.object(worker, 'queue_environment_origin', return_value={}),
                      mock.patch('dasteam.queue.persistent_pool.HeldCgroup.open', return_value=held),
                      mock.patch('dasteam.queue.worker.subprocess.Popen', side_effect=OSError('spawn failed'))):
                    with self.assertRaises(OSError):
                        worker._spawn_attempt({**spec, 'token': 'spawn-fail'}, time.time())
                held.close.assert_called_once()
                self.assertNotIn('spawn-fail', worker._units)
            finally:
                worker._release_lock()
                store.close()

    def test_existing_persistent_tree_rechecks_toolchain_overrides(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            token = root / 'token'
            token.write_text(json.dumps({'unit': {}, 'receipt_path': str(root / 'receipt'),
                'tree': {'persistent': True, 'sync': False}, 'env': {'ELAN_TOOLCHAIN': 'different'},
                'cmd': [sys.executable, '-c', 'pass']}))
            rc, executed, output = self.verified_gate(token)
            self.assertEqual(rc, TREE_UNUSABLE_EXIT)
            self.assertFalse(executed)
            self.assertIn('toolchain override is not qualified', output)

    def test_worker_only_advertises_persistence_with_cgroup_containment(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            backend = PosixPgidBackend()
            worker = QueueWorker(store, cfg, name='worker', qcfg_override=QueueConfig(persistent_trees_enabled=True),
                                 containment=backend, work_home=root / 'work', host_trees=root / 'trees',
                                 mirror_root=str(root / 'mirror'))
            metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
            worker.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
            try:
                self.assertNotIn('persistent_trees', worker.tick())
                self.assertEqual(worker._persistent_reservations({'lease': {}}), {})
                backend.name = 'cgroupv2'
                self.assertTrue(worker.tick()['persistent_trees'])
                with mock.patch('dasteam.queue.worker.boot_id', return_value='unknown'):
                    self.assertNotIn('persistent_trees', worker.tick())
            finally:
                worker._release_lock()
                store.close()

    def verified_gate(self, token):
        """Exercise tree preparation without requiring a delegated test cgroup."""
        real_read = os.read
        output = io.StringIO()
        with (mock.patch('dasteam.queue.runner.os.read',
                         side_effect=lambda fd, count: b'g' if fd == 0 and count == 1 else real_read(fd, count)),
              mock.patch('dasteam.queue.runner.os.dup2'),
              mock.patch('dasteam.queue.runner.os.chdir'),
              mock.patch('dasteam.queue.runner.os.execvpe') as execute,
              mock.patch('dasteam.queue.runner.apply_process_nice'),
              mock.patch('dasteam.queue.runner.disable_transparent_hugepages', return_value=None),
              mock.patch('dasteam.queue.runner._backend_from_unit') as backend,
              mock.patch('dasteam.queue.runner._persistent_environment_matches', return_value=True),
              mock.patch('dasteam.queue.persistent_pool.cgroup_process_attachment', return_value={'device': 1, 'inode': 2}),
              mock.patch.dict(os.environ, {'ELAN_TOOLCHAIN': '', 'LEAN_SYSROOT': '', 'LEAN_PATH': ''}),
              redirect_stdout(output)):
            rc = run_gate([str(token), '--'])
        backend.return_value.attach_current_process.assert_called_once()
        return rc, execute.called, output.getvalue()

    def test_persistent_switch_defaults_off_and_limit_must_be_positive(self):
        self.assertFalse(QueueConfig().persistent_trees_enabled)
        self.assertTrue(_merge_queue_cfg('q', {'persistent_trees_enabled': True}).persistent_trees_enabled)
        for value in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                _merge_queue_cfg('q', {'persistent_tree_limit': value})

    def test_default_hostname_cannot_own_a_persistent_pool(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            workspace = root / 'workspace'
            workspace.mkdir()
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, qcfg_override=QueueConfig(persistent_trees_enabled=True),
                                 containment=PosixPgidBackend(), work_home=root / 'work',
                                 host_trees=root / 'trees', mirror_root=str(root / 'mirror'))
            try:
                spec = {'token': 'unstable', 'job_id': 'j', 'shard_id': 'build', 'cmd': ['true'],
                        'tree': 'host', 'workspace': str(workspace), 'frozen_source': str(root / 'frozen'),
                        'frozen_snapshot': 'snapshot', 'frozen_tree_id': 'logical',
                        'persistent_tree': {'checkout': os.path.realpath(workspace), 'compatibility': 'lake:x',
                                            'host': socket.gethostname(), 'boot': boot_id()}}
                with mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn:
                    worker._spawn_attempt(spec, time.time())
                spawn.assert_not_called()
                self.assertIn('unqualified persistent tree', worker._receipts['unstable']['log_tail'])
            finally:
                worker._release_lock()
                store.close()

    def test_reservation_handshake_is_idempotent_and_allows_parallel_checkout(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            qcfg = QueueConfig(persistent_trees_enabled=True)
            store = LocalStore(cfg)
            backend = PosixPgidBackend()
            backend.name = 'cgroupv2'  # This test exercises the lease protocol without launching a shard.
            worker = QueueWorker(store, cfg, name='mac2', qcfg_override=qcfg, containment=backend,
                                 work_home=root / 'work', host_trees=root / 'trees', mirror_root=str(root / 'mirror'))
            try:
                request = {'job': 'j', 'checkout': str(root / 'workspace'), 'compatibility': 'lake:' + 'a' * 64,
                           'host': socket.gethostname(), 'boot': boot_id()}
                first = worker._persistent_reservations({'lease1': request})
                self.assertEqual(first['lease1']['state'], 'leased')
                # The key must exist before the first generation: a pool with
                # generations and no key deliberately refuses replacement.
                key = worker._get_persistent_pool(create=False).environment_key(boot=boot_id())
                self.assertEqual(len(key), 32)
                second = worker._persistent_reservations({'lease1': request})
                self.assertEqual(second['lease1']['generation'], first['lease1']['generation'])
                other = {**request, 'job': 'other'}
                responses = worker._persistent_reservations({'lease1': request, 'lease2': other})
                # The cursor may visit either request first; a second tick
                # guarantees that both responses have been examined.
                responses = worker._persistent_reservations({'lease1': request, 'lease2': other})
                self.assertEqual(responses['lease1']['state'], 'leased')
                self.assertEqual(responses['lease2']['state'], 'leased')
                self.assertNotEqual(responses['lease1']['generation'], responses['lease2']['generation'])
                mutated = {**request, 'job': 'wrong'}
                rejected = worker._persistent_reservations({'lease1': mutated})
                self.assertEqual(rejected['lease1']['state'], 'rejected')
                extra = worker._persistent_reservations({'lease1': {**request, 'extra': 'not allowed'}})
                self.assertEqual(extra['lease1']['state'], 'rejected')
                qcfg.persistent_trees_enabled = False
                self.assertEqual(worker._persistent_reservations({'lease1': request}), {})
                self.assertEqual(worker._get_persistent_pool(create=False).list()[0]['state'], 'leased')
            finally:
                worker._release_lock()
                store.close()

    def test_worker_requires_flag_exact_local_lease_and_uses_separate_pool_tree(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            workspace = root / 'workspace'
            workspace.mkdir()
            (workspace / 'file').write_text('source')
            (workspace / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
            frozen = root / 'frozen'
            rec = mirror.freeze_job_source(root / 'mirror', workspace, frozen, job='parent')
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            qcfg = QueueConfig(name='default')
            store = LocalStore(cfg)
            trees = root / 'trees'
            worker = QueueWorker(store, cfg, name='mac2', qcfg_override=qcfg, containment=PosixPgidBackend(),
                                 work_home=root / 'work', host_trees=trees, mirror_root=str(root / 'mirror'))
            try:
                host, boot = socket.gethostname(), boot_id()
                pool_root = trees.parent / '.dasteam-persistent'
                compatibility = lake_source_identity(frozen)
                owner = worker._persistent_owner()
                marker = dict(generation='0' * 32, checkout=os.path.realpath(workspace),
                              compatibility=compatibility, host=host, boot=boot, lease_token='lease')
                spec = {'token': 'disabled', 'job_id': 'parent', 'shard_id': 'build',
                        'cmd': [sys.executable, '-c', "print(open('file').read())"], 'cwd': str(workspace),
                        'tree': 'host', 'tree_sync': True, 'workspace': str(workspace),
                        'frozen_source': str(frozen), 'frozen_snapshot': rec['snapshot'],
                        'frozen_tree_id': 'logical', 'persistent_tree': marker}
                with mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn:
                    worker._spawn_attempt(spec, time.time())
                spawn.assert_not_called()
                self.assertIn('pool is unavailable', worker._receipts['disabled']['log_tail'])
                self.assertFalse(pool_root.exists())
                pool = PersistentTreePool(pool_root, max_trees=4)
                pool.environment_key(boot=boot)
                lease = pool.reserve(checkout=os.path.realpath(workspace), compatibility=compatibility,
                                     owner=owner, job='parent', token='lease', boot=boot)
                marker['generation'] = lease['id']
                qcfg.persistent_trees_enabled = True
                bad = {**spec, 'token': 'bad', 'persistent_tree': {**marker, 'lease_token': 'wrong'}}
                with mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn:
                    worker._spawn_attempt(bad, time.time())
                spawn.assert_not_called()
                self.assertIn('lease is unavailable', worker._receipts['bad']['log_tail'])
                for label, key, value in (('wrong-host', 'host', host + '-other'),
                                          ('wrong-boot', 'boot', boot + '-old'),
                                          ('wrong-kind', 'compatibility', 'cargo:toolchain')):
                    bad = {**spec, 'token': label, 'persistent_tree': {**marker, key: value}}
                    with mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn:
                        worker._spawn_attempt(bad, time.time())
                    spawn.assert_not_called()
                    self.assertIn('persistent tree refused', worker._receipts[label]['log_tail'])
                busy = {**spec, 'token': 'busy'}
                with mock.patch.object(PersistentTreePool, 'is_leased', side_effect=sqlite3.OperationalError('database is locked')):
                    with mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn:
                        worker._spawn_attempt(busy, time.time())
                spawn.assert_not_called()
                self.assertNotIn('busy', worker._receipts)
                self.assertNotIn('busy', worker._done_tokens)
                self.assertNotIn('busy', worker._units)
                worker._persistent_retry_at = 0.0
                from dasteam.queue.shard_environment import dispatcher_queue_environment
                from dasteam.queue.runner import _persistent_environment_matches
                good = {**spec, 'token': 'good', 'attempt': 1, 'cores': 1,
                        'env': dispatcher_queue_environment(job='parent', shard='build', attempt=1,
                                                            token='good', jobs='1', out=None)}
                held = mock.Mock(identity={'device': 1, 'inode': 2})
                with (mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn,
                      mock.patch('dasteam.queue.persistent_pool.HeldCgroup.open', return_value=held)):
                    worker._spawn_attempt(good, time.time())
                entry = worker._units['good']
                self.assertIs(entry['held_cgroup'], held)
                payload = json.loads(Path(entry['token_path']).read_text())
                self.assertTrue(_persistent_environment_matches(payload, spawn.call_args.kwargs['env']))
                self.assertEqual(Path(payload['tree']['path']), pool_root / lease['id'])
                self.assertEqual(payload['tree']['job'], 'parent')
                self.assertTrue(payload['tree']['persistent'])
                self.assertEqual(payload['tree']['persistent_lease']['attempt_token'], 'good')
                Path(entry['claim_path']).write_text('{}')
                worker._close_held_cgroup(entry)  # a worker restart cannot retain a live descriptor
                held.close.assert_called_once()
                worker._units.clear()
                worker._rehydrate_existing()
                entry = worker._units['good']
                self.assertEqual(entry['persistent_lease'], payload['tree']['persistent_lease'])
                self.assertNotIn('held_cgroup', entry)
                Path(entry['claim_path']).unlink()
                rc, executed, _ = self.verified_gate(Path(entry['token_path']))
                self.assertEqual(rc, 127)  # the mocked exec returns instead of replacing the process
                self.assertTrue(executed)
                self.assertEqual((pool_root / lease['id'] / 'file').read_text(), 'source')
                record = mirror.tree_record(pool_root / lease['id'])
                self.assertEqual((record['job'], record['compatibility']), ('parent', compatibility))
                self.assertEqual(pool.list_pins(owner=owner)[0]['token'], 'good')
                # The runner is complete, but no recovery-aware unpin path is
                # wired yet; the pool must still refuse to release the lease.
                self.assertFalse(pool.release(generation=lease['id'], owner=owner, job='parent',
                                              token='lease', boot=boot, valid=True, size_bytes=1))
                worker._units.clear()
                self.assertEqual(worker._tree_snapshots().get('parent'), rec['snapshot'])
                qcfg.persistent_trees_enabled = False
                self.assertEqual(worker._tree_snapshots().get('parent'), rec['snapshot'])
                continued = {**spec, 'token': 'continued', 'attempt': 1, 'cores': 1,
                             'env': dispatcher_queue_environment(job='parent', shard='build', attempt=1,
                                                                 token='continued', jobs='1', out=None)}
                continued_handle = mock.Mock(identity={'device': 1, 'inode': 2})
                with (mock.patch('dasteam.queue.worker.subprocess.Popen'),
                      mock.patch('dasteam.queue.persistent_pool.HeldCgroup.open', return_value=continued_handle)):
                    worker._spawn_attempt(continued, time.time())
                self.assertIn('continued', worker._units)
                worker._close_held_cgroup(worker._units['continued'])
                continued_handle.close.assert_called_once()
                worker._units.clear()
                dirty = pool_root / f".{lease['id']}.dirty"
                dirty.touch()
                self.assertNotIn('parent', worker._tree_snapshots())
                dirty.unlink()
                worker._remove_job_trees(set())
                if worker._trash_thread:
                    worker._trash_thread.join(10)
                self.assertTrue((pool_root / lease['id']).is_dir())
            finally:
                worker._release_lock()
                store.close()
                if frozen.exists():
                    mirror.remove_tree(frozen)

    def test_runner_rejects_mismatched_frozen_toolchain_before_command(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / 'source'
            source.mkdir()
            (source / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
            frozen = root / 'frozen'
            rec = mirror.freeze_job_source(root / 'mirror', source, frozen, job='j')
            dest = root / 'tree'
            marker = root / 'ran'
            payload = {
                'token': 'attempt', 'claim_path': str(root / 'claim'),
                'receipt_path': str(root / 'receipt'), 'log_path': str(root / 'log'),
                'cmd': [sys.executable, '-c', f"open({str(marker)!r}, 'w').write('bad')"],
                'cwd': str(dest), 'cores': 1, 'unit': {}, 'timeout_s': 10,
                'tree_prepare_timeout_s': 30,
                'tree': {'root': str(root / 'mirror'), 'workspace': str(frozen), 'path': str(dest),
                         'job': 'j', 'sync': True, 'persistent': True, 'snapshot': rec['snapshot'],
                         'frozen_snapshot': rec['snapshot'], 'compatibility': 'lake:' + '0' * 64},
            }
            token = root / 'token'
            token.write_text(json.dumps(payload))
            try:
                rc, executed, output = self.verified_gate(token)
                self.assertEqual(rc, TREE_UNUSABLE_EXIT)
                self.assertFalse(executed)
                self.assertFalse(marker.exists())
                self.assertIn('toolchain identity does not match', output)
            finally:
                mirror.remove_tree(frozen)


if __name__ == '__main__':
    unittest.main()
