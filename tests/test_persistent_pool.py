from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from dasteam.queue.persistent_pool import (HeldCgroup, PersistentTreePool, cgroup_process_attached, cgroup_process_attachment, cgroup_unit_stopped,
                                           persistent_attachment_evidence)
from dasteam.queue.runner import run_gate
from dasteam.queue.scheduler import TREE_UNUSABLE_EXIT
from dasteam.util import UsageError


class PersistentPoolTests(unittest.TestCase):
    def test_gate_binds_only_a_matching_effective_environment(self):
        from dasteam.queue.environment_identity import queue_origin_environment_identity
        from dasteam.queue.runner import _persistent_environment_matches
        from dasteam.queue.shard_environment import effective_shard_environment
        key = self.pool.environment_key(boot='boot-a')
        row = self.reserve()
        lease = {'generation': row['id'], 'owner': 'default/worker', 'job': 'job', 'token': 'token',
                 'attempt_token': 'attempt', 'boot': 'boot-a'}
        origin = {'QUEUE_ID': 'job'}
        env = {'QUEUE_ID': 'job', 'OTHER': 'kept'}
        actual = effective_shard_environment({'PATH': '/bin'}, who=None, explicit=env, source_tree=None)
        identity = queue_origin_environment_identity(actual, key=key, injected=origin)
        spec = {'token': 'attempt', 'env': env, 'tree': {'path': str(self.root / row['id']),
                'persistent_lease': lease, 'environment_proof': {'origin': origin, 'identity': identity, 'pool_limit': 2}}}
        with mock.patch('dasteam.platform.metrics.boot_id', return_value='boot-a'):
            self.assertFalse(_persistent_environment_matches(spec, {'PATH': '/different'}))
            self.assertTrue(_persistent_environment_matches(spec, {'PATH': '/bin'}))
            self.assertTrue(_persistent_environment_matches(spec, {'PATH': '/bin'}))
            self.assertFalse(_persistent_environment_matches({**spec, 'env': {**env, 'OTHER': 'changed'}}, {'PATH': '/bin'}))
            self.assertFalse(_persistent_environment_matches({**spec, 'token': 'other'}, {'PATH': '/bin'}))
    def test_environment_binding_is_lease_fenced_and_persistent(self):
        row = self.reserve()
        args = {'generation': row['id'], 'owner': 'default/worker', 'job': 'job', 'token': 'token',
                'boot': 'boot-a', 'identity': 'environment:' + 'a' * 64}
        with ThreadPoolExecutor(max_workers=2) as workers:
            self.assertEqual(list(workers.map(lambda _: self.pool.bind_environment(**args), range(2))), [True, True])
        self.assertFalse(self.pool.bind_environment(**{**args, 'identity': 'environment:' + 'b' * 64}))
        self.assertFalse(self.pool.bind_environment(**{**args, 'token': 'stale'}))
        with self.assertRaises(UsageError):
            self.pool.bind_environment(**{**args, 'identity': 'bad'})
        self.assertTrue(self.release(row))
        next_row = self.reserve(job='next', token='next-token')
        self.assertEqual(next_row['id'], row['id'])
        next_args = {**args, 'job': 'next', 'token': 'next-token'}
        self.assertTrue(self.pool.bind_environment(**next_args))
        self.assertFalse(self.pool.bind_environment(**{**next_args, 'identity': 'environment:' + 'b' * 64}))

    def test_existing_tree_without_environment_evidence_fails_closed(self):
        row = self.reserve()
        (self.root / row['id']).mkdir()
        self.assertFalse(self.pool.bind_environment(generation=row['id'], owner='default/worker',
                         job='job', token='token', boot='boot-a', identity='environment:' + 'a' * 64))

    def test_environment_key_is_durable_and_created_once_concurrently(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            keys = list(pool.map(lambda _: self.pool.environment_key(boot='boot-a'), range(2)))
        self.assertEqual(len(keys[0]), 32)
        self.assertEqual(keys[0], keys[1])
        reopened = PersistentTreePool(self.root, max_trees=2)
        self.assertEqual(reopened.environment_key(boot='boot-a'), keys[0])
        with closing(sqlite3.connect(self.root / 'pool.sqlite3')) as conn, conn:
            conn.execute("DELETE FROM pool_meta WHERE key='environment_key'")
        with self.assertRaisesRegex(UsageError, 'metadata is incomplete'):
            reopened.environment_key(boot='boot-a')

    def test_missing_environment_key_cannot_be_recreated_after_leases_exist(self):
        self.reserve()
        with self.assertRaisesRegex(UsageError, 'missing for a nonempty pool'):
            self.pool.environment_key(boot='boot-a')

    def test_environment_key_rejects_nonprivate_root_and_linked_database(self):
        self.root.chmod(0o755)
        with self.assertRaisesRegex(UsageError, 'not private'):
            self.pool.environment_key(boot='boot-a')
        self.root.chmod(0o700)
        alias = Path(self.tmp.name) / 'database-alias'
        os.link(self.root / 'pool.sqlite3', alias)
        with self.assertRaisesRegex(UsageError, 'not private'):
            self.pool.environment_key(boot='boot-a')
        alias.unlink()
        journal = self.root / 'pool.sqlite3-journal'
        journal.write_bytes(b'journal')
        os.link(journal, alias)
        with self.assertRaisesRegex(UsageError, 'not private'):
            self.pool.environment_key(boot='boot-a')

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / 'pool'
        self.pool = PersistentTreePool(self.root, max_trees=2)

    def reserve(self, job='job', token='token', checkout='checkout', compatibility='lake-a', boot='boot-a'):
        return self.pool.reserve(checkout=checkout, compatibility=compatibility, owner='default/worker', job=job, token=token, boot=boot)

    def release(self, row, job='job', token='token', boot='boot-a', valid=True, size=12):
        if valid:
            (self.root / row['id']).mkdir(exist_ok=True)
            (self.root / f"{row['id']}.json").write_text(json.dumps(
                {'job': job, 'compatibility': row['compatibility'], 'snapshot': 'snapshot'}))
        return self.pool.release(generation=row['id'], owner='default/worker', job=job, token=token, boot=boot, valid=valid, size_bytes=size)

    def test_concurrent_jobs_cannot_lease_same_checkout(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            rows = list(pool.map(lambda n: self.reserve(job=f'j{n}', token=f't{n}'), (1, 2)))
        self.assertEqual(sum(row is not None for row in rows), 1)
        [row] = [row for row in rows if row is not None]
        self.assertEqual(row['state'], 'leased')

    def test_release_reuse_and_fence_stale_tokens(self):
        row = self.reserve()
        self.assertEqual(self.reserve()['id'], row['id'])  # retry is idempotent
        self.assertFalse(self.release(row, token='wrong'))
        self.assertTrue(self.release(row))
        with self.assertRaises(UsageError):
            self.reserve()
        second = self.reserve(job='other', token='new')
        self.assertEqual(second['id'], row['id'])
        self.assertFalse(self.release(row))
        self.assertTrue(self.release(second, job='other', token='new', size=13))
        self.assertEqual(self.pool.list()[0]['size_bytes'], 13)

    def test_host_restart_quarantines_old_lease_and_blocks_checkout(self):
        row = self.reserve()
        pin = dict(generation=row['id'], checkout='checkout', compatibility='lake-a', owner='default/worker',
                   job='job', token='token', attempt_token='attempt', boot='boot-a')
        self.assertTrue(self.pool.pin_attempt(**pin))
        self.assertIsNone(self.reserve(job='next', token='next', boot='boot-b'))
        self.assertFalse(self.release(row, boot='boot-b'))
        [record] = self.pool.list()
        self.assertEqual(record['state'], 'quarantined')
        self.assertEqual(record['lease_job'], 'job')
        self.assertIsNone(self.pool.begin_eviction(token='evict', boot='boot-b'))
        self.assertFalse(self.pool.fence_old_boot(generation=row['id'], owner='default/worker', token='wrong', boot='boot-b'))
        self.assertTrue(self.pool.fence_old_boot(generation=row['id'], owner='default/worker', token='token', boot='boot-b'))
        self.assertFalse(self.release(row))
        self.assertEqual(self.pool.begin_eviction(token='evict', boot='boot-b')['id'], row['id'])

    def test_attempt_pin_and_lease_release_are_atomic(self):
        row = self.reserve()
        (self.root / row['id']).mkdir()
        pin = dict(generation=row['id'], checkout='checkout', compatibility='lake-a', owner='default/worker',
                   job='job', token='token', attempt_token='attempt', boot='boot-a')
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(self.pool.pin_attempt, **pin), executor.submit(self.release, row)]
            pinned, released = [future.result() for future in futures]
        self.assertEqual(sum((pinned, released)), 1)
        if pinned:
            self.assertEqual(self.pool.list_pins(owner='default/worker')[0]['token'], 'attempt')
            self.assertEqual(self.pool.list_pins(owner='other/worker'), [])
            unpin = dict(generation=row['id'], owner='default/worker', token='token',
                         attempt_token='attempt', boot='boot-a')
            self.assertFalse(self.pool.unpin_attempt(**{**unpin, 'token': 'stale'}))
            self.assertFalse(self.release(row))
            self.assertTrue(self.pool.unpin_attempt(**unpin))
            self.assertTrue(self.pool.unpin_attempt(**unpin))  # restart after unpin is idempotent
            self.assertEqual(self.pool.list_pins(owner='default/worker'), [])
            self.assertTrue(self.release(row))
            with self.assertRaises(UsageError):
                self.reserve(token='attempt')

    def test_limit_and_lru_eviction_require_directory_removal(self):
        a = self.reserve(checkout='a')
        self.assertTrue(self.pool.bind_environment(generation=a['id'], owner='default/worker', job='job',
                                                 token='token', boot='boot-a', identity='environment:' + 'a' * 64))
        self.assertTrue(self.release(a))
        b = self.reserve(checkout='b', job='b', token='b')
        self.assertTrue(self.release(b, job='b', token='b'))
        self.assertIsNone(self.reserve(checkout='c', job='c', token='c'))
        path = self.root / a['id']
        row = self.pool.begin_eviction(token='evict', boot='boot-a')
        self.assertEqual(row['id'], a['id'])
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='wrong'))
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='evict'))
        path.rmdir()
        sidecar = self.root / f"{a['id']}.json"
        sidecar.touch()
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='evict'))
        sidecar.unlink()
        staging = self.root / f".{a['id']}.source-interrupted"
        staging.mkdir()
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='evict'))
        staging.rmdir()
        fixed_stage = self.root / f".{a['id']}.source"
        fixed_stage.mkdir()
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='evict'))
        fixed_stage.rmdir()
        partial_stage = self.root / f".tmp-.{a['id']}.source-dead"
        partial_stage.mkdir()
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='evict'))
        partial_stage.rmdir()
        partial_marker = self.root / f"..{a['id']}.dirty.partial"
        partial_marker.touch()
        self.assertFalse(self.pool.finish_eviction(generation=a['id'], token='evict'))
        partial_marker.unlink()
        self.assertTrue(self.pool.finish_eviction(generation=a['id'], token='evict'))
        with closing(sqlite3.connect(self.root / 'pool.sqlite3')) as conn:
            self.assertIsNone(conn.execute('SELECT value FROM pool_meta WHERE key=?',
                                           ('environment:' + a['id'],)).fetchone())
        with self.assertRaises(UsageError):
            self.pool.begin_eviction(token='evict', boot='boot-a')
        self.assertIsNotNone(self.reserve(checkout='c', job='c', token='c'))

    def test_capacity_eviction_waits_for_busy_checkout_and_removes_oldest_idle(self):
        a = self.reserve(checkout='a')
        self.assertTrue(self.release(a))
        b = self.reserve(checkout='b', job='b', token='b')
        self.assertFalse(self.pool.evict_for_capacity(checkout='b', boot='boot-a'))
        self.assertEqual({row['id'] for row in self.pool.list()}, {a['id'], b['id']})
        self.assertTrue(self.pool.evict_for_capacity(checkout='c', boot='boot-a'))
        self.assertFalse((self.root / a['id']).exists())
        self.assertEqual([row['id'] for row in self.pool.list()], [b['id']])
        self.assertFalse(self.pool.evict_for_capacity(checkout='c', boot='boot-a'))

    def test_capacity_eviction_resumes_interrupted_removal(self):
        row = self.reserve()
        self.assertTrue(self.release(row))
        marked = self.pool.begin_eviction(token='interrupted', boot='boot-a')
        self.assertEqual(marked['id'], row['id'])
        stage = self.root / ('.' + row['id'] + '.source-partial')
        stage.mkdir()
        (stage / 'file').write_text('partial')
        self.assertTrue(self.pool.evict_for_capacity(checkout='other', boot='boot-a'))
        self.assertFalse(stage.exists())
        self.assertEqual(self.pool.list(), [])

    def test_concurrent_capacity_maintenance_evicts_at_most_one(self):
        first = self.reserve(checkout='a')
        self.assertTrue(self.release(first))
        second = self.reserve(checkout='b', job='b', token='b')
        self.assertTrue(self.release(second, job='b', token='b'))
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = list(workers.map(lambda _: self.pool.evict_for_capacity(checkout='c', boot='boot-a'), range(2)))
        self.assertEqual(sum(results), 1)
        self.assertEqual(len(self.pool.list()), 1)

    def test_ready_size_is_logical_and_becomes_unknown_during_next_lease(self):
        row = self.reserve()
        self.assertTrue(self.release(row))
        tree = self.root / row['id']
        (tree / 'one').write_bytes(b'abc')
        os.link(tree / 'one', tree / 'two')
        (tree / 'link').symlink_to(tree / 'one')
        self.assertTrue(self.pool.measure_ready_size(generation=row['id']))
        summary = self.pool.size_summary()
        self.assertEqual((summary['ready_size_known'], summary['ready_size_unknown'], summary['ready_logical_bytes']), (1, 0, 6))
        new = self.reserve(job='next', token='next')
        self.assertEqual(new['id'], row['id'])
        self.assertEqual(self.pool.size_summary()['ready'], 0)
        self.assertFalse(self.pool.measure_ready_size(generation=row['id']))
        self.assertTrue(self.release(new, job='next', token='next'))
        self.assertEqual(self.pool.size_summary()['ready_size_unknown'], 1)

    def test_size_sample_is_discarded_if_generation_is_released_again(self):
        row = self.reserve()
        real_walk = os.walk
        def interrupted(*args, **kwargs):
            yield from real_walk(*args, **kwargs)
            other = self.reserve(job='next', token='next')
            self.assertTrue(self.release(other, job='next', token='next'))
        with (mock.patch('dasteam.queue.persistent_pool.os.walk', side_effect=interrupted),
              mock.patch('dasteam.queue.persistent_pool.time.time', return_value=123.0)):
            self.assertTrue(self.release(row))
            self.assertFalse(self.pool.measure_ready_size(generation=row['id']))
        self.assertEqual(self.pool.size_summary()['ready_size_unknown'], 1)

    def test_invalid_release_quarantines_without_reuse(self):
        a = self.reserve()
        self.assertTrue(self.release(a, valid=False))
        b = self.reserve(job='other', token='other')
        self.assertNotEqual(a['id'], b['id'])
        self.assertEqual([r['state'] for r in self.pool.list()], ['quarantined', 'leased'])

    def test_reopened_pool_retains_running_lease(self):
        row = self.reserve()
        reopened = PersistentTreePool(self.root, max_trees=2)
        self.assertIsNone(reopened.reserve(checkout='checkout', compatibility='lake-a', owner='default/worker', job='new', token='new', boot='boot-a'))
        self.assertEqual(reopened.list()[0]['id'], row['id'])

    def test_generation_path_traversal_is_rejected(self):
        with self.assertRaises(UsageError):
            self.pool.finish_eviction(generation='../outside', token='token')
        with self.assertRaises(UsageError):
            self.reserve(boot='unknown')

    def test_dirty_or_missing_generation_cannot_be_released_as_ready(self):
        row = self.reserve()
        args = dict(generation=row['id'], owner='default/worker', job='job', token='token', boot='boot-a', valid=True, size_bytes=0)
        self.assertFalse(self.pool.release(**args))
        (self.root / row['id']).mkdir()
        (self.root / f"{row['id']}.json").write_text(json.dumps(
            {'job': 'job', 'compatibility': 'lake-a', 'snapshot': 'snapshot'}))
        (self.root / f".{row['id']}.dirty").touch()
        self.assertFalse(self.pool.release(**args))
        self.assertEqual(self.pool.list()[0]['state'], 'leased')

    def test_pool_rejects_network_storage_and_symlink_root(self):
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='nfs'):
            with self.assertRaises(UsageError):
                PersistentTreePool(Path(self.tmp.name) / 'network', max_trees=1)
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value=None):
            with self.assertRaises(UsageError):
                PersistentTreePool(Path(self.tmp.name) / 'unknown', max_trees=1)
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0x65735546'):
            with self.assertRaises(UsageError):
                PersistentTreePool(Path(self.tmp.name) / 'unqualified-fuse', max_trees=1)
        alias = Path(self.tmp.name) / 'alias'
        alias.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(UsageError):
            PersistentTreePool(alias, max_trees=1)

    def test_pool_refuses_inconsistent_limit_and_unknown_schema(self):
        with self.assertRaises(UsageError):
            PersistentTreePool(self.root, max_trees=3)
        with closing(sqlite3.connect(self.root / 'pool.sqlite3')) as conn, conn:
            conn.execute('PRAGMA user_version = 99')
        with self.assertRaises(UsageError):
            PersistentTreePool(self.root, max_trees=2)

    def test_missing_token_ledger_fails_closed(self):
        with closing(sqlite3.connect(self.root / 'pool.sqlite3')) as conn, conn:
            conn.execute('DROP TABLE used_tokens')
        with self.assertRaisesRegex(UsageError, 'metadata is incomplete'):
            PersistentTreePool(self.root, max_trees=2)

    def test_missing_registry_or_uninitialized_existing_root_fails_closed(self):
        (self.root / 'pool.sqlite3').unlink()
        with self.assertRaisesRegex(UsageError, 'metadata is missing'):
            PersistentTreePool(self.root, max_trees=2)
        other = Path(self.tmp.name) / 'existing'
        other.mkdir()
        with self.assertRaisesRegex(UsageError, 'metadata is missing'):
            PersistentTreePool(other, max_trees=2)

    def test_lease_validation_matches_identity_while_refresh_is_in_progress(self):
        row = self.reserve()
        args = dict(generation=row['id'], checkout='checkout', compatibility='lake-a',
                    owner='default/worker', job='job', token='token', boot='boot-a')
        self.assertTrue(self.pool.is_leased(**args))
        self.assertFalse(self.pool.is_leased(**{**args, 'token': 'stale'}))
        self.assertFalse(self.pool.is_leased(**{**args, 'compatibility': 'other'}))
        self.assertFalse(self.pool.is_leased(**{**args, 'owner': 'another-queue/worker'}))
        (self.root / f".{row['id']}.dirty").touch()
        self.assertTrue(self.pool.is_leased(**args))

    def test_only_valid_empty_cgroup_v2_is_positive_stop_evidence(self):
        group = Path(self.tmp.name) / 'cg'
        group.mkdir()
        events = group / 'cgroup.events'
        unit = {'backend': 'cgroupv2', 'cgroup': str(group)}
        st = group.stat()
        attachment = {'device': st.st_dev, 'inode': st.st_ino}
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0x63677270'):
            self.assertFalse(cgroup_unit_stopped(unit))
            for content in ('populated 1\n', 'populated 0\npopulated 1\n', 'populated 0 extra\n', ''):
                events.write_text(content)
                self.assertFalse(cgroup_unit_stopped(unit, attachment=attachment))
            events.write_text('populated 0\nfrozen 0\n')
            self.assertTrue(cgroup_unit_stopped(unit, attachment=attachment))
            self.assertFalse(cgroup_unit_stopped({'backend': 'posix', 'cgroup': str(group)}, attachment=attachment))
            events.unlink()
            outside = group.parent / 'outside-events'
            outside.write_text('populated 0\n')
            events.symlink_to(outside)
            self.assertFalse(cgroup_unit_stopped(unit, attachment=attachment))
            events.unlink()
            group.rename(group.with_name('old-cg'))
            group.mkdir()
            events.write_text('populated 0\n')
            self.assertFalse(cgroup_unit_stopped(unit, attachment=attachment))
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0xef53'):
            self.assertFalse(cgroup_unit_stopped(unit, attachment=attachment))

    def test_positive_attachment_requires_pid_in_cgroup_v2(self):
        group = Path(self.tmp.name) / 'cg'
        group.mkdir()
        procs = group / 'cgroup.procs'
        unit = {'backend': 'cgroupv2', 'cgroup': str(group)}
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0x63677270'):
            self.assertFalse(cgroup_process_attached(unit, 123))
            procs.write_text('1234\n567\n')
            self.assertFalse(cgroup_process_attached(unit, 123))
            procs.write_text('1234\n123\n')
            self.assertTrue(cgroup_process_attached(unit, 123))
            st = group.stat()
            self.assertEqual(cgroup_process_attachment(unit, 123), {'device': st.st_dev, 'inode': st.st_ino})
            self.assertFalse(cgroup_process_attached({'backend': 'posix', 'cgroup': str(group)}, 123))
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0xef53'):
            self.assertFalse(cgroup_process_attached(unit, 123))

    def test_held_cgroup_refuses_replacement_and_requires_matching_identity(self):
        group = Path(self.tmp.name) / 'held-cg'
        group.mkdir()
        events = group / 'cgroup.events'
        events.write_text('populated 1\n')
        unit = {'backend': 'cgroupv2', 'cgroup': str(group)}
        st = group.stat()
        identity = {'device': st.st_dev, 'inode': st.st_ino}
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0x63677270'):
            handle = HeldCgroup.open(unit)
            self.assertIsNotNone(handle)
            with handle:
                self.assertTrue(handle.matches(identity))
                self.assertFalse(handle.stopped(attachment=identity))
                events.write_text('populated 0\n')
                self.assertTrue(handle.stopped(attachment=identity))
                self.assertFalse(handle.stopped(attachment={'device': st.st_dev, 'inode': st.st_ino + 1}))
                events.unlink()
                outside = group.parent / 'outside-held-events'
                outside.write_text('populated 0\n')
                events.symlink_to(outside)
                self.assertFalse(handle.stopped(attachment=identity))
                events.unlink()
                events.write_text('populated 0\n')
                group.rename(group.with_name('held-cg-old'))
                group.mkdir()
                events.write_text('populated 0\n')
                self.assertFalse(handle.matches(identity))
                self.assertFalse(handle.stopped(attachment=identity))
            self.assertFalse(handle.matches(identity))
        with mock.patch('dasteam.queue.persistent_pool.fstype.fs_type', return_value='0xef53'):
            self.assertIsNone(HeldCgroup.open(unit))

    def test_persistent_gate_refuses_unverified_attachment(self):
        spec = Path(self.tmp.name) / 'spec.json'
        spec.write_text(json.dumps({'unit': {'backend': 'posix'}, 'tree': {'persistent': True}}))
        backend = mock.Mock()
        with (mock.patch('dasteam.queue.runner.os.read', return_value=b'g'),
              mock.patch('dasteam.queue.runner.os.open', return_value=37),
              mock.patch('dasteam.queue.runner.os.dup2'),
              mock.patch('dasteam.queue.runner.os.close'),
              mock.patch('dasteam.queue.runner.apply_process_nice'),
              mock.patch('dasteam.queue.runner._backend_from_unit', return_value=backend),
              mock.patch('dasteam.queue.persistent_pool.cgroup_process_attachment', return_value=None)):
            self.assertEqual(run_gate([str(spec), '--']), TREE_UNUSABLE_EXIT)
        backend.attach_current_process.assert_called_once()

    def test_attachment_evidence_binds_attempt_lease_and_cgroup(self):
        unit = {'backend': 'cgroupv2', 'cgroup': '/sys/fs/cgroup/queue/attempt'}
        lease = {'attempt_token': 'attempt', 'token': 'lease', 'generation': 'a' * 32, 'boot': 'boot-a'}
        attachment = {'device': 1, 'inode': 2}
        evidence = persistent_attachment_evidence(unit, 'attempt', lease, attachment)
        self.assertEqual(evidence['generation'], 'a' * 32)
        self.assertEqual(evidence['cgroup'], unit['cgroup'])
        self.assertEqual(evidence['cgroup_identity'], attachment)
        self.assertNotEqual(evidence['attempt_hash'], 'attempt')
        self.assertNotIn('lease', evidence['lease_hash'])
        self.assertIsNone(persistent_attachment_evidence(unit, 'other', lease, attachment))
        self.assertIsNone(persistent_attachment_evidence(unit, 'attempt', {**lease, 'boot': 'unknown'}, attachment))
        self.assertIsNone(persistent_attachment_evidence({'backend': 'posix'}, 'attempt', lease, attachment))
        self.assertIsNone(persistent_attachment_evidence(unit, 'attempt', lease, None))

    def test_gate_records_attachment_only_after_verified_tree_preparation(self):
        root = Path(self.tmp.name)
        tree = root / 'tree'
        tree.mkdir()
        compatibility = 'lake:' + 'a' * 64
        (root / 'tree.json').write_text(json.dumps({'job': 'job', 'snapshot': 'snap', 'compatibility': compatibility}))
        lease = {'attempt_token': 'attempt', 'token': 'lease', 'generation': 'a' * 32, 'boot': 'boot-a'}
        unit = {'backend': 'cgroupv2', 'cgroup': '/sys/fs/cgroup/queue/attempt'}
        attachment = {'device': 1, 'inode': 2}
        token = root / 'token.json'
        token.write_text(json.dumps({'token': 'attempt', 'unit': unit, 'receipt_path': str(root / 'receipt'),
            'cmd': ['true'], 'cwd': str(tree), 'env': {}, 'tree': {'persistent': True, 'sync': False,
            'path': str(tree), 'job': 'job', 'snapshot': 'snap', 'frozen_snapshot': 'snap',
            'compatibility': compatibility, 'persistent_lease': lease, 'source_tree': 'a' * 40}}))
        with (mock.patch('dasteam.queue.runner.os.read', return_value=b'g'),
              mock.patch('dasteam.queue.runner.os.dup2'), mock.patch('dasteam.queue.runner.os.chdir'),
              mock.patch('dasteam.queue.runner.os.execvpe'), mock.patch('dasteam.queue.runner.apply_process_nice'),
              mock.patch('dasteam.queue.runner.disable_transparent_hugepages', return_value=None),
              mock.patch('dasteam.queue.runner._backend_from_unit'),
              mock.patch('dasteam.queue.runner._persistent_environment_matches', return_value=True),
              mock.patch('dasteam.queue.persistent_pool.cgroup_process_attachment', return_value=attachment),
              mock.patch.dict(os.environ, {'ELAN_TOOLCHAIN': '', 'LEAN_SYSROOT': '', 'LEAN_PATH': ''})):
            self.assertEqual(run_gate([str(token), '--']), 127)
        prep = json.loads((root / 'receipt.tree-prep').read_text())
        self.assertEqual(prep['persistent_attachment'], persistent_attachment_evidence(unit, 'attempt', lease, attachment))
        self.assertEqual(prep['source_tree'], 'a' * 40)

    def test_gate_refuses_missing_environment_before_tree_refresh(self):
        root = Path(self.tmp.name)
        token = root / 'token.json'
        token.write_text(json.dumps({'token': 'attempt', 'unit': {'backend': 'cgroupv2'},
            'receipt_path': str(root / 'receipt'), 'cmd': ['true'], 'env': {},
            'tree': {'persistent': True, 'sync': True}}))
        with (mock.patch('dasteam.queue.runner.os.read', return_value=b'g'),
              mock.patch('dasteam.queue.runner.os.dup2'), mock.patch('dasteam.queue.runner.apply_process_nice'),
              mock.patch('dasteam.queue.runner.disable_transparent_hugepages', return_value=None),
              mock.patch('dasteam.queue.runner._backend_from_unit'),
              mock.patch('dasteam.queue.persistent_pool.cgroup_process_attachment', return_value={'device': 1, 'inode': 2}),
              mock.patch('dasteam.queue.mirror.refresh_persistent_source') as refresh,
              mock.patch.dict(os.environ, {'ELAN_TOOLCHAIN': '', 'LEAN_SYSROOT': '', 'LEAN_PATH': ''})):
            self.assertEqual(run_gate([str(token), '--']), TREE_UNUSABLE_EXIT)
        refresh.assert_not_called()
        prep = json.loads((root / 'receipt.tree-prep').read_text())
        self.assertFalse(prep['ok'])
        self.assertIn('environment', prep['reason'])


if __name__ == '__main__':
    unittest.main()
