import os
from pathlib import Path
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock
from dasteam.queue import mirror


class PersistentSourceRefreshTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.source = self.base / 'source'
        self.source.mkdir()
        self.store = self.base / 'mirror'
        self.tree = self.base / 'host' / 'tree'
        self.n = 0

    def freeze(self):
        self.n += 1
        frozen = self.base / f'frozen-{self.n}'
        snap, _ = mirror.MirrorStore(self.store).sync_tree(self.source, frozen)
        return frozen, snap

    def refresh(self, frozen, snapshot, job='job', compatibility='lake:test'):
        return mirror.refresh_persistent_source(self.store, frozen, self.tree, snapshot=snapshot, job=job,
                                                compatibility=compatibility)

    def test_refresh_changes_only_changed_sources_and_retains_outputs(self):
        (self.source / 'same').write_text('unchanged')
        (self.source / 'change').write_text('old')
        (self.source / 'gone').write_text('obsolete')
        (self.source / 'nested').mkdir()
        (self.source / 'nested' / 'unit').write_text('first')
        f1, s1 = self.freeze()
        self.refresh(f1, s1)
        for name in ('same', 'change'):
            os.utime(self.tree / name, ns=(1_000_000_000, 1_000_000_000))
        (self.tree / '.lake').mkdir()
        (self.tree / '.lake' / 'artifact').write_text('cache')
        (self.tree / 'nested' / 'target').mkdir()
        (self.tree / 'nested' / 'target' / 'artifact').write_text('nested cache')
        (self.source / 'change').write_text('new')
        (self.source / 'gone').unlink()
        (self.source / 'added').write_text('added')
        f2, s2 = self.freeze()
        with mock.patch.object(mirror.time, 'time_ns', return_value=2_000_000_000):
            result = self.refresh(f2, s2, job='next')
        self.assertEqual((self.tree / 'change').read_text(), 'new')
        self.assertEqual((self.tree / 'change').stat().st_mtime_ns, 2_000_000_000)
        self.assertEqual((self.tree / 'same').stat().st_mtime_ns, 1_000_000_000)
        self.assertFalse((self.tree / 'gone').exists())
        self.assertEqual((self.tree / 'added').read_text(), 'added')
        self.assertEqual((self.tree / '.lake' / 'artifact').read_text(), 'cache')
        self.assertEqual((self.tree / 'nested' / 'target' / 'artifact').read_text(), 'nested cache')
        self.assertEqual(result['snapshot'], s2)
        self.assertFalse((self.tree.parent / '.tree.dirty').exists())

    def test_wrong_snapshot_leaves_existing_tree_unchanged(self):
        (self.source / 'file').write_text('first')
        f1, s1 = self.freeze()
        self.refresh(f1, s1)
        (self.source / 'file').write_text('second')
        f2, _ = self.freeze()
        with self.assertRaises(mirror.MirrorError):
            self.refresh(f2, 'wrong-snapshot', job='next')
        self.assertEqual((self.tree / 'file').read_text(), 'first')
        self.assertFalse((self.tree.parent / '.tree.dirty').exists())

    def test_interrupted_update_is_quarantined(self):
        (self.source / 'file').write_text('first')
        f1, s1 = self.freeze()
        self.refresh(f1, s1)
        (self.source / 'file').write_text('second')
        f2, s2 = self.freeze()
        with mock.patch.object(mirror.shutil, 'copyfile', side_effect=OSError('injected')):
            with self.assertRaises(OSError):
                self.refresh(f2, s2, job='next')
        self.assertTrue((self.tree.parent / '.tree.dirty').exists())
        stage = self.tree.parent / '.tree.source'
        stage.mkdir()
        with self.assertRaisesRegex(mirror.MirrorError, 'dirty'):
            self.refresh(f2, s2, job='next')
        self.assertTrue(stage.is_dir())

    def test_clean_preparation_reclaims_one_abandoned_stage(self):
        (self.source / 'file').write_text('x')
        frozen, snap = self.freeze()
        stage = self.tree.parent / '.tree.source'
        stage.mkdir(parents=True)
        (stage / 'partial').write_text('abandoned')
        temporary = self.tree.parent / '.tmp-.tree.source-dead'
        temporary.mkdir()
        self.refresh(frozen, snap)
        self.assertFalse(stage.exists())
        self.assertFalse(temporary.exists())
        self.assertEqual((self.tree / 'file').read_text(), 'x')

    def test_removing_directory_with_retained_output_quarantines_tree(self):
        (self.source / 'pkg').mkdir()
        (self.source / 'pkg' / 'input').write_text('x')
        f1, s1 = self.freeze()
        self.refresh(f1, s1)
        (self.tree / 'pkg' / '.lake').mkdir()
        (self.tree / 'pkg' / '.lake' / 'output').write_text('preserve')
        (self.source / 'pkg' / 'input').unlink()
        (self.source / 'pkg').rmdir()
        f2, s2 = self.freeze()
        with self.assertRaisesRegex(mirror.MirrorError, 'retained build outputs'):
            self.refresh(f2, s2, job='next')
        self.assertEqual((self.tree / 'pkg' / '.lake' / 'output').read_text(), 'preserve')
        self.assertTrue((self.tree.parent / '.tree.dirty').exists())

    def test_overlapping_tree_and_store_are_rejected(self):
        (self.source / 'file').write_text('x')
        frozen, snap = self.freeze()
        with self.assertRaises(mirror.MirrorError):
            mirror.refresh_persistent_source(self.store, frozen, self.store / 'nested', snapshot=snap, job='job',
                                             compatibility='lake:test')

    def test_long_source_filename_does_not_make_an_oversized_temporary_name(self):
        name = 'x' * 240
        (self.source / name).write_text('content')
        frozen, snap = self.freeze()
        self.refresh(frozen, snap)
        self.assertEqual((self.tree / name).read_text(), 'content')

    def test_same_job_does_not_resync_or_delete_outputs_after_first_shard(self):
        (self.source / 'file').write_text('x')
        frozen, snap = self.freeze()
        self.assertFalse(self.refresh(frozen, snap)['reused'])
        (self.tree / 'generated').write_text('running shard output')
        self.assertTrue(self.refresh(frozen, snap)['reused'])
        self.assertEqual((self.tree / 'generated').read_text(), 'running shard output')
        self.assertFalse(self.refresh(frozen, snap, job='next-job')['reused'])
        self.assertFalse((self.tree / 'generated').exists())

    def test_concurrent_shards_prepare_once_for_same_job(self):
        (self.source / 'file').write_text('x')
        frozen, snap = self.freeze()
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda _: self.refresh(frozen, snap), range(2)))
        self.assertEqual(sorted(r['reused'] for r in results), [False, True])
        self.assertEqual((self.tree / 'file').read_text(), 'x')

    def test_job_snapshot_and_generation_compatibility_cannot_change(self):
        (self.source / 'file').write_text('first')
        frozen, snap = self.freeze()
        self.refresh(frozen, snap)
        (self.source / 'file').write_text('second')
        next_frozen, next_snap = self.freeze()
        with self.assertRaisesRegex(mirror.MirrorError, 'job snapshot changed'):
            self.refresh(next_frozen, next_snap)
        with self.assertRaisesRegex(mirror.MirrorError, 'compatibility changed'):
            self.refresh(next_frozen, next_snap, job='next', compatibility='lake:other')
        self.assertEqual((self.tree / 'file').read_text(), 'first')
        self.assertFalse((self.tree.parent / '.tree.dirty').exists())

    def test_relative_symlink_is_preserved_and_escape_is_quarantined(self):
        (self.source / 'file').write_text('x')
        os.symlink('file', self.source / 'link')
        frozen, snap = self.freeze()
        self.refresh(frozen, snap)
        self.assertEqual((self.tree / 'link').read_text(), 'x')
        (self.source / 'link').unlink()
        os.symlink('../../outside', self.source / 'link')
        frozen, snap = self.freeze()
        with self.assertRaisesRegex(mirror.MirrorError, 'symlink'):
            self.refresh(frozen, snap, job='next')
        self.assertTrue((self.tree.parent / '.tree.dirty').exists())

    def test_internal_symlink_works_when_tree_parent_has_a_symlink(self):
        (self.source / 'file').write_text('x')
        os.symlink('file', self.source / 'link')
        frozen, snap = self.freeze()
        host = self.base / 'host'
        host.mkdir()
        alias = self.base / 'host-alias'
        alias.symlink_to(host, target_is_directory=True)
        self.tree = alias / 'tree'
        self.refresh(frozen, snap)
        self.assertEqual((self.tree / 'link').read_text(), 'x')

    def test_source_shape_change_with_cached_outputs_quarantines_tree(self):
        (self.source / 'pkg').mkdir()
        (self.source / 'pkg' / 'input').write_text('x')
        frozen, snap = self.freeze()
        self.refresh(frozen, snap)
        (self.tree / 'pkg' / 'target').mkdir()
        (self.tree / 'pkg' / 'target' / 'artifact').write_text('keep')
        (self.source / 'pkg' / 'input').unlink()
        (self.source / 'pkg').rmdir()
        (self.source / 'pkg').write_text('new file')
        frozen, snap = self.freeze()
        with self.assertRaisesRegex(mirror.MirrorError, 'retained build outputs'):
            self.refresh(frozen, snap, job='next')
        self.assertEqual((self.tree / 'pkg' / 'target' / 'artifact').read_text(), 'keep')

    def test_retained_output_symlink_is_quarantined(self):
        (self.source / 'file').write_text('x')
        frozen, snap = self.freeze()
        self.refresh(frozen, snap)
        outside = self.base / 'outside'
        outside.mkdir()
        os.symlink(outside, self.tree / '.lake')
        with self.assertRaisesRegex(mirror.MirrorError, 'retained build output is a symlink'):
            self.refresh(frozen, snap, job='next')
        self.assertTrue((self.tree.parent / '.tree.dirty').exists())


if __name__ == '__main__':
    unittest.main()
