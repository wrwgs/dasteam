from pathlib import Path
import tempfile
import unittest

from dasteam.queue.mirror import MirrorError
from dasteam.queue.persistent_lake import lake_environment_allowed, lake_manifest_eligible, lake_source_identity
from dasteam.queue.manifest import validate_manifest
from dasteam.util import UsageError


class PersistentLakeIdentityTests(unittest.TestCase):
    def test_persistent_tree_is_an_explicit_per_job_boolean(self):
        raw = {'version': 1, 'shards': [{'id': 'task', 'cmd': ['true'], 'after': []}]}
        normalized, _ = validate_manifest(raw, check_paths=False)
        self.assertNotIn('persistent_tree', normalized)
        normalized, _ = validate_manifest({**raw, 'persistent_tree': True}, check_paths=False)
        self.assertIs(normalized['persistent_tree'], True)
        with self.assertRaises(UsageError):
            validate_manifest({**raw, 'persistent_tree': 'true'}, check_paths=False)

    def test_manifest_qualification_requires_explicit_lake_targets_and_isolated_writes(self):
        build = {'id': 'build', 'kind': 'build', 'idempotent': True, 'cwd': '/repo',
                 'cmd': ['lake', 'build', '+Verex'], 'writes': ['/repo/.lake'], 'inputs': [], 'after': []}
        task = {'id': 'test', 'kind': 'task', 'idempotent': True, 'cwd': '/repo',
                'cmd': ['true'], 'writes': [], 'inputs': [], 'after': ['build']}
        manifest = {'workspace': '/repo', 'persistent_tree': True, 'shards': [build, task]}
        approved = frozenset({'+Verex'})
        self.assertTrue(lake_manifest_eligible(manifest, approved_targets=approved))
        self.assertFalse(lake_manifest_eligible({**manifest, 'persistent_tree': False}, approved_targets=approved))
        self.assertFalse(lake_manifest_eligible({**manifest, 'persistent_tree': 1}, approved_targets=approved))
        for change in ({'cmd': ['bash', '-c', 'lake build +Verex']},
                       {'cmd': ['lake', 'build']}, {'cmd': ['lake', 'build', '--help']},
                       {'cmd': ['lake', 'build', '+Other']}, {'cmd': ['cargo', 'build', '+Verex']},
                       {'writes': ['/repo/target']}, {'writes': ['/repo']},
                       {'writes': ['/repo/.lake/../other']}, {'env': {'PATH': '/other'}}, {'env': []},
                       {'idempotent': False}):
            with self.subTest(change=change):
                candidate = {**manifest, 'shards': [{**build, **change}, task]}
                self.assertFalse(lake_manifest_eligible(candidate, approved_targets=approved))
        self.assertFalse(lake_manifest_eligible(manifest, approved_targets=frozenset()))
        self.assertFalse(lake_manifest_eligible({**manifest, 'shards': [task]}, approved_targets=approved))

    def test_toolchain_environment_overrides_are_not_qualified(self):
        self.assertTrue(lake_environment_allowed({}, {}))
        self.assertFalse(lake_environment_allowed({'ELAN_TOOLCHAIN': 'other'}, {}))
        self.assertFalse(lake_environment_allowed({}, {'LEAN_PATH': '/mutable'}))
        self.assertTrue(lake_environment_allowed({'LEAN_SYSROOT': '/other'}, {'LEAN_SYSROOT': ''}))

    def test_identity_tracks_all_pinned_package_toolchains(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
            pkg = root / 'package'
            pkg.mkdir()
            (pkg / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
            first = lake_source_identity(root)
            self.assertTrue(first.startswith('lake:'))
            self.assertEqual(first, lake_source_identity(root))
            (pkg / 'lean-toolchain').write_text('leanprover/lean4:v4.37.0\n')
            self.assertNotEqual(first, lake_source_identity(root))

    def test_parent_symlink_does_not_make_internal_links_look_external(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            parent = base / 'parent'
            parent.mkdir()
            root = parent / 'source'
            root.mkdir()
            (root / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
            (root / 'package').mkdir()
            (root / 'alias').symlink_to('package', target_is_directory=True)
            alternate = base / 'alternate'
            alternate.symlink_to(parent, target_is_directory=True)
            self.assertEqual(lake_source_identity(root), lake_source_identity(alternate / 'source'))

    def test_missing_unpinned_or_symlinked_declarations_are_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with self.assertRaises(MirrorError):
                lake_source_identity(root)
            path = root / 'lean-toolchain'
            path.write_text('stable\n')
            with self.assertRaises(MirrorError):
                lake_source_identity(root)
            path.unlink()
            real = root / 'real'
            real.write_text('leanprover/lean4:v4.36.0\n')
            path.symlink_to('real')
            with self.assertRaises(MirrorError):
                lake_source_identity(root)

    def test_internal_package_symlink_is_allowed_but_escape_is_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / 'source'
            root.mkdir()
            (root / 'lean-toolchain').write_text('leanprover/lean4:v4.36.0\n')
            (root / 'package').mkdir()
            (root / 'alias').symlink_to('package', target_is_directory=True)
            self.assertTrue(lake_source_identity(root).startswith('lake:'))
            (root / 'alias').unlink()
            outside = Path(td) / 'outside'
            outside.mkdir()
            (root / 'alias').symlink_to('../outside', target_is_directory=True)
            with self.assertRaises(MirrorError):
                lake_source_identity(root)


if __name__ == '__main__':
    unittest.main()
