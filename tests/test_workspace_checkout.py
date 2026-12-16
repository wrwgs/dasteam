"""Workspace validation recognizes all declared checkout uses."""
import tempfile
import unittest
from pathlib import Path

from dasteam.queue.manifest import validate_manifest
from dasteam.util import UsageError


class WorkspaceCheckoutTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ws = Path(self.tmp.name)
        self.verex = self.ws / 'verex'
        self.aptos = self.ws / 'aptos-core'
        for root in (self.verex, self.aptos):
            (root / '.git').mkdir(parents=True)

    def tearDown(self):
        self.tmp.cleanup()

    def manifest(self):
        return {'workspace': str(self.ws), 'shards': [
            {'id': 'build', 'kind': 'build', 'cwd': str(self.verex), 'cmd': ['make'], 'after': []}
        ]}

    def test_unrelated_checkout_is_reported(self):
        with self.assertRaises(UsageError) as err:
            validate_manifest(self.manifest(), base_dir=self.ws, check_paths=True)
        self.assertIn(str(self.aptos), str(err.exception))

    def test_nested_vendor_is_part_of_named_owner(self):
        import shutil
        shutil.rmtree(self.aptos)
        (self.verex / 'vendor' / 'nested' / '.git').mkdir(parents=True)
        validate_manifest(self.manifest(), base_dir=self.ws, check_paths=True)

    def test_pair_declared_in_environment_is_allowed(self):
        m = self.manifest()
        m['shards'][0]['env'] = {'APTOS_CORE_ROOT': str(self.aptos)}
        validate_manifest(m, base_dir=self.ws, check_paths=True)

    def test_pair_declared_in_input_is_allowed(self):
        m = self.manifest()
        m['shards'][0]['inputs'] = [str(self.aptos)]
        validate_manifest(m, base_dir=self.ws, check_paths=True)

    def test_pair_named_in_command_is_allowed(self):
        m = self.manifest()
        m['shards'][0]['cmd'] = ['bash', '-c', f'echo "{self.aptos}/Cargo.toml"']
        validate_manifest(m, base_dir=self.ws, check_paths=True)

    def test_pair_with_two_build_cwds_is_allowed(self):
        m = self.manifest()
        m['shards'][0]['outputs'] = [str(self.verex / 'out')]
        m['shards'].append({'id': 'second', 'kind': 'build', 'cwd': str(self.aptos),
                            'cmd': ['make'], 'after': [], 'outputs': [str(self.aptos / 'out')]})
        validate_manifest(m, base_dir=self.ws, check_paths=True)

    def test_path_prefix_does_not_count_as_reference(self):
        m = self.manifest()
        m['shards'][0]['env'] = {'OTHER': str(self.aptos) + '-elsewhere'}
        with self.assertRaises(UsageError):
            validate_manifest(m, base_dir=self.ws, check_paths=True)


if __name__ == '__main__':
    unittest.main()
