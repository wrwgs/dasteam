"""Explicit checkout declarations bound host-tree contents."""
import os
import tempfile
import unittest
from pathlib import Path

from dasteam.queue import mirror
from dasteam.queue.manifest import validate_manifest
from dasteam.util import UsageError


class WorkspaceCheckoutTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ws = Path(os.path.realpath(self.tmp.name)) / 'workspace'
        self.verex = self.ws / 'pair' / 'verex'
        self.aptos = self.ws / 'pair' / 'aptos-core'
        for root in (self.verex, self.aptos):
            (root / '.git').mkdir(parents=True)
            (root / 'source').write_text(root.name)
        (self.ws / 'other').mkdir()
        (self.ws / 'other' / 'unrelated').write_text('must not copy')
        (self.ws / 'top').write_text('not a declared checkout')

    def tearDown(self):
        self.tmp.cleanup()

    def manifest(self):
        return {'workspace': str(self.ws), 'shards': [
            {'id': 'build', 'kind': 'build', 'cwd': str(self.verex), 'cmd': ['make'], 'after': []}
        ]}

    def test_workspace_inside_single_checkout_requires_no_declaration(self):
        m = self.manifest()
        m['workspace'] = str(self.verex)
        normalized, _ = validate_manifest(m, base_dir=self.ws, check_paths=True)
        self.assertEqual(normalized['checkouts'], [])

    def test_undeclared_workspace_refused(self):
        with self.assertRaisesRegex(UsageError, 'declare .checkouts.'):
            validate_manifest(self.manifest(), base_dir=self.ws, check_paths=True)

    def test_two_declared_roots_and_only_their_contents_are_copied(self):
        m = self.manifest()
        m['checkouts'] = [str(self.verex), str(self.aptos)]
        normalized, _ = validate_manifest(m, base_dir=self.ws, check_paths=True)
        self.assertEqual(normalized['checkouts'], [str(self.verex), str(self.aptos)])
        dest = Path(self.tmp.name) / 'tree'
        record = mirror.ensure_tree(Path(self.tmp.name) / 'mirror', self.ws, dest,
                                    job='one', checkouts=normalized['checkouts'])
        self.assertEqual((dest / 'pair' / 'verex' / 'source').read_text(), 'verex')
        self.assertEqual((dest / 'pair' / 'aptos-core' / 'source').read_text(), 'aptos-core')
        self.assertFalse((dest / 'other').exists())
        self.assertFalse((dest / 'top').exists())
        self.assertEqual(record['file_count'], 2)
        self.assertTrue(mirror.ensure_tree(Path(self.tmp.name) / 'mirror', self.ws, dest,
                                          job='one', checkouts=normalized['checkouts'])['reused'])

    def test_outside_or_non_root_rejected(self):
        m = self.manifest()
        for path in (self.ws / 'other', self.verex / 'source', Path(self.tmp.name)):
            with self.subTest(path=path):
                m['checkouts'] = [str(path)]
                with self.assertRaises(UsageError):
                    validate_manifest(m, base_dir=self.ws, check_paths=True)

    def test_duplicate_roots_rejected(self):
        m = self.manifest()
        m['checkouts'] = [str(self.verex), str(self.verex)]
        with self.assertRaises(UsageError):
            validate_manifest(m, base_dir=self.ws, check_paths=True)

class ScopedWorkerTests(unittest.TestCase):
    def test_older_worker_cannot_run_scoped_tree(self):
        from dasteam.queue.scheduler import CandidateShard, _WorkerState
        cand = CandidateShard(job_id='j', shard_id='s', who='w', team='t', prio='medium',
                              spec={'kind': 'build'}, ready_at=0, bound_gib=1, need_cores=1,
                              expected_s=1, in_tree=True, scoped_tree=True)
        worker = _WorkerState(name='remote', accepts=frozenset(), accepts_any=False,
                              allow_exclusive=False, is_local=False, cpu_budget=4,
                              cpu_avail_raw=4, cpu_avail=4, avail_room_gib=4,
                              active_mem_items=[], running=[], running_count=0,
                              backpressure=None, max_starts=1, host_trees=True)
        self.assertFalse(worker.eligible(cand))
        worker.scoped_trees = True
        self.assertTrue(worker.eligible(cand))
        cand.job_host = 'remote'
        worker.scoped_trees = False
        self.assertFalse(worker.eligible(cand))

class CheckoutRecipeTests(unittest.TestCase):
    def test_queue_toml_declares_checkout_roots(self):
        from dasteam.queue.graph import QueueGraph
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(os.path.realpath(tmp))
            for name in ('one', 'two'):
                (ws / name / '.git').mkdir(parents=True)
            path = ws / 'queue.toml'
            path.write_text('''version = 1
project = "pair"
[defaults]
cwd_base = "${PAIR_ROOT}"
checkouts = ["${PAIR_ROOT}/one", "${PAIR_ROOT}/two"]
[nodes.build]
kind = "build"
cmd = ["true"]
cwd = "one"
[recipes.all]
nodes = ["build"]
''')
            manifest, _ = QueueGraph.load(path).compile_target('all', env_overrides={'PAIR_ROOT': str(ws)})
            self.assertEqual(manifest['checkouts'], [str(ws / 'one'), str(ws / 'two')])
