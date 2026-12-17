"""Versioned runner measurements preserve legacy RSS and safe missing-data behavior."""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.platform.metrics import proc_mapped_file_gib
from dasteam.queue import runner


class MemoryMeasurements(unittest.TestCase):
    def test_linux_file_rss_and_missing_are_distinct(self):
        with mock.patch('sys.platform', 'linux'), mock.patch.object(Path, 'read_text', return_value='RssFile:\t1048576 kB\n'):
            self.assertEqual(proc_mapped_file_gib(123), 1.0)
        with mock.patch('sys.platform', 'linux'), mock.patch.object(Path, 'read_text', side_effect=OSError):
            self.assertIsNone(proc_mapped_file_gib(123))
        with mock.patch('sys.platform', 'darwin'):
            self.assertIsNone(proc_mapped_file_gib(123))

    def test_mapped_sample_skips_dead_or_zombie_and_rejects_unreadable_live(self):
        from dasteam.platform import metrics
        with mock.patch.object(metrics, 'proc_mapped_file_gib', side_effect=[1.25, None, None]), \
             mock.patch.object(metrics, 'proc_gone_or_zombie', side_effect=[True, True]):
            self.assertEqual(metrics.mapped_file_sample([1, 2, 3]), (1.25, True))
        with mock.patch.object(metrics, 'proc_mapped_file_gib', side_effect=[1.25, None]), \
             mock.patch.object(metrics, 'proc_gone_or_zombie', return_value=False):
            self.assertEqual(metrics.mapped_file_sample([1, 2]), (None, False))
        with mock.patch('sys.platform', 'linux'), mock.patch.object(Path, 'read_text', return_value='42 (child name) Z 1 1'):
            self.assertTrue(metrics.proc_gone_or_zombie(42))
        with mock.patch('sys.platform', 'linux'), mock.patch.object(Path, 'read_text', side_effect=FileNotFoundError), \
             mock.patch('os.kill', side_effect=ProcessLookupError):
            self.assertTrue(metrics.proc_gone_or_zombie(42))
        with mock.patch('sys.platform', 'linux'), mock.patch.object(Path, 'read_text', side_effect=PermissionError), \
             mock.patch('os.kill', side_effect=PermissionError):
            self.assertFalse(metrics.proc_gone_or_zombie(42))

    def test_mapped_sample_skips_a_running_task_with_no_memory_fields(self):
        """A readable status with no memory fields maps nothing, even while stat says R.

        The unreadable-live case above is unchanged: a failed read of a live pid still
        makes the sample incomplete.
        """
        from dasteam.platform import metrics
        status = "\n".join((
            "Name:\ttrue",
            "State:\tR (running)",
            "Tgid:\t9",
            "Pid:\t9",
            "PPid:\t1",
            "Uid:\t1001\t1001\t1001\t1001",
            "Kthread:\t0",
            "Threads:\t1",
        )) + "\n"
        stat = "9 (true) R 1 1 1"

        def read(self, *args, **kwargs):
            if self.name == "status":
                return status
            if self.name == "stat":
                return stat
            raise OSError(self.name)

        with mock.patch('sys.platform', 'linux'), mock.patch.object(Path, 'read_text', read), \
             mock.patch('os.kill', return_value=None):
            self.assertIsNone(metrics.proc_mapped_file_gib(9))
            self.assertTrue(metrics.proc_gone_or_zombie(9))
            self.assertEqual(metrics.mapped_file_sample([9]), (None, True))

    @unittest.skipUnless(sys.platform == 'linux', 'requires Linux file-backed RSS accounting')
    def test_file_mapping_survives_short_lived_and_zombie_children(self):
        script = """import mmap, os, sys, time
with open(sys.argv[1], 'w+b') as f:
    f.truncate(96 * 1024 * 1024)
    with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
        total = sum(data[i] for i in range(0, len(data), 4096))
        children = []
        for _ in range(8):
            pid = os.fork()
            if pid == 0:
                os._exit(0)
            children.append(pid)
        time.sleep(1.0)
        for pid in children:
            os.waitpid(pid, 0)
        time.sleep(0.5)
"""
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            spec={'token':'mapped-children','claim_path':str(root/'claim'), 'receipt_path':str(root/'receipt'),
                  'log_path':str(root/'log'), 'cmd':[sys.executable,'-c',script,str(root/'mapped-file')],
                  'cwd':tmp,'cores':1,'unit':{}}
            token=root/'token.json';token.write_text(json.dumps(spec))
            # The real queue starts a fresh runner for each attempt. A direct call from the
            # test process would include maximum RSS of unrelated earlier test children.
            env=os.environ.copy()
            src=str(Path(runner.__file__).resolve().parents[2])
            env['PYTHONPATH']=os.pathsep.join((src,env.get('PYTHONPATH','')))
            proc=subprocess.run([sys.executable,'-m','dasteam.queue.runner','_run',str(token)],
                                cwd=tmp,env=env,capture_output=True,text=True,check=False)
            self.assertEqual(proc.returncode,0,proc.stderr)
            receipt=json.loads((root/'receipt').read_text())
            self.assertEqual(receipt['exit_code'],0,(root/'log').read_text())
            self.assertEqual(receipt['memory_v1']['source'],'rss_adjusted')
            self.assertGreater(receipt['memory_v1']['mapped_peak_gib'],0.06)
            self.assertLess(receipt['memory_v1']['private_peak_gib'],0.06)

    def test_runner_preserves_rss_and_falls_back_when_mapped_is_missing(self):
        for mapped, private in ((0.5, 1.5), (None, 2.0)):
            with self.subTest(mapped=mapped), tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp)
                spec={'token':'measurement','claim_path':str(root/'claim.json'),
                      'receipt_path':str(root/'receipt.json'),'log_path':str(root/'log.txt'),
                      'cmd':[sys.executable,'-c','import time; time.sleep(0.6)'],
                      'cwd':tmp,'cores':1,'unit':{}}
                token=root/'token.json';token.write_text(json.dumps(spec))
                with mock.patch.object(runner,'mapped_file_sample',return_value=(mapped, mapped is not None)), \
                     mock.patch.object(runner,'ru_maxrss_gib',return_value=2.0):
                    self.assertEqual(runner.run_attempt(token),0)
                receipt=json.loads((root/'receipt.json').read_text())
                self.assertEqual(receipt['peak_gib'],2.0)
                self.assertEqual(receipt['memory_v1']['private_peak_gib'],private)
                self.assertEqual(receipt['memory_v1']['mapped_peak_gib'],mapped)

class VersionedMemoryPersistence(unittest.TestCase):
    def test_worker_groups_one_largest_mapped_sample_per_tree(self):
        from dasteam.queue.worker import _mapped_by_tree
        units={'a':{'tree_v1':'one','mapped_v1_gib':2.0}, 'b':{'tree_v1':'one','mapped_v1_gib':3.0},
               'c':{'tree_v1':'two','mapped_v1_gib':None}, 'd':{'tree_v1':None,'mapped_v1_gib':1.0}}
        self.assertEqual(_mapped_by_tree(units),{'one':3.0,'two':None,'unknown:d':1.0})
        units['e']={'tree_v1':'one','mapped_v1_gib':None}
        self.assertIsNone(_mapped_by_tree(units)['one'])

    def test_legacy_series_is_marked_sampled_only_and_new_measurement_survives_runstore(self):
        from dasteam.queue.rundata import NeighbourTracker, record_from_series
        from dasteam.queue.runstore import decode, encode
        line={'job':'j','shard':'s','attempt':1,'t':10,'wall_s':2,'exit':0,'key_exact':'p|x',
              'series':{'interval_s':1,'mem_gib':[0.2,0.7],'cpu_cores':[1,1]}}
        legacy=record_from_series(line,NeighbourTracker('local'))
        self.assertEqual(legacy.memory_v1,{'private_peak_gib':0.7,'mapped_peak_gib':None,'source':'sampled_only'})
        v={'private_peak_gib':1.5,'mapped_peak_gib':2.5,'source':'rss_adjusted'}
        current=record_from_series({**line,'memory_v1':v},NeighbourTracker('local'))
        self.assertEqual(decode(encode(current)).memory_v1,v)
        self.assertEqual(decode(encode(legacy)).memory_v1,legacy.memory_v1)

    def test_store_adds_fields_without_changing_legacy_peak_or_outcome(self):
        from dasteam.config import load_config
        from dasteam.store.db import LocalStore
        with tempfile.TemporaryDirectory() as tmp:
            home=Path(tmp);(home/'config.toml').write_text('')
            store=LocalStore(load_config(home=home,allow_unsafe_fs=True))
            try:
                common=dict(queue_name='default',key_exact='p|x',key_family='p|x',anon_gib=4,
                            mean_cores=1,wall_s=2,exit_code=0)
                store.record_shard_history(**common)
                store.record_shard_history(**common,work_done=False,
                    memory_v1={'private_peak_gib':1.5,'mapped_peak_gib':2.5,'source':'rss_adjusted'})
                old,new=store.load_shard_history(queue_name='default')
                self.assertEqual((old['anon_gib'],old['private_peak_v1_gib'],old['private_source_v1']),(4,None,None))
                self.assertEqual((new['anon_gib'],new['work_done'],new['private_peak_v1_gib'],
                                  new['mapped_peak_v1_gib'],new['private_source_v1']),(4,0,1.5,2.5,'rss_adjusted'))
            finally:store.close()

    def test_migration_from_outcome_schema_keeps_old_rows(self):
        import sqlite3
        from dasteam.config import load_config
        from dasteam.store.db import LocalStore, SCHEMA_VERSION
        with tempfile.TemporaryDirectory() as tmp:
            home=Path(tmp);(home/'config.toml').write_text('')
            cfg=load_config(home=home,allow_unsafe_fs=True)
            store=LocalStore(cfg)
            store.record_shard_history(queue_name='default',key_exact='p|x',key_family='p|x',
                                       anon_gib=4,mean_cores=1,wall_s=2,exit_code=0,work_done=False)
            store.close()
            conn=sqlite3.connect(cfg.db_path)
            try:
                for name in ('private_peak_v1_gib','mapped_peak_v1_gib','private_source_v1'):
                    conn.execute(f'ALTER TABLE shard_history DROP COLUMN {name}')
                conn.execute('PRAGMA user_version = 35')
                conn.commit()
            finally:
                conn.close()
            store=LocalStore(cfg)
            try:
                [old]=store.load_shard_history(queue_name='default')
                self.assertEqual((old['work_done'],old['anon_gib'],old['private_peak_v1_gib']),(0,4,None))
                self.assertEqual(store.query_sql('PRAGMA user_version')[0]['user_version'],SCHEMA_VERSION)
            finally:store.close()
