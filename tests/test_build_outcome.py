# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A recipe's post-run outcome affects only memory histories: a successful reported no-op is not memory evidence."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, _merge_queue_cfg, load_config
from dasteam.queue.runner import _read_work_outcome, run_attempt
from dasteam.queue.scheduler import History, model_plan_estimate
from dasteam.store.db import LocalStore


def row(i, peak, work, *, exit_code=0, censored=False, wall=10):
    return {'id':i,'recorded_at':float(i),'key_exact':'p|build','key_family':'p|build',
            'anon_gib':peak,'typ_gib':peak,'mean_gib':peak/2,'mean_cores':i,
            'wall_s':wall,'exit_code':exit_code,'censored':censored,'work_done':work}


class TestBuildOutcomes(unittest.TestCase):
    def test_outcome_reader_requires_exact_version_and_boolean(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'outcome.json'
            self.assertEqual(_read_work_outcome(p),({},None))
            for value in ({'version':1,'work_done':False},{'version':1,'work_done':True}):
                p.write_text(json.dumps(value));self.assertEqual(_read_work_outcome(p),({'work_done': value['work_done']},None))
            p.write_text(json.dumps({'version':1}));self.assertEqual(_read_work_outcome(p),({},None))
            for value in ({'version':True,'work_done':False},{'version':2,'work_done':False},
                          {'version':1,'work_done':0}):
                p.write_text(json.dumps(value));self.assertEqual(_read_work_outcome(p)[0], {});self.assertIsNotNone(_read_work_outcome(p)[1])
            p.write_text('{broken');self.assertIsNotNone(_read_work_outcome(p)[1])
            p.write_text('x'*65537);self.assertIsNotNone(_read_work_outcome(p)[1])

    def test_build_details_are_optional_and_validate_consistency(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "outcome.json"
            for fields in (
                {"work_done": True, "build_mode": "full", "built_modules": 13},
                {"work_done": True, "build_mode": "incremental", "built_modules": 0},
                {"work_done": True, "built_modules": 2},
                {"work_done": False, "build_mode": "unknown", "built_modules": 0},
            ):
                with self.subTest(fields=fields):
                    path.write_text(json.dumps({"version": 1, **fields}))
                    expected = {k: v for k, v in fields.items() if k != "built_modules"}
                    expected["work"] = {"modules_built": fields["built_modules"]}
                    self.assertEqual(_read_work_outcome(path), (expected, None))
            for fields in (
                {"work_done": False, "build_mode": "incremental"},
                {"work_done": True, "build_mode": "guess"},
                {"work_done": False, "built_modules": 1},
                {"work_done": True, "built_modules": True},
                {"work_done": True, "built_modules": -1},
            ):
                with self.subTest(fields=fields):
                    path.write_text(json.dumps({"version": 1, **fields}))
                    outcome, error = _read_work_outcome(path)
                    self.assertEqual(outcome, {})
                    self.assertIn("invalid outcome.json", error)

    def test_runner_clears_old_file_and_failed_run_cannot_report_noop(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);out=root/'out';out.mkdir()
            for n,cmd in enumerate(([sys.executable,'-c','pass'],
                    [sys.executable,'-c','import os,json,sys; open(os.path.join(os.environ["QUEUE_OUT"],"outcome.json"),"w").write(json.dumps({"version":1,"work_done":True,"build_mode":"full","built_modules":3})); sys.exit(1)'],
                    [sys.executable,'-c','import os,json; open(os.path.join(os.environ["QUEUE_OUT"],"outcome.json"),"w").write(json.dumps({"version":1,"work_done":False}))'],
                    [sys.executable,'-c','import os; open(os.path.join(os.environ["QUEUE_OUT"],"outcome.json"),"w").write("{bad")'])):
                (out/'outcome.json').write_text('{"version":1,"work_done":false}')
                spec={'token':str(n),'claim_path':str(root/f'claim{n}'),'receipt_path':str(root/f'receipt{n}'),
                      'log_path':str(root/f'log{n}'),'cmd':cmd,'cwd':tmp,'cores':1,'unit':{},'env':{'QUEUE_OUT':str(out)}}
                token=root/f'token{n}';token.write_text(json.dumps(spec));self.assertEqual(run_attempt(token),0)
                receipt=json.loads((root/f'receipt{n}').read_text())
                self.assertEqual(receipt['work_done'],False if n==2 else None)
                self.assertEqual(receipt['exit_code'],1 if n==1 else 0)
                self.assertNotIn('build_mode', receipt)
                self.assertNotIn('built_modules', receipt)
                # The work done before a failure stays.
                self.assertEqual(receipt.get('work'),{'modules_built':3} if n==1 else None)
                if n==3:self.assertIn('invalid outcome.json',(root/f'log{n}').read_text())

    def test_store_and_history_exclude_only_successful_reported_noops(self):
        with tempfile.TemporaryDirectory() as tmp:
            home=Path(tmp);(home/'config.toml').write_text('')
            store=LocalStore(load_config(home=home,allow_unsafe_fs=True))
            try:
                for done,exit_code,censored in ((False,0,False),(False,1,False),(False,0,True),(None,0,False),(True,0,False)):
                    store.record_shard_history(queue_name='default',key_exact='p|build',key_family='p|build',
                       anon_gib=1,mean_cores=1,wall_s=10,exit_code=exit_code,work_done=done,censored=censored)
                rs=store.load_shard_history(queue_name='default')
                self.assertEqual([r['work_done'] for r in rs],[0,None,None,None,1])
            finally:store.close()
        # The same runs, once with row 2 a reported no-op and once without an outcome.
        noop=History([row(1,10,1,wall=100),row(2,0.1,0,wall=1),row(3,8,None,wall=20)],QueueConfig())
        plain=History([row(1,10,1,wall=100),row(2,0.1,None,wall=1),row(3,8,None,wall=20)],QueueConfig())
        self.assertEqual(plain.mem_profile_gib('p|build','p|build')[0],8)
        self.assertEqual(noop.mem_profile_gib('p|build','p|build')[0],9)
        self.assertEqual(noop.typical_s('p|build','p|build'),plain.typical_s('p|build','p|build'))
        self.assertEqual(noop.mean_cores('p|build','p|build',1),plain.mean_cores('p|build','p|build',1))
        self.assertTrue(noop._valid_memory_sample(row(4,8,0,exit_code=1,censored=True)))

    def test_history_memory_keeps_model_cpu_and_duration(self):
        spec={'key_exact':'p|build','key_family':'p|build','cores':1}
        cfg=_merge_queue_cfg('default',{'memory_predictor':'history'})
        h=History([row(1,10,1),row(2,0.1,0),row(3,8,None)],cfg)
        raw=(0.2,0.4,1.7,2.0,42,50,1,3)
        result=model_plan_estimate(raw,raw,spec,h)
        self.assertEqual((result.typical_gib,result.bound_gib),h.shard_mem_profile_gib(spec)[:2])
        # The duration is the model's, and so are the cores where they are not below the runs' (2).
        self.assertEqual((result.cores,result.expected_s),(2.0,42))
        more=(0.2,0.4,2.6,3.0,42,50,1,3)
        self.assertEqual(model_plan_estimate(more,more,spec,h).cores,2.6)
        with self.assertRaises(ValueError):_merge_queue_cfg('default',{'memory_predictor':'bad'})

    def test_exclude_noop_build_memory_is_accepted_and_noted(self):
        for value in (True,False,'yes'):
            qc=_merge_queue_cfg('default',{'exclude_noop_build_memory':value})
            self.assertIn("what `true` did",qc.ignored['exclude_noop_build_memory'])
            self.assertFalse(hasattr(qc,'exclude_noop_build_memory'))
