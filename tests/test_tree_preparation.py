import fcntl
import json
import os
from pathlib import Path
import sys
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock

from dasteam.queue.runner import run_attempt
from dasteam.queue.scheduler import TIMEOUT_EXIT, TREE_UNUSABLE_EXIT
from dasteam.config import QueueConfig


class TreePreparationTests(unittest.TestCase):
    def _run_with_locked_tree(self, hold_s, prep_limit, command_timeout, command="print('command started')"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.mkdir()
            (source / "file.txt").write_text("source", encoding="utf-8")
            dest = root / "trees" / "job"
            dest.parent.mkdir()
            lock = os.open(dest.parent / (dest.name + ".lock"), os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(lock, fcntl.LOCK_EX)
            def release():
                time.sleep(hold_s)
                fcntl.flock(lock, fcntl.LOCK_UN)
                os.close(lock)
            release_thread = threading.Thread(target=release)
            release_thread.start()
            spec = {
                "token": "tree-test", "claim_path": str(root / "claim"),
                "receipt_path": str(root / "receipt"), "log_path": str(root / "log"),
                "cmd": [sys.executable, "-c", command], "cwd": str(dest),
                "cores": 1, "unit": {}, "timeout_s": command_timeout,
                "tree_prepare_timeout_s": prep_limit,
                "tree": {"root": str(root / "mirror"), "workspace": str(source),
                         "path": str(dest), "job": "job", "sync": True},
            }
            token = root / "token"
            token.write_text(json.dumps(spec), encoding="utf-8")
            try:
                self.assertEqual(run_attempt(token), 0)
                receipt = json.loads((root / "receipt").read_text(encoding="utf-8"))
                log = (root / "log").read_text(encoding="utf-8")
            finally:
                release_thread.join()
            return receipt, log

    def test_preparation_time_does_not_consume_command_timeout(self):
        real_popen = subprocess.Popen

        def delay_gate_release(*args, **kwargs):
            child = real_popen(*args, **kwargs)
            # Let the lock expire while the child is still gated. The preparation clock must
            # include this startup interval instead of losing the whole lock wait.
            time.sleep(1.5)
            return child

        with mock.patch("dasteam.queue.runner.subprocess.Popen", side_effect=delay_gate_release):
            receipt, log = self._run_with_locked_tree(1.2, 5, 0.8)
        self.assertEqual(receipt["exit_code"], 0)
        self.assertFalse(receipt["timed_out"])
        self.assertGreater(receipt["tree_preparation"]["duration_s"], 0.8)
        self.assertEqual(receipt["tree_preparation"]["file_count"], 1)
        prep = receipt["tree_preparation"]
        times = receipt["times"]
        self.assertLessEqual(times["runner_start_at"], prep["started_at"])
        self.assertLessEqual(prep["started_at"], prep["ended_at"])
        self.assertLessEqual(prep["ended_at"], times["exec_at"])
        self.assertIn("command started", log)

    def test_preparation_limit_reports_tree_unusable(self):
        receipt, log = self._run_with_locked_tree(1.5, 0.5, 10)
        self.assertEqual(receipt["exit_code"], TREE_UNUSABLE_EXIT)
        self.assertFalse(receipt["timed_out"])
        self.assertIn("exceeded", receipt["tree_preparation"]["reason"])
        self.assertNotIn("command started", log)

    def test_command_timeout_still_applies_after_preparation(self):
        receipt, _ = self._run_with_locked_tree(0.5, 5, 0.5, "import time; time.sleep(5)")
        self.assertEqual(receipt["exit_code"], TIMEOUT_EXIT)
        self.assertTrue(receipt["timed_out"])
        self.assertTrue(receipt["tree_preparation"]["ok"])

    def test_hard_ceiling_starts_after_preparation(self):
        # Both local and remote dispatch paths send this clamped timeout to the runner.
        limit = QueueConfig(max_shard_s=0.7).shard_timeout_s(10)
        receipt, log = self._run_with_locked_tree(
            1.2, 5, limit, "import time; print('command started', flush=True); time.sleep(5)")
        self.assertEqual(receipt["exit_code"], TIMEOUT_EXIT)
        self.assertTrue(receipt["timed_out"])
        self.assertIn("command started", log)
        self.assertGreater(receipt["tree_preparation"]["duration_s"], limit)
