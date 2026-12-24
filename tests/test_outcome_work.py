# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Measured quantities: `outcome.json`'s `quantities` reach the receipt, the `end` event and the
series line as `work`, for every attempt that left them; the core checks their shape only."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.runner import _read_work_outcome, run_attempt
from dasteam.store.db import LocalStore
from cluster import Cluster
from test_git_source import submit_commit

# Writes argv[1] as outcome.json, then sleeps argv[2] seconds and exits with argv[3].
WRITE = ("import os,pathlib,sys,time; (pathlib.Path(os.environ['QUEUE_OUT'])/'outcome.json').write_text(sys.argv[1]); "
         "time.sleep(float(sys.argv[2])); sys.exit(int(sys.argv[3]))")


def writer(report: object, sleep_s: float = 0, exit_code: int = 0) -> list[str]:
    return [sys.executable, "-c", WRITE, json.dumps(report), str(sleep_s), str(exit_code)]


class TestOutcomeQuantities(unittest.TestCase):
    def read(self, report: object) -> tuple[dict, str | None]:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "outcome.json"
            path.write_text(json.dumps(report))
            return _read_work_outcome(path)

    def test_quantities_are_work_and_the_old_key_is_modules_built(self):
        self.assertEqual(self.read({"version": 1, "quantities": {"cases_run": 12, "rate": 0.5}}),
                         ({"work": {"cases_run": 12, "rate": 0.5}}, None))
        self.assertEqual(self.read({"version": 1, "work_done": True, "built_modules": 4,
                                    "quantities": {"cache_hits": 7}}),
                         ({"work_done": True, "work": {"cache_hits": 7, "modules_built": 4}}, None))
        self.assertEqual(self.read({"version": 1, "work_done": True, "quantities": {"modules_built": 4}}),
                         ({"work_done": True, "work": {"modules_built": 4}}, None))
        # No quantities, or an empty object, is no work key: never zero.
        for report in ({"version": 1, "work_done": True}, {"version": 1, "quantities": {}}):
            self.assertNotIn("work", self.read(report)[0])

    def test_an_invalid_object_is_dropped_and_the_rest_stays(self):
        too_many = {f"q{i}": i for i in range(33)}
        for quantities in ([1], "x", too_many, {"": 1}, {"x" * 65: 1}, {"a\nb": 1}, {" a": 1},
                           {"a": True}, {"a": -1}, {"a": "1"}, {"a": None}, {"a": 10 ** 400}):
            with self.subTest(quantities=quantities):
                outcome, error = self.read({"version": 1, "work_done": False, "quantities": quantities})
                self.assertEqual(outcome, {"work_done": False})
                self.assertIn("invalid outcome.json: quantities", error)
        self.assertEqual(len({f"q{i}": i for i in range(32)}), 32)
        self.assertEqual(self.read({"version": 1, "quantities": {f"q{i}": i for i in range(32)}})[1], None)
        self.assertEqual(self.read({"version": 1, "quantities": {"é" * 32: 1}})[1], None)
        for text in ('{"version":1,"quantities":{"a":NaN}}', '{"version":1,"quantities":{"a":Infinity}}'):
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "outcome.json"
                path.write_text(text)
                self.assertEqual(_read_work_outcome(path)[0], {})
        # The same quantity in both spellings is invalid; the build fields stay.
        outcome, error = self.read({"version": 1, "work_done": True, "built_modules": 1,
                                    "quantities": {"modules_built": 1}})
        self.assertEqual(outcome, {"work_done": True})
        self.assertIn("given twice", error)
        # Invalid build fields and an invalid object: both dropped, one line.
        outcome, error = self.read({"version": 1, "work_done": "yes", "quantities": {"a": -1}})
        self.assertEqual(outcome, {})
        self.assertEqual(error.count("invalid outcome.json"), 1)
        self.assertIn("work_done", error)
        self.assertIn("quantities", error)
        # Invalid build fields leave valid quantities.
        self.assertEqual(self.read({"version": 1, "work_done": 0, "quantities": {"a": 1}})[0], {"work": {"a": 1}})

    def test_receipt_carries_work_of_every_attempt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cases = {
                "done": (writer({"version": 1, "work_done": True, "quantities": {"cases_run": 3}}), None),
                "failed": (writer({"version": 1, "work_done": True, "quantities": {"cases_run": 2}}, exit_code=1), None),
                "timeout": (writer({"version": 1, "quantities": {"cases_run": 1}}, sleep_s=30), 0.6),
                "none": ([sys.executable, "-c", "pass"], None),
                "invalid": (writer({"version": 1, "work_done": False, "quantities": {"cases_run": -1}}), None),
            }
            receipts, logs = {}, {}
            for name, (cmd, timeout_s) in cases.items():
                out = root / f"out-{name}"
                out.mkdir()
                spec = {"token": name, "claim_path": str(root / f"claim-{name}"),
                        "receipt_path": str(root / f"receipt-{name}"), "log_path": str(root / f"log-{name}"),
                        "cmd": cmd, "cwd": tmp, "cores": 1, "unit": {}, "env": {"QUEUE_OUT": str(out)},
                        **({"timeout_s": timeout_s} if timeout_s else {})}
                token = root / f"token-{name}"
                token.write_text(json.dumps(spec))
                run_attempt(token)
                receipts[name] = json.loads((root / f"receipt-{name}").read_text())
                logs[name] = (root / f"log-{name}").read_text()
            self.assertEqual(receipts["done"]["work"], {"cases_run": 3})
            self.assertIs(receipts["done"]["work_done"], True)
            self.assertEqual(receipts["failed"]["work"], {"cases_run": 2})
            self.assertIsNone(receipts["failed"]["work_done"])
            self.assertTrue(receipts["timeout"]["timed_out"])
            self.assertEqual(receipts["timeout"]["work"], {"cases_run": 1})
            self.assertNotIn("work", receipts["none"])
            self.assertNotIn("work", receipts["invalid"])
            self.assertIs(receipts["invalid"]["work_done"], False)
            self.assertEqual(logs["invalid"].count("invalid outcome.json"), 1)
            for name in ("done", "failed", "timeout", "none"):
                self.assertNotIn("invalid outcome.json", logs[name])

    def test_end_event_and_series_line_carry_work_of_every_kind(self):
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", git_root=str(Path(td) / "git"), mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            shards = [
                {"id": "done", "kind": "task", "after": [], "cores": 1,
                 "cmd": writer({"version": 1, "quantities": {"cases_run": 3}})},
                {"id": "failed", "kind": "task", "after": [], "cores": 1,
                 "cmd": writer({"version": 1, "quantities": {"cases_run": 2}}, exit_code=1)},
                {"id": "timeout", "kind": "task", "after": [], "cores": 1, "timeout_s": 0.6,
                 "cmd": writer({"version": 1, "quantities": {"cases_run": 1}}, sleep_s=30)},
                {"id": "build", "kind": "build", "after": [], "cores": 1, "outputs": ["built"],
                 "cmd": writer({"version": 1, "work_done": True, "built_modules": 5}, exit_code=1)},
                {"id": "none", "kind": "task", "after": [], "cores": 1, "cmd": [sys.executable, "-c", "pass"]},
            ]
            manifest, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": shards}, queue_cfg=qcfg)
            store = LocalStore(cfg)
            submit_commit(store, Path(td) / "git", job_id="work", queue_name="testq", who="Alice", team="default",
                          prio="medium", label="work", manifest=manifest)
            with Cluster(store, cfg, Path(td), queue_name="testq") as c:
                c.run("work")
            disp = c.disp
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            ends = {e["shard"]: e for e in events if e["ev"] == "end"}
            series = {r["shard"]: r for r in map(json.loads, disp.series_log.path.read_text().splitlines())}
            expected = {"done": {"cases_run": 3}, "failed": {"cases_run": 2}, "timeout": {"cases_run": 1},
                        "build": {"modules_built": 5}}
            self.assertEqual(ends["done"]["state"], "done")
            self.assertEqual(ends["failed"]["state"], "failed")
            self.assertEqual(ends["build"]["state"], "failed")
            for shard, work in expected.items():
                with self.subTest(shard=shard):
                    self.assertEqual(ends[shard]["work"], work)
                    self.assertEqual(series[shard]["work"], work)
                    self.assertNotIn("built_modules", ends[shard])
            self.assertNotIn("work", ends["none"])
            self.assertNotIn("work", series["none"])


if __name__ == "__main__":
    unittest.main()
