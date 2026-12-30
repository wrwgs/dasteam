# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`shard_cpu_cap_factor`: each shard's cgroup gets a `cpu.max` of its declared cores times the
factor, at least 2 cores; off by default; cgroup v2 only, other backends ignore it with one note at
the worker's start; the receipt and the `end` event name the cap (`cap_cores`) beside the shard's
throttle counters (docs/queue.md, "A CPU limit per shard"). The cgroups here are plain directories:
no test puts a real kernel limit on a process."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, _merge_queue_cfg, load_config
from dasteam.platform.containment import CgroupV2Backend, ContainmentBackend, PosixPgidBackend
from dasteam.queue import runner
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from cluster import Cluster
from test_git_source import submit_commit, worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # no worker here may move the test process into a real cgroup


class TestKey(unittest.TestCase):
    def test_parsed_and_off_by_default(self) -> None:
        self.assertIsNone(_merge_queue_cfg("q", {}).shard_cpu_cap(8))
        self.assertIsNone(_merge_queue_cfg("q", {"shard_cpu_cap_factor": 0}).shard_cpu_cap(8))
        self.assertEqual(_merge_queue_cfg("q", {"shard_cpu_cap_factor": 1.5}).shard_cpu_cap_factor, 1.5)
        self.assertEqual(_merge_queue_cfg("q", {"shard_cpu_cap_factor": 2}).shard_cpu_cap_factor, 2.0)
        for bad in (-1, True, "1.5", float("nan"), float("inf")):
            with self.subTest(bad=bad), \
                    self.assertRaisesRegex(ValueError, r"queues\.q\.shard_cpu_cap_factor must be a finite number >= 0"):
                _merge_queue_cfg("q", {"shard_cpu_cap_factor": bad})

    def test_the_cap_is_declared_cores_times_the_factor_and_at_least_two(self) -> None:
        cfg = QueueConfig(shard_cpu_cap_factor=1.5)
        self.assertEqual({c: cfg.shard_cpu_cap(c) for c in (1, 2, 8, 12)}, {1: 2.0, 2: 3.0, 8: 12.0, 12: 18.0})


class TestUnit(unittest.TestCase):
    def test_cgroup_unit_gets_the_quota_and_names_it(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            backend = CgroupV2Backend(Path(td) / "dasteam" / "work" / "q")
            unit = backend.create_unit("a", cores=2, cpu_cap_cores=12.0)
            self.assertEqual((Path(unit["cgroup"]) / "cpu.max").read_text(), "1200000 100000")
            self.assertEqual(unit["cap_cores"], 12.0)
            self.assertEqual((Path(unit["cgroup"]) / "cpu.weight").read_text(), "200")  # its share stays
            off = backend.create_unit("b", cores=2, cpu_cap_cores=None)
            self.assertFalse((Path(off["cgroup"]) / "cpu.max").exists())
            self.assertNotIn("cap_cores", off)

    def test_a_cap_the_kernel_refused_is_not_named(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            backend = CgroupV2Backend(Path(td) / "q")
            (Path(td) / "q" / "att-a" / "cpu.max").mkdir(parents=True)  # a write there fails
            self.assertNotIn("cap_cores", backend.create_unit("a", cores=2, cpu_cap_cores=12.0))


class TestWorker(unittest.TestCase):
    def worker(self, root: Path, backend: ContainmentBackend, toml: str) -> QueueWorker:
        """A worker whose own machine's `config.toml` is `toml`."""
        home = root / "home"
        home.mkdir()
        (home / "config.toml").write_text(toml, encoding="utf-8")
        cfg = load_config(home=home, allow_unsafe_fs=True)
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        return QueueWorker(store, worker_config(cfg), name="w", containment=backend, work_home=root / "w",
                           checkouts_dir=root / "w" / "checkouts")

    def spawned(self, toml: str) -> dict[str, dict[str, Any]]:
        """The unit each run's runner is given, by the run's name."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            worker = self.worker(root, CgroupV2Backend(root / "cg" / "dasteam" / "work" / "q"), toml)
            units = {}
            # Declared cores as the thread hints use them, whatever the shard was admitted with.
            for name, cores in (("one", {"cores": 1, "admitted_cores": 3.0}), ("eight", {"cores": 8, "admitted_cores": 2.0})):
                spec = {"token": name, "job_id": "j", "shard_id": name, "cmd": ["true"], "cwd": td, "env": {}, "tree": "host",
                        "source": {"project": "p", "commit": "0" * 40, "tree": "1" * 40, "root": td}, **cores}
                with mock.patch("dasteam.queue.worker.subprocess.Popen") as popen:
                    worker._spawn_attempt(spec, time.time())
                unit = json.loads(Path(popen.call_args.args[0][-1]).read_text())["unit"]
                quota = Path(unit["cgroup"]) / "cpu.max"
                units[name] = {"cap_cores": unit.get("cap_cores"), "cpu.max": quota.read_text() if quota.exists() else None}
            worker._release_lock()
            return units

    def test_each_shard_is_capped_by_its_declared_cores(self) -> None:
        self.assertEqual(self.spawned("[queues.default]\nshard_cpu_cap_factor = 1.5\n"),
                         {"one": {"cap_cores": 2.0, "cpu.max": "200000 100000"},
                          "eight": {"cap_cores": 12.0, "cpu.max": "1200000 100000"}})

    def test_archive_shards_are_not_capped(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            worker = self.worker(root, CgroupV2Backend(root / "cg" / "dasteam" / "work" / "q"),
                                 "[queues.default]\nshard_cpu_cap_factor = 1.5\n")
            for action in ("pack", "fetch"):
                with self.subTest(action=action):
                    spec = {"token": action, "job_id": "j", "shard_id": action, "cmd": ["true"], "cwd": td,
                            "env": {}, "tree": "host", "cores": 1, "archive": action,
                            "source": {"project": "p", "commit": "0" * 40, "tree": "1" * 40, "root": td}}
                    with mock.patch("dasteam.queue.worker.subprocess.Popen") as popen:
                        worker._spawn_attempt(spec, time.time())
                    unit = json.loads(Path(popen.call_args.args[0][-1]).read_text())["unit"]
                    self.assertIsNone(unit.get("cap_cores"))
                    self.assertFalse((Path(unit["cgroup"]) / "cpu.max").exists())
            worker._release_lock()

    def test_without_the_key_no_shard_has_a_quota(self) -> None:
        none = {"cap_cores": None, "cpu.max": None}
        self.assertEqual(self.spawned("[queues.default]\n"), {"one": none, "eight": none})

    def notes(self, backend: ContainmentBackend, toml: str) -> list[str]:
        with tempfile.TemporaryDirectory() as td:
            worker = self.worker(Path(td), backend, toml)
            err = io.StringIO()
            with redirect_stderr(err), mock.patch.object(worker, "tick"), mock.patch.object(worker._speed, "start"):
                worker.serve(once=True)
            return [ln for ln in err.getvalue().splitlines() if "shard_cpu_cap_factor" in ln]

    def test_other_backends_ignore_the_key_with_one_note_at_start(self) -> None:
        on = "[queues.default]\nshard_cpu_cap_factor = 1.5\n"
        self.assertEqual(self.notes(PosixPgidBackend(), on),
                         ["queue worker w: shard_cpu_cap_factor = 1.5 is ignored: posix containment cannot limit "
                          "a shard's CPU (cgroup v2 only)"])
        self.assertEqual(self.notes(PosixPgidBackend(), "[queues.default]\n"), [])
        with tempfile.TemporaryDirectory() as td:
            self.assertEqual(self.notes(CgroupV2Backend(Path(td)), on), [])
        self.assertNotIn("cap_cores", PosixPgidBackend().create_unit("t", cores=1, cpu_cap_cores=2.0))


class TestReceipt(unittest.TestCase):
    def receipt(self, **unit: Any) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            shard, queue = root / "dasteam" / "work" / "q" / "att-tok", root / "dasteam" / "work" / "q"
            shard.mkdir(parents=True)
            # The shard's own counters, not its queue's.
            (queue / "cpu.stat").write_text("usage_usec 9\nnr_throttled 99\nthrottled_usec 999\n")
            (shard / "cpu.stat").write_text("usage_usec 4100000\nnr_throttled 3\nthrottled_usec 250000\n")
            token = root / "token.json"
            token.write_text(json.dumps({
                "token": "tok", "claim_path": str(root / "claim.json"), "receipt_path": str(root / "receipt.json"),
                "log_path": str(root / "log.txt"), "cmd": [sys.executable, "-c", "pass"], "cwd": td, "cores": 1,
                "unit": {"backend": "cgroupv2", "token": "tok", "cgroup": str(shard), **unit}}))
            # The fake cgroup holds no processes: the runner's reap of the unit has nothing to signal.
            with mock.patch.object(CgroupV2Backend, "kill_unit"):
                self.assertEqual(runner.run_attempt(token), 0)
            return json.loads((root / "receipt.json").read_text())

    def test_the_receipt_names_the_cap_beside_the_shards_throttle(self) -> None:
        got = self.receipt(cap_cores=2.0)
        self.assertEqual((got["cap_cores"], got["nr_throttled"], got["throttled_us"]), (2.0, 3, 250000))
        off = self.receipt()
        self.assertIn("cap_cores", off)
        self.assertIsNone(off["cap_cores"])


class TestEndEvent(unittest.TestCase):
    def end(self, extra: dict[str, Any]) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", git_root=str(Path(td) / "git"), mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            shard = {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "pass"], "cores": 1}
            m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
            store = LocalStore(cfg)
            submit_commit(store, Path(td) / "git", job_id="j", queue_name="testq", who="Alice", team="default",
                          prio="medium", label="j", manifest=m)
            deliver = QueueWorker._deliver

            def as_capped(worker: QueueWorker, job_id: str, shard_id: str, attempt: int, log_p: Path,
                          rec: dict[str, Any]) -> None:
                rec.update(extra)  # as a runner on a cgroup v2 host writes them
                deliver(worker, job_id, shard_id, attempt, log_p, rec)

            with mock.patch.object(QueueWorker, "_deliver", autospec=True, side_effect=as_capped), \
                    Cluster(store, cfg, Path(td), queue_name="testq") as c:
                c.run("j")
            store.close()
            [end] = c.events("end")
            return end

    def test_the_end_event_names_the_cap(self) -> None:
        end = self.end({"cap_cores": 2.0, "nr_throttled": 3, "throttled_us": 250000})
        self.assertEqual((end["cap_cores"], end["nr_throttled"], end["throttled_us"]), (2.0, 3, 250000))
        self.assertIsNone(self.end({})["cap_cores"])


if __name__ == "__main__":
    unittest.main()
