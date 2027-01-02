# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""An attempt's log and out files reach the coordinator through its worker, not a shared
directory (docs/queue.md, "Logs and out files"; `queue.attempt_files`)."""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import http.client
import io
import json
import sys
import tempfile
import threading
import unittest
import unittest.mock
from pathlib import Path

from dasteam.config import DasteamConfig, load_config
from dasteam.daemon.server import start_daemon
from dasteam.queue import attempt_files
from dasteam.queue.cli import run_cli
from dasteam.queue.manifest import validate_manifest
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.store.queue import ENDED_JOBS_WITH_FILES_SQL
from dasteam.util import UsageError

from cluster import Cluster, shard_log
from test_archive_transfer import _git
from test_git_source import submit_commit
from test_host_trees import TempDirCase, _metrics

# A long log (well over the receipt's tail) with a first and a last line, and two out files.
SHARD = (
    "import os, pathlib\n"
    "print('first line')\n"
    "for i in range(4000): print('line', i, 'x' * 40)\n"
    "print('last line')\n"
    "out = pathlib.Path(os.environ['QUEUE_OUT'])\n"
    "(out / 'report.txt').write_text('the report')\n"
    "(out / 'sub').mkdir()\n"
    "(out / 'sub' / 'data.bin').write_bytes(bytes(range(256)))\n"
)


class AttemptFilesCase(TempDirCase):
    QUEUE: dict = {}
    CONFIG = ""  # the queue's table in config.toml

    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        self.ws.mkdir()
        (self.ws / "src.txt").write_text("v1")
        _git(self.ws, "init", "--quiet")
        _git(self.ws, "add", ".")
        _git(self.ws, "commit", "--quiet", "-m", "source")
        self.git_root = self.tmp / "git"
        (self.tmp / "a-file").write_text("not a directory")
        (self.tmp / "home").mkdir()
        (self.tmp / "home" / "config.toml").write_text("[queues.default]\n" + self.CONFIG.format(tmp=self.tmp))
        self.cfg = load_config(home=self.tmp / "home")
        self.qcfg = dataclasses.replace(self.cfg.queue_config("default"), mem_reserve_gib=1.0, mem_kill_gib=0.5,
                                        max_starts_per_tick=8, git_root=str(self.git_root), **self.QUEUE)
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False)
        self.c.load = {self.c.coordinator: _metrics()}

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        super().tearDown()

    def run_job(self, cmd: str = SHARD) -> dict:
        raw = {"workspace": str(self.ws), "shards": [
            {"id": "S", "kind": "task", "after": [], "cores": 1, "mem_gib": 0.5, "expected_s": 5,
             "cmd": [sys.executable, "-c", cmd]}]}
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16, queue_cfg=self.qcfg)
        submit_commit(self.store, self.git_root, manifest, job_id="j", queue_name="default", who="alice",
                      team="default", prio="medium", label="j")
        [job] = self.c.run("j")
        return job


class TestDeliveryBeats(unittest.TestCase):
    def test_a_long_delivery_beats_between_files(self) -> None:
        class Store:
            def put_attempt_file(self, *a: object, **k: object) -> dict[str, bool]:
                return {"stored": True}

        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "a.out"
            out.mkdir()
            for i in range(4):
                (out / str(i)).write_text("x")
            (Path(d) / "a.log").write_text("l")
            clock = iter(range(0, 1000, 3))  # 3 s for each look at the clock
            beats: list[None] = []
            with unittest.mock.patch.object(attempt_files.time, "monotonic", lambda: next(clock)):
                got = attempt_files.deliver(Store(), "j", "s", 1, Path(d) / "a.log", out, file_cap=1 << 20,
                                            beat=lambda: beats.append(None))
            self.assertEqual(got["kept"], 5)
            self.assertGreaterEqual(len(beats), 2)


class TestDelivered(AttemptFilesCase):
    # The shared directory logs and out files were written to before (`remote_dir`), which does
    # not exist on this machine and cannot be made there (a file is in its path): ignored, the
    # worker delivers both to the coordinator.
    CONFIG = 'remote_dir = "{tmp}/a-file/shared"\n'

    def test_a_worker_delivers_the_full_log_and_its_out_files_with_no_shared_directory(self) -> None:
        job = self.run_job()
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        lines = shard_log(self.store, job, "S").splitlines()  # after the runner's line on its checkout
        self.assertIn("first line", lines, lines[:3])
        self.assertEqual(lines[lines.index("first line"):], ["first line", *(f"line {i} {'x' * 40}" for i in range(4000)),
                                                            "last line"])
        get = self.store.get_attempt_file
        self.assertEqual(get("j", "S", 1, "out/report.txt")["data"], b"the report")
        self.assertEqual(get("j", "S", 1, "out/sub/data.bin")["data"], bytes(range(256)))
        # `queue out` lists them and prints one, from the coordinator's copy.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = run_cli(["--home", str(self.cfg.home), "out", "j", "S"])
        self.assertEqual(rc, 0)
        self.assertEqual([ln.split("\t")[:2] for ln in out.getvalue().splitlines()],
                         [["report.txt", "10"], ["sub/data.bin", "256"]])


class TestLimits(AttemptFilesCase):
    QUEUE = {"attempt_file_cap_mib": 64 / 1024, "attempt_job_cap_mib": 1.0}  # 64 KiB a file

    def test_a_log_over_the_cap_keeps_its_head_and_tail_and_an_out_file_over_it_is_noted(self) -> None:
        big_out = "(out / 'big.bin').write_bytes(b'0' * (100 * 1024))\n"
        job = self.run_job(SHARD + big_out + "for i in range(4000): print('more', i, 'y' * 40)\nprint('the end')\n")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        got = self.store.get_attempt_file("j", "S", 1, "log")
        self.assertLessEqual(got["size"], 64 * 1024)
        text = got["data"].decode()
        self.assertIn("\nfirst line\n", text[:1000])
        self.assertTrue(text.endswith("the end\n"))
        self.assertIn("bytes of this log not kept here", text)
        self.assertIn("kept as its head and tail", got["note"])
        self.assertIsNone(self.store.get_attempt_file("j", "S", 1, "out/big.bin"))
        notes = [e["note"] for e in self.c.events("attempt_files")]
        self.assertTrue(any(n.startswith("out/big.bin: not kept") for n in notes), notes)
        self.assertTrue(any(n.startswith("log: log of") for n in notes), notes)

    def test_a_file_that_would_pass_the_jobs_cap_is_not_kept(self) -> None:
        self.run_job("print('x')")
        self.store.config.queues["default"] = dataclasses.replace(self.qcfg, attempt_job_cap_mib=50 / 1024 / 1024)
        got = self.store.put_attempt_file("j", "S", 1, "out/more", b"z" * 100)
        self.assertFalse(got["stored"])
        self.assertIn("cap of 50 bytes", got["note"])
        self.assertIsNone(self.store.get_attempt_file("j", "S", 1, "out/more"))

    def test_cap_log_keeps_head_and_tail(self) -> None:
        data = b"".join(b"%05d\n" % i for i in range(10000))
        kept, note = attempt_files.cap_log(data, 1000)
        self.assertLessEqual(len(kept), 1000)
        self.assertTrue(kept.startswith(b"00000\n"))
        self.assertTrue(kept.endswith(b"09999\n"))
        self.assertIn("kept as its head and tail", note)
        self.assertEqual(attempt_files.cap_log(b"small", 1000), (b"small", None))


class TestKeptAsFiles(AttemptFilesCase):
    def test_the_bytes_are_files_beside_the_artifacts_and_go_with_the_jobs_history(self) -> None:
        job = self.run_job()
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        rec = self.store.attempt_file("j", "S", 1, "out/report.txt")
        path = Path(rec["path"])
        self.assertEqual(path, self.cfg.resolved_artifacts_dir.with_name("attempts") / "j" / "S" / "1" / "out" / "report.txt")
        self.assertEqual(path.read_bytes(), b"the report")
        self.assertEqual(rec["sha256"], hashlib.sha256(b"the report").hexdigest())
        # The store holds no bytes of them.
        cols = {r["name"] for r in self.store.query_sql("PRAGMA table_info(attempt_files)")}
        self.assertEqual(cols, {"job_id", "shard_id", "attempt", "name", "path", "size", "sha256", "note", "created_at"})
        # Kept while the job's history is: the hourly sweep removes them once it ended longer ago.
        ended = float(self.store.get_job("j")["ended_at"])
        self.assertEqual(self.store.sweep_attempt_files(ended - 1.0), 0)
        self.assertTrue(path.is_file())
        self.c.disp._source_sweep_at = 0.0
        self.c.disp._sweep_sources(ended + 7 * 86400.0 + 1.0)  # the hourly sweep, a week later
        self.c.disp._source_sweep_thread.join(30.0)
        self.assertIsNone(self.store.attempt_file("j", "S", 1, "log"))
        self.assertFalse((self.cfg.resolved_artifacts_dir.with_name("attempts") / "j").exists())
        self.assertEqual(self.c.events("attempt_files_swept")[-1]["jobs"], 1)

    def test_the_sweep_reads_only_the_jobs_that_have_files(self) -> None:
        with self.store._tx(write=False) as conn:
            plan = [r["detail"] for r in conn.execute(f"EXPLAIN QUERY PLAN {ENDED_JOBS_WITH_FILES_SQL}", (0.0,))]
        self.assertTrue(any(p.startswith("SEARCH j USING") and "(id=?)" in p for p in plan), plan)
        self.assertFalse([p for p in plan if p.startswith("SCAN j")], plan)

    def test_a_name_that_leaves_its_directory_is_refused(self) -> None:
        self.run_job("print('x')")
        for name in ("out/../../x", "out/", "../log", "out//x", "/etc/x"):
            with self.assertRaises(UsageError, msg=name):
                self.store.put_attempt_file("j", "S", 1, name, b"x")


class TestThroughTheDaemon(unittest.TestCase):
    def test_a_worker_on_another_machine_puts_and_reads_files_over_http(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            (Path(td) / "config.toml").write_text("[queues.default]\nattempt_file_cap_mib = 0.0625\n")
            cfg = load_config(home=td)
            store = LocalStore(cfg)
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest={"workspace": "/w", "shards": [{"id": "S", "kind": "task", "cmd": "x"}]})
            srv, _ = start_daemon(cfg, host="127.0.0.1", port=0, token="tok")
            t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            t.start()
            try:
                url = f"http://127.0.0.1:{srv.server_address[1]}"
                remote = RemoteStore(DasteamConfig(home=Path(td), url=url, daemon_token="tok"), url)
                data = bytes(range(256)) * 100
                self.assertEqual(remote.put_attempt_file("j1", "S", 1, "out/a b.bin", data, note="n ü"),
                                 {"stored": True, "note": "n ü"})
                got = remote.get_attempt_file("j1", "S", 1, "out/a b.bin")
                self.assertEqual((got["data"], got["note"]), (data, "n ü"))
                self.assertIsNone(remote.get_attempt_file("j1", "S", 1, "log"))
                self.assertEqual([f["name"] for f in remote.list_attempt_files(job_id="j1", shard_id="S", attempt=1)],
                                 ["out/a b.bin"])
                listed = io.StringIO()
                with contextlib.redirect_stdout(listed):
                    rc = run_cli(["--home", td, "--url", url, "--token", "tok", "out", "j1", "S", "--attempt", "1"])
                self.assertEqual(rc, 0)
                self.assertEqual(listed.getvalue(), "a b.bin\t25600\tn ü\n")
                stranger = RemoteStore(DasteamConfig(home=Path(td), url=url), url)
                with self.assertRaises(RuntimeError):
                    stranger.put_attempt_file("j1", "S", 1, "log", b"x")
            finally:
                srv.shutdown()
                srv.server_close()
                store.close()


class TestDaemonCaps(unittest.TestCase):
    def test_a_put_over_the_coordinators_file_cap_is_refused_and_writes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            (Path(td) / "config.toml").write_text("[queues.default]\nattempt_file_cap_mib = 0.0625\n")
            cfg = load_config(home=td)
            store = LocalStore(cfg)
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest={"workspace": "/w", "shards": [{"id": "S", "kind": "task", "cmd": "x"}]})
            srv, _ = start_daemon(cfg, host="127.0.0.1", port=0, token="tok")
            t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            t.start()
            try:
                url = f"http://127.0.0.1:{srv.server_address[1]}"
                remote = RemoteStore(DasteamConfig(home=Path(td), url=url, daemon_token="tok"), url)
                # Over the coordinator's own file cap (64 KiB here; the client sends no cap): refused
                # before its body is read, nothing written.
                big = bytes(100 * 1024)
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_address[1], timeout=10)
                conn.putrequest("PUT", "/blob?job=j1&shard=S&attempt=1&name=out/big")
                conn.putheader("Authorization", "Bearer tok")
                conn.putheader("Content-Length", str(len(big)))
                conn.endheaders()
                resp = conn.getresponse()
                self.assertEqual((resp.status, json.loads(resp.read())["error_type"]), (413, "too_large"))
                conn.close()
                self.assertIsNone(store.attempt_file("j1", "S", 1, "out/big"))
                self.assertEqual([p for p in store.attempts_dir.rglob("*") if p.is_file()], [])
                got = remote.put_attempt_file("j1", "S", 1, "out/big", big)
                self.assertFalse(got["stored"])
                self.assertIn("over the cap of 65536", got["note"])
            finally:
                srv.shutdown()
                srv.server_close()
                store.close()


class TestRemoteDirIsRetired(unittest.TestCase):
    def test_a_config_naming_remote_dir_is_read_with_a_note(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            (Path(td) / "config.toml").write_text('[queues.default]\nremote_dir = "/nowhere/shared"\n')
            qc = load_config(home=td).queue_config("default")
            self.assertIn("remote_dir", qc.ignored)
            self.assertFalse(hasattr(qc, "remote_dir"))


if __name__ == "__main__":
    unittest.main()
