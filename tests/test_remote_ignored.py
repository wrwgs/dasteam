"""`remote`, `--local-only` and `queue unpin` are accepted and have no effect: placement is the
scheduler's alone."""

from __future__ import annotations

import contextlib
import io
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import DasteamConfig, QueueConfig, load_config
from dasteam.daemon.server import start_daemon
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from test_git_source import _repo
from test_job_placement import FakeTreeWorker, with_commit

NOTICE = "remote/per_host/host_tree/--local-only are ignored: placement is the queue's"
# The dispatcher host under swap backpressure: nothing starts there
SWAPPING = HostMetrics(
    cores_total=8, cores_effective=8.0, cpu_busy_pct=10.0, cpu_idle_pct=90.0, runq=1, mem_total_gib=64.0,
    mem_avail_gib=20.0, mem_used_gib=44.0, swap_total_gib=0.0, swap_used_gib=0.0, swap_out_mib_s=8.0,
    pressure_level="normal", boot_id="test-boot", is_container=False, mem_slab_gib=0.0, mem_headroom_gib=18.0,
)


class _Base(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.home, self.ws = self.root / "home", self.root / "ws"
        # The workspace is a commit on the git server of this machine, the coordinator's.
        _repo(self.ws, {"a.txt": "a"})
        git_root = self.root / "git"
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            f"[machine]\nremote = \"{git_root}\"\n[queues.default]\ngit_root = \"{git_root}\"\n"
            # A queue.toml's nodes go to the queue of its project, named as its directory.
            f"[queues.ws]\ngit_root = \"{git_root}\"\n")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8,
                                                 git_root=str(git_root))
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="benchmarking")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                rc = queue_cli(["--home", str(self.home), *argv])
            except SystemExit as e:  # argparse
                rc = e.code
        return rc, out.getvalue(), err.getvalue()

    def submit(self, *argv: str) -> str:
        """`queue submit`, which must succeed; its stderr."""
        rc, _, err = self.q("submit", "--who", "Hector", "--no-notify", *argv)
        self.assertEqual(rc, 0, err)
        return err

    def manifest_file(self, text: str) -> str:
        path = self.ws / "m.toml"
        path.write_text(text, encoding="utf-8")
        return str(path)


class TestPlacement(_Base):
    def started_on_worker(self, script: dict) -> list[str]:
        """The shards a fake remote worker is given over three real dispatcher ticks, while the
        dispatcher's own host can start nothing."""
        disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        worker = FakeTreeWorker(self.store, "mac2", script)
        try:
            with mock.patch.object(disp.sampler, "sample", return_value=SWAPPING):
                for _ in range(3):
                    worker.tick()
                    disp.tick()
                worker.tick()
        finally:
            disp._release_lock()
        return worker.started

    def assert_on_worker(self) -> None:
        [job] = self.store.list_jobs(queue_name="default")
        [shard] = self.store.get_job(job["id"])["shards"]
        self.assertEqual(shard["attempt_host"], f"{REMOTE_HOST_PREFIX}mac2")

    def test_a_remote_false_shard_is_placed_on_a_remote_worker(self) -> None:
        path = self.manifest_file('[[shards]]\nid = "t1"\ncmd = ["true"]\nafter = []\nremote = false\nmem_gib = 0.5\n')
        self.submit("-m", path)
        self.assertEqual(self.started_on_worker({"t1": [(9, None)]}), ["t1"])
        self.assert_on_worker()

    def test_a_local_only_job_is_placed_on_a_remote_worker(self) -> None:
        self.submit("--local-only", "--no-writes", "--after", "none", "--mem", "0.5", "--cwd", str(self.ws), "--", "true")
        self.assertEqual(self.started_on_worker({"main": [(9, None)]}), ["main"])
        self.assert_on_worker()

    def test_a_job_queued_with_remote_false_is_placed_on_a_remote_worker(self) -> None:
        """A manifest stored before `remote` was ignored: the job is placed on the worker, whole."""
        manifest, _ = validate_manifest(
            {"shards": [{"id": "B", "cmd": ["true"], "outputs": ["out"], "mem_gib": 0.5},
                        {"id": "T", "cmd": ["true"], "outputs": [], "after": ["B"], "mem_gib": 0.5}]},
            base_dir=self.ws, queue_cfg=self.cfg.queue_config("default"))
        for sh in manifest["shards"]:
            sh["remote"] = False
        self.store.submit_job(job_id="j-old", queue_name="default", who="Hector", team="t", prio="medium",
                              label="old", manifest=with_commit(manifest, self.ws))
        self.assertEqual(self.started_on_worker({"B": [(1, {})], "T": [(9, None)]}), ["B", "T"])


class TestNotice(_Base):
    def test_a_manifest_naming_remote_gets_one_line(self) -> None:
        path = self.manifest_file(
            '[defaults]\nremote = false\nafter = []\n\n[[shards]]\nid = "a"\ncmd = ["true"]\nremote = "nonsense"\n\n'
            '[[shards]]\nid = "b"\ncmd = ["true"]\nremote = true\n')
        err = self.submit("-m", path)
        self.assertEqual(err.count(NOTICE), 1, err)
        err = self.submit("-m", path, "--verbose", "--local-only")
        self.assertEqual(err.count(NOTICE), 1, err)
        [job, _] = self.store.list_jobs(queue_name="default")
        self.assertNotIn("remote", self.store.get_job(job["id"])["manifest"]["shards"][0])

    def test_no_line_without_them(self) -> None:
        err = self.submit("--no-writes", "--after", "none", "--cwd", str(self.ws), "--", "true")
        self.assertNotIn(NOTICE, err)

    def test_queue_run_takes_a_node_with_remote_and_local_only(self) -> None:
        toml = self.ws / "queue.toml"
        toml.write_text('[nodes.bench]\ncmd = ["true"]\nafter = []\nremote = false\n\n[nodes.plain]\ncmd = ["true"]\nafter = []\n',
                        encoding="utf-8")
        for argv in (["bench"], ["plain", "--local-only"], ["bench", "--local-only"]):
            rc, _, err = self.q("--file", str(toml), "run", "--who", "Hector", "--no-notify", *argv)
            self.assertEqual((rc, err.count(NOTICE)), (0, 1), err)

    def test_local_only_is_not_in_the_help(self) -> None:
        for cmd in ("run", "submit"):
            rc, out, _ = self.q(cmd, "--help")
            self.assertEqual(rc, 0)
            self.assertNotIn("--local-only", out)


class TestUnpin(_Base):
    def test_unpin_does_nothing_and_says_so(self) -> None:
        self.submit("--no-writes", "--after", "none", "--cwd", str(self.ws), "--", "true")
        [job] = self.store.list_jobs(queue_name="default")
        before = self.store.get_job(job["id"])
        for target in (job["id"], f"{job['id']}/main", "no-such-job"):
            rc, out, err = self.q("unpin", target, "--who", "Priam", "--note", "mac2 is idle")
            self.assertEqual((rc, out, err), (0, "", f"queue: {NOTICE}\n"))
        self.assertEqual(self.store.get_job(job["id"]), before)
        rc, out, _ = self.q("--help")
        self.assertEqual(rc, 0)
        self.assertNotIn("unpin", out)

    def test_an_older_clients_unpin_rpc_is_a_usage_error(self) -> None:
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0, token="tok")
        thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            client = RemoteStore(DasteamConfig(home=self.root / "client", url=url, daemon_token="tok"), url)
            with self.assertRaisesRegex(UsageError, "method not allowed: unpin_job"):
                client.unpin_job(job_id="j", by="Priam")
        finally:
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
