"""`queue unpin` lifts `remote = false` from a queued job's shards that have not started."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import threading
import time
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
from dasteam.queue.worker import QueueWorker
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import UsageError


def _metrics(*, cores: float, mem_avail_gib: float, swap_out_mib_s: float = 0.0) -> HostMetrics:
    return HostMetrics(
        cores_total=int(cores), cores_effective=cores, cpu_busy_pct=10.0, cpu_idle_pct=90.0, runq=1,
        mem_total_gib=64.0, mem_avail_gib=mem_avail_gib, mem_used_gib=64.0 - mem_avail_gib,
        swap_total_gib=0.0, swap_used_gib=0.0, swap_out_mib_s=swap_out_mib_s, pressure_level="normal",
        boot_id="test-boot", is_container=False, mem_slab_gib=0.0, mem_headroom_gib=mem_avail_gib - 2.0,
    )


def _shard(sid: str, *, remote: bool, after: list[str] | None = None, cmd: list[str] | None = None) -> dict:
    sh = {"id": sid, "kind": "task", "cmd": cmd or ["true"], "cores": 1, "mem_gib": 0.5, "no_writes": True,
          "remote": remote}
    if after:
        sh["after"] = after
    return sh


class TestUnpin(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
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
            rc = queue_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def submit(self, jid: str, shards: list[dict]) -> None:
        manifest, _ = validate_manifest({"label": "pinned", "shards": shards}, base_dir=self.home,
                                        queue_cfg=self.cfg.queue_config("default"))
        self.store.submit_job(job_id=jid, queue_name="default", who="Hector", team="t", prio="medium",
                              label="pinned", manifest=manifest)

    def remote_of(self, jid: str) -> dict[str, tuple[bool, str | None]]:
        job = self.store.get_job(jid)
        return {sh["id"]: (sh["remote"], sh.get("unpinned_by")) for sh in job["manifest"]["shards"]}

    def test_unpins_only_shards_not_started(self) -> None:
        self.submit("j1", [_shard("a", remote=False), _shard("b", remote=False), _shard("c", remote=False),
                           _shard("d", remote=False, after=["a"]), _shard("e", remote=True)])
        self.store.update_job_state(job_id="j1", state="running",
                                    shards=[{"shard_id": "a", "state": "running"}, {"shard_id": "b", "state": "done"},
                                            {"shard_id": "c", "state": "cancelled"}])
        rc, out, _ = self.q("unpin", "j1", "--who", "Priam", "--note", "mac2 is idle")
        self.assertEqual((rc, out), (0, "j1 unpinned 1 shard\n"))
        self.assertEqual(self.remote_of("j1"), {"a": (False, None), "b": (False, None), "c": (False, None),
                                                "d": (True, "Priam"), "e": (True, None)})
        [mail] = [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "queue-unpin"]
        self.assertEqual((mail["to"], mail["priority"]), (["Hector"], "fyi"))  # fyi: no cold wake
        self.assertIn("Priam unpinned 1 shard of job j1", mail["body"])
        self.assertIn("mac2 is idle", mail["body"])
        # Nothing pinned is left among the shards not started.
        rc, _, err = self.q("unpin", "j1", "--who", "Priam")
        self.assertEqual(rc, 64)
        self.assertEqual(len(err.strip().splitlines()), 1)

    def test_one_shard_json_and_usage_errors(self) -> None:
        self.submit("j2", [_shard("a", remote=False), _shard("b", remote=False)])
        rc, out, _ = self.q("unpin", "j2/b", "--who", "Priam", "--json")
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out), {"job_id": "j2", "shard_id": "b", "unpinned": ["b"]})
        self.assertEqual(self.remote_of("j2"), {"a": (False, None), "b": (True, "Priam")})
        self.assertEqual(self.q("unpin", "j2/b", "--who", "Priam")[0], 64)  # already unpinned
        self.assertEqual(self.q("unpin", "j2/zz", "--who", "Priam")[0], 64)  # unknown shard
        self.assertEqual(self.q("unpin", "nope", "--who", "Priam")[0], 64)  # unknown job
        self.assertEqual(self.q("unpin", "j2")[0], 64)  # no identity
        with self.assertRaises(UsageError):
            self.store.unpin_job(job_id="nope", by="Priam")
        rc, out, _ = self.q("unpin", "j2", "--who", "Priam")
        self.assertEqual((rc, out), (0, "j2 unpinned 1 shard\n"))


class TestUnpinMovesShardsToRemoteWorker(unittest.TestCase):
    def test_running_dispatcher_places_unpinned_shard_on_remote_worker(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            home1, home2, work_dir = root / "home1", root / "home2", root / "repo"
            work_dir.mkdir(parents=True)
            cfg1 = load_config(home=home1)
            cfg1.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
            store1 = LocalStore(cfg1)
            srv, _ = start_daemon(cfg1, host="127.0.0.1", port=0, token="tok-unpin")
            st = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            st.start()
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            disp = Dispatcher(store1, cfg1, queue_name="default", containment=PosixPgidBackend())
            worker = QueueWorker(
                RemoteStore(DasteamConfig(home=home2, url=url, daemon_token="tok-unpin"), url),
                DasteamConfig(home=home2, url=url, daemon_token="tok-unpin"),
                name="mac2", queue_name="default", accepts={"task"},
                qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                containment=PosixPgidBackend(), work_home=home2,
            )
            try:
                # The dispatcher host is under swap backpressure: a local-only shard has nowhere to start.
                with mock.patch.object(disp.sampler, "sample",
                                       return_value=_metrics(cores=8.0, mem_avail_gib=20.0, swap_out_mib_s=8.0)), \
                        mock.patch.object(worker.sampler, "sample", return_value=_metrics(cores=16.0, mem_avail_gib=32.0)):
                    worker.tick()
                    manifest, _ = validate_manifest(
                        {"label": "pinned", "shards": [_shard("t1", remote=False, cmd=["python3", "-c", "print('ok')"])]},
                        base_dir=work_dir, queue_cfg=cfg1.queue_config("default"))
                    store1.submit_job(job_id="j-pin", queue_name="default", who="alice", team="default",
                                      prio="medium", label="pinned", manifest=manifest)
                    for _ in range(3):
                        disp.tick()
                        worker.tick()
                    self.assertEqual(store1.get_job("j-pin")["shards"][0]["state"], "ready")

                    # Unpinned over RPC (RemoteStore), the same dispatcher places it on mac2.
                    out = io.StringIO()
                    err = io.StringIO()
                    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                        rc = queue_cli(["unpin", "j-pin", "--who", "Priam", "--url", url, "--token", "tok-unpin",
                                        "--home", str(home2)])
                    self.assertEqual((rc, out.getvalue()), (0, "j-pin unpinned 1 shard\n"), err.getvalue())
                    self.assertIn("alice not told", err.getvalue())  # team `default` has no topic: no mail, still unpinned
                    deadline = time.time() + 10.0
                    while time.time() < deadline:
                        disp.tick()
                        worker.tick()
                        if store1.get_job("j-pin")["state"] in ("done", "failed", "cancelled"):
                            break
                        time.sleep(0.1)
                    job = store1.get_job("j-pin")
                    self.assertEqual(job["state"], "done")
                    self.assertEqual(job["shards"][0]["attempt_host"], f"{REMOTE_HOST_PREFIX}mac2")
            finally:
                worker._release_lock()
                disp._release_lock()
                srv.shutdown()
                srv.server_close()
                st.join(timeout=2.0)
                store1.close()


if __name__ == "__main__":
    unittest.main()
