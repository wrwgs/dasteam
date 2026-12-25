# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A shared service is the machine's (docs/scheduling.md, "Shared services and local servers"): the
machine's worker starts and keeps the services of its machine's config, finds them outside its own
shards and measures them there; no shard owns one, and the dispatcher runs none."""

from __future__ import annotations

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.config import load_config
from dasteam.platform import containment as cm
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.services import MachineServices
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from cluster import Cluster, git_server_toml, git_workspace
from native_python import native_python

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

# A service that forks into its own session and runs a minute, as `sccache --start-server` does.
DAEMON = "import os, sys, time\nif os.fork(): sys.exit(0)\nos.setsid(); time.sleep(60)"
# A shard's client of the service's name: it runs in the shard's process group a few seconds.
CLIENT = "import time; time.sleep(6)"
# A shard whose client starts the server, as a compile server's client does: in its own session,
# with the shard's environment (its token), holding 200 MiB, and the client then waits.
STARTS_SERVER = ("import os, sys, time\n"
                 "if os.fork() == 0:\n"
                 "    os.setsid(); b = bytearray(200 << 20); b[::4096] = b'x' * len(b[::4096]); time.sleep(60); sys.exit(0)\n"
                 "time.sleep(6)")


def unique_name() -> str:
    """A process name no other process on the host has (15 characters: Linux keeps no more): the
    worker finds a service by its name on the whole host, so a concurrent run's is not this one."""
    return f"svc{uuid.uuid4().hex[:12]}"


class _Machine(unittest.TestCase):
    """A coordinator whose machine config declares the managed service `fake` (the process name
    `self.name`), with its worker (`coordinator`) and a workspace to submit from."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(os.path.realpath(self.tmp.name))
        self.name = unique_name()
        self.server = self.home / self.name
        self.server.symlink_to(native_python())
        service = f'[queues.default.services.fake]\ncmd = ["{self.server}", "-c", {DAEMON!r}]\n'.replace("'", '"')
        (self.home / "config.toml").write_text(git_server_toml(self.home / "git") + service)
        self.ws = git_workspace(self.home / "ws")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.cluster = Cluster(self.store, self.cfg, self.home / "hosts")
        self.worker = self.cluster.workers["coordinator"]

    def tearDown(self) -> None:
        try:
            self.cluster.close()
        finally:
            for p in self.pids():
                os.kill(p, 9)
            self._env.stop()
            self.store.close()
            self.tmp.cleanup()

    def pids(self, *, outside: set[int] = frozenset()) -> list[int]:
        """The processes of the service's name, without those in the process groups `outside`."""
        out = subprocess.run(["pgrep", "-x", self.name], capture_output=True, text=True).stdout
        return [p for p in (int(x) for x in out.split()) if os.getpgid(p) not in outside]

    def submit(self, code: str) -> str:
        """A job of one shard that runs `code` as a process of the service's name; its id."""
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), "submit", "--who", "T", "--no-writes", "--after", "none",
                            "--cwd", str(self.ws), "--", str(self.server), "-c", code])
        self.assertEqual(rc, 0, err.getvalue())
        return out.getvalue().split()[0]

    def running_unit(self, job_id: str) -> dict:
        """The worker's unit of the job's shard once its process group is known."""
        def unit() -> dict | None:
            return next((e for e in self.worker._units.values() if e["job_id"] == job_id and e.get("pgid")), None)
        self.cluster.run(job_id, until=lambda: unit() is not None)
        return unit()

    def state(self) -> dict:
        return self.store.get_queue_meta("default", worker_state_key("coordinator"))


class TestTheWorkerKeepsItsMachinesServices(_Machine):
    def test_started_by_the_worker_and_again_when_gone(self) -> None:
        self.assertEqual(self.worker.containment.shared_services, frozenset({self.name}))
        self.worker.services.start_all()  # as `queue worker` does when it starts
        time.sleep(0.5)
        first = self.pids()
        self.assertEqual(len(first), 1)
        self.worker.services.started_at["fake"] = 0.0  # as if started long ago
        self.cluster.tick()
        self.assertEqual(self.pids(), first)  # running: left alone
        self.assertEqual(self.worker.services.restarted, {})
        os.kill(first[0], 9)
        time.sleep(0.3)
        self.cluster.tick()  # the worker finds it gone and starts it again
        time.sleep(0.5)
        second = self.pids()
        self.assertEqual(len(second), 1)
        self.assertNotEqual(second, first)
        self.assertEqual([r["service"] for r in self.state()["services_restarted"].values()], ["fake"])
        self.cluster.tick()  # the dispatcher raises the alert and acknowledges it
        alerts = [a["detail"] for a in self.store.list_alerts() if a["kind"] == "service_restarted"]
        self.assertEqual(alerts, ["queue 'default': service 'fake' on coordinator was not running; "
                                  "its worker started it again"])
        self.cluster.tick()
        self.assertEqual(self.state()["services_restarted"], {})  # acknowledged
        self.cluster.tick()
        self.assertEqual(len([a for a in self.store.list_alerts() if a["kind"] == "service_restarted"]), 1)
        # Its memory, by name, in the worker's heartbeat and in the tick, for that worker.
        self.assertIn("fake", self.state()["services_mem_gib"])
        last = self.store.get_queue_meta("default", "last_tick")
        self.assertIn("fake", last["workers"]["coordinator"]["services_mem_gib"])
        self.assertNotIn("services_mem_gib", last)


class TestAShardsProcessesAreNotTheService(_Machine):
    def test_a_shards_client_of_the_same_name_is_not_the_service(self) -> None:
        self.worker.services.started_at["fake"] = time.time()  # no restart before the shard runs
        unit = self.running_unit(self.submit(CLIENT))
        deadline = time.monotonic() + 5.0
        while not (clients := self.pids()) and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(len(clients), 1)  # the shard's client alone
        self.worker.services.started_at["fake"] = 0.0
        self.cluster.tick_workers()
        time.sleep(0.5)
        # The client in the shard's process group is not the service: the worker started it.
        self.assertEqual(len(self.pids(outside={int(unit["pgid"])})), 1)
        self.assertEqual([r["service"] for r in self.worker.services.restarted.values()], ["fake"])

    def test_a_server_a_shard_started_is_charged_to_the_service_not_the_shard(self) -> None:
        if cm.psutil is None:
            self.skipTest("the token scan needs psutil")
        self.worker.services.started_at["fake"] = time.time()  # the shard starts the server
        job_id = self.submit(STARTS_SERVER)
        unit = self.running_unit(job_id)
        outside = {int(unit["pgid"])}
        deadline = time.monotonic() + 10.0
        server_pids: list[int] = []
        published = None
        state = None
        while time.monotonic() < deadline:
            self.cluster.tick_workers()
            state = self.state()
            units = [u for u in state["units"].values() if u["job_id"] == job_id]
            server_pids = self.pids(outside=outside)
            if units and server_pids and state.get("services_mem_gib", {}).get("fake", 0.0) > 0.15:
                published = units[0]
                break
            time.sleep(0.05)
        self.assertIsNotNone(published, f"server did not publish >0.15 GiB before deadline; state={state}")
        assert published is not None and state is not None
        self.assertLess(published["mem_gib"], 0.1)  # the shard's client only
        self.assertGreater(state["services_mem_gib"]["fake"], 0.15)  # the server, outside the shard
        [server] = server_pids
        self.worker.services.started_at["fake"] = 0.0
        self.cluster.tick_workers()
        self.assertEqual(self.worker.services.restarted, {})  # the server is the service: none started
        self.cluster.run(job_id)
        self.assertEqual(self.store.get_job(job_id)["state"], "done")
        self.assertIn(server, self.pids())  # the shard ended; the machine's server runs on


class TestAClientIsNotTheRunningServer(unittest.TestCase):
    def setUp(self) -> None:
        self.services = MachineServices(SimpleNamespace(managed_services={"cc": {"cmd": ["ccserver"]}}, services=[]))
        self.now = 1000.0

    def started(self, table: list, sessions: dict[int, int], shards: set[int]) -> bool:
        """Whether a tick two minutes after the last one starts the service again."""
        self.now += 120.0
        with mock.patch.object(self.services, "start") as start, mock.patch("os.getsid", lambda pid: sessions[pid]):
            self.services.ensure(table, shards, self.now)
        return start.called

    def test_a_client_that_outlived_its_shard(self) -> None:
        server, client = (10, 1, 9, "ccserver"), (50, 1, 40, "ccserver")
        sessions = {1: 1, 10: 9, 50: 40}
        self.assertFalse(self.started([server, client], sessions, {40}))
        self.assertFalse(self.started([server, client], sessions, set()))  # the shard ended
        self.assertTrue(self.started([client], sessions, set()))  # the server went, the client is left

    def test_a_client_of_a_build_outside_the_queue(self) -> None:
        table = [(60, 1, 60, "zsh"), (61, 60, 61, "cargo"), (62, 61, 61, "ccserver")]
        sessions = {1: 1, 60: 60, 61: 60, 62: 60}
        self.assertTrue(self.started(table, sessions, set()))
        # The server it starts detaches into its own session and is the service.
        self.assertFalse(self.started([*table, (70, 1, 69, "ccserver")], {**sessions, 70: 69}, set()))


class TestProjectServicesAreRetired(unittest.TestCase):
    def test_queue_toml_services_is_ignored_with_a_note(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(os.path.realpath(td))
            (home / "config.toml").write_text(git_server_toml(home / "git"))
            ws = home / "ws"
            ws.mkdir()
            (ws / "queue.toml").write_text('project = "p"\nqueue = "default"\n'
                                           '[services.sccache]\ncmd = ["sccache", "--start-server"]\n'
                                           '[nodes.n]\ncmd = ["true"]\nafter = []\n')
            git_workspace(ws)
            env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
            out, err = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, env, clear=True), contextlib.chdir(ws), \
                    contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = queue_cli(["--home", str(home), "run", "n", "--who", "T"])
            self.assertEqual(rc, 0, err.getvalue())
            self.assertEqual(err.getvalue().count("queue.toml [services] is ignored"), 1)


if __name__ == "__main__":
    unittest.main()
