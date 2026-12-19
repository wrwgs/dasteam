"""Jobs and services do not inherit the agent session that started them; a retired session is no identity."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam import ctrl
from dasteam.adapters.base import (
    AGENT_IDENTITY_ENV,
    AGENT_SESSION_ENV,
    detect_cli_session,
    without_agent_identity,
)
from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import cli as queue_cli
from dasteam.queue import runner
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.worker import QueueWorker
from dasteam.queue.manifest import validate_manifest
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from test_git_source import _repo, worker_config

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

AGENT_ENV = {k: f"agent-{k.lower()}" for k in AGENT_IDENTITY_ENV}
DUMP = "import json, os, sys; json.dump(dict(os.environ), open(sys.argv[1], 'w'))"


class TestAgentSessionList(unittest.TestCase):
    def test_list_is_what_detect_cli_session_reads(self) -> None:
        self.assertEqual(
            set(AGENT_SESSION_ENV),
            {"GROK_SESSION_ID", "CLAUDE_CODE_SESSION_ID", "ANTIGRAVITY_CONVERSATION_ID",
             "CODEX_SESSION_ID", "CODEX_THREAD_ID", "DASTEAM_SESSION_ID", "DASTEAM_CLI"},
        )
        for var in AGENT_SESSION_ENV:
            with mock.patch.dict(os.environ, {k: "" for k in AGENT_SESSION_ENV}):
                if var == "DASTEAM_CLI":  # a name only next to a session id
                    os.environ.update({"DASTEAM_SESSION_ID": "sid", "DASTEAM_CLI": "mycli"})
                    self.assertEqual(detect_cli_session().cli, "mycli")
                else:
                    os.environ[var] = "sid"
                    self.assertEqual(detect_cli_session().session_id, "sid", var)

    def test_without_agent_identity_drops_the_list_and_dasteam_as(self) -> None:
        env = {**AGENT_ENV, "PATH": "/bin", "QUEUE_WHO": "Alice"}
        self.assertIn("DASTEAM_AS", AGENT_ENV)
        self.assertEqual(without_agent_identity(env), {"PATH": "/bin", "QUEUE_WHO": "Alice"})


class TestRunnerJobEnv(unittest.TestCase):
    def run_job(self, root: Path, *, who: str | None, env: dict[str, str] | None = None) -> dict[str, str]:
        out = root / "env.json"
        spec: dict = {
            "token": "tok-1",
            "claim_path": str(root / "claim.json"),
            "receipt_path": str(root / "receipt.json"),
            "log_path": str(root / "log.txt"),
            "cmd": [sys.executable, "-c", DUMP, str(out)],
            "cwd": str(root),
            "cores": 1,
            "unit": {},
            "env": env or {},
        }
        if who is not None:
            spec["who"] = who
        tpath = root / "token.json"
        tpath.write_text(json.dumps(spec))
        self.assertEqual(runner.run_attempt(tpath), 0)
        return json.loads(out.read_text())

    def test_job_has_no_agent_session_and_is_credited_to_its_submitter(self) -> None:
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, {**AGENT_ENV, "QUEUE_WHO": "Starter"}):
            job_env = self.run_job(Path(td), who="Alice")
        for var in AGENT_IDENTITY_ENV:
            self.assertNotIn(var, job_env)
        self.assertEqual(job_env["QUEUE_WHO"], "Alice")

    def test_explicit_job_env_is_applied_last(self) -> None:
        explicit = {"CODEX_THREAD_ID": "mine", "QUEUE_WHO": "Bob"}
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, AGENT_ENV):
            job_env = self.run_job(Path(td), who="Alice", env=explicit)
        self.assertEqual((job_env["CODEX_THREAD_ID"], job_env["QUEUE_WHO"]), ("mine", "Bob"))
        self.assertNotIn("CLAUDE_CODE_SESSION_ID", job_env)

    def test_shard_gets_only_its_own_queue_variables(self) -> None:
        # The process running the queue may itself run in a shard (a dispatcher under test in a
        # queued suite): its job's variables are not this shard's, a worker's name least of all.
        ambient = {k: f"ambient-{k.lower()}" for k in runner.SHARD_ENV}
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, ambient):
            job_env = self.run_job(Path(td), who="Alice", env={"QUEUE_ID": "j1", "QUEUE_OUT": "/out"})
        self.assertEqual({k: v for k, v in job_env.items() if k in runner.SHARD_ENV},
                         {"QUEUE_ID": "j1", "QUEUE_OUT": "/out", "QUEUE_WHO": "Alice"})

    def test_old_token_without_submitter_still_runs_and_sets_no_queue_who(self) -> None:
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, AGENT_ENV):
            os.environ.pop("QUEUE_WHO", None)
            job_env = self.run_job(Path(td), who=None)
        self.assertNotIn("QUEUE_WHO", job_env)
        for var in AGENT_IDENTITY_ENV:
            self.assertNotIn(var, job_env)


class TestSubmitterReachesTheToken(unittest.TestCase):
    def test_local_dispatcher_job_is_credited_to_its_submitter(self) -> None:
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, AGENT_ENV):
            root = Path(td)
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            out = root / "env.json"
            shard = {"id": "dump", "kind": "task", "cmd": [sys.executable, "-c", DUMP, str(out)], "cores": 1, "expected_s": 1,
                     "after": []}
            manifest, _ = validate_manifest({"version": 2, "workspace": str(root), "shards": [shard]}, queue_cfg=QueueConfig(name="q"))
            store.submit_job(job_id="j1", queue_name="q", who="Alice", team="t", prio="medium", label="l", manifest=manifest)
            disp = Dispatcher(store, cfg, queue_name="q")
            disp._acquire_lock()
            try:
                for _ in range(80):
                    disp.tick()
                    if store.get_job("j1")["state"] in ("done", "failed"):
                        break
                    time.sleep(0.25)
            finally:
                disp._release_lock()
                store.close()
            job_env = json.loads(out.read_text())
        self.assertEqual(job_env["QUEUE_WHO"], "Alice")
        self.assertNotIn("CLAUDE_CODE_SESSION_ID", job_env)
        self.assertNotIn("DASTEAM_AS", job_env)

    def test_remote_worker_passes_the_submitter_to_the_runner(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, worker_config(cfg), name="w", containment=PosixPgidBackend(), work_home=root / "w", checkouts_dir=root / "w" / "checkouts")
            for who in ("Alice", None):  # None: a spec from a dispatcher before it carried the submitter
                spec = {"token": f"tok-{who}", "job_id": "j1", "shard_id": "s", "cmd": ["true"], "cwd": str(root), "env": {},
                        "tree": "host", "source": {"project": "p", "commit": "0" * 40, "tree": "1" * 40, "root": str(root)}}
                if who:
                    spec["who"] = who
                with mock.patch("dasteam.queue.worker.subprocess.Popen"):
                    worker._spawn_attempt(spec, time.time())
                [tok] = [json.loads(p.read_text()) for p in (root / "w").rglob("*.token.json") if f"tok-{who}"[-12:] in p.name]
                self.assertEqual(tok.get("who"), who)
            store.close()


class TestProjectEnvIsTheSubmitters(unittest.TestCase):
    """The project's variables (`queue.toml` `[env]` required and optional) reach a shard as its
    submitter had them at submit, or not at all: never the value of the host that runs it, on the
    dispatcher's host and on a worker alike; the host's other variables (PATH, HOME) stay."""

    HOST = {"VEREX_ROOT": "/host/verex", "APTOS_CORE_ROOT": "/host/aptos"}

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.home = self.root / "home"
        self.ws = self.root / "ws"
        self.git_root = self.root / "git"
        # The workspace is a commit on the git server of this machine, the coordinator's.
        _repo(self.ws, {"queue.toml": '[env]\nrequired = ["VEREX_ROOT"]\noptional = ["APTOS_CORE_ROOT"]\n'})
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            f"[machine]\nremote = \"{self.git_root}\"\nenv = {{ TOOL_CACHE_DIR = \"/machine/cache\" }}\n"
            f"[queues.default]\ngit_root = \"{self.git_root}\"\n")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.qcfg = QueueConfig(name="default", mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                git_root=str(self.git_root))
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))
               and k not in self.HOST}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def submit(self, name: str, submitter: dict[str, str], shard_env: dict[str, str] | None = None) -> str:
        """An ad hoc job (`queue submit --manifest`) whose shard dumps its environment, submitted
        from an environment with the project's variables `submitter` (and no others)."""
        shard = {"id": name, "kind": "task", "after": [], "cores": 1, "expected_s": 5, "mem_gib": 0.5,
                 "cmd": [sys.executable, "-c", DUMP, str(self.root / f"{name}.json")], "env": shard_env or {}}
        mf = self.root / f"{name}.manifest.json"
        mf.write_text(json.dumps({"version": 2, "workspace": str(self.ws), "shards": [shard]}))
        out, err = io.StringIO(), io.StringIO()
        env = {**{k: v for k, v in os.environ.items() if k not in self.HOST}, **submitter}
        with mock.patch.dict(os.environ, env, clear=True), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli.run_cli(["--home", str(self.home), "submit", "--who", "Alice", "--no-notify",
                                    "--manifest", str(mf)])
        self.assertEqual(rc, 0, err.getvalue())
        return out.getvalue().split()[0]

    def submit_three(self) -> None:
        self.submit("sub", {"VEREX_ROOT": "/sub/verex", "APTOS_CORE_ROOT": "/sub/aptos"})
        self.submit("none", {"VEREX_ROOT": "/sub/verex"})
        self.submit("own", {}, shard_env={"APTOS_CORE_ROOT": "/manifest/aptos", "TOOL_CACHE_DIR": "/manifest/cache"})

    def assert_envs(self) -> None:
        keep = {*self.HOST, "PATH", "HOME", "TOOL_CACHE_DIR"}  # only these: a failure shows no other host variable
        envs = {n: {k: v for k, v in json.loads((self.root / f"{n}.json").read_text()).items() if k in keep}
                for n in ("sub", "none", "own")}
        self.assertEqual((envs["sub"]["VEREX_ROOT"], envs["sub"]["APTOS_CORE_ROOT"]), ("/sub/verex", "/sub/aptos"))
        self.assertEqual(envs["none"]["VEREX_ROOT"], "/sub/verex")
        self.assertNotIn("APTOS_CORE_ROOT", envs["none"])  # not the host's /host/aptos
        self.assertEqual(envs["own"]["APTOS_CORE_ROOT"], "/manifest/aptos")  # the manifest's own value stays
        self.assertNotIn("VEREX_ROOT", envs["own"])
        for env in envs.values():  # the machine's variables win over the shard's (`[machine] env`)
            self.assertEqual(env.get("TOOL_CACHE_DIR"), "/machine/cache")
        for env in envs.values():  # the host's own variables still reach the shard
            self.assertEqual((env.get("PATH"), env.get("HOME")), (os.environ.get("PATH"), os.environ.get("HOME")))

    def run_until_done(self, tick: Any) -> None:
        deadline = time.time() + 60.0
        while not all(j["state"] in ("done", "failed") for j in self.store.list_jobs(queue_name="default", active_only=False)):
            self.assertLess(time.time(), deadline, "the jobs did not end")
            tick()
            time.sleep(0.1)
        self.assertEqual({j["state"] for j in self.store.list_jobs(queue_name="default", active_only=False)}, {"done"})

    def test_carry_records_the_submitters_value_or_the_absence(self) -> None:
        self.submit_three()
        by_id = {s["id"]: s for j in self.store.list_jobs(queue_name="default", active_only=False)
                 for s in j["manifest"]["shards"]}
        self.assertEqual(by_id["sub"]["env"], {"VEREX_ROOT": "/sub/verex", "APTOS_CORE_ROOT": "/sub/aptos"})
        self.assertNotIn("unset_env", by_id["sub"])
        self.assertEqual(by_id["none"]["unset_env"], ["APTOS_CORE_ROOT"])
        self.assertEqual(by_id["own"]["unset_env"], ["VEREX_ROOT"])

    def test_local_dispatcher_host_value_never_reaches_the_job(self) -> None:
        self.submit_three()
        disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        disp._acquire_lock()
        try:
            with mock.patch.dict(os.environ, self.HOST):
                self.run_until_done(disp.tick)
        finally:
            for p in list(disp._runner_procs):
                p.wait(timeout=30.0)
            disp._reap_runners()
            disp._release_lock()
        self.assert_envs()

    def test_remote_worker_host_value_never_reaches_the_job(self) -> None:
        disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        worker = QueueWorker(self.store, self.cfg, name="w2", queue_name="default", qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                             containment=PosixPgidBackend(), work_home=self.root / "w", checkouts_dir=self.root / "w" / "checkouts")
        disp._acquire_lock()
        try:
            # The dispatcher's host under swap backpressure: every shard goes to the worker.
            with mock.patch.dict(os.environ, self.HOST), \
                    mock.patch.object(disp.sampler, "sample", return_value=_metrics(swap_out_mib_s=8.0)), \
                    mock.patch.object(worker.sampler, "sample", return_value=_metrics()):
                worker.tick()
                self.submit_three()

                def tick() -> None:
                    disp.tick()
                    worker.tick()
                self.run_until_done(tick)
        finally:
            for p in [*disp._runner_procs, *worker._runner_procs]:
                p.wait(timeout=30.0)
            disp._reap_runners()
            disp._release_lock()
        self.assertEqual({e.get("worker") for e in _events(disp, "end")}, {"w2"})
        self.assert_envs()


def _metrics(*, swap_out_mib_s: float = 0.0) -> HostMetrics:
    return HostMetrics(
        cores_total=8, cores_effective=8.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0, runq=1, mem_total_gib=64.0,
        mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0, swap_used_gib=0.0,
        swap_out_mib_s=swap_out_mib_s, pressure_level="normal", boot_id="test-boot", is_container=False,
        mem_slab_gib=0.0, mem_headroom_gib=38.0,
    )


def _events(disp: Dispatcher, ev: str) -> list[dict[str, Any]]:
    return [d for d in (json.loads(ln) for ln in disp.events.path.read_text().splitlines()) if d.get("ev") == ev]


class TestCtrlLaunchEnv(unittest.TestCase):
    def test_services_are_launched_without_the_agent_session(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            home.mkdir()
            c = ctrl.Ctrl(load_config(home=home, allow_unsafe_fs=True), "q")
            with mock.patch.dict(os.environ, {**AGENT_ENV, "KEEP_ME": "1"}), \
                    mock.patch("dasteam.ctrl.subprocess.Popen") as popen, \
                    contextlib.redirect_stderr(io.StringIO()):
                popen.return_value.poll.return_value = 3  # exited at start: only the launch matters
                for daemon in ("monitor", "dispatcher", "web", "recovery"):
                    c.up(daemon)
        self.assertEqual(popen.call_count, 4)
        for call in popen.call_args_list:
            env = call.kwargs["env"]
            self.assertEqual(env["KEEP_ME"], "1")
            for var in AGENT_IDENTITY_ENV:
                self.assertNotIn(var, env)


class TestResolveWho(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LocalStore(load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True))
        self.store.create_topic("t")
        self.store.join_session(session_id="live", agent="Priam", topics=["t"], status="working")
        self.store.join_session(session_id="gone", agent="Willi", topics=["t"], status="working")
        self.store.leave_session(session_id="gone")
        env = {k: v for k, v in os.environ.items() if k not in AGENT_IDENTITY_ENV and k != "QUEUE_WHO"}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def test_active_session_is_an_identity_and_a_retired_one_is_not(self) -> None:
        os.environ["CLAUDE_CODE_SESSION_ID"] = "live"
        self.assertEqual(queue_cli._resolve_who(self.store, None), "Priam")
        os.environ["CLAUDE_CODE_SESSION_ID"] = "gone"
        self.assertEqual(self.store.get_session(session_id="gone")["state"], "retired")
        with self.assertRaises(UsageError):
            queue_cli._resolve_who(self.store, None)
        self.assertEqual(queue_cli._resolve_who(self.store, "Paris"), "Paris")  # explicit still wins


if __name__ == "__main__":
    unittest.main()
