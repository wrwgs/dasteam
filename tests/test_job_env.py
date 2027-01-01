# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Jobs and services do not inherit the agent session that started them; a retired session is no identity."""

from __future__ import annotations

import contextlib
import copy
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.daemon import roles
from dasteam.adapters.base import (
    AGENT_IDENTITY_ENV,
    AGENT_SESSION_ENV,
    detect_cli_session,
    without_agent_identity,
)
from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue import cli as queue_cli
from dasteam.queue import runner, scheduler
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.eventlog import QueueEventLog
from dasteam.queue.worker import QueueWorker, worker_cmd_key
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from cluster import Cluster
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

    def test_tmpdir_defaults_to_attempt_scratch_dir_when_unset_or_empty(self) -> None:
        # Clear tempfile's cached dir inside each patched env so a parent TMPDIR (e.g. from the
        # queue runner itself) does not stick to tempfile.gettempdir() while the child gate process
        # sees TMPDIR unset or empty.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            base_env = {k: v for k, v in os.environ.items() if k != "TMPDIR"}
            with mock.patch.dict(os.environ, base_env, clear=True):
                job_env = self.run_job(root, who="Alice")
                with mock.patch.object(tempfile, "tempdir", None):
                    default_tmpdir = Path(tempfile.gettempdir())
            expected = Path(job_env["TMPDIR"])
            self.assertEqual(expected.parent, default_tmpdir)
            self.assertTrue(expected.name.startswith("q-"))
            self.assertFalse(expected.exists())
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with mock.patch.dict(os.environ, {"TMPDIR": ""}):
                job_env = self.run_job(root, who="Alice")
                with mock.patch.object(tempfile, "tempdir", None):
                    default_tmpdir = Path(tempfile.gettempdir())
            expected = Path(job_env["TMPDIR"])
            self.assertEqual(expected.parent, default_tmpdir)
            self.assertTrue(expected.name.startswith("q-"))
            self.assertFalse(expected.exists())
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            custom = root / "custom-tmp"
            custom.mkdir()
            with mock.patch.dict(os.environ, {"TMPDIR": str(custom)}):
                job_env = self.run_job(root, who="Alice")
            self.assertEqual(job_env["TMPDIR"], str(custom))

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


class TestJobWrites(unittest.TestCase):
    """A job's declared writes go to a worker once per job, not in each of its runs."""

    def test_a_run_gets_its_jobs_writes_from_the_command(self) -> None:
        src = {"project": "0" * 16, "commit": "0" * 40, "tree": "1" * 40, "root": "/w",
               "writes": {"b": ["out"], "s1": ["r1"], "s2": ["r2"]}}
        shards = [{"id": "b", "kind": "build", "writes": ["/w/out"]}] + [
            {"id": s, "kind": "task", "writes": [f"/w/r{s[1]}"], "after": ["b"]} for s in ("s1", "s2")]
        job = {"id": "j1", "manifest": {"source": src, "shards": shards}, "shards": []}
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default")
            disp.qcfg.git_root = str(root / "git")
            whole = {s: disp._writes_back_fields(job, shards[i], 1) for i, s in ((1, "s1"), (2, "s2"))}
            self.assertEqual(whole["s1"]["writes_back"]["job_paths"], ["out", "r1", "r2"])
            self.assertEqual(whole["s1"]["writes_back"]["build_paths"], ["out"])
            runs = {f"tok-{s}": {"token": f"tok-{s}", "job_id": "j1", "shard_id": s,
                                 **disp._writes_back_fields(job, shards[i], 1, once_per_job=True)}
                    for i, s in ((1, "s1"), (2, "s2"))}
            self.assertNotIn("job_paths", runs["tok-s1"]["writes_back"])
            by_job = disp._job_writes(SimpleNamespace(active_jobs=[job]), runs, {})
            self.assertEqual(by_job, {"j1": {"job_paths": ["out", "r1", "r2"], "build_paths": ["out"]}})
            # Kept from the last command; none for runs that carry their own (a worker of before).
            self.assertIs(disp._job_writes(SimpleNamespace(active_jobs=[]), runs, by_job)["j1"], by_job["j1"])
            self.assertEqual(disp._job_writes(SimpleNamespace(active_jobs=[job]), {"t": {"job_id": "j1", **whole["s1"]}}, {}), {})

            worker = QueueWorker(store, worker_config(cfg), name="w", containment=PosixPgidBackend(), work_home=root / "w",
                                 checkouts_dir=root / "w" / "checkouts")
            store.set_queue_meta("default", worker_cmd_key("w"), {"t": time.time(), "run": runs, "job_writes": by_job})
            got = {}
            with mock.patch.object(worker, "_spawn_attempt", lambda spec, now: got.update({spec["shard_id"]: spec["writes_back"]})):
                state = worker.tick()
            self.assertEqual(got, {s: f["writes_back"] for s, f in whole.items()})
            self.assertTrue(state["job_writes"])
            store.close()


class TestKeptManifest(unittest.TestCase):
    """An active job's manifest is parsed once while its text stays the same, with what follows from it."""

    def test_kept_until_its_text_changes_or_its_job_ends(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = LocalStore(load_config(home=Path(td) / "home", allow_unsafe_fs=True))
            text = json.dumps({"workspace": "/w", "shards": [{"id": "a", "writes": ["/w/out"]}]})
            m = store._manifest("j", text, "queued")
            self.assertIs(store._manifest("j", text + "", "running"), m)
            job = {"id": "j", "manifest": m}
            with mock.patch.object(scheduler, "job_roots", wraps=scheduler.job_roots) as roots:
                first = scheduler.execution_writes(job, m["shards"][0])
                first.append("a caller's own")
                self.assertEqual(len(scheduler.execution_writes(job, m["shards"][0])), 1)
                self.assertEqual(roots.call_count, 1)
            plain = scheduler.job_keys(job)
            self.assertIs(scheduler.job_keys(job), plain)
            self.assertIsNot(scheduler.job_keys({**job, "held_checkout": "t"}), plain)
            changed = store._manifest("j", json.dumps({**m, "reasons": {}}), "running")
            self.assertIn("reasons", changed)
            self.assertEqual(changed.derived, {})
            self.assertIs(type(copy.deepcopy(m)), dict)  # a copy may be changed: it keeps nothing
            self.assertIs(type(store._manifest("j", text, "done")), dict)
            self.assertEqual(store._manifests, {})
            store.close()

    def test_a_batch_of_events_is_one_write_in_order(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            seen: list[dict] = []
            log = QueueEventLog(Path(td), "q", observer=seen.append)
            with mock.patch.object(log, "_write", wraps=log._write) as write:
                log.event("tick", 1.0)
                with log.batch():
                    log.event("wait", 1.0, shard="a")
                    log.event("wait", 1.0, shard="b")
                    self.assertEqual(len(seen), 3)
                    other = threading.Thread(target=log.event, args=("sweep", 1.0))
                    other.start()
                    other.join()
                with log.batch():
                    pass
                self.assertEqual(write.call_count, 3)
            got = [json.loads(x) for x in log.path.read_text().splitlines()]
            self.assertEqual([(e["ev"], e.get("shard")) for e in got],
                             [("tick", None), ("sweep", None), ("wait", "a"), ("wait", "b")])


class TestShareOfTheCpu(unittest.TestCase):
    def test_a_shard_is_weighted_by_its_admitted_cores_and_at_least_one(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            backend = PosixPgidBackend()
            worker = QueueWorker(store, worker_config(cfg), name="w", containment=backend, work_home=root / "w", checkouts_dir=root / "w" / "checkouts")
            shares = []
            for i, cores in enumerate(({"cores": 12, "admitted_cores": 1.4}, {"cores": 4, "admitted_cores": 4.9},
                                       {"cores": 1, "admitted_cores": 0.3}, {"cores": 4})):  # the last: an older dispatcher
                spec = {"token": f"tok-{i}", "job_id": "j1", "shard_id": "s", "cmd": ["true"], "cwd": str(root), "env": {},
                        "tree": "host", "source": {"project": "p", "commit": "0" * 40, "tree": "1" * 40, "root": str(root)}, **cores}
                with mock.patch("dasteam.queue.worker.subprocess.Popen"), \
                        mock.patch.object(backend, "create_unit", wraps=backend.create_unit) as unit:
                    worker._spawn_attempt(spec, time.time())
                shares.append(unit.call_args.kwargs["cores"])
            self.assertEqual(shares, [1.4, 4.9, 1.0, 4.0])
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

    def run_until_done(self, c: Cluster) -> None:
        c.run([j["id"] for j in self.store.list_jobs(queue_name="default", active_only=False)])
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
        with Cluster(self.store, self.cfg, self.root) as c, mock.patch.dict(os.environ, self.HOST):
            self.run_until_done(c)
        self.assert_envs()

    def test_remote_worker_host_value_never_reaches_the_job(self) -> None:
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c, mock.patch.dict(os.environ, self.HOST):
            c.add_worker("w2")
            c.tick_workers()
            self.submit_three()
            self.run_until_done(c)
            self.assertEqual(c.ran_on(), {"w2"})
        self.assert_envs()



class TestWorkerSecretsStayWithTheWorker(unittest.TestCase):
    """A shard's command starts without the secrets of its worker's environment (`[machine]`
    `drop_env`, `pass_env`); a variable its manifest sets passes, whatever its name."""

    HOST = {"DASTEAM_TOKEN": "s1", "GH_TOKEN": "s2", "SOME_API_KEY": "s3", "db_password": "s4", "JOB_TOKEN": "s5",
            "KEPT_TOKEN": "kept", "TOKENIZERS_DIR": "/t", "MONKEY": "m", "PATHS": "p"}

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(os.path.realpath(tmp.name))

    def load(self, machine: str):
        home = self.root / "home"
        home.mkdir(exist_ok=True)
        git_root = self.root / "git"
        (home / "config.toml").write_text(f'[machine]\nremote = "{git_root}"\n{machine}\n'
                                          f'[queues.default]\ngit_root = "{git_root}"\n', encoding="utf-8")
        return load_config(home=home, allow_unsafe_fs=True)

    def run_shard(self, machine: str) -> tuple[dict[str, str], str]:
        """The `HOST` variables a shard of a worker with the config `machine` got, its manifest
        setting `JOB_TOKEN` (values are this test's own), and what `queue workers` prints."""
        cfg = self.load(machine)
        ws = _repo(self.root / "ws", {"a.txt": "a"})
        dump = self.root / "env.json"
        manifest = {"version": 2, "workspace": str(ws), "shards": [
            {"id": "s", "kind": "task", "after": [], "cores": 1, "expected_s": 5, "mem_gib": 0.5,
             "cmd": [sys.executable, "-c", DUMP, str(dump)], "env": {"JOB_TOKEN": "the job's"}}]}
        (self.root / "m.json").write_text(json.dumps(manifest))
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        out = io.StringIO()
        home = ["--home", str(self.root / "home")]
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = queue_cli.run_cli([*home, "submit", "--who", "Alice", "--no-notify", "--manifest", str(self.root / "m.json")])
        self.assertEqual(rc, 0, out.getvalue())
        shown = io.StringIO()
        with mock.patch.dict(os.environ, self.HOST), Cluster(store, cfg, self.root) as c:
            [job] = c.run([j["id"] for j in store.list_jobs(queue_name="default", active_only=False)])
            with contextlib.redirect_stdout(shown):
                self.assertEqual(queue_cli.run_cli([*home, "workers"]), 0)
        self.assertEqual(job["state"], "done")
        return {k: v for k, v in json.loads(dump.read_text()).items() if k in self.HOST}, shown.getvalue()

    def test_a_shard_gets_no_secret_of_its_worker_but_what_its_manifest_sets(self) -> None:
        env, workers = self.run_shard('pass_env = ["KEPT_TOKEN"]')
        self.assertEqual(env, {"JOB_TOKEN": "the job's", "KEPT_TOKEN": "kept", "TOKENIZERS_DIR": "/t",
                               "MONKEY": "m", "PATHS": "p"})
        # DASTEAM_TOKEN, GH_TOKEN, SOME_API_KEY, db_password and the worker's own JOB_TOKEN, by number only.
        self.assertRegex(workers, r"secret-env=\d+")
        self.assertFalse([k for k in self.HOST if k in workers], workers)

    def test_drop_env_replaces_the_default_words_and_never_frees_dasteams_token(self) -> None:
        env, _ = self.run_shard('drop_env = ["MONKEY"]\npass_env = ["DASTEAM_TOKEN"]')
        self.assertNotIn("DASTEAM_TOKEN", env)
        self.assertNotIn("MONKEY", env)
        self.assertEqual(env["GH_TOKEN"], "s2")

    def test_the_rule_by_name(self) -> None:
        names = {*self.HOST, "GITHUB_PAT", "PATH", "KEY", "DASTEAM_GIT_TOKEN", "AWS_SECRET_ACCESS_KEY", "SSH_AUTH_SOCK",
                 "API_TOKENS", "SIGNING_KEYS", "APP_SECRETS", "DB_PASSWD", "GOOGLE_APPLICATION_CREDENTIALS",
                 "AWS_CREDENTIAL_FILE", "OPENAI_APIKEY"}
        secret = {"DASTEAM_TOKEN", "GH_TOKEN", "SOME_API_KEY", "db_password", "JOB_TOKEN", "KEPT_TOKEN", "GITHUB_PAT",
                  "KEY", "DASTEAM_GIT_TOKEN", "AWS_SECRET_ACCESS_KEY", "API_TOKENS", "SIGNING_KEYS", "APP_SECRETS",
                  "DB_PASSWD", "GOOGLE_APPLICATION_CREDENTIALS", "AWS_CREDENTIAL_FILE", "OPENAI_APIKEY"}
        self.assertFalse(secret & {"PATH", "TOKENIZERS_DIR", "SSH_AUTH_SOCK"})  # these stay
        self.assertEqual(runner.secret_env(names, self.load("").machine.drop_env, []), secret)
        self.assertEqual(runner.secret_env(names, [], []), {"DASTEAM_TOKEN", "DASTEAM_GIT_TOKEN"})

    def test_the_settings_are_lists_of_names(self) -> None:
        for bad in ('drop_env = "TOKEN"', 'pass_env = ["A B"]', "drop_env = [1]", 'pass_env = [""]'):
            with self.assertRaisesRegex(ValueError, "must be a list of variable names"):
                self.load(bad)


class TestDaemonLaunchEnv(unittest.TestCase):
    def test_services_are_launched_without_the_agent_session(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            home.mkdir()
            c = roles.Control(load_config(home=home, allow_unsafe_fs=True), "q")
            with mock.patch.dict(os.environ, {**AGENT_ENV, "KEEP_ME": "1"}), \
                    mock.patch("dasteam.daemon.roles.subprocess.Popen") as popen, \
                    contextlib.redirect_stderr(io.StringIO()):
                popen.return_value.poll.return_value = 3  # exited at start: only the launch matters
                for daemon in ("serve", "dispatcher"):
                    c.up(daemon)
        self.assertEqual(popen.call_count, 2)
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
