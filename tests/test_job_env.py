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
from dasteam.queue import cli as queue_cli
from dasteam.queue import runner
from dasteam.queue.environment_identity import queue_build_environment_identity
from dasteam.queue.mirror import SOURCE_TREE_ENV
from dasteam.queue.shard_environment import effective_shard_environment, runner_process_environment
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.worker import QueueWorker
from dasteam.queue.manifest import validate_manifest
from dasteam.store.db import LocalStore
from dasteam.util import UsageError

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
    def test_runner_environment_preserves_unset_and_pythonpath_rules(self) -> None:
        inherited = {'PATH': '/bin', 'REMOVE': 'old', 'PYTHONPATH': '/a::/b'}
        result = runner_process_environment(inherited, unset=['REMOVE'], package_source='/pkg')
        self.assertEqual(result, {'PATH': '/bin', 'PYTHONPATH': '/pkg:/a:/b'})
        self.assertEqual(inherited['REMOVE'], 'old')
        existing = runner_process_environment(inherited, unset=[], package_source='/a')
        self.assertEqual(existing['PYTHONPATH'], '/a::/b')
        reset = runner_process_environment(inherited, unset=['PYTHONPATH'], package_source='/pkg')
        self.assertEqual(reset['PYTHONPATH'], '/pkg')

    def test_shared_environment_builder_preserves_provenance_and_override_order(self) -> None:
        inherited = {**AGENT_ENV, 'PATH': '/bin', 'QUEUE_ID': 'stale', SOURCE_TREE_ENV: 'stale-source'}
        explicit = {'QUEUE_ID': 'job', 'QUEUE_WHO': 'override', SOURCE_TREE_ENV: 'spoofed'}
        env = effective_shard_environment(inherited, who='Alice', explicit=explicit, source_tree='verified')
        self.assertEqual(env, {'PATH': '/bin', 'QUEUE_ID': 'job', 'QUEUE_WHO': 'override',
                               SOURCE_TREE_ENV: 'verified'})
        without_source = effective_shard_environment(inherited, who=None, explicit=explicit, source_tree=None)
        self.assertNotIn(SOURCE_TREE_ENV, without_source)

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

    def test_shared_builder_matches_the_actual_shard_environment(self) -> None:
        inherited = {'PATH': '/usr/bin:/bin', 'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src'),
                     'LANG': 'C.UTF-8', 'LC_ALL': 'C.UTF-8', 'QUEUE_ID': 'outer',
                     'CODEX_THREAD_ID': 'outer-agent', SOURCE_TREE_ENV: 'outer-source'}
        explicit = {'QUEUE_ID': 'inner', 'QUEUE_OUT': '/tmp/out', SOURCE_TREE_ENV: 'spoofed'}
        expected = effective_shard_environment(inherited, who='Alice', explicit=explicit, source_tree=None)
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(os.environ, inherited, clear=True):
            actual = self.run_job(Path(td), who='Alice', env=explicit)
        self.assertEqual(actual, expected)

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
    def test_queue_environment_origin_respects_worker_overrides(self) -> None:
        from dasteam.queue.shard_environment import dispatcher_queue_environment
        from dasteam.queue.environment_identity import queue_origin_environment_identity
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'w',
                                 host_trees=root / 'trees', mirror_root=str(root / 'mirror'),
                                 tree_env={'VQ_ID': 'host-override', 'QUEUE_CUSTOM': 'custom'})
            def build(job, out):
                env = dispatcher_queue_environment(job=job, shard='s', attempt=1, token=job + '-token', jobs='1', out=None)
                spec = {'job_id': job, 'shard_id': 's', 'attempt': 1, 'token': job + '-token',
                        'cores': 1, 'who': 'Alice', 'env': env}
                explicit = worker.shard_env(spec, out, in_tree=True)
                actual = effective_shard_environment({'PATH': '/bin'}, who=spec['who'], explicit=explicit,
                                                     source_tree='a' * 40)
                origin = worker.queue_environment_origin(spec, out, in_tree=True, source_tree='a' * 40)
                return spec, actual, origin
            try:
                spec1, actual1, origin1 = build('one', root / 'one')
                _, actual2, origin2 = build('two', root / 'two')
                self.assertNotIn('VQ_ID', origin1)
                self.assertNotIn('QUEUE_CUSTOM', origin1)
                self.assertNotIn('QUEUE_WHO', origin1)
                key = b'k' * 32
                self.assertEqual(queue_origin_environment_identity(actual1, key=key, injected=origin1),
                                 queue_origin_environment_identity(actual2, key=key, injected=origin2))
                worker.tree_env['VQ_ID'] = 'another-host-override'
                _, actual3, origin3 = build('two', root / 'two')
                self.assertNotEqual(queue_origin_environment_identity(actual1, key=key, injected=origin1),
                                    queue_origin_environment_identity(actual3, key=key, injected=origin3))
                self.assertNotEqual(queue_origin_environment_identity(actual1, key=key, injected=origin1),
                                    queue_origin_environment_identity({**actual1, 'QUEUE_WHO': 'Bob'}, key=key,
                                                                      injected=origin1))
                spec1['env']['QUEUE_ID'] = 'not-dispatcher-value'
                self.assertIsNone(worker.queue_environment_origin(spec1, root / 'one', in_tree=True, source_tree='a' * 40))
            finally:
                worker._release_lock()
                store.close()

    def test_worker_preview_matches_a_real_shard_process(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'w')
            captured = root / 'captured.json'
            spec = {'token': 'tok-real', 'job_id': 'j1', 'shard_id': 's',
                    'cmd': [sys.executable, '-c', DUMP, str(captured)], 'cwd': str(root),
                    'who': 'Alice', 'env': {'QUEUE_ID': 'j1', 'X': 'explicit'}, 'unset_env': ['REMOVE']}
            out_dir = worker._local_attempt_paths('j1', 's', 1, 'tok-real')[-1]
            inherited = {'PATH': '/usr/bin:/bin', 'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src'),
                         'LANG': 'C.UTF-8', 'LC_ALL': 'C.UTF-8', 'REMOVE': 'old',
                         'QUEUE_ID': 'outer', 'CODEX_THREAD_ID': 'outer-agent'}
            key = b'k' * 32
            try:
                with mock.patch.dict(os.environ, inherited, clear=True):
                    preview = worker.preview_environment_identity(spec, out_dir, in_tree=False,
                                                                  source_tree=None, key=key, ignored=frozenset())
                    worker._spawn_attempt(spec, time.time())
                    self.assertEqual(worker._runner_procs[-1].wait(timeout=30), 0)
                actual = json.loads(captured.read_text())
                self.assertEqual(preview, queue_build_environment_identity(actual, key=key))
            finally:
                worker._release_lock()
                store.close()

    def test_worker_tree_preview_binds_tree_environment_path_and_provenance(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'w',
                                 host_trees=root / 'trees', mirror_root=str(root / 'mirror'),
                                 tree_env={'TREE_SETTING': 'one'})
            spec = {'who': 'Alice', 'env': {'VEREX_ROOT': '/generation/one'}}
            key = b'k' * 32
            def preview(specification, source, ignored=frozenset()):
                return worker.preview_environment_identity(specification, root / 'out', in_tree=True,
                                                           source_tree=source, key=key, ignored=ignored)
            try:
                baseline = preview(spec, 'a' * 40)
                self.assertNotEqual(baseline, preview(spec, 'b' * 40))
                changed = {**spec, 'env': {'VEREX_ROOT': '/generation/two'}}
                self.assertNotEqual(baseline, preview(changed, 'a' * 40))
                worker.tree_env['TREE_SETTING'] = 'two'
                self.assertNotEqual(baseline, preview(spec, 'a' * 40))
                ignored = frozenset({SOURCE_TREE_ENV})
                with self.assertRaises(UsageError):
                    preview(spec, 'a' * 40, ignored)
            finally:
                worker._release_lock()
                store.close()

    def test_worker_environment_preview_matches_its_runner_payload(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / 'home', allow_unsafe_fs=True)
            store = LocalStore(cfg)
            worker = QueueWorker(store, cfg, name='w', containment=PosixPgidBackend(), work_home=root / 'w')
            spec = {'token': 'tok-preview', 'job_id': 'j1', 'shard_id': 's', 'cmd': ['true'],
                    'cwd': str(root), 'who': 'Alice', 'env': {'QUEUE_ID': 'j1', 'X': 'explicit'},
                    'unset_env': ['REMOVE']}
            out_dir = worker._local_attempt_paths('j1', 's', 1, 'tok-preview')[-1]
            inherited = {'PATH': '/bin', 'PYTHONPATH': '/custom', 'REMOVE': 'old',
                         'QUEUE_ID': 'outer', 'CODEX_THREAD_ID': 'outer-agent'}
            key = b'k' * 32
            try:
                with mock.patch.dict(os.environ, inherited, clear=True):
                    preview = worker.preview_environment_identity(spec, out_dir, in_tree=False,
                                                                  source_tree=None, key=key, ignored=frozenset())
                    self.assertEqual(preview, worker.preview_environment_identity(
                        spec, out_dir, in_tree=False, source_tree='a' * 40, key=key, ignored=frozenset()))
                    with mock.patch('dasteam.queue.worker.subprocess.Popen') as spawn:
                        worker._spawn_attempt(spec, time.time())
                token = json.loads(Path(worker._units['tok-preview']['token_path']).read_text())
                actual = effective_shard_environment(spawn.call_args.kwargs['env'], who=token.get('who'),
                                                      explicit=token['env'], source_tree=None)
                self.assertEqual(preview, queue_build_environment_identity(actual, key=key))
            finally:
                worker._release_lock()
                store.close()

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
            worker = QueueWorker(store, cfg, name="w", containment=PosixPgidBackend(), work_home=root / "w")
            for who in ("Alice", None):  # None: a spec from a dispatcher before it carried the submitter
                spec = {"token": f"tok-{who}", "job_id": "j1", "shard_id": "s", "cmd": ["true"], "cwd": str(root), "env": {}}
                if who:
                    spec["who"] = who
                with mock.patch("dasteam.queue.worker.subprocess.Popen"):
                    worker._spawn_attempt(spec, time.time())
                [tok] = [json.loads(p.read_text()) for p in (root / "w").rglob("*.token.json") if f"tok-{who}"[-12:] in p.name]
                self.assertEqual(tok.get("who"), who)
            store.close()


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
