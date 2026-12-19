"""Tests for queue: Job Manifest, queue.toml, 4-stage scheduler core, and live Dispatcher+Runner."""

from __future__ import annotations

import io
import json
import math
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import dispatcher as dispatcher_mod
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.graph import QueueGraph
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import cli as queue_cli
from dasteam.queue.manifest import normalize_cmd_keys, normalize_cmd_tokens, single_shard_manifest, validate_manifest
from dasteam.queue.rundata import records_from_logs
from dasteam.queue.runstore import RunStoreReader, runs_path
from dasteam.queue.runner import RunSeries
from dasteam.queue.scheduler import (
    MEMORY_KILL_EXIT,
    TIMEOUT_EXIT,
    Accounts,
    History,
    RunningShardView,
    committed_mem_gib,
    extract_error_lines,
    pick_memory_victim,
    plan,
    shard_mem_cap_gib,
)
from dasteam.store.db import LocalStore
from dasteam.util import StoreBusy, UsageError, now_ts
os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class TestQueueManifestAndGraph(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ws = Path(self.tmp.name) / "repo"
        self.ws.mkdir()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_build_workspace_does_not_require_a_checkout_or_declarations(self) -> None:
        (self.ws / "first" / ".git").mkdir(parents=True)
        (self.ws / "second" / ".git").mkdir(parents=True)
        raw = {"workspace": str(self.ws), "shards": [
            {"id": "build", "kind": "build", "cwd": "first", "cmd": ["true"], "after": []}
        ]}
        manifest, _ = validate_manifest(raw, base_dir=self.ws, check_paths=True)
        self.assertEqual(manifest["workspace"], str(self.ws))
        self.assertNotIn("checkouts", manifest)

    def test_manifest_inheritance_dag_and_overlap_checks(self) -> None:
        raw = {
            "version": 2,
            "workspace": str(self.ws),
            "env": {"SHARED": "1"},
            "defaults": {"cores": 2, "idempotent": True, "timeout_s": 120},
            "shards": [
                {"id": "b", "kind": "build", "cmd": ["echo", "b"], "after": ["a"], "outputs": ["out"]},
                {"id": "a", "kind": "build", "cmd": ["echo", "a"], "outputs": ["out"]},
            ],
        }
        norm, _ = validate_manifest(raw, check_paths=True)
        # Topologically sorted: a before b; inherited env & defaults
        self.assertEqual([s["id"] for s in norm["shards"]], ["a", "b"])
        self.assertEqual(norm["shards"][0]["env"]["SHARED"], "1")
        self.assertTrue(norm["shards"][0]["idempotent"])

        # Concurrent overlapping writes rejected
        bad = {
            "version": 2,
            "workspace": str(self.ws),
            "shards": [
                {"id": "a", "kind": "build", "cmd": ["echo", "a"], "outputs": ["out"]},
                {"id": "b", "kind": "build", "cmd": ["echo", "b"], "outputs": ["out/sub"]},
            ],
        }
        with self.assertRaises(UsageError):
            validate_manifest(bad, check_paths=True)

        # Cycle rejected
        cyc = {
            "version": 2,
            "workspace": str(self.ws),
            "shards": [
                {"id": "a", "cmd": ["true"], "after": ["b"]},
                {"id": "b", "cmd": ["true"], "after": ["a"]},
            ],
        }
        with self.assertRaises(UsageError):
            validate_manifest(cyc, check_paths=True)

        # Long step without `long` rejected
        long_m = {
            "version": 2,
            "workspace": str(self.ws),
            "shards": [{"after": [], "id": "slow", "cmd": ["true"], "expected_s": 400}],
        }
        with self.assertRaises(UsageError):
            validate_manifest(long_m, check_paths=True)

        # mem_cap_gib above queue ceiling rejected
        big_cap = {
            "version": 2,
            "workspace": str(self.ws),
            "shards": [{"after": [], "id": "hog", "cmd": ["true"], "mem_cap_gib": 52.0}],
        }
        with self.assertRaises(UsageError):
            validate_manifest(big_cap, queue_cfg=QueueConfig(max_shard_mem_cap_gib=24.0), check_paths=True)

    def test_queue_toml_recipes_transitive_deps_and_dynamic_generator(self) -> None:
        (self.ws / "pkg-a").mkdir()
        (self.ws / "pkg-b").mkdir()
        gen_script = self.ws / "gen.py"
        gen_script.write_text(
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            "suite = args[args.index('--suite')+1] if '--suite' in args else 'all'\n"
            "print(json.dumps({'shards': [{'id': f'run-{suite}-1', 'kind': 'task', 'cmd': ['echo', suite], 'cores': 1}]}))\n",
            encoding="utf-8",
        )
        bg_path = self.ws / "queue.toml"
        bg_path.write_text(
            f"""
version = 1
project = "sample"
queue = "sample"

[env]
required = ["SAMPLE_ROOT"]

[defaults]
cwd_base = "${{SAMPLE_ROOT}}"
idempotent = true

[nodes.a]
cmd = ["echo", "build-a"]
cwd = "pkg-a"
outputs = ["pkg-a/out"]
cores = 2

[nodes.b]
after = ["a"]
cmd = ["echo", "build-b"]
cwd = "pkg-b"
outputs = ["pkg-b/out"]
cores = 2

[generators.tests]
after = ["b"]
cmd = ["{sys.executable}", "${{QUEUE_TOML_DIR}}/gen.py"]  # the script beside this file
params = ["suite"]

[recipes.all]
nodes = ["b"]

[recipes.e2e]
generator = "tests"
""",
            encoding="utf-8",
        )
        bg = QueueGraph.load(bg_path)
        # Missing required env fails
        old = os.environ.pop("SAMPLE_ROOT", None)
        try:
            with self.assertRaises(UsageError):
                bg.compile_target("all")
        finally:
            if old is not None:
                os.environ["SAMPLE_ROOT"] = old

        # Compiling recipe 'all' pulls transitive dep 'a' automatically
        m_all, _ = bg.compile_target("all", env_overrides={"SAMPLE_ROOT": str(self.ws)})
        self.assertEqual([s["id"] for s in m_all["shards"]], ["a", "b"])

        # Compiling dynamic generator recipe splices shards after 'b'
        m_e2e, _ = bg.compile_target(
            "e2e", params={"suite": "smoke"}, env_overrides={"SAMPLE_ROOT": str(self.ws)}
        )
        self.assertEqual([s["id"] for s in m_e2e["shards"]], ["a", "b", "run-smoke-1"])
        self.assertEqual(m_e2e["shards"][2]["after"], ["b"])

    def test_normalize_cmd_keys_unwraps_shells_and_profile(self) -> None:
        script_a = (
            "set -e\n"
            "export REPO_ROOT=/tmp/scratch/AgentA/repo\n"
            "cd \"$REPO_ROOT\"\n"
            "mkdir -p /tmp/scratch/AgentA/out\n"
            "python3 /tmp/scratch/AgentA/_meta/runner.py suite-a mod_foo /tmp/scratch/AgentA/out/mod_foo"
        )
        script_b = (
            "set -euo pipefail\n"
            "export REPO_ROOT=/var/work/AgentB/repo\n"
            "cd /var/work/AgentB/repo\n"
            "python3 /var/work/AgentB/_meta/runner.py suite-a mod_foo /var/work/AgentB/out/mod_foo"
        )
        ex_a, fam_a = normalize_cmd_keys(["bash", "--norc", "--noprofile", "-c", script_a], "/a/myrepo")
        ex_b, fam_b = normalize_cmd_keys(["bash", "-ec", script_b], "/b/myrepo")
        self.assertEqual(ex_a, ex_b)
        self.assertEqual(fam_a, "myrepo|python3:runner.py")
        self.assertEqual(fam_a, fam_b)

        # Shell-wrapped build gets its own family distinct from scripts
        _, fam_build = normalize_cmd_keys(["bash", "-lc", "cd sub && cargo build --release"], "/a/myrepo")
        _, fam_test = normalize_cmd_keys("cd sub && cargo test --workspace", "/a/myrepo")
        self.assertEqual(fam_build, "myrepo|cargo:build")
        self.assertEqual(fam_test, "myrepo|cargo:test")

        # Explicit profile overrides heuristic family, scopes key_exact, and inherits from defaults
        ex_p1, fam_p1 = normalize_cmd_keys(["bash", "-c", script_a], "/a/myrepo", profile="heavy-verify")
        ex_p2, fam_p2 = normalize_cmd_keys(["bash", "-c", script_a], "/a/myrepo", profile="light-smoke")
        self.assertEqual((fam_p1, fam_p2), ("profile:heavy-verify", "profile:light-smoke"))
        self.assertNotEqual(ex_p1, ex_p2)  # distinct profiles never collide on key_exact

        # Edge cases: script flags not mistaken for `bash -c`, quoted pipes, apostrophes in comments,
        # wrapper flags (`timeout -s KILL 30`, `nice -n 10`, `exec`), attached `--flag=/abs/path`, python-only `-m`
        ex_sh, fam_sh = normalize_cmd_keys(["bash", "scripts/run.sh", "-c", "release"], "/a/myrepo")
        self.assertEqual(fam_sh, "myrepo|bash:run.sh")  # a shell's family names the script it runs
        self.assertIn("run.sh", ex_sh)

        ex_pipe, fam_pipe = normalize_cmd_keys(["bash", "-c", "# don't fail\npytest -m slow -k \"foo|bar\" --out=/tmp/a/x.json"], "/a/myrepo")
        self.assertEqual(fam_pipe, "myrepo|pytest")  # `-m slow` not treated as python module
        self.assertIn("foo|bar", ex_pipe)
        self.assertIn("--out=x.json", ex_pipe)

        ex_wrap, fam_wrap = normalize_cmd_keys(["timeout", "-s", "KILL", "30", "nice", "-n", "10", "exec", "python3", "-m", "my.mod"], "/a/myrepo")
        self.assertEqual(fam_wrap, "myrepo|python3:my.mod")
        self.assertTrue(ex_wrap.startswith("myrepo|python3 -m my.mod"))
        norm, _ = validate_manifest(
            {
                "version": 2,
                "workspace": str(self.ws),
                "defaults": {"profile": "suite-a"},
                "shards": [{"after": [], "id": "s1", "cmd": ["true"]}],
            },
            check_paths=True,
        )
        self.assertEqual(norm["shards"][0]["profile"], "suite-a")
        self.assertEqual(norm["shards"][0]["key_family"], "profile:suite-a")
        with self.assertRaises(UsageError):
            validate_manifest(
                {"version": 2, "workspace": str(self.ws), "shards": [{"after": [], "id": "s1", "cmd": ["true"], "profile": "   "}]},
                check_paths=True,
            )

    def test_normalize_cmd_keys_wrapper_args_lists_and_cwd(self) -> None:
        direct = normalize_cmd_keys(["python3", "-B", "/x/ev/devrun.py", "--fixtures", "7"], "/a/myrepo")
        self.assertEqual(direct[1], "myrepo|python3:devrun.py")

        # A wrapper script that runs the command it was given (`exec "$@"`, after its `$0`) is keyed on
        # that command, not on `$@`
        wrapped = ["bash", "--norc", "--noprofile", "-c", 'pwd; printenv ROOT; exec "$@"',
                   "job", "python3", "-B", "/y/ev/devrun.py", "--fixtures", "3"]
        self.assertEqual(normalize_cmd_keys(wrapped, "/a/myrepo"), direct)
        # ... also with wrappers inside the spliced command, after `shift`, and through `sh -c` under `env`
        pinned = ["bash", "-c", 'set -e\ntest "$(git rev-parse HEAD)" = "$1"\nshift\nexec "$@"',
                  "pin", "9a4e536e088bb9df00a5642d9dde3fd80d73f5f4", "env", "OPT=1", "lake", "build", "Lib"]
        ex_pin, fam_pin = normalize_cmd_keys(pinned, "/a/myrepo")
        self.assertEqual((ex_pin, fam_pin), ("myrepo|lake build Lib", "myrepo|lake:build"))
        via_env = ["env", "-u", "X", "V=1", "sh", "-c", 'pwd; exec "$@"', "sh", "lake", "build", "Lib"]
        self.assertEqual(normalize_cmd_keys(via_env, "/a/myrepo"), (ex_pin, fam_pin))
        # ... and a script that runs a fixed program on its arguments
        ex_py, fam_py = normalize_cmd_keys(["bash", "-c", 'exec python3 "$@"', "run", "/z/probe.py", "a"], "/a/myrepo")
        self.assertEqual((ex_py, fam_py), ("myrepo|python3 probe.py a", "myrepo|python3:probe.py"))
        # Nothing to splice: the shell itself stays the command
        self.assertEqual(normalize_cmd_keys(["bash", "-c", 'exec "$@"'], "/a/myrepo")[1], "myrepo|bash")

        # A list of numbers or hashes is one token whatever its length; a single number stays `<N>`
        keys = {
            normalize_cmd_keys(["run.sh", "--fixtures", f], "/a/myrepo")[0]
            for f in ("4,180,265", "17,262", "1,2,3,4,5,6,7")
        }
        self.assertEqual(keys, {"myrepo|run.sh --fixtures <list>"})
        self.assertEqual(normalize_cmd_keys(["run.sh", "--fixtures", "4"], "/a/myrepo")[0], "myrepo|run.sh --fixtures <N>")
        self.assertEqual(
            normalize_cmd_keys(["run.sh", "--pins=4ae39d18bedf,5d1d9fa1ecc8", "--v", "1.2.3"], "/a/myrepo")[0],
            "myrepo|run.sh --pins=<list> --v <N>.<N>.<N>",
        )

        # The cwd's basename is normalized like a token, so numbered task directories share keys
        self.assertEqual(
            normalize_cmd_keys(["lake", "build"], "/s/Agent.task-123-repo"),
            normalize_cmd_keys(["lake", "build"], "/t/Agent.task-4567-repo"),
        )
        self.assertEqual(normalize_cmd_keys(["lake", "build"], "/s/Agent.task-123-repo")[1], "Agent.task-<N>-repo|lake:build")

        # Python options without an argument (`-I`) do not hide the script; `-X`/`-W` take one
        for argv in (["python3", "-I", "/p/compare_one.py", "--x", "1"], ["python3", "-X", "dev", "-W", "ignore", "compare_one.py"]):
            self.assertEqual(normalize_cmd_keys(argv, "/a/myrepo")[1], "myrepo|python3:compare_one.py")
        # A shell running a script file is keyed on the script, past its options
        self.assertEqual(
            normalize_cmd_keys(["bash", "--norc", "-e", "-o", "pipefail", "/w/smoke-wrap.sh", "/w/real.sh"], "/a/myrepo")[1],
            "myrepo|bash:smoke-wrap.sh",
        )

    def test_verex_example_queue_toml_validates(self) -> None:
        example = Path(__file__).resolve().parents[1] / "examples" / "verex-queue.toml"
        bg = QueueGraph.load(example)
        m, _ = bg.compile_target(
            "build-all",
            env_overrides={"VEREX_ROOT": str(self.ws)},
            check_paths=False,
        )
        ids = [s["id"] for s in m["shards"]]
        self.assertEqual(ids[0], "ir-lib")
        self.assertIn("e2e-lib", ids)
        self.assertEqual(len(ids), 7)


class TestDeclaredMemoryAndSubmitter(unittest.TestCase):
    def _history(self, anon_gib: float) -> History:
        return History([
            {"key_exact": "k", "key_family": "f", "anon_gib": anon_gib, "mean_cores": 1.0, "wall_s": 10.0, "exit_code": 0}
        ])

    def test_bound_is_the_lower_of_declared_and_measured(self) -> None:
        spec = {"key_exact": "k", "key_family": "f", "mem_gib": 4.0}
        self.assertEqual(self._history(20.0).shard_bound_gib(spec), (4.0, "declared"))
        self.assertLess(self._history(1.0).shard_bound_gib(spec)[0], 4.0)  # measurement is lower
        self.assertEqual(History([]).shard_bound_gib(spec), (4.0, "declared"))  # nothing measured
        self.assertEqual(History([]).shard_bound_gib({"key_exact": "k", "key_family": "f"})[1], "cold-default")

    def test_reservation_is_p75_and_peak_is_kept(self) -> None:
        rows = [
            {"key_exact": "k", "key_family": "f", "anon_gib": a, "mean_cores": 1.0, "wall_s": 10.0, "exit_code": 0}
            for a in [1.0] * 15 + [10.0] * 5
        ]
        h = History(rows)
        spec = {"key_exact": "k", "key_family": "f"}
        self.assertEqual(h.shard_bound_gib(spec)[0], 1.25)  # 75th percentile 1.0, plus 25%
        self.assertEqual(h.mem_peak_gib("k", "f")[0], 10.0)

    def test_shard_is_killed_for_size_only_at_the_ceiling(self) -> None:
        cfg = QueueConfig()
        self.assertEqual(shard_mem_cap_gib(0.5, None, cfg), 24.0)  # small bound, plenty of room to grow
        self.assertEqual(shard_mem_cap_gib(28.0, None, cfg), 35.0)  # measured above the ceiling
        self.assertEqual(shard_mem_cap_gib(4.0, 12.0, cfg), 12.0)  # explicit cap wins

    def test_job_without_submitter_is_rejected(self) -> None:
        names = ("QUEUE_WHO", "DASTEAM_AS")
        saved = {k: os.environ.pop(k) for k in names if k in os.environ}
        detect = queue_cli.detect_cli_session
        queue_cli.detect_cli_session = lambda: SimpleNamespace(session_id=None)
        try:
            with self.assertRaises(UsageError):
                queue_cli._resolve_who(None, None)
            self.assertEqual(queue_cli._resolve_who(None, "Paris"), "Paris")
        finally:
            queue_cli.detect_cli_session = detect
            os.environ.update(saved)


class TestSchedulerPolicies(unittest.TestCase):
    def test_history_learning_and_victim_and_error_extractor(self) -> None:
        now = now_ts()
        # 5 runs of exact key: reserve p75 (3.5) +25%; the kill basis is the max (4.0) +25%
        rows = [
            {
                "key_exact": "pkg|lake build",
                "key_family": "pkg|lake",
                "anon_gib": 2.0 + i * 0.5,
                "mean_cores": 3.0,
                "wall_s": 50.0,
                "exit_code": 0,
                "recorded_at": now - i,
            }
            for i in range(5)
        ]
        h = History(rows)
        bound, src = h.mem_bound_gib("pkg|lake build", "pkg|lake")
        self.assertEqual(bound, 4.375)
        self.assertEqual(h.mem_peak_gib("pkg|lake build", "pkg|lake")[0], 5.0)
        self.assertTrue(src.startswith("exact"))

        # Unseen exact key falls back to family (>=3 runs)
        bound_f, src_f = h.mem_bound_gib("pkg|lake test", "pkg|lake")
        self.assertEqual(bound_f, 4.375)
        self.assertTrue(src_f.startswith("family"))

        # Victim selection picks overshoot over bound first, else lowest prio + newest
        v = pick_memory_victim([
            {"job_id": "j1", "shard_id": "s1", "prio": "low", "mem_gib": 3.0, "bound_gib": 4.0, "started_at": 100},
            {"job_id": "j2", "shard_id": "s2", "prio": "high", "mem_gib": 9.0, "bound_gib": 4.0, "started_at": 50},
        ])
        self.assertEqual(v["job_id"], "j2")

        cfg = QueueConfig()
        self.assertGreaterEqual(shard_mem_cap_gib(4.0, None, cfg), 24.0)

        # Error extractor ignores benign '0 failed' / '0 errors' / 'ok'
        with tempfile.TemporaryDirectory() as td:
            lp = Path(td) / "s.log"
            lp.write_text(
                "test error_handling ... ok\n0 errors, 0 failed\nFATAL: assertion failed at line 42\n",
                encoding="utf-8",
            )
            errs = extract_error_lines(lp)
            self.assertEqual(errs, ["FATAL: assertion failed at line 42"])

    def test_no_job_cap_unless_configured(self) -> None:
        now = now_ts()
        running = [
            RunningShardView(
                job_id=f"r{i}", shard_id="s1", who="bob", team="default", prio="medium",
                writes=[], pools={}, bound_gib=1.0, mem_gib=1.0, counted_cores=1.0,
                started_at=now - 10, expected_s=30.0,
            )
            for i in range(8)
        ]
        job = {
            "id": "next", "who": "alice", "team": "default", "prio": "medium", "state": "queued",
            "created_at": now, "cancel_requested": False, "cancel_shards": [],
            "manifest": {"shards": [{
                "id": "s1", "cores": 1, "expected_s": 30.0, "writes": [], "pools": {},
                "key_exact": "k|next", "key_family": "k|cmd",
            }]},
            "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now}],
        }
        starts = {}
        for name, cfg in (("default", QueueConfig()), ("capped", QueueConfig(job_cap=8))):
            pr = plan(
                jobs=[job], running=running, cores_effective=32.0, outside_busy_cores=0.0,
                mem_headroom_gib=64.0, accounts=Accounts(), history=History([]), cfg=cfg, now=now,
            )
            starts[name] = [s.job_id for s in pr.starts]
        self.assertEqual(starts, {"default": ["next"], "capped": []})

    def test_low_priority_shard_never_holds_others(self) -> None:
        now = now_ts()

        def _mk_job(jid: str, prio: str, cores: int, age: float) -> dict:
            return {
                "id": jid, "who": jid, "team": "default", "prio": prio, "state": "queued",
                "created_at": now - age, "cancel_requested": False, "cancel_shards": [],
                "manifest": {"shards": [{
                    "id": "s1", "cores": cores, "expected_s": 600.0, "writes": [],
                    "pools": {}, "key_exact": f"k|{jid}", "key_family": "k|cmd",
                }]},
                "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - age}],
            }

        running = [
            RunningShardView(
                job_id="r1", shard_id="s1", who="bob", team="default", prio="medium",
                writes=[], pools={}, bound_gib=2.0, mem_gib=2.0, counted_cores=8.0,
                started_at=now - 1800, expected_s=60.0,
            )
        ]

        def _plan(jobs: list) -> tuple:
            pr = plan(
                jobs=jobs, running=running, cores_effective=16.0, outside_busy_cores=0.0,
                mem_headroom_gib=64.0, accounts=Accounts(), history=History([]), cfg=QueueConfig(), now=now,
            )
            return sorted(s.job_id for s in pr.starts), pr.aged_hold_for

        small = _mk_job("small", "medium", 2, age=20)
        # A long-waiting low shard too big to fit holds nothing back.
        starts, held = _plan([_mk_job("low", "low", 15, age=1000), small])
        self.assertEqual((starts, held), (["small"], None))
        # The same shard at medium priority does hold.
        starts, held = _plan([_mk_job("med", "medium", 15, age=1000), small])
        self.assertEqual(held, ("med", "s1"))
        # An older low shard does not hide a medium one that has aged.
        starts, held = _plan([_mk_job("low", "low", 15, age=2000), _mk_job("med", "medium", 15, age=1000), small])
        self.assertEqual(held, ("med", "s1"))

    def test_aged_hold_blocks_only_what_would_delay_the_held_shard(self) -> None:
        now = now_ts()
        # A shard far past its estimate writes /a, with its timeout 100 s away; the oldest waiting
        # shard needs /a too.
        running = [
            RunningShardView(
                job_id="r1", shard_id="s1", who="bob", team="default", prio="medium",
                writes=["/a"], pools={}, bound_gib=2.0, mem_gib=2.0, counted_cores=1.0,
                started_at=now - 1800, expected_s=60.0, timeout_s=1900.0,
            )
        ]

        def _mk_job(jid: str, writes: list, cores: int, age: float, pools: dict | None = None) -> dict:
            return {
                "id": jid, "who": jid, "team": "default", "prio": "medium", "state": "queued",
                "created_at": now - age, "cancel_requested": False, "cancel_shards": [],
                "manifest": {"shards": [{
                    "id": "s1", "cores": cores, "expected_s": 600.0, "writes": writes,
                    "pools": pools or {}, "key_exact": f"k|{jid}", "key_family": "k|cmd",
                }]},
                "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - age}],
            }

        def _plan(jobs: list, cfg: QueueConfig | None = None) -> tuple:
            pr = plan(
                jobs=jobs, running=running, cores_effective=16.0, outside_busy_cores=0.0,
                mem_headroom_gib=64.0, accounts=Accounts(), history=History([]), cfg=cfg or QueueConfig(), now=now,
            )
            return [s.job_id for s in pr.starts], {k[0]: v for k, v in pr.blocked_reasons.items()}

        held = _mk_job("held", ["/a"], 4, age=1000)
        starts, why = _plan([held, _mk_job("other", ["/b"], 2, age=20), _mk_job("same", ["/a"], 2, age=20)])
        self.assertEqual(starts, ["other"])
        self.assertEqual(why, {"held": "writes", "same": "aged-hold-writes"})

        # A long shard that would take the held shard's cores still waits.
        starts, why = _plan([held, _mk_job("big", ["/b"], 13, age=20)])
        self.assertEqual(starts, [])
        self.assertEqual(why["big"], "aged-hold")

        # So does one that would occupy a pool slot the held shard needs.
        pooled = _mk_job("held", ["/a"], 1, age=1000, pools={"bench": 1})
        starts, why = _plan(
            [pooled, _mk_job("other", ["/b"], 1, age=20, pools={"bench": 1})],
            QueueConfig(pools={"bench": 1}),
        )
        self.assertEqual(starts, [])
        self.assertEqual(why["other"], "aged-hold")

    def test_overrunning_shards_do_not_stall_the_queue_behind_an_aged_hold(self) -> None:
        now = now_ts()
        # Two shards far past their estimates hold most of the memory, with no timeout; the oldest
        # waiting shard needs more memory than is left.
        running = [
            RunningShardView(
                job_id=f"r{i}", shard_id="s1", who="bob", team="default", prio="medium",
                writes=[], pools={}, bound_gib=20.0, mem_gib=20.0, counted_cores=2.0,
                started_at=now - 900, expected_s=150.0,
            )
            for i in (1, 2)
        ]
        self.assertEqual(running[0].remaining_s(now), 900.0)  # as long again as it has run
        hist = History([
            {"key_exact": "k|big", "key_family": "k|cmd", "anon_gib": 30.0, "mean_cores": 4.0, "wall_s": 60.0, "exit_code": 0},
        ])

        def _mk_job(jid: str, expected_s: float, age: float) -> dict:
            return {
                "id": jid, "who": jid, "team": "default", "prio": "medium", "state": "queued",
                "created_at": now - age, "cancel_requested": False, "cancel_shards": [],
                "manifest": {"shards": [{
                    "id": "s1", "cores": 1, "expected_s": expected_s, "writes": [], "pools": {},
                    "key_exact": f"k|{jid}", "key_family": f"k|{jid}",
                }]},
                "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - age}],
            }

        pr = plan(
            jobs=[_mk_job("big", 60.0, 1000), _mk_job("short", 120.0, 20), _mk_job("long", 5000.0, 20)],
            running=running, cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=30.0,
            accounts=Accounts(), history=hist, cfg=QueueConfig(), now=now,
        )
        self.assertEqual(pr.aged_hold_for, ("big", "s1"))
        self.assertEqual([s.job_id for s in pr.starts], ["short"])  # it ends long before memory frees
        self.assertEqual({k[0]: v for k, v in pr.blocked_reasons.items()}, {"big": "mem", "long": "aged-hold"})

    def test_admission_keeps_within_the_queues_memory_limit(self) -> None:
        now = now_ts()
        hist = History([
            {"key_exact": "k|big", "key_family": "k|big", "anon_gib": 8.0, "mean_cores": 1.0, "wall_s": 60.0, "exit_code": 0},
        ])
        job = {
            "id": "big", "who": "a", "team": "default", "prio": "medium", "state": "queued",
            "created_at": now, "cancel_requested": False, "cancel_shards": [],
            "manifest": {"shards": [{"id": "s1", "cores": 1, "expected_s": 60.0, "writes": [], "pools": {},
                                     "key_exact": "k|big", "key_family": "k|big"}]},
            "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now}],
        }
        running = [RunningShardView(job_id="r", shard_id="s1", who="b", team="default", prio="medium", writes=[],
                                    pools={}, bound_gib=2.0, mem_gib=2.0, counted_cores=1.0, started_at=now, expected_s=60.0)]
        def starts(room: float | None) -> list[str]:
            pr = plan(jobs=[job], running=running, cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=60.0,
                      accounts=Accounts(), history=hist, cfg=QueueConfig(), now=now, queue_mem_room_gib=room)
            return [s.job_id for s in pr.starts]
        self.assertEqual(starts(None), ["big"])  # the host has room
        self.assertEqual(starts(5.0), [])  # but not under the queue's limit
        self.assertEqual(starts(30.0), ["big"])

        # cpu_limit_cores caps plan().cpu_budget below target_cpu * cores_effective
        pr_cpu = plan(
            jobs=[job], running=[], cores_effective=30.0, outside_busy_cores=0.0, mem_headroom_gib=60.0,
            accounts=Accounts(), history=hist, cfg=QueueConfig(target_cpu=0.85, cpu_limit_cores=20.0), now=now,
        )
        self.assertEqual(pr_cpu.cpu_budget, 20.0)

    def test_statistical_admission_and_instant_crash_filtering(self) -> None:
        now = now_ts()
        # Instant non-OOM crashes (<2s, rc=1) do not dilute memory profile, while rc=3 mem kills do.
        rows = [
            {"key_exact": "k|a", "key_family": "k|f", "anon_gib": g, "mean_cores": 1.0, "wall_s": 30.0, "exit_code": 0}
            for g in [4.0, 5.0, 5.0, 6.0, 6.0, 6.0, 8.0, 10.0, 10.0, 12.0]
        ] + [
            {"key_exact": "k|a", "key_family": "k|f", "anon_gib": 0.05, "mean_cores": 0.1, "wall_s": 0.2, "exit_code": 1}
            for _ in range(10)
        ]
        h = History(rows)
        typ, bound, src = h.mem_profile_gib("k|a", "k|f")
        self.assertTrue(src.startswith("exact(10)"))
        self.assertEqual(typ, 6.0)
        self.assertEqual(bound, 12.0)  # p75=10.0 * 1.25 capped by max=12.0

        # Single shard commitment never exceeds its own bound_gib
        c1, _, _ = committed_mem_gib([(0.0, 6.0, 12.0)])
        self.assertEqual(c1, 12.0)
        # Multiple shards multiplex their tail in quadrature (< deterministic linear sum 72 GiB)
        c6, typ6, tail6 = committed_mem_gib([(0.0, 6.0, 12.0)] * 6)
        self.assertEqual(typ6, 36.0)
        self.assertLess(c6, 60.0)
        self.assertGreater(c6, 48.0)

        # Peak-to-mean duty cycle (`pending_factor < 1.0`) discounts uncommitted typical growth
        c6_pf, typ6_pf, _ = committed_mem_gib([(0.0, 6.0, 12.0)] * 6, pending_factor=0.5)
        self.assertEqual(typ6_pf, 18.0)
        self.assertAlmostEqual(c6_pf, 18.0 + 6.0 * math.sqrt(6))  # the tails add with factor 1

        # Statistical admission admits a 4th shard where linear sum-of-bounds (4 * 12 = 48G) would block
        running = [
            RunningShardView(
                job_id=f"r{i}", shard_id="s1", who="bob", team="default", prio="medium",
                writes=[], pools={}, bound_gib=12.0, typical_gib=6.0, mem_gib=1.0,
                counted_cores=1.0, started_at=now - 10, expected_s=60.0,
            )
            for i in range(3)
        ]
        job = {
            "id": "j4", "who": "alice", "team": "default", "prio": "medium", "state": "queued",
            "created_at": now, "cancel_requested": False, "cancel_shards": [],
            "manifest": {"shards": [{
                "id": "s1", "cores": 1, "expected_s": 60.0, "writes": [], "pools": {},
                "key_exact": "k|a", "key_family": "k|f",
            }]},
            "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now}],
        }
        # Host headroom 44G - reserve 4G = 40G avail_room; 3 running + 1 new needs ~36G committed (< 40G)
        pr = plan(
            jobs=[job], running=running, cores_effective=16.0, outside_busy_cores=0.0,
            mem_headroom_gib=44.0, accounts=Accounts(), history=h,
            cfg=QueueConfig(mem_reserve_gib=4.0), now=now,
        )
        self.assertEqual([s.job_id for s in pr.starts], ["j4"])

    def test_aged_hold_priority_scoping_unclamped_shadow_and_pacing(self) -> None:
        now = now_ts()

        def _mk_job(jid: str, prio: str, cores: int, age: float, expected_s: float = 600.0) -> dict:
            return {
                "id": jid, "who": jid, "team": "default", "prio": prio, "state": "queued",
                "created_at": now - age, "cancel_requested": False, "cancel_shards": [],
                "manifest": {"shards": [{
                    "id": "s1", "cores": cores, "expected_s": expected_s, "writes": [], "pools": {},
                    "key_exact": f"k|{jid}", "key_family": f"k|{jid}",
                }]},
                "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - age}],
            }

        running = [
            RunningShardView(
                job_id="r1", shard_id="s1", who="bob", team="default", prio="medium",
                writes=[], pools={}, bound_gib=2.0, mem_gib=2.0, counted_cores=8.0,
                started_at=now - 10, expected_s=60.0,
            )
        ]
        # A medium shard aged 200s (< 2 * aging_s=360s) does NOT hold; aged 400s DOES hold medium/low,
        # but NEVER blocks a high-priority shard.
        med_200 = _mk_job("med", "medium", 15, age=200)
        med_400 = _mk_job("med", "medium", 15, age=400)
        high_new = _mk_job("hi", "high", 2, age=5)
        med_new = _mk_job("m2", "medium", 2, age=5)

        pr1 = plan(
            jobs=[med_200, med_new], running=running, cores_effective=16.0, outside_busy_cores=0.0,
            mem_headroom_gib=64.0, accounts=Accounts(), history=History([]), cfg=QueueConfig(), now=now,
        )
        self.assertIsNone(pr1.aged_hold_for)
        self.assertEqual([s.job_id for s in pr1.starts], ["m2"])

        pr2 = plan(
            jobs=[med_400, high_new, med_new], running=running, cores_effective=16.0, outside_busy_cores=0.0,
            mem_headroom_gib=64.0, accounts=Accounts(), history=History([]), cfg=QueueConfig(), now=now,
        )
        self.assertEqual(pr2.aged_hold_for, ("med", "s1"))
        self.assertEqual([s.job_id for s in pr2.starts], ["hi"])  # high bypasses medium hold
        self.assertEqual(pr2.blocked_reasons[("m2", "s1")], "aged-hold")

        # Unclamped shadow_time: when pending_claim exceeds avail_room (true room is negative),
        # shadow_time must wait for BOTH running shards (not stop after the first).
        oversub_running = [
            RunningShardView(
                job_id="r1", shard_id="s1", who="b", team="default", prio="medium",
                writes=[], pools={}, bound_gib=15.0, typical_gib=15.0, mem_gib=1.0,
                counted_cores=1.0, started_at=now - 10, expected_s=40.0,  # remaining 30s
            ),
            RunningShardView(
                job_id="r2", shard_id="s1", who="b", team="default", prio="medium",
                writes=[], pools={}, bound_gib=15.0, typical_gib=15.0, mem_gib=1.0,
                counted_cores=1.0, started_at=now - 10, expected_s=210.0,  # remaining 200s
            ),
        ]
        # avail_room = 20 - 8 = 12G; committed(r1,r2) = 28G (raw room = -16G).
        # Held shard needs 10G. After r1 ends (t=30s): room=13G, committed(r2,held)=24G > 13G.
        # Only after r2 ends (t=200s): room=14G >= 10G -> shadow_s == 200.0 (not 30.0!).
        hist_big = History([
            {"key_exact": "k|held", "key_family": "k|held", "anon_gib": 8.0, "mean_cores": 1.0, "wall_s": 60.0, "exit_code": 0},
        ])
        pr3 = plan(
            jobs=[_mk_job("held", "high", 1, age=300)], running=oversub_running, cores_effective=16.0,
            outside_busy_cores=0.0, mem_headroom_gib=20.0, accounts=Accounts(), history=hist_big,
            cfg=QueueConfig(mem_reserve_gib=8.0), now=now,
        )
        self.assertEqual(pr3.aged_hold_for, ("held", "s1"))
        self.assertEqual(pr3.shadow_s, 200.0)
        self.assertLess(pr3.mem_room_raw_gib, 0.0)

        # Start pacing: max_starts_per_tick limits launches per tick and marks unblocked remainders `pace`
        # without overwriting real blockers (here an exclusive job still awaiting approval; an
        # approved one would drain the queue instead, see the exclusive-pool test).
        many = [_mk_job(f"j{i}", "medium", 1, age=10, expected_s=30.0) for i in range(6)]
        excl_blocked = {
            "id": "jexcl", "who": "jexcl", "team": "default", "prio": "high", "state": "queued",
            "created_at": now - 10, "cancel_requested": False, "cancel_shards": [], "approval": "pending",
            "manifest": {"shards": [{
                "id": "s1", "cores": 1, "expected_s": 30.0, "writes": [], "pools": {"exclusive": 1},
                "key_exact": "k|jexcl", "key_family": "k|jexcl",
            }]},
            "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - 10}],
        }
        pr4 = plan(
            jobs=[*many, excl_blocked], running=[running[0]], cores_effective=32.0, outside_busy_cores=0.0,
            mem_headroom_gib=128.0, accounts=Accounts(), history=History([]),
            cfg=QueueConfig(max_starts_per_tick=4), now=now,
        )
        self.assertEqual(len(pr4.starts), 4)
        for room, expected in ((None, 4), (100.0, 6), (0.0, 0)):
            with self.subTest(queue_room=room):
                automatic = plan(jobs=many, running=[], cores_effective=32, outside_busy_cores=0,
                                 mem_headroom_gib=128, queue_mem_room_gib=room, accounts=Accounts(),
                                 history=History([]), cfg=QueueConfig(), now=now)
                self.assertEqual(len(automatic.starts), expected)
        self.assertEqual(pr4.blocked_reasons[("jexcl", "s1")], "approval")  # not clobbered by pace
        self.assertEqual(list(pr4.blocked_reasons.values()).count("pace"), 2)

    def test_priority_aware_victim_selection_prefers_idempotent_and_low_prio(self) -> None:
        # Without severe overshoot: lowest priority first, then idempotent, then newest
        v = pick_memory_victim([
            {"job_id": "hi", "shard_id": "s", "prio": "high", "mem_gib": 4.4, "bound_gib": 4.0, "started_at": 200, "idempotent": True},
            {"job_id": "med_old", "shard_id": "s", "prio": "medium", "mem_gib": 3.0, "bound_gib": 4.0, "started_at": 50, "idempotent": True},
            {"job_id": "med_new_nonidemp", "shard_id": "s", "prio": "medium", "mem_gib": 3.0, "bound_gib": 4.0, "started_at": 150, "idempotent": False},
            {"job_id": "med_new_idemp", "shard_id": "s", "prio": "medium", "mem_gib": 3.0, "bound_gib": 4.0, "started_at": 120, "idempotent": True},
        ])
        self.assertEqual(v["job_id"], "med_new_idemp")

    def test_fair_share_exclusive_pool_and_jobcap_draining(self) -> None:
        cfg = QueueConfig(job_cap=2, target_cpu=1.0, mem_reserve_gib=4.0, pools={"exclusive": 1})
        now = now_ts()
        hist = History([])
        accts = Accounts()
        # High user already burned 600s; medium user 0s -> fair-share balances
        accts.debit(team="default", prio="high", who="alice", shard_s=600.0, now=now - 10)

        def _mk_job(jid: str, who: str, prio: str, pools: dict | None = None, writes: list | None = None) -> dict:
            return {
                "id": jid,
                "who": who,
                "team": "default",
                "prio": prio,
                "state": "queued",
                "created_at": now - 20,
                "cancel_requested": False,
                "cancel_shards": [],
                "manifest": {
                    "shards": [{
                        "id": "s1",
                        "cores": 2,
                        "expected_s": 30.0,
                        "writes": writes or [],
                        "pools": pools or {},
                        "key_exact": f"k|{jid}",
                        "key_family": "k|cmd",
                    }]
                },
                "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - 20}],
            }

        # Exclusive pool shard blocks while any other shard is running
        running = [
            RunningShardView(
                job_id="r1", shard_id="s1", who="bob", team="default", prio="medium",
                writes=[], pools={}, bound_gib=2.0, mem_gib=1.0, counted_cores=2.0,
                started_at=now - 10, expected_s=30.0,
            )
        ]
        j_excl = _mk_job("j-excl", "alice", "high", pools={"exclusive": 1})
        pr = plan(
            jobs=[j_excl], running=running, cores_effective=8.0, outside_busy_cores=0.0,
            mem_headroom_gib=32.0, accounts=accts, history=hist, cfg=cfg, now=now,
        )
        self.assertEqual(pr.starts, [])
        self.assertEqual(pr.blocked_reasons[("j-excl", "s1")], "pool:exclusive")

        # When queue is empty, exclusive shard starts immediately
        pr2 = plan(
            jobs=[j_excl], running=[], cores_effective=8.0, outside_busy_cores=0.0,
            mem_headroom_gib=32.0, accounts=accts, history=hist, cfg=cfg, now=now,
        )
        self.assertEqual([s.job_id for s in pr2.starts], ["j-excl"])

        # Until an architect approves, it waits even on an empty machine, holding nothing back.
        pr3 = plan(
            jobs=[{**j_excl, "approval": "pending"}, _mk_job("j-small", "bob", "medium")], running=[],
            cores_effective=8.0, outside_busy_cores=0.0, mem_headroom_gib=32.0, accounts=accts,
            history=hist, cfg=cfg, now=now,
        )
        self.assertEqual([s.job_id for s in pr3.starts], ["j-small"])
        self.assertEqual(pr3.blocked_reasons[("j-excl", "s1")], "approval")

        # An approved exclusive shard drains the queue: on a busy machine nothing of its class
        # or a lower one starts beside the running shard, so the machine empties for it.
        j_med_excl = _mk_job("j-mexcl", "alice", "medium", pools={"exclusive": 1})
        pr4 = plan(
            jobs=[j_med_excl, _mk_job("j-small", "bob", "medium"), _mk_job("j-low", "bob", "low"),
                  _mk_job("j-high", "carol", "high")],
            running=running, cores_effective=8.0, outside_busy_cores=0.0, mem_headroom_gib=32.0,
            accounts=accts, history=hist, cfg=QueueConfig(job_cap=8, target_cpu=1.0, mem_reserve_gib=4.0,
                                                          pools={"exclusive": 1}), now=now,
        )
        self.assertEqual([s.job_id for s in pr4.starts], ["j-high"])  # a higher class still starts
        self.assertEqual(pr4.blocked_reasons[("j-mexcl", "s1")], "pool:exclusive")
        self.assertEqual(pr4.blocked_reasons[("j-small", "s1")], "drain-for-exclusive")
        self.assertEqual(pr4.blocked_reasons[("j-low", "s1")], "drain-for-exclusive")
        # Once the machine is empty the exclusive shard starts, and alone.
        pr5 = plan(
            jobs=[j_med_excl, _mk_job("j-small", "bob", "medium")], running=[], cores_effective=8.0,
            outside_busy_cores=0.0, mem_headroom_gib=32.0, accounts=accts, history=hist, cfg=cfg, now=now,
        )
        self.assertEqual([s.job_id for s in pr5.starts], ["j-mexcl"])
        self.assertEqual(pr5.blocked_reasons[("j-small", "s1")], "drain-for-exclusive")


class TestMeanMemoryAdmission(unittest.TestCase):
    def _rows(self, means: list[float | None], peak: float = 3.0) -> list[dict]:
        return [
            {"key_exact": "k|a", "key_family": "k|f", "anon_gib": peak, "mean_gib": m, "mean_cores": 1.0,
             "wall_s": 30.0, "exit_code": 0}
            for m in means
        ]

    def test_history_learns_the_mean_from_three_measured_runs(self) -> None:
        self.assertIsNone(History(self._rows([None] * 10)).mem_mean_gib("k|a", "k|f"))  # rows from before
        self.assertIsNone(History(self._rows([0.3, 0.3])).mem_mean_gib("k|a", "k|f"))
        self.assertEqual(History(self._rows([None, 0.2, 0.3, 0.9])).mem_mean_gib("k|a", "k|f"), 0.3)
        # another command of the family, without runs of its own, takes the family's
        self.assertEqual(History(self._rows([0.2, 0.3, 0.9])).mem_mean_gib("k|b", "k|f"), 0.3)

    def test_commitment_uses_the_mean_and_keeps_the_peak_as_tail(self) -> None:
        peaky = [(0.0, 3.0, 3.0, 0.3)] * 16
        by_peak, _, _ = committed_mem_gib([(0.0, 3.0, 3.0)] * 16, pending_factor=0.7)
        by_mean, typ, tail = committed_mem_gib(peaky, pending_factor=0.7)
        self.assertAlmostEqual(by_peak, 33.6)
        self.assertAlmostEqual(typ, 4.8)  # 16 * 0.3: the factor does not apply to a measured mean
        self.assertAlmostEqual(tail, 2.7 * 4.0)  # quadrature of 16 tails of (3.0 - 0.3)
        self.assertLess(by_mean, by_peak / 2)
        # a steady command (mean near its peak) reserves nearly its peak
        steady, _, _ = committed_mem_gib([(0.0, 3.0, 3.0, 2.9)] * 16, pending_factor=0.7)
        self.assertGreater(steady, 46.0)
        # a shard already above its mean adds no growth; one shard never exceeds its bound
        self.assertEqual(committed_mem_gib([(3.0, 3.0, 3.0, 0.3)])[0], 0.0)
        self.assertEqual(committed_mem_gib([(0.0, 3.0, 3.0, 0.3)])[0], 3.0)
        # a mean above a declared (lower) bound is held to the bound
        self.assertEqual(committed_mem_gib([(0.0, 1.0, 1.0, 2.0)])[0], 1.0)

    def test_build_closure_logs_elapsed_and_known_outcome(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            shard = {"id": "build", "kind": "build", "outputs": ["built"], "cmd": [sys.executable, "-c",
                     "import os,pathlib,time; time.sleep(0.3); (pathlib.Path(os.environ['QUEUE_OUT'])/'outcome.json').write_text('{\"version\":1,\"work_done\":true,\"build_mode\":\"full\",\"built_modules\":3}')"],
                     "cores": 1, "profile": "lake/build", "workload": {
                         "version": 1, "items": ["lake", "Root"],
                         "categories": {"build_tree": "fresh", "artifact_cache": "disabled"},
                     }}
            manifest, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
            store = LocalStore(cfg)
            store.submit_job(job_id="build-telemetry", queue_name="testq", who="Alice", team="default",
                             prio="medium", label="build telemetry", manifest=manifest)
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp._acquire_lock()
            try:
                for _ in range(60):
                    disp.tick()
                    if store.get_job("build-telemetry")["state"] == "done":
                        break
                    time.sleep(0.2)
            finally:
                disp._release_lock()
            self.assertEqual(store.get_job("build-telemetry")["state"], "done")
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            [end] = [event for event in events if event["ev"] == "end"]
            [start] = [event for event in events if event["ev"] == "start"]
            self.assertEqual(start["kind"], "build")
            for key in ("job", "shard", "attempt", "key_workload"):
                self.assertEqual(start[key], end[key])
            self.assertEqual(start["workload"]["categories"], shard["workload"]["categories"])
            self.assertIs(end["work_done"], True)
            self.assertIs(end["censored"], False)
            self.assertIn("source", end["memory_v1"])
            series = [json.loads(line) for line in disp.series_log.path.read_text().splitlines()]
            [run] = series
            for key, expected in (("build_mode", "full"), ("built_modules", 3)):
                self.assertNotIn(key, start)
                self.assertEqual(end[key], expected)
                self.assertEqual(run[key], expected)
            [closure] = [event for event in events if event["ev"] == "build_closure"]
            self.assertEqual(closure["host"], cfg.queue_local_name)
            self.assertEqual(closure["build_shards"], 1)
            self.assertTrue(closure["single_host"])
            self.assertGreaterEqual(closure["elapsed_s"], 0)

    def test_runner_receipt_and_history_carry_the_mean(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            shard = {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c",
                     "import os,pathlib,time; (pathlib.Path(os.environ['QUEUE_OUT'])/'outcome.json').write_text('{\"version\":1,\"work_done\":false}'); time.sleep(0.6)"],
                     "cores": 1, "expected_s": 1.0}
            m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
            store = LocalStore(cfg)
            store.submit_job(job_id="job-mean", queue_name="testq", who="Alice", team="default", prio="medium",
                             label="mean", manifest=m)
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp._acquire_lock()
            try:
                import time

                for _ in range(60):
                    disp.tick()
                    if store.get_job("job-mean")["state"] == "done":
                        break
                    time.sleep(0.2)
            finally:
                disp._release_lock()
            [row] = store.load_shard_history(queue_name="testq")
            self.assertEqual(row["work_done"], 0)  # runner receipt reached local dispatcher history
            self.assertIsNotNone(row["mean_gib"])
            self.assertLessEqual(row["mean_gib"], row["anon_gib"])
            [end] = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"end"' in ln]
            self.assertEqual(end["mean_gib"], row["mean_gib"])
            self.assertIn("peak_at_s", end)
            ticks = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"tick"' in ln]
            busy = [t["mem_model"] for t in ticks if t["mem_model"]["shards"] == 1]
            self.assertTrue(busy)
            self.assertEqual(set(busy[0]), {"shards", "used_gib", "peak_sum_gib", "mean_sum_gib", "mean_known", "committed_gib"})


class TestRunSeries(unittest.TestCase):
    def test_slots_hold_max_memory_and_cpu_cores(self) -> None:
        s = RunSeries()
        for i in range(1, 9):  # 0.25 s samples over 2 s, one core busy throughout
            s.add(0.25 * i, mem_gib=0.1 * i, cpu_s=0.25 * i)
        # the sample at 2.0 opens a third slot, of no length yet
        self.assertEqual(s.to_json(), {"interval_s": 1.0, "mem_gib": [0.3, 0.7, 0.8], "cpu_cores": [1.0, 1.0, 0.0]})

    def test_cpu_comes_from_cumulative_seconds_spread_over_slots(self) -> None:
        s = RunSeries()
        s.add(0.5, mem_gib=1.0, cpu_s=0.0)
        s.add(1.5, mem_gib=2.0, cpu_s=2.0)  # 2 cores from 0.5 to 1.5: 1 s of CPU in each slot
        s.add(1.75, mem_gib=1.5, cpu_s=1.0)  # the total dropped (a process exited): no CPU
        self.assertEqual(s.to_json()["cpu_cores"], [1.0, round(1.0 / 0.75, 3)])
        # per-process CPU: a process that exits does not hide what the others used
        p = RunSeries()
        p.add(0.5, mem_gib=1.0, cpu_s=3.0, pid_cpu_s={1: 1.0, 2: 2.0})
        p.add(1.0, mem_gib=1.0, cpu_s=2.5, pid_cpu_s={1: 1.5, 3: 1.0})  # 2 exited, 3 started
        self.assertEqual(p.to_json()["cpu_cores"], [4.5, 0.0])  # 3.0 s in [0, 0.5], 1.5 s in [0.5, 1.0]
        # a sampler stall leaves no slot empty: the sample ending the gap gives its memory
        g = RunSeries()
        g.add(0.5, mem_gib=1.0, cpu_s=0.5)
        g.add(3.5, mem_gib=2.0, cpu_s=3.5)
        self.assertEqual(g.to_json(), {"interval_s": 1.0, "mem_gib": [1.0, 2.0, 2.0, 2.0], "cpu_cores": [1.0] * 4})

    def test_merges_pairs_and_doubles_the_interval_at_the_cap(self) -> None:
        s = RunSeries(interval_s=1.0, cap=4)
        for i, mem in enumerate([1.0, 3.0, 2.0, 1.0]):  # 2 cores
            s.add(i + 0.5, mem_gib=mem, cpu_s=2.0 * (i + 0.5))
        self.assertEqual(s.to_json(), {"interval_s": 1.0, "mem_gib": [1.0, 3.0, 2.0, 1.0], "cpu_cores": [2.0] * 4})
        s.add(4.5, mem_gib=0.5, cpu_s=8.0)  # 1 core from 3.5; slot 4 is past the cap of 4: pairs merge
        self.assertEqual(s.to_json(), {"interval_s": 2.0, "mem_gib": [3.0, 2.0, 0.5], "cpu_cores": [2.0, 1.75, 1.0]})
        long = RunSeries()
        for i in range(1, 4 * 3600):  # an hour at 0.25 s
            long.add(0.25 * i, mem_gib=1.0, cpu_s=0.25 * i)
        out = long.to_json()
        self.assertEqual(out["interval_s"], 16.0)
        self.assertTrue(120 <= len(out["mem_gib"]) <= 240)
        self.assertEqual(set(out["cpu_cores"][:-1]), {1.0})

    def test_short_run_has_one_partial_slot_or_none(self) -> None:
        self.assertIsNone(RunSeries().to_json())
        s = RunSeries()
        s.add(0.0, mem_gib=0.0, cpu_s=0.0)
        s.add(0.4, mem_gib=0.25, cpu_s=0.2)
        self.assertEqual(s.to_json(), {"interval_s": 1.0, "mem_gib": [0.25], "cpu_cores": [0.5]})


class TestRunSeriesLog(unittest.TestCase):
    def test_dispatcher_logs_the_series_and_nowhere_else(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            shard = {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(1.3)"],
                     "cores": 1, "expected_s": 2.0}
            m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=qcfg)
            store = LocalStore(cfg)
            store.submit_job(job_id="job-series", queue_name="testq", who="Alice", team="default", prio="medium",
                             label="run", manifest=m)
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp._acquire_lock()
            try:
                import time

                for _ in range(60):
                    disp.tick()
                    if store.get_job("job-series")["state"] == "done":
                        break
                    time.sleep(0.2)
            finally:
                disp._release_lock()
            self.assertEqual(disp.series_log.path.name, "queue-testq-series.jsonl")
            [run] = [json.loads(ln) for ln in disp.series_log.path.read_text().splitlines()]
            self.assertEqual(
                set(run) - {"nfs_meta_ops_s", "nfs_meta_exec_ms"},  # present only on a host with NFS traffic
                {"t", "job", "shard", "attempt", "worker", "who", "key_exact", "key_family", "kind", "cores",
                 "wall_s", "exit", "state", "peak_gib", "mean_gib", "peak_at_s", "started_at", "series", "tokens",
                 "memory_v1"},
            )
            self.assertIsNotNone(run["memory_v1"]["private_peak_gib"])
            self.assertEqual((run["state"], run["tokens"]), ("done", normalize_cmd_tokens(shard["cmd"])))
            [start] = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"start"' in ln]
            self.assertEqual(start["tokens"], run["tokens"])
            # the run's record in the run-data file, as a rebuild from the logs gives it
            self.assertIsNone(disp.run_store)  # closed with the dispatcher's lock
            with RunStoreReader(runs_path(cfg.home, "testq")) as rd:
                [stored] = list(rd)
            self.assertEqual(stored.memory_v1, run["memory_v1"])
            self.assertEqual((stored.key_exact, stored.machine, stored.status, list(stored.tokens), stored.neighbours),
                             (m["shards"][0]["key_exact"], cfg.queue_local_name, "done", run["tokens"], ()))
            self.assertEqual(list(stored.mem_gib), run["series"]["mem_gib"])
            self.assertEqual(list(records_from_logs([disp.events.path], [disp.series_log.path], cfg.queue_local_name)),
                             [stored])
            spec = m["shards"][0]
            self.assertEqual((run["job"], run["shard"], run["attempt"], run["worker"], run["who"]),
                             ("job-series", "s", 1, None, "Alice"))
            self.assertEqual((run["key_exact"], run["key_family"], run["kind"], run["cores"], run["exit"]),
                             (spec["key_exact"], spec["key_family"], "task", 1, 0))
            self.assertIsNotNone(run["started_at"])
            series = run["series"]
            self.assertEqual(series["interval_s"], 1.0)
            self.assertEqual(len(series["mem_gib"]), 2)  # one full slot and a partial one
            self.assertEqual(len(series["cpu_cores"]), 2)
            [end] = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"end"' in ln]
            self.assertNotIn("series", end)
            [row] = store.load_shard_history(queue_name="testq")
            self.assertNotIn("series", row)
            job = store.get_job("job-series")
            self.assertFalse(any("series" in sh for sh in job["shards"]))
            self.assertNotIn('"series"', json.dumps(job, default=str))


class TestLiveDispatcherAndRunner(unittest.TestCase):
    def test_serve_retries_tick_when_store_busy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="testq")
            calls: list[int] = []

            def tick(*, drain: bool = False) -> dict[str, int]:
                calls.append(1)
                if len(calls) == 1:
                    raise StoreBusy("database is locked")
                disp._stop = True
                return {"running_shards": 0}

            disp.tick = tick  # type: ignore[method-assign]
            err = io.StringIO()
            with redirect_stderr(err):
                rc = disp.serve(interval_s=0.0)
            self.assertEqual((rc, len(calls)), (0, 2))
            self.assertIn("store busy", err.getvalue())

    def test_shard_ceiling_holds_whatever_the_shard_declares(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            ceiling = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0, max_shard_s=0.6)

            def _manifest(expected_s: float, queue_cfg: QueueConfig) -> dict:
                shard = {
                    "after": [],
                    "id": "hang",
                    "kind": "task",
                    "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                    "cores": 1,
                    "expected_s": expected_s,
                    "timeout_s": 18000,
                    "long": "declared long",
                }
                m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]}, queue_cfg=queue_cfg)
                return m

            with self.assertRaisesRegex(UsageError, "ceiling of 1800s"):
                _manifest(2400.0, QueueConfig(name="testq"))
            _manifest(2400.0, QueueConfig(name="testq", max_shard_s=3600.0))  # only configuration lifts it

            cfg.queues["testq"] = ceiling
            store = LocalStore(cfg)
            store.submit_job(
                job_id="job-ceiling", queue_name="testq", who="Alice", team="default", prio="medium",
                label="ceiling-test", manifest=_manifest(0.1, ceiling),
            )
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp._acquire_lock()
            try:
                import time

                for _ in range(40):
                    disp.tick()
                    job = store.get_job("job-ceiling")
                    if job["state"] == "failed":
                        break
                    time.sleep(0.25)
            finally:
                disp._release_lock()
            self.assertEqual(store.get_job("job-ceiling")["shards"][0]["exit_code"], TIMEOUT_EXIT)
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            [start] = [e for e in events if e["ev"] == "start"]
            [end] = [e for e in events if e["ev"] == "end"]
            self.assertEqual((start["job"], start["who"], start["backend"]), ("job-ceiling", "Alice", "posix"))
            self.assertEqual((end["state"], end["exit"]), ("failed", TIMEOUT_EXIT))
            self.assertTrue(all(e["t"] > 0 for e in events) and any(e["ev"] == "tick" for e in events))

    def test_admission_does_not_count_reclaimable_slab(self) -> None:
        # 48 GiB "available", 32 GiB of it reclaimable slab: headroom is 16 GiB. With a
        # 15.5 GiB reserve the room is 0.5 GiB, so the shard must wait on memory.
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=15.5, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest(
                {"version": 2, "workspace": str(ws), "shards": [
                    {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "pass"], "cores": 1}
                ]},
                queue_cfg=qcfg,
            )
            store.submit_job(
                job_id="job-slab", queue_name="testq", who="Alice", team="default", prio="medium",
                label="slab", manifest=m,
            )
            metrics = HostMetrics(
                16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False,
                mem_free_gib=0.4, mem_cache_gib=9.0, mem_slab_gib=32.0, mem_headroom_gib=16.0,
            )
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)  # type: ignore[assignment]
            disp._acquire_lock()
            try:
                tick = disp.tick()
                disp.tick()  # the same wait again: no second `wait` event
            finally:
                disp._release_lock()
            self.assertEqual((tick["started"], tick["mem_room_gib"], tick["mem_slab_gib"]), (0, 0.5, 32.0))
            self.assertEqual(store.get_job("job-slab")["shards"][0]["blocked_why"], "mem")
            evs = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            ev = evs[0]
            self.assertEqual((ev["ev"], ev["waits"], ev["mem_room_gib"], ev["headroom_gib"]), ("tick", {"mem": 1}, 0.5, 16.0))
            # Each change of a shard's wait reason is logged once.
            waits = [(e["job"], e["shard"], e["old"], e["new"]) for e in evs if e["ev"] == "wait"]
            self.assertEqual(waits, [("job-slab", "s", None, "mem")])
            # The job is bound to a host only when a shard of it starts: not while it waits. Why the
            # host took none is logged at the first tick, not again while it is unchanged.
            self.assertEqual([e["ev"] for e in evs], ["tick", "host_waits", "wait", "tick"])

    def test_memory_kill_floor_does_not_count_reclaimable_slab(self) -> None:
        # A running shard; then 48 GiB "available" of which 46 GiB is reclaimable slab: headroom
        # 2 GiB is under the 4 GiB kill floor, so the dispatcher must kill the shard.
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=4.0)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest(
                {"version": 2, "workspace": str(ws), "shards": [
                    {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                     "cores": 1}
                ]},
                queue_cfg=qcfg,
            )
            store.submit_job(
                job_id="job-kill", queue_name="testq", who="Alice", team="default", prio="medium",
                label="kill", manifest=m,
            )
            ample = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False)
            squeezed = HostMetrics(
                16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False,
                mem_free_gib=0.4, mem_cache_gib=1.6, mem_slab_gib=46.0, mem_headroom_gib=2.0,
            )
            current = [ample]
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: current[0])  # type: ignore[assignment]
            disp._acquire_lock()
            try:
                import time

                tick: dict = {}
                for _ in range(50):  # until the dispatcher sees the shard live (not just launched)
                    tick = disp.tick()
                    if tick["started"] == 0 and len(disp._live_cpu_prev) == 1:
                        break
                    time.sleep(0.1)
                self.assertEqual((tick["started"], tick["running_shards"]), (0, 1))
                claim = json.loads(disp._attempt_paths("job-kill", "s", 1)[1].read_text(encoding="utf-8"))
                current[0] = squeezed
                disp.tick()
                # The kill must stop the shard's processes, not only mark it failed. The runner
                # reaps the killed child, so its pid disappears.
                child_pid = int(claim["child_pid"])
                deadline = time.monotonic() + 10.0
                while _pid_alive(child_pid) and time.monotonic() < deadline:
                    time.sleep(0.1)
                self.assertFalse(_pid_alive(child_pid), "memory-killed shard is still running")
            finally:
                disp._release_lock()
            shard = store.get_job("job-kill")["shards"][0]
            self.assertEqual((shard["state"], shard["exit_code"]), ("failed", MEMORY_KILL_EXIT))
            kills = [a for a in store.list_alerts(open_only=True) if a["kind"] == "mem_kill"]
            self.assertEqual(len(kills), 1)
            self.assertIn("headroom 2.0G < 4.0G", kills[0]["detail"])

    def test_idempotent_shard_requeued_on_memory_pressure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=3.0, mem_kill_gib=2.0, max_preemptions=1)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest(
                {"version": 2, "workspace": str(ws), "shards": [
                    {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                     "cores": 1, "idempotent": True}
                ]},
                queue_cfg=qcfg,
            )
            store.submit_job(
                job_id="job-preempt", queue_name="testq", who="Alice", team="default", prio="medium",
                label="preempt", manifest=m,
            )
            orig_ready_at = store.get_job("job-preempt")["shards"][0]["ready_at"]
            ample = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False)
            squeezed = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 1.5, 76.5, 0.0, 0.0, 0.0, "high", "b1", False)
            current = [ample]
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: current[0])  # type: ignore[assignment]
            disp._acquire_lock()
            try:
                import time

                # 1st launch -> preempted -> re-queued cleanly (preserving ready_at, no mem_kill alert)
                for _ in range(50):
                    t = disp.tick()
                    if t["started"] == 0 and len(disp._live_cpu_prev) == 1:  # seen live, not only launched
                        break
                    time.sleep(0.1)
                current[0] = squeezed
                t_preempt = disp.tick()
                self.assertEqual(t_preempt["started"], 0)
                sh = store.get_job("job-preempt")["shards"][0]
                self.assertEqual(sh["state"], "ready")
                self.assertEqual(sh["ready_at"], orig_ready_at)
                self.assertEqual(sh["blocked_why"], "preempted")
                # A truncated early-ramp preemption is recorded censored (its size a lower bound of
                # its peak): it widens the command's spread and stays out of its typical peak
                hist_rows = store.load_shard_history(queue_name="testq")
                self.assertEqual([(r["censored"], r["exit_code"]) for r in hist_rows], [(1, MEMORY_KILL_EXIT)])
                self.assertEqual(History(hist_rows).mem_profile_gib(hist_rows[0]["key_exact"], hist_rows[0]["key_family"])[2],
                                 "cold-default")
                self.assertEqual([a for a in store.list_alerts(open_only=True) if a["kind"] == "mem_kill"], [])

                # 2nd launch (after memory recovers) -> preempted again (exceeds max_preemptions=1) -> fails
                current[0] = ample
                for _ in range(50):
                    t = disp.tick()
                    if t["started"] == 0 and len(disp._live_cpu_prev) == 1:  # seen live, not only launched
                        break
                    time.sleep(0.1)
                current[0] = squeezed
                disp.tick()
            finally:
                disp._release_lock()
            sh2 = store.get_job("job-preempt")["shards"][0]
            self.assertEqual((sh2["state"], sh2["exit_code"]), ("failed", MEMORY_KILL_EXIT))
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            self.assertTrue(any(e["ev"] == "preempt" and e["requeued"] is True for e in events))
            self.assertTrue(any(e["ev"] == "kill" and e["reason"] == "host_floor" for e in events))
            self.assertTrue(any(e["ev"] == "tick" and "committed_typ_gib" in e for e in events))

    def test_cgroup_floor_hysteresis_and_psi_decay_no_double_evict(self) -> None:
        from dasteam.platform.containment import PosixPgidBackend

        class FakeCgroupContainment(PosixPgidBackend):
            def __init__(self) -> None:
                self.room: float | None = 20.0
                self.psi: dict[str, float] | None = {"some10": 0.0, "full10": 0.0, "full_total": 100.0}

            def queue_mem_room_gib(self) -> float | None:
                return self.room

            def queue_mem_pressure(self) -> dict[str, float] | None:
                return dict(self.psi) if self.psi is not None else None

        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            # Default mem_kill_gib=4.0 > mem_cgroup_reserve_gib=2.0: cgroup kill floor must still
            # be strictly below mem_cgroup_reserve_gib (1.0G), so room=1.5G does NOT evict!
            qcfg = QueueConfig(name="testq", mem_reserve_gib=3.0, mem_kill_gib=4.0, mem_cgroup_reserve_gib=2.0)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest(
                {"version": 2, "workspace": str(ws), "shards": [
                    {"after": [], "id": "s1", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                     "cores": 1, "idempotent": True},
                    {"after": [], "id": "s2", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                     "cores": 1, "idempotent": True},
                ]},
                queue_cfg=qcfg,
            )
            store.submit_job(job_id="job-cg", queue_name="testq", who="Alice", team="default", prio="medium", label="cg", manifest=m)
            ample = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False)
            fake_cg = FakeCgroupContainment()
            disp = Dispatcher(store, cfg, queue_name="testq", containment=fake_cg)
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: ample)  # type: ignore[assignment]
            disp._acquire_lock()
            try:
                import time

                for _ in range(50):
                    t = disp.tick()
                    if t["started"] == 0 and len(disp._live_cpu_prev) == 2:  # seen live, not only launched
                        break
                    time.sleep(0.1)
                self.assertEqual(t["running_shards"], 2)

                # Room = 1.5G (< mem_kill_gib 4.0G, but > cg_kill_floor 1.0G): must NOT evict!
                fake_cg.room = 1.5
                t_mid = disp.tick()
                self.assertEqual(t_mid["running_shards"], 2)

                # PSI spike with growing full_total near cgroup limit evicts 1 shard; next tick with
                # decaying avg10 (still >= 10%) and unchanged full_total must NOT evict the 2nd shard!
                fake_cg.psi = {"some10": 25.0, "full10": 18.0, "full_total": 500.0}
                t_psi1 = disp.tick()
                self.assertEqual(t_psi1["running_shards"], 1)
                fake_cg.psi = {"some10": 15.0, "full10": 12.0, "full_total": 500.0}
                t_psi2 = disp.tick()
                self.assertEqual(t_psi2["running_shards"], 1)

                # Room = 0.5G (< cg_kill_floor 1.0G): evicts the remaining shard cleanly
                fake_cg.room = 0.5
                t_floor = disp.tick()
                self.assertEqual(t_floor["running_shards"], 0)
            finally:
                disp._release_lock()
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            preempt_reasons = [e["reason"] for e in events if e["ev"] == "preempt"]
            self.assertEqual(preempt_reasons, ["cgroup_psi", "cgroup_floor"])

    def test_cgroup_thrash_needs_refaults_scanning_and_short_memory(self) -> None:
        from dasteam.platform.containment import PosixPgidBackend

        class FakeReclaimContainment(PosixPgidBackend):
            def __init__(self) -> None:
                self.room = 20.0
                self.stats = {"pgscan_direct": 0, "refault_file": 0}
                self.step = {"pgscan_direct": 0, "refault_file": 0}

            def queue_mem_room_gib(self) -> float | None:
                return self.room

            def queue_reclaim_stats(self) -> dict[str, int] | None:
                for k, v in self.step.items():
                    self.stats[k] += v
                return dict(self.stats)

        pages = 10**9  # per tick: far above both thrash rates
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=3.0, mem_kill_gib=2.0, mem_cgroup_reserve_gib=6.0)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest(
                {"version": 2, "workspace": str(ws), "shards": [
                    {"after": [], "id": "s1", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                     "cores": 1, "idempotent": True},
                ]},
                queue_cfg=qcfg,
            )
            store.submit_job(job_id="job-th", queue_name="testq", who="Alice", team="default", prio="medium", label="th", manifest=m)
            ample = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False)
            fake_cg = FakeReclaimContainment()
            disp = Dispatcher(store, cfg, queue_name="testq", containment=fake_cg)
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: ample)  # type: ignore[assignment]
            disp._acquire_lock()
            try:
                import time

                for _ in range(50):
                    t = disp.tick()
                    if t["started"] == 0 and len(disp._live_cpu_prev) == 1:  # seen live, not only launched
                        break
                    time.sleep(0.1)
                self.assertEqual(t["running_shards"], 1)

                def running_after_ticks(room: float, *, refault: bool, scan: bool) -> int:
                    fake_cg.room = room
                    fake_cg.step = {"refault_file": pages if refault else 0, "pgscan_direct": pages if scan else 0}
                    for _ in range(3):
                        time.sleep(0.02)
                        n = disp.tick()["running_shards"]
                    return n

                ample_room, short_room = 20.0, 5.0
                for room, refault, scan in [
                    (ample_room, True, False),
                    (ample_room, False, True),
                    (ample_room, True, True),
                    (short_room, True, False),
                    (short_room, False, True),
                ]:
                    self.assertEqual(
                        running_after_ticks(room, refault=refault, scan=scan), 1,
                        f"room={room} refault={refault} scan={scan}",
                    )
                self.assertEqual(running_after_ticks(short_room, refault=True, scan=True), 0)
            finally:
                disp._release_lock()
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            self.assertEqual([e["reason"] for e in events if e["ev"] == "preempt"], ["cgroup_thrash"])

    def test_backpressure_pauses_admission_and_thread_hints_injected(self) -> None:
        from dasteam.platform.containment import PosixPgidBackend

        class FakePressureContainment(PosixPgidBackend):
            def __init__(self) -> None:
                self.throttled_s = 0.0
                self.reclaim = {"pgscan_direct": 0, "refault_file": 0}

            def queue_cpu_throttled_s(self) -> float | None:
                return self.throttled_s

            def queue_reclaim_stats(self) -> dict[str, int] | None:
                return dict(self.reclaim)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest(
                {"version": 2, "workspace": str(ws), "shards": [
                    {"after": [], "id": "s1", "kind": "task", "cmd": [sys.executable, "-c", "pass"],
                     "cores": 3, "env": {"RAYON_NUM_THREADS": "7"}}
                ]},
                queue_cfg=qcfg,
            )
            store.submit_job(job_id="job-bp", queue_name="testq", who="Alice", team="default", prio="medium", label="bp", manifest=m)
            swapping = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 12.0, "normal", "b1", False)
            calm = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, "normal", "b1", False)
            cur = [swapping]
            fake = FakePressureContainment()
            disp = Dispatcher(store, cfg, queue_name="testq", containment=fake)
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: cur[0])  # type: ignore[assignment]
            disp._acquire_lock()
            try:
                import time

                # 1. Active swap-out pauses admission with blocked_why = "swap_out"
                t1 = disp.tick()
                self.assertEqual(t1["started"], 0)
                self.assertEqual(store.get_job("job-bp")["shards"][0]["blocked_why"], "swap_out")

                # 2. Active cgroup CPU throttling pauses admission with blocked_why = "cpu_throttled"
                cur[0] = calm
                time.sleep(0.05)
                fake.throttled_s = 10.0  # >> 0.5 core-equivalents throttled
                t2 = disp.tick()
                self.assertEqual(t2["started"], 0)
                self.assertEqual(store.get_job("job-bp")["shards"][0]["blocked_why"], "cpu_throttled")

                # 3. Once pressure clears, shard launches with default thread-count hints (preserving explicit override)
                time.sleep(0.05)
                t3 = disp.tick()
                self.assertEqual(t3["started"], 1)
                tok = json.loads(disp._attempt_paths("job-bp", "s1", 1)[0].read_text(encoding="utf-8"))
                self.assertEqual(tok["env"]["CARGO_BUILD_JOBS"], "3")
                self.assertEqual(tok["env"]["OMP_NUM_THREADS"], "3")
                self.assertEqual(tok["env"]["TOKIO_WORKER_THREADS"], "3")
                self.assertEqual(tok["env"]["RAYON_NUM_THREADS"], "7")  # explicit override preserved
            finally:
                disp._release_lock()

    def test_end_to_end_dag_timeout_and_msg_notify(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            cfg.queues["testq"] = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            store = LocalStore(cfg)
            store.create_topic("ops")

            # Multi-shard DAG: s1 succeeds -> s2 succeeds -> notifies Alice in topic 'ops'
            manifest, _ = validate_manifest(
                {
                    "version": 2,
                    "workspace": str(ws),
                    "shards": [
                        {"after": [], "id": "s1", "kind": "task", "cmd": [sys.executable, "-c", "print('step1 ok')"], "cores": 1},
                        {
                            "id": "s2",
                            "kind": "task",
                            "after": ["s1"],
                            "cmd": [sys.executable, "-c", "print('step2 ok')"],
                            "cores": 1,
                        },
                    ],
                },
                queue_cfg=cfg.queues["testq"],
            )
            store.submit_job(
                job_id="job-dag-1",
                queue_name="testq",
                who="Alice",
                team="default",
                prio="medium",
                label="dag-test",
                manifest=manifest,
                notify_to="Alice",
                notify_topic="ops",
                notify_on="terminal",
            )

            # Second job: shard times out cleanly with exit 124 and triggers always=True cleanup shard
            m_to, _ = validate_manifest(
                {
                    "version": 2,
                    "workspace": str(ws),
                    "shards": [
                        {
                            "after": [],
                            "id": "hang",
                            "kind": "task",
                            "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
                            "cores": 1,
                            "timeout_s": 0.6,
                        },
                        {
                            "id": "cleanup",
                            "kind": "task",
                            "after": ["hang"],
                            "always": True,
                            "cmd": [sys.executable, "-c", "print('cleaned up')"],
                            "cores": 1,
                        },
                    ],
                },
                queue_cfg=cfg.queues["testq"],
            )
            store.submit_job(
                job_id="job-to-1",
                queue_name="testq",
                who="Alice",
                team="default",
                prio="medium",
                label="timeout-test",
                manifest=m_to,
            )

            disp = Dispatcher(store, cfg, queue_name="testq")
            disp._acquire_lock()
            try:
                import time

                for _ in range(40):
                    disp.tick()
                    j1 = store.get_job("job-dag-1")
                    j2 = store.get_job("job-to-1")
                    if j1["state"] == "done" and j2["state"] == "failed":
                        break
                    time.sleep(0.25)
            finally:
                disp._release_lock()

            j1 = store.get_job("job-dag-1")
            j2 = store.get_job("job-to-1")
            self.assertEqual(j1["state"], "done")
            self.assertEqual(j2["state"], "failed")
            sh_by = {s["shard_id"]: s for s in j2["shards"]}
            self.assertEqual(sh_by["hang"]["exit_code"], TIMEOUT_EXIT)
            self.assertEqual(sh_by["cleanup"]["state"], "done")

            # Verify automatic mailbox notification arrived for Alice!
            inbox = store.check_inbox(agent="Alice", topics=["ops"])
            self.assertEqual(len(inbox["messages"]), 1)
            self.assertEqual(inbox["messages"][0]["job_id"], "job-dag-1")

            # Verify shard_history recorded runs
            hist = store.load_shard_history(queue_name="testq")
            self.assertGreaterEqual(len(hist), 3)


    def test_a_cancel_before_the_runner_records_its_command_waits_for_it(self) -> None:
        # Until its runner records the command's process group in the claim, a launched shard
        # has nothing the dispatcher can stop: the runner starts the command right after. A
        # cancel then waits for the claim instead of marking the shard cancelled and leaving
        # its command to run.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "ws"
            ws.mkdir()
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0)
            cfg.queues["testq"] = qcfg
            store = LocalStore(cfg)
            m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [
                {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"], "cores": 1}]},
                queue_cfg=qcfg)
            store.submit_job(job_id="job-c", queue_name="testq", who="Alice", team="default", prio="medium",
                             label="c", manifest=m)
            ample = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 0.0, 0.0, 0.0, "normal", "b1", False)
            disp = Dispatcher(store, cfg, queue_name="testq")
            disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: ample)  # type: ignore[assignment]
            slow = root / "slow-runner"  # a runner that has not recorded its command yet
            slow.write_text("#!/bin/sh\nexec sleep 30\n")
            slow.chmod(0o755)
            command: subprocess.Popen[bytes] | None = None
            disp._acquire_lock()
            try:
                with mock.patch.object(dispatcher_mod.sys, "executable", str(slow)):
                    disp.tick()
                self.assertEqual(store.get_job("job-c")["shards"][0]["state"], "running")
                store.request_cancel("job-c")
                disp.tick()
                self.assertEqual(store.get_job("job-c")["shards"][0]["state"], "running")  # nothing to stop yet
                # The runner starts the command and records it, as `run_attempt` does.
                command = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
                claim_p = disp._attempt_paths("job-c", "s", 1)[1]
                claim_p.write_text(json.dumps({"child_pid": command.pid, "pgid": command.pid}), encoding="utf-8")
                disp.tick()
                self.assertEqual(store.get_job("job-c")["shards"][0]["state"], "cancelled")
                self.assertIsNotNone(command.wait(timeout=10))  # stopped by the cancel
            finally:
                if command is not None and command.poll() is None:
                    command.kill()
                    command.wait()
                for p in list(disp._runner_procs):
                    p.kill()
                    p.wait()
                disp._reap_runners()
                disp._release_lock()
                store.close()

if __name__ == "__main__":
    unittest.main()
