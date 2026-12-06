"""Tests for queue: Job Manifest, queue.toml, 4-stage scheduler core, and live Dispatcher+Runner."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from types import SimpleNamespace

from dasteam.config import QueueConfig, load_config
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.graph import QueueGraph
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import cli as queue_cli
from dasteam.queue.manifest import single_shard_manifest, validate_manifest
from dasteam.queue.scheduler import (
    MEMORY_KILL_EXIT,
    TIMEOUT_EXIT,
    Accounts,
    History,
    RunningShardView,
    extract_error_lines,
    pick_memory_victim,
    plan,
    shard_mem_cap_gib,
)
from dasteam.store.db import LocalStore
from dasteam.util import StoreBusy, UsageError, now_ts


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
            "shards": [{"id": "slow", "cmd": ["true"], "expected_s": 400}],
        }
        with self.assertRaises(UsageError):
            validate_manifest(long_m, check_paths=True)

        # mem_cap_gib above queue ceiling rejected
        big_cap = {
            "version": 2,
            "workspace": str(self.ws),
            "shards": [{"id": "hog", "cmd": ["true"], "mem_cap_gib": 52.0}],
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
cmd = ["{sys.executable}", "${{SAMPLE_ROOT}}/gen.py"]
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
        # A shard far past its estimate writes /a; the oldest waiting shard needs /a too.
        running = [
            RunningShardView(
                job_id="r1", shard_id="s1", who="bob", team="default", prio="medium",
                writes=["/a"], pools={}, bound_gib=2.0, mem_gib=2.0, counted_cores=1.0,
                started_at=now - 1800, expected_s=60.0,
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
                    {"id": "s", "kind": "task", "cmd": [sys.executable, "-c", "pass"], "cores": 1}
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
            finally:
                disp._release_lock()
            self.assertEqual((tick["started"], tick["mem_room_gib"], tick["mem_slab_gib"]), (0, 0.5, 32.0))
            self.assertEqual(store.get_job("job-slab")["shards"][0]["blocked_why"], "mem")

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
                    {"id": "s", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(30)"],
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
                    if tick["started"] == 0 and tick["running_shards"] == 1:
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
                        {"id": "s1", "kind": "task", "cmd": [sys.executable, "-c", "print('step1 ok')"], "cores": 1},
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


if __name__ == "__main__":
    unittest.main()
