# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The two estimates of a build, the record that chooses between them, its timeout, and the limit of
any estimate (docs/prediction.md, "Two estimates for a build"; docs/queue.md, "A build's timeout").

The numbers are those of `verex-ir-lib`: 1.1 s with 1.0 core where its outputs are there, 246 s with
4.6 cores where it must build."""

from __future__ import annotations

import contextlib
import io
import json
import math
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from cluster import COORDINATOR, Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.machine_names import MachineNames
from dasteam.queue import build_estimates, speed
from dasteam.queue import cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.estimator import Estimator
from dasteam.queue.scheduler import MEMORY_KILL_EXIT, TIMEOUT_EXIT, CandidateShard, History, PlanEstimate
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from test_git_source import _repo

os.environ["DASTEAM_CGROUP"] = "off"  # no dispatcher here may move the test process into a real cgroup

NOW = 1_800_000_000.0
KEY, FAMILY = "verex-ir|lake build VerexIR", "verex-ir|lake:build"
SPEC: dict[str, Any] = {"id": "lib", "kind": "build", "key_exact": KEY, "key_family": FAMILY, "cores": 6, "expected_s": 60.0,
                        "timeout_s": 300.0, "build_inputs": "trees-1"}
MODEL = PlanEstimate(typical_gib=3.0, bound_gib=5.0, mean_gib=2.0, cores=9.0, expected_s=1.4, src="model")


def run(wall_s: float, cores: float, *, key: str = KEY, **more: Any) -> dict[str, Any]:
    return {"key_exact": key, "key_family": FAMILY, "anon_gib": 1.0, "mean_cores": cores, "wall_s": wall_s,
            "exit_code": 0, "cpu_contended": 0, **more}


def rows(*runs: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"id": i, "recorded_at": NOW - 5000 + i, **r} for i, r in enumerate(runs)]


def built(worker: str, inputs: str, **more: Any) -> dict[str, Any]:
    """A real build of `inputs` on `worker`."""
    return run(246.0, 4.6, worker=worker, build_inputs=inputs, outputs_there=0, **more)


NOOP, WORK = run(1.1, 1.0), run(246.0, 4.6)


def candidate(spec: dict[str, Any], sid: str = "lib") -> CandidateShard:
    return CandidateShard(job_id="j", shard_id=sid, who="w", team="t", prio="medium", spec=spec, ready_at=0.0,
                          bound_gib=0.0, need_cores=0.0, expected_s=0.0)


def planned(history: History, worker: str | None, spec: dict[str, Any] = SPEC) -> tuple[Any, ...]:
    est = MODEL.of_build(history, spec, worker)
    return round(est.expected_s, 1), round(est.cores, 1), est.outputs_there, est.build_runs


class TestFigures(unittest.TestCase):
    def test_the_record_chooses_between_the_two(self) -> None:
        # Two no-ops for each real build, as in its history.
        history = History(rows(*[NOOP, WORK, NOOP] * 12, built("adagio", "trees-1")))
        self.assertEqual(planned(history, "adagio"), (1.1, 1.0, True, "no-op"))
        # Its first run on another host, and other inputs on the same one.
        self.assertEqual(planned(history, "alo-dev2"), (246.0, 4.6, False, "work"))
        self.assertEqual(planned(history, "adagio", {**SPEC, "build_inputs": "trees-2"}), (246.0, 4.6, False, "work"))
        # Its memory is the predictor's.
        est = MODEL.of_build(history, SPEC, "adagio")
        self.assertEqual((est.typical_gib, est.bound_gib, est.mean_gib, est.src), (3.0, 5.0, 2.0, "model"))

    def test_only_a_successful_run_is_a_record_and_it_leaves_with_the_window(self) -> None:
        history = History(rows(built("a", "trees-1", exit_code=1), built("b", "trees-1")))
        self.assertEqual([history.built_on(w, "trees-1") for w in ("a", "b", None)], [False, True, False])
        self.assertTrue(history.advance([{"id": 9, "recorded_at": NOW, **built("a", "trees-1")}], NOW - 1000))
        self.assertEqual([history.built_on(w, "trees-1") for w in ("a", "b")], [True, False])
        self.assertFalse(history.built_on("a", None))

    def test_old_rows_count_as_must_build(self) -> None:
        # Rows from before the columns: none is a record, all count in the share of runs that worked.
        history = History(rows(*[NOOP] * 9, *[WORK] * 3))
        self.assertEqual(planned(history, "adagio"), (246.0, 4.6, False, "work"))  # 3 of 12
        history = History(rows(*[NOOP] * 10, *[WORK] * 3))
        self.assertEqual(planned(history, "adagio"), (1.1, 1.0, False, "no-op"))  # 3 of 13: under a quarter
        # No-ops with the record say nothing about the runs without it.
        there = {**NOOP, "worker": "b", "build_inputs": "x", "outputs_there": 1}
        history = History(rows(*[there] * 10, *[WORK] * 3))
        self.assertEqual(planned(history, "adagio"), (246.0, 4.6, False, "work"))

    def test_the_family_stands_in_and_too_few_runs_leave_the_predictors(self) -> None:
        other = [run(100.0, 2.0, key="other")] * 3
        self.assertEqual(planned(History(rows(WORK, *other)), "a"), (100.0, 3.2, False, "work"))
        self.assertEqual(planned(History(rows(WORK, WORK)), "a"), (1.4, 9.0, False, None))
        self.assertEqual(planned(History(), "a"), (1.4, 9.0, False, None))
        # With the record but no no-op ever seen: the predictor's, not those of the real builds.
        self.assertEqual(planned(History(rows(*[built("a", "trees-1")] * 3)), "a"), (1.4, 9.0, True, None))

    def test_a_starved_run_does_not_lower_the_cores(self) -> None:
        starved = run(900.0, 0.5, cpu_contended=1)
        self.assertEqual(planned(History(rows(*[WORK] * 3, starved)), "a")[1], 4.6)
        self.assertEqual(planned(History(rows(*[starved] * 3)), "a")[1], 1.0)

    def test_a_pack_or_fetch_row_is_no_build(self) -> None:
        fetch = {**SPEC, "archive": "fetch"}
        self.assertFalse(build_estimates.is_build(fetch))
        self.assertIsNone(build_estimates.inputs_of(fetch))
        self.assertFalse(build_estimates.is_build({**SPEC, "kind": "task"}))

    def test_the_start_event_keeps_the_record(self) -> None:
        est = MODEL.of_build(History(rows(*[WORK] * 3)), SPEC, "a")
        self.assertEqual(PlanEstimate.from_event(est.to_event()), est)
        self.assertNotIn("outputs_there", MODEL.to_event())

    def test_the_runs_are_read_once_per_change(self) -> None:
        history = History(rows(*[NOOP, WORK] * 10))
        with mock.patch("dasteam.queue.scheduler.build_runs", side_effect=build_estimates.build_runs) as read:
            for worker in ("a", "b", "c"):
                planned(history, worker)
                history.build_p90_s(SPEC)
        self.assertEqual(read.call_count, 2)  # the command's and the family's


class _Store(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(os.path.realpath(tmp.name))
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.qcfg = self.cfg.queues["default"] = QueueConfig(name="default")
        self.store = LocalStore(self.cfg)
        self.addCleanup(lambda: self.store.close())


class TestLimit(_Store):
    """No estimate is longer than a run may last."""

    def test_an_estimate_above_the_limit_is_cut_and_logged_once(self) -> None:
        est = Estimator(self.cfg, self.qcfg, "default", MachineNames())
        self.addCleanup(est.close)
        est.prepare(History(), NOW, {("j", "t"): 1}, {})
        limit = self.qcfg.max_shard_s * speed.FACTOR_MAX
        spec = {**SPEC, "kind": "task"}
        for value, logged in ((2.5e9, 2.5e9), (math.inf, None), (math.nan, None)):
            with self.subTest(value=value):
                est._plan = lambda c, w, v=value: PlanEstimate(1.0, 1.0, None, 1.0, v, src="model")
                for worker in ("a", "b"):
                    self.assertEqual(est.estimate(candidate(spec, "t"), worker).expected_s, limit)
                self.assertEqual(est.take_clamped(), [{"job": "j", "shard": "t", "worker": "a", "src": "model",
                                                       "expected_s": logged, "limit_s": limit}])
                self.assertEqual(est.take_clamped(), [])
                est.prepare(History(), NOW, {("j", "t"): 2}, {})  # another attempt: logged again
                est.prepare(History(), NOW, {("j", "t"): 1}, {})
        est._plan = lambda c, w: PlanEstimate(1.0, 1.0, None, 1.0, limit, src="model")
        self.assertEqual(est.estimate(candidate(spec, "t"), "a").expected_s, limit)
        self.assertEqual(est.take_clamped(), [])

    def test_a_build_gets_its_figures_whatever_the_predictor_says(self) -> None:
        est = Estimator(self.cfg, self.qcfg, "default", MachineNames())
        self.addCleanup(est.close)
        est.prepare(History(rows(*[NOOP, WORK] * 5, built("a", "trees-1"))), NOW, {("j", "lib"): 1}, {})
        got = [est.estimate(candidate(SPEC), w) for w in ("a", "b")]
        self.assertEqual([(e.expected_s, round(e.cores, 1)) for e in got], [(1.1, 1.0), (246.0, 4.6)])


class TestTimeout(_Store):
    def setUp(self) -> None:
        super().setUp()
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default")

    def timeout(self, runs: list[dict[str, Any]], *args: Any, **spec: Any) -> speed.AttemptTimeout:
        self.disp._history = History(rows(*runs))
        return self.disp._attempt_timeout({**SPEC, **spec}, "adagio", *args)

    def shown(self, t: speed.AttemptTimeout) -> str:
        return queue_cli._timeout_words({"state": "running", "attempt_timeout": t.to_record()})

    def test_raised_to_twice_the_p90_and_shown(self) -> None:
        runs = [run(float(w), 4.0) for w in range(100, 300, 10)]  # 20 runs, their p90 280 s
        self.disp._speeds = speed.SpeedTable({"ref": {"bench_s": 0.2, "at": 1.0}, "adagio": {"bench_s": 0.32, "at": 1.0}})
        self.qcfg.timeout_reference = self.disp.qcfg.timeout_reference = "ref"
        t = self.timeout([NOOP] * 30 + runs)
        self.assertEqual((t.base_s, t.declared_s, t.effective_s), (560.0, 300.0, 896.0))
        self.assertEqual(speed.AttemptTimeout.from_record(t.to_record()), t)
        self.assertEqual(self.shown(t), "timeout 560 s (declared 300 s, raised for the p90 280 s of 20 builds that did work) "
                                        "x1.60 = 896 s on adagio")
        # Also where the outputs are expected to be there: a wrong record must not kill a real build.
        there = self.timeout([*runs, built("adagio", "trees-1")])
        self.assertGreaterEqual(there.base_s, 560.0)

    def test_never_lowered_and_never_above_the_ceiling(self) -> None:
        t = self.timeout([run(100.0, 4.0)] * 20)
        self.assertEqual((t.base_s, t.p90_s, self.shown(t)), (300.0, None, ""))
        self.assertEqual(self.timeout([run(1500.0, 4.0)] * 20).base_s, 1800.0)
        self.assertIsNone(self.timeout([run(1500.0, 4.0)] * 20, timeout_s=None).p90_s)  # undeclared: the ceiling already

    def test_only_for_builds_with_three_runs_that_worked(self) -> None:
        self.assertEqual(self.timeout([WORK] * 20, kind="task").base_s, 300.0)
        self.assertEqual(self.timeout([WORK] * 2 + [NOOP] * 20).base_s, 300.0)
        self.assertEqual(self.timeout([WORK] * 3).base_s, 492.0)

    def test_a_timed_out_run_is_a_lower_bound_and_another_failure_none(self) -> None:
        late = run(480.0, 3.9, exit_code=TIMEOUT_EXIT)
        self.assertEqual(self.timeout([WORK, WORK, late]).base_s, 960.0)
        self.assertEqual(self.timeout([WORK, WORK, WORK, {**late, "exit_code": 1}, {**late, "exit_code": MEMORY_KILL_EXIT}]).base_s, 492.0)
        self.assertEqual(self.timeout([WORK, WORK, run(480.0, 0.01, exit_code=TIMEOUT_EXIT)]).base_s, 300.0)  # it hung

    def test_a_no_op_estimate_does_not_take_the_stretch_of_a_cpu_limit(self) -> None:
        # 4.6 cores measured, declared 2, limit 2 x 1.0: estimated at one core, it still gets the time of 4.6.
        self.assertAlmostEqual(self.timeout([WORK] * 3, 1.0, 1.0, cores=2).cpu_stretch, 2.3, places=3)
        self.assertEqual(self.timeout([WORK] * 3, 1.0, 1.0, cores=2, kind="task").cpu_stretch, 1.0)


class TestStore(_Store):
    def record(self, **more: Any) -> None:
        self.store.record_shard_history(queue_name="default", key_exact=KEY, key_family=FAMILY, anon_gib=1.0,
                                        mean_cores=4.6, wall_s=246.0, exit_code=0, **more)

    def test_an_old_store_gets_the_columns_and_its_rows_stay(self) -> None:
        self.record()
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        for col in ("worker", "build_inputs", "outputs_there"):
            conn.execute(f"ALTER TABLE shard_history DROP COLUMN {col}")
        conn.execute("PRAGMA user_version = 57")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        self.record(worker="adagio", build_inputs="trees-1", outputs_there=False)
        got = self.store.shard_history_after(queue_name="default", cutoff=0.0)
        self.assertEqual([(r["worker"], r["build_inputs"], r["outputs_there"]) for r in got["rows"]],
                         [(None, None, None), ("adagio", "trees-1", 0)])
        self.assertEqual(got["rewrites"], 0)  # nothing was rewritten
        history = History(got["rows"])
        self.assertTrue(history.built_on("adagio", "trees-1"))
        self.assertFalse(history.built_on(None, None))

    def test_a_run_is_stored_by_one_statement(self) -> None:
        seen: list[str] = []
        connect = self.store._connect

        def traced(**kw: Any) -> sqlite3.Connection:
            conn = connect(**kw)
            conn.set_trace_callback(seen.append)
            return conn

        with mock.patch.object(self.store, "_connect", side_effect=traced):
            self.record(worker="adagio", build_inputs="0123456789abcdef", outputs_there=True)
        self.assertEqual([s.split()[0] for s in seen], ["BEGIN", "INSERT", "COMMIT"], seen)


BUILD = "mkdir -p out && touch out/lib"


class TestSubmitAndRun(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(os.path.realpath(tmp.name))
        self.ws = _repo(self.root / "ws", {"ir/a.lean": "a", "ir/.gitignore": "out/\n", "sl/b.lean": "b",
                                           "sl/.gitignore": "out/\n", "README": "r"})
        self.home, git_root = self.root / "home", self.root / "git"
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            f"[machine]\nremote = \"{git_root}\"\n[queues.default]\ngit_root = \"{git_root}\"\n")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues["default"] = QueueConfig(name="default", mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(git_root))
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        patch = mock.patch.dict(os.environ, env, clear=True)
        patch.start()
        self.addCleanup(patch.stop)

    def submit(self, **ir: Any) -> tuple[str, dict[str, dict[str, Any]]]:
        """A job of the builds `ir` and, after it, `sl`; its id and its shards' specs."""
        def build(name: str, after: list[str], **more: Any) -> dict[str, Any]:
            cwd = self.ws / name
            return {"id": name, "kind": "build", "after": after, "cwd": str(cwd), "cores": 1, "expected_s": 5, "mem_gib": 0.5,
                    "cmd": ["sh", "-c", BUILD], "outputs": [str(cwd / "out")], **more}
        mf = self.root / "job.json"
        mf.write_text(json.dumps({"version": 2, "workspace": str(self.ws),
                                  "shards": [build("ir", [], **ir), build("sl", ["ir"])]}))
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli.run_cli(["--home", str(self.home), "submit", "--who", "Alice", "--no-notify", "--manifest", str(mf)])
        self.assertEqual(rc, 0, err.getvalue())
        jid = out.getvalue().split()[0]
        job = self.store.get_job(jid)
        assert job is not None
        return jid, {s["id"]: s for s in job["manifest"]["shards"]}

    def inputs(self, **ir: Any) -> tuple[str | None, str | None]:
        _, specs = self.submit(**ir)
        return specs["ir"].get("build_inputs"), specs["sl"].get("build_inputs")

    def test_the_inputs_are_the_command_and_the_trees_it_and_its_builds_work_in(self) -> None:
        ir, sl = self.inputs()
        self.assertTrue(ir and sl and ir != sl)
        (self.ws / "README").write_text("another commit, the same inputs")
        self.assertEqual(self.inputs(), (ir, sl))
        (self.ws / "sl" / "b.lean").write_text("b2")
        ir2, sl2 = self.inputs()
        self.assertEqual(ir2, ir)
        self.assertNotEqual(sl2, sl)
        (self.ws / "ir" / "a.lean").write_text("a2")  # `sl` comes after `ir`
        ir3, sl3 = self.inputs()
        self.assertTrue(ir3 not in (ir, ir2) and sl3 not in (sl, sl2))
        self.assertNotEqual(self.inputs(cmd=["sh", "-c", BUILD + " && true"])[0], ir3)

    def test_a_build_with_bound_outputs_has_none(self) -> None:
        ir, sl = self.inputs(bound_outputs=True)
        self.assertIsNone(ir)
        self.assertIsNotNone(sl)

    def test_the_second_run_on_a_host_finds_the_record_of_the_first(self) -> None:
        first, specs = self.submit()
        (self.ws / "README").write_text("another commit, the same inputs")
        with Cluster(self.store, self.cfg, self.root / "hosts") as c:
            self.assertEqual([j["state"] for j in c.run(first)], ["done"])
            second, _ = self.submit()
            self.assertEqual([j["state"] for j in c.run(second)], ["done"])
            there = {(e["job"], e["shard"]): e["est"].get("outputs_there") for e in c.events("start")}
        self.assertEqual(there, {(first, "ir"): False, (first, "sl"): False, (second, "ir"): True, (second, "sl"): True})
        got = [(r["worker"], r["build_inputs"], r["outputs_there"]) for r in self.store.load_shard_history(queue_name="default")]
        want = [(COORDINATOR, specs[s]["build_inputs"], n) for n in (0, 1) for s in ("ir", "sl")]
        self.assertEqual(got, want)


if __name__ == "__main__":
    sys.exit(unittest.main())
