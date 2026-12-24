# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.machine_names import MachineNames
from dasteam.config import QueueConfig, exclusion_text, load_config
from dasteam.queue import cli as queue_cli
from dasteam.queue.calibration import CAL_MIN_RUNS
from dasteam.queue.eventlog import QueueOutcomeLog
from dasteam.queue.model_weights import Dims, write_weights
from dasteam.queue.predictor import DefaultPredictor, PredictorSwitch, ShardQuery, ShardNeed, weights_path
from dasteam.queue.scheduler import Accounts, History, RunningShardView, plan
from dasteam.store.db import LocalStore
from cluster import COMMIT, COORDINATOR, worker_view

NOW = 1_000_000.0


def _row(key: str, family: str, anon: float, mean: float | None, wall: float, cores: float) -> dict:
    return {"key_exact": key, "key_family": family, "anon_gib": anon, "mean_gib": mean,
            "mean_cores": cores, "wall_s": wall, "exit_code": 0}


def _history() -> History:
    rows = [_row("p|build", "p|cargo", a, m, w, 6.0) for a, m, w in
            [(10.0, 4.0, 300.0), (12.0, 5.0, 320.0), (11.0, 4.5, 280.0)]]
    rows += [_row("p|test", "p|cargo", a, None, w, 2.0) for a, w in [(3.0, 60.0), (3.5, 70.0), (2.5, 50.0)]]
    rows += [_row("p|lint", "p|lint", 1.0, 0.5, 20.0, 1.0)]
    return History(rows)


def _job(jid: str, key: str, family: str, *, prio: str = "medium", cores: int = 4, age: float = 10.0,
         writes: list[str] | None = None, mem_gib: float | None = None) -> dict:
    spec = {"id": "s1", "cores": cores, "expected_s": 120.0, "writes": writes or [], "pools": {},
            "key_exact": key, "key_family": family}
    if mem_gib is not None:
        spec["mem_gib"] = mem_gib
    return {"id": jid, "who": jid, "team": "default", "prio": prio, "state": "queued",
            "created_at": NOW - age, "cancel_requested": False, "cancel_shards": [],
            "manifest": {"source": COMMIT, "shards": [spec]},
            "shards": [{"shard_id": "s1", "state": "ready", "ready_at": NOW - age}]}


def _scenario_decisions(cfg: QueueConfig) -> tuple[list[str], dict[str, str], tuple[str, str] | None]:
    """A fixed scenario: a 16-core host with 40 GiB headroom, one build running, five ready shards
    competing for CPU, memory and a write set. Returns plan()'s starts, waits and aged hold."""
    running = [RunningShardView(job_id="r1", shard_id="s1", who="bob", team="default", prio="medium",
                                writes=["target"], pools={}, bound_gib=12.0, mem_gib=6.0, counted_cores=6.0,
                                started_at=NOW - 100.0, expected_s=300.0, typical_gib=11.0, mean_gib=4.5, worker=COORDINATOR)]
    jobs = [
        _job("build2", "p|build", "p|cargo", cores=6, writes=["target"]),
        _job("test1", "p|test", "p|cargo", cores=2, age=50.0),
        _job("test2", "p|test", "p|cargo", cores=2, age=40.0),
        _job("lint", "p|lint", "p|lint", cores=1, age=400.0),
        _job("big", "p|new", "p|new", cores=8, age=30.0, mem_gib=30.0),
    ]
    pr = plan(jobs=jobs, running=running,
              accounts=Accounts(), history=_history(), cfg=cfg, now=NOW, workers=[worker_view(cfg, COORDINATOR, cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=48.0, running=running)])
    return ([s.job_id for s in pr.starts], {j: why for (j, _), why in sorted(pr.blocked_reasons.items())},
            pr.aged_hold_for)


class TestPredictorSwitch(unittest.TestCase):
    def test_config_switch_defaults_to_default_and_accepts_model_only(self) -> None:
        self.assertEqual(QueueConfig().predictor, "default")
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[queues.qm]\npredictor = "model"\n[queues.qd]\ncores = 1\n')
            cfg = load_config(home=home, allow_unsafe_fs=True)
            self.assertEqual(cfg.queue_config("qm").predictor, "model")
            self.assertEqual(cfg.queue_config("qd").predictor, "default")
            self.assertEqual(cfg.queue_config("unnamed").predictor, "default")
            self.assertFalse(cfg.queue_config("qm").predictor_per_machine)
            self.assertEqual(cfg.queue_config("qm").train_exclude, {})
            (home / "config.toml").write_text('[queues.qm]\npredictor_per_machine = true\n'
                                              'train_exclude = { moderato = "before 2026-12-13T01:03:22-08:00", mac2 = "all" }\n')
            qm = load_config(home=home, allow_unsafe_fs=True).queue_config("qm")
            self.assertTrue(qm.predictor_per_machine)
            self.assertEqual(qm.train_exclude, {"moderato": 1797152602.0, "mac2": None})
            self.assertEqual(exclusion_text(qm.train_exclude), "mac2 all, moderato before 2026-12-13T09:03:22Z")
            for bad in ('"since 2026-12-13T01:03:22-08:00"', '"before 2026-12-13T01:03:22"', '["moderato"]'):
                (home / "config.toml").write_text(f'[queues.qm]\ntrain_exclude = {{ moderato = {bad} }}\n')
                with self.assertRaisesRegex(ValueError, "train_exclude takes"):
                    load_config(home=home, allow_unsafe_fs=True)
            (home / "config.toml").write_text('[queues.qm]\npredictor = "learned"\n')
            with self.assertRaisesRegex(ValueError, "predictor must be one of default, model"):
                load_config(home=home, allow_unsafe_fs=True)

    def test_train_half_life_setting(self) -> None:
        self.assertEqual(QueueConfig().train_half_life_h, 0.0)  # chosen on the history by `queue train-eval`
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[queues.qm]\ntrain_half_life_h = 6\n[queues.qn]\ntrain_half_life_h = 0\n')
            cfg = load_config(home=home, allow_unsafe_fs=True)
            self.assertEqual(cfg.queue_config("qm").train_half_life_h, 6.0)
            self.assertEqual(cfg.queue_config("qn").train_half_life_h, 0.0)  # no fading
            for bad in ("-1", "nan", "inf"):
                (home / "config.toml").write_text(f'[queues.qm]\ntrain_half_life_h = {bad}\n')
                with self.assertRaisesRegex(ValueError, "train_half_life_h must be"):
                    load_config(home=home, allow_unsafe_fs=True)

    def test_train_replay_setting(self) -> None:
        self.assertEqual(QueueConfig().train_replay, 4)
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[queues.qm]\ntrain_replay = 0\n')
            self.assertEqual(load_config(home=home, allow_unsafe_fs=True).queue_config("qm").train_replay, 0)
            (home / "config.toml").write_text('[queues.qm]\ntrain_replay = -1\n')
            with self.assertRaisesRegex(ValueError, "train_replay must be"):
                load_config(home=home, allow_unsafe_fs=True)

    def test_plan_decisions_are_todays_whatever_the_switch(self) -> None:
        # The decisions main made on this scenario before the predictor existed, but for build2: it
        # waited for another job's writer of its paths (`writes`), which since one write scope per
        # job and host is in another tree; it waits for CPU.
        expected = (["lint", "test1", "test2"], {"big": "mem", "build2": "cpu"}, None)
        self.assertEqual(_scenario_decisions(QueueConfig()), expected)
        self.assertEqual(_scenario_decisions(QueueConfig(predictor="model")), expected)

    def test_default_predictor_answers_with_the_numbers_admission_uses(self) -> None:
        hist = _history()
        build = {"key_exact": "p|build", "key_family": "p|cargo", "expected_s": 120.0, "cores": 4}
        test = {"key_exact": "p|test", "key_family": "p|cargo", "expected_s": 120.0, "cores": 2,
                "timeout_s": 100.0}
        new = {"key_exact": "p|new", "key_family": "p|new", "expected_s": 90.0, "cores": 3, "mem_gib": 5.0}
        needs = DefaultPredictor(hist).need(
            [ShardQuery(build, ("cargo", "build"), 0.0), ShardQuery(build, (), 400.0),
             ShardQuery(test, (), 80.0), ShardQuery(new)], "mac1")
        typ, bound, _ = hist.shard_mem_profile_gib(build)
        self.assertEqual((typ, bound), (11.0, 15.0))
        # the measured mean is the level, the reservation the high level; the peak: typical peak and reservation
        self.assertEqual(needs[0], ShardNeed(4.5, 15.0, 6.0, 6.0, 300.0, 300.0, 11.0, 15.0))
        # past its expected time: as long again as it has run so far
        self.assertEqual(needs[1].remaining_s, 400.0)
        # never past its timeout (and at least 5 s)
        self.assertEqual(needs[2].remaining_s, 20.0)
        # without history: the declaration, its typical peak the level
        self.assertEqual(needs[3], ShardNeed(5.0, 5.0, 3.0, 3.0, 90.0, 90.0, 5.0, 5.0))

    def test_switch_gives_the_default_and_logs_a_fallback_once(self) -> None:
        logged: list[str] = []
        hist = _history()
        sw = PredictorSwitch(QueueConfig(name="qm"), weights_path(Path("/nonexistent"), "qm"), logged.append)
        self.assertIsInstance(sw.predictor(hist, NOW), DefaultPredictor)
        self.assertEqual((logged, sw.status(NOW)), ([], "default"))
        sw = PredictorSwitch(QueueConfig(name="qm", predictor="model"), weights_path(Path("/nonexistent"), "qm"),
                             logged.append)
        for t in range(3):
            self.assertEqual(sw.predictor(hist, NOW + t).name, "default")
        self.assertEqual(len(logged), 1)
        self.assertIn("predictor model: default applies", logged[0])


class TestPredictorCommand(unittest.TestCase):
    def test_queue_predictor_names_the_predictor_in_force(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[queues.qm]\npredictor = "model"\n')
            for queue, want in (("qd", "default"), ("qm", "model: default applies (weights absent: ")):
                out = io.StringIO()
                with redirect_stdout(out):
                    rc = queue_cli.run_cli(["--home", td, "--queue", queue, "predictor", "--json"])
                self.assertEqual(rc, 0)
                got = json.loads(out.getvalue())
                self.assertTrue(got["predictor"].startswith(want), got)
                self.assertEqual(got["running"], [])

    def test_running_shards_are_asked_together_per_machine(self) -> None:
        asked: list[tuple[str, list[ShardQuery]]] = []

        class Recorder:
            name = "recorder"

            def need(self, shards: list[ShardQuery], machine: str) -> list[ShardNeed]:
                asked.append((machine, list(shards)))
                return [ShardNeed(1.0, 2.0, 1.0, 1.0, 10.0, 20.0, 3.0, 4.0) for _ in shards]

        def job(jid: str, hosts: list[str | None]) -> dict:
            return {"id": jid, "manifest": {"source": COMMIT, "shards": [
                        {"id": f"s{i}", "cmd": ["bash", "-c", f"cargo test -p {jid}"], "key_exact": "k",
                         "key_family": "k"} for i in range(len(hosts))]},
                    "shards": [{"shard_id": f"s{i}", "state": "running", "started_at": NOW - 30.0,
                                "attempt_host": h} for i, h in enumerate(hosts)]
                    + [{"shard_id": "s9", "state": "ready"}]}

        rows = queue_cli._running_needs([job("a", [None, "worker:moderato"]), job("b", [None])], Recorder(), NOW,
                                        MachineNames(coordinators={"q": "mac1"}), "q")
        self.assertEqual([(m, len(qs)) for m, qs in asked], [("mac1", 2), ("moderato", 1)])
        self.assertEqual(asked[0][1][0].tokens, ("legacy:cargo", "legacy:test", "legacy:-p", "legacy:a"))
        self.assertEqual(asked[0][1][0].elapsed_s, 30.0)
        self.assertEqual([(r["job"], r["shard"], r["machine"]) for r in rows],
                         [("a", "s0", "mac1"), ("b", "s0", "mac1"), ("a", "s1", "moderato")])

    def _write_outcomes(self, home: Path, queue: str, count: int) -> None:
        log = QueueOutcomeLog(home / "logs", queue)
        p = [1.0] * 8
        for i in range(count):
            log.line(NOW - 300.0 + i, job="j", shard=f"s{i}", attempt=1, machine="m", state="done", steps=100,
                     actual=[0.5, 1.0, 1.0, 10.0], model=p, raw=p, default=p)

    def test_queue_predictor_reports_uncalibrated_and_planning_states(self) -> None:
        dims = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[queues.qm]\npredictor = "model"\n')
            write_weights(weights_path(home, "qm"), dims, [0.0] * dims.param_count, written_at=NOW - 5.0, steps=100)
            self._write_outcomes(home, "qm", 12)

            def run(*extra: str) -> str:
                out = io.StringIO()
                with mock.patch("dasteam.queue.cli.now_ts", return_value=NOW), redirect_stdout(out):
                    self.assertEqual(queue_cli.run_cli(["--home", td, "--queue", "qm", "predictor", *extra]), 0)
                return out.getvalue()

            uncal_text = run()
            self.assertIn(f"default applies (uncalibrated: 12 of {CAL_MIN_RUNS} runs)", uncal_text.splitlines()[0])
            self.assertIn("Model: NOT READY.", uncal_text)
            self.assertIn(f"uncalibrated: 12 of {CAL_MIN_RUNS} runs", uncal_text)
            uncal_json = json.loads(run("--json"))
            self.assertTrue(uncal_json["local"])
            self.assertEqual(uncal_json["model"]["predictor"], "default")
            self.assertEqual(uncal_json["model"]["reason"], f"uncalibrated: 12 of {CAL_MIN_RUNS} runs")
            self.assertEqual(uncal_json["panel"]["state"], "not-ready")

            # Once calibrated (CAL_MIN_RUNS scored runs in the window), the model plans.
            self._write_outcomes(home, "qm", CAL_MIN_RUNS - 12)
            cal_text = run()
            self.assertTrue(cal_text.splitlines()[0].endswith("; planning"), cal_text.splitlines()[0])
            self.assertNotIn("uncalibrated", cal_text)
            self.assertIn("Model: ACTIVE. The model decides memory and time estimates.", cal_text)
            cal_json = json.loads(run("--json"))
            self.assertEqual(cal_json["model"]["predictor"], "model")
            self.assertEqual(cal_json["model"]["memory_predictor"], "model")
            self.assertNotIn("reason", cal_json["model"])
            self.assertEqual(cal_json["panel"]["state"], "active")

    def test_queue_predictor_active_reflects_memory_predictor_history(self) -> None:
        dims = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[queues.qm]\npredictor = "model"\nmemory_predictor = "history"\n')
            write_weights(weights_path(home, "qm"), dims, [0.0] * dims.param_count, written_at=NOW - 5.0, steps=100)
            self._write_outcomes(home, "qm", CAL_MIN_RUNS)

            def run(*extra: str) -> str:
                out = io.StringIO()
                with mock.patch("dasteam.queue.cli.now_ts", return_value=NOW), redirect_stdout(out):
                    self.assertEqual(queue_cli.run_cli(["--home", td, "--queue", "qm", "predictor", *extra]), 0)
                return out.getvalue()

            text = run()
            self.assertTrue(text.splitlines()[0].endswith("; planning (history memory)"), text.splitlines()[0])
            self.assertIn("Model: ACTIVE. The model decides CPU and time estimates; history decides memory.", text)
            self.assertNotIn("The model decides memory and time estimates.", text)
            got = json.loads(run("--json"))
            self.assertEqual(got["model"]["predictor"], "model")
            self.assertEqual(got["model"]["memory_predictor"], "history")
            self.assertEqual(got["panel"]["state"], "active")
            self.assertEqual(got["panel"]["sentence"],
                             "The model decides CPU and time estimates; history decides memory.")
            self.assertIn(["memory predictor", "history"], got["panel"]["details"])

            # Remote summary line also names history memory when active.
            self.assertEqual(
                queue_cli._tick_model_line(
                    {"setting": "model", "predictor": "model", "memory_predictor": "history", "steps": 5433},
                    "dev2",
                ),
                "last tick on dev2: model planning (history memory, 5,433 steps)",
            )

    def test_queue_predictor_warns_when_dispatcher_runs_on_another_host(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                store.set_queue_meta("qm", "last_tick", {
                    "t": NOW,
                    "model": {"setting": "model", "per_machine": False, "predictor": "default",
                              "steps": 100, "written_at": NOW - 5.0,
                              "reason": f"uncalibrated: 12 of {CAL_MIN_RUNS} runs"},
                })
            finally:
                store.close()

            def run(*extra: str) -> str:
                out = io.StringIO()
                with (mock.patch("dasteam.queue.cli.host_name", return_value="mac1"),
                      mock.patch.object(LocalStore, "lock_holders",
                                        return_value={"dispatcher-qm.lock": {"host": "dev2", "pid": 42}}),
                      redirect_stdout(out)):
                    self.assertEqual(queue_cli.run_cli(["--home", td, "--queue", "qm", "predictor", *extra]), 0)
                return out.getvalue()

            text = run()
            self.assertNotIn("predictor default", text)
            self.assertIn("dev2", text)
            self.assertIn("not reading", text)
            self.assertIn(f"last tick on dev2: model configured, default planning (uncalibrated: 12 of {CAL_MIN_RUNS} runs)", text)
            got = json.loads(run("--json"))
            self.assertFalse(got["local"])
            self.assertEqual(got["dispatcher_host"], "dev2")
            self.assertIn("dev2", got["notice"])
            self.assertEqual(got["model"]["reason"], f"uncalibrated: 12 of {CAL_MIN_RUNS} runs")

            # When the lock holder is this host, local files are read with no notice.
            out = io.StringIO()
            with (mock.patch("dasteam.queue.cli.host_name", return_value="mac1"),
                  mock.patch.object(LocalStore, "lock_holders",
                                    return_value={"dispatcher-qm.lock": {"host": "mac1", "pid": 42}}),
                  redirect_stdout(out)):
                self.assertEqual(queue_cli.run_cli(["--home", td, "--queue", "qm", "predictor", "--json"]), 0)
            local_got = json.loads(out.getvalue())
            self.assertTrue(local_got["local"])
            self.assertNotIn("notice", local_got)
            self.assertEqual(local_got["predictor"], "default")


if __name__ == "__main__":
    unittest.main()
