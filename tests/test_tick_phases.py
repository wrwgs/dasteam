# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The tick's phases, each called alone on a tick's state (`TickState`): the inputs, reconcile (and
in it each state of a running shard: receipt, cancel, live, starting, lost), memory pressure, plan
and start, publish commands, and the summaries."""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

from dasteam.config import QueueConfig, load_config
from dasteam.queue import scheduler
from dasteam.queue.cli import _format_job_brief
from dasteam.queue.dispatcher import (GIVEN_UP_KEEP_S, LOST_STALE_S, LOST_UNSEEN_MAX, LOST_UNSEEN_S, Dispatcher, TickState, _JobRec,
                                      _ShardRec)
from dasteam.queue.scheduler import Accounts, History, PlanEstimate, PlanResult, RunningShardView, shard_specs
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore
from dasteam.util import now_ts
from test_host_waits import WS, _spec

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

EST = PlanEstimate(typical_gib=1.0, bound_gib=2.0, mean_gib=None, cores=2.0, expected_s=60.0)


class _Phases(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        self.cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="q")
        self.now = now_ts()

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def state(self, **kw: Any) -> TickState:
        args: dict[str, Any] = dict(
            now=self.now, drain=False, history=History(), accounts=Accounts(), hold_allow=None, jobs=[],
            worker_states={}, online_workers={}, prev_cmds={}, next_runs={}, next_kills={}, next_acks={},
            tree_jobs={})
        args.update(kw)
        return TickState(**args)

    def events(self, ev: str) -> list[dict[str, Any]]:
        path = self.disp.events.path
        if not path.exists():
            return []
        return [r for r in map(json.loads, path.read_text().splitlines()) if r["ev"] == ev]

    def submit(self, spec: dict[str, Any]) -> dict[str, Any]:
        job = self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium",
                                    manifest={"workspace": WS, "shards": [spec]})
        got = self.store.get_job(job["id"])
        assert got is not None
        return got

    def running(self, job: dict[str, Any], *, tok: str = "tok1", idempotent: bool = False, **kw: Any,
                ) -> tuple[_JobRec, _ShardRec]:
        """The job's first shard as reconcile sees it while it runs on worker w1."""
        spec = {**shard_specs(job)["a"], "idempotent": idempotent}
        sh = job["shards"][0]
        sh.update(state="running", attempts=1, attempt_host="remote:w1", attempt_token=tok, started_at=self.now - 30.0)
        jr = _JobRec(job=job, spec_by_id={"a": spec}, rows_by_id={"a": sh}, cancel_all=False, cancel_shards=set(),
                     shard_updates=[], tree_unusable=None, run_hosts={}, build_updates=[])
        args: dict[str, Any] = dict(
            sh=sh, sid="a", spec=spec, key=(job["id"], "a"), att_n=1, est=EST, typical_gib=1.0, bound_gib=2.0,
            mean_gib=None, cap_gib=4.0, wname="w1", tok=tok, wstate={}, w_online=True, w_receipts={}, w_units={},
            started_at=self.now - 30.0, u=None, prev_run_spec=None, elapsed=30.0)
        args.update(kw)
        return jr, _ShardRec(**args)


class TestInputs(_Phases):
    def test_the_workers_the_hold_and_the_kills_carried_over(self) -> None:
        self.store.set_queue_meta("q", worker_state_key("w1"), {"units": {"k1": {}}, "seen_cmd_t": 5.0})
        self.store.set_queue_meta("q", worker_cmd_key("w1"), {"t": 9.0, "kill": ["k1", "k2"]})
        self.store.set_queue_meta("q", "hold", {"active": True, "allow": ["j"]})
        st = self.disp._tick_inputs(True)
        self.assertTrue(st.drain)
        self.assertEqual(st.hold_allow, {"j"})
        self.assertEqual(set(st.online_workers), {"w1"})
        self.assertEqual(st.next_kills, {"w1": {"k1", "k2"}})  # not seen yet: both stay
        self.assertEqual(st.tree_jobs, {"w1": set()})
        self.assertEqual(st.jobs, [])


class TestReconcile(_Phases):
    def test_orphaned_receipts_are_acknowledged_and_orphaned_units_killed(self) -> None:
        job = self.submit(_spec("a"))
        jr, sr = self.running(job)
        st = self.state(worker_states={"w1": {"receipts": {"r1": {}, "tok1": {}}, "units": {"u1": {}, "tok1": {}}}},
                        online_workers={"w1": {}})
        st.remote_kill_targets[sr.key] = ("w1", "tok1", job, sr.spec)  # a shard reconcile kept
        self.disp._reconcile(st)
        self.assertEqual(st.next_acks, {"w1": {"r1"}})
        self.assertEqual(st.next_kills, {"w1": {"u1"}})

    def test_a_receipt_ends_the_shard(self) -> None:
        job = self.submit(_spec("a"))
        rec = {"exit_code": 0, "wall_s": 10.0, "peak_gib": 1.0, "cpu_s": 5.0}
        jr, sr = self.running(job, w_receipts={"tok1": rec})
        st = self.state()
        self.disp._shard_receipt(st, jr, sr)
        self.assertEqual(st.next_acks, {"w1": {"tok1"}})
        self.assertEqual(sr.sh["state"], "done")
        self.assertEqual(jr.shard_updates[-1]["state"], "done")
        self.assertEqual([e["shard"] for e in self.events("end")], ["a"])

    def test_a_cancel_kills_the_running_shard(self) -> None:
        job = self.submit(_spec("a"))
        jr, sr = self.running(job)
        st = self.state()
        self.disp._shard_cancel(st, jr, sr)
        self.assertEqual(st.next_kills, {"w1": {"tok1"}})
        self.assertEqual(sr.sh["state"], "cancelled")
        self.assertEqual(jr.shard_updates, [{"shard_id": "a", "state": "cancelled", "ended_at": self.now}])
        self.assertEqual(len(self.events("cancel")), 1)

    def test_on_a_full_machine_a_starved_shard_counts_at_its_prediction(self) -> None:
        job = self.submit(_spec("a"))

        def counted(ema: float, elapsed: float = 60.0, **wstate: float) -> float:
            jr, sr = self.running(job, u={"alive": True, "ema_cores": ema}, elapsed=elapsed, wstate=wstate)
            st = self.state()
            self.disp._shard_live(st, jr, sr)
            return st.running_views[0].counted_cores

        full = {"busy_cores": 23.9, "cores_effective": 24.0}
        self.assertEqual(counted(0.05, **full), EST.cores)  # it gets little, and needs more
        self.assertEqual(counted(5.0, **full), 5.0)  # what it uses above its prediction counts
        self.assertEqual(counted(0.05, busy_cores=21.6, cores_effective=24.0), 0.05)  # room: it needs no more
        self.assertEqual(counted(0.05, throttled_cores=0.5), EST.cores)
        self.assertEqual(counted(0.05), 0.05)  # a worker that does not report its cores
        self.assertEqual(counted(5.0, elapsed=5.0, **full), EST.cores)  # its ramp

    def test_a_run_mostly_on_a_full_machine_is_recorded_as_contended(self) -> None:
        full, room = ({"busy_cores": b, "cores_effective": 24.0} for b in (24.0, 12.0))

        def recorded(seen: list[dict[str, float]], end: dict[str, float], **more: Any) -> Any:
            job = self.submit(_spec("a"))
            for wstate in seen:
                jr, sr = self.running(job, u={"alive": True, "ema_cores": 0.1}, wstate=wstate)
                self.disp._shard_live(self.state(), jr, sr)
            rec = {"exit_code": 0, "wall_s": 10.0, "peak_gib": 1.0, "cpu_s": 5.0, **more}
            jr, sr = self.running(job, w_receipts={"tok1": rec}, wstate=end)
            self.disp._shard_receipt(self.state(), jr, sr)
            return self.store.load_shard_history(queue_name="q")[-1]["cpu_contended"]

        self.assertEqual(recorded([full, full, room], room), 1)
        self.assertEqual(recorded([full, room, room], full), 0)
        self.assertEqual(recorded([], full), 1)  # over before a tick saw it
        # Its own CPU limit throttled it on a machine with room.
        self.assertEqual(recorded([room], room, cap_cores=2.0, nr_throttled=90), 1)
        self.assertEqual(recorded([room], room, cap_cores=2.0, nr_throttled=10), 0)
        self.disp._reconcile(self.state())
        self.assertEqual(self.disp._cpu_ticks, {})  # nothing kept of shards that no longer run

    def test_a_live_unit_runs_on_with_its_telemetry(self) -> None:
        job = self.submit(_spec("a"))
        unit = {"alive": True, "pid": 7, "pgid": 7, "mem_gib": 1.5, "cpu_s": 9.0, "ema_cores": 1.0, "meas_cores": 0.8}
        jr, sr = self.running(job, u=unit, prev_run_spec={"token": "tok1"})
        st = self.state()
        self.disp._shard_live(st, jr, sr)
        self.assertEqual(st.next_runs, {"w1": {"tok1": {"token": "tok1"}}})
        self.assertEqual(st.job_mem_gib, {job["id"]: 1.5})
        self.assertEqual(st.job_cpu_by_host, {job["id"]: {"w1": 0.8}})
        self.assertEqual([(v.shard_id, v.mem_gib) for v in st.running_views], [("a", 1.5)])
        self.assertEqual(st.remote_tokens(), {"w1": {"tok1"}})
        self.assertEqual(jr.shard_updates[0], {"shard_id": "a", "attempt_pid": 7, "attempt_pgid": 7})
        self.assertEqual(len(st.accounts.entries), 1)

    def test_a_unit_not_seen_yet_runs_on_in_its_grace(self) -> None:
        job = self.submit(_spec("a"))
        jr, sr = self.running(job, prev_run_spec={"token": "tok1"}, elapsed=5.0)
        st = self.state()
        self.disp._shard_starting(st, jr, sr)
        self.assertEqual(st.next_runs, {"w1": {"tok1": {"token": "tok1"}}})
        self.assertEqual([(v.mem_gib, v.counted_cores) for v in st.running_views], [(0.0, EST.cores)])
        self.assertIn(sr.key, st.remote_kill_targets)

    def test_a_lost_unit_is_held_in_its_grace_then_run_again(self) -> None:
        job = self.submit(_spec("a"))
        jr, sr = self.running(job, idempotent=True)
        st = self.state()
        self.disp._shard_lost(st, jr, sr)  # just lost: within the grace
        self.assertEqual(len(st.running_views), 1)
        self.assertEqual(self.events("lost"), [])
        self.disp._lost_since[sr.key] = self.now - LOST_UNSEEN_S + 1.0  # its worker is online: late, not lost
        st = self.state()
        self.disp._shard_lost(st, jr, sr)
        self.assertEqual((len(st.running_views), st.next_kills, self.events("lost")), (1, {}, []))
        self.disp._lost_since[sr.key] = self.now - LOST_UNSEEN_S
        st = self.state()
        self.disp._shard_lost(st, jr, sr)
        self.assertEqual(st.next_kills, {"w1": {"tok1"}})
        self.assertEqual(sr.sh["state"], "ready")
        self.assertEqual([e["retry"] for e in self.events("lost")], [True])
        self.assertEqual(self.disp._pending_remote_kills, {sr.key: ("w1", "tok1")})

    def test_a_run_an_online_worker_lost_sight_of_uses_up_no_attempt(self) -> None:
        """Losses on an online worker run the shard again, beyond `max_attempts`, until the fifth,
        which fails it with a reason of its own; those of a stale worker, given up after 5 s, still
        count to `max_attempts`."""
        job = self.submit(_spec("a"))
        most = self.disp.qcfg.max_attempts

        def lose(att_n: int, *, online: bool, idempotent: bool = True) -> str:
            jr, sr = self.running(job, idempotent=idempotent, att_n=att_n, w_online=online)
            self.disp._lost_since[sr.key] = self.now - (LOST_UNSEEN_S if online else LOST_STALE_S)
            self.disp._shard_lost(self.state(), jr, sr)
            if sr.sh["state"] == "failed":
                self.store.update_job_state(job_id=job["id"], state="failed", shards=jr.shard_updates)
            return str(sr.sh["state"])

        def brief() -> str:
            return _format_job_brief(self.store.get_job(job["id"]), long_step_s=600.0, names={})

        n = LOST_UNSEEN_MAX - 1
        self.assertGreater(n, most)
        self.assertEqual([lose(i, online=True) for i in range(1, n + 1)], ["ready"] * n)
        got = [lose(n + i, online=False) for i in range(1, most + 1)]
        self.assertEqual(got, ["ready"] * (most - 1) + ["failed"])
        self.assertEqual(self.disp._unseen_losses, {})
        self.assertIn("a [failed rc=137]", brief())

        self.assertEqual([lose(i, online=True) for i in range(1, n + 2)], ["ready"] * n + ["failed"])
        self.assertIn("a [failed]: lost 5 times on online workers", brief())
        self.assertEqual(lose(1, online=True, idempotent=False), "failed")
        self.assertIn("a [failed rc=137]", brief())


class TestLateReport(_Phases):
    """A run given up as lost that reports after all (`Dispatcher._late`)."""

    REC = {"exit_code": 0, "wall_s": 10.0, "peak_gib": 1.0, "cpu_s": 5.0}

    def given_up(self) -> tuple[dict[str, Any], _JobRec, dict[str, Any]]:
        """A job whose shard `a` ran as attempt 1 (token `tok1`, worker `w1`) and was given up."""
        job = self.submit(_spec("a"))
        jr, sr = self.running(job, idempotent=True)
        self.disp._lost_since[sr.key] = self.now - LOST_UNSEEN_S
        self.disp._shard_lost(self.state(), jr, sr)
        self.assertEqual((sr.sh["state"], list(self.disp._given_up)), ("ready", [sr.key]))
        return job, jr, sr.sh

    def report(self, jr: _JobRec, sh: dict[str, Any], *, receipts: Any = None, units: Any = None,
               seen_cmd: bool = False) -> TickState:
        """One reconcile of the shard with what worker `w1` shows."""
        wstate = {"receipts": receipts or {}, "units": units or {}, "seen_cmd_t": 10.0 if seen_cmd else 0.0}
        st = self.state(worker_states={"w1": wstate}, online_workers={"w1": wstate},
                        prev_cmds={"w1": {"t": 5.0, "kill": ["tok1"]}}, next_kills={"w1": {"tok1"}})
        self.disp._reconcile_shard(st, jr, sh)
        return st

    def copy_runs(self, sh: dict[str, Any]) -> None:
        sh.update(state="running", attempts=2, attempt_host="worker:w2", attempt_token="tok2", started_at=self.now)

    def late(self) -> list[dict[str, Any]]:
        return [{k: e[k] for k in ("kind", "outcome", "copy", "attempt")} for e in self.events("late")]

    def test_the_receipt_is_taken_and_the_copy_that_did_not_start_never_starts(self) -> None:
        _, jr, sh = self.given_up()
        self.report(jr, sh, receipts={"tok1": self.REC})
        self.assertEqual((sh["state"], sh["attempts"], sh["attempt_token"], sh["exit_code"]), ("done", 1, "tok1", 0))
        self.assertEqual(self.late(), [{"kind": "receipt", "outcome": "taken", "copy": "ready", "attempt": 1}])
        self.assertEqual([e["attempt"] for e in self.events("end")], [1])
        self.assertEqual((self.disp._given_up, self.disp._pending_remote_kills), ({}, {}))
        self.assertEqual([u["state"] for u in jr.shard_updates[1:]], ["running", "done"])  # stored back first

    def test_a_copy_that_runs_is_killed_as_superseded(self) -> None:
        _, jr, sh = self.given_up()
        self.copy_runs(sh)
        self.report(jr, sh, receipts={"tok1": self.REC})
        self.assertEqual((sh["state"], sh["attempts"], sh["attempt_token"]), ("done", 1, "tok1"))
        self.assertEqual(self.late(), [{"kind": "receipt", "outcome": "taken", "copy": "running", "attempt": 1}])
        self.assertEqual([(e["reason"], e["worker"], e["attempt"]) for e in self.events("kill")], [("superseded", "w2", 2)])

    def test_the_orphan_kill_ends_the_superseded_copy_and_acks_the_receipt_once(self) -> None:
        job, jr, sh = self.given_up()
        self.copy_runs(sh)
        w1, w2 = {"receipts": {"tok1": self.REC}}, {"units": {"tok2": {"alive": True}}}
        st = self.state(jobs=[job], worker_states={"w1": w1, "w2": w2}, online_workers={"w1": w1, "w2": w2})
        self.disp._reconcile(st)
        self.assertEqual((st.next_acks, st.next_kills), ({"w1": {"tok1"}}, {"w2": {"tok2"}}))
        self.assertEqual(self.store.get_job(job["id"])["shards"][0]["state"], "done")

    def test_a_copy_that_ended_first_keeps_its_result_and_the_receipt_is_dropped(self) -> None:
        _, jr, sh = self.given_up()
        sh.update(state="done", attempts=2, attempt_host="worker:w2", attempt_token="tok2", exit_code=0)
        st = self.report(jr, sh, receipts={"tok1": self.REC})
        self.assertEqual((sh["state"], sh["attempts"], sh["attempt_token"]), ("done", 2, "tok2"))
        self.assertEqual(self.late(), [{"kind": "receipt", "outcome": "dropped", "copy": "ended", "attempt": 1}])
        self.assertEqual((self.events("end"), self.disp._given_up), ([], {}))
        self.assertEqual(st.next_acks, {})  # acked with the orphans (`_reconcile`)

    def test_a_failed_late_receipt_is_dropped_and_the_copy_not_started_goes_on(self) -> None:
        _, jr, sh = self.given_up()
        st = self.report(jr, sh, receipts={"tok1": {**self.REC, "exit_code": 137}})
        self.assertEqual((sh["state"], sh["attempts"]), ("ready", 1))
        self.assertEqual(self.late(), [{"kind": "receipt", "outcome": "dropped", "copy": "ready", "attempt": 1}])
        self.assertEqual([(e["reason"], e["exit"]) for e in self.events("late")], [("exit:137", 137)])
        self.assertEqual(self.disp._given_up, {})
        self.assertEqual(self.events("end"), [])

    def test_our_own_kill_ending_the_run_does_not_kill_the_running_copy(self) -> None:
        _, jr, sh = self.given_up()
        kills = dict(self.disp._pending_remote_kills)
        self.copy_runs(sh)
        self.report(jr, sh, receipts={"tok1": {**self.REC, "exit_code": 143}})  # the worker ran our kill
        self.assertEqual((sh["state"], sh["attempts"], sh["attempt_token"]), ("running", 2, "tok2"))
        self.assertEqual(self.late(), [{"kind": "receipt", "outcome": "dropped", "copy": "running", "attempt": 1}])
        self.assertEqual(self.events("kill"), [])
        self.assertEqual((self.disp._given_up, self.disp._pending_remote_kills), ({}, kills))

    def test_a_unit_alive_again_is_taken_back_before_the_copy_starts_and_its_worker_read_the_kill(self) -> None:
        _, jr, sh = self.given_up()
        st = self.report(jr, sh, units={"tok1": {"alive": True}})
        self.assertEqual((sh["state"], sh["attempts"], sh["attempt_token"]), ("running", 1, "tok1"))
        self.assertEqual(self.late(), [{"kind": "unit", "outcome": "adopted", "copy": "ready", "attempt": 1}])
        self.assertEqual(st.next_kills, {"w1": set()})
        self.assertEqual(len(st.running_views), 1)

    def test_a_unit_after_its_worker_read_the_kill_or_while_the_copy_runs_is_killed_and_logged_once(self) -> None:
        _, jr, sh = self.given_up()
        for _ in range(2):
            st = self.report(jr, sh, units={"tok1": {"alive": True}}, seen_cmd=True)
        self.assertEqual((sh["state"], st.next_kills), ("ready", {"w1": {"tok1"}}))
        self.assertEqual(self.late(), [{"kind": "unit", "outcome": "killed", "copy": "ready", "attempt": 1}])
        self.copy_runs(sh)
        self.report(jr, sh, units={"tok1": {"alive": True}})
        self.assertEqual((sh["state"], sh["attempt_token"], len(self.late())), ("running", "tok2", 1))

    def test_a_given_up_run_is_forgotten_after_an_hour(self) -> None:
        job, _, _ = self.given_up()
        self.disp._reconcile(self.state(now=self.now + GIVEN_UP_KEEP_S + 1.0, jobs=[]))
        self.assertEqual(self.disp._given_up, {})


class TestMemoryPressure(_Phases):
    def test_a_pressured_worker_kills_one_shard(self) -> None:
        job = self.submit(_spec("a"))
        jr, sr = self.running(job)
        view = RunningShardView(job_id=job["id"], shard_id="a", who="alice", team="default", prio="medium",
                                writes=[], pools={}, bound_gib=2.0, mem_gib=3.0, counted_cores=2.0,
                                started_at=self.now - 30.0, expected_s=60.0, worker="w1")
        st = self.state(online_workers={"w1": {"pressure_reason": "host_floor", "_updated_at": self.now}},
                        running_views=[view], next_runs={"w1": {"tok1": {}}})
        st.remote_kill_targets[sr.key] = ("w1", "tok1", job, sr.spec)
        self.disp._memory_pressure(st)
        self.assertEqual(st.next_kills, {"w1": {"tok1"}})
        self.assertEqual(st.next_runs, {"w1": {}})
        self.assertEqual(st.worker_preempted, {"w1"})
        self.assertEqual(st.running_views, [])  # not idempotent: killed, not kept
        self.assertEqual(self.store.get_job(job["id"])["shards"][0]["state"], "failed")
        self.assertEqual([e["reason"] for e in self.events("kill")], ["host_floor"])


class TestPlanAndStart(_Phases):
    def test_a_draining_tick_plans_and_starts_nothing(self) -> None:
        job = self.submit(_spec("a"))
        w1 = {"cpu_budget": 8.0, "avail_room_gib": 16.0, "checkouts": {"url": "x"}}
        st = self.state(drain=True, online_workers={"w1": w1}, worker_states={"w1": w1}, tree_jobs={"w1": set()})
        self.disp._plan_and_start(st)
        self.assertEqual([j["id"] for j in st.active_jobs], [job["id"]])
        self.assertEqual([j["id"] for j in st.plan_jobs], [job["id"]])
        self.assertEqual(st.plan_res.blocked_reasons, {(job["id"], "a"): "hold"})
        self.assertEqual(st.started_n, 0)
        self.assertEqual(st.worker_caps, {"w1": frozenset()})
        self.assertIn("ms", st.est_stats)


class TestPublishCommands(_Phases):
    def test_a_command_is_written_when_it_changed_only(self) -> None:
        st = self.state(worker_states={"w1": {}}, next_runs={"w1": {"t1": {"token": "t1"}}},
                        next_kills={"w1": {"k2", "k1"}}, tree_jobs={"w1": {"j"}})
        self.disp._publish_commands(st)
        cmd = self.store.get_queue_meta("q", worker_cmd_key("w1"))
        self.assertEqual((cmd["run"], cmd["kill"], cmd["tree_jobs"], cmd["t"]),
                         ({"t1": {"token": "t1"}}, ["k1", "k2"], ["j"], self.now))
        st2 = self.state(now=self.now + 5.0, worker_states={"w1": {}}, prev_cmds={"w1": cmd},
                         next_runs={"w1": {"t1": {"token": "t1"}}}, next_kills={"w1": {"k1", "k2"}},
                         tree_jobs={"w1": {"j"}})
        self.disp._publish_commands(st2)
        self.assertEqual(self.store.get_queue_meta("q", worker_cmd_key("w1"))["t"], self.now)


class TestSummaries(_Phases):
    def test_tick_duration_includes_inputs_and_summary_publication(self) -> None:
        clock_ns = 1_000_000_000
        tick_inputs = self.disp._tick_inputs
        set_queue_meta = self.store.set_queue_meta

        def inputs(drain: bool) -> TickState:
            nonlocal clock_ns
            clock_ns += 100_000_000
            return tick_inputs(drain)

        def publish(queue_name: str, key: str, value: Any) -> Any:
            nonlocal clock_ns
            if key == "last_tick":
                clock_ns += 23_456_000
            return set_queue_meta(queue_name, key, value)

        with patch("dasteam.queue.dispatcher.time.monotonic_ns", side_effect=lambda: clock_ns), \
                patch.object(self.disp, "_tick_inputs", side_effect=inputs), \
                patch.object(self.store, "set_queue_meta", side_effect=publish):
            self.disp.tick()
        [tick] = self.events("tick")
        self.assertEqual(tick["duration_ms"], 123.456)

    def test_tick_phase_durations_partition_the_total(self) -> None:
        boundaries = [0, 1, 3, 6, 10, 15, 21]
        with patch("dasteam.queue.dispatcher.time.monotonic_ns", side_effect=[n * 1_000_000 for n in boundaries]):
            self.disp.tick()
        [tick] = self.events("tick")
        self.assertEqual(tick["phase_ms"], {"inputs": 1, "reconcile": 2, "memory_pressure": 3,
                                            "plan_and_start": 4, "publish": 5, "summaries": 6})
        self.assertEqual(sum(tick["phase_ms"].values()), tick["duration_ms"])

    def test_the_cpu_of_each_phase_is_the_threads_between_its_ends(self) -> None:
        boundaries = [5, 6, 8, 11, 15, 20, 26]
        with patch("dasteam.queue.dispatcher.time.thread_time_ns", side_effect=[n * 1_000_000 for n in boundaries]):
            self.disp.tick()
        [tick] = self.events("tick")
        self.assertEqual(tick["phase_cpu_ms"], {"inputs": 1, "reconcile": 2, "memory_pressure": 3,
                                                "plan_and_start": 4, "publish": 5, "summaries": 6})

    def test_the_plans_functions_are_timed_in_each_tick_anew(self) -> None:
        self.store.set_queue_meta("q", worker_state_key("w1"), {
            "cpu_budget": 8.0, "avail_room_gib": 0.0, "checkouts": {"url": "http://x"}, "units": {}, "receipts": {}})
        self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium", manifest={
            "workspace": WS, "source": {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS, "writes": {}},
            "shards": [_spec("a")]})  # it finds no memory, so each tick plans it again
        for _ in range(2):
            self.disp.tick()
        ticks = self.events("tick")
        self.assertEqual(len(ticks), 2)
        for tick in ticks:
            self.assertEqual(tick["waits"], {"mem": 1})
            self.assertEqual((tick["placed_touched"], tick["placed_started"]), (1, 0))
            self.assertEqual((tick["placed_left"], tick["ready_missing"], tick["placed_unknown"]), (0, 0, 0))
            self.assertEqual(list(tick["phase_cpu_ms"]), list(tick["phase_ms"]))
            self.assertEqual(set(tick["fn_ms"]), {"_Placement.run", "_aged_hold", "_fair_share"})
            for wall, cpu, calls in tick["fn_ms"].values():
                self.assertGreaterEqual(min(wall, cpu), 0.0)
                self.assertEqual(calls, 1)
            self.assertGreaterEqual(min(tick["phase_cpu_ms"].values()), 0.0)
            self.assertLessEqual(sum(wall for wall, _, _ in tick["fn_ms"].values()), tick["phase_ms"]["plan_and_start"] + 0.01)

    def test_a_shard_without_a_placement_does_not_end_the_tick(self) -> None:
        """A waiting shard the placement pass went through without a placement, which none should be: the
        tick goes on and counts it, and the next one places it."""
        self.store.set_queue_meta("q", worker_state_key("w1"), {
            "cpu_budget": 8.0, "avail_room_gib": 0.0, "checkouts": {"url": "http://x"}, "units": {}, "receipts": {}})
        job = self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium", manifest={
            "workspace": WS, "source": {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS, "writes": {}},
            "shards": [_spec("a"), _spec("b")]})
        run = scheduler._Placement.run

        def faulty(placement: scheduler._Placement) -> None:
            run(placement)
            next(c for c in placement.plan.pool_cands if c.shard_id == "a").placed = None

        with patch.object(scheduler._Placement, "run", faulty):
            self.disp.tick()
        self.assertEqual(set(self.disp._last_placed), {(job["id"], "b")})
        self.disp.tick()
        self.assertEqual(set(self.disp._last_placed), {(job["id"], "a"), (job["id"], "b")})
        self.assertEqual([t["placed_unknown"] for t in self.events("tick")], [1, 0])
        self.assertEqual([t["waits"] for t in self.events("tick")], [{"mem": 2}] * 2)

    def test_a_slow_tick_logs_the_parts_of_plan_and_start(self) -> None:
        self.store.set_queue_meta("q", worker_state_key("w1"), {
            "cpu_budget": 8.0, "avail_room_gib": 64.0, "checkouts": {"url": "http://x"}, "units": {}, "receipts": {}})
        self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium", manifest={
            "workspace": WS, "source": {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS, "writes": {}},
            "shards": [_spec("a")]})
        with patch("dasteam.queue.dispatcher.SLOW_TICK_MS", 0.0):
            self.disp.tick()
        [tick] = self.events("tick")
        self.assertEqual(tick["started"], 1)
        self.assertEqual((tick["placed_touched"], tick["placed_started"]), (1, 1))
        fn_ms = tick["fn_ms"]
        outside = {"probes", "worker_views", "read_jobs", "shared_builds", "estimator", "fetch_sources", "candidates",
                   "admission", "drop_too_large", "placement_facts", "host_waits", "starts", "asks", "withdrawals", "failures",
                   "rolls_left"}
        placement = {"ready_times", "memory_walk", "memory_search", "tail_left"}
        top = outside | {"_Placement.run", "_aged_hold", "_fair_share"}
        self.assertEqual(set(fn_ms), top | placement | {"estimates", "events"})
        self.assertEqual(fn_ms["events"][2], 1)  # its `start`; the tick's own come after the phase
        self.assertEqual(fn_ms["tail_left"], [0.0, 0.0, 0])
        self.assertLessEqual(sum(fn_ms[name][0] for name in top), tick["phase_ms"]["plan_and_start"] + 0.05)

    def test_a_tick_with_nothing_ready_times_no_function(self) -> None:
        self.disp.tick()
        self.assertEqual(self.events("tick")[0]["fn_ms"], {})
        self.assertNotIn("placed_touched", self.events("tick")[0])

    def test_waits_are_logged_and_kept_and_the_tick_is_published(self) -> None:
        job = self.submit(_spec("a"))
        res = PlanResult(blocked_reasons={(job["id"], "a"): "cpu"})
        st = self.state(active_jobs=self.store.list_jobs(queue_name="q", active_only=True), plan_res=res)
        summary = self.disp._summaries(st, time.monotonic_ns(), {})
        self.assertEqual((summary["started"], summary["running_shards"]), (0, 0))
        self.assertEqual([(e["old"], e["new"]) for e in self.events("wait")], [(None, "cpu")])
        self.assertEqual(self.events("tick")[0]["waits"], {"cpu": 1})
        self.assertEqual(self.store.get_job(job["id"])["shards"][0]["blocked_why"], "cpu")
        self.assertEqual(self.store.get_queue_meta("q", "last_tick"), summary)


if __name__ == "__main__":
    unittest.main()
