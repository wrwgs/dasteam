# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A tick that changed a row only the next tick acts on is followed by that tick at once, not after
the rest (docs/scheduling.md, "The scheduler"): a chain of short shards costs its shards' time, a
row that only waits causes no such tick, and at most `MAX_IMMEDIATE_TICKS` follow each other
without a rest. The dispatcher serves for real here, with one stated build server and a clock that
only the rests move (`_Served`)."""

from __future__ import annotations

import math
import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import dispatcher
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.scheduler import instance_id, job_keys, pack_id
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore

from test_host_trees import TempDirCase
from test_shard_placement import WS, _source, _spec

HOST = "h"
MACHINE = "m"
REST_S = 5.0
WALL_S = 0.1  # of each run on the build server, unless a test says otherwise
ROWS = 40


class _Served:
    """A dispatcher serving a queue whose one build server is stated: it takes the runs of its
    command, ends each after `wall_s[shard]` (else `WALL_S`) and publishes the receipt, which wakes
    the dispatcher. `clock` is moved by the rests alone: to the next end of a run, or by the whole
    rest when nothing ends within it (`full_rests`)."""

    def __init__(self, case: TempDirCase) -> None:
        cfg = load_config(home=case.tmp / "home", allow_unsafe_fs=True)
        cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(case.tmp / "git"))
        self.store = LocalStore(cfg)
        self.disp = Dispatcher(self.store, cfg, queue_name="default")
        self.clock = 0.0
        self.full_rests = 0
        self.ticks = 0
        self.ticks_before_rest: list[int] = []  # of each rest: the ticks since the last one
        self.wall_s: dict[str, float] = {}
        self.receipt: dict[str, dict[str, Any]] = {}  # more of a shard's receipt
        self.runs: dict[str, tuple[str, float]] = {}  # by token: the shard, when it ends
        self.state: dict[str, Any] = {
            "cpu_budget": 8.0, "avail_room_gib": 60.0, "max_starts_per_tick": 0, "machine": MACHINE,
            "checkouts": {"url": "git"}, "units": {}, "receipts": {}, "seen_cmd_t": 0.0}
        self.publish()

    def publish(self) -> None:
        self.store.set_queue_meta("default", worker_state_key(HOST), self.state)

    def close(self) -> None:
        self.store.close()

    def submit(self, specs: list[dict[str, Any]], job_id: str = "j", **source: Any) -> None:
        self.store.submit_job(
            job_id=job_id, queue_name="default", who="alice", team="default", prio="medium", label=job_id,
            manifest={"workspace": WS, "source": {**_source(specs), "machine": MACHINE, **source}, "shards": specs})

    def rows(self, job_id: str = "j") -> dict[str, dict[str, Any]]:
        return {s["shard_id"]: s for s in self.store.get_job(job_id)["shards"]}

    def _take_command(self) -> None:
        cmd = self.store.get_queue_meta("default", worker_cmd_key(HOST)) or {}
        self.state["seen_cmd_t"] = cmd.get("t") or 0.0
        for tok in cmd.get("ack_receipts") or []:
            self.state["receipts"].pop(tok, None)
        for tok, run in (cmd.get("run") or {}).items():
            if tok not in self.runs and tok not in self.state["receipts"]:
                self.runs[tok] = (run["shard_id"], self.clock + self.wall_s.get(run["shard_id"], WALL_S))
        for tok in cmd.get("kill") or []:
            self.runs.pop(tok, None)

    def rest(self, interval_s: float) -> None:
        self.ticks_before_rest.append(self.ticks)
        self.ticks = 0
        self._take_command()
        end = min((t for _, t in self.runs.values()), default=math.inf)
        if end <= self.clock + interval_s:
            self.clock = end
            for tok, (sid, t) in list(self.runs.items()):
                if t <= self.clock:
                    del self.runs[tok]
                    self.state["receipts"][tok] = {"exit_code": 0, "wall_s": WALL_S, "peak_gib": 0.1, "cpu_s": 0.1,
                                                   **self.receipt.get(sid, {})}
        else:
            self.clock += interval_s
            self.full_rests += 1
        self.state["units"] = {tok: {"mem_gib": 0.1, "cpu_s": 0.1} for tok in self.runs}
        self.publish()

    def serve(self, *, rests: int | None = None) -> None:
        """Serve until every job ended, or for `rests` rests."""
        tick = self.disp.tick

        def counted(**kw: Any) -> dict[str, Any]:
            self.ticks += 1
            return tick(**kw)

        def rest(interval_s: float) -> None:
            self.rest(interval_s)
            ended = not self.store.tick_jobs(queue_name="default", limit=10)
            if ended if rests is None else len(self.ticks_before_rest) >= rests:
                self.disp._stop = True
            assert len(self.ticks_before_rest) < 1000, "the jobs do not end"

        self.disp._stop = False
        with mock.patch.object(self.disp, "tick", counted), mock.patch.object(self.disp, "_rest", rest):
            self.disp.serve(interval_s=REST_S)


class _Case(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        self.q = _Served(self)

    def tearDown(self) -> None:
        self.q.close()
        super().tearDown()

    def build_there(self, builds: list[str]) -> None:
        """The builds `builds` of job `j` are done, on a machine that is gone: one that a shard
        needs is run again where the shard is placed (an instance row)."""
        self.q.store.update_job_state(job_id="j", shards=[
            {"shard_id": b, "state": "done", "exit_code": 0} for b in builds])


class TestAChainOfShortShards(_Case):
    def _instances(self) -> None:
        """`ROWS` builds one after the other, all to run again for the task after the last."""
        ids = [f"B{i}" for i in range(ROWS)]
        self.q.submit([*(_spec(b, kind="build", expected_s=1.0, after=ids[max(0, i - 1):i]) for i, b in enumerate(ids)),
                       _spec("T", expected_s=1.0, after=[ids[-1]])])
        self.build_there(ids)

    def _ended(self) -> None:
        self.assertEqual(self.q.store.get_job("j")["state"], "done", self.q.rows())

    def test_instance_rows_cost_their_runs_and_no_rest(self) -> None:
        self._instances()
        self.q.serve()
        self._ended()
        self.assertEqual({self.q.rows()[instance_id(f"B{i}", HOST)]["state"] for i in range(ROWS)}, {"done"})
        # The last rest is the one after the job's end.
        self.assertEqual(self.q.full_rests, 1)
        self.assertAlmostEqual(self.q.clock - REST_S, (ROWS + 1) * WALL_S)

    def test_control_without_immediate_ticks_each_instance_row_pays_a_rest(self) -> None:
        self._instances()
        with mock.patch.object(dispatcher, "MAX_IMMEDIATE_TICKS", 0, create=True):
            self.q.serve()
        self._ended()
        self.assertEqual(self.q.full_rests, ROWS + 1)
        self.assertAlmostEqual(self.q.clock - REST_S, ROWS * (WALL_S + REST_S) + WALL_S)

    def test_rows_behind_a_build_done_by_its_key_cost_their_runs_and_no_rest(self) -> None:
        # R0 -> B1 -> R1 -> B2 ...: each build's outputs are in the job's checkout on the server.
        specs = [_spec("R0", expected_s=1.0)]
        for i in range(1, ROWS):
            specs += [_spec(f"B{i}", kind="build", expected_s=1.0, after=[f"R{i - 1}"]),
                      _spec(f"R{i}", expected_s=1.0, after=[f"B{i}"])]
        self.q.submit(specs)
        jk = job_keys(self.q.store.get_job("j"))
        keys: dict[str, list[str]] = {}
        for b, key in jk.builds.items():
            keys.setdefault(jk.lease_of(b), []).append(key)
        self.q.state["checkout_keys"] = keys
        self.q.publish()
        self.q.serve()
        self._ended()
        self.assertEqual({r["attempts"] for sid, r in self.q.rows().items() if sid.startswith("B")}, {0})  # none ran
        self.assertEqual(self.q.full_rests, 1)
        self.assertAlmostEqual(self.q.clock - REST_S, ROWS * WALL_S)


class TestWhatIsFollowedAtOnce(_Case):
    """Each kind of row change that only the next tick acts on, by the ticks before the first rest."""

    def _first(self) -> int:
        self.q.serve(rests=1)
        return self.q.ticks_before_rest[0]

    def test_a_build_that_waits_for_cores_is_asked_for_once_and_then_rests(self) -> None:
        self.q.submit([_spec("hog", cores=4)], job_id="hog")
        self.q.wall_s["hog"] = math.inf
        self.q.serve(rests=1)
        self.assertEqual(self.q.rows("hog")["hog"]["state"], "running")
        self.q.submit([_spec("B", kind="build", cores=4), _spec("T", after=["B"])])
        self.build_there(["B"])
        tick = self.q.disp.tick
        asked = []

        def full_once_asked(**kw: Any) -> dict[str, Any]:
            got = tick(**kw)
            if not asked and instance_id("B", HOST) in self.q.rows():
                asked.append(True)
                self.q.state["cpu_budget"] = 4.0  # what `hog` runs on: no core is free any more
                self.q.publish()
            return got

        self.q.ticks_before_rest.clear()
        with mock.patch.object(self.q.disp, "tick", full_once_asked):
            self.q.serve(rests=6)
        row = self.q.rows()[instance_id("B", HOST)]
        self.assertEqual((row["state"], row["blocked_why"]), ("ready", "cpu"))
        self.assertEqual(self.q.ticks_before_rest, [2, 1, 1, 1, 1, 1])

    def test_a_shard_no_machine_can_build_for_ends_its_job(self) -> None:
        self.q.submit([_spec("B", kind="build"), _spec("T", after=["B"]), _spec("U", after=["T"])])
        self.build_there(["B"])
        self.q.store.update_job_state(job_id="j", shards=[{"shard_id": "T", "state": "ready", "ready_at": 0.0}],
                                      build_hosts=[{"build_id": "B", "host": HOST, "state": "failed", "run": "B"}])
        self.assertEqual(self._first(), 2)
        self.assertEqual((self.q.rows()["T"]["state"], self.q.rows()["U"]["state"]), ("failed", "skipped"))
        self.assertEqual(self.q.store.get_job("j")["state"], "failed")

    def _asked(self, state: str, **row: Any) -> str:
        """The instance row of `B` on the server in `state`, with its `build_hosts` row."""
        iid = instance_id("B", HOST)
        self.q.store.update_job_state(
            job_id="j", instances=[{"shard_id": iid, "instance_of": "B"}],
            shards=[{"shard_id": iid, "state": state, "ready_at": 0.0, **row}],
            build_hosts=[{"build_id": "B", "host": HOST, "state": "running" if state == "running" else "pending", "run": iid}])
        return iid

    def test_a_build_no_shard_needs_any_more_is_withdrawn(self) -> None:
        self.q.submit([_spec("hog", cores=8)], job_id="hog")  # so that nothing of `j` starts
        self.q.wall_s["hog"] = math.inf
        self.q.serve(rests=1)
        self.q.ticks_before_rest.clear()
        self.q.submit([_spec("G"), _spec("B", kind="build"), _spec("T", after=["B", "G"])])
        self.build_there(["B"])
        iid = self._asked("ready")  # T, which needed it, waits for G: no shard placed needs it
        self.assertEqual(self._first(), 2)
        self.assertEqual(self.q.rows()[iid]["state"], "cancelled")

    def test_a_running_instance_of_an_ended_job_is_stopped_and_its_job_ends(self) -> None:
        self.q.submit([_spec("B", kind="build"), _spec("T", after=["B"])])
        self.build_there(["B"])
        iid = instance_id("B", HOST)
        self.q.wall_s[iid] = math.inf
        self.q.serve(rests=2)
        self.assertEqual(self.q.rows()[iid]["state"], "running")
        self.q.store.update_job_state(job_id="j", shards=[{"shard_id": "T", "state": "cancelled"}])
        self.q.ticks_before_rest.clear()
        self.assertEqual(self._first(), 2)
        self.assertEqual(self.q.rows()[iid]["state"], "cancelled")
        self.assertEqual(self.q.store.get_job("j")["state"], "cancelled")

    def test_a_fetch_whose_pack_went_with_its_machine_is_built_instead(self) -> None:
        self.q.submit([_spec("B", kind="build"), _spec("T", after=["B"])])
        self.build_there(["B"])
        iid, pid = instance_id("B", HOST), pack_id("B", "away")
        self.q.store.update_job_state(
            job_id="j", instances=[{"shard_id": pid, "instance_of": "B"}, {"shard_id": iid, "instance_of": "B"}],
            shards=[{"shard_id": pid, "state": "ready", "ready_at": 0.0}, {"shard_id": iid, "state": "pending"}],
            build_hosts=[{"build_id": "B", "host": HOST, "state": "pending", "run": iid, "via": "fetch:away"}])
        self.assertEqual(self._first(), 2)
        self.assertEqual((self.q.rows()[pid]["state"], self.q.rows()[iid]["state"]), ("cancelled", "running"))

    def test_a_result_from_another_checkout_is_applied(self) -> None:
        self.q.submit([_spec("W", writes=[f"{WS}/out"])], writes={"W": ["out"]}, project="ws")
        self.q.receipt["W"] = {"result": {"commit": "c" * 40, "n_files": 1}}
        self.q.serve(rests=1)  # W ran; its receipt is there
        self.q.ticks_before_rest.clear()
        self.assertEqual(self._first(), 2)
        self.assertEqual(self.q.rows()[f"W#apply@{HOST}"]["state"], "running")


class TestTheBound(_Case):
    def test_ticks_that_always_change_a_row_rest_after_the_bound(self) -> None:
        def always(**_kw: Any) -> dict[str, Any]:
            self.q.disp._tick_again = True
            return {"running_shards": 1}

        with mock.patch.object(self.q.disp, "tick", always):
            self.q.serve(rests=3)
        self.assertEqual(self.q.ticks_before_rest, [1 + 8] * 3)

    def test_an_idle_dispatcher_rests_after_each_tick(self) -> None:
        self.q.serve(rests=3)
        self.assertEqual(self.q.ticks_before_rest, [1, 1, 1])


if __name__ == "__main__":
    unittest.main()
