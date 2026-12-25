# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""While the shard room is held for waits for its builds, their rows are the hold (docs/scheduling.md,
"The scheduler"): they are ranked first, and what they need on their machine is kept. Before,
a row held room only while too little was free: once there was enough, the hold was its shard's
again, and the older shards of another job, ranked before the row, took the cores. A build of 3 s
waited 829 s so. Plans over a simulated full machine, and single plans."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.queue.scheduler import Accounts, CandidateShard, History, PlanResult, RunningShardView, _Hold, instance_id, plan
from test_host_build_wait import CFG, CORES, HOST, TASK_S, TICK_S, _estimate, _full, _run, rows_over
from test_shard_placement import NOW, _job, _spec, _view

ROW = instance_id("B", HOST)
ROW_CORES = 6
OLD = NOW - 2 * CFG.aging_s - 10.0
# A full machine's tasks end one after another, one each TASK_S / CORES: the time until the row's
# cores are free, and the tick that sees it.
FREED_S = TASK_S * ROW_CORES / CORES + TICK_S


def _verify_job(jid: str = "j", *, row_ready_at: float = OLD, row: str = "pending", cores: int = ROW_CORES,
                writes: list[str] | None = None, pools: dict[str, int] | None = None) -> dict[str, Any]:
    """`V` of one core, old enough to hold, needs `B`, whose row on `HOST` was asked for (`row`: its state)."""
    job = _job(jid, [_spec("B", kind="build", cores=cores, expected_s=1.0, writes=writes),
                     _spec("V", expected_s=60.0, after=["B"])], states={"B": "done"}, running=True)
    job["manifest"]["shards"][0]["pools"] = pools or {}
    job["shards"][1]["ready_at"] = OLD
    state = {"pending": "ready"}.get(row, row)
    job["shards"].append({"shard_id": ROW, "instance_of": "B", "state": state, "ready_at": row_ready_at})
    job["build_hosts"] = [{"build_id": "B", "host": HOST, "run": ROW, "state": row}]
    return job


def _tasks(n: int, ready_at: float = OLD - 1.0, expected_s: float = TASK_S) -> dict[str, Any]:
    """Another job's one-core tasks, by default ready 1 s before `V` and its build."""
    job = _job("k", [_spec(f"T{i}", expected_s=expected_s) for i in range(n)], running=True)
    for sh in job["shards"]:
        sh["ready_at"] = ready_at
    return job


def _plan(jobs: list[dict[str, Any]], running: list[RunningShardView], now: float = NOW, hosts: tuple[str, ...] = (HOST,)) -> PlanResult:
    return plan(jobs=jobs, running=running, accounts=Accounts(aged_dispatches=1), history=History(), cfg=CFG, now=now, estimate=_estimate,
                workers=[_view(h, float(CORES), [r for r in running if r.worker == h]) for h in hosts])


def _started(res: PlanResult) -> list[tuple[str, str]]:
    return [(c.job_id, c.shard_id) for c in res.starts]


def _rows_started(jobs: list[dict[str, Any]], most_s: float, swap: bool = False) -> tuple[dict[str, float], set[str]]:
    """Ticks of the full machine while older tasks refill it: when each job's row started, and the
    jobs that held. `swap`: the jobs, of one age, take turns as the first."""
    now, running, tasks = NOW, _full(NOW), _tasks(60)
    fresh, at, held = 60, {}, set()
    while now <= NOW + most_s and len(at) < len(jobs):
        running = [r for r in running if now - r.started_at < r.expected_s]
        res = _plan([*jobs, tasks], running, now)
        held |= {res.aged_hold_for[0]} if res.aged_hold_for else set()
        for jid, sid in _started(res):
            job = next(j for j in (*jobs, tasks) if j["id"] == jid)
            running.append(_run(jid, sid, now, cores=ROW_CORES if sid == ROW else 1.0, expected_s=1.0 if sid == ROW else TASK_S))
            next(s for s in job["shards"] if s["shard_id"] == sid)["state"] = "running"
            if sid == ROW:
                at[jid] = now - NOW
                job["build_hosts"][0]["state"] = "running"
            elif jid == "k":  # as many wait as before
                tasks["manifest"]["shards"].append(_spec(f"T{fresh}", expected_s=TASK_S))
                tasks["shards"].append({"shard_id": f"T{fresh}", "state": "ready", "ready_at": OLD - 1.0})
                fresh += 1
        jobs = jobs[::-1] if swap else jobs
        now += TICK_S
    return at, held


class TestOnAFullMachine(unittest.TestCase):
    def test_the_row_starts_when_the_running_shards_have_freed_its_cores(self) -> None:
        at, _ = _rows_started([_verify_job()], 600.0)
        self.assertEqual(list(at), ["j"], "not started in 600 s")
        self.assertLessEqual(at["j"], FREED_S)

    def test_the_rows_of_two_jobs_that_take_turns_as_the_hold_both_start(self) -> None:
        at, held = _rows_started([_verify_job("j"), _verify_job("i")], 600.0, swap=True)
        self.assertLessEqual({"i", "j"}, held)
        self.assertEqual(set(at), {"i", "j"}, "not both started in 600 s")
        self.assertLessEqual(max(at.values()), 2 * FREED_S)


class TestOnePlan(unittest.TestCase):
    def test_a_row_that_fits_goes_before_older_shards(self) -> None:
        job = _verify_job()
        job["manifest"]["shards"][0]["expected_s"] = 300.0  # it ends after the time `V` waits for cores, and leaves it none
        res = _plan([job, _tasks(20)], _full(NOW)[:CORES - ROW_CORES])
        self.assertEqual((res.aged_hold_for, _started(res)), (("j", "V"), [("j", ROW)]))

    def test_a_higher_class_goes_before_the_row(self) -> None:
        # There is room for one of them, and the high shard's member has used far more than the row's.
        accounts = Accounts(aged_dispatches=1)
        accounts.debit(team="default", prio="high", who="bob", shard_s=100_000.0, now=NOW)
        for prio, first in (("high", ("h", "H")), ("medium", ("j", ROW)), ("low", ("j", ROW))):
            other = {**_job("h", [_spec("H", cores=ROW_CORES, expected_s=600.0)], running=True), "prio": prio, "who": "bob"}
            other["shards"][0]["ready_at"] = NOW
            running = _full(NOW)[:CORES - ROW_CORES]
            res = plan(jobs=[_verify_job(), other], running=running, accounts=accounts, history=History(), cfg=CFG, now=NOW,
                       estimate=_estimate, workers=[_view(HOST, float(CORES), running)])
            self.assertEqual((res.aged_hold_for, _started(res)), (("j", "V"), [first]), prio)

    def test_the_rows_need_is_kept_not_its_shards(self) -> None:
        # The row is too young to hold itself; three cores are free, of which `V` needs one.
        jobs, running = [_verify_job(row_ready_at=NOW), _tasks(20, NOW)], rows_over(_full(NOW)[:CORES - 3])
        res = _plan(jobs, running)
        self.assertEqual((res.aged_hold_for, _started(res)), (("j", "V"), []))
        self.assertEqual((res.blocked_reasons[("j", ROW)], res.blocked_reasons[("k", "T0")]), ("cpu", "aged-hold"))
        # Its shadow: three more of the running tasks end, the last of them after this time.
        ends = sorted(r.remaining_s(NOW) for r in running)
        self.assertEqual(res.shadow_s, round(ends[2], 1))
        short = _plan([jobs[0], _tasks(20, NOW, expected_s=ends[2] - 0.5)], running)
        self.assertEqual(len(short.starts), 3)  # they end before the row could start

    def test_the_paths_a_row_writes_are_kept(self) -> None:
        job = _verify_job(row_ready_at=NOW, writes=["/ws/out"])
        for sid in ("W1", "W2"):
            job["manifest"]["shards"].append(_spec(sid, writes=["/ws/out"], expected_s=TASK_S))
            job["shards"].append({"shard_id": sid, "state": "ready", "ready_at": NOW - 5.0})
        res = _plan([job], rows_over(_full(NOW)[:CORES - 3]))
        self.assertEqual(_started(res), [])
        self.assertEqual(res.blocked_reasons[("j", "W1")], "aged-hold-writes")

    def test_no_room_is_kept_for_a_row_that_waits_for_a_pool(self) -> None:
        running = [*_full(NOW)[:CORES - 4], RunningShardView(
            job_id="o", shard_id="p", who="bob", team="default", prio="medium", writes=[], pools={"p": 1}, bound_gib=0.1, mem_gib=0.1,
            counted_cores=1.0, started_at=NOW, expected_s=600.0, worker=HOST)]
        res = _plan([_verify_job(pools={"p": 1}), _tasks(20)], running)
        self.assertEqual(res.aged_hold_for, ("j", "V"))
        self.assertTrue(res.blocked_reasons[("j", ROW)].startswith("pool:"))
        self.assertEqual(len(res.starts), 2)  # of three free cores one is kept, for `V`

    def test_a_row_keeps_no_room_on_another_machine(self) -> None:
        running = rows_over(_full(NOW)[:CORES - 3])
        jobs = [_verify_job(row_ready_at=NOW), _tasks(40, NOW)]
        res = _plan(jobs, running, hosts=(HOST, "g"))
        self.assertEqual(res.aged_hold_for, ("j", "V"))
        self.assertEqual(({c.worker for c in res.starts}, len(res.starts)), ({"g"}, CORES))

    def test_with_the_builds_there_the_hold_is_the_shards(self) -> None:
        job = _verify_job(row="done")
        job["manifest"]["shards"][1]["cores"] = ROW_CORES
        res = _plan([job, _tasks(20, NOW)], _full(NOW)[:CORES - 3])
        self.assertEqual((res.aged_hold_for, _started(res)), (("j", "V"), []))
        self.assertEqual(res.blocked_reasons[("k", "T0")], "aged-hold")
        job["manifest"]["shards"][1]["cores"] = 1
        res = _plan([job, _tasks(20, NOW)], _full(NOW)[:CORES - 3])
        self.assertIn(("j", "V"), _started(res))
        self.assertEqual(len(res.starts), 3)

    def test_the_rows_of_one_hold_do_not_wait_for_each_other(self) -> None:
        job, second = _verify_job(row_ready_at=NOW), instance_id("B2", HOST)
        job["manifest"]["shards"][1]["after"] = ["B", "B2"]
        job["manifest"]["shards"].append(_spec("B2", kind="build", expected_s=600.0))
        job["shards"] += [{"shard_id": "B2", "state": "done", "ready_at": OLD},
                          {"shard_id": second, "instance_of": "B2", "state": "ready", "ready_at": NOW}]
        job["build_hosts"].append({"build_id": "B2", "host": HOST, "run": second, "state": "pending"})
        res = _plan([job, _tasks(20, NOW)], rows_over(_full(NOW)[:CORES - 3]))
        self.assertEqual((res.aged_hold_for, _started(res)), (("j", "V"), [("j", second)]))

    def test_a_row_that_starts_after_a_refusal_holds_no_more(self) -> None:
        # A start may make room for one refused before it in the same plan (`_MemLoad.may_admit_more_than`).
        shard = CandidateShard("j", "V", "alice", "default", "medium", _spec("V"), OLD, 0.1, 1.0, 60.0)
        row = CandidateShard("j", ROW, "alice", "default", "medium", _spec("B"), OLD, 0.1, 6.0, 1.0)
        hold = _Hold(shard, 7.0, {("j", ROW): 3.0})
        for why, held in (("mem", [(row, 3.0)]), (None, [(shard, 7.0)]), ("cpu", [(row, 3.0)]), ("pace", [(shard, 7.0)])):
            hold.row_checked(row, why)
            self.assertEqual(list(hold.holds()), held)


if __name__ == "__main__":
    unittest.main()
