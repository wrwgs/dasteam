"""The plan's phases, each called alone on a plan's state (`scheduler._Plan`): the candidates, the
admission (exclusive drain and job cap), the placement (`_Placement`), the aged hold and the
fair-share picking."""

from __future__ import annotations

import unittest
from unittest.mock import patch
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import Accounts, CandidateShard, History, TreeUse, WorkerView, _Placement, _Plan
from cluster import COORDINATOR
from test_host_waits import NOW, _job, _running, _spec, _view


def _state(jobs: list[dict[str, Any]], workers: list[WorkerView], *, cfg: QueueConfig | None = None,
           accounts: Accounts | None = None, hold_allow: set[str] | None = None) -> _Plan:
    return _Plan.of(jobs=jobs, running=[r for w in workers for r in w.running], accounts=accounts or Accounts(),
                    history=History(), cfg=cfg or QueueConfig(max_starts_per_tick=8), now=NOW, workers=workers,
                    hold_allow=hold_allow)


def _ids(cands: list[Any]) -> list[tuple[str, str]]:
    return [(c.job_id, c.shard_id) for c in cands]


class TestCandidates(unittest.TestCase):
    def test_candidate_construction_does_not_index_shards_by_job(self) -> None:
        class CandidateJobId(str):
            def __hash__(self) -> int:
                test.fail("candidate construction indexed a candidate by job")

        def candidate(**fields: Any) -> CandidateShard:
            fields["job_id"] = CandidateJobId(fields["job_id"])
            return CandidateShard(**fields)

        test = self
        p = _state([_job("j", [_spec("a"), _spec("b")])], [_view(COORDINATOR)])
        with patch("dasteam.queue.scheduler.CandidateShard", side_effect=candidate):
            p._candidates()
        self.assertEqual(_ids(p.candidates), [("j", "a"), ("j", "b")])

    def test_ready_shards_of_jobs_not_held_nor_awaiting_approval(self) -> None:
        jobs = [
            _job("j1", [_spec("a"), _spec("b")], states=["ready", "pending"]),
            _job("held", [_spec("c")]),
            {**_job("excl", [_spec("x", pools={"exclusive": 1})]), "approval": "pending"},
            {**_job("gone", [_spec("d")]), "cancel_requested": 1},
        ]
        p = _state(jobs, [_view(COORDINATOR)], hold_allow={"j1", "excl", "gone"})
        p._candidates()
        self.assertEqual(_ids(p.candidates), [("j1", "a")])
        self.assertEqual(_ids(p.ready_cands), [("j1", "a")])
        self.assertEqual(p.res.blocked_reasons, {("held", "c"): "hold", ("excl", "x"): "approval"})
        self.assertIsNotNone(p.candidates[0].est)  # the default's estimate, without a predictor


class TestAdmission(unittest.TestCase):
    def test_a_waiting_exclusive_shard_drains_the_hosts_that_may_run_it(self) -> None:
        jobs = [_job("excl", [_spec("x", pools={"exclusive": 1})], ready_at=800.0), _job("j", [_spec("a")])]
        p = _state(jobs, [_view(COORDINATOR)])
        p._candidates()
        p._admission()
        assert p.drain_lead is not None
        self.assertEqual((p.drain_lead.job_id, p.drain_lead.shard_id), ("excl", "x"))
        self.assertEqual(p.res.draining, [COORDINATOR])
        self.assertEqual(p.res.blocked_reasons, {("j", "a"): "drain-for-exclusive"})
        self.assertEqual(_ids(p.candidates), [("excl", "x")])
        self.assertEqual(_ids(p.pool_cands), [("excl", "x")])

    def test_the_job_cap_and_what_picking_commits_against(self) -> None:
        busy = _view(COORDINATOR, running=[_running("r", COORDINATOR, cores=3.0, writes=["w"], pools={"db": 1})])
        p = _state([_job("j", [_spec("a")])], [busy], cfg=QueueConfig(max_starts_per_tick=8, job_cap=1))
        p._candidates()
        p._admission()
        self.assertEqual(p.res.blocked_reasons, {("j", "a"): "jobcap"})
        self.assertEqual(p.pool_cands, [])
        self.assertEqual(p.running_jobs, {"r"})
        self.assertEqual(p.running_count, 1)
        self.assertEqual(p.running_pools, {"db": 1})
        self.assertEqual(p.active_uses, [TreeUse("r", ("r", COORDINATOR), ["w"], [])])


class TestTreeUse(unittest.TestCase):
    def test_a_writer_and_a_reader_exclude_each_other_across_jobs_of_one_checkout(self) -> None:
        tree = ("tree:1", COORDINATOR)
        reader = TreeUse("a", tree, [], ["self/lib/.lake"])
        self.assertTrue(reader.conflicts(TreeUse("b", tree, ["self/lib/.lake/build"], [])))
        self.assertTrue(TreeUse("b", tree, ["self"], []).conflicts(reader))
        self.assertFalse(reader.conflicts(TreeUse("b", tree, ["self/other/.lake"], [])))
        self.assertFalse(reader.conflicts(TreeUse("b", tree, [], ["self/lib/.lake"])))  # two readers
        self.assertFalse(reader.conflicts(TreeUse("b", ("tree:1", "mac2"), ["self/lib/.lake"], [])))
        self.assertFalse(reader.conflicts(TreeUse("b", None, ["self/lib/.lake"], [])))  # not placed

    def test_within_one_job_only_writes_exclude_each_other(self) -> None:
        tree = ("tree:1", COORDINATOR)
        a = TreeUse("a", tree, ["self/x"], ["self/lib"])
        self.assertFalse(a.conflicts(TreeUse("a", tree, ["self/lib"], [])))
        self.assertTrue(a.conflicts(TreeUse("a", tree, ["self/x/y"], [])))


class TestPlacement(unittest.TestCase):
    def test_each_shard_goes_where_it_finishes_first_and_one_no_host_has_waits(self) -> None:
        jobs = [_job("j", [_spec("a"), _spec("t", requires=["torch"])])]
        loaded = _view("mac2", running=[_running("r", "mac2", cores=16.0, ends_in_s=600.0)])
        p = _state(jobs, [_view(COORDINATOR), loaded])
        p._candidates()
        p._admission()
        _Placement(p).run()
        self.assertEqual(p.res.placed[("j", "a")]["host"], COORDINATOR)
        self.assertEqual(p.candidates[0].target, COORDINATOR)
        self.assertEqual(p.res.blocked_reasons, {("j", "t"): "needs:torch"})
        self.assertEqual(_ids(p.pool_cands), [("j", "a")])


class TestPicking(unittest.TestCase):
    def test_an_aged_shard_that_does_not_fit_holds_with_its_shadow_time(self) -> None:
        cfg = QueueConfig(max_starts_per_tick=8, aging_s=10.0)
        full = _view(COORDINATOR, cpu_budget=2.0, running=[_running("r", COORDINATOR, cores=2.0, ends_in_s=60.0)])
        p = _state([_job("old", [_spec("a", cores=2)], ready_at=NOW - 100.0)], [full], cfg=cfg)
        p._candidates()
        p._admission()
        _Placement(p).run()
        held, shadow_s = p._aged_hold()
        assert held is not None
        self.assertEqual((held.job_id, held.shard_id), ("old", "a"))
        self.assertEqual(p.res.aged_hold_for, ("old", "a"))
        self.assertEqual(p.res.shadow_s, round(shadow_s, 1))
        self.assertEqual(shadow_s, 60.0)
        self.assertEqual(p.res.starts, [])

    def test_fair_share_starts_the_member_with_less_usage_first(self) -> None:
        accounts = Accounts()
        accounts.debit(team="default", prio="medium", who="alice", shard_s=600.0, now=NOW)
        jobs = [_job("ja", [_spec("a")], who="alice", ready_at=800.0), _job("jb", [_spec("b")], who="bob")]
        p = _state(jobs, [_view(COORDINATOR, max_starts=1)], accounts=accounts)
        p._candidates()
        p._admission()
        _Placement(p).run()
        p._fair_share(None, 0.0)
        self.assertEqual(_ids(p.res.starts), [("jb", "b")])
        self.assertEqual(p.res.blocked_reasons, {("ja", "a"): "pace"})
        self.assertEqual(p.running_count, 1)
        self.assertEqual(p.provisional["m:default|medium|bob"], 5.0)


if __name__ == "__main__":
    unittest.main()
