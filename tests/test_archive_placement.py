"""Archive transfer in the plan (docs/queue.md, "Archive transfer"): a host that lacks a build's
outputs fetches them as an archive packed on the host that built them when that is done sooner
than building them there; a pack is asked once per (job, build, source host), however many hosts
fetch it; the pack's and the fetch's times are their rows' own estimates on their hosts (their
history, the first estimates before it); without `fetch_from` (archive transfer off) the plan is
A2's. Pure plans."""

from __future__ import annotations

import dataclasses
import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.dispatcher import LOCAL_WORKER_NAME
from dasteam.queue.scheduler import (LOCAL_HOST, Accounts, History, PlanResult, WorkerView, default_plan_estimate,
                                     pack_id, plan)

from test_shard_placement import NOW, _history, _job, _running, _spec, _view


def _runs(key: str, wall_s: float) -> list[dict[str, Any]]:
    return [{"key_exact": key, "key_family": key, "anon_gib": 0.5, "mean_gib": None, "mean_cores": 1.0,
             "wall_s": wall_s, "exit_code": 0, "recorded_at": NOW - 100.0 + i} for i in range(5)]


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, build_s: float, fetch_from: Any,
          learned: dict[str, float] | None = None, estimate: Any = None) -> PlanResult:
    """`learned`: past runs of a command key, by their time. Where the builds' outputs are is the
    jobs' `build_hosts` rows (`_backlog`: on the dispatcher host)."""
    history = _history(build_s)
    if learned:
        history = History(history.rows + [r for k, s in learned.items() for r in _runs(k, s)])
    more = {} if fetch_from is None else {"fetch_from": fetch_from}
    if estimate is not None:
        more["estimate"] = lambda c, w: estimate(history, c, w)
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], cores_effective=32.0,
                outside_busy_cores=0.0, mem_headroom_gib=60.0, accounts=Accounts(), history=history,
                cfg=QueueConfig(max_starts_per_tick=0, archive_transfer=True), now=NOW, workers=workers, **more)


def _from_home(packed_in: float | None) -> Any:
    """Outputs built on the dispatcher host, which may ship them; `packed_in` as `fetch_from` gives it."""
    return lambda j, b, h: (LOCAL_HOST, packed_in) if h != LOCAL_HOST else None


def _workers(*names: str) -> list[WorkerView]:
    # The dispatcher host is full for 30 minutes; the workers are free.
    return [_view(LOCAL_WORKER_NAME, 22.0, _running(LOCAL_WORKER_NAME, 22, ends_in_s=1800.0)),
            *[_view(n, 16.0) for n in names]]


def _backlog(n: int = 40) -> dict[str, Any]:
    job = _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(n)]],
               states={"B": "done"})
    job["build_hosts"] = [{"build_id": "B", "host": LOCAL_HOST, "state": "done", "source": "tree1", "via": None}]
    return job


class TestFetchOrBuild(unittest.TestCase):
    def test_a_fetch_sooner_than_a_build_is_chosen_and_asks_one_pack(self) -> None:
        res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {("j", "B", "mac2"): LOCAL_HOST})
        self.assertEqual(res.packs, [("j", "B", LOCAL_HOST)])
        # Ready after the pack's and the fetch's first estimates (60 + 30 s), not the 600 s build.
        self.assertEqual({p["ready_s"] for p in res.placed.values()}, {90.0})

    def test_two_hosts_asking_once_get_one_pack(self) -> None:
        res = _plan([_backlog(80)], _workers("mac2", "mac3"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(sorted(res.host_builds), [("j", "B", "mac2"), ("j", "B", "mac3")])
        self.assertEqual(res.fetch, {("j", "B", "mac2"): LOCAL_HOST, ("j", "B", "mac3"): LOCAL_HOST})
        self.assertEqual(res.packs, [("j", "B", LOCAL_HOST)])

    def test_a_pack_asked_or_done_is_not_asked_again(self) -> None:
        for packed_in in (0.0, 20.0):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(packed_in))
            self.assertEqual(res.fetch, {("j", "B", "mac2"): LOCAL_HOST})
            self.assertEqual(res.packs, [])
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {packed_in + 30.0})

    def test_a_build_sooner_than_a_fetch_is_built(self) -> None:
        res = _plan([_backlog()], _workers("mac2"), build_s=60.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {})
        self.assertEqual(res.packs, [])

    def test_a_pack_asked_and_not_started_is_not_asked_again_and_counts_its_estimate(self) -> None:
        job = _backlog()
        job["shards"].append({"shard_id": pack_id("B", LOCAL_HOST), "state": "pending", "ready_at": 900.0,
                              "instance_of": "B"})
        res = _plan([job], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None),
                    learned={"queue-archive:pack": 100.0})
        self.assertEqual(res.fetch, {("j", "B", "mac2"): LOCAL_HOST})
        self.assertEqual(res.packs, [])
        self.assertEqual({p["ready_s"] for p in res.placed.values()}, {130.0})

    def test_the_choice_follows_the_learned_fetch_and_pack_not_the_first_estimates(self) -> None:
        # Control: with the first estimates (60 + 30 s) a fetch beats the 600 s build; with the
        # fetch rows' history (700 s), or the pack rows' (900 s), building is sooner.
        for learned in ({"queue-archive:unpack": 700.0}, {"queue-archive:pack": 900.0}):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None), learned=learned)
            self.assertEqual((res.fetch, res.packs), ({}, []), learned)
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0}, learned)
        res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None),
                    learned={"queue-archive:unpack": 200.0, "queue-archive:pack": 100.0})
        self.assertEqual(res.fetch, {("j", "B", "mac2"): LOCAL_HOST})
        self.assertEqual({p["ready_s"] for p in res.placed.values()}, {300.0})

    def test_the_fetch_estimate_is_the_fetching_hosts(self) -> None:
        # The fetch takes 700 s on mac2 and 20 s on mac3 (per host, as the predictor's estimates):
        # mac3 fetches, mac2 builds.
        def estimate(history: History, c: Any, worker: str | None) -> Any:
            got = default_plan_estimate(history, c.spec)
            if c.spec["key_exact"] == "queue-archive:unpack":
                return dataclasses.replace(got, expected_s={"mac2": 700.0, "mac3": 20.0}[str(worker)])
            return got
        for host, fetch, ready_s in (("mac2", {}, 600.0), ("mac3", {("j", "B", "mac3"): LOCAL_HOST}, 80.0)):
            res = _plan([_backlog()], _workers(host), build_s=600.0, fetch_from=_from_home(None), estimate=estimate)
            self.assertEqual(res.fetch, fetch, host)
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {ready_s}, host)

    def test_without_a_source_or_with_transfer_off_it_builds(self) -> None:
        for fetch_from in (None, lambda j, b, h: None):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=fetch_from)
            self.assertEqual(res.host_builds, [("j", "B", "mac2")])
            self.assertEqual((res.fetch, res.packs), ({}, []))
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0})


if __name__ == "__main__":
    unittest.main()
