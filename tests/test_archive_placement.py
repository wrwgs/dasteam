"""Archive transfer in the plan (docs/queue.md, "Archive transfer"): a host that lacks a build's
outputs fetches them as an archive packed on the host that built them when that is done sooner
than building them there; a pack is asked once per (job, build, source host), however many hosts
fetch it; without `fetch_from` (archive transfer off) the plan is A2's. Pure plans."""

from __future__ import annotations

import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.dispatcher import LOCAL_WORKER_NAME
from dasteam.queue.scheduler import LOCAL_HOST, Accounts, PlanResult, WorkerView, plan

from test_shard_placement import NOW, _history, _job, _running, _spec, _view


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, build_s: float, fetch_from: Any) -> PlanResult:
    more = {} if fetch_from is None else {"fetch_from": fetch_from}
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], cores_effective=32.0,
                outside_busy_cores=0.0, mem_headroom_gib=60.0, accounts=Accounts(), history=_history(build_s),
                cfg=QueueConfig(max_starts_per_tick=0, archive_transfer=True), now=NOW, workers=workers,
                host_builds=lambda j, b, h: ("done", 0.0) if h == LOCAL_HOST else None, **more)


def _from_home(packed_in: float | None) -> Any:
    """Outputs built on the dispatcher host, which may ship them; `packed_in` as `fetch_from` gives it."""
    return lambda j, b, h: (LOCAL_HOST, packed_in) if h != LOCAL_HOST else None


def _workers(*names: str) -> list[WorkerView]:
    # The dispatcher host is full for 30 minutes; the workers are free.
    return [_view(LOCAL_WORKER_NAME, 22.0, _running(LOCAL_WORKER_NAME, 22, ends_in_s=1800.0)),
            *[_view(n, 16.0) for n in names]]


def _backlog(n: int = 40) -> dict[str, Any]:
    return _job("j", [_spec("B", kind="build"), *[_spec(f"T{i}", after=["B"]) for i in range(n)]],
                states={"B": "done"})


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

    def test_without_a_source_or_with_transfer_off_it_builds(self) -> None:
        for fetch_from in (None, lambda j, b, h: None):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=fetch_from)
            self.assertEqual(res.host_builds, [("j", "B", "mac2")])
            self.assertEqual((res.fetch, res.packs), ({}, []))
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0})


if __name__ == "__main__":
    unittest.main()
