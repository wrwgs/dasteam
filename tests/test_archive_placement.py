# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Archive transfer in the plan (docs/scheduling.md, "Archive transfer"): a host that lacks a build's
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
from dasteam.queue.archive import first_estimate_s
from dasteam.queue.scheduler import (Accounts, History, PlanResult, WorkerView, default_plan_estimate,
                                     pack_id, plan)

from test_shard_placement import NOW, WS, _history, _job, _running, _spec, _view
from cluster import COORDINATOR


def _runs(key: str, wall_s: float) -> list[dict[str, Any]]:
    return [{"key_exact": key, "key_family": key, "anon_gib": 0.5, "mean_gib": None, "mean_cores": 1.0,
             "wall_s": wall_s, "exit_code": 0, "recorded_at": NOW - 100.0 + i} for i in range(5)]


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], *, build_s: float, fetch_from: Any,
          learned: dict[str, float] | None = None, estimate: Any = None) -> PlanResult:
    """`learned`: past runs of a command key, by their time. Where the builds' outputs are is the
    jobs' `build_hosts` rows (`_backlog`: on the coordinator)."""
    history = _history(build_s)
    if learned:
        history = History(history.rows + [r for k, s in learned.items() for r in _runs(k, s)])
    more = {} if fetch_from is None else {"fetch_from": fetch_from}
    if estimate is not None:
        more["estimate"] = lambda c, w: estimate(history, c, w)
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], accounts=Accounts(), history=history,
                cfg=QueueConfig(max_starts_per_tick=0, archive_transfer=True), now=NOW, workers=workers, **more)


def _from_home(packed_in: float | None) -> Any:
    """Outputs built on the coordinator, which may ship them; `packed_in` as `fetch_from` gives it."""
    return lambda j, b, h: (COORDINATOR, packed_in) if h != COORDINATOR else None


def _workers(*names: str) -> list[WorkerView]:
    # The coordinator has 21 of 22 cores busy for 30 minutes: 1 free core for a 1-core pack,
    # while 2-core backlog tasks wait 30 minutes there; the other workers are free.
    return [_view(COORDINATOR, 22.0, _running(COORDINATOR, 21, ends_in_s=1800.0)),
            *[_view(n, 16.0) for n in names]]


def _backlog(n: int = 40, out_bytes: int | None = None, bound: bool = False, via: str | None = None,
             output: str = f"{WS}/out", defaulted: bool = False, task_cores: int = 2) -> dict[str, Any]:
    """`out_bytes`: the bytes of B's outputs on the coordinator, as B recorded them (None: unknown);
    `bound`: B's outputs are bound to the path they were built at (`bound_outputs`);
    `output`: what B writes; `defaulted`: B declared no outputs, `output` is the default."""
    build = {**_spec("B", kind="build", writes=[output]), **({"bound_outputs": True} if bound else {}),
             **({"outputs_defaulted": True} if defaulted else {})}
    job = _job("j", [build, *[_spec(f"T{i}", cores=task_cores, after=["B"]) for i in range(n)]],
               states={"B": "done"})
    job["build_hosts"] = [{"build_id": "B", "host": COORDINATOR, "state": "done", "source": "tree1", "via": via,
                           "out_bytes": out_bytes}]
    return job


# The first estimates of a pack and a fetch of outputs of unknown size (`archive.first_estimate_s`).
PACK_S = first_estimate_s("pack", None)
FETCH_S = first_estimate_s("fetch", None)


def _ready(res: PlanResult) -> set[float]:
    return {p["ready_s"] for p in res.placed.values()}


class TestPressureRoutes(unittest.TestCase):
    def run_route(self, *, build: float, fetch: float, pending: bool = False, reserve: float = 4,
                  source_reserve: float | None = None, packed_in: float | None = 0.0) -> PlanResult:
        job = _backlog(1)
        job["manifest"]["shards"][1]["pools"] = {"exclusive": 1}
        job["manifest"]["pin"] = {"host": "vm", "reason": "only destination"}
        if pending:
            job["build_hosts"].append({"build_id": "B", "host": "vm", "state": "pending",
                                        "run": "B@vm", "via": f"fetch:{COORDINATOR}"})

        def estimate(history: History, c: Any, worker: str | None) -> Any:
            got = default_plan_estimate(history, c.spec)
            size = fetch if c.is_fetch else 8 if c.spec.get("archive") == "pack" else build if c.shard_id == "B" else 1
            return dataclasses.replace(got, typical_gib=size, bound_gib=size, mean_gib=size,
                                       expected_s=1.0 if c.shard_id == "B" else 5.0)

        vm = _view("vm", 16, allow_exclusive=True, avail_room_gib=10, pressure_reserve_gib=reserve)
        workers = [vm]
        if source_reserve is not None:
            workers.append(_view(COORDINATOR, 16, avail_room_gib=10, pressure_reserve_gib=source_reserve))
        small = _job("k", [_spec("small")])
        small["manifest"]["pin"] = job["manifest"]["pin"]
        return _plan([job, small], workers, build_s=1, fetch_from=_from_home(packed_in), estimate=estimate)

    def test_pending_fetch_waits_on_unstarted_pack_only(self) -> None:
        def pending(reserve, packed_in):
            return self.run_route(build=1, fetch=1, pending=True, reserve=0,
                                  source_reserve=reserve, packed_in=packed_in)

        res = pending(4, None)
        self.assertEqual(res.blocked_reasons[("j", "T0")], "mem")
        self.assertEqual((res.draining, res.aged_hold_for, res.build_failed), ([], None, []))
        self.assertEqual([(c.shard_id, c.worker) for c in res.starts], [("small", "vm")])
        for reserve, packed_in in ((0, None), (4, 0.0), (4, 2.0)):
            active = pending(reserve, packed_in)
            self.assertEqual(active.draining, ["vm"])
            self.assertEqual(active.build_failed, [])
            self.assertEqual(active.placed[("j", "T0")]["ready_s"], 5 + (5 if packed_in is None else packed_in))

    def test_pressure_selects_the_route_that_fits(self) -> None:
        res = self.run_route(build=8, fetch=1)
        self.assertEqual(res.fetch, {("j", "B", "vm"): COORDINATOR})
        self.assertEqual(res.build_failed, [])
        local = self.run_route(build=1, fetch=8)
        self.assertEqual((local.host_builds, local.fetch), ([("j", "B", "vm")], {}))

    def test_pending_fetch_cannot_be_replaced_by_a_small_build(self) -> None:
        res = self.run_route(build=1, fetch=8, pending=True)
        self.assertEqual(res.blocked_reasons[("j", "T0")], "mem")
        self.assertEqual((res.draining, res.aged_hold_for, res.build_failed), ([], None, []))
        self.assertEqual([c.shard_id for c in res.starts], ["small"])
        cleared = self.run_route(build=1, fetch=8, pending=True, reserve=0)
        self.assertEqual(cleared.draining, ["vm"])
        self.assertEqual(cleared.placed[("j", "T0")]["ready_s"], 5.0)


class TestFetchOrBuild(unittest.TestCase):
    def test_a_fetch_sooner_than_a_build_is_chosen_and_asks_one_pack(self) -> None:
        res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR})
        self.assertEqual(res.packs, [("j", "B", COORDINATOR)])
        # Ready after the pack's and the fetch's first estimates, not the 600 s build.
        self.assertEqual(_ready(res), {round(PACK_S + FETCH_S, 1)})

    def test_a_build_whose_outputs_are_bound_to_their_path_is_built_not_fetched(self) -> None:
        # The same backlog as above, where a fetch is sooner: bound outputs are never fetched, so
        # no pack is asked and the build runs on the host that needs them, at its own time.
        res = _plan([_backlog(bound=True)], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {})
        self.assertEqual(res.packs, [])
        self.assertEqual(_ready(res), {600.0})

    def test_a_build_whose_output_is_the_whole_repository_is_built_not_fetched(self) -> None:
        # Its checkout, not what it produced.
        res = _plan([_backlog(output=WS)], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual((res.fetch, res.packs), ({}, []))
        self.assertEqual(_ready(res), {600.0})

    def test_a_build_that_declared_no_outputs_is_built_not_fetched(self) -> None:
        # Its default output below the repository's root (a workspace that is a subdirectory).
        res = _plan([_backlog(defaulted=True)], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual((res.fetch, res.packs), ({}, []))
        self.assertEqual(_ready(res), {600.0})

    def test_a_bound_build_held_via_key_is_built_not_fetched(self) -> None:
        # Same bound build when the source row holds outputs via a key match (via='key'):
        # a consumer on another host still builds there, with no pack and no fetch.
        res = _plan([_backlog(bound=True, via="key")], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {})
        self.assertEqual(res.packs, [])
        self.assertEqual(_ready(res), {600.0})

    def test_a_bound_build_packed_or_packing_elsewhere_is_still_built(self) -> None:
        for packed_in in (0.0, 20.0):
            res = _plan([_backlog(bound=True)], _workers("mac2"), build_s=600.0, fetch_from=_from_home(packed_in))
            self.assertEqual(res.fetch, {})
            self.assertEqual(res.packs, [])
            self.assertEqual(res.host_builds, [("j", "B", "mac2")])

    def test_two_hosts_asking_once_get_one_pack(self) -> None:
        res = _plan([_backlog(80)], _workers("mac2", "mac3"), build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(sorted(res.host_builds), [("j", "B", "mac2"), ("j", "B", "mac3")])
        self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR, ("j", "B", "mac3"): COORDINATOR})
        self.assertEqual(res.packs, [("j", "B", COORDINATOR)])

    def test_a_pack_asked_or_done_is_not_asked_again(self) -> None:
        for packed_in in (0.0, 20.0):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(packed_in))
            self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR})
            self.assertEqual(res.packs, [])
            self.assertEqual(_ready(res), {round(packed_in + FETCH_S, 1)})

    def test_a_build_sooner_than_a_fetch_is_built(self) -> None:
        res = _plan([_backlog()], _workers("mac2"), build_s=20.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {})
        self.assertEqual(res.packs, [])

    def test_the_first_estimates_follow_the_bytes_of_the_outputs(self) -> None:
        # A 20 s build: outputs of unknown size (as the measured 9.28 GB) are sooner built; a few
        # megabytes are sooner fetched; 30 GB are sooner built again.
        for out_bytes, fetched in ((None, False), (5_000_000, True), (30_000_000_000, False)):
            res = _plan([_backlog(out_bytes=out_bytes)], _workers("mac2"), build_s=20.0, fetch_from=_from_home(None))
            self.assertEqual(bool(res.fetch), fetched, out_bytes)
            ready = (first_estimate_s("pack", out_bytes) + first_estimate_s("fetch", out_bytes)) if fetched else 20.0
            self.assertEqual(_ready(res), {round(ready, 1)}, out_bytes)

    def test_a_pack_asked_and_not_started_is_not_asked_again_and_counts_its_estimate(self) -> None:
        job = _backlog()
        job["shards"].append({"shard_id": pack_id("B", COORDINATOR), "state": "pending", "ready_at": 900.0,
                              "instance_of": "B"})
        res = _plan([job], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None),
                    learned={"queue-archive:pack": 100.0})
        self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR})
        self.assertEqual(res.packs, [])
        self.assertEqual(_ready(res), {round(100.0 + FETCH_S, 1)})

    def test_the_choice_follows_the_learned_fetch_and_pack_not_the_first_estimates(self) -> None:
        # Control: with the first estimates a fetch beats the 600 s build; with the
        # fetch rows' history (700 s), or the pack rows' (900 s), building is sooner.
        for learned in ({"queue-archive:fetch": 700.0}, {"queue-archive:pack": 900.0}):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None), learned=learned)
            self.assertEqual((res.fetch, res.packs), ({}, []), learned)
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0}, learned)
        res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None),
                    learned={"queue-archive:fetch": 200.0, "queue-archive:pack": 100.0})
        self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR})
        self.assertEqual({p["ready_s"] for p in res.placed.values()}, {300.0})

    def test_the_fetch_estimate_is_the_fetching_hosts(self) -> None:
        # The fetch takes 700 s on mac2 and 20 s on mac3 (per host, as the predictor's estimates):
        # mac3 fetches, mac2 builds.
        def estimate(history: History, c: Any, worker: str | None) -> Any:
            got = default_plan_estimate(history, c.spec)
            if c.spec["key_exact"] == "queue-archive:fetch":
                return dataclasses.replace(got, expected_s={"mac2": 700.0, "mac3": 20.0}[str(worker)])
            return got
        for host, fetch, ready_s in (("mac2", {}, 600.0), ("mac3", {("j", "B", "mac3"): COORDINATOR}, round(PACK_S + 20.0, 1))):
            res = _plan([_backlog()], _workers(host), build_s=600.0, fetch_from=_from_home(None), estimate=estimate)
            self.assertEqual(res.fetch, fetch, host)
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {ready_s}, host)

    def test_without_a_source_or_with_transfer_off_it_builds(self) -> None:
        for fetch_from in (None, lambda j, b, h: None):
            res = _plan([_backlog()], _workers("mac2"), build_s=600.0, fetch_from=fetch_from)
            self.assertEqual(res.host_builds, [("j", "B", "mac2")])
            self.assertEqual((res.fetch, res.packs), ({}, []))
            self.assertEqual({p["ready_s"] for p in res.placed.values()}, {600.0})

    def test_a_congested_source_host_adds_its_wait_to_fetch_and_builds_when_sooner(self) -> None:
        # Coordinator is completely full for 1800 s (no free core for the pack): waiting 1800 s to
        # pack is slower than a 600 s local build on mac2, so mac2 builds locally instead.
        full = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
                _view("mac2", 16.0)]
        res = _plan([_backlog(1)], full, build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual((res.fetch, res.packs), ({}, []))
        self.assertEqual(_ready(res), {600.0})

        # When one 1-core shard on coordinator finishes in 50 s, pack waits 50 s: fetch finishes
        # at 50 + PACK_S + FETCH_S < 600 s, so mac2 fetches and includes the 50 s source wait.
        partial = [_view(COORDINATOR, 22.0, [
            *_running(COORDINATOR, 21, ends_in_s=1800.0),
            *_running(COORDINATOR, 1, ends_in_s=50.0),
        ]), _view("mac2", 16.0)]
        res2 = _plan([_backlog(1)], partial, build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res2.fetch, {("j", "B", "mac2"): COORDINATOR})
        self.assertEqual(res2.packs, [("j", "B", COORDINATOR)])
        self.assertEqual(_ready(res2), {round(50.0 + PACK_S + FETCH_S, 1)})

    def test_a_throttled_source_host_adds_floor_wait_and_external_backpressure_never_fails_shard(self) -> None:
        # Coordinator has 1 free core but is cpu_throttled until its shards end in 200 s:
        # 200 s + pack + fetch > 60 s local build, so mac2 builds locally.
        throttled = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 21, ends_in_s=200.0), backpressure="cpu_throttled"),
                     _view("mac2", 16.0)]
        res = _plan([_backlog(1)], throttled, build_s=60.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual((res.fetch, res.packs), ({}, []))
        self.assertEqual(_ready(res), {60.0})

        # External backpressure on source with nothing running (floor = inf): falls back to local
        # build and never marks the task `host-build-failed` even when a pending fetch row exists.
        job = _backlog(1, out_bytes=5_000_000)
        job["manifest"]["pin"] = {"host": "mac2", "reason": "test external backpressure fallback"}
        job["build_hosts"].append({"build_id": "B", "host": "mac2", "state": "pending",
                                   "run": "B@mac2", "via": f"fetch:{COORDINATOR}"})
        ext_bp = [_view(COORDINATOR, 22.0, [], backpressure="reclaim"), _view("mac2", 16.0)]
        res2 = _plan([job], ext_bp, build_s=60.0, fetch_from=_from_home(None))
        self.assertEqual(res2.build_failed, [])
        self.assertEqual(res2.placed[("j", "T0")]["host"], "mac2")
        self.assertEqual(res2.placed[("j", "T0")]["ready_s"], 60.0)

    def test_ready_pack_placed_ahead_does_not_double_count_its_own_wait(self) -> None:
        # B#pack@coordinator is ready earlier than T0 and takes coordinator's 1 free core in the
        # pass; T0 must see pack_s + fetch_s (10 s), not 2*pack_s + fetch_s (15 s).
        job = _backlog(1, out_bytes=5_000_000)
        pid = pack_id("B", COORDINATOR)
        job["shards"].insert(0, {
            "shard_id": pid, "instance_of": "B", "state": "ready", "ready_at": 800.0,
            "archive_source": "tree1", "archive_bytes": 5_000_000,
        })
        res = _plan([job], _workers("mac2"), build_s=600.0, fetch_from=_from_home(None),
                    learned={"queue-archive:pack": 5.0, "queue-archive:fetch": 5.0})
        self.assertEqual(res.placed[("j", "T0")]["host"], "mac2")
        self.assertEqual(res.placed[("j", "T0")]["ready_s"], 10.0)


if __name__ == "__main__":
    unittest.main()
