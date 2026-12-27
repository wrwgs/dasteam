# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Why a host takes no work: the plan counts, per host, the ready shards it could take, those
whose host it is, those it starts, and why each other one does not start there
(`PlanResult.host_waits`); the dispatcher logs it as the `host_waits` event when it changes, at
most once per `HOST_WAITS_EVERY_TICKS` ticks (docs/scheduling.md, "Why a machine takes no work"). It is
for the log only: it changes no decision (the decisions of `SCENARIOS` seeded scenarios are
recorded in `host_waits_decisions_main.json`, by `record_main_decisions`; the planner before the
summary decided the same). The record was made again when the whole-job placement went, on the
same scenarios (the draw that bound a job to a host now marks it running): of 300 scenarios 210
decide as before, and each of the 90 that changed has a job with builds, which the old plan placed
as one unit (in 70 of them bound to a host); of 2,102 start and wait entries 264 changed, 220 of
them of such jobs and 44 of jobs beside them on the hosts those units no longer hold. It was made
again when every shard on a worker came to run in a checkout of its job's commit, on the same
scenarios (the draw of the kinds a worker accepted is kept), each job of index j in scenario s
having a commit unless (s + j) % 5 == 0: with every job given a commit, 75 scenarios change (161 of
2,064 start and wait entries): 29 have a worker without checkouts, which now takes nothing, and 46
only workers with them, which now take every kind of shard and no job runs in the shared
workspace; the commit-less jobs, which only the coordinator takes, then change 33 scenarios
(51 entries), 3 of them not among the 75: 78 scenarios and 197 entries in all. It was made again
when no shard came to be bound to the coordinator by where it reads or writes (submit
refuses a job without a commit, a shard outside the job's repositories and a writer whose writes
cannot come back): a job with a commit records its writes as submit does, and the draw of a build
outside the job's repositories is kept but places it inside; 78 scenarios change (313 of 2,064
start and wait entries), 74 of them with a writing task of a job with a commit, which ran only
on the coordinator as one of a job from before results, and 4 with only builds. It was made
again when writes came to exclude each other only within one job's tree on one host: 96 scenarios
change (576 of 2,064 start and wait entries), 88 with a shard that waited for another job's
writer, and 8 where the held shard of an aged hold, or a shard after it, waited on one. It was made
again when the dispatcher stopped planning a host of its own and the coordinator's worker became
a worker like any other (`coordinator`, with checkouts): 197 scenarios change, 74 of them only by
the name of the host (`__local__`) and the tree of its starts (`home`), and 123 (312 of 2,064
start and wait entries) with a job without a commit, which only the dispatcher's host took and
which now waits for no worker (`no-worker`). It was made again when the jobs of one source
identity came to share a checkout on a host (`checkout_key`): 4 scenarios change (4 of 2,064
start and wait entries), each a build whose writes meet those of another job's build of the same
commit in the checkout they now share, which waits for that writer (`writes`, or
`aged-hold-writes`) instead of for memory or the aged hold. It was made again when the plan came
to start one build of a key per checkout and tick, in its own order (`same-key-build`): 6
scenarios change (6 of 2,064 entries), each a build of the same command and outputs as another
job's of the same commit that the plan starts in that tick, which now waits for that build
instead of for memory or pacing; no start changes. It was made again when placement replaced
average core drain with timeline `_cores_wait_s` (0 when cores are free now, else earliest end
of running and placed-ahead work freeing them, with exact finish ties broken by remaining free
cores in the pass): 31 of 300 scenarios change (6 with strictly more starts, 12 with the same
started set, and 13 where some shard starts later — 6 of them because a higher-priority shard
now wins the free cores or slot, and the rest from accurate completion waves or remaining-free-cores
tie-breaking). It was made again when shards of approved `high` jobs came to be taken before those
of every other class whatever their team had used: 9 scenarios change (15 of 2,064 start and wait
entries), each with a `high` job beside one of another class; 4 start more `high` shards, none
fewer, and 5 change only the reasons of shards that wait. It was made again when a shard came to wait
for a drain (`drain-for-exclusive`) exactly when a host that may run it drains: 54 scenarios change
(108 of 2,064 start and wait entries), all in the reason alone: 24 shards placed on a draining host
said `no-worker`, and 84 of jobs without a commit, which no host may run, named the drain. It was made again when
`aged-hold` came to name only a shard that had room: 5 scenarios change (19 of 2,064 start and wait
entries), all in the reason alone: 12 now wait for `cpu` and 7 for `mem`. It was made again when a plan
that starts the oldest shard by its age came to hold room for the next one: 23 scenarios change, all from
no hold to one, with the same starts in 22 (in 197 a shard says `aged-hold-writes` for `writes`). In 120 `j4/s2`
no longer starts: it waits for the hold of the `high` `j1/s1`, as it did in a plan that starts none by age."""

from __future__ import annotations

import json
import os
import random
import tempfile
import unittest
from pathlib import Path
from typing import Any

from dasteam.config import QueueConfig, load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import HOST_WAITS_EVERY_TICKS, Dispatcher
from dasteam.queue.scheduler import Accounts, History, PlanResult, RunningShardView, WorkerView, plan
from dasteam.store.db import LocalStore
from cluster import COORDINATOR

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

NOW = 1000.0
WS = "/ws"
SCENARIOS = 300
FIXTURE = Path(__file__).parent / "host_waits_decisions_main.json"


def _spec(sid: str, *, kind: str = "task", cores: int = 2, mem_gib: float = 2.0, writes: list[str] | None = None,
          pools: dict[str, int] | None = None, requires: list[str] | None = None, cwd: str = WS,
          after: list[str] | None = None) -> dict[str, Any]:
    if kind == "build" and not writes:
        # Keep independently generated builds on distinct outputs; validated builds always have a set.
        writes = [f"{cwd}/{sid}"]
    return {"id": sid, "kind": kind, "cmd": ["echo", sid], "cwd": cwd, "cores": cores, "expected_s": 60.0,
            "mem_gib": mem_gib, "writes": writes or [], "pools": pools or {}, "after": after or [],
            "requires": requires or [], "key_exact": f"cmd:{sid}", "key_family": f"fam:{sid}"}


def _job(jid: str, specs: list[dict[str, Any]], *, states: list[str] | None = None, prio: str = "medium",
         ready_at: float = 900.0, running: bool = False, who: str = "alice", commit: bool = True) -> dict[str, Any]:
    """`commit`: the job's workspace is a commit on the git server, as submit records it with the
    shards' writes relative to it (a worker runs a shard only in a checkout of one)."""
    states = states or ["ready"] * len(specs)
    manifest: dict[str, Any] = {"workspace": WS, "shards": specs}
    if commit:
        manifest["source"] = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS,
                              "writes": {s["id"]: list(s["writes"]) for s in specs}}
    return {"id": jid, "state": "running" if running else "queued", "prio": prio, "who": who, "team": "default",
            "created_at": ready_at, "manifest": manifest,
            "shards": [{"shard_id": s["id"], "state": st, "ready_at": ready_at} for s, st in zip(specs, states)]}


def _view(name: str, *, running: list[RunningShardView] | None = None, **kw: Any) -> WorkerView:
    running = running or []
    args: dict[str, Any] = dict(
        name=name, allow_exclusive=name == COORDINATOR, checkouts=True,
        cpu_budget=16.0, cpu_used=sum(r.counted_cores for r in running), avail_room_gib=24.0,
        running=running)
    args.update(kw)
    return WorkerView(**args)


def _running(jid: str, worker: str, *, cores: float = 2.0, mem_gib: float = 1.0, writes: list[str] | None = None,
             pools: dict[str, int] | None = None, ends_in_s: float = 60.0) -> RunningShardView:
    return RunningShardView(job_id=jid, shard_id="r", who="bob", team="default", prio="medium", writes=writes or [],
                            pools=pools or {}, bound_gib=mem_gib, mem_gib=mem_gib, counted_cores=cores,
                            started_at=NOW - 10.0, expected_s=10.0 + ends_in_s, worker=worker)


def _plan(jobs: list[dict[str, Any]], workers: list[WorkerView], cfg: QueueConfig | None = None,
          history: History | None = None) -> PlanResult:
    return plan(jobs=jobs, running=[r for w in workers for r in w.running], accounts=Accounts(),
                history=history or History(), cfg=cfg or QueueConfig(max_starts_per_tick=8), now=NOW, workers=workers)


def _scenario(seed: int) -> tuple[list[dict[str, Any]], list[WorkerView], QueueConfig]:
    """A seeded plan input over the coordinator's worker and up to two others, mixing what decides
    where a shard may start: capabilities, writes, the exclusive
    pool, backpressure, pacing, aging, job caps, memory and CPU."""
    rng = random.Random(seed)
    names = [COORDINATOR, *["mac2", "mac3"][: rng.randint(0, 2)]]
    writes_pool = [[], [], ["a"], ["b"], ["a", "b"]]
    views: list[WorkerView] = []
    for n, name in enumerate(names):
        running = [_running(f"r{n}{i}", name, cores=rng.choice([1.0, 2.0, 4.0]), mem_gib=rng.choice([1.0, 4.0]),
                            writes=rng.choice(writes_pool), ends_in_s=rng.choice([5.0, 60.0, 600.0]),
                            pools={"exclusive": 1} if name == COORDINATOR and rng.random() < 0.1 else None)
                   for i in range(rng.randint(0, 3))]
        views.append(_view(
            name, running=running, cpu_budget=float(rng.choice([2, 4, 8, 16])),
            avail_room_gib=float(rng.choice([2, 6, 24])),
            backpressure=rng.choice([None, None, None, None, "cpu_throttled", "reclaim"]),
            max_starts=rng.choice([None, 1, 2, 0]),
            capabilities=frozenset(rng.choice([[], ["torch"]])),
            checkouts=True if name == COORDINATOR else rng.random() < 0.6))
        # The draw of the shard kinds a worker accepted before every shard ran in a checkout, so
        # that the scenarios stay those of the record.
        if name != COORDINATOR:
            rng.choice([["task"], ["task", "build"], ["build"]])
    jobs: list[dict[str, Any]] = []
    for j in range(rng.randint(1, 8)):
        n_shards = rng.choice([1, 1, 2, 3])
        specs = []
        for k in range(n_shards):
            kind = rng.choice(["task", "task", "build"])
            cores, mem_gib = rng.choice([1, 2, 4, 8]), rng.choice([0.5, 2.0, 8.0, 16.0])
            writes, requires = rng.choice(writes_pool), ["torch"] if rng.random() < 0.2 else None
            pools = {"exclusive": 1} if rng.random() < 0.05 else None
            # The draw of a build's working directory outside the job's repositories, which submit
            # now refuses, so that the scenarios stay those of the record.
            if kind == "build":
                rng.random()
            specs.append(_spec(f"s{k}", kind=kind, cores=cores, mem_gib=mem_gib, writes=writes, requires=requires,
                               pools=pools, after=[f"s{k - 1}"] if k and rng.random() < 0.3 else None))
        states = ["pending" if s["after"] else "ready" for s in specs]
        # Running (it has started) one time in 3 + len(names): the draw that chose the host such a
        # job was bound to before every shard was placed on its own, so the scenarios stay the same.
        running = rng.randrange(3 + len(names)) >= 3
        jobs.append(_job(f"j{j}", specs, states=states, prio=rng.choice(["high", "medium", "medium", "low"]),
                         ready_at=float(rng.choice([100, 500, 700, 950])), running=running,
                         who=rng.choice(["alice", "bob", "carol"]), commit=(seed + j) % 5 != 0))
    cfg = QueueConfig(max_starts_per_tick=rng.choice([0, 2, 4, 8]), aging_s=float(rng.choice([180, 450])),
                      job_cap=rng.choice([None, None, 2, 3]))
    return jobs, views, cfg


def _decisions(res: PlanResult) -> dict[str, Any]:
    """What the plan decides, as JSON: its starts (host and tree), wait reasons, aged hold and
    drain."""
    return json.loads(json.dumps({
        "starts": [[c.job_id, c.shard_id, c.worker, c.tree] for c in res.starts],
        "blocked": sorted([j, s, why] for (j, s), why in res.blocked_reasons.items()),
        "aged_hold_for": res.aged_hold_for,
        "shadow_s": res.shadow_s,
        "draining": res.draining,
    }, sort_keys=True))


def record_main_decisions() -> None:
    """Write the fixture: run with the planner the decisions are to be kept from."""
    FIXTURE.write_text(json.dumps([_decisions(_plan(*_scenario(seed))) for seed in range(SCENARIOS)],
                                  separators=(",", ":")) + "\n")


class TestPlanDecidesAsBefore(unittest.TestCase):
    def test_seeded_scenarios_decide_as_recorded(self) -> None:
        main = json.loads(FIXTURE.read_text())
        self.assertEqual(len(main), SCENARIOS)
        for seed in range(SCENARIOS):
            self.assertEqual(_decisions(_plan(*_scenario(seed))), main[seed], f"scenario {seed}")

    def test_the_scenarios_reach_the_reasons_the_summary_tells_apart(self) -> None:
        reasons: set[str] = set()
        for seed in range(SCENARIOS):
            for entry in _plan(*_scenario(seed)).host_waits["hosts"].values():
                reasons.update(entry["why"])
        # `bound-to-other-host` comes only from an instance row (`B@H`), which the scenarios do not
        # make: `test_each_host_counts_what_it_could_take_and_why_it_took_none` reaches it.
        for why in ("needs:torch", "target-other-host", "cpu", "mem",
                    "writes", "pace", "cpu_throttled", "reclaim", "jobcap", "no-commit", "no-checkouts"):
            self.assertIn(why, reasons)


class TestHostWaitsSummary(unittest.TestCase):
    def test_each_host_counts_what_it_could_take_and_why_it_took_none(self) -> None:
        # The coordinator has torch and 2.5 free cores; mac2 has no torch and 16 free cores.
        local = _view(COORDINATOR, cpu_budget=2.5, capabilities=frozenset({"torch"}))
        mac2 = _view("mac2", checkouts=True)
        # The instance of build x on the coordinator (`x@coordinator`) runs only there.
        bound = _job("bound", [_spec("x", kind="build", cores=8)], states=["done"], ready_at=300.0)
        bound["shards"].append({"shard_id": f"x@{COORDINATOR}", "instance_of": "x", "state": "ready", "ready_at": 300.0})
        jobs = [
            _job("torch", [_spec("t", cores=2, requires=["torch"])], ready_at=100.0),
            _job("build", [_spec("b", kind="build", cores=2)], ready_at=200.0),
            bound,
            _job("free", [_spec("f", cores=1)], ready_at=400.0),
        ]
        res = _plan(jobs, [local, mac2])
        started = {(c.job_id, c.worker) for c in res.starts}
        self.assertEqual(started, {("torch", COORDINATOR), ("build", "mac2"), ("free", "mac2")})
        self.assertEqual(res.blocked_reasons, {("bound", f"x@{COORDINATOR}"): "cpu"})
        hw = res.host_waits
        self.assertEqual(hw["ready"], [4, 13.0])
        self.assertEqual(hw["untargeted"], [0, 0.0])
        self.assertEqual(hw["hosts"][COORDINATOR], {
            "eligible": [4, 13.0], "target": [2, 10.0], "started": [1, 2.0],
            "why": {"cpu": [1, 8.0], "target-other-host": [2, 3.0]}})
        self.assertEqual(hw["hosts"]["mac2"], {
            "eligible": [2, 3.0], "target": [2, 3.0], "started": [2, 3.0],
            "why": {"bound-to-other-host": [1, 8.0], "needs:torch": [1, 2.0]}})

    def test_counts_the_history_estimate_instead_of_the_declaration(self) -> None:
        spec = _spec("s", cores=8)
        history = History([{"key_exact": "cmd:s", "key_family": "fam:s", "anon_gib": 1.0,
                            "mean_gib": None, "mean_cores": 2.0, "wall_s": 30.0,
                            "exit_code": 0, "recorded_at": 0.0}])
        res = _plan([_job("j", [spec])], [_view(COORDINATOR)], history=history)
        self.assertEqual(res.host_waits["ready"], [1, 2.0])
        self.assertEqual(res.host_waits["hosts"][COORDINATOR], {
            "eligible": [1, 2.0], "target": [1, 2.0], "started": [1, 2.0], "why": {}})

    def test_a_job_not_weighed_has_no_target(self) -> None:
        # At the job cap nothing new is weighed: the waiting job has no host to start on.
        local = _view(COORDINATOR, running=[_running("r", COORDINATOR)])
        res = _plan([_job("j", [_spec("s", cores=3)])], [local], QueueConfig(job_cap=1))
        self.assertEqual(res.host_waits, {"ready": [1, 3.0], "untargeted": [1, 3.0], "hosts": {
            COORDINATOR: {"eligible": [1, 3.0], "why": {"jobcap": [1, 3.0]}}}})

    def test_no_ready_shards(self) -> None:
        res = _plan([], [_view(COORDINATOR)])
        self.assertEqual(res.host_waits, {"ready": [0, 0.0], "untargeted": [0, 0.0], "hosts": {}})


def _metrics() -> HostMetrics:
    return HostMetrics(8, 8.0, 5.0, 95.0, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)


class TestHostWaitsEvent(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def logged(self) -> list[dict[str, Any]]:
        lines = self.disp.events.path.read_text().splitlines() if self.disp.events.path.is_file() else []
        return [d for d in map(json.loads, lines) if d["ev"] == "host_waits"]

    def test_logged_when_it_changes_at_most_once_per_n_ticks(self) -> None:
        a = {"ready": [1, 2.0], "untargeted": [0, 0.0], "hosts": {"home": {"why": {"cpu": [1, 2.0]}}}}
        b = {"ready": [1, 2.0], "untargeted": [0, 0.0], "hosts": {"mac2": {"why": {"mem": [1, 2.0]}}}}
        self.disp._log_host_waits(1.0, a)  # the first is logged at once
        for t in range(2, 2 + HOST_WAITS_EVERY_TICKS):
            self.disp._log_host_waits(float(t), a)  # unchanged: not logged
        self.assertEqual([d["t"] for d in self.logged()], [1.0])
        self.assertEqual(self.logged()[0]["hosts"], {"home": {"why": {"cpu": [1, 2.0]}}})
        self.disp._log_host_waits(20.0, b)  # changed, after the N ticks: logged
        for t in range(21, 21 + HOST_WAITS_EVERY_TICKS - 1):
            self.disp._log_host_waits(float(t), a if t % 2 else b)  # changes within N ticks
        self.assertEqual([d["t"] for d in self.logged()], [1.0, 20.0])
        self.disp._log_host_waits(30.0, a)  # N ticks since the last: logged
        self.assertEqual([d["t"] for d in self.logged()], [1.0, 20.0, 30.0])

if __name__ == "__main__":
    unittest.main()
