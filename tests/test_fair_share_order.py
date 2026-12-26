# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The fair-share loop checks a shard refused in a tick again at its end and after a start that may
have made room, not after each start (`_Plan._fair_share`). Reference: the loop that ranked and checked every waiting shard again after
each start. Both plan the same seeded random clusters, and must start the same shards on the same
workers in the same order and leave the same reasons on the others."""

from __future__ import annotations

import collections
import copy
import random
import unittest
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue import scheduler
from dasteam.queue.scheduler import (Accounts, CandidateShard, History, PlanEstimate, PlanResult, RunningShardView,
                                     WorkerView, plan)

NOW = 1_800_000_000.0
WS = "/ws"
# In 411 and 512 a start lowers what its host commits. In the last three it commits more, and yet
# another shard adds less than before: a check of the host's free memory alone does not see those.
SEEDS = [*range(600), 1470, 2743, 4377]


def every_shard_after_every_start(self: Any, held: CandidateShard | None, shadow_time: float) -> None:
    """The reference: `_Plan._fair_share` as it was until 2026-12-23 (6a51f21). It knows no held builds: none of these plans has any."""
    remaining = list(self.pool_cands)
    while remaining:
        # Re-rank by fair-share deficit (lower usage/weight ratio first, then priority, then ready_at)
        remaining.sort(key=self._fair_order)
        picked = None
        for c in remaining:
            if scheduler._at_job_cap(self.running_jobs, self.cfg) and c.job_id not in self.running_jobs:
                self.res.blocked_reasons[(c.job_id, c.shard_id)] = "jobcap"
                self.host_why.pop((c.job_id, c.shard_id), None)
                continue
            # A write conflict with an aged hold blocks same-or-lower priority in that landing tree.
            if (
                held is not None
                and (c.job_id, c.shard_id) != self.res.aged_hold_for
                and scheduler.PRIO_RANK[c.prio] >= scheduler.PRIO_RANK[held.prio]
            ):
                held_writes = held.writes
                if held_writes and scheduler._write_sets_conflict(
                    c.write_scope(), c.writes, held.write_scope(), held_writes,
                ):
                    self.res.blocked_reasons[(c.job_id, c.shard_id)] = "aged-hold-writes"
                    self.host_why.pop((c.job_id, c.shard_id), None)
                    continue
            chosen, why = self._pick_worker(c, holds=() if held is None else ((held, shadow_time),))
            if chosen is not None:
                self.res.blocked_reasons.pop((c.job_id, c.shard_id), None)
                picked = (c, chosen)
                break
            if why == "pace":
                self.res.blocked_reasons.setdefault((c.job_id, c.shard_id), "pace")
            else:
                self.res.blocked_reasons[(c.job_id, c.shard_id)] = why or "no-worker"

        if picked is None:
            break
        self._commit(picked[0], picked[1])
        remaining = [c for c in remaining if (c.job_id, c.shard_id) != (picked[0].job_id, picked[0].shard_id)]


def estimate(rng: random.Random, checkout: str | None) -> PlanEstimate:
    typical = rng.choice([0.25, 0.5, 1.0, 2.0, 4.0])
    bound = typical + rng.choice([0.0, 0.5, 2.0, 4.0])
    split = rng.random() < 0.4
    return PlanEstimate(
        typical_gib=typical, bound_gib=bound, mean_gib=rng.choice([None, typical / 2.0]),
        cores=rng.choice([0.25, 0.5, 1.0, 1.0, 2.0, 4.0]), expected_s=rng.choice([5.0, 30.0, 120.0, 900.0]),
        mapped_gib=None if checkout is None else rng.choice([0.0, 0.5, 2.0, 4.0]), checkout=checkout,
        combined_typical_gib=typical + 0.5 if split else None,
        combined_bound_gib=bound + rng.choice([0.0, 1.0, 3.0]) if split else None,
        combined_mean_gib=typical if split else None)


def cluster(seed: int) -> dict[str, Any]:
    """The arguments of one random plan."""
    rng = random.Random(seed)
    names = ["m0", "m1", "m2", "lab"][:rng.randrange(1, 5)]
    members = [("red", "ann"), ("red", "bob"), ("blue", "cyd"), ("blue", "dan"), ("green", "eve")]
    accounts = Accounts(aged_dispatches=rng.randrange(4))
    for team, who in members:
        if rng.random() < 0.7:
            accounts.debit(team=team, prio=rng.choice(["high", "medium", "low"]), who=who,
                           shard_s=rng.choice([1.0, 60.0, 4000.0]), now=NOW - rng.uniform(0.0, 1500.0))
    jobs: list[dict[str, Any]] = []
    running: list[RunningShardView] = []
    for j in range(rng.randrange(1, 9)):
        jid, (team, who) = f"j{j}", rng.choice(members)
        prio = rng.choice(["high", "medium", "medium", "low"])
        requires = ["lab"] if rng.random() < 0.15 else []
        shares = rng.random() < 0.4  # builds of one commit and recipe: one checkout, one key
        specs = []
        for i in range(rng.randrange(1, 9)):
            pools = {}
            if rng.random() < 0.15:
                pools = {rng.choice(["gpu", "licence"]): 1}
            elif rng.random() < 0.04:
                pools = {"exclusive": 1}
            kind = "build" if shares and i == 0 else "task"
            writes = [f"{WS}/built"] if kind == "build" else (
                [f"{WS}/{rng.choice(['a', 'a/b', 'c'])}"] if not shares and rng.random() < 0.3 else [])
            specs.append({"id": f"s{i}", "kind": kind, "cmd": ["build"] if kind == "build" else ["run", jid, str(i)],
                          "cwd": WS, "cores": 1, "expected_s": 30.0, "mem_gib": None, "writes": writes, "pools": pools,
                          "after": [], "requires": requires, "key_exact": f"{jid} {i}", "key_family": "f"})
        source = {"project": "ws", "commit": "0" * 40, "tree": ("5" if shares else str(j)) * 40, "root": WS,
                  "writes": {s["id"]: list(s["writes"]) for s in specs if s["kind"] != "build" and s["writes"]}}
        manifest: dict[str, Any] = {"workspace": WS, "source": source, "shards": specs}
        if rng.random() < 0.2:
            manifest["pin"] = {"host": rng.choice([*names, "away"])}
        states = [("running" if rng.random() < 0.2 else "ready") for _ in specs]
        jobs.append({"id": jid, "state": "running", "prio": prio, "who": who, "team": team, "created_at": NOW - 900,
                     "manifest": manifest, "shards": [
                         {"shard_id": s["id"], "state": state, "ready_at": NOW - rng.choice([1.0, 20.0, 200.0, 800.0])}
                         for s, state in zip(specs, states)]})
        key = scheduler.checkout_key(jobs[-1])
        for spec, state in zip(specs, states):
            if state == "running":
                e = estimate(rng, rng.choice([None, "tree"]))
                running.append(RunningShardView(
                    job_id=jid, shard_id=spec["id"], who=who, team=team, prio=prio, writes=list(spec["writes"]),
                    pools=dict(spec["pools"]), bound_gib=e.bound_gib, mem_gib=rng.choice([0.0, 0.25, 1.0]),
                    counted_cores=e.cores, started_at=NOW - rng.uniform(1.0, 60.0), expected_s=e.expected_s,
                    worker=rng.choice(names), typical_gib=e.typical_gib, mean_gib=e.mean_gib,
                    checkout=e.checkout and f"{jid}:{e.checkout}", mapped_gib=e.mapped_gib,
                    mapped_resident_gib=rng.choice([0.0, 1.0, 3.0]), combined_typical_gib=e.combined_typical_gib,
                    combined_bound_gib=e.combined_bound_gib, combined_mean_gib=e.combined_mean_gib, checkout_key=key))
    workers = []
    for name in names:
        here = [r for r in running if r.worker == name]
        workers.append(WorkerView(
            name=name, allow_exclusive=rng.random() < 0.5, checkouts=True, cpu_budget=rng.choice([2.0, 4.0, 8.0, 16.0]),
            cpu_used=sum(r.counted_cores for r in here), avail_room_gib=rng.choice([0.5, 3.0, 8.0, 20.0, 60.0]),
            running=here, backpressure="cpu_throttled" if rng.random() < 0.05 else None,
            max_starts=rng.choice([0, 0, 1, 2, 4]), capabilities=frozenset({"lab"} if name == "lab" else ()),
            only=frozenset({"lab"} if name == "lab" and rng.random() < 0.5 else ())))
    cfg = QueueConfig(pools={"gpu": 2, "licence": 1}, job_cap=rng.choice([None, None, 2, 4]),
                      aging_s=rng.choice([60.0, 300.0, 10_000.0]), aging_every=rng.choice([1, 4]),
                      mem_pending_factor=rng.choice([0.7, 1.0]))
    ests: dict[tuple[str, str, str], PlanEstimate] = {}
    for job in jobs:
        for s in job["manifest"]["shards"]:
            checkout = rng.choice([None, "tree", "tree", "other"])
            for name in names:
                ests[(job["id"], s["id"], name)] = estimate(rng, checkout)
    return dict(jobs=jobs, running=running, accounts=accounts, history=History([], cfg), cfg=cfg, now=NOW, workers=workers,
                estimate=lambda c, worker: ests[(c.job_id, c.shard_id, str(worker))])


def starts(res: PlanResult) -> list[tuple[str, str, str | None]]:
    return [(c.job_id, c.shard_id, c.worker) for c in res.starts]


class TestFairShareOrder(unittest.TestCase):
    def test_the_loop_decides_as_the_one_that_checked_every_shard_after_every_start(self) -> None:
        seen: collections.Counter[str] = collections.Counter()
        differ = []
        for seed in SEEDS:
            args = cluster(seed)
            got = plan(**{**args, "jobs": copy.deepcopy(args["jobs"])})
            with mock.patch.object(scheduler._Plan, "_fair_share", every_shard_after_every_start):
                want = plan(**{**args, "jobs": copy.deepcopy(args["jobs"])})
            seen.update(why.split(":")[0] if why.startswith(("only:", "pinned:")) else why
                        for why in want.blocked_reasons.values())
            seen["starts"] += len(want.starts)
            seen["several starts and waits"] += len(want.starts) > 2 and len(want.blocked_reasons) > 2
            seen["held"] += want.aged_hold_for is not None
            if starts(got) != starts(want):
                differ.append((seed, "starts", starts(want), starts(got)))
            elif got.blocked_reasons != want.blocked_reasons:
                differ.append((seed, "reasons", {k: (w, got.blocked_reasons.get(k)) for k, w in
                                                 want.blocked_reasons.items() if got.blocked_reasons.get(k) != w}))
            elif got.host_waits != want.host_waits:
                differ.append((seed, "host waits"))
        self.assertEqual(differ, [], f"{len(differ)} of {len(SEEDS)} seeds; (seed, what, reference, now)")
        # The clusters meet every rule the loop applies. (`only:<host>` is none of them: `m0` may run any
        # shard that `lab` would skip. tests/test_same_plan.py meets it.)
        for what in ("cpu", "mem", "pace", "jobcap", "writes", "aged-hold", "aged-hold-writes", "same-key-build",
                     "pool:gpu", "pool:licence", "pool:exclusive", "drain-for-exclusive", "pinned", "held"):
            self.assertGreater(seen[what], 0, f"{what}: {dict(seen)}")
        self.assertGreater(seen["several starts and waits"], len(SEEDS) // 5, dict(seen))


if __name__ == "__main__":
    unittest.main()
