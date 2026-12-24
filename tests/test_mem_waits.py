# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The `tick` event names the shards that wait for memory, with their key families (`mem_waits`,
docs/scheduling.md, "Which shards wait for memory"): the first 50 in the plan's order, beside
`waits`, which counts them all."""

from __future__ import annotations

import time
import unittest
from typing import Any

from cluster import COORDINATOR
from dasteam.config import QueueConfig
from dasteam.queue.scheduler import Accounts, CandidateShard, History, PlanEstimate, PlanResult, plan
from test_shard_placement import WS, _source, _spec, _view
from test_tick_phases import _Phases

# A shard of family `fam:A` commits 4.5 GiB alone, one of `fam:B` 3.0: their bounds.
BOUND = {"fam:A": 4.5, "fam:B": 3.0}


def _estimate(cand: CandidateShard, worker: str | None) -> PlanEstimate:
    return PlanEstimate(typical_gib=2.0, bound_gib=BOUND[cand.spec["key_family"]], mean_gib=1.5, cores=0.1,
                        expected_s=60.0)


class TestMemWaits(_Phases):
    def tick(self, specs: list[dict[str, Any]], room_gib: float, **cfg: Any) -> tuple[PlanResult, dict[str, Any]]:
        """One job of `specs` planned on one host of `room_gib`, and the tick event logged for it."""
        got = self.store.submit_job(queue_name="q", who="alice", team="default", prio="medium",
                                    manifest={"workspace": WS, "source": _source(specs), "shards": specs})
        jobs = [j for j in self.store.list_jobs(queue_name="q", active_only=True) if j["id"] == got["id"]]
        res = plan(jobs=jobs, running=[], accounts=Accounts(), history=History(),
                   cfg=QueueConfig(**{"max_starts_per_tick": 0, **cfg}), now=self.now, estimate=_estimate,
                   workers=[_view(COORDINATOR, 64.0, avail_room_gib=room_gib, max_starts=cfg.get("max_starts_per_tick", 0))])
        self.disp._summaries(self.state(active_jobs=jobs, plan_res=res), time.monotonic_ns(), {})
        return res, self.events("tick")[-1]

    def test_the_first_fifty_are_named_with_their_family_and_all_are_counted(self) -> None:
        specs = [_spec(f"{f}{i}") for i in range(40) for f in "AB"]
        res, tick = self.tick(specs, 20.0)
        started = {c.shard_id for c in res.starts}
        waiting = [s for s in specs if s["id"] not in started]
        self.assertGreater(len(waiting), 60)
        self.assertEqual(tick["waits"], {"mem": len(waiting)})
        job = res.starts[0].job_id
        self.assertEqual(tick.get("mem_waits"), [
            [job, s["id"], s["key_family"], BOUND[s["key_family"]], COORDINATOR] for s in waiting[:50]])
        self.assertEqual({w[2] for w in tick["mem_waits"]}, {"fam:A", "fam:B"})

    def test_fewer_than_fifty_are_all_named(self) -> None:
        _, tick = self.tick([_spec(f"A{i}") for i in range(12)], 20.0)
        self.assertGreater(tick["waits"]["mem"], 0)
        self.assertEqual(len(tick.get("mem_waits", [])), tick["waits"]["mem"])

    def test_none_waits_for_memory_no_field(self) -> None:
        res, tick = self.tick([_spec("A0"), _spec("B0")], 20.0)
        self.assertEqual((len(res.starts), tick["waits"]), (2, {}))
        self.assertNotIn("mem_waits", tick)

    def test_a_shard_that_waits_for_another_reason_is_not_named(self) -> None:
        res, tick = self.tick([_spec(f"A{i}") for i in range(5)], 60.0, max_starts_per_tick=1)
        self.assertEqual((len(res.starts), tick["waits"]), (1, {"pace": 4}))
        self.assertNotIn("mem_waits", tick)

    def test_a_shard_refused_for_memory_before_pacing_ended_the_tick_is_named(self) -> None:
        # A0 starts, A1 does not fit beside it (3 + 6 = 9 GiB), B0 does (3 + 3.35), then the host's
        # two starts are done: A1 keeps its reason, B1 waits for pacing.
        res, tick = self.tick([_spec(sid) for sid in ("A0", "A1", "B0", "B1")], 7.0, max_starts_per_tick=2)
        self.assertEqual([c.shard_id for c in res.starts], ["A0", "B0"])
        self.assertEqual(tick["waits"], {"mem": 1, "pace": 1})
        self.assertEqual([w[1:3] for w in tick.get("mem_waits", [])], [["A1", "fam:A"]])


if __name__ == "__main__":
    unittest.main()
