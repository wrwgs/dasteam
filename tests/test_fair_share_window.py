# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The fair-share window holds 30 minutes under load: a tick makes one entry per class and
submitter, the sum over its running shards, so many shards and close ticks do not push the window's
oldest use out of the stored accounts. Accounts stored with an entry per shard are read as they are."""

from __future__ import annotations

import json
import random
import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.scheduler import Accounts
from test_debit_elapsed import SOURCE, T0, _Ticks
from test_host_waits import WS, _spec

DT = 60.0 / 42  # seconds between ticks at 42 ticks a minute, the densest hour measured


def stored(accounts: Accounts) -> Accounts:
    """The accounts the next tick reads."""
    return Accounts.from_dict(json.loads(json.dumps(accounts.to_dict())))


def run(accounts: Accounts, *, start: float, ticks: int, dt: float, shards: dict[str, int]) -> Accounts:
    """`ticks` ticks `dt` apart from `start`, each with `shards` running shards per submitter."""
    for k in range(ticks):
        for who, n in shards.items():
            for _ in range(n):
                accounts.debit(team="default", prio="medium", who=who, shard_s=dt, now=start + k * dt)
        accounts = Accounts.from_dict(accounts.to_dict())
    return accounts


def members(accounts: Accounts, now: float) -> dict[str, float]:
    return {m.split("|")[2]: round(s, 3) for m, s in accounts.totals(now)["member"].items()}


class TestWindow(unittest.TestCase):
    def test_thirty_minutes_of_dense_ticks_with_six_shards_are_all_held(self) -> None:
        accounts = run(Accounts(), start=T0, ticks=1260, dt=DT, shards={"alice": 6})
        self.assertEqual(members(stored(accounts), T0 + 1259 * DT), {"alice": 6 * 1800.0})

    def test_the_busiest_window_with_every_submitter_in_every_tick_is_held(self) -> None:
        """1626 ticks in 30 minutes, 9 submitters: the most measured of each."""
        dt = 1800.0 / 1626
        accounts = run(Accounts(), start=T0, ticks=1626, dt=dt, shards={f"m{i}": 2 for i in range(9)})
        self.assertEqual(members(stored(accounts), T0 + 1625 * dt), {f"m{i}": 3600.0 for i in range(9)})

    def test_use_early_in_the_window_still_counts_in_the_order(self) -> None:
        """Alice runs 40 shards for 5 minutes, then Bob 5 for 25: Bob used less and goes first."""
        accounts = run(Accounts(), start=T0, ticks=210, dt=DT, shards={"alice": 40})
        accounts = run(accounts, start=T0 + 210 * DT, ticks=1050, dt=DT, shards={"bob": 5})
        now = T0 + 1259 * DT
        totals = accounts.totals(now)
        order = sorted(("alice", "bob"), key=lambda who: accounts.fair_key(
            team="default", prio="medium", who=who, cfg=QueueConfig(name="q"), totals=totals, provisional={}))
        self.assertEqual((order, members(accounts, now)), (["bob", "alice"], {"alice": 12000.0, "bob": 7500.0}))

    def test_the_sums_are_those_of_one_entry_per_shard(self) -> None:
        """Random debits of three teams, classes and submitters, few enough for the old limit."""
        rng = random.Random(7)
        accounts, each = Accounts(), Accounts()
        for k in range(400):
            now = T0 + 5.0 * k
            for _ in range(rng.randrange(12)):
                e = {"t": now, "team": rng.choice(["red", "blue"]), "prio": rng.choice(["high", "medium", "low"]),
                     "who": rng.choice(["ann", "bob", "cyd"]), "s": 5.0 * rng.uniform(1.0, 3.0)}
                accounts.debit(team=e["team"], prio=e["prio"], who=e["who"].upper(), shard_s=e["s"], now=now)
                each.entries.append(e)
            accounts = Accounts.from_dict(accounts.to_dict())
        got, want = accounts.totals(now), each.totals(now)
        for level in ("team", "class", "member"):
            self.assertEqual(got[level].keys(), want[level].keys())
            for name, s in want[level].items():
                self.assertAlmostEqual(got[level][name], s, places=6)

    def test_the_stored_row_is_limited_to_the_newest_entries(self) -> None:
        accounts = run(Accounts(), start=T0, ticks=1, dt=1.0, shards={f"m{i}": 1 for i in range(20_005)})
        self.assertEqual([len(accounts.entries), accounts.entries[0]["who"]], [20_000, "m5"])


class TestStoredPerShard(unittest.TestCase):
    """Accounts as the dispatcher before this change stored them: an entry per shard and tick."""

    def test_they_are_read_as_they_are_and_leave_with_the_window(self) -> None:
        old = [{"t": T0 + 5.0 * k, "team": "default", "prio": "medium", "who": who, "s": 5.0}
               for k in range(3) for who in ("alice", "alice", "bob")]
        accounts = Accounts.from_dict(json.loads(json.dumps({"entries": old, "aged_dispatches": 4})))
        now = T0 + 10.0  # the time of the last stored tick: nothing is added to a stored entry
        for _ in range(3):
            accounts.debit(team="default", prio="medium", who="alice", shard_s=1.0, now=now)
        accounts = stored(accounts)
        new = {"t": now, "team": "default", "prio": "medium", "who": "alice", "s": 3.0}
        self.assertEqual(accounts.to_dict(), {"entries": [*old, new], "aged_dispatches": 4})
        self.assertEqual(members(accounts, now), {"alice": 33.0, "bob": 15.0})
        self.assertEqual(members(accounts, T0 + 1800.0 + 5.0), {"alice": 23.0, "bob": 10.0})
        self.assertEqual(members(accounts, T0 + 1800.0 + 10.1), {})


class TestTicks(_Ticks):
    def run_shards(self, who: str, *sids: str) -> None:
        """A job of `who` whose shards `sids` have all run on the worker for a minute."""
        job = self.store.submit_job(queue_name="q", who=who, team="default", prio="medium", manifest={
            "workspace": WS, "source": SOURCE, "shards": [_spec(s) for s in sids]})["id"]
        self.store.update_job_state(job_id=job, state="running", started_at=self.now - 60.0, shards=[
            {"shard_id": s, "state": "running", "attempts": 1, "attempt_host": "remote:w1",
             "attempt_token": f"tok-{who}-{s}", "started_at": self.now - 60.0, "tree": "host"} for s in sids])
        for s in sids:
            self.units[f"tok-{who}-{s}"] = {"alive": True, "pid": 11, "pgid": 11, "mem_gib": 0.1, "cpu_s": 1.0,
                                            "cpu_used_s": 1.0, "ema_cores": 1.0, "meas_cores": 1.0}

    def test_a_tick_makes_one_entry_per_submitter(self) -> None:
        self.run_shards("alice", "a", "b", "c")
        self.run_shards("bob", "a")
        for after in (0.0, 0.5):
            self.tick(after)
        self.assertEqual(self.debits(), {"alice": [15.0, 1.5], "bob": [5.0, 0.5]})

    def test_a_tick_after_accounts_of_an_older_dispatcher_adds_to_them(self) -> None:
        old: list[dict[str, Any]] = [{"t": T0 - 5.0, "team": "default", "prio": "medium", "who": "alice", "s": 5.0}] * 3
        self.store.set_queue_meta("q", "accounts", {"entries": old, "aged_dispatches": 2})
        self.run_shards("alice", "a", "b", "c")
        self.tick()
        self.assertEqual(self.debits(), {"alice": [5.0, 5.0, 5.0, 15.0]})


if __name__ == "__main__":
    unittest.main()
