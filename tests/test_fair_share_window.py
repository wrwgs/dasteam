# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The fair-share window holds 30 minutes under load: the accounts hold one entry per class, submitter
and 10 s of clock, the sum of the debits in it, so many shards and close ticks do not push the
window's oldest use out of the stored row. Accounts stored with an entry per shard and tick are read
as they are."""

from __future__ import annotations

import json
import random
import unittest
from typing import Any

from dasteam.config import QueueConfig
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.scheduler import Accounts
from test_debit_elapsed import SOURCE, T0, _Ticks
from test_host_waits import WS, _spec

TICKS = 1626  # the most ticks measured in 30 minutes, 54 a minute
DT = 1800.0 / TICKS


def stored(accounts: Accounts) -> Accounts:
    """The accounts the next tick reads."""
    return Accounts.from_dict(json.loads(json.dumps(accounts.to_dict())))


def run(accounts: Accounts, *, start: float, ticks: int, shards: dict[str, int], dt: float = DT) -> Accounts:
    """`ticks` ticks `dt` apart from `start`, each with `shards` running shards per submitter."""
    for k in range(ticks):
        for who, n in shards.items():
            for _ in range(n):
                accounts.debit(team="default", prio="medium", who=who, shard_s=dt, now=start + k * dt)
        accounts.prune(start + k * dt)
        accounts = Accounts.from_dict(accounts.to_dict())
    return accounts


def members(accounts: Accounts, now: float) -> dict[str, float]:
    return {m.split("|")[2]: round(s, 3) for m, s in accounts.totals(now)["member"].items()}


class TestWindow(unittest.TestCase):
    def test_the_window_holds_thirty_minutes_at_54_ticks_a_minute(self) -> None:
        """Six shards run for 40 minutes: all their use of the last 30 is held, to the 10 s in which
        the oldest bucket leaves."""
        accounts = run(Accounts(), start=T0, ticks=TICKS * 4 // 3, shards={"alice": 6})
        held = members(stored(accounts), T0 + (TICKS * 4 // 3 - 1) * DT)["alice"] / 6
        self.assertGreaterEqual(held, 1790.0)
        self.assertLessEqual(held, 1800.0 + DT)

    def test_nine_submitters_in_every_tick_make_180_entries_each(self) -> None:
        accounts = run(Accounts(), start=T0, ticks=TICKS, shards={f"m{i}": 2 for i in range(9)})
        self.assertEqual(members(accounts, T0 + (TICKS - 1) * DT), {f"m{i}": 3600.0 for i in range(9)})
        self.assertEqual(len(accounts.entries), 1620)

    def test_use_early_in_the_window_still_counts_in_the_order(self) -> None:
        """Alice runs 40 shards for 5 minutes, then Bob 5 for 25: Bob used less and goes first."""
        accounts = run(Accounts(), start=T0, ticks=TICKS // 6, shards={"alice": 40})
        accounts = run(accounts, start=T0 + 300.0, ticks=TICKS * 5 // 6, shards={"bob": 5})
        now = T0 + 1799.0
        totals = accounts.totals(now)
        order = sorted(("alice", "bob"), key=lambda who: accounts.fair_key(
            team="default", prio="medium", who=who, cfg=QueueConfig(name="q"), totals=totals, provisional={}))
        self.assertEqual(order, ["bob", "alice"])
        self.assertEqual(members(accounts, now), {"alice": 40 * 300.0, "bob": 5 * 1500.0})

    def test_the_sums_are_those_of_one_entry_per_shard_and_tick(self) -> None:
        """Random debits of two teams, three classes and submitters, few enough for the old form."""
        rng = random.Random(7)
        accounts, each = Accounts(), Accounts()
        for k in range(700):
            now = T0 + 3.7 + DT * k
            for _ in range(rng.randrange(12)):
                e = {"t": now, "team": rng.choice(["red", "blue"]), "prio": rng.choice(["high", "medium", "low"]),
                     "who": rng.choice(["ann", "bob", "cyd"]), "s": DT * rng.uniform(1.0, 3.0)}
                accounts.debit(team=e["team"], prio=e["prio"], who=e["who"].upper(), shard_s=e["s"], now=now)
                each.entries.append(e)
            accounts = stored(accounts)
        self.assertLess(len(each.entries), 5000)
        got, want = accounts.totals(now), each.totals(now)
        for level in ("team", "class", "member"):
            self.assertEqual(got[level].keys(), want[level].keys())
            for name, s in want[level].items():
                self.assertAlmostEqual(got[level][name], s, places=6)

    def test_28_submitters_in_every_bucket_reach_the_limit_of_the_stored_row(self) -> None:
        for n, entries in ((27, 180 * 27), (28, 5000)):
            accounts = run(Accounts(), start=T0, ticks=180, dt=10.0, shards={f"m{i}": 1 for i in range(n)})
            self.assertEqual((len(accounts.entries), accounts.entries[-1]["t"]), (entries, T0 + 1790.0))


class TestStoredPerShard(unittest.TestCase):
    """Accounts as the dispatcher before this change stored them: an entry per shard and tick."""

    def test_they_are_read_as_they_are_and_leave_with_the_window(self) -> None:
        old = [{"t": T0 + 1.5 + 5.0 * k, "team": "default", "prio": "medium", "who": who, "s": 5.0}
               for k in range(3) for who in ("alice", "alice", "bob")]
        accounts = Accounts.from_dict(json.loads(json.dumps({"entries": old, "aged_dispatches": 4})))
        now = T0 + 12.0  # in the bucket of the last stored tick
        for _ in range(3):
            accounts.debit(team="default", prio="medium", who="alice", shard_s=1.0, now=now)
        accounts = stored(accounts)
        new = {"t": T0 + 10.0, "team": "default", "prio": "medium", "who": "alice", "s": 3.0}
        self.assertEqual(accounts.to_dict(), {"entries": [*old, new], "aged_dispatches": 4})
        self.assertEqual(members(accounts, now), {"alice": 33.0, "bob": 15.0})
        self.assertEqual(members(accounts, T0 + 1800.0 + 6.5), {"alice": 23.0, "bob": 10.0})
        self.assertEqual(members(accounts, T0 + 1800.0 + 10.1), {"alice": 10.0, "bob": 5.0})
        self.assertEqual(members(accounts, T0 + 1800.0 + 11.6), {})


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

    def entries(self) -> list[tuple[str, float, float]]:
        """The stored entries: submitter, seconds after T0, use."""
        return [(e["who"], e["t"] - T0, round(e["s"], 6))
                for e in self.store.get_queue_meta("q", "accounts")["entries"]]

    def test_ticks_of_ten_seconds_make_one_entry_per_submitter(self) -> None:
        self.run_shards("alice", "a", "b", "c")
        self.run_shards("bob", "a")
        for after in (0.0, 0.5, 9.0, 1.0):  # at 0, 0.5, 9.5 and 10.5 s
            self.tick(after)
        self.assertCountEqual(self.entries(), [("alice", 0.0, 43.5), ("bob", 0.0, 14.5),
                                               ("alice", 10.0, 3.0), ("bob", 10.0, 1.0)])

    def test_a_dispatcher_restarted_inside_a_bucket_adds_to_its_entry(self) -> None:
        self.run_shards("alice", "a", "b")
        self.tick(2.0)
        self.disp = Dispatcher(self.store, self.store.config, queue_name="q")
        self.disp._sync_worker_events = lambda workers: None
        self.tick(4.0)
        self.assertEqual(self.entries(), [("alice", 0.0, 20.0)])  # an interval per shard at each first tick

    def test_a_tick_after_accounts_of_an_older_dispatcher_adds_to_them(self) -> None:
        old: list[dict[str, Any]] = [{"t": T0 - 5.0, "team": "default", "prio": "medium", "who": "alice", "s": 5.0}] * 3
        self.store.set_queue_meta("q", "accounts", {"entries": old, "aged_dispatches": 2})
        self.run_shards("alice", "a", "b", "c")
        self.tick()
        self.assertEqual(self.entries(), [("alice", -5.0, 5.0)] * 3 + [("alice", 0.0, 15.0)])


if __name__ == "__main__":
    unittest.main()
