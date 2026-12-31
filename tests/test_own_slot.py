# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A member that works alone offers its own slot: shown as free (`L<its level>=1`) while it has no
sub-agent and no work in hand, whatever it declared, and answered by `msg standby`."""

from __future__ import annotations

import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore

os.environ["DASTEAM_CGROUP"] = "off"

OPUS = "claude-opus-5-5"


class TestOwnSlot(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.join("Priam", "manager")
        self.join("Hector", "developer")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def join(self, name: str, role: str | None = None, model: str | None = OPUS) -> None:
        self.store.join_session(session_id=f"s-{name}", agent=name, topics=["team-t"], status="here", model=model,
                                **({"role": role} if role else {}))

    def msg(self, *argv: str, who: str = "Hector") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), \
                mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": f"s-{who}"}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def row(self, name: str = "Hector") -> dict:
        return next(r for r in self.store.who(topic="team-t", include_all=True) if r["agent"] == name)

    def free(self, name: str = "Hector") -> dict[int, int]:
        return self.row(name)["free_levels"]

    def task(self, state: str | None = None) -> int:
        tid = self.store.add_task(topic="team-t", title="t", owner="Hector", assigner="Priam")["id"]
        if state:
            self.store.update_task(task_id=tid, state=state, actor="Hector")
        return tid

    def capacity_alerts(self) -> list[str]:
        TeamMonitor(self.store, self.cfg).check_once()
        return [a["dedup_key"] for a in self.store.list_alerts(open_only=True) if a["kind"] == "member_capacity"]

    def test_a_declared_zero_does_not_hide_the_slot(self) -> None:
        rc, out, err = self.msg("status", "--free", "0", "idle")
        self.assertEqual((rc, out.strip()), (0, "status Hector: [free L6=1] idle"), err)
        self.assertIn("your own slot is free: --free L6=1", err)
        self.assertEqual(self.free(), {6: 1})
        rc, _, err = self.msg("wait", "--status", "waiting for work", "--free", "0", "--timeout", "0.1")
        self.assertIn("your own slot is free: --free L6=1", err)
        # The right declaration needs no notice.
        self.assertEqual(self.msg("status", "--free", "L6=1", "idle"), (0, "status Hector: [free L6=1] idle\n", ""))

    def test_a_task_holds_the_slot_until_it_ends_or_blocks(self) -> None:
        tid = self.task()
        self.assertEqual(self.free(), {})  # assigned
        for state, free in (("acked", {}), ("in_progress", {}), ("blocked", {6: 1}), ("in_progress", {}), ("done", {6: 1})):
            self.store.update_task(task_id=tid, state=state, actor="Hector")
            self.assertEqual(self.free(), free, state)

    def test_a_task_in_progress_that_waits_on_a_job_or_watch_does_not_hold_it(self) -> None:
        self.task("in_progress")
        self.store.update_status(agent="Hector", status="waiting on CI")
        self.assertEqual(self.free(), {})  # nothing of its own is open: only the status says so
        self.store.add_github_watch(repo="o/r", number=1, agent="Hector", topic="team-t")
        self.assertEqual(self.free(), {6: 1})
        self.store.update_status(agent="Hector", status="fixing the parser")
        self.assertEqual(self.free(), {})
        self.store.update_status(agent="Hector", status="waiting on CI")
        self.store.set_wip_limit(topic="team-t", agent="Hector", by="Priam", limit=1)
        self.assertEqual(self.free(), {})  # its limit leaves no room

    def test_a_queued_job_counts_as_the_wait(self) -> None:
        self.task("in_progress")
        self.store.update_status(agent="Hector", status="waiting on the suite")
        with self.store._tx(write=True) as conn:
            conn.execute("INSERT INTO jobs(id, queue_name, who, prio, label, state, manifest, created_at) "
                         "VALUES ('j1', 'q', 'Hector', 'medium', 'l', 'queued', '{}', 0)")
        self.assertEqual(self.free(), {6: 1})

    def test_a_live_subagent_ends_the_offer(self) -> None:
        self.join("Hector.a")
        self.assertEqual(self.free(), {})
        self.store.leave_session(session_id="s-Hector.a")
        self.assertEqual(self.free(), {6: 1})

    def test_an_allowance_of_no_subagents_still_leaves_the_own_slot(self) -> None:
        with mock.patch("dasteam.store.sessions.SessionsMixin._effective_offers_free", return_value={}):
            res = self.store.set_standby(agent="Hector", by="Priam")
        self.assertEqual(res["free"], "L6=1")

    def test_who_offers_it_and_who_does_not(self) -> None:
        for role in ("member", "reviewer", "operator", "architect", "coordinator"):
            self.join(role.title(), role)
        self.join("Nomodel", "developer", model=None)
        got = {n: self.free(n) for n in ("Member", "Reviewer", "Operator", "Architect", "Coordinator", "Priam", "Nomodel")}
        self.assertEqual(got, {"Member": {6: 1}, "Reviewer": {6: 1}, "Operator": {6: 1},
                               "Architect": {}, "Coordinator": {}, "Priam": {}, "Nomodel": {}})
        self.store.set_session_down(session_id="s-Hector", cause="usage limit")
        self.assertEqual(self.free(), {})

    def test_standby_answers_it_and_holds_over_a_rearm_until_the_next_task_ends(self) -> None:
        self.assertEqual(self.capacity_alerts(), ["member_capacity:hector:L6=1"])
        rc, out, err = self.msg("standby", "Hector", who="Priam")
        self.assertEqual(rc, 0, err)
        self.assertIn("Hector stands by (free L6=1)", out)
        for free in ("0", "L6=1", "0"):
            self.assertEqual(self.msg("status", "--free", free, "idle")[0], 0)
            self.assertTrue(self.row()["standby"], free)
        self.assertEqual(self.capacity_alerts(), [])
        self.store.update_task(task_id=self.task("in_progress"), state="done", actor="Hector")
        self.assertFalse(self.row()["standby"])
        self.assertEqual(self.capacity_alerts(), ["member_capacity:hector:L6=1"])


if __name__ == "__main__":
    unittest.main()
