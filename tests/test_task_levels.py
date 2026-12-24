# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Tasks by level: `msg task add --level` (managers and architects), shown in the task board and
the brief; a free slot fits a task of its level or below; the capacity alert names the free levels
and the manager's staffing notice the open tasks no free slot can take."""

from __future__ import annotations

import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.stop_hook import evaluate_stop_hook, unfit_tasks
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.levels import fits
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE

os.environ["DASTEAM_CGROUP"] = "off"


class TestTaskLevels(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], role="manager", status="managing")
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], role="developer", status="coding")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def msg(self, *argv: str, session: str = "p-sid") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": session}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def monitor(self) -> TeamMonitor:
        self.cfg.monitor["disk_alert_gib"] = 0
        return TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0,
                           listener_grace_s=1e9, subagent_idle_s=3600.0)

    def test_task_add_level_is_for_managers_and_architects_and_shown(self) -> None:
        rc, out, err = self.msg("task", "add", "--title", "the hard one", "--level", "L7")
        self.assertEqual((rc, out.split(" msg=")[0].strip()), (0, "task #1 -> backlog [task medium L7]"), err)
        rc, _, err = self.msg("task", "add", "--to", "Hector.port", "--title", "port it", "--level", "l6",
                              "--goal", "port", "--done", "green", "--cap", "60m", session="a-sid")
        self.assertEqual(rc, 0, err)
        rc, _, err = self.msg("task", "add", "--title", "mine", "--level", "L6", session="h-sid")
        self.assertEqual((rc, err.strip()), (EX_USAGE, "msg: only a manager or architect of team-t sets a task's level"))
        rc, _, err = self.msg("task", "add", "--title", "x", "--level", "L9")
        self.assertEqual((rc, err.strip()), (EX_USAGE, "msg: 'L9' is no level: the levels are L8, L7, L6, L5, L4"))
        rc, _, err = self.msg("task", "add", "--title", "no level")  # anyone may add a task without one
        self.assertEqual(rc, 0, err)
        _, listing, _ = self.msg("task", "list", "--state", "all")
        lines = listing.splitlines()
        self.assertRegex(lines[0], r"^#1 \[backlog +medium L7\] -  +the hard one$")
        self.assertRegex(lines[1], r"^#2 \[assigned +medium L6\] Hector\.port +port it$")
        self.assertRegex(lines[2], r"^#3 \[backlog +medium\] - +no level$")
        _, show, _ = self.msg("task", "show", "1")
        self.assertIn("created (task, medium, L7), backlog", show)
        _, brief, _ = self.msg("brief", "2")
        self.assertIn("**port it** (task, medium priority, level L6)", brief)
        rc, _, err = self.msg("task", "update", "1", "--level", "L8")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.store.get_task(task_id=1)["level"], 8)
        self.assertIn("level L7 -> L8", self.msg("task", "show", "1")[1])
        self.assertEqual(self.msg("task", "update", "3", "--level", "L5", session="h-sid")[0], EX_USAGE)

    def test_a_slot_fits_a_task_of_its_level_or_below(self) -> None:
        self.assertTrue(fits(7, 6))
        self.assertTrue(fits(6, 6))
        self.assertFalse(fits(5, 6))
        self.assertTrue(fits(5, None))
        roster = [{"agent": "Hector", "topics": ["team-t"], "state": "alive", "free_levels": {"6": 1}},
                  {"agent": "Hector.x", "parent": "hector", "topics": ["team-t"], "state": "alive", "free_levels": {"8": 1}},
                  {"agent": "Gone", "topics": ["team-t"], "state": "retired", "free_levels": {"8": 1}}]
        tasks = [{"id": i, "topic": "team-t", "state": st, "level": lv}
                 for i, (st, lv) in enumerate([("backlog", 5), ("backlog", 6), ("backlog", 7), ("backlog", None),
                                               ("assigned", 8)], 1)]
        self.assertEqual([t["id"] for t in unfit_tasks(tasks, roster)], [3])

    def test_capacity_alert_names_free_levels_and_staffing_names_unfit_tasks(self) -> None:
        self.msg("task", "add", "--title", "deep diagnosis", "--level", "L8")
        self.msg("task", "add", "--title", "spec work", "--level", "L6")
        self.assertEqual(self.msg("status", "--free", "L7=1,L6=2", "three slots", session="h-sid")[0], 0)
        self.monitor().check_once()
        [alert] = [a for a in self.store.list_alerts() if a["kind"] == "member_capacity"]
        self.assertEqual(alert["dedup_key"], "member_capacity:hector:L7=1,L6=2")
        self.assertIn("Hector has free slots L7=1,L6=2: a slot takes a task of its level or below", alert["detail"])
        resp = evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg)
        self.assertIn("free slots waiting for your answer: Hector (L7=1,L6=2)", resp["reason"])
        self.assertIn("open tasks no free slot can take: #1 (L8)", resp["reason"])
        self.assertNotIn("#2 (L6)", resp["reason"])


if __name__ == "__main__":
    unittest.main()
