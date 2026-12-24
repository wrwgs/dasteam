# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A member's spare capacity follows its sub-agents: a sub-agent that joins takes a slot, one that
ends (retires, leaves, removed by SubagentStop or by the monitor) returns it, up to the slot limit
of the member's last declaration and the room its WIP limit leaves."""

from __future__ import annotations

import io
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.subagent_hook import evaluate_subagent_stop
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore

os.environ["DASTEAM_CGROUP"] = "off"


class TestSubagentCapacity(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], role="manager", status="managing")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], role="developer", status="coding")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def sql(self, statement: str, *params: object) -> None:
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute(statement, params)
        conn.commit()
        conn.close()

    def msg(self, *argv: str, session: str = "h-sid") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": session}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def free(self, agent: str = "Hector") -> int:
        return next(r for r in self.store.who(topic="team-t", include_all=True) if r["agent"] == agent)["free"]

    def join(self, name: str, model: str = "claude-opus-5-5") -> None:
        self.store.join_session(session_id=f"s-{name}", agent=name, topics=[], status="working", model=model)

    def monitor(self) -> TeamMonitor:
        self.cfg.monitor["disk_alert_gib"] = 0
        return TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0,
                           listener_grace_s=1e9, subagent_idle_s=3600.0)

    def capacity_alerts(self) -> list[str]:
        return [a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "member_capacity"]

    def test_every_end_returns_the_slot_a_join_took_up_to_the_declared_limit(self) -> None:
        self.store.declare_free(agent="Hector", free={6: 3}, session_id="h-sid")
        self.join("Hector.a")
        self.join("Hector.b")
        self.assertEqual(self.free(), 1)
        self.join("Hector.b")  # a re-join takes no second slot
        self.assertEqual(self.free(), 1)
        # Its own retire, and SubagentStop, each return one.
        self.assertEqual(self.msg("retire", "--as", "Hector.a", "found it")[0], 0)
        self.assertEqual(self.free(), 2)
        evaluate_subagent_stop({"agent_id": "s-Hector.b"}, self.cfg)
        self.assertEqual(self.free(), 3)

        # More sub-agents than declared: the count stops at 0, and returns stop at the limit (3)
        # less the sub-agents still live.
        for n in "cdef":
            self.join(f"Hector.{n}")
        self.assertEqual(self.free(), 0)
        self.store.leave_session(session_id="s-Hector.c")  # 3 still live: 3 - 3 = 0
        self.assertEqual(self.free(), 0)
        self.store.leave_session(session_id="s-Hector.d")  # 2 still live
        self.assertEqual(self.free(), 1)
        # The monitor's removal of a leftover sub-agent returns its slot too.
        self.sql("UPDATE sessions SET heartbeat_at = heartbeat_at - 7200, last_turn_at = last_turn_at - 7200 "
                 "WHERE agent = 'hector.e'")
        self.monitor().check_once()
        self.assertIsNone(self.store.get_session(session_id="s-Hector.e"))
        self.assertEqual(self.free(), 2)
        # A returned slot is spare capacity the managers hear of, past a standby given at less.
        self.msg("standby", "Hector", session="p-sid")
        self.assertEqual(self.capacity_alerts(), [])
        self.assertEqual(self.msg("status", "--as", "Hector.f", "[DONE] green")[0], 0)  # a [DONE] status too
        self.assertEqual(self.free(), 3)
        self.monitor().check_once()
        self.assertEqual(self.capacity_alerts(), ["member_capacity:hector:L6=3"])

    def test_a_declaration_resets_the_count_and_the_limit(self) -> None:
        self.store.declare_free(agent="Hector", free={6: 1}, session_id="h-sid")
        self.join("Hector.a")
        self.join("Hector.b")
        self.assertEqual(self.free(), 0)
        # Declared with two sub-agents live: 2 free now, a limit of 4.
        self.assertEqual(self.msg("status", "--free", "L6=2", "two more slots")[0], 0)
        self.assertEqual(self.free(), 2)
        self.store.leave_session(session_id="s-Hector.a")
        self.store.leave_session(session_id="s-Hector.b")
        self.assertEqual(self.free(), 4)
        # Assigned work answers the capacity (0); the slots of sub-agents that end come back.
        self.join("Hector.c")
        self.store.add_task(topic="team-t", title="port the walker", owner="Hector", assigner="Priam")
        self.assertEqual(self.free(), 0)
        self.store.leave_session(session_id="s-Hector.c")
        self.assertEqual(self.free(), 1)

    def test_the_wip_limit_caps_a_return(self) -> None:
        self.store.declare_free(agent="Hector", free={6: 3}, session_id="h-sid")
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        self.store.set_wip_limit(topic="team-t", agent="Hector", by="Ada", limit=2)
        t = self.store.add_task(topic="team-t", title="t", owner="Hector", assigner="Priam")
        self.store.update_task(task_id=t["id"], state="in_progress", actor="Hector")
        self.store.declare_free(agent="Hector", free={6: 3}, session_id="h-sid")
        self.join("Hector.a")
        self.join("Hector.b")
        self.assertEqual(self.free(), 1)
        self.store.leave_session(session_id="s-Hector.a")
        self.store.leave_session(session_id="s-Hector.b")
        self.assertEqual(self.free(), 1)  # one task in progress of two allowed: room for one

    def test_without_a_declaration_nothing_is_invented_and_staffing_roles_keep_theirs(self) -> None:
        self.join("Hector.a")
        self.store.leave_session(session_id="s-Hector.a")
        self.assertEqual(self.free(), 0)
        self.join("Priam.a")
        self.store.leave_session(session_id="s-Priam.a")
        self.assertEqual(self.free("Priam"), 0)
        self.monitor().check_once()
        self.assertEqual(self.capacity_alerts(), [])


if __name__ == "__main__":
    unittest.main()
