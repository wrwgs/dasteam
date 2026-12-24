# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A sub-agent works from a task that is its brief, under its own registration (`dasteam.subagents`):
`msg send` and `queue submit` refuse one without, and the monitor reports one that never registers."""

from __future__ import annotations

import io
import os
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from cluster import git_server_toml, git_workspace
from dasteam.adapters.subagent_hook import evaluate_subagent_start, evaluate_subagent_stop
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE

BRIEF = {"goal": "g", "done": "d", "cap": "1h"}


class TestSubagentRule(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.home = root / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text(git_server_toml(root / "git"))
        self.ws = git_workspace(root / "ws")
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "GROK", "QUEUE_"))}
        patch = mock.patch.dict(os.environ, env, clear=True)
        patch.start()
        self.addCleanup(patch.stop)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team-t", "")
        self.store.join_session(session_id="n-sid", agent="Nestor", topics=["team-t"], role="manager")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], cli="claude")

    def cli(self, run, *argv: str) -> tuple[int, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = run(["--home", str(self.home), *argv])
        return rc, err.getvalue()

    def send(self) -> tuple[int, str]:
        return self.cli(msg_cli, "--as", "Priam.scout", "send", "--to", "Nestor", "--kind", "result", "3 failures")

    def submit(self, who: str = "Priam.scout") -> tuple[int, str]:
        return self.cli(queue_cli, "submit", "--who", who, "--no-writes", "--after", "none",
                        "--cwd", str(self.ws), "--", "true")

    def task(self, brief: dict[str, str] | None = None) -> int:
        return self.store.add_task(topic="team-t", title="scout", owner="Priam.scout", assigner="Priam", brief=brief)["id"]

    def join(self) -> None:
        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="claude")

    def assert_refused(self, why: str) -> None:
        for call in (self.send, self.submit):
            rc, err = call()
            self.assertEqual(rc, EX_USAGE, err)
            self.assertIn(why, err)
        self.assertEqual(self.store.list_jobs(queue_name="default"), [])
        self.assertEqual(self.store.query_sql("SELECT COUNT(*) AS n FROM messages")[0]["n"], 0)

    def test_an_unregistered_subagent_is_refused_even_with_a_task(self) -> None:
        self.task(BRIEF)
        self.assert_refused("sub-agent Priam.scout is not registered")

    def test_a_subagent_without_a_brief_is_refused(self) -> None:
        self.join()
        self.assert_refused("msg task add --to Priam.scout")
        self.task()  # a task without goal, done-criterion and cap is no brief
        self.assert_refused("has no task that is its brief")

    def test_a_registered_subagent_with_its_brief_is_served(self) -> None:
        tid = self.task(BRIEF)
        self.join()
        self.assertEqual(self.submit()[0], 0)
        # It closes its task first and mails the result after.
        self.store.update_task(task_id=tid, actor="Priam.scout", state="done")
        self.assertEqual(self.send(), (0, ""))

    def test_a_task_closed_before_it_joined_is_no_brief(self) -> None:
        self.store.update_task(task_id=self.task(BRIEF), actor="Priam", state="done")
        time.sleep(0.01)
        self.join()
        self.assert_refused("has no task that is its brief")

    def test_members_are_not_asked_for_a_brief(self) -> None:
        self.assertEqual(self.submit("Priam")[0], 0)

    def alerts(self, **kw: float) -> list[dict]:
        self.cfg.monitor["disk_alert_gib"] = 0
        TeamMonitor(self.store, self.cfg, manager="Nestor", topic="team-t", mem_alert_gib=0.0, listener_grace_s=1e9,
                    **kw).check_once()
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "subagent_unregistered"]

    def start(self, agent_id: str, agent_type: str = "general-purpose", cli: str = "claude") -> dict | None:
        return evaluate_subagent_start({"session_id": "p-sid", "agent_id": agent_id, "agent_type": agent_type},
                                       self.cfg, cli)

    def test_the_monitor_reports_a_subagent_that_never_registers(self) -> None:
        self.assertIsNotNone(self.start("a-1"))
        self.assertEqual(self.alerts(), [])  # it has time to join
        [alert] = self.alerts(subagent_join_s=0.0)
        self.assertIn("Priam runs a sub-agent that has not registered", alert["detail"])
        [mail] = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]
        self.assertCountEqual(mail["to"], ["Priam", "Nestor"])
        self.join()
        self.assertEqual(self.alerts(subagent_join_s=0.0), [])
        # Retired before its last answer: it did register.
        self.store.leave_session(session_id="a-1")
        self.assertEqual(self.alerts(subagent_join_s=0.0), [])

    def test_an_ended_subagent_and_the_clis_own_helpers_raise_nothing(self) -> None:
        self.start("a-2")
        evaluate_subagent_stop({"agent_id": "a-2"}, self.cfg)
        self.assertIsNone(self.start("a-3", "Explore"))
        self.assertIsNone(self.start("a-4", "explorer", "codex"))
        self.assertEqual(self.alerts(subagent_join_s=0.0), [])
        self.start("a-5")
        self.store.leave_session(session_id="p-sid")
        self.assertEqual(self.alerts(subagent_join_s=0.0), [])

    def test_a_remote_store_serves_the_calls(self) -> None:
        self.assertTrue({"subagent_started", "subagent_ended", "unregistered_subagents"} <= ALLOWED_RPC_METHODS)


if __name__ == "__main__":
    unittest.main()
