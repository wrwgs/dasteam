# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""SubagentStop keeps a sub-agent registered that ends its turn to wait on its own queue job or PR/run watch."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.adapters.subagent_hook import evaluate_subagent_stop
from dasteam.config import load_config
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore


class TestSubagentHold(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], role="manager", status="managing")
        self.store.join_session(session_id="agent-1", agent="Priam.run", topics=[], status="running")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def job(self, job_id: str, who: str = "Priam.run") -> None:
        manifest = single_shard_manifest(cmd=["true"], cwd=Path(self.tmp.name), no_writes=True)
        self.store.submit_job(job_id=job_id, queue_name="q", who=who, team="t", prio="medium",
                              label="gate", manifest=manifest)

    def stop(self, **extra: object) -> dict | None:
        return evaluate_subagent_stop({"agent_id": "agent-1", **extra}, self.cfg)

    def active(self) -> bool:
        return (self.store.get_session(session_id="agent-1") or {}).get("state") == "active"

    def test_a_running_job_keeps_the_session_without_a_block(self) -> None:
        self.job("j1")
        self.assertIsNone(self.stop())  # no output: no block, no tokens
        self.assertTrue(self.active())
        self.assertIsNone(self.stop(stop_hook_active=True))  # the same on any later turn end
        self.assertTrue(self.active())

    def test_no_job_leaves_as_before(self) -> None:
        self.assertIsNone(self.stop())
        self.assertIsNone(self.store.get_session(session_id="agent-1"))

    def test_another_agents_job_and_an_ended_job_do_not_keep_it(self) -> None:
        self.job("j-other", who="Priam.other")
        self.job("j-done")
        self.store.update_job_state(job_id="j-done", state="done", ended_at=1.0)
        self.assertIsNone(self.stop())
        self.assertIsNone(self.store.get_session(session_id="agent-1"))

    def test_a_pr_watch_alone_keeps_it(self) -> None:
        self.store.add_github_watch(kind="pr", repo="o/r", number=7, agent="Priam.run", topic="t")
        self.assertIsNone(self.stop())
        self.assertTrue(self.active())

    def test_a_run_watch_alone_keeps_it(self) -> None:
        self.store.add_github_watch(kind="run", repo="o/r", number=7, agent="Priam.run", topic="t")
        self.assertIsNone(self.stop())
        self.assertTrue(self.active())

    def test_the_job_ending_lets_the_next_stop_remove_it(self) -> None:
        self.job("j1")
        self.assertIsNone(self.stop())
        self.assertTrue(self.active())
        self.store.update_job_state(job_id="j1", state="done", ended_at=1.0)
        self.assertIsNone(self.stop())
        self.assertIsNone(self.store.get_session(session_id="agent-1"))

    def test_a_name_with_an_underscore_is_not_a_wildcard(self) -> None:
        self.store.join_session(session_id="agent-2", agent="Priam.a_b", topics=[], status="running")
        self.job("j-x", who="Priam.aXb")  # a sibling: `_` must not match `X`
        self.assertEqual(self.store.unfinished_work("Priam.a_b")["job_count"], 0)
        self.assertIsNone(evaluate_subagent_stop({"agent_id": "agent-2"}, self.cfg))
        self.assertIsNone(self.store.get_session(session_id="agent-2"))
        self.job("j-y", who="Priam.a_b")
        self.job("j-z", who="Priam.a_b.child")
        self.assertEqual(self.store.unfinished_work("Priam.a_b")["job_count"], 2)
        self.store.add_github_watch(kind="pr", repo="o/r", number=1, agent="Priam.aXb", topic="t")
        self.assertEqual(self.store.unfinished_work("Priam.a_b")["watches"], 0)
        self.assertEqual(self.store.unfinished_work("Priam.a%")["job_count"], 0)  # nor is `%`

    def test_a_failing_query_fails_open(self) -> None:
        self.job("j1")
        with mock.patch.object(LocalStore, "unfinished_work", side_effect=RuntimeError("boom")):
            self.assertIsNone(self.stop())
        self.assertIsNone(self.store.get_session(session_id="agent-1"))

    def test_the_hook_switch_turns_it_off(self) -> None:
        self.job("j1")
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(self.stop())
        self.assertIsNone(self.store.get_session(session_id="agent-1"))

    def test_a_top_level_session_is_never_touched(self) -> None:
        self.job("j-top", who="Priam")
        self.assertIsNone(evaluate_subagent_stop({"agent_id": "p"}, self.cfg))
        self.assertTrue(self.store.get_session(session_id="p")["state"] == "active")


if __name__ == "__main__":
    unittest.main()
