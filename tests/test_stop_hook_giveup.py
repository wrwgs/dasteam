# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The Stop hook's give-up ends a chain of forced continuations, for a missing listener as for unread
mail; a later turn end still demands the listener, and not the mail given up on. A stale status alone
forces no turn, before or after a give-up."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters.stop_hook import MAX_BLOCKS, evaluate_stop_hook
from dasteam.config import load_config
from dasteam.store.db import LocalStore
from dasteam.util import now_ts


class TestStopHookGiveUp(unittest.TestCase):
    def setUp(self) -> None:
        env = mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": ""})
        env.start()
        self.addCleanup(env.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="s", agent="Worker", topics=["t"], cli="claude")
        self.store.declare_free(agent="Worker", free=0, session_id="s")
        self.turns = 0

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def stop(self) -> dict[str, Any] | None:
        """A turn end; every one after the first of the test continues a blocked stop."""
        self.turns += 1
        return evaluate_stop_hook("claude", {"session_id": "s", "stop_hook_active": self.turns > 1}, self.cfg)

    def reason(self) -> str:
        res = self.stop()
        self.assertIsNotNone(res)
        self.assertEqual(res["decision"], "block")
        return res["reason"]

    def listen(self) -> None:
        self.store.register_listener(listener_id="l", agent="Worker", topics=["t"], session_id="s", pid=os.getpid())

    def mail(self) -> None:
        self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="request", body="do it")

    def alerts(self) -> list[dict[str, Any]]:
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "stop_hook_giveup"]

    def age_status(self) -> None:
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET status = 'doing x', status_at = ?", (now_ts() - 1200,))

    def give_up_on_mail(self) -> None:
        self.listen()
        self.mail()
        for _ in range(MAX_BLOCKS):
            self.assertIn("1 unread actionable", self.reason())
        self.assertIsNone(self.stop())
        [alert] = self.alerts()
        self.assertIn("unread=1, listener=ok", alert["detail"])

    def test_the_mail_given_up_on_does_not_block_again(self) -> None:
        self.give_up_on_mail()
        self.turns = 0  # a later turn, not a continuation
        for _ in range(2 * MAX_BLOCKS):
            self.assertIsNone(self.stop())
        # Long after the chain went stale, it is still the same unread mail.
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE stop_hook_state SET updated_at = updated_at - 7200")
        self.assertIsNone(self.stop())

    def test_new_mail_after_a_give_up_blocks_again(self) -> None:
        self.give_up_on_mail()
        self.mail()
        for _ in range(MAX_BLOCKS):
            self.assertIn("2 unread actionable", self.reason())
        self.assertIsNone(self.stop())
        self.assertIsNone(self.stop())

    def test_a_missing_listener_still_blocks_after_a_give_up(self) -> None:
        self.give_up_on_mail()
        self.store.unregister_listener(listener_id="l")
        self.turns = 0  # a later turn
        for _ in range(MAX_BLOCKS):
            reason = self.reason()
            self.assertIn("no active listener", reason)
            self.assertNotIn("unread actionable", reason)
        self.assertIsNone(self.stop())
        self.listen()
        self.turns = 0
        self.assertIsNone(self.stop())

    def test_a_missing_listener_blocks_a_bounded_number_of_times(self) -> None:
        for _ in range(3):  # each later turn is blocked again, and ends again
            self.turns = 0
            for _ in range(MAX_BLOCKS):
                self.assertIn("no active listener", self.reason())
            self.assertIsNone(self.stop())
            self.assertIsNotNone(self.store.get_session(session_id="s")["turn_end_at"])
        alerts = self.alerts()  # the managers hear of it
        self.assertTrue(alerts)
        self.assertIn("unread=0, listener=missing", alerts[0]["detail"])

    def test_the_bound_holds_for_every_cli(self) -> None:
        cases = {
            "claude": ({"session_id": "claude-s"}, "stop_hook_active"),
            "codex": ({"session_id": "codex-s"}, "stop_hook_active"),
            "grok": ({"sessionId": "grok-s", "reason": "end_turn"}, "stopHookActive"),
            "agy": ({"conversationId": "agy-s"}, "continuation_active"),
        }
        for cli, (payload, flag) in cases.items():
            with self.subTest(cli=cli):
                name = f"Member-{cli}"
                self.store.join_session(session_id=f"{cli}-s", agent=name, topics=["t"], cli=cli)
                self.store.declare_free(agent=name, free=0, session_id=f"{cli}-s")
                blocked = [evaluate_stop_hook(cli, {**payload, flag: n > 0}, self.cfg) is not None
                           for n in range(MAX_BLOCKS + 1)]
                self.assertEqual(blocked, [True] * MAX_BLOCKS + [False])

    def test_a_turn_end_that_continues_nothing_is_always_blocked(self) -> None:
        for _ in range(3 * MAX_BLOCKS):
            self.turns = 0
            self.assertIn("no active listener", self.reason())

    def test_mail_and_a_missing_listener_end_the_chain_together(self) -> None:
        self.mail()
        for _ in range(MAX_BLOCKS):
            reason = self.reason()
            self.assertIn("unread actionable", reason)
            self.assertIn("no active listener", reason)
        self.assertIsNone(self.stop())
        self.turns = 0
        reason = self.reason()
        self.assertNotIn("unread actionable", reason)
        self.assertIn("no active listener", reason)

    def test_progress_on_mail_does_not_let_a_missing_listener_through(self) -> None:
        self.mail()
        self.mail()
        self.reason()
        # Both are read and one new one arrives: progress on mail, but nobody listens.
        self.store.check_inbox(agent="Worker", topics=["t"], session_id="s", mark_read=True)
        self.mail()
        reason = self.reason()
        self.assertIn("1 unread actionable", reason)
        self.assertIn("no active listener", reason)

    def test_a_stale_status_alone_does_not_block_after_a_give_up(self) -> None:
        self.give_up_on_mail()
        self.age_status()
        self.turns = 0
        self.assertIsNone(self.stop())
        # New mail blocks a later turn end, and its notice names the stale status too.
        self.mail()
        self.turns = 0
        reason = self.reason()
        self.assertIn("2 unread actionable", reason)
        self.assertIn("your `msg status` is", reason)


if __name__ == "__main__":
    unittest.main()
