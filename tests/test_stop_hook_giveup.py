# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The Stop hook's give-up covers the unread mail it was about, never a missing listener; a stale
status alone forces no turn, before or after a give-up."""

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
        for _ in range(3 * MAX_BLOCKS):
            reason = self.reason()
            self.assertIn("no active listener", reason)
            self.assertNotIn("unread actionable", reason)
        self.listen()
        self.assertIsNone(self.stop())

    def test_a_missing_listener_is_never_given_up(self) -> None:
        for _ in range(3 * MAX_BLOCKS):
            self.assertIn("no active listener", self.reason())
        [alert] = self.alerts()  # the managers hear of it, once per episode
        self.assertIn("unread=0, listener=missing", alert["detail"])

    def test_mail_is_given_up_while_the_listener_is_still_demanded(self) -> None:
        self.mail()
        for _ in range(MAX_BLOCKS):
            reason = self.reason()
            self.assertIn("unread actionable", reason)
            self.assertIn("no active listener", reason)
        for _ in range(MAX_BLOCKS):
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
