# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Alert creation immediately reaches the recipients documented for each kind."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from dasteam.config import load_config
from dasteam.store.db import LocalStore


class TestAlertRecipients(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for topic in ("ops", "other"):
            self.store.create_topic(topic)
        self.store.join_session(session_id="ops-manager", agent="OpsManager", topics=["ops"], role="manager")
        self.store.join_session(session_id="other-manager", agent="OtherManager", topics=["other"], role="manager")
        self.store.join_session(session_id="worker", agent="Worker", topics=["ops", "other"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def recipients(self, kind: str) -> dict[str, list[str]]:
        return {
            message["topic"]: message["to"]
            for message in self.store.recent_messages(topics=["ops", "other"])
            if message["subject"].startswith(f"[monitor:{kind}] ")
        }

    def assert_machine_wide(self, kind: str) -> None:
        self.store.create_alert(kind=kind, dedup_key=kind, detail=f"{kind} detail")
        self.assertEqual(
            self.recipients(kind),
            {"ops": ["OpsManager"], "other": ["OtherManager"]},
        )

    def assert_member_managers(self, kind: str) -> None:
        self.store.create_alert(kind=kind, dedup_key=kind, detail=f"{kind} detail", topic="ops", agent="worker")
        self.assertEqual(
            self.recipients(kind),
            {"ops": ["OpsManager"], "other": ["OtherManager"]},
        )

    def test_shard_stalled_goes_to_submitter_before_managers(self) -> None:
        self.store.create_alert(
            kind="shard_stalled", dedup_key="shard_stalled", detail="stalled shard",
            topic="ops", agent="worker", owner="Worker",
        )
        self.assertEqual(self.recipients("shard_stalled"), {"ops": ["Worker"]})

    def test_github_unavailable_goes_to_watch_topic_managers_only(self) -> None:
        self.store.create_alert(
            kind="github_unavailable", dedup_key="github_unavailable:ops",
            detail="github_unavailable detail", topic="ops", teams=["ops"],
        )
        self.assertEqual(self.recipients("github_unavailable"), {"ops": ["OpsManager"]})

    def test_github_quota_low_goes_to_watch_topic_managers_only(self) -> None:
        self.store.create_alert(
            kind="github_quota_low", dedup_key="github_quota_low:ops",
            detail="github_quota_low detail", topic="ops", teams=["ops"],
        )
        self.assertEqual(self.recipients("github_quota_low"), {"ops": ["OpsManager"]})

    def test_stop_hook_giveup_goes_to_managers_of_every_member_team(self) -> None:
        self.assert_member_managers("stop_hook_giveup")

    def test_queue_hold_goes_machine_wide(self) -> None:
        self.assert_machine_wide("queue_hold")

    def test_est_slow_goes_machine_wide(self) -> None:
        self.assert_machine_wide("est_slow")

    def test_mem_kill_goes_machine_wide(self) -> None:
        self.assert_machine_wide("mem_kill")

    def test_checkout_broken_goes_machine_wide(self) -> None:
        self.assert_machine_wide("checkout_broken")

    def test_swap_thrash_goes_machine_wide(self) -> None:
        self.assert_machine_wide("swap_thrash")

    def test_service_restarted_goes_machine_wide(self) -> None:
        self.assert_machine_wide("service_restarted")

    def test_codex_wake_failed_goes_to_managers_of_every_member_team(self) -> None:
        self.assert_member_managers("codex_wake_failed")

    def test_lake_cache_over_cap_goes_machine_wide(self) -> None:
        self.assert_machine_wide("lake_cache_over_cap")


if __name__ == "__main__":
    unittest.main()
