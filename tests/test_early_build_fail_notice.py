# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Tests for early mail when a job's first build shard fails with shards left (#8443)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from dasteam.config import load_config
from dasteam.queue.dispatcher import Dispatcher, _JobRec
from dasteam.queue.scheduler import shard_specs
from dasteam.store import LocalStore
from dasteam.util import now_ts

BUILD_FAIL_MAILED_KEY = "build_fail_mailed"


class TestEarlyBuildFailNotice(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir(parents=True)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.join_session(
            session_id="a-sid",
            agent="Alice",
            topics=["team-t"],
            role="member",
            cli="claude",
            status="testing",
            create_topics=True,
        )

    def tearDown(self) -> None:
        pass

    def _make_dispatcher(self) -> Dispatcher:
        return Dispatcher(self.store, self.cfg, queue_name="default")

    def _submit_job(self, shards: list[dict], *, notify_on: str = "terminal", label: str = "build-test") -> dict:
        manifest = {
            "version": 1,
            "cwd": str(self.tmp.name),
            "label": label,
            "shards": shards,
        }
        return self.store.submit_job(
            queue_name="default",
            who="Alice",
            team="default",
            prio="medium",
            label=label,
            manifest=manifest,
            notify_to="Alice",
            notify_topic="team-t",
            notify_on=notify_on,
        )

    def _settle(self, disp: Dispatcher, job: dict, shard_updates: list[dict], *, now: float | None = None) -> None:
        t = now_ts() if now is None else now
        st = SimpleNamespace(now=t, online_workers={"local"}, tree_jobs={})
        jr = _JobRec(
            job=job,
            spec_by_id=shard_specs(job),
            rows_by_id={s["shard_id"]: s for s in job["shards"]},
            cancel_all=False,
            cancel_shards=set(),
            shard_updates=list(shard_updates),
            tree_unusable=None,
            run_hosts={},
            build_updates=[],
        )
        disp._settle_job(st, jr)

    def _queue_mail(self, agent: str = "Alice") -> list[dict]:
        return [
            m
            for m in self.store.check_inbox(agent=agent, topics=["team-t"])["messages"]
            if m["sender"].startswith("queue.")
        ]

    def test_first_build_fail_with_shards_left_mails_once(self) -> None:
        job = self._submit_job([
            {"id": "b1", "kind": "build", "cmd": ["false"]},
            {"id": "b2", "kind": "build", "cmd": ["true"]},
            {"id": "t1", "kind": "test", "cmd": ["true"], "after": ["b2"]},
        ])
        disp = self._make_dispatcher()
        job = self.store.get_job(job["id"])
        # Mark b1 failed while b2 is running and t1 is pending.
        by_id = {s["shard_id"]: s for s in job["shards"]}
        by_id["b1"].update(state="failed", exit_code=2, ended_at=now_ts())
        by_id["b2"].update(state="running", started_at=now_ts())
        self._settle(disp, job, [
            {"shard_id": "b1", "state": "failed", "exit_code": 2, "ended_at": now_ts()},
            {"shard_id": "b2", "state": "running", "started_at": now_ts()},
        ])

        msgs = self._queue_mail()
        self.assertEqual(len(msgs), 1)
        m = msgs[0]
        self.assertEqual(m["kind"], "queue-fail")
        self.assertEqual(m["to"], ["Alice"])
        self.assertEqual(m["job_id"], job["id"])
        self.assertIn(
            f"build b1 failed, job continues, 2 shards left; queue cancel {job['id']} to stop",
            m["body"],
        )
        self.assertIn(job["id"], self.store.get_queue_meta("default", BUILD_FAIL_MAILED_KEY))

    def test_second_build_fail_and_restart_do_not_remail(self) -> None:
        job = self._submit_job([
            {"id": "b1", "kind": "build", "cmd": ["false"]},
            {"id": "b2", "kind": "build", "cmd": ["false"]},
            {"id": "t1", "kind": "test", "cmd": ["true"]},
        ])
        disp = self._make_dispatcher()
        job = self.store.get_job(job["id"])
        by_id = {s["shard_id"]: s for s in job["shards"]}
        by_id["b1"].update(state="failed", exit_code=1, ended_at=now_ts())
        by_id["b2"].update(state="running", started_at=now_ts())
        by_id["t1"].update(state="running", started_at=now_ts())
        self._settle(disp, job, [
            {"shard_id": "b1", "state": "failed", "exit_code": 1, "ended_at": now_ts()},
            {"shard_id": "b2", "state": "running", "started_at": now_ts()},
            {"shard_id": "t1", "state": "running", "started_at": now_ts()},
        ])
        self.assertEqual(len(self._queue_mail()), 1)

        # Second build fails in the same dispatcher instance -> no re-mail.
        job = self.store.get_job(job["id"])
        by_id = {s["shard_id"]: s for s in job["shards"]}
        by_id["b2"].update(state="failed", exit_code=1, ended_at=now_ts())
        self._settle(disp, job, [
            {"shard_id": "b2", "state": "failed", "exit_code": 1, "ended_at": now_ts()},
        ])
        self.assertEqual(self._queue_mail(), [])

        # Restart dispatcher -> still no re-mail when another shard moves.
        disp2 = self._make_dispatcher()
        job = self.store.get_job(job["id"])
        self._settle(disp2, job, [
            {"shard_id": "t1", "state": "ready", "ready_at": now_ts()},
        ])
        self.assertEqual(self._queue_mail(), [])

        # When the last shard finishes, terminal mail IS sent and meta is cleaned up.
        job = self.store.get_job(job["id"])
        by_id = {s["shard_id"]: s for s in job["shards"]}
        by_id["t1"].update(state="done", exit_code=0, ended_at=now_ts())
        self._settle(disp2, job, [
            {"shard_id": "t1", "state": "done", "exit_code": 0, "ended_at": now_ts()},
        ])
        term_msgs = self._queue_mail()
        self.assertEqual(len(term_msgs), 1)
        self.assertIn(f"queue job {job['id']}", term_msgs[0]["body"])
        self.assertNotIn(job["id"], self.store.get_queue_meta("default", BUILD_FAIL_MAILED_KEY) or [])

    def test_solo_or_last_build_fail_does_not_double_mail(self) -> None:
        job = self._submit_job([
            {"id": "b1", "kind": "build", "cmd": ["false"]},
        ])
        disp = self._make_dispatcher()
        job = self.store.get_job(job["id"])
        by_id = {s["shard_id"]: s for s in job["shards"]}
        by_id["b1"].update(state="failed", exit_code=2, ended_at=now_ts())
        self._settle(disp, job, [
            {"shard_id": "b1", "state": "failed", "exit_code": 2, "ended_at": now_ts()},
        ])

        msgs = self._queue_mail()
        self.assertEqual(len(msgs), 1)
        self.assertIn(f"queue job {job['id']}", msgs[0]["body"])
        self.assertNotIn("job continues", msgs[0]["body"])

    def test_build_fail_with_only_dependent_pending_shards_skipped_does_not_double_mail(self) -> None:
        job = self._submit_job([
            {"id": "b1", "kind": "build", "cmd": ["false"]},
            {"id": "t1", "kind": "test", "cmd": ["true"], "after": ["b1"]},
        ])
        disp = self._make_dispatcher()
        job = self.store.get_job(job["id"])
        by_id = {s["shard_id"]: s for s in job["shards"]}
        by_id["b1"].update(state="failed", exit_code=2, ended_at=now_ts())
        self._settle(disp, job, [
            {"shard_id": "b1", "state": "failed", "exit_code": 2, "ended_at": now_ts()},
        ])

        msgs = self._queue_mail()
        self.assertEqual(len(msgs), 1)
        self.assertNotIn("job continues", msgs[0]["body"])

    def test_notify_never_and_non_build_fail_send_no_early_mail(self) -> None:
        j_never = self._submit_job([
            {"id": "b1", "kind": "build", "cmd": ["false"]},
            {"id": "t1", "kind": "test", "cmd": ["true"]},
        ], notify_on="never")
        j_test = self._submit_job([
            {"id": "t1", "kind": "test", "cmd": ["false"]},
            {"id": "t2", "kind": "test", "cmd": ["true"]},
        ])
        disp = self._make_dispatcher()
        for job, sid in ((self.store.get_job(j_never["id"]), "b1"), (self.store.get_job(j_test["id"]), "t1")):
            by_id = {s["shard_id"]: s for s in job["shards"]}
            by_id[sid].update(state="failed", exit_code=1, ended_at=now_ts())
            self._settle(disp, job, [
                {"shard_id": sid, "state": "failed", "exit_code": 1, "ended_at": now_ts()},
            ])
        self.assertEqual(self._queue_mail(), [])


if __name__ == "__main__":
    unittest.main()
