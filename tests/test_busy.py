# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Admission control (`queue busy`): above `busy_core_h` of waiting work the queue refuses new
jobs (exit 76) and subscribes their submitters to one `queue_room` mail, sent once the waiting work
is at or below `room_core_h`; a high job is admitted, waiting for its approval."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import BUSY_STALE_S, Dispatcher
from dasteam.queue.scheduler import Accounts, History, busy_after, busy_limit_after, plan, waiting_core_s, waiting_shards
from dasteam.store.db import LocalStore
from dasteam.util import EX_BUSY, EX_TEMPFAIL, WAIT_SLICE_S, now_ts
from cluster import COMMIT, COORDINATOR, git_server_toml, git_workspace, worker_view

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


def _job(jid: str, shards: list[tuple[str, str]], **extra: object) -> dict:
    """A queued job whose shards (id, state) each declare 1 hour on 2 cores."""
    return {
        "id": jid, "who": "w", "team": "default", "prio": "medium", "state": "queued", "created_at": 0.0,
        "cancel_requested": False, "cancel_shards": [],
        "manifest": {"source": COMMIT, "shards": [{"id": sid, "cores": 2, "expected_s": 3600.0, "writes": [], "pools": {},
                                 "key_exact": f"k|{jid}|{sid}", "key_family": "k|cmd"} for sid, _ in shards]},
        "shards": [{"shard_id": sid, "state": st, "ready_at": 0.0} for sid, st in shards],
        **extra,
    }


class TestWaitingWorkAndHysteresis(unittest.TestCase):
    def test_waiting_work_counts_every_shard_not_started(self) -> None:
        jobs = [
            _job("a", [("s1", "ready"), ("s2", "pending"), ("s3", "running"), ("s4", "done")]),
            _job("b", [("s1", "ready")], cancel_requested=True),
            _job("c", [("s1", "ready"), ("s2", "ready")], cancel_shards=["s2"]),
        ]
        hist = History([])
        self.assertEqual(waiting_core_s(jobs, hist) / 3600.0, 6.0)  # a/s1, a/s2, c/s1 at 2 core-h each
        self.assertEqual(waiting_core_s(jobs, hist, {("a", "s1")}) / 3600.0, 4.0)  # started this tick
        # The scheduler's estimate: history replaces the declaration.
        rows = [{"key_exact": "k|c|s1", "key_family": "k|cmd", "anon_gib": 1.0, "mean_gib": None, "mean_cores": 4.0,
                 "wall_s": 900.0, "exit_code": 0, "recorded_at": 0.0}]
        self.assertEqual(History(rows).shard_estimate(jobs[2]["manifest"]["shards"][0]), (900.0, 4.0))
        self.assertEqual(waiting_core_s(jobs, History(rows)) / 3600.0, 5.0)

    def test_one_transition_per_crossing(self) -> None:
        cfg = QueueConfig(busy_core_h=8.0)
        self.assertEqual(cfg.room_threshold_core_h(), 4.0)
        active, flips = False, 0
        for w in (2, 9, 7, 5, 4.5, 9, 4, 6, 7.9, 8.5, 3):
            now = busy_after(active, w, cfg)
            flips += now != active
            active = now
        self.assertEqual(flips, 4)  # busy at 9, room at 4, busy at 8.5, room at 3
        self.assertFalse(busy_after(True, 100.0, QueueConfig()))  # 0: off
        self.assertTrue(busy_after(True, 2.5, QueueConfig(busy_core_h=8.0, room_core_h=2.0)))

    def test_waiting_shards_and_independent_hysteresis(self) -> None:
        jobs = [
            _job("a", [("s1", "ready"), ("s2", "pending"), ("s3", "running"), ("s4", "done")]),
            _job("b", [("s1", "ready")], cancel_requested=True),
            _job("c", [("s1", "ready"), ("s2", "ready")], cancel_shards=["s2"]),
        ]
        self.assertEqual(waiting_shards(jobs), 2)  # a/s1, c/s1 (excludes pending a/s2)
        self.assertEqual(waiting_shards(jobs, {("a", "s1")}), 1)

        cfg = QueueConfig()
        self.assertEqual((cfg.busy_shards, cfg.room_threshold_shards()), (2000, 1000))
        cfg = QueueConfig(busy_core_h=8.0, busy_shards=2000)
        self.assertFalse(busy_after(False, 2.0, cfg, 2000))  # at limit, not above
        self.assertTrue(busy_after(False, 2.0, cfg, 2001))  # over shard limit only
        self.assertTrue(busy_after(True, 2.0, cfg, 1001))  # stays busy above room threshold (1000)
        self.assertFalse(busy_after(True, 2.0, cfg, 1000))  # room at threshold
        # 0 disables busy_shards independently of busy_core_h
        self.assertFalse(busy_after(True, 0.0, QueueConfig(busy_shards=0), 5000))
        self.assertTrue(busy_after(False, 9.0, QueueConfig(busy_core_h=8.0, busy_shards=0), 5000))
        # Per-limit hysteresis keeps each threshold independent
        self.assertFalse(busy_limit_after(False, 1200, 2000, 1000))
        self.assertTrue(busy_limit_after(True, 1200, 2000, 1000))

    def test_a_high_job_admitted_while_busy_starts_nothing_until_approved(self) -> None:
        def why(job: dict) -> str | None:
            res = plan(jobs=[job], running=[],
                       accounts=Accounts(), history=History([]), cfg=QueueConfig(), now=now_ts(), workers=[worker_view(QueueConfig(), COORDINATOR, cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=64.0, running=[])])
            return res.blocked_reasons.get((job["id"], "s1")), [c.shard_id for c in res.starts]

        held = _job("h", [("s1", "ready")], prio="high", approval="pending", busy_admission="admitted")
        self.assertEqual(why(held), ("approval", []))
        self.assertEqual(why({**held, "approval": "approved"}), (None, ["s1"]))
        self.assertEqual(why({**held, "busy_admission": None}), (None, ["s1"]))  # admitted with room: as medium


class _BusyCase(unittest.TestCase):
    busy_core_h = 6.0
    busy_shards: int | None = None
    room_shards: int | None = None

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        qlines = [f"busy_core_h = {self.busy_core_h}"]
        if self.busy_shards is not None:
            qlines.append(f"busy_shards = {self.busy_shards}")
        if self.room_shards is not None:
            qlines.append(f"room_shards = {self.room_shards}")
        (self.home / "config.toml").write_text(
            git_server_toml(Path(self.tmp.name) / "git", queue_lines="\n".join(qlines)))
        self.ws = git_workspace(Path(self.tmp.name) / "ws")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="a", agent="Priam", topics=["t"], role="architect", status="designing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="benchmarking")
        self.store.join_session(session_id="p", agent="Paris", topics=["t"], status="building")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        # A 16-core host: a shard's cores are capped at the host's, and the jobs below declare 16.
        self._cores = mock.patch.object(os, "cpu_count", return_value=16)
        self._cores.start()

    def tearDown(self) -> None:
        self._cores.stop()
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def stop_dispatcher(self, disp: Dispatcher) -> None:
        """Shut down a test dispatcher before its temporary Git root is removed."""
        try:
            if disp._source_sweep_thread is not None:
                disp._source_sweep_thread.join(60.0)
                self.assertFalse(disp._source_sweep_thread.is_alive(), "source sweep outlived dispatcher shutdown")
        finally:
            disp._release_lock()

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def submit(self, who: str, *extra: str) -> tuple[int, str, str]:
        """A job of 4 core-hours (15 minutes on 16 cores, no history)."""
        return self.q("submit", "--who", who, "--no-writes", "--after", "none", "--cwd", str(self.ws), "--cores", "16",
                      "--expected", "900", "--long", "a test", *extra, "--", "true")

    def submit_detected(self, *extra: str) -> tuple[int, str, str]:
        """The same job without an explicit submitter: identity comes from the CLI session."""
        return self.q("submit", "--no-writes", "--after", "none", "--cwd", str(self.ws), "--cores", "16",
                      "--expected", "900", "--long", "a test", *extra, "--", "true")

    def join_subagent(self, name: str = "Hector.step") -> None:
        self.store.join_session(session_id="h-sub", agent=name, topics=[], status="testing")
        self.store.add_task(topic="t", title="run the suite", owner=name, assigner="Hector",
                            brief={"goal": "g", "done": "d", "cap": "1h"})

    def detect_as_root_or_subagent(self) -> None:
        """A real captured pair: root and child shells share both values and all variable names."""
        os.environ.update({
            "CLAUDE_CODE_SESSION_ID": "h",
            "CLAUDE_CODE_CHILD_SESSION": "1",
            "DASTEAM_AS": "Hector",
        })
        os.environ.pop("QUEUE_WHO", None)

    def set_busy(self, active: bool = True, age_s: float = 0.0) -> None:
        self.store.set_queue_meta("default", "last_tick", {"t": now_ts() - age_s, "busy": {
            "active": active, "waiting_core_h": 9.0, "busy_core_h": 8.0, "room_core_h": 4.0}})

    def mail(self, kind: str) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == kind]

    def active_jobs(self) -> list[dict]:
        return self.store.list_jobs(queue_name="default", active_only=True)


class TestAdmission(_BusyCase):
    def test_explicit_subagent_identity_owns_results_and_room_mail(self) -> None:
        self.join_subagent()
        self.detect_as_root_or_subagent()
        rc, out, _ = self.submit_detected("--who", "Hector.step")
        self.assertEqual(rc, 0)
        job = self.store.get_job(out.split()[0])
        self.assertEqual((job["who"], job["notify_to"], job["notify_topic"]), ("Hector.step", "Hector.step", "t"))

        self.set_busy()
        rc, _, _ = self.submit_detected("--who", "Hector.step", "--label", "subagent suite")
        self.assertEqual(rc, EX_BUSY)
        self.assertEqual([(w["who"], w["topic"]) for w in self.store.room_waiters(queue_name="default")],
                         [("Hector.step", "t")])
        Dispatcher(self.store, self.cfg, queue_name="default")._mail_room(0.0)
        room = self.mail("queue_room")
        self.assertEqual(len(room), 1)
        self.assertEqual(room[0]["to"], ["Hector.step"])
        self.assertIn("subagent suite", room[0]["body"])

    def test_room_mail_reaches_silent_subagent_and_falls_back_to_parent_when_gone(self) -> None:
        import sqlite3
        self.join_subagent("Hector.slow")
        self.set_busy()
        self.assertEqual(self.submit("Hector.slow", "--label", "slow suite")[0], EX_BUSY)
        # Sub-agent waited past who_stale_s without a listener, still active: its own mailbox still gets queue_room.
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("UPDATE sessions SET heartbeat_at = ? WHERE session_id = ?",
                     (now_ts() - 3 * self.cfg.who_stale_s, "h-sub"))
        conn.commit()
        conn.close()
        Dispatcher(self.store, self.cfg, queue_name="default")._mail_room(0.0)
        room = self.mail("queue_room")
        self.assertEqual(len(room), 1)
        self.assertEqual(sorted(room[0]["to"]), ["Hector", "Hector.slow"])

        # Once the sub-agent retires, room mail for a subsequent refusal falls back to its parent only.
        self.assertEqual(self.submit("Hector.slow", "--label", "after retire")[0], EX_BUSY)
        self.store.leave_session(session_id="h-sub")
        Dispatcher(self.store, self.cfg, queue_name="default")._mail_room(0.0)
        room = self.mail("queue_room")
        self.assertEqual(len(room), 2)
        self.assertEqual(room[-1]["to"], ["Hector"])

    def test_root_with_its_own_child_is_refused_without_an_explicit_identity(self) -> None:
        self.join_subagent()
        self.detect_as_root_or_subagent()
        rc, _, err = self.submit_detected()
        self.assertNotEqual(rc, 0)
        self.assertIn("Hector.step", err)
        self.assertIn("--who", err)
        self.assertEqual(self.active_jobs(), [])

        self.store.join_session(session_id="h-sub-2", agent="Hector.other", topics=[], status="testing")
        rc, _, err = self.submit_detected()
        self.assertNotEqual(rc, 0)
        self.assertIn("Hector.other", err)
        self.assertEqual(self.active_jobs(), [])

    def test_explicit_overrides_win_and_approval_decision_follows_the_submitter(self) -> None:
        self.join_subagent()
        self.detect_as_root_or_subagent()
        os.environ["QUEUE_WHO"] = "Paris"
        rc, out, _ = self.submit_detected()
        self.assertEqual(rc, 0)
        self.assertEqual(self.store.get_job(out.split()[0])["who"], "Paris")

        rc, out, _ = self.submit_detected("--who", "Priam")
        self.assertEqual(rc, 0)
        self.assertEqual(self.store.get_job(out.split()[0])["who"], "Priam")

        rc, out, _ = self.submit_detected("--who", "Hector.step", "--prio", "high", "--reason", "release blocker")
        self.assertEqual(rc, 0)
        jid = out.split()[0]
        job = self.store.get_job(jid)
        self.assertEqual((job["who"], job["notify_to"]), ("Hector.step", "Hector.step"))
        self.assertIn("Hector.step asks for high priority", self.mail("approval")[-1]["body"])
        self.assertEqual(self.q("approve", jid, "--who", "Priam")[0], 0)
        self.assertEqual(self.mail("approval")[-1]["to"], ["Hector.step"])

    def test_no_children_keeps_root_resolution_unchanged(self) -> None:
        self.detect_as_root_or_subagent()
        os.environ["DASTEAM_AS"] = "Priam"  # ambient inheritance is not an explicit queue override
        rc, out, _ = self.submit_detected()
        self.assertEqual(rc, 0)
        job = self.store.get_job(out.split()[0])
        self.assertEqual((job["who"], job["notify_to"], job["notify_topic"]), ("Hector", "Hector", "t"))

    def test_read_only_commands_need_no_identity_and_acting_ones_refuse(self) -> None:
        self.join_subagent()
        self.detect_as_root_or_subagent()
        rc, out, _ = self.submit_detected("--who", "Hector.step")
        self.assertEqual(rc, 0)
        jid = out.split()[0]
        for argv in (("list",), ("list", "--shards"), ("list", "--all"), ("show", jid), ("show", jid, "--full"),
                     ("status", jid), ("workers",), ("history",)):
            rc, _, err = self.q(*argv)
            self.assertEqual((rc, err), (0, ""), argv)
        for argv in (("prio", jid, "low"), ("approve", jid), ("deny", jid, "no"), ("wait", jid),
                     ("cancel", jid), ("hold", "--reason", "testing"), ("resume",)):
            with mock.patch("dasteam.queue.cli._wait_for_job", return_value=(0, {})) as waited:
                rc, _, err = self.q(*argv)
            self.assertNotEqual(rc, 0, argv)
            self.assertIn("identity ambiguous", err, argv)
            self.assertIn("QUEUE_WHO=NAME", err, argv)
            self.assertFalse(waited.called, argv)
        self.assertEqual(self.store.get_job(jid)["prio"], "medium")
        self.assertFalse(self.store.get_job(jid)["cancel_requested"])
        self.assertIsNone(self.store.get_queue_meta("default", "hold"))

        os.environ["QUEUE_WHO"] = "Hector.step"
        self.assertEqual(self.q("cancel", jid)[0], 0)
        os.environ["QUEUE_WHO"] = "Priam"  # an architect may stop every team's work
        self.assertEqual(self.q("hold", "--reason", "testing")[0], 0)
        self.assertEqual(self.store.get_queue_meta("default", "hold")["who"], "Priam")
        self.assertEqual(self.q("resume")[0], 0)
        path = self.cfg.logs_dir / "queue-default.jsonl"
        events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([(e["ev"], e["by"]) for e in events if e["ev"] in ("cancel", "hold", "resume")],
                         [("cancel", "Hector.step"), ("hold", "Priam"), ("resume", "Priam")])

    def test_wait_takes_who_and_needs_none_for_an_explicit_slice(self) -> None:
        self.join_subagent()
        self.detect_as_root_or_subagent()
        rc, out, _ = self.submit_detected("--who", "Hector.step")
        jid = out.split()[0]

        def slice_of(*argv: str) -> float:
            with mock.patch("dasteam.queue.cli._wait_for_job", return_value=(EX_TEMPFAIL, {})) as waited:
                rc, _, err = self.q("wait", jid, *argv)
            self.assertEqual((rc, err), (EX_TEMPFAIL, ""), argv)
            return waited.call_args.kwargs["slice_s"]

        self.assertEqual(slice_of("--who", "Hector.step"), WAIT_SLICE_S)
        self.assertEqual(slice_of("--who", "Hector"), 0.0)
        self.assertEqual(slice_of("--slice", "5"), 5.0)  # an explicit slice needs no identity
        os.environ["QUEUE_WHO"] = "Hector.step"  # the one-call prefix form
        self.assertEqual(slice_of(), WAIT_SLICE_S)

    def test_a_busy_queue_refuses_with_76_and_subscribes_the_submitter(self) -> None:
        self.set_busy()
        rc, out, err = self.submit("Hector", "--label", "suite")
        self.assertEqual((rc, out), (EX_BUSY, ""))
        self.assertIn("queue busy: 9.0 core-h waiting (busy above 8, room at 4); the job is not queued", err)
        self.assertEqual(self.active_jobs(), [])
        self.assertEqual(self.submit("Hector", "--prio", "low")[0], EX_BUSY)  # low too
        self.assertEqual(self.submit("Hector", "--exclusive", "timing")[0], EX_BUSY)  # exclusive: as before
        waiters = self.store.room_waiters(queue_name="default")
        self.assertEqual([(w["who"], w["topic"], w["refusals"]) for w in waiters], [("Hector", "t", 3)])
        self.assertIn("suite", waiters[0]["labels"])
        self.assertIn("[BUSY] 9.0 core-h waiting", self.q("list")[1])

    def test_a_stale_flag_or_a_queue_with_room_refuses_nothing(self) -> None:
        self.set_busy(age_s=BUSY_STALE_S + 5)
        self.assertEqual(self.submit("Hector")[0], 0)
        self.assertNotIn("[BUSY]", self.q("list")[1])
        self.set_busy(active=False)
        self.assertEqual(self.submit("Hector")[0], 0)
        self.assertIn("9.0 core-h waiting", self.q("list")[1])
        self.assertEqual(self.store.room_waiters(queue_name="default"), [])

    def test_high_is_admitted_approved_at_once_else_pending_without_starting(self) -> None:
        self.set_busy()
        rc, out, _ = self.submit("Priam", "--prio", "high", "--reason", "hotfix")  # an architect's own: approved
        self.assertEqual(rc, 0)
        job = self.store.get_job(out.split()[0])
        self.assertEqual((job["approval"], job["busy_admission"]), ("approved", None))

        rc, out, _ = self.submit("Hector", "--prio", "high", "--reason", "release blocker")
        self.assertEqual(rc, 0)
        self.assertIn("the queue is busy: it starts nothing until approved", out)
        jid = out.split()[0]
        self.assertEqual(self.store.get_job(jid)["busy_admission"], "admitted")
        self.assertIn("the queue is busy: it starts nothing until approved", self.mail("approval")[-1]["body"])
        self.assertEqual(self.q("approve", jid, "--who", "Priam")[0], 0)
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["cancel_requested"]), ("approved", False))
        self.assertEqual(self.store.room_waiters(queue_name="default"), [])

    def test_a_denial_while_busy_refuses_the_job_and_one_with_room_runs_it_as_medium(self) -> None:
        self.set_busy()
        _, out, _ = self.submit("Hector", "--prio", "high", "--reason", "impatient", "--label", "bench")
        jid = out.split()[0]
        self.assertEqual(self.q("deny", jid, "routine work", "--who", "Priam")[0], 0)
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["cancel_requested"], job["busy_admission"]), ("denied", True, "refused"))
        self.assertIn("the queue is busy: the job is refused", self.mail("approval")[-1]["body"])
        self.assertEqual([(w["who"], w["labels"]) for w in self.store.room_waiters(queue_name="default")],
                         [("Hector", "bench")])
        self.store.update_job_state(job_id=jid, state="cancelled", ended_at=now_ts())
        rc, out, _ = self.q("wait", jid)
        self.assertEqual(rc, EX_BUSY)

        _, out, _ = self.submit("Paris", "--prio", "high", "--reason", "impatient")
        jid = out.split()[0]
        self.set_busy(active=False)
        self.assertEqual(self.q("deny", jid, "routine work", "--who", "Priam")[0], 0)
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["cancel_requested"], job["busy_admission"]), ("denied", False, "admitted"))
        self.assertIn("runs as medium", self.mail("approval")[-1]["body"])


class TestDispatcherAdmission(_BusyCase):
    def tick(self, disp: Dispatcher) -> dict:
        disp.tick()
        return self.store.get_queue_meta("default", "last_tick")["busy"]

    def test_busy_episode_room_mail_and_counts(self) -> None:
        # 2026-12-18 23:59:59 PST: pin every owner of a now_ts alias so a real midnight
        # cannot reset the daily counters halfway through this scenario.
        fixed = datetime(2026, 12, 19, 7, 59, 59, tzinfo=timezone.utc).timestamp()
        self.cfg.timezone = "America/Los_Angeles"
        for owner in (__name__, "dasteam.queue.cli", "dasteam.store.db", "dasteam.queue.dispatcher"):
            self.enterContext(mock.patch(f"{owner}.now_ts", return_value=fixed))
        # HOLD: nothing starts, so the submitted work stays waiting.
        self.store.set_queue_meta("default", "hold", {"active": True, "reason": "test", "allow": [], "at": now_ts()})
        jobs = [self.submit("Paris")[1].split()[0] for _ in range(2)]  # 8 core-h > 6
        disp = Dispatcher(self.store, self.cfg, queue_name="default")
        disp._acquire_lock()
        try:
            busy = self.tick(disp)
            self.assertEqual((busy["active"], busy["waiting_core_h"], busy["episodes"]), (True, 8.0, 1))
            self.assertEqual((busy["busy_core_h"], busy["room_core_h"]), (6.0, 3.0))
            since = busy["since"]
            self.assertEqual(self.submit("Hector", "--label", "one")[0], EX_BUSY)
            self.assertEqual(self.submit("Hector", "--label", "two")[0], EX_BUSY)
            self.assertEqual(self.submit("Priam")[0], EX_BUSY)
            busy = self.tick(disp)
            self.assertEqual((busy["since"], busy["refusals"], busy["rerefusals"], busy["waiters"]), (since, 3, 0, 2))

            self.store.request_cancel(jobs[0])
            self.assertTrue(self.tick(disp)["active"])  # 4 core-h: above room at 3
            self.assertEqual(self.mail("queue_room"), [])
            self.store.request_cancel(jobs[1])
            busy = self.tick(disp)
            self.assertEqual((busy["active"], busy["since"], busy["waiting_core_h"], busy["waiters"]), (False, None, 0.0, 0))
            room = self.mail("queue_room")
            self.assertEqual(sorted(m["to"][0] for m in room), ["Hector", "Priam"])  # one each
            hector = next(m for m in room if m["to"] == ["Hector"])
            self.assertIn("refused 2 jobs of yours (one, two)", hector["body"])
            self.tick(disp)
            self.assertEqual(len(self.mail("queue_room")), 2)  # no second mail

            # A new episode: Hector refused again after his room mail is a re-refusal.
            self.submit("Paris")
            self.submit("Paris")
            self.assertTrue(self.tick(disp)["active"])
            self.assertEqual(self.submit("Hector")[0], EX_BUSY)
            busy = self.tick(disp)
            self.assertEqual((busy["episodes"], busy["refusals"], busy["rerefusals"]), (2, 4, 1))
        finally:
            self.stop_dispatcher(disp)
        # A restarted dispatcher keeps the episode and today's count.
        disp2 = Dispatcher(self.store, self.cfg, queue_name="default")
        disp2._acquire_lock()
        try:
            busy = self.tick(disp2)
            self.assertEqual((busy["active"], busy["episodes"]), (True, 2))
        finally:
            self.stop_dispatcher(disp2)
        events = [json.loads(ln)["ev"] for ln in disp.events.path.read_text().splitlines()]
        self.assertEqual([e for e in events if e in ("busy", "room")], ["busy", "room", "busy"])


class TestAdmissionOff(_BusyCase):
    busy_core_h = 0.0
    busy_shards = 0

    def test_off_by_default_publishes_the_waiting_work_only(self) -> None:
        self.assertEqual(QueueConfig().busy_core_h, 0.0)
        self.assertEqual(QueueConfig().busy_shards, 2000)
        self.store.set_queue_meta("default", "hold", {"active": True, "reason": "test", "allow": [], "at": now_ts()})
        for _ in range(3):
            self.submit("Paris")
        disp = Dispatcher(self.store, self.cfg, queue_name="default")
        disp._acquire_lock()
        try:
            disp.tick()
        finally:
            self.stop_dispatcher(disp)
        busy = self.store.get_queue_meta("default", "last_tick")["busy"]
        self.assertEqual((busy["on"], busy["active"], busy["waiting_core_h"], busy["waiting_shards"]), (False, False, 12.0, 3))
        self.assertEqual(self.submit("Hector")[0], 0)


class TestAdmissionShards(_BusyCase):
    busy_core_h = 0.0
    busy_shards = 2
    room_shards = 1

    def tick(self, disp: Dispatcher) -> dict:
        disp.tick()
        return self.store.get_queue_meta("default", "last_tick")["busy"]

    def test_waiting_shards_limit_works_independently_and_refuses_with_reason(self) -> None:
        self.store.set_queue_meta("default", "hold", {"active": True, "reason": "test", "allow": [], "at": now_ts()})
        jobs = [self.submit("Paris")[1].split()[0] for _ in range(2)]  # 2 shards == limit
        disp = Dispatcher(self.store, self.cfg, queue_name="default")
        disp._acquire_lock()
        try:
            busy = self.tick(disp)
            self.assertEqual((busy["on"], busy["active"], busy["active_core_h"], busy["active_shards"], busy["waiting_shards"]),
                             (True, False, False, False, 2))
            self.assertEqual((busy["busy_shards"], busy["room_shards"]), (2, 1))
            # Under/at limit: accepted.
            rc, out, _ = self.submit("Paris")
            self.assertEqual(rc, 0)
            jobs.append(out.split()[0])
            # Now 3 shards > 2: busy on shards only.
            busy = self.tick(disp)
            self.assertEqual((busy["active"], busy["active_core_h"], busy["active_shards"], busy["waiting_shards"]),
                             (True, False, True, 3))
            # Over limit: refused with exit 76 and clear reason naming shards.
            rc, out, err = self.submit("Hector", "--label", "shard-limit")
            self.assertEqual((rc, out), (EX_BUSY, ""))
            self.assertIn("queue busy: 3 shards waiting (busy above 2, room at 1); the job is not queued", err)
            self.assertNotIn("core-h waiting", err)
            self.assertIn("[BUSY] 12.0 core-h waiting (3 shards)", self.q("list")[1])
            # Hysteresis: dropping to 2 stays busy (room is at 1).
            self.store.request_cancel(jobs.pop())
            busy = self.tick(disp)
            self.assertEqual((busy["active"], busy["active_shards"], busy["waiting_shards"]), (True, True, 2))
            self.assertEqual(self.mail("queue_room"), [])
            # Dropping to 1 clears busy and mails room waiter.
            self.store.request_cancel(jobs.pop())
            busy = self.tick(disp)
            self.assertEqual((busy["active"], busy["active_shards"], busy["waiting_shards"]), (False, False, 1))
            room = self.mail("queue_room")
            self.assertEqual([m["to"][0] for m in room], ["Hector"])
        finally:
            self.stop_dispatcher(disp)

    def test_config_loads_busy_shards_and_room_shards(self) -> None:
        self.assertEqual((self.cfg.queue_config("default").busy_shards, self.cfg.queue_config("default").room_shards), (2, 1))
        other_home = Path(self.tmp.name) / "default_cfg"
        other_home.mkdir()
        (other_home / "config.toml").write_text(git_server_toml(Path(self.tmp.name) / "git2"))
        default_qc = load_config(home=other_home, allow_unsafe_fs=True).queue_config("default")
        self.assertEqual((default_qc.busy_shards, default_qc.room_threshold_shards()), (2000, 1000))


if __name__ == "__main__":
    unittest.main()
