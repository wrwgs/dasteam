# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tool backstops for team discipline: status nudges, no ACK mail, leftover sub-agents, idle
members, stuck tasks, and the CLI fixes found in the transcript analysis."""

from __future__ import annotations

import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.base import AGENT_IDENTITY_ENV
from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.watch import run_codex_watcher
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.platform import process
from dasteam.queue.cli import build_parser as queue_parser
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore
from dasteam.util import EX_TEMPFAIL, EX_USAGE, WAIT_SLICE_S, now_ts, wait_slice_s
from cluster import git_server_toml, git_workspace
os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


def in_session(session: str) -> "mock._patch_dict":
    """The environment of a command an agent runs in `session`: it names no other identity (a
    suite run as a queue job inherits its job's `QUEUE_WHO`, which `queue` would credit instead)."""
    env = {k: v for k, v in os.environ.items() if k not in (*AGENT_IDENTITY_ENV, "QUEUE_WHO")}
    return mock.patch.dict("os.environ", {**env, "CLAUDE_CODE_SESSION_ID": session}, clear=True)


class TestDiscipline(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text(git_server_toml(Path(self.tmp.name) / "git"))
        self.ws = git_workspace(Path(self.tmp.name) / "ws")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for t in ("team-t", "perf"):
            self.store.create_topic(t)
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], role="manager", status="managing")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], role="developer", status="coding")
        self.store.declare_free(agent="Hector", free=0, session_id="h-sid")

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
        with redirect_stdout(out), redirect_stderr(err), in_session(session):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    # Status backstop --------------------------------------------------------------------

    def test_stop_hook_names_a_stale_status_with_another_reason_and_records_activity(self) -> None:
        self.store.register_listener(listener_id="l", agent="Hector", topics=["team-t"], session_id="h-sid", pid=1)
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg))  # fresh status
        self.sql("UPDATE sessions SET status_at = status_at - 1200, last_turn_at = last_turn_at - 1200 WHERE session_id = 'h-sid'")
        before = self.store.get_session(session_id="h-sid")["last_turn_at"]
        # A stale status alone forces no turn (nor on agy, Codex or Grok); the turn end is still activity.
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg))
        self.assertGreater(self.store.get_session(session_id="h-sid")["last_turn_at"], before)
        self.sql("UPDATE sessions SET last_turn_at = last_turn_at - 1200 WHERE session_id = 'h-sid'")
        for cli, payload in (("agy", {"conversationId": "h-sid"}), ("codex", {"session_id": "h-sid"})):
            self.assertIsNone(evaluate_stop_hook(cli, payload, self.cfg), cli)
        # Held for another reason, the notice names it too, once per stop (not on the continuation).
        self.sql("DELETE FROM listeners")
        reason = evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg)["reason"]
        self.assertIn("no active listener", reason)
        self.assertIn("your `msg status` is 20m old while you kept working", reason)
        reason = evaluate_stop_hook("claude", {"session_id": "h-sid", "stop_hook_active": True}, self.cfg)["reason"]
        self.assertIn("no active listener", reason)
        self.assertNotIn("msg status", reason)
        self.assertEqual(evaluate_stop_hook("agy", {"conversationId": "h-sid"}, self.cfg)["decision"], "continue")
        # So is a capacity left to declare, which still holds the turn end by itself.
        self.store.register_listener(listener_id="l", agent="Hector", topics=["team-t"], session_id="h-sid", pid=1)
        self.sql("UPDATE sessions SET free_at = status_at - 1 WHERE session_id = 'h-sid'")
        reason = evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg)["reason"]
        self.assertIn("your `msg status` is", reason)
        self.assertIn("declare your free slots", reason)
        self.sql("UPDATE sessions SET free_at = status_at + 1 WHERE session_id = 'h-sid'")
        self.sql("DELETE FROM listeners")
        # A status set with the read (`msg check --status`, as Codex does when woken; `msg wait --status`
        # likewise) is current: only the listener is asked for.
        self.assertEqual(self.msg("check", "--status", "answering Priam", "--free", "0")[0], 0)
        reason = evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg)["reason"]
        self.assertIn("no active listener", reason)
        self.assertNotIn("msg status", reason)

    # No ACK mail, --body, check ------------------------------------------------------------

    def test_acknowledgement_mail_is_refused(self) -> None:
        for argv in (("--kind", "ack", "plan: rebase then test"), ("Ack #12, on it",), ("Thanks — will do",),
                     ("Received; passed to our lead",)):
            rc, _, err = self.msg("send", "--to", "Priam", *argv)
            self.assertEqual(rc, EX_USAGE, argv)
            self.assertIn("msg ack", err)
        self.assertEqual(self.msg("send", "--to", "Priam", "Ack #12, on it", "--force", "the plan is in the PR")[0], 0)
        self.assertEqual(self.store.recent_messages(topics=["team-t"])[-1]["body"], "[forced: the plan is in the PR]\nAck #12, on it")
        self.assertEqual(self.msg("send", "--to", "Priam", "--force", " ", "Ack #12")[0], EX_USAGE)
        self.assertEqual(self.msg("send", "--to", "Priam", "Result: 3 failures in e2e, see log")[0], 0)
        self.assertEqual(self.msg("send", "--to", "Priam", "--body", "Ready for review: PR 12")[0], 0)
        rc, _, err = self.msg("send", "--to", "Priam", "--body", "x", "y")
        self.assertEqual(rc, EX_USAGE)
        self.assertEqual([m["body"] for m in self.store.recent_messages(topics=["team-t"])][-1], "Ready for review: PR 12")

    def test_check_exits_0_without_mail(self) -> None:
        self.assertEqual(self.msg("check", session="p-sid")[0], 0)
        self.assertEqual(self.msg("check")[1].strip(), "no new mail")
        self.assertEqual(self.msg("check", "--json")[0], 0)

    def test_search_takes_plain_text(self) -> None:
        self.store.send_message(topic="team-t", sender="Hector", to=["Priam"], kind="note", body="PR #191 lock-free x:y (draft)")
        for q in ("#191", "lock-free", "x:y", '"draft', "(draft", "191*", "lock OR nothing"):
            rc, out, err = self.msg("search", q)
            self.assertEqual(rc, 0, (q, err))
            self.assertIn("PR #191", out, q)
        self.assertEqual(self.msg("search", "NOT")[0], 0)  # a bare operator: no match, no traceback

    def test_queue_global_options_after_the_subcommand(self) -> None:
        args = queue_parser().parse_args(["show", "j1", "--json", "--home", "/h"])
        self.assertEqual((args.json, args.home, args.target), (True, "/h", "j1"))
        args = queue_parser().parse_args(["--json", "list"])
        self.assertTrue(args.json)

    def test_queue_mails_the_result_to_the_submitter_by_default(self) -> None:
        def submit(*extra: str) -> dict:
            out = io.StringIO()
            with redirect_stdout(out), redirect_stderr(io.StringIO()), \
                    in_session("h-sid"):
                rc = queue_cli(["--home", str(self.home), "submit", "--no-writes", "--after", "none", "--cwd", str(self.ws),
                                "--json", *extra, "--", "true"])
            self.assertEqual(rc, 0, out.getvalue())
            jobs = self.store.list_jobs(active_only=False, limit=50)
            return max(jobs, key=lambda j: j["created_at"])
        job = submit()
        self.assertEqual((job["who"], job["notify_to"], job["notify_topic"]), ("Hector", "Hector", "team-t"))
        self.assertIsNone(submit("--no-notify")["notify_to"])
        job = submit("--notify", "Priam")  # topic from Priam's own session (was: no mail at all)
        self.assertEqual((job["notify_to"], job["notify_topic"]), ("Priam", "team-t"))

    def test_watcher_does_not_wake_for_mail_read_meanwhile(self) -> None:
        self.store.send_message(topic="team-t", sender="Priam", to=["Hector"], kind="note", body="please look")
        out = io.StringIO()

        def read_during_debounce(_s: float) -> None:
            self.store.check_inbox(agent="Hector", topics=["team-t"], mode="direct", session_id="h-sid", mark_read=True)

        with redirect_stdout(out), mock.patch("dasteam.daemon.watch.time.sleep", side_effect=read_during_debounce):
            run_codex_watcher(self.store, self.cfg, agent="Hector", topics=["team-t"], session_id="h-sid",
                              thread_id="t", once=True, dry_run=True, debounce_s=0.1)
        self.assertNotIn("0 new mailbox", out.getvalue())
        self.assertNotIn("Agent notification", out.getvalue())

    def test_watcher_stops_when_its_session_ends(self) -> None:
        polls = []

        def retire_during_first_poll(_s: float) -> None:  # the session retires while its watcher runs
            if polls:
                raise AssertionError("kept watching")
            polls.append(_s)
            self.store.leave_session(session_id="h-sid", done_status="finished")
            self.store.send_message(topic="team-t", sender="Priam", to=["Hector"], kind="note", body="please look")

        err = io.StringIO()
        with redirect_stderr(err), mock.patch("dasteam.daemon.watch.time.sleep", side_effect=retire_during_first_poll), \
                mock.patch("dasteam.daemon.watch.wake_codex_thread", side_effect=AssertionError("woke a retired session")):
            rc = run_codex_watcher(self.store, self.cfg, agent="Hector", topics=["team-t"], session_id="h-sid",
                                   thread_id="t", heartbeat_interval_s=0.0, debounce_s=0.0)
        self.assertEqual(rc, 0)
        self.assertIn("has ended; stopping", err.getvalue())
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "codex_wake_failed"], [])

    def test_agy_subagent_turn_records_its_model(self) -> None:
        self.store.join_session(session_id="conv-p", agent="Poseidon", topics=["team-t"], cli="agy", status="leading")
        self.store.join_session(session_id="conv-s/fix", agent="Poseidon.fix", topics=[], cli="agy", status="fixing")
        payload = {"conversationId": "conv-s", "modelName": "Gemini 4 Neon (Medium)"}
        self.assertIsNone(evaluate_stop_hook("agy", payload, self.cfg))  # a sub-agent is never gated
        self.assertEqual(self.store.get_session(session_id="conv-s/fix")["model"], "Gemini 4 Neon (Medium)")
        self.assertIsNone(self.store.get_session(session_id="conv-p")["model"])
        self.assertEqual(self.store.conversation_sessions(conversation="conv"), [])  # whole ids only

    def test_turn_end_records_the_model(self) -> None:
        from dasteam.adapters.stop_hook import turn_model_effort
        transcript = Path(self.tmp.name) / "t.jsonl"
        # The model that answered, from the newest reply: not a request's (the model asked for,
        # e.g. a router's alias), not a synthetic reply, however far back it is.
        lines = [{"type": "assistant", "message": {"model": "claude-opus-5-5"}},
                 {"type": "assistant", "message": {"model": "ccs-kimi-k3.1-pro"}},
                 {"type": "assistant", "message": {"model": "<synthetic>"}},
                 {"type": "api-request", "params": {"model": "claude-router-6363"}, "pad": "x" * 200_000},
                 {"type": "user"}]
        transcript.write_text("\n".join(json.dumps(x) for x in lines), encoding="utf-8")
        self.assertEqual(turn_model_effort({"transcript_path": str(transcript)})[0], "ccs-kimi-k3.1-pro")
        self.assertEqual(turn_model_effort({"model": "claude-router-6363", "transcript_path": str(transcript)})[0], "ccs-kimi-k3.1-pro")
        codex = Path(self.tmp.name) / "c.jsonl"
        codex.write_text(json.dumps({"type": "turn_context", "payload": {"model": "gpt-6.2-astra"}}) + "\n", encoding="utf-8")
        self.assertEqual(turn_model_effort({"transcript_path": str(codex)})[0], "gpt-6.2-astra")
        # Without a transcript reply, the hook input's own.
        self.assertEqual(turn_model_effort({"model": "gpt-6.2-astra", "transcript_path": str(transcript) + ".missing"})[0], "gpt-6.2-astra")
        self.assertIsNone(turn_model_effort({"transcript_path": str(transcript) + ".missing"})[0])
        # agy names the model by its label, at the top or under `common`; nothing else is taken.
        self.assertEqual(turn_model_effort({"modelName": "Gemini 4 Neon (Medium)"})[0], "Gemini 4 Neon (Medium)")
        self.assertEqual(turn_model_effort({"common": {"modelName": "auto"}})[0], "auto")
        self.assertIsNone(turn_model_effort({"modelName": "bad\nlabel"})[0])
        self.store.touch_turn(session_id="h-sid", model="claude-fable-5-2")
        self.store.touch_turn(session_id="h-sid")  # unknown this time: keeps the last one
        [hector] = [r for r in self.store.who(topic="team-t") if r["agent"] == "Hector"]
        self.assertEqual(hector["model"], "claude-fable-5-2")

    # Monitor ----------------------------------------------------------------------------

    def monitor(self, **kw: float) -> TeamMonitor:
        self.cfg.monitor["disk_alert_gib"] = 0
        return TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0,
                           listener_grace_s=1e9, **kw)

    def test_slow_monitor_check_logs_its_duration(self) -> None:
        clock = mock.Mock()
        clock.monotonic.side_effect = lambda: clock.now
        clock.now = 0.0
        mon = self.monitor()

        def check_once() -> list[dict]:
            clock.now += 1.25
            return [{}, {}]

        mon.check_once = check_once  # type: ignore[method-assign]
        err = io.StringIO()
        with mock.patch("time.monotonic", clock.monotonic), redirect_stderr(err):
            mon.run(once=True)
        self.assertEqual(err.getvalue().splitlines(), ["dasteam monitor: check took 1.25 s (fired 2)"])

    def test_monitor_duration_summary_has_the_right_p90(self) -> None:
        clock = mock.Mock()
        clock.monotonic.side_effect = lambda: clock.now
        clock.now = 0.0
        mon = self.monitor()
        durations = iter((i / 100.0 for i in range(1, 101)))

        def check_once() -> list[dict]:
            clock.now += next(durations)
            return []

        mon.check_once = check_once  # type: ignore[method-assign]
        err = io.StringIO()
        with mock.patch("time.monotonic", clock.monotonic), redirect_stderr(err):
            for _ in range(100):
                mon.run(once=True)
        self.assertEqual(err.getvalue().splitlines(), [
            "dasteam monitor: 100 checks: p50 0.50 s, p90 0.90 s, max 1.00 s",
        ])

    def test_leftover_subagents_are_removed_unless_working(self) -> None:
        for name in ("Hector.done", "Hector.queued", "Hector.listening"):
            self.store.join_session(session_id=f"s-{name}", agent=name, topics=[], status="x")
        # Keyed by its Claude or Codex sub-agent id, a sub-agent with no listener, no running job,
        # and no activity past subagent_idle_s is removed even while its parent session stays alive
        # (a missed SubagentStop must not leave it occupying an allowance slot forever).
        self.store.join_session(session_id="agent-77", agent="Hector.quiet", topics=[], status="x", cli="claude")
        self.store.join_session(session_id="h-sid/proxied", agent="Hector.proxied", topics=[], status="x", cli="claude")
        self.sql("UPDATE sessions SET heartbeat_at = heartbeat_at - 7200 WHERE parent_agent IS NOT NULL")
        self.store.register_listener(listener_id="l2", agent="Hector.listening", topics=["team-t"], session_id="s-Hector.listening", pid=1)
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="q", who="Hector.queued", team="team-t", prio="low", label="x", manifest=manifest)
        self.monitor().check_once()
        left = {r["agent"] for r in self.store.who(topic=None, include_all=True) if r.get("parent")}
        self.assertEqual(left, {"Hector.queued", "Hector.listening"})
        note = [m for m in self.store.recent_messages(topics=["team-t"]) if "removed sub-agent" in (m["subject"] or "")]
        self.assertEqual(sorted((m["subject"].split()[2].rstrip(":"), m["priority"]) for m in note),
                         [("Hector.done", "fyi"), ("Hector.proxied", "fyi"), ("Hector.quiet", "fyi")])
        self.assertTrue(all(m["to"] == ["Hector"] for m in note))

    def test_a_subagent_left_by_its_parents_session_is_removed(self) -> None:
        # A quiet sub-agent with no listener, no running job, and no activity past subagent_idle_s
        # is removed even while the parent session that started it is still active; if the parent
        # re-joined in a new session, the notice also says so.
        self.store.join_session(session_id="agent-77", agent="Hector.quiet", topics=[], status="x", cli="claude")
        self.store.join_session(session_id="agent-78", agent="Hector.busy", topics=[], status="x", cli="claude")
        t = self.store.add_task(topic="team-t", title="Port walker", owner="Hector.quiet", assigner="Hector")
        self.sql("UPDATE sessions SET heartbeat_at = heartbeat_at - 7200 WHERE parent_agent IS NOT NULL")
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="q", who="Hector.busy", team="team-t", prio="low", label="x", manifest=manifest)

        def subs() -> set[str]:
            return {r["agent"] for r in self.store.who(topic=None, include_all=True) if r.get("parent")}

        self.store.join_session(session_id="h-new", agent="Hector", topics=["team-t"], role="developer", status="back")
        self.monitor().check_once()
        self.assertEqual(subs(), {"Hector.busy"})  # a running job keeps it
        self.assertEqual(self.store.get_task(task_id=t["id"])["owner_disp"], "Hector")
        [note] = [m for m in self.store.recent_messages(topics=["team-t"]) if "removed sub-agent" in (m["subject"] or "")]
        self.assertEqual((note["to"], note["priority"]), (["Hector"], "fyi"))
        self.assertIn("and the session of yours that started it has ended", note["body"])
        self.assertIn(f"Its open tasks are yours now: #{t['id']} (Port walker).", note["body"])
        # That one notice is all the parent gets of the removal: the store's own is not added.
        self.assertEqual([m["subject"] for m in self.store.recent_messages(topics=["team-t"]) if m["to"] == ["Hector"]],
                         [note["subject"]])
        # A stale sub-agent joined before its parent session was recorded is also removed.
        self.store.join_session(session_id="agent-79", agent="Hector.old", topics=[], status="x", cli="claude")
        self.sql("UPDATE sessions SET parent_session = NULL, heartbeat_at = heartbeat_at - 7200 WHERE session_id = 'agent-79'")
        self.store.join_session(session_id="h-newer", agent="Hector", topics=["team-t"], role="developer", status="again")
        self.monitor().check_once()
        self.assertNotIn("Hector.old", subs())

    def test_idle_member_alert_goes_to_the_team_and_resolves(self) -> None:
        self.sql("UPDATE sessions SET last_turn_at = last_turn_at - 3600, status_at = status_at - 3600")
        self.monitor().check_once()
        idle = {a["agent"] for a in self.store.list_alerts() if a["kind"] == "member_idle"}
        self.assertEqual(idle, {"hector"})  # managers are not flagged
        mail = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]
        self.assertEqual([m["to"] for m in mail], [["Priam"]])
        self.assertIn("Hector has been idle for 60m", mail[0]["body"])
        self.store.update_status(agent="Hector", session_id="h-sid", status="new work")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])

    def capacity_alerts(self) -> list[dict]:
        return [a for a in self.store.list_alerts() if a["kind"] == "member_capacity"]

    def test_spare_capacity_alerts_the_managers_until_one_answers(self) -> None:
        rc, out, _ = self.msg("status", "--free", "L6=2", "two sub-agent slots unused")
        self.assertEqual((rc, out.strip()), (0, "status Hector: [free L6=2] two sub-agent slots unused"))
        self.monitor().check_once()
        [alert] = self.capacity_alerts()
        self.assertEqual(alert["agent"], "hector")
        mail = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]
        self.assertEqual([m["to"] for m in mail], [["Priam"]])
        self.assertIn("Hector has free slots L6=2: a slot takes a task of its level or below", mail[0]["body"])
        # The same capacity again is the same alert: no new mail.
        self.msg("status", "--free", "L6=2", "still two")
        self.monitor().check_once()
        self.assertEqual(len([m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]), 1)

        # The manager has no work: the member stands by, told so, and the alert resolves.
        rc, out, _ = self.msg("standby", "Hector", "nothing", "until", "the", "gate", session="p-sid")
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.capacity_alerts(), [])
        # The word is passive: it wakes no listener and waits for the member's next check.
        self.assertEqual(self.store.unread(agent="Hector", topics=["team-t"])["actionable_count"], 0)
        told = self.store.check_inbox(agent="Hector", topics=["team-t"], fyi_only=True)["messages"]
        self.assertEqual([(m["subject"], m["kind"]) for m in told],
                         [("Stand by: no work for your spare capacity now", "standby")])
        self.monitor().check_once()
        self.assertEqual(self.capacity_alerts(), [])
        [row] = [r for r in self.store.who(topic="team-t") if r["agent"] == "Hector"]
        self.assertEqual((row["free"], row["standby"], row["standby_by"]), (2, True, "Priam"))
        _, out, _ = self.msg("who", session="p-sid")
        self.assertIn("[free L6=2, standby] still two", out)

        # Less capacity keeps the standby; more than when it was given ends it.
        self.assertIn("[free L6=1, standing by]", self.msg("status", "--free", "L6=1", "one busy")[1])
        self.monitor().check_once()
        self.assertEqual(self.capacity_alerts(), [])
        self.msg("status", "--free", "L6=3", "three now")
        self.monitor().check_once()
        self.assertEqual([a["dedup_key"] for a in self.capacity_alerts()], ["member_capacity:hector:L6=3"])

        # Assigning work answers it too: the member declares what is left once it has taken it on.
        self.store.add_task(topic="team-t", title="port the walker", owner="Hector", assigner="Priam")
        self.assertEqual(self.capacity_alerts(), [])
        self.monitor().check_once()
        self.assertEqual(self.capacity_alerts(), [])
        [row] = [r for r in self.store.who(topic="team-t") if r["agent"] == "Hector"]
        self.assertEqual((row["free"], row["standby"]), (0, False))

    def test_root_members_wait_with_their_capacity_and_the_stop_hook_keeps_it_declared(self) -> None:
        # msg wait: --status is required of every root member (member, manager, architect), --free
        # of a root member that takes assigned work; a sub-agent needs neither. The refusal names
        # what is missing and a correct command.
        rc, _, err = self.msg("wait", "--timeout", "0.1")
        self.assertEqual((rc, err.strip()), (EX_USAGE, (
            'msg: msg wait needs --status "<what you are waiting on>" and --free L6=1 (your free slots by level, '
            'e.g. unused sub-agent slots: L7=1,L6=2; 0 if none): msg wait --status "waiting on review of #12" --free 0')))
        rc, _, err = self.msg("wait", "--timeout", "0.1", "--free", "L6=2")
        self.assertEqual((rc, err.strip()), (EX_USAGE, (
            'msg: msg wait needs --status "<what you are waiting on>": msg wait --status "waiting on review of #12" --free 0')))
        rc, _, err = self.msg("wait", "--timeout", "0.1", "--status", "waiting on CI")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg wait needs --free L6=1", err)
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        # A manager declares its free slots like a member; an architect runs no sub-agents and does not.
        rc, _, err = self.msg("wait", "--timeout", "0.1", session="p-sid")
        self.assertEqual((rc, err.strip()), (EX_USAGE, (
            'msg: msg wait needs --status "<what you are waiting on>" and --free L6=1 (your free slots by level, '
            'e.g. unused sub-agent slots: L7=1,L6=2; 0 if none): msg wait --status "waiting on review of #12" --free 0')))
        rc, _, err = self.msg("wait", "--timeout", "0.1", "--status", "waiting on Hector", session="p-sid")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg wait needs --free L6=1", err)
        self.assertNotEqual(self.msg("wait", "--timeout", "0.1", "--status", "waiting on Hector", "--free", "0",
                                     session="p-sid")[0], EX_USAGE)
        rc, _, err = self.msg("wait", "--timeout", "0.1", session="a-sid")
        self.assertEqual((rc, err.strip()), (EX_USAGE, (
            'msg: msg wait needs --status "<what you are waiting on>": msg wait --status "waiting on review of #12"')))
        self.assertNotEqual(self.msg("wait", "--timeout", "0.1", "--status", "waiting on Hector", session="a-sid")[0], EX_USAGE)
        self.store.join_session(session_id="hs-sid", agent="Hector.scout", topics=["team-t"], status="scouting")
        self.assertNotEqual(self.msg("--as", "Hector.scout", "wait", "--timeout", "0.1")[0], EX_USAGE)
        self.store.leave_session(session_id="hs-sid")
        self.assertNotEqual(self.msg("wait", "--timeout", "0.1", "--status", "waiting on CI", "--free", "L6=2")[0], EX_USAGE)
        self.assertEqual(next(r for r in self.store.who(topic="team-t") if r["agent"] == "Hector")["free"], 2)

        # Stop hook: a status newer than the declared capacity asks for it once per stop.
        self.store.register_listener(listener_id="l", agent="Hector", topics=["team-t"], session_id="h-sid", pid=os.getpid())
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg))
        self.msg("status", "reviewing #12")
        resp = evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg)
        self.assertIn("declare your free slots with your status: add `--free L6=1`", resp["reason"])
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "h-sid", "stop_hook_active": True}, self.cfg))
        self.msg("status", "--free", "L6=1", "reviewing #12")
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "h-sid"}, self.cfg))

        # The manager is asked to answer spare capacity nobody has answered yet, once per stop.
        self.store.register_listener(listener_id="lp", agent="Priam", topics=["team-t"], session_id="p-sid", pid=os.getpid(), mode="manager")
        self.monitor().check_once()
        self.store.check_inbox(agent="Priam", topics=["team-t"], mode="manager")
        resp = evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg)
        self.assertIn("free slots waiting for your answer: Hector (L6=1)", resp["reason"])
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "p-sid", "stop_hook_active": True}, self.cfg))
        self.msg("standby", "Hector", session="p-sid")
        self.store.check_inbox(agent="Priam", topics=["team-t"], mode="manager")
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg))

    def test_a_subagents_waits_return_in_slices_and_check_points_to_the_listener(self) -> None:
        self.assertEqual((wait_slice_s("Hector"), wait_slice_s("Hector.scout"), wait_slice_s("Hector.scout", 0)),
                         (0.0, WAIT_SLICE_S, 0.0))
        with mock.patch.dict("os.environ", {"DASTEAM_WAIT_SLICE": "5"}):
            self.assertEqual(wait_slice_s("Hector"), 5.0)
        # msg wait: a sub-agent's returns after its slice, to be run again; a mail still ends it at once.
        self.store.join_session(session_id="hs-sid", agent="Hector.scout", topics=["team-t"], status="scouting")
        rc, _, err = self.msg("--as", "Hector.scout", "wait", "--slice", "0.2", session="hs-sid")
        self.assertEqual(rc, EX_TEMPFAIL)
        self.assertIn("run the same `msg wait` again", err)
        # queue wait: the same, with the job's progress.
        self.store.submit_job(job_id="j1", queue_name="default", who="Hector.scout", team="team-t", prio="medium",
                              label="probe", manifest=single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True))
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), "wait", "j1", "--slice", "0.2"])
        self.assertEqual(rc, EX_TEMPFAIL)
        self.assertIn("j1 still queued: 0/1 shards done, 0 running: run `queue wait j1` again", err.getvalue())
        # msg check with a live listener and nothing new says not to check again.
        self.assertNotIn("do not check again", self.msg("check")[1])
        self.store.register_listener(listener_id="l", agent="Hector", topics=["team-t"], session_id="h-sid", pid=os.getpid())
        self.assertIn("no new mail; your listener wakes you when mail arrives: do not check again", self.msg("check")[1])

    def test_a_task_is_the_brief_a_subagent_starts_from(self) -> None:
        rc, out, _ = self.msg("--topic", "team-t", "task", "add", "--to", "Hector.scout", "--title", "Classify failures",
                              "--goal", "every failure has a cause class")
        self.assertEqual((rc, out.strip()), (0, "task #1 -> Hector.scout [task medium]"))  # no mail; keeps ACK deadline
        t = self.store.get_task(task_id=1)
        self.assertIsNotNone(t["ack_due_at"])
        self.assertEqual(t["brief"], {"goal": "every failure has a cause class"})
        rc, _, err = self.msg("brief", "1")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn('task #1 is no brief yet: add --done "..." --cap "..." with `msg task update 1`', err)
        self.assertEqual(self.msg("task", "update", "1", "--cap", "soon")[0], EX_USAGE)  # a cap is a duration
        self.msg("task", "update", "1", "--done", "table of 14 rows", "--cap", "90m", "--tree", "/s/Hector.scout-x at abc")
        (self.home / "card.md").write_text("## Project\nPin the roots.\n", encoding="utf-8")
        (self.home / "config.toml").write_text(f'[scratch]\nroot = "/s"\n[brief]\ncards = ["{self.home}/card.md"]\n', encoding="utf-8")
        rc, out, _ = self.msg("brief", "1")
        self.assertEqual(rc, 0)
        for text in ("# Hector.scout: task #1 on team team-t (sub-agent of Hector)", "- Done when: table of 14 rows",
                     "- Time cap: 90m.", "- Tree: /s/Hector.scout-x at abc", "- Result to: Hector",
                     '`msg join --as Hector.scout --topic team-t --status "Classify failures"`',
                     "`Hector.scout-<purpose>` under `/s`", "## Project\nPin the roots.",
                     "| A command with long output (a build, a test run, a log) | Write it to a file and search it "
                     "with `grep`, `head` or `tail` | Read it whole |",
                     "| The done-criterion is met | Finish (below) at once |"):
            self.assertIn(text, out)
        self.assertNotIn("{", out)  # every placeholder filled
        # The brief tells a sub-agent to load the skills first, and no longer claims to be all it needs.
        self.assertIn("**Before anything else, load the `team` skill, and the skill of the repository you work in "
                      "when it has one**", out)
        self.assertNotIn("verex", out.split("- Goal:")[0])  # the core names no project
        self.assertLess(out.index("load the `team` skill"), out.index("- Goal:"))
        self.assertNotIn("all you need", out)
        # A member's task prints as a brief without the sub-agent card.
        self.msg("task", "add", "--to", "Hector", "--title", "Review", "--goal", "g", "--done", "d", "--cap", "1h",
                 "--result-to", "Priam", session="p-sid")
        out = self.msg("brief", "2")[1]
        self.assertIn("- Result to: Priam", out)
        self.assertNotIn("## Start", out)
        self.assertNotIn("load the `team` skill", out)  # a member has loaded it

    def test_a_task_text_over_its_limit_is_refused_not_cut(self) -> None:
        # At its limit a field is stored whole; one character over, the task is refused with the
        # route for a longer text, and nothing is stored.
        rc, _, _ = self.msg("task", "add", "--to", "Hector.scout", "--title", "t" * 200, "--summary", "s" * 200,
                            "--goal", "g" * 600, "--done", "d" * 600)
        self.assertEqual(rc, 0)
        t = self.store.get_task(task_id=1)
        self.assertEqual((t["title"], t["summary"], t["brief"]["goal"], t["brief"]["done"]),
                         ("t" * 200, "s" * 200, "g" * 600, "d" * 600))
        for option, limit in (("--goal", 600), ("--done", 600), ("--tree", 600), ("--checks", 600),
                              ("--title", 200), ("--summary", 200)):
            field = option[2:]
            args = {"--title": "t", option: "x" * (limit + 1)}
            rc, _, err = self.msg("task", "add", "--to", "Hector.scout", *[a for kv in args.items() for a in kv])
            self.assertEqual(rc, EX_USAGE, option)
            self.assertIn(f"the task's {field} is {limit + 1} characters, over its limit of {limit}", err)
            self.assertIn("name the file in the", err)
            rc, _, err = self.msg("task", "update", "1", option, "x" * (limit + 1))
            self.assertEqual(rc, EX_USAGE, option)
            self.assertIn(f"over its limit of {limit}", err)
        self.assertEqual(len(self.store.list_tasks()), 1)
        self.assertEqual(self.store.get_task(task_id=1)["brief"]["goal"], "g" * 600)
        # The title of a task created with a mail is the same field.
        rc, _, err = self.msg("send", "--to", "Priam", "--kind", "request", "--new-task", "x" * 201, "do it")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("the task's title is 201 characters", err)

    def test_standby_is_the_managers_and_silences_the_idle_alert(self) -> None:
        rc, _, err = self.msg("standby", "Priam")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("only a manager or architect puts a member on standby", err)
        self.store.join_session(session_id="hs-sid", agent="Hector.scout", topics=["team-t"], status="scouting")
        rc, _, err = self.msg("--as", "Hector.scout", "status", "--free", "L6=1", "idle")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("a sub-agent's free slots are its parent's to declare (hector)", err)
        self.store.leave_session(session_id="hs-sid")

        # An idle member told to stand by is not flagged idle; assigning work keeps standby
        # until that task closes (Venus #164903).
        self.sql("UPDATE sessions SET last_turn_at = last_turn_at - 3600, status_at = status_at - 3600")
        self.monitor().check_once()
        self.assertEqual({a["agent"] for a in self.store.list_alerts() if a["kind"] == "member_idle"}, {"hector"})
        self.assertEqual(self.msg("standby", "Hector", session="p-sid")[0], 0)
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])
        t = self.store.add_task(topic="team-t", title="next", owner="Hector", assigner="Priam")
        self.assertTrue(next(r for r in self.store.who(topic="team-t") if r["agent"] == "Hector")["standby"])
        self.store.update_task(task_id=t["id"], state="done", actor="Hector")
        self.assertFalse(next(r for r in self.store.who(topic="team-t") if r["agent"] == "Hector")["standby"])

    def test_wait_delivery_does_not_clear_idle_and_flags_unresponsive_loop(self) -> None:
        from dasteam.msg.service import wait_for_mail

        # Make Hector idle (1h old) so member_idle fires first.
        self.sql("UPDATE sessions SET last_turn_at = last_turn_at - 3600, status_at = status_at - 3600 WHERE session_id = 'h-sid'")
        before_turn = self.store.get_session(session_id="h-sid")["last_turn_at"]
        self.monitor().check_once()
        self.assertEqual({a["agent"] for a in self.store.list_alerts() if a["kind"] == "member_idle"}, {"hector"})

        # A background `msg wait` delivery must NOT bump last_turn_at or resolve member_idle.
        self.store.send_message(topic="team-t", sender="Priam", to=["Hector"], kind="note", body="ping 1")
        rc, batch = wait_for_mail(
            self.store, self.cfg, agent="Hector", topics=["team-t"], session_id="h-sid",
            timeout_s=2.0, debounce_s=0.0, poll_interval_s=0.05,
        )
        self.assertEqual((rc, len(batch["messages"])), (0, 1))
        sess = self.store.get_session(session_id="h-sid")
        self.assertEqual(sess["last_turn_at"], before_turn)
        self.assertEqual(sess["wait_deliveries"], 1)
        self.monitor().check_once()
        self.assertEqual({a["agent"] for a in self.store.list_alerts() if a["kind"] == "member_idle"}, {"hector"})
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_unresponsive"], [])

        # Two more consecutive `msg wait` deliveries without any turn end / reply / ack / status -> member_unresponsive.
        for n in (2, 3):
            self.store.send_message(topic="team-t", sender="Priam", to=["Hector"], kind="note", body=f"ping {n}")
            rc, batch = wait_for_mail(
                self.store, self.cfg, agent="Hector", topics=["team-t"], session_id="h-sid",
                timeout_s=2.0, debounce_s=0.0, poll_interval_s=0.05,
            )
            self.assertEqual((rc, len(batch["messages"])), (0, 1))
        self.assertEqual(self.store.get_session(session_id="h-sid")["wait_deliveries"], 3)
        self.monitor().check_once()
        unresp = [a for a in self.store.list_alerts() if a["kind"] == "member_unresponsive"]
        self.assertEqual([a["agent"] for a in unresp], ["hector"])
        self.assertIn("3 mailbox deliveries via `msg wait`", unresp[0]["detail"])

        # A 4th delivery deduplicates (no duplicate open alert) while keeping the condition active.
        self.store.send_message(topic="team-t", sender="Priam", to=["Hector"], kind="note", body="ping 4")
        rc, _ = wait_for_mail(
            self.store, self.cfg, agent="Hector", topics=["team-t"], session_id="h-sid",
            timeout_s=2.0, debounce_s=0.0, poll_interval_s=0.05,
        )
        self.assertEqual(rc, 0)
        self.monitor().check_once()
        self.assertEqual(len([a for a in self.store.list_alerts() if a["kind"] == "member_unresponsive"]), 1)

        # Real turn completion (Stop hook -> touch_turn) clears wait_deliveries and auto-resolves both alerts.
        self.store.touch_turn(session_id="h-sid")
        self.assertEqual(self.store.get_session(session_id="h-sid")["wait_deliveries"], 0)
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] in ("member_idle", "member_unresponsive")], [])

        # Interactive `msg check` (from_listener=False) still advances last_turn_at and clears wait_deliveries.
        self.store.send_message(topic="team-t", sender="Priam", to=["Hector"], kind="note", body="ping 5")
        wait_for_mail(
            self.store, self.cfg, agent="Hector", topics=["team-t"], session_id="h-sid",
            timeout_s=2.0, debounce_s=0.0, poll_interval_s=0.05,
        )
        self.assertEqual(self.store.get_session(session_id="h-sid")["wait_deliveries"], 1)
        self.store.check_inbox(agent="Hector", topics=["team-t"], session_id="h-sid", mark_read=True)
        self.assertEqual(self.store.get_session(session_id="h-sid")["wait_deliveries"], 0)

    def test_member_with_a_running_job_or_live_subagent_is_not_idle(self) -> None:
        self.sql("UPDATE sessions SET last_turn_at = last_turn_at - 3600, status_at = status_at - 3600")
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(job_id="j2", queue_name="q", who="Hector.build", team="team-t", prio="low", label="x", manifest=manifest)
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])

    def stuck_mail(self) -> list[list[str]]:
        return [sorted(m["to"]) for m in self.store.recent_messages(topics=["team-t"])
                if m["kind"] == "alert" and m["subject"].startswith("[monitor:task_stuck]")]

    def test_stuck_task_goes_to_its_owner_and_the_managers_never_to_an_architect_who_assigned_it(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        t = self.store.add_task(topic="team-t", title="Fix parser", owner="Hector", assigner="Ada", notify=False)
        self.store.update_task(task_id=t["id"], state="in_progress", actor="Hector")
        self.sql("UPDATE tasks SET updated_at = updated_at - 5 * 3600")
        self.monitor().check_once()
        [alert] = [a for a in self.store.list_alerts() if a["kind"] == "task_stuck"]
        self.assertEqual(alert["owner"], "Hector")
        self.assertEqual(self.stuck_mail(), [["Hector", "Priam"]])
        self.assertEqual([m for m in self.store.recent_messages(topics=["team-t"]) if m["sender_disp"] == "dasteam.monitor" and "Ada" in m["to"]], [])
        # A task the manager owns: the manager is simply one of the recipients, once.
        self.sql("DELETE FROM alerts")
        self.sql("DELETE FROM messages")
        self.store.update_task(task_id=t["id"], owner="Priam", actor="Ada")
        self.store.update_task(task_id=t["id"], state="in_progress", actor="Priam")
        self.sql("UPDATE tasks SET updated_at = updated_at - 5 * 3600")
        self.monitor().check_once()
        self.assertEqual(self.stuck_mail(), [["Priam"]])
        self.assertEqual([m for m in self.store.recent_messages(topics=["team-t"]) if m["sender_disp"] == "dasteam.monitor" and "Ada" in m["to"]], [])

    def test_unacked_task_goes_to_its_assignee_and_the_managers_never_to_an_architect_who_assigned_it(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        t = self.store.add_task(topic="team-t", title="Fix parser", owner="Hector", assigner="Ada", ack_minutes=0.01, notify=False)
        self.sql("UPDATE tasks SET ack_due_at = created_at - 10")
        self.monitor().check_once()
        [alert] = [a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"]
        self.assertEqual(alert["owner"], "Hector")
        mail = [sorted(m["to"]) for m in self.store.recent_messages(topics=["team-t"])
                if m["kind"] == "alert" and m["subject"].startswith("[monitor:ack_overdue]")]
        self.assertEqual(mail, [["Hector", "Priam"]])
        self.assertEqual([m for m in self.store.recent_messages(topics=["team-t"]) if m["sender_disp"] == "dasteam.monitor" and "Ada" in m["to"]], [])

    def ack_alerts(self) -> list[tuple[str, str]]:
        """The open `ack_overdue` alerts: owner, and the age the text ends with."""
        return [(a["owner"], a["detail"].rsplit(" ", 1)[1]) for a in self.store.list_alerts()
                if a["kind"] == "ack_overdue"]

    def age_task(self, task_id: int, minutes: float) -> None:
        """Let `minutes` pass for a task: its times, its deadline and its history move back."""
        s = minutes * 60.0
        self.sql("UPDATE tasks SET created_at = created_at - ?, updated_at = updated_at - ?, "
                 "ack_due_at = ack_due_at - ? WHERE id = ?", s, s, s, task_id)
        self.sql("UPDATE task_events SET at = at - ? WHERE task_id = ?", s, task_id)

    def test_ack_overdue_counts_from_the_assignment_of_a_backlog_task(self) -> None:
        t = self.store.add_task(topic="team-t", title="Fix parser", owner=None, assigner="Priam")
        self.age_task(t["id"], 3 * 24 * 60)
        self.store.update_task(task_id=t["id"], owner="Hector", actor="Priam")
        self.monitor().check_once()
        self.assertEqual(self.ack_alerts(), [])
        self.age_task(t["id"], 11)
        # A summary that reads like an assignment is not one.
        self.store.update_task(task_id=t["id"], summary="x; state backlog -> assigned", actor="Priam")
        self.monitor().check_once()
        self.assertEqual(self.ack_alerts(), [("Hector", "11m")])

    def check_ack_deadline_restarts(self, reassign: Callable[[int, str, str], object]) -> None:
        """`reassign(task id, from, to)` gives an unacked task a new owner and a new ACK deadline."""
        self.store.join_session(session_id="c-sid", agent="Chryses", topics=["team-t"], role="developer", status="coding")
        t = self.store.add_task(topic="team-t", title="Fix parser", owner="Hector", assigner="Priam")
        self.age_task(t["id"], 60)
        reassign(t["id"], "Hector", "Chryses")
        self.monitor().check_once()
        self.assertEqual(self.ack_alerts(), [])
        self.age_task(t["id"], 11)
        self.monitor().check_once()
        self.assertEqual(self.ack_alerts(), [("Chryses", "11m")])
        # The alert about the former owner ends with the reassignment.
        reassign(t["id"], "Chryses", "Hector")
        self.assertEqual(self.ack_alerts(), [])

    def test_updating_the_owner_of_an_unacked_task_restarts_its_ack_deadline(self) -> None:
        self.check_ack_deadline_restarts(
            lambda tid, _, to: self.store.update_task(task_id=tid, owner=to, actor="Priam"))

    def test_handing_on_an_unacked_task_restarts_its_ack_deadline(self) -> None:
        self.check_ack_deadline_restarts(
            lambda _, was, to: self.store.hand_on_tasks(agent=was, to=to, actor="Priam", reason="moved"))

    def test_unstarted_subagent_task_raises_ack_overdue_and_resolves_on_start(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        rc, out, err = self.msg(
            "--topic", "team-t", "task", "add", "--to", "Hector.scout", "--title", "Classify failures",
            "--goal", "g", "--done", "d", "--cap", "1h",
        )
        self.assertEqual((rc, out.strip()), (0, "task #1 -> Hector.scout [task medium]"), err)
        t1 = self.store.get_task(task_id=1)
        self.assertIsNotNone(t1["ack_due_at"])
        self.assertAlmostEqual(t1["ack_due_at"] - t1["created_at"], 600.0, delta=1.0)
        self.assertEqual(self.store.recent_messages(topics=["team-t"]), [])  # no assignment mail to unjoined sub-agent

        # Before the deadline: no alert.
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])

        # Past the deadline while Hector.scout never started: alert fires to parent + manager (never architect).
        self.sql("UPDATE tasks SET ack_due_at = ack_due_at - 700 WHERE id = 1")
        self.monitor().check_once()
        [alert] = [a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"]
        self.assertEqual((alert["owner"], alert["dedup_key"]), ("Hector.scout", "ack_overdue:task:1"))
        mail = [sorted(m["to"]) for m in self.store.recent_messages(topics=["team-t"])
                if m["kind"] == "alert" and m["subject"].startswith("[monitor:ack_overdue]")]
        self.assertEqual(mail, [["Hector", "Priam"]])
        self.assertEqual([m for m in self.store.recent_messages(topics=["team-t"])
                          if m["sender_disp"] == "dasteam.monitor" and "Ada" in m["to"]], [])

        # Once Hector.scout starts (brief -> join -> in_progress), the alert resolves immediately.
        self.assertEqual(self.msg("brief", "1")[0], 0)
        self.assertEqual(self.msg("join", "--as", "Hector.scout", "--subagent-id", "a-1", "--status", "Classify failures")[0], 0)
        self.assertEqual(self.msg("task", "update", "1", "--state", "in_progress", "--as", "Hector.scout")[0], 0)
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])

        # Normal brief/start before deadline produces no false alert even past the original deadline.
        rc, _, err = self.msg(
            "--topic", "team-t", "task", "add", "--to", "Hector.worker", "--title", "Run check",
            "--goal", "g", "--done", "d", "--cap", "1h",
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.msg("brief", "2")[0], 0)
        self.assertEqual(self.msg("join", "--as", "Hector.worker", "--subagent-id", "a-2", "--status", "Run check")[0], 0)
        self.assertEqual(self.msg("task", "update", "2", "--state", "in_progress", "--as", "Hector.worker")[0], 0)
        self.sql("UPDATE tasks SET ack_due_at = ack_due_at - 700 WHERE id = 2")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])

        # Cancelling an overdue unstarted sub-agent task resolves its alert; --ack-min 0 disables the deadline.
        self.assertEqual(self.msg(
            "--topic", "team-t", "task", "add", "--to", "Hector.never", "--title", "Dropped",
            "--goal", "g", "--done", "d", "--cap", "1h",
        )[0], 0)
        self.sql("UPDATE tasks SET ack_due_at = ack_due_at - 700 WHERE id = 3")
        self.monitor().check_once()
        self.assertEqual([a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "ack_overdue"],
                         ["ack_overdue:task:3"])
        self.assertEqual(self.msg("task", "update", "3", "--state", "cancelled")[0], 0)
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])

        self.assertEqual(self.msg(
            "--topic", "team-t", "task", "add", "--to", "Hector.optout", "--title", "Opt out",
            "--ack-min", "0", "--goal", "g", "--done", "d", "--cap", "1h",
        )[0], 0)
        self.assertIsNone(self.store.get_task(task_id=4)["ack_due_at"])
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])

    def test_stuck_task_alerts_its_owner(self) -> None:
        t = self.store.add_task(topic="team-t", title="Fix parser", owner="Hector", assigner="Priam", notify=False)
        self.store.update_task(task_id=t["id"], state="in_progress", actor="Hector")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "task_stuck"], [])
        self.sql("UPDATE tasks SET updated_at = updated_at - 5 * 3600")
        self.monitor().check_once()
        [alert] = [a for a in self.store.list_alerts() if a["kind"] == "task_stuck"]
        self.assertIn("task #1 (Fix parser) owned by Hector has been in progress without an update for 5h", alert["detail"])
        self.store.update_task(task_id=t["id"], summary="half done", actor="Hector")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "task_stuck"], [])

    def test_stale_blocked_and_acked_tasks_alert_the_owner_with_what_to_do(self) -> None:
        blocked = self.store.add_task(topic="team-t", title="Port walker", owner="Hector", assigner="Priam", notify=False)
        self.store.update_task(task_id=blocked["id"], state="blocked", actor="Hector")
        acked = self.store.add_task(topic="team-t", title="Fix CFG", owner="Hector", assigner="Priam", notify=False)
        self.store.update_task(task_id=acked["id"], state="acked", actor="Hector")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "task_stuck"], [])
        self.sql("UPDATE tasks SET updated_at = updated_at - 5 * 3600")
        self.monitor().check_once()
        alerts = {a["detail"].split(" (")[0]: a for a in self.store.list_alerts() if a["kind"] == "task_stuck"}
        b, a = alerts[f"task #{blocked['id']}"], alerts[f"task #{acked['id']}"]
        self.assertIn("owned by Hector has been blocked without an update for 5h: Hector says what it waits on "
                      f"in its summary (`msg task update {blocked['id']} --summary", b["detail"])
        self.assertIn(f"or hands it on (`msg task update {blocked['id']} --owner NAME`)", b["detail"])
        self.assertIn(f"has been acked without an update for 5h: Hector starts it (`msg task update {acked['id']} "
                      f"--state in_progress`) or gives it back (`msg task update {acked['id']} --owner Priam`)", a["detail"])
        self.assertEqual({x["owner"] for x in alerts.values()}, {"Hector"})
        # A summary saying what it waits on, or starting the task, resolves its alert.
        self.store.update_task(task_id=blocked["id"], summary="waiting on Ada's ruling", actor="Hector")
        self.store.update_task(task_id=acked["id"], state="in_progress", actor="Hector")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "task_stuck"], [])

    def test_a_waiting_status_holds_while_there_is_something_to_wait_on(self) -> None:
        self.store.update_status(agent="Hector", session_id="h-sid", status="Waiting on Ada's ruling")
        self.sql("UPDATE sessions SET last_turn_at = last_turn_at - 3600, status_at = status_at - 3600")
        self.monitor().check_once()
        [alert] = [a for a in self.store.list_alerts() if a["kind"] == "member_idle"]
        self.assertIn("Hector has been idle for 60m: status says waiting, but no job, sub-agent, watch or blocked "
                      "task is open (status: Waiting on Ada's ruling)", alert["detail"])
        # A blocked task is something to wait on (the change itself is not activity of the member).
        t = self.store.add_task(topic="team-t", title="Port walker", owner="Hector", assigner="Priam", notify=False)
        self.store.update_task(task_id=t["id"], state="blocked", actor="Priam")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])
        self.store.update_task(task_id=t["id"], state="in_progress", actor="Priam")
        self.monitor().check_once()
        self.assertEqual(len([a for a in self.store.list_alerts() if a["kind"] == "member_idle"]), 1)
        # So is a watched pull request or run, and a registered sub-agent, however quiet.
        self.sql("INSERT INTO run_watches(repo, number, agent, agent_disp, topic, created_at) "
                 "VALUES ('o/r', 7, 'hector', 'Hector', 'team-t', 0)")
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])
        self.sql("DELETE FROM run_watches")
        self.store.join_session(session_id="agent-5", agent="Hector.gate", topics=[], status="x", cli="claude")
        self.sql("UPDATE sessions SET heartbeat_at = heartbeat_at - 3600 WHERE session_id = 'agent-5'")
        self.monitor(subagent_idle_s=0).check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])
        # "standing by" and "blocked on" read the same; other statuses do not wait on anything.
        self.store.leave_session(session_id="agent-5")
        for n, status in enumerate(("standing by for the gate", "blocked on CI", "reviewing")):
            self.store.update_status(agent="Hector", session_id="h-sid", status=status)
            back = 3600 + 60 * n  # a new idle period each time: a new alert
            self.sql("UPDATE sessions SET last_turn_at = last_turn_at - ?, status_at = status_at - ?", back, back)
            self.monitor().check_once()
            [alert] = [a for a in self.store.list_alerts() if a["kind"] == "member_idle"]
            self.assertEqual("status says waiting" in alert["detail"], status != "reviewing", status)

    # A member's tasks when it leaves; work-in-progress limits; status history ------------------

    def test_retiring_with_open_tasks_is_refused_unless_they_are_handed_on(self) -> None:
        self.store.join_session(session_id="c-sid", agent="Cassandra", topics=["team-t"], role="developer", status="testing")
        t1 = self.store.add_task(topic="team-t", title="Port walker", owner="Hector", assigner="Priam", notify=False)
        t2 = self.store.add_task(topic="team-t", title="Fix CFG", owner="Hector", assigner="Priam", notify=False)
        self.store.update_task(task_id=t2["id"], state="blocked", actor="Hector")
        done = self.store.add_task(topic="team-t", title="Old", owner="Hector", assigner="Priam", notify=False)
        self.store.update_task(task_id=done["id"], state="done", actor="Hector")
        for argv in (("retire", "landed"), ("leave", "--done", "landed"), ("status", "[DONE] landed")):
            rc, _, err = self.msg(*argv)
            self.assertEqual(rc, EX_USAGE, argv)
            self.assertEqual(err.count("\n"), 1)
            self.assertIn(f"Hector still owns open tasks: #{t1['id']} assigned, #{t2['id']} blocked; close or hand on "
                          "each", err)
            self.assertIn('`msg retire --tasks backlog|<Member> "outcome"`', err)
        self.assertEqual(self.store.get_session(session_id="h-sid")["state"], "active")
        # A plain leave (a restart) keeps them; --tasks goes with retiring.
        self.assertEqual(self.msg("leave", "--tasks", "backlog")[0], EX_USAGE)
        rc, _, err = self.msg("retire", "--tasks", "Nobody", "landed")
        self.assertEqual((rc, err.strip()), (EX_USAGE, "msg: Nobody is not an active member of team-t, where tasks are to be handed on"))
        # --tasks <Member>: reassigned, recorded, the member mailed once with the list.
        rc, out, err = self.msg("retire", "--tasks", "Cassandra", "landed")
        self.assertEqual((rc, out.strip()), (0, f"left (done); tasks #{t1['id']}, #{t2['id']} -> Cassandra"), err)
        self.assertEqual([t["id"] for t in self.store.list_tasks(owner="Cassandra", states=["open"])], [t1["id"], t2["id"]])
        self.assertEqual(self.store.get_task(task_id=t2["id"])["state"], "blocked")
        self.assertEqual(self.store.get_task(task_id=t1["id"])["events"][-1]["change"], "owner Hector -> Cassandra (Hector retired)")
        [note] = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "handover"]
        self.assertEqual((note["to"], note["sender_disp"], note["subject"]), (["Cassandra"], "Hector", "2 tasks of Hector are yours"))
        self.assertIn(f"- #{t2['id']} [blocked medium] Fix CFG", note["body"])

        # --tasks backlog, also for a sub-agent's tasks, which end with their parent.
        self.store.join_session(session_id="h2", agent="Hector", topics=["team-t"], role="developer", status="back")
        self.store.join_session(session_id="agent-1", agent="Hector.fix", topics=[], status="fixing")
        t3 = self.store.add_task(topic="team-t", title="Sub work", owner="Hector.fix", assigner="Hector")
        rc, _, err = self.msg("retire", "landed", session="h2")
        self.assertIn(f"#{t3['id']} assigned (Hector.fix)", err)
        rc, out, _ = self.msg("retire", "--tasks", "backlog", "landed", session="h2")
        self.assertEqual((rc, out.strip()), (0, f"left (done); tasks #{t3['id']} -> backlog"))
        t3 = self.store.get_task(task_id=t3["id"])
        self.assertEqual((t3["state"], t3["owner"], t3["ack_due_at"]), ("backlog", "", None))
        self.assertEqual(t3["events"][-1]["change"], "owner Hector.fix -> backlog, state assigned -> backlog (Hector retired)")

    def test_a_plain_leave_reads_as_a_restart_and_keeps_its_state_name_in_json(self) -> None:
        rc, out, err = self.msg("leave")
        self.assertEqual((rc, out.strip()), (0, "left (for a restart)"), err)
        self.assertEqual(self.store.get_session(session_id="h-sid")["state"], "retired")
        self.store.join_session(session_id="h2", agent="Hector", topics=["team-t"], role="developer", status="back")
        rc, out, err = self.msg("leave", "--json", session="h2")
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out)["state"], "retired")

    def test_work_in_progress_limits(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        rc, _, err = self.msg("limit", "Hector", "2")
        self.assertEqual((rc, err.strip()), (EX_USAGE, "msg: only a manager or architect sets a member's limit"))
        self.assertEqual(self.msg("limit", "Hector", session="p-sid")[0], EX_USAGE)
        rc, out, _ = self.msg("limit", "Hector", "2", session="a-sid")
        self.assertEqual((rc, out.strip()), (0, "Hector works on at most 2 tasks at once in team-t (now 0)"))
        # Assignments above the limit warn on stderr; they are not refused.
        ids = []
        for n in range(3):
            rc, _, err = self.msg("task", "add", "--to", "Hector", "--title", f"t{n}", "--no-notify", session="p-sid")
            self.assertEqual((rc, err), (0, "" if n < 2 else "msg: Hector has 3 open tasks, limit 2\n"))
            ids.append(self.store.list_tasks(owner="Hector", states=["open"])[-1]["id"])
        self.store.update_task(task_id=ids[0], state="in_progress", actor="Hector")
        self.store.update_task(task_id=ids[1], state="acked", actor="Hector")
        backlog = self.store.add_task(topic="team-t", title="later", owner=None, assigner="Priam")
        rc, _, err = self.msg("task", "update", str(backlog["id"]), "--owner", "Hector", session="p-sid")
        self.assertEqual((rc, err), (0, "msg: Hector has 4 open tasks, limit 2\n"))
        # The roster shows what it works on against the limit, and the limit survives a re-join.
        self.store.join_session(session_id="h2", agent="Hector", topics=["team-t"], role="developer", status="back")
        [row] = [r for r in self.store.who(topic="team-t") if r["agent"] == "Hector"]
        self.assertEqual(row["wip"], [{"topic": "team-t", "working": 2, "limit": 2}])
        _, out, _ = self.msg("who", session="p-sid")
        self.assertIn("[2/2] back", out)
        rc, out, _ = self.msg("limit", "Hector", "--off", session="p-sid")
        self.assertEqual((rc, out.strip()), (0, "Hector has no task limit in team-t"))
        self.assertEqual([r["wip"] for r in self.store.who(topic="team-t") if r["agent"] == "Hector"], [[]])

    def test_status_history_records_each_change(self) -> None:
        self.sql("DELETE FROM status_history")
        self.store.update_status(agent="Hector", session_id="h-sid", status="porting the walker", free={6: 1})
        self.sql("UPDATE status_history SET at = at - 600")
        self.store.update_status(agent="Hector", session_id="h-sid", status="waiting on the gate")
        self.store.join_session(session_id="h2", agent="Hector", topics=["team-t"], role="developer", status="back")
        self.store.leave_session(session_id="h2")
        rows = self.store.status_history(agent="Hector")
        self.assertEqual([(r["status"], r["free"]) for r in rows],
                         [("porting the walker", "L6=1"), ("waiting on the gate", None), ("back", None), ("[LEFT]", None)])
        self.assertIsNone(rows[0]["prev_age_s"])
        self.assertGreaterEqual(rows[1]["prev_age_s"], 600)
        self.assertEqual((rows[2]["session_id"], rows[2]["topics"]), ("h2", ["team-t"]))
        self.assertEqual(self.store.status_history(agent="Hector", topic="perf"), [])
        rc, out, _ = self.msg("status", "--history", "Hector", "--since", "1h", session="p-sid")
        lines = out.splitlines()
        self.assertEqual(rc, 0)
        self.assertEqual(len(lines), 4)
        self.assertRegex(lines[0], r"first +\[free L6=1\] porting the walker$")
        self.assertRegex(lines[1], r"after 10m +waiting on the gate$")
        self.assertEqual(self.msg("status", "--history", "A", "B")[0], EX_USAGE)
        self.assertEqual(self.msg("status")[0], EX_USAGE)
        # Retiring is recorded; entries older than 90 days go on the next write.
        self.store.join_session(session_id="h3", agent="Hector", topics=["team-t"], role="developer", status="again")
        self.sql("UPDATE status_history SET at = at - 91 * 86400 WHERE status = 'porting the walker'")
        self.assertEqual(self.msg("retire", "landed", session="h3")[0], 0)
        statuses = [r["status"] for r in self.store.status_history(agent="Hector")]
        self.assertEqual(statuses[-1], "[DONE] landed")
        self.assertNotIn("porting the walker", statuses)

    # Local servers (outside the queue) -------------------------------------------------------

    def local_sessions(self) -> tuple[str, str]:
        """New sessions of Hector and Priam with ids unique to this run, as real ones are: a guard
        owns the servers whose environment names its session anywhere on the host, so a concurrent
        run of this suite, whose servers have the same name, must not share the ids."""
        mine, theirs = f"h-{uuid.uuid4().hex}", f"p-{uuid.uuid4().hex}"
        self.store.join_session(session_id=mine, agent="Hector", topics=["team-t"], role="developer", status="coding")
        self.store.join_session(session_id=theirs, agent="Priam", topics=["team-t"], role="manager", status="managing")
        return mine, theirs

    def start_local_server(self, d: str, mib: int, session: str) -> "subprocess.Popen[bytes]":
        server = Path(d) / "beam-daemon"
        if not server.exists():
            # On macOS framework Python builds, sys.executable is a launcher stub that re-execs
            # Python.app/Contents/MacOS/Python and overwrites argv[0]/comm; link the real binary.
            exe = sys.executable
            if sys.platform == "darwin" and process.psutil is not None:
                try:
                    exe = process.psutil.Process(os.getpid()).exe() or sys.executable
                except (process.psutil.Error, OSError):
                    exe = sys.executable
            server.symlink_to(exe)
        code = f"import time; x = bytearray({mib} * 1024 * 1024); x[::4096] = b'x' * len(x[::4096]); time.sleep(60)"
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE_CODE", "CODEX_", "ANTIGRAVITY_"))}
        env["CLAUDE_CODE_SESSION_ID"] = session
        proc = subprocess.Popen([str(server), "-c", code], env=env, start_new_session=True)
        time.sleep(1.0)
        return proc

    def local_qcfg(self, cap: float = 0.25) -> "object":
        (self.home / "config.toml").write_text(
            f'[local]\nservers = ["beam-daemon"]\ncap_gib = {cap}\nidle_minutes = 30\n', encoding="utf-8")
        return load_config(home=self.home, allow_unsafe_fs=True).local

    @unittest.skipUnless(sys.platform == "linux" or process.psutil is not None, "owners are read from /proc/<pid>/environ or through psutil")
    def test_a_listener_guards_its_own_local_servers(self) -> None:
        from dasteam.platform.local_guard import LocalServerGuard
        qcfg = self.local_qcfg()
        mine, theirs = self.local_sessions()
        with tempfile.TemporaryDirectory() as d:
            small, big, other = (self.start_local_server(d, 50, mine), self.start_local_server(d, 400, mine),
                                 self.start_local_server(d, 400, theirs))
            try:
                guard = LocalServerGuard(self.store, qcfg, session_id=mine)
                mem = guard.check()
                self.assertGreater(mem["beam-daemon"], 0.03)
                time.sleep(0.5)
                self.assertIsNotNone(big.poll())    # over the cap: stopped
                self.assertIsNone(small.poll())
                self.assertIsNone(other.poll())     # another session's server: not this guard's
                [alert] = [a for a in self.store.list_alerts() if a["kind"] == "local_server_stopped"]
                self.assertIn(f"(pid {big.pid} on ", alert["detail"])
                self.assertIn("of Hector: its memory grew to", alert["detail"])
                mail = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]
                self.assertEqual([(m["to"], m["priority"]) for m in mail], [(["Hector"], "normal")])
                [rep] = [r for r in self.store.current_services(prefix="local:") if r["session_id"] == mine]
                self.assertGreater(rep["local_mem_gib"]["beam-daemon"], 0.03)
                # Idle timers live in the report: a re-armed listener's new guard continues them.
                guard.state[str(small.pid)][1] = now_ts() - 3600
                guard.check()
                time.sleep(0.5)
                self.assertIsNotNone(small.poll())  # idle for an hour: stopped
            except AssertionError:
                raise
            finally:
                for p in (small, big, other):
                    if p.poll() is None:
                        p.kill()
                    p.wait()

    @unittest.skipUnless(sys.platform == "linux" or process.psutil is not None, "owners are read from /proc/<pid>/environ or through psutil")
    def test_idle_timer_survives_a_rearm(self) -> None:
        from dasteam.platform.local_guard import LocalServerGuard
        qcfg = self.local_qcfg(cap=10)
        mine, _ = self.local_sessions()
        with tempfile.TemporaryDirectory() as d:
            idle = self.start_local_server(d, 20, mine)
            try:
                first = LocalServerGuard(self.store, qcfg, session_id=mine)
                first.check()
                first.state[str(idle.pid)][1] = now_ts() - 3600  # idle for an hour
                first.check(now=now_ts())  # stops it ...
                time.sleep(0.5)
                self.assertIsNotNone(idle.poll())
                fyi = [m for m in self.store.recent_messages(topics=["team-t"]) if "no CPU" in (m["subject"] or "")]
                self.assertEqual([m["priority"] for m in fyi], ["fyi"])
                # A fresh guard (re-armed listener) resumes from the report.
                second = LocalServerGuard(self.store, qcfg, session_id=mine)
                second.check()
                self.assertIsNotNone(second.state)
            finally:
                if idle.poll() is None:
                    idle.kill()
                idle.wait()

    def test_local_memory_is_its_own_part_of_the_breakdown(self) -> None:
        from dasteam.platform.metrics import HostMetrics, named_process_trees
        from dasteam.tui.top import _mem_breakdown
        m = HostMetrics(30, 30.0, 50.0, 50.0, 0, 78.0, 44.0, 34.0, 8.0, 1.0, 0.0, "normal", "b1", True,
                        mem_slab_gib=5.0, mem_headroom_gib=45.0)
        self.assertEqual(_mem_breakdown(m, 9.0, 1.0, 7.4), "mem: shards 9.0G, services 1.0G, local 7.4G, rest 11G")
        self.assertEqual(_mem_breakdown(m, 9.0, 1.0), "mem: shards 9.0G, services 1.0G, rest 18G")
        table = [(10, 1, 10, "beam-daemon"), (11, 10, 10, "lean"), (12, 11, 10, "lean"),
                 (20, 1, 20, "beam-daemon"), (21, 20, 20, "lean"), (30, 1, 30, "zsh"), (40, 5, 40, "beam-daemon")]
        self.assertEqual(named_process_trees({"beam-daemon"}, exclude_pgids={40}, table=table),
                         {10: {10, 11, 12}, 20: {20, 21}})

    # Roles --------------------------------------------------------------------------------

    # Mail routing: low-traffic members, acknowledgements, requests, relays, queue results --------

    def join_more(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="reviewing")
        self.store.join_session(session_id="c-sid", agent="Cassandra", topics=["team-t"], role="developer", status="testing")

    def test_low_traffic_members_get_only_what_needs_them(self) -> None:
        self.join_more()
        # An architect is low-traffic by role: no note, no copy; what needs it goes through.
        rc, _, err = self.msg("send", "--to", "Ada", "FYI the build is green")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("Ada is low-traffic", err)
        self.assertIn("review requests", err)
        self.assertEqual(len(err.strip().splitlines()), 1)
        rc, _, err = self.msg("send", "--to", "Priam", "--cc", "Ada", "--kind", "result", "gate passed")
        self.assertEqual(rc, EX_USAGE)
        self.assertEqual(self.msg("send", "--to", "Ada", "--kind", "review", "please review PR 12")[0], 0)
        self.assertEqual(self.msg("send", "--to", "Ada", "--force", "she asked for it", "the walker is ported")[0], 0)
        self.assertEqual(self.store.recent_messages(topics=["team-t"])[-1]["body"],
                         "[forced: she asked for it]\nthe walker is ported")
        # A system sender is not a joined member: not bound.
        self.store.send_message(topic="team-t", sender="queue.default", to=["Ada"], cc=["Ada"], kind="note", body="x")
        self.store.check_inbox(agent="Ada", topics=["team-t"], include_fyi=True)
        # A broadcast passes low-traffic members by, unless forced.
        self.assertEqual(self.msg("send", "--broadcast", "standup moved to 10:00")[0], 0)
        self.assertEqual(self.store.unread(agent="Ada", topics=["team-t"], include_fyi=True)["messages"], [])
        self.assertEqual(self.store.unread(agent="Cassandra", topics=["team-t"])["actionable_count"], 1)
        self.assertEqual(self.store.recent_messages(topics=["team-t"])[-1]["skipped"], ["Ada"])
        self.assertEqual(self.msg("send", "--broadcast", "--force", "all hands", "freeze at 12:00")[0], 0)
        self.assertEqual(self.store.unread(agent="Ada", topics=["team-t"])["actionable_count"], 1)

        # Only a manager or architect marks a member; the mark stays with the name.
        rc, _, err = self.msg("quiet", "Cassandra")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("only a manager or architect", err)
        rc, out, _ = self.msg("quiet", "Cassandra", session="a-sid")
        self.assertEqual((rc, out.strip()), (0, "Cassandra is low-traffic in team-t"))
        self.store.leave_session(session_id="c-sid")
        self.store.join_session(session_id="c2-sid", agent="Cassandra", topics=["team-t"], role="developer", status="back")
        self.assertEqual(self.msg("send", "--to", "Cassandra", "nice work")[0], EX_USAGE)
        _, out, _ = self.msg("who", session="p-sid")
        self.assertEqual(sorted(ln.split()[0] for ln in out.splitlines() if "[quiet]" in ln), ["Ada", "Cassandra"])
        self.assertEqual(self.msg("quiet", "Cassandra", "--off", session="p-sid")[1].strip(), "Cassandra gets ordinary mail in team-t")
        self.assertEqual(self.msg("send", "--to", "Cassandra", "nice work")[0], 0)
        self.assertEqual(self.msg("quiet", "Ada", "--off", session="p-sid")[1].strip(), "Ada is low-traffic in team-t (as architect)")
        self.assertEqual(self.msg("quiet", "Nobody", session="p-sid")[0], EX_USAGE)
        # A takeover from a low-traffic member does not copy it.
        self.assertEqual(self.msg("takeover", "Ada", "--to", "Hector", session="p-sid")[0], 0)
        self.assertEqual(self.store.recent_messages(topics=["team-t"])[-1]["cc"], [])

    def test_acknowledgement_like_mail_is_refused_unless_it_asks_or_carries(self) -> None:
        for body in ("Hi Priam, received the logs; I will look at them tonight.", "Priam: thank you, registered",
                     "Understood.", "Noted - will rebase after the gate", "@priam thanks for the pointer",
                     "Hello all — got it"):
            rc, _, err = self.msg("send", "--to", "Priam", body)
            self.assertEqual(rc, EX_USAGE, body)
            self.assertIn("msg ack <msg-id>", err)
        for body in ("Understood, but which branch do you mean?", "Done, thanks to the cache: build is 4 min",
                     "Received " + "x" * 400):
            self.assertEqual(self.msg("send", "--to", "Priam", body)[0], 0, body)
        log = self.home / "log.txt"
        log.write_text("failure\n", encoding="utf-8")
        self.assertEqual(self.msg("send", "--to", "Priam", "--attach", str(log), "Received, log attached")[0], 0)

    def test_requests_carry_a_task(self) -> None:
        self.join_more()
        rc, _, err = self.msg("send", "--to", "Cassandra", "--kind", "request", "please port the walker")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("--task <id>", err)
        self.assertIn('--new-task "<title>"', err)
        t = self.store.add_task(topic="team-t", title="Port the walker", owner="Cassandra", assigner="Priam", notify=False)
        self.assertEqual(self.msg("send", "--to", "Cassandra", "--kind", "request", "--task", str(t["id"]), "start with the CFG")[0], 0)
        m = self.store.recent_messages(topics=["team-t"])[-1]
        self.assertEqual((m["subject"], m["task_id"]), (f"[task #{t['id']} medium] start with the CFG", t["id"]))
        self.assertEqual(self.msg("send", "--to", "Cassandra", "--kind", "request", "--task", "999", "x")[0], EX_USAGE)
        # --new-task: a task for the one recipient, assigned by the sender; its ack accepts it.
        rc, out, _ = self.msg("send", "--to", "Cassandra", "--kind", "task", "--new-task", "Fix the parser", "see the failing test")
        self.assertEqual(rc, 0)
        m = self.store.recent_messages(topics=["team-t"])[-1]
        task = self.store.get_task(task_id=m["task_id"])
        self.assertIn(f"task #{task['id']}", out)
        self.assertEqual((task["title"], task["owner_disp"], task["assigner_disp"], task["state"]),
                         ("Fix the parser", "Cassandra", "Hector", "assigned"))
        self.assertTrue(m["subject"].startswith(f"[task #{task['id']} medium] "))
        self.store.ack_message(message_id=m["id"], agent="Cassandra", note="on the parser")
        self.assertEqual(self.store.get_task(task_id=task["id"])["state"], "acked")
        for extra in (("--to", "Priam"), ("--task", str(t["id"]))):
            n = len(self.store.list_tasks(states=None))
            rc = self.msg("send", "--to", "Cassandra", "--kind", "request", "--new-task", "Y", *extra, "z")[0]
            self.assertEqual((rc, len(self.store.list_tasks(states=None))), (EX_USAGE, n), extra)
        # Other kinds, and senders outside the team, are not bound.
        self.assertEqual(self.msg("send", "--to", "Cassandra", "--kind", "question", "which CFG?")[0], 0)
        self.store.send_message(topic="team-t", sender="queue.default", to=["Cassandra"], kind="request", body="x")

    def test_a_relay_of_mail_everyone_has_is_pointed_out(self) -> None:
        self.join_more()
        first = self.store.send_message(topic="team-t", sender="Priam", to=["Hector", "Cassandra"], kind="decision",
                                        body="we land the walker first")
        cite = f"#{first['id']}"
        rc, _, err = self.msg("send", "--to", "Cassandra", "--kind", "question", f"per {cite}: which branch?")
        self.assertEqual((rc, err.strip()), (0, f"msg: all recipients already have {cite}"))
        for argv, session in ((("--to", "Priam", "--kind", "question", f"per {cite}: which branch?"), "h-sid"),
                              (("--to", "Hector", "--kind", "question", f"as I said in {cite}?"), "p-sid"),
                              (("--to", "Cassandra", "--re", str(first["id"]), "--kind", "question", f"{cite}: which?"), "h-sid"),
                              (("--to", "Cassandra", "--kind", "question", f"task {cite} and PR {cite}?"), "h-sid")):
            rc, _, err = self.msg("send", *argv, session=session)
            self.assertEqual((rc, err), (0, ""), argv)

    def queue_job(self, *extra: str) -> dict:
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(io.StringIO()), \
                in_session("h-sid"):
            rc = queue_cli(["--home", str(self.home), "submit", "--no-writes", "--after", "none", "--cwd", str(self.ws),
                            "--json", *extra, "--", "true"])
        self.assertEqual(rc, 0, out.getvalue())
        return json.loads(out.getvalue())

    def end_job(self, disp, job: dict, state: str) -> None:
        self.store.update_job_state(job_id=job["id"], state=state, started_at=now_ts() - 5, ended_at=now_ts(),
                                    shards=[{"shard_id": s["shard_id"], "state": state} for s in job["shards"]])
        disp._notify_job_terminal(self.store.get_job(job["id"]), state)
        disp._flush_held_results(now_ts())

    def queue_mail(self, agent: str) -> list[dict]:
        return [m for m in self.store.check_inbox(agent=agent, topics=["team-t"])["messages"] if m["sender"].startswith("queue.")]

    def test_queue_results_batch_successes_and_failures_wake_only_their_recipient(self) -> None:
        from dasteam.queue.dispatcher import RESULT_BATCH_S, Dispatcher
        j1, j2, j3 = (self.queue_job("--label", f"gate{i}") for i in (1, 2, 3))
        self.assertEqual(self.store.get_job(j1["id"])["notify_on"], "batch")
        disp = Dispatcher(self.store, load_config(home=self.home, allow_unsafe_fs=True), queue_name=j1["queue_name"])
        self.end_job(disp, j1, "done")  # held: Hector has two more jobs in the queue
        self.assertEqual(self.queue_mail("Hector"), [])
        # A failure is mailed at once, as plain mail: it wakes Hector, not the manager.
        self.end_job(disp, j2, "failed")
        [fail] = self.queue_mail("Hector")
        self.assertEqual((fail["kind"], fail["priority"], fail["to"]), ("queue-fail", "normal", ["Hector"]))
        self.assertEqual(self.store.unread(agent="Priam", topics=["team-t"], mode="manager")["actionable_count"], 0)
        # The last job ends: one mail lists every held success.
        self.end_job(disp, j3, "done")
        [batch] = self.queue_mail("Hector")
        self.assertEqual(batch["subject"], "[queue done] 2 jobs of Hector")
        self.assertEqual([ln.split(" (")[0] for ln in batch["body"].splitlines()],
                         [f"queue job {j1['id']}", f"queue job {j3['id']}"])
        self.assertEqual(self.store.held_queue_results(queue_name=j1["queue_name"]), [])
        # A lone result keeps the single format; held results outlive the dispatcher and go out
        # within RESULT_BATCH_S though other jobs still run.
        j4, j5 = self.queue_job("--label", "gate4"), self.queue_job("--label", "gate5")
        self.end_job(disp, j4, "done")
        self.assertEqual(self.queue_mail("Hector"), [])
        self.sql("UPDATE queue_held_results SET held_at = held_at - ?", RESULT_BATCH_S + 1)
        Dispatcher(self.store, load_config(home=self.home, allow_unsafe_fs=True), queue_name=j1["queue_name"]) \
            ._flush_held_results(now_ts())
        [single] = self.queue_mail("Hector")
        self.assertEqual((single["subject"], single["job_id"]), (f"[queue done] {j4['id']} gate4 (1/1)", j4["id"]))
        self.assertTrue(single["body"].startswith(f"queue job {j4['id']} (gate4): done 1/1 in "))
        # An explicit --notify, or --each-result, mails each result at once.
        for extra in (("--notify", "Hector"), ("--each-result",)):
            j = self.queue_job(*extra)
            self.assertEqual(self.store.get_job(j["id"])["notify_on"], "terminal")
            self.end_job(disp, j, "done")
            self.assertEqual(len(self.queue_mail("Hector")), 1, extra)
        self.end_job(disp, j5, "done")
        self.assertEqual(len(self.queue_mail("Hector")), 1)

    def test_queue_solo_success_sent_at_once_and_concurrent_held_at_most_60s(self) -> None:
        from dasteam.queue.dispatcher import RESULT_BATCH_S, Dispatcher
        self.assertLessEqual(RESULT_BATCH_S, 60.0)
        solo = self.queue_job("--label", "solo")
        disp = Dispatcher(self.store, load_config(home=self.home, allow_unsafe_fs=True), queue_name=solo["queue_name"])
        # Solo job: mailed immediately in _notify_job_terminal without waiting for a later flush.
        self.store.update_job_state(job_id=solo["id"], state="done", started_at=now_ts() - 5, ended_at=now_ts(),
                                    shards=[{"shard_id": s["shard_id"], "state": "done"} for s in solo["shards"]])
        disp._notify_job_terminal(self.store.get_job(solo["id"]), "done")
        [mail] = self.queue_mail("Hector")
        self.assertEqual(mail["subject"], f"[queue done] {solo['id']} solo (1/1)")
        self.assertEqual(self.store.held_queue_results(queue_name=solo["queue_name"]), [])
        # Concurrent job: held while another job is queued, then mailed within 60s.
        c1, c2 = self.queue_job("--label", "c1"), self.queue_job("--label", "c2")
        self.store.update_job_state(job_id=c1["id"], state="done", started_at=now_ts() - 5, ended_at=now_ts(),
                                    shards=[{"shard_id": s["shard_id"], "state": "done"} for s in c1["shards"]])
        disp._notify_job_terminal(self.store.get_job(c1["id"]), "done")
        self.assertEqual(self.queue_mail("Hector"), [])
        [held] = self.store.held_queue_results(queue_name=c1["queue_name"])
        disp._flush_held_results(held["held_at"] + 60.0)
        [mail] = self.queue_mail("Hector")
        self.assertEqual(mail["subject"], f"[queue done] {c1['id']} c1 (1/1)")
        self.assertEqual(self.store.held_queue_results(queue_name=c1["queue_name"]), [])
        self.end_job(disp, c2, "done")

if __name__ == "__main__":
    unittest.main()
