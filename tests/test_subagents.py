# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Tests for sub-agents as team members: registration, identity, proxy delivery, hooks, removal."""

from __future__ import annotations

import io
import sqlite3
import json
import os
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations
from dasteam.adapters.subagent_hook import evaluate_subagent_start, evaluate_subagent_stop
from dasteam.config import load_config
from dasteam.daemon.watch import run_codex_watcher
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.msg.service import format_status, stale_status_minutes
from dasteam.msg.service import wait_for_mail
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE, UsageError

# The parent's CLI session; a sub-agent's shell sees the same id.
PARENT_ENV = {"CLAUDE_CODE_SESSION_ID": "p-sid"}


class TestSubagents(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t", "")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], cli="claude")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], cli="claude")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_"))}
        self._env = mock.patch.dict(os.environ, {**env, **PARENT_ENV}, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def _msg(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def _brief(self, name: str) -> None:
        self.store.add_task(topic="team-t", title="work", owner=name, assigner="Priam",
                            brief={"goal": "g", "done": "d", "cap": "1h"})

    def test_join_needs_active_parent_and_inherits_topics(self) -> None:
        with self.assertRaises(UsageError):
            self.store.join_session(session_id="x", agent="Nobody.sub", topics=[])
        with self.assertRaises(UsageError):
            self.store.join_session(session_id="x", agent="Priam", topics=["team-t"], proxy=True)
        row = self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[])
        self.assertEqual((row["parent_agent"], row["topics"]), ("priam", ["team-t"]))

    def test_codex_watcher_refuses_a_subagent(self) -> None:
        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="codex")
        with self.assertRaisesRegex(UsageError, "msg wait --as Priam.scout"):
            run_codex_watcher(
                self.store, self.cfg, agent="Priam.scout", topics=["team-t"],
                session_id="a-1", thread_id="a-1", once=True, dry_run=True,
            )
        self.assertEqual(self.store.query_sql("SELECT COUNT(*) AS n FROM listeners")[0]["n"], 0)

    def test_cli_refuses_unregistered_subagent(self) -> None:
        rc, _, err = self._msg("--as", "Priam.ghost", "send", "--to", "Hector", "hi")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("sub-agent Priam.ghost is not registered", err)
        self.assertEqual(self.store.query_sql("SELECT COUNT(*) AS n FROM messages")[0]["n"], 0)

    def test_cli_subagent_has_its_own_identity_inside_parent_session(self) -> None:
        # Global options work after the subcommand too, as the skill writes them.
        rc, out, _ = self._msg("join", "--as", "Priam.scout", "--subagent-id", "agent-7", "--status", "scouting")
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.store.get_session(session_id="agent-7")["agent_disp"], "Priam.scout")
        # The parent's session is untouched.
        self.assertEqual(self.store.get_session(session_id="p-sid")["agent_disp"], "Priam")

        self._brief("Priam.scout")
        rc, _, _ = self._msg("--as", "Priam.scout", "send", "--to", "Hector", "found it")
        self.assertEqual(rc, 0)
        got = self.store.check_inbox(agent="Hector", topics=["team-t"])
        self.assertEqual([m["sender_disp"] for m in got["messages"]], ["Priam.scout"])

        # Retiring the sub-agent removes it and leaves the parent active.
        rc, out, _ = self._msg("--as", "Priam.scout", "retire", "done")
        self.assertEqual((rc, out.strip()), (0, "left (removed); tasks #1 -> Priam"))
        self.assertIsNone(self.store.get_session(session_id="agent-7"))
        self.assertEqual(self.store.get_session(session_id="p-sid")["state"], "active")

        # On Claude Code (and Codex) a sub-agent joins with the id of its start notice: keyed by
        # it, its registration carries its model and leaves when it ends.
        rc, _, err = self._msg("--as", "Priam.helper", "join", "--status", "helping")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("add --subagent-id <id>", err)
        self.assertIsNone(self.store.get_session(session_id="p-sid/helper"))

        # A sub-agent must be named after the member whose session it runs in.
        rc, _, err = self._msg("--as", "Hector.sub", "join", "--status", "x")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("this session belongs to Priam", err)

    def test_cli_subagent_join_requires_status(self) -> None:
        for argv in (("--as", "Priam.mute", "join"), ("--as", "Priam.mute", "join", "--status", "  "), ("--as", "Priam.mute", "join", "--status", "")):
            rc, _, err = self._msg(*argv)
            self.assertEqual(rc, EX_USAGE)
            self.assertIn("a sub-agent joins with its task", err)
        self.assertEqual(self.store.who(topic="team-t", include_all=True, name="Priam.mute"), [])

    def test_status_goes_stale_only_while_its_member_keeps_working(self) -> None:
        self.assertEqual(self._msg("--as", "Priam.slow", "join", "--subagent-id", "agent-slow", "--status", "probing")[0], 0)
        row = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Priam.slow")
        t0 = row["status_at"]
        # Idle since the status (waiting): never stale, however old.
        self.assertEqual(format_status({**row, "last_turn_at": t0}, t0 + 7200), "probing")
        # Working 10 minutes past it: still current; past that: stale, shown with its age.
        self.assertEqual(format_status({**row, "last_turn_at": t0 + 600}, t0 + 600), "probing")
        self.assertEqual(format_status({**row, "last_turn_at": t0 + 601}, t0 + 2520), "[>= 42m] probing")
        self.assertEqual(stale_status_minutes(row, t0 + 601, active_now=True), 10)
        self.assertIsNone(stale_status_minutes(row, t0 + 599, active_now=True))
        self.assertEqual(format_status({**row, "state": "done", "last_turn_at": t0 + 9000}, t0 + 9000), "probing")
        self.assertNotIn("[>=", self._msg("who", "--topic", "team-t")[1])

        # Status set 15 minutes ago, working now: `msg who` marks it; the member's own commands warn.
        self.store.close()
        old = sqlite3.connect(self.cfg.db_path)
        old.execute("UPDATE sessions SET status_at = status_at - 900")
        old.commit()
        old.close()
        self.store = LocalStore(self.cfg)
        rc, _, err = self._msg("--as", "Priam.slow", "check")
        self.assertEqual(rc, 0)
        self.assertIn("msg: your status is 15m old", err)
        self.assertIn("[>= 15m] probing", self._msg("who", "--topic", "team-t")[1])
        # Setting the status again clears both, also through `msg send --status`.
        self.assertEqual(self._msg("--as", "Priam.slow", "status", "building")[0], 0)
        self.assertNotIn("[>=", self._msg("who", "--topic", "team-t")[1])
        self._brief("Priam.slow")
        rc, _, err = self._msg("--as", "Priam.slow", "send", "--to", "Hector", "--status", "waiting", "result: 3 failures")
        self.assertEqual(rc, 0)
        self.assertNotIn("your status is", err)

    def test_proxy_delivers_to_parent(self) -> None:
        self.store.join_session(session_id="a-1", agent="Priam.cx", topics=[], cli="codex", proxy=True)
        self.store.join_session(session_id="a-2", agent="Priam.cl", topics=[], cli="claude")
        m = self.store.send_message(topic="team-t", sender="Hector", to=["Priam.cx"], kind="question", body="?")
        self.assertCountEqual(m["to"], ["Priam.cx", "Priam"])
        self.store.send_message(topic="team-t", sender="Hector", to=["Priam.cl"], kind="question", body="?")
        self.assertEqual(self.store.unread(agent="Priam", topics=["team-t"])["actionable_count"], 1)
        self.assertEqual(self.store.unread(agent="Priam.cx", topics=["team-t"])["actionable_count"], 1)

    def test_parent_leave_removes_subagents_and_roster_groups_them(self) -> None:
        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[])
        self.store.update_status(agent="Hector", status="working", session_id="h-sid")
        roster = [(r["agent"], r["parent"]) for r in self.store.who(topic="team-t")]
        self.assertEqual(roster, [("Hector", None), ("Priam", None), ("Priam.scout", "priam")])
        self.store.leave_session(session_id="p-sid")
        self.assertIsNone(self.store.get_session(session_id="a-1"))

    def test_a_subagents_open_tasks_go_to_its_parent(self) -> None:
        def task(owner: str) -> int:
            return self.store.add_task(topic="team-t", title=f"work of {owner}", owner=owner, assigner="Priam")["id"]

        def notices() -> list[tuple[str, str, str]]:
            got = self.store.check_inbox(agent="Priam", topics=["team-t"], fyi_only=True)["messages"]
            return [(m["sender_disp"], m["subject"], m["body"]) for m in got]

        # Its own retire: no flag needed, an event recorded, and one passive notice to the parent
        # naming the task (fyi: it wakes no one).
        self.store.join_session(session_id="agent-1", agent="Priam.scout", topics=[], status="scouting")
        t1 = task("Priam.scout")
        t0 = task("Priam.scout")
        self.store.update_task(task_id=t0, state="done", actor="Priam.scout")
        rc, out, err = self._msg("retire", "--as", "Priam.scout", "found it")
        self.assertEqual((rc, out.strip()), (0, f"left (removed); tasks #{t1} -> Priam"), err)
        t = self.store.get_task(task_id=t1)
        self.assertEqual((t["owner_disp"], t["state"]), ("Priam", "assigned"))
        self.assertEqual(t["events"][-1]["change"], "owner Priam.scout -> Priam (Priam.scout retired)")
        self.assertEqual(self.store.get_task(task_id=t0)["owner_disp"], "Priam.scout")  # a done task stays
        self.assertEqual(self.store.unread(agent="Priam", topics=["team-t"])["actionable_count"], 0)
        self.assertEqual(notices(), [("Priam.scout", "1 open task of Priam.scout is yours",
                                      "Priam.scout retired: 1 open task now yours. Close each that is finished "
                                      "(`msg task update <id> --state done`), or take it on or hand it on.\n"
                                      f"- #{t1} [assigned medium] work of Priam.scout")])
        # SubagentStop, and a [DONE] status, do the same.
        self.store.join_session(session_id="agent-2", agent="Priam.fix", topics=[], status="fixing")
        t2 = task("Priam.fix")
        evaluate_subagent_stop({"agent_id": "agent-2"}, self.cfg)
        self.assertEqual(self.store.get_task(task_id=t2)["events"][-1]["change"], "owner Priam.fix -> Priam (Priam.fix left)")
        self.store.join_session(session_id="agent-3", agent="Priam.gate", topics=[], status="gating")
        t3 = task("Priam.gate")
        self.assertEqual(self._msg("status", "--as", "Priam.gate", "[DONE] green")[0], 0)
        self.assertEqual(self.store.get_task(task_id=t3)["owner_disp"], "Priam")
        self.assertEqual([(s, subj) for s, subj, _ in notices()],
                         [("Priam.fix", "1 open task of Priam.fix is yours"),
                          ("Priam.gate", "1 open task of Priam.gate is yours")])
        self.assertEqual(self.store.unread(agent="Priam", topics=["team-t"])["actionable_count"], 0)
        # A sub-agent that ends without open tasks sends nothing.
        self.store.join_session(session_id="agent-7", agent="Priam.idle", topics=[], status="idle")
        self.store.leave_session(session_id="agent-7")
        self.assertEqual(notices(), [])
        # Its parent's leave removes it: its tasks go to the parent too, which needs no notice of its own act.
        self.store.join_session(session_id="agent-4", agent="Priam.late", topics=[], status="late")
        t4 = task("Priam.late")
        self.store.leave_session(session_id="p-sid")
        self.assertEqual(self.store.get_task(task_id=t4)["owner_disp"], "Priam")
        self.assertEqual(notices(), [])
        # --tasks overrides: to the backlog, or to a member (mailed once).
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], cli="claude")
        self.store.join_session(session_id="agent-5", agent="Priam.x", topics=[], status="x")
        t5, t6 = task("Priam.x"), task("Priam.x")
        rc, out, _ = self._msg("retire", "--as", "Priam.x", "--tasks", "Hector", "handing on")
        self.assertEqual((rc, out.strip()), (0, f"left (removed); tasks #{t5}, #{t6} -> Hector"))
        mail = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "handover" and m["priority"] != "fyi"]
        self.assertEqual([(m["to"], m["subject"]) for m in mail], [(["Hector"], "2 tasks of Priam.x are yours")])
        self.store.join_session(session_id="agent-6", agent="Priam.y", topics=[], status="y")
        t7 = task("Priam.y")
        self.assertEqual(self._msg("leave", "--as", "Priam.y", "--tasks", "backlog")[0], 0)
        self.assertEqual(self.store.get_task(task_id=t7)["state"], "backlog")

    def test_subagent_model_from_definition_and_transcript(self) -> None:
        from dasteam.adapters.stop_hook import subagent_models
        from dasteam.adapters.subagent_hook import agent_model
        proj = Path(self.tmp.name) / "proj"
        agents = proj / ".claude" / "agents"
        agents.mkdir(parents=True)
        (agents / "fable-a.md").write_text("---\nname: fable-a\nmodel: fable\n---\nbody", encoding="utf-8")
        (agents / "inherit-a.md").write_text("---\nname: inherit-a\nmodel: inherit\n---\n", encoding="utf-8")
        with mock.patch("dasteam.adapters.subagent_hook.Path.home", return_value=Path(self.tmp.name) / "nohome"):
            self.assertEqual(agent_model("fable-a", str(proj), "claude-opus-5-5"), "fable")
            self.assertEqual(agent_model("inherit-a", str(proj), "claude-opus-5-5"), "claude-opus-5-5")
            self.assertIsNone(agent_model("Explore", str(proj), "claude-opus-5-5"))  # no definition
            self.assertIsNone(agent_model("lean4:golfer", str(proj), "x"))
            payload = {"session_id": "p-sid", "agent_id": "agent-9", "agent_type": "fable-a", "cwd": str(proj)}
            ctx = evaluate_subagent_start(payload, self.cfg)["hookSpecificOutput"]["additionalContext"]
        self.assertIn("--subagent-id agent-9 --model fable --status", ctx)
        rc, _, err = self._msg("join", "--as", "Priam.scout", "--subagent-id", "agent-9", "--model", "fable", "--status", "scouting")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.store.get_session(session_id="agent-9")["model"], "fable")

        # The parent's turn end reads the sub-agent's own transcript.
        transcript = Path(self.tmp.name) / "proj-transcripts" / "p-sid.jsonl"
        sub_dir = transcript.parent / "p-sid" / "subagents"
        sub_dir.mkdir(parents=True)
        (sub_dir / "agent-agent-9.jsonl").write_text(
            '{"type":"assistant","effort":"max","message":{"model":"claude-fable-5-2"}}\n', encoding="utf-8")
        models = subagent_models(self.store, "claude", "Priam", "p-sid", str(transcript))
        self.assertEqual(models, {"agent-9": ("claude-fable-5-2", "max")})
        self.store.set_session_models(models={"agent-9": "claude-fable-5-2"}, efforts={"agent-9": "max"})
        self.assertEqual(self.store.get_session(session_id="agent-9")["model"], "claude-fable-5-2")
        self.assertEqual(self.store.get_session(session_id="agent-9")["effort"], "max")
        self.assertEqual(subagent_models(self.store, "claude", "Priam", "p-sid", str(transcript)), {})  # unchanged

    def test_codex_subagent_model_from_its_rollout(self) -> None:
        # A Codex sub-agent is its own thread with its own rollout, beside the parent's, in the
        # directory of the day the thread started; its turn contexts name its model.
        import time as _time

        from dasteam.adapters.stop_hook import subagent_models
        sessions = Path(self.tmp.name) / "codex" / "sessions"
        today = sessions / "2026" / "12" / "10"
        today.mkdir(parents=True)
        transcript = today / "rollout-2026-12-10T15-11-00-0000aaaa-0000-0000-0000-000000000001.jsonl"
        transcript.write_text('{"type":"turn_context","payload":{"model":"gpt-6.2-astra"}}\n', encoding="utf-8")
        tid_a, tid_b = "0000aaaa-0000-0000-0000-00000000000a", "0000aaaa-0000-0000-0000-00000000000b"
        for tid in (tid_a, tid_b):
            self.store.join_session(session_id=tid, agent=f"Priam.{tid[-1]}", topics=[], cli="codex")
        joined = {s["session_id"]: s["joined_at"] for s in self.store.subagent_sessions(parent="Priam")}
        day_a = sessions / _time.strftime("%Y/%m/%d", _time.gmtime(joined[tid_a]))
        day_b = sessions / _time.strftime("%Y/%m/%d", _time.gmtime(joined[tid_b] - 86400))  # started before midnight
        for day, tid, model in ((day_a, tid_a, "gpt-6.2-sol"), (day_b, tid_b, "gpt-6.2-luna")):
            day.mkdir(parents=True, exist_ok=True)
            (day / f"rollout-2026-12-10T15-15-29-{tid}.jsonl").write_text(
                '{"type":"session_meta","payload":{"model_provider":"openai"}}\n'
                f'{{"type":"turn_context","payload":{{"model":"{model}"}}}}\n'
                '{"type":"response_item","payload":{"params":{"model":"not-this"}}}\n', encoding="utf-8")
        models = subagent_models(self.store, "codex", "Priam", "p-sid", str(transcript))
        self.assertEqual(models, {tid_a: ("gpt-6.2-sol", None), tid_b: ("gpt-6.2-luna", None)})
        self.assertEqual(subagent_models(self.store, "claude", "Priam", "p-sid", str(transcript)), {})

    def test_transcript_model_finds_a_turn_start_far_back(self) -> None:
        # A long Codex turn names its model once, where it started: the search goes back as
        # far as it must, past entries that only mention the markers, and the newest wins.
        from dasteam.adapters import stop_hook
        path = Path(self.tmp.name) / "rollout.jsonl"
        filler = '{"type":"response_item","payload":{"role":"assistant","content":[{"type":"output_text"}]}}\n'
        decoy = '{"type":"user","message":{"content":"{\\"type\\": \\"assistant\\"}"},"x":{"type": "assistant"}}\n'
        path.write_text('{"type":"turn_context","payload":{"model":"gpt-old"}}\n'
                        '{"type": "turn_context", "payload": {"model": "gpt-6.2-sol"}}\n'
                        + filler * 15000 + decoy * 3 + filler * 50, encoding="utf-8")  # 1.4 MB after it
        self.assertEqual(stop_hook.transcript_model_effort(str(path))[0], "gpt-6.2-sol")
        path.write_text(filler * 10, encoding="utf-8")
        self.assertIsNone(stop_hook.transcript_model_effort(str(path))[0])
        path.write_text("", encoding="utf-8")
        self.assertIsNone(stop_hook.transcript_model_effort(str(path))[0])

    def test_hooks_announce_and_remove_subagent(self) -> None:
        payload = {"session_id": "p-sid", "agent_id": "agent-9", "agent_type": "sonnet-a"}
        out = evaluate_subagent_start(payload, self.cfg)
        ctx = out["hookSpecificOutput"]["additionalContext"]
        self.assertEqual(out["hookSpecificOutput"]["hookEventName"], "SubagentStart")
        self.assertIn("msg join --as Priam.<name> --subagent-id agent-9", ctx)
        # No notice for internal agents or a parent outside the team.
        self.assertIsNone(evaluate_subagent_start({**payload, "agent_type": ""}, self.cfg))
        self.assertIsNone(evaluate_subagent_start({**payload, "session_id": "unknown"}, self.cfg))

        self.store.join_session(session_id="agent-9", agent="Priam.scout", topics=[])
        evaluate_subagent_stop({"agent_id": "agent-9"}, self.cfg)
        self.assertIsNone(self.store.get_session(session_id="agent-9"))
        # A top-level session is never removed by the hook.
        evaluate_subagent_stop({"agent_id": "p-sid"}, self.cfg)
        self.assertEqual(self.store.get_session(session_id="p-sid")["state"], "active")

        with mock.patch.dict(os.environ, {"DASTEAM_SUBAGENT_HOOK": "off"}):
            self.assertIsNone(evaluate_subagent_start(payload, self.cfg))

    def test_wait_stops_once_subagent_is_removed(self) -> None:
        self.store.join_session(session_id="agent-3", agent="Priam.scout", topics=[])
        result: dict[str, object] = {}

        def run() -> None:
            result["rc"], _ = wait_for_mail(
                self.store, self.cfg, agent="Priam.scout", topics=["team-t"], session_id="agent-3",
                heartbeat_interval_s=0.05, poll_interval_s=0.02, timeout_s=5.0,
            )

        t = threading.Thread(target=run)
        t.start()
        for _ in range(100):
            if self.store.active_listeners(agent="Priam.scout"):
                break
            threading.Event().wait(0.02)
        evaluate_subagent_stop({"agent_id": "agent-3"}, self.cfg)
        t.join(5.0)
        self.assertEqual(result.get("rc"), 3)

    def test_installer_wires_subagent_hooks(self) -> None:
        fake_home = Path(self.tmp.name) / "home"
        fake_home.mkdir()
        install_cli_integrations(["claude", "codex"], home_dir=fake_home)
        install_cli_integrations(["claude", "codex"], home_dir=fake_home)  # idempotent
        for cfg_p, cli in ((fake_home / ".claude" / "settings.json", "claude"), (fake_home / ".codex" / "hooks.json", "codex")):
            hooks = json.loads(cfg_p.read_text(encoding="utf-8"))["hooks"]
            for key, event in (("SubagentStart", "subagent-start"), ("SubagentStop", "subagent-stop")):
                cmds = [h["command"] for e in hooks[key] for h in e["hooks"]]
                self.assertEqual(len(cmds), 1, (key, cmds))
                self.assertTrue(cmds[0].endswith(f"hook {event} {cli}"), cmds)

        # A guarded wrapper around the same binary is recognized, not duplicated or rewritten.
        settings_p = fake_home / ".claude" / "settings.json"
        cfg = json.loads(settings_p.read_text(encoding="utf-8"))
        bin_cmd = cfg["hooks"]["Stop"][0]["hooks"][0]["command"].removesuffix(" hook stop claude")
        guarded = f'h="{bin_cmd}"; [ -x "$h" ] && exec "$h" hook stop claude; exit 0'
        cfg["hooks"]["Stop"][0]["hooks"][0]["command"] = guarded
        settings_p.write_text(json.dumps(cfg), encoding="utf-8")
        install_cli_integrations(["claude"], home_dir=fake_home)
        stop = json.loads(settings_p.read_text(encoding="utf-8"))["hooks"]["Stop"]
        self.assertEqual([h["command"] for e in stop for h in e["hooks"]], [guarded])

    def test_agy_subagent_model_and_level_on_join_and_hooks(self) -> None:
        from dasteam.adapters.stop_hook import evaluate_stop_hook, turn_model_effort

        self.store.join_session(session_id="a-sid", agent="Athena", topics=["team-t"], cli="agy",
                                model="gemini-helium-high")
        self.store.declare_free(agent="Athena", free={6: 2}, session_id="a-sid")
        app_data = Path(self.tmp.name) / "agy-data"

        def write_agy_transcript(conv: str, model: str) -> Path:
            tpath = app_data / "brain" / conv / ".system_generated" / "logs" / "transcript.jsonl"
            tpath.parent.mkdir(parents=True, exist_ok=True)
            tpath.write_text(
                '{"step_index":0,"type":"SYSTEM_MESSAGE","status":"DONE"}\n'
                f'{{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","model":"{model}"}}\n',
                encoding="utf-8",
            )
            return tpath

        def write_launch_msg(conv: str, parent: str = "a-sid") -> Path:
            art = app_data / "brain" / conv
            mdir = art / ".system_generated" / "messages"
            mdir.mkdir(parents=True, exist_ok=True)
            (mdir / "launch.json").write_text(json.dumps({
                "recipient": conv,
                "sender": parent,
                "sourceMetadata": {"tool": {"conversationId": parent, "toolCall": {
                    "name": "invoke_subagent",
                    "argumentsJson": json.dumps({"TypeName": "self", "Model": "inherit"}),
                }}},
            }), encoding="utf-8")
            return art

        # 1. Sub-agent joins via `msg join` without --model: detects its own model (different from parent's)
        #    immediately from its local agy transcript, without waiting for Stop.
        t1 = write_agy_transcript("conv-sub-1", "gemini-4-neon-high")
        with mock.patch.dict(os.environ, {
            "ANTIGRAVITY_CONVERSATION_ID": "conv-sub-1",
            "ANTIGRAVITY_APP_DATA_DIR": str(app_data),
        }, clear=True):
            rc, out, err = self._msg("join", "--as", "Athena.nopanic-finish", "--subagent-id", "conv-sub-1",
                                     "--status", "fixing")
        self.assertEqual(rc, 0, err)
        self.assertIn("gemini-4-neon-high@high L6", out)
        row = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Athena.nopanic-finish")
        self.assertEqual((row["model"], row["effort"], row["level"], row["model_label"]),
                         ("gemini-4-neon-high", "high", 6, "gemini-4-neon-high@high L6"))
        _, who_txt, _ = self._msg("who", "--topic", "team-t")
        self.assertIn("Athena.nopanic-finish", who_txt)
        self.assertIn("gemini-4-neon-high@high L6", who_txt)
        # Parent's L6 free slots decremented immediately because slot_level was known at join time.
        athena = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Athena")
        self.assertEqual(athena["free_levels"], {6: 1})

        # 2. Legacy join without --subagent-id (<conv>/<name>) also detects model from its transcript.
        write_agy_transcript("conv-sub-2", "Gemini 4 Neon (Medium)")
        with mock.patch.dict(os.environ, {
            "ANTIGRAVITY_CONVERSATION_ID": "conv-sub-2",
            "ANTIGRAVITY_APP_DATA_DIR": str(app_data),
        }, clear=True):
            rc, _, err = self._msg("join", "--as", "Athena.legacy", "--status", "legacy")
        self.assertEqual(rc, 0, err)
        legacy = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Athena.legacy")
        self.assertEqual(legacy["model_label"], "Gemini 4 Neon (Medium)@medium L6")

        # 3. Explicit --model override is never clobbered by the transcript.
        write_agy_transcript("conv-sub-3", "gemini-4-neon-high")
        with mock.patch.dict(os.environ, {
            "ANTIGRAVITY_CONVERSATION_ID": "conv-sub-3",
            "ANTIGRAVITY_APP_DATA_DIR": str(app_data),
        }, clear=True):
            rc, _, err = self._msg("join", "--as", "Athena.override", "--subagent-id", "conv-sub-3",
                                   "--model", "claude-sonnet-5-6", "--status", "overridden")
        self.assertEqual(rc, 0, err)
        ov = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Athena.override")
        self.assertEqual((ov["model"], ov["level"]), ("claude-sonnet-5-6", 4))

        # 4. SessionStart passes concrete modelName (shell-quoted if needed), never "auto" or parent's model.
        art = write_launch_msg("conv-sub-4")
        out_named = evaluate_subagent_start({
            "conversationId": "conv-sub-4",
            "artifactDirectoryPath": str(art),
            "modelName": "Gemini 4 Neon (Medium)",
        }, self.cfg, cli="agy")
        assert out_named is not None
        self.assertIn("--subagent-id conv-sub-4 --model 'Gemini 4 Neon (Medium)' --status",
                      out_named["injectSteps"][0]["systemMessage"]["systemMessage"])
        out_auto = evaluate_subagent_start({
            "conversationId": "conv-sub-4",
            "artifactDirectoryPath": str(art),
            "modelName": "auto",
        }, self.cfg, cli="agy")
        assert out_auto is not None
        self.assertNotIn("--model", out_auto["injectSteps"][0]["systemMessage"]["systemMessage"])

        # 5. turn_model_effort prefers PLANNER_RESPONSE in transcriptPath over modelName="auto",
        #    and parent Stop refreshes an agy sub-agent whose model wasn't recorded at join.
        self.assertEqual(turn_model_effort({"transcriptPath": str(t1), "modelName": "auto"}),
                         ("gemini-4-neon-high", None))
        self.store.join_session(session_id="conv-sub-5", agent="Athena.late", topics=[], cli="agy", status="late")
        write_agy_transcript("conv-sub-5", "gemini-4-neon-high")
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "on"}):
            evaluate_stop_hook("agy", {
                "conversationId": "a-sid",
                "artifactDirectoryPath": str(app_data / "brain" / "a-sid"),
                "modelName": "gemini-helium-high",
            }, self.cfg)
        late = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Athena.late")
        self.assertEqual(late["model_label"], "gemini-4-neon-high@high L6")

    def test_codex_subagent_model_and_level_on_join_and_subagent_start(self) -> None:
        import time as _time

        codex_home = Path(self.tmp.name) / "codex-home"
        sessions = codex_home / "sessions"
        today = sessions / _time.strftime("%Y/%m/%d", _time.gmtime())
        today.mkdir(parents=True)
        parent_tid = "01a2a550-04f4-7ff0-9226-9250d8d948d2"
        parent_rollout = today / f"rollout-2026-12-24T10-00-00-{parent_tid}.jsonl"
        parent_rollout.write_text('{"type":"turn_context","payload":{"model":"gpt-6.1-terra","effort":"high"}}\n',
                                  encoding="utf-8")
        self.store.join_session(session_id=parent_tid, agent="Demeter", topics=["team-t"], cli="codex",
                                model="gpt-6.1-terra", effort="high")
        self.store.touch_turn(session_id=parent_tid, transcript=str(parent_rollout))
        self.store.declare_free(agent="Demeter", free={7: 2}, session_id=parent_tid)

        # 1. Sub-agent joins via `msg join` without --model/--effort: detects its own model & effort
        #    (different from parent's) immediately from its Codex rollout, without parent Stop firing.
        sub_tid = "01a2a9db-500c-7562-936d-20c17051ed48"
        (today / f"rollout-2026-12-24T10-05-00-{sub_tid}.jsonl").write_text(
            '{"type":"session_meta","payload":{"id":"' + sub_tid + '"}}\n'
            '{"type":"turn_context","payload":{"model":"gpt-6.3-astra","effort":"medium"}}\n',
            encoding="utf-8",
        )
        with mock.patch.dict(os.environ, {
            "CODEX_THREAD_ID": sub_tid,
            "CODEX_HOME": str(codex_home),
        }, clear=True):
            rc, out, err = self._msg("join", "--as", "Demeter.parity", "--subagent-id", sub_tid,
                                     "--status", "checking parity")
        self.assertEqual(rc, 0, err)
        self.assertIn("gpt-6.3-astra@medium L7", out)
        row = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Demeter.parity")
        self.assertEqual((row["model"], row["effort"], row["level"], row["model_label"]),
                         ("gpt-6.3-astra", "medium", 7, "gpt-6.3-astra@medium L7"))
        _, who_txt, _ = self._msg("who", "--topic", "team-t")
        self.assertIn("Demeter.parity", who_txt)
        self.assertIn("gpt-6.3-astra@medium L7", who_txt)
        demeter = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Demeter")
        self.assertEqual(demeter["free_levels"], {7: 1})

        # 2. Fallback via parent's transcript_path when CODEX_HOME points elsewhere.
        sub_tid2 = "01a2a9db-500c-7562-936d-20c17051ed49"
        (today / f"rollout-2026-12-24T10-06-00-{sub_tid2}.jsonl").write_text(
            '{"type":"event_msg","payload":{"type":"thread_settings_applied",'
            '"thread_settings":{"model":"gpt-6.2-sol","reasoning_effort":"low"}}}\n',
            encoding="utf-8",
        )
        other_codex = Path(self.tmp.name) / "empty-codex"
        other_codex.mkdir()
        with mock.patch.dict(os.environ, {
            "CODEX_THREAD_ID": sub_tid2,
            "CODEX_HOME": str(other_codex),
        }, clear=True):
            rc, _, err = self._msg("join", "--as", "Demeter.headers", "--subagent-id", sub_tid2,
                                   "--status", "checking headers")
        self.assertEqual(rc, 0, err)
        row2 = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Demeter.headers")
        self.assertEqual((row2["model"], row2["effort"], row2["level"]), ("gpt-6.2-sol", "low", 5))

        # 3. Explicit --model override is preserved without attaching an unrelated effort from rollout.
        sub_tid3 = "01a2a9db-500c-7562-936d-20c17051ed4a"
        (today / f"rollout-2026-12-24T10-07-00-{sub_tid3}.jsonl").write_text(
            '{"type":"turn_context","payload":{"model":"gpt-6.3-astra","effort":"xhigh"}}\n',
            encoding="utf-8",
        )
        with mock.patch.dict(os.environ, {
            "CODEX_THREAD_ID": sub_tid3,
            "CODEX_HOME": str(codex_home),
        }, clear=True):
            rc, _, err = self._msg("join", "--as", "Demeter.override", "--subagent-id", sub_tid3,
                                   "--model", "gpt-6.2-sol", "--status", "overridden")
        self.assertEqual(rc, 0, err)
        row3 = next(r for r in self.store.who(topic="team-t") if r["agent"] == "Demeter.override")
        self.assertEqual((row3["model"], row3["effort"], row3["level"]), ("gpt-6.2-sol", None, 5))

        # 4. Codex SubagentStart reads the sub-agent's rollout (even thread_settings_applied before
        #    turn_context) and never leaks ~/.claude/settings.json effort onto a Codex sub-agent.
        fake_home = Path(self.tmp.name) / "codex-user"
        (fake_home / ".claude").mkdir(parents=True)
        (fake_home / ".claude" / "settings.json").write_text(json.dumps({"effortLevel": "max"}), encoding="utf-8")
        sub_tid4 = "01a2a9db-500c-7562-936d-20c17051ed4b"
        with mock.patch("dasteam.adapters.subagent_hook.Path.home", return_value=fake_home), \
             mock.patch.dict(os.environ, {"CODEX_HOME": str(codex_home)}):
            # Before rollout exists: no --model, no leaked Claude --effort max.
            out_early = evaluate_subagent_start({
                "session_id": parent_tid,
                "agent_id": sub_tid4,
                "agent_type": "default",
                "transcript_path": str(parent_rollout),
            }, self.cfg, cli="codex")
            assert out_early is not None
            ctx_early = out_early["hookSpecificOutput"]["additionalContext"]
            self.assertNotIn("--model", ctx_early)
            self.assertNotIn("--effort", ctx_early)
            # Once rollout has thread_settings_applied: includes exact --model and --effort.
            (today / f"rollout-2026-12-24T10-08-00-{sub_tid4}.jsonl").write_text(
                '{"type":"event_msg","payload":{"type":"thread_settings_applied",'
                '"thread_settings":{"model":"gpt-6.3-astra","reasoning_effort":"medium"}}}\n',
                encoding="utf-8",
            )
            out_ready = evaluate_subagent_start({
                "session_id": parent_tid,
                "agent_id": sub_tid4,
                "agent_type": "default",
                "transcript_path": str(parent_rollout),
            }, self.cfg, cli="codex")
            assert out_ready is not None
            ctx_ready = out_ready["hookSpecificOutput"]["additionalContext"]
            self.assertIn(f"--subagent-id {sub_tid4} --model gpt-6.3-astra --effort medium --status", ctx_ready)


if __name__ == "__main__":
    unittest.main()
