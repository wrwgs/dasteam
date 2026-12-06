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

        rc, _, _ = self._msg("--as", "Priam.scout", "send", "--to", "Hector", "found it")
        self.assertEqual(rc, 0)
        got = self.store.check_inbox(agent="Hector", topics=["team-t"])
        self.assertEqual([m["sender_disp"] for m in got["messages"]], ["Priam.scout"])

        # Retiring the sub-agent removes it and leaves the parent active.
        rc, out, _ = self._msg("--as", "Priam.scout", "retire", "done")
        self.assertEqual((rc, out.strip()), (0, "left (removed)"))
        self.assertIsNone(self.store.get_session(session_id="agent-7"))
        self.assertEqual(self.store.get_session(session_id="p-sid")["state"], "active")

        # Without a CLI sub-agent id the session is keyed under the parent's session.
        self.assertEqual(self._msg("--as", "Priam.helper", "join", "--status", "helping")[0], 0)
        self.assertEqual(self.store.get_session(session_id="p-sid/helper")["agent_disp"], "Priam.helper")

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
        self.assertEqual(self._msg("--as", "Priam.slow", "join", "--status", "probing")[0], 0)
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
        (sub_dir / "agent-agent-9.jsonl").write_text('{"type":"assistant","message":{"model":"claude-fable-5-2"}}\n', encoding="utf-8")
        models = subagent_models(self.store, "Priam", "p-sid", str(transcript))
        self.assertEqual(models, {"agent-9": "claude-fable-5-2"})
        self.store.set_session_models(models=models)
        self.assertEqual(self.store.get_session(session_id="agent-9")["model"], "claude-fable-5-2")
        self.assertEqual(subagent_models(self.store, "Priam", "p-sid", str(transcript)), {})  # unchanged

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


if __name__ == "__main__":
    unittest.main()
