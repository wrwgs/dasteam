# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A member whose CLI stopped on a failure: detection from its transcript, the `member_down`
alert and roster mark, and `msg takeover`."""

from __future__ import annotations

import io
import json
import os
import sqlite3
import subprocess
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.adapters.transcript import reset_time, session_outage
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat().replace("+00:00", "Z")


def claude_reply(text: str, at: float) -> dict:
    return {"type": "assistant", "timestamp": iso(at), "message": {"model": "claude-opus-5-5", "content": [{"type": "text", "text": text}]}}


def claude_error(text: str, at: float, error: str, api_error: str | None = None) -> dict:
    d = {"type": "assistant", "timestamp": iso(at), "isApiErrorMessage": True, "error": error,
         "message": {"model": "<synthetic>", "content": [{"type": "text", "text": text}]}}
    if api_error:
        d["apiError"] = api_error
    return d


def codex_tokens(at: float, **limits: object) -> dict:
    rate = {"limit_id": "codex", "primary": {"used_percent": 36.0, "window_minutes": 10080, "resets_at": at + 3600},
            "secondary": None, "credits": {"has_credits": False, "unlimited": False, "balance": "0"},
            "rate_limit_reached_type": None, **limits}
    return {"timestamp": iso(at), "type": "event_msg", "payload": {"type": "token_count", "info": {}, "rate_limits": rate}}


def write_jsonl(path: Path, entries: list[dict]) -> str:
    path.write_text("".join(json.dumps(e) + "\n" for e in entries), encoding="utf-8")
    return str(path)


class TestTranscriptOutage(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_reset_times_from_claude_limit_texts(self) -> None:
        at = datetime(2026, 12, 10, 20, 0, tzinfo=timezone.utc).timestamp()
        self.assertEqual(reset_time("You've hit your weekly limit · resets 5pm (UTC)", at),
                         datetime(2026, 12, 11, 17, 0, tzinfo=timezone.utc).timestamp())  # tomorrow: 5pm today is past
        self.assertEqual(reset_time("You've hit your weekly limit · resets Dec 14, 3:30am (UTC)", at),
                         datetime(2026, 12, 14, 3, 30, tzinfo=timezone.utc).timestamp())
        self.assertEqual(reset_time("limit · resets Jan 2, 1pm (America/Los_Angeles)", at),
                         datetime(2027, 1, 2, 21, 0, tzinfo=timezone.utc).timestamp())  # next year, in its zone
        self.assertIsNone(reset_time("Login expired · Please run /login", at))

    def test_claude_session_is_down_while_its_newest_exchange_failed(self) -> None:
        t = time.time() - 600
        path = self.dir / "s.jsonl"
        limit = claude_error("You've hit your weekly limit · resets Dec 14, 3pm (UTC)", t, "rate_limit", "usage_limit_reached")
        write_jsonl(path, [claude_reply("working", t - 60), limit, {"type": "system", "timestamp": iso(t)}])
        out = session_outage("claude", str(path))
        self.assertEqual(out["cause"], "usage limit")
        self.assertIsNotNone(out["until"])
        for err, api, text, label in (
            ("authentication_failed", None, "Login expired · Please run /login", "login expired (needs /login)"),
            ("rate_limit", "model_requires_usage_credits", "You've reached your Fable limit.", "model limit (needs usage credits or another model)"),
            ("server_error", "connection_failed", "API Error: Connection lost mid-response.", "API unavailable"),
            ("unknown", None, "API Error: 400 ExceededBudget: User=x over budget.", "budget exceeded"),
            ("weird_new_thing", None, "API Error: something", "API error (weird_new_thing)"),
        ):
            write_jsonl(path, [claude_error(text, t, err, api)])
            self.assertEqual(session_outage("claude", str(path))["cause"], label)
        # Continued (a new user turn) or answered: not down.
        write_jsonl(path, [limit, {"type": "user", "timestamp": iso(t + 5), "message": {"content": "continue"}}])
        self.assertIsNone(session_outage("claude", str(path)))
        write_jsonl(path, [limit, claude_reply("back", t + 10)])
        self.assertIsNone(session_outage("claude", str(path)))
        # A sub-agent's failure inside the parent's transcript is not the parent's.
        write_jsonl(path, [claude_reply("ok", t), {**limit, "isSidechain": True}])
        self.assertIsNone(session_outage("claude", str(path)))
        self.assertIsNone(session_outage("claude", str(self.dir / "missing.jsonl")))

    def test_codex_session_is_down_when_its_newest_turn_reached_a_limit(self) -> None:
        t = time.time() - 600
        path = self.dir / "r.jsonl"
        write_jsonl(path, [codex_tokens(t)])
        self.assertIsNone(session_outage("codex", str(path)))
        write_jsonl(path, [codex_tokens(t, rate_limit_reached_type="workspace_member_usage_limit_reached", primary=None)])
        self.assertEqual(session_outage("codex", str(path)), {"cause": "usage limit", "until": None, "at": session_outage("codex", str(path))["at"]})
        full = {"used_percent": 100.0, "window_minutes": 300, "resets_at": t + 1800}
        write_jsonl(path, [codex_tokens(t, primary=full)])
        self.assertEqual(session_outage("codex", str(path))["until"], t + 1800)
        # A full window with credits to continue on is no outage.
        write_jsonl(path, [codex_tokens(t, primary=full, credits={"has_credits": True})])
        self.assertIsNone(session_outage("codex", str(path)))
        self.assertIsNone(session_outage("agy", str(path)))


class TestMemberDown(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.home, self.root = base / "dasteam", base / "scratch"
        self.home.mkdir()
        self.root.mkdir()
        (self.home / "config.toml").write_text(f'timezone = "UTC"\n[scratch]\nroot = "{self.root}"\n', encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], role="manager", status="managing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], role="developer", status="coding", cli="claude")
        self.store.join_session(session_id="a", agent="Andro", topics=["t"], role="developer", status="reviewing")
        self.transcript = base / "h.jsonl"

    def tearDown(self) -> None:
        self.store.close()
        self._env.stop()
        self.tmp.cleanup()

    def monitor(self) -> TeamMonitor:
        self.cfg.monitor["disk_alert_gib"] = 0
        return TeamMonitor(self.store, self.cfg, manager="Priam", topic="t", mem_alert_gib=0.0, listener_grace_s=1e9)

    def msg(self, *argv: str, session: str = "p") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": session}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def down_alerts(self) -> list[dict]:
        return [a for a in self.store.list_alerts() if a["kind"] == "member_down"]

    def test_stop_hook_records_the_transcript(self) -> None:
        write_jsonl(self.transcript, [claude_reply("ok", time.time())])
        self.store.register_listener(listener_id="l", agent="Hector", topics=["t"], session_id="h", pid=1)
        evaluate_stop_hook("claude", {"session_id": "h", "transcript_path": str(self.transcript)}, self.cfg)
        self.assertEqual(self.store.get_session(session_id="h")["transcript_path"], str(self.transcript))

    def test_a_member_down_is_reported_with_what_it_holds_and_again_after_the_reset(self) -> None:
        t = time.time() - 600
        reset = datetime.fromtimestamp(t + 2 * 86400, timezone.utc)  # a fixed date passes and the test then fails
        limit = claude_error(f"You've hit your weekly limit · resets {reset:%b} {reset.day}, 5pm (UTC)", t, "rate_limit",
                             "usage_limit_reached")
        write_jsonl(self.transcript, [claude_reply("working", t - 60), limit])
        self.store.touch_turn(session_id="h", transcript=str(self.transcript))
        task = self.store.add_task(topic="t", title="port the walker", owner="Hector", assigner="Priam")
        (self.root / "Hector-walker").mkdir()
        self.monitor().check_once()
        [alert] = self.down_alerts()
        self.assertEqual(alert["agent"], "hector")
        mail = [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "alert"]
        self.assertEqual([m["to"] for m in mail], [["Priam"]])
        body = mail[0]["body"]
        self.assertIn("Hector is down: usage limit (resets ", body)
        self.assertIn(f"tasks #{task['id']}", body)
        self.assertIn("scratch trees Hector-walker", body)
        self.assertIn("once the limit resets, the owner continues it in its terminal", body)
        [row] = [r for r in self.store.who(topic="t") if r["agent"] == "Hector"]
        self.assertEqual(row["down"], "usage limit")
        _, out, _ = self.msg("who")
        self.assertIn("[down: usage limit, resets 17:00 UTC]", out)
        # Not also flagged idle.
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("UPDATE sessions SET last_turn_at = last_turn_at - 3600, status_at = status_at - 3600 WHERE session_id = 'h'")
        conn.commit()
        conn.close()
        self.monitor().check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_idle"], [])
        self.assertEqual(len(self.down_alerts()), 1)

        # The reset passed and it is still stopped: reported again, for someone to continue it.
        past = claude_error("You've hit your weekly limit · resets 1am (UTC)", time.time() - 7200, "rate_limit", "usage_limit_reached")
        write_jsonl(self.transcript, [past])
        with mock.patch("dasteam.daemon.monitor.now_ts", return_value=time.time() + 86400 * 2):
            self.monitor().check_once()
        [again] = self.down_alerts()
        self.assertTrue(again["dedup_key"].endswith(":reset"))
        self.assertIn("The limit reset and Hector is still stopped", again["detail"])

        # Continued: the alert resolves and the roster mark goes.
        write_jsonl(self.transcript, [past, {"type": "user", "timestamp": iso(time.time()), "message": {"content": "continue"}}])
        self.monitor().check_once()
        self.assertEqual(self.down_alerts(), [])
        self.assertIsNone(next(r for r in self.store.who(topic="t") if r["agent"] == "Hector")["down"])

    def test_a_manager_down_goes_to_the_architect(self) -> None:
        self.store.join_session(session_id="n", agent="Nestor", topics=["t"], role="architect", status="ruling")
        write_jsonl(self.transcript, [claude_error("Login expired · Please run /login", time.time(), "authentication_failed")])
        self.store.leave_session(session_id="h")
        self.store.join_session(session_id="h2", agent="Hector", topics=["t"], role="manager", status="managing", cli="claude")
        self.store.touch_turn(session_id="h2", transcript=str(self.transcript))
        self.monitor().check_once()
        [alert] = self.down_alerts()
        self.assertEqual(alert["owner"], "Nestor")
        self.assertIn("It needs the owner to continue, log in", alert["detail"])
        mail = [m["to"] for m in self.store.recent_messages(topics=["t"]) if m["sender_disp"] == "dasteam.monitor"]
        self.assertEqual(mail, [["Nestor"]])

    def test_takeover_hands_tasks_and_trees_on(self) -> None:
        t1 = self.store.add_task(topic="t", title="walker", owner="Hector", assigner="Priam")
        t2 = self.store.add_task(topic="t", title="parser", owner="Hector", assigner="Priam")
        self.store.update_task(task_id=t2["id"], state="done", actor="Hector")
        # A tree holding a git worktree, one a running job uses, and one whose new name is taken.
        repo = Path(self.tmp.name) / "repo"
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "init"], check=True)
        tree = self.root / "Hector-walker"
        tree.mkdir()
        subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", str(tree / "verex")], check=True)
        (self.root / "Hector-busy").mkdir()
        manifest = single_shard_manifest(cmd=["true"], cwd=self.root / "Hector-busy")
        self.store.submit_job(job_id="j1", queue_name="q", who="Hector", team="t", prio="low", label="busy build", manifest=manifest)
        (self.root / "Hector-x").mkdir()
        (self.root / "Andro-x").mkdir()

        rc, _, err = self.msg("takeover", "Hector", "--to", "Andro", session="a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("only a manager hands a member's work on", err)
        rc, out, err = self.msg("takeover", "Hector", "--to", "Andro")
        self.assertEqual(rc, 0, err)
        self.assertIn("Andro takes over from Hector: 1 tasks, 1 trees moved, 1 in use, 1 failed", out)

        self.assertEqual(self.store.list_tasks(owner="Andro", states=["open"])[0]["id"], t1["id"])
        self.assertEqual(self.store.get_task(task_id=t1["id"])["events"][-1]["change"],
                         "owner Hector -> Andro (takeover of Hector)")
        self.assertEqual(self.store.list_tasks(owner="Hector", states=["open"]), [])
        self.assertTrue((self.root / "Andro-walker" / "verex").is_dir())
        listed = subprocess.run(["git", "-C", str(repo), "worktree", "list"], capture_output=True, text=True).stdout
        self.assertIn(str(self.root / "Andro-walker" / "verex"), listed)
        st = subprocess.run(["git", "-C", str(self.root / "Andro-walker" / "verex"), "status", "--short"], capture_output=True, text=True)
        self.assertEqual(st.returncode, 0, st.stderr)
        self.assertTrue((self.root / "Hector-busy").is_dir())

        [note] = self.store.check_inbox(agent="Andro", topics=["t"])["messages"]
        self.assertEqual((note["kind"], note["subject"]), ("handover", "Takeover: Hector's work is yours"))
        body = self.store.read_messages(ids=[note["id"]])[0]["body"]
        self.assertIn(f"- #{t1['id']} [assigned] walker", body)
        self.assertIn("- Andro-walker (was Hector-walker)", body)
        self.assertIn("- Hector-busy: still used by a queued or running job; rename it to Andro-busy", body)
        self.assertIn("- Hector-x: not moved (Andro-x exists)", body)
        self.assertIn("- j1 busy build", body)

        rc, _, err = self.msg("takeover", "Hector", "--to", "Nobody")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("Nobody is not an active member of t", err)


if __name__ == "__main__":
    unittest.main()
