# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Recovery after the CLI's entire background listener exits."""
import io
import json
import os
import subprocess
import time
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from dasteam.adapters.claude_channel import Channel, run_channel
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon import recovery
from dasteam.platform import singleton
from dasteam.store.db import LocalStore
from dasteam.util import host_name


class TestRecovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = load_config(home=Path(tmp.name), allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("test")

    def join(self, cli):
        self.store.join_session(session_id="s", agent="Root", topics=["test"], cli=cli,
                                thread_id="t" if cli == "codex" else None)

    def mail(self, priority="normal"):
        self.store.send_message(topic="test", sender="Peer", to=["Root"], kind="request",
                                priority=priority, body="private body")

    def listen(self):
        self.store.register_listener(listener_id="original", agent="Root", topics=["test"],
                                     mode="direct", session_id="s", host=host_name(), pid=os.getpid())

    def start_wait(self):
        env = {k: v for k, v in os.environ.items() if k != "DASTEAM_URL"}
        msg = Path(__file__).resolve().parents[1] / "bin" / "msg"
        proc = subprocess.Popen([msg, "wait", "--home", str(self.cfg.home), "--as", "Root",
                                 "--session", "s", "--topic", "test", "--status", "waiting on CI", "--free", "0"], env=env,
                                stdout=subprocess.DEVNULL)
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        deadline = time.monotonic() + 5
        while not self.store.active_listeners(session_id="s"):
            if proc.poll() is not None or time.monotonic() >= deadline:
                self.fail("msg wait failed to register")
            time.sleep(0.05)
        return proc

    def test_codex_recovers_only_original_live_thread(self):
        self.join("codex")
        watcher = self.start_wait()
        args = ["--home", str(self.cfg.home), "watch", "--recover", "--as", "Root", "--topic", "test",
                "--session", "s", "--thread", "t", "--debounce", "0", "--socket", str(self.cfg.home / "sock")]
        lock = singleton.acquire(recovery.lock_path(self.cfg))
        self.addCleanup(singleton.release, lock)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(run_cli(args), 0)
        path = recovery.state_path(self.cfg, "s").with_suffix(".json")
        service = recovery.Recovery(self.store, self.cfg)
        self.mail("fyi")
        notices = []
        status = "notLoaded"

        def rpc(thread_id, socket_path, prompt, check_only=False, only_idle=False, before_start=None, **kw):
            self.assertEqual((thread_id, socket_path), ("t", self.cfg.home / "sock"))
            if not check_only and status == "idle":
                self.assertTrue(only_idle)
                if before_start():
                    notices.append(prompt)
            return {"status": status}

        with patch("dasteam.daemon.recovery.wake_codex_thread", side_effect=rpc) as calls:
            service.reconcile(path)
            calls.assert_not_called()  # original background task still owns delivery
            watcher.kill()
            watcher.wait(timeout=5)
            service.reconcile(path)
            self.assertEqual(self.store.active_listeners(session_id="s"), [])
            status = "idle"
            service.reconcile(path)
            self.assertEqual(len(self.store.active_listeners(session_id="s")), 1)
            self.assertEqual(notices, [])  # FYI only
            self.mail()
            status = "active"
            service.reconcile(path)
            self.assertEqual(notices, [])
            status = "idle"
            service.reconcile(path)
            recovery.Recovery(self.store, self.cfg).reconcile(path)  # independent service restart
            self.assertEqual(notices, [recovery.NOTICE])
            self.assertEqual(self.store.unread(agent="Root", topics=["test"])["actionable_count"], 1)
            self.store.leave_session(session_id="s", agent="Root")
            service.reconcile(path)
            self.assertFalse(path.exists())

    def test_channel_after_listener_loss(self):
        self.join("claude")
        self.listen()
        self.mail()
        sent = []
        channel = Channel(self.store, self.cfg, "s", sent.append)
        with patch("dasteam.adapters.claude_channel.time.monotonic", side_effect=[1, 12, 15]):
            channel.check()
            self.assertFalse(sent)
            self.store.unregister_listener(listener_id="original")
            channel.check()
            self.assertFalse(sent)
            channel.check()
            channel.check()
        self.assertEqual(sent, [{"method": "notifications/claude/channel",
                                 "params": {"content": recovery.CHANNEL_NOTICE}}])
        self.assertEqual(self.store.unread(agent="Root", topics=["test"])["actionable_count"], 1)

    def test_channel_protocol_and_eof(self):
        req = [dict(id=1, method="initialize"), dict(method="notifications/initialized"), dict(id=2, method="ping")]
        out = io.StringIO()
        with patch("sys.stdin", io.StringIO("".join(json.dumps(r) + "\n" for r in req))), redirect_stdout(out):
            self.assertEqual(run_channel(self.store, self.cfg, "s"), 0)
        replies = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertIn("claude/channel", replies[0]["result"]["capabilities"]["experimental"])
        self.assertEqual(replies[1]["result"], {})
