# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Exclusive queue jobs stop their host, so an architect of the job's team signs them off."""

from __future__ import annotations

import contextlib
import io
import os
import re
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.config import load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.db import LocalStore
from dasteam.tui.top import Style, render_frame
from cluster import git_server_toml, git_workspace


class TestExclusiveApproval(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        (self.home / "config.toml").write_text(git_server_toml(self.home / "git"))
        self.ws = git_workspace(self.home / "ws")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for t in ("t", "solo"):
            self.store.create_topic(t)
        self.store.join_session(session_id="a", agent="Priam", topics=["t"], role="architect", status="designing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="benchmarking")
        self.store.join_session(session_id="s", agent="Solo", topics=["solo"], status="alone")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def submit(self, who: str, *extra: str) -> tuple[int, str, str]:
        return self.q("submit", "--who", who, "--no-writes", "--after", "none", "--cwd", str(self.ws), *extra, "--", "true")

    def approval_mail(self) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "approval"]

    def test_exclusive_needs_a_reason_and_an_architect(self) -> None:
        self.assertEqual(self.submit("Hector", "--pool", "exclusive=1")[0], 64)  # no reason
        self.assertEqual(self.submit("Solo", "--exclusive", "timing")[0], 64)  # no architect in team solo
        self.assertEqual(self.submit("Hector", "--exclusive", "x", "--pool", "gpu=1")[0], 0)  # --exclusive adds it

    def test_remote_decisions(self) -> None:
        import threading
        from dasteam.daemon.server import start_daemon
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0, token="secret")
        t = threading.Thread(target=srv.serve_forever, args=(0.05,), daemon=True)
        t.start()
        try:
            for cmd, expected in (("approve", "approved"), ("deny", "denied")):
                with self.subTest(cmd=cmd):
                    rc, out, err = self.submit("Hector", "--exclusive", "test")
                    self.assertEqual(rc, 0, err)
                    jid = out.split()[0]
                    rc, out, err = self.q("--url", f"http://127.0.0.1:{srv.server_address[1]}", "--token", "secret",
                                          cmd, jid, *(["later"] if cmd == "deny" else []), "--who", "Priam")
                    self.assertEqual(rc, 0, err)
                    self.assertEqual(self.store.get_job(jid)["approval"], expected)
                    self.assertEqual(self.approval_mail()[-1]["to"], ["Hector"])
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(2)

    def test_architect_approves_or_denies(self) -> None:
        rc, out, _ = self.submit("Hector", "--exclusive", "absolute wall time for the release notes")
        self.assertEqual(rc, 0)
        self.assertIn("architect's approval", out)
        jid = out.split()[0]
        self.assertEqual(self.store.get_job(jid)["approval"], "pending")
        mail = self.approval_mail()
        self.assertEqual(mail[-1]["to"], ["Priam"])
        self.assertIn(f"queue approve {jid}", mail[-1]["body"])
        self.assertIn("release notes", mail[-1]["body"])

        self.assertEqual(self.q("approve", jid, "--who", "Hector")[0], 64)  # not an architect
        self.assertEqual(self.q("approve", jid, "--who", "Priam", "--note", "keep it short")[0], 0)
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["approved_by"]), ("approved", "Priam"))
        self.assertEqual(self.approval_mail()[-1]["to"], ["Hector"])
        self.assertIn("keep it short", self.approval_mail()[-1]["body"])
        self.assertEqual(self.q("approve", jid, "--who", "Priam")[0], 64)  # decided already

        _, out, _ = self.submit("Hector", "--exclusive", "again")
        jid2 = out.split()[0]
        self.assertEqual(self.q("deny", jid2, "interleave A/B instead", "--who", "Priam")[0], 0)
        job = self.store.get_job(jid2)
        self.assertEqual((job["approval"], job["cancel_requested"]), ("denied", True))
        self.assertIn("interleave A/B instead", self.approval_mail()[-1]["body"])

    def test_an_architects_own_job_needs_no_approval(self) -> None:
        _, out, _ = self.submit("Priam", "--exclusive", "baseline")
        self.assertEqual(self.store.get_job(out.split()[0])["approval"], "approved")
        self.assertEqual(self.approval_mail(), [])

    def test_priority_column_shows_exclusive(self) -> None:
        def submit(who: str, label: str, *extra: str) -> str:
            return self.submit(who, "--label", label, *extra)[1].split()[0]

        pending = submit("Hector", "waits", "--exclusive", "timing")
        approved = submit("Priam", "quiet", "--exclusive", "baseline", "--prio", "low")
        denied = submit("Hector", "refused", "--exclusive", "again")
        self.q("deny", denied, "interleave A/B instead", "--who", "Priam")
        plain = submit("Hector", "routine")
        lines = {ln.split()[0]: ln for ln in self.q("list")[1].splitlines() if ln[:1] != "q"}
        cols = {jid: re.match(r"\S+  \S+ +(.{6}) ", lines[jid]).group(1) for jid in lines}
        self.assertEqual(cols, {pending: "excl? ", approved: "excl  ", denied: "excl✗ ", plain: "medium"})
        # `queue show` spells out the class the priority column no longer shows.
        self.assertIn("\n  class: low\n", self.q("show", approved)[1])
        self.assertIn("\n  class: medium\n", self.q("show", pending, "--full")[1])
        self.assertNotIn("class:", self.q("show", plain)[1])

        m = HostMetrics(8, 8.0, 10.0, 90.0, 0, 16.0, 4.0, 12.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((100, 40))):
            frames = {name: render_frame(self.store, self.cfg, sampler, topics=["t"], style=style)
                      for name, style in (("plain", Style()), ("glyph", Style(glyphs=True)),
                                          ("color", Style(glyphs=True, color=True)))}
        def mark(frame: str, label: str) -> str:
            return re.search(rf"\n +\d+\.\dc (\S+) .* {label}\n", frame).group(1)

        self.assertEqual({lb: mark(frames["plain"], lb) for lb in ("waits", "quiet", "routine")},
                         {"waits": "x", "quiet": "x", "routine": "m"})
        self.assertEqual({lb: mark(frames["glyph"], lb) for lb in ("waits", "quiet", "routine")},
                         {"waits": "◇", "quiet": "◆", "routine": "·"})
        self.assertEqual({lb: mark(frames["color"], lb) for lb in ("waits", "quiet")},
                         {"waits": "\033[31;2m◇\033[0m", "quiet": "\033[31m◆\033[0m"})


if __name__ == "__main__":
    unittest.main()
