"""Exclusive queue jobs stop the whole machine, so an architect of the job's team signs them off."""

from __future__ import annotations

import contextlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.db import LocalStore


class TestExclusiveApproval(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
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
        return self.q("submit", "--who", who, "--no-writes", "--cwd", str(self.home), *extra, "--", "true")

    def approval_mail(self) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "approval"]

    def test_exclusive_needs_a_reason_and_an_architect(self) -> None:
        self.assertEqual(self.submit("Hector", "--pool", "exclusive=1")[0], 64)  # no reason
        self.assertEqual(self.submit("Solo", "--exclusive", "timing")[0], 64)  # no architect in team solo
        self.assertEqual(self.submit("Hector", "--exclusive", "x", "--pool", "gpu=1")[0], 0)  # --exclusive adds it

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


if __name__ == "__main__":
    unittest.main()
