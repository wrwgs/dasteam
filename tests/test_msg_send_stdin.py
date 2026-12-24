# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Regression tests for `msg send` stdin handling (open idle pipes, files, pipes, explicit `-`)."""

from __future__ import annotations

import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.base import without_agent_identity
from dasteam.config import load_config
from dasteam.msg.cli import _STDIN_PIPE_GRACE_S, _read_optional_stdin, run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE

ROOT = Path(__file__).resolve().parents[1]
BIN_MSG = ROOT / "bin" / "msg"
IDLE_STDIN_NOTICE = "stdin not read (nothing within 1 s); pass - to wait for it"


class TestMsgSendStdin(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home)
        self.store = LocalStore(self.cfg)
        self.store.create_topic(name="demo", description="stdin tests")
        self.store.join_session(
            session_id="s-alice",
            agent="Alice",
            topics=["demo"],
            cli="script",
            host="test-host",
            role="developer",
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def _clean_env(self) -> dict[str, str]:
        env = without_agent_identity(os.environ)
        for key in ("DASTEAM_URL", "DASTEAM_TOKEN", "DASTEAM_TOPIC", "PYTHONPATH"):
            env.pop(key, None)
        env["DASTEAM_HOME"] = str(self.home)
        return env

    def _base_cmd(self, *args: str) -> list[str]:
        return [
            sys.executable,
            str(BIN_MSG),
            "--home",
            str(self.home),
            "--as",
            "Alice",
            "--topic",
            "demo",
            "--json",
            *args,
        ]

    def _run_with_open_idle_pipe(self, *args: str, timeout: float = 5.0) -> tuple[int, str, str]:
        proc = subprocess.Popen(
            self._base_cmd(*args),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self._clean_env(),
        )
        try:
            # Deliberately keep proc.stdin open without writing or closing it.
            assert proc.stdout is not None and proc.stderr is not None
            proc.wait(timeout=timeout)
            return proc.returncode, proc.stdout.read(), proc.stderr.read()
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        finally:
            if proc.stdin is not None:
                proc.stdin.close()
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

    def test_subject_only_does_not_hang_on_open_idle_pipe(self) -> None:
        rc, out, err = self._run_with_open_idle_pipe("send", "--to", "Bob", "--subject", "Build green")
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, f"{IDLE_STDIN_NOTICE}\n")
        msg = json.loads(out)
        self.assertEqual(msg["subject"], "Build green")
        self.assertEqual(msg["body"], "Build green")

    def test_subject_only_does_not_hang_on_open_idle_socketpair(self) -> None:
        s_child, s_parent = socket.socketpair()
        try:
            proc = subprocess.Popen(
                self._base_cmd("send", "--to", "Bob", "--subject", "Socket ping"),
                stdin=s_child,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=self._clean_env(),
            )
            s_child.close()
            try:
                assert proc.stdout is not None and proc.stderr is not None
                proc.wait(timeout=5.0)
                out, err = proc.stdout.read(), proc.stderr.read()
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            finally:
                if proc.stdout is not None:
                    proc.stdout.close()
                if proc.stderr is not None:
                    proc.stderr.close()
            self.assertEqual(proc.returncode, 0, err)
            self.assertEqual(err, f"{IDLE_STDIN_NOTICE}\n")
            msg = json.loads(out)
            self.assertEqual(msg["subject"], "Socket ping")
            self.assertEqual(msg["body"], "Socket ping")
        finally:
            s_child.close()
            s_parent.close()

    def test_no_subject_no_body_errors_on_open_idle_pipe_instead_of_hanging(self) -> None:
        rc, _out, err = self._run_with_open_idle_pipe("send", "--to", "Bob")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn(IDLE_STDIN_NOTICE, err)
        self.assertIn("message body or --subject required", err)

    def test_attach_only_does_not_hang_on_open_idle_pipe(self) -> None:
        att = Path(self.tmp.name) / "note.txt"
        att.write_text("attachment content\n", encoding="utf-8")
        rc, out, err = self._run_with_open_idle_pipe("send", "--to", "Bob", "--attach", str(att))
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, f"{IDLE_STDIN_NOTICE}\n")
        msg = json.loads(out)
        self.assertEqual(len(msg["artifacts"]), 1)

    def test_subject_with_redirected_regular_file_reads_full_body(self) -> None:
        body_file = Path(self.tmp.name) / "body.md"
        body_file.write_text("line one\nline two\n", encoding="utf-8")
        with body_file.open("r", encoding="utf-8") as fh:
            res = subprocess.run(
                self._base_cmd("send", "--to", "Bob", "--subject", "Report"),
                stdin=fh,
                capture_output=True,
                text=True,
                env=self._clean_env(),
                timeout=5.0,
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stderr, "")
        msg = json.loads(res.stdout)
        self.assertEqual(msg["subject"], "Report")
        self.assertEqual(msg["body"], "line one\nline two")

    def test_subject_with_piped_body_reads_full_body(self) -> None:
        res = subprocess.run(
            self._base_cmd("send", "--to", "Bob", "--subject", "Piped"),
            input="piped line 1\npiped line 2\n",
            capture_output=True,
            text=True,
            env=self._clean_env(),
            timeout=5.0,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stderr, "")
        msg = json.loads(res.stdout)
        self.assertEqual(msg["subject"], "Piped")
        self.assertEqual(msg["body"], "piped line 1\npiped line 2")

    def test_no_subject_with_piped_body_reads_full_body(self) -> None:
        res = subprocess.run(
            self._base_cmd("send", "--to", "Bob"),
            input="hello from pipe\n",
            capture_output=True,
            text=True,
            env=self._clean_env(),
            timeout=5.0,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stderr, "")
        msg = json.loads(res.stdout)
        self.assertEqual(msg["subject"], "hello from pipe")
        self.assertEqual(msg["body"], "hello from pipe")

    def test_delayed_pipe_within_grace_reads_full_body(self) -> None:
        proc = subprocess.Popen(
            self._base_cmd("send", "--to", "Bob", "--subject", "Delayed"),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self._clean_env(),
        )
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

        def _delayed_writer() -> None:
            time.sleep(0.5)
            try:
                proc.stdin.write("delayed pipe line 1\ndelayed pipe line 2\n")
                proc.stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                try:
                    proc.stdin.close()
                except BrokenPipeError:
                    pass

        writer = threading.Thread(target=_delayed_writer)
        writer.start()
        try:
            proc.wait(timeout=5.0)
            out, err = proc.stdout.read(), proc.stderr.read()
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        finally:
            writer.join(timeout=2.0)
            proc.stdout.close()
            proc.stderr.close()

        self.assertEqual(proc.returncode, 0, err)
        self.assertEqual(err, "")
        msg = json.loads(out)
        self.assertEqual(msg["subject"], "Delayed")
        self.assertEqual(msg["body"], "delayed pipe line 1\ndelayed pipe line 2")

    def test_positional_body_ignores_open_idle_pipe(self) -> None:
        rc, out, err = self._run_with_open_idle_pipe(
            "send", "--to", "Bob", "--subject", "Note", "inline body text"
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")
        msg = json.loads(out)
        self.assertEqual(msg["subject"], "Note")
        self.assertEqual(msg["body"], "inline body text")

    def test_flag_body_ignores_open_idle_pipe(self) -> None:
        rc, out, err = self._run_with_open_idle_pipe(
            "send", "--to", "Bob", "--subject", "Note", "--body", "flag body text"
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")
        msg = json.loads(out)
        self.assertEqual(msg["subject"], "Note")
        self.assertEqual(msg["body"], "flag body text")

    def test_explicit_dash_waits_for_slow_pipe(self) -> None:
        proc = subprocess.Popen(
            self._base_cmd("send", "--to", "Bob", "--subject", "Slow", "-"),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self._clean_env(),
        )
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

        def _delayed_writer() -> None:
            time.sleep(1.25)
            try:
                proc.stdin.write("delayed body\n")
                proc.stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                try:
                    proc.stdin.close()
                except BrokenPipeError:
                    pass

        writer = threading.Thread(target=_delayed_writer)
        writer.start()
        try:
            proc.wait(timeout=5.0)
            out, err = proc.stdout.read(), proc.stderr.read()
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        finally:
            writer.join(timeout=2.0)
            proc.stdout.close()
            proc.stderr.close()

        self.assertEqual(proc.returncode, 0, err)
        self.assertEqual(err, "")
        msg = json.loads(out)
        self.assertEqual(msg["subject"], "Slow")
        self.assertEqual(msg["body"], "delayed body")

    def test_devnull_with_subject_succeeds(self) -> None:
        res = subprocess.run(
            self._base_cmd("send", "--to", "Bob", "--subject", "DevNull ping"),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            env=self._clean_env(),
            timeout=5.0,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stderr, "")
        msg = json.loads(res.stdout)
        self.assertEqual(msg["subject"], "DevNull ping")

    def test_in_process_stringio_stdin_still_reads_body(self) -> None:
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO("mocked stdin body\n")), redirect_stdout(out):
            rc = msg_cli([
                "--home", str(self.home), "--as", "Alice", "--topic", "demo", "--json",
                "send", "--to", "Bob", "--subject", "Mocked",
            ])
        self.assertEqual(rc, 0)
        msg = json.loads(out.getvalue())
        self.assertEqual(msg["subject"], "Mocked")
        self.assertEqual(msg["body"], "mocked stdin body")

    def test_read_optional_stdin_edge_cases(self) -> None:
        self.assertEqual(_STDIN_PIPE_GRACE_S, 1.0)

        # TTY returns None without reading or warning
        err = io.StringIO()
        tty_stream = mock.MagicMock()
        tty_stream.isatty.return_value = True
        self.assertIsNone(_read_optional_stdin(tty_stream, stderr=err))
        tty_stream.read.assert_not_called()
        self.assertEqual(err.getvalue(), "")

        # Closed stream returns None without warning
        err = io.StringIO()
        closed = io.StringIO("ignored")
        closed.close()
        self.assertIsNone(_read_optional_stdin(closed, stderr=err))
        self.assertEqual(err.getvalue(), "")

        # Open idle os.pipe returns None after grace timeout and writes notice
        err = io.StringIO()
        r_fd, w_fd = os.pipe()
        try:
            with os.fdopen(r_fd, "r", encoding="utf-8") as reader:
                self.assertIsNone(_read_optional_stdin(reader, timeout_s=0.02, stderr=err))
        finally:
            os.close(w_fd)
        self.assertEqual(
            err.getvalue(),
            "stdin not read (nothing within 0.02 s); pass - to wait for it\n",
        )

        # os.pipe that becomes ready within the grace timeout is read completely without warning
        err = io.StringIO()
        r_fd, w_fd = os.pipe()

        def _write_soon() -> None:
            time.sleep(0.02)
            os.write(w_fd, b"arrived in time\n")
            os.close(w_fd)

        t = threading.Thread(target=_write_soon)
        t.start()
        try:
            with os.fdopen(r_fd, "r", encoding="utf-8") as reader:
                self.assertEqual(_read_optional_stdin(reader, timeout_s=0.5, stderr=err), "arrived in time\n")
        finally:
            t.join(timeout=2.0)
        self.assertEqual(err.getvalue(), "")

        # Closed empty os.pipe returns "" immediately without warning
        err = io.StringIO()
        r_fd, w_fd = os.pipe()
        os.close(w_fd)
        with os.fdopen(r_fd, "r", encoding="utf-8") as reader:
            self.assertEqual(_read_optional_stdin(reader, timeout_s=0.5, stderr=err), "")
        self.assertEqual(err.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
