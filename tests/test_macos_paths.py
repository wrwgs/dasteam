# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The macOS paths of process inspection, run on Linux with the platform faked: what Linux reads
from `/proc`, macOS reads through psutil."""

from __future__ import annotations

import os
import subprocess
import sys
import time
import unittest
from unittest import mock

from dasteam.platform import process
from dasteam.platform.local_guard import process_session_ids

try:
    import psutil  # type: ignore
except ImportError:  # pragma: no cover
    psutil = None


def _sleeper(*args: str, env: dict[str, str] | None = None) -> subprocess.Popen:
    """A Python process sleeping with `args` after its script."""
    return subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)", *args], env=env)


@unittest.skipIf(psutil is None, "the macOS path reads processes through psutil")
class TestCmdline(unittest.TestCase):
    def test_an_argument_with_a_space_stays_one_on_macos(self) -> None:
        proc = _sleeper("one arg", "two")
        try:
            time.sleep(0.2)
            with mock.patch.object(sys, "platform", "darwin"):
                self.assertEqual(process.cmdline(proc.pid)[-2:], ["one arg", "two"])
        finally:
            proc.kill()
            proc.wait()

    def test_a_gone_process_has_none(self) -> None:
        proc = _sleeper()
        proc.kill()
        proc.wait()
        with mock.patch.object(sys, "platform", "darwin"):
            self.assertIsNone(process.cmdline(proc.pid))



@unittest.skipIf(psutil is None, "the macOS path reads processes through psutil")
class TestLocalServerOwner(unittest.TestCase):
    def test_a_local_servers_session_is_read_on_macos(self) -> None:
        """The local-server guard finds a server's owner session in its environment."""
        proc = _sleeper(env={**os.environ, "CLAUDE_CODE_SESSION_ID": "sess-1"})
        try:
            time.sleep(0.2)
            with mock.patch.object(sys, "platform", "darwin"):
                self.assertEqual(process_session_ids(proc.pid)[:1], ["sess-1"])
                self.assertEqual(process.environ(proc.pid)["CLAUDE_CODE_SESSION_ID"], "sess-1")
        finally:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    unittest.main()
