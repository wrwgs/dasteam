# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Shards run with transparent huge pages disabled (`PR_SET_THP_DISABLE` in the gate before exec)."""

from __future__ import annotations

import errno
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.platform import containment
from dasteam.queue import runner

SRC = str(Path(runner.__file__).resolve().parents[2])


def _thp_field_available() -> bool:
    try:
        return "THP_enabled:" in Path("/proc/self/status").read_text()
    except OSError:
        return False


LINUX_THP = sys.platform == "linux" and _thp_field_available()

# A gate (`runner._gate`) whose prctl fails with EINVAL, run as the runner runs it: its own process,
# released by one byte on stdin, its output the shard's log.
FAILING_GATE = (
    "import sys; from unittest import mock; "
    "from dasteam.platform import containment; from dasteam.queue import runner; "
    "mock.patch.object(containment, '_libc_prctl', return_value=22).start(); "
    "raise SystemExit(runner.run_gate(sys.argv[1:]))"
)


def _spec(root: Path, cmd: list[str] | str) -> dict:
    return {
        "token": "tok-thp",
        "claim_path": str(root / "claim.json"),
        "receipt_path": str(root / "receipt.json"),
        "log_path": str(root / "log.txt"),
        "cmd": cmd,
        "cwd": str(root),
        "cores": 1,
        "unit": {},
    }


def _thp_enabled(status_text: str) -> str:
    for line in status_text.splitlines():
        if line.startswith("THP_enabled:"):
            return line.split(":", 1)[1].strip()
    raise AssertionError(f"no THP_enabled line in {status_text!r}")


@unittest.skipUnless(LINUX_THP, "needs Linux with THP_enabled in /proc/<pid>/status")
class TestShardThpDisabled(unittest.TestCase):
    def run_shard(self, root: Path, cmd: list[str] | str) -> dict:
        tpath = root / "token.json"
        tpath.write_text(json.dumps(_spec(root, cmd)))
        self.assertEqual(runner.run_attempt(tpath), 0)
        return json.loads((root / "receipt.json").read_text())

    def test_shard_runs_with_thp_disabled(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out = root / "status.txt"
            receipt = self.run_shard(root, ["sh", "-c", f"cat /proc/self/status > {out}"])
            self.assertEqual(receipt["exit_code"], 0)
            self.assertEqual(_thp_enabled(out.read_text()), "0")
            self.assertNotIn("dasteam thp:", (root / "log.txt").read_text())

    def test_child_of_the_shard_inherits_it(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out = root / "status.txt"
            pids = root / "pids.txt"
            # The shell forks a separate process (it has a command after it) that reads its own status.
            script = f"echo $$ > {pids}; sh -c 'echo $$ >> {pids}; cat /proc/self/status > {out}'; true"
            receipt = self.run_shard(root, ["sh", "-c", script])
            self.assertEqual(receipt["exit_code"], 0)
            shell, child = pids.read_text().split()
            self.assertNotEqual(shell, child)
            self.assertEqual(_thp_enabled(out.read_text()), "0")


class TestFailingPrctl(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "the gate runs shards on POSIX hosts")
    def test_failure_is_logged_once_and_the_shard_runs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ran = root / "ran.txt"
            spec_path = root / "token.json"
            spec_path.write_text(json.dumps(_spec(root, ["sh", "-c", f"echo ran > {ran}"])))
            path = [SRC, *(p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p)]
            env = {**os.environ, "PYTHONPATH": os.pathsep.join(path)}
            proc = subprocess.run(
                [sys.executable, "-c", FAILING_GATE, str(spec_path), "--"],
                input=b"g", stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env, timeout=60,
            )
            log = proc.stdout.decode()
            self.assertEqual(proc.returncode, 0, log)
            self.assertEqual(ran.read_text().strip(), "ran")
            if sys.platform == "linux":
                lines = [ln for ln in log.splitlines() if ln.startswith("dasteam thp:")]
                self.assertEqual(lines, [
                    "dasteam thp: cannot disable transparent huge pages: "
                    f"prctl(PR_SET_THP_DISABLE): {os.strerror(errno.EINVAL)}"
                ])
            else:
                self.assertNotIn("dasteam thp:", log)


class TestPlatformCheck(unittest.TestCase):
    def test_only_linux_calls_prctl(self) -> None:
        for platform, called in (("linux", True), ("darwin", False), ("freebsd14", False), ("win32", False)):
            with self.subTest(platform=platform), \
                    mock.patch.object(containment, "_libc_prctl", return_value=0) as prctl:
                self.assertIsNone(containment.disable_transparent_hugepages(platform))
                if called:
                    prctl.assert_called_once_with(containment.PR_SET_THP_DISABLE, 1)
                else:
                    prctl.assert_not_called()

    def test_failure_is_returned_not_raised(self) -> None:
        with mock.patch.object(containment, "_libc_prctl", return_value=errno.EPERM):
            self.assertEqual(containment.disable_transparent_hugepages("linux"),
                             f"prctl(PR_SET_THP_DISABLE): {os.strerror(errno.EPERM)}")
        with mock.patch.object(containment, "_libc_prctl", side_effect=AttributeError("no prctl")):
            self.assertEqual(containment.disable_transparent_hugepages("linux"), "no prctl")


if __name__ == "__main__":
    unittest.main()
