# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Manual macOS proof that `queue worker` and `dasteam serve` hold `pmset -g assertions` sleep assertions.

Not named `test_*.py`, so unittest discovery and `dasteam-suite` do not run it automatically; run it
by hand on a macOS host (or a `mac` worker):
    PYTHONPATH=src python3 -W error::ResourceWarning -W error::RuntimeWarning -m unittest tests.mac_keepawake -v
"""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli
from dasteam.config import load_config


def _pmset_assertions() -> str:
    res = subprocess.run(["pmset", "-g", "assertions"], capture_output=True, text=True, check=True, timeout=10)
    return res.stdout


def _wait_until(pred, timeout_s: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.2)
    return False


class TestMacKeepAwakeLive(unittest.TestCase):
    def setUp(self) -> None:
        self.assertEqual(sys.platform, "darwin", "tests.mac_keepawake must run on macOS")
        self.tmp = tempfile.TemporaryDirectory(prefix="dasteam-mac-keepawake-")
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "bare").mkdir()
        env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
        env["DASTEAM_HOME"] = str(self.home)
        env["DASTEAM_ALLOW_UNSAFE_FS"] = "1"
        env["XDG_CONFIG_HOME"] = str(Path(self.tmp.name) / "xdg")
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))

    def _run(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            rc = run_cli(list(argv))
        return rc, out.getvalue()

    def _write_worker_config(self, *, keep_awake: bool = True) -> None:
        (self.home / "config.toml").write_text(
            "[queues.q.worker]\n"
            f'checkouts = "{self.home}/checkouts"\nname = "macproof"\n'
            "[machine]\n"
            f'remote = "{self.home}/bare"\n'
            f"keep_awake = {str(keep_awake).lower()}\n"
            "[web]\nenabled = false\n",
            encoding="utf-8",
        )
        load_config(home=self.home, allow_unsafe_fs=True)

    def test_worker_holds_pmset_assertion_and_releases_on_stop(self) -> None:
        self._write_worker_config(keep_awake=True)
        rc, out = self._run("up", "worker")
        self.assertEqual(rc, 0, out)
        self.addCleanup(self._run, "down", "worker")
        pid = int(out.split("pid ")[1].split(";")[0])

        needle = f"Created for PID: {pid}."
        last = ""

        def has_assertion() -> bool:
            nonlocal last
            last = _pmset_assertions()
            return needle in last and "caffeinate" in last

        self.assertTrue(_wait_until(has_assertion), f"{needle!r} not in pmset output:\n{last}")

        rc_st, st_out = self._run("status", "worker")
        self.assertEqual(rc_st, 0, st_out)
        self.assertIn("keep-awake (pid ", st_out)

        rc_dn, dn_out = self._run("down", "worker")
        self.assertEqual(rc_dn, 0, dn_out)
        self.assertTrue(_wait_until(lambda: needle not in _pmset_assertions()),
                        f"{needle!r} lingered after worker stop:\n{_pmset_assertions()}")

    def test_worker_respects_keep_awake_false(self) -> None:
        self._write_worker_config(keep_awake=False)
        rc, out = self._run("up", "worker")
        self.assertEqual(rc, 0, out)
        self.addCleanup(self._run, "down", "worker")
        pid = int(out.split("pid ")[1].split(";")[0])
        time.sleep(0.5)
        assertions = _pmset_assertions()
        self.assertNotIn(f"Created for PID: {pid}.", assertions)
        rc_st, st_out = self._run("status", "worker")
        self.assertEqual(rc_st, 0, st_out)
        self.assertNotIn("keep-awake", st_out)

    def test_serve_holds_pmset_assertion_and_releases_on_stop(self) -> None:
        self._write_worker_config(keep_awake=True)
        rc, out = self._run("up", "serve")
        self.assertEqual(rc, 0, out)
        self.addCleanup(self._run, "down", "serve")
        pid = int(out.split("pid ")[1].split(";")[0])

        needle = f"Created for PID: {pid}."
        last = ""

        def has_assertion() -> bool:
            nonlocal last
            last = _pmset_assertions()
            return needle in last and "caffeinate" in last

        self.assertTrue(_wait_until(has_assertion), f"{needle!r} not in pmset output:\n{last}")

        rc_st, st_out = self._run("status", "serve")
        self.assertEqual(rc_st, 0, st_out)
        self.assertIn("keep-awake (pid ", st_out)

        rc_dn, dn_out = self._run("down", "serve")
        self.assertEqual(rc_dn, 0, dn_out)
        self.assertTrue(_wait_until(lambda: needle not in _pmset_assertions()),
                        f"{needle!r} lingered after serve stop:\n{_pmset_assertions()}")


if __name__ == "__main__":
    unittest.main()
