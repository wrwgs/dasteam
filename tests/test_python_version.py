# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""An interpreter older than the project's minimum (pyproject: Python 3.11; macOS's
/usr/bin/python3 is 3.9) is refused by every launcher with one line, before any import fails."""

from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path

BIN = Path(__file__).resolve().parents[1] / "bin"
# The launcher run as by an interpreter that reports itself as 3.9.
AS_OLD = "import runpy, sys; sys.version_info = (3, 9, 6, 'final', 0); sys.argv = sys.argv[1:]; runpy.run_path(sys.argv[0], run_name='__main__')"


class TestOldPython(unittest.TestCase):
    def test_every_launcher_refuses_an_old_interpreter_with_one_line(self) -> None:
        for name in ("dasteam", "msg", "queue", "dasteam-archive-send"):
            with self.subTest(launcher=name):
                res = subprocess.run([sys.executable, "-c", AS_OLD, str(BIN / name), "--help"],
                                     capture_output=True, text=True, timeout=60)
                self.assertEqual(res.returncode, 1, res.stderr)
                self.assertEqual(res.stdout, "")
                self.assertEqual(res.stderr, f"dasteam needs Python 3.11 or later; {sys.executable} is Python 3.9: "
                                             "put a newer python3 first on PATH\n")

    def test_a_current_interpreter_runs_them(self) -> None:
        res = subprocess.run([sys.executable, str(BIN / "msg"), "--help"], capture_output=True, text=True, timeout=60)
        self.assertEqual(res.returncode, 0, res.stderr)


if __name__ == "__main__":
    unittest.main()
