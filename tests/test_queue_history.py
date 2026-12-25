# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`queue history`: reports truncation in text and JSON, honors --limit 0, and rejects negative limits."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.store.db import LocalStore


class TestQueueHistory(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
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
            try:
                rc = queue_cli(["--home", str(self.home), *argv])
            except SystemExit as e:
                rc = int(e.code or 0)
        return rc, out.getvalue(), err.getvalue()

    def add_keys(self, count: int, prefix: str = "cmd") -> None:
        for i in range(count):
            self.store.record_shard_history(
                queue_name="default",
                key_exact=f"{prefix}-{i:02d}",
                key_family=prefix,
                anon_gib=0.5,
                mean_cores=1.0,
                wall_s=10.0,
                exit_code=0,
            )

    def test_default_limit_reports_truncation_in_text_and_json(self) -> None:
        self.add_keys(25)

        rc, out, err = self.q("history")
        self.assertEqual((rc, err), (0, ""))
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 21)
        self.assertIn("showing 20 of 25 entries", lines[-1])
        self.assertIn("--limit 0", lines[-1])

        rc, out, err = self.q("history", "--json")
        self.assertEqual((rc, err), (0, ""))
        data = json.loads(out)
        self.assertIsInstance(data, dict)
        self.assertEqual(data["queue"], "default")
        self.assertEqual(data["total"], 25)
        self.assertEqual(data["limit"], 20)
        self.assertTrue(data["truncated"])
        self.assertEqual(len(data["items"]), 20)

    def test_limit_zero_returns_all_without_truncation(self) -> None:
        self.add_keys(25)

        rc, out, err = self.q("history", "--limit", "0")
        self.assertEqual((rc, err), (0, ""))
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 25)
        self.assertNotIn("showing", out)

        rc, out, err = self.q("history", "--limit", "0", "--json")
        self.assertEqual((rc, err), (0, ""))
        data = json.loads(out)
        self.assertEqual((data["total"], data["limit"], data["truncated"]), (25, 0, False))
        self.assertEqual(len(data["items"]), 25)

    def test_exact_boundary_and_pattern_filter(self) -> None:
        self.add_keys(15, prefix="alpha")
        self.add_keys(5, prefix="beta")

        # 20 total at default limit 20: not truncated.
        rc, out, err = self.q("history")
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(len(out.strip().splitlines()), 20)
        self.assertNotIn("showing", out)
        data = json.loads(self.q("history", "--json")[1])
        self.assertEqual((data["total"], data["truncated"], len(data["items"])), (20, False, 20))

        # Pattern matching 5 entries at limit 3: truncated against the 5 matches, not all 20.
        rc, out, err = self.q("history", "beta", "--limit", "3")
        self.assertEqual((rc, err), (0, ""))
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 4)
        self.assertIn("showing 3 of 5 entries", lines[-1])
        data = json.loads(self.q("history", "beta", "--limit", "3", "--json")[1])
        self.assertEqual((data["total"], data["limit"], data["truncated"], len(data["items"])), (5, 3, True, 3))

        # Pattern matching 5 entries at default limit 20: not truncated.
        rc, out, err = self.q("history", "beta")
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(len(out.strip().splitlines()), 5)
        self.assertNotIn("showing", out)

    def test_negative_limit_is_refused(self) -> None:
        rc, _, err = self.q("history", "--limit", "-1")
        self.assertEqual(rc, 64)
        self.assertIn("--limit", err)


if __name__ == "__main__":
    unittest.main()
