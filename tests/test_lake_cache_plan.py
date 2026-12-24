# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Read-only Lake cache plan controls. Fixtures are synthetic and nothing is applied."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.scratch import cache as scratch_cache
from dasteam.config import load_config
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import host_name


HEX = "0123456789abcdef"


class TestLakeCachePlan(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.base = Path(os.path.realpath(self._td.name))  # the plan follows no link; macOS: /var
        self.cache = self.base / "lake-cache"
        (self.cache / "artifacts").mkdir(parents=True)
        (self.cache / "outputs" / "pkg").mkdir(parents=True)
        self.home = self.base / "home"
        self.home.mkdir()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], status="planning")
        self.now = time.time() + 10 * 86400

    def tearDown(self) -> None:
        self.store.close()
        self._td.cleanup()

    def artifact(self, name: str, *, age_days: float = 3, size: int = 100,
                 linked: bool = False) -> Path:
        path = self.cache / "artifacts" / name
        path.write_bytes(b"x" * size)
        old = self.now - age_days * 86400
        os.utime(path, (old, old))
        if linked:
            os.link(path, self.base / ("link-" + name))
        return path

    def plan(self, **kwargs: object) -> dict:
        kwargs.setdefault("now", self.now)
        return scratch_cache.make_plan(self.cache, **kwargs)

    def test_age_uses_both_mtime_and_ctime(self) -> None:
        self.artifact(HEX + ".olean", age_days=3)
        self.artifact("fedcba9876543210.olean", age_days=0)
        plan = self.plan()
        self.assertEqual([i["name"] for i in plan["items"]], [HEX + ".olean"])
        self.assertEqual(plan["excluded"][0]["name"], "fedcba9876543210.olean")
        self.assertIn("younger than", plan["excluded"][0]["reason"])
        self.assertEqual(plan["totals"]["planned"], 1)

        # An old backdated mtime cannot hide a ctime which is still inside the grace period.
        plan = scratch_cache.make_plan(self.cache, now=time.time() + 3600)
        self.assertEqual(plan["items"], [])
        self.assertEqual(plan["totals"]["planned_allocated_bytes"], 0)
        self.assertTrue(all("younger than" in e["reason"] for e in plan["excluded"]))

    def test_only_link_one_direct_regular_lake_artifacts_are_eligible(self) -> None:
        eligible = self.artifact(HEX + ".olean")
        self.artifact("fedcba9876543210.olean", linked=True)
        self.artifact("not-a-lake-name.olean")
        os.symlink(eligible, self.cache / "artifacts" / "aaaaaaaaaaaaaaaa.olean")
        (self.cache / "artifacts" / "bbbbbbbbbbbbbbbb.olean").mkdir()
        nested = self.cache / "artifacts" / "nested"
        nested.mkdir()
        (nested / (HEX + ".c")).write_bytes(b"nested")
        mapping = self.cache / "outputs" / "pkg" / "map.json"
        mapping.write_text("{}")

        plan = self.plan()
        self.assertEqual([i["name"] for i in plan["items"]], [HEX + ".olean"])
        reasons = {e["name"]: e["reason"] for e in plan["excluded"]}
        self.assertIn("link count 2", reasons["fedcba9876543210.olean"])
        self.assertIn("not a Lake artifact name", reasons["not-a-lake-name.olean"])
        self.assertIn("not a regular file", reasons["aaaaaaaaaaaaaaaa.olean"])
        self.assertIn("not a regular file", reasons["bbbbbbbbbbbbbbbb.olean"])
        self.assertIn("not a regular file", reasons["nested"])
        self.assertNotIn(HEX + ".c", reasons)  # no nested traversal
        self.assertEqual(mapping.read_text(), "{}")
        self.assertTrue(eligible.exists())

    def test_limit_selects_oldest_first_and_totals_are_exact(self) -> None:
        paths = [self.artifact(f"{n:016x}.olean", age_days=age, size=100 + n)
                 for n, age in enumerate((3, 5, 4))]
        plan = self.plan(limit=2)
        self.assertEqual([i["name"] for i in plan["items"]],
                         [f"{1:016x}.olean", f"{2:016x}.olean"])
        self.assertIn("plan limit 2", plan["excluded"][0]["reason"])
        expected_size = sum(p.stat().st_size for p in paths[1:])
        expected_allocated = sum(p.stat().st_blocks * 512 for p in paths[1:])
        self.assertEqual(plan["totals"]["planned_apparent_bytes"], expected_size)
        self.assertEqual(plan["totals"]["planned_allocated_bytes"], expected_allocated)
        self.assertEqual(plan["totals"]["eligible"], 3)
        self.assertEqual(plan["totals"]["planned"], 2)

    def test_repeated_dry_run_is_idempotent_and_zero_eligible_is_not_a_limit_bypass(self) -> None:
        self.artifact(HEX + ".olean", age_days=0)
        first = self.plan(limit=1)
        second = self.plan(limit=1)
        self.assertEqual(first, second)
        self.assertEqual(first["totals"]["planned"], 0)
        self.assertEqual(first["totals"]["planned_apparent_bytes"], 0)
        self.assertEqual(first["totals"]["planned_allocated_bytes"], 0)
        self.assertEqual(len(list((self.cache / "artifacts").iterdir())), 1)

    def test_cli_writes_a_per_host_reviewable_plan_without_applying_it(self) -> None:
        path = self.artifact(HEX + ".olean", size=777)
        out = self.base / "plan.json"
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr), \
                mock.patch.object(scratch_cache.time, "time", return_value=self.now):
            rc = msg_cli(["--home", str(self.home), "scratch", "plan", "--cache", str(self.cache),
                          "--as", "Priam", "--out", str(out)])
        self.assertEqual(rc, 0, stderr.getvalue())
        payload = json.loads(out.read_text())
        self.assertEqual(payload["kind"], "lake-cache-plan")
        self.assertEqual(payload["version"], 1)
        self.assertEqual(payload["host"], host_name().split(".", 1)[0])
        self.assertEqual(payload["caller"], "Priam")
        self.assertEqual(payload["totals"]["planned_apparent_bytes"], 777)
        self.assertIn("dry run", stdout.getvalue())
        self.assertIn("allocated", stdout.getvalue())
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr):
            refused = msg_cli(["--home", str(self.home), "scratch", "apply", str(out), "--as", "Priam"])
        self.assertEqual(refused, 64)
        self.assertIn("not a tier-1 scratch plan", stderr.getvalue())
        self.assertTrue(path.exists())
        self.assertIs(payload["apply"], None)

    def test_symlinked_cache_or_artifacts_directory_is_refused(self) -> None:
        real = self.base / "elsewhere"
        (real / "artifacts").mkdir(parents=True)
        linked = self.base / "linked-cache"
        os.symlink(real, linked)
        with self.assertRaises(ValueError):
            scratch_cache.make_plan(linked, now=self.now)
        (self.cache / "artifacts").rmdir()
        os.symlink(real / "artifacts", self.cache / "artifacts")
        with self.assertRaises(ValueError):
            scratch_cache.make_plan(self.cache, now=self.now)

    def test_invalid_age_and_limit_are_refused(self) -> None:
        for age in (-1, float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                self.plan(min_age_s=age)
        for limit in (0, -1):
            with self.assertRaises(ValueError):
                self.plan(limit=limit)


if __name__ == "__main__":
    unittest.main()
