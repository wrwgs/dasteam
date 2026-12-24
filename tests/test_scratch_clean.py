# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Synthetic tier-1 plan/apply controls. Only temporary trees are ever removed."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.scratch import clean as scratch_clean, report as scratch_report
from dasteam.config import load_config
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore


def _write(path: Path, size: int = 8192) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    return path


class _ScratchCleanBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.home, self.root = self.base / "dasteam", self.base / "scratch"
        self.home.mkdir()
        self.root.mkdir()
        self._env = mock.patch.dict(os.environ, {"DASTEAM_HOME": str(self.home)}, clear=False)
        self._env.start()
        self.configure()
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], status="coding")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="coding")
        self.store.join_session(session_id="a", agent="Andromache", topics=["t"], status="coding")
        self.plan_no = 0

    def configure(self, *, answerer: bool = True) -> None:
        self.home.joinpath("config.toml").write_text(
            f'[scratch]\nroot = "{self.root}"\n' + ('answerer = "Heimdall"\n' if answerer else ""),
            encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)

    def tearDown(self) -> None:
        self.store.close()
        self._env.stop()
        self.tmp.cleanup()

    def msg(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def lake(self, tree: str, name: str = ".lake") -> Path:
        _write(self.root / tree / "lakefile.toml", 0)
        return _write(self.root / tree / name / "build" / "a.olean").parent.parent

    def refresh(self) -> None:
        scratch_report.refresh(self.cfg)

    def plan(self, caller: str = "Priam", *, owner: str | None = None, age: str = "0s",
             fresh: bool = True) -> dict:
        if fresh:
            self.refresh()
        self.plan_no += 1
        out = self.base / f"plan-{self.plan_no}.json"
        argv = ["scratch", "plan", "--tier", "1", "--as", caller, "--min-age", age, "--out", str(out)]
        if owner:
            argv += ["--owner", owner]
        rc, _stdout, stderr = self.msg(*argv)
        self.assertEqual(rc, 0, stderr)
        return json.loads(out.read_text())

    def apply(self, plan: dict, caller: str = "Priam") -> list[dict]:
        self.plan_no += 1
        path = self.base / f"apply-{self.plan_no}.json"
        path.write_text(json.dumps(plan))
        before = self.home / "logs" / "scratch-clean.jsonl"
        old = before.read_text().splitlines() if before.exists() else []
        rc, _stdout, stderr = self.msg("scratch", "apply", str(path), "--as", caller)
        self.assertEqual(rc, 0, stderr)
        lines = before.read_text().splitlines()
        return [json.loads(line) for line in lines[len(old):]]

    def end_andromache(self) -> None:
        rc, _out, err = self.msg("retire", "--as", "Andromache", "--keep-all", "done")
        self.assertEqual(rc, 0, err)


class TestScratchCleanRefusal(_ScratchCleanBase):
    def test_without_a_process_list_plan_apply_and_report_refuse(self) -> None:
        """macOS has no /proc: what uses a tree cannot be seen, so nothing is planned or removed."""
        lake = self.lake("Priam-build")
        snap = scratch_report.refresh(self.cfg)
        rows = scratch_report.rows(snap, self.cfg, self.store.agent_states(), {})
        plan = scratch_clean.make_plan(self.cfg, rows, "Priam", tier=1, min_age_s=0)
        self.assertEqual([i["tree"] for i in plan["items"]], ["Priam-build"])
        path = self.base / "apply.json"
        path.write_text(json.dumps(plan))
        real_listdir = os.listdir

        def no_proc(path: Any = ".") -> list[str]:  # as on macOS: there is no /proc to list
            if str(path) == "/proc":
                raise FileNotFoundError(2, "No such file or directory", "/proc")
            return real_listdir(path)

        refusal = "cannot list this host's processes in /proc (No such file or directory)"
        cm = mock.patch("os.listdir", no_proc) if scratch_report.processes_visible() else contextlib.nullcontext()
        with cm:
            self.assertFalse(scratch_report.processes_visible())
            for argv in (["scratch", "plan", "--tier", "1", "--as", "Priam", "--min-age", "0s",
                          "--out", str(self.base / "p.json")],
                         ["scratch", "apply", str(path), "--as", "Priam"],
                         ["scratch", "report"]):
                rc, _out, err = self.msg(*argv)
                self.assertEqual(rc, 64, argv)
                self.assertIn(refusal, err)
                self.assertIn("scratch cleanup refuses where it cannot see what uses a tree", err)
        self.assertTrue(lake.exists())
        self.assertFalse((self.base / "p.json").exists())


@unittest.skipUnless(
    scratch_report.processes_visible(),
    "dasteam scratch plan/apply refuse where /proc processes cannot be listed",
)
class TestLinuxScratchClean(_ScratchCleanBase):
    def test_plan_uses_rules_and_apply_twice_is_idempotent(self) -> None:
        lake = self.lake("Priam-build")
        tagged = _write(self.root / "Priam-build" / "cache" / "CACHEDIR.TAG", 0).parent
        (tagged / "CACHEDIR.TAG").write_bytes(scratch_report.CACHEDIR_SIGNATURE + b"\n")
        _write(tagged / "artifact")
        source = _write(self.root / "Priam-build" / "target" / "source.txt")
        plan = self.plan(owner="Priam")
        self.assertEqual({(i["tree"], i["path"]) for i in plan["items"]},
                         {("Priam-build", ".lake"), ("Priam-build", "cache")})
        self.assertTrue(all({"device", "inode", "rule", "plan_time", "bytes", "frees"} <= set(i)
                            for i in plan["items"]))
        first = self.apply(plan)
        self.assertEqual([r["status"] for r in first], ["removed", "removed"])
        self.assertFalse(lake.exists())
        self.assertFalse(tagged.exists())
        self.assertTrue(source.exists())
        second = self.apply(plan)
        self.assertEqual([r["status"] for r in second], ["skipped", "skipped"])
        self.assertTrue(all(r["reason"] == "already absent" for r in second))

    def test_live_guards_skip_replacement_age_rule_symlink_in_use_and_open_file(self) -> None:
        trees = ["Priam-replaced", "Priam-age", "Priam-rule", "Priam-symlink", "Priam-inuse", "Priam-open"]
        paths = {tree.removeprefix("Priam-"): self.lake(tree) for tree in trees}
        plan = self.plan(owner="Priam")
        by_tree = {i["tree"]: i for i in plan["items"]}

        old = paths["replaced"].with_name("old")
        paths["replaced"].rename(old)
        _write(paths["replaced"] / "new")

        new = _write(paths["age"] / "new")
        future = time.time() + 3600
        os.utime(new, (future, future))

        (self.root / "Priam-rule" / "lakefile.toml").unlink()

        target = paths["symlink"].with_name("target")
        paths["symlink"].rename(target)
        os.symlink(target, paths["symlink"])

        proc = subprocess.Popen(["sleep", "60"], cwd=self.root / "Priam-inuse")
        try:
            with (paths["open"] / "build" / "a.olean").open("rb"):
                results = self.apply(plan)
        finally:
            proc.kill()
            proc.wait()
        reasons = {r["tree"]: r["reason"] for r in results}
        self.assertIn("device/inode changed", reasons["Priam-replaced"])
        self.assertIn("minimum age", reasons["Priam-age"])
        self.assertIn("no longer matched", reasons["Priam-rule"])
        self.assertIn("symlink", reasons["Priam-symlink"])
        self.assertIn("tree is in use", reasons["Priam-inuse"])
        self.assertIn("open", reasons["Priam-open"])
        self.assertTrue((target / "build" / "a.olean").exists())
        self.assertTrue(paths["symlink"].is_symlink())
        self.assertTrue(all(r["status"] == "skipped" for r in results))
        self.assertEqual(set(by_tree), set(reasons))

    def test_only_owner_or_configured_answerer_plans_and_other_teams_stay_listed(self) -> None:
        self.lake("Priam-own")
        self.lake("Hector-active")
        self.lake("Andromache-old")
        self.end_andromache()
        answerer = self.plan("Heimdall")
        self.assertEqual([i["tree"] for i in answerer["items"]], ["Andromache-old"])
        excluded = {e["tree"]: e["reason"] for e in answerer["excluded"]}
        self.assertIn("Hector-active", excluded)
        self.assertIn("Priam-own", excluded)
        owner = self.plan("Priam", fresh=False)
        self.assertEqual([i["tree"] for i in owner["items"]], ["Priam-own"])

        self.configure(answerer=False)
        refused = self.plan("Heimdall", owner="Andromache", fresh=False)
        self.assertEqual(refused["items"], [])
        self.assertIn("[scratch] answerer", refused["excluded"][0]["reason"])
        forged = {"version": 1, "tier": 1, "root": str(self.root), "caller": "Heimdall", "min_age_s": 0,
                  "items": [next(i for i in answerer["items"] if i["tree"] == "Andromache-old")]}
        [result] = self.apply(forged, "Heimdall")
        self.assertEqual(result["status"], "skipped")
        self.assertIn("[scratch] answerer", result["reason"])

    def test_default_age_does_not_plan_a_new_directory(self) -> None:
        self.lake("Priam-young")
        plan = self.plan(owner="Priam", age="24h")
        self.assertEqual(plan["items"], [])
        self.assertIn("younger than the minimum age", plan["excluded"][0]["reason"])

    def test_apply_requires_the_plan_writer_and_never_follows_an_inner_symlink(self) -> None:
        build = self.lake("Priam-inner-link")
        outside = _write(self.base / "outside" / "keep")
        os.symlink(outside.parent, build / "link")
        plan = self.plan(owner="Priam")
        self.plan_no += 1
        path = self.base / f"wrong-caller-{self.plan_no}.json"
        path.write_text(json.dumps(plan))
        rc, _out, err = self.msg("scratch", "apply", str(path), "--as", "Hector")
        self.assertEqual(rc, 64)
        self.assertIn("not Hector", err)
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "removed")
        self.assertTrue(outside.exists())

    def assert_dependent_blocks(self, tree: str, add: Any, remove: Any, dependent: str) -> None:
        add()
        blocked = self.plan(owner="Priam", age="24h")
        self.assertEqual(blocked["items"], [])
        self.assertIn(dependent, blocked["excluded"][0]["reason"])
        self.assertGreater(blocked["dependent_scan"]["entries"], 0)
        self.assertEqual(blocked["dependent_scan"]["source"], "snapshot")

        remove()
        planned = self.plan(owner="Priam")
        self.assertEqual([(i["tree"], i["path"]) for i in planned["items"]], [(tree, ".lake")])
        add()
        [result] = self.apply(planned)
        self.assertEqual(result["status"], "skipped")
        self.assertIn(dependent, result["reason"])
        self.assertGreater(result["dependent_scan_entries"], 0)
        self.assertTrue((self.root / tree / ".lake" / "build" / "a.olean").exists())

    def test_cross_tree_symlink_blocks_plan_and_live_apply(self) -> None:
        build = self.lake("Priam-target")
        _write(self.root / "Hector-dependent" / "keep")
        link = self.root / "Hector-dependent" / "build-link"
        self.assert_dependent_blocks(
            "Priam-target", lambda: os.symlink(build, link), link.unlink,
            "dependent Hector-dependent/build-link")

    def test_alternates_blocks_plan_and_live_apply(self) -> None:
        build = self.lake("Priam-target")
        alternates = _write(self.root / "Hector-dependent" / ".git" / "objects" / "info" / "alternates", 0)
        self.assert_dependent_blocks(
            "Priam-target", lambda: alternates.write_text(str(build / "objects") + "\n"), lambda: alternates.write_text(""),
            "dependent Hector-dependent/.git/objects/info/alternates")

    def test_same_tree_symlink_outside_build_blocks_plan_and_live_apply(self) -> None:
        build = self.lake("Priam-target")
        link = self.root / "Priam-target" / "build-link"
        self.assert_dependent_blocks(
            "Priam-target", lambda: os.symlink(build, link), link.unlink,
            "dependent Priam-target/build-link")

    def test_unrelated_symlink_does_not_block_and_scan_is_counted(self) -> None:
        build = self.lake("Priam-target")
        other = self.lake("Priam-other")
        outside = _write(self.root / "Hector-dependent" / "outside")
        os.symlink(outside, self.root / "Hector-dependent" / "unrelated-link")
        plan = self.plan(owner="Priam")
        self.assertEqual(plan["dependent_scan"]["source"], "snapshot")
        self.assertGreater(plan["dependent_scan"]["entries"], 0)
        with mock.patch.object(scratch_clean, "live_dependents", wraps=scratch_clean.live_dependents) as scan:
            results = self.apply(plan)
        self.assertEqual(scan.call_count, 1)
        self.assertEqual([r["status"] for r in results], ["removed", "removed"])
        self.assertTrue(all(r["dependent_scan_entries"] > 0 for r in results))
        self.assertFalse(build.exists())
        self.assertFalse(other.exists())
        self.assertTrue(outside.exists())

    def test_device_change_is_a_skip_and_an_escaping_plan_path_is_invalid(self) -> None:
        build = self.lake("Priam-device")
        mounted = build / "mounted"
        _write(mounted / "keep")
        fd = os.open(build, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        real_stat = os.stat

        def changed(name, *args, **kwargs):
            st = real_stat(name, *args, **kwargs)
            if name == "mounted" and kwargs.get("dir_fd") == fd:
                values = list(st)
                values[2] = st.st_dev + 1
                return os.stat_result(values)
            return st

        try:
            with mock.patch.object(scratch_clean.os, "stat", side_effect=changed):
                with self.assertRaisesRegex(scratch_clean.GuardSkip, "another device"):
                    scratch_clean._empty_open_dir(fd, build.stat().st_dev)
        finally:
            os.close(fd)
        self.assertTrue((mounted / "keep").exists())

        plan = self.plan(fresh=True)
        plan["items"][0]["path"] = "../../outside"
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "skipped")
        self.assertIn("leaves its planned tree", result["reason"])


if __name__ == "__main__":
    unittest.main()
