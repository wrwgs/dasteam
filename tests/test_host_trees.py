# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What is left of host trees: the placement fields the queue ignores, the path rewrite into a
checkout (`rewrite.rewrite_run_spec`), and the schema upgrades. A worker runs no shard in a host
tree: every shard runs in a checkout of its job's commit (`test_checkouts`)."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from dasteam.platform.metrics import HostMetrics
from dasteam.queue import rewrite
from dasteam.queue.manifest import REMOTE_IGNORED, validate_manifest
from dasteam.queue.rewrite import rewrite_run_spec


def _metrics(*, cores: float = 16.0, busy_pct: float = 5.0) -> HostMetrics:
    return HostMetrics(
        cores_total=int(cores), cores_effective=cores, cpu_busy_pct=busy_pct, cpu_idle_pct=100.0 - busy_pct,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=38.0,
    )


def _chmod_writable(root: Path) -> None:
    for dp, dns, _ in os.walk(root):
        for d in dns:
            p = os.path.join(dp, d)
            if not os.path.islink(p):
                os.chmod(p, 0o755)


class TempDirCase(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(os.path.realpath(self._td.name))

    def tearDown(self) -> None:
        _chmod_writable(self.tmp)  # a test's read-only files
        self._td.cleanup()


# ------------------------------------------------------------------
# dasteam tree sync / gc
# ------------------------------------------------------------------

def _git(workspace: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(workspace), *args], stderr=subprocess.STDOUT)


def _commit_workspace(workspace: Path) -> str:
    _git(workspace, "init", "--quiet")
    _git(workspace, "add", ".")
    _git(workspace, "-c", "user.name=Queue Test", "-c", "user.email=queue@example.com",
         "-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "source")
    return _git(workspace, "rev-parse", "HEAD^{tree}").decode().strip()


class TestPathRewrite(unittest.TestCase):
    def test_workspace_prefix_is_mapped_at_path_boundaries(self) -> None:
        ws, tree = "/w/ws", "/trees/j1/ws-abc"
        spec = {
            "cwd": "/w/ws/verex-ir",
            "env": {"VEREX_ROOT": "/w/ws", "LEAN_PATH": "/w/ws/a/.lake:/w/ws2/b", "OTHER": "/w/ws.old"},
            "cmd": ["lake", "build", "--dir=/w/ws/x", "/w/wsx", "'/w/ws/q'"],
        }
        out = rewrite_run_spec(spec, ws, tree)
        self.assertEqual(out["cwd"], f"{tree}/verex-ir")
        self.assertEqual(out["env"], {"VEREX_ROOT": tree, "LEAN_PATH": f"{tree}/a/.lake:/w/ws2/b",
                                      "OTHER": "/w/ws.old"})
        self.assertEqual(out["cmd"], ["lake", "build", f"--dir={tree}/x", "/w/wsx", f"'{tree}/q'"])
        s = rewrite_run_spec({"cwd": "/w/ws", "cmd": "cd /w/ws && VEREX_ROOT=/w/ws/ make -C /w/ws2"}, ws, tree)
        self.assertEqual(s["cmd"], f"cd {tree} && VEREX_ROOT={tree}/ make -C /w/ws2")
        self.assertEqual(spec["cwd"], "/w/ws/verex-ir")  # the dispatcher's spec is left as it was
        # What the boundaries do not map is refused, also a path that merely ends in the workspace's
        # (the safe side: the run then uses the home build)
        for cmd in (["cc", "-I/w/ws/inc"], ["ls", "/v/w/ws/c"], ["ls", "/w/ws/../other"]):
            with self.subTest(cmd=cmd), self.assertRaises(rewrite.RewriteError):
                rewrite_run_spec({"cwd": "/w/ws", "cmd": cmd}, ws, tree)


# ------------------------------------------------------------------
# Manifest: the placement fields are ignored
# ------------------------------------------------------------------

class TestPlacementFields(TempDirCase):
    def test_remote_per_host_and_host_tree_get_one_line_and_are_not_kept(self) -> None:
        for field, value in (("per_host", True), ("host_tree", False), ("remote", False), ("per_host", "yes")):
            with self.subTest(field=field):
                m, warns = validate_manifest({"workspace": str(self.tmp), "shards": [
                    {"id": "b", "kind": "build", "cmd": "x", "outputs": ["out"], field: value}]},
                    base_dir=self.tmp, check_paths=False)
                self.assertEqual(warns.count(REMOTE_IGNORED), 1)
                self.assertFalse({"per_host", "host_tree", "remote"} & set(m["shards"][0]))
        _, warns = validate_manifest({"workspace": str(self.tmp), "shards": [{"id": "b", "kind": "build", "cmd": "x"}]},
                                     base_dir=self.tmp, check_paths=False)
        self.assertNotIn(REMOTE_IGNORED, warns)


# ------------------------------------------------------------------
# Schema 29 (no placement estimates) and 47 (no `jobs.host`); instance rows from before
# ------------------------------------------------------------------

if __name__ == "__main__":
    unittest.main()
