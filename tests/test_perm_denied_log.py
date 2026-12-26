# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The state of the files a Lake `permission denied (error code: 13)` names (bug 8384): the tree
is cleaned after the failure, so the runner records `lstat` of each file and of its directory in
the attempt's log (`dasteam: perm_denied`), its receipt and the `end` event (`perm_denied`)."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue import runner
from test_plan_estimates import Harness, FakeWorker, X_RECEIPT, x_shard

os.environ["DASTEAM_CGROUP"] = "off"  # tests never touch host cgroups

# Prints what Lake printed (docs/queue.md), the paths from argv, then ends with exit argv[1].
LAKE = (
    "import sys\n"
    "print('trace: could not hard link artifact, copying from cache instead; error: already exists (error code: 17, file already exists)')\n"
    "print('  file: /elsewhere/cache.ilean')\n"
    "for p in sys.argv[2:]:\n"
    "    print('error: permission denied (error code: 13)')\n"
    "    print('  file: ' + p)\n"
    "sys.exit(int(sys.argv[1]))\n"
)


def run_lake_like(root: Path, exit_code: int, paths: list[str]) -> tuple[dict[str, Any], str]:
    """The runner on a command that prints Lake's failure naming `paths`: its receipt and log."""
    spec = {"token": "t", "claim_path": str(root / "claim"), "receipt_path": str(root / "receipt"),
            "log_path": str(root / "log"), "cmd": [sys.executable, "-c", LAKE, str(exit_code), *paths],
            "cwd": str(root), "cores": 1, "unit": {}, "env": {}}
    token = root / "token"
    token.write_text(json.dumps(spec), encoding="utf-8")
    runner.run_attempt(token)
    return json.loads((root / "receipt").read_text(encoding="utf-8")), (root / "log").read_text(encoding="utf-8")


class TestPermDeniedRecorded(unittest.TestCase):
    def test_a_read_only_file_with_two_links_and_a_missing_path_are_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            tree = root / "tree"
            tree.mkdir()
            artifact = root / "artifact.ilean"
            artifact.write_text("x" * 18, encoding="utf-8")
            artifact.chmod(0o444)
            target = tree / "Checking.ilean"
            os.link(artifact, target)  # the tree's file is a second link to the cache's 0444 artifact
            missing = tree / "Gone.ilean"
            receipt, log = run_lake_like(root, 1, [str(target), str(missing)])
            st = os.lstat(target)
            self.assertEqual(receipt["perm_denied"], [
                {"path": str(target), "mode": "0444", "nlink": 2, "ino": st.st_ino, "uid": st.st_uid,
                 "mtime": int(st.st_mtime), "size": 18, "symlink": False,
                 "parent": {"path": str(tree), **runner._lstat_record(str(tree))}},
                {"path": str(missing), "absent": True,
                 "parent": {"path": str(tree), **runner._lstat_record(str(tree))}},
            ])
            self.assertEqual(receipt["perm_denied"][0]["parent"]["symlink"], False)
            lines = [ln for ln in log.splitlines() if ln.startswith("dasteam: perm_denied ")]
            self.assertEqual(len(lines), 2)  # the cache path of the 'could not hard link' line is not one
            self.assertIn(f"dasteam: perm_denied {target} mode=0444 nlink=2 ino={st.st_ino} uid={st.st_uid} "
                          f"mtime={int(st.st_mtime)} size=18 symlink=no; directory {tree} mode=", lines[0])
            self.assertIn(f"dasteam: perm_denied {missing} absent; directory {tree} mode=", lines[1])
            self.assertNotIn("/elsewhere/cache.ilean", "".join(lines))

    def test_a_log_without_the_error_records_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            receipt, log = run_lake_like(root, 1, [])
            self.assertNotIn("perm_denied", receipt)
            self.assertNotIn("dasteam: perm_denied", log)

    def test_a_command_that_succeeded_records_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            some = root / "f"
            some.write_text("x", encoding="utf-8")
            receipt, log = run_lake_like(root, 0, [str(some)])
            self.assertNotIn("perm_denied", receipt)
            self.assertNotIn("dasteam: perm_denied", log)

    def test_a_symlink_a_root_a_relative_path_and_a_nul_do_not_raise(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            real = root / "real"
            real.write_text("x", encoding="utf-8")
            link = root / "link"
            link.symlink_to(real)
            dangling = root / "dangling"
            dangling.symlink_to(root / "nowhere")
            below_a_file = real / "below"
            receipt, log = run_lake_like(root, 1, [str(link), str(dangling), "/", "relative.olean", str(below_a_file)])
            by_path = {e["path"]: e for e in receipt["perm_denied"]}
            self.assertIs(by_path[str(link)]["symlink"], True)  # the link itself, not what it points to
            self.assertIs(by_path[str(dangling)]["symlink"], True)
            self.assertEqual(by_path["/"]["parent"]["path"], "/")
            self.assertNotIn("error", by_path["/"])
            self.assertEqual(by_path["relative.olean"]["error"], "not an absolute path")
            self.assertEqual(by_path[str(below_a_file)]["absent"], True)  # ENOTDIR
            self.assertEqual(len([ln for ln in log.splitlines() if ln.startswith("dasteam: perm_denied ")]), 5)
        self.assertEqual(runner._lstat_record("/a\0b"), {"error": "not an absolute path"})

    def test_an_unreadable_directory_is_reported_not_raised(self) -> None:
        with mock.patch.object(runner.os, "lstat", side_effect=PermissionError(13, "Permission denied")):
            self.assertEqual(runner._lstat_record("/x/y"), {"error": "Permission denied"})

    def test_more_than_eight_paths_are_cut_at_eight(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            paths = [str(root / f"m{i}.olean") for i in range(12)]
            receipt, log = run_lake_like(root, 1, paths + [paths[0]])  # a repeat is one path
            self.assertEqual([e["path"] for e in receipt["perm_denied"]], paths[:8])
            self.assertEqual(len([ln for ln in log.splitlines() if ln.startswith("dasteam: perm_denied ")]), 8)

    def test_a_path_the_error_does_not_follow_is_not_taken(self) -> None:
        text = "info: stderr:\npermission denied (error code: 13)\n  file: /a/b\nerror: build failed\n  file: /not/this\n"
        self.assertEqual(runner.perm_denied_paths(text), ["/a/b"])
        self.assertEqual(runner.perm_denied_paths("  file: /a/b\nerror: x\n"), [])


class TestPermDeniedInTheEndEvent(unittest.TestCase):
    def _end(self, receipt: dict[str, Any]) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as td:
            h = Harness(Path(td), QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5))
            h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: (1, receipt))
            try:
                h.workers["w1"].tick()
                h.submit("j-x", [x_shard("X0")])
                for _ in range(5):
                    h.tick()
                [end] = [e for e in h.events() if e["ev"] == "end" and e["shard"] == "X0"]
                return end
            finally:
                h.close()

    def test_the_receipt_field_reaches_the_end_event_cut_at_eight(self) -> None:
        entries = [{"path": f"/t/{i}", "absent": True, "parent": {"path": "/t", "mode": "0755"}} for i in range(10)]
        end = self._end({**X_RECEIPT, "perm_denied": entries})
        self.assertEqual(end["perm_denied"], entries[:8])

    def test_no_field_without_the_error_and_a_malformed_one_is_dropped(self) -> None:
        self.assertNotIn("perm_denied", self._end(X_RECEIPT))
        self.assertNotIn("perm_denied", self._end({**X_RECEIPT, "perm_denied": "oops"}))
        self.assertNotIn("perm_denied", self._end({**X_RECEIPT, "perm_denied": []}))


if __name__ == "__main__":
    unittest.main()
