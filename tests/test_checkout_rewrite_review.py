# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Review controls for the worker's path rewrite into a checkout (#2416, written for host trees): a
run placed in a checkout must never keep a path into the home workspace, since a build there would
then read or write the workspace that the home build is building. Either every such path is mapped
or the rewrite refuses (and the instance falls back to the home build)."""

from __future__ import annotations

import os
import re
import tempfile
import unittest
from pathlib import Path

from dasteam.queue.rewrite import RewriteError, rewrite_run_spec

TREE = "/checkouts/.checkouts/co-1"


def _residue(spec: dict, workspace: str) -> list[str]:
    """Every value of `spec` that still names a path in `workspace` (followed by the end, `/` or a
    non-path character), whatever precedes it."""
    pat = re.compile(re.escape(workspace) + r"(?=$|/|[^A-Za-z0-9._-])")
    vals = [str(spec.get("cwd") or "")] + [str(v) for v in (spec.get("env") or {}).values()]
    cmd = spec.get("cmd")
    vals += [cmd] if isinstance(cmd, str) else [str(c) for c in cmd or []]
    return [v for v in vals if pat.search(v)]


def _mapped_or_refused(test: unittest.TestCase, spec: dict, workspace: str, *forms: str) -> None:
    try:
        out = rewrite_run_spec(spec, workspace, TREE)
    except (RewriteError, ValueError):
        return  # refused: the instance fails and its tasks use the home build
    for form in forms or (workspace,):
        test.assertEqual(_residue(out, form), [], f"unmapped path into the workspace {form}")


class TestRewriteLeavesNoHomePath(unittest.TestCase):
    def test_paths_after_other_characters_are_mapped_or_refused(self) -> None:
        # `-I<dir>`, a shell default `${X:-<dir>}` and a response file `@<file>`: the workspace
        # follows a character that is not in the delimiter set.
        for cmd in (["cc", "-I/w/ws/include"], "echo ${VEREX_ROOT:-/w/ws}/x", ["tool", "@/w/ws/args.rsp"]):
            with self.subTest(cmd=cmd):
                _mapped_or_refused(self, {"cwd": "/w/ws", "cmd": cmd}, "/w/ws")

    def test_the_real_path_of_a_symlinked_workspace_is_mapped_or_refused(self) -> None:
        # The commit is of the workspace's real path (`source.snapshot`), and producers such as
        # Verex's queue-gen embed the resolved root in their commands.
        with tempfile.TemporaryDirectory() as d:
            real = Path(d) / "real"
            real.mkdir()
            link = Path(d) / "link"
            link.symlink_to(real)
            spec = {"cwd": str(link), "env": {"VEREX_ROOT": str(real)},
                    "cmd": ["sh", "-c", f"export VEREX_ROOT={real} && lake build"]}
            _mapped_or_refused(self, spec, str(link), str(link), os.path.realpath(real))

    def test_a_path_leaving_the_workspace_is_not_moved_into_the_job_directory(self) -> None:
        # `/w/ws/../other` names `/w/other`, outside the workspace; mapped textually it becomes
        # `<tree>/../other`, a sibling of the tree in the job's directory.
        try:
            out = rewrite_run_spec({"cwd": "/w/ws", "cmd": ["ls", "/w/ws/../other"]}, "/w/ws", TREE)
        except (RewriteError, ValueError):
            return
        self.assertEqual(os.path.normpath(out["cmd"][1]), "/w/other")


if __name__ == "__main__":
    unittest.main()
