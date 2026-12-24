# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""No machine of a cluster reads another's disk (docs/scheduling.md, "Archive transfer"): no network-filesystem helper
is left in dasteam, nor the mirror of network directories (`dasteam mirror`), the writable trees
made from it (`dasteam tree sync`), the NFS sampling or the translation of mounted paths
(`path_maps`)."""

from __future__ import annotations

import contextlib
import io
import re
import unittest
from pathlib import Path

from dasteam.cli import run_cli

SRC = Path(__file__).resolve().parents[1] / "src" / "dasteam"
GONE = re.compile(r"is_network_fs|NfsSampler|mountstats|nfs_meta|queue\.mirror|from \. import [^\n]*\bmirror\b|"
                  r"MirrorStore|ensure_tree|path_maps|DASTEAM_MIRROR_ROOT|mirror_root|platform\.fstype|platform import fstype")


class TestNoMount(unittest.TestCase):
    def test_no_network_filesystem_helper_is_left(self) -> None:
        hits = [f"{p.relative_to(SRC)}:{n}: {line.strip()}" for p in sorted(SRC.rglob("*.py"))
                for n, line in enumerate(p.read_text().splitlines(), 1) if GONE.search(line)]
        self.assertEqual(hits, [])
        self.assertFalse((SRC / "queue" / "mirror.py").exists())
        self.assertFalse((SRC / "platform" / "fstype.py").exists())

    def test_the_mirror_and_tree_sync_commands_are_gone(self) -> None:
        # (`--gc` and `sync` without a store: before, each named its missing `--root` and returned.)
        for argv in (["mirror", "--gc"], ["tree", "sync", "/w", "/d"]):
            err = io.StringIO()
            with contextlib.redirect_stderr(err), self.assertRaises(SystemExit) as got:
                run_cli(argv)
            self.assertNotEqual(got.exception.code, 0, argv)
            self.assertIn("invalid choice", err.getvalue(), argv)


if __name__ == "__main__":
    unittest.main()
