# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The configuration examples of the pages load: every ```toml block in docs/ is valid TOML and,
as a home's `config.toml`, loads through `load_config` without an error and without a note that
an older key was read in a newer one's place; its `[machine]` and `[queues.<q>.worker]` tables
use only the keys the loader reads."""

from __future__ import annotations

import dataclasses
import os
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import MachineConfig, WorkerSettings, load_config

ROOT = Path(__file__).resolve().parents[1]
MACHINE_KEYS = {f.name for f in dataclasses.fields(MachineConfig)} - {"notes"}
WORKER_KEYS = {f.name for f in dataclasses.fields(WorkerSettings)} - {"present"}


def toml_blocks() -> list[tuple[str, int, str]]:
    out = []
    for page in sorted((ROOT / "docs").glob("*.md")):
        lines = page.read_text(encoding="utf-8").splitlines()
        start = None
        for no, line in enumerate(lines, 1):
            fence = line.strip()
            if start is None and fence == "```toml":
                start = no
            elif start is not None and fence == "```":
                out.append((page.name, start, "\n".join(lines[start:no - 1]) + "\n"))
                start = None
    return out


class TestDocConfig(unittest.TestCase):
    def test_the_pages_show_config_examples(self) -> None:
        self.assertIn("workers.md", {page for page, _, _ in toml_blocks()})

    def test_every_config_example_loads(self) -> None:
        for page, line, text in toml_blocks():
            with self.subTest(page=page, line=line):
                try:
                    raw = tomllib.loads(text)
                except tomllib.TOMLDecodeError as e:
                    self.fail(f"{page}:{line}: not valid TOML: {e}")
                with tempfile.TemporaryDirectory() as tmp:
                    home, xdg = Path(tmp, "home"), Path(tmp, "xdg")
                    home.mkdir()
                    xdg.mkdir()
                    (home / "config.toml").write_text(text, encoding="utf-8")
                    env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
                    with mock.patch.dict(os.environ, {**env, "XDG_CONFIG_HOME": str(xdg)}, clear=True):
                        cfg = load_config(home=home)
                self.assertEqual(cfg.machine.notes, [], f"{page}:{line}")
                self.assertLessEqual(set(raw.get("machine", {})), MACHINE_KEYS, f"{page}:{line}")
                for q, table in (raw.get("queues") or {}).items():
                    self.assertLessEqual(set(table.get("worker", {})), WORKER_KEYS, f"{page}:{line}: [queues.{q}.worker]")


if __name__ == "__main__":
    unittest.main()
