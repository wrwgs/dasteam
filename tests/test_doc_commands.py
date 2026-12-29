# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The command lines the operating pages show parse: every `dasteam`, `queue` and `msg` line in a
code block of the pages in `PAGES` is accepted by its command's parser (its
subcommand and flags exist; values are not run)."""

from __future__ import annotations

import io
import re
import shlex
import unittest
from contextlib import redirect_stderr
from pathlib import Path

from dasteam.adapters import install
from dasteam.cli import build_parser as dasteam_parser
from dasteam.msg.cli import build_parser as msg_parser
from dasteam.queue.cli import build_parser as queue_parser

ROOT = Path(__file__).resolve().parents[1]
PAGES = ("docs/workers.md", "docs/operations.md", "docs/workspace.md", "docs/docker-workspace.md", "docs/fans.md")
PARSERS = {"dasteam": dasteam_parser, "queue": queue_parser, "msg": msg_parser}


def command_lines(page: Path) -> list[tuple[int, str]]:
    out, fence = [], False
    for no, line in enumerate(page.read_text(encoding="utf-8").splitlines(), 1):
        if line.lstrip().startswith("```"):
            fence = not fence
            continue
        text = re.sub(r"\s+#.*$", "", line).strip()
        if fence and text.split(" ", 1)[0] in PARSERS:
            out.append((no, text))
    return out


class TestDocCommands(unittest.TestCase):
    def test_installer_layout_documents_every_shared_launcher(self) -> None:
        match = re.search(r"bin/\{([^}]+)\}", install.__doc__ or "")
        self.assertIsNotNone(match)
        assert match is not None
        self.assertCountEqual(match[1].split(","), install.LAUNCHERS)

    def test_the_pages_show_command_lines(self) -> None:
        for page in PAGES:
            self.assertTrue(command_lines(ROOT / page), page)

    def test_every_command_line_parses(self) -> None:
        for page in PAGES:
            for no, line in command_lines(ROOT / page):
                with self.subTest(page=page, line=no, command=line):
                    prog, *argv = shlex.split(line)
                    err = io.StringIO()
                    try:
                        with redirect_stderr(err):
                            PARSERS[prog]().parse_args(argv)
                    except SystemExit:
                        self.fail(f"{page}:{no}: `{line}` does not parse: {err.getvalue().strip()}")


if __name__ == "__main__":
    unittest.main()
