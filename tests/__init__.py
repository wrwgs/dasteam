# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The tests of dasteam.

Importing this package (`python -m unittest discover -s tests -t .`, or `python -m unittest
tests.test_x`) does two things, here and nowhere else:

- Every test runs isolated from the host's own configuration: `HOME`, `XDG_CONFIG_HOME`,
  `XDG_DATA_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME` and `DASTEAM_HOME` name directories of a
  temporary directory of its own, as does `TMUX_TMPDIR`, and no `TMUX` reaches it: the tmux server
  of the host's managed team is not the one a test addresses. No other `DASTEAM_` variable reaches it but the
  `DASTEAM_TEST_*` inputs of test tools and `DASTEAM_FAN_SOCKET`, which names no socket: a fan service of
  the host is never asked; its environment is restored after it. A host's
  `~/.config/dasteam/config.toml` (a `[machine] remote`, a `url`) never reaches a test.
- This directory is on `sys.path`, where the tests import their helpers by name (`cluster`, ...).
"""

from __future__ import annotations

import contextlib
import os
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Iterator

_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

# The variables that name where a process finds its configuration and keeps its state.
ISOLATED = ("HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "DASTEAM_HOME",
            "TMUX_TMPDIR")


@contextlib.contextmanager
def isolated_environment() -> Iterator[Path]:
    """The environment of one test (module docstring); its temporary directory."""
    original = dict(os.environ)
    try:
        for name in list(os.environ):
            if name.startswith("DASTEAM_") and not name.startswith("DASTEAM_TEST_"):
                del os.environ[name]
        for name in ("TMUX", "TMUX_PANE"):
            os.environ.pop(name, None)
        with tempfile.TemporaryDirectory(prefix="dasteam-test-") as temporary:
            root = Path(temporary)
            for name in ISOLATED:
                (root / name.lower()).mkdir()
                os.environ[name] = str(root / name.lower())
            os.environ["DASTEAM_FAN_SOCKET"] = str(root / "no-fan-service.sock")
            yield root
    finally:
        os.environ.clear()
        os.environ.update(original)


_run = unittest.TestCase.run


def _isolated_run(self: unittest.TestCase, result: unittest.TestResult | None = None) -> unittest.TestResult | None:
    with isolated_environment():
        return _run(self, result)


unittest.TestCase.run = _isolated_run  # type: ignore[method-assign]
