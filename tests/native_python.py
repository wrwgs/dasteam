# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The interpreter a test may run under a name of its own (a symlink or `exec -a`).

A macOS framework build's `bin/python3` is a launcher that executes `Python.app`'s binary under that
binary's own path, so the process loses the name it was started by; the app binary keeps it."""

from __future__ import annotations

import os
import sys
import sysconfig


def native_python() -> str:
    """The interpreter binary that runs under the name it is started by."""
    if sys.platform == "darwin" and sysconfig.get_config_var("PYTHONFRAMEWORK"):
        app = os.path.join(sys.base_prefix, "Resources", "Python.app", "Contents", "MacOS", "Python")
        if os.path.exists(app):
            return app
    return sys.executable
