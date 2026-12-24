# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""dasteam: cross-platform multi-agent mailbox, DAG job queue, and CLI adapters."""

import sys

__version__ = "0.1.0"

# Every launcher and entry point imports this package first: an older interpreter (macOS's
# /usr/bin/python3 is 3.9) is refused with one line instead of a failure deep in an import.
# This module must stay parseable by such an interpreter.
if sys.version_info < (3, 11):
    sys.exit(f"dasteam needs Python 3.11 or later; {sys.executable} is Python "
             f"{sys.version_info[0]}.{sys.version_info[1]}: put a newer python3 first on PATH")
