# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""What the three command lines (`dasteam`, `msg`, `queue`) share: a parser whose errors are one
line and exit 64, and one map from the errors a command raises to its exit status."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from typing import NoReturn

from .util import EX_UNAVAILABLE, EX_USAGE, ServiceUnavailable, Unauthorized, UsageError


class StrictParser(argparse.ArgumentParser):
    """Emits a crisp one-line error, `<name>: <message>[hint]` (never a usage dump), and exits 64.
    `hints`: (the strings a message contains, the hint appended to it); the first that matches."""

    name = "dasteam"
    hints: tuple[tuple[tuple[str, ...], str], ...] = ()

    def error(self, message: str) -> NoReturn:
        hint = next((h for needles, h in self.hints if all(n in message for n in needles)), "")
        print(f"{self.name}: {message}{hint}", file=sys.stderr)
        raise SystemExit(EX_USAGE)


def run(name: str, command: Callable[[], int]) -> int:
    """Run `command` and give its exit status: a `UsageError` is one line and 64, a missing or
    unusable service (`ServiceUnavailable`), or a store that refuses the token (`Unauthorized`),
    one line and 69."""
    try:
        return command()
    except UsageError as e:
        print(f"{name}: {e}", file=sys.stderr)
        return EX_USAGE
    except (ServiceUnavailable, Unauthorized) as e:
        print(f"{name}: {e}", file=sys.stderr)
        return EX_UNAVAILABLE
