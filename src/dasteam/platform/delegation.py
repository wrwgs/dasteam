# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Is this process in a delegated systemd unit? For `bin/dasteam-cgroup-setup`, which is a shell
script and must decide the way the worker does (`containment._delegated_unit`), not by its own copy
of the rule.

    python -m dasteam.platform.delegation [--mount /sys/fs/cgroup] [--proc /proc]

Prints the unit's cgroup directory and exits 0 when this process runs in the subgroup of a unit with
`Delegate=yes` (or below that unit's `dasteam`); exits 1 and prints nothing on stdout otherwise.
Reads only: nothing is written.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .containment import _delegated_unit, _own_cgroup


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m dasteam.platform.delegation")
    ap.add_argument("--mount", default="/sys/fs/cgroup", help="where cgroup v2 is mounted")
    ap.add_argument("--proc", default="/proc", help="the proc filesystem (its `self/cgroup` is read)")
    args = ap.parse_args(argv)
    mount = Path(args.mount)
    unit = _delegated_unit(mount, _own_cgroup(mount, Path(args.proc) / "self" / "cgroup"))
    if unit is None:
        return 1
    print(unit)
    return 0


if __name__ == "__main__":
    sys.exit(main())
