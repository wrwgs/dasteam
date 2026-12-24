# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A run spec for a run in a checkout (`checkouts`): the submitter's workspace prefix replaced
by the checkout's path in its working directory, environment and command (`rewrite_run_spec`),
and the tree id of the sources it runs from (`SOURCE_TREE_ENV`)."""

from __future__ import annotations

import os
import re
from typing import Any

# The Git tree of the sources a run's checkout holds, set by the runner (`source_tree_id`).
SOURCE_TREE_ENV = "QUEUE_SOURCE_TREE"
# Delimiters around a path in a command or an environment value (`rewrite_prefix`).
_PATH_DELIMS = " \t\n'\"=:;,()[]{}<>|&`"


class RewriteError(Exception):
    """A run that would still name a path in the workspace after its rewrite."""


def source_tree_id(value: object) -> str | None:
    """Accept a full Git tree object name from a tree's record."""
    if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value):
        return value
    return None


def rewrite_run_spec(spec: dict[str, Any], workspace: str, tree: str) -> dict[str, Any]:
    """`spec` for a run in the tree `tree` (a checkout, `checkouts`): the workspace prefix, as
    given and as its real path, replaced by the tree's path (at path boundaries, `rewrite_prefix`) in its `cwd`, its env
    values and its command. A run that would still name a path in the workspace (`path_residue`)
    is refused (`RewriteError`): in the checkout it would read or write the submitter's workspace."""
    forms = [os.path.normpath(workspace)]
    real = os.path.realpath(workspace)
    if real not in forms:
        forms.append(real)

    def rw(v: str) -> str:
        for form in forms:
            v = rewrite_prefix(v, form, tree)
        left = next((f for f in forms if path_residue(v.replace(tree, ""), f)), None)
        if left is not None:
            raise RewriteError(f"{v!r} still names a path in the workspace {left}")
        return v

    out = dict(spec)
    out["cwd"] = rw(str(spec.get("cwd") or ""))
    out["env"] = {str(k): rw(str(v)) for k, v in (spec.get("env") or {}).items()}
    cmd = spec.get("cmd")
    out["cmd"] = rw(cmd) if isinstance(cmd, str) else [rw(str(c)) for c in cmd or []]
    if "output_paths" in spec:  # a build's outputs, measured at its end (`archive.output_bytes`)
        out["output_paths"] = [rw(str(p)) for p in spec.get("output_paths") or []]
    return out


def rewrite_prefix(value: str, old: str, new: str) -> str:
    """`value` with each occurrence of the path `old` that stands at path boundaries replaced by
    `new`: preceded by the start or a delimiter (blank, quote, `=`, `:`, ...), and followed by the
    end, `/` or a delimiter, but not by `/..` (a path that may leave `old`). `/w/ws` is mapped in
    `/w/ws/a`, `X=/w/ws` and `a:/w/ws:b`, not in `/w/ws2`, `/w/ws.old`, `/v/w/ws` or `/w/ws/../x`.
    What is not mapped is found by `path_residue`."""
    old = os.path.normpath(old)
    if not old or old == os.sep:
        return value
    delims = re.escape(_PATH_DELIMS)
    pat = re.compile(rf"(?<![^{delims}]){re.escape(old)}(?!/\.\.(?:$|/|[{delims}]))(?=$|/|[{delims}])")
    return pat.sub(lambda _m: new, value)


def path_residue(value: str, old: str) -> bool:
    """Whether `value` still names a path in `old` whatever precedes it (`-I/w/ws/inc`,
    `${X:-/w/ws}`, `@/w/ws/args`, `/w/ws/../x`): followed by the end, `/` or a character that
    does not continue a file name."""
    old = os.path.normpath(old)
    return bool(old and old != os.sep and re.search(re.escape(old) + r"(?=$|/|[^A-Za-z0-9._-])", value))

