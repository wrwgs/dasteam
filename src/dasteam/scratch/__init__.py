# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Scratch trees: the directories agents create under `[scratch] root` (checkouts, builds,
evidence). Each is named after its owner: the entry's name is the owner's agent name, or starts
with it followed by `-` or `.` (`Hector-parser`, a sub-agent's `Hector.fix-tests`); among
several agents whose names fit, the longest is the owner. A tree a queued or running job uses
(its path appears in the job's manifest) is in use, whoever owns it.

Owners remove the trees they no longer need before they end; only the owner can tell whether a
tree still holds work, so nothing here deletes anything:
- a sub-agent that ends with trees left is held once (SubagentStop) and asked to remove them or
  name them in its report; a member retiring names those it keeps (`msg retire --keep`);
- the monitor tells the member who answers for trees whose owner has ended (`orphans`)."""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Iterable
from pathlib import Path
from typing import Any

SEPARATORS = "-."
# Only names that are safe to show in a hook reason or a mail subject count as trees.
_ENTRY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,159}")
REMINDER_MAX = 12


def entries(root: Path) -> list[str]:
    """The trees directly under `root`: its directories (none when it does not exist). A loose
    file there is nobody's tree."""
    try:
        with os.scandir(root) as it:
            return sorted(e.name for e in it if _ENTRY.fullmatch(e.name) and e.is_dir())
    except OSError:
        return []


def owner(entry: str, agents: Iterable[str]) -> str | None:
    """The agent (canonical name, from `agents`) that `entry` is named after, or None."""
    e = entry.lower()
    best: str | None = None
    for a in agents:
        if (e == a or (e.startswith(a) and e[len(a)] in SEPARATORS)) and (best is None or len(a) > len(best)):
            best = a
    return best


def in_use(store: Any, root: Path) -> set[str]:
    """The entries under `root` that a queued or running job's manifest names a path in."""
    pat = re.compile(re.escape(str(root).rstrip("/") + "/") + r"([^/\"\\\s]+)")
    used: set[str] = set()
    for job in store.list_jobs(active_only=True, limit=10000):
        used.update(pat.findall(json.dumps(job.get("manifest") or {})))
    return used


def owned(store: Any, root: Path, agent: str) -> list[str]:
    """The trees under `root` that `agent` owns, in use or not (a member's include those of its
    finished sub-agents, which have no session to own them any more)."""
    key = agent.lower()
    names = {a["agent"] for a in store.agent_states()} | {key}
    return [e for e in entries(root) if owner(e, names) == key]


def trees_of(store: Any, root: Path, agent: str) -> list[str]:
    """The trees under `root` that `agent` owns (see `owned`) and no job uses."""
    found = owned(store, root, agent)
    used = in_use(store, root) if found else set()
    return [e for e in found if e not in used]


def _worktrees(path: Path, depth: int = 2) -> list[Path]:
    """The git linked worktrees at or below `path` (at most `depth` levels down): directories whose
    `.git` is a file naming their repository."""
    found: list[Path] = []
    if (path / ".git").is_file():
        return [path]
    if depth <= 0:
        return found
    try:
        with os.scandir(path) as it:
            subdirs = [Path(e.path) for e in it if e.is_dir(follow_symlinks=False) and not e.name.startswith(".")]
    except OSError:
        return found
    for sub in subdirs:
        found.extend(_worktrees(sub, depth - 1))
    return found


def transfer(store: Any, root: Path, agent: str, successor: str) -> dict[str, list[Any]]:
    """Hand the trees `agent` owns under `root` to `successor` by renaming each `<agent><rest>` to
    `<successor><rest>`; git worktrees inside are re-linked to their repositories (`git worktree
    repair`). A tree a queued or running job uses keeps its name until the job ends. Returns
    `moved` ([old, new]), `busy` (names) and `failed` ([name, reason])."""
    key = agent.lower()
    used = in_use(store, root)
    out: dict[str, list[Any]] = {"moved": [], "busy": [], "failed": []}
    for name in owned(store, root, agent):
        if name in used:
            out["busy"].append(name)
            continue
        new = successor + name[len(key):]
        if (root / new).exists():
            out["failed"].append([name, f"{new} exists"])
            continue
        try:
            os.rename(root / name, root / new)
        except OSError as e:
            out["failed"].append([name, str(e)])
            continue
        out["moved"].append([name, new])
        for wt in _worktrees(root / new):
            try:
                r = subprocess.run(["git", "-C", str(wt), "worktree", "repair"], capture_output=True, text=True, timeout=60)
            except (OSError, subprocess.SubprocessError) as e:
                out["failed"].append([str(wt.relative_to(root)), f"git worktree repair: {e}"])
                continue
            if r.returncode != 0:
                out["failed"].append([str(wt.relative_to(root)), "git worktree repair: " + (r.stderr.strip().splitlines() or ["failed"])[-1]])
    return out


def _is_live_tree(name: str, states: dict[str, dict[str, Any]]) -> bool:
    """Whether `name` (an entry directly under scratch root) belongs to a live member or a member
    who left to come back, rather than a retired (`done`) member or a finished sub-agent."""
    o = owner(name, states)
    if o is None:
        return False
    st = states[o]
    if st["parent"]:  # a sub-agent still registered: its own while it is active
        return st["state"] == "active"
    return st["state"] != "done" and not (len(name) > len(o) and name[len(o)] == ".")


def _is_live_alias(root: Path, root_resolved: Path, name: str, states: dict[str, dict[str, Any]]) -> bool:
    """Whether `root / name` is a symlink whose resolved target is inside a live member's tree
    under `root`. Dangling links, loops, links outside `root`, links to `root` itself, and links
    to unowned or dead-owner trees return False."""
    path = root / name
    if not path.is_symlink():
        return False
    try:
        target = path.resolve(strict=True)
        rel = target.relative_to(root_resolved)
    except (OSError, RuntimeError, ValueError):
        return False
    if not rel.parts:
        return False
    return _is_live_tree(rel.parts[0], states)


def orphans(store: Any, root: Path, agent_states: list[dict[str, Any]] | None = None) -> dict[str, list[str]]:
    """Trees whose owner has ended and no job uses, by the member who answers for them: a finished
    sub-agent's fall to its parent, a retired (`done`) member's stay its own (its team's managers
    are told). The trees of agents who are there, of members who left to come back, symlinks whose
    target is a live member's tree, and those named after no agent are nobody's concern here."""
    states = {a["agent"]: a for a in (store.agent_states() if agent_states is None else agent_states)}
    found: dict[str, list[str]] = {}
    root_resolved: Path | None = None
    for e in entries(root):
        if _is_live_tree(e, states):
            continue
        o = owner(e, states)
        if o is None:
            continue
        if (root / e).is_symlink():
            if root_resolved is None:
                try:
                    root_resolved = root.resolve()
                except OSError:
                    root_resolved = root
            if _is_live_alias(root, root_resolved, e, states):
                continue
        st = states[o]
        if st["parent"]:
            found.setdefault(st["parent"], []).append(e)
        else:
            found.setdefault(o, []).append(e)
    if found:
        used = in_use(store, root)
        found = {m: kept for m, trees in found.items() if (kept := [t for t in trees if t not in used])}
    return found


def listing(trees: list[str], limit: int = REMINDER_MAX) -> str:
    more = len(trees) - limit
    return ", ".join(trees[:limit]) + (f" and {more} more" if more > 0 else "")


def reminder(agent: str, root: Path, trees: list[str]) -> str:
    """The note that holds an ending sub-agent once."""
    return (
        f"Before you finish: your scratch trees under {root} are still there: {listing(trees)}. "
        f"Remove those you no longer need; name each one you keep, and why, in your report "
        f"(your parent answers for them after you). Automated notice from the team mailbox about {agent}."
    )
