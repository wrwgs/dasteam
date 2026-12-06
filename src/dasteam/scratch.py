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
from collections.abc import Iterable
from pathlib import Path
from typing import Any

SEPARATORS = "-."
# Only names that are safe to show in a hook reason or a mail subject count as trees.
_ENTRY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,159}")
REMINDER_MAX = 12


def entries(root: Path) -> list[str]:
    """The entries directly under `root` (none when it does not exist)."""
    try:
        with os.scandir(root) as it:
            return sorted(e.name for e in it if _ENTRY.fullmatch(e.name))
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


def trees_of(store: Any, root: Path, agent: str) -> list[str]:
    """The trees under `root` that `agent` owns and no job uses (a member's include those of its
    finished sub-agents, which have no session to own them any more)."""
    key = agent.lower()
    names = {a["agent"] for a in store.agent_states()} | {key}
    found = [e for e in entries(root) if owner(e, names) == key]
    used = in_use(store, root) if found else set()
    return [e for e in found if e not in used]


def orphans(store: Any, root: Path, agent_states: list[dict[str, Any]] | None = None) -> dict[str, list[str]]:
    """Trees whose owner has ended and no job uses, by the member who answers for them: a finished
    sub-agent's fall to its parent, a retired (`done`) member's stay its own (its team's managers
    are told). The trees of agents who are there, of members who left to come back, and those
    named after no agent are nobody's concern here."""
    states = {a["agent"]: a for a in (store.agent_states() if agent_states is None else agent_states)}
    found: dict[str, list[str]] = {}
    for e in entries(root):
        o = owner(e, states)
        if o is None:
            continue
        st = states[o]
        if st["parent"]:  # a sub-agent still registered: its own while it is active
            if st["state"] != "active":
                found.setdefault(st["parent"], []).append(e)
        elif st["state"] == "done" or (len(e) > len(o) and e[len(o)] == "."):
            found.setdefault(o, []).append(e)  # retired, or a finished sub-agent's tree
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
