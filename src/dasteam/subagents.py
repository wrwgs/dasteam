# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A sub-agent works from a task that is its brief, under its own registration: the one rule, read by
`msg send`, `queue run|submit`, the CLI hooks and the monitor.

A sub-agent is *served* when it is registered (`msg join`) and its parent gave it a task that
`msg brief` prints (goal, done-criterion and cap). The task may be closed since the sub-agent
joined: it closes the task first and mails the result after.
"""

from __future__ import annotations

from typing import Any

from .util import BRIEF_REQUIRED, OPEN_TASK_STATES

# The CLIs' own helpers, by the type their launch names: they look something up or set the CLI up
# for the member that starts them, hold no team work, and need neither brief nor registration.
HELPER_TYPES = {
    "claude": frozenset(("Explore", "Plan", "claude-code-guide", "statusline-setup", "web-fetch")),
    "codex": frozenset(("explorer",)),
    "agy": frozenset(("research", "image-generator", "browser")),
}


def is_helper(cli: str, agent_type: Any) -> bool:
    return str(agent_type or "") in HELPER_TYPES.get(cli, ())


def add_task_hint(name: str) -> str:
    """How the parent gives sub-agent `name` its brief."""
    return f'`msg task add --to {name} --title "..." --goal "..." --done "..." --cap 90m`'


def is_brief(task: dict[str, Any]) -> bool:
    """Whether `msg brief` prints `task`: it has every required brief field."""
    brief = task.get("brief") or {}
    return all(brief.get(k) for k in BRIEF_REQUIRED)


def unserved(store: Any, name: str, sess: dict[str, Any] | None) -> str | None:
    """Why sub-agent `name`, whose active session is `sess` (None: not registered), is refused, with
    what to do about it; None when it is served."""
    if not sess or sess.get("state") != "active":
        return (f"sub-agent {name} is not registered: run `msg brief <task-id>` and the `msg join` it names; "
                f"without a task, its parent adds one with {add_task_hint(name)}")
    joined = float(sess.get("joined_at") or 0.0)
    for t in store.list_tasks(owner=name):
        if is_brief(t) and (t["state"] in OPEN_TASK_STATES or float(t["updated_at"]) >= joined):
            return None
    return f"sub-agent {name} has no task that is its brief: its parent adds one with {add_task_hint(name)}"
