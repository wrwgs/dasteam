# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Who acts, for `msg` and `queue` alike (one order).

1. The command's flag (`msg --as`, `queue --who`).
2. The command's own environment variable, where it has one (`QUEUE_WHO`).
3. The CLI session's registered agent. A Claude root and its sub-agents share the session id
   and child-session marker, so a root session with active sub-agents is ambiguous: `queue`, whose
   jobs, results and charges belong to who submits, refuses it; `msg` takes the root, since its
   sub-agents name themselves (`--as`) on every call (`session_who`, `refuse`).
4. `DASTEAM_AS`: ambient inherited state, the fallback for a script or caller without an active
   registered session; it never overrides an active session.
"""

from __future__ import annotations

import os
from typing import Any

from .adapters.base import detect_cli_session
from .util import UsageError


def session_who(store: Any, sess: dict[str, Any] | None, session_id: str | None, *, flag: str,
                env: str | None = None, refuse: bool = True) -> str | None:
    """The agent of the CLI session `sess` (row of `session_id`): None when it is missing or not
    active. A root session with active sub-agents is refused when `refuse` (the message names
    `flag` and `env`, the ways to say who acts), else it names the root."""
    if not sess or sess.get("state") != "active":  # a retired session is no one to act as
        return None
    if sess.get("parent_agent"):
        return sess["agent_disp"]
    children = [s for s in store.subagent_sessions(parent=sess["agent_disp"])
                if s.get("parent_session") == session_id]
    if not children or not refuse:
        return sess["agent_disp"]
    names = ", ".join(sorted(c["agent"] for c in children))
    how = f"pass {flag} NAME (root: its own name; sub-agent: its name)"
    if env:
        how += f" or prefix the command with {env}=NAME"
    raise UsageError(
        f"identity ambiguous: CLI session {session_id} has active sub-agents {names}, and root and "
        f"sub-agent shells cannot be distinguished; {how}"
    )


def known_who(store: Any, explicit: str | None, *, flag: str, env: str | None = None) -> str | None:
    """Who acts, in the order above, when any source names someone; None when none does."""
    if explicit:
        return explicit
    if env and os.environ.get(env):
        return os.environ[env]
    ctx = detect_cli_session()
    if ctx.session_id:
        sess = store.get_session(session_id=ctx.session_id)
        if who := session_who(store, sess, ctx.session_id, flag=flag, env=env):
            return who
    return os.environ.get("DASTEAM_AS") or None
