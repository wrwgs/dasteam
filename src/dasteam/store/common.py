# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What the store's modules share: state names, limits and row helpers."""

from __future__ import annotations

import os
import sqlite3
import time
import uuid
from typing import Any, Iterator


_MODE_RANK = {"direct": 0, "manager": 1, "all": 2}
JOB_ID_SUFFIXES = 0x10000  # a job id's suffix: four hex digits

# The window of finished runs a queue estimates from (`load_shard_history`, `shard_history_after`).
SHARD_HISTORY_WINDOW_S = 7 * 86400.0


# Alerts about a member being absent, idle or short of work: they resolve when the member's session ends.
ABSENCE_ALERTS = ("listener_dead", "stop_hook_giveup", "member_idle", "member_unresponsive", "member_capacity", "member_down")


# `who` states of a member who is there: listening for mail, active within `who_stale_s`, or with a
# queue job queued or running (it may be blocked in `queue wait` for as long as the job takes).
LIVE_STATES = ("listening", "alive")


# How long a started sub-agent that neither registered nor ended is remembered (`subagent_starts`):
# a CLI that was killed never says that its sub-agents ended.
SUBAGENT_START_KEEP_S = 86400.0


# How long the status history (`status_history`) is kept.
STATUS_HISTORY_KEEP_S = 90 * 86400.0


# Task states a work-in-progress limit counts (`set_wip_limit`): what the member works on now, and
# with `assigned`, what it has been given and not yet accepted.
WIP_STATES = ("acked", "in_progress")


ASSIGNED_WIP_STATES = ("assigned", "acked", "in_progress")


# Owner questions (`ask_owner`): their states (the open ones: waiting on the owner or on the agent),
# and the bounds of their options.
OPEN_QUESTION_STATES = ("waiting_owner", "waiting_agent")


OWNER_QUESTION_STATES = (*OPEN_QUESTION_STATES, "answered", "withdrawn", "discuss")


OWNER_QUESTION_MAX_OPTIONS = 8


OWNER_QUESTION_OPTION_LEN = 40


OWNER_QUESTION_MAX_PARAGRAPH_CHARS = 400


def _row_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return dict(row)


def classify_peer_listeners(
    live: list[dict[str, Any]],
    *,
    listener_id: str,
    session_id: str | None,
    mode: str,
    topics: list[str],
    allow_newer_covering: bool = False,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Classify other live listeners of this session/agent.

    Returns `(covering_listener, narrower_listeners)`:
    - `covering_listener`: the oldest live listener that already covers `mode` and `topics`
      (strictly older than `listener_id`, or any covering listener when `allow_newer_covering=True`).
    - `narrower_listeners`: live listeners strictly narrower than `(mode, topics)` to supersede.
    """
    same_sess = [l for l in live if l.get("session_id") in (session_id, None, "")] if session_id else live
    mine = next((float(l.get("started_at") or 0.0) for l in same_sess if l["listener_id"] == listener_id), float("inf"))
    my_rank = _MODE_RANK.get(mode, 0)
    my_topics = set(topics)

    covering: list[dict[str, Any]] = []
    narrower: list[dict[str, Any]] = []
    for l in same_sess:
        if l["listener_id"] == listener_id:
            continue
        l_rank = _MODE_RANK.get(str(l.get("mode") or "direct"), 0)
        l_topics = set(l.get("topics") or [])
        covers_me = l_rank >= my_rank and my_topics <= l_topics
        if covers_me:
            if allow_newer_covering or (float(l.get("started_at") or 0.0), l["listener_id"]) < (mine, listener_id):
                covering.append(l)
        elif my_rank >= l_rank and l_topics <= my_topics:
            narrower.append(l)

    oldest = (
        min(covering, key=lambda l: (float(l.get("started_at") or 0.0), l["listener_id"]))
        if covering
        else None
    )
    return oldest, narrower


def _pid_alive_local(pid: int | None) -> bool:
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _is_busy(e: BaseException) -> bool:
    """SQLITE_BUSY / SQLITE_LOCKED, including their extended result codes."""
    code = (getattr(e, "sqlite_errorcode", None) or 0) & 0xFF
    return isinstance(e, sqlite3.OperationalError) and code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


def _job_id_stamp(ts: float) -> str:
    """The UTC second `ts` falls in, as a job id begins: `MMDD-HHMMSS`."""
    return time.strftime("%m%d-%H%M%S", time.gmtime(ts))


def _job_id_candidates(ts: float) -> Iterator[str]:
    """The ids a job submitted at `ts` may take, in the order `submit_job` tries them: the second's
    stamp and a four-hex suffix, from a random one on, each suffix of the second once."""
    stamp, start = _job_id_stamp(ts), int(uuid.uuid4().hex[:4], 16)
    for k in range(JOB_ID_SUFFIXES):
        yield f"{stamp}-{(start + k) % JOB_ID_SUFFIXES:04x}"
