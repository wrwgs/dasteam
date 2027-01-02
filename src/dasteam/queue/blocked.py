# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""What a ready shard waits for (`shards.blocked_why`, set by the scheduler and the dispatcher),
as one glyph and a few words, for `queue list`, `dasteam top` and the web page."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

# Reason -> (glyph, words). Reasons of one kind share a glyph: what the job waits on is what the
# reader acts on (free CPU, free memory, a lock, an older or higher job, someone's yes).
BLOCKED: dict[str, tuple[str, str]] = {
    "cpu": ("◔", "CPU busy"),
    "cpu_throttled": ("◔", "CPU throttled"),
    "mem": ("▤", "memory short"),
    "reclaim": ("▤", "memory reclaim"),
    "floor": ("◔", "its host starts nothing like it yet (a writer, throttling or an exclusive job)"),
    "writes": ("✎", "write lock"),
    "outputs-read": ("✎", "shards that run read outputs it may write"),
    "outputs-written": ("✎", "a build that may write outputs it reads goes first"),
    "aged-hold-writes": ("✎", "write lock held for an older job"),
    "aged-hold": ("⇠", "room held for an older job"),
    "drain-for-higher-prio": ("⇡", "a higher class waits"),
    "drain-for-exclusive": ("◆", "an exclusive job waits for its host to empty"),
    "jobcap": ("≡", "job cap"),
    "pace": ("⋯", "start pacing"),
    "applies": ("⋯", "as many applies as may run at once on its host"),
    "approval": ("?", "architect approval"),
    "preempted": ("↯", "preempted"),
    "host-build": ("⚒", "its builds are requested or running on its host"),
    "host-build-failed": ("⚒", "a build it needs failed on every host that may run it"),
    "no-exclusive": ("◆", "needs a worker with exclusive = true"),
    "too-large": ("▤", "it outgrew the memory of every host that may run it"),
    "same-key-build": ("⚒", "another job of its sources builds the same outputs"),
}
POOL = ("⊘", "pool")  # pool:<name>, pool:exclusive
# needs:<names> (no online host has them), needs-all:<names> (no online host has them all):
# the job requires capabilities (`queue.capabilities.needs_reason`); pinned:<host>[:<reason>] (its
# job's pinned host is offline, or may not run it: `queue.scheduler.plan`); only:<host>:<names>
# (no other host may take it, and the host with room for it takes only shards that require one of
# the names: `[machine] only`).
NEEDS = "⚙"


def describe(reason: str) -> tuple[str, str]:
    """The glyph and words for one reason (an unknown one: `·` and the reason itself)."""
    if reason in BLOCKED:
        return BLOCKED[reason]
    if reason.startswith("pool:"):
        return POOL[0], f"{POOL[1]} {reason[5:]}"
    if reason.startswith("too-large:"):  # the runs of its command that say so (`Dispatcher._fail_too_large`)
        return BLOCKED["too-large"][0], reason[len("too-large:"):]
    if reason.startswith("doubt:"):  # killed at its cap and run again (`Dispatcher._doubt_again`)
        cap, _, again = reason[len("doubt:"):].partition(":")
        return BLOCKED["preempted"][0], f"killed at doubt cap {cap}G, retried at {again}G"
    if reason.startswith("lost:"):  # of a failed shard: `dispatcher.LOST_UNSEEN_MAX`
        return "·", f"lost {reason[5:]} times on online workers"
    if reason.startswith("needs:"):
        names = reason[len("needs:"):].split(",")
        return NEEDS, f"needs {', '.join(names)}: no online host has {'it' if len(names) == 1 else 'them'}"
    if reason.startswith("needs-all:"):
        names = reason[len("needs-all:"):].split(",")
        return NEEDS, f"needs {', '.join(names)}: no online host has them all"
    if reason.startswith("only:"):
        host, _, names = reason[len("only:"):].partition(":")
        if names:
            return NEEDS, f"no eligible host (skipped {host}: takes only {names.replace(',', ' or ')})"
        return NEEDS, f"no eligible host (skipped {host}: restricted by [machine] only)"
    if reason.startswith("pinned:"):
        host, _, why = reason[len("pinned:"):].partition(":")
        if not why:
            return NEEDS, f"pinned to {host}: it is not online"
        if why.startswith("needs:"):
            lacks = why[len("needs:"):].replace(",", ", ")
            return NEEDS, f"pinned to {host}, which may not run it: it lacks {lacks}"
        if why.startswith("only:"):
            _, _, caps = why[len("only:"):].partition(":")
            if caps:
                return NEEDS, f"pinned to {host}, which may not run it: it takes only {caps.replace(',', ' or ')}"
            return NEEDS, f"pinned to {host}, which may not run it: restricted by [machine] only"
        return NEEDS, f"pinned to {host}, which may not run it: {describe(why)[1]}"
    return "·", reason


def label(reason: str) -> str:
    """Short display token for one wait reason (`queue list`, `dasteam top`, web job card).
    Rephrases `only:<host>:<names>` so it reads as a skipped worker rather than one the job
    waits for."""
    if reason.startswith("only:"):
        host, _, names = reason[len("only:"):].partition(":")
        return f"skipped:{host}(only:{names})" if names else f"skipped:{host}(only)"
    if reason.startswith("doubt:"):
        return "doubt-cap"
    return reason


def job_reasons(shards: Iterable[dict[str, Any]]) -> list[str]:
    """What a job's ready shards wait for, each reason once, sorted."""
    return sorted({str(s["blocked_why"]) for s in shards if s.get("state") == "ready" and s.get("blocked_why")})


def glyphs(reasons: Iterable[str]) -> str:
    """The reasons' glyphs, each once, in the order given."""
    return "".join(dict.fromkeys(describe(r)[0] for r in reasons))

