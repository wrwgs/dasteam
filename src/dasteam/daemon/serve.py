# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam serve`: the monitor, listener recovery, the web dashboard and the managed-team bridge
as roles of one process (`roles.INNER`).

Each role keeps its own lock and scope (`roles.ROLES`) and runs on a thread of its own, with its
own stop event and its own store, opened for each run of its body and closed when the body ends.
A role not wanted here (web disabled, no managed team on this host) is asked again every `POLL_S`.

A role whose lock is held elsewhere (the monitor, one per store) waits as standby. Failover is for
a holder that is gone, not for one restarting: a standby that has seen the lock held takes it only
once it has been free for `TAKEOVER_GRACE_S`, longer than a restart of `serve`; a role that finds
its lock free without having seen it held (at the start of `serve`) takes it at once.

A role that raises is logged, releases its lock and runs again alone after a back-off (doubling
from `BACKOFF_FIRST_S` to `BACKOFF_MAX_S`, reset by a run that lasted `BACKOFF_MAX_S`); the others
go on. SIGTERM and SIGINT are handled once, in the main thread: they set every role's stop event,
and each role releases its lock as it ends.
"""

from __future__ import annotations

import sys
import threading
import time
import traceback
from typing import Any

from ..config import DasteamConfig
from ..platform import singleton
from ..platform.keepawake import KeepAwake
from ..store.client import open_store
from ..store.db import LocalStore
from ..util import handle_stop_signals
from . import portwatch, storewatch
from .roles import INNER, ROLES, Control, Role

POLL_S = 5.0
TAKEOVER_GRACE_S = 60.0
BACKOFF_FIRST_S = 1.0
BACKOFF_MAX_S = 60.0
JOIN_S = 30.0


def say(line: str) -> None:
    print(f"dasteam serve: {line}", file=sys.stderr, flush=True)


class RoleRunner:
    """One role of `serve`: wait until it is wanted and its lock may be taken, run it, and run it
    again after a back-off when it raises or ends before its stop event is set."""

    def __init__(self, config: DasteamConfig, control: Control, role: Role) -> None:
        self.config = config
        self.control = control
        self.role = role
        self.stop = threading.Event()
        self.seen_held = False  # the lock was held by another holder since this role last held it
        self.free_since: float | None = None  # when the lock, after being seen held, was first seen free

    def loop(self) -> None:
        backoff = BACKOFF_FIRST_S
        waiting: str | None = None  # the last reason it waited, said once
        while not self.stop.is_set():
            lock, why = self._take()
            if lock is None:
                if why != waiting:
                    say(f"{self.role.name}: {why}")
                    waiting = why
                self.stop.wait(POLL_S)
                continue
            waiting = None
            started = time.monotonic()
            raised = self._run(lock)
            if self.stop.is_set():
                break
            if time.monotonic() - started >= BACKOFF_MAX_S:
                backoff = BACKOFF_FIRST_S
            say(f"{self.role.name}: {'raised' if raised else 'ended'}; again in {backoff:g} s")
            self.stop.wait(backoff)
            backoff = min(2 * backoff, BACKOFF_MAX_S)

    def _take(self) -> tuple[Any, str]:
        """The role's lock when it is wanted here and the lock may be taken; else None and why it waits."""
        try:
            if not self.control.wanted(self.role):
                return None, f"not wanted here ({self.control.refusal(self.role) or 'its wanted check says no'})"
        except Exception as e:  # the store unreachable: ask again next time
            return None, f"cannot tell whether it is wanted here ({type(e).__name__}: {e})"
        path = self.role.lock(self.control)
        if self.seen_held:
            holder = singleton.holder(path)
            if holder is not None:
                self.free_since = None
                return None, f"standby: held by {holder.get('host')} (pid {holder.get('pid')})"
            now = time.monotonic()
            self.free_since = now if self.free_since is None else self.free_since
            if now - self.free_since < TAKEOVER_GRACE_S:
                return None, f"standby: free, taken over after {TAKEOVER_GRACE_S:g} s unless its holder returns"
        try:
            lock = singleton.acquire(path)
        except singleton.AlreadyRunning as e:
            self.seen_held, self.free_since = True, None
            return None, f"standby: {e}"
        self.seen_held, self.free_since = False, None
        return lock, ""

    def _run(self, lock: Any) -> bool:
        """Run the body on a store of its own, then close the store and release `lock`; whether the body raised."""
        say(f"{self.role.name}: running")
        store = None
        try:
            store = open_store(self.config)
            assert self.role.body is not None
            self.role.body(store, self.control, self.stop)
            return False
        except Exception:
            say(f"{self.role.name}: {traceback.format_exc().rstrip()}")
            return True
        finally:
            if isinstance(store, LocalStore):
                store.close()
            singleton.release(lock)


def serve(config: DasteamConfig, *, stop: threading.Event | None = None, roles: list[Role] | None = None) -> int:
    """Run `roles` (default: `INNER`) until SIGTERM or SIGINT (from the main thread) or `stop`."""
    control = Control(config, "default")
    runners = [RoleRunner(config, control, r) for r in (roles if roles is not None else [ROLES[n] for n in INNER])]
    stop = stop if stop is not None else threading.Event()
    threads = [threading.Thread(target=r.loop, name=f"serve-{r.role.name}", daemon=True) for r in runners]
    with KeepAwake(enabled=config.machine.keep_awake):
        with handle_stop_signals(stop.set):
            for t in threads:
                t.start()
            portwatch.start(config, control.host, stop)
            storewatch.start(config, control.host, stop)
            say(f"started on {control.host}: {', '.join(r.role.name for r in runners)}")
            while not stop.wait(1.0):
                pass
        for r in runners:
            r.stop.set()
        deadline = time.monotonic() + JOIN_S
        for t in threads:
            t.join(max(0.0, deadline - time.monotonic()))
    left = [t.name for t in threads if t.is_alive()]
    say(f"stopped{'; still running: ' + ', '.join(left) if left else ''}")
    return 0
