"""`dasteam serve`: the monitor, listener recovery, the web dashboard and the managed-team bridge
as roles of one process (`roles.INNER`).

Each role keeps its own lock and scope (`roles.ROLES`) and runs on a thread of its own with its own
stop event. A role not wanted here (web disabled, no managed team on this host) is asked again
every `POLL_S`; a role whose lock is held elsewhere (the monitor, one per store) waits as standby
and takes the lock when its holder exits. A role that raises is logged, releases its lock and runs
again alone after a back-off (doubling from `BACKOFF_FIRST_S` to `BACKOFF_MAX_S`, reset by a run
that lasted `BACKOFF_MAX_S`); the others go on. SIGTERM and SIGINT are handled once, in the main
thread: they set every role's stop event, and each role releases its lock as it ends.
"""

from __future__ import annotations

import sys
import threading
import time
import traceback
from typing import Any

from ..config import DasteamConfig
from ..platform import singleton
from ..util import handle_stop_signals
from .roles import INNER, ROLES, Control, Role

POLL_S = 5.0
BACKOFF_FIRST_S = 1.0
BACKOFF_MAX_S = 60.0
JOIN_S = 30.0


def say(line: str) -> None:
    print(f"dasteam serve: {line}", file=sys.stderr, flush=True)


class RoleRunner:
    """One role of `serve`: wait until it is wanted and its lock is free, run it, and run it again
    after a back-off when it raises or ends before its stop event is set."""

    def __init__(self, store: Any, control: Control, role: Role) -> None:
        self.store = store
        self.control = control
        self.role = role
        self.stop = threading.Event()
        self.runs = 0  # bodies started, for status and tests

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
        """The role's lock when it is wanted here and the lock is free; else None and why it waits."""
        try:
            if not self.role.wanted(self.control):
                return None, f"not wanted here ({self.role.refusal(self.control) or 'its wanted check says no'})"
        except Exception as e:  # the store unreachable: ask again next time
            return None, f"cannot tell whether it is wanted here ({type(e).__name__}: {e})"
        try:
            return singleton.acquire(self.role.lock(self.control)), ""
        except singleton.AlreadyRunning as e:
            return None, f"standby: {e}"

    def _run(self, lock: Any) -> bool:
        """Run the body, then release `lock`; whether the body raised."""
        self.runs += 1
        say(f"{self.role.name}: running")
        try:
            assert self.role.body is not None
            self.role.body(self.store, self.control, self.stop)
            return False
        except Exception:
            say(f"{self.role.name}: {traceback.format_exc().rstrip()}")
            return True
        finally:
            singleton.release(lock)


def serve(store: Any, config: DasteamConfig, *, stop: threading.Event | None = None,
          roles: list[Role] | None = None) -> int:
    """Run `roles` (default: `INNER`) until SIGTERM or SIGINT (from the main thread) or `stop`."""
    control = Control(config, "default", store=store)
    runners = [RoleRunner(store, control, r) for r in (roles if roles is not None else [ROLES[n] for n in INNER])]
    stop = stop if stop is not None else threading.Event()
    threads = [threading.Thread(target=r.loop, name=f"serve-{r.role.name}", daemon=True) for r in runners]
    with handle_stop_signals(stop.set):
        for t in threads:
            t.start()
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
