"""`dasteam up|down|restart|status [monitor|dispatcher|worker|web|recovery|trainer|managed]`: run the team daemons on this host.

One monitor serves every team and one dispatcher runs each queue; each holds a lock file in
`$DASTEAM_HOME` that names its host and pid (`platform/singleton.py`), so a second one, in any
container sharing that directory, refuses to start. `up` starts the missing daemons here,
detached, with this shell's environment less the agent session and identity (shards inherit it) and logs in `$DASTEAM_HOME/logs`;
`down` stops the ones running here. A worker, with the same lock as the queue worker, joins per
queue only while its `[queues.<name>.worker]` table exists. There is a dispatcher for each queue configured in
`config.toml` (`[queues.<name>]`; `default` when none is), or for `--queue`. The web dashboard (`dasteam top --http`) runs on `[web] listen` (default
DEFAULT_LISTEN) unless `[web] enabled = false`, one per container (its page is reachable only
from there). A queue's model trainer (`queue train-serve`, daemon `trainer`, one per queue) runs on
the hosts its `train_hosts` names, and on no host by default. The terminal bridge of a managed
team (`dasteam managed serve`, daemon `managed`, one per host) runs on the team's host
unless `[managed] enabled = false`.

Each daemon is one row of `ROLES`: its lock, its command, its log, whether it is wanted here
and what `up` says when it is not. Without names, the commands act on the daemons wanted here
and, for `down` and `status`, also on any other one whose lock has a holder, here or elsewhere
(`down` then names where it runs).
"""

from __future__ import annotations

import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..adapters.base import without_agent_identity
from ..config import DasteamConfig
from ..managed.bridge import lock_name as bridge_lock_name
from ..managed.team import managed_host
from ..platform import singleton
from ..queue.predictor import train_lock_path
from ..store.client import open_store
from ..store.db import LocalStore
from ..tui.web import lock_name, page_url, parse_listen, terminal_link
from ..util import StoreBusy, UsageError
from .recovery import lock_path as recovery_lock

ACTIONS = ("up", "down", "restart", "status")
DEFAULT_LISTEN = "127.0.0.1:8765"
STOP_WAIT_S = 30.0
START_WAIT_S = 5.0
# What deciding or acting on a daemon may raise when the store is unreachable or refuses: the
# daemon is reported as failed and the others still run.
ERRORS = (OSError, RuntimeError, UsageError, StoreBusy, sqlite3.Error)


def _bin(name: str) -> str:
    """The launcher in this checkout's (or prefix's) `bin`."""
    return str(Path(__file__).resolve().parents[3] / "bin" / name)


@dataclass(frozen=True)
class Role:
    """One daemon: `command` starts with the launcher's name and continues after the store options."""

    name: str
    per_queue: bool
    lock: Callable[[Control], Path]
    command: Callable[[Control], list[str]]
    log: Callable[[Control], str]
    wanted: Callable[[Control], bool] = lambda c: True
    refusal: Callable[[Control], str] = lambda c: ""
    shows_link: bool = False  # prints the dashboard's link when running here


ROLES: dict[str, Role] = {r.name: r for r in (
    Role("monitor", False,
         lock=lambda c: c.config.home / "monitor.lock",
         command=lambda c: ["dasteam", "monitor"],
         log=lambda c: "monitor.log"),
    Role("dispatcher", True,
         lock=lambda c: c.config.home / f"dispatcher-{c.queue}.lock",
         command=lambda c: ["queue", "--queue", c.queue, "serve"],
         log=lambda c: f"dispatcher-{c.queue}.log"),
    Role("worker", True,
         lock=lambda c: c.config.home / f"worker-{c.queue}-{c.config.queue_config(c.queue).worker.name or c.host}.lock",
         command=lambda c: ["queue", "--queue", c.queue, "worker"],
         log=lambda c: f"worker-{c.queue}-{c.host}.log",
         # A build server is indicated only by [queues.<q>.worker] existing (no enabled key).
         wanted=lambda c: c.config.queue_config(c.queue).worker.present,
         refusal=lambda c: f"worker: no worker configured under [queues.{c.queue}.worker] in config.toml"),
    Role("web", False,
         lock=lambda c: c.config.home / lock_name(),  # one per container: the page is local to it
         command=lambda c: ["dasteam", "top", "--http", c.listen() or ""],
         log=lambda c: f"web-{c.host}.log",
         wanted=lambda c: c.listen() is not None,
         refusal=lambda c: "web: disabled by `enabled = false` under [web] in config.toml",
         shows_link=True),
    Role("recovery", False,
         lock=lambda c: recovery_lock(c.config),
         command=lambda c: ["dasteam", "recovery"],
         log=lambda c: f"recovery-{c.host}.log"),
    Role("trainer", True,
         lock=lambda c: train_lock_path(c.config.home, c.queue),
         command=lambda c: ["queue", "--queue", c.queue, "train-serve"],
         log=lambda c: f"trainer-{c.queue}.log",
         wanted=lambda c: c.host in c.config.queue_config(c.queue).train_hosts,
         refusal=lambda c: f"{c.name(ROLES['trainer'])}: {c.host} is not in train_hosts under [queues.{c.queue}] in config.toml"),
    Role("managed", False,
         lock=lambda c: c.config.home / bridge_lock_name(managed_host(os.environ)),  # one per host (the team's)
         command=lambda c: ["dasteam", "managed", "serve"],
         log=lambda c: f"managed-{c.host}.log",
         wanted=lambda c: c.bridges_here(),
         refusal=lambda c: ("managed: disabled by `enabled = false` under [managed] in config.toml"
                            if c.config.managed.get("enabled", True) is False
                            else f"managed: no managed team on {managed_host(os.environ)}")),
)}


class Control:
    """The daemons of one queue on this host."""

    def __init__(self, config: DasteamConfig, queue: str, *, named: bool = False) -> None:
        self.config = config
        self.queue = queue
        self.named = named  # several dispatchers: say which
        self.host = socket.gethostname()

    def name(self, role: Role) -> str:
        return f"{role.name} {self.queue}" if role.per_queue and self.named else role.name

    def lock_path(self, role: str) -> Path:
        return ROLES[role].lock(self)

    def command(self, role: str) -> list[str]:
        # Every daemon gets the store this command resolved (its home, and its endpoint when
        # remote), so the child cannot resolve another one from the environment.
        launcher, *rest = ROLES[role].command(self)
        home = ["--home", str(self.config.home)]
        if self.config.url:
            home += ["--url", self.config.url]
        return [_bin(launcher), *home, *rest]

    def listen(self) -> str | None:
        """Where the web dashboard listens; None when `[web] enabled = false`."""
        if self.config.web.get("enabled", True) is False:
            return None
        return str(self.config.web.get("listen") or DEFAULT_LISTEN)

    def bridges_here(self) -> bool:
        """Whether the configured store has a managed team for this host."""
        if self.config.managed.get("enabled", True) is False:
            return False
        store = open_store(self.config)
        try:
            return store.managed_team(host=managed_host(os.environ)) is not None
        finally:
            if isinstance(store, LocalStore):
                store.close()

    def describe(self, role: Role, h: dict[str, Any]) -> str:
        if not h:
            return f"{self.name(role)}: running (holder unknown; started by older code)"
        return f"{self.name(role)}: running, pid {h.get('pid')} on {h.get('host')}{' (here)' if h.get('host') == self.host else ''}"

    def print_url(self) -> None:
        host, port = parse_listen(self.listen() or "")
        print(f"  {terminal_link(page_url(host, port), sys.stdout)}")

    def selected(self, role: Role, action: str) -> bool:
        """Whether a command naming no daemon acts on this one: wanted here or, for `down` and `status`,
        its lock has a holder (on any host)."""
        if action in ("down", "status") and singleton.holder(role.lock(self)) is not None:
            return True
        return role.wanted(self)

    def act(self, action: str, role: str) -> int:
        if action == "restart":
            rc = self.down(role)
            return rc if rc else self.up(role)
        return int(getattr(self, action)(role))

    def status(self, role: str) -> int:
        r = ROLES[role]
        h = singleton.holder(r.lock(self))
        print(self.describe(r, h) if h is not None else f"{self.name(r)}: not running")
        if r.shows_link and h is not None and self.listen() and h.get("host") in (None, self.host):
            self.print_url()
        return 0

    def up(self, role: str) -> int:
        r = ROLES[role]
        h = singleton.holder(r.lock(self))
        if h is not None:
            print(self.describe(r, h))
            if r.shows_link and h.get("host") == self.host:
                self.print_url()
            return 0
        if not r.wanted(self):
            print(r.refusal(self), file=sys.stderr)
            return 1
        logs = self.config.logs_dir
        logs.mkdir(parents=True, exist_ok=True)
        log = logs / r.log(self)
        with log.open("a", encoding="utf-8") as fh:
            fh.write(f"--- {time.strftime('%Y-%m-%d %H:%M:%S %Z')} dasteam up on {self.host}\n")
            fh.flush()
            proc = subprocess.Popen(self.command(role), stdin=subprocess.DEVNULL, stdout=fh, stderr=fh,
                                    cwd=str(Path.home()), start_new_session=True,
                                    env=without_agent_identity(os.environ))
        deadline = time.time() + START_WAIT_S
        while time.time() < deadline:
            if proc.poll() is not None:
                print(f"{self.name(r)}: exited at start (code {proc.returncode}); see {log}", file=sys.stderr)
                return 1
            h = singleton.holder(r.lock(self))
            if h and h.get("pid") == proc.pid:
                print(f"{self.name(r)}: started, pid {proc.pid}; log {log}")
                if r.shows_link:
                    self.print_url()
                return 0
            time.sleep(0.2)
        print(f"{self.name(r)}: pid {proc.pid} did not take its lock in {START_WAIT_S:.0f}s; see {log}", file=sys.stderr)
        return 1

    def down(self, role: str) -> int:
        r = ROLES[role]
        path = r.lock(self)
        h = singleton.holder(path)
        if h is None:
            print(f"{self.name(r)}: not running")
            return 0
        if not h or h.get("host") != self.host:
            where = f"on {h.get('host')}" if h else "elsewhere (holder unknown)"
            print(f"{self.name(r)}: runs {where}; run `dasteam down {role}` there", file=sys.stderr)
            return 1
        pid = int(h["pid"])
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.time() + STOP_WAIT_S
        while time.time() < deadline and singleton.holder(path) is not None:
            time.sleep(0.2)
        if singleton.holder(path) is not None:
            print(f"{self.name(r)}: pid {pid} still running after {STOP_WAIT_S:.0f}s", file=sys.stderr)
            return 1
        print(f"{self.name(r)}: stopped pid {pid}")
        return 0


def run(config: DasteamConfig, action: str, roles: list[str], queue: str | None = None) -> int:
    """`dasteam <action> [role...] [--queue Q]`: act on the named daemons, or on those `Control.selected` picks."""
    bad = [r for r in roles if r not in ROLES]
    if bad:
        raise UsageError(f"unknown daemon {bad[0]!r} ({', '.join(ROLES)})")
    queues = [queue] if queue else sorted(config.queues) or ["default"]
    controls = [Control(config, q, named=len(queues) > 1) for q in queues]
    rc = 0
    for role in [ROLES[r] for r in dict.fromkeys(roles)] or list(ROLES.values()):
        for c in controls if role.per_queue else controls[:1]:
            try:
                if roles or c.selected(role, action):
                    rc = max(rc, c.act(action, role.name))
            except ERRORS as e:
                print(f"{c.name(role)}: {e}", file=sys.stderr)
                rc = max(rc, 1)
    return rc
