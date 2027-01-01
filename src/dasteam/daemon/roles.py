# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`dasteam up|down|restart|status [serve|dispatcher|worker|trainer|daemon]`: run the team daemons on this host.

Each daemon holds a lock file in `$DASTEAM_HOME` that names its host and pid
(`platform/singleton.py`), so a second one, in any container sharing that directory, does not
start. `up` starts the missing daemons here, detached, with this shell's environment less the
agent session and identity (shards inherit it) and logs in `$DASTEAM_HOME/logs`; `down` stops the
ones running here.

- `serve` (`dasteam serve`, one per container) runs four roles in one process, each with its own
  lock: the monitor (one per store; a second `serve` waits as its standby), listener recovery
  (one per container), the web dashboard (`dasteam top --http`, on `[web] listen`, default
  DEFAULT_LISTEN, unless `[web] enabled = false`; one per container, its page is reachable only
  from there) and the terminal bridge of a managed team (`dasteam managed serve`, one per host,
  on the team's host unless `[managed] enabled = false`). `status` shows each role; `up`, `down`
  and `restart` take `serve` for them.
- A dispatcher for each queue configured in `config.toml` (`[queues.<name>]`; `default` when
  none is), or for `--queue`.
- A worker, with the same lock as the queue worker, per queue only while its
  `[queues.<name>.worker]` table exists.
- A queue's model trainer (`queue train-serve`) on the hosts its `train_hosts` names, on none by
  default.
- The store server (`dasteam daemon`, one per store) where `[daemon] listen` is configured.

The monitor, the dispatchers, the trainer and the store server are one per store (`per_store`): on
a host whose store is remote (`url`) they are not wanted, and `status` and `down` there read their
holders from the store server (`LocalStore.lock_holders`).

Each daemon and each role of `serve` is one row of `ROLES`: its lock, its command (a role of
`serve`: its body), its log, whether it is wanted here and what `up` says when it is not. Without
names, the commands act on the daemons wanted here and, for `down` and `status`, also on any other
one whose lock has a holder, here or elsewhere (`down` then names where it runs).
"""

from __future__ import annotations

import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..adapters.base import without_agent_identity
from ..config import DasteamConfig
from ..managed.bridge import configured_files_listen, configured_listen, files_lock_name, serve_bridge
from ..managed.bridge import lock_name as bridge_lock_name
from ..managed.team import managed_host
from ..platform import keepawake, session_cgroup, singleton
from ..queue.predictor import train_lock_path
from ..store import checkpoint
from ..store.client import RemoteStore, open_store
from ..store.db import LocalStore
from ..tui.web import lock_name, page_url, parse_listen, serve_dashboard, terminal_link
from ..util import StoreBusy, UnknownMethod, UsageError, host_name
from .monitor import configured_monitor
from .recovery import Recovery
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
    """One daemon, or one role of `serve` (`body` set, no command or log of its own). `command`
    starts with the launcher's name and continues after the store options; `body` runs the role
    in `serve` until its stop event is set."""

    name: str
    per_queue: bool
    lock: Callable[[Control], Path]
    command: Callable[[Control], list[str]] | None = None
    log: Callable[[Control], str] | None = None
    wanted: Callable[[Control], bool] = lambda c: True
    refusal: Callable[[Control], str] = lambda c: ""
    shows_link: bool = False  # prints the dashboard's link when running here
    body: Callable[[Any, Control, threading.Event], Any] | None = None
    runs: tuple[str, ...] = ()  # the roles this daemon runs (`serve`): its `status` shows them
    per_store: bool = False  # one per store: it runs on the store's host, never on one whose store is remote


INNER = ("monitor", "recovery", "web", "managed", "files")


ROLES: dict[str, Role] = {r.name: r for r in (
    Role("serve", False,
         lock=lambda c: c.config.home / f"serve-{c.host}.lock",  # one per container
         command=lambda c: ["dasteam", "serve"],
         log=lambda c: f"serve-{c.host}.log",
         runs=INNER),
    Role("monitor", False,
         lock=lambda c: c.config.home / "monitor.lock",
         per_store=True,
         body=lambda store, c, stop: configured_monitor(store, c.config).run(stop=stop)),
    Role("recovery", False,
         lock=lambda c: recovery_lock(c.config),
         body=lambda store, c, stop: Recovery(store, c.config).run(stop)),
    Role("web", False,
         lock=lambda c: c.config.home / lock_name(),  # one per container: the page is local to it
         wanted=lambda c: c.listen() is not None,
         refusal=lambda c: "web: disabled by `enabled = false` under [web] in config.toml",
         shows_link=True,
         body=lambda store, c, stop: serve_dashboard(store, c.config, c.listen() or "", stop=stop)),
    Role("managed", False,
         lock=lambda c: c.config.home / bridge_lock_name(managed_host(os.environ)),  # one per host (the team's)
         wanted=lambda c: c.bridges_here() and singleton.holder(c.lock_path("files")) is None,
         refusal=lambda c: ("managed: disabled by `enabled = false` under [managed] in config.toml"
                            if c.config.managed.get("enabled", True) is False
                            else f"managed: waiting for file-only bridge on {managed_host(os.environ)} to yield"
                            if c.bridges_here()
                            else f"managed: no managed team on {managed_host(os.environ)}"),
         body=lambda store, c, stop: serve_bridge(
             store, c.config, configured_listen(c.config.managed, managed_host(os.environ)),
             stop=stop, yield_when_empty=True)),
    Role("files", False,
         lock=lambda c: c.config.home / files_lock_name(managed_host(os.environ)),  # one per host without a managed bridge
         wanted=lambda c: c.files_bridge_here(),
         refusal=lambda c: ("files: disabled by `enabled = false` under [files] in config.toml"
                            if c.config.files.get("enabled", True) is False
                            else f"files: served by the managed bridge on {managed_host(os.environ)}"),
         body=lambda store, c, stop: serve_bridge(
             store, c.config, configured_files_listen(c.config.files, c.config.managed, managed_host(os.environ)),
             stop=stop, file_only=True)),
    Role("dispatcher", True,
         lock=lambda c: c.config.home / f"dispatcher-{c.queue}.lock",
         command=lambda c: ["queue", "--queue", c.queue, "serve"],
         log=lambda c: f"dispatcher-{c.queue}.log",
         per_store=True),
    Role("worker", True,
         lock=lambda c: c.config.home / f"worker-{c.queue}-{c.config.queue_config(c.queue).worker.name or c.host}.lock",
         command=lambda c: ["queue", "--queue", c.queue, "worker"],
         log=lambda c: f"worker-{c.queue}-{c.host}.log",
         # A build server is indicated only by [queues.<q>.worker] existing (no enabled key).
         wanted=lambda c: c.config.queue_config(c.queue).worker.present,
         refusal=lambda c: f"worker: no worker configured under [queues.{c.queue}.worker] in config.toml"),
    Role("trainer", True,
         lock=lambda c: train_lock_path(c.config.home, c.queue),
         command=lambda c: ["queue", "--queue", c.queue, "train-serve"],
         log=lambda c: f"trainer-{c.queue}.log",
         wanted=lambda c: c.host in c.config.queue_config(c.queue).train_hosts,
         refusal=lambda c: f"{c.name(ROLES['trainer'])}: {c.host} is not in train_hosts under [queues.{c.queue}] in config.toml",
         per_store=True),
    Role("daemon", False,
         lock=lambda c: c.config.home / "daemon.lock",
         command=lambda c: ["dasteam", "daemon", *c.daemon_endpoint()],
         log=lambda c: "daemon.log",
         wanted=lambda c: bool(c.config.daemon.get("listen")),
         refusal=lambda c: "daemon: no `listen` under [daemon] in config.toml",
         per_store=True),
)}


class Control:
    """The daemons of one queue on this host."""

    def __init__(self, config: DasteamConfig, queue: str, *, named: bool = False) -> None:
        self.config = config
        self.queue = queue
        self.named = named  # several dispatchers: say which
        self.host = host_name()

    def name(self, role: Role) -> str:
        return f"{role.name} {self.queue}" if role.per_queue and self.named else role.name

    def lock_path(self, role: str) -> Path:
        return ROLES[role].lock(self)

    def command(self, role: str) -> list[str]:
        # Every daemon gets the store this command resolved (its home, and its endpoint when
        # remote), so the child cannot resolve another one from the environment.
        argv = ROLES[role].command
        if argv is None:
            raise UsageError(f"{role} runs inside `serve`")
        launcher, *rest = argv(self)
        home = ["--home", str(self.config.home)]
        if self.config.url:
            home += ["--url", self.config.url]
        return [_bin(launcher), *home, *rest]

    def listen(self) -> str | None:
        """Where the web dashboard listens; None when `[web] enabled = false`."""
        if self.config.web.get("enabled", True) is False:
            return None
        return str(self.config.web.get("listen") or DEFAULT_LISTEN)

    def daemon_endpoint(self) -> list[str]:
        """`dasteam daemon`'s options for `[daemon] listen`."""
        host, port = parse_listen(str(self.config.daemon.get("listen") or ""))
        return ["--host", host, "--port", str(port)]

    def bridges_here(self) -> bool:
        """Whether the configured store has a managed team for this host."""
        if self.config.managed.get("enabled", True) is False:
            return False
        if not self.config.url and not self.config.db_path.exists():  # opening it would create it
            return False
        store = open_store(self.config)
        try:
            return store.managed_team(host=managed_host(os.environ)) is not None
        finally:
            if isinstance(store, LocalStore):
                store.close()

    def files_bridge_here(self) -> bool:
        """Whether this host should run the file-only bridge (no managed bridge running here)."""
        if self.config.files.get("enabled", True) is False:
            return False
        if self.bridges_here():
            return False
        return singleton.holder(self.lock_path("managed")) is None

    def elsewhere(self, role: Role) -> bool:
        """Whether `role` is one per store and this host's store is remote: it runs on the store's host."""
        return role.per_store and bool(self.config.url)

    def wanted(self, role: Role) -> bool:
        return not self.elsewhere(role) and role.wanted(self)

    def refusal(self, role: Role) -> str:
        if self.elsewhere(role):
            return (f"{self.name(role)}: not on a host whose store is remote ({self.config.url}): "
                    "one per store, it runs on the store's host")
        return role.refusal(self)

    def holder(self, role: Role) -> dict[str, Any] | None:
        """The holder of `role`'s lock (`singleton.holder`); for one that runs elsewhere, as the store server reports it."""
        if not self.elsewhere(role):
            return singleton.holder(role.lock(self))
        name = role.lock(self).name
        try:
            return open_store(self.config).lock_holders(names=[name])[name]
        except ERRORS as e:
            raise RuntimeError(f"cannot see its holder through the store server at {self.config.url} ({e})") from e

    def describe(self, role: Role, h: dict[str, Any]) -> str:
        if not h:
            return f"{self.name(role)}: running (holder unknown; started by older code)"
        at = f", code {str(h['commit'])[:12]}" if h.get("commit") else ""
        here = h.get("host") == self.host
        awake = ""
        if here and role.name in ("serve", "worker") and isinstance(h.get("pid"), int):
            cpid = keepawake.active_pid(h["pid"])
            if cpid is not None:
                awake = f", keep-awake (pid {cpid})"
        return (f"{self.name(role)}: running, pid {h.get('pid')} on {h.get('host')}"
                f"{' (here)' if here else ''}{at}{awake}")

    def print_url(self) -> None:
        host, port = parse_listen(self.listen() or "")
        print(f"  {terminal_link(page_url(host, port), sys.stdout)}")

    def selected(self, role: Role, action: str) -> bool:
        """Whether a command naming no daemon acts on this one: wanted here or, for `down` and `status`,
        its lock has a holder (on any host)."""
        if action in ("down", "status") and self.holder(role) is not None:
            return True
        return self.wanted(role)

    def wal_words(self) -> str:
        """The size of the store's WAL, which grows while checkpoints do not keep up; empty where a
        store server from before `wal_bytes` is asked."""
        try:
            size = open_store(self.config).wal_bytes() if self.config.url else checkpoint.wal_bytes(self.config.db_path)
        except UnknownMethod:
            return ""
        return f", WAL {size / 2**20:.0f} MiB"

    def act(self, action: str, role: str) -> int:
        if action == "restart":
            rc = self.down(role)
            return rc if rc else self.up(role)
        return int(getattr(self, action)(role))

    def status(self, role: str) -> int:
        r = ROLES[role]
        h = self.holder(r)
        print((self.describe(r, h) if h is not None else f"{self.name(r)}: not running")
              + (self.wal_words() if role == "daemon" else ""))
        if r.shows_link and h is not None and self.listen() and h.get("host") in (None, self.host):
            self.print_url()
        rc = 0
        for inner in r.runs:
            try:
                if self.selected(ROLES[inner], "status"):
                    self.status(inner)
            except ERRORS as e:
                print(f"{inner}: {e}", file=sys.stderr)
                rc = 1
        return rc

    def up(self, role: str) -> int:
        r = ROLES[role]
        if r.body is not None:
            raise UsageError(f"{role} runs inside `serve`: use `dasteam up serve`")
        h = self.holder(r)
        if h is not None:
            print(self.describe(r, h))
            if r.shows_link and h.get("host") == self.host:
                self.print_url()
            return 0
        if not self.wanted(r):
            print(self.refusal(r), file=sys.stderr)
            return 1
        logs = self.config.logs_dir
        logs.mkdir(parents=True, exist_ok=True)
        assert r.log is not None  # a daemon of its own: it has a command and a log
        log = logs / r.log(self)
        session_cgroup.leave()  # a service started by a member is not part of its session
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
        if r.body is not None:
            raise UsageError(f"{role} runs inside `serve`: use `dasteam down serve`")
        h = self.holder(r)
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
        while time.time() < deadline and self.holder(r) is not None:
            time.sleep(0.2)
        if self.holder(r) is not None:
            print(f"{self.name(r)}: pid {pid} still running after {STOP_WAIT_S:.0f}s", file=sys.stderr)
            return 1
        print(f"{self.name(r)}: stopped pid {pid}")
        return 0


def run(config: DasteamConfig, action: str, roles: list[str], queue: str | None = None) -> int:
    """`dasteam <action> [role...] [--queue Q]`: act on the named daemons, or on those `Control.selected` picks."""
    bad = [r for r in roles if r not in ROLES]
    if bad:
        raise UsageError(f"unknown daemon {bad[0]!r} ({', '.join(r for r in ROLES if ROLES[r].body is None)})")
    inner = [r for r in roles if ROLES[r].body is not None]
    if inner and action != "status":
        raise UsageError(f"{inner[0]} runs inside `serve`: use `dasteam {action} serve`")
    if action == "up" and config.url:
        try:
            RemoteStore(config, config.url).health()
        except ERRORS as e:
            print(f"dasteam up: store server at {config.url} is unreachable ({e})", file=sys.stderr)
            return 1
    queues = [queue] if queue else sorted(config.queues) or ["default"]
    controls = [Control(config, q, named=len(queues) > 1) for q in queues]
    rc = 0
    for role in [ROLES[r] for r in dict.fromkeys(roles)] or [r for r in ROLES.values() if r.body is None]:
        for c in controls if role.per_queue else controls[:1]:
            try:
                if roles or c.selected(role, action):
                    rc = max(rc, c.act(action, role.name))
            except ERRORS as e:
                print(f"{c.name(role)}: {e}", file=sys.stderr)
                rc = max(rc, 1)
    return rc
