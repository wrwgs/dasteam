"""`dasteam_ctrl up|down|restart|status [monitor|dispatcher|worker|web|recovery|trainer|managed]`: run the team daemons on this host.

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
"""

from __future__ import annotations

import argparse
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from .adapters.base import without_agent_identity
from .config import DasteamConfig, load_config
from .daemon.recovery import lock_path as recovery_lock
from .managed.bridge import lock_name as bridge_lock_name
from .managed.team import managed_host
from .platform import singleton
from .queue.predictor import train_lock_path
from .store.client import open_store
from .store.db import LocalStore
from .tui.web import lock_name, page_url, parse_listen, terminal_link
from .util import EX_USAGE, StoreBusy, UsageError

DAEMONS = ("monitor", "dispatcher", "worker", "web", "recovery", "trainer", "managed")
PER_QUEUE = ("dispatcher", "trainer", "worker")
DEFAULT_LISTEN = "127.0.0.1:8765"
STOP_WAIT_S = 30.0
START_WAIT_S = 5.0


def _bin(name: str) -> str:
    """The launcher next to this checkout's (or prefix's) `dasteam_ctrl`."""
    return str(Path(__file__).resolve().parents[2] / "bin" / name)


class Ctrl:
    def __init__(self, config: DasteamConfig, queue: str, *, named: bool = False) -> None:
        self.config = config
        self.queue = queue
        self.named = named  # several dispatchers: say which
        self.host = socket.gethostname()

    def name(self, daemon: str) -> str:
        return f"{daemon} {self.queue}" if daemon in PER_QUEUE and self.named else daemon

    def trains_here(self) -> bool:
        """Whether this host is one of the queue's `train_hosts`."""
        return self.host in self.config.queue_config(self.queue).train_hosts

    def worker_configured(self) -> bool:
        """A build server is indicated only by [queues.<q>.worker] existing (no enabled key)."""
        return self.config.queue_config(self.queue).worker.present

    def lock_path(self, daemon: str) -> Path:
        if daemon == "recovery":
            return recovery_lock(self.config)
        if daemon == "dispatcher":
            return self.config.home / f"dispatcher-{self.queue}.lock"
        if daemon == "trainer":
            return train_lock_path(self.config.home, self.queue)
        if daemon == "web":
            return self.config.home / lock_name()  # one per container: the page is local to it
        if daemon == "worker":
            return self.config.home / f"worker-{self.queue}-{self.config.queue_config(self.queue).worker.name or self.host}.lock"
        if daemon == "managed":
            return self.config.home / bridge_lock_name(managed_host(os.environ))  # one per host (the team's)
        return self.config.home / f"{daemon}.lock"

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

    def command(self, daemon: str) -> list[str]:
        # Every daemon gets the store this ctrl resolved (its home, and its endpoint when
        # remote), so the child cannot resolve another one from the environment.
        home = ["--home", str(self.config.home)]
        if self.config.url:
            home += ["--url", self.config.url]
        if daemon == "recovery":
            return [_bin("dasteam"), *home, "recovery"]
        if daemon == "monitor":
            return [_bin("dasteam"), *home, "monitor"]
        if daemon == "web":
            return [_bin("dasteam"), *home, "top", "--http", self.listen() or ""]
        if daemon == "managed":
            return [_bin("dasteam"), *home, "managed", "serve"]
        if daemon == "worker":
            return [_bin("queue"), *home, "--queue", self.queue, "worker"]
        if daemon == "trainer":
            return [_bin("queue"), *home, "--queue", self.queue, "train-serve"]
        return [_bin("queue"), *home, "--queue", self.queue, "serve"]

    def describe(self, daemon: str, h: dict[str, Any]) -> str:
        if not h:
            return f"{self.name(daemon)}: running (holder unknown; started by older code)"
        return f"{self.name(daemon)}: running, pid {h.get('pid')} on {h.get('host')}{' (here)' if h.get('host') == self.host else ''}"

    def print_url(self) -> None:
        host, port = parse_listen(self.listen() or "")
        print(f"  {terminal_link(page_url(host, port), sys.stdout)}")

    def status(self, daemon: str) -> int:
        h = singleton.holder(self.lock_path(daemon))
        print(self.describe(daemon, h) if h is not None else f"{self.name(daemon)}: not running")
        if daemon == "web" and h is not None and self.listen() and h.get("host") in (None, self.host):
            self.print_url()
        return 0

    def up(self, daemon: str) -> int:
        h = singleton.holder(self.lock_path(daemon))
        if h is not None:
            print(self.describe(daemon, h))
            if daemon == "web" and h.get("host") == self.host:
                self.print_url()
            return 0
        if daemon == "worker" and not self.worker_configured():
            print(f"worker: no worker configured under [queues.{self.queue}.worker] in config.toml", file=sys.stderr)
            return 1
        if daemon == "web" and not self.listen():
            print("web: disabled by `enabled = false` under [web] in config.toml", file=sys.stderr)
            return 1
        if daemon == "managed" and not self.bridges_here():
            if self.config.managed.get("enabled", True) is False:
                print("managed: disabled by `enabled = false` under [managed] in config.toml", file=sys.stderr)
            else:
                print(f"managed: no managed team on {managed_host(os.environ)}", file=sys.stderr)
            return 1
        if daemon == "trainer" and not self.trains_here():
            print(f"{self.name(daemon)}: {self.host} is not in train_hosts under [queues.{self.queue}] in config.toml",
                  file=sys.stderr)
            return 1
        logs = self.config.logs_dir
        logs.mkdir(parents=True, exist_ok=True)
        log = logs / {"dispatcher": f"dispatcher-{self.queue}.log", "worker": f"worker-{self.queue}-{self.host}.log", "trainer": f"trainer-{self.queue}.log", "web": f"web-{self.host}.log", "recovery": f"recovery-{self.host}.log", "managed": f"managed-{self.host}.log"}.get(daemon, f"{daemon}.log")
        with log.open("a", encoding="utf-8") as fh:
            fh.write(f"--- {time.strftime('%Y-%m-%d %H:%M:%S %Z')} dasteam_ctrl up on {self.host}\n")
            fh.flush()
            proc = subprocess.Popen(self.command(daemon), stdin=subprocess.DEVNULL, stdout=fh, stderr=fh,
                                    cwd=str(Path.home()), start_new_session=True,
                                    env=without_agent_identity(os.environ))
        deadline = time.time() + START_WAIT_S
        while time.time() < deadline:
            if proc.poll() is not None:
                print(f"{self.name(daemon)}: exited at start (code {proc.returncode}); see {log}", file=sys.stderr)
                return 1
            h = singleton.holder(self.lock_path(daemon))
            if h and h.get("pid") == proc.pid:
                print(f"{self.name(daemon)}: started, pid {proc.pid}; log {log}")
                if daemon == "web":
                    self.print_url()
                return 0
            time.sleep(0.2)
        print(f"{self.name(daemon)}: pid {proc.pid} did not take its lock in {START_WAIT_S:.0f}s; see {log}", file=sys.stderr)
        return 1

    def down(self, daemon: str) -> int:
        path = self.lock_path(daemon)
        h = singleton.holder(path)
        if h is None:
            print(f"{self.name(daemon)}: not running")
            return 0
        if not h or h.get("host") != self.host:
            where = f"on {h.get('host')}" if h else "elsewhere (holder unknown)"
            print(f"{self.name(daemon)}: runs {where}; run `dasteam_ctrl down {daemon}` there", file=sys.stderr)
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
            print(f"{self.name(daemon)}: pid {pid} still running after {STOP_WAIT_S:.0f}s", file=sys.stderr)
            return 1
        print(f"{self.name(daemon)}: stopped pid {pid}")
        return 0


def run_cli(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="dasteam_ctrl", description=__doc__.split("\n\n")[0])
    p.add_argument("action", choices=["up", "down", "restart", "status"])
    p.add_argument("daemons", nargs="*", metavar="monitor|dispatcher|worker|web|recovery|trainer|managed",
                   help="default: all daemons (web unless [web] enabled = false; a queue's trainer only on its train_hosts; "
                        "managed on a team's host unless [managed] enabled = false)")
    p.add_argument("--queue", help="one dispatcher's queue (default: every queue in config.toml, else `default`)")
    p.add_argument("--home", help="DASTEAM_HOME override")
    try:
        args = p.parse_args(argv)
    except SystemExit as e:
        return EX_USAGE if e.code else 0
    bad = [d for d in args.daemons if d not in DAEMONS]
    if bad:
        print(f"dasteam_ctrl: unknown daemon {bad[0]!r} (monitor, dispatcher, worker, web, recovery, trainer or managed)", file=sys.stderr)
        return EX_USAGE
    config = load_config(home=args.home)
    queues = [args.queue] if args.queue else sorted(config.queues) or ["default"]
    ctrls = [Ctrl(config, q, named=len(queues) > 1) for q in queues]
    named = bool(args.daemons)
    daemons = list(dict.fromkeys(args.daemons)) or [
        d for d in DAEMONS if d != "web" or ctrls[0].listen()]
    rc = 0
    for d in daemons:
        for ctrl in ctrls if d in PER_QUEUE else ctrls[:1]:
            if d == "trainer" and not named and not ctrl.trains_here():
                continue  # unnamed: only the trainers of this host's train_hosts
            if d == "worker" and not named and not ctrl.worker_configured():
                continue  # no worker by default: only a configured [queues.<q>.worker] starts one
            try:
                if d == "managed" and not named:
                    # A bridge may still hold its lock after its team was removed.
                    running = args.action in ("down", "status") and singleton.holder(ctrl.lock_path(d)) is not None
                    if not running and (args.action == "down" or not ctrl.bridges_here()):
                        continue
                if args.action == "restart":
                    r = ctrl.down(d)
                    rc = max(rc, r if r else ctrl.up(d))
                else:
                    rc = max(rc, getattr(ctrl, args.action)(d))
            except (OSError, RuntimeError, UsageError, StoreBusy, sqlite3.Error) as e:
                if d != "managed":
                    raise
                print(f"managed: {e}", file=sys.stderr)
                rc = max(rc, 1)
    return rc


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
