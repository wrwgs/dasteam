"""The tmux server of a managed team: one per team, on a socket named after it (`team_socket`: what
`tmux -L dasteam-<team>` names), so a host runs several and ending one ends one team only.

Only the `dasteam managed` commands start the server, from the caller's shell, and on Linux with
a systemd user manager in a scope of its own, so it is in no service's cgroup and no restart of a
dasteam service ends it. The bridge and the dashboard only attach clients and respawn panes.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import signal
import stat
import subprocess
import sys
import time
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

# The socket of a team made while a host had one team: its server keeps it until it next starts
# (`Managed.start_server`). The store records each team's socket (`managed_teams.socket`).
SOCKET = "dasteam"
SOCKET_TOPIC_MAX = 32  # a Unix socket's whole path has at most 103 bytes (macOS)
CONF = Path(__file__).with_name("tmux.conf")
# What `list-panes` reports per pane, tab-separated (a session has one window with one pane).
_PANE_FORMAT = "\t".join((
    "#{session_name}", "#{pane_dead}", "#{pane_dead_status}", "#{pane_pid}", "#{window_activity}",
    "#{session_attached}", "#{pane_dead_signal}", "#{pid}",
))


class TmuxError(RuntimeError):
    pass


@dataclass(frozen=True)
class Pane:
    """A member session's pane: whether its CLI runs, its exit status once it ended, the process
    tmux started in it, when it last showed output, and how many clients view it."""

    session: str
    dead: bool
    status: int | None
    pid: int | None
    activity: float | None
    attached: int

    def as_dict(self) -> dict[str, object]:
        return {"session": self.session, "running": not self.dead, "exit_status": self.status, "pid": self.pid,
                "activity": self.activity, "attached": self.attached}


def team_socket(topic: str) -> str:
    """The name of the socket of `topic`'s server; a long topic is cut and told apart by its hash."""
    slug = topic.lower()
    if len(slug) > SOCKET_TOPIC_MAX:
        slug = f"{slug[:SOCKET_TOPIC_MAX - 9]}-{hashlib.sha256(slug.encode()).hexdigest()[:8]}"
    return f"{SOCKET}-{slug}"


def _int(text: str) -> int | None:
    try:
        return int(text)
    except ValueError:
        return None


def systemd_user_scope() -> list[str]:
    """`systemd-run --user --scope ...` where a systemd user manager runs (its private socket
    exists), so the server is in a scope of its own; else nothing (tmux daemonizes itself)."""
    if not sys.platform.startswith("linux") or not shutil.which("systemd-run"):
        return []
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    if not runtime or not (Path(runtime) / "systemd" / "private").exists():
        return []
    return ["systemd-run", "--user", "--scope", "--quiet", "--collect"]


class Tmux:
    """Commands to one team's server, the one on `socket`. `env`: the environment tmux runs in (a test gives one with a
    private `TMUX_TMPDIR`); the server started by `start_server` inherits it."""

    def __init__(self, socket: str = SOCKET, *, env: Mapping[str, str] | None = None, executable: str = "tmux") -> None:
        self.socket = socket
        self.env = dict(env if env is not None else os.environ)
        self.executable = executable

    def at(self, socket: str) -> Tmux:
        """The server on another socket of the same directory."""
        return Tmux(socket, env=self.env, executable=self.executable)

    def argv(self, *args: str) -> list[str]:
        """Every command names the server by its socket's path. By name (`-L`), tmux looks for the
        socket in `/tmp` when the directory `TMUX_TMPDIR` names is gone, and so reaches another
        server than `socket_path`: a test's `kill-server` could end the host's team (#6356)."""
        return [self.executable, "-S", str(self.socket_path()), *args]

    def run(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        try:
            p = subprocess.run(self.argv(*args), env=self.env, capture_output=True, text=True,
                               stdin=subprocess.DEVNULL, timeout=30)
        except FileNotFoundError:
            raise TmuxError(f"{self.executable} is not installed") from None
        if check and p.returncode != 0:
            raise TmuxError((p.stderr or p.stdout).strip() or f"tmux {args[0]} failed ({p.returncode})")
        return p

    def socket_path(self) -> Path:
        """Where the server's socket is: `$TMUX_TMPDIR/tmux-<uid>/<socket>`, where `tmux -L` has it."""
        base = self.env.get("TMUX_TMPDIR") or "/tmp"
        # tmux resolves links in the directory (macOS: /tmp), and `$TMUX` names the resolved path.
        return Path(os.path.realpath(base)) / f"tmux-{os.getuid()}" / self.socket

    def running(self) -> bool:
        if not self.socket_path().exists():
            return False
        return self.run("list-sessions", "-F", "#{session_name}", check=False).returncode == 0

    def start_server(self) -> bool:
        """Start the server with dasteam's configuration unless it runs; True when started here."""
        if self.running():
            return False
        self._make_socket_dir()
        argv = [*systemd_user_scope(), *self.argv("-f", str(CONF), "start-server")]
        p = subprocess.run(argv, env=self.env, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=30)
        if p.returncode != 0 or not self.running():
            raise TmuxError(f"could not start the tmux server: {(p.stderr or p.stdout).strip() or p.returncode}")
        return True

    def _make_socket_dir(self) -> None:
        """Create the socket's directory, or check that it is this user's alone: tmux does both only
        for a socket given by name."""
        directory = self.socket_path().parent
        try:
            directory.mkdir(mode=0o700, exist_ok=True)
            st = directory.lstat()
        except OSError as e:
            raise TmuxError(f"could not start the tmux server: {e}") from None
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or st.st_mode & stat.S_IRWXO:
            raise TmuxError(f"could not start the tmux server: {directory} is not a directory of this user alone")

    def kill_server(self) -> None:
        self.run("kill-server", check=False)
        self._unlink_dead_socket()

    def _unlink_dead_socket(self) -> None:
        """Unlink a dead Unix socket inode left behind by `kill-server` (e.g. Linux tmux 3.4),
        only after confirming the path is a socket owned by this user and its server is not running."""
        path = self.socket_path()
        try:
            st = path.lstat()
        except OSError:
            return
        if not stat.S_ISSOCK(st.st_mode) or st.st_uid != os.getuid():
            return
        deadline = time.monotonic() + 1.0
        while self.running():
            if time.monotonic() >= deadline:
                return
            time.sleep(0.05)
        try:
            st_now = path.lstat()
            if not stat.S_ISSOCK(st_now.st_mode) or (st_now.st_dev, st_now.st_ino) != (st.st_dev, st.st_ino):
                return
            path.unlink()
        except OSError:
            pass

    def panes(self) -> dict[str, Pane]:
        """The pane of each session, by session name; empty when the server does not run.

        Makes the server reap a CLI it missed: a tmux built with libutempter can lose the
        SIGCHLD of a pane's process that ends as its pane closes (tmux 3.4), which leaves the
        pane dead with neither exit status nor signal and its process a zombie, so a stop would
        find the CLI still there. A SIGCHLD to the server, harmless otherwise, ends that."""
        if not self.socket_path().exists():
            return {}
        p = self.run("list-panes", "-a", "-F", _PANE_FORMAT, check=False)
        if p.returncode != 0:
            return {}
        out: dict[str, Pane] = {}
        for line in p.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) != 8 or parts[0] in out:
                continue
            if parts[1] == "1" and not parts[2] and not parts[6] and (server := _int(parts[7])):
                with suppress(OSError):
                    os.kill(server, signal.SIGCHLD)
            act = _int(parts[4])
            out[parts[0]] = Pane(parts[0], parts[1] == "1", _int(parts[2]) if parts[1] == "1" else None,
                                 _int(parts[3]), float(act) if act else None, _int(parts[5]) or 0)
        return out

    def session_name(self, name: str) -> str | None:
        """The session named `name` without regard to case (session names are case-sensitive)."""
        low = name.lower()
        return next((s for s in self.panes() if s.lower() == low), None)

    def new_session(self, name: str, cwd: str, argv: list[str], *, env: Mapping[str, str] | None = None) -> None:
        """A detached session `name` whose one window runs `argv` in `cwd`."""
        extra = [x for k, v in (env or {}).items() for x in ("-e", f"{k}={v}")]
        self.run("new-session", "-d", "-s", name, "-c", cwd, "-x", "200", "-y", "50", *extra, "--", *argv)

    def new_shell(self, name: str, cwd: str) -> None:
        """A detached session `name` whose one window runs what tmux runs in a new window by
        default (`default-command`, unset: a login shell of `default-shell`) in `cwd`. Unlike a
        member's, its window goes when the shell exits (`remain-on-exit off`), and the session
        with it; set in the same command, before tmux could see the shell end."""
        self.run("new-session", "-d", "-s", name, "-c", cwd, "-x", "200", "-y", "50", ";",
                 "set-option", "-w", "-t", f"={name}:", "remain-on-exit", "off")

    def server_env(self, key: str) -> str | None:
        """`key` in the server's global environment; None when it is not set there."""
        p = self.run("show-environment", "-g", key, check=False)
        line = p.stdout.strip()
        return line.split("=", 1)[1] if p.returncode == 0 and line.startswith(f"{key}=") else None

    def respawn(self, name: str, cwd: str, argv: list[str], *, env: Mapping[str, str] | None = None) -> None:
        """Run `argv` again in session `name`'s pane, whose process has ended."""
        extra = [x for k, v in (env or {}).items() for x in ("-e", f"{k}={v}")]
        self.run("respawn-pane", "-t", f"={name}:", "-c", cwd, *extra, "--", *argv)

    def kill_session(self, name: str) -> None:
        self.run("kill-session", "-t", f"={name}", check=False)

    def attach_argv(self, name: str) -> list[str]:
        """The command line of a client attached to session `name` (exactly that name)."""
        return self.argv("attach-session", "-t", f"={name}")

    def screen(self, name: str) -> str | None:
        """The visible screen of session `name`'s pane (no scrollback history), read-only;
        None when the pane cannot be read. Never sends keys."""
        p = self.run("capture-pane", "-p", "-t", f"={name}:", check=False)
        return p.stdout if p.returncode == 0 else None
