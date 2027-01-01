# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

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
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from pathlib import Path

from ..platform import session_cgroup

# The socket of a team made while a host had one team: its server keeps it until it next starts
# (`Managed.start_server`). The store records each team's socket (`managed_teams.socket`).
SOCKET = "dasteam"
SOCKET_TOPIC_MAX = 32  # a Unix socket's whole path has at most 103 bytes (macOS)
CONF = Path(__file__).with_name("tmux.conf")
# Printable separator for tmux `-F` and `display-message -p` formats; avoids `\t` (some builds rewrite control chars).
FIELD_SEP = "|"
# The user option of a plain shell's session that keeps the SSH host it logs in to
# (`Tmux.new_shell`); on any other session it is not set and reads empty.
HOST_OPTION = "@dasteam_host"
# Runs an SSH login, given as this script's arguments, and ends with it. On SSH's own failure (exit
# status 255) what ssh said stays on the screen until Enter. A pane that tmux keeps after its process
# (`remain-on-exit`) would not do: tmux writes its note on the last line, and a client smaller than the
# window then shows that end of it, with ssh's lines scrolled away.
SSH_LOGIN_SCRIPT = """"$@"
status=$?
[ "$status" -eq 255 ] || exit "$status"
printf '\\n%s\\n' 'ssh ended with an error (255). Enter closes this terminal.'
read -r _
exit 255"""
# What `list-panes` reports per pane, `|`-separated (a session has one window with one pane).
_PANE_FORMAT = FIELD_SEP.join((
    "#{session_name}", "#{pane_dead}", "#{pane_dead_status}", "#{pane_pid}", "#{window_activity}",
    "#{session_attached}", "#{pane_dead_signal}", "#{pid}", f"#{{{HOST_OPTION}}}",
))
# Non-control client count lookup (`list-clients`): excludes bridge control-mode clients from `Pane.attached`.
_CLIENT_FORMAT = f"#{{client_session}}{FIELD_SEP}#{{client_control_mode}}"
# Server-wide subscription format evaluated by a read-only tmux control-mode client (`refresh-client -B`).
# Reports changes across attached and unattached sessions without raw terminal byte flooding.
_CONTROL_SUB_NAME = "all"
_CONTROL_SUB_FORMAT = (
    "#{S:#{session_name}=#{pane_id}|#{pane_dead}|#{pane_dead_status}|"
    "#{window_activity}|#{history_size}|#{cursor_x}|#{cursor_y};}"
)
_CONTROL_SUB_CMD = (
    f"refresh-client -B '{_CONTROL_SUB_NAME}::{_CONTROL_SUB_FORMAT}'\n"
    f"display-message -p '{_CONTROL_SUB_FORMAT}'\n"
)
_CONTROL_FAIL_BACKOFF_S = 10.0
_CONTROL_EMPTY_BACKOFF_S = 0.5


class TmuxError(RuntimeError):
    pass


@dataclass(frozen=True)
class Pane:
    """A member session's pane: whether its CLI runs, its exit status once it ended, the process
    tmux started in it, when it last showed output, and how many clients view it; `host`: the SSH
    host a plain shell logs in to, None for every other session."""

    session: str
    dead: bool
    status: int | None
    pid: int | None
    activity: float | None
    attached: int
    host: str | None = None

    def as_dict(self) -> dict[str, object]:
        out: dict[str, object] = {
            "session": self.session, "running": not self.dead, "exit_status": self.status, "pid": self.pid,
            "activity": self.activity, "attached": self.attached}
        return out if self.host is None else {**out, "host": self.host}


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
        session_cgroup.leave()  # run by a member, it would hold every team member in that session's limits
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
            parts = line.split(FIELD_SEP)
            if len(parts) != 9 or parts[0] in out:
                continue
            if parts[1] == "1" and not parts[2] and not parts[6] and (server := _int(parts[7])):
                with suppress(OSError):
                    os.kill(server, signal.SIGCHLD)
            act = _int(parts[4])
            out[parts[0]] = Pane(parts[0], parts[1] == "1", _int(parts[2]) if parts[1] == "1" else None,
                                 _int(parts[3]), float(act) if act else None, _int(parts[5]) or 0, parts[8] or None)
        if any(pane.attached > 0 for pane in out.values()):
            cp = self.run("list-clients", "-F", _CLIENT_FORMAT, check=False)
            if cp.returncode == 0:
                clines = cp.stdout.splitlines()
                if not clines or all(len(line.split(FIELD_SEP)) == 2 for line in clines):
                    non_ctrl: dict[str, int] = {}
                    for cline in clines:
                        sname, is_ctrl = cline.split(FIELD_SEP)
                        if is_ctrl != "1":
                            non_ctrl[sname] = non_ctrl.get(sname, 0) + 1
                    for sname, pane in list(out.items()):
                        attached = non_ctrl.get(sname, 0)
                        if pane.attached != attached:
                            out[sname] = replace(pane, attached=attached)
        return out

    def session_name(self, name: str) -> str | None:
        """The session named `name` without regard to case (session names are case-sensitive)."""
        low = name.lower()
        return next((s for s in self.panes() if s.lower() == low), None)

    def new_session(self, name: str, cwd: str, argv: list[str], *, env: Mapping[str, str] | None = None) -> None:
        """A detached session `name` whose one window runs `argv` in `cwd`."""
        extra = [x for k, v in (env or {}).items() for x in ("-e", f"{k}={v}")]
        self.run("new-session", "-d", "-s", name, "-c", cwd, "-x", "200", "-y", "50", *extra, "--", *argv)

    def new_shell(self, name: str, cwd: str, *, host: str | None = None, argv: Sequence[str] = ()) -> None:
        """A detached session `name` whose one window runs what tmux runs in a new window by
        default (`default-command`, unset: a login shell of `default-shell`) in `cwd`. Unlike a
        member's, its window goes when the shell exits (`remain-on-exit off`), and the session
        with it; set in the same command, before tmux could see the shell end.

        With `host` the window runs `argv` instead, an SSH login to that host (through the fixed
        SSH_LOGIN_SCRIPT, whose arguments it is), and the session keeps the host (HOST_OPTION)."""
        command = [] if host is None else ["--", "/bin/sh", "-c", SSH_LOGIN_SCRIPT, "ssh-login", *argv]
        keep = [] if host is None else [";", "set-option", "-t", f"={name}:", HOST_OPTION, host]
        self.run("new-session", "-d", "-s", name, "-c", cwd, "-x", "200", "-y", "50", *command, ";",
                 "set-option", "-w", "-t", f"={name}:", "remain-on-exit", "off", *keep)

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

    def attach_argv(self, name: str, *, flags: str | None = None) -> list[str]:
        """The command line of a client attached to session `name` (exactly that name)."""
        extra = ("-f", flags) if flags else ()
        return self.argv("attach-session", "-t", f"={name}", *extra)

    def has_client(self, name: str) -> bool:
        """Whether at least one non-control client is currently attached to session `name`."""
        if not self.socket_path().exists():
            return False
        p = self.run("list-clients", "-t", f"={name}", "-F", "#{client_control_mode}", check=False)
        return p.returncode == 0 and any(line.strip() != "1" for line in p.stdout.splitlines() if line.strip())

    def screen(self, name: str) -> str | None:
        """The visible screen of session `name`'s pane (no scrollback history), read-only;
        None when the pane cannot be read. Never sends keys."""
        p = self.run("capture-pane", "-p", "-t", f"={name}:", check=False)
        return p.stdout if p.returncode == 0 else None

    def alternate_on(self, name: str) -> bool | None:
        """Whether session `name`'s pane is on the alternate screen (`alternate_on == 1`);
        None when the pane cannot be queried."""
        p = self.run("display-message", "-p", "-t", f"={name}:", "#{alternate_on}", check=False)
        if p.returncode != 0:
            return None
        val = p.stdout.strip()
        if val == "1":
            return True
        if val == "0":
            return False
        return None

    def leave_copy_mode(self, name: str) -> bool:
        """Leave copy mode on session `name`'s pane if `pane_in_mode` is 1, so subsequent
        input reaches the program instead of copy mode. Returns True when cancelled."""
        p = self.run("display-message", "-p", "-t", f"={name}:", "#{pane_in_mode}", check=False)
        if p.returncode != 0 or p.stdout.strip() != "1":
            return False
        self.run("send-keys", "-t", f"={name}:", "-X", "cancel", check=False)
        return True

    def send_answer_keys(self, name: str, keys: list[str]) -> bool:
        """Send a question-card key sequence to session `name`'s pane.

        Special tmux key names (`Down`, `Up`, `Enter`, `Space`) are sent as keys;
        every other string is sent literally (`-l --`) so free text is never parsed as flags or keys.
        Returns True when every step succeeded.
        """
        special = {"Down", "Up", "Enter", "Space"}
        target = f"={name}:"
        for key in keys:
            if key in special:
                p = self.run("send-keys", "-t", target, key, check=False)
            else:
                p = self.run("send-keys", "-t", target, "-l", "--", key, check=False)
            if p.returncode != 0:
                return False
        return True

    def scroll(self, name: str, lines: int) -> bool:
        """Scroll session `name`'s pane by `lines` (negative = up into history, positive = down
        toward live output) using `copy-mode -e` so scrolling back to the bottom exits copy mode.
        Skips panes in the alternate screen (`alternate_on == 1`). Returns True when scrolled."""
        if not lines:
            return False
        p = self.run(
            "display-message", "-p", "-t", f"={name}:", f"#{{alternate_on}}{FIELD_SEP}#{{pane_in_mode}}",
            check=False,
        )
        if p.returncode != 0:
            return False
        parts = p.stdout.strip().split(FIELD_SEP)
        if len(parts) != 2:
            return False
        alt_on, in_mode = parts
        if alt_on == "1":
            return False
        count = abs(int(lines))
        if lines < 0:
            if in_mode != "1":
                self.run("copy-mode", "-e", "-t", f"={name}:", check=False)
            self.run("send-keys", "-t", f"={name}:", "-X", "-N", str(count), "scroll-up", check=False)
        else:
            if in_mode != "1":
                return False
            self.run("send-keys", "-t", f"={name}:", "-X", "-N", str(count), "scroll-down", check=False)
        return True


def _parse_subscription_snapshot(payload: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in payload.split(";"):
        if not item:
            continue
        name, sep, sig = item.partition("=")
        if sep and name:
            out[name] = sig
    return out


class TmuxControlWatcher:
    """One read-only tmux control-mode client (`-C attach-session -r -f read-only,ignore-size,no-output`)
    subscribed to server-wide pane state (`refresh-client -B`). Tracks per-session pane signature
    changes across attached and unattached sessions, never affects window sizing, never streams raw
    pane output bytes, and never sends keys."""

    def __init__(
        self,
        tmux: Tmux,
        *,
        on_event: Callable[[], None] | None = None,
        fail_backoff_s: float = _CONTROL_FAIL_BACKOFF_S,
    ) -> None:
        self.tmux = tmux
        self.socket_path = tmux.socket_path()
        self._on_event = on_event
        self._fail_backoff_s = float(fail_backoff_s)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._proc: subprocess.Popen[str] | None = None
        self._thread: threading.Thread | None = None
        self._subscribed = False
        self._ever_subscribed_this_conn = False
        self._retry_after = 0.0
        self._last_snapshot: dict[str, str] | None = None
        self._seen_sessions: set[str] = set()
        self._pending_changed: set[str] = set()
        self._pending_removed: set[str] = set()
        self._pending_structural = False

    @property
    def connected(self) -> bool:
        with self._lock:
            return self._subscribed and self._proc is not None and self._proc.poll() is None

    def ensure_connected(self) -> bool:
        """Start the control-mode client unless one is already running or backed off."""
        if self._stop.is_set() or not self.socket_path.exists():
            return False
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return self._subscribed
            old_thread = self._thread
            self._thread = None
            if time.monotonic() < self._retry_after:
                return False
        if old_thread is not None:
            old_thread.join(timeout=1.0)
        if self._stop.is_set():
            return False

        env = {k: v for k, v in self.tmux.env.items() if k != "TMUX"}
        argv = self.tmux.argv("-C", "attach-session", "-r", "-f", "read-only,ignore-size,no-output")
        try:
            proc = subprocess.Popen(
                argv,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
            )
        except OSError:
            with self._lock:
                self._retry_after = time.monotonic() + self._fail_backoff_s
            return False

        with self._lock:
            if not self._stop.is_set():
                self._proc = proc
                self._subscribed = False
                self._ever_subscribed_this_conn = False
                thread = threading.Thread(
                    target=self._reader_loop,
                    args=(proc,),
                    name=f"tmux-control-{self.tmux.socket}",
                    daemon=True,
                )
                self._thread = thread
                thread.start()
                return False

        self._terminate_proc(proc)
        self._close_proc_pipes(proc)
        return False

    def drain(self) -> tuple[frozenset[str], frozenset[str], bool, frozenset[str]]:
        """Return and clear pending `(changed, removed, structural)` plus the latest known sessions."""
        with self._lock:
            changed = frozenset(self._pending_changed)
            removed = frozenset(self._pending_removed)
            structural = self._pending_structural
            seen = frozenset(self._seen_sessions)
            self._pending_changed.clear()
            self._pending_removed.clear()
            self._pending_structural = False
        return changed, removed, structural, seen

    def _handle_snapshot(self, current: dict[str, str]) -> None:
        with self._lock:
            prev = self._last_snapshot
            first_ever = prev is None
            if prev is None:
                changed: set[str] = set()
                removed: set[str] = set()
                structural = False
            else:
                changed = {s for s, sig in current.items() if prev.get(s) != sig}
                removed = set(prev) - set(current)
                structural = bool(removed) or any(s not in prev for s in current)
                if not structural:
                    for s in changed:
                        old_dead = (prev[s].split("|")[1:2] or [""])[0]
                        new_dead = (current[s].split("|")[1:2] or [""])[0]
                        if old_dead != new_dead:
                            structural = True
                            break
            self._last_snapshot = current
            self._subscribed = True
            self._ever_subscribed_this_conn = True
            self._seen_sessions = set(current)
            if changed:
                self._pending_changed.update(changed)
            if removed:
                self._pending_removed.update(removed)
            if structural:
                self._pending_structural = True
            notify = first_ever or bool(changed or removed or structural)
        if notify and self._on_event is not None:
            self._on_event()

    def _reader_loop(self, proc: subprocess.Popen[str]) -> None:
        in_block = False
        block_flags = ""
        block_lines: list[str] = []
        cmd_blocks_done = 0
        sub_error = False
        empty_server_error = False
        prefix = f"%subscription-changed {_CONTROL_SUB_NAME} "
        try:
            assert proc.stdin is not None and proc.stdout is not None
            try:
                proc.stdin.write(_CONTROL_SUB_CMD)
                proc.stdin.flush()
            except (OSError, ValueError):
                return

            for raw_line in proc.stdout:
                if self._stop.is_set():
                    break
                line = raw_line.rstrip("\r\n")
                if not line:
                    continue
                if line.startswith("%begin "):
                    parts = line.split()
                    in_block = True
                    block_flags = parts[3] if len(parts) >= 4 else ""
                    block_lines.clear()
                    continue
                if line.startswith("%end "):
                    in_block = False
                    if block_flags == "1":
                        cmd_blocks_done += 1
                        if cmd_blocks_done == 2 and not self._subscribed:
                            payload = "\n".join(block_lines).strip()
                            self._handle_snapshot(_parse_subscription_snapshot(payload))
                    block_lines.clear()
                    block_flags = ""
                    continue
                if line.startswith("%error "):
                    in_block = False
                    if any("no sessions" in bl.lower() for bl in block_lines):
                        empty_server_error = True
                    block_lines.clear()
                    block_flags = ""
                    if not self._subscribed:
                        sub_error = True
                        break
                    continue
                if in_block:
                    block_lines.append(line)
                    continue
                if line.startswith("%exit"):
                    break
                if line.startswith("%sessions-changed"):
                    with self._lock:
                        self._pending_structural = True
                    if self._on_event is not None:
                        self._on_event()
                    continue
                if line.startswith(prefix):
                    idx = line.find(" : ")
                    if idx != -1:
                        payload = line[idx + 3:]
                    elif line.endswith(" :"):
                        payload = ""
                    else:
                        continue
                    self._handle_snapshot(_parse_subscription_snapshot(payload))
        except (OSError, ValueError):
            pass
        finally:
            self._terminate_proc(proc)
            self._close_proc_pipes(proc)
            with self._lock:
                was_subscribed = self._ever_subscribed_this_conn
                if self._proc is proc:
                    self._proc = None
                self._subscribed = False
                if was_subscribed:
                    self._last_snapshot = {}
                    self._seen_sessions.clear()
                    self._pending_structural = True
                elif not self._stop.is_set():
                    delay = _CONTROL_EMPTY_BACKOFF_S if empty_server_error else (
                        self._fail_backoff_s if sub_error else _CONTROL_FAIL_BACKOFF_S
                    )
                    self._retry_after = time.monotonic() + delay
            if not self._stop.is_set() and was_subscribed and self._on_event is not None:
                self._on_event()

    @staticmethod
    def _terminate_proc(proc: subprocess.Popen[str]) -> None:
        if proc.stdin is not None:
            with suppress(OSError, ValueError):
                proc.stdin.close()
        if proc.poll() is None:
            try:
                proc.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                with suppress(OSError):
                    proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    with suppress(OSError):
                        proc.kill()
                    with suppress(subprocess.TimeoutExpired, OSError):
                        proc.wait(timeout=2.0)

    @staticmethod
    def _close_proc_pipes(proc: subprocess.Popen[str]) -> None:
        for pipe in (proc.stdin, proc.stdout, proc.stderr):
            if pipe is not None:
                with suppress(OSError, ValueError):
                    pipe.close()

    def stop(self) -> None:
        self._stop.set()
        with self._lock:
            proc = self._proc
            thread = self._thread
        if proc is not None:
            self._terminate_proc(proc)
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        with self._lock:
            self._proc = None
            self._thread = None
            self._subscribed = False
