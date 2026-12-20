"""`dasteam managed serve`: the terminal bridge of a managed team's host.

It attaches WebSocket connections to member sessions (`/attach/<NAME>`: a tmux client in a new
pseudo-terminal, bytes relayed both ways, resize messages applied), runs the lifecycle controls
and `add` with the code of the `dasteam managed` commands (`/control/<NAME>`, `/add`), serves
the files a member's terminal names, read-only (`/file/<NAME>?path=...`: text; `/raw/<NAME>`: the
images a Markdown file shows; `/list/<NAME>`: a directory, for the file explorer), lists host
subdirectory names for the add-member picker (`/dirs`), opens, attaches and closes plain shells,
which are no members (`/shells`, `/shells/<N>`, `/shells/<N>/close`), and publishes the host's state every
STATE_INTERVAL_S, with whether the code it runs is still its checkout's (`Bridge.code_state`). It
never starts the tmux server: it holds only tmux clients, so restarting it detaches viewers and
nothing else. Every request carries the team's bridge token (`Authorization: Bearer ...`).
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import re
import secrets
import signal
import stat
import struct
import subprocess
import sys
import termios
import threading
import pty
import urllib.parse
from collections.abc import Callable, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from ..config import DasteamConfig, load_config
from ..util import Conflict, NotFound, StoreBusy, UsageError, now_ts, serve_until_signalled
from . import websocket
from .team import CONTROLS, MOVE_WAIT_S, STATE_INTERVAL_S, Managed, shell_session
from .tmux import TmuxError

DEFAULT_LISTEN = "127.0.0.1:8767"
BODY_MAX = 65536
# The bytes of a file the board shows; the rest is cut off.
FILE_MAX = 1 << 20
# The images a Markdown file shows (`/raw/<NAME>`), by extension, and their largest size.
RAW_TYPES = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
             ".webp": "image/webp", ".svg": "image/svg+xml"}
RAW_MAX = 10 << 20
# The entries of a directory the explorer shows; the rest are cut off.
LIST_MAX = 5000
# The subdirectory names one add-member picker listing shows.
DIR_LIST_MAX = 200
# What an image may do when opened by itself: nothing (an SVG runs no script, loads nothing).
RAW_CSP = "default-src 'none'; style-src 'unsafe-inline'; sandbox"
# Make the pseudo-terminal the controlling terminal of the tmux client (so it gets SIGWINCH on a
# resize), then become the client.
_CTTY = "import fcntl, os, sys, termios; fcntl.ioctl(0, termios.TIOCSCTTY, 0); os.execvp(sys.argv[1], sys.argv[1:])"
WILDCARD_HOSTS = ("", "0.0.0.0", "::")
# A plain shell's routes, by its number: `/shells/<N>` (its terminal), `/shells/<N>/close`.
SHELL_PATH = r"/shells/([1-9][0-9]{0,5})"


def ignore_size(tty: str, active: bool, refresh: Callable[..., Any]) -> None:
    """Size this client only while its page is active, using tmux's real client identifier."""
    refresh("refresh-client", "-t", tty, "-f", "!ignore-size" if active else "ignore-size")


def lock_name(host: str) -> str:
    """One bridge per host: it serves that host's tmux server."""
    return f"managed-{host}.lock"


def parse_listen(spec: str, source: str = "[managed] listen") -> tuple[str, int]:
    """The address and port `spec` names; `source` is where it was given, for the error."""
    m = re.fullmatch(r"(?:\[([^\]]+)\]|([^:]*)):(\d+)|(\d+)", spec.strip())
    if not m:
        raise UsageError(f"{source} takes PORT or HOST:PORT, not {spec!r}")
    host = m.group(1) if m.group(1) is not None else (m.group(2) if m.group(2) is not None else "127.0.0.1")
    if host in WILDCARD_HOSTS:
        raise UsageError(f"{source}: the bridge listens on localhost or one address (the host's tailnet "
                         "address), never on all interfaces")
    return host, int(m.group(3) or m.group(4))


def configured_listen(managed: Mapping[str, Any], host: str) -> str:
    """Where the bridge of `host` (its managed host key) listens: `[managed.hosts.<host>] listen`,
    else `[managed] listen`, else DEFAULT_LISTEN. The address taken is checked here, so a bad one
    is a config error naming its table; entries of other hosts are not read."""
    hosts = managed.get("hosts", {})
    if not isinstance(hosts, Mapping):
        raise UsageError("[managed.hosts] must be a table of host tables")
    entry = hosts.get(host, {})
    if not isinstance(entry, Mapping):
        raise UsageError(f"[managed.hosts.{host}] must be a table")
    for source, value in ((f"[managed.hosts.{host}] listen", entry.get("listen")),
                          ("[managed] listen", managed.get("listen"))):
        if value is not None and str(value) != "":
            parse_listen(str(value), source)
            return str(value)
    return DEFAULT_LISTEN


def code_files() -> dict[str, tuple[int, int]]:
    """The source files of the dasteam modules this process has loaded, each with its
    modification time and size: what the process runs, as long as the files keep them."""
    files = {}
    for name, module in list(sys.modules.items()):
        path = getattr(module, "__file__", None)
        if (name == "dasteam" or name.startswith("dasteam.")) and path:
            try:
                st = os.stat(path)
            except OSError:
                continue
            files[path] = (st.st_mtime_ns, st.st_size)
    return files


def set_size(fd: int, cols: int, rows: int) -> None:
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", max(1, rows), max(1, cols), 0, 0))


class Bridge:
    def __init__(self, store: Any, config: DasteamConfig, *, managed: Managed | None = None,
                 interval_s: float = STATE_INTERVAL_S) -> None:
        self.store = store
        self.config = config
        self.mg = managed or Managed(store, config)
        self.interval_s = interval_s
        self.team: dict[str, Any] | None = None
        self.url: str | None = None
        self.stop = threading.Event()
        self._controls: dict[str, threading.Lock] = {}
        self._controls_lock = threading.Lock()
        self._shells_lock = threading.Lock()
        self.started = now_ts()
        self.code = code_files()  # the code this process runs, as it started
        self.config_mtime = self._config_mtime()
        self.refresh()

    def _config_mtime(self) -> int | None:
        try:
            return (self.config.home / "config.toml").stat().st_mtime_ns
        except OSError:
            return None

    def reload_config(self) -> None:
        """Read `[managed]` again when config.toml changed, so that an add checks its execution
        host against the SSH hosts configured now, as the dashboard offers them. A file that does
        not load (half written) keeps the configuration in use."""
        mtime = self._config_mtime()
        if mtime == self.config_mtime:
            return
        try:
            current = load_config(home=self.config.home, allow_unsafe_fs=self.config.allow_unsafe_fs)
        except Exception as e:
            print(f"dasteam managed serve: config.toml: {e}", file=sys.stderr, flush=True)
            return
        self.config_mtime = mtime
        self.config.managed = current.managed

    def code_state(self) -> dict[str, Any]:
        """Whether the code this bridge runs is still its checkout's: `current` is false once a
        loaded source file changed (an update of the checkout), and the bridge needs a restart
        (`dasteam restart serve`) to serve the dashboard of the new code."""
        return {"current": code_files().items() >= self.code.items(), "started": self.started}

    def refresh(self) -> None:
        """Read the host's team again (it may be created, re-created or destroyed meanwhile) and
        record where this bridge listens in it; and the configuration, when it changed."""
        self.reload_config()
        team = self.store.managed_team(host=self.mg.host)
        if team is not None and self.url and team.get("bridge_url") != self.url:
            team = self.store.update_managed_team(host=self.mg.host, bridge_url=self.url)
        self.team = team

    def publish(self) -> None:
        self.refresh()
        if self.team is not None:
            self.mg.publish_state(code=self.code_state())

    def run_publisher(self) -> None:
        while not self.stop.is_set():
            try:
                self.publish()
            except StoreBusy:
                pass
            except Exception as e:  # never let one bad tick end the bridge
                print(f"dasteam managed serve: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            self.stop.wait(self.interval_s)

    def authorized(self, header: str | None) -> bool:
        team = self.team
        if team is None:
            return False
        given = (header or "").removeprefix("Bearer ").strip()
        return bool(given) and secrets.compare_digest(given, str(team["bridge_token"]))

    def control_lock(self, name: str) -> threading.Lock:
        with self._controls_lock:
            return self._controls.setdefault(name.lower(), threading.Lock())

    def control(self, name: str, action: str, fresh: bool) -> dict[str, Any]:
        """Start, stop, restart, reset or remove a member, one control at a time per member (`fresh`:
        of start and restart). Removal uses the managed command's own retirement check, never force."""
        if action not in CONTROLS:
            raise UsageError(f"unknown control {action!r} ({', '.join(CONTROLS)})")
        lock = self.control_lock(name)
        if not lock.acquire(blocking=False):
            raise Conflict(f"a control of {name} is running")
        try:
            if action == "remove":
                return self.mg.remove(name)  # deliberately no force: remove keeps its active-session refusal
            if action == "stop":
                return self.mg.stop(name)
            if action == "reset":
                return self.mg.reset(name, start_server=False)
            return getattr(self.mg, action)(name, fresh=fresh, start_server=False)
        finally:
            lock.release()

    def open_shell(self) -> dict[str, Any]:
        """A new plain shell (`Managed.open_shell`), one open at a time, so each takes its own number."""
        with self._shells_lock:
            return self.mg.open_shell()

    def close_shell(self, number: int, force: bool) -> dict[str, Any]:
        with self._shells_lock:
            return self.mg.close_shell(number, force=force)

    def add(self, req: dict[str, Any]) -> dict[str, Any]:
        args = req.get("args") or []
        if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
            raise UsageError("args is a list of strings")
        fields = {k: req.get(k) for k in ("name", "cli", "role", "cwd", "model", "prompt", "proxy", "host")}
        if not all(isinstance(fields[k], str) and fields[k] for k in ("cli", "role", "cwd")):
            raise UsageError("cli, role and cwd are required")
        if any(fields[k] is not None and not isinstance(fields[k], str)
               for k in ("name", "model", "prompt", "proxy", "host")):
            raise UsageError("name, model, prompt, proxy and host are strings or null")
        wait = req.get("wait_s", MOVE_WAIT_S)
        if not isinstance(wait, (int, float)) or not 0 <= wait <= MOVE_WAIT_S * 6:
            raise UsageError("wait_s is a number of seconds")

        def add(name: str | None) -> dict[str, Any]:
            return self.mg.add(name, cli=str(fields["cli"]), role=str(fields["role"]), cwd=str(fields["cwd"]),
                               model=fields["model"] or None, prompt=fields["prompt"] or None, args=args,
                               proxy=fields["proxy"] or None, host=fields["host"],
                               start_server=False, wait_s=float(wait))

        name = str(fields["name"] or "").strip()
        if not name:  # the model names it: a new name, which no control can be running on
            return add(None)
        lock = self.control_lock(name)
        if not lock.acquire(blocking=False):
            raise Conflict(f"a control of {name} is running")
        try:
            return add(name)
        finally:
            lock.release()

    def resolve(self, name: str, path: str) -> Path:
        """`path` absolute, `~`-relative, or relative to member `name`'s working directory (empty:
        that directory). The bridge reads nothing the member's own shell could not, so no further
        root confines it."""
        if "\0" in path:
            raise UsageError("invalid path")
        cwd = Path(self.mg.member(name)["cwd"])
        p = Path(os.path.expanduser(path)) if path else cwd
        return p if p.is_absolute() else cwd / p

    def listing(self, name: str, path: str) -> dict[str, Any]:
        """A directory's entries, directories first, each with its size if a file."""
        d = self.resolve(name, path)
        try:
            found = list(os.scandir(d))
        except NotADirectoryError as e:
            raise UsageError(f"{d} is not a directory") from e
        except OSError as e:
            raise NotFound(f"{d}: {e.strerror}") from e
        entries = []
        for e in found:
            try:
                is_dir = e.is_dir()
                size = None if is_dir else e.stat().st_size
            except OSError:  # a broken link, or one removed meanwhile
                is_dir, size = False, None
            entries.append({"name": e.name, "dir": is_dir, "size": size})
        entries.sort(key=lambda x: (not x["dir"], x["name"].casefold()))
        return {"path": str(d), "entries": entries[:LIST_MAX], "truncated": len(entries) > LIST_MAX}

    def directories(self, path: str) -> dict[str, Any]:
        """Subdirectory names for the add-member picker, without following symbolic links.

        Opening each component relative to its parent keeps the whole walk inside real directories
        the bridge's user can read. The entry scan never stats a symlink target or reads a file.
        """
        if "\0" in path:
            raise UsageError("invalid path")
        p = Path(path) if path else Path.home()
        if not p.is_absolute():
            raise UsageError("an absolute directory path is required")
        p = Path(os.path.normpath(p))
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd: int | None = None
        try:
            fd = os.open(os.sep, flags)
            for part in p.parts[1:]:
                next_fd = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = next_fd
            entries: list[str] = []
            with os.scandir(fd) as found:
                for entry in found:
                    try:
                        if not entry.is_dir(follow_symlinks=False):
                            continue
                    except OSError:  # one removed meanwhile does not end the listing
                        continue
                    entries.append(entry.name)
            entries.sort(key=str.casefold)
            return {"host": self.mg.host, "path": str(p), "parent": None if p.parent == p else str(p.parent),
                    "entries": entries[:DIR_LIST_MAX], "truncated": len(entries) > DIR_LIST_MAX}
        except OSError as e:
            if e.errno in (errno.ENOTDIR, errno.ELOOP):
                raise UsageError(f"{p} is not a directory without symbolic links") from e
            raise NotFound(f"{p}: {e.strerror}") from e
        finally:
            if fd is not None:
                os.close(fd)

    def read(self, name: str, path: str, limit: int) -> tuple[Path, int, bytes]:
        """A file a member's terminal names, read-only (`resolve`): its path, size, and first
        `limit` + 1 bytes."""
        if not path:
            raise UsageError("a file path is required")
        p = self.resolve(name, path)
        try:
            st = p.stat()
            if not stat.S_ISREG(st.st_mode):
                raise UsageError(f"{p} is not a file")
            with p.open("rb") as f:
                return p, st.st_size, f.read(limit + 1)
        except OSError as e:
            raise NotFound(f"{p}: {e.strerror}") from e

    def file(self, name: str, path: str) -> dict[str, Any]:
        """A text file: at most its first FILE_MAX bytes."""
        p, size, data = self.read(name, path, FILE_MAX)
        if b"\0" in data[:8192]:
            raise UsageError(f"{p} is not a text file")
        return {"path": str(p), "size": size, "truncated": len(data) > FILE_MAX,
                "text": data[:FILE_MAX].decode("utf-8", "replace")}

    def raw(self, name: str, path: str) -> tuple[str, bytes]:
        """An image, by its extension (RAW_TYPES), of at most RAW_MAX bytes: its type and bytes."""
        ctype = RAW_TYPES.get(Path(path).suffix.lower())
        if ctype is None:
            raise UsageError(f"{path} is not an image ({', '.join(sorted(RAW_TYPES))})")
        p, size, data = self.read(name, path, RAW_MAX)
        if size > RAW_MAX:
            raise UsageError(f"{p} is larger than {RAW_MAX >> 20} MiB")
        return ctype, data

    def attach(self, ws: websocket.WebSocket, session: str, cols: int, rows: int) -> None:
        """Relay a tmux client of `session`, in a new pseudo-terminal, over `ws` until either ends."""
        master, slave = pty.openpty()
        set_size(master, cols, rows)
        env = {k: v for k, v in self.mg.tmux.env.items() if k != "TMUX"}
        env["TERM"] = "xterm-256color"
        client_tty = os.ttyname(slave)
        try:
            proc = subprocess.Popen([sys.executable, "-c", _CTTY, *self.mg.tmux.attach_argv(session)],
                                    stdin=slave, stdout=slave, stderr=slave, env=env, start_new_session=True,
                                    close_fds=True)
        finally:
            os.close(slave)

        def out() -> None:
            try:
                while True:
                    data = os.read(master, 65536)
                    if not data:
                        break
                    ws.send_binary(data)
            except OSError:
                pass
            finally:
                ws.close()

        reader = threading.Thread(target=out, name=f"attach-{session}", daemon=True)
        reader.start()
        websocket.keepalive(ws)  # a dashboard gone silent ends this client too
        active = True  # an older attachment, without an activity message, keeps current behavior
        try:
            while (msg := ws.recv()) is not None:
                opcode, payload = msg
                if opcode == websocket.OP_BINARY:
                    view = memoryview(payload)
                    while view:
                        view = view[os.write(master, view):]
                    continue
                try:
                    ctl = json.loads(payload)
                    if "active" in ctl:
                        if type(ctl["active"]) is not bool:
                            raise TypeError("active must be a boolean")
                        active = ctl["active"]
                        try:
                            ignore_size(client_tty, active, self.mg.tmux.run)
                        except TmuxError as e:  # a detached client must not end this attachment loop
                            print(f"dasteam managed serve: {session} {client_tty}: activity: {e}",
                                  file=sys.stderr, flush=True)
                        continue
                    if not active:
                        continue  # an inactive client never changes the tmux size
                    cols, rows = ctl["resize"]
                    set_size(master, int(cols), int(rows))
                except (ValueError, KeyError, TypeError, OSError):
                    continue  # an unknown control message changes nothing
        except OSError:
            pass
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGHUP)  # this client detaches; the session runs on
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            reader.join(5)
            os.close(master)


def make_handler(bridge: Bridge) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "dasteam-bridge"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            pass

        def _json(self, obj: Any, code: int = 200) -> None:
            body = json.dumps(obj, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _authorized(self) -> bool:
            if bridge.team is None:
                self.close_connection = True
                self._json({"error": f"{bridge.mg.host} has no managed team"}, 503)
                return False
            if not bridge.authorized(self.headers.get("Authorization")):
                self.close_connection = True
                self._json({"error": "bridge token required"}, 403)
                return False
            return True

        def do_GET(self) -> None:  # noqa: N802 (http.server API)
            if not self._authorized():
                return
            path, _, query = self.path.partition("?")
            if path == "/state":
                self._json(bridge.mg.local_state())
                return
            if path == "/dirs":
                want = (urllib.parse.parse_qs(query).get("path") or [""])[0]
                try:
                    self._json(bridge.directories(want))
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            if m := re.fullmatch(r"/(file|raw|list)/([A-Za-z0-9][A-Za-z0-9_-]*)", path):
                want = (urllib.parse.parse_qs(query).get("path") or [""])[0]
                try:
                    if m.group(1) == "file":
                        self._json(bridge.file(m.group(2), want))
                    elif m.group(1) == "list":
                        self._json(bridge.listing(m.group(2), want))
                    else:
                        ctype, data = bridge.raw(m.group(2), want)
                        self.send_response(200)
                        for k, v in (("Content-Type", ctype), ("Content-Length", str(len(data))), ("Cache-Control", "no-store"),
                                     ("X-Content-Type-Options", "nosniff"), ("Content-Security-Policy", RAW_CSP)):
                            self.send_header(k, v)
                        self.end_headers()
                        self.wfile.write(data)
                except NotFound as e:
                    self._json({"error": str(e)}, 404)
                except (UsageError, StoreBusy) as e:
                    self._json({"error": str(e)}, 503 if isinstance(e, StoreBusy) else 400)
                return
            # A member's terminal (`/attach/<NAME>`) or a plain shell's (`/shells/<N>`).
            m = re.fullmatch(r"/attach/([A-Za-z0-9][A-Za-z0-9_-]*)", path)
            shell = re.fullmatch(SHELL_PATH, path)
            if not (m or shell) or not websocket.is_upgrade(self.headers):
                self._json({"error": "not found"}, 404)
                return
            if shell:
                session = shell_session(int(shell.group(1)))
                if session not in bridge.mg.tmux.panes():
                    self._json({"error": f"no plain shell shell-{shell.group(1)}"}, 404)
                    return
            else:
                session = bridge.mg.tmux.session_name(m.group(1))
                if session is None:
                    self._json({"error": f"no session {m.group(1)}"}, 404)
                    return
            params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
            try:
                cols, rows = int(params.get("cols", 80)), int(params.get("rows", 24))
            except ValueError:
                cols, rows = 80, 24
            try:
                ws = websocket.server_accept(self)
            except websocket.WebSocketError as e:
                self._json({"error": str(e)}, e.status or 400)
                return
            bridge.attach(ws, session, cols, rows)

        def do_POST(self) -> None:  # noqa: N802 (http.server API)
            self.close_connection = True
            if not self._authorized():
                return
            path = self.path.split("?", 1)[0]
            try:
                size = int(self.headers.get("Content-Length") or 0)
                if not 0 < size <= BODY_MAX:
                    raise UsageError("empty or too long request")
                req = json.loads(self.rfile.read(size))
                if not isinstance(req, dict):
                    raise UsageError("expected a JSON object")
                if m := re.fullmatch(r"/control/([A-Za-z0-9][A-Za-z0-9_-]*)", path):
                    self._json(bridge.control(m.group(1), str(req.get("action") or ""), bool(req.get("fresh"))))
                elif path == "/add":
                    self._json(bridge.add(req))
                elif path == "/shells":
                    self._json(bridge.open_shell())
                elif m := re.fullmatch(SHELL_PATH + "/close", path):
                    force = req.get("force", False)
                    if not isinstance(force, bool):
                        raise UsageError("force is true or false")
                    self._json(bridge.close_shell(int(m.group(1)), force))
                else:
                    self._json({"error": "not found"}, 404)
            except NotFound as e:
                self._json({"error": str(e)}, 404)
            except Conflict as e:
                self._json({"error": str(e)}, 409)
            except (UsageError, ValueError) as e:
                self._json({"error": str(e)}, 400)
            except (TmuxError, StoreBusy) as e:
                self._json({"error": str(e)}, 503)

    return Handler


def make_server(bridge: Bridge, listen: str) -> ThreadingHTTPServer:
    host, port = parse_listen(listen)
    server = ThreadingHTTPServer((host, port), make_handler(bridge))
    server.daemon_threads = True
    name = f"[{host}]" if ":" in host else host
    bridge.url = f"http://{name}:{server.server_address[1]}"
    bridge.refresh()
    return server


def serve_bridge(store: Any, config: DasteamConfig, listen: str, *, stop: threading.Event | None = None) -> int:
    bridge = Bridge(store, config)
    server = make_server(bridge, listen)
    publisher = threading.Thread(target=bridge.run_publisher, name="managed-state", daemon=True)
    publisher.start()
    team = bridge.team["topic"] if bridge.team else "none yet"
    try:
        serve_until_signalled(
            server, ready=lambda: print(f"dasteam managed serve: {bridge.url} (team {team})", flush=True), stop=stop,
        )
    finally:
        bridge.stop.set()
        server.server_close()
        publisher.join(5)
    return 0


__all__ = ["Bridge", "DEFAULT_LISTEN", "configured_listen", "lock_name", "make_server", "serve_bridge"]
