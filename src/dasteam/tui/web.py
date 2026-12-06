"""`dasteam top --http [HOST:]PORT`: the dashboard as a web page, pushed live.

One thread gathers a snapshot (`snapshot.collect`) every interval; each open page receives it
over Server-Sent Events. The page itself is a single inline HTML file (`web_page.html`), and the
server is read-only. It listens on localhost unless told otherwise, and answers only requests
naming a local host (or the host it was told to listen on), so a web page elsewhere cannot read
the mailbox through a browser (DNS rebinding).
"""

from __future__ import annotations

import hashlib
import json
import re
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
from typing import Any

from ..config import DasteamConfig, load_config
from ..platform.metrics import HostSampler
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, UsageError, fmt_ts
from .snapshot import collect

PING_S = 15.0
TASK_EVENTS = 20  # a task card shows this much of its history
SECTIONS = ("queue", "prs", "alerts", "tasks", "team", "messages")
AREAS = ("top", "left", "right")
DEFAULT_UI: dict[str, Any] = {
    "interval": 1.0,         # seconds between snapshots
    "list_max": 20,          # messages shown, after the page's filters
    "team": None,            # the team filter a browser starts with (until it picks one)
    "theme": "system",       # light | dark | system, until a browser picks one
    "pr_links": "github",    # github | graphite: where a PR badge opens; or per repository, see ui_settings
    "layout": {"left": ["team", "prs", "tasks"], "right": ["queue", "alerts", "messages"]},
}


def ui_settings(web: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """The page settings from `[web]` in config.toml, with what was wrong in them; a bad value
    keeps its default. `layout` places sections in areas; a section left out is hidden."""
    ui = {k: (dict(v) if isinstance(v, dict) else v) for k, v in DEFAULT_UI.items()}
    errors: list[str] = []

    def bad(key: str, why: str) -> None:
        errors.append(f"[web] {key}: {why}; using {DEFAULT_UI[key]!r}")

    if "interval" in web:
        try:
            ui["interval"] = max(0.25, float(web["interval"]))
        except (TypeError, ValueError):
            bad("interval", "not a number")
    if "list_max" in web:
        try:
            ui["list_max"] = max(1, int(web["list_max"]))
        except (TypeError, ValueError):
            bad("list_max", "not a whole number")
    if web.get("team"):
        ui["team"] = str(web["team"]).strip().lower()
    if "theme" in web:
        if str(web["theme"]).lower() in ("light", "dark", "system"):
            ui["theme"] = str(web["theme"]).lower()
        else:
            bad("theme", "one of light, dark, system")
    # `pr_links = "graphite"` for every repository, or `{ myrepo = "graphite" }` per repository
    # (`name` or `owner/name`; the others open on GitHub).
    links = web.get("pr_links")
    if isinstance(links, str) and links.lower() in ("github", "graphite"):
        ui["pr_links"] = links.lower()
    elif isinstance(links, dict) and all(str(v).lower() in ("github", "graphite") for v in links.values()):
        ui["pr_links"] = {str(k).lower(): str(v).lower() for k, v in links.items()}
    elif links is not None:
        bad("pr_links", "github, graphite, or a table of repository = github | graphite")
    if "layout" in web:
        raw = web["layout"]
        if not isinstance(raw, dict) or not all(isinstance(v, list) for v in raw.values()):
            bad("layout", "a table of areas (top, left, right), each a list of sections")
        else:
            layout: dict[str, list[str]] = {}
            seen: set[str] = set()
            for area, names in raw.items():
                if area not in AREAS:
                    errors.append(f"[web] layout: unknown area {area!r} (top, left, right)")
                    continue
                layout[area] = []
                for name in names:
                    if name not in SECTIONS:
                        errors.append(f"[web] layout: unknown section {name!r} ({', '.join(SECTIONS)})")
                    elif name not in seen:
                        seen.add(name)
                        layout[area].append(name)
            ui["layout"] = layout
    return ui, errors
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def lock_name() -> str:
    """One dashboard per host (container): a page is reachable only from where it listens."""
    return f"web-{socket.gethostname()}.lock"


def page_url(host: str, port: int) -> str:
    """The page's address for a browser: `localhost` for a loopback or wildcard listen (a VS Code
    terminal opens such a link and forwards the port out of the container)."""
    name = "localhost" if host in ("", "127.0.0.1", "::1", "0.0.0.0", "::") else (f"[{host}]" if ":" in host else host)
    return f"http://{name}:{port}/"


def terminal_link(url: str, stream: Any) -> str:
    """`url` as an OSC 8 hyperlink on a terminal, plain otherwise."""
    return f"\033]8;;{url}\033\\{url}\033]8;;\033\\" if getattr(stream, "isatty", lambda: False)() else url


def parse_listen(spec: str) -> tuple[str, int]:
    """`PORT`, `HOST:PORT` or `[V6]:PORT`; the host defaults to 127.0.0.1."""
    m = re.fullmatch(r"(?:\[([^\]]+)\]|([^:]*)):(\d+)|(\d+)", spec.strip())
    if not m:
        raise UsageError(f"--http takes PORT or HOST:PORT, not {spec!r}")
    host = m.group(1) or m.group(2) or "127.0.0.1"
    port = int(m.group(3) or m.group(4))
    if not 0 <= port <= 65535:
        raise UsageError(f"invalid port {port}")
    return host, port


class Dashboard:
    """The latest snapshot, refreshed by `run()`, and its version for the event streams."""

    def __init__(
        self,
        store: LocalStore | RemoteStore,
        config: DasteamConfig,
        *,
        queue_name: str | None = None,
        interval_s: float | None = None,
        msg_limit: int = 100,
    ) -> None:
        self.store = store
        self.config = config
        self.queue_name = queue_name
        self.fixed_interval = interval_s  # --interval wins over [web] interval
        self.ui, self.ui_errors = ui_settings(config.web)
        self.config_mtime = self._config_mtime()
        self.interval_s = max(0.25, float(interval_s if interval_s is not None else self.ui["interval"]))
        self.msg_limit = msg_limit
        self.sampler = HostSampler()
        self.cond = threading.Condition()
        self.version = 0
        self.payload = b"{}"
        self.sections: dict[str, bytes] = {}  # the payload's top-level values, serialized
        self.error: str | None = None
        self.stop = threading.Event()

    def _config_mtime(self) -> float | None:
        try:
            return (self.config.home / "config.toml").stat().st_mtime
        except OSError:
            return None

    def reload_settings(self) -> None:
        """Pick up `[web]` changes in config.toml without a restart (all but `listen`)."""
        mtime = self._config_mtime()
        if mtime == self.config_mtime:
            return
        self.config_mtime = mtime
        try:
            web = load_config(home=self.config.home, allow_unsafe_fs=self.config.allow_unsafe_fs).web
        except Exception as e:  # a half-written file: keep the settings in use
            self.ui_errors = [f"config.toml: {e}"]
            return
        self.ui, self.ui_errors = ui_settings(web)
        for err in self.ui_errors:
            print(f"dasteam top --http: {err}", file=sys.stderr, flush=True)
        if self.fixed_interval is None:
            self.interval_s = self.ui["interval"]

    def refresh(self) -> None:
        self.reload_settings()
        try:
            snap = collect(self.store, self.config, self.sampler, queue_name=self.queue_name, job_limit=500,
                           alert_limit=200, msg_limit=self.msg_limit, tasks=True, bodies=True)
            snap["timezone"] = self.config.timezone
            snap["ui"] = {**self.ui, "errors": self.ui_errors}
            snap["clock"] = fmt_ts(snap["t"], self.config.timezone, include_date=False)
            snap["page"] = page_version()  # an open page reloads itself when this changes
            sections = {k: json.dumps(v, default=str, separators=(",", ":")).encode() for k, v in snap.items()}
            payload = _join(sections)
            self.error = None
        except StoreBusy as e:  # transient: keep showing the last snapshot
            self.error = f"store busy: {e}"
            return
        with self.cond:
            self.payload = payload
            self.sections = sections
            self.version += 1
            self.cond.notify_all()

    def run(self) -> None:
        self.sampler.sample(0.15)
        while not self.stop.is_set():
            started = time.monotonic()
            try:
                self.refresh()
            except Exception as e:  # never let one bad snapshot end the page
                self.error = f"{type(e).__name__}: {e}"
                print(f"dasteam top --http: {self.error}", file=sys.stderr, flush=True)
            self.stop.wait(max(0.0, self.interval_s - (time.monotonic() - started)))

    def next_payload(self, after: int, timeout: float) -> tuple[int, bytes | None]:
        """The first payload newer than version `after`, or None after `timeout` seconds."""
        version, sections = self.next_sections(after, timeout)
        return version, None if sections is None else _join(sections)

    def next_sections(self, after: int, timeout: float) -> tuple[int, dict[str, bytes] | None]:
        with self.cond:
            if self.version <= after:
                self.cond.wait(timeout)
            if self.version <= after:
                return after, None
            return self.version, self.sections

    def message(self, msg_id: int) -> dict[str, Any] | None:
        rows = self.store.read_messages([msg_id])
        if not rows:
            return None
        m = rows[0]
        return {"id": m["id"], "body": m.get("body") or "", "artifacts": m.get("artifacts") or [],
                "acks": m.get("acks") or []}

    def task(self, task_id: int) -> dict[str, Any] | None:
        """A task with its most recent history (`events`, at most TASK_EVENTS; `earlier` counts the rest)."""
        try:
            t = self.store.get_task(task_id=task_id)
        except UsageError:
            return None
        events = t.get("events") or []
        return {**t, "events": events[-TASK_EVENTS:], "earlier": max(0, len(events) - TASK_EVENTS)}

    def thread(self, msg_id: int) -> list[dict[str, Any]]:
        return [{k: v for k, v in m.items()} for m in self.store.get_thread(msg_id)]


def _join(sections: dict[str, bytes]) -> bytes:
    """A JSON object from already serialized values."""
    return b"{" + b",".join(json.dumps(k).encode() + b":" + v for k, v in sections.items()) + b"}"


def page() -> bytes:
    return resources.files(__package__).joinpath("web_page.html").read_bytes()


def page_version() -> str:
    """A digest of the page as served now (it is read from the checkout on every request)."""
    return hashlib.sha256(page()).hexdigest()[:16]


def make_handler(dash: Dashboard, allowed_hosts: frozenset[str]) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "dasteam-top"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:  # quiet: no line per request
            pass

        def _host_ok(self) -> bool:
            host = (self.headers.get("Host") or "").strip()
            name = host[1:].split("]", 1)[0] if host.startswith("[") else host.rsplit(":", 1)[0] if ":" in host else host
            return name.lower() in allowed_hosts

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, obj: Any, code: int = 200) -> None:
            self._send(code, json.dumps(obj, default=str).encode(), "application/json")

        def do_GET(self) -> None:  # noqa: N802 (http.server API)
            if not self._host_ok():
                self._send(403, b"forbidden host\n", "text/plain")
                return
            path = self.path.split("?", 1)[0]
            try:
                if path in ("/", "/index.html"):
                    self._send(200, page(), "text/html; charset=utf-8")
                elif path == "/api/snapshot":
                    with dash.cond:
                        body = dash.payload
                    self._send(200, body, "application/json")
                elif path == "/api/events":
                    self._events()
                elif m := re.fullmatch(r"/api/message/(\d+)", path):
                    msg = dash.message(int(m.group(1)))
                    self._json(msg if msg else {"error": "no such message"}, 200 if msg else 404)
                elif m := re.fullmatch(r"/api/task/(\d+)", path):
                    task = dash.task(int(m.group(1)))
                    self._json(task if task else {"error": "no such task"}, 200 if task else 404)
                elif m := re.fullmatch(r"/api/thread/(\d+)", path):
                    self._json(dash.thread(int(m.group(1))))
                else:
                    self._send(404, b"not found\n", "text/plain")
            except StoreBusy as e:
                self._json({"error": f"store busy: {e}"}, 503)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def _events(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            self.close_connection = True
            # The first event is the whole snapshot; each later one only the top-level sections
            # that changed since this stream's previous event (the page merges them).
            version, sent = 0, {}
            while not dash.stop.is_set():
                version, sections = dash.next_sections(version, PING_S)
                if sections is None:
                    chunk = b": ping\n\n"
                else:
                    changed = {k: v for k, v in sections.items() if sent.get(k) != v}
                    sent = sections
                    chunk = b"data: " + _join(changed) + b"\n\n"
                self.wfile.write(chunk)
                self.wfile.flush()

    return Handler


def serve_dashboard(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    listen: str,
    *,
    queue_name: str | None = None,
    interval_s: float | None = None,
) -> int:
    host, port = parse_listen(listen)
    dash = Dashboard(store, config, queue_name=queue_name, interval_s=interval_s)
    for err in dash.ui_errors:
        print(f"dasteam top --http: {err}", file=sys.stderr, flush=True)
    allowed = LOCAL_HOSTS | {host.lower()}
    server = ThreadingHTTPServer((host, port), make_handler(dash, frozenset(allowed)))
    server.daemon_threads = True
    producer = threading.Thread(target=dash.run, name="dasteam-top-snapshots", daemon=True)
    producer.start()
    print(f"dasteam top: {terminal_link(page_url(host, server.server_address[1]), sys.stdout)}", flush=True)
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        dash.stop.set()
        with dash.cond:
            dash.cond.notify_all()
        server.server_close()
    return 0
