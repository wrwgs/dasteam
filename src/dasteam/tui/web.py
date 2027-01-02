# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`dasteam top --http [HOST:]PORT`: the dashboard as a web page, pushed live.

One thread gathers a snapshot (`snapshot.collect`) every interval; each open page receives it
over Server-Sent Events. The page itself is a single inline HTML file (`web_page.html`). It listens
on localhost unless told otherwise, and answers only requests naming a local host (or the host it
was told to listen on), so a web page elsewhere cannot read the mailbox through a browser (DNS
rebinding). Writing from the page requires the server's token, which only the page itself can
read, so another site cannot answer questions or clear alerts (CSRF).
"""

from __future__ import annotations

import hashlib
import http.client
import json
import re
import secrets
import struct
import sys
import threading
import time
import urllib.parse
import zlib
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
from pathlib import Path
from typing import Any

from ..adapters.launch import ADAPTERS, MANAGED_CLIS, PROXIES
from ..config import DasteamConfig, load_config
from ..daemon import storewatch
from ..file_links import MACHINE_RE
from ..managed import websocket
from ..managed.bridge import FILE_BODY_MAX, FILE_MAX, PROMPT_BODY_MAX, RAW_CSP, RAW_TYPES
from ..managed.limits import account_limit_readings, account_of, account_table, holders, is_named, reset_text
from ..managed.team import CONTROLS, DEFAULT_PROMPT, MOVE_WAIT_S, SSH_HOST_RE, Managed, record_offers
from ..platform.metrics import HostSampler
from ..queue.cli import change_prio
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import (Conflict, NotFound, StoreBusy, StoreUnavailable, UnknownMethod, UsageError, flatten_one_line, fmt_ts,
                    host_name, now_ts, owner_name, serve_until_signalled, validate_agent)
from .snapshot import MachineSeries, collect, parse_pr_links

PING_S = 15.0
SEND_MAX = 65536  # bytes of text the page may send at once (an answer, a follow-up)
TASK_EVENTS = 20  # a task card shows this much of its history
TASK_MESSAGES = 30  # a task's popup shows this many of its latest messages
ACTIVE_JOB_STATES = ("queued", "running")  # a job the job menu changes; the others have ended
# The reason recorded with a raise to high from the job menu (`queue prio --reason`): the owner's own
# decision, which needs no architect's approval.
OWNER_HIGH_REASON = "the owner's decision on the dashboard"
JOB_ID_MAX = 200  # characters of a job ID the job menu sends
# The terminal assets the page loads when its first card opens (xterm.js with its fit and web-links add-ons).
STATIC = {"xterm.js": "text/javascript; charset=utf-8", "xterm.css": "text/css; charset=utf-8",
          "addon-fit.js": "text/javascript; charset=utf-8",
          "addon-web-links.js": "text/javascript; charset=utf-8",
          "markdown-it.js": "text/javascript; charset=utf-8", "purify.js": "text/javascript; charset=utf-8",
          "highlight.js": "text/javascript; charset=utf-8"}
TERM_RE = re.compile(r"/term/([A-Za-z0-9][A-Za-z0-9._-]{0,119})/([A-Za-z0-9][A-Za-z0-9_-]*)")
FILE_MACHINE_RE = re.compile(r"/(file|raw|list)/([A-Za-z0-9][A-Za-z0-9._-]{0,63})")
# A team's plain shells (docs/managed.md): `/term/<topic>/shells` opens one, `.../shells/<N>` is its
# terminal and `.../shells/<N>/close` ends it; relayed to the bridge's `/shells` routes.
SHELLS_RE = re.compile(r"/term/([A-Za-z0-9][A-Za-z0-9._-]{0,119})/shells")
SHELL_RE = re.compile(SHELLS_RE.pattern + r"/([1-9][0-9]{0,5})")
SECTIONS = ("queue", "machines", "prs", "alerts", "tasks", "team", "messages", "tokens", "accounts")
AREAS = ("top", "left", "right")
PALETTE_NAMES = ("default", "solarized", "nord", "contrast", "rose-pine", "dracula", "gruvbox", "everforest", "catppuccin", "tokyo-night")
DEFAULT_UI: dict[str, Any] = {
    "interval": 1.0,         # seconds between snapshots
    "team": None,            # the team filter a browser starts with (until it picks one)
    "theme": "system",       # light | dark | system, until a browser picks one
    "palette": "default",    # default | solarized | nord | contrast | rose-pine | dracula | gruvbox | everforest | catppuccin | tokyo-night, until a browser picks one
    "terminal_night": 0,     # percent from the palette background toward terminal_night_tint at night
    "terminal_day": 0,       # percent from the palette background toward terminal_day_tint by day
    "terminal_night_tint": "#0e0803",  # terminal mix target at night: #rgb or #rrggbb
    "terminal_day_tint": "#fff3e0",    # terminal mix target by day: #rgb or #rrggbb
    "pr_links": "github",    # github | graphite: where a PR badge opens; or per repository, see ui_settings
    "layout": {"left": ["team", "prs", "tasks"], "right": ["queue", "machines", "alerts", "messages", "tokens", "accounts"]},
    "speech_lang": None,     # BCP 47 tag of the language a terminal's microphone button recognises; None: the browser's
    "as": None,              # the name the person at the page acts as; None: the page only reads
    "allowed_hosts": [],     # extra Host/Origin names allowed (e.g. ["*.ts.net"] for Tailscale)
}


def ui_settings(web: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """The page settings from `[web]` in config.toml, with what was wrong in them; a bad value
    keeps its default. `layout` names the cards shown, in areas; a card left out is hidden."""
    ui = {k: (dict(v) if isinstance(v, dict) else v) for k, v in DEFAULT_UI.items()}
    errors: list[str] = []

    def bad(key: str, why: str) -> None:
        errors.append(f"[web] {key}: {why}; using {DEFAULT_UI[key]!r}")

    if "interval" in web:
        try:
            ui["interval"] = max(0.25, float(web["interval"]))
        except (TypeError, ValueError):
            bad("interval", "not a number")
    if web.get("team"):
        ui["team"] = str(web["team"]).strip().lower()
    if "theme" in web:
        if str(web["theme"]).lower() in ("light", "dark", "system"):
            ui["theme"] = str(web["theme"]).lower()
        else:
            bad("theme", "one of light, dark, system")
    if "palette" in web:
        if str(web["palette"]).lower() in PALETTE_NAMES:
            ui["palette"] = str(web["palette"]).lower()
        else:
            bad("palette", f"one of {', '.join(PALETTE_NAMES)}")
    for key in ("terminal_night", "terminal_day"):
        if key in web:
            try:
                depth = float(web[key])
                if isinstance(web[key], bool) or not 0 <= depth <= 100:
                    raise ValueError
            except (TypeError, ValueError):
                bad(key, "a number from 0 to 100")
            else:
                ui[key] = depth
    for key in ("terminal_night_tint", "terminal_day_tint"):
        if key in web:
            tint = web[key]
            if isinstance(tint, str) and re.fullmatch(r"#[0-9a-fA-F]{3}(?:[0-9a-fA-F]{3})?", tint):
                ui[key] = tint
            else:
                bad(key, "a #rgb or #rrggbb colour")
    # `pr_links = "graphite"` for every repository, or `{ myrepo = "graphite" }` per repository
    # (`name` or `owner/name`; the others open on GitHub).
    links = web.get("pr_links")
    parsed_links = parse_pr_links(links)
    if parsed_links is not None:
        ui["pr_links"] = parsed_links
    elif links is not None:
        bad("pr_links", "github, graphite, or a table of repository = github | graphite")
    if "speech_lang" in web:
        tag = web["speech_lang"]
        # A BCP 47 tag: a language and subtags of letters and digits, at most 35 characters.
        if isinstance(tag, str) and len(tag) <= 35 and re.fullmatch(r"[A-Za-z]{2,8}(?:-[A-Za-z0-9]{1,8})*", tag):
            ui["speech_lang"] = tag
        else:
            bad("speech_lang", "a BCP 47 language tag such as en-US")
    if web.get("as"):
        try:
            ui["as"] = owner_name(web["as"])
        except UsageError as e:
            bad("as", str(e))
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
    if "allowed_hosts" in web:
        raw_h = web["allowed_hosts"]
        if isinstance(raw_h, list) and all(isinstance(x, str) and x.strip() for x in raw_h):
            ui["allowed_hosts"] = [x.strip().lower() for x in raw_h]
        else:
            bad("allowed_hosts", "a list of hostnames or '*.suffix' patterns")
    return ui, errors
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def lock_name() -> str:
    """One dashboard per host (container): a page is reachable only from where it listens."""
    return f"web-{host_name()}.lock"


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
    """The latest snapshot, refreshed by `run()` on the thread `start()` starts, and its version
    for the event streams. `close()` stops that thread and waits for it: a refresh reads the store
    and config.toml, so nothing of the dashboard touches the home once `close()` returns."""

    def __init__(
        self,
        store: LocalStore | RemoteStore,
        config: DasteamConfig,
        *,
        queue_name: str | None = None,
        interval_s: float | None = None,
        msg_limit: int = 100,
        store_grace_s: float | None = None,
        _clock: Callable[[], float] | None = None,
        _wall_clock: Callable[[], float] | None = None,
    ) -> None:
        self.store = store
        self.config = config
        self.queue_name = queue_name
        self.fixed_interval = interval_s  # --interval wins over [web] interval
        self.ui, self.ui_errors = ui_settings(config.web)
        self.config_mtime = self._config_mtime()
        self.interval_s = max(0.25, float(interval_s if interval_s is not None else self.ui["interval"]))
        self.msg_limit = msg_limit
        self.store_grace_s = storewatch.configured_store_grace_s(config, store_grace_s)
        self._clock = _clock or time.monotonic
        self._wall_clock = _wall_clock or now_ts
        self._unreachable_mono: float | None = None
        self._unreachable_since: float | None = None
        self._outage_bucket: int | None = None
        self.sampler = HostSampler()
        self.cond = threading.Condition()
        self.version = 0
        self.payload = b"{}"
        self.sections: dict[str, bytes] = {}  # the payload's top-level values, serialized
        self.error: str | None = None
        self.stop = threading.Event()
        self.wake = threading.Event()  # refresh after a write, or stop
        self.producer: threading.Thread | None = None  # the thread running `run()`, from `start()`
        self.token = secrets.token_urlsafe(24)  # the page's proof for writes; see the module doc
        # The page and its files as this process started: read later, they could be those of an
        # updated checkout, whose requests the code running here does not know.
        self.page = page()
        self.page_version = page_version(self.page)
        self.static = {name: static(name) for name in STATIC}
        self.series = MachineSeries(time.time())  # the machine cards' last hour, since this process started

    def _config_mtime(self) -> float | None:
        try:
            return (self.config.home / "config.toml").stat().st_mtime
        except OSError:
            return None

    def reload_settings(self) -> None:
        """Pick up `[web]` changes in config.toml without a restart (all but `listen`), and
        `[managed]` ones: the Add member popup offers the SSH hosts configured now."""
        mtime = self._config_mtime()
        if mtime == self.config_mtime:
            return
        self.config_mtime = mtime
        try:
            current = load_config(home=self.config.home, allow_unsafe_fs=self.config.allow_unsafe_fs)
        except Exception as e:  # a half-written file: keep the settings in use
            self.ui_errors = [f"config.toml: {e}"]
            return
        web = current.web
        self.config.web = web
        self.config.managed = current.managed
        self.config.prices = current.prices
        self.config.levels = current.levels
        self.ui, self.ui_errors = ui_settings(web)
        for err in self.ui_errors:
            print(f"dasteam top --http: {err}", file=sys.stderr, flush=True)
        if self.fixed_interval is None:
            self.interval_s = self.ui["interval"]

    def refresh(self) -> None:
        self.reload_settings()
        if isinstance(self.store, LocalStore):
            self.store.reload_config()  # the store's `[levels]` count the free slots `who` reports
        try:
            snap = collect(self.store, self.config, self.sampler, queue_name=self.queue_name, job_limit=500,
                           alert_limit=200, msg_limit=self.msg_limit, tasks=True, bodies=True,
                           mail_as=self.ui["as"])
            # Its own section: it changes once per step, so an open page receives it only then.
            snap["machine_series"] = self.series.add(snap["t"], snap["queue"]["workers"])
            snap["timezone"] = self.config.timezone
            snap["ui"] = {**self.ui, "errors": self.ui_errors}
            snap["clock"] = fmt_ts(snap["t"], self.config.timezone, include_date=False)
            snap["page"] = self.page_version  # an open page reloads itself when this changes (a restart on new code)
            snap["token"] = self.token
            snap["can_clear_alerts"] = True
            snap["managed"] = self.managed_teams()
            snap["accounts"] = self.accounts(snap["managed"])
            snap["store_outage"] = None
            sections = {k: json.dumps(v, default=str, separators=(",", ":")).encode() for k, v in snap.items()}
            payload = _join(sections)
            self.error = None
            self._unreachable_mono = None
            self._unreachable_since = None
            self._outage_bucket = None
        except StoreBusy as e:  # transient: keep showing the last snapshot
            self.error = f"store busy: {e}"
            return
        except (*storewatch.TRANSIENT_STORE_ERRORS, OSError) as e:
            self._record_store_outage(e)
            return
        with self.cond:
            self.payload = payload
            self.sections = sections
            self.version += 1
            self.cond.notify_all()

    def _record_store_outage(self, err: BaseException) -> None:
        """Track store unreachability and push a `store_outage` SSE update once past `store_grace_s`."""
        self.error = f"{type(err).__name__}: {err}"
        if self.store_grace_s <= 0:
            return
        now_m = self._clock()
        now_w = self._wall_clock()
        if self._unreachable_mono is None:
            self._unreachable_mono = now_m
            self._unreachable_since = now_w
        elapsed = max(0.0, now_m - self._unreachable_mono)
        if elapsed <= self.store_grace_s:
            return
        bucket = int(elapsed // 15)
        if self._outage_bucket == bucket:
            return
        self._outage_bucket = bucket
        target = str(getattr(self.store, "url", None) or self.config.url or self.config.db_path)
        outage = {
            "since": self._unreachable_since if self._unreachable_since is not None else now_w,
            "elapsed_s": int(elapsed),
            "url": target,
            "error": flatten_one_line(str(err) or type(err).__name__, max_len=200),
        }
        outage_bytes = json.dumps(outage, separators=(",", ":")).encode()
        with self.cond:
            sections = {**self.sections, "store_outage": outage_bytes}
            self.sections = sections
            self.payload = _join(sections)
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
            self.wake.wait(max(0.0, self.interval_s - (time.monotonic() - started)))
            self.wake.clear()

    def start(self) -> None:
        """Run `run()` on a thread of its own, which `close()` ends."""
        self.producer = threading.Thread(target=self.run, name="dasteam-top-snapshots", daemon=True)
        self.producer.start()

    def close(self) -> None:
        """End `run()` and every event stream, and wait for the refresh in progress to end."""
        self.stop.set()
        self.wake.set()
        with self.cond:
            self.cond.notify_all()
        if self.producer is not None and self.producer is not threading.current_thread():
            self.producer.join()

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
        rows = self.store.read_messages(ids=[msg_id])
        if not rows:
            return None
        m = rows[0]
        thread = [_popup_message(x) for x in self.store.get_thread(message_id=msg_id)]
        return {**_popup_message(m), "artifacts": m.get("artifacts") or [], "acks": m.get("acks") or [],
                "thread": [x for x in thread if x["id"] != m["id"]]}

    def task(self, task_id: int) -> dict[str, Any] | None:
        """A task with its most recent history (`events`, at most TASK_EVENTS; `earlier` counts the rest)."""
        try:
            t = self.store.get_task(task_id=task_id)
        except UsageError:
            return None
        events = t.get("events") or []
        tm = self.store.task_messages(task_id=task_id, limit=TASK_MESSAGES)
        return {**t, "events": events[-TASK_EVENTS:], "earlier": max(0, len(events) - TASK_EVENTS),
                "messages": [_popup_message(m) for m in tm["messages"]],
                "earlier_messages": max(0, tm["total"] - len(tm["messages"]))}

    def dismiss_alert(self, alert_id: int) -> dict[str, Any]:
        result = self.store.dismiss_alert(alert_id=alert_id)
        self.wake.set()
        return result

    def answer_question(self, *, question_id: int, choice: str = "", text: str = "") -> dict[str, Any]:
        """The person at the page (`[web] as`) on an open question asked of them: an option, with
        an optional text, answers and closes it (`answer_owner_question`: the asker is mailed the
        decision); a text alone is a follow-up (`follow_up_owner_question`: mailed to the asker,
        the question waits on the agent). `sent`: the message it sent."""
        owner = self.ui["as"]
        if not owner:
            raise UsageError('answering is off: set [web] as = "<your name>" in config.toml')
        if len(text.encode()) > SEND_MAX:
            raise UsageError(f"answer too long (at most {SEND_MAX // 1024} KiB)")
        if choice.strip():
            result = self.store.answer_owner_question(question_id=question_id, by=owner, choice=choice, text=text)
        elif text.strip():
            result = self.store.follow_up_owner_question(question_id=question_id, by=owner, text=text)
        else:
            raise UsageError("choose an option, or write a follow-up")
        self.wake.set()
        sent = result["reply_id"] or (result["thread"][-1]["id"] if result["thread"] else None)
        return {**{k: result[k] for k in ("id", "state", "choice", "reply_id", "topic", "asker")}, "sent": sent}

    def discuss_question(self, *, question_id: int, text: str = "") -> dict[str, Any]:
        """Move an owner question to the original asker's CLI for discussion."""
        owner = self.ui["as"]
        if not owner:
            raise UsageError('discussing is off: set [web] as = "<your name>" in config.toml')
        if len(text.encode()) > SEND_MAX:
            raise UsageError(f"message too long (at most {SEND_MAX // 1024} KiB)")
        result = self.store.discuss_owner_question(question_id=question_id, by=owner, text=text)
        self.wake.set()
        return {k: result[k] for k in ("id", "state", "reply_id", "topic", "asker")}

    def _acting_owner(self, what: str) -> str:
        """The person at the page (`[web] as`), who acts on jobs as the owner; UsageError if none."""
        owner = self.ui["as"]
        if not owner:
            raise UsageError(f'{what} is off: set [web] as = "<your name>" in config.toml')
        return owner

    def change_job_prio(self, *, job_id: str, prio: str) -> dict[str, Any]:
        """The person at the page moves job `job_id` to class `prio` from the job menu: `queue prio`
        (`change_prio`) as the owner (`as_owner`: this request passed the page's token check), who
        changes any job's class and raises it to high without an architect's approval; the change
        is recorded in the job's `prio_changes` with the owner's name. Owner rights come from this
        path only, never from a name. NotFound for no such job; Conflict for a job that has ended,
        or is in `prio` already."""
        owner = self._acting_owner("changing a job's class")
        job = change_prio(self.store, self.queue_name or "default", job_id=job_id, prio=prio, who=owner,
                          reason=OWNER_HIGH_REASON if prio == "high" else None, as_owner=True)
        self.wake.set()
        return {k: job.get(k) for k in ("id", "label", "prio", "approval", "approved_by")}

    def cancel_job(self, *, job_id: str) -> dict[str, Any]:
        """The person at the page cancels job `job_id` from the job menu: `queue cancel`
        (`request_cancel`; the dispatcher ends its shards), which records no actor, as from the CLI.
        NotFound for no such job; Conflict for a job that has ended."""
        self._acting_owner("cancelling a job")
        job = self.store.get_job(job_id=job_id)
        if not job:
            raise NotFound(f"job {job_id!r} not found")
        if job["state"] not in ACTIVE_JOB_STATES:
            raise Conflict(f"job {job_id} is {job['state']}: there is nothing to cancel")
        result = self.store.request_cancel(job_id=job_id)
        self.wake.set()
        return {**result, "label": job["label"]}

    def set_fan_profile(self, *, machine: str, profile: str) -> dict[str, Any]:
        """The person at the page sets the fan profile of `machine` from its card: as
        `dasteam fans --host` does (`set_fan_setting`); its worker applies it. NotFound for no such machine."""
        self._acting_owner("setting a fan profile")
        setting = self.store.set_fan_setting(machine=machine, profile=profile)
        self.wake.set()
        return {"machine": machine, "profile": setting["profile"]}

    def set_allowance(self, *, topic: str, name: str, offers: Any) -> dict[str, Any]:
        """The person at the page sets the sub-agent allowance of a managed member from its row, as
        `dasteam managed offers` does: recorded with the owner's name, and mailed to the member. An empty
        map: no sub-agents. NotFound for no such member."""
        owner = self._acting_owner("setting a sub-agent allowance")
        if not isinstance(offers, dict):
            raise UsageError("offers is an object of model names and counts")
        done = record_offers(self.store, topic, name, offers, actor=owner)
        self.wake.set()
        return {k: done[k] for k in ("name", "offers", "offers_by", "offers_updated_at")}

    def managed_teams(self) -> list[dict[str, Any]]:
        """The managed teams for the Terminals section: per member its session as its host
        published it (none: the host is offline), its plain shells (`shells`), the team's first-prompt
        template and the built-in one used when it has none, and for the Add member popup the CLIs a
        member runs, those that take a gateway, the gateways, and the SSH hosts as configured now."""
        mg = Managed(self.store, self.config)
        try:
            teams = mg.list(local=False)
        except UnknownMethod:  # a store daemon from before managed teams has none
            return []
        by_topic = {t["topic"]: t for t in self.store.list_managed_teams()}
        readings, held = account_limit_readings(self.store, now_ts()), holders(self.store)
        for t in teams:
            t["prompt_template"] = (by_topic.get(t["topic"]) or {}).get("prompt_template")
            t["default_prompt_template"] = DEFAULT_PROMPT  # what the host fills in when the team has none
            t["clis"] = list(MANAGED_CLIS)
            t["proxy_clis"] = [c for c in MANAGED_CLIS if ADAPTERS[c].proxy]
            t["proxies"] = list(PROXIES)
            t["ssh_hosts"] = mg.ssh_hosts(t["topic"])
            for m in t["members"]:
                m.pop("prompt", None)
                # What the hover card, the terminal card's header and the roster's mark show.
                key = account_of(t["host"], m, held)
                m["account"] = key[1] if key and is_named(key) else m.get("account")  # also its host's default account
                reading = readings.get(key)
                if reading:
                    m["limits"] = self._with_resets(reading["limits"])
                    m["limits_age_s"] = reading["age_s"]
                    m["limits_stale"] = reading["stale"]
                else:
                    m["limits"] = []
                    m["limits_age_s"] = None
                    m["limits_stale"] = False
        return teams

    def _with_resets(self, limits: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{**w, "resets": reset_text(w["resets_at"], self.config.timezone)} for w in limits]

    def accounts(self, teams: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """The provider accounts for the Accounts card (`account_table`); none where no container has any."""
        return [{**r, "limits": self._with_resets(r["limits"])} for r in account_table(self.store, now_ts(), teams)]

    def bridge(self, topic: str) -> tuple[str, str]:
        """Where the bridge of managed team `topic` listens, and its token."""
        team = self.store.managed_team(topic=topic)
        if team is None:
            raise NotFound(f"{topic} is not a managed team")
        if not team.get("bridge_url"):
            raise Conflict(f"the bridge of {topic} on {team['host']} has not started (`dasteam up serve` there)")
        return str(team["bridge_url"]), str(team["bridge_token"])

    @staticmethod
    def bridge_path(topic: str, path: str) -> str:
        """`path` on the bridge of a host, which serves all its teams on one address, for `topic`."""
        return f"{path}{'&' if '?' in path else '?'}team={urllib.parse.quote(topic, safe='')}"

    def bridge_call(self, topic: str, path: str, body: dict[str, Any] | None, timeout: float) -> tuple[int, Any]:
        """Relay a JSON request to the team's bridge and return its status and answer."""
        status, _ctype, raw = self.bridge_request(topic, path, body, timeout)
        if body is not None:
            self.wake.set()  # show the new session state soon
        try:
            return status, json.loads(raw or b"null")
        except ValueError:
            return 502, {"error": f"bridge answered {status}"}

    def bridge_http(
        self,
        topic: str,
        path: str,
        body: dict[str, Any] | None,
        timeout: float,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, http.client.HTTPMessage, bytes]:
        """One request to the team's bridge: its status, headers and body."""
        url, token = self.bridge(topic)
        host, _, port = url.removeprefix("http://").rpartition(":")
        conn = http.client.HTTPConnection(host.strip("[]"), int(port), timeout=timeout)
        req_headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
        if headers:
            req_headers.update(headers)
        try:
            conn.request("GET" if body is None else "POST", self.bridge_path(topic, path), body=None if body is None else json.dumps(body).encode(),
                         headers=req_headers)
            resp = conn.getresponse()
            return resp.status, resp.headers, resp.read()
        except OSError as e:
            raise Conflict(f"the bridge of {topic} does not answer: {e}") from e
        finally:
            conn.close()

    def bridge_request(self, topic: str, path: str, body: dict[str, Any] | None, timeout: float) -> tuple[int, str, bytes]:
        """One request to the team's bridge: its status, content type and body."""
        status, resp_headers, raw = self.bridge_http(topic, path, body, timeout)
        return status, resp_headers.get("Content-Type") or "", raw

    def machine_bridge(self, machine: str) -> tuple[str, str]:
        """Where `machine`'s file bridge listens and its bearer token, from `bridge:<host>` or managed team."""
        if not MACHINE_RE.fullmatch(machine):
            raise UsageError(f"invalid machine name {machine!r}")
        svc_name = f"bridge:{machine}"
        for svc in self.store.current_services(prefix=svc_name):
            if svc.get("name") == svc_name and svc.get("url") and svc.get("token"):
                return str(svc["url"]), str(svc["token"])
        try:
            team = self.store.managed_team(host=machine)
        except UnknownMethod:
            team = None
        if team is not None and team.get("bridge_url") and team.get("bridge_token"):
            return str(team["bridge_url"]), str(team["bridge_token"])
        raise Conflict(f"Machine {machine} is offline (no file bridge reachable — start `dasteam up serve` there)")

    def _worker_bridges(self, worker: str) -> list[tuple[str, str, str]]:
        """Live `(host, url, token)` entries for bridges registered under shared worker name `worker`."""
        found: list[tuple[str, str, str]] = []
        for svc in self.store.current_services(prefix="bridge:"):
            name = str(svc.get("name") or "")
            if not name.startswith("bridge:") or not svc.get("url") or not svc.get("token"):
                continue
            if str(svc.get("machine") or "").strip() == worker:
                host = str(svc.get("host") or name[len("bridge:"):]).strip() or name[len("bridge:"):]
                found.append((host, str(svc["url"]), str(svc["token"])))
        found.sort(key=lambda item: item[0])
        return found

    @staticmethod
    def _host_http_once(
        url: str,
        token: str,
        path: str,
        timeout: float,
        *,
        body: dict[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, http.client.HTTPMessage, bytes]:
        host, _, port = url.removeprefix("http://").rpartition(":")
        conn = http.client.HTTPConnection(host.strip("[]"), int(port), timeout=timeout)
        req_headers = {"Authorization": f"Bearer {token}"}
        if headers:
            req_headers.update(headers)
        resp = None
        try:
            conn.request(
                "GET" if body is None else "POST",
                path,
                body=None if body is None else json.dumps(body).encode(),
                headers=req_headers,
            )
            resp = conn.getresponse()
            return resp.status, resp.headers, resp.read()
        finally:
            if resp is not None:
                resp.close()
            conn.close()

    def machine_http(
        self,
        machine: str,
        path: str,
        timeout: float,
        *,
        body: dict[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, Mapping[str, str], bytes]:
        """One request (a POST with `body`) to `machine`'s file bridge: status, headers and body.

        Prefers a direct `bridge:<machine>` registration (or managed team on `machine`). When none
        exists, resolves a legacy shared worker `[machine] name` by probing every live bridge on
        that worker with a read-only GET first: succeeds only when exactly one bridge has the path
        readable (for POST saves, also requires all sibling bridges to answer before forwarding the
        write to that unique bridge), returns 404 when none does, and returns 409 listing the
        candidate host names when multiple do and their files differ (hosts sharing a disk report
        one file identity and count as one).
        """
        if not MACHINE_RE.fullmatch(machine):
            raise UsageError(f"invalid machine name {machine!r}")
        svc_name = f"bridge:{machine}"
        for svc in self.store.current_services(prefix=svc_name):
            if svc.get("name") == svc_name and svc.get("url") and svc.get("token"):
                try:
                    return self._host_http_once(
                        str(svc["url"]), str(svc["token"]), path, timeout, body=body, headers=headers
                    )
                except OSError as e:
                    raise Conflict(f"Machine {machine} is offline (file bridge does not answer: {e})") from e

        candidates = self._worker_bridges(machine)
        if candidates:
            if body is None:
                req_path = (urllib.parse.parse_qs(path.partition("?")[2]).get("path") or [""])[0]
                probe_path = path
                probe_headers = headers
            else:
                raw_path = body.get("path")
                req_path = raw_path if isinstance(raw_path, str) else ""
                probe_path = f"/host/file?{urllib.parse.urlencode({'path': req_path})}"
                probe_headers = None

            def probe(
                item: tuple[str, str, str],
            ) -> tuple[str, str, str, int | None, Mapping[str, str], bytes, str | None]:
                h, u, tok = item
                try:
                    code, resp_hdrs, resp_body = self._host_http_once(
                        u, tok, probe_path, timeout, headers=probe_headers
                    )
                    return h, u, tok, code, resp_hdrs, resp_body, None
                except OSError as e:
                    return h, u, tok, None, {}, b"", str(e)

            if len(candidates) == 1:
                results = [probe(candidates[0])]
            else:
                with ThreadPoolExecutor(max_workers=min(len(candidates), 8)) as pool:
                    results = list(pool.map(probe, candidates))

            answered = [
                (h, u, tok, code, hdrs, resp_body)
                for h, u, tok, code, hdrs, resp_body, _ in results
                if code is not None
            ]
            unreachable = [(h, err) for h, _, _, code, _, _, err in results if code is None]
            readable = [
                (h, u, tok, code, hdrs, resp_body)
                for h, u, tok, code, hdrs, resp_body in answered
                if code in (200, 304)
            ]
            identities = {hdrs.get("X-File-Identity") for _, _, _, _, hdrs, _ in readable}
            if len(readable) > 1 and len(identities) == 1 and None not in identities:
                readable = readable[:1]  # the hosts share the disk: one file, so nothing to choose
            if len(readable) == 1:
                h, u, tok, code, hdrs, resp_body = readable[0]
                if body is None:
                    return code, hdrs, resp_body
                if unreachable:
                    down = ", ".join(uh for uh, _ in unreachable)
                    choice = f"{h}:{req_path}" if req_path else h
                    msg = (
                        f"Cannot save via shared worker {machine!r} while host(s) {down} are unreachable "
                        f"— specify the host explicitly ({choice})"
                    )
                    return 409, {}, json.dumps({"error": msg}).encode("utf-8")
                try:
                    return self._host_http_once(u, tok, path, timeout, body=body, headers=headers)
                except OSError as e:
                    raise Conflict(f"Machine {h} is offline (file bridge does not answer: {e})") from e
            if len(readable) > 1:
                hosts = [h for h, _, _, _, _, _ in readable]
                choices = ", ".join(f"{h}:{req_path}" for h in hosts) if req_path else ", ".join(hosts)
                msg = (
                    f"Ambiguous host {machine!r}: readable on multiple hosts ({', '.join(hosts)}) "
                    f"— specify the host explicitly ({choices})"
                )
                return 409, {}, json.dumps({"error": msg}).encode("utf-8")
            if answered and all(code == 400 for _, _, _, code, _, _ in answered):
                _, _, _, code0, hdrs0, body0 = answered[0]
                return code0, hdrs0, body0
            if answered:
                checked = ", ".join(h for h, _, _, _, _, _ in answered)
                prefix = f"{req_path} is" if req_path else "File is"
                msg = f"{prefix} not readable on any host of {machine} (checked: {checked})"
                return 404, {}, json.dumps({"error": msg}).encode("utf-8")
            errors = [err for _, err in unreachable if err]
            raise Conflict(
                f"Machine {machine} is offline (file bridge does not answer: {errors[0] if errors else 'unreachable'})"
            )

        url, token = self.machine_bridge(machine)
        try:
            return self._host_http_once(url, token, path, timeout, body=body, headers=headers)
        except OSError as e:
            raise Conflict(f"Machine {machine} is offline (file bridge does not answer: {e})") from e

    def thread(self, msg_id: int) -> list[dict[str, Any]]:
        return [{k: v for k, v in m.items()} for m in self.store.get_thread(message_id=msg_id)]

    def artifact_file(self, ref: int | str) -> dict[str, Any]:
        """Read-only text preview of a stored artifact (up to FILE_MAX bytes), via LocalStore or RemoteStore."""
        art = self.store.get_artifact(ref, max_bytes=FILE_MAX + 1)
        data = bytes(art["data"])
        if b"\0" in data[:8192]:
            return {
                "path": art["path"],
                "name": art["name"],
                "id": art["id"],
                "size": art["size_bytes"],
                "binary": True,
                "error": f"{art['name']} is a binary artifact ({art['size_bytes']}B)",
            }
        truncated = bool(art.get("truncated")) or len(data) > FILE_MAX
        preview = data[:FILE_MAX]
        return {
            "path": art["path"],
            "name": art["name"],
            "id": art["id"],
            "size": art["size_bytes"],
            "truncated": truncated,
            "text": preview.decode("utf-8", "replace"),
            "edit_error": "Artifacts are immutable",
        }

    def artifact_raw(self, ref: int | str, *, download: bool = False) -> tuple[str, str, bytes]:
        """Raw bytes of a stored artifact with safe Content-Type and Content-Disposition."""
        art = self.store.get_artifact(ref)
        data = bytes(art["data"])
        raw_name = Path(str(art.get("name") or "artifact")).name
        safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", raw_name).strip("._") or "artifact"
        ext = Path(safe_name).suffix.lower()
        if download:
            ctype = "application/octet-stream"
            disp = f'attachment; filename="{safe_name}"'
        elif ext in RAW_TYPES:
            ctype = RAW_TYPES[ext]
            disp = f'inline; filename="{safe_name}"'
        elif b"\0" not in data[:8192]:
            ctype = "text/plain; charset=utf-8"
            disp = f'inline; filename="{safe_name}"'
        else:
            ctype = "application/octet-stream"
            disp = f'attachment; filename="{safe_name}"'
        return ctype, disp, data

    def member_md_files(self, topic: str, name: str) -> dict[str, Any]:
        """Merge hook-recorded `.md`/`.markdown` files from the store with the team bridge's
        writes-only directory scan fallback (fail-open if the bridge is offline)."""
        _, disp = validate_agent(name)
        try:
            store_rows = self.store.list_member_md_files(agent=disp, limit=50)
        except UnknownMethod:
            store_rows = []
        scan_rows: list[dict[str, Any]] = []
        scan_ok = False
        if topic:
            try:
                code, res = self.bridge_call(
                    topic.lower(),
                    f"/md-files/{urllib.parse.quote(disp, safe='')}",
                    None,
                    timeout=5.0,
                )
                if code == 200 and isinstance(res, dict) and isinstance(res.get("files"), list):
                    scan_rows = res["files"]
                    scan_ok = True
            except (NotFound, Conflict, UsageError, OSError):
                pass
        merged: dict[tuple[str, str], dict[str, Any]] = {}
        for row in store_rows:
            if not isinstance(row, dict) or not row.get("machine") or not row.get("path"):
                continue
            item = dict(row)
            item["source"] = "hook"
            merged[(str(item["machine"]), str(item["path"]))] = item
        for row in scan_rows:
            if not isinstance(row, dict) or not row.get("machine") or not row.get("path"):
                continue
            key = (str(row["machine"]), str(row["path"]))
            scan_w = row.get("last_write_at")
            if key in merged:
                cur = merged[key]
                cur_w = cur.get("last_write_at")
                if scan_w is not None and (cur_w is None or float(scan_w) > float(cur_w)):
                    cur["last_write_at"] = float(scan_w)
                times = [
                    float(v) for v in (cur.get("last_write_at"), cur.get("last_read_at"), cur.get("updated_at"))
                    if v is not None
                ]
                if times:
                    cur["updated_at"] = max(times)
            else:
                item = dict(row)
                item["source"] = "scan"
                merged[key] = item
        ordered = sorted(merged.values(), key=lambda x: float(x.get("updated_at") or 0.0), reverse=True)
        return {
            "member": disp,
            "topic": topic,
            "now": now_ts(),
            "scan_ok": scan_ok,
            "scan_note": "Directory scan fallback tracks writes only; reads require Claude Code or Codex hook.",
            "files": ordered[:50],
        }


def _popup_message(m: dict[str, Any]) -> dict[str, Any]:
    """A message as the detail popup shows it: the fields of its header and its whole body."""
    keys = ("id", "topic", "origin_topic", "sender_disp", "kind", "priority", "subject", "reply_to", "task_id",
            "broadcast", "created_at", "to", "cc")
    return {**{k: m.get(k) for k in keys}, "body": m.get("body") or "", "artifacts": m.get("artifacts") or []}


def _artifact_ref(params: Mapping[str, list[str]]) -> int | str:
    raw_id = (params.get("id") or [None])[0]
    raw_path = (params.get("path") or [None])[0]
    if (raw_id is None or raw_id == "") == (raw_path is None or raw_path == ""):
        raise UsageError("specify either id or path")
    if raw_id is not None and raw_id != "":
        try:
            aid = int(raw_id)
        except ValueError:
            raise UsageError(f"invalid artifact id: {raw_id!r}") from None
        if aid <= 0:
            raise UsageError(f"invalid artifact id: {raw_id!r}")
        return aid
    return str(raw_path)


def _join(sections: dict[str, bytes]) -> bytes:
    """A JSON object from already serialized values."""
    return b"{" + b",".join(json.dumps(k).encode() + b":" + v for k, v in sections.items()) + b"}"


def page() -> bytes:
    return resources.files(__package__).joinpath("web_page.html").read_bytes()


def static(name: str) -> bytes:
    return resources.files(__package__).joinpath("static", name).read_bytes()


def page_version(html: bytes) -> str:
    """A digest of the page `html`."""
    return hashlib.sha256(html).hexdigest()[:16]


_MANIFEST = json.dumps({
    "name": "dasteam top",
    "short_name": "dasteam",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#0f1218",
    "theme_color": "#0f1218",
    "icons": [
        {"src": "/apple-touch-icon.png", "sizes": "180x180", "type": "image/png"},
        {"src": "/icon.svg", "sizes": "any", "type": "image/svg+xml"},
    ],
}).encode()

_ICON_SVG = (
    b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 180 180">'
    b'<rect width="180" height="180" rx="38" fill="#171b23"/>'
    b'<rect x="26" y="42" width="128" height="22" rx="11" fill="#3563e9"/>'
    b'<rect x="26" y="79" width="94" height="22" rx="11" fill="#4ade80"/>'
    b'<rect x="26" y="116" width="62" height="22" rx="11" fill="#22d3ee"/>'
    b'</svg>'
)


@lru_cache(maxsize=1)
def _apple_touch_icon_png() -> bytes:
    """Crisp 180x180 PNG touch icon for iOS Add to Home Screen (stdlib-only, no Pillow)."""
    w = h = 180
    bg = (23, 27, 35, 255)
    bars = [
        (42, 64, 26, 154, (53, 99, 233, 255)),
        (79, 101, 26, 120, (74, 222, 128, 255)),
        (116, 138, 26, 88, (34, 211, 238, 255)),
    ]
    rows = bytearray()
    for y in range(h):
        rows.append(0)  # PNG filter type None
        hit = None
        for y0, y1, x0, x1, col in bars:
            if y0 <= y < y1:
                hit = (x0, x1, col)
                break
        if hit is None:
            rows.extend(bytes(bg) * w)
        else:
            x0, x1, col = hit
            rows.extend(bytes(bg) * x0)
            rows.extend(bytes(col) * (x1 - x0))
            rows.extend(bytes(bg) * (w - x1))

    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(bytes(rows), 9)) + chunk(b"IEND", b"")


def _host_matches(name: str, allowed: frozenset[str], patterns: list[str]) -> bool:
    low = name.lower()
    if low in allowed:
        return True
    for pat in patterns:
        if pat.startswith("*."):
            suffix = pat[1:]  # ".ts.net"
            if len(low) > len(suffix) and low.endswith(suffix):
                return True
        elif low == pat:
            return True
    return False


def _proxy_etag(etag: str | None, *, as_set: bool) -> str | None:
    """Tag a bridge file ETag with `-ro` when `[web] as` is unset so toggling `[web] as`
    invalidates conditional GETs without waiting for a disk edit."""
    if not etag:
        return None
    if as_set:
        return etag
    if etag.startswith('"') and etag.endswith('"') and len(etag) >= 2:
        return f'"{etag[1:-1]}-ro"'
    return f"{etag}-ro"


def _proxy_if_none_match(if_none_match: str | None, *, as_set: bool) -> str | None:
    """Translate the browser's `If-None-Match` for the bridge, dropping tags from the other
    `[web] as` editability state so the bridge answers with a fresh `200` when `[web] as` changes."""
    if not if_none_match:
        return None
    forwarded: list[str] = []
    for raw in if_none_match.split(","):
        tag = raw.strip()
        if not tag:
            continue
        if tag == "*":
            forwarded.append("*")
            continue
        weak = ""
        if tag.startswith("W/"):
            weak = "W/"
            tag = tag[2:].strip()
        if not (tag.startswith('"') and tag.endswith('"') and len(tag) >= 2):
            continue
        inner = tag[1:-1]
        if as_set:
            if inner.endswith("-ro"):
                continue
            forwarded.append(f'{weak}"{inner}"')
        else:
            if not inner.endswith("-ro"):
                continue
            forwarded.append(f'{weak}"{inner[:-3]}"')
    return ", ".join(forwarded) if forwarded else None


def make_handler(dash: Dashboard, allowed_hosts: frozenset[str]) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "dasteam-top"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:  # quiet: no line per request
            pass

        def _host_ok(self) -> bool:
            return self._name_ok((self.headers.get("Host") or "").strip())

        @staticmethod
        def _name_ok(host: str) -> bool:
            """Whether `host` (`name`, `name:port`, `[v6]:port`) names this server."""
            name = host[1:].split("]", 1)[0] if host.startswith("[") else host.rsplit(":", 1)[0] if ":" in host else host
            return _host_matches(name, allowed_hosts, list(dash.ui.get("allowed_hosts") or ()))

        def _send(self, code: int, body: bytes, ctype: str, *, etag: str | None = None) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if etag:
                self.send_header("ETag", etag)
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

        def _not_modified(self, etag: str | None = None) -> None:
            self.send_response(304)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if etag:
                self.send_header("ETag", etag)
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()

        def _json(self, obj: Any, code: int = 200, *, etag: str | None = None) -> None:
            self._send(code, json.dumps(obj, default=str).encode(), "application/json", etag=etag)

        def _origin_ok(self, *, required: bool) -> bool:
            """The page sends its own Origin; a request from another site carries that site's.
            Browsers send one with every WebSocket, which no CORS rule guards: required there."""
            origin = self.headers.get("Origin")
            if origin is None:
                return not required
            return self._name_ok(re.sub(r"^[a-z]+://", "", origin).split("/", 1)[0])

        def _terminal(self, topic: str, target: str, query: str) -> None:
            """Relay a card's terminal to the bridge of the team's host: `target` is the bridge's
            route, a member's `/attach/<NAME>` or a plain shell's `/shells/<N>`."""
            params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
            if not self._origin_ok(required=True):
                self._json({"error": "forbidden origin"}, 403)
                return
            if not secrets.compare_digest(params.get("token", ""), dash.token):
                self._json({"error": "stale page: reload it"}, 403)
                return
            try:
                cols, rows = int(params.get("cols", 80)), int(params.get("rows", 24))
            except ValueError:
                cols, rows = 80, 24
            active_q = "&active=0" if params.get("active", "").lower() in ("0", "false") else ""
            try:
                url, token = dash.bridge(topic)
                upstream = websocket.connect(url, dash.bridge_path(topic, f"{target}?cols={cols}&rows={rows}{active_q}"),
                                             headers={"Authorization": f"Bearer {token}"})
            except (NotFound, Conflict) as e:
                self._json({"error": str(e)}, 404 if isinstance(e, NotFound) else 409)
                return
            except websocket.WebSocketError as e:
                self._json({"error": str(e)}, e.status or 502)
                return
            except OSError as e:
                self._json({"error": f"the bridge of {topic} does not answer: {e}"}, 502)
                return
            try:
                browser = websocket.server_accept(self)
            except websocket.WebSocketError as e:
                upstream.close()
                upstream.release()
                self._json({"error": str(e)}, e.status or 400)
                return
            try:
                websocket.relay(browser, upstream, beat=websocket.HEARTBEAT)  # the page hears the link alive
            finally:
                upstream.release()

        def _file_preview(
            self, get: Callable[[dict[str, str] | None], tuple[int, Mapping[str, str], bytes]],
        ) -> None:
            """Answer with a bridge's file preview (`get`, given the headers to send), read-only while
            `[web] as` is unset."""
            as_set = bool(dash.ui["as"])
            fwd_inm = _proxy_if_none_match(self.headers.get("If-None-Match"), as_set=as_set)
            code, resp_hdrs, raw = get({"If-None-Match": fwd_inm} if fwd_inm else None)
            etag = _proxy_etag(resp_hdrs.get("ETag"), as_set=as_set)
            if code == 304:
                self._not_modified(etag)
                return
            try:
                res = json.loads(raw or b"null")
            except ValueError:
                self._json({"error": f"bridge answered {code}"}, 502)
                return
            if code == 200 and not as_set and isinstance(res, dict) and "version" in res:
                del res["version"]
                res["edit_error"] = "Set [web] as to edit files"
            self._json(res, code, etag=etag)

        def _image(self, get: Callable[[dict[str, str] | None], tuple[int, Mapping[str, str], bytes]]) -> None:
            """Answer with a bridge's image (`get`, given the headers to send), or with its refusal."""
            inm = self.headers.get("If-None-Match")
            code, hdrs, body = get({"If-None-Match": inm} if inm else None)
            if code == 304:
                self._not_modified(hdrs.get("ETag"))
                return
            ctype = hdrs.get("Content-Type") or ""
            if code != 200 or not ctype.startswith("image/"):
                self._send(code if code != 200 else 502, body, "application/json")
                return
            # A bridge of older code sends neither the ETag nor the path.
            etag = hdrs.get("ETag") or f'"{hashlib.sha256(body).hexdigest()}"'
            if inm == etag:
                self._not_modified(etag)
                return
            self.send_response(200)
            for k, v in (("Content-Type", ctype), ("Content-Length", str(len(body))), ("Cache-Control", "no-store"),
                         ("ETag", etag), ("X-File-Path", hdrs.get("X-File-Path")),
                         ("X-File-In-Read-Root", hdrs.get("X-File-In-Read-Root")),
                         ("X-Content-Type-Options", "nosniff"), ("Content-Security-Policy", RAW_CSP)):
                if v:
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802 (http.server API)
            if not self._host_ok():
                self._send(403, b"forbidden host\n", "text/plain")
                return
            path, _, query = self.path.partition("?")
            try:
                if m := re.fullmatch(TERM_RE.pattern + "/(file|raw|list)", path):
                    # A file a terminal names, or an image a card or a Markdown file shows (the page's token, as
                    # for a write: it is the member's disk; an <img> sends it as `?token=`).
                    params = urllib.parse.parse_qs(query)
                    given = self.headers.get("X-Dasteam-Token") or (params.get("token") or [""])[0]
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    # `as_of`: the time of the message a relative path is in (the bridge's `linked_path`).
                    q = urllib.parse.urlencode({"path": (params.get("path") or [""])[0],
                                                **({"as_of": params["as_of"][0]} if params.get("as_of") else {})})
                    where = f"/{m.group(3)}/{m.group(2)}?{q}"
                    try:
                        if m.group(3) == "file":
                            self._file_preview(lambda hdrs: dash.bridge_http(
                                m.group(1).lower(), where, None, timeout=30.0, headers=hdrs,
                            ))
                            return
                        if m.group(3) == "list":
                            code, res = dash.bridge_call(m.group(1).lower(), where, None, timeout=30.0)
                            self._json(res, code)
                            return
                        self._image(lambda hdrs: dash.bridge_http(
                            m.group(1).lower(), where, None, timeout=30.0, headers=hdrs,
                        ))
                    except (NotFound, Conflict) as e:
                        self._json({"error": str(e)}, 404 if isinstance(e, NotFound) else 409)
                elif m := re.fullmatch(TERM_RE.pattern + "/prompt", path):
                    # A member's prompt draft (the chat view's composer): the bridge names the file.
                    if not secrets.compare_digest(self.headers.get("X-Dasteam-Token") or "", dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    try:
                        self._file_preview(lambda hdrs: dash.bridge_http(
                            m.group(1).lower(), f"/prompt/{m.group(2)}", None, timeout=30.0, headers=hdrs,
                        ))
                    except (NotFound, Conflict) as e:
                        self._json({"error": str(e)}, 404 if isinstance(e, NotFound) else 409)
                elif m := re.fullmatch(TERM_RE.pattern + "/md-files", path):
                    given = self.headers.get("X-Dasteam-Token") or ""
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    try:
                        self._json(dash.member_md_files(m.group(1).lower(), m.group(2)))
                    except UsageError as e:
                        self._json({"error": str(e)}, 400)
                elif path == "/api/member-md-files":
                    given = self.headers.get("X-Dasteam-Token") or ""
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    params = urllib.parse.parse_qs(query)
                    topic = (params.get("topic") or [""])[0].strip().lower()
                    name = (params.get("name") or [""])[0].strip()
                    if not name:
                        self._json({"error": "name is required"}, 400)
                        return
                    try:
                        self._json(dash.member_md_files(topic, name))
                    except UsageError as e:
                        self._json({"error": str(e)}, 400)
                elif m := FILE_MACHINE_RE.fullmatch(path):
                    kind, machine = m.group(1), m.group(2)
                    params = urllib.parse.parse_qs(query)
                    given = self.headers.get("X-Dasteam-Token") or (
                        (params.get("token") or [""])[0] if kind == "raw" else ""
                    )
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    q = urllib.parse.urlencode({"path": (params.get("path") or [""])[0]})
                    where = f"/host/{kind}?{q}"
                    try:
                        if kind == "file":
                            self._file_preview(lambda hdrs: dash.machine_http(machine, where, timeout=30.0, headers=hdrs))
                            return
                        if kind == "raw":
                            self._image(lambda hdrs: dash.machine_http(machine, where, timeout=30.0, headers=hdrs))
                            return
                        code, _, body = dash.machine_http(machine, where, timeout=30.0)
                    except Conflict as e:
                        self._json({"error": str(e)}, 503)
                        return
                    except UsageError as e:
                        self._json({"error": str(e)}, 400)
                        return
                    self._send(code, body, "application/json")
                elif m := re.fullmatch(r"/term/([A-Za-z0-9][A-Za-z0-9._-]{0,119})/dirs", path):
                    # The add-member picker predates a member: list only directory names on the host.
                    params = urllib.parse.parse_qs(query)
                    given = self.headers.get("X-Dasteam-Token") or ""
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    if not self._origin_ok(required=False):
                        self._json({"error": "forbidden origin"}, 403)
                        return
                    query_args = {"path": (params.get("path") or [""])[0]}
                    if on_host := (params.get("host") or [""])[0]:  # list on this SSH host (the bridge checks the team's)
                        if not SSH_HOST_RE.fullmatch(on_host):
                            self._json({"error": f"invalid SSH host {on_host!r}"}, 400)
                            return
                        query_args["host"] = on_host
                    q = urllib.parse.urlencode(query_args)
                    try:
                        code, res = dash.bridge_call(m.group(1).lower(), f"/dirs?{q}", None, timeout=30.0)
                        self._json(res, code)
                    except (NotFound, Conflict) as e:
                        self._json({"error": str(e)}, 404 if isinstance(e, NotFound) else 409)
                    return
                elif m := re.fullmatch(r"/term/([A-Za-z0-9][A-Za-z0-9._-]{0,119})/models", path):
                    # The add-member form's model suggestions: the bridge checks the four fields.
                    params = urllib.parse.parse_qs(query)
                    given = self.headers.get("X-Dasteam-Token") or ""
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    if not self._origin_ok(required=False):
                        self._json({"error": "forbidden origin"}, 403)
                        return
                    query_args = {k: params[k][0] for k in ("cli", "proxy", "host", "live") if params.get(k)}
                    if "host" in query_args and not SSH_HOST_RE.fullmatch(query_args["host"]):
                        self._json({"error": f"invalid SSH host {query_args['host']!r}"}, 400)
                        return
                    try:
                        code, res = dash.bridge_call(m.group(1).lower(), f"/models?{urllib.parse.urlencode(query_args)}",
                                                     None, timeout=30.0)
                        self._json(res, code)
                    except (NotFound, Conflict) as e:
                        self._json({"error": str(e)}, 404 if isinstance(e, NotFound) else 409)
                    return
                elif (m := TERM_RE.fullmatch(path)) and websocket.is_upgrade(self.headers):
                    self.close_connection = True
                    self._terminal(m.group(1).lower(), f"/attach/{m.group(2)}", query)
                elif (m := SHELL_RE.fullmatch(path)) and websocket.is_upgrade(self.headers):
                    self.close_connection = True
                    self._terminal(m.group(1).lower(), f"/shells/{m.group(2)}", query)
                elif path.startswith("/static/") and path[len("/static/"):] in STATIC:
                    name = path[len("/static/"):]
                    self._send(200, dash.static[name], STATIC[name])
                elif path in ("/", "/index.html"):
                    self._send(200, dash.page, "text/html; charset=utf-8")
                elif path == "/manifest.webmanifest":
                    self._send(200, _MANIFEST, "application/manifest+json; charset=utf-8")
                elif path == "/icon.svg":
                    self._send(200, _ICON_SVG, "image/svg+xml")
                elif path == "/apple-touch-icon.png":
                    self._send(200, _apple_touch_icon_png(), "image/png")
                elif path == "/api/snapshot":
                    with dash.cond:
                        body = dash.payload
                    self._send(200, body, "application/json")
                elif path == "/api/events":
                    self._events()
                elif path == "/api/artifact/file":
                    given = self.headers.get("X-Dasteam-Token") or ""
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    params = urllib.parse.parse_qs(query)
                    try:
                        res = dash.artifact_file(_artifact_ref(params))
                    except NotFound as e:
                        self._json({"error": str(e)}, 404)
                        return
                    except UsageError as e:
                        self._json({"error": str(e)}, 400)
                        return
                    except StoreUnavailable as e:
                        self._json({"error": str(e)}, 503)
                        return
                    self._json(res, 400 if res.get("binary") else 200)
                elif path == "/api/artifact/raw":
                    params = urllib.parse.parse_qs(query)
                    given = self.headers.get("X-Dasteam-Token") or (params.get("token") or [""])[0]
                    if not secrets.compare_digest(given, dash.token):
                        self._json({"error": "stale page: reload it"}, 403)
                        return
                    dl = (params.get("download") or [""])[0].lower() in ("1", "true", "yes")
                    try:
                        ctype, disp, body = dash.artifact_raw(_artifact_ref(params), download=dl)
                    except NotFound as e:
                        self._json({"error": str(e)}, 404)
                        return
                    except UsageError as e:
                        self._json({"error": str(e)}, 400)
                        return
                    except StoreUnavailable as e:
                        self._json({"error": str(e)}, 503)
                        return
                    self.send_response(200)
                    for k, v in (
                        ("Content-Type", ctype),
                        ("Content-Disposition", disp),
                        ("Content-Length", str(len(body))),
                        ("Cache-Control", "no-store"),
                        ("X-Content-Type-Options", "nosniff"),
                        ("Content-Security-Policy", RAW_CSP),
                    ):
                        self.send_header(k, v)
                    self.end_headers()
                    self.wfile.write(body)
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

        def do_POST(self) -> None:  # noqa: N802 (http.server API)
            # Rejected writes can leave a body unread, so use one request per connection.
            self.close_connection = True
            # The page sends its own Origin; a request from another site would carry that site's.
            origin = self.headers.get("Origin")
            origin_host = re.sub(r"^[a-z]+://", "", origin or "").split("/", 1)[0]
            if not self._host_ok() or (origin is not None and not self._name_ok(origin_host)):
                self._json({"error": "forbidden host"}, 403)
                return
            if not secrets.compare_digest(self.headers.get("X-Dasteam-Token") or "", dash.token):
                self._json({"error": "stale page: reload it"}, 403)
                return
            path = self.path.split("?", 1)[0]
            control = re.fullmatch(TERM_RE.pattern + "/control", path)
            save = re.fullmatch(TERM_RE.pattern + "/file", path)
            prompt = re.fullmatch(TERM_RE.pattern + "/prompt", path)
            allowance = re.fullmatch(TERM_RE.pattern + "/offers", path)
            machine_save = m if (m := FILE_MACHINE_RE.fullmatch(path)) and m.group(1) == "file" else None
            add = re.fullmatch(r"/term/([A-Za-z0-9][A-Za-z0-9._-]{0,119})/add", path)
            shell_open = SHELLS_RE.fullmatch(path)
            shell_close = re.fullmatch(SHELL_RE.pattern + "/close", path)
            if path not in ("/api/alerts/resolve", "/api/questions/answer", "/api/questions/discuss", "/api/jobs/prio",
                            "/api/jobs/cancel", "/api/fans/profile") and not any((control, save, prompt, allowance, machine_save, add, shell_open, shell_close)):
                self._json({"error": "not found"}, 404)
                return
            try:
                size = int(self.headers.get("Content-Length") or 0)
                if not 0 < size <= (FILE_BODY_MAX if save or machine_save else PROMPT_BODY_MAX if prompt else 2 * SEND_MAX):
                    raise UsageError("message too long" if size else "empty request")
                req = json.loads(self.rfile.read(size))
                if not isinstance(req, dict):
                    raise UsageError("expected a JSON object")
                if save or machine_save:
                    fields = {k: req.get(k) for k in ("path", "text", "version")}
                    fields["as"] = dash._acting_owner("saving a file")
                    try:
                        if machine_save:
                            code, resp_hdrs, raw = dash.machine_http(
                                machine_save.group(2), "/host/file", timeout=30.0, body=fields,
                            )
                        else:
                            code, resp_hdrs, raw = dash.bridge_http(
                                save.group(1).lower(), f"/file/{save.group(2)}", fields, timeout=30.0,
                            )
                    except Conflict as e:
                        # A file version conflict arrives as a 409 response from the bridge itself.
                        self._json({"error": str(e)}, 502)
                        return
                    dash.wake.set()
                    try:
                        res = json.loads(raw or b"null")
                    except ValueError:
                        self._json({"error": f"bridge answered {code}"}, 502)
                        return
                    self._json(res, code, etag=_proxy_etag(resp_hdrs.get("ETag"), as_set=True))
                    return
                if prompt:
                    # Only the text and the version read: the member's bridge names the file.
                    fields = {k: req.get(k) for k in ("text", "version")}
                    fields["as"] = dash._acting_owner("writing prompt.md")
                    try:
                        code, resp_hdrs, raw = dash.bridge_http(
                            prompt.group(1).lower(), f"/prompt/{prompt.group(2)}", fields, timeout=30.0,
                        )
                    except Conflict as e:
                        self._json({"error": str(e)}, 502)
                        return
                    try:
                        res = json.loads(raw or b"null")
                    except ValueError:
                        self._json({"error": f"bridge answered {code}"}, 502)
                        return
                    self._json(res, code, etag=_proxy_etag(resp_hdrs.get("ETag"), as_set=True))
                    return
                if control:
                    action, fresh = req.get("action"), req.get("fresh", False)
                    if action not in CONTROLS or not isinstance(fresh, bool):
                        raise UsageError(f"action is one of {', '.join(CONTROLS)}, and fresh true or false")
                    code, res = dash.bridge_call(control.group(1).lower(), f"/control/{control.group(2)}",
                                                 {"action": action, "fresh": fresh}, timeout=60.0)
                    self._json(res, code)
                    return
                if allowance:
                    self._json(dash.set_allowance(topic=allowance.group(1).lower(), name=allowance.group(2), offers=req.get("offers")))
                    return
                if add:
                    fields = {k: req[k] for k in ("name", "cli", "role", "cwd", "model", "prompt", "args", "proxy", "host",
                                                "offers") if k in req}
                    code, res = dash.bridge_call(add.group(1).lower(), "/add", fields, timeout=MOVE_WAIT_S + 60.0)
                    self._json(res, code)
                    return
                if shell_open:
                    # The bridge checks the host: one that a member of the team is configured to run on.
                    fields = {k: req[k] for k in ("host",) if k in req}
                    code, res = dash.bridge_call(shell_open.group(1).lower(), "/shells", fields, timeout=60.0)
                    self._json(res, code)
                    return
                if shell_close:
                    force = req.get("force", False)
                    if not isinstance(force, bool):
                        raise UsageError("force is true or false")
                    code, res = dash.bridge_call(shell_close.group(1).lower(), f"/shells/{shell_close.group(2)}/close",
                                                 {"force": force}, timeout=60.0)
                    self._json(res, code)
                    return
                if path == "/api/alerts/resolve":
                    alert_id = req.get("id")
                    if type(alert_id) is not int or not 0 < alert_id < 2**63:
                        raise UsageError("invalid alert ID")
                    self._json(dash.dismiss_alert(alert_id))
                    return
                if path == "/api/questions/answer":
                    qid, choice, text = req.get("id"), req.get("choice"), req.get("text")
                    if type(qid) is not int or not 0 < qid < 2**63:
                        raise UsageError("invalid question ID")
                    if not isinstance(choice, (str, type(None))) or not isinstance(text, (str, type(None))):
                        raise UsageError("choice and text are strings")
                    self._json(dash.answer_question(question_id=qid, choice=choice or "", text=text or ""))
                    return
                if path == "/api/questions/discuss":
                    qid = req.get("id")
                    if type(qid) is not int or not 0 < qid < 2**63:
                        raise UsageError("invalid question ID")
                    text = req.get("text")
                    if not isinstance(text, (str, type(None))):
                        raise UsageError("text is a string")
                    self._json(dash.discuss_question(question_id=qid, text=text or ""))
                    return
                if path == "/api/fans/profile":
                    machine, profile = req.get("machine"), req.get("profile")
                    if not (isinstance(machine, str) and machine and isinstance(profile, str) and profile):
                        raise UsageError("machine and profile are names")
                    self._json(dash.set_fan_profile(machine=machine, profile=profile))
                    return
                # What is left of the paths above: /api/jobs/prio and /api/jobs/cancel.
                job_id = req.get("id")
                if not isinstance(job_id, str) or not 0 < len(job_id) <= JOB_ID_MAX:
                    raise UsageError("invalid job ID")
                if path == "/api/jobs/cancel":
                    self._json(dash.cancel_job(job_id=job_id))
                    return
                prio = req.get("prio")
                if not isinstance(prio, str):
                    raise UsageError("prio is a string")
                self._json(dash.change_job_prio(job_id=job_id, prio=prio))
            except NotFound as e:
                self._json({"error": str(e)}, 404)
            except Conflict as e:
                self._json({"error": str(e)}, 409)
            except (UsageError, ValueError) as e:
                self._json({"error": str(e)}, 400)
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
    stop: threading.Event | None = None,
) -> int:
    host, port = parse_listen(listen)
    dash = Dashboard(store, config, queue_name=queue_name, interval_s=interval_s)
    for err in dash.ui_errors:
        print(f"dasteam top --http: {err}", file=sys.stderr, flush=True)
    allowed = LOCAL_HOSTS | {host.lower()}
    server = ThreadingHTTPServer((host, port), make_handler(dash, frozenset(allowed)))
    server.daemon_threads = True
    dash.start()
    try:
        serve_until_signalled(
            server,
            ready=lambda: print(
                f"dasteam top: {terminal_link(page_url(host, server.server_address[1]), sys.stdout)}", flush=True
            ),
            stop=stop,
        )
    finally:
        dash.close()
        server.server_close()
    return 0
