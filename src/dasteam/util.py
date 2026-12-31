# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Shared utilities: validation, time formatting, hashing, atomic file I/O, serving until a signal."""

from __future__ import annotations

import hashlib
import os
import re
import signal
import socket
import socketserver
import subprocess
import json
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

EX_USAGE = 64
EX_UNAVAILABLE = 69  # a service the command relies on is not running or not usable
EX_TEMPFAIL = 75  # a wait returned before its event: run the same command again
# The queue is busy and refused the job: wait for the `queue_room` mail before submitting it again.
# Not 75, which says to run the command again at once.
EX_BUSY = 76
# A sub-agent cannot end its turn to wait, and its CLI cuts a long foreground command (Claude Code
# moves one to the background after 180 s), after which it polls. So its waits return by themselves
# before that, saying to run them again.
WAIT_SLICE_S = 170.0


def wait_slice_s(agent: str | None, explicit: float | None = None) -> float:
    """After how many seconds a blocking wait of `agent` returns to be issued again (0: never):
    `explicit` (a `--slice` option), else `DASTEAM_WAIT_SLICE`, else `WAIT_SLICE_S` for a sub-agent
    (`<Parent>.<name>`) and never for a member, who waits in the background."""
    if explicit is None and os.environ.get("DASTEAM_WAIT_SLICE"):
        try:
            explicit = float(os.environ["DASTEAM_WAIT_SLICE"])
        except ValueError:
            raise UsageError("DASTEAM_WAIT_SLICE must be a number of seconds") from None
    if explicit is not None:
        return max(0.0, float(explicit))
    return WAIT_SLICE_S if agent and "." in agent else 0.0

AGENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*(?:\.[A-Za-z0-9][A-Za-z0-9_-]*)*$")
TOPIC_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$")
KIND_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
SHARD_ID_RE = re.compile(r"^[A-Za-z0-9_.:+-]{1,120}$")
DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*$", re.IGNORECASE)

VALID_PRIORITIES = ("urgent", "normal", "fyi")
VALID_QUEUE_PRIOS = ("high", "medium", "low")
VALID_TASK_STATES = ("backlog", "assigned", "acked", "in_progress", "blocked", "done", "cancelled")
# A task its owner still has to finish.
OPEN_TASK_STATES = ("assigned", "acked", "in_progress", "blocked")
VALID_TASK_KINDS = ("task", "bug", "feature", "chore")
# Team roles. Only `manager` behaves differently (other teams' mail, manager wakes); the rest
# say what a member does and behave like `member`. `coordinator` (`coord` alias) offers sub-agents
# of different models and implements nothing itself.
VALID_ROLES = ("member", "manager", "architect", "developer", "reviewer", "operator", "coordinator")
ROLE_ALIASES = {"coord": "coordinator"}


def normalize_role(role: str | None) -> str:
    """Normalize a role name (lowercase, resolving aliases such as `coord` -> `coordinator`)."""
    raw = str(role or "").strip().lower()
    return ROLE_ALIASES.get(raw, raw)
# Roles that staff others rather than take assigned work.
STAFFING_ROLES = ("manager", "architect")
# Roles that declare no spare capacity: architects run no sub-agents. A manager declares its free
# slots like a member (its capacity alert goes to itself).
CAPACITY_EXEMPT_ROLES = ("architect",)
# Roles that do assigned work themselves: without sub-agents and work in hand, the member's own
# slot is free (`SessionsMixin._own_slot`). A coordinator only delegates.
OWN_SLOT_ROLES = ("member", "developer", "reviewer", "operator")

# A status saying its member waits (see the team skill).
WAITING_STATUS_RE = re.compile(r"\s*(?:waiting|blocked on|standing by)\b", re.IGNORECASE)


def declares_capacity(session: dict[str, Any]) -> bool:
    """Whether the member of `session` keeps its spare capacity declared (`msg wait --free`,
    `msg status --free`): a top-level member or manager, one that can run sub-agents (not an
    architect, not a sub-agent)."""
    return not session.get("parent_agent") and "." not in str(session.get("agent") or "") and (
        (session.get("role") or "member") not in CAPACITY_EXEMPT_ROLES)


def mailbox_command(cmd: str, session: dict[str, Any] | None) -> str:
    """The `msg wait` or `msg check` a root member runs to re-arm or read when woken: with its
    status, and its spare capacity when it declares one (`declares_capacity`)."""
    return f'msg {cmd} --status "..."' + (" --free L6=1" if session and declares_capacity(session) else "")
ESCALATED_KINDS = frozenset({"decision", "block", "land", "alert", "escalate"})
# Message kinds that ask for work: a member's mail of these kinds references a task.
TASK_MAIL_KINDS = ("request", "task")


class UsageError(Exception):
    """CLI usage / validation error (exits with EX_USAGE=64)."""


class NotFound(UsageError):
    """The record a request names does not exist (the dashboard answers 404, the daemon too)."""


class Conflict(UsageError):
    """The record is no longer in the state the request needs, e.g. a question already answered
    (the dashboard answers 409, the daemon too)."""


class UnknownMethod(UsageError):
    """A store daemon (`dasteam daemon`) older than its client has no such method: before a daemon
    restart after an update, a client's new calls reach code that does not have them."""


class ServiceUnavailable(Exception):
    """A service the command relies on is missing or cannot work (exits with EX_UNAVAILABLE=69)."""


class StoreBusy(RuntimeError):
    """The store stayed locked past its busy timeout; the operation did not happen.

    Long-running loops (dispatcher, listeners, monitor, top) retry on their next
    cycle instead of exiting.
    """


class StoreUnavailable(RuntimeError):
    """Transient transport or availability failure talking to the store server (e.g. restart:
    RemoteDisconnected, ConnectionRefusedError, reset, timeout, HTTP 502/503/504).

    Subclasses RuntimeError so existing callers catching RuntimeError continue to work;
    long-running listeners retry with bounded backoff while permanent errors fail fast.
    """


class Unauthorized(RuntimeError):
    """The store server refuses this client's bearer token (HTTP 401). A listener that had reached
    the store reads the token again and retries (`msg.service.WaitBackoff`); every other caller fails."""


def validate_agent(name: str) -> tuple[str, str]:
    """Validate an agent name and return (canonical_lower, display_name)."""
    name = (name or "").strip()
    if not name or not AGENT_RE.match(name):
        raise UsageError(f"invalid agent name {name!r}")
    return name.lower(), name


REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9._-]{1,100}$")


def validate_repo(repo: str) -> str:
    """Validate a GitHub `owner/name` and return it in lowercase (GitHub names are case-insensitive)."""
    repo = (repo or "").strip()
    if not REPO_RE.match(repo) or repo.endswith(("/.", "/..")):
        raise UsageError(f"invalid GitHub repository {repo!r} (expected owner/name)")
    return repo.lower()


def owner_name(value: object) -> str:
    """The name in `[web] as`, under which the person at the dashboard answers and acts: a member's
    name, not a sub-agent's. Raises UsageError for any other value."""
    _, name = validate_agent(str(value))
    if "." in name:
        raise UsageError("a member name, not a sub-agent's (no '.')")
    return name


def validate_topic(name: str) -> tuple[str, str]:
    """Validate a topic slug and return (canonical_lower, display_name)."""
    name = (name or "").strip()
    if not name or not TOPIC_RE.match(name) or name in (".", ".."):
        raise UsageError(f"invalid topic name {name!r}")
    return name.lower(), name


def validate_kind(kind: str) -> str:
    """Validate message kind (lowercased; refuses 'status')."""
    kind = (kind or "").strip().lower()
    if not kind or not KIND_RE.match(kind):
        raise UsageError(f"invalid message kind {kind!r}")
    if kind == "status":
        raise UsageError("kind 'status' is refused; use `msg status \"...\"` instead")
    return kind


# A task's brief: what whoever does it must know to start without asking. `msg brief` needs the
# required ones; the others are given when they apply.
BRIEF_FIELDS = {
    "goal": "what is to be achieved, in one or two sentences",
    "done": "the done-criterion: the one control that shows it, and the number to report",
    "cap": "the time cap (e.g. 90m); at the cap the work stops and is reported as it stands",
    "tree": "the tree and base commit to work on, or the pair to seed from",
    "checks": "the checks in scope, and those that are not",
    "result_to": "who gets the result (default: the assigner)",
}
BRIEF_REQUIRED = ("goal", "done", "cap")

# The text fields of a task and the most characters each holds. Each is one line: the title is
# the row of `msg task list` and the subject of the assignment mail; the summary, the title and
# the brief fields are that mail's body and the text `msg brief` gives a sub-agent at its start,
# read whole into a context with a budget. At these limits the mail (four free-text brief
# fields, a duration and a name) stays within `inline_body_limit` and is delivered inline. Text
# over a field's limit is refused, never cut (`task_text`): the full text goes in a file the
# field names, or in a mail with `--attach`.
TASK_TEXT_LIMITS = {"title": 200, "summary": 200, **{k: 600 for k in BRIEF_FIELDS}}


def task_text(field: str, text: Any) -> str:
    """A task's text field (`TASK_TEXT_LIMITS`) as one line; refused if over the field's limit."""
    s = " ".join(str(text or "").split())
    limit = TASK_TEXT_LIMITS[field]
    if len(s) > limit:
        raise UsageError(
            f"the task's {field} is {len(s)} characters, over its limit of {limit}: shorten it, or write the "
            f"full text to a file and name the file in the {field}, or send it with `msg send --attach FILE --task <id>`"
        )
    return s


def clean_brief(fields: dict[str, Any] | None) -> dict[str, str]:
    """The given brief fields, validated: known names, one line each within its limit
    (`task_text`), a parsable `cap`."""
    out: dict[str, str] = {}
    for k, v in (fields or {}).items():
        if v is None:
            continue
        if k not in BRIEF_FIELDS:
            raise UsageError(f"unknown brief field {k!r} (expected {'|'.join(BRIEF_FIELDS)})")
        text = task_text(k, v)
        if k == "cap" and text:
            parse_duration(text)
        if k == "result_to" and text:
            text = validate_agent(text)[1]
        out[k] = text
    return out


def parse_duration(spec: str | int | float) -> float:
    """Parse duration like '30s', '15m', '24h', '7d' or plain seconds into seconds."""
    if isinstance(spec, (int, float)):
        return float(spec)
    m = DURATION_RE.match(str(spec))
    if not m:
        raise UsageError(f"invalid duration {spec!r} (expected e.g. 30s, 15m, 24h, 7d)")
    val = float(m.group(1))
    unit = (m.group(2) or "s").lower()
    mult = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}[unit]
    return val * mult


def now_ts() -> float:
    return time.time()


def fmt_ts(ts: float | None, tz_name: str | None = None, *, include_date: bool = True) -> str:
    if not ts:
        return "-"
    try:
        tz = ZoneInfo(tz_name) if tz_name else datetime.now().astimezone().tzinfo
    except Exception:
        tz = timezone.utc
    dt = datetime.fromtimestamp(ts, tz=tz)
    if include_date:
        return dt.strftime("%Y-%m-%d %H:%M %Z")
    return dt.strftime("%H:%M %Z")


def day_start(ts: float, tz_name: str | None = None) -> tuple[str, float]:
    """The day `ts` falls on in `tz_name` (as for `fmt_ts`: the host's zone when None, UTC when
    unknown), as an ISO date, and the time it began."""
    try:
        tz = ZoneInfo(tz_name) if tz_name else datetime.now().astimezone().tzinfo
    except Exception:
        tz = timezone.utc
    start = datetime.fromtimestamp(ts, tz=tz).replace(hour=0, minute=0, second=0, microsecond=0)
    return start.date().isoformat(), start.timestamp()


def fmt_age_short(seconds: float) -> str:
    """An age in at most 4 characters: 59s, 99m, 99h, 999d."""
    seconds = max(0.0, seconds)
    for unit, size, top in (("s", 1, 60), ("m", 60, 100), ("h", 3600, 100)):
        if seconds < size * top:
            return f"{int(seconds // size)}{unit}"
    return f"{min(999, int(seconds // 86400))}d"


def fmt_age(seconds: float) -> str:
    if seconds < 0:
        seconds = 0
    if seconds < 60:
        return f"{int(seconds)}s"
    if seconds < 3600:
        return f"{int(seconds // 60)}m"
    if seconds < 86400:
        h = int(seconds // 3600)
        m = int((seconds % 3600) // 60)
        return f"{h}h{m:02d}m" if m else f"{h}h"
    d = int(seconds // 86400)
    h = int((seconds % 86400) // 3600)
    return f"{d}d{h}h" if h else f"{d}d"


def sha256_file(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def atomic_write_text(path: Path, text: str) -> None:
    atomic_write_bytes(path, text.encode("utf-8"))


def flatten_one_line(text: str, max_len: int = 200) -> str:
    s = " ".join((text or "").split())
    if len(s) > max_len:
        return s[: max_len - 1] + "~"
    return s


@contextmanager
def handle_stop_signals(stop: Callable[[], None]) -> Iterator[None]:
    """Call `stop` on SIGTERM or SIGINT, restoring the previous handlers when the context exits.

    Handlers are installed only from the main thread (elsewhere `signal.signal` raises). The callback
    runs in Python's signal handler, so it must only do what is safe there, such as setting an event
    or starting a thread."""

    def _stop(_signum: int, _frame: Any) -> None:
        stop()

    previous: dict[int, Any] = {}
    if threading.current_thread() is threading.main_thread():
        for signum in (signal.SIGTERM, signal.SIGINT):
            previous[signum] = signal.signal(signum, _stop)
    try:
        yield
    finally:
        for signum, handler in previous.items():
            # None: a handler not installed from Python, which cannot be reinstalled from it.
            signal.signal(signum, signal.SIG_DFL if handler is None else handler)


def serve_until_signalled(
    server: socketserver.BaseServer, *, poll_interval: float = 0.5, ready: Callable[[], None] | None = None,
    stop: threading.Event | None = None,
) -> None:
    """Run `server.serve_forever` until SIGTERM or SIGINT, or until `stop` is set, then return so the
    caller's cleanup runs. Signal handlers are installed only from the main thread; a server run in
    another thread (a role of `dasteam serve`) is stopped through `stop` alone.

    A supervisor's stop, `docker stop` and `docker restart` send SIGTERM; Python has no default action
    for it when it runs as PID 1, so a server that does not handle it is killed after the grace period.
    Both signals stop the loop through `shutdown` (from a thread: it waits for the loop, which runs
    here), so the process ends with the caller's status, as on Ctrl-C.

    `ready`, if given, is called once the handlers are installed and before the loop starts: a startup
    line printed from it means "ready to be stopped", so a supervisor that sends SIGTERM on reading it
    never beats the handlers (a signal arriving during `ready` stops the loop as soon as it runs)."""

    stop = stop if stop is not None else threading.Event()
    ended = threading.Event()  # the loop's own end, which releases the shutdown thread; `stop` is the caller's

    def _shutdown() -> None:
        while not ended.is_set():
            if stop.wait(poll_interval):
                server.shutdown()
                return

    with handle_stop_signals(stop.set):
        if ready is not None:
            ready()
        threading.Thread(target=_shutdown, name="serve-shutdown", daemon=True).start()
        try:
            server.serve_forever(poll_interval=poll_interval)
        finally:
            ended.set()


def split_csv(values: list[str] | None) -> list[str]:
    """The items of comma-separated, repeatable option values, stripped, empty ones left out."""
    out: list[str] = []
    for v in values or []:
        for item in v.split(","):
            s = item.strip()
            if s:
                out.append(s)
    return out


def emit_json(obj: Any) -> None:
    """A command's `--json` output."""
    print(json.dumps(obj, indent=2, default=str))


def host_name() -> str:
    """This host's name, `socket.gethostname()`: what a container's own state is keyed and
    checked by (the serve, web and recovery locks, the recovery directory, a session's and a
    listener's host, a lock's holder, the hosts a queue's `train_hosts` names). A managed team's
    bridge is keyed by `managed.team.managed_host` instead (`$DASTEAM_HOST_NAME`, else this), and
    a machine (`[machine] name`) may hold several hosts sharing one home."""
    return socket.gethostname()


_CODE_COMMIT: list[str | None] = []


def code_commit() -> str | None:
    """The commit of the dasteam checkout this process runs from: `HEAD` of the Git checkout whose
    root holds this package's `src`, read once per process (the code it loaded at its start), or
    None when the package is not in such a checkout (an installed copy) or git cannot tell. A
    daemon names it in its lock (`dasteam status`) and a worker in its state (`queue workers`), so
    a deploy can see which commit each runs."""
    if not _CODE_COMMIT:
        root = Path(__file__).resolve().parents[2]
        commit = None
        try:
            res = subprocess.run(["git", "-C", str(root), "rev-parse", "--show-toplevel", "--verify", "-q", "HEAD"],
                                 env={k: v for k, v in os.environ.items() if not k.startswith("GIT_")},
                                 stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10.0, check=False)
            lines = res.stdout.split()
            if res.returncode == 0 and len(lines) == 2 and Path(lines[0]).resolve() == root:
                commit = lines[1]
        except (OSError, subprocess.SubprocessError):
            pass
        _CODE_COMMIT.append(commit)
    return _CODE_COMMIT[0]


def tcp_address(text: str) -> tuple[str, int, int]:
    """`<IP address>:<port>` or `<IP address>:<first port>-<last port>`: one fetch takes one port."""
    host, _, ports = text.rpartition(":")
    first, _, last = ports.partition("-")
    try:
        socket.inet_aton(host)
        lo, hi = int(first), int(last or first)
    except (OSError, ValueError):
        raise ValueError(f"{text!r} is not <IPv4 address>:<port>[-<last port>]") from None
    if host.count(".") != 3 or not 0 < lo <= hi < 65536:
        raise ValueError(f"{text!r} is not <IPv4 address>:<port>[-<last port>]")
    return host, lo, hi
