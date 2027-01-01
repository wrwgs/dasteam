# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""High-level msg operations: waiting with in-process heartbeats, coalescing, formatting, legacy import/export."""

from __future__ import annotations

import http.client
import os
import signal
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from ..config import DasteamConfig
from ..levels import format_free, normalize_free
from ..store.artifacts import is_locally_readable
from ..store.client import RemoteStore
from ..store.common import classify_peer_listeners
from ..store.db import LocalStore
from ..platform.local_guard import LocalServerGuard
from ..platform.process import pipe_read_end_closed
from ..util import (
    StoreBusy,
    StoreUnavailable,
    Unauthorized,
    declares_capacity,
    flatten_one_line,
    fmt_age,
    fmt_ts,
    handle_stop_signals,
    host_name,
    now_ts,
    validate_topic,
)

# Transient store/transport errors that a listener retries with bounded backoff (store restart,
# dropped connection, busy SQLite lock). Permanent errors (UsageError, 403 RuntimeError, replaced
# session) are intentionally excluded so they fail fast.
TRANSIENT_STORE_ERRORS: tuple[type[BaseException], ...] = (
    StoreUnavailable,
    StoreBusy,
    http.client.HTTPException,
    ConnectionError,
    TimeoutError,
)
# What a listener's loop hands to `WaitBackoff.on_error`, which raises a refusal it does not retry.
LISTENER_RETRY_ERRORS: tuple[type[BaseException], ...] = (*TRANSIENT_STORE_ERRORS, Unauthorized)
# How long a listener that had reached the store retries while it refuses the token: the time a
# token change may take to reach this machine's config.
REFUSED_RETRY_S = 600.0


class WaitBackoff:
    """Bounded exponential backoff and single-line disconnect/reconnect notices for a listener
    (`name`: `msg wait`, `queue wait`, `dasteam watch`).

    A refused token (`Unauthorized`) is retried only after the store was reached or was found down
    (a restart, a token change), for `REFUSED_RETRY_S`, with the token read again before each try
    unless it was given on the command line (`reread=False`); otherwise `on_error` raises it."""

    def __init__(self, store: Any = None, *, name: str = "msg wait", reread: bool = True,
                 initial_s: float = 0.25, max_s: float = 5.0) -> None:
        self.store = store
        self.name = name
        self.reread = reread
        self._reached = False
        self._refused_since: float | None = None
        self.initial_s = max(0.01, float(initial_s))
        self.max_s = max(self.initial_s, float(max_s))
        self._delay_s = self.initial_s
        self.disconnected = False

    def on_error(self, err: BaseException) -> float:
        if isinstance(err, Unauthorized):
            now = time.monotonic()
            if self._refused_since is None:
                self._refused_since = now
            if not self._reached or now - self._refused_since >= REFUSED_RETRY_S:
                raise err
            if self.reread and isinstance(self.store, RemoteStore):
                self.store.reread_token()
        else:
            self._reached = True
            self._refused_since = None
        if not isinstance(err, StoreBusy) and not self.disconnected:
            self.disconnected = True
            detail = flatten_one_line(str(err) or type(err).__name__, max_len=140)
            print(f"{self.name}: store unreachable ({detail}); retrying", file=sys.stderr, flush=True)
        delay = self._delay_s
        self._delay_s = min(self.max_s, self._delay_s * 2.0)
        return delay

    def on_success(self) -> None:
        self._reached = True
        self._refused_since = None
        if self.disconnected:
            self.disconnected = False
            print(f"{self.name}: reconnected to store", file=sys.stderr, flush=True)
        self._delay_s = self.initial_s

# A status is stale once its member has kept working this long after setting it. Activity is
# the session's last turn (msg commands, turn ends via the Stop hook); a member idling in a wait
# does not go stale, so there is no reason to refresh a true "waiting on X" on a timer.
STALE_STATUS_S = 600.0


def stale_status_minutes(row: dict[str, Any], now: float, *, active_now: bool = False) -> int | None:
    """Minutes since a member's status was set, when it is stale; else None. With `active_now`
    the member is acting at this moment (its own command or turn end)."""
    set_at = row.get("status_at")
    if not row.get("status") or set_at is None or row.get("state") in ("done", "retired"):
        return None
    activity = now if active_now else float(row.get("last_turn_at") or 0.0)
    if activity - float(set_at) <= STALE_STATUS_S:
        return None
    return int((now - float(set_at)) // 60)


def capacity_text(row: dict[str, Any]) -> str | None:
    """A roster row's free slots by level: `free L7=1,L6=2` (zero levels dropped), `standby` (a
    manager has no work for it now, see `set_standby`), `free L6=1, standby`, `free 0` for a
    member that declared none free, or None for one that never declared (and architects)."""
    levels = normalize_free(row.get("free_levels"))
    text = f"free {format_free(levels)}"
    if row.get("standby"):
        return f"{text}, standby" if levels else "standby"
    return text if levels or row.get("free_computed") or (row.get("free_at") is not None and declares_capacity(row)) else None


def capacity_tag(row: dict[str, Any]) -> str:
    """`capacity_text` as a roster tag: `[free L7=1,L6=2] `, or nothing."""
    text = capacity_text(row)
    return f"[{text}] " if text else ""


def wip_tag(row: dict[str, Any]) -> str:
    """A roster row's work in progress against its limit (`msg limit`): `[2/3] `, with the team
    when it has limits in several, or nothing."""
    wip = row.get("wip") or []
    return "".join(f"[{w['working']}/{w['limit']}{' ' + w['topic'] if len(wip) > 1 else ''}] " for w in wip)


def down_tag(row: dict[str, Any], tz: str | None = None) -> str:
    """A roster row's outage (`[down: usage limit, resets 15:00 PST] `, see `session_outage`), or
    nothing."""
    if not row.get("down"):
        return ""
    until = row.get("down_until")
    return f"[down: {row['down']}" + (f", resets {fmt_ts(float(until), tz, include_date=False)}" if until else "") + "] "


def format_status(row: dict[str, Any], now: float, tz: str | None = None) -> str:
    """A roster row's status line, marked `[>= NNm]` once it is stale (see STALE_STATUS_S) and
    led by its outage (`down_tag`), spare capacity (`capacity_tag`), work against its limit
    (`wip_tag`) and `[quiet]` for a low-traffic member (see `LocalStore.set_quiet`)."""
    quiet = "[quiet] " if row.get("quiet") else ""
    status = down_tag(row, tz) + capacity_tag(row) + wip_tag(row) + quiet + str(row.get("status") or "")
    mins = stale_status_minutes(row, now)
    return status if mins is None else f"[>= {mins}m] {status}"


def format_message_headline(m: dict[str, Any], tz: str | None = None) -> str:
    to_s = "*" if m.get("broadcast") else ",".join(m.get("to") or [])
    cc_s = f" cc:{','.join(m['cc'])}" if m.get("cc") else ""
    prio = f"!{m['priority']}" if m.get("priority") != "normal" else ""
    re_s = f" re:#{m['reply_to']}" if m.get("reply_to") else ""
    task_s = f" task:#{m['task_id']}" if m.get("task_id") else ""
    job_s = f" job:{m['job_id']}" if m.get("job_id") else ""
    arts = m.get("artifacts") or []
    art_s = f" [{len(arts)} art]" if arts else ""
    b_len = len((m.get("body") or "").encode("utf-8"))
    sz_s = f" ({b_len}B)" if b_len > 300 else ""
    ts_s = fmt_ts(m.get("created_at"), tz, include_date=False)
    tag = f"{prio} " if prio else ""
    origin_s = f"@{m['origin_topic']}" if m.get("origin_topic") else ""
    return (
        f"#{m['id']} [{m['topic']}:{m['seq']}] {ts_s} {tag}{m['sender_disp']}{origin_s} -> {to_s}{cc_s} "
        f"({m['kind']}{re_s}{task_s}{job_s}): {m['subject']}{sz_s}{art_s}"
    )


def format_artifact_line(
    a: dict[str, Any],
    *,
    config: DasteamConfig | None = None,
    msg_id: int | None = None,
) -> str:
    """Format an artifact line: filesystem path only when readable here, else `msg artifact`."""
    rel = str(a.get("path") or "")
    local: Path | None = None
    if config is not None and rel:
        local = is_locally_readable(config, rel)
    elif a.get("resolved_path"):
        cand = Path(str(a["resolved_path"]))
        try:
            if cand.is_file() and os.access(cand, os.R_OK):
                local = cand
        except OSError:
            local = None
    aid = a.get("id")
    kind = a.get("kind", "file")
    tag = f"{kind} #{aid}" if aid is not None else str(kind)
    size = a.get("size_bytes", 0)
    sha = str(a.get("sha256") or "")[:12]
    msg_s = f" msg:#{msg_id}" if msg_id is not None else ""
    if local is not None:
        return f"  artifact[{tag}]: {local} ({size}B sha256={sha}{msg_s})"
    fetch_ref = str(aid) if aid is not None else rel
    return f"  artifact[{tag}]: {rel} ({size}B sha256={sha}{msg_s}) — fetch: msg artifact {fetch_ref}"


def format_message_full(
    m: dict[str, Any],
    tz: str | None = None,
    *,
    config: DasteamConfig | None = None,
) -> str:
    lines = [format_message_headline(m, tz)]
    body = (m.get("body") or "").strip()
    if body and body != m.get("subject"):
        lines.append(body)
    for a in m.get("artifacts") or []:
        lines.append(format_artifact_line(a, config=config))
    acks = m.get("acks") or []
    if acks:
        ack_str = ", ".join(
            f"{x['agent']}" + (f"({x['note']})" if x.get("note") else "") for x in acks
        )
        lines.append(f"  acked: {ack_str}")
    return "\n".join(lines)


def format_delivery_batch(
    messages: list[dict[str, Any]],
    *,
    passive_pending: int = 0,
    headlines_only: bool = False,
    inline_budget: int = 2048,
    tz: str | None = None,
    config: DasteamConfig | None = None,
) -> str:
    """Token-budgeted formatter: inline short batches (avoiding double-reads), headlines for large bursts."""
    if not messages:
        if passive_pending:
            return f"no actionable messages ({passive_pending} passive fyi; run `msg check --fyi`)"
        return ""

    total_bytes = sum(len((m.get("body") or "").encode("utf-8")) for m in messages)
    use_headlines = headlines_only or len(messages) > 3 or total_bytes > inline_budget

    parts: list[str] = []
    for m in messages:
        if use_headlines:
            parts.append(format_message_headline(m, tz))
        else:
            parts.append(format_message_full(m, tz, config=config))

    if use_headlines:
        parts.append(f"-- {len(messages)} messages ({total_bytes}B); pull details with `msg read <id...>`")
    if passive_pending > 0:
        parts.append(f"-- +{passive_pending} passive fyi/cc held (run `msg check --fyi` when convenient)")
    return "\n\n".join(parts) if not use_headlines else "\n".join(parts)


def _guard_local(guard: LocalServerGuard) -> None:
    """One local-server check; never lets a failure reach the listener."""
    if not guard.enabled:
        return
    try:
        guard.check()
    except StoreBusy:
        pass
    except Exception:
        pass


def _stdout_pipe_closed() -> bool:
    """True when stdout is a pipe (FIFO) whose read end is closed so no caller can read output."""
    try:
        fd = sys.stdout.fileno()
    except Exception:
        return False
    return pipe_read_end_closed(fd)


def _is_orphaned(init_ppid: int) -> bool:
    """True when the parent that launched `msg wait` died (reparented) or closed its stdout pipe."""
    if init_ppid > 1 and os.getppid() != init_ppid:
        return True
    return _stdout_pipe_closed()


def _db_wal_stamp(store: Any) -> tuple[int, int, int, int] | None:
    """Stat signature of SQLite DB + WAL files for `LocalStore` (None for `RemoteStore`)."""
    if not isinstance(store, LocalStore):
        return None
    db = store.db_path
    wal = db.with_name(db.name + "-wal")
    try:
        ds = db.stat()
        d_m, d_s = ds.st_mtime_ns, ds.st_size
    except OSError:
        return None
    try:
        ws = wal.stat()
        w_m, w_s = ws.st_mtime_ns, ws.st_size
    except OSError:
        w_m, w_s = 0, 0
    return (d_m, d_s, w_m, w_s)


def _queue_behind(
    store: LocalStore | RemoteStore,
    *,
    agent: str,
    topics: list[str],
    mode: str,
    session_id: str | None,
    joined: bool,
    listener_id: str,
    host: str,
    pid: int,
    cli_kw: dict[str, Any],
    init_ppid: int,
    stop_event: threading.Event,
    backoff: WaitBackoff,
    start_mono: float,
    timeout_s: float,
    heartbeat_interval_s: float,
    poll_interval_s: float,
) -> tuple[dict[str, Any] | None, tuple[int, dict[str, Any]] | None]:
    """Wait without consuming mail until no live listener covers this wait, then claim the
    listener (atomically, see `claim_listener`). Returns `(claim, None)`, or `(None, (exit code,
    result))` when the wait ends first: the timeout (2), an orphaned process or a removed session
    (3), the queue taken by another waiter (4), a signal (130). Wakes like the wait for mail: the
    store is read when it changed (a released listener changes it), and at the heartbeat interval,
    which also finds a listener that died without releasing and keeps the queue place alive.
    `joined`: the wait belongs to a joined session, as read before it queued."""
    last_beat = time.monotonic()
    last_stamp: tuple[int, int, int, int] | None = None
    while not stop_event.is_set():
        try:
            if _is_orphaned(init_ppid):
                return None, (3, {"messages": [], "passive_pending": 0, "orphaned": True})
            now = time.monotonic()
            if timeout_s > 0 and now - start_mono >= timeout_s:
                return None, (2, {"messages": [], "passive_pending": 0})
            beat = now - last_beat >= heartbeat_interval_s or backoff.disconnected
            stamp = _db_wal_stamp(store)
            if beat or stamp is None or stamp != last_stamp:
                last_stamp = stamp
                covering, _ = classify_peer_listeners(
                    store.active_listeners(agent=agent), listener_id=listener_id, session_id=session_id,
                    mode=mode, topics=topics, allow_newer_covering=True,
                )
                if covering is None or beat:
                    claim = store.claim_listener(
                        listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                        session_id=session_id, host=host, pid=pid, require_session=joined, **cli_kw,
                    )
                    backoff.on_success()
                    if claim["status"] == "claimed":
                        return claim, None
                    if claim["status"] == "gone":
                        return None, (3, {"messages": [], "passive_pending": 0, "deregistered": True})
                    if claim["status"] == "full":
                        return None, (4, {"messages": [], "passive_pending": 0, "listener": claim["listener"],
                                          "queue_full": True})
                    last_beat = now
                else:
                    backoff.on_success()
            now_wait = time.monotonic()
            rem = timeout_s - (now_wait - start_mono) if timeout_s > 0 else float("inf")
            if timeout_s > 0 and rem <= 0:
                return None, (2, {"messages": [], "passive_pending": 0})
            if isinstance(store, RemoteStore):
                wait_deadline = last_beat + heartbeat_interval_s
                if timeout_s > 0:
                    wait_deadline = min(wait_deadline, start_mono + timeout_s)
                wait_rem = wait_deadline - now_wait
                if wait_rem <= 0:
                    continue
                for _ev in store.stream_events(timeout=max(0.05, wait_rem), deadline=wait_deadline):
                    break
            else:
                if stop_event.wait(max(0.0, min(poll_interval_s, rem))):
                    break
        except LISTENER_RETRY_ERRORS as e:
            delay = backoff.on_error(e)
            if timeout_s > 0:
                rem = timeout_s - (time.monotonic() - start_mono)
                if rem <= 0:
                    return None, (2, {"messages": [], "passive_pending": 0})
                delay = min(delay, rem)
            if stop_event.wait(delay):
                break
    return None, (130, {"messages": [], "passive_pending": 0})


def wait_for_mail(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    *,
    agent: str,
    topics: list[str],
    mode: str = "direct",
    session_id: str | None = None,
    wake_all: bool = False,
    timeout_s: float = 0.0,
    debounce_s: float | None = None,
    max_debounce_s: float | None = None,
    heartbeat_interval_s: float = 20.0,
    guard_interval_s: float = 60.0,
    poll_interval_s: float = 1.0,
    retry_initial_s: float = 0.25,
    retry_max_s: float = 5.0,
    on_queued: Callable[[dict[str, Any]], None] | None = None,
    cli_pid: int | None = None,
) -> tuple[int, dict[str, Any]]:
    """Wait indefinitely (or until timeout_s) for actionable mail with in-process heartbeats and burst coalescing.

    A member has one listener. When a live listener already covers this wait, it queues behind it
    (`on_queued` is called once with that listener) without consuming mail, and becomes the
    listener the moment the live one is gone; `timeout_s` counts the time queued. Only one wait
    may queue.

    Returns (exit_code, result_dict): exit 0 on mail arrival, 2 on timeout, 3 once the session
    was removed (a deregistered sub-agent) or the listener was orphaned, 4 at once when the
    session has a covering live listener and another wait is already queued behind it (`result["listener"]`:
    the live one, `result["queue_full"]`), or when this listener was superseded by a covering one, 130 on signal.

    `cli_pid`: the process of the CLI this wait runs in, recorded on its session when the listener
    is armed (see `register_listener`).
    """
    deb = config.wait_debounce_s if debounce_s is None else float(debounce_s)
    max_deb = config.wait_max_debounce_s if max_debounce_s is None else float(max_debounce_s)
    my_host = host_name()
    my_pid = os.getpid()
    init_ppid = os.getppid()
    listener_id = f"{my_host}-{my_pid}-{uuid.uuid4().hex[:8]}"
    # Named only when known, so a daemon of an older version still takes the claim.
    cli_kw: dict[str, Any] = {"cli_pid": cli_pid} if cli_pid else {}
    # The listener also guards the local servers (e.g. a language server) its session started.
    guard = LocalServerGuard(store, config.local, session_id=session_id)

    stop_event = threading.Event()
    backoff = WaitBackoff(store, initial_s=retry_initial_s, max_s=retry_max_s)

    start_mono = time.monotonic()  # the timeout counts the time queued behind another listener
    last_hb = start_mono
    last_guard = start_mono
    first_seen_at: float | None = None
    last_seen_count = 0
    last_change_at: float | None = None
    last_db_stamp: tuple[int, int, int, int] | None = None
    registered = False
    queued = False
    needs_reregister = False

    with handle_stop_signals(stop_event.set):
        try:
            # One listener per session (also matching session-less `--as` listeners for the same agent):
            # a covering live listener keeps it and this wait queues behind it (see `claim_listener`);
            # narrower listeners are superseded (e.g., direct -> manager/all). Whether the wait is a
            # joined session's is read before it can queue: once its place in the queue is visible, the
            # session may be removed before this thread runs on, and that must still end the wait.
            while True:
                if stop_event.is_set():
                    return 130, {"messages": [], "passive_pending": 0}
                if _is_orphaned(init_ppid):
                    return 3, {"messages": [], "passive_pending": 0, "orphaned": True}
                try:
                    sess = store.get_session(session_id=session_id) if session_id else store.get_session(agent=agent)
                    joined = sess is not None and sess.get("state") == "active"
                    claim = store.claim_listener(
                        listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                        session_id=session_id, host=my_host, pid=my_pid, **cli_kw,
                    )
                    backoff.on_success()
                    break
                except LISTENER_RETRY_ERRORS as e:
                    delay = backoff.on_error(e)
                    if timeout_s > 0:
                        rem = timeout_s - (time.monotonic() - start_mono)
                        if rem <= 0:
                            return 2, {"messages": [], "passive_pending": 0}
                        delay = min(delay, rem)
                    if stop_event.wait(delay):
                        return 130, {"messages": [], "passive_pending": 0}

            if claim["status"] == "full":
                return 4, {"messages": [], "passive_pending": 0, "listener": claim["listener"], "queue_full": True}
            if claim["status"] == "queued":
                queued = True
                if on_queued is not None:
                    on_queued(claim["listener"])
                claim, early = _queue_behind(
                    store, agent=agent, topics=topics, mode=mode, session_id=session_id, joined=joined,
                    listener_id=listener_id, host=my_host, pid=my_pid, cli_kw=cli_kw, init_ppid=init_ppid,
                    stop_event=stop_event, backoff=backoff, start_mono=start_mono, timeout_s=timeout_s,
                    heartbeat_interval_s=heartbeat_interval_s, poll_interval_s=poll_interval_s,
                )
                if early is not None:
                    return early
                last_hb = time.monotonic()
            registered = True
            for l in claim["narrower"]:
                if l.get("host") == my_host and l.get("pid") and int(l["pid"]) != my_pid:
                    try:
                        os.kill(int(l["pid"]), signal.SIGTERM)
                    except OSError:
                        pass
                try:
                    store.unregister_listener(listener_id=l["listener_id"])
                except Exception:
                    pass

            while not stop_event.is_set():
                try:
                    if _is_orphaned(init_ppid):
                        return 3, {"messages": [], "passive_pending": 0, "orphaned": True}

                    now_m = time.monotonic()
                    force_probe = False
                    if now_m - last_guard >= guard_interval_s:
                        _guard_local(guard)
                        last_guard = now_m
                    if needs_reregister:
                        force_probe = True
                        sess = (
                            store.get_session(session_id=session_id, reject_replaced=True)
                            if session_id
                            else store.get_session(agent=agent)
                        )
                        if joined and (sess is None or sess.get("state") != "active"):
                            return 3, {"messages": [], "passive_pending": 0, "deregistered": True}
                        sup, _ = classify_peer_listeners(
                            store.active_listeners(agent=agent),
                            listener_id=listener_id,
                            session_id=session_id,
                            mode=mode,
                            topics=topics,
                            allow_newer_covering=True,
                        )
                        if sup is not None:
                            return 4, {"messages": [], "passive_pending": 0, "listener": sup}
                        store.register_listener(
                            listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                            session_id=session_id, host=my_host, pid=my_pid, **cli_kw,
                        )
                        last_hb = now_m
                        needs_reregister = False
                        backoff.on_success()
                    elif now_m - last_hb >= heartbeat_interval_s:
                        force_probe = True
                        if not store.heartbeat_listener(listener_id=listener_id).get("ok"):
                            # Row is gone: session ended/removed, or we were superseded by a broader
                            # listener. Do not resurrect if inactive or already covered.
                            sess = (
                                store.get_session(session_id=session_id, reject_replaced=True)
                                if session_id
                                else store.get_session(agent=agent)
                            )
                            if sess is None or sess.get("state") != "active":
                                return 3, {"messages": [], "passive_pending": 0, "deregistered": True}
                            sup, _ = classify_peer_listeners(
                                store.active_listeners(agent=agent),
                                listener_id=listener_id,
                                session_id=session_id,
                                mode=mode,
                                topics=topics,
                                allow_newer_covering=True,
                            )
                            if sup is not None:
                                return 4, {"messages": [], "passive_pending": 0, "listener": sup}
                            store.register_listener(
                                listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                                session_id=session_id, host=my_host, pid=my_pid, **cli_kw,
                            )
                        last_hb = now_m
                        backoff.on_success()

                    # Skip redundant SQLite reads while idle and neither DB nor WAL file changed
                    # (always probe on first pass, during debounce, on heartbeat, or tight test polls).
                    cur_stamp = _db_wal_stamp(store)
                    should_probe = (
                        force_probe
                        or first_seen_at is not None
                        or last_db_stamp is None
                        or cur_stamp is None
                        or cur_stamp != last_db_stamp
                        or poll_interval_s < 0.25
                    )
                    probe_passive = 0
                    if should_probe:
                        probe = store.unread(
                            agent=agent,
                            topics=topics,
                            mode=mode,
                            session_id=session_id,
                            wake_all=wake_all,
                        )
                        backoff.on_success()
                        # Keep the pre-probe stamp: a commit during the probe must still look new on
                        # the next pass, rather than be recorded here as though the probe observed it.
                        last_db_stamp = cur_stamp
                        probe_passive = int(probe.get("passive_count", 0))
                        cnt = int(probe.get("actionable_count", 0))
                        if cnt > 0:
                            if first_seen_at is None:
                                first_seen_at = now_m
                                last_seen_count = cnt
                                last_change_at = now_m
                            elif cnt > last_seen_count:
                                last_seen_count = cnt
                                last_change_at = now_m

                            settled = deb <= 0 or (now_m - (last_change_at or now_m)) >= deb
                            capped = (now_m - first_seen_at) >= max_deb
                            if settled or capped:
                                batch = store.check_inbox(
                                    agent=agent,
                                    topics=topics,
                                    mode=mode,
                                    session_id=session_id,
                                    wake_all=wake_all,
                                    mark_read=True,
                                    from_listener=True,
                                )
                                return 0, batch

                    now_wait = time.monotonic()
                    if timeout_s > 0 and (now_wait - start_mono) >= timeout_s:
                        return 2, {"messages": [], "passive_pending": probe_passive}

                    sleep_for = poll_interval_s
                    if first_seen_at is not None and deb > 0:
                        sleep_for = min(0.2, deb)
                    elif timeout_s > 0:
                        rem = timeout_s - (now_wait - start_mono)
                        if rem <= 0:
                            return 2, {"messages": [], "passive_pending": probe_passive}
                        sleep_for = min(sleep_for, rem)

                    if isinstance(store, RemoteStore) and first_seen_at is None:
                        # Wait on SSE push up to heartbeat/timeout deadline
                        wait_deadline = last_hb + heartbeat_interval_s
                        if timeout_s > 0:
                            wait_deadline = min(wait_deadline, start_mono + timeout_s)
                        wait_rem = wait_deadline - now_wait
                        if wait_rem <= 0:
                            continue
                        for _ev in store.stream_events(timeout=max(0.05, wait_rem), deadline=wait_deadline):
                            break
                    else:
                        if stop_event.wait(sleep_for):
                            break
                except LISTENER_RETRY_ERRORS as e:
                    # Transient store restart / transport drop or busy lock: back off and retry.
                    if not isinstance(e, StoreBusy):
                        needs_reregister = True
                    delay = backoff.on_error(e)
                    if timeout_s > 0:
                        rem = timeout_s - (time.monotonic() - start_mono)
                        if rem <= 0:
                            return 2, {"messages": [], "passive_pending": 0}
                        delay = min(delay, rem)
                    if stop_event.wait(delay):
                        break

            return 130, {"messages": [], "passive_pending": 0}
        finally:
            if registered:
                try:
                    store.unregister_listener(listener_id=listener_id)
                except Exception:
                    pass
            if queued:
                try:
                    store.release_listener_waiter(waiter_id=listener_id)
                except Exception:
                    pass


def export_topic_markdown(
    store: LocalStore | RemoteStore, *, topic: str, out_dir: Path, tz: str | None = None
) -> int:
    slug, _ = validate_topic(topic)
    out_dir.mkdir(parents=True, exist_ok=True)
    msgs = store.recent_messages(topics=[slug], limit=500)
    for m in msgs:
        fname = f"{m['seq']:05d}-{m['sender_disp']}-{m['kind'].upper()}.md"
        to_s = "*" if m["broadcast"] else ", ".join(m["to"])
        header = f"To: {to_s}. From: {m['sender_disp']}. {fmt_ts(m['created_at'], tz)}."
        lines = [header]
        if m.get("cc"):
            lines.append(f"Cc: {', '.join(m['cc'])}.")
        if m.get("reply_to"):
            lines.append(f"Re: #{m['reply_to']}")
        lines.append("")
        lines.append(m.get("body") or m.get("subject") or "")
        (out_dir / fname).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(msgs)


