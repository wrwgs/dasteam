"""High-level msg operations: waiting with in-process heartbeats, coalescing, formatting, legacy import/export."""

from __future__ import annotations

import os
import re
import select
import signal
import socket
import stat
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..platform.local_guard import LocalServerGuard
from ..util import StoreBusy, fmt_age, fmt_ts, now_ts, validate_topic

V1_HEADER_RE = re.compile(
    r"^To:\s*(?P<to>[^.]+)\.\s*From:\s*(?P<from>[^.]+)\.\s*(?P<date>.*)$",
    re.IGNORECASE,
)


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


def capacity_tag(row: dict[str, Any]) -> str:
    """A roster row's spare capacity: `[free N]`, `[standby]` (a manager has no work for it now,
    see `set_standby`), `[free N, standby]`, or nothing."""
    free = int(row.get("free") or 0)
    if row.get("standby"):
        return f"[free {free}, standby] " if free else "[standby] "
    return f"[free {free}] " if free else ""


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


def format_message_full(m: dict[str, Any], tz: str | None = None) -> str:
    lines = [format_message_headline(m, tz)]
    body = (m.get("body") or "").strip()
    if body and body != m.get("subject"):
        lines.append(body)
    for a in m.get("artifacts") or []:
        lines.append(
            f"  artifact[{a.get('kind', 'file')}]: {a.get('resolved_path', a['path'])} "
            f"({a['size_bytes']}B sha256={a['sha256'][:12]})"
        )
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
            parts.append(format_message_full(m, tz))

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


_MODE_RANK = {"direct": 0, "manager": 1, "all": 2}


def _stdout_pipe_closed() -> bool:
    """True when stdout is a pipe (FIFO) whose read end is closed so no caller can read output."""
    if not hasattr(select, "poll"):
        return False
    try:
        fd = sys.stdout.fileno()
        if not stat.S_ISFIFO(os.fstat(fd).st_mode):
            return False
        poller = select.poll()
        poller.register(fd, 0)
        events = poller.poll(0)
        return bool(events and (events[0][1] & (select.POLLERR | select.POLLHUP | select.POLLNVAL)))
    except Exception:
        return False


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


def _classify_peer_listeners(
    live: list[dict[str, Any]],
    *,
    listener_id: str,
    session_id: str | None,
    mode: str,
    topics: list[str],
    allow_newer_covering: bool = False,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Classify other live listeners of this session/agent.

    Returns `(covering_listener, narrower_listeners)`:
    - `covering_listener`: the oldest live listener that already covers `mode` and `topics`
      (strictly older than `listener_id`, or any covering listener when `allow_newer_covering=True`).
    - `narrower_listeners`: live listeners strictly narrower than `(mode, topics)` to supersede.
    """
    same_sess = [l for l in live if l.get("session_id") in (session_id, None, "")] if session_id else live
    mine = next((float(l.get("started_at") or 0.0) for l in same_sess if l["listener_id"] == listener_id), float("inf"))
    my_rank = _MODE_RANK.get(mode, 0)
    my_topics = set(topics)

    covering: list[dict[str, Any]] = []
    narrower: list[dict[str, Any]] = []
    for l in same_sess:
        if l["listener_id"] == listener_id:
            continue
        l_rank = _MODE_RANK.get(str(l.get("mode") or "direct"), 0)
        l_topics = set(l.get("topics") or [])
        covers_me = l_rank >= my_rank and my_topics <= l_topics
        if covers_me:
            if allow_newer_covering or (float(l.get("started_at") or 0.0), l["listener_id"]) < (mine, listener_id):
                covering.append(l)
        elif my_rank >= l_rank and l_topics <= my_topics:
            narrower.append(l)

    oldest = (
        min(covering, key=lambda l: (float(l.get("started_at") or 0.0), l["listener_id"]))
        if covering
        else None
    )
    return oldest, narrower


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
) -> tuple[int, dict[str, Any]]:
    """Wait indefinitely (or until timeout_s) for actionable mail with in-process heartbeats and burst coalescing.

    Returns (exit_code, result_dict): exit 0 on mail arrival, 2 on timeout, 3 once the session
    was removed (a deregistered sub-agent) or the listener was orphaned, 4 at once when the
    session already has a covering live listener (`result["listener"]`: that one), 130 on signal.
    """
    deb = config.wait_debounce_s if debounce_s is None else float(debounce_s)
    max_deb = config.wait_max_debounce_s if max_debounce_s is None else float(max_debounce_s)
    my_host = socket.gethostname()
    my_pid = os.getpid()
    init_ppid = os.getppid()
    listener_id = f"{my_host}-{my_pid}-{uuid.uuid4().hex[:8]}"
    # The listener also guards the local servers (e.g. a language server) its session started.
    guard = LocalServerGuard(store, config.local, session_id=session_id)

    stop_flag = False
    prev_sigterm = signal.getsignal(signal.SIGTERM)
    prev_sigint = signal.getsignal(signal.SIGINT)

    def _on_sig(_signum: int, _frame: Any) -> None:
        nonlocal stop_flag
        stop_flag = True

    try:
        signal.signal(signal.SIGTERM, _on_sig)
        signal.signal(signal.SIGINT, _on_sig)
    except ValueError:
        pass  # non-main thread (e.g., unit tests)

    store.register_listener(
        listener_id=listener_id,
        agent=agent,
        topics=topics,
        mode=mode,
        session_id=session_id,
        host=my_host,
        pid=my_pid,
    )

    start_mono = time.monotonic()
    last_hb = start_mono
    last_guard = start_mono
    first_seen_at: float | None = None
    last_seen_count = 0
    last_change_at: float | None = None
    last_db_stamp: tuple[int, int, int, int] | None = None

    try:
        # One listener per session (also matching session-less `--as` listeners for the same agent):
        # keep an older covering listener; supersede narrower listeners (e.g., direct -> manager/all).
        covering, narrower = _classify_peer_listeners(
            store.active_listeners(agent=agent),
            listener_id=listener_id,
            session_id=session_id,
            mode=mode,
            topics=topics,
        )
        if covering is not None:
            return 4, {"messages": [], "passive_pending": 0, "listener": covering}
        for l in narrower:
            if l.get("host") == my_host and l.get("pid") and int(l["pid"]) != my_pid:
                try:
                    os.kill(int(l["pid"]), signal.SIGTERM)
                except OSError:
                    pass
            try:
                store.unregister_listener(listener_id=l["listener_id"])
            except Exception:
                pass

        while not stop_flag:
            try:
                if _is_orphaned(init_ppid):
                    return 3, {"messages": [], "passive_pending": 0, "orphaned": True}

                now_m = time.monotonic()
                force_probe = False
                if now_m - last_guard >= guard_interval_s:
                    _guard_local(guard)
                    last_guard = now_m
                if now_m - last_hb >= heartbeat_interval_s:
                    force_probe = True
                    if not store.heartbeat_listener(listener_id=listener_id).get("ok"):
                        # Row is gone: session ended/removed, or we were superseded by a broader
                        # listener. Do not resurrect if inactive or already covered.
                        sess = store.get_session(session_id=session_id) if session_id else store.get_session(agent=agent)
                        if sess is None or sess.get("state") != "active":
                            return 3, {"messages": [], "passive_pending": 0, "deregistered": True}
                        sup, _ = _classify_peer_listeners(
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
                            session_id=session_id, host=my_host, pid=my_pid,
                        )
                    last_hb = now_m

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
                    last_db_stamp = _db_wal_stamp(store)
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

                if timeout_s > 0 and (now_m - start_mono) >= timeout_s:
                    return 2, {"messages": [], "passive_pending": probe_passive}

                sleep_for = poll_interval_s
                if first_seen_at is not None and deb > 0:
                    sleep_for = min(0.2, deb)
                elif timeout_s > 0:
                    rem = timeout_s - (now_m - start_mono)
                    if rem <= 0:
                        return 2, {"messages": [], "passive_pending": probe_passive}
                    sleep_for = min(sleep_for, rem)

                if isinstance(store, RemoteStore) and first_seen_at is None:
                    # Wait on SSE push up to heartbeat/timeout slice
                    wait_slice = min(heartbeat_interval_s, timeout_s - (now_m - start_mono)) if timeout_s > 0 else heartbeat_interval_s
                    for _ev in store.stream_events(timeout=max(0.5, wait_slice)):
                        break
                else:
                    time.sleep(sleep_for)
            except StoreBusy:
                # Transient: the store stayed locked past its busy timeout.
                time.sleep(poll_interval_s)

        return 130, {"messages": [], "passive_pending": 0}
    finally:
        try:
            store.unregister_listener(listener_id=listener_id)
        except Exception:
            pass
        try:
            signal.signal(signal.SIGTERM, prev_sigterm)
            signal.signal(signal.SIGINT, prev_sigint)
        except ValueError:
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


def import_v1_topic(
    store: LocalStore, *, topic_dir: Path, topic_name: str | None = None, limit: int | None = None
) -> dict[str, int]:
    """One-way import of a v1 `~/shared/handoff/<topic>` directory into SQLite for FTS searchability."""
    if not topic_dir.is_dir():
        raise FileNotFoundError(f"v1 topic directory not found: {topic_dir}")
    tname = topic_name or topic_dir.name
    store.create_topic(tname, description=f"imported from {topic_dir}")

    md_files = sorted(
        (p for p in topic_dir.iterdir() if p.is_file() and p.suffix == ".md" and not p.name.startswith(".")),
        key=lambda p: (p.stat().st_mtime, p.name),
    )
    if limit is not None:
        md_files = md_files[-limit:]

    imported = 0
    skipped = 0
    for p in md_files:
        try:
            text = p.read_text(encoding="utf-8", errors="replace")
        except OSError:
            skipped += 1
            continue
        lines = text.splitlines()
        if not lines:
            skipped += 1
            continue
        m = V1_HEADER_RE.match(lines[0].strip())
        if not m:
            skipped += 1
            continue
        raw_to = [x.strip() for x in m.group("to").split(",") if x.strip()]
        sender = m.group("from").strip()
        # Infer kind from filename SENDER-KIND-N.md
        parts = p.stem.split("-")
        kind = parts[1].lower() if len(parts) >= 3 else "note"
        if kind == "status":
            kind = "info"
        body_start = 1
        while body_start < len(lines) and (
            lines[body_start].startswith("Re:") or not lines[body_start].strip()
        ):
            body_start += 1
        body = "\n".join(lines[body_start:]).strip()
        try:
            store.record_message(  # history: its senders do not post it now
                topic=tname,
                sender=sender,
                to=raw_to,
                kind=kind,
                body=body or p.name,
            )
            imported += 1
        except Exception:
            skipped += 1
    return {"imported": imported, "skipped": skipped}
