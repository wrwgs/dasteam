"""High-level msg operations: waiting with in-process heartbeats, coalescing, formatting, legacy import/export."""

from __future__ import annotations

import os
import re
import signal
import socket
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


def format_status(row: dict[str, Any], now: float) -> str:
    """A roster row's status line, marked `[>= NNm]` once it is stale (see STALE_STATUS_S)."""
    status = str(row.get("status") or "")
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
    poll_interval_s: float = 0.5,
) -> tuple[int, dict[str, Any]]:
    """Wait indefinitely (or until timeout_s) for actionable mail with in-process heartbeats and burst coalescing.

    Returns (exit_code, result_dict): exit 0 on mail arrival, 2 on timeout, 3 once the session
    was removed (a deregistered sub-agent), 130 on signal.
    """
    deb = config.wait_debounce_s if debounce_s is None else float(debounce_s)
    max_deb = config.wait_max_debounce_s if max_debounce_s is None else float(max_debounce_s)
    listener_id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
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
        host=socket.gethostname(),
        pid=os.getpid(),
    )

    start_mono = time.monotonic()
    last_hb = start_mono
    first_seen_at: float | None = None
    last_seen_count = 0
    last_change_at: float | None = None

    try:
        while not stop_flag:
            try:
                now_m = time.monotonic()
                if now_m - last_hb >= heartbeat_interval_s:
                    _guard_local(guard)
                    if not store.heartbeat_listener(listener_id=listener_id).get("ok"):
                        # The listener row is gone: its session ended or was removed (a sub-agent
                        # deregistered), or the row was pruned after a long stall. Only a session
                        # that is still active gets it back.
                        sess = store.get_session(session_id=session_id) if session_id else store.get_session(agent=agent)
                        if sess is None or sess.get("state") != "active":
                            return 3, {"messages": [], "passive_pending": 0, "deregistered": True}
                        store.register_listener(
                            listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                            session_id=session_id, host=socket.gethostname(), pid=os.getpid(),
                        )
                    last_hb = now_m

                probe = store.unread(
                    agent=agent,
                    topics=topics,
                    mode=mode,
                    session_id=session_id,
                    wake_all=wake_all,
                )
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
                        )
                        return 0, batch

                if timeout_s > 0 and (now_m - start_mono) >= timeout_s:
                    return 2, {"messages": [], "passive_pending": int(probe.get("passive_count", 0))}

                sleep_for = poll_interval_s
                if first_seen_at is not None and deb > 0:
                    sleep_for = min(0.2, deb)
                elif timeout_s > 0:
                    rem = timeout_s - (now_m - start_mono)
                    if rem <= 0:
                        return 2, {"messages": [], "passive_pending": int(probe.get("passive_count", 0))}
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
            store.send_message(
                topic=tname,
                sender=sender,
                to=raw_to,
                broadcast=("*" in raw_to),
                kind=kind,
                body=body or p.name,
            )
            imported += 1
        except Exception:
            skipped += 1
    return {"imported": imported, "skipped": skipped}
