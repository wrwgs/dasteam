# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Zero-token OS background watcher (`dasteam watch`) — replaces Codex Sol LLM listener subagents."""

from __future__ import annotations

import os
import signal
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from ..adapters.codex import wake_codex_thread
from ..config import DasteamConfig
from ..msg.service import LISTENER_RETRY_ERRORS, WaitBackoff, _guard_local, format_message_headline
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, UsageError, host_name, mailbox_command
from ..platform.local_guard import LocalServerGuard


def run_codex_watcher(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    *,
    agent: str,
    topics: list[str],
    session_id: str,
    thread_id: str,
    mode: str = "direct",
    wake_all: bool = False,
    socket_path: Path | None = None,
    debounce_s: float = 2.0,
    heartbeat_interval_s: float = 20.0,
    dry_run: bool = False,
    once: bool = False,
) -> int:
    """Persistent zero-token OS watcher: holds `listeners` row and wakes Codex root only on actionable mail."""
    # A dotted name is a sub-agent. Codex refuses app-server input to a sub-agent thread,
    # so a watcher for one could never wake it and would only raise alerts.
    if "." in agent:
        raise UsageError(
            f"{agent} is a sub-agent and cannot be woken by a watcher: use `msg wait --as {agent}` "
            f"in the foreground while waiting, and `msg check --as {agent}` between steps"
        )
    listener_id = f"codex-watch-{host_name()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
    stop = False

    def _on_sig(_s: int, _f: Any) -> None:
        nonlocal stop
        stop = True

    try:
        signal.signal(signal.SIGTERM, _on_sig)
        signal.signal(signal.SIGINT, _on_sig)
    except ValueError:
        pass

    registered = False
    backoff = WaitBackoff(store, name="dasteam watch")  # waits out a store restart or token change
    last_hb = time.monotonic()
    last_woken_id = 0
    guard = LocalServerGuard(store, config.local, session_id=session_id)

    try:
        while not stop:
            try:
                now_m = time.monotonic()
                if not registered:
                    store.register_listener(
                        listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                        session_id=session_id, host=host_name(), pid=os.getpid(),
                    )
                    registered = True
                if now_m - last_hb >= heartbeat_interval_s:
                    # A session that left (retired, done, or removed) has nobody to wake: a
                    # watcher left running would only raise codex_wake_failed alerts.
                    sess = store.get_session(session_id=session_id)
                    if not sess or sess.get("state") != "active":
                        print(f"dasteam watch: session of {agent} has ended; stopping", file=sys.stderr, flush=True)
                        return 0
                    if not store.heartbeat_listener(listener_id=listener_id).get("ok"):
                        # The row was pruned after a long stall: the session is active, so come back.
                        store.register_listener(
                            listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                            session_id=session_id, host=host_name(), pid=os.getpid(),
                        )
                    _guard_local(guard)
                    last_hb = now_m

                probe = store.unread(
                    agent=agent,
                    topics=topics,
                    mode=mode,
                    session_id=session_id,
                    wake_all=wake_all,
                )
                backoff.on_success()
                msgs = probe.get("messages") or []
                newest_id = max((int(m["id"]) for m in msgs), default=0)
                if newest_id > last_woken_id and msgs:
                    if debounce_s > 0:
                        time.sleep(debounce_s)
                        probe = store.unread(
                            agent=agent,
                            topics=topics,
                            mode=mode,
                            session_id=session_id,
                            wake_all=wake_all,
                        )
                        msgs = probe.get("messages") or []
                        newest_id = max((int(m["id"]) for m in msgs), default=0)
                        if not msgs:
                            continue  # read meanwhile (e.g. by the session itself): nothing to wake for

                    headlines = [format_message_headline(m, config.timezone) for m in msgs[:5]]
                    more = f" (+{len(msgs) - 5} more)" if len(msgs) > 5 else ""
                    prompt = (
                        f"Agent notification: {len(msgs)} new mailbox message(s) for {agent}{more}. "
                        f"Run `{mailbox_command('check', store.get_session(session_id=session_id))}` to report and read, "
                        f"then handle.\n" + "\n".join(headlines)
                    )
                    if dry_run:
                        print(prompt, flush=True)
                        last_woken_id = newest_id
                    else:
                        try:
                            wake_codex_thread(
                                thread_id=thread_id,
                                prompt=prompt,
                                socket_path=socket_path,
                            )
                            last_woken_id = newest_id
                        except Exception as e:
                            store.create_alert(
                                kind="codex_wake_failed",
                                dedup_key=f"codex_wake:{session_id}:{newest_id}",
                                agent=agent.lower(),
                                topic=topics[0] if topics else None,
                                detail=f"failed to wake Codex thread {thread_id}: {e}",
                            )
                    if once:
                        return 0

                if once:
                    return 0
                if isinstance(store, RemoteStore):
                    wait_deadline = last_hb + heartbeat_interval_s
                    wait_rem = wait_deadline - time.monotonic()
                    if wait_rem <= 0:
                        continue
                    for _ in store.stream_events(timeout=max(0.05, wait_rem), deadline=wait_deadline):
                        break
                else:
                    time.sleep(0.75)
            except LISTENER_RETRY_ERRORS as e:
                if once and not isinstance(e, StoreBusy):
                    raise
                time.sleep(backoff.on_error(e))
        return 0
    finally:
        try:
            store.unregister_listener(listener_id=listener_id)
        except Exception:
            pass
