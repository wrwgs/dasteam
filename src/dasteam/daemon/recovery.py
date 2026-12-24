# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Container-local mailbox recovery. Registrations bind the mailbox to a specific live CLI."""
from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

from ..adapters.codex import default_codex_socket, wake_codex_thread
from ..config import DasteamConfig
from ..msg.service import _guard_local
from ..platform.local_guard import LocalServerGuard
from ..platform import singleton
from ..util import UsageError, handle_stop_signals, host_name, validate_topic

NOTICE = ("Agent notification: actionable mailbox mail is pending. Run `msg check --status \"...\"` (add "
          "`--free L6=1`, your free slots by level, unless you are an architect) and handle it.")
CHANNEL_NOTICE = ("Agent notification: actionable mailbox mail is pending. Run `msg check` and handle it, then re-arm "
                  "your background listener: `msg wait --status \"...\"` (add `--free L6=1`, your free slots by level, unless you are an architect).")


def directory(config: DasteamConfig) -> Path:
    return config.home / "recovery" / host_name()


def lock_path(config: DasteamConfig) -> Path:
    return directory(config) / "service.lock"


def state_path(config: DasteamConfig, sid: str) -> Path:
    return directory(config) / hashlib.sha256(sid.encode()).hexdigest()


def write_state(path: Path, value: object) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            json.dump(value, f)
            f.flush()
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def last_wake(path: Path) -> int:
    try:
        return int(path.read_text())
    except FileNotFoundError:
        return 0


def pending(store, session: dict, topics: list[str], mode: str, wake_all: bool) -> int:
    result = store.unread(agent=session["agent"], topics=topics, session_id=session["session_id"],
                          mode=mode, wake_all=wake_all)
    return max((int(m["id"]) for m in result["messages"]), default=0)


def register(store, config, agent, topics, sid, thread, socket_path, manager, wake_all, debounce):
    session = store.get_session(session_id=sid)
    if (not session or session["state"] != "active" or session["cli"] != "codex"
            or session["agent"] != agent.lower() or session.get("parent_agent")
            or session["host"] != host_name()
            or (session.get("thread_id") or sid) != thread):
        raise UsageError("recovery requires this host's active Codex root session and its original thread")
    if not singleton.holder(lock_path(config)):
        raise UsageError("start `dasteam up serve` in this container before registering")
    topics = [validate_topic(t)[0] for t in topics]
    path = state_path(config, sid).with_suffix(".json")
    write_state(path, dict(sid=sid, agent=session["agent"], thread=thread, topics=topics,
                           socket=str((socket_path or default_codex_socket()).expanduser().absolute()),
                           mode="manager" if manager else "direct", wake_all=wake_all, debounce=max(0, debounce)))


class Recovery:
    def __init__(self, store, config):
        self.store = store
        self.root = directory(config)
        self.config = config
        self.guards = {}
        self.pending_since = {}
        self.listeners: dict[str, tuple[float, dict]] = {}

    def release(self, key):
        self.pending_since.pop(key, None)
        self.guards.pop(key, None)
        if key in self.listeners:
            self.store.unregister_listener(listener_id=key)
            self.listeners.pop(key)

    def reconcile(self, path):
        reg = json.loads(path.read_text())
        sid = reg["sid"]
        key = f"codex-recovery-{host_name()}-{path.stem}"
        cursor = path.with_suffix(".cursor")
        session = self.store.get_session(session_id=sid)
        if (not session or session["state"] != "active" or session["cli"] != "codex"
                or session["host"] != host_name() or session["agent"] != reg["agent"]
                or session.get("parent_agent") or (session.get("thread_id") or sid) != reg["thread"]):
            self.release(key)
            path.unlink(missing_ok=True)
            cursor.unlink(missing_ok=True)
            return
        if any(l["listener_id"] != key for l in self.store.active_listeners(session_id=sid)):
            self.release(key)
            return
        target = dict(thread_id=reg["thread"], socket_path=Path(reg["socket"]), timeout_s=1.5)
        now = time.monotonic()
        previous = self.listeners.get(key)
        if not previous or previous[1] != reg or now - previous[0] >= 20:
            try:
                status = wake_codex_thread(**target, prompt="", check_only=True)["status"]
            except (OSError, EOFError, RuntimeError):
                self.release(key)
                return  # app-server may be restarting
            if status not in ("idle", "active"):
                self.release(key)
                return
            if not previous or previous[1] != reg or not self.store.heartbeat_listener(listener_id=key)["ok"]:
                self.store.register_listener(listener_id=key, agent=reg["agent"], topics=reg["topics"],
                                             mode=reg["mode"], session_id=sid, host=host_name(), pid=os.getpid())
            self.listeners[key] = now, reg
            if key not in self.guards:
                self.guards[key] = LocalServerGuard(self.store, self.config.local, session_id=sid)
            _guard_local(self.guards[key])
        newest = pending(self.store, session, reg["topics"], reg["mode"], reg["wake_all"])
        if newest <= last_wake(cursor):
            self.pending_since.pop(key, None)
            return
        if now - self.pending_since.setdefault(key, now) >= reg["debounce"]:
            def claim():
                current = self.store.get_session(session_id=sid)
                if not current or current["state"] != "active" or current["agent"] != reg["agent"]:
                    return False
                if any(row["listener_id"] != key for row in self.store.active_listeners(session_id=sid)):
                    return False
                latest = pending(self.store, current, reg["topics"], reg["mode"], reg["wake_all"])
                if latest <= last_wake(cursor):
                    return False
                write_state(cursor, latest)
                return True

            try:
                wake_codex_thread(**target, prompt=NOTICE, only_idle=True, before_start=claim)
            except (OSError, EOFError, RuntimeError) as e:
                self.store.create_alert(kind="codex_wake_failed", dedup_key=f"codex_wake:{sid}:{newest}",
                                        agent=reg["agent"], topic=reg["topics"][0], detail=str(e))

    def run(self, stop: threading.Event | None = None) -> None:
        """Reconcile every 2 s until SIGTERM or SIGINT (from the main thread), or until `stop` is set."""
        stopped = stop if stop is not None else threading.Event()
        try:
            with handle_stop_signals(stopped.set):
                while not stopped.is_set():
                    for path in self.root.glob("*.json"):
                        try:
                            self.reconcile(path)
                        except Exception as e:
                            print(f"dasteam recovery: {path.name}: {e}", file=sys.stderr, flush=True)
                    stopped.wait(2)
        finally:
            for key in list(self.listeners):
                self.release(key)
