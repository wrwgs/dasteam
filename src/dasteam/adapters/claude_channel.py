# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Opt-in MCP stdio channel for a live Claude session whose mailbox listener disappeared."""
from __future__ import annotations

import json
import sys
import threading
import time

from ..daemon.recovery import CHANNEL_NOTICE, last_wake, pending, state_path, write_state
from ..platform import singleton
from ..util import host_name


class Channel:
    def __init__(self, store, config, sid, send):
        self.store = store
        self.sid = sid
        self.send = send
        self.cursor = state_path(config, sid).with_suffix(".claude-cursor")
        self.missing_since = None

    def check(self):
        session = self.store.get_session(session_id=self.sid)
        if (not session or session["state"] != "active" or session["cli"] != "claude"
                or session.get("parent_agent") or session["host"] != host_name()
                or self.store.active_listeners(session_id=self.sid)):
            self.missing_since = None
            return
        now = time.monotonic()
        if self.missing_since is None:
            self.missing_since = now
        if now - self.missing_since < 10:
            return
        mode = "manager" if session["role"] == "manager" else "direct"
        newest = pending(self.store, session, session["topics"], mode, False)
        if newest > last_wake(self.cursor):
            write_state(self.cursor, newest)
            self.send({"method": "notifications/claude/channel", "params": {"content": CHANNEL_NOTICE}})


def run_channel(store, config, sid):
    output = threading.Lock()
    stopped = threading.Event()

    def send(message):
        with output:
            print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)

    channel = Channel(store, config, sid, send)

    def watch():
        while not stopped.wait(2):
            try:
                channel.check()
            except Exception as e:
                print(f"dasteam claude-channel: {e}", file=sys.stderr, flush=True)

    worker = threading.Thread(target=watch, daemon=True)
    try:
        lock = singleton.acquire(channel.cursor.with_suffix(".claude-lock"))
    except singleton.AlreadyRunning:
        return 1
    try:
        for line in sys.stdin:
            req = json.loads(line)
            method = req.get("method")
            if method == "notifications/initialized" and not worker.is_alive():
                worker.start()
            if "id" not in req:
                continue
            if method == "initialize":
                result = {"protocolVersion": "2025-11-25", "serverInfo": {"name": "dasteam", "version": "1"},
                          "capabilities": {"experimental": {"claude/channel": {}}}}
            elif method == "ping":
                result = {}
            else:
                send({"id": req["id"], "error": {"code": -32601, "message": "Method not found"}})
                continue
            send({"id": req["id"], "result": result})
    finally:
        stopped.set()
        if worker.is_alive():
            worker.join()
        singleton.release(lock)
    return 0
