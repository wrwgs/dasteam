# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`store_ports`: alert when this host's connections to the store server pass half its ephemeral ports.

It runs in `dasteam serve` on every host with a remote store, not in the monitor (one per store):
only the host itself sees its sockets. It asks the store nothing until there is something to tell.
When the ports are gone the store cannot be reached either, so the line goes to the log at once, and
the alert is sent again at each check until the store takes it, also after the count has fallen."""

from __future__ import annotations

import sys
import threading
import urllib.parse
from typing import Any, Callable

from ..config import DasteamConfig
from ..platform import ports
from ..store.client import RemoteStore
from ..util import fmt_ts, now_ts

KIND = "store_ports"
INTERVAL_S = 15.0


def store_port(url: str | None) -> int | None:
    """The TCP port of a remote store's URL; None for a local store or a Unix socket."""
    if not url or url.startswith("unix://"):
        return None
    parsed = urllib.parse.urlparse(url)
    return parsed.port or (443 if parsed.scheme == "https" else 7742)


class PortWatch:
    def __init__(self, store: Any, config: DasteamConfig, *, host: str, port: int,
                 count: Callable[..., int | None] = ports.client_sockets, limit: int | None = None) -> None:
        self.store, self.config, self.host, self.port = store, config, host, port
        self.count = count
        self.limit = limit if limit is not None else ports.ephemeral_ports() // 2
        self.key = f"{KIND}:{host}"
        self.peak = 0  # of the pile-up not yet told; 0: none
        self.since = 0.0
        self.may_be_open = True  # an alert of this host may be open (one from before a restart, too)

    def _say(self, line: str) -> None:
        print(f"dasteam serve: {KIND}: {line}", file=sys.stderr, flush=True)

    def check(self) -> None:
        n = self.count(self.port, at_least=self.limit)
        if n is None:
            return
        over = n >= self.limit
        if over:
            self.since = self.since or now_ts()
            if n > self.peak:
                self.peak = n
                self._say(f"{n} sockets to port {self.port} (alert at {self.limit})")
        if self.peak:
            at = fmt_ts(self.since, self.config.timezone, include_date=False)
            now = "still growing or held" if over else f"now {n}"
            self.store.create_alert(
                kind=KIND, dedup_key=self.key,
                detail=(f"{self.host} held {self.peak} sockets to the store's port {self.port} since {at}, {now}; "
                        f"alert at {self.limit}, half its ephemeral ports. At the limit it cannot reach the store. "
                        "Usual cause: a container port forward that connects to itself after a fast restart "
                        "(docs/operations.md, Restarting a store container)"),
                fallback_manager=self.config.monitor.get("manager"), fallback_topic=self.config.monitor.get("topic"))
            self.may_be_open = True
        if not over and self.may_be_open:
            for a in self.store.list_alerts(open_only=True, limit=200):
                if a.get("dedup_key") == self.key:
                    self.store.resolve_alert(alert_id=a["id"])
            self.peak, self.since, self.may_be_open = 0, 0.0, False

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.check()
            except Exception as e:  # the store unreachable or busy: told at a later check
                self._say(f"check failed, again in {INTERVAL_S:g} s: {type(e).__name__}: {e}")
            stop.wait(INTERVAL_S)


def start(config: DasteamConfig, host: str, stop: threading.Event) -> threading.Thread | None:
    """The watch on a thread of its own; None where the store is not reached over TCP."""
    port = store_port(config.url)
    if port is None:
        return None
    watch = PortWatch(RemoteStore(config, str(config.url)), config, host=host, port=port)
    t = threading.Thread(target=watch.run, args=(stop,), name="serve-portwatch", daemon=True)
    t.start()
    return t
