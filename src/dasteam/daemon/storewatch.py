# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`store_unreachable`: alert the owner when the store is unreachable for over 2 minutes.

Because `msg wait` now retries across store restarts without timing out, a prolonged outage leaves
listeners waiting silently until someone notices. While the store is unreachable nothing can be
written to it, so outages over `store_grace_s` (default 120 s) alert out-of-band (stderr + local
OS notification, once per outage) and clear cleanly on recovery.

Runs in three places using the same tracker:
- `StoreWatch` in `dasteam serve` on hosts whose store is remote (`config.url` set), where the
  per-store monitor does not run;
- `TeamMonitor.run()` when the monitor itself talks to a remote store;
- `TeamMonitor.check_once()` on the store's host (`LocalStore`) when `[daemon] listen` is set,
  probing the local store server's `/health` endpoint and recording/auto-resolving a store alert
  and owner notice while `LocalStore` remains writable.
"""

from __future__ import annotations

import http.client
import math
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

from ..config import DasteamConfig
from ..platform.notify import notify_owner
from ..store.client import RemoteStore
from ..util import StoreUnavailable, UsageError, flatten_one_line, fmt_age, fmt_ts, now_ts

KIND = "store_unreachable"
DEFAULT_GRACE_S = 120.0
INTERVAL_S = 15.0
OWNER_QUESTION_PREFIX = "Store server unreachable ("

# Transient store reachability errors (excludes StoreBusy and permanent 401/403 Usage/Runtime errors
# on RPC paths; `/health` probes additionally treat non-ok HTTP errors as unhealthy).
TRANSIENT_STORE_ERRORS: tuple[type[BaseException], ...] = (
    StoreUnavailable,
    http.client.HTTPException,
    ConnectionError,
    TimeoutError,
)


def configured_store_grace_s(config: DasteamConfig, override: float | None = None) -> float:
    """Grace seconds before an unreachable store alerts the owner (0 disables)."""
    raw = config.monitor.get("store_grace_s", DEFAULT_GRACE_S) if override is None else override
    if isinstance(raw, bool):
        raise UsageError("[monitor] store_grace_s must be a nonnegative number")
    try:
        value = float(raw)
        if not math.isfinite(value) or value < 0:
            raise ValueError
    except (TypeError, ValueError):
        raise UsageError("[monitor] store_grace_s must be a nonnegative number") from None
    return value


def daemon_health_url(config: DasteamConfig) -> str | None:
    """Local `http://...` URL for probing `[daemon] listen` on the store's host, else None."""
    if config.url:
        return None
    listen = config.daemon.get("listen")
    if not listen:
        return None
    from ..tui.web import parse_listen
    try:
        host, port = parse_listen(str(listen))
    except UsageError:
        return None
    if port <= 0:
        return None
    probe_host = "127.0.0.1" if host in ("", "0.0.0.0") else ("::1" if host == "::" else host)
    return f"http://[{probe_host}]:{port}" if ":" in probe_host else f"http://{probe_host}:{port}"


class OutageTracker:
    """Track one store endpoint's unreachability and alert the owner once after `threshold_s`."""

    def __init__(
        self,
        *,
        threshold_s: float = DEFAULT_GRACE_S,
        host: str = "",
        timezone: str | None = None,
        clock: Callable[[], float] | None = None,
        wall_clock: Callable[[], float] | None = None,
        notify: Callable[[str, str], bool] | None = None,
        say: Callable[[str], None] | None = None,
    ) -> None:
        self.threshold_s = float(threshold_s)
        self.host = host
        self.timezone = timezone
        self.clock = clock or time.monotonic
        self.wall_clock = wall_clock or now_ts
        self.notify = notify or notify_owner
        self.say = say or self._default_say
        self.unreachable_since_mono: float | None = None
        self.unreachable_since_ts: float | None = None
        self.last_error: str | None = None
        self.alerted = False
        self.alerted_at_ts: float | None = None

    @staticmethod
    def _default_say(line: str) -> None:
        print(f"dasteam monitor: {KIND}: {line}", file=sys.stderr, flush=True)

    def on_failure(self, err: BaseException | str, *, target: str) -> dict[str, Any] | None:
        """Record a reachability failure; return alert info once strictly past `threshold_s`."""
        if self.threshold_s <= 0:
            return None
        now_m = self.clock()
        now_w = self.wall_clock()
        if self.unreachable_since_mono is None:
            self.unreachable_since_mono = now_m
            self.unreachable_since_ts = now_w
        self.last_error = flatten_one_line(str(err) or type(err).__name__, max_len=200)
        elapsed = max(0.0, now_m - self.unreachable_since_mono)
        if elapsed <= self.threshold_s:
            return None
        since_ts = self.unreachable_since_ts if self.unreachable_since_ts is not None else now_w
        at = fmt_ts(since_ts, self.timezone, include_date=False)
        detail = (
            f"store at {target} has been unreachable for {fmt_age(elapsed)} (since {at}): "
            f"{self.last_error}. Listeners (`msg wait`) are waiting for reconnect."
        )
        newly_alerted = not self.alerted
        if newly_alerted:
            self.alerted = True
            self.alerted_at_ts = now_w
            title = f"DasTeam: store unreachable ({self.host})" if self.host else "DasTeam: store unreachable"
            self.say(detail)
            self.notify(title, detail)
        return {
            "kind": KIND,
            "target": target,
            "since": since_ts,
            "elapsed_s": elapsed,
            "error": self.last_error,
            "detail": detail,
            "newly_alerted": newly_alerted,
        }

    def on_success(self, *, target: str) -> dict[str, Any] | None:
        """Clear outage state on recovery; return recovery info if an outage alert had fired."""
        if self.unreachable_since_mono is None:
            return None
        elapsed = max(0.0, self.clock() - self.unreachable_since_mono)
        was_alerted = self.alerted
        since_ts = self.unreachable_since_ts
        last_error = self.last_error
        self.unreachable_since_mono = None
        self.unreachable_since_ts = None
        self.last_error = None
        self.alerted = False
        self.alerted_at_ts = None
        if not was_alerted:
            return None
        self.say(f"store at {target} reachable again after {fmt_age(elapsed)}")
        return {
            "recovered": True,
            "target": target,
            "since": since_ts,
            "elapsed_s": elapsed,
            "error": last_error,
        }


class StoreWatch:
    """Host-side remote store reachability probe for `dasteam serve`."""

    def __init__(
        self,
        store: Any,
        config: DasteamConfig,
        *,
        host: str,
        threshold_s: float | None = None,
        interval_s: float = INTERVAL_S,
        clock: Callable[[], float] | None = None,
        wall_clock: Callable[[], float] | None = None,
        notify: Callable[[str, str], bool] | None = None,
    ) -> None:
        self.store = store
        self.config = config
        self.host = host
        self.interval_s = float(interval_s)
        self.target = str(getattr(store, "url", None) or config.url or config.db_path)
        grace = configured_store_grace_s(config, threshold_s)
        self.tracker = OutageTracker(
            threshold_s=grace,
            host=host,
            timezone=config.timezone,
            clock=clock,
            wall_clock=wall_clock,
            notify=notify,
            say=self._say,
        )

    def _say(self, line: str) -> None:
        print(f"dasteam serve: {KIND}: {line}", file=sys.stderr, flush=True)

    def check(self) -> dict[str, Any] | None:
        try:
            self.store.health(timeout=5.0)
        except (*TRANSIENT_STORE_ERRORS, OSError, RuntimeError) as e:
            return self.tracker.on_failure(e, target=self.target)
        return self.tracker.on_success(target=self.target)

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.check()
            except Exception as e:
                self._say(f"probe error, again in {self.interval_s:g} s: {type(e).__name__}: {e}")
            stop.wait(self.interval_s)


def start(config: DasteamConfig, host: str, stop: threading.Event) -> threading.Thread | None:
    """Start the remote-store reachability watcher on a daemon thread; None for local stores."""
    if not config.url:
        return None
    if configured_store_grace_s(config) <= 0:
        return None
    watch = StoreWatch(RemoteStore(config, str(config.url)), config, host=host)
    t = threading.Thread(target=watch.run, args=(stop,), name="serve-storewatch", daemon=True)
    t.start()
    return t
