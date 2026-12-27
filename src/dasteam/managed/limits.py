# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The limits of the CLI accounts of managed members (docs/managed.md, "Account limits").

The bridge of a host asks each CLI that has a managed member there (`LimitPoller`), since it runs as
the login whose accounts they use, and publishes the answer as `limits:<host>:<cli>`, overwritten by
the next; the dashboard and the monitor read it (`account_limits`).
"""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from ..adapters.limits import LIMIT_CLIS, SpentTokens, read_limits
from ..util import StoreBusy, now_ts

LIMITS_INTERVAL_S = 300.0
# How often the poller looks for a member newly down at a usage limit, whose CLI it asks at once.
LIMITS_TICK_S = 30.0
# A reading is shown this long, so a few missed ones do not blank it.
LIMITS_SHOWN_S = 1200.0
# And is kept for longer than any window: use only grows until the reset, so an old reading still
# says that an account is at least that near its limit (the monitor's alert).
LIMITS_KEPT_S = 8 * 86400.0
PREFIX = "limits:"


def account_of(host: str, member: Mapping[str, Any]) -> tuple[str, str] | None:
    """The account (host, CLI) a managed member of a team on `host` uses. None when the bridge cannot
    ask for it: another CLI, a member that runs on another host, or one behind a gateway."""
    cli = str(member.get("cli") or "")
    return (host, cli) if cli in LIMIT_CLIS and not member.get("host") and not member.get("proxy") else None


def account_limits(store: Any, now: float, *, max_age_s: float = LIMITS_SHOWN_S) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Each account's limits as last read, at most `max_age_s` ago, without the windows that were
    reset since. A window without a reset time counts while its reading is recent."""
    out: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in store.current_services(prefix=PREFIX):
        age = now - float(row.get("read_at") or 0.0)
        if age <= max_age_s:
            out[str(row.get("host")), str(row.get("cli"))] = [
                w for w in row.get("limits") or []
                if (w["resets_at"] > now if w.get("resets_at") else age <= LIMITS_SHOWN_S)]
    return out


def reset_text(resets_at: float | None, tz_name: str | None) -> str | None:
    """A reset as weekday and time in the team's zone: `Tue 09:00`."""
    if not resets_at:
        return None
    try:
        tz = ZoneInfo(tz_name) if tz_name else None
    except Exception:
        tz = timezone.utc
    return datetime.fromtimestamp(resets_at, tz=tz).strftime("%a %H:%M")


class LimitPoller:
    """Asks the CLIs of the managed members on `host` for their account's limits: each every
    `interval_s`, and at once when one of its members goes down at a usage limit. One at a time."""

    def __init__(self, store: Any, host: str, cwd: Path, *, interval_s: float = LIMITS_INTERVAL_S,
                 read: Callable[[str, Path], list[dict[str, Any]] | None] = read_limits) -> None:
        self.store = store
        self.host = host
        self.cwd = cwd
        self.interval_s = interval_s
        self.read = read
        self._asked: dict[str, float] = {}
        self._down: set[tuple[str, str, Any]] = set()
        self._refused: set[str] = set()

    def poll_once(self, *, stop: threading.Event | None = None) -> None:
        clis: set[str] = set()
        down: set[tuple[str, str, Any]] = set()
        for team in self.store.list_managed_teams():
            if team["host"] != self.host:
                continue
            cli_of = {str(m["name"]).lower(): account[1] for m in self.store.list_managed_members(topic=team["topic"])
                      if (account := account_of(self.host, m))}
            clis.update(cli_of.values())
            if cli_of:
                down |= {(cli_of[r["agent_key"]], r["agent_key"], r.get("down_until"))
                         for r in self.store.who(topic=team["topic"], include_all=False)
                         if r["agent_key"] in cli_of and r.get("down") == "usage limit"}
        hit = {cli for cli, _, _ in down - self._down}
        self._down = down
        for cli in sorted(clis - self._refused):
            if stop is not None and stop.is_set():
                return
            asked = self._asked.get(cli)
            if asked is not None and cli not in hit and now_ts() - asked < self.interval_s:
                continue
            self._asked[cli] = now_ts()
            try:
                found = self.read(cli, self.cwd)
            except SpentTokens:
                self._refused.add(cli)
                print(f"dasteam managed serve: {cli} ran a model turn for its usage report; not asked again",
                      file=sys.stderr, flush=True)
                continue
            if found is not None:
                self.store.report_service(
                    name=f"{PREFIX}{self.host}:{cli}", fresh_s=LIMITS_KEPT_S,
                    data={"host": self.host, "cli": cli, "limits": found, "read_at": now_ts()})

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.poll_once(stop=stop)
            except StoreBusy:
                pass
            except Exception as e:  # never let one bad pass end the poller
                print(f"dasteam managed serve: account limits: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            stop.wait(LIMITS_TICK_S)
