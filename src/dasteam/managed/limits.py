# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The limits of the CLI accounts of managed members (docs/managed.md, "Account limits").

The bridge of a host asks each CLI that has a managed member there (`LimitPoller`), since it runs as
the login whose accounts they use. For members on an execution host it has that host ask, over their
ssh login (`dasteam managed limits`). It publishes the answer as `limits:<host>:<cli>`, overwritten by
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

from ..adapters.limits import LIMIT_CLIS, SpentTokens, read_limits, read_limits_detail
from ..util import StoreBusy, UsageError, now_ts
from .team import NoLimitsCommand

LIMITS_INTERVAL_S = 300.0
# How often the poller looks for a member newly down at a usage limit, whose CLI it asks at once.
LIMITS_TICK_S = 30.0
# A failed read is asked again this soon, not only at the next interval: the greyed figure is what the
# person sees until one succeeds.
LIMITS_RETRY_S = 60.0
# A reading is shown this long, so a few missed ones do not blank it.
LIMITS_SHOWN_S = 1200.0
# And is kept for longer than any window: use only grows until the reset, so an old reading still
# says that an account is at least that near its limit (the monitor's alert).
LIMITS_KEPT_S = 8 * 86400.0
PREFIX = "limits:"


def account_of(host: str, member: Mapping[str, Any]) -> tuple[str, str] | None:
    """The account (host, CLI) a managed member of a team on `host` uses, on its execution host if it
    has one. None when it cannot be asked for: another CLI, a member behind a gateway, or one on a
    provider account (docs/accounts.md): a reading is of the login the CLI finds on the host."""
    cli = str(member.get("cli") or "")
    if cli not in LIMIT_CLIS or member.get("proxy") or member.get("account"):
        return None
    return str(member.get("host") or host), cli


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


def account_limit_readings(store: Any, now: float, *, max_age_s: float = LIMITS_KEPT_S) -> dict[tuple[str, str], dict[str, Any]]:
    """Each account's last limit reading at most `max_age_s` ago with its `age_s`, `stale` flag
    (older than `LIMITS_SHOWN_S`), and non-reset `limits`. Windows without a reset time are kept
    while the reading is kept so stale readings remain visible greyed out."""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for row in store.current_services(prefix=PREFIX):
        read_at = float(row.get("read_at") or 0.0)
        age = max(0.0, now - read_at)
        if age <= max_age_s:
            kept = [w for w in row.get("limits") or [] if not w.get("resets_at") or w["resets_at"] > now]
            if kept:
                out[str(row.get("host")), str(row.get("cli"))] = {
                    "limits": kept,
                    "age_s": round(age),
                    "stale": age > LIMITS_SHOWN_S,
                }
    return out


def reset_text(resets_at: float | None, tz_name: str | None) -> str | None:
    """A reset as weekday, date and time in the team's zone: `Tue Jan 1 09:00`."""
    if not resets_at:
        return None
    try:
        tz = ZoneInfo(tz_name) if tz_name else None
    except Exception:
        tz = timezone.utc
    at = datetime.fromtimestamp(resets_at, tz=tz)
    return f"{at:%a %b} {at.day} {at:%H:%M}"


class LimitPoller:
    """Asks for the limits of the accounts that the managed members of `host`'s teams use: each every
    `interval_s`, and at once when one of its members goes down at a usage limit. One at a time.

    `read` asks a CLI here; `ask` has an execution host ask its own (`Managed.remote_limits`),
    skipped while another bridge's reading of that account is younger than `interval_s`."""

    def __init__(self, store: Any, host: str, cwd: Path, *, interval_s: float = LIMITS_INTERVAL_S,
                 read: Callable[[str, Path], list[dict[str, Any]] | None] = read_limits,
                 ask: Callable[[str, str, str], list[dict[str, Any]] | None] | None = None,
                 read_detail: Callable[[str, Path], tuple[list[dict[str, Any]] | None, str | None]] | None = None,
                 ask_detail: Callable[[str, str, str], tuple[list[dict[str, Any]] | None, str | None]] | None = None) -> None:
        self.store = store
        self.host = host
        self.cwd = cwd
        self.interval_s = interval_s
        self.read = read
        self.ask = ask
        self._read_detail = read_detail if read_detail is not None else (read_limits_detail if read is read_limits else None)
        self._ask_detail = ask_detail
        # All by account (host, CLI).
        self._asked: dict[tuple[str, str], float] = {}
        self._wrote: dict[tuple[str, str], float] = {}
        self._down: set[tuple[tuple[str, str], str, Any]] = set()
        self._refused: set[tuple[str, str]] = set()
        self._failed: dict[tuple[str, str], str] = {}

    def poll_once(self, *, stop: threading.Event | None = None) -> None:
        accounts: dict[tuple[str, str], list[str]] = {}  # and the topics that use each
        down: set[tuple[tuple[str, str], str, Any]] = set()
        for team in self.store.list_managed_teams():
            if team["host"] != self.host:
                continue
            of = {str(m["name"]).lower(): account for m in self.store.list_managed_members(topic=team["topic"])
                  if (account := account_of(self.host, m))}
            for account in of.values():
                accounts.setdefault(account, []).append(team["topic"])
            if of:
                down |= {(of[r["agent_key"]], r["agent_key"], r.get("down_until"))
                         for r in self.store.who(topic=team["topic"], include_all=False)
                         if r["agent_key"] in of and r.get("down") == "usage limit"}
        hit = {account for account, _, _ in down - self._down}
        self._down = down
        for account in sorted(accounts.keys() - self._refused):
            if stop is not None and stop.is_set():
                return
            host, cli = account
            asked = self._asked.get(account)
            if asked is not None and account not in hit and now_ts() - asked < self.interval_s:
                continue
            if host != self.host and ((self.ask is None and self._ask_detail is None) or self._read_by_another(account)):
                continue
            self._asked[account] = now_ts()
            try:
                if host == self.host:
                    found, err = self._read_detail(cli, self.cwd) if self._read_detail is not None else (self.read(cli, self.cwd), None)
                else:
                    found, err = self._ask_host(accounts[account], host, cli)
            except SpentTokens:
                self._failed.pop(account, None)
                self._refuse(account, f"{cli} on {host} ran a model turn for its usage report")
                continue
            except NoLimitsCommand:
                self._failed.pop(account, None)
                self._refuse(account, f"{host} runs older dasteam code, without `managed limits` ({cli})")
                continue
            if found is not None:
                if account in self._failed:
                    del self._failed[account]
                    print(f"dasteam managed serve: {cli} on {host} limits read recovered", file=sys.stderr, flush=True)
                self._wrote[account] = read_at = now_ts()
                self.store.report_service(
                    name=f"{PREFIX}{host}:{cli}", fresh_s=LIMITS_KEPT_S,
                    data={"host": host, "cli": cli, "limits": found, "read_at": read_at})
            else:
                reason = err or "no limits returned"
                self._asked[account] = now_ts() - self.interval_s + min(LIMITS_RETRY_S, self.interval_s)
                if account not in self._failed:
                    self._failed[account] = reason
                    print(f"dasteam managed serve: {cli} on {host} limits read failed: {reason}",
                          file=sys.stderr, flush=True)

    def _ask_host(self, topics: list[str], host: str, cli: str) -> tuple[list[dict[str, Any]] | None, str | None]:
        """Through the first of `topics` that lists `host` as an ssh host; (None, reason) when none does."""
        for topic in topics:
            try:
                if self._ask_detail is not None:
                    return self._ask_detail(topic, host, cli)
                assert self.ask is not None
                return self.ask(topic, host, cli), None
            except UsageError:
                continue
        return None, "host not in ssh_hosts"

    def _read_by_another(self, account: tuple[str, str]) -> bool:
        """Whether that host's own bridge, or another team's, read `account` within the interval."""
        for row in self.store.current_services(prefix=PREFIX):
            if (row.get("host"), row.get("cli")) == account:
                read_at = float(row.get("read_at") or 0.0)
                return read_at != self._wrote.get(account) and abs(now_ts() - read_at) < self.interval_s
        return False

    def _refuse(self, account: tuple[str, str], why: str) -> None:
        self._refused.add(account)
        print(f"dasteam managed serve: {why}; not asked again", file=sys.stderr, flush=True)

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.poll_once(stop=stop)
            except StoreBusy:
                pass
            except Exception as e:  # never let one bad pass end the poller
                print(f"dasteam managed serve: account limits: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            stop.wait(LIMITS_TICK_S)
