# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The limits of the CLI accounts of managed members (docs/managed.md, "Account limits").

The bridge of a host asks each CLI that has a managed member there (`LimitPoller`), since it runs as
the login whose accounts they use. For members on an execution host it has that host ask, over their
ssh login (`dasteam managed limits`). It publishes the answer as `limits:<host>:<cli>`, overwritten by
the next; the dashboard and the monitor read it (`account_limits`).

Of a container's provider accounts (docs/accounts.md) its bridge publishes which they are, as
`accounts:<host>` (`Accounts.state`), and reads each that is signed in, also one no member uses. Such a
reading, `account_limits:<account>:<who>`, is the account's on every machine whose login has the same
`who`, by whichever bridge read it last. A login that does not tell its `who` has a reading per host.

An account is a pair (where, what) here: (host, CLI) for the login a CLI finds on a host, (`who` after
`SHARED`, account) for a provider account, (host, account) for one without `who`.
"""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from ..accounts import Accounts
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
NAMED_PREFIX = "account_limits:"
HOLDERS_PREFIX = "accounts:"
SHARED = "="  # before a `who` in the place of a host, whose name cannot start with it
# Why an account's limits could not be read, as published: these codes only, never what a CLI said.
ERROR_CODES = ("not_signed_in", "timeout", "unreachable", "no_report", "unreadable")


def holders(store: Any) -> dict[str, dict[str, Any]]:
    """What the bridges last published of their containers' accounts, by host."""
    return {str(r.get("host")): r for r in sorted(store.current_services(prefix=HOLDERS_PREFIX), key=lambda r: str(r.get("host")))}


def account_key(host: str, account: str, held: Mapping[str, Mapping[str, Any]]) -> tuple[str, str]:
    """Provider account `account` as `host` has it, by what `held` (`holders`) says of its login there."""
    who = next((r.get("who") for r in (held.get(host) or {}).get("accounts") or [] if r.get("account") == account), None)
    return f"{SHARED}{who}" if who else host, account


def is_named(key: tuple[str, str]) -> bool:
    """Whether `key` is a provider account, not the login a CLI finds on a host."""
    return "/" in key[1]


def account_of(host: str, member: Mapping[str, Any],
               held: Mapping[str, Mapping[str, Any]] | None = None) -> tuple[str, str] | None:
    """The account a managed member of a team on `host` uses: its provider account, else the default
    account of the host it runs on (from `held`: `holders`), else the login its CLI finds there. None
    when it cannot be asked for: another CLI, or a member behind a gateway."""
    cli = str(member.get("cli") or "")
    if cli not in LIMIT_CLIS or member.get("proxy"):
        return None
    on, held = str(member.get("host") or host), held or {}
    account = member.get("account") or ((held.get(on) or {}).get("default") or {}).get(cli)
    return account_key(on, str(account), held) if account else (on, cli)


def account_name(key: tuple[str, str]) -> str:
    """An account for people: `claude/work`, or `Claude on <host>`."""
    where, what = key
    if where.startswith(SHARED):
        return what
    return f"{what.capitalize() if what != 'agy' and not is_named(key) else what} on {where}"


def _error_code(reason: str) -> str:
    """The code of `ERROR_CODES` for a failure, by how our own reasons start."""
    for start, code in (("not signed in", "not_signed_in"), ("timeout", "timeout"), ("ssh", "unreachable"),
                        ("cannot run ssh", "unreachable"), ("ran a model turn", "no_report")):
        if reason.startswith(start):
            return code
    return "unreadable"


def _readings(store: Any) -> list[tuple[tuple[str, str], dict[str, Any]]]:
    """Every reading with its account."""
    return [((str(r.get("host")), str(r.get("cli"))), r) for r in store.current_services(prefix=PREFIX)] + \
        [((f"{SHARED}{r['who']}" if r.get("who") else str(r.get("host")), str(r.get("account"))), r)
         for r in store.current_services(prefix=NAMED_PREFIX)]


def account_limits(store: Any, now: float, *, max_age_s: float = LIMITS_SHOWN_S) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Each account's limits as last read, at most `max_age_s` ago, without the windows that were
    reset since. A window without a reset time counts while its reading is recent."""
    out: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for key, row in _readings(store):
        age = now - float(row.get("read_at") or 0.0)
        if age <= max_age_s:
            out[key] = [
                w for w in row.get("limits") or []
                if (w["resets_at"] > now if w.get("resets_at") else age <= LIMITS_SHOWN_S)]
    return out


def account_limit_readings(store: Any, now: float, *, max_age_s: float = LIMITS_KEPT_S) -> dict[tuple[str, str], dict[str, Any]]:
    """Each account's last limit reading at most `max_age_s` ago with its `age_s`, `stale` flag
    (older than `LIMITS_SHOWN_S`), and non-reset `limits`. Windows without a reset time are kept
    while the reading is kept so stale readings remain visible greyed out."""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for key, row in _readings(store):
        read_at = float(row.get("read_at") or 0.0)
        age = max(0.0, now - read_at)
        if age <= max_age_s:
            kept = [w for w in row.get("limits") or [] if not w.get("resets_at") or w["resets_at"] > now]
            if kept:
                out[key] = {
                    "limits": kept,
                    "age_s": round(age),
                    "stale": age > LIMITS_SHOWN_S,
                }
    return out


def account_table(store: Any, now: float, teams: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The provider accounts for the dashboard's Accounts card, by name: each with its last reading
    (`limits`, `limits_age_s`, `limits_stale`), the `hosts` that have it (`signed_in`, `default`,
    `error`: a code of `ERROR_CODES`), and the `members` of `teams` (`Managed.list`) on it. One label that is
    two accounts on two hosts is two rows, each with the other's hosts in `clash`; `same_as` has the
    other labels of one account."""
    held = holders(store)
    rows: dict[tuple[str, str], dict[str, Any]] = {}

    def row(key: tuple[str, str]) -> dict[str, Any]:
        return rows.setdefault(key, {"account": key[1], "hosts": [], "members": [], "clash": [], "same_as": []})

    signed_out = []
    for host, h in held.items():
        for r in h.get("accounts") or []:
            account = str(r.get("account"))
            at = {"host": host, "signed_in": bool(r.get("signed_in")), "error": r.get("error"),
                  "default": account in (h.get("default") or {}).values()}
            if r.get("signed_in") or r.get("who"):
                row(account_key(host, account, held))["hosts"].append(at)
            else:
                signed_out.append((host, account, at))
    for host, account, at in signed_out:  # nothing tells whose it was: with the label's account when there is one
        known = [k for k in rows if k[1] == account and k[0].startswith(SHARED)]
        row(known[0] if len(known) == 1 else (host, account))["hosts"].append(at)
    for t in teams:
        for m in t["members"]:
            key = account_of(str(t["host"]), m, held)
            if key is not None and is_named(key):
                row(key)["members"].append({"topic": t["topic"], "name": m["name"]})
    readings = account_limit_readings(store, now)
    for key, r in rows.items():
        reading = readings.get(key) or {}
        r.update(limits=reading.get("limits") or [], limits_age_s=reading.get("age_s"), limits_stale=bool(reading.get("stale")))
        if key[0].startswith(SHARED):
            r["clash"] = sorted({h["host"] for k, other in rows.items() if k != key and k[1] == key[1] and k[0].startswith(SHARED)
                                 for h in other["hosts"]})
            r["same_as"] = sorted(k[1] for k in rows if k[0] == key[0] and k[1] != key[1] and
                                  k[1].split("/")[0] == key[1].split("/")[0])
    return [rows[k] for k in sorted(rows, key=lambda k: (k[1], k[0]))]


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
    With `accounts`, this container's, also each of those that is signed in.

    `read` asks a CLI here; `ask` has an execution host ask its own (`Managed.remote_limits`). What
    another bridge can read too, an execution host's login or a provider account, is skipped while
    its reading is younger than `interval_s`."""

    def __init__(self, store: Any, host: str, cwd: Path, *, interval_s: float = LIMITS_INTERVAL_S,
                 read: Callable[[str, Path], list[dict[str, Any]] | None] = read_limits,
                 ask: Callable[[str, str, str], list[dict[str, Any]] | None] | None = None,
                 read_detail: Callable[..., tuple[list[dict[str, Any]] | None, str | None]] | None = None,
                 ask_detail: Callable[..., tuple[list[dict[str, Any]] | None, str | None]] | None = None,
                 accounts: Accounts | None = None) -> None:
        self.store = store
        self.host = host
        self.cwd = cwd
        self.interval_s = interval_s
        self.read = read
        self.ask = ask
        self._read_detail = read_detail if read_detail is not None else (read_limits_detail if read is read_limits else None)
        self._ask_detail = ask_detail
        self.accounts = accounts
        self._published: tuple[dict[str, Any], float] | None = None  # the `accounts:` row, and when
        # All by account.
        self._asked: dict[tuple[str, str], float] = {}
        self._wrote: dict[tuple[str, str], float] = {}
        self._down: set[tuple[tuple[str, str], str, Any]] = set()
        self._refused: set[tuple[str, str]] = set()
        self._failed: dict[tuple[str, str], str] = {}

    def poll_once(self, *, stop: threading.Event | None = None) -> None:
        mine = self.accounts.state() if self.accounts is not None and self.accounts.enabled else {"accounts": [], "default": {}}
        held = {**holders(self.store), self.host: mine}
        # Where each account is read: here when it is signed in here, else where a member runs on it.
        at = {account_key(self.host, r["account"], held): self.host for r in mine["accounts"] if r["signed_in"]}
        accounts: dict[tuple[str, str], list[str]] = {key: [] for key in at}  # and the topics that use each
        down: set[tuple[tuple[str, str], str, Any]] = set()
        for team in self.store.list_managed_teams():
            if team["host"] != self.host:
                continue
            of = {}
            for m in self.store.list_managed_members(topic=team["topic"]):
                if account := account_of(self.host, m, held):
                    of[str(m["name"]).lower()] = account
                    accounts.setdefault(account, []).append(team["topic"])
                    at.setdefault(account, str(m.get("host") or self.host))
            if of:
                down |= {(of[r["agent_key"]], r["agent_key"], r.get("down_until"))
                         for r in self.store.who(topic=team["topic"], include_all=False)
                         if r["agent_key"] in of and r.get("down") == "usage limit"}
        hit = {account for account, _, _ in down - self._down}
        self._down = down
        for account in sorted(accounts.keys() - self._refused):
            if stop is not None and stop.is_set():
                return
            host, named = at[account], account[1] if is_named(account) else None
            cli = named.split("/")[0] if named else account[1]
            what = f"{named or cli} on {host}"
            asked = self._asked.get(account)
            if asked is not None and account not in hit and now_ts() - asked < self.interval_s:
                continue
            if host != self.host and self.ask is None and self._ask_detail is None:
                continue
            if (named or host != self.host) and self._read_by_another(account):
                self._failed.pop(account, None)
                continue
            self._asked[account] = now_ts()
            try:
                if host != self.host:
                    found, err = self._ask_host(accounts[account], host, cli, named)
                elif named:
                    found, err = self._read_account(cli, named)
                else:
                    found, err = self._read_detail(cli, self.cwd) if self._read_detail is not None else (self.read(cli, self.cwd), None)
            except SpentTokens:
                self._failed[account] = "ran a model turn"
                self._refuse(account, f"{what} ran a model turn for its usage report")
                continue
            except NoLimitsCommand:
                self._failed.pop(account, None)
                self._refuse(account, f"{host} runs older dasteam code, without `managed limits` ({named or cli})")
                continue
            if found is not None:
                if account in self._failed:
                    del self._failed[account]
                    print(f"dasteam managed serve: {what} limits read recovered", file=sys.stderr, flush=True)
                self._wrote[account] = read_at = now_ts()
                who = account[0].removeprefix(SHARED) if account[0].startswith(SHARED) else None
                self.store.report_service(
                    name=f"{NAMED_PREFIX}{named}:{who or '@' + host}" if named else f"{PREFIX}{host}:{cli}", fresh_s=LIMITS_KEPT_S,
                    data={**({"account": named, "who": who, "host": host} if named else {"host": host, "cli": cli}),
                          "limits": found, "read_at": read_at})
            else:
                reason = err or "no limits returned"
                self._asked[account] = now_ts() - self.interval_s + min(LIMITS_RETRY_S, self.interval_s)
                if account not in self._failed:
                    self._failed[account] = reason
                    print(f"dasteam managed serve: {what} limits read failed: {reason}",
                          file=sys.stderr, flush=True)
        self._publish(mine, held)

    def _publish(self, mine: dict[str, Any], held: dict[str, dict[str, Any]]) -> None:
        """This container's accounts, each with the code of why its limits could not be read last
        (`error`): when that changed, and every `interval_s`. Nothing where it has none and never had."""
        name = f"{HOLDERS_PREFIX}{self.host}"
        if not mine["accounts"] and not any(r.get("name") == name for r in self.store.current_services(prefix=name)):
            return
        rows = []
        for r in mine["accounts"]:
            reason = self._failed.get(account_key(self.host, r["account"], held)) if r["signed_in"] else "not signed in"
            rows.append({**r, "error": _error_code(reason) if reason else None})
        data = {"host": self.host, "default": mine["default"], "accounts": rows}
        if self._published is not None and self._published[0] == data and now_ts() - self._published[1] < self.interval_s:
            return
        self.store.report_service(name=name, fresh_s=LIMITS_KEPT_S, data={**data, "read_at": now_ts()})
        self._published = (data, now_ts())

    def _read_account(self, cli: str, account: str) -> tuple[list[dict[str, Any]] | None, str | None]:
        """The limits of provider account `account`, asked here."""
        if self.accounts is None or not self.accounts.enabled or self._read_detail is None:
            return None, "no accounts on this host"
        try:
            env = self.accounts.reading_env(account)
        except (UsageError, OSError) as e:
            return None, str(e)
        return self._read_detail(cli, self.cwd, env=env)

    def _ask_host(self, topics: list[str], host: str, cli: str,
                  account: str | None = None) -> tuple[list[dict[str, Any]] | None, str | None]:
        """Through the first of `topics` that lists `host` as an ssh host; (None, reason) when none does."""
        for topic in topics:
            try:
                if self._ask_detail is not None:
                    return self._ask_detail(topic, host, cli, *([account] if account else []))
                assert self.ask is not None
                if account:
                    return None, "no reader for accounts"
                return self.ask(topic, host, cli), None
            except UsageError:
                continue
        return None, "host not in ssh_hosts"

    def _read_by_another(self, account: tuple[str, str]) -> bool:
        """Whether that host's own bridge, or another team's, read `account` within the interval."""
        for key, row in _readings(self.store):
            if key == account:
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
