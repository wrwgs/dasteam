# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The fans' setting of each machine and what its worker reports of them (docs/fans.md, "From other
machines"). A mixin of `LocalStore` (`store/db.py`).

A setting is one JSON value in `queue_meta`: `{"profile": name, "curves": {profile: points}, "at"}`,
under the key `worker:<machine>:fans`. A machine has one, whatever queues its workers serve, so it
belongs to no queue (`queue_name` is empty). As a worker key it follows `rename-machine` and
`forget-machine`."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from ..fans.fand import DEFAULT_PROFILES, FIRMWARE, parse_points
from ..util import NotFound, UsageError, now_ts
from .machines import FAN_SETTING_SUFFIX, WORKER_KEY_PREFIX

NO_QUEUE = ""


def _setting_key(machine: str) -> str:
    return f"{WORKER_KEY_PREFIX}{machine}{FAN_SETTING_SUFFIX}"


def _setting(conn: sqlite3.Connection, machine: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT value_json FROM queue_meta WHERE queue_name = ? AND key = ?",
                       (NO_QUEUE, _setting_key(machine))).fetchone()
    return json.loads(row["value_json"]) if row else None


def _reports(conn: sqlite3.Connection) -> dict[str, dict[str, Any]]:
    """By machine, its newest worker state's time (`t`) and `fans` block (None without one)."""
    out: dict[str, dict[str, Any]] = {}
    for r in conn.execute(
        "SELECT key, updated_at, json_extract(value_json, '$.fans') AS fans FROM queue_meta "
        "WHERE key LIKE ? ORDER BY updated_at", (f"{WORKER_KEY_PREFIX}%:state",)):
        name = str(r["key"])[len(WORKER_KEY_PREFIX):-len(":state")]
        out[name] = {"machine": name, "t": float(r["updated_at"]), "fans": json.loads(r["fans"]) if r["fans"] else None}
    return dict(sorted(out.items()))


class FansMixin:
    def fan_states(self) -> list[dict[str, Any]]:
        """Every machine with a worker, by name: when its worker last reported (`t`) and the `fans`
        block of that report (`fans.client.FanLink.poll`), None without a fan service."""
        with self._tx(write=False) as conn:  # type: ignore[attr-defined]
            return list(_reports(conn).values())

    def fan_setting(self, machine: str) -> dict[str, Any] | None:
        """What the team set for the fans of `machine` (`set_fan_setting`), or None."""
        with self._tx(write=False) as conn:  # type: ignore[attr-defined]
            return _setting(conn, machine)

    def clear_fan_setting(self, machine: str) -> dict[str, Any] | None:
        """Withdraw the team's setting of `machine` (`set_fan_setting`): its worker then applies nothing,
        and the machine's config profile and its own commands hold again. The service keeps the profile
        it has now until it restarts. Only the key of `machine` goes. Returns the setting that was there,
        None when there was none. NotFound for a machine that has neither a worker nor a setting."""
        with self._tx(write=True) as conn:  # type: ignore[attr-defined]
            value = _setting(conn, machine)
            if value is None:
                if machine not in _reports(conn):
                    raise NotFound(f"no worker reports from a machine called {machine!r}")
                return None
            conn.execute("DELETE FROM queue_meta WHERE queue_name = ? AND key = ?", (NO_QUEUE, _setting_key(machine)))
            return value

    def set_fan_setting(self, machine: str, profile: str | None = None,
                        curve: dict[str, Any] | None = None) -> dict[str, Any]:
        """Set the fan `profile` of `machine`, or the points of one of its profiles (`curve`:
        `{"profile", "points"}`), or both; the rest of its setting stays. Its worker applies it. Refused
        for a machine without a fan service or whose service only monitors, for a profile it does not
        have and for points that are no curve. The machine's own limits are not checked here: its
        service clamps to them. Returns the whole setting."""
        if profile is None and curve is None:
            raise UsageError("a fan setting names a profile, a curve, or both")
        points: list[list[float]] | None = None
        if curve is not None:
            if not isinstance(curve, dict) or set(curve) != {"profile", "points"}:
                raise UsageError("a curve is a profile and its points")
            try:
                points = [list(p) for p in parse_points(curve["points"])]
            except ValueError as e:
                raise UsageError(str(e)) from None
        with self._tx(write=True) as conn:  # type: ignore[attr-defined]
            report = _reports(conn).get(machine)
            if report is None:
                raise NotFound(f"no worker reports from a machine called {machine!r}")
            fans = report["fans"]
            if fans is None:
                raise UsageError(f"{machine} has no fan service (docs/fans.md)")
            if fans.get("mode") == "monitor":
                raise UsageError(f"the fans of {machine} are monitored only: nothing there controls them")
            curves = list(fans.get("profiles") or DEFAULT_PROFILES)  # the built-in ones while it does not run
            if profile is not None and profile not in (*curves, FIRMWARE):
                raise UsageError(f"{machine} has no fan profile {profile!r}; there are {', '.join([*curves, FIRMWARE])}")
            if curve is not None and curve["profile"] not in curves:
                raise UsageError(f"{machine} has no fan profile {curve['profile']!r} with points; there are {', '.join(curves)}")
            value = _setting(conn, machine) or {"profile": None, "curves": {}}
            if profile is not None:
                value["profile"] = profile
            if curve is not None:
                value["curves"][curve["profile"]] = points
            value["at"] = now_ts()
            conn.execute(
                "INSERT INTO queue_meta(queue_name, key, value_json, updated_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(queue_name, key) DO UPDATE SET value_json = excluded.value_json, "
                "updated_at = excluded.updated_at",
                (NO_QUEUE, _setting_key(machine), json.dumps(value), value["at"]),
            )
            return value
