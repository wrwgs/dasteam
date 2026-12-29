# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The machine-name record (`machine_names`, one row; `dasteam.machine_names`): the dated renames
and each queue's coordinator. A mixin of `LocalStore` (`store/db.py`), which owns the connection.

Only `rename-machine` and `forget-machine` change the store's machine names (`rename_machine`,
`forget_machine`, on the store's host with the store opened locally); the dispatcher records its
queue's coordinator once (`record_coordinator`). Every reader takes the record by
`machine_names` (also an RPC, so RemoteStore readers read the same table).
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from ..machine_names import MachineNames, Rename
from ..queue.cache_prune import ALERT_KIND as CACHE_ALERT_KIND
from ..queue.speed import META_KEY as SPEED_KEY
from ..util import Conflict, UsageError, now_ts

WORKER_KEY_PREFIX = "worker:"
FAN_SETTING_SUFFIX = ":fans"  # of the key of a machine's fan setting (`store/fans.py`)
# A worker publishes its state at least this often (`queue.worker.WORKER_STALE_S`): a newer state
# is that of a worker that runs.
WORKER_ONLINE_S = 30.0
JOB_TERMINAL_STATES = ("done", "failed", "cancelled")


def _read(conn: sqlite3.Connection) -> MachineNames:
    row = conn.execute("SELECT value_json FROM machine_names WHERE id = 1").fetchone()
    return MachineNames.from_record(json.loads(row["value_json"]) if row else None)


def _write(conn: sqlite3.Connection, names: MachineNames) -> None:
    conn.execute(
        "INSERT INTO machine_names(id, value_json, updated_at) VALUES (1, ?, ?) "
        "ON CONFLICT(id) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
        (json.dumps(names.to_record()), now_ts()),
    )


def _worker_keys(conn: sqlite3.Connection, name: str) -> list[sqlite3.Row]:
    prefix = f"{WORKER_KEY_PREFIX}{name}:"
    return conn.execute(
        "SELECT queue_name, key, updated_at FROM queue_meta WHERE key >= ? AND key < ? ORDER BY queue_name, key",
        (prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1)),
    ).fetchall()


def _cache_alerts(conn: sqlite3.Connection, name: str) -> list[sqlite3.Row]:
    """The open cache-over-cap alerts of the worker `name`: dedup key
    `lake_cache_over_cap:<name>:<cache>` (`queue.worker.Worker._prune_caches`)."""
    prefix = f"{CACHE_ALERT_KIND}:{name}:"
    return conn.execute(
        "SELECT id, dedup_key FROM alerts WHERE kind = ? AND resolved_at IS NULL "
        "AND substr(dedup_key, 1, ?) = ? ORDER BY id",
        (CACHE_ALERT_KIND, len(prefix), prefix),
    ).fetchall()


def _speed_rows(conn: sqlite3.Connection) -> list[tuple[str, dict[str, Any]]]:
    """Each queue's speed table (`queue.speed.SpeedTable`, key `machine_speed`): (queue, record)."""
    out = []
    for r in conn.execute("SELECT queue_name, value_json FROM queue_meta WHERE key = ? ORDER BY queue_name",
                          (SPEED_KEY,)).fetchall():
        try:
            rec = json.loads(r["value_json"])
        except ValueError:
            continue
        if isinstance(rec, dict) and isinstance(rec.get("machines"), dict):
            out.append((str(r["queue_name"]), rec))
    return out


def _write_speed(conn: sqlite3.Connection, queue: str, rec: dict[str, Any]) -> None:
    conn.execute("UPDATE queue_meta SET value_json = ?, updated_at = ? WHERE queue_name = ? AND key = ?",
                 (json.dumps(rec), now_ts(), queue, SPEED_KEY))


def _renamed_names(names: MachineNames) -> set[str]:
    """The names renamed machines have now: each rename's NEW, unless a later rename took it on."""
    current: set[str] = set()
    for r in names.renames:
        current.discard(r.old)
        current.add(r.new)
    return current


def _online(rows: list[sqlite3.Row], now: float) -> list[str]:
    """The queues in which a worker of these keys published its state within WORKER_ONLINE_S."""
    return sorted({r["queue_name"] for r in rows if r["key"].endswith(":state")
                   and now - float(r["updated_at"]) <= WORKER_ONLINE_S})


def _live_jobs(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    marks = ",".join("?" * len(JOB_TERMINAL_STATES))
    return conn.execute(
        f"SELECT id, queue_name, state, manifest, tree_unusable FROM jobs WHERE state NOT IN ({marks}) ORDER BY id",
        JOB_TERMINAL_STATES,
    ).fetchall()


def _names_in_job(conn: sqlite3.Connection, job: sqlite3.Row, name: str) -> list[str]:
    """Where the live job `job` names the machine `name`: its pin, its source machine, its
    unusable trees, its shards' attempts and its build rows."""
    found: list[str] = []
    try:
        manifest = json.loads(job["manifest"])
    except ValueError:
        manifest = {}
    if ((manifest.get("pin") or {}).get("host")) == name:
        found.append("pin")
    if ((manifest.get("source") or {}).get("machine")) == name:
        found.append("source machine")
    try:
        unusable = json.loads(job["tree_unusable"] or "[]")
    except ValueError:
        unusable = []
    if name in unusable:
        found.append("unusable tree")
    if conn.execute("SELECT 1 FROM shards WHERE job_id = ? AND attempt_host = ? LIMIT 1",
                    (job["id"], f"{WORKER_KEY_PREFIX}{name}")).fetchone():
        found.append("attempt")
    if conn.execute("SELECT 1 FROM build_hosts WHERE job_id = ? AND host = ? LIMIT 1",
                    (job["id"], name)).fetchone():
        found.append("build row")
    return found


class MachinesMixin:
    def machine_names(self) -> dict[str, Any]:
        """The machine-name record (`dasteam.machine_names`); `{}` without one."""
        with self._tx(write=False) as conn:  # type: ignore[attr-defined]
            row = conn.execute("SELECT value_json FROM machine_names WHERE id = 1").fetchone()
            return json.loads(row["value_json"]) if row else {}

    def record_coordinator(self, queue_name: str, machine: str) -> dict[str, Any]:
        """Record `machine` as the coordinator of `queue_name` when the queue has none (the
        first writer's stays: it is the machine of the queue's runs logged without a worker).
        Returns the record."""
        machine = str(machine).strip()
        if not machine:
            raise UsageError("record_coordinator: empty machine name")
        with self._tx(write=True) as conn:  # type: ignore[attr-defined]
            names = _read(conn)
            if queue_name not in names.coordinators:
                names = MachineNames(names.renames, {**names.coordinators, queue_name: machine})
                _write(conn, names)
            return names.to_record()

    def rename_machine(self, old: str, new: str, at: float) -> dict[str, Any]:
        """The store's part of `dasteam rename-machine OLD NEW` (`dasteam.rename_machine`), in one
        transaction: refused unless no job is queued or running, no worker of OLD runs, NEW is
        no worker's, coordinator's or renamed machine's name (a rename's NEW whose worker has not
        published yet), OLD is one of them, and `at` is later than the
        newest rename; then it deletes OLD's worker keys (`worker:OLD:*`, every queue: the
        worker publishes its state under NEW when it starts) but its fan setting, which moves to NEW
        (`store/fans.py`), resolves OLD's open cache-over-cap
        alerts (`lake_cache_over_cap:OLD:*`: no worker of OLD resolves them any more, and the
        worker under NEW raises its own at its next pruning if its cache is still over the cap),
        renames OLD where it coordinates a queue, moves OLD's measured speed to NEW in each queue's
        speed table (`queue.speed`; refused when NEW has one) and appends the rename `{from: OLD,
        to: NEW, at}`. The jobs' rows are history and stay as written. Returns what it did."""
        old, new = str(old).strip(), str(new).strip()
        if not old or not new or old == new:
            raise UsageError(f"rename-machine: two different names, not {old!r} and {new!r}")
        now = now_ts()
        with self._tx(write=True) as conn:  # type: ignore[attr-defined]
            names = _read(conn)
            live = _live_jobs(conn)
            if live:
                ids = ", ".join(r["id"] for r in live[:5])
                raise Conflict(f"rename-machine: the queue is not drained: {len(live)} job(s) queued or running ({ids})")
            old_keys = _worker_keys(conn, old)
            online = _online(old_keys, now)
            if online:
                raise Conflict(f"rename-machine: worker {old!r} runs (queue {', '.join(online)}); stop it first")
            new_keys = _worker_keys(conn, new)
            if new_keys:
                raise Conflict(f"rename-machine: {new!r} is already a worker's name "
                               f"(queue_meta {new_keys[0]['queue_name']}/{new_keys[0]['key']})")
            coordinated = sorted(q for q, m in names.coordinators.items() if m == old)
            if new in names.coordinators.values():
                raise Conflict(f"rename-machine: {new!r} is already a queue's coordinator")
            renamed = _renamed_names(names)
            if new in renamed:
                raise Conflict(f"rename-machine: {new!r} is already the name of a renamed machine")
            speeds = _speed_rows(conn)
            for q, rec in speeds:
                if new in rec["machines"]:
                    raise Conflict(f"rename-machine: {new!r} has a measured speed (queue {q}, {SPEED_KEY}): "
                                   f"`dasteam forget-machine {new}` first if that machine is gone")
            if not old_keys and not coordinated and old not in renamed:
                raise UsageError(f"rename-machine: no worker, coordinator or renamed machine is called {old!r}")
            if at <= names.newest_at():
                raise Conflict(f"rename-machine: the rename's time {at} is not after the newest rename's "
                               f"{names.newest_at()}")
            for r in old_keys:
                if r["key"].endswith(FAN_SETTING_SUFFIX):  # a setting of the machine, not a report of its worker
                    conn.execute("UPDATE queue_meta SET key = ? WHERE queue_name = ? AND key = ?",
                                 (f"{WORKER_KEY_PREFIX}{new}{FAN_SETTING_SUFFIX}", r["queue_name"], r["key"]))
                    continue
                conn.execute("DELETE FROM queue_meta WHERE queue_name = ? AND key = ?", (r["queue_name"], r["key"]))
            # Its measured speed follows it (the timeout factor of the machine, and of every
            # machine when it is the reference).
            speed_moved = []
            for q, rec in speeds:
                if old in rec["machines"] or rec.get("reference") == old:
                    if old in rec["machines"]:
                        rec["machines"][new] = rec["machines"].pop(old)
                        rec["machines"] = dict(sorted(rec["machines"].items()))
                    if rec.get("reference") == old:  # the config names NEW already (`config_owed`)
                        rec["reference"] = new
                    _write_speed(conn, q, rec)
                    speed_moved.append(q)
            alerts = _cache_alerts(conn, old)
            for a in alerts:
                conn.execute("UPDATE alerts SET resolved_at = ? WHERE id = ?", (now, a["id"]))
            coords = {q: (new if m == old else m) for q, m in names.coordinators.items()}
            names = MachineNames((*names.renames, Rename(old, new, float(at))), coords)
            _write(conn, names)
            return {"from": old, "to": new, "at": float(at),
                    "worker_keys_deleted": [f"{r['queue_name']}/{r['key']}" for r in old_keys
                                            if not r["key"].endswith(FAN_SETTING_SUFFIX)],
                    "alerts_resolved": [a["dedup_key"] for a in alerts],
                    "coordinator_of": coordinated, "speed_of": speed_moved}

    def forget_machine(self, name: str) -> dict[str, Any]:
        """The store's part of `dasteam forget-machine NAME`: refused while a worker of NAME runs,
        while a queued or running job names it (pin, source machine, unusable tree, attempt,
        build row) and while it coordinates a queue; then it deletes its worker keys
        (`worker:NAME:*`: state, command and receipt, every queue) and its measured speed (each
        queue's speed table, `queue.speed`). History stays. Returns what it deleted."""
        name = str(name).strip()
        if not name:
            raise UsageError("forget-machine: a machine name, not an empty one")
        now = now_ts()
        with self._tx(write=True) as conn:  # type: ignore[attr-defined]
            keys = _worker_keys(conn, name)
            online = _online(keys, now)
            if online:
                raise Conflict(f"forget-machine: worker {name!r} runs (queue {', '.join(online)}); stop it first")
            for job in _live_jobs(conn):
                found = _names_in_job(conn, job, name)
                if found:
                    raise Conflict(f"forget-machine: job {job['id']} ({job['state']}) names {name!r}: {', '.join(found)}")
            names = _read(conn)
            coordinated = sorted(q for q, m in names.coordinators.items() if m == name)
            if coordinated:
                raise Conflict(f"forget-machine: {name!r} coordinates queue {', '.join(coordinated)}")
            speeds = [(q, rec) for q, rec in _speed_rows(conn) if name in rec["machines"]]
            if not keys and not speeds:
                raise UsageError(f"forget-machine: no worker keys and no measured speed of {name!r}")
            for r in keys:
                conn.execute("DELETE FROM queue_meta WHERE queue_name = ? AND key = ?", (r["queue_name"], r["key"]))
            for q, rec in speeds:
                del rec["machines"][name]
                _write_speed(conn, q, rec)
            return {"machine": name, "worker_keys_deleted": [f"{r['queue_name']}/{r['key']}" for r in keys],
                    "speed_of": [q for q, _ in speeds]}
