# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam rename-machine OLD NEW` and `dasteam forget-machine NAME` (docs/operations.md,
"Renaming a machine").

A machine's name is renamed where it is live state: the store (`LocalStore.rename_machine`: the
worker keys, OLD's open cache-over-cap alerts (resolved), the queues' coordinator, the machine's
measured speed (`queue.speed`), and the
dated rename every reader of the logs applies, `dasteam.machine_names`), each queue's weights
name table (the row follows the machine) and the trainer's status file (`by_machine`, `excluded`, `exclude`). History (the logs, the jobs' rows,
instance ids `B@H`) stays as written and is read through the rename. The command runs on the
store's host with every dispatcher, trainer and the store daemon stopped and no job queued or
running; it refuses before changing anything when NEW is the name of a worker, a coordinator, a
weights row or a status key, and while this host's config still names OLD where it must name NEW
(`[machine] name`, a queue's `train_exclude` or `timeout_reference`), printing the line to change. It copies the store,
the weights and the status files first, then records the rename it stages (`staged.json` in
`<home>/rename-machine/`), writes the files beside their places (`.<name>.rename`), commits the
store and puts the files in place, so a refusal leaves everything as it was. A run stopped after
the store's commit leaves the store renamed and staged files beside the old ones: the next run
finds them first and completes them when the store's newest rename is the one they were staged
for (`_complete_staged`), and refuses, naming them, when it is not. It is its own inverse:
`rename-machine NEW OLD`, after the later renames' inverses.

What it owes after: `queue run-data rebuild` of each queue (the trainer refuses the old file),
and on OLD's own host when it is not this one the config line and the stale lock, attempts
directory and cgroup of OLD's worker, which it prints.
"""

from __future__ import annotations

import json
import re
import shutil
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import DasteamConfig, load_config
from .machine_names import MachineNames
from .platform import singleton
from .platform.containment import CGROUP_MOUNT, DELEGATED
from .queue.model_weights import WeightsInvalid, renamed_machine
from .queue.predictor import train_lock_path, weights_path
from .queue.runstore import runs_path
from .queue.train_status import read_status, status_path
from .store.db import LocalStore
from .util import UsageError, atomic_write_bytes, fmt_ts


@dataclass
class Plan:
    """What a rename writes besides the store: per path the new bytes, and the stale paths of OLD's
    worker on this host."""

    files: dict[Path, bytes] = field(default_factory=dict)
    copies: list[Path] = field(default_factory=list)  # the files backed up before
    stale: list[Path] = field(default_factory=list)


def _queues(config: DasteamConfig) -> list[str]:
    return sorted({"default", *config.queues})


def _staged_path(path: Path) -> Path:
    """Where a rename writes the new bytes of `path` before the store's commit."""
    return path.with_name(f".{path.name}.rename")


def _staged_record_path(config: DasteamConfig) -> Path:
    """The rename whose files are staged: `{from, to, at, files: {path: staged}, stale, backup}`."""
    return config.home / "rename-machine" / "staged.json"


def _staged_found(config: DasteamConfig) -> list[Path]:
    """The staged files on this host (of every file a rename writes: each queue's weights and
    trainer's status)."""
    found = []
    for q in _queues(config):
        for path in (weights_path(config.home, q), status_path(config.home, q)):
            if _staged_path(path).exists():
                found.append(_staged_path(path))
    return found


def _held_locks(config: DasteamConfig) -> list[str]:
    """The daemons of this store that run: the store daemon, and each queue's dispatcher and trainer."""
    locks = [config.home / "daemon.lock"]
    for q in _queues(config):
        locks += [config.home / f"dispatcher-{q}.lock", train_lock_path(config.home, q)]
    return [p.name for p in locks if singleton.holder(p) is not None]


def _config_files(config: DasteamConfig) -> list[Path]:
    return [p for p in (config.home / "config.toml",) if p.is_file()]


def _key_lines(config: DasteamConfig, name: str, *, value: bool) -> list[str]:
    """The lines of this host's config files naming `name` as a key (`value`: as a quoted value),
    as `path:line: text`."""
    q = re.escape(name)
    pat = re.compile(rf'=\s*"{q}"' if value else rf'(^|[{{,\s])("{q}"|{q})\s*=')
    out = []
    for p in _config_files(config):
        for i, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            if pat.search(line):
                out.append(f"{p}:{i}: {line.strip()}")
    return out


def config_owed(config: DasteamConfig, old: str, new: str, status_exclude: dict[str, dict[str, Any]]) -> list[str]:
    """What this host's config must say before the rename, read back from its files: no
    `[machine] name` of OLD, and each queue's `train_exclude` naming NEW where the trainer's
    status (its `exclude` as last written) names OLD, with the same bound, and no queue's
    `timeout_reference` of OLD. Empty when it reads back right."""
    owed: list[str] = []
    if config.machine.name == old:
        owed.append(f'[machine] name is {old!r}: set `[machine] name = "{new}"` (and drop `[queue] local_name` and '
                    f"`[queues.<q>.worker] name`, read in its place)")
        owed += [f"  {ln}" for ln in _key_lines(config, old, value=True)]
    for q in _queues(config):
        ex = config.queue_config(q).train_exclude
        if old in ex:
            owed.append(f"[queues.{q}] train_exclude names {old!r}: rename the key to {new!r}")
            owed += [f"  {ln}" for ln in _key_lines(config, old, value=False)]
        if config.queue_config(q).timeout_reference == old:
            owed.append(f'[queues.{q}] timeout_reference names {old!r}: set `timeout_reference = "{new}"`')
            owed += [f"  {ln}" for ln in _key_lines(config, old, value=True)]
        before = status_exclude.get(q) or {}
        if old in before and (new not in ex or ex[new] != before[old]):
            owed.append(f"[queues.{q}] train_exclude must name {new!r} with the bound {old!r} had "
                        f"({'all' if before[old] is None else 'before ' + fmt_ts(before[old])})")
    return owed


def _status_rename(d: dict[str, Any], old: str, new: str) -> dict[str, Any] | None:
    """The status file `d` with OLD's keys renamed to NEW; None when it names OLD nowhere."""
    if not any(old in (d.get(k) or {}) for k in ("by_machine", "excluded", "exclude")):
        return None
    out = dict(d)
    for k in ("by_machine", "excluded", "exclude"):
        m = dict(d.get(k) or {})
        if old in m:
            m[new] = m.pop(old)
        out[k] = dict(sorted(m.items()))
    return out


def plan(config: DasteamConfig, old: str, new: str) -> Plan:
    """The files a rename of OLD to NEW writes on this host, refused (UsageError) when NEW has a
    weights row or a status key, or a file is not readable."""
    p = Plan()
    for q in _queues(config):
        wpath = weights_path(config.home, q)
        if wpath.exists():
            try:
                data = renamed_machine(wpath, old, new)
            except (WeightsInvalid, ValueError) as e:
                raise UsageError(f"rename-machine: weights {wpath}: {e}") from None
            p.copies.append(wpath)
            if data is not None:
                p.files[wpath] = data
        spath = status_path(config.home, q)
        d = read_status(spath)
        if d is not None:
            if any(new in (d.get(k) or {}) for k in ("by_machine", "excluded", "exclude")):
                raise UsageError(f"rename-machine: the trainer's status {spath} already names {new!r}")
            p.copies.append(spath)
            renamed = _status_rename(d, old, new)
            if renamed is not None:
                p.files[spath] = (json.dumps(renamed, separators=(",", ":")) + "\n").encode()
        p.stale += [config.home / f"worker-{q}-{old}.lock", config.home / "worker-attempts" / q / old,
                    CGROUP_MOUNT / DELEGATED / "work" / f"{q}-w-{old}"]
    return p


def _backup(config: DasteamConfig, store: LocalStore, p: Plan, old: str, new: str, now: float) -> Path:
    """Copy the store (SQLite's backup) and the files a rename changes to
    `<home>/rename-machine/<time>-<OLD>-<NEW>/`."""
    d = config.home / "rename-machine" / f"{time.strftime('%Y%m%dT%H%M%S', time.localtime(now))}-{old}-{new}"
    d.mkdir(parents=True, exist_ok=False)
    src = sqlite3.connect(str(store.db_path))
    try:
        dst = sqlite3.connect(str(d / store.db_path.name))
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    for f in p.copies:
        shutil.copy2(f, d / f.name)
    return d


def _remove_stale(paths: list[Path], backup: Path) -> tuple[list[str], list[str]]:
    """Remove OLD's worker's stale lock (when no worker holds it), move its attempts directory
    into the backup, and remove its empty cgroup; returns (done, owed)."""
    done: list[str] = []
    owed: list[str] = []
    for p in paths:
        if not p.exists():
            continue
        try:
            if p.suffix == ".lock":
                if singleton.holder(p) is not None:
                    owed.append(f"{p}: held by a running worker")
                    continue
                p.unlink()
            elif p.is_relative_to(CGROUP_MOUNT):
                p.rmdir()
            else:
                shutil.move(str(p), str(backup / f"worker-attempts-{p.parent.name}-{p.name}"))
            done.append(str(p))
        except OSError as e:
            owed.append(f"{p}: {e}")
    return done, owed


def _put_in_place(config: DasteamConfig, rec: dict[str, Any]) -> dict[str, Any]:
    """After the store's commit of the rename `rec` (the staged record): put its staged files in
    place (those a stopped run put there already are), remove OLD's stale paths, and drop the
    record. Returns what it did and what is owed."""
    old, new = rec["from"], rec["to"]
    for path, tmp in rec["files"].items():
        if Path(tmp).exists():
            Path(tmp).replace(path)
    removed, stale_owed = _remove_stale([Path(s) for s in rec["stale"]], Path(rec["backup"]))
    _staged_record_path(config).unlink()
    owed_after = [f"queue --queue {q} run-data rebuild (the trainer refuses the file made before this rename)"
                  for q in _queues(config) if runs_path(config.home, q).exists()]
    owed_after += stale_owed
    owed_after.append(f"on {old}'s own host, if it is not this one: `[machine] name = \"{new}\"` in its config, and "
                      f"remove its stale worker-<queue>-{old}.lock, worker-attempts/<queue>/{old} and cgroup <queue>-w-{old}")
    return {"backup": rec["backup"], "files": sorted(rec["files"]), "removed": removed, "owed": owed_after}


def _complete_staged(config: DasteamConfig, names: MachineNames) -> dict[str, Any] | None:
    """The staged files a stopped run left (module doc): completed (`_put_in_place`) when the
    store's newest rename (`names`) is the one they were staged for, else refused, naming them.
    None when nothing is staged."""
    rpath = _staged_record_path(config)
    found = _staged_found(config)
    rec: dict[str, Any] | None = None
    if rpath.exists():
        try:
            rec = json.loads(rpath.read_text(encoding="utf-8"))
        except ValueError:
            rec = None
        if not isinstance(rec, dict) or not {"from", "to", "at", "files", "stale", "backup"} <= rec.keys():
            rec = None
    if not found and not rpath.exists():
        return None
    newest = names.renames[-1] if names.renames else None
    if (rec is not None and newest is not None and (newest.old, newest.new, newest.at) == (rec["from"], rec["to"], rec["at"])
            and {str(f) for f in found} <= set(rec["files"].values())):
        res = _put_in_place(config, rec)
        return {"from": newest.old, "to": newest.new, "at": newest.at, "worker_keys_deleted": [], "alerts_resolved": [],
                "coordinator_of": [], "completed": True, **res}
    staged = ", ".join(str(f) for f in found) or "none"
    what = (f"the rename {rec['from']} -> {rec['to']} at {fmt_ts(float(rec['at']))}" if rec is not None
            else "no rename (no readable record)")
    store_newest = f"{newest.old} -> {newest.new} at {fmt_ts(newest.at)}" if newest else "none"
    record = f"; record {rpath}" if rpath.exists() else ""
    remove = " and ".join([*(["the staged files"] if found else []), *([f"the record {rpath}"] if rpath.exists() else [])])
    raise UsageError(f"rename-machine: files staged by a run that stopped, which the store did not commit "
                     f"(staged for {what}; the store's newest rename: {store_newest}): {staged}{record}. "
                     f"Nothing of them is in place: remove {remove} and run the rename again")


def rename_machine(config: DasteamConfig, old: str, new: str, *, at: float | None = None) -> dict[str, Any]:
    """`dasteam rename-machine OLD NEW` (module doc). Returns what it did and what is owed; a
    rename a stopped run left staged is completed first (`_complete_staged`), and when it is
    OLD -> NEW the run ends there."""
    if config.url:
        raise UsageError("rename-machine runs on the store's host, with the store opened locally (no url)")
    held = _held_locks(config)
    if held:
        raise UsageError(f"rename-machine: stop these first: {', '.join(held)}")
    store = LocalStore(config)
    try:
        completed = _complete_staged(config, MachineNames.from_record(store.machine_names()))
    finally:
        store.close()
    if completed is not None and (completed["from"], completed["to"]) == (old, new):
        return completed
    statuses = {q: (read_status(status_path(config.home, q)) or {}).get("exclude") or {} for q in _queues(config)}
    owed = config_owed(load_config(home=config.home), old, new, statuses)  # read back from the files
    if owed:
        raise UsageError("rename-machine: this host's config must name the machine by its new name first:\n  "
                         + "\n  ".join(owed))
    p = plan(config, old, new)
    now = time.time() if at is None else float(at)
    store = LocalStore(config)
    try:
        backup = _backup(config, store, p, old, new, now)
        staged = {str(path): str(_staged_path(path)) for path in p.files}
        rec = {"from": old, "to": new, "at": now, "files": staged, "stale": [str(s) for s in p.stale],
               "backup": str(backup)}
        atomic_write_bytes(_staged_record_path(config), (json.dumps(rec, indent=1) + "\n").encode())
        try:
            for path, data in p.files.items():
                atomic_write_bytes(Path(staged[str(path)]), data)
            res = store.rename_machine(old=old, new=new, at=now)
        except BaseException:
            for t in staged.values():
                Path(t).unlink(missing_ok=True)
            _staged_record_path(config).unlink(missing_ok=True)
            raise
    finally:
        store.close()
    out = {**res, **_put_in_place(config, rec)}
    if completed is not None:
        out["completed_first"] = f"{completed['from']} -> {completed['to']}"
    return out


def forget_machine(config: DasteamConfig, name: str) -> dict[str, Any]:
    """`dasteam forget-machine NAME`: the store's part (`LocalStore.forget_machine`), on the
    store's host."""
    if config.url:
        raise UsageError("forget-machine runs on the store's host, with the store opened locally (no url)")
    store = LocalStore(config)
    try:
        return store.forget_machine(name=name)
    finally:
        store.close()


def report_lines(res: dict[str, Any]) -> list[str]:
    if "to" not in res:
        return [f"forgot machine {res['machine']}: deleted {len(res['worker_keys_deleted'])} worker keys "
                f"({', '.join(res['worker_keys_deleted'])})"
                + (f" and its measured speed (queue {', '.join(res['speed_of'])})" if res.get("speed_of") else "")]
    done = "completed the rename a stopped run left staged:" if res.get("completed") else "renamed machine"
    lines = [*([f"completed first the rename a stopped run left staged: {res['completed_first']}"]
               if res.get("completed_first") else []),
             f"{done} {res['from']} -> {res['to']} at {fmt_ts(res['at'])}; backup {res['backup']}",
             f"  store: deleted {len(res['worker_keys_deleted'])} worker keys"
             f"; resolved {len(res['alerts_resolved'])} cache-over-cap alerts"
             + (f"; coordinator of {', '.join(res['coordinator_of'])}" if res["coordinator_of"] else "")
             + (f"; measured speed of queue {', '.join(res['speed_of'])}" if res.get("speed_of") else ""),
             *(f"  rewrote {f}" for f in res["files"]), *(f"  removed {r}" for r in res["removed"])]
    lines += [f"  owed: {o}" for o in res["owed"]]
    return lines
