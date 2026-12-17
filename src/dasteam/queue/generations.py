"""Persistent host-tree generations: a worker's host trees kept from one job to the next.

A generation is the host tree of a job (`mirror`, Writable trees) that outlives the job, so that
the next job of the same checkout finds the build outputs (`.lake`, `target`) of the last one and
the build tool's own traces decide what is rebuilt. A job asks for one with `persistent_tree:
true` in its manifest; a worker keeps at most `persistent_tree_limit` of them (default 0: none).

The pool is a table beside the per-job trees (`<host_trees>/.generations.json`), written by the
worker only: per generation its id, key, state (`ready` | `leased`), job, last use and size
(measured off the heartbeat; None until then). Its trees live under
`<host_trees>/.generations/<id>/`.

- Lease: at the first shard of such a job on the worker (the job has no tree here yet), the
  worker takes the most recently used ready generation of the job's key, else creates one within
  the limit, evicting the least recently used ready one; with none free the job gets an ordinary
  per-job tree. Later shards of the job use the tree its first shard got.
- Key: the real path of the checkout, the `lean-toolchain` of each build shard's working
  directory (a job with a build whose directory has none does not qualify), and a hash of the
  effective shard environment without what the queue injects: its per-shard variables
  (`SHARD_ENV`), the source-tree variable, and the thread counts the dispatcher sets by default
  (a value the shard's own `env` declares stays in). The dispatcher sends the build directories
  and the injected names in the run spec's `persistent_tree`.
- Source: the job's first shard refreshes the generation in place from the workspace
  (`mirror.ensure_tree(generation=True)`): changed files only, build outputs kept. An interrupted
  refresh is redone by the next lease; a failed one marks the tree, which is evicted at release.
- Release: where the worker removes the tree of a job that ended (neither listed in the
  dispatcher's `tree_jobs` nor running a unit here), a generation leased to it goes back to
  `ready`. The worker reloads its units on restart, so the rule holds across restarts.
- Eviction renames the generation's directory to `<host_trees>/.trash-*`, which the worker
  removes off the heartbeat like a per-job tree.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import threading
import uuid
from pathlib import Path
from typing import Any

from ..util import atomic_write_text
from . import mirror
from .runner import SHARD_ENV

TABLE = ".generations.json"
DIR = ".generations"
TOOLCHAIN = "lean-toolchain"


def toolchain_identity(workspace: str | Path, packages: list[str]) -> str | None:
    """A hash of the `lean-toolchain` of each package a build of the job runs in (its working
    directory, the Lake package root: Lake takes the toolchain of the package it builds), one file
    each; None when there is none or one of them has none (the job does not qualify)."""
    found: list[tuple[str, str]] = []
    for cwd in sorted(set(packages)):
        try:
            text = Path(cwd, TOOLCHAIN).read_bytes()[:4096].decode("utf-8", "replace").strip()
        except FileNotFoundError:
            return None
        found.append((os.path.relpath(cwd, workspace), text))
    return hashlib.sha256(json.dumps(found).encode("utf-8", "surrogateescape")).hexdigest() if found else None


def environment_identity(env: dict[str, str], queue_env: list[str] | tuple[str, ...] = ()) -> str:
    """A hash of the effective shard environment without the queue's per-shard variables
    (`SHARD_ENV`), the source-tree variable, and `queue_env`: the variables the dispatcher set by
    default for this shard (its thread counts), not those the shard's own `env` declares."""
    drop = {*SHARD_ENV, mirror.SOURCE_TREE_ENV, *queue_env}
    items = sorted((str(k), str(v)) for k, v in env.items() if k not in drop)
    return hashlib.sha256(json.dumps(items).encode("utf-8", "surrogateescape")).hexdigest()


def generation_key(workspace: str | Path, toolchain: str, env: dict[str, str], queue_env: list[str]) -> str:
    """The key a generation is reused under (module docstring, Key)."""
    parts = [os.path.realpath(workspace), toolchain, environment_identity(env, queue_env)]
    return hashlib.sha256(json.dumps(parts).encode("utf-8", "surrogateescape")).hexdigest()[:32]


def tree_size(path: str | Path) -> int:
    """The bytes allocated to the files under `path`, each inode counted once."""
    seen: set[tuple[int, int]] = set()
    total = 0
    for dp, dns, fns in os.walk(path):
        for n in (*dns, *fns):
            st = os.lstat(os.path.join(dp, n))
            if stat.S_ISREG(st.st_mode) and (st.st_dev, st.st_ino) not in seen:
                seen.add((st.st_dev, st.st_ino))
                total += st.st_blocks * 512
    return total


class GenerationPool:
    """A worker's generations (module docstring). Methods are called from the worker's threads;
    each reads and writes the table under one lock."""

    def __init__(self, host_trees: str | Path, limit: int) -> None:
        self.host_trees = Path(host_trees)
        self.dir = self.host_trees / DIR
        self.table = self.host_trees / TABLE
        self.limit = max(0, int(limit))
        self._lock = threading.Lock()
        try:
            rows = json.loads(self.table.read_text(encoding="utf-8")).get("generations")
        except (OSError, ValueError, AttributeError):
            rows = []
        self._rows: list[dict[str, Any]] = [
            r for r in rows if isinstance(r, dict) and isinstance(r.get("id"), str)] if isinstance(rows, list) else []

    def _load(self) -> list[dict[str, Any]]:
        """A copy of the table (read from disk once, kept in memory: only this worker writes it)."""
        return [dict(r) for r in self._rows]

    def _save(self, rows: list[dict[str, Any]]) -> None:
        atomic_write_text(self.table, json.dumps({"generations": rows}))
        self._rows = rows

    def _evict(self, rows: list[dict[str, Any]], row: dict[str, Any]) -> None:
        rows.remove(row)
        self._trash(self.dir / row["id"])

    def _trash(self, path: Path) -> None:
        try:
            os.rename(path, self.host_trees / f".trash-gen-{path.name}-{os.urandom(4).hex()}")
        except FileNotFoundError:
            pass

    def leased_path(self, job: str) -> Path | None:
        """The tree of the generation leased to `job`, if any."""
        with self._lock:
            row = next((r for r in self._load() if r.get("state") == "leased" and r.get("job") == job), None)
        return Path(row["path"]) if row else None

    def lease(self, job: str, key: str, name: str, now: float) -> Path | None:
        """Lease a generation of `key` to `job` (module docstring, Lease); its tree is
        `<id>/<name>`. None when none is free."""
        with self._lock:
            rows = self._load()
            ready = sorted((r for r in rows if r.get("state") == "ready"), key=lambda r: float(r.get("last_used") or 0))
            match = [r for r in ready if r.get("key") == key]
            if match:
                row = match[-1]
            else:
                if len(rows) - len(ready) >= self.limit:
                    return None  # all leased
                while len(rows) >= self.limit:
                    self._evict(rows, ready.pop(0))
                gid = uuid.uuid4().hex[:16]
                row = {"id": gid, "key": key, "path": str(self.dir / gid / name)}
                rows.append(row)
            row.update(state="leased", job=job, last_used=now, size=None)
            self._save(rows)
            (self.dir / row["id"]).mkdir(parents=True, exist_ok=True)
            return Path(row["path"])

    def release(self, keep_jobs: set[str], now: float) -> None:
        """Return the generations of jobs not in `keep_jobs` to `ready` (a failed one is evicted),
        evict the least recently used ready ones over the limit, and directories in no row."""
        with self._lock:
            rows = self._load()
            before = json.dumps(rows)
            for row in [r for r in rows if r.get("state") == "leased" and r.get("job") not in keep_jobs]:
                if "failed" in (mirror.tree_record(row["path"]) or {}):
                    self._evict(rows, row)
                else:
                    row.update(state="ready", job=None, last_used=now, size=None)
            ready = sorted((r for r in rows if r.get("state") == "ready"), key=lambda r: float(r.get("last_used") or 0))
            while ready and len(rows) > self.limit:
                self._evict(rows, ready.pop(0))
            if json.dumps(rows) != before:
                self._save(rows)
            known = {r["id"] for r in rows}
            if self.dir.is_dir():
                for d in self.dir.iterdir():
                    if d.name not in known:
                        self._trash(d)

    def unmeasured(self) -> list[tuple[str, float, str]]:
        """(id, last use, tree) of the ready generations whose size is not known."""
        with self._lock:
            return [(r["id"], float(r.get("last_used") or 0), r["path"]) for r in self._load()
                    if r.get("state") == "ready" and r.get("size") is None]

    def set_size(self, gid: str, last_used: float, size: int) -> None:
        """Record the size of generation `gid` measured while it was ready since `last_used`."""
        with self._lock:
            rows = self._load()
            for r in rows:
                if r["id"] == gid and r.get("state") == "ready" and float(r.get("last_used") or 0) == last_used:
                    r["size"] = size
                    self._save(rows)
                    return

    def summary(self) -> dict[str, Any]:
        """For the worker's state (`queue workers`)."""
        with self._lock:
            rows = self._load()
        ready = [r for r in rows if r.get("state") == "ready"]
        return {"limit": self.limit, "generations": len(rows), "ready": len(ready),
                "ready_bytes": sum(int(r["size"]) for r in ready if r.get("size") is not None),
                "ready_size_unknown": sum(1 for r in ready if r.get("size") is None)}

    def snapshots(self) -> dict[str, str]:
        """The snapshot of each leased generation's tree, by job (for the dispatcher)."""
        with self._lock:
            rows = [r for r in self._load() if r.get("state") == "leased"]
        out: dict[str, str] = {}
        for r in rows:
            rec = mirror.tree_record(r["path"]) or {}
            if rec.get("job") == r.get("job") and rec.get("snapshot") and "failed" not in rec:
                out[str(r["job"])] = str(rec["snapshot"])
        return out
