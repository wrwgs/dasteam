"""Reclaim terminal jobs' dispatcher-owned trees outside the queue heartbeat."""

from __future__ import annotations

import fcntl
import os
import socket
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .mirror import frozen_source_lock_path, remove_tree
from .persistent_preparation import preparation_job_id

SWEEP_INTERVAL_S = 15
BATCH_PER_ROOT = 4
TERMINAL = frozenset({"done", "failed", "cancelled"})
TRASH_PREFIX = ".persistent-trash-"


class PersistentTreeCleanup:
    def __init__(self, store: Any, home: Path, queue_name: str) -> None:
        self.store = store
        self.home = home
        self.queue_name = queue_name
        self.thread: threading.Thread | None = None
        self.next_sweep = 0.0

    def tick(self) -> None:
        now = time.monotonic()
        if now < self.next_sweep or (self.thread is not None and self.thread.is_alive()):
            return
        self.next_sweep = now + SWEEP_INTERVAL_S
        self.thread = threading.Thread(target=self.sweep, name=f"queue-tree-cleanup-{self.queue_name}", daemon=True)
        self.thread.start()

    def _terminal(self, job_id: str, *, source: bool) -> bool:
        job = self.store.get_job(job_id)
        if not job or job["queue_name"] != self.queue_name or job["state"] not in TERMINAL:
            return False
        if not source:
            for shard in job["shards"]:
                host = shard.get("attempt_host")
                if shard.get("tree") != "host" or not host or host.startswith("worker:"):
                    continue
                if host != socket.gethostname():
                    return False  # this dispatcher cannot check that host's process groups
                pgid = shard.get("attempt_pgid")
                if pgid and pgid > 0:
                    try:
                        os.killpg(pgid, 0)
                    except ProcessLookupError:
                        continue
                    except PermissionError:
                        pass
                    return False
        prep = self.store.get_job(preparation_job_id(job_id))
        return prep is None or prep["state"] in TERMINAL

    def _retire(self, path: Path, *, source: bool) -> Path | None:
        if path.name.startswith(".") or not self._terminal(path.name, source=source):
            return None
        lock_path = frozen_source_lock_path(path / "source") if source else path / "primary.lock"
        try:
            with lock_path.open("r+b") as lock:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                # Only the rename holds the lock. Readers that already opened it either
                # finish first or find the old source path gone after acquiring it.
                trash = path.with_name(TRASH_PREFIX + uuid.uuid4().hex)
                path.rename(trash)
                return trash
        except (FileNotFoundError, BlockingIOError):
            return None

    def sweep(self) -> None:
        for name, source in (("persistent-sources", True), ("persistent-trees", False)):
            root = self.home / name
            try:
                if root.is_symlink():
                    continue
                with os.scandir(root) as entries:
                    budget = BATCH_PER_ROOT
                    for entry in entries:
                        if not entry.is_dir(follow_symlinks=False):
                            continue
                        path = Path(entry.path)
                        try:
                            trash = path if path.name.startswith(TRASH_PREFIX) else self._retire(path, source=source)
                            if trash is not None:
                                budget -= 1
                                remove_tree(trash)
                        except FileNotFoundError:
                            continue  # another dispatcher may already have removed this trash
                        except OSError as exc:
                            self._warn(exc)
                        if budget == 0:
                            break
            except FileNotFoundError:
                continue
            except Exception as exc:
                self._warn(exc)

    def _warn(self, exc: Exception) -> None:
        print(f"queue {self.queue_name}: persistent tree cleanup: {exc}", file=sys.stderr, flush=True)
