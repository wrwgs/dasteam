"""Persistent cleanup preserves live users and resumes after a dispatcher restart."""

from __future__ import annotations

import fcntl
import socket
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from dasteam.config import load_config
from dasteam.queue import mirror
from dasteam.queue.persistent_cleanup import BATCH_PER_ROOT, TRASH_PREFIX, PersistentTreeCleanup
from dasteam.queue.persistent_preparation import preparation_job_id
from dasteam.store.db import LocalStore


class PersistentCleanupTests(unittest.TestCase):
    def setUp(self) -> None:
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        config = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = self.enterContext(closing(LocalStore(config)))
        self.cleaner = PersistentTreeCleanup(self.store, self.home, "default")

    def job(self, job_id: str, state: str, *, queue: str = "default") -> None:
        self.store.submit_job(job_id=job_id, queue_name=queue, who="alice", team="default",
                              prio="medium", manifest={"shards": []})
        self.store.update_job_state(job_id=job_id, state=state)

    def tree(self, job_id: str, *, source: bool = True, locked: bool = True) -> Path:
        root, name, lock = (
            ("persistent-sources", "source", ".source.freeze.lock") if source
            else ("persistent-trees", "primary", "primary.lock")
        )
        path = self.home / root / job_id
        (path / name).mkdir(parents=True)
        (path / name / "file").write_text("contents")
        if locked:
            (path / lock).touch()
        return path

    def test_requires_terminal_owning_job_and_finished_preparation(self) -> None:
        self.job("active", "running")
        active = self.tree("active")
        self.job("other", "done", queue="other")
        other = self.tree("other")
        unknown = self.tree("unknown")
        self.job("unproven", "done")
        unproven = self.tree("unproven", locked=False)

        self.job("cancelled", "cancelled")
        child_id = preparation_job_id("cancelled")
        self.job(child_id, "running")
        source = self.tree("cancelled")
        old_local = self.tree("cancelled", source=False)

        self.cleaner.sweep()
        self.assertTrue(all(path.is_dir() for path in (active, other, unknown, unproven, source, old_local)))
        self.store.update_job_state(job_id=child_id, state="failed")
        self.cleaner.sweep()
        self.assertFalse(source.exists())
        self.assertFalse(old_local.exists())

    def test_cleanup_waits_for_source_read_and_local_materializer(self) -> None:
        self.job("job", "failed")
        source = self.tree("job")
        local = self.tree("job", source=False)
        with mirror.read_frozen_source(source / "source"), (local / "primary.lock").open("rb") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_SH)
            self.cleaner.sweep()
            self.assertEqual((source / "source" / "file").read_text(), "contents")
            self.assertEqual((local / "primary" / "file").read_text(), "contents")
        self.cleaner.sweep()
        self.assertFalse(source.exists())
        self.assertFalse(local.exists())
        with self.assertRaises(FileNotFoundError), mirror.read_frozen_source(source / "source"):
            self.fail("a late reader must not recreate the source")

    def test_legacy_tree_waits_for_a_local_process_group_after_cancellation(self) -> None:
        local = self.tree("job", source=False)
        terminal = {"state": "cancelled", "queue_name": "default", "shards": [{
            "tree": "host", "attempt_host": socket.gethostname(), "attempt_pgid": 123,
        }]}
        with patch.object(self.store, "get_job", side_effect=lambda job: terminal if job == "job" else None):
            with patch("dasteam.queue.persistent_cleanup.os.killpg") as alive:
                self.cleaner.sweep()
                self.assertTrue(local.exists())
                alive.assert_called_once_with(123, 0)
            with patch("dasteam.queue.persistent_cleanup.os.killpg", side_effect=ProcessLookupError):
                self.cleaner.sweep()
                self.assertFalse(local.exists())

    def test_restart_finishes_retired_trash_and_limits_each_sweep(self) -> None:
        self.job("completed", "done")
        source = self.tree("completed")
        with patch("dasteam.queue.persistent_cleanup.remove_tree", side_effect=OSError("interrupted")):
            self.cleaner.sweep()
        self.assertFalse(source.exists())
        [trash] = list(source.parent.glob(TRASH_PREFIX + "*"))
        restarted = PersistentTreeCleanup(self.store, self.home, "default")
        restarted.sweep()
        self.assertFalse(trash.exists())

        paths = []
        for i in range(BATCH_PER_ROOT + 1):
            job_id = f"done-{i}"
            self.job(job_id, "done")
            paths.append(self.tree(job_id))
        restarted.sweep()
        self.assertEqual(sum(path.exists() for path in paths), 1)
        restarted.sweep()
        self.assertFalse(any(path.exists() for path in paths))

    def test_heartbeat_starts_at_most_one_background_sweep(self) -> None:
        entered = threading.Event()
        release = threading.Event()

        def slow_sweep() -> None:
            entered.set()
            release.wait(10)

        with patch.object(self.cleaner, "sweep", side_effect=slow_sweep) as sweep:
            self.cleaner.tick()
            first_thread = self.cleaner.thread
            assert first_thread is not None
            try:
                self.assertTrue(entered.wait(3))
                self.cleaner.next_sweep = 0.0
                self.cleaner.tick()
                self.assertIs(self.cleaner.thread, first_thread)
                sweep.assert_called_once()
            finally:
                release.set()
                first_thread.join(3)
            self.assertFalse(first_thread.is_alive())
