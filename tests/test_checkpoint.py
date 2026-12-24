# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The store server checkpoints the WAL on a thread of its own, and a commit does not run one while it
does (`store/checkpoint.py`)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import struct
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon import roles
from dasteam.store import checkpoint, slowlog
from dasteam.store.db import LocalStore


class TestCheckpoint(unittest.TestCase):
    def setUp(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.cfg = load_config(home=Path(td.name) / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.mark = self.cfg.home / checkpoint.MARK

    def pages(self) -> tuple[int, int]:
        """The WAL's pages and those of them already in the database, from the WAL index."""
        head = Path(f"{self.cfg.db_path}-shm").read_bytes()[:100]
        return struct.unpack_from("<I", head, 16)[0], struct.unpack_from("<I", head, 96)[0]

    def commit(self, pages: int) -> None:
        with self.store._tx() as conn:
            conn.execute("CREATE TABLE IF NOT EXISTS probe (b BLOB)")
            conn.executemany("INSERT INTO probe VALUES (?)", [(os.urandom(3500),) for _ in range(pages)])

    def test_a_commit_leaves_the_checkpoint_to_the_server_while_it_runs_them(self) -> None:
        self.mark.touch()
        self.commit(950)
        self.commit(400)
        pages, moved = self.pages()
        self.assertGreater(pages, checkpoint.DEFAULT_PAGES)
        self.assertEqual(moved, 0)
        checkpoint.once(self.store)
        pages, moved = self.pages()
        self.assertEqual(moved, pages)

    def test_without_a_server_a_commit_checkpoints_at_the_default_limit(self) -> None:
        for stale in (False, True):  # no server ever; one that stopped or hangs
            if stale:
                self.mark.touch()
                os.utime(self.mark, (0, time.time() - checkpoint.MARK_FRESH_S - 1))
            self.commit(1400)
            pages, moved = self.pages()
            self.assertEqual(moved, pages)

    def test_the_net_holds_when_the_server_does_not_keep_up(self) -> None:
        self.mark.touch()
        with mock.patch.object(checkpoint, "NET_PAGES", 1200):
            self.commit(1400)
        pages, moved = self.pages()
        self.assertEqual(moved, pages)

    def test_a_reader_and_a_writer_do_not_block_it(self) -> None:
        self.mark.touch()
        self.commit(10)
        reader = sqlite3.connect(self.cfg.db_path, isolation_level=None)
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM probe").fetchone()
        self.commit(10)
        with self.store._tx() as conn:  # a write transaction is open meanwhile
            conn.execute("DELETE FROM probe WHERE rowid = 1")
            t = time.perf_counter()
            checkpoint.once(self.store)
            self.assertLess(time.perf_counter() - t, self.store.busy_timeout_s / 2)
        pages, moved = self.pages()
        self.assertLess(moved, pages)  # what the reader still needs stays
        reader.execute("COMMIT")
        checkpoint.once(self.store)
        pages, moved = self.pages()
        self.assertEqual(moved, pages)

    def test_the_thread_marks_itself_and_outlives_a_failure(self) -> None:
        stop, calls = threading.Event(), []

        def once(_store: LocalStore) -> None:
            calls.append(self.mark.exists())
            if len(calls) <= 2:
                raise sqlite3.OperationalError("disk I/O error")
            if len(calls) == 4:
                stop.set()

        err = io.StringIO()
        with mock.patch.object(checkpoint, "INTERVAL_S", 0.0), mock.patch.object(checkpoint, "once", once), \
                contextlib.redirect_stderr(err):
            thread = threading.Thread(target=checkpoint.run, args=(self.store, stop))
            thread.start()
            thread.join(timeout=30)
        self.assertEqual(calls, [False, False, False, True])  # marked only after one that worked
        self.assertEqual(err.getvalue().count("disk I/O error"), 1)

    def test_a_slow_one_is_logged(self) -> None:
        self.commit(5)
        with mock.patch.object(slowlog, "SLOW_S", 0.0):
            checkpoint.once(self.store)
        lines = [json.loads(x) for x in (self.cfg.home / "logs" / "store-slow.jsonl").read_text().splitlines()]
        [line] = [x for x in lines if x["ev"] == "checkpoint"]
        self.assertEqual(line["pages"], line["moved"])
        self.assertGreater(line["pages"], 4)
        self.assertIn("cpu_s", line)

    def test_status_shows_the_wal_and_a_grown_one_shrinks_again(self) -> None:
        self.mark.touch()
        with mock.patch.object(checkpoint, "WAL_LIMIT_BYTES", 1 << 20):
            self.commit(700)
            self.assertRegex(self.status(), r"^daemon: not running, WAL [34] MiB\n$")
            checkpoint.once(self.store)
            self.commit(1)  # starts the WAL anew
            self.assertEqual(self.status(), "daemon: not running, WAL 1 MiB\n")

    def status(self) -> str:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            roles.run(self.cfg, "status", ["daemon"])
        return out.getvalue()


if __name__ == "__main__":
    unittest.main()
