# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Checkpoints of the store's WAL, run by the store server on a thread of its own.

SQLite lets the commit that fills the WAL past a limit run the checkpoint, so that commit waits
until the disk has the pages: seconds on a disk that builds keep busy, and in the dispatcher that
is a slow tick. While the store server checkpoints (`run`), it keeps the file `checkpoints` in the
store's home fresh, and every program's own limit is `NET_PAGES` (`LocalStore._connect`): it
checkpoints itself only when the server's do not keep up. Without a server, or when its thread
hangs or stops, the file is not fresh and the limit is SQLite's default."""

from __future__ import annotations

import os
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

from . import slowlog

if TYPE_CHECKING:
    from .db import LocalStore

INTERVAL_S = 1.0
DEFAULT_PAGES = 1000
NET_PAGES = 16000
# A WAL file above this shrinks back to it once all its pages are in the database.
WAL_LIMIT_BYTES = 64 << 20

MARK = "checkpoints"
MARK_EVERY_S = 10.0
MARK_FRESH_S = 60.0


def limit_pages(home: Path) -> int:
    """The WAL pages at which a program's commit runs a checkpoint itself."""
    try:
        age = time.time() - os.stat(home / MARK).st_mtime
    except OSError:
        return DEFAULT_PAGES
    return NET_PAGES if age < MARK_FRESH_S else DEFAULT_PAGES


def wal_bytes(db_path: Path) -> int:
    """The size of the WAL file; 0 when there is none."""
    try:
        return os.stat(f"{db_path}-wal").st_size
    except OSError:
        return 0


def once(store: LocalStore) -> None:
    """One passive checkpoint: it blocks no writer, and leaves pages a reader still needs for the
    next. One of `slowlog.SLOW_S` or more is logged, with the WAL's pages and those written back."""
    start, thread = time.perf_counter(), slowlog.ThreadTimes()
    conn = store._connect()
    try:
        _, pages, moved = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
    finally:
        conn.close()
    took = time.perf_counter() - start
    if took >= slowlog.SLOW_S:
        slowlog.write(store.config.home, "checkpoint", "wal_checkpoint", f"{__name__}.run", took,
                      pages=pages, moved=moved, **thread.fields())


def run(store: LocalStore, stop: threading.Event) -> None:
    """Checkpoint every `INTERVAL_S` until `stop` is set. After a failure the next round tries
    again; a new kind of failure is printed once."""
    mark, marked, said = store.config.home / MARK, float("-inf"), ""
    while not stop.wait(INTERVAL_S):
        try:
            once(store)
            if time.monotonic() - marked >= MARK_EVERY_S:
                mark.touch()
                marked = time.monotonic()
            said = ""
        except (sqlite3.Error, OSError) as e:
            if str(e) != said:
                said = str(e)
                print(f"dasteam daemon: checkpoint failed: {e}", file=sys.stderr, flush=True)
