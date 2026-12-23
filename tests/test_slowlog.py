"""A slow store call or daemon request leaves one line that says where its time went (`store/slowlog.py`)."""

from __future__ import annotations

import dataclasses
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import DasteamConfig
from dasteam.daemon.server import start_daemon
from dasteam.store import slowlog
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import StoreBusy

HOLD_S = 0.4


class TestSlowLog(unittest.TestCase):
    def setUp(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.cfg = DasteamConfig(home=Path(td.name))
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.log = self.cfg.home / "logs" / "store-slow.jsonl"
        self.enterContext(mock.patch.object(slowlog, "SLOW_S", HOLD_S / 2))

    def lines(self) -> list[dict[str, Any]]:
        return [json.loads(x) for x in self.log.read_text().splitlines()] if self.log.exists() else []

    def locked(self, call: Any) -> None:
        """Run `call` while another connection holds the write lock for `HOLD_S`."""
        held = threading.Event()

        def hold() -> None:
            conn = sqlite3.connect(self.cfg.db_path, isolation_level=None)
            conn.execute("BEGIN IMMEDIATE")
            held.set()
            time.sleep(HOLD_S)
            conn.execute("COMMIT")
            conn.close()

        t = threading.Thread(target=hold)
        t.start()
        held.wait()
        try:
            call()
        finally:
            t.join()

    def test_a_wait_for_the_write_lock_is_told_from_the_work(self) -> None:
        self.store.create_topic("fast")
        self.assertEqual(self.lines(), [])
        self.locked(lambda: self.store.create_topic("waits"))
        (got,) = self.lines()
        self.assertEqual((got["ev"], got["name"], got["write"], got["busy"]), ("store", "create_topic", True, False))
        self.assertTrue(got["caller"].startswith(__name__), got)
        self.assertGreater(got["lock_s"], HOLD_S / 2)
        self.assertLess(got["body_s"] + got["end_s"], got["lock_s"])

    def test_the_holder_of_the_lock_and_a_call_that_never_got_it_are_named(self) -> None:
        def holds() -> None:
            with self.store._tx(write=True):
                time.sleep(HOLD_S)

        holds()
        self.assertGreater(self.lines()[0]["body_s"], HOLD_S / 2)
        self.store.busy_timeout_s = HOLD_S * 0.7
        with self.assertRaises(StoreBusy):
            self.locked(lambda: self.store.create_topic("never"))
        got = self.lines()[1]
        self.assertEqual((got["name"], got["busy"], got["body_s"]), ("create_topic", True, 0.0))

    def test_a_request_is_logged_with_its_method_and_no_parameter(self) -> None:
        cfg = dataclasses.replace(self.cfg, daemon_token="tok-secret")
        srv, _ = start_daemon(cfg, port=0)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            remote = RemoteStore(cfg, f"http://127.0.0.1:{srv.server_address[1]}")
            self.locked(lambda: remote.create_topic(name="private-name"))
            deadline = time.monotonic() + 10  # the line is written after the answer
            while len(self.lines()) < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
        finally:
            srv.shutdown()
            srv.server_close()
            t.join()
        got = {x["ev"]: x for x in self.lines()}
        self.assertEqual(set(got), {"store", "request"})
        self.assertEqual((got["request"]["name"], got["request"]["caller"]), ("create_topic", "127.0.0.1"))
        self.assertGreater(got["request"]["call_s"], HOLD_S / 2)
        for secret in ("tok-secret", "private-name"):
            self.assertNotIn(secret, self.log.read_text())

    def test_the_log_is_bounded_and_never_fails_a_call(self) -> None:
        with mock.patch.object(slowlog, "SLOW_S", 0.0), mock.patch.object(slowlog, "MAX_BYTES", 2000):
            for i in range(40):
                self.store.list_topics()
            kept = [p.stat().st_size for p in self.log.parent.glob("store-slow.jsonl*")]
            self.assertLess(sum(kept), 5000)
            with mock.patch.object(slowlog, "open", side_effect=OSError("disk full"), create=True):
                self.assertEqual(self.store.create_topic("kept")["name"], "kept")


if __name__ == "__main__":
    unittest.main()
