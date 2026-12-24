# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`LocalStore.list_jobs` finds the newest jobs without reading the manifests of all others."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.store.db import LocalStore


class TestListJobs(unittest.TestCase):
    def test_the_newest_first_chosen_without_their_age(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        store = LocalStore(load_config(home=Path(td.name) / "home", allow_unsafe_fs=True))
        self.addCleanup(store.close)
        ids = [store.submit_job(queue_name="q", who=who, team="t", prio="low", manifest={"workspace": td.name, "shards": []})["id"]
               for who in ("Ann", "Bob", "Ann.sub", "Bob", "Ann")]
        statements: list[str] = []
        connect = store._connect

        def traced(**kw: bool):  # noqa: ANN202
            conn = connect(**kw)
            conn.set_trace_callback(statements.append)
            return conn

        with mock.patch.object(store, "_connect", traced):
            newest = store.list_jobs(queue_name="q", include_archived=True, limit=3)
            anns = store.list_jobs(queue_name="q", who="ann", include_archived=True)
        self.assertEqual([j["id"] for j in newest], ids[:1:-1])
        self.assertEqual([j["id"] for j in anns], [ids[4], ids[2], ids[0]])
        choosing = [s for s in statements if s.startswith("SELECT id FROM jobs")]
        self.assertEqual(len(choosing), 2)
        for s in choosing:
            self.assertNotIn("created_at", s)


if __name__ == "__main__":
    unittest.main()
