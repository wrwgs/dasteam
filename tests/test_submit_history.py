# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A submission reads the runs of its own commands, not the whole history (`queue/submit_history.py`),
and learns the same from them as `History` does."""

from __future__ import annotations

import contextlib
import io
import json
import random
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue.cli import run_cli
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import History
from dasteam.queue.submit_history import SubmitHistory
from dasteam.store.db import LocalStore
from dasteam.util import UnknownMethod, UsageError

QUEUE = "default"
DAY = 86400.0


class TestSubmitHistory(unittest.TestCase):
    def setUp(self) -> None:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.root = Path(td.name)
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.q = QueueConfig(name=QUEUE)

    def record(self, command: str, family: str, wall_s: float, *, code: int = 0, ago: float = 60.0,
               queue: str = QUEUE) -> None:
        self.store.record_shard_history(queue_name=queue, key_exact=command, key_family=family, anon_gib=1.0,
                                        mean_cores=1.0, wall_s=wall_s, exit_code=code, recorded_at=time.time() - ago)

    def test_it_answers_as_the_whole_history(self) -> None:
        rng = random.Random(3)
        for _ in range(600):
            f = rng.randrange(6)
            self.record(f"c{f}-{rng.randrange(6)}", f"f{f}", rng.uniform(0.2, 400.0), code=rng.choice((0, 0, 1)),
                        ago=rng.uniform(0.0, 9 * DAY), queue=rng.choice((QUEUE, QUEUE, "other")))
        whole = History(self.store.load_shard_history(queue_name=QUEUE), self.q)
        keys = [(f"c{f}-{c}", f"f{f}") for f in range(7) for c in range(7)]  # some without any run
        for warm in (True, False):
            digest = SubmitHistory(self.store, QUEUE, self.q)
            if warm:
                digest.load(keys)
            for c, f in keys:
                self.assertEqual(digest.exact_runs(c), whole.exact_runs(c))
                self.assertEqual(digest.family_spread(f), whole.family_spread(f))
                self.assertEqual(digest.typical_s(c, f), whole.typical_s(c, f))
                self.assertEqual(digest.expected_s(c, f, 45.0), whole.expected_s(c, f, 45.0))
        self.assertGreater(len({whole.typical_s(c, f) for c, f in keys}), 20)

    def manifest(self, n: int) -> dict[str, Any]:
        return {"workspace": str(self.root), "shards": [
            {"id": f"s{i}", "kind": "task", "cmd": ["true", str(i)], "cores": 1, "after": [],
             "expected_s": 30} for i in range(n)]}

    def test_a_validation_reads_the_store_once_for_all_shards_and_never_the_whole_history(self) -> None:
        for i in range(300):
            self.record(f"other {i}", "other", 5.0)
        path = self.root / "m.json"
        path.write_text(json.dumps(self.manifest(40)))
        with mock.patch.object(LocalStore, "load_shard_history", side_effect=AssertionError("read every run")), \
                mock.patch.object(LocalStore, "shard_history_digest", autospec=True,
                                  side_effect=LocalStore.shard_history_digest) as digest, \
                contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(run_cli(["--home", str(self.cfg.home), "validate", str(path)]), 0)
        self.assertIn("40 shards", out.getvalue())
        self.assertEqual(digest.call_count, 1)

    def test_a_learned_duration_still_refuses_a_shard(self) -> None:
        norm, _ = validate_manifest(self.manifest(1), queue_cfg=self.q, check_paths=False)
        [slow] = norm["shards"]
        for _ in range(3):
            self.record(slow["key_exact"], slow["key_family"], self.q.long_step_s + 50.0)
        with self.assertRaisesRegex(UsageError, "shard s0: expected duration 350s exceeds 300s"):
            validate_manifest(self.manifest(1), queue_cfg=self.q, check_paths=False,
                              history_lookup=SubmitHistory(self.store, QUEUE, self.q))

    def test_a_daemon_without_the_digest_gives_the_whole_history(self) -> None:
        self.record("c", "f", 7.0)
        old = mock.Mock(shard_history_digest=mock.Mock(side_effect=UnknownMethod("method not allowed")),
                        load_shard_history=self.store.load_shard_history)
        got = SubmitHistory(old, QUEUE, self.q)
        self.assertEqual((got.typical_s("c", "f"), got.exact_runs("c"), got.family_spread("f")), (7.0, 1, (1, 1)))
        self.assertEqual(old.shard_history_digest.call_count, 1)


if __name__ == "__main__":
    unittest.main()
