"""Shadow predictions: the model's roll over a run, and the dispatcher logging the model's and the
default's predictions next to each outcome, deciding nothing."""

from __future__ import annotations

import contextlib
import io
import json
import random
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path

from dasteam.config import QueueConfig, load_config
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import normalize_cmd_tokens, validate_manifest
from dasteam.queue.model_weights import Dims, ModelWeights, write_weights
from dasteam.queue.predictor import DefaultPredictor, ShardQuery, weights_path
from dasteam.queue.scheduler import History
from dasteam.store.db import LocalStore

TINY = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)


def _params(dims: Dims, seed: int) -> list[float]:
    rng = random.Random(seed)
    return [struct.unpack("<f", struct.pack("<f", rng.uniform(-0.5, 0.5)))[0] for _ in range(dims.param_count)]


class TestRoll(unittest.TestCase):
    def test_roll_is_the_forward_pass_along_the_run(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "w.bin"
            # biases high enough that the outputs are positive (expm1 of a clamped 0 says nothing)
            p = _params(TINY, 8)
            write_weights(path, TINY, p, written_at=0.0, steps=1)
            w = ModelWeights(path)
            try:
                me, nbs = ("cargo", "build", "-p", "<N>"), [("lake", "build"), ("make",)]
                got = w.roll(me, "rust", nbs, "allegro", points=4)
                sets = lambda t: [(me, "rust", t), *[(nb, None, 0.0) for nb in nbs]]  # noqa: E731
                first = w.predict(sets(0.0), "allegro")[0]
                self.assertEqual(got[4:6], first[4:6])
                rows = [w.predict(sets(first[4] * i / 4), "allegro")[0] for i in range(4)]
                want = (sum(r[0] for r in rows) / 4, max(r[1] for r in rows), sum(r[2] for r in rows) / 4,
                        sum(r[3] for r in rows) / 4)
                for a, b in zip(got[:4], want):
                    self.assertAlmostEqual(a, b, places=12)
                alone = w.roll(me, None, [], "allegro", points=1)
                self.assertEqual(alone[4:6], w.predict([(me, None, 0.0)], "allegro")[0][4:6])
            finally:
                w.close()


class TestShadowLog(unittest.TestCase):
    def run_two(self, td: str, *, shadow: bool, weights: bool) -> tuple[Path, list[dict], dict, str]:
        ws = Path(td) / "ws"
        ws.mkdir()
        cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
        qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0, predictor_shadow=shadow)
        cfg.queues["testq"] = qcfg
        if weights:
            cfg.home.mkdir(parents=True, exist_ok=True)
            write_weights(weights_path(cfg.home, "testq"), TINY, _params(TINY, 9), written_at=time.time(), steps=11)
        shards = [{"id": f"s{i}", "kind": "task", "cmd": [sys.executable, "-c", f"import time; time.sleep(1.{i})"],
                   "cores": 1, "expected_s": 2.0} for i in range(2)]
        m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": shards}, queue_cfg=qcfg)
        store = LocalStore(cfg)
        store.submit_job(job_id="job-shadow", queue_name="testq", who="Alice", team="default", prio="medium",
                         label="run", manifest=m)
        err = io.StringIO()
        disp = Dispatcher(store, cfg, queue_name="testq")
        with contextlib.redirect_stderr(err):
            disp._acquire_lock()
            try:
                for _ in range(100):
                    disp.tick()
                    if store.get_job("job-shadow")["state"] == "done":
                        break
                    time.sleep(0.2)
            finally:
                disp._release_lock()
        path = cfg.logs_dir / "queue-testq-shadow.jsonl"
        lines = [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []
        return cfg.home, lines, m, err.getvalue()

    def test_each_outcome_is_logged_next_to_both_predictions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home, lines, m, err = self.run_two(td, shadow=True, weights=True)
            self.assertIn("queue testq: shadow predictions logged", err)
            self.assertEqual(sorted(x["shard"] for x in lines), ["s0", "s1"])
            w = ModelWeights(weights_path(home, "testq"))
            try:
                specs = {s["id"]: s for s in m["shards"]}
                cfg = load_config(home=home, allow_unsafe_fs=True)
                for x in lines:
                    self.assertEqual((x["job"], x["attempt"], x["machine"], x["state"], x["steps"]),
                                     ("job-shadow", 1, cfg.queue_local_name, "done", 11))
                    self.assertEqual(len(x["actual"]), 4)
                    self.assertGreater(x["actual"][3], 1.0)  # wall seconds
                    toks = normalize_cmd_tokens(specs[x["shard"]]["cmd"])
                    # alone, or beside the other when it started while the other ran
                    nbs = [normalize_cmd_tokens(specs[o]["cmd"]) for o in specs if o != x["shard"]]
                    rolls = [[round(v, 4) for v in w.roll(toks, None, n, cfg.queue_local_name)] for n in ([], nbs)]
                    self.assertIn(x["model"], rolls)
                    d = DefaultPredictor(History([])).shard_need(ShardQuery(specs[x["shard"]], tuple(toks), 0.0))
                    self.assertEqual(x["default"], [round(v, 4) for v in (d.mem_gib, d.mem_hi_gib, d.cores, d.cores_hi,
                                                                          d.remaining_s, d.remaining_hi_s)])
            finally:
                w.close()

    def test_nothing_is_logged_without_weights_or_with_the_switch_off(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _, lines, _, err = self.run_two(td, shadow=True, weights=False)
            self.assertEqual(lines, [])
            self.assertEqual(err.count("shadow predictions not logged (weights absent"), 1)
        with tempfile.TemporaryDirectory() as td:
            _, lines, _, err = self.run_two(td, shadow=False, weights=True)
            self.assertEqual(lines, [])
            self.assertNotIn("shadow", err)


if __name__ == "__main__":
    unittest.main()
