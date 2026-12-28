# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The scheduler's estimates through the dispatcher's real ticks (`Dispatcher.tick()`): a running
shard keeps the estimate made at its start, which its `start` event records (`est`) and a
restarted dispatcher reads back with the predictions for the outcome log; under `default` the scheduling
is what it was (the control)."""

from __future__ import annotations

import contextlib
import functools
import io
import json
import math
import random
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import dispatcher as dispatcher_mod
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import normalize_cmd_tokens, validate_manifest
from dasteam.queue.calibration import Calibrator
from dasteam.queue.model_weights import Dims, ModelWeights, bucket, write_weights
from dasteam.queue.predictor import ModelPredictor, default_estimate, weights_path
from test_job_placement import with_commit
from dasteam.queue.runrecord import start_default
from dasteam.queue.scheduler import History, default_plan_estimate, model_plan_estimate
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.queue.estimator import model_tokens
from dasteam.queue.workload_model import LEGACY_PREFIX, model_profile
from dasteam.store.db import LocalStore
from cluster import Cluster
from old_weights import rewrite_as

QUEUE = "default"
TINY = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
# A receipt of the repeated command X: 100 s at 4 cores, 3 GiB peak, 2 GiB held on average.
X_RECEIPT = {"exit_code": 0, "wall_s": 100.0, "cpu_s": 400.0, "peak_gib": 3.0, "mean_gib": 2.0}


def params(dims: Dims, seed: int) -> list[float]:
    rng = random.Random(seed)
    return [struct.unpack("<f", struct.pack("<f", rng.uniform(-0.5, 0.5)))[0] for _ in range(dims.param_count)]


class FakeWorker:
    """A remote `queue worker` driven by a script: an attempt of a shard runs (an alive unit) for
    `ticks` of the worker's ticks after the one that started it, then ends with its receipt (None:
    until killed); `script(shard, attempt)` gives `(ticks, receipt)`. It runs the shards in
    checkouts (the job's snapshot `snap-1`), as every worker does."""

    def __init__(self, store: LocalStore, name: str, script: Callable[[str, int], tuple[int, dict | None]], *,
                 cpu_budget: float = 8.0, room_gib: float = 20.0, max_starts: int = 4, exclusive: bool = False) -> None:
        self.store, self.name, self.script = store, name, script
        self.cpu_budget, self.room_gib, self.max_starts, self.exclusive = cpu_budget, room_gib, max_starts, exclusive
        self.units: dict[str, dict[str, Any]] = {}
        self.receipts: dict[str, dict[str, Any]] = {}
        self.seen: set[str] = set()
        self.attempts: dict[str, int] = {}
        self.started: list[str] = []
        self.killed: list[str] = []

    def tick(self) -> None:
        cmd = self.store.get_queue_meta(QUEUE, worker_cmd_key(self.name)) or {}
        for tok in cmd.get("ack_receipts") or []:
            self.receipts.pop(tok, None)
        for tok in cmd.get("kill") or []:
            if tok in self.units:
                self.killed.append(self.units.pop(tok)["shard"])
        for tok in list(self.units):
            u = self.units[tok]
            if u["receipt"] is None:
                continue
            u["left"] -= 1
            if u["left"] <= 0:
                self.receipts[tok] = {"exit_code": 0, "wall_s": 2.0, "peak_gib": 0.1, "cpu_s": 1.0, **u["receipt"]}
                del self.units[tok]
        for tok, run in sorted((cmd.get("run") or {}).items(), key=lambda kv: kv[1]["shard_id"]):
            if tok in self.seen:
                continue
            self.seen.add(tok)
            sid = str(run["shard_id"])
            n = self.attempts.get(sid, 0)
            self.attempts[sid] = n + 1
            ticks, receipt = self.script(sid, n)
            self.units[tok] = {"shard": sid, "left": ticks, "receipt": receipt}
            self.started.append(sid)
        state: dict[str, Any] = {
            "name": self.name, "t": time.time(), "seen_cmd_t": float(cmd.get("t") or 0.0),
            "containment": "fake", "cpu_budget": self.cpu_budget, "mem_avail_gib": self.room_gib,
            "avail_room_gib": self.room_gib, "backpressure": None, "max_starts_per_tick": self.max_starts,
            "exclusive": self.exclusive,
            "units": {tok: {"alive": True, "mem_gib": 0.1, "cpu_s": 0.5, "ema_cores": 1.0} for tok in self.units},
            "receipts": dict(self.receipts), "checkouts": {"url": "ssh://coordinator/git"},
            "trees": {job: "snap-1" for job in Harness.JOBS},
        }
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), state)


class Harness:
    """A dispatcher on a fresh home, its fake workers, and the record of each tick: the running
    views `plan()` got and what it started where."""

    JOBS = ("j-mix", "j-x", "j-f", "j-a", "j-b", "j-e", "j-h")

    def __init__(self, root: Path, qcfg: QueueConfig, *, weights: bool = False,
                 write: Callable[[Path], None] | None = None) -> None:
        self.root = root
        self.ws = root / "ws"
        self.ws.mkdir(exist_ok=True)
        self.cfg = load_config(home=root / "home", allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = qcfg
        if weights:
            self.cfg.home.mkdir(parents=True, exist_ok=True)
            write_weights(weights_path(self.cfg.home, QUEUE), TINY, params(TINY, 9), written_at=time.time(), steps=11)
        if write is not None:
            self.cfg.home.mkdir(parents=True, exist_ok=True)
            write(weights_path(self.cfg.home, QUEUE))
        self.store = LocalStore(self.cfg)
        self.workers: dict[str, FakeWorker] = {}
        self.plans: list[dict[str, Any]] = []
        self.err = io.StringIO()
        self.c = Cluster(self.store, self.cfg, root, queue_name=QUEUE, lock=False, coordinator=False)

    @property
    def disp(self) -> Dispatcher:
        return self.c.disp

    def submit(self, job_id: str, shards: list[dict], *, prio: str = "medium", who: str = "alice") -> None:
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards}, base_dir=self.ws,
                                        queue_cfg=self.cfg.queue_config(QUEUE))
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, who=who, team="default", prio=prio,
                              label=job_id, manifest=with_commit(manifest, self.ws))

    def _spy_plan(self, fn: Callable) -> Callable:
        @functools.wraps(fn)
        def spy(*a: Any, **k: Any) -> Any:
            res = fn(*a, **k)
            self.plans.append({
                "running": {r.shard_id: r for r in k["running"]},
                "starts": [(c.shard_id, c.worker) for c in res.starts],
                "blocked": dict(res.blocked_reasons),
            })
            return res
        return spy

    def tick(self, *, workers: bool = True) -> dict:
        with mock.patch.object(dispatcher_mod, "plan", self._spy_plan(dispatcher_mod.plan)), \
                contextlib.redirect_stderr(self.err):
            summary = self.c.tick()
        if workers:
            for w in self.workers.values():
                w.tick()
        return summary

    def decisions(self) -> list[Any]:
        """What the last tick decided: each job's shard states and blocked reasons, and the shards
        each worker is told to run."""
        jobs = []
        for job_id in self.JOBS:
            job = self.store.get_job(job_id)
            if job is not None:
                jobs.append((job_id, job["state"], sorted((s["shard_id"], s["state"], s.get("blocked_why") or "")
                                                          for s in job["shards"])))
        cmds = {w: sorted(r["shard_id"] for r in ((self.store.get_queue_meta(QUEUE, worker_cmd_key(w)) or {})
                                                   .get("run") or {}).values()) for w in sorted(self.workers)}
        return [jobs, cmds]

    def events(self) -> list[dict]:
        return [json.loads(x) for x in self.disp.events.path.read_text().splitlines()]

    def outcome_lines(self) -> list[dict]:
        p = self.cfg.logs_dir / f"queue-{QUEUE}-outcomes.jsonl"
        return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []

    def close(self) -> None:
        self.c.close()
        self.disp.estimator.switch.close()
        self.store.close()


def x_shard(sid: str, **kw: Any) -> dict:
    """A task of the repeated command X (same command, so one history key)."""
    return {"id": sid, "kind": "task", "cmd": [sys.executable, "-c", "x = 1"], "cores": 2, "expected_s": 60, "after": [], **kw}


# ------------------------------------------------------------------
# Test 2 (control): under `default` the scheduling of a mixed trace is main's
# ------------------------------------------------------------------

def mixed_trace(root: Path, detail: list[Any] | None = None) -> list[Any]:
    """A multi-tick trace under `default`: two host-tree workers starting two shards a tick each,
    one job of a build B, task T after it, and eight tasks of one command X, placed on one worker
    whole, two of the X ending while the others run, so the history of X grows under running
    shards. The decisions of each tick; with `detail`, also each tick's running views (the
    estimates `plan()` got) and the workers' counted CPU. B and T declare profiles, so B's history
    is not X's family."""
    h = Harness(root, QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8))
    try:
        for name in ("w1", "w2"):
            h.workers[name] = FakeWorker(
                h.store, name, lambda sid, n: ((1 if sid in ("X0", "X1") else 3), X_RECEIPT) if sid.startswith("X") else (1, {}),
                cpu_budget=32.0, max_starts=2)
        for w in h.workers.values():
            w.tick()
        build = [sys.executable, "-c", "pass"]
        h.submit("j-mix", [
            {"id": "B", "kind": "build", "idempotent": True, "outputs": ["out"], "cmd": build,
             "cores": 1, "mem_gib": 0.5, "expected_s": 30, "profile": "bld"},
            {"id": "T", "kind": "task", "after": ["B"], "cmd": [sys.executable, "-c", "t = 1"], "cores": 1,
             "mem_gib": 2.0, "expected_s": 30, "profile": "tst"},
            *[x_shard(f"X{i}") for i in range(8)],
        ])
        trace = []
        for _ in range(14):
            summary = h.tick()
            trace.append(h.decisions())
            if detail is not None:
                p = h.plans[-1]
                detail.append({
                    "running": {s: [r.worker, r.typical_gib, r.bound_gib, r.mean_gib, round(r.counted_cores, 3),
                                    r.expected_s] for s, r in sorted(p["running"].items())},
                    "cpu_used": {w: v["cpu_used"] for w, v in sorted((summary.get("workers") or {}).items())},
                })
        return trace
    finally:
        h.close()


# The trace of `mixed_trace`: the decisions only. Written by main 42dab6d for the estimates
# frozen at the start (whose decisions did not change); written again by one host per job
# (#2555), which placed j-mix on one worker, whole; and again by build outputs per host, which
# places each shard of j-mix on its own: the X, which need no build, on both workers, T on w1
# where B ran.
MIXED_TRACE_MAIN: list[Any] = json.loads((Path(__file__).parent / "plan_estimates_trace.json").read_text()) \
    if (Path(__file__).parent / "plan_estimates_trace.json").exists() else []


class TestDefaultUnchanged(unittest.TestCase):
    def test_2_a_mixed_trace_under_default_decides_as_main(self) -> None:
        """Test 2, the control: passes on main."""
        with tempfile.TemporaryDirectory() as td:
            trace = mixed_trace(Path(td))
        self.assertTrue(MIXED_TRACE_MAIN)
        self.assertEqual(json.loads(json.dumps(trace)), MIXED_TRACE_MAIN)


# ------------------------------------------------------------------
# Test 5: a restart keeps the running shards' estimates and their outcome lines
# ------------------------------------------------------------------

class TestRestart(unittest.TestCase):
    def test_5_a_restarted_dispatcher_plans_with_the_start_estimates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = Harness(Path(td), QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                        weights=True)
            h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: (1, X_RECEIPT) if sid == "X0" else (10**6, None))
            try:
                h.c.take_lock(h.err)
                h.workers["w1"].tick()
                h.submit("j-x", [x_shard("X0"), x_shard("X1")])
                h.tick()  # both start on w1
                self.assertEqual(sorted(h.plans[-1]["starts"]), [("X0", "w1"), ("X1", "w1")])
                for _ in range(3):  # X0 ends; its run enters the history the next tick plans with
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["shards"][0]["state"], "done")
                start = next(e for e in h.events() if e["ev"] == "start" and e["shard"] == "X1")
                est = start["est"]
                self.assertEqual((est["src"], est["raw"], est["expected_s"], est["cores"], est["mean"]),
                                 ("default", None, 60.0, 2.0, None))
                self.assertEqual(sorted(start["predicted"]), ["default", "model", "model_version", "raw", "steps"])
                # The history of X now says 100 s, 4 cores, a mean of 2 GiB (one run: no mean yet
                # under 3 runs); X1 keeps what it started with.
                x1 = h.plans[-1]["running"]["X1"]
                self.assertEqual((x1.expected_s, x1.counted_cores, x1.typical_gib, x1.bound_gib),
                                 (60.0, 2.0, est["typical"], est["bound"]))

                # A restart: a second dispatcher on the same home reads the starts back.
                h.c.restart(h.err)
                h.tick()
                self.assertIn("queue default: est_restored 1/1", h.err.getvalue())
                x1 = h.plans[-1]["running"]["X1"]
                self.assertEqual((x1.expected_s, x1.counted_cores, x1.typical_gib, x1.bound_gib, x1.mean_gib),
                                 (60.0, 2.0, est["typical"], est["bound"], None))
                # X1 ends after the restart: its outcome line is written with the start's predictions.
                w1 = h.workers["w1"]
                tok = next(iter(w1.units))
                w1.units[tok].update(left=1, receipt=X_RECEIPT)
                for _ in range(2):
                    h.tick()
                self.assertEqual(h.store.get_job("j-x")["state"], "done")
                lines = {x["shard"]: x for x in h.outcome_lines()}
                self.assertEqual(sorted(lines), ["X0", "X1"])
                self.assertEqual({k: lines["X1"][k] for k in ("steps", "model", "raw", "default", "model_version")},
                                 start["predicted"])
                self.assertEqual((lines["X1"]["attempt"], lines["X1"]["machine"], lines["X1"]["state"]), (1, "w1", "done"))
            finally:
                h.close()



# ------------------------------------------------------------------
# The model plans (step 2): weights whose answer a marker token decides
# ------------------------------------------------------------------

BIG, SHORT = "zzbigpeak", "zzshortrun"
# The model's answer without a marker: memory 0.3 GiB, 1 core, 30 s, peak 1 GiB (typical and high).
BASE = (0.3, 0.3, 1.0, 1.0, 30.0, 30.0, 1.0, 1.0)
MARK_DIMS = Dims(buckets=64, embed=2, profiles=2, machines=2, machine_dim=1, hidden=4)


def marker_weights(markers: dict[str, dict[int, float]], *, age_s: float = 0.0) -> Callable[[Path], None]:
    """Weights of a model that answers `BASE` for every shard, but for a shard whose command holds
    a marker token (an untagged shard's model token `legacy:<marker>`) the outputs (index of P) its
    entry names: the marker's token row is one-hot on
    its own hidden unit, which moves only those outputs. The peak is a difference to the
    history's estimate: the last two hidden units carry that estimate's inputs, and the difference
    takes them away again, so these answers do not depend on the history."""
    d = MARK_DIMS
    b2 = [math.log1p(v) for v in BASE]
    tokens, w1, w2 = [0.0] * (d.buckets * d.embed), [0.0] * (d.hidden * d.inputs), [0.0] * (d.outputs * d.hidden)
    for k, (name, outs) in enumerate(markers.items()):
        tokens[bucket(LEGACY_PREFIX + name, d.buckets) * d.embed + k] = 1.0
        w1[k * d.inputs + k] = 1.0
        for o, v in outs.items():
            w2[o * d.hidden + k] = math.log1p(v) - b2[o]
    w3 = [w for o in (6, 7) for w in w2[o * d.hidden:(o + 1) * d.hidden]]
    for i in range(2):
        unit = d.hidden - 2 + i
        w1[unit * d.inputs + 2 * d.embed + 2 + i] = 1.0  # the default's typical, high peak (`default_inputs`)
        w3[i * d.hidden + unit] = -1.0
    flat = (tokens + [0.0] * (d.profiles * d.embed + d.machines * d.machine_dim) + w1 + [0.0] * d.hidden + w2 + b2
            + w3 + b2[6:])

    def write(path: Path) -> None:
        write_weights(path, d, flat, written_at=time.time() - age_s, steps=7)
    return write


def cmd(*words: str) -> list[str]:
    """A command never run (remote workers are fake), whose tokens hit no marker's bucket but
    its own marker's."""
    toks = normalize_cmd_tokens(["tool", *words])
    for t in toks:
        if t not in (BIG, SHORT):
            assert bucket(LEGACY_PREFIX + t, MARK_DIMS.buckets) not in (bucket(LEGACY_PREFIX + BIG, 64),
                                                                       bucket(LEGACY_PREFIX + SHORT, 64)), t
    return ["tool", *words]


def calibrate(h: Harness, runs: int = 50) -> None:
    """An outcome log whose last `runs` scored runs give the calibrator margins of 0 (outcome = the
    raw high estimate): the model's high estimates are its raw ones."""
    p = h.cfg.logs_dir / f"queue-{QUEUE}-outcomes.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    t = time.time() - 60.0
    p.write_text("".join(json.dumps({"t": t, "state": "done", "raw": [1.0] * 8, "actual": [1.0] * 4}) + "\n"
                         for _ in range(runs)))


def model_harness(root: Path, predictor: str, markers: dict[str, dict[int, float]], *,
                  runs: int = 50, age_s: float = 0.0, **cfg: Any) -> Harness:
    h = Harness(root, QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, predictor=predictor,
                                  **cfg), write=marker_weights(markers, age_s=age_s))
    calibrate(h, runs)
    return h


def filled(h: Harness, *, room_gib: float = 20.0) -> None:
    """Worker w1 (20 GiB of room) running filler F (1 GiB declared) until the end; the dispatcher's
    host has room only for shards declaring less than 0.6 GiB."""
    h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: (10**6, None), room_gib=room_gib)
    h.workers["w1"].tick()
    h.submit("j-f", [{"after": [], "id": "F", "kind": "task", "cmd": cmd("filler"), "cores": 1, "expected_s": 240, "mem_gib": 1.0}])
    h.tick()
    assert h.store.get_job("j-f")["shards"][0]["state"] == "running"


def a_history(h: Harness, job: str, gib: float, runs: int = 1) -> dict:
    """The spec of `job`'s shard A, with `runs` runs of its command at `gib` peak in the history."""
    spec = h.store.get_job(job)["manifest"]["shards"][0]
    for _ in range(runs):
        h.store.record_shard_history(queue_name=QUEUE, key_exact=spec["key_exact"], key_family=spec["key_family"],
                                     anon_gib=gib, mean_cores=1.0, wall_s=30.0, exit_code=0)
    return spec


def start_events(h: Harness, sid: str) -> list[dict]:
    return [e for e in h.events() if e["ev"] == "start" and e["shard"] == sid]


def tick_events(h: Harness) -> list[dict]:
    return [e for e in h.events() if e["ev"] == "tick"]


class TestSourceDecides(unittest.TestCase):
    def run_a(self, predictor: str, *, model_gib: float, history_gib: float) -> tuple[Harness, dict]:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        h = model_harness(Path(td.name), predictor, {BIG: {7: model_gib}})
        self.addCleanup(h.close)
        filled(h)
        h.submit("j-a", [{"after": [], "id": "A", "kind": "task", "cmd": cmd("a", BIG), "cores": 1, "expected_s": 30}])
        a_history(h, "j-a", history_gib)
        h.tick()
        return h, h.store.get_job("j-a")["shards"][0]

    def test_1_the_predictor_setting_decides_what_admission_plans_with(self) -> None:
        """Command A: the model's high peak 30 GiB, the history's 1 GiB, 20 GiB of room beside the
        filler: the model keeps A waiting on memory, the default starts it; and the reverse."""
        h, a = self.run_a("model", model_gib=30.0, history_gib=1.0)
        self.assertEqual((a["state"], a.get("blocked_why")), ("ready", "mem"))
        self.assertEqual(tick_events(h)[-1]["est"]["src"], "model")
        h, a = self.run_a("default", model_gib=30.0, history_gib=1.0)
        self.assertEqual(a["state"], "running")
        h, a = self.run_a("model", model_gib=1.0, history_gib=30.0)
        self.assertEqual(a["state"], "running")
        h, a = self.run_a("default", model_gib=1.0, history_gib=30.0)
        self.assertEqual((a["state"], a.get("blocked_why")), ("ready", "mem"))

    def test_3_the_start_event_records_the_default_and_the_model(self) -> None:
        """In model mode the start event's default fields are the default's estimate (the model's
        training input), its `est` the model's."""
        h, a = self.run_a("model", model_gib=1.0, history_gib=30.0)
        self.assertEqual(a["state"], "running")
        ev = start_events(h, "A")[-1]
        spec = h.store.get_job("j-a")["manifest"]["shards"][0]
        history = History(h.store.load_shard_history(queue_name=QUEUE))
        self.assertEqual(start_default(ev), default_estimate(history, spec))
        self.assertEqual(start_default(ev), (30.0, 37.5, 1.0, 30.0))
        est = ev["est"]
        self.assertEqual(est["src"], "model")
        self.assertAlmostEqual(est["bound"], 1.0, places=4)
        self.assertAlmostEqual(est["typical"], 1.0, places=4)
        self.assertEqual(len(est["raw"]), 8)
        self.assertAlmostEqual(est["raw"][7], 1.0, places=4)


class TestOneModel(unittest.TestCase):
    def test_an_untagged_and_a_tagged_shard_are_estimated_by_the_same_weights(self) -> None:
        """One model estimates every shard. Its high peak is 30 GiB for a shard known by the marker
        token `legacy:<BIG>`, 1 GiB for any other: the untagged shard U, whose command holds the
        marker, waits on memory; the tagged shards T and O, whose commands hold it too, are known
        by their workload tokens and start, planned by the same weights (`est.src` model, the raw
        roll of their model tokens). Memory history: T's profile is listed for workload identity,
        so its memory key is its workload; O's is not, so its memory key stays its command, while
        the model still knows it by its workload tokens."""
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        h = model_harness(Path(td.name), "model", {BIG: {7: 30.0}}, workload_identity=True,
                          workload_identity_profiles=["listed"])
        self.addCleanup(h.close)
        filled(h)
        h.submit("j-a", [
            {"after": [], "id": "U", "kind": "task", "cmd": cmd("u", BIG), "cores": 1, "expected_s": 30},
            {"after": [], "id": "T", "kind": "task", "cmd": cmd("t", BIG), "cores": 1, "expected_s": 30,
             "profile": "listed", "workload": {"version": 1, "items": ["t"]}},
            {"after": [], "id": "O", "kind": "task", "cmd": cmd("o", BIG), "cores": 1, "expected_s": 30,
             "profile": "other", "workload": {"version": 1, "items": ["o"]}},
        ])
        h.tick()
        shards = {s["shard_id"]: s for s in h.store.get_job("j-a")["shards"]}
        self.assertEqual((shards["U"]["state"], shards["U"].get("blocked_why")), ("ready", "mem"))
        self.assertEqual((shards["T"]["state"], shards["O"]["state"]), ("running", "running"))
        self.assertEqual(tick_events(h)[-1]["est"]["src"], "model")
        specs = {s["id"]: s for s in h.store.get_job("j-a")["manifest"]["shards"]}
        history = History(h.store.load_shard_history(queue_name=QUEUE), h.cfg.queue_config(QUEUE))
        self.assertEqual(history.memory_key(specs["T"]), specs["T"]["key_workload"])
        self.assertEqual(history.memory_key(specs["O"]), specs["O"]["key_exact"])
        weights = ModelWeights(weights_path(h.cfg.home, QUEUE))
        self.addCleanup(weights.close)
        for sid in ("T", "O"):
            ev = start_events(h, sid)[-1]
            spec = specs[sid]
            self.assertEqual(ev["est"]["src"], "model")
            tokens = model_tokens(spec)
            self.assertEqual(tokens[0], spec["key_workload"])
            self.assertEqual(start_default(ev), default_estimate(history, spec))  # the default's own, computed once
            raw = weights.roll(tokens, model_profile(spec), [], "w1", start_default(ev), None)
            self.assertEqual(len(ev["est"]["raw"]), 8)
            self.assertAlmostEqual(ev["est"]["raw"][7], raw[7], places=4)
            self.assertAlmostEqual(ev["est"]["raw"][7], 1.0, places=4)
        # nothing of the separate workload model's is read or written
        for root in (h.cfg.home, h.cfg.logs_dir):
            self.assertFalse((root / "workload-v2-roll").exists())


class TestDeclaredMemory(unittest.TestCase):
    def test_the_floors_come_before_the_declaration_in_both_sources(self) -> None:
        """`mem_gib` 0.1 gives 0.1/0.1 as today; the model's estimate is capped by a declaration."""
        spec = {"key_exact": "p|tool x", "key_family": "p|tool", "mem_gib": 0.1, "expected_s": 30.0, "cores": 1}
        d = default_plan_estimate(History(), spec)
        self.assertEqual((d.typical_gib, d.bound_gib), (0.1, 0.1))
        m = model_plan_estimate(BASE, BASE, spec, History())
        self.assertEqual((m.typical_gib, m.bound_gib, m.src), (0.1, 0.1, "model"))
        big = (0.3, 0.3, 1.0, 1.0, 30.0, 30.0, 3.0, 9.0)
        m = model_plan_estimate(big, big, {**spec, "mem_gib": 4.0}, History())
        self.assertEqual((m.typical_gib, m.bound_gib), (3.0, 4.0))  # measured: capped
        m = model_plan_estimate(BASE, BASE, {**spec, "mem_gib": None}, History())
        self.assertEqual((m.typical_gib, m.bound_gib, m.mean_gib, m.cores, m.expected_s), (1.0, 1.0, 0.3, 1.0, 30.0))
        runs = History([{"key_exact": "p|tool x", "key_family": "p|tool", "anon_gib": 1.0, "mean_cores": c, "wall_s": w,
                         "exit_code": 0} for c, w in ((1.0, 1.0), (1.0, 1.0), (5.0, 400.0))])
        m = model_plan_estimate(BASE, BASE, {**spec, "mem_gib": None}, runs)
        self.assertAlmostEqual(m.cores, 4.98, places=2)  # the model's median is not below its real runs
        tiny = (0.3, 0.3, 1.0, 1.0, 30.0, 30.0, 0.1, 0.2)
        m = model_plan_estimate(tiny, tiny, {**spec, "mem_gib": None}, History())
        self.assertEqual((m.typical_gib, m.bound_gib), (0.25, 0.5))  # the floors


class TestOutOfRange(unittest.TestCase):
    """An output above the range the model was fitted to is no answer: its figure is the history's."""

    SPEC = {"key_exact": "p|tool x", "key_family": "p|tool", "mem_gib": None, "expected_s": 30.0, "cores": 1}
    # a command whose runs took 3.5 s on 1.5 cores and held 1.5 GiB (the history says what it needs)
    RUNS = History([{"key_exact": "p|tool x", "key_family": "p|tool", "anon_gib": 1.5, "mean_cores": 1.5, "wall_s": 3.5,
                     "exit_code": 0} for _ in range(5)])
    WILD = (538.0, 2100.0, 14.0, 4_989_948.0, 2_499_691_172.0, 121_715_416_456.0, 40.0, 90.0)

    def test_each_output_out_of_range_gives_its_figure_from_the_history(self) -> None:
        default = default_plan_estimate(self.RUNS, self.SPEC)
        mem = self.RUNS.mem_mean_gib(self.RUNS.memory_key(self.SPEC), self.SPEC["key_family"])
        every = model_plan_estimate(self.WILD, self.WILD, self.SPEC, self.RUNS)
        self.assertEqual((every.expected_s, every.cores, every.typical_gib), (2_499_691_172.0, 14.0, 40.0))  # as before
        for k in range(8):
            ok = tuple(i != k for i in range(8))
            got = model_plan_estimate(self.WILD, self.WILD, self.SPEC, self.RUNS, None, ok)
            self.assertEqual(got.expected_s, default.expected_s if k == 4 else every.expected_s, k)
            self.assertEqual(got.cores, default.cores if k == 2 else every.cores, k)
            if k in (6, 7):  # the peak: the memory is the history's, as with `memory_predictor = "history"`
                self.assertEqual((got.typical_gib, got.bound_gib, got.mean_gib, got.src),
                                 (default.typical_gib, default.bound_gib, default.mean_gib, "model (history memory)"), k)
            else:
                self.assertEqual((got.typical_gib, got.bound_gib), (every.typical_gib, every.bound_gib), k)
                self.assertEqual(got.mean_gib, mem if k == 0 else every.mean_gib, k)
        none = model_plan_estimate(self.WILD, self.WILD, self.SPEC, self.RUNS, None, (False,) * 8)
        self.assertEqual((none.expected_s, none.cores, none.typical_gib, none.bound_gib, none.mean_gib),
                         (default.expected_s, default.cores, default.typical_gib, default.bound_gib, default.mean_gib))
        self.assertNotEqual(default.expected_s, every.expected_s)
        self.assertEqual(model_plan_estimate(self.WILD, self.WILD, self.SPEC, self.RUNS, None, (True,) * 8), every)

    @staticmethod
    def _growing() -> list[float]:
        """Parameters whose every output grows with the sum of the command's token vectors, as the
        outputs of a trained model do over the commands it has seen: the more tokens, the more of each."""
        value = {"tokens": 0.1, "w1": 0.1, "w2": 0.2, "w3": 0.05}
        out: list[float] = []
        for name, n in TINY.sections():
            out += [struct.unpack("<f", struct.pack("<f", value.get(name, 0.0)))[0]] * n
        return out

    def _weights(self, td: str, limits: Any, version: int = 9) -> ModelWeights:
        path = Path(td) / "w.bin"
        write_weights(path, TINY, self._growing(), written_at=1.0, steps=3, limits=limits)
        if version == 8:
            rewrite_as(path, 8)
        w = ModelWeights(path)
        self.addCleanup(w.close)
        return w

    def test_a_1440_token_command_is_planned_from_the_history_and_a_short_one_as_before(self) -> None:
        long = [f"legacy:module-{i}" for i in range(1440)]
        short = ["legacy:lake", "legacy:build"]
        default = (2.0, 4.0, 1.0, 60.0)
        with tempfile.TemporaryDirectory() as td:
            free = self._weights(td, None)
            rolls = {n: free.roll(t, None, [], "w", default, None) for n, t in (("long", long), ("short", short))}
            # a range that holds the short roll's outputs and not the long one's: what the trainer's would
            limits = [math.log1p(max(0.0, v)) + 0.5 for v in rolls["short"]]
            self.assertTrue(all(free.answered(rolls["short"])))
            for v, m in zip(rolls["long"], limits):
                self.assertGreater(math.log1p(max(0.0, v)), m)
            ranged = self._weights(td, limits)
            old = self._weights(td, None, 8)
            self.assertEqual(ranged.answered(rolls["short"]), (True,) * 8)
            self.assertEqual(ranged.answered(rolls["long"]), (False,) * 8)
            est = {}
            for name, w in (("free", free), ("ranged", ranged), ("old", old)):
                pred = ModelPredictor(w, self.RUNS, Calibrator(), 10.0)
                est[name] = {n: pred.from_roll(w.roll(t, None, [], "w", default, None), self.SPEC)
                             for n, t in (("long", long), ("short", short))}
            history = default_plan_estimate(self.RUNS, self.SPEC)
            long_est = est["ranged"]["long"]
            self.assertEqual((long_est.expected_s, long_est.cores, long_est.typical_gib, long_est.bound_gib),
                             (history.expected_s, history.cores, history.typical_gib, history.bound_gib))
            self.assertEqual((history.expected_s, history.cores), (3.5, 1.5))  # what its runs took
            self.assertGreater(est["free"]["long"].expected_s, 1e6)  # not what the unbounded model says
            self.assertEqual(est["ranged"]["short"], est["free"]["short"])  # inside the range: bit for bit
            self.assertEqual(est["old"], est["free"])  # a version 8 file: unchanged, as unbounded


class TestRolls(unittest.TestCase):
    def test_4_one_roll_per_candidate_and_worker_memoized(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            h = model_harness(Path(td), "model", {BIG: {7: 30.0}})
            try:
                filled(h)
                n = 3
                h.submit("j-a", [{"after": [], "id": f"A{i}", "kind": "task", "cmd": cmd(f"a{i}", BIG), "cores": 1,
                                  "expected_s": 30} for i in range(n)])
                h.submit("j-b", [{"id": f"L{i}", "kind": "build", "cmd": cmd(f"l{i}", BIG), "cores": 1,
                                  "expected_s": 30, "outputs": [str(h.ws / f"o{i}")]} for i in range(n)])
                calls: list[Any] = []
                real = ModelWeights.roll

                def counted(self: ModelWeights, *a: Any, **k: Any) -> Any:
                    calls.append(a[0])
                    return real(self, *a, **k)

                with mock.patch.object(ModelWeights, "roll", counted):
                    # Each shard is weighed on the one host that may run it, w1: one roll per shard
                    # and host, which admission then takes from the candidate. All wait on mem.
                    h.tick()
                    est = tick_events(h)[-1]["est"]
                    self.assertEqual((len(calls), est["rolls"], est["memo_hits"]), (2 * n, 2 * n, 0))
                    calls.clear()
                    h.tick()  # nothing started or ended
                    est = tick_events(h)[-1]["est"]
                    self.assertEqual((len(calls), est["rolls"], est["memo_hits"]), (0, 0, 2 * n))
                    h.submit("j-x", [{"after": [], "id": "S", "kind": "task", "cmd": cmd("s"), "cores": 1, "expected_s": 30}])
                    calls.clear()
                    h.tick()  # S starts on w1: its roll, none at its start
                    est = tick_events(h)[-1]["est"]
                    self.assertEqual(h.store.get_job("j-x")["shards"][0]["state"], "running")
                    # S is weighed on w1 (one roll); the backlog's rolls are kept
                    self.assertEqual((len(calls), est["rolls"], est["memo_hits"]), (1, 1, 2 * n))
                    w1 = h.workers["w1"]
                    tok = next(t for t, u in w1.units.items() if u["shard"] == "S")
                    w1.units[tok].update(left=1, receipt=X_RECEIPT)
                    h.tick()
                    h.tick()
                ev = start_events(h, "S")[-1]
                line = next(x for x in h.outcome_lines() if x.get("shard") == "S")
                self.assertEqual(line["raw"], [round(v, 4) for v in ev["est"]["raw"]])
                self.assertEqual(ev["predicted"]["raw"], line["raw"])
            finally:
                h.close()


class TestRollsOnce(unittest.TestCase):
    def test_4_b_a_waiting_shard_is_rolled_once_per_host(self) -> None:
        """A waiting shard is rolled once per host, not again when the running set of a host
        changes: A0..A2 wait (on mem, the model's peak of 30 GiB) while S starts on w1; the ticks
        after their first roll S's own rolls, and none of theirs."""
        with tempfile.TemporaryDirectory() as td:
            h = model_harness(Path(td), "model", {BIG: {7: 30.0}})
            try:
                filled(h)
                h.submit("j-a", [{"after": [], "id": f"A{i}", "kind": "task", "cmd": cmd(f"a{i}", BIG), "cores": 1,
                                  "expected_s": 30} for i in range(3)])
                rolled: list[str] = []
                real = ModelWeights.roll

                def counted(self: ModelWeights, *a: Any, **k: Any) -> Any:
                    rolled.append(next((t.removeprefix(LEGACY_PREFIX) for t in a[0] if t.removeprefix(LEGACY_PREFIX) in ("a0", "a1", "a2", "s")), "?"))
                    return real(self, *a, **k)

                with mock.patch.object(ModelWeights, "roll", counted):
                    h.tick()
                    self.assertEqual(sorted(set(rolled)), ["a0", "a1", "a2"])
                    rolled.clear()
                    h.submit("j-x", [{"after": [], "id": "S", "kind": "task", "cmd": cmd("s"), "cores": 1, "expected_s": 30}])
                    for _ in range(3):
                        h.tick()
                    self.assertEqual(h.store.get_job("j-x")["shards"][0]["state"], "running")  # w1's running set changed
                    self.assertEqual({s["state"] for s in h.store.get_job("j-a")["shards"]}, {"ready"})
                    self.assertEqual(sorted(set(rolled)), ["s"])
            finally:
                h.close()


    def test_4_c_a_new_run_rolls_again_only_what_it_changes(self) -> None:
        """A run of the waiting shards' family that leaves the default's estimate as it was rolls
        nothing; one that moves it rolls each once per host. The memo holds one entry per waiting
        shard and host whatever the number of runs recorded while they wait."""
        with tempfile.TemporaryDirectory() as td:
            h = model_harness(Path(td), "model", {BIG: {7: 30.0}})
            try:
                filled(h)
                n = 3
                h.submit("j-a", [{"after": [], "id": f"A{i}", "kind": "task", "cmd": cmd(f"a{i}", BIG), "cores": 1,
                                  "expected_s": 30} for i in range(n)])
                family = h.store.get_job("j-a")["manifest"]["shards"][0]["key_family"]

                def run(gib: float) -> dict[str, Any]:
                    h.store.record_shard_history(
                        queue_name=QUEUE, key_exact="another command", key_family=family, anon_gib=gib,
                        mean_cores=1.0, wall_s=30.0, exit_code=0, recorded_at=time.time(), mean_gib=gib)
                    h.tick(workers=False)
                    return tick_events(h)[-1]["est"]

                for _ in range(4):
                    run(1.0)
                kept = len(h.disp.estimator._memo)
                for _ in range(5):
                    est = run(1.0)
                    self.assertEqual((est["rolls"], est["memo_hits"], est["reread"]), (0, n, n))
                    self.assertEqual(len(h.disp.estimator._memo), kept)
                h.tick(workers=False)  # no run since: the kept estimates stand
                est = tick_events(h)[-1]["est"]
                self.assertEqual((est["rolls"], est["memo_hits"], est["reread"]), (0, n, 0))
                for _ in range(12):  # more than half of the family's last 20 runs: its median moves
                    est = run(3.0)
                self.assertEqual(est["rolls"] + est["memo_hits"], n)
                self.assertIn(n, [e["est"]["rolls"] for e in tick_events(h)[-12:]])
                self.assertEqual(len(h.disp.estimator._memo), kept)
            finally:
                h.close()

    def test_4_d_new_weights_roll_a_bounded_number_a_tick_the_oldest_first(self) -> None:
        """New weights roll at most `REFRESH_ROLLS` of the waiting shards again in a tick (all of
        them, once), a shard new to the plan at once; with new weights in every tick each shard
        still gets its turn. So it does where a plan places one of them and leaves the others where they are."""
        for cap in (None, 1):
            with self.subTest(cap=cap):
                self.new_weights(cap)

    def new_weights(self, cap: int | None) -> None:
        n, most = 7, 3
        with tempfile.TemporaryDirectory() as td, \
                mock.patch("dasteam.queue.estimator.REFRESH_ROLLS", most, create=True):
            h = model_harness(Path(td), "model", {BIG: {7: 30.0}}, placement_touch_cap=cap)
            path = weights_path(h.cfg.home, QUEUE)

            def tick(peak_gib: float | None = None) -> dict[str, Any]:
                if peak_gib is not None:
                    marker_weights({BIG: {7: peak_gib}})(path)
                h.tick()
                return tick_events(h)[-1]["est"]

            def peaks() -> list[int]:
                """The peak each waiting shard of j-a was last rolled with."""
                kept = {k[1]: v.raw[7] for k, v in h.disp.estimator._memo.items() if k[0] == "j-a" and k[3] == "w1"}
                return [round(kept[f"A{i}"]) for i in range(n)]

            try:
                filled(h)
                shards = [{"after": [], "id": f"A{i}", "kind": "task", "cmd": cmd(f"a{i}", BIG), "cores": 1,
                           "expected_s": 30} for i in range(n)]
                h.submit("j-a", shards)
                self.assertEqual(tick()["rolls"], n)
                self.assertEqual(tick()["rolls"], 0)
                self.assertGreaterEqual(tick_events(h)[-1]["placed_left"], 0 if cap is None else n - 3)
                self.assertEqual([tick(40.0)["rolls"], tick()["rolls"], tick()["rolls"], tick()["rolls"]], [3, 3, 1, 0])
                self.assertEqual(peaks(), [40] * n)
                h.submit("j-e", [{**shards[0], "id": "N", "cmd": cmd("n", BIG)}])
                self.assertEqual(tick(50.0)["rolls"], most + 1)
                for gib in (51.0, 52.0, 53.0):
                    self.assertEqual(tick(gib)["rolls"], most)
                self.assertGreaterEqual(min(peaks()), 51)
                self.assertEqual({s["state"] for s in h.store.get_job("j-a")["shards"]}, {"ready"})
            finally:
                h.close()


class TestNoPrediction(unittest.TestCase):
    def run_a(self, **kw: Any) -> Harness:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        h = model_harness(Path(td.name), "model", {BIG: {7: 30.0}}, **kw)
        self.addCleanup(h.close)
        filled(h)
        h.submit("j-a", [{"after": [], "id": "A", "kind": "task", "cmd": cmd("a", BIG), "cores": 1, "expected_s": 30}])
        a_history(h, "j-a", 1.0)
        h.tick()
        return h

    def test_6_each_tick_completes_on_the_default_and_says_why(self) -> None:
        h = self.run_a(age_s=3 * 86400.0)
        self.assertTrue(tick_events(h)[-1]["est"]["src"].startswith("default (weights stale"), tick_events(h)[-1]["est"])
        self.assertEqual(start_events(h, "A")[-1]["est"]["src"], tick_events(h)[-1]["est"]["src"])
        h = self.run_a(runs=49)
        self.assertEqual(tick_events(h)[-1]["est"]["src"], "default (uncalibrated: 49 of 50 runs)")
        self.assertEqual(h.store.get_job("j-a")["shards"][0]["state"], "running")
        self.assertIn("the scheduler plans on the default (uncalibrated: 49 of 50 runs)", h.err.getvalue())
        with mock.patch.object(ModelWeights, "roll", side_effect=RuntimeError("boom")):
            h = self.run_a()
        self.assertEqual(tick_events(h)[-1]["est"]["src"], "model")
        self.assertEqual(start_events(h, "A")[-1]["est"]["src"], "default (error)")
        self.assertEqual(h.store.get_job("j-a")["shards"][0]["state"], "running")
        self.assertIn("model estimate failed, the default applies: RuntimeError('boom')", h.err.getvalue())


class TestEveryKind(unittest.TestCase):
    """Test 7: every kind of candidate through real ticks in model mode."""

    def harness(self, **cfg: Any) -> Harness:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        h = model_harness(Path(td.name), "model", {BIG: {7: 30.0}, SHORT: {4: 5.0, 5: 5.0}}, **cfg)
        self.addCleanup(h.close)
        return h

    def test_7_a_a_worker_and_a_job_placed_there(self) -> None:
        h = self.harness()
        # The only worker: the job is placed on w1, whole
        h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: (1, {}), cpu_budget=64.0)
        h.workers["w1"].tick()
        h.submit("j-b", [
            {"id": "B", "kind": "build", "idempotent": True, "outputs": ["out"],
             "cmd": [sys.executable, "-c", "pass"], "cores": 1, "mem_gib": 0.5, "expected_s": 30, "profile": "bld"},
            {"id": "T", "kind": "task", "after": ["B"], "cmd": cmd("t"), "cores": 1, "expected_s": 30}])
        for _ in range(12):
            h.tick()
            if h.store.get_job("j-b")["state"] == "done":
                break
        self.assertEqual(h.store.get_job("j-b")["state"], "done")
        for sid in ("B", "T"):
            self.assertEqual(start_events(h, sid)[-1]["est"]["src"], "model", sid)
            self.assertEqual(start_events(h, sid)[-1]["worker"], "w1")

    def test_7_b_exclusive_drain(self) -> None:
        h = self.harness()
        # w1 takes exclusive shards; L runs there until it is let go.
        w1 = h.workers["w1"] = FakeWorker(h.store, "w1", lambda sid, n: ((10**6 if sid == "L" else 1), {}), exclusive=True)
        w1.tick()
        h.submit("j-e", [{"id": "L", "kind": "build", "cmd": [sys.executable, "-c", "pass"],
                          "cores": 1, "mem_gib": 0.1, "expected_s": 30, "profile": "lng"}])
        h.tick()
        self.assertEqual(w1.started, ["L"])
        # Another build than L (its own command): one of L's build key would wait for L instead
        # (`same-key-build`, the jobs share their source).
        h.submit("j-h", [{"id": "E", "kind": "build", "cmd": [sys.executable, "-c", "0"], "cores": 1,
                          "mem_gib": 0.1, "expected_s": 30, "pools": {"exclusive": 1}, "profile": "exc"}])
        summary = h.tick()
        self.assertTrue(summary["workers"]["w1"]["draining"])
        self.assertEqual(h.store.get_job("j-h")["shards"][0]["state"], "ready")
        for unit in w1.units.values():
            unit["left"] = 1
        for _ in range(20):
            h.tick()
            if start_events(h, "E"):
                break
        self.assertEqual(start_events(h, "E")[-1]["est"]["src"], "model")

    def test_7_c_aged_hold_with_backfill(self) -> None:
        h = self.harness(aging_s=0.0)
        filled(h)
        h.submit("j-a", [{"after": [], "id": "H", "kind": "task", "cmd": cmd("h", BIG), "cores": 1, "expected_s": 30}])
        h.submit("j-x", [{"after": [], "id": "S", "kind": "task", "cmd": cmd("s", SHORT), "cores": 1, "expected_s": 30}])
        h.tick()
        tick = tick_events(h)[-1]
        self.assertEqual(tick["aged_hold"], ["j-a", "H"])
        self.assertEqual(h.store.get_job("j-x")["shards"][0]["state"], "running")  # ends before the shadow time
        ev = start_events(h, "S")[-1]
        self.assertEqual((ev["est"]["src"], round(ev["est"]["expected_s"], 3)), ("model", 5.0))


class TestBusy(unittest.TestCase):
    def test_8_waiting_core_hours_are_the_same_under_both_settings(self) -> None:
        got = {}
        for predictor in ("default", "model"):
            with tempfile.TemporaryDirectory() as td:
                h = model_harness(Path(td), predictor, {BIG: {7: 30.0}})
                try:
                    filled(h)
                    h.submit("j-a", [{"after": [], "id": f"A{i}", "kind": "task", "cmd": cmd("a", BIG), "cores": 2,
                                      "expected_s": 240} for i in range(4)])
                    a_history(h, "j-a", 30.0)  # too large for the room under both settings
                    h.tick()
                    tick = tick_events(h)[-1]
                    got[predictor] = (tick["waiting_core_h"], tick["est"]["src"])
                finally:
                    h.close()
        self.assertEqual(got["default"][0], got["model"][0])
        self.assertEqual((got["default"][1], got["model"][1]), ("default", "model"))

if __name__ == "__main__":
    if sys.argv[1:2] == ["--dump-trace"]:  # write main's decisions (run against main's source)
        with tempfile.TemporaryDirectory() as td:
            out = mixed_trace(Path(td))
        Path(sys.argv[2]).write_text(json.dumps(out, indent=1) + "\n")
    elif sys.argv[1:2] == ["--dump-detail"]:  # the estimates of each tick, for the PR's trace diff
        with tempfile.TemporaryDirectory() as td:
            detail: list[Any] = []
            mixed_trace(Path(td), detail)
        Path(sys.argv[2]).write_text("\n".join(json.dumps(d, sort_keys=True) for d in detail) + "\n")
    else:
        unittest.main()
