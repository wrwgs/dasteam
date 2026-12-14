"""Instances `B@H` of per_host builds through the dispatcher's real ticks: admission counts a
waiting instance with its own spec (`shard_specs`), and a job whose instances are pending,
running, requeued, done, failed and cancelled on host-tree workers runs to done, tick after tick,
with every dispatcher entry point that takes shard ids meeting an instance id."""

from __future__ import annotations

import functools
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import dispatcher as dispatcher_mod
from dasteam.queue.checks import result_hints
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import History, shard_specs, waiting_core_s
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore

QUEUE = "default"
JOB = "j-inst"
BUILDS = ("B1", "B2")


def _metrics() -> HostMetrics:
    return HostMetrics(
        cores_total=16, cores_effective=16.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=38.0,
    )


def _is_instance(sid: Any) -> bool:
    return isinstance(sid, str) and sid.rsplit("@", 1)[0] in BUILDS and "@" in sid


# ------------------------------------------------------------------
# Admission: a waiting instance counts with its own spec
# ------------------------------------------------------------------

def _spec(sid: str, *, kind: str = "task", after: list[str] | None = None, cores: int = 2,
          per_host: bool = False) -> dict:
    return {"id": sid, "kind": kind, "cmd": ["run", sid], "cwd": "/w", "cores": cores, "expected_s": 60.0,
            "mem_gib": 1.0, "writes": [], "pools": {}, "after": after or [], "per_host": per_host,
            "host_tree": True, "key_exact": f"cmd:{sid}", "key_family": f"fam:{sid}"}


class TestInstanceAdmission(unittest.TestCase):
    def job(self) -> dict:
        """B1 -> B2 -> T, with B1's instance on mac2 running and B2's waiting for it there."""
        specs = [_spec("B1", kind="build", per_host=True), _spec("B2", kind="build", per_host=True, after=["B1"], cores=3),
                 _spec("T", after=["B2"])]
        rows = [{"shard_id": "B1", "state": "running"}, {"shard_id": "B2", "state": "pending"},
                {"shard_id": "T", "state": "pending"},
                {"shard_id": "B1@mac2", "state": "running", "instance_of": "B1"},
                {"shard_id": "B2@mac2", "state": "pending", "instance_of": "B2"}]
        return {"id": "j1", "state": "running", "prio": "medium", "who": "alice", "team": "default",
                "created_at": 100.0, "manifest": {"workspace": "/w", "shards": specs}, "shards": rows}

    def test_waiting_core_s_counts_a_pending_instance_with_its_spec(self) -> None:
        job = self.job()
        history = History()
        specs = shard_specs(job)
        self.assertEqual(specs["B2@mac2"]["key_exact"], "cmd:B2 @host")
        expect = sum(e * c for e, c in (history.shard_estimate(specs[s]) for s in ("B2", "T", "B2@mac2")))
        self.assertEqual(expect, 60.0 * 3 + 60.0 * 2 + 60.0 * 3)
        self.assertEqual(waiting_core_s([job], history), expect)
        self.assertEqual(waiting_core_s([job], history, {("j1", "B2@mac2")}), expect - 180.0)

    def test_admission_with_an_instance_pending_and_one_running(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=td)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name=QUEUE, containment=PosixPgidBackend())
            try:
                rec = disp._admission([self.job()], History(), set(), 200.0)
            finally:
                disp._release_lock()
                store.close()
        self.assertEqual(rec["waiting_core_h"], round(480.0 / 3600.0, 2))

    def test_result_hints_read_an_instance_with_its_build_spec(self) -> None:
        """An instance of a build that declares `long` and uses its cores gets no hint."""
        job = self.job()
        job["manifest"]["shards"][0]["long"] = "full rebuild"
        job["state"] = "done"
        job["shards"] = [{"shard_id": s, "state": "done", "wall_s": 900.0, "cpu_s": 1800.0}
                         for s in ("B1", "B1@mac2")]
        job["shards"][1]["instance_of"] = "B1"
        self.assertEqual(result_hints(job, long_step_s=600.0), [])


# ------------------------------------------------------------------
# Real ticks over a job with instances on host-tree workers
# ------------------------------------------------------------------

class FakeTreeWorker:
    """A remote worker with host trees, driven by a script: for each shard id, one entry per
    attempt, `(ticks, receipt)`: the attempt runs (an alive unit) for `ticks` of the worker's
    ticks after the one that started it, then ends with `receipt` (None: runs until killed). It
    reads the dispatcher's command and publishes its state as `queue worker` does."""

    def __init__(self, store: LocalStore, name: str, script: dict[str, list[tuple[int, dict | None]]]) -> None:
        self.store, self.name, self.script = store, name, script
        self.units: dict[str, dict[str, Any]] = {}  # token -> {shard, left, receipt}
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
            ticks, receipt = self.script[sid][n]
            self.units[tok] = {"shard": sid, "left": ticks, "receipt": receipt}
            self.started.append(sid)
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), {
            "name": self.name, "t": time.time(), "seen_cmd_t": float(cmd.get("t") or 0.0), "accepts": ["task"],
            "containment": "fake", "cpu_budget": 8.0, "mem_avail_gib": 20.0, "avail_room_gib": 20.0,
            "backpressure": None, "max_starts_per_tick": 4,
            "units": {tok: {"alive": True, "mem_gib": 0.1, "cpu_s": 0.5, "ema_cores": 1.0} for tok in self.units},
            "receipts": dict(self.receipts), "host_trees": f"/trees/{self.name}", "trees": {JOB: "snap-1"},
        })


# The dispatcher's entry points that take shard ids (directly, in a row, a candidate or a key),
# each with what names the shard in a call: every one must meet an instance id.
ENTRY_POINTS: dict[str, Callable[[tuple, dict, Any], list[Any]]] = {
    "Dispatcher._instance_upkeep": lambda a, k, r: list(r),  # the instances to cancel
    "Dispatcher._instance_ended": lambda a, k, r: [a[2]["shard_id"]],
    "Dispatcher._requeue_state": lambda a, k, r: [a[3]],
    "Dispatcher._dispatch_remote_shard": lambda a, k, r: [a[2].shard_id],
    "Dispatcher._build_shard_env": lambda a, k, r: [a[2].shard_id],
    "Dispatcher._attempt_paths": lambda a, k, r: [a[2]],
    "Dispatcher._log_series": lambda a, k, r: [a[3]["shard_id"]],
    "Dispatcher._standards": lambda a, k, r: [a[2]["id"]],
    "Dispatcher._admission": lambda a, k, r: [sid for _, sid in a[3]],  # started this tick
    "waiting_core_s": lambda a, k, r: [sid for _, sid in (a[2] if len(a) > 2 else k.get("started", ()))],
    "plan": lambda a, k, r: [c.shard_id for c in r.starts],
    "advance_dag": lambda a, k, r: [u["shard_id"] for u in r],
    "shard_specs": lambda a, k, r: list(r),
    "instance_host": lambda a, k, r: [a[0]],
    "instance_id": lambda a, k, r: [r],
}
# An instance runs only on its own host, never on the dispatcher's.
NEVER_INSTANCE = {"Dispatcher._spawn_shard": lambda a, k, r: [a[2].shard_id]}


class TestInstanceTicks(unittest.TestCase):
    """Builds B1 -> B2 (per_host, idempotent) and task T after B2, with two host-tree workers:
    on mac2 B1's instance is preempted once (requeued), then done, and B2's fails, so T runs on
    the home build; on mac3 B1's instance runs until it is of no use (T started at home) and is
    cancelled with B2's pending one."""

    BUILD = ("import os, time\n"
             "while not os.path.exists(os.environ['FLAG']): time.sleep(0.02)\n")

    def scenario(self, root: Path) -> tuple[list[Any], dict[str, list[Any]], dict, dict[str, FakeTreeWorker]]:
        ws = root / "ws"
        ws.mkdir()
        flag = root / "flag"
        cfg = load_config(home=root / "home")
        cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8)
        store = LocalStore(cfg)
        disp = Dispatcher(store, cfg, queue_name=QUEUE, containment=PosixPgidBackend())
        oom = {"exit_code": 137, "oom_killed": True, "unit_oom": False, "peak_gib": 0.5}
        workers = {
            "mac2": FakeTreeWorker(store, "mac2", {"B1@mac2": [(1, oom), (1, {})], "B2@mac2": [(1, {"exit_code": 2})]}),
            "mac3": FakeTreeWorker(store, "mac3", {"B1@mac3": [(0, None)]}),
        }
        calls: dict[str, list[Any]] = {name: [] for name in [*ENTRY_POINTS, *NEVER_INSTANCE]}
        patches = []
        for name, ids in {**ENTRY_POINTS, **NEVER_INSTANCE}.items():
            owner, attr = (Dispatcher, name.split(".", 1)[1]) if name.startswith("Dispatcher.") else (dispatcher_mod, name)
            raw = owner.__dict__[attr] if owner is Dispatcher else getattr(owner, attr)
            is_static = isinstance(raw, staticmethod)
            fn = raw.__func__ if is_static else raw

            def spy(*a: Any, _fn: Callable = fn, _name: str = name, _ids: Callable = ids, _static: bool = is_static,
                    **k: Any) -> Any:
                r = _fn(*a, **k)
                calls[_name].extend(_ids((None, *a) if _static else a, k, r))  # a method's argument positions
                return r

            spy = functools.wraps(fn)(spy)
            patches.append(mock.patch.object(owner, attr, staticmethod(spy) if is_static else spy))
        trace: list[Any] = []

        def local_settled() -> bool:
            """Every local running shard has ended (its receipt is written), but the home B1
            before the flag: the next tick then sees the same thing on every run."""
            job = store.get_job(JOB)
            for sh in job["shards"]:
                if sh["state"] != "running" or str(sh.get("attempt_host") or "").startswith(REMOTE_HOST_PREFIX):
                    continue
                if sh["shard_id"] == "B1" and not flag.exists():
                    continue
                if not disp._attempt_paths(JOB, sh["shard_id"], int(sh["attempts"]))[2].is_file():
                    return False
            return True

        def round_() -> dict:
            deadline = time.time() + 30.0
            while not local_settled():
                self.assertLess(time.time(), deadline, "a local shard did not end")
                time.sleep(0.02)
            disp.tick()
            for w in workers.values():
                w.tick()
            job = store.get_job(JOB)
            cmds = {w: sorted(r["shard_id"] for r in ((store.get_queue_meta(QUEUE, worker_cmd_key(w)) or {}).get("run") or {}).values())
                    for w in workers}
            trace.append((job["state"], sorted((s["shard_id"], s["state"]) for s in job["shards"]), cmds))
            return job

        def row(job: dict, sid: str) -> dict:
            return next(s for s in job["shards"] if s["shard_id"] == sid)

        try:
            with mock.patch.object(disp.sampler, "sample", return_value=_metrics()):
                for p in patches:
                    p.start()
                try:
                    for w in workers.values():
                        w.tick()  # online, with host trees, before the job
                    raw = {"workspace": str(ws), "env": {"FLAG": str(flag)}, "shards": [
                        {"id": "B1", "kind": "build", "per_host": True, "idempotent": True, "outputs": ["out1"],
                         "cmd": [sys.executable, "-c", self.BUILD], "cores": 1, "mem_gib": 0.5, "expected_s": 30},
                        {"id": "B2", "kind": "build", "per_host": True, "idempotent": True, "outputs": ["out2"],
                         "after": ["B1"], "cmd": [sys.executable, "-c", "pass"], "cores": 1, "mem_gib": 0.5,
                         "expected_s": 30},
                        {"id": "T", "kind": "task", "after": ["B2"], "cmd": [sys.executable, "-c", "pass"],
                         "cores": 1, "mem_gib": 0.5, "expected_s": 30},
                    ]}
                    manifest, _ = validate_manifest(raw, base_dir=ws, queue_cfg=cfg.queue_config(QUEUE))
                    store.submit_job(job_id=JOB, queue_name=QUEUE, who="alice", team="default", prio="medium",
                                     label="instances", manifest=manifest)
                    for _ in range(40):
                        job = round_()
                        if row(job, "B2@mac2")["state"] == "failed":
                            break
                    self.assertEqual(row(job, "B1")["state"], "running")  # the home build waits for the flag
                    flag.write_text("go")
                    for _ in range(40):
                        job = round_()
                        if job["state"] in ("done", "failed", "cancelled"):
                            break
                    round_()  # the job ended: nothing more happens
                finally:
                    for p in reversed(patches):
                        p.stop()
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
        finally:
            disp._release_lock()
            store.close()
        return trace, calls, {"job": job, "events": events}, workers

    def test_a_job_with_instances_runs_to_done_through_real_ticks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            trace, calls, out, workers = self.scenario(Path(os.path.realpath(td)))
        job, events = out["job"], out["events"]
        rows = {s["shard_id"]: s for s in job["shards"]}
        self.assertEqual(job["state"], "done")
        self.assertEqual({s: rows[s]["state"] for s in ("B1", "B2", "T")}, {"B1": "done", "B2": "done", "T": "done"})
        # The failed instance moved T home; mac3's instances were cancelled once T had started.
        self.assertEqual((rows["T"]["tree"], rows["T"]["attempt_host"].startswith(REMOTE_HOST_PREFIX)), ("home", False))
        self.assertEqual({s: rows[s]["state"] for s in rows if "@" in s},
                         {"B1@mac2": "done", "B2@mac2": "failed", "B1@mac3": "cancelled", "B2@mac3": "cancelled"})
        self.assertEqual(rows["B1@mac2"]["attempts"], 2)  # preempted once, requeued
        self.assertEqual(workers["mac2"].started, ["B1@mac2", "B1@mac2", "B2@mac2"])
        self.assertEqual((workers["mac3"].started, workers["mac3"].killed), (["B1@mac3"], ["B1@mac3"]))
        self.assertEqual([(e["shard"], e["worker"], e["exit"]) for e in events if e["ev"] == "instance_failed"],
                         [("B2@mac2", "mac2", 2)])
        # The states the brief names were all met by instances across ticks: B2@mac2 waited
        # (pending) while B1@mac2 ran, in the same tick.
        seen = {(sid, st) for _, states, _ in trace for sid, st in states if "@" in sid}
        for st in ("pending", "ready", "running", "done", "failed", "cancelled"):
            self.assertIn(st, {s for _, s in seen}, st)
        self.assertTrue(any(("B1@mac2", "running") in states and ("B2@mac2", "pending") in states
                            for _, states, _ in trace))
        for name, ids in calls.items():
            if name in NEVER_INSTANCE:
                self.assertFalse([i for i in ids if _is_instance(i)], name)
            else:
                self.assertTrue([i for i in ids if _is_instance(i)], f"{name} never met an instance id")

    def test_the_ticks_are_deterministic(self) -> None:
        runs = []
        for _ in range(2):
            with tempfile.TemporaryDirectory() as td:
                trace, _, _, workers = self.scenario(Path(os.path.realpath(td)))
            runs.append((trace, {w: (fw.started, fw.killed) for w, fw in workers.items()}))
        self.assertEqual(runs[0], runs[1])


if __name__ == "__main__":
    unittest.main()
