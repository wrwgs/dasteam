# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The tick's paths that kill, against a recorded golden: memory-pressure eviction (kill and
preempt), cancel, runaway cap kill, and a worker gone stale (lost shards, run again or failed);
and a machine that takes only shards requiring one of its `[machine] only` capabilities.

Each scenario builds a store and worker states, then runs ticks of `Dispatcher.tick` at a fixed
clock and records every store call in order (method, arguments, a digest of the result), every
event, every series line and each tick's summary. The test compares that trace with
`tick_kill_paths_golden.json`, which was recorded from the tick before it was split into phases
(main at 21e8661, the one function; the kill paths' traces are the same from 07a23cb) by

    PYTHONPATH=<checkout of 21e8661>/src python3 tests/test_tick_kill_paths.py --record

run from this checkout, so the test needs no copy of the old code. Record again only for a
deliberate change of what these ticks do, and review the diff. Recorded again with this
checkout's code for the timeouts per machine (#6201): each tick reads the speed table
(`machine_speed`) and the shard rows have the column `attempt_timeout`; with both taken out the
traces were those of 21e8661. And for #5503: each tick reads its jobs with `tick_jobs` instead of
`list_jobs`, the same jobs; nothing else changed. And for #5467: `PredictorSwitch.info` adds
`memory_predictor` to `last_tick["model"]` and the tick summary's `model`. And for
#9536: a run is recorded with its `worker`, `build_inputs` and `outputs_there` (and so the digests of the
history read back); nothing else changed."""

from __future__ import annotations

import hashlib
import json
import os
import random
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from typing import Any, Callable
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

from dasteam.config import QueueConfig, load_config  # noqa: E402
import dasteam.queue.dispatcher as dmod  # noqa: E402
from dasteam.queue.worker import worker_cmd_key, worker_state_key  # noqa: E402
from dasteam.store.db import LocalStore  # noqa: E402
from test_host_waits import WS, _spec  # noqa: E402

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

GOLDEN = Path(__file__).parent / "tick_kill_paths_golden.json"
# Fields of the tick event the trace leaves out: its times (`est` is added back without its own, and without `reread`, tests/test_plan_estimates.py),
# and fields for the log alone that are newer than the record: `mem_waits` (tests/test_mem_waits.py),
# `placed_touched` and `placed_started`, `placed_left`, `ready_missing` and `placed_unknown` (tests/test_tick_phases.py).
UNRECORDED = {"duration_ms", "phase_ms", "phase_cpu_ms", "fn_ms", "est", "mem_waits", "placed_touched", "placed_started",
              "placed_left", "ready_missing", "placed_unknown"}
# Likewise newer than the record and for the log alone (tests/test_life_of_a_job.py): events, and fields of others.
UNRECORDED_EVENTS = {"skipped", "job_end", "result_held", "result_mailed", "room_mailed", "build_usable"}
UNRECORDED_FIELDS = {"start": {"ready_at", "asked_at"}, "wait": {"host", "hosts"}}
T0 = 1_800_000_000.0
JOB = "1220-000000-0001"


def _plain(o: Any) -> Any:
    """`o` as JSON values: dict keys as strings in their order, sets sorted, objects by repr."""
    if isinstance(o, dict):
        return [[k if isinstance(k, str) else repr(k), _plain(v)] for k, v in o.items()]
    if isinstance(o, (list, tuple)):
        return [_plain(v) for v in o]
    if isinstance(o, (set, frozenset)):
        return sorted((_plain(v) for v in o), key=repr)
    if o is None or isinstance(o, (str, int, float, bool)):
        return o
    return repr(o)


class _Trace:
    def __init__(self, root: Path) -> None:
        self.root = str(root)
        self.entries: list[Any] = []

    def enc(self, o: Any) -> str:
        return json.dumps(_plain(o)).replace(self.root, "<root>")

    def add(self, *entry: Any) -> None:
        self.entries.append(list(entry))


class _Recording:
    """The store as the tick sees it: each call recorded (`_Trace`)."""

    def __init__(self, inner: LocalStore, trace: _Trace) -> None:
        self._inner = inner
        self._trace = trace

    def __getattr__(self, name: str) -> Any:
        got = getattr(self._inner, name)
        if not callable(got) or name.startswith("_"):
            return got

        def call(*args: Any, **kwargs: Any) -> Any:
            if name == "set_queue_meta" and "dispatcher_lease" in (*args, *kwargs.values()):
                shown = self._trace.enc([args[:2], "lease"])  # host, boot and pid are the machine's
            else:
                shown = self._trace.enc([args, kwargs])
            result = got(*args, **kwargs)
            digest = hashlib.sha256(self._trace.enc(result).encode()).hexdigest()[:16]
            self._trace.add("store", name, json.loads(shown), digest)
            return result
        return call


def _running(sid: str, tok: str, started_at: float) -> dict[str, Any]:
    return {"shard_id": sid, "state": "running", "attempts": 1, "attempt_host": "remote:w1", "attempt_token": tok,
            "started_at": started_at, "tree": "host"}


def _unit(mem_gib: float = 3.0) -> dict[str, Any]:
    return {"alive": True, "pid": 11, "pgid": 11, "mem_gib": mem_gib, "cpu_s": 30.0, "cpu_used_s": 30.0,
            "ema_cores": 1.0, "meas_cores": 1.0}


def _worker(**extra: Any) -> dict[str, Any]:
    return {"cpu_budget": 8.0, "avail_room_gib": 16.0, "checkouts": {"url": "http://x"}, "containment": "cgroupv2",
            "units": {}, "receipts": {}, **extra}


def _pressure(store: LocalStore, idempotent: bool) -> None:
    store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id=JOB,
                     manifest={"workspace": WS, "shards": [{**_spec("a"), "idempotent": idempotent}]})
    store.update_job_state(job_id=JOB, state="running", started_at=T0 - 60.0,
                           shards=[_running("a", "tok1", T0 - 60.0)])
    store.set_queue_meta("q", worker_state_key("w1"), _worker(
        units={"tok1": _unit(9.0)}, pressure_reason="host_floor", pressure_detail="worker w1 host floor",
        mem_headroom_gib=0.5))


def _scenario_pressure_kill(store: LocalStore) -> None:
    _pressure(store, idempotent=False)


def _scenario_pressure_preempt(store: LocalStore) -> None:
    _pressure(store, idempotent=True)


def _scenario_cancel(store: LocalStore) -> None:
    store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id=JOB,
                     manifest={"workspace": WS, "shards": [_spec("a"), _spec("b")]})
    store.update_job_state(job_id=JOB, state="running", started_at=T0 - 60.0,
                           shards=[_running("a", "tok1", T0 - 60.0)])
    store.set_queue_meta("q", worker_state_key("w1"), _worker(units={"tok1": _unit()}))
    store.request_cancel(JOB, by="alice")


def _scenario_cap_kill(store: LocalStore) -> None:
    store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id=JOB,
                     manifest={"workspace": WS, "shards": [_spec("a"), _spec("b", after=["a"])]})
    store.update_job_state(job_id=JOB, state="running", started_at=T0 - 60.0,
                           shards=[_running("a", "tok1", T0 - 60.0)])
    receipt = {"exit_code": 137, "cap_killed": True, "peak_gib": 9.5, "wall_s": 50.0, "cpu_s": 40.0}
    store.set_queue_meta("q", worker_state_key("w1"), _worker(receipts={"tok1": receipt}))


def _scenario_worker_stale(store: LocalStore) -> None:
    store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id=JOB,
                     manifest={"workspace": WS, "shards": [{**_spec("a"), "idempotent": True}, _spec("b")]})
    store.update_job_state(job_id=JOB, state="running", started_at=T0 - 300.0,
                           shards=[_running("a", "tok1", T0 - 300.0), _running("b", "tok2", T0 - 300.0)])
    store.set_queue_meta("q", worker_state_key("w1"), _worker(units={"tok1": _unit(), "tok2": _unit()}))
    store.set_queue_meta("q", worker_cmd_key("w1"), {"t": T0 - 100.0, "run": {}, "kill": []})


def _scenario_machine_only(store: LocalStore) -> None:
    """Not a kill path: the plan's `[machine] only` (ported onto the split's `_pick_worker`): a
    ready shard that requires nothing finds no memory on w0, and w1, which has room, takes only
    torch shards: its wait is w0's memory, the block of the host that may take it (#6298)."""
    source = {"project": "ws", "commit": "0" * 40, "tree": "1" * 40, "root": WS, "writes": {"a": []}}
    store.submit_job(queue_name="q", who="alice", team="default", prio="medium", job_id=JOB,
                     manifest={"workspace": WS, "source": source, "shards": [_spec("a")]})
    store.set_queue_meta("q", worker_state_key("w0"), _worker(avail_room_gib=0.5))
    store.set_queue_meta("q", worker_state_key("w1"), _worker(only=["torch"]))


# Each scenario: its setup (at T0 - 100 s, so a worker state written then is stale at T0 only for
# `worker_stale`, whose setup comes earlier) and its number of ticks, 5 s apart from T0.
SCENARIOS: dict[str, tuple[Callable[[LocalStore], None], float, int]] = {
    "pressure_kill": (_scenario_pressure_kill, T0 - 1.0, 2),
    "pressure_preempt": (_scenario_pressure_preempt, T0 - 1.0, 2),
    "cancel": (_scenario_cancel, T0 - 1.0, 2),
    "cap_kill": (_scenario_cap_kill, T0 - 1.0, 2),
    "worker_stale": (_scenario_worker_stale, T0 - 100.0, 3),
    "machine_only": (_scenario_machine_only, T0 - 1.0, 2),
}


def run_scenario(name: str) -> list[Any]:
    setup, setup_t, ticks = SCENARIOS[name]
    clock = [setup_t]
    rng = random.Random(0)
    with tempfile.TemporaryDirectory() as td, \
            mock.patch.object(time, "time", lambda: clock[0]), \
            mock.patch.object(uuid, "uuid4", lambda: uuid.UUID(int=rng.getrandbits(128), version=4)), \
            mock.patch.object(dmod, "host_name", lambda: "dispatcher-host"), \
            mock.patch.dict(os.environ, {"DASTEAM_TZ": ""}):
        root = Path(td)
        (root / "home").mkdir()
        # The day admission control counts its refusals in starts at midnight of this zone, not the host's.
        (root / "home" / "config.toml").write_text('timezone = "UTC"\n')
        cfg = load_config(home=root / "home", allow_unsafe_fs=True)
        cfg.queues["q"] = QueueConfig(name="q", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        store = LocalStore(cfg)
        try:
            setup(store)
            trace = _Trace(root)
            disp = dmod.Dispatcher(_Recording(store, trace), cfg, queue_name="q")
            disp._sync_worker_events = lambda workers: None  # no worker daemon to reach
            real_event, real_series = disp.events.event, disp.series_log.run

            def event(ev: str, t: float, **fields: Any) -> None:
                if ev in UNRECORDED_EVENTS:
                    return real_event(ev, t, **fields)
                left_out = UNRECORDED if ev == "tick" else UNRECORDED_FIELDS.get(ev, ())
                shown = {k: v for k, v in fields.items() if k not in left_out}
                if ev == "tick":  # the estimates' statistics hold their time in ms
                    shown["est"] = {k: v for k, v in fields["est"].items() if k not in ("ms", "reread")}
                trace.add("event", ev, t, json.loads(trace.enc(shown)))
                real_event(ev, t, **fields)

            def series(t: float, **fields: Any) -> Any:
                trace.add("series", t, json.loads(trace.enc(fields)))
                return real_series(t, **fields)

            disp.events.event = event  # type: ignore[method-assign]
            disp.series_log.run = series  # type: ignore[method-assign]
            out: list[Any] = []
            for k in range(ticks):
                clock[0] = T0 + 5.0 * k
                trace.entries = []
                summary = disp.tick()
                trace.add("summary", json.loads(trace.enc(summary)))
                out.append(trace.entries)
            return out
        finally:
            store.close()


class TestTickKillPaths(unittest.TestCase):
    def test_each_kill_path_does_what_the_recorded_tick_did(self) -> None:
        golden = json.loads(GOLDEN.read_text())
        self.assertEqual(sorted(golden), sorted(SCENARIOS))
        for name in SCENARIOS:
            with self.subTest(name):
                got = run_scenario(name)
                want = golden[name]
                self.assertEqual(len(got), len(want))
                for k, (g, w) in enumerate(zip(got, want)):
                    for i, (ge, we) in enumerate(zip(g, w)):
                        self.assertEqual(ge, we, f"{name}: tick {k}, entry {i}")
                    self.assertEqual(len(g), len(w), f"{name}: tick {k}")

    def test_the_scenarios_reach_their_paths(self) -> None:
        golden = json.loads(GOLDEN.read_text())

        def events(name: str) -> list[tuple[str, Any]]:
            return [(e[1], dict(e[3]).get("reason")) for tick in golden[name] for e in tick if e[0] == "event"]

        self.assertIn(("kill", "host_floor"), events("pressure_kill"))
        self.assertIn(("preempt", "host_floor"), events("pressure_preempt"))
        self.assertIn(("cancel", None), events("cancel"))
        self.assertIn(("kill", "cap"), events("cap_kill"))
        self.assertIn(("lost", "worker_stale"), events("worker_stale"))
        waits = [dict(e[3]).get("new") for tick in golden["machine_only"] for e in tick if e[:2] == ["event", "wait"]]
        self.assertIn("mem", waits)


if __name__ == "__main__":
    if sys.argv[1:] == ["--record"]:
        GOLDEN.write_text(json.dumps({name: run_scenario(name) for name in SCENARIOS}, indent=1) + "\n")
        print(f"recorded {GOLDEN}")
    else:
        unittest.main()
