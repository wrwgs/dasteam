# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Machine names across time (`dasteam.machine_names`): the dated rename table in the store, its
readers (run records from the logs, the outcome log's scores, the trainer's log, the run-data
file's stamp, the worker label shown), `dasteam rename-machine` and `dasteam forget-machine`.

The swap these tests rehearse is the owner's: `allegro -> alo-dev2` (the dev2 VM), `moderato ->
mto-dev5` (the moderato VM), then `allegro-native -> allegro` (the Mac): the name `allegro`
passes from one machine to another, so only the time tells which machine a logged `allegro` is.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.machine_names import LOCAL, MachineNames, Rename, display_names, read_names
from dasteam.platform import singleton
from dasteam.queue import cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.eventlog import QueueEventLog, QueueSeriesLog
from dasteam.queue.model_weights import Dims, ModelWeights, write_weights
from dasteam.queue.outcomes import score_line
from dasteam.queue.cache_prune import ALERT_KIND
from dasteam.queue.predictor import weights_path
from dasteam.queue.rundata import log_files, records_from_logs
from dasteam.queue.runstore import RunStoreReader, RunStoreWriter, rebuild_owed, runs_path
from dasteam.queue.train_status import read_status, recover_from_train_log, status_path
from dasteam.queue.worker import WORKER_STALE_S, worker_state_key
from dasteam.rename_machine import forget_machine, rename_machine, report_lines
from dasteam.store import machines as store_machines
from dasteam.store.db import LocalStore
from dasteam.tui import snapshot
from dasteam.tui.snapshot import _shard_worker
from dasteam.util import EX_USAGE, Conflict, UnknownMethod, UsageError, now_ts
from test_job_placement import QUEUE
from test_requires import _SubmitCase

T1, T2, T3 = 1_000_000.0, 1_000_100.0, 1_000_200.0  # the three renames of the swap, in order
SWAP = MachineNames((Rename("allegro", "alo-dev2", T1), Rename("moderato", "mto-dev5", T2),
                     Rename("allegro-native", "allegro", T3)), {"default": "alo-dev2"})


def series_line(t: float, shard: str, started: float, worker: str | None) -> dict:
    return {"t": t, "job": "j", "shard": shard, "attempt": 1, "worker": worker, "who": "A",
            "key_exact": f"proj|tool {shard}", "key_family": "proj|tool", "kind": "task", "cores": 1,
            "wall_s": round(t - started, 3), "exit": 0, "peak_gib": 1.0, "mean_gib": 0.5, "started_at": started,
            "state": "done", "tokens": ["make", shard],
            "series": {"interval_s": 1.0, "mem_gib": [0.5, 1.0], "cpu_cores": [1.0, 0.5]}}


class TestMachineAt(unittest.TestCase):
    """The table applied forward in time, one rename at a time (the inventory's test cases)."""

    def test_the_swap(self) -> None:
        self.assertEqual(SWAP.machine_at("allegro", T1 - 5), "alo-dev2")  # the VM before the swap
        self.assertEqual(SWAP.machine_at("allegro-native", T1 - 5), "allegro")  # the Mac: never the VM
        self.assertEqual(SWAP.machine_at("allegro-native", T3 - 5), "allegro")
        self.assertEqual(SWAP.machine_at("allegro", T3 + 5), "allegro")  # the Mac after the swap
        self.assertEqual(SWAP.machine_at("moderato", T2 - 5), "mto-dev5")
        self.assertEqual(SWAP.machine_at("moderato", T2 + 5), "moderato")  # the native Mac 2, later
        self.assertEqual(SWAP.machine_at("adagio", T1 - 5), "adagio")
        self.assertEqual(SWAP.machine_at("allegro", T1), "allegro")  # a rename applies to records older than it

    def test_a_rename_and_its_inverse_cancel(self) -> None:
        names = MachineNames((Rename("allegro", "alo-dev2", T1), Rename("alo-dev2", "allegro", T2)))
        self.assertEqual(names.machine_at("allegro", T1 - 5), "allegro")
        self.assertEqual(names.machine_at("alo-dev2", T1 + 5), "allegro")

    def test_the_record_round_trips_in_the_order_of_time(self) -> None:
        rec = SWAP.to_record()
        rec["renames"].reverse()
        self.assertEqual(MachineNames.from_record(rec), SWAP)
        self.assertEqual(MachineNames.from_record({}), MachineNames())
        self.assertEqual(MachineNames.from_record(None).newest_at(), 0.0)

    def test_a_run_without_a_worker_is_the_coordinators_never_the_readers(self) -> None:
        self.assertEqual(SWAP.run_machine("default", None, T1 - 5), "alo-dev2")
        self.assertEqual(SWAP.run_machine("other", None, T1 - 5), LOCAL)
        self.assertEqual(SWAP.run_machine("default", "allegro", T1 - 5), "alo-dev2")


class TestReaders(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.logs = self.root / "logs"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def write_logs(self, runs: list[tuple[str, float, str | None]]) -> None:
        events = QueueEventLog(self.logs, "default")
        series = QueueSeriesLog(self.logs, "default")
        for shard, start, worker in runs:
            fields = {"worker": worker} if worker else {}
            events.event("start", start, job="j", shard=shard, attempt=1, tokens=["make", shard], **fields)
            events.event("end", start + 5, job="j", shard=shard, attempt=1, **fields)
            series.run(start + 5, **{k: v for k, v in series_line(start + 5, shard, start, worker).items() if k != "t"})

    def files(self) -> tuple[list[Path], list[Path]]:
        archive = self.logs / "archive"
        return (log_files(self.logs / "queue-default.jsonl", archive),
                log_files(self.logs / "queue-default-series.jsonl", archive))

    def test_a_log_spanning_the_swap_gives_each_run_its_machine(self) -> None:
        # runs before T1 named allegro are the VM's (alo-dev2's row), after T3 the Mac's (allegro's)
        self.write_logs([("vm", T1 - 50, "allegro"), ("mac", T1 - 40, "allegro-native"),
                         ("vm2", T2 - 50, "moderato"), ("mac2", T3 + 50, "allegro"), ("old", T1 - 60, None)])
        machines = {r.key_exact.split()[-1]: r.machine for r in records_from_logs(*self.files(), SWAP, "default")}
        self.assertEqual(machines, {"vm": "alo-dev2", "mac": "allegro", "vm2": "mto-dev5", "mac2": "allegro",
                                    "old": "alo-dev2"})

    def test_a_reader_configured_as_another_machine_gives_a_worker_less_run_to_the_coordinator(self) -> None:
        # `queue run-data rebuild` on a host whose [machine] name is `mac`: the dispatcher's own
        # runs of old (no worker) ran on the coordinator, which the store records
        home = self.root / "home"
        home.mkdir()
        (home / "config.toml").write_text('[machine]\nname = "mac"\n')
        cfg = load_config(home=home, allow_unsafe_fs=True)
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        store.record_coordinator(queue_name="default", machine="alo-dev2")
        logs = cfg.logs_dir
        self.logs = logs
        self.write_logs([("old", T1 - 60, None), ("w", T1 - 50, "adagio")])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(queue_cli.run_cli(["--home", str(home), "run-data", "rebuild"]), 0)
        with RunStoreReader(runs_path(home, "default")) as r:
            self.assertEqual(sorted(x.machine for x in r), ["adagio", "alo-dev2"])

    def test_the_outcome_log_and_the_trainers_log_are_read_through_the_renames(self) -> None:
        line = {"t": T1 - 5, "machine": "allegro", "state": "done", "actual": [0, 1.0, 1.0, 10.0],
                "model": [0, 0, 1, 2, 10, 20, 1, 2], "default": [0, 0, 1, 2, 10, 20, 1, 2]}
        self.assertEqual(score_line(line, SWAP)[1], "alo-dev2")
        self.assertEqual(score_line({**line, "t": T3 + 5}, SWAP)[1], "allegro")
        self.logs.mkdir()
        (self.logs / "queue-default-train.jsonl").write_text(
            json.dumps({"t": T1 - 100, "phase": "init", "event": "start"}) + "\n"
            + json.dumps({"t": T1 - 10, "phase": "init", "event": "end", "steps": 5,
                          "used": {"allegro": 3, "allegro-native": 2}, "excluded": {"moderato": 4}}) + "\n")
        st = recover_from_train_log(self.logs, "default", 5, SWAP)
        self.assertEqual((st.by_machine, st.excluded), ({"alo-dev2": 3, "allegro": 2}, {"mto-dev5": 4}))


class TestRunDataStamp(unittest.TestCase):
    """The trainer refuses a run-data file made before the newest rename (Q2)."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_a_file_made_before_the_rename_is_owed_a_rebuild(self) -> None:
        path = runs_path(self.home, "default")
        RunStoreWriter(path).close()  # made before any rename
        self.assertIsNone(rebuild_owed(path, 0.0))
        self.assertIn("run-data rebuild", rebuild_owed(path, T1))
        self.store.record_coordinator(queue_name="default", machine="allegro")
        self.store.rename_machine(old="allegro", new="alo-dev2", at=T1)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(queue_cli.run_cli(["--home", str(self.home), "train-serve"]), 1)
        self.assertIn("train-serve refused", err.getvalue())
        with contextlib.redirect_stdout(io.StringIO()):  # the rebuild stamps the newest rename
            self.assertEqual(queue_cli.run_cli(["--home", str(self.home), "run-data", "rebuild"]), 0)
        with RunStoreReader(path) as r:
            self.assertEqual(r.names_at(), T1)
        self.assertIsNone(rebuild_owed(path, T1))

    def test_a_new_file_carries_the_newest_rename(self) -> None:
        path = runs_path(self.home, "default")
        RunStoreWriter(path, names_at=T2).close()
        RunStoreWriter(path, names_at=T3).close()  # an existing file keeps its own
        with RunStoreReader(path) as r:
            self.assertEqual(r.names_at(), T2)
        self.assertIsNone(rebuild_owed(path, T2))
        self.assertIsNotNone(rebuild_owed(path, T3))


class TestDispatcher(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def dispatcher(self, name: str) -> Dispatcher:
        self.home.mkdir(exist_ok=True)
        (self.home / "config.toml").write_text(f'[machine]\nname = "{name}"\n')
        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        store = LocalStore(cfg)
        self.addCleanup(store.close)
        d = Dispatcher(store, cfg, queue_name="default")
        d._open_run_store()
        if d.run_store is not None:
            self.addCleanup(d.run_store.close)
        return d

    def test_the_first_dispatcher_records_its_machine_as_the_coordinator(self) -> None:
        d = self.dispatcher("allegro")
        self.assertEqual(d.store.machine_names()["coordinators"], {"default": "allegro"})
        self.assertEqual(d.estimator.neighbours.machine(None, T1), "allegro")
        d.run_store.close()
        d2 = self.dispatcher("adagio")  # a later dispatcher elsewhere does not rewrite history
        self.assertEqual(d2.store.machine_names()["coordinators"], {"default": "allegro"})
        self.assertEqual(d2.estimator.neighbours.machine(None, T1), "allegro")

    def test_a_file_made_before_the_newest_rename_is_not_appended_to(self) -> None:
        # the file holds the names from before the rename: the dispatcher says what the trainer
        # says (`rebuild_owed`) and its runs go to the logs only, until `queue run-data rebuild`
        self.home.mkdir()
        path = runs_path(self.home, "default")
        RunStoreWriter(path).close()  # stamp 0: made before the rename
        store = LocalStore(load_config(home=self.home, allow_unsafe_fs=True))
        store.record_coordinator(queue_name="default", machine="allegro")
        store.rename_machine(old="allegro", new="alo-dev2", at=T1)
        store.close()
        before = path.read_bytes()
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            d = self.dispatcher("alo-dev2")
        self.assertIsNone(d.run_store)
        self.assertIn(f"queue: run-data file not written: {rebuild_owed(path, T1)}", err.getvalue())
        d._store_run(series_line(T1 + 10, "s", T1 + 5, "adagio"))
        self.assertEqual(path.read_bytes(), before)


class TestStore(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def worker(self, name: str, *, age_s: float = 600.0, queue: str = "default") -> None:
        for suffix in ("state", "cmd", "receipt"):
            self.store.set_queue_meta(queue_name=queue, key=f"worker:{name}:{suffix}", value={"name": name})
        conn = self.store._connect()
        try:
            conn.execute("UPDATE queue_meta SET updated_at = updated_at - ? WHERE key LIKE ?", (age_s, f"worker:{name}:%"))
        finally:
            conn.close()

    def keys(self) -> list[str]:
        return [r["key"] for r in self.store.list_queue_meta(queue_name="default", prefix="worker:")]

    def test_the_rpc_serves_the_record(self) -> None:
        self.assertTrue({"machine_names", "record_coordinator"} <= ALLOWED_RPC_METHODS)
        self.assertEqual(store_machines.WORKER_ONLINE_S, WORKER_STALE_S)

    def test_rename_deletes_the_old_workers_keys_and_renames_the_coordinator(self) -> None:
        self.worker("allegro")
        self.worker("adagio")
        self.store.record_coordinator(queue_name="default", machine="allegro")
        res = self.store.rename_machine(old="allegro", new="alo-dev2", at=T1)
        self.assertEqual(res["coordinator_of"], ["default"])
        self.assertEqual(self.keys(), ["worker:adagio:cmd", "worker:adagio:receipt", "worker:adagio:state"])
        names = MachineNames.from_record(self.store.machine_names())
        self.assertEqual(names, MachineNames((Rename("allegro", "alo-dev2", T1),), {"default": "alo-dev2"}))
        self.store.record_coordinator(queue_name="default", machine="other")  # the first writer's stays
        self.assertEqual(self.store.machine_names()["coordinators"], {"default": "alo-dev2"})

    def cache_alert(self, worker: str) -> str:
        key = f"{ALERT_KIND}:{worker}:/caches/lake"  # the worker's dedup key (`Worker._prune_caches`)
        self.store.create_alert(kind=ALERT_KIND, dedup_key=key, detail=f"over its cap on {worker}")
        return key

    def open_cache_alerts(self) -> list[str]:
        return sorted(a["dedup_key"] for a in self.store.list_alerts(open_only=True) if a["kind"] == ALERT_KIND)

    def test_rename_resolves_the_old_workers_cache_alerts(self) -> None:
        for w in ("allegro", "moderato", "allegro-native"):
            self.worker(w)
        vm, mac, other = self.cache_alert("allegro"), self.cache_alert("allegro-native"), self.cache_alert("adagio")
        res = self.store.rename_machine(old="allegro", new="alo-dev2", at=T1)
        self.assertEqual(res["alerts_resolved"], [vm])  # the VM's; not the Mac's, whose name extends OLD
        self.assertEqual(self.open_cache_alerts(), [other, mac])
        self.store.rename_machine(old="moderato", new="mto-dev5", at=T2)
        self.assertEqual(self.store.rename_machine(old="allegro-native", new="allegro", at=T3)["alerts_resolved"], [mac])
        # the Mac, now named allegro, has no open alert to read as its own; another worker's is untouched
        self.assertEqual(self.open_cache_alerts(), [other])
        # the inverse does not reopen them: resolved is resolved
        self.store.rename_machine(old="allegro", new="allegro-native", at=T3 + 1)
        self.store.rename_machine(old="alo-dev2", new="allegro", at=T3 + 2)
        self.assertEqual(self.open_cache_alerts(), [other])

    def test_rename_refusals(self) -> None:
        self.worker("allegro")
        self.worker("adagio")
        with self.assertRaisesRegex(Conflict, "already a worker's name"):
            self.store.rename_machine(old="allegro", new="adagio", at=T1)
        with self.assertRaisesRegex(UsageError, "no worker, coordinator or renamed machine"):
            self.store.rename_machine(old="nobody", new="x", at=T1)
        self.store.rename_machine(old="allegro", new="alo-dev2", at=T1)
        with self.assertRaisesRegex(Conflict, "'alo-dev2' is already the name of a renamed machine"):
            self.store.rename_machine(old="adagio", new="alo-dev2", at=T2)  # its worker has not started yet
        self.worker("moderato")
        with self.assertRaisesRegex(Conflict, "not after the newest rename"):
            self.store.rename_machine(old="moderato", new="mto-dev5", at=T1)
        self.worker("live", age_s=0.0)
        with self.assertRaisesRegex(Conflict, "worker 'live' runs"):
            self.store.rename_machine(old="live", new="x", at=T2)
        conn = self.store._connect()
        try:
            conn.execute("INSERT INTO jobs(id, queue_name, who, prio, label, state, manifest, created_at) "
                         "VALUES ('j1', 'default', 'A', 'medium', 'l', 'queued', '{\"pin\": {\"host\": \"moderato\"}}', 0)")
        finally:
            conn.close()
        with self.assertRaisesRegex(Conflict, "not drained"):
            self.store.rename_machine(old="moderato", new="mto-dev5", at=T2)
        with self.assertRaisesRegex(Conflict, "names 'moderato': pin"):
            self.store.forget_machine(name="moderato")

    def test_forget(self) -> None:
        self.worker("mac2")
        self.worker("live", age_s=0.0)
        with self.assertRaisesRegex(Conflict, "worker 'live' runs"):
            self.store.forget_machine(name="live")
        self.store.record_coordinator(queue_name="default", machine="coord")
        self.worker("coord")
        with self.assertRaisesRegex(Conflict, "coordinates queue default"):
            self.store.forget_machine(name="coord")
        self.assertEqual(len(self.store.forget_machine(name="mac2")["worker_keys_deleted"]), 3)
        self.assertNotIn("worker:mac2:state", self.keys())
        with self.assertRaisesRegex(UsageError, "no worker keys"):
            self.store.forget_machine(name="mac2")


class TestCommand(unittest.TestCase):
    """`dasteam rename-machine` over the store, the weights, the status file and the config."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        self.write_config(exclude="moderato")
        store = LocalStore(self.cfg())
        for w in ("allegro", "moderato", "allegro-native", "adagio"):
            for suffix in ("state", "cmd"):
                store.set_queue_meta(queue_name="default", key=f"worker:{w}:{suffix}", value={})
        conn = store._connect()
        conn.execute("UPDATE queue_meta SET updated_at = updated_at - 600")
        conn.close()
        store.record_coordinator(queue_name="default", machine="allegro")
        store.close()
        dims = Dims(per_machine=True)
        write_weights(weights_path(self.home, "default"), dims, [0.0] * dims.param_count, written_at=1.0, steps=3,
                      machine_rows={"allegro": 0, "moderato": 1, "allegro-native": 2})
        st = {"version": 1, "by_machine": {"allegro": 5, "allegro-native": 2, "moderato": 7},
              "excluded": {"moderato": 1}, "exclude": {"moderato": 1797152602.0, "adagio": None}, "steps": 3}
        status_path(self.home, "default").write_text(json.dumps(st))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def write_config(self, *, exclude: str, name: str = "allegro") -> None:
        (self.home / "config.toml").write_text(
            f'[machine]\nname = "{name}"\n\n[queues.default]\n'
            f'train_exclude = {{ {exclude} = "before 2026-12-13T01:03:22-08:00", adagio = "all" }}\n')

    def cfg(self):
        return load_config(home=self.home, allow_unsafe_fs=True)

    def rows(self) -> dict[str, int]:
        w = ModelWeights(weights_path(self.home, "default"))
        try:
            return dict(w.machine_rows)
        finally:
            w.close()

    def test_the_swap_and_its_inverse(self) -> None:
        # the config still names the VM allegro: refused, nothing changed, the line printed
        with self.assertRaisesRegex(UsageError, r'(?s)\[machine\] name is .allegro.*config.toml:2: name = "allegro"'):
            rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertEqual(self.store_names().renames, ())
        self.write_config(exclude="moderato", name="alo-dev2")
        store = LocalStore(self.cfg())
        store.create_alert(kind=ALERT_KIND, dedup_key=f"{ALERT_KIND}:allegro:/caches/lake", detail="over its cap")
        store.close()
        res = rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertTrue(Path(res["backup"], "state.db").exists())
        self.assertIn("; resolved 1 cache-over-cap alerts", "\n".join(report_lines(res)))
        self.assertEqual(self.rows(), {"alo-dev2": 0, "moderato": 1, "allegro-native": 2})
        # train_exclude still names moderato: refused with its line, then read back right
        with self.assertRaisesRegex(UsageError, r"(?s)train_exclude names 'moderato'.*config\.toml:5: train_exclude"):
            rename_machine(self.cfg(), "moderato", "mto-dev5", at=T2)
        self.write_config(exclude="mto-dev5", name="alo-dev2")
        rename_machine(self.cfg(), "moderato", "mto-dev5", at=T2)
        with self.assertRaisesRegex(UsageError, "'mto-dev5' already has row 1"):  # NEW exists: refused
            rename_machine(self.cfg(), "allegro-native", "mto-dev5", at=T3)
        rename_machine(self.cfg(), "allegro-native", "allegro", at=T3)
        self.assertEqual(self.rows(), {"alo-dev2": 0, "mto-dev5": 1, "allegro": 2})  # each row follows its machine
        st = read_status(status_path(self.home, "default"))
        self.assertEqual((st["by_machine"], st["excluded"], st["exclude"]),
                         ({"allegro": 2, "alo-dev2": 5, "mto-dev5": 7}, {"mto-dev5": 1},
                          {"adagio": None, "mto-dev5": 1797152602.0}))
        self.assertEqual(self.store_names(), SWAP)
        # the inverse, in reverse order
        rename_machine(self.cfg(), "allegro", "allegro-native", at=T3 + 1)
        self.write_config(exclude="moderato", name="alo-dev2")
        rename_machine(self.cfg(), "mto-dev5", "moderato", at=T3 + 2)
        self.write_config(exclude="moderato", name="allegro")
        rename_machine(self.cfg(), "alo-dev2", "allegro", at=T3 + 3)
        self.assertEqual(self.rows(), {"allegro": 0, "moderato": 1, "allegro-native": 2})
        names = self.store_names()
        for name, t in (("allegro", T1 - 5), ("allegro-native", T1 - 5), ("moderato", T2 - 5), ("allegro", T3 + 4)):
            self.assertEqual(names.machine_at(name, t), name)
        self.assertEqual(names.coordinators, {"default": "allegro"})

    def test_a_run_stopped_after_the_stores_commit_is_completed_by_the_next(self) -> None:
        # fault injection between the store's commit and the staged files being put in place:
        # the first staged file is in place, the second is not when the run stops
        self.write_config(exclude="moderato", name="alo-dev2")
        (self.home / "worker-default-allegro.lock").write_text("")
        real_replace = Path.replace
        put = []

        def stop_at_the_second(src: Path, dst):
            if Path(src).name.endswith(".rename"):
                put.append(src)
                if len(put) == 2:
                    raise KeyboardInterrupt("killed")
            return real_replace(src, dst)

        with mock.patch.object(Path, "replace", stop_at_the_second), self.assertRaises(KeyboardInterrupt):
            rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertEqual(self.store_names().renames, (Rename("allegro", "alo-dev2", T1),))  # committed
        self.assertEqual(self.rows(), {"alo-dev2": 0, "moderato": 1, "allegro-native": 2})  # in place
        self.assertIn("allegro", read_status(status_path(self.home, "default"))["by_machine"])  # staged only
        res = rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1 + 50)  # the same command again
        self.assertTrue(res["completed"])
        self.assertEqual((res["from"], res["to"], res["at"]), ("allegro", "alo-dev2", T1))
        st = read_status(status_path(self.home, "default"))
        self.assertEqual(st["by_machine"], {"allegro-native": 2, "alo-dev2": 5, "moderato": 7})
        self.assertEqual(self.rows(), {"alo-dev2": 0, "moderato": 1, "allegro-native": 2})
        self.assertEqual(self.store_names().renames, (Rename("allegro", "alo-dev2", T1),))
        self.assertEqual(sorted(p.name for p in self.home.glob(".*.rename")), [])
        self.assertFalse((self.home / "rename-machine" / "staged.json").exists())
        self.assertFalse((self.home / "worker-default-allegro.lock").exists())
        self.write_config(exclude="mto-dev5", name="alo-dev2")  # and the next rename runs as usual
        rename_machine(self.cfg(), "moderato", "mto-dev5", at=T2)
        self.assertEqual(self.rows(), {"alo-dev2": 0, "mto-dev5": 1, "allegro-native": 2})

    def test_staged_files_the_store_did_not_commit_are_refused_by_name(self) -> None:
        self.write_config(exclude="moderato", name="alo-dev2")
        stray = self.home / f".{status_path(self.home, 'default').name}.rename"
        stray.write_text("{}")
        with self.assertRaisesRegex(UsageError, rf"(?s)did not commit.*{stray.name}"):
            rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertEqual(self.store_names().renames, ())
        self.assertEqual(self.rows(), {"allegro": 0, "moderato": 1, "allegro-native": 2})
        stray.unlink()
        rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertEqual(self.rows(), {"alo-dev2": 0, "moderato": 1, "allegro-native": 2})

    def test_staged_refusal_says_to_remove_the_files_and_the_record_it_names_only_when_there(self) -> None:
        self.write_config(exclude="moderato", name="alo-dev2")
        record = self.home / "rename-machine" / "staged.json"
        stray = self.home / f".{status_path(self.home, 'default').name}.rename"
        stray.write_text("{}")
        with self.assertRaises(UsageError) as no_record:  # no record: it is not named, nor asked removed
            rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertIn("remove the staged files and run", str(no_record.exception))
        self.assertNotIn("staged.json", str(no_record.exception))
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text("{}")  # a record that is not readable
        with self.assertRaises(UsageError) as with_record:
            rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertIn(f"remove the staged files and the record {record} and run", str(with_record.exception))
        stray.unlink()  # the files removed, the record left: the record is named alone
        with self.assertRaises(UsageError) as only_record:
            rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertIn(f"remove the record {record} and run", str(only_record.exception))
        record.unlink()
        rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertEqual(self.rows(), {"alo-dev2": 0, "moderato": 1, "allegro-native": 2})

    def test_refused_when_new_is_a_key_of_the_trainers_status(self) -> None:
        self.write_config(exclude="moderato", name="alo-dev2")
        with self.assertRaisesRegex(UsageError, "already names 'adagio'"):
            rename_machine(self.cfg(), "allegro", "adagio", at=T1)
        self.assertEqual(self.store_names().renames, ())

    def test_refused_while_a_daemon_of_the_store_runs(self) -> None:
        lock = singleton.acquire(self.home / "dispatcher-default.lock")
        try:
            with self.assertRaisesRegex(UsageError, "stop these first: dispatcher-default.lock"):
                rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        finally:
            singleton.release(lock)

    def test_the_old_workers_stale_paths_go(self) -> None:
        self.write_config(exclude="moderato", name="alo-dev2")
        (self.home / "worker-default-allegro.lock").write_text("")
        attempts = self.home / "worker-attempts" / "default" / "allegro"
        attempts.mkdir(parents=True)
        res = rename_machine(self.cfg(), "allegro", "alo-dev2", at=T1)
        self.assertFalse((self.home / "worker-default-allegro.lock").exists())
        self.assertFalse(attempts.exists())
        self.assertTrue(Path(res["backup"], "worker-attempts-default-allegro").is_dir())
        self.assertTrue(any("run-data rebuild" in o for o in res["owed"]) or not runs_path(self.home, "default").exists())

    def test_forget_machine_command(self) -> None:
        self.assertEqual(len(forget_machine(self.cfg(), "adagio")["worker_keys_deleted"]), 2)

    def store_names(self) -> MachineNames:
        store = LocalStore(self.cfg())
        try:
            return MachineNames.from_record(store.machine_names())
        finally:
            store.close()


class TestNoRename(unittest.TestCase):
    """Inert at deploy: with no rename recorded every reader gives what it gave before the table
    (the logged names; a worker-less run the coordinator's, which the dispatcher on the store's
    host records as its own name, the name readers there used), and a run-data file of stamp 0 is
    neither refused by the trainer nor left unwritten by the dispatcher."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text('[machine]\nname = "allegro"\n')
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_every_reader_gives_the_old_result(self) -> None:
        path = runs_path(self.home, "default")
        RunStoreWriter(path).close()  # stamp 0
        d = Dispatcher(self.store, self.cfg, queue_name="default")
        d._open_run_store()
        self.assertIsNotNone(d.run_store)
        d.run_store.close()
        names = MachineNames.from_record(self.store.machine_names())
        self.assertEqual((names.renames, names.coordinators), ((), {"default": "allegro"}))
        self.assertIsNone(rebuild_owed(path, names.newest_at()))
        logs = self.cfg.logs_dir
        events, series = QueueEventLog(logs, "default"), QueueSeriesLog(logs, "default")
        for shard, start, worker in (("w", T1, "moderato"), ("old", T1 + 10, None)):
            fields = {"worker": worker} if worker else {}
            events.event("start", start, job="j", shard=shard, attempt=1, tokens=["make", shard], **fields)
            events.event("end", start + 5, job="j", shard=shard, attempt=1, **fields)
            series.run(start + 5, **{k: v for k, v in series_line(start + 5, shard, start, worker).items() if k != "t"})
        archive = logs / "archive"
        recs = records_from_logs(log_files(logs / "queue-default.jsonl", archive),
                                 log_files(logs / "queue-default-series.jsonl", archive), names, "default")
        self.assertEqual({r.key_exact.split()[-1]: r.machine for r in recs}, {"w": "moderato", "old": "allegro"})
        line = {"t": T1, "machine": "allegro", "state": "done", "actual": [0, 1.0, 1.0, 10.0],
                "model": [0, 0, 1, 2, 10, 20, 1, 2], "default": [0, 0, 1, 2, 10, 20, 1, 2]}
        self.assertEqual(score_line(line, names)[1], "allegro")
        (logs / "queue-default-train.jsonl").write_text(
            json.dumps({"t": T1, "phase": "init", "event": "start"}) + "\n"
            + json.dumps({"t": T1 + 1, "phase": "init", "event": "end", "steps": 5,
                          "used": {"allegro": 3, "moderato": 2}, "excluded": {"adagio": 4}}) + "\n")
        st = recover_from_train_log(logs, "default", 5, names)
        self.assertEqual((st.by_machine, st.excluded), ({"allegro": 3, "moderato": 2}, {"adagio": 4}))
        sh = {"shard_id": "B@allegro", "attempt_host": "worker:allegro", "started_at": T1}
        self.assertEqual((_shard_worker(sh, names), queue_cli._attempt_machine(sh, names)), ("allegro", "allegro"))


class _OldDaemon:
    """A RemoteStore of a store daemon from before the machine names: the RPC is refused."""

    url = "http://old-daemon"

    def machine_names(self):
        raise UnknownMethod("method not allowed: machine_names (this daemon has no such method)")


class TestOldDaemon(unittest.TestCase):
    """Deploy order: the store server before its readers. A reader that draws a conclusion from a
    logged name, through a daemon from before the names, is refused with one line naming the
    restart; one that only displays a name (the dashboard, `queue wait`, `list`, `show`) shows the
    names as stored, said in one line."""

    def test_a_conclusion_is_refused_and_a_display_shows_the_names_as_stored(self) -> None:
        with self.assertRaisesRegex(UsageError, "restart it on the current dasteam"):
            read_names(_OldDaemon())
        err = io.StringIO()
        said: set[str] = set()
        with contextlib.redirect_stderr(err):
            self.assertEqual(display_names(_OldDaemon(), "dasteam top", said), MachineNames())
            self.assertEqual(display_names(_OldDaemon(), "dasteam top", said), MachineNames())
        self.assertEqual(err.getvalue().count("restart the store daemon"), 1)  # once per store with `said`
        self.assertTrue(err.getvalue().startswith("dasteam top: method not allowed: machine_names"))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(display_names(_OldDaemon(), "queue"), MachineNames())
        self.assertEqual(err.getvalue().count("restart the store daemon"), 1)


class TestOldDaemonCommands(_SubmitCase):
    """The `queue` commands through a store daemon from before the machine names (`_OldDaemon`'s
    refusal of the RPC on the store the CLI opens): the deploy window, in which the checkout is new
    and the daemon old."""

    def setUp(self) -> None:
        super().setUp()
        self.write_config('pin_teams = ["default"]', QUEUE)
        self.store.set_queue_meta(QUEUE, worker_state_key("mac2"), {"name": "mac2", "t": time.time(), "units": {}})
        env = {k: v for k, v in os.environ.items() if not k.startswith(("DASTEAM_", "QUEUE_"))}
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))
        self.enterContext(mock.patch.object(LocalStore, "machine_names", _OldDaemon.machine_names))

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli.run_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def end_the_jobs(self, _s: float = 0.0) -> None:
        """The coordinator's part, in place of the wait's sleep: every active job ends done."""
        for job in self.store.list_jobs(queue_name=QUEUE, active_only=True, limit=10):
            self.store.update_job_state(job_id=job["id"], state="done", ended_at=now_ts())

    def submit_pinned(self, *extra: str) -> tuple[int, str, str]:
        return self.q("submit", "--who", "Hector", "--no-notify", "--cwd", str(self.ws), "--no-writes", "--after",
                      "none", "--pin", "mac2", "--pin-reason", "a trial", *extra, "--", "true")

    def test_submit_wait_completes_and_shows_the_stored_pin(self) -> None:
        with mock.patch.object(queue_cli.time, "sleep", self.end_the_jobs):
            rc, out, err = self.submit_pinned("--wait")
        self.assertEqual(rc, 0, err)
        self.assertIn("pinned to mac2 by Hector: a trial", out)
        self.assertEqual(err.count("restart the store daemon"), 1, err)

    def test_wait_list_and_show_complete_and_show_the_stored_pin(self) -> None:
        rc, out, err = self.submit_pinned()
        self.assertEqual(rc, 0, err)
        jid = out.split()[0]
        for argv in (("list",), ("show", jid), ("show", jid, "--full")):
            rc, out, err = self.q(*argv)
            self.assertEqual(rc, 0, (argv, err))
            self.assertIn("pinned to mac2 by Hector: a trial", out, argv)
            self.assertEqual(err.count("restart the store daemon"), 1, (argv, err))
        with mock.patch.object(queue_cli.time, "sleep", self.end_the_jobs):
            rc, out, err = self.q("wait", jid)
        self.assertEqual(rc, 0, err)
        self.assertIn("pinned to mac2 by Hector: a trial", out)
        self.assertEqual(err.count("restart the store daemon"), 1, err)

    def test_a_conclusion_from_a_logged_name_is_refused(self) -> None:
        for argv in (("run-data", "rebuild"), ("train-serve",), ("train-init",), ("train-range",), ("train-eval",)):
            rc, _, err = self.q(*argv)
            self.assertEqual(rc, EX_USAGE, (argv, err))
            self.assertIn("restart it on the current dasteam", err, argv)


class TestDisplay(unittest.TestCase):
    def test_the_worker_label_is_the_machine_by_its_current_name(self) -> None:
        old = {"shard_id": "B@allegro", "attempt_host": "worker:allegro", "started_at": T1 - 5}
        new = {"shard_id": "B@allegro", "attempt_host": "worker:allegro", "started_at": T3 + 5}
        self.assertEqual((_shard_worker(old, SWAP), _shard_worker(new, SWAP)), ("alo-dev2", "allegro"))
        self.assertEqual(queue_cli._attempt_machine(old, SWAP), "alo-dev2")
        self.assertIsNone(queue_cli._attempt_machine({"attempt_host": "bfe7c59face5"}, SWAP))
        self.assertEqual(old["shard_id"], "B@allegro")  # an id stays as stored

    def test_a_pin_is_the_machine_by_its_current_name_at_the_jobs_creation(self) -> None:
        pin = {"host": "allegro", "reason": "r"}
        before = {"who": "A", "created_at": T1 - 5, "manifest": {"pin": pin}}
        after = {**before, "created_at": T3 + 5}
        self.assertEqual((queue_cli._pin_words(before, SWAP), queue_cli._pin_words(after, SWAP)),
                         ("pinned to alo-dev2 by A: r", "pinned to allegro by A: r"))
        self.assertEqual((snapshot._pin(before, SWAP), snapshot._pin(after, SWAP)),
                         ({"host": "alo-dev2", "reason": "r"}, {"host": "allegro", "reason": "r"}))
        self.assertEqual(pin["host"], "allegro")  # the stored pin stays as written
        self.assertIsNone(queue_cli._pin_words({"who": "A", "created_at": 0, "manifest": {}}, SWAP))


if __name__ == "__main__":
    unittest.main()
