# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Remote starts and receipts arrive by daemon events, with long heartbeats as fallback only."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import select
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.daemon.server import start_daemon
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.bell import Bell, dispatcher_bell, ring
from dasteam.queue.dispatcher import Dispatcher, reachable_event_urls
from dasteam.queue.manifest import single_shard_manifest, validate_manifest
from dasteam.queue.worker import WORKER_STALE_S, QueueWorker, worker_state_key
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from test_git_source import submit_commit, worker_config

os.environ["DASTEAM_CGROUP"] = "off"


def _metrics(*, swap_out_mib_s: float = 0.0) -> HostMetrics:
    return HostMetrics(
        cores_total=8, cores_effective=8.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0, runq=1,
        mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0,
        swap_total_gib=0.0, swap_used_gib=0.0, swap_out_mib_s=swap_out_mib_s,
        pressure_level="normal", boot_id="test-boot", is_container=False,
        mem_slab_gib=0.0, mem_headroom_gib=38.0,
    )


class TestEventHandoff(unittest.TestCase):
    def test_receipt_watch_logs_only_the_first_failure_until_reconnect(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default")
            calls = 0

            class BrokenEvents:
                def stream_events(self, *, timeout: float, on_connect: Callable[[], None]) -> Iterator[dict]:
                    nonlocal calls
                    calls += 1
                    if calls == 1:
                        raise RuntimeError("first failure")
                    if calls == 2:
                        raise RuntimeError("suppressed failure")
                    if calls == 3:
                        on_connect()
                    if calls == 4:
                        disp._stop = True
                        raise RuntimeError("failure after reconnect")
                    if False:
                        yield {}

            endpoint = "http://127.0.0.1:9"
            errors = io.StringIO()
            try:
                with (mock.patch.object(disp, "_event_store", return_value=BrokenEvents()),
                      mock.patch("dasteam.queue.dispatcher.EVENT_RECONNECT_S", 0.0),
                      contextlib.redirect_stderr(errors)):
                    disp._sync_worker_events({"mac2": {"events_url": endpoint}})
                    disp._event_threads[endpoint].join(timeout=2.0)
                    self.assertFalse(disp._event_threads[endpoint].is_alive())
            finally:
                disp._stop = True
                store.close()
            self.assertEqual(calls, 4)
            self.assertEqual(errors.getvalue().count("failed; reconnecting:"), 2)
            self.assertEqual(errors.getvalue().count("first failure"), 1)
            self.assertNotIn("suppressed failure", errors.getvalue())
            self.assertEqual(errors.getvalue().count("failure after reconnect"), 1)
            self.assertEqual(errors.getvalue().count(endpoint), 2)

    def test_a_bell_wakes_its_listener_and_ringing_for_nobody_is_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "b.bell"
            ring(path)  # nobody listens
            self.assertFalse(path.exists())
            Bell(path)._sock.close()  # a listener that died leaves its socket
            ring(path)
            bell = Bell(path)
            for _ in range(2000):  # more rings than wait there: none blocks
                ring(path)
            self.assertTrue(select.select([bell.fileno()], [], [], 1.0)[0])
            bell.silence()
            self.assertFalse(select.select([bell.fileno()], [], [], 0)[0])
            bell.close()
            self.assertFalse(path.exists())
            none = Bell(Path(td) / ("x" * 200))  # too long a path for a socket: the heartbeats remain
            self.assertIsNone(none.fileno())
            none.silence()
            none.close()

    def _idle_dispatcher(self, root: Path, ticks: list[int], gates: dict[int, threading.Event],
                         entered: threading.Event) -> tuple[LocalStore, Dispatcher, threading.Thread, Path, QueueConfig]:
        """A dispatcher serving with a 60 s rest on an empty queue; `ticks` gets one entry per tick
        and a tick listed in `gates` waits there (`entered` is set when it has begun)."""
        ws = root / "ws"
        ws.mkdir()
        cfg = load_config(home=root / "h", allow_unsafe_fs=True)
        qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
        cfg.queues["default"] = qcfg
        store = LocalStore(cfg)
        disp = Dispatcher(store, cfg, queue_name="default")
        real_tick = disp.tick

        def tick(**kw: bool) -> dict:
            ticks.append(len(ticks) + 1)
            n = len(ticks)
            if n in gates:
                entered.set()
                gates[n].wait(timeout=10.0)
            return real_tick(**kw)

        disp.tick = tick  # type: ignore[method-assign]
        thread = threading.Thread(target=disp.serve, kwargs={"interval_s": 60.0}, daemon=True)
        thread.start()
        return store, disp, thread, ws, qcfg

    def _submit(self, store: LocalStore, ws: Path, qcfg: QueueConfig, job_id: str) -> None:
        manifest, _ = validate_manifest(
            single_shard_manifest(cmd=[sys.executable, "-c", "pass"], cwd=str(ws), cores=1,
                                  mem_gib=0.5, no_writes=True, after=[]),
            base_dir=ws, queue_cfg=qcfg)
        store.submit_job(queue_name="default", who="alice", team="default", prio="medium", manifest=manifest,
                         job_id=job_id, label=job_id)

    def _wait_ticks(self, ticks: list[int], n: int, within_s: float) -> bool:
        deadline = time.monotonic() + within_s
        while len(ticks) < n:
            if time.monotonic() > deadline:
                return False
            time.sleep(0.005)
        return True

    def test_a_submit_ends_the_dispatchers_rest_and_so_does_a_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            ticks: list[int] = []
            store, disp, thread, ws, qcfg = self._idle_dispatcher(root, ticks, {}, threading.Event())
            try:
                self.assertTrue(self._wait_ticks(ticks, 1, 10.0), "no first tick")
                time.sleep(0.2)  # the dispatcher rests for 60 s now
                self.assertEqual(len(ticks), 1)
                self._submit(store, ws, qcfg, "bell1")
                self.assertTrue(self._wait_ticks(ticks, 2, 1.0), "a submit did not end the rest")
                time.sleep(0.2)
                # The wakes of a receipt remain: a worker's ring, and the event of a remote receipt.
                ring(dispatcher_bell(root / "h", "default"))
                self.assertTrue(self._wait_ticks(ticks, 3, 1.0), "a worker's ring did not end the rest")
                time.sleep(0.2)
                disp._wake_serve()
                self.assertTrue(self._wait_ticks(ticks, 4, 1.0), "a receipt event did not end the rest")
            finally:
                disp._stop = True
                disp._wake_serve()
                thread.join(timeout=10.0)
                self.assertFalse(thread.is_alive(), "dispatcher did not stop")
                store.close()

    def test_a_burst_of_submits_costs_one_more_tick(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            ticks: list[int] = []
            entered = threading.Event()
            gate = threading.Event()
            store, disp, thread, ws, qcfg = self._idle_dispatcher(root, ticks, {2: gate}, entered)
            try:
                self.assertTrue(self._wait_ticks(ticks, 1, 10.0), "no first tick")
                time.sleep(0.2)
                self._submit(store, ws, qcfg, "burst0")  # its tick is held
                self.assertTrue(entered.wait(timeout=1.0), "a submit did not end the rest")
                for i in range(1, 30):  # a burst while that tick runs: each rings, none queues a tick
                    self._submit(store, ws, qcfg, f"burst{i}")
                gate.set()
                self.assertTrue(self._wait_ticks(ticks, 3, 2.0), "the burst did not end the next rest")
                time.sleep(0.5)
                self.assertEqual(len(ticks), 3, "a burst of submits ran more than one tick")
            finally:
                gate.set()
                disp._stop = True
                disp._wake_serve()
                thread.join(timeout=10.0)
                self.assertFalse(thread.is_alive(), "dispatcher did not stop")
                store.close()

    def test_a_local_workers_start_and_receipt_do_not_wait_for_heartbeats(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            ws = root / "ws"
            ws.mkdir()
            cfg = load_config(home=root / "h", allow_unsafe_fs=True)
            qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
            cfg.queues["default"] = qcfg
            store = LocalStore(cfg)
            worker = QueueWorker(store, worker_config(cfg, root / "git"), name="w", queue_name="default",
                                 qcfg_override=qcfg, containment=PosixPgidBackend(), work_home=root / "worker",
                                 checkouts_dir=root / "worker" / "checkouts")
            disp = Dispatcher(store, cfg, queue_name="default")
            threads = [threading.Thread(target=p.serve, kwargs={"interval_s": 30.0}, daemon=True) for p in (worker, disp)]
            try:
                with mock.patch.object(worker.sampler, "sample", return_value=_metrics()):
                    threads[0].start()
                    deadline = time.monotonic() + 5.0
                    while not store.get_queue_meta("default", worker_state_key("w")):
                        self.assertLess(time.monotonic(), deadline, "worker published no state")
                        time.sleep(0.01)
                    manifest, _ = validate_manifest(
                        single_shard_manifest(cmd=[sys.executable, "-c", "pass"], cwd=str(ws), cores=1,
                                              mem_gib=0.5, no_writes=True, after=[]),
                        base_dir=ws, queue_cfg=qcfg)
                    submit_commit(store, root / "git", manifest, job_id="event", queue_name="default", who="alice",
                                  team="default", prio="medium", label="event")
                    threads[1].start()
                    deadline = time.monotonic() + 10.0  # a heartbeat would take 30 s
                    while (store.get_job("event") or {}).get("state") != "done":
                        self.assertLess(time.monotonic(), deadline, "local handoffs waited for a heartbeat")
                        time.sleep(0.01)
            finally:
                for process in (disp, worker):
                    process._stop = True
                    process._wake_serve()
                for thread in threads:
                    if thread.ident is not None:
                        thread.join(timeout=10.0)
                        self.assertFalse(thread.is_alive(), "service did not stop")
                store.close()
            self.assertEqual(list((root / "h").glob("*.bell")), [])

    def test_remote_start_and_receipt_do_not_wait_for_heartbeats(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            ws = root / "ws"
            ws.mkdir()
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
            cfg.queues["default"] = qcfg
            srv, _ = start_daemon(cfg, host="127.0.0.1", port=0)
            daemon_thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            daemon_thread.start()
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            remote_cfg = dataclasses.replace(cfg, url=url)
            remote_store = RemoteStore(remote_cfg, url)
            store = LocalStore(cfg)
            worker = QueueWorker(remote_store, worker_config(remote_cfg, root / "git"), name="mac2", queue_name="default", qcfg_override=qcfg, containment=PosixPgidBackend(), work_home=root / "worker", checkouts_dir=root / "worker" / "checkouts")
            disp = Dispatcher(store, cfg, queue_name="default")
            worker_thread = threading.Thread(target=worker.serve, kwargs={"interval_s": 30.0}, daemon=True)
            disp_thread = threading.Thread(target=disp.serve, kwargs={"interval_s": 30.0}, daemon=True)
            started_threads: list[threading.Thread] = []
            try:
                with mock.patch.object(worker.sampler, "sample", return_value=_metrics()):
                    worker_thread.start()
                    started_threads.append(worker_thread)
                    deadline = time.monotonic() + 5.0
                    while True:
                        state = store.get_queue_meta("default", worker_state_key("mac2")) or {}
                        if state.get("events_url") == url:
                            break
                        self.assertLess(time.monotonic(), deadline, "worker did not advertise its event daemon")
                        time.sleep(0.01)
                    manifest, _ = validate_manifest(
                        single_shard_manifest(cmd=[sys.executable, "-c", "pass"], cwd=str(ws), cores=1,
                                              mem_gib=0.5, no_writes=True, after=[]),
                        base_dir=ws, queue_cfg=qcfg)
                    submit_commit(store, root / "git", manifest, job_id="event", queue_name="default", who="alice",
                                  team="default", prio="medium", label="event")
                    disp_thread.start()
                    started_threads.append(disp_thread)
                    deadline = time.monotonic() + 5.0
                    while (store.get_job("event") or {}).get("state") != "done":
                        self.assertLess(time.monotonic(), deadline, "remote handoffs waited for a heartbeat")
                        time.sleep(0.01)
                events = [json.loads(line) for line in disp.events.path.read_text(encoding="utf-8").splitlines()]
                (start,) = [event for event in events if event.get("ev") == "start"]
                (end,) = [event for event in events if event.get("ev") == "end"]
                times = end["times"]
                phases = {
                    "decision_to_worker_receive": times["worker_received_at"] - start["t"],
                    "worker_receive_to_exec": times["exec_at"] - times["worker_received_at"],
                    "receipt_to_worker_read": times["worker_read_at"] - times["receipt_at"],
                    "worker_publish_to_dispatch": times["dispatcher_at"] - times["worker_publish_at"],
                }
                for name, duration in phases.items():
                    self.assertGreaterEqual(duration, 0.0, name)
                    self.assertLess(duration, 1.0, f"{name}: {duration:.3f}s")
            finally:
                for process in (disp, worker):
                    process._stop = True
                    wake = getattr(process, "_wake_serve", None)
                    if wake is not None:
                        wake()
                    elif hasattr(process, "_wake"):
                        process._wake.set()
                for thread in started_threads:
                    thread.join(timeout=10.0)
                    self.assertFalse(thread.is_alive(), "event-driven service did not stop")
                # Wake both SSE loops with one last local event so they observe `_stop` before
                # the daemon closes; this also keeps their sockets out of later test warnings.
                try:
                    remote_store.set_queue_meta(queue_name="default", key="worker:mac2:stop", value={})
                except (RuntimeError, OSError):
                    pass
                watchers = [getattr(worker, "_sse_thread", None),
                            *getattr(disp, "_event_threads", {}).values()]
                for thread in watchers:
                    if thread is not None:
                        thread.join(timeout=3.0)
                        self.assertFalse(thread.is_alive(), "event watcher did not stop")
                srv.shutdown()
                srv.server_close()
                daemon_thread.join(timeout=2.0)
                store.close()

    def _wait_for(self, pred: Callable[[], bool], timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        while not pred():
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.01)
        return True

    def test_stale_worker_retires_live_remote_completion_subscription(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            srv, broker = start_daemon(cfg, host="127.0.0.1", port=0)
            daemon_thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            daemon_thread.start()
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default")
            old_thread: threading.Thread | None = None
            try:
                now = time.time()
                store.set_queue_meta(
                    queue_name="default",
                    key=worker_state_key("mac2"),
                    value={"name": "mac2", "t": now, "events_url": url, "units": {}, "receipts": {}},
                )
                with mock.patch("dasteam.queue.dispatcher.now_ts", return_value=now):
                    disp.tick()
                self.assertIn(url, disp._event_threads)
                old_thread = disp._event_threads[url]
                self.assertTrue(
                    self._wait_for(lambda: len(broker._subs) == 1),
                    "dispatcher did not subscribe to live worker event daemon",
                )

                # Once the worker has been offline past WORKER_STALE_S, its subscription retires
                # even while the daemon stays alive and idle (no extra events sent).
                with mock.patch("dasteam.queue.dispatcher.now_ts", return_value=now + WORKER_STALE_S + 5.0):
                    disp.tick()
                self.assertNotIn(url, disp._event_threads)
                self.assertNotIn(url, disp._event_stores)
                self.assertEqual(disp._worker_event_stores, {})
                old_thread.join(timeout=2.0)
                self.assertFalse(old_thread.is_alive(), "stale remote completion watcher thread did not exit")

                with mock.patch("dasteam.queue.dispatcher.now_ts", return_value=now + WORKER_STALE_S + 10.0):
                    disp.tick()
                self.assertEqual(getattr(disp, "_retiring_event_threads", []), [])
            finally:
                disp._stop = True
                if hasattr(disp, "_stop_worker_events"):
                    disp._stop_worker_events(join_timeout=2.0)
                broker.close()
                if old_thread is not None:
                    old_thread.join(timeout=2.0)
                for thread in list(disp._event_threads.values()):
                    thread.join(timeout=2.0)
                srv.shutdown()
                srv.server_close()
                daemon_thread.join(timeout=2.0)
                store.close()

    def test_endpoint_rotation_reappearing_url_and_dead_thread_replacement(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            cfg1 = load_config(home=root / "home1", allow_unsafe_fs=True)
            cfg2 = load_config(home=root / "home2", allow_unsafe_fs=True)
            srv1, broker1 = start_daemon(cfg1, host="127.0.0.1", port=0)
            srv2, broker2 = start_daemon(cfg2, host="127.0.0.1", port=0)
            dt1 = threading.Thread(target=srv1.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            dt2 = threading.Thread(target=srv2.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            dt1.start()
            dt2.start()
            url1 = f"http://127.0.0.1:{srv1.server_address[1]}"
            url2 = f"http://127.0.0.1:{srv2.server_address[1]}"
            store = LocalStore(cfg1)
            disp = Dispatcher(store, cfg1, queue_name="default")
            watched: list[threading.Thread] = []
            try:
                disp._sync_worker_events({"mac2": {"events_url": url1}})
                t1 = disp._event_threads[url1]
                watched.append(t1)
                self.assertTrue(self._wait_for(lambda: len(broker1._subs) == 1), "url1 did not connect")

                # Rotate endpoint url1 -> url2: url1 retires promptly, url2 becomes active.
                disp._sync_worker_events({"mac2": {"events_url": url2}})
                self.assertNotIn(url1, disp._event_threads)
                self.assertNotIn(url1, disp._event_stores)
                self.assertIn(url2, disp._event_threads)
                t2 = disp._event_threads[url2]
                watched.append(t2)
                self.assertEqual(disp._worker_event_stores["mac2"].url, url2)
                t1.join(timeout=2.0)
                self.assertFalse(t1.is_alive(), "rotated-out endpoint watcher did not exit")
                self.assertTrue(self._wait_for(lambda: len(broker2._subs) == 1), "url2 did not connect")

                # Rotate back to url1: url2 retires, exited t1 is reaped, and a fresh url1 watcher wakes on receipt.
                disp._sync_worker_events({"mac2": {"events_url": url1}})
                self.assertNotIn(url2, disp._event_threads)
                self.assertNotIn(url2, disp._event_stores)
                t2.join(timeout=2.0)
                self.assertFalse(t2.is_alive(), "url2 watcher did not exit")
                t1_new = disp._event_threads[url1]
                watched.append(t1_new)
                self.assertIsNot(t1_new, t1)
                self.assertTrue(t1_new.is_alive())
                self.assertNotIn(t1, getattr(disp, "_retiring_event_threads", []))

                # Confirm the replacement subscription receives live receipt wakeups.
                disp._wake.clear()
                remote1 = RemoteStore(dataclasses.replace(cfg1, url=url1), url1)
                remote1.set_queue_meta(queue_name="default", key="worker:mac2:receipt", value={"tokens": ["tok1"]})
                self.assertTrue(disp._wake.wait(timeout=2.0), "replacement subscription did not wake dispatcher")

                # If an active endpoint's thread unexpectedly died, the next sync reaps and replaces it.
                dead = threading.Thread(target=lambda: None, daemon=True)
                dead.start()
                dead.join(timeout=1.0)
                disp._event_threads[url2] = dead
                disp._sync_worker_events({"mac2": {"events_url": url1}, "mac3": {"events_url": url2}})
                t2_new = disp._event_threads[url2]
                watched.append(t2_new)
                self.assertIsNot(t2_new, dead)
                self.assertTrue(t2_new.is_alive())
            finally:
                disp._stop = True
                if hasattr(disp, "_stop_worker_events"):
                    disp._stop_worker_events(join_timeout=2.0)
                broker1.close()
                broker2.close()
                for thread in watched + list(disp._event_threads.values()):
                    thread.join(timeout=2.0)
                srv1.shutdown()
                srv1.server_close()
                srv2.shutdown()
                srv2.server_close()
                dt1.join(timeout=2.0)
                dt2.join(timeout=2.0)
                store.close()

    def test_a_tunnelled_worker_is_reached_through_another_workers_address(self) -> None:
        lan, loop = "http://10.0.0.1:7742", "http://127.0.0.1:7742"
        far = {"events_url": loop, "host": "far"}
        self.assertEqual(reachable_event_urls({"a": far, "b": {"events_url": lan, "host": "b"}, "c": {"host": "here"}}, "here"),
                         {"a": lan, "b": lan})
        self.assertEqual(reachable_event_urls({"a": far}, "here"), {}, "none to reach it by: the heartbeat finds its commands")
        for name in ("localhost", "[::1]", "127.0.0.5"):
            self.assertEqual(reachable_event_urls({"a": {**far, "events_url": f"http://{name}:1"}}, "here"), {})
        self.assertEqual(reachable_event_urls({"a": {**far, "host": "here"}}, "here"), {"a": loop})
        named = "http://store.example:7742"
        self.assertEqual(reachable_event_urls({"a": {**far, "events_url": named}}, "here"), {"a": named})

    def test_a_command_for_a_tunnelled_worker_is_pushed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(os.path.realpath(td)) / "home", allow_unsafe_fs=True)
            srv, broker = start_daemon(cfg, host="127.0.0.1", port=0)
            dt = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            dt.start()
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default")
            q = broker.subscribe()
            try:
                # The tunnel's port is closed on the dispatcher's host; "near" reaches the server.
                disp._sync_worker_events({"near": {"events_url": url},
                                          "far": {"events_url": "http://127.0.0.1:9", "host": "elsewhere"}})
                self.assertEqual(list(disp._event_threads), [url])
                disp._set_worker_cmd("far", {"t": 1.0})
                self.assertEqual(q.get(timeout=2.0)["key"], "worker:far:cmd")
                self.assertEqual(store.get_queue_meta(queue_name="default", key="worker:far:cmd"), {"t": 1.0})
            finally:
                disp._stop = True
                disp._stop_worker_events(join_timeout=2.0)
                broker.close()
                srv.shutdown()
                srv.server_close()
                dt.join(timeout=2.0)
                store.close()

    def test_shared_endpoint_survives_one_worker_leaving_and_retires_when_last_leaves(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            srv, broker = start_daemon(cfg, host="127.0.0.1", port=0)
            dt = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            dt.start()
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default")
            shared_thread: threading.Thread | None = None
            try:
                disp._sync_worker_events({
                    "mac1": {"events_url": url},
                    "mac2": {"events_url": url},
                })
                self.assertEqual(len(disp._event_threads), 1)
                shared_thread = disp._event_threads[url]
                self.assertTrue(self._wait_for(lambda: len(broker._subs) == 1), "shared endpoint did not connect")

                # One worker leaves; the other still uses the shared endpoint, so the subscription stays intact.
                disp._sync_worker_events({"mac2": {"events_url": url}})
                self.assertIs(disp._event_threads.get(url), shared_thread)
                self.assertTrue(shared_thread.is_alive())
                self.assertNotIn("mac1", disp._worker_event_stores)
                self.assertIn("mac2", disp._worker_event_stores)

                # Once the last worker on that endpoint leaves, the subscription retires promptly.
                disp._sync_worker_events({})
                self.assertNotIn(url, disp._event_threads)
                self.assertNotIn(url, disp._event_stores)
                self.assertEqual(disp._worker_event_stores, {})
                shared_thread.join(timeout=2.0)
                self.assertFalse(shared_thread.is_alive(), "shared endpoint watcher did not exit after last worker left")
            finally:
                disp._stop = True
                if hasattr(disp, "_stop_worker_events"):
                    disp._stop_worker_events(join_timeout=2.0)
                broker.close()
                if shared_thread is not None:
                    shared_thread.join(timeout=2.0)
                for thread in list(disp._event_threads.values()):
                    thread.join(timeout=2.0)
                srv.shutdown()
                srv.server_close()
                dt.join(timeout=2.0)
                store.close()

    def test_retire_wakes_reconnecting_watcher_immediately(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default")
            failed_once = threading.Event()
            closed = threading.Event()

            class FailingEvents:
                def stream_events(self, *, timeout: float, on_connect: Callable[[], None]) -> Iterator[dict]:
                    failed_once.set()
                    raise RuntimeError("daemon unreachable")
                    if False:  # pragma: no cover
                        yield {}

                def close(self) -> None:
                    closed.set()

            endpoint = "http://127.0.0.1:9"
            thread: threading.Thread | None = None
            errors = io.StringIO()
            try:
                with (mock.patch.object(disp, "_event_store", return_value=FailingEvents()),
                      contextlib.redirect_stderr(errors)):
                    disp._sync_worker_events({"mac2": {"events_url": endpoint}})
                    thread = disp._event_threads[endpoint]
                    self.assertTrue(failed_once.wait(timeout=2.0), "watcher did not attempt initial connect")
                    time.sleep(0.05)  # enter the 2s reconnect wait
                    t0 = time.monotonic()
                    disp._sync_worker_events({})
                    thread.join(timeout=1.0)
                    elapsed = time.monotonic() - t0
                self.assertFalse(thread.is_alive(), "reconnecting watcher did not wake promptly on retirement")
                self.assertLess(elapsed, 1.0, f"retirement waited for reconnect sleep ({elapsed:.2f}s)")
                self.assertTrue(closed.is_set())
                self.assertNotIn(endpoint, disp._event_threads)
            finally:
                disp._stop = True
                if hasattr(disp, "_stop_worker_events"):
                    disp._stop_worker_events(join_timeout=2.0)
                if thread is not None:
                    thread.join(timeout=3.0)
                store.close()


if __name__ == "__main__":
    unittest.main()
