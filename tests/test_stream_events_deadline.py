# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tests for optional monotonic deadline on RemoteStore.stream_events (#13008)."""

from __future__ import annotations

import json
import os
import queue
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
import tempfile

from dasteam.config import load_config
from dasteam.daemon.server import EventBroker, _make_handler
from dasteam.daemon.watch import run_codex_watcher
from dasteam.msg.service import wait_for_mail
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import host_name

DEADLINE_S = 10.0


SERVER_MAX_LIFETIME_S = 5.0


def _make_fast_keepalive_sse_server(
    comment_interval_s: float = 0.04,
    max_lifetime_s: float = SERVER_MAX_LIFETIME_S,
) -> tuple[ThreadingHTTPServer, threading.Thread, str, list[dict[str, Any]], threading.Event, threading.Event]:
    """Start a tiny SSE server emitting `: keepalive` comments every `comment_interval_s`.

    Stops independently after `max_lifetime_s` so a client deadline regression fails
    the test's elapsed-time assertion instead of hanging synchronous reads forever.
    """
    pending: list[dict[str, Any]] = []
    ev_flag = threading.Event()
    stop_flag = threading.Event()
    stop_deadline = time.monotonic() + max_lifetime_s

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, _format: str, *_args: Any) -> None:
            return

        def do_GET(self) -> None:  # noqa: N802
            if self.path != "/events":
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while not stop_flag.is_set():
                    remaining = stop_deadline - time.monotonic()
                    if remaining <= 0:
                        stop_flag.set()
                        break
                    if ev_flag.wait(timeout=min(comment_interval_s, remaining)):
                        ev_flag.clear()
                        while pending:
                            item = pending.pop(0)
                            payload = f"data: {json.dumps(item)}\n\n".encode("utf-8")
                            self.wfile.write(payload)
                            self.wfile.flush()
                    elif time.monotonic() >= stop_deadline:
                        stop_flag.set()
                        break
                    else:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except OSError:
                return
            finally:
                self.close_connection = True

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    srv.daemon_threads = True
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, t, f"http://127.0.0.1:{port}", pending, ev_flag, stop_flag


def _make_store_server_with_fast_keepalive(
    store: LocalStore,
    config: Any,
    broker: EventBroker,
    comment_interval_s: float = 0.04,
    max_lifetime_s: float = SERVER_MAX_LIFETIME_S,
) -> tuple[ThreadingHTTPServer, threading.Thread, str, threading.Event]:
    """Wrap the real daemon handler so `/events` emits fast `: keepalive` comments.

    Stops independently after `max_lifetime_s` so a client deadline regression fails
    the test's elapsed-time assertion instead of hanging synchronous reads forever.
    """
    base_cls = _make_handler(store, broker, token=config.daemon_token)
    stop_flag = threading.Event()
    stop_deadline = time.monotonic() + max_lifetime_s

    class _FastKeepaliveHandler(base_cls):  # type: ignore[misc,valid-type]
        def do_GET(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] != "/events":
                super().do_GET()
                return
            if not self._authorized():
                self._send_json(401, {"error": "unauthorized"})
                return
            q = broker.subscribe()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while not stop_flag.is_set():
                    remaining = stop_deadline - time.monotonic()
                    if remaining <= 0:
                        stop_flag.set()
                        break
                    try:
                        ev = q.get(timeout=min(comment_interval_s, remaining))
                        if ev is None:
                            break
                        self.wfile.write(f"data: {json.dumps(ev)}\n\n".encode("utf-8"))
                        self.wfile.flush()
                    except queue.Empty:
                        if time.monotonic() >= stop_deadline:
                            stop_flag.set()
                            break
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except OSError:
                return
            finally:
                self.close_connection = True
                broker.unsubscribe(q)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _FastKeepaliveHandler)
    srv.daemon_threads = True
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, t, f"http://127.0.0.1:{port}", stop_flag


class _CountingRemoteStore(RemoteStore):
    """RemoteStore that records heartbeat_listener/claim_listener calls and stream_events deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.lock = threading.Lock()
        self.heartbeat_calls = 0
        self.claim_calls = 0
        self.stream_calls: list[tuple[float, float | None]] = []

    def heartbeat_listener(self, **kwargs: Any) -> dict[str, Any]:  # type: ignore[override]
        with self.lock:
            self.heartbeat_calls += 1
        return self._call("heartbeat_listener", **kwargs)

    def claim_listener(self, **kwargs: Any) -> dict[str, Any]:  # type: ignore[override]
        with self.lock:
            self.claim_calls += 1
        return self._call("claim_listener", **kwargs)

    def stream_events(self, *, timeout: float = 25.0, deadline: float | None = None, on_connect: Any = None) -> Any:
        with self.lock:
            self.stream_calls.append((timeout, deadline))
        return super().stream_events(timeout=timeout, deadline=deadline, on_connect=on_connect)


class TestStreamEventsDeadline(unittest.TestCase):
    def test_unbounded_stream_control_stays_open_across_comments(self) -> None:
        srv, t, url, pending, ev_flag, stop_flag = _make_fast_keepalive_sse_server(comment_interval_s=0.04)
        tmp = tempfile.TemporaryDirectory()
        cfg = load_config(home=Path(tmp.name) / "dasteam", allow_unsafe_fs=True)
        remote = RemoteStore(cfg, url)
        connected = threading.Event()
        events: list[dict[str, Any]] = []
        done = threading.Event()

        def _run() -> None:
            for ev in remote.stream_events(timeout=0.3, on_connect=connected.set):
                events.append(ev)
                break
            done.set()

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        try:
            self.assertTrue(connected.wait(timeout=2.0), "stream did not connect")
            # Exceed per-read timeout (0.3s) while keepalives arrive every 0.04s: unbounded stream stays open.
            self.assertFalse(done.wait(timeout=0.55), "unbounded stream returned despite keepalives")
            # Sending a real data event still wakes and delivers immediately.
            pending.append({"method": "ping", "n": 1})
            ev_flag.set()
            self.assertTrue(done.wait(timeout=2.0), "unbounded stream did not deliver real event")
            self.assertEqual(events, [{"method": "ping", "n": 1}])
        finally:
            stop_flag.set()
            remote.close()
            th.join(timeout=2.0)
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)
            tmp.cleanup()

    def test_deadline_returns_normally_under_fast_sse_comments(self) -> None:
        srv, t, url, _pending, _ev_flag, stop_flag = _make_fast_keepalive_sse_server(comment_interval_s=0.04)
        tmp = tempfile.TemporaryDirectory()
        cfg = load_config(home=Path(tmp.name) / "dasteam", allow_unsafe_fs=True)
        remote = RemoteStore(cfg, url)
        try:
            t0 = time.monotonic()
            got = list(remote.stream_events(timeout=2.0, deadline=t0 + 0.22))
            elapsed = time.monotonic() - t0
            self.assertEqual(got, [])
            self.assertGreaterEqual(elapsed, 0.18)
            self.assertLess(elapsed, 0.85, f"deadline stream stalled too long: {elapsed:.2f}s")
        finally:
            stop_flag.set()
            remote.close()
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)
            tmp.cleanup()

    def test_already_expired_deadline_returns_immediately(self) -> None:
        srv, t, url, _pending, _ev_flag, stop_flag = _make_fast_keepalive_sse_server(comment_interval_s=0.04)
        tmp = tempfile.TemporaryDirectory()
        cfg = load_config(home=Path(tmp.name) / "dasteam", allow_unsafe_fs=True)
        remote = RemoteStore(cfg, url)
        try:
            t0 = time.monotonic()
            got = list(remote.stream_events(timeout=2.0, deadline=t0 - 0.05))
            elapsed = time.monotonic() - t0
            self.assertEqual(got, [])
            self.assertLess(elapsed, 0.25)
        finally:
            stop_flag.set()
            remote.close()
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)
            tmp.cleanup()

    def test_close_stops_deadline_stream_promptly(self) -> None:
        srv, t, url, _pending, _ev_flag, stop_flag = _make_fast_keepalive_sse_server(comment_interval_s=0.04)
        tmp = tempfile.TemporaryDirectory()
        cfg = load_config(home=Path(tmp.name) / "dasteam", allow_unsafe_fs=True)
        remote = RemoteStore(cfg, url)
        connected = threading.Event()
        done = threading.Event()

        def _run() -> None:
            list(remote.stream_events(timeout=5.0, deadline=time.monotonic() + 5.0, on_connect=connected.set))
            done.set()

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        try:
            self.assertTrue(connected.wait(timeout=2.0))
            t0 = time.monotonic()
            remote.close()
            self.assertTrue(done.wait(timeout=2.0))
            self.assertLess(time.monotonic() - t0, 1.0)
        finally:
            stop_flag.set()
            remote.close()
            th.join(timeout=2.0)
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)
            tmp.cleanup()

    def test_server_stop_deadline_bounds_broken_client_deadline(self) -> None:
        """Regression control: ignoring the client deadline fails fast when the server hits max_lifetime_s."""
        max_lifetime_s = 0.45
        srv, t, url, _pending, _ev_flag, stop_flag = _make_fast_keepalive_sse_server(
            comment_interval_s=0.04,
            max_lifetime_s=max_lifetime_s,
        )
        tmp = tempfile.TemporaryDirectory()
        cfg = load_config(home=Path(tmp.name) / "dasteam", allow_unsafe_fs=True)
        remote = RemoteStore(cfg, url)
        try:
            t0 = time.monotonic()
            # Simulate a broken deadline (deadline=None) with a long per-read timeout.
            got = list(remote.stream_events(timeout=10.0))
            elapsed = time.monotonic() - t0
            self.assertEqual(got, [])
            self.assertGreaterEqual(elapsed, max_lifetime_s * 0.7)
            self.assertLess(elapsed, max_lifetime_s + 0.8)
            self.assertTrue(stop_flag.is_set(), "server stop_flag should be set once max_lifetime_s elapses")
        finally:
            stop_flag.set()
            remote.close()
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)
            tmp.cleanup()

    def test_store_server_stop_deadline_bounds_broken_client_deadline(self) -> None:
        """Regression control: the wrapped daemon keepalive server stops independently at max_lifetime_s."""
        max_lifetime_s = 0.45
        tmp = tempfile.TemporaryDirectory()
        home = Path(tmp.name) / "dasteam"
        cfg = load_config(home=home, allow_unsafe_fs=True)
        cfg.daemon_token = "tok-14668"
        store = LocalStore(cfg)
        broker = EventBroker()
        srv, srv_thread, url, stop_flag = _make_store_server_with_fast_keepalive(
            store,
            cfg,
            broker,
            comment_interval_s=0.04,
            max_lifetime_s=max_lifetime_s,
        )
        remote = RemoteStore(cfg, url)
        try:
            t0 = time.monotonic()
            # Simulate a broken deadline (deadline=None) with a long per-read timeout.
            got = list(remote.stream_events(timeout=10.0))
            elapsed = time.monotonic() - t0
            self.assertEqual(got, [])
            self.assertGreaterEqual(elapsed, max_lifetime_s * 0.7)
            self.assertLess(elapsed, max_lifetime_s + 0.8)
            self.assertTrue(stop_flag.is_set(), "store server stop_flag should be set once max_lifetime_s elapses")
        finally:
            stop_flag.set()
            remote.close()
            srv.shutdown()
            srv.server_close()
            srv_thread.join(timeout=2.0)
            store.close()
            tmp.cleanup()


class TestWaitAndWatcherDeadlines(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.daemon_token = "tok-13008"
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="s-1", agent="Worker", topics=["t"])
        self.broker = EventBroker()
        self.srv, self.srv_thread, self.url, self.stop_flag = _make_store_server_with_fast_keepalive(
            self.store, self.cfg, self.broker, comment_interval_s=0.04
        )
        self.remote = _CountingRemoteStore(self.cfg, self.url)

    def tearDown(self) -> None:
        self.stop_flag.set()
        self.remote.close()
        self.srv.shutdown()
        self.srv.server_close()
        self.srv_thread.join(timeout=2.0)
        self.store.close()
        self.tmp.cleanup()

    def test_wait_for_mail_heartbeats_under_fast_sse_comments_and_expires(self) -> None:
        t0 = time.monotonic()
        rc, res = wait_for_mail(
            self.remote,
            self.cfg,
            agent="Worker",
            topics=["t"],
            session_id="s-1",
            timeout_s=0.55,
            heartbeat_interval_s=0.16,
            debounce_s=0.0,
            poll_interval_s=0.05,
        )
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 2)
        self.assertEqual(res["messages"], [])
        self.assertGreaterEqual(self.remote.heartbeat_calls, 2, "expected >= 2 heartbeats during idle wait")
        self.assertLess(elapsed, 1.8, f"finite wait_for_mail hung past timeout: {elapsed:.2f}s")
        # Every stream_events call from wait_for_mail must pass a monotonic deadline.
        self.assertTrue(self.remote.stream_calls)
        self.assertTrue(all(d is not None for _to, d in self.remote.stream_calls))

    def test_wait_for_mail_finite_expiry_before_heartbeat(self) -> None:
        t0 = time.monotonic()
        rc, _res = wait_for_mail(
            self.remote,
            self.cfg,
            agent="Worker",
            topics=["t"],
            session_id="s-1",
            timeout_s=0.25,
            heartbeat_interval_s=5.0,
            debounce_s=0.0,
            poll_interval_s=0.05,
        )
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 2)
        self.assertLess(elapsed, 1.2, f"wait_for_mail did not expire at timeout_s: {elapsed:.2f}s")

    def test_wait_for_mail_delivers_real_mail_under_fast_sse_comments(self) -> None:
        out: list[tuple[int, dict[str, Any]]] = []

        def _wait() -> None:
            out.append(
                wait_for_mail(
                    self.remote,
                    self.cfg,
                    agent="Worker",
                    topics=["t"],
                    session_id="s-1",
                    timeout_s=5.0,
                    heartbeat_interval_s=0.2,
                    debounce_s=0.0,
                    poll_interval_s=0.05,
                )
            )

        th = threading.Thread(target=_wait, daemon=True)
        th.start()
        try:
            time.sleep(0.15)
            self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="hello-13008")
            self.broker.publish({"method": "send_message"})
            th.join(timeout=5.0)
            self.assertEqual(len(out), 1)
            rc, batch = out[0]
            self.assertEqual(rc, 0)
            self.assertEqual([m["body"] for m in batch["messages"]], ["hello-13008"])
        finally:
            self.remote.close()
            th.join(timeout=2.0)

    def test_unrelated_event_near_heartbeat_does_not_buy_fresh_interval(self) -> None:
        out: list[tuple[int, dict[str, Any]]] = []
        hb_interval = 0.45

        def _wait() -> None:
            out.append(
                wait_for_mail(
                    self.remote,
                    self.cfg,
                    agent="Worker",
                    topics=["t"],
                    session_id="s-1",
                    timeout_s=0.52,
                    heartbeat_interval_s=hb_interval,
                    debounce_s=0.0,
                    poll_interval_s=0.05,
                )
            )

        th = threading.Thread(target=_wait, daemon=True)
        th.start()
        try:
            # Wait until close to the first heartbeat, then emit an unrelated event.
            time.sleep(0.32)
            self.broker.publish({"method": "unrelated_event"})
            th.join(timeout=5.0)
            self.assertEqual(len(out), 1)
            self.assertEqual(out[0][0], 2)
            # We expect a heartbeat near 0.45s even though an unrelated event woke the stream at 0.32s.
            self.assertGreaterEqual(self.remote.heartbeat_calls, 1)
            # The second stream_events call (after the unrelated event) should keep the original deadline
            # rather than resetting to now + hb_interval.
            with self.remote.lock:
                deadlines = [d for _to, d in self.remote.stream_calls if d is not None]
            self.assertGreaterEqual(len(deadlines), 2)
            self.assertAlmostEqual(deadlines[0], deadlines[1], delta=0.05)
        finally:
            self.remote.close()
            th.join(timeout=2.0)

    def test_queued_takeover_heartbeats_and_receives_mail_under_fast_sse_comments(self) -> None:
        self.store.register_listener(
            listener_id="stand-in",
            agent="Worker",
            topics=["t"],
            session_id="s-1",
            host=host_name(),
            pid=os.getpid(),
        )
        queued_ev = threading.Event()
        out: list[tuple[int, dict[str, Any]]] = []

        def _wait() -> None:
            out.append(
                wait_for_mail(
                    self.remote,
                    self.cfg,
                    agent="Worker",
                    topics=["t"],
                    session_id="s-1",
                    timeout_s=5.0,
                    heartbeat_interval_s=0.16,
                    debounce_s=0.0,
                    poll_interval_s=0.05,
                    on_queued=lambda _l: queued_ev.set(),
                )
            )

        th = threading.Thread(target=_wait, daemon=True)
        th.start()
        try:
            self.assertTrue(queued_ev.wait(timeout=2.0), "second wait did not queue")
            # Let the queued wait pass at least 2 heartbeat intervals under fast SSE comments.
            time.sleep(0.45)
            with self.remote.lock:
                claims_while_queued = self.remote.claim_calls
                deadlines = [d for _to, d in self.remote.stream_calls if d is not None]
            self.assertGreaterEqual(claims_while_queued, 3, "queued wait did not renew claim on heartbeat")
            self.assertTrue(deadlines, "queued wait did not pass deadline to stream_events")

            # Release the stand-in listener and send real mail after takeover.
            self.store.unregister_listener(listener_id="stand-in")
            self.broker.publish({"method": "unregister_listener"})
            end = time.monotonic() + 2.0
            while time.monotonic() < end:
                active = self.store.active_listeners(session_id="s-1")
                if active and active[0]["listener_id"] != "stand-in":
                    break
                time.sleep(0.02)
            self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="after-takeover")
            self.broker.publish({"method": "send_message"})
            th.join(timeout=5.0)
            self.assertEqual(len(out), 1)
            rc, batch = out[0]
            self.assertEqual(rc, 0)
            self.assertEqual([m["body"] for m in batch["messages"]], ["after-takeover"])
        finally:
            self.remote.close()
            th.join(timeout=2.0)

    def test_idle_codex_watcher_heartbeats_with_no_wake_and_stops_on_session_end(self) -> None:
        wake_mock = mock.Mock()
        out: list[int] = []

        def _watch() -> None:
            out.append(
                run_codex_watcher(
                    self.remote,
                    self.cfg,
                    agent="Worker",
                    topics=["t"],
                    session_id="s-1",
                    thread_id="thread-1",
                    debounce_s=0.0,
                    heartbeat_interval_s=0.16,
                )
            )

        with mock.patch("dasteam.daemon.watch.wake_codex_thread", wake_mock):
            th = threading.Thread(target=_watch, daemon=True)
            th.start()
            try:
                end = time.monotonic() + 3.0
                while time.monotonic() < end:
                    with self.remote.lock:
                        if self.remote.heartbeat_calls >= 2:
                            break
                    time.sleep(0.02)
                self.assertGreaterEqual(
                    self.remote.heartbeat_calls, 2, "idle watcher did not heartbeat under fast SSE comments"
                )
                wake_mock.assert_not_called()
                with self.remote.lock:
                    self.assertTrue(self.remote.stream_calls)
                    self.assertTrue(all(d is not None for _to, d in self.remote.stream_calls))

                # End session; next heartbeat stops the watcher cleanly.
                self.store.leave_session(session_id="s-1")
                th.join(timeout=3.0)
                self.assertEqual(out, [0])
                wake_mock.assert_not_called()
            finally:
                self.remote.close()
                th.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
