# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`msg wait` / `wait_for_mail` / `RemoteStore` resilience across store server restarts.

Transient transport errors (RemoteDisconnected, ConnectionRefusedError, resets, 502/503/504,
StoreBusy) retry with bounded backoff, re-register cleanly, and deliver mail without crashing
or leaking sockets; permanent errors (401/403, UsageError, replaced session) fail fast.
"""

from __future__ import annotations

import http.client
import io
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.config import DasteamConfig, load_config
from dasteam.msg.service import wait_for_mail
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import StoreBusy, UsageError, host_name

ROOT = Path(__file__).resolve().parents[1]
MSG_BIN = ROOT / "bin" / "msg"
DEADLINE_S = 20.0


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _until(cond: Callable[[], Any], what: str, timeout: float = DEADLINE_S) -> Any:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        got = cond()
        if got:
            return got
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {what}")


def _clean_env(home: Path, *, url: str | None = None, token: str | None = None) -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("DASTEAM_", "CLAUDE", "CODEX", "ANTIGRAVITY", "QUEUE_"))
        and k != "PYTHONPATH"
    }
    env["DASTEAM_HOME"] = str(home)
    env["DASTEAM_ALLOW_UNSAFE_FS"] = "1"
    if url is not None:
        env["DASTEAM_URL"] = url
    if token is not None:
        env["DASTEAM_TOKEN"] = token
    return env


class _DaemonProcess:
    """Real `dasteam daemon` subprocess on a fixed TCP port for restart tests."""

    def __init__(self, home: Path, port: int, *, token: str | None = None) -> None:
        self.home = home
        self.port = port
        self.token = token
        self.url = f"http://127.0.0.1:{port}"
        self.proc: subprocess.Popen[str] | None = None

    def start(self) -> None:
        env = _clean_env(self.home, token=self.token)
        env["PYTHONPATH"] = str(ROOT / "src")
        cmd = [
            sys.executable,
            "-m",
            "dasteam.cli",
            "--home",
            str(self.home),
            "daemon",
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
        ]
        if self.token:
            cmd += ["--token", self.token]
        self.proc = subprocess.Popen(
            cmd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        cfg = load_config(home=self.home, url=self.url, allow_unsafe_fs=True)
        if self.token:
            cfg.daemon_token = self.token
        probe = RemoteStore(cfg, self.url)

        def _ready() -> bool:
            if self.proc is not None and self.proc.poll() is not None:
                out = self.proc.stdout.read() if self.proc.stdout else ""
                err = self.proc.stderr.read() if self.proc.stderr else ""
                raise AssertionError(f"daemon exited early ({self.proc.returncode}): out={out!r} err={err!r}")
            try:
                return bool(probe.health(timeout=1.0).get("ok"))
            except Exception:
                return False

        _until(_ready, f"daemon on {self.url} to become healthy")

    def stop(self) -> None:
        proc = self.proc
        self.proc = None
        if proc is None:
            return
        try:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5.0)
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

        def _refused() -> bool:
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return False
            except OSError:
                return True

        _until(_refused, f"port {self.port} to close after daemon stop")


class _ScriptedHTTPServer:
    """Tiny local HTTP server returning scripted responses or dropping connections abruptly."""

    def __init__(self, steps: list[dict[str, Any]]) -> None:
        self.steps = list(steps)
        self.calls: list[tuple[str, str]] = []
        self._lock = threading.Lock()
        self._srv: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> str:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                pass

            def _handle(self, method: str) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                if length > 0:
                    self.rfile.read(length)
                with parent._lock:
                    parent.calls.append((method, self.path))
                    step = parent.steps.pop(0) if parent.steps else {"status": 200, "json": {"result": None}}
                if step.get("drop"):
                    self.close_connection = True
                    return
                status = int(step.get("status", 200))
                if "raw" in step:
                    body = step["raw"].encode("utf-8")
                    ctype = step.get("content_type", "text/html")
                else:
                    body = json.dumps(step.get("json", {})).encode("utf-8")
                    ctype = "application/json"
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self) -> None:  # noqa: N802
                self._handle("POST")

            def do_GET(self) -> None:  # noqa: N802
                self._handle("GET")

        ThreadingHTTPServer.allow_reuse_address = True
        self._srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self._thread.start()
        return f"http://127.0.0.1:{self._srv.server_address[1]}"

    def close(self) -> None:
        if self._srv is not None:
            self._srv.shutdown()
            self._srv.server_close()
            self._srv = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None


class TestWaitStoreRestart(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name) / "dasteam"
        self.home.mkdir()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("t")
        self.store.join_session(session_id="s-1", agent="Worker", topics=["t"], status="coding")
        self.store.declare_free(agent="Worker", free=0, session_id="s-1")

    def _start_daemon(self, port: int | None = None, *, token: str | None = None) -> _DaemonProcess:
        dp = _DaemonProcess(self.home, port or _free_port(), token=token)
        self.addCleanup(dp.stop)
        dp.start()
        return dp

    def test_real_daemon_restart_mid_wait_subprocess(self) -> None:
        """Real `bin/msg wait` survives a real daemon stop + downtime + restart on the same port."""
        daemon = self._start_daemon()
        env = _clean_env(self.home, url=daemon.url)
        proc = subprocess.Popen(
            [
                sys.executable,
                str(MSG_BIN),
                "--home",
                str(self.home),
                "--url",
                daemon.url,
                "--as",
                "Worker",
                "--session",
                "s-1",
                "--topic",
                "t",
                "wait",
                "--status",
                "waiting on restart",
                "--free",
                "0",
                "--debounce",
                "0",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(lambda: proc.poll() is None and (proc.kill(), proc.wait()))
        try:
            _until(lambda: self.store.active_listeners(session_id="s-1"), "msg wait to register listener")
            # Stop the daemon (drops active SSE/HTTP sockets -> RemoteDisconnected / ConnectionRefused)
            daemon.stop()
            # Keep store down briefly so msg wait experiences ConnectionRefused retries
            time.sleep(0.5)
            self.assertIsNone(proc.poll(), "msg wait exited during store outage")

            # Prune the old listener row to prove msg wait cleanly re-registers after restart
            with self.store._tx(write=True) as conn:
                conn.execute("DELETE FROM listeners WHERE session_id = 's-1'")

            # Restart a fresh daemon on the exact same port backed by the same SQLite DB
            daemon.start()
            _until(lambda: self.store.active_listeners(session_id="s-1"), "msg wait to re-register after restart")
            who_row = next(r for r in self.store.who(topic="t") if r["agent"] == "Worker")
            self.assertTrue(who_row["listening"])

            # Send actionable mail via the restarted daemon
            remote = RemoteStore(load_config(home=self.home, url=daemon.url, allow_unsafe_fs=True), daemon.url)
            remote.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="after-restart-msg")

            out, err = proc.communicate(timeout=DEADLINE_S)
            self.assertEqual(proc.returncode, 0, f"expected exit 0, got {proc.returncode}; stderr={err!r}")
            self.assertIn("after-restart-msg", out)
            self.assertNotIn("Traceback", err)
            # At most one disconnect notice + one reconnect notice (no stderr flooding)
            self.assertLessEqual(len([ln for ln in err.splitlines() if ln.strip()]), 2, err)
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

    def _rotate(self, daemon: _DaemonProcess, *, refused_s: float = 1.0) -> None:
        """Restart `daemon` with a new token; the clients' config gets it only after they were refused."""
        daemon.stop()
        daemon.token = "new-token"
        daemon.start()
        time.sleep(refused_s)
        (self.home / "config.toml").write_text('daemon_token = "new-token"\n', encoding="utf-8")

    def _client(self, cli: str, daemon: _DaemonProcess, *args: str, env_token: str | None = None) -> subprocess.Popen[str]:
        proc = subprocess.Popen(
            [sys.executable, str(ROOT / "bin" / cli), "--home", str(self.home), "--url", daemon.url, *args],
            env=_clean_env(self.home, token=env_token), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        )

        def end() -> None:
            if proc.poll() is None:
                proc.kill()
            proc.communicate()

        self.addCleanup(end)
        return proc

    def test_listeners_survive_a_token_change(self) -> None:
        """`msg wait` (token from the config, or from its environment), `queue wait` and `dasteam watch`
        started with the old token go on with the new one."""
        self.store.join_session(session_id="s-2", agent="Enver", topics=["t"], status="coding")
        self.store.declare_free(agent="Enver", free=0, session_id="s-2")
        self.store.join_session(session_id="s-3", agent="Watcher", topics=["t"], status="coding")
        job = self.store.submit_job(queue_name="default", who="Worker", team="t", prio="medium", manifest={
            "workspace": str(self.home), "shards": [{"id": "a", "kind": "task", "cmd": ["true"], "after": []}]})
        (self.home / "config.toml").write_text('daemon_token = "old-token"\n', encoding="utf-8")
        daemon = self._start_daemon(token="old-token")
        wait = ("--topic", "t", "wait", "--status", "waiting", "--free", "0", "--debounce", "0")
        procs = {
            "msg wait": self._client("msg", daemon, "--as", "Worker", "--session", "s-1", *wait),
            "msg wait (env)": self._client("msg", daemon, "--as", "Enver", "--session", "s-2", *wait,
                                           env_token="old-token"),
            "dasteam watch": self._client("dasteam", daemon, "watch", "--cli", "codex", "--as", "Watcher", "--topic",
                                          "t", "--session", "s-3", "--thread", "x", "--dry-run", "--debounce", "0"),
            "queue wait": self._client("queue", daemon, "wait", job["id"], "--slice", "60"),
        }
        for sid in ("s-1", "s-2", "s-3"):
            _until(lambda: self.store.active_listeners(session_id=sid), f"the listener of {sid}")
        time.sleep(1.5)  # `queue wait` leaves no trace in the store: let it read the job
        self._rotate(daemon)
        self.store.send_message(topic="t", sender="Lead", to=["Worker", "Enver", "Watcher"], kind="note", body="rotated")
        with self.store._tx(write=True) as conn:  # no dispatcher runs here to end the job
            conn.execute("UPDATE jobs SET state = 'done' WHERE id = ?", (job["id"],))
        for name in ("msg wait", "msg wait (env)", "queue wait"):
            with self.subTest(name):
                out, err = procs[name].communicate(timeout=DEADLINE_S)
                self.assertEqual(procs[name].returncode, 0, err)
                self.assertIn(job["id"] if name == "queue wait" else "rotated", out)
                self.assertIn("reconnected to store", err)
                self.assertNotIn("Traceback", err)
                self.assertNotIn("-token", out + err)
        watch = procs["dasteam watch"]
        assert watch.stdout is not None
        line = watch.stdout.readline()
        self.assertIn("1 new mailbox message(s) for Watcher", line, "" if line else watch.communicate(timeout=5.0)[1])
        watch.kill()  # a signal would wait for the end of its event stream
        _, err = watch.communicate(timeout=5.0)
        self.assertIn("reconnected to store", err)
        self.assertNotIn("Traceback", err)

    def test_a_refused_token_is_one_line(self) -> None:
        """A client that never reached the store with its token fails at once, with one line."""
        (self.home / "config.toml").write_text('daemon_token = "wrong-token"\n', encoding="utf-8")
        daemon = self._start_daemon(token="right-token")
        for proc in (self._client("msg", daemon, "--as", "Worker", "--session", "s-1", "--topic", "t", "wait",
                                  "--status", "w", "--free", "0"),
                     self._client("queue", daemon, "wait", "j1"),
                     self._client("dasteam", daemon, "watch", "--cli", "codex", "--as", "Worker", "--topic", "t",
                                  "--session", "s-1", "--thread", "x", "--dry-run")):
            _, err = proc.communicate(timeout=DEADLINE_S)
            self.assertEqual(proc.returncode, 69, err)
            self.assertEqual(len(err.splitlines()), 1, err)
            self.assertIn("unauthorized", err)

    def test_a_refusal_is_retried_for_a_bounded_time(self) -> None:
        from dasteam.msg import service
        from dasteam.util import StoreUnavailable, Unauthorized

        with redirect_stderr(io.StringIO()):
            b = service.WaitBackoff()
            with self.assertRaises(Unauthorized):
                b.on_error(Unauthorized("unauthorized"))
            b = service.WaitBackoff()
            b.on_error(StoreUnavailable("down"))
            b.on_error(Unauthorized("unauthorized"))
            with mock.patch.object(service, "REFUSED_RETRY_S", 0.0), self.assertRaises(Unauthorized):
                b.on_error(Unauthorized("unauthorized"))

    def test_real_daemon_restart_delivers_mail_sent_during_outage(self) -> None:
        """Mail written to the DB while the store daemon was down is delivered immediately on reconnect."""
        daemon = self._start_daemon()
        rcfg = load_config(home=self.home, url=daemon.url, allow_unsafe_fs=True)
        remote = RemoteStore(rcfg, daemon.url)
        out: dict[str, Any] = {}
        err_buf = io.StringIO()

        def _run() -> None:
            with redirect_stderr(err_buf):
                try:
                    out["res"] = wait_for_mail(
                        remote,
                        rcfg,
                        agent="Worker",
                        topics=["t"],
                        session_id="s-1",
                        debounce_s=0.0,
                        heartbeat_interval_s=0.5,
                        poll_interval_s=0.05,
                        timeout_s=DEADLINE_S,
                    )
                except BaseException as exc:
                    out["exc"] = exc

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        _until(lambda: self.store.active_listeners(session_id="s-1"), "wait_for_mail to register")
        daemon.stop()
        time.sleep(0.4)
        self.assertTrue(th.is_alive(), f"wait_for_mail died during outage: {out!r}")
        # Write mail directly while the daemon is down, then bring daemon back up.
        self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="during-outage")
        daemon.start()
        th.join(DEADLINE_S)
        self.assertFalse(th.is_alive(), "wait_for_mail hung after restart")
        self.assertNotIn("exc", out, f"unexpected exception: {out.get('exc')!r}")
        rc, batch = out["res"]
        self.assertEqual(rc, 0)
        self.assertEqual([m["body"] for m in batch["messages"]], ["during-outage"])
        self.assertNotIn("Traceback", err_buf.getvalue())

    def test_cmd_wait_retries_when_store_restarts_at_startup(self) -> None:
        """`bin/msg wait` started while the daemon is down waits for it to come up and delivers mail."""
        port = _free_port()
        url = f"http://127.0.0.1:{port}"
        env = _clean_env(self.home, url=url)
        proc = subprocess.Popen(
            [
                sys.executable,
                str(MSG_BIN),
                "--home",
                str(self.home),
                "--url",
                url,
                "--as",
                "Worker",
                "--session",
                "s-1",
                "--topic",
                "t",
                "wait",
                "--status",
                "waiting on startup",
                "--free",
                "0",
                "--debounce",
                "0",
                "--timeout",
                "15",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(lambda: proc.poll() is None and (proc.kill(), proc.wait()))
        try:
            time.sleep(0.4)
            self.assertIsNone(proc.poll(), "msg wait exited immediately when store was down at startup")
            daemon = self._start_daemon(port=port)
            _until(lambda: self.store.active_listeners(session_id="s-1"), "msg wait to connect and register")
            self.assertEqual(self.store.get_session(session_id="s-1")["status"], "waiting on startup")
            remote = RemoteStore(load_config(home=self.home, url=daemon.url, allow_unsafe_fs=True), daemon.url)
            remote.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="startup-ok")
            out, err = proc.communicate(timeout=DEADLINE_S)
            self.assertEqual(proc.returncode, 0, err)
            self.assertIn("startup-ok", out)
            self.assertNotIn("Traceback", err)
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

    def test_queued_wait_survives_daemon_restart(self) -> None:
        """A second `wait_for_mail` queued behind a live listener survives a daemon restart and takes over."""
        daemon = self._start_daemon()
        rcfg = load_config(home=self.home, url=daemon.url, allow_unsafe_fs=True)
        remote = RemoteStore(rcfg, daemon.url)
        self.store.register_listener(
            listener_id="first", agent="Worker", topics=["t"], session_id="s-1", host=host_name(), pid=os.getpid()
        )
        out: dict[str, Any] = {}
        err_buf = io.StringIO()

        def _run() -> None:
            with redirect_stderr(err_buf):
                try:
                    out["res"] = wait_for_mail(
                        remote,
                        rcfg,
                        agent="Worker",
                        topics=["t"],
                        session_id="s-1",
                        debounce_s=0.0,
                        heartbeat_interval_s=0.3,
                        poll_interval_s=0.05,
                        timeout_s=DEADLINE_S,
                    )
                except BaseException as exc:
                    out["exc"] = exc

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        _until(lambda: self.store.query_sql("SELECT 1 FROM listener_waiters"), "queued wait to register")
        daemon.stop()
        time.sleep(0.4)
        self.assertTrue(th.is_alive(), f"queued wait died during outage: {out!r}")
        daemon.start()
        self.store.unregister_listener(listener_id="first")
        _until(lambda: self.store.active_listeners(session_id="s-1"), "queued wait to take over after restart")
        remote.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="queued-after-restart")
        th.join(DEADLINE_S)
        self.assertNotIn("exc", out, f"unexpected exception: {out.get('exc')!r}")
        rc, batch = out["res"]
        self.assertEqual(rc, 0)
        self.assertEqual([m["body"] for m in batch["messages"]], ["queued-after-restart"])

    def test_transient_remote_disconnected_in_unread_and_heartbeat(self) -> None:
        """Direct `RemoteDisconnected` in `store.unread()` and `store.heartbeat_listener()` retries cleanly."""
        real_unread = self.store.unread
        unread_calls = 0

        def flaky_unread(**kw: Any) -> dict[str, Any]:
            nonlocal unread_calls
            unread_calls += 1
            if unread_calls <= 2:
                raise http.client.RemoteDisconnected("Remote end closed connection without response")
            if unread_calls == 3:
                self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="after-unread-blip")
            return real_unread(**kw)

        err_buf = io.StringIO()
        with mock.patch.object(self.store, "unread", side_effect=flaky_unread), redirect_stderr(err_buf):
            rc, batch = wait_for_mail(
                self.store,
                self.cfg,
                agent="Worker",
                topics=["t"],
                session_id="s-1",
                debounce_s=0.0,
                heartbeat_interval_s=60.0,
                poll_interval_s=0.02,
                timeout_s=DEADLINE_S,
            )
        self.assertEqual(rc, 0)
        self.assertEqual([m["body"] for m in batch["messages"]], ["after-unread-blip"])
        self.assertGreaterEqual(unread_calls, 3)
        self.assertNotIn("Traceback", err_buf.getvalue())

        # Now test transient RemoteDisconnected in heartbeat_listener
        real_hb = self.store.heartbeat_listener
        hb_calls = 0

        def flaky_hb(**kw: Any) -> dict[str, Any]:
            nonlocal hb_calls
            hb_calls += 1
            if hb_calls <= 2:
                raise http.client.RemoteDisconnected("Remote end closed connection without response")
            return real_hb(**kw)

        def _send_after_hb() -> None:
            _until(lambda: hb_calls >= 2, "two flaky heartbeats")
            time.sleep(0.1)
            self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="after-hb-blip")

        sender = threading.Thread(target=_send_after_hb, daemon=True)
        sender.start()
        err_buf2 = io.StringIO()
        with mock.patch.object(self.store, "heartbeat_listener", side_effect=flaky_hb), redirect_stderr(err_buf2):
            rc, batch = wait_for_mail(
                self.store,
                self.cfg,
                agent="Worker",
                topics=["t"],
                session_id="s-1",
                debounce_s=0.0,
                heartbeat_interval_s=0.05,
                poll_interval_s=0.02,
                timeout_s=DEADLINE_S,
            )
        sender.join(DEADLINE_S)
        self.assertEqual(rc, 0)
        self.assertEqual([m["body"] for m in batch["messages"]], ["after-hb-blip"])
        self.assertNotIn("Traceback", err_buf2.getvalue())

    def test_remote_store_classifies_transient_vs_permanent_http_errors(self) -> None:
        """502/503/504 and socket drops raise StoreUnavailable (subclass of RuntimeError); 401/403 do not."""
        from dasteam.util import StoreUnavailable

        srv = _ScriptedHTTPServer([
            {"drop": True},
            {"status": 502, "raw": "<html>502 Bad Gateway</html>"},
            {"status": 503, "raw": "Service Unavailable"},
            {"status": 503, "json": {"error": "database locked", "error_type": "busy"}},
            {"status": 504, "raw": "Gateway Timeout"},
            {"status": 401, "json": {"error": "unauthorized"}},
            {"status": 403, "json": {"error": "forbidden"}},
            {"status": 400, "json": {"error": "bad arg", "error_type": "usage"}},
            {"status": 200, "json": {"result": {"ok": True}}},
        ])
        self.addCleanup(srv.close)
        url = srv.start()
        remote = RemoteStore(DasteamConfig(home=self.home, url=url), url)

        # Transient errors
        with self.assertRaises(StoreUnavailable):
            remote.list_topics()  # drop -> RemoteDisconnected
        with self.assertRaises(StoreUnavailable):
            remote.list_topics()  # 502 HTML
        with self.assertRaises(StoreUnavailable):
            remote.list_topics()  # 503 plain text
        with self.assertRaises(StoreBusy):
            remote.list_topics()  # 503 busy JSON
        with self.assertRaises(StoreUnavailable):
            remote.list_topics()  # 504 plain text

        # Permanent errors must NOT be StoreUnavailable
        with self.assertRaises(RuntimeError) as cm401:
            remote.list_topics()
        self.assertNotIsInstance(cm401.exception, StoreUnavailable)
        self.assertIn("unauthorized", str(cm401.exception))

        with self.assertRaises(RuntimeError) as cm403:
            remote.list_topics()
        self.assertNotIsInstance(cm403.exception, StoreUnavailable)
        self.assertIn("forbidden", str(cm403.exception))

        with self.assertRaises(UsageError):
            remote.list_topics()

        self.assertEqual(remote.list_topics(), {"ok": True})

        # Dead port -> StoreUnavailable (also subclasses RuntimeError)
        dead_url = f"http://127.0.0.1:{_free_port()}"
        dead_remote = RemoteStore(DasteamConfig(home=self.home, url=dead_url), dead_url)
        with self.assertRaises(StoreUnavailable) as cm_refused:
            dead_remote.list_topics()
        self.assertIsInstance(cm_refused.exception, RuntimeError)

    def test_permanent_errors_fail_fast_in_wait(self) -> None:
        """HTTP 401/403, UsageError, and replaced session fail fast instead of spinning."""
        # 1. HTTP 401 auth failure against a real token-protected daemon
        daemon = self._start_daemon(token="secret-token")
        bad_cfg = load_config(home=self.home, url=daemon.url, allow_unsafe_fs=True)
        bad_cfg.daemon_token = "wrong-token"
        bad_remote = RemoteStore(bad_cfg, daemon.url)
        t0 = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "unauthorized"):
            wait_for_mail(
                bad_remote,
                bad_cfg,
                agent="Worker",
                topics=["t"],
                session_id="s-1",
                timeout_s=10.0,
                poll_interval_s=0.05,
            )
        self.assertLess(time.monotonic() - t0, 2.0)

        # 2. HTTP 403 from scripted server fails fast on first attempt (only 1 call)
        srv403 = _ScriptedHTTPServer([{"status": 403, "json": {"error": "forbidden"}}])
        self.addCleanup(srv403.close)
        url403 = srv403.start()
        r403 = RemoteStore(DasteamConfig(home=self.home, url=url403), url403)
        t0 = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "forbidden"):
            wait_for_mail(r403, self.cfg, agent="Worker", topics=["t"], session_id="s-1", timeout_s=10.0)
        self.assertLess(time.monotonic() - t0, 2.0)
        self.assertEqual(len(srv403.calls), 1)

        # 3. Replaced session fails fast with UsageError
        self.store.join_session(session_id="s-2", agent="Worker", topics=["t"], status="new join")
        t0 = time.monotonic()
        with self.assertRaisesRegex(UsageError, "replaced"):
            wait_for_mail(self.store, self.cfg, agent="Worker", topics=["t"], session_id="s-1", timeout_s=10.0)
        self.assertLess(time.monotonic() - t0, 2.0)

    def test_session_replaced_during_outage_fails_fast_on_reconnect(self) -> None:
        """If a session is replaced while the store daemon is restarting, reconnect fails fast with UsageError."""
        daemon = self._start_daemon()
        rcfg = load_config(home=self.home, url=daemon.url, allow_unsafe_fs=True)
        remote = RemoteStore(rcfg, daemon.url)
        out: dict[str, Any] = {}
        err_buf = io.StringIO()

        def _run() -> None:
            with redirect_stderr(err_buf):
                try:
                    out["res"] = wait_for_mail(
                        remote,
                        rcfg,
                        agent="Worker",
                        topics=["t"],
                        session_id="s-1",
                        debounce_s=0.0,
                        heartbeat_interval_s=0.3,
                        poll_interval_s=0.05,
                        retry_initial_s=0.05,
                        retry_max_s=0.2,
                        timeout_s=DEADLINE_S,
                    )
                except BaseException as exc:
                    out["exc"] = exc

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        _until(lambda: self.store.active_listeners(session_id="s-1"), "listener registered before outage")
        daemon.stop()
        time.sleep(0.3)
        self.assertTrue(th.is_alive())
        # Replace the session while the daemon is down, then restart the daemon.
        self.store.join_session(session_id="s-new", agent="Worker", topics=["t"], status="replaced")
        daemon.start()
        th.join(DEADLINE_S)
        self.assertFalse(th.is_alive(), "wait_for_mail hung after session replacement during outage")
        self.assertIsInstance(out.get("exc"), UsageError)
        self.assertIn("replaced", str(out.get("exc")))

    def test_backoff_schedule_and_single_notice(self) -> None:
        """WaitBackoff caps exponential delays, resets on success, stays quiet on StoreBusy, and avoids spam."""
        from dasteam.msg.service import WaitBackoff
        from dasteam.util import StoreUnavailable

        err_buf = io.StringIO()
        b = WaitBackoff(initial_s=0.25, max_s=5.0)
        with redirect_stderr(err_buf):
            # StoreBusy alone does not log "store unreachable", still backs off and resets.
            self.assertEqual(b.on_error(StoreBusy("locked")), 0.25)
            self.assertEqual(b.on_error(StoreBusy("locked")), 0.5)
            self.assertEqual(err_buf.getvalue(), "")
            b.on_success()
            self.assertEqual(err_buf.getvalue(), "")

            delays = [b.on_error(StoreUnavailable("connection refused")) for _ in range(7)]
            self.assertEqual(delays, [0.25, 0.5, 1.0, 2.0, 4.0, 5.0, 5.0])
            self.assertEqual(len(err_buf.getvalue().splitlines()), 1)
            self.assertIn("store unreachable", err_buf.getvalue())

            b.on_success()
            lines = err_buf.getvalue().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertIn("reconnected to store", lines[1])
            self.assertEqual(b.on_error(StoreUnavailable("again")), 0.25)

    def test_timeout_and_sigterm_while_disconnected(self) -> None:
        """`--timeout` and `SIGTERM` while disconnected exit promptly with no traceback."""
        dead_url = f"http://127.0.0.1:{_free_port()}"
        rcfg = load_config(home=self.home, url=dead_url, allow_unsafe_fs=True)
        dead_remote = RemoteStore(rcfg, dead_url)

        # 1. Timeout while disconnected
        err_buf = io.StringIO()
        t0 = time.monotonic()
        with redirect_stderr(err_buf):
            rc, res = wait_for_mail(
                dead_remote,
                rcfg,
                agent="Worker",
                topics=["t"],
                session_id="s-1",
                timeout_s=0.35,
                poll_interval_s=0.05,
            )
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 2)
        self.assertEqual(res["messages"], [])
        self.assertGreaterEqual(elapsed, 0.3)
        self.assertLess(elapsed, 2.5)
        self.assertNotIn("Traceback", err_buf.getvalue())

        # 2. SIGTERM to real `bin/msg wait` subprocess while disconnected mid-wait
        daemon = self._start_daemon()
        env = _clean_env(self.home, url=daemon.url)
        proc = subprocess.Popen(
            [
                sys.executable,
                str(MSG_BIN),
                "--home",
                str(self.home),
                "--url",
                daemon.url,
                "--as",
                "Worker",
                "--session",
                "s-1",
                "--topic",
                "t",
                "wait",
                "--status",
                "waiting for sigterm",
                "--free",
                "0",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(lambda: proc.poll() is None and (proc.kill(), proc.wait()))
        try:
            _until(lambda: self.store.active_listeners(session_id="s-1"), "msg wait to register before outage")
            daemon.stop()
            time.sleep(0.4)
            self.assertIsNone(proc.poll(), "msg wait crashed before SIGTERM")
            t0 = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            _, err = proc.communicate(timeout=3.0)
            self.assertLess(time.monotonic() - t0, 2.5)
            self.assertEqual(proc.returncode, 130, err)
            self.assertNotIn("Traceback", err)
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
