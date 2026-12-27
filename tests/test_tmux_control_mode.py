# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Tmux control-mode event watcher (#6515 part B / #6680): event-driven pane change detection
across attached and unattached sessions, zero idle polling when control mode is active,
confirmation-interval semantics, unresponsive tracking, non-control attached client counting,
and clean teardown/reconnect."""

from __future__ import annotations

import inspect
import os
import pty
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import suppress
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.managed.bridge import SCREEN_MIN_INTERVAL_S, UNRESPONSIVE_LOOKS, Bridge
from dasteam.managed.team import Managed, state_name
from dasteam.managed.tmux import Pane, Tmux
from dasteam.store.db import LocalStore

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "screens"
HAS_TMUX = shutil.which("tmux") is not None

_PANE_DRIVER = """\
import os, sys, time
from pathlib import Path

cmd_dir = Path(sys.argv[1])
ready = cmd_dir / "ready"
next_file = cmd_dir / "next.txt"
append_file = cmd_dir / "append.txt"
quit_file = cmd_dir / "quit"

initial = cmd_dir / "initial.txt"
if initial.exists():
    sys.stdout.write("\\x1b[2J\\x1b[H" + initial.read_text(encoding="utf-8"))
    sys.stdout.flush()
ready.write_text(str(os.getpid()), encoding="utf-8")

while not quit_file.exists():
    if next_file.exists():
        text = next_file.read_text(encoding="utf-8")
        try:
            next_file.unlink()
        except FileNotFoundError:
            pass
        sys.stdout.write("\\x1b[2J\\x1b[H" + text)
        sys.stdout.flush()
    elif append_file.exists():
        text = append_file.read_text(encoding="utf-8")
        try:
            append_file.unlink()
        except FileNotFoundError:
            pass
        sys.stdout.write(text)
        sys.stdout.flush()
    time.sleep(0.05)
"""


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def _bridge_kwargs(**extra: Any) -> dict[str, Any]:
    params = inspect.signature(Bridge.__init__).parameters
    return {k: v for k, v in extra.items() if k in params}


class TestAttachedExcludesControlClientsUnit(unittest.TestCase):
    def test_panes_excludes_control_mode_clients_from_attached_count(self) -> None:
        pane_rows = "\n".join([
            "|".join(("Saturn", "0", "", "101", "1700000000", "1", "", "900", "")),
            "|".join(("Mars", "0", "", "102", "1700000000", "2", "", "900", "")),
            "|".join(("Venus", "0", "", "103", "1700000000", "0", "", "900", "")),
        ]) + "\n"
        client_rows = "\n".join([
            "Saturn|1",
            "Mars|1",
            "Mars|0",
        ]) + "\n"

        seen_formats: list[str] = []

        def fake_run(self_tmux: Tmux, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
            if "-F" in args:
                seen_formats.append(args[args.index("-F") + 1])
            if args and args[0] == "list-panes":
                return subprocess.CompletedProcess(list(args), 0, pane_rows, "")
            if args and args[0] == "list-clients":
                return subprocess.CompletedProcess(list(args), 0, client_rows, "")
            return subprocess.CompletedProcess(list(args), 1, "", "unexpected")

        tmux = Tmux(socket="dasteam-test", env={})
        with mock.patch.object(Tmux, "socket_path", return_value=Path(__file__)), \
                mock.patch.object(Tmux, "run", autospec=True, side_effect=fake_run):
            panes = tmux.panes()
        self.assertEqual(panes["Saturn"].attached, 0)
        self.assertEqual(panes["Mars"].attached, 1)
        self.assertEqual(panes["Venus"].attached, 0)
        for fmt in seen_formats:
            self.assertNotIn("\t", fmt)


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestTmuxControlModeBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.home = self.base / "home"
        self.home.mkdir()
        self.tmuxdir = self.base / "t"
        self.tmuxdir.mkdir()
        self.cmds = self.base / "cmds"
        self.cmds.mkdir()
        self.driver = self.base / "pane_driver.py"
        self.driver.write_text(_PANE_DRIVER, encoding="utf-8")

        env = {k: v for k, v in os.environ.items() if not k.startswith(("DASTEAM_", "TMUX", "CLAUDE", "CODEX"))}
        env.update(
            TMUX_TMPDIR=str(self.tmuxdir),
            HOME=str(self.base),
            DASTEAM_ALLOW_UNSAFE_FS="1",
            TERM="xterm-256color",
        )
        self.env = env
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("alpha")
        self.tmux = Tmux(socket="dasteam-alpha", env=self.env)
        self.mg = Managed(self.store, self.cfg, topic="alpha", tmux=self.tmux, host="h1", env=self.env)
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam-alpha", bridge_token="tok")
        self._active_bridges: list[tuple[Bridge, threading.Thread]] = []

    def tearDown(self) -> None:
        for bridge, thread in self._active_bridges:
            bridge.stop.set()
            thread.join(timeout=8.0)
        for qdir in self.cmds.iterdir():
            if qdir.is_dir():
                with suppress(OSError):
                    (qdir / "quit").write_text("1", encoding="utf-8")
        running = [p.pid for p in self.tmux.panes().values() if not p.dead and p.pid]
        self.tmux.kill_server()
        for pid in running:
            with suppress(OSError):
                os.killpg(pid, signal.SIGKILL)
        self.store.close()
        self.tmp.cleanup()

    def _add_member(self, name: str, *, cli: str = "agy", listening: bool = True) -> None:
        self.store.add_managed_member(topic="alpha", name=name, cli=cli, role="developer", cwd=str(self.home))
        sid = f"sess-{name.lower()}"
        self.store.join_session(session_id=sid, agent=name, topics=["alpha"], role="developer", cli=cli)
        if listening:
            self.store.register_listener(
                listener_id=f"l-{name.lower()}", agent=name, topics=["alpha"], session_id=sid, pid=os.getpid()
            )

    def _spawn_pane(self, name: str, initial_text: str, *, width: int = 120, height: int = 40) -> Path:
        cdir = self.cmds / name
        cdir.mkdir(parents=True, exist_ok=True)
        for f in ("ready", "next.txt", "append.txt", "quit"):
            with suppress(FileNotFoundError):
                (cdir / f).unlink()
        (cdir / "initial.txt").write_text(initial_text, encoding="utf-8")
        self.tmux.run(
            "new-session", "-d", "-s", name, "-c", str(self.home),
            "-x", str(width), "-y", str(height),
            "--", sys.executable, str(self.driver), str(cdir),
        )
        self._wait_for(f"pane driver {name} ready", lambda: (cdir / "ready").exists(), timeout=10.0)
        return cdir

    def _write_pane(self, name: str, text: str, *, append: bool = False) -> None:
        cdir = self.cmds / name
        target = cdir / ("append.txt" if append else "next.txt")
        tmp = cdir / ".tmp.txt"
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, target)

    def _start_bridge(self, *, interval_s: float = 0.2, screen_interval_s: float = 120.0,
                      screen_settle_s: float = 0.15,
                      screen_min_interval_s: float | None = None) -> tuple[Bridge, threading.Thread]:
        extra: dict[str, Any] = {"screen_settle_s": screen_settle_s}
        if screen_min_interval_s is not None:
            extra["screen_min_interval_s"] = screen_min_interval_s
        kwargs = _bridge_kwargs(**extra)
        bridge = Bridge(
            self.store, self.cfg, managed=self.mg,
            interval_s=interval_s, screen_interval_s=screen_interval_s,
            publish_host_service=False, **kwargs,
        )
        thread = threading.Thread(target=bridge.run_publisher, name="test-bridge-pub", daemon=True)
        thread.start()
        self._active_bridges.append((bridge, thread))
        return bridge, thread

    def _published(self) -> dict[str, Any] | None:
        svcs = self.store.current_services(prefix=state_name("h1", "alpha"))
        return svcs[0] if svcs else None

    def _control_clients(self) -> list[tuple[str, str]]:
        p = self.tmux.run("list-clients", "-F", "#{client_session}|#{client_control_mode}", check=False)
        if p.returncode != 0:
            return []
        out: list[tuple[str, str]] = []
        for line in p.stdout.splitlines():
            parts = line.split("|")
            if len(parts) == 2 and parts[1] == "1":
                out.append((parts[0], parts[1]))
        return out

    def _wait_for(self, what: str, pred: Any, *, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pred():
                return
            time.sleep(0.05)
        self.fail(f"timed out waiting for: {what}")

    def test_event_driven_detection_in_unattached_session(self) -> None:
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=True)
        self._add_member("Mars", cli="agy", listening=True)
        self._spawn_pane("Saturn", _fixture("agy_idle.txt"))
        self._spawn_pane("Mars", _fixture("agy_idle.txt"))

        self._start_bridge(interval_s=0.2, screen_interval_s=120.0)
        self._wait_for("initial published state", lambda: self._published() is not None, timeout=5.0)
        self._wait_for("control-mode client attached", lambda: bool(self._control_clients()), timeout=5.0)

        # Pick the session the control-mode client is NOT attached to (strictly unattached!).
        attached_sess = self._control_clients()[0][0]
        target = "Mars" if attached_sess == "Saturn" else "Saturn"
        self.assertEqual(self.tmux.panes()[target].attached, 0)

        # Trigger a permission prompt in the unattached session while screen_interval_s is 120s.
        t0 = time.monotonic()
        self._write_pane(target, _fixture("agy_permission_command.txt"))
        self._wait_for(
            f"{target} permission prompt detected within 5s despite 120s screen_interval_s",
            lambda: ((self._published() or {}).get("screens") or {}).get(target, {}).get("state") == "permission",
            timeout=5.0,
        )
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 5.0)
        entry = (self._published() or {})["screens"][target]
        self.assertEqual(entry["looks"], 1)

    def test_zero_idle_polling_when_control_mode_active(self) -> None:
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=True)
        self._spawn_pane("Saturn", _fixture("agy_idle.txt"))

        orig_screen = self.tmux.screen
        calls: list[str] = []

        def counted_screen(name: str) -> str | None:
            calls.append(name)
            return orig_screen(name)

        with mock.patch.object(self.tmux, "screen", side_effect=counted_screen):
            self._start_bridge(interval_s=0.1, screen_interval_s=0.4)
            self._wait_for("control-mode client attached", lambda: bool(self._control_clients()), timeout=5.0)
            self._wait_for("initial screen check completed", lambda: len(calls) >= 1, timeout=5.0)
            time.sleep(0.35)
            baseline = len(calls)
            # Wait > 3x screen_interval_s with an idle pane and live listener: must do ZERO polling!
            time.sleep(1.5)
            self.assertEqual(
                len(calls), baseline,
                f"expected zero idle capture-pane calls while control mode is active, got {len(calls) - baseline} extra",
            )

    def test_prompt_answered_clears_immediately_and_unanswered_confirms_at_interval(self) -> None:
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=True)
        self._spawn_pane("Saturn", _fixture("agy_idle.txt"))

        # Confirmation interval 1.5s; settle 0.15s; min event interval 0.25s (scaled with 1.5s confirm).
        self._start_bridge(interval_s=0.1, screen_interval_s=1.5, screen_settle_s=0.15, screen_min_interval_s=0.25)
        self._wait_for("control-mode client attached", lambda: bool(self._control_clients()), timeout=5.0)
        self._wait_for("initial state published", lambda: self._published() is not None, timeout=5.0)

        # Part A: Prompt appears -> looks=1 promptly -> answered within interval -> clears immediately, never hits looks=2.
        self._write_pane("Saturn", _fixture("agy_permission_command.txt"))
        self._wait_for(
            "Saturn permission looks=1",
            lambda: ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("looks") == 1,
            timeout=4.0,
        )
        self._write_pane("Saturn", _fixture("agy_idle.txt"))
        self._wait_for(
            "Saturn permission cleared immediately on answer",
            lambda: "Saturn" not in ((self._published() or {}).get("screens") or {}),
            timeout=4.0,
        )

        # Part B: Prompt appears -> minor redraw before interval must NOT jump looks to 2 -> after interval confirms looks=2.
        self._write_pane("Saturn", _fixture("agy_permission_command.txt"))
        self._wait_for(
            "Saturn permission looks=1 (part B)",
            lambda: ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("looks") == 1,
            timeout=4.0,
        )
        t_seen = time.monotonic()
        # Trigger another tmux event while the same prompt stays on screen (e.g. slight redraw).
        self._write_pane("Saturn", _fixture("agy_permission_command.txt"))
        time.sleep(0.45)
        if time.monotonic() - t_seen < 1.3:
            cur = ((self._published() or {}).get("screens") or {}).get("Saturn", {})
            self.assertEqual(cur.get("looks"), 1, f"intermediate event prematurely bumped looks: {cur}")

        # Once screen_interval_s elapses, scheduled confirmation bumps looks to 2!
        self._wait_for(
            "Saturn permission confirmed looks=2 after interval",
            lambda: ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("looks") == 2,
            timeout=5.0,
        )

    def test_unresponsive_reaches_threshold_without_listener(self) -> None:
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=False)
        self._spawn_pane("Saturn", "Frozen unrecognised TUI frame\nwaiting forever\n")

        self._start_bridge(interval_s=0.1, screen_interval_s=0.45, screen_settle_s=0.1)
        self._wait_for("control-mode client attached", lambda: bool(self._control_clients()), timeout=5.0)
        self._wait_for(
            "Saturn marked unresponsive after UNRESPONSIVE_LOOKS unchanged looks",
            lambda: (
                ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("state") == "unresponsive"
                and ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("looks") == UNRESPONSIVE_LOOKS
            ),
            timeout=6.0,
        )

        # New output clears unresponsive promptly via control-mode event.
        self._write_pane("Saturn", "Now producing output again\n")
        self._wait_for(
            "Saturn unresponsive cleared on new output",
            lambda: "Saturn" not in ((self._published() or {}).get("screens") or {}),
            timeout=4.0,
        )

    def test_control_mode_does_not_inflate_attached_or_shrink_window(self) -> None:
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=True)
        self._spawn_pane("Saturn", _fixture("agy_idle.txt"), width=120, height=40)

        self._start_bridge(interval_s=0.1, screen_interval_s=120.0)
        self._wait_for("control-mode client attached", lambda: bool(self._control_clients()), timeout=5.0)

        # Control client attached, yet Pane.attached MUST be 0 and window size MUST stay 120x40.
        self.assertEqual(self.tmux.panes()["Saturn"].attached, 0)
        size = self.tmux.run("display-message", "-p", "-t", "=Saturn:", "#{window_width}x#{window_height}").stdout.strip()
        self.assertEqual(size, "120x40")

        # Attach a real non-control PTY client -> Pane.attached MUST become 1, then return to 0 on detach.
        mfd, sfd = pty.openpty()
        real = subprocess.Popen(
            self.tmux.attach_argv("Saturn"),
            env=self.env, stdin=sfd, stdout=sfd, stderr=sfd, close_fds=True,
        )
        os.close(sfd)
        try:
            self._wait_for("real client reflected as attached=1", lambda: self.tmux.panes()["Saturn"].attached == 1, timeout=5.0)
        finally:
            real.terminate()
            try:
                real.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                real.kill()
                real.wait(timeout=5.0)
            os.close(mfd)
        self._wait_for("attached returns to 0 after real client detaches", lambda: self.tmux.panes()["Saturn"].attached == 0, timeout=5.0)

    def test_clean_teardown_zero_session_start_and_server_restart_reconnect(self) -> None:
        # Part A: Start tmux server with 0 sessions -> bridge runs cleanly -> add session -> control mode connects.
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=True)
        bridge, thread = self._start_bridge(interval_s=0.15, screen_interval_s=120.0)
        self._wait_for("initial empty-server state published", lambda: self._published() is not None, timeout=5.0)
        self.assertEqual(self._control_clients(), [])

        self._spawn_pane("Saturn", _fixture("agy_idle.txt"))
        self._wait_for("control-mode client attached after first session created", lambda: bool(self._control_clients()), timeout=5.0)
        self._write_pane("Saturn", _fixture("agy_permission_command.txt"))
        self._wait_for(
            "prompt detected after 0-session startup",
            lambda: ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("state") == "permission",
            timeout=5.0,
        )

        # Part B: Kill and restart server -> control mode reconnects cleanly and detects new prompt.
        self.tmux.kill_server()
        self._wait_for("bridge reports server down", lambda: not (self._published() or {}).get("server", True), timeout=5.0)
        self.tmux.start_server()
        self._spawn_pane("Saturn", _fixture("agy_idle.txt"))
        self._wait_for("control-mode client reconnected after server restart", lambda: bool(self._control_clients()), timeout=5.0)
        self._write_pane("Saturn", _fixture("agy_login.txt"))
        self._wait_for(
            "login prompt detected after server restart reconnect",
            lambda: ((self._published() or {}).get("screens") or {}).get("Saturn", {}).get("state") == "login",
            timeout=5.0,
        )

        # Part C: Clean teardown exits control-mode child with zero leftover control clients.
        bridge.stop.set()
        thread.join(timeout=8.0)
        self.assertFalse(thread.is_alive(), "publisher thread did not stop cleanly")
        self._wait_for("control-mode client exited on bridge stop", lambda: not self._control_clients(), timeout=5.0)

    def test_real_tmux_busy_pane_rate_limit_and_zero_event_store_calls(self) -> None:
        self.tmux.start_server()
        self._add_member("Saturn", cli="agy", listening=True)
        self._spawn_pane("Saturn", _fixture("agy_idle.txt"))

        bridge, _thread = self._start_bridge(
            interval_s=0.5,
            screen_interval_s=120.0,
            screen_settle_s=0.1,
            screen_min_interval_s=1.0,
        )
        self._wait_for("control-mode client attached", lambda: bool(self._control_clients()), timeout=5.0)
        self._wait_for("initial state published", lambda: self._published() is not None, timeout=5.0)
        time.sleep(0.25)

        screen_calls: list[tuple[float, str]] = []
        event_store_calls: list[str] = []
        in_event_look = threading.local()

        orig_screen = self.tmux.screen
        orig_look = bridge.look_screens
        orig_list_members = self.store.list_managed_members
        orig_who = self.store.who

        def counted_screen(name: str) -> str | None:
            screen_calls.append((time.monotonic(), name))
            return orig_screen(name)

        def wrapped_look(*args: Any, **kwargs: Any) -> dict[str, dict[str, Any]]:
            only = kwargs.get("only")
            prev = getattr(in_event_look, "active", False)
            if only is not None:
                in_event_look.active = True
            try:
                return orig_look(*args, **kwargs)
            finally:
                in_event_look.active = prev

        def counted_members(*args: Any, **kwargs: Any) -> Any:
            if getattr(in_event_look, "active", False):
                event_store_calls.append("list_managed_members")
            return orig_list_members(*args, **kwargs)

        def counted_who(*args: Any, **kwargs: Any) -> Any:
            if getattr(in_event_look, "active", False):
                event_store_calls.append("who")
            return orig_who(*args, **kwargs)

        with mock.patch.object(self.tmux, "screen", side_effect=counted_screen), \
                mock.patch.object(bridge, "look_screens", side_effect=wrapped_look), \
                mock.patch.object(self.store, "list_managed_members", side_effect=counted_members), \
                mock.patch.object(self.store, "who", side_effect=counted_who):
            t_end = time.monotonic() + 2.5
            tick = 0
            while time.monotonic() < t_end:
                tick += 1
                self._write_pane("Saturn", f"busy tick {tick}\n", append=True)
                time.sleep(0.05)

        self.assertGreaterEqual(len(screen_calls), 1, "expected at least one event-driven look during busy output")
        self.assertLessEqual(
            len(screen_calls), 4,
            f"expected at most 4 looks over 2.5s with 1.0s min interval, got {len(screen_calls)}",
        )
        self.assertEqual(
            event_store_calls, [],
            f"expected zero store calls on event path look_screens(only=...), got {event_store_calls}",
        )


class _CountingStore:
    """Transparent proxy around LocalStore that records every store method call."""

    def __init__(self, inner: LocalStore) -> None:
        self._inner = inner
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._inner, name)
        if not callable(attr):
            return attr

        def wrapped(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            return attr(*args, **kwargs)

        return wrapped


class _FakeWatcher:
    """Deterministic control-mode watcher stub for exact 60 s timeline tests."""

    def __init__(self, seen: set[str]) -> None:
        self.connected = True
        self.socket_path = Path("/tmp/fake-tmux.sock")
        self._seen = set(seen)
        self._changed: set[str] = set()
        self._removed: set[str] = set()
        self._structural = False

    def ensure_connected(self) -> bool:
        return True

    def stop(self) -> None:
        self.connected = False

    def emit(
        self,
        *,
        changed: set[str] | None = None,
        removed: set[str] | None = None,
        structural: bool = False,
        seen: set[str] | None = None,
    ) -> None:
        if changed:
            self._changed.update(changed)
        if removed:
            self._removed.update(removed)
        if structural:
            self._structural = True
        if seen is not None:
            self._seen = set(seen)

    def drain(self) -> tuple[frozenset[str], frozenset[str], bool, frozenset[str]]:
        out = (frozenset(self._changed), frozenset(self._removed), self._structural, frozenset(self._seen))
        self._changed.clear()
        self._removed.clear()
        self._structural = False
        return out


class TestTmuxControlModeRateLimitAndRosterCache(unittest.TestCase):
    """Deterministic 60 s busy-pane rate limiting (Venus #92992) and zero event-path store calls."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.home.mkdir()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.raw_store = LocalStore(self.cfg)
        self.raw_store.create_topic("alpha")
        self.raw_store.create_managed_team(host="h1", topic="alpha", socket="dasteam-alpha", bridge_token="tok")
        self.raw_store.add_managed_member(topic="alpha", name="Saturn", cli="agy", role="developer", cwd=str(self.home))
        self.raw_store.join_session(session_id="s-saturn", agent="Saturn", topics=["alpha"], role="developer", cli="agy")
        self.raw_store.register_listener(
            listener_id="l-saturn", agent="Saturn", topics=["alpha"], session_id="s-saturn", pid=os.getpid()
        )
        self.store = _CountingStore(self.raw_store)
        self.tmux = mock.Mock(spec=Tmux)
        self.tmux.socket = "dasteam-alpha"
        self.tmux.socket_path.return_value = Path("/tmp/fake-tmux.sock")
        self.tmux.running.return_value = True
        self.panes: dict[str, Pane] = {"Saturn": Pane("Saturn", False, None, 101, 1.0, 0)}
        self.tmux.panes.side_effect = lambda: dict(self.panes)
        self.screens_text: dict[str, str] = {"Saturn": _fixture("agy_idle.txt")}
        self.look_log: list[tuple[float, str]] = []
        self.clock = [1000.0]

        def fake_screen(name: str) -> str | None:
            self.look_log.append((self.clock[0], name))
            return self.screens_text.get(name)

        self.tmux.screen.side_effect = fake_screen
        self.mg = Managed(self.store, self.cfg, topic="alpha", tmux=self.tmux, host="h1")

    def tearDown(self) -> None:
        self.raw_store.close()
        self.tmp.cleanup()

    def _make_bridge(self, **extra: Any) -> tuple[Bridge, _FakeWatcher]:
        kwargs = _bridge_kwargs(**extra)
        with mock.patch("dasteam.managed.bridge.now_ts", side_effect=lambda: self.clock[0]):
            bridge = Bridge(
                self.store, self.cfg, managed=self.mg,
                interval_s=2.0, screen_interval_s=120.0, screen_settle_s=1.0,
                publish_host_service=False, **kwargs,
            )
            watcher = _FakeWatcher({"Saturn"})
            with mock.patch.object(bridge, "_sync_watcher"):
                bridge.publish(use_watcher=True)
            bridge._watcher = watcher
            bridge.publish(use_watcher=True)
        return bridge, watcher

    def test_busy_pane_60s_rate_limit_and_zero_event_path_store_calls(self) -> None:
        self.assertEqual(SCREEN_MIN_INTERVAL_S, 10.0)
        bridge, watcher = self._make_bridge()
        self.look_log.clear()
        self.store.calls.clear()

        event_look_store_calls: list[str] = []
        non_heartbeat_store_calls: list[tuple[float, list[str]]] = []
        orig_look = bridge.look_screens

        def wrapped_look(*args: Any, **kwargs: Any) -> dict[str, dict[str, Any]]:
            only = kwargs.get("only")
            start = len(self.store.calls)
            res = orig_look(*args, **kwargs)
            if only is not None:
                event_look_store_calls.extend(self.store.calls[start:])
            return res

        def step_to(target_ts: float) -> None:
            while True:
                wait_s = bridge._next_publisher_wait()
                wake_ts = self.clock[0] + wait_s
                if wake_ts >= target_ts - 1e-9:
                    break
                self.clock[0] = wake_ts
                is_hb = bridge._last_state_publish is None or (wake_ts - bridge._last_state_publish) >= bridge.interval_s
                before_calls = len(self.store.calls)
                before_screens = dict(bridge._screens)
                bridge.publish(use_watcher=True)
                if not is_hb and bridge._screens == before_screens:
                    delta = self.store.calls[before_calls:]
                    if delta:
                        non_heartbeat_store_calls.append((wake_ts, delta))
            self.clock[0] = target_ts
            is_hb = bridge._last_state_publish is None or (target_ts - bridge._last_state_publish) >= bridge.interval_s
            before_calls = len(self.store.calls)
            before_screens = dict(bridge._screens)
            bridge.publish(use_watcher=True)
            if not is_hb and bridge._screens == before_screens:
                delta = self.store.calls[before_calls:]
                if delta:
                    non_heartbeat_store_calls.append((target_ts, delta))

        with mock.patch("dasteam.managed.bridge.now_ts", side_effect=lambda: self.clock[0]), \
                mock.patch.object(bridge, "_sync_watcher"), \
                mock.patch.object(bridge, "look_screens", side_effect=wrapped_look):
            # One pane changing every 0.5 s for 60.0 s (120 changes).
            for i in range(1, 121):
                t = 1000.0 + i * 0.5
                self.screens_text["Saturn"] = f"working spinner frame {i}\n"
                watcher.emit(changed={"Saturn"})
                step_to(t)

            busy_looks = list(self.look_log)
            self.assertGreaterEqual(len(busy_looks), 1)
            self.assertLessEqual(
                len(busy_looks), 7,
                f"expected at most 7 looks over 60s of 0.5s changes, got {len(busy_looks)}: {busy_looks}",
            )
            for (t1, _), (t2, _) in zip(busy_looks, busy_looks[1:]):
                self.assertGreaterEqual(t2 - t1, 10.0 - 1e-6, f"looks closer than 10s: {t1} -> {t2}")
            self.assertEqual(
                event_look_store_calls, [],
                f"expected zero store calls inside look_screens(only=...), got {event_look_store_calls}",
            )
            self.assertEqual(
                non_heartbeat_store_calls, [],
                f"expected zero store calls on non-heartbeat event ticks, got {non_heartbeat_store_calls}",
            )

            # Let any trailing coalesced look from the busy window finish, then stay quiet >= 10 s:
            # the first change after >= 10 quiet seconds must be looked at after the 1 s settle.
            step_to(busy_looks[-1][0] + 10.0)
            quiet_prompt_ts = self.look_log[-1][0] + 10.5
            step_to(quiet_prompt_ts)
            looks_before_prompt = len(self.look_log)
            self.screens_text["Saturn"] = _fixture("agy_permission_command.txt")
            watcher.emit(changed={"Saturn"})
            step_to(quiet_prompt_ts)
            step_to(quiet_prompt_ts + 0.5)
            self.assertEqual(len(self.look_log), looks_before_prompt, "should wait 1s settle before first look")
            step_to(quiet_prompt_ts + 1.0)
            self.assertEqual(len(self.look_log), looks_before_prompt + 1)
            self.assertEqual(bridge._screens["Saturn"]["state"], "permission")
            self.assertEqual(bridge._screens["Saturn"]["looks"], 1)

            # Further changes inside the 10 s window coalesce to ONE look at window end (quiet_prompt_ts + 11.0).
            self.screens_text["Saturn"] = _fixture("agy_idle.txt")
            watcher.emit(changed={"Saturn"})
            step_to(quiet_prompt_ts + 2.0)
            watcher.emit(changed={"Saturn"})
            step_to(quiet_prompt_ts + 5.0)
            step_to(quiet_prompt_ts + 10.5)
            self.assertEqual(
                len(self.look_log), looks_before_prompt + 1,
                "further changes inside 10s window must not trigger early looks",
            )
            step_to(quiet_prompt_ts + 11.0)
            self.assertEqual(len(self.look_log), looks_before_prompt + 2)
            self.assertEqual(bridge._screens, {}, "coalesced look at window end should clear prompt")
            self.assertEqual(event_look_store_calls, [])

    def test_event_path_uses_cached_roster_and_refreshes_on_structural_and_heartbeat(self) -> None:
        bridge, watcher = self._make_bridge()
        self.store.calls.clear()

        # 1. Event-path look_screens(only=...) uses cached members & listening roster -> 0 store calls.
        with mock.patch("dasteam.managed.bridge.now_ts", side_effect=lambda: self.clock[0]):
            self.clock[0] = 1005.0
            bridge.look_screens(now=1005.0, only={"saturn"})
        self.assertEqual(
            self.store.calls, [],
            f"look_screens(only=...) must make zero store calls, got {self.store.calls}",
        )

        # 2. Full look_screens() (no `only`) keeps its normal store calls and updates the cache.
        with mock.patch("dasteam.managed.bridge.now_ts", side_effect=lambda: self.clock[0]):
            self.clock[0] = 1006.0
            bridge.look_screens(now=1006.0)
        self.assertIn("list_managed_members", self.store.calls)
        self.assertIn("who", self.store.calls)

        # 3. New member added + structural tmux event refreshes cached roster on the structural tick;
        #    subsequent event-path look for the new member makes 0 store calls.
        self.raw_store.add_managed_member(topic="alpha", name="Mars", cli="claude", role="developer", cwd=str(self.home))
        self.panes["Mars"] = Pane("Mars", False, None, 102, 1.0, 0)
        self.screens_text["Mars"] = _fixture("claude_permission_bash.txt")
        self.store.calls.clear()
        with mock.patch("dasteam.managed.bridge.now_ts", side_effect=lambda: self.clock[0]), \
                mock.patch.object(bridge, "_sync_watcher"):
            self.clock[0] = 1007.0
            watcher.emit(structural=True, seen={"Saturn", "Mars"})
            bridge.publish(use_watcher=True)
            self.assertIn("list_managed_members", self.store.calls)
            self.assertIn("who", self.store.calls)

            # Event-path look for Mars now uses refreshed cache with 0 store calls.
            self.store.calls.clear()
            self.clock[0] = 1008.0
            bridge.look_screens(now=1008.0, only={"mars"})
            self.assertEqual(self.store.calls, [])
            self.assertEqual(bridge._screens["Mars"]["state"], "permission")

            # 4. Listener removed in store -> picked up by heartbeat refresh after roster TTL;
            #    event-path look sees listening=False (tracks unresponsive hash) with 0 store calls.
            self.raw_store.unregister_listener(listener_id="l-saturn")
            self.screens_text["Saturn"] = "Frozen unrecognised frame\n"
            self.store.calls.clear()
            self.clock[0] = 1130.0  # heartbeat + past roster refresh interval
            bridge.publish(use_watcher=True)
            self.assertIn("who", self.store.calls)

            self.store.calls.clear()
            self.clock[0] = 1131.0
            bridge.look_screens(now=1131.0, only={"saturn"})
            self.assertEqual(self.store.calls, [])
            self.assertIn("saturn", bridge._screen_state)
            self.assertEqual(bridge._screen_state["saturn"].same_hash_looks, 1)


if __name__ == "__main__":
    unittest.main()
