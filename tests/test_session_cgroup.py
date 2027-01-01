# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A managed session's cgroup: its place and limits, what hosts publish of it, the `session_memory`
alert, and where its memory is shown. The cgroup tree is a fake on plain directories."""

from __future__ import annotations

import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.monitor import SESSION_MEMORY_KIND, TeamMonitor
from dasteam.managed import sessions as published
from dasteam.managed.sessions import Relief, hold_codex_server, publish_sessions, published_sessions, session_limits
from dasteam.managed.team import Managed
from dasteam.platform import session_cgroup
from dasteam.platform.containment import GIB, CgroupV2Backend
from dasteam.platform.metrics import HostSampler
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect
from dasteam.tui.top import render_frame
from dasteam.util import StoreBusy, host_name
from test_containment import FakeCgroups

PAGE = Path(__file__).resolve().parents[1] / "src" / "dasteam" / "tui" / "web_page.html"


class TestSessionCgroup(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.mount = Path(tmp.name)
        self.tree = FakeCgroups(self.mount, "init")

    def enter(self, name: str = "Ada", **limits: Any) -> Path | None:
        with self.tree.kernel():
            return session_cgroup.enter("my.team", name, mount=self.mount, **limits)

    def test_a_session_gets_its_cgroup_beside_the_queues_work(self) -> None:
        top = self.tree.set_up()
        cg = self.enter(mem_high_gib=12, cpu_max_cores=4)
        self.assertEqual(cg, top / "sessions" / "my.team.Ada")
        assert cg is not None
        self.assertEqual(self.tree.own, cg)
        self.assertEqual((cg / "memory.high").read_text(), str(int(12 * GIB)))
        self.assertEqual((cg / "memory.swap.max").read_text(), "0")
        self.assertEqual((cg / "cpu.max").read_text(), "400000 100000")
        self.assertEqual((cg / "memory.max").read_text(), "max")  # never set
        self.assertEqual((top / "sessions" / "cpu.weight").read_text(), "400")

    def test_without_limits_an_earlier_sessions_are_lifted(self) -> None:
        self.tree.set_up()
        self.enter(mem_high_gib=12, cpu_max_cores=4)
        cg = self.enter()
        assert cg is not None
        self.assertEqual([(cg / f).read_text() for f in ("memory.high", "memory.swap.max", "cpu.max")], ["max", "max", "max 100000"])

    def test_nothing_where_cgroups_are_not_set_up_or_inside_a_shard(self) -> None:
        self.assertIsNone(self.enter())
        top = self.tree.set_up()
        with self.tree.kernel():
            (top / "work").mkdir()
        self.tree.enter(os.getpid(), top / "work")
        self.assertIsNone(self.enter())
        self.assertEqual(self.tree.own, top / "work")
        with self.tree.kernel():
            self.assertFalse(session_cgroup.available(self.mount))
            self.assertIsNone(session_cgroup.relieve("my.team.Ada", cli_pid=None, mount=self.mount))
        with mock.patch("dasteam.platform.session_cgroup.sys.platform", "darwin"):
            self.assertIsNone(session_cgroup.enter("t", "Ada", mount=self.mount))
            self.assertFalse(session_cgroup.available(self.mount))

    def test_a_service_or_dispatcher_started_in_a_session_leaves_it(self) -> None:
        top = self.tree.set_up()
        with self.tree.kernel():
            session_cgroup.leave(self.mount)
        self.assertEqual(self.tree.own, self.mount / "init")  # in no session: stays
        self.enter()
        with self.tree.kernel():
            session_cgroup.leave(self.mount)
        self.assertEqual(self.tree.own, top / "ctl")
        self.enter()
        self.assertIsNotNone(self.tree.detect(delegated=None))
        self.assertEqual(self.tree.own, top / "ctl")

    def test_the_sessions_cpu_is_protected_like_the_agents(self) -> None:
        top = self.mount / "dasteam"
        for path, weight, usage in ((top, 100, 1), (self.mount / "init", 400, 7_000_000), (top / "work", 100, 1),
                                    (top / "sessions", 400, 2_000_000)):
            path.mkdir(exist_ok=True)
            (path / "cpu.weight").write_text(f"{weight}\n")
            (path / "cpu.stat").write_text(f"usage_usec {usage}\n")
        self.assertEqual(CgroupV2Backend(top / "work" / "q").protected_cpu_s(), 9.0)

    def test_reading_the_sessions(self) -> None:
        top = self.tree.set_up()
        with self.tree.kernel():
            self.assertEqual(session_cgroup.sessions(self.mount), [])  # none started yet
        for name, limits, gib in (("Ada", {"mem_high_gib": 12, "cpu_max_cores": 4}, 8), ("Bob", {}, 20)):
            cg = self.enter(name, **limits)
            assert cg is not None
            (cg / "memory.stat").write_text(f"anon {int(gib * GIB)}\nfile {int(90 * GIB)}\nshmem 0\nfile_mapped {int(3 * GIB)}\n")
            (cg / "memory.events").write_text("low 0\nhigh 7\nmax 0\n")
        self.tree._write(top / "sessions" / "my.team.Ada" / "cgroup.procs", "4242\n")
        self.enter("Eve")
        self.tree._write(top / "sessions" / "my.team.Bob" / "cgroup.procs", "4243\n")
        self.tree.enter(os.getpid(), self.mount / "init")  # Eve's has no process left
        big = {"command": "lean", "cwd": "/w", "gib": 7.0}
        with self.tree.kernel(), mock.patch.object(session_cgroup, "_largest", return_value=big) as largest:
            rows = session_cgroup.sessions(self.mount)
        self.assertEqual(rows, [
            {"topic": "my.team", "member": "Ada", "mem_gib": 8.0, "high_gib": 12.0, "cpu_cores": 4.0,
             "full": True, "high_events": 7, "largest": big},
            {"topic": "my.team", "member": "Bob", "mem_gib": 20.0, "high_gib": None, "cpu_cores": None,
             "full": False, "high_events": 7}])
        largest.assert_called_once_with([4242])

    def hold(self, **limits: Any) -> Path:
        """The shared server (50) with a tool (51 -> 52), a service it started (53) and a client (60)."""
        procs = [(50, 1, 50, "codex"), (51, 50, 51, "sh"), (52, 51, 51, "lean"), (53, 50, 53, "python3"), (60, 1, 60, "codex")]
        where = {pid: cg for cg in self.mount.rglob("*") if (cg / "cgroup.procs").is_file() for pid in self.tree.pids(cg)}
        with self.tree.kernel(), mock.patch.object(session_cgroup, "process_table", return_value=procs), \
                mock.patch("dasteam.platform.containment._own_cgroup",
                           lambda mount, proc=None: where[int(proc.parent.name)] if proc else self.tree.own):
            session_cgroup.hold(lambda pid, name: pid == 50, mount=self.mount, **limits)
        return self.mount / "dasteam" / "sessions" / session_cgroup.SERVER

    def test_the_shared_server_is_moved_with_what_it_runs(self) -> None:
        top = self.tree.set_up()
        with self.tree.kernel():
            (top / "ctl").mkdir()
        for pid in (50, 51, 52, 60):
            self.tree.enter(pid, self.mount / "init")
        self.tree.enter(53, top / "ctl")
        cg = self.hold(mem_high_gib=24, cpu_max_cores=8)
        self.assertEqual(sorted(self.tree.pids(cg)), [50, 51, 52])
        self.assertEqual((cg / "memory.high").read_text(), str(int(24 * GIB)))
        self.assertEqual((cg / "cpu.max").read_text(), "800000 100000")
        self.tree.written.clear()
        self.hold(mem_high_gib=24, cpu_max_cores=8)
        self.assertEqual(self.tree.written, [])  # nothing to change: only read
        self.hold()
        self.assertEqual((cg / "memory.high").read_text(), "max")  # a limit taken out of the config
        (cg / "memory.stat").write_text(f"anon {int(GIB)}\n")
        (cg / "memory.events").write_text("high 0\n")
        with self.tree.kernel():
            [row] = session_cgroup.sessions(self.mount)
        self.assertEqual((row["topic"], row["member"], row["mem_gib"]), ("", session_cgroup.SERVER, 1.0))

    def test_no_server_no_cgroup(self) -> None:
        self.tree.set_up()
        with self.tree.kernel(), mock.patch.object(session_cgroup, "process_table", return_value=[(60, 1, 60, "codex")]):
            session_cgroup.hold(lambda pid, name: False, mount=self.mount)
        self.assertFalse((self.mount / "dasteam" / "sessions").exists())

    def test_the_largest_process_by_name_and_directory(self) -> None:
        proc = self.mount / "proc"
        (proc / "7").mkdir(parents=True)
        (proc / "7" / "comm").write_text("lean\n")
        (proc / "7" / "cwd").symlink_to("/work/tree")
        with mock.patch.object(session_cgroup, "proc_private_gib", side_effect=lambda p: {6: 1.0, 7: 9.126}[p]), \
                mock.patch.object(session_cgroup, "environ", return_value={"DASTEAM_MANAGED": "t/Ada"}):
            self.assertEqual(session_cgroup._largest([6, 7], proc), {"pid": 7, "command": "lean", "cwd": "/work/tree", "gib": 9.13, "of": "t/Ada"})
        self.assertIsNone(session_cgroup._largest([], proc))


class TestRelief(unittest.TestCase):
    """Which process of a session is ended, and how."""

    def table(self, *rows: tuple[int, int, int, int, int, str]) -> dict[int, Any]:
        return {pid: session_cgroup._Proc(*rest) for pid, *rest in rows}

    def test_the_clis_own_processes(self) -> None:
        none: frozenset[str] = frozenset()
        # tmux or sshd (1) -> the CLI (10) -> a tool's shell (20, a session of its own) -> lean (21); an
        # orphan (30) and its child (31); an MCP server (40) and what it started (41).
        claude = self.table((10, 1, 10, 10, 5, "claude"), (20, 10, 20, 20, 0, "zsh"), (21, 20, 20, 20, 0, "lean"),
                            (30, 1, 30, 30, 0, "server"), (31, 30, 30, 30, 0, "worker"),
                            (40, 10, 40, 40, 0, "mcp"), (41, 40, 40, 40, 0, "sh"), (42, 41, 40, 40, 0, "node"))
        for recorded in (10, None, 999):  # 999: the recorded one is gone
            self.assertEqual(session_cgroup._clis(claude, recorded, none), ({10}, {21, 30, 31}), recorded)
        # A launcher (10) that runs the CLI (11) as its child; a tool (13) is in the same process group.
        agy = self.table((10, 1, 10, 10, 5, "agent-dispatch"), (11, 10, 10, 10, 5, "agy"), (12, 11, 10, 10, 5, "bash"),
                         (13, 12, 10, 10, 5, "lake"))
        self.assertEqual(session_cgroup._clis(agy, 11, none), ({10, 11}, {13}))
        self.assertEqual(session_cgroup._clis(agy, None, none), ({10, 11, 12, 13}, set()))  # which is the CLI is not known
        # The CLI's helper (12) runs its tool commands, with a shell (13 -> 14) or without (15).
        grok = self.table((10, 1, 10, 10, 5, "grok"), (11, 10, 11, 11, 0, "sh"), (12, 11, 11, 11, 0, "node"),
                          (13, 12, 13, 13, 0, "sh"), (14, 13, 13, 13, 0, "node"), (15, 12, 15, 15, 0, "lean"))
        cli, endable = session_cgroup._clis(grok, 10, frozenset({"node"}))
        self.assertEqual((cli, endable), ({10, 12}, {13, 14, 15}))
        # No pane and no recorded process: nothing may be ended.
        left = self.table((30, 1, 30, 30, 0, "server"))
        self.assertEqual(session_cgroup._clis(left, None, none), ({30}, set()))

    def test_reading_the_process_table(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "10").mkdir()
            (Path(tmp) / "10" / "stat").write_text("10 (a (b) c) S 1 11 12 34816 11 0\n")
            self.assertEqual(session_cgroup._table([10, 99], Path(tmp)), self.table((10, 1, 11, 12, 34816, "a (b) c")))

    @unittest.skipUnless(sys.platform.startswith("linux"), "pidfd needs Linux")
    def test_sigterm_then_sigkill(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cg = Path(tmp)
            for trap, want in (("", "SIGTERM"), ("trap '' TERM; ", "SIGKILL")):
                with subprocess.Popen(["sh", "-c", f"{trap}echo up; while :; do sleep 0.05; done"], stdout=subprocess.PIPE) as p:
                    assert p.stdout is not None
                    p.stdout.readline()
                    (cg / "cgroup.procs").write_text("1\n")
                    self.assertIsNone(session_cgroup._end(p.pid, cg, 0.5))  # no longer in the session
                    self.assertIsNone(p.poll())
                    (cg / "cgroup.procs").write_text(f"{p.pid}\n")
                    self.assertEqual(session_cgroup._end(p.pid, cg, 0.5), want)
                    self.assertEqual(p.wait(10), -getattr(signal, want))

    def relieve(self, **gib: float) -> tuple[int, str | None]:
        """What is ended in an agy session at 12 GiB, its processes this large, by pid."""
        names = {"agy": 10, "language_server": 11, "bash": 20, "lake": 21}
        procs = self.table((10, 1, 10, 10, 5, "agy"), (11, 10, 11, 11, 0, "language_server"), (20, 10, 20, 20, 0, "bash"),
                           (21, 20, 20, 20, 0, "lake"))
        sizes = {names[n]: g for n, g in gib.items()}

        def largest(pids: list[int]) -> dict[str, Any] | None:
            return max(({"pid": p, "gib": sizes.get(p, 0.01)} for p in pids), key=lambda b: b["gib"], default=None)

        with tempfile.TemporaryDirectory() as tmp:
            tree = FakeCgroups(Path(tmp), "init")
            tree.set_up()
            with tree.kernel():
                cg = session_cgroup.enter("t", "Ada", mem_high_gib=12, mount=Path(tmp))
            assert cg is not None
            tree._write(cg / "cgroup.procs", "10\n11\n20\n21\n")
            tree.own = Path(tmp) / "init"
            with tree.kernel(), mock.patch.object(session_cgroup, "_largest", side_effect=largest), \
                    mock.patch.object(session_cgroup, "_table", return_value=procs), \
                    mock.patch.object(session_cgroup, "_end", return_value="SIGTERM") as end:
                done = session_cgroup.relieve("t.Ada", cli_pid=10, mount=Path(tmp))
        assert done is not None
        self.assertEqual(end.call_count, done["signal"] is not None)
        return done["pid"], done["signal"]

    def test_codexs_own_processes_are_left_alone(self) -> None:
        procs = self.table((50, 1, 50, 50, 0, "codex"), (51, 50, 51, 50, 0, "codex-code-mode"), (52, 51, 52, 52, 0, "lean"))
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(session_cgroup, "_top", return_value=Path(tmp)), \
                mock.patch.object(session_cgroup, "_table", return_value=procs), \
                mock.patch.object(session_cgroup, "_end", return_value="SIGTERM"):
            for pid, want in ((50, None), (51, None), (52, "SIGTERM")):
                with mock.patch.object(session_cgroup, "_largest", return_value={"pid": pid}):
                    self.assertEqual(session_cgroup.relieve(session_cgroup.SERVER, cli_pid=None), {"pid": pid, "signal": want})

    def test_a_tools_process_is_ended_never_the_clis_own(self) -> None:
        self.assertEqual(self.relieve(agy=1, language_server=2, lake=9), (21, "SIGTERM"))
        self.assertEqual(self.relieve(agy=1, language_server=8, lake=6), (21, "SIGTERM"))  # not the larger server
        self.assertEqual(self.relieve(agy=1, language_server=11), (11, None))  # no tool worth ending
        self.assertEqual(self.relieve(agy=7, lake=5), (10, None))  # the CLI itself is the largest


class TestPublished(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name) / "dasteam"
        home.mkdir()
        (home / "config.toml").write_text('timezone = "UTC"\n', encoding="utf-8")
        self.cfg = load_config(home=home, allow_unsafe_fs=True)
        self.cfg.monitor["disk_alert_gib"] = 0
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("t")
        self.store.create_managed_team(host="h1", topic="t", socket="dasteam", bridge_token="tok")
        for name, host in (("Ada", "h2"), ("Bob", None)):
            self.store.add_managed_member(topic="t", name=name, cli="claude", role="developer", cwd=str(home), host=host)
            self.store.join_session(session_id=f"s-{name}", agent=name, topics=["t"], role="developer", cli="claude", status="x")
        self.now = 1_000_000.0

    def report(self, host: str, *rows: dict[str, Any], available: bool = True) -> None:
        self.store.report_service(name=f"{published.PREFIX}{host}", fresh_s=1e6,
                                  data={"host": host, "available": available, "rows": list(rows)})

    def row(self, mem: float, member: str = "Ada", **more: Any) -> dict[str, Any]:
        return {"topic": "t", "member": member, "mem_gib": mem, "high_gib": 12.0, "cpu_cores": 4.0, **more}

    def test_limits_from_the_config(self) -> None:
        self.assertEqual(session_limits({}), (None, None, []))
        self.assertEqual(session_limits({"session_mem_high_gib": 12, "session_cpu_max_cores": 1.5}), (12.0, 1.5, []))
        for bad in (0, -1, True, "12", float("nan")):
            mem, cpu, wrong = session_limits({"session_mem_high_gib": bad})
            self.assertEqual((mem, cpu, len(wrong)), (None, None, 1), bad)

    def test_the_cli_starts_also_when_its_cgroup_fails(self) -> None:
        self.cfg.managed = {"session_mem_high_gib": 12, "session_cpu_max_cores": "x"}
        mg = Managed(self.store, self.cfg, topic="t", host="h1")
        err = io.StringIO()
        with mock.patch.object(session_cgroup, "enter", side_effect=PermissionError("no")) as enter, redirect_stderr(err):
            mg._enter_cgroup("t", "Bob")
        enter.assert_called_once_with("t", "Bob", mem_high_gib=12.0, cpu_max_cores=None)
        self.assertIn("session_cpu_max_cores", err.getvalue())
        self.assertIn("runs without a cgroup of its own", err.getvalue())

    def test_run_enters_the_cgroup_before_it_execs(self) -> None:
        mg = Managed(self.store, self.cfg, topic="t", host="h1")
        order: list[str] = []
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        with mock.patch.object(session_cgroup, "enter", side_effect=lambda *a, **k: order.append("enter")), \
                mock.patch("dasteam.managed.team.os.execvpe", side_effect=lambda *a: order.append("exec")), \
                redirect_stdout(io.StringIO()):
            mg.run("t", "Bob", fresh=True)
        self.assertEqual(order, ["enter", "exec"])

    def test_publish_and_read(self) -> None:
        with mock.patch.object(session_cgroup, "available", return_value=True), \
                mock.patch.object(session_cgroup, "sessions", return_value=[self.row(3.0)]):
            publish_sessions(self.store, "h1")
        self.report("h2", self.row(5.0))
        self.report("mac", available=False)
        rows, hosts = published_sessions(self.store)
        self.assertEqual({k: (r["host"], r["mem_gib"]) for k, r in rows.items()}, {("t", "ada"): ("h2", 5.0)})
        self.assertEqual(hosts, {"h1": True, "h2": True, "mac": False})

    def check(self, mon: TeamMonitor, after: float = 0.0) -> list[dict[str, Any]]:
        self.now += after
        mon._session_memory([], self.now)
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == SESSION_MEMORY_KIND]

    def test_the_alert_goes_to_the_member_after_two_minutes(self) -> None:
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9)
        self.report("h2", self.row(7.3, largest={"command": "lean", "cwd": "/w/tree", "gib": 6.5}),
                    self.row(7.1, "Bob"), self.row(11.0, "Stranger"))
        self.assertEqual([self.check(mon), self.check(mon, 119)], [[], []])
        [alert] = self.check(mon, 1)
        self.assertEqual((alert["agent"], alert["owner"], alert["topic"]), ("ada", "Ada", "t"))
        for part in ("7.3 GiB of its 12 GiB", "lean in /w/tree, 6.5 GiB", "go through the queue"):
            self.assertIn(part, alert["detail"])
        [mail] = [m for m in self.store.recent_messages(topics=["t"], limit=50) if SESSION_MEMORY_KIND in str(m["subject"])]
        self.assertNotIn("/w/tree", mail["subject"])
        self.report("h2", self.row(7.0))
        self.assertEqual(mon._session_memory([], self.now), (set(), {"h2"}))
        self.report("h2", self.row(7.3))  # above it again: two minutes from now
        fired: list[dict[str, Any]] = []
        mon._session_memory(fired, self.now + 60)
        self.assertEqual(fired, [])

    def looks(self, relief: Relief, *looks: tuple[float, bool, int]) -> list[dict[str, Any]]:
        """A row per look (time, full, events)."""
        out = []
        for at, full, events in looks:
            row = self.row(11.9 if full else 2.0, full=full, high_events=events)
            with redirect_stderr(io.StringIO()):
                relief.look([row], at)
            out.append(row)
        return out

    def test_a_session_at_its_limit_is_relieved_after_a_minute(self) -> None:
        done = {"pid": 20, "command": "lean", "cwd": "/w", "gib": 9.0, "signal": "SIGTERM"}
        with mock.patch.object(session_cgroup, "relieve", return_value=done) as relieve:
            relief = Relief(self.store)
            self.looks(relief, (0, True, 1), (15, True, 2), (30, True, 3), (45, True, 4))
            relieve.assert_not_called()
            [row] = self.looks(relief, (60, True, 5))
            relieve.assert_called_once_with("t.Ada", cli_pid=None, helpers=frozenset())
            self.assertEqual(row["ended"], [{**done, "at": 60, "limit_gib": 12.0}])
            self.looks(relief, (75, True, 6), (105, True, 7))
            self.assertEqual(relieve.call_count, 1)
            self.looks(relief, (120, True, 8))  # still there: the next one
            self.assertEqual(relieve.call_count, 2)
            [row] = self.looks(relief, (130, False, 8))
            self.assertEqual(len(row["ended"]), 2)
            [row] = self.looks(relief, (1100, False, 8))
            self.assertEqual(row["ended"], [])

    def test_below_the_limit_or_not_throttled_starts_the_minute_again(self) -> None:
        with mock.patch.object(session_cgroup, "relieve") as relieve:
            self.looks(Relief(self.store), (0, True, 1), (30, False, 2), (45, True, 3), (100, True, 4))
            self.looks(Relief(self.store), (0, True, 1), (30, True, 1), (80, True, 2))
            self.looks(Relief(self.store), (0, False, 1), (60, False, 9), (120, False, 99))  # page cache only
        relieve.assert_not_called()

    def test_the_recorded_cli_process_of_this_host(self) -> None:
        relief = Relief(self.store)
        for host, want in ((host_name(), 77), ("elsewhere", None)):
            with mock.patch.object(self.store, "cli_session", return_value={"cli_pid": 77, "host": host}):
                self.assertEqual(relief._cli("t", "Ada"), (want, frozenset()))
        err = io.StringIO()
        with mock.patch.object(self.store, "managed_member", side_effect=StoreBusy("away")), redirect_stderr(err):
            self.assertEqual(relief._cli("t", "Ada"), (None, frozenset()))

    def test_the_alert_names_the_process_that_was_ended(self) -> None:
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9)
        ended = {"pid": 20, "command": "lean", "cwd": "/w/tree", "gib": 9.0, "signal": "SIGKILL", "at": 500.0, "limit_gib": 12.0}
        self.report("h2", self.row(2.0, ended=[ended]))
        [alert] = self.check(mon)
        self.assertEqual([a["id"] for a in self.check(mon, 30)], [alert["id"]])  # once
        self.assertEqual(alert["owner"], "Ada")
        for part in ("hung at its 12 GiB memory limit", "lean in /w/tree, 9.0 GiB; SIGKILL", "through the queue"):
            self.assertIn(part, alert["detail"])
        self.report("h2", self.row(2.0, ended=[ended, {**ended, "at": 620.0}]))
        self.assertEqual(len(self.check(mon)), 2)

    def test_which_codex_process_is_the_shared_server(self) -> None:
        for argv, want in ((["/x/codex", "app-server", "--listen", "unix://", "--managed-daemon"], True),
                           (["/x/codex", "app-server", "daemon", "pid-update-loop"], True),
                           (["codex", "app-server"], False), (["codex", "--remote", "unix:///s"], False)):
            with mock.patch("dasteam.adapters.launch.cmdline", return_value=argv), \
                    mock.patch.object(published, "cmdline", return_value=argv):
                self.assertEqual(published.is_codex_server(1, "codex"), want, argv)

    def test_the_server_gets_twice_the_limits(self) -> None:
        with mock.patch.object(session_cgroup, "hold") as hold:
            hold_codex_server({"session_mem_high_gib": 12, "session_cpu_max_cores": 4})
            hold_codex_server({})
        self.assertEqual([c.kwargs for c in hold.call_args_list], [{"mem_high_gib": 24.0, "cpu_max_cores": 8.0},
                                                                   {"mem_high_gib": None, "cpu_max_cores": None}])

    def test_the_servers_alert_goes_to_the_member_or_the_managers(self) -> None:
        self.store.join_session(session_id="m", agent="Mars", topics=["t"], role="manager", status="x")
        self.store.add_managed_member(topic="t", name="Cy", cli="codex", role="developer", cwd=str(self.cfg.home), host="h2")
        self.store.join_session(session_id="c", agent="Cy", topics=["t"], role="developer", cli="codex", status="x")
        ended = {"pid": 52, "command": "lean", "cwd": "/w", "gib": 20.0, "signal": "SIGTERM", "at": 500.0, "limit_gib": 24.0}
        server = {"topic": "", "member": session_cgroup.SERVER, "mem_gib": 2.0, "high_gib": 24.0, "cpu_cores": 8.0,
                  "ended": [{**ended, "of": "t/Cy"}, {**ended, "at": 560.0, "of": None}]}
        with mock.patch.object(session_cgroup, "available", return_value=True), \
                mock.patch.object(session_cgroup, "sessions", return_value=[server]):
            publish_sessions(self.store, "h2")
        self.assertEqual(published_sessions(self.store)[0], {})  # no member's row
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9)
        alerts = self.check(mon)
        self.assertEqual({a["owner"] for a in alerts}, {"Cy", None})
        self.assertIn("The shared Codex server on h2 hung at its 24 GiB memory limit", alerts[0]["detail"])
        mails = [m["to"] for m in self.store.recent_messages(topics=["t"], limit=50) if SESSION_MEMORY_KIND in str(m["subject"])]
        self.assertEqual(sorted(mails), [["Cy"], ["Mars"]])

    def test_the_cli_at_the_limit_is_told_to_the_managers_too(self) -> None:
        self.store.join_session(session_id="m", agent="Mars", topics=["t"], role="manager", status="x")
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9)
        self.report("h2", self.row(11.9, stuck={"pid": 10, "command": "claude", "cwd": "/w", "gib": 11.0, "signal": None}))
        [alert] = self.check(mon)
        self.assertIn("claude in /w, 11.0 GiB), which is never ended", alert["detail"])
        self.assertIn("managed restart Ada --team t", alert["detail"])
        [mail] = [m for m in self.store.recent_messages(topics=["t"], limit=50) if SESSION_MEMORY_KIND in str(m["subject"])]
        self.assertEqual(sorted(mail["to"]), ["Ada", "Mars"])

    def test_it_resolves_below_the_share_but_not_on_a_monitors_restart(self) -> None:
        def monitor() -> TeamMonitor:
            return TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9)

        def still_open() -> int:
            return sum(a["kind"] == SESSION_MEMORY_KIND for a in self.store.list_alerts(open_only=True))

        self.report("h2", self.row(10.0))
        mon = monitor()
        self.check(mon)
        self.assertEqual(len(self.check(mon, 130)), 1)
        monitor().check_once()
        self.assertEqual(still_open(), 1)
        self.report("h2", self.row(1.0))
        monitor().check_once()
        self.assertEqual(still_open(), 0)

    def test_the_snapshot_and_top_show_it(self) -> None:
        self.report("h2", self.row(4.12))
        roster = {r["agent"]: r["session_mem"] for r in collect(self.store, self.cfg, HostSampler())["roster"]}
        self.assertEqual((roster["Ada"]["mem_gib"], roster["Bob"]), (4.12, None))
        with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((160, 50))):
            frame = render_frame(self.store, self.cfg, HostSampler())
        self.assertRegex(frame, r"(?m)^.*Ada .* 4\.1G")
        self.assertNotRegex(frame, r"(?m)^.*Bob .* \d\.\dG")

    def test_the_list_counts_the_sessions_outside(self) -> None:
        mg = Managed(self.store, self.cfg, topic="t", host="h1")
        state = {"server": True, "sessions": {n: {"running": True} for n in ("Ada", "Bob")}}

        def flags() -> dict[str, Any]:
            with mock.patch.object(Managed, "host_state", return_value=state):
                return {m["name"]: m["in_cgroup"] for m in mg.list()[0]["members"]}

        self.assertEqual(flags(), {"Ada": None, "Bob": None})  # no host says
        self.report("h2", self.row(4.0))
        self.report("h1")
        self.assertEqual(flags(), {"Ada": True, "Bob": False})
        self.report("h1", available=False)
        self.assertEqual(flags(), {"Ada": True, "Bob": None})
        state["sessions"]["Ada"]["running"] = False
        self.assertEqual(flags()["Ada"], None)

    @unittest.skipUnless(shutil.which("node"), "node not installed")
    def test_the_member_row_shows_it(self) -> None:
        page = PAGE.read_text(encoding="utf-8")
        found = [re.search(rf"^function {name}\(.*?^}}", page, re.M | re.S) for name in ("memberMemText", "memberParts")]
        script = "\n".join(m.group(0) for m in found if m) + """
const el = (tag, attrs, ...kids) => ({ ...attrs, kids: kids.flat() }), none = () => null;
const memberName = none, memberDot = none, memberPhrase = none, memberAllow = none, memberSeen = none, memberOpen = none;
const limitMark = none, cardGlyph = none, memberFreeChip = () => "";
const cells = r => memberParts(r, false, null, null, null).at(-1).kids.filter(Boolean).map(k => [k.text, k.title]);
console.log(JSON.stringify([cells({ session_mem: { mem_gib: 4.12, high_gib: 12, cpu_cores: 4 } }),
  cells({ session_mem: { mem_gib: 0.5, high_gib: null, cpu_cores: null } }), cells({ session_mem: null })]));
"""
        done = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(json.loads(done.stdout), [[["4.1G", "session memory 4.1 GiB of 12 GiB, at most 4 cores"]],
                                                   [["0.5G", "session memory 0.5 GiB"]], []])


if __name__ == "__main__":
    unittest.main()
