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
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.monitor import SESSION_MEMORY_KIND, TeamMonitor
from dasteam.managed import sessions as published
from dasteam.managed.sessions import publish_sessions, published_sessions, session_limits
from dasteam.managed.team import Managed
from dasteam.platform import session_cgroup
from dasteam.platform.containment import GIB, CgroupV2Backend
from dasteam.platform.metrics import HostSampler
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect
from dasteam.tui.top import render_frame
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
            (cg / "memory.stat").write_text(f"anon {int(gib * GIB)}\nfile {int(90 * GIB)}\nshmem 0\n")
        self.tree._write(top / "sessions" / "my.team.Ada" / "cgroup.procs", "4242\n")
        self.enter("Eve")
        self.tree._write(top / "sessions" / "my.team.Bob" / "cgroup.procs", "4243\n")
        self.tree.enter(os.getpid(), self.mount / "init")  # Eve's has no process left
        big = {"command": "lean", "cwd": "/w", "gib": 7.0}
        with self.tree.kernel(), mock.patch.object(session_cgroup, "_largest", return_value=big) as largest:
            rows = session_cgroup.sessions(self.mount)
        self.assertEqual(rows, [
            {"topic": "my.team", "member": "Ada", "mem_gib": 8.0, "high_gib": 12.0, "cpu_cores": 4.0, "largest": big},
            {"topic": "my.team", "member": "Bob", "mem_gib": 20.0, "high_gib": None, "cpu_cores": None}])
        largest.assert_called_once_with([4242])

    def test_the_largest_process_by_name_and_directory(self) -> None:
        proc = self.mount / "proc"
        (proc / "7").mkdir(parents=True)
        (proc / "7" / "comm").write_text("lean\n")
        (proc / "7" / "cwd").symlink_to("/work/tree")
        with mock.patch.object(session_cgroup, "proc_private_gib", side_effect=lambda p: {6: 1.0, 7: 9.126}[p]):
            self.assertEqual(session_cgroup._largest([6, 7], proc), {"command": "lean", "cwd": "/work/tree", "gib": 9.13})
        self.assertIsNone(session_cgroup._largest([], proc))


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
