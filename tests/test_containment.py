# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Containment: cgroup v2 only where it is set up for dasteam, the POSIX backend otherwise."""

from __future__ import annotations

import errno
import io
import os
import shutil
import signal
import tempfile
import unittest
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stderr
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.platform.containment import (
    GIB,
    CgroupV2Backend,
    PosixPgidBackend,
    backend_for_unit,
)
from dasteam.platform.process import environ
from dasteam.queue.cli import build_parser as queue_parser
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from test_git_source import worker_config


class FakeCgroups:
    """The kernel's rules for a cgroup tree, on plain directories: a new cgroup gets the
    controllers its parent hands down, a pid written to `cgroup.procs` moves there, and a cgroup
    other than the root with processes of its own cannot hand controllers down (EBUSY)."""

    def __init__(self, mount: Path, own: str) -> None:
        self.mount, self.own = mount, mount / own
        self.written: list[Path] = []  # every cgroup whose files were written
        self._mkdir, self._write = Path.mkdir, Path.write_text
        self._populate(mount, "cpu memory pids")
        path = mount
        for name in Path(own).parts:
            path /= name
            self._mkdir(path)
            self._populate(path, "cpu memory pids")
        self.enter(os.getpid(), self.own)

    def _populate(self, cg: Path, controllers: str) -> None:
        files = {"cgroup.controllers": controllers, "cgroup.subtree_control": "", "cgroup.procs": ""}
        if "memory" in controllers:
            files |= {"cpu.weight": "100", "memory.max": "max", "memory.high": "max", "memory.swap.max": "max",
                      "cpu.max": "max 100000"}
        for name, text in files.items():
            if name == "cgroup.controllers" or not (cg / name).exists():
                self._write(cg / name, text)

    def pids(self, cg: Path) -> list[int]:
        return [int(p) for p in (cg / "cgroup.procs").read_text().split()]

    def enter(self, pid: int, cg: Path) -> None:
        for procs in self.mount.rglob("cgroup.procs"):
            self._write(procs, "".join(f"{p}\n" for p in self.pids(procs.parent) if p != pid))
        self._write(cg / "cgroup.procs", "".join(f"{p}\n" for p in [*self.pids(cg), pid]))
        if pid == os.getpid():
            self.own = cg

    def _fake_mkdir(self, path: Path, mode: int = 0o777, parents: bool = False, exist_ok: bool = False) -> None:
        if parents and not path.parent.is_dir():
            self._fake_mkdir(path.parent, parents=True, exist_ok=True)
        new = not path.exists()
        self._mkdir(path, exist_ok=exist_ok)
        if new:
            self._populate(path, (path.parent / "cgroup.subtree_control").read_text())

    def _fake_write(self, path: Path, text: str, encoding: str | None = None) -> int:
        self.written.append(path.parent)
        if path.name == "cgroup.procs":
            self.enter(int(text), path.parent)
            return len(text)
        if path.name == "cgroup.subtree_control":
            if path.parent != self.mount and self.pids(path.parent):
                raise OSError(errno.EBUSY, "Device or resource busy")
            text = text.replace("+", "")
            for child in path.parent.iterdir():
                if child.is_dir():
                    self._populate(child, text)
        return self._write(path, text)

    @contextmanager
    def kernel(self, *, delegated: str | None = None) -> Iterator[None]:
        """Code run in it sees Linux and this tree's rules."""
        unit = self.mount / delegated if delegated is not None else None
        c = "dasteam.platform.containment."
        with mock.patch.dict(os.environ, {"DASTEAM_CGROUP": ""}), mock.patch(c + "sys.platform", "linux"), \
                mock.patch(c + "_own_cgroup", lambda mount: self.own), \
                mock.patch(c + "_is_delegated", lambda cg: cg == unit, create=True), \
                mock.patch.object(Path, "mkdir", lambda p, *a, **k: self._fake_mkdir(p, *a, **k)), \
                mock.patch.object(Path, "rmdir", lambda p: shutil.rmtree(p)), \
                mock.patch.object(Path, "write_text", lambda p, *a, **k: self._fake_write(p, *a, **k)):
            yield

    def set_up(self) -> Path:
        """As `dasteam-cgroup-setup` leaves it: `<mount>/dasteam`, with the controllers."""
        top = self.mount / "dasteam"
        with self.kernel():
            (self.mount / "cgroup.subtree_control").write_text("+cpu +memory +pids")
            top.mkdir()
            (top / "cgroup.subtree_control").write_text("+cpu +memory +pids")
        return top

    def detect(self, *, delegated: str | None) -> CgroupV2Backend | None:
        with self.kernel(delegated=delegated):
            return CgroupV2Backend.detect(self.mount, queue="q", mem_limit_gib=4.0)


class TestDelegatedUnit(unittest.TestCase):
    """A worker in a systemd service with `Delegate=yes` and a `DelegateSubgroup=`."""

    UNIT = "system.slice/worker.service"

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.mount = Path(tmp.name)
        self.unit = self.mount / self.UNIT

    def test_the_worker_sets_up_its_units_cgroup(self) -> None:
        fake = FakeCgroups(self.mount, f"{self.UNIT}/main")
        fake.enter(4242, self.unit)  # a shard an earlier worker started without cgroups
        backend = fake.detect(delegated=self.UNIT)
        self.assertIsNotNone(backend)
        self.assertEqual(backend.root, self.unit / "dasteam" / "work" / "q")
        self.assertEqual(backend.top, self.unit / "dasteam")
        self.assertEqual((backend.root / "memory.max").read_text(), str(int(4 * GIB)))
        self.assertEqual(sorted(fake.pids(self.unit / "dasteam" / "ctl")), sorted([4242, os.getpid()]))
        self.assertEqual(fake.pids(self.unit), [])
        for cg in fake.written:  # nothing above the unit, the root cgroup least of all
            self.assertTrue(cg.is_relative_to(self.unit), cg)
        # Already set up: found again from `ctl`, and by a restarted worker from the subgroup.
        self.assertEqual(fake.detect(delegated=self.UNIT).root, backend.root)
        fake.enter(os.getpid(), self.unit / "main")
        self.assertEqual(fake.detect(delegated=self.UNIT).root, backend.root)
        self.assertEqual(fake.own, self.unit / "dasteam" / "ctl")

    def test_a_unit_without_a_subgroup_is_refused(self) -> None:
        # systemd could not start it again while a shard runs (219/CGROUP).
        fake = FakeCgroups(self.mount, self.UNIT)
        with redirect_stderr(io.StringIO()) as err:
            self.assertIsNone(fake.detect(delegated=self.UNIT))
        self.assertIn("no DelegateSubgroup=", err.getvalue())
        self.assertEqual((fake.written, fake.own), ([], self.unit))

    def test_other_cgroups_are_left_alone(self) -> None:
        for own, delegated in (
            ("", ""),  # a container: its own cgroup is the root
            ("init", ""),
            (f"{self.UNIT}/main", None),  # not delegated
            ("user.slice/user@1000.service/app.slice/shell.scope", "user.slice/user@1000.service"),
        ):
            with self.subTest(own=own), tempfile.TemporaryDirectory() as tmp:
                fake = FakeCgroups(Path(tmp), own)
                self.assertIsNone(fake.detect(delegated=delegated))
                self.assertEqual(fake.written, [])

    def test_a_user_managers_cgroup_is_refused(self) -> None:
        # Its subtree belongs to `systemd --user`: a scope directly below it is no subgroup of ours.
        manager = "user.slice/user-1000.slice/user@1000.service"
        fake = FakeCgroups(self.mount, f"{manager}/tmux-spawn-x.scope")
        with redirect_stderr(io.StringIO()) as err:
            self.assertIsNone(fake.detect(delegated=manager))
        self.assertIn("user@1000.service is delegated to the user's systemd", err.getvalue())
        self.assertEqual((fake.written, fake.own), ([], self.mount / manager / "tmux-spawn-x.scope"))

    def test_the_hosts_own_setup_comes_first(self) -> None:
        # `dasteam-cgroup-setup` made `<mount>/dasteam`: used as before, also from within a unit.
        fake = FakeCgroups(self.mount, f"{self.UNIT}/main")
        (self.mount / "cgroup.subtree_control").write_text("cpu memory pids")
        fake._fake_mkdir(self.mount / "dasteam")
        (self.mount / "dasteam" / "cgroup.subtree_control").write_text("cpu memory pids")
        backend = fake.detect(delegated=self.UNIT)
        self.assertEqual(backend.root, self.mount / "dasteam" / "work" / "q")
        self.assertFalse((self.unit / "dasteam").exists())


class TestContainment(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.mount = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_an_environment_psutil_cannot_read_is_skipped(self) -> None:
        # On macOS a denied sysctl reaches the caller of psutil as a SystemError.
        denied = mock.Mock(pid=1)
        denied.environ.side_effect = SystemError("returned a result with an exception set")
        ours = mock.Mock(pid=2)
        ours.environ.return_value = {"QUEUE_TOKEN": "tok"}
        fake = mock.Mock(Error=type("Error", (Exception,), {}))
        fake.process_iter.return_value = [denied, ours]
        with mock.patch("dasteam.platform.containment.psutil", fake):
            self.assertEqual(PosixPgidBackend()._unit_pids(None, None, "tok"), [2])
        fake.Process.return_value = denied
        with mock.patch("dasteam.platform.process.psutil", fake), \
                mock.patch("dasteam.platform.process.sys.platform", "darwin"):
            self.assertIsNone(environ(1))

    def test_detect_falls_back_unless_set_up(self) -> None:
        with mock.patch.dict(os.environ, {"DASTEAM_CGROUP": ""}), \
                mock.patch("dasteam.platform.containment.sys.platform", "darwin"):
            (self.mount / "cgroup.controllers").write_text("cpu memory pids\n")
            (self.mount / "dasteam").mkdir()
            self.assertIsNone(CgroupV2Backend.detect(self.mount))  # non-Linux never touches cgroupfs
            self.assertFalse((self.mount / "dasteam" / "work").exists())
        (self.mount / "dasteam").rmdir()
        (self.mount / "cgroup.controllers").unlink()
        with mock.patch.dict(os.environ, {"DASTEAM_CGROUP": ""}), \
                mock.patch("dasteam.platform.containment.sys.platform", "linux"):
            self.assertIsNone(CgroupV2Backend.detect(self.mount))  # no cgroup v2 here
            (self.mount / "cgroup.controllers").write_text("cpu memory pids\n")
            self.assertIsNone(CgroupV2Backend.detect(self.mount))  # not set up for dasteam
            (self.mount / "dasteam").mkdir()
            self.assertIsNone(CgroupV2Backend.detect(self.mount))  # controllers not delegated
            self.assertTrue((self.mount / "dasteam" / "work").is_dir())
        with mock.patch.dict(os.environ, {"DASTEAM_CGROUP": "off"}):
            self.assertIsNone(CgroupV2Backend.detect(self.mount))

    def test_only_a_home_that_owns_the_host_cgroups_takes_them(self) -> None:
        # The host's queue cgroups belong to the home whose own config says so: a worker of any
        # other home (a test's) never looks for them, so it cannot move itself into them or
        # rewrite their limits, even when the environment names that home.
        home = self.mount / "home"
        with mock.patch.dict(os.environ, {"DASTEAM_HOME": str(home), "DASTEAM_CGROUP": ""}), \
                mock.patch.object(CgroupV2Backend, "detect", return_value=None) as detect:
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                QueueWorker(store, worker_config(cfg), name="w", queue_name="q", work_home=self.mount / "w", checkouts_dir=self.mount / "w" / "checkouts")
            finally:
                store.close()
            detect.assert_not_called()
            # A worker may be told so on its command line (`queue worker --host-cgroups`) ...
            store = LocalStore(cfg)
            try:
                QueueWorker(store, worker_config(cfg), name="w", queue_name="q", work_home=self.mount / "w", checkouts_dir=self.mount / "w" / "checkouts", host_cgroups=True)
            finally:
                store.close()
            self.assertEqual(detect.call_count, 1)
            self.assertTrue(queue_parser().parse_args(["worker", "--host-cgroups"]).host_cgroups)
            # ... and any worker by its home's own config.
            (home / "config.toml").write_text("[local]\nhost_cgroups = true\n", encoding="utf-8")
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                QueueWorker(store, worker_config(cfg), name="w", queue_name="q", work_home=self.mount / "w", checkouts_dir=self.mount / "w" / "checkouts")
            finally:
                store.close()
            self.assertEqual(detect.call_count, 2)

    def test_unit_cpu_share_memory_cap_and_private_memory(self) -> None:
        work = self.mount / "dasteam" / "work"
        work.mkdir(parents=True)
        backend = CgroupV2Backend(work)
        unit = backend.create_unit("j1-s1-1", mem_cap_gib=2.0, cores=8)
        cg = Path(unit["cgroup"])
        self.assertEqual((cg / "cpu.weight").read_text(), "800")  # 100 a declared core
        self.assertEqual((cg / "memory.max").read_text(), str(int(2 * GIB)))
        (cg / "cgroup.procs").write_text("")
        (cg / "memory.stat").write_text(f"anon {int(GIB)}\nfile {int(5 * GIB)}\nshmem {int(GIB) // 2}\n")
        (cg / "cpu.stat").write_text("usage_usec 3000000\n")
        st = backend.unit_stats(unit)
        self.assertEqual((st.mem_gib, st.cpu_s, st.alive), (1.5, 3.0, False))  # no page cache

    def test_each_unit_stays_with_the_backend_that_made_it(self) -> None:
        cg = CgroupV2Backend(self.mount / "work")
        posix = PosixPgidBackend()
        posix.shared_services = frozenset({"sccache"})
        self.assertIs(backend_for_unit({"backend": "posix"}, posix), posix)
        old = backend_for_unit({"backend": "cgroupv2", "cgroup": str(self.mount / "work" / "att-x")}, posix)
        self.assertIsInstance(old, CgroupV2Backend)
        self.assertEqual(old.shared_services, frozenset({"sccache"}))
        self.assertIsInstance(backend_for_unit({"backend": "posix", "token": "t"}, cg), PosixPgidBackend)

    def test_a_unit_records_the_shared_services_for_its_runner(self) -> None:
        # The runner, a process of its own, has only the unit: it spares what the unit names.
        posix = PosixPgidBackend()
        self.assertNotIn("shared_services", posix.create_unit("t1"))
        posix.shared_services = frozenset({"sccache"})
        unit = posix.create_unit("t2")
        self.assertEqual(unit["shared_services"], ["sccache"])
        self.assertEqual(backend_for_unit(unit).shared_services, frozenset({"sccache"}))
        cg = CgroupV2Backend(self.mount / "work")
        cg.shared_services = frozenset({"sccache"})
        self.assertEqual(backend_for_unit(cg.create_unit("t3")).shared_services, frozenset({"sccache"}))

    def shard_with(self, table: list[tuple[int, int, int, str]], sessions: dict[int, int], inside: list[int]) -> tuple:
        """A shard (process group and session 100) whose cgroup holds `inside`, on a host with the
        processes `table`: the backend, the unit, its cgroup, and a reader of what moved to `ctl`."""
        work = self.mount / "dasteam" / "work"
        ctl = self.mount / "dasteam" / "ctl"
        work.mkdir(parents=True)
        ctl.mkdir()
        backend = CgroupV2Backend(work)
        backend.shared_services = frozenset({"sccache"})
        unit = backend.create_unit("j-s-1")
        cg = Path(unit["cgroup"])
        (cg / "cgroup.procs").write_text("".join(f"{p}\n" for p in inside))
        (cg / "memory.stat").write_text("anon 0\n")
        (cg / "cpu.stat").write_text("usage_usec 0\n")
        moved: list[int] = []
        write = Path.write_text

        def move(path: Path, text: str, *a, **k) -> int:
            if path != ctl / "cgroup.procs":
                return write(path, text, *a, **k)
            moved.append(int(text))
            left = [p for p in (cg / "cgroup.procs").read_text().split() if p != text]
            return write(cg / "cgroup.procs", "".join(f"{p}\n" for p in left))

        for patch in (mock.patch("dasteam.platform.metrics.process_table", lambda: table),
                      mock.patch("os.getsid", lambda pid: sessions[pid]),
                      mock.patch.object(Path, "write_text", move)):
            patch.start()
            self.addCleanup(patch.stop)
        return backend, unit, cg, moved

    def test_a_client_that_outlives_sigterm_is_killed_not_moved(self) -> None:
        # The client (101) is orphaned: SIGTERM ended the build that ran it.
        backend, unit, cg, moved = self.shard_with([(101, 1, 100, "sccache")], {101: 100}, [101])
        (cg / "cgroup.kill").write_text("")
        with mock.patch("os.kill") as kill:
            backend.kill_unit(unit, pid=100, pgid=100, grace_s=0.0)
        kill.assert_called_once_with(101, signal.SIGTERM)
        self.assertEqual(moved, [])
        self.assertEqual((cg / "cgroup.kill").read_text(), "1")

    def test_a_client_in_a_session_of_its_build_stays_the_shards_when_the_build_ends(self) -> None:
        table = [(110, 100, 110, "cargo"), (111, 110, 110, "sccache")]
        backend, unit, cg, moved = self.shard_with(table, {100: 100, 110: 110, 111: 110}, [110, 111])
        (cg / "cgroup.kill").write_text("")

        def term(pid: int, sig: int) -> None:
            if pid == 110:  # the build ends, and its client is orphaned
                table[:] = [(111, 1, 110, "sccache")]
                (cg / "cgroup.procs").write_text("111\n")

        with mock.patch("os.kill", term):
            backend.kill_unit(unit, pid=100, pgid=100, grace_s=0.0)
        self.assertEqual(moved, [])
        self.assertEqual((cg / "cgroup.kill").read_text(), "1")

    def test_only_a_detached_server_is_moved_out_of_a_shard(self) -> None:
        # A client in a process group of its own (`timeout` makes one) is in the shard's session;
        # the server a client started (300, with a compiler) is in its own.
        table = [(100, 99, 100, "bash"), (110, 100, 110, "timeout"), (111, 110, 110, "sccache"),
                 (300, 1, 299, "sccache"), (301, 300, 299, "rustc")]
        sessions = {1: 1, 100: 100, 110: 100, 111: 100, 300: 299, 301: 299}
        backend, unit, _, moved = self.shard_with(table, sessions, [100, 110, 111, 300, 301])
        self.assertEqual(backend.unit_stats(unit, pid=100, pgid=100).pids, [100, 110, 111])
        self.assertEqual(sorted(moved), [300, 301])
        posix = PosixPgidBackend()
        posix.shared_services = backend.shared_services
        with mock.patch.object(posix, "_unit_pids", return_value=[100, 110, 111, 300, 301]):
            self.assertEqual(posix._descendants(100, 100, None), [100, 110, 111])

    def test_nothing_is_moved_while_the_shards_session_is_unknown(self) -> None:
        backend, unit, _, moved = self.shard_with([(101, 1, 100, "sccache")], {101: 100}, [101])
        self.assertEqual(backend.unit_stats(unit).pids, [101])
        self.assertEqual(moved, [])

    def test_cpu_of_cgroups_weighted_above_the_queue_is_protected(self) -> None:
        for name, weight, usage in (("dasteam", 100, 50), ("init", 400, 7_000_000), ("other", 100, 9_000_000)):
            (self.mount / name).mkdir()
            (self.mount / name / "cpu.weight").write_text(f"{weight}\n")
            (self.mount / name / "cpu.stat").write_text(f"usage_usec {usage}\n")
        backend = CgroupV2Backend(self.mount / "dasteam" / "work")
        self.assertEqual(backend.protected_cpu_s(), 7.0)  # init only
        (self.mount / "init" / "cpu.weight").write_text("100\n")
        self.assertIsNone(backend.protected_cpu_s())  # equal weights protect nobody
        self.assertIsNone(PosixPgidBackend().protected_cpu_s())

    def test_managed_services_are_held_in_a_cgroup_weighted_below_the_shards(self) -> None:
        services = self.mount / "dasteam" / "services"
        services.mkdir(parents=True)
        (services / "cpu.weight").write_text("100\n")
        (services / "cgroup.procs").write_text("300\n")  # already there, as what the server forks is
        backend = CgroupV2Backend(self.mount / "dasteam" / "work" / "q")
        writes: list[tuple[str, str]] = []
        with mock.patch.object(Path, "write_text", lambda path, text, *a, **k: writes.append((path.name, text))):
            backend.hold_services({300, 301})
            backend.hold_services(set())
        self.assertEqual(writes, [("cpu.weight", "50"), ("cgroup.procs", "301")])
        (services / "cpu.weight").write_text("50\n")
        with mock.patch.object(Path, "write_text") as write:
            backend.hold_services({300})  # nothing to change: only read
        write.assert_not_called()
        PosixPgidBackend().hold_services({300})  # no cgroups: nothing to hold them in

    def test_queue_memory_limit_without_swap(self) -> None:
        qdir = self.mount / "dasteam" / "work" / "default"
        qdir.mkdir(parents=True)
        backend = CgroupV2Backend(qdir)
        self.assertEqual(backend.services, self.mount / "dasteam" / "ctl")
        self.assertIsNone(backend.queue_mem_room_gib())  # no limit
        backend.set_mem_limit(65.0)
        self.assertEqual(((qdir / "memory.max").read_text(), (qdir / "memory.swap.max").read_text()),
                         (str(int(65 * GIB)), "0"))
        (qdir / "memory.stat").write_text(f"anon {int(20 * GIB)}\nfile {int(30 * GIB)}\n")
        self.assertEqual(backend.queue_mem_room_gib(), 45.0)  # page cache does not count
        (qdir / "memory.max").write_text("max")
        self.assertEqual(backend.queue_mem_room_gib(), 45.0)  # against the configured limit
        self.assertEqual(backend.restore_limits(), [("memory.max", "max", str(int(65 * GIB)))])
        self.assertEqual((qdir / "memory.max").read_text(), str(int(65 * GIB)))
        (qdir / "memory.max").write_text(str(int(30 * GIB)))
        self.assertEqual(backend.queue_mem_room_gib(), 10.0)
        unit = backend.create_unit("j-s-1", mem_cap_gib=4.0, cores=1)
        self.assertEqual((Path(unit["cgroup"]) / "memory.swap.max").read_text(), "0")
        backend.set_mem_limit(None)
        self.assertEqual(((qdir / "memory.max").read_text(), backend.queue_mem_room_gib()), ("max", None))

    def test_memory_high_psi_oom_events_and_breakdown(self) -> None:
        qdir = self.mount / "dasteam" / "work" / "default"
        qdir.mkdir(parents=True)
        (self.mount / "init").mkdir(parents=True)
        (self.mount / "dasteam" / "ctl").mkdir(parents=True)
        backend = CgroupV2Backend(qdir)

        backend.set_mem_limit(55.0, high_margin_gib=2.0)
        self.assertEqual((qdir / "memory.max").read_text(), str(int(55 * GIB)))
        self.assertEqual((qdir / "memory.high").read_text(), str(int(53 * GIB)))
        # Wide admission margin (e.g. 6 GiB) keeps memory.high within 2 GiB of memory.max so cache does not thrash
        backend.set_mem_limit(48.0, high_margin_gib=6.0)
        self.assertEqual((qdir / "memory.high").read_text(), str(int(46 * GIB)))
        # Working-set room counts `anon + shmem + file_mapped`, ignoring unmapped clean `file`
        (qdir / "memory.stat").write_text(
            f"anon {int(20 * GIB)}\nfile {int(15 * GIB)}\nfile_mapped {int(5 * GIB)}\n"
            f"pgscan_direct 12345\nworkingset_refault_file 6789\n"
        )
        (qdir / "memory.events").write_text("high 10\nmax 2\n")
        (qdir / "cpu.stat").write_text("usage_usec 100\nthrottled_usec 2500000\n")
        self.assertEqual(backend.queue_mem_room_gib(), 23.0)  # 48 - (20 anon + 5 file_mapped)
        self.assertEqual(backend.queue_working_set_gib(), 25.0)
        self.assertEqual(backend.queue_reclaim_stats(), {"pgscan_direct": 12345, "refault_file": 6789, "high": 10, "max": 2})
        self.assertEqual(backend.queue_cpu_throttled_s(), 2.5)
        backend.set_mem_limit(None)
        self.assertEqual(((qdir / "memory.max").read_text(), (qdir / "memory.high").read_text()), ("max", "max"))

        backend.set_cpu_limit(20.0)
        self.assertEqual((qdir / "cpu.max").read_text(), "2000000 100000")
        self.assertEqual(backend.cpu_limit_cores, 20.0)
        backend.set_cpu_limit(None)
        self.assertEqual(((qdir / "cpu.max").read_text(), backend.cpu_limit_cores), ("max 100000", None))

        (qdir / "memory.pressure").write_text(
            "some avg10=4.25 avg60=1.00 avg300=0.50 total=100\n"
            "full avg10=12.50 avg60=3.00 avg300=1.00 total=50\n"
        )
        self.assertEqual(backend.queue_mem_pressure(), {"some10": 4.25, "full10": 12.5, "full_total": 50.0})

        unit = backend.create_unit("j1-s1-1", mem_cap_gib=4.0, cores=1)
        cg = Path(unit["cgroup"])
        (cg / "memory.events").write_text("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n")
        self.assertEqual(backend.unit_oom_events(unit), (False, False))
        # Parent/queue OOM kills the unit without incrementing the unit's own `oom` counter
        (cg / "memory.events").write_text("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 1\n")
        self.assertEqual(backend.unit_oom_events(unit), (False, True))
        # Unit's own memory.max OOM increments both `oom` and `oom_group_kill`
        (cg / "memory.events").write_text("low 0\nhigh 0\nmax 1\noom 1\noom_kill 0\noom_group_kill 1\n")
        self.assertEqual(backend.unit_oom_events(unit), (True, True))

        (self.mount / "init" / "memory.stat").write_text(f"anon {int(3 * GIB)}\nshmem 0\n")
        (self.mount / "dasteam" / "ctl" / "memory.stat").write_text(f"anon {int(1 * GIB)}\nshmem 0\n")
        (qdir / "memory.stat").write_text(f"anon {int(12 * GIB)}\nshmem {int(GIB) // 2}\nfile {int(4 * GIB)}\n")
        self.assertEqual(
            backend.cgroup_mem_breakdown(),
            {"init_priv": 3.0, "ctl_priv": 1.0, "work_priv": 12.5},
        )
        self.assertEqual(backend.queue_mem_priv_gib(), 12.5)

    def test_event_log_rotates(self) -> None:
        from dasteam.queue import eventlog
        log = eventlog.QueueEventLog(self.mount / "logs", "q")
        with mock.patch.object(eventlog, "ROTATE_BYTES", 200):
            for i in range(10):
                log.event("tick", 1.0 + i, n=i)
        rotated = log.path.with_name(log.path.name + ".1")
        self.assertTrue(rotated.is_file() and log.path.stat().st_size <= 200)
        self.assertIn('"ev":"tick"', log.path.read_text())


if __name__ == "__main__":
    unittest.main()
