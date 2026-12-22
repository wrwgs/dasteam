"""Containment: cgroup v2 only where it is set up for dasteam, the POSIX backend otherwise."""

from __future__ import annotations

import os
import tempfile
import unittest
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
