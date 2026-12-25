# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`bin/dasteam-cgroup-setup` on fake cgroup and proc trees: a delegated systemd unit and a host
(systemd owns the root cgroup, the kernel's threads sit in it) are left alone, a container keeps
the root-cgroup layout. The script runs for real; `sudo` is a stub that records its call, so the
root-cgroup steps (which need root) are shown reached, not run."""

from __future__ import annotations

import errno
import io
import os
import stat
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.platform import delegation

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "bin" / "dasteam-cgroup-setup"
UNIT = "system.slice/worker.service"


def snapshot(tree: Path) -> dict[str, str | None]:
    """Every path below `tree`, with the content of each file (None for a directory)."""
    return {
        str(p.relative_to(tree)): None if p.is_dir() else p.read_text(encoding="utf-8")
        for p in sorted(tree.rglob("*"))
    }


def _user() -> str:
    return subprocess.run(["id", "-un"], capture_output=True, text=True, check=True).stdout.strip()


class SetupCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.mount, self.proc, self.bin = base / "cgroup", base / "proc", base / "bin"
        for d in (self.mount, self.proc / "self", self.bin):
            d.mkdir(parents=True)
        self.sudo_log = base / "sudo.log"
        sudo = self.bin / "sudo"
        sudo.write_text(f'#!/bin/sh\necho "$@" >> {self.sudo_log}\n', encoding="utf-8")
        sudo.chmod(sudo.stat().st_mode | stat.S_IXUSR)
        (self.proc / "mounts").write_text(f"cgroup2 {self.mount} cgroup2 rw,nosuid 0 0\n", encoding="utf-8")
        self.cgroup(Path(), "cpu memory pids")

    def cgroup(self, rel: Path, controllers: str) -> Path:
        cg = self.mount / rel
        cg.mkdir(parents=True, exist_ok=True)
        (cg / "cgroup.controllers").write_text(controllers, encoding="utf-8")
        (cg / "cgroup.subtree_control").write_text("", encoding="utf-8")
        (cg / "cgroup.procs").write_text("", encoding="utf-8")
        return cg

    def own(self, rel: str) -> None:
        (self.proc / "self" / "cgroup").write_text(f"0::/{rel}\n", encoding="utf-8")

    def kernel_threads(self) -> None:
        (self.proc / "2").mkdir()
        (self.proc / "2" / "comm").write_text("kthreadd\n", encoding="utf-8")

    def delegate(self, unit: str, controllers: str = "cpu memory pids") -> Path:
        cg = self.cgroup(Path(unit), controllers)
        try:
            os.setxattr(cg, "user.delegate", b"1")  # what systemd marks a delegated cgroup with
        except OSError as e:
            if e.errno in (errno.ENOTSUP, errno.EPERM):  # a filesystem without user xattrs
                self.skipTest(f"no user xattrs here: {e}")
            raise
        self.cgroup(Path(unit) / "main", "")
        return cg

    def run_setup(self) -> subprocess.CompletedProcess[str]:
        env = {
            **os.environ,
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "DASTEAM_CGROUP_MOUNT": str(self.mount),
            "DASTEAM_PROC": str(self.proc),
        }
        return subprocess.run(["sh", str(SCRIPT)], env=env, capture_output=True, text=True, check=False)


class TestDelegatedUnit(SetupCase):
    def test_the_root_cgroup_is_left_alone(self) -> None:
        self.delegate(UNIT)
        self.own(f"{UNIT}/main")
        self.kernel_threads()  # on a host, as on adagio: the root holds threads no write moves
        (self.mount / "cgroup.procs").write_text("2\n3\n", encoding="utf-8")
        before = snapshot(self.mount)
        res = self.run_setup()
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(snapshot(self.mount), before)  # nothing written, nothing created, anywhere
        self.assertFalse(self.sudo_log.exists())
        self.assertIn(f"{UNIT} is a delegated systemd unit", res.stdout)
        self.assertIn("Controllers delegated: cpu memory pids", res.stdout)

    def test_a_unit_without_the_controllers_is_refused(self) -> None:
        self.delegate(UNIT, "cpu pids")
        self.own(f"{UNIT}/main")
        before = snapshot(self.mount)
        res = self.run_setup()
        self.assertEqual(res.returncode, 1)
        self.assertIn("no memory controller", res.stderr)
        self.assertIn("queue uses process groups", res.stderr)
        self.assertEqual(snapshot(self.mount), before)
        self.assertFalse(self.sudo_log.exists())

    def test_a_unit_without_a_subgroup_is_not_one_the_worker_uses(self) -> None:
        # In the unit's own cgroup systemd could not restart it while a shard runs (219/CGROUP): the
        # worker uses process groups there, and the script does not set up the root for it.
        self.delegate(UNIT)
        self.own(UNIT)
        self.kernel_threads()
        res = self.run_setup()
        self.assertEqual(res.returncode, 1)
        self.assertFalse(self.sudo_log.exists())


class TestHost(SetupCase):
    def test_a_host_is_refused_and_not_touched(self) -> None:
        self.own("user.slice/user-1000.slice/session-3.scope")
        self.cgroup(Path("user.slice/user-1000.slice/session-3.scope"), "")
        self.kernel_threads()
        before = snapshot(self.mount)
        res = self.run_setup()
        self.assertEqual(res.returncode, 1)
        self.assertIn("kernel threads cannot leave it", res.stderr)
        self.assertIn("Delegate=yes and DelegateSubgroup=main", res.stderr)
        self.assertEqual(snapshot(self.mount), before)
        self.assertFalse(self.sudo_log.exists())  # no sudo for a setup that cannot be done


@unittest.skipIf(os.geteuid() == 0, "as root the script would write the fake tree")
class TestContainer(SetupCase):
    def test_a_containers_root_cgroup_is_set_up_as_before(self) -> None:
        self.own("")  # its cgroup namespace's root; no kernel threads in its pid namespace
        res = self.run_setup()
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(self.sudo_log.read_text(encoding="utf-8").split()[-1], _user())


class TestProbe(unittest.TestCase):
    def test_exit_status_and_output(self) -> None:
        unit = Path("/cg") / UNIT
        with mock.patch.object(delegation, "_own_cgroup", return_value=unit / "main"), \
                mock.patch("dasteam.platform.containment._is_delegated", return_value=True), \
                redirect_stdout(io.StringIO()) as out:
            self.assertEqual(delegation.main(["--mount", "/cg"]), 0)
        self.assertEqual(out.getvalue().strip(), str(unit))
        with mock.patch.object(delegation, "_own_cgroup", return_value=Path("/cg")), \
                redirect_stdout(io.StringIO()) as out:
            self.assertEqual(delegation.main(["--mount", "/cg"]), 1)
        self.assertEqual(out.getvalue(), "")

    def test_a_user_managers_cgroup_is_not_a_unit_of_ours(self) -> None:
        manager = Path("/cg/user.slice/user-1000.slice/user@1000.service")
        with mock.patch.object(delegation, "_own_cgroup", return_value=manager / "app.slice" / "x.scope"), \
                mock.patch("dasteam.platform.containment._is_delegated", return_value=True), \
                redirect_stdout(io.StringIO()) as out, mock.patch("sys.stderr", io.StringIO()):
            self.assertEqual(delegation.main(["--mount", "/cg"]), 1)
        self.assertEqual(out.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
