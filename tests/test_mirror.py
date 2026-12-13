"""`dasteam mirror`: local mirrors of network directories in path-list variables.

The network-filesystem check is injected (`platform.fstype.is_network_fs`): paths under a
temp directory named `net` count as network ones, in this process and in the children run
through `HELPER`.
"""

from __future__ import annotations

import errno
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.platform import fstype
from dasteam.queue import mirror
from dasteam.queue.mirror import MirrorStore

SRC = str(Path(__file__).resolve().parent.parent / "src")
HELPER = (
    "import os, sys\n"
    "from dasteam.platform import fstype\n"
    "net = os.environ['TEST_NET']\n"
    "fstype.is_network_fs = lambda p: os.path.realpath(p).startswith(net + os.sep)\n"
    "from dasteam.cli import main\n"
    "main()\n"
)
# A command that checks every file of each LP entry holds what its name says, and prints LP
CHECK = (
    "import os, sys\n"
    "for d in os.environ['LP'].split(os.pathsep):\n"
    "    for dp, _, fs in os.walk(d):\n"
    "        for f in fs:\n"
    "            if not f.startswith('f'): continue\n"
    "            data = open(os.path.join(dp, f)).read()\n"
    "            assert data == f * 1000, (dp, f, data[:20])\n"
    "print(os.environ['LP'])\n"
)


def _tree_files(root: str) -> dict[str, str]:
    out = {}
    for dp, _, fs in os.walk(root):
        for f in fs:
            p = os.path.join(dp, f)
            out[os.path.relpath(p, root)] = Path(p).read_text()
    return out


class MirrorTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(os.path.realpath(self._td.name))
        self.net = self.tmp / "net"
        self.local = self.tmp / "local"
        self.root = self.tmp / "root"
        self.net.mkdir()
        self.local.mkdir()
        self.src = self.net / "pkg" / "lib"
        (self.src / "sub").mkdir(parents=True)
        for rel in ("fa", "fb", "sub/fc"):
            (self.src / rel).write_text(Path(rel).name * 1000)
        patcher = mock.patch.object(
            fstype, "is_network_fs", lambda p: os.path.realpath(p).startswith(str(self.net) + os.sep)
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self) -> None:
        for dp, dns, _ in os.walk(self.tmp):  # trees are read-only
            for d in dns:
                p = os.path.join(dp, d)
                if not os.path.islink(p):
                    os.chmod(p, 0o755)
        self._td.cleanup()

    def store(self) -> MirrorStore:
        s = MirrorStore(self.root, boot="b1")
        s.prepare()
        return s

    def resolve(self, store: MirrorStore, entry: Path | str, job: str | None = None) -> str:
        with store.resolving():
            return store.resolve(str(entry), job)

    def run_cli(self, args: list[str], *, env: dict[str, str] | None = None, **kw) -> subprocess.CompletedProcess:
        e = {k: v for k, v in os.environ.items() if k not in (mirror.JOB_ENV, mirror.ROOT_ENV)}
        e.update({"PYTHONPATH": SRC, "TEST_NET": str(self.net), mirror.ROOT_ENV: str(self.root)})
        e.update(env or {})
        return subprocess.run([sys.executable, "-c", HELPER, *args], env=e, capture_output=True, text=True, **kw)


class TestFsType(unittest.TestCase):
    @unittest.skipUnless(sys.platform in ("linux", "darwin"), "statfs")
    def test_statfs_names_a_local_filesystem(self) -> None:
        self.assertIsNotNone(fstype.fs_type("/"))
        self.assertFalse(fstype.is_network_fs("/"))

    def test_missing_path_is_not_network(self) -> None:
        self.assertIsNone(fstype.fs_type("/nonexistent/dasteam/mirror"))
        self.assertFalse(fstype.is_network_fs("/nonexistent/dasteam/mirror"))


class TestMirrorCli(MirrorTestBase):
    def test_exec_passes_status_arguments_and_signals(self) -> None:
        r = self.run_cli(["mirror", "--env", "LP", "--", sys.executable, "-c",
                          "import sys; print(sys.argv[1:]); sys.exit(7)", "--json", "x"])
        self.assertEqual(r.returncode, 7, r.stderr)
        self.assertEqual(r.stdout.strip(), "['--json', 'x']")
        r = self.run_cli(["mirror", "--env", "LP", "--", sys.executable, "-c",
                          "import os, signal; os.kill(os.getpid(), signal.SIGTERM)"])
        self.assertEqual(r.returncode, -signal.SIGTERM)

    def test_no_root_changes_nothing(self) -> None:
        lp = f"{self.src}{os.pathsep}{self.local}"
        r = self.run_cli(["mirror", "--env", "LP", "--", sys.executable, "-c", CHECK],
                         env={"LP": lp, mirror.ROOT_ENV: ""})
        self.assertEqual((r.returncode, r.stdout.strip(), r.stderr), (0, lp, ""))
        self.assertFalse(self.root.exists())

    def test_network_entries_replaced_local_entries_kept(self) -> None:
        lp = os.pathsep.join([str(self.local), str(self.src), "", "relative", str(self.tmp / "missing")])
        r = self.run_cli(["mirror", "--env", "LP", "--", sys.executable, "-c", CHECK], env={"LP": lp})
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stderr, "")
        parts = r.stdout.strip().split(os.pathsep)
        self.assertEqual(len(parts), 5)
        self.assertEqual(parts[0], str(self.local))
        self.assertEqual(parts[2:], ["", "relative", str(self.tmp / "missing")])
        self.assertTrue(parts[1].startswith(str(self.root) + os.sep))
        self.assertEqual(_tree_files(parts[1]), _tree_files(str(self.src)))

    def test_failure_runs_command_with_original_value(self) -> None:
        self.root.write_text("not a directory")
        lp = str(self.src)
        r = self.run_cli(["mirror", "--env", "LP", "--", sys.executable, "-c", CHECK + "raise SystemExit(5)"],
                         env={"LP": lp})
        self.assertEqual(r.returncode, 5)
        self.assertEqual(r.stdout.strip(), lp)
        lines = r.stderr.strip().splitlines()
        self.assertEqual(len(lines), 1, r.stderr)
        self.assertTrue(lines[0].startswith("dasteam mirror: "))
        self.assertIn("running with the original LP", lines[0])

    @unittest.skipIf(os.geteuid() == 0, "root reads unreadable files")
    def test_unreadable_source_file_falls_back(self) -> None:
        (self.src / "fa").chmod(0)
        r = self.run_cli(["mirror", "--env", "LP", "--", sys.executable, "-c", "import os; print(os.environ['LP'])"],
                         env={"LP": str(self.src)})
        self.assertEqual((r.returncode, r.stdout.strip()), (0, str(self.src)))
        self.assertEqual(len(r.stderr.strip().splitlines()), 1)

    def test_command_not_found(self) -> None:
        r = self.run_cli(["mirror", "--env", "LP", "--", str(self.tmp / "no-such-cmd")])
        self.assertEqual(r.returncode, 127)

    def test_usage(self) -> None:
        self.assertEqual(self.run_cli(["mirror", "--", "true"]).returncode, 64)
        self.assertEqual(self.run_cli(["mirror", "--gc", "--env", "LP"]).returncode, 64)
        r = self.run_cli(["mirror", "--gc"])
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("objects=0", r.stdout)

    def test_concurrent_processes_publish_whole_trees(self) -> None:
        """Processes in one job share one validation; processes outside a job each validate
        while the source changes, and each sees a complete tree."""
        for i in range(40):
            (self.src / "sub" / f"f{i}").write_text(f"f{i}" * 1000)
        cmd = [sys.executable, "-c", HELPER, "mirror", "--env", "LP", "--", sys.executable, "-c", CHECK]
        base_env = {k: v for k, v in os.environ.items() if k not in (mirror.JOB_ENV, mirror.ROOT_ENV)}
        base_env.update({"PYTHONPATH": SRC, "TEST_NET": str(self.net), mirror.ROOT_ENV: str(self.root),
                         "LP": str(self.src)})
        procs = [subprocess.Popen(cmd, env={**base_env, mirror.JOB_ENV: "job-1"}, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) for _ in range(8)]
        outs = [p.communicate() for p in procs]
        self.assertEqual([p.returncode for p in procs], [0] * 8, [o[1] for o in outs])
        self.assertEqual(len({o[0] for o in outs}), 1)  # one tree for the job
        self.assertTrue(outs[0][0].startswith(str(self.root) + os.sep))
        self.assertEqual([o[1] for o in outs], [""] * 8)

        procs = [subprocess.Popen(cmd, env=base_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                 for _ in range(8)]
        for i in range(40, 60):  # the source changes while they validate
            p = self.src / "sub" / f"f{i}"
            p.with_suffix(".tmp").write_text(f"f{i}" * 1000)
            os.replace(p.with_suffix(".tmp"), p)
        outs = [p.communicate() for p in procs]
        self.assertEqual([p.returncode for p in procs], [0] * 8, [o[1] for o in outs])
        self.assertEqual([o[1] for o in outs], [""] * 8)
        store = MirrorStore(self.root)  # the boot the children used
        self.assertEqual(_tree_files(self.resolve(store, self.src)), _tree_files(str(self.src)))
        objects = [f for _, _, fs in os.walk(store.objects) for f in fs]
        self.assertEqual(len(objects), 63)  # fa, fb, sub/fc, f0..f59: each content once
        self.assertEqual(list(store.tmp.iterdir()), [])


class TestMirrorStore(MirrorTestBase):
    def test_content_dedup_modes_links_and_read_only(self) -> None:
        (self.src / "fdup").write_text("fa" * 1000)
        (self.src / "tool").write_text("#!/bin/sh\n")
        (self.src / "tool").chmod(0o755)
        os.symlink("fa", self.src / "inner-link")
        os.symlink("../../outside", self.src / "outer-link")
        s = self.store()
        tree = self.resolve(s, self.src)
        self.assertEqual(Path(tree, "fdup").stat().st_ino, Path(tree, "fa").stat().st_ino)
        self.assertEqual(Path(tree, "fa").read_text(), "fa" * 1000)
        self.assertTrue(os.access(Path(tree, "tool"), os.X_OK))
        self.assertFalse(os.access(Path(tree, "fa"), os.X_OK))
        self.assertEqual(os.readlink(Path(tree, "inner-link")), "fa")
        self.assertEqual(os.readlink(Path(tree, "outer-link")), str(self.net / "outside"))
        objects = [f for _, _, fs in os.walk(s.objects) for f in fs]
        self.assertEqual(len(objects), 4)  # fa == fdup, fb, fc, tool
        if os.geteuid() != 0:
            with self.assertRaises(PermissionError):
                Path(tree, "new").write_text("x")
            with self.assertRaises(PermissionError):
                Path(tree, "fa").write_text("x")

    def test_unchanged_directory_keeps_its_tree_and_reads_nothing(self) -> None:
        s = self.store()
        t1 = self.resolve(s, self.src)
        with mock.patch.object(MirrorStore, "_store_object", side_effect=AssertionError("read")):
            self.assertEqual(self.resolve(s, self.src), t1)

    def test_change_detection(self) -> None:
        s = self.store()
        t1 = self.resolve(s, self.src)
        before = _tree_files(t1)
        st = (self.src / "fb").stat()
        (self.src / "fb.new").write_text("fx" * 1000)  # same size; replaced by rename, same mtime
        os.utime(self.src / "fb.new", ns=(st.st_atime_ns, st.st_mtime_ns))
        os.replace(self.src / "fb.new", self.src / "fb")
        (self.src / "sub" / "fd").write_text("fd" * 1000)
        (self.src / "sub" / "fc").unlink()
        stored = []
        real = MirrorStore._store_object

        def spy(self_, fd, st_, what):
            stored.append(os.path.basename(what))
            return real(self_, fd, st_, what)

        with mock.patch.object(MirrorStore, "_store_object", spy):
            t2 = self.resolve(s, self.src)
        self.assertNotEqual(t1, t2)
        self.assertEqual(sorted(stored), ["fb", "fd"])  # only new identities are read
        self.assertEqual(_tree_files(t2), {"fa": "fa" * 1000, "fb": "fx" * 1000, "sub/fd": "fd" * 1000})
        self.assertEqual(_tree_files(t1), before)  # a reader of the older tree keeps its view

    def _linked_copy(self, name: str) -> Path:
        """A new source directory whose files are hard links of `self.src`'s."""
        dst = self.net / name / "lib"
        (dst / "sub").mkdir(parents=True)
        for rel in ("fa", "fb", "sub/fc"):
            os.link(self.src / rel, dst / rel)
        return dst

    def _reads(self) -> tuple[list[str], object]:
        stored: list[str] = []
        real = MirrorStore._store_object

        def spy(self_, fd, st_, what):
            stored.append(os.path.relpath(what, self.net))
            return real(self_, fd, st_, what)

        return stored, mock.patch.object(MirrorStore, "_store_object", spy)

    def test_hard_linked_source_reuses_stored_contents(self) -> None:
        src2 = self._linked_copy("pkg2")
        s = self.store()
        t1 = self.resolve(s, self.src)
        stored, spy = self._reads()
        with spy:
            t2 = self.resolve(s, src2)  # a new source: only its files' identities are new to it
        self.assertEqual(stored, [])
        self.assertNotEqual(t1, t2)
        self.assertEqual(_tree_files(t2), _tree_files(str(self.src)))
        self.assertEqual(Path(t2, "fa").stat().st_ino, Path(t1, "fa").stat().st_ino)
        # A link made after mirroring changes the shared files' ctime only: no source reads them
        src3 = self._linked_copy("pkg3")
        with spy:
            self.assertEqual(self.resolve(s, self.src), t1)
            self.assertEqual(self.resolve(s, src2), t2)
            self.resolve(s, src3)
        self.assertEqual(stored, [])

    def test_identity_on_another_device_never_matches(self) -> None:
        src2 = self._linked_copy("pkg2")
        s = self.store()
        self.resolve(s, self.src)
        real_fstat = os.fstat

        class OtherDevice:
            def __init__(self, st: os.stat_result) -> None:
                self._st = st

            def __getattr__(self, name: str):
                return self._st.st_dev + 1 if name == "st_dev" else getattr(self._st, name)

        stored, spy = self._reads()
        with spy, mock.patch.object(os, "fstat", lambda fd: OtherDevice(real_fstat(fd))):
            t2 = self.resolve(s, src2)
        self.assertEqual(sorted(stored), ["pkg2/lib/fa", "pkg2/lib/fb", "pkg2/lib/sub/fc"])
        self.assertEqual(_tree_files(t2), _tree_files(str(self.src)))

    def test_removed_object_is_not_reused(self) -> None:
        src2 = self._linked_copy("pkg2")
        s = self.store()
        t1 = self.resolve(s, self.src)
        obj = [p for p in s.objects.rglob("*") if p.is_file() and p.read_text() == "fa" * 1000]
        self.assertEqual(len(obj), 1)
        obj[0].unlink()  # as if collected, while its identity entry stays
        stored, spy = self._reads()
        with spy:
            t2 = self.resolve(s, src2)
        self.assertEqual(stored, ["pkg2/lib/fa"])
        self.assertEqual(_tree_files(t2), _tree_files(t1))
        self.assertTrue(obj[0].is_file())
        with spy:  # the entry now names the stored object again
            self.resolve(s, self._linked_copy("pkg3"))
        self.assertEqual(stored, ["pkg2/lib/fa"])

    def test_identity_is_device_inode_size_and_mtime(self) -> None:
        s = self.store()
        t1 = self.resolve(s, self.src)
        fa, fb = self.src / "fa", self.src / "fb"
        st_a = fa.stat()
        stored, spy = self._reads()
        with spy:
            os.chmod(fa, 0o644)  # ctime only
            self.assertEqual(self.resolve(s, self.src), t1)
            with open(fa, "r+") as f:  # same inode, size and mtime: trusted (the documented assumption)
                f.write("fz" * 1000)
            os.utime(fa, ns=(st_a.st_atime_ns, st_a.st_mtime_ns))
            self.assertEqual(self.resolve(s, self.src), t1)
            self.assertEqual(stored, [])
            os.utime(fa, ns=(st_a.st_atime_ns, st_a.st_mtime_ns + 1_000_000))  # a new mtime
            with open(fb, "a") as f:  # a new size; its mtime restored
                f.write("fb")
            st_b = (self.src / "sub" / "fc").stat()
            os.utime(fb, ns=(st_b.st_atime_ns, st_b.st_mtime_ns))
            t2 = self.resolve(s, self.src)
        self.assertEqual(sorted(stored), ["pkg/lib/fa", "pkg/lib/fb"])
        self.assertEqual(Path(t2, "fa").read_text(), "fz" * 1000)
        self.assertEqual(Path(t2, "fb").read_text(), "fb" * 1001)

    def test_version_1_index_is_read_ignoring_ctime(self) -> None:
        s = self.store()
        t1 = self.resolve(s, self.src)
        sdir = s.srcs / mirror._hash(str(self.src))
        idx = json.loads((sdir / "index.json").read_text())
        old = {rel: [e[1], e[2], e[3], 12345, e[4]] for rel, e in idx["files"].items()}
        (sdir / "index.json").write_text(json.dumps({**idx, "version": 1, "files": old}))
        for p in list(s.idents.rglob("*")):  # a version 1 store has no idents/
            if p.is_symlink():
                p.unlink()
        stored, spy = self._reads()
        with spy:
            self.assertEqual(self.resolve(s, self.src), t1)
            self.resolve(s, self._linked_copy("pkg2"))  # recorded from the upgraded index
        self.assertEqual(stored, [])
        self.assertEqual(json.loads((sdir / "index.json").read_text())["version"], 2)

    def test_job_reuses_its_snapshot_without_the_source(self) -> None:
        s = self.store()
        t1 = self.resolve(s, self.src, "job-1")
        (self.src / "fa").write_text("fz" * 1000)
        self.assertEqual(self.resolve(s, self.src, "job-1"), t1)
        os.rename(self.net / "pkg", self.net / "gone")  # later calls of the job do not look
        with mock.patch.object(fstype, "is_network_fs", side_effect=AssertionError("statfs")):
            self.assertEqual(self.resolve(s, self.src, "job-1"), t1)
        os.rename(self.net / "gone", self.net / "pkg")
        t2 = self.resolve(s, self.src, "job-2")
        self.assertNotEqual(t1, t2)
        self.assertEqual(Path(t2, "fa").read_text(), "fz" * 1000)
        self.assertEqual(self.resolve(s, self.local, "job-1"), str(self.local))
        with mock.patch.object(fstype, "is_network_fs", side_effect=AssertionError("statfs")):
            self.assertEqual(self.resolve(s, self.local, "job-1"), str(self.local))

    def test_outside_a_job_every_call_validates(self) -> None:
        s = self.store()
        self.resolve(s, self.src)
        (self.src / "fa").write_text("fy" * 1000)
        self.assertEqual(Path(self.resolve(s, self.src), "fa").read_text(), "fy" * 1000)

    def test_full_object_link_count_falls_back_to_a_copy(self) -> None:
        s = self.store()
        real_link = os.link

        def link(src, dst, *a, **kw):
            if ".tmp-" in str(dst) and Path(dst).name == "fa":
                raise OSError(errno.EMLINK, "Too many links")
            return real_link(src, dst, *a, **kw)

        with mock.patch.object(os, "link", link):
            tree = self.resolve(s, self.src)
        self.assertEqual(Path(tree, "fa").read_text(), "fa" * 1000)
        self.assertEqual(Path(tree, "fa").stat().st_nlink, 1)

    def test_collect(self) -> None:
        s = self.store()
        old_boot = self.root / "boot-b0"
        (old_boot / "objects").mkdir(parents=True)
        t1 = self.resolve(s, self.src, "job-1")
        (self.src / "fa").write_text("fq" * 1000)
        t2 = self.resolve(s, self.src, "job-2")
        other = self.local / "other"
        other.mkdir()
        (other / "fo").write_text("fo" * 1000)
        with mock.patch.object(fstype, "is_network_fs", lambda p: True):
            t3 = self.resolve(s, other)
        (s.tmp / "obj-crashed").write_text("partial")
        with s.resolving():  # a call resolving: opportunistic collection does not wait
            self.assertIsNone(s.collect(wait=False))
        self.assertTrue(s.collect_due())
        res = s.collect(24)
        self.assertEqual(res, {"boots": 1, "trees": 0, "jobs": 0, "objects": 0, "bytes": 0, "idents": 1})
        # the old fa's identity: its object stays (t1 links it), but no index has it any more
        self.assertFalse(s.collect_due())
        self.assertEqual(list(s.tmp.iterdir()), [])

        long_ago = time.time() - 48 * 3600
        for t in (t1, t3):
            os.utime(t, (long_ago, long_ago))
        res = s.collect(24)
        self.assertEqual((res["trees"], res["jobs"]), (2, 1))
        self.assertEqual(res["objects"], 2)  # the old fa and fo: no tree links them
        self.assertEqual(res["idents"], 1)  # fo's: in no remaining index
        self.assertFalse(Path(t1).exists())
        self.assertFalse(Path(t3).exists())
        self.assertFalse(Path(t3).parent.parent.exists())  # a source with no tree left
        self.assertEqual(_tree_files(t2)["fa"], "fq" * 1000)
        self.assertEqual(self.resolve(s, self.src, "job-2"), t2)
        self.assertIsNone(s._job_record(s.jobs / "job-1" / mirror._hash(str(self.src)), str(self.src)))
        self.assertEqual(self.resolve(s, self.src, "job-1"), t2)  # validated again: unchanged since t2

        os.utime(t2, (long_ago, long_ago))
        self.assertEqual(s.collect(24)["idents"], 3)
        self.assertEqual([f for _, _, fs in os.walk(s.objects) for f in fs], [])
        self.assertEqual([f for _, _, fs in os.walk(s.idents) for f in fs], [])
        self.assertEqual(list(s.srcs.iterdir()), [])
        self.assertEqual(json.loads(json.dumps(s.collect(24)))["objects"], 0)


if __name__ == "__main__":
    unittest.main()
