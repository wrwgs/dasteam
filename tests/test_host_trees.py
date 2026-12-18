"""Host trees: writable per-job copies of the workspace (`dasteam tree sync`/`gc`), a job placed on
a worker running there whole in one snapshot, the placement fields the queue ignores, the
worker's path rewrite and tree removal, and schema 28."""

from __future__ import annotations

import dataclasses
import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli as dasteam_cli
from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import mirror
from dasteam.queue.dispatcher import LOCAL_WORKER_NAME, REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import REMOTE_IGNORED, validate_manifest
from dasteam.queue.mirror import MirrorStore
from dasteam.queue.scheduler import LOCAL_HOST, PlanResult
from dasteam.queue.worker import QueueWorker, rewrite_run_spec, worker_cmd_key
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import UsageError
from test_shard_placement import _history, _plan, _running, _spec, _view


def _metrics(*, cores: float = 16.0, busy_pct: float = 5.0) -> HostMetrics:
    return HostMetrics(
        cores_total=int(cores), cores_effective=cores, cpu_busy_pct=busy_pct, cpu_idle_pct=100.0 - busy_pct,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=38.0,
    )


def _chmod_writable(root: Path) -> None:
    for dp, dns, _ in os.walk(root):
        for d in dns:
            p = os.path.join(dp, d)
            if not os.path.islink(p):
                os.chmod(p, 0o755)


class TempDirCase(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(os.path.realpath(self._td.name))

    def tearDown(self) -> None:
        _chmod_writable(self.tmp)  # the mirror's own trees are read-only
        self._td.cleanup()


# ------------------------------------------------------------------
# dasteam tree sync / gc
# ------------------------------------------------------------------

def _git(workspace: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(workspace), *args], stderr=subprocess.STDOUT)


def _commit_workspace(workspace: Path) -> str:
    _git(workspace, "init", "--quiet")
    _git(workspace, "add", ".")
    _git(workspace, "-c", "user.name=Queue Test", "-c", "user.email=queue@example.com",
         "-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "source")
    return _git(workspace, "rev-parse", "HEAD^{tree}").decode().strip()


class TestGitTreeIdentity(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "checkout"
        self.ws.mkdir()
        self.file = self.ws / "src.txt"
        self.file.write_text("original")
        (self.ws / ".gitignore").write_text("ignored.txt\n")
        self.tree = _commit_workspace(self.ws)

    def sync(self, source: Path | None = None, name: str = "job") -> dict:
        return mirror.ensure_tree(self.tmp / "mirror", source or self.ws, self.tmp / name)

    def test_clean_linked_worktree_and_reuse_after_source_change(self) -> None:
        linked = self.tmp / "linked"
        _git(self.ws, "worktree", "add", "--detach", str(linked), "HEAD")
        self.assertTrue((linked / ".git").is_file())
        first = self.sync(linked)
        (linked / "src.txt").write_text("edited later")
        again = self.sync(linked)
        self.assertEqual(first["source_tree"], self.tree)
        self.assertEqual(again["source_tree"], self.tree)
        self.assertTrue(again["reused"])

    def test_tracked_changes_suppress_tree_id_but_untracked_files_do_not(self) -> None:
        self.file.write_text("edited")
        dirty = self.sync(name="dirty")
        self.assertNotIn("source_tree", dirty)
        self.assertEqual(dirty["source_tree_reason"], "tracked changes")
        self.file.write_text("original")
        (self.ws / "untracked").write_text("new")
        self.assertEqual(self.sync(name="untracked")["source_tree"], self.tree)

    def test_ignored_content_is_not_covered_by_git_tree_id(self) -> None:
        (self.ws / "ignored.txt").write_text("outside the Git tree")
        self.assertEqual(self.sync()["source_tree"], self.tree)
        self.assertTrue((self.tmp / "job" / "ignored.txt").is_file())

    def test_git_metadata_must_describe_the_synced_root(self) -> None:
        child = self.ws / "child"
        child.mkdir()
        self.assertNotIn("source_tree", self.sync(child, "child-job"))
        external = self.tmp / "non-git"
        external.mkdir()
        no_git = self.sync(external, "external-job")
        self.assertNotIn("source_tree", no_git)
        self.assertEqual(no_git["source_tree_reason"], "no Git metadata")

    def test_clean_tree_change_during_sync_omits_identity(self) -> None:
        sync_tree = MirrorStore.sync_tree

        def change_after_copy(store, source, destination, **kwargs):
            snapshot = sync_tree(store, source, destination, **kwargs)
            self.file.write_text("replacement")
            _commit_workspace(self.ws)
            return snapshot

        with mock.patch.object(MirrorStore, "sync_tree", change_after_copy):
            result = self.sync()
            self.assertNotIn("source_tree", result)
            self.assertEqual(result["source_tree_reason"], "Git tree changed during sync")
        self.assertNotEqual(_git(self.ws, "rev-parse", "HEAD^{tree}").decode().strip(), self.tree)

    def test_git_errors_are_recorded(self) -> None:
        with mock.patch("dasteam.queue.mirror.subprocess.check_output", side_effect=OSError("git unavailable")):
            result = self.sync()
        self.assertNotIn("source_tree", result)
        self.assertIn("git unavailable", result["source_tree_reason"])


class TestTreeSync(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        (self.ws / "pkg" / "sub").mkdir(parents=True)
        (self.ws / "a.txt").write_text("alpha")
        (self.ws / "pkg" / "sub" / "b.txt").write_text("beta")
        (self.ws / "run.sh").write_text("#!/bin/sh\necho hi\n")
        os.chmod(self.ws / "run.sh", 0o755)
        os.symlink("a.txt", self.ws / "link")
        for excluded in (".lake/build/o", "pkg/.lake/x", "rust/target/debug/y"):
            (self.ws / excluded).parent.mkdir(parents=True, exist_ok=True)
            (self.ws / excluded).write_text("output")
        (self.ws / ".git").write_text("gitdir: elsewhere\n")  # a worktree's .git is a file
        self.root = self.tmp / "mirror"
        self.dest = self.tmp / "trees" / "j1" / "ws"

    def test_file_limit_stops_before_copying_any_objects(self) -> None:
        with mock.patch.object(MirrorStore, "_ingest", side_effect=AssertionError("copy started")) as ingest:
            with self.assertRaisesRegex(mirror.MirrorError, r"file limit 2: found 3 regular files"):
                mirror.ensure_tree(self.root, self.ws, self.dest, job="j1", max_files=2)
            ingest.assert_not_called()
        self.assertFalse(self.dest.exists())
        objects = self.root / "objects"
        self.assertFalse(objects.exists() and any(objects.rglob("*.*")))

    def test_tree_copy_telemetry_distinguishes_reuse_and_cached_snapshot(self) -> None:
        expected = len(b"alpha") + len(b"beta") + len(b"#!/bin/sh\necho hi\n")
        cold = mirror.ensure_tree(self.root, self.ws, self.dest, job="j1")
        self.assertEqual(cold["snapshot_bytes"], expected)
        self.assertEqual(cold["source_bytes_copied"], expected)
        self.assertFalse(cold["reused"])
        reused = mirror.ensure_tree(self.root, self.ws, self.dest, job="j1")
        self.assertEqual(reused["snapshot_bytes"], expected)
        self.assertEqual(reused["source_bytes_copied"], 0)
        self.assertTrue(reused["reused"])
        warm = mirror.ensure_tree(self.root, self.ws, self.tmp / "trees" / "j2" / "ws", job="j2")
        self.assertEqual(warm["snapshot_bytes"], expected)
        self.assertEqual(warm["source_bytes_copied"], 0)
        self.assertFalse(warm["reused"])

    def test_file_limit_inclusive_excludes_git_builds_and_links(self) -> None:
        rec = mirror.ensure_tree(self.root, self.ws, self.dest, job="j1", max_files=3)
        self.assertEqual(rec["file_count"], 3)

    def test_tree_is_hard_linked_read_only_sources_in_writable_directories(self) -> None:
        rec = mirror.ensure_tree(self.root, self.ws, self.dest, job="j1")
        self.assertFalse(rec["reused"])
        files = sorted(str(p.relative_to(self.dest)) for p in self.dest.rglob("*") if not p.is_dir())
        self.assertEqual(files, ["a.txt", "link", "pkg/sub/b.txt", "run.sh"])  # without .lake, target, .git
        self.assertEqual(os.readlink(self.dest / "link"), "a.txt")
        st = os.stat(self.dest / "a.txt")
        self.assertGreaterEqual(st.st_nlink, 2)  # a hard link of the stored object
        objects = [p for p in (self.root).rglob("*") if p.is_file() and p.parent.parent.name == "objects"]
        self.assertIn(st.st_ino, {os.stat(p).st_ino for p in objects})
        self.assertEqual(stat.S_IMODE(st.st_mode), 0o444)
        self.assertEqual(stat.S_IMODE(os.stat(self.dest / "run.sh").st_mode), 0o555)
        # Directories are writable: a build creates its outputs beside the sources
        (self.dest / "pkg" / ".lake").mkdir()
        (self.dest / "pkg" / ".lake" / "out").write_text("built")
        if os.geteuid() != 0:  # root writes through any mode
            with self.assertRaises(PermissionError):
                (self.dest / "a.txt").write_text("changed")
        self.assertEqual((self.ws / "a.txt").read_text(), "alpha")
        self.assertEqual(mirror.tree_record(self.dest)["snapshot"], rec["snapshot"])

    def test_later_shards_reuse_the_tree_and_a_new_tree_sees_the_new_content(self) -> None:
        first = mirror.ensure_tree(self.root, self.ws, self.dest, job="j1")
        (self.dest / "out").mkdir()
        (self.dest / "out" / "lib").write_text("from the first build")
        (self.ws / "a.txt").write_text("alpha 2")  # after the snapshot
        again = mirror.ensure_tree(self.root, self.ws, self.dest, job="j1")
        self.assertTrue(again["reused"])
        self.assertEqual(again["snapshot"], first["snapshot"])
        self.assertEqual((self.dest / "out" / "lib").read_text(), "from the first build")
        self.assertEqual((self.dest / "a.txt").read_text(), "alpha")  # a snapshot: not seen there
        other = mirror.ensure_tree(self.root, self.ws, self.tmp / "trees" / "j2" / "ws", job="j2")
        self.assertNotEqual(other["snapshot"], first["snapshot"])
        self.assertEqual((self.tmp / "trees" / "j2" / "ws" / "a.txt").read_text(), "alpha 2")

    def test_an_interrupted_sync_is_redone(self) -> None:
        self.dest.mkdir(parents=True)  # a tree without its record: an interrupted sync
        (self.dest / "partial").write_text("x")
        rec = mirror.ensure_tree(self.root, self.ws, self.dest)
        self.assertFalse(rec["reused"])
        self.assertFalse((self.dest / "partial").exists())
        self.assertEqual((self.dest / "a.txt").read_text(), "alpha")

    def test_collection_keeps_the_objects_of_a_job_tree(self) -> None:
        mirror.ensure_tree(self.root, self.ws, self.dest, job="j1")
        store = MirrorStore(self.root)
        store.collect(max_idle_hours=0.0)  # every snapshot tree under srcs/ is idle now
        self.assertEqual((self.dest / "pkg" / "sub" / "b.txt").read_text(), "beta")
        self.assertGreaterEqual(os.stat(self.dest / "a.txt").st_nlink, 2)  # the object stayed

    def test_cli_sync_prints_the_snapshot(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = dasteam_cli(["tree", "sync", str(self.ws), str(self.dest), "--root", str(self.root), "--job", "j1"])
        self.assertEqual(rc, 0)
        snap = mirror.tree_record(self.dest)["snapshot"]
        self.assertTrue(buf.getvalue().startswith(f"{self.dest}: snapshot {snap} synced in "), buf.getvalue())
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = dasteam_cli(["--json", "tree", "sync", str(self.ws), str(self.dest), "--root", str(self.root)])
        self.assertEqual((rc, json.loads(buf.getvalue())["reused"]), (0, True))


class TestMirroredFile(TempDirCase):
    def test_a_file_on_a_network_filesystem_is_read_from_the_mirror_of_its_directory(self) -> None:
        net = self.tmp / "net"
        (net / "artifacts" / "out").mkdir(parents=True)
        lib = net / "artifacts" / "out" / "libx.a"
        lib.write_bytes(b"archive" * 100)
        local = self.tmp / "local.a"
        local.write_bytes(b"local")
        with mock.patch.object(mirror.fstype, "is_network_fs",
                               lambda p: os.path.realpath(p).startswith(str(net) + os.sep)):
            store = MirrorStore(self.tmp / "root", boot="b1")
            env = mirror.mirror_env({"LIB": str(lib), "OTHER": str(local)}, ["LIB", "OTHER"], store, "j1")
        self.assertEqual(env["OTHER"], str(local))
        self.assertTrue(env["LIB"].startswith(str(self.tmp / "root") + os.sep), env["LIB"])
        self.assertEqual(os.path.basename(env["LIB"]), "libx.a")
        self.assertEqual(Path(env["LIB"]).read_bytes(), b"archive" * 100)


# ------------------------------------------------------------------
# The worker's path rewrite
# ------------------------------------------------------------------

class TestPathRewrite(unittest.TestCase):
    def test_workspace_prefix_is_mapped_at_path_boundaries(self) -> None:
        ws, tree = "/w/ws", "/trees/j1/ws-abc"
        spec = {
            "cwd": "/w/ws/verex-ir",
            "env": {"VEREX_ROOT": "/w/ws", "LEAN_PATH": "/w/ws/a/.lake:/w/ws2/b", "OTHER": "/w/ws.old"},
            "cmd": ["lake", "build", "--dir=/w/ws/x", "/w/wsx", "'/w/ws/q'"],
        }
        out = rewrite_run_spec(spec, ws, tree)
        self.assertEqual(out["cwd"], f"{tree}/verex-ir")
        self.assertEqual(out["env"], {"VEREX_ROOT": tree, "LEAN_PATH": f"{tree}/a/.lake:/w/ws2/b",
                                      "OTHER": "/w/ws.old"})
        self.assertEqual(out["cmd"], ["lake", "build", f"--dir={tree}/x", "/w/wsx", f"'{tree}/q'"])
        s = rewrite_run_spec({"cwd": "/w/ws", "cmd": "cd /w/ws && VEREX_ROOT=/w/ws/ make -C /w/ws2"}, ws, tree)
        self.assertEqual(s["cmd"], f"cd {tree} && VEREX_ROOT={tree}/ make -C /w/ws2")
        self.assertEqual(spec["cwd"], "/w/ws/verex-ir")  # the dispatcher's spec is left as it was
        # What the boundaries do not map is refused, also a path that merely ends in the workspace's
        # (the safe side: the run then uses the home build)
        for cmd in (["cc", "-I/w/ws/inc"], ["ls", "/v/w/ws/c"], ["ls", "/w/ws/../other"]):
            with self.subTest(cmd=cmd), self.assertRaises(mirror.MirrorError):
                rewrite_run_spec({"cwd": "/w/ws", "cmd": cmd}, ws, tree)


# ------------------------------------------------------------------
# Manifest: the placement fields are ignored
# ------------------------------------------------------------------

class TestPlacementFields(TempDirCase):
    def test_remote_per_host_and_host_tree_get_one_line_and_are_not_kept(self) -> None:
        for field, value in (("per_host", True), ("host_tree", False), ("remote", False), ("per_host", "yes")):
            with self.subTest(field=field):
                m, warns = validate_manifest({"workspace": str(self.tmp), "shards": [
                    {"id": "b", "kind": "build", "cmd": "x", "outputs": ["out"], field: value}]},
                    base_dir=self.tmp, check_paths=False)
                self.assertEqual(warns.count(REMOTE_IGNORED), 1)
                self.assertFalse({"per_host", "host_tree", "remote"} & set(m["shards"][0]))
        _, warns = validate_manifest({"workspace": str(self.tmp), "shards": [{"id": "b", "kind": "build", "cmd": "x"}]},
                                     base_dir=self.tmp, check_paths=False)
        self.assertNotIn(REMOTE_IGNORED, warns)


# ------------------------------------------------------------------
# Schema 28 (jobs.host) and 29 (no placement estimates); instance rows from before
# ------------------------------------------------------------------

class TestSchema(TempDirCase):
    def upgraded(self, version: int) -> None:
        """A store at `version` (27: without `jobs.host`; 28: with the placement estimates)
        migrates to 30: `jobs.host`, and neither `jobs.placed_core_s` nor `shards.start_core_s`."""
        cfg = load_config(home=self.tmp / f"home{version}")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        if version == 27:
            conn.execute("ALTER TABLE jobs DROP COLUMN host")
        else:
            conn.execute("ALTER TABLE jobs ADD COLUMN placed_core_s REAL")
            conn.execute("ALTER TABLE shards ADD COLUMN start_core_s REAL")
        conn.execute(f"PRAGMA user_version = {version}")
        conn.commit()
        conn.close()
        store = LocalStore(cfg)  # migrates
        try:
            self.assertEqual(store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
            self.assertGreaterEqual(SCHEMA_VERSION, 30)
            cols = {r["name"] for r in store.query_sql("SELECT name FROM pragma_table_info('jobs')")}
            cols |= {r["name"] for r in store.query_sql("SELECT name FROM pragma_table_info('shards')")}
            self.assertEqual(({"host", "placed_core_s", "start_core_s"} & cols), {"host"})
            manifest = {"workspace": "/w", "shards": [{"id": "b", "cmd": "x"}]}
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest=manifest)
            self.assertIsNone(store.get_job("j1")["host"])
            store.update_job_state(job_id="j1", state="running", host="mac2",
                                   shards=[{"shard_id": "b", "state": "running"}])
            self.assertEqual(store.get_job("j1")["host"], "mac2")
        finally:
            store.close()

    def test_upgrade_from_27(self) -> None:
        self.upgraded(27)

    def test_upgrade_from_28_drops_the_placement_estimates(self) -> None:
        self.upgraded(28)

    def test_upgrade_from_42_adds_the_build_outputs_per_host(self) -> None:
        """A store at 42 (without `build_hosts` and `jobs.tree_unusable`) migrates: a job's rows of
        the table, its instance rows and its unusable trees are written with its shards and read
        back with the job; deleting the job deletes its rows."""
        cfg = load_config(home=self.tmp / "home42")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        conn.execute("DROP TABLE build_hosts")
        conn.execute("ALTER TABLE jobs DROP COLUMN tree_unusable")
        conn.execute("PRAGMA user_version = 42")
        conn.commit()
        conn.close()
        store = LocalStore(cfg)  # migrates
        try:
            self.assertEqual(store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
            manifest = {"workspace": "/w", "shards": [{"id": "B", "kind": "build", "cmd": "x"}]}
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest=manifest)
            self.assertEqual((store.get_job("j1")["build_hosts"], store.get_job("j1")["tree_unusable"]), ([], []))
            store.update_job_state(
                job_id="j1", instances=[{"shard_id": "B@mac2", "instance_of": "B"}],
                shards=[{"shard_id": "B@mac2", "state": "ready", "ready_at": 1.0}],
                build_hosts=[{"build_id": "B", "host": "__local__", "state": "done", "run": "B", "tree": "home"},
                             {"build_id": "B", "host": "mac2", "state": "pending", "run": "B@mac2"}],
                tree_unusable=["w3"])
            job = store.get_job("j1")
            self.assertEqual([(s["shard_id"], s["state"], s["instance_of"]) for s in job["shards"]],
                             [("B", "ready", None), ("B@mac2", "ready", "B")])
            self.assertEqual([(r["build_id"], r["host"], r["state"], r["run"]) for r in job["build_hosts"]],
                             [("B", "__local__", "done", "B"), ("B", "mac2", "pending", "B@mac2")])
            self.assertEqual(job["tree_unusable"], ["w3"])
            store.update_job_state(job_id="j1", build_hosts=[{"build_id": "B", "host": "mac2", "state": None}])
            self.assertEqual([r["host"] for r in store.get_job("j1")["build_hosts"]], ["__local__"])
            with store._tx(write=True) as c:
                c.execute("DELETE FROM jobs WHERE id = 'j1'")
            self.assertEqual(store.query_sql("SELECT COUNT(*) AS n FROM build_hosts")[0]["n"], 0)
        finally:
            store.close()

    def test_upgrade_from_42_backfills_the_builds_done_where_they_ran(self) -> None:
        """A job queued or running from before 43 has its done builds' outputs where the attempt
        ran (`attempt_host`, `tree`): the migration writes those rows and no others, so a shard
        placed there asks for no build, and one after a build without that evidence asks for it."""
        cfg = load_config(home=self.tmp / "home42b")
        store = LocalStore(cfg)
        specs = [_spec("B1", kind="build"), _spec("B2", kind="build"), _spec("B3", kind="build"),
                 _spec("B4", kind="build"), _spec("B5", kind="build"), _spec("B6", kind="build"),
                 _spec("T1", after=["B1", "B2"]), _spec("T2", after=["B5"]), _spec("T3", after=["B6"])]
        worker = {"attempt_host": f"{REMOTE_HOST_PREFIX}mac2", "tree": "host", "started_at": 10.0, "ended_at": 20.0}
        states = {
            "B1": {"state": "done", **worker}, "B2": {"state": "done", **worker, "started_at": 11.0},
            "B3": {"state": "running", "attempt_host": f"{REMOTE_HOST_PREFIX}mac2", "tree": "host"},
            "B4": {"state": "pending"},
            "B5": {"state": "done", "tree": "host", "started_at": 10.0, "ended_at": 20.0},  # no attempt_host
            "B6": {"state": "done", "attempt_host": "box", "tree": "home", "started_at": 1.0, "ended_at": 2.0},
            "T1": {"state": "ready", "ready_at": 900.0}, "T2": {"state": "ready", "ready_at": 900.0},
            "T3": {"state": "ready", "ready_at": 900.0},
        }
        for jid, jstate in (("live", "running"), ("ended", "done")):
            store.submit_job(job_id=jid, queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest={"workspace": "/ws", "shards": specs})
            store.update_job_state(job_id=jid, state=jstate, host="mac2",
                                   shards=[{"shard_id": k, **v} for k, v in states.items()])
        store.close()
        conn = sqlite3.connect(cfg.db_path)
        conn.execute("DROP TABLE build_hosts")
        conn.execute("ALTER TABLE jobs DROP COLUMN tree_unusable")
        conn.execute("PRAGMA user_version = 42")
        conn.commit()
        conn.close()
        store = LocalStore(cfg)  # migrates
        try:
            live, ended = store.get_job("live"), store.get_job("ended")
            self.assertEqual(
                [(r["build_id"], r["host"], r["state"], r["run"], r["tree"], r["started_at"], r["ended_at"])
                 for r in live["build_hosts"]],
                [("B1", "mac2", "done", "B1", "host", 10.0, 20.0), ("B2", "mac2", "done", "B2", "host", 11.0, 20.0),
                 ("B6", LOCAL_HOST, "done", "B6", "home", 1.0, 2.0)])
            self.assertEqual(ended["build_hosts"], [])

            def built(job_id: str, build: str, host: str) -> tuple[str, float | None] | None:
                row = next((r for r in live["build_hosts"] if (r["build_id"], r["host"]) == (build, host)), None)
                return None if row is None else (row["state"], 0.0)

            def placed(task: str) -> PlanResult:
                # The job with its builds and that one task to place.
                job = {**live, "shards": [s for s in live["shards"] if s["shard_id"][0] == "B" or s["shard_id"] == task]}
                # The dispatcher host is full for 30 minutes: the shard goes to mac2.
                workers = [_view(LOCAL_WORKER_NAME, 22.0, _running(LOCAL_WORKER_NAME, 22, ends_in_s=1800.0)), _view("mac2", 16.0)]
                return _plan([job], workers, history=_history(600.0), host_builds=built)

            res = placed("T1")
            self.assertEqual(res.host_builds, [])
            self.assertEqual((res.placed[("live", "T1")]["host"], res.placed[("live", "T1")].get("ready_s", 0.0)),
                             ("mac2", 0.0))
            self.assertEqual([c.shard_id for c in res.starts], ["T1"])
            # A build done without a recorded host has no row: it runs again where the shard goes.
            self.assertEqual(placed("T2").host_builds, [("live", "B5", "mac2")])
            # A build done at home: placed on the dispatcher host, nothing is asked.
            res = _plan([{**live, "shards": [s for s in live["shards"] if s["shard_id"] in ("B6", "T3")]}],
                        [_view(LOCAL_WORKER_NAME, 22.0), _view("mac2", 16.0, _running("mac2", 16, ends_in_s=1800.0))],
                        history=_history(600.0), host_builds=built)
            self.assertEqual((res.host_builds, [c.shard_id for c in res.starts]), ([], ["T3"]))
        finally:
            store.close()


# ------------------------------------------------------------------
# End to end: a job placed on a worker with host trees runs there whole
# ------------------------------------------------------------------

BUILD = (
    "import os, pathlib\n"
    "pathlib.Path('out').mkdir(exist_ok=True)\n"
    "pathlib.Path('out/x').write_text('built from ' + open('src.txt').read() + ' in ' + os.getcwd())\n"
)
TASK = (
    "import os, sys\n"
    "print('cwd', os.getcwd())\n"
    "print('root', os.environ['WS_ROOT'])\n"
    "print('src', open('src.txt').read())\n"
    "print('read', open(sys.argv[1]).read())\n"
    "print('source tree', os.environ.get('QUEUE_SOURCE_TREE'))\n"
)


class TestEndToEndJobTree(TempDirCase):
    """A job of a build B and tasks T1, T2 after it, each placed on mac2: all three run in mac2's
    copy of the workspace, one snapshot of it; the home workspace is not touched."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        self.ws.mkdir()
        (self.ws / "src.txt").write_text("v1")
        self.cfg = load_config(home=self.tmp / "home1")
        # One core here, sixteen on mac2: the job (B of 4 cores: 180 core-s, 90 s on its critical
        # path) finishes sooner there
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                                 cpu_limit_cores=1.0)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        self.trees = self.tmp / "trees"
        self.worker = QueueWorker(
            self.store, self.cfg, name="mac2", queue_name="default", accepts={"task"},
            qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5), containment=PosixPgidBackend(),
            work_home=self.tmp / "home2", host_trees=self.trees, mirror_root=str(self.tmp / "mirror"),
        )

    def tearDown(self) -> None:
        if self.worker._trash_thread is not None:
            self.worker._trash_thread.join(30.0)
        self.worker._release_lock()
        self.disp._release_lock()
        self.store.close()
        super().tearDown()

    def submit(self) -> None:
        task = [sys.executable, "-c", TASK, str(self.ws / "out" / "x")]
        raw = {
            "workspace": str(self.ws),
            "env": {"WS_ROOT": str(self.ws), "QUEUE_SOURCE_TREE": "f" * 40},
            "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": ".",
                 "outputs": ["out"], "cores": 4, "mem_gib": 0.5, "expected_s": 30},
                {"id": "T1", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 30, "cmd": task},
                {"id": "T2", "after": ["T1"], "cores": 1, "mem_gib": 0.5, "expected_s": 30, "cmd": task},
            ],
        }
        # Submitted from a host of 16 cores (the declared cores are not clamped to this host's 1)
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.cfg.queue_config("default"),
                                                                      cpu_limit_cores=None))
        self.store.submit_job(job_id="j-ht", queue_name="default", who="alice", team="default", prio="medium",
                              label="host-trees", manifest=manifest)

    def tick_until(self, cond, what: str, timeout: float = 30.0) -> dict:
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.disp.tick()
            self.worker.tick()
            job = self.store.get_job("j-ht")
            if cond(job):
                return job
            time.sleep(0.05)
        self.fail(f"timed out waiting for {what}: {json.dumps(self.store.get_job('j-ht')['shards'])}")

    @staticmethod
    def row(job: dict, sid: str) -> dict:
        return next(s for s in job["shards"] if s["shard_id"] == sid)

    def events(self) -> list[dict]:
        return [json.loads(ln) for ln in self.disp.events.path.read_text().splitlines()]

    def test_excess_tree_falls_back_home_with_reason(self) -> None:
        (self.ws / "extra1").write_text("1")
        (self.ws / "extra2").write_text("2")
        self.disp.qcfg.tree_max_files = 2
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            job = self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")
        # B could not use a tree on mac2: the job runs no shard in a tree there any more, all at home
        self.assertEqual((job["state"], job["tree_unusable"]), ("done", ["mac2"]))
        self.assertEqual({self.row(job, s)["tree"] for s in ("B", "T1", "T2")}, {"home"})
        events = self.events()
        prep = [e for e in events if e.get("ev") == "tree_preparation" and e.get("ok") is False]
        self.assertEqual(len(prep), 1)
        self.assertIn("file limit 2: found 3 regular files", prep[0]["reason"])
        self.assertTrue(any(e.get("ev") == "tree_unusable" for e in events))
        self.assertFalse(mirror.job_tree_path(self.trees, "j-ht", str(self.ws)).exists())

    def test_the_whole_job_runs_in_one_snapshot_of_its_tree(self) -> None:
        self._check_job_tree(_commit_workspace(self.ws))

    def test_manifest_cannot_supply_identity_when_metadata_is_missing(self) -> None:
        self._check_job_tree(None)

    def _check_job_tree(self, source_tree: str | None) -> None:
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit()
            self.tick_until(lambda j: self.row(j, "T1")["state"] == "done", "T1")
            (self.ws / "src.txt").write_text("v2")  # a change after the job's snapshot
            job = self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")
            self.disp.tick()
            self.worker.tick()  # the job ended: the worker removes its tree
        self.assertEqual((job["state"], job["host"]), ("done", None))
        tree = mirror.job_tree_path(self.trees, "j-ht", str(self.ws))
        for sid in ("B", "T1", "T2"):
            r = self.row(job, sid)
            self.assertEqual((r["tree"], r["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}mac2"), sid)
        for sid in ("T1", "T2"):
            log = Path(self.row(job, sid)["log_path"]).read_text()
            self.assertIn(f"cwd {tree}\n", log)
            self.assertIn(f"root {tree}\n", log)
            self.assertIn(f"source tree {source_tree}\n", log)
            self.assertIn("src v1\n", log)  # the snapshot taken at placement, also after the change
            self.assertIn(f"read built from v1 in {tree}\n", log)  # B's output, built once, in the tree
        self.assertFalse((self.ws / "out").exists())  # nothing ran in the home workspace
        starts = {e["shard"]: e for e in self.events() if e["ev"] == "start"}
        self.assertEqual({starts[s]["snapshot"] for s in ("T1", "T2")} - {None}, {starts["T2"]["snapshot"]})
        placed = starts["B"]["placed"]  # 30 s on both: a tie, to mac2 (more free cores)
        self.assertEqual((placed["host"], placed["finish_s"]), ("mac2", {"mac2": 30.0, self.cfg.queue_local_name: 30.0}))
        self.assertFalse(mirror.job_trees_dir(self.trees, "j-ht").exists())


class TestWorkerTreeEnv(TempDirCase):
    def test_tree_env_only_for_runs_in_a_host_tree(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        store = LocalStore(cfg)
        cache = {"LAKE_CACHE_DIR": "/vol/lake-cache", "LAKE_ARTIFACT_CACHE": "true"}
        w = QueueWorker(store, cfg, name="mac2", queue_name="default", containment=PosixPgidBackend(),
                        work_home=self.tmp / "wh", host_trees=self.tmp / "trees", mirror_root=str(self.tmp / "m"),
                        tree_env=cache)
        try:
            spec = {"env": {"VEREX_ROOT": "/w/ws", "LAKE_CACHE_DIR": "/home/cache"}}
            home = w.shard_env(spec, Path("/out"), in_tree=False)
            self.assertEqual(home, {"VEREX_ROOT": "/w/ws", "LAKE_CACHE_DIR": "/home/cache", "QUEUE_OUT": "/out",
                                    "VQ_OUT": "/out", "QUEUE_WORKER": "mac2"})
            self.assertFalse(any(k.startswith("LAKE_") and k not in spec["env"] for k in home))
            tree = w.shard_env(spec, Path("/out"), in_tree=True)
            self.assertEqual({k: tree[k] for k in cache}, cache)  # the worker's value wins
            with self.assertRaisesRegex(UsageError, "give --host-trees too"):
                QueueWorker(store, cfg, name="mac3", containment=PosixPgidBackend(), work_home=self.tmp / "w3",
                            tree_env=cache)
        finally:
            w._release_lock()
            store.close()


class TestWorkerTreeRemoval(TempDirCase):
    def test_snapshots_read_only_the_jobs_trees(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        store = LocalStore(cfg)
        trees = self.tmp / "trees"
        w = QueueWorker(store, cfg, name="mac2", queue_name="default", containment=PosixPgidBackend(),
                        work_home=self.tmp / "wh", host_trees=trees, mirror_root=str(self.tmp / "mirror"))
        try:
            for d, job in (("jA", "jA"), (".trash-jB-0000", "jB")):  # a tree put aside is not reported
                (trees / d).mkdir(parents=True)
                (trees / d / "ws.json").write_text(json.dumps({"job": job, "snapshot": f"s-{job}"}))
            self.assertEqual(w._tree_snapshots(), {"jA": "s-jA"})
            # the trash thread removes put-aside trees while the heartbeat lists the jobs' trees
            stop = threading.Event()

            def churn() -> None:
                i = 0
                while not stop.is_set():
                    d = trees / f".trash-x-{i}"
                    (d / "sub").mkdir(parents=True)
                    mirror.remove_tree(d)
                    i += 1

            t = threading.Thread(target=churn, daemon=True)
            t.start()
            try:
                for _ in range(300):
                    self.assertEqual(w._tree_snapshots(), {"jA": "s-jA"})
            finally:
                stop.set()
                t.join(10.0)
        finally:
            w._release_lock()
            store.close()

    def test_trees_of_jobs_not_listed_go(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        store = LocalStore(cfg)
        trees = self.tmp / "trees"
        w = QueueWorker(store, cfg, name="mac2", queue_name="default", containment=PosixPgidBackend(),
                        work_home=self.tmp / "wh", host_trees=trees, mirror_root=str(self.tmp / "mirror"))
        try:
            for j in ("jA", "jB"):
                (mirror.job_trees_dir(trees, j) / "ws" / ".lake").mkdir(parents=True)
            with mock.patch.object(w.sampler, "sample", return_value=_metrics()):
                store.set_queue_meta("default", worker_cmd_key("mac2"), {"t": 1.0, "run": {}})
                w.tick()  # a command without `tree_jobs` (an older dispatcher): nothing goes
                self.assertEqual(sorted(p.name for p in trees.iterdir()), ["jA", "jB"])
                store.set_queue_meta("default", worker_cmd_key("mac2"), {"t": 2.0, "run": {}, "tree_jobs": ["jA"]})
                # The removal runs off the heartbeat: the tick returns while it is still blocked
                release = threading.Event()
                real_remove = mirror.remove_tree

                def slow_remove(path):
                    self.assertTrue(release.wait(10.0))
                    real_remove(path)

                with mock.patch.object(mirror, "remove_tree", slow_remove):
                    state = w.tick()
                    self.assertEqual([p.name for p in trees.iterdir() if not p.name.startswith(".trash-")], ["jA"])
                    release.set()
                    w._trash_thread.join(10.0)
            self.assertEqual([p.name for p in trees.iterdir()], ["jA"])
            self.assertEqual(state["host_trees"], str(trees))
            with self.assertRaisesRegex(UsageError, "needs a mirror store"):
                with mock.patch.dict(os.environ, {mirror.ROOT_ENV: ""}):
                    QueueWorker(store, cfg, name="mac3", containment=PosixPgidBackend(), work_home=self.tmp / "w3",
                                host_trees=trees)
        finally:
            w._release_lock()
            store.close()


if __name__ == "__main__":
    unittest.main()

class TestTreeLimitWorkerCompatibility(unittest.TestCase):
    def test_old_worker_cannot_start_even_a_bound_build_job(self) -> None:
        from dasteam.queue.scheduler import CandidateShard, _WorkerState
        candidate = CandidateShard(job_id='j', shard_id='b', who='w', team='t', prio='medium',
                                   spec={'kind': 'build'}, ready_at=0, bound_gib=1, need_cores=1,
                                   expected_s=1, in_tree=True, target='remote')
        worker = _WorkerState(name='remote', accepts=frozenset(), accepts_any=False,
                              allow_exclusive=False, is_local=False, cpu_budget=4,
                              cpu_avail_raw=4, cpu_avail=4, avail_room_gib=4,
                              active_mem_items=[], running=[], running_count=0,
                              backpressure=None, max_starts=1, host_trees=False)
        self.assertFalse(worker.eligible(candidate))
        worker.host_trees = True
        self.assertTrue(worker.eligible(candidate))
        worker.host_trees = False
        candidate.in_tree = False
        self.assertTrue(worker.eligible(candidate))
