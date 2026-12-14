"""Per-host local builds: writable host trees (`dasteam tree sync`/`gc`), host builds and
their instances `B@H` (per-host readiness, the backfill-only placement, the fallback when an
instance fails), the worker's path rewrite and tree removal, and schema 26."""

from __future__ import annotations

import io
import json
import os
import sqlite3
import stat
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
from dasteam.queue.dispatcher import INSTANCE_FAIL_ALERT, LOCAL_WORKER_NAME, REMOTE_HOST_PREFIX, Dispatcher
from dasteam.queue.manifest import REMOTE_IGNORED, validate_manifest
from dasteam.queue.mirror import MirrorStore
from dasteam.queue.scheduler import (
    Accounts,
    History,
    WorkerView,
    advance_dag,
    host_tree_hosts,
    job_terminal_state,
    plan,
)
from dasteam.queue.worker import QueueWorker, rewrite_run_spec, worker_cmd_key
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import UsageError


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
# Manifest: per_host and host_tree
# ------------------------------------------------------------------

class TestPerHostManifest(TempDirCase):
    def manifest(self, shards: list[dict]) -> dict:
        (self.tmp / "out").mkdir(exist_ok=True)
        raw = {"workspace": str(self.tmp), "shards": shards}
        return validate_manifest(raw, base_dir=self.tmp, check_paths=False)[0]

    def test_valid_chain_and_flags(self) -> None:
        m = self.manifest([
            {"id": "lib", "kind": "build", "cmd": "make", "outputs": ["out/lib"]},
            {"id": "tests", "kind": "build", "cmd": "make t", "outputs": ["out/t"], "after": ["lib"]},
            {"id": "t1", "cmd": "check", "after": ["tests"]},
            {"id": "ub", "cmd": "UB=1 check", "after": ["tests"], "host_tree": False},
        ])
        flags = {s["id"]: (s["per_host"], s["host_tree"]) for s in m["shards"]}
        self.assertEqual(flags, {"lib": (True, True), "tests": (True, True), "t1": (False, True), "ub": (False, False)})

    def test_the_queue_derives_host_builds(self) -> None:
        """A build is a host build when it writes only inside the workspace, may run in a host
        tree, and its ancestors are host builds; `per_host` in a manifest changes nothing."""
        cases = [
            ("a task", [{"id": "x", "cmd": "x", "per_host": True}], {"x": False}),
            ("an output outside", [{"id": "x", "kind": "build", "cmd": "x", "outputs": ["/elsewhere/out"]}],
             {"x": False}),
            ("a default output (the workspace)", [{"id": "x", "kind": "build", "cmd": "x"}], {"x": True}),
            ("one output outside of two", [{"id": "x", "kind": "build", "cmd": "x", "outputs": ["out/a", "/elsewhere/b"]}],
             {"x": False}),
            ("after a build that stays home",
             [{"id": "a", "kind": "build", "cmd": "x", "outputs": ["/elsewhere/a"]},
              {"id": "x", "kind": "build", "cmd": "y", "outputs": ["out/b"], "after": ["a"], "per_host": True}],
             {"a": False, "x": False}),
            ("after a task", [{"id": "a", "cmd": "x"}, {"id": "x", "kind": "build", "cmd": "y", "outputs": ["out/b"],
                                                       "after": ["a"]}], {"a": False, "x": False}),
            ("run outside the workspace", [{"id": "x", "kind": "build", "cmd": "x", "cwd": "/elsewhere",
                                            "outputs": [str(self.tmp / "out/b")]}], {"x": False}),
            ("host_tree = false", [{"id": "x", "kind": "build", "cmd": "x", "outputs": ["out/b"], "host_tree": False}],
             {"x": False}),
            ("per_host = false is ignored", [{"id": "x", "kind": "build", "cmd": "x", "outputs": ["out/b"],
                                              "per_host": False}], {"x": True}),
            ("per_host of any value is ignored", [{"id": "x", "kind": "build", "cmd": "x", "outputs": ["out/b"],
                                                   "per_host": "yes"}], {"x": True}),
        ]
        for what, shards, want in cases:
            with self.subTest(what):
                self.assertEqual({s["id"]: s["per_host"] for s in self.manifest(shards)["shards"]}, want)

    def test_per_host_gets_the_one_line_of_remote(self) -> None:
        (self.tmp / "out").mkdir(exist_ok=True)
        for shard, noted in ((({"id": "b", "kind": "build", "cmd": "x", "outputs": ["out/b"], "per_host": True}), True),
                             (({"id": "b", "kind": "build", "cmd": "x", "outputs": ["out/b"]}), False)):
            _, warns = validate_manifest({"workspace": str(self.tmp), "shards": [shard]}, base_dir=self.tmp,
                                         check_paths=False)
            self.assertEqual(REMOTE_IGNORED in warns, noted)
        _, warns = validate_manifest({"workspace": str(self.tmp), "defaults": {"per_host": True},
                                      "shards": [{"id": "b", "kind": "build", "cmd": "x"}]},
                                     base_dir=self.tmp, check_paths=False)
        self.assertEqual(warns.count(REMOTE_IGNORED), 1)


# ------------------------------------------------------------------
# Schema 26 (instance_of, tree)
# ------------------------------------------------------------------

class TestSchema(TempDirCase):
    def test_upgrade_from_25_adds_instance_columns(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        conn.execute("ALTER TABLE shards DROP COLUMN instance_of")
        conn.execute("ALTER TABLE shards DROP COLUMN tree")
        conn.execute("PRAGMA user_version = 25")
        conn.commit()
        conn.close()
        store = LocalStore(cfg)  # migrates
        try:
            self.assertGreaterEqual(SCHEMA_VERSION, 26)
            self.assertEqual(store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
            cols = {r["name"] for r in store.query_sql("PRAGMA table_info(shards)")}
            self.assertLessEqual({"instance_of", "tree"}, cols)
            manifest = {"workspace": "/w", "shards": [{"id": "b", "cmd": "x"}]}
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest=manifest)
            added = store.add_instance_shards(job_id="j1", instances=[{"shard_id": "b@mac2", "instance_of": "b"}] * 2)
            self.assertEqual(added, ["b@mac2"])
            store.update_job_state(job_id="j1", shards=[{"shard_id": "b@mac2", "tree": "host"}])
            row = next(s for s in store.get_job("j1")["shards"] if s["shard_id"] == "b@mac2")
            self.assertEqual((row["instance_of"], row["state"], row["tree"]), ("b", "pending", "host"))
        finally:
            store.close()


# ------------------------------------------------------------------
# Scheduling: per-host readiness, backfill-only placement, the fallback
# ------------------------------------------------------------------

def _spec(sid: str, *, kind: str = "task", after: list[str] | None = None, cores: int = 2,
          per_host: bool = False, writes: list[str] | None = None) -> dict:
    return {"id": sid, "kind": kind, "cmd": ["run", sid], "cwd": "/w", "cores": cores, "expected_s": 60.0,
            "mem_gib": 1.0, "writes": writes or [], "pools": {}, "after": after or [], "per_host": per_host,
            "host_tree": True, "key_exact": f"cmd:{sid}", "key_family": f"fam:{sid}"}


def _job(jid: str, specs: list[dict], rows: list[dict]) -> dict:
    return {"id": jid, "state": "running", "prio": "medium", "who": "alice", "team": "default",
            "created_at": 100.0, "manifest": {"workspace": "/w", "shards": specs}, "shards": rows}


def _build_job(jid: str = "j1", *, home: str = "running", inst: str | None = None) -> dict:
    rows = [{"shard_id": "B", "state": home, "ended_at": 150.0 if home == "done" else None},
            {"shard_id": "T", "state": "ready" if home == "done" else "pending", "ready_at": 150.0}]
    if inst is not None:
        rows.append({"shard_id": "B@mac2", "state": inst, "instance_of": "B", "ready_at": 101.0,
                     "ended_at": 140.0 if inst in ("done", "failed") else None})
    return _job(jid, [_spec("B", kind="build", per_host=True, writes=["/w/out"]), _spec("T", after=["B"])], rows)


def _workers(*, local_bp: str | None = None, mac2_bp: str | None = None, mac2_budget: float = 8.0) -> list[WorkerView]:
    """The local host and mac2; a host under backpressure starts nothing (an empty host admits any
    one shard whatever its cores, so a full host is modelled by backpressure)."""
    return [
        WorkerView(name=LOCAL_WORKER_NAME, accepts=frozenset({"build", "task"}), allow_exclusive=True, is_local=True,
                   cpu_budget=8.0, cpu_used=0.0, avail_room_gib=20.0, backpressure=local_bp),
        WorkerView(name="mac2", accepts=frozenset({"task"}), is_local=False, cpu_budget=mac2_budget,
                   cpu_used=0.0, avail_room_gib=20.0, backpressure=mac2_bp),
    ]


def _plan(jobs: list[dict], workers: list[WorkerView]):
    return plan(jobs=jobs, running=[], cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=20.0,
                accounts=Accounts(), history=History(), cfg=QueueConfig(max_starts_per_tick=8), now=200.0,
                workers=workers)


class TestPerHostReadiness(unittest.TestCase):
    def test_a_task_is_eligible_on_the_host_whose_instances_are_done(self) -> None:
        job = _build_job(inst="done")  # the home build still runs
        self.assertEqual(host_tree_hosts(job), {"T": (frozenset({"mac2"}), 140.0)})
        res = _plan([job], _workers())
        placed = {(c.shard_id, c.worker, c.tree) for c in res.starts}
        self.assertEqual(placed, {("T", "mac2", "host")})

    def test_not_eligible_at_home_nor_before_its_instance_is_done(self) -> None:
        for inst in (None, "running", "failed"):
            with self.subTest(inst=inst):
                res = _plan([_build_job(inst=inst)], _workers())
                self.assertEqual([c.shard_id for c in res.starts], [])
        # Only mac2's tree holds the build's outputs: with mac2 unable to take it, T waits
        res = _plan([_build_job(inst="done")], _workers(mac2_bp="swap_out"))
        self.assertEqual(res.starts, [])
        self.assertEqual(res.blocked_reasons[("j1", "T")], "swap_out")

    def test_never_on_a_remote_host_before_its_instance_is_done_even_with_the_home_build_done(self) -> None:
        # Each host uses only its own builds: with the home build done, the task runs on the local
        # host; on mac2 only in mac2's tree, after mac2's instance
        for inst in (None, "ready", "running"):
            with self.subTest(inst=inst):
                res = _plan([_build_job(home="done", inst=inst)], _workers(local_bp="swap_out"))
                self.assertNotIn("T", [c.shard_id for c in res.starts])
                self.assertEqual(res.blocked_reasons[("j1", "T")], "swap_out")
        res = _plan([_build_job(home="done", inst="done")], _workers(local_bp="swap_out"))
        self.assertEqual({(c.shard_id, c.worker, c.tree) for c in res.starts}, {("T", "mac2", "host")})
        res = _plan([_build_job(home="done", inst="running")], _workers())
        self.assertEqual({(c.shard_id, c.worker, c.tree) for c in res.starts}, {("T", LOCAL_WORKER_NAME, "home")})

    def test_an_instance_failure_moves_its_tasks_home(self) -> None:
        res = _plan([_build_job(home="done", inst="failed")], _workers())
        self.assertEqual({(c.shard_id, c.worker, c.tree) for c in res.starts}, {("T", LOCAL_WORKER_NAME, "home")})
        res = _plan([_build_job(home="done", inst="failed")], _workers(local_bp="swap_out"))
        self.assertEqual(res.starts, [])  # never to mac2 against the home build's outputs
        res = _plan([_build_job(home="running", inst="failed")], _workers())
        self.assertEqual(res.starts, [])  # and on the local host only once the home build is done

    def test_instance_prerequisites_are_its_builds_instances_on_the_same_host(self) -> None:
        specs = [_spec("A", kind="build", per_host=True, writes=["/w/a"]),
                 _spec("B", kind="build", per_host=True, writes=["/w/b"], after=["A"]), _spec("T", after=["B"])]
        rows = [{"shard_id": "A", "state": "running"}, {"shard_id": "B", "state": "pending"},
                {"shard_id": "T", "state": "pending"},
                {"shard_id": "A@mac2", "state": "done", "instance_of": "A"},
                {"shard_id": "B@mac2", "state": "pending", "instance_of": "B"},
                {"shard_id": "B@mac3", "state": "pending", "instance_of": "B"}]
        job = _job("j1", specs, rows)
        ups = {u["shard_id"]: u["state"] for u in advance_dag(job, 200.0)}
        self.assertEqual(ups, {"B@mac2": "ready"})  # B@mac3 waits for A@mac3; B waits for A at home


class TestInstancePlanning(unittest.TestCase):
    def test_an_instance_is_planned_while_its_host_is_busy_by_priority(self) -> None:
        inst_job = _build_job("j1", inst="ready")  # medium
        low = _job("j2", [_spec("R1", cores=6), _spec("R2", cores=6)],
                   [{"shard_id": "R1", "state": "ready", "ready_at": 90.0},
                    {"shard_id": "R2", "state": "ready", "ready_at": 90.0}])
        low["prio"] = "low"
        # mac2 has 8 cores and the low job's tasks would fill it: the instance (medium, 2 cores)
        # goes first, and only one low task fits beside it
        res = _plan([inst_job, low], _workers(local_bp="swap_out"))
        placed = {(c.job_id, c.shard_id, c.worker) for c in res.starts}
        self.assertIn(("j1", "B@mac2", "mac2"), placed)
        self.assertEqual(len([c for c in res.starts if c.job_id == "j2"]), 1)
        self.assertEqual(sorted(res.blocked_reasons.values()), ["cpu"])

    def test_on_its_own_host_only(self) -> None:
        res = _plan([_build_job("j1", inst="ready")], _workers())
        self.assertEqual({(c.shard_id, c.worker, c.tree) for c in res.starts}, {("B@mac2", "mac2", "host")})
        res = _plan([_build_job("j1", inst="ready")], _workers(mac2_bp="swap_out"))  # mac2 starts nothing
        self.assertEqual(res.starts, [])  # never on the local host, which has room
        self.assertEqual(res.blocked_reasons[("j1", "B@mac2")], "swap_out")

    def test_its_writes_never_conflict(self) -> None:
        # The home build of another job writes /w/out; the instance writes only its own tree
        other = _job("j0", [_spec("B", kind="build", writes=["/w/out"])], [{"shard_id": "B", "state": "ready",
                                                                            "ready_at": 100.0}])
        res = _plan([other, _build_job("j1", inst="ready")], _workers())
        self.assertEqual({(c.job_id, c.shard_id) for c in res.starts}, {("j0", "B"), ("j1", "B@mac2")})


class TestInstanceFallback(unittest.TestCase):
    def test_instances_never_decide_the_job_state(self) -> None:
        job = _build_job(home="done", inst="failed")
        job["shards"][1]["state"] = "done"
        self.assertEqual(job_terminal_state(job), "done")
        job["shards"][2]["state"] = "running"
        self.assertEqual(job_terminal_state(job), "done")

    def test_three_failures_in_a_row_on_a_host_raise_one_alert(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=td)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default", containment=PosixPgidBackend())
            job = {"id": "j1"}
            for i in range(INSTANCE_FAIL_ALERT + 1):
                disp._instance_ended(job, {"shard_id": "B@mac2", "instance_of": "B", "state": "failed", "exit_code": 2}, 1.0)
            alerts = [a for a in store.list_alerts() if a["kind"] == "instance_failed"]
            self.assertEqual(len(alerts), 1)
            self.assertIn("worker mac2", alerts[0]["detail"])
            disp._instance_ended(job, {"shard_id": "B@mac2", "instance_of": "B", "state": "done"}, 2.0)
            self.assertNotIn("mac2", disp._instance_fail_streak)
            events = [json.loads(ln) for ln in disp.events.path.read_text().splitlines()]
            failed = [e for e in events if e["ev"] == "instance_failed"]
            self.assertEqual([e["streak"] for e in failed], [1, 2, 3, 4])
            store.close()


# ------------------------------------------------------------------
# End to end: dispatcher + worker with host trees
# ------------------------------------------------------------------

BUILD = (
    "import os, pathlib, sys, time\n"
    "if os.environ.get('QUEUE_WORKER'):\n"
    "    if os.environ.get('FAIL_ON_WORKER'): sys.exit(5)\n"
    "else:\n"
    "    while not os.path.exists(os.environ['FLAG']): time.sleep(0.05)\n"
    "pathlib.Path('out').mkdir(exist_ok=True)\n"
    "pathlib.Path('out/x').write_text('built in ' + os.getcwd())\n"
)
TASK = (
    "import os, sys\n"
    "print('cwd', os.getcwd())\n"
    "print('root', os.environ['WS_ROOT'])\n"
    "print('read', open(sys.argv[1]).read())\n"
)


class TestEndToEndHostTrees(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        self.ws.mkdir()
        (self.ws / "src.txt").write_text("source")
        self.flag = self.tmp / "flag"
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4)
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

    def submit(self, env: dict[str, str]) -> None:
        raw = {
            "workspace": str(self.ws),
            "env": {"FLAG": str(self.flag), "WS_ROOT": str(self.ws), **env},
            "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD],
                 "outputs": ["out"], "cores": 1, "mem_gib": 0.5, "expected_s": 30},
                {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 30,
                 "cmd": [sys.executable, "-c", TASK, str(self.ws / "out" / "x")]},
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=self.ws, queue_cfg=self.cfg.queue_config("default"))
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

    def test_task_starts_on_the_host_tree_before_the_home_build_ends(self) -> None:
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit({})
            job = self.tick_until(lambda j: self.row(j, "T")["state"] == "done", "the task on the host tree")
            self.assertEqual(self.row(job, "B")["state"], "running")  # the home build waits for the flag
            self.flag.write_text("go")
            job = self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")
            self.disp.tick()
            self.worker.tick()  # the dispatcher no longer lists the job's trees: the worker removes them
        self.assertEqual(job["state"], "done")
        b, t, inst = self.row(job, "B"), self.row(job, "T"), self.row(job, "B@mac2")
        self.assertEqual((b["state"], b["tree"], b["attempt_host"].startswith(REMOTE_HOST_PREFIX)), ("done", "home", False))
        self.assertEqual((inst["state"], inst["tree"], inst["instance_of"]), ("done", "host", "B"))
        self.assertEqual((t["tree"], t["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}mac2"))
        tree = mirror.job_tree_path(self.trees, "j-ht", str(self.ws))
        log = Path(t["log_path"]).read_text()
        self.assertIn(f"cwd {tree}\n", log)
        self.assertIn(f"root {tree}\n", log)
        self.assertIn(f"read built in {tree}\n", log)  # the instance's output, in the job's tree
        self.assertEqual((self.ws / "out" / "x").read_text(), f"built in {self.ws}")  # the home build's
        starts = {e["shard"]: e for e in self.events() if e["ev"] == "start"}
        self.assertEqual(starts["B"]["tree"], "home")
        self.assertEqual(starts["B@mac2"]["tree"], "host")
        self.assertEqual(starts["T"]["tree"], "host")
        ends = {e["shard"]: e for e in self.events() if e["ev"] == "end"}
        self.assertTrue(starts["T"]["snapshot"])
        self.assertEqual(ends["B@mac2"]["snapshot"], starts["T"]["snapshot"])
        self.assertFalse(mirror.job_trees_dir(self.trees, "j-ht").exists())

    def test_a_failed_instance_leaves_the_job_to_the_home_build(self) -> None:
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit({"FAIL_ON_WORKER": "1"})
            job = self.tick_until(lambda j: any(s["shard_id"] == "B@mac2" and s["state"] == "failed"
                                                for s in j["shards"]), "the instance to fail")
            self.assertEqual(job["state"], "running")
            self.assertEqual(self.row(job, "T")["state"], "pending")
            self.flag.write_text("go")
            job = self.tick_until(lambda j: j["state"] in ("done", "failed", "cancelled"), "the job")
        self.assertEqual(job["state"], "done")
        t = self.row(job, "T")
        self.assertEqual((t["state"], t["tree"]), ("done", "home"))
        self.assertIn(f"read built in {self.ws}\n", Path(t["log_path"]).read_text())
        failed = [e for e in self.events() if e["ev"] == "instance_failed"]
        self.assertEqual([(e["shard"], e["worker"], e["exit"]) for e in failed], [("B@mac2", "mac2", 5)])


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
