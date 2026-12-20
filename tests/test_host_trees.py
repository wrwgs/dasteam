"""What is left of host trees: the placement fields the queue ignores, the path rewrite into a
checkout (`rewrite.rewrite_run_spec`), and the schema upgrades. A worker runs no shard in a host
tree: every shard runs in a checkout of its job's commit (`test_checkouts`)."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path

from dasteam.config import load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import rewrite
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX
from dasteam.queue.manifest import REMOTE_IGNORED, validate_manifest
from dasteam.queue.scheduler import PlanResult
from dasteam.queue.rewrite import rewrite_run_spec
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from test_shard_placement import COMMIT, _history, _plan, _running, _spec, _view
from cluster import COORDINATOR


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
        _chmod_writable(self.tmp)  # a test's read-only files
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
            with self.subTest(cmd=cmd), self.assertRaises(rewrite.RewriteError):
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
# Schema 29 (no placement estimates) and 47 (no `jobs.host`); instance rows from before
# ------------------------------------------------------------------

class TestSchema(TempDirCase):
    def upgraded(self, version: int) -> None:
        """A store at `version` (27: without `jobs.host`; 28: with it and the placement estimates)
        migrates to the current version: neither `jobs.host`, `jobs.placed_core_s` nor
        `shards.start_core_s`."""
        cfg = load_config(home=self.tmp / f"home{version}")
        LocalStore(cfg).close()
        conn = sqlite3.connect(cfg.db_path)
        if version == 28:
            conn.execute("ALTER TABLE jobs ADD COLUMN host TEXT")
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
            # Version 47 drops `jobs.host`: nothing binds a job to a host.
            self.assertEqual(({"host", "placed_core_s", "start_core_s"} & cols), set())
            manifest = {"workspace": "/w", "shards": [{"id": "b", "cmd": "x"}]}
            store.submit_job(job_id="j1", queue_name="default", who="alice", team="default", prio="medium",
                             label="x", manifest=manifest)
            store.update_job_state(job_id="j1", state="running", shards=[{"shard_id": "b", "state": "running"}])
            self.assertNotIn("host", store.get_job("j1"))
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
                build_hosts=[{"build_id": "B", "host": "coordinator", "state": "done", "run": "B", "tree": "host"},
                             {"build_id": "B", "host": "mac2", "state": "pending", "run": "B@mac2"}],
                tree_unusable=["w3"])
            job = store.get_job("j1")
            self.assertEqual([(s["shard_id"], s["state"], s["instance_of"]) for s in job["shards"]],
                             [("B", "ready", None), ("B@mac2", "ready", "B")])
            self.assertEqual([(r["build_id"], r["host"], r["state"], r["run"]) for r in job["build_hosts"]],
                             [("B", "coordinator", "done", "B"), ("B", "mac2", "pending", "B@mac2")])
            self.assertEqual(job["tree_unusable"], ["w3"])
            store.update_job_state(job_id="j1", build_hosts=[{"build_id": "B", "host": "mac2", "state": None}])
            self.assertEqual([r["host"] for r in store.get_job("j1")["build_hosts"]], ["coordinator"])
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
                             label="x", manifest={"workspace": "/ws", "source": COMMIT, "shards": specs})
            store.update_job_state(job_id=jid, state=jstate,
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
                 ("B6", "box", "done", "B6", "home", 1.0, 2.0)])  # an old record: the host it ran on
            self.assertEqual(ended["build_hosts"], [])

            def placed(task: str) -> PlanResult:
                # The job with its builds and that one task to place.
                job = {**live, "shards": [s for s in live["shards"] if s["shard_id"][0] == "B" or s["shard_id"] == task]}
                # The dispatcher host is full for 30 minutes: the shard goes to mac2.
                workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)), _view("mac2", 16.0)]
                return _plan([job], workers, history=_history(600.0))

            res = placed("T1")
            self.assertEqual(res.host_builds, [])
            self.assertEqual((res.placed[("live", "T1")]["host"], res.placed[("live", "T1")].get("ready_s", 0.0)),
                             ("mac2", 0.0))
            self.assertEqual([c.shard_id for c in res.starts], ["T1"])
            # A build done without a recorded host has no row: it runs again where the shard goes.
            self.assertEqual(placed("T2").host_builds, [("live", "B5", "mac2")])
            # A build done on the dispatcher's host before: placed on that host's worker, nothing is asked.
            res = _plan([{**live, "shards": [s for s in live["shards"] if s["shard_id"] in ("B6", "T3")]}],
                        [_view("box", 22.0), _view("mac2", 16.0, _running("mac2", 16, ends_in_s=1800.0))],
                        history=_history(600.0))
            self.assertEqual((res.host_builds, [c.shard_id for c in res.starts]), ([], ["T3"]))
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
