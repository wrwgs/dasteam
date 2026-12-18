"""Persistent host-tree generations (`generations`): the in-place refresh of a generation, the
pool's lease, release and eviction, the key, the worker's choice of a job's tree, and two jobs on
a worker where the second finds the first one's build outputs."""

from __future__ import annotations

import dataclasses
import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

import test_host_trees as ht

from dasteam.config import QueueConfig, _merge_queue_cfg, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue import generations, mirror
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.cli import build_parser
from dasteam.queue.generations import GenerationPool
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker, worker_cmd_key
from dasteam.store.db import LocalStore
from dasteam.util import UsageError


class TestRefresh(ht.TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        (self.ws / "sub").mkdir(parents=True)
        (self.ws / "a.txt").write_text("a1")
        (self.ws / "sub" / "b.txt").write_text("b1")
        (self.ws / "gone.txt").write_text("g")
        (self.ws / "old").mkdir()
        (self.ws / "old" / "x").write_text("x")
        os.symlink("a.txt", self.ws / "link")
        self.dest = self.tmp / "gen" / "ws"

    def ensure(self, job: str, **kw) -> dict:
        return mirror.ensure_tree(self.tmp / "mirror", self.ws, self.dest, job=job, generation=True, **kw)

    def test_only_changed_files_are_written_and_outputs_kept(self) -> None:
        first = self.ensure("j1")
        self.assertFalse(first["reused"])
        (self.dest / ".lake").mkdir()
        (self.dest / ".lake" / "out").write_text("built")
        (self.dest / "old" / ".lake").mkdir()  # outputs of a directory the workspace drops
        (self.dest / "junk.txt").write_text("not in the workspace")
        self.assertTrue(self.ensure("j1")["reused"])  # a later shard of the job
        b_before = os.lstat(self.dest / "sub" / "b.txt")
        (self.ws / "a.txt").write_text("a2")
        (self.ws / "gone.txt").unlink()
        ht._chmod_writable(self.ws)
        for p in (self.ws / "old" / "x", self.ws / "old"):
            p.unlink() if p.is_file() else p.rmdir()
        (self.ws / "new").mkdir()
        (self.ws / "new" / "c.txt").write_text("c")
        t0 = time.time_ns()
        second = self.ensure("j2")  # the next job's lease
        self.assertFalse(second["reused"])
        self.assertEqual(second["changed_files"], 2)
        self.assertEqual((self.dest / "a.txt").read_text(), "a2")
        self.assertGreaterEqual(os.lstat(self.dest / "a.txt").st_mtime_ns, t0)  # the sync time
        b_after = os.lstat(self.dest / "sub" / "b.txt")
        self.assertEqual((b_after.st_ino, b_after.st_mtime_ns), (b_before.st_ino, b_before.st_mtime_ns))
        self.assertEqual((self.dest / "new" / "c.txt").read_text(), "c")
        self.assertEqual(os.readlink(self.dest / "link"), "a.txt")
        for gone in ("gone.txt", "junk.txt", "old"):
            self.assertFalse(os.path.lexists(self.dest / gone), gone)
        self.assertEqual((self.dest / ".lake" / "out").read_text(), "built")
        self.assertEqual(mirror.tree_record(self.dest)["job"], "j2")

    def test_a_failed_refresh_is_recorded_and_redone(self) -> None:
        self.ensure("j1")
        with self.assertRaisesRegex(mirror.MirrorError, "file limit 1"):
            self.ensure("j2", max_files=1)
        self.assertIn("failed", mirror.tree_record(self.dest))
        self.assertFalse(self.ensure("j2")["reused"])
        self.assertNotIn("failed", mirror.tree_record(self.dest))


class TestKey(ht.TempDirCase):
    def test_key_parts(self) -> None:
        ws = self.tmp / "ws"
        (ws / "a").mkdir(parents=True)
        (ws / "b").mkdir()
        (ws / "a" / "lean-toolchain").write_text("leanprover/lean4:v4.36.0\n")
        pkgs = [str(ws / "a"), str(ws / "b")]
        self.assertIsNone(generations.toolchain_identity(ws, pkgs))  # b has none: no generation
        self.assertIsNone(generations.toolchain_identity(ws, []))
        (ws / "b" / "lean-toolchain").write_text("leanprover/lean4:v4.36.0\n")
        lean = generations.toolchain_identity(ws, pkgs)
        self.assertNotEqual(generations.toolchain_identity(ws, pkgs[:1]), lean)
        (ws / "b" / "lean-toolchain").write_text("leanprover/lean4:v4.37.0\n")
        self.assertNotEqual(generations.toolchain_identity(ws, pkgs), lean)
        env = {"PATH": "/bin", "QUEUE_ID": "j1", "QUEUE_TOKEN": "t1", mirror.SOURCE_TREE_ENV: "f" * 40,
               "OMP_NUM_THREADS": "4"}
        same = {**env, "QUEUE_ID": "j2", "QUEUE_TOKEN": "t2", mirror.SOURCE_TREE_ENV: "e" * 40,
                "OMP_NUM_THREADS": "8"}
        # the dispatcher's default thread count is out; one the shard declares is in
        self.assertEqual(generations.environment_identity(env, ["OMP_NUM_THREADS"]),
                         generations.environment_identity(same, ["OMP_NUM_THREADS"]))
        self.assertNotEqual(generations.environment_identity(env), generations.environment_identity(same))
        self.assertNotEqual(generations.environment_identity(env),
                            generations.environment_identity({**env, "PATH": "/usr/bin"}))
        self.assertNotEqual(generations.generation_key(ws, lean, env, []),
                            generations.generation_key(self.tmp, lean, env, []))


class TestPool(ht.TempDirCase):
    def test_lease_release_and_eviction(self) -> None:
        trees = self.tmp / "trees"
        pool = GenerationPool(trees, 2)
        p1 = pool.lease("j1", "A", "ws", 1.0)
        self.assertEqual(p1.parent.parent, trees / generations.DIR)
        self.assertEqual(pool.leased_path("j1"), p1)
        p2 = pool.lease("j2", "A", "ws", 2.0)
        self.assertNotEqual(p1, p2)  # p1 is leased
        self.assertIsNone(pool.lease("j3", "B", "ws", 3.0))  # all leased
        pool.release({"j2"}, 4.0)
        self.assertIsNone(pool.leased_path("j1"))
        self.assertEqual(pool.summary(), {"limit": 2, "generations": 2, "ready": 1, "ready_bytes": 0,
                                          "ready_size_unknown": 1})
        p3 = pool.lease("j3", "B", "ws", 5.0)  # evicts the ready p1
        self.assertFalse(p1.parent.exists())
        self.assertEqual(len(list(trees.glob(".trash-gen-*"))), 1)
        pool.release(set(), 6.0)
        self.assertEqual(pool.lease("j4", "A", "ws", 7.0), p2)  # the ready one of its key
        self.assertEqual(GenerationPool(trees, 2).leased_path("j4"), p2)  # the table persists
        for gid, last_used, _ in pool.unmeasured():  # p3, ready
            pool.set_size(gid, last_used, 100)
        self.assertEqual((pool.summary()["ready_bytes"], pool.summary()["ready_size_unknown"]), (100, 0))
        # a lower limit evicts the least recently used ready ones; a stray directory goes too
        (trees / generations.DIR / "stray").mkdir()
        low = GenerationPool(trees, 0)
        low.release({"j4"}, 8.0)
        self.assertEqual((low.summary()["generations"], low.leased_path("j4")), (1, p2))
        self.assertFalse(p3.parent.exists())
        self.assertFalse((trees / generations.DIR / "stray").exists())

    def test_a_failed_generation_is_evicted(self) -> None:
        pool = GenerationPool(self.tmp / "trees", 2)
        p = pool.lease("j1", "A", "ws", 1.0)
        p.mkdir()
        (p.parent / f"{p.name}.json").write_text(json.dumps({"job": "j1", "failed": "boom"}))
        pool.release(set(), 2.0)
        self.assertEqual(pool.summary()["generations"], 0)
        self.assertFalse(p.parent.exists())

    def test_limit_must_not_be_negative(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        with self.assertRaisesRegex(ValueError, "persistent_tree_limit"):
            _merge_queue_cfg("default", {"persistent_tree_limit": -1})
        self.assertEqual(cfg.queue_config("default").persistent_tree_limit, 0)
        with self.assertRaisesRegex(UsageError, "persistent_tree"):
            validate_manifest({"persistent_tree": "yes", "shards": [{"id": "a", "cmd": ["true"], "after": []}]},
                              base_dir=self.tmp)
        manifest, _ = validate_manifest({"persistent_tree": True, "shards": [{"id": "a", "cmd": ["true"], "after": []}]},
                                        base_dir=self.tmp)
        self.assertIs(manifest["persistent_tree"], True)


class TestWorkerJobTree(ht.TempDirCase):
    def test_persistent_trees_option_overrides_the_config(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        store = LocalStore(cfg)
        kw = dict(name="mac2", queue_name="default", containment=PosixPgidBackend(), work_home=self.tmp / "wh",
                  mirror_root=str(self.tmp / "mirror"))
        try:
            for option, limit in ((None, 0), (3, 3)):  # a worker home without config.toml: the key is 0
                w = QueueWorker(store, cfg, host_trees=self.tmp / "trees", persistent_trees=option, **kw)
                self.assertEqual(w.pool.limit, limit)
                w._release_lock()
            for bad in (dict(persistent_trees=2), dict(persistent_trees=-1, host_trees=self.tmp / "trees")):
                with self.assertRaisesRegex(UsageError, "--persistent-trees takes a count of 0 or more, with --host-trees"):
                    QueueWorker(store, cfg, **kw, **bad)
            args = build_parser().parse_args(["worker", "--host-trees", "/t", "--persistent-trees", "4"])
            self.assertEqual(args.persistent_trees, 4)
        finally:
            store.close()

    def test_a_job_keeps_the_tree_its_first_shard_got(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        store = LocalStore(cfg)
        trees = self.tmp / "trees"
        w = QueueWorker(store, cfg, name="mac2", queue_name="default", containment=PosixPgidBackend(),
                        qcfg_override=QueueConfig(persistent_tree_limit=1), work_home=self.tmp / "wh",
                        host_trees=trees, mirror_root=str(self.tmp / "mirror"))
        ws = str(self.tmp / "ws")
        (self.tmp / "ws").mkdir()
        spec = {"persistent_tree": {"packages": [ws], "queue_env": []}, "env": {"A": "1"}}
        try:
            self.assertEqual(w._job_tree({}, "j0", ws), (str(mirror.job_tree_path(trees, "j0", ws)), False))
            # a build directory without a lean-toolchain: an ordinary tree
            self.assertEqual(w._job_tree(spec, "jx", ws), (str(mirror.job_tree_path(trees, "jx", ws)), False))
            (self.tmp / "ws" / "lean-toolchain").write_text("leanprover/lean4:v4.36.0\n")
            path, gen = w._job_tree(spec, "j1", ws)
            self.assertTrue(gen)
            self.assertEqual(w._job_tree(spec, "j1", ws), (path, True))  # a later shard
            ordinary = str(mirror.job_tree_path(trees, "j2", ws))
            self.assertEqual(w._job_tree(spec, "j2", ws), (ordinary, False))  # none free
            with mock.patch.object(w.sampler, "sample", return_value=ht._metrics()):
                store.set_queue_meta("default", worker_cmd_key("mac2"), {"t": 1.0, "run": {}, "tree_jobs": ["j2"]})
                state = w.tick()  # j1 ended: its generation is ready again
            self.assertEqual(state["persistent_pool"]["ready"], 1)
            self.assertEqual(w._job_tree(spec, "j2", ws), (ordinary, False))  # j2 keeps its ordinary tree
            self.assertEqual(w._job_tree(spec, "j3", ws), (path, True))
            # a worker with limit 0 neither reads toolchains nor hashes the environment
            w.pool.limit = 0
            with mock.patch.object(generations, "toolchain_identity") as tc, \
                    mock.patch.object(generations, "environment_identity") as eh:
                self.assertEqual(w._job_tree(spec, "j4", ws), (str(mirror.job_tree_path(trees, "j4", ws)), False))
            self.assertEqual((tc.call_count, eh.call_count), (0, 0))
        finally:
            if w._measure_thread is not None:
                w._measure_thread.join(10.0)
            w._release_lock()
            store.close()


BUILD = (
    "import os, pathlib\n"
    "p = pathlib.Path('.lake/n')\n"
    "p.parent.mkdir(exist_ok=True)\n"
    "n = int(p.read_text()) + 1 if p.exists() else 1\n"
    "p.write_text(str(n))\n"
    "print('count', n, 'src', open('src.txt').read(), 'cwd', os.getcwd())\n"
)


class TestEndToEndGenerations(ht.TempDirCase):
    """Two jobs of a build placed on mac2 one after the other: the second runs in the first one's
    generation, refreshed, and finds its build output."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        self.ws.mkdir()
        (self.ws / "src.txt").write_text("v1")
        (self.ws / "lean-toolchain").write_text("leanprover/lean4:v4.36.0\n")
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                                 cpu_limit_cores=1.0)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        self.trees = self.tmp / "trees"
        self.worker = QueueWorker(
            self.store, self.cfg, name="mac2", queue_name="default", accepts={"task"},
            qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, persistent_tree_limit=2),
            containment=PosixPgidBackend(), work_home=self.tmp / "home2", host_trees=self.trees,
            mirror_root=str(self.tmp / "mirror"),
        )

    def tearDown(self) -> None:
        for t in (self.worker._trash_thread, self.worker._measure_thread):
            if t is not None:
                t.join(30.0)
        self.worker._release_lock()
        self.disp._release_lock()
        self.store.close()
        super().tearDown()

    def run_job(self, job_id: str) -> str:
        raw = {"workspace": str(self.ws), "persistent_tree": True,
               "shards": [{"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": ".",
                           "outputs": [".lake"], "cores": 4, "mem_gib": 0.5, "expected_s": 30,
                           "profile": f"build-{job_id}"}]}  # no history: placed as the first
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.cfg.queue_config("default"),
                                                                      cpu_limit_cores=None))
        self.store.submit_job(job_id=job_id, queue_name="default", who="alice", team="default", prio="medium",
                              label="generations", manifest=manifest)
        deadline = time.time() + 30.0
        while time.time() < deadline:
            self.disp.tick()
            self.worker.tick()
            job = self.store.get_job(job_id)
            if job["state"] in ("done", "failed", "cancelled"):
                break
            time.sleep(0.05)
        self.disp.tick()
        self.worker.tick()  # the job ended: its generation is ready again
        unusable = [ln for ln in self.disp.events.path.read_text().splitlines() if "tree_unusable" in ln]
        self.assertEqual((job["state"], job["shards"][0]["attempt_host"], unusable), ("done", "worker:mac2", []))
        return Path(job["shards"][0]["log_path"]).read_text()

    def test_the_next_job_finds_the_outputs(self) -> None:
        with mock.patch.object(self.disp.sampler, "sample", return_value=ht._metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=ht._metrics()):
            self.worker.tick()
            first = self.run_job("j-g1")
            (self.ws / "src.txt").write_text("v2")
            second = self.run_job("j-g2")
        self.assertIn("count 1 src v1", first)
        self.assertIn("count 2 src v2", second)
        cwd = first.split(" cwd ")[1].split()[0]
        self.assertIn(f" cwd {cwd}", second)
        self.assertEqual(Path(cwd).parent.parent, self.trees / generations.DIR)
        self.assertFalse((self.ws / ".lake").exists())
        self.assertEqual(self.worker.pool.summary()["ready"], 1)


if __name__ == "__main__":
    unittest.main()
