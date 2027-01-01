# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Checkout pools (`queue/checkouts.py`): the pool's lease, reuse and eviction, the run mapped into
a checkout, and jobs run end to end in checkouts on a worker."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import DasteamConfig, MachineConfig, QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import checkouts, runner, source
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, SOURCE_SWEEP_S, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from dasteam.util import UsageError

from cluster import Cluster, shard_log
from test_git_source import _Case, _git, _repo, _transfer_counts, coordinator, over_ssh


def _loose(repo: Path) -> int:
    """The number of loose objects of the repository `repo`."""
    out = dict(line.split(": ", 1) for line in _git(repo, "count-objects", "-v").splitlines())
    return int(out["count"])


def _unpack(repo: Path) -> None:
    """Turn the packs of the repository `repo` into loose objects (as a push of fewer objects than
    `receive.unpackLimit` leaves them), whatever the host's git kept of a push."""
    for pack in sorted((repo / "objects" / "pack").glob("*.pack")):
        data = pack.read_bytes()
        for f in pack.parent.glob(f"{pack.stem}.*"):
            f.unlink()
        subprocess.run(
            ["git", "--git-dir", str(repo), "-c", "maintenance.auto=false", "-c", "gc.auto=0",
             "unpack-objects", "-q"],
            input=data, check=True)


def _metrics() -> HostMetrics:
    return HostMetrics(
        cores_total=16, cores_effective=16.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=38.0,
    )


class TestCheckoutPool(_Case):
    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"src.txt": "v1", ".gitignore": ".lake/\n", "doc/a": "a", "doc/b": "b"})
        self.trees = self.tmp / "trees"
        self.trees.mkdir()
        self.pool = checkouts.CheckoutPool(self.trees, str(self.git_root), limit=2)

    def commit(self, **files: str) -> source.Snapshot:
        for rel, text in files.items():
            (self.ws / rel).write_text(text)
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        return snap

    def prepare(self, job: str, snap: source.Snapshot, sync: bool = True) -> tuple[Path, str]:
        return self.pool.prepare(job, snap.project, snap.commit, sync=sync)

    def test_checkouts_added_at_once_from_one_mirror_are_all_prepared(self) -> None:
        # Several shards of different jobs start on one server at once, each adding a checkout of
        # the same mirror (`worktree prune` then `worktree add`): one's prune removed the record of
        # another's add in progress, which failed ("could not open .../worktrees/<id>/gitdir"),
        # and its job never ran on that server again. The mirror's worktree records change one at
        # a time: no `worktree add` or `prune` of one mirror overlaps another (each is slowed
        # here, so that any overlap happens).
        snap = self.commit(**{"src.txt": "v2"})
        self.prepare("j0", snap)  # the mirror exists
        pool = checkouts.CheckoutPool(self.trees, str(self.git_root), limit=64)
        real_git = checkouts.git
        active: list[str] = []
        overlaps: list[tuple[str, ...]] = []
        guard = threading.Lock()

        def git(*args: str, **kw: object) -> bytes:
            records = "worktree" in args and ("add" in args or "prune" in args)
            if records:
                with guard:
                    active.append(args[args.index("worktree") + 1])
                    if len(active) > 1:
                        overlaps.append(tuple(active))
                time.sleep(0.05)
            try:
                return real_git(*args, **kw)
            finally:
                if records:
                    with guard:
                        active.pop()

        failed: list[str] = []

        def prepare(job: str) -> None:
            try:
                pool.prepare(job, snap.project, snap.commit, sync=True)
            except Exception as e:  # noqa: BLE001 - the test reports every failure
                failed.append(f"{job}: {e}")

        with mock.patch.object(checkouts, "git", git):
            threads = [threading.Thread(target=prepare, args=(f"j{i + 1}",)) for i in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        self.assertEqual((failed, overlaps), ([], []))
        self.assertEqual(len({str(r["path"]) for r in pool.rows()}), 7)

    def test_readers_share_a_checkout_and_a_waiting_writer_goes_before_later_readers(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        path, _ = self.prepare("j1", snap)
        order: list[str] = []
        asks = threading.Event()  # the writer holds the gate and asks for the checkout
        writers_ops: list[int] = []
        real = checkouts.fcntl.flock

        def flock(fd: int, op: int) -> None:
            if threading.current_thread().name == "writer":
                writers_ops.append(op)
                if len(writers_ops) == 2:
                    asks.set()
            real(fd, op)

        def take(name: str, shared: bool) -> None:
            with self.pool.job_lock("j1", shared=shared):
                order.append(name)

        with mock.patch.object(checkouts.fcntl, "flock", flock):
            with self.pool.job_lock("j1", shared=True):
                take("beside", True)  # another reader does not wait
                # Nor does a run of the job whose checkout is prepared.
                self.assertEqual(self.prepare("j1", snap, sync=False), (path, "reused"))
                writer = threading.Thread(target=take, args=("writer", False), name="writer")
                writer.start()
                self.assertTrue(asks.wait(10))
                reader = threading.Thread(target=take, args=("later", True))
                reader.start()
                reader.join(0.2)
                self.assertEqual(order, ["beside"])
            writer.join(10)
            reader.join(10)
        self.assertEqual(order, ["beside", "writer", "later"])

    def test_an_undeclared_write_is_new_to_the_first_shard_that_reports_it(self) -> None:
        self.prepare("j1", self.commit(**{"src.txt": "v2"}))
        with self.pool.job_lock("j1", shared=True) as cid:
            self.assertEqual(self.pool.note(cid, undeclared=["x", "y"]), ["x", "y"])
            self.assertEqual(self.pool.note(cid, undeclared=["y", "z"]), ["z"])
            self.assertEqual(self.pool.lease_record(cid)["undeclared"], ["x", "y", "z"])

    def test_a_checkout_is_reused_with_its_build_outputs_and_without_the_last_jobs_writes(self) -> None:
        c1 = self.commit(**{"src.txt": "v2"})
        path, how = self.prepare("j1", c1)
        self.assertEqual(how, "added")
        self.assertEqual((path / "src.txt").read_text(), "v2")
        self.assertEqual(self.prepare("j1", c1, sync=False), (path, "reused"))  # a later shard of the job
        (path / ".lake").mkdir()
        (path / ".lake" / "out").write_text("built")  # an ignored build output
        (path / "junk").write_text("left behind")  # an untracked write
        (path / "doc" / "a").write_text("overwritten")  # a tracked write
        self.assertEqual(self.pool.snapshots(), {"j1": c1.commit})
        self.pool.release(set(), time.time())
        self.assertEqual(self.pool.snapshots(), {})

        c2 = self.commit(**{"src.txt": "v3"})
        path2, how2 = self.prepare("j2", c2)

        self.assertEqual((path2, how2), (path, "switched"))
        self.assertEqual((path / "src.txt").read_text(), "v3")
        self.assertEqual((path / ".lake" / "out").read_text(), "built")
        self.assertFalse((path / "junk").exists())
        self.assertEqual((path / "doc" / "a").read_text(), "a")
        self.assertEqual(_git(path, "rev-parse", "HEAD").strip(), c2.commit)

    def test_a_second_same_base_job_fetch_receives_only_its_new_objects(self) -> None:
        first = self.commit(**{"src.txt": "v2"})
        second = self.commit(**{"src.txt": "v3"})
        with _transfer_counts() as transfers:
            self.prepare("j1", first)
            self.pool.release(set(), time.time())
            self.prepare("j2", second)
        fetches = [count for operation, count in transfers if operation == "fetch"]
        self.assertEqual(len(fetches), 2, transfers)
        self.assertGreater(fetches[0], 4)  # the repository's initial history
        self.assertLessEqual(fetches[1], 4, transfers)  # one blob, its tree, and the commit

    def test_checkout_refs_cover_leased_ready_reused_and_switched_checkouts_until_eviction(self) -> None:
        first = self.commit(**{"src.txt": "v2"})
        mirror = self.pool.mirror(first.project)
        refs = "refs/dasteam/checkouts/"
        self.assertEqual(_git(mirror, "for-each-ref", "--format=%(refname)", refs).strip(), "")
        path, _ = self.prepare("j1", first)
        [row] = self.pool.rows()
        ref = f"{refs}{row['id']}"
        self.assertEqual(_git(mirror, "rev-parse", ref).strip(), first.commit)

        restarted = checkouts.CheckoutPool(self.trees, str(self.git_root), limit=2)
        self.assertEqual(restarted.prepare("j1", first.project, first.commit, sync=False), (path, "reused"))
        restarted.release(set(), time.time())  # ready: the checkout and its negotiating ref stay
        self.assertEqual(_git(mirror, "rev-parse", ref).strip(), first.commit)
        second = self.commit(**{"src.txt": "v3"})
        self.assertEqual(restarted.prepare("j2", second.project, second.commit, sync=True), (path, "switched"))
        self.assertEqual(_git(mirror, "rev-parse", ref).strip(), second.commit)

        restarted.limit = 0
        restarted.release(set(), time.time())
        self.assertFalse(path.exists())
        self.assertEqual(_git(mirror, "for-each-ref", "--format=%(refname)", refs).strip(), "")

    def test_real_history_survives_server_snapshot_expiry_and_a_ready_mirror_keeps_its_checkout(self) -> None:
        first = self.commit(**{"src.txt": "v2"})
        source.promote(self.git_root, first, "j1")
        self.prepare("j1", first)
        self.pool.release(set(), time.time())
        bare = source.bare_path(self.git_root, first.project)
        source.sweep(self.git_root, lambda job: False, time.time())
        parent = _git(self.ws, "rev-parse", "HEAD").strip()
        self.assertEqual(_git(bare, "for-each-ref", "--format=%(refname)").split(),
                         [f"refs/queue/base/{parent}"])

        second = self.commit(**{"src.txt": "v3"})  # the base still negotiates this push
        source.promote(self.git_root, second, "j2")
        path, _ = self.prepare("j2", second)
        self.pool.release(set(), time.time())  # its mirror now owns the snapshot objects itself
        source.sweep(self.git_root, lambda job: False, time.time())
        self.assertEqual(_git(bare, "for-each-ref", "--format=%(refname)").split(),
                         [f"refs/queue/base/{parent}"])
        _git(bare, "gc", "--quiet", "--prune=now")  # default policy: ended-job snapshots may go
        with self.assertRaises(subprocess.CalledProcessError):
            _git(bare, "cat-file", "-e", second.commit)
        self.assertEqual(_git(bare, "cat-file", "-e", f"{parent}^{{commit}}"), "")
        path2, _ = self.prepare("j2", second)  # no server fetch: the ready mirror still has them
        self.assertEqual(path2, path)
        self.assertEqual((path / "src.txt").read_text(), "v3")
        got = subprocess.run(["git", "--git-dir", str(bare), "config", "--get", "gc.pruneExpire"],
                             capture_output=True, check=False)
        self.assertEqual(got.returncode, 1)

    def test_the_first_shards_at_once_create_the_projects_mirror_once(self) -> None:
        # Both shards find no mirror; each `git init` waits until the other has reached its own,
        # or for a second: without the fetch lock both run it into one directory.
        snap = self.commit(**{"src.txt": "v2"})
        pool = checkouts.CheckoutPool(self.tmp / "fresh", str(self.git_root), limit=2)
        both, inits, errors = threading.Barrier(2), [], []
        real_git = checkouts.git

        def git(*args: str, **kw: object) -> str:
            if args[0] == "init":
                inits.append(args)
                try:
                    both.wait(timeout=1.0)
                except threading.BrokenBarrierError:
                    pass
            return real_git(*args, **kw)

        def first_shard() -> None:
            try:
                pool.fetch(snap.project, snap.commit)
            except Exception as e:  # noqa: BLE001 - reported below
                errors.append(e)

        with mock.patch.object(checkouts, "git", git):
            threads = [threading.Thread(target=first_shard) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(30.0)
        self.assertEqual((len(inits), errors), (1, []))

    def test_jobs_at_once_get_their_own_checkouts_and_the_closest_is_taken(self) -> None:
        far = self.commit(**{"doc/a": "x", "doc/b": "y", "src.txt": "far"})
        near = self.commit(**{"doc/a": "a", "doc/b": "b", "src.txt": "near"})
        p_far, _ = self.prepare("j-far", far)
        p_near, _ = self.prepare("j-near", near)
        self.assertNotEqual(p_far, p_near)
        self.pool.release(set(), time.time())
        # Released together: one tie on time; the checkout at `near` differs in one file from the new commit
        nxt = self.commit(**{"src.txt": "next"})
        self.assertEqual(self.prepare("j3", nxt), (p_near, "switched"))
        self.pool.release({"j3"}, time.time())

    def test_ready_checkouts_over_the_limit_are_evicted_least_recently_used_first(self) -> None:
        paths = []
        for i in range(3):
            snap = self.commit(**{"src.txt": f"v{i}"})
            paths.append(self.prepare(f"j{i}", snap)[0])
        self.pool.release({"j1", "j2"}, 100.0)
        self.pool.release({"j2"}, 200.0)
        self.pool.release(set(), 300.0)  # three ready, limit 2: j0's goes (released first)
        self.assertEqual([p.exists() for p in paths], [False, True, True])
        self.assertEqual(len(list(self.trees.glob(".trash-co-*"))), 1)
        self.assertEqual(len(self.pool.rows()), 2)

    def test_over_the_limit_a_second_checkout_of_one_tree_goes_before_the_only_one_of_another(self) -> None:
        a, b = self.commit(**{"src.txt": "a"}), self.commit(**{"src.txt": "b"})
        got = {}
        for job, snap, tree in (("j0", a, "A"), ("j1", b, "B"), ("j2", b, "B")):
            got[job] = self.pool.prepare(job, snap.project, snap.commit, sync=True, tree=tree, share=job != "j2")[0]
        self.pool.note_key("j1", [""], "k")
        # The two of tree B: j1's holds a build's outputs, j2's (not shared until here) holds none.
        with self.pool._locked() as rows:
            for r in rows:
                r["share"] = True
        self.pool.release({"j1", "j2"}, 100.0)
        self.pool.release({"j2"}, 200.0)
        self.pool.release(set(), 300.0)
        self.assertEqual({j: p.exists() for j, p in got.items()}, {"j0": True, "j1": True, "j2": False})

    def test_a_key_recorded_on_two_checkouts_goes_from_both_when_one_loses_its_outputs(self) -> None:
        # A build's outputs in the workspace's checkout and in a second repository's: its key is
        # recorded on both, and when one of them is switched to other sources its outputs are no
        # longer whole, so neither holds it any more.
        snap = self.commit()
        self.pool.prepare("j1", snap.project, snap.commit, sync=True, tree="A", share=True)
        self.pool.prepare("j1", snap.project, snap.commit, sync=True, repository="lib", tree="L", share=True)
        self.pool.note_key("j1", ["", "lib"], "K")
        self.pool.release(set(), time.time())
        self.assertEqual(self.pool.keys(), ["K"])
        self.pool.prepare("j2", snap.project, snap.commit, sync=True, repository="lib", tree="L2", share=True)
        self.assertEqual(self.pool.keys(), [])
        self.assertEqual([r["keys"] for r in self.pool.rows()], [[], []])
        # A job that does not hold each checkout the outputs lie in, shared, records the key on none.
        self.pool.note_key("j2", ["", "lib"], "K2")
        self.assertEqual(self.pool.keys(), [])

    def test_a_shard_without_sync_runs_only_in_its_jobs_prepared_checkout(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        with self.assertRaisesRegex(checkouts.CheckoutError, "holds no checkout"):
            self.prepare("j1", snap, sync=False)

    def test_a_checkout_is_broken_when_git_cannot_open_its_repository_or_read_its_status(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        path, _ = self.prepare("j1", snap)
        self.assertIsNone(checkouts.broken(path))  # a healthy one, whatever its writes
        (path / "junk").write_text("an undeclared write")
        self.assertIsNone(checkouts.broken(path))
        index = Path(_git(path, "rev-parse", "--git-path", "index").strip())
        index = index if index.is_absolute() else path / index
        index.write_bytes(b"not an index")  # a valid .git file, a corrupt index
        self.assertRegex(checkouts.broken(path) or "", r"^git status: ")
        other = self.commit(**{"src.txt": "v3"})
        second, _ = self.prepare("j2", other)
        (second / ".git").write_text(f"gitdir: {self.trees}/nowhere\n")  # the mirror's record is gone
        self.assertRegex(
            checkouts.broken(second) or "",
            r"^git repository: git rev-parse: fatal: (?:gitfile does not point to a valid repository|not a git repository: )",
        )
        self.assertRegex(checkouts.broken(self.trees / "missing") or "", r"^git repository: ")

    def test_a_quarantined_checkout_is_removed_with_its_outputs_and_not_leased_again(self) -> None:
        snap = self.commit()
        path, _ = self.prepare("j1", snap)
        self.pool.note_key("j1", [""], "K")  # share is off: no key recorded, so one is set by hand
        with self.pool._locked() as rows:
            rows[0].update(keys=["K"], share=True, tree="T")
        [row] = self.pool.rows()
        mirror = self.pool.mirror(snap.project)
        self.assertIn(f"{checkouts.CHECKOUT_REFS}{row['id']}", _git(mirror, "for-each-ref", "--format=%(refname)"))
        self.assertEqual(self.pool.quarantine(row["id"]), ["j1"])
        self.assertEqual((self.pool.rows(), self.pool.keys(), path.exists()), ([], [], False))
        self.assertEqual(_git(mirror, "for-each-ref", "--format=%(refname)", checkouts.CHECKOUT_REFS), "")
        self.assertEqual(len(list(self.trees.glob(f".trash-co-{row['id']}-*"))), 1)  # the worker deletes it
        self.assertEqual(self.pool.quarantine(row["id"]), [])  # once
        with self.assertRaisesRegex(checkouts.CheckoutError, "holds no checkout"):
            self.prepare("j1", snap, sync=False)  # the job's later shard does not find it
        again, how = self.prepare("j1", snap)  # one that syncs leases another
        self.assertEqual((how, again != path), ("added", True))

    def test_a_fetch_failure_is_reported(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        bad = checkouts.CheckoutPool(self.trees, str(self.tmp / "nowhere"), limit=2)
        tree = {"checkout": True, "checkouts": str(self.trees), "url": bad.url, "limit": 2, "job": "j1", "sync": True,
                "source": snap.manifest_source()}
        got = runner._checkout_run(tree, {"cwd": str(self.ws), "cmd": ["true"], "env": {}})
        self.assertIsInstance(got, str)
        self.assertIn("git fetch: fatal:", str(got))

    def failing_fetches(self, n: int):
        """`checkouts.git` whose first `n` fetches fail as a fetch over NFS fails when the server's
        gc replaced a pack it read; the fetches tried are counted in the returned list."""
        real_git = checkouts.git
        tried: list[int] = []

        def git(*args: str, **kwargs) -> bytes:
            if "fetch" in args:
                tried.append(1)
                if len(tried) <= n:
                    raise checkouts.GitError("git fetch: error: packfile pack-0.pack cannot be accessed: "
                                             "Stale file handle fatal: unable to read")
            return real_git(*args, **kwargs)

        return mock.patch.object(checkouts, "git", git), tried

    def test_a_fetch_that_fails_once_is_run_again_and_counts_as_fetched(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        patch, tried = self.failing_fetches(1)
        with patch:
            path, how = self.prepare("j1", snap)
        self.assertEqual((len(tried), how), (2, "added"))
        self.assertEqual((path / "src.txt").read_text(), "v2")

    def test_a_fetch_that_fails_twice_leaves_the_checkout_unusable(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        patch, tried = self.failing_fetches(2)
        tree = {"checkout": True, "checkouts": str(self.trees), "url": self.pool.url, "limit": 2, "job": "j1",
                "sync": True, "source": snap.manifest_source()}
        with patch:
            got = runner._checkout_run(tree, {"cwd": str(self.ws), "cmd": ["true"], "env": {}})
        self.assertEqual(len(tried), 2)
        self.assertIsInstance(got, str)
        self.assertIn("Stale file handle", str(got))

    def many_loose(self) -> tuple[source.Snapshot, Path]:
        """A commit of 1200 new files, to be fetched into its mirror loose (`fetch.unpackLimit`
        raised), with `gc.auto=1` in the mirror: `gc --auto` estimates the loose objects from
        `objects/17`, which these blobs alone give 3, over the threshold of 1."""
        for i in range(1200):
            (self.ws / "many" / f"{i}").parent.mkdir(exist_ok=True)
            (self.ws / "many" / f"{i}").write_text(f"file {i}\n")
        snap = self.commit()
        mirror = self.pool.mirror(snap.project)
        _git(mirror, "config", "fetch.unpackLimit", "100000")
        _git(mirror, "config", "gc.auto", "1")
        return snap, mirror

    def test_the_mirrors_gc_packs_its_loose_objects_and_leaves_no_lock_behind(self) -> None:
        snap, mirror = self.many_loose()
        path, _ = self.prepare("j1", snap)
        self.assertGreater(len(list((mirror / "objects" / "17").iterdir())), 1)
        self.assertGreater(_loose(mirror), 1200)
        lines: list[str] = []

        self.pool.gc(lines.append)

        self.assertEqual(_loose(mirror), 0)
        self.assertEqual(len(lines), 1, lines)
        self.assertRegex(lines[0], rf"^git gc --auto of {re.escape(str(mirror))}: ok in \d+\.\d s$")
        self.assertEqual([n for n in ("gc.pid", "gc.log", "objects/maintenance.lock") if (mirror / n).exists()], [])
        self.assertEqual(_git(path, "status", "--porcelain").strip(), "")  # the checkout still reads its objects
        self.assertEqual(_git(mirror, "rev-parse", f"{snap.commit}^{{commit}}").strip(), snap.commit)

    def test_a_fetch_during_the_mirrors_gc_waits_for_it_and_succeeds(self) -> None:
        snap, mirror = self.many_loose()
        self.prepare("j1", snap)
        later = self.commit(**{"src.txt": "later"})
        fetched: list[object] = []
        fetch = threading.Thread(target=lambda: fetched.append(self.pool.fetch(later.project, later.commit)))
        real_gc_auto = checkouts.gc_auto

        def gc_auto_with_a_fetch(git_dir: Path) -> str:
            fetch.start()
            fetch.join(0.5)
            fetched.append(fetch.is_alive())  # the fetch waits on the lock while gc runs
            return real_gc_auto(git_dir)

        with mock.patch.object(checkouts, "gc_auto", gc_auto_with_a_fetch):
            lines: list[str] = []
            self.pool.gc(lines.append)
        fetch.join(30.0)

        self.assertEqual(fetched, [True, mirror])
        self.assertIn(": ok in ", lines[0])
        self.assertEqual(_git(mirror, "rev-parse", f"{later.commit}^{{commit}}").strip(), later.commit)
        self.assertLessEqual(_loose(mirror), 4)  # packed; loose: the later fetch's commit, tree and blob

    def test_the_worker_runs_the_mirrors_gc_on_its_collection_thread(self) -> None:
        snap, mirror = self.many_loose()
        self.prepare("j1", snap)
        self.pool.release(set(), time.time())
        cfg = dataclasses.replace(load_config(home=self.tmp / "home"),
                                  machine=MachineConfig(remote=str(self.git_root)))
        store = LocalStore(cfg)
        w = QueueWorker(store, cfg, name="m2", queue_name="default", qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                        containment=PosixPgidBackend(), work_home=self.tmp / "home2", checkouts_dir=self.trees)
        try:
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                w._collect_host_volume(time.time())
                assert w._gc_thread is not None
                w._gc_thread.join(60.0)
            self.assertEqual(_loose(mirror), 0)
            self.assertRegex(err.getvalue(), rf"queue worker m2: git gc --auto of {re.escape(str(mirror))}: ok in ")
        finally:
            w._release_lock()
            store.close()

    def test_worker_shutdown_waits_for_its_collection_thread(self) -> None:
        # `QueueWorker._release_lock()` must wait for an in-flight checkout-mirror GC thread
        # before releasing its lock/resources so no writer outlives shutdown (mirroring
        # `Dispatcher._release_lock()`).
        snap, _ = self.many_loose()
        self.prepare("j1", snap)
        self.pool.release(set(), time.time())
        cfg = dataclasses.replace(load_config(home=self.tmp / "home"),
                                  machine=MachineConfig(remote=str(self.git_root)))
        store = LocalStore(cfg)
        w = QueueWorker(store, cfg, name="m2", queue_name="default",
                        qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                        containment=PosixPgidBackend(), work_home=self.tmp / "home2",
                        checkouts_dir=self.trees)
        started = threading.Event()
        release = threading.Event()
        real_gc_auto = checkouts.gc_auto

        def slow_gc(git_dir: Path) -> str:
            started.set()
            release.wait(30.0)
            return real_gc_auto(git_dir)

        try:
            with mock.patch.object(checkouts, "gc_auto", slow_gc), contextlib.redirect_stderr(io.StringIO()):
                w._collect_host_volume(time.time())
                self.assertTrue(started.wait(10.0))
                gc_thread = w._gc_thread
                assert gc_thread is not None
                shutdown = threading.Thread(target=w._release_lock)
                shutdown.start()
                shutdown.join(0.2)
                self.assertTrue(shutdown.is_alive(), "worker shutdown returned while mirror gc was still running")
                release.set()
                shutdown.join(30.0)
                self.assertFalse(shutdown.is_alive())
                self.assertFalse(gc_thread.is_alive())
                self.assertIsNone(w._gc_thread)
        finally:
            release.set()
            if w._gc_thread is not None:
                w._gc_thread.join(30.0)
            w._release_lock()
            store.close()

    def test_the_run_is_mapped_into_the_checkout_and_paths_outside_the_repository_stay(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        outside = self.tmp / "aptos-core"
        tree = {"checkout": True, "checkouts": str(self.trees), "url": self.pool.url, "limit": 2, "job": "j1",
                "sync": True, "source": snap.manifest_source()}
        spec = {"cwd": str(self.ws / "doc"), "cmd": ["cat", f"{self.ws}/src.txt", f"{outside}/f"],
                "env": {"APTOS_CORE_ROOT": str(outside), "WS": str(self.ws)}}
        got = runner._checkout_run(tree, spec)
        assert not isinstance(got, str), got
        mapped, rec, how = got
        path = rec["path"]
        self.assertEqual((how, rec["snapshot"], rec["source_tree"]), ("added", snap.commit, snap.tree))
        self.assertEqual(mapped["cwd"], f"{path}/doc")
        self.assertEqual(mapped["cmd"], ["cat", f"{path}/src.txt", f"{outside}/f"])
        self.assertEqual(mapped["env"], {"APTOS_CORE_ROOT": str(outside), "WS": path})


BUILD = (
    "import os, pathlib\n"
    "pathlib.Path('out').mkdir(exist_ok=True)\n"
    "pathlib.Path('out/x').write_text('built from ' + open('src.txt').read() + ' in ' + os.getcwd())\n"
)
TASK = (
    "import os, sys\n"
    "print('cwd', os.getcwd())\n"
    "print('src', open('src.txt').read())\n"
    "print('read', open('out/x').read())\n"
    "p = os.path.join(os.environ['APTOS_CORE_ROOT'], 'Cargo.toml')\n"
    "print('aptos', os.path.realpath(p), open(p).read())\n"
    "print('source tree', os.environ.get('QUEUE_SOURCE_TREE'))\n"
)


class _CheckoutJobCase(_Case):
    """A dispatcher on a queue with a git server (`git_root`) and worker m2 with checkouts,
    started by `make_worker`; `submit` queues a job with a commit."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"src.txt": "v1", ".gitignore": "out/\n"})
        self.aptos = self.tmp / "aptos-core"
        self.aptos.mkdir()
        (self.aptos / "Cargo.toml").write_text("aptos v7")
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                                 cpu_limit_cores=1.0, git_root=str(self.git_root))
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False, coordinator=False)
        self.trees = self.tmp / "trees"
        self.worker: QueueWorker | None = None

    @property
    def disp(self) -> Dispatcher:
        return self.c.disp

    def make_worker(self, remote: str | None) -> QueueWorker:
        """Worker m2, on a machine whose config names the git server `remote` (None: none)."""
        self.worker = self.c.add_worker(
            "m2", cfg=dataclasses.replace(self.cfg, machine=MachineConfig(remote=remote)),
            work_home=self.tmp / "home2", checkouts_dir=self.trees)
        self.c.load["m2"] = _metrics()
        return self.worker

    def run_one(self, job_id: str) -> dict:
        """Register the worker, then submit and run one job."""
        self.c.tick()  # registered: the dispatcher's next command names its git URL
        self.submit(job_id)
        return self.run_job(job_id)

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        super().tearDown()

    def submit(self, job_id: str) -> source.Snapshot:
        raw = {
            "workspace": str(self.ws),
            "env": {"APTOS_CORE_ROOT": str(self.aptos)},
            "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": ".",
                 "outputs": ["out"], "cores": 4, "mem_gib": 0.5, "expected_s": 30},
                {"id": "T", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 30,
                 "cmd": [sys.executable, "-c", TASK]},
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.cfg.queue_config("default"),
                                                                      cpu_limit_cores=None))
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        manifest["source"] = snap.manifest_source()
        self.store.submit_job(job_id=job_id, queue_name="default", who="alice", team="default", prio="medium",
                              label="checkout", manifest=manifest)
        source.promote(self.git_root, snap, job_id)
        return snap

    def run_job(self, job_id: str) -> dict:
        deadline = time.time() + 30.0
        while time.time() < deadline:
            self.c.tick()
            job = self.store.get_job(job_id)
            if job["state"] in ("done", "failed", "cancelled"):
                self.c.tick()  # the job ended: the worker releases its checkout
                return job
            time.sleep(0.05)
        self.fail(f"timed out: {json.dumps(self.store.get_job(job_id)['shards'])}")

class TestGitServerGc(_CheckoutJobCase):
    """The dispatcher's sweep of the git server, on a thread of its own: it deletes the refs of
    ended jobs, then runs git's gc of each bare repository in the foreground."""

    def setUp(self) -> None:
        super().setUp()
        # 1200 committed files: the history the first submit pushes, made loose (`_unpack`), which
        # `gc.auto=1` (estimated from `objects/17`, which these blobs alone give 3) finds over its
        # threshold.
        self.ws = _repo(self.tmp / "big", {f"many/{i}": f"file {i}\n" for i in range(1200)})
        self.bare = source.ensure_bare(source.bare_path(self.git_root, source.project_of(str(self.ws))))
        _git(self.bare, "config", "gc.auto", "1")

    def snapshot(self, text: str) -> source.Snapshot:
        (self.ws / "many" / "0").write_text(text)
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                    max_untracked_total_bytes=2**30)
        assert snap is not None, why
        return snap

    def sweep(self, now: float) -> str:
        """One run of the dispatcher's sweep at `now`, waited for; its stderr."""
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.disp._sweep_sources(now)
            assert self.disp._source_sweep_thread is not None
            self.disp._source_sweep_thread.join(60.0)
            self.assertFalse(self.disp._source_sweep_thread.is_alive())
        return err.getvalue()

    def test_after_the_refs_of_ended_jobs_go_the_sweeps_gc_removes_their_loose_objects(self) -> None:
        snaps = [self.snapshot(f"v{i}") for i in range(3)]
        for i, snap in enumerate(snaps):
            source.promote(self.git_root, snap, f"j{i}")  # no such job in the store: ended
        parent = _git(self.ws, "rev-parse", "HEAD").strip()
        _unpack(self.bare)
        self.assertGreater(len(list((self.bare / "objects" / "17").iterdir())), 1)
        before = _loose(self.bare)
        self.assertGreater(before, 1200)
        for loose in (self.bare / "objects").glob("??/*"):  # older than git's default expiry (two weeks)
            os.utime(loose, (time.time() - 15 * 86400,) * 2)

        out = self.sweep(time.time())

        self.assertEqual(_git(self.bare, "for-each-ref", "--format=%(refname)").split(), [f"refs/queue/base/{parent}"])
        self.assertEqual(_loose(self.bare), 0)
        self.assertEqual(_git(self.bare, "cat-file", "-t", parent).strip(), "commit")  # history stays
        for snap in snaps:
            with self.assertRaises(subprocess.CalledProcessError):
                _git(self.bare, "cat-file", "-e", snap.commit)
        self.assertRegex(out, rf"(?m)^queue: git gc --auto of {re.escape(str(self.bare))}: ok in \d+\.\d s$")
        self.assertEqual(out.count("git gc --auto of"), 1, out)
        self.assertEqual([n for n in ("gc.pid", "gc.log", "objects/maintenance.lock") if (self.bare / n).exists()], [])

    def test_a_sweep_runs_once_an_interval_and_one_at_a_time_off_the_tick(self) -> None:
        started = threading.Event()
        release = threading.Event()
        runs: list[float] = []

        def slow_sweep(git_root: str, is_active, now: float, *, results_kept=None) -> dict[str, int]:
            runs.append(now)
            started.set()
            release.wait(30.0)
            return {}

        with mock.patch.object(source, "sweep", slow_sweep), mock.patch.object(source, "gc", lambda root, log: None):
            t0 = time.time()
            self.disp._sweep_sources(t0)
            self.assertTrue(started.wait(30.0))  # returned while the sweep runs
            self.disp._sweep_sources(t0 + SOURCE_SWEEP_S + 1)  # due, but the first still runs: none
            release.set()
            self.disp._source_sweep_thread.join(30.0)
            self.disp._sweep_sources(t0 + SOURCE_SWEEP_S / 2)  # within the interval of the first: none
            self.assertEqual(runs, [t0])
            self.disp._sweep_sources(t0 + SOURCE_SWEEP_S + 1)
            self.disp._source_sweep_thread.join(30.0)
        self.assertEqual(runs, [t0, t0 + SOURCE_SWEEP_S + 1])

    def test_a_push_does_not_start_an_automatic_gc(self) -> None:
        self.assertEqual(_git(self.bare, "config", "--get", "receive.autogc").strip(), "false")
        legacy = self.bare.with_name("legacy.git")
        _git(self.tmp, "init", "--quiet", "--bare", str(legacy))
        source.ensure_bare(legacy)
        self.assertEqual(_git(legacy, "config", "--get", "receive.autogc").strip(), "false")

    def test_fixture_commits_do_not_start_automatic_maintenance(self) -> None:
        # Regression control (#6687): `setUp` commits 1200 files through `test_git_source._git`.
        # Without `-c maintenance.auto=false -c gc.auto=0`, Git spawns detached
        # `git maintenance run --auto` / `git gc --auto` writers into `big/.git`, racing with
        # `tearDown`'s temp-dir cleanup (`Directory not empty`). Forcing synchronous auto-gc on
        # `self.ws` makes that regression fail deterministically on every Git version.
        _git(self.ws, "config", "gc.auto", "1")
        _git(self.ws, "config", "gc.autoDetach", "false")
        _git(self.ws, "config", "maintenance.autoDetach", "false")
        _git(self.ws, "commit", "--quiet", "--allow-empty", "-m", "noop")
        self.assertGreater(_loose(self.ws), 1200)
        self.assertEqual(list((self.ws / ".git" / "objects" / "pack").glob("*.pack")), [])
        self.assertEqual([n for n in ("gc.pid", "gc.log", "objects/maintenance.lock")
                          if (self.ws / ".git" / n).exists()], [])

    def test_pushes_and_fetches_during_the_gc_succeed(self) -> None:
        first = self.snapshot("v0")
        source.promote(self.git_root, first, "j0")
        _unpack(self.bare)
        for loose in (self.bare / "objects").glob("??/*"):
            os.utime(loose, (time.time() - 15 * 86400,) * 2)
        # What the fetches read is the job's real-history base, which its base ref keeps reachable;
        # the job's own commit goes unreachable when the sweep deletes its ref, and git's gc may
        # then prune it (it is older than the expiry), which a fetch of it must not be held to.
        base = _git(self.bare, "rev-parse", f"{first.commit}^").strip()
        real_gc_auto = source.gc_auto
        outcomes: list[tuple[bool, str]] = []

        def gc_auto_beside_pushes_and_fetches(bare: Path) -> str:
            done: list[str] = []
            gc = threading.Thread(target=lambda: done.append(real_gc_auto(bare)))
            gc.start()
            i = 0
            while gc.is_alive() or i == 0:
                during = gc.is_alive()
                snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root), max_untracked_bytes=2**20,
                                            max_untracked_total_bytes=2**30)
                mirror = self.tmp / f"fetch{i}.git"
                _git(self.tmp, "init", "--quiet", "--bare", str(mirror))
                got = subprocess.run(
                    ["git", "--git-dir", str(mirror), "-c", "maintenance.auto=false", "-c", "gc.auto=0",
                     "fetch", "--quiet", str(bare), base],
                    capture_output=True, check=False)
                outcomes.append((during, f"{why} / {got.returncode} {got.stderr.decode().strip()}"
                                 if snap is None or got.returncode else "ok"))
                (self.ws / "many" / "1").write_text(f"push {i}")
                i += 1
            gc.join()
            return done[0]

        with mock.patch.object(source, "gc_auto", gc_auto_beside_pushes_and_fetches):
            out = self.sweep(time.time())

        self.assertTrue(outcomes[0][0], "the first push and fetch did not overlap the gc")
        self.assertEqual([o for _, o in outcomes if o != "ok"], [])
        self.assertIn(": ok in ", out)
        self.assertEqual([n for n in ("gc.pid", "gc.log", "objects/maintenance.lock") if (self.bare / n).exists()], [])

    def test_a_push_that_hits_a_gc_prune_race_is_retried_once(self) -> None:
        # Regression control (#7158): a live push racing with `git gc` pruning an unreachable
        # loose object fails with `bad object` / `missing necessary objects`; retrying sends the
        # pruned object fresh. A second failure or unrelated error is not swallowed.
        real_git = source.git
        tried: list[int] = []

        def fail_first_push(*args: str, **kwargs: object) -> bytes:
            if "push" in args:
                tried.append(1)
                if len(tried) == 1:
                    raise source.GitError("git push: fatal: bad object deadbeef missing necessary objects")
            return real_git(*args, **kwargs)

        with mock.patch.object(source, "git", fail_first_push):
            snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                        max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        self.assertIsNone(why)
        self.assertIsNotNone(snap)
        self.assertEqual(len(tried), 2)

        tried.clear()

        def fail_twice(*args: str, **kwargs: object) -> bytes:
            if "push" in args:
                tried.append(1)
                raise source.GitError("git push: fatal: bad object deadbeef missing necessary objects")
            return real_git(*args, **kwargs)

        with mock.patch.object(source, "git", fail_twice):
            snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                        max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        self.assertIsNone(snap)
        self.assertIn("missing necessary objects", why or "")
        self.assertEqual(len(tried), 2)

        tried.clear()

        def fail_unrelated(*args: str, **kwargs: object) -> bytes:
            if "push" in args:
                tried.append(1)
                raise source.GitError("git push: fatal: repository not found")
            return real_git(*args, **kwargs)

        with mock.patch.object(source, "git", fail_unrelated):
            snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                        max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        self.assertIsNone(snap)
        self.assertIn("repository not found", why or "")
        self.assertEqual(len(tried), 1)


class TestEndToEndCheckout(_CheckoutJobCase):
    """A job with a commit, a build B and a task T after it, placed on m2 (a worker with a git
    URL): both run in one checkout of the job's commit; aptos-core (outside the repository, through
    APTOS_CORE_ROOT) is read where it is, as a host-tree run reads it."""

    def setUp(self) -> None:
        super().setUp()
        self.make_worker(str(self.git_root))

    def test_the_job_runs_in_a_checkout_of_its_commit_and_the_next_one_reuses_it(self) -> None:
        (self.ws / "src.txt").write_text("v2")  # uncommitted: in the job's commit
        with mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            snap = self.submit("j-co")
            (self.ws / "src.txt").write_text("v3")  # after submit: not seen
            job = self.run_job("j-co")
            [row] = self.worker.checkouts.rows()
            path = row["path"]
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
            for sid in ("B", "T"):
                r = next(s for s in job["shards"] if s["shard_id"] == sid)
                self.assertEqual((r["tree"], r["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}m2"), sid)
            log = shard_log(self.store, job, "T")
            self.assertIn(f"cwd {path}\n", log)
            self.assertIn("src v2\n", log)
            self.assertIn(f"read built from v2 in {path}\n", log)
            self.assertIn(f"aptos {self.aptos / 'Cargo.toml'} aptos v7\n", log)  # aptos-core where it is
            self.assertIn(f"source tree {snap.tree}\n", log)
            self.assertFalse((self.ws / "out").exists())  # nothing ran in the home workspace
            starts = {e["shard"]: e for e in map(json.loads, self.disp.events.path.read_text().splitlines())
                      if e["ev"] == "start"}
            self.assertEqual(starts["T"]["snapshot"], snap.commit)
            self.assertEqual((row["state"], row["prepared"]), ("ready", snap.commit))

            self.submit("j-co2")  # v3 now; the build output of the last job is still there
            job2 = self.run_job("j-co2")
            self.assertEqual(job2["state"], "done")
            self.assertEqual([r["path"] for r in self.worker.checkouts.rows()], [path])
            log2 = shard_log(self.store, job2, "T")
            self.assertIn("src v3\n", log2)

    def aptos_line(self, job: dict) -> str:
        log = shard_log(self.store, job, "T")
        return next(ln for ln in log.splitlines() if ln.startswith("aptos "))

    def test_aptos_core_outside_the_repository_is_read_where_it_is(self) -> None:
        with mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit("j-co")
            in_checkout = self.run_job("j-co")
        log = shard_log(self.store, in_checkout, "T")
        self.assertIn(f"{self.trees}/.checkouts/", log)
        self.assertEqual(self.aptos_line(in_checkout), f"aptos {self.aptos / 'Cargo.toml'} aptos v7")

    def test_a_checkout_that_cannot_be_had_marks_the_host_unusable_for_the_job(self) -> None:
        self.worker.checkouts = checkouts.CheckoutPool(self.trees, str(self.tmp / "nowhere"), limit=2)
        with mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit("j-co")
            deadline = time.time() + 30.0
            while not self.store.get_job("j-co")["tree_unusable"]:
                self.assertLess(time.time(), deadline, json.dumps(self.store.get_job("j-co")["shards"]))
                self.c.tick()
                time.sleep(0.05)
            self.c.tick()
        job = self.store.get_job("j-co")
        self.assertEqual(job["tree_unusable"], ["m2"])
        # No other host to run it: B waits, and m2 is not asked again.
        self.assertEqual(next(sh for sh in job["shards"] if sh["shard_id"] == "B")["state"], "ready")
        prep = [e for e in map(json.loads, self.disp.events.path.read_text().splitlines())
                if e.get("ev") == "tree_preparation" and e.get("ok") is False]
        self.assertEqual(len(prep), 1)
        self.assertIn("git fetch: fatal:", prep[0]["reason"])

    def test_an_unrewritable_path_fails_the_shard_without_marking_the_host_unusable(self) -> None:
        raw = {
            "workspace": str(self.ws),
            "env": {"BAD_PATH": f"{self.ws}/../{self.ws.name}"},
            "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "cwd": ".",
                 "outputs": ["out"], "cores": 4, "mem_gib": 0.5, "expected_s": 30},
                {"id": "T", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 30,
                 "cmd": [sys.executable, "-c", TASK]},
            ],
        }
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.cfg.queue_config("default"),
                                                                      cpu_limit_cores=None))
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                    max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        manifest["source"] = snap.manifest_source()
        self.store.submit_job(job_id="j-rw", queue_name="default", who="alice", team="default", prio="medium",
                              label="rewrite", manifest=manifest)
        source.promote(self.git_root, snap, "j-rw")
        with mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            deadline = time.time() + 15.0
            while time.time() < deadline:
                self.c.tick()
                job = self.store.get_job("j-rw")
                if job["state"] in ("done", "failed", "cancelled") or job["tree_unusable"]:
                    break
                time.sleep(0.05)
        job = self.store.get_job("j-rw")
        self.assertEqual(job["tree_unusable"], [], "rewrite error must not mark worker unusable")
        self.assertEqual(job["state"], "failed", json.dumps(job["shards"]))
        b = next(sh for sh in job["shards"] if sh["shard_id"] == "B")
        self.assertEqual((b["state"], b["exit_code"]), ("failed", 65))
        t = next(sh for sh in job["shards"] if sh["shard_id"] == "T")
        self.assertEqual(t["state"], "skipped")
        self.assertIn("still names a path in the workspace", shard_log(self.store, job, "B"))
        prep = [e for e in map(json.loads, self.disp.events.path.read_text().splitlines())
                if e.get("ev") == "tree_preparation" and e.get("ok") is False]
        self.assertEqual(len(prep), 1)
        self.assertIn("still names a path in the workspace", prep[0]["reason"])


def _in_checkout(test: unittest.TestCase, job: dict, trees: Path) -> bool:
    """Whether job's task T ran in a checkout under `trees`; it ran on m2."""
    test.assertEqual(job["state"], "done", json.dumps(job["shards"]))
    t = next(s for s in job["shards"] if s["shard_id"] == "T")
    test.assertEqual((t["tree"], t["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}m2"))
    return f"cwd {trees}/.checkouts/" in shard_log(test.store, job, "T")


class TestWorkerRemote(_CheckoutJobCase):
    """A worker fetches commits from the git server its own machine's config names (`[machine]
    remote`); the dispatcher's command names none."""

    def test_a_worker_with_a_remote_runs_a_commit_in_a_checkout_from_it(self) -> None:
        # The server as m2 reaches it: the same bare repositories under another path.
        os.symlink(self.git_root, self.tmp / "via-m2", target_is_directory=True)
        self.make_worker(str(self.tmp / "via-m2"))
        job = self.run_one("j-co")
        self.assertTrue(_in_checkout(self, job, self.trees))
        self.assertEqual(self.worker.checkouts.url, str(self.tmp / "via-m2"))
        cmd = self.store.get_queue_meta(queue_name="default", key="worker:m2:cmd")
        self.assertNotIn("git_url", cmd)
        state = self.store.get_queue_meta(queue_name="default", key="worker:m2:state")
        self.assertEqual(state["checkouts"]["url"], str(self.tmp / "via-m2"))

    def test_a_worker_without_a_checkouts_directory_or_a_remote_refuses_to_start(self) -> None:
        why = r"a worker runs every shard in a checkout of its job's commit: it needs --checkouts DIR and the git server"
        with self.assertRaisesRegex(UsageError, why):
            self.make_worker(None)
        cfg = dataclasses.replace(self.cfg, machine=MachineConfig(remote=str(self.git_root)))
        with self.assertRaisesRegex(UsageError, why):
            QueueWorker(self.store, cfg, name="m2", queue_name="default", qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                        containment=PosixPgidBackend(), work_home=self.tmp / "home2")


class TestWorkerOverSsh(_CheckoutJobCase):
    """The git server over ssh, its directory no path on the worker's machine: the worker fetches
    the job's commit through the ssh URL of its `[machine] remote`."""

    def test_the_worker_fetches_the_jobs_commit_over_ssh(self) -> None:
        with over_ssh(self.tmp, self.git_root) as (url, ssh_log):
            self.make_worker(url)
            job = self.run_one("j-co")
        self.assertTrue(_in_checkout(self, job, self.trees))
        project = source.project_of(str(self.ws))
        served = url.removeprefix("ssh://coordinator")
        self.assertIn(f"coordinator git-upload-pack '{served}/{project}.git'", ssh_log.read_text().splitlines())


class TestMachineConfig(unittest.TestCase):
    def load(self, text: str) -> DasteamConfig:
        with tempfile.TemporaryDirectory() as td:
            (Path(td) / "config.toml").write_text(text)
            return load_config(home=td)

    def test_the_remote_is_a_url_or_a_directory(self) -> None:
        self.assertIsNone(self.load("").machine.remote)
        self.assertEqual(self.load('[machine]\nremote = "ssh://h/srv/git/"\n').machine.remote, "ssh://h/srv/git")
        self.assertEqual(self.load('[machine]\nremote = "~/git"\n').machine.remote, os.path.expanduser("~/git"))
        self.assertIsNone(self.load('[machine]\nremote = ""\n').machine.remote)

    def test_a_remote_that_is_not_a_string_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "machine.remote must be a git URL or a directory"):
            self.load("[machine]\nremote = false\n")

    def test_a_machine_takes_exclusive_shards_only_when_its_config_says_so(self) -> None:
        self.assertFalse(self.load("").machine.exclusive)
        self.assertTrue(self.load("[machine]\nexclusive = true\n").machine.exclusive)
        with self.assertRaisesRegex(ValueError, "machine.exclusive must be true or false"):
            self.load('[machine]\nexclusive = "yes"\n')

    def test_the_per_worker_table_of_the_queue_is_no_longer_read(self) -> None:
        qc = self.load('[queues.default.workers.m2]\ngit_url = "ssh://h/srv/git"\n').queue_config("default")
        self.assertIn("[machine] remote", qc.ignored["workers"])


if __name__ == "__main__":
    unittest.main()
