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

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue import checkouts, runner, source
from dasteam.queue import worker as worker_module
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX, SOURCE_SWEEP_S, Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore

from test_git_source import _Case, _git, _repo, _transfer_counts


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
        subprocess.run(["git", "--git-dir", str(repo), "unpack-objects", "-q"], input=data, check=True)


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
        snap, why = source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        return snap

    def prepare(self, job: str, snap: source.Snapshot, sync: bool = True) -> tuple[Path, str]:
        return self.pool.prepare(job, snap.project, snap.commit, sync=sync)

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

    def test_a_shard_without_sync_runs_only_in_its_jobs_prepared_checkout(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        with self.assertRaisesRegex(checkouts.CheckoutError, "holds no checkout"):
            self.prepare("j1", snap, sync=False)

    def test_a_fetch_failure_is_reported(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        bad = checkouts.CheckoutPool(self.trees, str(self.tmp / "nowhere"), limit=2)
        tree = {"checkout": True, "host_trees": str(self.trees), "url": bad.url, "limit": 2, "job": "j1", "sync": True,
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
        tree = {"checkout": True, "host_trees": str(self.trees), "url": self.pool.url, "limit": 2, "job": "j1",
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
        cfg = load_config(home=self.tmp / "home")
        store = LocalStore(cfg)
        w = QueueWorker(store, cfg, name="mac2", queue_name="default", accepts={"task"},
                        qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5),
                        containment=PosixPgidBackend(), work_home=self.tmp / "home2", host_trees=self.trees,
                        mirror_root=str(self.tmp / "mirror"), git_url=str(self.git_root))
        try:
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                w._collect_host_volume(time.time())
                assert w._gc_thread is not None
                w._gc_thread.join(60.0)
            self.assertEqual(_loose(mirror), 0)
            self.assertRegex(err.getvalue(), rf"queue worker mac2: git gc --auto of {re.escape(str(mirror))}: ok in ")
        finally:
            w._release_lock()
            store.close()

    def test_the_run_is_mapped_into_the_checkout_and_paths_outside_the_repository_stay(self) -> None:
        snap = self.commit(**{"src.txt": "v2"})
        outside = self.tmp / "aptos-core"
        tree = {"checkout": True, "host_trees": str(self.trees), "url": self.pool.url, "limit": 2, "job": "j1",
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
    """A dispatcher on a queue with a git server (`git_root`, and `worker_git_urls` per worker) and
    worker mac2 with host trees, started by `make_worker`; `submit` queues a job with a commit."""

    def worker_git_urls(self) -> dict[str, str]:
        """The dispatcher's `[queues.default.workers.<name>] git_url` settings."""
        return {}

    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"src.txt": "v1", ".gitignore": "out/\n"})
        self.aptos = self.tmp / "aptos-core"
        self.aptos.mkdir()
        (self.aptos / "Cargo.toml").write_text("aptos v7")
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                                 cpu_limit_cores=1.0, git_root=str(self.git_root))
        self.cfg.queues["default"].worker_git_urls = self.worker_git_urls()
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default", containment=PosixPgidBackend())
        self.trees = self.tmp / "trees"
        self.worker: QueueWorker | None = None

    def make_worker(self, git_url: str | None) -> QueueWorker:
        """Worker mac2, started with `--git-url git_url` (None: without the flag)."""
        self.worker = QueueWorker(
            self.store, self.cfg, name="mac2", queue_name="default", accepts={"task"},
            qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5), containment=PosixPgidBackend(),
            work_home=self.tmp / "home2", host_trees=self.trees, mirror_root=str(self.tmp / "mirror"),
            git_url=git_url,
        )
        return self.worker

    def run_one(self, job_id: str) -> dict:
        """Register the worker, then submit and run one job."""
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.disp.tick()
            self.worker.tick()  # registered: the dispatcher's next command names its git URL
            self.submit(job_id)
            return self.run_job(job_id)

    def tearDown(self) -> None:
        if self.worker is not None and self.worker._trash_thread is not None:
            self.worker._trash_thread.join(30.0)
        if self.worker is not None:
            self.worker._release_lock()
        if self.disp._source_sweep_thread is not None:
            self.disp._source_sweep_thread.join(60.0)
        self.disp._release_lock()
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
        snap, why = source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        manifest["source"] = snap.manifest_source()
        self.store.submit_job(job_id=job_id, queue_name="default", who="alice", team="default", prio="medium",
                              label="checkout", manifest=manifest)
        source.promote(self.git_root, snap, job_id)
        return snap

    def run_job(self, job_id: str) -> dict:
        deadline = time.time() + 30.0
        while time.time() < deadline:
            self.disp.tick()
            self.worker.tick()
            job = self.store.get_job(job_id)
            if job["state"] in ("done", "failed", "cancelled"):
                self.disp.tick()
                self.worker.tick()  # the job ended: the worker releases its checkout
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
        snap, why = source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20,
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
                snap, why = source.snapshot(self.ws, self.git_root, max_untracked_bytes=2**20,
                                            max_untracked_total_bytes=2**30)
                mirror = self.tmp / f"fetch{i}.git"
                _git(self.tmp, "init", "--quiet", "--bare", str(mirror))
                got = subprocess.run(["git", "--git-dir", str(mirror), "fetch", "--quiet", str(bare), base],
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


class TestEndToEndCheckout(_CheckoutJobCase):
    """A job with a commit, a build B and a task T after it, placed on mac2 (a worker with a git
    URL): both run in one checkout of the job's commit; aptos-core (outside the repository, through
    APTOS_CORE_ROOT) is read where it is, as a host-tree run reads it."""

    def setUp(self) -> None:
        super().setUp()
        self.make_worker(str(self.git_root))

    def test_the_job_runs_in_a_checkout_of_its_commit_and_the_next_one_reuses_it(self) -> None:
        (self.ws / "src.txt").write_text("v2")  # uncommitted: in the job's commit
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            snap = self.submit("j-co")
            (self.ws / "src.txt").write_text("v3")  # after submit: not seen
            job = self.run_job("j-co")
            [row] = self.worker.checkouts.rows()
            path = row["path"]
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
            for sid in ("B", "T"):
                r = next(s for s in job["shards"] if s["shard_id"] == sid)
                self.assertEqual((r["tree"], r["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}mac2"), sid)
            log = Path(next(s for s in job["shards"] if s["shard_id"] == "T")["log_path"]).read_text()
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
            log2 = Path(next(s for s in job2["shards"] if s["shard_id"] == "T")["log_path"]).read_text()
            self.assertIn("src v3\n", log2)

    def aptos_line(self, job: dict) -> str:
        log = Path(next(s for s in job["shards"] if s["shard_id"] == "T")["log_path"]).read_text()
        return next(ln for ln in log.splitlines() if ln.startswith("aptos "))

    def test_aptos_core_is_read_as_in_the_host_tree_run_of_the_same_commit(self) -> None:
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit("j-co")
            in_checkout = self.run_job("j-co")
            checkouts_pool, self.worker.checkouts = self.worker.checkouts, None  # the same worker on host trees
            self.submit("j-ht")
            in_host_tree = self.run_job("j-ht")
            self.worker.checkouts = checkouts_pool
        logs = [Path(next(s for s in j["shards"] if s["shard_id"] == "T")["log_path"]).read_text()
                for j in (in_checkout, in_host_tree)]
        self.assertIn(f"{self.trees}/.checkouts/", logs[0])
        self.assertNotIn(".checkouts", logs[1])  # the host-tree run
        self.assertEqual(self.aptos_line(in_checkout), self.aptos_line(in_host_tree))
        self.assertEqual(self.aptos_line(in_checkout), f"aptos {self.aptos / 'Cargo.toml'} aptos v7")

    def test_a_checkout_that_cannot_be_had_moves_the_job_home(self) -> None:
        self.worker.checkouts = checkouts.CheckoutPool(self.trees, str(self.tmp / "nowhere"), limit=2)
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            self.worker.tick()
            self.submit("j-co")
            job = self.run_job("j-co")
        self.assertEqual((job["state"], job["tree_unusable"]), ("done", ["mac2"]))
        self.assertEqual({s["tree"] for s in job["shards"]}, {"home"})
        prep = [e for e in map(json.loads, self.disp.events.path.read_text().splitlines())
                if e.get("ev") == "tree_preparation" and e.get("ok") is False]
        self.assertIn("git fetch: fatal:", prep[0]["reason"])


def _in_checkout(test: unittest.TestCase, job: dict, trees: Path) -> bool:
    """Whether job's task T ran in a checkout under `trees` (else in a host tree); it ran on mac2."""
    test.assertEqual(job["state"], "done", json.dumps(job["shards"]))
    t = next(s for s in job["shards"] if s["shard_id"] == "T")
    test.assertEqual((t["tree"], t["attempt_host"]), ("host", f"{REMOTE_HOST_PREFIX}mac2"))
    return f"cwd {trees}/.checkouts/" in Path(t["log_path"]).read_text()


class TestWorkerGitUrlFromDispatcher(_CheckoutJobCase):
    """A worker started without `--git-url` takes its git URL from the dispatcher's command:
    `git_root`, unless its `[queues.<q>.workers.<name>] git_url` names another or none; `--git-url`,
    when given, wins over both."""

    def test_without_the_flag_the_worker_runs_a_commit_in_a_checkout_from_git_root(self) -> None:
        self.make_worker(None)
        self.assertIsNone(self.worker.checkouts)  # nothing until the dispatcher's command
        job = self.run_one("j-co")
        self.assertTrue(_in_checkout(self, job, self.trees))
        self.assertEqual(self.worker.checkouts.url, str(self.git_root))
        cmd = self.store.get_queue_meta(queue_name="default", key="worker:mac2:cmd")
        self.assertEqual(cmd["git_url"], str(self.git_root))
        state = self.store.get_queue_meta(queue_name="default", key="worker:mac2:state")
        self.assertEqual(state["checkouts"]["url"], str(self.git_root))

    def test_the_explicit_flag_wins_over_git_root(self) -> None:
        self.make_worker("")  # --git-url "": none, whatever the dispatcher sends
        self.assertFalse(_in_checkout(self, self.run_one("j-ht"), self.trees))
        self.assertIsNone(self.worker.checkouts)


class TestWorkerGitUrlOff(_CheckoutJobCase):
    def worker_git_urls(self) -> dict[str, str]:
        return {"mac2": ""}  # no checkouts on mac2

    def test_a_per_worker_git_url_off_runs_the_commit_in_a_host_tree(self) -> None:
        self.make_worker(None)
        job = self.run_one("j-ht")
        self.assertFalse(_in_checkout(self, job, self.trees))
        self.assertIsNone(self.worker.checkouts)
        cmd = self.store.get_queue_meta(queue_name="default", key="worker:mac2:cmd")
        self.assertIsNone(cmd["git_url"])

    def test_the_flag_wins_over_the_per_worker_setting(self) -> None:
        self.make_worker(str(self.git_root))
        job = self.run_one("j-co")
        self.assertTrue(_in_checkout(self, job, self.trees))


class TestWorkerGitUrlOverride(_CheckoutJobCase):
    def worker_git_urls(self) -> dict[str, str]:
        # The server as mac2 reaches it: the same bare repositories under another path.
        os.symlink(self.git_root, self.tmp / "via-mac2", target_is_directory=True)
        return {"mac2": str(self.tmp / "via-mac2")}

    def test_a_per_worker_git_url_replaces_git_root(self) -> None:
        self.make_worker(None)
        job = self.run_one("j-co")
        self.assertTrue(_in_checkout(self, job, self.trees))
        self.assertEqual(self.worker.checkouts.url, str(self.tmp / "via-mac2"))


class TestWorkerGitUrlProbed(_CheckoutJobCase):
    """The dispatcher's git URL is adopted only when it can be reached: a local path must be a
    directory. The flag's URL is the operator's word and is not probed."""

    def worker_git_urls(self) -> dict[str, str]:
        return {"mac2": str(self.tmp / "later")}  # a server directory that does not exist yet

    def beat(self) -> dict:
        """One heartbeat of the dispatcher and the worker; the worker's state."""
        with mock.patch.object(self.disp.sampler, "sample", return_value=_metrics()), \
                mock.patch.object(self.worker.sampler, "sample", return_value=_metrics()):
            for _ in range(2):  # registered, then the command that names the URL
                self.disp.tick()
                self.worker.tick()
        return self.store.get_queue_meta(queue_name="default", key="worker:mac2:state")

    def test_a_missing_server_directory_keeps_host_trees_and_is_retried_after_the_interval(self) -> None:
        url = str(self.tmp / "later")
        self.make_worker(None)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            state = self.beat()
            self.assertIsNone(self.worker.checkouts)
            self.assertEqual(state["checkouts"], {"unusable": {"url": url, "reason": f"{url} is not a directory on this host"}})
            (self.tmp / "later").mkdir()  # the server directory appears: not probed again within the interval
            state = self.beat()
            self.assertIsNone(self.worker.checkouts)
            self.assertIn("unusable", state["checkouts"])
            with mock.patch.object(worker_module, "GIT_URL_RETRY_S", 0.0):
                state = self.beat()
        self.assertEqual(err.getvalue().count(f"not using the git server {url}"), 1)  # one line per URL
        self.assertEqual(self.worker.checkouts.url, url)
        self.assertEqual(state["checkouts"]["url"], url)
        self.assertNotIn("unusable", state["checkouts"])

    def test_the_flags_url_is_not_probed(self) -> None:
        url = str(self.tmp / "never")
        self.make_worker(url)
        self.assertEqual(self.worker.checkouts.url, url)
        self.beat()
        self.assertEqual(self.worker.checkouts.url, url)

    def test_only_a_local_path_is_probed(self) -> None:
        self.assertIsNone(checkouts.unreachable(str(self.tmp)))
        self.assertIsNone(checkouts.unreachable(f"file://{self.tmp}"))
        self.assertIn("not a directory", checkouts.unreachable(f"file://{self.tmp}/none"))
        for remote in ("ssh://h/srv/git", "https://h/git", "git://h/git", "alice@h:srv/git"):
            self.assertIsNone(checkouts.unreachable(remote), remote)


class TestWorkerGitUrlConfig(unittest.TestCase):
    def parse(self, text: str) -> QueueConfig:
        with tempfile.TemporaryDirectory() as td:
            (Path(td) / "config.toml").write_text(text)
            return load_config(home=td).queue_config("default")

    def test_precedence_of_the_per_worker_git_url_over_git_root(self) -> None:
        qc = self.parse('[queues.default]\ngit_root = "/srv/git"\n'
                        '[queues.default.workers.mac2]\ngit_url = ""\n'
                        '[queues.default.workers.mac3]\ngit_url = "ssh://h/srv/git"\n'
                        '[queues.default.workers.mac4]\n')
        self.assertEqual(qc.worker_git_urls, {"mac2": "", "mac3": "ssh://h/srv/git"})
        self.assertEqual([qc.worker_git_url(w) for w in ("mac2", "mac3", "mac4", "other")],
                         [None, "ssh://h/srv/git", "/srv/git", "/srv/git"])
        self.assertIsNone(self.parse('[queues.default.workers.mac3]\n').worker_git_url("mac3"))

    def test_a_git_url_that_is_not_a_string_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "queues.default.workers.mac2.git_url must be"):
            self.parse('[queues.default.workers.mac2]\ngit_url = false\n')


if __name__ == "__main__":
    unittest.main()
