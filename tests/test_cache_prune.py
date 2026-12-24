# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Pruning of the Lake caches under a cap: least recently used unlinked artifacts first, linked ones
never, every 10 minutes off the owner's loop, and one alert while the cap cannot be met; by the
monitor (the dispatcher host's caches) and by a worker (its own --cache-dir)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli as dasteam_cli
from dasteam.config import QueueConfig, load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue import cache_prune
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from test_git_source import worker_config

KIND = cache_prune.ALERT_KIND


class CacheCase(unittest.TestCase):
    """A Lake cache layout in a temp directory: `artifacts/` entries last used at chosen times
    (later than their ctime, so the times set are the last use), `outputs/` mappings, and a tree
    that links some of them. `now`: a clock long after every last use."""

    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(os.path.realpath(self._td.name))
        self.cache = self.tmp / "lake-cache"
        (self.cache / "artifacts").mkdir(parents=True)
        (self.cache / "outputs" / "pkg").mkdir(parents=True)
        self.tree = self.tmp / "tree"
        self.tree.mkdir()
        self.t0 = time.time() + 3600.0
        self.now = self.t0 + 10 * 86400.0

    def tearDown(self) -> None:
        self._td.cleanup()

    def entry(self, name: str, minute: int, size: int = 100, *, linked: bool = False) -> Path:
        p = self.cache / "artifacts" / name
        p.write_bytes(b"x" * size)
        t = self.t0 + minute * 60.0
        os.utime(p, (t, t))
        if linked:
            os.link(p, self.tree / name)
        return p

    def mapping(self, name: str, artifact: str) -> Path:
        p = self.cache / "outputs" / "pkg" / name
        p.write_text(json.dumps({"service": None, "data": {"o": [artifact]}}))
        return p

    def left(self) -> list[str]:
        return sorted(os.listdir(self.cache / "artifacts"))


class TestPrune(CacheCase):
    def test_least_recently_used_unlinked_entries_go_until_under_the_cap(self) -> None:
        self.entry("c.olean", 3)
        self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        self.entry("d.olean", 4)
        m = self.mapping("in1.json", "a.olean")
        lines: list[str] = []
        r = cache_prune.prune(self.cache, 250, now=self.now, log=lines.append)
        self.assertEqual(self.left(), ["c.olean", "d.olean"])  # the two oldest went, no more
        self.assertEqual((r.size, r.removed, r.freed, r.over), (200, 2, 200, False))
        self.assertEqual([ln.split()[0] for ln in lines],
                         [str(self.cache / "artifacts" / "a.olean"), str(self.cache / "artifacts" / "b.olean")])
        self.assertTrue(m.exists())  # mappings stay: one naming a removed artifact costs a rebuild
        # Under the cap nothing goes.
        r = cache_prune.prune(self.cache, 250, now=self.now)
        self.assertEqual((r.removed, self.left()), (0, ["c.olean", "d.olean"]))

    def test_linked_and_recently_used_entries_are_never_removed(self) -> None:
        self.entry("old-linked.olean", -200, linked=True)
        self.entry("old.olean", -100)
        recent = self.entry("recent.olean", 3)
        r = cache_prune.prune(self.cache, 0, now=t_plus(recent, 30 * 60.0))
        self.assertEqual(self.left(), ["old-linked.olean", "recent.olean"])
        self.assertTrue(r.over)
        self.assertEqual((r.size, r.linked, r.young), (200, 100, 100))
        self.assertIn("still over the cap", r.summary())

    def test_an_entry_linked_after_the_walk_stays(self) -> None:
        a = self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        real_lstat = os.lstat
        calls: dict[str, int] = {}

        def lstat(p: str | os.PathLike[str]) -> os.stat_result:
            calls[str(p)] = calls.get(str(p), 0) + 1
            if str(p) == str(a) and calls[str(p)] == 2 and not (self.tree / "a.olean").exists():
                os.link(a, self.tree / "a.olean")  # a build links it between the walk and the removal
            return real_lstat(p)

        with mock.patch.object(cache_prune.os, "lstat", lstat):
            r = cache_prune.prune(self.cache, 150, now=self.now)
        self.assertEqual(self.left(), ["a.olean"])  # b went instead
        self.assertEqual((r.removed, r.size, r.over), (1, 100, False))

    def test_a_missing_or_unreadable_cache_is_an_error_not_an_exception(self) -> None:
        r = cache_prune.prune(self.tmp / "none", 0, now=self.now)
        self.assertEqual((r.error, r.over, r.removed), ("no such directory", False, 0))
        empty = self.tmp / "empty"
        empty.mkdir()  # no artifacts/ yet: an empty cache
        r = cache_prune.prune(empty, 0, now=self.now)
        self.assertEqual((r.error, r.size), (None, 0))
        if os.geteuid() == 0:
            self.skipTest("root reads every directory")
        self.entry("a.olean", 1)
        os.chmod(self.cache / "artifacts", 0o000)
        try:
            r = cache_prune.prune(self.cache, 0, now=self.now)
        finally:
            os.chmod(self.cache / "artifacts", 0o755)
        self.assertIsNotNone(r.error)
        self.assertEqual(self.left(), ["a.olean"])

    def test_tree_gc_prunes_under_the_cap_now(self) -> None:
        self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        out = io.StringIO()
        with mock.patch.object(cache_prune.time, "time", return_value=self.now), contextlib.redirect_stdout(out):
            rc = dasteam_cli(["--json", "tree", "gc", "--cache", str(self.cache), "--cap", str(150 / cache_prune.GIB)])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out.getvalue())[str(self.cache)]["removed"], 1)
        self.assertEqual(self.left(), ["b.olean"])

    def test_scratch_gc_is_the_command_and_tree_gc_its_alias(self) -> None:
        self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        for argv, note in ((["scratch", "gc"], False), (["tree", "gc"], True)):
            out, err = io.StringIO(), io.StringIO()
            with mock.patch.object(cache_prune.time, "time", return_value=self.now), \
                    contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = dasteam_cli(["--json", *argv, "--cache", str(self.cache), "--cap", str(150 / cache_prune.GIB)])
            self.assertEqual(rc, 0, err.getvalue())
            self.assertIn(str(self.cache), json.loads(out.getvalue()))
            self.assertEqual("dasteam tree gc is now `dasteam scratch`" in err.getvalue(), note, err.getvalue())
        self.assertEqual(self.left(), ["b.olean"])


def t_plus(p: Path, s: float) -> float:
    return os.stat(p).st_mtime + s


class TestMonitorPrunesCaches(CacheCase):
    def setUp(self) -> None:
        super().setUp()
        self.home = self.tmp / "home"
        self.home.mkdir()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.monitor.update({"disk_alert_gib": 0, "lake_caches": [str(self.cache), str(self.tmp / "gone")],
                                 "lake_cache_cap_gib": 250 / cache_prune.GIB})
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], role="manager", status="managing")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9, member_idle_s=0,
                               task_stuck_s=0, stall_s=0, subagent_idle_s=0)
        assert self.mon.cache_pruner is not None
        self.mon.cache_pruner.clock = lambda: self.now

    def tearDown(self) -> None:
        if self.mon.cache_pruner is not None:
            self.mon.cache_pruner.join(30.0)
        self._env.stop()
        self.store.close()
        super().tearDown()

    def run_monitor(self) -> str:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(self.mon.run(once=True), 0)
        return err.getvalue()

    def alerts(self) -> list[dict]:
        return [a for a in self.store.list_alerts(open_only=False) if a["kind"] == KIND]

    def test_monitor_keeps_its_caches_under_the_cap_and_alerts_once_when_it_cannot(self) -> None:
        self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        self.entry("c.olean", 3)
        err = self.run_monitor()
        self.assertEqual(self.left(), ["b.olean", "c.olean"])
        self.assertIn(f"Lake cache {self.cache}: 0.0 GiB", err)
        self.assertIn(f"Lake cache {self.tmp / 'gone'}: not pruned: no such directory", err)  # and no crash
        log = (self.cfg.logs_dir / "lake-cache-prune.log").read_text()
        self.assertIn(str(self.cache / "artifacts" / "a.olean"), log)
        self.assertEqual(self.alerts(), [])

        # Every 10 minutes, not every check.
        self.entry("d.olean", 4)
        self.run_monitor()
        self.assertEqual(self.left(), ["b.olean", "c.olean", "d.olean"])
        self.now += cache_prune.PRUNE_EVERY_S
        self.run_monitor()
        self.assertEqual(self.left(), ["c.olean", "d.olean"])

        # Over the cap with everything left in use: one alert, mailed once, however many runs.
        for name in ("c.olean", "d.olean"):
            os.link(self.cache / "artifacts" / name, self.tree / name)
        self.entry("e.olean", 5, linked=True)
        for _ in range(3):
            self.now += cache_prune.PRUNE_EVERY_S
            self.run_monitor()
        self.assertEqual(self.left(), ["c.olean", "d.olean", "e.olean"])
        alerts = self.alerts()
        self.assertEqual([(a["dedup_key"], a["resolved_at"]) for a in alerts], [(f"{KIND}:{self.cache}", None)])
        self.assertIn("in use", alerts[0]["detail"])
        mail = [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "alert" and KIND in m["subject"]]
        self.assertEqual(len(mail), 1)

        # The trees go: the next run meets the cap and resolves it.
        for name in ("c.olean", "d.olean", "e.olean"):
            os.unlink(self.tree / name)
        self.now += cache_prune.PRUNE_EVERY_S
        self.run_monitor()
        self.assertEqual(self.left(), ["d.olean", "e.olean"])
        self.assertIsNotNone(self.alerts()[0]["resolved_at"])

    def test_the_walk_runs_off_the_monitor_check(self) -> None:
        self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        self.entry("c.olean", 3)
        started, release = mock.MagicMock(), __import__("threading").Event()
        real = cache_prune.prune

        def slow(*a: object, **k: object) -> cache_prune.PruneResult:
            started()
            release.wait(30.0)
            return real(*a, **k)  # type: ignore[arg-type]

        with mock.patch.object(cache_prune, "prune", slow), contextlib.redirect_stderr(io.StringIO()):
            t = time.monotonic()
            self.mon.check_once()  # starts the run and returns while it walks
            self.mon.check_once()
            self.assertLess(time.monotonic() - t, 10.0)
            self.assertEqual(self.left(), ["a.olean", "b.olean", "c.olean"])
            release.set()
            self.mon.cache_pruner.join(30.0)  # type: ignore[union-attr]
        self.assertTrue(started.called)
        self.assertEqual(self.left(), ["b.olean", "c.olean"])

    def test_bad_configuration_is_refused(self) -> None:
        for key, value in (("lake_caches", "/x"), ("lake_cache_cap_gib", -1)):
            cfg = load_config(home=self.home, allow_unsafe_fs=True)
            cfg.monitor.update({"lake_caches": [str(self.cache)], key: value})
            with self.assertRaises(UsageError):
                TeamMonitor(self.store, cfg, mem_alert_gib=0.0)


class TestWorkerPrunesItsCache(CacheCase):
    def setUp(self) -> None:
        super().setUp()
        self.cfg = load_config(home=self.tmp / "home")
        self.store = LocalStore(self.cfg)
        self.worker = QueueWorker(
            self.store, worker_config(self.cfg), name="mac2", queue_name="default", qcfg_override=QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5), containment=PosixPgidBackend(),
            work_home=self.tmp / "wh", checkouts_dir=self.tmp / "wh" / "checkouts", cache_dirs=[str(self.cache)], cache_cap_gib=150 / cache_prune.GIB,
        )
        assert self.worker.cache_pruner is not None
        self.worker.cache_pruner.clock = lambda: self.now

    def tearDown(self) -> None:
        if self.worker.cache_pruner is not None:
            self.worker.cache_pruner.join(30.0)
        self.worker._release_lock()
        self.store.close()
        super().tearDown()

    def heartbeats(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()):
            self.worker.tick()  # starts the run when due and returns while it walks
            self.worker.cache_pruner.join(30.0)  # type: ignore[union-attr]
            self.worker.tick()  # the next heartbeat records it

    def alerts(self) -> list[dict]:
        return [a for a in self.store.list_alerts(open_only=False) if a["kind"] == KIND]

    def test_worker_publishes_last_prune(self) -> None:
        self.entry("a.olean", 1)
        self.entry("b.olean", 2)
        self.heartbeats()
        self.worker.tick()  # retain the result between passes
        state = self.store.get_queue_meta("default", "worker:mac2:state")
        result, = state["cache_prune"]
        self.assertGreater(result["at"], 0)
        self.assertEqual(result, {
            "cache": str(self.cache), "at": result["at"], "size_gib": 100 / cache_prune.GIB,
            "cap_gib": 150 / cache_prune.GIB, "removed": 1, "freed_gib": 100 / cache_prune.GIB,
            "error": None,
        })
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(queue_cli(["--home", str(self.cfg.home), "workers"]), 0)
        self.assertIn("removed 1", out.getvalue())
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(queue_cli(["--home", str(self.cfg.home), "--json", "workers"]), 0)
        self.assertEqual(json.loads(out.getvalue())["workers"][0]["cache_prune"], [result])

    def test_worker_prunes_its_cache_dir_and_alerts_once_when_it_cannot(self) -> None:
        self.entry("a.olean", 1)
        self.entry("b.olean", 2, linked=True)
        self.heartbeats()
        self.assertEqual(self.left(), ["b.olean"])  # a went; b is linked
        self.assertEqual(self.alerts(), [])
        self.assertIn("a.olean", (self.cfg.logs_dir / "lake-cache-prune-mac2.log").read_text())

        self.entry("c.olean", 3, linked=True)
        for _ in range(2):
            self.now += cache_prune.PRUNE_EVERY_S
            self.heartbeats()
        alerts = self.alerts()
        self.assertEqual([(a["dedup_key"], a["resolved_at"]) for a in alerts], [(f"{KIND}:mac2:{self.cache}", None)])
        self.assertIn("on mac2", alerts[0]["detail"])

        os.unlink(self.tree / "c.olean")
        self.now += cache_prune.PRUNE_EVERY_S
        self.heartbeats()
        self.assertEqual(self.left(), ["b.olean"])
        self.assertIsNotNone(self.alerts()[0]["resolved_at"])


if __name__ == "__main__":
    unittest.main()
