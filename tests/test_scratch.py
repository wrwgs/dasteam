# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Scratch trees: owned by name, held once when a sub-agent ends with some left, named when a
member retires, and reported to whoever answers for them once their owner has ended."""

from __future__ import annotations

import contextlib
import io
import os
import shutil
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from dasteam import scratch
from dasteam.adapters.subagent_hook import evaluate_subagent_stop
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.queue.manifest import single_shard_manifest
from dasteam.scratch import size as scratch_size
from dasteam.store.db import LocalStore


class TestScratch(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.home, self.root = base / "dasteam", base / "scratch"
        self.home.mkdir()
        self.root.mkdir()
        (self.home / "config.toml").write_text(f'[scratch]\nroot = "{self.root}"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], role="manager", status="managing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="coding")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def tree(self, *names: str) -> None:
        for n in names:
            (self.root / n).mkdir()

    def file(self, rel: str, kib: int) -> None:
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(os.urandom(kib << 10))

    def big(self, *names: str) -> None:
        """Trees over the floor, which `small_floor` lowers."""
        for n in names:
            self.file(f"{n}/build/out", 512)

    def small_floor(self) -> None:
        p = mock.patch("dasteam.scratch.size.FLOOR_BYTES", 256 << 10)
        p.start()
        self.addCleanup(p.stop)

    def monitor(self) -> TeamMonitor:
        self.cfg.monitor["disk_alert_gib"] = 0
        return TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9, member_idle_s=0,
                           task_stuck_s=0, stall_s=0, subagent_idle_s=0, scratch_grace_s=0)

    def orphan_alerts(self, mon: TeamMonitor) -> list[dict]:
        """The open alerts once the trees are measured: a check, the measurement it starts, a check."""
        with contextlib.redirect_stderr(io.StringIO()):
            mon.check_once()
            for t in threading.enumerate():
                if t.name == "scratch-sizes":
                    t.join()
            mon.check_once()
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "scratch_orphans"]

    def msg(self, *argv: str) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, err.getvalue()

    def test_owner_is_the_longest_fitting_name(self) -> None:
        names = ["hector", "hector.fix", "hector-2"]
        self.assertEqual(scratch.owner("Hector-parser", names), "hector")
        self.assertEqual(scratch.owner("Hector.fix-tests", names), "hector.fix")
        self.assertEqual(scratch.owner("Hector.fixer", names), "hector")  # a finished sub-agent's
        self.assertEqual(scratch.owner("Hector-2-build", names), "hector-2")
        self.assertIsNone(scratch.owner("Hectorine", names))

    def test_a_subagent_is_held_once_while_its_trees_are_left(self) -> None:
        self.store.join_session(session_id="agent-1", agent="Hector.fix", topics=[], status="fixing")
        self.tree("Hector.fix-a", "Hector.fix-b", "Hector-own")
        out = evaluate_subagent_stop({"agent_id": "agent-1"}, self.cfg)
        self.assertEqual(out["decision"], "block")
        self.assertIn("Hector.fix-a, Hector.fix-b.", out["reason"])
        self.assertNotIn("Hector-own", out["reason"])
        self.assertEqual(self.store.get_session(session_id="agent-1")["state"], "active")
        # Held once only: the next stop removes it, trees or not.
        self.assertIsNone(evaluate_subagent_stop({"agent_id": "agent-1"}, self.cfg))
        self.assertIsNone(self.store.get_session(session_id="agent-1"))

        # A tree a queued job uses is not the sub-agent's to remove. The job itself keeps the
        # sub-agent registered (`test_subagent_hold`); with that off, the trees are all that is checked.
        self.store.join_session(session_id="agent-2", agent="Hector.run", topics=[], status="running")
        self.tree("Hector.run-gate")
        manifest = single_shard_manifest(cmd=["true"], cwd=self.root / "Hector.run-gate" / "src", no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="q", who="Hector.run", team="t", prio="medium",
                              label="gate", manifest=manifest)
        self.assertIsNone(evaluate_subagent_stop({"agent_id": "agent-2"}, self.cfg))
        self.assertEqual(self.store.get_session(session_id="agent-2")["state"], "active")
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(evaluate_subagent_stop({"agent_id": "agent-2"}, self.cfg))
        self.assertIsNone(self.store.get_session(session_id="agent-2"))

    def test_retiring_names_the_trees_kept(self) -> None:
        self.tree("Hector-wip", "Hector-old")
        rc, err = self.msg("retire", "--as", "Hector", "landed")
        self.assertEqual(rc, 64)
        self.assertIn("Hector-old, Hector-wip", err)
        self.assertEqual(self.msg("status", "--as", "Hector", "[DONE] landed")[0], 64)
        self.assertEqual(self.msg("retire", "--as", "Hector", "--keep", "Hector-gone", "landed")[0], 64)
        (self.root / "Hector-old").rmdir()
        self.assertEqual(self.msg("retire", "--as", "Hector", "--keep", "Hector-wip", "landed")[0], 0)
        sess = self.store.get_session(session_id="h")
        self.assertEqual((sess["state"], sess["status"]), ("done", "[DONE] landed (kept: Hector-wip)"))

    def test_retiring_keeps_by_name_or_path_and_ignores_loose_files(self) -> None:
        self.tree("Hector-wip", "Hector-evidence", "Hector-old")
        (self.root / "Hector-notes.json").write_text("{}", encoding="utf-8")  # a file is nobody's tree
        rc, err = self.msg("retire", "--as", "Hector", "--keep", str(self.root / "Hector-wip") + "/", "landed")
        self.assertEqual(rc, 64)  # the refusal gives the command that keeps everything left
        self.assertIn('`msg retire --keep Hector-wip,Hector-evidence,Hector-old "outcome"`', err)
        self.assertIn('`msg retire --keep-all "outcome"`', err)
        rc, err = self.msg("retire", "--as", "Hector", "--keep", "Hector-nope", "landed")
        self.assertIn("its trees: Hector-evidence, Hector-old, Hector-wip", err)
        (self.root / "Hector-old").rmdir()
        self.assertEqual(self.msg("retire", "--as", "Hector", "--keep", str(self.root / "Hector-wip"),
                                  "--keep", "Hector-evidence", "landed")[0], 0)
        self.assertEqual(self.store.get_session(session_id="h")["status"],
                         "[DONE] landed (kept: Hector-wip, Hector-evidence)")

    def test_retiring_with_keep_all_keeps_every_owned_tree(self) -> None:
        self.tree("Hector-wip", "Hector-evidence", "Hector.fix-a", "Priam-own")
        err = io.StringIO()
        with contextlib.redirect_stderr(err), self.assertRaises(SystemExit) as cm:  # exclusive with --keep
            msg_cli(["--home", str(self.home), "retire", "--as", "Hector", "--keep-all", "--keep", "Hector-wip", "landed"])
        self.assertEqual(cm.exception.code, 64)
        self.assertIn("not allowed with argument", err.getvalue())
        self.assertEqual(self.msg("leave", "--as", "Hector", "--keep-all")[0], 64)  # only when retiring
        self.assertEqual(self.store.get_session(session_id="h")["state"], "active")

        # A sub-agent keeps its own trees, not its parent's; one without trees retires as usual.
        self.store.join_session(session_id="agent-1", agent="Hector.fix", topics=[], status="fixing")
        self.store.join_session(session_id="agent-2", agent="Hector.run", topics=[], status="running")
        self.assertEqual(self.msg("retire", "--as", "Hector.fix", "--keep-all", "fixed")[0], 0)
        self.assertEqual(self.msg("retire", "--as", "Hector.run", "--keep-all", "ran")[0], 0)
        self.assertEqual(self.store.status_history(agent="Hector.fix")[-1]["status"], "[DONE] fixed (kept: Hector.fix-a)")
        self.assertEqual(self.store.status_history(agent="Hector.run")[-1]["status"], "[DONE] ran")

        # A member keeps its own trees and those of its finished sub-agents, as `--keep` would name them.
        self.assertEqual(self.msg("retire", "--as", "Hector", "--keep-all", "landed")[0], 0)
        self.assertEqual(self.store.get_session(session_id="h")["status"],
                         "[DONE] landed (kept: Hector-evidence, Hector-wip, Hector.fix-a)")
        self.assertEqual(scratch.entries(self.root), ["Hector-evidence", "Hector-wip", "Hector.fix-a", "Priam-own"])

    def test_monitor_reports_trees_that_outlived_their_owner(self) -> None:
        self.small_floor()
        mon = self.monitor()
        self.store.join_session(session_id="agent-1", agent="Hector.fix", topics=[], status="fixing")
        self.big("Hector.fix-a", "Hector.gone-b", "Hector-own", "Priam-own", "unowned")

        def alerts() -> dict[str, str]:
            return {a["dedup_key"]: a["detail"] for a in self.orphan_alerts(mon)}

        found = alerts()
        self.assertEqual(list(found), ["scratch_orphans:hector"])  # only the finished sub-agent's tree
        self.assertIn("1 scratch trees", found["scratch_orphans:hector"])
        self.assertIn("Hector.gone-b", found["scratch_orphans:hector"])
        mail = [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "alert"]
        self.assertEqual(mail[-1]["to"], ["Hector"])  # the member who answers for them, not the managers

        shutil.rmtree(self.root / "Hector.gone-b")
        self.assertEqual(alerts(), {})  # resolved once removed

        # A retired member's trees: its team's managers are told.
        self.store.leave_session(session_id="agent-1")
        self.store.leave_session(session_id="h", done_status="landed")
        found = alerts()
        self.assertIn("Hector-own", found["scratch_orphans:hector"])
        self.assertIn("Hector.fix-a", found["scratch_orphans:hector"])
        mail = [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "alert"]
        self.assertEqual(mail[-1]["to"], ["Priam"])

    def test_a_dismissal_covers_the_trees_it_listed(self) -> None:
        self.small_floor()
        mon = self.monitor()
        self.big("Hector.gone-a", "Hector.gone-b")

        def check() -> list[dict]:
            return self.orphan_alerts(mon)

        def mails() -> int:
            return sum(1 for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "alert")

        (first,) = check()
        self.assertEqual(first["items"], ["Hector.gone-a", "Hector.gone-b"])
        self.store.dismiss_alert(first["id"])
        sent = mails()
        shutil.rmtree(self.root / "Hector.gone-a")
        self.assertEqual([a["id"] for a in check()], [first["id"]])  # fewer trees: still the dismissed one
        self.assertEqual(mails(), sent)
        self.big("Hector.gone-c")
        (second,) = check()  # a tree it did not cover: alerts again
        self.assertNotEqual(second["id"], first["id"])
        self.assertEqual((second["items"], second["dismissed_at"]), (["Hector.gone-b", "Hector.gone-c"], None))
        self.assertEqual(mails(), sent + 1)

    def test_small_remains_are_not_a_finding(self) -> None:
        # What is left of a tree whose checkouts were removed: seed metadata, a probe, notes.
        self.file("Hector.gone-pair/.seed/seed.json", 1)
        self.file("Hector.gone-pair/probe.txt", 40)
        self.tree("Hector.gone-empty")
        self.assertEqual(self.orphan_alerts(self.monitor()), [])
        self.assertEqual([m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "alert"], [])

    def test_the_alert_names_large_trees_with_their_size_and_counts_the_small(self) -> None:
        self.small_floor()
        mon = self.monitor()
        self.big("Hector.gone-a")
        self.file("Hector.gone-b/build/out", 2048)
        self.file("Hector.gone-c/notes", 40)
        self.tree("Hector.gone-d")
        (alert,) = self.orphan_alerts(mon)
        self.assertEqual(alert["items"], ["Hector.gone-a", "Hector.gone-b"])
        self.assertRegex(alert["detail"], r"^2 scratch trees .*: Hector\.gone-b \(2\.\d+?M\), Hector\.gone-a \(5\d\d\.\dK\)\. "
                                          r"Small remains: 2 folders, total \d+\.\dK\. Remove those nobody needs")

        # Emptied, not removed: measured again when due, the trees are findings no more.
        for name in ("Hector.gone-a", "Hector.gone-b"):
            shutil.rmtree(self.root / name / "build")
        self.assertEqual(len(self.orphan_alerts(mon)), 1)
        mon.scratch_sizes.every_s = 0
        self.assertEqual(self.orphan_alerts(mon), [])

    def test_tree_size_counts_an_inode_once_and_follows_no_link(self) -> None:
        self.file("a/data", 512)
        self.file("b/data", 2048)
        one = scratch_size.tree_size(self.root / "a")
        self.assertGreaterEqual(one, 512 << 10)
        os.link(self.root / "a/data", self.root / "a/again")
        os.symlink(self.root / "b", self.root / "a/link")
        self.assertLess(scratch_size.tree_size(self.root / "a"), one + (64 << 10))
        self.assertEqual(scratch_size.tree_size(self.root / "gone"), 0)

    def test_grace_period(self) -> None:
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9, member_idle_s=0,
                          task_stuck_s=0, stall_s=0, subagent_idle_s=0)
        self.tree("Hector.gone-b")
        with contextlib.redirect_stderr(io.StringIO()):
            mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts(open_only=True) if a["kind"] == "scratch_orphans"], [])

    def test_orphans_skips_symlink_aliases_to_live_trees(self) -> None:
        self.small_floor()
        mon = self.monitor()
        self.store.join_session(session_id="d", agent="Dead", topics=["t"], status="done")
        self.store.leave_session(session_id="d", done_status="done")
        self.store.join_session(session_id="s", agent="Hector.live", topics=[], status="working")

        # Live targets
        self.big("Hector-review-exit", "Priam-shared", "Hector.live-work")
        # Dead/unowned targets
        self.big("Hector.gone-real", "Dead-tree", "unowned-dir")
        outside = Path(self.tmp.name) / "outside"
        outside.mkdir()
        (outside / "data").write_bytes(os.urandom(512 << 10))

        # Symlinks to live member trees (absolute, relative, chain, subdir, another live member, active sub-agent)
        (self.root / "Hector.review-exit").symlink_to(self.root / "Hector-review-exit")
        os.symlink("Hector-review-exit", self.root / "Hector.review-rel")
        os.symlink("Hector.review-exit", self.root / "Hector.review-chain")
        (self.root / "Hector.review-sub").symlink_to(self.root / "Hector-review-exit" / "build")
        (self.root / "Hector.to-priam").symlink_to(self.root / "Priam-shared")
        (self.root / "Hector.to-sub").symlink_to(self.root / "Hector.live-work")

        # Symlinks that MUST stay counted as orphans
        (self.root / "Hector.to-dead").symlink_to(self.root / "Dead-tree")
        (self.root / "Hector.to-gone").symlink_to(self.root / "Hector.gone-real")
        (self.root / "Hector.to-unowned").symlink_to(self.root / "unowned-dir")
        (self.root / "Hector.outside").symlink_to(outside)
        (self.root / "Hector.self-root").symlink_to(self.root)

        # Dangling link: _is_live_alias returns False (entries() does not yield broken links)
        (self.root / "Hector.dangling").symlink_to(self.root / "Hector.missing")
        states = {a["agent"]: a for a in self.store.agent_states()}
        self.assertFalse(scratch._is_live_alias(self.root, self.root.resolve(), "Hector.dangling", states))

        found = scratch.orphans(self.store, self.root)
        self.assertEqual(
            found["hector"],
            [
                "Hector.gone-real",
                "Hector.outside",
                "Hector.self-root",
                "Hector.to-dead",
                "Hector.to-gone",
                "Hector.to-unowned",
            ],
        )
        self.assertEqual(found["dead"], ["Dead-tree"])

        # Monitor alert names only the real orphans and non-live symlinks, not the live aliases.
        alerts = {a["dedup_key"]: a["items"] for a in self.orphan_alerts(mon)}
        self.assertEqual(
            alerts["scratch_orphans:hector"],
            [
                "Hector.gone-real",
                "Hector.outside",
                "Hector.self-root",
                "Hector.to-dead",
                "Hector.to-gone",
                "Hector.to-unowned",
            ],
        )

        # Once Hector retires (`done`), aliases to Hector-review-exit become orphans too.
        self.store.leave_session(session_id="s")
        self.store.leave_session(session_id="h", done_status="landed")
        after = scratch.orphans(self.store, self.root)["hector"]
        self.assertIn("Hector-review-exit", after)
        self.assertIn("Hector.review-exit", after)
        self.assertIn("Hector.review-rel", after)
        self.assertIn("Hector.review-chain", after)
        self.assertNotIn("Hector.to-priam", after)  # Priam is still live


if __name__ == "__main__":
    unittest.main()
