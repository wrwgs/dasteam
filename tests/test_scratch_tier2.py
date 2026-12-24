# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Synthetic tier-2 whole-tree controls. Only disposable repositories and trees are removed."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.scratch import clean as scratch_clean, report as scratch_report
from dasteam.config import load_config
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore


def _write(path: Path, data: bytes | str = b"x") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data.encode() if isinstance(data, str) else data)
    return path


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "init.defaultBranch=main", *args],
        cwd=cwd, capture_output=True, text=True, check=True)
    return result.stdout.strip()


class _ScratchTier2Base(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.home, self.root = self.base / "dasteam", self.base / "scratch"
        self.home.mkdir()
        self.root.mkdir()
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "GIT_"))}
        env.update({"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"})
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.configure()
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], status="coding")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="coding")

        self.remote = self.base / "remote.git"
        _git(self.base, "init", "-q", "--bare", str(self.remote))
        seed = self.base / "seed"
        seed.mkdir()
        _git(seed, "init", "-q")
        _write(seed / "README", "landed\n")
        _write(seed / ".gitignore", ".lake/\n")
        _write(seed / "lakefile.toml", "")
        _git(seed, "add", "-A")
        _git(seed, "commit", "-q", "-m", "base")
        _git(seed, "push", "-q", str(self.remote), "main")
        self.repo = self.base / "repo"
        _git(self.base, "clone", "-q", str(self.remote), str(self.repo))
        self.plan_no = 0

    def configure(self, *, archive: bool = False) -> None:
        extra = f'archive = "{self.base / "archive"}"\n' if archive else ""
        (self.home / "config.toml").write_text(
            f'[scratch]\nroot = "{self.root}"\nanswerer = "Heimdall"\n{extra}', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)

    def tearDown(self) -> None:
        self.store.close()
        self._env.stop()
        self.tmp.cleanup()

    def msg(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def worktree(self, tree: str, *, branch: str | None = None) -> Path:
        path = self.root / tree
        _git(self.repo, "worktree", "add", "-q", *(["-b", branch] if branch else ["--detach"]),
             str(path), "origin/main")
        return path

    def clone(self, tree: str) -> Path:
        path = self.root / tree
        _git(self.base, "clone", "-q", str(self.remote), str(path))
        return path

    def commit(self, path: Path, name: str = "work") -> str:
        _write(path / f"{name}.txt", name)
        _git(path, "add", "-A")
        _git(path, "commit", "-q", "-m", name)
        return _git(path, "rev-parse", "HEAD")

    def plan(self, *, age: str = "0s", owner: str = "Priam", refresh: bool = True) -> dict:
        if refresh:
            scratch_report.refresh(self.cfg)
        self.plan_no += 1
        out = self.base / f"plan-{self.plan_no}.json"
        rc, _stdout, stderr = self.msg("scratch", "plan", "--tier", "2", "--as", "Priam",
                                       "--owner", owner, "--min-age", age, "--out", str(out))
        self.assertEqual(rc, 0, stderr)
        return json.loads(out.read_text())

    def apply(self, plan: dict) -> list[dict]:
        self.plan_no += 1
        path = self.base / f"apply-{self.plan_no}.json"
        path.write_text(json.dumps(plan))
        before = self.home / "logs" / "scratch-clean.jsonl"
        old = before.read_text().splitlines() if before.exists() else []
        rc, _stdout, stderr = self.msg("scratch", "apply", str(path), "--as", "Priam")
        self.assertEqual(rc, 0, stderr)
        lines = before.read_text().splitlines()
        return [json.loads(line) for line in lines[len(old):]]


class TestScratchTier2Facts(_ScratchTier2Base):
    def test_recorded_checkout_facts_outside_preservation_are_scan_bookkeeping_only(self) -> None:
        # A new checkout fact fails this pin: decide whether preservation rests on it (then add it to
        # PRESERVATION_FACTS) and bump CHECKOUT_FACTS_VERSION so that older snapshots are rescanned.
        path = self.worktree("Priam-facts", branch="landed")
        [checkout] = scratch_report.scan_tree(path, self.cfg)["checkouts"]
        self.assertEqual(set(checkout) - set(scratch_clean.PRESERVATION_FACTS), {"key", "remotes"})
        self.assertEqual(scratch_report.CHECKOUT_FACTS_VERSION, 1)
        with self.assertRaises(AssertionError):
            scratch_clean._PreservationFacts(checkout).get("key")


@unittest.skipUnless(
    scratch_report.processes_visible(),
    "dasteam scratch tier-2 plan/apply refuse where /proc processes cannot be listed",
)
class TestLinuxScratchTier2(_ScratchTier2Base):
    def test_landed_worktree_uses_git_remove_keeps_its_branch_and_is_idempotent(self) -> None:
        path = self.worktree("Priam-landed", branch="landed")
        _write(path / ".lake" / "build" / "artifact", "reproducible")
        plan = self.plan()
        self.assertEqual([item["tree"] for item in plan["items"]], ["Priam-landed"])
        self.assertEqual(plan["items"][0]["path"], ".")
        self.assertGreater(plan["items"][0]["bytes"], 0)
        [first] = self.apply(plan)
        self.assertEqual(first["status"], "removed", first)
        self.assertFalse(path.exists())
        self.assertNotIn(str(path), _git(self.repo, "worktree", "list", "--porcelain"))
        # the branch lives in the owner's repository: it is never deleted
        self.assertEqual(_git(self.repo, "rev-parse", "refs/heads/landed"), _git(self.repo, "rev-parse", "origin/main"))
        [second] = self.apply(plan)
        self.assertEqual((second["status"], second["reason"]), ("skipped", "already absent"))

    def test_build_output_only_tree_uses_secure_whole_tree_removal(self) -> None:
        path = self.root / "Priam-output"
        tag = _write(path / "CACHEDIR.TAG", scratch_report.CACHEDIR_SIGNATURE + b"\n")
        _write(path / "nested" / "artifact", "reproducible")
        outside = _write(self.base / "outside" / "keep")
        os.symlink(outside.parent, path / "nested" / "link")
        [item] = self.plan()["items"]
        self.assertEqual(item["rule"], "build-output-only")
        [result] = self.apply(self.plan())
        self.assertEqual(result["status"], "removed", result)
        self.assertFalse(path.exists())
        self.assertTrue(outside.exists())
        self.assertTrue(tag)

    def test_pushed_unmerged_branch_needs_no_bundle_and_remote_retains_tip(self) -> None:
        path = self.worktree("Priam-pushed", branch="feature")
        head = self.commit(path)
        _git(path, "push", "-q", "origin", "feature")
        [item] = self.plan()["items"]
        self.assertEqual(item["archives"], [])
        [result] = self.apply(self.plan())
        self.assertEqual(result["status"], "removed", result)
        self.assertFalse(path.exists())
        self.assertEqual(_git(self.repo, "rev-parse", "origin/feature"), head)
        self.assertEqual(_git(self.repo, "rev-parse", "refs/heads/feature"), head)

    def pushed(self, tree: str, branch: str = "feature") -> tuple[Path, str]:
        path = self.worktree(tree, branch=branch)
        head = self.commit(path)
        _git(path, "push", "-q", "origin", branch)
        return path, head

    def test_stale_tracking_ref_after_server_branch_deleted_needs_a_bundle(self) -> None:
        path, head = self.pushed("Priam-gone")
        _git(self.remote, "update-ref", "-d", "refs/heads/feature")  # deleted after the last fetch
        self.assertEqual(_git(self.repo, "rev-parse", "origin/feature"), head)  # the tracking ref is stale
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("gone from the server", blocked["excluded"][0]["reason"])
        self.configure(archive=True)
        [item] = self.plan()["items"]
        self.assertEqual(item["rule"], "verified-bundle")
        self.assertEqual(len(item["archives"]), 1)

    def test_stale_tracking_ref_after_server_branch_moved_needs_a_bundle(self) -> None:
        path, head = self.pushed("Priam-moved")
        other = self.base / "other"
        _git(self.base, "clone", "-q", str(self.remote), str(other))
        _git(other, "checkout", "-q", "-B", "feature", "origin/main")
        self.commit(other, "rewritten")
        _git(other, "push", "-q", "--force", "origin", "feature")
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("moved on the server", blocked["excluded"][0]["reason"])
        self.configure(archive=True)
        [item] = self.plan()["items"]
        self.assertEqual(item["rule"], "verified-bundle")
        [result] = self.apply(self.plan())
        self.assertEqual(result["status"], "removed", result)
        self.assertEqual(_git(self.repo, "rev-parse", "refs/heads/feature"), head)

    def test_unreachable_remote_needs_a_bundle(self) -> None:
        path, _head = self.pushed("Priam-offline")
        _git(self.repo, "remote", "set-url", "origin", str(self.base / "no-such-server.git"))
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("cannot be reached", blocked["excluded"][0]["reason"])
        self.configure(archive=True)
        [item] = self.plan()["items"]
        self.assertEqual(item["rule"], "verified-bundle")

    def test_server_change_between_plan_and_apply_blocks_a_remote_preserved_removal(self) -> None:
        path, _head = self.pushed("Priam-late")
        plan = self.plan()
        self.assertEqual([item["rule"] for item in plan["items"]], ["preserved-remotes"])
        _git(self.remote, "update-ref", "-d", "refs/heads/feature")
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "skipped", result)
        self.assertIn("gone from the server", result["reason"])
        self.assertTrue(path.exists())

    def landed_clone_with_side_branch(self, tree: str) -> tuple[Path, str]:
        path = self.clone(tree)  # HEAD (main) is landed; the side branch is on no remote
        _git(path, "checkout", "-q", "-b", "side")
        head = self.commit(path, "side")
        _git(path, "checkout", "-q", "main")
        return path, head

    def test_landed_clone_head_with_unpushed_side_branch_is_never_removed_bare(self) -> None:
        path, _side = self.landed_clone_with_side_branch("Priam-side")
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("not confirmed on a server", blocked["excluded"][0]["reason"])
        self.assertIn("archive", blocked["excluded"][0]["reason"])
        self.assertTrue(path.exists())

    def test_bundle_of_a_clone_holds_every_branch_not_only_head(self) -> None:
        path, side = self.landed_clone_with_side_branch("Priam-side-bundle")
        _git(path, "checkout", "-q", "-b", "second")
        second = self.commit(path, "second")
        _git(path, "checkout", "-q", "main")
        self.configure(archive=True)
        plan = self.plan()
        [item] = plan["items"]
        self.assertEqual(item["rule"], "verified-bundle")
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "removed", result)
        self.assertFalse(path.exists())
        restored = self.base / "restored-all"
        _git(self.base, "clone", "-q", item["archives"][0]["bundle"], str(restored))
        self.assertEqual(_git(restored, "rev-parse", "refs/remotes/origin/side"), side)
        self.assertEqual(_git(restored, "rev-parse", "refs/remotes/origin/second"), second)

    def landed_clone_with_pushed_side_branch(self, tree: str) -> tuple[Path, str]:
        path, side = self.landed_clone_with_side_branch(tree)
        _git(path, "push", "-q", "origin", "side")  # HEAD (main) landed, the side branch tracked
        return path, side

    def test_landed_clone_with_side_branch_confirmed_on_the_server_is_removable(self) -> None:
        path, _side = self.landed_clone_with_pushed_side_branch("Priam-landed-side")
        plan = self.plan()
        [item] = plan["items"]
        self.assertEqual((item["created_verdict"], item["rule"], item["archives"]), ("landed", "landed", []))
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "removed", result)
        self.assertFalse(path.exists())

    def test_landed_clone_with_stale_side_branch_is_never_removed_bare(self) -> None:
        path, side = self.landed_clone_with_pushed_side_branch("Priam-landed-stale")
        _git(self.remote, "update-ref", "-d", "refs/heads/side")  # deleted after the last fetch
        self.assertEqual(_git(path, "rev-parse", "origin/side"), side)  # the tracking ref is stale
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("gone from the server", blocked["excluded"][0]["reason"])
        self.assertTrue(path.exists())
        self.configure(archive=True)
        [item] = self.plan()["items"]
        self.assertEqual((item["created_verdict"], item["rule"], len(item["archives"])),
                         ("landed", "verified-bundle", 1))

    def test_landed_clone_with_force_pushed_side_branch_is_never_removed_bare(self) -> None:
        path, _side = self.landed_clone_with_pushed_side_branch("Priam-landed-moved")
        other = self.base / "other"
        _git(self.base, "clone", "-q", str(self.remote), str(other))
        _git(other, "checkout", "-q", "-B", "side", "origin/main")
        self.commit(other, "rewritten")
        _git(other, "push", "-q", "--force", "origin", "side")
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("moved on the server", blocked["excluded"][0]["reason"])
        self.assertTrue(path.exists())

    def test_landed_clone_side_branch_deleted_between_plan_and_apply_blocks_removal(self) -> None:
        path, _side = self.landed_clone_with_pushed_side_branch("Priam-landed-late")
        plan = self.plan()
        self.assertEqual([item["rule"] for item in plan["items"]], ["landed"])
        _git(self.remote, "update-ref", "-d", "refs/heads/side")
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "skipped", result)
        self.assertIn("gone from the server", result["reason"])
        self.assertTrue(path.exists())

    def test_clone_with_a_stash_is_never_removed(self) -> None:
        path = self.clone("Priam-stash")
        _write(path / "README", "changed\n")
        _git(path, "stash", "-q")
        self.configure(archive=True)
        plan = self.plan()
        self.assertEqual(plan["items"], [])
        self.assertTrue(path.exists())

    def test_clone_branches_are_each_checked_on_the_server(self) -> None:
        path = self.clone("Priam-clone")
        _git(path, "checkout", "-q", "-b", "side")
        self.commit(path, "side")
        _git(path, "push", "-q", "origin", "side")
        [item] = self.plan()["items"]
        self.assertEqual(item["rule"], "preserved-remotes")
        _git(self.remote, "update-ref", "-d", "refs/heads/side")
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("gone from the server", blocked["excluded"][0]["reason"])

    def test_unpushed_unmerged_branch_requires_verified_restore_and_second_apply_is_idempotent(self) -> None:
        path = self.worktree("Priam-archived", branch="feature")
        head = self.commit(path)
        blocked = self.plan()
        self.assertEqual(blocked["items"], [])
        self.assertIn("archive", blocked["excluded"][0]["reason"])

        self.configure(archive=True)
        plan = self.plan()
        [item] = plan["items"]
        self.assertEqual(len(item["archives"]), 1)
        self.assertEqual(item["rule"], "verified-bundle")
        [first] = self.apply(plan)
        self.assertEqual(first["status"], "removed", first)
        self.assertFalse(path.exists())
        bundle = Path(item["archives"][0]["bundle"])
        metadata = Path(item["archives"][0]["metadata"])
        record = json.loads(metadata.read_text())
        self.assertTrue(record["verified_restore"])
        self.assertEqual(record["head"], head)
        self.assertEqual(_git(self.repo, "rev-parse", "refs/heads/feature"), head)  # branch ref kept
        restored = self.base / "restored-check"
        _git(self.base, "clone", "-q", str(bundle), str(restored))
        self.assertEqual(_git(restored, "rev-parse", "refs/heads/feature"), head)
        before = metadata.read_bytes()
        [second] = self.apply(plan)
        self.assertEqual((second["status"], second["reason"]), ("skipped", "already absent"))
        self.assertEqual(metadata.read_bytes(), before)

    def test_corrupt_existing_bundle_blocks_removal(self) -> None:
        path = self.worktree("Priam-corrupt", branch="feature")
        self.commit(path)
        self.configure(archive=True)
        plan = self.plan()
        archive = plan["items"][0]["archives"][0]
        _write(Path(archive["bundle"]), "not a git bundle")
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "skipped")
        self.assertIn("bundle", result["reason"])
        self.assertTrue(path.exists())

    def test_untracked_files_cannot_be_hidden_by_a_bundle(self) -> None:
        path = self.worktree("Priam-notes", branch="feature")
        self.commit(path)
        _write(path / "notes", "only copy")
        self.configure(archive=True)
        plan = self.plan()
        self.assertEqual(plan["items"], [])
        self.assertIn("untracked", plan["excluded"][0]["reason"])

    def test_plan_rechecks_changed_head_and_open_files(self) -> None:
        path = self.worktree("Priam-live", branch="landed")
        plan = self.plan()
        self.commit(path, "after-plan")
        [changed] = self.apply(plan)
        self.assertEqual(changed["status"], "skipped")
        self.assertIn("changed", changed["reason"])
        self.assertTrue(path.exists())

        other = self.worktree("Priam-open", branch="other-landed")
        plan = self.plan()
        with (other / "README").open("rb"):
            [held] = self.apply(plan)
        self.assertEqual(held["status"], "skipped")
        self.assertIn("open", held["reason"])
        self.assertTrue(other.exists())

    def test_fetch_in_the_common_repository_between_plan_and_apply_does_not_skip(self) -> None:
        path = self.worktree("Priam-fetched", branch="landed")
        plan = self.plan()
        self.assertEqual([item["tree"] for item in plan["items"]], ["Priam-fetched"])
        other = self.base / "other"
        _git(self.base, "clone", "-q", str(self.remote), str(other))
        _git(other, "checkout", "-q", "-b", "unrelated")
        self.commit(other, "unrelated")
        _git(other, "push", "-q", "origin", "unrelated")
        _git(self.repo, "fetch", "-q", "origin")  # moves the shared repository's remote-tracking refs
        [planned] = plan["items"][0]["checkouts"]
        [live] = scratch_report.scan_tree(path, self.cfg)["checkouts"]
        self.assertNotEqual(planned["key"], live["key"])  # the scan's reuse key moved; no preservation fact did
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "removed", result)
        self.assertFalse(path.exists())

    def test_snapshot_checkout_facts_older_than_the_code_are_not_planned(self) -> None:
        path = self.worktree("Priam-old-facts", branch="landed")
        scratch_report.refresh(self.cfg)
        snapshot = scratch_report.snapshot_path(self.cfg)
        snap = json.loads(snapshot.read_text())
        for checkout in snap["trees"]["Priam-old-facts"]["checkouts"]:  # as recorded before branch_tips existed
            checkout.pop("branch_tips")
            checkout.pop("facts_version", None)
        snapshot.write_text(json.dumps(snap))
        blocked = self.plan(refresh=False)
        self.assertEqual(blocked["items"], [], blocked)
        self.assertIn("checkout facts predate the running code", blocked["excluded"][0]["reason"])
        # the next walk rescans those facts although the checkout's reuse key is unchanged
        plan = self.plan()
        [item] = plan["items"]
        self.assertEqual(item["checkouts"][0]["branch_tips"], {"landed": _git(path, "rev-parse", "HEAD")})
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "removed", result)

    def test_hardlinks_and_git_packs_do_not_refresh_age_but_ordinary_metadata_does(self) -> None:
        path = self.clone("Priam-age")
        old = 1_000_000
        for directory, dirs, files in os.walk(path, topdown=False, followlinks=False):
            for name in files:
                os.utime(Path(directory) / name, (old, old), follow_symlinks=False)
            os.utime(directory, (old, old), follow_symlinks=False)
        outside = _write(self.base / "cache" / "shared")
        linked = path / ".git" / "objects" / "shared"
        os.link(outside, linked)
        pack = _write(path / ".git" / "objects" / "pack" / "fresh.pack", "pack")
        future = time.time() + 86400
        os.utime(linked, (future, future))
        os.utime(pack, (future, future))
        plan = self.plan(age="24h")
        self.assertEqual([item["tree"] for item in plan["items"]], ["Priam-age"])
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "removed", result)

        ordinary = self.clone("Priam-age-change")
        _write(ordinary / ".git" / "description", "new metadata")
        blocked = self.plan(age="24h")
        self.assertEqual(blocked["items"], [])
        self.assertIn("younger", blocked["excluded"][0]["reason"])

    def assert_dependent_blocks(self, kind: str) -> None:
        target = self.worktree("Priam-target", branch="landed")
        _write(target / ".lake" / "archive.bundle", "bundle")
        foreign = self.root / "Hector-dependent"
        created: Path
        def add() -> None:
            nonlocal created
            if kind == "symlink":
                created = foreign / "link"
                foreign.mkdir(parents=True, exist_ok=True)
                os.symlink(target, created)
            elif kind == "alternates":
                created = _write(foreign / ".git" / "objects" / "info" / "alternates",
                                 str(target / ".lake" / "objects") + "\n")
            elif kind == "worktree":
                created = _write(foreign / ".git", "gitdir: " + str(target / ".git" / "worktrees" / "w") + "\n")
            elif kind == "worktree-host":
                created = _write(foreign / ".git" / "worktrees" / "w" / "gitdir", str(target / ".git") + "\n")
            elif kind == "bundle":
                created = _write(foreign / ".git" / "config",
                                 '[remote "origin"]\n\turl = ' + str(target / ".lake" / "archive.bundle") + "\n")
            else:
                raise AssertionError(kind)
        def remove() -> None:
            created.unlink()
        add()
        blocked = self.plan()
        self.assertEqual(blocked["items"], [], blocked)
        self.assertIn("dependent", blocked["excluded"][0]["reason"])
        remove()
        plan = self.plan()
        self.assertEqual([item["tree"] for item in plan["items"]], ["Priam-target"])
        add()
        [result] = self.apply(plan)
        self.assertEqual(result["status"], "skipped")
        self.assertIn("dependent", result["reason"])
        self.assertTrue(target.exists())

    def test_symlink_dependent_blocks_plan_and_apply(self) -> None:
        self.assert_dependent_blocks("symlink")

    def test_alternates_dependent_blocks_plan_and_apply(self) -> None:
        self.assert_dependent_blocks("alternates")

    def test_worktree_git_file_dependent_blocks_plan_and_apply(self) -> None:
        self.assert_dependent_blocks("worktree")

    def test_worktree_admin_dependent_blocks_plan_and_apply(self) -> None:
        self.assert_dependent_blocks("worktree-host")

    def test_bundle_dependent_blocks_plan_and_apply(self) -> None:
        self.assert_dependent_blocks("bundle")

    def test_clone_hosting_foreign_worktree_is_never_removed(self) -> None:
        host = self.root / "Priam-host"
        _git(self.base, "clone", "-q", str(self.remote), str(host))
        foreign = self.root / "Hector-worktree"
        _git(host, "worktree", "add", "-q", "--detach", str(foreign), "origin/main")
        plan = self.plan()
        self.assertEqual(plan["items"], [])
        self.assertIn("worktree", plan["excluded"][0]["reason"])
        self.assertTrue(host.exists())


if __name__ == "__main__":
    unittest.main()
