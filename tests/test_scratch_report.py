# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`msg scratch report`: the walk's classes and sizes (hardlinks, reflinks), git state and the
landed rules (a squash-merged PR mocked), the identifier hook, in-use, owners and the answerer.
Nothing is removed; `gh` is never called (merged PR heads are mocked)."""

from __future__ import annotations

import contextlib
import fcntl
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.scratch import report as scratch_report
from dasteam.config import load_config
from dasteam.cli import run_cli as dasteam_cli
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore

FICLONE = 0x40049409
KIB = 1024


def _git(cwd: Path, *args: str) -> str:
    r = subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "init.defaultBranch=main", *args],
                       cwd=cwd, capture_output=True, text=True, check=True)
    return r.stdout.strip()


def _write(p: Path, size: int = 8 * KIB, byte: bytes = b"x") -> Path:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(os.urandom(size) if byte == b"r" else byte * size)
    return p


def _dir_allocation(path: Path) -> int:
    """The bytes the filesystem allocates to the directories at and below `path`: none on some
    filesystems, a block each on others (ext4), so a test of sizes adds what its tree's directories take."""
    return sum(os.lstat(d).st_blocks * 512 for d, _dirs, _files in os.walk(path))


class _Base(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.home, self.root = self.base / "dasteam", self.base / "scratch"
        self.home.mkdir()
        self.root.mkdir()
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "GIT_"))}
        env.update({"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"})
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.configure()

    def configure(self, extra: str = "") -> None:
        (self.home / "config.toml").write_text(
            f'[scratch]\nroot = "{self.root}"\nanswerer = "Heimdall"\n{extra}', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)

    def tearDown(self) -> None:
        self._env.stop()
        self.tmp.cleanup()

    def scan(self, name: str, heads: dict[str, int] | None = None, previous: dict[str, Any] | None = None) -> dict[str, Any]:
        return scratch_report.scan_tree(self.root / name, self.cfg, previous, heads_of=lambda repo: heads or {})

    def verdict(self, facts: dict[str, Any], in_use: str | None = None) -> str:
        return scratch_report.verdict(facts, in_use)[0]


class TestWalk(_Base):
    def test_build_output_is_decided_by_rule_not_by_name(self) -> None:
        t = self.root / "Hector-build"
        _write(t / "out" / "CACHEDIR.TAG", 0).write_bytes(scratch_report.CACHEDIR_SIGNATURE + b"\n")
        _write(t / "out" / "debug" / "obj")
        _write(t / "pkg" / "__pycache__" / "m.pyc")
        facts = self.scan("Hector-build")
        self.assertEqual(facts["other_files"], 0)
        self.assertGreater(facts["apparent"]["build"], 0)
        self.assertEqual(scratch_report.verdict(facts, None)[0], "build-output-only")

        # `.lake` without a lakefile, `target` without Cargo.toml, a tag without the signature: not build output
        u = self.root / "Hector-loose"
        _write(u / ".lake" / "build" / "a.olean")
        _write(u / "target" / "release" / "bin")
        _write(u / "cache" / "CACHEDIR.TAG", 0).write_text("no signature")
        facts = self.scan("Hector-loose")
        self.assertEqual(facts["apparent"]["build"], 0)
        v, why = scratch_report.verdict(facts, None)
        self.assertEqual(v, "unknown")
        self.assertIn("3 other files", why)

        # beside their manifests they are
        _write(u / "lakefile.toml", 0)
        _write(u / "Cargo.toml", 0)
        facts = self.scan("Hector-loose")
        self.assertEqual(facts["apparent"]["build"], 16 * KIB + _dir_allocation(u / ".lake") + _dir_allocation(u / "target"))
        self.assertEqual(facts["other_files"], 3)  # the two manifests and the unsigned tag

    def test_hardlinks_count_once_and_links_from_outside_free_nothing(self) -> None:
        t = self.root / "Hector-links"
        a = _write(t / "a", 64 * KIB, b"r")
        os.link(a, t / "b")  # both links inside: freed once, apparent twice
        cache = self.base / "cache"
        c = _write(cache / "artifact", 32 * KIB, b"r")
        os.link(c, t / "c")  # a build cache keeps its own link
        facts = self.scan("Hector-links")
        self.assertEqual(sum(facts["apparent"].values()), (64 + 64 + 32) * KIB)
        self.assertEqual(facts["linked_elsewhere"], 32 * KIB)
        self.assertEqual(facts["frees"] + facts["shared"], 64 * KIB)

    def test_reflinked_extents_are_shared_not_freed(self) -> None:
        src = _write(self.root / "Priam-base" / "f", 256 * KIB, b"r")
        dst = self.root / "Hector-copy" / "f"
        dst.parent.mkdir()
        with open(src, "rb") as s, open(dst, "wb") as d:
            try:
                fcntl.ioctl(d.fileno(), FICLONE, s.fileno())
                cloned = True
            except OSError:  # no reflinks on this filesystem: a copy holds its own extents
                d.write(s.read())
                cloned = False
        os.sync()
        facts = self.scan("Hector-copy")
        if cloned and scratch_report.extents(str(dst)) is not None:
            self.assertEqual(facts["shared"], 256 * KIB)
            self.assertEqual(facts["frees"], 0)
        else:
            self.assertEqual(facts["frees"], 256 * KIB)

        # the extent rule itself, whatever the filesystem: shared extents are never counted as freed
        with mock.patch.object(scratch_report, "extents", return_value=[(128 * KIB, True), (128 * KIB, False)]):
            facts = self.scan("Hector-copy")
        self.assertEqual((facts["shared"], facts["frees"]), (128 * KIB, 128 * KIB))
        with mock.patch.object(scratch_report, "extents", return_value=None):  # no extent map: counted by inode
            facts = self.scan("Hector-copy")
        self.assertEqual((facts["unmapped"], facts["frees"]), (256 * KIB, 256 * KIB))

    def test_age_is_the_newest_non_build_file(self) -> None:
        t = self.root / "Hector-age"
        _write(t / "notes.txt")
        _write(t / "lakefile.toml", 0)
        _write(t / ".lake" / "new.olean")
        os.utime(t / "notes.txt", (1_000_000, 1_000_000))
        os.utime(t / "lakefile.toml", (2_000_000, 2_000_000))
        self.assertEqual(self.scan("Hector-age")["newest_mtime"], 2_000_000)


class TestGit(_Base):
    def setUp(self) -> None:
        super().setUp()
        self.remote = self.base / "remote.git"
        _git(self.base, "init", "-q", "--bare", str(self.remote))
        seed = self.base / "seed"
        seed.mkdir()
        _git(seed, "init", "-q")
        _write(seed / "README", 100)
        (seed / ".gitignore").write_text(".lake/\nresults/\n")
        _write(seed / "lakefile.toml", 10)
        _git(seed, "add", "-A")
        _git(seed, "commit", "-q", "-m", "base")
        _git(seed, "push", "-q", str(self.remote), "main")
        self.clone = self.root / "Priam-repo" / "repo"
        self.clone.parent.mkdir()
        _git(self.base, "clone", "-q", str(self.remote), str(self.clone))

    def worktree(self, tree: str, *, branch: str | None = None) -> Path:
        wt = self.root / tree / "wt"
        wt.parent.mkdir(exist_ok=True)
        _git(self.clone, "worktree", "add", "-q", *(["-b", branch] if branch else ["--detach"]), str(wt), "origin/main")
        return wt

    def test_a_landed_worktree_and_its_build_output(self) -> None:
        wt = self.worktree("Hector-landed")
        _write(wt / ".lake" / "build" / "x.olean")  # ignored, but build output beside the lakefile
        facts = self.scan("Hector-landed")
        self.assertEqual(facts["kind"], "container")
        [c] = facts["checkouts"]
        self.assertEqual((c["kind"], c["landed"], c["ignored_non_build"]), ("worktree", "ancestor", 0))
        self.assertEqual(self.verdict(facts), "landed")
        # the repository hosting it, in another tree, is never landed while the worktree exists
        v, why = scratch_report.verdict(self.scan("Priam-repo"), None)
        self.assertEqual(v, "unlanded-work")
        self.assertIn("hosts worktrees of Hector-landed", why)

    def test_unlanded_work_by_each_rule(self) -> None:
        wt = self.worktree("Hector-dirty")
        _write(wt / "README", 5)  # a tracked change
        self.assertIn("1 tracked changes", scratch_report.verdict(self.scan("Hector-dirty"), None)[1])
        _git(wt, "checkout", "-q", "--", "README")
        _write(wt / "results" / "log")  # ignored, not build output
        self.assertIn("1 ignored files that are not build output", scratch_report.verdict(self.scan("Hector-dirty"), None)[1])
        (wt / "results" / "log").unlink()
        (wt / "results").rmdir()
        _write(wt / "new.txt", 5)
        self.assertIn("1 untracked files", scratch_report.verdict(self.scan("Hector-dirty"), None)[1])
        _git(wt, "add", "new.txt")
        _git(wt, "commit", "-q", "-m", "local work")
        v, why = scratch_report.verdict(self.scan("Hector-dirty"), None)
        self.assertEqual(v, "unlanded-work")
        self.assertIn("1 commits on no remote", why)

    def test_a_worktree_whose_repository_is_gone_says_why(self) -> None:
        wt = self.worktree("Hector-orphan")
        (wt / ".git").write_text("gitdir: /nonexistent/worktrees/wt\n")
        v, why = scratch_report.verdict(self.scan("Hector-orphan"), None)
        self.assertEqual(v, "unlanded-work")
        self.assertIn("git status failed: fatal:", why)

    def test_a_squash_merged_pull_request_head_is_landed(self) -> None:
        wt = self.worktree("Hector-pr", branch="feature")
        _write(wt / "feature.txt", 5)
        _git(wt, "add", "feature.txt")
        _git(wt, "commit", "-q", "-m", "feature")
        _git(wt, "push", "-q", "origin", "feature")  # pushed, then merged by squash: not an ancestor of main
        _git(self.clone, "remote", "set-url", "origin", "https://github.com/acme/widget.git")
        head = _git(wt, "rev-parse", "HEAD")
        v, why = scratch_report.verdict(self.scan("Hector-pr"), None)
        self.assertEqual(v, "unlanded-work")
        self.assertIn("neither landed nor a merged PR's head", why)
        asked: list[str] = []
        facts = scratch_report.scan_tree(self.root / "Hector-pr", self.cfg,
                                         heads_of=lambda repo: asked.append(repo) or {head: 42})
        self.assertEqual(asked, ["acme/widget"])
        self.assertEqual(facts["checkouts"][0]["pr"], 42)
        self.assertEqual(self.verdict(facts), "landed")

    def test_clean_head_with_a_landed_tree_is_landed(self) -> None:
        wt = self.worktree("Hector-same", branch="redo")
        _git(wt, "commit", "-q", "--allow-empty", "-m", "same tree, new commit")
        _git(wt, "push", "-q", "origin", "redo")
        facts = self.scan("Hector-same")
        self.assertEqual(facts["checkouts"][0]["landed"], "tree")
        self.assertEqual(self.verdict(facts), "landed")

    def test_git_state_is_reused_while_its_key_holds(self) -> None:
        self.worktree("Hector-cache")
        first = self.scan("Hector-cache")
        with mock.patch.object(scratch_report, "git_state", side_effect=AssertionError("recomputed")):
            again = self.scan("Hector-cache", previous=first)
        self.assertEqual(again["checkouts"], first["checkouts"])
        _write(self.root / "Hector-cache" / "wt" / "new.txt", 5)  # a change moves the key
        third = self.scan("Hector-cache", previous=first)
        self.assertEqual(third["checkouts"][0]["untracked"], 1)

    def test_a_push_moves_a_commit_off_on_no_remote(self) -> None:
        wt = self.worktree("Hector-push", branch="hector/push")
        _write(wt / "pushed.txt", 5)
        _git(wt, "add", "pushed.txt")
        _git(wt, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "work")
        first = self.scan("Hector-push")
        self.assertEqual(first["checkouts"][0]["unpushed"], 1)
        # a push writes the loose remote-tracking ref and touches neither FETCH_HEAD nor packed-refs
        _git(wt, "push", "-q", "origin", "hector/push")
        again = self.scan("Hector-push", previous=first)
        self.assertEqual(again["checkouts"][0]["unpushed"], 0)


class TestIdentifier(_Base):
    def identifier(self, answer: dict[str, Any]) -> Path:
        script = self.base / "identify.py"
        calls = self.base / "calls"
        script.write_text("import json, sys\n"
                          f"open({str(calls)!r}, 'a').write(sys.argv[1] + '\\n')\n"
                          f"print(json.dumps({answer!r}))\n")
        self.configure(f'[[scratch.identifier]]\nmarker = ".seed/seed.json"\nkind = "pair"\n'
                       f'command = "{sys.executable} {script} {{dir}}"\n')
        return calls

    def pair(self, name: str) -> Path:
        t = self.root / name
        _write(t / ".seed" / "seed.json", 10)
        _write(t / "verex" / "src.lean", 100)
        _write(t / "verex" / "lakefile.toml", 10)
        _write(t / "verex" / ".lake" / "a.olean")
        return t

    def test_without_an_identifier_a_pair_is_unknown(self) -> None:
        self.pair("Hector-pair")
        facts = self.scan("Hector-pair")
        self.assertEqual((facts["kind"], self.verdict(facts)), ("plain", "unknown"))

    def test_an_identified_landed_side_and_its_metadata(self) -> None:
        calls = self.identifier({"sides": [{"path": "verex", "commit": "abc", "exact": True, "landed": True,
                                            "metadata": [".seed"]}]})
        self.pair("Hector-pair")
        facts = self.scan("Hector-pair")
        self.assertEqual(facts["kind"], "pair")
        self.assertEqual(facts["other_files"], 0)
        self.assertGreater(facts["apparent"]["metadata"], 0)
        self.assertEqual(self.verdict(facts), "landed")
        # unchanged: the answer is reused, the command not run again
        self.scan("Hector-pair", previous=facts)
        self.assertEqual(len(calls.read_text().splitlines()), 1)
        _write(self.root / "Hector-pair" / "notes.md", 10)  # other files: only the owner decides
        v, why = scratch_report.verdict(self.scan("Hector-pair", previous=facts), None)
        self.assertEqual(v, "unknown")
        self.assertIn("notes.md", why)
        self.assertEqual(len(calls.read_text().splitlines()), 2)

    def test_a_changed_side_is_unlanded_work(self) -> None:
        self.identifier([{"path": "verex", "commit": "abc", "exact": False, "landed": True}])  # type: ignore[arg-type]
        self.pair("Hector-pair")
        v, why = scratch_report.verdict(self.scan("Hector-pair"), None)
        self.assertEqual(v, "unlanded-work")
        self.assertIn("verex: identified side is not exactly a landed commit", why)


class _ReportBase(_Base):
    def setUp(self) -> None:
        super().setUp()
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="p", agent="Priam", topics=["t"], role="manager", status="managing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="coding")
        self.store.join_session(session_id="a", agent="Andromache", topics=["t"], status="done soon")

    def tearDown(self) -> None:
        self.store.close()
        super().tearDown()

    def msg(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), \
                mock.patch.object(scratch_report, "merged_pr_heads", side_effect=AssertionError("gh called")):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def report(self, *argv: str) -> dict[str, Any]:
        rc, out, err = self.msg("scratch", "report", "--json", *argv)
        self.assertEqual(rc, 0, err)
        return {r["tree"]: r for r in json.loads(out)["trees"]}


class TestReportLock(_ReportBase):
    def test_one_walker_at_a_time(self) -> None:
        _write(self.root / "Hector-x" / "n.txt")
        with open(self.home / "scratch-snapshot.lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.assertEqual(self.msg("scratch", "report", "--fresh")[0], 75)


@unittest.skipUnless(
    scratch_report.processes_visible(),
    "dasteam scratch report refuses where /proc processes cannot be listed",
)
class TestLinuxScratchReport(_ReportBase):
    def test_dasteam_scratch_is_the_command_and_msg_scratch_its_alias(self) -> None:
        _write(self.root / "Hector-notes" / "n.txt")
        rc, out, err = self.msg("scratch", "report", "--json", "--fresh")
        self.assertEqual(rc, 0, err)
        self.assertIn("msg scratch is now `dasteam scratch`", err)
        out2, err2 = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out2), contextlib.redirect_stderr(err2), \
                mock.patch.object(scratch_report, "merged_pr_heads", side_effect=AssertionError("gh called")):
            rc = dasteam_cli(["--home", str(self.home), "--json", "scratch", "report"])
        self.assertEqual(rc, 0, err2.getvalue())
        self.assertNotIn("is now", err2.getvalue())
        self.assertEqual([r["tree"] for r in json.loads(out2.getvalue())["trees"]],
                         [r["tree"] for r in json.loads(out)["trees"]])

    def test_report_needs_a_snapshot_and_walks_on_fresh(self) -> None:
        _write(self.root / "Hector-notes" / "n.txt")
        rc, _, err = self.msg("scratch", "report")
        self.assertEqual(rc, 64)
        self.assertIn("--fresh", err)
        rows = self.report("--fresh")
        self.assertEqual(rows["Hector-notes"]["verdict"], "unknown")
        _write(self.root / "Hector-later" / "n.txt")
        rows = self.report()  # no walk: the new tree is listed, not judged
        self.assertIsNone(rows["Hector-later"]["verdict"])
        rows = self.report("--fresh", "Hector-later")
        self.assertEqual(rows["Hector-later"]["verdict"], "unknown")
        self.assertEqual(self.msg("scratch", "report", "--fresh", "Nobody-tree")[0], 64)
        rc, out, _ = self.msg("scratch", "report")
        self.assertEqual(rc, 0)
        self.assertIn("unknown 2 trees", out)
        self.assertIn("CAP_SYS_ADMIN", out)

    def test_in_use_by_a_job_or_a_process(self) -> None:
        _write(self.root / "Hector-gate" / "lakefile.toml", 0)
        _write(self.root / "Hector-run" / "n.txt")
        manifest = single_shard_manifest(cmd=["true"], cwd=self.root / "Hector-gate" / "src", no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="q", who="Hector", team="t", prio="medium",
                              label="gate", manifest=manifest)
        proc = subprocess.Popen(["sleep", "60"], cwd=self.root / "Hector-run")
        try:
            rows = self.report("--fresh")
        finally:
            proc.kill()
            proc.wait()
        self.assertEqual(rows["Hector-gate"]["verdict"], "in-use")
        self.assertEqual(rows["Hector-run"]["verdict"], "in-use")
        self.assertIn("a process on", rows["Hector-run"]["reason"])

    def test_owners_their_state_and_who_answers(self) -> None:
        self.store.join_session(session_id="sub-1", agent="Andromache.fix", topics=[], status="fixing")
        for t in ("Hector-wip", "Hector.gone-x", "Andromache-old", "Andromache.fix-a", "nobody-tree"):
            _write(self.root / t / "n.txt")
        self.assertEqual(self.msg("retire", "--as", "Andromache", "--keep-all", "done")[0], 0)
        self.store.leave_session(session_id="sub-1")
        rows = self.report("--fresh")
        self.assertEqual((rows["Hector-wip"]["state"], rows["Hector-wip"]["answerer"]), ("active", "Hector"))
        self.assertEqual((rows["Hector.gone-x"]["owner"], rows["Hector.gone-x"]["state"],
                          rows["Hector.gone-x"]["answerer"]), ("Hector.gone", "ended", "Hector"))
        # the owner chain has ended: the configured answerer
        self.assertEqual((rows["Andromache-old"]["state"], rows["Andromache-old"]["answerer"]), ("ended", "Heimdall"))
        self.assertEqual(rows["nobody-tree"]["state"], "none")
        self.assertEqual(sorted(self.report("--owner", "Hector")), ["Hector-wip", "Hector.gone-x"])
        rc, out, _ = self.msg("scratch", "report")
        self.assertIn("answered by their active parent, else by Heimdall", out)


if __name__ == "__main__":
    unittest.main()
