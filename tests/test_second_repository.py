# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A job's second repository (`queue.toml` `[repositories]`): its checkout, as it is at submit,
becomes a commit of its own; a worker runs the job against a checkout of each commit, the
variable naming the second one; its contents are part of a build's source identity."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import cli as queue_cli
from dasteam.queue import gittree, source
from dasteam.queue.checkouts import CheckoutPool
from dasteam.queue.graph import QueueGraph
from dasteam.queue.scheduler import build_keys, job_keys, repository_keys
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE, UsageError
from cluster import Cluster, shard_log
from test_git_source import _git, _repo

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

QUEUE_TOML = '[env]\noptional = ["PAIRED_ROOT"]\n[repositories]\npaired = { env = "PAIRED_ROOT" }\n'
# What the shard saw: the variable, the second repository's files, and its own working directory.
READ = ("import json, os, sys; p = os.environ.get('PAIRED_ROOT', ''); "
        "json.dump({'root': p, 'lib': open(os.path.join(p, 'lib.txt')).read(), "
        "'new': open(os.path.join(p, 'new.txt')).read()}, open(sys.argv[1], 'w'))")


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.home = self.root / "home"
        self.git_root = self.root / "git"
        self.ws = _repo(self.root / "ws", {"queue.toml": QUEUE_TOML})
        # The second repository, dirty: a tracked change and an untracked file.
        self.paired = _repo(self.root / "paired", {"lib.txt": "committed", ".gitignore": "target/\n"})
        (self.paired / "lib.txt").write_text("dirty")
        (self.paired / "new.txt").write_text("untracked")
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            f"[machine]\nremote = \"{self.git_root}\"\n[queues.default]\ngit_root = \"{self.git_root}\"\n")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues["default"] = QueueConfig(name="default", mem_reserve_gib=1.0, mem_kill_gib=0.5,
                                                 max_starts_per_tick=4, git_root=str(self.git_root))
        self.store = LocalStore(self.cfg)
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_")) and k != "PAIRED_ROOT"}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def submit(self, paired: Path | str, shards: list[dict[str, Any]] | None = None) -> tuple[str, str]:
        """An ad hoc job (by default one shard that reads the second repository), submitted with
        `PAIRED_ROOT=paired`; its id and the submit's notes."""
        rc, out, err = self.try_submit(paired, shards)
        self.assertEqual(rc, 0, err)
        return out.split()[0], err

    def try_submit(self, paired: Path | str, shards: list[dict[str, Any]] | None = None) -> tuple[int, str, str]:
        shards = shards or [{"id": "read", "kind": "task", "after": [], "cores": 1, "expected_s": 5, "mem_gib": 0.5,
                             "cmd": [sys.executable, "-c", READ, str(self.root / "seen.json")]}]
        mf = self.root / "job.json"
        mf.write_text(json.dumps({"version": 2, "workspace": str(self.ws), "shards": shards}))
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"PAIRED_ROOT": str(paired)}), contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            rc = queue_cli.run_cli(["--home", str(self.home), "submit", "--who", "Alice", "--no-notify",
                                    "--manifest", str(mf)])
        return rc, out.getvalue(), err.getvalue()

    def assert_refused(self, rc: int, err: str) -> None:
        self.assertEqual(rc, EX_USAGE, err)
        self.assertIn("the job is not queued", err)
        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])

    def job(self, jid: str) -> dict[str, Any]:
        job = self.store.get_job(jid)
        assert job is not None
        return job


class TestSubmit(_Case):
    def test_the_second_repository_is_a_commit_of_its_own_as_it_is_and_untouched(self) -> None:
        status = _git(self.paired, "status", "--porcelain")
        jid, notes = self.submit(self.paired)
        self.assertEqual(notes, "")
        src = self.job(jid)["manifest"]["source"]
        paired = src["repositories"]["paired"]
        self.assertEqual((paired["env"], paired["root"]), ("PAIRED_ROOT", str(self.paired)))
        self.assertNotEqual(paired["project"], src["project"])  # a repository of its own on the git server
        bare = source.bare_path(self.git_root, paired["project"])
        self.assertEqual(_git(bare, "rev-parse", f"refs/queue/repos/paired/{jid}").strip(), paired["commit"])
        self.assertEqual(_git(bare, "show", f"{paired['commit']}:lib.txt"), "dirty")
        self.assertEqual(_git(bare, "show", f"{paired['commit']}:new.txt"), "untracked")
        self.assertEqual(_git(self.paired, "status", "--porcelain"), status)  # its index and files as they were

    def test_its_ref_goes_with_the_jobs(self) -> None:
        jid, _ = self.submit(self.paired)
        paired = self.job(jid)["manifest"]["source"]["repositories"]["paired"]
        bare = source.bare_path(self.git_root, paired["project"])
        ref = f"refs/queue/repos/paired/{jid}"
        source.sweep(self.git_root, lambda j: j == jid, time.time())
        self.assertIn(ref, _git(bare, "for-each-ref", "--format=%(refname)"))
        source.sweep(self.git_root, lambda j: False, time.time())
        self.assertNotIn(ref, _git(bare, "for-each-ref", "--format=%(refname)"))

    def test_a_second_repository_inside_the_workspace_refuses_the_submit(self) -> None:
        rc, _, err = self.try_submit(self.ws)
        self.assert_refused(rc, err)
        self.assertIn("repository paired (PAIRED_ROOT=", err)
        self.assertIn("no commit for this job", err)

    def test_a_write_or_a_cwd_outside_the_jobs_repositories_refuses_the_submit_naming_what_to_change(self) -> None:
        cache = self.root / "cache"
        shard = {"kind": "task", "after": [], "cores": 1, "expected_s": 5, "cmd": ["true"]}
        rc, _, err = self.try_submit(self.paired, [
            {**shard, "id": "w", "outputs": [str(cache)]}, {**shard, "id": "c", "cwd": str(self.root)},
            # In the second repository it is the job's.
            {**shard, "id": "in", "kind": "build", "cwd": str(self.paired), "outputs": [str(self.paired / "target")]}])
        self.assert_refused(rc, err)
        for sid, where in (("w", f"a write {cache}"), ("c", f"its working directory {self.root}")):
            self.assertIn(f"shard {sid}: {where} lies outside the job's repositories", err)
        self.assertIn("[machine] env", err)
        self.assertIn("queue.toml's [repositories]", err)
        self.assertNotIn("shard in:", err)

    def test_a_task_writing_in_the_second_repository_refuses_the_submit(self) -> None:
        shard = {"kind": "task", "after": [], "cores": 1, "expected_s": 5, "cmd": ["true"]}
        rc, _, err = self.try_submit(self.paired, [{**shard, "id": "w", "outputs": [str(self.paired / "out")]}])
        self.assert_refused(rc, err)
        self.assertIn("shard w: it declares a write in a second repository, and results come back only into the "
                      "job's own repository", err)

    def test_a_queue_toml_naming_a_variable_it_does_not_declare_is_refused(self) -> None:
        (self.root / "bad.toml").write_text('[env]\noptional = ["A"]\n[repositories]\npaired = { env = "B" }\n')
        with self.assertRaisesRegex(UsageError, r"\[repositories\] paired names B, which \[env\] does not declare"):
            QueueGraph.load(self.root / "bad.toml")


class TestPin(_Case):
    """`pin`: the second repository must be, clean, at the commit a file of the workspace names."""

    def setUp(self) -> None:
        super().setUp()
        _git(self.paired, "add", "--all")
        _git(self.paired, "commit", "--quiet", "-m", "clean")
        self.head = _git(self.paired, "rev-parse", "HEAD").strip()
        self.old = _git(self.paired, "rev-parse", "HEAD^").strip()
        (self.ws / "queue.toml").write_text(QUEUE_TOML.replace('"PAIRED_ROOT" }', '"PAIRED_ROOT", pin = "deps/paired.rev" }'))
        self.pin(self.head + " main\n")

    def pin(self, text: str) -> None:
        (self.ws / "deps").mkdir(exist_ok=True)
        (self.ws / "deps" / "paired.rev").write_text(text)

    def flags(self, *flags: str, **keys: Any) -> tuple[int, str, str]:
        """Submit with `flags` and the manifest's top-level `keys`."""
        mf = self.root / "job.json"
        shard = {"id": "s", "kind": "task", "after": [], "cores": 1, "expected_s": 5, "cmd": ["true"]}
        mf.write_text(json.dumps({"version": 2, "workspace": str(self.ws), "shards": [shard], **keys}))
        return self.cli("submit", "--who", "Alice", "--no-notify", "--manifest", str(mf), *flags)

    def cli(self, *args: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"PAIRED_ROOT": str(self.paired)}), contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            rc = queue_cli.run_cli(["--home", str(self.home), *args])
        return rc, out.getvalue(), err.getvalue()

    def record(self, jid: str) -> dict[str, Any]:
        return self.job(jid)["manifest"]["source"]["repositories"]["paired"]

    def events(self) -> list[dict[str, Any]]:
        lines = [json.loads(ln) for f in self.cfg.logs_dir.glob("queue-default*.jsonl") for ln in f.read_text().splitlines()]
        return [e for e in lines if e.get("ev") == "unpinned"]

    def test_clean_at_the_pin_is_queued_and_recorded(self) -> None:
        jid, _ = self.submit(self.paired)  # the pin file is uncommitted: the tree as submitted counts
        got = self.record(jid)
        self.assertEqual((got["pin"], got["pinned"], got["commit"]), (self.head, True, self.head))
        self.assertNotIn("unpinned_reason", got)
        self.assertEqual(self.events(), [])

    def test_another_commit_is_refused_naming_both_and_the_way_out(self) -> None:
        self.pin(self.old)
        rc, _, err = self.try_submit(self.paired)
        self.assert_refused(rc, err)
        self.assertIn(f"repository paired: checkout {self.paired} is at {self.head[:12]} (clean), the tree pins "
                      f"{self.old[:12]} (deps/paired.rev); check out the pin or submit with --unpinned paired", err)
        self.assertEqual(len(err.strip().splitlines()), 1, err)

    def test_the_right_commit_with_changes_is_refused(self) -> None:
        for name, text in (("lib.txt", "edited"), ("stray.txt", "untracked")):
            with self.subTest(name):
                (self.paired / name).write_text(text)
                rc, _, err = self.try_submit(self.paired)
                self.assert_refused(rc, err)
                self.assertIn(f"is at {self.head[:12]} (dirty)", err)
                _git(self.paired, "checkout", "--quiet", "--", ".")
                (self.paired / "stray.txt").unlink(missing_ok=True)
        (self.paired / "target").mkdir()  # ignored: it does not travel
        (self.paired / "target" / "out").write_text("x")
        self.submit(self.paired)

    def test_unpinned_with_a_reason_is_queued_recorded_shown_and_logged(self) -> None:
        self.pin(self.old)
        for flags, keys in ((("--unpinned", "paired", "--unpinned-reason", "work on paired"), {}),
                            ((), {"unpinned": ["paired"], "unpinned_reason": "work on paired"})):
            rc, out, err = self.flags(*flags, **keys)
            self.assertEqual(rc, 0, err)
            jid = out.split()[0]
            got = self.record(jid)
            self.assertEqual((got["pin"], got["pinned"], got["unpinned_reason"], got["commit"]),
                             (self.old, False, "work on paired", self.head))
            for full in ((), ("--full",)):
                self.assertIn(f"repository paired: unpinned, at {self.head[:12]} (clean), the tree pins "
                              f"{self.old[:12]}: work on paired", self.cli("show", jid, *full)[1])
            event = self.events()[-1]
            self.assertEqual((event["job"], event["who"], event["repository"], event["pin"], event["commit"], event["reason"]),
                             (jid, "Alice", "paired", self.old, self.head, "work on paired"))
        self.assertEqual(len(self.events()), 2)

    def test_queue_run_takes_the_flags(self) -> None:
        with (self.ws / "queue.toml").open("a") as f:
            f.write('[nodes.n]\nkind = "task"\ncmd = ["true"]\nafter = []\noutputs = []\n[recipes.r]\nnodes = ["n"]\n')
        self.pin(self.old)
        run = ("--queue", "default", "--file", str(self.ws / "queue.toml"), "run", "r", "--who", "Alice", "--no-notify")
        rc, _, err = self.cli(*run)
        self.assert_refused(rc, err)
        rc, out, err = self.cli(*run, "--unpinned", "paired", "--unpinned-reason", "why")
        self.assertEqual(rc, 0, err)
        self.assertIs(self.record(out.split()[0])["pinned"], False)

    def test_unpinned_without_a_reason_or_a_pinned_repository_is_refused(self) -> None:
        for flags, words in ((("--unpinned", "paired"), "needs a reason"),
                             (("--unpinned-reason", "why"), "without 'unpinned'"),
                             (("--unpinned", "other", "--unpinned-reason", "why"), "pins no such repository (pinned: paired)")):
            with self.subTest(flags):
                rc, _, err = self.flags(*flags)
                self.assertEqual(rc, EX_USAGE)
                self.assertIn(words, err)

    def test_a_missing_or_malformed_pin_file_is_refused(self) -> None:
        for text in ("", "main", self.head[:12]):
            with self.subTest(text):
                self.pin(text)
                rc, _, err = self.try_submit(self.paired)
                self.assert_refused(rc, err)
                self.assertIn("not a full commit id", err)
        (self.ws / "deps" / "paired.rev").unlink()
        rc, _, err = self.try_submit(self.paired)
        self.assert_refused(rc, err)
        self.assertIn("its pin file deps/paired.rev is not in the workspace's tree", err)
        rc, out, err = self.try_submit("")  # a job that does not carry the repository needs no pin
        self.assertEqual(rc, 0, err)
        self.assertNotIn("repositories", self.job(out.split()[0])["manifest"]["source"])

    def test_without_a_pin_key_any_state_is_queued_and_nothing_is_recorded(self) -> None:
        (self.ws / "queue.toml").write_text(QUEUE_TOML)
        self.pin(self.old)
        (self.paired / "lib.txt").write_text("dirty again")
        jid, _ = self.submit(self.paired)
        self.assertEqual({"pin", "pinned", "unpinned_reason"} & set(self.record(jid)), set())

    def test_a_pin_outside_the_workspace_is_refused_at_load(self) -> None:
        for pin in ('"/etc/rev"', '"../rev"', '""', '"."', "3"):
            with self.subTest(pin):
                (self.root / "bad.toml").write_text(
                    f'[env]\noptional = ["A"]\n[repositories]\npaired = {{ env = "A", pin = {pin} }}\n')
                with self.assertRaisesRegex(UsageError, "pin must be a file's path"):
                    QueueGraph.load(self.root / "bad.toml")


class TestHostPathsInEnv(_Case):
    """A path of the submitting machine outside the job's repositories, in the env of a shard for one
    of the project's variables: refused where the manifest states it, a note where the submitter's
    shell holds it. No variable's name matters: the check asks what `[env]` declares."""

    TOML = ('queue = "default"\n[env]\noptional = ["PAIRED_ROOT", "TOOL"]\n'
            '[repositories]\npaired = { env = "PAIRED_ROOT" }\n'
            '[nodes.n]\nkind = "task"\ncmd = ["true"]\nafter = []\noutputs = []\n[recipes.r]\nnodes = ["n"]\n')

    def setUp(self) -> None:
        super().setUp()
        (self.ws / "queue.toml").write_text(self.TOML)
        self.tool = self.root / "cache" / "tool"
        for f in (self.tool, self.ws / "tool", self.paired / "target" / "tool"):
            f.parent.mkdir(exist_ok=True)
            f.write_text("x")

    def shard(self, sid: str, **env: str) -> dict[str, Any]:
        return {"id": sid, "kind": "task", "after": [], "cores": 1, "expected_s": 5, "cmd": ["true"], "env": env}

    def validate(self, shards: list[dict[str, Any]], *flags: str) -> tuple[int, str]:
        mf = self.root / "check.json"
        mf.write_text(json.dumps({"version": 2, "workspace": str(self.ws), "shards": shards}))
        err = io.StringIO()
        with mock.patch.dict(os.environ, {"PAIRED_ROOT": str(self.paired)}), contextlib.redirect_stderr(err), \
                contextlib.redirect_stdout(io.StringIO()):
            return queue_cli.run_cli(["--home", str(self.home), "validate", *flags, str(mf)]), err.getvalue()

    def test_a_stated_one_is_refused_naming_shard_variable_and_what_to_change(self) -> None:
        os.symlink(self.tool, self.ws / "link")  # leaves the repository
        shards = [self.shard("bad", TOOL=str(self.tool)), self.shard("link", TOOL=str(self.ws / "link")), self.shard("good")]
        rc, _, err = self.try_submit(self.paired, shards)
        self.assert_refused(rc, err)
        checked, said = self.validate(shards)
        self.assertEqual(checked, EX_USAGE)
        for text in (err, said):
            self.assertIn(f"shard bad: its env states TOOL={self.tool}, outside the job's repositories", text)
            self.assertIn(f"shard link: its env states TOOL={self.ws / 'link'}", text)
            self.assertIn("delete it from the shard's env", text)
            self.assertIn("[machine] env", text)
            self.assertIn("queue.toml's [repositories]", text)
            self.assertNotIn("shard good", text)
        self.assertEqual(self.validate(shards, "--no-check-paths")[0], 0)

    def test_every_other_value_is_queued(self) -> None:
        for name, env in (("in the workspace", {"TOOL": str(self.ws / "tool")}),
                          ("in the second repository", {"TOOL": str(self.paired / "target" / "tool")}),
                          ("no path", {"TOOL": "tool --fast"}), ("a relative path", {"TOOL": "tool"}),
                          ("nothing there", {"TOOL": str(self.root / "cache" / "none")}),
                          ("a list of paths", {"TOOL": f"{self.tool}:{self.tool}"}),
                          ("a variable the project does not declare", {"OTHER": str(self.tool)})):
            with self.subTest(name):
                shards = [self.shard("s", **env)]
                self.assertNotIn("outside the job's repositories", self.submit(self.paired, shards)[1])
                self.assertEqual(self.validate(shards)[0], 0)

    def test_a_carried_one_is_queued_with_one_note(self) -> None:
        with mock.patch.dict(os.environ, {"TOOL": str(self.tool)}):
            jid, notes = self.submit(self.paired, [self.shard("a"), self.shard("b"), self.shard("own", TOOL="x")])
            self.assertEqual(notes.count("TOOL="), 1, notes)
            self.assertIn(f"carried from your shell, outside the job's repositories: TOOL={self.tool};", notes)
            self.assertEqual(self.job(jid)["manifest"]["shards"][0]["env"]["TOOL"], str(self.tool))
            # A recipe's compilation gives every shard the shell's values: no shard states them.
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = queue_cli.run_cli(["--home", str(self.home), "--file", str(self.ws / "queue.toml"), "run", "r",
                                        "--who", "Alice", "--no-notify"])
            self.assertEqual(rc, 0, err.getvalue())
            self.assertIn(f"TOOL={self.tool};", err.getvalue())
            with mock.patch.dict(os.environ, {"TOOL": str(self.ws / "tool")}):
                self.assertNotIn("outside the job's repositories", self.submit(self.paired, [self.shard("a")])[1])


class TestOnAWorker(_Case):
    def run_on_worker(self, shards: list[dict[str, Any]] | None = None, after_submit: Any = None) -> tuple[str, Path]:
        """Submit a job (`submit`) and run it to its end on an in-process worker; its id and the
        worker's checkouts directory."""
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            jid, _ = self.submit(self.paired, shards)
            if after_submit is not None:
                after_submit()
            c.run(jid)
            self.assertEqual(self.job(jid)["state"], "done")
            self.assertEqual(c.ran_on(), {"w2"})
        return jid, w.checkouts_dir

    def test_a_build_in_the_second_repository_runs_on_a_worker_and_a_later_shard_reads_its_output(self) -> None:
        # As a Cargo build of the paired repository and a shard that runs the binary it made.
        build = ("import os; d = os.path.join(os.environ['PAIRED_ROOT'], 'target', 'ci'); os.makedirs(d, exist_ok=True); "
                 "open(os.path.join(d, 'move'), 'w').write('built from ' + open('lib.txt').read())")
        use = ("import json, os, sys; p = os.path.join(os.environ['PAIRED_ROOT'], 'target', 'ci', 'move'); "
               "json.dump({'path': p, 'text': open(p).read()}, open(sys.argv[1], 'w'))")
        shards = [{"id": "B", "kind": "build", "after": [], "cores": 1, "expected_s": 5, "cwd": str(self.paired),
                   "outputs": [str(self.paired / "target")], "cmd": [sys.executable, "-c", build]},
                  {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "expected_s": 5,
                   "cmd": [sys.executable, "-c", use, str(self.root / "used.json")]}]
        _, checkouts = self.run_on_worker(shards)
        used = json.loads((self.root / "used.json").read_text())
        self.assertEqual(used["text"], "built from dirty")
        self.assertTrue(used["path"].startswith(str(checkouts) + "/"), used["path"])
        self.assertFalse((self.paired / "target").exists())  # the submitter's checkout is not written

    def test_the_job_runs_against_the_second_repositorys_state_at_submit_in_a_checkout_of_it(self) -> None:
        # Not what the job runs against.
        jid, checkouts = self.run_on_worker(after_submit=lambda: (self.paired / "lib.txt").write_text("after submit"))
        seen = json.loads((self.root / "seen.json").read_text())
        self.assertEqual((seen["lib"], seen["new"]), ("dirty", "untracked"))
        self.assertTrue(seen["root"].startswith(str(checkouts) + "/"), seen["root"])
        paired = self.job(jid)["manifest"]["source"]["repositories"]["paired"]
        rows = CheckoutPool(checkouts, str(self.git_root), 4).rows()  # one checkout of each repository's
        self.assertEqual(sorted(r.get("project") for r in rows), sorted([paired["project"], self.job(jid)["manifest"]["source"]["project"]]))


class TestOutputsInTheSecondRepository(_Case):
    """A build rooted in the second repository (a Cargo build there): that repository's checkout is
    of its own tree and builds, whatever the workspace is at; the build's key is recorded on the
    checkout its outputs lie in; a job that shares the key relies on them there and runs in that
    checkout, and when no checkout holds them its build runs."""

    # The build: one line in the log of builds per run (outside the repositories), the checkout it
    # ran in and whether the output was there before (a warm target), then the output.
    BUILD = ("import os; d = os.path.join(os.environ['PAIRED_ROOT'], 'target', 'ci'); "
             "warm = os.path.exists(os.path.join(d, 'move')); os.makedirs(d, exist_ok=True); "
             "open(os.environ['BUILD_LOG'], 'a').write(os.environ['PAIRED_ROOT'] + (' warm' if warm else ' cold') + '\\n'); "
             "open(os.path.join(d, 'move'), 'w').write('built from ' + open('lib.txt').read())")
    # The task after it: what it read of the output and where, once `GO` exists (at once without).
    USE = ("import json, os, sys, time; go = os.environ.get('GO')\n"
           "while go and not os.path.exists(go): time.sleep(0.05)\n"
           "p = os.path.join(os.environ['PAIRED_ROOT'], 'target', 'ci', 'move')\n"
           "json.dump({'path': p, 'text': open(p).read()}, open(sys.argv[1], 'w'))")

    def shards(self, name: str, go: Path | None = None) -> list[dict[str, Any]]:
        env = {"BUILD_LOG": str(self.root / "builds.log")}
        return [{"id": "B", "kind": "build", "after": [], "cores": 1, "expected_s": 5, "cwd": str(self.paired),
                 "outputs": [str(self.paired / "target")], "env": env, "cmd": [sys.executable, "-c", self.BUILD]},
                {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "expected_s": 5, "no_writes": True,
                 "env": {"GO": str(go)} if go else {},
                 "cmd": [sys.executable, "-c", self.USE, str(self.root / f"{name}.json")]}]

    def builds(self) -> list[str]:
        log = self.root / "builds.log"
        return log.read_text().splitlines() if log.exists() else []

    def used(self, name: str) -> dict[str, str]:
        return json.loads((self.root / f"{name}.json").read_text())

    def paired_rows(self, w: Any, jid: str) -> list[dict[str, Any]]:
        """The worker's checkouts of the second repository's project."""
        project = self.job(jid)["manifest"]["source"]["repositories"]["paired"]["project"]
        return [r for r in CheckoutPool(w.checkouts_dir, str(self.git_root), 4).rows() if r["project"] == project]

    def key(self, jid: str) -> str:
        return build_keys(self.job(jid))["B"]

    def first_job(self, c: Cluster, w: Any) -> tuple[Path, dict[str, Any]]:
        """Job j1 builds and runs to its end, its checkouts ready again; the table's path and the
        second repository's checkout, which holds the build's key (the workspace's holds none)."""
        jid, _ = self.submit(self.paired, self.shards("j1"))
        c.run(jid)
        self.assertEqual(self.job(jid)["state"], "done")
        c.tick()
        c.tick()
        rows = CheckoutPool(w.checkouts_dir, str(self.git_root), 4).rows()
        [held] = self.paired_rows(w, jid)
        [ws] = [r for r in rows if r["id"] != held["id"]]
        self.assertEqual((held["state"], ws["state"]), ("ready", "ready"))
        self.assertEqual((held["keys"], ws["keys"]), ([self.key(jid)], []))
        return w.checkouts_dir / ".checkouts.json", held

    def test_jobs_at_two_commits_of_the_workspace_share_the_second_repositorys_checkout_and_build(self) -> None:
        go = self.root / "go"
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            def running(*jobs: str) -> bool:
                return all(next(s for s in self.job(j)["shards"] if s["shard_id"] == "T")["state"] == "running"
                           for j in jobs)

            # j2 starts while j1 holds its checkout of the second repository.
            j1, _ = self.submit(self.paired, self.shards("j1", go))
            c.run(j1, until=lambda: running(j1))
            (self.ws / "other.txt").write_text("another workspace tree, the same second repository's")
            j2, _ = self.submit(self.paired, self.shards("j2", go))
            self.assertEqual(self.job(j1)["manifest"]["source"]["repositories"]["paired"]["tree"],
                             self.job(j2)["manifest"]["source"]["repositories"]["paired"]["tree"])
            # T is j2's first shard: its runner leases the checkouts after the dispatcher has it running.
            c.run([j1, j2], until=lambda: running(j1, j2) and any(j2 in r["jobs"] for r in self.paired_rows(w, j1)))
            rows = self.paired_rows(w, j1)
            self.assertEqual([sorted(r["jobs"]) for r in rows], [sorted([j1, j2])], rows)
            workspaces = [r for r in CheckoutPool(w.checkouts_dir, str(self.git_root), 4).rows() if r["id"] != rows[0]["id"]]
            self.assertEqual(sorted(tuple(r["jobs"]) for r in workspaces), sorted([(j1,), (j2,)]), workspaces)
            go.write_text("")
            jobs = c.run([j1, j2])
            self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
            self.assertEqual([e["job"] for e in c.events("build_shared")], [j2])
            self.assertEqual(len(self.builds()), 1, self.builds())
            self.assertEqual(self.used("j1")["path"], self.used("j2")["path"])

    def test_jobs_at_two_commits_submitted_together_build_once(self) -> None:
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            j1, _ = self.submit(self.paired, self.shards("j1"))
            (self.ws / "other.txt").write_text("another workspace tree, the same second repository's")
            j2, _ = self.submit(self.paired, self.shards("j2"))
            jobs = c.run([j1, j2])
            self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
            self.assertEqual(len(self.builds()), 1, self.builds())
            self.assertEqual(len(self.paired_rows(w, j1)), 1)
            self.assertEqual(self.used("j1")["path"], self.used("j2")["path"])

    def test_a_later_job_at_another_commit_relies_on_the_build_left_there(self) -> None:
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            _, held = self.first_job(c, w)
            (self.ws / "other.txt").write_text("another workspace tree, the same second repository's")
            j2, _ = self.submit(self.paired, self.shards("j2"))
            [job] = c.run(j2)
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
            self.assertEqual([e["job"] for e in c.events("build_shared")], [j2])
            self.assertEqual(self.builds(), [f"{held['path']} cold"])
            self.assertTrue(self.used("j2")["path"].startswith(held["path"] + "/"))
            [row] = self.paired_rows(w, j2)
            self.assertEqual((row["id"], row["keys"]), (held["id"], [self.key(j2)]))

    def test_two_jobs_of_one_identity_share_its_checkout_and_the_build(self) -> None:
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            j1, _ = self.submit(self.paired, self.shards("j1"))
            j2, _ = self.submit(self.paired, self.shards("j2"))
            jobs = c.run([j1, j2])
            self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
            self.assertEqual(len(self.builds()), 1, self.builds())
            self.assertEqual(len(c.events("build_shared")), 1)
            [row] = self.paired_rows(w, j1)
            for name in ("j1", "j2"):
                self.assertTrue(self.used(name)["path"].startswith(row["path"] + "/"), self.used(name))

    def test_a_job_sharing_the_key_runs_in_the_checkout_of_the_two_that_holds_its_outputs(self) -> None:
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            table, held = self.first_job(c, w)
            # A second ready checkout of the same identity and commit, without the outputs and used
            # last: the one the lease would take by identity, files differing and use.
            mirror = w.checkouts_dir / ".checkouts" / f"{held['project']}.git"
            other = {**held, "id": "0" * 16, "keys": [], "last_used": float(held["last_used"]) + 60.0,
                     "path": str(Path(held["path"]).parent / ("0" * 16))}
            _git(mirror, "worktree", "add", "--quiet", "--detach", other["path"], held["prepared"])
            rows = json.loads(table.read_text())["checkouts"]
            table.write_text(json.dumps({"checkouts": [*rows, other]}))
            j2, _ = self.submit(self.paired, self.shards("j2"))
            [job] = c.run(j2)
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
            self.assertEqual([e["job"] for e in c.events("build_shared")], [j2])
            self.assertEqual(self.used("j2")["text"], "built from dirty")
            self.assertTrue(self.used("j2")["path"].startswith(held["path"] + "/"), self.used("j2"))

    def test_the_build_runs_without_the_variables_that_name_the_workspace(self) -> None:
        # The task after it, which is not shared by key, has them.
        env = {"WS": str(self.ws), "FLAGS": f"-I {self.ws}/include -O2", "SIBLING": f"{self.ws}-other", "PLAIN": "x"}
        names = [*env, "PAIRED_ROOT", "QUEUE_SOURCE_TREE"]
        dump = f"import json, os, sys; json.dump({{k: os.environ.get(k) for k in {names!r}}}, open(sys.argv[1], 'w'))"
        shards = self.shards("j1")
        for sh in shards:
            sh["env"] = {**sh["env"], **env}
        shards[0]["cmd"] = [sys.executable, "-c", f"{self.BUILD}; {dump}", str(self.root / "build-env.json")]
        shards[1]["cmd"] = [sys.executable, "-c", dump, str(self.root / "task-env.json")]
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            c.add_worker("w2")
            c.tick_workers()
            jid, _ = self.submit(self.paired, shards)
            [job] = c.run(jid)
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        built, task = (json.loads((self.root / f"{n}-env.json").read_text()) for n in ("build", "task"))
        self.assertEqual({k for k, v in built.items() if v is None}, {"WS", "FLAGS", "QUEUE_SOURCE_TREE"}, built)
        self.assertEqual([k for k, v in task.items() if v is None], [], task)

    def test_a_build_that_needs_the_workspace_fails_and_its_log_says_what_was_withheld(self) -> None:
        shards = self.shards("j1")[:1]
        shards[0]["env"]["WS"] = str(self.ws)
        shards[0]["cmd"] = [sys.executable, "-c", f"{self.BUILD}; open(os.path.join(os.environ['WS'], 'queue.toml'))"]
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            c.add_worker("w2")
            c.tick_workers()
            jid, _ = self.submit(self.paired, shards)
            [job] = c.run(jid)
            self.assertEqual(job["state"], "failed", json.dumps(job["shards"]))
            last = shard_log(self.store, job, "B").splitlines()[-1]
        self.assertIn("WS withheld from this build: its checkout is shared by the repository's tree", last)

    def test_when_no_checkout_holds_the_outputs_the_build_runs(self) -> None:
        with Cluster(self.store, self.cfg, self.root, coordinator=False) as c:
            w = c.add_worker("w2")
            c.tick_workers()
            table, held = self.first_job(c, w)
            # The second repository's checkout is switched to other sources since (here: forgets
            # the key); the workspace's is not.
            rows = json.loads(table.read_text())["checkouts"]
            for row in rows:
                if row["id"] == held["id"]:
                    row["keys"] = []
            table.write_text(json.dumps({"checkouts": rows}))
            c.tick_workers()  # the server reports what it holds
            j2, _ = self.submit(self.paired, self.shards("j2"))
            [job] = c.run(j2)
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
            self.assertEqual(c.events("build_shared"), [])
            self.assertEqual(len(self.builds()), 2, self.builds())
            self.assertEqual(self.used("j2")["text"], "built from dirty")


class TestRepositoryKeys(unittest.TestCase):
    """`repository_keys`: when a second repository is leased by its own tree and builds."""

    def job(self, *more: dict[str, Any], tree: str = "w1", lib: str = "l1", **fields: Any) -> dict[str, Any]:
        build = {"id": "B", "kind": "build", "cwd": "/s/lib", "writes": ["/s/lib/target"], "cmd": ["make"], "env": {"WS": "/s/ws"}}
        return {"id": "j", "manifest": {"workspace": "/s/ws", "shards": [build, *more], "source": {
            "tree": tree, "root": "/s/ws", "writes": {}, "repositories": {"lib": {"tree": lib, "root": "/s/lib"}}}}, **fields}

    def lease(self, job: dict[str, Any]) -> str | None:
        return repository_keys(job).leases.get("lib")

    def test_it_is_of_the_repositorys_tree_and_builds_not_of_the_workspace(self) -> None:
        a, b = self.job(tree="w1"), self.job(tree="w2")
        self.assertIsNotNone(self.lease(a))
        self.assertEqual(self.lease(a), self.lease(b))
        self.assertEqual(build_keys(a), build_keys(b))
        self.assertNotEqual(job_keys(a).checkout, job_keys(b).checkout)
        self.assertNotEqual(self.lease(a), self.lease(self.job(lib="l2")))
        other = self.job()
        other["manifest"]["shards"][0]["cmd"] = ["make", "all"]
        self.assertNotEqual(self.lease(a), self.lease(other))

    def test_a_job_that_returns_results_shares_the_repository_and_not_its_workspace(self) -> None:
        job = self.job({"id": "W", "kind": "task", "writes": ["/s/ws/out"], "cmd": ["gen"]})
        job["manifest"]["source"]["writes"] = {"W": ["out"]}
        keys = job_keys(job)
        self.assertEqual((keys.shares, keys.checkout), (False, "j"))
        self.assertEqual(self.lease(job), self.lease(self.job()))
        self.assertEqual(keys.builds, build_keys(self.job()))
        self.assertEqual(keys.scope({"id": "B@h", "instance_of": "B"}), keys.scope({"id": "B"}))
        self.assertEqual(keys.scope({"id": "W"}), "j")

    def test_a_repository_other_shards_work_or_write_in_goes_by_the_jobs_own_key(self) -> None:
        for shard in ({"id": "T", "kind": "task", "cwd": "/s/lib", "cmd": ["make", "check"]},
                      {"id": "C", "kind": "build", "writes": ["/s/lib/gen"], "cmd": ["gen"]},
                      {"id": "D", "kind": "build", "cwd": "/s/lib", "writes": ["/s/lib/a", "/s/ws/b"], "cmd": ["gen"]},
                      {"id": "E", "kind": "build", "cwd": "/s/lib", "writes": ["/s/lib/a"], "cmd": ["gen", "/s/ws/spec"]}):
            with self.subTest(shard["id"]):
                job = self.job(shard)
                self.assertIsNone(self.lease(job))
                self.assertEqual(job_keys(job).scope({"id": "B"}), job_keys(job).checkout)
                self.assertNotEqual(build_keys(job)["B"], build_keys(self.job())["B"])

    def test_a_job_that_holds_the_repository_by_another_name_keeps_its_own_key(self) -> None:
        held = self.job(held_repositories={"lib": "w1 lib:l1 recipe:old"})
        self.assertIsNone(self.lease(held))
        self.assertNotEqual(build_keys(held)["B"], build_keys(self.job())["B"])
        own = self.lease(self.job())
        self.assertEqual(self.lease(self.job(held_repositories={"lib": own})), own)


class TestSourceIdentity(unittest.TestCase):
    def test_a_builds_identity_names_every_repositorys_tree_and_is_unknown_with_any_unknown(self) -> None:
        self.assertEqual(gittree.joined_identity("t0", {}), "t0")
        self.assertEqual(gittree.joined_identity("t0", {"b": "t2", "a": "t1"}), "t0 a:t1 b:t2")
        self.assertNotEqual(gittree.joined_identity("t0", {"a": "t1"}), gittree.joined_identity("t0", {"a": "t9"}))
        self.assertIsNone(gittree.joined_identity("t0", {"a": None}))
        self.assertIsNone(gittree.joined_identity(None, {"a": "t1"}))


if __name__ == "__main__":
    unittest.main()
