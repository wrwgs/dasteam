"""A build runs once per build key per build server (docs/scheduling.md, "Build outputs per machine"): a
checkout is of one source identity, and every job of that identity on a server runs in it, so a
second job's build of the same key does not run there; a job whose writers return results changes
its tree, so its checkout is its own. Jobs here run on the coordinator's build server alone (a
`Cluster`), each submitted as its own commit of one Git workspace (the same tree)."""

from __future__ import annotations

import contextlib
import dataclasses
import json
import sys
import time
from pathlib import Path
from typing import Any, Iterator

from dasteam.config import QueueConfig, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.store.db import LocalStore

from cluster import Cluster
from test_archive_transfer import _git
from test_git_source import submit_commit
from test_host_trees import TempDirCase, _metrics

# The build: one line in the log of builds per run (outside the workspace, so no checkout holds
# it), a second of work, then its output.
BUILD = (
    "import os, pathlib, time\n"
    "with open(os.environ['BUILD_LOG'], 'a') as f: f.write(os.getcwd() + '\\n')\n"
    "time.sleep(1.0)\n"
    "pathlib.Path('out').mkdir(exist_ok=True)\n"
    "pathlib.Path('out/x').write_text('built from ' + open('src.txt').read())\n"
)
# A task after the build: what it read of the build's outputs, once `GO` exists (at once without
# `GO`), in a file named by its job.
READ = (
    "import os, pathlib, time\n"
    "go = os.environ.get('GO')\n"
    "while go and not os.path.exists(go): time.sleep(0.05)\n"
    "pathlib.Path(os.environ['SEEN'], os.environ['QUEUE_ID']).write_text(open('out/x').read())\n"
)


class SharedCheckoutCase(TempDirCase):
    QUEUE: dict[str, Any] = {}  # more of the queue's config

    def setUp(self) -> None:
        super().setUp()
        self.ws = self.tmp / "ws"
        self.ws.mkdir()
        (self.ws / "src.txt").write_text("v1")
        (self.ws / ".gitignore").write_text("out/\n")
        _git(self.ws, "init", "--quiet")
        _git(self.ws, "add", ".")
        _git(self.ws, "commit", "--quiet", "-m", "source")
        self.git_root = self.tmp / "git"
        self.seen = self.tmp / "seen"
        self.seen.mkdir()
        self.log = self.tmp / "builds.log"
        self.cfg = load_config(home=self.tmp / "home")
        self.qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8,
                                git_root=str(self.git_root), **self.QUEUE)
        self.cfg.queues["default"] = self.qcfg
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False)
        self.c.load = {self.c.coordinator: _metrics()}

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        super().tearDown()

    def submit_raw(self, job_id: str, shards: list[dict[str, Any]], prio: str = "medium") -> None:
        raw = {"workspace": str(self.ws), "shards": shards}
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.qcfg, cpu_limit_cores=None))
        submit_commit(self.store, self.git_root, manifest, job_id=job_id, queue_name="default", who="alice",
                      team="default", prio=prio, label=job_id)

    def submit(self, job_id: str, *, writer: bool = False, go: Path | None = None, prio: str = "medium") -> None:
        env = {"BUILD_LOG": str(self.log), "SEEN": str(self.seen), **({"GO": str(go)} if go else {})}
        task: dict[str, Any] = {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5,
                                "expected_s": 5, "cmd": [sys.executable, "-c", READ], "env": env}
        if writer:  # its writes come back as a result: it changes its tree
            task.update(outputs=["result"], cmd=[sys.executable, "-c", READ + "pathlib.Path('result').write_text('r')\n"])
        else:
            task["no_writes"] = True
        raw = {"workspace": str(self.ws), "shards": [
            {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", BUILD], "outputs": ["out"], "cores": 1,
             "mem_gib": 0.5, "expected_s": 5, "env": env}, task]}
        self.submit_raw(job_id, raw["shards"], prio)

    def builds(self) -> list[str]:
        return self.log.read_text().splitlines() if self.log.exists() else []

    def checkouts(self) -> list[dict[str, Any]]:
        return json.loads((self.tmp / self.c.coordinator / "checkouts" / ".checkouts.json").read_text())["checkouts"]

    def row(self, job_id: str, sid: str) -> dict[str, Any]:
        return next(s for s in self.store.get_job(job_id)["shards"] if s["shard_id"] == sid)


class TestOneBuildPerKey(SharedCheckoutCase):
    def test_two_concurrent_jobs_of_one_identity_build_once_and_both_run_their_dependents(self) -> None:
        self.submit("j1")
        self.submit("j2")
        jobs = self.c.run(["j1", "j2"])
        self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
        self.assertEqual(len(self.builds()), 1, self.builds())
        for jid in ("j1", "j2"):
            self.assertEqual((self.seen / jid).read_text(), "built from v1")
        shared = self.c.events("build_shared")
        self.assertEqual(len(shared), 1, shared)
        built, took = ("j1", "j2") if shared[0]["job"] == "j2" else ("j2", "j1")
        self.assertEqual((shared[0]["shard"], shared[0]["host"]), ("B", self.c.coordinator))
        self.assertIsNone(self.row(took, "B")["attempt_token"])  # it never ran
        self.assertIsNotNone(self.row(built, "B")["attempt_token"])
        # One checkout, held by both while they ran, ready again with the build's key.
        rows = self.checkouts()
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual((rows[0]["state"], len(rows[0]["keys"])), ("ready", 1))

    def test_a_later_job_of_the_identity_uses_the_outputs_left_in_its_checkout(self) -> None:
        self.submit("j1")
        self.c.run("j1")
        self.submit("j2")
        [job] = self.c.run("j2")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual(len(self.builds()), 1, self.builds())
        self.assertEqual((self.seen / "j2").read_text(), "built from v1")

    def test_a_job_with_result_writers_does_not_share(self) -> None:
        self.submit("w", writer=True)
        self.submit("j1")
        self.submit("j2")
        jobs = self.c.run(["w", "j1", "j2"])
        self.assertEqual([j["state"] for j in jobs], ["done"] * 3, json.dumps([j["shards"] for j in jobs]))
        # The writer's build in its own checkout, one for the two others in theirs.
        self.assertEqual(len(self.builds()), 2, self.builds())
        self.assertEqual(len(set(self.builds())), 2)
        self.assertEqual([e["job"] for e in self.c.events("build_shared")], ["j2"] if self.row("j1", "B")["attempt_token"] else ["j1"])
        self.assertIsNotNone(self.row("w", "B")["attempt_token"])


class TestKeysNameOutputsOfTheirTree(SharedCheckoutCase):
    def test_a_lease_whose_writers_return_results_leaves_no_keys(self) -> None:
        # j1 builds and leaves its key in the checkout. w, of the same sources, has a writer that
        # changes src.txt (a result), then builds from it there: the checkout's outputs are of
        # other sources now, and a later job of j1's sources builds again, not "done by key".
        self.submit("j1")
        self.c.run("j1")
        env = {"BUILD_LOG": str(self.log), "SEEN": str(self.seen)}
        self.submit_raw("w", [
            {"id": "E", "kind": "task", "after": [], "cores": 1, "mem_gib": 0.5, "expected_s": 5, "outputs": ["src.txt"],
             "cmd": [sys.executable, "-c", "open('src.txt', 'w').write('v2')"]},
            {"id": "B", "kind": "build", "after": ["E"], "cmd": [sys.executable, "-c", BUILD], "outputs": ["out"],
             "cores": 1, "mem_gib": 0.5, "expected_s": 5, "env": env}])
        [w] = self.c.run("w")
        self.assertEqual(w["state"], "done", json.dumps(w["shards"]))
        (self.ws / "src.txt").write_text("v1")  # the submitter's workspace as j1 had it
        self.submit("j2")
        [job] = self.c.run("j2")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual((self.seen / "j2").read_text(), "built from v1")
        self.assertEqual(len(self.builds()), 3, self.builds())
        self.assertEqual(self.c.events("build_shared"), [])


class TestPlanOrderAmongReadyBuilds(SharedCheckoutCase):
    QUEUE = {"cpu_limit_cores": 1.0}  # room for one shard at a time on the one build server

    def test_a_low_job_submitted_first_does_not_hold_a_medium_ones_build(self) -> None:
        self.submit("low", prio="low")
        self.submit("med", prio="medium")
        jobs = self.c.run(["low", "med"])
        self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
        self.assertEqual(len(self.builds()), 1, self.builds())
        # The plan's order (class first) starts the medium job's build; the low one's comes of it.
        self.assertIsNotNone(self.row("med", "B")["attempt_token"])
        self.assertIsNone(self.row("low", "B")["attempt_token"])
        self.assertEqual([e["job"] for e in self.c.events("build_shared")], ["low"])


class TestKeysGone(SharedCheckoutCase):
    def test_a_key_gone_before_the_shard_starts_is_a_miss_and_the_build_runs(self) -> None:
        self.submit("j1")
        self.c.run("j1")
        self.c.tick_workers()  # the server reports j1's key
        self.submit("j2")
        # The dispatcher alone: j2's build is done by key and its task placed, on that report.
        for _ in range(20):
            self.c.disp.tick()
            if self.row("j2", "T")["state"] == "running":
                break
        self.assertEqual(self.row("j2", "T")["state"], "running")
        # Before the task starts, the checkout that held the key is switched (here: forgets it).
        path = self.tmp / self.c.coordinator / "checkouts" / ".checkouts.json"
        table = json.loads(path.read_text())
        for row in table["checkouts"]:
            row["keys"] = []
        path.write_text(json.dumps(table))
        [job] = self.c.run("j2", timeout_s=40.0)
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual((self.seen / "j2").read_text(), "built from v1")
        self.assertEqual(len(self.builds()), 2, self.builds())  # built again there
        self.assertEqual([e["job"] for e in self.c.events("build_keys_lost")], ["j2"])
        self.assertEqual(self.c.events("tree_unusable"), [])


class TestReadersAndWritersOfOneCheckout(SharedCheckoutCase):
    """Two jobs of one identity whose builds have different keys (another command) and the same
    outputs: neither job's build runs while a shard of the other reads those outputs."""

    def submit_other_build(self, job_id: str, go: Path | None = None) -> None:
        """A job of the same sources with a build of its own command that writes `out` too: it
        takes `out/x` away and, once `go` exists, makes it again."""
        env = {"BUILD_LOG": str(self.log), **({"GO": str(go)} if go else {})}
        cmd = ("import os, pathlib, time\n"
               "with open(os.environ['BUILD_LOG'], 'a') as f: f.write(os.getcwd() + '\\n')\n"
               "pathlib.Path('out').mkdir(exist_ok=True)\n"
               "pathlib.Path('out/x').unlink(missing_ok=True)\n"
               "go = os.environ.get('GO')\n"
               "while go and not os.path.exists(go): time.sleep(0.05)\n"
               "pathlib.Path('out/x').write_text('built from ' + open('src.txt').read())\n")
        self.submit_raw(job_id, [{"id": "C", "kind": "build", "cmd": [sys.executable, "-c", cmd], "outputs": ["out"],
                                  "cores": 1, "mem_gib": 0.5, "expected_s": 5, "env": env}])

    @contextlib.contextmanager
    def held(self) -> Iterator[Path]:
        """The file a shard given it waits for: there at the end, a failed check included, so that
        no shard outlives the test."""
        go = self.tmp / "go"
        try:
            yield go
        finally:
            go.write_text("")

    def tick(self, n: int = 10) -> None:
        for _ in range(n):
            self.c.tick()
            time.sleep(0.05)

    def test_a_build_waits_for_another_jobs_readers_of_its_outputs(self) -> None:
        with self.held() as go:
            self.submit("reader", go=go)
            self.c.run("reader", until=lambda: self.row("reader", "T")["state"] == "running")
            self.submit_other_build("writer")
            self.tick()
            self.assertEqual(self.row("reader", "T")["state"], "running")
            writer = self.row("writer", "C")
            self.assertEqual((writer["state"], writer["blocked_why"]), ("ready", "writes"))
        jobs = self.c.run(["reader", "writer"])
        self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
        self.assertEqual((self.seen / "reader").read_text(), "built from v1")
        self.assertEqual(len(self.builds()), 2, self.builds())
        self.assertEqual(len(set(self.builds())), 1, self.builds())  # both builds ran in one checkout

    def test_a_reader_waits_for_another_jobs_build_of_what_it_reads(self) -> None:
        self.submit("first")
        self.c.run("first")
        with self.held() as go:
            self.submit_other_build("writer", go=go)
            self.c.run("writer", until=lambda: self.row("writer", "C")["state"] == "running")
            self.submit("reader")  # its build is done by the first job's key; its task reads `out`
            self.tick()
            self.assertEqual(self.row("writer", "C")["state"], "running")
            build, task = self.row("reader", "B"), self.row("reader", "T")
            self.assertEqual((build["state"], task["state"], task["blocked_why"]), ("done", "ready", "writes"))
        jobs = self.c.run(["writer", "reader"])
        self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
        self.assertEqual((self.seen / "reader").read_text(), "built from v1")

    def test_readers_of_two_jobs_run_together(self) -> None:
        with self.held() as go:
            self.submit("j1", go=go)
            self.submit("j2", go=go)
            self.c.run(["j1", "j2"], until=lambda: all(self.row(j, "T")["state"] == "running" for j in ("j1", "j2")))
        self.assertEqual([j["state"] for j in self.c.run(["j1", "j2"])], ["done", "done"])


class TestCancelOneSharer(SharedCheckoutCase):
    def test_cancelling_one_job_leaves_the_other_running_in_their_checkout(self) -> None:
        go = self.tmp / "go"
        self.submit("j1", go=go)
        self.submit("j2", go=go)
        self.c.run(["j1", "j2"], until=lambda: all(self.row(j, "T")["state"] == "running" for j in ("j1", "j2")))
        self.store.request_cancel("j1")
        self.c.run("j1")
        self.assertEqual(self.store.get_job("j1")["state"], "cancelled")
        self.assertEqual(self.row("j2", "T")["state"], "running")
        go.write_text("")
        [job] = self.c.run("j2")
        self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
        self.assertEqual((self.seen / "j2").read_text(), "built from v1")
        self.assertEqual(len(self.builds()), 1, self.builds())
        rows = self.checkouts()
        self.assertEqual([r["state"] for r in rows], ["ready"])


if __name__ == "__main__":
    import unittest

    unittest.main()
