# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Jobs share a checkout on a build server only when they have one source identity and one build
recipe (docs/scheduling.md, "Build outputs per machine"): a build of another recipe replaces the
outputs under the shards that read them. A job that holds a checkout keeps it until it ends."""

from __future__ import annotations

import json
import sys
import time
import unittest
from pathlib import Path
from typing import Any

from dasteam.queue import source
from dasteam.queue.checkouts import CheckoutPool, KeysGone
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.scheduler import build_keys, checkout_key, job_keys, source_identity

from test_checkouts import _Case, _repo, coordinator
from test_shared_checkouts import SharedCheckoutCase

WAIT = ("import os, pathlib, shutil, sys, time\n"
        "seen = pathlib.Path(os.environ['SEEN'])\n"
        "def wait(name, s):\n"
        "    end = time.time() + s\n"
        "    while not (seen / name).exists() and time.time() < end: time.sleep(0.05)\n")
# Reads its build's output only once the other job's build has replaced its own (or 10 s went by).
READER = WAIT + ("(seen / 'reading').write_text('')\nwait('replaced', 10)\n"
                 "got = open('out/x').read()\nprint(got, os.getcwd())\nsys.exit(got != 'one')\n")
# Builds the same output another way, while the other job's reader runs.
REBUILD = WAIT + ("wait('reading', 20)\nshutil.rmtree('out', ignore_errors=True)\n(seen / 'replaced').write_text('')\n"
                  "time.sleep(1.0)\nos.mkdir('out')\nopen('out/x', 'w').write('two')\n")


def _build(text: str) -> str:
    return ("import os, pathlib\npathlib.Path('out').mkdir(exist_ok=True)\n"
            f"open('out/x', 'w').write({text!r})\n"
            "with open(os.environ['BUILD_LOG'], 'a') as f: f.write(os.getcwd() + '\\n')\n")


# Leaves its directory in a file of its name, once `GO` exists when it has one.
WHERE = ("import os, pathlib, time\nwhile os.environ.get('GO') and not os.path.exists(os.environ['GO']): time.sleep(0.05)\n"
         "pathlib.Path(os.environ['SEEN'], os.environ['NAME']).write_text(os.getcwd())\n")


class RecipeCase(SharedCheckoutCase):
    def shard(self, sid: str, cmd: str, *, kind: str = "task", after: tuple[str, ...] = (), **env: str) -> dict[str, Any]:
        s: dict[str, Any] = {"id": sid, "kind": kind, "cores": 1, "mem_gib": 0.5, "expected_s": 5,
                             "cmd": [sys.executable, "-c", cmd],
                             "env": {"SEEN": str(self.seen), "BUILD_LOG": str(self.log), **env}}
        if kind != "build":
            s["after"] = list(after)
        s.update({"outputs": ["out"]} if kind == "build" else {"no_writes": True})
        return s

    def where(self, name: str) -> str:
        return (self.seen / name).read_text()

    def held(self, job: str) -> bool:
        """Whether job `job` holds a prepared checkout; read under the table's lock, since the
        runners write it (and the first one creates it)."""
        return any(job in r["jobs"] and r.get("ready_for") for r in self.c.workers[self.c.coordinator].checkouts.rows())


class TestRecipesShareNoCheckout(RecipeCase):
    def test_a_build_of_another_recipe_does_not_replace_what_a_reader_reads(self) -> None:
        self.submit_raw("j1", [self.shard("B", _build("one"), kind="build"), self.shard("T", READER, after=("B",))])
        self.c.run("j1", until=lambda: (self.seen / "reading").exists())
        self.submit_raw("j2", [self.shard("B", REBUILD, kind="build"),
                               self.shard("T", "import sys; sys.exit(open('out/x').read() != 'two')", after=("B",))])
        jobs = self.c.run(["j1", "j2"])
        self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
        self.assertEqual(len(self.checkouts()), 2)

    def test_jobs_of_one_recipe_share_and_a_job_without_builds_has_its_own_class(self) -> None:
        go = self.tmp / "go"
        for j, text in (("j1", "one"), ("j2", "one"), ("j3", "two")):
            self.submit_raw(j, [self.shard("B", _build(text), kind="build"),
                                self.shard("T", WHERE, after=("B",), NAME=j, GO=str(go))])
        for j in ("n1", "n2"):
            self.submit_raw(j, [self.shard("T", WHERE, NAME=j, GO=str(go))])
            self.c.run(j, until=lambda: self.row(j, "T")["state"] == "running" and self.held(j))
        ids = ["j1", "j2", "j3", "n1", "n2"]
        self.c.run(ids, until=lambda: all(self.row(j, "T")["state"] == "running" for j in ids))
        go.write_text("")
        self.assertEqual([j["state"] for j in self.c.run(ids)], ["done"] * 5)
        self.assertEqual(self.where("j1"), self.where("j2"))
        self.assertEqual(self.where("n1"), self.where("n2"))
        self.assertEqual(len({self.where(j) for j in ids}), 3)
        self.assertEqual(len(self.builds()), 2, self.builds())  # one per recipe


class TestAJobKeepsItsCheckout(RecipeCase):
    def test_a_job_that_holds_one_from_before_recipes_keeps_it_over_a_restart(self) -> None:
        go = self.tmp / "go"
        self.submit_raw("j1", [self.shard("B", _build("one"), kind="build"),
                               self.shard("T", WHERE, after=("B",), NAME="T", GO=str(go)),
                               self.shard("U", WHERE, after=("T",), NAME="U")])
        self.c.run("j1", until=lambda: self.row("j1", "T")["state"] == "running" and self.held("j1"))
        # As the code before recipes left it: a lease of the source identity alone.
        ident = source_identity(self.store.get_job("j1")["manifest"])
        with self.c.workers[self.c.coordinator].checkouts._locked() as rows:  # its runners write the table too
            for row in rows:
                row["tree"] = ident
        self.c.tick_workers()
        self.c.restart()
        self.submit_raw("j2", [self.shard("B", _build("two"), kind="build"),
                               self.shard("T", WHERE, after=("B",), NAME="j2")])
        go.write_text("")
        jobs = self.c.run(["j1", "j2"])
        self.assertEqual([j["state"] for j in jobs], ["done", "done"], json.dumps([j["shards"] for j in jobs]))
        self.assertEqual(self.where("U"), self.where("T"))  # the same checkout, not an empty one
        self.assertNotEqual(self.where("j2"), self.where("T"))
        self.assertEqual(len(self.builds()), 2, self.builds())
        self.assertEqual(self.c.events("tree_unusable") + self.c.events("build_keys_lost"), [])


def _job(jid: str, builds: dict[str, tuple[str, list[str]]], tree: str = "t1") -> dict[str, Any]:
    shards = [{"id": b, "kind": "build", "cmd": cmd, "cwd": "/ws", "writes": [f"/ws/{w}" for w in ws]}
              for b, (cmd, ws) in builds.items()] + [{"id": "T", "kind": "task", "cmd": "t"}]
    return {"id": jid, "manifest": {"workspace": "/ws", "source": {"tree": tree, "commit": "c", "root": "/ws"}, "shards": shards}}


class TestTheKey(unittest.TestCase):
    def test_it_is_of_the_whole_set_of_outputs_and_keys(self) -> None:
        a = _job("a", {"ir": ("lake build IR SL", ["ir/.lake"]), "mv": ("lake build Move", ["mv/.lake"])})
        renamed = _job("b", {"x": ("lake build Move", ["mv/.lake"]), "y": ("lake build IR SL", ["ir/.lake"])})
        self.assertEqual(checkout_key(a), checkout_key(renamed))  # the builds' names and order are no part
        others = [_job("c", {"ir": ("lake build IR", ["ir/.lake"]), "mv": ("lake build Move", ["mv/.lake"])}),
                  _job("d", {"ir": ("lake build IR SL", ["ir/.lake"])}),  # a subset
                  _job("e", {"ir": ("lake build IR SL", ["."]), "mv": ("lake build Move", ["."])}),  # nested outputs
                  _job("f", {}), _job("g", {"ir": ("lake build IR SL", ["ir/.lake"]), "mv": ("lake build Move", ["mv/.lake"])}, tree="t2")]
        self.assertEqual(len({checkout_key(j) for j in [a, *others]}), 6)
        self.assertEqual(checkout_key(_job("f", {})), checkout_key(_job("g", {})))
        self.assertEqual(job_keys(a).builds, build_keys(a))
        self.assertTrue(all(job_keys(j).shares for j in [a, *others]))

    def test_a_job_that_holds_a_checkout_is_named_by_it(self) -> None:
        new = checkout_key(_job("a", {"b": ("x", ["out"])})).removeprefix("tree:")
        cases: list[tuple[str, dict[str, Any], str]] = [
            ("none held", {"w": {"leases": {}, "trees": {}}}, new),
            ("held by its recipe", {"w": {"leases": {"a": new}, "trees": {"a": "c"}}}, new),
            ("held from before recipes", {"w": {"leases": {"a": "t1"}, "trees": {"a": "c"}}}, "t1"),
            ("both", {"v": {"leases": {"a": new}}, "w": {"leases": {"a": "t1"}}}, "t1"),
            ("on a worker of older code", {"v": {"leases": {"a": new}}, "w": {"trees": {"a": "c"}}}, "t1"),
            ("another job's on a worker of older code", {"w": {"trees": {"z": "c"}}}, new)]
        for name, states, want in cases:
            with self.subTest(name):
                job = _job("a", {"b": ("x", ["out"])})
                Dispatcher._note_held([job], states)
                self.assertEqual(job_keys(job).lease, want)


class TestKeysOfOneCheckout(_Case):
    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"src.txt": "v1", ".gitignore": ".lake/\n"})
        self.trees = self.tmp / "trees"
        self.trees.mkdir()

    def test_outputs_are_relied_on_only_in_a_checkout_of_the_same_recipe(self) -> None:
        pool = CheckoutPool(self.trees, str(self.git_root), limit=4)
        snap, why = source.snapshot(self.ws, self.git_root, ensure_project=coordinator(self.git_root),
                                    max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why

        def prepare(job: str, tree: str, *need: str) -> tuple[Path, str]:
            return pool.prepare(job, snap.project, snap.commit, sync=True, tree=tree, share=True, need_keys=need)

        path, _ = prepare("j1", "t recipe:1")
        self.assertEqual(pool.leases(), {"j1": "t recipe:1"})
        pool.note_key("j1", [""], "K")
        self.assertNotEqual(prepare("j2", "t recipe:2")[0], path)
        pool.release({"j2"}, time.time())
        self.assertEqual((pool.keys_by_checkout(), pool.leases()), ({"t recipe:1": ["K"]}, {"j2": "t recipe:2"}))
        with self.assertRaises(KeysGone):
            prepare("j3", "t recipe:3", "K")
        self.assertEqual(prepare("j4", "t recipe:1", "K")[0], path)


if __name__ == "__main__":
    unittest.main()
