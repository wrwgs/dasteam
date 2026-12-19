"""Every shard that is no build states `after`: the build shards of its own job it needs, or [] when
it needs none. A manifest with a shard that states none is refused at validation (`queue submit`,
`queue run`, `queue validate`), naming the shard and its job; a single command states it with
`--after none`. The job keeps the manifest as submitted (`jobs.submitted`, schema 30), and the
store no longer keeps `job_submits`."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from typing import Any

from dasteam.config import QueueConfig, load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.graph import QueueGraph
from dasteam.queue.manifest import validate_manifest
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import EX_USAGE, UsageError
from cluster import git_server_toml, git_workspace

QUEUE = "default"
BUILD = {"id": "b", "kind": "build", "cmd": ["true"], "outputs": ["out"]}
REFUSAL = "name the build shards it needs, or after = [] if it needs none"


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.ws = git_workspace(self.root / "ws")
        self.home = self.root / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text(git_server_toml(self.root / "git"))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=8)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def validate(self, shards: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards, **extra},
                                        base_dir=self.ws, check_paths=False)
        return manifest


class TestValidation(_Case):
    def test_a_task_without_after_is_refused_naming_the_shard_and_the_job(self) -> None:
        with self.assertRaises(UsageError) as cm:
            self.validate([BUILD, {"id": "t", "cmd": ["true"]}], label="nightly checks")
        self.assertEqual(str(cm.exception), f"shard 't' of job 'nightly checks' states no 'after': {REFUSAL}")

    def test_the_submit_label_names_the_job(self) -> None:
        with self.assertRaisesRegex(UsageError, "^shard 't' of job 'given' states no 'after'"):
            validate_manifest({"workspace": str(self.ws), "label": "in file", "shards": [{"id": "t", "cmd": "x"}]},
                              base_dir=self.ws, check_paths=False, label="given")

    def test_an_after_of_null_states_none(self) -> None:
        with self.assertRaisesRegex(UsageError, "^shard 't' of its job \\(no label\\) states no 'after'"):
            self.validate([{"id": "t", "cmd": ["true"], "after": None}])

    def test_after_empty_is_accepted(self) -> None:
        """Where the same shard without the key is refused."""
        with self.assertRaisesRegex(UsageError, "^shard 't' .* states no 'after'"):
            self.validate([{"id": "t", "cmd": ["true"]}])
        m = self.validate([{"id": "t", "cmd": ["true"], "after": []}])
        self.assertEqual([(s["id"], s["kind"], s["after"]) for s in m["shards"]], [("t", "task", [])])

    def test_a_named_build_is_accepted(self) -> None:
        """Where the same shard without the key is refused."""
        with self.assertRaisesRegex(UsageError, "^shard 't' .* states no 'after'"):
            self.validate([BUILD, {"id": "t", "cmd": ["true"]}])
        m = self.validate([BUILD, {"id": "t", "cmd": ["true"], "after": ["b"]}])
        self.assertEqual([(s["id"], s["after"]) for s in m["shards"]], [("b", []), ("t", ["b"])])

    def test_a_build_needs_no_after_and_defaults_may_state_it(self) -> None:
        m = self.validate([BUILD, {"id": "t", "cmd": ["true"]}], defaults={"after": []})
        self.assertEqual([s["after"] for s in m["shards"]], [[], []])
        self.assertNotIn("test_only", m)

    def test_a_recipe_task_without_after_is_refused(self) -> None:
        path = self.root / "queue.toml"
        path.write_text(f'project = "p"\n[defaults]\ncwd_base = "{self.ws}"\n'
                        '[nodes.t]\ncmd = ["true"]\nkind = "task"\n'
                        '[nodes.u]\ncmd = ["true"]\nkind = "task"\nafter = []\n'
                        '[recipes.bad]\nlabel = "Bad recipe"\nnodes = ["t"]\n'
                        '[recipes.good]\nnodes = ["u"]\n', encoding="utf-8")
        g = QueueGraph.load(path)
        with self.assertRaisesRegex(UsageError, "^shard 't' of job 'Bad recipe' states no 'after'"):
            g.compile_target("bad", check_paths=False)
        m, _ = g.compile_target("good", check_paths=False)
        self.assertEqual(m["shards"][0]["after"], [])


class TestSubmit(_Case):
    def q(self, *argv: str) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), "submit", "--who", "Hector", "--no-notify", *argv])
        return rc, err.getvalue()

    def manifest_file(self, shards: list[dict[str, Any]]) -> str:
        path = self.root / "m.json"
        path.write_text(json.dumps({"label": "m", "workspace": str(self.ws), "shards": shards}))
        return str(path)

    def submitted(self) -> list[tuple[dict[str, Any], dict[str, Any]]]:
        """Each job's stored submitted manifest and its normalized one, oldest first."""
        rows = self.store.query_sql("SELECT submitted, manifest FROM jobs ORDER BY created_at")
        return [(json.loads(r["submitted"]), json.loads(r["manifest"])) for r in rows]

    def test_a_manifest_without_after_is_refused_and_nothing_is_queued(self) -> None:
        rc, err = self.q("-m", self.manifest_file([BUILD, {"id": "t", "cmd": ["true"]}]))
        self.assertEqual((rc, err), (EX_USAGE, f"queue: shard 't' of job 'm' states no 'after': {REFUSAL}\n"))
        self.assertEqual(self.store.query_sql("SELECT COUNT(*) AS n FROM jobs")[0]["n"], 0)

    def test_the_job_keeps_what_was_submitted(self) -> None:
        rc, err = self.q("-m", self.manifest_file([BUILD, {"id": "t", "cmd": ["true"], "after": ["b"]}]))
        self.assertEqual(rc, 0, err)
        [(sub, norm)] = self.submitted()
        self.assertNotIn("after", sub["shards"][0])  # missing stays missing
        self.assertEqual([s["after"] for s in norm["shards"]], [[], ["b"]])
        [job] = self.store.list_jobs(queue_name=QUEUE)
        self.assertNotIn("submitted", self.store.get_job(job["id"]))

    def test_a_single_command_that_is_no_build_states_after_none(self) -> None:
        rc, err = self.q("--no-writes", "--label", "probe", "--cwd", str(self.ws), "--", "true")
        self.assertEqual((rc, err), (EX_USAGE, "queue: shard 'main' of job 'probe' states no 'after': pass --after none "
                                        "if the command needs no build; a command that needs a build goes in a "
                                        "recipe or a manifest with that build shard\n"))
        rc, err = self.q("--no-writes", "--after", "none", "--label", "probe", "--cwd", str(self.ws), "--", "true")
        self.assertEqual(rc, 0, err)
        [(sub, norm)] = self.submitted()
        self.assertEqual((sub["shards"][0]["after"], norm["shards"][0]["after"]), ([], []))

    def test_a_single_build_command_needs_no_after(self) -> None:
        rc, err = self.q("--writes", str(self.ws / "out"), "--cwd", str(self.ws), "--", "true")
        self.assertEqual(rc, 0, err)


class TestSchema(_Case):
    def test_upgrade_from_29_adds_submitted_and_drops_job_submits(self) -> None:
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("ALTER TABLE jobs DROP COLUMN submitted")
        conn.execute("CREATE TABLE job_submits (job_id TEXT PRIMARY KEY, created_at REAL NOT NULL, "
                     "who TEXT NOT NULL, team TEXT NOT NULL, test_only INTEGER NOT NULL)")
        conn.execute("PRAGMA user_version = 29")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)  # migrates
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        tables = {r["name"] for r in self.store.query_sql("SELECT name FROM sqlite_master WHERE type = 'table'")}
        self.assertNotIn("job_submits", tables)
        manifest = self.validate([{"id": "t", "cmd": ["true"], "after": []}])
        self.store.submit_job(job_id="j1", queue_name=QUEUE, who="Hector", team="t", prio="medium", label="x",
                              manifest=manifest)  # an older caller passes no submitted form
        self.assertEqual(self.store.query_sql("SELECT submitted FROM jobs WHERE id = 'j1'"), [{"submitted": None}])


if __name__ == "__main__":
    unittest.main()
