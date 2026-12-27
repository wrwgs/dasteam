# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Queue commands with a separate client home and a real loopback daemon."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import threading
from types import ModuleType
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.queue import results, source
from dasteam.queue.cli import COMMANDS, run_cli
from dasteam.store.db import LocalStore
from dasteam.util import host_name

from cluster import git_server_toml, git_workspace
from test_archive_transfer import _git
from test_host_trees import TempDirCase


class TestQueueRemote(TempDirCase):
    def setUp(self) -> None:
        super().setUp()
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))
        self.home = self.tmp / "client"
        server_home = self.tmp / "server"
        self.git_root = self.tmp / "git"
        for home in (self.home, server_home):
            home.mkdir()
            (home / "config.toml").write_text(git_server_toml(self.git_root), encoding="utf-8")
        self.ws = git_workspace(self.tmp / "ws")
        self.graph = self.ws / "queue.toml"
        self.graph.write_text('[nodes.check]\ncmd = ["true"]\nafter = []\nno_writes = true\n', encoding="utf-8")
        cfg = load_config(home=server_home)
        self.store = LocalStore(cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team")
        self.store.join_session(session_id="arch", agent="Arch", topics=["team"], role="architect", status="testing")
        self.store.join_session(session_id="dev", agent="Dev", topics=["team"], status="testing")
        server, _ = start_daemon(cfg, host="127.0.0.1", port=0, token="test-token")
        self.url = f"http://127.0.0.1:{server.server_address[1]}"
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.commands = set()

    def q(self, command: str, *args: str, rc: int = 0) -> str:
        self.commands.add(command)
        buf = io.BytesIO()
        err = io.StringIO()
        with io.TextIOWrapper(buf, encoding="utf-8") as out:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                try:
                    actual = run_cli(["--home", str(self.home), "--url", self.url, "--token", "test-token",
                                      "--queue", "default", command, *args])
                except SystemExit as exc:
                    actual = exc.code
            self.assertEqual(actual, rc, f"{command}: {err.getvalue()}")
            out.flush()
            return err.getvalue() if rc else buf.getvalue().decode("utf-8")

    def submit_writer(self) -> str:
        writer = self.tmp / "writer.toml"
        writer.write_text(f'workspace = "{self.ws}"\n[[shards]]\nid = "main"\nkind = "task"\n'
                          'after = []\noutputs = ["res.txt"]\ncmd = ["true"]\n', encoding="utf-8")
        out = self.q("submit", "--json", "--who", "Dev", "--no-notify", "--manifest", str(writer))
        return json.loads(out)["id"]

    def keep_result(self, jid: str) -> None:
        src = self.store.get_job(jid)["manifest"]["source"]
        bare = str(source.bare_path(self.git_root, src["project"]))
        tree = self.tmp / "writer"
        _git(self.tmp, "clone", "--quiet", "--no-checkout", bare, str(tree))
        _git(tree, "checkout", "--quiet", "--detach", src["commit"])
        (tree / "res.txt").write_text("the result", encoding="utf-8")
        result = results.make_result(str(tree), url=bare, ref=results.result_ref(jid, "main", 1),
                                     commit=src["commit"], overlays=[], paths=["res.txt"], job=jid, shard="main",
                                     max_file_bytes=1024, max_total_bytes=1024)
        self.store.update_job_state(job_id=jid, state="done", shards=[
            {"shard_id": "main", "state": "done", "attempts": 1, "exit_code": 0, "result": result},
        ])

    def test_each_command_with_a_remote_store(self) -> None:
        self.store.create_topic("other")
        task = self.store.add_task(topic="team", title="Review", assigner="Arch", owner="Dev", notify=False)
        with mock.patch.dict(os.environ, DASTEAM_TOKEN="test-token"), contextlib.redirect_stdout(io.StringIO()):
            rc = msg_cli(["--home", str(self.home), "--url", self.url, "task", "move", str(task["id"]),
                          "--as", "Arch", "--topic", "other", "--backlog"])
        self.assertEqual(rc, 0)
        self.assertEqual(self.store.get_task(task_id=task["id"])["topic"], "other")

        jid = self.submit_writer()
        recipe = ("--file", str(self.graph), "check")
        manifest = self.tmp / "manifest.json"
        manifest.write_text(self.q("graph", *recipe, "--print"), encoding="utf-8")
        self.assertIn("valid:", self.q("validate", str(manifest)))
        run = json.loads(self.q("run", *recipe, "--json", "--who", "Dev", "--prio", "high", "--reason", "test"))
        other = run["id"]
        self.assertIn(jid, self.q("list"))
        self.assertIn(f"{other} denied", self.q("deny", other, "test", "--who", "Arch"))
        self.q("prio", other, "low", "--who", "Dev")
        self.assertEqual(self.store.get_job(other)["prio"], "low")
        self.q("prio", jid, "high", "--reason", "test", "--who", "Dev")
        self.assertIn(f"{jid} approved", self.q("approve", jid, "--who", "Arch"))
        self.q("cancel", other, "--who", "Dev")
        self.assertTrue(self.store.get_job(other)["cancel_requested"])
        self.q("unpin", jid)
        self.q("hold", "--reason", "test", "--who", "Arch")
        self.assertTrue(self.store.get_queue_meta("default", "hold")["active"])
        self.q("resume", "--who", "Arch")
        self.assertIsNone(self.store.get_queue_meta("default", "hold"))

        self.keep_result(jid)
        self.store.put_attempt_file(jid, "main", 1, "log", b"the log\n")
        self.store.put_attempt_file(jid, "main", 1, "out/report.txt", b"the report")
        self.assertEqual(self.q("out", jid, "main"), "report.txt\t10\n")
        self.assertEqual(self.q("out", jid, "main", "report.txt"), "the report")
        self.assertIn("the log", self.q("show", f"{jid}/main"))
        for command in ("status", "wait"):
            self.assertEqual(json.loads(self.q(command, jid, "--json"))["state"], "done")
        self.assertIn("applied 1 files", self.q("apply", jid))
        self.assertEqual((self.ws / "res.txt").read_text(encoding="utf-8"), "the result")
        result = self.store.get_job(jid)["shards"][0]["result"]
        self.assertEqual(result["apply"]["state"], "applied")

        self.q("worker", "--once", "--name", "test-worker", "--checkouts", str(self.tmp / "checkouts"))
        self.assertEqual(json.loads(self.q("workers", "--json"))["queue"], "default")
        self.assertIn("must run on the host owning state.db", self.q("serve", "--once", rc=64))
        self.assertIsNone(json.loads(self.q("load", "--json"))["tick"])
        self.assertEqual(
            json.loads(self.q("history", "--json")),
            {"queue": "default", "items": [], "total": 0, "limit": 20, "truncated": False},
        )
        self.assertEqual(json.loads(self.q("predictor", "--json"))["queue"], "default")
        self.assertIn("0 runs stored", self.q("run-data", "rebuild"))
        self.assertEqual(json.loads(self.q("run-data", "show", "--json")), [])

        # The training commands use client files only. Exercise their CLI without starting PyTorch.
        trainers = {"train-serve": "serve", "train-init": "init", "train-range": "init", "train-eval": "holdout"}
        modules, functions = {}, {}
        for cmd, module in trainers.items():
            name = f"dasteam.train.{module}"
            modules.setdefault(name, ModuleType(name))
            functions[cmd] = mock.Mock(return_value=0)
            setattr(modules[name], f"run_{cmd.replace('-', '_')}", functions[cmd])
        with mock.patch.dict(sys.modules, modules):
            for cmd, fn in functions.items():
                self.q(cmd)
                fn.assert_called_once()
        self.assertEqual(self.commands, set(COMMANDS))

    def test_apply_records_an_error_remotely_and_can_retry(self) -> None:
        jid = self.submit_writer()
        self.keep_result(jid)
        with mock.patch.object(results, "apply_result", side_effect=results.ResultError("apply control")):
            self.assertIn("cannot apply: apply control", self.q("apply", jid, rc=1))
        result = self.store.get_job(jid)["shards"][0]["result"]
        self.assertEqual(result["apply"], {"state": "error", "error": "apply control", "by": "queue apply"})
        self.assertIn("applied 1 files", self.q("apply", jid))

    def test_predictor_reports_remote_store_and_dispatcher_host(self) -> None:
        text = self.q("predictor")
        self.assertNotIn("predictor default", text)
        self.assertIn(self.url, text)
        self.assertIn("not reading the dispatcher's weights or outcome log on this host", text)
        got = json.loads(self.q("predictor", "--json"))
        self.assertEqual(got["queue"], "default")
        self.assertFalse(got["local"])
        self.assertEqual(got["remote_store"], self.url)
        self.assertIsNone(got["dispatcher_host"])
        self.assertIn(self.url, got["notice"])

        self.store.set_queue_meta("default", "last_tick", {
            "t": 1_000_000.0,
            "model": {"setting": "model", "per_machine": False, "predictor": "model",
                      "steps": 5433, "written_at": 999_990.0},
        })
        with mock.patch("dasteam.platform.singleton.holder", return_value={"host": "dev2", "pid": 99}):
            text2 = self.q("predictor")
            got2 = json.loads(self.q("predictor", "--json"))
        self.assertNotIn("predictor default", text2)
        self.assertIn("dev2", text2)
        self.assertIn(self.url, text2)
        self.assertIn("last tick on dev2: model planning (5,433 steps)", text2)
        self.assertEqual(got2["dispatcher_host"], "dev2")
        self.assertEqual(got2["model"]["predictor"], "model")

    def test_predictor_reads_locally_when_remote_store_dispatcher_runs_here(self) -> None:
        with mock.patch("dasteam.platform.singleton.holder", return_value={"host": host_name(), "pid": os.getpid()}):
            text = self.q("predictor")
            got = json.loads(self.q("predictor", "--json"))
        self.assertIn("queue default: predictor default", text)
        self.assertNotIn("not reading", text)
        self.assertEqual(got["queue"], "default")
        self.assertTrue(got["local"])
        self.assertNotIn("notice", got)
        self.assertEqual(got["predictor"], "default")
