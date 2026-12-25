# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`queue prio`: move a queued or running job to another class."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX
from dasteam.queue.scheduler import Accounts, History, effective_prio, plan
from dasteam.store.db import LocalStore
from dasteam.util import now_ts
from cluster import COORDINATOR, git_server_toml, git_workspace, worker_view


class TestQueuePrio(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        (self.home / "config.toml").write_text(git_server_toml(self.home / "git"))
        self.ws = git_workspace(self.home / "ws")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for t in ("t", "solo"):
            self.store.create_topic(t)
        self.store.join_session(session_id="a", agent="Priam", topics=["t"], role="architect", status="designing")
        self.store.join_session(session_id="m", agent="Paris", topics=["t"], role="manager", status="managing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="benchmarking")
        self.store.join_session(session_id="o", agent="Aeneas", topics=["t"], status="building")
        self.store.join_session(session_id="s", agent="Solo", topics=["solo"], status="alone")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                rc = queue_cli(["--home", str(self.home), *argv])
            except SystemExit as e:  # a usage error the parser finds
                rc = int(e.code or 0)
        return rc, out.getvalue(), err.getvalue()

    def submit(self, who: str, *extra: str) -> str:
        rc, out, err = self.q("submit", "--who", who, "--no-writes", "--after", "none", "--cwd", str(self.ws), *extra, "--", "true")
        self.assertEqual(rc, 0, err)
        return out.split()[0]

    def approval_mail(self) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "approval"]

    def events(self, ev: str) -> list[dict]:
        path = self.cfg.logs_dir / "queue-default.jsonl"
        lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
        return [r for r in map(json.loads, lines) if r["ev"] == ev]

    def test_class_changes_and_is_logged_and_shown(self) -> None:
        jid = self.submit("Hector", "--label", "suite")
        rc, out, err = self.q("prio", jid, "low", "--who", "Hector")
        self.assertEqual((rc, out.strip()), (0, f"{jid} medium -> low"), err)
        job = self.store.get_job(jid)
        self.assertEqual((job["prio"], job["approval"]), ("low", None))
        self.assertEqual([(e["job"], e["by"], e["old"], e["new"]) for e in self.events("prio")],
                         [(jid, "Hector", "medium", "low")])
        shown = self.q("show", jid)[1]
        self.assertIn(" low ", shown.splitlines()[0])
        self.assertIn("\n  prio: medium -> low by Hector, ", shown)
        self.assertIn("  prio: medium -> low by Hector, ", self.q("show", jid, "--full")[1])
        self.assertEqual(self.approval_mail(), [])  # lowering asks no one

    def test_unstarted_shards_are_scheduled_in_the_new_class(self) -> None:
        older = self.submit("Hector", "--cores", "3", "--label", "older")
        newer = self.submit("Aeneas", "--cores", "3", "--label", "newer")
        cfg = QueueConfig(target_cpu=1.0, mem_reserve_gib=0.0)

        def first_start() -> list[str]:
            jobs = self.store.list_jobs(queue_name="default", active_only=True)
            pr = plan(jobs=jobs, running=[],
                      accounts=Accounts(), history=History([]), cfg=cfg, now=now_ts(), workers=[worker_view(cfg, COORDINATOR, cores_effective=4.0, outside_busy_cores=0.0, mem_headroom_gib=64.0, running=[])])
            return [s.job_id for s in pr.starts]

        self.assertEqual(first_start(), [older])  # room for one: the older job of the same class
        self.assertEqual(self.q("prio", older, "low", "--who", "Hector")[0], 0)
        self.assertEqual(first_start(), [newer])
        self.assertEqual(self.q("prio", older, "medium", "--who", "Hector")[0], 0)
        self.assertEqual(first_start(), [older])
        # A raise to high runs as medium until approved, then ahead of the older medium job.
        self.assertEqual(self.q("prio", newer, "high", "--who", "Aeneas", "--reason", "blocked on it")[0], 0)
        self.assertEqual(first_start(), [older])
        self.assertEqual(self.q("approve", newer, "--who", "Priam")[0], 0)
        self.assertEqual(first_start(), [newer])

    def test_a_job_with_a_shard_running_on_a_remote_worker_changes_class(self) -> None:
        manifest = self.home / "two.json"
        manifest.write_text(json.dumps({"version": 1, "label": "two", "workspace": str(self.ws),
                                        "defaults": {"cores": 3, "writes": []},
                                        "shards": [{"id": "s1", "cmd": ["true"], "after": []},
                                                   {"id": "s2", "cmd": ["true"], "after": []}]}))
        rc, out, err = self.q("submit", "--who", "Hector", "--manifest", str(manifest))
        self.assertEqual(rc, 0, err)
        jid = out.split()[0]
        newer = self.submit("Aeneas", "--cores", "3", "--label", "newer")
        self.store.update_job_state(job_id=jid, state="running", shards=[
            {"shard_id": "s1", "state": "running", "attempt_host": f"{REMOTE_HOST_PREFIX}w1"}])
        cfg = QueueConfig(target_cpu=1.0, mem_reserve_gib=0.0)

        def first_start() -> list[tuple[str, str]]:
            jobs = self.store.list_jobs(queue_name="default", active_only=True)
            pr = plan(jobs=jobs, running=[],
                      accounts=Accounts(), history=History([]), cfg=cfg, now=now_ts(), workers=[worker_view(cfg, COORDINATOR, cores_effective=4.0, outside_busy_cores=0.0, mem_headroom_gib=64.0, running=[])])
            return [(s.job_id, s.shard_id) for s in pr.starts]

        self.assertEqual(first_start(), [(jid, "s2")])
        self.assertEqual(self.q("prio", jid, "low", "--who", "Hector")[0], 0)
        self.assertEqual(self.store.get_job(jid)["prio"], "low")
        self.assertEqual(first_start(), [(newer, "main")])

    def test_high_waits_for_an_architect_and_runs_as_medium(self) -> None:
        jid = self.submit("Hector", "--label", "suite")
        self.assertEqual(self.q("prio", jid, "high", "--who", "Hector")[0], 64)  # no reason
        rc, out, _ = self.q("prio", jid, "high", "--who", "Hector", "--reason", "the release waits on it")
        self.assertEqual(rc, 0)
        self.assertIn(f"{jid} medium -> high; it runs as medium until an architect approves high", out)
        job = self.store.get_job(jid)
        self.assertEqual((job["prio"], job["approval"], effective_prio(job)), ("high", "pending", "medium"))
        mail = self.approval_mail()
        self.assertEqual(mail[-1]["to"], ["Priam"])
        self.assertIn(f"queue approve {jid}", mail[-1]["body"])
        self.assertIn("the release waits on it", mail[-1]["body"])
        self.assertEqual(self.events("prio")[-1]["approval"], "pending")
        shown = self.q("show", jid)[1]
        self.assertIn(" high? ", shown.splitlines()[0])
        self.assertIn("  high: the release waits on it (awaiting an architect's approval)", shown)
        self.assertEqual(self.q("approve", jid, "--who", "Priam")[0], 0)
        self.assertEqual(effective_prio(self.store.get_job(jid)), "high")
        # Lowered again, nothing of the job awaits or keeps an approval; a new raise asks again.
        self.assertEqual(self.q("prio", jid, "medium", "--who", "Hector")[0], 0)
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["approved_by"]), (None, None))
        self.assertNotIn("high:", self.q("show", jid)[1])
        # An architect's own raise is approved at once; a team without an architect has none to ask.
        self.assertEqual(self.q("prio", jid, "high", "--who", "Priam", "--reason", "now")[0], 0)
        self.assertEqual(self.store.get_job(jid)["approval"], "approved")
        solo = self.submit("Solo")
        self.assertEqual(self.q("prio", solo, "high", "--who", "Solo", "--reason", "x")[0], 64)
        self.assertEqual(self.store.get_job(solo)["prio"], "medium")

    def test_others_are_refused(self) -> None:
        jid = self.submit("Hector")
        rc, _, err = self.q("prio", jid, "low", "--who", "Aeneas")
        self.assertEqual(rc, 64)
        self.assertIn("only the job's submitter (Hector), or a manager or architect of team t", err)
        self.assertEqual(self.store.get_job(jid)["prio"], "medium")
        self.assertEqual(self.events("prio"), [])
        self.assertEqual(self.q("prio", jid, "low", "--who", "Solo")[0], 64)  # a manager of another team neither
        self.assertEqual(self.q("prio", jid, "low", "--who", "Paris")[0], 0)  # the team's manager
        self.assertEqual(self.q("prio", jid, "medium", "--who", "Priam")[0], 0)  # the team's architect

    def test_cancel_records_actor_and_checks_permission(self) -> None:
        jid = self.submit("Hector")
        rc, _, err = self.q("cancel", jid, "--who", "Aeneas")
        self.assertEqual(rc, 64)
        self.assertIn("only the job's submitter (Hector), or a manager or architect of team t", err)
        self.assertFalse(self.store.get_job(jid)["cancel_requested"])
        self.assertEqual(self.events("cancel"), [])

        rc, _, err = self.q("cancel", jid, "--who", "Hector")
        self.assertEqual(rc, 0, err)
        self.assertTrue(self.store.get_job(jid)["cancel_requested"])
        self.assertEqual([(e["job"], e.get("shard"), e["who"], e["by"]) for e in self.events("cancel")],
                         [(jid, None, "Hector", "Hector")])
        for who in ("Paris", "Priam"):
            other = self.submit("Hector")
            self.assertEqual(self.q("cancel", other, "--who", who)[0], 0)
            self.assertEqual(self.events("cancel")[-1]["by"], who)

    def test_parent_may_cancel_and_reprioritize_subagent_job_while_siblings_cannot(self) -> None:
        self.store.join_session(session_id="h-sub", agent="Hector.step", topics=[], status="testing")
        self.store.join_session(session_id="h-other", agent="Hector.other", topics=[], status="testing")
        self.store.add_task(topic="t", title="work", owner="Hector.step", assigner="Hector",
                            brief={"goal": "g", "done": "d", "cap": "1h"})
        jid = self.submit("Hector.step")

        # Sibling sub-agent and unrelated developer are refused.
        for outsider in ("Hector.other", "Aeneas"):
            rc, _, err = self.q("cancel", jid, "--who", outsider)
            self.assertEqual(rc, 64, outsider)
            self.assertIn("its parent (Hector)", err)
            self.assertEqual(self.q("prio", jid, "low", "--who", outsider)[0], 64, outsider)
        self.assertFalse(self.store.get_job(jid)["cancel_requested"])

        # Parent (developer Hector) may reprioritize and cancel its own sub-agent's job, even after sub-agent retires.
        self.assertEqual(self.q("prio", jid, "low", "--who", "Hector")[0], 0)
        self.store.leave_session(session_id="h-sub")
        rc, _, err = self.q("cancel", jid, "--who", "Hector")
        self.assertEqual(rc, 0, err)
        self.assertTrue(self.store.get_job(jid)["cancel_requested"])
        self.assertEqual((self.events("cancel")[-1]["who"], self.events("cancel")[-1]["by"]), ("Hector.step", "Hector"))

    def test_hold_resume_record_actor_and_show_who(self) -> None:
        for holder, resumer in (("Paris", "Priam"), ("Priam", "Paris")):
            rc, _, err = self.q("hold", "--reason", "deploy", "--who", holder)
            self.assertEqual(rc, 0, err)
            hold = self.store.get_queue_meta("default", "hold")
            self.assertEqual(hold["who"], holder)
            self.assertIn(f"[HOLD by {holder}: deploy]", self.q("list")[1])
            self.assertEqual(json.loads(self.q("list", "--json")[1])["hold"]["who"], holder)

            rc, out, err = self.q("resume", "--who", resumer)
            self.assertEqual(rc, 0, err)
            self.assertIn(f"resumed by {resumer}", out)
            self.assertIsNone(self.store.get_queue_meta("default", "hold"))
        # `--json` on resume reports actor and previous holder.
        self.assertEqual(self.q("hold", "--reason", "deploy", "--who", "Paris")[0], 0)
        rc, out, err = self.q("resume", "--who", "Priam", "--json")
        self.assertEqual(rc, 0, err)
        resumed = json.loads(out)
        self.assertEqual((resumed["queue"], resumed["active"], resumed["who"], resumed["held_by"]),
                         ("default", False, "Priam", "Paris"))
        self.assertEqual([(e["by"], e["reason"]) for e in self.events("hold")],
                         [("Paris", "deploy"), ("Priam", "deploy"), ("Paris", "deploy")])
        self.assertEqual([(e["by"], e["held_by"]) for e in self.events("resume")],
                         [("Priam", "Paris"), ("Paris", "Priam"), ("Priam", "Paris")])

    def test_hold_resume_refuse_a_developer_and_subagent(self) -> None:
        self.store.join_session(session_id="a-sub", agent="Priam.helper", topics=[], role="architect", status="helping")
        for actor in ("Hector", "Priam.helper"):
            for argv in (("hold", "--reason", "deploy"), ("resume",)):
                rc, _, err = self.q(*argv, "--who", actor)
                self.assertEqual(rc, 64, (actor, argv))
                self.assertIn(f"queue {argv[0]} is for a manager or architect of any team", err)
                self.assertIn("a hold stops every team's work and needs the owner's approval", err)
        self.assertIsNone(self.store.get_queue_meta("default", "hold"))
        self.assertEqual(self.events("hold"), [])
        self.assertEqual(self.events("resume"), [])

    def test_unclear_cases_are_refused(self) -> None:
        jid = self.submit("Hector")
        self.assertEqual(self.q("prio", jid, "urgent", "--who", "Hector")[0], 64)  # no such class
        self.assertEqual(self.q("prio", jid, "medium", "--who", "Hector")[0], 64)  # already medium
        self.assertEqual(self.q("prio", jid, "low", "--who", "Hector", "--reason", "x")[0], 64)
        self.assertEqual(self.q("prio", "0000-000000-none", "low", "--who", "Hector")[0], 64)
        sid = self.store.get_job(jid)["shards"][0]["shard_id"]
        self.store.update_job_state(job_id=jid, state="done", shards=[{"shard_id": sid, "state": "done"}])
        rc, _, err = self.q("prio", jid, "low", "--who", "Hector")
        self.assertEqual(rc, 64)
        self.assertIn("is done: only a queued or running job changes class", err)
        excl = self.submit("Hector", "--exclusive", "timing")
        self.assertEqual(self.q("prio", excl, "high", "--who", "Hector", "--reason", "x")[0], 64)
        self.assertEqual(self.q("prio", excl, "low", "--who", "Hector")[0], 0)  # lowering keeps its approval
        self.assertEqual(self.store.get_job(excl)["approval"], "pending")


if __name__ == "__main__":
    unittest.main()
