# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Checks at submission (queue.toml submit rules, high priority approval, `long` against history,
serial and overlapping submissions, recurring commands without a profile, mangled commands) and
hints in a finished job's result."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.queue import archive, checks, rewrite
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.graph import QueueGraph
from dasteam.queue.scheduler import Accounts, History, RunningShardView, effective_prio, plan
from dasteam.store.db import LocalStore
from dasteam.util import UsageError, now_ts
from cluster import COMMIT, COORDINATOR, Cluster, git_server_toml, git_workspace, worker_view

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup

RULES = """
project = "p"
queue = "default"

[[submit.rule]]
match = '(^| )bash .*for .* in '
action = "refuse"
message = "a loop in one shard: give each item its own shard"

[[submit.rule]]
match = 'sleep'
unless = 'sleep 0'
action = "warn"
message = "sleeping in a shard wastes its reservation"

[[submit.rule]]
label = 'bisect|census'
action = "prio"
prio = "low"
"""

NO_BUILD_ANCESTRY_RULE = """
project = "p"
queue = "default"

[[submit.rule]]
match = '^check generated.file$'
no_build_ancestry = true
action = "refuse"
message = "the check needs its producer in the same job"

[nodes.produce]
kind = "build"
cmd = ["build", "generated.file"]
outputs = ["out"]

[nodes.prepare]
kind = "task"
cmd = ["prepare"]
after = ["produce"]
outputs = []

[nodes.check]
kind = "task"
cmd = ["check", "generated.file"]
after = ["prepare"]
outputs = []

[recipes.check]
nodes = ["check"]
"""

NO_BUILD_ANCESTRY_ANY_KIND_RULE = """
project = "p"
queue = "default"

[[submit.rule]]
match = '(^| )lake env lean( |$)'
no_build_ancestry_any_kind = true
action = "refuse"
message = "lean reads build outputs: name its producer in the same job"
"""


class _CliCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(os.path.realpath(self.tmp.name))  # macOS: TMPDIR lies behind the /var link
        self.home = base / "home"
        self.ws = git_workspace(base / "ws")  # discovery stops here
        self.home.mkdir()
        (self.home / "config.toml").write_text(git_server_toml(Path(self.tmp.name) / "git"))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for t in ("t", "solo"):
            self.store.create_topic(t)
        self.store.join_session(session_id="a", agent="Priam", topics=["t"], role="architect", status="designing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="benchmarking")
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
            rc = queue_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def submit(self, who: str, *extra: str, cmd: tuple[str, ...] = ("true",)) -> tuple[int, str, str]:
        return self.q("submit", "--who", who, "--no-writes", "--after", "none", "--cwd", str(self.ws), *extra, "--", *cmd)

    def mail(self, kind: str) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == kind]


class TestSubmitRules(_CliCase):
    def setUp(self) -> None:
        super().setUp()
        (self.ws / "queue.toml").write_text(RULES)

    def test_rules_are_validated_when_the_file_is_loaded(self) -> None:
        bad = {
            "action = \"refuse\"\nmatch = '('\nmessage = \"m\"": "bad 'match' regex",
            "action = \"block\"\nmatch = 'x'\nmessage = \"m\"": "action must be one of",
            "action = \"prio\"\nmatch = 'x'\nprio = \"high\"": "action 'prio' needs prio",
            "action = \"warn\"\nmessage = \"m\"": "needs 'match'",
            "action = \"warn\"\nmatch = 'x'": "needs a 'message'",
            "action = \"warn\"\nmatch = 'x'\nmessage = \"m\"\nwhen = 'y'": "unknown key",
            "action = \"warn\"\nmatch = 'x'\nmessage = \"m\"\nno_build_ancestry = 'yes'": "must be a boolean",
        }
        for body, words in bad.items():
            p = self.ws / "bad.toml"
            p.write_text(f"[[submit.rule]]\n{body}\n")
            with self.assertRaises(UsageError) as cm:
                QueueGraph.load(p)
            self.assertIn(words, str(cm.exception))
        self.assertEqual(len(QueueGraph.load(self.ws / "queue.toml").submit_rules), 3)

    def test_refuse_names_the_shard_and_allow_overrides_with_a_reason(self) -> None:
        loop = ("bash", "-c", "for x in a b; do echo $x; done")
        rc, _, err = self.submit("Hector", cmd=loop)
        self.assertEqual(rc, 64)
        self.assertEqual(len(err.strip().splitlines()), 1)
        self.assertIn("shard main: a loop in one shard", err)
        self.assertIn("--allow", err)

        rc, out, _ = self.submit("Hector", "--allow", "two items, both seconds long", cmd=loop)
        self.assertEqual(rc, 0)
        jid = out.split()[0]
        self.assertEqual(self.store.get_job(jid)["manifest"]["reasons"], {"allow": "two items, both seconds long"})
        self.assertIn("allowed: two items, both seconds long", self.q("show", jid)[1])
        # --allow where no rule refuses is a usage error, as is an empty reason.
        self.assertEqual(self.submit("Hector", "--allow", "x")[0], 64)
        self.assertEqual(self.submit("Hector", "--allow", " ", cmd=loop)[0], 64)

    def test_warn_prints_and_accepts_and_unless_exempts(self) -> None:
        rc, _, err = self.submit("Hector", cmd=("sleep", "5"))
        self.assertEqual(rc, 0)
        self.assertIn("queue: shard main: sleeping in a shard wastes its reservation", err)
        rc, _, err = self.submit("Hector", cmd=("sleep", "0"))
        self.assertEqual((rc, "sleeping" in err), (0, False))

    def test_prio_rule_sets_the_default_class_only(self) -> None:
        _, out, _ = self.submit("Hector", "--label", "bisect step 4")
        self.assertEqual(self.store.get_job(out.split()[0])["prio"], "low")
        _, out, _ = self.submit("Hector", "--label", "bisect step 5", "--prio", "medium")
        self.assertEqual(self.store.get_job(out.split()[0])["prio"], "medium")
        _, out, _ = self.submit("Hector", "--label", "build")
        self.assertEqual(self.store.get_job(out.split()[0])["prio"], "medium")

    def test_manifest_rules_come_from_its_workspace(self) -> None:
        mf = Path(self.tmp.name) / "m.json"  # outside the workspace: only its `workspace` finds the rules
        mf.write_text(json.dumps({"version": 1, "workspace": str(self.ws), "shards": [
            {"after": [], "id": "loop", "kind": "task", "cmd": "bash -c 'for i in 1 2; do true; done'"},
        ]}))
        rc, _, err = self.q("submit", "--who", "Hector", "--manifest", str(mf))
        self.assertEqual(rc, 64)
        self.assertIn("shard loop:", err)
        # No queue.toml for the workspace: nothing is checked.
        (self.ws / "queue.toml").unlink()
        self.assertEqual(self.q("submit", "--who", "Hector", "--manifest", str(mf))[0], 0)


class TestNoBuildAncestryRule(_CliCase):
    def setUp(self) -> None:
        super().setUp()
        (self.ws / "queue.toml").write_text(NO_BUILD_ANCESTRY_RULE)

    def submit_manifest(self, *shards: dict) -> tuple[int, str, str]:
        mf = self.ws / "no-build-ancestry.json"
        mf.write_text(json.dumps({"version": 1, "workspace": str(self.ws), "shards": list(shards)}))
        return self.q("submit", "--who", "Hector", "--manifest", str(mf))

    def build(self) -> dict:
        return {"id": "produce", "kind": "build", "cmd": ["build", "generated.file"], "outputs": ["out"]}

    def check(self, after: list[str]) -> dict:
        return {"id": "check", "kind": "task", "cmd": ["check", "generated.file"],
                "after": after, "outputs": []}

    def test_bare_matching_command_is_refused(self) -> None:
        rc, _, err = self.submit("Hector", cmd=("check", "generated.file"))
        self.assertEqual(rc, 64)
        self.assertIn("shard main: the check needs its producer in the same job", err)

    def test_direct_build_ancestor_exempts_a_manifest_shard(self) -> None:
        rc, _, err = self.submit_manifest(self.build(), self.check(["produce"]))
        self.assertEqual(rc, 0, err)

    def test_intermediate_build_ancestor_exempts_a_recipe_shard(self) -> None:
        rc, _, err = self.q("--file", str(self.ws / "queue.toml"), "run", "--who", "Hector", "--no-notify", "check")
        self.assertEqual(rc, 0, err)

    def test_matching_build_shard_is_not_selected(self) -> None:
        build = self.build()
        build["cmd"] = ["check", "generated.file"]
        rc, _, err = self.submit_manifest(build)
        self.assertEqual(rc, 0, err)

    def test_empty_build_outputs_are_refused_at_submit(self) -> None:
        bad = self.build()
        bad["outputs"] = []
        rc, _, err = self.submit_manifest(bad)
        self.assertEqual(rc, 64)
        self.assertIn("shard produce: kind='build' forbids empty outputs=[] (use kind='task')", err)

    def test_unrelated_build_does_not_exempt_a_shard(self) -> None:
        rc, _, err = self.submit_manifest(self.build(), self.check([]))
        self.assertEqual(rc, 64)
        self.assertIn("shard check: the check needs its producer in the same job", err)


class TestNoBuildAncestryAnyKindRule(_CliCase):
    def setUp(self) -> None:
        super().setUp()
        (self.ws / "queue.toml").write_text(NO_BUILD_ANCESTRY_ANY_KIND_RULE)

    def submit_manifest(self, *shards: dict) -> tuple[int, str, str]:
        mf = self.ws / "no-build-ancestor.json"
        mf.write_text(json.dumps({"version": 1, "workspace": str(self.ws), "shards": list(shards)}))
        return self.q("submit", "--who", "Hector", "--manifest", str(mf))

    def producer(self) -> dict:
        return {"id": "produce", "kind": "build", "cmd": ["build"], "outputs": ["out"]}

    def lean(self, after: list[str]) -> dict:
        return {"id": "lean", "kind": "build", "cmd": ["lake", "env", "lean", "X"],
                "after": after, "outputs": ["out"]}

    def test_bare_build_kind_lean_is_refused(self) -> None:
        rc, _, err = self.q("submit", "--who", "Hector", "--no-notify", "--cwd", str(self.ws),
                            "--", "lake", "env", "lean", "X")
        self.assertEqual(rc, 64)
        self.assertIn("shard main: lean reads build outputs: name its producer in the same job", err)

    def test_direct_build_ancestor_exempts_lean(self) -> None:
        rc, _, err = self.submit_manifest(self.producer(), self.lean(["produce"]))
        self.assertEqual(rc, 0, err)

    def test_transitive_build_ancestor_exempts_lean(self) -> None:
        prepare = {"id": "prepare", "kind": "task", "cmd": ["prepare"],
                   "after": ["produce"], "outputs": []}
        rc, _, err = self.submit_manifest(self.producer(), prepare, self.lean(["prepare"]))
        self.assertEqual(rc, 0, err)

    def test_condition_must_be_a_boolean(self) -> None:
        path = self.ws / "bad-ancestor.toml"
        path.write_text("[[submit.rule]]\nmatch = 'x'\naction = 'refuse'\nmessage = 'm'\n"
                        "no_build_ancestry_any_kind = 'yes'\n")
        with self.assertRaises(UsageError) as cm:
            QueueGraph.load(path)
        self.assertIn("'no_build_ancestry_any_kind' must be a boolean", str(cm.exception))


class TestRequireEnvRule(_CliCase):
    def setUp(self) -> None:
        super().setUp()
        (self.ws / "queue.toml").write_text(
            "[[submit.rule]]\nmatch = '\\bcheck\\b'\nrequire_env = { STRICT = \"1\" }\n"
            "action = \"refuse\"\nmessage = \"run checks with STRICT=1\"\n")

    def manifest(self, cmd: str | list[str], env: dict[str, str] | None = None) -> tuple[int, str, str]:
        mf = Path(self.tmp.name) / "m.json"
        mf.write_text(json.dumps({"version": 1, "workspace": str(self.ws), "shards": [
            {"after": [], "id": "one", "kind": "task", "cmd": cmd, **({"env": env} if env else {})}]}))
        return self.q("submit", "--who", "Hector", "--manifest", str(mf))

    def test_environment_or_leading_assignment_satisfies_it(self) -> None:
        for cmd, env in (("echo check", {"STRICT": "1"}), ("STRICT=1 echo check", None),
                         ("A=2 STRICT=1 echo check", None), ("STRICT=1 \\\necho check", None), ("echo other", None)):
            with self.subTest(cmd=cmd, env=env):
                self.assertEqual(self.manifest(cmd, env)[0], 0)

    def test_anything_else_is_refused_with_the_rules_message(self) -> None:
        for cmd, env in (("echo check", None), ("echo check", {"STRICT": "0"}), ("cd x && STRICT=1 check", None),
                         ("env STRICT=1 check", None), ("export STRICT=1; check", None),
                         ("STRICT=1 && echo check", None), ("STRICT=1\necho check", None),
                         ("STRICT=0 check", {"STRICT": "1"}), (["bash", "-c", "STRICT=1 check"], None)):
            with self.subTest(cmd=cmd, env=env):
                rc, _, err = self.manifest(cmd, env)
                self.assertEqual(rc, 64)
                self.assertIn("run checks with STRICT=1", err)

    def test_the_field_is_validated(self) -> None:
        for body in ("require_env = {}", "require_env = \"STRICT=1\"", "require_env = { STRICT = 1 }"):
            p = self.ws / "bad.toml"
            p.write_text(f"[[submit.rule]]\naction = \"warn\"\nmatch = 'x'\nmessage = \"m\"\n{body}\n")
            with self.assertRaises(UsageError):
                QueueGraph.load(p)


class TestHighPriorityApproval(_CliCase):
    def test_high_needs_a_reason_and_a_team_architect(self) -> None:
        self.assertEqual(self.submit("Hector", "--prio", "high")[0], 64)
        self.assertEqual(self.submit("Hector", "--reason", "x")[0], 64)  # --reason only for high
        rc, _, err = self.submit("Solo", "--prio", "high", "--reason", "release")
        self.assertEqual(rc, 64)
        self.assertIn("team solo has none", err)

    def test_pending_runs_as_medium_until_approved(self) -> None:
        rc, out, _ = self.submit("Hector", "--prio", "high", "--reason", "release blocker")
        self.assertEqual(rc, 0)
        self.assertIn("runs as medium until an architect approves", out)
        jid = out.split()[0]
        job = self.store.get_job(jid)
        self.assertEqual((job["prio"], job["approval"], effective_prio(job)), ("high", "pending", "medium"))
        self.assertEqual(job["manifest"]["reasons"], {"high": "release blocker"})
        req = self.mail("approval")[-1]
        self.assertEqual(req["to"], ["Priam"])
        self.assertIn("high priority", req["subject"])
        self.assertIn("release blocker", req["body"])
        self.assertIn(f"queue approve {jid}", req["body"])
        self.assertIn("high?", self.q("list")[1])
        self.assertIn("high: release blocker (awaiting an architect's approval)", self.q("show", jid)[1])

        self.assertEqual(self.q("approve", jid, "--who", "Priam")[0], 0)
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["approved_by"], effective_prio(job)), ("approved", "Priam", "high"))
        self.assertIn("approved by Priam", self.q("show", jid)[1])

    def test_denial_keeps_the_job_at_medium(self) -> None:
        _, out, _ = self.submit("Hector", "--prio", "high", "--reason", "impatient")
        jid = out.split()[0]
        rc, out, _ = self.q("deny", jid, "routine work", "--who", "Priam")
        self.assertEqual((rc, out.strip()), (0, f"{jid} denied"))
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], job["cancel_requested"], effective_prio(job)), ("denied", False, "medium"))
        self.assertIn("runs as medium", self.mail("approval")[-1]["body"])

    def test_an_architects_own_high_job_and_one_approval_for_high_and_exclusive(self) -> None:
        _, out, _ = self.submit("Priam", "--prio", "high", "--reason", "hotfix")
        self.assertEqual(self.store.get_job(out.split()[0])["approval"], "approved")
        self.assertEqual(self.mail("approval"), [])

        _, out, _ = self.submit("Hector", "--prio", "high", "--reason", "hotfix", "--exclusive", "timing")
        jid = out.split()[0]
        self.assertEqual(len(self.mail("approval")), 1)  # one request covers both
        self.assertIn("high priority and a whole host", self.mail("approval")[-1]["subject"])
        self.assertEqual(self.store.get_job(jid)["manifest"]["reasons"], {"high": "hotfix", "exclusive": "timing"})
        self.q("approve", jid, "--who", "Priam")
        self.assertEqual(effective_prio(self.store.get_job(jid)), "high")

    def test_scheduled_as_medium_while_pending_and_never_waits_for_approval(self) -> None:
        now = now_ts()

        def _job(jid: str, approval: str | None) -> dict:
            return {
                "id": jid, "who": jid, "team": "default", "prio": "high", "approval": approval, "state": "queued",
                "created_at": now - 200, "cancel_requested": False, "cancel_shards": [],
                "manifest": {"source": COMMIT, "shards": [{"id": "s1", "cores": 15, "expected_s": 60.0, "writes": [], "pools": {},
                                         "key_exact": f"k|{jid}", "key_family": "k|cmd"}]},
                "shards": [{"shard_id": "s1", "state": "ready", "ready_at": now - 200}],
            }

        running = [RunningShardView(job_id="r", shard_id="s1", who="bob", team="default", prio="medium", writes=[],
                                    pools={}, bound_gib=2.0, mem_gib=2.0, counted_cores=8.0,
                                    started_at=now - 60, expected_s=600.0, worker=COORDINATOR)]

        def _plan(job: dict) -> tuple:
            pr = plan(jobs=[job], running=running, accounts=Accounts(), history=History([]), cfg=QueueConfig(), now=now, workers=[worker_view(QueueConfig(), COORDINATOR, cores_effective=16.0, outside_busy_cores=0.0, mem_headroom_gib=64.0, running=running)])
            return pr.aged_hold_for, pr.blocked_reasons.get((job["id"], "s1"))

        # High holds the machine after aging_s (180 s); medium only after twice that.
        self.assertEqual(_plan(_job("old", None))[0], ("old", "s1"))  # recorded before approvals: high
        self.assertEqual(_plan(_job("ok", "approved"))[0], ("ok", "s1"))
        held, why = _plan(_job("asks", "pending"))
        self.assertIsNone(held)
        self.assertNotEqual(why, "approval")


class TestLapsedApproval(_CliCase):
    def _approval_msg_id(self, job_id: str) -> int | None:
        rows = self.store.query_sql(f"SELECT approval_msg_id FROM jobs WHERE id = '{job_id}'")
        return rows[0]["approval_msg_id"] if rows else None

    def test_ended_pending_job_lapses_display_refusal_and_one_passive_followup(self) -> None:
        rc, out, _ = self.submit("Hector", "--prio", "high", "--reason", "release blocker")
        self.assertEqual(rc, 0)
        jid = out.split()[0]
        req = self.mail("approval")[-1]
        self.assertEqual(req["job_id"], jid)
        self.assertEqual(self._approval_msg_id(jid), req["id"])

        self.store.update_job_state(job_id=jid, state="done", ended_at=now_ts())
        job = self.store.get_job(jid)
        self.assertEqual((job["approval"], effective_prio(job)), ("lapsed", "medium"))

        for argv in (("show", jid), ("show", jid, "--full"), ("list", "--all"), ("status", jid)):
            rc, txt, _ = self.q(*argv)
            self.assertEqual(rc, 0)
            self.assertNotIn("high?", txt, argv)
            self.assertNotIn("awaiting an architect's approval", txt, argv)
            self.assertIn("medium", txt, argv)
        self.assertIn("high: release blocker (approval lapsed: job done)", self.q("show", jid)[1])
        self.assertIn("high: release blocker (approval lapsed: job done)", self.q("show", jid, "--full")[1])

        for argv in (("approve", jid, "--who", "Priam"), ("deny", jid, "too late", "--who", "Priam")):
            rc, _, err = self.q(*argv)
            self.assertEqual(rc, 64)
            self.assertIn(f"job {jid} is not awaiting approval (lapsed: job done)", err)

        thread = self.store.get_thread(req["id"])
        self.assertEqual(len(thread), 2)
        lapse = thread[1]
        self.assertEqual(lapse["priority"], "fyi")
        self.assertEqual(lapse["kind"], "approval")
        self.assertEqual(lapse["reply_to"], req["id"])
        self.assertEqual(lapse["to"], ["Priam"])
        self.assertEqual(lapse["job_id"], jid)
        self.assertEqual(lapse["body"], f"lapsed: job {jid} ended (done); no action needed")

        # Repeated terminal update_job_state does not append a second follow-up.
        self.store.update_job_state(job_id=jid, state="done", ended_at=now_ts())
        self.assertEqual(len(self.store.get_thread(req["id"])), 2)

        # Late reader: request is actionable, follow-up is passive (fyi); reading with fyi gets both in order.
        probe = self.store.unread(agent="Priam", topics=["t"])
        self.assertEqual((probe["actionable_count"], probe["passive_count"]), (1, 1))
        batch = self.store.check_inbox(agent="Priam", topics=["t"], include_fyi=True)
        self.assertEqual([m["id"] for m in batch["messages"]], [req["id"], lapse["id"]])

    def test_no_lapsed_followup_for_approved_denied_lowered_or_never_asked_jobs(self) -> None:
        # Approved job ends: stays approved, no lapse follow-up.
        jid_ok = self.submit("Hector", "--prio", "high", "--reason", "blocker")[1].split()[0]
        req_ok = self.mail("approval")[-1]
        self.assertEqual(self.q("approve", jid_ok, "--who", "Priam")[0], 0)
        self.store.update_job_state(job_id=jid_ok, state="done", ended_at=now_ts())
        self.assertEqual(self.store.get_job(jid_ok)["approval"], "approved")
        self.assertEqual(len(self.store.get_thread(req_ok["id"])), 1)

        # Denied job ends: stays denied, no lapse follow-up.
        jid_no = self.submit("Hector", "--prio", "high", "--reason", "routine")[1].split()[0]
        req_no = self.mail("approval")[-1]
        self.assertEqual(self.q("deny", jid_no, "not urgent", "--who", "Priam")[0], 0)
        self.store.update_job_state(job_id=jid_no, state="done", ended_at=now_ts())
        self.assertEqual(self.store.get_job(jid_no)["approval"], "denied")
        self.assertEqual(len(self.store.get_thread(req_no["id"])), 1)

        # Lowered high -> medium job ends: no approval pending, no lapse follow-up.
        jid_lo = self.submit("Hector", "--prio", "high", "--reason", "nevermind")[1].split()[0]
        req_lo = self.mail("approval")[-1]
        self.assertEqual(self.q("prio", jid_lo, "medium", "--who", "Hector")[0], 0)
        self.store.update_job_state(job_id=jid_lo, state="done", ended_at=now_ts())
        self.assertIsNone(self.store.get_job(jid_lo)["approval"])
        self.assertIsNone(self._approval_msg_id(jid_lo))
        self.assertEqual(len(self.store.get_thread(req_lo["id"])), 1)

        # Never-asked medium job ends: no approval mail at all.
        before = len(self.mail("approval"))
        jid_plain = self.submit("Hector")[1].split()[0]
        self.store.update_job_state(job_id=jid_plain, state="done", ended_at=now_ts())
        self.assertIsNone(self.store.get_job(jid_plain)["approval"])
        self.assertEqual(len(self.mail("approval")), before)

    def test_raised_prio_and_exclusive_jobs_lapse_when_ended_pending(self) -> None:
        # Raised to high via `queue prio`, then fails before approval.
        jid = self.submit("Hector")[1].split()[0]
        self.assertEqual(self.q("prio", jid, "high", "--reason", "urgent", "--who", "Hector")[0], 0)
        req = self.mail("approval")[-1]
        self.assertEqual(self._approval_msg_id(jid), req["id"])
        self.store.update_job_state(job_id=jid, state="failed", ended_at=now_ts())
        self.assertEqual(self.store.get_job(jid)["approval"], "lapsed")
        show = self.q("show", jid)[1]
        self.assertNotIn("high?", show)
        self.assertIn("high: urgent (approval lapsed: job failed)", show)
        thread = self.store.get_thread(req["id"])
        self.assertEqual(len(thread), 2)
        self.assertEqual(thread[1]["priority"], "fyi")
        self.assertEqual(thread[1]["body"], f"lapsed: job {jid} ended (failed); no action needed")

        # Exclusive job cancelled while awaiting approval.
        jid_ex = self.submit("Hector", "--exclusive", "quiet bench")[1].split()[0]
        req_ex = self.mail("approval")[-1]
        self.store.update_job_state(job_id=jid_ex, state="cancelled", ended_at=now_ts())
        self.assertEqual(self.store.get_job(jid_ex)["approval"], "lapsed")
        show_ex = self.q("show", jid_ex)[1]
        self.assertNotIn("excl?", show_ex)
        self.assertIn("excl-", show_ex)
        self.assertIn("exclusive: quiet bench (approval lapsed: job cancelled)", show_ex)
        thread_ex = self.store.get_thread(req_ex["id"])
        self.assertEqual(len(thread_ex), 2)
        self.assertEqual(thread_ex[1]["priority"], "fyi")
        self.assertEqual(thread_ex[1]["body"], f"lapsed: job {jid_ex} ended (cancelled); no action needed")

    def test_historical_ended_pending_job_displays_and_refuses_as_lapsed(self) -> None:
        jid = self.submit("Hector", "--prio", "high", "--reason", "pre-fix job")[1].split()[0]
        req = self.mail("approval")[-1]
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        try:
            conn.execute(
                "UPDATE jobs SET state = 'done', approval = 'pending', approval_msg_id = NULL WHERE id = ?",
                (jid,),
            )
            conn.execute("PRAGMA user_version = 50")
            conn.commit()
        finally:
            conn.close()
        self.store = LocalStore(self.cfg)

        self.assertEqual(self.store.get_job(jid)["approval"], "lapsed")
        self.assertEqual(len(self.store.get_thread(req["id"])), 1)
        show = self.q("show", jid)[1]
        self.assertNotIn("high?", show)
        self.assertNotIn("awaiting an architect's approval", show)
        self.assertIn("medium", show)
        self.assertIn("high: pre-fix job (approval lapsed: job done)", show)
        self.assertNotIn("high?", self.q("list", "--all")[1])
        rc, _, err = self.q("approve", jid, "--who", "Priam")
        self.assertEqual(rc, 64)
        self.assertIn(f"job {jid} is not awaiting approval (lapsed: job done)", err)

    def test_fast_job_ending_before_set_approval_message_still_posts_once(self) -> None:
        manifest = {
            "version": 1,
            "workspace": str(self.ws),
            "reasons": {"high": "fast"},
            "shards": [{"id": "s1", "kind": "task", "cmd": ["true"], "after": [], "cores": 1, "expected_s": 1.0}],
        }
        job = self.store.submit_job(
            queue_name="default", who="Hector", team="t", prio="high", label="fast",
            manifest=manifest, approval="pending",
        )
        jid = job["id"]
        self.store.update_job_state(job_id=jid, state="done", ended_at=now_ts())
        self.assertEqual(self.store.get_job(jid)["approval"], "lapsed")
        self.assertIsNone(self._approval_msg_id(jid))

        req = self.store.send_message(
            topic="t", sender="queue.default", to=["Priam"], kind="approval",
            subject=f"[queue] Hector asks for high priority: job {jid}",
            body=f"Approve: queue approve {jid}", job_id=jid,
        )
        res1 = self.store.set_approval_message(job_id=jid, message_id=req["id"])
        self.assertTrue(res1["lapsed"])
        thread = self.store.get_thread(req["id"])
        self.assertEqual(len(thread), 2)
        self.assertEqual(thread[1]["priority"], "fyi")
        self.assertEqual(thread[1]["body"], f"lapsed: job {jid} ended (done); no action needed")

        # Idempotent on repeated set_approval_message and repeated update_job_state.
        res2 = self.store.set_approval_message(job_id=jid, message_id=req["id"])
        self.assertFalse(res2["lapsed"])
        self.store.update_job_state(job_id=jid, state="done", ended_at=now_ts())
        self.assertEqual(len(self.store.get_thread(req["id"])), 2)

    def test_set_approval_message_over_remote_store_rpc(self) -> None:
        import threading
        from dasteam.daemon.server import start_daemon
        from dasteam.store.client import RemoteStore
        from dasteam.util import UnknownMethod

        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        th.start()
        try:
            url = f"http://127.0.0.1:{srv.server_address[1]}"
            remote = RemoteStore(self.cfg, url)
            manifest = {
                "version": 1,
                "workspace": str(self.ws),
                "reasons": {"high": "rpc"},
                "shards": [{"id": "s1", "kind": "task", "cmd": ["true"], "after": [], "cores": 1, "expected_s": 1.0}],
            }
            job = remote.submit_job(
                queue_name="default", who="Hector", team="t", prio="high", label="rpc",
                manifest=manifest, approval="pending",
            )
            jid = job["id"]
            req = remote.send_message(
                topic="t", sender="queue.default", to=["Priam"], kind="approval",
                subject=f"[queue] Hector asks for high priority: job {jid}",
                body=f"Approve: queue approve {jid}", job_id=jid,
            )
            res = remote.set_approval_message(job_id=jid, message_id=req["id"])
            self.assertEqual(res["approval_msg_id"], req["id"])
            remote.update_job_state(job_id=jid, state="done", ended_at=now_ts())
            thread = remote.get_thread(message_id=req["id"])
            self.assertEqual(len(thread), 2)
            self.assertEqual(thread[1]["priority"], "fyi")
            self.assertEqual(thread[1]["body"], f"lapsed: job {jid} ended (done); no action needed")
        finally:
            srv.shutdown()
            srv.server_close()
            th.join(timeout=2.0)

        # Older daemon without set_approval_message: _request_approval degrades cleanly.
        with mock.patch.object(LocalStore, "set_approval_message", side_effect=UnknownMethod("method not allowed: set_approval_message"), create=True):
            rc, out, err = self.submit("Hector", "--prio", "high", "--reason", "older daemon")
            self.assertEqual(rc, 0, err)
            jid2 = out.split()[0]
            self.assertEqual(self.store.get_job(jid2)["approval"], "pending")
            self.assertIsNone(self._approval_msg_id(jid2))


class TestSubmitHints(_CliCase):
    def test_long_dropped_when_history_says_short(self) -> None:
        cmd = ("python3", "-c", "pass")
        # No history: the declaration stands.
        rc, out, err = self.submit("Hector", "--long", "big", cmd=cmd)
        self.assertEqual(rc, 0)
        self.assertEqual(self.store.get_job(out.split()[0])["manifest"]["shards"][0]["long"], "big")
        spec = self.store.get_job(out.split()[0])["manifest"]["shards"][0]
        for _ in range(3):
            self.store.record_shard_history(queue_name="default", key_exact=spec["key_exact"],
                                            key_family=spec["key_family"], anon_gib=0.1, mean_cores=1.0,
                                            wall_s=20.0, exit_code=0)
        rc, out, err = self.submit("Hector", "--long", "big", cmd=cmd)
        self.assertEqual(rc, 0)
        self.assertIsNone(self.store.get_job(out.split()[0])["manifest"]["shards"][0]["long"])
        self.assertIn("shard main: declares long but typically runs 20s (under 90s): 'long' dropped", err)

    def test_third_similar_job_in_ten_minutes(self) -> None:
        errs = [self.submit("Hector", cmd=("python3", "bench.py", "--seed", str(i)))[2] for i in range(3)]
        self.assertNotIn("similar job", errs[0] + errs[1])
        self.assertIn("queue: 3rd similar job in 10 min: submit independent runs together as one manifest", errs[2])
        # Another submitter's job is not part of Hector's series.
        self.assertNotIn("similar job", self.submit("Priam", cmd=("python3", "bench.py", "--seed", "9"))[2])

    def test_overlapping_writes_with_another_job_are_no_note(self) -> None:
        # Writes exclude each other only within one job's tree on one host (Q2).
        (self.ws / "a" / "b" / "c").mkdir(parents=True)
        q = lambda *w: self.q("submit", "--who", "Hector", "--cwd", str(self.ws), *w, "--", "true")
        q("--writes", str(self.ws / "a" / "b" / "c"))
        rc, _, err = q("--writes", str(self.ws / "a" / "b"))
        self.assertEqual(rc, 0)
        self.assertNotIn("will not run together", err)

    def test_a_writes_wait_names_the_running_shard_of_its_job(self) -> None:
        # A shard of a job waiting for a running one of the same job (as two apply rows on one host).
        job = {"id": "j", "manifest": {"workspace": "/ws", "shards": [
            {"id": "W1", "writes": ["/ws/a/b/c"]}, {"id": "W2", "after": ["W1"], "writes": ["/ws/a/b"]}]},
            "shards": [{"shard_id": "W1", "state": "running"},
                       {"shard_id": "W2", "state": "ready", "blocked_why": "writes"}]}
        self.assertEqual(checks.writes_holder(job, "W2"), "waits for W1, which writes /ws/a/b/c (this writes /ws/a/b)")
        self.assertIsNone(checks.writes_holder(job, "W1"))

    def _record(self, key_exact: str, key_family: str, runs: int) -> None:
        for _ in range(runs):
            self.store.record_shard_history(queue_name="default", key_exact=key_exact, key_family=key_family,
                                            anon_gib=0.1, mean_cores=1.0, wall_s=20.0, exit_code=0)

    def test_recurring_commands_without_a_profile(self) -> None:
        bench = lambda out, *extra: self.submit("Hector", *extra, cmd=("python3", "bench.py", "--out", out))
        rc, out, err = bench("first")
        self.assertEqual(rc, 0)
        self.assertNotIn("profile", err)
        fam = self.store.get_job(out.split()[0])["manifest"]["shards"][0]["key_family"]
        for i in range(5):
            self._record(f"{fam}-v{i}", fam, 4)
        rc, out, err = bench("second")
        self.assertEqual(rc, 0)
        self.assertIn(f"queue: 1 shard runs a recurring command without a profile ({fam}: 20 runs under 5 keys): "
                      "declare `profile` on it so its runs share one history", err)
        jid = out.split()[0]
        self.assertTrue(self.store.get_job(jid)["manifest"]["shards"][0]["unprofiled"])
        # A declared profile has a stable key: no note.
        rc, out, err = bench("third", "--profile", "bench")
        self.assertEqual(rc, 0)
        self.assertNotIn("without a profile", err)
        profiled = out.split()[0]
        self.assertNotIn("unprofiled", self.store.get_job(profiled)["manifest"]["shards"][0])

        # Each shard's start event says whether it was marked.
        with Cluster(self.store, self.cfg, self.ws.parent) as c:
            c.run([j["id"] for j in self.store.list_jobs(queue_name="default", active_only=True)])
        events = [json.loads(ln) for ln in c.disp.events.path.read_text().splitlines()]
        marks = {e["job"]: e["unprofiled"] for e in events if e["ev"] == "start"}
        self.assertEqual((marks[jid], marks[profiled]), (True, False))

    def test_one_profile_note_for_a_manifest(self) -> None:
        shards = [{"after": [], "id": f"s{i}", "cmd": ["python3", "bench.py", "--out", f"o{i}"]} for i in range(4)]
        shards.append({"after": [], "id": "other", "cmd": ["python3", "other.py", "--out", "x"]})
        mf = self.ws / "m.json"
        mf.write_text(json.dumps({"version": 1, "workspace": str(self.ws),
                                  "defaults": {"kind": "task", "cores": 1}, "shards": shards}))
        rc, out, _ = self.q("submit", "--who", "Hector", "--manifest", str(mf))
        self.assertEqual(rc, 0)
        specs = {s["id"]: s for s in self.store.get_job(out.split()[0])["manifest"]["shards"]}
        for fam, n in ((specs["s0"]["key_family"], 30), (specs["other"]["key_family"], 20)):
            for i in range(5):
                self._record(f"{fam}-v{i}", fam, n // 5)
        rc, out, err = self.q("submit", "--who", "Hector", "--manifest", str(mf))
        self.assertEqual(rc, 0)
        notes = [ln for ln in err.splitlines() if "without a profile" in ln]
        self.assertEqual(notes, [
            f"queue: 5 shards run recurring commands without a profile ({specs['s0']['key_family']}: 30 runs under 5 keys; "
            f"{specs['other']['key_family']}: 20 runs under 5 keys): declare `profile` on them so their runs share one history"
        ])

    def test_mangled_command_is_refused(self) -> None:
        rc, _, err = self.submit("Hector", cmd=tuple("cargo test"))
        self.assertEqual(rc, 64)
        self.assertIn("split into characters", err)
        self.assertEqual(self.submit("Hector", cmd=("make", "-j", "8", "a", "b", "c", "d", "e", "f"))[0], 0)


class TestWritesSymlinks(_CliCase):
    """#5988: `--writes` / `outputs` spelled through a symlink into the repository is accepted and
    canonicalized; an escaping symlink (pointing outside the job's repositories) is refused."""

    def test_writes_spelled_through_symlinked_repo_and_parent_are_accepted(self) -> None:
        base = self.ws.parent
        repo_link = base / "repo-link"
        os.symlink(self.ws, repo_link)
        parent_link = base / "parent-link"
        os.symlink(base, parent_link)
        (self.ws / "sub").mkdir()
        sub_link = base / "sub-link"
        os.symlink(self.ws / "sub", sub_link)
        os.symlink(self.ws / "sub", self.ws / "alias")

        cases = [
            ("symlinked repo cwd and writes", repo_link, repo_link / "out", "out"),
            ("real cwd with symlinked repo writes", self.ws, repo_link / "nested" / "out", "nested/out"),
            ("symlinked parent cwd and writes", parent_link / "ws", parent_link / "ws" / "out", "out"),
            ("external symlink into repo subdir", self.ws, sub_link / "file.txt", "sub/file.txt"),
            ("internal symlink inside repo", self.ws, self.ws / "alias" / "file.txt", "sub/file.txt"),
        ]
        for name, cwd, write_path, expected_rel in cases:
            with self.subTest(name=name):
                rc, out, err = self.q("submit", "--who", "Hector", "--cwd", str(cwd),
                                      "--writes", str(write_path), "--", "true")
                self.assertEqual(rc, 0, err)
                job = self.store.get_job(out.split()[0])
                assert job is not None
                spec = job["manifest"]["shards"][0]
                src = job["manifest"]["source"]
                expected_abs = str(self.ws / expected_rel)
                self.assertEqual(spec["writes"], [expected_abs])
                self.assertEqual(src["writes"]["main"], [expected_rel])
                self.assertEqual(archive.rooted(spec["writes"][0], {"self": src["root"]}), f"self/{expected_rel}")
                mapped = rewrite.rewrite_run_spec(
                    {"cwd": spec["cwd"], "cmd": spec["cmd"], "output_paths": spec["writes"]},
                    src["root"], "/checkouts/co-1",
                )
                self.assertEqual(mapped["output_paths"], [f"/checkouts/co-1/{expected_rel}"])

        # Manifest submission with symlinked write paths (both task and build shards).
        mf = base / "symlink-writes.json"
        mf.write_text(json.dumps({
            "version": 1,
            "workspace": str(self.ws),
            "shards": [
                {"id": "b", "kind": "build", "cmd": ["true"], "outputs": [str(parent_link / "ws" / "out")]},
                {"id": "t", "kind": "task", "after": ["b"], "cmd": ["true"], "outputs": [str(repo_link / "res")]},
            ],
        }))
        rc, out, err = self.q("submit", "--who", "Hector", "--manifest", str(mf))
        self.assertEqual(rc, 0, err)
        job = self.store.get_job(out.split()[0])
        assert job is not None
        by_id = {s["id"]: s for s in job["manifest"]["shards"]}
        self.assertEqual(by_id["b"]["writes"], [str(self.ws / "out")])
        self.assertEqual(by_id["t"]["writes"], [str(self.ws / "res")])
        self.assertEqual(job["manifest"]["source"]["writes"], {"b": ["out"], "t": ["res"]})

        # Concurrent shards spelling the same write via symlink vs real path still conflict.
        mf_overlap = base / "symlink-overlap.json"
        mf_overlap.write_text(json.dumps({
            "version": 1,
            "workspace": str(self.ws),
            "shards": [
                {"id": "a", "kind": "build", "cmd": ["true"], "outputs": [str(repo_link / "out")]},
                {"id": "b", "kind": "build", "cmd": ["true"], "outputs": [str(self.ws / "out")]},
            ],
        }))
        rc, _, err = self.q("submit", "--who", "Hector", "--manifest", str(mf_overlap))
        self.assertEqual(rc, 64, err)
        self.assertIn("overlapping writes", err)

    def test_writes_through_escaping_symlink_are_refused(self) -> None:
        base = self.ws.parent
        outside = base / "outside"
        (outside / "sub").mkdir(parents=True)
        os.symlink(outside, self.ws / "escape")
        os.symlink(outside / "missing", self.ws / "dangling-escape")
        os.symlink(outside / "sub", self.ws / "escape-sub")
        outside_link = base / "outside-link"
        os.symlink(outside, outside_link)
        repo_link = base / "repo-link"
        os.symlink(self.ws, repo_link)

        cases = [
            ("abs write under escaping symlink", self.ws, str(self.ws / "escape" / "file.txt")),
            ("rel write under escaping symlink", self.ws, "escape/file.txt"),
            ("escaping symlink itself", self.ws, str(self.ws / "escape")),
            ("dangling escaping symlink", self.ws, str(self.ws / "dangling-escape")),
            ("symlinked repo plus escaping symlink", repo_link, str(repo_link / "escape" / "file.txt")),
            ("escaping symlink with dotdot", self.ws, str(self.ws / "escape-sub" / "..")),
            ("external symlink pointing outside", self.ws, str(outside_link / "file.txt")),
        ]
        for name, cwd, write_arg in cases:
            with self.subTest(name=name):
                rc, _, err = self.q("submit", "--who", "Hector", "--cwd", str(cwd),
                                    "--writes", write_arg, "--", "true")
                self.assertEqual(rc, 64, err)
                self.assertIn("lies outside the job's repositories", err)
                self.assertIn("the job is not queued", err)

        # Manifest submission with escaping symlink (both build and task shards).
        for kind in ("build", "task"):
            with self.subTest(manifest_kind=kind):
                mf = base / f"escape-{kind}.json"
                mf.write_text(json.dumps({
                    "version": 1,
                    "workspace": str(self.ws),
                    "shards": [
                        {"id": "s", "kind": kind, "after": [], "cmd": ["true"],
                         "outputs": [str(self.ws / "escape" / "file.txt")]},
                    ],
                }))
                rc, _, err = self.q("submit", "--who", "Hector", "--manifest", str(mf))
                self.assertEqual(rc, 64, err)
                self.assertIn("lies outside the job's repositories", err)

        self.assertEqual(self.store.list_jobs(queue_name="default", active_only=True, limit=10), [])

        # Direct call to outside_repositories with un-canonicalized escaping symlinks in writes and cwd.
        raw_manifest = {
            "workspace": str(self.ws),
            "source": {"root": str(self.ws)},
            "shards": [
                {"id": "w", "cwd": str(self.ws), "writes": [str(self.ws / "escape" / "file.txt")]},
                {"id": "c", "cwd": str(self.ws / "escape"), "writes": []},
            ],
        }
        outside_hits = checks.outside_repositories(raw_manifest)
        self.assertEqual(set(outside_hits), {"w", "c"})


class TestJobIds(_CliCase):
    """The store assigns a job's id when it stores the job: two jobs never share one, even when they
    are submitted in the same second and draw the same random suffix (the CI failure of
    `test_overlapping_writes_with_another_job`: `UNIQUE constraint failed: jobs.id`)."""

    def test_jobs_of_one_second_with_one_draw_get_distinct_ids(self) -> None:
        one_second, one_draw = now_ts(), uuid.UUID(int=0)
        with mock.patch("uuid.uuid4", return_value=one_draw), mock.patch("dasteam.store.queue.now_ts", return_value=one_second):
            runs = [self.submit("Hector", cmd=("echo", str(i))) for i in range(3)]
        self.assertEqual([rc for rc, _, _ in runs], [0, 0, 0], [err for _, _, err in runs])
        ids = [out.split()[0] for _, out, _ in runs]
        self.assertEqual(len(set(ids)), 3, ids)
        self.assertEqual(len({i.rsplit("-", 1)[0] for i in ids}), 1, ids)  # one second
        for i, jid in enumerate(ids):
            self.assertEqual(self.store.get_job(jid)["manifest"]["shards"][0]["cmd"][-1], str(i))

    def test_an_explicit_id_is_refused_when_taken(self) -> None:
        manifest = {"shards": [{"id": "main", "cmd": ["true"]}]}
        job = self.store.submit_job(job_id="j1", queue_name="q", who="Hector", team="t", prio="medium", manifest=manifest)
        self.assertEqual((job["id"], job["label"]), ("j1", "j1"))
        with self.assertRaisesRegex(UsageError, "job id 'j1' is taken"):
            self.store.submit_job(job_id="j1", queue_name="q", who="Hector", team="t", prio="medium", manifest=manifest)
        self.assertEqual(len(self.store.list_jobs(queue_name="q")), 1)


class TestProfileHint(unittest.TestCase):
    @staticmethod
    def _history(fam_runs: int, fam_keys: int, exact_runs: int) -> History:
        rows = [{"key_exact": f"p|other{i % fam_keys}", "key_family": "p|tool"} for i in range(fam_runs - exact_runs)]
        rows += [{"key_exact": "p|mine", "key_family": "p|tool"}] * exact_runs
        return History(rows)

    def test_each_condition(self) -> None:
        spec = {"key_exact": "p|mine", "key_family": "p|tool", "profile": None}
        hint = checks.fragmenting_family
        self.assertEqual(hint(spec, self._history(20, 5, 0)), (20, 5))
        self.assertEqual(hint(spec, self._history(20, 4, 2)), (20, 5))  # its own command is one of the keys
        self.assertIsNone(hint(spec, self._history(20, 4, 3)))  # its command has 3 runs: it learns on its own
        self.assertIsNone(hint(spec, self._history(19, 5, 0)))  # the family does not recur enough
        self.assertIsNone(hint(spec, self._history(40, 4, 0)))  # nor does it fragment
        self.assertIsNone(hint({**spec, "profile": "bench"}, self._history(20, 5, 0)))
        manifest = {"shards": [dict(spec, id="a"), dict(spec, id="b", key_family="p|quiet")]}
        self.assertIsNotNone(checks.profile_hint(manifest, self._history(20, 5, 0)))
        self.assertEqual([s.get("unprofiled") for s in manifest["shards"]], [True, None])
        self.assertIsNone(checks.profile_hint({"shards": [dict(spec, id="a")]}, History([])))


class TestResultHints(unittest.TestCase):
    @staticmethod
    def _job(state: str, shards: list[tuple[str, int, float, float, str | None]]) -> dict:
        return {
            "id": "j", "label": "L", "state": state, "created_at": 0.0, "started_at": 1.0, "ended_at": 2.0,
            "manifest": {"shards": [{"id": sid, "cores": c, "long": lng} for sid, c, _, _, lng in shards]},
            "shards": [{"shard_id": sid, "state": "done" if state == "done" else "failed", "wall_s": w, "cpu_s": cpu,
                        "exit_code": 0} for sid, _, w, cpu, _ in shards],
        }

    def test_hints_each_only_when_they_apply(self) -> None:
        self.assertEqual(checks.result_hints(self._job("done", [("a", 4, 60.0, 200.0, None)]), 300.0), [])
        self.assertEqual(checks.result_hints(self._job("done", [("a", 8, 60.0, 60.0, None)]), 300.0),
                         ["cores: a declared 8, used 1.0"])
        # Under 30 s nothing is judged on cores; declaring 1 core is never too many.
        self.assertEqual(checks.result_hints(self._job("done", [("a", 8, 20.0, 1.0, None), ("b", 1, 60.0, 1.0, None)]), 300.0), [])
        many = self._job("failed", [("a", 8, 60.0, 60.0, None), ("b", 2, 60.0, 600.0, None), ("c", 4, 400.0, 1600.0, None),
                                    ("d", 4, 500.0, 2000.0, "big")])
        self.assertEqual(checks.result_hints(many, 300.0), [
            "cores: 2 shards off their declared cores (1 under half, 1 over twice); worst: a declared 8, used 1.0",
            "long: 1 shard ran over 300s without declaring long, e.g. c 400s",
        ])
        self.assertEqual(checks.result_hints(self._job("done", [("a", 1, 4.0, 1.0, None)]), 300.0),
                         ["ran 4s: a command this short need not go through the queue"])
        self.assertEqual(checks.result_hints(self._job("failed", [("a", 1, 4.0, 1.0, None)]), 300.0), [])

    def test_result_mail_carries_the_hints(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td), allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                store.create_topic("t")
                store.join_session(session_id="h", agent="Hector", topics=["t"], status="x")
                job = {**self._job("done", [("a", 8, 60.0, 60.0, None)]), "notify_to": "Hector", "notify_topic": "t"}
                store.submit_job(job_id="j", queue_name="default", who="Hector", team="t", prio="medium",
                                 label="L", manifest=job["manifest"])
                Dispatcher(store, cfg, queue_name="default")._notify_job_terminal(job, "done")
                [m] = [m for m in store.recent_messages(topics=["t"]) if m["kind"] == "queue-result"]
                self.assertEqual(m["body"].splitlines()[1:], ["cores: a declared 8, used 1.0"])
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
