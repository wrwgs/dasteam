# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""GitHub pull request watches: polling with ETags, events, delivery, monitor and CLI."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
import urllib.error
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.cli import build_parser, run_cli
from dasteam.config import load_config
from dasteam.daemon.github import GitHubClient, GitHubError, GitHubWatcher, configured_interval, parse_pr_ref
from dasteam.daemon.monitor import TeamMonitor
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_UNAVAILABLE, UsageError


class FakeGitHub:
    """One pull request; answers `304` when the caller's ETag matches the current body."""

    def __init__(self) -> None:
        self.pr: dict[str, Any] = {
            "state": "open", "merged": False, "draft": True, "head": {"sha": "a" * 40, "ref": "topic"},
            "base": {"ref": "main"}, "mergeable_state": "clean", "title": "Add things",
        }
        self.reviews: list[dict[str, Any]] = []
        self.runs: dict[str, list[dict[str, Any]]] = {}
        self.statuses: dict[str, list[dict[str, Any]]] = {}
        self.required: list[str] = []  # branch protection
        self.ruleset_required: list[str] = []
        self.rules_error: int | None = None
        self.calls: list[tuple[str, int]] = []
        self.fail: Exception | None = None

    def body(self, path: str) -> Any:
        base, _, query = path.partition("?")
        params = dict(kv.split("=") for kv in query.split("&") if kv)
        page, size = int(params.get("page", 1)), int(params.get("per_page", 30))
        window = slice((page - 1) * size, page * size)
        if base == "/repos/o/r/pulls/7":
            return self.pr
        if base == "/repos/o/r/pulls/7/reviews":
            return self.reviews[window]
        if base.startswith("/repos/o/r/commits/") and base.endswith("/check-runs"):
            runs = self.runs.get(base.split("/")[5], [])
            return {"total_count": len(runs), "check_runs": runs[window]}
        if base.startswith("/repos/o/r/commits/") and base.endswith("/status"):
            sts = self.statuses.get(base.split("/")[5], [])
            return {"total_count": len(sts), "statuses": sts[window]}
        if base == "/repos/o/r/branches/main":
            prot = {"required_status_checks": {"contexts": self.required}} if self.required else {}
            return {"name": "main", "protected": bool(self.required), "protection": prot}
        if base == "/repos/o/r/rules/branches/main":
            if self.rules_error:
                raise GitHubError(f"GitHub {self.rules_error}", code=self.rules_error)
            return [{"type": "required_status_checks",
                     "parameters": {"required_status_checks": [{"context": c} for c in self.ruleset_required]}}]
        raise GitHubError(f"GitHub 404 for {path}", code=404)

    def get(self, path: str, etag: str | None) -> tuple[int, str | None, Any]:
        if self.fail:
            raise self.fail
        body = self.body(path)
        tag = f'"{hash(json.dumps(body, sort_keys=True))}"'
        status = 304 if etag == tag else 200
        self.calls.append((path, status))
        return status, tag, None if status == 304 else json.loads(json.dumps(body))

    def run(self, rid: int, name: str, status: str = "completed", conclusion: str | None = "success") -> None:
        self.runs.setdefault(self.pr["head"]["sha"], [])
        runs = [r for r in self.runs[self.pr["head"]["sha"]] if r["id"] != rid]
        runs.append({"id": rid, "name": name, "status": status, "conclusion": conclusion})
        self.runs[self.pr["head"]["sha"]] = runs

    def status(self, sid: int, context: str, state: str) -> None:
        """The latest commit status of `context` (the combined endpoint keeps one per context)."""
        sts = [st for st in self.statuses.get(self.pr["head"]["sha"], []) if st["context"] != context]
        sts.append({"id": sid, "context": context, "state": state})
        self.statuses[self.pr["head"]["sha"]] = sts


class TestGitHubWatches(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"])
        self.gh = FakeGitHub()
        self.watcher = GitHubWatcher(self.store, interval_s=0.0, fetch=self.gh.get)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def poll(self) -> list[str]:
        sent, errors = self.watcher.poll_once()
        self.assertEqual(errors, [])
        return [m["subject"] for m in sent]

    def test_parse_pr_ref(self) -> None:
        for ref in ("https://github.com/O/R/pull/7", "https://github.com/o/r/pull/7/checks", "O/R#7"):
            self.assertEqual(parse_pr_ref(ref), ("o/r", 7), ref)
        for bad in ("https://github.com/o/r/issues/7", "o/r", "#7", "https://example.com/o/r/pull/7"):
            with self.assertRaises(UsageError, msg=bad):
                parse_pr_ref(bad)

    def test_events_from_first_poll_to_merge(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.gh.run(1, "build", "in_progress", None)
        self.assertEqual(self.poll(), [])  # the first poll records, it does not replay
        # Nothing changed: every part answers 304 and nothing is mailed.
        self.gh.calls.clear()
        self.assertEqual(self.poll(), [])
        self.assertTrue(all(status == 304 for _, status in self.gh.calls), self.gh.calls)

        self.gh.pr["draft"] = False
        self.gh.run(1, "build", conclusion="failure")
        self.gh.run(2, "lint", "in_progress", None)
        self.assertEqual(self.poll(), ["PR o/r#7 marked ready for review; required check failed: build"])
        self.gh.run(3, "test", conclusion="failure")
        self.assertEqual(self.poll(), ["PR o/r#7 required check failed: test"])  # each new failure
        self.assertEqual(self.poll(), [])

        # A push starts over: all green is reported once it holds for two polls.
        self.gh.pr["head"]["sha"] = "b" * 40
        self.gh.run(4, "build")
        self.assertEqual(self.poll(), ["PR o/r#7 new head bbbbbbbb"])
        self.gh.run(5, "test", "queued", None)
        self.assertEqual(self.poll(), [])
        self.gh.run(5, "test")
        self.assertEqual(self.poll(), [])
        self.assertEqual(self.poll(), ["PR o/r#7 all checks passed (2; the branch requires none)"])
        self.assertEqual(self.poll(), [])

        self.gh.reviews.append({"id": 9, "user": {"login": "cursor[bot]"}, "state": "COMMENTED"})
        self.gh.reviews.append({"id": 10, "user": {"login": "someone"}, "state": "PENDING"})
        self.gh.pr["mergeable_state"] = "dirty"
        self.assertEqual(self.poll(), ["PR o/r#7 has a merge conflict; review by cursor[bot]: commented"])

        self.gh.pr.update(state="closed", merged=True)
        self.assertEqual(self.poll(), ["PR o/r#7 merged; watch removed"])
        self.assertEqual(self.store.list_pr_watches(), [])
        mail = self.store.recent_messages(topics=["team-t"])
        self.assertEqual({(m["sender_disp"], m["kind"], tuple(m["to"])) for m in mail}, {("dasteam.github", "github", ("Priam",))})
        self.assertIn("https://github.com/o/r/pull/7", mail[-1]["body"])

    def test_long_lists_are_read_across_pages(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        for i in range(150):
            self.gh.run(i, f"job{i}")
        self.gh.run(149, "job149", "in_progress", None)  # on the second page
        self.gh.reviews = [{"id": i, "user": {"login": "r"}, "state": "COMMENTED"} for i in range(120)]
        self.assertEqual(self.poll(), [])
        self.gh.run(149, "job149", conclusion="failure")
        self.gh.reviews.append({"id": 500, "user": {"login": "late"}, "state": "APPROVED"})
        self.assertEqual(self.poll(), ["PR o/r#7 review by late: approved; required check failed: job149"])

    def test_every_page_of_a_long_list_is_asked_with_its_etag(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        for i in range(250):
            self.gh.run(i, f"job{i}")
        self.gh.run(149, "job149", "in_progress", None)  # moves to the end: the third of three pages
        self.gh.reviews = [{"id": i, "user": {"login": "r"}, "state": "COMMENTED"} for i in range(120)]
        self.gh.reviews[110]["state"] = "PENDING"  # not kept, on the second page
        self.assertEqual(self.poll(), [])
        # Nothing changed: every page of every list answers 304 (no counted call).
        self.gh.calls.clear()
        self.assertEqual(self.poll(), [])
        self.assertEqual(len(self.gh.calls), 3 + 2 + 1 + 1 + 2)  # check runs, reviews, status, pr, required
        self.assertTrue(all(status == 304 for _, status in self.gh.calls), self.gh.calls)
        # One page changed: only it is read; the others come from the snapshot, in place.
        self.gh.calls.clear()
        self.gh.run(149, "job149", conclusion="failure")
        self.assertEqual(self.poll(), ["PR o/r#7 required check failed: job149"])
        self.assertEqual([p for p, st in self.gh.calls if st == 200], ["/repos/o/r/commits/" + "a" * 40 + "/check-runs?per_page=100&page=3"])
        self.gh.calls.clear()
        self.gh.run(250, "late")  # a fourth page appears; the list keeps its order
        self.gh.run(250, "late", conclusion="failure")
        self.assertEqual(self.poll(), ["PR o/r#7 required check failed: late"])
        snap = self.store.list_pr_watches()[0]["snapshot"]
        self.assertEqual([r["id"] for r in snap["checks"]["runs"]], [r["id"] for r in self.gh.runs["a" * 40]])
        self.assertEqual(len(snap["checks"]["runs"]), 251)
        self.assertEqual(len(snap["reviews"]), 119)

    def test_a_rerun_that_turns_green_reports_passed(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.gh.run(1, "build", conclusion="failure")
        self.assertEqual(self.poll(), [])
        self.gh.run(2, "build", "in_progress", None)  # the rerun is a new run of the same name
        self.assertEqual(self.poll(), [])
        self.gh.run(2, "build", conclusion="failure")
        self.assertEqual(self.poll(), ["PR o/r#7 required check failed: build"])
        self.gh.run(3, "build")
        self.assertEqual(self.poll(), [])
        self.assertEqual(self.poll(), ["PR o/r#7 all checks passed (1; the branch requires none)"])

    def test_all_required_checks_passed(self) -> None:
        # Required: a check run (branch protection) and a commit status (ruleset).
        self.gh.required = ["build"]
        self.gh.ruleset_required = ["ci/external"]
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.gh.run(1, "build", "in_progress", None)
        self.gh.run(2, "slow-optional", "in_progress", None)
        self.assertEqual(self.poll(), [])
        self.gh.run(1, "build")
        self.assertEqual(self.poll(), [])  # ci/external has not reported yet
        self.gh.status(10, "ci/external", "pending")
        self.assertEqual(self.poll(), [])
        self.gh.status(11, "ci/external", "success")
        # At once, without a confirming poll, and while an optional check still runs.
        self.assertEqual(self.poll(), ["PR o/r#7 all required checks passed (2)"])
        self.gh.run(2, "slow-optional", conclusion="failure")
        self.assertEqual(self.poll(), ["PR o/r#7 optional check failed: slow-optional"])
        # A failing commit status is a failed check too; a new push starts over.
        self.gh.pr["head"]["sha"] = "c" * 40
        self.gh.run(3, "build")
        self.gh.status(12, "ci/external", "error")
        self.assertEqual(self.poll(), ["PR o/r#7 new head cccccccc; required check failed: ci/external"])
        self.gh.status(13, "ci/external", "success")
        self.assertEqual(self.poll(), ["PR o/r#7 all required checks passed (2)"])

    def test_unreadable_rulesets_require_nothing(self) -> None:
        self.gh.required = ["build"]
        self.gh.rules_error = 403
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.gh.run(1, "build", "in_progress", None)
        self.assertEqual(self.poll(), [])
        self.gh.run(1, "build")
        self.assertEqual(self.poll(), ["PR o/r#7 all required checks passed (1)"])

    def test_closed_or_missing_pull_requests_end_the_watch(self) -> None:
        self.gh.pr.update(state="closed")
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.assertEqual(self.poll(), ["PR o/r#7 already closed; watch removed"])
        self.store.add_pr_watch(repo="o/r", number=8, agent="Priam", topic="team-t")
        self.assertEqual(self.poll(), ["PR o/r#8 not found or not visible with these credentials; watch removed"])
        self.assertEqual(self.store.list_pr_watches(), [])

    def test_mail_for_a_finished_sub_agent_goes_to_its_parent(self) -> None:
        self.store.join_session(session_id="a-1", agent="Priam.ci", topics=[])
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam.ci", topic="team-t")
        self.poll()
        self.gh.pr["draft"] = False
        self.poll()
        self.assertEqual(self.store.recent_messages(topics=["team-t"])[-1]["to"], ["Priam.ci"])
        self.store.leave_session(session_id="a-1")
        self.gh.pr["draft"] = True
        self.poll()
        self.assertEqual(self.store.recent_messages(topics=["team-t"])[-1]["to"], ["Priam"])

    def test_a_watch_due_within_half_a_check_is_polled_now(self) -> None:
        # 30s interval, monitor checks every 30s: a watch polled 29s ago is polled again now.
        w = GitHubWatcher(self.store, interval_s=30.0, fetch=self.gh.get)
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE pr_watches SET polled_at = strftime('%s','now') - 29")
        w.poll_once()
        self.assertEqual(len(self.gh.calls), 6)
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE pr_watches SET polled_at = strftime('%s','now') - 10")
        w.poll_once()
        self.assertEqual(len(self.gh.calls), 6)

    def test_snapshots_of_older_code_are_re_recorded_silently(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.gh.run(1, "build", conclusion="failure")
        self.poll()
        w = self.store.list_pr_watches()[0]
        old = {k: w["snapshot"][k] for k in ("pr", "reviews", "checks")}  # the previous format
        old["ci"] = {"sha": self.gh.pr["head"]["sha"], "verdict": "failed", "pending": None}
        self.store.save_pr_watch(watch_id=w["id"], snapshot=old, etags={})
        self.assertEqual(self.poll(), [])  # no repeated failure, no error
        self.gh.pr["draft"] = False
        self.gh.run(2, "lint", conclusion="failure")
        self.assertEqual(self.poll(), ["PR o/r#7 marked ready for review; required check failed: lint"])

    def test_one_broken_watch_does_not_stop_the_others(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.store.add_pr_watch(repo="o/r", number=7, agent="Hector", topic="team-t")
        self.poll()
        bad = self.store.list_pr_watches()[0]
        self.store.save_pr_watch(watch_id=bad["id"], snapshot={"pr": {}}, etags={})
        self.gh.pr["draft"] = False
        sent, errors = self.watcher.poll_once()
        self.assertEqual(len(errors), 1)
        self.assertEqual([m["to"] for m in sent], [["Priam" if bad["agent"] == "hector" else "Hector"]])

    def test_stacked_prs_and_snapshots_of_older_code_are_read_again(self) -> None:
        self.gh.pr["base"] = {"ref": "feature", "repo": {"default_branch": "main"}}
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.poll()
        w = self.store.list_pr_watches()[0]
        self.assertTrue(w["snapshot"]["pr"]["stacked"])
        self.assertEqual(w["snapshot"]["pr"]["head_ref"], "topic")
        # A snapshot without the version (older code) is read in full: no ETags are sent.
        old = dict(w["snapshot"])
        old.pop("v")
        old["pr"] = {k: v for k, v in old["pr"].items() if k != "stacked"}
        self.store.save_pr_watch(watch_id=w["id"], snapshot=old, etags=w["etags"])
        self.gh.calls.clear()
        self.assertEqual(self.poll(), [])
        self.assertTrue(all(status == 200 for _, status in self.gh.calls), self.gh.calls)
        self.assertTrue(self.store.list_pr_watches()[0]["snapshot"]["pr"]["stacked"])

    def test_retiring_removes_watches_leaving_keeps_them(self) -> None:
        self.store.join_session(session_id="s-sid", agent="Priam.sub", topics=["team-t"])
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.store.add_pr_watch(repo="o/r", number=8, agent="Priam.sub", topic="team-t")
        self.store.leave_session(session_id="p-sid")  # a restart keeps them (the sub-agent's mail goes to Priam)
        self.assertEqual(sorted(w["number"] for w in self.store.list_pr_watches()), [7, 8])
        self.store.join_session(session_id="p2", agent="Priam", topics=["team-t"])
        self.store.leave_session(session_id="p2", done_status="finished")
        self.assertEqual(self.store.list_pr_watches(), [])

    def test_two_watches_of_one_pull_request_make_the_requests_of_one(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        w = GitHubWatcher(self.store, interval_s=60.0, fetch=self.gh.get)
        w.poll_once()
        one = list(self.gh.calls)  # the first read of the pull request for one watch
        self.assertEqual(len(one), 6)
        # A second watch, added later, is due at once; it takes the first along: one read for both.
        self.store.add_pr_watch(repo="o/r", number=7, agent="Hector", topic="team-t")
        self.gh.calls.clear()
        sent, errors = w.poll_once()
        self.assertEqual((sent, errors), ([], []))
        self.assertEqual(len(self.gh.calls), 6)
        self.assertTrue(all(status == 304 for _, status in self.gh.calls), self.gh.calls)
        # Then both are polled together, each with its own events, still by the requests of one.
        self.gh.pr["draft"] = False
        self.polled_ago(120)
        self.gh.calls.clear()
        sent, errors = w.poll_once()
        self.assertEqual(errors, [])
        self.assertEqual(sorted(m["to"][0] for m in sent), ["Hector", "Priam"])
        self.assertEqual(len(self.gh.calls), 6)
        self.assertEqual([st for _, st in self.gh.calls].count(200), 1)  # only the pull request changed
        self.gh.calls.clear()
        self.polled_ago(120)
        self.assertEqual(w.poll_once(), ([], []))
        self.assertEqual(len(self.gh.calls), 6)

    def polled_ago(self, seconds: float) -> None:
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE pr_watches SET polled_at = strftime('%s','now') - ?", (seconds,))

    def test_claims_poll_each_watch_once_per_interval(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.assertEqual(len(self.store.claim_pr_watches(interval_s=60)), 1)
        self.assertEqual(self.store.claim_pr_watches(interval_s=60), [])

    def test_monitor_raises_and_resolves_one_alert_when_github_is_unreachable(self) -> None:
        self.store.join_session(session_id="m-sid", agent="Manager", topics=["team-t"], role="manager")
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.cfg.monitor["disk_alert_gib"] = 0
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=self.watcher)
        self.gh.fail = GitHubError("no GitHub credentials")
        mon.check_once()
        mon.check_once()
        alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"]
        self.assertEqual(len(alerts), 1)
        self.assertIn("no GitHub credentials", alerts[0]["detail"])
        self.gh.fail = None
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"], [])
        mail = self.store.recent_messages(topics=["team-t"])
        self.assertEqual(len(mail), 1)  # the alert reaches this team's manager immediately
        self.assertEqual((mail[0]["kind"], mail[0]["to"]), ("alert", ["Manager"]))
        self.assertTrue(mail[0]["subject"].startswith("[monitor:github_unavailable] "))

    def test_github_unavailable_scoped_to_failing_watch_topics_only(self) -> None:
        self.store.create_topic("dasteam")
        self.store.create_topic("ptr-12-24")
        self.store.create_topic("other")
        self.store.join_session(session_id="mars-sid", agent="Mars", topics=["dasteam"], role="manager")
        self.store.join_session(session_id="dev-a-sid", agent="DevA", topics=["dasteam"])
        self.store.join_session(session_id="freya-sid", agent="Freya", topics=["ptr-12-24"], role="manager")
        self.store.join_session(session_id="nestor-sid", agent="Nestor", topics=["other"], role="manager")
        self.store.join_session(session_id="dev-o-sid", agent="DevO", topics=["other"])

        self.store.add_pr_watch(repo="wrwgs/dasteam", number=441, agent="DevA", topic="dasteam")
        self.store.add_pr_watch(repo="wrwgs/dasteam", number=442, agent="DevA", topic="dasteam")
        self.store.add_pr_watch(repo="other/repo", number=9, agent="DevO", topic="other")

        failing_repos: set[str] = {"wrwgs/dasteam"}

        def fake_fetch(path: str, etag: str | None) -> tuple[int, str | None, Any]:
            for repo in failing_repos:
                if f"/repos/{repo}/" in path:
                    raise GitHubError(f"GitHub request failed for {path}: Temporary failure in name resolution")
            if path.endswith("/pulls/9") or path.endswith("/pulls/441") or path.endswith("/pulls/442"):
                return 200, '"e1"', {
                    "state": "open", "merged": False, "draft": False,
                    "head": {"sha": "a" * 40, "ref": "topic"},
                    "base": {"ref": "main"}, "mergeable_state": "clean", "title": "PR",
                }
            if "/reviews" in path:
                return 200, '"e2"', []
            if "/check-runs" in path:
                return 200, '"e3"', {"total_count": 0, "check_runs": []}
            if "/status" in path:
                return 200, '"e4"', {"total_count": 0, "statuses": []}
            if "/branches/main" in path and "/rules/" not in path:
                return 200, '"e5"', {"name": "main", "protected": False, "protection": {}}
            if "/rules/branches/main" in path:
                return 200, '"e6"', []
            raise GitHubError(f"GitHub 404 for {path}", code=404)

        self.cfg.monitor["disk_alert_gib"] = 0
        watcher = GitHubWatcher(self.store, interval_s=0.0, fetch=fake_fetch)
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=watcher)

        # Only dasteam's watches fail; ptr-12-24 (no watches) and other (healthy watch) must not be alerted.
        mon.check_once()
        mon.check_once()
        alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["topic"], "dasteam")
        self.assertEqual(alerts[0]["dedup_key"], "github_unavailable:dasteam")
        self.assertIn("wrwgs/dasteam#441", alerts[0]["detail"])
        self.assertIn("(+1 more)", alerts[0]["detail"])
        self.assertNotIn("other/repo#9", alerts[0]["detail"])
        self.assertEqual([a for a in self.store.list_alerts(topics=["ptr-12-24"]) if a["kind"] == "github_unavailable"], [])
        self.assertEqual([a for a in self.store.list_alerts(topics=["other"]) if a["kind"] == "github_unavailable"], [])
        self.assertEqual(len([a for a in self.store.list_alerts(topics=["dasteam"]) if a["kind"] == "github_unavailable"]), 1)

        self.assertEqual(len(self.store.recent_messages(topics=["dasteam"])), 1)
        self.assertEqual(self.store.recent_messages(topics=["dasteam"])[0]["to"], ["Mars"])
        self.assertEqual(self.store.recent_messages(topics=["ptr-12-24"]), [])
        self.assertEqual(self.store.recent_messages(topics=["other"]), [])

        # Now other/repo also fails: each topic gets its own alert listing only its own watches.
        failing_repos.add("other/repo")
        mon.check_once()
        alerts_by_topic = {
            a["topic"]: a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"
        }
        self.assertEqual(set(alerts_by_topic), {"dasteam", "other"})
        self.assertEqual(alerts_by_topic["other"]["dedup_key"], "github_unavailable:other")
        self.assertIn("other/repo#9", alerts_by_topic["other"]["detail"])
        self.assertNotIn("wrwgs/dasteam", alerts_by_topic["other"]["detail"])
        self.assertNotIn("more", alerts_by_topic["other"]["detail"])
        self.assertEqual(len(self.store.recent_messages(topics=["other"])), 1)
        self.assertEqual(self.store.recent_messages(topics=["other"])[0]["to"], ["Nestor"])
        self.assertEqual(self.store.recent_messages(topics=["ptr-12-24"]), [])

        # When other recovers, only other's alert resolves; dasteam's stays open.
        failing_repos.remove("other/repo")
        mon.check_once()
        open_topics = {a["topic"] for a in self.store.list_alerts() if a["kind"] == "github_unavailable"}
        self.assertEqual(open_topics, {"dasteam"})

        # Escalation of dasteam's open alert still goes only to dasteam, never ptr-12-24 or other.
        mon._escalate(alerts_by_topic["dasteam"]["created_at"] + mon.escalate_s + 1.0)
        self.assertEqual(len(self.store.recent_messages(topics=["dasteam"])), 2)
        self.assertEqual(self.store.recent_messages(topics=["ptr-12-24"]), [])
        self.assertEqual(len(self.store.recent_messages(topics=["other"])), 1)

        # When dasteam recovers, its alert resolves too.
        failing_repos.clear()
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"], [])

    def test_github_unavailable_shared_pr_and_per_watch_delivery_error(self) -> None:
        for topic, mgr, dev in (("team-a", "MgrA", "DevA"), ("team-b", "MgrB", "DevB"), ("team-c", "MgrC", "DevC")):
            self.store.create_topic(topic)
            self.store.join_session(session_id=f"{mgr}-sid", agent=mgr, topics=[topic], role="manager")
            self.store.join_session(session_id=f"{dev}-sid", agent=dev, topics=[topic])
        self.store.add_pr_watch(repo="o/r", number=7, agent="DevA", topic="team-a")
        self.store.add_pr_watch(repo="o/r", number=7, agent="DevB", topic="team-b")
        self.cfg.monitor["disk_alert_gib"] = 0
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=self.watcher)

        # Shared PR fetch fails -> both watching topics alerted, unwatched team-c untouched.
        self.gh.fail = GitHubError("GitHub 503", code=503)
        mon.check_once()
        open_alerts = {a["topic"]: a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"}
        self.assertEqual(set(open_alerts), {"team-a", "team-b"})
        self.assertEqual(self.store.recent_messages(topics=["team-c"]), [])

        # Fetch recovers -> both resolve.
        self.gh.fail = None
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"], [])

        # Per-watch delivery failure on DevB only -> only team-b alerted, team-a & team-c untouched.
        dev_b_watch = next(w for w in self.store.list_pr_watches() if w["agent"] == "devb")
        self.store.save_pr_watch(watch_id=dev_b_watch["id"], snapshot={"pr": {}}, etags={})
        self.gh.pr["draft"] = False
        mon.check_once()
        open_alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"]
        self.assertEqual([(a["topic"], a["dedup_key"]) for a in open_alerts], [("team-b", "github_unavailable:team-b")])
        self.assertIn("DevB", open_alerts[0]["detail"])
        self.assertEqual(self.store.recent_messages(topics=["team-c"]), [])

    def test_github_unavailable_run_watch_and_interval_auto_resolve(self) -> None:
        for topic, mgr, dev in (("team-a", "MgrA", "DevA"), ("team-b", "MgrB", "DevB"), ("team-c", "MgrC", "DevC")):
            self.store.create_topic(topic)
            self.store.join_session(session_id=f"{mgr}-sid", agent=mgr, topics=[topic], role="manager")
            self.store.join_session(session_id=f"{dev}-sid", agent=dev, topics=[topic])
        self.store.add_github_watch(kind="run", repo="o/r", number=1001, agent="DevA", topic="team-a")
        self.store.add_github_watch(kind="run", repo="o/r", number=2002, agent="DevB", topic="team-b")

        def run_fetch(path: str, etag: str | None) -> tuple[int, str | None, Any]:
            if path.endswith("/runs/1001"):
                raise GitHubError("GitHub 503", code=503)
            return 200, '"r2"', {"id": 2002, "status": "in_progress"}

        self.cfg.monitor["disk_alert_gib"] = 0
        watcher = GitHubWatcher(self.store, interval_s=60.0, fetch=run_fetch)
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=watcher)

        # Pass 1: team-a run fails, team-b run succeeds -> only team-a alerted.
        mon.check_once()
        open_alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"]
        self.assertEqual([(a["topic"], a["dedup_key"]) for a in open_alerts], [("team-a", "github_unavailable:team-a")])
        self.assertEqual(len(self.store.recent_messages(topics=["team-a"])), 1)
        self.assertEqual(self.store.recent_messages(topics=["team-b"]), [])
        self.assertEqual(self.store.recent_messages(topics=["team-c"]), [])

        # Pass 2: team-b becomes due and succeeds while team-a is NOT due yet -> team-a alert stays open.
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE run_watches SET polled_at = strftime('%s','now') - 120 WHERE number = 2002")
        mon.check_once()
        open_alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"]
        self.assertEqual([a["topic"] for a in open_alerts], ["team-a"])

        # Pass 3: team-a becomes due again and still fails -> deduplicated, no duplicate mail.
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE run_watches SET polled_at = strftime('%s','now') - 120 WHERE number = 1001")
        mon.check_once()
        self.assertEqual(len(self.store.recent_messages(topics=["team-a"])), 1)

        # Pass 4: team-a unwatches its failing run -> alert resolves once topic has no active watches.
        self.store.remove_github_watch(kind="run", repo="o/r", number=1001, agent="DevA")
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"], [])

    def test_github_unavailable_legacy_alert_resolves_and_poll_crash_scopes_to_watch_topics(self) -> None:
        self.store.create_topic("team-a")
        self.store.create_topic("team-b")
        self.store.join_session(session_id="ma-sid", agent="MgrA", topics=["team-a"], role="manager")
        self.store.join_session(session_id="da-sid", agent="DevA", topics=["team-a"])
        self.store.join_session(session_id="mb-sid", agent="MgrB", topics=["team-b"], role="manager")
        self.store.add_pr_watch(repo="o/r", number=7, agent="DevA", topic="team-a")
        self.cfg.monitor["disk_alert_gib"] = 0
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=self.watcher)

        # Pre-upgrade unscoped legacy alert (topic=None) resolves on a normal poll pass.
        self.store.create_alert(
            kind="github_unavailable", dedup_key="github_unavailable",
            detail="pull request watches cannot reach GitHub: legacy",
        )
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"], [])

        # Unexpected crash inside poll() still routes only to topics with active watches, not team-b.
        before_b = len(self.store.recent_messages(topics=["team-b"]))
        with mock.patch.object(self.watcher, "poll", side_effect=RuntimeError("boom")):
            mon.check_once()
        open_alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"]
        self.assertEqual([(a["topic"], a["dedup_key"]) for a in open_alerts], [("team-a", "github_unavailable:team-a")])
        self.assertEqual(len(self.store.recent_messages(topics=["team-b"])), before_b)

        # Next working poll resolves it.
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_unavailable"], [])

    def run_msg(self, *argv: str) -> tuple[int, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": "p-sid"}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue() + err.getvalue()

    def test_without_credentials_the_monitor_warns_and_watches_are_refused(self) -> None:
        # No monitor at all: the watch is refused with what to do.
        rc, out = self.run_msg("pr", "watch", "o/r#7")
        self.assertEqual(rc, EX_UNAVAILABLE, out)
        self.assertIn("no `dasteam monitor` is polling GitHub pull requests", out)
        self.assertIn("No watch was added", out)

        # A monitor without credentials warns at start, never polls, and the refusal names it.
        missing = "no GitHub credentials: run `gh auth login` or set GH_TOKEN"
        watcher = GitHubWatcher(self.store, interval_s=0.0, fetch=self.gh.get, credentials=lambda: missing)
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=watcher)
        err = io.StringIO()
        with redirect_stderr(err):
            mon.run(once=True)
        self.assertIn("WARNING: " + missing, err.getvalue())
        rc, out = self.run_msg("pr", "watch", "o/r#8")
        self.assertEqual(rc, EX_UNAVAILABLE, out)
        self.assertIn(f"cannot poll GitHub ({missing} on that host; restart the monitor", out)
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        mon.check_once()
        self.assertEqual((self.store.list_pr_watches()[0]["polled_at"], self.gh.calls), (0, []))

        # A monitor with credentials makes watches possible.
        GitHubWatcher(self.store, interval_s=0.0, fetch=self.gh.get).poll_once()
        self.assertEqual(self.run_msg("pr", "watch", "o/r#8")[0], 0)

        # A monitor that stopped reporting no longer counts.
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE service_status SET fresh_until = 0")
        self.assertEqual(self.run_msg("pr", "watch", "o/r#9")[0], EX_UNAVAILABLE)

    def test_client_reports_missing_credentials(self) -> None:
        env = {k: v for k, v in os.environ.items() if k not in ("GH_TOKEN", "GITHUB_TOKEN")}
        not_logged_in = mock.Mock(returncode=1, stdout="", stderr="not logged in")
        with mock.patch.dict("os.environ", env, clear=True), mock.patch("subprocess.run", return_value=not_logged_in):
            self.assertEqual(GitHubClient().credentials_error(), "no GitHub credentials: run `gh auth login` or set GH_TOKEN")
            with mock.patch.dict("os.environ", {"GH_TOKEN": "t"}):
                self.assertIsNone(GitHubClient().credentials_error())

    def test_workflow_run_watch_delivers_completion_once(self) -> None:
        url = "https://github.com/O/R/actions/runs/48349553192"
        run_id = 48349553192
        # A still-running older PR-only monitor cannot accept this watch.
        self.store.report_service(name="github:old", data={"credentials": True}, fresh_s=60)
        self.assertEqual(self.run_msg("run", "watch", url)[0], EX_UNAVAILABLE)
        self.poll()
        self.assertEqual(self.run_msg("run", "watch", url)[0], 0)
        self.assertIn(str(run_id), self.run_msg("run", "list")[1])
        self.assertEqual(self.store.list_pr_watches(), [])
        [watch] = self.store.list_github_watches(kind="run")
        completed = {"id": run_id, "status": "completed", "conclusion": "cancelled", "name": "Full gate",
                     "head_branch": "main", "head_sha": "abcd1234" * 5}
        get = mock.Mock(side_effect=[
            (200, "pending", {"id": run_id, "status": "in_progress"}), (304, "pending", None),
            GitHubError("temporarily unavailable", 503), (200, "finished", completed),
        ])
        self.watcher.fetch = get
        self.assertEqual(self.poll(), [])
        self.assertEqual(self.poll(), [])
        get.assert_called_with(f"/repos/o/r/actions/runs/{run_id}", "pending")
        sent, errors = self.watcher.poll_once()
        self.assertTrue(errors)
        self.assertEqual(sent, [])
        [subject] = self.poll()
        self.assertIn("cancelled (main @ abcd1234)", subject)
        self.assertEqual(self.poll(), [])
        self.assertEqual(self.store.list_github_watches(kind="run"), [])
        self.watcher.fetch = mock.Mock(return_value=(200, "finished", completed))
        errors: list[str] = []
        self.assertEqual(self.watcher._poll_runs([watch], errors), [])  # a stale claim cannot deliver twice
        self.assertEqual(errors, [])
        self.assertEqual(self.run_msg("run", "watch", url)[0], 0)
        self.assertEqual(self.poll(), [subject])  # already complete on first check
        inbox = self.store.check_inbox(agent="Priam", topics=["team-t"])
        self.assertEqual(len(inbox["messages"]), 2)
        self.assertIn(url.lower(), inbox["messages"][0]["body"])

    def test_two_watches_of_one_run_make_the_requests_of_one(self) -> None:
        run_id = 48349553192
        for agent in ("Priam", "Hector"):
            self.store.add_github_watch(kind="run", repo="o/r", number=run_id, agent=agent, topic="team-t")
        running = {"id": run_id, "status": "in_progress"}
        completed = {"id": run_id, "status": "completed", "conclusion": "success", "name": "CI",
                     "head_branch": "main", "head_sha": "abcd1234" * 5}
        get = mock.Mock(side_effect=[(200, "e1", running), (304, "e1", None), (200, "e2", completed)])
        self.watcher.fetch = get
        self.assertEqual(self.watcher.poll_once(), ([], []))
        self.assertEqual(get.call_count, 1)  # one read for both watches
        self.assertEqual({w["etags"]["run"] for w in self.store.list_github_watches(kind="run")}, {"e1"})
        self.assertEqual(self.watcher.poll_once(), ([], []))
        self.assertEqual(get.call_count, 2)
        get.assert_called_with(f"/repos/o/r/actions/runs/{run_id}", "e1")
        sent, errors = self.watcher.poll_once()
        self.assertEqual((get.call_count, errors), (3, []))
        self.assertEqual(sorted(m["to"][0] for m in sent), ["Hector", "Priam"])  # each watcher its mail
        self.assertEqual(self.store.list_github_watches(kind="run"), [])

    def test_run_watch_unwatch_and_missing_run(self) -> None:
        self.poll()
        self.assertEqual(self.run_msg("run", "watch", "https://github.com/o/r/pull/8")[0], 64)
        self.assertEqual(self.run_msg("run", "watch", "o/r#8", "o/r#9")[0], 0)
        self.assertEqual(self.run_msg("run", "unwatch", "o/r#9")[0], 0)
        self.watcher.fetch = mock.Mock(side_effect=GitHubError("not found", 404))
        self.assertEqual(self.poll(), ["run 8 not found or inaccessible"])
        self.assertEqual(self.store.list_github_watches(kind="run"), [])

    def test_cli_watch_list_unwatch(self) -> None:
        run = self.run_msg
        self.store.report_service(name="github:h:1", data={"host": "h", "pid": 1, "credentials": True}, fresh_s=60)

        rc, out = run("pr", "watch", "https://github.com/O/R/pull/7", "o/r#8")
        self.assertEqual(rc, 0, out)
        self.assertIn("watching o/r#7 for Priam in team-t", out)
        rc, out = run("pr", "watch", "o/r#7", "--notify", "Hector")
        self.assertEqual(rc, 0, out)
        rc, out = run("pr", "list")
        self.assertEqual(out.count("Priam"), 2, out)
        self.assertIn("never polled", out)
        rc, out = run("pr", "list", "--all")
        self.assertIn("Hector", out)
        self.assertEqual(run("pr", "unwatch", "o/r#7")[1].strip(), "removed 1 watch(es)")
        self.assertEqual(run("pr", "unwatch", "o/r#7", "--everyone")[1].strip(), "removed 1 watch(es)")
        rc, out = run("pr", "watch", "o/r")
        self.assertEqual(rc, 64, out)


class TestGitHubQuota(unittest.TestCase):
    """The poll interval and the guard on the token's REST quota."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="m-sid", agent="Nestor", topics=["team-t"], role="manager")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"])
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        self.gh = FakeGitHub()
        self.now = 1_800_000_000.0
        self.left: tuple[int, float] | None = None

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def watcher(self, **kw: Any) -> GitHubWatcher:
        return GitHubWatcher(self.store, fetch=self.gh.get, rate=lambda: self.left, clock=lambda: self.now, **kw)

    def polled_ago(self, seconds: float) -> None:
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE pr_watches SET polled_at = strftime('%s','now') - ?", (seconds,))

    def test_a_watch_is_polled_once_a_minute_by_default(self) -> None:
        self.assertIsNone(build_parser().parse_args(["monitor"]).github_interval)
        w = self.watcher()
        self.assertEqual(w.interval_s, 60.0)
        w.check_interval_s = 30.0
        self.polled_ago(40)  # not due: 60 s less half a check is 45 s
        w.poll_once()
        self.assertEqual(self.gh.calls, [])
        self.polled_ago(50)
        w.poll_once()
        self.assertEqual(len(self.gh.calls), 6)

    def test_below_the_floor_watches_are_polled_less_often_and_at_zero_not_at_all(self) -> None:
        w = self.watcher()
        self.assertEqual(w.interval_now(), 60.0)  # quota unknown: the interval
        self.left = (4000, self.now + 3600)
        self.assertEqual((w.quota(), w.interval_now()), (None, 60.0))
        self.left = (250, self.now + 3600)  # half the floor: twice the interval
        self.assertEqual((w.quota(), w.interval_now()), ((250, self.now + 3600), 120.0))
        self.left = (5, self.now + 600)  # 100 times the interval, but not past the reset
        self.assertEqual(w.interval_now(), 600.0)
        self.left = (0, self.now + 600)
        self.assertIsNone(w.interval_now())
        self.polled_ago(10_000)
        self.assertEqual(w.poll_once(), ([], []))
        self.assertEqual(self.gh.calls, [])  # paused: no call at all
        self.now += 601  # the quota reset
        self.assertEqual((w.quota(), w.interval_now()), (None, 60.0))
        w.poll_once()
        self.assertEqual(len(self.gh.calls), 6)

    def test_running_out_during_a_poll_stops_the_rest_until_the_reset(self) -> None:
        self.store.add_pr_watch(repo="o/r", number=8, agent="Priam", topic="team-t")
        w = self.watcher()
        get = self.gh.get

        def last_calls(path: str, etag: str | None) -> tuple[int, str | None, Any]:
            self.left = (0, self.now + 600)  # this response used the last call
            return get(path, etag)

        w.fetch = last_calls
        self.polled_ago(10_000)
        w.poll_once()
        self.assertEqual(len(self.gh.calls), 6)  # #7's poll ran to its end
        self.assertFalse([p for p, _ in self.gh.calls if "/pulls/8" in p])  # #8 waits for the reset
        self.assertEqual(len(self.store.list_pr_watches()), 2)

    def test_one_quota_alert_to_the_managers_in_the_configured_zone(self) -> None:
        self.cfg.timezone = "America/Los_Angeles"
        self.cfg.monitor["disk_alert_gib"] = 0
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=self.watcher())
        reset = 1_800_003_540.0  # 2027-01-15 00:59 PST
        self.left = (120, reset)
        mon.check_once()
        mon.check_once()
        alerts = [a for a in self.store.list_alerts() if a["kind"] == "github_quota_low"]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["detail"], "GitHub REST quota low: 120 calls left, resets 00:59 PST; "
                                              "pull request watches poll every 250s until then")
        mail = [m for m in self.store.recent_messages(topics=["team-t"]) if "quota" in m["body"]]
        self.assertEqual([m["to"] for m in mail], [["Nestor"]])
        self.left = (4999, reset + 3600)  # reset: the alert resolves
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_quota_low"], [])

    def test_quota_low_scoped_to_topics_with_active_watches(self) -> None:
        self.store.create_topic("team-run")
        self.store.create_topic("team-idle")
        self.store.join_session(session_id="mr-sid", agent="MgrRun", topics=["team-run"], role="manager")
        self.store.join_session(session_id="dr-sid", agent="DevRun", topics=["team-run"])
        self.store.join_session(session_id="mi-sid", agent="MgrIdle", topics=["team-idle"], role="manager")
        self.store.add_github_watch(kind="run", repo="o/r", number=99, agent="DevRun", topic="team-run")
        self.cfg.timezone = "America/Los_Angeles"
        self.cfg.monitor["disk_alert_gib"] = 0
        base_get = self.gh.get

        def fetch_with_run(path: str, etag: str | None) -> tuple[int, str | None, Any]:
            if path == "/repos/o/r/actions/runs/99":
                return 200, '"r99"', {"id": 99, "status": "in_progress"}
            return base_get(path, etag)

        w = self.watcher()
        w.fetch = fetch_with_run
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, github=w)
        reset = 1_800_003_540.0
        self.left = (120, reset)
        mon.check_once()
        mon.check_once()
        alerts = {a["topic"]: a for a in self.store.list_alerts() if a["kind"] == "github_quota_low"}
        self.assertEqual(set(alerts), {"team-t", "team-run"})
        self.assertEqual(alerts["team-t"]["dedup_key"], "github_quota_low:team-t")
        self.assertEqual(alerts["team-run"]["dedup_key"], "github_quota_low:team-run")
        self.assertEqual([a for a in self.store.list_alerts(topics=["team-idle"]) if a["kind"] == "github_quota_low"], [])
        self.assertEqual([m["to"] for m in self.store.recent_messages(topics=["team-t"]) if "quota" in m["body"]], [["Nestor"]])
        self.assertEqual([m["to"] for m in self.store.recent_messages(topics=["team-run"]) if "quota" in m["body"]], [["MgrRun"]])
        self.assertEqual(self.store.recent_messages(topics=["team-idle"]), [])

        # Removing team-run's watch resolves team-run's quota alert while team-t's remains open.
        self.store.remove_github_watch(kind="run", repo="o/r", number=99, agent="DevRun")
        mon.check_once()
        self.assertEqual([a["topic"] for a in self.store.list_alerts() if a["kind"] == "github_quota_low"], ["team-t"])

        # Quota resets -> remaining alert resolves.
        self.left = (4999, reset + 3600)
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "github_quota_low"], [])

    def test_client_reads_the_quota_from_every_response(self) -> None:
        client = GitHubClient()
        client._token = "t"
        ok = mock.MagicMock()
        ok.__enter__.return_value = ok
        ok.status, ok.headers = 200, {"ETag": '"e"', "X-RateLimit-Remaining": "4321", "X-RateLimit-Reset": "1800000000"}
        ok.read.return_value = b"{}"
        with mock.patch("urllib.request.urlopen", return_value=ok):
            client.get("/x", None)
        self.assertEqual(client.rate, (4321, 1_800_000_000.0))
        for code, left in ((304, "4321"), (403, "0")):
            err = urllib.error.HTTPError("u", code, "m", {"X-RateLimit-Remaining": left, "X-RateLimit-Reset": "1800000600"}, None)
            with mock.patch("urllib.request.urlopen", side_effect=err):
                try:
                    client.get("/x", '"e"')
                except GitHubError:
                    pass
            self.assertEqual(client.rate, (int(left), 1_800_000_600.0))



class TestGitHubIntervalConfig(unittest.TestCase):
    """The poll interval: `--github-interval`, else `[monitor] github_interval_s`, else 60 s."""

    def test_neither_flag_nor_key_gives_sixty_seconds(self) -> None:
        self.assertEqual(configured_interval({}, None), 60.0)

    def test_the_key_sets_the_interval(self) -> None:
        self.assertEqual(configured_interval({"github_interval_s": 30}, None), 30.0)

    def test_the_flag_wins_over_the_key(self) -> None:
        self.assertEqual(configured_interval({"github_interval_s": 30}, 15.0), 15.0)

    def test_an_invalid_key_is_a_config_error_naming_it(self) -> None:
        for bad in ("30", 0, -5, True, float("nan"), float("inf"), [30]):
            with self.subTest(bad=bad), self.assertRaisesRegex(UsageError, r"\[monitor\] github_interval_s"):
                configured_interval({"github_interval_s": bad}, None)

    def run_monitor(self, toml: str, *flags: str) -> tuple[int, Any, str]:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            home.mkdir()
            (home / "config.toml").write_text(toml + f'[scratch]\nroot = "{tmp}/scratch"\n')
            err = io.StringIO()
            with mock.patch("dasteam.daemon.monitor.GitHubWatcher") as watcher, mock.patch("dasteam.daemon.monitor.TeamMonitor") as mon, \
                    mock.patch.dict(os.environ, {"XDG_CONFIG_HOME": f"{tmp}/xdg"}), redirect_stderr(err):
                mon.return_value.run.return_value = 0
                rc = run_cli(["--home", str(home), "monitor", "--once", *flags])
            return rc, watcher, err.getvalue()

    def test_the_monitor_reads_the_key(self) -> None:
        rc, watcher, _ = self.run_monitor("[monitor]\ngithub_interval_s = 30\n")
        self.assertEqual(rc, 0)
        self.assertEqual(watcher.call_args.kwargs["interval_s"], 30.0)

    def test_the_monitor_exits_64_on_an_invalid_key(self) -> None:
        rc, _, err = self.run_monitor("[monitor]\ngithub_interval_s = 0\n")
        self.assertEqual(rc, 64)
        self.assertIn("[monitor] github_interval_s", err)


if __name__ == "__main__":
    unittest.main()
