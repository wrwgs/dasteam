# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""GitHub call logs: the monitor's request log and `dasteam github-usage` (temp dirs only, no network)."""

from __future__ import annotations

import io
import json
import os
import tempfile
import time
import unittest
import urllib.error
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam import github_usage
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.github import GitHubClient, GitHubError, GitHubWatcher, call_log_file
from dasteam.store.db import LocalStore
from dasteam.util import host_name

RESET = 1_800_003_600


def response(status: int, used: int) -> mock.MagicMock:
    ok = mock.MagicMock()
    ok.__enter__.return_value = ok
    ok.status = status
    ok.headers = {"ETag": '"e"', "X-RateLimit-Remaining": str(5000 - used), "X-RateLimit-Used": str(used),
                  "X-RateLimit-Reset": str(RESET)}
    ok.read.return_value = b"{}"
    return ok


def http_error(code: int, used: int) -> urllib.error.HTTPError:
    headers = {"X-RateLimit-Remaining": str(5000 - used), "X-RateLimit-Used": str(used), "X-RateLimit-Reset": str(RESET)}
    return urllib.error.HTTPError("u", code, "m", headers, None)  # type: ignore[arg-type]


class RequestLogTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name) / "calls"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def lines(self) -> list[dict[str, Any]]:
        return [json.loads(x) for x in call_log_file(self.dir).read_text().splitlines()]

    def test_one_line_per_request_with_status_quota_and_watch(self) -> None:
        client = GitHubClient(log_dir=self.dir)
        client._token = "t"
        client.serving, client.watch_ids = "pr o/r#7 Priam", [3]
        with mock.patch("urllib.request.urlopen", return_value=response(200, 10)):
            client.get("/repos/o/r/pulls/7", None)
        with mock.patch("urllib.request.urlopen", side_effect=http_error(304, 10)):
            client.get("/repos/o/r/pulls/7", '"e"')
        with mock.patch("urllib.request.urlopen", side_effect=http_error(403, 5000)):
            with self.assertRaises(GitHubError):
                client.get("/repos/o/r/rules/branches/main", None)
        with mock.patch("urllib.request.urlopen", side_effect=urllib.error.URLError("down")):
            with self.assertRaises(GitHubError):
                client.get("/repos/o/r/pulls/7", None)
        recs = self.lines()
        self.assertEqual(call_log_file(self.dir).name, f"daemon-{host_name()}.jsonl")
        self.assertEqual([(r["status"], r["conditional"], r["used"], r["remaining"]) for r in recs],
                         [(200, False, 10, 4990), (304, True, 10, 4990), (403, False, 5000, 0), (None, False, None, None)])
        self.assertEqual({r["serving"] for r in recs}, {"pr o/r#7 Priam"})
        self.assertEqual([r["watches"] for r in recs], [[3]] * 4)
        self.assertEqual({r["reset"] for r in recs[:3]}, {RESET})
        self.assertNotIn("Bearer", call_log_file(self.dir).read_text())

    def test_no_log_without_a_directory_and_a_failed_write_changes_nothing(self) -> None:
        client = GitHubClient()
        client._token = "t"
        with mock.patch("urllib.request.urlopen", return_value=response(200, 1)):
            self.assertEqual(client.get("/x", None)[0], 200)
        self.assertFalse(self.dir.exists())
        self.dir.parent.mkdir(parents=True, exist_ok=True)
        self.dir.write_text("a file where the directory should be")
        client = GitHubClient(log_dir=self.dir)
        client._token = "t"
        with mock.patch("urllib.request.urlopen", return_value=response(200, 2)):
            self.assertEqual(client.get("/x", None)[0], 200)
        self.assertEqual(client.rate, (4998, float(RESET)))

    def test_the_watcher_names_the_watches_each_request_serves(self) -> None:
        cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        store = LocalStore(cfg)
        try:
            store.create_topic("team-t")
            store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"])
            store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"])
            store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
            store.add_pr_watch(repo="o/r", number=7, agent="Hector", topic="team-t")
            ids = sorted(w["id"] for w in store.list_pr_watches())
            watcher = GitHubWatcher(store, interval_s=0.0, credentials=lambda: None, rate=lambda: None,
                                    call_log=self.dir)
            seen: list[tuple[str, list[int]]] = []

            def fetch(path: str, etag: str | None) -> tuple[int, str | None, Any]:
                seen.append((watcher.client.serving, list(watcher.client.watch_ids)))
                raise GitHubError("down")

            watcher.fetch = fetch
            _, errors = watcher.poll_once()
            self.assertEqual(len(errors), 1)
            self.assertEqual(seen, [("pr o/r#7 Priam,Hector", ids)])  # one read for both watches
            self.assertEqual((watcher.client.serving, watcher.client.watch_ids), ("", []))
            self.assertEqual(watcher.client.log_file, call_log_file(self.dir))
        finally:
            store.close()


class UsageReportTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name) / "calls"
        self.dir.mkdir()
        self.scratch = Path(self.tmp.name) / "scratch"
        self.t0 = time.time() - 600

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def write(self, name: str, recs: list[dict[str, Any]], tail: str = "") -> None:
        (self.dir / name).write_text("".join(json.dumps(r) + "\n" for r in recs) + tail)

    def gh(self, dt: float, args: list[str], **kw: Any) -> dict[str, Any]:
        rec = {"t": self.t0 + dt, "host": "h1", "tool": "gh", "args": args, "exit": 0, "cwd": "/w", "chain": "claude<zsh",
               "claude_session": None, "codex_session": None, "queue_who": None, "queue_job": None}
        rec.update(kw)
        return rec

    def req(self, dt: float, status: int | None, used: int | None, serving: str = "pr o/r#7 Priam") -> dict[str, Any]:
        return {"t": self.t0 + dt, "host": "h1", "path": "/repos/o/r/pulls/7", "status": status, "conditional": True,
                "remaining": None if used is None else 5000 - used, "used": used, "reset": RESET, "serving": serving}

    def fixture(self) -> None:
        self.write("h1.jsonl", [
            self.gh(1, ["pr", "view", "7", "--json", "url"], claude_session="sess-a"),
            self.gh(2, ["pr", "checks", "7"], claude_session="sess-a", cwd=f"{self.scratch}/Argus.sub-x/sub"),
            self.gh(3, ["api", "repos/o/r/pulls/7"], codex_session="thr-d"),
            self.gh(4, ["run", "list"], queue_who="Q1"),
            self.gh(5, ["pr", "view"], claude_session="unknown-session"),
            self.gh(-7200, ["pr", "view"], claude_session="sess-a"),  # before --since
        ], tail="{cut off")
        self.write("daemon-h1.jsonl", [
            self.req(10, 200, 100),
            self.req(11, 304, 100),
            self.req(12, 200, 150, serving="pr o/r#8 Argus"),
            self.req(13, None, None),
            self.req(14, 200, 151),
        ])

    def test_report_by_caller_command_watch_and_quota_window(self) -> None:
        self.fixture()
        gh, daemon = github_usage.read_logs(self.dir, self.t0)
        self.assertEqual((len(gh), len(daemon)), (5, 5))
        sessions = [{"session_id": "sess-a", "thread_id": None, "agent_disp": "Argus"},
                    {"session_id": "codex-1", "thread_id": "thr-d", "agent_disp": "Daedalus"}]
        rep = github_usage.report(gh, daemon, github_usage.Callers(sessions, self.scratch))
        callers: dict[str, int] = {}
        for c in rep["gh_by_hour"].values():
            for who, n in c.items():
                callers[who] = callers.get(who, 0) + n
        self.assertEqual(callers, {"Argus": 1, "Argus [Argus.sub-x]": 1, "Daedalus": 1, "Q1": 1,
                                   "h1:claude<zsh (session unknown-)": 1})
        self.assertEqual(rep["gh_commands"], {"pr view": 2, "pr checks": 1, "api repos/o/r/pulls/7": 1, "run list": 1})
        hours = list(rep["daemon_by_hour"].values())
        self.assertEqual(sum(h["requests"] for h in hours), 5)
        self.assertEqual(sum(h["counted"] for h in hours), 3)  # not the 304, not the unanswered one
        by_watch: dict[str, int] = {}
        for h in hours:
            for w, n in h["by_watch"].items():
                by_watch[w] = by_watch.get(w, 0) + n
        self.assertEqual(by_watch, {"pr o/r#7 Priam": 2, "pr o/r#8 Argus": 1})
        self.assertEqual(rep["quota_windows"], [{"reset": RESET, "used": 151, "seen": self.t0 + 14,
                                                  "daemon_counted": 3, "others": 148}])

    def test_since_and_directory(self) -> None:
        self.assertEqual(github_usage.parse_since("90m"), 5400.0)
        self.assertEqual(github_usage.parse_since("2d"), 172800.0)
        self.assertEqual(github_usage.parse_since("30"), 30.0)
        with self.assertRaises(Exception):
            github_usage.parse_since("1 hour")
        with mock.patch.dict(os.environ, {github_usage.LOG_DIR_ENV: ""}):
            self.assertEqual(github_usage.log_dir(None, {"github_call_log": "/c"}), Path("/c"))
            with self.assertRaises(Exception):
                github_usage.log_dir(None, {})
        with mock.patch.dict(os.environ, {github_usage.LOG_DIR_ENV: "/e"}):
            self.assertEqual(github_usage.log_dir(None, {"github_call_log": "/c"}), Path("/e"))
            self.assertEqual(github_usage.log_dir("/d", {}), Path("/d"))

    def test_cli_prints_the_report(self) -> None:
        self.fixture()
        home = Path(self.tmp.name) / "home"
        home.mkdir()
        (home / "config.toml").write_text(f'[monitor]\ngithub_call_log = "{self.dir}"\n[scratch]\nroot = "{self.scratch}"\n')
        store = LocalStore(load_config(home=home, allow_unsafe_fs=True))
        try:
            store.create_topic("team-t")
            store.join_session(session_id="sess-a", agent="Argus", topics=["team-t"])
        finally:
            store.close()
        out = io.StringIO()
        env = {github_usage.LOG_DIR_ENV: "", "XDG_CONFIG_HOME": str(Path(self.tmp.name) / "xdg")}
        with mock.patch.dict(os.environ, env), redirect_stdout(out):
            self.assertEqual(run_cli(["--home", str(home), "github-usage", "--since", "1h"]), 0)
        text = out.getvalue()
        self.assertIn("gh invocations by hour and caller (5;", text)
        self.assertIn("Argus [Argus.sub-x] 1", text)
        self.assertIn("   2  gh pr view", text)
        self.assertIn("counted by pull request", text)
        self.assertRegex(text, r"Used 151 at \d\d:\d\d \S+, daemon 3, others 148")


if __name__ == "__main__":
    unittest.main()
