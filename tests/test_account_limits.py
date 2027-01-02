# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The limits of CLI accounts: each CLI's answer in its recorded shape (synthetic values), the bounded
request, the bridge's poller, the dashboard's fields and figure, and the monitor's alert."""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import tempfile
import shlex
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters import agy, claude, codex
from dasteam.adapters.limits import SpentTokens, parse_reply, parse_reply_detail, read_limits, read_limits_detail, window_name
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.monitor import LIMIT_ALERT_KIND, TeamMonitor
from dasteam.managed.limits import (ERROR_CODES, LimitPoller, _error_code, account_limits, account_name, account_of,
                                    account_table, holders, reset_text)
from dasteam.managed.team import Managed, NoLimitsCommand
from dasteam.store.db import LocalStore
from dasteam.tui.web import Dashboard

PAGE = Path(__file__).resolve().parents[1] / "src" / "dasteam" / "tui" / "web_page.html"
RESET_ISO, RESET = "2030-01-01T09:00:00+00:00", 1893488400.0

CLAUDE_REPORT = {"type": "assistant", "message": {"usage": {"input_tokens": 0}}, "usage_report": {"rate_limits": {"limits": [
    {"kind": "session", "group": "session", "percent": 12, "resets_at": RESET_ISO, "scope": None, "severity": "normal"},
    {"kind": "weekly_all", "group": "weekly", "percent": 82, "resets_at": RESET_ISO, "scope": None, "is_active": True},
    {"kind": "weekly_scoped", "group": "weekly", "percent": 40, "resets_at": RESET_ISO,
     "scope": {"model": {"display_name": "Big"}, "surface": None}},
]}}}
CLAUDE_RESULT = {"type": "result", "num_turns": 0, "usage": {"input_tokens": 0, "output_tokens": 0}}
CODEX_RESULT = {"rateLimits": {"primary": {"usedPercent": 1, "windowDurationMins": 300, "resetsAt": 1}},
                "rateLimitsByLimitId": {
    "codex": {"primary": {"usedPercent": 31, "windowDurationMins": 10080, "resetsAt": int(RESET)}, "secondary": None},
    "other": {"limitName": "Other", "primary": {"usedPercent": 5, "windowDurationMins": 300, "resetsAt": int(RESET)}}}}
AGY_ANSWER = {"num_turns": 0, "usage": {"input_tokens": 0, "output_tokens": 0}, "command": {"name": "usage", "data": {"groups": [
    {"name": "Gemini Models", "buckets": [
        {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.25, "reset_time": "2030-01-01T09:00:00Z"},
        {"id": "gemini-5h", "window": "5h", "remaining_fraction": 1, "reset_time": "1970-01-01T00:00:00Z"}]}]}}}


def row(window: str, used: float, resets_at: float | None = RESET, scope: str | None = None) -> dict[str, Any]:
    return {"window": window, "used_percent": used, "resets_at": resets_at, "scope": scope}


class TestParsers(unittest.TestCase):
    def test_recorded_shapes(self) -> None:
        self.assertEqual(claude.parse_limits(CLAUDE_REPORT), [row("5h", 12.0), row("week", 82.0), row("week", 40.0, scope="Big")])
        self.assertEqual(codex.parse_limits(CODEX_RESULT), [row("week", 31.0), row("5h", 5.0, scope="Other")])
        self.assertEqual(codex.parse_limits({"rateLimits": CODEX_RESULT["rateLimitsByLimitId"]["codex"]}), [row("week", 31.0)])
        self.assertEqual(agy.parse_limits(AGY_ANSWER), [row("week", 75.0, scope="Gemini Models"),
                                                        row("5h", 0.0, None, scope="Gemini Models")])

    def test_windows_go_by_their_length(self) -> None:
        self.assertEqual([window_name(m) for m in (300, 10080, 1440, 90, 0, None, True, "300", float("nan"))],
                         ["5h", "week", "1d", "90m", None, None, None, None, None])

    def test_an_unknown_shape_is_not_known_and_never_raises(self) -> None:
        bad = [{}, [], None, "x", 3, {"usage_report": []}, {"usage_report": {"rate_limits": {"limits": "x"}}},
               {"usage_report": {"rate_limits": {"limits": [None, {"kind": 3, "percent": 1}, {"kind": "k", "percent": "9"}]}}},
               {"rateLimitsByLimitId": {"a": None, "b": {"primary": [], "secondary": {"usedPercent": 3}}}}, {"rateLimits": 7},
               {"command": {"data": {"groups": [{"buckets": [{"window": "5h", "remaining_fraction": None}]}, 4]}}}]
        for parse in (claude.parse_limits, codex.parse_limits, agy.parse_limits):
            for shape in bad:
                with self.subTest(parser=parse.__module__, shape=shape):
                    self.assertIsNone(parse(shape))


class TestRequests(unittest.TestCase):
    """The requests against fake CLIs on PATH."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        env = mock.patch.dict(os.environ, {"PATH": f"{self.tmp}:/usr/bin:/bin", "CODEX_HOME": str(self.tmp / "none"),
                                           "DASTEAM_AS": "Someone"})
        env.start()
        self.addCleanup(env.stop)

    def fake(self, cli: str, *records: dict[str, Any], before: str = "") -> None:
        (self.tmp / "answer").write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
        script = self.tmp / cli
        script.write_text(f"#!/bin/sh\n{before}\ncat '{self.tmp}/answer'\n", encoding="utf-8")
        script.chmod(0o755)

    def test_each_cli_answers(self) -> None:
        self.fake("claude", CLAUDE_REPORT, CLAUDE_RESULT, before='[ "$2$DASTEAM_AS$DASTEAM_STOP_HOOK" = /usageoff ] || exit 1')
        self.assertEqual(len(read_limits("claude", self.tmp) or []), 3)
        self.fake("agy", AGY_ANSWER)
        self.assertEqual(len(read_limits("agy", self.tmp) or []), 2)
        # Without a shared server, a short-lived one; it reads the three requests first.
        self.fake("codex", {"id": 1, "result": {}}, {"method": "note"}, {"id": 2, "result": CODEX_RESULT},
                  before='read a; read b; read c; case "$1$c" in app-server*account/rateLimits/read*) ;; *) exit 1;; esac')
        self.assertEqual(len(read_limits("codex", self.tmp) or []), 2)

    def test_not_known_without_the_cli_on_failure_and_for_other_clis(self) -> None:
        for cli in ("claude", "codex", "agy", "grok"):
            self.assertIsNone(read_limits(cli, self.tmp))
        for cli in ("claude", "codex", "agy"):
            self.fake(cli, CLAUDE_REPORT, before="echo 'not json'; exit 1")
            self.assertIsNone(read_limits(cli, self.tmp))

    def test_failure_reasons_drop_stderr_and_report_exit_timeout_and_parse(self) -> None:
        self.fake("claude", before="echo 'secret@example.com token=xyz' >&2; exit 7")
        found, err = read_limits_detail("claude", self.tmp)
        self.assertEqual((found, err), (None, "exit 7"))
        self.fake("claude", before="echo 'not json at all'")
        self.assertEqual(read_limits_detail("claude", self.tmp), (None, "parse error (no JSON records)"))
        self.fake("claude", CLAUDE_RESULT)
        self.assertEqual(read_limits_detail("claude", self.tmp), (None, "parse error (no usage_report limits)"))
        self.fake("claude", before="sleep 60")
        self.assertEqual(read_limits_detail("claude", self.tmp, timeout_s=1.0), (None, "timeout after 1 s"))
        self.assertEqual(parse_reply_detail(json.dumps({"limits": None, "error": "timeout after 20 s"}).encode()),
                         (None, "timeout after 20 s"))
        self.assertEqual(parse_reply_detail(b"not json"), (None, "parse error (invalid reply)"))

    def test_a_model_turn_is_told(self) -> None:
        self.fake("claude", CLAUDE_REPORT, {**CLAUDE_RESULT, "num_turns": 1})
        with self.assertRaises(SpentTokens):
            read_limits("claude", self.tmp)
        self.fake("agy", {**AGY_ANSWER, "usage": {"output_tokens": 7}})
        with self.assertRaises(SpentTokens):
            read_limits("agy", self.tmp)

    def test_a_timeout_kills_the_process_group(self) -> None:
        for cli in ("claude", "codex", "agy"):
            with self.subTest(cli=cli):
                pid_file = self.tmp / f"{cli}.pid"
                self.fake(cli, before=f"sleep 60 & echo $! > '{pid_file}'; wait")
                began = time.monotonic()
                self.assertIsNone(read_limits(cli, self.tmp, timeout_s=1.0))
                self.assertLess(time.monotonic() - began, 20.0)
                child, state = int(pid_file.read_text(encoding="utf-8")), "?"
                for _ in range(100):  # an orphan's end is its new parent's to collect
                    state = subprocess.run(["ps", "-o", "stat=", "-p", str(child)], capture_output=True, text=True).stdout.strip()
                    if not state or state.startswith("Z"):
                        break
                    time.sleep(0.05)
                self.assertTrue(not state or state.startswith("Z"), state)


class StoreCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name) / "dasteam"
        self.home.mkdir()
        (self.home / "config.toml").write_text('timezone = "UTC"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.monitor["disk_alert_gib"] = 0
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("t")
        self.store.create_managed_team(host="h1", topic="t", socket="dasteam", bridge_token="tok")
        self.add("Ada", "claude")

    def add(self, name: str, cli: str, **more: Any) -> None:
        self.store.add_managed_member(topic="t", name=name, cli=cli, role="developer", cwd=str(self.home), **more)

    def report(self, *limits: dict[str, Any], cli: str = "claude", read_at: float | None = None) -> None:
        self.store.report_service(name=f"limits:h1:{cli}", fresh_s=1e6, data={
            "host": "h1", "cli": cli, "limits": list(limits), "read_at": time.time() if read_at is None else read_at})


class TestPoller(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        self.asked: list[str] = []
        self.answer: Any = [row("week", 50.0)]
        self.now = time.time()
        clock = mock.patch("dasteam.managed.limits.now_ts", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.poller = LimitPoller(self.store, "h1", self.home, read=self.read)

    def read(self, cli: str, cwd: Path) -> Any:
        self.asked.append(cli)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    def poll(self, after: float = 0.0) -> list[str]:
        self.now += after
        self.asked.clear()
        self.poller.poll_once()
        return list(self.asked)

    def test_asks_each_cli_of_this_hosts_members_every_five_minutes(self) -> None:
        self.add("Bea", "claude")
        self.add("Cid", "codex", host="elsewhere")
        self.add("Dee", "agy", proxy="prod")
        self.add("Eve", "grok")
        self.assertEqual([self.poll(), self.poll(30), self.poll(269), self.poll(1)], [["claude"], [], [], ["claude"]])
        self.assertEqual(LimitPoller(self.store, "h2", self.home, read=self.read).poll_once(), None)
        self.assertEqual(self.asked, ["claude"])
        self.assertEqual(account_limits(self.store, self.now), {("h1", "claude"): [row("week", 50.0)]})
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            self.answer = None  # not known: the last reading stays while it is recent
            self.poll(300)
            self.assertEqual(err.getvalue().count("\n"), 1)
            self.assertIn("claude on h1 limits read failed", err.getvalue())
        self.assertEqual(account_limits(self.store, self.now), {("h1", "claude"): [row("week", 50.0)]})
        self.assertEqual(account_limits(self.store, self.now + 3600), {})
        self.assertEqual(len(self.store.current_services(prefix="limits:")), 1)

    def test_logs_once_per_failure_and_once_on_recovery(self) -> None:
        detail_answer: tuple[Any, str | None] = (None, "timeout after 20 s")
        poller = LimitPoller(self.store, "h1", self.home, read_detail=lambda cli, cwd: detail_answer)
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            poller.poll_once()
            self.now += 300
            poller.poll_once()  # same outage: no second line
            self.now += 300
            detail_answer = ([row("week", 42.0)], None)
            poller.poll_once()  # recovery: one line
            self.now += 300
            poller.poll_once()  # stays healthy: quiet
            self.now += 300
            detail_answer = (None, "exit 1")
            poller.poll_once()  # new outage: one line
        lines = err.getvalue().splitlines()
        self.assertEqual(lines, [
            "dasteam managed serve: claude on h1 limits read failed: timeout after 20 s",
            "dasteam managed serve: claude on h1 limits read recovered",
            "dasteam managed serve: claude on h1 limits read failed: exit 1",
        ])

    def test_a_failed_read_is_asked_again_before_the_interval(self) -> None:
        asked: list[float] = []

        def detail(cli: str, cwd: Path) -> tuple[Any, str | None]:
            asked.append(self.now)
            return None, "timeout after 120 s"

        poller = LimitPoller(self.store, "h1", self.home, read_detail=detail)
        with mock.patch("sys.stderr", new_callable=io.StringIO):
            poller.poll_once()
            first = len(asked)
            self.now += 59
            poller.poll_once()
            self.assertEqual(len(asked), first)
            self.now += 2
            poller.poll_once()
        self.assertEqual(len(asked), 2 * first)

    def test_asks_at_once_when_a_member_goes_down_at_a_usage_limit(self) -> None:
        self.store.join_session(session_id="a", agent="Ada", topics=["t"], role="developer", cli="claude", status="x")
        self.assertEqual([self.poll(), self.poll(30)], [["claude"], []])
        self.store.set_session_down(session_id="a", cause="login", until=None, at=None)
        self.assertEqual(self.poll(30), [])
        self.store.set_session_down(session_id="a", cause="usage limit", until=RESET, at=None)
        self.assertEqual([self.poll(30), self.poll(30)], [["claude"], []])

    def test_a_cli_that_spends_tokens_is_not_asked_again(self) -> None:
        self.answer = SpentTokens()
        with mock.patch("sys.stderr"):
            self.assertEqual([self.poll(), self.poll(300)], [["claude"], []])
        self.assertEqual(self.store.current_services(prefix="limits:"), [])

    def test_stops(self) -> None:
        stop = threading.Event()
        stop.set()
        self.poller.poll_once(stop=stop)
        self.assertEqual(self.asked, [])


class TestAccount(unittest.TestCase):
    def test_a_member_uses_the_account_of_the_host_it_runs_on(self) -> None:
        member = {"cli": "claude"}
        self.assertEqual([account_of("h1", member), account_of("h1", {**member, "host": "box"}),
                          account_of("h1", {**member, "host": "box", "proxy": "prod"}),
                          account_of("h1", {**member, "proxy": "prod"}), account_of("h1", {"cli": "grok"})],
                         [("h1", "claude"), ("box", "claude"), None, None, None])


class FakeAccounts:
    """`Accounts` as the poller uses it."""

    enabled = True

    def __init__(self, rows: list[dict[str, Any]], default: dict[str, str] | None = None) -> None:
        self.rows, self.default = rows, default or {}

    def state(self) -> dict[str, Any]:
        return {"accounts": [dict(r) for r in self.rows], "default": self.default}

    def reading_env(self, account: str) -> dict[str, str]:
        return {"CLAUDE_CONFIG_DIR": f"/accounts/{account}"}


def held_account(account: str, who: str | None = "aa", signed_in: bool = True) -> dict[str, Any]:
    return {"account": account, "who": who, "signed_in": signed_in}


class TestAccounts(StoreCase):
    """Readings per provider account (docs/accounts.md)."""

    def setUp(self) -> None:
        super().setUp()
        self.now = time.time()
        clock = mock.patch("dasteam.managed.limits.now_ts", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.read: list[str] = []
        self.answers: dict[str, Any] = {}

    def poller(self, host: str, accounts: FakeAccounts | None, **more: Any) -> LimitPoller:
        def detail(cli: str, cwd: Path, env: dict[str, str] | None = None) -> tuple[Any, str | None]:
            name = env["CLAUDE_CONFIG_DIR"].removeprefix("/accounts/") if env else cli
            self.read.append(f"{host}:{name}")
            answer = self.answers.get(name, [row("week", 50.0)])
            if isinstance(answer, Exception):
                raise answer
            return (None, answer) if isinstance(answer, str) else (answer, None)

        return LimitPoller(self.store, host, self.home, read_detail=detail, accounts=accounts, **more)  # type: ignore[arg-type]

    def polled(self, *pollers: LimitPoller) -> list[str]:
        self.read.clear()
        with mock.patch("sys.stderr", new_callable=io.StringIO):
            for p in pollers:
                p.poll_once()
        return list(self.read)

    def test_one_reading_serves_every_host_with_the_same_login(self) -> None:
        self.add("Bea", "claude", account="claude/work")
        one = self.poller("h1", FakeAccounts([held_account("claude/work"), held_account("claude/idle", "bb"),
                                              held_account("claude/out", None, signed_in=False)]))
        two = self.poller("h2", FakeAccounts([held_account("claude/work")]))
        # Ada has no account: the login of h1. An account no member uses is read too, a signed-out one is not.
        self.assertEqual(self.polled(one, two), ["h1:claude/work", "h1:claude/idle", "h1:claude"])
        self.now += 300
        self.assertEqual(self.polled(two, one)[0], "h2:claude/work")
        self.assertNotIn("h1:claude/work", self.read)
        self.assertEqual(account_limits(self.store, self.now), {
            ("h1", "claude"): [row("week", 50.0)], ("=aa", "claude/work"): [row("week", 50.0)],
            ("=bb", "claude/idle"): [row("week", 50.0)]})
        members = {m["name"]: account_of("h1", m, holders(self.store)) for m in self.store.list_managed_members(topic="t")}
        self.assertEqual(members, {"Ada": ("h1", "claude"), "Bea": ("=aa", "claude/work")})

    def test_one_label_that_is_two_accounts_has_two_readings(self) -> None:
        self.answers["claude/work"] = [row("week", 10.0)]
        self.polled(self.poller("h1", FakeAccounts([held_account("claude/work", "aa")])))
        self.answers["claude/work"] = [row("week", 95.0)]
        self.polled(self.poller("h2", FakeAccounts([held_account("claude/work", "bb")])))
        limits = account_limits(self.store, self.now)
        self.assertEqual([limits["=aa", "claude/work"][0]["used_percent"], limits["=bb", "claude/work"][0]["used_percent"]], [10.0, 95.0])
        self.assertEqual([(r["hosts"][0]["host"], r["clash"]) for r in account_table(self.store, self.now, [])],
                         [("h1", ["h2"]), ("h2", ["h1"])])

    def test_a_login_that_does_not_tell_whose_it_is_has_a_reading_per_host(self) -> None:
        pollers = [self.poller(h, FakeAccounts([held_account("claude/work", None)])) for h in ("h1", "h2")]
        self.assertEqual(self.polled(*pollers), ["h1:claude", "h1:claude/work", "h2:claude/work"])
        self.assertLessEqual({("h1", "claude/work"), ("h2", "claude/work")}, set(account_limits(self.store, self.now)))
        self.assertEqual([r["clash"] for r in account_table(self.store, self.now, [])], [[], []])

    def test_members_without_an_account_count_on_their_hosts_default(self) -> None:
        self.assertEqual(self.polled(self.poller("h1", FakeAccounts([held_account("claude/work")], {"claude": "claude/work"}))),
                         ["h1:claude/work"])
        self.assertEqual(account_of("h1", {"cli": "claude"}, holders(self.store)), ("=aa", "claude/work"))
        self.assertEqual(account_of("h2", {"cli": "claude"}, holders(self.store)), ("h2", "claude"))

    def test_an_execution_host_is_asked_for_the_members_account(self) -> None:
        self.add("Bea", "claude", host="box", account="claude/far")
        asked: list[tuple[str, ...]] = []

        def ask(*args: str) -> tuple[Any, None]:
            asked.append(args)
            return [row("week", 70.0)], None

        self.polled(self.poller("h1", None, ask_detail=ask))
        self.assertEqual(asked, [("t", "box", "claude", "claude/far")])
        self.assertEqual(account_limits(self.store, self.now)["box", "claude/far"], [row("week", 70.0)])

    def test_only_codes_are_published_for_a_failure(self) -> None:
        fake = FakeAccounts([held_account("claude/work"), held_account("claude/out", None, signed_in=False)])
        poller = self.poller("h1", fake)
        self.answers["claude/work"] = "exit 1: somebody@example.invalid"
        self.polled(poller)
        errors = {r["account"]: r["error"] for r in holders(self.store)["h1"]["accounts"]}
        self.assertEqual(errors, {"claude/work": "unreadable", "claude/out": "not_signed_in"})
        self.assertNotIn("somebody", json.dumps(self.store.current_services(prefix="acc")))
        self.answers["claude/work"] = [row("week", 1.0)]
        self.now += 60
        self.polled(poller)
        self.assertIsNone(holders(self.store)["h1"]["accounts"][0]["error"])
        self.now += 300
        self.answers["claude/work"] = SpentTokens()
        self.polled(poller)
        self.assertEqual(holders(self.store)["h1"]["accounts"][0]["error"], "no_report")
        codes = [_error_code(r) for r in ("not signed in", "timeout after 20 s", "ssh exit 255", "cannot run ssh: x", "exit 1")]
        self.assertEqual(codes, ["not_signed_in", "timeout", "unreachable", "unreachable", "unreadable"])
        self.assertLessEqual(set(codes), set(ERROR_CODES))

    def test_a_host_publishes_nothing_without_accounts_and_withdraws_what_it_had(self) -> None:
        self.polled(self.poller("h1", None))
        self.assertEqual(holders(self.store), {})
        self.polled(self.poller("h1", FakeAccounts([held_account("claude/work")])))
        self.assertEqual(len(holders(self.store)["h1"]["accounts"]), 1)
        self.polled(self.poller("h1", FakeAccounts([])))
        self.assertEqual(account_table(self.store, self.now, []), [])

    def test_the_cards_rows(self) -> None:
        self.add("Bea", "claude", account="claude/work")
        self.polled(self.poller("h1", FakeAccounts([held_account("claude/work"), held_account("claude/again")],
                                                   {"claude": "claude/work"})),
                    self.poller("h2", FakeAccounts([held_account("claude/work", None, signed_in=False)])))
        dash = Dashboard(self.store, self.cfg)
        teams = dash.managed_teams()
        again, work = dash.accounts(teams)
        self.assertEqual([again["same_as"], work["same_as"], work["clash"]], [["claude/work"], ["claude/again"], []])
        self.assertEqual([(h["host"], h["signed_in"], h["default"]) for h in work["hosts"]], [("h1", True, True), ("h2", False, False)])
        self.assertEqual([m["name"] for m in work["members"]], ["Ada", "Bea"])  # Ada by the default
        self.assertEqual(work["limits"], [{**row("week", 50.0), "resets": "Tue Jan 1 09:00"}])
        self.assertNotIn("who", json.dumps([again, work]))
        self.assertEqual({m["name"]: m["account"] for m in teams[0]["members"]}, {"Ada": "claude/work", "Bea": "claude/work"})

    def test_the_alert_names_the_members_and_the_accounts_with_room(self) -> None:
        self.add("Bea", "claude", account="claude/work")
        fake = FakeAccounts([held_account("claude/work"), held_account("claude/spare", "bb"), held_account("claude/full", "cc")])
        self.answers.update({"claude/work": [row("week", 92.0)], "claude/spare": [row("week", 12.0)], "claude/full": [row("week", 99.0)]})
        self.polled(self.poller("h1", fake))
        TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9).check_once()
        self.assertEqual([a["detail"] for a in self.store.list_alerts(open_only=True) if a["kind"] == LIMIT_ALERT_KIND],
                         ["claude/work: week 92%, resets Tue Jan 1 09:00; used by Bea; room on claude/spare (week 12%)"])

    def test_names(self) -> None:
        self.assertEqual([account_name(k) for k in (("h1", "claude"), ("h1", "agy"), ("=aa", "claude/work"), ("h1", "claude/work"))],
                         ["Claude on h1", "agy on h1", "claude/work", "claude/work on h1"])


class TestCommand(unittest.TestCase):
    """`dasteam managed limits`, what another host's bridge runs here."""

    def test_prints_one_line_and_opens_no_store(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for answer, said in ((([row("week", 5.0)], None), {"limits": [row("week", 5.0)]}),
                             ((None, None), {"limits": None}),
                             ((None, "timeout after 20 s"), {"limits": None, "error": "timeout after 20 s"}),
                             (SpentTokens(), {"spent": True})):
            with self.subTest(said=said), mock.patch("sys.stdout", new_callable=io.StringIO) as out, \
                    mock.patch("dasteam.cli.open_store", side_effect=AssertionError("store opened")), \
                    mock.patch("dasteam.adapters.limits.read_limits_detail", side_effect=[answer]) as read:
                self.assertEqual(run_cli(["--home", tmp.name, "managed", "limits", "--cli", "codex"]), 0)
                self.assertEqual(out.getvalue(), json.dumps(said) + "\n")
                self.assertEqual(read.call_args.args, ("codex", load_config(home=tmp.name, allow_unsafe_fs=True).home))


class TestRemote(StoreCase):
    """The ssh ask, with a fake ssh runner."""

    def setUp(self) -> None:
        super().setUp()
        self.cfg.managed["ssh_hosts"] = ["box"]
        self.add("Bea", "claude", host="box")
        self.ssh: list[tuple[list[str], float, int]] = []
        self.reply: tuple[int | None, bytes] = (0, json.dumps({"limits": [row("week", 60.0)]}).encode())
        self.now = time.time()
        clock = mock.patch("dasteam.managed.limits.now_ts", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        run = mock.patch.object(Managed, "run_bounded", side_effect=self.run_ssh)
        run.start()
        self.addCleanup(run.stop)
        self.poller = LimitPoller(self.store, "h1", self.home, read=lambda cli, cwd: [row("week", 10.0)],
                                  ask=Managed(self.store, self.cfg, host="h1").remote_limits)

    def run_ssh(self, argv: list[str], timeout_s: float, cap: int) -> tuple[int | None, bytes, str]:
        self.ssh.append((argv, timeout_s, cap))
        return (*self.reply, "")

    def poll(self, after: float = 0.0) -> int:
        self.now += after
        self.ssh.clear()
        self.poller.poll_once()
        return len(self.ssh)

    def stored(self) -> dict[tuple[str, str], list[dict[str, Any]]]:
        return account_limits(self.store, self.now)

    def test_stores_under_the_execution_hosts_key(self) -> None:
        self.assertEqual(self.poll(), 1)
        argv, timeout_s, cap = self.ssh[0]
        self.assertEqual((argv[0], argv[-2], shlex.split(argv[-1]), timeout_s, cap),
                         ("ssh", "box", ["dasteam", "managed", "limits", "--cli", "claude"], 135.0, 1 << 20))
        self.assertTrue({"BatchMode=yes", "NumberOfPasswordPrompts=0", "ConnectTimeout=5"} <= set(argv))
        self.assertEqual(self.stored(), {("h1", "claude"): [row("week", 10.0)], ("box", "claude"): [row("week", 60.0)]})
        self.assertEqual([self.poll(30), self.poll(270)], [0, 1])  # its own reading does not hold it back

    def test_skips_a_reading_another_bridge_made_lately(self) -> None:
        self.store.report_service(name="limits:box:claude", fresh_s=1e6, data={
            "host": "box", "cli": "claude", "limits": [row("week", 1.0)], "read_at": self.now - 100})
        self.assertEqual([self.poll(), self.poll(150), self.poll(60)], [0, 0, 1])

    def test_refuses_a_host_outside_ssh_hosts(self) -> None:
        self.cfg.managed["ssh_hosts"] = ["other"]
        self.assertEqual(self.poll(), 0)
        self.assertEqual(list(self.stored()), [("h1", "claude")])

    def test_nothing_is_stored_without_an_answer_and_it_is_asked_again(self) -> None:
        for reply in ((None, b""), (255, b""), (0, b"motd"), (0, b'{"limits": null}')):
            with self.subTest(reply=reply):
                self.reply = reply
                self.assertEqual(self.poll(300), 1)
                self.assertNotIn(("box", "claude"), self.stored())

    def test_an_old_or_spending_host_is_said_once_and_not_asked_again(self) -> None:
        for reply, word in (((64, b""), "older dasteam"), ((0, b'{"spent": true}'), "model turn")):
            with self.subTest(reply=reply):
                self.setUpPoller()
                self.reply = reply
                with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
                    self.assertEqual([self.poll(300), self.poll(300)], [1, 0])
                self.assertEqual((err.getvalue().count("\n"), word in err.getvalue()), (1, True))

    def setUpPoller(self) -> None:
        self.poller = LimitPoller(self.store, "h1", self.home, read=lambda cli, cwd: [row("week", 10.0)],
                                  ask=self.poller.ask)

    def test_the_answer_is_another_machines_output(self) -> None:
        hostile = [{**row("w" * 99, 50.0, scope="\x1b[31mred\nline\ud800"), "account": "someone"},
                   row("week", 1.0, 1e300), {"window": "5h", "used_percent": 10 ** 400}, "x",
                   {"window": 3, "used_percent": 1}, *(row("d", 1.0) for _ in range(40))]
        self.reply = (0, json.dumps({"limits": hostile, "email": "someone"}).encode())
        self.poll()
        found = self.stored()["box", "claude"]
        self.assertEqual(found[:2], [row("w" * 40, 50.0, scope="red line"), row("week", 1.0, None)])
        self.assertEqual((len(found), {k for w in found for k in w}), (20, set(row("", 0))))
        for data in (b"[" * 100000, b"\xff", b"[1]", b'{"limits": "x"}', b'{"limits": []}'):
            self.assertIsNone(parse_reply(data))
        with self.assertRaises(NoLimitsCommand):
            self.reply = (2, b"")
            Managed(self.store, self.cfg, host="h1").remote_limits("t", "box", "claude")


class TestBounded(unittest.TestCase):
    def test_a_timeout_kills_the_process_group(self) -> None:
        began = time.monotonic()
        rc, out, _ = Managed.run_bounded(["sh", "-c", "sleep 60 & echo started; wait"], 1.0, 100)
        self.assertEqual((rc, out), (None, b"started\n"))  # the child holds the pipe: only the group ends it
        self.assertLess(time.monotonic() - began, 20.0)


class TestSnapshot(StoreCase):
    def test_a_managed_member_has_its_accounts_limits(self) -> None:
        self.add("Bea", "claude", host="elsewhere")
        self.report(row("week", 82.0), row("5h", 99.0, time.time() - 5))  # the second was reset meanwhile
        members = {m["name"]: m for m in Dashboard(self.store, self.cfg).managed_teams()[0]["members"]}
        self.assertEqual(members["Ada"]["limits"], [{**row("week", 82.0), "resets": "Tue Jan 1 09:00"}])
        self.assertFalse(members["Ada"]["limits_stale"])
        self.assertEqual(members["Bea"]["limits"], [])
        self.assertFalse(members["Bea"]["limits_stale"])
        self.assertIsNone(members["Bea"]["limits_age_s"])
        self.report(row("week", 82.0), read_at=time.time() - 3600)
        stale = Dashboard(self.store, self.cfg).managed_teams()[0]["members"][0]
        self.assertEqual(stale["limits"], [{**row("week", 82.0), "resets": "Tue Jan 1 09:00"}])
        self.assertTrue(stale["limits_stale"])
        self.assertGreaterEqual(stale["limits_age_s"], 3599)
        self.report(row("week", 82.0, time.time() - 5), read_at=time.time() - 3600)  # reset meanwhile
        self.assertEqual(Dashboard(self.store, self.cfg).managed_teams()[0]["members"][0]["limits"], [])

    def test_reset_text(self) -> None:
        self.assertEqual([reset_text(RESET, "UTC"), reset_text(None, "UTC")], ["Tue Jan 1 09:00", None])


class TestAlert(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        self.store.join_session(session_id="m", agent="Mars", topics=["t"], role="manager", status="managing")
        self.store.register_listener(listener_id="lm", agent="Mars", topics=["t"], session_id="m", pid=os.getpid())

    def check(self) -> list[str]:
        TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9).check_once()
        return [a["detail"] for a in self.store.list_alerts(open_only=True) if a["kind"] == LIMIT_ALERT_KIND]

    def mails(self) -> int:
        return sum(LIMIT_ALERT_KIND in str(m["subject"]) for m in self.store.recent_messages(topics=["t"], limit=50))

    def test_alerts_once_per_window_and_resolves(self) -> None:
        self.report(row("week", 89.9))
        self.assertEqual(self.check(), [])
        self.report(row("week", 91.0), row("5h", 20.0))
        said = ["Claude on h1: week 91%, resets Tue Jan 1 09:00"]
        self.assertEqual([self.check(), self.check()], [said, said])
        self.report(row("week", 93.0))
        self.assertEqual([self.check(), self.mails()], [said, 1])
        self.report(row("week", 93.0), read_at=time.time() - 7200)  # the host is offline: still so
        self.assertEqual([self.check(), self.mails()], [said, 1])
        self.report(row("week", 2.0))
        self.assertEqual(self.check(), [])
        self.report(row("week", 95.0))
        self.assertEqual([len(self.check()), self.mails()], [1, 2])
        self.report(row("week", 95.0, time.time() - 1))  # reset
        self.assertEqual([self.check(), self.mails()], [[], 2])

    def test_no_reminder(self) -> None:
        self.report(row("week", 91.0))
        self.check()
        with mock.patch("dasteam.daemon.monitor.now_ts", return_value=time.time() + 5 * 3600):
            self.check()
        self.assertEqual(self.mails(), 1)


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestFigure(unittest.TestCase):
    def test_a_row_of_the_accounts_card(self) -> None:
        script = """
const page = require("fs").readFileSync(process.argv[1], "utf8"), assert = require("assert");
const fn = name => page.match(new RegExp("^function " + name + "\\\\(.*?^}", "ms"))[0];
const text = x => x == null ? "" : Array.isArray(x) ? x.map(text).join("") : typeof x === "string" ? x : (x.attrs.text || "") + x.kids.map(text).join("");
const el = (tag, attrs, ...kids) => ({ tag, attrs, kids: kids.flat() }), nameToken = t => el("span", { text: t });
eval(page.match(/^const ACCOUNT_ERRORS = [^;]*;/m)[0].replace("const ", "globalThis.") + ["age", "limitClass", "limitName", "limitText", "limitTop", "limitFigure",
  "accountHost", "accountMembers", "accountRow"].map(fn).join("\\n") + "\\nglobalThis.row = accountRow;");
const a = { account: "claude/work", clash: ["h3"], same_as: ["claude/again"], limits: [{ window: "week", used_percent: 82 }], limits_age_s: 1, limits_stale: false,
  hosts: [{ host: "h1", signed_in: true, error: null, default: true }, { host: "h2", signed_in: false, error: null }, { host: "h4", signed_in: true, error: "timeout" },
    { host: "h5", signed_in: true, error: "<new code>" }],
  members: [{ topic: "t", name: "Ada" }, { topic: "u", name: "Cy" }, { topic: "t", name: "Bea" }] };
assert.deepEqual(row(a).kids.map(text), ["claude/workanother account on h3same account as claude/again", "82%",
  "h1 defaulth2 signed outh4 limits: no answer in timeh5 limits not readable", "t: Ada, Beau: Cy"]);
assert.deepEqual(row({ account: "codex/x", clash: [], same_as: [], limits: [], hosts: [], members: [] }).kids.map(text), ["codex/x", "not known", "not known", "nobody"]);
"""
        done = subprocess.run(["node", "-e", script, str(PAGE)], capture_output=True, text=True, timeout=30)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_figure_and_mark(self) -> None:
        script = """
const page = require("fs").readFileSync(process.argv[1], "utf8"), assert = require("assert");
const fn = name => page.match(new RegExp("^function " + name + "\\\\(.*?^}", "ms"))[0];
const el = (tag, attrs) => attrs;
eval(["age", "limitClass", "limitName", "limitText", "limitTop", "limitFigure", "limitMark"].map(fn).join("\\n") + "\\nglobalThis.F = { limitFigure, limitMark };");
const l = (window, used_percent, scope = null, resets = "Tue Jan 1 09:00") => ({ window, used_percent, scope, resets });
// One weekly: percentage only; resets and other windows live in the tooltip, one per line.
const f = F.limitFigure([l("5h", 10), l("week", 82.4)]);
assert.deepEqual([f.text, f.class], ["82%", "limit yellow"]);
assert.equal(f.title, "account limits:\\n5h 10 % · resets Tue Jan 1 09:00\\nweek 82 % · resets Tue Jan 1 09:00");
// Two weeklies (unscoped + scoped): unscoped percentage, then each scoped weekly as '<scope> N%'.
const two = F.limitFigure([l("5h", 10), l("week", 8.9), l("week", 5.2, "Fable", "Wed Jan 2 10:00")]);
assert.deepEqual([two.text, two.class], ["8% (Fable 5%)", "limit"]);
assert.equal(two.title, "account limits:\\n5h 10 % · resets Tue Jan 1 09:00\\nweek 8 % · resets Tue Jan 1 09:00\\nweek (Fable) 5 % · resets Wed Jan 2 10:00");
// A scoped weekly at amber colours the line without adding a duplicate '▲' marker.
const scopedAmber = F.limitFigure([l("week", 8), l("week", 85, "Fable")]);
assert.deepEqual([scopedAmber.text, scopedAmber.class], ["8% (Fable 85%)", "limit yellow"]);
// A stale reading (> 20m) is shown greyed with its age instead of hidden.
const st = F.limitFigure([l("5h", 10), l("week", 82.4)], 2340, true);
assert.deepEqual([st.text, st.class], ["82% (39m old)", "limit stale"]);
assert.ok(st.title.startsWith("account limits (stale, 39m old):\\n"));
assert.equal(F.limitMark([l("week", 82.4)], true).class, "limitmark stale");
// Only scoped weeklies (no unscoped week): top scoped first, remaining in parens; tooltip lists all.
const agy = F.limitFigure([l("5h", 29, "Gemini Models"), l("week", 27, "Gemini Models", "Sat Jan 2 09:00"), l("week", 3, "Other")]);
assert.deepEqual([agy.text, agy.class], ["Gemini Models 27% (Other 3%)", "limit"]);
assert.ok(agy.title.includes("\\n5h (Gemini Models) 29 % · resets Tue Jan 1 09:00\\n"));
// A shorter window near its limit (amber/red) still colours it, and is named with '▲'.
const amber5h = F.limitFigure([l("5h", 85), l("week", 27)]);
assert.deepEqual([amber5h.text, amber5h.class], ["27% · ▲ 5h 85%", "limit yellow"]);
const near = F.limitFigure([l("5h", 96), l("week", 27)]);
assert.deepEqual([near.text, near.class], ["27% · ▲ 5h 96%", "limit red"]);
assert.deepEqual([79.9, 80, 94.9, 95].map(p => F.limitFigure([l("5h", p, "Big", null)]).class), ["limit", "limit yellow", "limit yellow", "limit red"]);
// No week window at all: show the top window as '<window> N%' (with scope if present).
assert.equal(F.limitFigure([l("5h", 1, "Big", null)]).text, "5h (Big) 1%");
assert.equal(F.limitFigure([l("5h", 42)]).text, "5h 42%");
assert.deepEqual([F.limitFigure([]), F.limitFigure(undefined), F.limitMark([l("5h", 79)])], [null, null, null]);
assert.equal(F.limitMark([l("5h", 96)]).class, "limitmark red");
"""
        done = subprocess.run(["node", "-e", script, str(PAGE)], capture_output=True, text=True, timeout=30)
        self.assertEqual(done.returncode, 0, done.stderr)


if __name__ == "__main__":
    unittest.main()
