# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""What the managed members spend: each CLI's usage records in their real shape (synthetic values), the
bridge's collector, the list prices, the dashboard's rows, and the header's figure and hover card."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters.chat import Usage, get_chat_adapter
from dasteam.config import load_config
from dasteam.levels import LevelTable
from dasteam.managed import tokens
from dasteam.managed.tokens import TokenCollector, token_rows
from dasteam.prices import PRICES, PriceTable
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import active_model_counts, collect
from dasteam.platform.metrics import HostSampler

PAGE = Path(__file__).resolve().parents[1] / "src" / "dasteam" / "tui" / "web_page.html"
NOW = datetime(2026, 12, 27, 12, 0, 30, tzinfo=timezone.utc).timestamp()


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def claude(mid: str, ts: float, *, new: int = 2, cached: int = 0, w5: int = 0, w1h: int = 0, out: int = 0,
           model: str = "claude-opus-5-6", **usage: Any) -> dict[str, Any]:
    return {"type": "assistant", "timestamp": iso(ts), "effort": "high", "message": {"id": mid, "model": model, "usage": {
        "input_tokens": new, "cache_read_input_tokens": cached, "cache_creation_input_tokens": w5 + w1h,
        "cache_creation": {"ephemeral_5m_input_tokens": w5, "ephemeral_1h_input_tokens": w1h}, "output_tokens": out, **usage}}}


def codex(ts: float, total: int, *, new: int, cached: int, write: int = 0, out: int = 0) -> dict[str, Any]:
    whole = new + cached + write
    last = {"input_tokens": whole, "cached_input_tokens": cached, "cache_write_input_tokens": write, "output_tokens": out,
            "reasoning_output_tokens": out // 2, "total_tokens": whole + out}
    return {"type": "event_msg", "timestamp": iso(ts), "payload": {"type": "token_count", "info": {
        "last_token_usage": last, "total_token_usage": {"total_tokens": total}}}}


def feed(cli: str, *recs: dict[str, Any]) -> list[Usage]:
    adapter = get_chat_adapter(cli)
    assert adapter is not None
    reader = adapter.make_usage("start-model", None)
    for r in recs:  # what the collector would skip must be what `feed` ignores
        if not any(m in json.dumps(r).encode() for m in reader.marks):
            assert adapter.make_usage(None, None).feed(r) is None
    return [u for r in recs if (u := reader.feed(r))]


class TestUsageReaders(unittest.TestCase):
    def test_claude_counts_a_reply_once(self) -> None:
        got = feed("claude", claude("a", NOW, new=2, cached=100, w5=7, w1h=30, out=9), claude("a", NOW, new=2, cached=100, w5=7, w1h=30, out=9),
                   claude("s", NOW, model="<synthetic>"), {"type": "user", "timestamp": iso(NOW), "message": {"usage": {"input_tokens": 5}}},
                   claude("b", NOW, new=1, speed="fast"))
        self.assertEqual(got, [Usage(NOW, "claude-opus-5-6", "high", 2, 100, 7, 30, 9), Usage(NOW, "claude-opus-5-6-fast", "high", 1, 0, 0, 0, 0)])

    def test_claude_writes_without_a_split_are_short(self) -> None:
        rec = claude("a", NOW, w5=40)
        del rec["message"]["usage"]["cache_creation"]
        self.assertEqual((feed("claude", rec)[0].written, feed("claude", rec)[0].written_1h), (40, 0))

    def test_codex_input_includes_the_cache_and_output_the_reasoning(self) -> None:
        turn = {"type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "high"}}
        limits_only = {"type": "event_msg", "timestamp": iso(NOW), "payload": {"type": "token_count", "info": None}}
        one = codex(NOW, 115, new=20, cached=80, write=5, out=10)
        got = feed("codex", codex(NOW, 1, new=1, cached=0), turn, limits_only, one, one)
        self.assertEqual(got, [Usage(NOW, "start-model", None, 1, 0, 0, 0, 0), Usage(NOW, "gpt-6.2-sol", "high", 20, 80, 5, 0, 10)])

    def test_agy_compaction_counts_for_the_last_model(self) -> None:
        reply = {"type": "PLANNER_RESPONSE", "created_at": iso(NOW), "model": "gemini-4-neon-high", "input_tokens": 5, "cache_read_tokens": 6, "output_tokens": 7}
        checkpoint = {"type": "CHECKPOINT", "created_at": iso(NOW), "input_tokens": 1, "cache_read_tokens": 2, "output_tokens": 3}
        self.assertEqual(feed("agy", reply, checkpoint), [Usage(NOW, "gemini-4-neon-high", None, 5, 6, 0, 0, 7), Usage(NOW, "gemini-4-neon-high", None, 1, 2, 0, 0, 3)])


class TestPrices(unittest.TestCase):
    def test_only_a_known_model_has_a_price(self) -> None:
        t = PriceTable()
        for name in ("claude-opus-5-6", "claude-opus-5-6-20261201", "Claude-Opus-5-6 (High)"):
            self.assertIs(t.price_of(name), PRICES["claude-opus-5-6"], name)
        self.assertIs(t.price_of("Gemini 4 Neon (Medium)"), PRICES["gemini-4-neon"])
        for name in (None, "", "claude-opus-5-9", "gpt-6-sol-mini", "kimi-k3"):
            self.assertIsNone(t.price_of(name), name)

    def test_dollars(self) -> None:
        million = [1_000_000] * 5
        self.assertAlmostEqual(PRICES["claude-opus-5-6"].dollars(million), 4 + 0.20 + 5 + 8 + 20)
        self.assertAlmostEqual(PRICES["gpt-6.2-sol"].dollars(million, long=True), 4 + 0.20 + 5 + 5 + 15)
        t = PriceTable()
        self.assertEqual([t.is_long("claude-haiku-5-5", n) for n in (100_000, 100_001)], [False, True])
        self.assertFalse(t.is_long("claude-opus-5-6", 900_000))

    def test_the_config_wins_and_is_complete(self) -> None:
        t = PriceTable.from_config({"opus": {"input": 1, "cached": 0.1, "output": 2}, "opus-5-6": {"input": 3, "cached": 0, "cache_write": 9, "output": 4}})
        self.assertAlmostEqual(t.price_of("claude-opus-5-6").dollars([1_000_000] * 5), 3 + 0 + 9 + 9 + 4)
        self.assertEqual(t.price_of("claude-opus-9").write, 1)
        for bad in ({"m": {"input": 1}}, {"m": {"input": 1, "cached": 1, "output": "2"}}, {"m": {"input": 1, "cached": 1, "output": 1, "x": 1}},
                    {"m": {"input": -1, "cached": 1, "output": 1}}, {"m": 3}, [1]):
            with self.assertRaises(ValueError, msg=str(bad)):
                PriceTable.from_config(bad)


class TestCollector(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        env = mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(self.root / "claude")})
        env.start()
        self.addCleanup(env.stop)
        self.store = LocalStore(load_config(home=self.root / "home"))
        self.addCleanup(self.store.close)
        self.files = self.root / "claude" / "projects" / "p"
        self.sessions = {"Ann": {"session_id": "s1"}, "Bob": {"session_id": "s2"}}
        members = [{"name": "Ann", "cli": "claude"}, {"name": "Bob", "cli": "claude", "host": "far"}, {"name": "Cy", "cli": "grok"}]
        for name, value in (("list_managed_teams", lambda: [{"host": "h", "topic": "t"}, {"host": "other", "topic": "u"}]),
                            ("list_managed_members", lambda topic: members), ("get_session", lambda agent: self.sessions.get(agent))):
            p = mock.patch.object(self.store, name, side_effect=value)
            p.start()
            self.addCleanup(p.stop)
        self.collector = TokenCollector(self.store, "h", "UTC", PriceTable())

    def append(self, name: str, *recs: dict[str, Any], end: str = "\n") -> Path:
        path = self.files / name
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write("\n".join(json.dumps(r) for r in recs) + end)
        os.utime(path, (NOW, NOW))
        return path

    def rows(self, now: float = NOW) -> list[dict[str, Any]]:
        self.collector.poll_once(now)
        return token_rows(self.store, LevelTable.from_config(None), PriceTable())

    def test_hour_and_today_with_sub_agents(self) -> None:
        self.append("s1.jsonl", claude("old", NOW - 13 * 3600, out=1000), claude("am", NOW - 7200, out=100), claude("a", NOW - 60, cached=5, w5=1, w1h=2, out=10))
        self.append("s1/subagents/agent-x.jsonl", claude("x", NOW - 60, out=1_000_000, model="claude-sonnet-5-6"))
        self.append("s2.jsonl", claude("far", NOW, out=7))
        got = {r["model"]: r for r in self.rows()}
        self.assertEqual({r["member"] for r in got.values()}, {"Ann"})
        self.assertEqual((got["claude-opus-5-6"]["hour"], got["claude-opus-5-6"]["today"]), ([2, 5, 3, 10], [4, 5, 3, 110]))
        self.assertEqual([got[m]["level"] for m in ("claude-opus-5-6", "claude-sonnet-5-6")], [6, 4])
        self.assertAlmostEqual(got["claude-sonnet-5-6"]["hour_usd"], 10.0, places=4)
        self.assertEqual(token_rows(self.store, LevelTable.from_config(None), PriceTable(), {"u"}), [])

    def test_reads_only_what_was_appended(self) -> None:
        path = self.append("s1.jsonl", claude("a", NOW, out=1))
        self.assertEqual(self.rows()[0]["hour"][3], 1)
        self.append("s1.jsonl", claude("b", NOW, out=2), end="")  # half written
        self.assertEqual(self.rows()[0]["hour"][3], 1)
        with path.open("a") as f:
            f.write("\nnot json \"usage\"\n")
        self.assertEqual(self.rows()[0]["hour"][3], 3)
        path.write_text(json.dumps(claude("c", NOW, out=5)) + "\n")  # another file in its place
        self.rows()
        self.assertEqual(self.rows()[0]["hour"][3], 5)

    def test_first_read_is_bounded(self) -> None:
        self.append("s1.jsonl", claude("a", NOW, out=1), claude("b", NOW, out=2))
        with mock.patch.object(tokens, "FIRST_READ_BYTES", len(json.dumps(claude("b", NOW, out=2))) + 20):
            self.assertEqual(self.rows()[0]["hour"][3], 2)

    def test_a_left_session_counts_until_it_ages_out(self) -> None:
        self.append("s1.jsonl", claude("a", NOW, out=1))
        self.rows()
        self.sessions["Ann"] = {"session_id": "s3"}
        self.append("s3.jsonl", claude("b", NOW, out=2))
        self.assertEqual(self.rows()[0]["hour"][3], 3)
        self.assertEqual(self.rows(NOW + 26 * 3600), [])
        self.assertEqual([p.name for p in self.collector._files], ["s3.jsonl"])

    def test_an_unknown_model_is_not_priced_and_a_long_prompt_costs_more(self) -> None:
        self.append("s1.jsonl", claude("a", NOW, out=1, model="kimi-k9"), claude("b", NOW, new=0, cached=1, out=1_000_000, model="claude-haiku-5-5"),
                    claude("c", NOW, new=0, cached=200_000, out=1_000_000, model="claude-haiku-5-5"))
        got = {r["model"]: r for r in self.rows()}
        self.assertIsNone(got["kimi-k9"]["hour_usd"])
        self.assertAlmostEqual(got["claude-haiku-5-5"]["hour_usd"], 0.50 + 2.50 + 0.01, places=5)

    def test_nothing_but_numbers_and_names_is_published(self) -> None:
        self.append("s1.jsonl", {**claude("a", NOW, out=1), "secret": "TEXT"})
        self.rows()
        row = self.store.current_services(prefix="tokens:")[0]
        self.assertNotIn("TEXT", json.dumps(row))
        self.assertEqual(set(row["rows"][0]), {"topic", "member", "model", "effort", "long", "hour", "today"})


class TestActiveModelCounts(unittest.TestCase):
    def test_counts_live_members_and_subagents_total_and_per_team(self) -> None:
        roster = [
            # Active main members
            {"agent": "Ann", "parent": None, "state": "listening", "model": "claude-opus-5-5-high", "topics": ["alpha"]},
            {"agent": "Bob", "parent": None, "state": "alive", "model": "claude-opus-5-5", "topics": ["alpha", "beta"]},
            {"agent": "Cy", "parent": None, "state": "listening", "model": "Gemini 4 Neon (Medium)", "topics": ["beta"]},
            # Active sub-agent
            {"agent": "Ann.sub", "parent": "ann", "state": "alive", "model": "claude-opus-5-5-low", "topics": ["alpha"]},
            # Active member with missing / unknown model
            {"agent": "Dee", "parent": None, "state": "listening", "model": None, "topics": ["beta"]},
            {"agent": "Eli", "parent": None, "state": "alive", "model": "?", "topics": ["alpha"]},
            # Excluded: silent, done, retired
            {"agent": "Fay", "parent": None, "state": "silent", "model": "claude-opus-5-5", "topics": ["alpha"]},
            {"agent": "Gil", "parent": None, "state": "done", "model": "claude-opus-5-5", "topics": ["alpha"]},
            {"agent": "Hal", "parent": None, "state": "retired", "model": "gemini-4-neon", "topics": ["beta"]},
        ]
        got = active_model_counts(roster)
        # Bob belongs to both alpha and beta, so counted once in total, once in each team.
        self.assertEqual(got, {
            "total": [
                {"model": "claude-opus-5-5", "count": 3},
                {"model": "unknown", "count": 2},
                {"model": "gemini-4-neon", "count": 1},
            ],
            "by_team": {
                "alpha": [
                    {"model": "claude-opus-5-5", "count": 3},
                    {"model": "unknown", "count": 1},
                ],
                "beta": [
                    {"model": "claude-opus-5-5", "count": 1},
                    {"model": "gemini-4-neon", "count": 1},
                    {"model": "unknown", "count": 1},
                ],
            },
        })
        # Plain JSON-serializable.
        self.assertEqual(json.loads(json.dumps(got)), got)

    def test_topic_scope_filters_total_and_by_team(self) -> None:
        roster = [
            {"agent": "Ann", "parent": None, "state": "listening", "model": "claude-opus-5-6-20261201-high", "topics": ["alpha"]},
            {"agent": "Bob", "parent": None, "state": "listening", "model": "gemini-4-neon-xhigh", "topics": ["beta"]},
            {"agent": "Cy", "parent": None, "state": "alive", "model": "gpt-6.2-sol", "topics": ["ALPHA", "beta"]},
        ]
        got = active_model_counts(roster, topics={"alpha"})
        self.assertEqual(got, {
            "total": [
                {"model": "claude-opus-5-6", "count": 1},
                {"model": "gpt-6.2-sol", "count": 1},
            ],
            "by_team": {
                "alpha": [
                    {"model": "claude-opus-5-6", "count": 1},
                    {"model": "gpt-6.2-sol", "count": 1},
                ],
            },
        })

    def test_snapshot_collect_includes_active_models(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = load_config(home=Path(tmp) / "home")
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            store.create_topic("alpha")
            store.create_topic("beta")
            store.join_session(session_id="s1", agent="Ann", topics=["alpha"], model="claude-opus-5-5-high")
            store.join_session(session_id="s2", agent="Ann.sub", topics=["alpha"], model="claude-opus-5-5")
            store.join_session(session_id="s3", agent="Bob", topics=["beta"], model="Gemini 4 Neon (Medium)")
            store.join_session(session_id="s4", agent="Cy", topics=["beta"], model="gpt-6.2-sol")
            store.leave_session(agent="Cy")
            snap = collect(store, cfg, HostSampler())
            self.assertEqual(snap["active_models"], {
                "total": [
                    {"model": "claude-opus-5-5", "count": 2},
                    {"model": "gemini-4-neon", "count": 1},
                ],
                "by_team": {
                    "alpha": [{"model": "claude-opus-5-5", "count": 2}],
                    "beta": [{"model": "gemini-4-neon", "count": 1}],
                },
            })

    def test_allowance_counts_and_zero_rows(self) -> None:
        roster = [
            {"agent": "Ann", "agent_key": "ann", "parent": None, "state": "listening",
             "model": "claude-opus-5-5-high", "topics": ["alpha"],
             "offers": {"opus": 2, "sonnet": 3, "gemini": 1}},
            {"agent": "Ann.a", "agent_key": "ann.a", "parent": "ann", "state": "alive",
             "model": "claude-opus-5-5", "topics": ["alpha"]},
            {"agent": "Ann.b", "agent_key": "ann.b", "parent": "ann", "state": "listening",
             "model": "claude-sonnet-5-5", "topics": ["alpha"]},
            {"agent": "Bob", "agent_key": "bob", "parent": None, "state": "listening",
             "model": "claude-opus-5-5", "topics": ["alpha", "beta"],
             "offers": {"opus": 1, "opus-5-5": 2}},
            {"agent": "Bob.c", "agent_key": "bob.c", "parent": "bob", "state": "alive",
             "model": "claude-opus-5-5-high", "topics": ["alpha"]},
            # Uncovered member
            {"agent": "Cy", "agent_key": "cy", "parent": None, "state": "alive",
             "model": "gpt-6.2-sol", "topics": ["beta"], "offers": None},
            # Member with cleared offers ({}) contributes nothing
            {"agent": "Dee", "agent_key": "dee", "parent": None, "state": "listening",
             "model": "gpt-6.2-sol", "topics": ["beta"], "offers": {}},
            # Silent member and its allowance are excluded
            {"agent": "Eli", "agent_key": "eli", "parent": None, "state": "silent",
             "model": "claude-opus-5-5", "topics": ["alpha"], "offers": {"opus": 99, "haiku": 5}},
        ]
        got = active_model_counts(roster)
        # claude-opus-5-5 matches the longer key "opus-5-5" (Bob's offer: 1 sub-agent / 2 allowed),
        # while "opus" matches no active model id in total so it still gets a 0/3 row.
        self.assertEqual(got["total"], [
            {"model": "claude-opus-5-5", "count": 4, "members": 2, "subagents": 1, "allowed": 2},
            {"model": "gpt-6.2-sol", "count": 2},
            {"model": "claude-sonnet-5-5", "count": 1, "members": 0, "subagents": 1, "allowed": 3},
            {"model": "gemini", "count": 0, "members": 0, "subagents": 0, "allowed": 1},
            {"model": "opus", "count": 0, "members": 0, "subagents": 1, "allowed": 3},
        ])
        self.assertEqual(got["by_team"]["beta"], [
            {"model": "gpt-6.2-sol", "count": 2},
            {"model": "claude-opus-5-5", "count": 1, "members": 1, "subagents": 0, "allowed": 2},
            {"model": "opus", "count": 0, "members": 0, "subagents": 0, "allowed": 1},
        ])
        self.assertEqual(json.loads(json.dumps(got)), got)

    def test_allowance_sole_key_and_topic_filter(self) -> None:
        roster = [
            {"agent": "Ann", "agent_key": "ann", "parent": None, "state": "listening",
             "model": "claude-opus-5-5", "topics": ["alpha"], "offers": {"opus": 2}},
            # Running sub-agent with unknown model counts against sole offer key "opus"
            {"agent": "Ann.x", "agent_key": "ann.x", "parent": "ann", "state": "alive",
             "model": None, "topics": ["alpha"]},
            {"agent": "Bob", "agent_key": "bob", "parent": None, "state": "listening",
             "model": "claude-opus-5-5", "topics": ["beta"], "offers": {"opus": 5, "gemini": 4}},
            {"agent": "Bob.y", "agent_key": "bob.y", "parent": "bob", "state": "alive",
             "model": "gemini-4-neon", "topics": ["beta"]},
        ]
        got = active_model_counts(roster, topics={"alpha"})
        self.assertEqual(got, {
            "total": [
                {"model": "claude-opus-5-5", "count": 1, "members": 1, "subagents": 1, "allowed": 2},
                {"model": "unknown", "count": 1},
            ],
            "by_team": {
                "alpha": [
                    {"model": "claude-opus-5-5", "count": 1, "members": 1, "subagents": 1, "allowed": 2},
                    {"model": "unknown", "count": 1},
                ],
            },
        })


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestCard(unittest.TestCase):
    def test_rows_spans_members_and_team(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const el = (tag, attrs, ...kids) => ({ tag, attrs: attrs || {}, kids: kids.flat(9).filter(k => k != null && k !== false) });
const text = n => typeof n === "string" ? n : (n.attrs.text || "") + n.kids.map(text).join("");
const nameToken = t => el("span", { text: t });
let shown; const replace = (id, ...nodes) => { shown = nodes; };
const ui = { topic: null, tokenSpan: "hour" }, layoutHas = new Set(), button = {};
const document = { getElementById: () => button, querySelectorAll: () => [] };
let activePopup = "tokens"; const setPopup = p => { activePopup = p; };
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^\\}", "ms"))[0];
const line = name => page.match(new RegExp("^const " + name + " = .*$", "m"))[0].replace("const ", "var ");
eval([line("inTopic"), ...["tokenText", "spendBy", "tokenTable", "renderTokens"].map(fn)].join("\n"));
const row = (topic, member, model, cost, hour = [1000, 2000, 3000, 5000]) => ({ topic, member, model, hour, today: hour.map(n => 2 * n), hour_usd: cost, today_usd: cost == null ? null : 10 * cost });
const tokens = [row("b", "Bob", "odd", null), row("a", "Ann", "m4", 2), row("a", "Ann", "m8", 12.4), row("b", "Bob", "m8", 20)];
const s = { tokens, ui: { layout: { left: ["team"], right: ["tokens"] } } };
const cells = t => t.kids.flatMap(p => p.kids).map(r => r.kids.map(text)), body = () => shown[0].kids[1].kids;
renderTokens(s);
assert.deepEqual(cells(shown[0]), [["model", "now", "in", "cached", "out", "~cost"], ["m8", "", "8K", "4K", "10K", "~$32.40"], ["m4", "", "4K", "2K", "5K", "~$2.00"],
  ["odd", "", "4K", "2K", "5K", "–"], ["total", "", "16K", "8K", "20K", "~$34.40"]]);
assert.equal(body()[2].kids[5].attrs.title, "no list price for this model");
assert.equal(text(shown[1]), "Approximate: API list prices, not a bill.");
assert.deepEqual([layoutHas.has("tokens"), button.hidden, activePopup], [true, false, "tokens"]);
assert.deepEqual(cells(body()[0].attrs.card[1]()).slice(1), [["b/Bob", "4K", "2K", "5K", "~$20.00"], ["a/Ann", "4K", "2K", "5K", "~$12.40"]]);
// Today, one team, and at most five members.
ui.tokenSpan = "today"; ui.topic = "a"; renderTokens(s);
assert.deepEqual(cells(shown[0]).slice(1), [["m8", "", "8K", "4K", "10K", "~$124.00"], ["m4", "", "8K", "4K", "10K", "~$20.00"], ["total", "", "16K", "8K", "20K", "~$144.00"]]);
renderTokens({ ...s, tokens: [1, 2, 3, 4, 5, 6].map(n => row("a", "M" + n, "m8", n)) });
assert.deepEqual(cells(body()[0].attrs.card[1]()).slice(1).map(r => r[0]), ["M6", "M5", "M4", "M3", "M2"]);
// Nothing in the last hour: the card stays, for today's. No tokens, or not in the layout: no card.
ui.tokenSpan = "hour"; renderTokens({ ...s, tokens: [{ ...tokens[1], hour: [0, 0, 0, 0] }] });
assert.deepEqual([text(shown[0]), layoutHas.has("tokens")], ["no tokens in the last hour", true]);
for (const none of [{ ...s, tokens: [] }, { ...s, tokens: undefined }, { ...s, ui: { layout: { left: ["team"] } } }]) {
  layoutHas.add("tokens"); renderTokens(none);
  assert.deepEqual([layoutHas.has("tokens"), button.hidden, activePopup], [false, true, null]);
}
// How many run each model now: a column of the table, the filtered team's or the total; names are pruned.
const active_models = {
  total: [{ model: "claude-opus-5-5", count: 2 }, { model: "gemini-4-neon", count: 1 }],
  by_team: { a: [{ model: "claude-opus-5-5", count: 2 }] },
};
const rows = [{ ...row("a", "Ann", "claude-opus-5-5-20261001", 1), model_id: "claude-opus-5-5" }];
ui.topic = null; renderTokens({ ...s, tokens: rows, active_models });
assert.deepEqual(cells(shown[0]).slice(1).map(r => r.slice(0, 3)), [["opus-5-5", "2", "4K"], ["4-neon", "1", "0"], ["total", "3", "4K"]]);
assert.equal(body()[0].attrs.card[0], "tokens:claude-opus-5-5");
assert.equal(body()[1].attrs.card, undefined);  // no tokens: no members to show
ui.topic = "a"; renderTokens({ ...s, tokens: [], active_models });
assert.equal(layoutHas.has("tokens"), true);
assert.deepEqual(cells(shown[0]).slice(1).map(r => r.slice(0, 2)), [["opus-5-5", "2"], ["total", "2"]]);
// Allowance entries show A/N (members + sub-agents / members + allowance) with a breakdown title; 0/N still gets a row; total stays sum of count.
const offered_models = {
  total: [
    { model: "claude-opus-5-5", count: 7, members: 5, subagents: 2, allowed: 4 },
    { model: "claude-sonnet-5-5", count: 3, members: 1, subagents: 2, allowed: 4 },
    { model: "gpt-6.2-sol", count: 1 },
    { model: "gemini", count: 0, members: 0, subagents: 0, allowed: 2 },
  ],
  by_team: {
    a: [{ model: "gemini", count: 0, members: 0, subagents: 0, allowed: 2 }],
  },
};
ui.topic = null; renderTokens({ ...s, tokens: rows, active_models: offered_models });
assert.deepEqual(cells(shown[0]).slice(1).map(r => r.slice(0, 2)), [
  ["opus-5-5", "7/9"],
  ["sonnet-5-5", "3/5"],
  ["6.2-sol", "1"],
  ["gemini", "0/2"],
  ["total", "11"],
]);
assert.equal(body()[0].kids[1].attrs.title, "7 of 9 (5 members, 2 of 4 sub-agents running)");
assert.equal(body()[1].kids[1].attrs.title, "3 of 5 (1 member, 2 of 4 sub-agents running)");
assert.equal(body()[2].kids[1].attrs.title, undefined);
assert.equal(body()[3].kids[1].attrs.title, "0 of 2 (0 members, 0 of 2 sub-agents running)");
ui.topic = "a"; renderTokens({ ...s, tokens: [], active_models: offered_models });
assert.equal(layoutHas.has("tokens"), true);
assert.deepEqual(cells(shown[0]).slice(1).map(r => r.slice(0, 2)), [["gemini", "0/2"], ["total", ""]]);
""", str(PAGE)], check=True)

if __name__ == "__main__":
    unittest.main()
