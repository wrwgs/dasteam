# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The page's header: one row of items that wraps, with the team selector in it; the name `dasteam`;
no text search; a compact clock."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from html.parser import HTMLParser
from pathlib import Path

from dasteam.tui.web import ui_settings

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


class _Ids(HTMLParser):
    """The ids of the elements in `<header>`, in document order, and every id of the page."""

    def __init__(self) -> None:
        super().__init__()
        self.depth = 0
        self.header: list[str] = []
        self.page: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "header":
            self.depth += 1
        ident = dict(attrs).get("id")
        if ident:
            self.page.append(ident)
            if self.depth:
                self.header.append(ident)

    def handle_endtag(self, tag: str) -> None:
        if tag == "header":
            self.depth -= 1


def _ids(html: str) -> _Ids:
    p = _Ids()
    p.feed(html)
    return p


def _rule(css: str, selector: str) -> str:
    m = re.search(r"^" + re.escape(selector) + r" \{(.*?)\}", css, re.MULTILINE | re.DOTALL)
    assert m, selector
    return m.group(1)


class TestWebHeader(unittest.TestCase):
    def setUp(self) -> None:
        self.html = PAGE.read_text(encoding="utf-8")
        self.mobile = self.html[self.html.index("@media (max-width: 760px) {"):]
        self.mobile = self.mobile[: self.mobile.index("\n}\n")]

    def test_one_row_header_with_the_team_selector(self) -> None:
        # On a wide screen the header holds what the second bar held (Questions, the native team
        # selector, the clock, Appearance, Reset layout and + Column), after its own items, as one flex row that
        # wraps when the width runs out: the bar's box gives its items to the header.
        order = ["live", "hostloadvalue", "queuebtn", "modelchip", "filterbtn", "filters",
                 "qbtn", "teamselect", "clock", "appearance-btn", "layoutreset", "addcol"]
        header = _ids(self.html).header
        self.assertEqual([i for i in header if i in order], order)
        wide = _rule(self.html, "header")
        self.assertIn("display: flex;", wide)
        self.assertIn("flex-wrap: wrap;", wide)
        self.assertEqual(_rule(self.html, ".filters").strip(), "display: contents;")
        # On a phone the same box is the Filter sheet, behind the header's Filter button.
        self.assertIn("\n  .filters { display: none; }", self.mobile)
        self.assertIn('\n  body[data-popup="filter"] .filters { display: flex;', self.mobile)

    def test_the_page_is_named_dasteam(self) -> None:
        self.assertIn("<title>dasteam</title>", self.html)
        hdr = re.search(r"<header>(.*?)</header>", self.html, re.DOTALL)
        self.assertIsNotNone(hdr)
        assert hdr is not None
        h1 = re.search(r"<h1\b[^>]*>(.*?)</h1>", hdr.group(1), re.DOTALL)
        self.assertIsNotNone(h1)
        assert h1 is not None
        self.assertIn("<svg", h1.group(1))
        self.assertIn('role="img"', h1.group(1))
        self.assertIn('aria-label="DasTeam"', h1.group(1))
        self.assertIn("<path ", h1.group(1))
        self.assertNotIn("<text", h1.group(1))
        self.assertNotIn("𝓓𝓪𝓼𝗧𝗲𝗮𝗺", h1.group(1))
        self.assertNotIn("dasteam top", self.html)

    def test_no_text_search(self) -> None:
        # The search box and the query it set are gone, with what read them; the team selector stays,
        # with `[web] team` as the team a browser starts with.
        self.assertNotIn("search", _ids(self.html).page)
        for gone in ("ui.query", "input.search", "function matches(", "treeMatches", ".spacer"):
            self.assertNotIn(gone, self.html)
        for kept in ('id="teamselect"', "function setTopic(", "dasteam-topic", "cfg.team"):
            self.assertIn(kept, self.html)
        self.assertEqual(ui_settings({"team": "Perf"})[0]["team"], "perf")

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_header_sums_what_running_jobs_use(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const value = { textContent: "", title: "" };
const document = { getElementById: () => value };
const setText = (id, t) => { value.textContent = t; };
eval(page.match(/^const gib = .*$/m)[0].replace("const ", "var "));
eval((page.match(/^function machineUse\(workers\) \{.*?^\}/ms) || [""])[0]);
eval(page.match(/^function renderHeader\(s\) \{.*?^\}/ms)[0]);
// The host's own load is not what the header says; a held or queued job is on no worker.
const host = { cpu_busy_pct: 87, mem_headroom_gib: 31 };
const jobs = [{ id: "queued", mem_gib: 50, cpu_cores: 4 }, { id: "held", mem_gib: 9 }];
renderHeader({ host, jobs, queue: { workers: [
  { name: "a", queue: "default", cpu_admitted: 40, jobs: [{ cores: 6.25, mem_gib: 3.5 }, { cores: null, mem_gib: null }] },
  { name: "a", queue: "other", jobs: [{ cores: 1, mem_gib: 1 }] },
  { name: "b", queue: "default", jobs: [{ cores: 23.75, mem_gib: 85.5 }] },
  { name: "c", queue: "default", online: false, jobs: [{ cores: 99, mem_gib: 99 }] },
] } });
assert.equal(value.textContent, "31c 90G");
assert.deepEqual(value.title.split("\n").slice(1), ["a: 7.3 cores, 4.5G used", "b: 24 cores, 86G used"]);
renderHeader({ host, queue: { workers: [{ name: "a", jobs: [{ cores: 1, mem_gib: 0 }] }] } });
assert.equal(value.textContent, "1c 0G");
assert.equal(value.title.split("\n")[1], "a: 1 core, 0.0G used");
renderHeader({ host, queue: { workers: [] } });
assert.equal(value.textContent, "–");
""", str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_team_select_scales_and_preserves_open_choice(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
assert.equal((page.match(/<select\b[^>]*id="teamselect"/g) || []).length, 1);
assert.equal(page.includes('id="chips"'), false, "no second team-button container");
assert.equal((page.match(/setTopic\(/g) || []).length, 2, "one declaration and one native change handler");
const select = { dataset: {}, children: [], value: "",
                 replaceChildren(...nodes) { this.children = nodes; } };
const nodes = { teamselect: select, filterbtn: { classList: { toggle() {} } } };
const replaced = [], ui = { topic: null };
let activePopup = null;
const document = { activeElement: null, getElementById: id => nodes[id] };
const el = (tag, attrs, ...children) => ({ tag, ...attrs, children });
const replace = (id, ...nodes) => { replaced.push(id); select.replaceChildren(...nodes.flat().filter(n => n != null)); };
const setText = () => {};
eval(page.match(/^function renderFilters\(s\) \{.*?^\}/ms)[0]);
const teams = Array.from({ length: 40 }, (_, i) => `team${String(i + 1).padStart(2, "0")}`);
const s = { roster: [{ topics: teams }], messages: [], clock: "" };
renderFilters(s);
assert.equal(select.children.length, 41, "all teams plus forty team options, not forty team buttons");
assert.equal(select.children.every(o => o.tag === "option"), true);
assert.deepEqual(select.children.slice(1).map(o => o.value), teams);
assert.equal(replaced.includes("chips"), false);
ui.topic = "team40"; renderFilters(s);
assert.equal(select.value, "team40");
const openOptions = select.children;
document.activeElement = select;
select.value = "team03";  // the user's pending choice while the native popup is open
ui.topic = "team17"; s.managed = [{ topic: "newteam", members: [] }, { topic: "team17" }];
renderFilters(s);
assert.strictEqual(select.children, openOptions, "a refresh leaves the open option list alone");
assert.equal(select.value, "team03", "a refresh does not reset the open selection");
document.activeElement = null; renderFilters(s);
assert.equal(select.value, "team17", "blur reconciles the committed topic");
assert.deepEqual(select.children.map(o => o.value), ["", "newteam", ...teams], "blur includes empty managed teams once");
// An archived topic is not offered, though its mails are in the feed; a selected one stays.
const t2 = { roster: [], messages: [{ topic: "old" }, { topic: "live" }], archived_topics: ["old"], clock: "" };
ui.topic = null; select.dataset = {}; renderFilters(t2);
assert.deepEqual(select.children.map(o => o.value), ["", "live"]);
ui.topic = "old"; select.dataset = {}; renderFilters(t2);
assert.deepEqual(select.children.map(o => o.value), ["", "live", "old"], "a saved selection is kept");
""", str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_a_selected_team_filters_every_card(self) -> None:
        # Each card's list, as its render function selects it: one team's entries while that team is
        # selected (the machine's alerts too), every entry with none. The Queue card is not filtered.
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const ui = { topic: null }, rank = () => 0, PRIO_RANK = {};  // the tasks' order is not under test
eval([page.match(/^const inTopic = .*$/m)[0], page.match(/^const rosterInTopic = .*$/m)[0]].join("\n").replace(/^const /gm, "var ") + "\n" + fn("topicTree"));
// The statement of `name` in the body of `render` that declares the card's list `list`.
const pick = (render, list) => {
  const stmt = fn(render).match(new RegExp("^\\s*const " + list + " = [^;]*;", "m"))[0];
  return eval("(s, g) => { " + stmt + " return " + list + "; }");
};
const lists = { roster: pick("renderRoster", "rs"), alerts: pick("renderAlerts", "as"),
                tasks: pick("renderTasks", "ts"), messages: pick("renderMessages", "ms"), prs: pick("renderPRs", "trees"),
                terminals: pick("termSync", "teams") };
const s = { token: "k", jobs: [{ team: "a" }, { team: "b" }], roster: [{ topics: ["a"] }, { topics: ["b"] }],
            alerts: [{ topic: "a" }, { topic: "b" }, { topic: null }], tasks: [{ topic: "a", state: "assigned", id: 1 }, { topic: "b", state: "assigned", id: 2 }],
            messages: [{ topic: "a" }, { topic: "b" }], managed: [{ topic: "a" }, { topic: "b" }] };
const g = { trees: [{ topics: ["a"], children: [] }, { topics: ["b"], children: [] }] };
const counts = () => Object.fromEntries(Object.entries(lists).map(([k, f]) => [k, f(s, g).length]));
assert.deepEqual(counts(), { roster: 2, alerts: 3, tasks: 2, messages: 2, prs: 2, terminals: 2 });
ui.topic = "a";
assert.deepEqual(counts(), { roster: 1, alerts: 2, tasks: 1, messages: 1, prs: 1, terminals: 1 });
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_queue_card_lists_every_team(self) -> None:
        # The queue is shared: with a team selected both teams' jobs are listed, each with its team,
        # and the count says how many are the selected team's.
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
eval(page.match(/^const inTopic = .*$/m)[0].replace(/^const /, "var "));
eval(page.match(/^function renderJobs\(.*?^}/ms)[0]);
const el = (tag, attrs, ...kids) => ({ tag, attrs: attrs || {}, kids: kids.flat(Infinity).filter(Boolean) });
const out = {}, replace = (id, ...kids) => { out[id] = kids.flat(Infinity).filter(Boolean); };
const setText = () => {}, nameToken = (text, attrs) => el("name", attrs, text);
const none = () => null, cores = none, gib = none, age = none, cpuSplit = none, pinBadge = none,
      jobWorkerBadge = none, jobState = none, exclBadge = none, PRIO = {};
const ui = { topic: "a", openJobs: new Set() };
const job = (id, team) => ({ id, team, who: "w" + id, prio: "medium", shards: [] });
const s = { t: 0, queue: { running: 0, ready: 0 }, jobs: [job("1", "b"), job("2", "a")] };
const text = n => typeof n === "string" ? n : n.kids.map(text).join("") + (n.attrs.text || "");
const find = (n, cls) => typeof n === "string" ? [] : [...(n.attrs.class === cls ? [n] : []), ...n.kids.flatMap(k => find(k, cls))];
const teams = () => find(out.jobs[0], "jteam").map(text);
renderJobs(s);
assert.deepEqual(find(out.jobs[0], "who").map(c => text(c.kids[0])), ["w1", "w2"]);
assert.deepEqual(teams(), ["b", "a"]);
assert.equal(out.qcount[0], "2 jobs · 1 of a · ");
assert.equal(text(out.qbtnval.at(-1)), " (2)");
ui.topic = null;
renderJobs(s);
assert.deepEqual(teams(), ["b", "a"]);
assert.equal(out.qcount[0], "2 jobs · ");
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_compact_clock(self) -> None:
        # The header's clock is the snapshot's time with its zone's abbreviation, without the zone's name.
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const lines = page.match(/^\s*setText\("clock", .*\);$/gm);
assert.equal(lines.length, 1, String(lines));
const texts = {}, setText = (id, t) => { texts[id] = t; };
const s = { clock: "22:15 PST", timezone: "America/Los_Angeles" };
eval(lines[0]);
assert.equal(texts.clock, "22:15 PST");
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
