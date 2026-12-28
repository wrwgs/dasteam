# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam top --http`: the snapshot, the page, live events, and the host check."""

from __future__ import annotations

import http.client
import json
import os
import shutil
import subprocess
import time
import tempfile
import threading
import unittest
from unittest import mock
from http.server import ThreadingHTTPServer
from pathlib import Path

from dasteam.config import load_config
from dasteam.platform.metrics import HostSampler
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import BODY_PREVIEW, collect
from dasteam.tui.web import LOCAL_HOSTS, TASK_EVENTS, Dashboard, make_handler, parse_listen
from dasteam.util import UsageError


class TestWeb(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        (self.home / "config.toml").write_text('[web]\nlisten = "127.0.0.1:0"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t1")
        self.store.join_session(session_id="a", agent="Priam", topics=["t1"], role="manager")
        self.long = "x" * (BODY_PREVIEW + 10)
        self.msg = self.store.send_message(sender="Priam", topic="t1", to=["Priam"], kind="fyi", subject="hello", body=self.long)
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="default", who="Priam", team="t1", prio="high", label="build", manifest=manifest)
        self.dash = Dashboard(self.store, self.cfg, interval_s=0.25)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash, LOCAL_HOSTS))
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.serving = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.serving.start()
        self.dash.start()

    def tearDown(self) -> None:
        self.dash.close()  # waits for the refresh in progress, which reads the home
        self.server.shutdown()
        self.server.server_close()
        self.serving.join()
        self.store.close()
        self.tmp.cleanup()

    def get(self, path: str, host: str = "localhost") -> tuple[int, bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", path, headers={"Host": f"{host}:{self.port}"})
            r = conn.getresponse()
            return r.status, r.read()
        finally:
            conn.close()

    def test_roster_by_team_role_and_name(self) -> None:
        from dasteam.tui.snapshot import order_roster
        rows = [{"agent": a, "agent_key": a.lower(), "role": role, "topics": [t], "parent": p} for a, role, t, p in (
            ("Zed", "developer", "b", None), ("Hector.fix", "member", "b", "zed"), ("Ann", "developer", "b", None),
            ("Boss", "manager", "b", None), ("Arch", "architect", "b", None), ("Ops", "member", "a", None),
            ("Lost.x", "member", "b", "gone"))]
        self.assertEqual([r["agent"] for r in order_roster(rows)],
                         ["Ops", "Arch", "Boss", "Ann", "Zed", "Hector.fix", "Lost.x"])

    def test_pr_trees(self) -> None:
        from dasteam.tui.snapshot import pr_groups
        def w(n: int, head: str, base: str) -> dict:
            return {"repo": "o/r", "number": n, "agent": "a", "snapshot": {"pr": {
                "head": "h", "head_ref": head, "base": base, "stacked": base != "main", "draft": False}}}
        [g] = pr_groups([w(31, "a", "main"), w(32, "b", "a"), w(36, "f", "a"), w(34, "c", "b"), w(40, "g", "gone")])
        shape = lambda t: (t["number"], [shape(c) for c in t["children"]])
        self.assertEqual([shape(t) for t in g["trees"]], [(31, [(32, [(34, [])]), (36, [])]), (40, [])])
        self.assertTrue(g["trees"][1]["state"]["stacked"])  # its base is not watched
        self.assertFalse(g["trees"][0]["children"][1]["state"]["stacked"])  # drawn under #31

    def test_pr_topics(self) -> None:
        from dasteam.tui.snapshot import pr_groups
        def w(n: int, head: str, base: str, agent: str, topic: str) -> dict:
            return {"repo": "o/r", "number": n, "agent": agent, "topic": topic, "snapshot": {"pr": {
                "head": "h", "head_ref": head, "base": base, "stacked": base != "main", "draft": False}}}
        [g] = pr_groups([w(1, "a", "main", "x", "t2"), w(1, "a", "main", "y", "t1"), w(2, "b", "a", "x", "t2")])
        self.assertEqual([pr["topics"] for pr in g["chains"][0]], [["t1", "t2"], ["t2"]])
        self.assertEqual([g["trees"][0]["topics"], g["trees"][0]["children"][0]["topics"]], [["t1", "t2"], ["t2"]])

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_events_merge_after_a_render_error(self) -> None:
        # The stream's first event is a whole snapshot, later ones only the sections that changed. A
        # render that throws on the first must not make the next event replace the snapshot: the page
        # would then read the sections it lacks ("Cannot read properties of undefined (reading 'map')").
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const nodes = {}, document = { getElementById: id => (nodes[id] ||= { className: "", textContent: "" }),
                               addEventListener() {} };
const setText = (id, t) => { document.getElementById(id).textContent = t; };
let es = null;
class EventSource { constructor() { es = this; } close() {} }
const termLoadAgain = () => {};
let snap = null, activeES = null, fail = true;
const accept = s => { snap = s; if (fail) { fail = false; throw new TypeError("render failed"); } };
eval(page.match(/^function connect\(.*?^}/ms)[0]);
connect(); es.onopen();
es.onmessage({ data: JSON.stringify({ roster: [], t: 1 }) });
assert.equal(nodes.err.textContent, "TypeError: render failed");
es.onmessage({ data: JSON.stringify({ t: 2 }) });
assert.deepEqual(snap, { roster: [], t: 2 });
assert.equal(nodes.err.textContent, "");
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_pr_trees_by_team(self) -> None:
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const ui = {topic: null};
const tt = eval(page.match(/^function topicTree\(.*?^}/ms)[0] + "\ntopicTree");
const pr = (number, topics, children = []) => ({number, topics, children});
const shape = t => t && [t.number, t.children.map(shape)];
const stack = () => pr(1, ["a"], [pr(2, ["b"], [pr(4, ["a"])]), pr(3, ["b"])]);
assert.deepEqual(shape(tt(stack())), [1, [[2, [[4, []]]], [3, []]]]);  // all teams: unchanged
ui.topic = "a";  // 2 stays only as the way to 4; 3 is not a's
assert.deepEqual(shape(tt(stack())), [1, [[2, [[4, []]]]]]);
ui.topic = "b";  // 1 stays as the base of b's PRs
assert.deepEqual(shape(tt(stack())), [1, [[2, []], [3, []]]]);
ui.topic = "c";
assert.equal(tt(stack()), null);
assert.deepEqual(shape(tt(pr(9, []))), null);  // watched by no team
// A snapshot without teams (a server older than the page): the filter keeps every PR.
const old = () => pr(1, undefined, [pr(2, undefined), pr(3, undefined)]);
assert.deepEqual(shape(tt(old())), [1, [[2, []], [3, []]]]);
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_hover_card_stays_while_other_boxes_scroll(self) -> None:
        # A chat log or a terminal that follows its output scrolls all the time: that must not close
        # the hover card. A scroll that moves the card's entry does.
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
let scroll, hidden = 0;
const window = { addEventListener: (type, f) => { scroll = f; } };
const node = (...inside) => ({ contains(x) { return x === this || inside.some(n => n.contains(x)); } });
const entry = node(), column = node(entry), doc = node(column), chatLog = node(), box = node();
const card = { box, anchor: entry, over: false };
const hideCard = () => { hidden++; };
eval(page.match(/^window\.addEventListener\("scroll", ev => \{\n  if \(!card\.over.*?^}, true\);/ms)[0]);
scroll({ target: chatLog }); scroll({ target: box });
assert.equal(hidden, 0);
scroll({ target: column }); scroll({ target: doc });
assert.equal(hidden, 2);
card.over = true; scroll({ target: doc });  // the pointer is in the card
card.over = false; card.anchor = null; scroll({ target: doc });  // no card
assert.equal(hidden, 2);
// A redraw between the hover and the end of its delay: the card goes to the entry's new node (a
// detached node has no place, and the card would open in the page's corner), and to none when gone.
const at = (isConnected, key) => ({ isConnected, dataset: { card: key } });
let fresh = [at(true, "member:a")], filled = [];
const document = { querySelectorAll: () => fresh };
Object.assign(card, { anchor: null, key: null, box: { classList: { toggle() {} } } });
const fillCard = () => filled.push(card.anchor);
eval(page.match(/^const cardEntry = .*$/m)[0] + "\n" + page.match(/^function showCard\(.*?^}/ms)[0] + "\nglobalThis.showCard = showCard;");
const old = { ...at(false, "member:a"), _card: () => null };
fresh[0]._card = () => null;
showCard(old);
assert.equal(filled[0], fresh[0]);
showCard(at(false, "member:gone"));
assert.equal(filled.length, 1);
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_roster_folds_sub_agents(self) -> None:
        # A member's sub-agents are folded unless this browser opened them; folded, the member's toggle
        # shows how many it hides (every depth, as filtered). The choice is kept in local storage, read
        # on load, and survives the rebuilds of later snapshots.
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
// A small DOM: elements with attributes, children, text, listeners and focus.
class Node_ { constructor(tag) { this.nodeType = 1; this.tag = tag; this.attrs = {}; this.children = []; this.className = ""; this.dataset = {}; this._text = null; this.on = {}; this.parentNode = null; }
  setAttribute(k, v) { this.attrs[k] = String(v); } addEventListener(k, f) { this.on[k] = f; }
  append(...ks) { for (const k of ks) this.insertBefore(typeof k === "string" ? { text: k } : k, null); }
  insertBefore(k, ref) {
    if (k.parentNode) k.parentNode.children = k.parentNode.children.filter(x => x !== k);
    k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k);
  }
  remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; }
  replaceChildren(...ks) { for (const k of this.children) k.parentNode = null; this.children = []; this.append(...ks); }
  get lastElementChild() { return this.children.filter(c => c.tag).pop() || null; }
  set textContent(t) { this._text = t; this.children = []; } get textContent() { return this._text != null ? this._text : this.children.map(c => c.text != null ? c.text : c.textContent).join(""); }
  get classList() { return { contains: c => this.className.split(" ").includes(c) }; }
  focus() { document.activeElement = this; }
  all() { return [this, ...this.children.filter(c => c.tag).flatMap(c => c.all())]; } }
const byId = { roster: new Node_("div"), rcount: new Node_("span") };
const document = { createElement: t => new Node_(t), createTextNode: t => ({ text: t }), getElementById: id => byId[id], activeElement: null };
const store = new Map();
const localStorage = { getItem: k => store.has(k) ? store.get(k) : null, setItem: (k, v) => store.set(k, String(v)) };
const card = {}, isTouch = false, memo = {};
let ui, snap = null;
const fresh = () => { ui = { topic: null, openJobs: new Set(), openMsgs: new Set(), fullVersion: 0, openKids: new Set(),
                              openAsleep: new Set() }; };
const term = { teams: [], cards: new Map() };  // no managed team shown
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const line = name => page.match(new RegExp("^function " + name + "\\(.*$", "m"))[0];  // a function on one line
eval([fn("el"), fn("valueToken"), fn("nameToken"), fn("age"), line("replace"), line("setText"), fn("section"), fn("layoutOrder"), fn("setChildren"),
      fn("memberCliText"), fn("memberFree"), fn("memberFreeChip"), fn("memberStatusText"), fn("memberStatus"), fn("memberPhrase"), fn("limitClass"), fn("limitText"), fn("limitTop"), fn("limitFigure"), fn("limitMark"), fn("memberDotClass"), fn("memberDot"), fn("memberName"), fn("memberSeen"), fn("memberOpen"), fn("memberUnder"), fn("memberLineText"), fn("memberParts"), fn("memberStateWords"), fn("memberFreeText"), fn("memberHover"), fn("memberRowAttrs"), fn("memberEntry"), fn("managedEntry"), fn("renderRoster"), fn("toggleKids"), fn("teamShells"),
      page.match(/^const kv = .*$/m)[0],
      page.match(/^const rosterInTopic = .*$/m)[0], page.match(/^const shortModel = .*$/m)[0], page.match(/^const termId = .*$/m)[0], page.match(/^const rosterView = .*$/m)[0],
      "const narrowLayout = () => false;",
      "globalThis.renderRoster = renderRoster; globalThis.section = section; globalThis.rosterView = rosterView;"].join("\n"));
const load = page.match(/^try \{ ui\.openKids = .*$/m)[0];
const rosterLine = page.match(/^  section\("roster", .*$/m)[0];
const managedLine = page.match(/^  const managed = term\.teams[^;]*;/m)[0];  // the managed teams' members: none here
globalThis.render = () => { const s = snap; eval(managedLine + rosterLine); };
const member = (agent, parent = null, status = "", topic = "t1") =>
  ({ agent, agent_key: agent.toLowerCase(), parent, topics: [topic], role: "member", state: "listening", cli: "claude", age_s: 5, status });
const roster = (status = "") => [member("Hector", null, "lead"), member("Hector.a", "hector", status), member("Hector.b", "hector", "lead too"),
  member("Hector.b.c", "hector.b", "lead", "t2"), member("Priam"), member("Priam.x", "priam"), member("Zed")];
const show = s => { snap = { roster: s }; render(); };
// Whole names: a sub-agent's row shows its name without its parent's, and has the whole in the tooltip.
const names = () => byId.roster.all().filter(n => n.className.split(" ").includes("name")).map(n => n.attrs.title);
const toggle = name => { const m = byId.roster.all().find(n => n.className === "member" && n.all().some(x => x.className.split(" ").includes("name") && x.attrs.title === name));
  return m.all().find(n => n.className === "fold"); };
const click = { stopPropagation() {} };  // a click on a toggle is its own: it does not open a terminal row
const state = name => { const b = toggle(name); return b && [b.textContent, b.attrs["aria-expanded"], b.attrs["aria-label"]]; };

// Nothing stored: every member with sub-agents is folded and says how many it hides; none: no toggle.
fresh(); eval(load); show(roster());
assert.deepEqual(names(), ["Hector", "Priam", "Zed"]);
assert.deepEqual(state("Hector"), ["▸ 3 sub-agents", "false", "3 sub-agents"]);  // Hector.b.c counts in Hector's total
assert.deepEqual(state("Priam"), ["▸ 1 sub-agent", "false", "1 sub-agent"]);
assert.equal(state("Zed"), undefined);
assert.equal(toggle("Hector").tag, "button");
assert.equal(toggle("Hector").attrs.type, "button");
// Opening: its sub-agents shown, a nested member with sub-agents folded on its own; the choice stored.
store.set("dasteam-roster-open", JSON.stringify(["gone"]));  // a member that left: dropped on the next save
ui.openKids.add("gone");
toggle("Hector").on.click(click);
assert.deepEqual(names(), ["Hector", "Hector.a", "Hector.b", "Priam", "Zed"]);
assert.deepEqual(state("Hector"), ["▾ 3 sub-agents", "true", "3 sub-agents"]);
assert.deepEqual(state("Hector.b"), ["▸ 1 sub-agent", "false", "1 sub-agent"]);
assert.deepEqual(JSON.parse(store.get("dasteam-roster-open")), ["hector"]);
// A later snapshot rebuilds the roster: Hector stays open, and the toggle that had the focus keeps it.
const before = toggle("Hector");
document.activeElement = before;
show(roster("building"));
assert.notEqual(toggle("Hector"), before);
assert.equal(document.activeElement, toggle("Hector"));
assert.deepEqual(names(), ["Hector", "Hector.a", "Hector.b", "Priam", "Zed"]);
// Folding again stores that too.
toggle("Hector").on.click(click);
assert.deepEqual(names(), ["Hector", "Priam", "Zed"]);
assert.deepEqual(JSON.parse(store.get("dasteam-roster-open")), []);
// The count is of the sub-agents the team filter shows: t1 leaves Hector.a and Hector.b, not Hector.b.c (t2).
ui.topic = "t1"; render();
assert.deepEqual(names(), ["Hector", "Priam", "Zed"]);
assert.deepEqual(state("Hector"), ["▸ 2 sub-agents", "false", "2 sub-agents"]);
// A new page load reads the stored choice: Priam open at once.
store.set("dasteam-roster-open", JSON.stringify(["priam"]));
fresh(); delete memo.roster; eval(load); show(roster());
assert.deepEqual(names(), ["Hector", "Priam", "Priam.x", "Zed"]);
assert.deepEqual(state("Priam"), ["▾ 1 sub-agent", "true", "1 sub-agent"]);
// An unreadable stored value: the default, everything folded.
store.set("dasteam-roster-open", "{");
fresh(); delete memo.roster; eval(load); show(roster());
assert.deepEqual(names(), ["Hector", "Priam", "Zed"]);
// A first line is the name with its dot, one phrase (`role · model`), and the right end: the free slots
// by level, highest first, when the member was last seen, and the terminal button's cell (empty here: no
// member has a terminal). No other level, no CLI name and no standby note is in the card: the hover card has them.
fresh(); delete memo.roster; eval(load);
const NOW = 5000;
const show2 = (s, tasks) => { snap = { roster: s, t: NOW, tasks }; render(); };
show2([{ ...member("Hector", null, "building the thing"), role: "manager", model: "claude-fable-5-2", level: 8, stale_min: 25, status_at: NOW - 1500,
        capacity: "free L7=1,L6=2", free_levels: { 6: 2, 7: 1 }, cache_warm: true, host: "allegro", last_turn_at: NOW - 60 },
       { ...member("Hector.a", "hector", ""), model: "claude-sonnet-5-6", level: 6, status: "running step 3" }, { ...member("Zed", null, "waiting on 7"), down_text: "down: usage limit" },
       { ...member("Yan", null, "Standby."), capacity: "standby", standby: true, standby_by: "Hector" }],
      [{ id: 7, title: "ship it", state: "in_progress", owner: "hector" }, { id: 9, title: "later", state: "assigned", owner: "hector" },
       { id: 3, title: "not his", state: "in_progress", owner: "zed" }, { id: 2, title: "parked", state: "backlog", owner: "hector" }]);
toggle("Hector").on.click(click);
const lines = byId.roster.all().filter(n => n.className === "line");
const CELLS = ["mname", "mphrase", "mend"];
assert.deepEqual(lines.map(l => l.children.map(c => c.className)), Array(4).fill(CELLS));
assert.deepEqual(lines.map(l => [...l.children.slice(0, 2).map(c => c.textContent), ...l.children[2].children.map(c => [c.className, c.textContent])]),
  [["Hector", "manager · fable", ["mfree", "free L7=1, L6=2"], ["num faint age", "5s"], ["mopen", ""]],
   [".a", "sonnet · running step 3", ["num faint age", "5s"]],
   ["Zed", "", ["num faint age", "5s"], ["mopen", ""]], ["Yan", "", ["num faint age", "5s"], ["mopen", ""]]]);
assert.ok(!/claude|L\d|standby/i.test(byId.roster.textContent.replace("free L7=1, L6=2", "")));
// No native tooltip in a row's line, but the name's own (the whole name).
assert.deepEqual(lines.map(l => l.all().filter(n => n.attrs.title != null).map(n => n.attrs.title)), [["Hector"], ["Hector.a"], ["Zed"], ["Yan"]]);
// The dot, after the name: a hollow ring for a stale status, red for a CLI that is down.
assert.deepEqual(lines.map(l => l.children[0].children[1].className), ["state listening is-stale", "state listening", "state listening is-down", "state listening"]);
// Under it the status on a line of its own (amber when stale), then the sub-agents' toggle; a sub-agent
// is one line, and so is a member whose status says only that it waits.
const entries = byId.roster.all().filter(n => n.className === "member");
assert.deepEqual(entries.map(e => e.children.map(c => [c.className, c.textContent]).slice(1)),
  [[["mstatus stale", "building the thing"], ["msub", "▾ 1 sub-agent"]], [], [["mstatus", "waiting on 7"]], []]);
const quiet = eval("(" + fn("memberStatusText") + ")");
for (const said of ["", "standby", "On standby", "standby, listening", "Waiting…", "listening."]) assert.equal(quiet({ status: said }), "", said);
for (const said of ["waiting on #7", "standby until 9", "listening; 3 free"]) assert.equal(quiet({ status: said }), said);
assert.ok(/\.member \.mstatus \{ white-space: nowrap; overflow: hidden; text-overflow: ellipsis; \}/.test(page));
// The team's heading counts its members and the free slots shown.
const counts = () => byId.roster.all().filter(n => n.className === "tcount").map(n => n.textContent);
assert.deepEqual(counts(), ["3 members · 3 free"]);
for (const gone of ["openStatus", "-webkit-line-clamp: 2", "function memberCard("]) assert.ok(!page.includes(gone), gone);
// The phrase is cut first, then the name, and never the right end.
assert.ok(page.includes(".member .mphrase { flex: 0 9999 auto; min-width: 0;") && page.includes(".member .mname { flex: 0 1 auto;") && page.includes(".member .mend { flex: none; margin-left: auto;"));
// The tree: every level, the team's members too, is indented and has drawn guides, no "└" character; a
// phone's indent is less.
assert.ok(page.includes(".kids { list-style: none; margin: 0; padding: 0 0 0 var(--indent); }"));
assert.ok(page.includes("\n.kids > li::before, .kids > li::after {") && page.includes("\n.kids > li:last-child::after { display: none; }"));
assert.ok(/\.tree \{[^}]*--branch: color-mix\(in srgb, var\(--muted\) 80%, var\(--panel\)\); --indent: 18px;/.test(page));
assert.ok(!/content: "[└├│]/.test(page));
const branches = byId.roster.all().filter(n => n.tag === "ul" && n.className === "kids");
assert.deepEqual(branches.map(u => u.children.length), [3, 1]);  // the team's members, Hector's sub-agent
assert.equal(branches[0].children[0].children[1], branches[1]);  // inside Hector's item, after his entry
assert.ok(/\.member \.mphrase > span \{ flex: 1 1 4ch; min-width: 4ch; overflow: hidden; text-overflow: ellipsis;/.test(page));
// A row has no tooltip; its accessible name is the whole line, the CLI's name too, and it takes the focus.
const hector = entries[0];
assert.equal(hector.attrs.title, undefined);
assert.equal(hector.attrs["aria-label"], "Hector · manager · listening · claude/fable · seen 5s ago · status ≥25m older than the work · free L7=1, L6=2 · building the thing");
assert.equal(hector.attrs.tabindex, "0");
// The hover card: the row is its entry, shown after 150 ms beside the team card; it shows on keyboard
// focus and goes on blur and on Escape.
assert.equal(hector.dataset.card, "member:hector");
assert.deepEqual(hector._cardOpt, { delay: 150, beside: true });
assert.ok(/\(e\._cardOpt && e\._cardOpt\.delay\) \|\| 350/.test(fn("armCard")));
assert.ok(fn("placeCard").includes('card.anchor.closest("section")'));
assert.ok(/#card\.mhover \{ max-width: min\(420px, calc\(100vw - 32px\)\);/.test(page));
const calls = [];
globalThis.showCard = e => calls.push(["show", e]); globalThis.leaveCard = () => calls.push(["leave"]); globalThis.hideCard = () => calls.push(["hide"]);
card.timer = 0;
hector.on.focus({ currentTarget: { ...hector, matches: () => false } });  // focus by a click: the hover does it
assert.deepEqual(calls, []);
const focused = { matches: q => q === ":focus-visible" };
hector.on.focus({ currentTarget: focused });
hector.on.blur();
hector.on.keydown({ key: "Escape", target: hector, currentTarget: hector });
hector.on.keydown({ key: "Escape", target: {}, currentTarget: hector });  // a key in a button of the row is the button's
assert.deepEqual(calls, [["show", focused], ["leave"], ["hide"]]);
// Its content, top to bottom: name and role; CLI, model, level; state and last seen; the status whole
// with its age, marked when stale; free slots by level; then task, team, host, cache, last turn.
const texts = nodes => nodes.filter(Boolean).map(n => n.textContent);
const hover = name => texts(entries.find(e => e.dataset.card === "member:" + name)._card());
assert.deepEqual(hover("hector"), ["Hectormanager", "claude · claude-fable-5-2 · L8", "listeningseen 5s ago", "Statusset 25m ago, older than the work",
  "building the thing", "free: L7 1, L6 2", "task#7 ship it (in progress), and 1 moreteamt1hostallegroprompt cachewarmlast turn1m ago"]);
const hectorCard = entries[0]._card().filter(Boolean);
assert.equal(hectorCard[3].children[1].className, "yellow");
assert.equal(hectorCard[2].children[0].className, "state listening is-stale");
assert.equal(hectorCard[2].children[0].children[1].className, "green");
// A sub-agent names its parent; a member that is down says so in red; one standing by says by whom.
assert.deepEqual(hover("hector.a"), ["Hector.a", "claude · claude-sonnet-5-6 · L6", "listeningseen 5s ago", "Status", "running step 3", "teamt1sub-agent ofhectorprompt cachecold"]);
assert.deepEqual(hover("zed"), ["Zed", "claude", "listening · downseen 5s ago", "down: usage limit", "Status", "waiting on 7", "task#3 not his (in progress)teamt1"]);
const zed = entries[2]._card().filter(Boolean);
assert.deepEqual([zed[2].children[0].children[1].className, zed[3].className], ["red", "mh-line red"]);
assert.deepEqual(hover("yan").slice(3), ["Status", "Standby.", "standing by (Hector: no work now)", "teamt1"]);
// A rebuild keeps the keyboard focus on the row that had it.
document.activeElement = hector;
show2([{ ...member("Hector", null, "next") }, { ...member("Zed") }]);
assert.deepEqual(counts(), ["2 members"]);
const again = byId.roster.all().find(n => n.className === "member");
assert.notEqual(again, hector);
assert.equal(document.activeElement, again);

// On a phone the toggle is a tap target as large as the other buttons in a list.
const query = page.match(/const narrowQuery = .*?matchMedia\("([^"]+)"\)/)[1];
const mobile = page.slice(page.indexOf("@media " + query + " {"));
assert.ok(/\n  \.member \.fold \{ min-height: 44px;/.test(mobile.slice(0, mobile.indexOf("\n}\n"))));
// So is the terminal button; a desktop's is 26 px.
assert.ok(/\n  \.topen \{ width: 44px; height: 44px;/.test(mobile.slice(0, mobile.indexOf("\n}\n"))));
assert.ok(/\n\.topen \{[^}]*width: 26px; height: 26px;/.test(page));
assert.ok(/\n  \.tree \{[^}]*--indent: 14px;/.test(mobile.slice(0, mobile.indexOf("\n}\n"))));
// While the card is open the button is not filled: its glyph has the accent colour, its border half of
// it, and the contrast palette adds a line.
const on = page.match(/\n\.topen\.on \{([^}]*)\}/)[1];
assert.ok(!on.includes("background") && on.includes("color: var(--accent);") && on.includes("color-mix(in srgb, var(--accent) 50%, var(--line))"));
assert.ok(page.includes(':root[data-palette="contrast"] .topen.on { box-shadow: inset 0 -2px 0 var(--accent); }'));
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    def test_backpressure_as_glyphs(self) -> None:
        from dasteam.queue.blocked import BLOCKED

        self.store.set_queue_meta("default", "last_tick", {
            "t": time.time(),
            "workers": {"presto": {"running": 1, "cpu_meas": 1.0, "cpu_budget": 8.0, "backpressure": "cpu_throttled"},
                        "moderato": {"running": 1, "cpu_meas": 1.0, "cpu_budget": 8.0, "backpressure": "reclaim"},
                        "vivace": {"running": 0, "cpu_meas": 0.0, "cpu_budget": 8.0, "backpressure": "swap_out"}},
        })
        workers = collect(self.store, self.cfg, HostSampler())["queue"]["workers"]
        self.assertEqual([(w["name"], w.get("backpressure_glyph"), w.get("backpressure_words")) for w in workers],
                         [("moderato", *BLOCKED["reclaim"]), ("presto", *BLOCKED["cpu_throttled"]), ("vivace", None, None)])

    def test_pr_links_in_chains_and_trees(self) -> None:
        from dasteam.tui.snapshot import pr_groups

        watch = {"repo": "acme/tools", "number": 7}
        for preference, expected in [
            ("graphite", "https://app.graphite.com/github/pr/acme/tools/7"),
            ({"Tools": "graphite"}, "https://app.graphite.com/github/pr/acme/tools/7"),
            ({"tools": "graphite", "acme/tools": "github"}, "https://github.com/acme/tools/pull/7"),
        ]:
            with self.subTest(preference=preference):
                [group] = pr_groups([watch], preference)
                self.assertEqual(group["chains"][0][0]["url"], expected)
                self.assertEqual(group["trees"][0]["url"], expected)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_markdown_pr_link_destinations(self) -> None:
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const snap = {ui: {pr_links: {tools: "graphite"}}};
const el = (tag, attrs) => attrs;
const render = eval(page.match(/^function prHref\(.*?^}/ms)[0] + "\n" +
                    page.match(/^function urlFileRef\(.*?^}/ms)[0] + "\n" +
                    page.match(/^const MD_INLINE = .*?^}/ms)[0] + "\nmdInline");
const url = "https://github.com/acme/Tools/pull/7";
for (const text of [url, "[review](" + url + "/)"])
  assert.equal(render(text)[0].href, "https://app.graphite.com/github/pr/acme/Tools/7");
for (const other of [url + "/files", url.replace("Tools", "other")])
  assert.equal(render(other)[0].href, other);
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_job_cpu_in_cores_by_host(self) -> None:
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const el = (tag, attrs, ...kids) => ({ ...attrs, text: attrs.text !== undefined ? attrs.text
  : kids.flat().filter(k => k != null).map(k => typeof k === "object" ? k.text : String(k)).join("") });
const [cores, cpuSplit, badge] = eval(page.match(/^const cores = .*?\n^const cpuSplit = .*?$/ms)[0] + "\n" +
                                      page.match(/^function valueToken\(.*?^}/ms)[0] + "\n" + page.match(/^function nameToken\(.*?^}/ms)[0] + "\n" +
                                      page.match(/^function jobWorkerBadge\(.*?^}/ms)[0] + "\n[cores, cpuSplit, jobWorkerBadge]");
assert.equal(cores(0), "0.0c");
assert.equal(cores(8.64), "8.6c");
const job = {workers: {moderato: 50, presto: 47}, cpu_by_host: {presto: 8.6, moderato: 3.6}};
assert.equal(cpuSplit(job), "presto 8.6c · moderato 3.6c");
assert.equal(badge(job).text, "@moderato×50+@presto×47");
assert.equal(badge(job).title, "50 shards on moderato (3.6c), 47 shards on presto (8.6c)");
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    def test_model_chip_opens_the_model_card(self) -> None:
        # The Model button is hidden until a snapshot has scores and opens the Model card as a popup
        # (its own sheet on a narrow page); the queue card body has no model row. Its place is
        # decided by CSS alone: the Queue card's header on a wide page (see test_model_chip_placement),
        # the sticky page header on a narrow one.
        html = (Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html").read_text()
        header = html[html.index("<header>"):html.index("</header>")]
        self.assertIn('<button type="button" class="modelchip" id="modelchip" data-open-popup="model" hidden></button>', header)
        self.assertIn('<aside id="modelcard" aria-label="the model\'s status">', html)
        for part in ('id="modelbody"', 'id="modelclose"', 'body[data-popup="model"] #modelcard { display: block; }',
                     'body[data-popup="model"] #backdrop.on { display: block;',  # a click outside closes it
                     ".v-good { --v: var(--green); }", ".v-over { --v: var(--rest); }", ".st-shadowing { --st: var(--yellow); }",
                     'section("model", [mp,', "function renderModelCard(s)", "function renderModelChip(s)"):
            self.assertIn(part, html)
        self.assertNotIn('id="qmodel"', html)
        self.assertNotIn('id="modelrow"', html)
        self.assertNotIn(".modelrow", html)

    def test_model_chip_placement(self) -> None:
        # On a wide page the Model button sits in the Queue card's header (<h2>) and the page header's
        # button is not shown; on a narrow page (<= 760px) the page header's button is shown and the
        # Queue card's header button is not. A wide page shows exactly one Model button, and no #modelrow.
        html = (Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html").read_text()
        queue = html[html.index('<section id="sec-queue">'):html.index("</section>", html.index('<section id="sec-queue">'))]
        self.assertNotIn('id="qworkers"', queue)
        self.assertNotIn('id="modelrow"', queue)
        qhead = queue[queue.index("<h2>"):queue.index("</h2>")]
        self.assertIn('id="modelchipq"', qhead)
        self.assertIn('data-open-popup="model"', qhead)
        self.assertIn('id="modelchip" data-open-popup="model" hidden', html[html.index("<header>"):html.index("</header>")])
        wide, narrow = html[:html.index("@media (max-width: 760px)")], html[html.index("@media (max-width: 760px)"):]
        self.assertIn("header .modelchip { display: none; }", wide)
        self.assertIn("section > h2 .modelchip:not([hidden]) {", wide)
        self.assertNotIn("#modelchipq", wide)  # nothing hides the Queue header's button on a wide page
        self.assertIn("header .modelchip:not([hidden]) { display: inline-flex;", narrow)
        self.assertIn("#sec-queue > h2 .modelchip { display: none; }", narrow)

    def test_no_raw_model_figures_in_the_page(self) -> None:
        # The model is shown in plain labels with one number per cell: no "≤hi" and no
        # model|default pairs joined by a bar anywhere in the page's source.
        import re

        html = (Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html").read_text()
        self.assertNotIn("≤hi", html)
        self.assertNotIn("≤ high", html)
        self.assertEqual(re.findall(r"\}\s*\|\s*\$\{", html), [])  # `${a}|${b}` or `${a} | ${b}`
        self.assertEqual(re.findall(r"model\s*\|\s*default", html, re.IGNORECASE), [])
        narrow = html[html.index("@media (max-width: 760px)"):]
        self.assertIn('body[data-popup="model"] #modelcard { left: 0; right: 0; bottom: 0;', narrow)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_model_card_drawn_from_the_panel(self) -> None:
        from dasteam.queue.model_status import panel

        now = 1797234000.0
        cell = lambda median, cov: {"median": median, "mean": median, "cov": cov}  # noqa: E731
        grp = lambda n, m, d: {"n": n, "model": dict(zip(("peak", "cpu", "rem"), m)),  # noqa: E731
                               "default": dict(zip(("peak", "cpu", "rem"), d))}
        summary = {"hour": {"all": grp(812, [cell(0.21, 0.79), cell(0.3, 0.91), cell(12.0, 0.82)],
                                       [cell(0.35, 0.99), cell(0.31, 0.6), cell(24.0, 0.69)]),
                            "allegro": grp(500, [cell(0.2, 0.5)] * 3, [cell(0.3, 0.9)] * 3)}}
        hourly = [{"t": now - (23 - i) * 3600, "n": 0 if i in (0, 5) else 9, "model": None if i in (0, 5) else [0.8, 0.9, 0.7],
                   "default": None if i in (0, 5) else [0.99, 0.6, 0.7]} for i in range(24)]
        status = {"runs": 52426, "by_machine": {"allegro": 29745, "moderato": 22681}, "exclude": {"moderato": 1797152602.0},
                  "first_start": 1797169206.978, "last_step_at": now - 8, "born": now - 7200, "steps": 5433,
                  "loss_hourly": [[now - 7200 - now % 3600, 0.5, 5], [now - now % 3600, 0.3, 3]]}
        p = panel({"setting": "default", "predictor": "default", "steps": 5433, "written_at": now - 8},
                  summary, hourly, status, None, now, "America/Los_Angeles")
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const snap = { t: 0, queue: { model: { accuracy: JSON.parse(process.argv[3]), panel: JSON.parse(process.argv[2]) } } };
// A small DOM: elements with attributes, children, text and listeners.
class Node_ { constructor(tag) { this.nodeType = 1; this.tag = tag; this.attrs = {}; this.children = []; this.className = ""; this.dataset = {}; this._text = null; this.on = {}; }
  setAttribute(k, v) { this.attrs[k] = String(v); } addEventListener(k, f) { this.on[k] = f; }
  append(...ks) { for (const k of ks) this.children.push(typeof k === "string" ? { text: k } : k); }
  replaceChildren(...ks) { this.children = []; this.append(...ks); }
  set textContent(t) { this._text = t; this.children = []; } get textContent() { return this._text != null ? this._text : this.children.map(c => c.text != null ? c.text : c.textContent).join(""); }
  all() { return [this, ...this.children.filter(c => c.tag).flatMap(c => c.all())]; } }
const byId = { modelbody: new Node_("div"), modelchip: new Node_("button"), modelchipq: new Node_("button") };
const document = { createElement: t => new Node_(t), createElementNS: (_ns, t) => new Node_(t), createTextNode: t => ({ text: t }),
  getElementById: id => byId[id] };
const window = {};
const ui = { modelWin: "hour", modelMachines: false, modelDetails: false };
let activePopup = "model", rendered = 0;
const render = () => { rendered++; };
const card = {}, isTouch = false;
eval(page.match(/^function el\(.*?^}/ms)[0] + "\n" + page.match(/^function replace\(.*?$/m)[0] + "\n" +
     page.slice(page.indexOf("// The learned model, for a user"), page.indexOf("// Hover cards (desktop)")) +
     "\nglobalThis.renderModelCard = renderModelCard; globalThis.renderModelChip = renderModelChip; globalThis.trendPath = trendPath;");
renderModelChip(snap);
const chip = byId.modelchip;
assert.equal(chip.hidden, false);
assert.equal(byId.modelchipq.hidden, false);
assert.equal(chip.className, "modelchip st-shadowing on");
assert.equal(byId.modelchipq.className, "modelchip st-shadowing on");
// Both buttons carry only the state dot and "Model" — no numbers on the button itself.
for (const btn of [chip, byId.modelchipq]) {
  assert.equal(btn.textContent, "Model");
  assert.equal(btn.children[0].className, "mdot");
  assert.ok(!/\d|%/.test(btn.textContent), btn.textContent);
  assert.ok(btn.title.startsWith("Shadowing: "));
}
// Without chip scores, both buttons stay hidden.
renderModelChip({ t: 0, queue: { model: { panel: { ...snap.queue.model.panel, chip: null } } } });
assert.equal(chip.hidden, true);
assert.equal(byId.modelchipq.hidden, true);
renderModelChip(snap);
renderModelCard(snap);
const body = byId.modelbody, nodes = body.all(), text = body.textContent;
// The chip numbers appear at the top of the Model card, right after the state row and before "How accurate".
const summaryNode = nodes.find(n => n.className.split(" ").includes("mchipsum"));
assert.ok(summaryNode, "Model card shows chip summary at its top");
assert.equal(summaryNode.className, "mchipsum st-shadowing");
assert.equal(summaryNode.children[0].className, "mdot");
assert.equal(summaryNode.textContent, "peak 79% · CPU 91% · time 82%");
const summarySecIdx = body.children.findIndex(c => c.className && c.className.split(" ").includes("msummary"));
const accSecIdx = body.children.findIndex(c => c.textContent && c.textContent.includes("How accurate"));
assert.ok(summarySecIdx > 0 && summarySecIdx < accSecIdx, `summary at ${summarySecIdx}, accuracy at ${accSecIdx}`);
for (const want of ["SHADOWING", "The model predicts every job; the default estimator still decides.", "Live since Dec 13 21:40",
                    "peak 79% · CPU 91% · time 82%",
                    "812 runs scored", "Peak memory", "0.21 GiB", "79%", "a little low", "over-reserves", "too low",
                    "Model is 2x closer than the default", "How it develops", "Trained on 52,426 runs from Dec 13 05:40 to now; moderato before Dec 13 01:03 left out.",
                    "Runs per machine: allegro 29,745 · moderato 22,681", "Training loss", "For developers", "weights steps"])
  assert.ok(text.includes(want), want);
// The bars: width the share, the verdict's colour class, the marker at 90% (CSS).
const bars = nodes.filter(n => n.className === "hbar");
assert.equal(bars.length, 6);
assert.equal(bars[0].children[0].attrs.style, "width:79.0%");
assert.deepEqual(nodes.filter(n => /^v-/.test(n.className)).map(n => n.className).slice(0, 2), ["v-fair", "v-over"]);
// The window selector: the day has no scores, its button is disabled; by machine behind one control.
const buttons = nodes.filter(n => n.tag === "button");
assert.equal(buttons[1].attrs.disabled, "disabled");
assert.ok(!text.includes("allegro (500 runs)"));
buttons.find(b => b.textContent.includes("By machine")).on.click();
assert.equal(ui.modelMachines, true);
renderModelCard(snap);
assert.ok(byId.modelbody.textContent.includes("allegro (500 runs)"));
// The trend lines: one path per series, broken where an hour has no runs.
const paths = byId.modelbody.all().filter(n => n.tag === "path");
assert.equal(paths.length, 3 * 2 + 1);  // model and default per metric, and the training loss
assert.match(paths[1].attrs.d, /^M10\.4 /);  // the model's peak: no run in the first hour
assert.equal((paths[1].attrs.d.match(/M/g) || []).length, 2);  // and a gap at the sixth
assert.equal(paths[0].attrs["stroke-dasharray"], "4 3");  // the default's line is dashed
// No raw form anywhere in the card, the developers' exact figures included: one number per cell.
const all = byId.modelbody.textContent;
assert.ok(all.includes("Model median error") && all.includes("Default within high"));
assert.ok(!/\||≤/.test(all), all);
assert.ok(!/\||≤/.test(chip.textContent + chip.title));
// Closed: nothing drawn.
activePopup = null;
renderModelCard(snap);
assert.equal(byId.modelbody.children.length, 0);
"""
        subprocess.run(["node", "-e", script, str(page), json.dumps(p), json.dumps(summary)], check=True)

    def test_page_url_for_a_browser(self) -> None:
        from dasteam.tui.web import page_url
        self.assertEqual(page_url("127.0.0.1", 8765), "http://localhost:8765/")
        self.assertEqual(page_url("0.0.0.0", 80), "http://localhost:80/")
        self.assertEqual(page_url("10.0.0.5", 9), "http://10.0.0.5:9/")

    def test_ui_settings(self) -> None:
        from dasteam.tui.web import DEFAULT_UI, ui_settings
        self.assertEqual(ui_settings({}), (DEFAULT_UI, []))
        ui, errors = ui_settings({"team": "Perf", "pr_links": {"verex": "graphite"}, "theme": "dark",
                                  "layout": {"top": ["queue", "bogus"], "right": ["team", "queue"], "middle": []}})
        self.assertEqual((ui["team"], ui["pr_links"], ui["theme"]), ("perf", {"verex": "graphite"}, "dark"))
        self.assertEqual(ui["layout"], {"top": ["queue"], "right": ["team"]})  # unknown and repeated sections dropped
        self.assertEqual(len(errors), 2)  # the unknown section and area
        ui, errors = ui_settings({"pr_links": "gitlab", "interval": "x"})
        self.assertEqual((ui["pr_links"], ui["interval"], len(errors)), ("github", 1.0, 2))
        self.assertEqual(ui_settings({"as": "Wolf"})[0]["as"], "Wolf")
        self.assertEqual(ui_settings({"as": "Wolf.web"})[0]["as"], None)  # not a sub-agent's name
        self.assertEqual(ui_settings({"as": "no spaces"})[0]["as"], None)

    def test_palette_settings(self) -> None:
        from dasteam.tui.web import ui_settings
        for name in ("default", "solarized", "nord", "contrast", "rose-pine", "dracula", "gruvbox", "everforest", "catppuccin", "tokyo-night"):
            ui, errors = ui_settings({"palette": name.upper()})
            self.assertEqual((ui["palette"], errors), (name, []))
        ui, errors = ui_settings({"palette": "sepia"})
        self.assertEqual(ui["palette"], "default")
        self.assertEqual(errors, ["[web] palette: one of default, solarized, nord, contrast, rose-pine, dracula, gruvbox, everforest, catppuccin, tokyo-night; using 'default'"])

    def test_terminal_depth_settings(self) -> None:
        from dasteam.tui.web import ui_settings
        ui, errors = ui_settings({"terminal_night": 12.5, "terminal_day": 75})
        self.assertEqual((ui["terminal_night"], ui["terminal_day"], errors), (12.5, 75.0, []))
        for key, default in (("terminal_night", 0), ("terminal_day", 0)):
            for valid in (0, 100, "37.5"):
                self.assertEqual(ui_settings({key: valid}), ({**ui_settings({})[0], key: float(valid)}, []))
            for invalid in (-0.1, 100.1, "dark", None, True, float("nan")):
                with self.subTest(key=key, invalid=invalid):
                    ui, errors = ui_settings({key: invalid})
                    self.assertEqual(ui[key], default)
                    self.assertEqual(errors, [f"[web] {key}: a number from 0 to 100; using {default}"])

    def test_terminal_tint_settings(self) -> None:
        from dasteam.tui.web import DEFAULT_UI, ui_settings
        for key in ("terminal_night_tint", "terminal_day_tint"):
            for valid in ("#abc", "#A1b2C3"):
                with self.subTest(key=key, valid=valid):
                    self.assertEqual(ui_settings({key: valid}), ({**DEFAULT_UI, key: valid}, []))
            for invalid in ("abc", "#ab", "#abcd", "#aabbccdd", "#ggg", "", None, True, 0):
                with self.subTest(key=key, invalid=invalid):
                    ui, errors = ui_settings({key: invalid})
                    default = DEFAULT_UI[key]
                    self.assertEqual(ui[key], default)
                    self.assertEqual(errors, [f"[web] {key}: a #rgb or #rrggbb colour; using {default!r}"])

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_terminal_settings_reach_the_computed_page_colour(self) -> None:
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const properties = new Map();
const declarations = new Map([...page.matchAll(/(--terminal-(?:day|night)(?:-tint)?):\s*([^;]+);/g)].map(m => [m[1], m[2]]));
const value = name => properties.get(name) ?? declarations.get(name);
const root = { dataset: { palette: "nord", theme: "dark" },
               style: { setProperty: (key, value) => properties.set(key, value) } };
const nodes = {};
const document = {
  documentElement: root,
  getElementById: id => nodes[id] || (nodes[id] = { hidden: false }),
  createElement: () => ({ style: {}, remove() {} }),
  body: { append() {} },
};
const ui = { topic: null }, memo = {};
let applied = "", appearanceTouched = true, ownTopic = true;
let activePopup = null, layoutHas = new Set();
const setPalette = () => {}, setPopup = () => {}, setText = () => {};
// A light-dark() or color-mix() custom property remains text until it is used as an element's color.
// Resolve var(--terminal-*-tint), including #rgb, just as the browser does before returning RGB.
function getComputedStyle(probe) {
  assert.equal(probe.style.color, "var(--term)");
  const night = root.dataset.theme === "dark";
  const background = night ? [46, 52, 64] : [229, 233, 240];
  const depth = parseFloat(value(night ? "--terminal-night" : "--terminal-day")) / 100;
  const hex = value(night ? "--terminal-night-tint" : "--terminal-day-tint");
  const digits = hex.slice(1);
  assert.ok(/^([0-9a-f]{3}|[0-9a-f]{6})$/i.test(digits));
  const expanded = digits.length === 3 ? [...digits].map(c => c + c).join("") : digits;
  const tint = [0, 2, 4].map(i => parseInt(expanded.slice(i, i + 2), 16));
  const channels = background.map((channel, i) => channel + (tint[i] - channel) * depth);
  return { color: `rgb(${channels.join(",")})` };
}
eval(pick("applySettings") + "\n" + pick("cssColor"));
applySettings({ theme: "dark", palette: "default", layout: {} });
assert.equal(properties.get("--terminal-night"), "0%");
assert.equal(properties.get("--terminal-day"), "0%");
assert.equal(cssColor("--term"), "#2e3440");
applySettings({ theme: "dark", palette: "default", terminal_night: 12.5, terminal_day: 20,
                terminal_night_tint: "#123", terminal_day_tint: "#a1b2c3", layout: {} });
assert.equal(properties.get("--terminal-night"), "12.5%");
assert.equal(properties.get("--terminal-day"), "20%");
assert.equal(properties.get("--terminal-night-tint"), "#123");
assert.equal(cssColor("--term"), "#2a323e");
appearanceTouched = true;
root.dataset.theme = "light";
applySettings({ theme: "light", palette: "default", terminal_night: 12.5, terminal_day: 37.5,
                terminal_night_tint: "#123", terminal_day_tint: "#a1b2c3", layout: {} });
assert.equal(properties.get("--terminal-day"), "37.5%");
assert.equal(properties.get("--terminal-day-tint"), "#a1b2c3");
assert.equal(cssColor("--term"), "#ccd4df");
"""
        subprocess.run(["node", "-e", script, str(page)], check=True)

    def test_settings_reach_the_page_and_reload(self) -> None:
        self.dash.next_payload(0, 5.0)
        self.assertEqual(json.loads(self.get("/api/snapshot")[1])["ui"]["pr_links"], "github")
        (self.home / "config.toml").write_text('[web]\nlisten = "127.0.0.1:0"\npr_links = "graphite"\ntheme = "dark"\npalette = "nord"\nterminal_night = 12.5\nterminal_day = 75\nterminal_night_tint = "#123"\nterminal_day_tint = "#a1b2c3"\n', encoding="utf-8")
        os.utime(self.home / "config.toml", (time.time() + 5, time.time() + 5))
        version, _ = self.dash.next_payload(self.dash.version, 5.0)
        version, _ = self.dash.next_payload(version, 5.0)
        ui = json.loads(self.get("/api/snapshot")[1])["ui"]
        self.assertEqual((ui["pr_links"], ui["theme"], ui["palette"], ui["errors"]), ("graphite", "dark", "nord", []))
        self.assertEqual((ui["terminal_night"], ui["terminal_day"]), (12.5, 75.0))
        self.assertEqual((ui["terminal_night_tint"], ui["terminal_day_tint"]), ("#123", "#a1b2c3"))
        self.assertNotIn("list_max", ui)  # no cut: Messages, Tasks and Alerts scroll in their cards

    def test_listen_spec(self) -> None:
        self.assertEqual(parse_listen("8765"), ("127.0.0.1", 8765))
        self.assertEqual(parse_listen("0.0.0.0:80"), ("0.0.0.0", 80))
        self.assertEqual(parse_listen("[::1]:9"), ("::1", 9))
        with self.assertRaises(UsageError):
            parse_listen("host")

    def test_snapshot_is_shared_data(self) -> None:
        snap = collect(self.store, self.cfg, HostSampler(), tasks=True, bodies=True)
        json.dumps(snap)  # plain data
        self.assertGreater(snap["host"]["disk_total_bytes"], 0)
        self.assertTrue(snap["host"]["disk_summary"].endswith(" free"))
        [job] = snap["jobs"]
        self.assertEqual((job["id"], job["ready"], job["running"]), ("j1", 1, 0))
        self.assertEqual([sh["kind"] for sh in job["shards"]], ["task"])  # build or task, from the manifest
        [msg] = snap["messages"]
        self.assertEqual((len(msg["body"]), msg["body_cut"]), (BODY_PREVIEW, True))
        self.assertIn("hello", msg["headline"])
        self.assertNotIn("body", collect(self.store, self.cfg, HostSampler())["messages"][0])

    def test_popup_data_task_messages_and_message_thread(self) -> None:
        """The detail popup's data: a task carries its messages; a message its header, its task and its thread."""
        task = self.store.add_task(topic="t1", title="fix it", owner="Priam", assigner="Priam", summary="s")
        note = self.store.send_message(sender="Priam", topic="t1", to=["Priam"], kind="result", subject="done", body="## ok", task_id=task["id"])
        reply = self.store.send_message(sender="Priam", topic="t1", to=["Priam"], kind="note", subject="re", body="more", reply_to=note["id"])
        card = json.loads(self.get(f"/api/task/{task['id']}")[1])
        self.assertEqual([(m["id"], m["kind"], m["body"]) for m in card["messages"]], [(note["id"], "result", "## ok")])
        full = json.loads(self.get(f"/api/message/{note['id']}")[1])
        self.assertEqual((full["subject"], full["kind"], full["task_id"], full["sender_disp"], full["to"]),
                         ("done", "result", task["id"], "Priam", ["Priam"]))
        self.assertEqual([m["id"] for m in full["thread"]], [reply["id"]])

    def test_task_messages_limit_total_and_index(self) -> None:
        task = self.store.add_task(topic="t1", title="busy", owner="Priam", assigner="Priam", summary="s")
        ids = [self.store.send_message(sender="Priam", topic="t1", to=["Priam"], kind="note", subject=f"n{i}", body="b",
                                       task_id=task["id"])["id"] for i in range(5)]
        got = self.store.task_messages(task_id=task["id"], limit=3)
        self.assertEqual(([m["id"] for m in got["messages"]], got["total"]), (ids[-3:], 5))  # the latest, oldest first
        self.assertEqual(self.store.task_messages(task_id=task["id"], limit=0), {"messages": [], "total": 5})
        self.assertEqual(self.store.task_messages(task_id=999), {"messages": [], "total": 0})
        card = json.loads(self.get(f"/api/task/{task['id']}")[1])
        self.assertEqual((len(card["messages"]), card["earlier_messages"]), (5, 0))
        with mock.patch("dasteam.tui.web.TASK_MESSAGES", 2):
            card = self.dash.task(task["id"])
        self.assertEqual(([m["id"] for m in card["messages"]], card["earlier_messages"]), (ids[-2:], 3))
        with self.store._tx(write=False) as conn:
            for sql in ("SELECT COUNT(*) FROM messages WHERE task_id = ?", "SELECT id FROM messages WHERE task_id = ? ORDER BY id DESC LIMIT ?"):
                plan = " ".join(r["detail"] for r in conn.execute("EXPLAIN QUERY PLAN " + sql, (task["id"], 3)[:sql.count("?")]).fetchall())
                self.assertIn("idx_messages_task", plan)
                self.assertNotIn("SCAN messages", plan)

    def test_a_running_server_keeps_its_page_when_the_checkout_moves(self) -> None:
        """The page and its files are those of the code that answers them, until a restart: the
        page of a newer checkout sent an old server an answer it refused (#6571)."""
        paths = ("/", "/static/xterm.js")
        before = [self.get(p) for p in paths]
        self.dash.refresh()
        version = json.loads(self.dash.payload)["page"]
        with mock.patch("dasteam.tui.web.page", return_value=b"a newer page"), \
                mock.patch("dasteam.tui.web.static", return_value=b"a newer file"):
            self.assertEqual([self.get(p) for p in paths], before)
            self.dash.refresh()
            self.assertEqual(json.loads(self.dash.payload)["page"], version)
            restarted = Dashboard(self.store, self.cfg)
            restarted.refresh()
        self.assertEqual(restarted.page, b"a newer page")
        self.assertNotEqual(json.loads(restarted.payload)["page"], version)  # open pages reload

    def test_page_snapshot_message_and_events(self) -> None:
        status, page = self.get("/")
        self.assertEqual(status, 200)
        self.assertIn(b"<title>dasteam</title>", page)
        self.assertLess(page.index(b'id="hostloadvalue"'), page.index(b'id="queuebtn"'))
        self.dash.next_payload(0, 5.0)  # the first snapshot is in
        status, body = self.get("/api/snapshot")
        self.assertEqual((status, json.loads(body)["jobs"][0]["label"]), (200, "build"))
        from dasteam.tui.web import page_version
        self.assertEqual(json.loads(body)["page"], page_version(page))  # an open page reloads when it changes
        status, body = self.get(f"/api/message/{self.msg['id']}")
        self.assertEqual((status, json.loads(body)["body"]), (200, self.long))
        self.assertEqual(self.get("/api/message/999")[0], 404)
        task = self.store.add_task(topic="t1", title="fix it", owner="Priam", assigner="Priam", summary="the whole story")
        for i in range(TASK_EVENTS + 2):
            self.store.update_task(task_id=task["id"], actor="Priam", summary=f"step {i}")
        status, body = self.get(f"/api/task/{task['id']}")
        card = json.loads(body)
        self.assertEqual((status, card["title"], len(card["events"])), (200, "fix it", TASK_EVENTS))
        self.assertEqual(card["earlier"], 3)  # created, then TASK_EVENTS + 2 changes
        self.assertEqual(self.get("/api/task/999")[0], 404)
        self.assertEqual(self.get("/nope")[0], 404)
        # A page elsewhere resolving its own name to this address gets nothing.
        self.assertEqual(self.get("/api/snapshot", host="evil.example")[0], 403)

        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", "/api/events", headers={"Host": "127.0.0.1"})
            r = conn.getresponse()
            self.assertEqual(r.getheader("Content-Type"), "text/event-stream")
            events = []
            while len(events) < 2:  # the current snapshot, then the next refresh
                line = r.fp.readline()
                if line.startswith(b"data: "):
                    events.append(json.loads(line[6:]))
            self.assertGreater(events[1]["t"], events[0]["t"])
            self.assertIn("messages", events[0])  # whole first, then only what changed
            self.assertNotIn("messages", events[1])
        finally:
            conn.close()

    def post(self, body: dict, token: str | None, origin: str | None = None, *,
             path: str = "/api/send") -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = {"Host": f"localhost:{self.port}", "Content-Type": "application/json"}
        if token is not None:
            headers["X-Dasteam-Token"] = token
        if origin is not None:
            headers["Origin"] = origin
        try:
            conn.request("POST", path, body=json.dumps(body), headers=headers)
            r = conn.getresponse()
            self.assertEqual(r.getheader("Connection"), "close")
            return r.status, json.loads(r.read() or b"{}")
        finally:
            conn.close()

    def test_remove_control_forwards_to_the_existing_bridge_path(self) -> None:
        with mock.patch.object(self.dash, "bridge_call", return_value=(200, {"name": "Ares"})) as call:
            status, res = self.post({"action": "remove", "fresh": False}, self.dash.token,
                                    path="/term/t1/Ares/control")
        self.assertEqual((status, res), (200, {"name": "Ares"}))
        call.assert_called_once_with("t1", "/control/Ares", {"action": "remove", "fresh": False}, timeout=60.0)
        with mock.patch.object(self.dash, "bridge_call", return_value=(400, {"error": "Ares has not retired"})) as call:
            status, res = self.post({"action": "remove"}, self.dash.token, path="/term/t1/Ares/control")
        self.assertEqual((status, res["error"]), (400, "Ares has not retired"))

    def test_close_waits_for_the_refresh_in_progress(self) -> None:
        # A refresh reads the store and config.toml in the home (opening the database creates its
        # files there). Held in progress when the dashboard is closed, it still writes into the home
        # afterwards; close() must not return before it has ended, or the home's removal races it
        # (OSError 39 'Directory not empty' in tearDown).
        entered, closed, finished = threading.Event(), threading.Event(), threading.Event()

        def held_refresh() -> None:
            entered.set()
            self.dash.stop.wait()  # the close has begun
            closed.wait(0.5)  # set once close() has returned: it must not return while this runs
            (self.home / "late-write").write_text("x", encoding="utf-8")
            finished.set()

        self.dash.refresh = held_refresh  # type: ignore[method-assign]
        self.dash.wake.set()
        self.assertTrue(entered.wait(5.0))
        self.dash.close()
        ended = finished.is_set()
        closed.set()
        self.assertTrue(ended, "close() returned while a refresh was still writing into the home")

    def test_mail_from_the_page(self) -> None:
        self.dash.next_payload(0, 5.0)
        snap = json.loads(self.get("/api/snapshot")[1])
        self.assertFalse(snap.get("mail"))  # no [web] as: no mail dialog
        self.assertEqual(self.post({"team": "t1", "text": "hi"}, token=snap["token"])[0], 400)
        (self.home / "config.toml").write_text('[web]\nlisten = "127.0.0.1:0"\nas = "Wolf"\n', encoding="utf-8")
        os.utime(self.home / "config.toml", (time.time() + 5, time.time() + 5))
        version, _ = self.dash.next_payload(self.dash.version, 5.0)
        self.dash.next_payload(version, 5.0)
        snap = json.loads(self.get("/api/snapshot")[1])
        token = snap["token"]
        self.assertEqual(snap["mail"], {"as": "Wolf", "messages": []})
        # Another site cannot send: it has no token, and its Origin is not this server.
        self.assertEqual(self.post({"team": "t1", "text": "hi"}, token=None)[0], 403)
        self.assertEqual(self.post({"team": "t1", "text": "hi"}, token=token, origin="https://evil.example")[0], 403)
        status, sent = self.post({"team": "t1", "text": "How is it going?\nDetails."}, token=token,
                                 origin=f"http://localhost:{self.port}")
        self.assertEqual((status, sent["topic"], sent["to"]), (200, "t1", ["Priam"]))  # the team's manager
        [m] = self.store.read_messages([sent["id"]])
        self.assertEqual((m["sender_disp"], m["subject"], m["body"]), ("Wolf", "How is it going?", "How is it going?\nDetails."))
        answer = self.store.send_message(sender="Priam", topic="t1", to=["Wolf"], kind="note", body="fine", reply_to=m["id"])
        # A refresh already in progress when the reply was sent can publish first.
        deadline = time.monotonic() + 5
        version = self.dash.version
        while True:
            mail = json.loads(self.get("/api/snapshot")[1])["mail"]["messages"]
            remaining = deadline - time.monotonic()
            if any(x["id"] == answer["id"] for x in mail) or remaining <= 0:
                break
            version, _ = self.dash.next_payload(version, remaining)
        self.assertEqual([x["id"] for x in mail], [m["id"], answer["id"]])  # both ways, oldest first
        status, sent = self.post({"text": "thanks", "reply_to": answer["id"]}, token=token)
        self.assertEqual((status, sent["to"]), (200, ["Priam"]))  # a reply goes to who wrote
        self.assertEqual(self.store.read_messages([sent["id"]])[0]["reply_to"], answer["id"])
        self.assertEqual(self.post({"text": "again", "reply_to": m["id"]}, token=token)[0], 400)  # own message
        self.store.join_session(session_id="h", agent="Hector", topics=["t1"])
        status, sent = self.post({"team": "t1", "to": "Hector", "text": "a question"}, token=token)
        self.assertEqual((status, sent["to"]), (200, ["Hector"]))  # a chosen member
        self.store.create_topic("t2")
        status, err = self.post({"team": "t2", "text": "anyone?"}, token=token)
        self.assertEqual((status, err["error"]), (400, "team t2 has no manager"))
        self.assertEqual(self.post({"team": "t1", "text": "  "}, token=token)[0], 400)

    def test_clear_alert_from_the_page(self) -> None:
        alert = self.store.create_alert(kind="host_low_mem", detail="low memory")
        other = self.store.create_alert(kind="listener_dead", detail="missing listener", topic="t1")
        self.dash.next_payload(0, 5.0)
        snap = json.loads(self.get("/api/snapshot")[1])
        self.assertFalse(snap.get("mail"))
        self.assertTrue(snap["can_clear_alerts"])
        path = "/api/alerts/resolve"
        request = {"id": alert["id"]}
        token = snap["token"]
        self.assertEqual(self.post(request, None, path=path)[0], 403)
        self.assertEqual(self.post(request, token, origin="https://evil.example", path=path)[0], 403)
        for invalid in (True, -1, str(alert["id"]), 2**63):
            self.assertEqual(self.post({"id": invalid}, token, path=path)[0], 400)
        self.assertEqual({a["id"] for a in self.store.list_alerts()}, {alert["id"], other["id"]})

        status, result = self.post(request, token, origin=f"http://localhost:{self.port}", path=path)
        self.assertEqual((status, result), (200, {"dismissed": True, "id": alert["id"]}))
        self.assertEqual([a["id"] for a in self.store.list_alerts()], [other["id"]])
        history = {a["id"]: a for a in self.store.list_alerts(open_only=False)}
        self.assertIsNotNone(history[alert["id"]]["resolved_at"])
        keyed = self.store.create_alert(kind="shard_stalled", detail="stalled", dedup_key="shard_stalled:j:s:1")
        version, _ = self.dash.next_payload(0, 5.0)
        self.assertEqual(self.post({"id": keyed["id"]}, token, origin=f"http://localhost:{self.port}", path=path)[0], 200)
        deadline = time.monotonic() + 10.0  # a refresh begun before the dismissal may still show it
        while keyed["id"] in {a["id"] for a in json.loads(self.get("/api/snapshot")[1])["alerts"]}:
            self.assertLess(time.monotonic(), deadline, "the dismissed alert stays on the page")
            version, _ = self.dash.next_payload(version, 5.0)
        self.assertIn(keyed["id"], {a["id"] for a in self.store.list_alerts()})  # hidden, though still open

    def test_pwa_assets_and_allowed_hosts(self) -> None:
        self.dash.next_payload(0, 5.0)
        st, body = self.get("/manifest.webmanifest")
        self.assertEqual(st, 200)
        manifest = json.loads(body)
        self.assertEqual(manifest["display"], "standalone")

        st, svg = self.get("/icon.svg")
        self.assertEqual(st, 200)
        self.assertIn(b"<svg", svg)

        st, png = self.get("/apple-touch-icon.png")
        self.assertEqual(st, 200)
        self.assertTrue(png.startswith(b"\x89PNG\r\n\x1a\n"))

        # Unlisted Tailscale host is rejected until [web] allowed_hosts allows it
        self.assertEqual(self.get("/api/snapshot", host="mac1.tail99.ts.net")[0], 403)
        (self.home / "config.toml").write_text(
            '[web]\nlisten = "127.0.0.1:0"\nas = "Wolf"\nallowed_hosts = ["*.ts.net", "box.local"]\n',
            encoding="utf-8",
        )
        os.utime(self.home / "config.toml", (time.time() + 10, time.time() + 10))
        version, _ = self.dash.next_payload(self.dash.version, 5.0)
        self.dash.next_payload(version, 5.0)

        self.assertEqual(self.get("/api/snapshot", host="mac1.tail99.ts.net")[0], 200)
        self.assertEqual(self.get("/api/snapshot", host="box.local")[0], 200)
        self.assertEqual(self.get("/api/snapshot", host="ts.net")[0], 403)  # wildcard requires subdomain
        self.assertEqual(self.get("/api/snapshot", host="evil.example")[0], 403)

        # POST /api/send accepts Origin from an allowed Tailscale hostname
        snap = json.loads(self.get("/api/snapshot")[1])
        st, sent = self.post(
            {"team": "t1", "text": "sent from iphone"},
            token=snap["token"],
            origin="https://mac1.tail99.ts.net",
        )
        self.assertEqual(st, 200)
        self.assertEqual(sent["topic"], "t1")


if __name__ == "__main__":
    unittest.main()
