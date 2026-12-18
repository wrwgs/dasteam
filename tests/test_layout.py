"""The dashboard's layout (docs/layout.md): the column count follows the page's width, sections are
placed by weight, a saved arrangement is used and repaired, the file panel is a column when the page
has room, and applying a plan moves only the sections whose column or position changed."""

from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"

# The page's pure layout functions, evaluated in Node.
PLAN = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
eval(["LAYOUT_SECTIONS", "LAYOUT_TEAM_TERMINALS", "LAYOUT_FILE_MIN", "layoutWeight", "layoutSpan", "layoutColSpan", "layoutCount"]
       .map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n") + "\n"
     + ["layoutNeed", "layoutFits", "layoutPlace", "layoutArrange", "layoutWidths", "layoutPlan"].map(fn).join("\n")
     + "\nglobalThis.L = { layoutPlan, LAYOUT_SECTIONS, LAYOUT_TEAM_TERMINALS, LAYOUT_GAP, LAYOUT_PAD };");
const sections = (...names) => names.map(name => ({ name, min: L.LAYOUT_SECTIONS[name][0], weight: L.LAYOUT_SECTIONS[name][1] }));
// Team as layoutSections gives it while the shown team is managed: with the terminals, first.
const TEAM_TERMINALS = { name: "team", min: L.LAYOUT_TEAM_TERMINALS[0], weight: L.LAYOUT_TEAM_TERMINALS[1], first: true };
const ALL = [TEAM_TERMINALS, ...sections("prs", "tasks", "queue", "alerts", "messages")];
const OTHERS = sections("team", "prs", "tasks", "queue", "alerts", "messages");
const TWO = { 2: { cols: [["team", "prs", "tasks"], ["queue", "alerts", "messages"]], fr: null } };  // [web] layout's default
const cols = p => p.cols.map(c => c.names);
const near = (a, b) => assert.ok(Math.abs(a - b) < 1e-6, `${a} != ${b}`);
// The widths fill the width the plan was made for, and no column is below its minimum.
const filled = p => {
  near(p.cols.reduce((w, c) => w + c.width, 0) + (p.cols.length - 1) * L.LAYOUT_GAP + L.LAYOUT_PAD, p.width);
  for (const c of p.cols) assert.ok(c.width >= c.min - 1e-6, JSON.stringify(c));
};
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestLayoutPlan(unittest.TestCase):
    def node(self, script: str) -> None:
        subprocess.run(["node", "-e", PLAN + script, str(PAGE)], check=True)

    def test_column_count_by_width(self) -> None:
        self.node(r"""
// Two columns from [web] layout (Team with the terminals in the first) once both minimums fit:
// 660 + 520, the gap and the padding.
assert.equal(L.layoutPlan(1225, ALL, TWO).n, 1);
let p = L.layoutPlan(1226, ALL, TWO);
assert.deepEqual(cols(p), [["team", "prs", "tasks"], ["queue", "alerts", "messages"]]);
filled(p);
// One column below that: the automatic order, Team with the terminals first.
assert.deepEqual(cols(L.layoutPlan(1000, ALL, TWO)), [["team", "prs", "tasks", "queue", "alerts", "messages"]]);
// Three columns: the Queue to the right of the terminals.
p = L.layoutPlan(1580, ALL, TWO);
assert.deepEqual(cols(p), [["team"], ["prs", "queue"], ["tasks", "alerts", "messages"]]);
filled(p);
// The automatic widths: each column its minimum, the rest by weight (5, 4, 4).
p = L.layoutPlan(1753, ALL, TWO);
assert.equal(p.n, 3);
const rest = 1753 - 32 - 28 - (660 + 520 + 340);
near(p.cols[0].width, 660 + rest * 5 / 13); near(p.cols[2].width, 340 + rest * 4 / 13);
// Wider still, more columns; at most one per section.
assert.equal(L.layoutPlan(1933, ALL, TWO).n, 3);
assert.equal(L.layoutPlan(1934, ALL, TWO).n, 4);
assert.equal(L.layoutPlan(5000, ALL, TWO).n, 6);
// Without the terminals two columns fit earlier; no sections: one empty column.
assert.equal(L.layoutPlan(1000, OTHERS, TWO).n, 2);
assert.deepEqual(cols(L.layoutPlan(1500, [], {})), [[]]);
// Without [web] layout's arrangement two columns are automatic too.
assert.deepEqual(cols(L.layoutPlan(1000, OTHERS, {})), [["team", "queue"], ["prs", "tasks", "alerts", "messages"]]);
""")

    def test_team_spans_two_columns_on_a_wide_page(self) -> None:
        self.node(r"""
// Team with the terminals as layoutSections gives it: with its span.
const SPAN = [{ ...TEAM_TERMINALS, span: L.LAYOUT_TEAM_TERMINALS[2] }, ...ALL.slice(1)];
const spans = p => p.cols.map(c => c.span);
// Team spans once two member columns fit in what it can take beside the others, which need one
// column: 2 * 660 + 14, then the Queue's 520, the gap and the padding. Below that, as without the span.
let p = L.layoutPlan(1899, SPAN, TWO);
assert.deepEqual(spans(p), [1, 1, 1]);
assert.deepEqual(cols(p), cols(L.layoutPlan(1899, ALL, TWO)));
p = L.layoutPlan(1900, SPAN, TWO);
assert.deepEqual(spans(p), [2, 1]);
assert.equal(p.n, 3);  // Team's column counts two
assert.deepEqual(cols(p), [["team"], ["prs", "tasks", "queue", "alerts", "messages"]]);
near(p.cols[0].width, 2 * 660 + 14);
filled(p);
// Wider, it keeps spanning, and the others take more columns as without it; all are placed.
p = L.layoutPlan(2254, SPAN, TWO);
assert.equal(p.n, 4);
assert.deepEqual(cols(p), [["team"], ["prs", "queue"], ["tasks", "alerts", "messages"]]);
filled(p);
p = L.layoutPlan(5000, SPAN, TWO);
assert.deepEqual(spans(p), [2, 1, 1, 1, 1, 1]);
assert.deepEqual(cols(p).flat().sort(), ["alerts", "messages", "prs", "queue", "tasks", "team"]);
// Narrow: one column as today; with [web] layout's two columns, two.
assert.deepEqual(spans(L.layoutPlan(1000, SPAN, TWO)), [1]);
assert.deepEqual(cols(L.layoutPlan(1300, SPAN, TWO)), TWO[2].cols);
// A saved arrangement with Team spanning counts its two: it is the one for three columns.
const saved = { 3: { cols: [["team"], ["queue", "prs", "tasks", "alerts", "messages"]], fr: [0.7, 0.3] } };
p = L.layoutPlan(2200, SPAN, saved);
assert.deepEqual(cols(p), saved[3].cols);
near(p.cols[0].width, (2200 - 32 - 14) * 0.7);
""")

    def test_the_users_column_count(self) -> None:
        self.node(r"""
// Without the user's count, the width's (ruling 5): four columns fit at 1934.
const three = { 3: { cols: [["team"], ["prs", "queue"], ["tasks", "alerts", "messages"]], fr: null } };
assert.equal(L.layoutPlan(1934, ALL, three).n, 4);
// The user's count is taken while it fits, though the width allows more (ruling 1).
let p = L.layoutPlan(1934, ALL, three, 3);
assert.deepEqual(cols(p), three[3].cols);
assert.equal(L.layoutPlan(5000, ALL, three, 3).n, 3);
// Narrower than it needs: the width's count with its own saved arrangement; the user's comes back
// when the width allows it again (ruling 4).
const both = { ...three, 2: { cols: [["team", "queue"], ["prs", "tasks", "alerts", "messages"]], fr: null } };
p = L.layoutPlan(1300, ALL, both, 3);
assert.deepEqual(cols(p), both[2].cols);
assert.deepEqual(cols(L.layoutPlan(1000, ALL, both, 3)), [["team", "prs", "tasks", "queue", "alerts", "messages"]]);
assert.deepEqual(cols(L.layoutPlan(1580, ALL, both, 3)), three[3].cols);
// Team spanning counts two: the user's three is Team spanning and one column, though four fit.
const SPAN = [{ ...TEAM_TERMINALS, span: L.LAYOUT_TEAM_TERMINALS[2] }, ...ALL.slice(1)];
const spanned = { 3: { cols: [["team"], ["prs", "tasks", "queue", "alerts", "messages"]], fr: null } };
assert.equal(L.layoutPlan(2300, SPAN, spanned).n, 4);
p = L.layoutPlan(2300, SPAN, spanned, 3);
assert.deepEqual([cols(p), p.cols.map(c => c.span)], [spanned[3].cols, [2, 1]]);
// The user's three without the span is taken as saved, where Team could span.
assert.deepEqual(cols(L.layoutPlan(2300, SPAN, three, 3)), three[3].cols);
""")

    def test_drops_remove_and_add_columns(self) -> None:
        subprocess.run(["node", "-e", PLAN + r"""
// The drag's targets on a small DOM: columns 400 px apart, sections 100 px apart; the page's
// layoutSave with its storage.
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null, removeItem: k => { delete stored[k]; } };
const rect = (left, top, w, h) => ({ left, top, right: left + w, bottom: top + h, width: w, height: h });
const secs = {};
const sec = name => secs[name] ||= { id: "sec-" + name, firstElementChild: { firstChild: { textContent: name } } };
const main = { children: [] };
const document = { querySelector: () => main, getElementById: id => secs[id.slice(4)] };
let layoutUpdate = () => {};
eval(["LAYOUT_SECTIONS", "LAYOUT_TEAM_TERMINALS", "LAYOUT_FILE_MIN", "layoutWeight", "layoutSpan", "layoutColSpan", "layoutCount", "layoutState"]
       .map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n") + "\n"
     + ["layoutNeed", "layoutFits", "layoutPlace", "layoutArrange", "layoutWidths", "layoutPlan", "layoutSave", "layoutTarget", "layoutResult",
        "layoutZone", "layoutDrop", "layoutTitle"].map(fn).join("\n")
     + "\nObject.assign(globalThis, { S: layoutState, plan: layoutPlan, save: layoutSave, target: layoutTarget, zone: layoutZone, drop: layoutDrop });");
// The page at `width` as the plan for it lays it out.
const show = width => {
  const p = S.plan = plan(width, OTHERS, S.saved, S.saved[S.count] ? S.count : 0);
  main.children = p.cols.map((c, i) => ({ getBoundingClientRect: () => rect(i * 400, 0, 390, 1000),
    lastElementChild: { getBoundingClientRect: () => rect(i * 400, 0, 390, 1000),
      children: c.names.map((n, j) => Object.assign(sec(n), { getBoundingClientRect: () => rect(i * 400, j * 100, 390, 90) })) } }));
  main.getBoundingClientRect = () => rect(0, 0, p.cols.length * 400 + 16, 1000);
  return cols(p);
};
const drag = name => ({ sec: sec(name), title: name });
S.saved = { 3: { cols: [["team", "prs"], ["queue"], ["tasks", "alerts", "messages"]], fr: [0.3, 0.3, 0.4] } };
S.count = 3;
assert.deepEqual(show(1600), S.saved[3].cols);
// Ruling 2: the Queue, alone in its column, dropped below the Prs: its column is removed, the one
// to its right shifts left keeping its fraction, and the result is saved for two columns, the user's.
let d = drag("queue"), t = target(d, 100, 950);
assert.deepEqual([t.cols, t.why, t.n], [[["team", "prs", "queue"], ["tasks", "alerts", "messages"]], "", 2]);
near(t.fr[0], 0.3 / 0.7);
drop(t);
assert.deepEqual(S.saved[2].cols, t.cols);
assert.deepEqual([S.count, stored["dasteam-layout-count"]], [2, "2"]);
assert.deepEqual(JSON.parse(stored["dasteam-layout"])[2].cols, t.cols);
assert.deepEqual(show(1600), t.cols);  // two columns, though three fit
// Ruling 3: one more column fits, so the zone at the right edge is there; Messages dropped in it
// makes a third column, the user's count again.
d = drag("messages"); d.zone = zone(d);
assert.ok(d.zone);
assert.equal(d.zone.left, 2 * 400 + 16 - 32);
t = target(d, 800, 300);
assert.deepEqual([t.zone, t.cols, t.n, t.why], [true, [["team", "prs", "queue"], ["tasks", "alerts"], ["messages"]], 3, ""]);
assert.equal(target(d, 700, 300).zone, undefined);  // left of the zone: the last column
drop(t);
assert.equal(S.count, 3);
assert.deepEqual(show(1600), t.cols);
// Where one more column does not fit, there is no zone.
assert.deepEqual(show(1200), [["team", "prs", "queue"], ["tasks", "alerts", "messages"]]);  // the width's two
assert.equal(zone(drag("alerts")), null);
// Ruling 4: a change at a count the width forced is saved for that count, and the user's three
// comes back with the width.
t = target(drag("alerts"), 100, 950);
drop(t);
assert.deepEqual(S.saved[2].cols, [["team", "prs", "queue", "alerts"], ["tasks", "messages"]]);
assert.equal(S.count, 3);
assert.deepEqual(show(1600), [["team", "prs", "queue"], ["tasks", "alerts"], ["messages"]]);
// Reset layout of the user's count: the width's count again.
save(3, null);
assert.deepEqual([S.count, stored["dasteam-layout-count"]], [0, undefined]);
""", str(PAGE)], check=True)

    def test_saved_arrangements_and_their_repair(self) -> None:
        self.node(r"""
// A saved arrangement for three columns, with fractions; Team with the terminals, which it lacks,
// goes first in the first column, and a column below its minimum is held there while the others
// share the rest.
const saved = { 3: { cols: [["prs"], ["queue"], ["tasks", "alerts", "messages"]], fr: [0.2, 0.5, 0.3] } };
let p = L.layoutPlan(1700, ALL, { ...TWO, ...saved });
assert.deepEqual(cols(p), [["team", "prs"], ["queue"], ["tasks", "alerts", "messages"]]);
const avail = 1700 - 32 - 28;
near(p.cols[0].width, 660); near(p.cols[1].width, (avail - 660) * 0.5 / 0.8); near(p.cols[2].width, (avail - 660) * 0.3 / 0.8);
filled(p);
// A count whose saved arrangement does not fit is not taken: these four columns need 1754.
const four = { 4: { cols: [["team", "queue"], ["prs"], ["tasks"], ["alerts", "messages"]] } };
assert.equal(L.layoutPlan(1753, ALL, four).n, 3);
assert.equal(L.layoutPlan(1754, ALL, four).n, 4);
// Sections not shown (and names it does not know, such as the former Terminals) are left out;
// those it lacks are added to the lightest column that is wide enough.
p = L.layoutPlan(1100, OTHERS, { 2: { cols: [["terminals", "team", "prs", "bogus"], ["queue", "messages"]], fr: null } });
assert.deepEqual(cols(p), [["team", "prs", "tasks", "alerts"], ["queue", "messages"]]);
// A saved arrangement that leaves a column empty is not used: the automatic one is.
p = L.layoutPlan(1100, OTHERS, { 2: { cols: [["terminals"], ["team", "prs", "tasks", "queue", "alerts", "messages"]], fr: [0.5, 0.5] } });
assert.deepEqual(cols(p), cols(L.layoutPlan(1100, OTHERS, {})));
assert.equal(p.fr, null);
// A saved arrangement for another count is not used for this one.
assert.deepEqual(cols(L.layoutPlan(1100, OTHERS, { 3: saved[3] })), cols(L.layoutPlan(1100, OTHERS, {})));
""")

    def test_the_file_panel_column(self) -> None:
        self.node(r"""
const file = { name: "file", min: 600, weight: 0 };
// Room for the sections in at least one column beside it: the panel is the last column, and the
// sections are laid out in the rest of the width.
let p = L.layoutPlan(2000, [...ALL, file], TWO);
assert.equal(p.file, "column");
assert.equal(p.width, 1400);
assert.deepEqual(cols(p), cols(L.layoutPlan(1400, ALL, TWO)));
filled(p);
// Less room than one column needs (Team with the terminals alone needs 692): still a column, so the terminal
// stays visible beside it; the sections take one column, narrower than their minimum.
p = L.layoutPlan(1250, [...ALL, file], TWO);
assert.equal(p.file, "column");
assert.equal(p.width, 650);
assert.equal(p.n, 1);
assert.deepEqual(cols(p), cols(L.layoutPlan(650, ALL, TWO)));
assert.equal(L.layoutPlan(1250, ALL, TWO).file, null);
""")

    def test_apply_moves_only_changed_sections(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
// A minimal DOM that counts every move of a node that already has a parent, by its id.
const moved = [];
class Node {
  constructor(tag, id) { this.tag = tag; this.id = id || ""; this.children = []; this.parentNode = null; this.hidden = false; this.style = {}; this.className = ""; }
  get firstElementChild() { return this.children[0] || null; }
  get lastElementChild() { return this.children[this.children.length - 1] || null; }
  detach() { if (this.parentNode) { this.parentNode.children = this.parentNode.children.filter(x => x !== this); moved.push(this.id); } }
  append(...kids) { for (const k of kids) { k.detach(); k.parentNode = this; this.children.push(k); } }
  insertBefore(k, ref) { k.detach(); k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k); }
  remove() { this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; }
}
const main = new Node("main"), hidden = new Node("div", "area-hidden"), reset = new Node("button", "layoutreset");
const secs = {};
for (const n of ["team", "prs", "tasks", "queue", "alerts", "messages"]) secs["sec-" + n] = new Node("section", "sec-" + n);
const el = (tag, attrs, ...kids) => { const n = new Node(tag); n.className = attrs.class; n.append(...kids); return n; };
const document = { querySelector: () => main, getElementById: id => secs[id] || { "area-hidden": hidden, layoutreset: reset }[id],
                   body: { classList: { on: new Set(), toggle(c, v) { v ? this.on.add(c) : this.on.delete(c); } } } };
const spans = [], rosterSpan = k => spans.push(k);  // the Team section's member columns, from each plan applied
eval(pick(/^const layoutState = .*$/m) + "\n" + ["layoutOrder", "layoutColumn", "applyLayout"].map(
  n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n") + "\nglobalThis.apply = applyLayout; globalThis.layoutState = layoutState;");
const plan = (...cs) => ({ n: cs.length, file: null, fr: null, cols: cs.map(names => ({ names, min: 0, weight: 1, width: 100 })) });
const shape = () => main.children.map(w => w.lastElementChild.children.map(s => s.id.slice(4)));
// The first plan builds the columns: one column grows to three.
const first = main; first.append(el("div", { class: "lcol" }, el("div", { class: "colgrip" }), el("div", { class: "col" })));
first.children[0].lastElementChild.append(...Object.values(secs));
moved.length = 0;
apply(plan(["team", "messages"], ["prs", "queue"], ["tasks", "alerts"]));
assert.deepEqual(shape(), [["team", "messages"], ["prs", "queue"], ["tasks", "alerts"]]);
assert.ok(!moved.includes("sec-team"), moved.join());
// Only the last column's grip is hidden; each column's width is its flex grow.
assert.deepEqual(main.children.map(w => w.firstElementChild.hidden), [false, false, true]);
assert.equal(main.children[1].style.flex, "100 1 0px");
// The same plan again moves nothing.
moved.length = 0;
apply(plan(["team", "messages"], ["prs", "queue"], ["tasks", "alerts"]));
assert.deepEqual(moved, []);
// One section to another column, or to another place in its own: only it moves.
apply(plan(["team", "messages", "alerts"], ["prs", "queue"], ["tasks"]));
assert.deepEqual(moved, ["sec-alerts"]);
moved.length = 0;
apply(plan(["messages", "alerts", "team"], ["prs", "queue"], ["tasks"]));
assert.deepEqual(moved, ["sec-team"]);
// Fewer columns: the sections of the removed one move, the column goes; a section not shown waits
// in the hidden area; the file panel's column narrows the page.
moved.length = 0;
apply({ ...plan(["messages", "alerts", "team", "tasks"], ["prs"]), file: "column" });
assert.deepEqual(shape(), [["messages", "alerts", "team", "tasks"], ["prs"]]);
assert.deepEqual(hidden.children.map(s => s.id), ["sec-queue"]);
assert.deepEqual(moved.sort(), ["sec-queue", "sec-tasks"]);
assert.ok(document.body.classList.on.has("filecol"));
// The Reset button shows while this count has a saved arrangement.
assert.equal(reset.hidden, true);
layoutState.saved[2] = { cols: [], fr: null };
apply(plan(["messages", "alerts", "team", "tasks"], ["prs"]));
assert.equal(reset.hidden, false);
""", str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
