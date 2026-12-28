# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The dashboard's palette (docs/dashboard.md, "The palette"): Team is the only card the page always has; every
other card of the default set has an x that closes it and a button in the palette, at the top of the Team
card, that adds it again, dragged to a line or clicked. A record saved before the palette is used as it is.
The team tree's buttons drag their cards too."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
CARDS = {"queue": "Queue", "machines": "Machines", "prs": "Pull requests", "messages": "Messages", "tasks": "Tasks", "alerts": "Alerts"}

# The page's functions of the record, evaluated in Node.
MODEL = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
const konst = name => pick(new RegExp("^const " + name + " = .*$", "m"));
eval(["CARD_MIN", "cardMin", "cardOwn", "LAYOUT_COL_W", "LAYOUT_DEFAULT", "LAYOUT_PLACED", "layoutCopy", "layoutColMin", "layoutColWidth", "CARD_PALETTE", "layoutClosed"].map(n => konst(n).replace("const", "var")).join("\n") + "\n"
     + ["layoutTidy", "layoutFind", "layoutDefault", "layoutHide", "layoutShow", "layoutOnPage", "layoutPage", "layoutReconcile", "layoutMove", "layoutInsertColumn", "layoutAddColumn", "layoutMoveColumn", "layoutOpen",
        "layoutReset", "layoutLoad", "layoutClose", "layoutPlace", "layoutPlaceDefault", "paletteButtons"].map(fn).join("\n")
     + "\nglobalThis.L = { layoutDefault, layoutReconcile, layoutMove, layoutAddColumn, layoutMoveColumn, layoutOpen, layoutReset, layoutLoad, layoutClose, layoutPlace, layoutPlaceDefault, paletteButtons, layoutPage, CARD_PALETTE };");
const ALL = ["team", "queue", "machines", "prs", "messages", "tasks", "alerts"], HAS = new Set(ALL);
const cols = rec => rec.cols.map(c => c.cards.map(x => x.id));
const flat = () => 0;
// An arrangement in two columns that share the page's width: what the tests below change.
const twoColumns = (shown, width) => {
  const cols = [["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"]].map(ids => ids.filter(id => shown.includes(id))).filter(ids => ids.length);
  const room = width - 32 - (cols.length - 1) * 14, n = cols.length;
  return { v: 2, next: n, places: {}, open: [], cols: cols.map((ids, i) => ({ id: i, w: Math.max(340, Math.floor(room / n) + (i < room % n ? 1 : 0)), cards: ids.map(id => ({ id, h: null })) })) };
};
// The cards the page shows of a record: those named, less the closed ones (layoutShown).
const shown = rec => ALL.filter(id => !(rec.closed || []).includes(id));
const settle = rec => L.layoutReconcile(rec, shown(rec), flat);
"""

# A small page for the functions that drag and draw: a window that keeps its listeners, and elements with
# a rectangle, a class list, a style and attributes.
DOM = MODEL + r"""
const listeners = [];
const window = { addEventListener: (k, f, o) => listeners.push([k, f, o]),
                 removeEventListener: (k, f) => { const i = listeners.findIndex(l => l[0] === k && l[1] === f); if (i >= 0) listeners.splice(i, 1); } };
const fire = (k, e = {}) => { const ev = { type: k, pointerId: 1, preventDefault() { this.prevented = true; }, stopPropagation() { this.stopped = true; }, ...e };
                              for (const l of listeners.filter(l => l[0] === k)) { l[1](ev); if (l[2] && l[2].once) window.removeEventListener(k, l[1]); } return ev; };
let mutations = 0;
class Node {
  constructor(tag, rect) { this.tag = tag; this.children = []; this.parentNode = null; this.hidden = false; this.style = {}; this.attrs = {}; this.dataset = {}; this.title = "";
    this.on = {}; this.rect = rect || { left: 0, top: 0, width: 0, height: 0 }; const set = this.classes = new Set();
    this.classList = { add: (...c) => c.forEach(x => set.add(x)), remove: (...c) => c.forEach(x => set.delete(x)), contains: c => set.has(c), toggle: (c, v) => { v ? set.add(c) : set.delete(c); } }; }
  getBoundingClientRect() { const r = this.rect; return { ...r, right: r.left + r.width, bottom: r.top + r.height }; }
  append(...kids) { for (const k of kids) { k.remove(); k.parentNode = this; this.children.push(k); mutations++; } }
  insertBefore(k, ref) { k.remove(); k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k); mutations++; }
  remove() { if (this.parentNode) { this.parentNode.children = this.parentNode.children.filter(x => x !== this); mutations++; } this.parentNode = null; }
  replaceChildren(...kids) { this.children = kids; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k] ?? null; }
  addEventListener(k, f) { this.on[k] = f; }
  focus() { document.activeElement = this; }
  scrollIntoView() { this.scrolled = true; }
  get offsetWidth() { return 70; }
}
const el = (tag, attrs, ...kids) => { const n = new Node(tag); for (const [k, v] of Object.entries(attrs || {})) {
  if (k === "class") v.split(" ").forEach(c => n.classList.add(c)); else if (k === "text") n.text = v; else if (k.startsWith("on")) n.on[k.slice(2)] = v; else n.setAttribute(k, v); }
  n.append(...kids.filter(Boolean)); return n; };
const cardGlyph = name => Object.assign(new Node("svg"), { glyph: name });
// The page: two columns that fill a window 1280 px wide (16 px beside them), under a header 70 px high.
const main = new Node("main", { left: 0, top: 70, width: 1280, height: 800 }), header = new Node("header", { left: 0, top: 0, width: 1280, height: 70 });
const card = (id, left, top, height) => Object.assign(new Node("section", { left, top, width: 617, height }), { _cardId: id });
const column = (id, left, cards) => { const w = new Node("div", { left, top: 84, width: 617, height: 600 }); w._col = id; w._box = new Node("div", w.rect); w._box.append(...cards); main.append(w); return w; };
const team = card("team", 16, 84, 300), machines = card("machines", 16, 398, 200), messages = card("messages", 647, 84, 100), alerts = card("alerts", 647, 198, 100);
column(0, 16, [team, machines]); column(1, 647, [messages, alerts]);
const ids = { layoutline: new Node("div"), dragchip: new Node("div"), cardpalette: new Node("div") };
ids.layoutline.hidden = ids.dragchip.hidden = true;
const document = { body: new Node("body"), documentElement: { clientWidth: 1280 }, activeElement: null, querySelector: q => (q === "header" ? header : main), getElementById: id => ids[id] || null };
document.body.clientWidth = 1280;
const innerHeight = 900;
let narrow = false;
const narrowLayout = () => narrow, setTimeout = f => { timers.push(f); }, timers = [];
const layoutState = { key: null, rec: null, saved: null, drag: null, pending: new Map() };
eval(["LAYOUT_EDGE", "BUTTON_DRAG_PX"].map(n => konst(n).replace("const", "var")).join("\n") + "\n" + ["layoutTarget", "layoutDragShow"].map(fn).join("\n"));
const press = (x, y, extra = {}) => ({ button: 0, pointerType: "mouse", pointerId: 1, clientX: x, clientY: y, ...extra });
const at = (x, y) => ({ clientX: x, clientY: y });
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestCardPalette(unittest.TestCase):
    def node(self, script: str, prelude: str = MODEL) -> None:
        subprocess.run(["node", "-e", prelude + script, str(PAGE)], check=True)

    def test_a_saved_layout_loads_unchanged(self) -> None:
        self.node(r"""
// Records as a browser saved them before the palette: the default, and one the user arranged (cards
// moved and sized, a column added, a terminal card open, a card `[web] layout` did not name remembered).
const before = [
  twoColumns(ALL, 1600),
  { v: 2, next: 5, places: { prs: { col: 0, at: 2, h: 310 } }, open: ["term:t/ada"],
    cols: [{ id: 0, w: 700, cards: [{ id: "alerts", h: null }, { id: "team", h: 420 }, { id: "term:t/ada", h: 500 }] },
           { id: 3, w: 520, cards: [{ id: "queue", h: 260 }, { id: "machines", h: null }] },
           { id: 4, w: 340, cards: [{ id: "tasks", h: null }, { id: "messages", h: 333 }] }] },
];
for (const rec of before) {
  const text = JSON.stringify(rec), loaded = L.layoutLoad(text);
  // The record is the same to the byte: nothing is added, nothing is removed, nothing moves.
  assert.equal(JSON.stringify(loaded), text);
  assert.ok(!("closed" in loaded));
  // Every card the record places is still shown, and its palette button says so.
  assert.ok(L.paletteButtons(loaded, HAS).every(b => b.placed));
}
// The page's first pass over it (layoutReconcile, with the cards it showed then) leaves it as it is.
const shownThen = ["team", "queue", "machines", "messages", "tasks", "alerts", "term:t/ada"];
assert.equal(JSON.stringify(L.layoutReconcile(L.layoutLoad(JSON.stringify(before[1])), shownThen, flat)), JSON.stringify(before[1]));
assert.equal(JSON.stringify(settle(L.layoutLoad(JSON.stringify(before[0])))), JSON.stringify(before[0]));
""")

    def test_closing_a_card_takes_it_off_and_forgets_its_place(self) -> None:
        self.node(r"""
let rec = twoColumns(ALL, 1600);
rec.cols[0].cards[1].h = 444;  // Queue, sized
rec = L.layoutClose(rec, "queue");
assert.deepEqual(cols(rec), [["team", "machines", "prs"], ["messages", "tasks", "alerts"]]);
assert.deepEqual([rec.closed, rec.places], [["queue"], {}]);  // no last place: it is forgotten
// The page does not bring it back: it is not among the cards shown.
assert.deepEqual(cols(settle(rec)), [["team", "machines", "prs"], ["messages", "tasks", "alerts"]]);
// Its palette button is enabled again, the others are not.
assert.deepEqual(L.paletteButtons(rec, HAS).filter(b => !b.placed).map(b => b.id), ["queue"]);
// The record keeps it over a reload.
assert.deepEqual(L.layoutLoad(JSON.stringify(rec)), rec);
// A column its last card leaves goes at once.
for (const id of ["messages", "tasks", "alerts"]) rec = L.layoutClose(rec, id);
assert.deepEqual([cols(rec), rec.closed], [[["team", "machines", "prs"]], ["queue", "messages", "tasks", "alerts"]]);
// A card hidden by `[web] layout` and then closed has no last place either.
rec = L.layoutReconcile(twoColumns(ALL, 1600), ALL.filter(id => id !== "prs"), flat);
assert.ok(rec.places.prs);
assert.deepEqual(L.layoutClose(rec, "prs").places, {});
// A saved record names as closed only palette cards that are not placed.
const odd = L.layoutLoad(JSON.stringify({ ...twoColumns(ALL, 1600), closed: ["team", "queue", "nope", "term:t/ada"] }));
assert.ok(!("closed" in odd));
""")

    def test_a_card_dropped_at_a_line_lands_there(self) -> None:
        self.node(r"""
let rec = L.layoutClose(L.layoutClose(twoColumns(ALL, 1600), "queue"), "tasks");
// In a column, at the place of the line: before the card at that position among those on the page.
rec = L.layoutPlace(rec, "queue", 1, 1, shown(rec));
assert.deepEqual(cols(rec), [["team", "machines", "prs"], ["messages", "queue", "alerts"]]);
assert.deepEqual(rec.closed, ["tasks"]);
assert.deepEqual(rec.cols[1].cards[1], { id: "queue", h: null });
// After the column's last card.
rec = L.layoutPlace(rec, "tasks", 0, 9, shown(rec));
assert.deepEqual(cols(rec), [["team", "machines", "prs", "tasks"], ["messages", "queue", "alerts"]]);
assert.ok(!("closed" in rec));  // none is closed: the record has no such field again
// At the page's right edge: a new column at the right end, a new column's width.
rec = L.layoutPlace(L.layoutClose(rec, "alerts"), "alerts", null, 0, shown(rec));
assert.deepEqual([cols(rec), rec.cols[2].id, rec.cols[2].w, rec.next], [[["team", "machines", "prs", "tasks"], ["messages", "queue"], ["alerts"]], 2, null, 3]);
// At a gap between columns, or the left edge: a new column there, with the card.
const three = L.layoutPlace(rec, "queue", { before: 2 }, 0, shown(rec));
assert.deepEqual([cols(three), three.cols.map(c => c.id)], [[["team", "machines", "prs", "tasks"], ["messages"], ["queue"], ["alerts"]], [0, 1, 3, 2]]);
assert.deepEqual(cols(L.layoutPlace(rec, "queue", { before: 0 }, 0, shown(rec))), [["queue"], ["team", "machines", "prs", "tasks"], ["messages"], ["alerts"]]);
// The only card of a column takes its column along, with its width; beside its own column nothing changes.
const alone = L.layoutPlace(rec, "alerts", { before: 1 }, 0, shown(rec));
assert.deepEqual([cols(alone), alone.cols.map(c => c.id), alone.next], [[["team", "machines", "prs", "tasks"], ["alerts"], ["messages", "queue"]], [0, 2, 1], 3]);
for (const gap of [{ before: 2 }, null]) assert.deepEqual(L.layoutPlace(rec, "alerts", gap, 0, shown(rec)), rec);
// The column right of the gap went meanwhile: nothing changes.
assert.deepEqual(L.layoutPlace(rec, "queue", { before: 77 }, 0, shown(rec)), rec);
// A card on the page moves to the line (a member's open terminal card), from a column it leaves empty too.
rec = L.layoutPlace(rec, "alerts", 1, 0, shown(rec));
assert.deepEqual(cols(rec), [["team", "machines", "prs", "tasks"], ["alerts", "messages", "queue"]]);
// The position counts the cards on the page: an open terminal card of a team not shown is passed over.
rec = L.layoutReconcile(L.layoutOpen(rec, "term:t/ada", true), [...shown(rec), "term:t/ada"], flat);
assert.deepEqual(cols(rec)[0], ["team", "term:t/ada", "machines", "prs", "tasks"]);
rec = L.layoutPlace(rec, "queue", 0, 1, shown(rec));
assert.deepEqual(cols(rec)[0], ["team", "term:t/ada", "queue", "machines", "prs", "tasks"]);
// A terminal card that was open before comes at its last height.
let t = L.layoutReconcile(L.layoutOpen(rec, "term:t/ada", false), shown(rec), flat);
t.places["term:t/ada"].h = 512;
t = L.layoutPlace(L.layoutOpen(t, "term:t/ada", true), "term:t/ada", 1, 0, [...shown(t), "term:t/ada"]);
assert.deepEqual([t.cols[1].cards[0], t.places], [{ id: "term:t/ada", h: 512 }, {}]);
// The column went while the card was on its way: nothing changes.
const closed = L.layoutClose(rec, "machines");
assert.deepEqual(L.layoutPlace(closed, "machines", 77, 0, shown(closed)), closed);
""")

    def test_a_click_adds_the_card_right_of_the_team_card(self) -> None:
        self.node(r"""
let rec = L.layoutClose(twoColumns(ALL, 1600), "prs");
// On top of the column right of the Team card's column.
rec = L.layoutPlaceDefault(rec, "prs", shown(rec));
assert.deepEqual(cols(rec), [["team", "queue", "machines"], ["prs", "messages", "tasks", "alerts"]]);
// Team in the last column: a new column at the right end.
rec = L.layoutMove(rec, "team", 1, 0);
rec = L.layoutClose(rec, "queue");
rec = L.layoutPlaceDefault(rec, "queue", shown(rec));
assert.deepEqual(cols(rec), [["machines"], ["team", "prs", "messages", "tasks", "alerts"], ["queue"]]);
// The column right of it on the page: one that holds only a terminal card of a team not shown is passed over.
rec = twoColumns(ALL, 1600);
rec.cols.splice(1, 0, { id: 7, w: 660, cards: [{ id: "term:other/bob", h: null }] });
rec.open = ["term:other/bob"]; rec.next = 8;
rec = L.layoutClose(rec, "tasks");
rec = L.layoutPlaceDefault(rec, "tasks", shown(rec));
assert.deepEqual(cols(rec), [["team", "queue", "machines", "prs"], ["term:other/bob"], ["tasks", "messages", "alerts"]]);
// Team alone on the page: a new column.
rec = twoColumns(["team"], 1600);
rec.closed = ["queue"];
assert.deepEqual(cols(L.layoutPlaceDefault(rec, "queue", ["team"])), [["team"], ["queue"]]);
""")

    def test_reset_layout_leaves_the_team_card(self) -> None:
        self.node(r"""
let rec = L.layoutClose(L.layoutClose(twoColumns(ALL, 1600), "queue"), "alerts");
rec = L.layoutReset(rec, ALL, 1600, flat);
assert.deepEqual([cols(rec), rec.closed], [[["team"]], [...ALL.slice(1), "tokens"]]);
assert.deepEqual(L.paletteButtons(rec, HAS).map(b => b.placed), ALL.slice(1).map(() => false), "every button adds its card");
assert.deepEqual(cols(L.layoutPlaceDefault(rec, "queue", ["team"])), [["team"], ["queue"]]);
// The button asks with every card the settings name, not only those shown now.
assert.ok(pick(/^document\.getElementById\("layoutreset"\)\.addEventListener.*$/m).includes("layoutReset(r, layoutShown({ ...r, closed: [] }),"));
""")

    def test_the_palette_has_a_button_per_card_the_settings_name(self) -> None:
        self.node(r"""
// In the palette's order, with the card's name; Team has none.
assert.deepEqual(L.CARD_PALETTE, [["queue", "Queue"], ["machines", "Machines"], ["prs", "Pull requests"], ["messages", "Messages"], ["tasks", "Tasks"], ["alerts", "Alerts"], ["tokens", "Tokens"]]);
const rec = L.layoutClose(twoColumns(ALL, 1600), "tasks");
assert.deepEqual(L.paletteButtons(rec, new Set(["team", "queue", "tasks", "alerts"])),
                 [{ id: "queue", name: "Queue", placed: true }, { id: "tasks", name: "Tasks", placed: false }, { id: "alerts", name: "Alerts", placed: true }]);
""")

    def test_the_palette_shows_what_is_on_the_canvas_and_adds_on_a_click(self) -> None:
        self.node(r"""
const layoutHas = new Set(ALL), sections = Object.fromEntries(ALL.map(id => [id, new Node("section")]));
const cardNode = id => sections[id];
let rec = L.layoutClose(twoColumns(ALL, 1600), "tasks"), updates = 0;
const layoutRec = () => rec, layoutShown = shown, layoutChange = f => { rec = f(rec); updates++; paletteRender(); };
const setChildren = (box, nodes) => { box.children = nodes; };
let dragged = null;
const cardButtonDrag = (ev, spec) => { dragged = spec; };
eval(konst("paletteNodes") + "\n" + konst("paletteHas") + "\n" + ["paletteRender", "paletteAdd", "palettePress", "cardClose"].map(fn).join("\n"));
paletteRender();
const box = ids.cardpalette, by = id => box.children.find(b => b.dataset.paletteCard === id);
assert.deepEqual(box.children.map(b => b.dataset.paletteCard), ["queue", "machines", "prs", "messages", "tasks", "alerts"]);
// Every button is a button with its card's glyph, a title and the same aria-label; no text.
for (const b of box.children) {
  assert.deepEqual([b.tag, b.getAttribute("type"), b.children[0].glyph, b.text], ["button", "button", b.dataset.paletteCard, undefined]);
  assert.equal(b.getAttribute("aria-label"), b.title);
}
// On the canvas: disabled for every reader, with a dot (the class) and a title that says so.
assert.deepEqual([by("queue").title, by("queue").getAttribute("aria-disabled"), by("queue").classList.contains("placed")], ["Queue: on the canvas", "true", true]);
assert.deepEqual([by("tasks").title, by("tasks").getAttribute("aria-disabled"), by("tasks").classList.contains("placed")],
                 ["Tasks: click to add the card, or drag it to its place", "false", false]);
// A click on a card that is on the canvas adds nothing, and its press starts no drag.
by("queue").on.click();
by("queue").on.pointerdown(press(10, 10));
assert.deepEqual([updates, dragged], [0, null]);
// A click (Enter and Space make one on a button) adds the card at its default place, in view.
by("tasks").on.click();
assert.deepEqual([cols(rec), sections.tasks.scrolled, by("tasks").getAttribute("aria-disabled"), by("tasks").title],
                 [[["team", "queue", "machines", "prs"], ["tasks", "messages", "alerts"]], true, "true", "Tasks: on the canvas"]);
// The buttons are kept: a state change does not replace the one that has the focus.
const kept = by("alerts");
cardClose("alerts");
assert.equal(by("alerts"), kept);
// The card's x: off the page, its button enabled and focused.
assert.deepEqual([cols(rec)[1], rec.closed, kept.getAttribute("aria-disabled"), document.activeElement === kept], [["tasks", "messages"], ["alerts"], "false", true]);
// Team cannot be closed.
cardClose("team");
assert.deepEqual(rec.closed, ["alerts"]);
// A press on an enabled button starts the drag with the card's name and glyph; its drop places the card at the line.
by("alerts").on.pointerdown(press(10, 10));
assert.deepEqual([dragged.name, dragged.glyph, dragged.sec], ["Alerts", "alerts", undefined]);
dragged.drop({ col: 0, at: 1 });
assert.deepEqual(cols(rec)[0], ["team", "alerts", "queue", "machines", "prs"]);
dragged.drop({ col: 0, at: 0 });  // it is on the canvas now: dropped again, it only moves... never twice
assert.equal(cols(rec).flat().filter(id => id === "alerts").length, 1);
// A card `[web] layout` no longer names has no button.
layoutHas.delete("machines");
paletteRender();
assert.deepEqual(box.children.map(b => b.dataset.paletteCard), ["queue", "prs", "messages", "tasks", "alerts"]);
""", DOM)

    def test_a_card_with_nothing_to_list_stays_and_says_so(self) -> None:
        self.node(r"""
const made = {}, byId = id => made[id] || (made[id] = new Node("div"));
document.getElementById = byId;
const setText = (id, t) => { byId(id).text = t; }, replace = (id, ...kids) => byId(id).replaceChildren(...kids);
const alertClears = new Map(), layoutHas = new Set(ALL), inTopic = () => true;
let activePopup = "alerts";
const setPopup = v => { activePopup = v; };
eval(fn("renderAlerts"));
renderAlerts({ alerts: [] });
const sec = byId("sec-alerts");
assert.deepEqual([sec.hidden, [...sec.classes], sec.style], [false, [], {}]);
assert.deepEqual(byId("alerts").children.map(c => [c.text, c.classList.contains("empty")]), [["no alerts", true]]);
// The header's button and the phone's sheet are there only while there are alerts.
assert.deepEqual([byId("alertsbtn").hidden, activePopup], [true, null]);
""", DOM)

    def test_a_button_drags_its_card_to_a_line(self) -> None:
        self.node(r"""
eval(fn("cardButtonDrag"));
let dropped = [];
const spec = { name: "Queue", glyph: "queue", drop: t => dropped.push(t) };
const chip = ids.dragchip, line = ids.layoutline, body = document.body;
// A press that moves no more than 4 px is not a drag: the release is the button's click.
cardButtonDrag(press(100, 100), spec);
fire("pointermove", at(103, 102));
assert.deepEqual([body.classList.contains("layoutdrag"), chip.hidden, line.hidden], [false, true, true]);
fire("pointerup", at(103, 102));
assert.deepEqual([dropped, listeners.length, layoutState.drag], [[], 0, null]);
// More than 4 px, with no delay: the drag a card's header starts. The chip has the glyph and the name, the
// line shows the place, and nothing on the page moves before the release.
cardButtonDrag(press(100, 100), spec);
assert.ok(listeners.every(l => l[2] === true));  // the window hears it first: a terminal under the pointer does not take it
mutations = 0;
fire("pointermove", at(105, 100));
assert.deepEqual([body.classList.contains("layoutdrag"), chip.hidden, chip.children.map(c => c.glyph || c.text)], [true, false, ["queue", "Queue"]]);
fire("pointermove", at(700, 190));  // the second column, between Messages and Alerts
assert.deepEqual([line.hidden, line.style.left, line.style.width, line.style.top, line.style.height], [false, "647px", "617px", "189px", ""]);
assert.deepEqual([layoutState.drag.target.col, layoutState.drag.target.at, chip.style.transform], [1, 1, "translate(712px, 204px)"]);
// Near the window's right edge the chip is left of the pointer.
fire("pointermove", at(1240, 500));
assert.equal(chip.style.transform, "translate(1158px, 514px)");
fire("pointermove", at(300, 90));  // the first column, above Team
assert.deepEqual([layoutState.drag.target.col, layoutState.drag.target.at], [0, 0]);
// The page's right edge: an upright line, a new column (the last 28 px of a window the columns fill).
fire("pointermove", at(1251, 300));
assert.deepEqual([layoutState.drag.target.col, layoutState.drag.target.at], [1, 2]);
fire("pointermove", at(1253, 300));
assert.deepEqual([layoutState.drag.target.col, line.hidden, line.style.width, line.style.height, line.style.left, line.style.top], [null, false, "4px", "600px", "1269px", "84px"]);
// Over the page's header there is no place and no line.
fire("pointermove", at(700, 40));
assert.deepEqual([layoutState.drag.target, line.hidden], [null, true]);
// Also when the page is scrolled: the header stays, and the cards are under it.
main.rect.top = -200;
fire("pointermove", at(700, 69));
assert.deepEqual([layoutState.drag.target, line.hidden], [null, true]);
fire("pointermove", at(700, 71));
assert.equal(line.hidden, false);
main.rect.top = 70;
fire("pointermove", at(700, 40));
assert.equal(mutations, 0);
// Released there: nothing is added.
fire("pointerup", at(700, 40));
assert.deepEqual([dropped, body.classList.contains("layoutdrag"), chip.hidden, line.hidden, layoutState.drag], [[], false, true, true, null]);
// The release is not also a click (it may end on the button); the next press or key is heard again.
assert.deepEqual(fire("click").stopped, true);
fire("pointerdown");
assert.equal(fire("click").stopped, undefined);
assert.equal(listeners.length, 0);
// Released on a line: the card is dropped there, once.
cardButtonDrag(press(100, 100), spec);
fire("pointermove", at(700, 190));
fire("pointermove", { ...at(300, 90), pointerId: 2 });  // another pointer is not this drag
fire("pointerup", { ...at(300, 90), pointerId: 2 });
assert.deepEqual(dropped, []);
fire("pointerup", at(700, 190));
assert.deepEqual(dropped.map(t => [t.col, t.at]), [[1, 1]]);
timers.splice(0).forEach(f => f());
assert.equal(listeners.length, 0);
// Esc ends it with nothing added; the release that follows is no click either.
dropped = [];
cardButtonDrag(press(100, 100), spec);
fire("pointermove", at(700, 190));
const esc = fire("keydown", { key: "Escape" });
assert.deepEqual([esc.prevented, dropped, body.classList.contains("layoutdrag"), chip.hidden, line.hidden, layoutState.drag], [true, [], false, true, true, null]);
fire("pointerup", at(100, 100));
assert.deepEqual([dropped, fire("click").stopped], [[], true]);
timers.splice(0).forEach(f => f());
assert.equal(listeners.length, 0);
// A cancelled pointer adds nothing.
cardButtonDrag(press(100, 100), spec);
fire("pointermove", at(700, 190));
fire("pointercancel", at(700, 190));
assert.deepEqual(dropped, []);
timers.splice(0).forEach(f => f());
// A card that is on the page is dimmed while its button drags it, and is not its own neighbour.
cardButtonDrag(press(100, 100), { ...spec, sec: messages });
fire("pointermove", at(700, 190));
assert.deepEqual([messages.classList.contains("dragsrc"), layoutState.drag.target.at], [true, 0]);
fire("pointerup", at(700, 190));
assert.equal(messages.classList.contains("dragsrc"), false);
timers.splice(0).forEach(f => f());
// No drag from a finger (its tap is the click), another button, the phone layout, or while a card is dragged.
for (const p of [press(1, 1, { pointerType: "touch" }), press(1, 1, { button: 2 })]) cardButtonDrag(p, spec);
narrow = true; cardButtonDrag(press(1, 1), spec); narrow = false;
layoutState.drag = {}; cardButtonDrag(press(1, 1), spec);
assert.equal(listeners.length, 0);
""", DOM)

    def test_a_card_dropped_at_a_gap_starts_a_column_there(self) -> None:
        self.node(r"""
let rec = twoColumns(["team", "machines", "messages", "alerts"], 1280);
const start = rec, layoutShown = r => shown(r), layoutChange = f => { rec = f(rec); }, PRESS_SLOP_PX = 4;
eval(["cardButtonDrag", "layoutDragStart"].map(fn).join("\n"));
const line = ids.layoutline, done = () => timers.splice(0).forEach(f => f());
const upright = () => [line.hidden, line.style.width, line.style.left, line.style.height];
const queue = { name: "Queue", glyph: "queue", drop: t => layoutChange(r => layoutPlace(r, "queue", t.col, t.at, layoutShown(r))) };
// A palette button: the gap's middle is at 640 px, and its zone is 14 px to each side; inside a column the
// line between the cards stays.
cardButtonDrag(press(100, 100), queue);
for (const [x, up] of [[625, false], [627, true], [640, true], [653, true], [655, false]]) {
  fire("pointermove", at(x, 190));
  assert.equal(Boolean(layoutState.drag.target.upright), up, String(x));
}
fire("pointermove", at(640, 190));
assert.deepEqual([layoutState.drag.target.col, upright()], [{ before: 1 }, [false, "4px", "638px", "600px"]]);
fire("pointerup", at(640, 190)); done();
assert.deepEqual(cols(rec), [["team", "machines"], ["queue"], ["messages", "alerts"]]);
// The left edge.
rec = start;
cardButtonDrag(press(100, 100), queue);
fire("pointermove", at(8, 190));
assert.deepEqual([layoutState.drag.target.col, upright()], [{ before: 0 }, [false, "4px", "7px", "600px"]]);
fire("pointerup", at(8, 190)); done();
assert.deepEqual(cols(rec), [["queue"], ["team", "machines"], ["messages", "alerts"]]);
// A card's header: the card starts a column in the gap, and at the page's right edge; in a column it lands
// between the cards, also with the pointer over the page's header.
const h2 = sec => ({ parentNode: sec, closest: q => q === "section > h2" ? h2(sec) : null });
const grab = (sec, x, y) => { layoutDragStart({ ...press(100, 100), target: h2(sec), preventDefault() {} }); fire("pointermove", at(x, y)); fire("pointerup", at(x, y)); };
for (const [x, y, want] of [[640, 190, [["team"], ["machines"], ["messages", "alerts"]]], [1260, 190, [["team"], ["messages", "alerts"], ["machines"]]],
                            [700, 190, [["team"], ["messages", "machines", "alerts"]]], [700, 40, [["team"], ["machines", "messages", "alerts"]]]]) {
  rec = start;
  grab(machines, x, y);
  assert.deepEqual([cols(rec), line.hidden, layoutState.drag], [want, true, null]);
}
""", DOM)

    def test_the_column_button_drags_a_new_column_to_a_gap(self) -> None:
        self.node(r"""
let rec = twoColumns(["team", "machines", "messages", "alerts"], 1280), said = [];
const start = rec, layoutChange = f => { rec = f(rec); }, showToast = t => said.push(t);
const order = () => rec.cols.map(c => c.id), line = ids.layoutline, chip = ids.dragchip, done = () => timers.splice(0).forEach(f => f());
const button = ids.addcol = new Node("button");
eval(["cardButtonDrag", "layoutColumnAdd", "layoutColumnButton", "layoutColumnDrag"].map(fn).join("\n") + "\n" + page.match(/^document\.getElementById\("addcol"\)\.addEventListener.*$/mg).join("\n"));
const grab = (...path) => { button.on.pointerdown({ ...press(1200, 30), currentTarget: button }); for (const [x, y] of path) fire("pointermove", at(x, y)); };
// Dragged, it shows the chip and the upright line at the nearest gap, wherever the pointer is in a column.
grab([1100, 200]);
assert.deepEqual([chip.hidden, chip.children.map(c => c.glyph || c.text)], [false, ["column", "Column"]]);
for (const [x, left, col] of [[1100, "1269px", null], [900, "638px", { before: 1 }], [400, "638px", { before: 1 }], [300, "7px", { before: 0 }]]) {
  fire("pointermove", at(x, 200));
  assert.deepEqual([line.hidden, line.style.width, line.style.left, layoutState.drag.target.col], [false, "4px", left, col]);
}
assert.deepEqual(order(), [0, 1]);  // nothing moves before the release
fire("pointermove", at(700, 200));
fire("pointerup", at(700, 200));
assert.equal(fire("click").stopped, true);  // the release is not also the button's click
done();
assert.deepEqual([order(), rec.cols[1].kept, rec.cols[1].cards, said], [[0, 2, 1], true, [], ["Added column"]]);
rec = start; grab([20, 200]); fire("pointerup", at(20, 200)); done();
assert.deepEqual(order(), [2, 0, 1]);
rec = start; grab([1270, 200]); fire("pointerup", at(1270, 200)); done();
assert.deepEqual(order(), [0, 1, 2]);
// Esc, and a release over the page's header: nothing.
rec = start; grab([700, 200]); fire("keydown", { key: "Escape" }); fire("pointerup", at(700, 200)); done();
grab([700, 200], [700, 40]);
assert.equal(line.hidden, true);
fire("pointerup", at(700, 40)); done();
assert.equal(rec, start);
// A press that does not move, then its click: at the right end, as Enter and Space do.
grab([1202, 31]); fire("pointerup", at(1202, 31));
assert.equal(rec, start);
button.on.click({ currentTarget: button });
assert.deepEqual([order(), listeners.length], [[0, 1, 2], 0]);
// The strip above a column moves it, with its cards, to the same line.
rec = start;
const [first] = main.children;
layoutColumnDrag({ ...press(100, 80), target: { closest: () => first }, preventDefault() {} });
fire("pointermove", at(1100, 200));
assert.deepEqual([first.classList.contains("dragsrc"), line.style.left], [true, "1269px"]);
fire("pointerup", at(1100, 200)); done();
assert.deepEqual([order(), cols(rec), first.classList.contains("dragsrc")], [[1, 0], [["messages", "alerts"], ["team", "machines"]], false]);
""", DOM)

    def test_the_team_trees_buttons_drag_their_cards(self) -> None:
        self.node(r"""
let rec = twoColumns(ALL, 1600), spec = null, attached = [], rendered = 0, shownCard = null;
const term = { cards: new Map() }, withOpen = r => [...shown(r), ...r.open];
const cardButtonDrag = (ev, s) => { spec = s; }, termAttach = c => { c.open = true; attached.push(c.id); }, layoutApply = f => { rec = f(rec); };
const layoutShown = withOpen, render = () => { rendered++; }, termShow = c => { shownCard = c.id; };
eval(fn("termButtonDrag"));
// A member's open button: the chip names the member; dropped, the card opens at the line.
const ada = { id: "term:t/ada", name: "ada", open: false, box: new Node("section") };
termButtonDrag(press(5, 5), ada);
assert.deepEqual([spec.name, spec.glyph, spec.sec], ["ada", "terminal", null]);
spec.drop({ col: 1, at: 1 });
assert.deepEqual([attached, rec.open, cols(rec)[1], shownCard], [["term:t/ada"], ["term:t/ada"], ["messages", "term:t/ada", "tasks", "alerts"], "term:t/ada"]);
assert.ok(rendered > 0);
// Open: the same button moves the card on the page to the line, and does not attach it again.
termButtonDrag(press(5, 5), ada);
assert.equal(spec.sec, ada.box);
spec.drop({ col: null, at: 0 });
assert.deepEqual([attached.length, cols(rec)], [1, [["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"], ["term:t/ada"]]]);
// The button starts the drag on a press; its click stays what it was.
assert.match(fn("memberOpen"), /onclick: ev => \{ ev\.stopPropagation\(\); termShow\(c\); \},\s+onpointerdown: ev => \{ if \(typeof termButtonDrag === "function"\) termButtonDrag\(ev, c\); \}/);
// A team's heading has no button of its own: a terminal is its machine's, in the palette.
assert.ok(!/button|shellOpen/.test(fn("teamShells")));
assert.ok(!page.includes("Add terminal") && !page.includes("tshellbtn"));
""", DOM)

    def test_a_question_card_is_no_place_for_a_drop(self) -> None:
        self.node(r"""
// A question card above Machines: the places are those of the saved cards, and the line for the one
// above Machines is above the question card, which stays with it.
const ask = card("question:Ada", 16, 398, 100);
machines.rect.top = 512;
main.children[0]._box.insertBefore(ask, machines);
const d = { sec: null };
assert.deepEqual([420, 490, 520].map(y => { const t = layoutTarget(d, 300, y); return [t.col, t.at, t.top]; }), [[0, 1, 391], [0, 1, 391], [0, 1, 391]]);
assert.equal(layoutTarget(d, 300, 700).at, 2);
assert.equal(layoutTarget(d, 300, 100).at, 0);
// Its header drags nothing.
assert.ok(fn("layoutDragStart").includes('sec._cardId.startsWith("question:")'));
""", DOM)

    def test_a_shell_dropped_at_a_line_goes_there_when_it_comes(self) -> None:
        self.node(r"""
const snap = {}, layoutHas = new Set(ALL), fileCards = new Map(), term = { cards: new Map() }, ui = { topic: null };
const stored = { "dasteam-layout:all": JSON.stringify(twoColumns(ALL, 1280)) }, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null }, layoutHeight = () => 0;
let plan = null;
const applyLayout = p => { plan = p; }, layoutPhone = eval("(" + fn("layoutPhone").replace("function layoutPhone", "function") + ")");
eval(konst("layoutKey") + "\n" + ["layoutShown", "layoutRec", "layoutStore", "layoutApply", "layoutView", "layoutRead", "layoutFit", "layoutUpdate"].map(fn).join("\n"));
const planned = () => plan.cols.map(c => c.cards.map(x => x.id));
layoutUpdate();
assert.deepEqual(planned(), [["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"]]);
// The drop is remembered until the card is there.
layoutState.pending.set("term:t/_shell-1", { col: 1, at: 1 });
layoutUpdate();
assert.equal(layoutState.pending.size, 1);
// The snapshot lists the shell: its card is open, and placed at the line, not under the roster.
term.cards.set("term:t/_shell-1", { id: "term:t/_shell-1" });
layoutApply(r => L.layoutOpen(r, "term:t/_shell-1", true));
layoutUpdate();
assert.deepEqual([planned(), layoutState.pending.size], [[["team", "queue", "machines", "prs"], ["messages", "term:t/_shell-1", "tasks", "alerts"]], 0]);
// A closed card is not on the page, and the record says so over a reload.
layoutApply(r => L.layoutClose(r, "queue"));
layoutUpdate();
assert.deepEqual(planned()[0], ["team", "machines", "prs"]);
assert.deepEqual(JSON.parse(stored["dasteam-layout:all"]).closed, ["queue"]);
// A phone adds no card from the palette: its one column has every card the settings name, the closed one too.
narrow = true;
layoutUpdate();
assert.deepEqual([plan.phone, [...planned()[0]].sort()], [true, [...ALL, "term:t/_shell-1"].sort()]);
assert.deepEqual(JSON.parse(stored["dasteam-layout:all"]).closed, ["queue"]);  // and it does not open it in the record
""", DOM)

    def test_file_view_is_a_button_that_adds_a_card_every_time(self) -> None:
        self.node(r"""
const layoutHas = new Set(ALL), term = { teams: [{ topic: "t", host: "box-a", members: [{ name: "Ada", cwd: "/w" }] }] };
let rec = twoColumns(ALL, 1600), snap = { token: "tok" }, updates = 0, added = [], dragged = null;
const layoutRec = () => rec, layoutShown = shown, layoutChange = f => { rec = f(rec); updates++; paletteRender(); };
const setChildren = (box, nodes) => { box.children = nodes; };
const fileViewAdd = (t, back) => { added.push([t, back]); }, cardButtonDrag = (ev, spec) => { dragged = spec; };
eval(konst("paletteNodes") + "\n" + konst("paletteHas") + "\n" + ["paletteRender", "paletteAdd", "palettePress", "paletteMore", "fileSources"].map(fn).join("\n"));
paletteRender();
const box = ids.cardpalette, file = box.children.find(b => b.dataset.paletteCard === "file");
// After the cards the page has once, set apart from them; a glyph, a title and the same aria-label.
assert.deepEqual(box.children.map(b => b.dataset.paletteCard), ["queue", "machines", "prs", "messages", "tasks", "alerts", "file"]);
assert.deepEqual(box.children.map(b => b.classList.contains("sep")), [false, false, false, false, false, false, true]);
assert.deepEqual([file.children[0].glyph, file.title, file.getAttribute("aria-label"), file.getAttribute("aria-disabled"), file.classList.contains("placed")],
                 ["file", "File view: click to add the card, or drag it to its place", file.title, "false", false]);
// A click: an empty file card at the default place, the button to return the focus to. The record is not the palette's to change.
file.on.click();
assert.deepEqual([added, updates], [[[null, file]], 0]);
// A drag: the chip names it; dropped at a line, the card is made there. It is never "on the canvas": again and again.
file.on.pointerdown(press(10, 10));
assert.deepEqual([dragged.name, dragged.glyph, dragged.sec], ["File view", "file", undefined]);
dragged.drop({ col: 1, at: 2 });
file.on.click();
paletteRender();
assert.deepEqual([added.slice(1), file.getAttribute("aria-disabled")], [[[{ col: 1, at: 2 }, file], [null, file]], "false"]);
// With no managed team shown there is no machine to list: unavailable, and it says why; neither a click nor a press does anything.
term.teams = []; dragged = null;
paletteRender();
assert.deepEqual([file.title, file.getAttribute("aria-label"), file.getAttribute("aria-disabled")], ["File view: no machine in the team filter", "File view: no machine in the team filter", "true"]);
file.on.click();
file.on.pointerdown(press(10, 10));
assert.deepEqual([added.length, dragged], [3, null]);
// Nor before the page may read files.
term.teams = [{ topic: "t", host: "box-a", members: [] }]; snap = { token: null };
paletteRender();
assert.equal(file.getAttribute("aria-disabled"), "true");
// The palette's cards stay what they were.
assert.deepEqual(L.paletteButtons(rec, HAS, [{ id: "file" }]).map(b => b.id), ["queue", "machines", "prs", "messages", "tasks", "alerts", "file"]);
""", DOM)

    def test_a_terminal_button_per_machine_opens_another_terminal_each_time(self) -> None:
        self.node(r"""
(async () => {
const tick = () => new Promise(r => setImmediate(r));
const layoutHas = new Set(ALL), termId = (topic, key) => `term:${topic}/${key}`;
// Team t on box-a (Ada there, Bob on box-c, which no team's server runs on); team u on box-b, offline. The
// bridge of t is from before a shell could be opened over ssh (no `ssh_shells`).
const teams = [{ topic: "t", host: "box-a.example", online: true, members: [{ name: "Ada", cwd: "/w" }, { name: "Bob", cwd: "/r", host: "box-c" }], shells: [] },
               { topic: "u", host: "box-b", online: false, members: [], shells: [] }];
const term = { teams, cards: new Map(), homes: new Map(), closedShells: new Set(), focusShell: null };
let rec = twoColumns(ALL, 1600), snap = { token: "tok" }, dragged = null, posts = [], fail = null, forgot = [];
const layoutRec = () => rec, layoutShown = shown, layoutChange = f => { rec = f(rec); paletteRender(); };
const setChildren = (box, nodes) => { box.children = nodes; };
const fileViewAdd = () => {}, cardButtonDrag = (ev, spec) => { dragged = spec; };
let number = 0;
const termPost = async path => { posts.push(path); if (fail) throw new Error(fail); number++; return { name: `shell-${number}`, number, cwd: "/home/me" }; };
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null };
const termDetach = () => {}, layoutApply = f => { rec = f(rec); }, layoutForget = (r, ids) => { forgot.push(...ids); return r; }, render = () => paletteRender();
eval(["paletteNodes", "paletteHas", "MACHINE_TERM", "machineShort", "MACHINE_HOMES_KEY"].map(n => konst(n).replace("const", "var")).join("\n") + "\n"
     + ["paletteRender", "paletteAdd", "palettePress", "paletteMore", "fileSources", "machineTerminals", "machineTermOpen", "machineHome", "machineHomeKeep", "shellTitle", "shellGone"].map(fn).join("\n")
     + "\n" + pick(/^async function shellOpen\(.*?^}/ms));
paletteRender();
const box = ids.cardpalette, by = m => box.children.find(b => b.dataset.paletteCard === "mterm:" + m);
const state = m => [by(m).title, by(m).getAttribute("aria-disabled"), by(m).classList.contains("placed")];
// After File view, a button per machine of the teams shown: a team's host, and the hosts its members run on.
assert.deepEqual(box.children.map(b => b.dataset.paletteCard), ["queue", "machines", "prs", "messages", "tasks", "alerts", "file", "mterm:box-a.example", "mterm:box-c", "mterm:box-b"]);
// The terminal's glyph and the machine's short name, as several look alike; the title has the full name.
const a = by("box-a.example");
assert.deepEqual([a.tag, a.classList.contains("wide"), a.children.map(c => c.glyph || c.text), a.getAttribute("aria-label")],
                 ["button", true, ["terminal", "box-a"], "box-a.example terminal: click to add the card, or drag it to its place"]);
assert.deepEqual(state("box-a.example"), ["box-a.example terminal: click to add the card, or drag it to its place", "false", false]);
// A machine no managed team's server runs on, and one that is offline: unavailable, and the title says why.
assert.deepEqual(state("box-c"), ["box-c terminal: the bridge of t on box-a.example runs older code: restart it", "true", false]);
assert.deepEqual(state("box-b"), ["box-b terminal: box-b is offline", "true", false]);
for (const m of ["box-c", "box-b"]) { by(m).on.click(); by(m).on.pointerdown(press(10, 10)); }
await tick();
assert.deepEqual([posts, dragged], [[], null]);
// A click: the shell opens through the bridge of the team there, on a plain shell's route.
// A second click before the answer opens a second one; the button is never taken.
const free = "box-a.example terminal: click to add the card, or drag it to its place";
const open = n => `box-a.example terminal: ${n} open; click to add another, or drag it to its place`;
a.on.click();
assert.deepEqual(state("box-a.example"), [free, "false", false]);
a.on.click();
await tick();
assert.deepEqual([posts, dragged, term.focusShell, state("box-a.example")], [["term/t/shells", "term/t/shells"], null, "term:t/_shell-2", [free, "false", false]]);
// Enter held down is one click, not a terminal per repeat.
const held = repeat => { let stopped = false; a.on.keydown({ key: "Enter", repeat, preventDefault: () => { stopped = true; } }); return stopped; };
assert.deepEqual([held(false), held(true)], [false, true]);
// The answer says where it opened, the login's home there: kept for the File view's source step.
assert.deepEqual([machineHome("box-a.example"), JSON.parse(stored["dasteam-machine-homes"])], ["/home/me", { "box-a.example": "/home/me" }]);
// The snapshot lists the shells (termSync): a card each, and the button's title counts them.
const shellCardOf = n => ({ id: `term:t/_shell-${n}`, shell: true, machine: "box-a.example", box: new Node("section") });
const card = shellCardOf(1);
for (const c of [card, shellCardOf(2)]) term.cards.set(c.id, c);
paletteRender();
assert.deepEqual([state("box-a.example"), a.getAttribute("aria-label")], [[open(2), "false", false], open(2)]);
// Another machine's shells are not counted.
assert.deepEqual(machineTerminals(teams).map(m => [m.machine, m.team && m.team.topic, m.cards.length]), [["box-a.example", "t", 2], ["box-c", "t", 0], ["box-b", "u", 0]]);
// The x of one ended its shell (shellGone): that card is gone, the other stays, the button has the focus.
shellGone(card);
assert.deepEqual([[...term.cards.keys()], forgot, term.closedShells.has(card.id), document.activeElement === a], [["term:t/_shell-2"], [card.id], true, true]);
assert.deepEqual(state("box-a.example"), [open(1), "false", false]);
// A drag with one open: the chip names the machine's terminal; dropped at a line, the new card comes there
// (layoutUpdate). Two dropped before either has come have a line each.
a.on.pointerdown(press(10, 10));
assert.deepEqual([dragged.name, dragged.glyph, dragged.sec], ["box-a.example terminal", "terminal", undefined]);
dragged.drop({ col: 1, at: 2, left: 5, top: 6, width: 7 });
a.on.pointerdown(press(10, 10));
dragged.drop({ col: 0, at: 1, left: 5, top: 6, width: 7 });
await tick();
assert.deepEqual([posts.length, [...layoutState.pending], state("box-a.example")],
                 [4, [["term:t/_shell-3", { col: 1, at: 2 }], ["term:t/_shell-4", { col: 0, at: 1 }]], [open(1), "false", false]]);
// The bridge refuses: the button is marked for a moment with what it said.
fail = "the bridge of t does not answer";
paletteRender();
a.on.click();
await tick();
assert.deepEqual([posts.length, a.title, a.classList.contains("bad")], [5, "the bridge of t does not answer", true]);
timers.splice(0).forEach(f => f());
assert.deepEqual([a.classList.contains("bad"), ...state("box-a.example")], [false, open(1), "false", false]);
// Offline, its open terminals change nothing: unavailable, with the reason.
teams[0].online = false;
paletteRender();
assert.deepEqual(state("box-a.example"), ["box-a.example terminal: box-a.example is offline", "true", false]);
teams[0].online = true;
// The palette follows the team filter: a machine that leaves it takes its button along.
term.teams = [teams[1]];
paletteRender();
assert.deepEqual(box.children.map(b => b.dataset.paletteCard).slice(6), ["file", "mterm:box-b"]);
// Before the page may act (no token) there is none.
term.teams = teams; snap = { token: null };
paletteRender();
assert.deepEqual(box.children.map(b => b.dataset.paletteCard).slice(6), ["file"]);
// The card: "<machine> terminal", a further shell there with its number; the machine's dot, as the Machines card's.
// The shells of a server on two machines (one here, one over ssh) are each their machine's only one.
const sh1 = { name: "shell-1", number: 1 }, sh2 = { name: "shell-2", number: 2 }, far = { name: "shell-2", number: 2, host: "box-c" };
assert.deepEqual([shellTitle("box-a", sh1, [sh1, sh2]), shellTitle("box-a", sh2, [sh1, sh2]), shellTitle("box-c", far, [sh1, far])],
                 ["box-a terminal", "box-a terminal 2", "box-c terminal"]);
})().catch(e => { console.error(e); process.exit(1); });
""", DOM)

    def test_a_machine_reached_over_ssh_has_a_terminal_too(self) -> None:
        self.node(r"""
(async () => {
const tick = () => new Promise(r => setImmediate(r));
const layoutHas = new Set(ALL), termId = (topic, key) => `term:${topic}/${key}`;
// Bob of team t runs on box-c over ssh from box-a; so does Eve of team u, from box-b.
const teams = [{ topic: "u", host: "box-b", online: false, ssh_shells: false, members: [{ name: "Eve", cwd: "/r", host: "box-c" }], shells: [] },
               { topic: "t", host: "box-a", online: true, ssh_shells: true, members: [{ name: "Ada", cwd: "/w" }, { name: "Bob", cwd: "/r", host: "box-c" }], shells: [] }];
const term = { teams, cards: new Map(), homes: new Map(), closedShells: new Set(), focusShell: null };
let rec = twoColumns(ALL, 1600), snap = { token: "tok" }, dragged = null, posts = [], fail = null;
const layoutRec = () => rec, layoutShown = shown, layoutChange = f => { rec = f(rec); paletteRender(); };
const setChildren = (box, nodes) => { box.children = nodes; };
const fileViewAdd = () => {}, cardButtonDrag = (ev, spec) => { dragged = spec; };
const termPost = async (path, body) => { posts.push([path, body]); if (fail) throw new Error(fail); return { name: "shell-2", number: 2, ...body }; };
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null };
const termDetach = () => {}, layoutApply = f => { rec = f(rec); }, layoutForget = r => r, render = () => paletteRender();
eval(["paletteNodes", "paletteHas", "MACHINE_TERM", "machineShort", "MACHINE_HOMES_KEY"].map(n => konst(n).replace("const", "var")).join("\n") + "\n"
     + ["paletteRender", "paletteAdd", "palettePress", "paletteMore", "fileSources", "machineTerminals", "machineTermOpen", "machineHome", "machineHomeKeep", "shellTitle", "shellGone"].map(fn).join("\n")
     + "\n" + pick(/^async function shellOpen\(.*?^}/ms));
paletteRender();
const c = ids.cardpalette.children.find(b => b.dataset.paletteCard === "mterm:box-c");
const state = () => [c.title, c.getAttribute("aria-disabled"), c.classList.contains("placed")];
const free = ["box-c terminal: click to add the card, or drag it to its place", "false", false],
      one = ["box-c terminal: 1 open; click to add another, or drag it to its place", "false", false];
// Enabled by the online team with a member there; each click opens a shell of that team's server on the host.
assert.deepEqual(state(), free);
c.on.click();
assert.deepEqual(state(), free);
c.on.click();
await tick();
assert.deepEqual([posts, term.focusShell], [[["term/t/shells", { host: "box-c" }], ["term/t/shells", { host: "box-c" }]], "term:t/_shell-2"]);
// The home on that machine is not told, and none is made up for it or for the team's host.
assert.deepEqual([machineHome("box-c"), machineHome("box-a"), stored], ["", "", {}]);
// The snapshot lists it: counted on its machine, not on the team's own host.
const card = { id: "term:t/_shell-2", shell: true, machine: "box-c", box: new Node("section") };
term.cards.set(card.id, card);
paletteRender();
assert.deepEqual([state(), machineTerminals(teams).map(m => [m.machine, m.cards.length])], [one, [["box-b", 0], ["box-c", 1], ["box-a", 0]]]);
// Its x ended it: none open, and the button has the focus.
shellGone(card);
assert.deepEqual([state(), document.activeElement === c], [free, true]);
// Dragged: at the line. Refused: it says why.
c.on.pointerdown(press(10, 10));
dragged.drop({ col: 1, at: 2 });
await tick();
assert.deepEqual([posts.length, layoutState.pending.get("term:t/_shell-2")], [3, { col: 1, at: 2 }]);
fail = "'box-c' is not a configured SSH host for t";
paletteRender();
c.on.click();
await tick();
assert.deepEqual([c.title, c.classList.contains("bad")], [fail, true]);
timers.splice(0).forEach(f => f());
// The host itself opens as before: no host is sent.
fail = null;
ids.cardpalette.children.find(b => b.dataset.paletteCard === "mterm:box-a").on.click();
await tick();
assert.deepEqual(posts.at(-1), ["term/t/shells", {}]);
// No online team reaches it: unavailable, saying so.
term.teams = [teams[0]];
paletteRender();
assert.deepEqual(state(), ["box-c terminal: u on box-b, which reaches box-c, is offline", "true", false]);
})().catch(e => { console.error(e); process.exit(1); });
""", DOM)

    def test_a_terminal_cards_files_button_drags_a_file_view_to_a_line(self) -> None:
        self.node(r"""
const layoutHas = new Set(ALL), added = [];
let rec = twoColumns(ALL, 1600);
const fileViewAdd = (t, back, from) => { added.push([t.col, t.at, back, from]); };
eval(["layoutShown", "cardButtonDrag", "termFilesDrag"].map(fn).join("\n"));
const ada = { id: "term:t/ada", name: "Ada", filesBtn: new Node("button") }, chip = ids.dragchip, line = ids.layoutline;
// A press that moves no more than 4 px is the button's click.
termFilesDrag(press(100, 100), ada);
fire("pointermove", at(104, 100));
fire("pointerup", at(104, 100));
assert.deepEqual([added, listeners.length], [[], 0]);
// Moved more: the chip and the line; nothing is added before the release.
termFilesDrag(press(100, 100), ada);
fire("pointermove", at(105, 100));
fire("pointermove", at(700, 190));
assert.deepEqual([chip.hidden, chip.children.map(c => c.glyph || c.text), line.hidden, added], [false, ["file", "File view"], false, []]);
fire("pointerup", at(700, 190));
timers.splice(0).forEach(f => f());
assert.equal(added.length, 1);
assert.deepEqual([added[0].slice(0, 2), added[0][2] === ada.filesBtn, added[0][3] === ada, chip.hidden, line.hidden], [[1, 1], true, true, true, true]);
// Esc, and a release over the page's header: nothing.
termFilesDrag(press(100, 100), ada);
fire("pointermove", at(700, 190));
fire("keydown", { key: "Escape" });
fire("pointerup", at(700, 190));
timers.splice(0).forEach(f => f());
termFilesDrag(press(100, 100), ada);
fire("pointermove", at(700, 40));
fire("pointerup", at(700, 40));
timers.splice(0).forEach(f => f());
assert.deepEqual([added.length, listeners.length, chip.hidden], [1, 0, true]);
// The button: its click is what it was, and its press starts the drag.
assert.match(fn("termCard"), /onclick: \(\) => openDir\(c, "", \{ anchor: c\.filesBtn \}\),\s+onpointerdown: ev => \{ if \(typeof termFilesDrag === "function"\) termFilesDrag\(ev, c\); \} \}, cardGlyph\("files"\)\)/);
""", DOM)

    def test_the_prompt_button_drags_the_editor_to_a_line(self) -> None:
        self.node(r"""
const layoutHas = new Set(ALL), fileCards = new Map(), term = { cards: new Map() };
let rec = twoColumns(ALL, 1600), updates = 0, opened = 0;
const layoutApply = f => { rec = f(rec); }, layoutUpdate = () => { updates++; };
const termPromptOpen = c => { opened++; c.prompt = c.prompt || {}; c.promptPane.hidden = false; }, termPromptSay = () => {}, clearTimeout = () => {};
eval(konst("termPromptId") + "\n" + ["layoutShown", "layoutLeave", "cardButtonDrag", "termPromptDock", "termPromptUndock", "termPromptDrag", "termPromptClose"].map(fn).join("\n"));
const pane = new Node("div"), chat = new Node("div"), log = new Node("div");
chat.append(pane, log);
const ada = { id: "term:t/ada", name: "Ada", open: true, prompt: null, promptPane: pane, chatPane: chat, promptEdit: new Node("textarea"), promptView: new Node("div"), chatInput: new Node("textarea") };
term.cards.set(ada.id, ada);
const body = document.body, chip = ids.dragchip, line = ids.layoutline, placed = () => cols(rec).flat().filter(id => id.startsWith("prompt:"));
// A press that does not move is the button's click: no card.
termPromptDrag(press(100, 100), ada);
fire("pointerup", at(101, 101));
assert.deepEqual([placed(), ada.promptDocked, opened, listeners.length], [[], undefined, 0, 0]);
// Moved more than 4 px: the chip says prompt.md, the line shows the place, and nothing moves before the release.
termPromptDrag(press(100, 100), ada);
fire("pointermove", at(105, 100));
fire("pointermove", at(700, 190));
assert.deepEqual([body.classList.contains("layoutdrag"), chip.hidden, chip.children.map(c => c.glyph || c.text), line.hidden, layoutState.drag.target.col, layoutState.drag.target.at, pane.parentNode === chat],
                 [true, false, ["file", "prompt.md"], false, 1, 1, true]);
// Released at the line: the editor is a card of its own there, the same pane, and it opens.
fire("pointerup", at(700, 190));
timers.splice(0).forEach(f => f());
assert.deepEqual(cols(rec), [["team", "queue", "machines", "prs"], ["messages", "prompt:t/ada", "tasks", "alerts"]]);
assert.deepEqual([ada.promptDocked, pane.parentNode === ada.promptBody, ada.promptBody.parentNode === ada.promptBox, opened, ada.promptBox.scrolled], [true, true, true, 1, true]);
// Its header says whose composer Insert fills; the card is a card of the page: shown, found, sized and moved like one.
assert.deepEqual([ada.promptBox.tag, ada.promptBox.classList.contains("pcard"), ada.promptBox.children[0].tag, ada.promptBox.children[0].children[0].text], ["section", true, "h2", "prompt.md · Ada"]);
assert.ok(layoutShown(rec).includes("prompt:t/ada"));
assert.deepEqual([cardMin("prompt:t/ada"), cardOwn("prompt:t/ada")], [[480, 240], true]);
assert.match(fn("cardNode"), /if \(id\.startsWith\("prompt:"\)\) \{\s+const c = term\.cards\.get\("term:" \+ id\.slice\(7\)\);\s+return c && c\.promptDocked \? c\.promptBox : null;/);
assert.deepEqual(cols(L.layoutLoad(JSON.stringify(rec))), cols(rec));
// Dragged while its card is open: that card moves to the line (here a new column at the right edge); never a second one.
termPromptDrag(press(100, 100), ada);
fire("pointermove", at(1253, 300));
assert.deepEqual([layoutState.drag.sec === ada.promptBox, ada.promptBox.classList.contains("dragsrc"), layoutState.drag.target.col], [true, true, null]);
fire("pointerup", at(1253, 300));
timers.splice(0).forEach(f => f());
assert.deepEqual([cols(rec), placed().length, pane.parentNode === ada.promptBody], [[["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"], ["prompt:t/ada"]], 1, true]);
// Insert and the closing buttons end in termPromptClose: the card leaves the page, the pane is the chat view's again.
termPromptClose(ada);
assert.deepEqual([cols(rec), ada.promptDocked, pane.parentNode === chat, pane.hidden, ada.prompt, ada.promptBox.parentNode, layoutShown(rec).includes("prompt:t/ada")],
                 [[["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"]], false, true, true, null, null, false]);
// Open over the chat view (a click), then dragged: the open editor goes to the line with what it holds.
ada.prompt = { base: "draft" }; pane.hidden = false; opened = 0;
termPromptDrag(press(100, 100), ada);
fire("pointermove", at(300, 90));
assert.equal(layoutState.drag.sec, null);
fire("pointerup", at(300, 90));
timers.splice(0).forEach(f => f());
assert.deepEqual([cols(rec)[0], ada.prompt, pane.parentNode === ada.promptBody, opened], [["prompt:t/ada", "team", "queue", "machines", "prs"], { base: "draft" }, true, 1]);
termPromptClose(ada);
// Esc opens nothing, and neither does a release over the page's header.
const before = JSON.stringify(rec);
termPromptDrag(press(100, 100), ada);
fire("pointermove", at(700, 190));
fire("keydown", { key: "Escape" });
fire("pointerup", at(700, 190));
timers.splice(0).forEach(f => f());
termPromptDrag(press(100, 100), ada);
fire("pointermove", at(700, 40));
fire("pointerup", at(700, 40));
timers.splice(0).forEach(f => f());
assert.deepEqual([JSON.stringify(rec), ada.promptDocked, ada.prompt, pane.parentNode === chat, opened, listeners.length], [before, false, null, true, 1, 0]);
// A finger does not drag: its tap is the click.
termPromptDrag(press(100, 100, { pointerType: "touch" }), ada);
assert.equal(listeners.length, 0);
// The button: its click is what it was, and its press starts the drag with the palette's code.
assert.match(fn("termPromptMount"), /onclick: \(\) => termPromptOpen\(c\), onpointerdown: ev => \{ if \(typeof termPromptDrag === "function"\) termPromptDrag\(ev, c\); \} \}, termChatIcon\("prompt", 16\)\)/);
assert.match(fn("termPromptDrag"), /^function termPromptDrag\(ev, c\) \{\s+cardButtonDrag\(ev, \{ name: "prompt\.md"/);
""", DOM)


class TestPaletteMarkup(unittest.TestCase):
    def setUp(self) -> None:
        self.page = PAGE.read_text(encoding="utf-8")

    def section(self, card: str) -> str:
        return re.search(rf'<section id="sec-{card}">.*?</section>', self.page, re.S).group(0)

    def test_the_palette_is_in_the_team_card_above_the_trees(self) -> None:
        team = self.section("team")
        self.assertRegex(team, r'</h2><div class="cpal" id="cardpalette" role="toolbar" aria-label="Add a card"></div><div class="cbody"><div id="roster">')
        # The row wraps and never scrolls sideways.
        rule = re.search(r"^\.cpal \{[^}]*\}", self.page, re.M).group(0)
        self.assertIn("flex-wrap: wrap", rule)
        self.assertNotIn("overflow", rule)
        # A phone keeps the machines' terminal buttons only: with none, the row is not there.
        self.assertRegex(self.page, r"\.colbtn, \.cpalbtn:not\(\.wide\), \.cpal:not\(:has\(\.wide\)\), \.cardclose, #dragchip \{ display: none; \}")
        self.assertIn("  .cpalbtn.wide { min-height: 44px;", self.page)

    def test_every_card_but_team_has_a_close_button(self) -> None:
        self.assertNotIn("cardclose", self.section("team"))
        for card, name in CARDS.items():
            head = self.section(card).split("</h2>")[0]
            self.assertEqual(head.count("cardclose"), 1, card)
            self.assertIn(f'<button type="button" class="cardclose" data-close-card="{card}" title="Close the card" aria-label="Close the {name} card">×</button>', head)
        # One listener closes them all.
        self.assertIn('ev.target.closest(".cardclose")', self.page)

    def test_nothing_hides_a_palette_card_by_its_content(self) -> None:
        for card in CARDS:
            self.assertNotRegex(self.page, rf'getElementById\("sec-{card}"\)\.(classList|hidden|style)')
        self.assertNotRegex(self.page, r"(?m)^section\.none\b")
        for text in ("no active jobs", "no machines", "no watched pull requests", "no messages", "no open tasks", "no alerts"):
            self.assertIn(f'class: "empty", text: "{text}"', self.page)

    def test_the_disabled_state_is_not_only_a_colour(self) -> None:
        # A dot under the glyph, and the attribute a screen reader hears; the chip and the line never take the pointer.
        self.assertRegex(self.page, r"\.cpalbtn\.placed::after \{ content: \"\";")
        self.assertRegex(self.page, r"\.cpalbtn\[aria-disabled=\"true\"\]")
        self.assertRegex(self.page, r':root\[data-palette="contrast"\] \.cpalbtn\[aria-disabled="true"\] \{ border-style: dashed;')
        for box in ("#dragchip", "#layoutline"):
            self.assertIn("pointer-events: none", re.search(rf"^{box} \{{[^}}]*\}}", self.page, re.M).group(0))
        # Every palette card has a glyph.
        glyphs = re.search(r"^function cardGlyph\(.*?^}", self.page, re.S | re.M).group(0)
        for card in CARDS:
            self.assertRegex(glyphs, rf"\n    {card}: \[")


if __name__ == "__main__":
    unittest.main()
