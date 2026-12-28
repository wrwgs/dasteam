# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The dashboard's cards (docs/dashboard.md, "Layout"): the user's columns of cards, one saved record per browser.
A card has a minimum size; a move goes anywhere and removes the columns it leaves empty, a column
added with the button stays until the next move ends; a card shown for the first time goes to the
end of the shortest column, a terminal card below the roster and its terminals, the file card next
to the terminal card it was opened from, and a card shown again to its last place; terminal cards are saved by team and member; Reset gives the default; a
phone has one column; applying an arrangement moves only the cards whose place changed."""

from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"

# The page's functions of the record, evaluated in Node.
MODEL = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
eval(["CARD_MIN", "cardMin", "cardOwn", "LAYOUT_COL_W", "LAYOUT_DEFAULT", "LAYOUT_PLACED", "termId", "layoutCopy", "layoutColMin", "layoutColWidth", "layoutKey", "termTeam", "CARD_PALETTE", "layoutClosed"]
       .map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n") + "\n"
     + ["layoutTidy", "layoutFind", "layoutIds", "layoutDefault", "layoutHide", "layoutShow", "layoutOnPage", "layoutPage", "layoutReconcile", "layoutLeave", "layoutMove", "layoutInsertColumn", "layoutAddColumn", "layoutMoveColumn",
        "layoutSizeColumn", "layoutSizeCard", "layoutOpen", "layoutForget", "layoutReset", "layoutLoad", "layoutPhone", "layoutMigration"].map(fn).join("\n")
     + "\nglobalThis.L = { CARD_MIN, cardMin, LAYOUT_COL_W, LAYOUT_GAP, LAYOUT_PAD, layoutColWidth, layoutDefault, layoutReconcile, layoutMove,"
     + " layoutAddColumn, layoutMoveColumn, layoutSizeColumn, layoutSizeCard, layoutOpen, layoutForget, layoutReset, layoutLoad, layoutPhone, layoutIds, layoutPage, layoutLeave, layoutMigration, layoutKey };");
const BASE = ["team", "queue", "prs", "messages", "tasks", "alerts"];
const cols = rec => rec.cols.map(c => c.cards.map(x => x.id));
const ids = rec => rec.cols.map(c => c.id);
const flat = () => 0;  // every column equally high
// An arrangement in two columns that share the page's width: what the tests below change.
const twoColumns = (shown, width) => {
  const cols = [["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"]].map(ids => ids.filter(id => shown.includes(id))).filter(ids => ids.length);
  const room = width - 32 - (cols.length - 1) * 14, n = cols.length;
  return { v: 2, next: n, places: {}, open: [], cols: cols.map((ids, i) => ({ id: i, w: Math.max(340, Math.floor(room / n) + (i < room % n ? 1 : 0)), cards: ids.map(id => ({ id, h: null })) })) };
};
"""

# A minimal DOM for the page's functions that place the cards, with the page's text (`page`, `pick`).
DOM = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
// A minimal DOM that counts every move of a node that already has a parent, by its id.
const moved = [];
class Node {
  constructor(tag, id) { this.tag = tag; this.id = id || ""; this.children = []; this.parentNode = null; this.hidden = false; this.style = {}; this.className = "";
                         this.classList = { on: new Set(), toggle(c, v) { v ? this.on.add(c) : this.on.delete(c); }, contains(c) { return this.on.has(c); } }; }
  detach() { if (this.parentNode) { this.parentNode.children = this.parentNode.children.filter(x => x !== this); moved.push(this.id); } }
  append(...kids) { for (const k of kids) { k.detach(); k.parentNode = this; this.children.push(k); } }
  insertBefore(k, ref) { k.detach(); k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k); }
  remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; }
}
const main = new Node("main"), hidden = new Node("div", "area-hidden"), secs = {};
for (const n of ["team", "prs", "tasks", "queue", "alerts", "messages", "file"]) hidden.append(secs["sec-" + n] = new Node("section", "sec-" + n));
const el = (tag, attrs, ...kids) => { const n = new Node(tag); n.className = attrs.class; n.append(...kids); return n; };
// The window: `innerWidth` with its vertical scrollbar, `clientWidth` without (set by a test).
const resetButton = { addEventListener(type, f) { this.click = f; } };
const document = { documentElement: { clientWidth: 0 }, querySelector: () => main,
                   getElementById: id => secs[id] || { "area-hidden": hidden, layoutreset: resetButton }[id] };
const term = { cards: new Map() };
const ada = { id: "term:t/ada", box: new Node("section", "term-ada") };
term.cards.set(ada.id, ada);
const fileCards = new Map();
const f1 = { id: "file:host:box-a:/w/a.md", box: new Node("section", "fcard-a") };
const f2 = { id: "file:host:box-b:/w/b.md", box: new Node("section", "fcard-b") };
fileCards.set(f1.id, f1);
fileCards.set(f2.id, f2);
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestCards(unittest.TestCase):
    def node(self, script: str) -> None:
        subprocess.run(["node", "-e", MODEL + script, str(PAGE)], check=True)

    def test_default_and_minimum_sizes(self) -> None:
        self.node(r"""
// A new browser: two columns, Team, Queue and PRs, then Messages, Tasks and Alerts, sharing the
// window's width; no terminal card is open, no card has a height of its own.
let rec = twoColumns(BASE, 1600);
assert.deepEqual(cols(rec), [["team", "queue", "prs"], ["messages", "tasks", "alerts"]]);
assert.deepEqual(rec.cols.map(c => c.w), [777, 777]);  // (1600 - 32 - 14) / 2
assert.deepEqual([rec.open, rec.places], [[], {}]);
assert.ok(rec.cols.every(c => c.cards.every(x => x.h === null)));
// A card not shown is not placed; a column it leaves empty is not there; a narrow window gives each
// column at least a new column's width.
assert.deepEqual(cols(twoColumns(["team", "queue", "prs"], 1600)), [["team", "queue", "prs"]]);
assert.deepEqual(twoColumns(BASE, 500).cols.map(c => c.w), [340, 340]);
// The minimum sizes, by card (a terminal card and each dynamic file card by its kind).
assert.deepEqual(["queue", "team", "messages", "tasks", "alerts", "prs", "term:t/ada", "file", "file:host:box-a:/w/a.md"].map(L.cardMin),
                 [[390, 200], [255, 160], [340, 200], [340, 160], [255, 120], [340, 120], [660, 240], [480, 240], [480, 240]]);
// A column is as wide as the user made it, at least its widest card's minimum; a drag below the
// minimum stops at it, for a column's width and for a card's height alike.
rec = twoColumns(BASE, 1000);
assert.deepEqual(rec.cols.map(c => c.w), [477, 477]);
assert.deepEqual(rec.cols.map(L.layoutColWidth), [477, 477]);  // both columns exceed their cards' minimums
rec = L.layoutSizeColumn(rec, 1, 200);
assert.equal(rec.cols[1].w, 340);
rec = L.layoutSizeColumn(rec, 0, 900.4);
assert.equal(rec.cols[0].w, 900);
rec = L.layoutSizeCard(rec, "queue", 50);
assert.equal(rec.cols[0].cards[1].h, 200);
rec = L.layoutSizeCard(rec, "alerts", 333.6);
assert.equal(rec.cols[1].cards[2].h, 334);
// A card whose content is shorter than the table's minimum may be dragged down to its content.
rec = L.layoutSizeCard(rec, "alerts", 60, 71);
assert.equal(rec.cols[1].cards[2].h, 71);
""")

    def test_moves_and_columns(self) -> None:
        self.node(r"""
let rec = twoColumns(BASE, 1600);
// A card goes to any column and any place in it.
rec = L.layoutMove(rec, "alerts", 0, 1);
assert.deepEqual(cols(rec), [["team", "alerts", "queue", "prs"], ["messages", "tasks"]]);
rec = L.layoutMove(rec, "team", 0, 2);  // its place among the column's other cards
assert.deepEqual(cols(rec), [["alerts", "queue", "team", "prs"], ["messages", "tasks"]]);
// "+ Column": an empty column at the right end, kept while it is empty until the next move ends.
rec = L.layoutAddColumn(rec);
assert.deepEqual([ids(rec), cols(rec)[2]], [[0, 1, 2], []]);
assert.deepEqual([rec.cols[2].w, L.layoutColWidth(rec.cols[2])], [null, L.LAYOUT_COL_W]);  // a new column's width, until the user sizes it
rec = L.layoutAddColumn(rec);
rec = L.layoutMove(rec, "prs", 3, 0);  // the move ends: the other empty one goes, this one has a card
assert.deepEqual([ids(rec), cols(rec)], [[0, 1, 3], [["alerts", "queue", "team"], ["messages", "tasks"], ["prs"]]]);
rec = L.layoutAddColumn(rec);
assert.equal(rec.cols[3].id, 4);  // ids are not reused
rec = L.layoutMove(rec, "team", 0, 0);  // a move within a column ends too: the empty column goes
assert.deepEqual(ids(rec), [0, 1, 3]);
// A column a move leaves empty is removed at once, and those to its right shift left.
rec = L.layoutMove(rec, "messages", 0, 9);
rec = L.layoutMove(rec, "tasks", 3, 0);
assert.deepEqual([ids(rec), cols(rec)], [[0, 3], [["team", "alerts", "queue", "messages"], ["tasks", "prs"]]]);
// A move never fails for lack of room: a column takes the widest minimum of its cards.
rec = L.layoutSizeColumn(rec, 3, 340);
rec = L.layoutMove(rec, "queue", 3, 0);
assert.deepEqual([rec.cols[1].w, L.layoutColWidth(rec.cols[1])], [340, 390]);
""")

    def test_a_column_goes_to_any_place(self) -> None:
        self.node(r"""
const start = L.layoutAddColumn(twoColumns(BASE, 1600));
assert.deepEqual(ids(start), [0, 1, 2]);
// A new column at a gap: left of the column named, at the left edge too; at the right end with none named
// or when that column went meanwhile.
assert.deepEqual(ids(L.layoutAddColumn(start, { before: 1 })), [0, 3, 1, 2]);
assert.deepEqual(ids(L.layoutAddColumn(start, { before: 0 })), [3, 0, 1, 2]);
assert.deepEqual([ids(L.layoutAddColumn(start, null)), ids(L.layoutAddColumn(start, { before: 77 }))], [[0, 1, 2, 3], [0, 1, 2, 3]]);
const mid = L.layoutAddColumn(start, { before: 1 });
assert.deepEqual([mid.cols[1], mid.next], [{ id: 3, w: null, cards: [], kept: true }, 4]);
assert.deepEqual(L.layoutLoad(JSON.stringify(mid)), mid);
// A column moves with its cards and its width, and the empty ones stay; beside itself nothing changes.
const moved = L.layoutMoveColumn(L.layoutSizeColumn(start, 1, 700), 1, { before: 0 });
assert.deepEqual([ids(moved), cols(moved)[0], moved.cols[0].w], [[1, 0, 2], ["messages", "tasks", "alerts"], 700]);
assert.deepEqual(ids(L.layoutMoveColumn(start, 0, { before: 2 })), [1, 0, 2]);
assert.deepEqual(ids(L.layoutMoveColumn(start, 0, null)), [1, 2, 0]);
for (const gap of [{ before: 1 }, { before: 2 }]) assert.deepEqual(L.layoutMoveColumn(start, 1, gap), start);
""")

    def test_cards_shown_and_hidden(self) -> None:
        self.node(r"""
// Column heights in px, for the shortest column.
const tall = { 0: 900, 1: 300, 2: 300 }, height = id => tall[id];
let rec = twoColumns(BASE, 1600);
// A card that [web] layout no longer names leaves, its place kept; shown again, it is back there.
rec = L.layoutSizeCard(rec, "queue", 400);
rec = L.layoutReconcile(rec, BASE.filter(id => id !== "queue"), height);
assert.deepEqual(cols(rec), [["team", "prs"], ["messages", "tasks", "alerts"]]);
assert.deepEqual(rec.places.queue, { col: 0, at: 1, h: 400 });
rec = L.layoutReconcile(rec, BASE, height);
assert.deepEqual(cols(rec), [["team", "queue", "prs"], ["messages", "tasks", "alerts"]]);
assert.deepEqual([rec.cols[0].cards[1].h, rec.places], [400, {}]);
// A card shown for the first time (the file card) goes to the end of the shortest column, the
// leftmost of equals.
rec = L.layoutAddColumn(rec);
let r2 = L.layoutReconcile(rec, [...BASE, "file"], height);
assert.deepEqual(cols(r2)[1], ["messages", "tasks", "alerts", "file"]);
r2 = L.layoutReconcile(rec, [...BASE, "file"], id => ({ 0: 900, 1: 300, 2: 0 })[id]);
assert.deepEqual(cols(r2)[2], ["file"]);
// Not shown, a tab's own card stays where it is: another tab, which does not show it, leaves it alone.
assert.deepEqual(cols(L.layoutReconcile(r2, BASE, height)), cols(r2));
assert.deepEqual(L.layoutPage(r2, BASE).map(c => c.id), [0, 1]);
// Closed (layoutLeave), its place is kept; the column it leaves empty goes at once. Shown again, back
// at its place when its column is there, else by the rule again.
let r3 = L.layoutReconcile(L.layoutLeave(r2, "file"), BASE, height);
assert.deepEqual([r3.places.file, ids(r3)], [{ col: 2, at: 0, h: null }, [0, 1]]);
assert.deepEqual(cols(L.layoutReconcile(r3, [...BASE, "file"], height))[1], ["messages", "tasks", "alerts", "file"]);
r3 = L.layoutReconcile(L.layoutLeave(L.layoutMove(r2, "file", 1, 1), "file"), BASE, height);
assert.deepEqual(cols(L.layoutReconcile(r3, [...BASE, "file"], height))[1], ["messages", "file", "tasks", "alerts"]);
// No card placed and none shown before: a column for the first.
assert.deepEqual(cols(L.layoutReconcile({ v: 2, next: 0, cols: [], places: {}, open: [] }, ["tasks"], flat)), [["tasks"]]);
""")

    def test_an_empty_column_goes_at_once(self) -> None:
        self.node(r"""
const ada = "term:t/ada", bob = "term:t/bob";
const open = (rec, id, shown) => L.layoutReconcile(L.layoutOpen(rec, id, true), shown, flat);
const close = (rec, id, shown) => L.layoutReconcile(L.layoutOpen(rec, id, false), shown, flat);
let rec = open(twoColumns(BASE, 1600), ada, [...BASE, ada]);
rec = L.layoutMove(L.layoutAddColumn(rec), ada, 2, 0);  // the terminal card alone in a column of its own
rec = L.layoutAddColumn(rec);                           // and an empty column added with the button
assert.deepEqual([ids(rec), cols(rec)[2], cols(rec)[3]], [[0, 1, 2, 3], [ada], []]);
// A card closed (its x) that leaves its column empty: the column goes at once. The column added with
// the button stays, a close elsewhere being no move.
rec = close(rec, ada, BASE);
assert.deepEqual([ids(rec), cols(rec)[2], rec.places[ada]], [[0, 1, 3], [], { col: 2, at: 0, h: null }]);
// Reopened, its column gone: by the rule, below the roster.
rec = open(rec, ada, [...BASE, ada]);
assert.deepEqual([ids(rec), cols(rec)[0]], [[0, 1, 3], ["team", ada, "queue", "prs"]]);
// Saved and read back, the column added with the button is still kept; the next move ends: it goes.
assert.deepEqual(L.layoutLoad(JSON.stringify(rec)), rec);
rec = L.layoutMove(rec, "team", 0, 0);
assert.deepEqual(ids(rec), [0, 1]);
// A card that lands in a column added with the button ends its keeping: emptied, it goes at once.
rec = L.layoutMove(L.layoutAddColumn(rec), ada, 4, 0);
assert.deepEqual(ids(close(rec, ada, BASE)), [0, 1]);
// Any other cause alike: a card no longer shown, the file card closing, a terminal card removed.
rec = L.layoutMove(L.layoutAddColumn(rec), "alerts", 5, 0);
assert.deepEqual(ids(L.layoutReconcile(rec, [...BASE.filter(id => id !== "alerts"), ada], flat)), [0, 1, 4]);
rec = L.layoutMove(L.layoutReconcile(L.layoutAddColumn(rec), [...BASE, ada, "file"], flat), "file", 6, 0);
assert.deepEqual(ids(L.layoutReconcile(L.layoutLeave(rec, "file"), [...BASE, ada], flat)), [0, 1, 4, 5]);
rec = L.layoutMove(open(L.layoutAddColumn(rec), bob, [...BASE, ada, "file", bob]), bob, 7, 0);
assert.deepEqual(ids(L.layoutForget(rec, [bob])), [0, 1, 4, 5, 6]);
// A saved record with an empty column not added with the button: the column is not there.
const saved = { v: 2, next: 3, places: {}, open: [], cols: [{ id: 0, w: 400, cards: [{ id: "team", h: null }] }, { id: 1, w: 400, cards: [] },
                                                          { id: 2, w: 400, cards: [], kept: true }] };
assert.deepEqual(ids(L.layoutLoad(JSON.stringify(saved))), [0, 2]);
""")

    # The file card opens next to the terminal card it was opened from (`openers`): default columns,
    # Ada's terminal below the roster (column 0), Bob's on top of column 1.
    FILE = r"""
const ada = "term:t/ada", bob = "term:t/bob", file = { file: ada };
const open = (rec, id, shown) => L.layoutReconcile(L.layoutOpen(rec, id, true), shown, flat);
let rec = open(open(twoColumns(BASE, 1600), ada, [...BASE, ada]), bob, [...BASE, ada, bob]);
rec = L.layoutMove(rec, bob, 1, 0);
const shown = [...BASE, ada, bob];
assert.deepEqual(cols(rec), [["team", ada, "queue", "prs"], [bob, "messages", "tasks", "alerts"]]);
const tall = { 0: 0, 1: 900 }, height = id => tall[id];
"""

    def test_the_file_card_opens_below_its_terminal_card(self) -> None:
        # Below the top of its column: directly below it, whatever the columns' heights (the shortest
        # column is not the rule here).
        self.node(self.FILE + r"""
const r = L.layoutReconcile(rec, [...shown, "file"], id => ({ 0: 900, 1: 0 })[id], file);
assert.deepEqual(cols(r), [["team", ada, "file", "queue", "prs"], [bob, "messages", "tasks", "alerts"]]);
""")

    def test_the_file_card_of_a_top_card_opens_on_top_of_the_right_column(self) -> None:
        self.node(self.FILE + r"""
const r = L.layoutReconcile(L.layoutMove(rec, bob, 0, 0), [...shown, "file"], height, { file: bob });
assert.deepEqual(cols(r), [[bob, "team", ada, "queue", "prs"], ["file", "messages", "tasks", "alerts"]]);
""")

    def test_the_file_card_of_a_top_card_in_the_rightmost_column_opens_on_top_of_the_left_one(self) -> None:
        self.node(self.FILE + r"""
let r = L.layoutReconcile(rec, [...shown, "file"], height, { file: bob });
assert.deepEqual(cols(r), [["file", "team", ada, "queue", "prs"], [bob, "messages", "tasks", "alerts"]]);
// Closed, it keeps its height; opened again from another terminal card, it goes next to that one.
r = L.layoutSizeCard(L.layoutReconcile(rec, [...shown, "file"], height, file), "file", 500);
r = L.layoutReconcile(L.layoutLeave(r, "file"), shown, height, file);
assert.deepEqual(r.places.file, { col: 0, at: 2, h: 500 });
r = L.layoutReconcile(r, [...shown, "file"], height, { file: bob });
assert.deepEqual([cols(r)[0], r.cols[0].cards[0]], [["file", "team", ada, "queue", "prs"], { id: "file", h: 500 }]);
// Open, it stays where it is: a file opened from it, or from another terminal, does not move it.
assert.deepEqual(cols(L.layoutReconcile(r, [...shown, "file"], height, file)), cols(r));
""")

    def test_the_file_card_of_the_top_card_of_the_only_column_opens_below_it(self) -> None:
        self.node(self.FILE + r"""
const one = { v: 2, next: 1, places: {}, open: [ada], cols: [{ id: 0, w: 700, cards: [{ id: ada, h: null }, { id: "team", h: null }] }] };
assert.deepEqual(cols(L.layoutReconcile(one, [ada, "team", "file"], flat, file)), [[ada, "file", "team"]]);
""")

    def test_without_an_opener_the_placement_is_unchanged(self) -> None:
        # No opener, or one not placed: back at its last place, else the end of the shortest column;
        # other cards are not placed by an opener.
        self.node(self.FILE + r"""
assert.deepEqual(cols(L.layoutReconcile(rec, [...shown, "file"], height))[0], ["team", ada, "queue", "prs", "file"]);
assert.deepEqual(cols(L.layoutReconcile(rec, [...shown, "file"], height, { file: "term:t/gone" }))[0], ["team", ada, "queue", "prs", "file"]);
const noQueue = L.layoutReconcile(rec, shown.filter(id => id !== "queue"), height);
assert.deepEqual(cols(L.layoutReconcile(noQueue, shown, height, file))[0], ["team", ada, "queue", "prs"]);
""")

    def test_a_new_terminal_card_goes_below_the_roster(self) -> None:
        self.node(r"""
const ada = "term:t/ada", bob = "term:t/bob", cy = "term:t/cy", dan = "term:t/dan";
const open = (rec, id, shown) => L.layoutReconcile(L.layoutOpen(rec, id, true), shown, flat);
// Opened from the roster: in the roster's own column, directly below the roster card, after the
// terminal cards already directly below it, so they stack in the order they opened.
let rec = open(twoColumns(BASE, 1600), ada, [...BASE, ada]);
assert.deepEqual(cols(rec), [["team", ada, "queue", "prs"], ["messages", "tasks", "alerts"]]);
rec = open(rec, bob, [...BASE, ada, bob]);
assert.deepEqual(cols(rec)[0], ["team", ada, bob, "queue", "prs"]);
// Only those directly below count: one moved away, the next goes after those still there.
rec = open(L.layoutMove(rec, ada, 1, 3), cy, [...BASE, ada, bob, cy]);
assert.deepEqual(cols(rec), [["team", bob, cy, "queue", "prs"], ["messages", "tasks", "alerts", ada]]);
// The roster moved: the next one follows it, into its new column, wherever the roster is in it.
rec = open(L.layoutMove(rec, "team", 1, 1), dan, [...BASE, ada, bob, cy, dan]);
assert.deepEqual(cols(rec), [[bob, cy, "queue", "prs"], ["messages", "team", dan, "tasks", "alerts", ada]]);
// Several shown at once with no place (a reload in a new browser): below the roster, in order.
const two = L.layoutReconcile({ ...twoColumns(BASE, 1600), open: [ada, bob] }, [...BASE, ada, bob], flat);
assert.deepEqual(cols(two)[0], ["team", ada, bob, "queue", "prs"]);
// A card closed reopens at its last place while its column is there.
rec = L.layoutReconcile(L.layoutOpen(rec, ada, false), [...BASE, bob, cy, dan], flat);
rec = open(rec, ada, [...BASE, ada, bob, cy, dan]);
assert.deepEqual(cols(rec)[1], ["messages", "team", dan, "tasks", "alerts", ada]);
// The roster not placed: the end of the shortest column, as for any other card.
const none = BASE.filter(id => id !== "team");
assert.deepEqual(cols(open(twoColumns(none, 1600), ada, [...none, ada])), [["queue", "prs", ada], ["messages", "tasks", "alerts"]]);
""")

    def test_terminal_cards(self) -> None:
        self.node(r"""
const ada = "term:t/ada", bob = "term:t/bob", eve = "term:u/eve";
let rec = twoColumns(BASE, 1600);
// Opened from the roster: below the roster card (test_a_new_terminal_card_goes_below_the_roster).
rec = L.layoutOpen(rec, ada, true);
assert.deepEqual(rec.open, [ada]);
rec = L.layoutReconcile(rec, [...BASE, ada], flat);
assert.deepEqual(cols(rec)[0], ["team", ada, "queue", "prs"]);
// Sized, moved and closed: it reopens at its last place and height.
rec = L.layoutSizeCard(L.layoutMove(rec, ada, 1, 1), ada, 500);
rec = L.layoutReconcile(L.layoutOpen(rec, ada, false), BASE, flat);
assert.deepEqual([rec.open, cols(rec)[1], rec.places[ada]], [[], ["messages", "tasks", "alerts"], { col: 1, at: 1, h: 500 }]);
rec = L.layoutReconcile(L.layoutOpen(rec, ada, true), [...BASE, ada], flat);
assert.deepEqual([cols(rec)[1], rec.cols[1].cards[1]], [["messages", ada, "tasks", "alerts"], { id: ada, h: 500 }]);
// Saved by team and member: another team shown, this team's open cards leave the page and stay open,
// in their places; shown again, they are back there.
rec = L.layoutReconcile(L.layoutOpen(rec, eve, true), [...BASE, eve], flat);
assert.deepEqual([rec.open, cols(rec)], [[ada, eve], [["team", eve, "queue", "prs"], ["messages", ada, "tasks", "alerts"]]]);
assert.deepEqual(L.layoutPage(rec, [...BASE, eve]).map(c => c.cards.map(x => x.id)), [["team", eve, "queue", "prs"], ["messages", "tasks", "alerts"]]);
rec = L.layoutReconcile(rec, [...BASE, ada], flat);
assert.deepEqual(cols(rec), [["team", eve, "queue", "prs"], ["messages", ada, "tasks", "alerts"]]);
assert.deepEqual(L.layoutPage(rec, [...BASE, ada]).map(c => c.cards.map(x => x.id)), [["team", "queue", "prs"], ["messages", ada, "tasks", "alerts"]]);
// A member removed: its card goes, with its place and its being open.
rec = L.layoutForget(rec, [ada, eve]);
assert.deepEqual([rec.open, rec.places, L.layoutIds(rec).filter(id => id.startsWith("term:"))], [[], {}, []]);
""")

    def test_an_open_terminal_card_of_a_team_not_shown_keeps_its_column(self) -> None:
        # The owner's arrangement (12-19): terminal cards in columns of their own. Another team shown
        # (or a reload before the team's first snapshot) takes them off the page, not out of their
        # columns: shown again, they are where they were, in their order and at their heights.
        self.node(r"""
const ada = "term:t/ada", bob = "term:t/bob", eve = "term:u/eve";
const open = (rec, id, shown) => L.layoutReconcile(L.layoutOpen(rec, id, true), shown, flat);
let rec = open(open(twoColumns(BASE, 1600), ada, [...BASE, ada]), bob, [...BASE, ada, bob]);
rec = L.layoutAddColumn(rec);
rec = L.layoutMove(L.layoutMove(rec, ada, 2, 0), bob, 2, 1);
rec = L.layoutSizeCard(L.layoutSizeColumn(rec, 2, 900), bob, 500);
const arranged = cols(rec);
assert.deepEqual(arranged, [["team", "queue", "prs"], ["messages", "tasks", "alerts"], [ada, bob]]);
// Team u shown: t's column waits off the page; u's card opens below the roster, never into it.
let other = open(rec, eve, [...BASE, eve]);
assert.deepEqual(cols(other)[2], [ada, bob]);
assert.deepEqual(L.layoutPage(other, [...BASE, eve]).map(c => c.id), [0, 1]);
assert.deepEqual(cols(other)[0], ["team", eve, "queue", "prs"]);
// A card that comes in by the shortest column never goes to a column off the page.
const low = id => ({ 0: 900, 1: 900, 2: 0 })[id];
assert.deepEqual(cols(L.layoutReconcile(other, [...BASE, eve, "file"], low))[2], [ada, bob]);
// Saved and read back (a reload) in either view, and t shown again: as arranged, Bob at 500 px.
other = L.layoutLoad(JSON.stringify(other));
const back = L.layoutReconcile(other, [...BASE, ada, bob], flat);
assert.deepEqual(L.layoutPage(back, [...BASE, ada, bob]).map(c => c.cards.map(x => x.id)), arranged);
assert.deepEqual([back.cols[2].w, back.cols[2].cards[1].h], [900, 500]);
// A move on the page counts the cards on it: eve to the top of column 1, then to after "messages".
let moved = L.layoutMove(other, eve, 2, 0, [...BASE, eve]);
assert.deepEqual(cols(moved)[2], [ada, bob, eve], "a column off the page: after its last card");
moved = L.layoutMove(back, ada, 1, 1, [...BASE, ada, bob]);
assert.deepEqual(cols(moved)[1], ["messages", ada, "tasks", "alerts"]);
// Closed (its x), it leaves its column as before: the column goes when it empties.
const closed = L.layoutReconcile(L.layoutOpen(L.layoutOpen(back, ada, false), bob, false), BASE, flat);
assert.deepEqual(ids(closed), [0, 1]);
""")

    def test_the_browsers_record_of_before_migrates_into_its_teams_and_the_all_teams_view(self) -> None:
        # The browser's single record of before (`dasteam-layout`) was saved for the teams whose terminal
        # cards it holds open: one window's record held every team it had shown. Each such team gets it
        # with only its own terminal cards; the all-teams view gets it whole; a record holding no open
        # terminal card names no team and goes to the all-teams view only.
        self.node(r"""
const ada = "term:simp/ada", bob = "term:simp/bob", eve = "term:perf/eve", old = "term:gone/x";
const open = (rec, id, shown) => L.layoutReconcile(L.layoutOpen(rec, id, true), shown, flat);
// As a window on simp saved it before (perf's terminal not shown: out of its column, its place
// kept); simp's in a column of their own, with PRs; a closed card of another team has a place.
let rec = open(open(open(twoColumns(BASE, 1600), eve, [...BASE, eve]), ada, [...BASE, ada]), bob, [...BASE, ada, bob]);
rec = L.layoutAddColumn(rec);
rec = L.layoutMove(L.layoutMove(L.layoutMove(rec, ada, 2, 0), bob, 2, 1), "prs", 2, 2);
rec = L.layoutLeave(rec, eve);  // the page of before took a terminal card of a team not shown out
rec.places[old] = { col: 0, at: 0, h: null };
const before = JSON.parse(JSON.stringify(rec));
const out = Object.fromEntries(L.layoutMigration(rec));
assert.deepEqual(Object.keys(out), ["dasteam-layout:all", "dasteam-layout:team:perf", "dasteam-layout:team:simp"]);
assert.deepEqual(out["dasteam-layout:all"], before);
assert.deepEqual([cols(out["dasteam-layout:team:simp"]), out["dasteam-layout:team:simp"].open, Object.keys(out["dasteam-layout:team:simp"].places)],
                 [[["team", "queue"], ["messages", "tasks", "alerts"], [ada, bob, "prs"]], [ada, bob], []]);
assert.deepEqual([cols(out["dasteam-layout:team:perf"]), out["dasteam-layout:team:perf"].open, out["dasteam-layout:team:perf"].places[eve]],
                 [[["team", "queue"], ["messages", "tasks", "alerts"], ["prs"]], [eve], { col: 0, at: 1, h: null }]);
// As the page of 267 saved it (every team's open terminal cards in their columns): each team's in its own.
const held = L.layoutReconcile(L.layoutOpen(rec, eve, true), [...BASE, ada, bob], flat);
const both = Object.fromEntries(L.layoutMigration(L.layoutMove(L.layoutReconcile(held, [...BASE, eve], flat), eve, 1, 0, [...BASE, eve])));
assert.deepEqual([cols(both["dasteam-layout:team:perf"])[1], cols(both["dasteam-layout:team:simp"])[2]], [[eve, "messages", "tasks", "alerts"], [ada, bob, "prs"]]);
assert.deepEqual(rec, before, "the record itself is unchanged");
// Holding no open terminal card: the all-teams view only.
assert.deepEqual(L.layoutMigration(twoColumns(BASE, 1600)).map(x => x[0]), ["dasteam-layout:all"]);
assert.equal(L.layoutKey(null), "dasteam-layout:all");
""")

    def test_saved_record_and_reset(self) -> None:
        self.node(r"""
// A record saved and read back is the same; an older one (arrangements by column count) or none
// gives the default (null); entries it cannot use are left out.
let rec = L.layoutReconcile(L.layoutOpen(L.layoutAddColumn(twoColumns(BASE, 1600)), "term:t/ada", true), [...BASE, "term:t/ada"], flat);
rec = L.layoutReconcile(L.layoutSizeCard(rec, "prs", 300), BASE.filter(id => id !== "alerts"), flat);
assert.deepEqual(L.layoutLoad(JSON.stringify(rec)), rec);
assert.equal(L.layoutLoad(JSON.stringify({ 2: { cols: [["team"], ["queue"]], fr: null } })), null);
assert.equal(L.layoutLoad(null), null);
assert.equal(L.layoutLoad("{"), null);
const bad = { v: 2, next: 0, cols: [{ id: 4, w: -1, cards: [{ id: "team", h: "x" }, { id: "bogus" }, { id: "team" }, null] }, { id: 4, cards: [] }, { cards: [] }],
              places: { queue: { col: 4, at: 0, h: null }, team: { col: 4, at: 1 }, nope: { col: 1, at: 0 } }, open: ["term:t/a", "term:t/a", "queue"] };
assert.deepEqual(L.layoutLoad(JSON.stringify(bad)), { v: 2, next: 5, cols: [{ id: 4, w: null, cards: [{ id: "team", h: null }] }],
                                                     places: { queue: { col: 4, at: 0, h: null } }, open: ["term:t/a"] });
// Reset layout: the default arrangement of the cards shown, the open terminal cards kept and placed
// as when they open; every other card closed, without a place.
const reset = L.layoutReset(rec, [...BASE.filter(id => id !== "alerts"), "term:t/ada"], 1600, flat);
assert.deepEqual(cols(reset), [["team", "term:t/ada"]]);
assert.deepEqual(reset.closed, ["queue", "machines", "prs", "messages", "tasks", "alerts", "tokens"]);
assert.deepEqual([reset.open, reset.places], [["term:t/ada"], {}]);
assert.ok(reset.cols.every(c => c.cards.every(x => x.h === null)));
""")

    def test_phone_is_one_column(self) -> None:
        self.node(r"""
// The roster, the open terminal cards under it, then the others, in the order shown.
assert.deepEqual(L.layoutPhone(["queue", "team", "prs", "term:t/a", "file", "term:t/b"]), ["team", "term:t/a", "term:t/b", "queue", "prs", "file"]);
assert.deepEqual(L.layoutPhone(["queue", "term:t/a"]), ["term:t/a", "queue"]);
""")

    def test_apply_moves_only_changed_cards(self) -> None:
        subprocess.run(["node", "-e", DOM + r"""
eval(["CARD_MIN", "cardMin", "cardFills"].map(n => pick(new RegExp("^const " + n + " = .*$", "m"))).join("\n") + "\n"
     + ["layoutOrder", "setChildren", "layoutColumn", "cardNode", "applyLayout", "layoutCardMinHeight"].map(n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n")
     + "\nglobalThis.apply = applyLayout; globalThis.cardFills = cardFills;");
// The lowest a card is dragged to: the table's minimum, or less when its content is shorter; the
// card's own height is put back.
const fakeCard = natural => ({ style: { height: "300px" }, getBoundingClientRect() { return { height: this.style.height ? parseFloat(this.style.height) : natural }; } });
const short = fakeCard(70.4), tall = fakeCard(500);
assert.deepEqual([layoutCardMinHeight(short, "prs"), short.style.height], [71, "300px"]);
assert.deepEqual([layoutCardMinHeight(tall, "prs"), tall.style.height], [120, "300px"]);
// A card whose body fills its height (terminal, file view) measures tiny when sized: its table
// minimum stays.
const filled = fakeCard(30);
assert.deepEqual(["term:t/ada", "file", "file:host:box-a:/w/a.md"].map(id => layoutCardMinHeight(filled, id)), [240, 240, 240]);
assert.deepEqual(["term:t/ada", "file", "file:host:box-a:/w/a.md", "prs", "queue"].map(id => cardFills(id)), [true, true, true, false, false]);
const plan = (...cs) => ({ phone: false, cols: cs.map(([id, width, cards]) => ({ id, width, cards: cards.map(c => typeof c === "string" ? { id: c, h: null } : c) })) });
const shape = () => main.children.map(w => [w._col, w._box.children.map(s => s.id)]);
moved.length = 0;
// The first plan builds the columns, each its width; a sized card has its height, an unsized one
// none (it takes its content's height, however short); no card has a minimum height of its own: it
// bounds the drag only.
apply(plan([0, 700, ["team", "queue", { id: "prs", h: 300 }]], [1, 400, ["messages", "tasks", "alerts"]]));
assert.deepEqual(shape(), [[0, ["sec-team", "sec-queue", "sec-prs"]], [1, ["sec-messages", "sec-tasks", "sec-alerts"]]]);
assert.deepEqual(main.children.map(w => w.style.width), ["700px", "400px"]);
assert.deepEqual([secs["sec-prs"].style.height, secs["sec-prs"].classList.contains("sized"), secs["sec-team"].style.height], ["300px", true, ""]);
assert.deepEqual([secs["sec-queue"].style.minHeight, secs["sec-prs"].style.minHeight, secs["sec-team"]._cardId], [undefined, undefined, "team"]);  // never set
assert.deepEqual(hidden.children.map(s => s.id), ["sec-file"]);
// The same plan again moves nothing.
moved.length = 0;
apply(plan([0, 700, ["team", "queue", { id: "prs", h: 300 }]], [1, 400, ["messages", "tasks", "alerts"]]));
assert.deepEqual(moved, []);
// One card to another column, or to another place in its own: only it moves. A terminal card is
// placed from its member's card; an empty column (added with the button) shows its drop zone.
apply(plan([0, 700, ["team", "queue", "prs", "alerts"]], [1, 400, ["messages", "tasks"]], [2, 340, []]));
assert.deepEqual(moved, ["sec-alerts"]);
assert.deepEqual(main.children.map(w => w._empty.hidden), [true, true, false]);
assert.equal(secs["sec-prs"].classList.contains("sized"), false);
moved.length = 0;
apply(plan([0, 700, ["queue", "prs", "alerts", "team"]], [2, 340, ["term:t/ada"]], [1, 400, ["messages", "tasks"]]));
assert.deepEqual(moved.filter(Boolean), ["sec-team"]);  // and a column element: their order changed
assert.deepEqual(shape().map(c => c[0]), [0, 2, 1]);
assert.equal(ada.box.parentNode, main.children[1]._box);
// A column no longer in the plan goes; its cards, when not placed elsewhere, wait in the hidden area.
moved.length = 0;
apply(plan([0, 700, ["queue", "prs", "alerts", "team", "messages"]]));
assert.deepEqual(shape(), [[0, ["sec-queue", "sec-prs", "sec-alerts", "sec-team", "sec-messages"]]]);
assert.deepEqual(hidden.children.map(s => s.id).sort(), ["sec-file", "sec-tasks", "term-ada"]);
// A phone: one column, no widths, no heights.
apply({ phone: true, cols: [{ id: -1, width: 0, cards: [{ id: "team", h: null }, { id: "queue", h: 300 }] }] });
assert.deepEqual([main.children[0].style.width, secs["sec-queue"].style.height, secs["sec-queue"].style.minHeight], ["", "", undefined]);
""", str(PAGE)], check=True)

    def test_the_default_and_reset_fit_the_page(self) -> None:
        subprocess.run(["node", "-e", DOM + r"""
// A window 1600 px wide whose vertical scrollbar takes 15 px: the columns' room is 1585 px.
const innerWidth = 1600;
document.documentElement.clientWidth = 1585;
const snap = {}, layoutHas = new Set(["team", "queue", "prs", "messages", "tasks", "alerts"]);
fileCards.clear();
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null }, narrowLayout = () => false, layoutHeight = () => 0, ui = { topic: null };
eval(["CARD_MIN", "cardMin", "cardOwn", "LAYOUT_COL_W", "LAYOUT_DEFAULT", "LAYOUT_PLACED", "layoutCopy", "layoutColMin", "layoutColWidth", "layoutKey", "layoutState", "CARD_PALETTE", "layoutClosed"]
       .map(n => pick(new RegExp("^const " + n + " = .*$", "m")).replace("const", "var")).join("\n") + "\n"
     + ["layoutTidy", "layoutFind", "layoutDefault", "layoutHide", "layoutShow", "layoutOnPage", "layoutPage", "layoutReconcile", "layoutReset", "layoutShown", "layoutRec",
        "layoutStore", "layoutApply", "layoutView", "layoutRead", "layoutLoad", "layoutFit", "layoutUpdate", "layoutOrder", "setChildren", "layoutColumn", "cardNode", "applyLayout"]
       .map(n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n")
     + "\n" + pick(/^function layoutChange\(.*$/m) + "\n" + pick(/^document\.getElementById\("layoutreset"\)\.addEventListener.*$/m));
// What applyLayout set, with the gaps between the columns and main's padding on both sides, as the
// page's CSS gives them.
const css = pick(/^main \{[^}]*\}/m), gap = +css.match(/gap: (\d+)px/)[1], side = +css.match(/padding: \d+px (\d+)px/)[1];
const used = () => main.children.reduce((sum, w) => sum + parseFloat(w.style.width), 0) + (main.children.length - 1) * gap + 2 * side;
// A new browser's default, and Reset layout after a column was sized: the columns fill the room
// exactly, neither more (the page would scroll sideways) nor less.
layoutUpdate();
const onPage = () => main.children.map(w => w._box.children.map(n => n.id));
const fresh = [onPage(), used()];
assert.deepEqual(fresh, [[["sec-team"]], 801], "the default: the Team card alone at half page width");
assert.deepEqual(JSON.parse(stored["dasteam-layout:all"]).closed, ["queue", "machines", "prs", "messages", "tasks", "alerts", "tokens"]);
layoutChange(r => ({ ...r, closed: [] }));
assert.equal(onPage().flat().length, 6, "closed cards come back");
layoutState.rec.cols[0].w = 1900;
layoutUpdate();
assert.ok(used() > 1585);
resetButton.click();
assert.deepEqual([onPage(), used()], fresh);
// A terminal card (660 px) in a narrower column: the other column gives up what it adds, so the page
// is no wider than the window; the record keeps the user's widths, which are back without the card.
const widths = () => main.children.map(w => parseFloat(w.style.width));
document.documentElement.clientWidth = 1280;
const half = (id, ...cards) => ({ id, w: 617, cards: cards.map(id => ({ id, h: null })) });
layoutChange(() => ({ v: 2, next: 2, places: {}, open: [], cols: [half(0, "team", "queue", "prs"), half(1, "messages", "tasks", "alerts")] }));
assert.deepEqual(widths(), [617, 617]);
const own = layoutState.rec.cols[1].cards;
layoutState.rec.cols[1].cards = [...own, { id: ada.id, h: null }];
layoutState.rec.open = [ada.id];
layoutUpdate();
assert.deepEqual([widths(), used(), layoutState.rec.cols.map(c => c.w)], [[574, 660], 1280, [617, 617]]);
layoutState.rec.cols[1].cards = own;
layoutState.rec.open = [];
layoutUpdate();
assert.deepEqual(widths(), [617, 617]);
// It takes no more than the card adds, and no column below its minimum; the roomiest gives first.
const col = (w, ...ids) => ({ w, cards: ids.map(id => ({ id })) });
assert.deepEqual(layoutFit([col(900, "team"), col(617, ada.id)], 1280), [857, 660]);  // the user's own width still scrolls
assert.deepEqual(layoutFit([col(400, "queue"), col(400, ada.id)], 900), [390, 660]);
assert.deepEqual(layoutFit([col(400, "team"), col(480, "tasks"), col(500, ada.id)], 1440), [380, 340, 660]);
assert.deepEqual(layoutFit([col(700, "team"), col(700, "tasks")], 1280), [700, 700]);
// A new column not sized yet: the others give up its width and its gap, down to their minimums.
assert.deepEqual(layoutFit([col(617, "team"), col(null), col(617, "tasks")], 1280), [340, 340, 540]);
assert.deepEqual(layoutFit([col(400, "team"), col(null), col(400, "tasks")], 900), [340, 340, 340]);  // these minimums do not fit
assert.deepEqual(layoutFit([col(400, "team"), col(null), col(400, "tasks")], 1600), [400, 340, 400]);
// The room is the page's without its scrollbar, which the page keeps reserved, so that it does not
// change when the cards come to need the scrollbar.
assert.match(pick(/^html \{[^}]*\}/m), /scrollbar-gutter: stable/);
""", str(PAGE)], check=True)

    def test_the_default_is_the_team_card_alone(self) -> None:
        self.node(r"""
// The Tokens card alone in its column: without tokens both wait off the page, and come back as they were.
const coins = { v: 2, next: 2, places: {}, open: [], cols: [{ id: 0, w: 700, cards: [{ id: "team", h: null }] }, { id: 1, w: 420, cards: [{ id: "tokens", h: 200 }] }] };
assert.deepEqual(L.layoutReconcile(coins, ["team"], flat), coins);
assert.deepEqual(L.layoutPage(coins, ["team"]).map(c => c.id), [0]);
const rest = ["queue", "machines", "prs", "messages", "tasks", "alerts", "tokens"];
const rec = L.layoutDefault(BASE, 1600);
assert.deepEqual([cols(rec), rec.cols[0].w, rec.closed, rec.open, rec.places], [[["team"]], 777, rest, [], {}]);
assert.deepEqual(L.layoutLoad(JSON.stringify(rec)), rec);
// Narrow page still respects LAYOUT_COL_W (340).
const narrow = L.layoutDefault(BASE, 500);
assert.equal(narrow.cols[0].w, 340);
// The settings leave the Team card out, and with it the palette: every card they name is placed.
const bare = L.layoutDefault(["queue", "messages"], 1600);
assert.deepEqual([cols(bare), "closed" in bare], [[["queue"], ["messages"]], false]);
""")

    def test_what_the_width_driven_layout_had_is_gone(self) -> None:
        page = PAGE.read_text()
        for gone in ("layoutPlan", "layoutArrange", "layoutZone", "rosterSpan", "rosterMove", "dasteam-layout-count",
                     "dasteam-roster-cols", "LIST_MAX", 'class: "more', "managedEntry(c, r, fold, kids)", "fileresize", "--side-w"):
            self.assertNotIn(gone, page)
        # The header has "+ Column"; the card model saves one record per view (team, or all teams), in
        # one place; the browser's single record of before is only read, to migrate it.
        self.assertIn('id="addcol"', page[page.index("<header>"):page.index("</header>")])
        self.assertEqual(page.count("localStorage.setItem(layoutState.key"), 1)
        self.assertNotIn('localStorage.setItem("dasteam-layout"', page)


if __name__ == "__main__":
    unittest.main()
