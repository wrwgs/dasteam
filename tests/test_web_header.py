"""The page's header: one row of items that wraps, the name `dasteam`, no team filter, a compact clock."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from html.parser import HTMLParser
from pathlib import Path

from dasteam.tui.web import DEFAULT_UI, ui_settings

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

    def test_one_row_header_with_the_page_controls(self) -> None:
        # The header holds what the second bar held (Mail, Questions, the clock, the palette, the theme,
        # Reset layout), after its own items, as one flex row that wraps when the width runs out.
        order = ["live", "cpu", "queuebtn", "modelchip", "mem", "disk", "swap", "addcol", "mailbtn", "qbtn",
                 "clock", "palette", "theme", "layoutreset"]
        header = _ids(self.html).header
        self.assertEqual([i for i in header if i in order], order)
        self.assertNotIn('id="filters"', self.html)
        wide = _rule(self.html, "header")
        self.assertIn("display: flex;", wide)
        self.assertIn("flex-wrap: wrap;", wide)
        # The narrow header keeps its order; the page's own controls follow its last item.
        orders = {sel: int(n) for sel, n in re.findall(r"^  (\.[\w-]+) \{[^}]*?\border: (\d+);", self.mobile, re.MULTILINE)}
        items = [".live", ".hactions", ".metric-cpu", ".queuebtn", ".modelchip", ".metric-mem", ".metric-disk", ".metric-swap"]
        self.assertEqual([orders[i] for i in items], [2, 3, 4, 5, 5, 6, 7, 8])
        self.assertGreater(orders[".hsettings"], max(orders[i] for i in items))

    def test_the_page_is_named_dasteam(self) -> None:
        self.assertIn("<title>dasteam</title>", self.html)
        self.assertIn("<h1>dasteam</h1>", self.html)
        self.assertNotIn("dasteam top", self.html)

    def test_no_team_filter(self) -> None:
        # No team chips, search box, Filter button or sheet, no topic or query state, and nothing that
        # reads a stored or configured team: every card shows every team.
        ids = set(_ids(self.html).page)
        for gone in ("filters", "filterbtn", "filterbadge", "filterclear", "filterclose", "chips", "search", "pageactions"):
            self.assertNotIn(gone, ids)
        for gone in ("ui.topic", "ui.query", "dasteam-topic", "ownTopic", "setTopic", "inTopic", "rosterInTopic",
                     "function matches(", "topicTree", "renderFilters", "cfg.team", 'data-popup="filter"', ".filterbtn",
                     ".fhead", "input.search", ".chip {", "termaddbtn", "termhost"):
            self.assertNotIn(gone, self.html)
        # `[web] team` is not a setting: an old config's key is ignored, with no error.
        self.assertNotIn("team", DEFAULT_UI)
        self.assertEqual(ui_settings({"team": "Perf"}), (DEFAULT_UI, []))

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
