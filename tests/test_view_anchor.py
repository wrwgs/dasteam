# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0
"""The phone dashboard holds the reader's place through a redraw."""
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parent.parent / "src" / "dasteam" / "tui" / "web_page.html"

SCRIPT = r"""
const assert = require("node:assert/strict");
const page = require("fs").readFileSync(process.argv[1], "utf8");
const fn = name => page.match(new RegExp("^function " + name + "\\([\\s\\S]*?^}", "m"))[0];
let narrow = true, moved = [];
globalThis.narrowLayout = () => narrow;
globalThis.window = { scrollY: 500, innerHeight: 800, scrollBy: (x, y) => moved.push(y) };
const card = (top, height) => ({ top, isConnected: true, contains: el => el === card.focus,
  getBoundingClientRect() { return { top: this.top, bottom: this.top + height, height }; } });
const above = card(-600, 300), seen = card(-100, 300), below = card(200, 300);
globalThis.document = { activeElement: null, querySelectorAll: () => [above, seen, below] };
eval(fn("viewAnchor") + fn("viewHold") + "globalThis.a = viewAnchor; globalThis.h = viewHold;");
let at = a();
assert.equal(at.node, seen);           // the first card in view
seen.top += 40; below.top += 40; h(at);
assert.deepEqual(moved, [40]);         // the view follows it
moved = []; h(a()); assert.deepEqual(moved, []);
below.contains = () => true; assert.equal(a().node, below);  // the focused card wins
window.scrollY = 0; assert.equal(a(), null);  // at the top, new content shows
window.scrollY = 500; narrow = false; assert.equal(a(), null);  // columns scroll on their own
"""


@unittest.skipUnless(shutil.which("node"), "node is not installed")
class ViewAnchorTest(unittest.TestCase):
    def test_the_view_stays_on_the_card(self):
        done = subprocess.run(["node", "-e", SCRIPT, str(PAGE)], capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)


if __name__ == "__main__":
    unittest.main()
