# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import unittest

PAGE = Path(__file__).resolve().parents[1] / "src" / "dasteam" / "tui" / "web_page.html"


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class ThermalWebTests(unittest.TestCase):
    def test_thermal_curves_render_and_toggle(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const start = page.indexOf("const THERMAL_WIN = {};");
const end = page.indexOf("const MEM_WORDS = ", start);
assert(start > 0 && end > start, "thermalCurves section not found");
const src = page.slice(start, end);

class FakeNode {
  constructor(tag, ns = null) {
    this.tag = tag;
    this.ns = ns;
    this.attrs = {};
    this.children = [];
    this.textContent = "";
    this.parentNode = null;
    this.listeners = {};
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  append(...nodes) {
    for (const n of nodes) {
      if (n == null) continue;
      if (typeof n === "string") this.children.push(n);
      else { n.parentNode = this; this.children.push(n); }
    }
  }
  replaceWith(other) {
    if (!this.parentNode) return;
    const idx = this.parentNode.children.indexOf(this);
    if (idx >= 0) { other.parentNode = this.parentNode; this.parentNode.children[idx] = other; }
  }
  closest(sel) {
    let cur = this;
    while (cur) {
      if (sel.startsWith(".") && (cur.attrs.class || "").split(/\s+/).includes(sel.slice(1))) return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  findAll(pred, out = []) {
    if (pred(this)) out.push(this);
    for (const c of this.children) if (c instanceof FakeNode) c.findAll(pred, out);
    return out;
  }
  allText() {
    let s = this.textContent || "";
    for (const c of this.children) s += c instanceof FakeNode ? c.allText() : String(c);
    return s;
  }
}

const document = {
  createElementNS: (ns, tag) => new FakeNode(tag, ns),
  createElement: tag => new FakeNode(tag),
};

function el(tag, attrs = {}, ...kids) {
  const node = new FakeNode(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null) continue;
    if (k === "text") node.textContent = String(v);
    else if (k === "onclick") node.onclick = v;
    else node.setAttribute(k, String(v));
  }
  for (const kid of kids.flat()) {
    if (kid == null) continue;
    node.append(kid);
  }
  return node;
}

const fn = new Function("document", "el", src + "\nreturn { thermalCurves };");
const { thermalCurves } = fn(document, el);

// 1. Machine without thermal data renders nothing.
assert.equal(thermalCurves({ queue: "default", name: "mac", online: true }), null);

// 2. Offline machine with thermal data renders nothing.
const sampleThermal = {
  t: 1700000000,
  now: { cpu: 88, gpu: 51, fans: { fan1: 1518, fan15: 1382 }, load: 72 },
  h1: {
    step: 60, t0: 1699999880,
    cpu: [65, 78, 88],
    gpu: [42, 48, 51],
    fans: { fan1: [900, 1200, 1518], fan15: [850, 1100, 1382], fan_dead: [0, 0, 0] },
    load: [20, 55, 72],
  },
  h24: {
    step: 900, t0: 1699990000,
    cpu: [50, 62, 88],
    gpu: [38, 44, 51],
    fans: { fan1: [700, 1000, 1518] },
    load: [10, 40, 72],
  },
};
assert.equal(thermalCurves({ queue: "default", name: "box", online: false, thermal: sampleThermal }), null);

// 3. Online machine renders SVG curves, load area, and omits zero-only fan_dead.
const root = new FakeNode("div");
const card = thermalCurves({ queue: "default", name: "box", online: true, thermal: sampleThermal });
assert(card instanceof FakeNode, "expected thermal card node");
root.append(card);

const text = card.allText();
assert(text.includes("CPU 88°C"), "missing CPU legend");
assert(text.includes("GPU 51°C"), "missing GPU legend");
assert(text.includes("fan1 1518 rpm"), "missing fan1 legend");
assert(text.includes("fan15 1382 rpm"), "missing fan15 legend");
assert(!text.includes("fan_dead"), "dead 0-rpm fan must be omitted");
assert(text.includes("load 72%"), "missing load legend");
assert(text.includes("-1h") && text.includes("-30m") && text.includes("now"), "missing 1h axis labels");

const polylines = card.findAll(n => n.tag === "polyline");
assert.equal(polylines.length, 4, "expected CPU + GPU + 2 spinning fans");
const areas = card.findAll(n => n.tag === "path");
assert.equal(areas.length, 2, "expected load area behind temp and fan panels");

// 4. Switching to 24 h updates axis labels.
const tab24 = card.findAll(n => n.tag === "button" && n.textContent === "24 h")[0];
assert(tab24 && tab24.onclick, "expected enabled 24 h tab");
tab24.onclick({ currentTarget: tab24, stopPropagation() {} });
const updated = root.children[0];
const text24 = updated.allText();
assert(text24.includes("-24h") && text24.includes("-12h") && text24.includes("now"), "missing 24h axis labels");
assert.equal(updated.findAll(n => n.tag === "polyline").length, 3, "expected CPU + GPU + 1 fan in 24h");

// 5. A short history sits at its own time: ten one-minute slots fill the last sixth of an hour.
const short = thermalCurves({ queue: "default", name: "short", online: true, thermal: {
  t: 1700000000, h1: { step: 60, t0: 1700000000 - 540, cpu: [50, 51, 52, 53, 54, 55, 56, 57, 58, 59] },
}});
const xs = short.findAll(n => n.tag === "polyline")[0].attrs.points.split(" ").map(p => Number(p.split(",")[0]));
const plotLeft = 40, plotRight = 452, sixth = (plotRight - plotLeft) / 6;
assert(xs[0] >= plotRight - sixth, "a short history must not stretch over the window: " + xs[0]);
assert.equal(xs[xs.length - 1], plotRight);
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
