# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Web terminal pages that are hidden or unfocused cannot resize the shared session."""

from __future__ import annotations

import os
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestTerminalPageActivity(unittest.TestCase):
    def test_unfocused_page_is_suppressed_and_focus_restores_one_fit(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const text = fs.readFileSync(process.argv[1], "utf8");
const pick = name => text.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const fit = { fit() { this.calls = (this.calls || 0) + 1; } };
const c = { ws: { readyState: 1, messages: [], send(text) { this.messages.push(JSON.parse(text)); } },
            xt: { cols: 80, rows: 24 }, active: false, fit };
const document = { visibilityState: "visible", focused: false, hasFocus() { return this.focused; } };
eval([pick("terminalActive"), pick("termFit"), pick("termActivity")].join("\n"));
assert.equal(termFit(c), false);
assert.equal(fit.calls, undefined);
termActivity(c);
assert.equal(fit.calls, undefined);
document.focused = true;
termActivity(c);
assert.equal(fit.calls, 1);
assert.deepEqual(c.ws.messages, [{ active: false }, { active: true }, { resize: [80, 24] }]);
// An open terminal selects fitting only on the active page; this is the only on-site path.
assert.equal(typeof termActivity, "function");
termActivity(c);
assert.equal(fit.calls, 1);
document.visibilityState = "hidden";
assert.equal(termFit(c), false);
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


class TestHeadlessTerminalActivity(unittest.TestCase):
    @unittest.skipUnless(
        shutil.which("node") and os.environ.get("DASTEAM_TEST_PLAYWRIGHT") and os.environ.get("DASTEAM_TEST_CHROMIUM"),
        "requires Node, Playwright and Chromium paths",
    )
    def test_unfocused_visible_page_never_fits_or_resends_resize_until_focus(self) -> None:
        browser = os.environ["DASTEAM_TEST_CHROMIUM"]
        probe = subprocess.run([browser, "--version"], text=True, capture_output=True, timeout=20)
        if probe.returncode != 0:
            self.skipTest(f"Chromium cannot start: {probe.stderr.strip()}")
        subprocess.run(["node", "-e", BROWSER, str(PAGE)], check=True, env=os.environ)


BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);

const html = fs.readFileSync(process.argv[1], "utf8");
const assets = new Set(["xterm.js", "addon-fit.js", "addon-web-links.js", "xterm.css"]);
const staticRoot = process.argv[1].replace(/\/[^/]+$/, "") + "/static/";
let baseUrl;
const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  if (req.url === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (req.url === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (req.url.startsWith("/static/")) {
    const asset = req.url.slice("/static/".length);
    if (assets.has(asset)) { res.end(fs.readFileSync(staticRoot + asset)); return; }
  }
  res.writeHead(404); res.end();
});

function early() {
  window.__sent = [];
  window.__esCount = 0;
  window.EventSource = class EventSource {
    constructor(url) { this.url = url; window.__esCount++; }
    close() {}
  };
  window.WebSocket = class FakeWS {
    constructor(url) {
      this.url = url;
      this.readyState = 1;
      this.binaryType = "arraybuffer";
      this.messages = [];
      Promise.resolve().then(() => { if (this.onopen) this.onopen(); });
    }
    send(data) {
      if (typeof data === "string") this.messages.push(JSON.parse(data));
      window.__sent.push(data);
    }
    close() { this.readyState = 3; if (this.onclose) this.onclose(); }
  };
}

async function attach(browser, name, focused) {
  const page = await browser.newPage();
  await page.route("**/events*", route => route.abort());
  await page.addInitScript(early);
  await page.goto(baseUrl);
  await page.evaluate(() => {
    snap = { token: "activity-test" };
    const c = termCard("t", "Ada");
    c.host.style.width = "300px";
    c.host.style.height = "160px";
    document.querySelector("main").append(c.box);
    term.cards.set(c.id, c);
    window.__card = c;
  });
  await page.evaluate(focused => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "visible" });
    Object.defineProperty(document, "hasFocus", { configurable: true, value: () => focused });
    window.dispatchEvent(new Event(focused ? "focus" : "blur"));
  }, focused);
  await page.evaluate(() => termAttach(window.__card));
  await page.evaluate(() => {
    window.__fits = 0;
    const orig = window.__card.fit.fit;
    window.__card.fit.fit = () => { window.__fits++; return orig.call(window.__card.fit); };
  });
  if (!focused) await page.evaluate(() => window.__card.xt.resize(42, 17));
  return page;
}

(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  baseUrl = `http://127.0.0.1:${server.address().port}/`;
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const inactive = await attach(browser, "inactive", false);
    const active = await attach(browser, "active", true);
    const before = await inactive.evaluate(() => ({
      fits: window.__fits, messages: window.__sent.slice(),
      visibility: document.visibilityState, focused: document.hasFocus(),
    }));
    assert.equal(before.visibility, "visible");
    assert.equal(before.focused, false);
    await inactive.evaluate(() => {
      window.__card.host.style.width = "640px";
      window.__card.host.style.height = "320px";
      window.__card.xt.resize(50, 22);
    });
    await active.evaluate(() => window.__card.xt.resize(80, 24));
    await active.evaluate(() => new Promise(resolve => requestAnimationFrame(resolve)));
    assert.equal(before.fits, 0);
    const after = await inactive.evaluate(() => ({ fits: window.__fits, messages: window.__sent.slice() }));
    assert.equal(after.fits, before.fits);
    assert.equal(after.messages.length, before.messages.length);
    const restored = await inactive.evaluate(() => {
      Object.defineProperty(document, "hasFocus", { configurable: true, value: () => true });
      window.dispatchEvent(new Event("focus"));
      return { active: window.__card.active, fits: window.__fits, ws: window.__card.ws.messages };
    });
    assert.equal(restored.active, true);
    assert.equal(restored.fits, before.fits + 1);
    assert.equal(restored.ws.filter(m => m.active === true).length, 1);
    assert.equal(restored.ws.filter(m => Array.isArray(m.resize)).length, 1);
    const streamsBeforeFocus = await inactive.evaluate(() => window.__esCount);
    await inactive.evaluate(() => {
      window.dispatchEvent(new Event("focus"));
      window.dispatchEvent(new Event("focus"));
    });
    assert.equal(await inactive.evaluate(() => window.__esCount), streamsBeforeFocus,
                 "repeated focus must not recreate EventSource or request a fresh snapshot");
    console.log("Visible page without focus: no fit or resize; focus gives one fit and one size", {
      before, after, restored,
    });
  } finally { await browser.close(); await new Promise(resolve => server.close(resolve)); }
})().catch(err => { console.error(err); server.close(); process.exitCode = 1; });
"""
