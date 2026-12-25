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
const term = { lastInput: Date.now() };
eval([
  text.match(/^const TERM_IDLE_MS = .*$/m)[0].replace("const ", "var "),
  pick("terminalActive"), pick("termFit"), pick("termActivity"),
].join("\n"));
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

    def test_idle_visible_focused_page_is_inactive_until_real_input(self) -> None:
        # Cause 2 (#7886): a visible, focused front window on an unattended machine must become
        # inactive without recent real input (~2m), attach with active=0, drop fits/resizes, and
        # activate + resize on the first real input (pointer, key, wheel, window resize).
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const text = fs.readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = text.match(re);
  assert.ok(m, "missing pattern: " + re);
  return m[0];
};
const pickFn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
const fit = { fit() { this.calls = (this.calls || 0) + 1; } };
const c = {
  path: "term/t/Ada",
  ws: { readyState: 1, messages: [], send(s) { this.messages.push(JSON.parse(s)); } },
  xt: { cols: 80, rows: 24 },
  active: false,
  fit,
  link: { state: "attached", tries: 0, heard: 0, at: 0 },
};
const document = { visibilityState: "visible", focused: true, hasFocus() { return this.focused; } };
const location = { href: "http://127.0.0.1:8765/", protocol: "http:" };
const snap = { token: "tok" };
const sockets = [];
class WebSocket {
  constructor(url) { this.url = url; this.readyState = 1; this.messages = []; sockets.push(this); }
  send(s) { this.messages.push(JSON.parse(s)); }
  close() { this.closed = true; }
}
const termNote = () => {};
eval([
  pick(/^const TERM_IDLE_MS = .*$/m).replace("const ", "var "),
  pick(/^const TERM_SILENT_MS = .*$/m).replace("const ", "var "),
  pick(/^const term = .*$/m).replace("const ", "var "),
  pickFn("terminalActive"),
  pickFn("termFit"),
  pickFn("termActivity"),
  pickFn("termNoteInput"),
  pickFn("termUrl"),
  pickFn("termLinkStep"),
  pickFn("termConnect"),
  pickFn("termDrop"),
  pickFn("termLink"),
].join("\n"));
term.cards.set("t:ada", c);

const T0 = 1_000_000;
assert.ok(TERM_IDLE_MS >= 60_000 && TERM_IDLE_MS <= 300_000, "idle window should be ~2 min");

// 1. Fresh/auto-reloaded visible+focused page with no real input yet is inactive.
assert.equal(terminalActive(T0), false, "no real input yet must be inactive");
assert.equal(termFit(c, T0), false);
assert.equal(fit.calls, undefined);
assert.equal(termUrl("term/t/Ada", 80, 24, terminalActive(T0)),
             "ws://127.0.0.1:8765/term/t/Ada?token=tok&cols=80&rows=24&active=0");

// 2. First real input makes it active, fits once, and sends active=true + resize.
termNoteInput(T0);
assert.equal(terminalActive(T0), true);
assert.equal(c.active, true);
assert.equal(fit.calls, 1);
assert.deepEqual(c.ws.messages, [{ active: true }, { resize: [80, 24] }]);
assert.equal(termUrl("term/t/Ada", 80, 24, terminalActive(T0)),
             "ws://127.0.0.1:8765/term/t/Ada?token=tok&cols=80&rows=24");

// 3. Repeated input while active refreshes lastInput without refitting or resending.
termNoteInput(T0 + 5_000);
assert.equal(fit.calls, 1);
assert.equal(c.ws.messages.length, 2);

// 4. After TERM_IDLE_MS with no input, visible+focused page becomes inactive again.
const T_IDLE = T0 + 5_000 + TERM_IDLE_MS;
assert.equal(terminalActive(T_IDLE), false);
assert.equal(termFit(c, T_IDLE), false);
assert.equal(fit.calls, 1);

// 5. Reconnect while idle passes active=0 in URL; tick marks c.active false and sends active=false.
const realNow = Date.now;
try {
  Date.now = () => T_IDLE;
  c.link.heard = T_IDLE;
  termLink(c, "tick");
  assert.equal(c.active, false);
  assert.deepEqual(c.ws.messages.at(-1), { active: false });
  termConnect(c);
  assert.equal(sockets.length, 1);
  assert.match(sockets[0].url, /[?&]active=0(?:&|$)/);
  sockets[0].onopen();
  assert.deepEqual(sockets[0].messages, [{ active: false }]);
} finally {
  Date.now = realNow;
}

// 6. First real input after idle activates again and sends fit + active=true + resize on the new ws.
const T_BACK = T_IDLE + 10_000;
termNoteInput(T_BACK);
assert.equal(terminalActive(T_BACK), true);
assert.equal(c.active, true);
assert.equal(fit.calls, 2);
assert.deepEqual(sockets[0].messages, [{ active: false }, { active: true }, { resize: [80, 24] }]);

// 7. Blur + focus within TERM_IDLE_MS restores active; after TERM_IDLE_MS focus alone stays inactive.
document.focused = false;
termActivity(c, T_BACK + 1_000);
assert.equal(c.active, false);
document.focused = true;
termActivity(c, T_BACK + 2_000);
assert.equal(c.active, true);
assert.equal(fit.calls, 3);
document.focused = false;
termActivity(c, T_BACK + 3_000);
document.focused = true;
termActivity(c, T_BACK + TERM_IDLE_MS);
assert.equal(c.active, false, "focus alone after idle timeout must stay inactive");
assert.equal(fit.calls, 3);

// 8. In-flight reconnect: input arriving before ws.onopen still sends active=true + resize on open.
const T_RACE = T_BACK + TERM_IDLE_MS + 1_000;
const realNow2 = Date.now;
try {
  Date.now = () => T_RACE;
  c.active = false;
  termConnect(c);
  const ws2 = sockets[1];
  assert.match(ws2.url, /[?&]active=0(?:&|$)/);
  ws2.readyState = 0;  // CONNECTING
  termNoteInput(T_RACE);
  assert.equal(ws2.messages.length, 0);
  ws2.readyState = 1;  // OPEN
  ws2.onopen();
  assert.deepEqual(ws2.messages, [{ active: true }, { resize: [80, 24] }]);
} finally {
  Date.now = realNow2;
}

// 9. Page wires pointerdown, pointermove (with stationary dedup), keydown, wheel, and window resize.
for (const ev of ["pointerdown", "pointermove", "keydown", "wheel", "resize"]) {
  assert.match(text, new RegExp(`addEventListener\\("${ev}"`), `missing ${ev} listener`);
}
const termPointerMoveFn = pick(/^const termPointerMove = .*?^};/ms).replace("const ", "var ");
let noteCalls = 0;
eval("(function() { " + termPointerMoveFn + "\n" +
     "function termNoteInput() { noteCalls++; }\n" +
     "term.lastPointer = null;\n" +
     "termPointerMove({ clientX: 100, clientY: 200 });\n" +
     "termPointerMove({ clientX: 100, clientY: 200 });\n" +
     "termPointerMove({ clientX: 101, clientY: 200 });\n" +
     "})()");
assert.equal(noteCalls, 2, "stationary pointermove at same coordinates must be ignored");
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
    if (focused) window.dispatchEvent(new Event("pointerdown"));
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
      const afterFocusOnly = { active: window.__card.active, fits: window.__fits };
      window.dispatchEvent(new Event("pointerdown"));
      return { afterFocusOnly, active: window.__card.active, fits: window.__fits, ws: window.__card.ws.messages };
    });
    assert.equal(restored.afterFocusOnly.active, false);
    assert.equal(restored.afterFocusOnly.fits, before.fits);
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
