# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Terminal card power-button drop-down (Start / Stop / Restart / Reset, no fresh) & card icon glyphs in `web_page.html`."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


class TestPowerMenuMarkupAndCSS(unittest.TestCase):
    def setUp(self) -> None:
        self.html = PAGE.read_text(encoding="utf-8")
        style_m = re.search(r"<style>(.*?)</style>", self.html, re.DOTALL)
        assert style_m, "missing <style> block"
        self.css = style_m.group(1)

    def test_power_menu_popover_markup_and_fixed_positioning(self) -> None:
        self.assertIn('id="powermenu"', self.html)
        self.assertRegex(self.html, r'<div id="powermenu"[^>]*role="menu"')
        # Fixed viewport popover avoids clipping by `.tcard`'s `overflow: hidden`.
        self.assertRegex(self.css, r"#powermenu\s*\{[^}]*position:\s*fixed")
        self.assertIn("#powermenu.on", self.css)
        self.assertIn(".tbtns button.tpower", self.css)
        self.assertIn(".tbtns button.tfiles", self.css)
        self.assertIn(".tbtns button.tmdbtn", self.css)
        self.assertIn(".tbtns .tbtn-ico", self.css)
        self.assertIn("#powermenu button.pmitem.armed", self.css)
        self.assertNotIn("#powermenu .pmfresh", self.css)

    def test_power_menu_touch_targets_on_narrow_viewports(self) -> None:
        narrow_blocks = re.findall(r"@media\s*\(max-width:\s*760px\)\s*\{(.*?)\n\}", self.css, re.DOTALL)
        narrow_css = "\n".join(narrow_blocks)
        self.assertRegex(narrow_css, r"\.tbtns button\.tpower\s*\{[^}]*min-height:\s*44px")
        self.assertRegex(narrow_css, r"\.tbtns button\.tmic[^\{]*\{[^}]*min-height:\s*44px")
        self.assertRegex(narrow_css, r"#powermenu button\.pmitem\s*\{[^}]*min-height:\s*44px")
        self.assertNotIn("#powermenu .pmfresh", narrow_css)


JS_POWER_MENU_TEST = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const page = fs.readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

class Node {
  constructor(tag, id = "") {
    this.nodeType = 1;
    this.tagName = String(tag).toUpperCase();
    this.tag = String(tag).toLowerCase();
    this.id = id;
    this.disabled = false;
    this.hidden = false;
    this.checked = false;
    this.value = "";
    this.title = "";
    this._text = null;
    this.children = [];
    this.parentNode = null;
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.on = {};
    this.classes = new Set();
    this.offsetWidth = 210;
    this.offsetHeight = 200;
    this._rect = { left: 500, right: 540, top: 80, bottom: 108, width: 40, height: 28 };
    const self = this;
    this.classList = {
      add(...ks) { for (const k of ks) if (k) self.classes.add(k); },
      remove(...ks) { for (const k of ks) self.classes.delete(k); },
      toggle(k, on) { if (on === undefined) on = !self.classes.has(k); on ? self.classes.add(k) : self.classes.delete(k); },
      contains(k) { return self.classes.has(k); },
    };
  }
  get className() { return [...this.classes].join(" "); }
  set className(v) { this.classes = new Set(String(v || "").split(/\s+/).filter(Boolean)); }
  get textContent() { return this._text != null ? this._text : this.children.map(c => typeof c === "string" ? c : c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  get isConnected() { return true; }
  get firstChild() { return this.children[0] || null; }
  getBoundingClientRect() { return this._rect; }
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "id") this.id = String(v);
    if (k === "class") this.className = String(v);
    if (k === "title") this.title = String(v);
    if (k === "disabled") this.disabled = v !== false && v != null;
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
      this.dataset[camel] = String(v);
    }
  }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  removeAttribute(k) {
    delete this.attrs[k];
    if (k === "disabled") this.disabled = false;
  }
  append(...kids) {
    for (const k of kids.flat()) {
      if (k == null) continue;
      if (typeof k === "string" || typeof k === "number") { this.children.push(String(k)); continue; }
      if (k.parentNode) k.parentNode.children = k.parentNode.children.filter(x => x !== k);
      k.parentNode = this;
      this.children.push(k);
    }
  }
  remove() {
    if (this.parentNode) this.parentNode.children = this.parentNode.children.filter(x => x !== this);
    this.parentNode = null;
  }
  replaceChildren(...kids) {
    for (const c of this.children) if (c && typeof c === "object") c.parentNode = null;
    this.children = [];
    this.append(...kids);
  }
  contains(node) {
    let cur = node;
    while (cur) {
      if (cur === this) return true;
      cur = cur.parentNode;
    }
    return false;
  }
  all() { return [this, ...this.children.filter(c => c && c.all).flatMap(c => c.all())]; }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  querySelectorAll(sel) {
    const parts = sel.split(",").map(s => s.trim());
    return this.all().slice(1).filter(n => parts.some(p => {
      if (p === ".pmhead") return n.classList.contains("pmhead");
      if (p === "button:not([disabled])") return n.tag === "button" && !n.disabled;
      if (p === "input:not([disabled])") return n.tag === "input" && !n.disabled;
      return false;
    }));
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  dispatch(k, ev = {}) {
    ev.target = ev.target || this;
    ev.currentTarget = this;
    ev.preventDefault = ev.preventDefault || (() => { ev.defaultPrevented = true; });
    ev.stopPropagation = ev.stopPropagation || (() => { ev.stopped = true; });
    for (const f of this.on[k] || []) f(ev);
    return ev;
  }
  focus() { if (!this.disabled) document.activeElement = this; }
}

const byId = {
  powermenu: new Node("div", "powermenu"),
  toast: new Node("div", "toast"),
};
const docListeners = {}, winListeners = {};
const document = {
  body: new Node("body"),
  activeElement: null,
  getElementById: id => byId[id] || (byId[id] = new Node("div", id)),
  createElement: tag => new Node(tag),
  createElementNS: (_ns, tag) => new Node(tag),
  createTextNode: t => String(t),
  addEventListener: (k, f) => { (docListeners[k] ||= []).push(f); },
  dispatch: (k, ev = {}) => { for (const f of docListeners[k] || []) f(ev); },
};
const window = {
  innerWidth: 1280,
  innerHeight: 800,
  addEventListener: (k, f) => { (winListeners[k] ||= []).push(f); },
  dispatch: (k, ev = {}) => { for (const f of winListeners[k] || []) f(ev); },
};
let now = 0, nextTimer = 0;
const timers = new Map();
const setTimeout = (f, ms) => { const id = ++nextTimer; timers.set(id, { f, at: now + (ms || 0) }); return id; };
const clearTimeout = id => { timers.delete(id); };
const advance = ms => {
  now += ms;
  for (const [id, t] of [...timers.entries()]) {
    if (t.at <= now) { timers.delete(id); t.f(); }
  }
};
const el = (tag, attrs, ...kids) => {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === "class") e.className = v;
    else if (k === "text") e.textContent = String(v);
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  e.append(...kids.flat().filter(k => k != null));
  return e;
};
const snap = { token: "tok" };
const term = { cards: new Map(), selected: null };
const termId = (t, k) => `term:${t}/${k}`;
const speechMic = () => new Node("button");
const speechCancel = () => {};
const termClearHeldCopy = () => {};
const termDrop = () => {};
const termLinkStep = l => l;
const termRetryCopy = () => {};
const termClose = () => {};
const openDir = () => {};
const hideCard = () => {};
const closeJobMenu = () => {};
const pendingFetches = [];
const fetch = (url, init = {}) => new Promise((resolve, reject) => {
  pendingFetches.push({ url, init, resolve, reject });
});
const okResp = body => ({ ok: true, status: 200, statusText: "OK", headers: { get: () => null }, json: async () => body });
const errResp = (status, error) => ({ ok: false, status, statusText: "Error", headers: { get: () => null }, json: async () => ({ error }) });

eval([
  pick(/^const TERM_CONTROLS = .*$/m).replace("const ", "var "),
  pick(/^const POWER_ACTIONS = .*$/m).replace("const ", "var "),
  pick(/^const powerMenu = .*$/m).replace("const ", "var "),
  fn("showToast"),
  fn("btnFlash"),
  fn("runBtn"),
  pick(/^function termNote\(.*$/m),
  fn("termPost"),
  fn("termControlBody"),
  fn("termControlDone"),
  fn("powerMenuPlace"),
  fn("powerMenuFocusables"),
  fn("openPowerMenu"),
  fn("closePowerMenu"),
  fn("togglePowerMenu"),
  fn("powerMenuScrolled"),
  fn("termControl"),
  fn("cardGlyph"),
  fn("termChatIcon"), fn("termChatSetIcon"), fn("termChatCaps"), fn("termChatPrimaryMode"), fn("termChatComposerSync"), fn("speechShow"), fn("termChatMount"),
  fn("termCard"),
  fn("termDetach"),
  pick(/^powerMenu\.box\.addEventListener\("keydown",.*?^\}\);/ms),
].join("\n"));

(async () => {
  // 1. Header has single power-glyph button + inline SVG glyphs for Files and .md; no separate Start/Stop/Restart/Reset buttons or fresh checkbox.
  const c = termCard("teamA", "Ada");
  c.sess = ["running", "running"];
  // A scroll that leaves the trigger where it is (a terminal's own output) keeps the menu; one that moves it closes it.
  const rect = c.powerBtn.getBoundingClientRect;
  let top = 100;
  c.powerBtn.getBoundingClientRect = () => ({ top, left: 50, right: 70, bottom: top + 20, width: 20, height: 20 });
  openPowerMenu(c);
  powerMenuScrolled({ target: new Node("div") });
  assert.equal(powerMenu.card, c);
  top = 60;
  powerMenuScrolled({ target: new Node("div") });
  assert.equal(powerMenu.card, null);
  c.powerBtn.getBoundingClientRect = rect;
  const headerNodes = c.box.children[0].all();
  assert.ok(c.powerBtn, "card has powerBtn");
  assert.ok(headerNodes.includes(c.powerBtn), "powerBtn sits in .tcard header");
  assert.equal(c.powerBtn.getAttribute("aria-haspopup"), "menu");
  assert.equal(c.powerBtn.getAttribute("aria-expanded"), "false");
  assert.ok(c.powerBtn.title && c.powerBtn.getAttribute("aria-label"), "power button has title and aria-label");
  assert.ok(c.powerBtn.all().some(n => n.tag === "svg"), "power button renders crisp inline SVG power glyph");
  for (const a of ["start", "stop", "restart", "reset"]) {
    assert.equal(headerNodes.includes(c.buttons[a]), false, `${a} must not sit directly in card header`);
    assert.ok(c.buttons[a].title, `${a} menu item has tooltip title`);
    assert.ok(c.buttons[a].getAttribute("aria-label"), `${a} menu item has aria-label`);
    assert.equal(c.buttons[a].getAttribute("role"), "menuitem");
  }
  assert.equal(c.fresh, undefined, "card must not create a fresh checkbox");
  assert.equal(c.freshLabel, undefined, "card must not create a fresh label");
  assert.equal(headerNodes.some(n => n.tag === "input"), false, "no checkbox or input in card header");
  assert.ok(headerNodes.includes(c.buttons.remove), "remove stays in header (hidden while awake)");
  assert.equal(c.buttons.remove.hidden, true);

  // Files and .md buttons render crisp 16x16 inline SVG glyphs matching power style (no text label for Files; caret only for .md).
  const checkGlyph = (svg, name) => {
    assert.ok(svg, `${name} renders inline <svg> glyph`);
    assert.equal(svg.getAttribute("viewBox"), "0 0 16 16", `${name} viewBox`);
    assert.equal(svg.getAttribute("width"), "14", `${name} width matches powerGlyph`);
    assert.equal(svg.getAttribute("height"), "14", `${name} height matches powerGlyph`);
    assert.equal(svg.getAttribute("stroke"), "currentColor", `${name} stroke`);
    assert.equal(svg.getAttribute("fill"), "none", `${name} fill`);
    assert.equal(svg.getAttribute("stroke-width"), "1.6", `${name} stroke-width`);
    assert.equal(svg.getAttribute("stroke-linecap"), "round", `${name} stroke-linecap`);
    assert.equal(svg.getAttribute("stroke-linejoin"), "round", `${name} stroke-linejoin`);
    assert.equal(svg.getAttribute("aria-hidden"), "true", `${name} aria-hidden`);
    assert.ok(svg.children.length >= 2, `${name} svg has vector primitives`);
  };
  assert.ok(headerNodes.includes(c.filesBtn), "filesBtn sits in .tcard header");
  assert.equal(c.filesBtn.getAttribute("aria-label"), "Files");
  assert.equal(c.filesBtn.title, "browse the member's working directory");
  assert.equal(c.filesBtn.textContent.trim(), "", "Files button has no text label");
  checkGlyph(c.filesBtn.all().find(n => n.tag === "svg"), "Files");

  assert.ok(headerNodes.includes(c.mdBtn), "mdBtn sits in .tcard header");
  assert.equal(c.mdBtn.getAttribute("aria-label"), ".md files");
  assert.equal(c.mdBtn.title, "Markdown files written or read by this member and its sub-agents");
  assert.equal(c.mdBtn.getAttribute("aria-haspopup"), "menu");
  assert.equal(c.mdBtn.getAttribute("aria-expanded"), "false");
  assert.equal(c.mdBtn.textContent.trim(), "▾", ".md button keeps caret only (no .md text label)");
  checkGlyph(c.mdBtn.all().find(n => n.tag === "svg"), ".md");

  // Files and .md buttons preserve #6599 runBtn busy/disabled/done/fail states without removing their SVG glyphs.
  for (const [label, btn] of [["Files", c.filesBtn], [".md", c.mdBtn]]) {
    let finish;
    const p = runBtn(btn, () => new Promise(r => { finish = r; }), { done: () => `${label} ok` });
    assert.equal(btn.disabled, true, `${label} disabled while busy`);
    assert.equal(btn.getAttribute("aria-busy"), "true", `${label} aria-busy while busy`);
    assert.equal(btn.classList.contains("btn-busy"), true, `${label} .btn-busy while busy`);
    assert.ok(btn.all().some(n => n.tag === "svg"), `${label} keeps SVG glyph while busy`);
    finish();
    await p;
    assert.equal(btn.disabled, false, `${label} re-enabled after done`);
    assert.equal(btn.getAttribute("aria-busy"), null, `${label} aria-busy cleared`);
    assert.equal(btn.classList.contains("btn-done"), true, `${label} flashes .btn-done`);
    assert.ok(btn.all().some(n => n.tag === "svg"), `${label} keeps SVG glyph after done`);
  }

  // 2. Opening drop-down shows all 4 actions and NO checkbox inside #powermenu, updates aria-expanded.
  c.powerBtn.dispatch("click", { detail: 1 });
  assert.equal(powerMenu.card, c);
  assert.equal(byId.powermenu.classList.contains("on"), true);
  assert.equal(c.powerBtn.getAttribute("aria-expanded"), "true");
  assert.equal(c.powerBtn.classList.contains("on"), true);
  const menuNodes = byId.powermenu.all();
  for (const a of ["start", "stop", "restart", "reset"]) {
    assert.ok(menuNodes.includes(c.buttons[a]), `${a} is inside open power menu`);
  }
  assert.equal(
    menuNodes.some(n => n.tag === "input" || n.getAttribute("type") === "checkbox" || n.classList.contains("pmfresh")),
    false,
    "#powermenu must contain no fresh checkbox",
  );
  assert.equal(document.activeElement, c.buttons.start, "opening focuses first enabled menu item");

  // 3. Keyboard navigation: ArrowDown, ArrowUp, Home, End, Escape with focus restoration.
  byId.powermenu.dispatch("keydown", { key: "ArrowDown" });
  assert.equal(document.activeElement, c.buttons.stop);
  byId.powermenu.dispatch("keydown", { key: "ArrowDown" });
  assert.equal(document.activeElement, c.buttons.restart);
  byId.powermenu.dispatch("keydown", { key: "End" });
  assert.equal(document.activeElement, c.buttons.reset);
  byId.powermenu.dispatch("keydown", { key: "ArrowDown" });
  assert.equal(document.activeElement, c.buttons.start, "ArrowDown wraps to first item");
  byId.powermenu.dispatch("keydown", { key: "ArrowUp" });
  assert.equal(document.activeElement, c.buttons.reset, "ArrowUp wraps to last item");
  byId.powermenu.dispatch("keydown", { key: "Home" });
  assert.equal(document.activeElement, c.buttons.start);
  byId.powermenu.dispatch("keydown", { key: "Escape" });
  assert.equal(powerMenu.card, null, "Escape closes power menu");
  assert.equal(byId.powermenu.classList.contains("on"), false);
  assert.equal(c.powerBtn.getAttribute("aria-expanded"), "false");
  assert.equal(document.activeElement, c.powerBtn, "Escape restores focus to power button");

  // ArrowUp on trigger opens and focuses last item (Reset).
  c.powerBtn.dispatch("keydown", { key: "ArrowUp" });
  assert.equal(powerMenu.card, c);
  assert.equal(document.activeElement, c.buttons.reset);

  // Tab past last item closes menu and restores focus.
  byId.powermenu.dispatch("keydown", { key: "Tab", shiftKey: false });
  assert.equal(powerMenu.card, null);
  assert.equal(document.activeElement, c.powerBtn);

  // 4. Confirm step inside menu: Stop arms -> stays open; clicking Reset disarms Stop and arms Reset; closing disarms.
  c.powerBtn.dispatch("click", { detail: 1 });
  await termControl(c, "stop", c.buttons.stop);
  assert.equal(pendingFetches.length, 0, "first Stop click asks for confirm without posting");
  assert.equal(c.buttons.stop.classList.contains("armed"), true);
  assert.equal(c.buttons.stop.textContent, "confirm stop");
  assert.equal(powerMenu.card, c, "menu stays open while armed");

  await termControl(c, "reset", c.buttons.reset);
  assert.equal(c.buttons.stop.classList.contains("armed"), false, "arming another action disarms previous one");
  assert.equal(c.buttons.stop.textContent, "Stop");
  assert.equal(c.buttons.reset.classList.contains("armed"), true);
  assert.equal(c.buttons.reset.textContent, "confirm reset");

  closePowerMenu(true);
  assert.equal(c.buttons.reset.classList.contains("armed"), false, "closing menu disarms armed action");
  assert.equal(c.buttons.reset.textContent, "Reset");

  // 5. Start and Restart never send fresh + disabled-while-busy + #6599 shared runBtn feedback + focus restoration on success.
  c.powerBtn.dispatch("click", { detail: 1 });
  const startP = termControl(c, "start", c.buttons.start);
  assert.equal(pendingFetches.length, 1);
  assert.equal(pendingFetches[0].url, "term/teamA/Ada/control");
  const startBody = JSON.parse(pendingFetches[0].init.body);
  assert.deepEqual(startBody, { action: "start" });
  assert.equal("fresh" in startBody, false, "Start must not send fresh");
  pendingFetches.shift().resolve(okResp({ name: "Ada", started: true }));
  await startP;
  assert.equal(powerMenu.card, null, "menu closes on Start success");
  assert.ok(byId.toast.children.at(-1).textContent.includes("Ada: started (resuming)"));

  c.powerBtn.dispatch("click", { detail: 1 });
  await termControl(c, "restart", c.buttons.restart);  // arm
  const restartP = termControl(c, "restart", c.buttons.restart);  // confirm
  assert.equal(pendingFetches.length, 1);
  assert.equal(pendingFetches[0].url, "term/teamA/Ada/control");
  const restartBody = JSON.parse(pendingFetches[0].init.body);
  assert.deepEqual(restartBody, { action: "restart" });
  assert.equal("fresh" in restartBody, false, "Restart must not send fresh");
  // Busy state across clicked item, siblings, and trigger power button.
  assert.equal(c.buttons.restart.disabled, true);
  assert.equal(c.buttons.restart.getAttribute("aria-busy"), "true");
  assert.equal(c.buttons.restart.classList.contains("btn-busy"), true);
  assert.equal(c.buttons.start.disabled, true);
  assert.equal(c.buttons.stop.disabled, true);
  assert.equal(c.buttons.reset.disabled, true);
  assert.equal(c.powerBtn.disabled, true);
  assert.equal(c.powerBtn.getAttribute("aria-busy"), "true");
  assert.equal(c.powerBtn.classList.contains("btn-busy"), true);

  pendingFetches.shift().resolve(okResp({ name: "Ada", started: true }));
  await restartP;
  assert.equal(c.busy, false);
  assert.equal(c.powerBtn.disabled, false);
  assert.equal(c.powerBtn.getAttribute("aria-busy"), null);
  assert.equal(c.powerBtn.classList.contains("btn-busy"), false);
  assert.equal(c.powerBtn.classList.contains("btn-done"), true, "power button flashes done");
  assert.equal(powerMenu.card, null, "menu closes on success");
  assert.equal(c.powerBtn.getAttribute("aria-expanded"), "false");
  assert.ok(byId.toast.children.at(-1).textContent.includes("Ada: started (resuming)"));

  // Reset sends no fresh and handles failure with .btn-fail + error toast.
  c.powerBtn.dispatch("click", { detail: 1 });
  await termControl(c, "reset", c.buttons.reset);  // arm
  const resetFailP = termControl(c, "reset", c.buttons.reset);  // confirm
  const resetBody = JSON.parse(pendingFetches[0].init.body);
  assert.deepEqual(resetBody, { action: "reset" });
  assert.equal("fresh" in resetBody, false, "Reset must not send fresh");
  pendingFetches.shift().resolve(errResp(503, "bridge offline"));
  await resetFailP;
  assert.equal(c.powerBtn.classList.contains("btn-fail"), true, "power button flashes fail on error");
  assert.equal(c.buttons.reset.classList.contains("btn-fail"), true);
  assert.equal(byId.toast.children.at(-1).classList.contains("fail"), true);
  assert.ok(byId.toast.children.at(-1).textContent.includes("bridge offline"));
  assert.equal(powerMenu.card, c, "menu stays open on error so user can retry or inspect");

  // Detaching card closes its open power menu.
  termDetach(c);
  assert.equal(powerMenu.card, null);

  // 6. Viewport clamping (powerMenuPlace) at desktop (1280x800) and phone (390x844) widths.
  // Desktop right-aligned below trigger.
  assert.deepEqual(powerMenuPlace({ left: 560, right: 600, top: 80, bottom: 108 }, 200, 210, 1280, 800), [400, 112]);
  // Phone right edge clamped with 8px margin.
  const [pLeft, pTop] = powerMenuPlace({ left: 330, right: 374, top: 120, bottom: 164 }, 230, 280, 390, 844);
  assert.ok(pLeft >= 8 && pLeft + 230 <= 390 - 8, `phone left=${pLeft} fits in 390px viewport`);
  assert.ok(pTop >= 8 && pTop + 280 <= 844 - 8, `phone top=${pTop} fits in 844px viewport`);
  // Phone left edge clamped when trigger is near left.
  const [pLeft2] = powerMenuPlace({ left: 10, right: 54, top: 120, bottom: 164 }, 230, 280, 390, 844);
  assert.equal(pLeft2, 8, "clamps to 8px left margin");
  // Flips above trigger near bottom of viewport.
  const [, flipTop] = powerMenuPlace({ left: 200, right: 244, top: 720, bottom: 764 }, 200, 210, 1280, 800);
  assert.equal(flipTop, 506, "flips above trigger when insufficient space below");
})().catch(e => { console.error(e); process.exit(1); });
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestPowerMenuJS(unittest.TestCase):
    def test_power_menu_interactions_keyboard_confirm_fresh_busy_and_clamping(self) -> None:
        subprocess.run(["node", "-e", JS_POWER_MENU_TEST, str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
