# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Shared button press, busy/disabled, done and error feedback across `web_page.html`."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"

# Functions in web_page.html that call fetch/termPost/termGet/fileFetch NOT from a button click:
# - HTTP transport helpers themselves (`termPost`, `termGet`, `fileFetch`)
# - Passive / background fetches (`taskCard` hover card, `loadFull` lazy body, `filePollNow` ETag poll)
NON_BUTTON_FETCH_FUNCS = frozenset({
    "termPost",
    "termGet",
    "fileFetch",
    "termPromptFetch",   # the transport of the composer's prompt.md card, which says what failed in its own line
    "termPromptWrite",
    "taskCard",
    "loadFull",
    "filePollNow",
    "addModels",  # the Add member form's model suggestions: asked when a field changes, no button
})

# Every button-triggered async action function in web_page.html that must route through `runBtn`.
EXPECTED_WIRED_FUNCS = frozenset({
    "jobMenuAct",
    "clearAlert",
    "showDetail",
    "sendMail",
    "answerQuestion",
    "discussQuestion",
    "termControl",
    "shellOpen",
    "shellClose",
    "submitAdd",
    "addBrowse",
    "fileSave",
    "openFile",
    "openDir",
    "termRefFetch",
    "openMdMenu",
    "fileCopyEdit",
})


def _extract_top_level_functions(script: str) -> dict[str, str]:
    """Return {name: source} for every top-level `function` / `async function` in `<script>`."""
    funcs: dict[str, str] = {}
    lines = script.splitlines()
    head_re = re.compile(r"^(?:async )?function ([A-Za-z_$][\w$]*)\(")
    i = 0
    while i < len(lines):
        m = head_re.match(lines[i])
        if not m:
            i += 1
            continue
        name = m.group(1)
        if lines[i].rstrip().endswith("}"):
            funcs[name] = lines[i]
            i += 1
            continue
        start = i
        i += 1
        while i < len(lines) and lines[i] != "}":
            i += 1
        funcs[name] = "\n".join(lines[start : i + 1])
        i += 1
    return funcs


class TestButtonFeedbackCSS(unittest.TestCase):
    def setUp(self) -> None:
        self.html = PAGE.read_text(encoding="utf-8")
        style_m = re.search(r"<style>(.*?)</style>", self.html, re.DOTALL)
        assert style_m, "missing <style> block"
        self.css = style_m.group(1)

    def test_shared_pressed_busy_done_fail_and_toast_css(self) -> None:
        # 1. Immediate pressed state on every <button> (active + .btn-pressed) with transform & palette-safe shift.
        self.assertIn("button:not(:disabled):active", self.css)
        self.assertIn("button:not(:disabled).btn-pressed", self.css)
        self.assertRegex(self.css, r"button:not\(:disabled\):active[^{]*\{[^}]*transform:\s*translateY\(")
        # 2. Shared busy/disabled state with progress cursor and CSS spinner.
        self.assertIn("button.btn-busy", self.css)
        self.assertIn('button[aria-busy="true"]', self.css)
        self.assertIn("@keyframes btnspin", self.css)
        self.assertRegex(self.css, r"button\.btn-busy[^{]*\{[^}]*cursor:\s*progress")
        # 3. Shared done and failed button visual feedback using palette variables.
        self.assertIn("button.btn-done", self.css)
        self.assertIn("button.btn-fail", self.css)
        self.assertRegex(self.css, r"button\.btn-done[^{]*\{[^}]*var\(--green\)")
        self.assertRegex(self.css, r"button\.btn-fail[^{]*\{[^}]*var\(--red\)")
        # 4. Reduced motion media query respects user preference.
        self.assertIn("@media (prefers-reduced-motion: reduce)", self.css)
        # 5. Shared accessible toast container for out-of-sight results & errors.
        self.assertIn('id="toast"', self.html)
        self.assertIn('aria-live="polite"', self.html)
        self.assertIn("#toast .titem.done", self.css)
        self.assertIn("#toast .titem.fail", self.css)


class TestButtonFeedbackCoverageAudit(unittest.TestCase):
    def test_every_request_sending_button_handler_uses_runBtn(self) -> None:
        html = PAGE.read_text(encoding="utf-8")
        script_m = re.search(r"<script>(.*?)</script>", html, re.DOTALL)
        assert script_m, "missing <script> block"
        script = script_m.group(1)
        funcs = _extract_top_level_functions(script)

        # Shared helpers must exist.
        for helper in ("runBtn", "btnFlash", "showToast", "bindButtonPress"):
            self.assertIn(helper, funcs, f"missing shared helper function {helper}")

        # Find every function making a network request.
        fetch_re = re.compile(r"\b(?:fetch|termPost|termGet|fileFetch)\s*\(")
        fetching = {name for name, src in funcs.items() if fetch_re.search(src)}
        button_fetching = fetching - NON_BUTTON_FETCH_FUNCS

        # Every expected request-sending button handler (plus clipboard copy) must be present and route through runBtn.
        missing_from_audit = button_fetching - EXPECTED_WIRED_FUNCS
        self.assertEqual(
            missing_from_audit,
            set(),
            f"un-audited request-sending functions found (wire through runBtn and add to EXPECTED_WIRED_FUNCS): {sorted(missing_from_audit)}",
        )
        for name in sorted(EXPECTED_WIRED_FUNCS):
            self.assertIn(name, funcs, f"expected wired handler {name} not found")
            self.assertIn(
                "runBtn",
                funcs[name],
                f"request-sending button handler `{name}` does not route through shared `runBtn`",
            )


JS_UNIT_TEST = r"""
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
    this.readOnly = false;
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
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "id") this.id = String(v);
    if (k === "class") this.className = String(v);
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
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
      delete this.dataset[camel];
    }
  }
  closest(sel) {
    let cur = this;
    while (cur) {
      if (sel === "button" && cur.tag === "button") return cur;
      cur = cur.parentNode;
    }
    return null;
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
    for (const c of this.children) c.parentNode = null;
    this.children = [];
    this.append(...kids);
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  dispatch(k, ev = {}) {
    ev.target = ev.target || this;
    ev.currentTarget = this;
    for (const f of this.on[k] || []) f(ev);
  }
  focus() { document.activeElement = this; }
  select() {}
  all() { return [this, ...this.children.filter(c => c.all).flatMap(c => c.all())]; }
}

const byId = { toast: new Node("div", "toast") };
const docListeners = {};
const winListeners = {};
const document = {
  activeElement: null,
  getElementById: id => byId[id] || (byId[id] = new Node("div", id)),
  createElement: tag => new Node(tag),
  createTextNode: t => String(t),
  addEventListener: (k, f) => { (docListeners[k] ||= []).push(f); },
  dispatch: (k, ev) => { for (const f of docListeners[k] || []) f(ev); },
};
const window = {
  addEventListener: (k, f) => { (winListeners[k] ||= []).push(f); },
  dispatch: (k, ev) => { for (const f of winListeners[k] || []) f(ev); },
  confirm: () => true,
  alert: () => {},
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

eval([
  fn("showToast"),
  fn("btnFlash"),
  fn("runBtn"),
  fn("bindButtonPress"),
].join("\n"));

(async () => {
  // 1. Immediate pressed state via delegated pointer & keyboard listeners.
  bindButtonPress();
  const b = new Node("button");
  const childSpan = new Node("span");
  b.append(childSpan);
  document.dispatch("pointerdown", { target: childSpan, button: 0 });
  assert.equal(b.classList.contains("btn-pressed"), true, "pointerdown on button child adds .btn-pressed immediately");
  window.dispatch("pointerup", {});
  // Minimum visibility floor keeps .btn-pressed briefly on very fast clicks, then clears cleanly.
  advance(200);
  assert.equal(b.classList.contains("btn-pressed"), false, "pointerup clears .btn-pressed after brief hold");

  // Disabled button ignores press.
  const disabledBtn = new Node("button");
  disabledBtn.disabled = true;
  document.dispatch("pointerdown", { target: disabledBtn, button: 0 });
  assert.equal(disabledBtn.classList.contains("btn-pressed"), false, "disabled button does not show pressed state");

  // Keyboard Space/Enter on focused button adds .btn-pressed and keyup clears it.
  document.dispatch("keydown", { target: b, key: "Enter" });
  assert.equal(b.classList.contains("btn-pressed"), true, "Enter on button adds .btn-pressed");
  window.dispatch("keyup", { key: "Enter" });
  advance(200);
  assert.equal(b.classList.contains("btn-pressed"), false, "keyup clears .btn-pressed");

  // 2. runBtn busy/disabled, double-submit prevention, group disabling, done flash + toast.
  const actionBtn = new Node("button");
  const sibling = new Node("button");
  actionBtn.classList.add("btn-pressed");
  let resolveReq, calls = 0;
  const p1 = runBtn(actionBtn, () => {
    calls++;
    return new Promise(r => { resolveReq = r; });
  }, { group: [sibling], done: res => `Saved ${res.name}` });

  assert.equal(calls, 1);
  assert.equal(actionBtn.disabled, true, "button disabled while busy");
  assert.equal(sibling.disabled, true, "group sibling disabled while busy");
  assert.equal(actionBtn.getAttribute("aria-busy"), "true", "aria-busy=true while busy");
  assert.equal(actionBtn.classList.contains("btn-busy"), true, ".btn-busy set while busy");
  assert.equal(actionBtn.classList.contains("btn-pressed"), false, ".btn-pressed cleared when busy begins");

  // Second concurrent call is ignored (double-submit guard).
  const pDup = runBtn(actionBtn, () => { calls++; });
  assert.equal(calls, 1, "concurrent double-submit prevented");
  await pDup;

  resolveReq({ name: "notes.md" });
  const result = await p1;
  assert.deepEqual(result, { name: "notes.md" });
  assert.equal(actionBtn.disabled, false, "button re-enabled after resolve");
  assert.equal(sibling.disabled, false, "sibling re-enabled after resolve");
  assert.equal(actionBtn.getAttribute("aria-busy"), null, "aria-busy cleared after resolve");
  assert.equal(actionBtn.classList.contains("btn-busy"), false, ".btn-busy cleared after resolve");
  assert.equal(actionBtn.classList.contains("btn-done"), true, ".btn-done flashed on success");
  assert.equal(byId.toast.children.length, 1, "done toast shown");
  assert.equal(byId.toast.children[0].classList.contains("done"), true);
  assert.ok(byId.toast.children[0].textContent.includes("Saved notes.md"));

  // Auto-clear timers clear both .btn-done and the done toast.
  advance(5000);
  assert.equal(actionBtn.classList.contains("btn-done"), false, ".btn-done auto-clears");
  assert.equal(byId.toast.children.length, 0, "done toast auto-clears");

  // 3. runBtn error handling: restores state, flashes .btn-fail, shows error toast with role=alert and dismiss button.
  let seenErr = null;
  let rejectReq;
  const p2 = runBtn(actionBtn, () => new Promise((_, rej) => { rejectReq = rej; }), {
    onError: e => { seenErr = e.message; },
  });
  assert.equal(actionBtn.getAttribute("aria-busy"), "true");
  rejectReq(new Error("bridge offline"));
  await p2;
  assert.equal(seenErr, "bridge offline");
  assert.equal(actionBtn.disabled, false, "button re-enabled after failure");
  assert.equal(actionBtn.getAttribute("aria-busy"), null, "aria-busy cleared after failure");
  assert.equal(actionBtn.classList.contains("btn-busy"), false, ".btn-busy cleared after failure");
  assert.equal(actionBtn.classList.contains("btn-fail"), true, ".btn-fail flashed on failure");
  assert.equal(byId.toast.children.length, 1, "error toast shown");
  const failToast = byId.toast.children[0];
  assert.equal(failToast.classList.contains("fail"), true);
  assert.equal(failToast.getAttribute("role"), "alert");
  assert.ok(failToast.textContent.includes("bridge offline"));
  const closeBtn = failToast.all().find(n => n.tag === "button");
  assert.ok(closeBtn, "error toast has dismiss button");
  closeBtn.dispatch("click");
  assert.equal(byId.toast.children.length, 0, "clicking toast dismiss button removes toast");
  advance(3000);
  assert.equal(actionBtn.classList.contains("btn-fail"), false, ".btn-fail auto-clears");
})().catch(e => { console.error(e); process.exit(1); });
"""


JS_WIRED_HANDLERS_TEST = r"""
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
    this.readOnly = false;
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
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "id") this.id = String(v);
    if (k === "class") this.className = String(v);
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
    for (const c of this.children) c.parentNode = null;
    this.children = [];
    this.append(...kids);
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  focus() {}
  select() {}
  all() { return [this, ...this.children.filter(c => c.all).flatMap(c => c.all())]; }
}

const byId = {
  toast: new Node("div", "toast"),
  maildraft: new Node("textarea", "maildraft"),
  mailnote: new Node("div", "mailnote"),
  mailsend: new Node("button", "mailsend"),
  mailto: new Node("select", "mailto"),
  mailreply: new Node("div", "mailreply"),
  alerts: new Node("div", "alerts"),
  acount: new Node("span", "acount"),
  "alertsbtn-n": new Node("span", "alertsbtn-n"),
  alertsbtn: new Node("button", "alertsbtn"),
  "sec-alerts": new Node("section", "sec-alerts"),
  jobmenu: new Node("div", "jobmenu"),
};
const document = {
  activeElement: null,
  getElementById: id => byId[id] || (byId[id] = new Node("div", id)),
  createElement: tag => new Node(tag),
  createTextNode: t => String(t),
};
const window = { confirm: () => true, alert: () => {}, innerWidth: 1200, innerHeight: 800 };
const localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
const navigator = { clipboard: { writeText: async () => {} } };
const setTimeout = () => 1;
const clearTimeout = () => {};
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
const setText = (id, t) => { document.getElementById(id).textContent = t; };
const replace = (id, ...ns) => document.getElementById(id).replaceChildren(...ns.flat().filter(n => n != null));
const inTopic = () => true, age = () => "1s", when = () => "now", kv = () => new Node("dl");
const ui = { topic: null };
const layoutHas = new Set(["alerts"]);
let activePopup = null;
const setPopup = v => { activePopup = v; };
const stopDictation = () => {};
const setReply = () => { mail.replyTo = null; };
const render = () => {};
const memo = {};
const mail = { open: true, team: "t1", to: "", replyTo: null, sending: false };
const quest = { drafts: new Map(), state: new Map() };
const term = { closedShells: new Set(), focusShell: null };
const termId = (t, k) => `term:${t}/${k}`;
const termNote = (c, text, bad) => { c._lastNote = [text, Boolean(bad)]; };
const shellGone = c => { c._gone = true; };
const addWrite = () => {};
const addPromptNote = () => {};
let snap = {
  token: "tok",
  t: 100,
  can_clear_alerts: true,
  ui: { as: "Wolf" },
  alerts: [{ id: 42, kind: "host_low_mem", detail: "low mem", agent: null, topic: null, created_at: 90 }],
  jobs: [{ id: "j1", label: "suite", prio: "medium", state: "queued" }],
  questions: [{ id: 9, topic: "t1", options: ["yes", "no"], asker: "Hector", text: "Ship?" }],
};
const jobMenu = { box: byId.jobmenu, id: "j1", x: 10, y: 10, sig: null, confirm: false, pending: false, activeKey: null, error: "", press: null };
const fillJobMenu = () => {};
const closeJobMenu = () => { jobMenu.id = null; };
const alertClears = new Map();
const PRIO = { high: ["▲", "high"], medium: ["●", "medium"], low: ["▽", "low"] };
const shellTitle = (host, sh) => (host ? `${host} terminal` : sh.name);

// Controllable deferred fetch queue.
const pendingFetches = [];
const fetch = (url, init = {}) => new Promise((resolve, reject) => {
  pendingFetches.push({ url, init, resolve, reject });
});
const okResp = body => ({ ok: true, status: 200, statusText: "OK", headers: { get: () => null }, json: async () => body });
const errResp = (status, error) => ({ ok: false, status, statusText: "Error", headers: { get: () => null }, json: async () => ({ error }) });

eval([
  fn("showToast"),
  fn("btnFlash"),
  fn("runBtn"),
  fn("termPost"),
  fn("termGet"),
  fn("termControlBody"),
  fn("termControlDone"),
  fn("sendMail"),
  fn("clearAlert"),
  fn("renderAlerts"),
  fn("jobMenuItems"),
  fn("jobMenuAct"),
  fn("answerQuestion"),
  fn("discussQuestion"),
  fn("termControl"),
  fn("shellOpen"),
  fn("shellClose"),
  fn("submitAdd"),
].join("\n"));

const lastToast = () => byId.toast.children.at(-1);

(async () => {
  // 1. sendMail: busy while in flight -> done flash + #mailnote + toast; failure -> fail flash + #mailnote.bad + fail toast.
  byId.maildraft.value = "hello team";
  const mailP = sendMail();
  assert.equal(byId.mailsend.disabled, true);
  assert.equal(byId.mailsend.getAttribute("aria-busy"), "true");
  assert.equal(byId.mailsend.classList.contains("btn-busy"), true);
  pendingFetches.shift().resolve(okResp({ id: 101, to: ["Priam"] }));
  await mailP;
  assert.equal(byId.mailsend.disabled, false);
  assert.equal(byId.mailsend.classList.contains("btn-done"), true);
  assert.ok(byId.mailnote.textContent.includes("#101"));
  assert.equal(lastToast().classList.contains("done"), true);

  byId.maildraft.value = "retry";
  const mailFail = sendMail();
  pendingFetches.shift().resolve(errResp(400, "team has no manager"));
  await mailFail;
  assert.equal(byId.mailsend.classList.contains("btn-fail"), true);
  assert.equal(byId.mailnote.className, "bad");
  assert.equal(lastToast().classList.contains("fail"), true);
  assert.ok(lastToast().textContent.includes("team has no manager"));

  // 2. clearAlert: busy on button + re-rendered button -> done toast on resolve; fail toast + inline alert-error on reject.
  renderAlerts(snap);
  const clearBtn = byId.alerts.all().find(n => n.tag === "button" && n.classList.contains("alert-clear"));
  assert.ok(clearBtn, "alert clear button rendered");
  const alertP = clearAlert(42, clearBtn);
  const busyClearBtn = byId.alerts.all().find(n => n.tag === "button" && n.classList.contains("alert-clear"));
  assert.equal(busyClearBtn.disabled, true);
  assert.equal(busyClearBtn.getAttribute("aria-busy"), "true");
  assert.equal(busyClearBtn.classList.contains("btn-busy"), true);
  pendingFetches.shift().resolve(okResp({ dismissed: true, id: 42 }));
  await alertP;
  assert.equal(lastToast().classList.contains("done"), true);
  assert.ok(lastToast().textContent.includes("#42"));

  // 3. jobMenuAct: priority change -> busy -> done toast after menu closes.
  const prioBtn = new Node("button");
  const jmP = jobMenuAct("prio", "high", prioBtn);
  assert.equal(prioBtn.getAttribute("aria-busy"), "true");
  assert.equal(prioBtn.classList.contains("btn-busy"), true);
  pendingFetches.shift().resolve(okResp({ id: "j1", prio: "high" }));
  await jmP;
  assert.equal(jobMenu.id, null);
  assert.equal(lastToast().classList.contains("done"), true);
  assert.ok(lastToast().textContent.includes("j1"));

  // 4. answerQuestion & discussQuestion: busy + done toast.
  const qBtn = new Node("button");
  const ansP = answerQuestion(9, "yes", false, qBtn);
  assert.equal(qBtn.getAttribute("aria-busy"), "true");
  pendingFetches.shift().resolve(okResp({ id: 9, state: "answered", choice: "yes" }));
  await ansP;
  assert.equal(lastToast().classList.contains("done"), true);

  quest.state.delete(9);
  const dBtn = new Node("button");
  const disP = discussQuestion(9, dBtn);
  assert.equal(dBtn.getAttribute("aria-busy"), "true");
  pendingFetches.shift().resolve(okResp({ id: 9, state: "discuss" }));
  await disP;
  assert.equal(lastToast().classList.contains("done"), true);

  // 5. termControl: busy on clicked button + sibling buttons disabled -> done flash + termNote + toast (no fresh in payload).
  const startBtn = new Node("button"), stopBtn = new Node("button");
  const tc = { topic: "t1", name: "Ada", busy: false, buttons: { start: startBtn, stop: stopBtn }, rowStart: new Node("button"), rowRemove: new Node("button") };
  const ctrlP = termControl(tc, "start", startBtn);
  assert.equal(startBtn.disabled, true);
  assert.equal(stopBtn.disabled, true);
  assert.equal(startBtn.getAttribute("aria-busy"), "true");
  assert.equal(startBtn.classList.contains("btn-busy"), true);
  const ctrlBody = JSON.parse(pendingFetches[0].init.body);
  assert.deepEqual(ctrlBody, { action: "start" });
  assert.equal("fresh" in ctrlBody, false);
  pendingFetches.shift().resolve(okResp({ name: "Ada", started: true }));
  await ctrlP;
  assert.equal(startBtn.disabled, false);
  assert.equal(stopBtn.disabled, false);
  assert.equal(startBtn.classList.contains("btn-done"), true);
  assert.equal(lastToast().classList.contains("done"), true);
  assert.ok(lastToast().textContent.includes("Ada"));

  // 6. shellOpen & shellClose: busy + done toast. A second press before the answer opens a second shell:
  // the button stays enabled, and is busy until both have answered.
  const shBtn = new Node("button");
  const shP = shellOpen({ topic: "t1" }, shBtn), shP2 = shellOpen({ topic: "t1" }, shBtn);
  assert.equal(pendingFetches.length, 2);
  assert.equal(Boolean(shBtn.disabled), false);
  assert.equal(shBtn.getAttribute("aria-busy"), "true");
  pendingFetches.shift().resolve(okResp({ name: "shell-2", number: 2 }));
  await shP;
  assert.equal(shBtn.getAttribute("aria-busy"), "true");
  assert.equal(shBtn.classList.contains("btn-busy"), true);
  pendingFetches.shift().resolve(okResp({ name: "shell-1", number: 1 }));
  await shP2;
  assert.equal(shBtn.classList.contains("btn-busy"), false);
  assert.equal(Boolean(shBtn.disabled), false);
  assert.equal(shBtn.classList.contains("btn-done"), true);
  assert.equal(lastToast().classList.contains("done"), true);
  assert.ok(lastToast().textContent.includes("shell-1"));

  const sc = { name: "shell-1", path: "term/t1/shells/1", busy: false, close: new Node("button") };
  const scP = shellClose(sc);
  assert.equal(sc.close.getAttribute("aria-busy"), "true");
  pendingFetches.shift().resolve(okResp({ closed: true }));
  await scP;
  assert.equal(sc._gone, true);
  assert.equal(lastToast().classList.contains("done"), true);

  // 7. submitAdd: busy + choice disabled -> done toast when popup closes.
  const addA = {
    team: { topic: "t1" }, template: "", saved: {},
    f: { name: { value: "Nova" }, cli: { value: "claude" }, role: { value: "developer" }, cwd: { value: "/tmp" },
         model: { value: "" }, args: { value: "" }, proxy: { value: "" }, host: { value: "" }, prompt: { value: "" } },
    choice: new Node("select"), button: new Node("button"), note: new Node("span"), form: new Node("form"),
  };
  const addP = submitAdd(addA);
  assert.equal(addA.button.disabled, true);
  assert.equal(addA.choice.disabled, true);
  assert.equal(addA.button.getAttribute("aria-busy"), "true");
  assert.equal(addA.button.classList.contains("btn-busy"), true);
  pendingFetches.shift().resolve(okResp({ name: "Nova", started: true }));
  await addP;
  assert.equal(addA.button.disabled, false);
  assert.equal(addA.choice.disabled, false);
  assert.equal(addA.button.classList.contains("btn-done"), true);
  assert.equal(lastToast().classList.contains("done"), true);
  assert.ok(lastToast().textContent.includes("Nova"));
})().catch(e => { console.error(e); process.exit(1); });
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestButtonFeedbackJS(unittest.TestCase):
    def test_runBtn_busy_done_fail_double_submit_and_toast(self) -> None:
        subprocess.run(["node", "-e", JS_UNIT_TEST, str(PAGE)], check=True)

    def test_all_wired_request_handlers_feedback_end_to_end(self) -> None:
        subprocess.run(["node", "-e", JS_WIRED_HANDLERS_TEST, str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
