# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Multiple independent file cards (.fcard), dedup/focus, independent live ETag polling,
markdown relative links opening their own cards, layout placement, and reload survival; and the
file explorer, one overlay at the point it was opened."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


# Shared Node DOM & harness for exercising the real multi-card file JS from web_page.html.
HARNESS = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const page = fs.readFileSync(process.argv[1], "utf8");
const stat = path.join(path.dirname(process.argv[1]), "static");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

class Node {
  constructor(tag, id = "") {
    this.nodeType = 1;
    this.tag = String(tag).toLowerCase();
    this.id = id;
    this.hidden = false;
    this.disabled = false;
    this.readOnly = false;
    this.textContent = "";
    this.innerHTML = "";
    this.title = "";
    this.value = "";
    this.className = "";
    this.scrollTop = 0;
    this.scrollLeft = 0;
    this.children = [];
    this.parentNode = null;
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.on = {};
    this.focused = 0;
    this.scrolledIntoView = 0;
    this.classes = new Set();
    this.rect = null;
    const self = this;
    this.classList = {
      add(k) { self.classes.add(k); },
      remove(...ks) { for (const k of ks) self.classes.delete(k); },
      toggle(k, on) { if (on === undefined) on = !self.classes.has(k); on ? self.classes.add(k) : self.classes.delete(k); },
      contains(k) { return self.classes.has(k); },
    };
  }
  get firstChild() { return this.children[0] || null; }
  getBoundingClientRect() { return this.rect || { left: 0, right: 0, top: 0, bottom: 0 }; }
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "id") this.id = String(v);
    if (k === "class") { this.className = String(v); for (const c of String(v).split(/\s+/).filter(Boolean)) this.classes.add(c); }
    if (k === "hidden") this.hidden = true;
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
      this.dataset[camel] = String(v);
    }
  }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; }
  detach() {
    if (this.parentNode) {
      this.parentNode.children = this.parentNode.children.filter(x => x !== this);
      this.parentNode = null;
    }
  }
  append(...kids) {
    for (const k of kids.flat()) {
      if (k == null) continue;
      if (typeof k === "string" || typeof k === "number") {
        this.textContent += String(k);
        continue;
      }
      if (k.detach) k.detach();
      k.parentNode = this;
      this.children.push(k);
    }
  }
  insertBefore(k, ref) {
    if (k.detach) k.detach();
    k.parentNode = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i < 0) this.children.push(k); else this.children.splice(i, 0, k);
  }
  remove() { this.detach(); }
  replaceChildren(...kids) {
    for (const c of this.children) c.parentNode = null;
    this.children = [];
    if (this.classes.has("filebody")) bodyReplaceCount.set(this, (bodyReplaceCount.get(this) || 0) + 1);
    for (const k of kids.flat()) {
      if (k == null) continue;
      if (typeof k === "string" || typeof k === "number") {
        const t = new Node("span"); t.textContent = String(k); t.parentNode = this; this.children.push(t);
        continue;
      }
      if (k.detach) k.detach();
      k.parentNode = this;
      this.children.push(k);
    }
  }
  replaceWith(next) {
    if (!this.parentNode) return;
    const i = this.parentNode.children.indexOf(this);
    if (i >= 0) { this.parentNode.children[i] = next; next.parentNode = this.parentNode; this.parentNode = null; }
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  dispatch(k, ev = {}) {
    ev.target = ev.target || this;
    ev.preventDefault = ev.preventDefault || (() => {});
    for (const f of this.on[k] || []) f(ev);
  }
  click() { this.dispatch("click"); }
  focus() { this.focused++; if (this._doc) this._doc.activeElement = this; this.dispatch("focusin"); }
  select() {}
  scrollIntoView(opts) { this.scrolledIntoView++; this.lastScrollOpts = opts; }
  contains(node) {
    let cur = node;
    while (cur) { if (cur === this) return true; cur = cur.parentNode; }
    return false;
  }
  all() {
    const out = [this];
    for (const c of this.children) if (c && c.all) out.push(...c.all());
    return out;
  }
  querySelectorAll(sel) {
    const nodes = this.all().slice(1);
    if (sel === "[id]") return nodes.filter(n => n.id);
    if (sel === "[data-line]") return nodes.filter(n => n.dataset && n.dataset.line);
    if (sel === "img[src]") return nodes.filter(n => n.tag === "img" && n.attrs.src);
    if (sel.startsWith(".")) {
      const cls = sel.slice(1);
      return nodes.filter(n => n.classes.has(cls) || (n.className || "").split(/\s+/).includes(cls));
    }
    return [];
  }
}

const bodyReplaceCount = new Map();
const flush = async () => { for (let i = 0; i < 6; i++) await new Promise(r => setImmediate(r)); };

function makeEnv(initialStorage = {}) {
  const stored = { ...initialStorage };
  const localStorage = {
    getItem: k => (k in stored ? stored[k] : null),
    setItem: (k, v) => { stored[k] = String(v); },
    removeItem: k => { delete stored[k]; },
  };
  const nodes = {};
  const getNode = id => id === "file-view-closed" ? (nodes[id] || null) : (nodes[id] || (nodes[id] = new Node("div", id)));
  const body = new Node("body");
  body.appendChild = n => { body.append(n); if (n && n.id) nodes[n.id] = n; return n; };
  const document = {
    activeElement: null,
    visibilityState: "visible",
    title: "dasteam",
    body,
    getElementById: getNode,
    createElement: tag => { const n = new Node(tag); n._doc = document; return n; },
    createTextNode: s => String(s),
  };
  const location = { hash: "", pathname: "/", search: "", origin: "http://localhost:8765" };
  const replaceStateCalls = [];
  const pushStateCalls = [];
  const history = {
    replaceState(state, unused, url) {
      replaceStateCalls.push({ state, unused, url });
      const u = new URL(String(url), location.origin + location.pathname + location.search);
      location.pathname = u.pathname;
      location.search = u.search;
      location.hash = u.hash;
    },
    pushState(state, unused, url) {
      pushStateCalls.push({ state, unused, url });
      const u = new URL(String(url), location.origin + location.pathname + location.search);
      location.pathname = u.pathname;
      location.search = u.search;
      location.hash = u.hash;
    },
  };
  let confirmReply = true;
  let confirmCalls = 0;
  const window = {
    innerWidth: 1280, innerHeight: 800,
    confirm: () => { confirmCalls++; return confirmReply; },
    addEventListener: () => {},
    open: () => {},
  };
  const navigator = { clipboard: { writeText: async () => {} } };
  let detailClosed = 0, popupClosed = 0;
  const dsheet = { hidden: false };
  let activePopup = "messages";
  const closeDetail = () => { detailClosed++; dsheet.hidden = true; };
  const setPopup = v => { if (v === null) popupClosed++; activePopup = v; };
  let layoutUpdates = 0;
  const layoutLeaves = [];
  const layoutRenames = [];
  const layoutApply = f => {
    const rec = { v: 2, next: 1, cols: [], places: {}, open: [] };
    f(rec);
  };
  const layoutLeave = (r, id) => { layoutLeaves.push(id); return r; };
  const layoutRename = (r, a, b) => { layoutRenames.push([a, b]); return r; };
  const layoutUpdate = () => { layoutUpdates++; };
  // What the File view button asks of the layout: a place for its card, and none left when it goes.
  const layoutForgets = [], layoutPlaces = [];
  const layoutForget = (r, ids) => { layoutForgets.push(...ids); return r; };
  const layoutPlace = (r, id, col, at) => { layoutPlaces.push([id, col, at]); return r; };
  const layoutPlaceDefault = (r, id) => { layoutPlaces.push([id, "default"]); return r; };
  const layoutShown = () => [];
  const layoutChange = f => { layoutApply(f); layoutUpdate(); };
  const term = { cards: new Map(), teams: [], homes: new Map() };
  const termId = (topic, key) => `term:${topic}/${key}`;

  const el = (tag, attrs, ...kids) => {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null || v === false) continue;
      if (k === "class") { e.className = v; for (const c of String(v).split(/\s+/).filter(Boolean)) e.classes.add(c); }
      else if (k === "text") e.textContent = String(v);
      else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
      else e.setAttribute(k, v);
    }
    e.append(...kids.flat().filter(k => k != null));
    return e;
  };

  let snap = null;
  const HL_MAX = 0, fileLangHint = () => null, loadHighlight = async () => ({});
  const loadMarkdown = async () => ({ render: t => t });
  const mdRender = (_lib, text, fc) => {
    const view = el("div", { class: "mdview" });
    view.textContent = "MD:" + text;
    // Parse simple headings `# Title` and markdown links `[label](href)` for testing real mdClick & mdAnchor.
    let lineNo = 0;
    for (const line of text.split("\n")) {
      lineNo++;
      const hm = /^#+\s+(.+)$/.exec(line);
      if (hm) {
        const slug = hm[1].toLowerCase().trim().replace(/[^a-z0-9\s_-]/g, "").replace(/\s/g, "-");
        const h = el("h1", { id: "md-" + slug, "data-line": String(lineNo), text: hm[1] });
        view.append(h);
      }
      for (const lm of line.matchAll(/\[([^\]]+)\]\(([^)]+)\)/g)) {
        const a = el("a", { href: lm[2], text: lm[1] });
        view.append(a);
      }
    }
    view.addEventListener("click", ev => mdClick(ev, fc));
    return view;
  };

  let nextTimer = 0;
  const timers = new Map();
  const setTimeout = (f, ms) => { const id = ++nextTimer; timers.set(id, { f, ms }); return id; };
  const clearTimeout = id => { timers.delete(id); };
  const fireTimer = async id => {
    const t = timers.get(id);
    assert.ok(t, "timer " + id + " must exist");
    timers.delete(id);
    await t.f();
  };

  const remoteFiles = new Map();
  const remoteDirs = new Map();
  const fetchLog = [];
  const termGet = async (route, params) => {
    const p = params.path || "";
    fetchLog.push({ route, path: p, kind: "list" });
    const entry = remoteDirs.get(route + "?" + p + (params.as_of ? "@" + params.as_of : ""));
    if (!entry) throw Object.assign(new Error("no such dir"), { status: 404 });
    return entry;
  };
  const fetch = async (url, init = {}) => {
    const headers = init.headers || {};
    const u = new URL("http://localhost/" + url);
    const reqPath = u.searchParams.get("path");
    const reqId = u.searchParams.get("id");
    const asOf = u.searchParams.get("as_of");
    const key = reqId ? u.pathname + "?id=" + reqId : u.pathname + "?" + reqPath + (asOf ? "@" + asOf : "");
    const inm = headers["If-None-Match"] || null;
    fetchLog.push({ pathname: u.pathname, path: reqPath, inm, token: headers["X-Dasteam-Token"] });
    const entry = remoteFiles.get(key);
    if (!entry) {
      return {
        ok: false, status: 503, statusText: "Service Unavailable",
        headers: { get: () => null },
        json: async () => ({ error: "Machine offline (no file bridge reachable)" }),
      };
    }
    if (entry.error) {
      return {
        ok: false, status: entry.status || 500, statusText: "Error",
        headers: { get: () => null },
        json: async () => ({ error: entry.error }),
      };
    }
    if (inm && entry.etag && entry.etag === inm) {
      return {
        ok: false, status: 304, statusText: "Not Modified",
        headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
        json: async () => { throw new Error("304 has no body"); },
      };
    }
    if (entry.bytes != null) {
      const hdrs = { etag: entry.etag, "x-file-path": encodeURIComponent(entry.resolvedPath || reqPath) };
      if (entry.in_read_root !== undefined) hdrs["x-file-in-read-root"] = entry.in_read_root ? "1" : "0";
      return {
        ok: true, status: 200, statusText: "OK",
        headers: { get: k => hdrs[k.toLowerCase()] ?? null },
        blob: async () => ({ size: entry.bytes }),
      };
    }
    const payload = {
      path: entry.resolvedPath || reqPath,
      size: entry.text.length,
      truncated: false,
      text: entry.text,
    };
    if (entry.version) payload.version = entry.version;
    if (entry.edit_error) payload.edit_error = entry.edit_error;
    if (entry.in_read_root !== undefined) payload.in_read_root = entry.in_read_root;
    return {
      ok: true, status: 200, statusText: "OK",
      headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
      json: async () => payload,
    };
  };

  let api;
  eval(
    pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
    + fn("parseFileRef") + "\n"
    + fn("formatFileHash") + "\n"
    + fn("parseFileHash") + "\n"
    + fn("formatArtifactHash") + "\n"
    + fn("parseArtifactHash") + "\n"
    + pick(/^const FILE_POLL_MS = .*$/m) + "\n"
    + pick(/^const FILE_CARDS_STORAGE_KEY = .*$/m) + "\n"
    + pick(/^const fileCards = .*$/m) + "\n"
    + pick(/^const fileState = .*$/m) + "\n"
    + pick(/^const isMarkdown = .*$/m) + "\n" + pick(/^const isImage = .*$/m) + "\n"
    + pick(/^const fileDir = .*$/m) + "\n"
    + pick(/^const fileRoute = .*$/m) + "\n"
    + pick(/^const fileUrl = .*$/m) + "\n"
    + pick(/^const fileJoin = .*$/m) + "\n"
    + pick(/^const fileExplorer = \{.*?^\};/ms) + "\n"
    + pick(/^const EXPLORER_WIDTH = .*$/m) + "\n"
    + pick(/^const explorerKey = .*$/m) + "\n"
    + pick(/^const explorerPointOf = .*$/m) + "\n"
    + pick(/^const fileChanged = .*$/m) + "\n"
    + pick(/^const fileAnyChanged = .*$/m) + "\n"
    + pick(/^const FILE_CONFLICT_MESSAGE = .*$/m) + "\n"
    + pick(/^const FILE_NEW = .*$/m) + "\n"
    + pick(/^const MACHINE_HOMES_KEY = .*$/m) + "\n"
    + ["isFileViewMode", "applyFileViewMode", "fileViewSetTitle", "fileViewShowClosed", "fileViewHideClosed",
       "fileCardMachine", "fileCardTabHref", "fileUpdateTabLink", "fileNormalizePath", "fileCardKey", "fileSourceSpec", "fileSerializeCards", "filePersist",
       "fileLoadSavedCards", "fileResolveSource", "fileCardMarkActive", "fileFocusCard", "fileApplyLine",
       "cardGlyph", "createFileCard", "fileCardClose", "fileCloseFocused", "fileFindOpen", "fileRekeyCard",
       "fileResolve", "fileAsOf", "fileFetch", "fileSameResponse", "fileShouldPoll", "filePollStop",
       "filePollSchedule", "fileConflictActions", "fileUpdateInfo", "fileSetDiskNotice",
       "filePollNow", "fileVisibilityChanged", "fileReveal", "openFile", "openArtifact", "openMachineFile", "checkFileHash",
       "fileRestoreCards", "age", "popPlace", "popPosition", "popTab", "popOutside", "popShow", "popHide", "popAlone",
       "explorerPlace", "explorerPosition", "explorerCrumbs", "explorerFitCrumbs",
       "explorerRows", "explorerRender", "explorerSelect", "explorerOpenRow", "explorerUp", "explorerKeydown",
       "explorerPointer", "explorerClose", "openDir", "fileSize", "renderFile", "renderFileImage", "fileCanLeave",
       "fileEditReason", "fileEditControls", "fileStartEdit", "fileEndEdit", "fileEditStatus",
       "fileCopyEdit", "fileSave", "fileToggleMode", "fileSources", "fileCardPick", "fileViewAdd", "explorerSources",
       "mdClick", "mdAnchor", "mdJump", "machineHome", "machineHomeKeep"].map(fn).join("\n")
    + "\napi = { fileCards, fileState, formatArtifactHash, parseArtifactHash, isFileViewMode, applyFileViewMode, "
    + "fileCardTabHref, fileUpdateTabLink, fileNormalizePath, fileCardKey, filePersist, fileLoadSavedCards, "
    + "fileCardClose, fileCloseFocused, openFile, openArtifact, openMachineFile, openDir, checkFileHash, fileRestoreCards, "
    + "fileExplorer, explorerPlace, explorerPosition, explorerKeydown, explorerPointer, explorerClose, explorerOpenRow, "
    + "filePollNow, fileVisibilityChanged, fileStartEdit, fileEndEdit, fileToggleMode, mdClick, mdAnchor, "
    + "fileSources, fileCardPick, fileViewAdd, explorerSources, FILE_NEW, machineHome, machineHomeKeep, "
    + "setSnap: s => { snap = s; } };"
  );

  return {
    api, stored, localStorage, document, location, history, replaceStateCalls, pushStateCalls,
    timers, fireTimer, remoteFiles, remoteDirs, fetchLog, window,
    layoutLeaves, layoutRenames, layoutForgets, layoutPlaces, term,
    get detailClosed() { return detailClosed; },
    get popupClosed() { return popupClosed; },
    get layoutUpdates() { return layoutUpdates; },
    get confirmCalls() { return confirmCalls; },
    setConfirmReply: v => { confirmReply = v; },
    bodyReplaces: fc => bodyReplaceCount.get(fc.els.body) || 0,
  };
}
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestMultiFileCards(unittest.TestCase):
    def run_js(self, script: str) -> None:
        res = subprocess.run(["node", "-e", HARNESS + script, str(PAGE)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr or res.stdout)

    def test_no_singleton_sec_file_and_dynamic_fcard_structure(self) -> None:
        html = PAGE.read_text(encoding="utf-8")
        self.assertNotIn('<section id="sec-file"', html)
        self.assertNotIn('id="filebody"', html)
        self.assertNotIn('id="filepath"', html)
        self.assertIn(".fcard", html)
        self.assertIn("const fileCards = new Map()", html)
        self.assertIn('const FILE_CARDS_STORAGE_KEY = "dasteam-file-cards"', html)

    def test_multi_card_open_dedup_focus_and_independent_close(self) -> None:
        self.run_js(r"""
(async () => {
  const env = makeEnv();
  const { api, remoteFiles, fetchLog, timers, document } = env;
  api.setSnap({ token: "tok1" });

  remoteFiles.set("/file/machine-a?/w/alpha.md", { text: "# Alpha\n\nline 2\nline 3\n", etag: '"a1"' });
  remoteFiles.set("/file/machine-b?/var/log/beta.txt", { text: "b1\nb2\nb3\n", etag: '"b1"' });
  remoteFiles.set("/file/machine-a?/w/gamma.txt", { text: "g1\ng2\n", etag: '"g1"' });

  // 1. Open two files on different machines + a third file -> three independent .fcard cards open simultaneously.
  const fcA = await api.openMachineFile("machine-a", "/w/alpha.md", null);
  const fcB = await api.openMachineFile("machine-b", "/var/log/beta.txt", 2);
  const fcC = await api.openMachineFile("machine-a", "/w/gamma.txt", null);

  assert.equal(api.fileCards.size, 3);
  assert.equal(fcA.id, "file:host:machine-a:/w/alpha.md");
  assert.equal(fcB.id, "file:host:machine-b:/var/log/beta.txt");
  assert.equal(fcC.id, "file:host:machine-a:/w/gamma.txt");
  assert.equal(fcA.box.className, "fcard");
  assert.equal(fcA.box.dataset.fileCard, fcA.id);
  assert.equal(fcA.els.path.textContent, "machine-a:/w/alpha.md");
  assert.equal(fcB.els.path.textContent, "machine-b:/var/log/beta.txt");
  assert.equal(fcC.els.path.textContent, "machine-a:/w/gamma.txt");
  assert.equal(fcA.els.body.children[0].textContent, "MD:# Alpha\n\nline 2\nline 3\n");
  assert.equal(fcB.els.body.children[0].children[1].classes.has("hit"), true, "line 2 highlighted in card B");
  assert.equal(timers.size, 3, "each open file card has its own poll timer");

  // 2. Reopening an already-open file (even with unnormalized .. path) focuses existing card & jumps to #L3 without duplicating or refetching.
  const fetchesBefore = fetchLog.length;
  const focusBefore = fcB.box.focused;
  const scrollBefore = fcB.box.scrolledIntoView;
  const again = await api.openMachineFile("machine-b", "/var/log/sub/../beta.txt", 3);
  assert.equal(again, fcB, "must return existing card instance");
  assert.equal(api.fileCards.size, 3, "must NOT create a duplicate card");
  assert.equal(fetchLog.length, fetchesBefore, "focusing already-open file must NOT refetch");
  assert.ok(fcB.box.focused > focusBefore, "existing card must be focused");
  assert.ok(fcB.box.scrolledIntoView > scrollBefore, "existing card must scroll into view");
  assert.equal(fcB.at, 3);
  assert.equal(fcB.els.body.children[0].children[2].classes.has("hit"), true, "line 3 now highlighted");
  assert.equal(fcB.els.body.children[0].children[1].classes.has("hit"), false, "old line 2 highlight cleared");
  assert.match(fcB.els.info.textContent, /line 3/);

  // 3. Closing card A via its × button removes ONLY card A and stops ONLY card A's poll timer.
  const timerB = fcB.pollTimer;
  const timerC = fcC.pollTimer;
  fcA.els.close.click();
  assert.equal(api.fileCards.size, 2);
  assert.equal(api.fileCards.has(fcA.id), false);
  assert.equal(fcA.open, false);
  assert.equal(fcA.pollTimer, null);
  assert.equal(timers.size, 2);
  assert.ok(timers.has(timerB), "card B poll timer must stay active");
  assert.ok(timers.has(timerC), "card C poll timer must stay active");
  assert.equal(api.fileCards.has(fcB.id), true);
  assert.equal(api.fileCards.has(fcC.id), true);

  // 4. Esc closes ONLY the focused file card, never other open cards.
  fcB.box.focus();
  assert.equal(api.fileCloseFocused(), true);
  assert.equal(api.fileCards.size, 1);
  assert.equal(api.fileCards.has(fcB.id), false);
  assert.equal(api.fileCards.has(fcC.id), true);
  assert.equal(timers.size, 1);

  // Esc when focus is outside any file card closes nothing.
  document.activeElement = new Node("div", "other");
  assert.equal(api.fileCloseFocused(), false);
  assert.equal(api.fileCards.size, 1);

  // 5. Terminal relative path resolves to canonical key & dedups on reopen.
  const termAda = { topic: "demo", name: "Ada", id: "term:demo/ada", open: true, xt: { focus() {} } };
  remoteFiles.set("/term/demo/Ada/file?docs/note.txt", { text: "hello\n", resolvedPath: "/w/docs/note.txt", version: "v1", etag: '"t1"' });
  const fcRel = await api.openFile(termAda, "docs/note.txt", null);
  assert.equal(fcRel.id, "file:term:demo/Ada:/w/docs/note.txt", "re-keyed to canonical resolved path");
  const countAfterRel = api.fileCards.size;
  const dupAbs = await api.openFile(termAda, "/w/docs/note.txt", 1);
  assert.equal(dupAbs, fcRel, "opening resolved absolute path focuses same card");
  assert.equal(api.fileCards.size, countAfterRel);

  // Unsaved edit in fcRel prompts on closing fcRel, but closing fcC does not prompt.
  api.fileStartEdit(fcRel);
  fcRel.edit.editor.value = "modified\n";
  env.setConfirmReply(false);
  fcRel.els.close.click();
  assert.equal(env.confirmCalls, 1);
  assert.equal(api.fileCards.has(fcRel.id), true, "declining confirm keeps edited card open");
  fcC.els.close.click();
  assert.equal(env.confirmCalls, 1, "closing unedited card C must not prompt");
  assert.equal(api.fileCards.has(fcC.id), false);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_independent_live_etag_rerender_and_visibility(self) -> None:
        self.run_js(r"""
(async () => {
  const env = makeEnv();
  const { api, remoteFiles, timers, fireTimer, document, fetchLog } = env;
  api.setSnap({ token: "tok1" });

  remoteFiles.set("/file/box-a?/w/one.md", { text: "# One v1\n", etag: '"e1"' });
  remoteFiles.set("/file/box-b?/w/two.md", { text: "# Two v1\n", etag: '"f1"' });

  const fc1 = await api.openMachineFile("box-a", "/w/one.md", null);
  const fc2 = await api.openMachineFile("box-b", "/w/two.md", null);

  fc1.els.body.scrollTop = 240;
  fc1.els.body.scrollLeft = 18;
  fc2.els.body.scrollTop = 95;
  const rep1Before = env.bodyReplaces(fc1);
  const rep2Before = env.bodyReplaces(fc2);

  // Modify ONLY file 1 on disk; file 2 stays unchanged (304).
  remoteFiles.set("/file/box-a?/w/one.md", { text: "# One v2\nupdated\n", etag: '"e2"' });

  const t1 = fc1.pollTimer;
  const t2 = fc2.pollTimer;
  assert.notEqual(t1, t2);
  await fireTimer(t1);
  await fireTimer(t2);

  // Card 1 re-rendered keeping its scroll; Card 2 untouched on 304!
  assert.equal(fc1.els.body.children[0].textContent, "MD:# One v2\nupdated\n");
  assert.equal(env.bodyReplaces(fc1), rep1Before + 1);
  assert.deepEqual([fc1.els.body.scrollTop, fc1.els.body.scrollLeft], [240, 18]);

  assert.equal(fc2.els.body.children[0].textContent, "MD:# Two v1\n");
  assert.equal(env.bodyReplaces(fc2), rep2Before, "unchanged card 2 must NOT re-render on 304");
  assert.equal(fc2.els.body.scrollTop, 95);

  // Visibility hidden stops BOTH poll timers; visible polls BOTH immediately.
  assert.equal(timers.size, 2);
  document.visibilityState = "hidden";
  api.fileVisibilityChanged();
  assert.equal(timers.size, 0, "hidden page pauses all file card poll timers");

  remoteFiles.set("/file/box-b?/w/two.md", { text: "# Two v2\n", etag: '"f2"' });
  const fetchesBeforeVis = fetchLog.length;
  document.visibilityState = "visible";
  api.fileVisibilityChanged();
  await flush();
  assert.equal(fetchLog.length, fetchesBeforeVis + 2, "visible polls every open file card");
  assert.equal(fc2.els.body.children[0].textContent, "MD:# Two v2\n");
  assert.equal(timers.size, 2);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_an_image_shows_in_its_card(self) -> None:
        """Bug 10423: a link to an image opened a card that said "is not a text file"."""
        self.run_js(r"""
(async () => {
  const env = makeEnv();
  const { api, remoteFiles, fireTimer, fetchLog } = env;
  api.setSnap({ token: "tok1" });
  const png = "/w/my shots/a.png";
  remoteFiles.set("/file/box-a?" + png, { error: png + " is not a text file", status: 400 });
  remoteFiles.set("/raw/box-a?" + png, { bytes: 101368, etag: '"p1"' });

  const fc = await api.openMachineFile("box-a", png, null);
  const box = fc.els.body.children[0], img = box.children[0];
  assert.equal(img.tag, "img", "the card shows the image: " + box.textContent);
  const src = new URL("http://h/" + img.src);
  assert.equal(src.pathname, "/raw/box-a");
  assert.deepEqual([src.searchParams.get("path"), src.searchParams.get("token")], [png, "tok1"]);
  assert.equal(fc.els.info.textContent, "99.0 KB");
  Object.assign(img, { naturalWidth: 1200, naturalHeight: 800 });
  img.onload();
  assert.equal(fc.els.info.textContent, "1200 × 800 · 99.0 KB");
  assert.equal(fc.box.scrolledIntoView, 1, "the new card may be below the window: it comes into view");
  for (const b of ["edit", "mode", "editReason", "actions"]) assert.equal(fc.els[b].hidden, true, b);
  assert.equal(fc.els.files.hidden, false);

  // A click shows it at full size, another fits it again.
  assert.equal(box.classes.has("full"), false);
  box.click();
  assert.deepEqual([box.classes.has("full"), box.attrs["aria-pressed"]], [true, "true"]);

  // Unchanged: a conditional request and nothing else. Changed: the same element takes the new image.
  await fireTimer(fc.pollTimer);
  assert.deepEqual([fetchLog.at(-1).pathname, fetchLog.at(-1).inm], ["/raw/box-a", '"p1"']);
  assert.equal("http://h/" + img.src, src.href.replaceAll("%20", "+"));
  fc.els.body.scrollTop = 70;
  remoteFiles.set("/raw/box-a?" + png, { bytes: 2048, etag: '"p2"' });
  await fireTimer(fc.pollTimer);
  assert.equal(fc.els.body.children[0], box);
  assert.notEqual("http://h/" + img.src, src.href.replaceAll("%20", "+"));
  assert.deepEqual([box.classes.has("full"), fc.els.body.scrollTop, fc.els.info.textContent], [true, 70, "2.0 KB"]);

  // Gone, the image stays, and the header says so.
  remoteFiles.set("/raw/box-a?" + png, { error: "gone", status: 404 });
  await fireTimer(fc.pollTimer);
  assert.equal(fc.els.body.children[0], box);
  assert.match(fc.els.info.textContent, /removed on disk/);

  // A member's path uses the member's own route; the answer's absolute path is the card's.
  remoteFiles.set("/term/t/Ada/raw?shots/b.svg", { bytes: 10, etag: '"s"', resolvedPath: "/w/shots/b.svg" });
  const mine = await api.openFile({ topic: "t", name: "Ada", id: "term:t/ada" }, "shots/b.svg");
  assert.equal(mine.path, "/w/shots/b.svg");
  assert.match(mine.els.body.children[0].children[0].src, /^term\/t\/Ada\/raw\?/);
  mine.els.body.children[0].children[0].onerror();
  assert.match(mine.els.body.children[0].textContent, /not a valid image/);

  // A refusal is the card's error.
  remoteFiles.set("/raw/box-a?/etc/x.png", { error: "/etc/x.png is outside the allowed read roots on box-a", status: 403 });
  const no = await api.openMachineFile("box-a", "/etc/x.png", null);
  assert.equal(no.open, true);
  assert.match(no.els.body.children[0].textContent, /outside the allowed read roots/);
  assert.equal(no.box.scrolledIntoView, 1);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_a_relative_link_is_the_copy_its_own_message_means(self) -> None:
        self.run_js(r"""
(async () => {
  const env = makeEnv(), { api, remoteFiles, fetchLog } = env;
  api.setSnap({ token: "tok" });
  const ada = { topic: "t", name: "Ada", id: "term:t/ada" }, rel = "src/lib.lean", at = p => "/term/t/Ada/file?" + p;
  remoteFiles.set(at(rel + "@100.5"), { text: "one\n", resolvedPath: "/a/" + rel, etag: '"1"' });
  remoteFiles.set(at(rel + "@200"), { text: "two\n", resolvedPath: "/b/" + rel, etag: '"2"' });
  remoteFiles.set(at(rel + "@300"), { error: "cannot tell which copy of src/lib.lean is meant", status: 404 });
  const first = await api.openFile(ada, rel, null, { asOf: "100.5" });
  const second = await api.openFile(ada, rel, null, { asOf: "200" });
  assert.deepEqual([first.path, second.path, first.els.path.textContent, second.els.path.textContent], ["/a/" + rel, "/b/" + rel, "/a/" + rel, "/b/" + rel]);
  assert.equal(await api.openFile(ada, rel, null, { asOf: "100.5" }), first, "the same file has one card");
  assert.equal(api.fileCards.size, 2);
  // One that did not open says why, is one card however often it is asked, and asks the same after a reload.
  await api.openFile(ada, rel, null, { asOf: "300" });
  const failed = await api.openFile(ada, rel, null, { asOf: "300" });
  assert.equal(api.fileCards.size, 3);
  assert.match(failed.els.body.children[0].textContent, /^cannot tell which copy/);
  assert.deepEqual(api.fileLoadSavedCards().map(s => [s.path, s.asOf]), [["/a/" + rel, undefined], ["/b/" + rel, undefined], [rel, "300"]]);
  // An absolute path is itself, and a machine's file is asked for as before.
  remoteFiles.set(at("/a/x.lean"), { text: "x\n", etag: '"3"' });
  assert.equal((await api.openFile(ada, "/a/x.lean", null, { asOf: "100.5" })).path, "/a/x.lean");
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_md_relative_link_opens_own_card(self) -> None:
        self.run_js(r"""
(async () => {
  const env = makeEnv();
  const { api, remoteFiles, remoteDirs } = env;
  api.setSnap({ token: "tok1" });

  remoteFiles.set("/file/box-a?/w/doc.md", {
    text: "# Intro\n\nSee [sibling](sibling.md#L2) and [other](box-b:/r/other.md#L1) and [here](#intro).\n",
    etag: '"d1"',
  });
  remoteFiles.set("/file/box-a?/w/sibling.md", {
    text: "# Intro\n\nSibling line 2\n",
    etag: '"s1"',
  });
  remoteFiles.set("/file/box-b?/r/other.md", {
    text: "# Other\n\nRemote line\n",
    etag: '"o1"',
  });

  const fcDoc = await api.openMachineFile("box-a", "/w/doc.md", null);
  assert.equal(api.fileCards.size, 1);

  // Click relative link `sibling.md#L2` inside doc.md -> opens its OWN second card, keeping doc.md open!
  const links = fcDoc.els.body.all().filter(n => n.tag === "a");
  assert.equal(links.length, 3);
  api.mdClick({ target: { closest: () => links[0] }, preventDefault() {} }, fcDoc);
  await flush();

  assert.equal(api.fileCards.size, 2, "relative link must open a second card, keeping source card open");
  assert.ok(api.fileCards.has("file:host:box-a:/w/doc.md"));
  const fcSib = api.fileCards.get("file:host:box-a:/w/sibling.md");
  assert.ok(fcSib, "sibling card must exist");
  assert.equal(fcSib.opener, fcDoc.id, "opener tracks source card for adjacent layout placement");
  assert.equal(fcSib.at, 2);

  // Clicking sibling link again focuses existing sibling card (no 3rd card).
  const sibFocusBefore = fcSib.box.focused;
  api.mdClick({ target: { closest: () => links[0] }, preventDefault() {} }, fcDoc);
  await flush();
  assert.equal(api.fileCards.size, 2);
  assert.ok(fcSib.box.focused > sibFocusBefore);

  // Clicking cross-machine link opens a 3rd card on box-b.
  api.mdClick({ target: { closest: () => links[1] }, preventDefault() {} }, fcDoc);
  await flush();
  assert.equal(api.fileCards.size, 3);
  assert.ok(api.fileCards.has("file:host:box-b:/r/other.md"));

  // Same-document #intro anchor in sibling.md scrolls ONLY sibling's heading, not doc.md's!
  const docHeading = fcDoc.els.body.querySelectorAll("[id]").find(n => n.id === "md-intro");
  const sibHeading = fcSib.els.body.querySelectorAll("[id]").find(n => n.id === "md-intro");
  assert.ok(docHeading && sibHeading);
  const docScrollBefore = docHeading.scrolledIntoView;
  const sibScrollBefore = sibHeading.scrolledIntoView;
  api.mdAnchor(fcSib, "intro");
  assert.equal(docHeading.scrolledIntoView, docScrollBefore, "must not scroll heading in another card");
  assert.equal(sibHeading.scrolledIntoView, sibScrollBefore + 1, "must scroll heading inside target card");

})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_machine_link_card_files_button_and_mode_glyph(self) -> None:
        self.run_js(r"""
(async () => {
  const env = makeEnv(), { api, remoteFiles, remoteDirs, fetchLog } = env;
  api.setSnap({ token: "tok1" });
  remoteFiles.set("/file/box-a?/r/w/doc.md", { text: "# Doc\n", etag: '"d1"' });
  remoteFiles.set("/file/box-a?/r/w/a.txt", { text: "a\n", etag: '"a1"' });
  remoteDirs.set("list/box-a?/r/w", { path: "/r/w", root: "/r/w", entries: [{ name: "sub", dir: true }, { name: "a.txt", dir: false, size: 2 }] });
  remoteDirs.set("list/box-a?/r/w/sub", { path: "/r/w/sub", root: "/r/w", entries: [] });

  const fc = await api.openMachineFile("box-a", "/r/w/doc.md", null);
  // Source/rendered is a glyph whose name is the view a click opens.
  const label = b => b.getAttribute("aria-label");
  const glyphOnly = b => b.all().some(n => n.classes.has("tbtn-ico")) && !b.textContent.trim();
  assert.deepEqual([fc.els.mode.hidden, label(fc.els.mode), glyphOnly(fc.els.mode)], [false, "Source", true]);
  assert.match(fc.els.mode.title || fc.els.mode.getAttribute("title"), /^Source/);
  fc.els.mode.click();
  await flush();
  assert.deepEqual([fc.mode, label(fc.els.mode), glyphOnly(fc.els.mode)], ["source", "Rendered", true]);

  // Files lists the file's directory on that host, in the explorer, for this card: no card is added.
  assert.deepEqual([fc.els.files.hidden, label(fc.els.files), glyphOnly(fc.els.files)], [false, "Files", true]);
  fc.els.files.click();
  await flush();
  const x = api.fileExplorer;
  assert.deepEqual([x.open, x.path, x.anchor === fc.els.files, x.owner, api.fileCards.size], [true, "/r/w", true, fc.id, 1]);
  assert.deepEqual(fetchLog.at(-1), { route: "list/box-a", path: "/r/w", kind: "list" });

  // At the read root there is no way up: no "..", and no part of the path above it is a button.
  const entry = name => x.rows.find(r => r.name === name)?.node;
  const links = () => x.els.crumbs.all().filter(n => n.tag === "button" && n !== x.els.moreBtn && !n.classes.has("src")).map(n => n.textContent);
  assert.equal(entry(".."), undefined);
  assert.deepEqual(links(), []);
  api.explorerKeydown({ key: "ArrowUp", altKey: true, target: x.els.filter, preventDefault() {} });
  await flush();
  assert.equal(x.path, "/r/w", "Alt+Up does not leave the read root");
  entry("sub").click();
  await flush();
  assert.equal(x.path, "/r/w/sub");
  assert.deepEqual(links(), ["w"]);
  entry("..").click();
  await flush();
  assert.equal(x.path, "/r/w");

  // A file from the same host replaces what the card shows: the same card, no second one.
  entry("a.txt").click();
  await flush();
  const opened = api.fileCards.get("file:host:box-a:/r/w/a.txt");
  assert.deepEqual([opened === fc, opened?.text, api.fileCards.size, x.open], [true, "a\n", 1, false]);

  // Nothing of the explorer is saved, and nothing of the file the card showed before.
  assert.deepEqual(api.fileLoadSavedCards().map(c => c.key).sort(), ["file:host:box-a:/r/w/a.txt"]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_reload_survival_via_localstorage_and_hash(self) -> None:
        self.run_js(r"""
(async () => {
  // Session 1: open two files (one md switched to source, one offline/later offline) and close a 3rd.
  const env1 = makeEnv();
  env1.api.setSnap({ token: "tok1" });
  env1.remoteFiles.set("/file/box-a?/w/readme.md", { text: "# Readme\nline 2\n", etag: '"r1"' });
  env1.remoteFiles.set("/file/box-b?/w/build.log", { text: "ok\n", etag: '"b1"' });
  env1.remoteFiles.set("/file/box-a?/w/temp.txt", { text: "tmp\n", etag: '"t1"' });

  const fc1 = await env1.api.openMachineFile("box-a", "/w/readme.md", 2);
  const fc2 = await env1.api.openMachineFile("box-b", "/w/build.log", null);
  const fc3 = await env1.api.openMachineFile("box-a", "/w/temp.txt", null);

  // Switch fc1 to source mode and close fc3.
  fc1.els.mode.click();
  await flush();
  assert.equal(fc1.mode, "source");
  fc3.els.close.click();

  const savedRaw = env1.stored["dasteam-file-cards"];
  assert.ok(savedRaw, "open file cards must persist to localStorage['dasteam-file-cards']");
  const saved = JSON.parse(savedRaw);
  assert.equal(saved.length, 2);
  assert.deepEqual(saved.map(x => [x.key, x.mode, x.at]), [
    ["file:host:box-a:/w/readme.md", "source", 2],
    ["file:host:box-b:/w/build.log", "source", null],
  ]);

  // Session 2 (simulated page reload): same localStorage, plus a #file= hash for a 3rd file, and box-b is now offline!
  const env2 = makeEnv({ "dasteam-file-cards": savedRaw });
  env2.remoteFiles.set("/file/box-a?/w/readme.md", { text: "# Readme\nline 2\n", etag: '"r1"' });
  env2.remoteFiles.set("/file/box-c?/w/extra.txt", { text: "from hash\n", etag: '"c1"' });
  // box-b intentionally omitted from remoteFiles -> 503 offline!
  env2.location.hash = "#file=box-c:/w/extra.txt#L1";

  // Before snap.token arrives: neither restore nor hash opens or fetches.
  env2.api.fileRestoreCards();
  env2.api.checkFileHash(false);
  assert.equal(env2.fetchLog.length, 0, "must defer restore & hash until snap.token arrives");
  assert.equal(env2.api.fileCards.size, 0);

  // Once snap.token arrives: restore saved cards AND open hash target.
  env2.api.setSnap({ token: "tok2" });
  const ps = env2.api.fileRestoreCards();
  env2.api.checkFileHash(false);
  await Promise.all(ps);
  await flush();

  assert.equal(env2.api.fileCards.size, 3, "restored 2 saved cards + 1 hash card");
  const r1 = env2.api.fileCards.get("file:host:box-a:/w/readme.md");
  const r2 = env2.api.fileCards.get("file:host:box-b:/w/build.log");
  const r3 = env2.api.fileCards.get("file:host:box-c:/w/extra.txt");
  assert.ok(r1 && r2 && r3);
  assert.equal(r1.mode, "source", "restored mode preserved");
  assert.equal(r1.at, 2, "restored line preserved");
  assert.equal(r2.open, true, "offline restored card stays open with error so user sees why and can close it");
  assert.match(r2.els.body.children[0].textContent, /offline/i);
  assert.equal(r3.els.path.textContent, "box-c:/w/extra.txt");
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_close_clears_matching_file_hash_and_stays_closed_on_reload(self) -> None:
        self.run_js(r"""
(async () => {
  // 1. Open via openMachineFile (sets #file=...), close it, simulate reload -> stays closed.
  const env1 = makeEnv();
  env1.location.pathname = "/top";
  env1.location.search = "?team=dasteam";
  env1.api.setSnap({ token: "tok1" });
  env1.remoteFiles.set("/file/box-a?/w/report.md", { text: "# Report\nline 2\n", etag: '"r1"' });

  const fc = await env1.api.openMachineFile("box-a", "/w/report.md", 2);
  assert.equal(env1.location.hash, "#file=box-a:/w/report.md#L2");
  assert.equal(env1.replaceStateCalls.length, 0);

  // Declining unsaved-edit confirm keeps card open AND preserves #file= hash.
  env1.remoteFiles.set("/file/box-a?/w/report.md", { text: "# Report\nline 2\n", etag: '"r1"', version: "v1" });
  fc.res.version = "v1";
  env1.api.fileStartEdit(fc);
  fc.edit.editor.value = "unsaved\n";
  env1.setConfirmReply(false);
  assert.equal(env1.api.fileCardClose(fc), false);
  assert.equal(env1.location.hash, "#file=box-a:/w/report.md#L2", "cancelled close must preserve hash");
  assert.equal(env1.replaceStateCalls.length, 0);

  // Confirming close drops matching #file= hash via history.replaceState (no pushState), keeping pathname+search.
  env1.setConfirmReply(true);
  assert.equal(env1.api.fileCardClose(fc), true);
  assert.equal(env1.api.fileCards.size, 0);
  assert.equal(env1.location.hash, "", "closing card must clear matching #file= hash");
  assert.equal(env1.location.pathname, "/top");
  assert.equal(env1.location.search, "?team=dasteam");
  assert.equal(env1.replaceStateCalls.length, 1);
  assert.equal(env1.replaceStateCalls[0].url, "/top?team=dasteam");
  assert.equal(env1.pushStateCalls.length, 0);

  // Simulate page reload with same localStorage and post-close location.hash -> stays closed!
  const reload1 = makeEnv({ "dasteam-file-cards": env1.stored["dasteam-file-cards"] });
  reload1.location.pathname = env1.location.pathname;
  reload1.location.search = env1.location.search;
  reload1.location.hash = env1.location.hash;
  reload1.remoteFiles.set("/file/box-a?/w/report.md", { text: "# Report\nline 2\n", etag: '"r1"' });
  reload1.api.setSnap({ token: "tok2" });
  await Promise.all(reload1.api.fileRestoreCards());
  reload1.api.checkFileHash(false);
  await flush();
  assert.equal(reload1.api.fileCards.size, 0, "closed card must NOT reopen on page reload");

  // Re-navigating back to the same #file= hash after closing still opens the card (lastHash cleared).
  env1.location.hash = "#file=box-a:/w/report.md#L2";
  env1.api.checkFileHash(true);
  await flush();
  assert.equal(env1.api.fileCards.size, 1, "re-opening the same hash after close must work");

  // 2. Two open cards (A, B): close A while location.hash names B -> B's hash is preserved; reload restores B only.
  const env2 = makeEnv();
  env2.api.setSnap({ token: "tok1" });
  env2.remoteFiles.set("/file/box-a?/w/a.md", { text: "# A\n", etag: '"a1"' });
  env2.remoteFiles.set("/file/box-b?/w/b.md", { text: "# B\n", etag: '"b1"' });

  const fcA = await env2.api.openMachineFile("box-a", "/w/a.md", null);
  const fcB = await env2.api.openMachineFile("box-b", "/w/b.md", 1);
  assert.equal(env2.location.hash, "#file=box-b:/w/b.md#L1");

  fcA.els.close.click();
  assert.equal(env2.location.hash, "#file=box-b:/w/b.md#L1", "closing A must NOT clear B's hash");
  assert.equal(env2.replaceStateCalls.length, 0);

  const reload2 = makeEnv({ "dasteam-file-cards": env2.stored["dasteam-file-cards"] });
  reload2.location.hash = env2.location.hash;
  reload2.remoteFiles.set("/file/box-a?/w/a.md", { text: "# A\n", etag: '"a1"' });
  reload2.remoteFiles.set("/file/box-b?/w/b.md", { text: "# B\n", etag: '"b1"' });
  reload2.api.setSnap({ token: "tok2" });
  await Promise.all(reload2.api.fileRestoreCards());
  reload2.api.checkFileHash(false);
  await flush();
  assert.equal(reload2.api.fileCards.size, 1, "open card B must restore while closed card A stays closed");
  assert.equal(reload2.api.fileCards.has("file:host:box-b:/w/b.md"), true);
  assert.equal(reload2.api.fileCards.has("file:host:box-a:/w/a.md"), false);

  // 3. Non-#file= hash is untouched when closing a file card.
  const env3 = makeEnv();
  env3.api.setSnap({ token: "tok1" });
  env3.remoteFiles.set("/file/box-a?/w/note.txt", { text: "hi\n", etag: '"n1"' });
  const fcN = await env3.api.openMachineFile("box-a", "/w/note.txt", null);
  env3.location.hash = "#section";
  fcN.els.close.click();
  assert.equal(env3.location.hash, "#section", "non-#file= hash must be preserved on close");
  assert.equal(env3.replaceStateCalls.length, 0);

  // 4. Canonical-path rekey: hash names symlink/non-canonical path, server resolves to canonical path -> close still clears hash.
  const env4 = makeEnv();
  env4.location.pathname = "/dash";
  env4.location.hash = "#file=m:/link/doc.md#L4";
  env4.remoteFiles.set("/file/m?/link/doc.md", { text: "# Real\n", resolvedPath: "/real/doc.md", etag: '"d1"' });
  env4.remoteFiles.set("/file/m?/real/doc.md", { text: "# Real\n", resolvedPath: "/real/doc.md", etag: '"d1"' });
  env4.api.setSnap({ token: "tok1" });
  env4.api.checkFileHash(false);
  await flush();

  const fcRekeyed = env4.api.fileCards.get("file:host:m:/real/doc.md");
  assert.ok(fcRekeyed, "card must be rekeyed to canonical path");
  assert.equal(env4.location.hash, "#file=m:/link/doc.md#L4");
  fcRekeyed.els.close.click();
  assert.equal(env4.location.hash, "", "closing rekeyed card must clear original #file= hash");
  assert.equal(env4.replaceStateCalls.length, 1);
  assert.equal(env4.replaceStateCalls[0].url, "/dash");

  const reload4 = makeEnv({ "dasteam-file-cards": env4.stored["dasteam-file-cards"] });
  reload4.location.hash = env4.location.hash;
  reload4.remoteFiles.set("/file/m?/link/doc.md", { text: "# Real\n", resolvedPath: "/real/doc.md", etag: '"d1"' });
  reload4.remoteFiles.set("/file/m?/real/doc.md", { text: "# Real\n", resolvedPath: "/real/doc.md", etag: '"d1"' });
  reload4.api.setSnap({ token: "tok2" });
  await Promise.all(reload4.api.fileRestoreCards());
  reload4.api.checkFileHash(false);
  await flush();
  assert.equal(reload4.api.fileCards.size, 0, "closed rekeyed card must stay closed on reload");

  // 4b. Duplicate-after-fetch merge: /real/doc.md already open, then /link/doc.md opens & merges into it ->
  // hash stays while card is open, then clears when the canonical card closes!
  const env4b = makeEnv();
  env4b.remoteFiles.set("/file/m?/real/doc.md", { text: "# Real\n", resolvedPath: "/real/doc.md", etag: '"d1"' });
  env4b.remoteFiles.set("/file/m?/link/doc.md", { text: "# Real\n", resolvedPath: "/real/doc.md", etag: '"d1"' });
  env4b.api.setSnap({ token: "tok1" });
  const fcReal = await env4b.api.openMachineFile("m", "/real/doc.md", null);
  const merged = await env4b.api.openMachineFile("m", "/link/doc.md", 2);
  assert.equal(merged, fcReal);
  assert.equal(env4b.location.hash, "#file=m:/link/doc.md#L2", "dedup merge must keep hash while card stays open");
  assert.equal(env4b.replaceStateCalls.length, 0);
  fcReal.els.close.click();
  assert.equal(env4b.location.hash, "", "closing merged canonical card must clear alias #file= hash");
  assert.equal(env4b.replaceStateCalls.length, 1);

  // 5. Esc close (fileCloseFocused, wired to document keydown Escape) clears matching #file= hash & reload stays closed.
  assert.match(page, /if\s*\(e\.key === "Escape"\)[\s\S]*?else if\s*\(fileCloseFocused\(\)\)/,
               "Escape keydown handler must delegate to fileCloseFocused()");
  const env5 = makeEnv();
  env5.remoteFiles.set("/file/box-a?/w/esc.md", { text: "# Esc\n", etag: '"e1"' });
  env5.api.setSnap({ token: "tok1" });
  const fcEsc = await env5.api.openMachineFile("box-a", "/w/esc.md", null);
  assert.equal(env5.location.hash, "#file=box-a:/w/esc.md");
  fcEsc.box.focus();
  assert.equal(env5.api.fileCloseFocused(), true);
  assert.equal(env5.api.fileCards.size, 0);
  assert.equal(env5.location.hash, "", "Esc close must clear matching #file= hash");
  assert.equal(env5.replaceStateCalls.length, 1);

  const reload5 = makeEnv({ "dasteam-file-cards": env5.stored["dasteam-file-cards"] });
  reload5.location.hash = env5.location.hash;
  reload5.remoteFiles.set("/file/box-a?/w/esc.md", { text: "# Esc\n", etag: '"e1"' });
  reload5.api.setSnap({ token: "tok2" });
  await Promise.all(reload5.api.fileRestoreCards());
  reload5.api.checkFileHash(false);
  await flush();
  assert.equal(reload5.api.fileCards.size, 0, "Esc-closed card must stay closed on reload");
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_layout_placement_sizing_and_column_cleanup_for_multiple_file_cards(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));

eval(["CARD_MIN", "cardMin", "cardFills", "cardOwn", "LAYOUT_COL_W", "LAYOUT_DEFAULT", "LAYOUT_PLACED", "termId", "layoutCopy", "layoutColMin", "layoutColWidth", "layoutKey", "termTeam"]
       .map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n") + "\n"
     + ["layoutTidy", "layoutFind", "layoutIds", "layoutDefault", "layoutHide", "layoutShow", "layoutOnPage", "layoutPage",
        "layoutReconcile", "layoutLeave", "layoutMove", "layoutInsertColumn", "layoutAddColumn", "layoutSizeColumn", "layoutSizeCard",
        "layoutOpen", "layoutForget", "layoutReset", "layoutLoad", "layoutPhone", "layoutRename"].map(fn).join("\n")
     + "\nglobalThis.L = { cardMin, cardFills, cardOwn, layoutColWidth, layoutReconcile, layoutLeave, layoutMove, layoutAddColumn, layoutSizeCard, layoutOpen, layoutLoad, layoutRename };");

const BASE = ["team", "queue", "prs", "messages", "tasks", "alerts"];
const f1 = "file:host:box-a:/w/a.md";
const f2 = "file:host:box-b:/w/b.md";
const f3 = "file:term:t/ada:/w/c.txt";
const ada = "term:t/ada";
const cols = rec => rec.cols.map(c => c.cards.map(x => x.id));
const ids = rec => rec.cols.map(c => c.id);
const flat = () => 0;
// An arrangement in two columns that share the page's width: what the tests below change.
const twoColumns = (shown, width) => {
  const cols = [["team", "queue", "machines", "prs"], ["messages", "tasks", "alerts"]].map(ids => ids.filter(id => shown.includes(id))).filter(ids => ids.length);
  const room = width - 32 - (cols.length - 1) * 14, n = cols.length;
  return { v: 2, next: n, places: {}, open: [], cols: cols.map((ids, i) => ({ id: i, w: Math.max(340, Math.floor(room / n) + (i < room % n ? 1 : 0)), cards: ids.map(id => ({ id, h: null })) })) };
};

// 1. Dynamic file: keys share min size [480, 240], cardFills=true, cardOwn=true.
assert.deepEqual(L.cardMin(f1), [480, 240]);
assert.equal(L.cardFills(f1), true);
assert.equal(L.cardOwn(f1), true);

// 2. Multiple file cards opened from a terminal card stack below it in open order.
let rec = L.layoutReconcile(L.layoutOpen(twoColumns(BASE, 1600), ada, true), [...BASE, ada], flat);
rec = L.layoutReconcile(rec, [...BASE, ada, f1], flat, { [f1]: ada });
assert.deepEqual(cols(rec)[0], ["team", ada, f1, "queue", "prs"]);
rec = L.layoutReconcile(rec, [...BASE, ada, f1, f3], flat, { [f1]: ada, [f3]: ada });
assert.deepEqual(cols(rec)[0], ["team", ada, f1, f3, "queue", "prs"]);

// 3. A file card with no opener goes to the end of the shortest column.
const height = id => ({ 0: 900, 1: 200 })[id] ?? 0;
rec = L.layoutReconcile(rec, [...BASE, ada, f1, f3, f2], height, { [f1]: ada, [f3]: ada });
assert.deepEqual(cols(rec)[1], ["messages", "tasks", "alerts", f2]);

// 4. Saved & reloaded via layoutLoad preserves file:... cards and their sized heights.
rec = L.layoutSizeCard(rec, f2, 420);
const reloaded = L.layoutLoad(JSON.stringify(rec));
assert.deepEqual(reloaded, rec);

// 5. Moving a file card to its own column and closing it removes the empty column immediately while keeping other file cards.
rec = L.layoutMove(L.layoutAddColumn(rec), f2, 2, 0);
assert.deepEqual(ids(rec), [0, 1, 2]);
assert.equal(L.layoutColWidth(rec.cols[2]), 480, "column holding a file card takes min-width 480");
rec = L.layoutReconcile(L.layoutLeave(rec, f2), [...BASE, ada, f1, f3], flat);
assert.deepEqual(ids(rec), [0, 1], "empty column removed when last file card closes");
assert.deepEqual(rec.places[f2], { col: 2, at: 0, h: 420 });
assert.deepEqual(cols(rec)[0], ["team", ada, f1, f3, "queue", "prs"], "other file cards remain untouched");
"""
        res = subprocess.run(["node", "-e", script, str(PAGE)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr or res.stdout)


EXPLORER_SETUP = r"""
const setup = () => {
  const env = makeEnv(), { api, remoteFiles, remoteDirs, document } = env;
  api.setSnap({ token: "tok1" });
  const ada = { topic: "t", name: "Ada", id: "term:t/ada" };
  remoteDirs.set("term/t/Ada/list?", { path: "/w", entries: [
    { name: "sub", dir: true }, { name: ".git", dir: true }, { name: "a.txt", dir: false, size: 10 },
    { name: "Notes.md", dir: false, size: 2048 }, { name: "b.txt", dir: false, size: 20 }] });
  remoteDirs.set("term/t/Ada/list?/w", remoteDirs.get("term/t/Ada/list?"));
  remoteDirs.set("term/t/Ada/list?/w/sub", { path: "/w/sub", entries: [{ name: "c.txt", dir: false, size: 3 }] });
  remoteDirs.set("term/t/Ada/list?/", { path: "/", entries: [{ name: "w", dir: true }] });
  for (const f of ["/w/a.txt", "/w/b.txt", "/w/Notes.md", "/w/sub/c.txt"]) remoteFiles.set("/term/t/Ada/file?" + f, { text: f + "\n", etag: '"1"' });
  const btn = document.createElement("button");
  btn.rect = { left: 300, right: 330, top: 100, bottom: 122 };
  const x = api.fileExplorer;
  const names = () => x.rows.map(r => r.name);
  const row = name => x.rows.find(r => r.name === name).node;
  const key = (k, more = {}) => api.explorerKeydown({ key: k, target: x.els.filter, preventDefault() {}, stopPropagation() {}, ...more });
  const type = text => { x.els.filter.value = text; x.els.filter.dispatch("input"); };
  return { env, api, remoteFiles, remoteDirs, document, ada, btn, x, names, row, key, type };
};
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestExplorerOverlay(unittest.TestCase):
    """The file explorer is one overlay at the point it was opened, not a layout card."""

    def run_js(self, script: str) -> None:
        res = subprocess.run(["node", "-e", HARNESS + EXPLORER_SETUP + script, str(PAGE)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr or res.stdout)

    def test_no_explorer_card_is_left_in_the_page(self) -> None:
        html = PAGE.read_text(encoding="utf-8")
        for gone in ("renderDir", "fileGoBack", "fileback", "file:dir:", "fc.kind"):
            self.assertNotIn(gone, html)
        self.assertIn('<div id="fexp" role="dialog" aria-label="Files"></div>', html)
        # Above the cards and their headers, below the dialogs; no open animation with reduced motion.
        css = html[html.index("<style>"):html.index("</style>")]
        z = lambda sel: int(re.search(re.escape(sel) + r" \{[^}]*z-index: (\d+)", css).group(1))
        self.assertGreater(z("#fexp"), z("  .fcard.ffocus"))
        self.assertLess(z("#fexp"), z("#dsheet"))
        self.assertIn("@media (prefers-reduced-motion: reduce) { #fexp.on { animation: none; } }", css)
        self.assertIn(".fent { display: grid;", css)
        self.assertRegex(css, r"\.fent \{[^}]*height: 28px")

    def test_opens_anchored_to_its_opener_and_is_no_card(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, names } = setup();
  const updates = env.layoutUpdates;
  await api.openDir(ada, "", { anchor: btn });
  assert.equal(x.open, true);
  assert.equal(api.fileCards.size, 0, "the explorer is no file card");
  assert.equal(env.layoutUpdates, updates, "and takes no place in the layout");
  assert.equal(env.stored["dasteam-file-cards"], undefined, "and nothing of it is saved");
  // Its top left at the opener's bottom left, 4 px below.
  assert.deepEqual([x.box.style.left, x.box.style.top, x.box.style.width], ["300px", "126px", "380px"]);
  assert.equal(x.box.classes.has("on"), true);
  assert.equal(btn.getAttribute("aria-expanded"), "true");
  assert.equal(env.document.activeElement, x.els.filter, "the filter has the focus");
  assert.equal(x.els.filter.getAttribute("placeholder"), "Filter");
  // `..`, then directories, then files; a file with its size.
  assert.deepEqual(names(), ["..", "sub", ".git", "a.txt", "Notes.md", "b.txt"]);
  const meta = x.rows.map(r => r.node.children[2].textContent);
  assert.deepEqual(meta, ["", "", "", "10 B", "2.0 KB", "20 B"]);
  // A second one replaces it: there is one explorer.
  const other = env.document.createElement("button");
  other.rect = { left: 40, right: 60, top: 300, bottom: 320 };
  await api.openDir(ada, "/w/sub", { anchor: other });
  assert.deepEqual([x.anchor === other, x.path, btn.getAttribute("aria-expanded"), x.box.style.left, x.box.style.top], [true, "/w/sub", "false", "40px", "324px"]);
  // Its opener closes it again.
  await api.openDir(ada, "", { anchor: other });
  assert.equal(x.open, false);
  // It opens again where it was last, for that member.
  await api.openDir(ada, "", { anchor: btn });
  assert.equal(x.path, "/w/sub");
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_placement_flips_shifts_and_becomes_a_sheet(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x } = setup();
  const place = api.explorerPlace;
  // Below, at the opener's left edge.
  assert.deepEqual(place({ left: 300, right: 330, top: 100, bottom: 122 }, 1280, 800),
    { sheet: false, left: 300, width: 380, flip: false, top: 126, bottom: null, maxHeight: 560 });
  // At the page's lower edge it goes above the opener.
  const low = place({ left: 300, right: 330, top: 740, bottom: 762 }, 1280, 800);
  assert.deepEqual([low.flip, low.top, low.bottom, low.maxHeight], [true, null, 64, 560]);
  // At the right edge it is shifted left, inside the viewport.
  assert.equal(place({ left: 1200, right: 1230, top: 100, bottom: 122 }, 1280, 800).left, 1280 - 380 - 8);
  // Never wider than the viewport less 16 px.
  assert.deepEqual([place({ left: 10, right: 30, top: 10, bottom: 30 }, 520, 800).width, place({ left: 10, right: 30, top: 10, bottom: 30 }, 520, 800).left], [380, 10]);
  assert.equal(place({ left: 300, right: 330, top: 10, bottom: 30 }, 530, 800).left, 530 - 380 - 8);
  // A short viewport: the side with more room, and no taller than that room.
  const tight = place({ left: 10, right: 30, top: 150, bottom: 170 }, 800, 400);
  assert.deepEqual([tight.flip, tight.maxHeight], [false, 400 - 8 - 174]);
  // A narrow page: a sheet.
  assert.deepEqual(place({ left: 10, right: 30, top: 10, bottom: 30 }, 519, 800), { sheet: true });

  env.window.innerWidth = 400;
  await api.openDir(ada, "", { anchor: btn });
  assert.deepEqual([x.box.classes.has("sheet"), x.box.style.left, x.box.style.top], [true, "", ""]);
  // A resize that moves the opener moves it too.
  env.window.innerWidth = 1280;
  btn.rect = { left: 500, right: 530, top: 740, bottom: 762 };
  api.explorerPosition();
  assert.deepEqual([x.box.classes.has("sheet"), x.box.style.left, x.box.style.top, x.box.style.bottom], [false, "500px", "", "64px"]);
  // An opener that is gone closes it.
  btn.isConnected = false;
  api.explorerPosition();
  assert.equal(x.open, false);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_directory_navigates_in_place_and_file_opens_a_card(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, names, row } = setup();
  await api.openDir(ada, "", { anchor: btn });
  const place = [x.box.style.left, x.box.style.top];
  // A directory: the same overlay, at the same place, no card.
  row("sub").click();
  assert.equal(x.els.list.children[0].textContent, "loading…");
  await flush();
  assert.deepEqual([x.open, x.path, names(), api.fileCards.size], [true, "/w/sub", ["..", "c.txt"], 0]);
  assert.equal(env.document.activeElement, x.els.filter, "the filter has the focus again");
  assert.deepEqual([x.box.style.left, x.box.style.top], place);
  // The breadcrumb's parts go there.
  const crumb = text => x.els.crumbs.all().find(n => n.tag === "button" && n.textContent === text);
  assert.deepEqual(x.els.crumbs.all().filter(n => n.tag === "button" && n !== x.els.moreBtn).map(n => n.textContent), ["/", "w"]);
  assert.equal(x.els.crumbs.all().find(n => n.classes.has("here")).textContent, "sub");
  assert.equal(x.els.more.hidden, true, "nothing is left out of a path that fits");
  crumb("w").click();
  await flush();
  assert.equal(x.path, "/w");
  // A file: one new file card, beside the card that opened the explorer, and the overlay closes.
  row("a.txt").click();
  await flush();
  assert.deepEqual([...api.fileCards.keys()], ["file:term:t/Ada:/w/a.txt"]);
  assert.equal(api.fileCards.get("file:term:t/Ada:/w/a.txt").opener, "term:t/ada");
  assert.deepEqual([x.open, x.box.classes.has("on"), x.box.children.length, btn.getAttribute("aria-expanded")], [false, false, 0, "false"]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_cmd_click_and_middle_click_keep_it_open(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, row } = setup();
  await api.openDir(ada, "", { anchor: btn });
  row("a.txt").dispatch("click", { metaKey: true });
  await flush();
  assert.deepEqual([x.open, api.fileCards.size], [true, 1]);
  row("b.txt").dispatch("click", { ctrlKey: true });
  await flush();
  assert.deepEqual([x.open, api.fileCards.size], [true, 2]);
  row("Notes.md").dispatch("auxclick", { button: 1 });
  await flush();
  assert.deepEqual([x.open, api.fileCards.size, env.document.activeElement === x.els.filter], [true, 3, true]);
  // Another button's auxclick opens nothing.
  row("a.txt").dispatch("auxclick", { button: 2 });
  await flush();
  assert.deepEqual([x.open, api.fileCards.size], [true, 3]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_keys_esc_returns_focus_to_the_opener(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, names, key } = setup();
  await api.openDir(ada, "/w/sub", { anchor: btn });
  // Backspace in the empty filter, and Alt+Up, go to the directory above.
  key("Backspace");
  await flush();
  assert.equal(x.path, "/w");
  key("ArrowUp", { altKey: true });
  await flush();
  assert.equal(x.path, "/");
  key("ArrowUp", { altKey: true });
  await flush();
  assert.equal(x.path, "/", "there is nothing above the root");
  // Down and Up move, Enter opens.
  assert.deepEqual(names(), ["w"]);
  key("ArrowDown");
  assert.deepEqual([x.sel, x.rows[0].node.classes.has("sel")], [0, true]);
  key("Enter");
  await flush();
  assert.equal(x.path, "/w");
  key("ArrowUp");
  assert.equal(x.rows[x.sel].name, "b.txt", "Up from nothing is the last row");
  key("ArrowUp"); key("ArrowUp"); key("ArrowDown");
  assert.equal(x.rows[x.sel].name, "Notes.md");
  // Esc closes it and the opener has the focus again.
  const focused = btn.focused;
  let stopped = 0;
  key("Escape", { stopPropagation() { stopped++; } });
  assert.deepEqual([x.open, btn.focused, env.document.activeElement === btn, stopped], [false, focused + 1, true, 1]);
  // A press outside closes it without moving the focus; one inside or on the opener does not.
  await api.openDir(ada, "", { anchor: btn });
  api.explorerPointer({ target: x.els.list, clientX: 1, clientY: 2 });
  api.explorerPointer({ target: btn, clientX: 1, clientY: 2 });
  assert.equal(x.open, true);
  const before = btn.focused;
  api.explorerPointer({ target: env.document.createElement("div"), clientX: 5, clientY: 6 });
  assert.deepEqual([x.open, btn.focused, x.pointer], [false, before, { x: 5, y: 6 }]);
  // The × closes it.
  await api.openDir(ada, "", { anchor: btn });
  x.els.close.click();
  assert.equal(x.open, false);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_filter_narrows_and_enter_opens_the_first_match(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, names, key, type } = setup();
  await api.openDir(ada, "", { anchor: btn });
  type("TXT");
  assert.deepEqual(names(), ["a.txt", "b.txt"], "by substring, case ignored, and without ..");
  type("note");
  assert.deepEqual(names(), ["Notes.md"]);
  type("zzz");
  assert.deepEqual([names(), x.els.list.children[0].textContent], [[], "no match"]);
  type("");
  assert.deepEqual(names(), ["..", "sub", ".git", "a.txt", "Notes.md", "b.txt"], "clearing shows all");
  key("Enter");
  await flush();
  assert.deepEqual([x.open, x.path, api.fileCards.size], [true, "/w", 0], "Enter on an empty filter with no row chosen opens nothing");
  // Enter opens the first match: a directory in place, with the filter cleared.
  type("su");
  key("Enter");
  await flush();
  assert.deepEqual([x.path, x.els.filter.value, names()], ["/w/sub", "", ["..", "c.txt"]]);
  // A file: its card, and the overlay closes.
  type("c.");
  key("Enter");
  await flush();
  assert.deepEqual([x.open, [...api.fileCards.keys()]], [false, ["file:term:t/Ada:/w/sub/c.txt"]]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_error_from_the_list_route_shows_in_the_overlay(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, names } = setup();
  await api.openDir(ada, "", { anchor: btn });
  // A directory that the bridge refuses: the reason in the list, in the page's bad-note style.
  await api.openDir(ada, "/w/secret", { nav: true });
  const note = x.els.list.all().find(n => n.classes.has("bad"));
  assert.deepEqual([x.open, note.textContent, note.classes.has("tnote"), note.getAttribute("role")], [true, "no such dir", true, "alert"]);
  // The breadcrumb still works, and so does `..`, to go up.
  assert.equal(x.els.crumbs.all().find(n => n.classes.has("here")).textContent, "secret");
  assert.deepEqual(names(), [".."]);
  x.els.crumbs.all().find(n => n.tag === "button" && n.textContent === "w").click();
  await flush();
  assert.deepEqual([x.path, x.error, names().length], ["/w", "", 6]);
  // An answer for a directory left meanwhile is dropped.
  let late;
  env.remoteDirs.set("term/t/Ada/list?/w/slow", { path: "/w/slow", entries: [] });
  const slow = api.openDir(ada, "/w/slow", { nav: true });
  await api.openDir(ada, "/w/sub", { nav: true });
  await slow;
  assert.equal(x.path, "/w/sub");
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_saved_explorer_cards_are_dropped_on_load(self) -> None:
        self.run_js(r"""
(async () => {
  const saved = [
    { key: "file:dir:t/Ada", source: { topic: "t", name: "Ada" }, kind: "dir", path: "/w", at: null, mode: "source" },
    { key: "file:dir:host:box-a", source: { machine: "box-a" }, kind: "dir", path: "/r/w", at: null, mode: "source" },
    { key: "file:term:t/Ada:/w/a.txt", source: { topic: "t", name: "Ada" }, kind: "file", path: "/w/a.txt", at: 2, mode: "source" },
  ];
  const env = makeEnv({ "dasteam-file-cards": JSON.stringify(saved) }), { api } = env;
  api.setSnap({ token: "tok1" });
  env.remoteFiles.set("/term/t/Ada/file?/w/a.txt", { text: "one\ntwo\n", etag: '"1"' });
  assert.deepEqual(api.fileLoadSavedCards().map(c => c.key), ["file:term:t/Ada:/w/a.txt"]);
  await Promise.all(api.fileRestoreCards());
  await flush();
  // The file card is back; no explorer card, no empty card, no explorer, and no list request.
  assert.deepEqual([...api.fileCards.keys()], ["file:term:t/Ada:/w/a.txt"]);
  assert.equal(api.fileExplorer.open, false);
  assert.equal(env.fetchLog.some(f => f.kind === "list"), false);
  // The next save no longer holds them.
  api.filePersist();
  assert.deepEqual(JSON.parse(env.stored["dasteam-file-cards"]).map(c => [c.key, c.kind]), [["file:term:t/Ada:/w/a.txt", undefined]]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_file_cards_files_button_marks_the_file_and_closes_with_its_card(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, x } = setup();
  const fc = await api.openFile(ada, "/w/Notes.md", null);
  fc.els.files.rect = { left: 700, right: 724, top: 40, bottom: 62 };
  fc.els.files.click();
  await flush();
  assert.deepEqual([x.open, x.path, x.anchor === fc.els.files, x.owner], [true, "/w", true, fc.id]);
  assert.deepEqual([x.box.style.left, x.box.style.top], ["700px", "66px"]);
  const marked = x.rows.filter(r => r.node.classes.has("mark"));
  assert.deepEqual(marked.map(r => r.name), ["Notes.md"]);
  assert.deepEqual([marked[0].node.getAttribute("aria-current"), marked[0].node.scrolledIntoView], ["true", 1]);
  assert.equal(api.fileCards.size, 1, "no card for the directory");
  // Closing the card that opened it closes it.
  api.fileCardClose(fc);
  assert.equal(x.open, false);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_a_link_to_a_directory_opens_the_explorer_where_it_was_clicked(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, x, names } = setup();
  env.remoteFiles.set("/term/t/Ada/file?/w/sub", { error: "/w/sub is not a file", status: 400 });
  env.remoteFiles.set("/term/t/Ada/file?/w/gone.txt", { error: "/w/gone.txt: No such file or directory", status: 404 });
  const res = await api.openFile(ada, "/w/sub", null, { point: { x: 200, y: 300 } });
  await flush();
  assert.equal(res, null);
  assert.equal(api.fileCards.size, 0, "no file card is left for a directory");
  assert.deepEqual([x.open, x.path, names(), x.owner], [true, "/w/sub", ["..", "c.txt"], "term:t/ada"]);
  assert.deepEqual([x.box.style.left, x.box.style.top], ["200px", "314px"], "under the point of the click");
  // Without a point given, where the pointer last went down.
  api.explorerClose();
  api.explorerPointer({ target: env.document.createElement("div"), clientX: 640, clientY: 90 });
  await api.openFile(ada, "/w/sub", null);
  await flush();
  assert.deepEqual([x.open, x.box.style.left, x.box.style.top], [true, "640px", "104px"]);
  api.explorerClose();
  // A link of the chat view names itself as the opener (`from`) and asks to be told of a failure: for
  // a directory the explorer is anchored at the link, the link is not told that it failed, and Esc
  // gives it the focus again.
  const link = env.document.createElement("a");
  link.rect = { left: 420, right: 480, top: 200, bottom: 216 };
  const failed = [];
  await api.openFile(ada, "/w/sub", null, { from: link, onFail: e => failed.push(e.message) });
  await flush();
  assert.deepEqual([x.open, x.anchor === link, x.path, x.box.style.left, x.box.style.top, failed], [true, true, "/w/sub", "420px", "220px", []]);
  api.explorerKeydown({ key: "Escape", target: x.els.filter, preventDefault() {}, stopPropagation() {} });
  assert.deepEqual([x.open, env.document.activeElement === link], [false, true]);
  // Another failure stays the file card's, and the link is told.
  await api.openFile(ada, "/w/gone.txt", null, { from: link, onFail: e => failed.push(e.message) });
  await flush();
  assert.deepEqual([x.open, api.fileCards.size, failed], [false, 1, ["/w/gone.txt: No such file or directory"]]);
})().catch(e => { console.error(e); process.exit(1); });
""")


FILE_VIEW_SETUP = EXPLORER_SETUP + r"""
// A managed team shown on host box-a: Ada and Bob there, Cy on box-b.
const view = () => {
  const s = setup(), { env, api, remoteDirs, remoteFiles } = s;
  env.term.teams = [{ topic: "t", host: "box-a", members: [{ name: "Ada", cwd: "/w" }, { name: "Bob", cwd: "/home/bob" }, { name: "Cy", cwd: "/c", host: "box-b" }] }];
  remoteDirs.set("term/t/Bob/list?", { path: "/home/bob", entries: [{ name: "todo.md", dir: false, size: 5 }] });
  remoteDirs.set("list/box-a?/w", { path: "/w", root: "/w", entries: [{ name: "a.txt", dir: false, size: 10 }] });
  remoteFiles.set("/term/t/Bob/file?/home/bob/todo.md", { text: "todo\n", etag: '"1"' });
  remoteFiles.set("/file/box-a?/w/a.txt", { text: "host a\n", etag: '"1"' });
  const back = env.document.createElement("button");
  const crumbs = () => s.x.els.crumbs.all().filter(n => n.tag === "button" || n.classes.has("here") || n.classes.has("fixed")).filter(n => n !== s.x.els.moreBtn && !n.hidden && !(n.parentNode && n.parentNode.hidden)).map(n => n.textContent);
  return { ...s, back, crumbs };
};
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestFileViewFromThePalette(unittest.TestCase):
    """File view (docs/dashboard.md, "File view"): the card first, then the explorer on it."""

    def run_js(self, script: str) -> None:
        res = subprocess.run(["node", "-e", HARNESS + FILE_VIEW_SETUP + script, str(PAGE)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr or res.stdout)

    def test_a_drop_makes_an_empty_card_with_the_explorer_open_on_it(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, x, back, names } = view();
  const fc = api.fileViewAdd({ col: 1, at: 2 }, back);
  await flush();
  // One empty card, at the line of the drop: a quiet placeholder, nothing saved of it.
  assert.deepEqual([...api.fileCards.keys()], ["file:new"]);
  assert.deepEqual(env.layoutPlaces, [["file:new", 1, 2]]);
  assert.deepEqual([fc.els.path.textContent, fc.els.body.children[0].textContent, fc.els.body.children[0].classes.has("fileempty"), fc.card], ["File view", "Choose a file", true, null]);
  assert.equal(env.stored["dasteam-file-cards"], undefined);
  assert.ok(fc.box.scrolledIntoView > 0);
  // The explorer is open on it, at its Files button, the focus in its filter; it is the card's.
  assert.deepEqual([x.open, x.target === fc, x.anchor === fc.els.files, x.owner, fc.els.files.hidden, fc.els.files.getAttribute("aria-expanded")], [true, true, true, "file:new", false, "true"]);
  assert.equal(env.document.activeElement, x.els.filter);
  // With no place used before: the working directory of the first machine's first member.
  assert.deepEqual([x.path, names()], ["/w", ["..", "sub", ".git", "a.txt", "Notes.md", "b.txt"]]);
  // A click on the button (no line): the card's default place. There is one empty card, never two.
  api.fileViewAdd(null, back);
  await flush();
  assert.deepEqual([[...api.fileCards.keys()], env.layoutPlaces.at(-1), fc.open, x.target === api.fileCards.get("file:new")], [["file:new"], ["file:new", "default"], false, true]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_choosing_a_file_fills_the_card(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, x, back, row } = view();
  const fc = api.fileViewAdd({ col: 0, at: 1 }, back);
  await flush();
  // Cmd/Ctrl+click is a click here: one card, one file.
  row("a.txt").dispatch("click", { metaKey: true });
  await flush();
  assert.deepEqual([x.open, [...api.fileCards.keys()], api.fileCards.get("file:term:t/Ada:/w/a.txt") === fc], [false, ["file:term:t/Ada:/w/a.txt"], true]);
  assert.deepEqual([fc.open, fc.els.path.textContent, fc.text, fc.card.name, [...fc.keys]], [true, "/w/a.txt", "/w/a.txt\n", "Ada", ["file:term:t/Ada:/w/a.txt"]]);
  // The card keeps the place of the drop under its new name, and is saved as a file card; it polls.
  assert.deepEqual([env.layoutRenames, env.layoutForgets, env.layoutLeaves], [[["file:new", "file:term:t/Ada:/w/a.txt"]], [], []]);
  assert.deepEqual(JSON.parse(env.stored["dasteam-file-cards"]).map(c => [c.key, c.path]), [["file:term:t/Ada:/w/a.txt", "/w/a.txt"]]);
  assert.ok(fc.pollTimer != null);
  // The middle button too.
  const next = api.fileViewAdd(null, back);
  await flush();
  row("b.txt").dispatch("auxclick", { button: 1 });
  await flush();
  assert.deepEqual([x.open, [...api.fileCards.keys()], next.path], [false, ["file:term:t/Ada:/w/a.txt", "file:term:t/Ada:/w/b.txt"], "/w/b.txt"]);
  // A file that has its card: that card is shown, and the empty one goes.
  const third = api.fileViewAdd(null, back);
  await flush();
  const focused = fc.box.focused;
  row("a.txt").click();
  await flush();
  assert.deepEqual([third.open, api.fileCards.size, fc.box.focused > focused, env.layoutForgets], [false, 2, true, ["file:new"]]);
  // The next one opens where a file was last looked for.
  api.fileViewAdd(null, back);
  await flush();
  assert.equal(x.path, "/w");
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_a_members_files_button_starts_at_its_working_directory(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, x, row, crumbs, key } = view();
  const bob = { id: "term:t/bob", topic: "t", name: "Bob", filesBtn: env.document.createElement("button") };
  const drop = async c => { const fc = api.fileViewAdd({ col: 1, at: 2 }, c.filesBtn, c); await flush(); return fc; };
  // Files were last looked for at Ada's: Bob's button starts at Bob's working directory all the same.
  api.fileViewAdd(null, null);
  await flush();
  assert.equal(x.path, "/w");
  key("Escape");
  const fc = await drop(bob);
  assert.deepEqual([[...api.fileCards.keys()], env.layoutPlaces.at(-1), x.open, x.target === fc, x.anchor === fc.els.files], [["file:new"], ["file:new", 1, 2], true, true, true]);
  // No source step first; it stays the path's first part.
  assert.deepEqual([x.sources, x.path, crumbs().slice(0, 3)], [false, "/home/bob", ["Sources", "›", "Bob:"]]);
  // Cancel removes the card, and the focus is the button's again.
  key("Escape");
  assert.deepEqual([x.open, api.fileCards.size, fc.open, env.document.activeElement === bob.filesBtn], [false, 0, false, true]);
  // Choosing fills it.
  const next = await drop(bob);
  row("todo.md").click();
  await flush();
  assert.deepEqual([x.open, [...api.fileCards.keys()], next.path, next.text], [false, ["file:term:t/Bob:/home/bob/todo.md"], "/home/bob/todo.md", "todo\n"]);
  // The working directory, also when another directory of the member was shown last; a click goes to that one.
  await api.openDir(ada, "/w/sub", { anchor: env.document.createElement("button") });
  api.explorerClose();
  await drop({ ...ada, filesBtn: env.document.createElement("button") });
  assert.equal(x.path, "/w");
  await api.openDir(x.card, "/w/sub", { nav: true });
  api.explorerClose();
  await api.openDir(ada, "", { anchor: env.document.createElement("button") });
  assert.deepEqual([x.path, x.target], ["/w/sub", null]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_cancel_removes_the_card(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, x, back, key } = view();
  const cancels = [
    () => key("Escape"),                                                                       // Esc
    () => x.els.close.click(),                                                                 // the explorer's x
    () => api.explorerPointer({ target: env.document.createElement("div"), clientX: 5, clientY: 6 }),  // a press outside
    fc => fc.els.files.click(),                                                                // its opener again
    fc => fc.els.close.click(),                                                                // the card's own x
    fc => { fc.els.files.isConnected = false; api.explorerPosition(); },                       // its opener went
  ];
  for (const [i, cancel] of cancels.entries()) {
    const fc = api.fileViewAdd({ col: 0, at: 0 }, back);
    await flush();
    assert.deepEqual([x.open, api.fileCards.size], [true, 1]);
    cancel(fc);
    // The canvas is as before: no card, no place kept for it, nothing saved, no explorer.
    assert.deepEqual([x.open, x.target, api.fileCards.size, fc.open, fc.box.parentNode, env.layoutForgets.length, env.layoutLeaves], [false, null, 0, false, null, i + 1, []], "cancel " + i);
    assert.equal(env.stored["dasteam-file-cards"], "[]");
  }
  // Esc gives the focus back to the palette's button.
  assert.ok(back.focused >= 2);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_a_file_cards_files_button_replaces_its_content(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, x, row, key } = view();
  const fc = await api.openFile(ada, "/w/Notes.md", null);
  const other = await api.openFile(ada, "/w/b.txt", null);
  assert.equal(fc.els.files.getAttribute("title"), "Files: show another file in this card");
  fc.els.files.click();
  await flush();
  // The explorer at the file's directory, the file marked; it is this card's.
  assert.deepEqual([x.open, x.path, x.target === fc, x.rows.filter(r => r.node.classes.has("mark")).map(r => r.name)], [true, "/w", true, ["Notes.md"]]);
  row("sub").click();
  await flush();
  row("c.txt").click();
  await flush();
  // The same card shows the other file: title, path, key, text, mode and poll; no new card.
  assert.deepEqual([...api.fileCards.keys()], ["file:term:t/Ada:/w/sub/c.txt", "file:term:t/Ada:/w/b.txt"]);
  assert.deepEqual([api.fileCards.get("file:term:t/Ada:/w/sub/c.txt") === fc, fc.els.path.textContent, fc.path, fc.text, fc.mode, [...fc.keys], x.open],
                   [true, "/w/sub/c.txt", "/w/sub/c.txt", "/w/sub/c.txt\n", "source", ["file:term:t/Ada:/w/sub/c.txt"], false]);
  assert.deepEqual(env.layoutRenames.at(-1), ["file:term:t/Ada:/w/Notes.md", "file:term:t/Ada:/w/sub/c.txt"]);
  assert.deepEqual(JSON.parse(env.stored["dasteam-file-cards"]).map(c => c.path), ["/w/sub/c.txt", "/w/b.txt"]);
  assert.ok(fc.pollTimer != null);
  // Cancel leaves a card that shows a file as it is.
  fc.els.files.click();
  await flush();
  key("Escape");
  assert.deepEqual([x.open, fc.open, fc.path, api.fileCards.size], [false, true, "/w/sub/c.txt", 2]);
  // The file another card shows: that card is shown, this one stays as it is.
  fc.els.files.click();
  await flush();
  row("..").click();
  await flush();
  row("b.txt").click();
  await flush();
  assert.deepEqual([fc.path, other.path, api.fileCards.size], ["/w/sub/c.txt", "/w/b.txt", 2]);
  // Unsaved changes are asked about, and kept when the answer is no.
  api.fileStartEdit(other);
  other.edit.editor.value = "mine";
  env.setConfirmReply(false);
  other.els.files.click();
  await flush();
  row("a.txt").click();
  await flush();
  assert.deepEqual([env.confirmCalls, other.path, other.edit.editor.value], [1, "/w/b.txt", "mine"]);
  // A file opened from a link still makes its own card.
  await api.openFile(ada, "/w/a.txt", null);
  assert.equal(api.fileCards.size, 3);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_the_path_starts_at_the_source_step(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, ada, btn, x, back, names, row, crumbs, type } = view();
  // The machines of the teams shown, each with the members there.
  assert.deepEqual(api.fileSources(env.term.teams).map(s => [s.machine, s.members.map(m => [m.name, m.cwd, m.local])]),
                   [["box-a", [["Ada", "/w", true], ["Bob", "/home/bob", true]]], ["box-b", [["Cy", "/c", false]]]]);
  assert.deepEqual(api.fileSources([]), []);
  const fc = api.fileViewAdd(null, back);
  await flush();
  // In a directory the path's first part is the source step.
  assert.deepEqual(crumbs().slice(0, 3), ["Sources", "›", "Ada:"]);
  x.els.crumbs.all().find(n => n.classes.has("src")).click();
  // The source step: each machine, and under it its members with their working directories.
  assert.deepEqual([x.sources, x.open, crumbs(), env.document.activeElement === x.els.filter], [true, true, ["Sources"], true]);
  assert.deepEqual(x.rows.map(r => [r.name, Boolean(r.sub), r.node.children[2].textContent]),
                   [["box-a", false, ""], ["Ada", true, "/w"], ["Bob", true, "/home/bob"], ["box-b", false, ""], ["Cy", true, "/c"]]);
  assert.deepEqual(x.rows.map(r => r.node.classes.has("sub")), [false, true, true, false, true]);
  // The filter narrows it; a machine's name keeps its members.
  type("bob");
  assert.deepEqual(names(), ["box-a", "Bob"]);
  type("box-b");
  assert.deepEqual(names(), ["box-b", "Cy"]);
  type("");
  // A member: its working directory, on its own route.
  row("Bob").click();
  await flush();
  assert.deepEqual([x.sources, x.path, names(), crumbs().slice(0, 3), x.card.name], [false, "/home/bob", ["..", "todo.md"], ["Sources", "›", "Bob:"], "Bob"]);
  // A machine: a working directory of a member there, on the host's route.
  x.els.crumbs.all().find(n => n.classes.has("src")).click();
  row("box-a").click();
  await flush();
  assert.deepEqual([x.path, x.card, names(), crumbs().slice(0, 3)], ["/w", { machine: "box-a" }, ["a.txt"], ["Sources", "›", "box-a:"]]);
  assert.deepEqual(env.fetchLog.at(-1), { route: "list/box-a", path: "/w", kind: "list" });
  // The file chosen there fills the card from that machine.
  row("a.txt").click();
  await flush();
  assert.deepEqual([fc.open, fc.id, fc.els.path.textContent, fc.text, x.open], [true, "file:host:box-a:/w/a.txt", "box-a:/w/a.txt", "host a\n", false]);
  // A machine that lists nothing says why, and the source step is one click away.
  api.fileViewAdd(null, back);
  await flush();
  x.els.crumbs.all().find(n => n.classes.has("src")).click();
  row("box-b").click();
  await flush();
  assert.deepEqual([x.error, crumbs()[0], api.fileCards.has("file:new")], ["no such dir", "Sources", true]);
  api.explorerClose();
  // With no member to start from, it opens at the source step.
  env.term.teams = [{ topic: "t", host: "box-z", members: [] }];
  api.fileExplorer.lastPick = null;
  api.fileViewAdd(null, back);
  await flush();
  assert.deepEqual([x.open, x.sources, names()], [true, true, ["box-z"]]);
  api.explorerClose();
  // The explorer a terminal's Files button opens has no source step: its files open their own cards.
  await api.openDir(ada, "/w", { anchor: btn });
  assert.deepEqual([x.target, crumbs().includes("Sources")], [null, false]);
})().catch(e => { console.error(e); process.exit(1); });
""")

    def test_a_machine_opens_at_the_logins_home_when_it_may_be_read(self) -> None:
        self.run_js(r"""
(async () => {
  const { env, api, x, back, names, row, crumbs } = view();
  const sources = () => x.els.crumbs.all().find(n => n.classes.has("src")).click();
  // A machine's terminal told where the login's home is (shellOpen): this browser keeps it.
  assert.equal(api.machineHome("box-a"), "");
  api.machineHomeKeep("box-a", "/home/me");
  api.machineHomeKeep("box-b", "/home/you");
  assert.deepEqual(JSON.parse(env.stored["dasteam-machine-homes"]), { "box-a": "/home/me", "box-b": "/home/you" });
  env.term.homes.clear();  // a reload
  assert.equal(api.machineHome("box-a"), "/home/me");
  // The host's read roots allow it: the machine's row opens there.
  env.remoteDirs.set("list/box-a?/home/me", { path: "/home/me", root: "/home/me", entries: [{ name: "notes.md", dir: false, size: 3 }] });
  api.fileViewAdd(null, back);
  await flush();
  sources();
  row("box-a").click();
  await flush();
  assert.deepEqual([x.path, x.card, names(), x.error], ["/home/me", { machine: "box-a" }, ["notes.md"], ""]);
  // The directory last shown on a machine comes before its home.
  await api.openDir(x.card, "/w", { nav: true });
  sources();
  assert.equal(x.rows.find(r => r.name === "box-a").to, "/w");
  api.explorerClose();
  // The roots do not allow it: a working directory of a member there, as before, and no error shown.
  env.remoteDirs.delete("list/box-a?/home/me");
  api.fileViewAdd(null, back);
  await flush();
  api.fileExplorer.last.clear();
  sources();
  env.fetchLog.length = 0;
  row("box-a").click();
  await flush();
  assert.deepEqual(env.fetchLog.map(f => f.path), ["/home/me", "/w"]);
  assert.deepEqual([x.path, names(), x.error, crumbs().slice(0, 3)], ["/w", ["a.txt"], "", ["Sources", "›", "box-a:"]]);
  // A machine with no member's directory of its own and a home that lists nothing says why.
  sources();
  row("box-b").click();
  await flush();
  assert.deepEqual([x.error, env.fetchLog.slice(-2).map(f => f.path)], ["no such dir", ["/home/you", "/"]]);
})().catch(e => { console.error(e); process.exit(1); });
""")


    def test_artifact_hash_roundtrip_and_refused_inputs(self) -> None:
        self.run_js(r"""
const env = makeEnv();
const { formatArtifactHash, parseArtifactHash } = env.api;
const encoded = formatArtifactHash(42, "/tmp/my report #1?x%2.md");
assert.equal(encoded, "#artifact=42:/tmp/my%20report%20%231%3Fx%252.md");
assert.deepEqual(parseArtifactHash(encoded), { id: 42, path: "/tmp/my report #1?x%2.md" });
assert.deepEqual(parseArtifactHash("artifact=7:/a/b.txt"), { id: 7, path: "/a/b.txt" });
assert.equal(formatArtifactHash("19", "/a/b.txt"), "#artifact=19:/a/b.txt");
for (const [id, path] of [
  [0, "/a"], [-1, "/a"], [1.5, "/a"], ["0", "/a"], ["01", "/a"], ["1a", "/a"], ["abc", "/a"], [null, "/a"],
  [1, ""], [1, "rel/path"], [1, "//etc/passwd"], [1, "/a\nb"], [1, "/a\rb"], [1, "/a\0b"],
]) {
  assert.equal(formatArtifactHash(id, path), "", `format refused ${id}:${path}`);
}
for (const bad of [
  "", "#", "#file=box:/a/b", "#artifact=", "#artifact=:/a", "#artifact=0:/a", "#artifact=01:/a",
  "#artifact=-3:/a", "#artifact=1.5:/a", "#artifact=abc:/a", "#artifact=1:rel/path", "#artifact=1://host/path",
  "#artifact=1:/a#L2", "#artifact=1:/%E0%A4%A", "#artifact=1:/a\nb", "#artifact=1:/a\rb", "#artifact=1:/a\0b",
]) {
  assert.equal(parseArtifactHash(bad), null, `parse refused ${bad}`);
}
""")

    def test_file_viewer_new_tab_link_and_view_mode(self) -> None:
        self.run_js(r"""
(async () => {
  const saved = JSON.stringify([
    { key: "file:host:box:/saved.md", source: { machine: "box" }, path: "/saved.md", at: null, mode: "rendered" },
  ]);
  // Main dashboard tab: header link present for machine files and artifacts, absent for member terminal bridge files.
  const main = makeEnv({ "dasteam-file-cards": saved });
  main.api.setSnap({ token: "tok" });
  main.location.pathname = "/dash/";
  main.remoteFiles.set("/file/box?/tmp/my file.md", { text: "hello\nworld\n", etag: '"e1"' });
  main.remoteFiles.set("/api/artifact/file?id=12", { resolvedPath: "/var/art/report.md", text: "# Report\n", etag: '"a1"' });
  main.remoteFiles.set("/term/dasteam/Saturn/file?/w/a.txt", { text: "term\n", etag: '"t1"' });
  assert.equal(main.api.applyFileViewMode(), false);
  assert.equal(main.document.body.classes.has("file-view"), false);

  const mfc = await main.api.openMachineFile("box", "/tmp/my file.md", 2);
  assert.equal(mfc.els.tab.tag, "a");
  assert.equal(mfc.els.tab.hidden, false);
  assert.equal(mfc.els.tab.attrs.target, "_blank");
  assert.equal(mfc.els.tab.attrs.rel, "noopener noreferrer");
  assert.equal(mfc.els.tab.attrs.href, "/dash/?view=file#file=box:/tmp/my%20file.md#L2");

  const afc = await main.api.openArtifact({ id: 12, path: "/var/art/report.md" });
  assert.equal(afc.els.tab.hidden, false);
  assert.equal(afc.els.tab.attrs.href, "/dash/?view=file#artifact=12:/var/art/report.md");

  const tfc = await main.api.openFile({ topic: "dasteam", name: "Saturn" }, "/w/a.txt");
  assert.equal(tfc.els.tab.hidden, true);
  assert.equal(tfc.els.tab.attrs.href, undefined);

  // Viewer-only tab (?view=file): body class set, no restore, no save, title=filename, #artifact opens, close leaves note.
  const view = makeEnv({ "dasteam-file-cards": saved });
  view.api.setSnap({ token: "tok" });
  view.location.pathname = "/dash/";
  view.location.search = "?view=file";
  view.location.hash = "#artifact=12:/var/art/report.md";
  view.remoteFiles.set("/api/artifact/file?id=12", { resolvedPath: "/var/art/report.md", text: "# Report\n", etag: '"a1"' });
  assert.equal(view.api.applyFileViewMode(), true);
  assert.equal(view.document.body.classes.has("file-view"), true);
  assert.deepEqual(view.api.fileRestoreCards(), []);
  assert.equal(view.api.fileCards.size, 0);

  view.api.checkFileHash(false);
  await flush();
  assert.equal(view.api.fileCards.size, 1);
  assert.equal(view.document.title, "report.md");
  // Main tab's saved set is completely untouched.
  assert.equal(view.stored["dasteam-file-cards"], saved);

  const [onlyCard] = [...view.api.fileCards.values()];
  assert.equal(view.api.fileCardClose(onlyCard), true);
  assert.equal(view.stored["dasteam-file-cards"], saved);
  const note = view.document.getElementById("file-view-closed");
  assert.ok(note, "closed note should be created");
  assert.equal(note.hidden, false);
  const backLink = note.all().find(n => n.tag === "a");
  assert.ok(backLink, "closed note should contain back link");
  assert.equal(backLink.attrs.href, "/dash/");
})().catch(e => { console.error(e); process.exit(1); });
""")


    def test_terminal_bridge_card_new_tab_link_after_load(self) -> None:
        self.run_js(r"""
(async () => {
  // 1. Member on a host with a reachable online file bridge gets the ?view=file#file=<machine>:<resolved abs path>#L<n> link after load.
  const main = makeEnv();
  main.api.setSnap({ token: "tok" });
  main.location.pathname = "/dash/";
  main.term.teams = [
    { topic: "dasteam", host: "box-a", online: true, members: [{ name: "Saturn", host: null }, { name: "Remote", host: "ssh-only" }] },
  ];
  main.remoteFiles.set("/term/dasteam/Saturn/file?src/main.py", {
    resolvedPath: "/repo/src/main.py",
    text: "line1\nline2\nline3\n",
    etag: '"t1"',
  });
  const tfc = await main.api.openFile({ topic: "dasteam", name: "Saturn" }, "src/main.py", 2);
  assert.equal(tfc.els.tab.tag, "a");
  assert.equal(tfc.els.tab.hidden, false);
  assert.equal(tfc.els.tab.attrs.target, "_blank");
  assert.equal(tfc.els.tab.attrs.rel, "noopener noreferrer");
  assert.equal(tfc.els.tab.attrs.href, "/dash/?view=file#file=box-a:/repo/src/main.py#L2");

  // 2. No new-tab link when the member's machine has no reachable file bridge (remote SSH host with no managed team server).
  main.remoteFiles.set("/term/dasteam/Remote/file?src/other.py", {
    resolvedPath: "/remote/src/other.py",
    text: "hello\n",
    etag: '"t2"',
  });
  const rfc = await main.api.openFile({ topic: "dasteam", name: "Remote" }, "src/other.py", 1);
  assert.equal(rfc.els.tab.hidden, true);
  assert.equal(rfc.els.tab.attrs.href, undefined);

  // 3. No new-tab link when the team's host bridge is offline.
  const off = makeEnv();
  off.api.setSnap({ token: "tok" });
  off.location.pathname = "/dash/";
  off.term.teams = [
    { topic: "dasteam", host: "box-a", online: false, members: [{ name: "Saturn", host: null }] },
  ];
  off.remoteFiles.set("/term/dasteam/Saturn/file?src/main.py", {
    resolvedPath: "/repo/src/main.py",
    text: "line1\n",
    etag: '"t3"',
  });
  const ofc = await off.api.openFile({ topic: "dasteam", name: "Saturn" }, "src/main.py", 1);
  assert.equal(ofc.els.tab.hidden, true);
  assert.equal(ofc.els.tab.attrs.href, undefined);

  // 4. Bridge reports in_read_root: true -> shown; false -> omitted.
  main.remoteFiles.set("/term/dasteam/Saturn/file?in_root.md", {
    resolvedPath: "/repo/in_root.md",
    text: "ok\n",
    in_read_root: true,
    etag: '"r1"',
  });
  const irfc = await main.api.openFile({ topic: "dasteam", name: "Saturn" }, "in_root.md", 1);
  assert.equal(irfc.els.tab.hidden, false);
  assert.equal(irfc.els.tab.attrs.href, "/dash/?view=file#file=box-a:/repo/in_root.md#L1");

  main.remoteFiles.set("/term/dasteam/Saturn/file?/etc/hosts", {
    resolvedPath: "/etc/hosts",
    text: "127.0.0.1 localhost\n",
    in_read_root: false,
    etag: '"r2"',
  });
  const orfc = await main.api.openFile({ topic: "dasteam", name: "Saturn" }, "/etc/hosts", 1);
  assert.equal(orfc.els.tab.hidden, true);
  assert.equal(orfc.els.tab.attrs.href, undefined);

  // 5. Image cards honor X-File-In-Read-Root header (1 -> shown, 0 -> omitted).
  main.remoteFiles.set("/term/dasteam/Saturn/raw?ok.png", {
    resolvedPath: "/repo/ok.png",
    bytes: 64,
    in_read_root: true,
    etag: '"i1"',
  });
  const iok = await main.api.openFile({ topic: "dasteam", name: "Saturn" }, "ok.png");
  assert.equal(iok.els.tab.hidden, false);
  assert.equal(iok.els.tab.attrs.href, "/dash/?view=file#file=box-a:/repo/ok.png");

  main.remoteFiles.set("/term/dasteam/Saturn/raw?/etc/no.png", {
    resolvedPath: "/etc/no.png",
    bytes: 64,
    in_read_root: false,
    etag: '"i2"',
  });
  const ino = await main.api.openFile({ topic: "dasteam", name: "Saturn" }, "/etc/no.png");
  assert.equal(ino.els.tab.hidden, true);
  assert.equal(ino.els.tab.attrs.href, undefined);
})().catch(e => { console.error(e); process.exit(1); });
""")


if __name__ == "__main__":
    unittest.main()
