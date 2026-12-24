# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Multiple independent file cards (.fcard), dedup/focus, independent live ETag polling,
markdown relative links opening their own cards, layout placement, and reload survival."""

from __future__ import annotations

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
    const self = this;
    this.classList = {
      add(k) { self.classes.add(k); },
      remove(k) { self.classes.delete(k); },
      toggle(k, on) { if (on === undefined) on = !self.classes.has(k); on ? self.classes.add(k) : self.classes.delete(k); },
      contains(k) { return self.classes.has(k); },
    };
  }
  get firstChild() { return this.children[0] || null; }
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
  const getNode = id => nodes[id] || (nodes[id] = new Node("div", id));
  const document = {
    activeElement: null,
    visibilityState: "visible",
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
  const term = { cards: new Map() };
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
    const entry = remoteDirs.get(route + "?" + p) || remoteDirs.get(route + "?");
    if (!entry) throw Object.assign(new Error("no such dir"), { status: 404 });
    return entry;
  };
  const fetch = async (url, init = {}) => {
    const headers = init.headers || {};
    const u = new URL("http://localhost/" + url);
    const reqPath = u.searchParams.get("path");
    const key = u.pathname + "?" + reqPath;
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
    const payload = {
      path: entry.resolvedPath || reqPath,
      size: entry.text.length,
      truncated: false,
      text: entry.text,
    };
    if (entry.version) payload.version = entry.version;
    if (entry.edit_error) payload.edit_error = entry.edit_error;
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
    + pick(/^const FILE_POLL_MS = .*$/m) + "\n"
    + pick(/^const FILE_CARDS_STORAGE_KEY = .*$/m) + "\n"
    + pick(/^const fileCards = .*$/m) + "\n"
    + pick(/^const fileState = .*$/m) + "\n"
    + pick(/^const isMarkdown = .*$/m) + "\n"
    + pick(/^const fileDir = .*$/m) + "\n"
    + pick(/^const fileRoute = .*$/m) + "\n"
    + pick(/^const fileUrl = .*$/m) + "\n"
    + pick(/^const fileJoin = .*$/m) + "\n"
    + pick(/^const fileChanged = .*$/m) + "\n"
    + pick(/^const fileAnyChanged = .*$/m) + "\n"
    + pick(/^const FILE_CONFLICT_MESSAGE = .*$/m) + "\n"
    + ["fileNormalizePath", "fileCardKey", "fileSourceSpec", "fileSerializeCards", "filePersist",
       "fileLoadSavedCards", "fileResolveSource", "fileCardMarkActive", "fileFocusCard", "fileApplyLine",
       "cardGlyph", "createFileCard", "fileCardClose", "fileCloseFocused", "fileFindOpen", "fileRekeyCard",
       "fileResolve", "fileFetch", "fileSameResponse", "fileShouldPoll", "filePollStop",
       "filePollSchedule", "fileConflictActions", "fileUpdateInfo", "fileSetDiskNotice",
       "filePollNow", "fileVisibilityChanged", "openFile", "openMachineFile", "checkFileHash",
       "fileRestoreCards", "openDir", "fileSize", "renderDir", "renderFile", "fileCanLeave",
       "fileEditReason", "fileEditControls", "fileStartEdit", "fileEndEdit", "fileEditStatus",
       "fileCopyEdit", "fileSave", "fileToggleMode", "fileGoBack",
       "mdClick", "mdAnchor", "mdJump"].map(fn).join("\n")
    + "\napi = { fileCards, fileState, fileNormalizePath, fileCardKey, filePersist, fileLoadSavedCards, "
    + "fileCardClose, fileCloseFocused, openFile, openMachineFile, openDir, checkFileHash, fileRestoreCards, "
    + "filePollNow, fileVisibilityChanged, fileStartEdit, fileEndEdit, fileToggleMode, mdClick, mdAnchor, "
    + "setSnap: s => { snap = s; } };"
  );

  return {
    api, stored, localStorage, document, location, history, replaceStateCalls, pushStateCalls,
    timers, fireTimer, remoteFiles, remoteDirs, fetchLog,
    layoutLeaves, layoutRenames, term,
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

    def test_md_relative_link_opens_own_card_and_dir_explorer_opens_file_cards(self) -> None:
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

  // Directory explorer card navigates subdirs in-place with Back, and opens files in their own cards.
  const termAda = { topic: "t", name: "Ada", id: "term:t/ada" };
  remoteDirs.set("term/t/Ada/list?", { path: "/w", entries: [{ name: "sub", dir: true }, { name: "a.txt", dir: false, size: 10 }] });
  remoteDirs.set("term/t/Ada/list?/w/sub", { path: "/w/sub", entries: [{ name: "b.txt", dir: false, size: 20 }] });
  remoteFiles.set("/term/t/Ada/file?/w/sub/b.txt", { text: "from sub\n", etag: '"sb1"' });

  const fcDir = await api.openDir(termAda, "", {});
  assert.equal(fcDir.id, "file:dir:t/Ada");
  assert.equal(api.fileCards.size, 4);
  assert.equal(fcDir.els.back.hidden, true);

  // Click `sub` directory entry -> navigates in-place inside the SAME explorer card.
  const subBtn = fcDir.els.body.all().find(n => n.tag === "button" && n.classes.has("dir") && n.all().some(x => x.textContent === "sub"));
  assert.ok(subBtn);
  subBtn.click();
  await flush();
  assert.equal(api.fileCards.size, 4, "subdir navigation stays in explorer card");
  assert.equal(fcDir.path, "/w/sub");
  assert.equal(fcDir.els.back.hidden, false);

  // Click `b.txt` file entry -> opens b.txt in its OWN file card, keeping explorer open!
  const fileBtn = fcDir.els.body.all().find(n => n.tag === "button" && !n.classes.has("dir") && n.all().some(x => x.textContent === "b.txt"));
  assert.ok(fileBtn);
  fileBtn.click();
  await flush();
  assert.equal(api.fileCards.size, 5, "clicking file in explorer opens its own file card");
  assert.ok(api.fileCards.has("file:term:t/Ada:/w/sub/b.txt"));
  assert.ok(api.fileCards.has("file:dir:t/Ada"), "explorer card stays open");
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

  // Files lists the file's directory on that host.
  assert.deepEqual([fc.els.files.hidden, label(fc.els.files), glyphOnly(fc.els.files)], [false, "Files", true]);
  fc.els.files.click();
  await flush();
  const dir = api.fileCards.get("file:dir:host:box-a");
  assert.ok(dir, "one explorer card per host");
  assert.deepEqual(fetchLog.at(-1), { route: "list/box-a", path: "/r/w", kind: "list" });

  // At the read root there is no way up: no "..", and only the root itself is a link.
  const entry = name => dir.els.body.all().find(n => n.tag === "button" && n.all().some(x => x.textContent === name));
  const links = () => dir.els.path.all().filter(n => n.tag === "a").map(n => n.textContent);
  assert.equal(entry(".."), undefined);
  assert.deepEqual(links(), ["w"]);
  entry("sub").click();
  await flush();
  assert.equal(dir.path, "/r/w/sub");
  assert.deepEqual(links(), ["w", "sub"]);
  entry("..").click();
  await flush();
  assert.equal(dir.path, "/r/w");

  // A file opens from the same host, in its own card.
  entry("a.txt").click();
  await flush();
  assert.equal(api.fileCards.get("file:host:box-a:/r/w/a.txt")?.text, "a\n");

  // The explorer is restored after a reload.
  const saved = api.fileLoadSavedCards().find(s => s.kind === "dir");
  assert.deepEqual([saved.key, saved.source, saved.path], ["file:dir:host:box-a", { machine: "box-a" }, "/r/w"]);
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

eval(["CARD_MIN", "cardMin", "cardFills", "cardOwn", "LAYOUT_COL_W", "LAYOUT_DEFAULT", "termId", "layoutCopy", "layoutColMin", "layoutColWidth", "layoutKey", "termTeam"]
       .map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n") + "\n"
     + ["layoutTidy", "layoutFind", "layoutIds", "layoutDefault", "layoutHide", "layoutShow", "layoutOnPage", "layoutPage",
        "layoutReconcile", "layoutLeave", "layoutMove", "layoutAddColumn", "layoutSizeColumn", "layoutSizeCard",
        "layoutOpen", "layoutForget", "layoutReset", "layoutLoad", "layoutPhone", "layoutRename"].map(fn).join("\n")
     + "\nglobalThis.L = { cardMin, cardFills, cardOwn, layoutColWidth, layoutDefault, layoutReconcile, layoutLeave, layoutMove, layoutAddColumn, layoutSizeCard, layoutOpen, layoutLoad, layoutRename };");

const BASE = ["team", "queue", "prs", "messages", "tasks", "alerts"];
const f1 = "file:host:box-a:/w/a.md";
const f2 = "file:host:box-b:/w/b.md";
const f3 = "file:term:t/ada:/w/c.txt";
const ada = "term:t/ada";
const cols = rec => rec.cols.map(c => c.cards.map(x => x.id));
const ids = rec => rec.cols.map(c => c.id);
const flat = () => 0;

// 1. Dynamic file: keys share min size [480, 240], cardFills=true, cardOwn=true.
assert.deepEqual(L.cardMin(f1), [480, 240]);
assert.equal(L.cardFills(f1), true);
assert.equal(L.cardOwn(f1), true);

// 2. Multiple file cards opened from a terminal card stack below it in open order.
let rec = L.layoutReconcile(L.layoutOpen(L.layoutDefault(BASE, 1600), ada, true), [...BASE, ada], flat);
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


if __name__ == "__main__":
    unittest.main()
