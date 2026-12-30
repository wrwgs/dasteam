# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Add-member form memory and the guarded host-directory picker."""

from __future__ import annotations

import http.client
import json
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
import urllib.parse
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.managed.bridge import Bridge, make_handler as make_bridge_handler
from dasteam.tui.web import LOCAL_HOSTS, make_handler as make_web_handler

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


ADD_MEMBER_PAGE = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));
class Node_ {
  constructor(tag) {
    this.nodeType = 1; this.tag = tag; this.attrs = {}; this.kids = []; this.parentNode = null;
    this.className = ""; this.dataset = {}; this._text = null; this.on = {}; this.hidden = false;
    this.disabled = false; if (["input", "textarea"].includes(tag)) this.value = "";
  }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "value") this.value = String(v); }
  addEventListener(k, f) { this.on[k] = f; }
  append(...ks) {
    for (let k of ks.flat()) {
      if (k == null) continue;
      if (typeof k !== "object") k = { text: String(k), textContent: String(k) };
      if (k.parentNode) k.parentNode.kids = k.parentNode.kids.filter(x => x !== k);
      k.parentNode = this; this.kids.push(k);
      if (this.tag === "select" && k.tag === "option" && this.value === undefined) this.value = k.value;
    }
  }
  // As in a browser, `children` is a collection (indexed, iterable), not an Array: no `map` or `slice`.
  get children() {
    const c = Object.create({ item(i) { return this[i] ?? null; }, *[Symbol.iterator]() { for (let i = 0; i < this.length; i++) yield this[i]; } });
    this.kids.forEach((k, i) => { c[i] = k; }); c.length = this.kids.length; return Object.freeze(c);
  }
  remove() { if (this.parentNode) this.parentNode.kids = this.parentNode.kids.filter(x => x !== this); this.parentNode = null; }
  replaceChildren(...ks) { for (const k of this.kids) k.parentNode = null; this.kids = []; this.append(...ks); }
  set textContent(t) { this._text = String(t); this.kids = []; }
  get textContent() { return this._text != null ? this._text : this.kids.map(c => c.textContent || "").join(""); }
  all() { return [this, ...this.kids.filter(c => c.tag).flatMap(c => c.all())]; }
}
const document = { createElement: t => new Node_(t), createTextNode: t => ({ text: t, textContent: t }) };
const stored = new Map();
const localStorage = {
  getItem: k => stored.has(k) ? stored.get(k) : null,
  setItem: (k, v) => stored.set(k, String(v)),
  removeItem: k => stored.delete(k),
};
const snap = { token: "page-secret-not-for-storage" };
let activePopup = "addmember";
const setPopup = x => { activePopup = x; };
eval(fn("el") + "\n" + ["addRead", "addSaved", "addWrite", "addCard", "offersEditor", "addOffersField", "addOfferRow", "addOfferDrop", "addOffers", "addOffersNote", "offersText", "offersSet", "offerModel", "addPromptNote", "addSync", "submitAdd", "addBrowse", "addForgetBrowse", "termGet", "termPost"].map(fn).join("\n"));
const team = (topic, template) => ({ topic, host: "host", clis: ["claude"], proxies: [], proxy_clis: ["claude"], ssh_hosts: ["box"], prompt_template: template });
const calls = [], posted = [];
const listings = {
  "": { path: "/home/user", parent: null, entries: ["work"], truncated: false },
  "/work/t": { path: "/work/t", parent: "/work", entries: ["docs", "src"], truncated: false },
  "/work/t/src": { path: "/work/t/src", parent: "/work/t", entries: ["nested"], truncated: false },
};
const fetch = async (path, opts = {}) => {
  calls.push([path, opts]);
  if ((opts.method || "GET") === "POST") {
    posted.push([path, JSON.parse(opts.body)]);
    return { ok: true, statusText: "OK", json: async () => ({ started: true }) };
  }
  const u = new URL(path, "http://dashboard/");
  const answer = listings[u.searchParams.get("path") || ""];
  return answer ? { ok: true, statusText: "OK", json: async () => answer }
                : { ok: false, statusText: "not found", json: async () => ({ error: "not found" }) };
};
const fill = (a, cwd, prompt) => {
  a.f.name.value = "NewMember"; a.f.cwd.value = cwd; a.f.prompt.value = prompt;
};
const button = (root, text) => root.all().find(n => n.tag === "button" && text.test(n.textContent));
(async () => {
// A successful add remembers only this team's cwd, host and edited prompt, never the page credential.
const t = team("t", "Template for {name}");
const first = addCard(t);
assert.equal(first.f.prompt.value, "Template for {name}");
assert.deepEqual([...first.f.host.children].map(o => o.value), ["", "box"]);
assert.equal(first.f.host.value, "");  // default: this machine
fill(first, "/work/t", "Edited first prompt");
first.f.host.value = "box";
await submitAdd(first);
assert.deepEqual([posted[0][1].prompt, posted[0][1].host], ["Edited first prompt", "box"]);
assert.equal(posted[0][0], "term/t/add");
const saved = () => JSON.parse(stored.get("dasteam-add-member") || "{}");
assert.deepEqual(saved().t, { cwd: "/work/t", prompt: "Edited first prompt", host: "box" });
assert.ok(![...stored.values()].some(v => v.includes(snap.token)));

// Reopening the popup and a fresh page (a new form over the same storage) prefill all three fields.
for (const reloaded of [addCard(t), addCard(t)]) {
  assert.equal(reloaded.f.cwd.value, "/work/t");
  assert.equal(reloaded.f.prompt.value, "Edited first prompt");
  assert.equal(reloaded.f.host.value, "box");
}

// Another team has independent state, and saving it does not overwrite the first team's record.
const u = team("u", "U template");
const other = addCard(u);
assert.deepEqual([other.f.cwd.value, other.f.prompt.value, other.f.host.value], ["", "U template", ""]);
fill(other, "/work/u", "U edited");
await submitAdd(other);
assert.equal(posted.at(-1)[1].host, null);
assert.deepEqual(saved().t, { cwd: "/work/t", prompt: "Edited first prompt", host: "box" });
assert.deepEqual(saved().u, { cwd: "/work/u", prompt: "U edited", host: null });
assert.deepEqual([addCard(t).f.cwd.value, addCard(u).f.cwd.value, addCard(u).f.host.value], ["/work/t", "/work/u", ""]);

// Reset immediately restores and remembers the team template. An unchanged template stays add-only:
// the bridge fills it on the host, exactly as before remembered prompts were introduced.
const reset = button(first.form, /reset to the team's template/i);
assert.ok(reset, "the prompt has a visible reset-to-template control");
await reset.on.click();
assert.equal(first.f.prompt.value, "Template for {name}");
assert.deepEqual(saved().t, { cwd: "/work/t", prompt: null, host: "box" });
assert.equal(addCard(t).f.prompt.value, "Template for {name}");
fill(first, "/work/t", first.template);
await submitAdd(first);
assert.equal(posted.at(-1)[1].prompt, null);

// Browse starts at the remembered directory. Directories descend, Up returns, and Select fills cwd.
await first.browse.on.click();
assert.equal(calls.at(-1)[0], "term/t/dirs?path=%2Fwork%2Ft&host=box");  // lists on the host it runs on
assert.equal(calls.at(-1)[1].headers["X-Dasteam-Token"], snap.token);
assert.equal(first.picker.hidden, false);
assert.deepEqual([...first.dirList.children].map(n => n.textContent), ["docs", "src"]);
await button(first.dirList, /^src$/).on.click();
assert.equal(first.dirPath.textContent, "/work/t/src");
await first.dirUp.on.click();
assert.equal(first.dirPath.textContent, "/work/t");
await button(first.dirList, /^src$/).on.click();
await first.dirSelect.on.click();
assert.equal(first.f.cwd.value, "/work/t/src");
assert.equal(first.picker.hidden, true);

// The name is optional: left blank, the add asks the model for one (sent as null), an explicit one is sent as typed.
assert.equal(first.f.name.attrs.required, undefined);
assert.match(first.f.name.attrs.placeholder, /blank: the model picks one in the team's theme/);
fill(first, "/work/t", first.template); first.f.name.value = "  ";
await submitAdd(first);
assert.equal(posted.at(-1)[1].name, null);
fill(first, "/work/t", first.template);
await submitAdd(first);
assert.equal(posted.at(-1)[1].name, "NewMember");

// The sub-agent allowance: none sent without entries; entries of one model add up, a blank one is dropped
// when the dialog closes, and the choice is remembered for the team.
assert.equal("offers" in posted.at(-1)[1], false);
assert.equal(first.offerSum.textContent, "not set");
let shown = 0; first.offerDialog.showModal = () => { shown++; }; first.offerDialog.close = () => first.offerDialog.on.close();
await first.offerButton.on.click();
assert.deepEqual([shown, first.offerRows.length], [1, 1]);
const enter = (r, model, count) => { r.model.value = model; r.count.value = count; r.count.on.input(); };
enter(first.offerRows[0], " Astra ", "2");
enter(addOfferRow(first), "sol", "3");
enter(addOfferRow(first), "sol", "1");
addOfferRow(first);
await button(first.offerDialog, /^done$/i).on.click();
assert.equal(first.offerRows.length, 3);
assert.equal(first.offerSum.textContent, "astra 2, sol 4");
fill(first, "/work/t", first.template);
await submitAdd(first);
assert.deepEqual(posted.at(-1)[1].offers, { astra: 2, sol: 4 });
assert.deepEqual(saved().t.offers, { astra: 2, sol: 4 });
const again = addCard(t);
assert.equal(again.offerSum.textContent, "astra 2, sol 4");
await again.offerRows[0].box.all().find(n => n.tag === "button").on.click();
assert.equal(again.offerSum.textContent, "sol 4");
enter(again.offerRows[0], "sol", "0");
assert.deepEqual([addOffers(again), again.offerSum.textContent], [{ sol: 0 }, "no sub-agents"]);
enter(again.offerRows[0], "sol", "");  // no number: the host refuses it
assert.deepEqual(addOffers(again), { sol: "" });
// The hover card says who set it: whoever added the member, the member itself, or another.
assert.deepEqual([null, "Atlas", "Venus"].map(offers_by => offersSet({ agent_key: "atlas", offers_by }, "5m ago")),
                 [", set when added 5m ago", ", set by itself 5m ago", ", set by Venus 5m ago"]);
assert.equal(offersSet({ agent_key: "atlas" }, null), "");
assert.deepEqual(["claude-opus-5-5", "claude-fable-5-2[1m]", "gpt-5.6-astra", "Gemini 4 Neon (Medium)", "opus", "gpt-4o"].map(offerModel),
                 ["opus", "fable", "astra", "neon", "opus", "gpt-4o"]);

// With no remembered directory the bridge starts at the host user's home (the empty path).
const home = addCard(team("home", "Home template"));
await home.browse.on.click();
assert.equal(calls.at(-1)[0], "term/home/dirs?path=");
assert.equal(home.dirPath.textContent, "/home/user");
})().catch(e => { console.error(e); process.exit(1); });
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestAddMemberPage(unittest.TestCase):
    def test_memory_reset_and_directory_picker(self) -> None:
        subprocess.run(["node", "-e", ADD_MEMBER_PAGE, str(PAGE)], check=True)


class TestDirectoryBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))  # /dirs refuses links; macOS: /var
        bridge = Bridge.__new__(Bridge)
        bridge.team = {"bridge_token": "bridge-secret"}
        bridge.mg = mock.Mock(host="teamhost")
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_bridge_handler(bridge))
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)
        self.tmp.cleanup()

    def get(self, path: str, token: str | None = "bridge-secret") -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            headers = {"Authorization": f"Bearer {token}"} if token else {}
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def dirs(self, path: str, token: str | None = "bridge-secret") -> tuple[int, dict]:
        return self.get("/dirs?" + urllib.parse.urlencode({"path": path}), token)

    def test_directories_only_bounded_absolute_and_no_symlinks(self) -> None:
        work = self.root / "work"
        work.mkdir()
        (work / "beta").mkdir()
        (work / "Alpha").mkdir()
        (work / "secret.txt").write_text("never return file contents", encoding="utf-8")
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "hidden").mkdir()
        (work / "escape").symlink_to(outside, target_is_directory=True)

        self.assertEqual(self.dirs(str(work), None)[0], 403)
        self.assertEqual(self.dirs(str(work), "wrong")[0], 403)
        code, res = self.dirs(str(work))
        self.assertEqual(code, 200, res)
        self.assertEqual((res["host"], res["path"], res["parent"], res["entries"], res["truncated"]),
                         ("teamhost", str(work), str(self.root), ["Alpha", "beta"], False))
        self.assertNotIn("never return file contents", json.dumps(res))
        self.assertEqual(self.dirs("work")[0], 400)
        self.assertEqual(self.dirs(str(work / "secret.txt"))[0], 400)
        self.assertEqual(self.dirs(str(work / "missing"))[0], 404)
        self.assertEqual(self.dirs(str(work / "escape"))[0], 400)

        home = self.root / "home"
        home.mkdir()
        (home / "from-home").mkdir()
        with mock.patch.dict(os.environ, {"HOME": str(home)}):
            code, res = self.dirs("")
        self.assertEqual((code, res["path"], res["entries"]), (200, str(home), ["from-home"]))

        crowded = self.root / "crowded"
        crowded.mkdir()
        for i in reversed(range(250)):
            (crowded / f"d{i:03}").mkdir()
        code, first = self.dirs(str(crowded))
        code_again, second = self.dirs(str(crowded))
        expected = [f"d{i:03}" for i in range(200)]
        self.assertEqual((code, first["entries"], first["truncated"]), (200, expected, True))
        self.assertEqual((code_again, second), (code, first))


class TestDirectoryDashboardRelay(unittest.TestCase):
    def setUp(self) -> None:
        class Dash:
            token = "page-secret"
            ui: dict = {}

            def __init__(self) -> None:
                self.calls = []

            def bridge_call(self, topic, where, fields, timeout):
                self.calls.append((topic, where, fields, timeout))
                return 200, {"path": "/work", "parent": "/", "entries": ["src"], "truncated": False}

        self.dash = Dash()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_web_handler(self.dash, frozenset(LOCAL_HOSTS)))
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]
        self.origin = f"http://localhost:{self.port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)

    def get(self, *, token: str | None = "page-secret", origin: str | None = None, host: str = "localhost",
            host_query: str = "") -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            headers = {"Host": f"{host}:{self.port}"}
            if token:
                headers["X-Dasteam-Token"] = token
            if origin:
                headers["Origin"] = origin
            conn.request("GET", f"/term/alpha/dirs?path=%2Fwork{host_query}", headers=headers)
            response = conn.getresponse()
            body = response.read()
            try:
                res = json.loads(body)
            except json.JSONDecodeError:
                res = {"error": body.decode("utf-8", "replace")}
            return response.status, res
        finally:
            conn.close()

    def test_token_host_and_origin_protect_the_relay(self) -> None:
        self.assertEqual(self.get(token=None)[0], 403)
        self.assertEqual(self.get(token="wrong")[0], 403)
        self.assertEqual(self.get(host="evil.example")[0], 403)
        self.assertEqual(self.get(origin="http://evil.example")[0], 403)
        self.assertEqual(self.dash.calls, [])
        code, res = self.get(origin=self.origin)
        self.assertEqual((code, res["entries"]), (200, ["src"]))
        self.assertEqual(self.dash.calls, [("alpha", "/dirs?path=%2Fwork", None, 30.0)])

    def test_relay_passes_the_ssh_host_with_the_same_grammar_check(self) -> None:
        code, _ = self.get(origin=self.origin, host_query="&host=dev2")
        self.assertEqual(code, 200)
        self.assertEqual(self.dash.calls[-1], ("alpha", "/dirs?path=%2Fwork&host=dev2", None, 30.0))
        count = len(self.dash.calls)
        for bad in ("a%20b", "dev2%3Bid", "-oProxyCommand%3Dx%20y", "u%40h"):
            code, res = self.get(origin=self.origin, host_query=f"&host={bad}")
            self.assertEqual(code, 400, bad)
            self.assertIn("invalid SSH host", res["error"])
        self.assertEqual(len(self.dash.calls), count)
