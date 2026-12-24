# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The dashboard's job menu: right-click (long-press) a job to change its class or cancel it, as
the owner (`[web] as`), through `queue prio` and `queue cancel`."""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.queue.cli import change_prio
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.scheduler import effective_prio
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui import web
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import VALID_QUEUE_PRIOS, Conflict, NotFound, UsageError
from cluster import git_server_toml, git_workspace

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


def _home(root: Path, owner: str | None = "Wolf") -> Path:
    home = root / "dasteam"
    home.mkdir(parents=True, exist_ok=True)
    web = '[web]\nlisten = "127.0.0.1:0"\n' + (f'as = "{owner}"\n' if owner else "")
    (home / "config.toml").write_text(web + git_server_toml(root / "git"), encoding="utf-8")
    return home


class _Jobs(unittest.TestCase):
    """A temp home whose owner is Wolf; team t with architect Priam and member Hector."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = _home(Path(self.tmp.name))
        self.ws = git_workspace(Path(self.tmp.name) / "ws")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="a", agent="Priam", topics=["t"], role="architect", status="designing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="benchmarking")
        self.store.join_session(session_id="o", agent="Aeneas", topics=["t"], status="building")

    def tearDown(self) -> None:
        self.store.close()
        self._env.stop()
        self.tmp.cleanup()

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                rc = queue_cli(["--home", str(self.home), *argv])
            except SystemExit as e:
                rc = int(e.code or 0)
        return rc, out.getvalue(), err.getvalue()

    def submit(self, who: str, label: str) -> str:
        rc, out, err = self.q("submit", "--who", who, "--team", "t", "--no-writes", "--after", "none",
                              "--cwd", str(self.ws), "--label", label, "--", "true")
        self.assertEqual(rc, 0, err)
        return out.split()[0]

    def approval_mail(self) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["t"]) if m["kind"] == "approval"]


class TestOwnerRule(_Jobs):
    """Owner rights come from the dashboard's page path only (`as_owner`, behind its token), never
    from a name: the CLI's `--who` is unverified, so naming the owner there gives ordinary rights."""

    def test_cli_naming_the_owner_gets_ordinary_rights(self) -> None:
        jid = self.submit("Hector", "suite")
        # Someone else's job: refused, as for any member who is not its submitter, manager or architect.
        rc, _, err = self.q("prio", jid, "high", "--who", "Wolf", "--reason", "the release waits")
        self.assertEqual(rc, 64)
        self.assertIn("only the job's submitter (Hector), or a manager or architect of team t", err)
        self.assertEqual(self.q("prio", jid, "low", "--who", "Wolf")[0], 64)
        self.assertEqual(self.store.get_job(jid)["prio"], "medium")
        # Its own job: a raise to high waits for the architect.
        own = self.submit("Wolf", "own")
        self.assertEqual(self.q("prio", own, "high", "--who", "Wolf", "--reason", "the release waits")[0], 0)
        job = self.store.get_job(own)
        self.assertEqual((job["prio"], job["approval"], job["approved_by"], effective_prio(job)),
                         ("high", "pending", None, "medium"))
        self.assertEqual(len(self.approval_mail()), 1)

    def test_page_path_changes_any_job_and_decides_high(self) -> None:
        jid = self.submit("Hector", "suite")
        job = change_prio(self.store, "default", job_id=jid, prio="high", who="Wolf", reason="x", as_owner=True)
        self.assertEqual((job["prio"], job["approval"], job["approved_by"], effective_prio(job)),
                         ("high", "approved", "Wolf", "high"))
        self.assertEqual([(c["by"], c["old"], c["new"]) for c in job["manifest"]["prio_changes"]], [("Wolf", "medium", "high")])
        self.assertEqual(self.approval_mail(), [])
        # Without the flag the same call is the CLI's: refused.
        with self.assertRaises(UsageError):
            change_prio(self.store, "default", job_id=jid, prio="low", who="Wolf")

    def test_others_keep_the_rule(self) -> None:
        jid = self.submit("Hector", "suite")
        # Not the submitter, no manager or architect, not the owner: refused as before.
        self.assertEqual(self.q("prio", jid, "low", "--who", "Aeneas")[0], 64)
        # The submitter's raise to high still waits for the architect.
        self.assertEqual(self.q("prio", jid, "high", "--who", "Hector", "--reason", "x")[0], 0)
        self.assertEqual(self.store.get_job(jid)["approval"], "pending")
        self.assertEqual(len(self.approval_mail()), 1)

    def test_store_errors_are_not_found_and_conflict(self) -> None:
        jid = self.submit("Hector", "suite")
        with self.assertRaises(NotFound):
            self.store.change_job_prio(job_id="none", prio="low", old="medium", by="Wolf", approval=None, approved_by=None)
        with self.assertRaises(Conflict):  # changed meanwhile
            self.store.change_job_prio(job_id=jid, prio="low", old="high", by="Wolf", approval=None, approved_by=None)
        self.store.update_job_state(job_id=jid, state="done")
        with self.assertRaises(Conflict):
            self.store.change_job_prio(job_id=jid, prio="low", old="medium", by="Wolf", approval=None, approved_by=None)

    def test_over_the_daemon(self) -> None:
        jid = self.submit("Hector", "suite")
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True).start()
        try:
            remote = RemoteStore(self.cfg, f"http://127.0.0.1:{srv.server_address[1]}")
            # The flag crosses the RPC like the other parameters (the web process checked the token).
            dash = Dashboard(remote, self.cfg, interval_s=0.25)
            self.assertEqual(dash.change_job_prio(job_id=jid, prio="high")["approval"], "approved")
            self.assertEqual(self.approval_mail(), [])
            with self.assertRaises(UsageError):  # without it, over the RPC too: ordinary rights
                remote.change_job_prio(job_id=jid, prio="low", old="high", by="Wolf", approval=None, approved_by=None)
            with self.assertRaises(Conflict):
                dash.change_job_prio(job_id=jid, prio="high")
            with self.assertRaises(NotFound):
                dash.cancel_job(job_id="none")
        finally:
            srv.shutdown()
            srv.server_close()


class TestJobMenuEndpoints(_Jobs):
    def setUp(self) -> None:
        super().setUp()
        self.dash = Dashboard(self.store, self.cfg, interval_s=0.25)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash, LOCAL_HOSTS))
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.serving = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.serving.start()
        self.dash.start()
        self.dash.next_payload(0, 5.0)
        self.token = self.snapshot()["token"]
        self.origin = f"http://localhost:{self.port}"

    def tearDown(self) -> None:
        self.dash.close()  # waits for the refresh in progress, which reads the home
        self.server.shutdown()
        self.server.server_close()
        self.serving.join()
        super().tearDown()

    def snapshot(self) -> dict:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", "/api/snapshot", headers={"Host": f"localhost:{self.port}"})
            return json.loads(conn.getresponse().read())
        finally:
            conn.close()

    def post(self, path: str, body: object, token: str | None = "", origin: str | None = "") -> tuple[int, dict]:
        """As the page sends it: its token and its own Origin (by default)."""
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = {"Host": f"localhost:{self.port}", "Content-Type": "application/json"}
        token = self.token if token == "" else token
        origin = self.origin if origin == "" else origin
        if token is not None:
            headers["X-Dasteam-Token"] = token
        if origin is not None:
            headers["Origin"] = origin
        try:
            conn.request("POST", path, body=json.dumps(body), headers=headers)
            r = conn.getresponse()
            return r.status, json.loads(r.read() or b"{}")
        finally:
            conn.close()

    def wait_for(self, pred) -> dict:
        deadline = time.monotonic() + 10.0
        version = self.dash.version
        while True:
            snap = self.snapshot()
            if pred(snap):
                return snap
            self.assertLess(time.monotonic(), deadline, "the page never showed it")
            version, _ = self.dash.next_payload(version, 5.0)

    def job_row(self, snap: dict, jid: str) -> dict | None:
        return next((j for j in snap["jobs"] if j["id"] == jid), None)

    def test_prio_moves_the_class_and_records_the_owner(self) -> None:
        jid = self.submit("Hector", "suite")
        status, res = self.post("/api/jobs/prio", {"id": jid, "prio": "low"})
        self.assertEqual((status, res["id"], res["prio"], res["approval"]), (200, jid, "low", None))
        change = self.store.get_job(jid)["manifest"]["prio_changes"][-1]
        self.assertEqual((change["by"], change["old"], change["new"]), ("Wolf", "medium", "low"))
        self.wait_for(lambda s: (self.job_row(s, jid) or {}).get("prio") == "low")

    def test_high_needs_no_architect_approval_for_the_owner(self) -> None:
        jid = self.submit("Hector", "suite")
        status, res = self.post("/api/jobs/prio", {"id": jid, "prio": "high"})
        self.assertEqual((status, res["prio"], res["approval"], res["approved_by"]), (200, "high", "approved", "Wolf"))
        job = self.store.get_job(jid)
        self.assertEqual(effective_prio(job), "high")
        self.assertEqual(job["manifest"]["reasons"], {"high": web.OWNER_HIGH_REASON})
        self.assertEqual(self.approval_mail(), [])
        self.wait_for(lambda s: (self.job_row(s, jid) or {}).get("eff_prio") == "high")

    def test_cancel(self) -> None:
        jid = self.submit("Hector", "suite")
        status, res = self.post("/api/jobs/cancel", {"id": jid})
        self.assertEqual((status, res["job_id"], res["requested"], res["label"]), (200, jid, True, "suite"))
        self.assertTrue(self.store.get_job(jid)["cancel_requested"])
        self.wait_for(lambda s: (self.job_row(s, jid) or {}).get("cancel_requested") is True)

    def test_token_and_origin(self) -> None:
        jid = self.submit("Hector", "suite")
        for path, body in (("/api/jobs/prio", {"id": jid, "prio": "low"}), ("/api/jobs/cancel", {"id": jid})):
            with self.subTest(path=path):
                self.assertEqual(self.post(path, body, token=None)[0], 403)
                self.assertEqual(self.post(path, body, token="stale")[0], 403)
                self.assertEqual(self.post(path, body, origin="https://evil.example")[0], 403)
        job = self.store.get_job(jid)
        self.assertEqual((job["prio"], job["cancel_requested"]), ("medium", False))

    def test_bad_requests(self) -> None:
        jid = self.submit("Hector", "suite")
        for path in ("/api/jobs/prio", "/api/jobs/cancel"):
            with self.subTest(path=path):
                self.assertEqual(self.post(path, {"id": "0000-000000-none", "prio": "low"})[0], 404)
                for invalid in (7, None, "", "x" * 201, [jid]):
                    self.assertEqual(self.post(path, {"id": invalid, "prio": "low"})[0], 400)
                self.assertEqual(self.post(path, [jid])[0], 400)
        self.assertEqual(self.post("/api/jobs/prio", {"id": jid, "prio": "urgent"})[0], 400)
        self.assertEqual(self.post("/api/jobs/prio", {"id": jid})[0], 400)
        self.assertEqual(self.post("/api/jobs/prio", {"id": jid, "prio": "medium"})[0], 409)  # medium already
        self.assertEqual(self.store.get_job(jid)["manifest"].get("prio_changes"), None)

    def test_finished_job_is_a_conflict(self) -> None:
        jid = self.submit("Hector", "suite")
        self.store.update_job_state(job_id=jid, state="done")
        status, res = self.post("/api/jobs/prio", {"id": jid, "prio": "low"})
        self.assertEqual(status, 409)
        self.assertIn("done", res["error"])
        status, res = self.post("/api/jobs/cancel", {"id": jid})
        self.assertEqual(status, 409)
        self.assertFalse(self.store.get_job(jid)["cancel_requested"])

    def test_needs_an_owner_name(self) -> None:
        jid = self.submit("Hector", "suite")
        self.dash.ui["as"] = None
        for path in ("/api/jobs/prio", "/api/jobs/cancel"):
            status, err = self.post(path, {"id": jid, "prio": "low"})
            self.assertEqual(status, 400)
            self.assertIn("[web] as", err["error"])


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestJobMenuPage(unittest.TestCase):
    def node(self, script: str, *args: str) -> None:
        subprocess.run(["node", "-e", script, str(PAGE), *args], check=True)

    def test_items_confirm_and_offer(self) -> None:
        self.node(r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const fn = name => eval(page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0] + "\n" + name);
const PRIO = eval("(" + page.match(/^const PRIO = (.*);$/m)[1] + ")");
// The classes are those `queue prio` accepts.
assert.deepEqual(Object.keys(PRIO), JSON.parse(process.argv[2]));
const el = (tag, attrs, ...kids) => ({tag, attrs: attrs || {}, kids: kids.flat(Infinity).filter(k => k != null)});
const all = n => [n, ...(n.kids || []).flatMap(k => typeof k === "object" ? all(k) : [])];
const words = n => all(n).flatMap(x => [x.attrs && x.attrs.text, ...(x.kids || []).filter(k => typeof k === "string")]).filter(Boolean).join(" ");
const items = fn("jobMenuItems"), offered = fn("jobMenuOffered");
const job = {id: "1215-101010-ab12", label: "verify suite", prio: "medium", state: "queued"};
const acts = [];
const act = (kind, prio) => acts.push([kind, prio]);
// The menu: the job, Priority with each class (the current one marked, not offered again), Cancel job...
let nodes = items(job, {confirm: false, pending: false, error: ""}, act).flat().filter(n => n != null).flatMap(all);
const prios = nodes.filter(n => n.attrs.role === "menuitemradio");
assert.deepEqual(prios.map(n => [n.attrs["data-key"], n.attrs["aria-checked"], Boolean(n.attrs.disabled)]),
                 [["high", "false", false], ["medium", "true", true], ["low", "false", false]]);
assert.deepEqual(prios.map(n => all(n).find(x => x.attrs.class === "jmmark").attrs.text), ["", "✓", ""]);
prios[0].attrs.onclick(); prios[2].attrs.onclick();
const cancel = nodes.find(n => n.attrs["data-key"] === "confirm");
assert.equal(cancel.attrs.text, "Cancel job…");
cancel.attrs.onclick();
assert.deepEqual(acts, [["prio", "high"], ["prio", "low"], ["confirm", undefined]]);
assert.ok(nodes.some(n => n.attrs.text === "1215-101010-ab12 · verify suite"));
assert.ok(nodes.some(n => n.attrs.text === "Priority"));
assert.ok(!nodes.some(n => n.attrs.class === "jmerr"));
// The confirmation names the job and its label: Cancel job, or Keep.
const confirm = items(job, {confirm: true, pending: false, error: ""}, act).flat().filter(n => n != null);
assert.equal(confirm[0].attrs.text, "Cancel job 1215-101010-ab12 (verify suite)?");
const buttons = confirm.flatMap(all).filter(n => n.tag === "button");
assert.deepEqual(buttons.map(n => [n.attrs.text, n.attrs["data-key"]]), [["Cancel job", "cancel"], ["Keep", "keep"]]);
// An error shows in the menu's own line; while a request runs, nothing is offered twice.
const failed = items(job, {confirm: false, pending: false, error: "Could not change its class. job 1 is done"}, act).flat().filter(n => n != null);
assert.equal(failed.at(-1).attrs.class, "jmerr");
assert.equal(failed.at(-1).attrs.role, "alert");
const busy = items(job, {confirm: true, pending: true, error: ""}, act).flat().filter(n => n != null).flatMap(all);
assert.ok(busy.filter(n => n.tag === "button").every(n => n.attrs.disabled));
assert.ok(busy.some(n => n.attrs.text === "Cancelling…"));
// Offered for a queued or running job, to a page that acts as someone; never for an ended one.
const s = {token: "t", ui: {as: "Wolf"}};
assert.equal(offered(job, s), true);
assert.equal(offered({...job, state: "running"}, s), true);
for (const state of ["done", "failed", "cancelled"]) assert.equal(offered({...job, state}, s), false, state);
assert.equal(offered(job, {token: "t", ui: {as: null}}), false);
assert.equal(offered(null, s), false);
""", json.dumps(list(VALID_QUEUE_PRIOS)))

    def test_long_press_and_closing(self) -> None:
        self.node(r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const src = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const [LONG_PRESS_MS, PRESS_SLOP_PX] = page.match(/^const LONG_PRESS_MS = (\d+), PRESS_SLOP_PX = (\d+);$/m).slice(1).map(Number);
// A fake clock, rows and the snapshot.
let now = 0, timers = [];
const setTimeout = (f, ms) => { const t = {f, at: now + ms}; timers.push(t); return t; };
const clearTimeout = t => { timers = timers.filter(x => x !== t); };
const tick = ms => { now += ms; for (const t of timers.filter(x => x.at <= now)) { clearTimeout(t); t.f(); } };
const row = id => ({dataset: {job: id}});
const target = r => ({closest: sel => sel === "tr[data-job]" ? r : null});
let snap = {token: "t", ui: {as: "Wolf"}, jobs: [{id: "j1", label: "suite", prio: "medium", state: "running"},
                                                 {id: "j2", label: "old", prio: "low", state: "done"}]};
const opened = [];
const box = {classList: {on: false, remove() { this.on = false; }}, replaceChildren() {}, contains: () => false};
const document = {activeElement: null};
const jobMenu = {box, id: null, press: null};
const openJobMenu = (j, x, y) => {  // as the page's: only where offered
  if (!jobMenuOffered(j, snap)) return false;
  opened.push([j.id, x, y]); jobMenu.id = j.id; box.classList.on = true; return true;
};
eval([src("jobMenuOffered"), src("jobAt"), src("jobPressStart"), src("jobPressMove"), src("jobPressEnd"), src("closeJobMenu"),
      src("jobContextMenu")].join("\n"));
const touch = (r, x, y, n = 1) => ({target: target(r), touches: Array.from({length: n}, () => ({clientX: x, clientY: y}))});
const lift = () => { const ev = {cancelable: true, prevented: false, preventDefault() { this.prevented = true; }}; jobPressEnd(ev); return ev; };
// Held still for LONG_PRESS_MS (the narrow layout's path): the menu opens at the finger, and the
// lift is not also a tap on the row.
jobPressStart(touch(row("j1"), 40, 300));
tick(LONG_PRESS_MS - 1);
assert.deepEqual(opened, []);
tick(1);
assert.deepEqual(opened, [["j1", 40, 300]]);
assert.equal(lift().prevented, true);
// Lifted early (a tap): no menu, and the tap stays a tap (the row opens as before).
closeJobMenu(); opened.length = 0;
jobPressStart(touch(row("j1"), 40, 300));
tick(200);
assert.equal(lift().prevented, false);
tick(1000);
assert.deepEqual(opened, []);
// Moved past the slop (a scroll): no menu; a small wobble does not cancel it.
jobPressStart(touch(row("j1"), 40, 300));
jobPressMove(touch(row("j1"), 44, 303));
jobPressMove(touch(row("j1"), 40, 300 + PRESS_SLOP_PX + 1));
tick(1000);
assert.deepEqual(opened, []);
// Two fingers (a pinch), an ended job, or no row: no menu.
jobPressStart(touch(row("j1"), 40, 300, 2));
jobPressStart(touch(row("j2"), 40, 300));
jobPressStart(touch(null, 40, 300));
tick(1000);
assert.deepEqual(opened, []);
assert.equal(timers.length, 0);
// Right-click: the menu at the pointer instead of the browser's; on an ended job the browser's.
const click = (r, x, y) => ({target: target(r), clientX: x, clientY: y, prevented: false, preventDefault() { this.prevented = true; }});
const ev = click(row("j1"), 500, 120);
jobContextMenu(ev);
assert.equal(ev.prevented, true);
assert.deepEqual(opened, [["j1", 500, 120]]);
const ended = click(row("j2"), 500, 120);
jobContextMenu(ended);
assert.equal(ended.prevented, false);
assert.equal(jobMenu.id, null);  // and the open menu closed
assert.equal(box.classList.on, false);
// Escape dismisses machine details first, then the job menu on a second press.
const card = {key: "machine:default:worker"}, hideCard = () => { card.key = null; }, dsheet = {hidden: true};
const escape = eval(page.match(/document\.addEventListener\("keydown", (e => \{\s+if \(e\.key === "Escape"\).*?^\})\);/ms)[1]);
openJobMenu(snap.jobs[0], 500, 120);
escape({key: "Escape"});
assert.equal(card.key, null);
assert.equal(jobMenu.id, "j1");
assert.equal(box.classList.on, true);
escape({key: "Escape"});
assert.equal(jobMenu.id, null);
assert.equal(box.classList.on, false);
// A click outside (a click inside stays in the menu), scroll and resize.
assert.ok(page.includes('document.addEventListener("click", () => closeJobMenu());'));
assert.ok(page.includes('jobMenu.box.addEventListener("click", ev => ev.stopPropagation());'));
assert.ok(page.includes('window.addEventListener("scroll", () => closeJobMenu(), true);'));
assert.ok(page.includes('window.addEventListener("resize", () => closeJobMenu());'));
// The touch handlers are on the job list once (delegated), passive but the lift.
assert.ok(page.includes('jobsBox.addEventListener("touchstart", jobPressStart, { passive: true });'));
assert.ok(page.includes('jobsBox.addEventListener("touchmove", jobPressMove, { passive: true });'));
assert.ok(page.includes('document.addEventListener("contextmenu", jobContextMenu);'));
// The rows keep their click (open the job's details) and carry their job for the menu.
assert.ok(page.includes('el("tr", { class: "row click job", "data-job": j.id, onclick: toggle }'));
assert.ok(page.includes('el("tr", { class: "click joblabel", "data-job": j.id, onclick: toggle }'));
""")

    def test_both_widths(self) -> None:
        self.node(r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const place = eval(page.match(/^function jobMenuPlace\(.*?^}/ms)[0] + "\njobMenuPlace");
const inside = ([l, t], w, h, vw, vh) => l >= 8 && t >= 8 && l + w <= vw - 8 && t + h <= vh - 8;
// Desktop: at the pointer; near the right or bottom edge, left of or above it.
assert.deepEqual(place(100, 100, 210, 180, 1280, 800), [100, 100]);
assert.deepEqual(place(1200, 700, 210, 180, 1280, 800), [990, 520]);
// Phone (narrow layout): a wider menu still fits whole, wherever the finger is.
for (const [x, y] of [[10, 10], [200, 400], [370, 660], [0, 667]]) {
  assert.ok(inside(place(x, y, 240, 260, 375, 667), 240, 260, 375, 667), `${x},${y}`);
}
// One menu element; the narrow layout's query (the page's) gives it larger touch targets.
assert.equal(page.match(/id="jobmenu"/g).length, 1);
assert.ok(page.includes('<div id="jobmenu" role="menu" aria-label="job"></div>'));
const query = page.match(/const narrowQuery = .*?matchMedia\("([^"]+)"\)/)[1];
const blocks = page.split("@media " + query + " {").slice(1).map(b => b.slice(0, b.indexOf("\n}\n")));
assert.ok(blocks.some(b => /#jobmenu button \{ padding: 10px 14px; \}/.test(b)), "narrow #jobmenu rules");
// On a touch screen a long-press on a job does not select or call out its text.
const touch = page.slice(page.indexOf("@media (hover: none) {"));
assert.ok(/table\.jobs tr\[data-job\] \{ -webkit-touch-callout: none;/.test(touch.slice(0, touch.indexOf("\n}\n"))));
assert.ok(page.includes('fetch(kind === "cancel" ? "api/jobs/cancel" : "api/jobs/prio"'));
""")


if __name__ == "__main__":
    unittest.main()
