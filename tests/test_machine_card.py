# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The machine chips of the dashboard's queue header and their cards: what the snapshot carries
for each host (local and remote, online and offline), the last hour of load each card draws
(`MachineSeries`, a bounded ring buffer in the web process), and the page's chip and card."""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from dasteam.config import load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.manifest import single_shard_manifest
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import OFFLINE_SHOWN_S, MachineSeries, collect
from dasteam.tui.top import Style, _format_workers_line
from dasteam.tui.web import Dashboard

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


def _sampler() -> SimpleNamespace:
    m = HostMetrics(8, 8.0, 0.0, 100.0, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)
    return SimpleNamespace(sample=lambda interval_s=0.0: m)


class TestMachineDetails(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def job(self, job_id: str, hosts: list[str], *, queue_name: str = "default") -> None:
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        manifest["shards"] = [{**manifest["shards"][0], "id": f"s{i}"} for i in range(len(hosts))]
        self.store.submit_job(job_id=job_id, queue_name=queue_name, who="Priam", team="t1", prio="medium",
                              label=f"label-{job_id}", manifest=manifest)
        self.store.update_job_state(job_id=job_id, state="running", shards=[
            {"shard_id": f"s{i}", "state": "running", "started_at": time.time(),
             "attempt_host": f"worker:{h}"} for i, h in enumerate(hosts)])

    def heartbeat(self, name: str, age_s: float, **state: object) -> None:
        self.store.set_queue_meta("default", worker_state_key(name), {"name": name, "t": time.time() - age_s, **state})
        if age_s:  # the store stamps the row now; age it as a worker that stopped then
            with self.store._tx(write=True) as conn:
                conn.execute("UPDATE queue_meta SET updated_at = ? WHERE queue_name = ? AND key = ?",
                             (time.time() - age_s, "default", worker_state_key(name)))

    def tick(self, age_s: float = 0.0, **workers: dict) -> float:
        t = time.time() - age_s
        self.store.set_queue_meta("default", "last_tick", {
            "t": t,
            "job_cpu_by_host": {"j-split": {"moderato": 1.5}},
            "job_mem_gib": {"j-split": 5.0},
            "workers": workers,
        })
        return t

    def test_machine_details(self) -> None:
        self.job("j-split", ["moderato"])
        self.heartbeat("moderato", 2.0, host="mod.example", cores_effective=16.0, swap_out_mib_s=1.25, throttled_cores=0.75,
                       queue_priv_gib=1.5, mem_headroom_gib=17.0, containment="podman",
                       disk_free_bytes=412 * 2**30, disk_total_bytes=1888 * 2**30, disk_summary="412g/1.8t free",
                       commit="abc123", checkouts={"ready": 1, "checkouts": 3, "limit": 8, "url": "private"},
                       capabilities={"probes": {"lean": "x", "cargo": "y"}, "has": ["lean"], "absent": {"cargo": "not found"}},
                       units={"u1": {"job_id": "j-split", "shard_id": "s2", "alive": True, "mem_gib": 1.5}})
        self.heartbeat("gone", 600.0, host="gone.example", cores_effective=4.0, containment="none",
                       capabilities={"probes": {}, "has": ["lean"], "absent": {}}, mem_avail_gib=9.0, backpressure="swap_out",
                       queue_priv_gib=7.0, mem_headroom_gib=2.0,
                       units={"u2": {"job_id": "j-split", "shard_id": "s9", "alive": True, "mem_gib": 7.0}})
        self.heartbeat("ancient", OFFLINE_SHOWN_S + 60.0, host="old.example")
        self.heartbeat("fresh", 0.0, host="new.example")  # its dispatcher has not counted it yet
        self.tick(moderato={"running": 1, "cpu_meas": 1.5, "cpu_used": 1.0, "cpu_budget": 12.0, "mem_avail_gib": 20.0,
                                "avail_room_gib": 18.0, "containment": "podman", "backpressure": None,
                                "exclusive": True, "draining": False, "capabilities": ["lean"]})
        workers = collect(self.store, self.cfg, _sampler())["queue"]["workers"]
        self.assertEqual([(w["name"], w["online"]) for w in workers], [("gone", False), ("moderato", True)])
        gone, moderato = workers
        self.assertEqual(moderato["commit"], "abc123")
        self.assertEqual(moderato["checkouts"], {"ready": 1, "checkouts": 3, "limit": 8})
        # An online worker: the dispatcher's view with what its heartbeat adds.
        self.assertEqual({k: moderato.get(k) for k in ("host", "cores_effective", "swap_out_mib_s", "throttled_cores",
                                                       "queue_priv_gib", "mem_headroom_gib",
                                                       "capabilities", "capabilities_absent", "cpu_meas", "exclusive")},
                         {"host": "mod.example", "cores_effective": 16.0, "swap_out_mib_s": 1.25, "throttled_cores": 0.75,
                          "queue_priv_gib": 1.5, "mem_headroom_gib": 17.0,
                          "capabilities": ["lean"], "capabilities_absent": {"cargo": "not found"}, "cpu_meas": 1.5,
                          "exclusive": True})
        # Free disk reaches the page as bytes (it formats one figure itself), beside the summary text.
        self.assertEqual((moderato["disk_free_bytes"], moderato["disk_total_bytes"], moderato["disk_summary"]),
                         (412 * 2**30, 1888 * 2**30, "412g/1.8t free"))
        self.assertAlmostEqual(moderato["seen_t"], time.time() - 2.0, delta=5.0)
        self.assertEqual(moderato["jobs"], [{"id": "j-split", "label": "label-j-split", "shards": 1, "cores": 1.5, "mem_gib": 1.5}])
        # Offline: when it was last heard from and what does not change between heartbeats; no live values.
        self.assertEqual(gone, {"name": "gone", "queue": "default", "host": "gone.example", "containment": "none", "cores_effective": 4.0, "capabilities": ["lean"], "online": False,
                                "seen_t": gone["seen_t"]})
        self.assertAlmostEqual(gone["seen_t"], time.time() - 600.0, delta=5.0)

    def test_snapshot_collects_metrics_and_workers_from_a_jobs_queue(self) -> None:
        self.job("j-other-queue", ["presto"], queue_name="other")
        self.store.set_queue_meta("other", "last_tick", {
            "t": time.time(),
            "job_cpu_by_host": {"j-other-queue": {"presto": 1.5}},
            "job_mem_gib": {"j-other-queue": 5.0},
            "workers": {"presto": {"running": 1, "cpu_meas": 1.5}},
        })

        snap = collect(self.store, self.cfg, _sampler())
        [job] = snap["jobs"]
        self.assertEqual((job["cpu_cores"], job["mem_gib"]), (1.5, 5.0))
        [worker] = snap["queue"]["workers"]
        self.assertEqual((worker["queue"], worker["name"]), ("other", "presto"))
        self.assertEqual([row["id"] for row in worker["jobs"]], ["j-other-queue"])

    def test_archived_topics_are_in_the_snapshot_and_their_mail_stays(self) -> None:
        for topic in ("old", "live"):
            self.store.create_topic(topic)
            self.store.send_message(topic=topic, sender="Priam", to=["Hector"], kind="note", body="x")
        self.assertEqual(collect(self.store, self.cfg, _sampler())["archived_topics"], [])
        self.store.archive_topic("old")
        snap = collect(self.store, self.cfg, _sampler())
        self.assertEqual(snap["archived_topics"], ["old"])
        self.assertEqual({m["topic"] for m in snap["messages"]}, {"old", "live"})

    def test_unknown_values_are_absent(self) -> None:
        # A worker the dispatcher lists without a heartbeat row (an older worker, a test): nothing the
        # row would add is invented.
        self.tick(lento={"running": 0, "cpu_budget": 4.0})
        [lento] = collect(self.store, self.cfg, _sampler())["queue"]["workers"]
        for k in ("cores_effective", "swap_out_mib_s"):
            self.assertNotIn(k, lento)
        for k in ("host", "throttled_cores", "capabilities_absent", "cpu_meas", "mem_avail_gib", "capabilities",
                  "queue_priv_gib", "mem_headroom_gib"):
            self.assertNotIn(k, lento)
        self.assertEqual((lento["online"], lento["seen_t"], lento["jobs"]), (True, None, []))

    def test_terminal_marks_offline_hosts(self) -> None:
        line = _format_workers_line([{"name": "presto", "running": 0, "cpu_meas": 0.0, "cpu_budget": 6.0},
                                     {"name": "gone", "online": False}], Style())
        self.assertEqual(line, "  workers: @presto 0r 0.0/6.0c | @gone offline")

    def test_the_dashboard_publishes_the_series(self) -> None:
        self.tick(moderato={"running": 0, "cpu_meas": 1.0, "cpu_budget": 4.0, "mem_avail_gib": 10.0})
        dash = Dashboard(self.store, self.cfg, interval_s=0.25)
        dash.sampler = _sampler()
        dash.refresh()
        sent = json.loads(dash.sections["machine_series"])
        self.assertEqual((sent["slots"], sent["step_s"], sent["machines"]), (MachineSeries.SLOTS, MachineSeries.STEP_S, {}))
        self.assertLessEqual(sent["since"], time.time())


class TestMachineSeries(unittest.TestCase):
    STEP = MachineSeries.STEP_S

    def m(self, name: str, cpu: float | None, mem: float | None, online: bool = True, swap: float | None = None) -> dict:
        return {"name": name, "queue": "q", "online": online, "cpu_meas": cpu, "mem_avail_gib": mem, "swap_out_mib_s": swap}

    def test_one_point_per_step_the_mean_of_its_samples(self) -> None:
        t0 = 1000 * self.STEP
        s = MachineSeries(t0)
        out = s.add(t0 + 1, [self.m("a", 1.0, 10.0)])
        self.assertEqual(out["machines"], {})  # only ended steps are published
        same = s.add(t0 + 2, [self.m("a", 3.0, None)])
        self.assertIs(same, out)  # unchanged within a step: the page receives nothing new
        out = s.add(t0 + self.STEP, [self.m("a", 5.0, 30.0), self.m("off", 9.0, 9.0, online=False)])
        self.assertEqual(out["machines"], {"q": {"a": {"cpu": [2.0], "mem": [10.0], "swap": [None]}}})
        out = s.add(t0 + 2 * self.STEP, [self.m("a", None, None, swap=50.0), self.m("a", None, None, swap=150.0)])
        out = s.add(t0 + self.STEP, [self.m("a", 5.0, 30.0), self.m("off", 9.0, 9.0, online=False)])
        self.assertEqual((out["end_t"], out["since"]), (t0 + self.STEP, t0))
        # A step without samples of a machine is a gap; a value it never had is None.
        out = s.add(t0 + 3 * self.STEP, [self.m("a", None, 20.0)])
        self.assertEqual(out["machines"]["q"]["a"], {"cpu": [2.0, 5.0, None], "mem": [10.0, 30.0, None], "swap": [None, None, 100.0]})
        out = s.add(t0 + 4 * self.STEP, [])
        self.assertEqual(out["machines"]["q"]["a"], {"cpu": [2.0, 5.0, None, None], "mem": [10.0, 30.0, None, 20.0], "swap": [None, None, 100.0, None]})

    def test_bounded_ordered_and_dropped_after_an_hour(self) -> None:
        t0 = 1000 * self.STEP
        s = MachineSeries(t0)
        n = MachineSeries.SLOTS + 30
        for i in range(n):
            out = s.add(t0 + i * self.STEP, [self.m("a", float(i), float(i))])
        cpu = out["machines"]["q"]["a"]["cpu"]
        self.assertEqual(len(cpu), MachineSeries.SLOTS)
        self.assertEqual(cpu, [float(i) for i in range(n - 1 - MachineSeries.SLOTS, n - 1)])  # oldest first, up to now
        self.assertEqual(len(s._ring[("q", "a")]), MachineSeries.SLOTS)
        out = s.add(t0 + (n + MachineSeries.SLOTS) * self.STEP, [])
        self.assertEqual(out["machines"], {})
        self.assertEqual(s._ring, {})


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestMachineCardPage(unittest.TestCase):
    def test_shared_machine_entry_details_and_history(self) -> None:
        t = 100000.0
        series = {"step": 0, "step_s": 30.0, "slots": 120, "end_t": t, "since": t - 300.0,
                  "machines": {"default": {"presto": {"cpu": [1.0, 2.0, None, 3.0, 4.0], "mem": [40.0, 39.0, None, 38.0, 37.0], "swap": [1024.0, 2048.0]}}}}
        workers = [
            {"name": "presto", "queue": "default", "online": True, "seen_t": t - 3, "running": 2, "cpu_meas": 2.5,
             "cpu_used": 3.0, "cpu_budget": 6.0, "cores_effective": 8.0, "mem_avail_gib": 40.0, "avail_room_gib": 32.0,
             "swap_out_mib_s": 0.5, "containment": "cgroup", "backpressure": "reclaim", "backpressure_glyph": "▤",
             "backpressure_words": "memory reclaim", "exclusive": False, "draining": True, "capabilities": ["lean", "cargo"],
             "queue_priv_gib": 3.5, "mem_headroom_gib": 20.0,
             "jobs": [{"id": "j-split", "label": "build", "shards": 2, "cores": 2.5, "mem_gib": 3.5}]},
            {"name": "lento", "queue": "default", "online": True, "seen_t": None, "running": 0, "cpu_budget": 4.0,
             "capabilities": None, "jobs": [], "queue_priv_gib": 1.5, "mem_headroom_gib": 10.0},
            {"name": "gone", "queue": "default", "online": False, "seen_t": t - 600, "host": "gone.example",
             "containment": "none", "capabilities": []},
        ]
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const snap = JSON.parse(process.argv[2]);
// A small DOM: elements with attributes, children, text, classes and listeners.
class N { constructor(tag) { this.nodeType = 1; this.tag = tag; this.attrs = {}; this.children = []; this.className = ""; this.dataset = {}; this._text = null; this.on = {}; this.style = {}; this.isConnected = true; }
  setAttribute(k, v) { this.attrs[k] = String(v); } addEventListener(k, f) { (this.on[k] = this.on[k] || []).push(f); }
  fire(k) { const ev = { currentTarget: this, target: this, stopPropagation() {} }; for (const f of this.on[k] || []) f(ev); }
  append(...ks) { for (const k of ks) this.children.push(k); } replaceChildren(...ks) { this.children = []; this.append(...ks); }
  set textContent(t) { this._text = t; this.children = []; }
  get textContent() { return this._text != null ? this._text : this.children.map(c => c.nodeType ? c.textContent : c.text).join(""); }
  get classList() { const n = this, has = c => n.className.split(" ").includes(c);
    return { contains: has, add: c => { if (!has(c)) n.className = (n.className + " " + c).trim(); },
             remove: c => { n.className = n.className.split(" ").filter(x => x !== c).join(" "); } }; }
  contains(x) { return this.all().includes(x); } closest() { return null; }
  getBoundingClientRect() { return { left: 0, top: 0, bottom: 10 }; } get offsetWidth() { return 100; } get offsetHeight() { return 100; }
  all() { return [this, ...this.children.filter(c => c.nodeType).flatMap(c => c.all())]; } }
const box = new N("div");
const document = { createElement: t => new N(t), createElementNS: (ns, t) => new N(t), createTextNode: t => ({ nodeType: 3, text: String(t), textContent: String(t), attrs: {}, className: "", all() { return [this]; } }),
  getElementById: id => id === "card" ? box : null, addEventListener() {}, querySelectorAll: () => [] };
const window = { matchMedia: () => ({ matches: false }), addEventListener() {}, innerWidth: 1200, innerHeight: 800 };
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const cardCode = page.slice(page.indexOf("// Hover cards (desktop)"), page.indexOf("function when(ts)"));
const machineCode = page.slice(page.indexOf("function workerChip("), page.indexOf("function renderJobs("));
snap.host.machine_name = "presto";
eval([fn("el"), fn("valueToken"), fn("nameToken"), fn("age"), page.match(/^const gib = .*$/m)[0], page.match(/^const cores = .*$/m)[0], cardCode, fn("machineMemoryParts"), machineCode,
      "globalThis.api = { chips: () => snap.queue.workers.map(workerChip), show: w => { box.replaceChildren(...[machineCard(w)].flat(9).filter(k => k != null)); } }"].join("\n"));
const rows = () => { const n = box.all(); const dt = n.filter(x => x.tag === "dt").map(x => x.textContent);
  const dd = n.filter(x => x.tag === "dd").map(x => x.textContent); return Object.fromEntries(dt.map((k, i) => [k, dd[i]])); };
const memoryPartsOf = n => n.all().filter(x => x.className.split(" ").includes("wmem"))
  .flatMap(w => w.children.map(c => c.className.split(" ").includes("mfree")
    ? c.children[0].textContent : c.textContent));
const [presto, lento, gone] = api.chips();
// The chip: no capability marker, in its text or its tooltip.
for (const c of [presto, lento, gone]) {
  assert.ok(!/⚙/.test(c.textContent), c.textContent);
  assert.ok(!/lean|cargo|probing|capabilit/.test(c.textContent + (c.attrs.title || "")), c.attrs.title);
}
assert.ok(presto.textContent.startsWith("@presto"), presto.textContent);
assert.equal(gone.textContent, "@gone");
api.show(snap.queue.workers[0]);
const r = rows();
assert.deepEqual(r, {
  "Machine": "worker", "Heartbeat": "3s ago", "Containment": "cgroup", "Capabilities": "lean, cargo",
  "CPU budget": "6.0c", "CPU limit": "8.0c (its cores)", "Queue CPU now": "2.5c measured · 3.0c counted",
  "Memory available": "40G · room 32G", "Backpressure": "▤ memory reclaim (reclaim)", "Queue shards": "3.5G",
  "Exclusive": "draining for a waiting exclusive shard", "Running": "2 shards" });
assert.deepEqual(memoryPartsOf(box), ["Free 20G"]);
assert.ok(!("Swap out (average)" in r), "swap appears only in the compact measurement line");
const free = box.all().find(n => n.className.split(" ").includes("mfree"));
assert.equal(free.children[0].textContent, "Free 20G");
assert.equal(free.all().filter(n => n.tag === "svg").length, 1, "the Free value has exactly one nested history curve");
const text = box.textContent;
assert.ok(text.includes("j-split") && text.includes("build · 2 shards · 2.5c · 3.5G"), text);
  // The compact CPU and free-memory histories share the 30-second steps.
const titles = box.all().filter(n => n.attrs.title).map(n => n.attrs.title);
assert.ok(titles.includes("presto: queue CPU, last hour, 30 s steps") && titles.includes("presto: free memory, last hour, 30 s steps"), JSON.stringify(titles));
const lines = box.all().filter(n => n.tag === "polyline");
assert.equal(lines.length, 2);  // one compact CPU and one compact free-memory history
const xs = lines[0].attrs.points.split(" ").map(p => Number(p.split(",")[0]));
assert.ok(Math.abs(xs[xs.length - 1] - 84) < 0.01, lines[0].attrs.points);
const x0 = Number(lines[0].attrs.points.split(",")[0]);
assert.ok(x0 > 80, lines[0].attrs.points);
api.show(snap.queue.workers[1]);
// Only known partial metrics, with unknown resources and intervals omitted.
assert.deepEqual(rows(), { "Machine": "worker", "Capabilities": "probing", "Queue shards": "1.5G", "CPU budget": "4.0c", "Backpressure": "none",
                             "Exclusive": "no", "Running": "0 shards" });
assert.deepEqual(memoryPartsOf(box), ["Free 10G"]);
assert.ok(!box.textContent.includes("Rest"), box.textContent);
assert.ok(!/undefined|NaN|null/.test(box.textContent), box.textContent);
assert.equal(box.all().filter(n => n.tag === "svg").length, 0, "missing intervals do not produce curves");
// Offline keeps identity, capabilities and heartbeat age, without current measurements.
api.show(snap.queue.workers[2]);
assert.deepEqual(rows(), { "Machine": "worker on gone.example", "Last heartbeat": "10m ago", "Containment": "none",
                             "Capabilities": "none" });
assert.ok(box.textContent.startsWith("@gone offline"), box.textContent);
"""
        # The header's memory: 64G = shards 3.5 + services 2 + local 6.5 + rest 28 + slab 4 + free 20.
        host = {"mem_total_gib": 64.0, "mem_used_gib": 40.0, "mem_slab_gib": 4.0, "mem_headroom_gib": 20.0}
        mem = {"shards": 3.5, "services": 2.0, "local": 6.5, "rest": 28.0}
        snap = {"t": t, "machine_series": series, "host": host, "queue": {"workers": workers, "mem": mem}}
        subprocess.run(["node", "-e", script, str(PAGE), json.dumps(snap)], check=True)


    def test_queue_worker_metrics_share_distribution_history_and_settled_swap(self) -> None:
        t = 2000.0
        snap = {
            "t": t,
            "host": {"machine_name": "dispatcher", "cpu_busy_pct": 25.0, "cores_effective": 4.0,
                     "mem_used_gib": 40.0, "mem_headroom_gib": 20.0, "mem_slab_gib": 4.0,
                     "mem_total_gib": 64.0, "mem_avail_gib": 24.0, "disk_summary": "100g/500g free"},
            "queue": {"name": "default", "mem": {"shards": 3.5, "services": 2.0, "local": 6.5, "rest": 28.0},
                      "workers": [{"name": "dispatcher", "queue": "default", "machine": "dispatcher", "running": 0,
                                   "cpu_meas": 1.0, "cpu_budget": 4.0},
                                  {"name": "worker", "queue": "default", "machine": "other", "online": True,
                                   "cpu_meas": 4.2, "cpu_used": 5.0, "cpu_budget": 20.0, "busy_cores": 2.0, "cores_effective": 8.0, "queue_priv_gib": 4.0,
                                   "services_mem_gib": {"web": 1.0}, "local_mem_gib": 2.0, "mem_used_gib": 10.0,
                                   "mem_headroom_gib": 22.0, "mem_slab_gib": 0.0, "mem_avail_gib": 30.0, "avail_room_gib": 18.0, "disk_summary": "50g/100g free",
                                   "disk_free_bytes": 412 * 2**30, "disk_total_bytes": 1888 * 2**30, "commit": "0123456789abcdef"}]},
            "machine_series": {"slots": 120, "step_s": 30, "end_t": t, "since": 100.0,
                                "machines": {"default": {"dispatcher": {"cpu": [0.3, 0.5], "mem": [40.0, 38.0], "swap": [1024.0, 2048.0]},
                                                         "worker": {"cpu": [0.5, 1.5], "mem": [20.0, 22.0], "swap": [0.0, 1024.0, 2048.0]}}}},
        }
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
let snap = JSON.parse(process.argv[2]);
class N {
  constructor(tag) { this.tag = tag; this.children = []; this.className = ""; this.textContent = ""; this.attrs = {}; this.on = {}; }
  append(...kids) { this.children.push(...kids); }
  addEventListener(kind, f) { this.on[kind] = f; }
  all() { return [this, ...this.children.filter(c => c && typeof c.all === "function").flatMap(c => c.all())]; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
}
const el = (tag, attrs, ...kids) => {
  const n = new N(tag); attrs = attrs || {}; n.className = attrs.class || ""; n.textContent = attrs.text || ""; n.title = attrs.title || "";
  n.attrs.title = attrs.title || "";
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith("on")) n.on[k.slice(2)] = v;
    else if (v != null && v !== false && k !== "class" && k !== "text") n.attrs[k] = String(v);
  }
  n.append(...kids.flat().filter(k => k != null).map(k => typeof k === "object" ? k : { nodeType: 3, textContent: String(k), attrs: {}, all() { return [this]; } })); return n;
};
const cssColor = name => name;
const document = { createElement: t => new N(t), createElementNS: (ns, t) => new N(t), addEventListener() {},
                   querySelectorAll: () => [], getElementById: id => new N(id) };
const window = { addEventListener() {} };
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const cardCode = page.slice(page.indexOf("// Hover cards (desktop)"), page.indexOf("function when(ts)"));
const machineCode = page.slice(page.indexOf("function workerChip("), page.indexOf("function renderJobs("));
eval([fn("valueToken"), fn("nameToken"), fn("age"), page.match(/^const gib = .*$/m)[0], page.match(/^const cores = .*$/m)[0], cardCode, fn("machineMemoryParts"), machineCode].join("\n"));
const text = n => n.all().map(x => x.textContent).join("");
const initial = machineRows(snap).map(machineCard);
assert.equal(initial.length, 2, "the dashboard worker is rendered once, not duplicated");
assert.equal(text(initial[0]).includes("25% CPU of 4c"), true);
assert.equal(text(initial[0]).includes("Disk 100g/500g free"), true);
for (const part of ["Services 2.0G", "Servers 6.5G", "Rest 32G", "Slab 4.0G", "Free 20G"])
  assert.ok(text(initial[0]).includes(part), `${part}: ${text(initial[0])}`);
// The kernel's slab goes before the cgroup's, and what it has beyond that comes out of the rest, so the
// parts still add up to the total less nothing: used 40 + free 20 + the cgroup's 4 = 64.
const parts = w => Object.fromEntries(machineMemoryParts(w));
const host = { mem_used_gib: 40, mem_headroom_gib: 20, mem_total_gib: 64, mem: { services: 2, local: 6.5 } };
for (const [slabs, slab, rest] of [[{ mem_slab_gib: 0, mem_kernel_slab_gib: 7.5 }, 7.5, 24],
                                   [{ mem_slab_gib: 4, mem_kernel_slab_gib: 7.5 }, 7.5, 28],
                                   [{ mem_slab_gib: 4 }, 4, 31.5],
                                   [{ mem_slab_gib: null, mem_kernel_slab_gib: null }, null, 31.5]]) {
  const got = parts({ ...host, ...slabs });
  assert.deepEqual([got.slab, got.rest], [slab, rest], JSON.stringify(slabs));
}
assert.ok(text(initial[0]).includes("90.0 GiB/min avg"), "both 1024 and 2048 MiB/s average to 90 GiB/min");
assert.ok(initial[0].all().some(n => n.attrs.title && n.attrs.title.includes("60 seconds")), "the average's tooltip names its window");
assert.equal(text(initial[0]).includes("0.0c/"), false, "missing queue budgets are not invented");
for (const row of initial) assert.equal(row.all().filter(n => n.tag === "svg").length, 2, "separate CPU and available-memory curves");
for (const part of ["Services 1.0G", "Servers 2.0G", "Rest 7.0G", "Free 22G"])
  assert.ok(text(initial[1]).includes(part), `${part}: ${text(initial[1])}`);
assert.equal(text(initial[1]).includes("50g/100g free"), true);
// The table: one row per machine; the dot says the state; no label repeats in a row; free disk is
// the free part alone, its total in the title; the code is the short commit.
const rows = machineRows(snap).map(machineRow);
assert.equal(rows.length, 2);
assert.ok(rows.every(r => r.tag === "tr"));
const cells = r => r.children.filter(c => c.tag === "td");
const dot = r => r.all().find(n => (n.className || "").startsWith("mdot"));
assert.equal(dot(rows[1]).className, "mdot");
assert.equal(dot(rows[1]).attrs["aria-label"], "online");
assert.equal(dot(rows[1]).attrs.role, "img");
assert.deepEqual(cells(rows[1]).slice(2, 5).map(text), ["4/20c", "30G", "412g"], "the queue's cores over its budget, free memory, free disk");
assert.equal(cells(rows[1])[2].attrs.title, "queue shards: 4.2 of 20.0 cores measured · 5.0 counted · machine load 25%");
assert.equal(cells(rows[0])[2].attrs.title, "queue shards: 1.0 of 4.0 cores measured · machine load 25%");
const cpuCell = w => text(cells(machineRow(w))[2]) + "|" + cells(machineRow(w))[2].attrs.title;
assert.equal(cpuCell({ name: "x", queue: "q", cpu_meas: 3.6, cpu_budget: 0 }), "4c|queue shards: 3.6 cores measured", "no budget: the measured cores alone");
assert.equal(cpuCell({ name: "x", queue: "q", cpu_meas: 0.2, cpu_budget: 12 }).split("|")[0], "0/12c");
assert.equal(cpuCell({ name: "x", queue: "q", cpu_busy_pct: 40 }), "|", "no queue measurement: an empty cell, not the machine's percent");
assert.equal(cells(rows[1])[3].attrs.title, "room 18G", "no total on a worker that sent none");
assert.equal(cells(rows[0])[3].attrs.title, "of 64G", "the dashboard's own total");
assert.equal(cells(rows[1])[4].attrs.title, "free of 1.8t: the filesystem containing this machine's work");
assert.deepEqual(cells(rows[0]).slice(2, 5).map(text), ["1/4c", "24G", "100g"], "from disk_summary when no byte counts");
assert.equal(cells(rows[0])[4].attrs.title, "free of 500g: the filesystem containing this machine's work");
assert.equal(rows.every(r => !/online|offline|CPU|used|running|free/i.test(cells(r).slice(2).map(text).join(" "))), true, "no repeated labels");
snap.queue.workers.push({ name: "gone", queue: "default", online: false, seen_t: snap.t - 600.0, commit: "fedcba98765", running: 3, mem_used_gib: 9, mem_avail_gib: 7, cpu_busy_pct: 50, disk_free_bytes: 2**30 });
const off = machineRow(machineRows(snap)[2]);
assert.equal(dot(off).className, "mdot off");
assert.equal(dot(off).attrs["aria-label"], "offline");
assert.equal(text(cells(rows[1])[6]), "0123456", "the code follows the charts");
// Last hour: one labelled CPU chart on a fixed scale for an online row (no memory curve), none for an offline row.
const charts = r => cells(r)[5].children.filter(c => (c.className || "").startsWith("mchart"));
assert.equal(charts(rows[1]).length, 1);
assert.deepEqual(charts(rows[1]).map(c => c.attrs["aria-label"]), ["worker: queue CPU, last hour, 30 s steps"]);
assert.deepEqual(charts(rows[1]).map(c => c.attrs.title), charts(rows[1]).map(c => c.attrs["aria-label"]));
assert.equal(charts(rows[1]).every(c => c.attrs.role === "img" && c.all().some(n => n.tag === "svg")), true);
assert.equal(charts(rows[1])[0].className.includes("mcpu"), true);
const lineYs = c => c.all().find(n => n.tag === "svg").all().find(n => n.tag === "polyline").attrs.points.split(" ").map(p => p.split(",")[1]);
const yAt = (v, top) => (15 - (v / top) * 14).toFixed(1);
// Fixed scale: queue CPU 0..the worker's CPU budget, else the series' maximum.
assert.equal(lineYs(charts(rows[1])[0]).at(-1), yAt(1.5, 20), "budget 20: 1.5 cores near the bottom");
assert.equal(lineYs(charts(rows[0])[0])[0], yAt(0.3, 4), "the dashboard's budget is 4");
const noBudget = machineCharts({ ...snap.queue.workers[1], cpu_budget: undefined });
assert.equal(lineYs(noBudget[0]).at(-1), "1.0", "no budget: the series maximum is the top");
// Measured cores may exceed the budget: the line stays on the top edge instead of leaving the chart.
const over = machineCharts({ ...snap.queue.workers[1], cpu_budget: 1 });
assert.equal(lineYs(over[0]).at(-1), "1.0", "1.5 cores over a budget of 1: drawn at the top edge");
assert.equal(lineYs(over[0]).every(y => Number(y) >= 1 && Number(y) <= 15), true, "no point outside the chart");
assert.equal(charts(off).length, 0, "an offline row has no charts");
assert.deepEqual(cells(off).slice(2).map(text), ["", "", "", "", "fedcba9", ""], "an offline row keeps its dot, name and code; live cells are empty, not 0");
snap.queue.workers.pop();
// The details card's chart draws the same cpu series, now labelled queue CPU.
const spark = machineCard(machineRows(snap)[1]).all().find(n => n.attrs.title && n.attrs.title.includes("queue CPU"));
assert.equal(spark.attrs.title, "worker: queue CPU, last hour, 30 s steps");
// The details card heads with the same dot, not the word.
const head = machineCard(machineRows(snap)[1]).all().find(n => n.className === "chead");
assert.equal(dot(head).attrs["aria-label"], "online");
assert.equal(text(head).includes("online"), false);
// Three machines: an incomplete but online worker shows no invented remainder or zero budget.
snap.queue.workers.push({ name: "partial", queue: "default" });
const three = machineRows(snap).map(machineCard);
assert.equal(three.length, 3);
assert.equal(/undefined|NaN|null/.test(text(three[2])), false);
assert.equal(three[2].all().filter(n => n.tag === "svg").length, 0, "no series exists for the partial worker");
// A stale worker has its age, but no stale number or history, even if the series still holds old data.
snap.machine_series.machines.default.stale = { cpu: [99.0], mem: [99.0], swap: [99999.0] };
snap.queue.workers.push({ name: "stale", queue: "default", online: false, seen_t: snap.t - 600.0 });
const withStale = machineRows(snap).map(machineCard), stale = withStale[withStale.length - 1];
assert.equal(text(stale).includes("last heartbeat 10m ago; no current measurements"), true);
assert.equal(text(stale).includes("99G"), false);
assert.equal(text(stale).includes("99999"), false);
assert.equal(stale.all().filter(n => n.tag === "svg").length, 0, "offline history is withheld too");
""", str(PAGE), json.dumps(snap)], check=True)
