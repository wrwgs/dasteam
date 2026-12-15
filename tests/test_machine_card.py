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
from dasteam.queue.blocked import BLOCKED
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

    def job(self, job_id: str, hosts: list[str | None]) -> None:
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        manifest["shards"] = [{**manifest["shards"][0], "id": f"s{i}"} for i in range(len(hosts))]
        self.store.submit_job(job_id=job_id, queue_name="default", who="Priam", team="t1", prio="medium",
                              label=f"label-{job_id}", manifest=manifest)
        self.store.update_job_state(job_id=job_id, state="running", shards=[
            {"shard_id": f"s{i}", "state": "running", "started_at": time.time(),
             "attempt_host": f"worker:{h}" if h else "here"} for i, h in enumerate(hosts)])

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
            "job_cpu_by_host": {"j-split": {"presto": 2.5, "moderato": 1.5}},
            "job_mem_gib": {"j-split": 5.0},
            "local": {"name": "presto", "running": 2, "cpu_meas": 2.5, "cpu_used": 3.0, "cpu_budget": 6.0,
                      "mem_avail_gib": 40.0, "avail_room_gib": 32.0, "containment": "cgroup", "backpressure": "reclaim",
                      "exclusive": False, "draining": True, "capabilities": ["lean"], "cores_effective": 8.0,
                      "swap_out_mib_s": 0.5},
            "workers": workers,
        })
        return t

    def test_local_and_remote_machine_details(self) -> None:
        self.job("j-split", [None, None, "moderato"])
        self.heartbeat("moderato", 2.0, host="mod.example", cores_effective=16.0, swap_out_mib_s=1.25, throttled_cores=0.75,
                       queue_priv_gib=1.5, mem_headroom_gib=17.0, accepts=["task"], containment="podman",
                       capabilities={"probes": {"lean": "x", "cargo": "y"}, "has": ["lean"], "absent": {"cargo": "not found"}},
                       units={"u1": {"job_id": "j-split", "shard_id": "s2", "alive": True, "mem_gib": 1.5}})
        self.heartbeat("gone", 600.0, host="gone.example", cores_effective=4.0, accepts=["build"], containment="none",
                       capabilities={"probes": {}, "has": ["lean"], "absent": {}}, mem_avail_gib=9.0, backpressure="swap_out",
                       queue_priv_gib=7.0, mem_headroom_gib=2.0,
                       units={"u2": {"job_id": "j-split", "shard_id": "s9", "alive": True, "mem_gib": 7.0}})
        self.heartbeat("ancient", OFFLINE_SHOWN_S + 60.0, host="old.example")
        self.heartbeat("fresh", 0.0, host="new.example")  # its dispatcher has not counted it yet
        t = self.tick(moderato={"running": 1, "cpu_meas": 1.5, "cpu_used": 1.0, "cpu_budget": 12.0, "mem_avail_gib": 20.0,
                                "avail_room_gib": 18.0, "accepts": ["task"], "containment": "podman", "backpressure": None,
                                "exclusive": True, "draining": False, "capabilities": ["lean"]})
        workers = collect(self.store, self.cfg, _sampler())["queue"]["workers"]
        self.assertEqual([(w["name"], w["local"], w["online"]) for w in workers],
                         [("presto", True, True), ("gone", False, False), ("moderato", False, True)])
        presto, gone, moderato = workers
        # The local host: the dispatcher's summary, its tick as heartbeat, and its jobs: the job's
        # memory less its unit on the online worker.
        self.assertEqual({k: presto[k] for k in ("seen_t", "cores_effective", "swap_out_mib_s", "backpressure_words", "draining")},
                         {"seen_t": t, "cores_effective": 8.0, "swap_out_mib_s": 0.5, "backpressure_words": BLOCKED["reclaim"][1],
                          "draining": True})
        self.assertEqual(presto["jobs"], [{"id": "j-split", "label": "label-j-split", "shards": 2, "cores": 2.5, "mem_gib": 3.5}])
        # An online worker: the dispatcher's view with what its heartbeat adds.
        self.assertEqual({k: moderato.get(k) for k in ("host", "cores_effective", "swap_out_mib_s", "throttled_cores",
                                                       "queue_priv_gib", "mem_headroom_gib",
                                                       "capabilities", "capabilities_absent", "cpu_meas", "exclusive")},
                         {"host": "mod.example", "cores_effective": 16.0, "swap_out_mib_s": 1.25, "throttled_cores": 0.75,
                          "queue_priv_gib": 1.5, "mem_headroom_gib": 17.0,
                          "capabilities": ["lean"], "capabilities_absent": {"cargo": "not found"}, "cpu_meas": 1.5,
                          "exclusive": True})
        self.assertAlmostEqual(moderato["seen_t"], time.time() - 2.0, delta=5.0)
        self.assertEqual(moderato["jobs"], [{"id": "j-split", "label": "label-j-split", "shards": 1, "cores": 1.5, "mem_gib": 1.5}])
        # Offline: when it was last heard from and what does not change between heartbeats; no live values.
        self.assertEqual(gone, {"name": "gone", "queue": "default", "local": False, "host": "gone.example", "accepts": ["build"],
                                "containment": "none", "cores_effective": 4.0, "capabilities": ["lean"], "online": False,
                                "seen_t": gone["seen_t"]})
        self.assertAlmostEqual(gone["seen_t"], time.time() - 600.0, delta=5.0)

    def test_unknown_values_are_absent(self) -> None:
        # A worker the dispatcher lists without a heartbeat row (an older worker, a test): nothing the
        # row would add is invented, and a dispatcher without the new local fields leaves them out.
        self.tick(lento={"running": 0, "cpu_budget": 4.0})
        lt = self.store.get_queue_meta("default", "last_tick")
        for k in ("cores_effective", "swap_out_mib_s"):
            del lt["local"][k]
        self.store.set_queue_meta("default", "last_tick", lt)
        presto, lento = collect(self.store, self.cfg, _sampler())["queue"]["workers"]
        for w in (presto, lento):
            self.assertNotIn("cores_effective", w)
            self.assertNotIn("swap_out_mib_s", w)
        for k in ("host", "throttled_cores", "capabilities_absent", "cpu_meas", "mem_avail_gib", "capabilities",
                  "queue_priv_gib", "mem_headroom_gib"):
            self.assertNotIn(k, lento)
        self.assertEqual((lento["online"], lento["seen_t"], lento["jobs"]), (True, None, []))

    def test_a_silent_dispatcher_leaves_the_local_host_offline(self) -> None:
        t = self.tick(age_s=120.0)
        [presto] = collect(self.store, self.cfg, _sampler())["queue"]["workers"]
        self.assertEqual(presto, {"name": "presto", "queue": "default", "local": True, "containment": "cgroup",
                                  "cores_effective": 8.0, "capabilities": ["lean"], "online": False, "seen_t": t})

    def test_terminal_marks_offline_hosts(self) -> None:
        line = _format_workers_line([{"name": "presto", "local": True, "running": 0, "cpu_meas": 0.0, "cpu_budget": 6.0},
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

    def m(self, name: str, cpu: float | None, mem: float | None, online: bool = True) -> dict:
        return {"name": name, "queue": "q", "online": online, "cpu_meas": cpu, "mem_avail_gib": mem}

    def test_one_point_per_step_the_mean_of_its_samples(self) -> None:
        t0 = 1000 * self.STEP
        s = MachineSeries(t0)
        out = s.add(t0 + 1, [self.m("a", 1.0, 10.0)])
        self.assertEqual(out["machines"], {})  # only ended steps are published
        same = s.add(t0 + 2, [self.m("a", 3.0, None)])
        self.assertIs(same, out)  # unchanged within a step: the page receives nothing new
        out = s.add(t0 + self.STEP, [self.m("a", 5.0, 30.0), self.m("off", 9.0, 9.0, online=False)])
        self.assertEqual(out["machines"], {"q": {"a": {"cpu": [2.0], "mem": [10.0]}}})
        self.assertEqual((out["end_t"], out["since"]), (t0 + self.STEP, t0))
        # A step without samples of a machine is a gap; a value it never had is None.
        out = s.add(t0 + 3 * self.STEP, [self.m("a", None, 20.0)])
        self.assertEqual(out["machines"]["q"]["a"], {"cpu": [2.0, 5.0, None], "mem": [10.0, 30.0, None]})
        out = s.add(t0 + 4 * self.STEP, [])
        self.assertEqual(out["machines"]["q"]["a"], {"cpu": [2.0, 5.0, None, None], "mem": [10.0, 30.0, None, 20.0]})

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
    def test_chip_opens_the_card(self) -> None:
        t = 100000.0
        series = {"step": 0, "step_s": 30.0, "slots": 120, "end_t": t, "since": t - 300.0,
                  "machines": {"default": {"presto": {"cpu": [1.0, 2.0, None, 3.0, 4.0], "mem": [40.0, 39.0, None, 38.0, 37.0]}}}}
        workers = [
            {"name": "presto", "queue": "default", "local": True, "online": True, "seen_t": t - 3, "running": 2, "cpu_meas": 2.5,
             "cpu_used": 3.0, "cpu_budget": 6.0, "cores_effective": 8.0, "mem_avail_gib": 40.0, "avail_room_gib": 32.0,
             "swap_out_mib_s": 0.5, "containment": "cgroup", "backpressure": "reclaim", "backpressure_glyph": "▤",
             "backpressure_words": "memory reclaim", "exclusive": False, "draining": True, "capabilities": ["lean", "cargo"],
             "jobs": [{"id": "j-split", "label": "build", "shards": 2, "cores": 2.5, "mem_gib": 3.5}]},
            {"name": "lento", "queue": "default", "local": False, "online": True, "seen_t": None, "running": 0, "cpu_budget": 4.0,
             "capabilities": None, "jobs": [], "queue_priv_gib": 1.5, "mem_headroom_gib": 10.0},
            {"name": "gone", "queue": "default", "local": False, "online": False, "seen_t": t - 600, "host": "gone.example",
             "accepts": ["build"], "containment": "none", "capabilities": []},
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
const document = { createElement: t => new N(t), createElementNS: (ns, t) => new N(t), createTextNode: t => ({ text: t }),
  getElementById: id => id === "card" ? box : null, addEventListener() {}, querySelectorAll: () => [] };
const window = { matchMedia: () => ({ matches: false }), addEventListener() {}, innerWidth: 1200, innerHeight: 800 };
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const cardCode = page.slice(page.indexOf("// Hover cards (desktop)"), page.indexOf("function when(ts)"));
const memWords = page.slice(page.indexOf("const MEM_WORDS = "), page.indexOf("// A machine's memory by part"));
eval([fn("el"), fn("age"), page.match(/^const gib = .*$/m)[0], page.match(/^const cores = .*$/m)[0], cardCode,
      fn("workerChip"), fn("machineCard"), fn("machineLoad"), fn("sparkNode"), fn("memParts"), memWords, fn("machineMemory"),
      "globalThis.api = { card, chips: () => snap.queue.workers.map(workerChip), touch: v => { isTouch = v; }, hideCard, memParts, REST_WORDS };"].join("\n"));
const { card } = api;
const rows = () => { const n = box.all(); const dt = n.filter(x => x.tag === "dt").map(x => x.textContent);
  const dd = n.filter(x => x.tag === "dd").map(x => x.textContent); return Object.fromEntries(dt.map((k, i) => [k, dd[i]])); };
const [presto, lento, gone] = api.chips();
// The chip: no capability marker, in its text or its tooltip.
for (const c of [presto, lento, gone]) {
  assert.ok(!/⚙/.test(c.textContent), c.textContent);
  assert.ok(!/lean|cargo|probing|capabilit/.test(c.textContent + (c.attrs.title || "")), c.attrs.title);
}
assert.ok(presto.textContent.startsWith("@presto") && presto.textContent.includes("▤"), presto.textContent);
assert.equal(gone.textContent, "@goneoffline");
// A click opens the card with the machine's rows; the pointer leaving does not close it.
presto.fire("click");
assert.ok(box.classList.contains("on"));
assert.equal(card.key, "machine:default:presto");
const r = rows();
assert.deepEqual(r, {
  "Machine": "local host (the dispatcher's)", "Heartbeat": "3s ago", "Containment": "cgroup", "Capabilities": "lean, cargo",
  "CPU budget": "6.0c", "CPU limit": "8.0c (its cores)", "Queue CPU now": "2.5c measured · 3.0c counted",
  "Memory available": "40G · room 32G", "Swap out": "0.5 MiB/s", "Backpressure": "memory reclaim",
  "Exclusive": "draining for a waiting exclusive shard", "Running": "2 shards",
  // The memory as the header bar splits it, with the line on what rest is.
  "Queue shards": "3.5G", "Services": "2.0G", "Local servers": "6.5G", "Rest": "28G", "Slab (reclaimable)": "4.0G",
  "Free": "20G" });
const text = box.textContent;
assert.ok(text.includes("Rest: memory in use in the VM outside the queue shards, services and local servers: the agent CLIs (on Mac 1 the dev3 container, per the owner), other containers, kernel memory and VM overhead."), text);
// The header bar and the card take the same parts (one computation), which with free sum to the total.
assert.ok(/^function renderHeader\(s\) \{[^]*?parts = memParts\(s\);/m.test(page));
const parts = api.memParts(snap);
assert.equal(parts.reduce((a, p) => a + p[1], 0) + snap.host.mem_headroom_gib, snap.host.mem_total_gib);
const segs = box.all().filter(n => n.attrs.style && /^width:/.test(n.attrs.style)).map(n => n.attrs.style);
assert.deepEqual(segs, parts.map(([k, v]) => `width:${(100 * v / 64).toFixed(2)}%;background:var(--${k})`));
assert.ok(text.includes("j-split") && text.includes("build · 2 shards · 2.5c · 3.5G"), text);
// The load: since the web started (5 min of the hour), right-aligned, a gap splits the line.
assert.ok(text.includes("Load, since the web started 5m ago"), text);
const lines = box.all().filter(n => n.tag === "polyline");
assert.equal(lines.length, 4);  // CPU and memory, each two runs around the gap
const xs = lines[1].attrs.points.split(" ").map(p => Number(p.split(",")[0]));
assert.ok(Math.abs(xs[xs.length - 1] - 160) < 0.01, lines[1].attrs.points);  // the newest point at the right edge
const x0 = Number(lines[0].attrs.points.split(",")[0]);
assert.ok(x0 > 150, lines[0].attrs.points);  // five points of 120: at the right
presto.fire("mouseleave");
setTimeout(() => {
  assert.ok(box.classList.contains("on"));
  presto.fire("click");  // a second click closes it
  assert.ok(!box.classList.contains("on"));
  // Unknown values: rows left out, never 'undefined' or 0; capabilities while probed: probing.
  lento.fire("click");
  // A remote worker's memory: only the parts its heartbeat reports, no rest line.
  assert.deepEqual(rows(), { "Machine": "remote worker", "Capabilities": "probing", "CPU budget": "4.0c", "Backpressure": "none",
                             "Exclusive": "no", "Running": "0 shards", "Queue shards": "1.5G", "Free": "10G" });
  assert.ok(!box.textContent.includes("Rest"), box.textContent);
  assert.ok(!/undefined|NaN|null/.test(box.textContent), box.textContent);
  assert.ok(box.textContent.includes("Load: no samples yet (since the web started 5m ago)"), box.textContent);
  // Offline: says so with its last heartbeat; no live values.
  gone.fire("click");
  assert.deepEqual(rows(), { "Machine": "remote worker on gone.example", "Last heartbeat": "10m ago", "Containment": "none",
                             "Accepts": "build", "Capabilities": "none" });
  assert.ok(box.textContent.startsWith("@gone offline"), box.textContent);
  // The narrow layout (touch): a tap opens the same card.
  const wide = (gone.fire("click"), presto.fire("click"), box.textContent);
  api.hideCard(); api.touch(true);
  const [tapped] = api.chips();
  tapped.fire("click");
  assert.ok(box.classList.contains("on"));
  assert.equal(box.textContent, wide);
  tapped.fire("click");
  assert.ok(!box.classList.contains("on"));
  // On a phone the load rows wrap: the chart takes its own line in the card.
  const query = page.match(/const narrowQuery = .*?matchMedia\("([^"]+)"\)/)[1];
  const mobile = page.slice(page.indexOf("@media " + query + " {"));
  assert.ok(/\n  #card \.mlrow svg \{ grid-column: 1 \/ -1;/.test(mobile.slice(0, mobile.indexOf("\n}\n"))));
}, 260);
"""
        # The header's memory: 64G = shards 3.5 + services 2 + local 6.5 + rest 28 + slab 4 + free 20.
        host = {"mem_total_gib": 64.0, "mem_used_gib": 40.0, "mem_slab_gib": 4.0, "mem_headroom_gib": 20.0}
        mem = {"shards": 3.5, "services": 2.0, "local": 6.5, "rest": 28.0}
        snap = {"t": t, "machine_series": series, "host": host, "queue": {"workers": workers, "mem": mem}}
        subprocess.run(["node", "-e", script, str(PAGE), json.dumps(snap)], check=True)


if __name__ == "__main__":
    unittest.main()
