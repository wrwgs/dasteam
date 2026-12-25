# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`[machine] only = [<capability>...]`: the machine's worker publishes it, and the plan places on
that machine only the shards that require one of those capabilities, and the builds such a shard
needs there. A shard that requires none of them never goes there; when no other host may take it
and that machine has room for it, its wait reason says so."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Any

from cluster import Cluster
from dasteam.config import QueueConfig, load_config
from dasteam.machine_names import MachineNames
from dasteam.platform.metrics import HostSampler
from dasteam.queue import blocked
from dasteam.queue.blocked import describe
from dasteam.queue.cli import _format_job_brief, _format_job_oneline, run_cli as queue_cli
from dasteam.queue.scheduler import Accounts, History, PlanEstimate, RunningShardView, WorkerView, plan
from dasteam.queue.worker import worker_state_key
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect
from dasteam.tui.top import Style
from test_git_source import worker_config
from test_job_placement import BUILD_JOB, NO_BUILD_JOB, PASS, QUEUE, _Blocked, commit_of
from test_requires import FakeCapWorker, _CapCase

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class FakeOnlyWorker(FakeCapWorker):
    """The fake worker of `test_requires`, which also publishes its machine's `only`."""

    def __init__(self, *a: Any, only: list[str], **kw: Any) -> None:
        super().__init__(*a, **kw)
        self.only = only

    def tick(self) -> None:
        super().tick()
        state = self.store.get_queue_meta(QUEUE, worker_state_key(self.name))
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), {**state, "only": self.only})


class _OnlyCase(_Blocked, _CapCase):
    """The coordinator (1 core) and mac2 (8 cores), which has `mac` and takes only shards that
    require it. Without `only`, a job of width 2 goes to mac2 (`TestOnlyTheCoordinatorHasIt`)."""

    def setUp(self) -> None:
        super().setUp()
        self.cfg.capabilities = {"mac": "exit 0"}
        self.c.restart()
        self.home = FakeCapWorker(self.store, self.c.coordinator, has=set())
        self.worker = FakeOnlyWorker(self.store, "mac2", cpu_budget=self.mac2_cores, has={"mac"}, only=["mac"])
        self.rounds(1)


class TestOnlyMachine(_OnlyCase):
    def test_a_job_requiring_nothing_never_goes_there(self) -> None:
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], self.worker.started), ("done", []))
        self.assertEqual(list(self.placed("j", "B")["finish_s"]), [self.c.coordinator])  # mac2 is not weighed

    def test_a_job_mixing_both_kinds(self) -> None:
        """Only T2 requires mac: B and T1 run on the coordinator, T2 on mac2 after B has run there
        too (`B@mac2`, a build a shard placed there needs)."""
        self.submit("j", self.requiring(BUILD_JOB, T2=["mac"]))
        job = self.ticks("j")
        rows = self.rows(job)
        self.assertEqual((job["state"], sorted(self.worker.started)), ("done", ["B@mac2", "T2"]))
        self.assertEqual((self.on_mac2(rows["B"]), self.on_mac2(rows["T1"]), self.on_mac2(rows["T2"])),
                         (False, False, True))

    def test_the_wait_reason_is_the_block_of_the_host_that_may_take_it(self) -> None:
        """mac2 has room, but the shard waits for the coordinator's CPU (`TestWaitReason`)."""
        self.blocker(cores=1, expected_s=600)  # the coordinator's one core is busy
        self.submit("j", NO_BUILD_JOB[:1])
        self.rounds(2)
        row = self.rows(self.store.get_job("j"))["t1"]
        self.assertEqual((row["state"], row["blocked_why"]), ("ready", "cpu"))
        self.assertEqual(describe("only:mac2:mac")[1], "no eligible host (skipped mac2: takes only mac)")
        self.release()
        job = self.ticks("j")
        self.assertEqual((job["state"], self.on_mac2(self.rows(job)["t1"])), ("done", False))

    def test_queue_workers_shows_it(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.root / "home"), "workers"]), 0)
        line = next(ln for ln in out.getvalue().splitlines() if ln.startswith("mac2"))
        self.assertIn(" only=mac", line)


class TestWaitReason(unittest.TestCase):
    def test_the_block_of_a_host_that_may_take_it(self) -> None:
        """`plan()` alone (#6298): a shard that requires nothing finds no memory on the coordinator,
        and mac2, which has room, takes only shards requiring `mac`: it waits for the coordinator's
        memory, not for mac2."""
        spec = {"id": "a", "kind": "task", "cmd": ["run", "a"], "cwd": "/w", "cores": 1, "expected_s": 60.0,
                "writes": [], "pools": {}, "after": [], "key_exact": "c:a", "key_family": "f:a"}
        job = {"id": "J", "state": "queued", "prio": "medium", "who": "alice", "team": "default",
               "created_at": 100.0, "manifest": {"workspace": "/w", "source": commit_of("/w"), "shards": [spec]},
               "shards": [{"shard_id": "a", "state": "ready", "ready_at": 100.0}]}

        def est(cand: Any, worker: str | None) -> PlanEstimate:
            return PlanEstimate(typical_gib=4.0, bound_gib=4.0, mean_gib=None, cores=1.0, expected_s=60.0)
        workers = [WorkerView(name="coordinator", checkouts=True, cpu_budget=8.0, avail_room_gib=0.5),
                   WorkerView(name="mac2", checkouts=True, cpu_budget=8.0, avail_room_gib=40.0,
                              capabilities=frozenset({"mac"}), only=frozenset({"mac"}))]
        res = plan(jobs=[job], running=[], accounts=Accounts(), history=History(), cfg=QueueConfig(), now=200.0,
                   workers=workers, estimate=est)
        self.assertEqual((res.starts, res.blocked_reasons), ([], {("J", "a"): "mem"}))

        # CPU block on an eligible host also wins over an idle `[machine] only` worker.
        busy = RunningShardView(job_id="B", shard_id="r0", who="bob", team="default", prio="medium",
                                writes=[], pools={}, bound_gib=1.0, mem_gib=1.0, counted_cores=1.0,
                                started_at=190.0, expected_s=60.0, worker="coordinator")
        cpu_workers = [WorkerView(name="coordinator", checkouts=True, cpu_budget=1.0, cpu_used=1.0,
                                  avail_room_gib=40.0, running=[busy]),
                       WorkerView(name="mac2", checkouts=True, cpu_budget=8.0, avail_room_gib=40.0,
                                  capabilities=frozenset({"mac"}), only=frozenset({"mac"}))]
        res_cpu = plan(jobs=[job], running=[busy], accounts=Accounts(), history=History(), cfg=QueueConfig(), now=200.0,
                       workers=cpu_workers, estimate=est)
        self.assertEqual((res_cpu.starts, res_cpu.blocked_reasons), ([], {("J", "a"): "cpu"}))

    def test_only_host_alone_reports_only_reason(self) -> None:
        """When no eligible host is online at all and an `only` host has room, the wait reason
        names the skipped `only` host rather than generic `no-worker`."""
        spec = {"id": "a", "kind": "task", "cmd": ["run", "a"], "cwd": "/w", "cores": 1, "expected_s": 60.0,
                "writes": [], "pools": {}, "after": [], "key_exact": "c:a", "key_family": "f:a"}
        job = {"id": "J", "state": "queued", "prio": "medium", "who": "alice", "team": "default",
               "created_at": 100.0, "manifest": {"workspace": "/w", "source": commit_of("/w"), "shards": [spec]},
               "shards": [{"shard_id": "a", "state": "ready", "ready_at": 100.0}]}

        def est(cand: Any, worker: str | None) -> PlanEstimate:
            return PlanEstimate(typical_gib=4.0, bound_gib=4.0, mean_gib=None, cores=1.0, expected_s=60.0)

        workers = [WorkerView(name="mac2", checkouts=True, cpu_budget=8.0, avail_room_gib=40.0,
                              capabilities=frozenset({"mac"}), only=frozenset({"mac"}))]
        res = plan(jobs=[job], running=[], accounts=Accounts(), history=History(), cfg=QueueConfig(), now=200.0,
                   workers=workers, estimate=est)
        self.assertEqual((res.starts, res.blocked_reasons), ([], {("J", "a"): "only:mac2:mac"}))

    def test_only_wait_text_phrases_skipped_worker_clearly(self) -> None:
        """#6163: `only:<host>:<cap>` never reads as waiting for `<host>` in CLI, TUI, or web UI."""
        self.assertEqual(describe("only:mac2:mac"), ("⚙", "no eligible host (skipped mac2: takes only mac)"))
        self.assertEqual(describe("only:adagio:mac,gpu"),
                         ("⚙", "no eligible host (skipped adagio: takes only mac or gpu)"))
        self.assertEqual(describe("only:allegro-native"),
                         ("⚙", "no eligible host (skipped allegro-native: restricted by [machine] only)"))
        self.assertEqual(describe("pinned:mac2:only:mac2:mac"),
                         ("⚙", "pinned to mac2, which may not run it: it takes only mac"))
        self.assertEqual(blocked.label("only:mac2:mac"), "skipped:mac2(only:mac)")
        self.assertEqual(blocked.label("only:allegro-native"), "skipped:allegro-native(only)")
        self.assertEqual(blocked.label("mem"), "mem")

        job = {"id": "J", "state": "queued", "prio": "medium", "who": "alice", "team": "default", "label": "work",
               "created_at": 100.0, "manifest": {"workspace": "/w", "shards": [{"id": "a"}]},
               "shards": [{"shard_id": "a", "state": "ready", "blocked_why": "only:mac2:mac"}]}
        oneline = _format_job_oneline(job)
        self.assertIn("wait=skipped:mac2(only:mac)", oneline)
        self.assertNotIn("wait=only:mac2", oneline)

        brief = _format_job_brief(job, long_step_s=300.0, names=MachineNames({}))
        self.assertIn("a no eligible host (skipped mac2: takes only mac)", brief)

        with tempfile.TemporaryDirectory() as d:
            home = Path(d) / "home"
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                store.submit_job(queue_name=QUEUE, who="alice", team="default", prio="medium", job_id="J",
                                 label="work", manifest={"workspace": "/w", "shards": [
                                     {"id": "a", "kind": "task", "cmd": ["true"], "cwd": "/w", "cores": 1,
                                      "expected_s": 5.0, "writes": [], "pools": {}, "after": []}]})
                store.update_job_state(job_id="J", shards=[{"shard_id": "a", "state": "ready",
                                                            "blocked_why": "only:allegro-native:mac"}])
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    self.assertEqual(queue_cli(["--home", str(home), "list", "--shards"]), 0)
                text = out.getvalue()
                self.assertIn("wait=skipped:allegro-native(only:mac)", text)
                self.assertIn("(skipped:allegro-native(only:mac))", text)
                self.assertNotIn("wait=only:allegro-native", text)

                snap = collect(store, cfg, HostSampler())
                [sj] = snap["jobs"]
                self.assertEqual(sj["waits"], [{
                    "why": "only:allegro-native:mac",
                    "label": "skipped:allegro-native(only:mac)",
                    "glyph": "⚙",
                    "words": "no eligible host (skipped allegro-native: takes only mac)",
                }])
                plain_top = Style(glyphs=False).waits(sj["waits"])
                self.assertEqual(plain_top, "[wait=skipped:allegro-native(only:mac)] ")

                if shutil.which("node"):
                    page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
                    script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const job = JSON.parse(process.argv[2]);
const el = (tag, attrs = {}, ...kids) => ({ tag, attrs, kids: kids.flat().filter(k => k != null) });
const textOf = n => typeof n === "string" ? n : (n.attrs?.text ?? "") + (n.kids || []).map(textOf).join("");
const fn = eval(
  "const valueToken = x => x; const nameToken = x => x; const kv = () => el('div'); "
  + "const when = () => 'now'; const cores = () => '0c'; const cpuSplit = () => ''; const gib = () => '0G';\n"
  + page.match(/^function jobState\(.*?^}/ms)[0] + "\n"
  + page.match(/^function jobCard\(.*?^}/ms)[0] + "\n[jobState, jobCard]"
);
const stateEl = fn[0](job);
const cardText = textOf(stateEl.kids[0].attrs.card[1]());
assert.ok(cardText.includes("waits: no eligible host (skipped allegro-native: takes only mac)"), cardText);
assert.ok(!cardText.includes("waits for allegro-native"), cardText);
const detailText = fn[1](job).map(textOf).join(" ");
assert.ok(detailText.includes("skipped:allegro-native(only:mac)"), detailText);
assert.ok(!detailText.includes("only:allegro-native:mac"), detailText);
"""
                    subprocess.run(["node", "-e", script, str(page), json.dumps(sj)], check=True)
            finally:
                store.close()


class TestWorker(unittest.TestCase):
    def test_the_worker_publishes_its_machines_only(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            root = Path(os.path.realpath(d))
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            cfg.queues[QUEUE] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5)
            store = LocalStore(cfg)
            try:
                with Cluster(store, cfg, root, coordinator=False) as c:
                    wcfg = worker_config(cfg, root / "git")
                    c.add_worker("mac2", cfg=dataclasses.replace(wcfg, machine=dataclasses.replace(wcfg.machine,
                                                                                                    only=["mac"])))
                    c.tick_workers()
                    self.assertEqual(store.get_queue_meta(QUEUE, worker_state_key("mac2"))["only"], ["mac"])
            finally:
                store.close()


class TestConfig(unittest.TestCase):
    def test_only_is_a_list_of_names(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "config.toml").write_text('[machine]\nonly = ["mac", "gpu", "mac"]\n', encoding="utf-8")
            self.assertEqual(load_config(home=home, allow_unsafe_fs=True).machine.only, ["gpu", "mac"])
            (home / "config.toml").write_text('[machine]\nonly = "mac"\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "machine.only must be a list of capability names"):
                load_config(home=home, allow_unsafe_fs=True)
            (home / "config.toml").write_text("", encoding="utf-8")
            self.assertEqual(load_config(home=home, allow_unsafe_fs=True).machine.only, [])


if __name__ == "__main__":
    unittest.main()
