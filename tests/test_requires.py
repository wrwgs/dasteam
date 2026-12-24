# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A shard states `requires`: the installed software it needs, by names the dispatcher's config
defines (`[capabilities]`, each with a probe command). Every host runs the probes at its start
(the dispatcher for its own host, each worker the dispatcher's probes from its command) and
publishes the set it has; placement considers only hosts whose set holds every name a shard
requires (a shard placed where its job's builds have not run has them run there). While no
online host has them the shard waits, with the reason in `queue show`; a name that is not defined is refused at submit, naming
the defined ones; a job that requires nothing is placed as before."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import Accounts, History, PlanEstimate, WorkerView, plan
from dasteam.queue.worker import QueueWorker, worker_cmd_key, worker_state_key
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE, UsageError
from cluster import GIT_ENV, git_server_toml, git_workspace
from test_git_source import worker_config
from test_job_placement import BUILD_JOB, NO_BUILD_JOB, QUEUE, FakeTreeWorker, _Case, commit_of

TORCH = {"torch": "exit 0"}  # the probe's command; replaced per host in these tests


class FakeCapWorker(FakeTreeWorker):
    """The fake worker of `test_job_placement`, which also publishes the capabilities it has
    (`has`), as probed by the dispatcher's probes from its command, as `queue worker` does once
    its probes have run (`has` None: still probing, nothing published)."""

    def __init__(self, *a: Any, has: set[str] | None = None, **kw: Any) -> None:
        super().__init__(*a, **kw)
        self.has = has

    def tick(self) -> None:
        super().tick()
        if self.has is None:
            return
        probes = (self.store.get_queue_meta(QUEUE, worker_cmd_key(self.name)) or {}).get("capabilities") or {}
        state = self.store.get_queue_meta(QUEUE, worker_state_key(self.name))
        state["capabilities"] = {"probes": probes, "has": sorted(n for n in probes if n in self.has),
                                 "absent": {n: "the probe exited 1" for n in probes if n not in self.has}}
        self.store.set_queue_meta(QUEUE, worker_state_key(self.name), state)


class _CapCase(_Case):
    """The coordinator's build server and mac2 of `test_job_placement`; the dispatcher defines
    `torch`, which the coordinator has when `local_has_torch` and mac2 when `mac2_has_torch`."""

    local_has_torch = False
    mac2_has_torch = False

    def setUp(self) -> None:
        super().setUp()
        self.cfg.capabilities = {"torch": "exit 0"}
        self.c.restart()  # with the probes
        self.home = FakeCapWorker(self.store, self.c.coordinator, has={"torch"} if self.local_has_torch else set())
        self.worker = FakeCapWorker(self.store, "mac2", cpu_budget=self.mac2_cores,
                                    has={"torch"} if self.mac2_has_torch else set())
        self.rounds(1)  # each build server gets the probes in its command and publishes what it has

    @staticmethod
    def requiring(shards: list[dict], **requires: list[str]) -> list[dict]:
        return [dict(s, requires=requires[s["id"]]) if s["id"] in requires else s for s in shards]

    def show(self, job_id: str) -> str:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.root / "home"), "show", job_id]), 0)
        return out.getvalue()


class TestOnlyTheWorkerHasIt(_CapCase):
    """Both hosts have 8 cores: without requires a job ties and goes home (`TestTie`)."""

    local_cores = 8.0
    mac2_has_torch = True

    def test_a_job_requiring_nothing_still_goes_home(self) -> None:
        self.submit("j", BUILD_JOB)
        job = self.ticks("j")
        self.assertEqual((job["state"], self.worker.started), ("done", []))

    def test_a_job_requiring_a_name_only_the_worker_has_runs_there(self) -> None:
        self.submit("j", self.requiring(BUILD_JOB, B=["torch"], T1=["torch"], T2=["torch"]))
        job = self.ticks("j")
        self.assertEqual((job["state"], sorted(self.worker.started)), ("done", ["B", "T1", "T2"]))
        self.assertEqual(self.placed("j", "B")["finish_s"], {"mac2": 30.0})  # the coordinator is not weighed


class TestOnlyTheCoordinatorHasIt(_CapCase):
    """The coordinator has 1 core, mac2 8: without requires a job of width 2 goes to mac2."""

    local_has_torch = True

    def test_a_job_requiring_nothing_still_goes_to_the_worker(self) -> None:
        self.submit("j", BUILD_JOB)
        self.ticks("j")
        self.assertEqual(sorted(self.worker.started), ["B", "T1", "T2"])

    def test_a_shard_requiring_a_name_only_this_host_has_runs_here_after_its_build(self) -> None:
        """Only T2 requires torch: B and T1 run on mac2 (as without requires), T2 here, after B
        has run here too (`B@coordinator`)."""
        self.submit("j", self.requiring(BUILD_JOB, T2=["torch"]))
        job = self.ticks("j")
        rows = self.rows(job)
        self.assertEqual((job["state"], self.worker.started), ("done", ["B", "T1"]))
        self.assertEqual(list(self.placed("j", "T2")["finish_s"]), [self.c.coordinator])
        self.assertEqual((self.on_mac2(rows["T2"]), rows[f"B@{self.c.coordinator}"]["state"]), (False, "done"))


class TestNoHostHasIt(_CapCase):
    def test_the_shard_waits_with_the_reason_until_a_host_has_it(self) -> None:
        """A job without builds is placed per shard: t1 waits for a host with torch, t2, which
        requires nothing, runs."""
        self.submit("j", self.requiring(NO_BUILD_JOB, t1=["torch"]))
        self.until(lambda: self.rows(self.store.get_job("j"))["t2"]["state"] == "done")
        self.rounds(2)
        job = self.store.get_job("j")
        self.assertEqual(job["state"], "running")  # waits, never fails
        self.assertEqual((self.rows(job)["t1"]["state"], self.rows(job)["t1"]["blocked_why"]), ("ready", "needs:torch"))
        shown = self.show("j")
        self.assertIn("t1 needs torch: no online host has it", shown)
        self.assertIn("wait=needs:torch", shown)
        # mac2 starts again, now with torch: t1 runs there
        self.worker.has = {"torch"}
        job = self.ticks("j")
        self.assertEqual((job["state"], self.on_mac2(self.rows(job)["t1"])), ("done", True))

    def test_a_worker_still_probing_has_none(self) -> None:
        """mac2 has torch but has not published its probes' result yet: the job waits."""
        self.worker.has = None
        self.submit("j", self.requiring(NO_BUILD_JOB, t1=["torch"]))
        self.rounds(3)
        self.assertEqual(self.store.get_job("j")["shards"][0]["blocked_why"], "needs:torch")


class TestNoRequiresPlacesAsBefore(unittest.TestCase):
    """`plan()` alone: with jobs that require nothing, the hosts' capabilities change nothing."""

    def test_same_plan_with_and_without_capabilities(self) -> None:
        def spec(sid: str, cores: int, after: list[str] | None = None) -> dict:
            return {"id": sid, "kind": "task", "cmd": ["run", sid], "cwd": "/w", "cores": cores, "expected_s": 60.0,
                    "writes": [], "pools": {}, "after": after or [], "key_exact": f"c:{sid}", "key_family": f"f:{sid}"}

        def job(jid: str, specs: list[dict], created: float) -> dict:
            return {"id": jid, "state": "queued", "prio": "medium", "who": "alice", "team": "default",
                    "created_at": created, "manifest": {"workspace": "/w", "source": commit_of("/w"), "shards": specs},
                    "shards": [{"shard_id": s["id"], "state": "pending" if s["after"] else "ready", "ready_at": created}
                               for s in specs]}

        jobs = [job(f"J{i}", [spec(f"a{i}", 1 + i % 3), spec(f"b{i}", 2, [f"a{i}"])], 100.0 + i) for i in range(8)]

        def run(caps: frozenset[str]) -> Any:
            def est(cand: Any, worker: str | None) -> PlanEstimate:
                return PlanEstimate(typical_gib=1.0, bound_gib=1.0, mean_gib=None, cores=float(cand.spec["cores"]),
                                    expected_s=60.0 * (0.5 if worker == "mac2" else 1.0))
            workers = [WorkerView(name="coordinator", allow_exclusive=True, checkouts=True,
                                  cpu_budget=4.0, avail_room_gib=20.0, capabilities=caps),
                       WorkerView(name="mac2", checkouts=True, cpu_budget=6.0,
                                  avail_room_gib=20.0, capabilities=caps)]
            res = plan(jobs=json.loads(json.dumps(jobs)), running=[], accounts=Accounts(), history=History(),
                       cfg=QueueConfig(max_starts_per_tick=8), now=200.0, workers=workers, estimate=est)
            return ([(c.job_id, c.shard_id, c.worker) for c in res.starts], res.placed, res.blocked_reasons)

        self.assertEqual(run(frozenset({"torch", "cuda"})), run(frozenset()))


class _SubmitCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.ws = git_workspace(self.root / "ws")
        self.home = self.root / "home"
        self.write_config()
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def write_config(self, queue_lines: str = "", queue: str = "default") -> None:
        """The home's config: a git server on this machine (`git_server_toml`), with `queue_lines`
        in the table of `queue`."""
        self.home.mkdir(exist_ok=True)
        (self.home / "config.toml").write_text(git_server_toml(self.root / "git", queue, queue_lines))

    def dispatcher_defines(self, probes: dict[str, str]) -> None:
        """A dispatcher with `probes` in its config ran a tick: it published them."""
        self.cfg.capabilities = dict(probes)
        disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE)
        try:
            disp.tick()
        finally:
            disp._release_lock()

    def submit(self, *argv: str) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            rc = queue_cli(["--home", str(self.home), "submit", "--who", "Hector", "--no-notify", *argv])
        return rc, err.getvalue()

    def single(self, *requires: str) -> tuple[int, str]:
        flags = [a for n in requires for a in ("--requires", n)]
        return self.submit("--cwd", str(self.ws), "--no-writes", "--after", "none", *flags, "--", "true")

    def stored_shards(self) -> list[dict]:
        [job] = self.store.list_jobs(queue_name=QUEUE, active_only=True, limit=10)
        return job["manifest"]["shards"]


class TestSubmit(_SubmitCase):
    def test_an_unknown_name_is_refused_naming_the_defined_ones(self) -> None:
        self.dispatcher_defines({"torch": "exit 0", "cuda": "exit 0"})
        rc, err = self.single("torch", "tensorflow")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("shard 'main' requires tensorflow: not a capability the dispatcher defines "
                      "(defined: cuda, torch)", err)
        self.assertEqual(self.store.list_jobs(queue_name=QUEUE, active_only=True, limit=10), [])

    def test_an_unknown_name_in_a_manifest_is_refused(self) -> None:
        self.dispatcher_defines({"torch": "exit 0"})
        path = self.root / "m.json"
        path.write_text(json.dumps({"label": "m", "workspace": str(self.ws), "shards": [
            {"id": "t", "cmd": ["true"], "after": [], "requires": ["gpu"]}]}))
        rc, err = self.submit("--manifest", str(path))
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("shard 't' requires gpu: not a capability the dispatcher defines (defined: torch)", err)

    def test_no_name_is_defined_before_a_dispatcher_published_them(self) -> None:
        rc, err = self.single("torch")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("(defined: none)", err)

    def test_defined_names_are_kept_in_the_shard(self) -> None:
        self.dispatcher_defines({"torch": "exit 0", "cuda": "exit 0"})
        self.assertEqual(self.single("torch", "cuda", "torch")[0], 0)
        self.assertEqual(self.stored_shards()[0]["requires"], ["cuda", "torch"])

    def test_a_shard_without_requires_is_stored_as_before(self) -> None:
        self.assertEqual(self.single()[0], 0)
        self.assertNotIn("requires", self.stored_shards()[0])

    def test_requires_must_be_a_list_of_names(self) -> None:
        with self.assertRaisesRegex(UsageError, "'requires' must be a list of capability names"):
            validate_manifest({"workspace": str(self.ws), "shards": [{"id": "t", "cmd": "x", "after": [],
                                                                       "requires": "torch"}]},
                              base_dir=self.ws, check_paths=False)

    def test_generator_receives_defined_capabilities_in_queue_run_and_graph(self) -> None:
        (self.ws / "gen.py").write_text(
            "import json, os\n"
            "caps = [c for c in os.environ.get('QUEUE_CAPABILITIES', '').split(',') if c]\n"
            "print(json.dumps({'shards': [{'id': 's', 'kind': 'task', 'after': [], 'cmd': ['true'], "
            "'requires': [c for c in ('node', 'torch') if c in caps], "
            "'env': {'SAW_CAPS': os.environ.get('QUEUE_CAPABILITIES', '<unset>')}}]}))\n",
            encoding="utf-8",
        )
        (self.ws / "queue.toml").write_text(
            'version = 1\nproject = "demo"\nqueue = "default"\n'
            '[generators.g]\ncmd = ["python3", "${QUEUE_TOML_DIR}/gen.py"]\n'
            '[recipes.r]\ngenerator = "g"\n',
            encoding="utf-8",
        )
        import subprocess
        git_env = {**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, **GIT_ENV}
        subprocess.run(["git", "-C", str(self.ws), "add", "gen.py", "queue.toml"], env=git_env, check=True, capture_output=True)
        subprocess.run(["git", "-C", str(self.ws), "commit", "-m", "add recipe"], env=git_env, check=True, capture_output=True)

        # With no capabilities defined: QUEUE_CAPABILITIES="" and queue run succeeds.
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), "--file", str(self.ws / "queue.toml"),
                            "graph", "r", "--print"])
        self.assertEqual(rc, 0, err.getvalue())
        m0 = json.loads(out.getvalue())
        self.assertEqual(m0["shards"][0].get("requires", []), [])
        self.assertEqual(m0["shards"][0]["env"]["SAW_CAPS"], "")

        # With torch and node defined: QUEUE_CAPABILITIES="node,torch" (sorted).
        self.dispatcher_defines({"torch": "exit 0", "node": "exit 0"})
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), "--file", str(self.ws / "queue.toml"),
                            "run", "r", "--who", "Hector", "--no-notify"])
        self.assertEqual(rc, 0, err.getvalue())
        sh = self.stored_shards()[0]
        self.assertEqual(sh["requires"], ["node", "torch"])
        self.assertEqual(sh["env"]["SAW_CAPS"], "node,torch")


class TestProbes(_SubmitCase):
    def worker(self) -> QueueWorker:
        w = QueueWorker(self.store, worker_config(self.cfg), name="mac2", queue_name=QUEUE, containment=PosixPgidBackend(),
                        work_home=self.home, checkouts_dir=self.home / "checkouts")
        self.addCleanup(w._release_lock)
        return w

    def probed(self, w: QueueWorker) -> dict[str, Any] | None:
        self.assertIsNotNone(w._prober.wait(30.0))
        return w.tick().get("capabilities")

    def test_a_worker_publishes_the_set_its_probes_found_at_each_start(self) -> None:
        marker = self.root / "installed"
        probes = {"yes": "exit 0", "no": "exit 3", "file": f"test -e {marker}"}
        self.store.set_queue_meta(QUEUE, worker_cmd_key("mac2"), {"t": 1.0, "capabilities": probes})
        w = self.worker()
        w.tick()
        got = self.probed(w)
        self.assertEqual((got["probes"], got["has"], got["absent"]),
                         (probes, ["yes"], {"no": "the probe exited 3", "file": "the probe exited 1"}))
        # The software is installed: this worker probed at its start and does not probe again...
        marker.write_text("")
        self.assertEqual(self.probed(w)["has"], ["yes"])
        # ...its next start does
        w._release_lock()
        w = self.worker()
        w.tick()
        self.assertEqual(self.probed(w)["has"], ["file", "yes"])

    def test_a_worker_takes_the_probes_from_the_dispatcher_not_its_own_config(self) -> None:
        self.cfg.capabilities = {"own": "exit 0"}
        self.store.set_queue_meta(QUEUE, worker_cmd_key("mac2"), {"t": 1.0})
        w = self.worker()
        self.assertNotIn("capabilities", w.tick())
        self.assertIsNone(w._prober.wait(1.0))  # nothing probed

    def test_a_probe_that_times_out_is_absent_and_blocks_nothing(self) -> None:
        from dasteam.queue.capabilities import Prober

        p = Prober(timeout_s=0.3)
        t0 = time.monotonic()
        p.start({"slow": "sleep 30"})
        self.assertIsNone(p.result())
        self.assertLess(time.monotonic() - t0, 0.25)  # it runs on the prober's thread
        got = p.wait(10.0)
        self.assertLess(time.monotonic() - t0, 5.0)
        self.assertEqual((got.has, got.absent), ([], {"slow": "the probe timed out after 0.3 s"}))

    def test_the_dispatcher_publishes_the_probes_and_sends_them_to_workers(self) -> None:
        self.cfg.capabilities = {"yes": "exit 0", "no": "exit 1"}
        disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE)
        self.addCleanup(disp._release_lock)
        self.store.set_queue_meta(QUEUE, worker_state_key("mac2"), {"name": "mac2", "t": time.time(), "units": {}})
        tick = disp.tick()
        self.assertIsNone(tick["workers"]["mac2"]["capabilities"])  # it has not probed yet
        self.assertEqual(self.store.get_queue_meta(QUEUE, "capabilities"), {"probes": {"yes": "exit 0", "no": "exit 1"}})
        self.assertEqual(self.store.get_queue_meta(QUEUE, worker_cmd_key("mac2"))["capabilities"],
                         {"yes": "exit 0", "no": "exit 1"})

    def test_a_set_probed_by_other_probes_counts_as_none(self) -> None:
        from dasteam.queue.capabilities import host_set

        probes = {"torch": "python3 -c 'import torch'"}
        self.assertEqual(host_set({"probes": probes, "has": ["torch"]}, probes), frozenset({"torch"}))
        self.assertEqual(host_set({"probes": {"torch": "exit 0"}, "has": ["torch"]}, probes), frozenset())
        self.assertEqual(host_set(None, probes), frozenset())


class TestConfig(unittest.TestCase):
    def test_capabilities_are_read_from_the_config(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / "config.toml").write_text('[capabilities]\ntorch = "python3 -c \'import torch\'"\n')
            self.assertEqual(load_config(home=home, allow_unsafe_fs=True).capabilities,
                             {"torch": "python3 -c 'import torch'"})
            (home / "config.toml").write_text('[capabilities]\n"bad name" = "true"\n')
            with self.assertRaisesRegex(ValueError, "name 'bad name'"):
                load_config(home=home, allow_unsafe_fs=True)


if __name__ == "__main__":
    unittest.main()
