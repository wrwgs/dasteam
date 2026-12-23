"""A build is asked for on a host only when its outputs bind the start of the shard placed there
(docs/scheduling.md, "Build outputs per machine"): a shard that waits there longer for the work ahead, a
core floor or memory may still be placed elsewhere, since placement is revised every tick. And a
build asked for on a host that no shard placed in a tick needs there, not started, is withdrawn."""

from __future__ import annotations

import json
import sys
import unittest
from typing import Any

from dasteam.config import QueueConfig, load_config
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import PlanResult, instance_id
from dasteam.store.db import LocalStore

from cluster import COORDINATOR, Cluster
from test_archive_placement import _backlog, _from_home, _plan
from test_shard_placement import _job, _running, _spec, _view
from test_git_source import submit_commit
from test_host_trees import TempDirCase, _metrics
from test_archive_transfer import _git


class TestAskWhenTheOutputsBind(unittest.TestCase):
    def test_a_shard_that_waits_longer_for_the_work_ahead_asks_nothing_yet(self) -> None:
        # The coordinator, which has B's outputs, is full for 30 minutes; mac2 for 500 s, longer
        # than a fetch of B's outputs there: the shard is placed on mac2 and waits there for its
        # cores, not for the outputs, so nothing is asked yet; it still needs them there.
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
                   _view("mac2", 16.0, _running("mac2", 16, ends_in_s=500.0))]
        res = _plan([_backlog(1)], workers, build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.placed[("j", "T0")]["host"], "mac2")
        self.assertEqual((res.host_builds, res.fetch, res.packs), ([], {}, []))
        self.assertEqual(res.wanted, {("j", "B", "mac2")})

    def test_a_shard_whose_start_the_outputs_bind_asks_for_them(self) -> None:
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
                   _view("mac2", 16.0, _running("mac2", 16, ends_in_s=5.0))]
        res = _plan([_backlog(1)], workers, build_s=600.0, fetch_from=_from_home(None))
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.fetch, {("j", "B", "mac2"): COORDINATOR})
        self.assertEqual(res.wanted, {("j", "B", "mac2")})

    def _behind_one_long_shard(self, *jobs: dict[str, Any], **mac2: Any) -> PlanResult:
        """T0 of `j` and `jobs`; the coordinator, which has B's outputs, is full for 30 minutes, and
        mac2 runs one 4-core shard for 900 s on its 16 cores: a drain of 225 s, longer than the 8 s
        build, with 12 cores free."""
        workers = [_view(COORDINATOR, 22.0, _running(COORDINATOR, 22, ends_in_s=1800.0)),
                   _view("mac2", 16.0, _running("mac2", 1, ends_in_s=900.0, cores=4.0), **mac2)]
        res = _plan([*jobs, _backlog(1)], workers, build_s=8.0, fetch_from=None)
        self.assertEqual(res.placed[("j", "T0")]["host"], "mac2")
        self.assertEqual(res.wanted, {("j", "B", "mac2")})
        return res

    def test_a_shard_with_its_cores_free_on_a_mostly_idle_host_asks_for_its_builds(self) -> None:
        res = self._behind_one_long_shard()
        self.assertEqual(res.host_builds, [("j", "B", "mac2")])
        self.assertEqual(res.placed[("j", "T0")]["start_s"], 8.0)
        self.assertEqual(res.placed[("j", "T0")]["finish_s"]["mac2"], 38.0)

    def test_shards_placed_earlier_in_the_pass_take_the_free_cores(self) -> None:
        for n, asked, bound_by_ready in ((11, [("j", "B", "mac2")], True), (12, [], False)):
            first = _job("first", [_spec(f"F{i}") for i in range(n)])
            first["created_at"] = 800.0
            for sh in first["shards"]:
                sh["ready_at"] = 800.0
            res = self._behind_one_long_shard(first)
            self.assertEqual({res.placed[("first", f"F{i}")]["host"] for i in range(n)}, {"mac2"})
            self.assertEqual(res.host_builds, asked, n)
            if bound_by_ready:
                self.assertEqual(res.placed[("j", "T0")]["start_s"], 8.0, n)
            else:
                self.assertGreater(res.placed[("j", "T0")]["start_s"], 8.0, n)

    def test_a_shard_with_free_cores_that_waits_longer_for_memory_asks_nothing_yet(self) -> None:
        res = self._behind_one_long_shard(avail_room_gib=0.2)
        self.assertEqual(res.host_builds, [])
        self.assertEqual(res.placed[("j", "T0")]["start_s"], 900.0)

    def test_bound_instance_ahead_consumes_free_cores_for_both_start_and_ask(self) -> None:
        # A bound build instance on mac2 (12 cores) placed earlier in the pass consumes mac2's
        # remaining 12 free cores, so T0 falls back to drain for both start_s and build asking.
        bound = _job("early", [_spec("E", kind="build", cores=12, expected_s=60.0)], states={"E": "done"})
        bound["created_at"] = 800.0
        bound["shards"].append({"shard_id": instance_id("E", "mac2"), "instance_of": "E",
                                "state": "ready", "ready_at": 800.0})
        res = self._behind_one_long_shard(bound)
        self.assertGreater(res.placed[("j", "T0")]["start_s"], 8.0)
        self.assertEqual(res.host_builds, [])


class TestWithdraw(TempDirCase):
    def test_a_build_asked_for_that_no_placed_shard_needs_is_withdrawn(self) -> None:
        ws = self.tmp / "ws"
        ws.mkdir()
        (ws / "src.txt").write_text("v1")
        _git(ws, "init", "--quiet")
        _git(ws, "add", ".")
        _git(ws, "commit", "--quiet", "-m", "source")
        git_root = self.tmp / "git"
        cfg = load_config(home=self.tmp / "home")
        qcfg = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, git_root=str(git_root), pin_teams=["default"])
        cfg.queues["default"] = qcfg
        store = LocalStore(cfg)
        c = Cluster(store, cfg, self.tmp, lock=False)
        c.load = {c.coordinator: _metrics()}
        try:
            raw = {"workspace": str(ws), "shards": [
                {"id": "B", "kind": "build", "cmd": [sys.executable, "-c", "open('built', 'w')"], "outputs": ["built"],
                 "cores": 1, "mem_gib": 0.5, "expected_s": 5},
                {"id": "T", "kind": "task", "after": ["B"], "cores": 1, "mem_gib": 0.5, "expected_s": 5,
                 "no_writes": True, "cmd": [sys.executable, "-c", "pass"]}]}
            manifest, _ = validate_manifest(raw, base_dir=ws, cores_budget=16, queue_cfg=qcfg)
            # Pinned to a host that is not online: no shard of it is placed anywhere.
            manifest["pin"] = {"host": "away"}
            submit_commit(store, git_root, manifest, job_id="j", queue_name="default", who="alice", team="default",
                          prio="medium", label="j")
            # B asked for on the coordinator (by a placement of an earlier tick), not started.
            iid = instance_id("B", c.coordinator)
            store.update_job_state(job_id="j", instances=[{"shard_id": iid, "instance_of": "B"}],
                                   shards=[{"shard_id": iid, "state": "ready", "ready_at": 0.0}],
                                   build_hosts=[{"build_id": "B", "host": c.coordinator, "state": "pending", "run": iid}])
            c.tick()
            job = store.get_job("j")
            row = next(s for s in job["shards"] if s["shard_id"] == iid)
            self.assertEqual((row["state"], row["attempt_token"]), ("cancelled", None), json.dumps(job["shards"]))
            self.assertEqual(job["build_hosts"], [])
            self.assertEqual([e["shard"] for e in c.events("host_build_withdrawn")], [iid])
        finally:
            c.close()
            store.close()


if __name__ == "__main__":
    unittest.main()
