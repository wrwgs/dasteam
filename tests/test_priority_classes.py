# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What a priority class does (docs/queue.md, "Priorities, approval and exclusive shards"): shards of
approved `high` jobs start before those of any other class and team, with fair share deciding within
`high` and among the others; and a running shard's CPU share on a busy machine follows its class."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import CgroupV2Backend
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.scheduler import Accounts, History, plan
from dasteam.store.db import LocalStore
from cluster import COMMIT, COORDINATOR, Cluster, git_server_toml, git_workspace, worker_view
from test_git_source import submit_commit

os.environ["DASTEAM_CGROUP"] = "off"  # no worker here may move the test process into a real cgroup

NOW = 1_800_000_000.0


def _job(jid: str, team: str, prio: str, **job: Any) -> dict[str, Any]:
    """A job of one ready shard that needs two cores."""
    return {"id": jid, "who": f"{team}-dev", "team": team, "prio": prio, "state": "queued", "created_at": NOW - 20,
            "manifest": {"source": COMMIT, "shards": [
                {"id": "s", "cores": 2, "expected_s": 30.0, "writes": [], "pools": {}, "key_exact": f"k|{jid}",
                 "key_family": "k"}]},
            "shards": [{"shard_id": "s", "state": "ready", "ready_at": NOW - 20}], **job}


class TestStartOrder(unittest.TestCase):
    def order(self, *jobs: dict[str, Any]) -> list[str]:
        """The jobs in the order they start, one tick each on a machine with room for one shard,
        after team `heavy` used an hour in every class and the others nothing."""
        cfg = QueueConfig(target_cpu=1.0)
        accounts = Accounts()
        for prio in ("high", "medium", "low"):
            accounts.debit(team="heavy", prio=prio, who="heavy-dev", shard_s=3600.0, now=NOW - 60)
        waiting, started = list(jobs), []
        while waiting:
            res = plan(jobs=waiting, running=[], accounts=accounts, history=History([], cfg), cfg=cfg, now=NOW,
                       workers=[worker_view(cfg, COORDINATOR, cores_effective=2.0, mem_headroom_gib=32.0)])
            self.assertEqual(len(res.starts), 1)
            started.append(res.starts[0].job_id)
            waiting = [j for j in waiting if j["id"] != started[-1]]
        return started

    def test_approved_high_starts_before_other_teams_that_used_less(self) -> None:
        for approval in ("approved", None):  # None: a job that needed no approval
            with self.subTest(approval=approval):
                self.assertEqual(self.order(_job("low", "light", "low"), _job("medium", "light", "medium"),
                                            _job("high", "heavy", "high", approval=approval))[0], "high")

    def test_high_that_is_not_approved_is_ordered_as_medium(self) -> None:
        for approval in ("pending", "denied", "lapsed"):
            with self.subTest(approval=approval):
                self.assertEqual(self.order(_job("high", "heavy", "high", approval=approval),
                                            _job("medium", "light", "medium")), ["medium", "high"])

    def test_fair_share_orders_high_among_themselves_and_the_other_classes_together(self) -> None:
        self.assertEqual(
            self.order(_job("heavy-medium", "heavy", "medium"), _job("light-low", "light", "low"),
                       _job("heavy-high", "heavy", "high"), _job("light-high", "light", "high")),
            ["light-high", "heavy-high", "light-low", "heavy-medium"])


class TestCpuShare(unittest.TestCase):
    def test_the_share_is_the_class_weight_over_mediums(self) -> None:
        cfg = QueueConfig()
        self.assertEqual([cfg.class_cpu_share(p) for p in ("high", "medium", "low")], [2.0, 1.0, 1 / 3])
        self.assertEqual(QueueConfig(class_weights={"high": 8.0, "medium": 2.0}).class_cpu_share("high"), 4.0)
        for weights in ({"high": 6.0, "medium": 0.0}, {"high": 0.0, "medium": 3.0}):  # no ratio to take
            self.assertEqual(QueueConfig(class_weights=weights).class_cpu_share("high"), 1.0)

    def test_the_weight_stays_in_the_kernels_range(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            backend = CgroupV2Backend(Path(td) / "dasteam" / "work" / "q")
            got = [(Path(backend.create_unit(f"t{i}", cores=c)["cgroup"]) / "cpu.weight").read_text()
                   for i, c in enumerate((2.0, 1 / 3, 0.001, 128 * 2.0))]
            self.assertEqual(got, ["200", "33", "1", "10000"])

    def test_a_shard_gets_the_share_of_the_class_its_job_runs_in(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(os.path.realpath(td))
            home, ws = root / "home", git_workspace(root / "ws")
            home.mkdir()
            (home / "config.toml").write_text(git_server_toml(root / "git"), encoding="utf-8")
            store = LocalStore(load_config(home=home, allow_unsafe_fs=True))
            self.addCleanup(store.close)
            jobs = {"j-high": ("high", "approved"), "j-asked": ("high", "pending"), "j-medium": ("medium", None),
                    "j-low": ("low", None)}
            with Cluster(store, store.config, root) as cluster:
                for jid, (prio, approval) in jobs.items():
                    manifest, _ = validate_manifest({"version": 1, "workspace": str(ws), "shards": [
                        {"id": "s", "cmd": ["true"], "cores": 1, "after": []}]})
                    submit_commit(store, root / "git", manifest, job_id=jid, queue_name="default", who="alice",
                                  team="default", prio=prio, label=jid, approval=approval)
                backend = cluster.workers[COORDINATOR].containment
                with mock.patch.object(backend, "create_unit", wraps=backend.create_unit) as unit:
                    cluster.run(list(jobs))
            shares = {c.args[0].rsplit("-s-", 1)[0]: c.kwargs["cores"] for c in unit.call_args_list}
            self.assertEqual(shares, {"j-high": 2.0, "j-asked": 1.0, "j-medium": 1.0, "j-low": 1 / 3})


if __name__ == "__main__":
    unittest.main()
