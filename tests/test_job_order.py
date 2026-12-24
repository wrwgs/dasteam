# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The dashboard's job list: a stable order (running, then waiting; priority, then age) and a job
table whose column widths do not follow the figures."""

from __future__ import annotations

import os
import re
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from dasteam.config import load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.manifest import validate_manifest
from dasteam.store.db import LocalStore
from dasteam.tui.snapshot import collect
from dasteam.util import host_name

os.environ["DASTEAM_CGROUP"] = "off"

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


def _sampler() -> Any:
    m = HostMetrics(32, 32.0, 0.0, 100.0, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)
    return SimpleNamespace(sample=lambda interval_s=0.0: m)


class TestJobOrder(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def submit(self, job_id: str, prio: str, *, running: bool, approval: str | None = None) -> None:
        """A one-shard job; ids are submitted in age order and sort the same way."""
        shards = [{"id": "s0", "kind": "task", "cmd": ["true"], "cores": 1, "after": []}]
        m, _ = validate_manifest({"version": 2, "workspace": str(self.root), "shards": shards},
                                 queue_cfg=self.cfg.queue_config("default"))
        self.store.submit_job(job_id=job_id, queue_name="default", who="Alice", team="default", prio=prio,
                              label=job_id, manifest=m, approval=approval)
        if running:
            self.store.update_job_state(job_id=job_id, state="running", shards=[
                {"shard_id": "s0", "state": "running", "started_at": time.time(), "attempt_host": host_name()}])
        time.sleep(0.002)  # distinct created_at

    def order(self, cpu: dict[str, float] | None = None) -> list[str]:
        self.store.set_queue_meta("default", "last_tick", {
            "t": time.time(), "job_cpu_by_host": {j: {"presto": c} for j, c in (cpu or {}).items()}})
        return [j["id"] for j in collect(self.store, self.cfg, _sampler())["jobs"]]

    def test_running_jobs_keep_their_order_when_their_cpu_swaps(self) -> None:
        self.submit("j-a", "medium", running=True)
        self.submit("j-b", "medium", running=True)
        self.assertEqual(self.order({"j-a": 1.0, "j-b": 6.0}), ["j-a", "j-b"])
        self.assertEqual(self.order({"j-a": 6.0, "j-b": 1.0}), ["j-a", "j-b"])

    def test_a_high_waiting_job_precedes_an_older_medium_one(self) -> None:
        self.submit("j-a", "medium", running=False)
        self.submit("j-b", "low", running=False)
        self.submit("j-c", "high", running=False)
        # A high job awaiting an architect's approval waits as medium: after the older medium one.
        self.submit("j-d", "high", running=False, approval="pending")
        self.assertEqual(self.order(), ["j-c", "j-a", "j-d", "j-b"])

    def test_running_precedes_waiting(self) -> None:
        self.submit("j-a", "high", running=False)
        self.submit("j-b", "low", running=True)
        self.assertEqual(self.order({"j-b": 0.0}), ["j-b", "j-a"])


class TestJobTableWidths(unittest.TestCase):
    """The page's job table has fixed column widths: figures that change between refreshes (CPU,
    memory, age, the running count) and the state glyphs never resize a column."""

    def setUp(self) -> None:
        self.page = PAGE.read_text(encoding="utf-8")

    def test_fixed_layout_and_a_width_for_every_column_but_who(self) -> None:
        self.assertTrue("table.jobs { table-layout: fixed; }" in self.page, "the job table's layout is not fixed")
        self.assertFalse("table-layout: auto" in self.page)
        for col in ("cpu", "mem", "age", "prio", "shards"):
            self.assertRegex(self.page, rf"table\.jobs col\.c-{col} {{ width: [^;]+; }}")
        self.assertNotRegex(self.page, r"col\.c-who")  # the rest of the row
        # The who cell no longer claims the whole row, which fixed layout would add to the others.
        self.assertNotRegex(self.page, r"table\.jobs td\.who {[^}]*width")
        # The state cell wraps a long run of glyphs inside its column instead of widening it.
        [jstate] = re.findall(r"^table\.jobs tr\.joblabel td\.jstate {([^}]*)}", self.page, re.M)  # the wide page's
        self.assertNotIn("nowrap", jstate)

    def test_render_jobs_emits_one_col_per_cell_of_a_job_row(self) -> None:
        [body] = re.findall(r"^function renderJobs\(.*?^}", self.page, re.M | re.S)
        self.assertIn('["cpu", "mem", "age", "prio", "shards", "who"].map(c => el("col", { class: "c-" + c }))', body)
        self.assertIn('el("table", { class: "jobs" }, cols, rows)', body)
        # A job row has those six cells, in that order: CPU, memory, age, priority, shards, who.
        [row] = re.findall(r'rows\.push\(el\("tr", \{ class: "row click job".*?\n    // Underneath', body, re.S)
        cells = re.findall(r'^      el\("td", (\{[^}]*\})', row, re.M)
        self.assertEqual(len(cells), 6, cells)
        self.assertEqual([('"CPU' in c, '"memory"' in c, '"age"' in c, "shardcell" in c, '"who"' in c) for c in cells],
                         [(True, False, False, False, False), (False, True, False, False, False),
                          (False, False, True, False, False), (False, False, False, False, False),
                          (False, False, False, True, False), (False, False, False, False, True)])


if __name__ == "__main__":
    unittest.main()
