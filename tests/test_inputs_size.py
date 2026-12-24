# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A shard's named `inputs`: validated in the manifest, their count and size taken once at submit
and stored with the shard, and written by the dispatcher into the run's series line and run
record; records and lines written before the fields existed stay readable."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
import zlib
from dataclasses import replace
from pathlib import Path
from unittest import mock

from dasteam.machine_names import MachineNames
from dasteam.config import QueueConfig, load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue import manifest as qm
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.rundata import NeighbourTracker, records_from_logs, record_from_series
from dasteam.queue.runstore import RunStoreReader, decode, encode, runs_path
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from cluster import Cluster, git_server_toml, git_workspace

os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class TestInputsInTheManifest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ws = Path(self.tmp.name) / "ws"
        (self.ws / "src").mkdir(parents=True)
        (self.ws / "src" / "a.lean").write_bytes(b"x" * 100)
        (self.ws / "src" / "b.lean").write_bytes(b"y" * 23)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def manifest(self, *shards: dict) -> dict:
        return {"version": 1, "workspace": str(self.ws), "shards": list(shards)}

    def test_inputs_are_a_list_of_paths(self) -> None:
        for bad in ("src/a.lean", ["src/a.lean", 3], [""], [None]):
            with self.subTest(inputs=bad), self.assertRaisesRegex(UsageError, r"'inputs' must be list\[str\]"):
                validate_manifest(self.manifest({"after": [], "id": "s", "cmd": ["true"], "inputs": bad}))
        norm, _ = validate_manifest(self.manifest({"after": [], "id": "s", "cmd": ["true"], "inputs": ["src/a.lean"]}))
        self.assertEqual(norm["shards"][0]["inputs"], [str(self.ws / "src" / "a.lean")])

    def test_an_input_must_exist_or_be_written_by_an_ancestor(self) -> None:
        with self.assertRaisesRegex(UsageError, "does not exist and is not produced"):
            validate_manifest(self.manifest({"after": [], "id": "s", "cmd": ["true"], "inputs": ["src/gone.lean"]}))
        validate_manifest(self.manifest(
            {"id": "b", "kind": "build", "cmd": ["true"], "outputs": ["out"]},
            {"id": "s", "cmd": ["true"], "after": ["b"], "inputs": ["out/gen.lean", "src/a.lean"]},
        ))

    def test_validation_does_not_size_the_inputs(self) -> None:
        norm, _ = validate_manifest(self.manifest(
            {"after": [], "id": "s", "cmd": ["true"], "inputs": ["src/a.lean"], "inputs_size": {"files": 9}}))
        self.assertNotIn("inputs_size", norm["shards"][0])  # neither taken nor accepted from the manifest

    def test_size_counts_regular_files_and_the_rest_as_unknown(self) -> None:
        src = self.ws / "src"
        self.assertIsNone(qm.inputs_size([]))
        self.assertEqual(qm.inputs_size([str(src / "a.lean"), str(src / "b.lean")]),
                         {"files": 2, "bytes": 123, "unknown": 0})
        # not yet written, a directory, a path that cannot be stat-ed: unknown, never an error
        self.assertEqual(qm.inputs_size([str(src / "a.lean"), str(src / "later.lean"), str(src), "bad\0path"]),
                         {"files": 4, "bytes": 100, "unknown": 3})

    @unittest.skipIf(os.geteuid() == 0, "root reads any file")
    def test_an_unreadable_file_is_still_sized_and_an_unsearchable_dir_is_unknown(self) -> None:
        locked = self.ws / "locked"
        locked.mkdir()
        (locked / "c.lean").write_bytes(b"z" * 7)
        (self.ws / "src" / "a.lean").chmod(0)
        locked.chmod(0)
        try:
            self.assertEqual(qm.inputs_size([str(self.ws / "src" / "a.lean"), str(locked / "c.lean")]),
                             {"files": 2, "bytes": 100, "unknown": 1})
        finally:
            locked.chmod(0o755)
            (self.ws / "src" / "a.lean").chmod(0o644)

    def test_size_inputs_sets_only_shards_that_name_inputs(self) -> None:
        norm, _ = validate_manifest(self.manifest(
            {"after": [], "id": "s", "cmd": ["true"], "inputs": ["src/a.lean", "src/b.lean"]},
            {"after": [], "id": "t", "cmd": ["true"]},
        ))
        qm.size_inputs(norm)
        by_id = {s["id"]: s for s in norm["shards"]}
        self.assertEqual(by_id["s"]["inputs_size"], {"files": 2, "bytes": 123, "unknown": 0})
        self.assertNotIn("inputs_size", by_id["t"])


def _series_line(t: float, **extra: object) -> dict:
    return {"t": t, "job": "j", "shard": "s", "attempt": 1, "worker": None, "key_exact": "p|true",
            "wall_s": 1.0, "exit": 0, "state": "done", "started_at": t - 1.0, "tokens": ["true"],
            "series": {"interval_s": 1.0, "mem_gib": [0.1], "cpu_cores": [1.0]}, **extra}


class TestInputsInTheRunRecord(unittest.TestCase):
    def test_a_series_line_gives_the_record_its_input_fields(self) -> None:
        rec = record_from_series(_series_line(10.0, inputs_size={"files": 3, "bytes": 4096, "unknown": 1}),
                                 NeighbourTracker(MachineNames(coordinators={"q": "here"}), "q"))
        assert rec is not None
        self.assertEqual((rec.input_files, rec.input_bytes, rec.input_unknown), (3, 4096, 1))
        self.assertEqual(decode(encode(rec)), rec)

    def test_lines_and_records_without_the_fields_stay_readable(self) -> None:
        rec = record_from_series(_series_line(10.0), NeighbourTracker(MachineNames(coordinators={"q": "here"}), "q"))
        assert rec is not None
        self.assertEqual((rec.input_files, rec.input_bytes, rec.input_unknown), (None, None, None))
        bad = record_from_series(_series_line(10.0, inputs_size={"files": "3", "bytes": -1, "unknown": True}),
                                 NeighbourTracker(MachineNames(coordinators={"q": "here"}), "q"))
        self.assertEqual(bad, rec)
        old = json.loads(zlib.decompress(encode(replace(rec, input_files=2, input_bytes=5, input_unknown=0))))
        for k in ("input_files", "input_bytes", "input_unknown"):
            del old[k]  # a record stored before the fields existed
        self.assertEqual(decode(zlib.compress(json.dumps(old).encode())), rec)


class TestInputsThroughSubmitAndDispatch(unittest.TestCase):
    """`queue submit` takes the size once; real dispatcher ticks write it into the run's series line
    and run record without reading the inputs again."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.ws = Path(self.tmp.name) / "ws"
        self.ws.mkdir()
        (self.ws / "a.lean").write_bytes(b"a" * 1000)
        (self.ws / "b.lean").write_bytes(b"b" * 24)
        git_workspace(self.ws)
        self.home.mkdir()
        (self.home / "config.toml").write_text(git_server_toml(Path(self.tmp.name) / "git"))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.queues["default"] = QueueConfig(name="default", mem_reserve_gib=0.0, mem_kill_gib=0.0)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="h", agent="Hector", topics=["t"], status="testing")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_", "QUEUE_"))}
        self._env = mock.patch.dict(os.environ, env, clear=True)
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self.store.close()
        self.tmp.cleanup()

    def q(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = queue_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def test_size_is_taken_at_submit_and_recorded_with_each_run(self) -> None:
        shards = [
            {"id": "gen", "kind": "build", "cmd": [sys.executable, "-c", "import time; time.sleep(1.2)", "gen"],
             "outputs": ["out"], "cores": 1, "expected_s": 30},
            {"id": "use", "kind": "task", "after": ["gen"], "cores": 1, "expected_s": 30,
             "cmd": [sys.executable, "-c", "import time; time.sleep(1.2)", "use"],
             "inputs": ["a.lean", "b.lean", "out/gen.lean"]},
            {"after": [], "id": "plain", "kind": "task", "cores": 1, "expected_s": 30,
             "cmd": [sys.executable, "-c", "import time; time.sleep(1.2)", "plain"]},
        ]
        mf = self.ws / "m.json"
        mf.write_text(json.dumps({"version": 1, "workspace": str(self.ws), "shards": shards}))
        rc, out, err = self.q("submit", "--who", "Hector", "--manifest", str(mf))
        self.assertEqual(rc, 0, err)
        jid = out.split()[0]
        specs = {s["id"]: s for s in self.store.get_job(jid)["manifest"]["shards"]}
        want = {"files": 3, "bytes": 1024, "unknown": 1}  # out/gen.lean is written later, by `gen`
        self.assertEqual(specs["use"]["inputs_size"], want)
        self.assertNotIn("inputs_size", specs["plain"])

        # taken once: a change of an input after the submit does not reach the record
        (self.ws / "a.lean").write_bytes(b"a" * 5000)
        with Cluster(self.store, self.cfg, self.ws.parent) as c:
            c.run(jid)
        disp = c.disp
        self.assertEqual(self.store.get_job(jid)["state"], "done")
        lines = {ln["shard"]: ln for ln in map(json.loads, disp.series_log.path.read_text().splitlines())}
        self.assertEqual(lines["use"]["inputs_size"], want)
        self.assertNotIn("inputs_size", lines["plain"])
        self.assertNotIn("inputs_size", lines["gen"])
        with RunStoreReader(runs_path(self.cfg.home, "default")) as rd:
            recs = {r.key_exact: r for r in rd}
        use, plain = recs[specs["use"]["key_exact"]], recs[specs["plain"]["key_exact"]]
        self.assertEqual((use.input_files, use.input_bytes, use.input_unknown), (3, 1024, 1))
        self.assertEqual((plain.input_files, plain.input_bytes, plain.input_unknown), (None, None, None))
        # a rebuild from the logs gives the same records
        rebuilt = {r.key_exact: r for r in records_from_logs([disp.events.path], [disp.series_log.path],
                                                             MachineNames.from_record(disp.store.machine_names()),
                                                             disp.queue_name)}
        self.assertEqual(rebuilt[use.key_exact], use)


if __name__ == "__main__":
    unittest.main()
