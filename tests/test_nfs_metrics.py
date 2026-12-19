"""Tests for NFS client latency sampling (`/proc/self/mountstats`) and where it is logged."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import (
    NfsSampler,
    nfs_interval_summary,
    nfs_meta_overall,
    nfs_op_group,
    parse_mountstats,
)
from dasteam.queue import runner
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore
from dasteam.tui.top import Style, _format_workers_line
from test_git_source import worker_config


def _nfs_mount(device: str, mount: str, fstype: str, ops: dict[str, tuple[int, ...]]) -> str:
    lines = [
        f"device {device} mounted on {mount} with fstype {fstype} statvers=1.1",
        "\topts:\trw,vers=4.2,rsize=1048576,wsize=1048576,hard,proto=tcp",
        "\tage:\t12345",
        "\tevents:\t1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27",
        "\tbytes:\t1 2 3 4 5 6 7 8",
        "\tRPC iostats version: 1.1  p/v: 100003/4 (nfs)",
        "\txprt:\ttcp 0 0 1 0 2 3 3 0 3 0 2 0 0",
        "\tper-op statistics",
    ]
    lines += [f"\t{op:>12}: " + " ".join(str(v) for v in vals) for op, vals in ops.items()]
    return "\n".join(lines) + "\n"


def _ops(getattr_: tuple[int, int, int], lookup: tuple[int, int, int], access: tuple[int, int, int],
         read: tuple[int, int, int], write: tuple[int, int, int], *, errors: bool = False) -> dict[str, tuple[int, ...]]:
    """Per-op counters from (ops, rtt_ms, execute_ms); the other columns are filler."""
    def row(v: tuple[int, int, int]) -> tuple[int, ...]:
        ops, rtt, exe = v
        base = (ops, ops, 0, ops * 200, ops * 300, max(0, exe - rtt), rtt, exe)
        return base + ((0,) if errors else ())
    return {
        "NULL": (0, 0, 0, 0, 0, 0, 0, 0),
        "READ": row(read),
        "WRITE": row(write),
        "GETATTR": row(getattr_),
        "LOOKUP": row(lookup),
        "ACCESS": row(access),
    }


ROOTFS = "device overlay mounted on / with fstype overlay\n"
PROC = "device proc mounted on /proc with fstype proc\n"
EXT4 = "device /dev/vda1 mounted on /data with fstype ext4\n"

WORK_1 = _ops((1000, 500, 600), (200, 100, 120), (100, 50, 60), (50, 100, 110), (10, 20, 25), errors=True)
WORK_2 = _ops((1100, 1300, 1600), (250, 250, 320), (150, 100, 160), (70, 140, 170), (10, 20, 25), errors=True)
HOME_1 = _ops((40, 4, 8), (4, 1, 2), (2, 1, 1), (0, 0, 0), (0, 0, 0))
HOME_2 = _ops((60, 24, 48), (4, 1, 2), (2, 1, 1), (0, 0, 0), (0, 0, 0))
IDLE = _ops((7, 1, 1), (0, 0, 0), (0, 0, 0), (0, 0, 0), (0, 0, 0))
NEW = _ops((9, 9, 9), (0, 0, 0), (0, 0, 0), (0, 0, 0), (0, 0, 0))

SAMPLE_1 = (
    ROOTFS + PROC
    + _nfs_mount("srv:/work", "/mnt/work", "nfs4", WORK_1)
    + _nfs_mount("srv:/work", "/mnt/work-bind", "nfs4", WORK_1)  # bind mount: same counters
    + EXT4
    + _nfs_mount("srv:/home", "/home/a\\040b", "nfs", HOME_1)
    + _nfs_mount("srv:/idle", "/mnt/idle", "nfs4", IDLE)
)
SAMPLE_2 = (
    ROOTFS + PROC
    + _nfs_mount("srv:/work", "/mnt/work", "nfs4", WORK_2)
    + _nfs_mount("srv:/work", "/mnt/work-bind", "nfs4", WORK_2)
    + EXT4
    + _nfs_mount("srv:/home", "/home/a\\040b", "nfs", HOME_2)
    + _nfs_mount("srv:/idle", "/mnt/idle", "nfs4", IDLE)
    + _nfs_mount("srv:/new", "/mnt/new", "nfs4", NEW)  # mounted since the first sample
)

# What the two samples 2 s apart give.
EXPECTED = {
    "/mnt/work": {
        "ops_s": 110.0,  # 100 + 50 + 50 metadata + 20 reads in 2 s
        "meta": {"ops_s": 100.0, "rtt_ms": 5.0, "exec_ms": 6.5},  # (800+150+50)/200, (1000+200+100)/200
        "read": {"ops_s": 10.0, "rtt_ms": 2.0, "exec_ms": 3.0},
    },
    "/home/a b": {"ops_s": 10.0, "meta": {"ops_s": 10.0, "rtt_ms": 1.0, "exec_ms": 2.0}},
}


class TestMountstatsParser(unittest.TestCase):
    def test_parses_nfs_mounts_only_and_drops_bind_duplicates(self) -> None:
        c = parse_mountstats(SAMPLE_1)
        assert c is not None
        self.assertEqual(set(c), {"/mnt/work", "/home/a b", "/mnt/idle"})
        self.assertEqual(c["/mnt/work"]["GETATTR"], (1000, 1000, 0, 200000, 300000, 100, 500, 600))
        self.assertEqual(len(c["/home/a b"]["READ"]), 8)  # the errors column is dropped

    def test_two_samples_give_interval_rates_and_latencies(self) -> None:
        prev, cur = parse_mountstats(SAMPLE_1), parse_mountstats(SAMPLE_2)
        assert prev is not None and cur is not None
        self.assertEqual(nfs_interval_summary(prev, cur, 2.0), EXPECTED)
        self.assertIsNone(nfs_interval_summary(prev, prev, 2.0))  # no ops in the interval
        self.assertIsNone(nfs_interval_summary(prev, cur, 0.0))

    def test_counters_going_backwards_skip_the_mount(self) -> None:
        prev, cur = parse_mountstats(SAMPLE_2), parse_mountstats(SAMPLE_1)
        assert prev is not None and cur is not None
        self.assertIsNone(nfs_interval_summary(prev, cur, 2.0))

    def test_malformed_input_is_none(self) -> None:
        self.assertIsNone(parse_mountstats(""))
        self.assertIsNone(parse_mountstats("not a mountstats file\n"))
        self.assertIsNone(parse_mountstats("device srv:/x mounted on /x\n"))
        bad_op = _nfs_mount("srv:/x", "/x", "nfs4", {"GETATTR": (1, 2, 3)})
        self.assertIsNone(parse_mountstats(bad_op))
        self.assertIsNone(parse_mountstats(bad_op.replace("1 2 3", "1 2 x 4 5 6 7 8")))
        # a non-NFS mount's lines are never parsed as ops
        self.assertEqual(parse_mountstats(ROOTFS + "\tper-op statistics\n\tjunk\n"), {})

    def test_meta_counts_every_op_but_data_transfer_and_null(self) -> None:
        def row(ops: int, rtt: int, exe: int) -> tuple[int, ...]:
            return (ops, ops, 0, 0, 0, exe - rtt, rtt, exe)

        zero = row(0, 0, 0)
        v42_1 = {op: zero for op in ("NULL", "READ", "WRITE", "COMMIT", "OPEN_NOATTR", "CLOSE", "READDIR", "GETATTR")}
        v42_2 = {
            "NULL": row(50, 50, 50),
            "READ": row(10, 20, 30),
            "WRITE": row(2, 8, 10),
            "COMMIT": row(2, 12, 14),
            "OPEN_NOATTR": row(60, 60, 120),
            "CLOSE": row(10, 10, 10),
            "READDIR": row(6, 12, 18),
            "GETATTR": row(4, 2, 4),
        }
        prev = parse_mountstats(_nfs_mount("srv:/w", "/w", "nfs4", v42_1))
        cur = parse_mountstats(_nfs_mount("srv:/w", "/w", "nfs4", v42_2))
        assert prev is not None and cur is not None
        self.assertEqual(nfs_interval_summary(prev, cur, 2.0), {"/w": {
            "ops_s": 72.0,  # all 144 ops, NULL included, in 2 s
            "meta": {"ops_s": 40.0, "rtt_ms": 1.05, "exec_ms": 1.9},  # (60+10+12+2)/80, (120+10+18+4)/80
            "read": {"ops_s": 5.0, "rtt_ms": 2.0, "exec_ms": 3.0},
            "write": {"ops_s": 2.0, "rtt_ms": 5.0, "exec_ms": 6.0},  # WRITE and COMMIT: 20/4, 24/4
        }})
        self.assertEqual(nfs_op_group("OPEN_NOATTR"), "meta")
        self.assertEqual(nfs_op_group("COMMIT"), "write")
        self.assertIsNone(nfs_op_group("NULL"))

    def test_meta_overall_weights_mounts_by_ops(self) -> None:
        self.assertEqual(nfs_meta_overall(EXPECTED), (110.0, 6.09))  # (100*6.5 + 10*2) / 110
        self.assertIsNone(nfs_meta_overall(None))
        self.assertIsNone(nfs_meta_overall({"/m": {"ops_s": 1.0, "read": {"ops_s": 1.0, "rtt_ms": 1.0, "exec_ms": 1.0}}}))


class TestNfsSampler(unittest.TestCase):
    def test_sampler_deltas_against_the_previous_read(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "mountstats"
            p.write_text(SAMPLE_1)
            clock = iter([10.0, 12.0])
            s = NfsSampler(p, clock=lambda: next(clock))
            self.assertIsNone(s.sample())  # no baseline yet
            p.write_text(SAMPLE_2)
            self.assertEqual(s.sample(), EXPECTED)

    def test_missing_or_garbled_file_is_none(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "mountstats"
            s = NfsSampler(p)
            self.assertIsNone(s.sample())
            p.write_text(SAMPLE_1)
            self.assertIsNone(s.sample())  # first readable sample is the baseline
            p.write_bytes(b"\xff\xfe garbage")
            self.assertIsNone(s.sample())
            p.write_text(SAMPLE_2)
            self.assertIsNone(s.sample())  # the garbled read dropped the baseline

    def test_off_linux_is_none(self) -> None:
        with mock.patch.object(sys, "platform", "darwin"):
            self.assertIsNone(NfsSampler().read())


class _FakeNfs:
    def __init__(self, *results: dict | None) -> None:
        self._results = list(results)

    def sample(self) -> dict | None:
        return self._results.pop(0)


class TestNfsLogging(unittest.TestCase):
    def test_worker_and_local_samples_reach_the_tick_event_and_top(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = load_config(home=root / "home", allow_unsafe_fs=True)
            cfg.queues["default"] = QueueConfig(mem_reserve_gib=0.0, mem_kill_gib=0.0)
            store = LocalStore(cfg)
            disp = Dispatcher(store, cfg, queue_name="default", containment=PosixPgidBackend())
            worker = QueueWorker(store, worker_config(cfg), name="nfsbox", queue_name="default", containment=PosixPgidBackend(),
                                 work_home=root / "w", checkouts_dir=root / "w" / "checkouts")
            local = {"/mnt/l": {"ops_s": 3.0, "meta": {"ops_s": 3.0, "rtt_ms": 0.5, "exec_ms": 0.6}}}
            worker.nfs_sampler = _FakeNfs(EXPECTED)  # type: ignore[assignment]
            disp.nfs_sampler = _FakeNfs(local)  # type: ignore[assignment]
            self.assertEqual(worker.tick()["nfs"], EXPECTED)
            summary = disp.tick()
            [tick] = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"tick"' in ln]
            self.assertEqual(tick["nfs"], local)
            self.assertEqual(tick["workers"]["nfsbox"]["nfs"], EXPECTED)
            line = _format_workers_line([{"name": "nfsbox", **summary["workers"]["nfsbox"]}], Style(False))
            self.assertIn("nfs meta 6ms", line)

            worker.nfs_sampler = _FakeNfs(None)  # type: ignore[assignment]
            disp.nfs_sampler = _FakeNfs(None)  # type: ignore[assignment]
            self.assertNotIn("nfs", worker.tick())
            disp.tick()
            tick = [json.loads(ln) for ln in disp.events.path.read_text().splitlines() if '"ev":"tick"' in ln][-1]
            self.assertNotIn("nfs", tick)
            self.assertNotIn("nfs", tick["workers"]["nfsbox"])

    def test_runner_receipt_carries_the_hosts_metadata_latency_over_the_run(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            spec = {
                "token": "tok-1",
                "claim_path": str(root / "claim.json"),
                "receipt_path": str(root / "receipt.json"),
                "log_path": str(root / "log.txt"),
                "cmd": [sys.executable, "-c", "pass"],
                "cwd": str(root),
                "cores": 1,
                "unit": {},
            }
            tpath = root / "token.json"
            tpath.write_text(json.dumps(spec))
            with mock.patch.object(runner, "NfsSampler", lambda: _FakeNfs(None, EXPECTED)):
                self.assertEqual(runner.run_attempt(tpath), 0)
            rec = json.loads((root / "receipt.json").read_text())
            self.assertEqual((rec["nfs_meta_ops_s"], rec["nfs_meta_exec_ms"]), (110.0, 6.09))

            (root / "claim.json").unlink()
            with mock.patch.object(runner, "NfsSampler", lambda: _FakeNfs(None, None)):
                self.assertEqual(runner.run_attempt(tpath), 0)
            rec = json.loads((root / "receipt.json").read_text())
            self.assertNotIn("nfs_meta_ops_s", rec)


if __name__ == "__main__":
    unittest.main()
