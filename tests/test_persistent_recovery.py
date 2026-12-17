"""Restart recovery needs durable same-boot stop proof or a verified new boot."""

from __future__ import annotations

import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import MagicMock, patch

from dasteam.config import load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import boot_id
from dasteam.queue.persistent_pool import HeldCgroup, PersistentTreePool
from dasteam.queue.runner import persist_persistent_stop
from dasteam.queue.worker import QueueWorker
from dasteam.store.db import LocalStore


class PersistentRecoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        cfg = load_config(home=self.root / "home", allow_unsafe_fs=True)
        self.store = self.enterContext(closing(LocalStore(cfg)))
        self.worker = QueueWorker(
            self.store, cfg, name="recover-worker", containment=PosixPgidBackend(),
            work_home=self.root / "work", host_trees=self.root / "trees",
            mirror_root=str(self.root / "mirror"),
        )
        self.owner = self.worker._persistent_owner()
        self.pool = self.worker._get_persistent_pool(create=True)
        self.boot = boot_id()

    def pin(self, boot: str) -> dict:
        row = self.pool.reserve(checkout="/build", compatibility="lake:test", owner=self.owner,
                                job="job", token="lease", boot=boot)
        self.assertIsNotNone(row)
        self.assertTrue(self.pool.pin_attempt(
            generation=row["id"], checkout="/build", compatibility="lake:test",
            owner=self.owner, job="job", token="lease", attempt_token="attempt", boot=boot, fresh=True,
        ))
        return row

    def terminal(self) -> None:
        self.store.submit_job(job_id="job", queue_name="default", who="alice", team="default",
                              prio="medium", manifest={"shards": []})
        self.store.update_job_state(job_id="job", state="done")

    def test_restarted_worker_releases_proven_same_boot_attempt(self) -> None:
        row = self.pin(self.boot)
        ident = {"device": 1, "inode": 2}
        dest = self.pool.root / row["id"]
        dest.mkdir()
        dest.with_suffix(".json").write_text(json.dumps(
            {"job": "job", "compatibility": "lake:test", "snapshot": "frozen"},
        ))
        spec = {
            "token": "attempt", "unit": {"backend": "cgroupv2", "cgroup": "/sys/fs/cgroup/test"},
            "tree": {
                "path": str(dest), "cgroup_identity": ident,
                "environment_proof": {"pool_limit": self.pool.max_trees},
                "persistent_lease": {"generation": row["id"], "owner": self.owner, "job": "job",
                                     "token": "lease", "attempt_token": "attempt", "boot": self.boot},
            },
        }
        held = MagicMock()
        held.__enter__.return_value = held
        with patch.object(HeldCgroup, "open", return_value=held):
            held.stopped.return_value = False
            self.assertFalse(persist_persistent_stop(spec, None))
            self.assertTrue(self.pool.list_pins(owner=self.owner))
            held.stopped.return_value = True
            self.assertTrue(persist_persistent_stop(spec, None))
            held.stopped.assert_called_with(attachment=ident)

        self.terminal()
        self.worker._persistent_pool = PersistentTreePool(self.pool.root, max_trees=self.pool.max_trees)
        self.worker._recover_persistent_lease(set())
        self.worker._release_terminal_persistent_lease()
        self.assertEqual(self.pool.list()[0]["state"], "ready")
        self.assertFalse(self.pool.list_pins(owner=self.owner))

    def test_rehydrate_uses_exact_legacy_runner_receipt(self) -> None:
        from dasteam.queue.persistent_pool import persistent_attachment_evidence

        row = self.pin(self.boot)
        token_path, claim, receipt, wreceipt, log, _ = self.worker._local_attempt_paths("job", "id", 1, "attempt")
        token_path.parent.mkdir(parents=True, exist_ok=True)
        unit = {"backend": "cgroupv2", "cgroup": "/sys/fs/cgroup/test"}
        lease = {"generation": row["id"], "owner": self.owner, "job": "job",
                 "token": "lease", "attempt_token": "attempt", "boot": self.boot}
        token_path.write_text(json.dumps({
            "token": "attempt", "unit": unit, "claim_path": str(claim), "receipt_path": str(receipt),
            "wreceipt_path": str(wreceipt), "log_path": str(log), "shared_io": True,
            "tree": {"path": str(self.pool.root / row["id"]), "persistent_lease": lease,
                     "environment_proof": {"pool_limit": self.pool.max_trees}},
        }))
        ident = {"device": 1, "inode": 2}
        evidence = persistent_attachment_evidence(unit, "attempt", lease, ident)
        receipt.write_text(json.dumps({"token": "attempt", "tree_preparation": {"persistent_attachment": evidence}}))
        held = MagicMock()
        held.__enter__.return_value = held
        held.stopped.return_value = True
        with (patch.object(HeldCgroup, "open", return_value=held),
              patch("dasteam.queue.worker.backend_for_unit")):
            self.worker._rehydrate_existing()
        self.assertFalse(self.pool.list_pins(owner=self.owner))
        self.assertIn("attempt", self.worker._receipts)
        held.stopped.assert_called_once_with(attachment=ident)

    def test_same_boot_without_stop_proof_remains_pinned_and_cannot_be_evicted(self) -> None:
        row = self.pin(self.boot)
        self.terminal()
        self.worker._recover_persistent_lease({row["id"]})
        self.assertEqual(self.pool.list()[0]["state"], "leased")

        self.worker._recover_persistent_lease(set())
        self.assertEqual(self.pool.list()[0]["state"], "quarantined")
        self.assertTrue(self.pool.list_pins(owner=self.owner))
        self.assertIsNone(self.pool.begin_eviction(token="evict", boot=self.boot))

        self.assertTrue(self.pool.unpin_attempt(
            generation=row["id"], owner=self.owner, token="lease", attempt_token="attempt", boot=self.boot,
        ))
        self.worker._recover_persistent_lease(set())
        self.assertEqual(self.pool.begin_eviction(token="evict", boot=self.boot)["id"], row["id"])

    def test_known_new_boot_fences_terminal_old_boot_without_reuse(self) -> None:
        row = self.pin("previous-boot")
        self.worker._recover_persistent_lease(set())
        self.assertTrue(self.pool.list_pins(owner=self.owner))  # job evidence still absent
        self.terminal()
        self.worker._recover_persistent_lease(set())
        self.assertEqual(self.pool.list()[0]["state"], "quarantined")
        self.assertFalse(self.pool.list_pins(owner=self.owner))
        self.assertEqual(self.pool.begin_eviction(token="evict", boot=self.boot)["id"], row["id"])

    def test_restart_does_not_relaunch_a_used_attempt_token(self) -> None:
        row = self.pin(self.boot)
        lease = dict(generation=row["id"], checkout="/build", compatibility="lake:test",
                     owner=self.owner, job="job", token="lease", boot=self.boot)
        self.assertTrue(self.pool.is_leased(**lease))
        self.assertFalse(self.pool.is_leased(**lease, attempt_token="attempt"))
        self.assertFalse(self.pool.pin_attempt(**lease, attempt_token="attempt", fresh=True))
        self.assertTrue(self.pool.is_leased(**lease, attempt_token="another"))
