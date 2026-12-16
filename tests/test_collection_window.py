"""Fixed permission deadlines in isolated queue homes."""

from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dasteam.config import QueueConfig, load_config
from dasteam.platform.containment import PosixPgidBackend
from dasteam.queue import collection_window as window, workload_model
from dasteam.queue.dispatcher import Dispatcher
from dasteam.store.db import LocalStore

SECOND = 10**9


class TestCollectionWindow(unittest.TestCase):
    def setUp(self):
        home = self.enterContext(tempfile.TemporaryDirectory())
        self.path = window.permit_path(Path(home), "default")
        clock = self.enterContext(patch.object(window.time, "time_ns"))
        self.wall = clock
        self.wall.return_value = 100 * SECOND
        self.elapsed = self.enterContext(patch.object(window, "_elapsed_ns"))
        self.elapsed.return_value = 20 * SECOND
        self.boot = self.enterContext(patch.object(window, "boot_id", return_value="kernel-A"))

    def test_permit_does_not_renew_on_restart_or_rollback_of_wall_clock(self):
        window.arm(self.path, 110)
        first = window.CollectionWindow(self.path)
        self.assertTrue(first.allows_start())
        self.wall.return_value = 95 * SECOND
        self.elapsed.return_value = 29 * SECOND
        restarted = window.CollectionWindow(self.path)
        self.assertTrue(restarted.allows_start())
        self.elapsed.return_value = 30 * SECOND
        self.assertFalse(restarted.allows_start())
        self.assertFalse(self.path.exists())
        self.assertFalse(window.CollectionWindow(self.path).allows_start())

    def test_forward_crossing_is_irrevocable_after_wall_clock_returns(self):
        window.arm(self.path, 110)
        first = window.CollectionWindow(self.path)
        self.assertTrue(first.allows_start())
        self.wall.return_value = 110 * SECOND
        self.elapsed.return_value = 21 * SECOND
        self.assertFalse(first.allows_start())
        self.assertFalse(self.path.exists())
        self.wall.return_value = 101 * SECOND
        self.assertFalse(window.CollectionWindow(self.path).allows_start())

    def test_restart_persists_expiry_even_before_an_eligible_start(self):
        window.arm(self.path, 110)
        self.wall.return_value = 110 * SECOND
        self.assertFalse(window.CollectionWindow(self.path).allows_start())
        self.wall.return_value = 101 * SECOND
        self.assertFalse(window.CollectionWindow(self.path).allows_start())

    def test_reboot_and_early_stop_fail_closed(self):
        window.arm(self.path, 110)
        first = window.CollectionWindow(self.path)
        self.assertTrue(first.allows_start())
        self.boot.return_value = "kernel-B"
        self.elapsed.return_value = 2 * SECOND
        self.assertFalse(window.CollectionWindow(self.path).allows_start())
        window.stop(self.path)
        self.assertFalse(first.allows_start())
        self.assertFalse(window.CollectionWindow(self.path).allows_start())

    def test_missing_malformed_unavailable_and_replacement_fail_closed(self):
        self.assertFalse(window.CollectionWindow(self.path).allows_start())
        self.path.write_text('{"boot": "kernel-A", "deadline_ns": true}')
        self.assertFalse(window.CollectionWindow(self.path).allows_start())
        self.path.write_bytes(b"[" * 1023 + b"]" * 1023)
        self.assertFalse(window.CollectionWindow(self.path).allows_start())
        self.path.unlink()
        self.path.symlink_to(self.path.with_name("other"))
        self.assertFalse(window.CollectionWindow(self.path).allows_start())
        self.path.unlink()
        window.arm(self.path, 110)
        first = window.CollectionWindow(self.path)
        self.assertTrue(first.allows_start())
        with self.assertRaises(FileExistsError):
            window.arm(self.path, 120)
        window.stop(self.path)
        window.arm(self.path, 120)
        self.assertFalse(first.allows_start())
        self.elapsed.side_effect = OSError("clock unavailable")
        self.assertFalse(window.CollectionWindow(self.path).allows_start())

    def test_failed_expiry_persistence_closes_the_current_dispatcher(self):
        window.arm(self.path, 110)
        current = window.CollectionWindow(self.path)
        self.wall.return_value = 110 * SECOND
        with patch.object(window, "stop", side_effect=OSError("storage unavailable")):
            self.assertFalse(current.allows_start())
        self.wall.return_value = 101 * SECOND
        self.assertFalse(current.allows_start())
        self.assertIn("durable revocation failed", current.closed_reason)


    def test_rollout_admission_keeps_canonical_neighbours_when_permit_is_closed(self):
        cfg = load_config(home=self.path.parent)
        cfg.queues["default"] = QueueConfig(workload_identity=True, workload_identity_profiles=["route"])
        with closing(LocalStore(cfg)) as store:
            dispatcher = Dispatcher(store, cfg, queue_name="default", containment=PosixPgidBackend())
            event = {"ev": "start", "job": "j", "shard": "one", "attempt": 1, "t": 100, "worker": "mac",
                     "key_family": "profile:route", "key_workload": "workload:v1:item",
                     "workload": {"items": ["item"]}, "tokens": ["command"]}
            self.assertFalse(dispatcher._collection_open())
            dispatcher._observe_run_event(event)
            self.assertEqual(dispatcher._workload_neighbours.running("mac", ("", "")),
                             [tuple(workload_model.model_tokens(event))])
            self.assertFalse(dispatcher._workload_neighbours.has_workload_start(event))
