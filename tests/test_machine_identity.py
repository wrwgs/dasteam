# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""One machine name and the machine's worker data under `[machine]`; the archive transfer's
forced ssh command (`bin/dasteam-archive-send`) accepts exactly what `archive.source_command` sends."""

from __future__ import annotations

import os
import runpy
import shlex
import socket
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import default_local_name, load_config
from dasteam.daemon import recovery, roles
from dasteam.managed.bridge import lock_name as bridge_lock_name
from dasteam.managed.team import Managed, managed_host
from dasteam.platform import singleton
from dasteam.queue import archive
from dasteam.store.db import LocalStore

ROOT = Path(__file__).resolve().parents[1]


class TestMachineName(unittest.TestCase):
    def config(self, toml: str):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name)
        (home / "config.toml").write_text(toml, encoding="utf-8")
        return load_config(home=home, allow_unsafe_fs=True)

    def test_the_machine_name_and_its_older_places(self) -> None:
        self.assertEqual(self.config("").machine.name, default_local_name())
        self.assertEqual(self.config("").machine.notes, [])
        cfg = self.config('[machine]\nname = "allegro"\n[queues.q.worker]\n')
        self.assertEqual((cfg.machine.name, cfg.queue_config("q").worker.name, cfg.machine.notes), ("allegro", "allegro", []))
        cfg = self.config('[queue]\nlocal_name = "allegro"\n[queues.q.worker]\n')
        self.assertEqual(cfg.queue_config("q").worker.name, "allegro")
        self.assertEqual(cfg.machine.notes, ["[queue] local_name is read as [machine] name"])
        cfg = self.config('[queues.q.worker]\nname = "moderato"\n')
        self.assertEqual(cfg.machine.name, "moderato")
        self.assertEqual(cfg.machine.notes, ["[queues.q.worker] name is read as [machine] name"])
        cfg = self.config('[machine]\nname = "allegro"\n[queues.q.worker]\nname = "other"\n')
        self.assertEqual(cfg.queue_config("q").worker.name, "allegro")
        self.assertEqual(cfg.machine.notes, ["[queues.q.worker] name 'other' is not read: the worker is [machine] name 'allegro'"])

    def test_the_worker_data_is_the_machines(self) -> None:
        cfg = self.config('[machine]\ncheckouts = "/c"\ncache_dirs = ["/a"]\ncache_cap = 2.5\n'
                          '[queues.q.worker]\ncheckout_limit = 3\n[queues.r.worker]\n')
        for q in ("q", "r"):
            w = cfg.queue_config(q).worker
            self.assertEqual((w.checkouts, w.cache_dirs, w.cache_cap), ("/c", ["/a"], 2.5))
        self.assertEqual((cfg.queue_config("q").worker.checkout_limit, cfg.queue_config("r").worker.checkout_limit), (3, None))
        self.assertEqual(cfg.machine.notes, [])
        cfg = self.config('[queues.q.worker]\ncheckouts = "/old"\ncache_cap = 1.0\n')
        self.assertEqual((cfg.machine.checkouts, cfg.machine.cache_cap), ("/old", 1.0))
        self.assertEqual(cfg.machine.notes, ["[queues.q.worker] checkouts is read as [machine] checkouts",
                                             "[queues.q.worker] cache_cap is read as [machine] cache_cap"])
        with self.assertRaisesRegex(ValueError, "machine.cache_cap"):
            self.config('[machine]\ncache_cap = -1\n')

    def test_the_address_archives_are_served_at_by_tcp(self) -> None:
        machine = self.config('[machine]\narchive_tcp = "10.0.0.1:7750-7757"\narchive_tcp_bind = "0.0.0.0"\n').machine
        self.assertEqual((machine.archive_tcp, machine.archive_tcp_bind), ("10.0.0.1:7750-7757", "0.0.0.0"))
        self.assertIsNone(self.config("").machine.archive_tcp)
        with self.assertRaisesRegex(ValueError, "machine.archive_tcp"):
            self.config('[machine]\narchive_tcp = "somewhere"\n')


class TestHostNamesKeepTheirValues(unittest.TestCase):
    """A container's own state keeps the host name (`util.host_name`) even where
    `$DASTEAM_HOST_NAME` is set; only a managed team's bridge is keyed by that (`managed_host`)."""

    def test_with_dasteam_host_name_set(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name)
        hostname = socket.gethostname()
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "box-named"}):
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            store.create_topic("t")
            store.join_session(session_id="s", agent="Ada", topics=["t"])
            self.assertEqual(store.get_session(session_id="s")["host"], hostname)  # a session's host
            fh = singleton.acquire(home / "x.lock")
            try:
                self.assertEqual(singleton.holder(home / "x.lock")["host"], hostname)  # a lock's holder
            finally:
                singleton.release(fh)
            self.assertEqual(recovery.directory(cfg).name, hostname)  # the recovery directory
            self.assertEqual(managed_host(os.environ), "box-named")  # the bridge's key
            self.assertEqual(Managed(store, cfg).host, "box-named")
            self.assertEqual(roles.Control(cfg, "default").lock_path("managed").name, bridge_lock_name("box-named"))
            self.assertEqual(roles.Control(cfg, "default").host, hostname)


class TestArchiveSend(unittest.TestCase):
    def send(self, command: str) -> list[str]:
        """What the forced command runs for `command` (as ssh hands it over), or SystemExit."""
        with mock.patch.dict(os.environ, {"SSH_ORIGINAL_COMMAND": command}), \
                mock.patch("os.execv") as execv, mock.patch("sys.stderr"):
            runpy.run_path(str(ROOT / "bin" / "dasteam-archive-send"), run_name="__main__")  # the launcher
        return execv.call_args.args[1]

    def test_it_runs_exactly_what_source_command_sends(self) -> None:
        source = {"ssh": "dasteam-allegro", "path": "/w/dasteam/src", "python": "/usr/bin/python3",
                  "dir": "/w/state/archives"}
        for action in ("send", "serve"):
            cmd = archive.source_command(source, "ab12cd34ef567890", action)
            self.assertEqual(cmd[:3], ["ssh", "-o", "BatchMode=yes"])
            self.assertEqual(self.send(cmd[-1]), shlex.split(cmd[-1]))

    def test_anything_else_is_refused(self) -> None:
        good = shlex.split(archive.source_command(
            {"ssh": "h", "path": "/w/src", "python": "/usr/bin/python3", "dir": "/w/a"}, "ab12cd34ef567890")[-1])
        for argv in (["sh", "-c", "id"], [*good[:-1], "not-hex"], [*good[:7], "/w/../etc", *good[8:]],
                     [good[0], "PYTHONPATH=rel", *good[2:]], [*good, "extra"],
                     [*good[:5], "pack", *good[6:]]):
            with self.subTest(argv=argv), self.assertRaises(SystemExit) as cm:
                self.send(shlex.join(argv))
            self.assertEqual(cm.exception.code, 126)


if __name__ == "__main__":
    unittest.main()
