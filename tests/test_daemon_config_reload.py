# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Store server (`dasteam daemon`) reloads `config.toml` when it changes without restarting.

Local CLI commands read `config.toml` on every invocation, so editing settings such as
`[queues.<q>] pin_teams`, `[levels]`, `[web] as`, or `[queues.<q>] attempt_file_cap_mib` takes effect
immediately for local operations. The long-lived store server must observe the same edits on
subsequent RPC and `/blob` requests so local and remote submits agree without needing
a daemon restart, while keeping the last good configuration if the file is momentarily malformed.
"""

from __future__ import annotations

import contextlib
import dataclasses
import io
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.queue import capabilities
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import worker_state_key
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE, UsageError
from cluster import git_server_toml, git_workspace

QUEUE = "default"
WHY = "config reload test"


class TestDaemonConfigReload(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(os.path.realpath(self.tmp.name))
        self.xdg = self.root / "xdg"
        self.xdg.mkdir()
        self.home = self.root / "home"
        self.home.mkdir()
        self.client_home = self.root / "client"
        self.client_home.mkdir()
        self.ws = git_workspace(self.root / "ws")
        self.git_root = self.root / "git"

        env = {k: v for k, v in os.environ.items() if not k.startswith(("DASTEAM_", "QUEUE_"))}
        env["XDG_CONFIG_HOME"] = str(self.xdg)
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))

        self._write_home_config(git_server_toml(self.git_root, QUEUE, 'pin_teams = ["simp-12-13"]'))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.local_store = LocalStore(self.cfg)
        self.local_store.set_queue_meta(
            QUEUE, worker_state_key("mac2"), {"name": "mac2", "t": time.time(), "units": {}}
        )
        self.local_store.create_topic("dasteam")
        self.local_store.create_topic("simp-12-13")
        self.local_store.join_session(session_id="s-h", agent="Hector", topics=["dasteam"], status="testing")

        self.server, self.broker = start_daemon(self.cfg, host="127.0.0.1", port=0, token="tok")
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.05,), daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.remote = RemoteStore(dataclasses.replace(self.cfg, daemon_token="tok"), self.url)

        # Client home points at the daemon's git server over HTTP; its own pin_teams is unset.
        (self.client_home / "config.toml").write_text(
            f'[machine]\nremote = "{self.url}/git/{QUEUE}"\n',
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)
        self.local_store.close()
        self.tmp.cleanup()

    def _write_home_config(self, text: str) -> None:
        """Write `<home>/config.toml` with a strictly advancing mtime (safe on coarse Linux clocks)."""
        path = self.home / "config.toml"
        before = path.stat().st_mtime_ns if path.exists() else 0
        path.write_text(text, encoding="utf-8")
        nxt = max(time.time_ns(), before + 10**9)
        os.utime(path, ns=(nxt, nxt))

    def _submit_remote_pinned(self, team: str = "dasteam") -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            rc = queue_cli([
                "--home", str(self.client_home),
                "--url", self.url,
                "--token", "tok",
                "submit",
                "--who", "Hector",
                "--team", team,
                "--no-notify",
                "--cwd", str(self.ws),
                "--no-writes",
                "--after", "none",
                "--pin", "mac2",
                "--pin-reason", WHY,
                "--", "true",
            ])
        return rc, err.getvalue()

    def _pinned_manifest(self, team: str) -> dict:
        qcfg = dataclasses.replace(self.cfg.queue_config(QUEUE), pin_teams=[team])
        manifest, _ = validate_manifest(
            {
                "workspace": str(self.ws),
                "shards": [{"id": "t1", "kind": "task", "cmd": ["true"], "after": []}],
                "pin": "mac2",
                "pin_reason": WHY,
            },
            base_dir=self.ws,
            queue_cfg=qcfg,
            check_paths=False,
            team=team,
        )
        return manifest

    def test_capabilities_at_commit_local_and_remote(self) -> None:
        old = {"retired": "true", "kept": "true"}
        new = {"added": "true", "kept": "false"}

        def normalized(*requires: str) -> dict:
            manifest, _ = validate_manifest(
                {"workspace": str(self.ws), "shards": [
                    {"id": "first", "cmd": ["true"], "after": []},
                    {"id": "last", "cmd": ["true"], "after": ["first"], "requires": list(requires)},
                ]},
                base_dir=self.ws, check_paths=False, capabilities=old,
            )
            return manifest

        for queue, store in (("local", self.local_store), ("remote", self.remote)):
            with self.subTest(queue=queue):
                def submit(name: str, manifest: dict) -> dict:
                    return store.submit_job(queue_name=queue, job_id=f"{queue}-{name}", who="Hector",
                                            team="dasteam", prio="medium", manifest=manifest)

                def publish(probes: dict) -> None:
                    self.local_store.set_queue_meta(queue, capabilities.META_KEY, {"probes": probes})

                # No worker is registered in either queue. Before first publication the
                # store permits direct submissions, even with requirements.
                submit("early", normalized("kept"))
                publish(old)
                stale = normalized("retired", "kept")
                retained = normalized("kept")
                existing = submit("existing", stale)
                publish(new)
                self.assertEqual(self.local_store.get_job(existing["id"]), existing)
                with self.assertRaisesRegex(UsageError, "shard 'last' requires retired: .*defined: added, kept"):
                    submit("late", stale)
                self.assertIsNone(self.local_store.get_job(f"{queue}-late"))
                # Reusing the id also checks that neither shard was partially inserted.
                submit("late", retained)
                publish({})
                with self.assertRaisesRegex(UsageError, "requires kept: .*defined: none"):
                    submit("empty", retained)
                submit("empty", normalized())

    def test_pin_teams_reload_live_for_remote_and_local_without_restart(self) -> None:
        """Editing `pin_teams` in `<home>/config.toml` is live for both LocalStore and RemoteStore."""
        # Start-time config allows only simp-12-13, not dasteam.
        self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["simp-12-13"])
        self.assertEqual(self.local_store.queue_pin_teams(queue_name=QUEUE), ["simp-12-13"])
        rc, err = self._submit_remote_pinned(team="dasteam")
        self.assertEqual(rc, EX_USAGE, err)
        self.assertIn("pin refused: team 'dasteam'", err)
        with self.assertRaisesRegex(UsageError, "pin refused: team 'dasteam'"):
            self.remote.submit_job(
                queue_name=QUEUE, who="Hector", team="dasteam", prio="medium",
                manifest=self._pinned_manifest("dasteam"),
            )

        # Edit config.toml to switch pin_teams from simp-12-13 to dasteam without restarting daemon.
        self._write_home_config(git_server_toml(self.git_root, QUEUE, 'pin_teams = ["dasteam"]'))

        # Both a fresh LocalStore, the long-lived LocalStore, and RemoteStore must agree immediately.
        fresh_local = LocalStore(load_config(home=self.home, allow_unsafe_fs=True))
        self.addCleanup(fresh_local.close)
        self.assertEqual(fresh_local.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
        self.assertEqual(self.local_store.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
        self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["dasteam"])

        # Remote submit for dasteam now succeeds; retired simp-12-13 is now refused.
        rc, err = self._submit_remote_pinned(team="dasteam")
        self.assertEqual(rc, 0, err)
        jobs = self.local_store.list_jobs(queue_name=QUEUE, active_only=True, limit=10)
        self.assertEqual(len(jobs), 1)
        self.assertEqual((jobs[0]["team"], jobs[0]["manifest"]["pin"]["host"]), ("dasteam", "mac2"))

        with self.assertRaisesRegex(UsageError, "pin refused: team 'simp-12-13'"):
            self.remote.submit_job(
                queue_name=QUEUE, who="Hector", team="simp-12-13", prio="medium",
                manifest=self._pinned_manifest("simp-12-13"),
            )

    def test_malformed_config_keeps_last_good_and_recovers(self) -> None:
        """A half-written or invalid config.toml never crashes the daemon and logs once per bad write."""
        self._write_home_config(git_server_toml(self.git_root, QUEUE, 'pin_teams = ["dasteam"]'))
        self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["dasteam"])

        # Half-written invalid TOML: keeps previous config and logs once across repeated RPCs.
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self._write_home_config("[queues.default\npin_teams = [\n")
            self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
            self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
        self.assertEqual(err.getvalue().count("config.toml:"), 1, err.getvalue())

        # Valid TOML with invalid schema value: still keeps previous config, logs once.
        err2 = io.StringIO()
        with contextlib.redirect_stderr(err2):
            self._write_home_config('[queues.default]\npin_teams = "not-a-list"\n')
            self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
            self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
        self.assertEqual(err2.getvalue().count("config.toml:"), 1, err2.getvalue())

        # Fixing config.toml reloads cleanly.
        self._write_home_config(git_server_toml(self.git_root, QUEUE, 'pin_teams = ["alpha"]'))
        self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["alpha"])

        # Deleting config.toml falls back to defaults ([]).
        (self.home / "config.toml").unlink()
        self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), [])

    def test_other_store_config_fields_reload_over_rpc(self) -> None:
        """Live reload also applies to `[web] as` (ask_owner), `[levels]` (who/sessions), and `/blob` caps."""
        # Initially no `[web] as`: ask_owner is refused.
        with self.assertRaisesRegex(UsageError, "no owner to ask"):
            self.remote.ask_owner(topic="dasteam", sender="Hector", text="Proceed?")

        # Add `[web] as`, a custom model level, and a tiny attempt_file_cap_mib without restarting daemon.
        self._write_home_config(
            git_server_toml(
                self.git_root,
                QUEUE,
                'pin_teams = ["dasteam"]\nattempt_file_cap_mib = 0.0001\n',
            )
            + '[web]\nas = "Boss"\n'
            + '[levels]\nL7 = ["custom-model"]\n'
        )
        q = self.remote.ask_owner(topic="dasteam", sender="Hector", text="Proceed?")
        self.assertEqual(q["state"], "waiting_owner")

        self.remote.join_session(
            session_id="s-m", agent="Mira", topics=["dasteam"], model="custom-model", status="working"
        )
        rows = {r["agent"]: r for r in self.remote.who(topic="dasteam")}
        self.assertEqual(rows["Mira"]["level"], 7)

        # `/blob` PUT observes the live attempt_file_cap_mib (~104 bytes) and rejects a larger payload.
        job = self.remote.submit_job(
            queue_name=QUEUE,
            who="Hector",
            team="dasteam",
            prio="medium",
            manifest={"workspace": str(self.ws), "shards": [{"id": "s1", "kind": "task", "cmd": ["true"], "after": []}]},
        )
        res = self.remote.put_attempt_file(job["id"], "s1", 1, "log", data=b"x" * 512)
        self.assertFalse(res["stored"])
        self.assertIn("over the cap", res["note"])

    def test_concurrent_rpcs_during_config_updates_are_thread_safe(self) -> None:
        """Concurrent RPCs while config.toml is rewritten never error and converge on the final config."""
        errors: list[BaseException] = []
        stop = threading.Event()

        def reader() -> None:
            r = RemoteStore(dataclasses.replace(self.cfg, daemon_token="tok"), self.url)
            while not stop.is_set():
                try:
                    teams = r.queue_pin_teams(queue_name=QUEUE)
                    if not isinstance(teams, list):
                        errors.append(AssertionError(f"unexpected response: {teams!r}"))
                except BaseException as e:
                    errors.append(e)

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for t in threads:
            t.start()
        try:
            for i in range(6):
                self._write_home_config(git_server_toml(self.git_root, QUEUE, f'pin_teams = ["team-{i}"]'))
                time.sleep(0.01)
            self._write_home_config(git_server_toml(self.git_root, QUEUE, 'pin_teams = ["final-team"]'))
        finally:
            stop.set()
            for t in threads:
                t.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(self.remote.queue_pin_teams(queue_name=QUEUE), ["final-team"])

    def test_reload_pins_none_url_and_daemon_token(self) -> None:
        """Startup-bound `url` and `daemon_token` stay None even if added later to config.toml."""
        store = LocalStore(load_config(home=self.home, allow_unsafe_fs=True))
        self.addCleanup(store.close)
        self.assertIsNone(store.config.url)
        self.assertIsNone(store.config.daemon_token)

        self._write_home_config(
            'url = "http://other-host:7742"\n'
            'daemon_token = "late-token"\n'
            + git_server_toml(self.git_root, QUEUE, 'pin_teams = ["dasteam"]')
        )
        self.assertTrue(store.reload_config())
        self.assertEqual(store.queue_pin_teams(queue_name=QUEUE), ["dasteam"])
        self.assertIsNone(store.config.url)
        self.assertIsNone(store.config.daemon_token)


if __name__ == "__main__":
    unittest.main()
