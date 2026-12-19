"""Run a managed member on a configured SSH host; no test opens an SSH connection."""

from __future__ import annotations

import http.client
import json
import shlex
import sqlite3
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.managed.bridge import Bridge
from dasteam.managed.team import Managed, join_refusal
from dasteam.store.db import LocalStore
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import UsageError


class SSHMemberCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.config = load_config(home=Path(self.tmp.name), allow_unsafe_fs=True)
        self.config.managed = {
            "ssh_hosts": ["global"],
            "teams": {"alpha": {"ssh_hosts": ["box"]}},
        }
        self.store = LocalStore(self.config)
        self.store.create_topic("alpha")
        self.store.create_managed_team(host="local", topic="alpha", socket="dasteam", bridge_token="t")
        self.mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={},
                          dasteam=["/opt/dasteam with 'quote'/bin/dasteam"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()


class TestCommandAndRegistration(SSHMemberCase):
    def test_host_round_trip_null_default_and_additive_migration(self) -> None:
        local = self.store.add_managed_member(topic="alpha", name="Local", cli="claude", role="developer", cwd="/w")
        remote = self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w",
                                              host="box")
        self.assertIsNone(local["host"])
        self.assertEqual(remote["host"], "box")
        self.assertEqual([(m["name"], m["host"]) for m in self.store.list_managed_members(topic="alpha")],
                         [("Local", None), ("Remote", "box")])

        self.store.close()
        conn = sqlite3.connect(self.config.db_path)
        conn.execute("ALTER TABLE managed_members DROP COLUMN host")
        conn.execute("PRAGMA user_version = 43")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.config)
        migrated = self.store.managed_member(topic="alpha", name="Remote")
        self.assertIsNotNone(migrated)
        self.assertIsNone(migrated["host"])

    def test_remote_command_exact_and_local_default_unchanged(self) -> None:
        self.config.home = Path("/home/shared state/it's here")
        self.config.url = "http://127.0.0.1:8765"
        self.mg.dasteam = ["/opt/dasteam with 'quote'/bin/dasteam"]
        local = self.mg.run_argv("alpha", "Hermes", fresh=True)
        self.assertEqual(local, ["/opt/dasteam with 'quote'/bin/dasteam", "--home", "/home/shared state/it's here",
                                 "--url", "http://127.0.0.1:8765", "managed", "run", "Hermes", "--team", "alpha",
                                 "--fresh"])
        self.assertNotIn("ssh", local)

        cwd = "/home/work shared/it's \"quoted\""
        remote = self.mg.run_argv("alpha", "Hermes", fresh=True, host="box", cwd=cwd)
        remote_argv = ["dasteam", "managed", "run", "Hermes", "--team", "alpha", "--fresh"]
        command = f"cd -- {shlex.quote(cwd)} && exec {shlex.join(['env', 'DASTEAM_MANAGED=alpha/Hermes', *remote_argv])}"
        self.assertEqual(remote, ["ssh", "-t", "-o", "BatchMode=yes", "-o", "NumberOfPasswordPrompts=0",
                                  "-o", "ServerAliveInterval=30", "box", command])
        self.assertEqual(len(remote), 10)
        self.assertEqual(shlex.split(command.split(" && exec ", 1)[0]), ["cd", "--", cwd])

        for fresh, reset, suffix in ((False, False, []), (False, True, ["--reset"])):
            with self.subTest(fresh=fresh, reset=reset):
                argv = self.mg.run_argv("alpha", "Hermes", fresh=fresh, reset=reset, host="box", cwd=cwd)
                remote_argv = ["dasteam", "managed", "run", "Hermes", "--team", "alpha", *suffix]
                self.assertEqual(shlex.split(argv[-1].split(" && exec ", 1)[1]),
                                 ["env", "DASTEAM_MANAGED=alpha/Hermes", *remote_argv])
        for argv in (remote, self.mg.run_argv("alpha", "Hermes", fresh=False, host="box", cwd=cwd),
                     self.mg.run_argv("alpha", "Hermes", fresh=False, reset=True, host="box", cwd=cwd)):
            self.assertNotIn(str(self.config.home), argv[-1])
            self.assertNotIn(self.config.url, argv[-1])
            self.assertNotIn(self.mg.dasteam[0], argv[-1])
            self.assertNotIn("--home", argv[-1])
            self.assertNotIn("--url", argv[-1])

    def test_add_registers_and_launches_remote_without_executing_ssh(self) -> None:
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = None
        member = self.mg.add("Hermes", cli="claude", role="developer", cwd=self.tmp.name, host="box")
        self.assertEqual(member["host"], "box")
        self.assertEqual(self.store.managed_member(topic="alpha", name="Hermes")["host"], "box")
        name, cwd, argv = self.mg.tmux.new_session.call_args.args
        self.assertEqual((name, cwd), ("Hermes", self.tmp.name))
        expected = self.mg.run_argv("alpha", "Hermes", fresh=True, host="box", cwd=self.tmp.name)
        self.assertEqual(argv, expected)

    def test_host_grammar_rejected(self) -> None:
        for bad in ("box;id", "box -oProxyCommand=id", "user@box", "-oBatchMode=no", "box/name", ""):
            with self.subTest(bad=bad), self.assertRaises(UsageError):
                self.mg.run_argv("alpha", "Hermes", fresh=True, host=bad)

    def test_host_not_in_the_teams_configured_list_rejected(self) -> None:
        with self.assertRaisesRegex(UsageError, "not a configured SSH host"):
            self.mg.run_argv("alpha", "Hermes", fresh=True, host="global")
        with self.assertRaisesRegex(UsageError, "not a configured SSH host"):
            self.mg.add("Hermes", cli="claude", role="developer", cwd=self.tmp.name, host="global")
        self.assertIsNone(self.store.managed_member(topic="alpha", name="Hermes"))
        self.mg.tmux.new_session.assert_not_called()

    def test_host_config_list_and_per_team_override(self) -> None:
        self.assertEqual(self.mg.ssh_hosts("alpha"), ["box"])
        self.assertEqual(self.mg.ssh_hosts("other"), ["global"])
        self.mg.config.managed["teams"]["alpha"]["ssh_hosts"] = ["bad;id"]
        with self.assertRaisesRegex(UsageError, "invalid SSH host"):
            self.mg.ssh_hosts("alpha")
        self.mg.config.managed["teams"]["alpha"]["ssh_hosts"] = "box"
        with self.assertRaisesRegex(UsageError, "ssh_hosts.*list"):
            self.mg.ssh_hosts("alpha")

    def test_cli_host_option_reaches_managed_add_without_launching(self) -> None:
        with mock.patch("dasteam.managed.cli.Managed") as cls:
            cls.return_value.add.return_value = {"name": "Hermes", "cli": "claude", "cwd": "/w", "moved": False,
                                                "named": False, "host": "box"}
            rc = run_cli(["--home", str(self.config.home), "managed", "add", "Hermes", "--cli", "claude",
                          "--role", "developer", "--cwd", "/w", "--host", "box"])
        self.assertEqual(rc, 0)
        self.assertEqual(cls.return_value.add.call_args.kwargs["host"], "box")
        cls.return_value.add.assert_called_once()


class TestRemoteJoinRule(SSHMemberCase):
    def setUp(self) -> None:
        super().setUp()
        self.store.add_managed_member(topic="alpha", name="Local", cli="claude", role="developer", cwd="/w")
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w", host="box")
        self.socket = "/tmp/dasteam,123,0"

    def refusal(self, name: str, hostname: str, *, managed: str | None = None, tmux: bool = False) -> str | None:
        env = {"DASTEAM_MANAGED": managed or f"alpha/{name}"}
        if tmux:
            env["TMUX"] = self.socket
        return join_refusal(self.store, name, ["alpha"], env, hostname=hostname)

    def test_local_socket_rule_is_unchanged(self) -> None:
        self.assertIsNotNone(self.refusal("Local", "box"))
        self.assertIsNone(self.refusal("Local", "box", tmux=True))
        self.assertIsNotNone(self.refusal("Local", "box", managed="alpha/Other", tmux=True))

    def test_remote_registration_requires_its_hostname(self) -> None:
        resolved = mock.Mock(returncode=0, stdout="hostname box.example\n", stderr="")
        with mock.patch("dasteam.managed.team.subprocess.run", return_value=resolved) as run:
            self.assertIsNone(self.refusal("Remote", "box"))
            run.assert_not_called()
            self.assertIsNone(self.refusal("Remote", "box.example"))
            self.assertIsNotNone(self.refusal("Remote", "other"))
            self.assertEqual(run.call_count, 2)
            run.assert_called_with(["ssh", "-G", "box"], stdin=mock.ANY, stdout=mock.ANY, stderr=mock.ANY,
                                   text=True, timeout=mock.ANY, check=False)
        self.assertIsNotNone(self.refusal("Remote", "box", managed="alpha/Other"))

    def test_unmatched_or_unresolvable_remote_host_is_refused(self) -> None:
        with mock.patch("dasteam.managed.team.subprocess.run",
                        return_value=mock.Mock(returncode=0, stdout="hostname box.example\n", stderr="")):
            self.assertIsNotNone(self.refusal("Remote", "other.example"))
        with mock.patch("dasteam.managed.team.subprocess.run", side_effect=OSError("ssh missing")):
            self.assertIsNotNone(self.refusal("Remote", "other"))
        self.assertIsNotNone(self.refusal("Nobody", "box", tmux=True))


class TestBridgeAndDashboard(SSHMemberCase):
    def test_bridge_dashboard_and_relay_keep_host_and_choices(self) -> None:
        bridge = Bridge.__new__(Bridge)
        bridge.mg = mock.Mock()
        bridge.mg.add.return_value = {"name": "Remote", "host": "box"}
        bridge._controls_lock = threading.Lock()
        bridge._controls = {}
        req = {"name": "Remote", "cli": "claude", "role": "developer", "cwd": "/w", "host": "box"}
        self.assertEqual(bridge.add(req)["host"], "box")
        self.assertEqual(bridge.mg.add.call_args.kwargs["host"], "box")
        with self.assertRaisesRegex(UsageError, "host.*string"):
            bridge.add({**req, "host": ["box"]})

        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w", host="box")
        dash = Dashboard(self.store, self.config)
        team = dash.managed_teams()[0]
        self.assertEqual(team["ssh_hosts"], ["box"])
        self.assertEqual(team["members"][0]["host"], "box")

        class Relay:
            token = "page-secret"
            ui: dict = {}

            def __init__(self) -> None:
                self.calls = []

            def bridge_call(self, topic, where, fields, timeout):
                self.calls.append((topic, where, fields, timeout))
                return 200, {"host": fields["host"]}

        relay = Relay()
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(relay, frozenset(LOCAL_HOSTS)))
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        thread.start()
        try:
            origin = f"http://localhost:{server.server_address[1]}"
            conn = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
            conn.request("POST", "/term/alpha/add", body=json.dumps(req),
                         headers={"Content-Type": "application/json", "Origin": origin, "X-Dasteam-Token": "page-secret"})
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(json.loads(response.read())["host"], "box")
            conn.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(5)
        self.assertEqual(relay.calls[0][2]["host"], "box")


if __name__ == "__main__":
    unittest.main()
