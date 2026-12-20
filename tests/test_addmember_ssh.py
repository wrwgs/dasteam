"""Run a managed member on a configured SSH host; no test opens an SSH connection."""

from __future__ import annotations

import http.client
import io
import json
import os
import shlex
import sqlite3
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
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
    def test_host_and_start_token_round_trip_null_default_and_additive_migration(self) -> None:
        local = self.store.add_managed_member(topic="alpha", name="Local", cli="claude", role="developer", cwd="/w")
        remote = self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w",
                                              host="box", start_token="current-start")
        self.assertIsNone(local["host"])
        self.assertIsNone(local["start_token"])
        self.assertEqual(remote["host"], "box")
        self.assertEqual(remote["start_token"], "current-start")
        self.assertEqual([(m["name"], m["host"], m["start_token"])
                          for m in self.store.list_managed_members(topic="alpha")],
                         [("Local", None, None), ("Remote", "box", "current-start")])

        self.store.close()
        conn = sqlite3.connect(self.config.db_path)
        conn.execute("ALTER TABLE managed_members DROP COLUMN host")
        conn.execute("ALTER TABLE managed_members DROP COLUMN start_token")
        conn.execute("PRAGMA user_version = 43")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.config)
        migrated = self.store.managed_member(topic="alpha", name="Remote")
        self.assertIsNotNone(migrated)
        self.assertIsNone(migrated["host"])
        self.assertIsNone(migrated["start_token"])

    def test_remote_command_exact_and_local_default_unchanged(self) -> None:
        self.config.home = Path("/home/shared state/it's here")
        self.config.url = "http://127.0.0.1:8765"
        self.mg.dasteam = ["/opt/dasteam with 'quote'/bin/dasteam"]
        local = self.mg.run_argv("alpha", "Hermes", fresh=True, start_token="local-start")
        self.assertEqual(local, ["/opt/dasteam with 'quote'/bin/dasteam", "--home", "/home/shared state/it's here",
                                 "--url", "http://127.0.0.1:8765", "managed", "run", "Hermes", "--team", "alpha",
                                 "--fresh"])
        self.assertNotIn("ssh", local)

        cwd = "/home/work shared/it's \"quoted\""
        remote = self.mg.run_argv("alpha", "Hermes", fresh=True, host="box", cwd=cwd, start_token="current-start")
        remote_argv = ["dasteam", "managed", "run", "Hermes", "--team", "alpha", "--fresh"]
        prefix = ["env", "DASTEAM_MANAGED=alpha/Hermes", "DASTEAM_MANAGED_START=current-start"]
        command = f"cd -- {shlex.quote(cwd)} && exec {shlex.join([*prefix, *remote_argv])}"
        self.assertEqual(remote, ["ssh", "-t", "-o", "BatchMode=yes", "-o", "NumberOfPasswordPrompts=0",
                                  "-o", "ServerAliveInterval=30", "box", command])
        self.assertEqual(len(remote), 10)
        self.assertEqual(shlex.split(command.split(" && exec ", 1)[0]), ["cd", "--", cwd])

        for fresh, reset, suffix in ((False, False, []), (False, True, ["--reset"])):
            with self.subTest(fresh=fresh, reset=reset):
                argv = self.mg.run_argv("alpha", "Hermes", fresh=fresh, reset=reset, host="box", cwd=cwd,
                                        start_token="current-start")
                remote_argv = ["dasteam", "managed", "run", "Hermes", "--team", "alpha", *suffix]
                self.assertEqual(shlex.split(argv[-1].split(" && exec ", 1)[1]), [*prefix, *remote_argv])
        for argv in (remote, self.mg.run_argv("alpha", "Hermes", fresh=False, host="box", cwd=cwd,
                                              start_token="current-start"),
                     self.mg.run_argv("alpha", "Hermes", fresh=False, reset=True, host="box", cwd=cwd,
                                      start_token="current-start")):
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
        self.assertNotIn("start_token", member)
        stored = self.store.managed_member(topic="alpha", name="Hermes")
        self.assertTrue(stored["start_token"])
        self.assertNotEqual(stored["start_token"], "current-start")
        self.assertEqual(stored["host"], "box")
        name, cwd, argv = self.mg.tmux.new_session.call_args.args
        self.assertEqual((name, cwd), ("Hermes", self.tmp.name))
        expected = self.mg.run_argv("alpha", "Hermes", fresh=True, host="box", cwd=self.tmp.name,
                                    start_token=stored["start_token"])
        self.assertEqual(argv, expected)
        self.assertIsNone(self.mg.tmux.new_session.call_args.kwargs.get("env"))

    def test_local_start_uses_token_pane_environment(self) -> None:
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = None
        member = self.mg.add("Local", cli="claude", role="developer", cwd=self.tmp.name)
        self.assertNotIn("start_token", member)
        token = self.store.managed_member(topic="alpha", name="Local")["start_token"]
        self.assertTrue(token)
        self.assertEqual(self.mg.tmux.new_session.call_args.kwargs["env"], {"DASTEAM_MANAGED_START": token})
        local = self.mg.tmux.new_session.call_args.args[2]
        self.assertNotIn(token, local)

    def test_start_and_restore_rotate_token_only_when_they_respawn(self) -> None:
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = None
        self.mg.add("Local", cli="claude", role="developer", cwd=self.tmp.name)
        first = self.store.managed_member(topic="alpha", name="Local")["start_token"]
        self.mg.tmux.session_name.return_value = "Local"
        self.mg.tmux.panes.return_value = {"Local": mock.Mock(dead=False, pid=123)}
        with self.assertRaisesRegex(UsageError, "Local is running"):
            self.mg.start("Local")
        self.assertEqual(self.store.managed_member(topic="alpha", name="Local")["start_token"], first)

        self.mg.tmux.panes.return_value = {"Local": mock.Mock(dead=True)}
        self.mg.start("Local")
        second = self.store.managed_member(topic="alpha", name="Local")["start_token"]
        self.assertNotEqual(second, first)
        self.assertEqual(self.mg.tmux.respawn.call_args.kwargs["env"], {"DASTEAM_MANAGED_START": second})

        self.mg.tmux.panes.return_value = {"Local": mock.Mock(dead=False)}
        self.assertEqual(self.mg.restore()["members"], [{"name": "Local", "action": "running"}])
        self.assertEqual(self.store.managed_member(topic="alpha", name="Local")["start_token"], second)
        self.mg.tmux.panes.return_value = {"Local": mock.Mock(dead=True)}
        self.assertEqual(self.mg.restore()["members"], [{"name": "Local", "action": "respawned"}])
        third = self.store.managed_member(topic="alpha", name="Local")["start_token"]
        self.assertNotIn(third, (first, second))
        self.assertEqual(self.mg.tmux.respawn.call_args.kwargs["env"], {"DASTEAM_MANAGED_START": third})

    def test_host_grammar_rejected(self) -> None:
        for bad in ("box;id", "box -oProxyCommand=id", "user@box", "-oBatchMode=no", "box/name", ""):
            with self.subTest(bad=bad), self.assertRaises(UsageError):
                self.mg.run_argv("alpha", "Hermes", fresh=True, host=bad, start_token="current-start")

    def test_host_not_in_the_teams_configured_list_rejected(self) -> None:
        with self.assertRaisesRegex(UsageError, "not a configured SSH host"):
            self.mg.run_argv("alpha", "Hermes", fresh=True, host="global", start_token="current-start")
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
        self.store.add_managed_member(topic="alpha", name="Local", cli="claude", role="developer", cwd="/w",
                                      start_token="local-start")
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w", host="box",
                                      start_token="current-start")
        self.socket = "/tmp/dasteam,123,0"

    def refusal(self, name: str, *, token: str | None = None, managed: str | None = None,
                tmux: bool = False) -> str | None:
        env = {"DASTEAM_MANAGED": managed or f"alpha/{name}"}
        if token is not None:
            env["DASTEAM_MANAGED_START"] = token
        if tmux:
            env["TMUX"] = self.socket
        return join_refusal(self.store, name, ["alpha"], env)

    def test_local_socket_rule_is_unchanged(self) -> None:
        self.assertIsNotNone(self.refusal("Local", token="local-start"))
        self.assertIsNone(self.refusal("Local", tmux=True))
        self.assertIsNone(self.refusal("Local", token="local-start", tmux=True))
        self.assertIsNotNone(self.refusal("Local", managed="alpha/Other", token="local-start", tmux=True))

    def test_remote_current_start_token_joins(self) -> None:
        with mock.patch("dasteam.managed.team.subprocess.run") as run:
            self.assertIsNone(self.refusal("Remote", token="current-start"))
            self.assertIsNotNone(self.refusal("Remote", managed="alpha/Other", token="current-start"))
            self.assertIsNotNone(self.refusal("Nobody", token="current-start", tmux=True))
            run.assert_not_called()

    def test_remote_older_start_token_is_refused(self) -> None:
        self.assertIsNotNone(self.refusal("Remote", token="older-start"))

    def test_remote_missing_start_token_is_refused(self) -> None:
        self.assertIsNotNone(self.refusal("Remote"))

    def test_restart_and_reset_invalidate_the_old_start_token(self) -> None:
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = "Remote"
        self.mg.tmux.panes.return_value = {"Remote": mock.Mock(dead=True)}
        for control in (self.mg.restart, self.mg.reset):
            with self.subTest(control=control.__name__), mock.patch.object(self.mg, "stop"), \
                    mock.patch.object(self.store, "update_managed_member_start_token",
                                      wraps=self.store.update_managed_member_start_token) as rotate:
                previous = self.store.managed_member(topic="alpha", name="Remote")["start_token"]
                control("Remote")
                rotate.assert_called_once()
                current = self.store.managed_member(topic="alpha", name="Remote")["start_token"]
                self.assertTrue(current)
                self.assertNotEqual(current, previous)
                self.assertIsNotNone(self.refusal("Remote", token=previous))
                self.assertIsNone(self.refusal("Remote", token=current))
                argv = self.mg.tmux.respawn.call_args.args[2]
                self.assertIn(f"DASTEAM_MANAGED_START={current}", shlex.split(argv[-1]))


def thread_env(argv: list[str]) -> dict[str, str]:
    """What Codex sets in the tool commands of the thread `argv` starts (its per-thread
    `shell_environment_policy.set`): all a tool command in the shared server has of the member."""
    prefix = "shell_environment_policy.set."
    return {value[len(prefix):].split("=", 1)[0]: json.loads(value.split("=", 1)[1])
            for flag, value in zip(argv, argv[1:]) if flag == "-c" and value.startswith(prefix)}


class TestCodexThreadJoin(SSHMemberCase):
    """A Codex member's `msg join` runs in the host's shared server, which has none of the member's
    environment: it joins by what `managed run` gives its thread, and a thread started any other way
    is refused."""

    def setUp(self) -> None:
        super().setUp()
        self.store.add_managed_member(topic="alpha", name="Local", cli="codex", role="developer", cwd="/w",
                                      start_token="local-start")
        self.store.add_managed_member(topic="alpha", name="Remote", cli="codex", role="developer", cwd="/w",
                                      host="box", start_token="current-start")

    def run_member(self, name: str, env: dict[str, str]) -> dict[str, str]:
        """The tool environment of the thread `dasteam managed run NAME` starts, run in the environment
        its pane gives it."""
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="box", env=env)
        with mock.patch("dasteam.managed.team.os.chdir"), \
                mock.patch("dasteam.managed.team.os.execvpe") as execvpe, redirect_stdout(io.StringIO()):
            mg.run("alpha", name, fresh=True)
        return thread_env(execvpe.call_args.args[1])

    def test_run_on_host_thread_carries_the_current_start_token_and_joins(self) -> None:
        # The SSH line sets DASTEAM_MANAGED and this start's token inline (`run_argv`).
        tool = self.run_member("Remote", {"DASTEAM_MANAGED": "alpha/Remote", "DASTEAM_MANAGED_START": "current-start"})
        self.assertEqual(tool["DASTEAM_MANAGED"], "alpha/Remote")
        self.assertEqual(tool["DASTEAM_MANAGED_START"], "current-start")
        self.assertIsNone(join_refusal(self.store, "Remote", ["alpha"], tool))
        # A thread started outside its session: by hand (nothing of the member), or by an earlier start.
        self.assertIsNotNone(join_refusal(self.store, "Remote", ["alpha"], {}))
        self.store.update_managed_member_start_token(topic="alpha", name="Remote", start_token="next-start")
        self.assertIsNotNone(join_refusal(self.store, "Remote", ["alpha"], tool))

    def test_a_thread_without_a_url_resolves_the_store_as_its_client_does(self) -> None:
        # The client's environment has no DASTEAM_URL (`run` removes it); the server's may have one.
        self.config.url = None
        tool = self.run_member("Local", {"DASTEAM_URL": "http://server:1", "TMUX": "/tmp/t/dasteam,123,4"})
        self.assertEqual(tool["DASTEAM_URL"], "")
        base = Path(self.tmp.name)
        clean = {"XDG_CONFIG_HOME": str(base / "xdg"), "DASTEAM_HOME": str(base)}
        with mock.patch.dict("os.environ", clean, clear=False):
            os.environ.pop("DASTEAM_URL", None)
            unset = load_config(allow_unsafe_fs=True).url
            with mock.patch.dict("os.environ", {"DASTEAM_URL": tool["DASTEAM_URL"]}):
                self.assertEqual(load_config(allow_unsafe_fs=True).url, unset)
            with mock.patch.dict("os.environ", {"DASTEAM_URL": "http://server:1"}):
                self.assertNotEqual(load_config(allow_unsafe_fs=True).url, unset)  # what it would reach without

    def test_local_thread_carries_its_session_not_the_token_and_joins(self) -> None:
        tool = self.run_member("Local", {"DASTEAM_MANAGED_START": "local-start", "TMUX": "/tmp/t/dasteam,123,4"})
        self.assertEqual(tool["DASTEAM_MANAGED"], "alpha/Local")
        self.assertEqual(tool["TMUX"], "/tmp/t/dasteam,123,4")
        self.assertNotIn("DASTEAM_MANAGED_START", tool)  # its join checks the socket, not the token
        self.assertEqual(tool["DASTEAM_URL"], "")  # no URL here: not the server's
        self.assertIsNone(join_refusal(self.store, "Local", ["alpha"], tool))
        # A thread started outside its session: by hand, or in another tmux server.
        self.assertIsNotNone(join_refusal(self.store, "Local", ["alpha"], {}))
        self.assertIsNotNone(join_refusal(self.store, "Local", ["alpha"], {**tool, "TMUX": "/tmp/t/default,123,4"}))


class TestBridgeAndDashboard(SSHMemberCase):
    def assert_external_member_output(self, value: object) -> None:
        text = value if isinstance(value, str) else json.dumps(value, default=str)
        self.assertNotIn("test-value", text)
        if isinstance(value, dict):
            self.assertNotIn("start_token", value)
            for nested in value.values():
                self.assert_external_member_output(nested)
        elif isinstance(value, list):
            for nested in value:
                self.assert_external_member_output(nested)

    def test_cli_list_text_and_json_never_contain_the_start_token(self) -> None:
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w",
                                      host="box", start_token="test-value")
        self.mg.tmux.running.return_value = False
        for json_output in (False, True):
            with self.subTest(json=json_output), mock.patch("dasteam.managed.cli.Managed", return_value=self.mg):
                out = io.StringIO()
                argv = ["--home", str(self.config.home), *(["--json"] if json_output else []), "managed", "list"]
                with redirect_stdout(out):
                    self.assertEqual(run_cli(argv), 0)
                text = out.getvalue()
                self.assertIn("Remote", text)
                self.assert_external_member_output(text)
                if json_output:
                    self.assert_external_member_output(json.loads(text))

    def test_bridge_add_and_move_never_return_the_start_token(self) -> None:
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = None
        bridge = Bridge.__new__(Bridge)
        bridge.mg = self.mg
        bridge._controls_lock = threading.Lock()
        bridge._controls = {}
        for moved in (False, True):
            with self.subTest(moved=moved):
                name = "Moved" if moved else "Added"
                req = {"name": name, "cli": "claude", "role": "developer", "cwd": self.tmp.name}
                running = {"agent_disp": name, "parent_agent": None}
                with mock.patch.object(self.store, "get_session", return_value=running if moved else None), \
                        mock.patch.object(self.mg, "_check_movable"), mock.patch.object(self.mg, "_move"):
                    answer = bridge.add(req)
                self.assertEqual(answer["moved"], moved)
                self.assert_external_member_output(answer)
                self.assertTrue(self.store.managed_member(topic="alpha", name=name)["start_token"])

    def test_list_web_payload_and_remove_never_contain_the_start_token(self) -> None:
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w",
                                      host="box", start_token="test-value")
        self.mg.tmux.running.return_value = False
        self.assert_external_member_output(self.mg.list())
        self.assert_external_member_output(Dashboard(self.store, self.config).managed_teams())
        self.assert_external_member_output(self.mg.remove("Remote", force=True))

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
