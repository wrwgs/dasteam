# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Run a managed member on a configured SSH host; no test opens an SSH connection."""

from __future__ import annotations

import http.client
import io
import json
import os
import shlex
import subprocess
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.managed.bridge import Bridge
from dasteam.managed.team import DIR_LIST_MAX, Managed, join_refusal
from dasteam.managed.tmux import SSH_LOGIN_SCRIPT, Pane, Tmux
from dasteam.store.db import LocalStore
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import NotFound, UsageError


def listing(path: str, **fields: object) -> bytes:
    """What `dasteam managed dirs PATH --json` prints."""
    parent = os.path.dirname(path) if path != "/" else None
    return json.dumps({"host": "box", "path": path, "parent": parent, "entries": [], "truncated": False, **fields}).encode()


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
        self.mg = Managed(self.store, self.config, tmux=mock.Mock(socket="dasteam"), host="local", env={},
                          dasteam=["/opt/dasteam with 'quote'/bin/dasteam"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()


class TestCommandAndRegistration(SSHMemberCase):
    def test_host_and_start_token_round_trip_and_null_default(self) -> None:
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
        with mock.patch.object(Managed, "run_bounded", return_value=(0, listing(self.tmp.name), "")):
            member = self.mg.add("Hermes", cli="claude", role="developer", cwd=self.tmp.name, host="box")
        self.assertEqual(member["host"], "box")
        self.assertNotIn("start_token", member)
        stored = self.store.managed_member(topic="alpha", name="Hermes")
        self.assertTrue(stored["start_token"])
        self.assertNotEqual(stored["start_token"], "current-start")
        self.assertEqual(stored["host"], "box")
        name, cwd, argv = self.mg.tmux.new_session.call_args.args
        self.assertEqual((name, cwd), ("Hermes", os.path.expanduser("~")))  # the path is the host's, not a local start directory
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
            cls.return_value.add.return_value = {"name": "Hermes", "topic": "alpha", "cli": "claude", "cwd": "/w", "moved": False,
                                                "named": False, "host": "box"}
            rc = run_cli(["--home", str(self.config.home), "managed", "add", "Hermes", "--cli", "claude",
                          "--role", "developer", "--cwd", "/w", "--host", "box"])
        self.assertEqual(rc, 0)
        self.assertEqual(cls.return_value.add.call_args.kwargs["host"], "box")
        cls.return_value.add.assert_called_once()


class TestRestartOnAnotherHost(SSHMemberCase):
    """`dasteam managed restart NAME --host H`: the conversation goes along, or nothing ends."""

    SID = "11111111-2222-3333-4444-555555555555"

    def setUp(self) -> None:
        super().setUp()
        self.claude = Path(self.tmp.name) / "claude"
        patch = mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(self.claude)})
        patch.start()
        self.addCleanup(patch.stop)
        self.store.add_managed_member(topic="alpha", name="Hermes", cli="claude", role="architect", cwd=self.tmp.name,
                                      start_token="old-start")
        self.store.join_session(session_id=self.SID, agent="Hermes", topics=["alpha"], cli="claude", host="old-host")
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = "Hermes"
        self.mg.tmux.panes.return_value = {"Hermes": mock.Mock(dead=True)}
        self.answers = {"dirs": (0, listing(self.tmp.name), ""),
                        "resumable": (0, json.dumps({"resume": self.SID}).encode(), "")}
        self.asked: list[list[str]] = []
        self.mg.run_bounded = self.answer  # type: ignore[method-assign]

    def answer(self, argv: list[str], timeout_s: float, cap: int) -> tuple[int | None, bytes, str]:
        self.asked.append(argv)
        words = shlex.split(argv[-1])
        return self.answers["old" if words[0] == "sh" else words[2]]

    def on_box(self, cli_pid: int | None = 4242) -> None:
        """Hermes runs on `box`, whose own name is `box-os`; the transcripts are shared."""
        self.store.set_managed_member_host(topic="alpha", name="Hermes", host="box")
        self.store.join_session(session_id=self.SID, agent="Hermes", topics=["alpha"], cli="claude", host="box-os",
                                cli_pid=cli_pid)
        self.transcript()
        self.answers["old"] = (0, b"box-os\ngone\n", "")
        self.mg.grace_s = self.mg.poll_s = 0.0

    def transcript(self) -> None:
        d = self.claude / "projects" / "p"
        d.mkdir(parents=True)
        (d / f"{self.SID}.jsonl").write_text("{}\n")

    def member(self) -> dict:
        return self.store.managed_member(topic="alpha", name="Hermes")

    def run_argv_here(self) -> list[str]:
        with mock.patch("dasteam.managed.team.os.execvpe") as ex, mock.patch("dasteam.managed.team.os.chdir"), \
                redirect_stdout(io.StringIO()):
            self.mg.run("alpha", "Hermes")
        return ex.call_args.args[1]

    def test_it_moves_and_later_restarts_stay_there(self) -> None:
        res = self.mg.restart("hermes", host="box")
        self.assertEqual((res["started"], res["host"]), (True, "box"))
        self.assertEqual([(a[-2], shlex.split(a[-1])) for a in self.asked],
                         [("box", ["dasteam", "managed", "dirs", self.tmp.name, "--json"]),
                          ("box", ["dasteam", "managed", "resumable", "Hermes", "--team", "alpha"])])
        for _ in range(2):
            m = self.member()
            self.assertEqual(m["host"], "box")
            self.assertNotEqual(m["start_token"], "old-start")
            argv = self.mg.tmux.respawn.call_args.args[2]
            self.assertEqual(argv, self.mg.run_argv("alpha", "Hermes", fresh=False, host="box", cwd=self.tmp.name,
                                                    start_token=m["start_token"]))
            self.mg.restart("Hermes")
        self.assertEqual(len(self.asked), 2)  # a plain restart asks nothing

    def test_refused_before_anything_ends(self) -> None:
        self.mg._stop = mock.Mock()  # type: ignore[method-assign]
        good = dict(self.answers)
        for command, reply, why in (
                ("resumable", (0, b'{"resume": null}', ""), "no readable transcript on box"),
                ("resumable", (0, b'{"resume": "another"}', ""), "no readable transcript on box"),
                ("resumable", (0, b"hello", ""), "something else"),
                ("resumable", (64, b"", "invalid choice"), "cannot say.*invalid choice"),
                ("resumable", (None, b"", ""), "does not answer"),
                ("dirs", (1, b"", "dasteam managed: no such directory"), "working directory"),
                ("dirs", (255, b"", "refused"), "does not answer")):
            self.answers = {**good, command: reply}
            with self.subTest(why=why), self.assertRaisesRegex(UsageError, why):
                self.mg.restart("Hermes", host="box")
        with self.assertRaisesRegex(UsageError, "not a configured SSH host"):
            self.mg.restart("Hermes", host="global")
        self.answers = good
        with mock.patch.object(self.store, "set_managed_member_host", side_effect=UsageError("unknown method")), \
                self.assertRaisesRegex(UsageError, "unknown method"):
            self.mg.restart("Hermes", host="box")
        self.mg._stop.assert_not_called()
        self.mg.tmux.respawn.assert_not_called()
        self.assertEqual((self.member()["host"], self.member()["start_token"]), (None, "old-start"))

    def test_a_cli_that_does_not_end_keeps_its_host(self) -> None:
        self.mg._stop = mock.Mock(side_effect=UsageError("did not exit"))  # type: ignore[method-assign]
        with self.assertRaisesRegex(UsageError, "did not exit"):
            self.mg.restart("Hermes", host="box")
        self.assertIsNone(self.mg._stop.call_args.args[0]["host"])  # stopped as what it ran as
        self.assertIsNone(self.member()["host"])
        self.mg.tmux.respawn.assert_not_called()

    def test_back_to_the_teams_own_host(self) -> None:
        self.on_box()
        res = self.mg.restart("Hermes", host="local")
        self.assertEqual((res["started"], res["host"]), (True, "local"))
        self.assertNotIn("old_cli_unchecked", res)
        self.assertEqual([a[-2] for a in self.asked], ["box"])  # only whether the old CLI is gone
        self.assertIn("kill -0 4242", self.asked[0][-1])
        m = self.member()
        self.assertIsNone(m["host"])
        _, cwd, argv = self.mg.tmux.respawn.call_args.args
        self.assertEqual((cwd, argv), (self.tmp.name, self.mg.run_argv("alpha", "Hermes", fresh=False,
                                                                      start_token=m["start_token"])))
        self.assertEqual(self.mg.tmux.respawn.call_args.kwargs["env"], {"DASTEAM_MANAGED_START": m["start_token"]})

    def test_back_is_refused_before_anything_ends(self) -> None:
        self.on_box()
        self.mg._stop = mock.Mock()  # type: ignore[method-assign]
        with mock.patch("dasteam.managed.team.transcript_here", return_value=False), \
                self.assertRaisesRegex(UsageError, "no readable transcript on local"):
            self.mg.restart("Hermes", host="local")
        with mock.patch("dasteam.managed.team.Path.is_dir", return_value=False), \
                self.assertRaisesRegex(UsageError, "no such directory on local"):
            self.mg.restart("Hermes", host="local")
        self.mg._stop.assert_not_called()
        self.assertEqual(self.member()["host"], "box")

    def test_an_old_cli_that_still_runs_there_keeps_the_member_there(self) -> None:
        self.on_box()
        self.answers["old"] = (0, b"box-os\nruns\n", "")
        with self.assertRaisesRegex(UsageError, r"pid 4242\) still runs on box"):
            self.mg.restart("Hermes", host="local")
        self.assertEqual(self.member()["host"], "box")
        self.mg.tmux.respawn.assert_not_called()

    def test_an_old_host_that_cannot_tell_does_not_hold_the_member(self) -> None:
        self.on_box()
        for reply, why in (((255, b"", "refused"), "box: box does not answer: refused"),
                           ((None, b"", ""), "timeout"),
                           ((0, b"elsewhere\nruns\n", ""), "ran on box-os, not on elsewhere")):
            self.store.set_managed_member_host(topic="alpha", name="Hermes", host="box")
            self.answers["old"] = reply
            with self.subTest(why=why):
                self.assertIn(why, self.mg.restart("Hermes", host="local")["old_cli_unchecked"])
                self.assertIsNone(self.member()["host"])

    def test_without_a_recorded_process_the_old_host_is_not_asked(self) -> None:
        self.on_box(cli_pid=None)
        self.assertIn("not recorded", self.mg.restart("Hermes", host="local")["old_cli_unchecked"])
        self.assertEqual(self.asked, [])

    def test_the_question_to_the_old_host_runs_in_a_shell(self) -> None:
        self.on_box(cli_pid=os.getpid())
        self.mg.restart("Hermes", host="local")
        out = subprocess.run(["/bin/sh", "-c", self.asked[0][-1]], capture_output=True, text=True, check=True).stdout
        self.assertEqual(out.split(), [os.uname().nodename, "runs"])

    def test_fresh_needs_no_transcript(self) -> None:
        self.answers["resumable"] = (0, b'{"resume": null}', "")
        self.mg.restart("Hermes", host="box", fresh=True)
        self.assertEqual(len(self.asked), 1)
        self.assertIn("--fresh", self.mg.tmux.respawn.call_args.args[2][-1])

    def test_the_new_host_resumes_what_it_can_read(self) -> None:
        self.assertIsNone(self.mg.resumable("alpha", "Hermes"))
        self.assertNotIn("--resume", self.run_argv_here())
        self.transcript()
        self.assertEqual(self.mg.resumable("alpha", "Hermes"), self.SID)
        argv = self.run_argv_here()
        self.assertEqual(argv[argv.index("--resume") + 1], self.SID)

    def test_the_commands(self) -> None:
        self.transcript()
        out = io.StringIO()
        with redirect_stdout(out):
            rc = run_cli(["--home", str(self.config.home), "managed", "resumable", "Hermes", "--team", "alpha"])
        self.assertEqual((rc, json.loads(out.getvalue())), (0, {"resume": self.SID}))
        with mock.patch("dasteam.managed.cli.Managed") as cls, redirect_stdout(io.StringIO()) as said:
            cls.return_value.restart.return_value = {"name": "Hermes", "started": True, "host": "box"}
            rc = run_cli(["--home", str(self.config.home), "managed", "restart", "Hermes", "--host", "box"])
        self.assertEqual((rc, said.getvalue()), (0, "Hermes: started (resuming) on box\n"))
        cls.return_value.restart.assert_called_once_with("Hermes", fresh=False, host="box")

    def test_the_store_method_is_served(self) -> None:
        self.assertIn("set_managed_member_host", ALLOWED_RPC_METHODS)
        with self.assertRaises(NotFound):
            self.store.set_managed_member_host(topic="alpha", name="Nobody", host="box")


class TestShellOnTheExecutionHost(SSHMemberCase):
    """A plain shell that is an SSH login to the host a member runs on (docs/managed.md, "Plain shells")."""

    LOGIN = ["ssh", "-t", "-o", "BatchMode=yes", "-o", "NumberOfPasswordPrompts=0", "-o", "ServerAliveInterval=30", "box"]

    def setUp(self) -> None:
        super().setUp()
        self.config.managed["teams"]["alpha"]["ssh_hosts"] = ["box", "spare"]
        self.store.add_managed_member(topic="alpha", name="Local", cli="claude", role="developer", cwd="/w")
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd="/w",
                                      host="box", start_token="current-start")
        self.mg.tmux.running.return_value = True
        self.mg.tmux.panes.return_value = {}
        self.mg.tmux.server_env.return_value = "/home/me"

    def test_the_login_is_the_members_ssh_command_without_a_remote_command(self) -> None:
        self.assertEqual(self.mg.open_shell("box"), {"name": "shell-1", "number": 1, "host": "box"})
        self.mg.tmux.new_shell.assert_called_once_with("_shell-1", "/home/me", host="box", argv=self.LOGIN)
        member = self.mg.run_argv("alpha", "Remote", fresh=False, host="box", cwd="/w", start_token="current-start")
        self.assertEqual(member[:-1], self.LOGIN)

    def test_without_a_host_it_is_as_before(self) -> None:
        self.assertEqual(self.mg.open_shell(), {"name": "shell-1", "number": 1, "cwd": "/home/me"})
        self.mg.tmux.new_shell.assert_called_once_with("_shell-1", "/home/me")

    def test_any_other_host_is_refused_in_one_line(self) -> None:
        for bad, why in (("spare", "no member of alpha runs on spare"),  # configured, but no member there
                         ("global", "not a configured SSH host"), ("local", "not a configured SSH host"),
                         ("BOX", "not a configured SSH host"),
                         ("box;id", "invalid SSH host"), ("box id", "invalid SSH host"), ("$(id)", "invalid SSH host"),
                         ("-oProxyCommand=id", "invalid SSH host"), ("me@box", "invalid SSH host"),
                         ("box\n", "invalid SSH host"), ("", "invalid SSH host"),
                         (["box"], "invalid SSH host"), (1, "invalid SSH host"), (False, "invalid SSH host")):
            with self.subTest(bad=bad), self.assertRaises(UsageError) as cm:
                self.mg.open_shell(bad)
            self.assertIn(why, str(cm.exception))
            self.assertNotIn("\n", str(cm.exception))
        # A member there, but the host is no longer configured for the team: its start is refused as well.
        self.config.managed["teams"]["alpha"]["ssh_hosts"] = []
        with self.assertRaisesRegex(UsageError, "not a configured SSH host"):
            self.mg.open_shell("box")
        self.mg.tmux.new_shell.assert_not_called()

    def test_tmux_gets_an_argument_list_and_keeps_the_host_in_the_session(self) -> None:
        tmux = Tmux(env={})
        with mock.patch.object(Tmux, "run") as run:
            tmux.new_shell("_shell-2", "/home/me", host="box", argv=self.LOGIN)
            tmux.new_shell("_shell-3", "/home/me")
        remote, local = (list(c.args) for c in run.call_args_list)
        first = remote[:remote.index(";")]
        # A fixed script runs the login, which is its arguments: nothing is put into its text.
        self.assertEqual(first[first.index("--") + 1:], ["/bin/sh", "-c", SSH_LOGIN_SCRIPT, "ssh-login", *self.LOGIN])
        self.assertIn(["set-option", "-t", "=_shell-2:", "@dasteam_host", "box"], self.commands(remote))
        self.assertIn(["set-option", "-w", "-t", "=_shell-2:", "remain-on-exit", "off"], self.commands(remote))
        self.assertEqual(self.commands(local), [
            ["new-session", "-d", "-s", "_shell-3", "-c", "/home/me", "-x", "200", "-y", "50"],
            ["set-option", "-w", "-t", "=_shell-3:", "remain-on-exit", "off"]])

    def test_the_login_script_ends_with_the_login_and_waits_only_on_sshs_failure(self) -> None:
        def run(status: int, *args: str) -> subprocess.CompletedProcess[str]:
            fake = 'printf "<%s>" "$@"; exit ' + str(status)
            return subprocess.run(["/bin/sh", "-c", SSH_LOGIN_SCRIPT, "ssh-login", "/bin/sh", "-c", fake, "ssh", *args],
                                  input="\n", capture_output=True, text=True, timeout=20)
        for status in (0, 1, 130):
            p = run(status, "a b", "$(id)", ";")
            self.assertEqual((p.returncode, p.stdout), (status, "<a b><$(id)><;>"))
        p = run(255, "box")
        self.assertEqual((p.returncode, p.stdout), (255, "<box>\nssh ended with an error (255). Enter closes this terminal.\n"))

    @staticmethod
    def commands(args: list[str]) -> list[list[str]]:
        out: list[list[str]] = [[]]
        for a in args:
            if a == ";":
                out.append([])
            else:
                out[-1].append(a)
        return out

    def test_the_host_is_read_back_from_tmux_and_published(self) -> None:
        # What tmux lists is the only record, so a bridge started later reads the same.
        rows = "_shell-1|0||11|1|0||9|\n_shell-2|0||12|1|1||9|box\nRemote|0||13|1|0||9|\n"
        listed = {"list-panes": rows, "list-clients": "_shell-2|0\n_shell-2|0\n"}
        with mock.patch.object(Tmux, "socket_path", return_value=Path(__file__)), \
                mock.patch.object(Tmux, "run", side_effect=lambda *a, **k: mock.Mock(returncode=0, stdout=listed[a[0]])):
            panes = Tmux(env={}).panes()
        self.assertEqual({n: p.host for n, p in panes.items()}, {"_shell-1": None, "_shell-2": "box", "Remote": None})
        self.assertEqual(panes["_shell-2"].attached, 2)
        self.assertNotIn("host", panes["_shell-1"].as_dict())
        for _bridge in range(2):  # the second one started after the first ended
            mg = Managed(self.store, self.config, tmux=mock.Mock(socket="dasteam"), host="local", env={})
            mg.tmux.panes.return_value = panes
            mg.tmux.running.return_value = True
            mg.publish_state()
            team = mg.list(local=False)[0]
            self.assertEqual([(s["name"], s.get("host")) for s in team["shells"]], [("shell-1", None), ("shell-2", "box")])
            self.assertIs(team["ssh_shells"], True)

    def test_a_bridge_from_before_says_it_opens_none(self) -> None:
        state = {"host": "local", "sessions": {}, "server": True}
        with mock.patch("dasteam.managed.team.published_state", return_value=state):
            self.assertIs(self.mg.list(local=False)[0]["ssh_shells"], False)

    def test_closing_does_not_ask_about_sshs_own_children(self) -> None:
        pane = Pane("_shell-1", False, None, 11, 1.0, 0, "box")
        self.mg.tmux.panes.return_value = {"_shell-1": pane}
        with mock.patch("dasteam.managed.team.children", return_value=[(12, "nc")]):
            self.assertEqual(self.mg.close_shell(1), {"name": "shell-1", "closed": True, "running": []})
            self.mg.tmux.kill_session.assert_called_once_with("_shell-1")
            self.mg.tmux.panes.return_value = {"_shell-1": replace(pane, host=None)}
            self.assertEqual(self.mg.close_shell(1), {"name": "shell-1", "closed": False, "running": ["nc"]})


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




class TestDirectoryOnTheExecutionHost(SSHMemberCase):
    """A member with a host has its working directory on that host: add checks it there (one bounded
    `ssh HOST dasteam managed dirs PATH --json`, stubbed here), and no local pane starts in it."""
    ABSENT = "/only/on/the/execution/host"

    def setUp(self) -> None:
        super().setUp()
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = None

    def add(self, run: mock.Mock, cwd: str | None = None, **kw: object) -> dict:
        with mock.patch.object(Managed, "run_bounded", run):
            return self.mg.add("Hermes", cli="claude", role="developer", cwd=cwd or self.ABSENT, host="box", **kw)

    def test_add_succeeds_for_a_path_absent_here_when_the_host_has_it(self) -> None:
        self.assertFalse(os.path.exists(self.ABSENT))
        run = mock.Mock(return_value=(0, listing(self.ABSENT), ""))
        member = self.add(run)
        self.assertEqual((member["host"], member["cwd"]), ("box", self.ABSENT))
        self.assertEqual(self.store.managed_member(topic="alpha", name="Hermes")["cwd"], self.ABSENT)
        run.assert_called_once()
        argv, timeout, cap = run.call_args.args
        self.assertEqual(argv, ["ssh", "-o", "BatchMode=yes", "-o", "NumberOfPasswordPrompts=0", "-o", "ConnectTimeout=5",
                                "box", f"dasteam managed dirs {self.ABSENT} --json"])
        self.assertEqual((timeout, cap), (10.0, 1 << 20))
        name, cwd, pane = self.mg.tmux.new_session.call_args.args
        self.assertEqual(cwd, os.path.expanduser("~"))  # not the host's path
        self.assertIn(f"cd -- {self.ABSENT} && exec", pane[-1])

    def test_the_path_is_quoted_and_a_home_is_not_expanded_here(self) -> None:
        run = mock.Mock(return_value=(0, listing("/w/it's here"), ""))
        self.add(run, cwd="/w/it's here")
        self.assertEqual(run.call_args.args[0][-1], "dasteam managed dirs '/w/it'\"'\"'s here' --json")
        for bad in ("~/work", "relative/dir", ""):
            with self.subTest(cwd=bad), self.assertRaisesRegex(UsageError, "absolute"):
                self.add(run, cwd=bad or " ")
        self.assertEqual(run.call_count, 1)  # refused before any ssh

    def test_refused_when_the_host_says_there_is_no_such_directory(self) -> None:
        with self.assertRaisesRegex(UsageError, f"--cwd {self.ABSENT}: no such directory on box"):
            self.add(mock.Mock(return_value=(1, b"", "")))
        self.assertIsNone(self.store.managed_member(topic="alpha", name="Hermes"))
        self.mg.tmux.new_session.assert_not_called()

    def test_the_hosts_own_reason_reaches_add_and_the_bridge(self) -> None:
        line = f"dasteam managed: {self.ABSENT} is not a directory without symbolic links"
        with self.assertRaises(UsageError) as caught:
            self.add(mock.Mock(return_value=(1, b"", line)))
        self.assertEqual(str(caught.exception), f"--cwd {self.ABSENT} on box: {line[len('dasteam managed: '):]}")
        self.assertNotIn("no such directory", str(caught.exception))
        bridge = Bridge.__new__(Bridge)
        bridge.mg = self.mg
        with mock.patch.object(Managed, "run_bounded", mock.Mock(return_value=(1, b"", line))):
            with self.assertRaisesRegex(NotFound, f"^{self.ABSENT} on box: {self.ABSENT} is not a directory without symbolic"):
                bridge.directories(self.ABSENT, "box")

    def test_refused_with_one_line_when_the_host_does_not_answer(self) -> None:
        cases = [((255, b"", "ssh: connect to host box port 22: Connection timed out"), "box does not answer: ssh: connect"),
                 ((None, b"", ""), "box does not answer: no complete reply within 10 s"),
                 ((2, b"", "invalid choice: 'dirs'"), "box runs older dasteam code"),
                 ((127, b"", "dasteam: not found"), "box has no dasteam on its PATH"),
                 ((3, b"", ""), "box does not answer: exit 3")]
        for result, message in cases:
            with self.subTest(result=result), self.assertRaises(UsageError) as caught:
                self.add(mock.Mock(return_value=result))
            self.assertIn(message, str(caught.exception))
            self.assertNotIn("\n", str(caught.exception))
        self.assertIsNone(self.store.managed_member(topic="alpha", name="Hermes"))
        self.mg.tmux.new_session.assert_not_called()

    def test_a_local_add_is_unchanged(self) -> None:
        run = mock.Mock()
        with mock.patch.object(Managed, "run_bounded", run):
            member = self.mg.add("Local", cli="claude", role="developer", cwd=self.tmp.name)
            self.assertEqual(member["cwd"], self.tmp.name)
            self.assertEqual(self.mg.tmux.new_session.call_args.args[1], self.tmp.name)
            with self.assertRaisesRegex(UsageError, f"--cwd {self.ABSENT}: no such directory on local"):
                self.mg.add("Other", cli="claude", role="developer", cwd=self.ABSENT)
            with self.assertRaisesRegex(UsageError, "absolute"):
                self.mg.add("Other", cli="claude", role="developer", cwd="relative")
        run.assert_not_called()

    def test_start_restart_reset_and_restore_start_the_pane_in_the_home_directory(self) -> None:
        home = os.path.expanduser("~")
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd=self.ABSENT,
                                      host="box", start_token="t")
        self.store.add_managed_member(topic="alpha", name="Local", cli="claude", role="developer", cwd=self.tmp.name)
        tmux = self.mg.tmux
        tmux.panes.return_value = {}
        self.mg.start("Remote")  # no session yet: a new one
        self.assertEqual(tmux.new_session.call_args.args[:2], ("Remote", home))
        tmux.session_name.return_value = "Remote"
        tmux.panes.return_value = {"Remote": mock.Mock(dead=True)}
        for action in ("start", "restart", "reset"):
            getattr(self.mg, action)("Remote")
            self.assertEqual(tmux.respawn.call_args.args[:2], ("Remote", home), action)
            self.assertIn(f"cd -- {self.ABSENT} && exec", tmux.respawn.call_args.args[2][-1])
        tmux.session_name.return_value = "Local"
        tmux.panes.return_value = {"Local": mock.Mock(dead=True)}
        self.mg.start("Local")
        self.assertEqual(tmux.respawn.call_args.args[:2], ("Local", self.tmp.name))
        tmux.reset_mock()
        tmux.session_name.side_effect = lambda n: None
        tmux.panes.return_value = {}
        self.mg.restore()
        started = {c.args[0]: c.args[1] for c in tmux.new_session.call_args_list}
        self.assertEqual(started, {"Remote": home, "Local": self.tmp.name})
        # The waiting session of a move or attach also starts in the home directory (none of it is the host's path).
        remote = self.store.managed_member(topic="alpha", name="Remote")
        for step, running in ((self.mg._move, {"cli_pid": 99999999, "thread_id": ""}),
                              (self.mg._attach, {"cli_pid": 0, "thread_id": "t1"})):
            tmux.reset_mock()
            try:
                step(self.mg.team(), remote, running, wait_s=0, say=lambda text: None)
            except Exception:  # nothing runs: only where the waiting session started matters
                pass
            self.assertEqual(tmux.new_session.call_args.args[:2], ("Remote", home), step.__name__)
        tmux.session_name.side_effect = None
        tmux.session_name.return_value = "Remote"
        tmux.reset_mock()
        tmux.panes.return_value = {"Remote": mock.Mock(dead=True), "Local": mock.Mock(dead=True)}
        tmux.session_name.side_effect = lambda n: n
        self.mg.restore()
        self.assertEqual({c.args[0]: c.args[1] for c in tmux.respawn.call_args_list},
                         {"Remote": home, "Local": self.tmp.name})

    def test_files_of_a_member_on_a_host_are_read_there(self) -> None:
        bridge = Bridge.__new__(Bridge)
        bridge.mg = self.mg
        there = Path(self.tmp.name) / "there"  # stands for the host's disk
        there.mkdir()
        (there / "plan it's.md").write_text("# plan\n")
        (there / "p.png").write_bytes(b"\x89PNG")
        self.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer", cwd=str(there),
                                      host="box", start_token="t")
        ran = []

        def ssh(argv: list, timeout_s: float, cap: int) -> tuple:
            ran.append(argv)
            words = shlex.split(argv[-1])
            self.assertEqual(words[:3], ["dasteam", "managed", "read"])
            res = io.StringIO()
            with redirect_stdout(res):
                rc = run_cli(["--home", str(self.config.home), *words[1:]])
            return rc, res.getvalue().encode(), ""

        with mock.patch.object(Managed, "run_bounded", side_effect=ssh):
            shown = bridge.file("Remote", "plan it's.md")
            self.assertEqual((shown["text"], shown["path"]), ("# plan\n", str(there / "plan it's.md")))
            self.assertIn("read-only", shown["edit_error"])
            self.assertEqual([e["name"] for e in bridge.listing("Remote", "")["entries"]], ["p.png", "plan it's.md"])
            self.assertEqual(bridge.raw("Remote", "p.png"), ("image/png", b"\x89PNG", str(there / "p.png")))
            with self.assertRaisesRegex(NotFound, "on box"):
                bridge.file("Remote", "absent.md")
            # A relative path of the member's own text: its transcript is read on the host too.
            bridge.store = self.store
            other = Path(self.tmp.name) / "other"
            (other / "notes").mkdir(parents=True)
            (other / "notes" / "note.md").write_text("meant\n")
            projects = Path(self.tmp.name) / "claude" / "projects" / "p"
            projects.mkdir(parents=True)
            call = {"type": "assistant", "timestamp": "2026-12-28T10:00:00Z", "cwd": str(there), "message": {"content": [
                {"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": str(other / "notes" / "note.md")}}]}}
            (projects / "s1.jsonl").write_text(json.dumps(call) + "\n")
            with mock.patch.object(self.store, "get_session", return_value={"session_id": "s1", "transcript_path": None}), \
                    mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(projects.parents[1])}):
                self.assertEqual(bridge.file_response("Remote", "notes/note.md", as_of="now")[1]["path"], str(other / "notes" / "note.md"))
                with self.assertRaisesRegex(NotFound, "cannot tell which copy of notes/none.md is meant.*on box"):
                    bridge.listing("Remote", "notes/none.md", as_of="now")
        self.assertEqual(ran[0][-2], "box")
        self.assertIn("BatchMode=yes", ran[0])
        bridge._file_save_lock = threading.Lock()
        with self.assertRaisesRegex(UsageError, "does not edit them there"):
            bridge.save_file("Remote", {"path": "plan it's.md", "text": "x", "version": "0" * 64, "as": "owner"})
        self.assertEqual((there / "plan it's.md").read_text(), "# plan\n")


class TestListingOnTheExecutionHost(SSHMemberCase):
    """The bridge's /dirs with a host, and the strict reading of what another machine answers."""

    def dirs(self, result: tuple, host: str = "box", path: str = "/w") -> dict:
        bridge = Bridge.__new__(Bridge)
        bridge.mg = self.mg
        self.ran = mock.Mock(return_value=result)
        with mock.patch.object(Managed, "run_bounded", self.ran):
            return bridge.directories(path, host)

    def test_bridge_asks_the_host_over_ssh_and_names_it(self) -> None:
        out = self.dirs((0, listing("/w", entries=["a", "b"]), ""))
        self.assertEqual(out, {"host": "box", "path": "/w", "parent": "/", "entries": ["a", "b"], "truncated": False})
        argv = self.ran.call_args.args[0]
        self.assertEqual(argv[:8], ["ssh", "-o", "BatchMode=yes", "-o", "NumberOfPasswordPrompts=0", "-o", "ConnectTimeout=5", "box"])
        self.assertEqual(argv[8:], ["dasteam managed dirs /w --json"])
        self.dirs((0, listing("/home/u", parent="/home"), ""), path="")
        self.assertEqual(self.ran.call_args.args[0][-1], "dasteam managed dirs --json")  # the host's home

    def test_a_host_outside_the_teams_ssh_hosts_is_refused_without_ssh(self) -> None:
        for host in ("other", "global", "a b", "box;id", "-oProxyCommand=x"):
            with self.subTest(host=host), self.assertRaises(UsageError):
                self.dirs((0, listing("/w"), ""), host=host)
            self.ran.assert_not_called()

    def test_missing_directory_is_not_found_and_failures_are_one_line(self) -> None:
        with self.assertRaisesRegex(NotFound, "/gone: no such directory on box"):
            self.dirs((1, b"", ""), path="/gone")
        with self.assertRaisesRegex(UsageError, "^box does not answer: Permission denied"):
            self.dirs((255, b"", "Permission denied (publickey)."))
        with self.assertRaisesRegex(UsageError, "older dasteam code"):
            self.dirs((64, b"", ""))
        with self.assertRaisesRegex(UsageError, "absolute"):
            self.dirs((0, b"", ""), path="rel")

    def test_malformed_oversized_and_timed_out_answers_are_refused(self) -> None:
        good = json.loads(listing("/w"))
        bad = [b"", b"not json", b"\xff\xfe", b"[]", b"null", json.dumps({**good, "path": 3}).encode(),
               json.dumps({**good, "path": "w"}).encode(), json.dumps({**good, "parent": 3}).encode(),
               json.dumps({**good, "entries": "a"}).encode(), json.dumps({**good, "entries": ["a", 3]}).encode(),
               json.dumps({**good, "entries": ["a/b"]}).encode(), json.dumps({**good, "entries": [""]}).encode(),
               json.dumps({**good, "entries": ["x"] * 201}).encode(), json.dumps({**good, "truncated": "no"}).encode(),
               json.dumps({k: v for k, v in good.items() if k != "truncated"}).encode()]
        for out in bad:
            with self.subTest(out=out[:40]), self.assertRaisesRegex(UsageError, "not a directory listing"):
                self.dirs((0, out, ""))
        with self.assertRaisesRegex(UsageError, "box does not answer: no complete reply within 10 s"):
            self.dirs((None, b"x", ""))  # timed out, or more output than the cap
        self.assertEqual(self.dirs((0, listing("/", parent=None), ""))["parent"], None)

    def test_run_bounded_kills_a_slow_call_and_caps_its_output(self) -> None:
        import sys
        run = Managed.run_bounded
        self.assertEqual(run([sys.executable, "-c", "print('hi')"], 10, 100), (0, b"hi\n", ""))
        self.assertEqual(run([sys.executable, "-c", "import sys; sys.stderr.write('why\\nmore'); sys.exit(255)"], 10, 100),
                         (255, b"", "why"))
        rc, out, _ = run([sys.executable, "-c", "import time; time.sleep(30)"], 0.3, 100)
        self.assertEqual((rc, out), (None, b""))
        rc, out, _ = run([sys.executable, "-c", "print('x' * 5000)"], 10, 100)
        self.assertEqual((rc, len(out)), (None, 100))


class TestManagedDirsCommand(unittest.TestCase):
    """`dasteam managed dirs [PATH] --json`: the bridge's own listing, printed (a temporary tree only)."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_dirs(self, *path: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = run_cli(["--home", str(self.root / "home"), "managed", "dirs", *path, "--json"])
        return code, out.getvalue(), err.getvalue()

    def test_lists_directories_only_with_parent_and_cap(self) -> None:
        work = self.root / "work"
        for name in ("beta", "Alpha"):
            (work / name).mkdir(parents=True)
        (work / "file.txt").write_text("x", encoding="utf-8")
        (work / "link").symlink_to(work / "beta")
        code, out, _ = self.run_dirs(str(work))
        res = json.loads(out)
        self.assertEqual(code, 0)
        self.assertEqual((res["path"], res["parent"], res["entries"], res["truncated"]),
                         (str(work), str(self.root), ["Alpha", "beta"], False))
        crowded = self.root / "crowded"
        for i in range(DIR_LIST_MAX + 5):
            (crowded / f"d{i:03}").mkdir(parents=True)
        res = json.loads(self.run_dirs(str(crowded))[1])
        self.assertEqual((len(res["entries"]), res["truncated"]), (DIR_LIST_MAX, True))
        self.assertEqual(json.loads(self.run_dirs("/")[1])["parent"], None)

    def test_without_a_path_it_lists_the_home_directory(self) -> None:
        home = self.root / "h"
        (home / "sub").mkdir(parents=True)
        with mock.patch.dict(os.environ, {"HOME": str(home)}):
            res = json.loads(self.run_dirs()[1])
        self.assertEqual((res["path"], res["entries"]), (str(home), ["sub"]))

    def test_a_missing_path_or_a_file_exits_1_with_one_line(self) -> None:
        (self.root / "f").write_text("x", encoding="utf-8")
        for path in (str(self.root / "missing"), str(self.root / "f"), "relative"):
            with self.subTest(path=path):
                code, out, err = self.run_dirs(path)
                self.assertEqual((code, out), (1, ""))
                self.assertEqual(len(err.strip().splitlines()), 1)

if __name__ == "__main__":
    unittest.main()
