# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""No test reads the host's own configuration (`tests/__init__.py`): a host whose
`~/.config/dasteam/config.toml` names a `[machine] remote` or a `url` changes no test. No test
reaches the tmux server of the host's managed team: checked with a stand-in `tmux`, never a real one."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.managed.tmux import Tmux, TmuxError
from test_managed import Home

_SEEN: list[str] = []


class TestIsolated(unittest.TestCase):
    def test_a_test_sees_no_host_configuration(self) -> None:
        self.assertIsNone(load_config().machine.remote)
        self.assertIsNone(load_config().url)
        with tempfile.TemporaryDirectory() as td:
            self.assertIsNone(load_config(home=td).machine.remote)
        for name in ("HOME", "XDG_CONFIG_HOME", "DASTEAM_HOME"):
            self.assertTrue(os.environ.get(name, "").startswith(tempfile.gettempdir()), (name, os.environ.get(name)))
        self.assertNotIn("DASTEAM_URL", os.environ)

    def test_each_test_has_its_own_directories(self) -> None:
        for _ in range(2):
            _SEEN.append(os.environ["XDG_CONFIG_HOME"])
        self.assertTrue(Path(os.environ["HOME"]).is_dir())

    def test_zz_and_another(self) -> None:
        _SEEN.append(os.environ["XDG_CONFIG_HOME"])
        self.assertEqual(len(set(_SEEN)), 2, _SEEN)


# Records the options that choose the server, one call a line; runs nothing else.
STUB_TMUX = """#!/bin/sh
echo "$1 $2 TMUX=${TMUX-} $*" >> "${0%/*}/calls"
"""


class TestTmuxServer(unittest.TestCase):
    """Which tmux server the managed package and its tests address (task #6356)."""

    def setUp(self) -> None:
        # Outside any `Home`, and named by its path: when a home's directory goes, the stand-in
        # stays, and a `tmux` found on PATH is never run in its place.
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.stub = self.dir / "tmux"
        self.stub.write_text(STUB_TMUX)
        self.stub.chmod(0o755)
        self.enterContext(mock.patch("dasteam.managed.tmux.systemd_user_scope", return_value=[]))

    def tmux(self, env: dict[str, str]) -> Tmux:
        return Tmux(env={**env, "PATH": str(self.dir)}, executable=str(self.stub))

    def calls(self) -> list[str]:
        path = self.dir / "calls"
        return path.read_text().splitlines() if path.exists() else []

    def test_a_test_does_not_inherit_the_hosts_server(self) -> None:
        self.assertNotIn("TMUX", os.environ)
        self.assertNotIn("TMUX_PANE", os.environ)
        self.assertTrue(Tmux().socket_path().is_relative_to(Path(tempfile.gettempdir()).resolve()))
        self.assertNotEqual(Tmux().socket_path().parent.parent, Path("/tmp").resolve())

    def test_every_command_names_its_servers_socket(self) -> None:
        with mock.patch.dict(os.environ, {"TMUX": "/tmp/tmux-0/dasteam,1,0"}):  # as in a member's session
            home = Home()
        home.tmux = tmux = self.tmux(home.env)
        sock = tmux.socket_path()
        self.assertTrue(sock.is_relative_to(home.tmuxdir.resolve()))
        sock.parent.mkdir(mode=0o700)
        sock.touch()
        tmux.running()
        tmux.panes()
        tmux.new_session("Hermes", "/", ["true"], env={"A": "b"})
        tmux.new_shell("_shell-1", "/")
        tmux.respawn("Hermes", "/", ["true"])
        tmux.server_env("HOME")
        tmux.kill_session("Hermes")
        tmux.run(*tmux.attach_argv("Hermes")[3:])
        home.close()
        self.assertFalse(home.tmuxdir.exists())
        # Closed by its test and again by its cleanup: the second `kill-server` finds the directory
        # gone, and by name (`-L`) tmux would look in /tmp, where the host's team has its server.
        home.close()
        calls = self.calls()
        self.assertEqual(sum("kill-server" in c for c in calls), 2, calls)
        self.assertEqual([c for c in calls if not c.startswith(f"-S {sock} TMUX= ")], [])

    def test_the_server_starts_only_in_a_directory_of_this_user_alone(self) -> None:
        base = self.dir / "t"
        tmux = self.tmux({"TMUX_TMPDIR": str(base)})
        with self.assertRaisesRegex(TmuxError, "No such file or directory"):
            tmux.start_server()  # not in /tmp instead
        base.mkdir()
        directory = tmux.socket_path().parent
        directory.mkdir()
        directory.chmod(0o777)
        with self.assertRaisesRegex(TmuxError, "is not a directory of this user alone"):
            tmux.start_server()
        self.assertEqual(self.calls(), [])
        directory.rmdir()
        with self.assertRaisesRegex(TmuxError, "could not start"):  # the stand-in makes no socket
            tmux.start_server()
        self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
        self.assertEqual(len(self.calls()), 1)
        self.assertTrue(self.calls()[0].endswith("start-server"), self.calls())


if __name__ == "__main__":
    unittest.main()
