# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Managed teams (docs/managed.md): the store's registrations, the first prompt, the CLI command
lines, join enforcement, and the commands against a real tmux on a private socket."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import re
import threading
import os
import shutil
import signal
import socket
import stat
import subprocess
import tempfile
import time
import unittest
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout, suppress
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.daemon import roles
from dasteam.adapters.codex import default_codex_socket
from dasteam.adapters.launch import adapter
from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.daemon.monitor import TeamMonitor
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.managed.team import (DEFAULT_PROMPT, DEFAULT_RESET_TEMPLATE, DEFAULT_RESUME_TEMPLATE, MANAGED_ENV,
                                  MANAGED_START_ENV, MEMBER_ENV, Managed, fill_prompt, join_refusal, pid_alive, state_name)
from dasteam.managed import websocket
from dasteam.managed.bridge import FILE_MAX, Bridge, HostBridge, make_server, read_regular_file
from dasteam.managed.cli import run_managed
from dasteam.managed.tmux import SOCKET, Tmux, TmuxError, team_socket
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.platform import process
from dasteam.platform.metrics import is_container
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from http.server import ThreadingHTTPServer
from dasteam.store.db import LocalStore
from dasteam.store.client import RemoteStore
from dasteam.util import EX_USAGE, Conflict, NotFound, UnknownMethod, UsageError
from http.server import BaseHTTPRequestHandler
from native_python import native_python

# A Codex client connects to the shared server: given a model or an effort it would start one of its own,
# and its thread would not be on the control socket that watchers and recovery reach.
def remote(home: str | None = None) -> list[str]:  # of `home`, the one a fake pane runs with, else the process's
    sock = Path(home) / ".codex" / "app-server-control" / "app-server-control.sock" if home else default_codex_socket()
    return ["--remote", f"unix://{sock}"]


def cli_args(argv: str) -> list[str]:
    """A recorded Codex command line without the options that set its tool commands' environment
    (`test_codex_tool_commands_are_in_the_members_session` checks those)."""
    args = argv.splitlines()
    keep: list[str] = []
    while args:
        if args[0] == "-c" and len(args) > 1 and args[1].startswith("shell_environment_policy.set."):
            del args[:2]
        else:
            keep.append(args.pop(0))
    return keep

RESUME_PROMPT = ('Your session was restarted: re-arm your listener (background `msg wait --status "..." --free <your free slots>`) '
                 "and continue.")
# Codex arms its listener with `dasteam watch`, not `msg wait` (the team skill's table).
CODEX_RESUME_PROMPT = ("Your session was restarted: re-arm your listener (background `dasteam watch --cli codex --as "
                       'Hermes --topic alpha`; when it wakes you, run `msg check --status "..." --free <your free slots>`) and continue.')

ROOT = Path(__file__).resolve().parents[1]
HAS_TMUX = shutil.which("tmux") is not None

# A stand-in agent CLI: records its arguments and environment, then idles until it is told to exit.
# Publish each capture atomically because wait_file reads it as soon as it appears.
FAKE_CLI = """#!/bin/sh
out="$FAKE_OUT/$(basename "$0")-${DASTEAM_MANAGED##*/}"
{ printf '%s\\n' "$@"; } > "$out.argv.tmp" && mv "$out.argv.tmp" "$out.argv"
env > "$out.env.tmp" && mv "$out.env.tmp" "$out.env"
echo $$ > "$out.pid.tmp" && mv "$out.pid.tmp" "$out.pid"
echo "ready-$(basename "$0")"  # one word: tmux may redraw spaces as cursor moves
trap 'kill "$!" 2>/dev/null; echo bye; exit 0' HUP
echo ready > "$out.ready.tmp" && mv "$out.ready.tmp" "$out.ready"
while :; do sleep 60 & wait "$!"; done
"""


# What agy gets besides the asked arguments where the tests run: in a container, no permission prompts. The launch
# happens in another process, so patching the detection here would not reach it.
AGY_BOXED = ["--dangerously-skip-permissions"] if is_container() else []

class Home:
    """A temporary dasteam home with a private tmux socket directory and fake CLIs."""

    def __init__(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.home = base / "home"
        self.home.mkdir()
        self.tmuxdir = base / "t"
        self.tmuxdir.mkdir()
        self.bin = base / "bin"
        self.bin.mkdir()
        self.out = base / "out"
        self.out.mkdir()
        self.work = base / "work"
        self.work.mkdir()
        for cli in ("claude", "codex", "agy", "grok"):
            p = self.bin / cli
            p.write_text(FAKE_CLI)
            p.chmod(0o755)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("DASTEAM_", "TMUX", "CLAUDE", "CODEX"))}
        env.update(TMUX_TMPDIR=str(self.tmuxdir), HOME=str(base), XDG_CONFIG_HOME=str(base / "config"),
                   PATH=f"{self.bin}:{env.get('PATH', '/usr/bin:/bin')}", FAKE_OUT=str(self.out),
                   DASTEAM_ALLOW_UNSAFE_FS="1", PYTHONPATH=str(ROOT / "src"))
        self.env = env
        self.config = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.config)
        self.tmux = Tmux(env=env)
        self.others: list[Tmux] = []  # the servers of further teams (`second`)

    def second(self, topic: str) -> Managed:
        """The commands on a further team of the host, on a `Tmux` of its own."""
        mg = Managed(self.store, self.config, topic=topic, tmux=self.tmux.at(self.tmux.socket), host="h1", env=self.env,
                     grace_s=5.0, poll_s=0.05)
        self.others.append(mg.tmux)
        return mg

    def managed(self, host: str = "h1", env: dict[str, str] | None = None) -> Managed:
        return Managed(self.store, self.config, tmux=self.tmux, host=host, env=env or self.env, grace_s=5.0,
                       poll_s=0.05)

    def wait_file(self, path: Path, timeout: float = 15.0) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if path.exists():
                return path.read_text()
            time.sleep(0.05)
        raise AssertionError(f"{path.name} did not appear; panes: {self.tmux.panes()}")

    def close(self) -> None:
        # Ending the server only hangs its panes up: a CLI that ignores that would outlive the test.
        servers = [self.tmux, *self.others]
        running = [p.pid for t in servers for p in t.panes().values() if not p.dead and p.pid]
        for t in servers:
            t.kill_server()
        for pid in running:  # a pane's process leads its own process group
            with suppress(OSError):
                os.killpg(pid, signal.SIGKILL)
        self.store.close()
        self.tmp.cleanup()


class TestStore(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LocalStore(load_config(home=Path(self.tmp.name), allow_unsafe_fs=True))
        for t in ("alpha", "beta"):
            self.store.create_topic(t)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_a_member_keeps_its_gateway(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="t")
        self.store.add_managed_member(topic="alpha", name="Iris", cli="agy", role="developer", cwd="/w", proxy="staging")
        self.store.add_managed_member(topic="alpha", name="Grace", cli="grok", role="developer", cwd="/w")
        self.assertEqual([(m["name"], m["proxy"]) for m in self.store.list_managed_members(topic="alpha")],
                         [("Iris", "staging"), ("Grace", None)])

    def test_a_team_keeps_its_reset_template(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="t",
                                       reset_template="Back, {name}.")
        self.assertEqual(self.store.managed_team(host="h1")["reset_template"], "Back, {name}.")
        self.store.update_managed_team(host="h1", reset_template="Again, {name}.")
        self.assertEqual(self.store.rehost_managed_team(old="h1", host="h2")["reset_template"], "Again, {name}.")

    def test_several_teams_per_host_are_told_apart_by_topic(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="ta")
        with self.assertRaisesRegex(Conflict, "the tmux socket dasteam on h1 is that of managed team alpha"):
            self.store.create_managed_team(host="h1", topic="beta", socket="dasteam", bridge_token="tb")
        self.store.create_managed_team(host="h1", topic="beta", socket="dasteam-beta", bridge_token="tb")
        self.assertEqual([t["topic"] for t in self.store.list_managed_teams()], ["alpha", "beta"])
        self.assertEqual(self.store.managed_team(host="h1")["topic"], "alpha")
        with self.assertRaisesRegex(Conflict, r"h1 has several managed teams \(alpha, beta\)"):
            self.store.update_managed_team(host="h1", bridge_url="http://127.0.0.1:1")
        with self.assertRaisesRegex(Conflict, "several managed teams"):
            self.store.delete_managed_team(host="h1")
        with self.assertRaisesRegex(Conflict, "is that of managed team alpha"):
            self.store.update_managed_team(host="h1", topic="beta", socket="dasteam")
        self.store.update_managed_team(host="h1", topic="beta", bridge_url="http://127.0.0.1:1")
        self.assertIsNone(self.store.managed_team(topic="alpha")["bridge_url"])
        for topic, name in (("alpha", "Hermes"), ("beta", "Odin")):
            self.store.add_managed_member(topic=topic, name=name, cli="claude", role="developer", cwd="/w")
        self.assertEqual(self.store.delete_managed_team(host="h1", topic="beta")["members_removed"], 1)
        self.assertEqual([t["topic"] for t in self.store.list_managed_teams()], ["alpha"])
        self.assertEqual([m["name"] for m in self.store.list_managed_members(topic="alpha")], ["Hermes"])

    def test_one_host_per_topic(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="t")
        with self.assertRaisesRegex(Conflict, "alpha is already managed on h1"):
            self.store.create_managed_team(host="h2", topic="Alpha", socket="dasteam", bridge_token="t")
        with self.assertRaisesRegex(NotFound, "no topic 'gamma'"):
            self.store.create_managed_team(host="h2", topic="gamma", socket="dasteam", bridge_token="t")
        self.assertEqual(self.store.managed_team(topic="ALPHA")["host"], "h1")
        self.assertIsNone(self.store.managed_team(host="h2"))

    def test_members_unique_without_case_and_root_only(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="t")
        m = self.store.add_managed_member(topic="alpha", name="Hermes", cli="claude", role="developer", cwd="/w",
                                          args=["--x", "1"])
        self.assertEqual((m["name"], m["args"]), ("Hermes", ["--x", "1"]))
        with self.assertRaisesRegex(Conflict, "Hermes is already a member"):
            self.store.add_managed_member(topic="alpha", name="hermes", cli="codex", role="developer", cwd="/w")
        with self.assertRaisesRegex(UsageError, "sub-agent"):
            self.store.add_managed_member(topic="alpha", name="Hermes.impl", cli="claude", role="developer", cwd="/w")
        with self.assertRaisesRegex(NotFound, "beta is not a managed team"):
            self.store.add_managed_member(topic="beta", name="Ares", cli="claude", role="developer", cwd="/w")
        self.assertEqual(self.store.managed_member(topic="alpha", name="HERMES")["name"], "Hermes")
        self.store.add_managed_member(topic="alpha", name="Ares", cli="codex", role="manager", cwd="/w")
        self.assertEqual([x["name"] for x in self.store.list_managed_members(topic="alpha")], ["Hermes", "Ares"])
        res = self.store.delete_managed_team(host="h1")
        self.assertEqual(res["members_removed"], 2)
        self.assertEqual(self.store.list_managed_members(topic="alpha"), [])


    def test_rehost_moves_the_team_and_keeps_its_members(self) -> None:
        self.store.create_managed_team(host="allegro", topic="alpha", socket="dasteam", bridge_token="t")
        self.store.update_managed_team(host="allegro", bridge_url="http://127.0.0.1:1")
        self.store.add_managed_member(topic="alpha", name="Hermes", cli="claude", role="developer", cwd="/w")
        self.store.create_managed_team(host="h2", topic="beta", socket="dasteam", bridge_token="t")
        with self.assertRaisesRegex(Conflict, "the tmux socket dasteam on h2 is that of managed team beta"):
            self.store.rehost_managed_team(old="allegro", host="h2")
        with self.assertRaisesRegex(NotFound, "nowhere has no managed team"):
            self.store.rehost_managed_team(old="nowhere", host="h3")
        team = self.store.rehost_managed_team(old="allegro", host="dev2")
        self.assertEqual((team["topic"], team["host"], team["bridge_url"]), ("alpha", "dev2", None))
        self.assertIsNone(self.store.managed_team(host="allegro"))
        self.assertEqual([m["name"] for m in self.store.list_managed_members(topic="alpha")], ["Hermes"])


class TestDuplicateHostCreate(unittest.TestCase):
    """#6530: `Managed.create()` refuses a `$DASTEAM_HOST_NAME` already held by another live
    container/host's bridge or managed team state, while allowing multiple teams on the same host."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.config = load_config(home=Path(self.tmp.name), allow_unsafe_fs=True)
        self.store = LocalStore(self.config)
        for t in ("alpha", "beta"):
            self.store.create_topic(t)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def _managed(self, host_name_env: str = "dev2") -> Managed:
        fake_tmux = mock.Mock(socket="dasteam")
        fake_tmux.start_server.return_value = True
        fake_tmux.running.return_value = False
        fake_tmux.panes.return_value = {}
        return Managed(self.store, self.config, tmux=fake_tmux, env={"DASTEAM_HOST_NAME": host_name_env})

    def test_refuses_when_other_container_holds_bridge(self) -> None:
        self.store.report_service(
            name="bridge:dev2",
            data={
                "host": "dev2",
                "url": "http://100.64.0.10:8767",
                "os_host": "container-a",
                "managed_host": "dev2",
                "home": "/var/lib/dasteam-a",
            },
            fresh_s=60.0,
        )
        mg = self._managed("dev2")
        with mock.patch("dasteam.managed.team.host_name", return_value="container-b"):
            with self.assertRaisesRegex(
                Conflict,
                "host dev2 is already held by live bridge container-a.*or wait until the old bridge is offline",
            ):
                mg.create("beta")
        self.assertIsNone(self.store.managed_team(topic="beta"))

    def test_refuses_when_other_home_holds_bridge(self) -> None:
        other_home = str((Path(self.tmp.name) / "other-home").resolve())
        self.store.report_service(
            name="bridge:dev2",
            data={
                "host": "dev2",
                "url": "http://127.0.0.1:8767",
                "os_host": "same-box",
                "managed_host": "dev2",
                "home": other_home,
            },
            fresh_s=60.0,
        )
        mg = self._managed("dev2")
        with mock.patch("dasteam.managed.team.host_name", return_value="same-box"):
            with self.assertRaisesRegex(
                Conflict,
                "host dev2 is already held by live bridge same-box.*or wait until the old bridge is offline",
            ):
                mg.create("beta")
        self.assertIsNone(self.store.managed_team(topic="beta"))

    def test_refuses_when_other_container_publishes_team_state(self) -> None:
        self.store.report_service(
            name="managed:dev2:alpha:state",
            data={
                "host": "dev2",
                "os_host": "container-a",
                "home": "/var/lib/dasteam-a",
                "t": 1.0,
                "server": True,
                "sessions": {},
            },
            fresh_s=60.0,
        )
        mg = self._managed("dev2")
        with mock.patch("dasteam.managed.team.host_name", return_value="container-b"):
            with self.assertRaisesRegex(
                Conflict,
                "host dev2 is already used by live managed team state from container-a.*or wait until the old bridge is offline",
            ):
                mg.create("beta")
        self.assertIsNone(self.store.managed_team(topic="beta"))

    def test_allows_same_host_multiple_teams(self) -> None:
        here_home = str(self.config.home.resolve())
        self.store.report_service(
            name="bridge:dev2",
            data={
                "host": "dev2",
                "url": "http://100.64.0.10:8767",
                "os_host": "container-a",
                "managed_host": "dev2",
                "home": here_home,
            },
            fresh_s=60.0,
        )
        self.store.report_service(
            name="managed:dev2:alpha:state",
            data={
                "host": "dev2",
                "os_host": "container-a",
                "home": here_home,
                "t": 1.0,
                "server": True,
                "sessions": {},
            },
            fresh_s=60.0,
        )
        mg = self._managed("dev2")
        with mock.patch("dasteam.managed.team.host_name", return_value="container-a"):
            team_a = mg.create("alpha")
            team_b = mg.create("beta")
        self.assertEqual(team_a["host"], "dev2")
        self.assertEqual(team_b["host"], "dev2")

    def test_ignores_prefix_offline_and_expired_services(self) -> None:
        self.store.report_service(
            name="bridge:dev2-other",
            data={"host": "dev2-other", "url": "http://100.64.0.11:8767", "os_host": "other-box", "home": "/other"},
            fresh_s=60.0,
        )
        self.store.report_service(
            name="bridge:dev2",
            data={"host": "dev2", "offline": True, "os_host": "offline-box", "home": "/offline"},
            fresh_s=60.0,
        )
        self.store.report_service(
            name="managed:dev2:alpha:state",
            data={"host": "dev2", "os_host": "expired-box", "home": "/expired", "t": 1.0, "server": True, "sessions": {}},
            fresh_s=-1.0,
        )
        mg = self._managed("dev2")
        with mock.patch("dasteam.managed.team.host_name", return_value="container-b"):
            team = mg.create("alpha")
        self.assertEqual(team["host"], "dev2")

    def test_local_state_includes_host_identity(self) -> None:
        mg = self._managed("dev2")
        with mock.patch("dasteam.managed.team.host_name", return_value="container-a"):
            state = mg.local_state()
        self.assertEqual(state["os_host"], "container-a")
        self.assertEqual(state["home"], str(self.config.home.resolve()))


class TestCliArgs(unittest.TestCase):
    def test_add_takes_the_cli_arguments_after_the_first_double_dash(self) -> None:
        from dasteam.managed.cli import split_cli_args
        add = ["managed", "add", "H", "--cli", "claude"]
        self.assertEqual(split_cli_args([*add, "--", "--x", "-y", "--", "z"]), (add, ["--x", "-y", "--", "z"]))
        self.assertEqual(split_cli_args(["--home", "managed", "--json", *add, "--"]), (["--home", "managed", "--json", *add], []))
        self.assertEqual(split_cli_args(add), (add, None))
        other = ["mirror", "--env", "PATH", "--", "managed", "add"]
        self.assertEqual(split_cli_args(other), (other, None))
        self.assertEqual(split_cli_args(["--url", "u", "managed", "list", "--"]), (["--url", "u", "managed", "list", "--"], None))


class TestPromptAndLaunch(unittest.TestCase):
    def test_template_fills_only_its_placeholders(self) -> None:
        values = {"name": "Hermes", "role": "developer", "team": "alpha", "host": "h1", "cwd": "/w", "level": "L6",
                  "free": "L5=1"}
        self.assertEqual(fill_prompt("{name}@{host} in {team} {cwd} as {role} at {level}, {free}; {other} {\"a\": 1}", values),
                         "Hermes@h1 in alpha /w as developer at L6, L5=1; {other} {\"a\": 1}")
        self.assertIn("msg join --as Hermes --topic alpha --role developer", fill_prompt(DEFAULT_PROMPT, values))

    def test_each_cli_arms_its_listener_as_the_team_skill_gives_it(self) -> None:
        # A resume prompt names the listener of the member's CLI: Codex has `dasteam watch`, not `msg wait`;
        # the member declares the free slots it last recorded, an architect none.
        def listener(cli: str, *, manager: bool = False, architect: bool = False, free: str | None = "L6=1,L5=2") -> str:
            return adapter(cli).listener_for("Cedar", "perf", manager=manager, architect=architect, free=free)
        self.assertEqual(listener("claude"), 'background `msg wait --status "..." --free L6=1,L5=2`')
        self.assertEqual(listener("claude", manager=True, free="0"), 'background `msg wait --status "..." --free 0 --manager`')
        self.assertEqual(listener("claude", architect=True), 'background `msg wait --status "..."`')
        self.assertEqual(listener("claude", free=None), 'background `msg wait --status "..." --free <your free slots>`')
        self.assertEqual(listener("agy"), listener("claude"))
        self.assertEqual(listener("codex", manager=True),
                         'background `dasteam watch --cli codex --as Cedar --topic perf --manager`; '
                         'when it wakes you, run `msg check --status "..." --free L6=1,L5=2`')
        self.assertEqual(listener("codex", architect=True),
                         'background `dasteam watch --cli codex --as Cedar --topic perf`; '
                         'when it wakes you, run `msg check --status "..."`')
        self.assertEqual(listener("grok"), '`msg wait --status "..." --free L6=1,L5=2` as a Shell background task with '
                                           '`block_until_ms` 0')
        self.assertEqual(fill_prompt(DEFAULT_RESUME_TEMPLATE, {"listener": "L"}),
                         "Your session was restarted: re-arm your listener (L) and continue.")

    def test_agy_skips_permissions_only_in_a_container(self) -> None:
        agy, flag = adapter("agy"), "--dangerously-skip-permissions"
        with mock.patch("dasteam.adapters.launch.is_container", return_value=True):
            self.assertEqual(agy.launch_argv("hi", None), ["agy", flag, "--prompt-interactive", "hi"])
            self.assertEqual(agy.launch_argv("hi", None, args=[flag]).count(flag), 1)
        with mock.patch("dasteam.adapters.launch.is_container", return_value=False):
            self.assertNotIn(flag, agy.launch_argv("hi", None))

    @mock.patch("dasteam.adapters.launch.is_container", new=lambda: False)
    def test_launch_argv(self) -> None:
        claude, codex = adapter("claude"), adapter("codex")
        self.assertEqual(claude.launch_argv("hi", None, model="opus", args=["--x"]), ["claude", "--model", "opus", "--x", "hi"])
        self.assertEqual(claude.launch_argv("hi", "S1", model="opus"), ["claude", "--resume", "S1", "--model", "opus", "hi"])
        self.assertEqual(codex.launch_argv("hi", None), ["codex", *remote(), "--no-alt-screen", "hi"])
        self.assertEqual(codex.launch_argv("hi", "T1", model="m"),
                         ["codex", "resume", *remote(), "--model", "m", "--no-alt-screen", "T1", "hi"])
        # Explicitly passing a default arg does not duplicate it.
        self.assertEqual(codex.launch_argv("hi", "T1", model="m", args=["--no-alt-screen"]),
                         ["codex", "resume", *remote(), "--model", "m", "--no-alt-screen", "T1", "hi"])
        self.assertEqual(codex.resume_id({"session_id": "S", "thread_id": "T"}), "T")
        self.assertEqual(claude.resume_id({"session_id": "S", "thread_id": None}), "S")
        self.assertIsNone(claude.resume_id({"session_id": "local-123"}))
        agy, grok = adapter("agy"), adapter("grok")
        self.assertEqual(agy.launch_argv("hi", None, model="m"), ["agy", "--model", "m", "--prompt-interactive", "hi"])
        self.assertEqual(agy.launch_argv("hi", "C1", model="m", args=["--x"]),
                         ["agy", "--conversation", "C1", "--model", "m", "--x", "--prompt-interactive", "hi"])
        self.assertEqual(grok.launch_argv("hi", None, model="m"), ["grok", "--model", "m", "hi"])
        self.assertEqual(grok.launch_argv("hi", "G1", model="m"), ["grok", "--resume", "G1", "--model", "m", "hi"])
        self.assertEqual(agy.resume_id({"session_id": "C1", "thread_id": None}), "C1")
        # The gateway is the launcher's first argument, before a resume prefix.
        self.assertEqual(claude.launch_argv("hi", "S1", proxy="prod"), ["claude", "--proxy=prod", "--resume", "S1", "hi"])
        self.assertEqual(codex.launch_argv("hi", "T1", proxy="staging"),
                         ["codex", "--proxy=staging", "resume", "--no-alt-screen", "T1", "hi"])  # a gateway session runs without the shared server
        self.assertNotIn("--remote", codex.launch_argv("hi", None, proxy="prod"))
        # Codex sets its tool commands' environment by options (they run in the shared server);
        # a CLI that runs them below itself passes them on by inheritance.
        self.assertEqual(codex.launch_argv("hi", "T1", tool_env={"A": 'x"y'}),
                         ["codex", "resume", *remote(), "-c", 'shell_environment_policy.set.A="x\\"y"',
                          "--no-alt-screen", "T1", "hi"])
        self.assertEqual(claude.launch_argv("hi", None, tool_env={"A": "x"}), ["claude", "hi"])
        self.assertEqual(agy.launch_argv("hi", None, proxy="prod"), ["agy", "--proxy=prod", "--prompt-interactive", "hi"])
        with self.assertRaisesRegex(ValueError, "grok is not launched through the LLM gateway launcher"):
            grok.launch_argv("hi", None, proxy="prod")
        with self.assertRaisesRegex(ValueError, "unknown gateway 'dev'"):
            claude.launch_argv("hi", None, proxy="dev")
        with self.assertRaisesRegex(ValueError, "no managed-team adapter"):
            adapter("script")


class TestUnreapedPane(unittest.TestCase):
    def test_a_dead_pane_without_status_or_signal_makes_the_server_reap(self) -> None:
        # session, dead, status, pane pid, activity, attached, signal, server pid, a shell's host
        rows = [("lost", "1", "", "11", "1", "0", "", "901", ""), ("exited", "1", "0", "12", "1", "0", "", "902", ""),
                ("killed", "1", "", "13", "1", "0", "15", "903", ""), ("live", "0", "", "14", "1", "0", "", "904", "")]
        listed = subprocess.CompletedProcess([], 0, "".join("|".join(r) + "\n" for r in rows), "")
        tmux = Tmux(env={})
        with mock.patch.object(Tmux, "socket_path", return_value=Path(__file__)), \
                mock.patch.object(Tmux, "run", return_value=listed), mock.patch.object(os, "kill") as kill:
            panes = tmux.panes()
        kill.assert_called_once_with(901, signal.SIGCHLD)
        self.assertEqual({n: (p.dead, p.status) for n, p in panes.items()},
                         {"lost": (True, None), "exited": (True, 0), "killed": (True, None), "live": (False, None)})


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestManagedTmux(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.h.store.create_topic("alpha")
        self.mg = self.h.managed()

    def add(self, name: str, cli: str = "claude", **kw: Any) -> dict[str, Any]:
        return self.mg.add(name, cli=cli, role=kw.pop("role", "developer"), cwd=str(self.h.work), **kw)

    def test_host_is_its_name_else_the_machine(self) -> None:
        mg = Managed(self.h.store, self.h.config, tmux=self.h.tmux, env={**self.h.env, "DASTEAM_HOST_NAME": "dev2"})
        self.assertEqual(mg.host, "dev2")
        self.assertEqual(Managed(self.h.store, self.h.config, tmux=self.h.tmux, env=self.h.env).host,
                         socket.gethostname())
        self.h.config.machine.name = "allegro"  # shared by every container: not the host
        self.assertEqual(mg.create("alpha")["host"], "dev2")
        self.assertEqual(mg.list()[0]["host"], "dev2")
        # a second container configured with the same name is the same host: the team is there already
        twin = Managed(self.h.store, self.h.config, tmux=self.h.tmux, env={**self.h.env, "DASTEAM_HOST_NAME": "dev2"})
        with self.assertRaisesRegex(Conflict, "alpha is already managed on dev2"):
            twin.create("alpha")

    def test_rehost_runs_where_the_server_runs(self) -> None:
        self.mg.create("alpha")  # keyed h1, as an older dasteam keyed it by [queue] local_name
        here = Managed(self.h.store, self.h.config, tmux=self.h.tmux, env={**self.h.env, "DASTEAM_HOST_NAME": "dev2"})
        with self.assertRaisesRegex(UsageError, "nowhere has no managed team"):
            here.rehost("nowhere")
        self.h.tmux.kill_server()
        with self.assertRaisesRegex(UsageError, "does not run here"):
            here.rehost("h1")
        self.h.tmux.start_server()
        # A shell that still holds the old name: its host key is the one to move from.
        stale = Managed(self.h.store, self.h.config, tmux=self.h.tmux, env={**self.h.env, "DASTEAM_HOST_NAME": "h1"})
        before = self.h.store.managed_team(topic="alpha")
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            with mock.patch("dasteam.managed.cli.Managed", return_value=stale):
                self.assertEqual(run_managed(mock.Mock(managed_cmd="rehost", old="h1", team=None, json=False),
                                             self.h.store, self.h.config), EX_USAGE)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("h1 is this shell's host key already (from DASTEAM_HOST_NAME)", err.getvalue())
        self.assertEqual(self.h.store.managed_team(topic="alpha"), before)
        out = io.StringIO()
        with redirect_stdout(out):
            with mock.patch("dasteam.managed.cli.Managed", return_value=here):
                self.assertEqual(run_managed(mock.Mock(managed_cmd="rehost", old="h1", team=None, json=False),
                                             self.h.store, self.h.config), 0)
        self.assertIn("alpha is managed on dev2 (was h1)", out.getvalue())
        self.assertEqual(self.h.store.managed_team(topic="alpha")["host"], "dev2")

    def test_codex_tool_commands_are_in_the_members_session(self) -> None:
        """Codex runs a thread's tool commands in the host's shared server, whose environment is not
        the client's: the member's session reaches them only through the thread's
        `shell_environment_policy.set`, so its first `msg join` passes `join_refusal`."""
        # Hold the writer after the shell has opened its output file. A slow
        # environment capture must stay invisible to wait_file until complete.
        slow_env = """env() {
    : > "$out.env-writing"
    while [ ! -f "$out.env-release" ]; do sleep 0.05; done
    command env
}
"""
        (self.h.bin / "codex").write_text(FAKE_CLI.replace("#!/bin/sh\n", "#!/bin/sh\n" + slow_env, 1))
        self.mg.create("alpha")
        self.add("Ares", cli="codex")
        argv = self.h.wait_file(self.h.out / "codex-Ares.argv").splitlines()
        env_path = self.h.out / "codex-Ares.env"
        try:
            self.h.wait_file(env_path.with_suffix(".env-writing"))
            self.assertFalse(env_path.exists(), "fake Codex published its environment before writing it")
        finally:
            env_path.with_suffix(".env-release").touch()
        client = dict(line.split("=", 1) for line in self.h.wait_file(env_path).splitlines()
                      if "=" in line)
        prefix = "shell_environment_policy.set."
        tool = {}  # what Codex sets in a tool command over the server's environment, here none of the member's
        for flag, value in zip(argv, argv[1:]):
            if flag == "-c" and value.startswith(prefix):
                name, toml = value[len(prefix):].split("=", 1)
                tool[name] = json.loads(toml)
        self.assertEqual(tool, {"DASTEAM_URL": "",  # none in the client: empty, which is unset
                                **{k: client[k] for k in MEMBER_ENV if k in client and k != MANAGED_START_ENV}})
        self.assertEqual(tool[MANAGED_ENV], "alpha/Ares")
        self.assertEqual(tool["TMUX"], client["TMUX"])
        self.assertIsNone(join_refusal(self.h.store, "Ares", ["alpha"], tool))
        self.assertIsNotNone(join_refusal(self.h.store, "Ares", ["alpha"], {}))  # the server's own environment

    def test_create_add_list_attach_remove_destroy(self) -> None:
        team = self.mg.create("alpha", "You are {name} ({role}) of {team} on {host} in {cwd}.")
        self.assertTrue(team["server_started"])
        self.assertTrue(self.h.tmux.running())
        self.assertEqual(self.h.tmux.run("show", "-wgv", "remain-on-exit").stdout.strip(), "on")
        with self.assertRaisesRegex(Conflict, "alpha is already managed on h1"):
            self.mg.create("alpha")
        self.add("Hermes", model="opus", args=["--flag"])
        self.add("Ares", cli="codex", prompt="Only for Ares")
        argv = self.h.wait_file(self.h.out / "claude-Hermes.argv").splitlines()
        self.assertEqual(argv, ["--model", "opus", "--flag", f"You are Hermes (developer) of alpha on h1 in {self.h.work}."])
        self.assertEqual(cli_args(self.h.wait_file(self.h.out / "codex-Ares.argv")),
                         [*remote(self.h.env["HOME"]), "--no-alt-screen", "Only for Ares"])
        env = dict(line.split("=", 1) for line in self.h.wait_file(self.h.out / "claude-Hermes.env").splitlines() if "=" in line)
        self.assertEqual(env[MANAGED_ENV], "alpha/Hermes")
        self.assertEqual(env[MANAGED_START_ENV],
                         self.h.store.managed_member(topic="alpha", name="Hermes")["start_token"])
        self.assertEqual(env["DASTEAM_HOME"], str(self.h.home))
        self.assertTrue(env["TMUX"].startswith(str(self.h.tmux.socket_path())))
        # The member's CLI may join its team from its session, and from nowhere else.
        self.assertIsNone(join_refusal(self.h.store, "hermes", ["alpha"], env))
        self.assertRegex(join_refusal(self.h.store, "Hermes", ["alpha"], {}) or "",
                         "alpha is a managed team: its member Hermes joins from its own session")
        self.assertIsNotNone(join_refusal(self.h.store, "Ares", ["alpha"], env))  # Hermes's session
        self.assertIsNone(join_refusal(self.h.store, "Hermes", ["other"], {}))
        with self.assertRaisesRegex(UsageError, "already a member|already has a session"):
            self.add("hermes")
        with self.assertRaisesRegex(UsageError, "no such directory"):
            self.mg.add("Zeus", cli="claude", role="developer", cwd=str(self.h.work / "missing"))
        with self.assertRaisesRegex(UsageError, "sub-agent"):
            self.add("Hermes.impl")
        with self.assertRaisesRegex(UsageError, "--proxy: grok is not launched through the LLM gateway launcher"):
            self.add("Iris", cli="grok", proxy="prod")
        with self.assertRaisesRegex(UsageError, "--proxy: unknown gateway 'dev'"):
            self.add("Iris", cli="agy", proxy="dev")
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Iris"))
        self.assertEqual(self.add("Iris", cli="agy", proxy="staging", prompt="P")["proxy"], "staging")
        self.assertEqual(self.h.wait_file(self.h.out / "agy-Iris.argv").splitlines(),
                         ["--proxy=staging", *AGY_BOXED, "--prompt-interactive", "P"])
        self.add("Grace", cli="grok", model="g", prompt="P")
        self.assertEqual(self.h.wait_file(self.h.out / "grok-Grace.argv").splitlines(), ["--model", "g", "P"])
        self.mg.remove("Iris")
        self.mg.remove("Grace")

        teams = self.mg.list()
        self.assertEqual([(m["name"], m["session"]["running"]) for m in teams[0]["members"]],
                         [("Hermes", True), ("Ares", True)])
        argv, env = self.mg.attach_argv("HERMES")
        self.assertEqual(argv[-2:], ["-t", "=Hermes"])
        self.assertNotIn("TMUX", env)

        # A member who has not retired stays, unless forced.
        self.h.store.join_session(session_id="S-ares", agent="Ares", topics=["alpha"], cli="codex", host="h1")
        with self.assertRaisesRegex(UsageError, "Ares has not retired"):
            self.mg.remove("ares")
        self.mg.remove("ares", force=True)
        self.assertNotIn("Ares", self.h.tmux.panes())
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Ares"))

        with self.assertRaisesRegex(UsageError, "1 session\\(s\\) still run: Hermes"):
            self.mg.destroy()
        res = self.mg.destroy(force=True)
        self.assertEqual(res["ended"], ["Hermes"])
        self.assertFalse(self.h.tmux.running())
        self.assertIsNone(self.h.store.managed_team(host="h1"))

    def test_cli_commands(self) -> None:
        def run(*argv: str) -> tuple[int, str]:
            out = io.StringIO()
            with mock.patch.dict(os.environ, self.h.env, clear=True), redirect_stdout(out), redirect_stderr(out), \
                    mock.patch("dasteam.managed.cli.Managed", lambda store, config: Managed(
                        store, config, tmux=self.h.tmux, host="h1", env=self.h.env)):
                rc = run_cli(["--home", str(self.h.home), *argv])
            return rc, out.getvalue()

        rc, out = run("managed", "create", "--team", "alpha")
        self.assertEqual(rc, 0, out)
        self.assertIn("alpha is managed on h1", out)
        rc, out = run("managed", "add", "Hermes", "--cli", "claude", "--role", "developer", "--cwd", str(self.h.work),
                      "--", "--dangerous", "-x")
        self.assertEqual(rc, 0, out)
        argv = self.h.wait_file(self.h.out / "claude-Hermes.argv").splitlines()
        self.assertEqual(argv[:2], ["--dangerous", "-x"])
        self.assertIn("Join alpha as Hermes", argv[2])
        rc, out = run("--json", "managed", "list")
        self.assertEqual(json.loads(out)[0]["members"][0]["name"], "Hermes")
        rc, out = run("managed", "list")
        self.assertIn("Hermes (claude, developer): running", out)
        # The reset template is shown and set like the resume template; `reset` restarts with it.
        rc, out = run("managed", "template", "show", "--reset")
        self.assertEqual(out.strip(), DEFAULT_RESET_TEMPLATE)
        (self.h.work / "reset.txt").write_text("Reset {name} ({level}).")
        rc, out = run("managed", "template", "set", "--reset", str(self.h.work / "reset.txt"))
        self.assertEqual(rc, 0, out)
        rc, out = run("managed", "template", "show", "--reset")
        self.assertEqual(out.strip(), "Reset {name} ({level}).")
        with self.assertRaises(SystemExit) as cm:  # one template at a time
            run("managed", "template", "show", "--reset", "--resume")
        self.assertEqual(cm.exception.code, EX_USAGE)
        (self.h.out / "claude-Hermes.argv").unlink()
        rc, out = run("managed", "reset", "Hermes")
        self.assertEqual(rc, 0, out)
        self.assertIn("Hermes: started (reset", out)
        self.assertEqual(self.h.wait_file(self.h.out / "claude-Hermes.argv").splitlines(),
                         ["--dangerous", "-x", "Reset Hermes (not recorded)."])
        rc, out = run("managed", "destroy")
        self.assertEqual(rc, 64)
        self.assertIn("still run: Hermes", out)


class TestTeamSocket(unittest.TestCase):
    def test_a_socket_per_team_within_a_unix_sockets_length(self) -> None:
        self.assertEqual(team_socket("Alpha"), "dasteam-alpha")
        long = ["x" * 119 + end for end in "ab"]
        names = [team_socket(t) for t in long]
        self.assertEqual([len(n) for n in names], [len("dasteam-") + 32] * 2)
        self.assertNotEqual(*names)
        self.assertNotIn(SOCKET, [team_socket(t) for t in ("dasteam", "a", *long)])


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestTwoTeams(unittest.TestCase):
    """Two managed teams on one host: a tmux server each, and neither can end the other's."""

    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        for topic in ("alpha", "beta"):
            self.h.store.create_topic(topic)
        self.a, self.b = self.h.managed(), self.h.second("beta")
        self.a.topic = "alpha"

    def both(self) -> None:
        self.a.create("alpha")
        self.b.create("beta")
        self.a.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work))
        self.b.add("Odin", cli="claude", role="developer", cwd=str(self.h.work))
        for name in ("Hermes", "Odin"):
            self.h.wait_file(self.h.out / f"claude-{name}.ready")

    def cli(self, *argv: str, env: dict[str, str] | None = None) -> tuple[int, str]:
        out = io.StringIO()
        environ = {**self.h.env, "DASTEAM_HOST_NAME": "h1", **(env or {})}
        with mock.patch.dict(os.environ, environ, clear=True), redirect_stdout(out), redirect_stderr(out):
            rc = run_cli(["--home", str(self.h.home), "managed", *argv])
        return rc, out.getvalue()

    def test_destroying_one_team_leaves_the_other_running(self) -> None:
        self.both()
        self.assertNotEqual(self.a.tmux.socket_path(), self.b.tmux.socket_path())
        self.assertEqual((sorted(self.a.tmux.panes()), sorted(self.b.tmux.panes())), (["Hermes"], ["Odin"]))
        pid = self.b.tmux.panes()["Odin"].pid
        self.assertEqual(self.a.destroy(force=True)["ended"], ["Hermes"])
        self.assertFalse(self.a.tmux.running())
        self.assertEqual((self.b.tmux.panes()["Odin"].dead, self.b.tmux.panes()["Odin"].pid), (False, pid))
        self.assertEqual([t["topic"] for t in self.h.store.list_managed_teams()], ["beta"])

    def test_a_name_is_in_one_team_of_a_host(self) -> None:
        self.both()
        self.h.store.join_session(session_id="S", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname(), cli_pid=self.a.tmux.panes()["Hermes"].pid)
        with self.assertRaisesRegex(UsageError, "hermes is a member of managed team alpha on h1"):
            self.b.add("hermes", cli="claude", role="developer", cwd=str(self.h.work), wait_s=0)
        self.assertFalse(self.a.tmux.panes()["Hermes"].dead)

    def test_move_running_member_between_managed_teams(self) -> None:
        self.both()
        pid = self.a.tmux.panes()["Hermes"].pid
        self.h.store.join_session(session_id="S-MOVE", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname(), cli_pid=pid)
        self.h.store.register_listener(listener_id="L-MOVE", agent="Hermes", topics=["alpha"], session_id="S-MOVE",
                                       pid=os.getpid())
        self.h.store.end_turn(session_id="S-MOVE")
        argv_file = self.h.out / "claude-Hermes.argv"
        argv_file.unlink()
        said: list[str] = []
        m = self.b.add("Hermes", cli="claude", role="architect", cwd=str(self.h.work),
                       move=True, wait_s=5.0, say=said.append)
        self.assertTrue(m["moved"])
        self.assertEqual(m.get("from_team"), "alpha")
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertNotIn("Hermes", self.a.tmux.panes())
        self.assertIsNotNone(self.h.store.managed_member(topic="beta", name="Hermes"))
        self.assertIn("Hermes", self.b.tmux.panes())
        self.assertFalse(pid_alive(pid))
        argv = self.h.wait_file(argv_file).splitlines()
        self.assertEqual(argv[:2], ["--resume", "S-MOVE"])
        self.assertIn("msg join --as Hermes --topic beta --role architect", argv[2])
        self.assertIn("removed from managed team alpha", " ".join(said))

    def test_move_timeout_leaves_source_team_intact(self) -> None:
        self.both()
        pid = self.a.tmux.panes()["Hermes"].pid
        self.h.store.join_session(session_id="S-BUSY", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname(), cli_pid=pid)
        self.h.store.touch_turn(session_id="S-BUSY", cli_pid=pid)
        with self.assertRaisesRegex(UsageError, "did not come between turns"):
            self.b.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work), move=True, wait_s=0.3)
        self.assertTrue(pid_alive(pid))
        self.assertIsNotNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertIn("Hermes", self.a.tmux.panes())
        self.assertIsNone(self.h.store.managed_member(topic="beta", name="Hermes"))
        self.assertNotIn("Hermes", self.b.tmux.panes())

    def test_move_retired_member_without_temp_topic_resumes_conversation(self) -> None:
        self.a.create("alpha")
        self.b.create("beta")
        self.h.store.join_session(session_id="CONV-RET", agent="Artemis", topics=["alpha"], cli="claude",
                                  host=socket.gethostname())
        self.h.store.leave_session(session_id="CONV-RET", done_status="retired")
        self.assertIsNone(self.h.store.get_session(agent="Artemis"))
        # msg join still refuses entering a managed team outside its managed session.
        self.assertIn("beta is a managed team", join_refusal(self.h.store, "Artemis", ["beta"], {}) or "")
        rc, out = self.cli("add", "Artemis", "--team", "beta", "--cli", "claude", "--role", "architect",
                           "--cwd", str(self.h.work), "--move")
        self.assertEqual(rc, 0, out)
        self.assertIn("moved Artemis (claude)", out)
        argv = self.h.wait_file(self.h.out / "claude-Artemis.argv").splitlines()
        self.assertEqual(argv[:2], ["--resume", "CONV-RET"])
        self.assertIn("msg join --as Artemis --topic beta --role architect", argv[2])

    def test_move_retired_member_from_another_managed_team(self) -> None:
        self.both()
        self.a.stop("Hermes")
        self.h.store.join_session(session_id="CONV-1", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname())
        self.h.store.leave_session(session_id="CONV-1", done_status="retired")
        argv_file = self.h.out / "claude-Hermes.argv"
        argv_file.unlink()
        m = self.b.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work), move=True)
        self.assertTrue(m["moved"])
        self.assertEqual(m.get("from_team"), "alpha")
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertNotIn("Hermes", self.a.tmux.panes())
        argv = self.h.wait_file(argv_file).splitlines()
        self.assertEqual(argv[:2], ["--resume", "CONV-1"])
        self.assertIn("msg join --as Hermes --topic beta --role developer", argv[2])

    def test_move_refusals(self) -> None:
        self.both()
        with self.assertRaisesRegex(UsageError, "--move requires a member name"):
            self.b.add(None, cli="claude", role="developer", cwd=str(self.h.work), move=True)
        with self.assertRaisesRegex(UsageError, "Ghost has no claude conversation to move"):
            self.b.add("Ghost", cli="claude", role="developer", cwd=str(self.h.work), move=True)
        self.h.store.join_session(session_id="CONV-OTHER", agent="Far", topics=["alpha"], cli="claude",
                                  host="elsewhere")
        self.h.store.leave_session(session_id="CONV-OTHER", done_status="retired")
        with self.assertRaisesRegex(UsageError, "is on elsewhere: a conversation does not move between hosts"):
            self.b.add("Far", cli="claude", role="developer", cwd=str(self.h.work), move=True)
        # Member with a live pane in alpha but no active msg session cannot be moved blindly.
        self.h.store.join_session(session_id="CONV-LIVE", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname())
        self.h.store.leave_session(session_id="CONV-LIVE", done_status="retired")
        with self.assertRaisesRegex(UsageError, "is still running in alpha without an active session"):
            self.b.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work), move=True)
        self.assertIsNotNone(self.h.store.managed_member(topic="alpha", name="Hermes"))

    def test_every_command_finds_its_team_by_the_one_rule(self) -> None:
        self.both()
        rc, out = self.cli("list")
        self.assertEqual(rc, 0, out)
        self.assertEqual(out.count("): running"), 2, out)  # each read from its own server
        # Several and none named: one line that lists them, and nothing is done, whatever the command.
        prompt = self.h.work / "p.txt"
        prompt.write_text("Hi {name}")
        template = ("template", "set", str(prompt))
        for argv in (("add", "Zeus", "--cli", "claude", "--role", "developer", "--cwd", str(self.h.work)),
                     ("start", "Odin"), ("stop", "Odin"), ("restart", "Odin"), ("reset", "Odin"), ("attach", "Odin"),
                     ("remove", "Odin", "--force"), ("restore",), ("destroy", "--force"), ("template", "show"), template,
                     ("rehost", "--from", "h1")):
            with self.subTest(argv=argv):
                self.assertEqual(self.cli(*argv), (
                    EX_USAGE, "dasteam managed: h1 has several managed teams (alpha, beta): name one with --team\n"))
        self.assertEqual([p.dead for mg in (self.a, self.b) for p in mg.tmux.panes().values()], [False, False])
        # The caller's own team: that of its member's session, or of the server its terminal is in.
        mine = {MANAGED_ENV: "beta/Odin"}
        self.assertEqual(self.cli(*template, env=mine), (0, "template of beta replaced\n"))
        shell = {"TMUX": f"{self.a.tmux.socket_path()},1,0"}
        self.assertEqual(self.cli(*template, env=shell), (0, "template of alpha replaced\n"))
        self.assertEqual(self.cli(*template, env={"TMUX": "/tmp/other/default,1,0"})[0], EX_USAGE)
        rc, out = self.cli("stop", "Hermes", env=mine)
        self.assertEqual((rc, out), (EX_USAGE, "dasteam managed: Hermes is not a member of managed team beta "
                                               "(it is one of alpha: --team alpha)\n"))
        # The team named, before the caller's own.
        self.assertEqual(self.cli("stop", "odin", "--team", "Beta", env=shell), (0, "Odin: stopped\n"))
        self.assertFalse(self.a.tmux.panes()["Hermes"].dead)
        self.assertEqual(self.cli("destroy", "--team", "beta", "--force", env=shell), (0, "beta is no longer managed\n"))
        self.assertTrue(self.a.tmux.running())
        # The only team.
        self.assertEqual(self.cli("stop", "Hermes"), (0, "Hermes: stopped\n"))

    def test_restore_all_restores_every_team(self) -> None:
        self.both()
        self.a.tmux.kill_server()
        self.b.tmux.kill_server()
        self.assertEqual(self.cli("restore")[0], EX_USAGE)
        self.assertEqual((self.a.tmux.running(), self.b.tmux.running()), (False, False))
        rc, out = self.cli("restore", "--all")
        self.assertEqual(rc, 0, out)
        self.assertEqual(out.splitlines(), ["alpha: server started", "  Hermes: created",
                                            "beta: server started", "  Odin: created"])
        self.assertEqual((sorted(self.a.tmux.panes()), sorted(self.b.tmux.panes())), (["Hermes"], ["Odin"]))

    def test_a_server_on_the_old_socket_is_used_until_it_next_starts(self) -> None:
        # As an older dasteam left it: the team's server runs on the one fixed socket.
        self.h.store.create_managed_team(host="h1", topic="alpha", socket=SOCKET, bridge_token="t")
        old = self.h.tmux.at(SOCKET)
        self.h.others.append(old)
        old.start_server()
        self.a.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work))
        env = dict(line.split("=", 1) for line in
                   self.h.wait_file(self.h.out / "claude-Hermes.env").splitlines() if "=" in line)
        self.assertEqual(sorted(old.panes()), ["Hermes"])
        self.assertIsNone(join_refusal(self.h.store, "Hermes", ["alpha"], env))
        self.b.create("beta")  # a second team starts beside it
        self.assertEqual(self.a.restore()["members"], [{"name": "Hermes", "action": "running"}])
        self.assertEqual(self.h.store.managed_team(topic="alpha")["socket"], SOCKET)
        # Not running as this shell sees it, but its bridge does: it stays where it is.
        old.kill_server()
        self.h.store.report_service(name=state_name("h1"), data={"server": True, "sessions": {}}, fresh_s=30.0)
        with mock.patch.object(Tmux, "start_server", return_value=True):
            self.a.start_server(self.a.team())
        self.assertEqual(self.h.store.managed_team(topic="alpha")["socket"], SOCKET)
        # The server ended: it starts again on the team's own socket.
        self.h.store.report_service(name=state_name("h1"), data={"server": False, "sessions": {}}, fresh_s=30.0)
        self.assertEqual(self.a.restore()["members"], [{"name": "Hermes", "action": "created"}])
        self.assertEqual(self.h.store.managed_team(topic="alpha")["socket"], "dasteam-alpha")
        self.assertEqual((sorted(self.a.tmux.panes()), old.running()), (["Hermes"], False))
        self.assertTrue(self.b.tmux.running())


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestLifecycle(unittest.TestCase):
    """start, stop, restart and restore, resuming by default; moving a running member."""

    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.h.store.create_topic("alpha")
        self.mg = self.h.managed()
        self.mg.create("alpha")
        self.argv = self.h.out / "claude-Hermes.argv"

    def add(self, **kw: Any) -> dict[str, Any]:
        return self.mg.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work), **kw)

    def next_argv(self) -> list[str]:
        return self.h.wait_file(self.argv).splitlines()

    def pane(self) -> Any:
        return self.h.tmux.panes()["Hermes"]

    def wait_status(self, name: str = "Hermes", timeout: float = 5.0) -> Any:
        """Wait until tmux records the dead pane's exit status (tmux 3.4 with libutempter can
        briefly report pane_dead=1 with empty status until it processes SIGCHLD from `panes()`)."""
        deadline = time.monotonic() + timeout
        pane = self.h.tmux.panes()[name]
        while pane.dead and pane.status is None and time.monotonic() < deadline:
            time.sleep(0.02)
            pane = self.h.tmux.panes()[name]
        return pane

    def test_stop_start_restart_restore_resume(self) -> None:
        self.add()
        self.assertIn("Join alpha as Hermes", self.next_argv()[0])
        # Its CLI joins and the Stop hook records its conversation.
        self.h.store.join_session(session_id="CONV-1", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname())
        self.argv.unlink()
        self.assertEqual(self.mg.stop("hermes"), {"name": "Hermes", "stopped": True})
        pane = self.wait_status()
        self.assertTrue(pane.dead)
        self.assertEqual(pane.status, 0)  # the fake exits 0 on its exit signal
        self.assertEqual(self.mg.stop("Hermes")["why"], "not running")
        self.mg.start("Hermes")
        self.assertEqual(self.next_argv(), ["--resume", "CONV-1", RESUME_PROMPT])
        with self.assertRaisesRegex(UsageError, "Hermes is running"):
            self.mg.start("Hermes")
        self.argv.unlink()
        self.mg.restart("Hermes", fresh=True)
        self.assertIn("Join alpha as Hermes", self.next_argv()[0])
        # A conversation of another host does not resume here.
        self.h.store.join_session(session_id="CONV-2", agent="Hermes", topics=["alpha"], cli="claude", host="elsewhere")
        self.h.store.touch_turn(session_id="CONV-2")
        self.argv.unlink()
        self.mg.restart("Hermes")
        self.assertIn("Join alpha as Hermes", self.next_argv()[0])
        # The server ends (a host restart): restore recreates it and resumes each member.
        self.h.store.join_session(session_id="CONV-3", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname())
        self.h.tmux.kill_server()
        self.argv.unlink()
        res = self.mg.restore()
        self.assertTrue(res["server_started"])
        self.assertEqual(res["members"], [{"name": "Hermes", "action": "created"}])
        self.assertEqual(self.next_argv(), ["--resume", "CONV-3", RESUME_PROMPT])
        self.assertEqual(self.mg.restore()["members"], [{"name": "Hermes", "action": "running"}])

    def test_reset_starts_a_new_conversation_with_the_reset_prompt(self) -> None:
        self.add()
        self.next_argv()
        # Nothing recorded yet: the prompt says so, it guesses no level.
        self.argv.unlink()
        self.assertEqual(self.mg.reset("Hermes"), {"name": "Hermes", "started": True, "session_created": False})
        self.assertEqual(self.next_argv(), [fill_prompt(DEFAULT_RESET_TEMPLATE, {
            "name": "Hermes", "role": "developer", "team": "alpha", "host": "h1", "cwd": str(self.h.work),
            "level": "not recorded", "free": "not recorded"})])
        # Its CLI joins at L6 and declares free slots: a reset says them, and resumes nothing.
        self.h.store.join_session(session_id="CONV-1", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname(), level=6)
        self.h.store.declare_free(agent="Hermes", free={6: 1, 5: 2})
        self.argv.unlink()
        self.mg.reset("Hermes")
        argv = self.next_argv()
        self.assertEqual(len(argv), 1, argv)  # the prompt alone: no --resume
        self.assertIn("Rejoin alpha as Hermes with role developer (`msg join --as Hermes --topic alpha --role developer`), level L6, free slots L6=1,L5=2 as last recorded", argv[0])
        # The team's reset template, with any placeholder; restart --fresh still gives the first prompt,
        # and a plain restart resumes.
        self.mg.set_template("Reset {name} at {level} ({free}) on {host}.", reset=True)
        self.argv.unlink()
        self.mg.reset("Hermes")
        self.assertEqual(self.next_argv(), ["Reset Hermes at L6 (L6=1,L5=2) on h1."])
        self.argv.unlink()
        self.mg.restart("Hermes", fresh=True)
        self.assertIn("Join alpha as Hermes", self.next_argv()[0])
        self.argv.unlink()
        self.mg.restart("Hermes")
        # The resume prompt arms the listener with the free slots it recorded.
        self.assertEqual(self.next_argv(), ["--resume", "CONV-1", RESUME_PROMPT.replace("<your free slots>", "L6=1,L5=2")])
        # A member whose CLI does not run: reset only starts it.
        self.mg.stop("Hermes")
        self.argv.unlink()
        kills = self.record_kills()
        self.mg.reset("Hermes")
        self.assertEqual(self.next_argv(), ["Reset Hermes at L6 (L6=1,L5=2) on h1."])
        self.assertEqual(kills, [])

    def test_reset_ends_a_hung_cli_by_sigterm(self) -> None:
        # A CLI that ignores its exit signal: the reset ends it by SIGTERM after the grace period.
        (self.h.bin / "claude").write_text(
            FAKE_CLI.replace("trap 'kill \"$!\" 2>/dev/null; echo bye; exit 0' HUP",
                             "trap '' HUP\ntrap 'kill \"$!\" 2>/dev/null; exit 0' TERM"))
        mg = Managed(self.h.store, self.h.config, tmux=self.h.tmux, host="h1", env=self.h.env, grace_s=2.0, poll_s=0.05)
        self.add()
        self.next_argv()
        pid = int(self.h.wait_file(self.h.out / "claude-Hermes.pid"))
        self.addCleanup(lambda: pid_alive(pid) and os.kill(pid, signal.SIGKILL))
        self.h.store.join_session(session_id="CONV-1", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname())
        self.h.store.touch_turn(session_id="CONV-1", cli_pid=pid)
        kills = self.record_kills()
        self.argv.unlink()
        (self.h.out / "claude-Hermes.pid").unlink()
        mg.reset("Hermes")
        self.assertEqual([k for k in kills if k[0] == pid], [(pid, signal.SIGHUP), (pid, signal.SIGTERM)])
        self.assertFalse(pid_alive(pid))
        self.assertIn("Rejoin alpha as Hermes", self.next_argv()[0])
        pid2 = int(self.h.wait_file(self.h.out / "claude-Hermes.pid"))
        self.addCleanup(lambda: pid_alive(pid2) and os.kill(pid2, signal.SIGKILL))

    def test_closing_the_home_ends_a_cli_that_ignores_its_hangup(self) -> None:
        (self.h.bin / "claude").write_text(
            FAKE_CLI.replace("trap 'kill \"$!\" 2>/dev/null; echo bye; exit 0' HUP", "trap '' HUP"))
        self.add()
        self.next_argv()
        pid = int(self.h.wait_file(self.h.out / "claude-Hermes.pid"))
        self.addCleanup(lambda: pid_alive(pid) and os.kill(pid, signal.SIGKILL))
        self.h.close()
        deadline = time.monotonic() + 10
        while pid_alive(pid) and time.monotonic() < deadline:  # its new parent reaps it
            time.sleep(0.05)
        self.assertFalse(pid_alive(pid))

    def test_stop_ends_the_cli_a_launcher_runs_as_its_child(self) -> None:
        # As dev-config's `agent-dispatch` runs agy: a child, then its own step after the CLI exits.
        launcher = self.h.bin / "agy"
        launcher.write_text('#!/bin/sh\n"$(dirname "$0")/agy-cli" "$@"\nrc=$?\n'
                            'touch "$FAKE_OUT/launcher-${DASTEAM_MANAGED##*/}.after"\nexit $rc\n')
        (self.h.bin / "agy-cli").write_text(FAKE_CLI)
        (self.h.bin / "agy-cli").chmod(0o755)
        self.mg.add("Iris", cli="agy", role="developer", cwd=str(self.h.work), prompt="P")
        self.assertEqual(self.h.wait_file(self.h.out / "agy-cli-Iris.argv").splitlines(), [*AGY_BOXED, "--prompt-interactive", "P"])
        child = int(self.h.wait_file(self.h.out / "agy-cli-Iris.pid"))
        # Its Stop hook records the CLI, not the launcher (the pane's process).
        self.h.store.join_session(session_id="C-1", agent="Iris", topics=["alpha"], cli="agy", host=socket.gethostname())
        self.h.store.touch_turn(session_id="C-1", cli_pid=child)
        self.assertNotEqual(self.h.tmux.panes()["Iris"].pid, child)
        self.assertEqual(self.mg.stop("Iris"), {"name": "Iris", "stopped": True})
        self.assertFalse(pid_alive(child))
        pane = self.wait_status("Iris")
        self.assertTrue(pane.dead)
        self.assertEqual(pane.status, 0)  # the launcher was not hung up: it ran its step and exited
        self.assertTrue((self.h.out / "launcher-Iris.after").exists())

    def test_codex_resume_uses_team_template_and_retains_thread(self) -> None:
        self.mg.set_template("Welcome back, {name} of {team}.", resume=True)
        self.mg.add("Hermes", cli="codex", role="developer", cwd=str(self.h.work),
                    model="m", args=["--no-alt-screen"], prompt="First input")
        self.argv = self.h.out / "codex-Hermes.argv"
        self.assertEqual(cli_args(self.h.wait_file(self.argv)), [*remote(self.h.env["HOME"]), "--model", "m", "--no-alt-screen", "First input"])
        self.h.store.join_session(session_id="SESSION", thread_id="THREAD", agent="Hermes",
                                  topics=["alpha"], cli="codex", host=socket.gethostname())
        self.argv.unlink()
        self.mg.restart("Hermes")
        self.assertEqual(cli_args(self.h.wait_file(self.argv)),
                         ["resume", *remote(self.h.env["HOME"]), "--model", "m", "--no-alt-screen", "THREAD",
                          "Welcome back, Hermes of alpha."])

    def running_member(self, *, host: str | None = None, cli: str = "claude", by_turn: bool = True,
                       thread_id: str | None = None) -> int:
        """Hermes, running outside any session: a CLI process and its session, which records the
        process at a turn end (`by_turn`) or not yet."""
        # Not a child of this process (a CLI started elsewhere), so nothing here has to reap it.
        out = subprocess.run(["sh", "-c", "(trap 'exit 0' HUP; while :; do sleep 0.1; done) >/dev/null 2>&1 & echo $!"],
                             capture_output=True, text=True, check=True).stdout
        pid = int(out.strip())
        self.addCleanup(lambda: pid_alive(pid) and os.kill(pid, signal.SIGKILL))
        self.h.store.join_session(session_id="RUN-1", agent="Hermes", topics=["alpha"], cli=cli,
                                  host=host or socket.gethostname(), thread_id=thread_id)
        if by_turn:
            self.h.store.touch_turn(session_id="RUN-1", cli_pid=pid)
        return pid

    def test_moving_a_running_member_resumes_it_in_its_session(self) -> None:
        proc = self.running_member()
        self.h.store.register_listener(listener_id="L1", agent="Hermes", topics=["alpha"], session_id="RUN-1",
                                       pid=os.getpid())
        self.h.store.end_turn(session_id="RUN-1")  # between turns, its listener armed before
        said: list[str] = []
        m = self.add(wait_s=5.0, say=said.append)
        self.assertTrue(m["moved"])
        self.assertFalse(pid_alive(proc))  # ended by its exit signal
        self.assertEqual(self.next_argv(), ["--resume", "RUN-1", RESUME_PROMPT])
        self.assertIn("ending its running CLI", " ".join(said))

    def test_moving_waits_for_the_turn_to_end_and_gives_up(self) -> None:
        proc = self.running_member()
        self.h.store.end_turn(session_id="RUN-1")
        # A listener armed after the last turn end belongs to a turn in progress.
        time.sleep(0.01)
        self.h.store.register_listener(listener_id="L2", agent="Hermes", topics=["alpha"], session_id="RUN-1",
                                       pid=os.getpid())
        with self.assertRaisesRegex(UsageError, r"did not come between turns .* its status: \(none\)"):
            self.add(wait_s=0.3)
        self.assertTrue(pid_alive(proc))
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertNotIn("Hermes", self.h.tmux.panes())

    def test_moving_is_refused_from_another_host_or_cli(self) -> None:
        self.running_member(host="elsewhere")
        with self.assertRaisesRegex(UsageError, "Hermes runs on elsewhere: a conversation does not move between hosts"):
            self.add()
        self.h.store.join_session(session_id="RUN-2", agent="Hermes", topics=["alpha"], cli="codex",
                                  host=socket.gethostname())
        self.h.store.touch_turn(session_id="RUN-2", cli_pid=1)
        with self.assertRaisesRegex(UsageError, "Hermes runs on codex, not claude"):
            self.add()
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))

    def test_moving_by_the_cli_process_its_listener_recorded(self) -> None:
        # A CLI that never ended a turn since the Stop hook records its process: only its listener did.
        proc = self.running_member(by_turn=False)
        with self.assertRaisesRegex(UsageError, "Hermes's CLI process is not known yet"):
            self.add()
        claim = self.h.store.claim_listener(listener_id="L1", agent="Hermes", topics=["alpha"], session_id="RUN-1",
                                            pid=os.getpid(), cli_pid=proc)
        self.assertEqual(claim["status"], "claimed")
        self.h.store.end_turn(session_id="RUN-1")
        m = self.add(wait_s=5.0)
        self.assertTrue(m["moved"])
        self.assertFalse(pid_alive(proc))
        self.assertEqual(self.next_argv(), ["--resume", "RUN-1", RESUME_PROMPT])

    def test_moving_a_member_whose_cli_is_gone_resumes_it(self) -> None:
        # The CLI ended by hand or crashed: no turn runs, so none can be cut off, and there is
        # no process to end. No listener, no turn end: only the recorded process is known.
        proc = self.running_member()
        os.kill(proc, signal.SIGKILL)
        deadline = time.monotonic() + 5.0
        while pid_alive(proc) and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertFalse(pid_alive(proc))
        said: list[str] = []
        m = self.add(wait_s=5.0, say=said.append)
        self.assertTrue(m["moved"])
        self.assertEqual(self.next_argv(), ["--resume", "RUN-1", RESUME_PROMPT])
        self.assertIn("is gone already", " ".join(said))
        self.assertNotIn("ending its running CLI", " ".join(said))

    def test_a_live_cli_without_a_turn_end_is_not_between_turns(self) -> None:
        proc = self.running_member()
        self.assertEqual(self.mg.between_turns("Hermes")[0], False)
        self.assertTrue(pid_alive(proc))

    def test_moving_a_member_stopped_on_a_usage_limit(self) -> None:
        proc = self.running_member(by_turn=False)
        transcript = self.h.out / "RUN-1.jsonl"
        reply = {"type": "assistant", "timestamp": "2026-12-17T20:00:00Z",
                 "message": {"model": "claude-opus-5-5", "content": [{"type": "text", "text": "done"}]}}
        transcript.write_text(json.dumps(reply) + "\n")
        self.h.store.touch_turn(session_id="RUN-1", transcript=str(transcript))
        self.h.store.end_turn(session_id="RUN-1")
        time.sleep(0.01)
        # Armed after the last turn end: the turn that armed it runs on, or the CLI cannot end it.
        self.h.store.claim_listener(listener_id="L3", agent="Hermes", topics=["alpha"], session_id="RUN-1",
                                    pid=os.getpid(), cli_pid=proc)
        with self.assertRaisesRegex(UsageError, "did not come between turns"):
            self.add(wait_s=0.3)
        self.assertTrue(pid_alive(proc))
        # Its newest exchange is a usage limit it stopped on: its last turn ended there.
        error = {"type": "assistant", "timestamp": "2026-12-17T20:05:00Z", "isApiErrorMessage": True,
                 "error": "rate_limit", "message": {"model": "<synthetic>", "content": [
                     {"type": "text", "text": "You've hit your limit · resets 3pm (America/Los_Angeles)"}]}}
        with transcript.open("a") as f:
            f.write(json.dumps(error) + "\n")
        m = self.add(wait_s=5.0)
        self.assertTrue(m["moved"])
        self.assertFalse(pid_alive(proc))
        self.assertEqual(self.next_argv(), ["--resume", "RUN-1", RESUME_PROMPT])


    # -- a Codex member: a thread in the host's shared server ------------------------------------

    SERVER_ARGV = ["codex", "app-server", "--listen", "unix://", "--managed-daemon"]

    def shared(self, *pids: int) -> Any:
        """Process `pids` run `codex app-server`, the shared server; others as they are."""
        real = process.cmdline
        return mock.patch("dasteam.adapters.launch.cmdline",
                          side_effect=lambda pid: list(self.SERVER_ARGV) if pid in pids else real(pid))

    def record_kills(self) -> list[tuple[int, int]]:
        """Every signal sent (not an existence check, nor `panes()` asking its tmux server to reap)
        from here on, as (pid, signal); sent for real."""
        kills: list[tuple[int, int]] = []
        real = os.kill

        def kill(pid: int, sig: int) -> None:
            if sig not in (0, signal.SIGCHLD):
                kills.append((pid, sig))
            real(pid, sig)

        patcher = mock.patch("dasteam.managed.team.os.kill", side_effect=kill)
        patcher.start()
        self.addCleanup(patcher.stop)
        return kills

    def codex_add(self, **kw: Any) -> dict[str, Any]:
        self.argv = self.h.out / "codex-Hermes.argv"
        return self.mg.add("Hermes", cli="codex", role="developer", cwd=str(self.h.work), **kw)

    def statuses(self, *seq: str | Exception) -> list[str]:
        """The thread's status as the control socket reports it: `seq` in order, then the last."""
        asked: list[str] = []

        def status(thread: str) -> str | None:
            asked.append(thread)
            item = seq[min(len(asked), len(seq)) - 1]
            if isinstance(item, Exception):
                raise item
            return item

        self.mg.thread_status = status
        return asked

    def test_stop_never_signals_the_shared_server_an_older_registration_recorded(self) -> None:
        self.codex_add(prompt="P")
        self.next_argv()
        daemon = self.running_member(cli="codex", thread_id="THREAD")  # an older registration's cli_pid
        pane_pid = self.pane().pid
        kills = self.record_kills()
        # The server was started by the pane's client: it descends from the pane.
        with self.shared(daemon), mock.patch("dasteam.managed.team.descends_from", return_value=True):
            self.assertEqual(self.mg.stop("Hermes"), {"name": "Hermes", "stopped": True})
        self.assertNotIn(daemon, [pid for pid, _ in kills])
        self.assertTrue(pid_alive(daemon))
        self.assertEqual({pid for pid, _ in kills}, {pane_pid})  # the client in the pane is what stops

    def test_ending_a_shared_server_is_refused_before_any_signal(self) -> None:
        daemon = self.running_member(cli="codex", thread_id="THREAD")
        kills = self.record_kills()
        with self.shared(daemon):
            with self.assertRaisesRegex(UsageError, "shared codex server of all its sessions"):
                self.mg._end_process(daemon, signal.SIGHUP, lambda: False, "codex")
        self.assertEqual(kills, [])
        self.assertTrue(pid_alive(daemon))

    def test_moving_a_codex_member_attaches_it_when_its_thread_is_idle(self) -> None:
        # Its hooks and tool commands ran in the shared server: no process of its own is recorded.
        daemon = self.running_member(cli="codex", by_turn=False, thread_id="THREAD")
        kills = self.record_kills()
        asked = self.statuses("active", "active", "idle")
        said: list[str] = []
        m = self.codex_add(wait_s=5.0, say=said.append)
        self.assertTrue(m["moved"])
        self.assertEqual(asked, ["THREAD"] * 3)  # waited for idle
        self.assertEqual(kills, [])
        self.assertTrue(pid_alive(daemon))
        self.assertEqual(cli_args(self.h.wait_file(self.argv)),
                         ["resume", *remote(self.h.env["HOME"]), "--no-alt-screen", "THREAD", CODEX_RESUME_PROMPT])  # the pane resumes the thread
        self.assertIn("close its old terminal", " ".join(said))
        self.assertNotIn("ending its running CLI", " ".join(said))

    def test_moving_a_codex_member_never_signals_the_shared_server_it_recorded(self) -> None:
        daemon = self.running_member(cli="codex", thread_id="THREAD")  # an older registration's cli_pid
        self.h.store.end_turn(session_id="RUN-1")
        kills = self.record_kills()
        self.statuses("idle")
        said: list[str] = []
        with self.shared(daemon):
            m = self.codex_add(wait_s=5.0, say=said.append)
        self.assertTrue(m["moved"])
        self.assertEqual(kills, [])
        self.assertTrue(pid_alive(daemon))
        self.assertEqual(cli_args(self.h.wait_file(self.argv)),
                         ["resume", *remote(self.h.env["HOME"]), "--no-alt-screen", "THREAD", CODEX_RESUME_PROMPT])
        self.assertIn("close its old terminal", " ".join(said))

    def test_attaching_gives_up_when_the_thread_does_not_come_idle(self) -> None:
        daemon = self.running_member(cli="codex", by_turn=False, thread_id="THREAD")
        kills = self.record_kills()
        self.statuses("active")
        with self.assertRaisesRegex(UsageError, r"thread THREAD did not come idle in 0s \(its status: active\)"):
            self.codex_add(wait_s=0.3)
        self.assertEqual(kills, [])
        self.assertTrue(pid_alive(daemon))
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertNotIn("Hermes", self.h.tmux.panes())

    def test_attaching_through_an_unreachable_or_refusing_socket_says_to_leave_and_add_again(self) -> None:
        daemon = self.running_member(cli="codex", by_turn=False, thread_id="THREAD")
        kills = self.record_kills()
        for error in (ConnectionRefusedError("no socket"), RuntimeError("codex RPC thread/read error: no rollout found")):
            self.statuses(error)
            with self.assertRaisesRegex(UsageError, r"nothing was signalled: leave \(`msg retire --as Hermes`.*add` it again"):
                self.codex_add(wait_s=5.0)
            self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertEqual(kills, [])
        self.assertTrue(pid_alive(daemon))

    def test_attaching_a_proxy_member_is_refused_at_once_because_its_server_is_its_own(self) -> None:
        daemon = self.running_member(cli="codex", by_turn=False, thread_id="THREAD")
        kills = self.record_kills()
        asked = self.statuses("idle")
        with self.assertRaisesRegex(UsageError, r"added with --proxy=prod.*own server \(`--no-daemon`\).*nothing was signalled"):
            self.codex_add(wait_s=5.0, proxy="prod")
        self.assertEqual(asked, [])  # not even the thread is asked about
        self.assertEqual(kills, [])
        self.assertTrue(pid_alive(daemon))
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertNotIn("Hermes", self.h.tmux.panes())

    def test_a_codex_member_is_movable_by_its_thread_without_a_process(self) -> None:
        self.running_member(cli="codex", by_turn=False)  # no thread id, no process
        running = self.h.store.get_session(agent="Hermes")
        with self.assertRaisesRegex(UsageError, "Hermes's CLI process is not known yet"):
            self.mg._check_movable(running, "codex")
        self.h.store.join_session(session_id="RUN-1", agent="Hermes", topics=["alpha"], cli="codex",
                                  host=socket.gethostname(), thread_id="THREAD")
        self.mg._check_movable(self.h.store.get_session(agent="Hermes"), "codex")
        # Another CLI has no shared server: its process is required, thread or not.
        self.h.store.join_session(session_id="RUN-2", agent="Hermes", topics=["alpha"], cli="claude",
                                  host=socket.gethostname(), thread_id="THREAD")
        with self.assertRaisesRegex(UsageError, "Hermes's CLI process is not known yet"):
            self.mg._check_movable(self.h.store.get_session(agent="Hermes"), "claude")


class TestCliProcess(unittest.TestCase):
    """The CLI process a hook or a tool command records: past shells, Python and the CLI's helpers."""

    TREE = {40: (30, "python3"), 30: (20, "bash"), 20: (12, "node"), 12: (10, "sh"), 10: (1, "grok")}

    def test_past_the_helpers_to_the_cli(self) -> None:
        with mock.patch("dasteam.platform.process.parent_and_name", side_effect=self.TREE.get), \
                mock.patch("os.getppid", return_value=30):
            self.assertEqual(process.cli_process(), 20)  # Grok's agent host, not Grok
            self.assertEqual(adapter("grok").own_process(), 10)
            self.assertEqual(adapter("claude").own_process(), 20)

    # A Codex session's tool commands run in the host's one shared server, which no session owns.
    SERVER_TREE = {40: (30, "python3"), 30: (20, "bash"), 20: (1, "codex")}

    def test_the_shared_server_is_no_sessions_cli(self) -> None:
        argv = {20: ["codex", "app-server", "--listen", "unix://", "--managed-daemon"]}
        with mock.patch("dasteam.platform.process.parent_and_name", side_effect=self.SERVER_TREE.get), \
                mock.patch("dasteam.adapters.launch.cmdline", side_effect=argv.get), \
                mock.patch("os.getppid", return_value=30):
            self.assertIsNone(adapter("codex").own_process())  # recorded as nothing, not as the server
            self.assertEqual(adapter("claude").own_process(), 20)  # no such server: a Claude chain records its CLI
            self.assertEqual(process.cli_process(), 20)

    def test_a_codex_client_that_runs_its_own_commands_is_recorded(self) -> None:
        argv = {20: ["/usr/bin/codex", "resume", "THREAD"]}
        with mock.patch("dasteam.platform.process.parent_and_name", side_effect=self.SERVER_TREE.get), \
                mock.patch("dasteam.adapters.launch.cmdline", side_effect=argv.get), \
                mock.patch("os.getppid", return_value=30):
            self.assertEqual(adapter("codex").own_process(), 20)

    def test_the_shared_server_predicate(self) -> None:
        codex, claude = adapter("codex"), adapter("claude")
        cases = {1: (["codex", "app-server", "--managed-daemon"], True), 2: (["/opt/bin/codex", "app-server"], True),
                 3: (["codex", "resume", "THREAD"], False), 4: (["node", "app-server"], False),
                 5: (["claude", "app-server"], False), 6: (["codex"], False)}
        with mock.patch("dasteam.adapters.launch.cmdline", side_effect=lambda pid: cases[pid][0] if pid in cases else None):
            for pid, (_, shared) in cases.items():
                self.assertEqual(codex.is_shared_server(pid), shared, cases[pid][0])
            self.assertFalse(codex.is_shared_server(99))  # gone
            self.assertFalse(claude.is_shared_server(1))  # a CLI without a shared server

    def test_cmdline_reads_a_running_process_and_none_for_a_gone_one(self) -> None:
        proc = subprocess.Popen(["bash", "-c", 'exec -a codex "$0" -c "import time; time.sleep(60)" app-server',
                                 native_python()])
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        deadline = time.monotonic() + 5.0
        while (process.cmdline(proc.pid) or [""])[0] != "codex" and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(process.cmdline(proc.pid), ["codex", "-c", "import time; time.sleep(60)", "app-server"])
        self.assertTrue(adapter("codex").is_shared_server(proc.pid))
        proc.kill()
        proc.wait()
        self.assertIsNone(process.cmdline(proc.pid))

    def test_cmdline_falls_back_to_ps(self) -> None:
        """Off Linux without psutil: `ps -o args=`, split on whitespace."""
        self.enterContext(mock.patch("dasteam.platform.process.psutil", None))
        done = subprocess.CompletedProcess([], 0, stdout="/usr/bin/codex app-server --managed-daemon\n")
        with mock.patch("dasteam.platform.process.sys.platform", "darwin"), \
                mock.patch("dasteam.platform.process.subprocess.run", return_value=done) as run:
            self.assertEqual(process.cmdline(7), ["/usr/bin/codex", "app-server", "--managed-daemon"])
        self.assertEqual(run.call_args.args[0], ["ps", "-o", "args=", "-p", "7"])
        with mock.patch("dasteam.platform.process.sys.platform", "darwin"), \
                mock.patch("dasteam.platform.process.subprocess.run",
                           return_value=subprocess.CompletedProcess([], 1, stdout="")):
            self.assertIsNone(process.cmdline(7))

    def test_join_and_wait_record_the_cli_they_run_in(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            store = LocalStore(load_config(home=home, allow_unsafe_fs=True))
            self.addCleanup(store.close)
            store.create_topic("alpha")

            def msg(*argv: str, pid: int, session: str = "S-1") -> int:
                env = {"CLAUDE_CODE_SESSION_ID": session, "DASTEAM_HOME": str(home)}
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()), \
                        mock.patch.dict("os.environ", env), \
                        mock.patch("dasteam.adapters.launch.cli_process", return_value=pid):
                    return msg_cli(["--home", str(home), *argv])

            self.assertEqual(msg("join", "--as", "Hermes", "--topic", "alpha", pid=4242), 0)
            self.assertEqual(store.get_session(session_id="S-1")["cli_pid"], 4242)
            self.assertEqual(msg("wait", "--as", "Hermes", "--timeout", "0.1", "--status", "waiting", "--free", "0",
                                 pid=4343), 2)
            self.assertEqual(store.get_session(session_id="S-1")["cli_pid"], 4343)
            # A wait for a session this process's CLI does not own records nothing on it.
            self.assertEqual(msg("wait", "--as", "Hermes", "--timeout", "0.1", "--status", "waiting", "--free", "0",
                                 pid=99, session="OTHER"), 2)
            self.assertEqual(store.get_session(session_id="S-1")["cli_pid"], 4343)


class TestStopHookAndMonitor(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = load_config(home=Path(self.tmp.name), allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("alpha")
        self.store.join_session(session_id="p", agent="Priam", topics=["alpha"], role="manager", status="managing")
        self.store.join_session(session_id="h", agent="Hermes", topics=["alpha"], cli="claude", status="coding")
        self.store.declare_free(agent="Hermes", free=0, session_id="h")

    def test_stop_hook_records_the_turn_end_it_lets_happen(self) -> None:
        # No listener: the hook continues the turn, which has not ended.
        self.assertIsNotNone(evaluate_stop_hook("claude", {"session_id": "h"}, self.cfg))
        self.assertIsNone(self.store.get_session(session_id="h")["turn_end_at"])
        self.store.register_listener(listener_id="l", agent="Hermes", topics=["alpha"], session_id="h", pid=os.getpid())
        with mock.patch("dasteam.adapters.launch.cli_process", return_value=4242):
            self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "h"}, self.cfg))
        sess = self.store.get_session(session_id="h")
        self.assertIsNotNone(sess["turn_end_at"])
        self.assertEqual(sess["cli_pid"], 4242)

    def test_monitor_alerts_managers_on_an_exited_session(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="t")
        self.store.add_managed_member(topic="alpha", name="Hermes", cli="claude", role="developer", cwd="/w")
        self.store.add_managed_member(topic="alpha", name="Ares", cli="claude", role="developer", cwd="/w")

        def publish(running: bool) -> None:
            pane = {"running": running, "exit_status": None if running else 1}
            self.store.report_service(name=state_name("h1"), fresh_s=30,
                                      data={"host": "h1", "server": True, "sessions": {"Hermes": pane, "Ares": pane}})

        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "ANTIGRAVITY", "DASTEAM_"))}
        with mock.patch.dict(os.environ, env, clear=True):
            mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=1e9, member_idle_s=0,
                              task_stuck_s=0, stall_s=0, subagent_idle_s=0, github=None)
            publish(False)
            mon.check_once()
            alerts = [a for a in self.store.list_alerts() if a["kind"] == "managed_session_exited"]
            # Ares never joined (or retired): its ended CLI is expected.
            self.assertEqual([a["agent"] for a in alerts], ["hermes"])
            self.assertIn("exited (status 1)", alerts[0]["detail"])
            mail = self.store.check_inbox(agent="Priam", topics=["alpha"], mode="manager")
            self.assertTrue(any("managed_session_exited" in (m.get("subject") or "") for m in mail["messages"]))
            publish(True)
            mon.check_once()
            self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "managed_session_exited"], [])


def http_json(url: str, method: str, path: str, body: Any = None, token: str | None = None) -> tuple[int, Any]:
    host, port = url.removeprefix("http://").rsplit(":", 1)
    conn = http.client.HTTPConnection(host, int(port), timeout=30)
    try:
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        conn.request(method, path, body=json.dumps(body).encode() if body is not None else None, headers=headers)
        resp = conn.getresponse()
        return resp.status, json.loads(resp.read() or b"null")
    finally:
        conn.close()


def read_until(ws: websocket.WebSocket, needle: bytes, timeout: float = 15.0) -> bytes:
    """Terminal output from `ws` until it shows `needle`."""
    seen = b""
    deadline = time.monotonic() + timeout
    if ws.sock is not None:
        ws.sock.settimeout(timeout)  # nothing more is sent: a failure, not a hang
    while needle not in seen:
        if time.monotonic() > deadline:
            raise AssertionError(f"{needle!r} not shown; got {seen[-400:]!r}")
        m = ws.recv()
        if m is None:
            raise AssertionError(f"closed before {needle!r}; got {seen[-400:]!r}")
        seen += m[1]
    return seen


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.h.store.create_topic("alpha")
        self.mg = self.h.managed()
        self.team = self.mg.create("alpha")
        self.mg.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work))
        self.h.wait_file(self.h.out / "claude-Hermes.argv")
        self.bridge = Bridge(self.h.store, self.h.config, managed=self.mg, interval_s=0.2)
        self.server = make_server(self.bridge, "127.0.0.1:0")
        t = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        t.start()

        def stop() -> None:
            self.server.shutdown()
            self.server.server_close()
            t.join(5)
        self.addCleanup(stop)
        self.url = self.bridge.url or ""
        self.token = self.team["bridge_token"]

    def test_url_token_state_and_controls(self) -> None:
        self.assertEqual(self.h.store.managed_team(host="h1")["bridge_url"], self.url)
        self.assertEqual(http_json(self.url, "GET", "/state")[0], 403)
        self.assertEqual(http_json(self.url, "GET", "/state", token="wrong")[0], 403)
        code, state = http_json(self.url, "GET", "/state", token=self.token)
        self.assertEqual((code, state["sessions"]["Hermes"]["running"]), (200, True))
        self.bridge.publish()
        published = self.h.store.current_services(prefix="managed:h1:alpha:state")
        self.assertTrue(published[0]["sessions"]["Hermes"]["running"])
        self.assertEqual(self.mg.list()[0]["members"][0]["session"]["running"], True)

        code, res = http_json(self.url, "POST", "/control/hermes", {"action": "stop"}, token=self.token)
        self.assertEqual((code, res["stopped"]), (200, True))
        self.assertTrue(self.h.tmux.panes()["Hermes"].dead)
        (self.h.out / "claude-Hermes.argv").unlink()
        code, res = http_json(self.url, "POST", "/control/Hermes", {"action": "start", "fresh": True}, token=self.token)
        self.assertEqual(code, 200, res)
        self.assertIn("Join alpha as Hermes", self.h.wait_file(self.h.out / "claude-Hermes.argv"))
        code, res = http_json(self.url, "POST", "/control/Hermes", {"action": "start"}, token=self.token)
        self.assertEqual((code, res["error"]), (400, "Hermes is running (pid %d)" % self.h.tmux.panes()["Hermes"].pid))
        code, res = http_json(self.url, "POST", "/control/Nobody", {"action": "start"}, token=self.token)
        self.assertEqual(code, 400)
        self.assertIn("Nobody is not a member", res["error"])
        # Reset: the CLI ends and a new conversation starts with the reset prompt.
        (self.h.out / "claude-Hermes.argv").unlink()
        code, res = http_json(self.url, "POST", "/control/Hermes", {"action": "reset"}, token=self.token)
        self.assertEqual((code, res.get("started")), (200, True), res)
        self.assertIn("Rejoin alpha as Hermes", self.h.wait_file(self.h.out / "claude-Hermes.argv"))
        code, res = http_json(self.url, "POST", "/control/Hermes", {"action": "explode"}, token=self.token)
        self.assertEqual((code, res["error"]), (400, "unknown control 'explode' (start, stop, restart, reset, remove)"))

        code, res = http_json(self.url, "POST", "/add", {"name": "Ares", "cli": "codex", "role": "developer",
                                                         "cwd": str(self.h.work), "prompt": "Hi Ares"}, token=self.token)
        self.assertEqual((code, res["name"]), (200, "Ares"), res)
        self.assertEqual(cli_args(self.h.wait_file(self.h.out / "codex-Ares.argv")),
                         [*remote(self.h.env["HOME"]), "--no-alt-screen", "Hi Ares"])
        code, res = http_json(self.url, "POST", "/add", {"name": "Iris", "cli": "agy", "role": "developer",
                                                         "cwd": str(self.h.work), "prompt": "Hi", "proxy": "prod"},
                              token=self.token)
        self.assertEqual((code, res["proxy"]), (200, "prod"), res)
        self.assertEqual(self.h.wait_file(self.h.out / "agy-Iris.argv").splitlines(),
                         ["--proxy=prod", *AGY_BOXED, "--prompt-interactive", "Hi"])
        code, res = http_json(self.url, "POST", "/add", {"name": "Grace", "cli": "grok", "role": "developer",
                                                         "cwd": str(self.h.work), "proxy": "prod"}, token=self.token)
        self.assertEqual(code, 400)
        self.assertIn("grok is not launched through the LLM gateway launcher", res["error"])
        code, res = http_json(self.url, "POST", "/add", {"name": "ares", "cli": "codex", "role": "developer",
                                                         "cwd": "/nonexistent"}, token=self.token)
        self.assertEqual(code, 400)
        self.assertIn("no such directory", res["error"])

        # The bridge never starts the server.
        self.h.tmux.kill_server()
        code, res = http_json(self.url, "POST", "/control/Hermes", {"action": "start"}, token=self.token)
        self.assertEqual(code, 400)
        self.assertIn("does not run", res["error"])
        self.assertFalse(self.h.tmux.running())

    def test_bridge_remove_retires_the_member(self) -> None:
        self.h.store.join_session(session_id="S-Hermes", agent="Hermes", topics=["alpha"], cli="claude", host="h1")
        code, res = http_json(self.url, "POST", "/control/hermes", {"action": "remove", "fresh": False}, token=self.token)
        self.assertEqual((code, res["name"]), (200, "Hermes"), res)
        self.assertIsNone(self.h.store.get_session(agent="Hermes"))
        self.assertIsNone(self.h.store.managed_member(topic="alpha", name="Hermes"))
        self.assertNotIn("Hermes", self.h.tmux.panes())

    def test_file_reads_a_named_text_file_read_only(self) -> None:
        (self.h.work / "src").mkdir()
        (self.h.work / "src" / "a.py").write_text("one\ntwo\n")
        (self.h.work / "blob").write_bytes(b"\0\1\2")
        q = lambda p: "/file/Hermes?" + urllib.parse.urlencode({"path": p})
        self.assertEqual(http_json(self.url, "GET", q("src/a.py"))[0], 403)
        code, res = http_json(self.url, "GET", q("src/a.py"), token=self.token)  # from the member's directory
        self.assertEqual((code, res["path"], res["text"], res["truncated"]),
                         (200, str(self.h.work / "src" / "a.py"), "one\ntwo\n", False), res)
        code, res = http_json(self.url, "GET", q(str(self.h.work / "src" / "a.py")), token=self.token)
        self.assertEqual((code, res["size"]), (200, 8))
        self.assertEqual(http_json(self.url, "GET", q("nope.py"), token=self.token)[0], 404)
        for bad in ("src", "blob", ""):  # a directory, a binary file, no path
            self.assertEqual(http_json(self.url, "GET", q(bad), token=self.token)[0], 400, bad)
        code, res = http_json(self.url, "GET", "/file/Nobody?path=%2Fetc%2Fhostname", token=self.token)
        self.assertEqual(code, 400)
        self.assertIn("Nobody is not a member", res["error"])

        # The file explorer: a directory, from the member's working directory; directories first.
        (self.h.work / "src" / "lib").mkdir()
        code, res = http_json(self.url, "GET", "/list/Hermes?path=src", token=self.token)
        self.assertEqual((code, res["path"]), (200, str(self.h.work / "src")), res)
        self.assertEqual([(e["name"], e["dir"], e["size"]) for e in res["entries"]], [("lib", True, None), ("a.py", False, 8)])
        code, res = http_json(self.url, "GET", "/list/Hermes", token=self.token)
        self.assertEqual((code, res["path"]), (200, str(self.h.work)))
        self.assertEqual(http_json(self.url, "GET", "/list/Hermes?path=src/a.py", token=self.token)[0], 400)
        self.assertEqual(http_json(self.url, "GET", "/list/Hermes?path=nope", token=self.token)[0], 404)

        # The images a Markdown file shows: by extension, served so that one opened alone does nothing.
        (self.h.work / "src" / "d.svg").write_text("<svg xmlns='http://www.w3.org/2000/svg'/>")
        host, port = self.url.removeprefix("http://").rsplit(":", 1)
        conn = http.client.HTTPConnection(host, int(port), timeout=30)
        conn.request("GET", "/raw/Hermes?path=src/d.svg", headers={"Authorization": f"Bearer {self.token}"})
        resp = conn.getresponse()
        self.assertEqual((resp.status, resp.getheader("Content-Type"), resp.read()),
                         (200, "image/svg+xml", b"<svg xmlns='http://www.w3.org/2000/svg'/>"))
        self.assertIn("sandbox", resp.getheader("Content-Security-Policy"))
        conn.close()
        self.assertEqual(http_json(self.url, "GET", "/raw/Hermes?path=src/a.py", token=self.token)[0], 400)
        self.assertEqual(http_json(self.url, "GET", "/raw/Hermes?path=src/a.py")[0], 403)

    def test_file_reader_checks_type_before_opening(self) -> None:
        fifo = self.h.work / "pipe"
        os.mkfifo(fifo)
        parent = os.open(fifo.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with mock.patch("dasteam.managed.bridge.os.open") as open_file:
                for parent_fd in (None, parent):
                    with self.subTest(guarded=parent_fd is not None), self.assertRaisesRegex(UsageError, "not a file"):
                        read_regular_file(fifo, FILE_MAX, parent_fd=parent_fd)
                open_file.assert_not_called()
        finally:
            os.close(parent)

    def test_file_save_atomic_and_audited(self) -> None:
        target = self.h.work / "notes.md"
        target.write_bytes(b"before\n")
        target.chmod(0o640)
        alias = self.h.work / "alias.md"
        alias.symlink_to(target)
        route = "/file/hermes"
        code, original = http_json(self.url, "GET", route + "?path=alias.md", token=self.token)
        old_hash = hashlib.sha256(b"before\n").hexdigest()
        self.assertEqual((code, original["version"]), (200, old_hash))
        body = {"path": "alias.md", "text": "edited café\r\nlast line", "version": old_hash, "as": "Owner"}
        edited = body["text"].encode()
        self.assertEqual(http_json(self.url, "POST", route, body)[0], 403)
        log = io.StringIO()
        with target.open("rb") as old, redirect_stderr(log):
            owner = os.fstat(old.fileno())
            code, saved = http_json(self.url, "POST", route, body, token=self.token)
            self.assertEqual(code, 200, saved)
            self.assertEqual(old.read(), b"before\n")  # the open inode was replaced as a unit
        self.assertEqual(target.read_bytes(), edited)
        self.assertTrue(alias.is_symlink())
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o640)
        self.assertEqual((target.stat().st_uid, target.stat().st_gid), (owner.st_uid, owner.st_gid))
        self.assertEqual((saved["text"], saved["version"]), (body["text"], hashlib.sha256(edited).hexdigest()))
        line = log.getvalue().strip().removeprefix("dasteam managed serve: file save ")
        audit = json.loads(line)
        self.assertTrue(audit.pop("time"))
        self.assertEqual(audit, {"team": "alpha", "member": "Hermes", "path": str(target.resolve()),
                                 "bytes": len(edited), "as": "Owner"})
        self.assertNotIn("last line", line)

        target.write_bytes(b"agent changed it\n")
        body["version"] = saved["version"]
        code, res = http_json(self.url, "POST", route, body, token=self.token)
        self.assertEqual(code, 409, res)
        self.assertIn("changed since", res["error"])
        self.assertEqual(target.read_bytes(), b"agent changed it\n")

    def test_file_conditional_get_returns_etag_and_304(self) -> None:
        note = self.h.work / "notes.md"
        note.write_text("hello\n")
        outside = self.h.work.parent / "outside-ro.txt"
        outside.write_text("readonly-1\n")
        large = self.h.work / "big.log"
        large.write_bytes(b"x" * (FILE_MAX + 5))
        host, port = self.url.removeprefix("http://").rsplit(":", 1)

        def raw_req(method: str, path: str, *, headers: dict[str, str] | None = None,
                    body: bytes | None = None) -> tuple[int, http.client.HTTPMessage, bytes]:
            hdrs = {"Authorization": f"Bearer {self.token}", **(headers or {})}
            conn = http.client.HTTPConnection(host, int(port), timeout=30)
            try:
                conn.request(method, path, body=body, headers=hdrs)
                resp = conn.getresponse()
                return resp.status, resp.headers, resp.read()
            finally:
                conn.close()

        q = lambda p: "/file/Hermes?" + urllib.parse.urlencode({"path": p})

        # Editable file: 200 with strong ETag, 304 with empty body when unchanged (exact, weak, list).
        status, hdrs, raw = raw_req("GET", q("notes.md"))
        self.assertEqual(status, 200)
        etag1 = hdrs.get("ETag")
        self.assertIsNotNone(etag1)
        assert etag1 is not None
        self.assertTrue(etag1.startswith('"') and etag1.endswith('"'), etag1)
        data1 = json.loads(raw)
        self.assertEqual(data1["text"], "hello\n")

        for inm in (etag1, f"W/{etag1}", f'"other", {etag1}'):
            status, hdrs, raw = raw_req("GET", q("notes.md"), headers={"If-None-Match": inm})
            self.assertEqual((status, raw, hdrs.get("ETag")), (304, b"", etag1), inm)

        # Same-byte-length edit on disk must invalidate the ETag (never miss same-tick/same-size edits).
        note.write_text("world\n")
        status, hdrs, raw = raw_req("GET", q("notes.md"), headers={"If-None-Match": etag1})
        self.assertEqual(status, 200)
        etag2 = hdrs.get("ETag")
        self.assertNotEqual(etag2, etag1)
        data2 = json.loads(raw)
        self.assertEqual(data2["text"], "world\n")
        self.assertNotEqual(data2["version"], data1["version"])

        # POST save also returns the matching ETag so the next conditional GET is an immediate 304.
        save_body = json.dumps({"path": "notes.md", "text": "saved\n", "version": data2["version"], "as": "Owner"}).encode()
        with redirect_stderr(io.StringIO()):
            status, hdrs, raw = raw_req("POST", "/file/Hermes", headers={"Content-Type": "application/json"}, body=save_body)
        self.assertEqual(status, 200, raw)
        etag3 = hdrs.get("ETag")
        self.assertIsNotNone(etag3)
        status, hdrs, raw = raw_req("GET", q("notes.md"), headers={"If-None-Match": etag3 or ""})
        self.assertEqual((status, raw), (304, b""))

        # Read-only outside file and truncated file also get ETags and 304 when unchanged.
        status, hdrs, raw = raw_req("GET", q(str(outside)))
        self.assertEqual(status, 200)
        ro_etag = hdrs.get("ETag")
        self.assertIsNotNone(ro_etag)
        self.assertNotIn("version", json.loads(raw))
        status, _, raw = raw_req("GET", q(str(outside)), headers={"If-None-Match": ro_etag or ""})
        self.assertEqual((status, raw), (304, b""))
        outside.write_text("readonly-2\n")
        status, hdrs, raw = raw_req("GET", q(str(outside)), headers={"If-None-Match": ro_etag or ""})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["text"], "readonly-2\n")
        self.assertNotEqual(hdrs.get("ETag"), ro_etag)

        status, hdrs, raw = raw_req("GET", q("big.log"))
        self.assertEqual(status, 200)
        big_etag = hdrs.get("ETag")
        self.assertIsNotNone(big_etag)
        status, _, raw = raw_req("GET", q("big.log"), headers={"If-None-Match": big_etag or ""})
        self.assertEqual((status, raw), (304, b""))
        large.write_bytes(b"x" * (FILE_MAX + 20))
        status, hdrs, raw = raw_req("GET", q("big.log"), headers={"If-None-Match": big_etag or ""})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["size"], FILE_MAX + 20)

    def test_file_save_refusals(self) -> None:
        work = self.h.work
        outside = work.parent / "elsewhere.txt"
        outside.write_bytes(b"leave me\n")
        (work / "outside-link.txt").symlink_to(outside)
        (work / "dir").mkdir()
        (work / "bytes.txt").write_bytes(b"\xff")
        (work / "large.txt").write_bytes(b"a" * (FILE_MAX + 1))
        (work / "small.txt").write_bytes(b"leave me\n")
        route = "/file/Hermes"
        version = hashlib.sha256(b"leave me\n").hexdigest()
        body = {"text": "replacement", "version": version, "as": "Owner"}
        for path in (str(outside), "outside-link.txt", "bytes.txt", "large.txt"):
            with self.subTest(preview=path):
                code, preview = http_json(self.url, "GET", route + "?" + urllib.parse.urlencode({"path": path}),
                                          token=self.token)
                self.assertEqual(code, 200)
                self.assertNotIn("version", preview)
                self.assertTrue(preview["edit_error"])
        for path, status, reason in ((str(outside), 400, "outside"), ("outside-link.txt", 400, "outside"),
                                     ("dir", 400, "not a file"), ("missing.txt", 404, "No such file"),
                                     ("bytes.txt", 400, "UTF-8"), ("large.txt", 400, "larger")):
            with self.subTest(save=path):
                code, res = http_json(self.url, "POST", route, {**body, "path": path}, token=self.token)
                self.assertEqual(code, status, res)
                self.assertIn(reason, res["error"])
        for text in ("\ud800", "a\0b", "a" * (FILE_MAX + 1)):
            with self.subTest(text_length=len(text)):
                self.assertEqual(http_json(self.url, "POST", route, {**body, "path": "small.txt", "text": text},
                                           token=self.token)[0], 400)
        self.assertEqual(outside.read_bytes(), b"leave me\n")
        self.assertEqual((work / "bytes.txt").read_bytes(), b"\xff")
        self.assertEqual((work / "large.txt").stat().st_size, FILE_MAX + 1)
        self.assertEqual((work / "small.txt").read_bytes(), b"leave me\n")
        self.assertFalse((work / "missing.txt").exists())

    def test_file_saves_compare_versions_across_member_paths(self) -> None:
        work = self.h.work
        self.h.store.add_managed_member(topic="alpha", name="Ares", cli="claude", role="developer", cwd=str(work))
        path = work / "notes.md"
        path.write_bytes(b"before\n")
        (work / "alias.md").symlink_to(path)
        version = hashlib.sha256(b"before\n").hexdigest()
        ready = threading.Barrier(2, timeout=10)

        def save(name: str, file: str) -> tuple[int, Any]:
            ready.wait()
            return http_json(self.url, "POST", f"/file/{name}",
                             {"path": file, "text": name, "version": version, "as": "Owner"}, token=self.token)

        with ThreadPoolExecutor(max_workers=2) as pool, redirect_stderr(io.StringIO()):
            hermes = pool.submit(save, "Hermes", "notes.md")
            ares = pool.submit(save, "Ares", "alias.md")
            results = sorted([hermes.result(), ares.result()], key=lambda result: result[0])
        self.assertEqual([code for code, _ in results], [200, 409], results)
        self.assertEqual(path.read_bytes(), results[0][1]["text"].encode())

    def test_file_save_rechecks_after_writing_the_temporary_file(self) -> None:
        path = self.h.work / "notes.md"
        path.write_bytes(b"initial\n")
        version = hashlib.sha256(b"initial\n").hexdigest()
        editable_path = self.bridge._editable_path
        checks = 0

        def resolve(p: Path, cwd: Path) -> Path:
            nonlocal checks
            checks += 1
            if checks == 2:
                path.write_bytes(b"agent edit during save\n")
            return editable_path(p, cwd)

        body = {"path": "notes.md", "text": "dashboard edit", "version": version, "as": "Owner"}
        with mock.patch.object(self.bridge, "_editable_path", side_effect=resolve):
            code, res = http_json(self.url, "POST", "/file/Hermes", body, token=self.token)
        self.assertEqual(code, 409, res)
        self.assertEqual(path.read_bytes(), b"agent edit during save\n")
        self.assertEqual(list(self.h.work.glob(".dasteam-save-*")), [])

    def test_file_save_under_configured_scratch_root(self) -> None:
        work = self.h.work
        scratch = work.parent / "scratch"
        plan = scratch / "Nestor-plan" / "plan.md"
        plan.parent.mkdir(parents=True)
        plan.write_bytes(b"draft\n")
        plan.chmod(0o640)
        route = "/file/Hermes"
        v0 = hashlib.sha256(b"draft\n").hexdigest()

        # Without [scratch] root configured, a directory named "scratch" is never editable.
        self.h.config.scratch_root = None
        code, preview = http_json(self.url, "GET", route + "?" + urllib.parse.urlencode({"path": str(plan)}),
                                  token=self.token)
        self.assertEqual(code, 200)
        self.assertNotIn("version", preview)
        self.assertIn("outside", preview["edit_error"])
        code, res = http_json(self.url, "POST", route, {"path": str(plan), "text": "no", "version": v0, "as": "Owner"},
                              token=self.token)
        self.assertEqual(code, 400, res)
        self.assertIn("outside", res["error"])
        self.assertEqual(plan.read_bytes(), b"draft\n")

        # Configuring [scratch] root enables editing under it (and reloads from config.toml).
        cfg_file = self.h.home / "config.toml"
        cfg_file.write_text(f'[scratch]\nroot = "{scratch}"\n', encoding="utf-8")
        os.utime(cfg_file, (time.time() + 5, time.time() + 5))
        self.bridge.reload_config()
        self.assertEqual(self.bridge.config.scratch_root, scratch)

        code, preview = http_json(self.url, "GET", route + "?" + urllib.parse.urlencode({"path": str(plan)}),
                                  token=self.token)
        self.assertEqual((code, preview.get("version")), (200, v0))
        self.assertNotIn("edit_error", preview)

        log = io.StringIO()
        with plan.open("rb") as old, redirect_stderr(log):
            owner = os.fstat(old.fileno())
            code, saved = http_json(self.url, "POST", route,
                                    {"path": str(plan), "text": "revised plan\n", "version": v0, "as": "Owner"},
                                    token=self.token)
            self.assertEqual(code, 200, saved)
            self.assertEqual(old.read(), b"draft\n")
        self.assertEqual(plan.read_bytes(), b"revised plan\n")
        self.assertEqual(stat.S_IMODE(plan.stat().st_mode), 0o640)
        self.assertEqual((plan.stat().st_uid, plan.stat().st_gid), (owner.st_uid, owner.st_gid))
        audit = json.loads(log.getvalue().strip().removeprefix("dasteam managed serve: file save "))
        self.assertEqual(audit["path"], str(plan.resolve()))

        # Stale version in scratch gets 409 and leaves the file untouched.
        code, res = http_json(self.url, "POST", route,
                              {"path": str(plan), "text": "stale", "version": v0, "as": "Owner"}, token=self.token)
        self.assertEqual(code, 409, res)
        self.assertEqual(plan.read_bytes(), b"revised plan\n")

        # Symlinks staying within scratch or cwd remain editable, including through a symlinked scratch root.
        in_scratch_link = scratch / "Nestor-plan" / "alias.md"
        in_scratch_link.symlink_to(plan)
        cwd_file = work / "in-cwd.txt"
        cwd_file.write_bytes(b"cwd\n")
        scratch_to_cwd = scratch / "to-cwd.txt"
        scratch_to_cwd.symlink_to(cwd_file)
        cwd_to_scratch = work / "to-scratch.md"
        cwd_to_scratch.symlink_to(plan)
        scratch_link = work.parent / "scratch-symlink"
        scratch_link.symlink_to(scratch)
        self.h.config.scratch_root = scratch_link
        for target_path, file_path, new_text in (
            (str(in_scratch_link), plan, "via scratch alias\n"),
            (str(scratch_to_cwd), cwd_file, "via scratch->cwd\n"),
            ("to-scratch.md", plan, "via cwd->scratch\n"),
            (str(scratch_link / "Nestor-plan" / "plan.md"), plan, "via symlinked root\n"),
        ):
            with self.subTest(path=target_path), redirect_stderr(io.StringIO()):
                code, cur = http_json(self.url, "GET", route + "?" + urllib.parse.urlencode({"path": target_path}),
                                      token=self.token)
                self.assertEqual(code, 200, cur)
                self.assertIn("version", cur)
                code, res = http_json(self.url, "POST", route,
                                      {"path": target_path, "text": new_text, "version": cur["version"], "as": "Owner"},
                                      token=self.token)
                self.assertEqual(code, 200, res)
                self.assertEqual(file_path.read_bytes(), new_text.encode())
        self.assertTrue(in_scratch_link.is_symlink())

        # A nonexistent configured scratch root must not break editing inside cwd.
        self.h.config.scratch_root = work.parent / "missing-scratch"
        code, cur = http_json(self.url, "GET", route + "?path=in-cwd.txt", token=self.token)
        self.assertEqual(code, 200, cur)
        self.assertIn("version", cur)
        with redirect_stderr(io.StringIO()):
            code, res = http_json(self.url, "POST", route,
                                  {"path": "in-cwd.txt", "text": "still editable\n", "version": cur["version"], "as": "Owner"},
                                  token=self.token)
        self.assertEqual(code, 200, res)
        self.assertEqual(cwd_file.read_bytes(), b"still editable\n")

    def test_file_save_refuses_scratch_symlink_escape_and_boundaries(self) -> None:
        work = self.h.work
        scratch = work.parent / "scratch"
        (scratch / "tree").mkdir(parents=True)
        outside = work.parent / "secret.txt"
        outside.write_bytes(b"keep secret\n")
        outside_dir = work.parent / "outside-dir"
        outside_dir.mkdir()
        outside_nested = outside_dir / "nested.txt"
        outside_nested.write_bytes(b"keep nested\n")
        sibling_prefix = work.parent / "scratch-other"
        sibling_prefix.mkdir()
        sibling_file = sibling_prefix / "other.txt"
        sibling_file.write_bytes(b"keep sibling\n")

        escape_link = scratch / "tree" / "escape.txt"
        escape_link.symlink_to(outside)
        escape_dir_link = scratch / "tree" / "escape-dir"
        escape_dir_link.symlink_to(outside_dir)
        self.h.config.scratch_root = scratch

        route = "/file/Hermes"
        for bad_path, file_path in (
            (str(escape_link), outside),
            (str(escape_dir_link / "nested.txt"), outside_nested),
            (str(scratch / ".." / "secret.txt"), outside),
            (str(sibling_file), sibling_file),
        ):
            with self.subTest(bad_path=bad_path):
                code, preview = http_json(self.url, "GET", route + "?" + urllib.parse.urlencode({"path": bad_path}),
                                          token=self.token)
                self.assertEqual(code, 200, preview)
                self.assertNotIn("version", preview)
                self.assertIn("outside", preview["edit_error"])
                self.assertIn("scratch", preview["edit_error"])
                version = hashlib.sha256(file_path.read_bytes()).hexdigest()
                code, res = http_json(self.url, "POST", route,
                                      {"path": bad_path, "text": "pwned", "version": version, "as": "Owner"},
                                      token=self.token)
                self.assertEqual(code, 400, res)
                self.assertIn("outside", res["error"])

        # Scratch root itself and a member's cwd nested inside scratch are directories, not editable files.
        dummy_v = hashlib.sha256(b"x").hexdigest()
        code, res = http_json(self.url, "POST", route,
                              {"path": str(scratch), "text": "x", "version": dummy_v, "as": "Owner"}, token=self.token)
        self.assertEqual(code, 400, res)
        self.assertIn("not a file", res["error"])

        nested_cwd = scratch / "member-cwd"
        nested_cwd.mkdir()
        self.h.store.add_managed_member(topic="alpha", name="Nested", cli="claude", role="developer", cwd=str(nested_cwd))
        code, res = http_json(self.url, "POST", "/file/Nested",
                              {"path": ".", "text": "x", "version": dummy_v, "as": "Owner"}, token=self.token)
        self.assertEqual(code, 400, res)
        self.assertIn("not a file", res["error"])

        # A symlink in scratch swapped mid-save to escape outside both roots is refused cleanly.
        legit = scratch / "tree" / "legit.txt"
        legit.write_bytes(b"ok\n")
        swap = scratch / "tree" / "swap.txt"
        swap.symlink_to(legit)
        version = hashlib.sha256(b"ok\n").hexdigest()
        editable_path = self.bridge._editable_path
        checks = 0

        def swap_on_recheck(p: Path, cwd: Path) -> Path:
            nonlocal checks
            checks += 1
            if checks == 2:
                swap.unlink()
                swap.symlink_to(outside)
            return editable_path(p, cwd)

        with mock.patch.object(self.bridge, "_editable_path", side_effect=swap_on_recheck):
            code, res = http_json(self.url, "POST", route,
                                  {"path": str(swap), "text": "escaped", "version": version, "as": "Owner"},
                                  token=self.token)
        self.assertEqual(code, 400, res)
        self.assertIn("outside", res["error"])
        self.assertEqual(legit.read_bytes(), b"ok\n")
        self.assertEqual(outside.read_bytes(), b"keep secret\n")
        self.assertEqual(outside_nested.read_bytes(), b"keep nested\n")
        self.assertEqual(sibling_file.read_bytes(), b"keep sibling\n")
        self.assertEqual(list((scratch / "tree").glob(".dasteam-save-*")), [])

    def test_a_shell_on_a_members_execution_host_is_an_ssh_login(self) -> None:
        # The `ssh` on this home's PATH is a script: it says how it was called, and fails while `down` exists.
        fake, down = self.h.bin / "ssh", self.h.out / "down"
        fake.write_text(f"""#!/bin/sh
printf 'argv:%s\\n' "$*"
if [ -e '{down}' ]; then echo 'ssh: connect to host box: refused' >&2; exit 255; fi
[ -t 0 ] && echo on-a-tty
read -r code
exit "$code"
""", encoding="utf-8")
        fake.chmod(0o755)
        self.h.config.managed = {"ssh_hosts": ["box"]}
        post = lambda path, body, token=self.token: http_json(self.url, "POST", path, body, token=token)
        code, res = post("/shells", {"host": "box"})
        self.assertEqual((code, res), (400, {"error": "no member of alpha runs on box"}))
        self.h.store.add_managed_member(topic="alpha", name="Far", cli="claude", role="developer", cwd="/w",
                                        host="box", start_token="s")
        self.assertEqual(post("/shells", {"host": "box"}, None)[0], 403)
        for bad in ("box;id", "$(id)", "-oProxyCommand=id", ""):
            code, res = post("/shells", {"host": bad})
            self.assertEqual(code, 400, res)
            self.assertIn("invalid SSH host", res["error"])
        self.assertNotIn("_shell-1", self.h.tmux.panes())

        code, res = post("/shells", {"host": "box"})
        self.assertEqual((code, res), (200, {"name": "shell-1", "number": 1, "host": "box"}), res)
        screen = lambda: self.h.tmux.screen("_shell-1") or ""
        self.wait_for("the login did not start", lambda: "on-a-tty" in screen())
        self.assertIn("argv:-t -o BatchMode=yes -o NumberOfPasswordPrompts=0 -o ServerAliveInterval=30 box\n", screen())
        # The host is in the session: what another bridge process publishes names it.
        self.bridge.publish()
        again = self.h.managed().local_state()
        self.assertEqual(again["sessions"]["_shell-1"]["host"], "box")
        self.assertNotIn("host", again["sessions"]["Hermes"])
        self.assertEqual([(s["name"], s["host"]) for s in self.mg.list(local=False)[0]["shells"]], [("shell-1", "box")])
        # The remote shell ends, with whatever status: the session goes, as a plain shell's.
        for status in ("0", "130"):
            if status != "0":
                self.assertEqual(post("/shells", {"host": "box"})[1]["name"], "shell-1")
                self.wait_for("the login did not start", lambda: "on-a-tty" in screen())
            self.h.tmux.run("send-keys", "-t", "=_shell-1:", status, "Enter")
            self.wait_for(f"the session stayed after exit {status}", lambda: "_shell-1" not in self.h.tmux.panes())
        # The connection fails: what ssh said stays to be read, nothing runs again, and the x ends it.
        down.touch()
        self.assertEqual(post("/shells", {"host": "box"})[0], 200)
        self.wait_for("the failure is not named", lambda: "Enter closes" in screen())
        time.sleep(0.5)
        self.assertEqual(screen().count("refused"), 1, screen())
        ws = self.shell_ws(1)  # smaller than the window: ssh's lines are in the card all the same
        try:
            read_until(ws, b"refused")
        finally:
            ws.close()
            ws.release()
        self.assertIn("refused", screen())
        self.h.tmux.run("send-keys", "-t", "=_shell-1:", "Enter")
        self.wait_for("Enter did not close it", lambda: "_shell-1" not in self.h.tmux.panes())
        self.assertEqual(post("/shells", {"host": "box"})[1]["name"], "shell-1")
        self.assertEqual(post("/shells/1/close", {"force": False}),
                         (200, {"name": "shell-1", "closed": True, "running": []}))
        self.assertNotIn("_shell-1", self.h.tmux.panes())

    def shell_ws(self, number: int) -> websocket.WebSocket:
        return websocket.connect(self.url, f"/shells/{number}?cols=100&rows=30", headers={"Authorization": f"Bearer {self.token}"})

    def wait_for(self, what: str, cond: Any, timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        while not cond():
            self.assertLess(time.monotonic(), deadline, what)
            time.sleep(0.05)

    def test_plain_shells_open_attach_list_and_close(self) -> None:
        # tmux's own default for a new window: a login shell of `default-shell` (here /bin/sh, so the
        # test does not depend on the user's shell and its start files).
        self.h.tmux.run("set-option", "-g", "default-shell", "/bin/sh")
        home = self.h.env["HOME"]
        self.assertEqual(http_json(self.url, "POST", "/shells", {})[0], 403)  # the bridge token, as for a member
        code, res = http_json(self.url, "POST", "/shells", {}, token=self.token)
        self.assertEqual((code, res), (200, {"name": "shell-1", "number": 1, "cwd": home}), res)
        code, res = http_json(self.url, "POST", "/shells", {}, token=self.token)
        self.assertEqual((code, res["name"]), (200, "shell-2"), res)
        self.assertIn("_shell-1", self.h.tmux.panes())

        # Its terminal: a login shell ($0 starts with "-") in the server's $HOME, attached like a member's.
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, "/shells/1")
        self.assertEqual(cm.exception.status, 403)
        ws = self.shell_ws(1)
        try:
            ws.send_binary(b'echo "X$((6*7))Y:$0:$PWD"\r')
            seen = read_until(ws, f":{home}".encode())
            self.assertRegex(seen.decode("utf-8", "replace"), r"X42Y:-[a-z]*sh:" + re.escape(home))
        finally:
            ws.close()
            ws.release()
        with self.assertRaises(websocket.WebSocketError) as cm:
            self.shell_ws(9)
        self.assertEqual(cm.exception.status, 404)

        # Not a member: apart from the members in `list` and the published state; no registration.
        self.bridge.publish()
        team = self.mg.list(local=False)[0]
        self.assertEqual([m["name"] for m in team["members"]], ["Hermes"])
        self.assertEqual([(x["name"], x["number"], x["session"]["running"]) for x in team["shells"]],
                         [("shell-1", 1, True), ("shell-2", 2, True)])
        self.assertEqual([m["name"] for m in self.h.store.list_managed_members(topic="alpha")], ["Hermes"])
        out = io.StringIO()
        with mock.patch.dict(os.environ, self.h.env, clear=True), redirect_stdout(out), \
                mock.patch("dasteam.managed.cli.Managed", lambda store, config: self.mg):
            run_cli(["--home", str(self.h.home), "managed", "list"])
        self.assertIn("  plain shells, not members: shell-1, shell-2", out.getvalue())
        self.assertNotIn("_shell", out.getvalue())

        # Closing an idle shell ends it; the next one opened takes the lowest free number again.
        code, res = http_json(self.url, "POST", "/shells/1/close", {"force": False}, token=self.token)
        self.assertEqual((code, res), (200, {"name": "shell-1", "closed": True, "running": []}), res)
        self.assertNotIn("_shell-1", self.h.tmux.panes())
        self.assertEqual(http_json(self.url, "POST", "/shells/1/close", {}, token=self.token)[0], 404)
        self.assertEqual(http_json(self.url, "POST", "/shells/2/close", {"force": "yes"}, token=self.token)[0], 400)
        self.assertEqual(http_json(self.url, "POST", "/shells/2/close", {})[0], 403)
        self.assertEqual(http_json(self.url, "POST", "/shells", {}, token=self.token)[1]["name"], "shell-1")

        # A busy shell (a program runs in it) stays, naming it, unless forced.
        self.h.tmux.run("send-keys", "-t", "=_shell-2:", "sleep 300", "Enter")
        pid = self.h.tmux.panes()["_shell-2"].pid
        self.wait_for("sleep did not start", lambda: process.children(pid))
        code, res = http_json(self.url, "POST", "/shells/2/close", {"force": False}, token=self.token)
        self.assertEqual((code, res), (200, {"name": "shell-2", "closed": False, "running": ["sleep"]}), res)
        self.assertIn("_shell-2", self.h.tmux.panes())
        code, res = http_json(self.url, "POST", "/shells/2/close", {"force": True}, token=self.token)
        self.assertEqual((code, res["closed"]), (200, True), res)
        self.assertNotIn("_shell-2", self.h.tmux.panes())

        # A shell that exits takes its session with it (no dead pane is left, unlike a member's).
        self.h.tmux.run("send-keys", "-t", "=_shell-1:", "exit", "Enter")
        self.wait_for("the exited shell's session stayed", lambda: "_shell-1" not in self.h.tmux.panes())

        # `restore` treats only members; `destroy` names an open shell as it is shown.
        http_json(self.url, "POST", "/shells", {}, token=self.token)
        res = self.mg.restore()
        self.assertEqual([m["name"] for m in res["members"]], ["Hermes"])
        self.assertIn("_shell-1", self.h.tmux.panes())
        with self.assertRaisesRegex(UsageError, r"2 session\(s\) still run: Hermes, shell-1"):
            self.mg.destroy()
        self.h.tmux.kill_server()  # the server is gone: restore recreates the members' sessions only
        self.mg.restore()
        self.assertEqual(sorted(self.h.tmux.panes()), ["Hermes"])

    def test_attach_relays_bytes_and_resizes_and_detaches_only(self) -> None:
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, "/attach/Hermes")
        self.assertEqual(cm.exception.status, 403)
        ws = websocket.connect(self.url, "/attach/hermes?cols=100&rows=30",
                               headers={"Authorization": f"Bearer {self.token}"})
        try:
            read_until(ws, b"ready-claude")
            self.assertEqual(self.h.tmux.panes()["Hermes"].attached, 1)
            ws.send_text(json.dumps({"resize": [120, 40]}))
            deadline = time.monotonic() + 10
            # The client takes the terminal's size; the window is a line shorter (tmux's status line).
            while self.h.tmux.run("list-clients", "-F", "#{client_width}x#{client_height}").stdout.strip() != "120x40":
                self.assertLess(time.monotonic(), deadline, "the window was not resized")
                time.sleep(0.05)
            ws.send_binary(b"x")  # keys reach the pane (the fake ignores them)
        finally:
            ws.close()
            ws.release()
        deadline = time.monotonic() + 10
        while self.h.tmux.panes()["Hermes"].attached:
            self.assertLess(time.monotonic(), deadline, "the client did not detach")
            time.sleep(0.05)
        self.assertFalse(self.h.tmux.panes()["Hermes"].dead)  # the member runs on

    def test_an_inactive_client_keeps_the_size_and_drops_its_resizes(self) -> None:
        # Two pages attached to one session: B idle (a browser on an unused machine), A used last.
        # A losing focus must not hand the window to B (task #5531): with `ignore-size` on A, tmux
        # sized the window by B, the only client left in its sizing.
        attach = lambda cols, rows: websocket.connect(self.url, f"/attach/hermes?cols={cols}&rows={rows}",
                                                       headers={"Authorization": f"Bearer {self.token}"})
        tmux = lambda *args: self.h.tmux.run(*args).stdout.strip()
        window = lambda: tmux("display-message", "-p", "-t", "=Hermes:", "#{window_width}x#{window_height}")
        idle = attach(80, 24)
        try:
            read_until(idle, b"ready-claude")
            used = attach(120, 40)
            try:
                read_until(used, b"ready-claude")
                used.send_binary(b"x")
                self.wait_for("the window did not take the size of the client used last",
                              lambda: window() == "120x40")
                used.send_text(json.dumps({"active": False}))
                used.send_text(json.dumps({"resize": [100, 30]}))  # an inactive client's resize is dropped
                deadline = time.monotonic() + 1.5
                while time.monotonic() < deadline:
                    self.assertEqual(window(), "120x40", "the window left the inactive client used last")
                    self.assertEqual(sorted(tmux("list-clients", "-F", "#{client_width}x#{client_height}").split()),
                                     ["120x40", "80x24"])
                    time.sleep(0.05)
                self.assertNotIn("ignore-size", tmux("list-clients", "-F", "#{client_flags}"))
                idle.send_binary(b"y")  # a client that is used takes the window, as `window-size latest` says
                self.wait_for("the window did not follow the client used last", lambda: window() == "80x24")
                used.send_text(json.dumps({"active": True}))
                used.send_text(json.dumps({"resize": [110, 36]}))
                self.wait_for("an active client's resize did not apply", lambda: window() == "110x36")
            finally:
                used.close()
                used.release()
        finally:
            idle.close()
            idle.release()

    def test_inactive_attach_does_not_resize_and_activation_clears_ignore_size(self) -> None:
        # Cause 1 (#7886): an idle page reconnecting (`active=0`) while another client is attached
        # must attach with `ignore-size` so `window-size latest` does not steal the window;
        # activating it clears `ignore-size` and applies its size (even when unchanged from attach).
        # When no other client is attached, a sole inactive client still gets its size.
        attach = lambda cols, rows, extra="": websocket.connect(
            self.url, f"/attach/hermes?cols={cols}&rows={rows}{extra}",
            headers={"Authorization": f"Bearer {self.token}"},
        )
        tmux = lambda *args: self.h.tmux.run(*args).stdout.strip()
        window = lambda: tmux("display-message", "-p", "-t", "=Hermes:", "#{window_width}x#{window_height}")
        client_flags = lambda: tmux("list-clients", "-t", "=Hermes", "-F", "#{client_flags}")

        used = attach(120, 40)
        try:
            read_until(used, b"ready-claude")
            self.wait_for("the active client did not size the window", lambda: window() == "120x40")

            idle = attach(80, 24, "&active=0")
            try:
                read_until(idle, b"ready-claude")
                self.wait_for("the inactive attach did not carry ignore-size",
                              lambda: "ignore-size" in client_flags())
                # Neither attach, inactive resize, nor automatic terminal reply bytes steal the size.
                idle.send_text(json.dumps({"active": False}))
                idle.send_text(json.dumps({"resize": [70, 20]}))
                idle.send_binary(b"z")
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline:
                    self.assertEqual(window(), "120x40", "an inactive attach resized the active window")
                    self.assertIn("ignore-size", client_flags())
                    time.sleep(0.05)

                # Another active client's later activity leaves it newer than the idle attach.
                used.send_text(json.dumps({"resize": [130, 42]}))
                self.wait_for("the active client resize did not apply", lambda: window() == "130x42")

                # Activation clears ignore-size and lets the client take the window at its current size.
                idle.send_text(json.dumps({"active": True}))
                idle.send_text(json.dumps({"resize": [80, 24]}))
                self.wait_for("activation did not clear ignore-size",
                              lambda: "ignore-size" not in client_flags())
                self.wait_for("activation did not resize the window to the client's size",
                              lambda: window() == "80x24")
                idle.send_text(json.dumps({"resize": [90, 28]}))
                self.wait_for("subsequent active resize did not apply", lambda: window() == "90x28")
            finally:
                idle.close()
                idle.release()
        finally:
            used.close()
            used.release()

        self.wait_for("clients did not detach", lambda: self.h.tmux.panes()["Hermes"].attached == 0)
        sole = attach(95, 28, "&active=0")
        try:
            read_until(sole, b"ready-claude")
            self.wait_for("a sole inactive client did not get its size", lambda: window() == "95x28")
            self.assertNotIn("ignore-size", client_flags())
        finally:
            sole.close()
            sole.release()


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestBridgeOfTwoTeams(unittest.TestCase):
    """One bridge on one port serves every managed team of the host, told apart by token and name."""

    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.teams: dict[str, Managed] = {}
        self.tokens: dict[str, str] = {}
        self.create("alpha", "Hermes")
        self.create("beta", "Odin")
        self.bridge = HostBridge(self.h.store, self.h.config, host="h1", interval_s=0.1, managed=self.h.second)
        self.server = make_server(self.bridge, "127.0.0.1:0")
        threads = [threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True),
                   threading.Thread(target=self.bridge.run_publisher, daemon=True)]
        for t in threads:
            t.start()

        def stop() -> None:
            self.bridge.stop.set()
            self.server.shutdown()
            self.server.server_close()
            for t in threads:
                t.join(10)
        self.addCleanup(stop)
        self.url = self.bridge.url or ""

    def create(self, topic: str, member: str) -> None:
        self.h.store.create_topic(topic)
        mg = self.teams[topic] = self.h.second(topic)
        self.tokens[topic] = mg.create(topic)["bridge_token"]
        mg.add(member, cli="claude", role="developer", cwd=str(self.h.work))
        self.h.wait_file(self.h.out / f"claude-{member}.argv")

    def sessions(self, topic: str, path: str = "/state") -> tuple[int, list[str] | None]:
        code, res = http_json(self.url, "GET", path, token=self.tokens[topic])
        return code, sorted(res["sessions"]) if code == 200 else None

    def until(self, what: str, done: Any) -> None:
        deadline = time.monotonic() + 15
        while not done():
            self.assertLess(time.monotonic(), deadline, what)
            time.sleep(0.05)

    def test_one_address_for_every_team_and_each_request_for_one(self) -> None:
        self.assertEqual([t["bridge_url"] for t in self.h.store.list_managed_teams()], [self.url] * 2)
        self.assertEqual(self.sessions("alpha"), (200, ["Hermes"]))
        self.assertEqual(self.sessions("beta", "/state?team=beta"), (200, ["Odin"]))
        self.assertEqual(self.sessions("beta", "/state?team=alpha"), (403, None))  # a token is one team's
        self.assertEqual(http_json(self.url, "GET", "/state?team=alpha")[0], 403)
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, "/attach/Hermes?team=beta", headers={"Authorization": f"Bearer {self.tokens['beta']}"})
        self.assertEqual(cm.exception.status, 404)
        code, res = http_json(self.url, "POST", "/control/Hermes?team=beta", {"action": "stop"}, token=self.tokens["beta"])
        self.assertEqual(code, 400, res)
        code, res = http_json(self.url, "POST", "/control/Odin?team=beta", {"action": "stop"}, token=self.tokens["beta"])
        self.assertEqual((code, res["stopped"]), (200, True))
        self.assertTrue(self.teams["beta"].tmux.panes()["Odin"].dead)
        self.assertFalse(self.teams["alpha"].tmux.panes()["Hermes"].dead)

    def test_state_is_published_per_team_and_the_dashboard_reaches_each(self) -> None:
        dash = Dashboard(self.h.store, self.h.config)

        def shown() -> dict[str, list[str]]:
            return {t["topic"]: [m["name"] for m in t["members"] if (m["session"] or {}).get("running")]
                    for t in dash.managed_teams()}
        self.until("both teams' states were not published", lambda: shown() == {"alpha": ["Hermes"], "beta": ["Odin"]})
        for topic, name in (("alpha", "Hermes"), ("beta", "Odin")):
            code, res = dash.bridge_call(topic, "/state", None, timeout=10)
            self.assertEqual((code, sorted(res["sessions"])), (200, [name]))
        self.assertEqual(dash.bridge_path("a.b", "/dirs?path=x"), "/dirs?path=x&team=a.b")
        # One team's server ends: the other's state goes on.
        self.teams["alpha"].tmux.kill_server()
        self.until("alpha's end was not published", lambda: shown() == {"alpha": [], "beta": ["Odin"]})

    def test_a_team_made_or_destroyed_meanwhile_is_served_or_dropped(self) -> None:
        self.create("gamma", "Ra")
        self.until("gamma is not served", lambda: self.sessions("gamma")[0] == 200)
        self.assertEqual(self.h.store.managed_team(topic="gamma")["bridge_url"], self.url)
        self.teams["alpha"].destroy(force=True)
        self.until("alpha is still served", lambda: self.sessions("alpha")[0] == 403)
        self.assertEqual((self.sessions("beta"), self.sessions("gamma")), ((200, ["Odin"]), (200, ["Ra"])))


class TestDaemonRoles(unittest.TestCase):
    def test_bridge_runs_by_default_only_on_the_managed_team_host(self) -> None:
        self.enterContext(mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dev2"}))
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            cfg = load_config(home=home, allow_unsafe_fs=True)
            c = roles.Control(cfg, "default")
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            store.create_topic("other")
            store.create_managed_team(host="other-host", topic="other", socket="dasteam", bridge_token="token")
            self.assertFalse(c.bridges_here())
            cfg.managed["enabled"] = True  # existing config still requires a registered local team
            self.assertEqual(roles.ROLES["managed"].refusal(c), "managed: no managed team on dev2")
            with self.assertRaisesRegex(UsageError, "managed runs inside `serve`: use `dasteam up serve`"):
                c.up("managed")

            cfg.managed.clear()
            store.create_topic("alpha")
            cfg.machine.name = "allegro"  # shared by every container: a team keyed by it is not here
            store.create_managed_team(host="allegro", topic="alpha", socket="dasteam", bridge_token="token")
            self.assertFalse(c.bridges_here())
            store.rehost_managed_team(old="allegro", host="dev2")
            self.assertTrue(c.bridges_here())
            self.assertEqual(c.lock_path("managed").name, "managed-dev2.lock")
            self.assertTrue(roles.ROLES["managed"].wanted(c))  # `serve` runs the bridge here
            with (mock.patch("dasteam.cli.load_config", return_value=cfg),
                  mock.patch.object(roles.Control, "up", return_value=0) as up):
                self.assertEqual(run_cli(["up"]), 0)
                self.assertIn(mock.call("serve"), up.call_args_list)
                self.assertNotIn(mock.call("managed"), up.call_args_list)
                cfg.managed["enabled"] = False
                self.assertFalse(roles.ROLES["managed"].wanted(c))

    def test_bridge_listen_defaults_to_separate_port_and_keeps_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            cfg = load_config(home=home, allow_unsafe_fs=True)
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            with mock.patch("dasteam.managed.cli.serve_bridge", return_value=0) as serve:
                args = mock.Mock(managed_cmd="serve", listen=None)
                self.assertEqual(run_managed(args, store, cfg), 0)
                serve.assert_called_once_with(store, cfg, "127.0.0.1:8767")
                self.assertNotEqual(roles.Control(cfg, "default").listen(), "127.0.0.1:8767")

                cfg.managed["listen"] = "100.64.0.1:9000"
                self.assertEqual(run_managed(args, store, cfg), 0)
                serve.assert_called_with(store, cfg, "100.64.0.1:9000")
                args.listen = "127.0.0.1:9001"
                self.assertEqual(run_managed(args, store, cfg), 0)
                serve.assert_called_with(store, cfg, "127.0.0.1:9001")

    def _serve_listen(self, managed: dict[str, Any]) -> tuple[int, str | None, str]:
        """`dasteam managed serve` on host dev2 with `managed` as `[managed]`: its exit status,
        the address it serves on (None: it did not start) and what it printed on stderr."""
        with tempfile.TemporaryDirectory() as d:
            cfg = load_config(home=Path(d), allow_unsafe_fs=True)
            cfg.managed.update(managed)
            store = LocalStore(cfg)
            err = io.StringIO()
            try:
                with (mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "dev2"}),
                      mock.patch("dasteam.managed.cli.serve_bridge", return_value=0) as serve, redirect_stderr(err)):
                    status = run_managed(mock.Mock(managed_cmd="serve", listen=None), store, cfg)
            finally:
                store.close()
            return status, (serve.call_args.args[2] if serve.called else None), err.getvalue()

    def test_bridge_listen_host_entry_wins(self) -> None:
        self.assertEqual(self._serve_listen({"listen": "100.64.0.1:9000",
                                             "hosts": {"dev2": {"listen": "192.168.215.4:8767"}}}),
                         (0, "192.168.215.4:8767", ""))

    def test_bridge_listen_falls_back_without_host_entry(self) -> None:
        self.assertEqual(self._serve_listen({"listen": "100.64.0.1:9000", "hosts": {"dev2": {"listen": "9100"}}}),
                         (0, "9100", ""))
        self.assertEqual(self._serve_listen({"listen": "100.64.0.1:9000", "hosts": {"dev2": {}}}),
                         (0, "100.64.0.1:9000", ""))
        self.assertEqual(self._serve_listen({"hosts": {"dev2": {}}}), (0, "127.0.0.1:8767", ""))

    def test_bridge_listen_ignores_other_hosts(self) -> None:
        self.assertEqual(self._serve_listen({"listen": "100.64.0.1:9000",
                                             "hosts": {"dev2": {"listen": "192.168.215.4:8767"},
                                                       "dev1": {"listen": "192.168.215.5:8767"}}}),
                         (0, "192.168.215.4:8767", ""))
        # Another host's entry, even one this host could not use, is not read.
        self.assertEqual(self._serve_listen({"listen": "100.64.0.1:9000", "hosts": {"dev1": {"listen": "nonsense"}}}),
                         (0, "100.64.0.1:9000", ""))

    def test_bridge_listen_bad_host_entry_is_config_error(self) -> None:
        status, listen, err = self._serve_listen({"listen": "100.64.0.1:9000", "hosts": {"dev2": {"listen": "nonsense"}}})
        self.assertEqual((status, listen), (EX_USAGE, None))
        self.assertIn("[managed.hosts.dev2] listen takes PORT or HOST:PORT, not 'nonsense'", err)
        status, listen, err = self._serve_listen({"hosts": {"dev2": "192.168.215.4:8767"}})
        self.assertEqual((status, listen), (EX_USAGE, None))
        self.assertIn("[managed.hosts.dev2] must be a table", err)

    def test_bridge_listen_host_entry_never_on_all_interfaces(self) -> None:
        for spec in ("0.0.0.0:8767", ":8767", "[::]:8767"):
            status, listen, err = self._serve_listen({"listen": "100.64.0.1:9000", "hosts": {"dev2": {"listen": spec}}})
            self.assertEqual((status, listen), (EX_USAGE, None), spec)
            self.assertIn("[managed.hosts.dev2] listen: the bridge listens on localhost or one address", err)


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestDashboardRelay(unittest.TestCase):
    """The page talks to its dashboard only, which relays terminals and controls to the bridge."""

    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.h.store.create_topic("alpha")
        self.mg = self.h.managed()
        self.mg.create("alpha", "Hello {name}")
        self.mg.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work))
        self.h.wait_file(self.h.out / "claude-Hermes.argv")
        self.bridge = Bridge(self.h.store, self.h.config, managed=self.mg)
        self.servers = [make_server(self.bridge, "127.0.0.1:0")]
        self.dash = Dashboard(self.h.store, self.h.config)
        self.servers.append(ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash, frozenset(LOCAL_HOSTS))))
        for srv in self.servers:
            srv.daemon_threads = True
            t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
            t.start()
            self.addCleanup(lambda srv=srv, t=t: (srv.shutdown(), srv.server_close(), t.join(5)))
        self.url = f"http://127.0.0.1:{self.servers[1].server_address[1]}"
        self.origin = {"Origin": self.url}

    def test_file_save_checks_dashboard_auth_and_uses_configured_actor(self) -> None:
        path = self.h.work / "notes.md"
        path.write_bytes(b"initial\n")
        self.h.store.add_managed_member(topic="alpha", name="Remote", cli="claude", role="developer",
                                        cwd=str(self.h.work))
        route = "/term/alpha/Remote/file"
        host, port = self.url.removeprefix("http://").split(":")

        def request(method: str, url: str, *, body: bytes | None = None,
                    token: str | None = None, origin: str | None = None) -> tuple[int, Any]:
            headers = {"Content-Type": "application/json"}
            if token is not None:
                headers["X-Dasteam-Token"] = token
            if origin is not None:
                headers["Origin"] = origin
            conn = http.client.HTTPConnection(host, int(port), timeout=30)
            try:
                conn.request(method, url, body=body, headers=headers)
                res = conn.getresponse()
                return res.status, json.loads(res.read())
            finally:
                conn.close()

        token = self.dash.token
        self.dash.ui["as"] = None
        code, preview = request("GET", route + "?path=notes.md", token=token)
        self.assertEqual((code, preview["text"]), (200, "initial\n"))
        self.assertNotIn("version", preview)
        self.assertIn("[web] as", preview["edit_error"])
        self.dash.ui["as"] = "Owner"
        code, original = request("GET", route + "?path=notes.md", token=token)
        self.assertEqual(code, 200, original)
        # JSON escaping makes this wire body over 3 MiB, even though the file is exactly 1 MiB.
        text = "é" * (FILE_MAX // 2)
        body = json.dumps({"path": "notes.md", "text": text, "version": original["version"],
                           "as": "Forged"}).encode()
        small = json.dumps({"path": "notes.md", "text": "edit", "version": original["version"]}).encode()
        self.assertEqual(request("POST", route, body=small, origin=self.url)[0], 403)
        self.assertEqual(request("POST", route, body=small, token=token, origin="http://evil.example")[0], 403)
        self.assertEqual(path.read_bytes(), b"initial\n")
        log = io.StringIO()
        with redirect_stderr(log):
            code, saved = request("POST", route, body=body, token=token, origin=self.url)
        self.assertEqual(code, 200)
        self.assertEqual(saved["size"], FILE_MAX)
        self.assertEqual(path.read_bytes(), text.encode())
        self.assertIn('"as": "Owner"', log.getvalue())
        self.assertNotIn("Forged", log.getvalue())
        code, res = request("POST", route, body=small, token=token, origin=self.url)
        self.assertEqual(code, 409, res)
        self.assertIn("changed since", res["error"])

    def test_file_conditional_get_proxied_through_dashboard(self) -> None:
        note = self.h.work / "auto.md"
        note.write_text("# v1\n")
        host, port = self.url.removeprefix("http://").split(":")
        route = "/term/alpha/Hermes/file?path=auto.md"

        def raw_req(method: str, path: str, *, headers: dict[str, str] | None = None,
                    body: bytes | None = None) -> tuple[int, http.client.HTTPMessage, bytes]:
            hdrs = {"X-Dasteam-Token": self.dash.token, **(headers or {})}
            conn = http.client.HTTPConnection(host, int(port), timeout=30)
            try:
                conn.request(method, path, body=body, headers=hdrs)
                resp = conn.getresponse()
                return resp.status, resp.headers, resp.read()
            finally:
                conn.close()

        # With [web] as unset: gets read-only ETag, returns 304 with empty body when unchanged.
        self.dash.ui["as"] = None
        status, hdrs, raw = raw_req("GET", route)
        self.assertEqual(status, 200)
        ro_etag = hdrs.get("ETag")
        self.assertIsNotNone(ro_etag)
        ro_data = json.loads(raw)
        self.assertNotIn("version", ro_data)
        self.assertIn("[web] as", ro_data["edit_error"])
        status, hdrs, raw = raw_req("GET", route, headers={"If-None-Match": ro_etag or ""})
        self.assertEqual((status, raw, hdrs.get("ETag")), (304, b"", ro_etag))

        # Enabling [web] as invalidates the read-only ETag so the viewer gets `version`.
        self.dash.ui["as"] = "Owner"
        status, hdrs, raw = raw_req("GET", route, headers={"If-None-Match": ro_etag or ""})
        self.assertEqual(status, 200)
        rw_etag = hdrs.get("ETag")
        self.assertIsNotNone(rw_etag)
        self.assertNotEqual(rw_etag, ro_etag)
        rw_data = json.loads(raw)
        self.assertIn("version", rw_data)
        self.assertEqual(rw_data["text"], "# v1\n")

        # Unchanged conditional GET returns 304 with zero bytes.
        status, hdrs, raw = raw_req("GET", route, headers={"If-None-Match": rw_etag or ""})
        self.assertEqual((status, raw, hdrs.get("ETag")), (304, b"", rw_etag))

        # Disk change returns 200 with updated text and new ETag.
        note.write_text("# v2\n")
        status, hdrs, raw = raw_req("GET", route, headers={"If-None-Match": rw_etag or ""})
        self.assertEqual(status, 200)
        rw_etag2 = hdrs.get("ETag")
        self.assertNotEqual(rw_etag2, rw_etag)
        rw_data2 = json.loads(raw)
        self.assertEqual(rw_data2["text"], "# v2\n")

        # Saving through the dashboard returns the updated ETag for immediate 304 on next poll.
        save_body = json.dumps({"path": "auto.md", "text": "# v3\n", "version": rw_data2["version"]}).encode()
        with redirect_stderr(io.StringIO()):
            status, hdrs, raw = raw_req("POST", "/term/alpha/Hermes/file",
                                        headers={"Content-Type": "application/json", **self.origin}, body=save_body)
        self.assertEqual(status, 200, raw)
        saved_etag = hdrs.get("ETag")
        self.assertIsNotNone(saved_etag)
        status, _, raw = raw_req("GET", route, headers={"If-None-Match": saved_etag or ""})
        self.assertEqual((status, raw), (304, b""))

        # Unsetting [web] as invalidates the writable ETag.
        self.dash.ui["as"] = None
        status, hdrs, raw = raw_req("GET", route, headers={"If-None-Match": saved_etag or ""})
        self.assertEqual(status, 200)
        self.assertNotIn("version", json.loads(raw))
        self.assertNotEqual(hdrs.get("ETag"), saved_etag)

    def test_static_snapshot_terminal_and_controls(self) -> None:
        host, port = self.url.removeprefix("http://").split(":")
        conn = http.client.HTTPConnection(host, int(port), timeout=10)
        conn.request("GET", "/static/xterm.js")
        resp = conn.getresponse()
        self.assertEqual((resp.status, resp.getheader("Content-Type")), (200, "text/javascript; charset=utf-8"))
        self.assertGreater(len(resp.read()), 100000)
        conn.close()

        self.bridge.publish()
        teams = self.dash.managed_teams()
        self.assertEqual((teams[0]["topic"], teams[0]["prompt_template"]), ("alpha", "Hello {name}"))
        self.assertEqual((teams[0]["clis"], teams[0]["proxy_clis"], teams[0]["proxies"]),
                         (["claude", "codex", "agy", "grok"], ["claude", "codex", "agy"], ["prod", "staging"]))
        self.assertTrue(teams[0]["members"][0]["session"]["running"])

        path = f"/term/alpha/Hermes?token={self.dash.token}&cols=90&rows=20"
        with self.assertRaises(websocket.WebSocketError) as cm:  # no Origin: refused
            websocket.connect(self.url, path)
        self.assertEqual(cm.exception.status, 403)
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, path, headers={"Origin": "http://evil.example"})
        self.assertEqual(cm.exception.status, 403)
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, "/term/alpha/Hermes?token=stale", headers=self.origin)
        self.assertEqual(cm.exception.status, 403)
        ws = websocket.connect(self.url, path, headers=self.origin)
        try:
            read_until(ws, b"ready-claude")
        finally:
            ws.close()
            ws.release()

        def post(path: str, body: Any, token: str | None) -> tuple[int, Any]:
            c = http.client.HTTPConnection(host, int(port), timeout=30)
            try:
                hdrs = {"Content-Type": "application/json", **self.origin}
                if token:
                    hdrs["X-Dasteam-Token"] = token
                c.request("POST", path, body=json.dumps(body).encode(), headers=hdrs)
                r = c.getresponse()
                return r.status, json.loads(r.read())
            finally:
                c.close()

        self.assertEqual(post("/term/alpha/Hermes/control", {"action": "stop"}, None)[0], 403)
        code, res = post("/term/alpha/Hermes/control", {"action": "stop"}, self.dash.token)
        self.assertEqual((code, res.get("stopped")), (200, True), res)
        self.assertTrue(self.h.tmux.panes()["Hermes"].dead)
        code, res = post("/term/alpha/Hermes/control", {"action": "explode"}, self.dash.token)
        self.assertEqual(code, 400)
        code, res = post("/term/alpha/Hermes/control", {"action": "reset"}, self.dash.token)  # the card's Reset
        self.assertEqual((code, res.get("started")), (200, True), res)
        code, res = post("/term/alpha/add", {"name": "Ares", "cli": "codex", "role": "developer", "cwd": str(self.h.work)},
                         self.dash.token)
        self.assertEqual((code, res.get("name")), (200, "Ares"), res)
        self.assertEqual(cli_args(self.h.wait_file(self.h.out / "codex-Ares.argv")),
                         [*remote(self.h.env["HOME"]), "--no-alt-screen", "Hello Ares"])
        code, res = post("/term/beta/add", {"name": "X", "cli": "codex", "role": "developer", "cwd": "/"}, self.dash.token)
        self.assertEqual(code, 404)

        # A file a terminal names, read by the bridge (the page's token, as for a control).
        (self.h.work / "notes.md").write_text("# hi\n")

        def get_file(topic: str, path: str, token: str | None) -> tuple[int, Any]:
            c = http.client.HTTPConnection(host, int(port), timeout=30)
            try:
                c.request("GET", f"/term/{topic}/Hermes/file?" + urllib.parse.urlencode({"path": path}),
                          headers={"X-Dasteam-Token": token} if token else {})
                r = c.getresponse()
                return r.status, json.loads(r.read())
            finally:
                c.close()

        self.assertEqual(get_file("alpha", "notes.md", None)[0], 403)
        self.assertEqual(get_file("alpha", "notes.md", "stale")[0], 403)
        code, res = get_file("alpha", "notes.md", self.dash.token)
        self.assertEqual((code, res.get("text")), (200, "# hi\n"), res)
        self.assertEqual(get_file("alpha", "missing.md", self.dash.token)[0], 404)
        self.assertEqual(get_file("beta", "notes.md", self.dash.token)[0], 404)
        c = http.client.HTTPConnection(host, int(port), timeout=30)
        c.request("GET", "/term/alpha/Hermes/list", headers={"X-Dasteam-Token": self.dash.token})
        r = c.getresponse()
        listed = json.loads(r.read())
        c.close()
        self.assertEqual(r.status, 200, listed)
        self.assertIn("notes.md", [e["name"] for e in listed["entries"]])
        # An image goes by `?token=` (an <img> sends no header).
        (self.h.work / "pic.png").write_bytes(b"\x89PNG\r\n")
        for token, want in ((self.dash.token, 200), ("stale", 403)):
            c = http.client.HTTPConnection(host, int(port), timeout=30)
            c.request("GET", "/term/alpha/Hermes/raw?" + urllib.parse.urlencode({"path": "pic.png", "token": token}))
            r = c.getresponse()
            body = r.read()
            self.assertEqual(r.status, want, body)
            if want == 200:
                self.assertEqual((r.getheader("Content-Type"), body), ("image/png", b"\x89PNG\r\n"))
                self.assertIn("sandbox", r.getheader("Content-Security-Policy"))
            c.close()

    def test_plain_shells_through_the_guarded_routes(self) -> None:
        self.h.tmux.run("set-option", "-g", "default-shell", "/bin/sh")
        host, port = self.url.removeprefix("http://").split(":")

        def post(path: str, body: Any, token: str | None, origin: dict[str, str] | None = None) -> tuple[int, Any]:
            c = http.client.HTTPConnection(host, int(port), timeout=30)
            try:
                hdrs = {"Content-Type": "application/json", **(self.origin if origin is None else origin)}
                if token:
                    hdrs["X-Dasteam-Token"] = token
                c.request("POST", path, body=json.dumps(body).encode(), headers=hdrs)
                r = c.getresponse()
                return r.status, json.loads(r.read())
            finally:
                c.close()

        # Opening: the page's token and origin, as for a member's control.
        self.assertEqual(post("/term/alpha/shells", {}, None)[0], 403)
        self.assertEqual(post("/term/alpha/shells", {}, "stale")[0], 403)
        self.assertEqual(post("/term/alpha/shells", {}, self.dash.token, {"Origin": "http://evil.example"})[0], 403)
        self.assertNotIn("_shell-1", self.h.tmux.panes())
        code, res = post("/term/alpha/shells", {}, self.dash.token)
        self.assertEqual((code, res.get("name")), (200, "shell-1"), res)
        self.assertEqual(post("/term/beta/shells", {}, self.dash.token)[0], 404)
        self.bridge.publish()
        team = self.dash.managed_teams()[0]
        self.assertEqual(([m["name"] for m in team["members"]], [x["name"] for x in team["shells"]]), (["Hermes"], ["shell-1"]))

        # A host is passed on to the bridge, which checks it; the page's token is asked for alike.
        self.assertEqual(post("/term/alpha/shells", {"host": "box"}, None)[0], 403)
        code, res = post("/term/alpha/shells", {"host": "box", "argv": ["id"]}, self.dash.token)
        self.assertEqual((code, res), (400, {"error": "'box' is not a configured SSH host for alpha"}))
        self.assertNotIn("_shell-2", self.h.tmux.panes())

        # Its terminal: refused without the Origin or the token, as a member's.
        path = f"/term/alpha/shells/1?token={self.dash.token}&cols=90&rows=20"
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, path)
        self.assertEqual(cm.exception.status, 403)
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, "/term/alpha/shells/1?token=stale", headers=self.origin)
        self.assertEqual(cm.exception.status, 403)
        with self.assertRaises(websocket.WebSocketError) as cm:
            websocket.connect(self.url, f"/term/alpha/shells/7?token={self.dash.token}", headers=self.origin)
        self.assertEqual(cm.exception.status, 404)
        ws = websocket.connect(self.url, path, headers=self.origin)
        try:
            ws.send_binary(b'echo "X$((6*7))Y"\r')
            read_until(ws, b"X42Y")
        finally:
            ws.close()
            ws.release()

        # Closing: guarded alike; a busy shell is named, then ended when forced.
        self.h.tmux.run("send-keys", "-t", "=_shell-1:", "sleep 300", "Enter")
        pid = self.h.tmux.panes()["_shell-1"].pid
        deadline = time.monotonic() + 15
        while not process.children(pid):
            self.assertLess(time.monotonic(), deadline, "sleep did not start")
            time.sleep(0.05)
        self.assertEqual(post("/term/alpha/shells/1/close", {"force": True}, None)[0], 403)
        code, res = post("/term/alpha/shells/1/close", {"force": False}, self.dash.token)
        self.assertEqual((code, res.get("closed"), res.get("running")), (200, False, ["sleep"]), res)
        self.assertEqual(post("/term/alpha/shells/1/close", {"force": 1}, self.dash.token)[0], 400)
        code, res = post("/term/alpha/shells/1/close", {"force": True}, self.dash.token)
        self.assertEqual((code, res.get("closed")), (200, True), res)
        self.assertNotIn("_shell-1", self.h.tmux.panes())

    def test_dashboard_forwards_inactive_attach(self) -> None:
        tmux = lambda *args: self.h.tmux.run(*args).stdout.strip()
        window = lambda: tmux("display-message", "-p", "-t", "=Hermes:", "#{window_width}x#{window_height}")
        client_flags = lambda: tmux("list-clients", "-t", "=Hermes", "-F", "#{client_flags}")

        def wait_for(what: str, cond: Any, timeout: float = 15.0) -> None:
            deadline = time.monotonic() + timeout
            while not cond():
                self.assertLess(time.monotonic(), deadline, what)
                time.sleep(0.05)

        active = websocket.connect(
            self.url, f"/term/alpha/Hermes?token={self.dash.token}&cols=120&rows=40", headers=self.origin,
        )
        try:
            read_until(active, b"ready-claude")
            wait_for("the active proxy client did not size the window", lambda: window() == "120x40")
            idle = websocket.connect(
                self.url, f"/term/alpha/Hermes?token={self.dash.token}&cols=80&rows=24&active=0", headers=self.origin,
            )
            try:
                read_until(idle, b"ready-claude")
                wait_for("dashboard did not forward active=0 to bridge",
                         lambda: "ignore-size" in client_flags())
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline:
                    self.assertEqual(window(), "120x40", "proxied inactive attach resized the window")
                    time.sleep(0.05)
                idle.send_text(json.dumps({"active": True}))
                idle.send_text(json.dumps({"resize": [80, 24]}))
                wait_for("proxied activation did not resize the window", lambda: window() == "80x24")
                self.assertNotIn("ignore-size", client_flags())
            finally:
                idle.close()
                idle.release()
        finally:
            active.close()
            active.release()

    def test_send_in_copy_mode_reaches_program(self) -> None:
        self.h.tmux.run("set-option", "-g", "default-shell", "/bin/sh")
        tmux = lambda *args: self.h.tmux.run(*args).stdout.strip()
        in_mode = lambda s: tmux("display-message", "-p", "-t", f"={s}:", "#{pane_in_mode}")

        def wait_for(what: str, cond: Any, timeout: float = 15.0) -> None:
            deadline = time.monotonic() + timeout
            while not cond():
                self.assertLess(time.monotonic(), deadline, what)
                time.sleep(0.05)

        import urllib.request
        req = urllib.request.Request(
            f"{self.url}/term/alpha/shells", method="POST",
            data=b"{}", headers={"Content-Type": "application/json", "X-Dasteam-Token": self.dash.token, **self.origin},
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            shell = json.loads(r.read())
        sess = f"_{shell['name']}"
        path = f"/term/alpha/shells/{shell['number']}?token={self.dash.token}&cols=100&rows=30"
        ws = websocket.connect(self.url, path, headers=self.origin)
        try:
            # Bridge reports {"alternate_on": false} on attach for an inline shell pane.
            seen_alt = None
            for _ in range(20):
                msg = ws.recv()
                self.assertIsNotNone(msg)
                op, payload = msg
                if op == websocket.OP_TEXT and payload.startswith(b"{"):
                    ctl = json.loads(payload)
                    if "alternate_on" in ctl:
                        seen_alt = ctl["alternate_on"]
                        break
            self.assertIs(seen_alt, False)
            # Generate enough lines so scrollback exists.
            ws.send_binary(b'seq 1 120; echo "SCROLL_$((6*7))_END"\r')
            read_until(ws, b"SCROLL_42_END")
            # Scroll up via WebSocket JSON control message -> enters copy-mode -e.
            ws.send_text(json.dumps({"scroll": -5}))
            wait_for("scroll did not enter copy mode", lambda: in_mode(sess) == "1")
            # Sending input while in copy mode must leave copy mode first and reach the shell.
            ws.send_binary(b'echo "IN_PROG_$((20+22))"\r')
            wait_for("binary input did not leave copy mode", lambda: in_mode(sess) == "0")
            read_until(ws, b"IN_PROG_42")
        finally:
            ws.close()
            ws.release()
            self.h.tmux.kill_session(sess)


class TestOlderDaemon(unittest.TestCase):
    """A store daemon older than its clients (not yet restarted after an update)."""

    def test_remote_store_names_an_unknown_method_of_old_and_new_daemons(self) -> None:
        answers = [{"error": "method not allowed: managed_team"},  # daemons before 2026-12-14
                   {"error": "method not allowed: managed_team (this daemon has no such method)", "error_type": "usage"}]

        class Old(BaseHTTPRequestHandler):
            def log_message(self, *a: Any) -> None:
                pass

            def do_POST(self) -> None:  # noqa: N802
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                body = json.dumps(answers.pop(0)).encode()
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), Old)
        t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as d:
                url = f"http://127.0.0.1:{srv.server_address[1]}"
                rs = RemoteStore(load_config(home=Path(d), allow_unsafe_fs=True), url)
                for _ in range(2):
                    with self.assertRaisesRegex(UnknownMethod, "method not allowed: managed_team"):
                        rs.managed_team(topic="alpha")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(5)

    def test_dashboard_snapshot_without_managed_teams(self) -> None:
        class Stub:
            def __getattr__(self, name: str) -> Any:
                if "managed" in name:
                    def missing(**kw: Any) -> Any:
                        raise UnknownMethod(f"method not allowed: {name}")
                    return missing
                raise AttributeError(name)

        with tempfile.TemporaryDirectory() as d:
            dash = Dashboard(Stub(), load_config(home=Path(d), allow_unsafe_fs=True))  # type: ignore[arg-type]
            self.assertEqual(dash.managed_teams(), [])


if __name__ == "__main__":
    unittest.main()
