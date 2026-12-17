"""Managed teams (docs/managed.md): the store's registrations, the first prompt, the CLI command
lines, join enforcement, and the commands against a real tmux on a private socket."""

from __future__ import annotations

import io
import json
import os
import shutil
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters.launch import adapter
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.managed.team import DEFAULT_PROMPT, MANAGED_ENV, Managed, fill_prompt, join_refusal
from dasteam.managed.tmux import Tmux
from dasteam.store.db import LocalStore
from dasteam.util import Conflict, NotFound, UsageError

ROOT = Path(__file__).resolve().parents[1]
HAS_TMUX = shutil.which("tmux") is not None

# A stand-in agent CLI: records its arguments and environment, then idles until it is told to exit.
FAKE_CLI = """#!/bin/sh
out="$FAKE_OUT/$(basename "$0")-${DASTEAM_MANAGED##*/}"
{ printf '%s\\n' "$@"; } > "$out.argv.tmp" && mv "$out.argv.tmp" "$out.argv"
env > "$out.env"
echo "fake $(basename "$0") ready"
trap 'echo bye; exit 0' HUP
while :; do sleep 1; done
"""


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
        for cli in ("claude", "codex"):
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

    def managed(self, host: str = "h1", env: dict[str, str] | None = None) -> Managed:
        return Managed(self.store, self.config, tmux=self.tmux, host=host, env=env or self.env)

    def wait_file(self, path: Path, timeout: float = 15.0) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if path.exists():
                return path.read_text()
            time.sleep(0.05)
        raise AssertionError(f"{path.name} did not appear; panes: {self.tmux.panes()}")

    def close(self) -> None:
        self.tmux.kill_server()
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

    def test_one_team_per_host_and_one_host_per_topic(self) -> None:
        self.store.create_managed_team(host="h1", topic="alpha", socket="dasteam", bridge_token="t")
        with self.assertRaisesRegex(Conflict, "h1 already has a managed team: alpha"):
            self.store.create_managed_team(host="h1", topic="beta", socket="dasteam", bridge_token="t")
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


class TestPromptAndLaunch(unittest.TestCase):
    def test_template_fills_only_its_placeholders(self) -> None:
        values = {"name": "Hermes", "role": "developer", "team": "alpha", "host": "h1", "cwd": "/w"}
        self.assertEqual(fill_prompt("{name}@{host} in {team} {cwd} as {role}; {other} {\"a\": 1}", values),
                         "Hermes@h1 in alpha /w as developer; {other} {\"a\": 1}")
        self.assertIn("msg join --as Hermes --topic alpha --role developer", fill_prompt(DEFAULT_PROMPT, values))

    def test_launch_argv(self) -> None:
        claude, codex = adapter("claude"), adapter("codex")
        self.assertEqual(claude.launch_argv("hi", None, model="opus", args=["--x"]), ["claude", "--model", "opus", "--x", "hi"])
        self.assertEqual(claude.launch_argv("hi", "S1", model="opus"), ["claude", "--resume", "S1", "--model", "opus"])
        self.assertEqual(codex.launch_argv("hi", None), ["codex", "hi"])
        self.assertEqual(codex.launch_argv("hi", "T1", model="m"), ["codex", "resume", "--model", "m", "T1"])
        self.assertEqual(codex.resume_id({"session_id": "S", "thread_id": "T"}), "T")
        self.assertEqual(claude.resume_id({"session_id": "S", "thread_id": None}), "S")
        self.assertIsNone(claude.resume_id({"session_id": "local-123"}))
        self.assertEqual(adapter("agy").launch_argv("hi", None), ["agy", "--prompt-interactive", "hi"])


@unittest.skipUnless(HAS_TMUX, "needs tmux")
class TestManagedTmux(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.h.store.create_topic("alpha")
        self.mg = self.h.managed()

    def add(self, name: str, cli: str = "claude", **kw: Any) -> dict[str, Any]:
        return self.mg.add(name, cli=cli, role=kw.pop("role", "developer"), cwd=str(self.h.work), **kw)

    def test_create_add_list_attach_remove_destroy(self) -> None:
        team = self.mg.create("alpha", "You are {name} ({role}) of {team} on {host} in {cwd}.")
        self.assertTrue(team["server_started"])
        self.assertTrue(self.h.tmux.running())
        self.assertEqual(self.h.tmux.run("show", "-wgv", "remain-on-exit").stdout.strip(), "on")
        with self.assertRaisesRegex(Conflict, "already has a managed team"):
            self.mg.create("alpha")
        self.add("Hermes", model="opus", args=["--flag"])
        self.add("Ares", cli="codex", prompt="Only for Ares")
        argv = self.h.wait_file(self.h.out / "claude-Hermes.argv").splitlines()
        self.assertEqual(argv, ["--model", "opus", "--flag", f"You are Hermes (developer) of alpha on h1 in {self.h.work}."])
        self.assertEqual(self.h.wait_file(self.h.out / "codex-Ares.argv").splitlines(), ["Only for Ares"])
        env = dict(line.split("=", 1) for line in self.h.wait_file(self.h.out / "claude-Hermes.env").splitlines() if "=" in line)
        self.assertEqual(env[MANAGED_ENV], "alpha/Hermes")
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
        rc, out = run("managed", "destroy")
        self.assertEqual(rc, 64)
        self.assertIn("still run: Hermes", out)


if __name__ == "__main__":
    unittest.main()
