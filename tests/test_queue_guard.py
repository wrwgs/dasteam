# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The PreToolUse hook that refuses queue-only commands declared in a project's `queue.toml`
when run outside a queue shard, its validation in `QueueGraph`, and its installation."""

from __future__ import annotations

import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations, install_project
from dasteam.adapters.queue_guard import evaluate_queue_guard, queue_guard_command
from dasteam.cli import run_cli
from dasteam.queue.graph import QueueGraph
from dasteam.util import UsageError

BIN = Path(__file__).resolve().parents[1] / "bin" / "dasteam"


class TestQueueGuard(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.repo = self.tmp / "proj"
        self.repo.mkdir()
        (self.repo / ".git").mkdir()
        (self.repo / "queue.toml").write_text(
            'version = 1\nproject = "proj"\nqueue = "default"\n\n'
            '[hooks]\nqueue_only = ["buildtool build", "heavycheck", "scripts/run-tests.py ... --run"]\n',
            encoding="utf-8",
        )
        self.sub = self.repo / "pkg" / "sub"
        self.sub.mkdir(parents=True)
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("QUEUE_", "DASTEAM_QUEUE_GUARD"))
        }
        patch = mock.patch.dict(os.environ, env, clear=True)
        patch.start()
        self.addCleanup(patch.stop)

    def _run_hook(self, payload: dict[str, object], cli: str = "claude") -> str:
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(json.dumps(payload))), redirect_stdout(out):
            rc = run_cli(["hook", "queue-guard", cli])
        self.assertEqual(rc, 0)
        return out.getvalue()

    def _claude_reason(self, command: str, cwd: Path | None = None, **extra: object) -> str:
        payload: dict[str, object] = {
            "session_id": "s-1",
            "tool_name": "Bash",
            "tool_input": {"command": command},
            "cwd": str(cwd or self.repo),
            **extra,
        }
        raw = self._run_hook(payload, "claude")
        if not raw:
            return ""
        data = json.loads(raw)["hookSpecificOutput"]
        self.assertEqual(data["hookEventName"], "PreToolUse")
        self.assertEqual(data["permissionDecision"], "deny")
        return data["permissionDecisionReason"]

    def test_refuses_queue_only_commands_outside_shard(self) -> None:
        refused = (
            ("buildtool build", "buildtool build"),
            ("buildtool build Target.A", "buildtool build"),
            ("/opt/bin/buildtool build Target.A", "buildtool build"),
            ("FOO=1 buildtool build", "buildtool build"),
            ("env BAR=2 buildtool build", "buildtool build"),
            ("echo start && buildtool build", "buildtool build"),
            ("heavycheck --all 2>&1 | tee out.log", "heavycheck"),
            ("sh -c 'buildtool build'", "buildtool build"),
            ("bash -lc 'heavycheck'", "heavycheck"),
        )
        for cmd, pat in refused:
            with self.subTest(cmd=cmd):
                reason = self._claude_reason(cmd)
                self.assertIn("run it with queue run/submit", reason)
                self.assertIn(pat, reason)
                self.assertNotIn("\n", reason.strip())

    def test_refuses_in_subdir_and_via_cd(self) -> None:
        other = self.tmp / "other"
        other.mkdir()
        self.assertIn("run it with queue run/submit", self._claude_reason("buildtool build", cwd=self.sub))
        self.assertIn(
            "run it with queue run/submit",
            self._claude_reason(f"cd {self.repo} && buildtool build", cwd=other),
        )

    def test_covers_subagents(self) -> None:
        reason = self._claude_reason("buildtool build", agent_id="sub-1", agent_type="general-purpose")
        self.assertIn("run it with queue run/submit", reason)
        agy_out = self._run_hook(
            {
                "conversationId": "sub-conv",
                "rootConversationId": "parent-conv",
                "toolCall": {"name": "run_command", "args": {"CommandLine": "heavycheck", "Cwd": str(self.repo)}},
            },
            cli="agy",
        )
        parsed = json.loads(agy_out)
        self.assertEqual(parsed["decision"], "deny")
        self.assertIn("run it with queue run/submit", parsed["reason"])

    def test_codex_payloads_string_and_argv(self) -> None:
        for tool_name, tool_input in (
            ("shell", {"command": ["bash", "-lc", "buildtool build"]}),
            ("functions.exec_command", {"cmd": "heavycheck --fast"}),
            ("Bash", {"command": "buildtool build Foo"}),
        ):
            with self.subTest(tool_name=tool_name):
                raw = self._run_hook(
                    {"session_id": "c-1", "tool_name": tool_name, "tool_input": tool_input, "cwd": str(self.repo)},
                    cli="codex",
                )
                data = json.loads(raw)["hookSpecificOutput"]
                self.assertEqual(data["permissionDecision"], "deny")
                self.assertIn("run it with queue run/submit", data["permissionDecisionReason"])

    def test_allows_non_matching_and_wrapped_commands(self) -> None:
        allowed = (
            "ls -la",
            "buildtool --version",
            "buildtool test",
            "heavycheck-lite",
            "echo 'buildtool build'",
            'git commit -m "fix buildtool build"',
            "queue run build --wait",
            'queue submit --cmd "buildtool build"',
            "cat <<'EOF'\nbuildtool build\nEOF\n",
            "# buildtool build",
            "grep 'heavycheck' notes.txt",
        )
        for cmd in allowed:
            with self.subTest(cmd=cmd):
                self.assertEqual(self._claude_reason(cmd), "")

    def test_allows_inside_queue_shard_and_with_kill_switch(self) -> None:
        for var in ("QUEUE_SHARD", "QUEUE_ID"):
            with mock.patch.dict(os.environ, {var: "s1"}):
                self.assertEqual(self._claude_reason("buildtool build"), "")
        for val in ("off", "0", "false"):
            with mock.patch.dict(os.environ, {"DASTEAM_QUEUE_GUARD": val}):
                self.assertEqual(self._claude_reason("buildtool build"), "")

    def test_discovers_queue_file_env_and_stops_at_git(self) -> None:
        nested = self.repo / "nested"
        nested.mkdir()
        (nested / ".git").mkdir()
        self.assertEqual(self._claude_reason("buildtool build", cwd=nested), "")
        with mock.patch.dict(os.environ, {"QUEUE_FILE": str(self.repo / "queue.toml")}):
            self.assertIn("run it with queue run/submit", self._claude_reason("buildtool build", cwd=nested))

    def test_fails_open_on_errors(self) -> None:
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO("{not json")), redirect_stdout(out):
            self.assertEqual(run_cli(["hook", "queue-guard", "claude"]), 0)
        self.assertEqual(out.getvalue(), "")
        # Unreadable shell syntax fails open
        self.assertEqual(self._claude_reason("buildtool build 'open"), "")
        # Invalid queue.toml fails open
        bad = self.tmp / "bad"
        bad.mkdir()
        (bad / ".git").mkdir()
        (bad / "queue.toml").write_text("[hooks\nbroken", encoding="utf-8")
        self.assertEqual(self._claude_reason("buildtool build", cwd=bad), "")
        # Wrong schema in queue.toml fails open
        wrong = self.tmp / "wrong"
        wrong.mkdir()
        (wrong / ".git").mkdir()
        (wrong / "queue.toml").write_text('[hooks]\nqueue_only = "not-a-list"\n', encoding="utf-8")
        self.assertEqual(self._claude_reason("buildtool build", cwd=wrong), "")
        # Non-shell tool returns None
        self.assertIsNone(
            evaluate_queue_guard(
                {"tool_name": "Read", "tool_input": {"file_path": "a"}, "cwd": str(self.repo)},
                "claude",
            )
        )

    def test_shell_fast_path_skips_python_in_shard_and_for_codex_non_shell(self) -> None:
        marker = self.tmp / "started"
        # Inside a queue shard: marker is not created
        probe = queue_guard_command(f"touch {marker}; true", "claude")
        env_shard = {**os.environ, "QUEUE_SHARD": "shard-1"}
        subprocess.run(["sh", "-c", probe], input=b"{}", env=env_shard, check=True)
        self.assertFalse(marker.exists())
        # Codex non-shell payload without command/cmd: marker is not created
        cprobe = queue_guard_command(f"touch {marker}; true", "codex")
        subprocess.run(["sh", "-c", cprobe], input=b'{"tool_name":"read_file","tool_input":{"path":"a"}}', check=True)
        self.assertFalse(marker.exists())

    def test_refuses_wildcard_and_python_prefix_and_dot_slash(self) -> None:
        pat = "scripts/run-tests.py ... --run"
        refused = (
            "scripts/run-tests.py --run",
            "./scripts/run-tests.py --run",
            "scripts//run-tests.py --run",
            "scripts/run-tests.py --suite unit --run",
            "scripts/run-tests.py --suite unit --run --verbose",
            "/repo/scripts/run-tests.py --run",
            "python scripts/run-tests.py --run",
            "python3 scripts/run-tests.py --run",
            "python3 ./scripts/run-tests.py --suite unit --run",
            "/usr/bin/python3 scripts/run-tests.py --run",
            "python3.12 -u -B ./scripts/run-tests.py --suite unit --run",
            "python3 -W default -X utf8 scripts/run-tests.py --run",
            "python3 -- ./scripts/run-tests.py --run",
            "env PYTHONPATH=src python3 scripts/run-tests.py --suite unit --run",
            "sh -c 'python3 ./scripts/run-tests.py --suite unit --run'",
        )
        for cmd in refused:
            with self.subTest(cmd=cmd):
                reason = self._claude_reason(cmd)
                self.assertIn("run it with queue run/submit", reason)
                self.assertIn(pat, reason)

        allowed = (
            "scripts/run-tests.py",
            "scripts/run-tests.py --suite unit",
            "./scripts/run-tests.py --list",
            "python3 scripts/run-tests.py",
            "python3 scripts/run-tests.py --suite unit --dry-run",
            "other_scripts/run-tests.py --run",
            "python3 -c 'print(1)' scripts/run-tests.py --run",
            "python3 -m pytest scripts/run-tests.py --run",
            "python3 --version",
            "python3 --unknown-opt scripts/run-tests.py --run",
        )
        for cmd in allowed:
            with self.subTest(cmd=cmd):
                self.assertEqual(self._claude_reason(cmd), "")

    def test_multiple_wildcards_and_ordered_segments(self) -> None:
        multi = self.tmp / "multi"
        multi.mkdir()
        (multi / ".git").mkdir()
        (multi / "queue.toml").write_text(
            'version = 1\nproject = "multi"\nqueue = "default"\n\n'
            '[hooks]\nqueue_only = ["tool sub ... --a ... --b", "runner ... --mode fast"]\n',
            encoding="utf-8",
        )
        self.assertIn("run it with queue run/submit", self._claude_reason("tool sub --a --b", cwd=multi))
        self.assertIn("run it with queue run/submit", self._claude_reason("tool sub x --a y z --b w", cwd=multi))
        self.assertEqual(self._claude_reason("tool sub --b --a", cwd=multi), "")
        self.assertEqual(self._claude_reason("tool sub --a", cwd=multi), "")
        self.assertIn("run it with queue run/submit", self._claude_reason("runner x --mode fast y", cwd=multi))
        self.assertEqual(self._claude_reason("runner --mode slow", cwd=multi), "")
        self.assertEqual(self._claude_reason("runner --mode x fast", cwd=multi), "")

    def test_leading_wildcard_ignored_in_hook(self) -> None:
        bad = self.tmp / "leadwild"
        bad.mkdir()
        (bad / ".git").mkdir()
        (bad / "queue.toml").write_text(
            'version = 1\n[hooks]\nqueue_only = ["... --run"]\n',
            encoding="utf-8",
        )
        self.assertEqual(self._claude_reason("scripts/run-tests.py --run", cwd=bad), "")

    def test_queue_graph_validates_hooks_queue_only(self) -> None:
        graph = QueueGraph.load(self.repo / "queue.toml")
        self.assertEqual(graph.queue_only, ["buildtool build", "heavycheck", "scripts/run-tests.py ... --run"])
        for content in (
            'version = 1\n[hooks]\nextra = true\n',
            'version = 1\n[hooks]\nqueue_only = "bad"\n',
            'version = 1\n[hooks]\nqueue_only = [""]\n',
            'version = 1\n[hooks]\nqueue_only = ["... --run"]\n',
            'version = 1\n[hooks]\nqueue_only = ["..."]\n',
            'version = 1\n[hooks]\nqueue_only = ["buildtool \'unclosed"]\n',
            'version = 1\nhooks = "bad"\n',
        ):
            bad = self.tmp / "invalid.toml"
            bad.write_text(content, encoding="utf-8")
            with self.subTest(content=content):
                with self.assertRaises(UsageError):
                    QueueGraph.load(bad)

    def test_installer_wires_queue_guard_idempotently_and_preserves_symlink(self) -> None:
        home = self.tmp / "home"
        shared = self.tmp / "shared_claude.json"
        shared.write_text("{}", encoding="utf-8")
        claude_dir = home / ".claude"
        claude_dir.mkdir(parents=True)
        link = claude_dir / "settings.json"
        link.symlink_to(shared)

        with mock.patch("dasteam.adapters.install._detect_running_prefix", return_value=None):
            actions1 = install_cli_integrations(["claude", "codex", "agy"], home_dir=home)
            actions2 = install_cli_integrations(["claude", "codex", "agy"], home_dir=home)

        self.assertTrue(link.is_symlink())
        self.assertIn("claude queue-only guard added", "\n".join(actions1))
        self.assertIn("codex queue-only guard added", "\n".join(actions1))
        self.assertIn("agy queue-only guard added", "\n".join(actions1))
        self.assertIn("claude queue-only guard unchanged", "\n".join(actions2))
        self.assertIn("codex queue-only guard unchanged", "\n".join(actions2))
        self.assertIn("agy queue-only guard unchanged", "\n".join(actions2))

        cdata = json.loads(shared.read_text(encoding="utf-8"))
        qentries = [e for e in cdata["hooks"]["PreToolUse"] if "hook queue-guard claude" in e["hooks"][0]["command"]]
        self.assertEqual(len(qentries), 1)
        self.assertEqual(qentries[0]["matcher"], "Bash")

        adata = json.loads((home / ".gemini" / "config" / "hooks.json").read_text(encoding="utf-8"))
        aqentries = [
            e
            for e in adata["dasteam-queue"]["PreToolUse"]
            if "hook queue-guard agy" in e["hooks"][0]["command"]
        ]
        self.assertEqual(len(aqentries), 1)
        self.assertEqual(aqentries[0]["matcher"], "run_command")

        proj = self.tmp / "project"
        proj.mkdir()
        pactions = install_project(proj, Path(__file__).resolve().parents[1])
        self.assertIn("claude queue-only guard added", "\n".join(pactions))
        self.assertIn("codex queue-only guard added", "\n".join(pactions))
        self.assertIn("agy queue-only guard added", "\n".join(pactions))

    def test_bin_dasteam_smoke_without_pythonpath(self) -> None:
        env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "QUEUE_SHARD", "QUEUE_ID")}
        payload = json.dumps(
            {
                "session_id": "s-1",
                "tool_name": "Bash",
                "tool_input": {"command": "buildtool build Foo"},
                "cwd": str(self.repo),
            }
        )
        proc = subprocess.run(
            [str(BIN), "hook", "queue-guard", "claude"],
            input=payload,
            text=True,
            capture_output=True,
            env=env,
            check=False,
        )
        self.assertEqual(proc.returncode, 0)
        data = json.loads(proc.stdout)["hookSpecificOutput"]
        self.assertEqual(data["permissionDecision"], "deny")
        self.assertIn("run it with queue run/submit", data["permissionDecisionReason"])
