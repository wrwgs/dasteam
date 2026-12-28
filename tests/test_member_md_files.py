# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Per-member written/read .md files: store + RemoteStore RPCs, shell-filtered PostToolUse hook,
bridge scan fallback + dashboard merge endpoint, and terminal card header drop-down (.fcard open)."""

from __future__ import annotations

import http.client
import io
import json
import os
import shlex
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from contextlib import redirect_stdout
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations, install_project
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.managed.bridge import Bridge, HostBridge, make_server
from dasteam.store.client import RemoteStore
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler

BIN = Path(__file__).resolve().parents[1] / "bin" / "dasteam"
PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _FakeTmux:
    def running(self) -> bool:
        return False

    def panes(self) -> dict[str, object]:
        return {}


class _StubManaged:
    def __init__(self, store: LocalStore, host: str, topic: str) -> None:
        self.store = store
        self.host = host
        self.topic = topic
        self.tmux = _FakeTmux()

    def member(self, name: str) -> dict[str, object]:
        m = self.store.managed_member(topic=self.topic, name=name)
        if m is None:
            from dasteam.util import NotFound
            raise NotFound(f"no member {name}")
        return m

    def team(self) -> dict[str, object]:
        t = self.store.managed_team(topic=self.topic)
        assert t is not None
        return t

    def local_state(self) -> dict[str, object]:
        return {"host": self.host, "topic": self.topic, "sessions": {}}

    def bind(self, team: dict[str, object]) -> None:
        self.topic = str(team["topic"])

    def publish_state(self, **kwargs: object) -> None:
        pass


class TestMemberMdFilesStoreAndRPC(unittest.TestCase):
    """Store persistence, 50-row cap, restart survival, sub-agent attribution, retire cleanup, RemoteStore RPC."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.home = self.tmp / "dasteam"
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "DASTEAM_", "GROK"))}
        patch = mock.patch.dict(os.environ, {**env, "DASTEAM_ALLOW_UNSAFE_FS": "1"}, clear=True)
        patch.start()
        self.addCleanup(patch.stop)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team-t", "")
        self.store.join_session(session_id="s-1", agent="Saturn", topics=["team-t"], cli="claude")

    def test_write_edit_read_subagent_cap_restart_and_retire(self) -> None:
        # 1. Write appears first, edit moves older file to top.
        self.store.record_member_md_file(
            agent="Saturn", machine="box-a", path="/repo/old.md", op="create", at=100.0
        )
        self.store.record_member_md_file(
            agent="Saturn", machine="box-a", path="/repo/new.md", op="create", at=200.0
        )
        rows = self.store.list_member_md_files(agent="Saturn")
        self.assertEqual([r["path"] for r in rows], ["/repo/new.md", "/repo/old.md"])
        self.assertTrue(rows[0]["created"])
        self.assertIsNone(rows[0]["subagent"])

        # Edit older file -> moves to top, preserves created=True, updates last_write_at.
        self.store.record_member_md_file(
            agent="Saturn", machine="box-a", path="/repo/old.md", op="write", at=300.0
        )
        rows = self.store.list_member_md_files(agent="Saturn")
        self.assertEqual([r["path"] for r in rows], ["/repo/old.md", "/repo/new.md"])
        self.assertEqual(rows[0]["last_write_at"], 300.0)
        self.assertIsNone(rows[0]["last_read_at"])
        self.assertTrue(rows[0]["created"])

        # 2. Read records last_read_at WITHOUT changing last_write_at.
        self.store.record_member_md_file(
            agent="Saturn", machine="box-a", path="/repo/new.md", op="read", at=400.0
        )
        self.store.record_member_md_file(
            agent="Saturn", machine="box-a", path="/repo/only-read.md", op="read", at=450.0
        )
        rows = self.store.list_member_md_files(agent="Saturn")
        by_path = {r["path"]: r for r in rows}
        self.assertEqual(by_path["/repo/new.md"]["last_write_at"], 200.0)
        self.assertEqual(by_path["/repo/new.md"]["last_read_at"], 400.0)
        self.assertIsNone(by_path["/repo/only-read.md"]["last_write_at"])
        self.assertEqual(by_path["/repo/only-read.md"]["last_read_at"], 450.0)

        # 3. Sub-agent write appears under parent with subagent name; survives sub-agent retire.
        self.store.join_session(session_id="sub-1", agent="Saturn.sub", topics=[], cli="claude")
        self.store.record_member_md_file(
            agent="Saturn.sub", machine="box-a", path="/repo/sub.md", op="create", at=500.0, parent="Saturn"
        )
        self.store.leave_session(session_id="sub-1", done_status="finished sub work")
        rows = self.store.list_member_md_files(agent="Saturn")
        self.assertEqual(rows[0]["path"], "/repo/sub.md")
        self.assertEqual(rows[0]["subagent"], "Saturn.sub")

        # 4. Survives root session restart (plain leave + rejoin with new session_id).
        self.store.leave_session(session_id="s-1")
        self.store.join_session(session_id="s-2", agent="Saturn", topics=["team-t"], cli="claude")
        self.assertEqual(len(self.store.list_member_md_files(agent="Saturn")), 4)

        # 5. Cap at 50 rows per root member, dropping oldest by updated_at.
        for i in range(60):
            self.store.record_member_md_file(
                agent="Saturn", machine="box-a", path=f"/repo/doc-{i:02d}.md", op="write", at=1000.0 + i
            )
        rows = self.store.list_member_md_files(agent="Saturn", limit=100)
        self.assertEqual(len(rows), 50)
        self.assertEqual(rows[0]["path"], "/repo/doc-59.md")
        self.assertEqual(rows[-1]["path"], "/repo/doc-10.md")

        # 6. Retiring root clears all rows for that root (including sub-agents').
        self.store.leave_session(session_id="s-2", done_status="all done")
        self.assertEqual(self.store.list_member_md_files(agent="Saturn"), [])

    def test_remote_store_rpc_roundtrip(self) -> None:
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0, token="tok-md")
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (srv.shutdown(), srv.server_close(), thread.join(5)))
        rcfg = load_config(home=self.home, url=f"http://127.0.0.1:{port}", allow_unsafe_fs=True)
        rcfg.daemon_token = "tok-md"
        remote = RemoteStore(rcfg, f"http://127.0.0.1:{port}")

        rec = remote.record_member_md_file(
            agent="Saturn", machine="box-r", path="/repo/remote.md", op="create", at=1234.0
        )
        self.assertEqual(rec["path"], "/repo/remote.md")
        self.assertEqual(rec["machine"], "box-r")
        listed = remote.list_member_md_files(agent="Saturn")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["path"], "/repo/remote.md")
        cleared = remote.clear_member_md_files(agent="Saturn")
        self.assertEqual(cleared, 1)
        self.assertEqual(remote.list_member_md_files(agent="Saturn"), [])

    def test_v55_to_v56_migration_creates_member_md_files(self) -> None:
        import sqlite3

        mig_home = self.tmp / "mig55"
        cfg = load_config(home=mig_home, allow_unsafe_fs=True)
        store = LocalStore(cfg)
        db_path = store.db_path
        store.close()
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("DROP TABLE member_md_files")
            conn.execute("PRAGMA user_version = 55")
            conn.commit()
        finally:
            conn.close()
        reopened = LocalStore(cfg)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        self.assertGreaterEqual(SCHEMA_VERSION, 58)
        rec = reopened.record_member_md_file(
            agent="Saturn", machine="box-m", path="/repo/migrated.md", op="create", at=42.0
        )
        self.assertEqual(rec["path"], "/repo/migrated.md")
        self.assertEqual(len(reopened.list_member_md_files(agent="Saturn")), 1)


class TestMemberMdFilesHookAndInstall(unittest.TestCase):
    """PostToolUse hook (Claude Write/Edit/Read, Codex patch/read), shell filter, NotebookEdit, kill switch."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.home = self.tmp / "dasteam"
        self.home.mkdir()
        (self.home / "config.toml").write_text('[machine]\nname = "shared-worker"\n', encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "DASTEAM_", "GROK"))}
        patch = mock.patch.dict(os.environ, {**env, "DASTEAM_ALLOW_UNSAFE_FS": "1", "DASTEAM_HOST_NAME": "box-hook"}, clear=True)
        patch.start()
        self.addCleanup(patch.stop)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team-t", "")
        self.store.join_session(session_id="p-sid", agent="Saturn", topics=["team-t"], cli="claude")
        self.store.join_session(session_id="sub-sid", agent="Saturn.sub", topics=[], cli="claude")
        self.store.join_session(session_id="c-sid", agent="Mars", topics=["team-t"], cli="codex")

    def _run_hook(self, payload: object, cli: str = "claude") -> str:
        raw = payload if isinstance(payload, str) else json.dumps(payload)
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(raw)), redirect_stdout(out):
            rc = run_cli(["--home", str(self.home), "hook", "md-files", cli])
        self.assertEqual(rc, 0)
        return out.getvalue()

    def test_venus_write_edit_read_and_non_md_filtering(self) -> None:
        work = self.tmp / "work"
        work.mkdir()
        a_md = (work / "a.md").resolve(strict=False)
        b_md = (work / "b.markdown").resolve(strict=False)
        c_md = (work / "c.md").resolve(strict=False)

        # Write a.md, then Write b.markdown -> b.markdown is first.
        self.assertEqual(
            self._run_hook({
                "session_id": "p-sid", "cwd": str(work), "tool_name": "Write",
                "tool_input": {"file_path": "a.md"}, "tool_response": {"type": "create"},
            }),
            "",
        )
        time.sleep(0.01)
        self._run_hook({
            "session_id": "p-sid", "cwd": str(work), "tool_name": "Write",
            "tool_input": {"file_path": str(b_md)}, "tool_response": {"type": "create"},
        })
        rows = self.store.list_member_md_files(agent="Saturn")
        self.assertEqual([r["path"] for r in rows], [str(b_md), str(a_md)])
        self.assertEqual(rows[0]["machine"], "box-hook")

        # Edit older a.md -> moves to top of written list!
        time.sleep(0.01)
        self._run_hook({
            "session_id": "p-sid", "cwd": str(work), "tool_name": "Edit",
            "tool_input": {"file_path": str(a_md)},
        })
        rows = self.store.list_member_md_files(agent="Saturn")
        self.assertEqual([r["path"] for r in rows], [str(a_md), str(b_md)])
        a_write_at = rows[0]["last_write_at"]

        # Read b.markdown -> sets last_read_at without altering last_write_at; Read c.md -> read-only row.
        b_write_at = rows[1]["last_write_at"]
        time.sleep(0.01)
        self._run_hook({
            "session_id": "p-sid", "cwd": str(work), "tool_name": "Read",
            "tool_input": {"file_path": str(b_md)},
        })
        time.sleep(0.01)
        self._run_hook({
            "session_id": "p-sid", "cwd": str(work), "tool_name": "Read",
            "tool_input": {"file_path": str(c_md)},
        })
        by_path = {r["path"]: r for r in self.store.list_member_md_files(agent="Saturn")}
        self.assertEqual(by_path[str(b_md)]["last_write_at"], b_write_at)
        self.assertIsNotNone(by_path[str(b_md)]["last_read_at"])
        self.assertIsNone(by_path[str(c_md)]["last_write_at"])
        self.assertIsNotNone(by_path[str(c_md)]["last_read_at"])
        self.assertEqual(by_path[str(a_md)]["last_write_at"], a_write_at)

        # Non-.md files, NotebookEdit, and unregistered sessions record NOTHING.
        before = len(self.store.list_member_md_files(agent="Saturn"))
        for payload in (
            {"session_id": "p-sid", "cwd": str(work), "tool_name": "Write", "tool_input": {"file_path": "main.py"}},
            {"session_id": "p-sid", "cwd": str(work), "tool_name": "Read", "tool_input": {"file_path": "README.txt"}},
            {"session_id": "p-sid", "cwd": str(work), "tool_name": "NotebookEdit", "tool_input": {"notebook_path": "nb.md"}},
            {"session_id": "stranger", "cwd": str(work), "tool_name": "Write", "tool_input": {"file_path": "ghost.md"}},
        ):
            self._run_hook(payload)
        self.assertEqual(len(self.store.list_member_md_files(agent="Saturn")), before)

        # Sub-agent Write appears under parent with subagent badge.
        sub_md = (work / "sub-report.md").resolve(strict=False)
        self._run_hook({
            "session_id": "p-sid", "agent_id": "sub-sid", "cwd": str(work), "tool_name": "Write",
            "tool_input": {"file_path": str(sub_md)},
        })
        rows = self.store.list_member_md_files(agent="Saturn")
        self.assertEqual(rows[0]["path"], str(sub_md))
        self.assertEqual(rows[0]["subagent"], "Saturn.sub")

    def test_codex_patch_and_read_tools(self) -> None:
        work = self.tmp / "codex-work"
        work.mkdir()
        patch = (
            "*** Begin Patch\n"
            "*** Add File: notes/plan.md\n"
            "+# Plan\n"
            "*** Update File: README.MD\n"
            "+line\n"
            "*** Update File: src/app.py\n"
            "+x = 1\n"
            "*** End Patch\n"
        )
        self._run_hook(
            {"session_id": "c-sid", "cwd": str(work), "tool_name": "apply_patch", "tool_input": {"patch": patch}},
            cli="codex",
        )
        self._run_hook(
            {"session_id": "c-sid", "cwd": str(work), "tool_name": "read_file", "tool_input": {"path": "DESIGN.md"}},
            cli="codex",
        )
        rows = self.store.list_member_md_files(agent="Mars")
        paths = {r["path"]: r for r in rows}
        self.assertIn(str((work / "notes/plan.md").resolve(strict=False)), paths)
        self.assertIn(str((work / "README.MD").resolve(strict=False)), paths)
        self.assertIn(str((work / "DESIGN.md").resolve(strict=False)), paths)
        self.assertNotIn(str((work / "src/app.py").resolve(strict=False)), paths)
        self.assertTrue(paths[str((work / "notes/plan.md").resolve(strict=False))]["created"])
        self.assertIsNone(paths[str((work / "DESIGN.md").resolve(strict=False))]["last_write_at"])

    def test_fail_open_kill_switch_shell_filter_and_installer(self) -> None:
        from dasteam.adapters.md_files_hook import md_files_command

        for bad in ("", "{", "[]", "{}"):
            self.assertEqual(self._run_hook(bad), "")
        with mock.patch("dasteam.adapters.md_files_hook.open_store", side_effect=OSError("boom")):
            self.assertEqual(
                self._run_hook({
                    "session_id": "p-sid", "tool_name": "Write", "tool_input": {"file_path": "/tmp/x.md"},
                }),
                "",
            )
        with mock.patch.dict(os.environ, {"DASTEAM_MD_HOOK": "off"}):
            self._run_hook({"session_id": "p-sid", "tool_name": "Write", "tool_input": {"file_path": "/tmp/off.md"}})
        self.assertEqual(self.store.list_member_md_files(agent="Saturn"), [])

        # Shell filter skips starting Python completely for non-.md payloads!
        marker = self.tmp / "python_started"
        probe = md_files_command(f"touch {marker};:", "claude")
        for non_md in (
            {"session_id": "p-sid", "tool_name": "Write", "tool_input": {"file_path": "/repo/app.py"}},
            {"session_id": "p-sid", "tool_name": "Read", "tool_input": {"file_path": "/repo/config.toml"}},
        ):
            res = subprocess.run(["/bin/sh", "-c", probe], input=json.dumps(non_md), capture_output=True, text=True, timeout=15)
            self.assertEqual((res.returncode, res.stderr), (0, ""))
            self.assertFalse(marker.exists(), f"shell filter invoked Python for {non_md}")

        # Shell filter DOES invoke for .md and .MARKDOWN payloads.
        res = subprocess.run(
            ["/bin/sh", "-c", probe],
            input=json.dumps({"session_id": "p-sid", "tool_name": "Write", "tool_input": {"file_path": "/repo/NOTE.MD"}}),
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual((res.returncode, res.stderr), (0, ""))
        self.assertTrue(marker.exists())

        # Installer wires PostToolUse idempotently for Claude ("Write|Edit|Read") and Codex ("*").
        user_home = self.tmp / "user-home"
        for _ in range(2):
            actions = install_cli_integrations(["claude", "codex"], home_dir=user_home)
            claude_cfg = json.loads((user_home / ".claude/settings.json").read_text(encoding="utf-8"))
            [c_entry] = [e for e in claude_cfg["hooks"]["PostToolUse"] if "hook md-files claude" in e["hooks"][0]["command"]]
            self.assertEqual(c_entry["matcher"], "Write|Edit|Read")
            self.assertNotIn("NotebookEdit", c_entry["matcher"])
            codex_cfg = json.loads((user_home / ".codex/hooks.json").read_text(encoding="utf-8"))
            [x_entry] = [e for e in codex_cfg["hooks"]["PostToolUse"] if "hook md-files codex" in e["hooks"][0]["command"]]
            self.assertEqual(x_entry["matcher"], "*")
        self.assertIn("claude PostToolUse md-files hook unchanged", "\n".join(actions))
        self.assertIn("codex PostToolUse md-files hook unchanged", "\n".join(actions))

    def _timed_hook(self, payload: dict[str, object], cli: str, *args: str) -> tuple[str, float]:
        begin = time.monotonic()
        res = subprocess.run(
            [sys.executable, str(BIN), *args, "hook", "md-files", cli],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual((res.returncode, res.stderr), (0, ""))
        return res.stdout, time.monotonic() - begin

    def test_a_store_that_does_not_answer_lets_the_call_pass_within_the_limit(self) -> None:
        work = self.tmp / "timeout-work"
        work.mkdir()
        target = (work / "note.md").resolve(strict=False)
        payload = {
            "session_id": "p-sid",
            "cwd": str(work),
            "tool_name": "Write",
            "tool_input": {"file_path": str(target)},
            "tool_response": {"type": "create"},
        }
        # Control: a live store answers and records the .md file.
        out, _ = self._timed_hook(payload, "claude", "--home", str(self.home))
        self.assertEqual(out, "")
        self.assertEqual([r["path"] for r in self.store.list_member_md_files(agent="Saturn")], [str(target)])

        # Silent store: accepts TCP, never replies (HTTP timeout is 30 s); hook must exit 0 within STORE_LIMIT_S.
        with socket.create_server(("127.0.0.1", 0)) as silent:
            out, took = self._timed_hook(payload, "claude", "--url", f"http://127.0.0.1:{silent.getsockname()[1]}")
        self.assertEqual(out, "")
        self.assertGreater(took, 1.9)
        self.assertLess(took, 8)

    def test_a_locked_database_lets_the_call_pass_within_the_limit(self) -> None:
        self.store.close()
        lock = sqlite3.connect(self.home / "state.db", isolation_level=None)
        self.addCleanup(lock.close)
        lock.execute("PRAGMA locking_mode=EXCLUSIVE")
        lock.execute("BEGIN EXCLUSIVE")
        payload = {
            "session_id": "p-sid",
            "tool_name": "Write",
            "tool_input": {"file_path": "/tmp/locked.md"},
            "tool_response": {"type": "create"},
        }
        with mock.patch("dasteam.adapters.md_files_hook.STORE_LIMIT_S", 0.5):
            begin = time.monotonic()
            self.assertEqual(self._run_hook(payload, cli="claude"), "")
            self.assertLess(time.monotonic() - begin, 4)  # the database's own limit is 5 s

    def _hook_shells(self) -> list[tuple[str, str]]:
        """Shells used to verify installed hook commands: sh, bash, and zsh when present (mandatory on macOS).

        Never calls `skipTest` when zsh is absent on Linux so `scripts/suite-shards --run` sees zero unexplained skips.
        """
        sh_path = shutil.which("sh") or "/bin/sh"
        self.assertTrue(Path(sh_path).is_file(), f"POSIX sh not found at {sh_path}")
        bash_path = shutil.which("bash")
        self.assertIsNotNone(bash_path, "bash must be available")
        assert bash_path is not None
        shells: list[tuple[str, str]] = [("sh", sh_path), ("bash", bash_path)]
        zsh_path = shutil.which("zsh")
        if sys.platform == "darwin":
            self.assertIsNotNone(zsh_path, "zsh must be available on macOS")
        if zsh_path is not None:
            shells.append(("zsh", zsh_path))
        return shells

    @staticmethod
    def _collect_hook_commands(root: Path, rel_paths: tuple[str, ...]) -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []

        def walk(obj: object, prefix: str) -> None:
            if isinstance(obj, dict):
                cmd = obj.get("command")
                if isinstance(cmd, str):
                    found.append((prefix, cmd))
                for k, v in obj.items():
                    if k != "command":
                        walk(v, f"{prefix}.{k}")
            elif isinstance(obj, list):
                for idx, item in enumerate(obj):
                    walk(item, f"{prefix}[{idx}]")

        for rel in rel_paths:
            path = root / rel
            if path.is_file():
                walk(json.loads(path.read_text(encoding="utf-8")), rel)
        return found

    def test_codex_shell_filter_rejects_non_file_tools_and_allows_md_tools(self) -> None:
        from dasteam.adapters.md_files_hook import md_files_command

        shells = self._hook_shells()
        marker = self.tmp / "sentinel_started"
        sentinel = self.tmp / "fake-dasteam"
        sentinel.write_text(f"#!/bin/sh\ntouch {shlex.quote(str(marker))}\n", encoding="utf-8")
        sentinel.chmod(0o755)

        codex_probe = md_files_command(shlex.quote(str(sentinel)), "codex")
        non_file_payloads: list[tuple[str, str]] = [
            (
                "shell_command listing README.md",
                json.dumps({
                    "session_id": "c-sid",
                    "tool_name": "shell_command",
                    "tool_input": {"command": "ls"},
                    "tool_response": "README.md\nDESIGN.md\n",
                }),
            ),
            (
                "exec_command compact JSON with .md in output",
                json.dumps(
                    {
                        "session_id": "c-sid",
                        "tool_name": "exec_command",
                        "tool_input": {"cmd": "git status"},
                        "tool_response": "modified: docs/dashboard.md",
                    },
                    separators=(",", ":"),
                ),
            ),
            (
                "Bash mentioning apply_patch and .markdown in response",
                json.dumps({
                    "session_id": "c-sid",
                    "tool_name": "Bash",
                    "tool_input": {"command": "grep md README.md"},
                    "tool_response": "apply_patch read_file README.markdown",
                }),
            ),
            (
                "grep with escaped tool_name in response before real tool_name",
                '{"tool_response":"\\"tool_name\\": \\"apply_patch\\" README.md","tool_name":"grep","session_id":"c-sid"}',
            ),
            (
                "NotebookEdit on .md",
                json.dumps({"session_id": "c-sid", "tool_name": "NotebookEdit", "tool_input": {"notebook_path": "nb.md"}}),
            ),
            (
                "substring-only tool name thread_read",
                json.dumps({"session_id": "c-sid", "tool_name": "thread_read", "tool_input": {"path": "notes.md"}}),
            ),
            (
                "null tool_name with apply_patch and .md in response",
                json.dumps({"session_id": "c-sid", "tool_name": None, "tool_response": "apply_patch README.md"}),
            ),
            (
                "missing tool_name key with .md in response",
                json.dumps({"session_id": "c-sid", "tool_response": "apply_patch README.md"}),
            ),
        ]
        for sh_name, sh_path in shells:
            for label, raw in non_file_payloads:
                with self.subTest(shell=sh_name, rejected=label):
                    res = subprocess.run([sh_path, "-c", codex_probe], input=raw, capture_output=True, text=True, timeout=15)
                    self.assertEqual((res.returncode, res.stderr), (0, ""))
                    self.assertFalse(marker.exists(), f"{sh_name} shell filter started Python for {label}")

        # Claude shell filter also rejects non-file tools (e.g. Bash/NotebookEdit) mentioning .md.
        claude_probe = md_files_command(shlex.quote(str(sentinel)), "claude")
        for sh_name, sh_path in shells:
            for tool in ("Bash", "NotebookEdit", "Grep"):
                with self.subTest(shell=sh_name, claude_rejected=tool):
                    raw = json.dumps({"session_id": "p-sid", "tool_name": tool, "tool_response": "README.md"})
                    res = subprocess.run([sh_path, "-c", claude_probe], input=raw, capture_output=True, text=True, timeout=15)
                    self.assertEqual((res.returncode, res.stderr), (0, ""))
                    self.assertFalse(marker.exists(), f"{sh_name} claude shell filter started Python for {tool}")

        # Real Codex .md tools pass the shell filter, invoke bin/dasteam, and record the files.
        work = self.tmp / "codex-filter-work"
        work.mkdir()
        codex_real = md_files_command(f"{shlex.quote(sys.executable)} {shlex.quote(str(BIN))} --home {shlex.quote(str(self.home))}", "codex")
        patch_with_quoted_tool = (
            "*** Begin Patch\n"
            "*** Add File: patched.md\n"
            '+"tool_name": "shell_command"\n'
            "*** End Patch\n"
        )
        real_payloads: list[tuple[str, str]] = [
            (
                "apply_patch compact with tool_name first right after {",
                json.dumps(
                    {
                        "tool_name": "apply_patch",
                        "session_id": "c-sid",
                        "cwd": str(work),
                        "tool_input": {"patch": "*** Begin Patch\n*** Add File: first.md\n+# hi\n*** End Patch\n"},
                    },
                    separators=(",", ":"),
                ),
            ),
            (
                "apply_patch compact with tool_input before tool_name",
                json.dumps(
                    {
                        "tool_input": {"patch": patch_with_quoted_tool},
                        "session_id": "c-sid",
                        "cwd": str(work),
                        "tool_name": "apply_patch",
                    },
                    separators=(",", ":"),
                ),
            ),
            (
                "namespaced functions.write_file",
                json.dumps({
                    "session_id": "c-sid",
                    "cwd": str(work),
                    "tool_name": "functions.write_file",
                    "tool_input": {"file_path": "written.md"},
                }),
            ),
            (
                "edit_file on .markdown",
                json.dumps({
                    "session_id": "c-sid",
                    "cwd": str(work),
                    "tool_name": "edit_file",
                    "tool_input": {"path": "edited.markdown"},
                }),
            ),
            (
                "mixed-case namespaced functions.Read_File",
                json.dumps(
                    {
                        "session_id": "c-sid",
                        "cwd": str(work),
                        "tool_name": "functions.Read_File",
                        "tool_input": {"path": "read.md"},
                    },
                    separators=(",", ":"),
                ),
            ),
        ]
        for label, raw in real_payloads:
            for sh_name, sh_path in shells:
                with self.subTest(shell=sh_name, allowed=label):
                    marker.unlink(missing_ok=True)
                    res_probe = subprocess.run([sh_path, "-c", codex_probe], input=raw, capture_output=True, text=True, timeout=15)
                    self.assertEqual((res_probe.returncode, res_probe.stderr), (0, ""))
                    self.assertTrue(marker.exists(), f"{sh_name} shell filter dropped real Codex tool: {label}")

            res_real = subprocess.run([shells[-1][1], "-c", codex_real], input=raw, capture_output=True, text=True, timeout=30)
            self.assertEqual((res_real.returncode, res_real.stderr, res_real.stdout), (0, "", ""))

        rows = {r["path"]: r for r in self.store.list_member_md_files(agent="Mars")}
        first_p = str((work / "first.md").resolve(strict=False))
        patched_p = str((work / "patched.md").resolve(strict=False))
        written_p = str((work / "written.md").resolve(strict=False))
        edited_p = str((work / "edited.markdown").resolve(strict=False))
        read_p = str((work / "read.md").resolve(strict=False))
        self.assertEqual(set(rows), {first_p, patched_p, written_p, edited_p, read_p})
        self.assertTrue(rows[first_p]["created"])
        self.assertTrue(rows[patched_p]["created"])
        self.assertTrue(rows[written_p]["created"])
        self.assertIsNotNone(rows[edited_p]["last_write_at"])
        self.assertIsNone(rows[read_p]["last_write_at"])
        self.assertIsNotNone(rows[read_p]["last_read_at"])

        # Upgrading an existing PR #373 or broken-zsh md-files hook via dasteam install updates in-place (no duplicate).
        for cli_name, cfg_rel, old_cmd in (
            (
                "codex",
                ".codex/hooks.json",
                'p=$(cat); case "$p" in *.[mM][dD]*|*.[mM][aA][rR][kK][dD][oO][wW][nN]*) '
                't=${p#*[{, ]\'"tool_name"\'}; '
                f"printf '%s' \"$p\" | {shlex.quote(str(BIN))} hook md-files codex;; esac",
            ),
            (
                "claude",
                ".claude/settings.json",
                'p=$(cat); case "$p" in *.[mM][dD]*|*.[mM][aA][rR][kK][dD][oO][wW][nN]*) '
                't=${p#*[{, ]\'"tool_name"\'}; '
                f"printf '%s' \"$p\" | {shlex.quote(str(BIN))} hook md-files claude;; esac",
            ),
        ):
            upgrade_home = self.tmp / f"upgrade-{cli_name}"
            hooks_file = upgrade_home / cfg_rel
            hooks_file.parent.mkdir(parents=True)
            hooks_file.write_text(
                json.dumps({"hooks": {"PostToolUse": [{"matcher": "*", "hooks": [{"type": "command", "command": old_cmd, "timeout": 10}]}]}}),
                encoding="utf-8",
            )
            first = install_cli_integrations([cli_name], home_dir=upgrade_home)
            self.assertIn(f"{cli_name} PostToolUse md-files hook updated", "\n".join(first))
            cfg = json.loads(hooks_file.read_text(encoding="utf-8"))
            entries = [e for e in cfg["hooks"]["PostToolUse"] if f"hook md-files {cli_name}" in e["hooks"][0]["command"]]
            self.assertEqual(len(entries), 1)
            self.assertNotEqual(entries[0]["hooks"][0]["command"], old_cmd)
            second = install_cli_integrations([cli_name], home_dir=upgrade_home)
            self.assertIn(f"{cli_name} PostToolUse md-files hook unchanged", "\n".join(second))

    def test_every_installed_hook_command_runs_under_sh_bash_and_zsh(self) -> None:
        shells = self._hook_shells()
        fake_home = self.tmp / "installed-hooks-home"
        fake_proj = self.tmp / "installed-hooks-proj"
        work = self.tmp / "installed-hooks-work"
        pybin = self.tmp / "pybin"
        for d in (fake_home, fake_proj, work, pybin):
            d.mkdir(parents=True)
        (pybin / "python3").symlink_to(sys.executable)

        install_cli_integrations(["all"], home_dir=fake_home)
        install_project(fake_proj, BIN.parent.parent)

        home_cmds = self._collect_hook_commands(
            fake_home,
            (".claude/settings.json", ".codex/hooks.json", ".gemini/config/hooks.json", ".grok/hooks/dasteam.json"),
        )
        proj_cmds = self._collect_hook_commands(
            fake_proj,
            (".claude/settings.json", ".codex/hooks.json", ".agents/hooks.json"),
        )
        all_cmds = [*home_cmds, *proj_cmds]
        self.assertGreaterEqual(len(home_cmds), 16)
        self.assertGreaterEqual(len(proj_cmds), 15)
        for required_suffix in (
            "hook md-files claude",
            "hook md-files codex",
            "hook subagent-guard claude",
            "hook subagent-guard codex",
            "hook subagent-guard agy",
            "hook stop grok",
        ):
            self.assertTrue(
                any(required_suffix in cmd for _, cmd in all_cmds),
                f"missing installed hook command containing {required_suffix!r}",
            )

        sub_env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("CLAUDE", "CODEX", "DASTEAM_", "GROK"))
        }
        sub_env.update({
            "HOME": str(fake_home),
            "DASTEAM_HOME": str(self.home),
            "DASTEAM_ALLOW_UNSAFE_FS": "1",
            "DASTEAM_HOST_NAME": "box-hook",
            "PATH": f"{pybin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        })

        # 1. Syntax-check every installed hook command (home + project) under sh, bash, and zsh.
        for sh_name, sh_path in shells:
            for label, cmd in all_cmds:
                with self.subTest(phase="syntax", shell=sh_name, hook=label):
                    res = subprocess.run([sh_path, "-n", "-c", cmd], capture_output=True, text=True, timeout=15)
                    self.assertEqual((res.returncode, res.stderr), (0, ""), f"{sh_name} -n failed for {label}: {cmd}")

        # 2. Execute every unique installed hook command under sh, bash, and zsh against our isolated temp store.
        seen: dict[str, str] = {}
        for label, cmd in all_cmds:
            seen.setdefault(cmd, label)

        for sh_name, sh_path in shells:
            for cmd, label in seen.items():
                with self.subTest(phase="exec", shell=sh_name, hook=label):
                    res = subprocess.run([sh_path, "-c", cmd], input="{}", env=sub_env, capture_output=True, text=True, timeout=30)
                    self.assertEqual((res.returncode, res.stderr), (0, ""), f"{sh_name} failed on {{}} for {label}")

                    if "hook md-files codex" in cmd:
                        non_file = json.dumps({
                            "session_id": "c-sid",
                            "tool_name": "shell_command",
                            "tool_input": {"command": "ls"},
                            "tool_response": "README.md\n",
                        })
                        res_nf = subprocess.run([sh_path, "-c", cmd], input=non_file, env=sub_env, capture_output=True, text=True, timeout=15)
                        self.assertEqual((res_nf.returncode, res_nf.stderr, res_nf.stdout), (0, "", ""))

                        md_name = f"installed-{sh_name}-codex.md"
                        match_payload = json.dumps(
                            {
                                "tool_name": "apply_patch",
                                "session_id": "c-sid",
                                "cwd": str(work),
                                "tool_input": {"patch": f"*** Begin Patch\n*** Add File: {md_name}\n+# ok\n*** End Patch\n"},
                            },
                            separators=(",", ":"),
                        )
                        res_ok = subprocess.run([sh_path, "-c", cmd], input=match_payload, env=sub_env, capture_output=True, text=True, timeout=30)
                        self.assertEqual((res_ok.returncode, res_ok.stderr, res_ok.stdout), (0, "", ""))
                        expected_p = str((work / md_name).resolve(strict=False))
                        self.assertIn(expected_p, {r["path"] for r in self.store.list_member_md_files(agent="Mars")})

                    elif "hook md-files claude" in cmd:
                        non_file = json.dumps({
                            "session_id": "p-sid",
                            "tool_name": "Bash",
                            "tool_input": {"command": "cat README.md"},
                            "tool_response": "README.md",
                        })
                        res_nf = subprocess.run([sh_path, "-c", cmd], input=non_file, env=sub_env, capture_output=True, text=True, timeout=15)
                        self.assertEqual((res_nf.returncode, res_nf.stderr, res_nf.stdout), (0, "", ""))

                        md_name = f"installed-{sh_name}-claude.md"
                        match_payload = json.dumps(
                            {
                                "tool_name": "Write",
                                "session_id": "p-sid",
                                "cwd": str(work),
                                "tool_input": {"file_path": md_name},
                                "tool_response": {"type": "create"},
                            },
                            separators=(",", ":"),
                        )
                        res_ok = subprocess.run([sh_path, "-c", cmd], input=match_payload, env=sub_env, capture_output=True, text=True, timeout=30)
                        self.assertEqual((res_ok.returncode, res_ok.stderr, res_ok.stdout), (0, "", ""))
                        expected_p = str((work / md_name).resolve(strict=False))
                        self.assertIn(expected_p, {r["path"] for r in self.store.list_member_md_files(agent="Saturn")})

                    elif "hook subagent-guard agy" in cmd:
                        ordinary = json.dumps({
                            "conversationId": "a-sid",
                            "lastUserInput": "Fix it",
                            "toolCall": {"name": "read_file", "args": {"Path": "/a"}},
                        })
                        res_ord = subprocess.run([sh_path, "-c", cmd], input=ordinary, env=sub_env, capture_output=True, text=True, timeout=15)
                        self.assertEqual((res_ord.returncode, res_ord.stderr, res_ord.stdout), (0, "", ""))

                    elif "hook subagent-guard" in cmd:
                        ordinary = json.dumps({"session_id": "p-sid", "tool_name": "Bash", "tool_input": {"command": "ls"}})
                        res_ord = subprocess.run([sh_path, "-c", cmd], input=ordinary, env=sub_env, capture_output=True, text=True, timeout=15)
                        self.assertEqual((res_ord.returncode, res_ord.stderr, res_ord.stdout), (0, "", ""))


class TestBridgeScanFallbackAndDashboardMerge(unittest.TestCase):
    """Bridge GET /md-files/<NAME> writes-only scan fallback + dashboard merge endpoint + /file/<machine> open."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.home = self.tmp / "dasteam"
        self.home.mkdir()
        self.cwd = self.tmp / "member-cwd"
        self.cwd.mkdir()
        self.scratch = self.tmp / "scratch"
        self.scratch.mkdir()
        (self.home / "config.toml").write_text(
            f'[machine]\nname = "box-scan"\n[scratch]\nroot = "{self.scratch}"\n',
            encoding="utf-8",
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "DASTEAM_", "GROK"))}
        patch = mock.patch.dict(os.environ, {**env, "DASTEAM_ALLOW_UNSAFE_FS": "1"}, clear=True)
        patch.start()
        self.addCleanup(patch.stop)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team-t", "")
        self.store.create_managed_team(host="box-scan", topic="team-t", socket="dasteam", bridge_token="btok")
        self.store.add_managed_member(topic="team-t", name="Saturn", cli="agy", role="developer", cwd=str(self.cwd))

        # Pre-join file (older mtime): must NOT appear in scan.
        old_md = self.cwd / "ancient.md"
        old_md.write_text("# Old\n", encoding="utf-8")
        os.utime(old_md, (1000.0, 1000.0))

        self.store.join_session(session_id="agy-1", agent="Saturn", topics=["team-t"], cli="agy")
        self.joined_at = self.store.get_session(session_id="agy-1")["joined_at"]

        # Post-join files: in cwd, in Saturn-* scratch tree, skipped in .git, skipped in other member's scratch tree.
        self.cwd_md = self.cwd / "report.md"
        self.cwd_md.write_text("# Report\nhello\n", encoding="utf-8")
        os.utime(self.cwd_md, (self.joined_at + 10.0, self.joined_at + 10.0))

        saturn_tree = self.scratch / "Saturn-work"
        saturn_tree.mkdir()
        self.scratch_md = saturn_tree / "notes.markdown"
        self.scratch_md.write_text("# Scratch Notes\n", encoding="utf-8")
        os.utime(self.scratch_md, (self.joined_at + 20.0, self.joined_at + 20.0))

        other_tree = self.scratch / "Mars-work"
        other_tree.mkdir()
        other_md = other_tree / "mars.md"
        other_md.write_text("# Mars\n", encoding="utf-8")
        os.utime(other_md, (self.joined_at + 30.0, self.joined_at + 30.0))

        git_dir = self.cwd / ".git"
        git_dir.mkdir()
        git_md = git_dir / "ignored.md"
        git_md.write_text("# Ignored\n", encoding="utf-8")
        os.utime(git_md, (self.joined_at + 40.0, self.joined_at + 40.0))

        # Start real Bridge + Dashboard HTTP servers.
        self.bridge = Bridge(
            self.store, self.cfg, managed=_StubManaged(self.store, "box-scan", "team-t"), interval_s=60.0
        )
        self.b_srv = make_server(self.bridge, f"127.0.0.1:{_free_port()}")
        self.b_thread = threading.Thread(target=self.b_srv.serve_forever, daemon=True)
        self.b_thread.start()
        self.addCleanup(lambda: (self.b_srv.shutdown(), self.b_srv.server_close(), self.b_thread.join(5)))

        self.dash = Dashboard(self.store, self.cfg)
        self.w_port = _free_port()
        self.w_srv = ThreadingHTTPServer(("127.0.0.1", self.w_port), make_handler(self.dash, LOCAL_HOSTS))
        self.w_srv.daemon_threads = True
        self.w_thread = threading.Thread(target=self.w_srv.serve_forever, daemon=True)
        self.w_thread.start()
        self.addCleanup(lambda: (self.w_srv.shutdown(), self.w_srv.server_close(), self.w_thread.join(5)))

    def _dash_get(self, path: str, *, token: str | None = None) -> tuple[int, dict[str, object]]:
        conn = http.client.HTTPConnection("127.0.0.1", self.w_port, timeout=10.0)
        hdrs = {"Host": f"127.0.0.1:{self.w_port}"}
        if token is not None:
            hdrs["X-Dasteam-Token"] = token
        try:
            conn.request("GET", path, headers=hdrs)
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode("utf-8"))
        finally:
            conn.close()

    def test_scan_merges_with_store_and_opens_file_from_machine(self) -> None:
        # Requires page token.
        code, _ = self._dash_get("/term/team-t/Saturn/md-files")
        self.assertEqual(code, 403)

        # Record a hook read on cwd_md and a hook subagent write on another file.
        cwd_real = str(self.cwd_md.resolve())
        scratch_real = str(self.scratch_md.resolve())
        sub_md = self.cwd / "sub.md"
        sub_md.write_text("# Subagent\n", encoding="utf-8")
        os.utime(sub_md, (self.joined_at - 100.0, self.joined_at - 100.0))  # pre-join mtime, only in hook store
        sub_real = str(sub_md.resolve())

        self.store.record_member_md_file(
            agent="Saturn", machine="box-scan", path=cwd_real, op="read", at=self.joined_at + 5.0
        )
        self.store.record_member_md_file(
            agent="Saturn.helper", machine="box-scan", path=sub_real, op="create", at=self.joined_at + 50.0,
            parent="Saturn",
        )

        code, data = self._dash_get("/term/team-t/Saturn/md-files", token=self.dash.token)
        self.assertEqual(code, 200)
        files = data["files"]
        by_path = {f["path"]: f for f in files}
        # Scan found cwd report.md & Saturn-work/notes.markdown; excluded ancient.md, Mars-work/mars.md, .git/ignored.md.
        self.assertIn(cwd_real, by_path)
        self.assertIn(scratch_real, by_path)
        self.assertIn(sub_real, by_path)
        self.assertEqual(len(by_path), 3)
        # Merged cwd_real has BOTH hook last_read_at AND scan last_write_at!
        self.assertAlmostEqual(by_path[cwd_real]["last_read_at"], self.joined_at + 5.0, places=2)
        self.assertAlmostEqual(by_path[cwd_real]["last_write_at"], self.joined_at + 10.0, places=2)
        # Scan-only scratch_real has writes only (last_read_at is None).
        self.assertIsNone(by_path[scratch_real]["last_read_at"])
        self.assertAlmostEqual(by_path[scratch_real]["last_write_at"], self.joined_at + 20.0, places=2)
        # Sub-agent badge preserved.
        self.assertEqual(by_path[sub_real]["subagent"], "Saturn.helper")

        # Clicking the entry opens the file from its machine via /file/<machine>?path=...
        entry = by_path[scratch_real]
        q = urllib.parse.urlencode({"path": entry["path"]})
        code2, fdata = self._dash_get(f"/file/{entry['machine']}?{q}", token=self.dash.token)
        self.assertEqual(code2, 200)
        self.assertEqual(fdata["text"], "# Scratch Notes\n")

        # Fail-open when bridge is offline: still returns store rows!
        self.store.update_managed_team(host="box-scan", topic="team-t", bridge_url="http://127.0.0.1:1")
        code3, data3 = self._dash_get("/api/member-md-files?topic=team-t&name=Saturn", token=self.dash.token)
        self.assertEqual(code3, 200)
        self.assertEqual({f["path"] for f in data3["files"]}, {cwd_real, sub_real})

    def test_multi_team_host_bridge_routes_md_files_per_team(self) -> None:
        """One HostBridge serving two managed teams routes /md-files/<NAME>?team=<T> and /md-files/<T>/<NAME>."""
        home2 = self.tmp / "multi-home"
        home2.mkdir()
        cwd_a = self.tmp / "multi-cwd-a"
        cwd_b = self.tmp / "multi-cwd-b"
        cwd_a.mkdir()
        cwd_b.mkdir()
        (home2 / "config.toml").write_text('[machine]\nname = "box-multi"\n', encoding="utf-8")
        cfg2 = load_config(home=home2, allow_unsafe_fs=True)
        store2 = LocalStore(cfg2)
        self.addCleanup(store2.close)
        store2.create_topic("team-a", "")
        store2.create_topic("team-b", "")
        store2.create_managed_team(host="box-multi", topic="team-a", socket="sock-a", bridge_token="tok-a")
        store2.create_managed_team(host="box-multi", topic="team-b", socket="sock-b", bridge_token="tok-b")
        store2.add_managed_member(topic="team-a", name="Saturn", cli="agy", role="developer", cwd=str(cwd_a))
        store2.add_managed_member(topic="team-b", name="Mars", cli="agy", role="developer", cwd=str(cwd_b))
        store2.join_session(session_id="ma-1", agent="Saturn", topics=["team-a"], cli="agy")
        store2.join_session(session_id="mb-1", agent="Mars", topics=["team-b"], cli="agy")
        t_a = store2.get_session(session_id="ma-1")["joined_at"]
        t_b = store2.get_session(session_id="mb-1")["joined_at"]

        alpha = cwd_a / "alpha.md"
        alpha.write_text("# Alpha\n", encoding="utf-8")
        os.utime(alpha, (t_a + 15.0, t_a + 15.0))
        beta = cwd_b / "beta.md"
        beta.write_text("# Beta\n", encoding="utf-8")
        os.utime(beta, (t_b + 15.0, t_b + 15.0))

        hb = HostBridge(
            store2,
            cfg2,
            host="box-multi",
            interval_s=60.0,
            managed=lambda topic: _StubManaged(store2, "box-multi", topic),
        )
        hb_port = _free_port()
        hb_srv = make_server(hb, f"127.0.0.1:{hb_port}")
        hb_thread = threading.Thread(target=hb_srv.serve_forever, daemon=True)
        hb_thread.start()
        self.addCleanup(lambda: (hb_srv.shutdown(), hb_srv.server_close(), hb_thread.join(5)))

        dash2 = Dashboard(store2, cfg2)
        w2_port = _free_port()
        w2_srv = ThreadingHTTPServer(("127.0.0.1", w2_port), make_handler(dash2, LOCAL_HOSTS))
        w2_srv.daemon_threads = True
        w2_thread = threading.Thread(target=w2_srv.serve_forever, daemon=True)
        w2_thread.start()
        self.addCleanup(lambda: (w2_srv.shutdown(), w2_srv.server_close(), w2_thread.join(5)))

        def get_from(port: int, path: str, headers: dict[str, str]) -> tuple[int, dict[str, object]]:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10.0)
            try:
                conn.request("GET", path, headers={"Host": f"127.0.0.1:{port}", **headers})
                resp = conn.getresponse()
                return resp.status, json.loads(resp.read().decode("utf-8"))
            finally:
                conn.close()

        # Dashboard routes each team to its own Bridge on the shared HostBridge.
        c_a, d_a = get_from(w2_port, "/term/team-a/Saturn/md-files", {"X-Dasteam-Token": dash2.token})
        c_b, d_b = get_from(w2_port, "/term/team-b/Mars/md-files", {"X-Dasteam-Token": dash2.token})
        self.assertEqual((c_a, c_b), (200, 200))
        self.assertEqual([f["path"] for f in d_a["files"]], [str(alpha.resolve())])
        self.assertEqual([f["path"] for f in d_b["files"]], [str(beta.resolve())])

        # Direct HostBridge routes: both /md-files/<topic>/<NAME> and /md-files/<NAME>?team=<topic>.
        sc1, b1 = get_from(hb_port, "/md-files/team-b/Mars", {"Authorization": "Bearer tok-b"})
        self.assertEqual(sc1, 200)
        self.assertEqual([f["path"] for f in b1["files"]], [str(beta.resolve())])

        sc2, b2 = get_from(hb_port, "/md-files/Mars?team=team-b", {"Authorization": "Bearer tok-b"})
        self.assertEqual(sc2, 200)
        self.assertEqual([f["path"] for f in b2["files"]], [str(beta.resolve())])

        # Cross-team token or mismatched topic is rejected with 403.
        sc3, _ = get_from(hb_port, "/md-files/team-b/Mars", {"Authorization": "Bearer tok-a"})
        sc4, _ = get_from(hb_port, "/md-files/team-b/Mars?team=team-a", {"Authorization": "Bearer tok-b"})
        self.assertEqual((sc3, sc4), (403, 403))

        # Opening either team's file via /file/<machine> succeeds on the shared HostBridge.
        for target, expected in ((alpha, "# Alpha\n"), (beta, "# Beta\n")):
            q = urllib.parse.urlencode({"path": str(target.resolve())})
            scf, fd = get_from(w2_port, f"/file/box-multi?{q}", {"X-Dasteam-Token": dash2.token})
            self.assertEqual(scf, 200)
            self.assertEqual(fd["text"], expected)


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestTerminalCardMdDropdownJS(unittest.TestCase):
    """Node DOM tests for the terminal card header .md drop-down, written/all filter, sorting, and .fcard open."""

    def test_dropdown_filter_sorting_subagent_age_and_open_machine_file(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const page = fs.readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

class Node {
  constructor(tag, id = "") {
    this.tag = String(tag).toLowerCase();
    this.id = id;
    this.hidden = false;
    this.disabled = false;
    this.textContent = "";
    this.title = "";
    this.className = "";
    this.children = [];
    this.parentNode = null;
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.on = {};
    this.classes = new Set();
    const self = this;
    this.classList = {
      add(k) { self.classes.add(k); },
      remove(k) { self.classes.delete(k); },
      contains(k) { return self.classes.has(k); },
    };
  }
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "class") { this.className = String(v); for (const c of String(v).split(/\s+/).filter(Boolean)) this.classes.add(c); }
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
      this.dataset[camel] = String(v);
    }
  }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  detach() {
    if (this.parentNode) {
      this.parentNode.children = this.parentNode.children.filter(x => x !== this);
      this.parentNode = null;
    }
  }
  append(...kids) {
    for (const k of kids.flat()) {
      if (k == null) continue;
      if (typeof k === "string" || typeof k === "number") { this.textContent += String(k); continue; }
      if (k.detach) k.detach();
      k.parentNode = this;
      this.children.push(k);
    }
  }
  replaceChildren(...kids) {
    for (const c of this.children) c.parentNode = null;
    this.children = [];
    this.append(...kids);
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  click() { for (const f of this.on.click || []) f({ stopPropagation() {}, preventDefault() {}, target: this }); }
  getBoundingClientRect() { return { left: 100, right: 160, top: 40, bottom: 64, width: 60, height: 24 }; }
  contains(n) { let cur = n; while (cur) { if (cur === this) return true; cur = cur.parentNode; } return false; }
  all() { return [this, ...this.children.flatMap(c => c.all())]; }
}

const mdmenuNode = new Node("div", "mdmenu");
const document = {
  getElementById: id => id === "mdmenu" ? mdmenuNode : new Node("div", id),
  createElement: tag => new Node(tag),
  createElementNS: (_ns, tag) => new Node(tag),
  addEventListener: () => {},
  activeElement: null,
};
const window = { innerWidth: 1200, innerHeight: 800, addEventListener: () => {} };
const el = (tag, attrs, ...kids) => {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === "class") e.setAttribute("class", v);
    else if (k === "text") e.textContent = String(v);
    else if (k === "title") e.title = String(v);
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  e.append(...kids.flat().filter(k => k != null));
  return e;
};
const TERM_CONTROLS = { start: null, stop: null, restart: null, reset: null, remove: null };
const termId = (t, k) => `term:${t}/${k}`;
const speechMic = () => new Node("button");
const openDir = () => {};
const termControl = () => {};
const termClose = () => {};
const termRetryCopy = () => {};
const hideCard = () => {};
const closeJobMenu = () => {};
const jobMenuPlace = (x, y) => [x, y];
const openedFiles = [];
const openMachineFile = (machine, path, at, opts) => { openedFiles.push({ machine, path, at, opts }); };

const sampleNow = 10000;
const sampleResp = {
  member: "Saturn",
  topic: "team-t",
  now: sampleNow,
  scan_note: "Directory scan fallback tracks writes only.",
  files: [
    { path: "/repo/only-read.md", machine: "box-a", last_write_at: null, last_read_at: sampleNow - 20, created: false, subagent: null, updated_at: sampleNow - 20 },
    { path: "/repo/read-later.md", machine: "box-a", last_write_at: sampleNow - 7200, last_read_at: sampleNow - 180, created: false, subagent: null, updated_at: sampleNow - 180 },
    { path: "/repo/written-top.md", machine: "box-b", last_write_at: sampleNow - 600, last_read_at: null, created: true, subagent: "Saturn.sub", updated_at: sampleNow - 600 },
  ],
};
const termGet = async (route, params) => {
  assert.equal(route, "term/team-t/Saturn/md-files");
  return sampleResp;
};

eval(
  pick(/^const mdMenu = .*$/m).replace("const ", "var ") + "\n" +
  ["mdAge", "mdFileTimestamp", "mdFilterFiles", "mdFileActionLabel", "mdShortPath",
   "mdMenuItems", "renderMdMenu", "closeMdMenu", "openMdMenu", "toggleMdMenu", "cardGlyph", "termChatIcon", "termChatSetIcon", "termChatCaps", "termChatPrimaryMode", "termChatComposerSync", "speechShow", "termChatMount", "termCard"].map(fn).join("\n")
);

(async () => {
  assert.ok(page.includes('id="mdmenu"'), "web_page.html must declare #mdmenu");
  const c = termCard("team-t", "Saturn");
  assert.ok(c.mdBtn, "terminal card must expose mdBtn");
  assert.equal(c.mdBtn.getAttribute("aria-label"), ".md files");
  assert.equal(c.mdBtn.title, "Markdown files written or read by this member and its sub-agents");
  assert.equal(c.mdBtn.getAttribute("aria-haspopup"), "menu");
  assert.equal(c.mdBtn.getAttribute("aria-expanded"), "false");
  assert.equal(c.mdBtn.all().map(n => n.textContent).join("").trim(), "▾", ".md button shows caret only without .md text");
  const mdSvg = c.mdBtn.all().find(n => n.tag === "svg");
  assert.ok(mdSvg, ".md button renders inline writing-pencil <svg>");
  assert.equal(mdSvg.getAttribute("viewBox"), "0 0 16 16");
  assert.equal(mdSvg.getAttribute("stroke"), "currentColor");
  assert.equal(mdSvg.getAttribute("fill"), "none");
  assert.equal(mdSvg.getAttribute("aria-hidden"), "true");

  assert.ok(c.filesBtn, "terminal card must expose filesBtn");
  assert.equal(c.filesBtn.getAttribute("aria-label"), "Files");
  assert.equal(c.filesBtn.title, "browse the member's working directory");
  assert.equal(c.filesBtn.all().map(n => n.textContent).join("").trim(), "", "Files button has no text label");
  const filesSvg = c.filesBtn.all().find(n => n.tag === "svg");
  assert.ok(filesSvg, "Files button renders inline document <svg>");
  assert.equal(filesSvg.getAttribute("viewBox"), "0 0 16 16");
  assert.equal(filesSvg.getAttribute("stroke"), "currentColor");
  assert.equal(filesSvg.getAttribute("fill"), "none");
  assert.equal(filesSvg.getAttribute("aria-hidden"), "true");

  // Default filter is 'written': excludes only-read.md, sorts descending by last_write_at.
  c.mdBtn.click();
  await new Promise(r => setImmediate(r));
  assert.ok(mdmenuNode.classList.contains("on"));
  assert.equal(mdMenu.filter, "written");
  const writtenRows = mdmenuNode.all().filter(n => n.classes.has("mdrow"));
  assert.equal(writtenRows.length, 2);
  assert.ok(writtenRows[0].title.includes("box-b:/repo/written-top.md"));
  assert.ok(writtenRows[0].all().some(n => n.textContent === "Saturn.sub"), "subagent badge shown");
  assert.ok(writtenRows[0].all().some(n => n.textContent === "10 m"), "compact age shown");
  assert.ok(writtenRows[1].title.includes("box-a:/repo/read-later.md"));
  assert.ok(writtenRows[1].all().some(n => n.textContent === "2 h"));

  // Toggle to 'read or written' (all): shows all 3, sorted by max(last_write_at, last_read_at).
  const allBtn = mdmenuNode.all().find(n => n.dataset && n.dataset.filter === "all");
  assert.ok(allBtn, "must have 'read or written' toggle button");
  allBtn.click();
  assert.equal(mdMenu.filter, "all");
  const allRows = mdmenuNode.all().filter(n => n.classes.has("mdrow"));
  assert.equal(allRows.length, 3);
  assert.deepEqual(
    allRows.map(r => r.title),
    ["box-a:/repo/only-read.md", "box-a:/repo/read-later.md", "box-b:/repo/written-top.md"]
  );
  assert.ok(allRows[0].all().some(n => n.textContent === "<1 m"));

  // Clicking a row opens the file from its machine via openMachineFile and closes the menu.
  allRows[2].click();
  assert.equal(mdmenuNode.classList.contains("on"), false);
  assert.deepEqual(openedFiles, [{ machine: "box-b", path: "/repo/written-top.md", at: null, opts: { opener: c.id } }]);

  // Empty state renders cleanly when no files are recorded.
  const emptyItems = mdMenuItems(c, { filter: "written", loading: false, error: "", files: [], now: sampleNow, scanNote: "" }, () => {}, () => {});
  assert.ok(emptyItems.some(n => n && n.classes && n.classes.has("mdempty")));
})().catch(e => { console.error(e); process.exit(1); });
"""
        res = subprocess.run(["node", "-e", script, str(PAGE)], capture_output=True, text=True, timeout=30)
        self.assertEqual(res.returncode, 0, msg=f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}")


if __name__ == "__main__":
    unittest.main()
