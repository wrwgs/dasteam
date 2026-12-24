"""The PreToolUse hook that lets a member's sub-agent start only with its brief and work only once it
is registered, and its installation."""

from __future__ import annotations

import io
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations
from dasteam.adapters.subagent_guard import guard_command, only_registers
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.store.db import LocalStore

BIN = Path(__file__).resolve().parents[1] / "bin" / "dasteam"
BRIEF = {"goal": "g", "done": "d", "cap": "1h"}

REGISTERS = (
    "msg brief 12", "msg join --as Priam.scout --subagent-id a-1 --status 'read; then write'",
    "msg --as Priam.scout brief 12", "msg --json brief 12", "/opt/x/bin/msg join --as Priam.scout 2>&1",
    "cd /a && msg brief 12", "DASTEAM_AS=Priam.scout msg brief 12 2>/dev/null; msg join \\\n --as Priam.scout",
    "msg brief 12\nmsg join --status 'two\nlines'",
    "msg brief 12 && msg join --as Priam.scout --subagent-id a-1 --status 'read'",
)
OTHERS = (
    "ls", "", None, 7, "cd /a", "msg send --to Priam x", "msg", "msg --as brief send x", "msg brief 12; ls",
    "msg brief 12\nrm -rf /a", "msg brief 12 | sh", "msg join --status \"$(rm /a)\"", "msg join --status `ls`",
    "msg brief 12 > /a/b", "msg brief 12 & ls", "msg brief 'open", "xmsg brief 12", "msg brief <(ls)",
)


class TestSubagentGuard(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.home = self.tmp / "dasteam"
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "DASTEAM_", "GROK"))}
        patch = mock.patch.dict(os.environ, {**env, "DASTEAM_ALLOW_UNSAFE_FS": "1"}, clear=True)
        patch.start()
        self.addCleanup(patch.stop)
        self.store = LocalStore(load_config(home=self.home, allow_unsafe_fs=True))
        self.addCleanup(self.store.close)
        self.store.create_topic("team-t", "")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], cli="claude")

    def raw(self, stdin: str, cli: str = "claude") -> str:
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(stdin)), redirect_stdout(out):
            self.assertEqual(run_cli(["--home", str(self.home), "hook", "subagent-guard", cli]), 0)
        return out.getvalue()

    def refusal(self, tool: str, tool_input: object, cli: str = "claude", **fields: object) -> str:
        """The reason the call is refused with; empty when the hook says nothing about it."""
        out = self.raw(json.dumps({"session_id": "p-sid", "hook_event_name": "PreToolUse", "tool_name": tool,
                                   "tool_input": tool_input, **fields}), cli)
        if not out:
            return ""
        res = json.loads(out)["hookSpecificOutput"]
        self.assertEqual((res["hookEventName"], res["permissionDecision"]), ("PreToolUse", "deny"))
        return res["permissionDecisionReason"]

    def launch(self, prompt: str, tool: str = "Agent", **fields: object) -> str:
        return self.refusal(tool, {"description": "d", "prompt": prompt, "subagent_type": "general-purpose"}, **fields)

    def inside(self, tool: str, tool_input: object, agent_type: str = "general-purpose", **fields: object) -> str:
        return self.refusal(tool, tool_input, agent_id="a-1", agent_type=agent_type, **fields)

    def task(self, owner: str = "Priam.scout", brief: dict[str, str] | None = BRIEF) -> int:
        return self.store.add_task(topic="team-t", title="scout", owner=owner, assigner="Priam", brief=brief)["id"]

    # At the launch -----------------------------------------------------------------------

    def test_a_launch_without_a_brief_is_refused(self) -> None:
        tid = self.task()
        for prompt in ("", "Find the parser.", "Find the parser. You are Priam.scout. Run `msg brief 1` and follow it.",
                       "You are Priam.scout. Find the parser."):
            with self.subTest(prompt=prompt):
                why = self.launch(prompt)
                self.assertIn("msg task add --to Priam.<name>", why)
                self.assertIn("You are Priam.<name>. Run `msg brief <task-id>` and follow it.", why)
        self.assertIn("msg task add", self.launch("Find the parser.", tool="Task"))  # its former name
        self.assertIn("msg task add", self.refusal("Agent", {"prompt": "Find it."}))  # the default type
        self.assertEqual(self.launch(f"You are Priam.scout. Run `msg brief {tid}` and follow it.\nStart at src/a.py."), "")
        self.assertEqual(self.launch(f"You are priam.scout. Run msg brief #{tid} and follow it."), "")

    def test_the_task_of_the_brief_line_must_be_the_subagents_open_brief(self) -> None:
        def line(name: str, tid: int) -> str:
            return f"You are {name}. Run `msg brief {tid}` and follow it."

        self.assertIn("task #99 is not Priam.scout's", self.launch(line("Priam.scout", 99)))
        self.assertIn("is not Priam.scout's", self.launch(line("Priam.scout", self.task("Priam.other"))))
        self.assertIn("Hector.scout is not a sub-agent of Priam", self.launch(line("Hector.scout", self.task())))
        self.assertIn("is no brief yet", self.launch(line("Priam.scout", self.task(brief=None))))
        done = self.task()
        self.store.update_task(task_id=done, actor="Priam", state="done")
        self.assertIn(f"task #{done} is done", self.launch(line("Priam.scout", done)))

    def test_the_clis_own_helpers_and_strangers_launch_freely(self) -> None:
        for kind in ("Explore", "Plan", "web-fetch", "claude-code-guide", "statusline-setup"):
            self.assertEqual(self.refusal("Agent", {"prompt": "Find it.", "subagent_type": kind}), "")
        self.assertEqual(self.launch("Find it.", session_id="stranger"), "")
        self.store.leave_session(session_id="p-sid")
        self.assertEqual(self.launch("Find it."), "")

    # In the sub-agent --------------------------------------------------------------------

    def test_an_unregistered_subagents_calls_are_refused(self) -> None:
        self.task()
        for tool, tool_input in (("Bash", {"command": "ls"}), ("Read", {"file_path": "/a"}), ("Edit", {}),
                                 ("mcp__x__y", {}), ("SendMessage", {"to": "main"})):
            with self.subTest(tool=tool):
                self.assertIn("msg join --as Priam.<name> --subagent-id a-1", self.inside(tool, tool_input))
        for tool in ("Skill", "ToolSearch", "REPL", "Poll", "SubagentHandback"):
            self.assertEqual(self.inside(tool, {}), "")
        self.assertEqual(self.inside("Bash", {"command": "msg brief 1"}), "")

        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="claude")
        self.assertEqual(self.inside("Bash", {"command": "ls"}), "")
        self.store.leave_session(session_id="a-1")
        self.assertIn("not registered", self.inside("Bash", {"command": "ls"}))

    def test_a_registered_subagent_without_a_brief_is_refused(self) -> None:
        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="claude")
        self.assertIn("Priam.scout has no task that is its brief", self.inside("Read", {"file_path": "/a"}))
        self.task()
        self.assertEqual(self.inside("Read", {"file_path": "/a"}), "")

    def test_a_registered_subagent_launches_by_brief_too(self) -> None:
        self.task()
        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="claude")
        self.assertIn("msg task add --to Priam.<name>", self.inside("Agent", {"prompt": "Find it."}))

    def test_helpers_internal_agents_and_members_work_freely(self) -> None:
        self.assertEqual(self.inside("Read", {"file_path": "/a"}, agent_type="Explore"), "")
        self.assertEqual(self.refusal("Read", {"file_path": "/a"}, agent_id="a-1"), "")  # no type: internal
        self.assertEqual(self.refusal("Read", {"file_path": "/a"}), "")
        self.assertEqual(self.inside("Read", {"file_path": "/a"}, session_id="stranger"), "")

    def test_only_the_registration_commands_pass_before_it(self) -> None:
        for command in REGISTERS:
            with self.subTest(command=command):
                self.assertTrue(only_registers(command))
        for command in OTHERS:
            with self.subTest(command=command):
                self.assertFalse(only_registers(command))

    # Codex ------------------------------------------------------------------------------

    def spawn(self, tool: str = "spawn_agent", **tool_input: object) -> str:
        return self.refusal(tool, tool_input, cli="codex")

    def test_codex_launches_by_brief(self) -> None:
        line = f"You are Priam.scout. Run `msg brief {self.task()}` and follow it."
        self.assertIn("msg task add --to Priam.<name>", self.spawn(message="Find the parser."))
        self.assertIn("msg task add --to Priam.<name>", self.spawn())
        self.assertIn("is not Priam.other's", self.spawn(message=line.replace("scout", "other")))
        self.assertEqual(self.spawn(message=line), "")
        self.assertEqual(self.spawn(items=[{"type": "text", "text": line}]), "")
        self.assertEqual(self.spawn(message="Find it.", agent_type="explorer"), "")

    def test_codex_shows_its_second_spawn_tools_message_only_encrypted(self) -> None:
        for tool in ("spawn_agent", "agentsspawn_agent"):
            self.assertIn("Priam.scout has none open", self.spawn(tool, task_name="scout", message="gAAAAABn"))
        self.task(brief=None)
        self.assertIn("Priam.scout has none open", self.spawn(task_name="scout", message="gAAAAABn"))
        self.assertIn("has none open", self.spawn(task_name="-x y", message="gAAAAABn"))  # no name of a member
        self.task()
        self.assertEqual(self.spawn(task_name="scout", message="gAAAAABn"), "")

    def test_an_unregistered_codex_subagents_calls_are_refused(self) -> None:
        self.task()
        self.store.join_session(session_id="c-sid", agent="Hector", topics=["team-t"], cli="codex")
        call = {"cli": "codex", "session_id": "c-sid", "agent_type": "default"}
        for tool, tool_input in (("Bash", {"command": "ls"}), ("apply_patch", {"command": "x"})):
            self.assertIn("msg join --as Hector.<name> --subagent-id a-1", self.inside(tool, tool_input, **call))
        chained = "msg brief 1 && msg join --as Hector.scout --subagent-id a-1 --status 'x'"
        self.assertIn("in one call or two", self.inside("Bash", {"command": "ls"}, **call))
        for command in ("msg brief 1", "bash -lc 'msg brief 1'", chained, f'bash -lc "{chained}"'):
            self.assertEqual(self.inside("Bash", {"command": command}, **call), "")
        self.assertIn("not registered", self.inside("Bash", {"command": "bash -lc 'msg brief 1; ls'"}, **call))

    # The hook ----------------------------------------------------------------------------

    def test_it_fails_open_and_has_an_off_switch(self) -> None:
        for stdin in ("", "[]", "{", "{}"):
            self.assertEqual(self.raw(stdin), "")
        with mock.patch("dasteam.adapters.subagent_guard.open_store", side_effect=OSError("no store")):
            self.assertEqual(self.launch("Find it."), "")
        with mock.patch.dict(os.environ, {"DASTEAM_SUBAGENT_GUARD": "off"}):
            self.assertEqual(self.launch("Find it."), "")
            self.assertEqual(self.inside("Bash", {"command": "ls"}), "")

    def timed(self, *args: str) -> tuple[str, float]:
        """What the hook's own process prints about a launch without a brief, and how long it took."""
        launch = {"session_id": "p-sid", "tool_name": "Agent", "tool_input": {"prompt": "Find it."}}
        begin = time.monotonic()
        res = subprocess.run([sys.executable, str(BIN), *args, "hook", "subagent-guard", "claude"],
                             input=json.dumps(launch), capture_output=True, text=True, timeout=60)
        self.assertEqual((res.returncode, res.stderr), (0, ""))
        return res.stdout, time.monotonic() - begin

    def test_a_store_that_does_not_answer_lets_the_call_pass_within_the_limit(self) -> None:
        self.assertIn("deny", self.timed("--home", str(self.home))[0])  # the control: a store that answers
        with socket.create_server(("127.0.0.1", 0)) as silent:  # accepts, never replies; its own limit is 30 s
            out, took = self.timed("--url", f"http://127.0.0.1:{silent.getsockname()[1]}")
        self.assertEqual(out, "")
        self.assertGreater(took, 1.9)
        self.assertLess(took, 8)

    def test_a_locked_database_lets_the_call_pass_within_the_limit(self) -> None:
        self.store.close()
        lock = sqlite3.connect(self.home / "state.db", isolation_level=None)
        self.addCleanup(lock.close)
        lock.execute("PRAGMA locking_mode=EXCLUSIVE")
        lock.execute("BEGIN EXCLUSIVE")
        with mock.patch("dasteam.adapters.subagent_guard.STORE_LIMIT_S", 0.5):
            begin = time.monotonic()
            self.assertEqual(self.launch("Find it."), "")
            self.assertLess(time.monotonic() - begin, 4)  # the database's own limit is 5 s

    def shell(self, command: str, payload: dict[str, object]) -> str:
        res = subprocess.run(["/bin/sh", "-c", command], input=json.dumps(payload), capture_output=True, text=True, timeout=30)
        self.assertEqual((res.returncode, res.stderr), (0, ""))
        return res.stdout

    def test_the_installed_command_refuses_and_starts_nothing_for_a_members_own_call(self) -> None:
        command = guard_command(f"{BIN} --home {self.home}", "claude")
        launch = {"session_id": "p-sid", "tool_name": "Agent", "tool_input": {"prompt": "Find 'it' \\ 100%\n"}}
        call = {"session_id": "p-sid", "agent_id": "a-1", "agent_type": "claude", "tool_name": "Read", "tool_input": {}}
        for payload in (launch, call):
            self.assertEqual(json.loads(self.shell(command, payload))["hookSpecificOutput"]["permissionDecision"], "deny")
        marker = self.tmp / "started"
        probe = guard_command(f"touch {marker};:", "claude")
        self.shell(probe, {"session_id": "p-sid", "tool_name": "Bash", "tool_input": {"command": "ls"}})
        self.assertFalse(marker.exists())
        self.shell(probe, call)
        self.assertTrue(marker.exists())

    def test_the_installer_wires_it_for_every_tool(self) -> None:
        home = self.tmp / "user"
        for _ in range(2):  # the second run changes nothing
            actions = install_cli_integrations(["claude", "codex"], home_dir=home)
            for cli, path in (("claude", ".claude/settings.json"), ("codex", ".codex/hooks.json")):
                entries = json.loads((home / path).read_text(encoding="utf-8"))["hooks"]["PreToolUse"]
                [entry] = [e for e in entries if f"hook subagent-guard {cli}" in e["hooks"][0]["command"]]
                self.assertEqual(entry["matcher"], "*")
        for cli in ("claude", "codex"):
            self.assertIn(f"{cli} sub-agent guard unchanged", "\n".join(actions))
        self.assertIn("`dasteam hook trust codex`", "\n".join(actions))
        self.assertNotIn("hook trust", "\n".join(install_cli_integrations(["claude"], home_dir=home)))

    def trust(self, answer: str, *args: str) -> tuple[int, str, str]:
        """`dasteam hook trust codex` against a `codex` whose app-server prints `answer` to the third request."""
        bin_dir = self.tmp / "codex-bin"
        bin_dir.mkdir(exist_ok=True)
        (bin_dir / "answer").write_text(answer + "\n", encoding="utf-8")
        codex = bin_dir / "codex"
        codex.write_text(f"#!/bin/sh\nread a; echo '{{\"id\":1,\"result\":{{}}}}'; read b; read c\n"
                         f"case \"$1$c\" in app-server*hooks/list*) cat '{bin_dir}/answer';; esac\n", encoding="utf-8")
        codex.chmod(0o755)
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"PATH": f"{bin_dir}:/usr/bin:/bin"}), redirect_stdout(out), redirect_stderr(err):
            code = run_cli([*args, "hook", "trust", "codex"])
        return code, out.getvalue(), err.getvalue()

    def test_hook_trust_tells_which_hooks_codex_skips(self) -> None:
        def answer(**states: str) -> str:
            hooks = [{"eventName": event, "sourcePath": "/h/hooks.json", "command": f"/d/bin/dasteam hook {event} codex",
                      "enabled": state != "off", "trustStatus": "trusted" if state == "off" else state}
                     for event, state in states.items()]
            other = {"eventName": "stop", "sourcePath": "/h/hooks.json", "command": "beep", "enabled": True,
                     "trustStatus": "untrusted"}  # not dasteam's: not listed
            return json.dumps({"id": 2, "result": {"data": [{"cwd": "/", "hooks": [*hooks, other]}]}})

        code, out, _ = self.trust(answer(stop="trusted", preToolUse="managed"))
        self.assertEqual((code, out), (0, "stop: trusted (/h/hooks.json)\npreToolUse: managed (/h/hooks.json)\n"))
        code, out, _ = self.trust(answer(stop="trusted", preToolUse="untrusted", subagentStart="modified", subagentStop="off"))
        self.assertEqual(code, 1)
        self.assertIn("preToolUse: untrusted", out)
        self.assertIn("subagentStop: disabled", out)
        self.assertIn("Codex skips 3 of 4", out)
        code, out, _ = self.trust(answer())
        self.assertEqual((code, "no dasteam hooks" in out), (1, True))
        code, out, _ = self.trust(answer(stop="modified"), "--json")
        self.assertEqual((code, json.loads(out)[0]["state"]), (1, "modified"))
        for bad in ("", json.dumps({"id": 2, "error": {"message": "unknown method"}})):
            code, out, err = self.trust(bad)
            self.assertEqual((code, out), (69, ""))
            self.assertIn("cannot ask Codex for its hooks", err)


if __name__ == "__main__":
    unittest.main()
