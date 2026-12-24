"""The PreToolUse hook that lets a member's sub-agent start only with its brief and work only once it
is registered, and its installation."""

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

    # The hook ----------------------------------------------------------------------------

    def test_it_fails_open_and_has_an_off_switch(self) -> None:
        for stdin in ("", "[]", "{", "{}"):
            self.assertEqual(self.raw(stdin), "")
        with mock.patch("dasteam.adapters.subagent_guard.open_store", side_effect=OSError("no store")):
            self.assertEqual(self.launch("Find it."), "")
        with mock.patch.dict(os.environ, {"DASTEAM_SUBAGENT_GUARD": "off"}):
            self.assertEqual(self.launch("Find it."), "")
            self.assertEqual(self.inside("Bash", {"command": "ls"}), "")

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
            actions = install_cli_integrations(["claude"], home_dir=home)
            entries = json.loads((home / ".claude" / "settings.json").read_text(encoding="utf-8"))["hooks"]["PreToolUse"]
            [entry] = [e for e in entries if "subagent-guard" in e["hooks"][0]["command"]]
            self.assertEqual(entry["matcher"], "*")
        self.assertIn("sub-agent guard unchanged", "\n".join(actions))


if __name__ == "__main__":
    unittest.main()
