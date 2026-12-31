# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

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
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations, install_project
from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.adapters.subagent_guard import guard_command, only_registers
from dasteam.adapters.subagent_hook import evaluate_subagent_start
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.daemon.server import start_daemon
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import UsageError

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

    def offered(self, offers: dict[str, int], model: str | None) -> str:
        """Give Priam this allowance and own model; the brief line of an open task."""
        self.store.create_managed_team(host="local", topic="team-t", socket="sock", bridge_token="tok")
        self.store.add_managed_member(topic="team-t", name="Priam", cli="claude", role="developer",
                                      cwd=str(self.tmp), offers=offers)
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], cli="claude", model=model)
        return f"You are Priam.scout. Run `msg brief {self.task()}` and follow it."

    def test_a_launch_without_a_model_is_judged_by_the_one_it_inherits(self) -> None:
        line = self.offered({"ccs-kimi-k3.1-pro": 1}, "ccs-kimi-k3.1-pro")
        agents = self.tmp / ".claude" / "agents"
        agents.mkdir(parents=True)
        (agents / "plain.md").write_text("---\nname: plain\n---\n", encoding="utf-8")
        (agents / "own.md").write_text("---\nname: own\nmodel: inherit\n---\n", encoding="utf-8")
        (agents / "small.md").write_text("---\nname: small\nmodel: haiku\n---\n", encoding="utf-8")

        def start(**tool_input: object) -> str:
            return self.refusal("Agent", {"prompt": line, **tool_input}, cwd=str(self.tmp))

        with mock.patch("dasteam.adapters.subagent_hook.Path.home", return_value=self.tmp / "nohome"):
            self.assertEqual(start(), "")
            for kind in ("general-purpose", "claude", "fork", "plain", "own"):
                self.assertEqual(start(subagent_type=kind), "", kind)
            self.assertEqual(start(subagent_type="fork", model="opus"), "")  # a fork ignores it
            why = start(model="opus")
            self.assertIn("'opus' is not offered", why)
            self.assertIn("Omit `model`: the sub-agent then runs ccs-kimi-k3.1-pro", why)
            self.assertIn("'haiku' is not offered", start(subagent_type="small"))
            self.assertIn("must specify a model", start(subagent_type="plugin:x"))  # its definition is not known
            with mock.patch.dict(os.environ, {"CLAUDE_CODE_SUBAGENT_MODEL": "sonnet"}):
                self.assertIn("'sonnet' is not offered", start())
                self.assertIn("'sonnet' is not offered", start(subagent_type="plain"))
                self.assertEqual(start(subagent_type="own"), "")
            self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="claude", model="ccs-kimi-k3.1-pro")
            self.assertIn("offered limit (1/1", start())
            self.assertNotIn("Omit", start(model="opus"))

    def test_a_launch_without_a_model_is_refused_while_the_parents_is_unknown_or_not_offered(self) -> None:
        line = self.offered({"opus": 1}, None)
        self.assertIn("must specify a model", self.launch(line))
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], cli="claude", model="claude-sonnet-5-6")
        self.assertIn("without a model this sub-agent runs claude-sonnet-5-6", self.launch(line))
        self.assertEqual(self.refusal("Agent", {"prompt": line, "model": "opus"}), "")

    def test_a_subagents_own_launch_inherits_from_it(self) -> None:
        line = self.offered({"kimi": 2, "opus": 1}, "claude-sonnet-5-6")
        self.store.join_session(session_id="a-1", agent="Priam.scout", topics=[], cli="claude", model="kimi-k3")
        self.assertEqual(self.inside("Agent", {"prompt": line}), "")
        self.assertIn("'claude-sonnet-5-6' is not offered", self.launch(line))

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

    # agy --------------------------------------------------------------------------------

    def _agy_art(self, child: str = "a-agy", parent: str = "a-sid", type_name: str = "self",
                 tool: str = "invoke_subagent") -> Path:
        """Create a synthetic agy sub-agent artifact directory with a launch message."""
        art = self.tmp / "brain" / child
        mdir = art / ".system_generated" / "messages"
        mdir.mkdir(parents=True, exist_ok=True)
        msg = {
            "id": "m-1",
            "recipient": child,
            "sender": parent,
            "sourceMetadata": {
                "tool": {
                    "conversationId": parent,
                    "stepIndex": 2,
                    "toolCall": {
                        "id": "call_1",
                        "name": tool,
                        "argumentsJson": json.dumps({"Prompt": "go", "Role": "Worker", "TypeName": type_name}),
                    },
                }
            },
        }
        (mdir / "launch.json").write_text(json.dumps(msg), encoding="utf-8")
        return art

    def agy_refusal(self, tool: str, args: dict[str, object], conv: str = "a-sid", **fields: object) -> str:
        payload = {
            "conversationId": conv,
            "hookEventName": "PreToolUse",
            "lastUserInput": "work",
            "toolCall": {"id": "call_1", "name": tool, "args": args},
            **fields,
        }
        out = self.raw(json.dumps(payload), cli="agy")
        if not out:
            return ""
        res = json.loads(out)
        self.assertEqual(res["decision"], "deny")
        return res["reason"]

    def test_agy_launches_by_brief(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        tid = self.task("Aeneas.scout")
        line = f"You are Aeneas.scout. Run `msg brief {tid}` and follow it."
        self.assertIn("msg task add --to Aeneas.<name>",
                      self.agy_refusal("invoke_subagent", {"Prompt": "Find it.", "Role": "W", "TypeName": "self"}))
        self.assertIn("msg task add --to Aeneas.<name>",
                      self.agy_refusal("invoke_subagent", {"Subagents": [{"Prompt": "Find it.", "TypeName": "self"}]}))
        self.assertIn("is not Aeneas.other's",
                      self.agy_refusal("invoke_subagent", {"Prompt": line.replace("scout", "other"), "TypeName": "self"}))
        self.assertEqual(self.agy_refusal("invoke_subagent", {"Prompt": line, "TypeName": "self"}), "")
        self.assertEqual(self.agy_refusal("invoke_subagent", {"Subagents": [{"Prompt": line, "TypeName": "self"}]}), "")
        for helper in ("research", "image-generator", "browser"):
            self.assertEqual(self.agy_refusal("invoke_subagent", {"Prompt": "Look up x.", "TypeName": helper}), "")
        self.assertEqual(self.agy_refusal("invoke_subagent", {"Prompt": "No brief.", "TypeName": "self"}, conv="stranger"), "")

    def test_an_unregistered_agy_subagents_calls_are_refused(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        tid = self.task("Aeneas.scout")
        art = self._agy_art(child="sub-1", parent="a-sid", type_name="self")
        call = {"conv": "sub-1", "lastUserInput": "", "artifactDirectoryPath": str(art)}

        for tool, args in (("run_command", {"CommandLine": "ls"}), ("read_file", {"Path": "/repo/src/a.py"}),
                           ("edit_file", {"Path": "/repo/src/a.py"})):
            with self.subTest(tool=tool):
                self.assertIn("msg join --as Aeneas.<name> --subagent-id sub-1", self.agy_refusal(tool, args, **call))

        # Opening calls allowed before registration: msg brief/join, SKILL.md, send_message handback.
        for tool, args in (("run_command", {"CommandLine": f"msg brief {tid}"}),
                           ("run_command", {"CommandLine": "msg join --as Aeneas.scout --subagent-id sub-1 --status 'work'"}),
                           ("read_file", {"Path": "/Users/x/.gemini/config/skills/team/SKILL.md"}),
                           ("send_message", {"Recipient": "a-sid", "Message": "need a task"})):
            self.assertEqual(self.agy_refusal(tool, args, **call), "")

        # Helpers pass freely inside the sub-agent too.
        for helper in ("research", "image-generator", "browser"):
            hart = self._agy_art(child=f"h-{helper}", parent="a-sid", type_name=helper)
            self.assertEqual(
                self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, conv=f"h-{helper}",
                                 lastUserInput="", artifactDirectoryPath=str(hart)),
                "",
            )

        # Registered via --subagent-id -> allowed; nested launch still requires brief.
        self.store.join_session(session_id="sub-1", agent="Aeneas.scout", topics=[], cli="agy")
        self.assertEqual(self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, **call), "")
        self.assertIn("msg task add --to Aeneas.<name>",
                      self.agy_refusal("invoke_subagent", {"Prompt": "No brief.", "TypeName": "self"}, **call))

        # Registered via legacy <conv>/<name> (without --subagent-id) -> also recognized;
        # leaving returned its open task to the parent, so it needs a brief task again.
        self.store.leave_session(session_id="sub-1")
        self.assertIn("not registered", self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, **call))
        self.store.join_session(session_id="sub-1/scout", agent="Aeneas.scout", topics=[], cli="agy")
        self.assertIn("Aeneas.scout has no task that is its brief",
                      self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, **call))
        self.task("Aeneas.scout")
        self.assertEqual(self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, **call), "")

        # Kill switch disables agy guard and SessionStart hook.
        with mock.patch.dict(os.environ, {"DASTEAM_SUBAGENT_GUARD": "off"}):
            self.assertEqual(self.agy_refusal("invoke_subagent", {"Prompt": "No brief.", "TypeName": "self"}), "")
        with mock.patch.dict(os.environ, {"DASTEAM_SUBAGENT_HOOK": "off"}):
            self.assertIsNone(evaluate_subagent_start(
                {"conversationId": "sub-x", "artifactDirectoryPath": str(art)},
                load_config(home=self.home, allow_unsafe_fs=True), cli="agy",
            ))

        # Fallback via rootConversationId (agy CLI 1.5.22+) when no artifact messages exist.
        self.assertIn("msg join --as Aeneas.<name> --subagent-id sub-2",
                      self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, conv="sub-2",
                                       lastUserInput="", rootConversationId="a-sid"))
        # Top-level conversation has rootConversationId == conversationId -> never treated as sub-agent.
        self.assertEqual(self.agy_refusal("read_file", {"Path": "/repo/src/a.py"}, conv="a-sid",
                                          rootConversationId="a-sid"), "")

    def test_agy_session_start_injects_notice_and_feeds_monitor(self) -> None:
        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        cfg.monitor["disk_alert_gib"] = 0
        self.store.join_session(session_id="m-sid", agent="Nestor", topics=["team-t"], role="manager")
        self.store.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        art = self._agy_art(child="sub-9", parent="a-sid", type_name="self")
        payload = {
            "conversationId": "sub-9",
            "hookEventName": "SessionStart",
            "lastUserInput": "",
            "artifactDirectoryPath": str(art),
        }
        out = evaluate_subagent_start(payload, cfg, cli="agy")
        self.assertIsNotNone(out)
        assert out is not None
        msg = out["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("msg join --as Aeneas.<name> --subagent-id sub-9", msg)

        # Monitor sees the unregistered agy sub-agent.
        mon = TeamMonitor(self.store, cfg, manager="Nestor", topic="team-t", mem_alert_gib=0.0,
                          listener_grace_s=1e9, subagent_join_s=0.0)
        mon.check_once()
        alerts = [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "subagent_unregistered"]
        self.assertEqual(len(alerts), 1)
        self.assertIn("agy self", alerts[0]["detail"])

        # Helpers and root conversations get neither injectSteps nor subagent_starts.
        hart = self._agy_art(child="sub-h", parent="a-sid", type_name="research")
        self.assertIsNone(evaluate_subagent_start({**payload, "conversationId": "sub-h", "artifactDirectoryPath": str(hart)}, cfg, cli="agy"))
        self.assertIsNone(evaluate_subagent_start({"conversationId": "a-sid", "lastUserInput": "hi"}, cfg, cli="agy"))

        # Joining via <conv>/<name> clears subagent_starts and resolves the alert.
        self.store.join_session(session_id="sub-9/scout", agent="Aeneas.scout", topics=[], cli="agy")
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts(open_only=True) if a["kind"] == "subagent_unregistered"], [])

        # An unregistered sub-agent that finishes (Stop with fullyIdle=True) clears subagent_starts too.
        art2 = self._agy_art(child="sub-10", parent="a-sid", type_name="self")
        self.assertIsNotNone(evaluate_subagent_start({**payload, "conversationId": "sub-10", "artifactDirectoryPath": str(art2)}, cfg, cli="agy"))
        self.assertIsNone(evaluate_stop_hook("agy", {"conversationId": "sub-10", "fullyIdle": True, "lastUserInput": ""}, cfg))
        self.assertEqual(self.store.unregistered_subagents(), [])

        # Registered sub-agent keyed directly by --subagent-id records its model on Stop and stays active.
        self.store.join_session(session_id="sub-11", agent="Aeneas.direct", topics=[], cli="agy")
        self.assertIsNone(evaluate_stop_hook("agy", {"conversationId": "sub-11", "fullyIdle": True, "modelName": "gemini-4-neon-high"}, cfg))
        self.assertEqual(self.store.get_session(session_id="sub-11")["model"], "gemini-4-neon-high")

    def test_agy_guard_command_fast_path_and_installer(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        command = guard_command(f"{BIN} --home {self.home}", "agy")
        launch = {"conversationId": "a-sid", "lastUserInput": "Fix it",
                  "toolCall": {"name": "invoke_subagent", "args": {"Prompt": "No brief.", "TypeName": "self"}}}
        self.assertEqual(json.loads(self.shell(command, launch))["decision"], "deny")

        # Root member's ordinary tool call starts nothing (fast path) and prints empty stdout (never {}).
        marker = self.tmp / "agy_started"
        probe = guard_command(f"touch {marker};:", "agy")
        self.assertEqual(
            self.shell(probe, {"conversationId": "a-sid", "lastUserInput": "Fix it",
                               "toolCall": {"name": "read_file", "args": {"Path": "/a"}}}),
            "",
        )
        self.assertFalse(marker.exists())
        # Empty lastUserInput (sub-agent) DOES invoke the guard.
        self.shell(probe, {"conversationId": "sub-1", "lastUserInput": "",
                           "toolCall": {"name": "read_file", "args": {"Path": "/a"}}})
        self.assertTrue(marker.exists())
        marker.unlink()
        # Omitted lastUserInput also invokes the guard.
        self.shell(probe, {"conversationId": "sub-1", "toolCall": {"name": "read_file", "args": {"Path": "/a"}}})
        self.assertTrue(marker.exists())

        # Installer wires mailbox-stop (Stop) and dasteam-subagent (SessionStart + PreToolUse) idempotently,
        # preserving symlinks.
        home = self.tmp / "agy_user"
        real_hooks = self.tmp / "shared_agy_hooks.json"
        real_hooks.write_text("{}\n", encoding="utf-8")
        cfg_dir = home / ".gemini" / "config"
        cfg_dir.mkdir(parents=True)
        (cfg_dir / "hooks.json").symlink_to(real_hooks)
        for _ in range(2):
            actions = install_cli_integrations(["agy"], home_dir=home)
            self.assertTrue((cfg_dir / "hooks.json").is_symlink())
            data = json.loads(real_hooks.read_text(encoding="utf-8"))
            self.assertTrue(data["mailbox-stop"]["Stop"][0]["command"].endswith("hook stop agy"))
            self.assertTrue(data["dasteam-subagent"]["SessionStart"][0]["command"].endswith("hook subagent-start agy"))
            [entry] = data["dasteam-subagent"]["PreToolUse"]
            self.assertEqual(entry["matcher"], "*")
            self.assertIn("hook subagent-guard agy", entry["hooks"][0]["command"])
            [post_entry] = data["dasteam-subagent"]["PostToolUse"]
            self.assertEqual(post_entry["matcher"], "manage_subagents")
            self.assertTrue(post_entry["hooks"][0]["command"].endswith("hook subagent-stop agy"))
        joined = "\n".join(actions)
        self.assertIn("agy Stop hook unchanged", joined)
        self.assertIn("agy sub-agent guard unchanged", joined)
        self.assertIn("agy SessionStart hook unchanged", joined)
        self.assertIn("agy PostToolUse subagent-stop hook unchanged", joined)

        # Project install (.agents/hooks.json) wires the same hooks.
        proj = self.tmp / "proj"
        proj.mkdir()
        install_project(proj, Path(__file__).resolve().parents[1])
        pdata = json.loads((proj / ".agents" / "hooks.json").read_text(encoding="utf-8"))
        self.assertIn("dasteam-subagent", pdata)
        self.assertEqual(pdata["dasteam-subagent"]["PreToolUse"][0]["matcher"], "*")
        self.assertEqual(pdata["dasteam-subagent"]["PostToolUse"][0]["matcher"], "manage_subagents")
        self.assertTrue(pdata["dasteam-subagent"]["PostToolUse"][0]["hooks"][0]["command"].endswith("hook subagent-stop agy"))

    def _agy_post_manage(self, conv: str, args: dict[str, object], *, tool: str = "manage_subagents",
                         error: str = "", url: str | None = None) -> tuple[int, str]:
        payload: dict[str, object] = {
            "conversationId": conv,
            "hookEventName": "PostToolUse",
            "toolCall": {"id": "call_m", "name": tool, "args": args},
        }
        if error:
            payload["error"] = error
        out = io.StringIO()
        base = ["--url", url] if url else ["--home", str(self.home)]
        with mock.patch("sys.stdin", io.StringIO(json.dumps(payload))), redirect_stdout(out):
            rc = run_cli([*base, "hook", "subagent-stop", "agy"])
        return rc, out.getvalue().strip()

    def test_agy_manage_subagents_kill_clears_start_row_and_resolves_alert(self) -> None:
        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        cfg.monitor["disk_alert_gib"] = 0
        self.store.join_session(session_id="m-sid", agent="Nestor", topics=["team-t"], role="manager")
        self.store.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], cli="agy")

        for child, parent in (("sub-k1", "a-sid"), ("sub-k2", "a-sid"), ("sub-k3", "a-sid"), ("sub-h1", "h-sid")):
            art = self._agy_art(child=child, parent=parent, type_name="self")
            self.assertIsNotNone(evaluate_subagent_start(
                {"conversationId": child, "hookEventName": "SessionStart", "lastUserInput": "",
                 "artifactDirectoryPath": str(art)},
                cfg, cli="agy",
            ))

        mon = TeamMonitor(self.store, cfg, manager="Nestor", topic="team-t", mem_alert_gib=0.0,
                          listener_grace_s=1e9, subagent_join_s=0.0)
        mon.check_once()
        open_keys = {a["dedup_key"] for a in self.store.list_alerts(open_only=True) if a["kind"] == "subagent_unregistered"}
        self.assertEqual(open_keys, {
            "subagent_unregistered:sub-k1",
            "subagent_unregistered:sub-k2",
            "subagent_unregistered:sub-k3",
            "subagent_unregistered:sub-h1",
        })

        # Action="list", error responses, other tools, and DASTEAM_SUBAGENT_HOOK=off are no-ops.
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "list"}), (0, "{}"))
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["sub-k1"]}, error="failed"), (0, "{}"))
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["sub-k1"]}, tool="run_command"), (0, "{}"))
        with mock.patch.dict(os.environ, {"DASTEAM_SUBAGENT_HOOK": "off"}):
            self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["sub-k1"]}), (0, "{}"))
        # Cross-parent kill must not clear another parent's start row.
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["sub-h1"]}), (0, "{}"))
        self.assertEqual(
            {u["agent_id"] for u in self.store.unregistered_subagents()},
            {"sub-k1", "sub-k2", "sub-k3", "sub-h1"},
        )

        # Action="kill" clears only the named sub-agent and lets the monitor auto-resolve its alert.
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["sub-k1"]}), (0, "{}"))
        self.assertEqual(
            {u["agent_id"] for u in self.store.unregistered_subagents()},
            {"sub-k2", "sub-k3", "sub-h1"},
        )
        mon.check_once()
        open_keys = {a["dedup_key"] for a in self.store.list_alerts(open_only=True) if a["kind"] == "subagent_unregistered"}
        self.assertEqual(open_keys, {
            "subagent_unregistered:sub-k2",
            "subagent_unregistered:sub-k3",
            "subagent_unregistered:sub-h1",
        })

        # Action="kill_all" clears all remaining start rows for Aeneas, leaving Hector's untouched.
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill_all"}), (0, "{}"))
        self.assertEqual([u["agent_id"] for u in self.store.unregistered_subagents()], ["sub-h1"])
        mon.check_once()
        open_keys = {a["dedup_key"] for a in self.store.list_alerts(open_only=True) if a["kind"] == "subagent_unregistered"}
        self.assertEqual(open_keys, {"subagent_unregistered:sub-h1"})

        # Fail-open on malformed stdin and UsageError when subagent_ended receives neither selector.
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO("{")), redirect_stdout(out):
            self.assertEqual(run_cli(["--home", str(self.home), "hook", "subagent-stop", "agy"]), 0)
        with self.assertRaises(UsageError):
            self.store.subagent_ended()

    def test_agy_manage_subagents_kill_removes_registered_subagents(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], cli="agy")
        self.store.join_session(session_id="sub-direct", agent="Aeneas.direct", topics=[], cli="agy")
        self.store.join_session(session_id="sub-legacy/leg", agent="Aeneas.leg", topics=[], cli="agy")
        self.store.join_session(session_id="sub-keep", agent="Aeneas.keep", topics=[], cli="agy")
        self.store.join_session(session_id="sub-other", agent="Hector.other", topics=[], cli="agy")
        t1 = self.task("Aeneas.direct")
        t2 = self.task("Aeneas.leg")

        # Kill direct + legacy; attempting to kill parent itself or another parent's sub-agent is ignored.
        self.assertEqual(
            self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["sub-direct", "sub-legacy", "a-sid", "sub-other"]}),
            (0, "{}"),
        )
        self.assertIsNone(self.store.get_session(session_id="sub-direct"))
        self.assertIsNone(self.store.get_session(session_id="sub-legacy/leg"))
        self.assertEqual(self.store.get_task(task_id=t1)["owner_disp"], "Aeneas")
        self.assertEqual(self.store.get_task(task_id=t2)["owner_disp"], "Aeneas")
        self.assertIsNotNone(self.store.get_session(session_id="sub-keep"))
        self.assertEqual(self.store.get_session(session_id="a-sid")["state"], "active")
        self.assertIsNotNone(self.store.get_session(session_id="sub-other"))

        # kill_all removes Aeneas's remaining agy sub-agent without touching Aeneas or Hector.other.
        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill_all"}), (0, "{}"))
        self.assertIsNone(self.store.get_session(session_id="sub-keep"))
        self.assertEqual(self.store.get_session(session_id="a-sid")["state"], "active")
        self.assertIsNotNone(self.store.get_session(session_id="sub-other"))

    def test_agy_manage_subagents_remote_store_parity(self) -> None:
        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        srv, broker = start_daemon(cfg, host="127.0.0.1", port=0)
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()

        def stop_srv() -> None:
            broker.close()
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=5.0)

        self.addCleanup(stop_srv)
        url = f"http://127.0.0.1:{port}"
        remote = RemoteStore(cfg, url)
        remote.join_session(session_id="a-sid", agent="Aeneas", topics=["team-t"], cli="agy")
        remote.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], cli="agy")
        remote.subagent_started(agent_id="r-1", parent_session="a-sid", cli="agy", agent_type="self")
        remote.subagent_started(agent_id="r-2", parent_session="a-sid", cli="agy", agent_type="self")
        remote.subagent_started(agent_id="r-h", parent_session="h-sid", cli="agy", agent_type="self")

        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill", "ConversationIds": ["r-1"]}, url=url), (0, "{}"))
        self.assertEqual({u["agent_id"] for u in remote.unregistered_subagents()}, {"r-2", "r-h"})

        self.assertEqual(self._agy_post_manage("a-sid", {"Action": "kill_all"}, url=url), (0, "{}"))
        self.assertEqual([u["agent_id"] for u in remote.unregistered_subagents()], ["r-h"])


if __name__ == "__main__":
    unittest.main()
