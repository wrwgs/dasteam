# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The PreToolUse hook that refuses `rm` on a relative path after `cd`, its installation, and the
shell rule in `msg brief`."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore

BIN = Path(__file__).resolve().parents[1] / "bin" / "dasteam"

# A command that stopped a member for the user's permission.
STOPPED = r"""cd /home/u/scratch/census/out; rm -f e2e/*; sed -i "s/    cur={}/    if name=='e2e': get(s['id'],'stage')\n    cur={}/" count.py; python3 count.py e2e 1223-162604-8005 2>&1 | cut -c1-300 >e2e.txt; cat e2e.txt; queue show 1223-162604-8005 --json > e2e.show.json 2>/dev/null; python3 - <<'E'
import json,collections
d=json.load(open('e2e.show.json')); print(list(d)[:12])
s=d.get('shards') or d.get('job',{}).get('shards'); print(type(s), str(s[0] if isinstance(s,list) else list(s.items())[0])[:600])
E"""

REFUSED = {
    STOPPED: "e2e/*",
    "cd /a && rm -f b": "b",
    "cd /a\nrm -rf ./b /c": "./b",
    "cd /a; rm /b ../c": "../c",
    "cd /a; rm -- -b": "-b",
    "cd /a; rm 'my file'": "my file",
    'cd /a; rm "b$X"': "b$X",
    "cd /a; rm \\\n  -f b": "b",
    "pushd /a; X=1 rm b; popd": "b",
    "cd /a; if test -f b; then rm b; fi": "b",
    "cd /a; for f in 1 2; do rm x$f; done": "x$f",
    "(cd /a && make); rm b": "b",
    'D=$(cd "$(dirname "$0")" && pwd); rm b': "b",
    "cd /a; rm 2>/dev/null -f b": "b",
    "cd /a; cat <<E\nit's\nE\nrm b": "b",
    "cd /a; echo $((1<<2)) ${X:-'}; rm b": "b",
    "cd /a; case x in x) rm b;; esac": "b",
}
PASSED = (
    "rm -f b", "rm -rf e2e/*", "rm b; cd /a", "cd /a", "cd /a; ls b",
    "cd /a; rm -f /a/b /a/c/*", "cd /a; rm -f ~/b", 'cd /a; rm -f "$D"/b $D/c "${D}/d"',
    "cd /a; rm -f /b 2>&1 >log", "cd /a; rm -f /b &>log; ls", "cd /a; rm -f /b # not c",
    "cd /a; echo 'x; rm b'", 'cd /a; git commit -m "drop; rm b"', "cd /a; python3 - <<'E'\nrm b\nE",
    "cd /a; cat <<-E\n\trm b\n\tE\n", "cd /a; git rm b", "cd /a; echo rm b", "cd /a; files=(rm b)",
    "rm -f $(cd /a; ls) b", "echo cd; rm b",
)
UNREADABLE = ("cd /a; rm b 'open", 'cd /a; rm b "open', "cd /a; rm b $(open", "cd /a; rm b ${open")


class TestRmGuard(unittest.TestCase):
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

    def hook(self, command: object, **fields: object) -> str:
        payload = {"session_id": "p-sid", "hook_event_name": "PreToolUse", "tool_name": "Bash",
                   "tool_input": {"command": command}, **fields}
        return self.raw(json.dumps(payload))

    def raw(self, stdin: str) -> str:
        out = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(stdin)), redirect_stdout(out):
            self.assertEqual(run_cli(["--home", str(self.home), "hook", "pre-tool-use", "claude"]), 0)
        return out.getvalue()

    def test_rm_on_a_relative_path_after_cd_is_refused(self) -> None:
        for command, path in REFUSED.items():
            with self.subTest(command=command):
                out = json.loads(self.hook(command))["hookSpecificOutput"]
                self.assertEqual((out["hookEventName"], out["permissionDecision"]), ("PreToolUse", "deny"))
                self.assertIn(f"relative path `{path}` after `cd`", out["permissionDecisionReason"])
                self.assertIn("alone in its own call with the absolute path", out["permissionDecisionReason"])

    def test_every_other_command_gets_no_decision(self) -> None:
        for command in PASSED:
            with self.subTest(command=command):
                self.assertEqual(self.hook(command), "")

    def test_only_members_and_their_subagents(self) -> None:
        self.assertIn("deny", self.hook("cd /a; rm b", agent_id="a-1", agent_type="claude"))
        self.assertEqual(self.hook("cd /a; rm b", session_id="stranger"), "")
        self.store.leave_session(session_id="p-sid")
        self.assertEqual(self.hook("cd /a; rm b"), "")

    def test_it_fails_open_and_has_an_off_switch(self) -> None:
        for command in (*UNREADABLE, None, 7):
            with self.subTest(command=command):
                self.assertEqual(self.hook(command), "")
        for stdin in ("", "[]", "{", "{}"):
            self.assertEqual(self.raw(stdin), "")
        self.assertEqual(self.hook("cd /a; rm b", tool_name="Read"), "")
        with mock.patch("dasteam.adapters.rm_guard.open_store", side_effect=OSError("no store")):
            self.assertEqual(self.hook("cd /a; rm b"), "")
        with mock.patch.dict(os.environ, {"DASTEAM_RM_GUARD": "off"}):
            self.assertEqual(self.hook("cd /a; rm b"), "")

    def test_the_launcher_runs_it(self) -> None:
        payload = {"session_id": "p-sid", "tool_name": "Bash", "tool_input": {"command": STOPPED}}
        res = subprocess.run([sys.executable, str(BIN), "--home", str(self.home), "hook", "pre-tool-use", "claude"],
                             input=json.dumps(payload), capture_output=True, text=True, timeout=30)
        self.assertEqual((res.returncode, res.stderr), (0, ""))
        self.assertEqual(json.loads(res.stdout)["hookSpecificOutput"]["permissionDecision"], "deny")

    def test_the_installer_wires_it_for_claude_only(self) -> None:
        home = self.tmp / "user"
        settings = home / ".claude" / "settings.json"
        settings.parent.mkdir(parents=True)
        mine = {"matcher": "Edit", "hooks": [{"type": "command", "command": "mine"}]}
        settings.write_text(json.dumps({"hooks": {"PreToolUse": [mine]}}), encoding="utf-8")
        for _ in range(2):  # the second run changes nothing
            install_cli_integrations(["claude", "codex"], home_dir=home)
            entries = json.loads(settings.read_text(encoding="utf-8"))["hooks"]["PreToolUse"]
            self.assertEqual(entries[0], mine)
            self.assertEqual(len(entries), 3)  # and the sub-agent guard (test_subagent_guard)
            handler = entries[1]["hooks"][0]
            self.assertEqual((entries[1]["matcher"], handler["if"]), ("Bash", "Bash(rm *)"))
            self.assertTrue(handler["command"].endswith("hook pre-tool-use claude"), handler)
        codex = json.loads((home / ".codex" / "hooks.json").read_text(encoding="utf-8"))["hooks"]
        self.assertNotIn("hook pre-tool-use", json.dumps(codex))

    def test_a_brief_states_the_shell_rule(self) -> None:
        for n, owner in enumerate(("Priam", "Priam.scout"), 1):
            self.store.add_task(topic="team-t", title="t", owner=owner, assigner="Priam",
                                brief={"goal": "g", "done": "d", "cap": "1h"})
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(msg_cli(["--home", str(self.home), "brief", str(n)]), 0)
            self.assertIn("- Shell: One purpose per shell call. `rm` alone in its call, with absolute paths, "
                          "never after `cd`. A script goes in a file that you run, not inline.", out.getvalue())


if __name__ == "__main__":
    unittest.main()
