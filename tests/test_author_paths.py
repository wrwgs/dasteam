# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A relative path in a member's chat view or terminal opens the copy that the member's own tool
calls name, never another one. No tmux and no session: the bridge's file functions on a transcript."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.managed.bridge import Bridge
from dasteam.util import NotFound, UsageError

PROOF = "examples/slab/upstream/src/lib.proof.lean"
T0 = 1_798_480_000.0


class TestLinkedPath(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.cwd = self.root / "worktrees" / "dev3"
        self.cwd.mkdir(parents=True)
        self.main = self.copy("state/verex-main", "the one meant\n", age=1000)
        self.newer = self.copy("scratch/Venus-slab/verex", "newer, not meant\n", age=0)
        self.transcript = self.root / "claude" / "projects" / "p" / "s1.jsonl"
        self.transcript.parent.mkdir(parents=True)
        env = mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(self.root / "claude"), "CODEX_HOME": str(self.root / "codex")})
        env.start()
        self.addCleanup(env.stop)
        self.member = {"name": "Artemis", "topic": "exa", "cli": "claude", "cwd": str(self.cwd), "host": None}
        self.bridge = Bridge.__new__(Bridge)
        self.bridge.team = None
        self.bridge.file_only = False
        self.bridge.mg = SimpleNamespace(member=lambda name: self.member, host="dev3")
        self.bridge.store = SimpleNamespace(
            get_session=lambda agent: {"session_id": "s1", "transcript_path": None},
            list_managed_teams=lambda: [],
            list_managed_members=lambda topic: [],
        )
        self.bridge.config = SimpleNamespace(
            scratch_root=self.root / "scratch",
            machine=SimpleNamespace(name="box-3", checkouts=None),
            files={},
        )
        self.lines: list[dict] = []

    def copy(self, tree: str, text: str, *, age: float = 0) -> Path:
        path = self.root / tree / PROOF
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        path.with_name("shot.png").write_bytes(text.encode())
        os.utime(path, (T0 - age, T0 - age))
        return self.root / tree

    def write(self) -> None:
        self.transcript.write_text("".join(json.dumps(r) + "\n" for r in self.lines))

    def call(self, at: float, *, failed: bool = False, cwd: Path | None = None, **args: object) -> None:
        """The member calls a tool at T0 + `at`."""
        stamp = datetime.fromtimestamp(T0 + at, timezone.utc).isoformat()
        tid = f"t{len(self.lines)}"
        self.lines.append({"type": "assistant", "timestamp": stamp, "cwd": str(cwd or self.cwd),
                           "message": {"content": [{"type": "tool_use", "id": tid, "name": "Bash", "input": args}]}})
        self.lines.append({"type": "user", "timestamp": stamp, "message": {"content": [
            {"type": "tool_result", "tool_use_id": tid, "is_error": failed, "content": "Exit code 1" if failed else "ok"}]}})
        self.write()

    def says(self, at: float, text: str) -> None:
        stamp = datetime.fromtimestamp(T0 + at, timezone.utc).isoformat()
        self.lines.append({"type": "assistant", "timestamp": stamp, "message": {"content": [{"type": "text", "text": text}]}})
        self.write()

    def opened(self, path: str = PROOF, as_of: str = str(T0 + 100)) -> str:
        res = self.bridge.file_response("Artemis", path, as_of=as_of)[1]
        assert res is not None
        return str(res["path"])

    def test_the_copy_the_author_used_opens_not_a_newer_one(self) -> None:
        self.call(1, command=f"sed -n 1,20p {self.main}/{PROOF}")
        self.call(2, command="git status")
        _etag, res = self.bridge.file_response("Artemis", PROOF, as_of=str(T0 + 100))
        self.assertEqual((res["path"], res["text"]), (str(self.main / PROOF), "the one meant\n"))
        # Also when the member's own directory has a copy, for a part of the path, and from the terminal.
        self.copy("worktrees/dev3", "in the working directory\n")
        for path, as_of in ((PROOF, str(T0 + 100)), ("./src/lib.proof.lean", str(T0 + 100)), ("lib.proof.lean", "now")):
            with self.subTest(path=path):
                self.assertEqual(self.opened(path, as_of), str(self.main / PROOF))

    def test_the_members_own_earlier_message_names_the_copy(self) -> None:
        """The owner's case as it was: the calls name only the file's folder, and an earlier message of
        the member the file; a listing that the last call printed names no copy."""
        link = "%2F".join(f"{self.main}/{PROOF}".split("/"))
        for text in (f"- **Proofs:** `dev3:{self.main}/{PROOF}`", f"[lib.proof.lean](http://localhost:8766/#file=box-3:{link}#L3)",
                     f"[proof](file://{self.main}/{PROOF})"):
            with self.subTest(text=text):
                self.lines.clear()
                self.says(1, text)
                self.call(2, command=f"ls {self.main}/{Path(PROOF).parent}/ {self.main}/examples/slab/")
                self.call(3, command="git ls-tree -r --name-only origin/main | grep -i slab")
                self.lines[-1]["message"]["content"][0]["content"] = f"{PROOF}\n{self.newer}/{PROOF}\n"
                self.says(4, f"on main: https://github.com/a/b/blob/main/{PROOF}\n\nLocally, the proof file is at `{PROOF}` in the checkout.")
                self.assertEqual(self.opened(as_of=str(T0 + 4)), str(self.main / PROOF))
        self.says(5, f"see otherbox:/w/{PROOF}")
        with self.assertRaisesRegex(NotFound, "does not say in which directory of this machine"):
            self.opened(as_of="now")

    def test_images_and_directories_resolve_the_same_way(self) -> None:
        shot = str(Path(PROOF).with_name("shot.png"))
        self.call(1, file_path=f"{self.main}/{shot}")
        self.assertEqual(self.bridge.raw("Artemis", shot, as_of="now"), ("image/png", b"the one meant\n", str(self.main / shot)))
        res = self.bridge.listing("Artemis", "examples/slab", as_of="now")
        self.assertEqual((res["path"], [e["name"] for e in res["entries"]]), (str(self.main / "examples/slab"), ["upstream"]))

    def test_without_evidence_the_working_directory_or_an_error(self) -> None:
        self.call(1, command=f"ls {self.main}/examples && cd {self.main} && git log")  # the tree, not the file
        for as_of in (str(T0 + 100), "now", "none"):
            with self.subTest(as_of=as_of), self.assertRaisesRegex(NotFound, "cannot tell which copy of .* is meant") as e:
                self.opened(as_of=as_of)
            self.assertIn(f"{self.cwd / PROOF} does not exist", str(e.exception))
        self.copy("worktrees/dev3", "in the working directory\n")
        self.assertEqual(self.opened(), str(self.cwd / PROOF))

    def test_only_the_authors_calls_before_the_message_count(self) -> None:
        self.call(1, command=f"cat {self.main}/{PROOF}")
        self.call(50, command=f"cat {self.newer}/{PROOF}")
        self.assertEqual(self.opened(as_of=str(T0 + 10)), str(self.main / PROOF))
        self.assertEqual(self.opened(as_of=str(T0 + 60)), str(self.newer / PROOF))
        with self.assertRaisesRegex(NotFound, "cannot tell"):  # another's text
            self.opened(as_of="none")
        self.lines[-2]["isSidechain"] = True
        self.write()
        self.assertEqual(self.opened(as_of="now"), str(self.main / PROOF))

    def test_directories_a_command_states(self) -> None:
        for command in (f"cd {self.main} && head {PROOF}", f"cd {self.main}/examples; cat slab/upstream/src/lib.proof.lean:3",
                        f"git -C {self.main} log -- {PROOF}", f"T={self.main}; wc -l \"$T/{PROOF}\"", f"T={self.main}\ncd $T\nwc {PROOF}",
                        f"(cd /tmp && ls); cd {self.main} && (cd /tmp; ls) && cat {PROOF}", f"bash -lc 'cd {self.main} && cat {PROOF}'",
                        f"cat <<'EOF' > /dev/null\nit is {self.main}/{PROOF}.\nEOF"):
            with self.subTest(command=command):
                self.lines.clear()
                self.call(1, command=f"cat {self.newer}/{PROOF}")
                self.call(2, command=command)
                self.assertEqual(self.opened(), str(self.main / PROOF))
        self.lines.clear()
        self.call(1, command=f"cat {PROOF}", cwd=self.main)  # the shell stayed in an earlier `cd`
        self.assertEqual(self.opened(), str(self.main / PROOF))

    def test_an_unknown_or_gone_copy_is_not_replaced_by_an_older_one(self) -> None:
        self.call(1, command=f"cat {self.main}/{PROOF}")
        for command in (f"cd $(git rev-parse --show-toplevel) && cat {PROOF}", f"cat $WT/{PROOF}", f"ssh box cat /w/{PROOF}"):
            with self.subTest(command=command):
                self.call(2, command=command)
                with self.assertRaisesRegex(NotFound, "does not say in which directory"):
                    self.opened()
                del self.lines[-2:]
        self.call(3, command=f"cat /gone/tree/{PROOF}")
        with self.assertRaisesRegex(NotFound, "/gone/tree/.*the copy last used"):
            self.opened()
        del self.lines[-2:]
        # A call that failed named no file, and prose with a relative path says no directory.
        self.call(3, command=f"cat /wrong/{PROOF}", failed=True)
        self.call(4, command=f"msg send --body 'see {PROOF} there'")
        self.assertEqual(self.opened(), str(self.main / PROOF))

    def test_absolute_home_and_parent_paths_are_unchanged(self) -> None:
        self.call(1, command=f"cat {self.main}/{PROOF}")
        self.assertEqual(self.opened(str(self.newer / PROOF)), str(self.newer / PROOF))
        with self.assertRaisesRegex(NotFound, "^" + str(self.cwd)):
            self.opened("../" + PROOF)
        with self.assertRaises(NotFound):  # no text is given: as before
            self.bridge.file_response("Artemis", PROOF)
        with self.assertRaisesRegex(UsageError, "as_of"):
            self.opened(as_of="1; x")

    def test_codex_calls(self) -> None:
        self.member["cli"] = "codex"
        sid = "0199aaaa-bbbb-7ccc-8ddd-eeeeffff0000"
        self.bridge.store = SimpleNamespace(
            get_session=lambda agent: {"session_id": sid, "transcript_path": None},
            list_managed_teams=lambda: [],
            list_managed_members=lambda topic: [],
        )
        rollout = self.root / "codex" / "sessions" / "2026" / "12" / "28" / f"rollout-2026-12-28T10-00-00-{sid}.jsonl"
        rollout.parent.mkdir(parents=True)
        at = datetime.fromtimestamp(T0, timezone.utc).isoformat()
        script = f'await tools.exec_command({{cmd: "cat {PROOF}", workdir: "{self.main}"}})'
        for payload in ({"type": "function_call", "name": "exec_command", "arguments": json.dumps({"cmd": f"cat {PROOF}", "workdir": str(self.main)})},
                        {"type": "custom_tool_call", "name": "exec", "input": script},
                        {"type": "custom_tool_call", "name": "apply_patch", "input": f"*** Begin Patch\n*** Update File: {self.main}/{PROOF}\n"}):
            with self.subTest(payload=payload):
                rollout.write_text(json.dumps({"type": "response_item", "timestamp": at, "payload": {"call_id": "c1", **payload}}) + "\n")
                self.assertEqual(self.opened(), str(self.main / PROOF))


if __name__ == "__main__":
    unittest.main()
