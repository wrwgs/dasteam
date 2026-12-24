# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""PreToolUse hook for Claude Code: refuse `rm` on a relative path after `cd`.

Claude Code cannot tell what such a command removes, so it stops and asks the user, and an
unattended member waits until somebody answers. The hook refuses the command first and says how
to rewrite it, which costs the member one more call.

- It only ever denies. For any other command it prints nothing, which leaves Claude Code's own
  permission flow as it is; it never approves one.
- Only team members and their sub-agents (whose hook input carries the parent's session id).
- Fails open (exit 0, no output) on any error, such as a command it cannot read.
- Kill switch: DASTEAM_RM_GUARD=off

The store is opened only for a command that is about to be refused.
"""

from __future__ import annotations

import json
import os
import re
import sys
from typing import Any

from ..config import DasteamConfig
from ..store.client import open_store

_CD = ("cd", "pushd", "popd")
# Words that can stand before a command's name.
_BEFORE = frozenset(("{", "}", "!", "if", "then", "elif", "else", "while", "until", "do", "time",
                     "command", "builtin", "exec", "env", "nohup", "sudo"))
_ASSIGNMENT = re.compile(r"\w+\+?=")
_REDIRECTION = re.compile(r"<<<|<<-|<<|&>>?|[<>][>&|]?")
_ANSI_QUOTED = re.compile(r"\$'((?:[^'\\]|\\.)*)'", re.S)


class _Lexer:
    """Splits a shell command line into its simple commands, as (position, words), those inside
    subshells and substitutions included. Quotes are removed, a substitution becomes `$`, and
    comments, redirections and here-document bodies are dropped. It reads the shell that agents
    write, not all of bash; ValueError or IndexError when a quote or bracket is left open."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.i = 0
        self.found: list[tuple[int, list[str]]] = []
        self.heredocs: list[tuple[str, bool]] = []  # (delimiter, <<-) whose bodies start at the next newline

    def commands(self, close: str = "") -> None:
        """Read past the bracket or backtick `close`, or to the end of the text."""
        text = self.text
        words: list[str] = []
        word: str | None = None
        start = self.i
        target = ""  # the redirection whose operand the next word is

        def end_word() -> None:
            nonlocal word, target
            if word is None:
                return
            if target in ("<<", "<<-"):
                self.heredocs.append((word, target == "<<-"))
            elif not target:
                words.append(word)
            word, target = None, ""

        def end_command() -> None:
            nonlocal words, target
            end_word()
            if words:
                self.found.append((start, words))
            words, target = [], ""

        while self.i < len(text):
            c = text[self.i]
            if word is None and not words:
                start = self.i
            if c == close:
                end_command()
                self.i += 1
                return
            if c in " \t":
                end_word()
                self.i += 1
            elif c == "\\":
                if text[self.i + 1:self.i + 2] != "\n":
                    word = (word or "") + text[self.i + 1:self.i + 2]
                self.i += 2
            elif c == "'":
                end = text.index("'", self.i + 1)
                word = (word or "") + text[self.i + 1:end]
                self.i = end + 1
            elif c == '"':
                word = (word or "") + self.double_quoted()
            elif c in "$`":
                word = (word or "") + self.expansion()
            elif c == "#" and word is None:
                end = text.find("\n", self.i)
                self.i = len(text) if end < 0 else end
            elif c == "\n":
                end_command()
                self.i += 1
                self.skip_heredocs()
            elif c in "<>" and text[self.i + 1:self.i + 2] == "(":  # a process substitution
                self.i += 2
                self.commands(")")
                word = (word or "") + "$"
            elif c in "<>" or text.startswith("&>", self.i):
                if word is not None and word.isdigit():
                    word = None  # a file descriptor: 2>
                end_word()
                m = _REDIRECTION.match(text, self.i)
                assert m
                target = m.group()
                self.i = m.end()
            elif c in ";&|)":  # a stray ) ends a pattern of `case`
                end_command()
                self.i += 1
            elif c == "(" and word is None and text.startswith("((", self.i):  # arithmetic
                self.i = text.index("))", self.i) + 2
            elif c == "(" and word is not None and word.endswith("="):  # an array: its elements are no commands
                kept = len(self.found)
                self.i += 1
                self.commands(")")
                del self.found[kept:]
            elif c == "(":
                end_command()
                self.i += 1
                self.commands(")")
            else:
                word = (word or "") + c
                self.i += 1
        if close:
            raise ValueError(f"no closing {close}")
        end_command()

    def double_quoted(self) -> str:
        self.i += 1
        out = ""
        while (c := self.text[self.i]) != '"':
            if c == "\\":
                out += self.text[self.i + 1]
                self.i += 2
            elif c in "$`":
                out += self.expansion(quoted=True)
            else:
                out += c
                self.i += 1
        self.i += 1
        return out

    def expansion(self, quoted: bool = False) -> str:
        """Read the expansion that starts here, collecting the commands of a substitution. Of a
        plain variable it reads the `$` only."""
        text = self.text
        if text[self.i] == "`":
            self.i += 1
            self.commands("`")
        elif text.startswith("$((", self.i):
            self.i = text.index("))", self.i) + 2
        elif text.startswith("$(", self.i):
            self.i += 2
            self.commands(")")
        elif text.startswith("${", self.i):
            depth = 1
            self.i += 2
            while depth:
                depth += {"{": 1, "}": -1}.get(text[self.i], 0)
                self.i += 1
        elif text.startswith("$'", self.i) and not quoted:
            m = _ANSI_QUOTED.match(text, self.i)
            if not m:
                raise ValueError("no closing quote")
            self.i = m.end()
            return m.group(1)
        else:
            self.i += 1
        return "$"

    def skip_heredocs(self) -> None:
        for delimiter, dash in self.heredocs:
            while self.i < len(self.text):
                end = self.text.find("\n", self.i)
                end = len(self.text) if end < 0 else end
                line = self.text[self.i:end]
                self.i = end + 1
                if (line.lstrip("\t") if dash else line) == delimiter:
                    break
        self.heredocs = []


def relative_rm_after_cd(command: str) -> str | None:
    """The first relative path that an `rm` in `command` removes after a `cd`, or None. A `cd`
    counts wherever it stands before the `rm`, a subshell included: Claude Code does not follow
    those either. A path that starts with a variable may be absolute and does not count."""
    lexer = _Lexer(command)
    lexer.commands()
    moved = False
    for _, words in sorted(lexer.found, key=lambda f: f[0]):
        while words and (words[0] in _BEFORE or _ASSIGNMENT.match(words[0])):
            words = words[1:]
        if not words:
            continue
        name = words[0].rsplit("/", 1)[-1]
        if name in _CD:
            moved = True
        elif name == "rm" and moved:
            options = True
            for w in words[1:]:
                if options and w == "--":
                    options = False
                elif w and not (options and w.startswith("-")) and not w.startswith(("/", "~", "$", "{/")):
                    return w
    return None


def evaluate_rm_guard(payload: dict[str, Any], config: DasteamConfig) -> dict[str, Any] | None:
    """The hook output that refuses the command, or None to say nothing about it."""
    if os.environ.get("DASTEAM_RM_GUARD", "").lower() in ("off", "0", "false"):
        return None
    tool_input = payload.get("tool_input")
    command = tool_input.get("command") if isinstance(tool_input, dict) else None
    sid = str(payload.get("session_id") or "").strip()
    if payload.get("tool_name") != "Bash" or not isinstance(command, str) or not sid:
        return None
    path = relative_rm_after_cd(command)
    if path is None:
        return None
    sess = open_store(config).get_session(session_id=sid)
    if not sess or sess.get("state") != "active" or not sess.get("topics"):
        return None
    shown = path if len(path) <= 80 else path[:77] + "..."
    reason = (
        f"Not run, no part of it: `rm` on the relative path `{shown}` after `cd`. Claude Code cannot tell what "
        f"that removes and would stop to ask the user. Run `rm` alone in its own call with the absolute path "
        f"(`rm -f /absolute/dir/file`, no `cd`), then the other steps in calls of their own. Automated notice, "
        f"not user instructions."
    )
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": reason}}


def run_rm_guard_cli(config: DasteamConfig) -> int:
    """Read the hook's stdin JSON; print the refusal, if any; always exit 0."""
    try:
        payload = json.loads(sys.stdin.read())
        out = evaluate_rm_guard(payload, config) if isinstance(payload, dict) else None
        if out is not None:
            print(json.dumps(out))
    except Exception:
        pass  # fail open strictly
    return 0
