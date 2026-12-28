# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Which file a member meant by a relative path in its own message.

Several checkouts hold a file of the same relative path, so neither the member's working directory
nor the newest copy says which one is meant. The member's own tool calls and messages up to that message
do: the latest one that names a path ending in the relative path names the file (`author_path`), by an
absolute path (also `<machine>:/path`), or in a call by a relative one in a directory the call states
(`cd DIR`, `git -C DIR`, the call's own working directory). What a call printed does not count: a
listing names many copies. Nothing is searched for on the disk, and an older
call is never taken in place of a later one whose directory is unknown or whose file is gone."""

from __future__ import annotations

import json
import os
import re
import shlex
import urllib.parse
from collections.abc import Collection, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..util import NotFound
from .chat import _CODEX_CMD_RE, ChatAdapter, _agy_arg, _codex_text, _iso_ts

# `as_of`: the time of the message a path is in (seconds), `now` for a terminal's output, or `none`
# for a text the member did not write, whose author's calls are not known.
AS_OF_RE = re.compile(r"now|none|\d{1,12}(?:\.\d{1,9})?")

_ABS_RE = re.compile(r"(?<![\w.~:@+$}*/-])(?:([A-Za-z0-9][\w.-]{0,63}):)?(~?/[\w@+.-][\w@+./-]*)")
_ASSIGN_RE = re.compile(r"""(?:^|(?<=[\s;&|(]))([A-Za-z_]\w*)=("[^"$`]*"|'[^']*'|[^\s;&|()$`"']*)(?=[\s;&|)]|$)""")
_WORKDIR_RE = re.compile(r"""\b(?:workdir|Cwd|cwd)\\?["']?\s*:\s*\\?["'](/[^"'\\]*)""")
_PATCH_RE = re.compile(r"^\*\*\* (?:Add|Update) File: (.+?)\s*$", re.MULTILINE)
_TOKEN_RE = re.compile(
    r"""(?P<doc><<-?\s*(?P<q>['"]?)(?P<tag>\w+)(?P=q)(?:.*?\n[ \t]*(?P=tag)(?=\s|$)|.*))"""
    r"""|(?P<sep>[;&|\n]+)|(?P<open>\()|(?P<close>\))"""
    r"""|(?P<word>(?:'[^']*'|"(?:\\.|[^"\\])*"|\\.|[^\s'"\\;&|()<>])+)""",
    re.DOTALL,
)
_SHELLS = frozenset({"bash", "sh", "zsh"})
_REMOTE = frozenset({"ssh", "scp", "rsync"})  # what these name is another machine's file


@dataclass(frozen=True)
class _Mention:
    """A path a call names. `path` None: it ends in the path asked for, in a directory not known.
    `weak`: relative to the member's usual directory, so it says something only if it is there."""

    path: str | None
    weak: bool = False


@dataclass(frozen=True)
class _Call:
    """A tool call, or a message of the member (its text alone, no id)."""

    id: str
    base: str | None  # the directory the call ran in, as the transcript states it
    commands: list[str]  # its shell commands
    texts: list[str]  # its other text arguments
    patched: list[str]  # the files of a patch, relative to `base`


def is_plain_relative(path: str) -> bool:
    """Whether `path` can be looked up here: relative, without a part above its start."""
    return bool(path) and path[0] not in "/~" and os.path.normpath(path).split("/")[0] not in ("..", ".")


def author_path(adapter: ChatAdapter, session_id: str | None, known_path: str | None, cwd: str,
                path: str, as_of: str, machines: Collection[str] = ()) -> str | None:
    """The absolute path of the file that the member's latest tool call or message up to `as_of` names
    for the relative `path`; None when none does. Raises NotFound when that one names a file that is
    gone, one whose directory it does not state, or one on a machine not in `machines` (this one's names)."""
    if as_of == "none" or not is_plain_relative(path):
        return None
    transcript = adapter.find_transcript(session_id, known_path)
    if transcript is None:
        return None
    rel, here = os.path.normpath(path), {m.lower() for m in machines}
    until = None if as_of == "now" else float(as_of) + 0.001
    try:
        found = _calls_naming(transcript, rel, until)
    except OSError:
        return None
    for line_no, call in reversed(found):
        for m in reversed(list(_mentions(call, rel, cwd, here))):
            if m.path is None:
                raise NotFound(f"cannot tell which copy of {path} is meant: the last tool call or message before "
                               f"it that names it does not say in which directory of this machine")
            if os.path.exists(m.path):
                return m.path
            if m.weak or _failed(adapter, transcript, line_no, call.id):
                continue
            raise NotFound(f"{m.path}: No such file or directory (the copy last used before the message)")
    return None


def _calls_naming(transcript: Path, rel: str, until: float | None) -> list[tuple[int, _Call]]:
    """The tool calls up to `until` whose record contains the last part of `rel`, with their lines' numbers."""
    name = rel.rsplit("/", 1)[-1]
    needle = name.encode() if name.isascii() else b""  # another name can be written as \u escapes
    out: list[tuple[int, _Call]] = []
    with open(transcript, "rb") as f:
        for n, line in enumerate(f):
            if needle not in line:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if not isinstance(rec, dict) or rec.get("isSidechain"):
                continue
            ts = _iso_ts(rec.get("timestamp") or rec.get("created_at"))
            if until is not None and (ts is None or ts > until):
                continue
            out.extend((n, call) for call in _calls(rec))
    return out


def _strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from _strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from _strings(v)


def _call(call_id: str, base: str | None, args: Any) -> _Call:
    """A call with its arguments `args`: a script or patch as text, or named arguments."""
    if isinstance(args, str):
        commands = []
        for quoted in _CODEX_CMD_RE.findall(args):
            try:
                commands.append(str(json.loads(quoted)))
            except ValueError:
                continue
        found = _WORKDIR_RE.search(args)
        return _Call(call_id, found.group(1) if found else base, commands, [] if commands else [args], _PATCH_RE.findall(args))
    if not isinstance(args, dict):
        return _Call(call_id, base, [], [], [])
    rest = dict(args)
    for key in ("workdir", "cwd", "Cwd"):
        if isinstance(value := rest.pop(key, None), str) and value.startswith("/"):
            base = value
    commands = []
    for key in ("command", "cmd", "CommandLine"):
        value = rest.pop(key, None)
        if isinstance(value, list):
            value = shlex.join(str(v) for v in value)
        if isinstance(value, str):
            commands.append(value)
    texts = list(_strings(rest))
    return _Call(call_id, base, commands, texts, [p for t in [*texts, *commands] for p in _PATCH_RE.findall(t)])


def _said(text: Any) -> list[_Call]:
    return [_Call("", None, [], [text], [])] if isinstance(text, str) and text else []


def _calls(rec: dict[str, Any]) -> list[_Call]:
    """The tool calls and messages of a transcript record of Claude Code, Codex or agy, calls with the
    ids their adapter's parser gives them."""
    if rec.get("type") == "assistant":  # Claude Code
        msg = rec.get("message")
        content = msg.get("content") if isinstance(msg, dict) else None
        base = rec["cwd"] if isinstance(rec.get("cwd"), str) else None
        out = _said(content)
        for b in content if isinstance(content, list) else []:
            if isinstance(b, dict) and b.get("type") == "tool_use":
                out.append(_call(str(b.get("id") or ""), base, b.get("input")))
            elif isinstance(b, dict) and b.get("type") == "text":
                out.extend(_said(b.get("text")))
        return out
    if rec.get("type") == "event_msg":  # Codex: its messages
        payload = rec.get("payload")
        item = payload.get("item") if isinstance(payload, dict) and payload.get("type") == "item_completed" else None
        return _said(_codex_text(item.get("content"))) if isinstance(item, dict) and item.get("type") == "AgentMessage" else []
    if rec.get("type") == "response_item":  # Codex
        payload = rec.get("payload")
        if not isinstance(payload, dict):
            return []
        args: Any = None
        if payload.get("type") == "custom_tool_call":
            args = str(payload.get("input") or "")
        elif payload.get("type") == "function_call":
            args = payload.get("arguments")
            try:
                args = json.loads(args)
            except (TypeError, ValueError):
                pass
        return [] if args is None else [_call(str(payload.get("call_id") or ""), None, args)]
    if rec.get("type") == "PLANNER_RESPONSE":  # agy
        calls = rec.get("tool_calls")
        out = _said(rec.get("content"))
        for i, c in enumerate([c for c in calls if isinstance(c, dict)] if isinstance(calls, list) else []):
            raw = c.get("args")
            args = {str(k): _agy_arg(v) for k, v in raw.items()} if isinstance(raw, dict) else raw
            out.append(_call(f"agy-{rec.get('step_index')}-{i}", None, args))
        return out
    return []


def _ending(full: str, rel: str) -> str | None:
    """`full` when it ends in `rel`; the directory in it that does, when it is below one; else None."""
    if full.endswith("/" + rel):
        return full
    at = full.rfind(f"/{rel}/")
    return full[: at + 1 + len(rel)] if at >= 0 else None


def _absolute(text: str, rel: str, here: Collection[str]) -> Iterator[_Mention]:
    """The absolute paths in `text`; one on another machine than `here` is a file not known here."""
    text = text.replace("file:///", " /")
    if "%2F" in text:  # a dashboard link, `#file=<machine>:%2Fpath`
        text = urllib.parse.unquote(text)
    for m in _ABS_RE.finditer(text):
        if hit := _ending(os.path.normpath(os.path.expanduser(m.group(2).rstrip("."))), rel):
            yield _Mention(None if m.group(1) and m.group(1).lower() not in here else hit)


def _relative(word: str, rel: str, base: str | None, cwd: str) -> Iterator[_Mention]:
    """What a word of a command names, a path relative to `base` (None: not known)."""
    word = re.sub(r"(?::\d+)+$", "", re.sub(r"^-{1,2}[\w-]+=", "", word))
    if not word or word[0] in "/~-" or re.search(r"[:*?\[\]{}`=,\s]", word):
        return
    if "$" in word or base is None:
        if _ending("/" + word, rel):
            yield _Mention(None)
        return
    if hit := _ending(os.path.normpath(os.path.join(base, word)), rel):
        yield _Mention(hit, weak=os.path.normpath(base) == os.path.normpath(cwd))


def _mentions(call: _Call, rel: str, cwd: str, here: Collection[str]) -> Iterator[_Mention]:
    """The paths ending in `rel` that `call` names, in its order."""
    base = call.base or cwd
    for text in call.texts:
        yield from _absolute(text, rel, here)
    for path in call.patched:
        yield from _relative(path, rel, base, cwd)
    for command in call.commands:
        yield from _command(command, rel, base, cwd, here)


def _expand(command: str) -> str:
    """`command` with the variables it sets itself, each to one literal value, put in."""
    command = command.replace("\\\n", " ")
    values: dict[str, set[str]] = {}
    for m in _ASSIGN_RE.finditer(command):
        values.setdefault(m.group(1), set()).add(m.group(2).strip("\"'"))
    known = {k: next(iter(v)) for k, v in values.items() if len(v) == 1}
    return re.sub(r"\$(?:(\w+)|\{(\w+)\})", lambda m: known.get(m.group(1) or m.group(2), m.group(0)), command)


def _command(command: str, rel: str, base: str | None, cwd: str, machines: Collection[str], depth: int = 0) -> Iterator[_Mention]:
    """The mentions of a shell command run in `base`, following its `cd`s. A here-document and a
    quoted text with spaces are data: in them only an absolute path counts."""
    outer: list[str | None] = []
    argv: list[str] = []
    here = base  # `base`, or the directory of `-C` for one command
    for m in _TOKEN_RE.finditer(_expand(command)):
        if m.group("doc"):
            yield from _absolute(m.group("doc"), rel, machines)
        elif m.group("word") is None:
            if m.group("open"):
                outer.append(base)
            elif m.group("close") and outer:
                base = outer.pop()
            argv, here = [], base
        else:
            raw = m.group("word")
            if not argv and re.match(r"[A-Za-z_]\w*=", raw):
                continue
            word = re.sub(r"""'([^']*)'|"((?:\\.|[^"\\])*)"|\\(.)""", lambda q: next(g for g in q.groups() if g is not None), raw, flags=re.DOTALL)
            argv.append(word)
            tool = os.path.basename(argv[0])
            if len(argv) == 1:
                continue
            if tool in _REMOTE:
                if f"/{rel}" in word or word == rel:
                    yield _Mention(None)
            elif tool == "cd":
                if word != "--":
                    step = os.path.expanduser(word)
                    unknown = word == "-" or "$" in word or "`" in word or (base is None and not step.startswith("/"))
                    base = None if unknown else os.path.normpath(os.path.join(base or "/", step))
            elif argv[-2] == "-C" and tool in ("git", "make", "tar"):
                step = os.path.expanduser(word)
                here = None if "$" in word or (here is None and not step.startswith("/")) else os.path.normpath(os.path.join(here or "/", step))
            elif tool in _SHELLS and re.fullmatch(r"-\w*c", argv[-2]) and depth < 3:
                yield from _command(word, rel, base, cwd, machines, depth + 1)
            else:
                yield from _absolute(word, rel, machines)
                yield from _relative(word, rel, here, cwd)


def _failed(adapter: ChatAdapter, transcript: Path, line_no: int, call_id: str) -> bool:
    """Whether the transcript has an error as the result of call `call_id`, made on line `line_no`."""
    parser = adapter.make_parser()
    with open(transcript, "rb") as f:
        for n, line in enumerate(f):
            if n < line_no:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            for ev in parser.feed(rec) if isinstance(rec, dict) else ():
                if ev.get("kind") == "tool_result" and ev.get("tool_use_id") == call_id:
                    return bool(ev.get("is_error"))
    return False
