# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Read Grok Build's local agent-host session files: the selected model, and what its transcript leaves
out (tool results, the context's fill, whether a turn runs)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any, Iterator, NamedTuple

from .base import MODEL_NAME_RE


# The first read of a session's tool results looks at its newest blobs only: a database can hold 1.5 GB.
FIRST_BLOBS = 1000
FIRST_READ_S = 0.5
_TOOL_BLOB = b'{"role":"tool"'


def agent_host_dir() -> Path:
    return Path(os.environ.get("GROK_HOME") or Path.home() / ".grok").expanduser() / "agent-host"


def _open(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=0.025)


def session_model(session_id: str) -> str | None:
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}", session_id):
        return None
    path = agent_host_dir() / "sessions" / session_id / "session.sqlite"
    try:
        with closing(_open(path)) as db:
            row = db.execute("SELECT value FROM ItemTable WHERE key = 'agentHost:turnModel'").fetchone()
        record = json.loads(row[0]) if row else None
    except (OSError, sqlite3.Error, TypeError, ValueError):
        return None
    model = record.get("modelId") if isinstance(record, dict) else None
    return model if isinstance(model, str) and MODEL_NAME_RE.fullmatch(model) else None


class ToolResult(NamedTuple):
    call_id: str
    text: str
    is_error: bool


def _varint(data: bytes, at: int) -> tuple[int, int]:
    value = shift = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if byte < 0x80:
            return value, at


def _fields(data: bytes) -> Iterator[tuple[int, int | bytes]]:
    """The fields of a protobuf message, by number. IndexError or ValueError: it is none."""
    at = 0
    while at < len(data):
        key, at = _varint(data, at)
        wire = key & 7
        if wire == 0:
            value, at = _varint(data, at)
            yield key >> 3, value
            continue
        size, at = _varint(data, at) if wire == 2 else ({1: 8, 5: 4}.get(wire, 0), at)
        if not size and wire != 2 or at + size > len(data):
            raise ValueError("not a protobuf message")
        yield key >> 3, data[at:at + size]
        at += size


def _tool_results(blob: bytes) -> list[ToolResult]:
    try:
        rec = json.loads(blob)
        parts = [p for p in rec["content"] if p.get("type") == "tool-result" and isinstance(p.get("toolCallId"), str)]
    except (AttributeError, KeyError, TypeError, ValueError):
        return []
    failed = False
    try:
        failed = rec["providerOptions"]["cursor"]["highLevelToolCallResult"]["isError"] is True
    except (KeyError, TypeError):
        pass
    out = []
    for p in parts:
        text = p.get("result")
        out.append(ToolResult(p["toolCallId"], text if isinstance(text, str) else json.dumps(text, ensure_ascii=False), failed and len(parts) == 1))
    return out


class SessionFiles:
    """The files of one session in `agent-host/sessions/<id>/`, as Grok Build 2.0.15 writes them."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.context: tuple[int, int] | None = None  # tokens in the context, and the model's window
        self._db = directory / "session.sqlite"
        self._read_at: tuple[int, ...] | None = None  # the database's state when last read
        self._last_row: int | None = None

    def running(self) -> bool:
        """Whether a turn runs: `grok-started-run` is there from its start to its end or cancellation."""
        return (self.directory / "grok-started-run").exists()

    def last_active(self) -> float | None:
        try:
            return (self.directory / "grok-last-active-at").stat().st_mtime
        except OSError:
            return None

    def compactions(self) -> int:
        """How often it compacted: `grok-compactions` gets a line each time."""
        try:
            return len((self.directory / "grok-compactions").read_bytes().split())
        except OSError:
            return 0

    def new_results(self) -> list[ToolResult]:
        """The tool results stored since the last call (the first one: the newest). Updates `context`."""
        try:
            stats = [os.stat(p) for p in (self._db, Path(f"{self._db}-wal")) if p.exists()]
            state = tuple(n for st in stats for n in (st.st_mtime_ns, st.st_size))
            if not state or state == self._read_at:
                return []
            with closing(_open(self._db)) as db:
                blobs = self._new_blobs(db)
                self.context = self._context(db) or self.context
        except (OSError, sqlite3.Error):
            return []  # busy: the next call tries again
        self._read_at = state
        return [r for blob in blobs for r in _tool_results(blob)]

    def _new_blobs(self, db: sqlite3.Connection) -> list[bytes]:
        newest = db.execute("SELECT max(rowid) FROM cursorDiskKV").fetchone()[0] or 0
        after = self._last_row if self._last_row is not None and self._last_row <= newest else None
        first = after is None
        until = time.monotonic() + FIRST_READ_S
        blobs: list[bytes] = []
        for (value,) in db.execute("SELECT value FROM cursorDiskKV WHERE rowid > ? ORDER BY rowid DESC",
                                   (newest - FIRST_BLOBS if first else after,)):
            if isinstance(value, bytes) and value.startswith(_TOOL_BLOB):
                blobs.append(value)
            if first and time.monotonic() > until:
                break
        self._last_row = newest
        return blobs[::-1]

    @staticmethod
    def _context(db: sqlite3.Connection) -> tuple[int, int] | None:
        """From the newest state of the conversation, a protobuf message: its field 5 holds the tokens (1)
        and the window (2) that Grok Build's header shows."""
        try:
            row = db.execute("SELECT value FROM ItemTable WHERE key = 'agentHost:sessionManifest'").fetchone()
            root = json.loads(row[0])["latestRootBlobIdHex"]
            blob = db.execute("SELECT value FROM cursorDiskKV WHERE key = ?", (f"agentKv:blob:{root}",)).fetchone()[0]
            fill = dict(_fields(next(v for n, v in _fields(blob) if n == 5 and isinstance(v, bytes))))
        except (IndexError, KeyError, StopIteration, TypeError, ValueError):
            return None
        tokens, window = fill.get(1), fill.get(2)
        return (tokens, window) if isinstance(tokens, int) and isinstance(window, int) and window > 0 else None


def session_files(transcript: Path) -> SessionFiles:
    """Those of the session whose transcript is `<id>.jsonl`."""
    return SessionFiles(agent_host_dir() / "sessions" / transcript.stem)
