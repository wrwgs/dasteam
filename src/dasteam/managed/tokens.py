# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The tokens managed members spend (docs/managed.md, "What the members spend").

The bridge of a host reads what its members' CLIs append to their transcripts (`TokenCollector`), adds
up each model request's tokens by minute in memory, and publishes the sums per member and model as
`tokens:<host>`, overwritten by the next. The dashboard reads it and puts list prices on it
(`token_rows`), so that a new price needs no restart here. Only numbers and the names of members and
models are kept or published.
"""

from __future__ import annotations

import json
import os
import sys
import threading
from collections.abc import Callable, Iterator, Mapping
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from ..adapters.chat import ChatAdapter, Usage, UsageReader, get_chat_adapter
from ..adapters.transcript import codex_rollout_path
from ..levels import LevelTable
from ..prices import PriceTable
from ..util import StoreBusy, now_ts

TOKENS_INTERVAL_S = 60.0
# A few missed passes do not blank the figures; a bridge that stopped does.
TOKENS_FRESH_S = 240.0
HOUR_S = 3600.0
# How far back requests are kept: the longest day (the end of daylight saving time).
KEEP_S = 25 * HOUR_S
# How much of a transcript's end its first read covers.
FIRST_READ_BYTES = 64 * 1024 * 1024
PREFIX = "tokens:"

# New input, input read from the cache, written to it, written to it for 1 h, output.
Counts = list[int]
# The model, its effort, and whether the prompt was long enough for the model's higher price.
Kind = tuple[str | None, str | None, bool]


def _add(into: list[Any], more: list[Any]) -> None:
    for i, n in enumerate(more):
        into[i] += n


class _Transcript:
    """One transcript: how far it is read, and its requests' tokens by minute and kind."""

    def __init__(self, path: Path, owner: tuple[str, str], reader: UsageReader, prices: PriceTable) -> None:
        self.path = path
        self.owner = owner  # (topic, member)
        self.reader = reader
        self.prices = prices
        self.minutes: dict[tuple[int, Kind], Counts] = {}
        self._file: tuple[int, int] | None = None
        self._offset = 0

    def read(self, since: float) -> bool:
        """Adds the requests made after `since` in the lines appended since the last read. False when
        the file is gone or is another one now: it is then to be read anew."""
        try:
            st = os.stat(self.path)
            key = (st.st_dev, st.st_ino)
            if self._file is None:
                self._file = key
                if st.st_mtime < since:
                    self._offset = st.st_size  # nothing in it is recent enough
                elif st.st_size > FIRST_READ_BYTES:
                    self._offset = self._line_start(st.st_size - FIRST_READ_BYTES)
            elif key != self._file or st.st_size < self._offset:
                return False
            if st.st_size > self._offset:
                with open(self.path, "rb") as f:
                    f.seek(self._offset)
                    for line in f:
                        if not line.endswith(b"\n"):
                            break  # still being written
                        self._offset += len(line)
                        if any(mark in line for mark in self.reader.marks):
                            self._count(line, since)
        except OSError:
            return False
        return True

    def _line_start(self, offset: int) -> int:
        """Where the first whole line after `offset` starts."""
        with open(self.path, "rb") as f:
            f.seek(offset)
            f.readline()
            return f.tell()

    def _count(self, line: bytes, since: float) -> None:
        try:
            rec = json.loads(line)
        except ValueError:
            return
        used = self.reader.feed(rec) if isinstance(rec, dict) else None
        if used is not None:
            self._tally(used, since)

    def _tally(self, used: Usage, since: float) -> None:
        if used.at < since:
            return
        prompt = (used.new + used.cached + used.written + used.written_1h) // used.requests
        key = (int(used.at // 60), (used.model, used.effort, self.prices.is_long(used.model, prompt)))
        _add(self.minutes.setdefault(key, [0] * 5), [used.new, used.cached, used.written, used.written_1h, used.out])

    def forget(self, before: float) -> None:
        for key in [k for k in self.minutes if k[0] < before // 60]:
            del self.minutes[key]


class _SessionSums(_Transcript):
    """The same for a CLI that records its usage beside the transcript, as sums it writes anew."""

    def __init__(self, path: Path, owner: tuple[str, str], usage: Callable[[], list[Usage]], prices: PriceTable) -> None:
        super().__init__(path, owner, UsageReader(), prices)
        self._usage = usage

    def read(self, since: float) -> bool:
        self.minutes = {}
        for used in self._usage():
            self._tally(used, since)
        return self.path.is_file()


class TokenCollector:
    """Adds up, every `TOKENS_INTERVAL_S`, the tokens of the managed members of `host`'s teams that run
    on it, each with its sub-agents. A session that a member left counts until it ages out; one that it
    left before the bridge started is not known."""

    def __init__(self, store: Any, host: str, tz_name: str | None, prices: PriceTable) -> None:
        self.store = store
        self.host = host
        self.tz_name = tz_name
        self.prices = prices
        self._files: dict[Path, _Transcript] = {}
        self._found: dict[tuple[str, str | None, str | None], Path] = {}

    def poll_once(self, now: float | None = None) -> None:
        now = now_ts() if now is None else now
        since = now - KEEP_S
        current: set[Path] = set()
        for path, owner, adapter, session in self._transcripts():
            current.add(path)
            if path not in self._files and adapter.session_usage is not None:
                self._files[path] = _SessionSums(path, owner, partial(adapter.session_usage, path, session.get("effort")), self.prices)
            elif path not in self._files:
                reader = adapter.make_usage(session.get("model"), session.get("effort"))
                self._files[path] = _Transcript(path, owner, reader, self.prices)
        for path, t in list(self._files.items()):
            read = t.read(since)
            t.forget(since)
            if not read or (path not in current and not t.minutes):
                del self._files[path]
        self.store.report_service(name=PREFIX + self.host, fresh_s=TOKENS_FRESH_S,
                                  data={"host": self.host, "read_at": now, "rows": self._sums(now)})

    def _transcripts(self) -> Iterator[tuple[Path, tuple[str, str], ChatAdapter, Mapping[str, Any]]]:
        """Each member's transcript and its sub-agents', with the member and the session it is of."""
        for team in self.store.list_managed_teams():
            if team["host"] != self.host:
                continue
            for member in self.store.list_managed_members(topic=team["topic"]):
                cli = str(member.get("cli") or "")
                adapter = get_chat_adapter(cli)
                if adapter is None or member.get("host"):
                    continue
                name = str(member["name"])
                session = self.store.get_session(agent=name)
                path = self._find(adapter, session) if session else None
                if path is None:
                    continue
                owner = (str(team["topic"]), name)
                yield path, owner, adapter, session
                if cli == "claude":  # all of them, also those that ended or never joined the team
                    for sub in (path.parent / path.stem / "subagents").rglob("agent-*.jsonl"):
                        yield sub, owner, adapter, {}
                    continue
                for sub_session in self.store.subagent_sessions(parent=name):
                    if sub_session.get("cli") == cli and (found := self._find(adapter, sub_session, parent=path)):
                        yield found, owner, adapter, sub_session

    def _find(self, adapter: ChatAdapter, session: Mapping[str, Any], parent: Path | None = None) -> Path | None:
        """The transcript of a session, or of a sub-agent of the one at `parent`; searched for until found."""
        sid, known = str(session.get("session_id") or "") or None, session.get("transcript_path")
        key = (adapter.cli, sid, known)
        path = self._found.get(key)
        if path is not None and path.is_file():
            return path
        if parent is not None and adapter.cli == "codex":
            known = codex_rollout_path(sid or "", parent_transcript=str(parent), ref_ts=session.get("joined_at"))
        elif parent is not None and adapter.cli == "agy":
            sid = (sid or "").split("/", 1)[0] or None
        path = adapter.find_transcript(sid, known)
        if path is not None:
            self._found[key] = path
        return path

    def _sums(self, now: float) -> list[dict[str, Any]]:
        """Per member and kind: the tokens of the last hour and of today, since midnight in the team's zone."""
        try:
            tz = ZoneInfo(self.tz_name) if self.tz_name else None
        except Exception:
            tz = timezone.utc
        midnight = datetime.fromtimestamp(now, tz=tz).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        starts = {"hour": (now - HOUR_S) // 60, "today": midnight // 60}
        sums: dict[tuple[str, str, Kind], dict[str, Counts]] = {}
        for t in self._files.values():
            for (minute, kind), counts in t.minutes.items():
                for span, start in starts.items():
                    if minute >= start:
                        _add(sums.setdefault((*t.owner, kind), {s: [0] * 5 for s in starts})[span], counts)
        return [{"topic": topic, "member": member, "model": model, "effort": effort, "long": long, **spans}
                for (topic, member, (model, effort, long)), spans in sums.items()]

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.poll_once()
            except StoreBusy:
                pass
            except Exception as e:  # never let one bad pass end the collector
                print(f"dasteam managed serve: tokens spent: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            stop.wait(TOKENS_INTERVAL_S)


def token_rows(store: Any, levels: LevelTable, prices: PriceTable, topics: set[str] | None = None) -> list[dict[str, Any]]:
    """What the hosts' bridges published, of teams `topics` (None: all), a row per member, model and
    level (None: the table has none). For the last hour (`hour`) and today (`today`) each has its
    `[new input, read from the cache, written to it, output]` and, as `hour_usd` and `today_usd`, their
    cost at list prices; None for a model without one."""
    out: dict[tuple[str, str, str | None, int | None], dict[str, Any]] = {}
    for service in store.current_services(prefix=PREFIX):
        for r in service.get("rows") or []:
            if topics is not None and r["topic"] not in topics:
                continue
            model, level = r["model"], levels.level_of(r["model"], r["effort"])
            price = prices.price_of(model)
            row = out.setdefault((r["topic"], r["member"], model, level), {
                "topic": r["topic"], "member": r["member"], "model": model, "level": level,
                "hour": [0] * 4, "today": [0] * 4, "hour_usd": 0.0 if price else None, "today_usd": 0.0 if price else None})
            for span in ("hour", "today"):
                new, cached, written, written_1h, output = r[span]
                _add(row[span], [new, cached, written + written_1h, output])
                if price:
                    row[span + "_usd"] += price.dollars(r[span], long=r["long"])
    return list(out.values())
