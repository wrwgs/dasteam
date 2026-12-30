# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The check behind the monitor's `start_without_build` alert (docs/monitor.md, "Starts without their
builds"): every start in a queue's event log is judged once, against the builds its shard needs.

The dispatcher refuses a start whose builds are not on that machine (`Dispatcher._refuses_start`).
This looks at the starts it made, from outside the tick, so a start found here means that the
refusal was passed by, or that the rows it reads were wrong.

The starts are read from the event log and not from the shard rows, which keep only a shard's last
attempt. A build was there when its `build_hosts` row on that machine is done since before the
start (its own run, an instance, a fetch, or a build shared by key), or when the log says that it
came there before the start and was not lost since: a row that was there at the start may be gone
when the start is judged. Every build counts that counts for the dispatcher, also one that only
orders shards and whose outputs nobody reads."""

from __future__ import annotations

import contextlib
import json
import re
import sys
from pathlib import Path
from typing import Any, BinaryIO

from ..util import fmt_age, fmt_ts
from .eventlog import QueueEventLog
from .scheduler import builds_before, builds_without_outputs, instance_id, shard_specs

KIND = "start_without_build"
META_KEY = "start_check"  # in the queue's meta: the mark in the log, and what is not reported yet
ALERT_EVERY_S = 86400.0  # at most one alert a day
SETTLE_S = 600.0  # after the first start found: the others of its burst, and results, are in the alert
ROWS = 10  # the starts an alert lists; it counts all
HEAD_BYTES = 120  # of a log file's first line, by which the file is known after a rotation
ROUNDED_S = 0.001  # the log's times are rounded to it

_EVENT = re.compile(rb'\{"t":[^,]+,"ev":"(\w+)"')
_READ = frozenset({b"start", b"end", b"build_usable", b"build_shared", b"build_outputs_lost", b"build_keys_lost",
                   b"job_end"})


def _note(text: str) -> None:
    print(f"dasteam monitor: start check: {text}", file=sys.stderr, flush=True)


class StartCheck:
    """The check of one queue. `poll` judges the starts logged since the last one; `due` is the
    alert to raise, if any, and `reported` says that it was."""

    def __init__(self, store: Any, logs_dir: Path, queue_name: str) -> None:
        self.store = store
        self.queue_name = queue_name
        self.log = QueueEventLog(logs_dir, queue_name).path
        # By job and machine, the build runs the log says are there (the build, or its instance). Kept
        # in this process only: the first poll makes it again from the log before the mark (`_recall`).
        self._made: dict[str, dict[str, set[str]]] = {}
        self._recalled = False

    def _state(self) -> dict[str, Any]:
        return self.store.get_queue_meta(self.queue_name, META_KEY) or {}

    def poll(self) -> None:
        """Judge the starts logged since the mark, and move it. The first poll sets the mark at the
        log's end: what ran before the check did is not judged."""
        state = self._state()
        if not self._recalled and state.get("mark") is not None:
            self._recall(state["mark"])
            self._recalled = True
        events, mark = self._read(state.get("mark"))
        if mark == state.get("mark"):
            return
        found = self._judge(events)
        state = {"n": 0, "found": [], **state, "mark": mark}
        state["n"] += len(found)
        state["found"] = [*state["found"], *found][:ROWS]
        self.store.set_queue_meta(self.queue_name, META_KEY, state)

    # ------------------------------------------------------------------
    # The log since the mark
    # ------------------------------------------------------------------

    def _read(self, mark: dict[str, Any] | None) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        """The events since `mark` that the check uses, and the new mark: a file's head and the
        offset in it. The log's previous file is read to its end when the mark is in it."""
        try:
            log = self.log.open("rb")
        except FileNotFoundError:  # none yet, or just rotated away
            return [], mark
        with log:  # opened before the previous file: a rotation between the two hides nothing
            head = self._head(log)
            if not head:
                return [], mark
            if mark is None:
                return [], {"head": head, "offset": self._events(log, 0, [])}
            events: list[dict[str, Any]] = []
            offset = int(mark["offset"])
            if mark["head"] != head:
                self._read_previous(mark, head, events)
                offset = 0
            return events, {"head": head, "offset": self._events(log, offset, events)}

    def _recall(self, mark: dict[str, Any]) -> None:
        """Follow the builds in the log's two files up to `mark`: a restarted monitor knows again what
        came to each machine, also where the rows are gone when the next starts are judged."""
        events: list[dict[str, Any]] = []
        with contextlib.ExitStack() as files:
            opened: list[BinaryIO] = []
            for path in (self.log, self.log.with_name(self.log.name + ".1")):  # in the order of `_read`
                with contextlib.suppress(FileNotFoundError):
                    opened.insert(0, files.enter_context(path.open("rb")))
            for f in opened:
                here = self._head(f) == mark["head"]
                self._events(f, 0, events, until=int(mark["offset"]) if here else None, kinds=_READ - {b"start"})
                if here:
                    self._judge(events)
                    return
        # The mark is in neither file: all they hold is read, in its order, by `_read`.

    def _read_previous(self, mark: dict[str, Any], head: str, events: list[dict[str, Any]]) -> None:
        try:
            prev = self.log.with_name(self.log.name + ".1").open("rb")
        except FileNotFoundError:
            _note(f"queue {self.queue_name}: the log's previous file is gone; its starts since the last check are not judged")
            return
        with prev:
            prev_head = self._head(prev)
            if prev_head == head:  # it was rotated while the two were opened
                return
            if prev_head != mark["head"]:
                _note(f"queue {self.queue_name}: the log was rotated more than once since the last check; "
                      "the starts in the files between are not judged")
            self._events(prev, int(mark["offset"]) if prev_head == mark["head"] else 0, events)

    @staticmethod
    def _head(f: BinaryIO) -> str:
        f.seek(0)
        return f.readline(HEAD_BYTES).decode("utf-8", "replace")

    @staticmethod
    def _events(f: BinaryIO, offset: int, events: list[dict[str, Any]], until: int | None = None,
                kinds: frozenset[bytes] = _READ) -> int:
        """Add the events of `f` of `kinds` from `offset` on (up to `until`) to `events`; the offset
        after its last whole line."""
        f.seek(offset)
        for line in f:
            if not line.endswith(b"\n") or (until is not None and offset >= until):
                break
            offset += len(line)
            m = _EVENT.match(line)
            if m is None or m[1] not in kinds:
                continue
            try:
                events.append(json.loads(line))
            except ValueError:
                _note(f"a line of {f.name} is not JSON; skipped")
        return offset

    # ------------------------------------------------------------------
    # The starts
    # ------------------------------------------------------------------

    def _judge(self, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """The starts of `events` that lacked a build. The jobs are read after the log was, so each
        start's job is at least as new as the start."""
        found: list[dict[str, Any]] = []
        jobs: dict[str, tuple[dict[str, Any], dict[str, dict[str, Any]]] | None] = {}
        for e in events:
            try:
                job_id = str(e["job"])
                if e["ev"] != "start":
                    self._follow(job_id, e)
                    continue
                if job_id not in jobs:
                    job = self.store.get_job(job_id)
                    jobs[job_id] = None if job is None else (job, shard_specs(job))
                got = jobs[job_id]
                missing = self._missing(e, *got) if got is not None else {}
                if missing:
                    found.append({"t": e["t"], "job": job_id, "shard": e["shard"], "attempt": e.get("attempt"),
                                  "who": e.get("who"), "host": e["worker"], "missing": missing})
            except (AttributeError, KeyError, TypeError, ValueError) as err:  # not to stop at it at each poll
                _note(f"queue {self.queue_name}: a `{e.get('ev')}` event of job {e.get('job')} cannot be read "
                      f"({type(err).__name__}: {err}); skipped")
        return found

    def _follow(self, job_id: str, e: dict[str, Any]) -> None:
        """What `e` says about where builds of its job are."""
        ev = e["ev"]
        if ev == "job_end":
            self._made.pop(job_id, None)
            return
        made = self._made.setdefault(job_id, {})
        if ev == "end" and e.get("state") == "done":
            made.setdefault(str(e.get("worker")), set()).add(str(e["shard"]))
        elif ev == "build_shared":
            made.setdefault(str(e["host"]), set()).add(str(e["shard"]))
        elif ev == "build_usable":
            for host, builds in e["builds"].items():
                made.setdefault(str(host), set()).update(builds)
        elif ev == "build_outputs_lost":
            made.pop(str(e["host"]), None)
        elif ev == "build_keys_lost":  # the job's own runs there still have their rows
            made.pop(str(e["worker"]), None)

    def _missing(self, e: dict[str, Any], job: dict[str, Any], specs: dict[str, dict[str, Any]]) -> dict[str, str]:
        """The builds that start `e` needed (`scheduler.builds_not_there`, as of the start) and that
        were not on its machine, each with what became of it there."""
        sid, host, before = str(e["shard"]), str(e.get("worker")), float(e["t"]) + ROUNDED_S
        # A fetch needs no build. Its row may be gone by now, and its spec then reads as the build's.
        if sid not in specs or (e.get("tokens") or [None])[0] == "dasteam-archive":
            return {}
        ended = {s["shard_id"]: float(s.get("ended_at") or 0.0) for s in job["shards"]}
        need = builds_before(specs, sid) - {b for b in builds_without_outputs(job) if ended[b] <= before}
        rows = {r["build_id"]: r for r in job.get("build_hosts") or [] if r["host"] == host}
        made = self._made.get(str(job["id"]), {}).get(host, set())
        out: dict[str, str] = {}
        for b in sorted(need):
            row = rows.get(b)
            done = row is not None and row["state"] == "done"
            if b in made or instance_id(b, host) in made or (done and float(row["ended_at"] or 0.0) <= before):
                continue
            out[b] = ("not asked for there" if row is None else
                      f"done {fmt_age(float(row['ended_at']) - float(e['t']))} after the start" if done else str(row["state"]))
        return out

    # ------------------------------------------------------------------
    # The alert
    # ------------------------------------------------------------------

    def due(self, now: float, timezone: str | None) -> dict[str, str] | None:
        """The alert to raise now (`dedup_key`, `detail`, and `mail_detail` with the first starts and
        their results), or None."""
        state = self._state()
        found = state.get("found") or []
        if not found or now - float(found[0]["t"]) < SETTLE_S or now - float(state.get("alerted_at") or 0.0) < ALERT_EVERY_S:
            return None
        n, first = int(state["n"]), found[0]
        detail = (f"queue {self.queue_name}: {n} shard start{'s' if n > 1 else ''} on a machine that lacked a build the shard "
                  f"needs, the first {first['job']}/{first['shard']} on {first['host']} at {fmt_ts(first['t'], timezone)}. "
                  "The dispatcher should have refused it: find how it passed, and run these shards again "
                  "(their results may come from other sources)")
        rows = [f"- {f['job']}/{f['shard']} ({f['who']}) on {f['host']}, {fmt_ts(f['t'], timezone)}: "
                + ", ".join(f"{b} {how}" for b, how in f["missing"].items()) + f"; result: {self._result(f)}" for f in found]
        if n > len(rows):
            rows.append(f"- and {n - len(rows)} more")
        return {"dedup_key": f"{KIND}:{self.queue_name}:{first['job']}:{first['shard']}:{first['attempt']}", "detail": detail,
                "mail_detail": "\n".join([detail + ".", "", *rows, "", "Clear it with `dasteam alerts --resolve ID`."])}

    def _result(self, f: dict[str, Any]) -> str:
        """The state of the shard's last attempt."""
        job = self.store.get_job(f["job"]) or {"shards": []}
        return next((str(s["state"]) for s in job["shards"] if s["shard_id"] == f["shard"]), "unknown")

    def reported(self, now: float) -> None:
        """What was found is in an alert: the next one is a day away and starts afresh."""
        self.store.set_queue_meta(self.queue_name, META_KEY, {"mark": self._state().get("mark"), "alerted_at": now})
