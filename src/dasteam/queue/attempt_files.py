# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""An attempt's log and out files, delivered by its worker to the coordinator (docs/queue.md,
"Logs and out files").

At the receipt, the worker that ran an attempt puts its log (`log`) and each file the command
wrote to `$QUEUE_OUT` (`out/<path>`) into the coordinator's store (`put_attempt_file`: through
the daemon, `PUT /blob`, from a worker on another machine). `queue show`, `queue out` and result
mails read that copy (`log_text`); no directory is shared between machines. Limits
(`[queues.<q>] attempt_file_cap_mib`, `attempt_job_cap_mib`), the coordinator's own: it keeps
no file over the file cap (its daemon refuses the upload before reading it) and none that would
take the job's files over the job cap. The worker cuts a log over the file cap to its head and
tail with a note between them before it sends it, never silently, and sends no out file over
it; each file not kept as it is is named in the receipt's `delivered` notes."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

MIB = 1024 * 1024


def _cut(size: int, cap: int) -> tuple[int, int, bytes, str]:
    """How a log of `size` bytes over `cap` is kept: the bytes of its head and of its tail, the
    line between them that says how much is not kept, and the note that says so."""
    note = f"log of {size} bytes over the cap of {cap}: kept as its head and tail"
    mark = f"\n[dasteam: {size - cap} bytes of this log not kept here: {note}]\n".encode()
    keep = max(0, cap - len(mark))
    return keep // 2, keep - keep // 2, mark, note


def cap_log(data: bytes, cap: int) -> tuple[bytes, str | None]:
    """`data` kept within `cap` bytes: whole, or its head and tail with a line between them that
    says how much of it is not kept (and the note that says so)."""
    if len(data) <= cap:
        return data, None
    head, tail, mark, note = _cut(len(data), cap)
    return data[:head] + mark + (data[len(data) - tail:] if tail else b""), note


def read_log(path: Path, cap: int) -> tuple[bytes, str | None]:
    """The log at `path` as `cap_log` keeps it, reading only its head and tail when it is over
    `cap`; empty when there is none."""
    if not path.is_file():
        return b"", None
    size = path.stat().st_size
    if size <= cap:
        return path.read_bytes(), None
    head, tail, mark, note = _cut(size, cap)
    with path.open("rb") as fh:
        first = fh.read(head)
        fh.seek(size - tail)
        last = fh.read(tail) if tail else b""
    return first + mark + last, note


BEAT_S = 5.0  # seconds of delivering between two heartbeats


def deliver(store: Any, job_id: str, shard_id: str, attempt: int, log_path: Path, out_dir: Path | None,
            *, file_cap: int, beat: Callable[[], None] | None = None) -> dict[str, Any]:
    """Put an attempt's log and out files into the coordinator's store (module docstring): the
    count of files kept and a note for each one not kept as it is (never raises: a store that
    cannot be reached is a note too). `beat` is called between files once `BEAT_S` have passed since
    the start or the last call, so a long delivery does not read as a dead worker."""
    beaten = time.monotonic()
    kept = 0
    notes: list[str] = []

    def put(name: str, data: bytes, note: str | None) -> None:
        nonlocal kept, beaten
        if beat is not None and time.monotonic() - beaten >= BEAT_S:
            beat()
            beaten = time.monotonic()
        try:
            got = store.put_attempt_file(job_id, shard_id, int(attempt), name, data, note=note)
        except Exception as e:  # noqa: BLE001 - the receipt names what was not delivered
            notes.append(f"{name}: not delivered: {e}")
            return
        if got and got.get("stored"):
            kept += 1
            if note:
                notes.append(f"{name}: {note}")
        else:
            notes.append(str((got or {}).get("note") or f"{name}: not kept"))

    try:
        data, note = read_log(log_path, file_cap)
    except OSError as e:
        data, note = b"", None
        notes.append(f"log: cannot be read: {e}")
    put("log", data, note)
    if out_dir is not None and out_dir.is_dir():
        for root, _dirs, files in os.walk(out_dir):
            for f in sorted(files):
                p = Path(root) / f
                rel = p.relative_to(out_dir).as_posix()
                try:
                    if p.is_symlink() or not p.is_file():
                        notes.append(f"out/{rel}: not kept, not a regular file")
                        continue
                    size = p.stat().st_size
                    if size > file_cap:
                        notes.append(f"out/{rel}: not kept, {size} bytes over the cap of {file_cap}")
                        continue
                    put(f"out/{rel}", p.read_bytes(), None)
                except OSError as e:
                    notes.append(f"out/{rel}: cannot be read: {e}")
    return {"kept": kept, "notes": notes}


def log_text(store: Any, job_id: str, shard: dict[str, Any]) -> str | None:
    """The log of a shard's last attempt as the coordinator keeps it, or None when none was
    delivered (the shard has not ended on a worker, or ran before logs were delivered)."""
    attempt = int(shard.get("attempts") or 0)
    if attempt <= 0:
        return None
    got = store.get_attempt_file(job_id, str(shard["shard_id"]), attempt, "log")
    return None if got is None else bytes(got["data"]).decode("utf-8", errors="replace")
