# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The run-data file: per shard a ring of its most recent runs (`RunRecord`), in one mmap file
per queue, `<home>/queue-<name>-runs.bin`, on the state volume (never a network filesystem).

One writer (the dispatcher, or `queue run-data rebuild` while no dispatcher writes) holds an
exclusive `flock` on the file and writes with `pwrite` (so a full disk is an `OSError`, not a
`SIGBUS` on a mapped page); it and any number of readers map the file read-only. The event and series
logs stay the source of truth: the file is rebuilt from them by `queue run-data rebuild`
(`rundata.rebuild`).

Layout (little-endian). Its dimensions live in the header, so a file of another geometry is
read as it is, and a resize is a new file (a rebuild), not a code change:

- Header, `HEADER_BYTES`: magic, format version, `sets`, `ways`, `ring`, `slot_bytes`, CRC-32
  of these; then the writer's counter of records dropped as too large (advisory); then
  `names_at`, the time of the newest machine rename (`dasteam.machine_names`) when the file was
  created, whose names its records carry (0: none, or a file from before the field), written
  once at creation: a file older than the store's newest rename holds old names, and the trainer
  refuses it until `queue run-data rebuild` (which goes through the renames) replaced it.
- Shard table, `sets * ways` entries of `SHARD_BYTES`: `key_hash` (0: empty), `count` (records
  written under this key), `last_seq`, CRC-32 of the three. A shard is a `key_exact`; it lives
  in the set `key_hash % sets`, in a way holding its hash, else an empty way, else the way
  written longest ago (least recently written), whose ring it then takes over.
- Records, `ring` slots of `slot_bytes` per shard entry: magic, `seq` (global write order),
  `key_hash`, payload length, CRC-32 of these and the payload; the payload is the record as
  compact JSON compressed with zlib. A record whose payload does not fit a slot is not stored
  (the dropped counter counts it); it stays in the logs.

Crash and concurrency safety: the writer writes a record's payload, then its slot header with
the CRC, then the shard entry with its own CRC. A torn or half-written slot or entry (a crash,
or a reader racing the writer) fails its CRC and reads as absent, never as data. Readers take
a shard's records from its ring by `key_hash` and check `key_exact` in the payload, so a ring
being taken over by another key never returns the old key's runs under the new key.

Defaults (`SETS`, `WAYS`, `RING`, `SLOT_BYTES`): 128 sets x 16 ways = 2,048 shards, a ring of
16 runs each, 8 KiB slots: at most 4 KiB + 64 KiB + 256 MiB = about 256 MiB, created sparse.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import mmap
import os
import struct
import zlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from ..config import UNSAFE_SQLITE_FSTYPES, detect_fs_type
from .runrecord import Neighbour, RunRecord

MAGIC = b"DTRUNS\x00\x01"
FORMAT_VERSION = 1
SETS = 128
WAYS = 16
RING = 16
SLOT_BYTES = 8192
HEADER_BYTES = 4096
SHARD_BYTES = 32
SLOT_HEADER_BYTES = 32
SLOT_MAGIC = 0x52524543  # "RREC"

_HEAD = struct.Struct("<8sIIIII")  # magic, version, sets, ways, ring, slot_bytes
_HEAD_CRC = struct.Struct("<I")
_DROPPED = struct.Struct("<Q")
_DROPPED_AT = _HEAD.size + _HEAD_CRC.size
_NAMES_AT = struct.Struct("<d")
_NAMES_AT_AT = _DROPPED_AT + _DROPPED.size
_SHARD = struct.Struct("<QQQ")  # key_hash, count, last_seq
_SHARD_CRC = struct.Struct("<I")
_SLOT = struct.Struct("<IQQI")  # magic, seq, key_hash, payload length
_SLOT_CRC = struct.Struct("<I")


class RunStoreError(Exception):
    """The run-data file cannot be used: unsafe filesystem, locked by another writer, or not a
    run-data file."""


def runs_path(home: Path, queue_name: str) -> Path:
    """The run-data file of a queue."""
    return home / f"queue-{queue_name}-runs.bin"


def rebuild_owed(path: Path, newest_rename_at: float) -> str | None:
    """Why the run-data file at `path` must be rebuilt before a trainer reads it: it was created
    before the store's newest machine rename (`newest_rename_at`), so its records carry the
    names from before it (module doc). None when it need not be (no rename, no file, or a file
    created after the rename)."""
    if newest_rename_at <= 0:
        return None
    try:
        with RunStoreReader(path) as r:
            made = r.names_at()
    except FileNotFoundError:
        return None
    if made >= newest_rename_at:
        return None
    return (f"run-data file {path} was made before the newest machine rename "
            f"(its names as of {made:.0f}, the rename at {newest_rename_at:.0f}): "
            f"stop the dispatcher and run `queue run-data rebuild`")


def key_hash(key_exact: str) -> int:
    """The shard's 64-bit key hash (never 0, which marks an empty shard entry)."""
    h = int.from_bytes(hashlib.blake2b(key_exact.encode("utf-8"), digest_size=8).digest(), "little")
    return h or 1


def unsafe_fs(path: Path) -> str | None:
    """The filesystem type of `path`'s directory when it is a network or shared one (NFS,
    SMB/CIFS, virtiofs, 9p, ...), on which a shared mmap file is not coherent; else None.
    Detected by the mount table (`config.detect_fs_type`), as for the store's SQLite file."""
    t = detect_fs_type(path.parent)
    return t if t and t.lower() in UNSAFE_SQLITE_FSTYPES else None


def encode(rec: RunRecord) -> bytes:
    """A record's payload: compact JSON, zlib-compressed."""
    obj = {
        "tokens": list(rec.tokens), "key_exact": rec.key_exact, "machine": rec.machine, "start": rec.start,
        "wall_s": rec.wall_s, "status": rec.status, "exit_code": rec.exit_code, "interval_s": rec.interval_s,
        "mem_gib": list(rec.mem_gib), "cpu_cores": list(rec.cpu_cores),
        "neighbours": [[list(n.tokens), n.offset_s] for n in rec.neighbours],
        "peak_gib": rec.peak_gib, "peak_at_s": rec.peak_at_s,
        "input_files": rec.input_files, "input_bytes": rec.input_bytes, "input_unknown": rec.input_unknown,
        "default": None if rec.default is None else list(rec.default),
    }
    if rec.memory_v1 is not None:
        obj["memory_v1"] = rec.memory_v1
    if rec.vocabulary is not None:
        obj["vocabulary"] = rec.vocabulary
    if rec.profile is not None:
        obj["profile"] = rec.profile
    return zlib.compress(json.dumps(obj, separators=(",", ":")).encode("utf-8"), 6)


def decode(payload: bytes) -> RunRecord:
    obj = json.loads(zlib.decompress(payload))
    return RunRecord(
        tokens=tuple(obj["tokens"]), key_exact=obj["key_exact"], machine=obj["machine"], start=obj["start"],
        wall_s=obj["wall_s"], status=obj["status"], exit_code=obj["exit_code"], interval_s=obj["interval_s"],
        mem_gib=tuple(obj["mem_gib"]), cpu_cores=tuple(obj["cpu_cores"]),
        neighbours=tuple(Neighbour(tokens=tuple(t), offset_s=o) for t, o in obj["neighbours"]),
        peak_gib=obj.get("peak_gib"), peak_at_s=obj.get("peak_at_s"),  # absent in records stored before
        input_files=obj.get("input_files"), input_bytes=obj.get("input_bytes"),  # likewise
        input_unknown=obj.get("input_unknown"),
        default=_default(obj.get("default")),  # absent in records stored before
        memory_v1=obj.get("memory_v1"),
        vocabulary=obj.get("vocabulary"),  # absent in records stored before
        profile=obj.get("profile"),  # absent without a declared profile, and in records stored before
    )


def _default(v: object) -> tuple[float, float, float, float] | None:
    if not isinstance(v, list) or len(v) != 4:
        return None
    return (float(v[0]), float(v[1]), float(v[2]), float(v[3]))


class _Geometry:
    def __init__(self, sets: int, ways: int, ring: int, slot_bytes: int) -> None:
        self.sets, self.ways, self.ring, self.slot_bytes = sets, ways, ring, slot_bytes
        self.shards = sets * ways
        self.table_at = HEADER_BYTES
        self.records_at = HEADER_BYTES + self.shards * SHARD_BYTES
        self.size = self.records_at + self.shards * ring * slot_bytes

    def header(self) -> bytes:
        head = _HEAD.pack(MAGIC, FORMAT_VERSION, self.sets, self.ways, self.ring, self.slot_bytes)
        return head + _HEAD_CRC.pack(zlib.crc32(head))

    @classmethod
    def read(cls, buf: Any) -> _Geometry:
        if len(buf) < HEADER_BYTES:
            raise RunStoreError("not a run-data file (too short)")
        head = bytes(buf[: _HEAD.size])
        magic, version, sets, ways, ring, slot_bytes = _HEAD.unpack(head)
        (crc,) = _HEAD_CRC.unpack_from(buf, _HEAD.size)
        if magic != MAGIC or crc != zlib.crc32(head):
            raise RunStoreError("not a run-data file (bad magic or header checksum)")
        if version != FORMAT_VERSION:
            raise RunStoreError(f"run-data format version {version} (this code reads {FORMAT_VERSION})")
        if min(sets, ways, ring) < 1 or slot_bytes <= SLOT_HEADER_BYTES:
            raise RunStoreError("run-data header has invalid dimensions")
        g = cls(sets, ways, ring, slot_bytes)
        if len(buf) < g.size:
            raise RunStoreError("run-data file is shorter than its header says")
        return g


class _View:
    """Decoding of a mapped run-data file, shared by the reader and the writer."""

    def __init__(self, buf: Any, geo: _Geometry) -> None:
        self._buf = buf
        self.geo = geo

    def shard(self, idx: int) -> tuple[int, int, int] | None:
        """`(key_hash, count, last_seq)` of a shard entry, None when empty or torn."""
        at = self.geo.table_at + idx * SHARD_BYTES
        raw = bytes(self._buf[at : at + _SHARD.size])
        (crc,) = _SHARD_CRC.unpack_from(self._buf, at + _SHARD.size)
        kh, count, last = _SHARD.unpack(raw)
        if kh == 0 or crc != zlib.crc32(raw):
            return None
        return kh, count, last

    def slot_at(self, idx: int, pos: int) -> int:
        return self.geo.records_at + (idx * self.geo.ring + pos) * self.geo.slot_bytes

    def slot(self, at: int) -> tuple[int, int, bytes] | None:
        """`(seq, key_hash, payload)` of a record slot, None when empty, torn or never written."""
        head = bytes(self._buf[at : at + _SLOT.size])
        magic, seq, kh, length = _SLOT.unpack(head)
        if magic != SLOT_MAGIC or length > self.geo.slot_bytes - SLOT_HEADER_BYTES:
            return None
        (crc,) = _SLOT_CRC.unpack_from(self._buf, at + _SLOT.size)
        payload = bytes(self._buf[at + SLOT_HEADER_BYTES : at + SLOT_HEADER_BYTES + length])
        if crc != zlib.crc32(payload, zlib.crc32(head)):
            return None
        return seq, kh, payload

    def find(self, kh: int) -> int | None:
        base = (kh % self.geo.sets) * self.geo.ways
        for idx in range(base, base + self.geo.ways):
            ent = self.shard(idx)
            if ent is not None and ent[0] == kh:
                return idx
        return None

    def records_of(self, idx: int, kh: int, key_exact: str | None) -> list[tuple[int, RunRecord]]:
        return [(seq, rec) for seq, _, rec in self.located_of(idx, kh, key_exact)]

    def located_of(self, idx: int, kh: int, key_exact: str | None,
                   since_seq: int = 0) -> list[tuple[int, int, RunRecord]]:
        """`(seq, pos, record)` of the shard's records written after `since_seq`, in write order."""
        out: list[tuple[int, int, RunRecord]] = []
        for pos in range(self.geo.ring):
            got = self.slot(self.slot_at(idx, pos))
            if got is None or got[1] != kh or got[0] <= since_seq:
                continue
            rec = self.decoded(got[2])
            if rec is not None and (key_exact is None or rec.key_exact == key_exact):
                out.append((got[0], pos, rec))
        out.sort(key=lambda spr: spr[0])
        return out

    @staticmethod
    def decoded(payload: bytes) -> RunRecord | None:
        try:
            return decode(payload)
        except (ValueError, KeyError, TypeError, zlib.error):
            return None

    def located(self, since_seq: int = 0) -> Iterator[tuple[int, int, int, RunRecord]]:
        """`(seq, shard entry, pos, record)` of every record written after `since_seq`, shard by
        shard (decoding one shard's ring at a time)."""
        for idx in range(self.geo.shards):
            ent = self.shard(idx)
            if ent is None or ent[2] <= since_seq:
                continue
            for seq, pos, rec in self.located_of(idx, ent[0], None, since_seq):
                yield seq, idx, pos, rec

    def record_at(self, idx: int, pos: int, seq: int) -> RunRecord | None:
        """The record in slot `pos` of shard entry `idx` if it is still the one written as `seq`
        under the entry's current key; None when it was overwritten, taken over or is torn."""
        if not (0 <= idx < self.geo.shards and 0 <= pos < self.geo.ring):
            return None
        ent = self.shard(idx)
        if ent is None:
            return None
        got = self.slot(self.slot_at(idx, pos))
        if got is None or got[0] != seq or got[1] != ent[0]:
            return None
        return self.decoded(got[2])

    def runs(self, key_exact: str) -> list[RunRecord]:
        kh = key_hash(key_exact)
        idx = self.find(kh)
        return [] if idx is None else [r for _, r in self.records_of(idx, kh, key_exact)]

    def records(self, since_seq: int = 0) -> list[tuple[int, RunRecord]]:
        out = [(seq, rec) for seq, _, _, rec in self.located(since_seq)]
        out.sort(key=lambda sr: sr[0])
        return out

    def dropped(self) -> int:
        return _DROPPED.unpack_from(self._buf, _DROPPED_AT)[0]

    def names_at(self) -> float:
        return _NAMES_AT.unpack_from(self._buf, _NAMES_AT_AT)[0]


class RunStoreReader:
    """A read-only map of a run-data file."""

    def __init__(self, path: Path) -> None:
        self.path = path
        with path.open("rb") as f:
            st = os.fstat(f.fileno())
            self._ino = (st.st_dev, st.st_ino)
            if st.st_size < HEADER_BYTES:
                raise RunStoreError("not a run-data file (too short)")
            self._mm = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
        try:
            self._view = _View(self._mm, _Geometry.read(self._mm))
        except BaseException:
            self._mm.close()
            raise

    def close(self) -> None:
        self._mm.close()

    def __enter__(self) -> RunStoreReader:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def geometry(self) -> tuple[int, int, int, int]:
        """`(sets, ways, ring, slot_bytes)`."""
        g = self._view.geo
        return g.sets, g.ways, g.ring, g.slot_bytes

    def replaced(self) -> bool:
        """Whether the path now names another file (a rebuild replaced it): reopen to see it."""
        try:
            st = self.path.stat()
        except OSError:
            return True
        return (st.st_dev, st.st_ino) != self._ino

    def runs(self, key_exact: str) -> list[RunRecord]:
        """The shard's stored runs, oldest first (at most `ring`)."""
        return self._view.runs(key_exact)

    def records(self, since_seq: int = 0) -> list[tuple[int, RunRecord]]:
        """Every stored record written after `since_seq`, as `(seq, record)` in write order."""
        return self._view.records(since_seq)

    def located(self, since_seq: int = 0) -> Iterator[tuple[int, int, int, RunRecord]]:
        """Every stored record written after `since_seq` with where it is stored, as `(seq,
        shard entry, pos, record)`, shard by shard (not in write order; one ring decoded at a
        time). `record_at(entry, pos, seq)` reads it again while it is stored."""
        return self._view.located(since_seq)

    def record_at(self, idx: int, pos: int, seq: int) -> RunRecord | None:
        """The record stored as `seq` in slot `pos` of shard entry `idx` (one slot decoded), None
        once the ring overwrote it, another key took the entry over, or the slot is torn."""
        return self._view.record_at(idx, pos, seq)

    def __iter__(self) -> Iterator[RunRecord]:
        return (r for _, r in self._view.records())

    def dropped(self) -> int:
        """Records the writer did not store because they did not fit a slot."""
        return self._view.dropped()

    def names_at(self) -> float:
        """The time of the newest machine rename when the file was created (module doc), 0 for none."""
        return self._view.names_at()


class RunStoreWriter:
    """The one writer of a run-data file: creates it (sparse) when absent, refuses a network or
    shared filesystem, and holds an exclusive lock on it while open. A file it creates carries
    `names_at` (the newest machine rename's time; an existing file keeps its own)."""

    def __init__(self, path: Path, *, sets: int = SETS, ways: int = WAYS, ring: int = RING,
                 slot_bytes: int = SLOT_BYTES, names_at: float = 0.0) -> None:
        self.path = path
        fs = unsafe_fs(path)
        if fs is not None:
            raise RunStoreError(f"refusing a run-data file on a {fs} filesystem ({path}); use a VM-local volume")
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise RunStoreError(f"run-data file {path} is held by another writer") from e
            size = os.fstat(fd).st_size
            if size == 0:
                geo = _Geometry(sets, ways, ring, slot_bytes)
                os.ftruncate(fd, geo.size)
                os.pwrite(fd, geo.header(), 0)
                os.pwrite(fd, _NAMES_AT.pack(float(names_at)), _NAMES_AT_AT)
            self._mm = mmap.mmap(fd, 0, access=mmap.ACCESS_READ)
        except BaseException:
            os.close(fd)
            raise
        self._fd = fd
        try:
            self._view = _View(self._mm, _Geometry.read(self._mm))
        except BaseException:
            self.close()
            raise
        geo = self._view.geo
        self._seq = max((ent[2] for i in range(geo.shards) if (ent := self._view.shard(i)) is not None), default=0)

    def close(self) -> None:
        if self._fd < 0:
            return
        self._mm.close()
        os.close(self._fd)  # releases the lock
        self._fd = -1

    def __enter__(self) -> RunStoreWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def append(self, rec: RunRecord) -> bool:
        """Store a finished run in its shard's ring; False (and counted as dropped) when its
        payload does not fit a slot. Work: one hash, at most `ways` entry reads, one
        compression of the record and a write of at most `slot_bytes`."""
        geo = self._view.geo
        payload = encode(rec)
        if len(payload) > geo.slot_bytes - SLOT_HEADER_BYTES:
            os.pwrite(self._fd, _DROPPED.pack(self._view.dropped() + 1), _DROPPED_AT)
            return False
        kh = key_hash(rec.key_exact)
        idx, count = self._way(kh)
        seq = self._seq + 1
        at = self._view.slot_at(idx, count % geo.ring)
        os.pwrite(self._fd, payload, at + SLOT_HEADER_BYTES)
        head = _SLOT.pack(SLOT_MAGIC, seq, kh, len(payload))
        os.pwrite(self._fd, head + _SLOT_CRC.pack(zlib.crc32(payload, zlib.crc32(head))), at)
        ent = _SHARD.pack(kh, count + 1, seq)
        os.pwrite(self._fd, ent + _SHARD_CRC.pack(zlib.crc32(ent)), geo.table_at + idx * SHARD_BYTES)
        self._seq = seq
        return True

    def _way(self, kh: int) -> tuple[int, int]:
        """The shard entry for `kh` and its record count: its own, an empty one (count 0), or the
        least recently written one of its set, taken over (count 0)."""
        base = (kh % self._view.geo.sets) * self._view.geo.ways
        empty: int | None = None
        oldest: tuple[int, int] | None = None  # (last_seq, idx)
        for idx in range(base, base + self._view.geo.ways):
            ent = self._view.shard(idx)
            if ent is None:
                if empty is None:
                    empty = idx
                continue
            if ent[0] == kh:
                return idx, ent[1]
            if oldest is None or ent[2] < oldest[0]:
                oldest = (ent[2], idx)
        if empty is not None:
            return empty, 0
        assert oldest is not None
        return oldest[1], 0

    def flush(self) -> None:
        """Write the file to disk (rebuild calls it before replacing the live file)."""
        os.fsync(self._fd)
