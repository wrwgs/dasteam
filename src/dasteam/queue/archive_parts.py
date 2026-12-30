# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The archive of a build's outputs (`archive`) in parts, compressed and extracted in parallel
(docs/scheduling.md, "Archive transfer").

An archive is one tar cut into parts, each compressed on its own (one zstd frame) and written one
after the other. zstd reads frames in a row as one stream, so the whole is one ordinary
`.tar.zst`: a fetching server whose code knows no parts reads it as before. The archive's record
lists the parts in order (`parts`), and a reader that has the list decompresses and extracts them
side by side. An entry is
- the part's compressed size: a run of whole tar members, headers and contents. The last header
  may be of a file whose contents are the parts after it;
- `[compressed size, bytes]`: that many bytes of that file's contents, the next ones in order (the
  last one with the padding tar puts after a file).

Extraction differs from reading the tar in order in this only: links are made after every file is
whole (a hard link copies a file; no symbolic link the archive brings is there while paths are
checked and files written), and directories get their mode and times last.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import hmac
import io
import multiprocessing
import multiprocessing.connection
import os
import shutil
import signal
import stat
import subprocess
import tarfile
import threading
import uuid
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterator

# Contents of one part before compression, at least; more in an archive that would otherwise have
# over `MAX_PARTS` (the record is one line of at most 64 KiB, `archive._read_line`).
PART_BYTES = 32 << 20
MAX_PARTS = 1000
# Parts compressed or extracted at a time, at most (each holds its part in memory).
WORKERS = 8
_IO = 1 << 20
# The names under which a fetch writes files before they are whole; a pack leaves them out.
TEMP = ".dasteam-fetch-"


class Refused(Exception):
    """The archive may not be packed, or not be extracted here; the message says why."""


def workers() -> int:
    try:
        cpus = len(os.sched_getaffinity(0))  # type: ignore[attr-defined]
    except (AttributeError, OSError):  # macOS
        cpus = os.cpu_count() or 1
    return max(2, min(WORKERS, cpus))


# --- pack ---------------------------------------------------------------------------------------


@dataclass
class _Part:
    """What one part holds: bytes, or a range `(path, offset, length)` of a file, in order."""
    pieces: list[bytes | tuple[str, int, int]] = field(default_factory=list)
    size: int = 0
    contents: bool = False  # contents of the file whose header ended an earlier part

    def add(self, piece: bytes | tuple[str, int, int]) -> None:
        self.size += len(piece) if isinstance(piece, bytes) else piece[2]
        self.pieces.append(piece)


def members(outputs: list[tuple[str, Path]], check: Callable[[tarfile.TarInfo], None]) -> Iterator[tuple[tarfile.TarInfo, str]]:
    """The tar members of the outputs `(name in the archive, path)`, each with its path, as
    `TarFile.add` makes them: a directory before what it holds, a second name of a file as a hard
    link to the first. One reached through two outputs comes once. `check` may refuse one."""
    seen: set[str] = set()
    with tarfile.open(fileobj=io.BytesIO(), mode="w", format=tarfile.PAX_FORMAT) as tf:
        todo = [(name, str(path)) for name, path in reversed(outputs)]
        while todo:
            name, path = todo.pop()
            if name in seen or os.path.basename(name).startswith(TEMP) or not os.path.lexists(path):
                continue
            seen.add(name)
            m = tf.gettarinfo(path, name)
            if m is None:  # a socket
                continue
            check(m)
            yield m, path
            if m.isdir():
                todo += [(f"{name}/{e}", os.path.join(path, e)) for e in sorted(os.listdir(path), reverse=True)]


def _cut(found: list[tuple[tarfile.TarInfo, str]]) -> Iterator[_Part]:
    """The parts of the tar of `found` (module docstring)."""
    want = max(PART_BYTES, sum(m.size for m, _ in found if m.isreg()) // (MAX_PARTS // 2))
    part = _Part()
    for m, path in found:
        part.add(m.tobuf(tarfile.PAX_FORMAT, tarfile.ENCODING, "surrogateescape"))
        if m.isreg() and m.size:
            pad = bytes(-m.size % tarfile.BLOCKSIZE)
            if m.size > want:
                yield part
                for at in range(0, m.size, want):
                    part = _Part(contents=True)
                    part.add((path, at, min(want, m.size - at)))
                    if at + want >= m.size:
                        part.add(pad)
                    yield part
                part = _Part()
            else:
                part.add((path, 0, m.size))
                part.add(pad)
        if part.size >= want:
            yield part
            part = _Part()
    part.add(bytes(tarfile.RECORDSIZE))  # the end of the archive
    yield part


def _compress(part: _Part, command: list[str]) -> tuple[bytes, bytes]:
    z = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
    assert z.stdin is not None and z.stdout is not None
    _widen(z.stdin, z.stdout)
    got: list[bytes] = []
    out = z.stdout
    reader = threading.Thread(target=lambda: got.append(out.read()), daemon=True)
    reader.start()
    try:
        try:
            for piece in part.pieces:
                if isinstance(piece, bytes):
                    _write(z.stdin.fileno(), piece)
                    continue
                path, at, left = piece
                fd = os.open(path, os.O_RDONLY)
                try:
                    while left:
                        n = _pass(fd, at, min(left, _IO), z.stdin.fileno())
                        if not n:
                            raise OSError(f"{path} became shorter while it was packed")
                        at += n
                        left -= n
                finally:
                    os.close(fd)
        except BrokenPipeError:
            pass  # its exit status says why
        except BaseException:
            z.kill()
            raise
    finally:
        z.stdin.close()
        reader.join()
        z.stdout.close()
        rc = z.wait()
    if rc != 0:
        raise Refused(f"{command[0]} exited {rc}")
    data = got[0]
    return data, hashlib.sha256(data).digest()


def _widen(*pipes: Any) -> None:
    """Larger pipe buffers where the system has them (Linux): fewer, larger reads and writes."""
    if hasattr(fcntl, "F_SETPIPE_SZ"):
        for p in pipes:
            try:
                fcntl.fcntl(p, fcntl.F_SETPIPE_SZ, _IO)
            except OSError:  # over the user's limit
                pass


def _pass(fd: int, at: int, n: int, pipe: int) -> int:
    """Up to `n` bytes at `at` of the file `fd` into `pipe`, by the kernel where it can (Linux)."""
    if hasattr(os, "splice"):
        try:
            return os.splice(fd, pipe, n, offset_src=at)
        except OSError as e:
            if e.errno != errno.EINVAL:  # a filesystem that cannot
                raise
    data = os.pread(fd, n, at)
    _write(pipe, data)
    return len(data)


class _Buffers(threading.local):
    """Memory each thread uses again for its next part: fresh memory costs a page fault per page."""

    def __init__(self) -> None:
        self.kept: dict[str, bytearray] = {}

    def get(self, use: str, n: int, keep: int = 0) -> memoryview:
        """At least `n` bytes for `use`, beginning with the `keep` bytes it held."""
        old = self.kept.get(use, bytearray())
        if len(old) < n:
            new = bytearray(max(n, len(old) * 3 // 2))
            new[:keep] = memoryview(old)[:keep]
            self.kept[use] = old = new
        return memoryview(old)


class _View(io.RawIOBase):
    """A tar in memory, as the file `tarfile` reads its headers from: without a copy of it."""

    def __init__(self, view: memoryview) -> None:
        self.view, self.at = view, 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.at

    def seek(self, at: int, whence: int = 0) -> int:
        self.at = at + (0, self.at, len(self.view))[whence]
        return self.at

    def read(self, n: int = -1) -> bytes:
        got = bytes(self.view[self.at:len(self.view) if n < 0 else self.at + n])
        self.at += len(got)
        return got


def _write(fd: int, data: bytes | bytearray | memoryview) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def write(out: BinaryIO, found: list[tuple[tarfile.TarInfo, str]], command: list[str]) -> tuple[list[Any], str, list[bytes]]:
    """Write the tar of `found` (`members`) to `out` in parts, each compressed by `command`;
    returns the record's `parts`, the whole-archive sha256 hex digest (plain digest for a single
    part, sha256 of the concatenated part digests for multiple parts), and per-part sha256 digests."""
    listed: list[Any] = []
    digests: list[bytes] = []
    pending: deque[tuple[_Part, Future[tuple[bytes, bytes]]]] = deque()

    def take() -> None:
        part, done = pending.popleft()
        data, digest = done.result()
        _write(out.fileno(), data)
        digests.append(digest)
        listed.append([len(data), part.size] if part.contents else len(data))

    n = workers()
    pool = ThreadPoolExecutor(n, thread_name_prefix="archive-pack")
    try:
        for part in _cut(found):
            pending.append((part, pool.submit(_compress, part, command)))
            if len(pending) > n:
                take()
        while pending:
            take()
    finally:
        pool.shutdown(cancel_futures=True)
    whole_hex = digests[0].hex() if len(digests) == 1 else hashlib.sha256(b"".join(digests)).hexdigest()
    return listed, whole_hex, digests


# --- fetch --------------------------------------------------------------------------------------


def listed(parts: Any, size: int) -> list[tuple[int, int | None]] | None:
    """The record's `parts` as (compressed size, bytes of contents or None), or None when they are
    no parts of an archive of `size` bytes."""
    got: list[tuple[int, int | None]] = []
    if not isinstance(parts, list) or not parts:
        return None
    for p in parts:
        z, n = p if isinstance(p, list) and len(p) == 2 else (p, None)
        if type(z) is not int or z <= 0 or not (n is None or type(n) is int and n > 0) or (n is not None and not got):
            return None
        got.append((z, n))
    return got if sum(z for z, _ in got) == size else None


@dataclass(frozen=True)
class Place:
    """Where a member goes: `rel` in `tree`, in or as the archive's output `out` there."""
    tree: str
    out: str
    rel: str

    @property
    def path(self) -> str:
        return f"{self.tree}/{self.rel}"


@dataclass(frozen=True)
class _Job:
    """A part for a worker: its bytes in the archive, and for contents the unfinished file they
    go into (`temp`), where there and how many."""
    index: int
    at: int
    size: int
    temp: str | None = None
    to: int = 0
    contents: int = 0
    sha256: bytes | None = None


@dataclass
class _Done:
    """What a worker says of its part: the members it placed, or why it failed."""
    files: list[Place] = field(default_factory=list)
    dirs: list[tuple[tarfile.TarInfo, Place]] = field(default_factory=list)
    links: list[tuple[tarfile.TarInfo, Place]] = field(default_factory=list)
    split: tuple[tarfile.TarInfo, Place, str] | None = None  # the file whose contents follow
    failed: str | None = None


class Extraction:
    """Extracts the parts of one archive with worker processes (threads would wait for one another:
    most of the work on small files is Python's). `place` names where a member goes or raises
    `Refused`; `linked` names the place of a hard link's target; `command` decompresses.

    A file is written under a temporary name in a directory of this fetch in its output
    (`TEMP`, removed at the end) and renamed into place whole, so no fetch that ends early, however
    it ends, leaves a part of a file under its name, and none is written through a hard link."""

    def __init__(self, place: Callable[[tarfile.TarInfo], Place], linked: Callable[[str], tuple[str, str] | None],
                 outputs: list[tuple[str, str]], command: list[str]) -> None:
        self.place, self.linked, self.command = place, linked, command
        self.outputs = outputs  # (tree, path there)
        self.temp = f"{TEMP}{uuid.uuid4().hex[:12]}"
        self.count = 0
        self.made: set[str] = set()  # directories known to be there
        self.buffers = _Buffers()
        root = hasattr(os, "geteuid") and os.geteuid() == 0
        self.owner = tarfile.open(fileobj=io.BytesIO(), mode="w") if root else None  # for `chown`

    def run(self, parts: list[tuple[int, int | None]], links: list[Callable[[], Any]],
            part_hashes: list[bytes] | None = None) -> int:
        """Extract `parts` with one worker per entry of `links`, each of which opens that worker's
        link to the archive (`archive_link`). Returns the number of members. Raises when the
        archive is torn, refused or cannot be written; every file it leaves is whole then."""
        ctx = multiprocessing.get_context("fork")
        pipes: list[Any] = []
        workers: dict[Any, Any] = {}
        try:
            for link in links:
                here, there = ctx.Pipe()
                pipes.append(here)
                p = ctx.Process(target=self._work, args=(there, link, list(pipes)), daemon=True)
                p.start()
                there.close()
                workers[here] = p
            return self._dispatch(parts, workers, part_hashes)
        finally:
            for here, p in workers.items():
                here.close()
                p.terminate()
            for p in workers.values():
                p.join()
            self._sweep()

    def _sweep(self) -> None:
        """Remove the temporary files (`_temp`)."""
        for tree, out in self.outputs:
            shutil.rmtree(f"{tree}/{out}/{self.temp}", ignore_errors=True)
            beside = os.path.dirname(f"{tree}/{out}")
            with contextlib.suppress(OSError):
                for name in os.listdir(beside):
                    if name.startswith(self.temp):
                        os.unlink(f"{beside}/{name}")

    def _dispatch(self, parts: list[tuple[int, int | None]], workers: dict[Any, Any],
                  part_hashes: list[bytes] | None = None) -> int:
        jobs: deque[_Job] = deque()
        held: dict[int, list[_Job]] = {}  # by the part of the file's header: its contents
        left: dict[int, int] = {}
        at = to = head = 0
        for i, (size, contents) in enumerate(parts):
            digest = part_hashes[i] if part_hashes is not None else None
            if contents is None:
                jobs.append(_Job(i, at, size, sha256=digest))
                head, to = i, 0
            else:
                held.setdefault(head, []).append(_Job(head, at, size, "", to, contents, sha256=digest))
                to += contents
            at += size
        seen: set[Place] = set()
        files: set[tuple[str, str]] = set()
        dirs: list[tuple[tarfile.TarInfo, Place]] = []
        found: list[tuple[tarfile.TarInfo, Place]] = []
        split: dict[int, tuple[tarfile.TarInfo, Place, str]] = {}
        busy: dict[Any, _Job] = {}
        idle: list[Any] = []

        def note(where: Place) -> None:
            if where in seen:
                raise Refused(f"holds {where.rel!r} twice")
            seen.add(where)

        waiting = set(workers)  # those that have not opened their link
        while jobs or busy or held:
            while jobs and idle:
                conn = idle.pop()
                busy[conn] = jobs.popleft()
                conn.send(busy[conn])
            if not busy and not waiting:
                raise Refused("cannot be read: the connection to its server ended")
            for conn in multiprocessing.connection.wait([*busy, *waiting]):
                job = busy.pop(conn, None)
                try:
                    said = conn.recv()
                except EOFError:
                    said = None
                if conn in waiting:
                    waiting.discard(conn)
                    if said:
                        idle.append(conn)
                    continue
                assert job is not None
                if said is None:
                    raise Refused("could not be extracted: a worker process ended")
                if said == "link":  # it lost its link: another one takes the part
                    jobs.appendleft(job)
                    continue
                if said.failed is not None:
                    raise Refused(said.failed)
                idle.append(conn)
                for where in [*said.files, *(w for _, w in said.dirs), *(w for _, w in said.links)]:
                    note(where)
                files.update((w.tree, w.rel) for w in said.files)
                dirs += said.dirs
                found += said.links
                if job.temp is None:
                    more = held.pop(job.index, [])
                    if bool(more) != (said.split is not None):
                        raise Refused("is torn: contents of no file")
                    if said.split is not None:
                        m, where, temp = split[job.index] = said.split
                        note(where)
                        if sum(j.contents for j in more) != m.size + -m.size % tarfile.BLOCKSIZE:
                            raise Refused(f"is torn: {m.name!r} is not of its size")
                        left[job.index] = len(more)
                        jobs.extendleft(replace(j, temp=temp) for j in reversed(more))
                else:
                    left[job.index] -= 1
                    if not left[job.index]:
                        m, where, temp = split[job.index]
                        os.truncate(temp, m.size)  # the padding
                        self._attributes(m, temp)
                        self._put(temp, where)
                        files.add((where.tree, where.rel))
        self._finish(files, dirs, found)
        return len(seen)

    # A worker process.

    def _work(self, conn: Any, link: Callable[[], Any], others: list[Any]) -> None:
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, signal.SIG_DFL)  # not what the process it is a copy of does
        for other in others:  # else a worker would outlive a killed parent
            other.close()
        try:
            source = link()
        except (OSError, ValueError, KeyError):
            source = None
        conn.send(source is not None)
        while source is not None:
            try:
                job = conn.recv()
            except EOFError:
                return
            try:
                data = self._read(source, job.at, job.size)
            except (OSError, ValueError):
                conn.send("link")
                return
            done = _Done()
            try:
                if job.sha256 is not None and not hmac.compare_digest(hashlib.sha256(data).digest(), job.sha256):
                    raise Refused("is torn: sha256 mismatch")
                if job.temp is None:
                    self._members(data, done)
                else:
                    self._contents(data, job)
            except Refused as e:
                done = _Done(failed=str(e))
            except tarfile.TarError as e:
                done = _Done(failed=f"is torn: {e}")
            except OSError as e:
                done = _Done(failed=f"could not be extracted: {e}")
            conn.send(done)

    def _read(self, source: Any, at: int, n: int) -> memoryview:
        view = self.buffers.get("part", n)[:n]
        source.ask(at, n)
        rest = view
        while rest:
            got = source.into(rest)
            if not got:
                raise OSError("ended early")
            rest = rest[got:]
        return view

    def _decompress(self, data: memoryview, stdout: int) -> tuple[subprocess.Popen[bytes], threading.Thread]:
        z = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=stdout, bufsize=0)
        _widen(*(p for p in (z.stdin, z.stdout) if p is not None))

        def feed() -> None:
            assert z.stdin is not None
            try:
                _write(z.stdin.fileno(), data)
            except OSError:
                pass  # its exit status says why
            finally:
                z.stdin.close()

        feeder = threading.Thread(target=feed, daemon=True)
        feeder.start()
        return z, feeder

    def _ended(self, z: subprocess.Popen[bytes], feeder: threading.Thread) -> None:
        feeder.join()
        rc = z.wait()
        if rc != 0:
            raise Refused(f"is torn: {self.command[0]} exited {rc}")

    def _members(self, data: memoryview, done: _Done) -> None:
        z, feeder = self._decompress(data, subprocess.PIPE)
        assert z.stdout is not None
        n = 0
        try:
            buf = self.buffers.get("tar", PART_BYTES)
            while got := os.readv(z.stdout.fileno(), [buf[n:]]):
                n += got
                if n == len(buf):
                    buf = self.buffers.get("tar", 2 * n, keep=n)
        finally:
            z.stdout.close()
            self._ended(z, feeder)
        tar = buf[:n]
        with tarfile.open(fileobj=_View(tar), mode="r:") as tf:
            while True:
                try:
                    m = tf.next()
                except tarfile.ReadError:
                    # `next` first looks for the last byte of the member before, which a split
                    # file has in other parts.
                    if done.split is None:
                        raise
                    return
                if m is None:
                    break
                if done.split is not None:
                    raise Refused(f"is torn inside {done.split[0].name!r}")
                self._member(m, tar, done)
            if done.split is None and bytes(tar[tf.offset:]).strip(b"\0"):
                raise Refused("is torn: a header that is none")  # which `next` takes for the end

    def _member(self, m: tarfile.TarInfo, tar: memoryview, done: _Done) -> None:
        where = self.place(m)
        if m.isdir():
            self._dir(where.path)
            done.dirs.append((_plain(m), where))
        elif m.isreg() and not m.issparse():
            temp = self._temp(where)
            fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            try:
                if m.size and m.offset_data == len(tar):
                    done.split = (_plain(m), where, temp)
                    return
                if m.offset_data + m.size > len(tar):
                    raise Refused(f"is torn inside {m.name!r}")
                _write(fd, tar[m.offset_data:m.offset_data + m.size])
                self._attributes(m, temp, fd)
            finally:
                os.close(fd)
            self._put(temp, where)
            done.files.append(where)
        elif m.issym() or m.islnk():
            done.links.append((_plain(m), where))
        else:
            raise Refused(f"holds {m.name!r}, neither a file, a directory nor a link")

    def _contents(self, data: memoryview, job: _Job) -> None:
        assert job.temp is not None
        fd = os.open(job.temp, os.O_WRONLY | os.O_NOFOLLOW)
        try:
            os.lseek(fd, job.to, os.SEEK_SET)
            z, feeder = self._decompress(data, fd)  # straight into the file
            self._ended(z, feeder)
            if os.lseek(fd, 0, os.SEEK_CUR) != job.to + job.contents:
                raise Refused("is torn inside a file")
        finally:
            os.close(fd)

    # Both.

    def _dir(self, path: str) -> None:
        if path not in self.made:
            os.makedirs(path, exist_ok=True)
            self.made.add(path)

    def _temp(self, where: Place) -> str:
        """A new name for the file that becomes `where`, on its filesystem."""
        self.count += 1
        name = f"{os.getpid()}-{self.count}"
        if where.rel == where.out:  # the output is this file
            self._dir(os.path.dirname(where.path))
            return f"{os.path.dirname(where.path)}/{self.temp}-{name}"
        self._dir(f"{where.tree}/{where.out}/{self.temp}")
        return f"{where.tree}/{where.out}/{self.temp}/{name}"

    def _put(self, temp: str, where: Place) -> None:
        self._dir(os.path.dirname(where.path))
        try:
            os.rename(temp, where.path)
        except IsADirectoryError:
            raise Refused(f"cannot replace directory {where.rel!r} with a file") from None

    def _attributes(self, m: tarfile.TarInfo, target: str, fd: int | None = None) -> None:
        """Owner (as root), mode without what `tarfile.tar_filter` takes off, and times; a file is
        made writable for its owner."""
        if self.owner is not None:
            self.owner.chown(m, target, False)
        what: Any = target if fd is None else fd
        os.chmod(what, m.mode & 0o755 | (0 if m.isdir() else stat.S_IWUSR))
        os.utime(what, (m.mtime, m.mtime))

    def _finish(self, files: set[tuple[str, str]], dirs: list[tuple[tarfile.TarInfo, Place]],
                links: list[tuple[tarfile.TarInfo, Place]]) -> None:
        """What needs every file whole: hard links (as copies), then symbolic links, then the
        directories' modes and times, the deepest first."""
        def copy(link: tuple[tarfile.TarInfo, Place]) -> None:
            m, where = link
            source = self.linked(m.linkname)
            if source is None or source[0] != where.tree:
                raise Refused(f"links {m.name!r} across the job's repositories")
            if source not in files:
                raise Refused(f"links {m.name!r} to a file it does not hold")
            temp = self._temp(where)
            shutil.copyfile("/".join(source), temp, follow_symlinks=False)
            self._attributes(m, temp)
            self._put(temp, where)

        with ThreadPoolExecutor(workers(), thread_name_prefix="archive-link") as pool:
            list(pool.map(copy, [link for link in links if link[0].islnk()]))
        symbolic = [link for link in links if link[0].issym()]
        for _, where in symbolic:  # all first: none is then reached through a link made here
            self._dir(os.path.dirname(where.path))
        for m, where in symbolic:
            temp = self._temp(where)
            os.symlink(m.linkname, temp)
            if self.owner is not None:
                self.owner.chown(m, temp, False)
            self._put(temp, where)
        self._sweep()  # before the directories get their times
        for m, where in sorted(dirs, key=lambda d: d[1].path, reverse=True):
            self._attributes(m, where.path)


def _plain(m: tarfile.TarInfo) -> tarfile.TarInfo:
    """What the parent needs of `m`, without the tar it came from."""
    new = tarfile.TarInfo(m.name)
    for name in ("size", "mode", "mtime", "type", "linkname", "uid", "gid", "uname", "gname"):
        setattr(new, name, getattr(m, name))
    return new
