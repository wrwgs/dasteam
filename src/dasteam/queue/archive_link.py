# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""How the bytes of an archive get from the server that packed it to the one that fetches it
(docs/scheduling.md, "Archive transfer").

The fetching server runs `archive serve` on the packing server over ssh. It answers with the
archive's record as one line and then with each range `<offset> <bytes>` it is asked for, one per
line, on its standard output, until its standard input ends. Several ranges come side by side over
several links:
- **TCP**, when the packing server's machine names an address for it (`[machine] archive_tcp`, on a
  link the operator trusts: nothing is encrypted). `serve` listens on that address for the time of
  this one fetch, serves this one archive, and puts its port and a token made for the fetch into
  the record's line, which came over ssh. Each side proves that it knows the token before a byte
  of the archive is asked for or sent (`_prove`), and never sends it;
- otherwise more ssh connections, for an archive large enough to be worth them.
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import json
import os
import secrets
import select
import socket
import subprocess
import threading
from pathlib import Path
from typing import Any, BinaryIO, Callable

from ..util import tcp_address

# In an archive directory: where `serve` listens (`publish`), written by the directory's worker.
LISTEN = ".listen"
# ssh connections of one fetch without TCP, and the archive from which more than one is worth it.
SSH_LINKS = 6
SSH_LINKS_BYTES = 128 << 20
CONNECT_S = 5.0
# A link that gives nothing for this long is dead.
STALL_S = 60.0
_LINE = 1 << 16


def publish(archive_dir: Path, address: str | None, bind: str | None) -> None:
    """Record for `serve` where this server's archives are served by TCP: `address`, where others
    reach it, and `bind`, the address to listen on when that is another one (a container behind
    published ports). None: ssh alone."""
    path = archive_dir / LISTEN
    if address is None:
        with contextlib.suppress(OSError):
            path.unlink()
        return
    archive_dir.mkdir(parents=True, exist_ok=True)
    tmp = archive_dir / f".tmp-listen-{os.getpid()}"
    tmp.write_text(json.dumps({"address": address, "bind": bind}), encoding="utf-8")
    os.replace(tmp, path)


def _listener(archive_dir: Path) -> tuple[socket.socket, str] | None:
    """A socket on the first free port of `publish`'s address, and that address; None for ssh alone."""
    try:
        said = json.loads((archive_dir / LISTEN).read_text(encoding="utf-8"))
        host, lo, hi = tcp_address(said["address"])
        bind = said.get("bind") or host
    except (OSError, ValueError, KeyError, TypeError):
        return None
    for port in range(lo, hi + 1):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((bind, port))
            s.listen(16)
            return s, host
        except OSError:
            s.close()
    return None


def _proof(token: str, side: str, mine: str, theirs: str) -> str:
    return hmac.new(token.encode(), f"{side} {mine} {theirs}".encode(), hashlib.sha256).hexdigest()


def _recv_line(s: socket.socket) -> str:
    got = bytearray()
    while len(got) < 256:
        b = s.recv(1)
        if not b or b == b"\n":
            break
        got += b
    return got.decode("ascii", "replace")


def _prove(s: socket.socket, token: str, serving: bool) -> bool:
    """Whether the other side knows `token`, shown to it as well: each answers the other's nonce."""
    me, other = ("serve", "fetch") if serving else ("fetch", "serve")
    mine = secrets.token_hex(16)
    s.sendall(mine.encode() + b"\n")
    theirs = _recv_line(s)
    if serving:  # the fetching side first: a stranger learns nothing here
        if not hmac.compare_digest(_recv_line(s).encode(), _proof(token, other, theirs, mine).encode()):
            return False
        s.sendall(_proof(token, me, mine, theirs).encode() + b"\n")
        return True
    s.sendall(_proof(token, me, mine, theirs).encode() + b"\n")
    return hmac.compare_digest(_recv_line(s).encode(), _proof(token, other, theirs, mine).encode())


def _range(line: bytes | str, size: int) -> tuple[int, int] | None:
    """The range a line asks for, when it lies in an archive of `size` bytes."""
    try:
        at, n = (int(x) for x in line.split())
    except ValueError:
        return None
    return (at, n) if at >= 0 and n > 0 and at + n <= size else None


def serve(archive: Path, meta: dict[str, Any], asked: BinaryIO, out: BinaryIO) -> None:
    """Serve the archive file `archive` (record `meta`) as the module docstring says."""
    with open(archive, "rb") as src:  # held open: an eviction does not take it from this fetch
        size = os.fstat(src.fileno()).st_size
        listening = _listener(archive.parent)
        token = secrets.token_hex(32)

        def one(conn: socket.socket) -> None:
            with conn, contextlib.suppress(OSError), open(archive, "rb") as mine:  # its own offset
                if not os.path.samestat(os.fstat(mine.fileno()), os.fstat(src.fileno())):
                    return  # packed again since
                conn.settimeout(STALL_S)
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if _prove(conn, token, serving=True):
                    while (want := _range(_recv_line(conn), size)) is not None:
                        conn.sendfile(mine, *want)

        def accept(sock: socket.socket) -> None:
            with contextlib.suppress(OSError):
                while True:
                    conn, _ = sock.accept()
                    threading.Thread(target=one, args=(conn,), daemon=True).start()

        if listening is not None:
            sock, host = listening
            meta = {**meta, "tcp": {"host": host, "port": sock.getsockname()[1], "token": token}}
            threading.Thread(target=accept, args=(sock,), daemon=True).start()
        try:
            out.write(json.dumps(meta).encode() + b"\n")
            out.flush()
            while (want := _range(asked.readline(_LINE), size)) is not None:
                at, n = want
                src.seek(at)
                while n:
                    data = src.read(min(n, 1 << 20))
                    if not data:
                        return
                    out.write(data)
                    n -= len(data)
                out.flush()
        finally:
            if listening is not None:
                listening[0].close()


def read_line(fd: int) -> bytes:
    """One line of `fd`, read a byte at a time so that nothing after it is taken from the stream."""
    got = bytearray()
    while len(got) < _LINE:
        b = os.read(fd, 1)
        if not b or b == b"\n":
            break
        got += b
    return bytes(got)


class SshLink:
    """One `serve` and the pipes to it; `open` reads its answer."""

    def __init__(self, cmd: list[str]) -> None:
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        assert self.proc.stdin is not None and self.proc.stdout is not None
        self.stdin, self.fd = self.proc.stdin, self.proc.stdout.fileno()
        self.answered = False
        self.meta: dict[str, Any] = {}
        self.tcp: Any = None

    def open(self) -> None:
        line = read_line(self.fd)
        self.answered = bool(line)
        try:
            meta = json.loads(line or b"null")
        except ValueError:
            meta = None
        self.meta = meta if isinstance(meta, dict) else {}
        self.tcp = self.meta.pop("tcp", None)

    def ask(self, at: int, n: int) -> None:
        self.stdin.write(f"{at} {n}\n".encode())

    def into(self, view: memoryview) -> int:
        if not select.select([self.fd], [], [], STALL_S)[0]:
            raise OSError("its server stalled")
        return os.readv(self.fd, [view])

    def end(self) -> None:
        """No more ranges: `serve` ends."""
        with contextlib.suppress(OSError):
            self.stdin.close()

    def close(self) -> None:
        self.end()
        assert self.proc.stdout is not None
        try:
            self.proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        self.proc.stdout.close()
        self.proc.wait()


class TcpLink:
    def __init__(self, tcp: dict[str, Any]) -> None:
        self.sock = socket.create_connection((str(tcp["host"]), int(tcp["port"])), timeout=CONNECT_S)
        try:
            if not _prove(self.sock, str(tcp["token"]), serving=False):
                raise OSError("the server at the archive's TCP address is another one")
            self.sock.settimeout(STALL_S)
        except BaseException:
            self.sock.close()
            raise

    def ask(self, at: int, n: int) -> None:
        self.sock.sendall(f"{at} {n}\n".encode())

    def into(self, view: memoryview) -> int:
        return self.sock.recv_into(view)

    def close(self) -> None:
        self.sock.close()


def workers_links(first: SshLink, cmd: list[str], size: int, most: int) -> tuple[str, list[Callable[[], Any]]]:
    """How each worker of a fetch opens its own link, and what kind they are: `most` over TCP when
    `first`'s record offers it and it can be reached; else `first` for one worker and more like it
    for the others. An opener raises `OSError` when its link cannot be had: the others do the work."""
    if isinstance(first.tcp, dict):
        tcp = first.tcp
        try:
            made = TcpLink(tcp)
            return "tcp", [lambda: made, *[lambda: TcpLink(tcp)] * (most - 1)]
        except (OSError, KeyError, ValueError):
            pass

    def more() -> SshLink:
        link = SshLink(cmd)
        link.open()
        if link.meta != first.meta:
            link.close()
            raise OSError("refused, or packed again since")
        return link

    return "ssh", [lambda: first, *[more] * (min(most, SSH_LINKS) - 1 if size >= SSH_LINKS_BYTES else 0)]
