# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The subset of WebSocket (RFC 6455) the terminal bridge and the dashboard need, on the standard
library: the opening handshake on both sides, whole messages in and out (binary for terminal
bytes, text for JSON control messages), ping and close, and the liveness of a link (`keepalive`).
No extensions, no subprotocols."""

from __future__ import annotations

import base64
import hashlib
import os
import socket
import struct
import threading
import time
import urllib.parse
from typing import Any, BinaryIO

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA
MAX_MESSAGE = 1 << 20  # a terminal message is small; anything larger is refused
# A link pings its peer this often; one that heard nothing (a pong, a message) for SILENT_S is dead,
# half-open after a sleep or a network change, and is ended. The dashboard also sends the page
# HEARTBEAT this often, since a page cannot see pings: the page ends a link it does not hear from.
PING_S = 10.0
SILENT_S = 30.0
HEARTBEAT = '{"alive":true}'


class WebSocketError(Exception):
    """A handshake that failed (with the HTTP status and body it got), or a protocol violation."""

    def __init__(self, text: str, status: int | None = None) -> None:
        super().__init__(text)
        self.status = status


def accept_key(key: str) -> str:
    return base64.b64encode(hashlib.sha1((key + GUID).encode("ascii")).digest()).decode("ascii")


def is_upgrade(headers: Any) -> bool:
    """Whether a request's headers ask for a WebSocket."""
    return ("websocket" in (headers.get("Upgrade") or "").lower()
            and "upgrade" in (headers.get("Connection") or "").lower())


def _read_exact(rfile: BinaryIO, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = rfile.read(n - len(data))
        if not chunk:
            raise EOFError("connection closed")
        data += chunk
    return data


class WebSocket:
    """One end of a connection. `client`: this end masks what it sends (RFC 6455 5.3). Sending is
    safe from several threads; one thread receives."""

    def __init__(self, rfile: BinaryIO, wfile: Any, *, client: bool, sock: socket.socket | None = None) -> None:
        self.rfile = rfile
        self.wfile = wfile
        self.client = client
        self.sock = sock
        self.closed = False
        self.heard = time.monotonic()  # when the last frame came in
        self.ended = threading.Event()  # set once the connection is closed or shut down
        self._lock = threading.Lock()

    def send(self, opcode: int, payload: bytes = b"") -> None:
        head = bytes([0x80 | opcode])
        mask_bit = 0x80 if self.client else 0
        n = len(payload)
        if n < 126:
            head += bytes([mask_bit | n])
        elif n < 1 << 16:
            head += bytes([mask_bit | 126]) + struct.pack(">H", n)
        else:
            head += bytes([mask_bit | 127]) + struct.pack(">Q", n)
        if self.client:
            mask = os.urandom(4)
            head += mask
            payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        with self._lock:
            if self.closed and opcode != OP_CLOSE:
                raise BrokenPipeError("websocket closed")
            self.wfile.write(head + payload)
            flush = getattr(self.wfile, "flush", None)
            if flush is not None:
                flush()

    def send_binary(self, data: bytes) -> None:
        self.send(OP_BINARY, data)

    def send_text(self, text: str) -> None:
        self.send(OP_TEXT, text.encode("utf-8"))

    def _frame(self) -> tuple[bool, int, bytes]:
        b0, b1 = _read_exact(self.rfile, 2)
        fin, opcode, masked, n = bool(b0 & 0x80), b0 & 0x0F, bool(b1 & 0x80), b1 & 0x7F
        if b0 & 0x70:
            raise WebSocketError("extension bits set")
        if n == 126:
            n = struct.unpack(">H", _read_exact(self.rfile, 2))[0]
        elif n == 127:
            n = struct.unpack(">Q", _read_exact(self.rfile, 8))[0]
        if n > MAX_MESSAGE:
            raise WebSocketError(f"frame of {n} bytes")
        if masked != (not self.client):
            raise WebSocketError("a client masks its frames and a server does not")
        mask = _read_exact(self.rfile, 4) if masked else b""
        payload = _read_exact(self.rfile, n)
        if masked:
            payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        return fin, opcode, payload

    def recv(self) -> tuple[int, bytes] | None:
        """The next message, `(OP_TEXT or OP_BINARY, payload)`; None once the connection closed
        (a close frame, which is answered, or the end of the stream)."""
        parts: list[bytes] = []
        first = None
        try:
            while True:
                fin, opcode, payload = self._frame()
                self.heard = time.monotonic()
                if opcode == OP_PING:
                    self.send(OP_PONG, payload)
                    continue
                if opcode == OP_PONG:
                    continue
                if opcode == OP_CLOSE:
                    self.close(payload[:2] if len(payload) >= 2 else b"")
                    return None
                if opcode in (OP_TEXT, OP_BINARY):
                    if first is not None:
                        raise WebSocketError("a new message inside a fragmented one")
                    first = opcode
                elif opcode != OP_CONT or first is None:
                    raise WebSocketError(f"unexpected opcode {opcode}")
                parts.append(payload)
                if sum(map(len, parts)) > MAX_MESSAGE:
                    raise WebSocketError("message too large")
                if fin:
                    return first, b"".join(parts)
        except (EOFError, OSError, ValueError):
            self.closed = True
            self.ended.set()
            return None

    def close(self, code: bytes = b"") -> None:
        """Send a close frame (once) and end the stream."""
        with self._lock:
            if self.closed:
                return
            self.closed = True
            self.ended.set()
        try:
            self.send(OP_CLOSE, code or struct.pack(">H", 1000))
        except OSError:
            pass
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def release(self) -> None:
        """Free the stream of a client end (`connect` opened it); a server's belongs to its server."""
        if self.client and self.sock is not None:
            try:
                self.rfile.close()
            finally:
                self.sock.close()

    def shutdown(self) -> None:
        """End the stream without a close frame, waking the thread in `recv` (and one blocked in a send)."""
        self.closed = True
        self.ended.set()
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def server_accept(handler: Any) -> WebSocket:
    """Complete the opening handshake of a `BaseHTTPRequestHandler` request (checked with
    `is_upgrade`) and return the connection's server end."""
    key = (handler.headers.get("Sec-WebSocket-Key") or "").strip()
    if not key or (handler.headers.get("Sec-WebSocket-Version") or "").strip() != "13":
        raise WebSocketError("not a WebSocket version 13 handshake", 400)
    handler.send_response(101, "Switching Protocols")
    handler.send_header("Upgrade", "websocket")
    handler.send_header("Connection", "Upgrade")
    handler.send_header("Sec-WebSocket-Accept", accept_key(key))
    handler.end_headers()
    handler.wfile.flush()
    handler.close_connection = True
    return WebSocket(handler.rfile, handler.wfile, client=False, sock=handler.connection)


def connect(url: str, path: str, *, headers: dict[str, str] | None = None, timeout: float = 10.0) -> WebSocket:
    """Open a WebSocket to `path` on the HTTP server at `url` (`http://host:port`) and return the
    client end; a refused handshake raises `WebSocketError` with the server's status and text."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "http" or not parsed.hostname:
        raise WebSocketError(f"not an http:// address: {url!r}")
    sock = socket.create_connection((parsed.hostname, parsed.port or 80), timeout=timeout)
    try:
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        host = parsed.netloc
        lines = [f"GET {path} HTTP/1.1", f"Host: {host}", "Upgrade: websocket", "Connection: Upgrade",
                 f"Sec-WebSocket-Key: {key}", "Sec-WebSocket-Version: 13",
                 *(f"{k}: {v}" for k, v in (headers or {}).items())]
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1"))
        rfile = sock.makefile("rb")
        status_line = rfile.readline(65536).decode("latin-1").strip()
        parts = status_line.split(" ", 2)
        status = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
        got: dict[str, str] = {}
        while True:
            line = rfile.readline(65536).decode("latin-1")
            if line in ("\r\n", "\n", ""):
                break
            k, _, v = line.partition(":")
            got[k.strip().lower()] = v.strip()
        if status != 101:
            n = int(got.get("content-length") or 0)
            body = rfile.read(min(n, 65536)).decode("utf-8", "replace") if n else ""
            rfile.close()
            raise WebSocketError(body.strip() or status_line, status)
        if got.get("sec-websocket-accept") != accept_key(key):
            rfile.close()
            raise WebSocketError("bad Sec-WebSocket-Accept")
        sock.settimeout(None)
        return WebSocket(rfile, _SocketWriter(sock), client=True, sock=sock)
    except BaseException:
        sock.close()
        raise


class _SocketWriter:
    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock

    def write(self, data: bytes) -> None:
        self.sock.sendall(data)


def keepalive(ws: WebSocket, *, interval: float = PING_S, silent: float = SILENT_S, beat: str | None = None) -> None:
    """Keep `ws` known alive while it is open: a ping every `interval`, with `beat` (a text message)
    for a page, which answers pings without seeing them; when nothing came in for `silent`, end it,
    which wakes its reader and a sender blocked on it. The watch never sends, so a send blocked on a
    dead link cannot hold it up."""
    def ping() -> None:
        try:
            while not ws.ended.wait(interval):
                ws.send(OP_PING)
                if beat is not None:
                    ws.send_text(beat)
        except OSError:
            ws.shutdown()

    def watch() -> None:
        while not ws.ended.wait(min(interval, silent) / 2):
            if time.monotonic() - ws.heard > silent:
                ws.shutdown()

    for f in (ping, watch):
        threading.Thread(target=f, name="ws-keepalive", daemon=True).start()


def relay(a: WebSocket, b: WebSocket, *, beat: str | None = None, interval: float = PING_S,
          silent: float = SILENT_S) -> None:
    """Pass messages both ways between `a` and `b` until either closes or falls silent (`keepalive`,
    `beat` to `a`); then close both."""
    keepalive(a, interval=interval, silent=silent, beat=beat)
    keepalive(b, interval=interval, silent=silent)
    def pump(src: WebSocket, dst: WebSocket) -> None:
        try:
            while (m := src.recv()) is not None:
                dst.send(*m)
        except OSError:
            pass
        finally:
            dst.close()
            src.shutdown()

    t = threading.Thread(target=pump, args=(b, a), daemon=True)
    t.start()
    pump(a, b)
    t.join(10.0)
