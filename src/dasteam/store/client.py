# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""RemoteStore (HTTP/UDS JSON-RPC + SSE client) and unified open_store() factory."""

from __future__ import annotations

import http.client
import json
import socket
import threading
import urllib.parse
from typing import Any, Callable, Iterator

from ..config import DasteamConfig
from ..util import Conflict, NotFound, StoreBusy, StoreUnavailable, UnknownMethod, UsageError
from .db import LocalStore


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 30.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


class RemoteStore:
    """Drop-in client proxy to `dasteam daemon` over HTTP TCP or Unix domain socket."""

    def __init__(self, config: DasteamConfig, url: str) -> None:
        self.config = config
        self.url = url.rstrip("/")
        self._lock = threading.Lock()
        self._closed = False
        self._stream_socks: set[socket.socket] = set()

    def close(self) -> None:
        """Stop any active `stream_events` streams on this client."""
        with self._lock:
            self._closed = True
            for sock in list(self._stream_socks):
                try:
                    # Call the C socket shutdown directly so SSLSocket._sslobj is not mutated cross-thread.
                    socket.socket.shutdown(sock, socket.SHUT_RDWR)
                except OSError:
                    pass

    def _make_conn(self, timeout: float = 30.0) -> tuple[http.client.HTTPConnection, str]:
        if self.url.startswith("unix://"):
            sock_path = self.url[len("unix://") :]
            return _UnixHTTPConnection(sock_path, timeout=timeout), ""
        parsed = urllib.parse.urlparse(self.url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "https" else 7742)
        base = parsed.path.rstrip("/")
        if parsed.scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=timeout), base
        return http.client.HTTPConnection(host, port, timeout=timeout), base

    def _auth_headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        hdrs = dict(extra or {})
        tok = self.config.daemon_token
        if tok:
            hdrs["Authorization"] = f"Bearer {tok}"
        return hdrs

    def health(self, *, timeout: float = 5.0) -> dict[str, Any]:
        """Probe `GET /health` on the store server; raises StoreUnavailable/RuntimeError if unreachable."""
        conn, base = self._make_conn(timeout=timeout)
        resp: http.client.HTTPResponse | None = None
        try:
            conn.request("GET", f"{base}/health", headers=self._auth_headers())
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            if resp.status in (502, 503, 504):
                raise StoreUnavailable(f"store server returned HTTP {resp.status}")
            if resp.status != 200:
                raise RuntimeError(f"store server returned HTTP {resp.status}")
            data = json.loads(raw) if raw else {}
            if not isinstance(data, dict) or not data.get("ok"):
                raise RuntimeError("store server health check did not report ok")
            return data
        except (http.client.HTTPException, json.JSONDecodeError, OSError) as e:
            raise StoreUnavailable(f"store server transport error: {e}") from e
        finally:
            if resp is not None:
                resp.close()
            conn.close()

    def _call(self, method: str, **params: Any) -> Any:
        conn, base = self._make_conn(timeout=30.0)
        payload = json.dumps({"method": method, "params": params}).encode("utf-8")
        resp: http.client.HTTPResponse | None = None
        try:
            conn.request(
                "POST",
                f"{base}/rpc",
                body=payload,
                headers=self._auth_headers({"Content-Type": "application/json"}),
            )
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                data = json.loads(raw) if raw else {}
            except json.JSONDecodeError as e:
                if resp.status in (502, 503, 504):
                    raise StoreUnavailable(f"daemon RPC unavailable (HTTP {resp.status})") from e
                if resp.status >= 400:
                    raise RuntimeError(f"daemon RPC error {resp.status}: {raw[:200]!r}") from e
                raise StoreUnavailable(f"daemon RPC transport error: {e}") from e
            if not isinstance(data, dict):
                if resp.status in (502, 503, 504):
                    raise StoreUnavailable(f"daemon RPC unavailable (HTTP {resp.status})")
                if resp.status >= 400:
                    raise RuntimeError(f"daemon RPC error {resp.status}")
                raise StoreUnavailable(f"daemon RPC transport error: unexpected JSON {type(data).__name__}")
            # Daemons answer an unknown method with 400 "method not allowed: <method>" (since
            # 2026-12-14 also with error_type "usage"; before, without, which read as a RuntimeError).
            if resp.status == 400 and str(data.get("error", "")).startswith("method not allowed:"):
                raise UnknownMethod(data["error"])
            if resp.status == 400 and data.get("error_type") == "usage":
                raise UsageError(data.get("error", "invalid usage"))
            if resp.status == 404 and data.get("error_type") == "not_found":
                raise NotFound(data.get("error", "not found"))
            if resp.status == 409 and data.get("error_type") == "conflict":
                raise Conflict(data.get("error", "conflict"))
            if resp.status == 503 and data.get("error_type") == "busy":
                raise StoreBusy(data.get("error", "store busy"))
            if resp.status in (502, 503, 504):
                raise StoreUnavailable(data.get("error", f"daemon RPC unavailable (HTTP {resp.status})"))
            if resp.status >= 400:
                raise RuntimeError(data.get("error", f"daemon RPC error {resp.status}"))
            return data.get("result")
        except (http.client.HTTPException, OSError) as e:
            raise StoreUnavailable(f"daemon RPC transport error: {e}") from e
        finally:
            if resp is not None:
                resp.close()
            conn.close()

    def _blob(self, method: str, query: dict[str, Any], body: bytes | None = None,
              headers: dict[str, str] | None = None) -> tuple[int, bytes, Any]:
        """One `/blob` request (the daemon's attempt files): status, body and response headers."""
        conn, base = self._make_conn(timeout=120.0)
        resp: http.client.HTTPResponse | None = None
        try:
            conn.request(method, f"{base}/blob?{urllib.parse.urlencode(query)}", body=body,
                         headers=self._auth_headers(headers))
            resp = conn.getresponse()
            return resp.status, resp.read(), resp.headers
        except (http.client.HTTPException, OSError) as e:
            raise StoreUnavailable(f"daemon blob transport error: {e}") from e
        finally:
            if resp is not None:
                resp.close()
            conn.close()

    def put_attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str, data: bytes, *,
                         note: str | None = None) -> dict[str, Any]:
        """`LocalStore.put_attempt_file` on the daemon's store: the bytes as the body of `PUT /blob`."""
        status, raw, _ = self._blob(
            "PUT", {"job": job_id, "shard": shard_id, "attempt": int(attempt), "name": name},
            body=data, headers={"Content-Type": "application/octet-stream",
                                **({"X-Dasteam-Note": urllib.parse.quote(note)} if note else {})})
        out = json.loads(raw.decode("utf-8", errors="replace") or "{}")
        if status == 413:  # over the daemon's file cap: not kept
            return {"stored": False, "note": out.get("error", f"{name}: over the coordinator's file cap")}
        if status == 404:
            raise NotFound(out.get("error", "not found"))
        if status == 400:
            raise UsageError(out.get("error", "invalid usage"))
        if status == 503:
            raise StoreBusy(out.get("error", "store busy"))
        if status >= 400:
            raise RuntimeError(out.get("error", f"daemon blob error {status}"))
        return out.get("result")

    def get_attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str) -> dict[str, Any] | None:
        """`LocalStore.get_attempt_file` on the daemon's store (`GET /blob`)."""
        status, raw, hdrs = self._blob("GET", {"job": job_id, "shard": shard_id, "attempt": int(attempt), "name": name})
        if status == 404:
            return None
        if status >= 400:
            raise RuntimeError(f"daemon blob error {status}: {raw[:200]!r}")
        note = hdrs.get("X-Dasteam-Note")
        return {"data": raw, "size": len(raw), "note": urllib.parse.unquote(note) if note else None}

    def stream_events(self, *, timeout: float = 25.0,
                      on_connect: Callable[[], None] | None = None) -> Iterator[dict[str, Any]]:
        """Yield SSE event dicts until timeout, disconnect, or `close()`; `on_connect` fires once subscribed."""
        with self._lock:
            if self._closed:
                return
        conn, base = self._make_conn(timeout=timeout)
        resp: http.client.HTTPResponse | None = None
        registered_sock: socket.socket | None = None
        try:
            conn.connect()
            sock = conn.sock
            with self._lock:
                if self._closed:
                    return
                if sock is not None:
                    self._stream_socks.add(sock)
                    registered_sock = sock
            conn.request("GET", f"{base}/events", headers=self._auth_headers({"Accept": "text/event-stream"}))
            resp = conn.getresponse()
            if resp.status != 200:
                return
            if on_connect is not None:
                with self._lock:
                    if self._closed:
                        return
                on_connect()
            while True:
                with self._lock:
                    if self._closed:
                        return
                line = resp.fp.readline()
                if not line:
                    break
                with self._lock:
                    if self._closed:
                        return
                text = line.decode("utf-8", errors="replace").strip()
                if text.startswith("data:"):
                    try:
                        yield json.loads(text[5:].strip())
                    except json.JSONDecodeError:
                        continue
        except (TimeoutError, socket.timeout, OSError, http.client.HTTPException):
            return
        finally:
            if registered_sock is not None:
                with self._lock:
                    self._stream_socks.discard(registered_sock)
            if resp is not None:
                resp.close()
            conn.close()

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)

        def _rpc(**kwargs: Any) -> Any:
            return self._call(name, **kwargs)

        return _rpc


def open_store(config: DasteamConfig) -> LocalStore | RemoteStore:
    if config.url:
        return RemoteStore(config, config.url)
    return LocalStore(config)
