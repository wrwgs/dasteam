# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The queue's git repositories over HTTP (`dasteam daemon`, `/git/`; docs/deployment.md, "Git server
and checkouts").

The store server serves the bare repositories under each queue's `git_root` over git's smart HTTP
protocol, fetch and push, at `/git/<queue>/<project>.git/`, so a machine names them as
`[machine] remote = "http://<coordinator>:7742/git/<queue>"`. The protocol is git's own: each
request runs `git http-backend` as a CGI program, which runs `upload-pack` or `receive-pack`
(`--stateless-rpc`); nothing of the protocol is implemented here.

A request is served in this order: the bearer token of `/rpc` (401 without it), then its path
(`route`): only the three smart-protocol endpoints (`info/refs` by GET, `git-upload-pack` and
`git-receive-pack` by POST) of a repository directly under a queue's `git_root`, named by one path
component, that is a directory there once symbolic links are resolved; anything else is refused
(404) and no git process is started. `http-backend` gets the CGI variables it reads and nothing of
the request's headers else: not its `Authorization`.

Bodies are streamed both ways in `CHUNK` pieces: the request's (with a `Content-Length` or chunked,
as git sends one over `http.postBuffer`) from a thread into the program's input, its response
chunked to the client. A request holds one daemon thread (`ThreadingHTTPServer`: one per
connection) and one `http-backend` process, which runs one `upload-pack` or `receive-pack` (and
its `pack-objects` or `index-pack`) for the request's duration; `info/refs` runs the service to
advertise and ends. `http-backend` buffers a fetch's negotiation (at most its
`GIT_HTTP_MAX_REQUEST_BUFFER`, 10 MB by default) and streams a push's pack.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import threading
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

PREFIX = "/git/"
CHUNK = 1 << 16
# The repository name: one path component, ending in `.git`, never `.` or `..` or hidden.
_REPO = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*\.git")
# The smart-protocol endpoints, with the method each is asked by.
_ENDPOINTS = {"info/refs": "GET", "git-upload-pack": "POST", "git-receive-pack": "POST"}
_SERVICES = ("git-upload-pack", "git-receive-pack")
# The variables of the daemon's environment `http-backend` does not get: git's own (they would
# redirect it) and the store's token.
_DROPPED = ("DASTEAM_TOKEN",)


@dataclass(frozen=True)
class Route:
    """A request the git server serves: the queue's `git_root` (resolved) and the path below it."""

    root: str
    path_info: str


def route(method: str, path: str, query: str, git_roots: Mapping[str, str | None]) -> Route | str:
    """The repository endpoint `path` names under `PREFIX` (`/git/<queue>/<repo>.git/<endpoint>`),
    for `method` with `query`; or why it is refused. `git_roots`: each queue's `git_root`."""
    parts = path[len(PREFIX):].split("/", 2)
    if len(parts) != 3:
        return "not a repository endpoint"
    queue, repo, endpoint = parts
    root = git_roots.get(queue)
    if not root:
        return f"no queue {queue!r} with a git_root"
    if not _REPO.fullmatch(repo):
        return "not a repository name"
    if _ENDPOINTS.get(endpoint) != method:
        return f"not a smart-protocol endpoint: {method} {endpoint}"
    if endpoint == "info/refs" and query not in (f"service={s}" for s in _SERVICES):
        return "info/refs without a smart-protocol service"
    real_root = os.path.realpath(root)
    target = os.path.realpath(os.path.join(real_root, repo))
    if os.path.dirname(target) != real_root or not os.path.isdir(target):
        return f"no repository {repo} under the git_root of {queue}"
    return Route(root=real_root, path_info=f"/{repo}/{endpoint}")


def backend_env(r: Route, *, method: str, query: str, headers: Mapping[str, str],
                remote_addr: str, base: Mapping[str, str]) -> dict[str, str]:
    """The environment of `git http-backend` for request `r`: `base` without git's variables and the
    store's token, and the CGI variables it reads. `REMOTE_USER` names the request authorized (the
    token was checked), which enables `receive-pack`; every repository under the root is served
    (`GIT_HTTP_EXPORT_ALL`), `route` having checked the path."""
    env = {k: v for k, v in base.items() if not k.startswith("GIT_") and k not in _DROPPED}
    env.update({
        "GIT_PROJECT_ROOT": r.root, "PATH_INFO": r.path_info, "GIT_HTTP_EXPORT_ALL": "1",
        "REQUEST_METHOD": method, "QUERY_STRING": query, "REMOTE_USER": "dasteam", "REMOTE_ADDR": remote_addr,
        "GATEWAY_INTERFACE": "CGI/1.1", "SERVER_PROTOCOL": "HTTP/1.1",
    })
    for header, var in (("Content-Type", "CONTENT_TYPE"), ("Content-Length", "CONTENT_LENGTH"),
                        ("Content-Encoding", "HTTP_CONTENT_ENCODING"), ("Git-Protocol", "GIT_PROTOCOL")):
        value = headers.get(header)
        if value:
            env[var] = value
    return env


def request_body(rfile: BinaryIO, headers: Mapping[str, str]) -> Iterator[bytes]:
    """The request's body in pieces of at most `CHUNK` bytes, as it arrives: chunked
    (`Transfer-Encoding: chunked`, RFC 9112 7.1) or of its `Content-Length` (none: empty).
    `ValueError` when it ends early or is malformed."""
    if "chunked" in (headers.get("Transfer-Encoding") or "").lower():
        while True:
            line = rfile.readline(1024)
            if not line.endswith(b"\n"):
                raise ValueError("the chunked body ended early")
            size = int(line.split(b";", 1)[0].strip(), 16)
            if size == 0:
                while rfile.readline(1024) not in (b"\r\n", b"\n", b""):  # the trailer
                    pass
                return
            yield from _exactly(rfile, size)
            if rfile.readline(3) not in (b"\r\n", b"\n"):
                raise ValueError("a chunk does not end with CRLF")
    yield from _exactly(rfile, int(headers.get("Content-Length") or 0))


def _exactly(rfile: BinaryIO, n: int) -> Iterator[bytes]:
    while n > 0:
        piece = rfile.read(min(CHUNK, n))
        if not piece:
            raise ValueError(f"the body ended {n} bytes short")
        n -= len(piece)
        yield piece


def _feed(body: Iterator[bytes], sink: BinaryIO, failed: list[BaseException]) -> None:
    """Copy `body` into `sink` and close it (the program's input: its end is the body's)."""
    try:
        for piece in body:
            sink.write(piece)
    except (ValueError, OSError) as e:
        failed.append(e)
    finally:
        try:
            sink.close()
        except OSError:
            pass


def _cgi_headers(out: BinaryIO) -> tuple[int, str, list[tuple[str, str]]]:
    """The CGI response header of `http-backend` read from `out`: status, reason, headers."""
    status, reason, headers = 200, "OK", []
    while True:
        line = out.readline(8192)
        if not line:
            raise ValueError("git http-backend ended without a response")
        line = line.rstrip(b"\r\n")
        if not line:
            return status, reason, headers
        name, _, value = line.decode("latin-1").partition(":")
        if name.strip().lower() == "status":
            code, _, reason = value.strip().partition(" ")
            status = int(code)
        else:
            headers.append((name.strip(), value.strip()))


def serve(handler, method: str, r: Route, query: str) -> None:  # noqa: ANN001 (a BaseHTTPRequestHandler)
    """Serve request `r` on `handler` with `git http-backend`, the bodies streamed (module docstring).
    The response is chunked; a client gone or a body that ends early kills the program."""
    env = backend_env(r, method=method, query=query, headers=handler.headers,
                      remote_addr=str(handler.client_address[0] if handler.client_address else ""),
                      base=os.environ)
    git = shutil.which("git") or "git"
    try:
        proc = subprocess.Popen([git, "http-backend"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                env=env, close_fds=True)
    except OSError:
        body = b"could not start git http-backend\n"
        handler.close_connection = True  # the request's body is unread
        try:
            handler.send_response(502)
            handler.send_header("Connection", "close")
            handler.send_header("Content-Type", "text/plain")
            handler.send_header("Content-Length", str(len(body)))
            handler.end_headers()
            handler.wfile.write(body)
        except OSError:
            pass  # the client disconnected before reading the response
        return
    assert proc.stdin is not None and proc.stdout is not None
    failed: list[BaseException] = []
    feeder = threading.Thread(target=_feed, args=(request_body(handler.rfile, handler.headers), proc.stdin, failed),
                              name="git-request-body", daemon=True)
    feeder.start()
    try:
        try:
            status, reason, headers = _cgi_headers(proc.stdout)
        except ValueError:
            status, reason, headers = 502, "Bad Gateway", [("Content-Type", "text/plain")]
            handler.close_connection = True  # the request's body may be unread
        handler.send_response(status, reason)
        for name, value in headers:
            if name.lower() not in ("content-length", "transfer-encoding", "connection"):
                handler.send_header(name, value)
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        while True:
            piece = proc.stdout.read1(CHUNK)
            if not piece:
                break
            handler.wfile.write(b"%x\r\n%s\r\n" % (len(piece), piece))
        feeder.join()
        if failed:  # the request's body ended early: the response may be cut short too
            raise failed[0]
        handler.wfile.write(b"0\r\n\r\n")
        handler.wfile.flush()
    except (OSError, ValueError):
        handler.close_connection = True
        proc.kill()
    finally:
        proc.stdout.close()
        proc.wait()
        feeder.join(timeout=5.0)
        if feeder.is_alive():  # the client stopped sending: the connection goes with it
            handler.close_connection = True
