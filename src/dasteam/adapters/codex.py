# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Codex CLI adapter: RFC 6455 WebSocket-over-Unix-domain-socket root wake client.

Ported and hardened from `dev-config/skills/team/scripts/wake-codex-thread.py`.
Eliminates the 60-turns/hr Sol LLM listener subagent completely.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import stat
import struct
import subprocess
import threading
import time
from pathlib import Path
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from .. import __version__
from ..util import ServiceUnavailable
from .limits import LIMITS_TIMEOUT_S, at, cli_env, dicts, kept, kill_group, limit, window_name

MAX_WAKE_PROMPT_BYTES = 1000
WS_MAGIC = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def default_codex_socket(env: Mapping[str, str] | None = None) -> Path:
    """The control socket of the shared server of the `$CODEX_HOME` of `env` (None: this process's)."""
    codex_home = Path((os.environ if env is None else env).get("CODEX_HOME", str(Path.home() / ".codex"))).expanduser()
    return codex_home / "app-server-control" / "app-server-control.sock"


def _ws_send_text(sock: socket.socket, text: str) -> None:
    payload = text.encode("utf-8")
    mask = os.urandom(4)
    header = bytearray([0x81])  # FIN + text frame
    n = len(payload)
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header.extend(struct.pack("!H", n))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack("!Q", n))
    header.extend(mask)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(bytes(header) + masked)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("codex control socket closed")
        buf.extend(chunk)
    return bytes(buf)


def _ws_recv_text(sock: socket.socket) -> str:
    while True:
        b1, b2 = _recv_exact(sock, 2)
        opcode = b1 & 0x0F
        masked = bool(b2 & 0x80)
        length = b2 & 0x7F
        if length == 126:
            length = struct.unpack("!H", _recv_exact(sock, 2))[0]
        elif length == 127:
            length = struct.unpack("!Q", _recv_exact(sock, 8))[0]
        mask = _recv_exact(sock, 4) if masked else b""
        data = _recv_exact(sock, length)
        if masked:
            data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        if opcode == 0x8:  # close
            raise EOFError("codex websocket closed")
        if opcode == 0x9:  # ping -> pong
            sock.sendall(bytes([0x8A, 0x80]) + os.urandom(4))
            continue
        if opcode == 0x1:  # text
            return data.decode("utf-8", errors="replace")


def _ws_handshake(sock: socket.socket) -> None:
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        "GET / HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n"
    )
    sock.sendall(req.encode("ascii"))
    resp = b""
    while b"\r\n\r\n" not in resp:
        chunk = sock.recv(4096)
        if not chunk:
            raise EOFError("codex handshake closed")
        resp += chunk
    header_text = resp.split(b"\r\n\r\n", 1)[0].decode("ascii", errors="replace")
    if " 101 " not in header_text.splitlines()[0]:
        raise RuntimeError(f"codex websocket upgrade failed: {header_text.splitlines()[0]}")
    expected = base64.b64encode(hashlib.sha1((key + WS_MAGIC).encode("ascii")).digest()).decode("ascii")
    if expected not in header_text:
        raise RuntimeError("codex websocket accept key mismatch")


def _rpc_call(sock: socket.socket, req_id: int, method: str, params: dict[str, Any]) -> dict[str, Any]:
    _ws_send_text(sock, json.dumps({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}))
    while True:
        msg = json.loads(_ws_recv_text(sock))
        if msg.get("id") == req_id:
            if "error" in msg:
                raise RuntimeError(f"codex RPC {method} error: {msg['error']}")
            return msg.get("result") or {}


def wake_codex_thread(
    *,
    thread_id: str,
    prompt: str,
    socket_path: Path | None = None,
    check_only: bool = False,
    timeout_s: float = 10.0,
    only_idle: bool = False,
    before_start: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Verify thread ownership and inject a compact agent-notification wake turn via Codex UDS."""
    sp = (socket_path or default_codex_socket()).expanduser()
    st = os.stat(sp)
    if not stat.S_ISSOCK(st.st_mode):
        raise RuntimeError(f"not a Unix socket: {sp}")
    if st.st_uid != os.getuid():
        raise PermissionError(f"socket owner mismatch on {sp}")

    prompt_clean = prompt.strip()
    if not check_only:
        if not prompt_clean:
            raise ValueError("wake prompt must be non-empty")
        if "agent notification" not in prompt_clean.lower():
            prompt_clean = f"Agent notification: {prompt_clean}"
        if len(prompt_clean.encode("utf-8")) > MAX_WAKE_PROMPT_BYTES:
            prompt_clean = prompt_clean.encode("utf-8")[: MAX_WAKE_PROMPT_BYTES - 3].decode("utf-8", errors="ignore") + "..."

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout_s)
    try:
        sock.connect(str(sp))
        _ws_handshake(sock)
        _rpc_call(sock, 1, "initialize", {"clientInfo": {"name": "dasteam-watch", "version": __version__}})
        _ws_send_text(sock, json.dumps({"jsonrpc": "2.0", "method": "initialized", "params": {}}))
        tinfo = _rpc_call(sock, 2, "thread/read", {"threadId": thread_id})
        returned_id = (tinfo.get("thread") or {}).get("id") or tinfo.get("id")
        if returned_id != thread_id:
            raise RuntimeError(f"codex thread/read mismatch: expected {thread_id}, got {returned_id}")
        thread_status = (tinfo.get("thread") or {}).get("status")
        status = thread_status.get("type") if isinstance(thread_status, dict) else None
        if check_only:
            return {"ok": True, "thread_id": thread_id, "checked": True, "status": status}
        if only_idle and status != "idle":
            return {"ok": False, "thread_id": thread_id, "status": status}
        if before_start and not before_start():
            return {"ok": False, "thread_id": thread_id, "status": status}
        res = _rpc_call(
            sock,
            3,
            "turn/start",
            {"threadId": thread_id, "input": [{"type": "text", "text": prompt_clean}]},
        )
        return {"ok": True, "thread_id": thread_id, "result": res}
    finally:
        sock.close()


def thread_status(thread_id: str, *, socket_path: Path | None = None, timeout_s: float = 10.0) -> str | None:
    """The status type of `thread_id` in the host's shared Codex server (`idle`, `active`, ...), read
    through its control socket; None when the server reports none. Raises `OSError`, `EOFError`,
    `RuntimeError` or `TimeoutError` when the socket cannot be reached or the server refuses."""
    res = wake_codex_thread(thread_id=thread_id, prompt="", socket_path=socket_path, check_only=True,
                            timeout_s=timeout_s)
    return res.get("status")


def thread_loaded(thread_id: str, socket_path: Path, *, timeout_s: float = 10.0) -> bool:
    """Whether the shared server at `socket_path` has `thread_id` open, and so alone writes it. False
    when no server answers there."""
    try:
        with _shared_server("dasteam-accounts", socket_path, timeout_s) as call:
            cursor: str | None = None
            for page in range(THREAD_LIST_MAX_PAGES):
                res = call(2 + page, "thread/loaded/list", {"cursor": cursor} if cursor else {})
                if thread_id in (res.get("data") or []):
                    return True
                cursor = res.get("nextCursor")
                if not isinstance(cursor, str) or not cursor:
                    break
    except (OSError, EOFError, RuntimeError, ValueError):
        pass
    return False


THREAD_LIST_MAX_PAGES = 50
# What one `model/list` answer may hold: pages asked for, and model names kept.
MODEL_LIST_MAX_PAGES = 10
MODEL_LIST_MAX = 200


@contextmanager
def _shared_server(client: str, socket_path: Path | None,
                   timeout_s: float) -> Iterator[Callable[[int, str, dict[str, Any]], dict[str, Any]]]:
    """An initialized connection to the host's shared Codex server, as a function that sends one
    request (id from 2, method, parameters) and returns its result; `timeout_s` bounds the whole exchange."""
    sp = (socket_path or default_codex_socket()).expanduser()
    st = os.stat(sp)
    if not stat.S_ISSOCK(st.st_mode):
        raise RuntimeError(f"not a Unix socket: {sp}")
    if st.st_uid != os.getuid():
        raise PermissionError(f"socket owner mismatch on {sp}")
    deadline = time.monotonic() + timeout_s

    def call(req_id: int, method: str, params: dict[str, Any]) -> dict[str, Any]:
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError(f"codex {method}: no answer within {timeout_s:g} s")
        sock.settimeout(left)
        return _rpc_call(sock, req_id, method, params)

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout_s)
    try:
        sock.connect(str(sp))
        _ws_handshake(sock)
        call(1, "initialize", {"clientInfo": {"name": client, "version": __version__}})
        _ws_send_text(sock, json.dumps({"jsonrpc": "2.0", "method": "initialized", "params": {}}))
        yield call
    finally:
        sock.close()


def list_models(*, socket_path: Path | None = None, timeout_s: float = 3.0) -> list[str]:
    """The models the host's shared Codex server offers in its picker, in its order: the `model` of
    each entry of its `model/list` answers (paged by `nextCursor`), which is what `codex --model`
    takes. Hidden models are not asked for. `timeout_s` bounds the whole exchange. Raises `OSError`,
    `EOFError`, `RuntimeError`, `ValueError` or `TimeoutError` when the socket cannot be reached or
    the server refuses; the caller treats that as no list."""
    models: list[str] = []
    with _shared_server("dasteam-models", socket_path, timeout_s) as call:
        cursor: str | None = None
        for page in range(MODEL_LIST_MAX_PAGES):
            res = call(2 + page, "model/list", {"cursor": cursor} if cursor else {})
            for entry in res.get("data") or []:
                name = entry.get("model") or entry.get("id") if isinstance(entry, dict) else None
                if isinstance(name, str) and name and name not in models:
                    models.append(name)
            cursor = res.get("nextCursor")
            if not isinstance(cursor, str) or not cursor or len(models) >= MODEL_LIST_MAX:
                break
        return models[:MODEL_LIST_MAX]


def _app_server_call(method: str, params: dict[str, Any], *, cwd: Path, timeout_s: float,
                     env: dict[str, str] | None = None) -> dict[str, Any]:
    """The reply of a short-lived `codex app-server` to one request, `{}` when it gave none within
    `timeout_s`; its process group is killed after it. Raises `OSError` or `ValueError`."""
    requests = (
        {"id": 1, "method": "initialize", "params": {"clientInfo": {"name": "dasteam", "version": __version__}}},
        {"method": "initialized"},
        {"id": 2, "method": method, "params": params},
    )
    with subprocess.Popen(["codex", "app-server"], cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True, start_new_session=True) as proc:
        assert proc.stdin and proc.stdout
        timer = threading.Timer(timeout_s, kill_group, (proc,))
        timer.start()
        try:
            proc.stdin.write("".join(json.dumps(r) + "\n" for r in requests))
            proc.stdin.flush()  # left open: the server ends with its input
            return next((r for r in map(json.loads, proc.stdout) if r.get("id") == 2), {})
        finally:
            timer.cancel()
            kill_group(proc)


def parse_limits(result: Any) -> list[dict[str, Any]] | None:
    """The limits of an `account/rateLimits/read` result: each limit's windows, by their length. The
    account's own limit (`codex`) has no scope; a further one has its name. None when it has none."""
    by_id = at(result, "rateLimitsByLimitId")
    limits_by_id = by_id if isinstance(by_id, dict) and by_id else {"codex": at(result, "rateLimits")}
    found = []
    for limit_id, entry in limits_by_id.items():
        scope = None if limit_id == "codex" else at(entry, "limitName") or limit_id
        for window in dicts([at(entry, "primary"), at(entry, "secondary")]):
            resets = window.get("resetsAt")
            found.append(limit(window_name(window.get("windowDurationMins")), window.get("usedPercent"),
                               float(resets) if isinstance(resets, (int, float)) and resets > 0 else None, scope))
    return kept(found)


def limits_detail(cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S,
                  env: Mapping[str, str] | None = None) -> tuple[list[dict[str, Any]] | None, str | None]:
    """The account's limits, from the host's shared Codex server or, without one, a short-lived one;
    also returns a sanitized failure reason when no limits could be read. `env`: the variables of a
    provider account, which has a server of its own."""
    method = "account/rateLimits/read"
    deadline = time.monotonic() + timeout_s
    try:
        with _shared_server("dasteam-limits", default_codex_socket(env) if env else None, timeout_s / 4) as call:
            if (found := parse_limits(call(2, method, {}))) is not None:
                return found, None
    except (OSError, EOFError, RuntimeError, ValueError):
        pass
    left = max(1.0, deadline - time.monotonic())
    try:
        reply = _app_server_call(method, {}, cwd=cwd, timeout_s=left, env=cli_env(env))
    except OSError as e:
        return None, f"cannot run codex: {e.strerror or type(e).__name__}"
    except (ValueError, AttributeError):
        return None, "parse error (invalid JSON reply)"
    if not reply:
        return None, f"timeout after {timeout_s:g} s" if time.monotonic() >= deadline - 0.5 else "no reply"
    if "error" in reply:
        return None, "rpc error"
    found = parse_limits(reply.get("result"))
    return (found, None) if found is not None else (None, "parse error (no rateLimits)")


def limits(cwd: Path, *, timeout_s: float = LIMITS_TIMEOUT_S) -> list[dict[str, Any]] | None:
    """The account's limits, from the host's shared Codex server or, without one, a short-lived one."""
    return limits_detail(cwd, timeout_s=timeout_s)[0]


def hook_trust(cwd: Path, *, timeout_s: float = 10.0, env: dict[str, str] | None = None) -> list[dict[str, str]]:
    """Dasteam's hooks as Codex finds them for a session in `cwd` (`$CODEX_HOME` and the project), each
    with its `event`, its `source` file and its `state`. Codex runs only those `trusted` or `managed` and
    skips the others: `untrusted` (new), `modified` since the user trusted it, or `disabled`. The answer
    comes from a short-lived `codex app-server`; it changes no trust."""
    try:
        reply = _app_server_call("hooks/list", {"cwds": [str(cwd)]}, cwd=cwd, timeout_s=timeout_s, env=env)
    except (OSError, ValueError) as e:
        raise ServiceUnavailable(f"cannot ask Codex for its hooks: {e}") from e
    if "result" not in reply:
        why = (reply.get("error") or {}).get("message") or "no answer from `codex app-server`"
        raise ServiceUnavailable(f"cannot ask Codex for its hooks: {why}")
    return [{"event": h["eventName"], "source": h["sourcePath"],
             "state": h["trustStatus"] if h["enabled"] else "disabled"}
            for entry in reply["result"]["data"] for h in entry["hooks"]
            if "dasteam" in (cmd := h.get("command") or "") and " hook " in cmd]
