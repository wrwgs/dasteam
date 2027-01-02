# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Optional lightweight localhost HTTP/UDS bridge + SSE push broker (`dasteam daemon`).

Enables safe Mac host <-> Linux container (or remote SSH) access to a single SQLite WAL store
without ever placing SQLite on virtiofs/NFS. It also serves the queues' git repositories at `/git/`
(`gitserve`), with the same token.
"""

from __future__ import annotations

import hmac
import json
import os
import queue
import signal
import socket
import socketserver
import shutil
import stat
import sys
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..store import checkpoint, slowlog
from ..store.db import LocalStore
from ..util import Conflict, NotFound, StoreBusy, UsageError, now_ts, validate_topic
from . import gitserve

# The chunk an attempt file is streamed in (`/blob`).
BLOB_CHUNK = 1 << 20
# Staged uploads left in `<artifacts_dir>/.incoming` older than this are swept at store start.
INCOMING_ARTIFACT_MAX_AGE_S = 86400

ALLOWED_RPC_METHODS = frozenset({
    "machine_names",
    "record_coordinator",
    "fan_states",
    "fan_setting",
    "set_fan_setting",
    "clear_fan_setting",
    "list_attempt_files",
    "lock_holders",
    "wal_bytes",
    "create_topic",
    "get_topic",
    "list_topics",
    "archive_topic",
    "join_session",
    "leave_session",
    "get_session",
    "update_status",
    "set_standby",
    "set_quiet",
    "set_wip_limit",
    "wip_over_limit",
    "status_history",
    "declare_free",
    "set_session_down",
    "touch_turn",
    "end_turn",
    "cli_session",
    "subagent_sessions",
    "subagent_started",
    "subagent_ended",
    "unregistered_subagents",
    "record_member_md_file",
    "list_member_md_files",
    "clear_member_md_files",
    "record_compaction",
    "list_compactions",
    "update_compaction_restore",
    "claim_pending_compaction_restore",
    "get_team_mission",
    "set_team_mission",
    "team_mission_history",
    "list_team_rules",
    "add_team_rule",
    "drop_team_rule",
    "team_rules_history",
    "route_recipients",
    "agent_states",
    "approve_job",
    "set_approval_message",
    "team_architects",
    "conversation_sessions",
    "set_session_models",
    "seen_models",
    "register_listener",
    "claim_listener",
    "release_listener_waiter",
    "heartbeat_listener",
    "unregister_listener",
    "active_listeners",
    "who",
    "send_message",
    "send_team_message",
    "ack_message",
    "unread",
    "check_inbox",
    "read_messages",
    "get_thread",
    "task_messages",
    "search_messages",
    "recent_messages",
    "mail_of",
    "digest",
    "ask_owner",
    "answer_owner_question",
    "discuss_owner_question",
    "follow_up_owner_question",
    "reply_owner_question",
    "withdraw_owner_question",
    "owner_questions",
    "add_task",
    "update_task",
    "move_tasks",
    "hand_on_tasks",
    "list_tasks",
    "get_task",
    "close_tasks_for_pr",
    "overdue_tasks",
    "get_stop_hook_state",
    "set_stop_hook_state",
    "clear_stop_hook_state",
    "create_alert",
    "list_alerts",
    "add_github_watch",
    "remove_github_watch",
    "list_github_watches",
    "claim_github_watches",
    "save_github_watch",
    "delete_github_watch",
    "add_pr_watch",
    "remove_pr_watch",
    "list_pr_watches",
    "claim_pr_watches",
    "save_pr_watch",
    "delete_pr_watch",
    "report_service",
    "create_managed_team",
    "managed_team",
    "list_managed_teams",
    "update_managed_team",
    "rehost_managed_team",
    "delete_managed_team",
    "add_managed_member",
    "update_managed_member_start_token",
    "set_managed_member_offers",
    "set_managed_member_host",
    "set_managed_member_account",
    "member_offers",
    "managed_member",
    "list_managed_members",
    "team_member_names",
    "remove_managed_member",
    "current_services",
    "resolve_alert",
    "dismiss_alert",
    "claim_alert_escalation",
    "queue_pin_teams",
    "submit_job",
    "queue_project",
    "queue_promote",
    "queue_has_commit",
    "get_job",
    "list_jobs",
    "unfinished_work",
    "tick_jobs",
    "active_queue_names",
    "authorize_queue_hold",
    "request_cancel",
    "claim_result_apply",
    "record_result_apply",
    "change_job_prio",
    "remove_job_pin",
    "update_job_state",
    "record_shard_history",
    "load_shard_history",
    "shard_history_after",
    "shard_history_digest",
    "set_queue_meta",
    "get_queue_meta",
    "hold_queue_result",
    "held_queue_results",
    "release_queue_results",
    "add_room_waiter",
    "list_queue_meta",
    "delete_queue_meta",
    "query_sql",
    "latest_event_id",
})

NOTIFY_METHODS = frozenset({
    "send_message",
    "send_team_message",
    "ask_owner",
    "answer_owner_question",
    "discuss_owner_question",
    "follow_up_owner_question",
    "reply_owner_question",
    "withdraw_owner_question",
    "ack_message",
    "add_task",
    "update_task",
    "move_tasks",
    "hand_on_tasks",
    "submit_job",
    "set_approval_message",
    "update_job_state",
    "request_cancel",
    "claim_result_apply",
    "record_result_apply",
    "change_job_prio",
    "remove_job_pin",
    "set_queue_meta",
    "create_alert",
})


class EventBroker:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs: set[queue.Queue[dict[str, Any] | None]] = set()
        self._closed = False

    def subscribe(self) -> queue.Queue[dict[str, Any] | None]:
        q: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=64)
        with self._lock:
            if self._closed:
                q.put_nowait(None)
            else:
                self._subs.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, Any] | None]) -> None:
        with self._lock:
            self._subs.discard(q)

    def publish(self, event: dict[str, Any]) -> None:
        with self._lock:
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait(event)
            except queue.Full:
                pass

    def close(self) -> None:
        """Signal all active SSE subscribers to end cleanly (e.g. on daemon shutdown)."""
        with self._lock:
            self._closed = True
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait(None)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(None)
                except (queue.Empty, queue.Full):
                    pass


class _UnixThreadingHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True


def _make_handler(
    store: LocalStore, broker: EventBroker, *, token: str | None = None
) -> type[BaseHTTPRequestHandler]:
    expected_auth = f"Bearer {token}" if token else None
    # The queues' git repositories (`gitserve`): each queue's `git_root` on this host.
    git_roots = {name: q.git_root for name, q in store.config.queues.items() if q.git_root}

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass  # quiet by default

        def _authorized(self) -> bool:
            if not expected_auth:
                return True
            got = self.headers.get("Authorization") or ""
            return hmac.compare_digest(got, expected_auth)

        def _send_json(self, status: int, body: dict[str, Any], headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body, default=str).encode("utf-8")
            self.send_response(status)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _blob_params(self) -> dict[str, str] | None:
            """The attempt file a `/blob` request names (`job`, `shard`, `attempt`, `name` in its
            query; `put_attempt_file`), or None when the path is another."""
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path != "/blob":
                return None
            q = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
            return q

        def _blob(self, method: str, q: dict[str, str]) -> None:
            """`GET /blob?...`: the file's bytes, streamed from the coordinator's file (its note in
            `X-Dasteam-Note`), 404 when none was kept; `PUT /blob?...`: the body, streamed to a
            file there, kept as the attempt file (JSON: `stored`, `note`). The caps are this
            daemon's own (`attempt_caps`): a body over the file cap is refused (413) before a
            byte of it is read, the job cap is applied by the store."""
            if not self._authorized():
                self._send_json(401, {"error": "unauthorized"})
                return
            store.reload_config()
            try:
                key = (str(q["job"]), str(q["shard"]), int(q["attempt"]), str(q["name"]))
                if method == "GET":
                    rec = store.attempt_file(*key)
                    fh = None
                    try:
                        fh = open(rec["path"], "rb") if rec is not None else None
                    except OSError:
                        fh = None
                    if fh is None:
                        self._send_json(404, {"error": f"no file {key[3]} of {key[0]}/{key[1]}#{key[2]}",
                                              "error_type": "not_found"})
                        return
                    with fh:
                        self.send_response(200)
                        self.send_header("Content-Type", "application/octet-stream")
                        self.send_header("Content-Length", str(os.fstat(fh.fileno()).st_size))
                        if rec.get("note"):
                            self.send_header("X-Dasteam-Note", urllib.parse.quote(str(rec["note"])))
                        self.end_headers()
                        shutil.copyfileobj(fh, self.wfile, BLOB_CHUNK)
                    return
                length = int(self.headers.get("Content-Length", "0"))
                file_cap, _ = store.attempt_caps(key[0])
                if length > file_cap:
                    self.close_connection = True  # its body is not read
                    self._send_json(413, {"error": f"{key[3]}: not kept, {length} bytes over the cap of {file_cap}",
                                          "error_type": "too_large"})
                    return
                incoming = store.attempts_dir / ".incoming"
                incoming.mkdir(parents=True, exist_ok=True)
                tmp = incoming / uuid.uuid4().hex
                try:
                    with open(tmp, "wb") as out:
                        left = length
                        while left > 0:
                            chunk = self.rfile.read(min(BLOB_CHUNK, left))
                            if not chunk:
                                raise ValueError(f"the body ended {left} bytes short")
                            out.write(chunk)
                            left -= len(chunk)
                    note = urllib.parse.unquote(self.headers.get("X-Dasteam-Note") or "") or None
                    got = store.put_attempt_file(*key, src=tmp, note=note)
                finally:
                    tmp.unlink(missing_ok=True)
                self._send_json(200, {"result": got})
            except (KeyError, ValueError) as e:
                self._send_json(400, {"error": f"bad /blob request: {e}", "error_type": "usage"})
            except NotFound as e:
                self._send_json(404, {"error": str(e), "error_type": "not_found"})
            except UsageError as e:
                self._send_json(400, {"error": str(e), "error_type": "usage"})
            except StoreBusy as e:
                self._send_json(503, {"error": str(e), "error_type": "busy"})
            except Exception as e:
                self._send_json(500, {"error": str(e)})

        def _artifact_params(self) -> dict[str, str] | None:
            """Query parameters for `/artifact`, or None when the request path is another."""
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path != "/artifact":
                return None
            return {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}

        def _artifact(self, method: str, q: dict[str, str]) -> None:
            """`GET /artifact?id=N|path=...[&max_bytes=M]`: stream stored artifact bytes with metadata
            headers; `PUT /artifact?topic=T&name=N[&kind=K][&prefix=P]`: upload artifact bytes,
            enforcing bearer auth and `artifact_max_bytes` before reading the body."""
            if not self._authorized():
                self.close_connection = True
                self._send_json(401, {"error": "unauthorized"})
                return
            store.reload_config()
            try:
                if method == "GET":
                    raw_id = q.get("id")
                    raw_path = q.get("path")
                    if (raw_id is None) == (raw_path is None):
                        raise UsageError("specify either id or path")
                    aid = int(raw_id) if raw_id is not None else None
                    max_bytes: int | None = None
                    if "max_bytes" in q:
                        max_bytes = int(q["max_bytes"])
                        if max_bytes < 0:
                            raise UsageError("max_bytes must be non-negative")
                    fh, meta = store.open_artifact(artifact_id=aid, path=raw_path)
                    with fh:
                        full_size = int(meta["size_bytes"])
                        send_size = min(full_size, max_bytes) if max_bytes is not None else full_size
                        self.send_response(200)
                        self.send_header("Content-Type", "application/octet-stream")
                        self.send_header("Content-Length", str(send_size))
                        self.send_header("X-Dasteam-Artifact-Path", urllib.parse.quote(str(meta["path"]), safe="/"))
                        self.send_header("X-Dasteam-Artifact-Size", str(full_size))
                        self.send_header("X-Dasteam-Artifact-Kind", str(meta["kind"]))
                        if meta.get("sha256"):
                            self.send_header("X-Dasteam-Artifact-Sha256", str(meta["sha256"]))
                        if meta.get("id") is not None:
                            self.send_header("X-Dasteam-Artifact-Id", str(meta["id"]))
                        if meta.get("message_id") is not None:
                            self.send_header("X-Dasteam-Artifact-Message-Id", str(meta["message_id"]))
                        if send_size < full_size:
                            self.send_header("X-Dasteam-Artifact-Truncated", "1")
                        self.end_headers()
                        left = send_size
                        while left > 0:
                            chunk = fh.read(min(BLOB_CHUNK, left))
                            if not chunk:
                                break
                            self.wfile.write(chunk)
                            left -= len(chunk)
                    return

                topic = str(q["topic"])
                name = str(q["name"])
                validate_topic(topic)
                if not name.strip() or "\0" in name:
                    raise UsageError(f"invalid artifact name: {name!r}")
                kind = q.get("kind") or None
                prefix = q.get("prefix") or ""
                if "\0" in prefix:
                    raise UsageError(f"invalid artifact prefix: {prefix!r}")
                cl_hdr = self.headers.get("Content-Length")
                if cl_hdr is None:
                    self.close_connection = True
                    raise UsageError("missing Content-Length")
                length = int(cl_hdr)
                if length < 0:
                    self.close_connection = True
                    raise UsageError("invalid Content-Length")
                cap = store.config.artifact_max_bytes
                if length > cap:
                    self.close_connection = True  # body is not read
                    self._send_json(
                        413,
                        {
                            "error": f"artifact {name!r} is {length} bytes, over the limit of {cap} bytes",
                            "error_type": "too_large",
                        },
                    )
                    return
                incoming = store.artifacts.root / ".incoming"
                incoming.mkdir(parents=True, exist_ok=True)
                tmp = incoming / uuid.uuid4().hex
                try:
                    with open(tmp, "wb") as out:
                        left = length
                        while left > 0:
                            chunk = self.rfile.read(min(BLOB_CHUNK, left))
                            if not chunk:
                                raise ValueError(f"the body ended {left} bytes short")
                            out.write(chunk)
                            left -= len(chunk)
                    got = store.put_artifact(topic=topic, name=name, src=tmp, kind=kind, prefix=prefix, move=True)
                finally:
                    tmp.unlink(missing_ok=True)
                self._send_json(200, {"result": got})
            except (KeyError, ValueError) as e:
                if method == "PUT":
                    self.close_connection = True
                self._send_json(400, {"error": f"bad /artifact request: {e}", "error_type": "usage"})
            except NotFound as e:
                if method == "PUT":
                    self.close_connection = True
                self._send_json(404, {"error": str(e), "error_type": "not_found"})
            except UsageError as e:
                if method == "PUT":
                    self.close_connection = True
                self._send_json(400, {"error": str(e), "error_type": "usage"})
            except StoreBusy as e:
                if method == "PUT":
                    self.close_connection = True
                self._send_json(503, {"error": str(e), "error_type": "busy"})
            except Exception as e:
                if method == "PUT":
                    self.close_connection = True
                self._send_json(500, {"error": str(e)})

        def _git(self, method: str) -> bool:
            """Serve a request under `/git/` (`gitserve`): authorized first (401, its body
            unread), then routed (404 for a path it refuses), and only then a git process; False
            when the path is not under `/git/`."""
            path, _, query = self.path.partition("?")
            if not path.startswith(gitserve.PREFIX):
                return False
            if not self._authorized():
                self.close_connection = True  # its body is not read
                self._send_json(401, {"error": "unauthorized"}, {"WWW-Authenticate": 'Bearer realm="dasteam"'})
                return True
            r = gitserve.route(method, path, query, git_roots)
            if isinstance(r, str):
                self.close_connection = True
                self._send_json(404, {"error": f"not served: {r}", "error_type": "not_found"})
                return True
            gitserve.serve(self, method, r, query)
            return True

        def do_PUT(self) -> None:  # noqa: N802
            q = self._artifact_params()
            if q is not None:
                self._artifact("PUT", q)
                return
            q = self._blob_params()
            if q is None:
                self._send_json(404, {"error": "not found"})
                return
            self._blob("PUT", q)

        def do_GET(self) -> None:  # noqa: N802
            if self._git("GET"):
                return
            q = self._artifact_params()
            if q is not None:
                self._artifact("GET", q)
                return
            q = self._blob_params()
            if q is not None:
                self._blob("GET", q)
                return
            if self.path == "/health":
                self._send_json(200, {"ok": True, "t": now_ts()})
                return
            if self.path == "/events":
                if not self._authorized():
                    self._send_json(401, {"error": "unauthorized"})
                    return
                q = broker.subscribe()
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                    self.wfile.write(b": connected\n\n")
                    self.wfile.flush()
                    while True:
                        try:
                            ev = q.get(timeout=15.0)
                            if ev is None:
                                break
                            payload = f"data: {json.dumps(ev)}\n\n".encode("utf-8")
                            self.wfile.write(payload)
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    self.close_connection = True
                    broker.unsubscribe(q)
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self._git("POST"):
                return
            if self.path != "/rpc":
                self._send_json(404, {"error": "not found"})
                return
            if not self._authorized():
                self._send_json(401, {"error": "unauthorized"})
                return
            start, thread = time.perf_counter(), slowlog.ThreadTimes()
            at: dict[str, Any] = {}
            try:
                self._rpc(at)
            finally:
                now = time.perf_counter()
                if now - start >= slowlog.SLOW_S:
                    read = at.get("read", now)
                    called = at.get("called", now)
                    client = self.client_address[0] if isinstance(self.client_address, tuple) else "unix"
                    slowlog.write(store.config.home, "request", at.get("method", "?"), client, now - start,
                                  read_s=read - start, call_s=called - read, send_s=now - called,
                                  **thread.fields())

        def _rpc(self, at: dict[str, Any]) -> None:
            """Answer one `/rpc` request; `at` takes its method and when its parts ended."""
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            at["read"] = time.perf_counter()
            try:
                req = json.loads(raw.decode("utf-8"))
                method = str(req.get("method", ""))
                params = req.get("params") or {}
                if method not in ALLOWED_RPC_METHODS:
                    # a usage error, which a client of another version prints as one line
                    self._send_json(400, {"error": f"method not allowed: {method} (this daemon has no such method)",
                                          "error_type": "usage"})
                    return
                at["method"] = method
                store.reload_config()
                fn = getattr(store, method)
                try:
                    result = fn(**params)
                finally:
                    at["called"] = time.perf_counter()
                if method in NOTIFY_METHODS:
                    ev: dict[str, Any] = {"method": method, "t": now_ts()}
                    if method == "set_queue_meta" and "key" in params:
                        ev["key"] = params["key"]
                        ev["queue_name"] = params.get("queue_name")
                    broker.publish(ev)
                self._send_json(200, {"result": result})
            except NotFound as e:
                self._send_json(404, {"error": str(e), "error_type": "not_found"})
            except Conflict as e:
                if at.get("method") == "report_service":
                    broker.publish({"method": "create_alert", "t": now_ts()})
                self._send_json(409, {"error": str(e), "error_type": "conflict"})
            except UsageError as e:
                self._send_json(400, {"error": str(e), "error_type": "usage"})
            except StoreBusy as e:
                self._send_json(503, {"error": str(e), "error_type": "busy"})
            except Exception as e:
                self._send_json(500, {"error": str(e)})

    return Handler


def _sweep_incoming_artifacts(
    artifacts_root: Path, *, max_age_s: float = INCOMING_ARTIFACT_MAX_AGE_S
) -> int:
    """Remove regular files older than `max_age_s` from `<artifacts_root>/.incoming`.

    Fails open on any `OSError`, never follows symlinks, and never touches topic artifact directories.
    """
    incoming = artifacts_root / ".incoming"
    try:
        st = os.lstat(incoming)
    except OSError:
        return 0
    if not stat.S_ISDIR(st.st_mode):
        return 0
    now = time.time()
    removed = 0
    try:
        with os.scandir(incoming) as entries:
            for entry in entries:
                try:
                    est = entry.stat(follow_symlinks=False)
                    if not stat.S_ISREG(est.st_mode):
                        continue
                    if now - est.st_mtime > max_age_s:
                        os.unlink(entry.path)
                        removed += 1
                except OSError:
                    continue
    except OSError:
        return removed
    return removed


def start_daemon(
    config: DasteamConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 7742,
    unix_socket: str | Path | None = None,
    token: str | None = None,
) -> tuple[Any, EventBroker]:
    """Create & return a running-ready (server, broker) tuple (for CLI or background tests)."""
    store = LocalStore(config)
    _sweep_incoming_artifacts(store.artifacts.root)
    broker = EventBroker()
    eff_token = token if token is not None else config.daemon_token
    handler = _make_handler(store, broker, token=eff_token)
    if unix_socket:
        sp = Path(unix_socket).expanduser()
        sp.parent.mkdir(parents=True, exist_ok=True)
        if sp.exists():
            sp.unlink()
        srv: Any = _UnixThreadingHTTPServer(str(sp), handler)
        os.chmod(sp, 0o600)
    else:
        ThreadingHTTPServer.allow_reuse_address = True
        srv = ThreadingHTTPServer((host, int(port)), handler)
    if any(q.git_root for q in config.queues.values()) and shutil.which("git") is None:
        print("dasteam daemon: git_root is configured but git is not on PATH", file=sys.stderr, flush=True)
    return srv, broker


def serve_daemon(
    config: DasteamConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 7742,
    unix_socket: str | Path | None = None,
    token: str | None = None,
) -> int:
    srv, broker = start_daemon(config, host=host, port=port, unix_socket=unix_socket, token=token)
    target = f"unix://{unix_socket}" if unix_socket else f"http://{host}:{port}"
    print(f"dasteam daemon listening on {target} (db={config.db_path})", flush=True)

    def _shutdown(_sig: int, _frame: Any) -> None:
        def _stop() -> None:
            broker.close()
            srv.shutdown()

        threading.Thread(target=_stop, daemon=True).start()

    try:
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
    except ValueError:
        pass

    stop, store = threading.Event(), LocalStore(config)
    checkpoints = threading.Thread(target=checkpoint.run, args=(store, stop), name="checkpoints", daemon=True)
    checkpoints.start()
    try:
        srv.serve_forever(poll_interval=0.5)
    finally:
        broker.close()
        stop.set()
        checkpoints.join(timeout=5.0)
        store.close()
        srv.server_close()
        if unix_socket and Path(unix_socket).exists():
            try:
                Path(unix_socket).unlink()
            except OSError:
                pass
    return 0
