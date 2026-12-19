"""Optional lightweight localhost HTTP/UDS bridge + SSE push broker (`dasteam daemon`).

Enables safe Mac host <-> Linux container (or remote SSH) access to a single SQLite WAL store
without ever placing SQLite on virtiofs/NFS.
"""

from __future__ import annotations

import hmac
import json
import os
import queue
import signal
import socket
import socketserver
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..store.db import LocalStore
from ..util import Conflict, NotFound, StoreBusy, UsageError, now_ts

ALLOWED_RPC_METHODS = frozenset({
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
    "route_recipients",
    "agent_states",
    "approve_job",
    "team_architects",
    "conversation_sessions",
    "set_session_models",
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
    "managed_member",
    "list_managed_members",
    "team_member_names",
    "remove_managed_member",
    "current_services",
    "resolve_alert",
    "dismiss_alert",
    "claim_alert_escalation",
    "submit_job",
    "queue_project",
    "queue_promote",
    "queue_has_commit",
    "get_job",
    "list_jobs",
    "active_queue_names",
    "authorize_queue_hold",
    "request_cancel",
    "claim_result_apply",
    "record_result_apply",
    "change_job_prio",
    "update_job_state",
    "record_shard_history",
    "load_shard_history",
    "shard_history_after",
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
    "hand_on_tasks",
    "submit_job",
    "update_job_state",
    "request_cancel",
    "claim_result_apply",
    "record_result_apply",
    "change_job_prio",
    "set_queue_meta",
    "create_alert",
})


class EventBroker:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs: set[queue.Queue[dict[str, Any]]] = set()

    def subscribe(self) -> queue.Queue[dict[str, Any]]:
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=64)
        with self._lock:
            self._subs.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, Any]]) -> None:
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


class _UnixThreadingHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True


def _make_handler(
    store: LocalStore, broker: EventBroker, *, token: str | None = None
) -> type[BaseHTTPRequestHandler]:
    expected_auth = f"Bearer {token}" if token else None

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass  # quiet by default

        def _authorized(self) -> bool:
            if not expected_auth:
                return True
            got = self.headers.get("Authorization") or ""
            return hmac.compare_digest(got, expected_auth)

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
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
                            payload = f"data: {json.dumps(ev)}\n\n".encode("utf-8")
                            self.wfile.write(payload)
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    broker.unsubscribe(q)
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/rpc":
                self._send_json(404, {"error": "not found"})
                return
            if not self._authorized():
                self._send_json(401, {"error": "unauthorized"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                req = json.loads(raw.decode("utf-8"))
                method = str(req.get("method", ""))
                params = req.get("params") or {}
                if method not in ALLOWED_RPC_METHODS:
                    # a usage error, which a client of another version prints as one line
                    self._send_json(400, {"error": f"method not allowed: {method} (this daemon has no such method)",
                                          "error_type": "usage"})
                    return
                fn = getattr(store, method)
                result = fn(**params)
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
                self._send_json(409, {"error": str(e), "error_type": "conflict"})
            except UsageError as e:
                self._send_json(400, {"error": str(e), "error_type": "usage"})
            except StoreBusy as e:
                self._send_json(503, {"error": str(e), "error_type": "busy"})
            except Exception as e:
                self._send_json(500, {"error": str(e)})

    return Handler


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
    return srv, broker


def serve_daemon(
    config: DasteamConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 7742,
    unix_socket: str | Path | None = None,
    token: str | None = None,
) -> int:
    srv, _ = start_daemon(config, host=host, port=port, unix_socket=unix_socket, token=token)
    target = f"unix://{unix_socket}" if unix_socket else f"http://{host}:{port}"
    print(f"dasteam daemon listening on {target} (db={config.db_path})", flush=True)

    def _shutdown(_sig: int, _frame: Any) -> None:
        threading.Thread(target=srv.shutdown, daemon=True).start()

    try:
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
    except ValueError:
        pass

    try:
        srv.serve_forever(poll_interval=0.5)
    finally:
        srv.server_close()
        if unix_socket and Path(unix_socket).exists():
            try:
                Path(unix_socket).unlink()
            except OSError:
                pass
    return 0
