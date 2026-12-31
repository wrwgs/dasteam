# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The models the Add member form suggests: the store's seen models, Codex's `model/list` against
a fake app-server socket, a gateway's configured command, the merge of the three sources and its
order, the kept live answer, a failing or slow query, the bridge request's field check, the
dashboard's relay, the form's list, and a short model name resolved at an add."""

from __future__ import annotations

import base64
import dataclasses
import hashlib
import http.client
import json
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.adapters import codex
from dasteam.adapters.launch import ADAPTERS
from dasteam.config import load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.levels import LevelTable
from dasteam.managed import models as suggestions
from dasteam.managed.bridge import Bridge, make_handler as make_bridge_handler
from dasteam.managed.cli import run_managed
from dasteam.managed.models import AmbiguousModel, ModelSuggestions, live_models, parse_names, resolve_model
from dasteam.managed.team import Managed
from dasteam.store.db import LocalStore
from dasteam.tui.web import LOCAL_HOSTS, make_handler as make_web_handler
from dasteam.util import UsageError

from test_addmember import ADD_MEMBER_PAGE, PAGE


class StoreCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.config = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.config)
        self.store.create_topic("alpha")
        self.store.create_managed_team(host="local", topic="alpha", socket="dasteam", bridge_token="t")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def session(self, sid: str, agent: str, cli: str, model: str | None, at: float, effort: str | None = None) -> None:
        self.store.join_session(session_id=sid, agent=agent, topics=["alpha"], cli=cli, model=model, effort=effort)
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET last_turn_at = ?, heartbeat_at = ? WHERE session_id = ?", (at, at, sid))

    def member(self, name: str, cli: str, proxy: str | None) -> None:
        self.store.add_managed_member(topic="alpha", name=name, cli=cli, role="developer", cwd="/w", proxy=proxy)


class TestSeenModels(StoreCase):
    def test_newest_first_once_per_gateway_of_one_cli(self) -> None:
        self.member("Ares", "claude", "prod")
        self.member("Iris", "claude", None)
        self.session("s1", "Zeus", "claude", "m-large", 100.0, "high")
        self.session("s2", "Hera", "claude", "m-large", 300.0, "max")   # the same model, later
        self.session("s3", "Ares", "claude", "m-large", 200.0)          # through the gateway
        self.session("s4", "Iris", "claude", "m-small", 250.0)
        self.session("s5", "Thor", "codex", "g-one", 400.0)
        self.session("s6", "Odin", "claude", None, 500.0)               # no model recorded
        seen = self.store.seen_models(cli="claude")
        self.assertEqual(seen, [
            {"model": "m-large", "effort": "max", "last_seen": 300.0, "proxy": None},
            {"model": "m-small", "effort": None, "last_seen": 250.0, "proxy": None},
            {"model": "m-large", "effort": None, "last_seen": 200.0, "proxy": "prod"},
        ])
        self.assertEqual(json.loads(json.dumps(seen)), seen)
        self.assertEqual([r["model"] for r in self.store.seen_models(cli="codex")], ["g-one"])
        self.assertEqual(self.store.seen_models(cli="agy"), [])
        self.assertEqual(len(self.store.seen_models(cli="claude", limit=2)), 2)
        self.assertEqual(len(self.store.seen_models(cli="claude", limit=0)), 1)
        self.assertIn("seen_models", ALLOWED_RPC_METHODS)

    def test_the_turn_ends_record_is_what_is_seen(self) -> None:
        self.session("s1", "Zeus", "claude", "alias", 100.0)
        self.store.set_session_models(models={"s1": "full-model-id-1"}, efforts={"s1": "high"})
        self.assertEqual([(r["model"], r["effort"]) for r in self.store.seen_models(cli="claude")],
                         [("full-model-id-1", "high")])


def fake_codex_server(sock_path: Path, pages: list[dict], received: list[dict], *, silent_on: str | None = None) -> threading.Thread:
    """A minimal RFC 6455 server on a Unix socket that answers `initialize` and one `model/list`
    page per request, in order; with `silent_on` it never answers that method."""
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(str(sock_path))
    srv.listen(1)
    srv.settimeout(10)

    def send(conn: socket.socket, doc: dict) -> None:
        data = json.dumps(doc).encode("utf-8")
        head = bytes([0x81, len(data)]) if len(data) < 126 else bytes([0x81, 126]) + struct.pack("!H", len(data))
        conn.sendall(head + data)

    def exact(conn: socket.socket, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = conn.recv(n - len(buf))
            if not chunk:
                raise EOFError
            buf += chunk
        return buf

    def recv(conn: socket.socket) -> dict:
        _, b2 = exact(conn, 2)
        length = b2 & 0x7F
        if length == 126:
            length = struct.unpack("!H", exact(conn, 2))[0]
        mask = exact(conn, 4)
        return json.loads(bytes(b ^ mask[i % 4] for i, b in enumerate(exact(conn, length))))

    def run() -> None:
        left = list(pages)
        try:
            conn, _ = srv.accept()
            with conn:
                conn.settimeout(10)
                req = b""
                while b"\r\n\r\n" not in req:
                    req += conn.recv(4096)
                key = next(ln.split(":", 1)[1].strip() for ln in req.decode("ascii").splitlines()
                           if ln.lower().startswith("sec-websocket-key:"))
                accept = base64.b64encode(hashlib.sha1((key + codex.WS_MAGIC).encode("ascii")).digest()).decode("ascii")
                conn.sendall(f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                             f"Sec-WebSocket-Accept: {accept}\r\n\r\n".encode("ascii"))
                while True:
                    msg = recv(conn)
                    received.append(msg)
                    if msg.get("method") == silent_on:
                        continue
                    if msg.get("method") == "initialize":
                        send(conn, {"jsonrpc": "2.0", "id": msg["id"], "result": {}})
                    elif msg.get("method") == "model/list":
                        send(conn, {"jsonrpc": "2.0", "id": msg["id"], "result": left.pop(0)})
        except (EOFError, OSError):
            pass
        finally:
            srv.close()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t


class TestCodexModelList(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(dir="/tmp")  # a Unix socket path is short
        self.sock = Path(self.tmp.name) / "c.sock"
        self.received: list[dict] = []

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_pages_are_followed_and_the_model_names_returned(self) -> None:
        entry = lambda name, **more: {"id": name, "model": name, "displayName": name.title(), "hidden": False,  # noqa: E731
                                      "isDefault": False, **more}
        pages = [{"data": [entry("g-big", isDefault=True), entry("g-mid")], "nextCursor": "c1"},
                 {"data": [entry("g-mid"), {"id": "g-id-only"}, "junk", entry("g-small")], "nextCursor": None}]
        t = fake_codex_server(self.sock, pages, self.received)
        self.assertEqual(codex.list_models(socket_path=self.sock, timeout_s=5), ["g-big", "g-mid", "g-id-only", "g-small"])
        t.join(5)
        asked = [(m["method"], m.get("params")) for m in self.received]
        self.assertEqual([m for m, _ in asked], ["initialize", "initialized", "model/list", "model/list"])
        self.assertEqual([p for m, p in asked if m == "model/list"], [{}, {"cursor": "c1"}])  # hidden models not asked for

    def test_a_silent_server_ends_at_the_limit_and_no_socket_is_an_error(self) -> None:
        t = fake_codex_server(self.sock, [], self.received, silent_on="model/list")
        start = time.monotonic()
        with self.assertRaises((TimeoutError, OSError)):
            codex.list_models(socket_path=self.sock, timeout_s=0.4)
        self.assertLess(time.monotonic() - start, 3.0)
        t.join(5)
        with self.assertRaises(OSError):
            codex.list_models(socket_path=Path(self.tmp.name) / "none.sock", timeout_s=0.4)

    def test_the_adapter_asks_the_shared_server_and_live_models_fails_to_empty(self) -> None:
        self.assertIsNotNone(ADAPTERS["codex"].models_query)
        self.assertEqual([c for c, a in ADAPTERS.items() if a.models_query is not None], ["codex"])
        with mock.patch.object(codex, "default_codex_socket", return_value=Path(self.tmp.name) / "none.sock"):
            self.assertEqual(live_models({}, "codex", None, timeout_s=0.3), [])
        t = fake_codex_server(self.sock, [{"data": [{"model": "g-big"}]}], self.received)
        with mock.patch.object(codex, "default_codex_socket", return_value=self.sock):
            self.assertEqual(live_models({}, "codex", None, timeout_s=5), ["g-big"])
        t.join(5)
        self.assertEqual(live_models({}, "claude", None), [])  # no query of its own


def with_query(cli: str, query):
    """`adapter` of `dasteam.managed.models` with `query` as the `models_query` of `cli`."""
    real = suggestions.adapter
    return mock.patch.object(suggestions, "adapter",
                             lambda c: dataclasses.replace(real(c), models_query=query) if c == cli else real(c))


class TestGatewayCommand(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def command(self, body: str) -> dict:
        script = self.dir / "list.py"
        script.write_text(body, encoding="utf-8")
        return {"gateways": {"prod": {"models_command": [sys.executable, str(script)]}}}

    def test_a_json_list_objects_or_lines_and_the_request_in_the_environment(self) -> None:
        managed = self.command("import json, os\nprint(json.dumps([os.environ['DASTEAM_MODELS_CLI'], "
                               "os.environ['DASTEAM_MODELS_GATEWAY'], 'm-1', 'm-1', '', 7]))\n")
        self.assertEqual(live_models(managed, "claude", "prod"), ["claude", "prod", "m-1"])
        self.assertEqual(live_models(managed, "claude", "staging"), [])   # no command for that gateway
        self.assertEqual(live_models(managed, "claude", None), [])        # not the gateway's list
        self.assertEqual(parse_names('{"object": "list", "data": [{"id": "a"}, {"id": "b"}, {"x": 1}]}'), ["a", "b"])
        self.assertEqual(parse_names("a\n\n b \nc\x1b[0m\n" + "x" * 300 + "\n"), ["a", "b"])
        self.assertEqual(parse_names("[not json"), [])
        text = {"gateways": {"prod": {"models_command": f"{sys.executable} -c 'print(\"one two\")'"}}}
        self.assertEqual(live_models(text, "agy", "prod"), ["one two"])
        for bad in ({"gateways": {"prod": {"models_command": 5}}}, {"gateways": {"prod": {"models_command": "'"}}},
                    {"gateways": {"prod": {"models_command": []}}}, {"gateways": "x"}, {}):
            self.assertEqual(live_models(bad, "claude", "prod"), [])

    def test_a_failing_slow_or_missing_command_is_an_empty_list(self) -> None:
        self.assertEqual(live_models(self.command("import sys\nprint('m-1')\nsys.exit(3)\n"), "claude", "prod"), [])
        start = time.monotonic()
        slow = self.command("import time\nprint('m-1', flush=True)\ntime.sleep(30)\n")
        self.assertEqual(live_models(slow, "claude", "prod", timeout_s=0.5), [])
        self.assertLess(time.monotonic() - start, 5.0)
        missing = {"gateways": {"prod": {"models_command": [str(self.dir / "no-such-command")]}}}
        self.assertEqual(live_models(missing, "claude", "prod"), [])

    def test_the_request_is_checked(self) -> None:
        for cli, proxy in (("vim", None), (None, None), ("claude", "elsewhere"), ("claude", 3), ("grok", "prod")):
            with self.assertRaises(UsageError):
                live_models({}, cli, proxy)


class TestSuggestions(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        self.table = LevelTable.from_config({"L8": ["big"], "L7": ["mid", "mid@max"], "L5": ["other"], "L6": ["solo@high"]})
        self.managed: dict = {}
        self.now = 1000.0
        self.sg = ModelSuggestions(self.store, lambda: self.table, lambda: self.managed, clock=lambda: self.now)

    def test_live_then_seen_then_levels_each_model_once(self) -> None:
        self.session("s1", "Zeus", "codex", "x-mid-2", 300.0, "max")
        self.session("s2", "Hera", "codex", "x-big-1", 200.0)
        self.session("s3", "Thor", "claude", "c-other-1", 400.0)   # another CLI's
        asked = []
        with with_query("codex", lambda timeout_s: asked.append(timeout_s) or ["x-big-1", "x-new"]):
            first = self.sg.suggest("codex")
            self.assertEqual(asked, [])  # nothing is asked without `live`
            self.assertTrue(first["pending"])
            self.assertEqual([(m["id"], m["level"], m["source"], m["seen"]) for m in first["models"]], [
                ("x-mid-2", 7, "seen", 300.0), ("x-big-1", 8, "seen", 200.0),
                ("big", 8, "levels", None), ("mid", 7, "levels", None)])   # `other` and `solo` are in no model of this CLI
            full = self.sg.suggest("codex", live=True)
        self.assertEqual(asked, [suggestions.QUERY_TIMEOUT_S])
        self.assertFalse(full["pending"])
        self.assertEqual([(m["id"], m["level"], m["source"], m["seen"]) for m in full["models"]], [
            ("x-big-1", 8, "live", 200.0), ("x-new", None, "live", None), ("x-mid-2", 7, "seen", 300.0),
            ("big", 8, "levels", None), ("mid", 7, "levels", None)])
        self.assertEqual({k for m in full["models"] for k in m}, {"id", "level", "source", "seen"})
        self.assertEqual(json.loads(json.dumps(full)), full)

    def test_a_cli_with_nothing_known_gets_every_level_name_and_no_pending(self) -> None:
        res = self.sg.suggest("claude", live=True)
        self.assertFalse(res["pending"])
        self.assertEqual([(m["id"], m["level"]) for m in res["models"]], [("big", 8), ("mid", 7), ("other", 5), ("solo", 6)])
        self.assertTrue(all(m["source"] == "levels" for m in res["models"]))

    def test_the_live_answer_is_kept_an_hour_per_cli_gateway_and_host(self) -> None:
        answers = [["a"], ["b"], ["c"]]
        with with_query("codex", lambda timeout_s: answers.pop(0)):
            ids = lambda **kw: [m["id"] for m in self.sg.suggest("codex", **kw)["models"] if m["source"] == "live"]  # noqa: E731
            self.assertEqual(ids(live=True), ["a"])
            self.assertEqual(ids(live=True), ["a"])
            self.assertEqual(ids(), ["a"])                       # the kept answer needs no `live`
            self.assertFalse(self.sg.suggest("codex")["pending"])
            self.now += suggestions.CACHE_S - 1
            self.assertEqual(ids(live=True), ["a"])
            self.now += 2
            self.assertTrue(self.sg.suggest("codex")["pending"])
            self.assertEqual(ids(live=True), ["b"])
            with mock.patch.object(suggestions, "remote_live_models", return_value=["r"]) as remote:
                self.assertEqual(ids(host="box", live=True), ["r"])   # another host: its own answer
                self.assertEqual(ids(host="box", live=True), ["r"])
                remote.assert_called_once_with("box", "codex", None)
            self.assertEqual(ids(live=True), ["b"])
        self.assertEqual(len(answers), 1)

    def test_a_failing_query_is_empty_and_asked_again_after_a_minute(self) -> None:
        calls = []

        def broken(timeout_s: float) -> list[str]:
            calls.append(1)
            raise TimeoutError("late")

        self.session("s1", "Zeus", "codex", "x-mid-2", 300.0)
        with with_query("codex", broken):
            res = self.sg.suggest("codex", live=True)
            self.assertEqual([m["id"] for m in res["models"]], ["x-mid-2", "mid"])
            self.assertFalse(res["pending"])
            self.sg.suggest("codex", live=True)
            self.assertEqual(len(calls), 1)
            self.now += suggestions.EMPTY_CACHE_S + 1
            self.sg.suggest("codex", live=True)
            self.assertEqual(len(calls), 2)

    def test_a_slow_query_holds_only_the_live_request(self) -> None:
        release = threading.Event()
        self.session("s1", "Zeus", "codex", "x-mid-2", 300.0)
        with with_query("codex", lambda timeout_s: (release.wait(10), ["x-late"])[1]):
            got: list[dict] = []
            waiting = threading.Thread(target=lambda: got.append(self.sg.suggest("codex", live=True)), daemon=True)
            waiting.start()
            start = time.monotonic()
            quick = self.sg.suggest("codex")             # the form's first request, while the query runs
            self.assertLess(time.monotonic() - start, 2.0)
            self.assertEqual(([m["id"] for m in quick["models"]], quick["pending"]), (["x-mid-2", "mid"], True))
            release.set()
            waiting.join(10)
        self.assertEqual([m["id"] for m in got[0]["models"]], ["x-late", "x-mid-2", "mid"])

    def test_a_gateway_has_its_own_live_list_and_its_members_models(self) -> None:
        self.member("Ares", "claude", "prod")
        self.session("s1", "Ares", "claude", "gw-big-1", 300.0)
        self.session("s2", "Zeus", "claude", "direct-mid-1", 200.0)
        direct = self.sg.suggest("claude")
        self.assertEqual(([m["id"] for m in direct["models"]], direct["pending"]), (["direct-mid-1", "mid"], False))
        gated = self.sg.suggest("claude", "prod")
        self.assertEqual(([m["id"] for m in gated["models"]], gated["pending"]), (["gw-big-1", "big"], False))
        self.managed = {"gateways": {"prod": {"models_command": [sys.executable, "-c", "print('gw-new'); print('gw-big-1')"]}}}
        self.assertTrue(self.sg.suggest("claude", "prod")["pending"])
        self.assertFalse(self.sg.suggest("claude", "staging")["pending"])
        self.assertEqual([(m["id"], m["source"]) for m in self.sg.suggest("claude", "prod", live=True)["models"]],
                         [("gw-new", "live"), ("gw-big-1", "live"), ("big", "levels")])


class TestShortNames(StoreCase):
    LIVE = ["vendor/Kimi-k3", "kimiko-1", "claude-opus-5-5", "claude-opus-5-6", "gpt-6.3-astra"]

    def test_one_match_is_taken_several_are_refused_and_anything_else_is_kept(self) -> None:
        for given, full in (("kimi", "vendor/Kimi-k3"), ("KIMI", "vendor/Kimi-k3"), ("astra", "gpt-6.3-astra"),
                            ("kimiko-1", "kimiko-1"), ("sonnet", "sonnet"), ("kim", "kim"), ("opus-5", "opus-5")):
            self.assertEqual(resolve_model(given, self.LIVE), full)
        self.assertEqual(resolve_model("kimi", ["kimi", "kimi-k3"]), "kimi")  # the exact name
        self.assertEqual(resolve_model("kimi", []), "kimi")
        with self.assertRaises(AmbiguousModel) as caught:
            resolve_model("opus", self.LIVE)
        self.assertEqual(caught.exception.choices, ["claude-opus-5-5", "claude-opus-5-6"])
        self.assertIn("claude-opus-5-5, claude-opus-5-6", str(caught.exception))

    def managed(self) -> Managed:
        """A Managed whose tmux is a mock: an add registers the member and starts nothing."""
        tmux = mock.Mock()
        tmux.session_name.return_value = None
        mg = Managed(self.store, self.config, tmux=tmux, host="local", env={})
        mg._need_server = mock.Mock()
        return mg

    def test_an_add_stores_the_full_name_and_says_so(self) -> None:
        mg, said = self.managed(), []
        mg.list_models = mock.Mock(return_value=self.LIVE)
        add = lambda name, **kw: mg.add(name, cli="claude", role="developer", cwd=str(self.home), say=said.append, **kw)  # noqa: E731
        out = add("Ares", model="kimi", proxy="prod")
        mg.list_models.assert_called_once_with("claude", "prod", None)
        self.assertEqual((out["model"], out["model_asked"]), ("vendor/Kimi-k3", "kimi"))
        self.assertEqual(self.store.managed_member(topic="alpha", name="Ares")["model"], "vendor/Kimi-k3")
        self.assertEqual(said, ["model kimi -> vendor/Kimi-k3"])
        with self.assertRaises(AmbiguousModel):
            add("Hera", model="5", proxy="prod")
        self.assertIsNone(self.store.managed_member(topic="alpha", name="Hera"))
        self.assertEqual(mg.tmux.new_session.call_count, 1)
        mg.list_models.reset_mock()
        self.assertEqual(add("Iris", model="kimi")["model"], "kimi")   # no gateway, no query of its own
        self.assertIsNone(add("Thor", proxy="prod")["model"])
        mg.list_models.assert_not_called()

    def test_the_clis_own_aliases_are_passed_as_given_through_a_gateway_too(self) -> None:
        mg = self.managed()
        mg.list_models = mock.Mock(return_value=["claude-opus", "claude-opus-5-6", "claude-fable", "claude-fable-5-2",
                                                 "claude-sonnet", "kimi-k3", "kimi-k3.1-pro"])
        for alias in ("opus", "Opus", "fable", "sonnet", "haiku", "default", "best", "opusplan"):
            for proxy in ("prod", None):
                self.assertEqual(mg.full_model(alias, "claude", proxy, None), alias)
        mg.list_models.assert_not_called()
        self.assertEqual(mg.full_model("opus[1m]", "claude", "prod", None), "opus[1m]")
        with self.assertRaises(AmbiguousModel) as caught:
            mg.full_model("kimi", "claude", "prod", None)
        self.assertEqual(caught.exception.choices, ["kimi-k3", "kimi-k3.1-pro"])
        self.assertEqual(mg.full_model("sonnet", "agy", "prod", None), "claude-sonnet")  # no alias of that CLI

    def test_the_list_is_the_execution_hosts(self) -> None:
        mg = self.managed()
        with mock.patch("dasteam.managed.team.remote_live_models", return_value=["a-kimi"]) as remote:
            self.assertEqual(mg.full_model("kimi", "claude", "prod", "box"), "a-kimi")
        remote.assert_called_once_with("box", "claude", "prod")


class TestBridgeRequest(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        (self.home / "config.toml").write_text('[managed]\nssh_hosts = ["box"]\n', encoding="utf-8")
        self.config = load_config(home=self.home, allow_unsafe_fs=True)
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        self.bridge = Bridge(self.store, self.config, managed=mg)
        self.bridge.team = self.store.managed_team(topic="alpha")
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_bridge_handler(self.bridge))
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)
        super().tearDown()

    def get(self, query: str, token: str | None = "t") -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_address[1], timeout=10)
        try:
            conn.request("GET", "/models?" + query, headers={"Authorization": f"Bearer {token}"} if token else {})
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def test_only_the_four_fields_checked_and_only_names_come_back(self) -> None:
        self.session("s1", "Zeus", "claude", "m-opus-1", 300.0)
        self.assertEqual(self.get("cli=claude", None)[0], 403)
        self.assertEqual(self.get("cli=claude", "wrong")[0], 403)
        self.assertEqual(self.get("cli=claude&team=beta")[0], 403)   # another team's request
        code, res = self.get("cli=claude&team=alpha")              # as the dashboard relays it
        self.assertEqual((code, res["pending"]), (200, False))
        self.assertEqual(self.get("cli=claude"), (code, res))
        self.assertEqual(res["models"][0], {"id": "m-opus-1", "level": 6, "source": "seen", "seen": 300.0})
        self.assertEqual(set(res), {"models", "pending"})
        for bad, why in (("", "cli is one of"), ("cli=vim", "cli is one of"), ("cli=claude&proxy=elsewhere", "proxy is one of"),
                         ("cli=grok&proxy=prod", "takes no LLM gateway"), ("cli=claude&host=other", "not a configured SSH host"),
                         ("cli=claude&host=a%20b", "invalid SSH host"), ("cli=claude&live=yes", "live is 1 or absent"),
                         ("cli=claude&env=1", "unknown field 'env'"), ("cli=claude&model=x", "unknown field 'model'")):
            code, res = self.get(bad)
            self.assertEqual(code, 400, bad)
            self.assertIn(why, res["error"], bad)

    def test_an_add_of_an_ambiguous_model_answers_the_choices(self) -> None:
        self.config.managed["gateways"] = {"prod": {"models_command": [sys.executable, "-c", "print('a-kimi-1'); print('a-kimi-2')"]}}
        body = {"name": "Ares", "cli": "claude", "role": "developer", "cwd": str(self.home), "model": "kimi", "proxy": "prod"}
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_address[1], timeout=10)
        try:
            conn.request("POST", "/add", body=json.dumps(body), headers={"Authorization": "Bearer t"})
            response = conn.getresponse()
            code, res = response.status, json.loads(response.read())
        finally:
            conn.close()
        self.assertEqual((code, res.get("choices")), (400, ["a-kimi-1", "a-kimi-2"]), res)
        self.assertIsNone(self.store.managed_member(topic="alpha", name="Ares"))

    def test_an_execution_hosts_list_is_asked_there_over_ssh(self) -> None:
        with mock.patch.object(suggestions, "_run", return_value='["r-1", "r-2"]') as run:
            code, res = self.get("cli=codex&host=box&live=1")
        self.assertEqual(code, 200, res)
        self.assertEqual([m["id"] for m in res["models"] if m["source"] == "live"], ["r-1", "r-2"])
        argv, timeout = run.call_args.args
        self.assertEqual((argv[0], argv[-2], argv[-1], timeout),
                         ("ssh", "box", "dasteam managed models --cli codex", suggestions.SSH_QUERY_TIMEOUT_S))
        with mock.patch.object(suggestions, "_run", return_value=None):  # the host does not answer
            self.assertEqual(self.bridge.models({"cli": "claude", "proxy": "prod", "host": "box", "live": "1"})["pending"], False)

    def test_the_command_prints_this_hosts_live_list(self) -> None:
        import argparse
        import contextlib
        import io
        out = io.StringIO()
        args = argparse.Namespace(managed_cmd="models", cli="codex", proxy=None, team=None)
        with with_query("codex", lambda timeout_s: ["g-1"]), contextlib.redirect_stdout(out):
            self.assertEqual(run_managed(args, self.store, self.config), 0)
        self.assertEqual(json.loads(out.getvalue()), ["g-1"])


class TestDashboardRelay(unittest.TestCase):
    def setUp(self) -> None:
        class Dash:
            token = "page-secret"
            ui: dict = {}

            def __init__(self) -> None:
                self.calls: list = []

            def bridge_call(self, topic, where, fields, timeout):
                self.calls.append((topic, where, fields, timeout))
                return 200, {"models": [], "pending": False}

        self.dash = Dash()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_web_handler(self.dash, frozenset(LOCAL_HOSTS)))
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)

    def get(self, query: str, token: str | None = "page-secret", origin: str | None = None) -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            headers = {"Host": f"localhost:{self.port}", **({"X-Dasteam-Token": token} if token else {}),
                       **({"Origin": origin} if origin else {})}
            conn.request("GET", "/term/alpha/models?" + query, headers=headers)
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def test_the_relay_needs_the_page_token_and_passes_only_the_four_fields(self) -> None:
        self.assertEqual(self.get("cli=claude", None)[0], 403)
        self.assertEqual(self.get("cli=claude", "wrong")[0], 403)
        self.assertEqual(self.get("cli=claude", origin="http://evil.example")[0], 403)
        self.assertEqual(self.get("cli=claude&host=a%3Bid")[0], 400)
        self.assertEqual(self.dash.calls, [])
        code, res = self.get("cli=codex&proxy=prod&host=box&live=1&token=x&path=%2Fetc")
        self.assertEqual((code, res), (200, {"models": [], "pending": False}))
        self.assertEqual(self.dash.calls, [("alpha", "/models?cli=codex&proxy=prod&host=box&live=1", None, 30.0)])


# The harness of test_addmember (its fake DOM, storage and fetch), with the model field's functions.
HARNESS = ADD_MEMBER_PAGE[:ADD_MEMBER_PAGE.index("const team = ")]
MODELS_PAGE = HARNESS + r"""
eval(["age", "addModelField", "addModelsShown", "addModelsRender", "addModels"].map(fn).join("\n"));
const asked = [], posted = [];
let answers = {}, hold = null, refusal = null;
const fetch = async (path, opts = {}) => {
  if (opts.method === "POST") {
    posted.push([path, JSON.parse(opts.body)]);
    if (refusal) return { ok: false, statusText: "bad", json: async () => refusal };
    return { ok: true, statusText: "OK", json: async () => ({ started: true }) };
  }
  const u = new URL(path, "http://dashboard/");
  asked.push(u.pathname.slice(1) + u.search);
  if (u.searchParams.get("live") && hold) await hold;
  const res = answers[u.search];
  return res ? { ok: true, statusText: "OK", json: async () => res }
             : { ok: false, statusText: "bad", json: async () => ({ error: "no bridge" }) };
};
const rows = a => [...a.modelList.children].map(b => b.kids.map(k => k.textContent).join(" | "));
const key = (a, k) => { const ev = { key: k, prevented: false, stopped: false, preventDefault() { this.prevented = true; },
                                     stopPropagation() { this.stopped = true; } }; a.f.model.on.keydown(ev); return ev; };
(async () => {
const t = { topic: "o", host: "host", clis: ["claude", "codex"], proxies: ["prod"], proxy_clis: ["claude", "codex"],
            ssh_hosts: ["box"], prompt_template: "T", online: true, bridge_code: { current: true } };
const now = Date.now() / 1000;
const seen = [{ id: "m-opus-1", level: 6, source: "seen", seen: now - 7200 }, { id: "opus", level: 6, source: "levels", seen: null }];
answers = {
  "?cli=claude": { models: seen, pending: false },
  "?cli=codex": { models: [{ id: "g-old", level: null, source: "seen", seen: now - 90 }], pending: true },
  "?cli=codex&live=1": { models: [{ id: "g-new", level: 7, source: "live", seen: null }, { id: "g-old", level: null, source: "seen", seen: now - 90 }], pending: false },
  "?cli=claude&proxy=prod&host=box": { models: [{ id: "gw-1", level: null, source: "seen", seen: now - 5 }, null, { id: 7 }, { level: 1 }], pending: false },
};

// The field is one cell of the form's grid, free text, with the CLI's default as its placeholder.
const a = addCard(t);
const cells = [...a.form.children].filter(c => !/tbridge|tdirpicker|tactions/.test(c.className));
cells.forEach((c, i) => assert.equal(c.tag === "label", i % 2 === 0, `cell ${i} is ${c.tag}`));
assert.equal(a.f.model.attrs.placeholder, "the CLI's default");
assert.equal(a.f.model.attrs.required, undefined);
assert.equal(a.f.model.parentNode.className, "tmodelbox");
assert.equal(a.modelList.hidden, true);

// Opening asks once for the CLI chosen; the list shows on focus: id, level, and the source mark.
await addModels(a);
await addModels(a);
assert.deepEqual(asked, ["term/o/models?cli=claude"]);
assert.equal(a.modelList.hidden, true);
a.f.model.on.focus();
assert.equal(a.modelList.hidden, false);
assert.deepEqual(rows(a), ["m-opus-1 | L6 | seen 2.0h ago", "opus | L6 | levels"]);

// Typing narrows the list (case ignored); text outside it is kept as typed, and the list hides.
a.f.model.value = "OPUS-1"; a.f.model.on.input();
assert.deepEqual(rows(a), ["m-opus-1 | L6 | seen 2.0h ago"]);
a.f.model.value = "my-own-model"; a.f.model.on.input();
assert.equal(a.modelList.hidden, true);
assert.equal(a.f.model.value, "my-own-model");

// A click takes a suggestion and closes the list; the arrow keys and Enter do the same; Escape closes
// the list only (the popup stays), and Enter without a chosen row is left to the form.
a.f.model.value = ""; a.f.model.on.input();
await a.modelList.children[1].on.click();
assert.equal(a.f.model.value, "opus");
assert.equal(a.modelList.hidden, true);
a.f.model.value = "";
assert.equal(key(a, "ArrowDown").prevented, true);
assert.equal(a.modelList.hidden, false);
assert.equal(key(a, "Enter").prevented, false);
key(a, "ArrowDown"); key(a, "ArrowDown"); key(a, "ArrowUp");
assert.deepEqual([...a.modelList.children].map(b => / on$/.test(b.className)), [true, false]);
assert.equal(key(a, "Enter").prevented, true);
assert.equal(a.f.model.value, "m-opus-1");
a.f.model.on.focus();
assert.equal(rows(a).length, 2);  // a taken suggestion narrows nothing
const esc = key(a, "Escape");
assert.deepEqual([esc.stopped, a.modelList.hidden, activePopup], [true, true, "addmember"]);
assert.equal(key(a, "Escape").stopped, false);  // the list is closed: Escape is the popup's
a.f.model.on.blur();

// Another CLI: the seen models show at once; a pending live query is awaited in a second request
// and completes the list without holding the first.
let release; hold = new Promise(r => { release = r; });
a.f.cli.value = "codex";
a.f.cli.on.change();
await new Promise(r => setTimeout(r, 5));
assert.deepEqual(asked.slice(1), ["term/o/models?cli=codex", "term/o/models?cli=codex&live=1"]);
a.f.model.value = ""; a.f.model.on.focus();
assert.deepEqual(rows(a), ["g-old | seen 2m ago"]);
release(); hold = null;
await new Promise(r => setTimeout(r, 5));
assert.deepEqual(rows(a), ["g-new | L7 | live", "g-old | seen 2m ago"]);

// The gateway and the host are part of the request; entries that are no models are dropped.
a.f.cli.value = "claude"; a.f.proxy.value = "prod"; a.f.host.value = "box";
a.f.host.on.change();
await new Promise(r => setTimeout(r, 5));
assert.equal(asked.at(-1), "term/o/models?cli=claude&proxy=prod&host=box");
assert.deepEqual(rows(a), ["gw-1 | seen 5s ago"]);
assert.equal(a.picker.hidden, true);  // the host change still forgets the directory picker

// A bridge that does not answer (older code) leaves an empty list and the field usable; the next
// change asks again. An answer for a choice left meanwhile is dropped.
a.f.proxy.value = "";
a.f.proxy.on.change();
await new Promise(r => setTimeout(r, 5));
assert.equal(asked.at(-1), "term/o/models?cli=claude&host=box");
assert.deepEqual([rows(a), a.modelList.hidden, a.modelsKey], [[], true, null]);
hold = new Promise(r => { release = r; });
a.f.cli.value = "codex"; a.f.host.value = "";
a.f.host.on.change();
await new Promise(r => setTimeout(r, 5));
a.f.cli.value = "claude";
a.f.cli.on.change();
await new Promise(r => setTimeout(r, 5));
release(); hold = null;
await new Promise(r => setTimeout(r, 5));
assert.deepEqual(rows(a).map(r => r.split(" | ")[0]), ["m-opus-1", "opus"]);

// The model typed is what the add sends, a suggestion or not; empty stays the CLI's default.
a.f.cwd.value = "/w"; a.f.model.value = " my-own-model ";
await submitAdd(a);
assert.equal(posted.at(-1)[1].model, "my-own-model");
a.f.model.value = "";
await submitAdd(a);
assert.equal(posted.at(-1)[1].model, null);

// A short name of several models: the refusal offers them, and a click puts one in the field.
a.form.isConnected = true;
a.f.model.value = "opus"; refusal = { error: "model opus is several models", choices: ["m-opus-1", "m-opus-2"] };
await submitAdd(a);
refusal = null;
const offered = a.note.all().filter(n => n.tag === "button");
assert.deepEqual(offered.map(b => b.textContent), ["m-opus-1", "m-opus-2"]);
await offered[1].on.click();
assert.deepEqual([a.f.model.value, a.note.textContent], ["m-opus-2", ""]);
})().catch(e => { console.error(e); process.exit(1); });
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestModelField(unittest.TestCase):
    def test_the_list_follows_cli_gateway_and_host_and_the_field_stays_free_text(self) -> None:
        subprocess.run(["node", "-e", MODELS_PAGE, str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
