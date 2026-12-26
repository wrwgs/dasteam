# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A member's prompt draft (`prompt.md`): the bridge names the one file, and reads and writes only it."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import socket
import stat
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.managed.bridge import PROMPT_MAX, Bridge, make_server
from dasteam.store.db import LocalStore
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import UsageError

EMPTY = hashlib.sha256(b"").hexdigest()


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _FakeTmux:
    def running(self) -> bool:
        return False

    def panes(self) -> dict[str, object]:
        return {}


class _StubManaged:
    def __init__(self, store: LocalStore, host: str, topic: str) -> None:
        self.store = store
        self.host = host
        self.topic = topic
        self.tmux = _FakeTmux()

    def member(self, name: str) -> dict[str, object]:
        m = self.store.managed_member(topic=self.topic, name=name)
        if m is None:
            raise UsageError(f"{name} is not a member of managed team {self.topic}")
        return m

    def team(self) -> dict[str, object]:
        t = self.store.managed_team(topic=self.topic)
        assert t is not None
        return t

    def local_state(self) -> dict[str, object]:
        return {"host": self.host, "topic": self.topic, "sessions": {}}

    def bind(self, team: dict[str, object]) -> None:
        pass


class _PromptCase(unittest.TestCase):
    """A team with two members, its bridge and the dashboard, each on a port of its own."""

    web_as = 'as = "owner"\n'

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name).resolve()
        self.home = self.tmp / "dasteam"
        self.home.mkdir()
        self.cwd = self.tmp / "member-cwd"
        self.cwd.mkdir()
        (self.home / "config.toml").write_text(f'[machine]\nname = "box-p"\n[web]\n{self.web_as}', encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE", "CODEX", "DASTEAM_", "GROK"))}
        patch = mock.patch.dict(os.environ, {**env, "DASTEAM_ALLOW_UNSAFE_FS": "1"}, clear=True)
        patch.start()
        self.addCleanup(patch.stop)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("team-t", "")
        self.store.create_managed_team(host="box-p", topic="team-t", socket="dasteam", bridge_token="btok")
        self.store.add_managed_member(topic="team-t", name="Saturn", cli="claude", role="developer", cwd=str(self.cwd))
        self.store.add_managed_member(topic="team-t", name="Mars", cli="claude", role="developer", cwd=str(self.cwd))
        self.file = self.home / "prompts" / "team-t" / "saturn" / "prompt.md"

        self.bridge = Bridge(self.store, self.cfg, managed=_StubManaged(self.store, "box-p", "team-t"), interval_s=60.0)
        self.b_srv = make_server(self.bridge, f"127.0.0.1:{_free_port()}")
        self.b_port = self.b_srv.server_address[1]
        self.b_thread = threading.Thread(target=self.b_srv.serve_forever, daemon=True)
        self.b_thread.start()
        self.addCleanup(lambda: (self.b_srv.shutdown(), self.b_srv.server_close(), self.b_thread.join(5)))

        self.dash = Dashboard(self.store, self.cfg)
        self.addCleanup(self.dash.close)
        self.w_port = _free_port()
        self.w_srv = ThreadingHTTPServer(("127.0.0.1", self.w_port), make_handler(self.dash, LOCAL_HOSTS))
        self.w_srv.daemon_threads = True
        self.w_thread = threading.Thread(target=self.w_srv.serve_forever, daemon=True)
        self.w_thread.start()
        self.addCleanup(lambda: (self.w_srv.shutdown(), self.w_srv.server_close(), self.w_thread.join(5)))

    def _call(self, port: int, path: str, body: dict | None = None, headers: dict | None = None) -> tuple[int, dict, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10.0)
        hdrs = {"Host": f"127.0.0.1:{port}", **(headers or {})}
        try:
            if body is None:
                conn.request("GET", path, headers=hdrs)
            else:
                conn.request("POST", path, body=json.dumps(body).encode(), headers={"Content-Type": "application/json", **hdrs})
            resp = conn.getresponse()
            raw = resp.read()
            try:
                res = json.loads(raw) if raw else {}
            except ValueError:  # the page's plain "not found"
                res = {}
            return resp.status, res, dict(resp.headers)
        finally:
            conn.close()

    def page(self, path: str, body: dict | None = None, *, token: str | None = "", headers: dict | None = None) -> tuple[int, dict, dict]:
        hdrs = dict(headers or {})
        if token is not None:
            hdrs["X-Dasteam-Token"] = token or self.dash.token
        return self._call(self.w_port, path, body, hdrs)

    def direct(self, path: str, body: dict | None = None, *, bearer: str | None = "btok") -> tuple[int, dict, dict]:
        return self._call(self.b_port, path, body, {"Authorization": f"Bearer {bearer}"} if bearer else {})


class TestPromptFile(_PromptCase):
    def test_the_page_reads_and_writes_the_one_file_the_bridge_names(self) -> None:
        # No file yet: the empty draft, at the path the bridge gives; reading makes nothing.
        code, res, hdrs = self.page("/term/team-t/Saturn/prompt")
        self.assertEqual(code, 200, res)
        self.assertEqual(res, {"path": str(self.file), "size": 0, "truncated": False, "text": "", "version": EMPTY})
        self.assertFalse((self.home / "prompts").exists())
        etag = hdrs["ETag"]
        self.assertEqual(self.page("/term/team-t/Saturn/prompt", headers={"If-None-Match": etag})[0], 304)

        # A write: the text, with the version read. A path in the request names nothing.
        elsewhere = self.cwd / "other.md"
        elsewhere.write_text("mine\n", encoding="utf-8")
        text = "# Plan\n\nstep one\n"
        code, res, hdrs = self.page("/term/team-t/Saturn/prompt", {"text": text, "version": EMPTY, "path": str(elsewhere)})
        self.assertEqual(code, 200, res)
        self.assertEqual((res["path"], res["text"], res["version"]), (str(self.file), text, _sha(text)))
        self.assertEqual(self.file.read_text(encoding="utf-8"), text)
        self.assertEqual(elsewhere.read_text(encoding="utf-8"), "mine\n")
        self.assertEqual(stat.S_IMODE(self.file.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.file.parent.stat().st_mode), 0o700)
        self.assertEqual(sorted(p.name for p in self.file.parent.iterdir()), ["prompt.md"], "no temporary file is left")
        self.assertNotEqual(hdrs["ETag"], etag)
        # The read after it has the same tag: the card's next look is a 304.
        code, res, again = self.page("/term/team-t/Saturn/prompt")
        self.assertEqual((code, res["text"], again["ETag"]), (200, text, hdrs["ETag"]))

        # The member is the one of the team's record, however the request spells it; each has its own file.
        self.assertEqual(self.page("/term/team-t/SATURN/prompt")[1]["path"], str(self.file))
        self.assertEqual(self.page("/term/team-t/Mars/prompt")[1],
                         {"path": str(self.home / "prompts/team-t/mars/prompt.md"), "size": 0, "truncated": False, "text": "", "version": EMPTY})

        # The file changed since it was read (the owner's own editor): refused, and left as it is.
        self.file.write_text("edited elsewhere\n", encoding="utf-8")
        code, res, _ = self.page("/term/team-t/Saturn/prompt", {"text": "late", "version": _sha(text)})
        self.assertEqual(code, 409, res)
        self.assertEqual(self.file.read_text(encoding="utf-8"), "edited elsewhere\n")
        # Emptied, as Insert does: the file stays, with no text.
        code, res, _ = self.page("/term/team-t/Saturn/prompt", {"text": "", "version": _sha("edited elsewhere\n")})
        self.assertEqual((code, res["version"], self.file.read_bytes()), (200, EMPTY, b""))

    def test_token_origin_and_member_checks(self) -> None:
        body = {"text": "x", "version": EMPTY}
        # The page's token on both, as for a file; a request from another site is refused.
        self.assertEqual(self.page("/term/team-t/Saturn/prompt", token=None)[0], 403)
        self.assertEqual(self.page("/term/team-t/Saturn/prompt", body, token="wrong")[0], 403)
        self.assertEqual(self.page("/term/team-t/Saturn/prompt", body, headers={"Origin": "http://evil.example"})[0], 403)
        # The bridge's token on the bridge itself.
        self.assertEqual(self.direct("/prompt/Saturn", bearer=None)[0], 403)
        self.assertEqual(self.direct("/prompt/Saturn", {**body, "as": "owner"}, bearer="nope")[0], 403)
        self.assertEqual(self.direct("/prompt/Saturn")[0], 200)
        # Only a member of the team has a prompt file; a name is no path.
        self.assertEqual(self.page("/term/team-t/Nobody/prompt")[0], 400)
        self.assertEqual(self.page("/term/team-t/Nobody/prompt", body)[0], 400)
        for name in ("..", "Saturn%2F..", "Saturn/..", ".hidden"):
            self.assertEqual(self.page(f"/term/team-t/{name}/prompt")[0], 404, name)
            self.assertEqual(self.direct(f"/prompt/{name}")[0], 404, name)
            self.assertEqual(self.direct(f"/prompt/{name}", {**body, "as": "owner"})[0], 404, name)
        # A write names who wrote it, and has a version.
        self.assertEqual(self.direct("/prompt/Saturn", body)[0], 400)
        self.assertEqual(self.direct("/prompt/Saturn", {"text": "x", "as": "owner"})[0], 400)
        self.assertEqual(self.direct("/prompt/Saturn", {"text": 3, "version": EMPTY, "as": "owner"})[0], 400)
        self.assertFalse((self.home / "prompts").exists(), "a refused request writes nothing")

    def test_size_cap(self) -> None:
        fits = "a" * PROMPT_MAX
        code, res, _ = self.page("/term/team-t/Saturn/prompt", {"text": fits, "version": EMPTY})
        self.assertEqual((code, res.get("size")), (200, PROMPT_MAX))
        code, res, _ = self.page("/term/team-t/Saturn/prompt", {"text": fits + "b", "version": _sha(fits)})
        self.assertEqual(code, 400, res)
        self.assertIn("256 KiB", res["error"])
        self.assertEqual(self.file.stat().st_size, PROMPT_MAX)
        # A file that another program made larger, or that is no text, is not shown.
        self.file.write_text(fits + "b", encoding="utf-8")
        code, res, _ = self.page("/term/team-t/Saturn/prompt")
        self.assertEqual(code, 400, res)
        self.assertIn("256 KiB", res["error"])
        self.file.write_bytes(b"\0binary")
        self.assertEqual(self.page("/term/team-t/Saturn/prompt")[0], 400)
        self.assertEqual(self.page("/term/team-t/Saturn/prompt", {"text": "x\0y", "version": EMPTY})[0], 400)

    def test_a_link_cannot_lead_out_of_the_directory(self) -> None:
        outside = self.tmp / "outside"
        outside.mkdir()
        secret = outside / "secret.md"
        secret.write_text("secret\n", encoding="utf-8")
        # The file is a link: neither read nor written through.
        self.file.parent.mkdir(parents=True)
        self.file.symlink_to(secret)
        code, res, _ = self.page("/term/team-t/Saturn/prompt")
        self.assertEqual(code, 400, res)
        self.assertNotIn("secret\n", json.dumps(res))
        code, res, _ = self.page("/term/team-t/Saturn/prompt", {"text": "x", "version": _sha("secret\n")})
        self.assertEqual(code, 400, res)
        self.assertEqual(secret.read_text(encoding="utf-8"), "secret\n")
        self.assertTrue(self.file.is_symlink())
        # The member's directory, or one above it, is a link: the same.
        self.file.unlink()
        self.file.parent.rmdir()
        for link in (self.file.parent, self.home / "prompts" / "team-t"):
            (outside / "prompt.md").write_text("secret\n", encoding="utf-8")
            if link.exists():
                link.rmdir()
            link.symlink_to(outside, target_is_directory=True)
            code, res, _ = self.page("/term/team-t/Saturn/prompt")
            self.assertEqual(code, 400, res)
            self.assertNotIn("secret\n", json.dumps(res))
            for version in (EMPTY, _sha("secret\n")):
                self.assertEqual(self.page("/term/team-t/Saturn/prompt", {"text": "x", "version": version})[0], 400)
            self.assertEqual(sorted(p.name for p in outside.iterdir()), ["prompt.md", "secret.md"])
            self.assertEqual((outside / "prompt.md").read_text(encoding="utf-8"), "secret\n")
            link.unlink()


class TestPromptFileWithoutOwner(_PromptCase):
    web_as = ""

    def test_without_web_as_the_page_writes_no_file(self) -> None:
        code, res, _ = self.page("/term/team-t/Saturn/prompt")
        self.assertEqual(code, 200, res)
        self.assertNotIn("version", res)
        self.assertIn("[web] as", res["edit_error"])
        code, res, _ = self.page("/term/team-t/Saturn/prompt", {"text": "x", "version": EMPTY})
        self.assertEqual(code, 400, res)
        self.assertIn("[web] as", res["error"])
        self.assertFalse((self.home / "prompts").exists())


if __name__ == "__main__":
    unittest.main()
