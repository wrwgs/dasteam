# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Cross-machine file links, host-level confined file bridge, dashboard proxy, and live file card."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon import roles, serve
from dasteam.daemon.server import start_daemon
from dasteam.managed.bridge import FILE_MAX, RAW_CSP, RAW_MAX, Bridge, HostBridge, make_server
from dasteam.platform import singleton
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
PNG_1X1 = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\x0bIDATx\x9cc`\x00\x00"
    b"\x00\x02\x00\x01\xe2!\xbc3\x00\x00\x00\x00IEND\xaeB`\x82"
)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_until(check, timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


class TestFileLinksHelper(unittest.TestCase):
    def test_format_and_parse_file_ref_and_url(self) -> None:
        from dasteam.file_links import (
            MACHINE_RE,
            dashboard_base_url,
            format_file_ref,
            format_file_url,
            machine_name,
            parse_file_hash,
            parse_file_ref,
        )

        self.assertIsNotNone(MACHINE_RE.fullmatch("allegro"))
        self.assertIsNotNone(MACHINE_RE.fullmatch("box-1.local_2"))
        self.assertIsNone(MACHINE_RE.fullmatch("-bad"))
        self.assertIsNone(MACHINE_RE.fullmatch("bad/name"))

        self.assertEqual(format_file_ref("allegro", "/tmp/a.md"), "allegro:/tmp/a.md")
        self.assertEqual(format_file_ref("allegro", "/tmp/a.md", 42), "allegro:/tmp/a.md#L42")
        self.assertEqual(parse_file_ref("allegro:/tmp/a.md"), ("allegro", "/tmp/a.md", None))
        self.assertEqual(parse_file_ref("allegro:/tmp/a.md#L42"), ("allegro", "/tmp/a.md", 42))

        for bad in (
            "",
            "https://example.com/a",
            "http://example.com/a",
            "file:///tmp/a.md",
            "mailto:user@example.com",
            "allegro:relative/path.md",
            "allegro://double/slash",
            "allegro:/tmp/a.md#L0",
            "allegro:/tmp/a.md#L-5",
            "allegro:/tmp/a.md#heading",
            "allegro:/tmp/a\x00b.md",
            "-bad:/tmp/a.md",
            "12:34",
        ):
            with self.subTest(bad=bad):
                self.assertIsNone(parse_file_ref(bad))

        for bad_args in (
            ("-bad", "/tmp/a.md", None),
            ("allegro", "rel/a.md", None),
            ("allegro", "//a.md", None),
            ("allegro", "/tmp/a.md", 0),
            ("allegro", "/tmp/a.md", True),
        ):
            with self.subTest(bad_args=bad_args):
                with self.assertRaises(ValueError):
                    format_file_ref(*bad_args)

        url = format_file_url("https://dash.example.ts.net/", "allegro", "/tmp/my file #1?x%2.md", 17)
        self.assertEqual(
            url,
            "https://dash.example.ts.net/#file=allegro:/tmp/my%20file%20%231%3Fx%252.md#L17",
        )
        frag = url.split("#", 1)[1]
        self.assertEqual(parse_file_hash("#" + frag), ("allegro", "/tmp/my file #1?x%2.md", 17))
        self.assertEqual(parse_file_hash(frag), ("allegro", "/tmp/my file #1?x%2.md", 17))
        self.assertIsNone(parse_file_hash("#other=allegro:/tmp/a.md"))
        self.assertIsNone(parse_file_hash("#file=http://example.com/a"))
        self.assertIsNone(parse_file_hash("#file=allegro:/tmp/a.md#L0"))

        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "config.toml").write_text(
                '[machine]\nname = "build-01"\n[web]\nurl = "https://dash.ts.net/"\nlisten = "127.0.0.1:9999"\n',
                encoding="utf-8",
            )
            cfg = load_config(home=home, allow_unsafe_fs=True)
            self.assertEqual(machine_name(cfg), "build-01")
            self.assertEqual(dashboard_base_url(cfg), "https://dash.ts.net")

            (home / "config.toml").write_text('[web]\nlisten = "127.0.0.1:9876"\n', encoding="utf-8")
            cfg2 = load_config(home=home, allow_unsafe_fs=True)
            self.assertEqual(dashboard_base_url(cfg2), "http://localhost:9876")


class TestFilesConfig(unittest.TestCase):
    def test_files_and_web_url_config_validation(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "config.toml").write_text(
                '[files]\nenabled = true\nlisten = "127.0.0.1:8768"\nroots = ["/tmp/docs", "~/notes"]\n'
                '[web]\nurl = "https://box.tailnet.ts.net"\n',
                encoding="utf-8",
            )
            cfg = load_config(home=home, allow_unsafe_fs=True)
            self.assertEqual(cfg.files["roots"], ["/tmp/docs", "~/notes"])
            self.assertEqual(cfg.files["enabled"], True)
            self.assertEqual(cfg.web["url"], "https://box.tailnet.ts.net")

            for bad_toml in (
                '[files]\nroots = "/tmp/not-a-list"\n',
                '[files]\nroots = [""]\n',
                '[files]\nroots = [123]\n',
                '[files]\nenabled = "yes"\n',
                '[web]\nurl = 123\n',
                '[web]\nurl = "ftp://bad.example"\n',
            ):
                with self.subTest(bad_toml=bad_toml):
                    (home / "config.toml").write_text(bad_toml, encoding="utf-8")
                    with self.assertRaises(ValueError):
                        load_config(home=home, allow_unsafe_fs=True)


class TestCrossMachineFileBridgeAndProxy(unittest.TestCase):
    """End-to-end cross-machine file serving across two separate homes/machines via a shared store."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()

        self.store_home = self.root / "store-home"
        self.home_a = self.root / "machine-a-home"
        self.home_b = self.root / "machine-b-home"
        self.home_w = self.root / "worker-w-home"
        for p in (self.store_home, self.home_a, self.home_b, self.home_w):
            p.mkdir()

        # Directories on Machine A:
        self.member_cwd = self.root / "member-cwd"
        self.scratch_dir = self.root / "scratch-a"
        self.checkouts_dir = self.root / "checkouts-a"
        self.extra_root = self.root / "extra-root"
        self.outside_dir = self.root / "outside-secret"
        for p in (self.member_cwd, self.scratch_dir, self.checkouts_dir, self.extra_root, self.outside_dir):
            p.mkdir()

        (self.member_cwd / "plan.md").write_text("# Plan v1\n\nline 2\n", encoding="utf-8")
        (self.member_cwd / "sibling.md").write_text("# Sibling\n\nline two\n", encoding="utf-8")
        (self.member_cwd / "sub").mkdir()
        (self.member_cwd / "sub" / "other.md").write_text("from sub dir\n", encoding="utf-8")
        (self.member_cwd / "shot.png").write_bytes(PNG_1X1)
        (self.member_cwd / "bin.dat").write_bytes(b"\x00\x01\x02binary")
        (self.scratch_dir / "notes.txt").write_text("scratch notes\n", encoding="utf-8")
        (self.checkouts_dir / "build.log").write_text("build ok\n", encoding="utf-8")
        (self.extra_root / "extra.md").write_text("from extra root\n", encoding="utf-8")
        (self.outside_dir / "secret.txt").write_text("top secret\n", encoding="utf-8")
        (self.member_cwd / "escape-link.txt").symlink_to(self.outside_dir / "secret.txt")
        (self.member_cwd / "broken-escape.txt").symlink_to(self.outside_dir / "does-not-exist.txt")

        # Shared store daemon:
        self.store_srv, _ = start_daemon(
            load_config(home=self.store_home, allow_unsafe_fs=True),
            host="127.0.0.1",
            port=0,
            token="store-tok",
        )
        self.store_thread = threading.Thread(
            target=self.store_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.store_thread.start()
        self.addCleanup(self._stop_server, self.store_srv, self.store_thread)
        self.store_url = f"http://127.0.0.1:{self.store_srv.server_address[1]}"

        # Machine A config (managed team host):
        self.cfg_a_path = self.home_a / "config.toml"
        self.cfg_a_path.write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            f'[machine]\nname = "machine-a"\ncheckouts = "{self.checkouts_dir}"\n'
            f'[scratch]\nroot = "{self.scratch_dir}"\n',
            encoding="utf-8",
        )
        self.cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        self.store_a = RemoteStore(self.cfg_a, self.store_url)

        # Register managed team + local member on machine-a:
        self.store_a.create_topic(name="alpha")
        self.store_a.create_managed_team(
            host="machine-a", topic="alpha", socket="dasteam-test-a", bridge_token="bridge-a-tok"
        )
        self.store_a.add_managed_member(
            topic="alpha", name="Ada", cli="claude", role="developer", cwd=str(self.member_cwd)
        )

        # Start Machine A's managed bridge (with host="machine-a"):
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "machine-a"}):
            self.bridge_a = Bridge(self.store_a, self.cfg_a)
            self.bridge_a_srv = make_server(self.bridge_a, "127.0.0.1:0")
        self.bridge_a_thread = threading.Thread(
            target=self.bridge_a_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.bridge_a_thread.start()
        self.addCleanup(self._stop_server, self.bridge_a_srv, self.bridge_a_thread)

        # Machine B config (dashboard host, completely separate home & machine name):
        (self.home_b / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            '[machine]\nname = "machine-b"\n[web]\nlisten = "127.0.0.1:0"\n',
            encoding="utf-8",
        )
        self.cfg_b = load_config(home=self.home_b, allow_unsafe_fs=True)
        self.store_b = RemoteStore(self.cfg_b, self.store_url)
        self.dash_b = Dashboard(self.store_b, self.cfg_b, interval_s=0.5)
        self.dash_srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash_b, LOCAL_HOSTS))
        self.dash_srv.daemon_threads = True
        self.dash_port = self.dash_srv.server_address[1]
        self.dash_thread = threading.Thread(
            target=self.dash_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.dash_thread.start()
        self.addCleanup(self._stop_server, self.dash_srv, self.dash_thread)
        self.addCleanup(self.dash_b.close)

    @staticmethod
    def _stop_server(srv: ThreadingHTTPServer, thread: threading.Thread) -> None:
        if thread.is_alive():
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=5.0)

    def dash_get(
        self, path: str, *, headers: dict[str, str] | None = None, with_token: bool = True
    ) -> tuple[int, http.client.HTTPMessage, bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.dash_port, timeout=5)
        hdrs = {"Host": f"localhost:{self.dash_port}"}
        if with_token:
            hdrs["X-Dasteam-Token"] = self.dash_b.token
        if headers:
            hdrs.update(headers)
        try:
            conn.request("GET", path, headers=hdrs)
            resp = conn.getresponse()
            return resp.status, resp.headers, resp.read()
        finally:
            conn.close()

    def test_a_relative_link_opens_the_copy_the_members_tool_calls_name(self) -> None:
        """The owner's case, page to disk: the member's directory has no such file, its tool calls
        before the message name one copy, and another member's newer copy is not opened."""
        rel = "examples/slab/lib.proof.lean"
        meant, newer = self.root / "state" / "main" / rel, self.scratch_dir / "Bob-slab" / "repo" / rel
        for path, text in ((meant, "meant\n"), (newer, "newer\n")):
            path.parent.mkdir(parents=True)
            path.write_text(text, encoding="utf-8")
        os.utime(meant, (1_700_000_000, 1_700_000_000))
        transcript = self.root / "claude" / "projects" / "p" / "s1.jsonl"
        transcript.parent.mkdir(parents=True)
        transcript.write_text(json.dumps({
            "type": "assistant", "timestamp": "2026-12-28T10:00:00Z", "cwd": str(self.member_cwd), "message": {"content": [
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": f"wc -l {meant}"}}]},
        }) + "\n", encoding="utf-8")
        said = 1_798_452_060  # 2026-12-28T10:01:00Z
        with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(self.root / "claude")}), \
                mock.patch.object(self.store_a, "get_session", return_value={"session_id": "s1", "transcript_path": None}):
            code, _, body = self.dash_get("/term/alpha/Ada/file?" + urllib.parse.urlencode({"path": rel, "as_of": said}))
            self.assertEqual((code, json.loads(body).get("path"), json.loads(body).get("text")), (200, str(meant), "meant\n"))
            code, _, body = self.dash_get("/term/alpha/Ada/list?" + urllib.parse.urlencode({"path": "examples/slab", "as_of": "now"}))
            self.assertEqual((code, json.loads(body).get("path")), (200, str(meant.parent)))
            code, _, body = self.dash_get("/term/alpha/Ada/file?" + urllib.parse.urlencode({"path": rel, "as_of": said - 3600}))
            self.assertEqual(code, 404)
            self.assertIn(f"cannot tell which copy of {rel} is meant", json.loads(body)["error"])

    def test_cross_machine_read_allowed_roots_and_raw_image(self) -> None:
        # 1. Read from member cwd, scratch_root, and machine.checkouts on machine-a via dashboard on machine-b:
        for file_path, expected in (
            (self.member_cwd / "plan.md", "# Plan v1\n\nline 2\n"),
            (self.scratch_dir / "notes.txt", "scratch notes\n"),
            (self.checkouts_dir / "build.log", "build ok\n"),
        ):
            q = urllib.parse.urlencode({"path": str(file_path)})
            code, hdrs, body = self.dash_get(f"/file/machine-a?{q}")
            self.assertEqual(code, 200, (file_path, body))
            data = json.loads(body)
            self.assertEqual(data["text"], expected)
            self.assertEqual(data["path"], str(file_path))
            self.assertIn("edit_error", data)
            self.assertNotIn("version", data)
            self.assertTrue(hdrs.get("ETag"))

        # 2. Raw image read via ?token= (as <img src> sends it):
        q = urllib.parse.urlencode({"path": str(self.member_cwd / "shot.png"), "token": self.dash_b.token})
        code, hdrs, body = self.dash_get(f"/raw/machine-a?{q}", with_token=False)
        self.assertEqual(code, 200)
        self.assertEqual(body, PNG_1X1)
        self.assertEqual(hdrs.get("Content-Type"), "image/png")
        self.assertEqual(hdrs.get("X-Content-Type-Options"), "nosniff")
        self.assertEqual(hdrs.get("Content-Security-Policy"), RAW_CSP)

        # The image's ETag and path; a 304 without a body while it is unchanged, on both routes:
        for route, asked in (("raw/machine-a", str(self.member_cwd / "shot.png")), ("term/alpha/Ada/raw", "shot.png")):
            with self.subTest(route=route):
                self.member_cwd.joinpath("shot.png").write_bytes(PNG_1X1)
                q = urllib.parse.urlencode({"path": asked})
                code, hdrs, body = self.dash_get(f"/{route}?{q}")
                self.assertEqual((code, body), (200, PNG_1X1))
                self.assertEqual(urllib.parse.unquote(hdrs["X-File-Path"]), str(self.member_cwd / "shot.png"))
                same = {"If-None-Match": hdrs["ETag"]}
                self.assertEqual(self.dash_get(f"/{route}?{q}", headers=same)[::2], (304, b""))
                self.member_cwd.joinpath("shot.png").write_bytes(PNG_1X1 + b"x")
                self.assertEqual(self.dash_get(f"/{route}?{q}", headers=same)[::2], (200, PNG_1X1 + b"x"))
        # Refused with a reason: outside the read roots, and too large.
        (self.outside_dir / "no.png").write_bytes(PNG_1X1)
        with open(self.member_cwd / "big.png", "wb") as f:
            f.truncate(RAW_MAX + 1)
        for path, want, why in ((self.outside_dir / "no.png", 403, "outside the allowed read roots"),
                                (self.member_cwd / "big.png", 400, "larger than 10 MiB")):
            code, _, body = self.dash_get(f"/raw/machine-a?{urllib.parse.urlencode({'path': str(path)})}")
            self.assertEqual(code, want)
            self.assertIn(why, json.loads(body)["error"])

        # 3. Missing/wrong dashboard token is rejected with 403:
        q = urllib.parse.urlencode({"path": str(self.member_cwd / "plan.md")})
        code, _, _ = self.dash_get(f"/file/machine-a?{q}", with_token=False)
        self.assertEqual(code, 403)

    def test_terminal_file_and_raw_report_in_read_root(self) -> None:
        outside_txt = self.outside_dir / "outside.txt"
        outside_txt.write_text("outside text\n", encoding="utf-8")
        outside_png = self.outside_dir / "outside.png"
        outside_png.write_bytes(PNG_1X1)
        inside_png = self.member_cwd / "shot.png"
        inside_png.write_bytes(PNG_1X1)

        # Text files via /term/alpha/Ada/file:
        q_in = urllib.parse.urlencode({"path": "plan.md"})
        code, _, body = self.dash_get(f"/term/alpha/Ada/file?{q_in}")
        self.assertEqual(code, 200, body)
        self.assertIs(json.loads(body).get("in_read_root"), True)

        q_out = urllib.parse.urlencode({"path": str(outside_txt)})
        code, _, body = self.dash_get(f"/term/alpha/Ada/file?{q_out}")
        self.assertEqual(code, 200, body)
        self.assertIs(json.loads(body).get("in_read_root"), False)

        # Images via /term/alpha/Ada/raw:
        q_img_in = urllib.parse.urlencode({"path": "shot.png"})
        code, hdrs, _ = self.dash_get(f"/term/alpha/Ada/raw?{q_img_in}")
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("X-File-In-Read-Root"), "1")

        q_img_out = urllib.parse.urlencode({"path": str(outside_png)})
        code, hdrs, _ = self.dash_get(f"/term/alpha/Ada/raw?{q_img_out}")
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("X-File-In-Read-Root"), "0")

    def test_live_etag_304_and_200_on_disk_change(self) -> None:
        target = self.member_cwd / "plan.md"
        q = urllib.parse.urlencode({"path": str(target)})
        code1, hdrs1, body1 = self.dash_get(f"/file/machine-a?{q}")
        self.assertEqual(code1, 200)
        etag1 = hdrs1.get("ETag")
        self.assertTrue(etag1)
        self.assertEqual(json.loads(body1)["text"], "# Plan v1\n\nline 2\n")

        # Unchanged -> 304 with empty body and same ETag:
        code2, hdrs2, body2 = self.dash_get(f"/file/machine-a?{q}", headers={"If-None-Match": etag1})
        self.assertEqual(code2, 304)
        self.assertEqual(body2, b"")
        self.assertEqual(hdrs2.get("ETag"), etag1)

        # Change on disk -> 200 with new ETag and updated text:
        target.write_text("# Plan v2\n\nupdated!\n", encoding="utf-8")
        code3, hdrs3, body3 = self.dash_get(f"/file/machine-a?{q}", headers={"If-None-Match": etag1})
        self.assertEqual(code3, 200)
        etag3 = hdrs3.get("ETag")
        self.assertTrue(etag3)
        self.assertNotEqual(etag3, etag1)
        self.assertEqual(json.loads(body3)["text"], "# Plan v2\n\nupdated!\n")

        # Same-size edit with identical mtime still changes content-hashed ETag -> 200 (never false 304):
        st3 = target.stat()
        target.write_text("# Plan v3\n\nupdated!\n", encoding="utf-8")
        os.utime(target, ns=(st3.st_atime_ns, st3.st_mtime_ns))
        self.assertEqual(target.stat().st_size, st3.st_size)
        code4, hdrs4, body4 = self.dash_get(f"/file/machine-a?{q}", headers={"If-None-Match": etag3})
        self.assertEqual(code4, 200)
        etag4 = hdrs4.get("ETag")
        self.assertTrue(etag4)
        self.assertNotEqual(etag4, etag3)
        self.assertEqual(json.loads(body4)["text"], "# Plan v3\n\nupdated!\n")

    def test_out_of_scope_symlink_escape_refused_and_files_roots_allows(self) -> None:
        # Outside allowed roots, symlink escape, non-existent outside root, broken symlink escaping root -> 403 naming [files] roots:
        for blocked in (
            self.outside_dir / "secret.txt",
            self.member_cwd / "escape-link.txt",
            self.outside_dir / "missing.txt",
            self.member_cwd / "broken-escape.txt",
            self.extra_root / "extra.md",
        ):
            with self.subTest(blocked=blocked):
                q = urllib.parse.urlencode({"path": str(blocked)})
                code, _, body = self.dash_get(f"/file/machine-a?{q}")
                self.assertEqual(code, 403, body)
                err = json.loads(body)["error"]
                self.assertIn("[files] roots", err)

        # Non-existent path INSIDE an allowed root -> 404 (not 403):
        q_missing = urllib.parse.urlencode({"path": str(self.member_cwd / "no-such.txt")})
        code, _, _ = self.dash_get(f"/file/machine-a?{q_missing}")
        self.assertEqual(code, 404)

        # Relative path, root directory itself, binary file -> 400:
        for bad_req in ("relative.txt", str(self.member_cwd), str(self.member_cwd / "bin.dat")):
            q_bad = urllib.parse.urlencode({"path": bad_req})
            code, _, _ = self.dash_get(f"/file/machine-a?{q_bad}")
            self.assertEqual(code, 400, bad_req)

        # Existing /file/<NAME> on managed bridge still keeps its existing behavior unchanged (can read outside roots):
        res = self.bridge_a.file("Ada", str(self.outside_dir / "secret.txt"))
        self.assertEqual(res["text"], "top secret\n")

        # Add extra_root to [files] roots and reload config -> now allowed (200):
        self.cfg_a_path.write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            f'[machine]\nname = "machine-a"\ncheckouts = "{self.checkouts_dir}"\n'
            f'[scratch]\nroot = "{self.scratch_dir}"\n'
            f'[files]\nroots = ["{self.extra_root}"]\n',
            encoding="utf-8",
        )
        os.utime(self.cfg_a_path, (time.time() + 5, time.time() + 5))
        self.bridge_a.reload_config()
        q_extra = urllib.parse.urlencode({"path": str(self.extra_root / "extra.md")})
        code, _, body = self.dash_get(f"/file/machine-a?{q_extra}")
        self.assertEqual(code, 200, body)
        self.assertEqual(json.loads(body)["text"], "from extra root\n")

    def test_directory_listing_stays_inside_the_read_roots(self) -> None:
        def listing(path: Path | str, **kw: bool) -> tuple[int, dict]:
            code, _, body = self.dash_get("/list/machine-a?" + urllib.parse.urlencode({"path": str(path)}), **kw)
            return code, json.loads(body)

        (self.member_cwd / "in-link").symlink_to(self.member_cwd / "sub")
        (self.member_cwd / "out-dir").symlink_to(self.outside_dir)
        (self.member_cwd / "loop").symlink_to(self.member_cwd / "loop")

        # A read root itself: directories first; links out of the roots, broken and looping ones are left out.
        code, res = listing(self.member_cwd)
        self.assertEqual(code, 200, res)
        self.assertEqual((res["path"], res["root"], res["truncated"]), (str(self.member_cwd), str(self.member_cwd), False))
        self.assertEqual([(e["name"], e["dir"]) for e in res["entries"]],
                         [("in-link", True), ("sub", True), ("bin.dat", False), ("plan.md", False),
                          ("shot.png", False), ("sibling.md", False)])
        self.assertEqual(res["entries"][2]["size"], 9)

        # A directory below it, also through a link, answers its real path; what it lists opens.
        for path in (self.member_cwd / "sub", self.member_cwd / "in-link"):
            code, res = listing(path)
            self.assertEqual((code, res["path"], [e["name"] for e in res["entries"]]),
                             (200, str(self.member_cwd / "sub"), ["other.md"]))
        code, _, _ = self.dash_get("/file/machine-a?" + urllib.parse.urlencode({"path": res["path"] + "/other.md"}))
        self.assertEqual(code, 200)

        # Outside the roots: refused, however it is named, and whether or not it exists.
        for blocked in (self.outside_dir, self.root, "/", self.member_cwd / "out-dir", self.outside_dir / "missing",
                        f"{self.member_cwd}/../{self.outside_dir.name}", f"{self.member_cwd}/.."):
            with self.subTest(blocked=str(blocked)):
                code, res = listing(blocked)
                self.assertEqual(code, 403, res)
                self.assertIn("[files] roots", res["error"])
                self.assertNotIn("entries", res)

        self.assertEqual(listing(self.member_cwd / "plan.md")[0], 400)
        self.assertEqual(listing("relative")[0], 400)
        self.assertEqual(listing(self.member_cwd / "missing")[0], 404)

        # The page's token at the dashboard, and the bridge's own token at the bridge.
        self.assertEqual(listing(self.member_cwd, with_token=False)[0], 403)
        conn = http.client.HTTPConnection("127.0.0.1", self.bridge_a_srv.server_address[1], timeout=5)
        try:
            conn.request("GET", "/host/list?" + urllib.parse.urlencode({"path": str(self.member_cwd)}),
                         headers={"Authorization": "Bearer wrong"})
            self.assertEqual(conn.getresponse().status, 403)
        finally:
            conn.close()

    def dash_save(self, machine: str, path: Path, text: str, version: str) -> tuple[int, http.client.HTTPMessage, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.dash_port, timeout=5)
        try:
            conn.request("POST", f"/file/{machine}", body=json.dumps({"path": str(path), "text": text, "version": version}),
                         headers={"Host": f"localhost:{self.dash_port}", "X-Dasteam-Token": self.dash_b.token})
            resp = conn.getresponse()
            return resp.status, resp.headers, json.loads(resp.read())
        finally:
            conn.close()

    def dash_file(self, machine: str, path: Path) -> tuple[http.client.HTTPMessage, dict]:
        code, hdrs, body = self.dash_get(f"/file/{machine}?{urllib.parse.urlencode({'path': str(path)})}")
        self.assertEqual(code, 200, body)
        return hdrs, json.loads(body)

    def check_edit_and_stale_save(self, machine: str, target: Path) -> None:
        """An edit from the dashboard on machine-b is on `machine`'s disk; one of an old version is refused."""
        _, read = self.dash_file(machine, target)
        self.assertNotIn("edit_error", read)
        code, hdrs, saved = self.dash_save(machine, target, "edited on b\n", read["version"])
        self.assertEqual(code, 200, saved)
        self.assertEqual(target.read_text(encoding="utf-8"), "edited on b\n")
        # The card polls on with the save's ETag and version.
        now, again = self.dash_file(machine, target)
        self.assertEqual((now["ETag"], again["version"]), (hdrs["ETag"], saved["version"]))

        target.write_text("changed meanwhile\n", encoding="utf-8")
        code, _, err = self.dash_save(machine, target, "stale\n", saved["version"])
        self.assertEqual(code, 409, err)
        self.assertIn("changed since it was read", err["error"])
        self.assertEqual(target.read_text(encoding="utf-8"), "changed meanwhile\n")
        self.assertEqual([p.name for p in target.parent.iterdir() if p.name.startswith(".dasteam-save-")], [])

    def test_edit_and_save_through_machine_link(self) -> None:
        nested = self.extra_root / "checkouts"
        nested.mkdir()
        (nested / "tree.txt").write_text("queue tree\n", encoding="utf-8")
        config = (
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            f'[scratch]\nroot = "{self.scratch_dir}"\n[files]\nroots = ["{self.extra_root}"]\n'
            '[machine]\nname = "machine-a"\ncheckouts = '
        )

        def configure(checkouts: Path, ahead: int) -> None:
            self.cfg_a_path.write_text(f'{config}"{checkouts}"\n', encoding="utf-8")
            os.utime(self.cfg_a_path, (time.time() + ahead, time.time() + ahead))
            self.bridge_a.reload_config()

        configure(self.checkouts_dir, 5)
        extra, log = self.extra_root / "extra.md", self.checkouts_dir / "build.log"

        # Without `[web] as` nobody edits, and setting it reaches a card that polls with its old ETag.
        hdrs, ro = self.dash_file("machine-a", extra)
        self.assertNotIn("version", ro)
        self.assertIn("[web] as", ro["edit_error"])
        self.dash_b.ui["as"] = "Owner"
        q = urllib.parse.urlencode({"path": str(extra)})
        code, _, _ = self.dash_get(f"/file/machine-a?{q}", headers={"If-None-Match": hdrs["ETag"]})
        self.assertEqual(code, 200)

        for target in (extra, self.member_cwd / "plan.md", self.scratch_dir / "notes.txt"):
            with self.subTest(target=target):
                self.check_edit_and_stale_save("machine-a", target)

        def refused(path: Path, status: int, reason: str) -> None:
            version = hashlib.sha256(path.read_bytes()).hexdigest()
            before = path.read_bytes()
            code, _, err = self.dash_save("machine-a", path, "no\n", version)
            self.assertEqual(code, status, err)
            self.assertIn(reason, err["error"])
            self.assertEqual(path.read_bytes(), before)

        # A checkout offers no edit and takes no save, also inside a [files] root.
        _, shown = self.dash_file("machine-a", log)
        self.assertNotIn("version", shown)
        self.assertIn("checkouts", shown["edit_error"])
        refused(log, 400, "checkouts")
        configure(nested, 10)
        _, shown = self.dash_file("machine-a", nested / "tree.txt")
        self.assertNotIn("version", shown)
        refused(nested / "tree.txt", 400, "checkouts")

        # Outside the read roots, and through a symlink inside them, nothing is written.
        refused(self.outside_dir / "secret.txt", 403, "[files] roots")
        refused(self.member_cwd / "escape-link.txt", 403, "[files] roots")
        link = self.extra_root / "link.md"
        link.symlink_to(extra)
        refused(link, 400, "symlink")
        self.assertTrue(link.is_symlink())

        # Too large and non-text files offer no edit.
        for name, data in (("large.txt", b"x" * (FILE_MAX + 1)), ("latin.txt", b"caf\xe9\n")):
            (self.extra_root / name).write_bytes(data)
            _, shown = self.dash_file("machine-a", self.extra_root / name)
            self.assertNotIn("version", shown)
            self.assertTrue(shown["edit_error"])

        # The bridge itself takes a save only with its token.
        conn = http.client.HTTPConnection("127.0.0.1", self.bridge_a_srv.server_address[1], timeout=5)
        try:
            conn.request("POST", "/host/file", body="{}", headers={"Authorization": "Bearer wrong"})
            self.assertEqual(conn.getresponse().status, 403)
        finally:
            conn.close()

    def test_file_only_bridge_in_dasteam_serve_without_managed_team_or_tmux(self) -> None:
        # Worker machine with NO managed team: `dasteam serve` runs the `files` inner role (never touches tmux).
        worker_root = self.root / "worker-files"
        worker_root.mkdir()
        (worker_root / "report.md").write_text("# Worker report\n", encoding="utf-8")
        worker_port = free_port()
        (self.home_w / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            f'[machine]\nname = "worker-w"\n'
            f'[web]\nenabled = false\n'
            f'[files]\nlisten = "127.0.0.1:{worker_port}"\nroots = ["{worker_root}"]\n',
            encoding="utf-8",
        )
        cfg_w = load_config(home=self.home_w, allow_unsafe_fs=True)

        stop = threading.Event()
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "worker-w"}), \
             mock.patch.object(serve, "POLL_S", 0.05), \
             mock.patch("dasteam.managed.tmux.Tmux.running", side_effect=AssertionError("file-only must never touch tmux")), \
             mock.patch("dasteam.managed.tmux.Tmux.panes", side_effect=AssertionError("file-only must never touch tmux")):
            t = threading.Thread(
                target=serve.serve,
                args=(cfg_w,),
                kwargs={"stop": stop, "roles": [roles.ROLES["files"]]},
                daemon=True,
            )
            t.start()
            self.addCleanup(lambda: (stop.set(), t.join(timeout=10.0)))

            # Wait until bridge:worker-w is registered in the shared store:
            self.assertTrue(
                wait_until(
                    lambda: any(
                        s.get("name") == "bridge:worker-w" and s.get("url")
                        for s in self.store_b.current_services(prefix="bridge:worker-w")
                    )
                )
            )
            [svc] = [s for s in self.store_b.current_services(prefix="bridge:worker-w") if s.get("name") == "bridge:worker-w"]
            self.assertFalse(svc["managed"])

            # Dashboard on machine-b reads the worker's file through worker-w's file-only bridge:
            q = urllib.parse.urlencode({"path": str(worker_root / "report.md")})
            code, _, body = self.dash_get(f"/file/worker-w?{q}")
            self.assertEqual(code, 200, body)
            self.assertEqual(json.loads(body)["text"], "# Worker report\n")
            self.dash_b.ui["as"] = "Owner"
            self.check_edit_and_stale_save("worker-w", worker_root / "report.md")

            # Direct managed route on file-only bridge returns 503:
            conn = http.client.HTTPConnection("127.0.0.1", worker_port, timeout=5)
            try:
                conn.request("GET", "/dirs", headers={"Authorization": f"Bearer {svc['token']}"})
                r = conn.getresponse()
                err_body = json.loads(r.read())
                self.assertEqual(r.status, 503)
                self.assertIn("no managed team", err_body["error"])
            finally:
                conn.close()

            # Stopping `serve` clears the service so machine-b immediately sees worker-w as offline (503):
            stop.set()
            t.join(timeout=10.0)
            self.assertFalse(t.is_alive())
            self.assertIsNone(singleton.holder(roles.Control(cfg_w, "default").lock_path("files")))

        code_off, _, body_off = self.dash_get(f"/file/worker-w?{q}")
        self.assertEqual(code_off, 503, body_off)
        self.assertIn("offline", json.loads(body_off)["error"].lower())

    def test_offline_machine_returns_clear_error(self) -> None:
        q = urllib.parse.urlencode({"path": "/tmp/any.txt"})
        code, _, body = self.dash_get(f"/file/offline-box?{q}")
        self.assertEqual(code, 503, body)
        err = json.loads(body)["error"]
        self.assertIn("offline-box", err)
        self.assertIn("offline", err.lower())

        # Registered service pointing at an unreachable closed port also returns clear 503:
        dead_port = free_port()
        self.store_b.report_service(
            name="bridge:dead-box",
            data={"host": "dead-box", "url": f"http://127.0.0.1:{dead_port}", "token": "t", "managed": False},
            fresh_s=300.0,
        )
        code2, _, body2 = self.dash_get(f"/file/dead-box?{q}")
        self.assertEqual(code2, 503, body2)
        err2 = json.loads(body2)["error"]
        self.assertIn("dead-box", err2)
        self.assertIn("offline", err2.lower())

    def test_multi_team_host_bridge_read_roots_and_auth(self) -> None:
        """A HostBridge serving two managed teams publishes bridge:<machine> with its own _file_token,
        collects _host_read_roots across BOTH teams (skipping remote-execution-host members), accepts
        _file_token or any team token on /host/file without ?team=, and keeps team routes isolated."""
        home_m = self.root / "multi-team-home"
        home_m.mkdir()
        cwd_t1 = self.root / "team1-cwd"
        cwd_t2 = self.root / "team2-cwd"
        cwd_remote = self.root / "remote-member-cwd"
        for p in (cwd_t1, cwd_t2, cwd_remote):
            p.mkdir()
        (cwd_t1 / "from-t1.md").write_text("from team one\n", encoding="utf-8")
        (cwd_t2 / "from-t2.md").write_text("from team two\n", encoding="utf-8")
        (cwd_remote / "remote-only.md").write_text("remote member cwd\n", encoding="utf-8")

        (home_m / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "store-tok"\n'
            '[machine]\nname = "multi-host"\n',
            encoding="utf-8",
        )
        cfg_m = load_config(home=home_m, allow_unsafe_fs=True)
        store_m = RemoteStore(cfg_m, self.store_url)
        store_m.create_topic(name="team1")
        store_m.create_topic(name="team2")
        store_m.create_managed_team(
            host="multi-host", topic="team1", socket="dasteam-team1", bridge_token="tok-team1"
        )
        store_m.create_managed_team(
            host="multi-host", topic="team2", socket="dasteam-team2", bridge_token="tok-team2"
        )
        store_m.add_managed_member(
            topic="team1", name="T1Local", cli="claude", role="developer", cwd=str(cwd_t1)
        )
        store_m.add_managed_member(
            topic="team2", name="T2Local", cli="claude", role="developer", cwd=str(cwd_t2)
        )
        store_m.add_managed_member(
            topic="team2", name="T2Remote", cli="claude", role="developer", cwd=str(cwd_remote), host="other-exec-box"
        )

        hb = HostBridge(store_m, cfg_m, host="multi-host")
        srv = make_server(hb, "127.0.0.1:0")
        t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t.start()
        self.addCleanup(self._stop_server, srv, t)
        self.addCleanup(hb.clear_bridge_service)

        # 1. bridge:multi-host is published with HostBridge's dedicated _file_token (distinct from team tokens):
        [svc] = [s for s in self.store_b.current_services(prefix="bridge:multi-host") if s.get("name") == "bridge:multi-host"]
        self.assertEqual(svc["url"], hb.url)
        self.assertEqual(svc["token"], hb._file_token)
        self.assertNotIn(svc["token"], ("tok-team1", "tok-team2"))
        self.assertTrue(svc["managed"])

        # 2. _host_read_roots covers local members from BOTH teams and skips remote-execution-host members:
        roots = hb._host_read_roots()
        self.assertIn(cwd_t1.resolve(), roots)
        self.assertIn(cwd_t2.resolve(), roots)
        self.assertNotIn(cwd_remote.resolve(), roots)

        # 3. Dashboard on machine-b reads files from BOTH teams through bridge:multi-host (no ?team= needed):
        for target, expected in (
            (cwd_t1 / "from-t1.md", "from team one\n"),
            (cwd_t2 / "from-t2.md", "from team two\n"),
        ):
            q = urllib.parse.urlencode({"path": str(target)})
            code, _, body = self.dash_get(f"/file/multi-host?{q}")
            self.assertEqual(code, 200, (target, body))
            self.assertEqual(json.loads(body)["text"], expected)

        # An edit reaches the disk through the host's bridge, too:
        with mock.patch.dict(self.dash_b.ui, {"as": "Owner"}):
            self.check_edit_and_stale_save("multi-host", cwd_t2 / "from-t2.md")

        # Remote-execution-host member's cwd is NOT readable via /host/file:
        q_rem = urllib.parse.urlencode({"path": str(cwd_remote / "remote-only.md")})
        code_rem, _, _ = self.dash_get(f"/file/multi-host?{q_rem}")
        self.assertEqual(code_rem, 403)

        # 4. Direct bridge auth: /host/file accepts _file_token or any team token (without ?team=), rejects wrong token;
        # team-scoped /dirs rejects _file_token and mismatched ?team= token:
        port = srv.server_address[1]

        def raw_get(req_path: str, token: str | None) -> int:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            hdrs = {"Authorization": f"Bearer {token}"} if token else {}
            try:
                conn.request("GET", req_path, headers=hdrs)
                resp = conn.getresponse()
                resp.read()
                return resp.status
            finally:
                conn.close()

        q1 = urllib.parse.urlencode({"path": str(cwd_t1 / "from-t1.md")})
        self.assertEqual(raw_get(f"/host/file?{q1}", hb._file_token), 200)
        self.assertEqual(raw_get(f"/host/file?{q1}", "tok-team1"), 200)
        self.assertEqual(raw_get(f"/host/file?{q1}", "tok-team2"), 200)
        self.assertEqual(raw_get(f"/host/file?{q1}", "wrong-token"), 403)
        self.assertEqual(raw_get(f"/host/file?{q1}", None), 403)

        q_dir = urllib.parse.urlencode({"path": str(cwd_t1), "team": "team1"})
        self.assertEqual(raw_get(f"/dirs?{q_dir}", "tok-team1"), 200)
        self.assertEqual(raw_get(f"/dirs?{q_dir}", "tok-team2"), 403)
        self.assertEqual(raw_get(f"/dirs?{q_dir}", hb._file_token), 403)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_markdown_on_machine_a_relative_links_and_image_opened_from_machine_b(self) -> None:
        """Venus #90148: an .md on machine A with relative links, prose paths, relative image, and
        a cross-machine link, opened from machine B's dashboard, resolves relative/absolute targets
        and images on machine A and only cross-machine links on the named other machine."""
        md_doc = self.member_cwd / "doc.md"
        md_doc.write_text(
            "# Doc on A\n\n"
            "See [sibling](sibling.md#L2) and [scratch](" + str(self.scratch_dir / "notes.txt") + ").\n\n"
            "Also plain prose sub/other.md and worker-w:/w/report.md#L1, not light/dark or `sub/ignored.md`.\n\n"
            "Cross-machine link: [remote](worker-w:/w/report.md#L5).\n\n"
            "![shot](shot.png)\n",
            encoding="utf-8",
        )
        # 1. Fetch doc.md from machine-a via machine-b's dashboard:
        q = urllib.parse.urlencode({"path": str(md_doc)})
        code, _, body = self.dash_get(f"/file/machine-a?{q}")
        self.assertEqual(code, 200, body)
        doc_payload = json.loads(body)

        # 2. Run the dashboard's real markdown-it + mdMark + mdLinkifyInline + mdClick + fileUrl in Node:
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs"), path = require("node:path");
const page = fs.readFileSync(process.argv[1], "utf8");
const stat = path.join(path.dirname(process.argv[1]), "static");
const docPath = process.argv[2];
const docText = process.argv[3];
const token = process.argv[4];
const scratchNote = process.argv[5];
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));
global.window = global;
const markdownit = require(path.join(stat, "markdown-it.js"));
const snap = { token };
const fcDoc = { id: "file:host:machine-a:" + docPath, card: { machine: "machine-a" }, path: docPath };
const calls = [];
const openMachineFile = (machine, p, line, opts) => calls.push({ machine, path: p, line, opts });
const openFile = (c, p, line, opts) => calls.push({ card: c, path: p, line, opts });
const mdAnchor = (_fc, a) => calls.push({ anchor: a });
eval(
  pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
  + fn("parseFileRef") + "\n"
  + fn("formatFileHash") + "\n"
  + fn("parseFileHash") + "\n"
  + pick(/^const fileDir = .*$/m) + "\n"
  + fn("fileResolve") + "\n"
  + pick(/^const fileRoute = .*$/m) + "\n"
  + pick(/^const fileUrl = .*$/m) + "\n"
  + pick(/^const MD_PROSE_LINK_RE = .*$/m) + "\n"
  + fn("mdIsProsePath") + "\n"
  + fn("mdLinkifyInline") + "\n"
  + fn("mdMark") + "\n"
  + fn("mdClick")
  + "\nglobalThis.M = { mdMark, mdClick, fileUrl, fileResolve };"
);

const md = markdownit({ html: true, linkify: true });
md.core.ruler.push("dasteam", M.mdMark);
const html = md.render(docText);

// Verify prose slashes and code spans are NOT linkified:
assert.ok(!html.includes('href="light/dark"'), html);
assert.ok(!html.includes('href="sub/ignored.md"'), html);
assert.ok(html.includes('<code>sub/ignored.md</code>'), html);

// Extract every <a href="..."> produced by markdown-it + mdMark + mdLinkifyInline:
const hrefs = [...html.matchAll(/<a\b[^>]*href="([^"]+)"/g)].map(m => m[1]);
assert.equal(hrefs.length, 5, JSON.stringify(hrefs));
for (const href of hrefs) {
  M.mdClick({
    target: { closest: () => ({ getAttribute: () => href }) },
    preventDefault() {},
  }, fcDoc);
}

// Compute the image URL the same way mdRender does:
const imgSrc = html.match(/<img\b[^>]*src="([^"]+)"/)[1];
const imgUrl = M.fileUrl(fcDoc.card, "raw", { token: snap.token, path: M.fileResolve(decodeURIComponent(imgSrc), fcDoc.path) });
process.stdout.write(JSON.stringify({ calls, imgUrl }));
"""
        res = subprocess.run(
            ["node", "-e", script, str(PAGE), doc_payload["path"], doc_payload["text"], self.dash_b.token, str(self.scratch_dir / "notes.txt")],
            capture_output=True,
            text=True,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        out = json.loads(res.stdout)
        calls = out["calls"]
        self.assertEqual(
            [(c["machine"], c["path"], c["line"]) for c in calls],
            [
                ("machine-a", str(self.member_cwd / "sibling.md"), 2),
                ("machine-a", str(self.scratch_dir / "notes.txt"), None),
                ("machine-a", str(self.member_cwd / "sub" / "other.md"), None),
                ("worker-w", "/w/report.md", 1),
                ("worker-w", "/w/report.md", 5),
            ],
        )

        # 3. Follow the resolved links and image URL directly against machine-b's live dashboard!
        for target_path, expected in (
            (calls[0]["path"], "# Sibling\n\nline two\n"),
            (calls[1]["path"], "scratch notes\n"),
            (calls[2]["path"], "from sub dir\n"),
        ):
            q_t = urllib.parse.urlencode({"path": target_path})
            c_t, _, b_t = self.dash_get(f"/file/machine-a?{q_t}")
            self.assertEqual(c_t, 200, (target_path, b_t))
            self.assertEqual(json.loads(b_t)["text"], expected)

        img_url = "/" + out["imgUrl"].lstrip("/")
        c_img, h_img, b_img = self.dash_get(img_url, with_token=False)
        self.assertEqual(c_img, 200, (img_url, b_img))
        self.assertEqual(h_img.get("Content-Type"), "image/png")
        self.assertEqual(b_img, PNG_1X1)


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestCrossMachineFilePageJS(unittest.TestCase):
    def test_parse_file_hash_and_md_inline_links(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

const opened = [];
const openMachineFile = (machine, path, line) => opened.push([machine, path, line]);
const snap = { ui: { pr_links: "github" } };
const el = (tag, attrs = {}, ...kids) => ({
  tag, attrs,
  kids: kids.flat().filter(k => k != null),
  text: attrs.text !== undefined ? attrs.text : kids.flat().filter(k => typeof k === "string").join(""),
});
eval(
  pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
  + fn("parseFileRef") + "\n"
  + fn("formatFileHash") + "\n"
  + fn("parseFileHash") + "\n" + fn("urlFileRef") + "\n"
  + fn("prHref") + "\n"
  + pick(/^const MD_INLINE = .*?^}/ms)
  + "\nglobalThis.H = { parseFileRef, formatFileHash, parseFileHash, mdInline };"
);

// 1. parseFileHash & formatFileHash parity with Python:
assert.deepEqual(H.parseFileHash("#file=allegro:/Users/wrw/plan.md#L42"), { machine: "allegro", path: "/Users/wrw/plan.md", line: 42 });
const encoded = H.formatFileHash("allegro", "/tmp/my file #1?x%2.md", 9);
assert.equal(encoded, "#file=allegro:/tmp/my%20file%20%231%3Fx%252.md#L9");
assert.deepEqual(H.parseFileHash(encoded), { machine: "allegro", path: "/tmp/my file #1?x%2.md", line: 9 });
for (const bad of ["", "#other=allegro:/a", "#file=http://a/b", "#file=allegro://a", "#file=allegro:/a#L0", "#file=-bad:/a"]) {
  assert.equal(H.parseFileHash(bad), null, bad);
}

// 2. mdInline bare <machine>:<path>[#L<n>]:
const bare = H.mdInline("See allegro:/Users/wrw/plan.md#L42 and box-1:/var/log/a.txt.");
const links = bare.filter(n => typeof n === "object" && n.tag === "a");
assert.equal(links.length, 2);
assert.equal(links[0].attrs.class, "flink");
assert.equal(links[0].attrs.href, "#file=allegro:/Users/wrw/plan.md#L42");
links[0].attrs.onclick({ preventDefault() {} });
links[1].attrs.onclick({ preventDefault() {} });
assert.deepEqual(opened, [["allegro", "/Users/wrw/plan.md", 42], ["box-1", "/var/log/a.txt", null]]);

// 3. mdInline [label](<machine>:<path>) and [label](https://.../#file=...):
opened.length = 0;
const md1 = H.mdInline("Open [the plan](allegro:/w/plan.md#L10) or [remote](https://dash.ts.net/#file=worker-1:/w/out.log#L7).");
const mdLinks = md1.filter(n => typeof n === "object" && n.tag === "a");
assert.equal(mdLinks.length, 2);
assert.equal(mdLinks[0].attrs.href, "#file=allegro:/w/plan.md#L10");
assert.equal(mdLinks[1].attrs.href, "#file=worker-1:/w/out.log#L7");
mdLinks[0].attrs.onclick({ preventDefault() {} });
mdLinks[1].attrs.onclick({ preventDefault() {} });
assert.deepEqual(opened, [["allegro", "/w/plan.md", 10], ["worker-1", "/w/out.log", 7]]);

// 4. No false positives on URL schemes, timestamps, relative paths, or code spans:
const safe = H.mdInline("Check https://example.com/a, file:///tmp/a, mailto:a@b, 12:34, foo/bar:/baz, and `allegro:/code/a.py`.");
const fileLinks = safe.filter(n => typeof n === "object" && n.tag === "a" && n.attrs.class === "flink");
assert.deepEqual(fileLinks, []);
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    def test_unified_file_card_machine_source_live_rerender_offline_and_hash(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

class Node {
  constructor(tag, id = "") {
    this.tag = tag; this.id = id; this.hidden = false; this.disabled = false; this.readOnly = false;
    this.textContent = ""; this.innerHTML = ""; this.title = ""; this.value = ""; this.className = "";
    this.scrollTop = 0; this.scrollLeft = 0; this.children = []; this.on = {}; this.attrs = {}; this.dataset = {};
    this.classes = new Set();
    const classes = this.classes;
    this.classList = { toggle(k, on) { on ? classes.add(k) : classes.delete(k); }, contains: k => classes.has(k), add: k => classes.add(k), remove: k => classes.delete(k) };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k.startsWith("data-")) this.dataset[k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = String(v); }
  replaceChildren(...kids) {
    if (this.classes.has("filebody")) bodyReplaces.set(this, (bodyReplaces.get(this) || 0) + 1);
    this.children = kids.flat().filter(x => x != null);
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  scrollIntoView() {}
  focus() {}
  remove() {}
  querySelectorAll() { return []; }
}
const bodyReplaces = new Map();
const stored = {};
const localStorage = { getItem: k => stored[k] ?? null, setItem: (k, v) => { stored[k] = String(v); } };
const document = { activeElement: null, visibilityState: "visible" };
const location = { hash: "" };
const winListeners = {};
const window = {
  confirm: () => true,
  addEventListener: (k, f) => { winListeners[k] = f; },
};
let detailClosed = 0, popupClosed = 0;
const dsheet = { hidden: false };
let activePopup = "messages";
const closeDetail = () => { detailClosed++; dsheet.hidden = true; };
const setPopup = v => { if (v === null) popupClosed++; activePopup = v; };
const el = (tag, attrs = {}, ...kids) => {
  const n = new Node(tag); n.className = attrs.class || "";
  for (const c of n.className.split(/\s+/).filter(Boolean)) n.classes.add(c);
  n.textContent = attrs.text || "";
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else if (k !== "class" && k !== "text") n.setAttribute(k, v);
  }
  n.children = kids.flat().filter(k => k != null && typeof k === "object");
  return n;
};
let snap = null;
const HL_MAX = 0, fileLangHint = () => null, loadMarkdown = async () => ({ render: t => t });
const mdRender = (_lib, text) => el("div", { class: "mdview", text: "MD:" + text });
const mdAnchor = () => {}, mdJump = () => {};
const layoutApply = () => {}, layoutLeave = r => r, layoutRename = r => r, layoutUpdate = () => {};
const term = { cards: new Map() };

let nextTimer = 0;
const timers = new Map();
const setTimeout = (f, ms) => { const id = ++nextTimer; timers.set(id, { f, ms }); return id; };
const clearTimeout = id => { timers.delete(id); };
const fireTimer = async id => {
  const targetId = id ?? [...timers.keys()][0];
  assert.ok(timers.has(targetId));
  const t = timers.get(targetId);
  timers.delete(targetId);
  await t.f();
};

const remoteFiles = new Map();
const fetchLog = [];
const fetch = async (url, init = {}) => {
  const headers = init.headers || {};
  const u = new URL("http://localhost/" + url);
  const key = u.pathname + "?" + u.searchParams.get("path");
  const inm = headers["If-None-Match"] || null;
  fetchLog.push({ pathname: u.pathname, path: u.searchParams.get("path"), inm, token: headers["X-Dasteam-Token"], body: init.body });
  if (init.method === "POST") {
    const { path, text } = JSON.parse(init.body);
    return { ok: true, status: 200, headers: { get: () => '"saved"' },
             json: async () => ({ path, size: text.length, truncated: false, text, version: "v2" }) };
  }
  const entry = remoteFiles.get(key);
  if (!entry) {
    return { ok: false, status: 503, statusText: "Service Unavailable", headers: { get: () => null },
             json: async () => ({ error: "Machine offline-box is offline (no file bridge reachable)" }) };
  }
  if (entry.error) {
    return { ok: false, status: entry.status, statusText: "Error", headers: { get: () => null },
             json: async () => ({ error: entry.error }) };
  }
  if (inm && entry.etag === inm) {
    return { ok: false, status: 304, statusText: "Not Modified",
             headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
             json: async () => { throw new Error("304 has no body"); } };
  }
  return { ok: true, status: 200, statusText: "OK",
           headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
           json: async () => ({ path: u.searchParams.get("path"), size: entry.text.length, truncated: false,
                                text: entry.text, ...(entry.version ? { version: entry.version } : { edit_error: "read-only" }) }) };
};

eval(
  pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
  + fn("parseFileRef") + "\n"
  + fn("formatFileHash") + "\n"
  + fn("parseFileHash") + "\n"
  + pick(/^const FILE_POLL_MS = .*$/m) + "\n"
  + pick(/^const FILE_CARDS_STORAGE_KEY = .*$/m) + "\n"
  + pick(/^const fileCards = .*$/m) + "\n"
  + pick(/^const fileState = .*$/m) + "\n"
  + pick(/^const isMarkdown = .*$/m) + "\n" + pick(/^const isImage = .*$/m) + "\n"
  + pick(/^const fileDir = .*$/m) + "\n"
  + pick(/^const fileRoute = .*$/m) + "\n"
  + pick(/^const fileChanged = .*$/m) + "\n"
  + pick(/^const fileAnyChanged = .*$/m) + "\n"
  + pick(/^const FILE_CONFLICT_MESSAGE = .*$/m) + "\n"
  + ["fileNormalizePath", "fileCardKey", "fileSourceSpec", "fileSerializeCards", "filePersist",
     "fileCardMarkActive", "fileFocusCard", "fileApplyLine", "cardGlyph", "createFileCard", "fileCardClose",
     "fileFindOpen", "fileRekeyCard", "fileAsOf", "fileFetch", "fileSameResponse", "fileShouldPoll", "filePollStop",
     "filePollSchedule", "fileConflictActions", "fileUpdateInfo", "fileSetDiskNotice", "filePollNow",
     "fileVisibilityChanged", "fileReveal", "openFile", "openMachineFile", "checkFileHash", "renderFile",
     "fileCanLeave", "fileEditReason", "fileEditControls", "fileStartEdit", "fileEndEdit", "fileEditStatus",
     "fileSave"].map(fn).join("\n")
  + "\nglobalThis.U = { fileCards, fileRoute, openMachineFile, checkFileHash, fileCardClose, fileStartEdit, fileSave };"
);

(async () => {
  // 1. Route selection: machine source vs terminal source.
  assert.equal(U.fileRoute({ machine: "worker-a" }, "file"), "file/worker-a");
  assert.equal(U.fileRoute({ machine: "worker-a" }, "raw"), "raw/worker-a");
  assert.equal(U.fileRoute({ topic: "t", name: "Ada" }, "file"), "term/t/Ada/file");

  // 2. Startup #file= hash defers until snap.token arrives, then opens cleanly:
  remoteFiles.set("/file/worker-a?/w/notes.md", { text: "# V1\n", etag: '"e1"' });
  location.hash = "#file=worker-a:/w/notes.md#L3";
  U.checkFileHash(false);
  assert.equal(fetchLog.length, 0, "must wait for snap.token before fetching");
  snap = { token: "tok1" };
  U.checkFileHash(false);
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));
  const fc1 = U.fileCards.get("file:host:worker-a:/w/notes.md");
  assert.ok(fc1 && fc1.open);
  assert.equal(fc1.els.path.textContent, "worker-a:/w/notes.md");
  assert.equal(fc1.els.files.hidden, false, "a machine link's card has the Files button");
  assert.equal(fc1.els.edit.hidden, true);
  assert.equal(fc1.els.body.children[0].textContent, "MD:# V1\n");
  assert.equal(detailClosed, 1, "opening machine file closes open detail popup");
  assert.equal(popupClosed, 1, "opening machine file closes active popup");

  // 3. Live ETag polling: 304 keeps DOM; 200 re-renders in place keeping scroll; 503 shows machine offline without wiping content:
  fc1.els.body.scrollTop = 180;
  fc1.els.body.scrollLeft = 10;
  const before304 = bodyReplaces.get(fc1.els.body) || 0;
  await fireTimer(fc1.pollTimer);
  assert.equal(fetchLog.at(-1).inm, '"e1"');
  assert.equal(bodyReplaces.get(fc1.els.body), before304);

  remoteFiles.set("/file/worker-a?/w/notes.md", { text: "# V2\nmore\n", etag: '"e2"' });
  await fireTimer(fc1.pollTimer);
  assert.equal(fc1.els.body.children[0].textContent, "MD:# V2\nmore\n");
  assert.deepEqual([fc1.els.body.scrollTop, fc1.els.body.scrollLeft], [180, 10]);

  remoteFiles.set("/file/worker-a?/w/notes.md", { error: "Machine worker-a is offline", status: 503 });
  await fireTimer(fc1.pollTimer);
  assert.equal(fc1.els.body.children[0].textContent, "MD:# V2\nmore\n", "offline poll must not wipe content");
  assert.match(fc1.els.info.textContent, /machine offline/);

  // 4. Opening a file on an offline machine shows clear error inside its own open file card (leaving card 1 open):
  const fcOff = await U.openMachineFile("offline-box", "/tmp/x.txt", null);
  assert.equal(fcOff.open, true);
  assert.equal(U.fileCards.size, 2);
  assert.equal(fcOff.els.path.textContent, "offline-box:/tmp/x.txt");
  assert.match(fcOff.els.body.children[0].textContent, /offline-box is offline/i);

  // 5. A file the machine offers for editing is saved to that machine:
  remoteFiles.set("/file/worker-a?/w/edit.txt", { text: "one\n", etag: '"t1"', version: "v1" });
  const fcEdit = await U.openMachineFile("worker-a", "/w/edit.txt", null);
  assert.equal(fcEdit.els.edit.hidden, false);
  U.fileStartEdit(fcEdit);
  fcEdit.edit.editor.value = "two\n";
  await U.fileSave(fcEdit);
  assert.equal(fetchLog.at(-1).pathname, "/file/worker-a");
  assert.deepEqual(JSON.parse(fetchLog.at(-1).body), { path: "/w/edit.txt", text: "two\n", version: "v1" });
  assert.deepEqual([fcEdit.edit, fcEdit.text, fcEdit.etag], [null, "two\n", '"saved"']);

  U.fileCardClose(fc1);
  U.fileCardClose(fcOff);
  U.fileCardClose(fcEdit);
  assert.equal(timers.size, 0);
})().catch(e => { console.error(e); process.exit(1); });
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    def test_host_file_card_edit_refresh_unsaved_guard_and_409_leave(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

class Node {
  constructor(tag, id = "") {
    this.tag = tag; this.id = id; this.hidden = false; this.disabled = false; this.readOnly = false;
    this.textContent = ""; this.innerHTML = ""; this.title = ""; this.value = ""; this.className = "";
    this.scrollTop = 0; this.scrollLeft = 0; this.children = []; this.parentNode = null; this.on = {};
    this.attrs = {}; this.dataset = {};
    this.classes = new Set();
    const classes = this.classes;
    this.classList = { toggle(k, on) { on ? classes.add(k) : classes.delete(k); }, contains: k => classes.has(k), add: k => classes.add(k), remove: k => classes.delete(k) };
  }
  get firstChild() { return this.children[0] || null; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k.startsWith("data-")) this.dataset[k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = String(v); }
  replaceChildren(...kids) {
    this.children = kids.flat().filter(x => x != null);
    for (const k of this.children) k.parentNode = this;
  }
  replaceWith(next) {
    if (!this.parentNode) return;
    const i = this.parentNode.children.indexOf(this);
    if (i >= 0) { this.parentNode.children[i] = next; next.parentNode = this.parentNode; }
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  click() { for (const f of this.on.click || []) f({ target: this, currentTarget: this }); }
  scrollIntoView() {}
  focus() {}
  select() {}
  remove() {}
  querySelectorAll() { return []; }
}
const stored = {};
const localStorage = { getItem: k => stored[k] ?? null, setItem: (k, v) => { stored[k] = String(v); } };
const document = { activeElement: null, visibilityState: "visible" };
const location = { hash: "" };
const window = { confirm: () => true, addEventListener: () => {} };
const navigator = { clipboard: { writeText: async () => {} } };
const el = (tag, attrs = {}, ...kids) => {
  const n = new Node(tag); n.className = attrs.class || "";
  for (const c of n.className.split(/\s+/).filter(Boolean)) n.classes.add(c);
  n.textContent = attrs.text || "";
  if (attrs.hidden) n.hidden = true;
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else if (k !== "class" && k !== "text" && k !== "hidden") n.setAttribute(k, v);
  }
  n.children = kids.flat().filter(k => k != null && typeof k === "object");
  for (const k of n.children) k.parentNode = n;
  return n;
};
const snap = { token: "tok1" };
const HL_MAX = 0, fileLangHint = () => null, loadMarkdown = async () => ({ render: t => t });
const mdRender = (_lib, text) => el("div", { class: "mdview", text: "MD:" + text });
const mdAnchor = () => {}, mdJump = () => {};
const layoutApply = () => {}, layoutLeave = r => r, layoutRename = r => r, layoutUpdate = () => {};
const term = { cards: new Map() };

let nextTimer = 0;
const timers = new Map();
const setTimeout = (f, ms) => { const id = ++nextTimer; timers.set(id, { f, ms }); return id; };
const clearTimeout = id => { timers.delete(id); };
const fireTimer = async id => {
  assert.ok(timers.has(id));
  const t = timers.get(id);
  timers.delete(id);
  await t.f();
};
const flush = async () => { for (let i = 0; i < 6; i++) await new Promise(r => setImmediate(r)); };

const remoteFiles = new Map();
let nextPostError = null;
const fetch = async (url, init = {}) => {
  const headers = init.headers || {};
  const u = new URL("http://localhost/" + url);
  if (init.method === "POST") {
    if (nextPostError) {
      const err = nextPostError; nextPostError = null;
      return { ok: false, status: err.status, statusText: err.message, headers: { get: () => null }, json: async () => ({ error: err.message }) };
    }
    const { path, text } = JSON.parse(init.body);
    return { ok: true, status: 200, headers: { get: () => '"saved"' },
             json: async () => ({ path, size: text.length, truncated: false, text, version: "saved-v" }) };
  }
  const key = u.pathname + "?" + u.searchParams.get("path");
  const entry = remoteFiles.get(key);
  if (!entry) {
    return { ok: false, status: 404, statusText: "Not Found", headers: { get: () => null },
             json: async () => ({ error: "no such file" }) };
  }
  const inm = headers["If-None-Match"] || null;
  if (inm && entry.etag === inm) {
    return { ok: false, status: 304, statusText: "Not Modified",
             headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
             json: async () => { throw new Error("304 has no body"); } };
  }
  return { ok: true, status: 200, statusText: "OK",
           headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
           json: async () => ({ path: u.searchParams.get("path"), size: entry.text.length, truncated: false,
                                text: entry.text, version: entry.version }) };
};

eval(
  pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
  + fn("parseFileRef") + "\n"
  + fn("formatFileHash") + "\n"
  + fn("parseFileHash") + "\n"
  + pick(/^const FILE_POLL_MS = .*$/m) + "\n"
  + pick(/^const FILE_CARDS_STORAGE_KEY = .*$/m) + "\n"
  + pick(/^const fileCards = .*$/m) + "\n"
  + pick(/^const fileState = .*$/m) + "\n"
  + pick(/^const isMarkdown = .*$/m) + "\n" + pick(/^const isImage = .*$/m) + "\n"
  + pick(/^const fileDir = .*$/m) + "\n"
  + pick(/^const fileRoute = .*$/m) + "\n"
  + pick(/^const fileChanged = .*$/m) + "\n"
  + pick(/^const fileAnyChanged = .*$/m) + "\n"
  + pick(/^const FILE_CONFLICT_MESSAGE = .*$/m) + "\n"
  + ["fileNormalizePath", "fileCardKey", "fileSourceSpec", "fileSerializeCards", "filePersist",
     "fileCardMarkActive", "fileFocusCard", "fileApplyLine", "cardGlyph", "createFileCard", "fileCardClose",
     "fileFindOpen", "fileRekeyCard", "fileAsOf", "fileFetch", "fileSameResponse", "fileShouldPoll", "filePollStop",
     "filePollSchedule", "fileConflictActions", "fileUpdateInfo", "fileSetDiskNotice", "filePollNow",
     "fileVisibilityChanged", "fileReveal", "openFile", "openMachineFile", "renderFile", "fileCanLeave", "fileEditReason",
     "fileEditControls", "fileStartEdit", "fileEndEdit", "fileEditStatus", "fileCopyEdit", "fileSave",
     "fileToggleMode"].map(fn).join("\n")
  + "\nglobalThis.H = { openMachineFile, fileStartEdit, fileEditControls, fileSave, fileToggleMode, fileCardClose };"
);

(async () => {
  // 1. Host Markdown file card: switch to Source -> Edit -> clean disk refresh updates textarea AND .fileinfo.
  remoteFiles.set("/file/worker-a?/w/plan.md", { text: "# Plan v1\n", etag: '"e1"', version: "v1" });
  const fc = await H.openMachineFile("worker-a", "/w/plan.md", null);
  fc.els.mode.click();
  await flush();
  H.fileStartEdit(fc);
  assert.equal(fc.els.info.textContent, "1 line");
  remoteFiles.set("/file/worker-a?/w/plan.md", { text: "# Plan v2\nline 2\nline 3\nline 4\n", etag: '"e2"', version: "v2" });
  await fireTimer(fc.pollTimer);
  assert.equal(fc.edit.editor.value, "# Plan v2\nline 2\nline 3\nline 4\n");
  assert.equal(fc.els.info.textContent, "4 lines", "host card clean edit refresh must update .fileinfo");

  // 2. Host file card unsaved edits: disk change keeps draft, shows conflict notice + Reload/Copy, disables Save.
  fc.edit.editor.value = "# My host unsaved draft\n";
  H.fileEditControls(fc);
  remoteFiles.set("/file/worker-a?/w/plan.md", { text: "# Plan v3 on disk\n", etag: '"e3"', version: "v3" });
  await fireTimer(fc.pollTimer);
  assert.equal(fc.edit.editor.value, "# My host unsaved draft\n", "host card unsaved draft must never be overwritten");
  assert.equal(fc.edit.conflict, true);
  assert.match(fc.edit.status.firstChild.textContent, /changed on disk/i);
  assert.deepEqual(fc.edit.status.children.slice(1).map(b => b.textContent), ["Reload file", "Copy changes"]);
  assert.equal(fc.els.save.disabled, true);

  // 3. Repeated 404 polls while editing do not churn edit.status; typing after clean 404 adds Copy changes.
  remoteFiles.delete("/file/worker-a?/w/plan.md");
  await fireTimer(fc.pollTimer);
  assert.match(fc.edit.status.firstChild.textContent, /removed on disk/i);
  const copyBtn = fc.edit.status.children[1];
  fc.edit.status.firstChild.textContent = "Changes copied. Reload to see the file on disk.";
  await fireTimer(fc.pollTimer);
  assert.equal(fc.edit.status.children[1], copyBtn);
  assert.match(fc.edit.status.firstChild.textContent, /Changes copied/);

  // 4. Toggling back to Rendered immediately after a 409 on Save (before next poll) fetches latest disk copy at once.
  remoteFiles.set("/file/worker-a?/w/plan.md", { text: "# Plan v4\n", etag: '"e4"', version: "v4" });
  await fireTimer(fc.pollTimer);
  fc.els.discard.click();
  await flush();
  assert.equal(fc.text, "# Plan v4\n");

  H.fileStartEdit(fc);
  fc.edit.editor.value = "# Stale save\n";
  H.fileEditControls(fc);
  remoteFiles.set("/file/worker-a?/w/plan.md", { text: "# Plan v5 after 409\n", etag: '"e5"', version: "v5" });
  nextPostError = { status: 409, message: "/w/plan.md changed since it was read" };
  await H.fileSave(fc);
  assert.equal(fc.edit.conflict, true);
  assert.equal(fc.edit.diskRes, null);
  H.fileToggleMode(fc);
  await flush();
  assert.equal(fc.mode, "rendered");
  assert.equal(fc.text, "# Plan v5 after 409\n", "switching to Rendered after 409 Save must immediately fetch latest disk copy");
  assert.equal(fc.els.body.children[0].textContent, "MD:# Plan v5 after 409\n");

  H.fileCardClose(fc);
  assert.equal(timers.size, 0);
})().catch(e => { console.error(e); process.exit(1); });
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
