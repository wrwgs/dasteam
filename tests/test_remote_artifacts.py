# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Remote-store artifact upload, `msg artifact` fetch, truncated bodies, task attachments, and dashboard viewer."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from contextlib import redirect_stderr, redirect_stdout
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.config import DasteamConfig, load_config
from dasteam.daemon.server import start_daemon
from dasteam.managed.bridge import FILE_MAX, RAW_CSP
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler
from dasteam.util import EX_USAGE, NotFound, UsageError

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
PNG_1X1 = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\x0bIDATx\x9cc`\x00\x00"
    b"\x00\x02\x00\x01\xe2!\xbc3\x00\x00\x00\x00IEND\xaeB`\x82"
)


class _RemoteArtifactBase(unittest.TestCase):
    """Store daemon on `store_home` with bearer token, plus separate `sender_home`, `reader_home`, `dash_home`."""

    STORE_CONFIG = 'daemon_token = "secret-tok"\ninline_body_limit = 200\nartifact_max_bytes = 65536\n'
    TOKEN = "secret-tok"

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.store_home = root / "store_home"
        self.sender_home = root / "sender_home"
        self.reader_home = root / "reader_home"
        self.dash_home = root / "dash_home"
        self.files_dir = root / "files"
        for d in (self.store_home, self.sender_home, self.reader_home, self.dash_home, self.files_dir):
            d.mkdir(parents=True)
        (self.store_home / "config.toml").write_text(self.STORE_CONFIG, encoding="utf-8")
        self.store_cfg = load_config(home=self.store_home, allow_unsafe_fs=True)
        self.store = LocalStore(self.store_cfg)
        self.store.create_topic("team")
        self.store.join_session(session_id="s-sender", agent="Sender", topics=["team"])
        self.store.join_session(session_id="s-reader", agent="Reader", topics=["team"])

        self.daemon, self.broker = start_daemon(self.store_cfg, host="127.0.0.1", port=0, token=self.TOKEN)
        self.daemon_port = self.daemon.server_address[1]
        self.daemon_url = f"http://127.0.0.1:{self.daemon_port}"
        self.daemon_thread = threading.Thread(
            target=self.daemon.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.daemon_thread.start()

        for h in (self.sender_home, self.reader_home, self.dash_home):
            (h / "config.toml").write_text(
                f'url = "{self.daemon_url}"\ndaemon_token = "{self.TOKEN}"\n',
                encoding="utf-8",
            )

        self.dash_cfg = load_config(home=self.dash_home, allow_unsafe_fs=True)
        self.dash_store = RemoteStore(self.dash_cfg, self.daemon_url)
        self.dash = Dashboard(self.dash_store, self.dash_cfg, interval_s=60.0)
        self.dash.refresh()
        self.web_srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash, LOCAL_HOSTS))
        self.web_srv.daemon_threads = True
        self.web_port = self.web_srv.server_address[1]
        self.web_thread = threading.Thread(
            target=self.web_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.web_thread.start()

    def tearDown(self) -> None:
        self.dash.close()
        self.web_srv.shutdown()
        self.web_srv.server_close()
        self.web_thread.join(timeout=5.0)
        self.dash_store.close()
        self.broker.close()
        self.daemon.shutdown()
        self.daemon.server_close()
        self.daemon_thread.join(timeout=5.0)
        self.store.close()
        self.tmp.cleanup()

    def run_msg(
        self,
        home: Path,
        *argv: str,
        remote: bool = True,
        binary_stdout: bool = False,
    ) -> tuple[int, str | bytes, str]:
        full = ["--home", str(home)]
        if remote:
            full += ["--url", self.daemon_url]
        full.extend(argv)
        err = io.StringIO()
        env_patch = {"DASTEAM_TOKEN": self.TOKEN} if remote else {}
        if binary_stdout:
            raw_buf = io.BytesIO()
            out_stream = io.TextIOWrapper(raw_buf, encoding="utf-8", errors="surrogateescape")
            with mock.patch.dict(os.environ, env_patch, clear=False), redirect_stdout(out_stream), redirect_stderr(err):
                try:
                    rc = msg_cli(full)
                except SystemExit as exc:
                    rc = int(exc.code) if isinstance(exc.code, int) else 1
            out_stream.flush()
            data = raw_buf.getvalue()
            out_stream.close()
            return rc, data, err.getvalue()
        out = io.StringIO()
        with mock.patch.dict(os.environ, env_patch, clear=False), redirect_stdout(out), redirect_stderr(err):
            try:
                rc = msg_cli(full)
            except SystemExit as exc:
                rc = int(exc.code) if isinstance(exc.code, int) else 1
        return rc, out.getvalue(), err.getvalue()

    def web_get(self, path: str, headers: dict[str, str] | None = None) -> tuple[int, http.client.HTTPMessage, bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.web_port, timeout=10)
        try:
            hdrs = {"Host": f"localhost:{self.web_port}", **(headers or {})}
            conn.request("GET", path, headers=hdrs)
            resp = conn.getresponse()
            body = resp.read()
            return resp.status, resp.headers, body
        finally:
            conn.close()

    def daemon_req(
        self,
        method: str,
        path: str,
        *,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, http.client.HTTPMessage, bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.daemon_port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, resp.headers, data
        finally:
            conn.close()


class TestRemoteArtifactsRoundTrip(_RemoteArtifactBase):
    def test_text_and_binary_attachments_across_different_homes(self) -> None:
        md_src = self.files_dir / "design.md"
        md_text = "# Design 7302\n\nRemote attachments uploaded to store server.\n"
        md_src.write_text(md_text, encoding="utf-8")

        bin_src = self.files_dir / "blob.bin"
        bin_bytes = bytes(range(256)) * 5
        bin_src.write_bytes(bin_bytes)

        rc, out, err = self.run_msg(
            self.sender_home,
            "--as", "Sender", "--topic", "team", "--json",
            "send", "--to", "Reader", "--kind", "result",
            "--attach", str(md_src), "--attach", str(bin_src),
            "See attached design and binary payload.",
        )
        self.assertEqual(rc, 0, err)
        sent = json.loads(out)
        self.assertEqual(len(sent["artifacts"]), 2)
        md_art, bin_art = sent["artifacts"]

        # Uploaded to store_home/artifacts, NOT stranded in sender_home/artifacts!
        self.assertTrue((self.store_home / "artifacts" / md_art["path"]).is_file())
        self.assertTrue((self.store_home / "artifacts" / bin_art["path"]).is_file())
        self.assertFalse((self.sender_home / "artifacts" / md_art["path"]).exists())
        self.assertFalse((self.sender_home / "artifacts" / bin_art["path"]).exists())

        # Remote reader (`reader_home` over HTTP): prints `msg artifact <id>`, never store_home's path.
        rc, read_remote, err = self.run_msg(self.reader_home, "read", str(sent["id"]))
        self.assertEqual(rc, 0, err)
        self.assertNotIn(str(self.store_home), read_remote)
        self.assertIn(f"msg artifact {md_art['id']}", read_remote)
        self.assertIn(f"msg artifact {bin_art['id']}", read_remote)

        # Remote `msg check` also renders `msg artifact <id>` (not nonexistent store path).
        rc, chk_remote, err = self.run_msg(
            self.reader_home, "--as", "Reader", "--topic", "team", "check"
        )
        self.assertEqual(rc, 0, err)
        self.assertNotIn(str(self.store_home), chk_remote)
        self.assertIn(f"msg artifact {md_art['id']}", chk_remote)

        # Local reader on `store_home`: prints the readable local filesystem path.
        rc, read_local, err = self.run_msg(self.store_home, "read", str(sent["id"]), remote=False)
        self.assertEqual(rc, 0, err)
        self.assertIn(str(self.store_home / "artifacts" / md_art["path"]), read_local)
        self.assertNotIn(f"fetch: msg artifact {md_art['id']}", read_local)

        # Fetch by ID and by path to stdout (exact bytes for both text and binary!).
        rc, got_md_id, err = self.run_msg(self.reader_home, "artifact", str(md_art["id"]), binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(got_md_id, md_text.encode("utf-8"))

        rc, got_md_path, err = self.run_msg(self.reader_home, "artifact", md_art["path"], binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(got_md_path, md_text.encode("utf-8"))

        rc, got_bin_id, err = self.run_msg(self.reader_home, "artifact", str(bin_art["id"]), binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(got_bin_id, bin_bytes)

        rc, got_bin_path, err = self.run_msg(self.reader_home, "artifact", bin_art["path"], binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(got_bin_path, bin_bytes)

        # Fetch to file via -o / --out.
        out_md = self.files_dir / "fetched.md"
        out_bin = self.files_dir / "fetched.bin"
        rc, msg_out, err = self.run_msg(self.reader_home, "artifact", str(md_art["id"]), "-o", str(out_md))
        self.assertEqual(rc, 0, err)
        self.assertEqual(out_md.read_text(encoding="utf-8"), md_text)
        self.assertIn("wrote", msg_out)

        rc, _, err = self.run_msg(self.reader_home, "artifact", bin_art["path"], "--out", str(out_bin))
        self.assertEqual(rc, 0, err)
        self.assertEqual(out_bin.read_bytes(), bin_bytes)

        # Missing artifact exits cleanly with EX_USAGE (64) and a 1-line error.
        rc, _, err = self.run_msg(self.reader_home, "artifact", "999999")
        self.assertEqual(rc, EX_USAGE)
        self.assertEqual(len(err.strip().splitlines()), 1)

        # Dashboard over RemoteStore: text preview & raw binary download.
        st, _, body = self.web_get(f"/api/artifact/file?id={md_art['id']}", {"X-Dasteam-Token": self.dash.token})
        self.assertEqual(st, 200, body)
        preview = json.loads(body)
        self.assertEqual(preview["text"], md_text)
        self.assertEqual(preview["path"], md_art["path"])
        self.assertEqual(preview["edit_error"], "Artifacts are immutable")

        st, _, body = self.web_get(
            f"/api/artifact/file?path={urllib.parse.quote(md_art['path'], safe='')}",
            {"X-Dasteam-Token": self.dash.token},
        )
        self.assertEqual(st, 200, body)
        self.assertEqual(json.loads(body)["text"], md_text)

        st, _, body = self.web_get(f"/api/artifact/file?id={bin_art['id']}", {"X-Dasteam-Token": self.dash.token})
        self.assertEqual(st, 400)
        self.assertTrue(json.loads(body)["binary"])

        st, hdrs, body = self.web_get(f"/api/artifact/raw?id={bin_art['id']}&token={self.dash.token}")
        self.assertEqual(st, 200)
        self.assertEqual(body, bin_bytes)
        self.assertEqual(hdrs.get("Content-Type"), "application/octet-stream")
        self.assertIn("attachment;", hdrs.get("Content-Disposition") or "")
        self.assertEqual(hdrs.get("Content-Security-Policy"), RAW_CSP)
        self.assertEqual(hdrs.get("X-Content-Type-Options"), "nosniff")

    def test_truncated_body_fetched_via_msg_artifact_and_dashboard(self) -> None:
        full_body = "LINE\n" * 120  # 600 bytes > inline_body_limit (200)
        rc, out, err = self.run_msg(
            self.sender_home,
            "--as", "Sender", "--topic", "team", "--json",
            "send", "--to", "Reader", "--kind", "report", "--subject", "Long report",
            full_body,
        )
        self.assertEqual(rc, 0, err)
        sent = json.loads(out)
        self.assertEqual(len(sent["artifacts"]), 1)
        art = sent["artifacts"][0]
        self.assertIn("full text saved to artifact", sent["body"])
        self.assertIn(f"msg artifact {art['path']}", sent["body"])

        rc, read_remote, err = self.run_msg(self.reader_home, "read", str(sent["id"]))
        self.assertEqual(rc, 0, err)
        self.assertNotIn(str(self.store_home), read_remote)
        self.assertIn(f"msg artifact {art['id']}", read_remote)

        rc, fetched_id, err = self.run_msg(self.reader_home, "artifact", str(art["id"]), binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(fetched_id.decode("utf-8"), full_body.rstrip())

        rc, fetched_path, err = self.run_msg(self.reader_home, "artifact", art["path"], binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(fetched_path.decode("utf-8"), full_body.rstrip())

        # Dashboard over RemoteStore opens the truncated body artifact cleanly.
        st, _, body = self.web_get(f"/api/artifact/file?id={art['id']}", {"X-Dasteam-Token": self.dash.token})
        self.assertEqual(st, 200, body)
        self.assertEqual(json.loads(body)["text"], full_body.rstrip())

        st, hdrs, body = self.web_get(f"/api/artifact/raw?id={art['id']}&token={self.dash.token}")
        self.assertEqual(st, 200)
        self.assertEqual(body.decode("utf-8"), full_body.rstrip())
        self.assertEqual(hdrs.get("Content-Type"), "text/plain; charset=utf-8")
        self.assertEqual(hdrs.get("Content-Security-Policy"), RAW_CSP)

    def test_task_attachments_remote_cli_and_dashboard(self) -> None:
        task = self.store.add_task(
            topic="team", title="Review spec", owner="Reader", assigner="Sender", notify=False
        )
        tid = task["id"]
        spec_src = self.files_dir / "spec.md"
        spec_text = "# Task Spec\n\nAll details here.\n"
        spec_src.write_text(spec_text, encoding="utf-8")

        rc, out, err = self.run_msg(
            self.sender_home,
            "--as", "Sender", "--topic", "team", "--json",
            "send", "--to", "Reader", "--kind", "note", "--task", str(tid),
            "--attach", str(spec_src), "Attached task spec",
        )
        self.assertEqual(rc, 0, err)
        sent = json.loads(out)
        art = sent["artifacts"][0]

        # Remote `msg task show` shows the attachment with `msg artifact <id>`, not store_home path.
        rc, show_remote, err = self.run_msg(self.reader_home, "task", "show", str(tid))
        self.assertEqual(rc, 0, err)
        self.assertNotIn(str(self.store_home), show_remote)
        self.assertIn(f"msg artifact {art['id']}", show_remote)
        self.assertIn(f"msg:#{sent['id']}", show_remote)

        # Local `msg task show` on `store_home` shows the readable local path.
        rc, show_local, err = self.run_msg(self.store_home, "task", "show", str(tid), remote=False)
        self.assertEqual(rc, 0, err)
        self.assertIn(str(self.store_home / "artifacts" / art["path"]), show_local)
        self.assertNotIn(f"fetch: msg artifact {art['id']}", show_local)

        # Fetch via `msg artifact`.
        rc, got, err = self.run_msg(self.reader_home, "artifact", str(art["id"]), binary_stdout=True)
        self.assertEqual(rc, 0, err)
        self.assertEqual(got.decode("utf-8"), spec_text)

        # Dashboard `/api/task/<id>` over RemoteStore exposes task message artifacts and serves them.
        st, _, body = self.web_get(f"/api/task/{tid}")
        self.assertEqual(st, 200, body)
        task_json = json.loads(body)
        msg_arts = [a for m in task_json["messages"] for a in m.get("artifacts", [])]
        self.assertEqual(len(msg_arts), 1)
        self.assertEqual(msg_arts[0]["id"], art["id"])

        st, _, body = self.web_get(f"/api/artifact/file?id={art['id']}", {"X-Dasteam-Token": self.dash.token})
        self.assertEqual(st, 200, body)
        self.assertEqual(json.loads(body)["text"], spec_text)


class TestArtifactSecurityAndCaps(_RemoteArtifactBase):
    def test_auth_token_required_on_daemon_and_dashboard(self) -> None:
        # Missing / wrong bearer token on daemon PUT & GET /artifact -> 401, nothing written.
        for bad_hdrs in ({}, {"Authorization": "Bearer wrong-token"}):
            st, _, _ = self.daemon_req(
                "PUT",
                "/artifact?topic=team&name=unauth.txt",
                body=b"nope",
                headers={"Content-Type": "application/octet-stream", **bad_hdrs},
            )
            self.assertEqual(st, 401)
        self.assertEqual([p for p in self.store.artifacts.root.rglob("*") if p.is_file()], [])

        # Upload with valid token, then verify unauthenticated GET is rejected (401).
        remote = RemoteStore(DasteamConfig(home=self.sender_home, url=self.daemon_url, daemon_token=self.TOKEN), self.daemon_url)
        art = remote.put_artifact(topic="team", name="ok.txt", data=b"hello")
        for bad_hdrs in ({}, {"Authorization": "Bearer wrong-token"}):
            st, _, _ = self.daemon_req(
                "GET",
                f"/artifact?path={urllib.parse.quote(art['path'], safe='')}",
                headers=bad_hdrs,
            )
            self.assertEqual(st, 401)

        # Dashboard /api/artifact/file and /api/artifact/raw require valid page token (403 without/wrong).
        for route in (
            f"/api/artifact/file?path={urllib.parse.quote(art['path'], safe='')}",
            f"/api/artifact/raw?path={urllib.parse.quote(art['path'], safe='')}",
            f"/api/artifact/raw?path={urllib.parse.quote(art['path'], safe='')}&token=wrong",
        ):
            st, _, _ = self.web_get(route)
            self.assertEqual(st, 403, route)

    def test_size_cap_enforced_before_reading_body(self) -> None:
        # store_home has artifact_max_bytes = 65536
        big_len = 100 * 1024
        conn = http.client.HTTPConnection("127.0.0.1", self.daemon_port, timeout=10)
        try:
            conn.putrequest("PUT", "/artifact?topic=team&name=big.bin")
            conn.putheader("Authorization", f"Bearer {self.TOKEN}")
            conn.putheader("Content-Length", str(big_len))
            conn.endheaders()
            resp = conn.getresponse()
            data = json.loads(resp.read())
            self.assertEqual((resp.status, data["error_type"]), (413, "too_large"))
        finally:
            conn.close()
        self.assertEqual([p for p in self.store.artifacts.root.rglob("*") if p.is_file()], [])

        # `msg send --attach` over HTTP with an oversized file fails cleanly (EX_USAGE = 64), nothing kept.
        big_file = self.files_dir / "too-big.bin"
        big_file.write_bytes(b"A" * big_len)
        rc, _, err = self.run_msg(
            self.sender_home,
            "--as", "Sender", "--topic", "team",
            "send", "--to", "Reader", "--kind", "note", "--attach", str(big_file), "oversized",
        )
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("over the limit", err)
        self.assertEqual([p for p in self.store.artifacts.root.rglob("*") if p.is_file()], [])

        # Local store enforces the same cap.
        with self.assertRaises(UsageError):
            self.store.put_artifact(topic="team", name="big.bin", data=b"A" * big_len)

    def test_path_traversal_and_symlink_escape_rejected(self) -> None:
        outside = Path(self.tmp.name) / "outside-secret.txt"
        outside.write_text("TOP SECRET", encoding="utf-8")
        outside_dir = Path(self.tmp.name) / "outside-dir"
        outside_dir.mkdir()
        (outside_dir / "nested.txt").write_text("NESTED SECRET", encoding="utf-8")

        art_dir = self.store_home / "artifacts" / "team" / "2026-12-25"
        art_dir.mkdir(parents=True)
        sym_file = art_dir / "escape.txt"
        sym_file.symlink_to(outside)
        sym_dir = self.store_home / "artifacts" / "team" / "linkdir"
        sym_dir.symlink_to(outside_dir)
        incoming = self.store_home / "artifacts" / ".incoming"
        incoming.mkdir(parents=True)
        (incoming / "staged.txt").write_text("STAGED", encoding="utf-8")

        bad_paths = (
            "../outside-secret.txt",
            "team/../../outside-secret.txt",
            "/etc/passwd",
            str(outside),
            r"team\2026-12-25\foo.txt",
            ".incoming/staged.txt",
            "team/2026-12-25/.hidden.txt",
            "team//2026-12-25/a.txt",
            "team/2026-12-25/escape.txt",
            "team/linkdir/nested.txt",
        )
        auth = {"Authorization": f"Bearer {self.TOKEN}"}
        for bad in bad_paths:
            with self.subTest(bad=bad):
                with self.assertRaises(UsageError):
                    self.store.get_artifact(bad)
                st, _, body = self.daemon_req(
                    "GET",
                    f"/artifact?path={urllib.parse.quote(bad, safe='')}",
                    headers=auth,
                )
                self.assertEqual(st, 400, (bad, body))
                self.assertNotIn(b"SECRET", body)
                self.assertNotIn(b"STAGED", body)

                # Dashboard endpoints also reject every traversal/symlink path with 400.
                st, _, body = self.web_get(
                    f"/api/artifact/file?path={urllib.parse.quote(bad, safe='')}",
                    {"X-Dasteam-Token": self.dash.token},
                )
                self.assertEqual(st, 400, (bad, body))
                st, _, body = self.web_get(
                    f"/api/artifact/raw?path={urllib.parse.quote(bad, safe='')}&token={self.dash.token}",
                )
                self.assertEqual(st, 400, (bad, body))

    def test_html_and_image_raw_csp_safety(self) -> None:
        html_src = self.files_dir / "payload.html"
        html_src.write_text("<script>alert(1)</script>", encoding="utf-8")
        png_src = self.files_dir / "shot.png"
        png_src.write_bytes(PNG_1X1)

        rc, out, err = self.run_msg(
            self.sender_home,
            "--as", "Sender", "--topic", "team", "--json",
            "send", "--to", "Reader", "--kind", "note",
            "--attach", str(html_src), "--attach", str(png_src), "html and png",
        )
        self.assertEqual(rc, 0, err)
        sent = json.loads(out)
        html_art, png_art = sent["artifacts"]

        # HTML artifact is served as text/plain under RAW_CSP (never text/html!).
        st, hdrs, body = self.web_get(f"/api/artifact/raw?id={html_art['id']}&token={self.dash.token}")
        self.assertEqual(st, 200)
        self.assertEqual(hdrs.get("Content-Type"), "text/plain; charset=utf-8")
        self.assertEqual(hdrs.get("Content-Security-Policy"), RAW_CSP)
        self.assertEqual(hdrs.get("X-Content-Type-Options"), "nosniff")
        self.assertEqual(body, b"<script>alert(1)</script>")

        # PNG artifact is served as image/png inline under RAW_CSP, or attachment with download=1.
        st, hdrs, body = self.web_get(f"/api/artifact/raw?id={png_art['id']}&token={self.dash.token}")
        self.assertEqual(st, 200)
        self.assertEqual(hdrs.get("Content-Type"), "image/png")
        self.assertIn("inline;", hdrs.get("Content-Disposition") or "")
        self.assertEqual(hdrs.get("Content-Security-Policy"), RAW_CSP)
        self.assertEqual(body, PNG_1X1)

        st, hdrs, body = self.web_get(f"/api/artifact/raw?id={png_art['id']}&download=1&token={self.dash.token}")
        self.assertEqual(st, 200)
        self.assertEqual(hdrs.get("Content-Type"), "application/octet-stream")
        self.assertIn("attachment;", hdrs.get("Content-Disposition") or "")
        self.assertEqual(body, PNG_1X1)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_dashboard_js_renders_clickable_artifact_links_for_messages_and_tasks(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");

function el(tag, props = {}, ...children) {
  const node = { tag, props: { ...props }, children: [] };
  const add = c => {
    if (c == null || c === false) return;
    if (Array.isArray(c)) c.forEach(add);
    else node.children.push(c);
  };
  children.forEach(add);
  return node;
}
function findAll(node, pred, out = []) {
  if (!node || typeof node !== "object") return out;
  if (pred(node)) out.push(node);
  for (const c of node.children || []) findAll(c, pred, out);
  return out;
}

const snap = { token: "tok-123" };
const opened = [];
function openArtifact(a) { opened.push(a); }
const when = () => "12:00 PST";
const shortWhen = () => "12:00";
const kv = () => ({ classList: { add() {} } });
const chip = text => el("span", { text });
const dsection = (label, content) => content ? el("div", { class: "dsec", label }, content) : null;
const mdBox = text => text ? el("div", { class: "md", text }) : null;
const updatesBlock = (label, items) => el("div", { class: "dupd", label }, items);
const TASK_STATE_COLOR = {};
const openDetail = () => {};
const prHref = u => u;
const document = { visibilityState: "visible" };

const mArt = page.match(/const ARTIFACT_IMAGE_RE = .*?^function detailMessage\(f\) \{.*?^\}/ms);
assert.ok(mArt, "artifact rendering block found");
eval(mArt[0]);

const mFile = page.match(/^function fileNormalizePath\(p\) \{.*?^function fileSourceSpec\(c\) \{.*?^\}/ms);
assert.ok(mFile, "fileCardKey block found");
eval(mFile[0]);

const mRoute = page.match(/^const fileRoute = .*?^function fileShouldPoll\(fc\) \{.*?^\}/ms);
assert.ok(mRoute, "fileRoute block found");
const { fileRoute, fileShouldPoll } = eval(`(() => { ${mRoute[0]}; return { fileRoute, fileShouldPoll }; })()`);

// Message detail popup renders clickable artifact link that calls openArtifact and links to api/artifact/raw
const art = { id: 7, path: "team/2026-12-25/abc-design.md", size_bytes: 42 };
const [, msgNodes] = detailMessage({
  id: 10, kind: "result", priority: "normal", topic: "team",
  sender_disp: "Sender", to: ["Reader"], cc: [], subject: "Spec", body: "see attached",
  artifacts: [art], acks: [], thread: [],
});
const links = findAll({ children: msgNodes }, n => n.tag === "a");
assert.equal(links.length, 2);
assert.equal(links[0].props.href, "api/artifact/raw?id=7&token=tok-123");
assert.equal(links[1].props.href, "api/artifact/raw?id=7&token=tok-123&download=1");
let prevented = false;
links[0].props.onclick({ preventDefault() { prevented = true; } });
assert.equal(prevented, true);
assert.deepEqual(opened, [art]);

// Task detail popup renders task message attachments in both Attachments section and message update
const [, taskNodes] = detailTask({
  id: 3, title: "Review", state: "assigned", priority: "medium", kind: "task", topic: "team",
  owner_disp: "Reader", assigner_disp: "Sender", created_at: 1, updated_at: 2, brief: {},
  summary: "", events: [], earlier: 0, earlier_messages: 0,
  messages: [{ id: 10, sender_disp: "Sender", to: ["Reader"], kind: "note", priority: "normal",
               created_at: 2, subject: "Attached", body: "Attached", artifacts: [art] }],
});
const taskLinks = findAll({ children: taskNodes }, n => n.tag === "a");
assert.ok(taskLinks.some(a => a.props.href === "api/artifact/raw?id=7&token=tok-123"));

// Artifact file card key, route, and non-polling behavior
const src = { artifact: true, artifactId: 7 };
assert.equal(fileCardKey(src, art.path, "file"), "file:artifact:7");
assert.deepEqual(fileSourceSpec(src), { artifact: true, artifactId: 7 });
assert.equal(fileRoute(src, "file"), "api/artifact/file");
assert.equal(fileShouldPoll({ open: true, kind: "file", card: src, res: {} }), false);
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


class TestIncomingArtifactSweep(unittest.TestCase):
    """Store startup sweeps stale (>1 day) files in `artifacts/.incoming` only, failing open on OSError."""

    def _start_and_close(self, cfg: DasteamConfig) -> None:
        srv, broker = start_daemon(cfg, host="127.0.0.1", port=0)
        try:
            self.assertGreater(srv.server_address[1], 0)
        finally:
            broker.close()
            srv.server_close()

    def test_start_daemon_sweeps_only_stale_incoming_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store_home = Path(tmp) / "store_home"
            store_home.mkdir()
            cfg = load_config(home=store_home, allow_unsafe_fs=True)

            incoming = cfg.resolved_artifacts_dir / ".incoming"
            incoming.mkdir(parents=True)
            now = time.time()

            stale = incoming / "stale-upload"
            stale.write_bytes(b"abandoned")
            os.utime(stale, (now - 86400 - 120, now - 86400 - 120))

            fresh = incoming / "fresh-upload"
            fresh.write_bytes(b"in-flight")
            os.utime(fresh, (now - 3600, now - 3600))

            near_cutoff = incoming / "near-cutoff"
            near_cutoff.write_bytes(b"just-under-day")
            os.utime(near_cutoff, (now - 86400 + 60, now - 86400 + 60))

            topic_dir = cfg.resolved_artifacts_dir / "team" / "2026-01-01"
            topic_dir.mkdir(parents=True)
            old_artifact = topic_dir / "deadbeef01-report.md"
            old_artifact.write_text("keep forever", encoding="utf-8")
            os.utime(old_artifact, (now - 10 * 86400, now - 10 * 86400))

            symlink_in_incoming = incoming / "symlink-to-topic"
            symlink_in_incoming.symlink_to(old_artifact)

            self._start_and_close(cfg)

            self.assertFalse(stale.exists())
            self.assertTrue(fresh.is_file())
            self.assertTrue(near_cutoff.is_file())
            self.assertTrue(old_artifact.is_file())
            self.assertEqual(old_artifact.read_text(encoding="utf-8"), "keep forever")

    def test_start_daemon_sweep_missing_incoming_and_symlinked_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # Missing `.incoming` does not fail and does not create `.incoming`.
            home_missing = Path(tmp) / "missing"
            home_missing.mkdir()
            cfg_missing = load_config(home=home_missing, allow_unsafe_fs=True)
            self._start_and_close(cfg_missing)
            self.assertFalse((cfg_missing.resolved_artifacts_dir / ".incoming").exists())

            # Symlinked `.incoming` pointing to a topic directory must never be followed.
            home_sym = Path(tmp) / "sym"
            home_sym.mkdir()
            cfg_sym = load_config(home=home_sym, allow_unsafe_fs=True)
            topic_dir = cfg_sym.resolved_artifacts_dir / "team" / "2026-01-01"
            topic_dir.mkdir(parents=True)
            old_artifact = topic_dir / "keep.txt"
            old_artifact.write_text("untouched", encoding="utf-8")
            old_t = time.time() - 10 * 86400
            os.utime(old_artifact, (old_t, old_t))
            (cfg_sym.resolved_artifacts_dir / ".incoming").symlink_to(topic_dir)

            self._start_and_close(cfg_sym)
            self.assertTrue(old_artifact.is_file())
            self.assertEqual(old_artifact.read_text(encoding="utf-8"), "untouched")

    def test_start_daemon_sweep_fail_open_on_oserror(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store_home = Path(tmp) / "store_home"
            store_home.mkdir()
            cfg = load_config(home=store_home, allow_unsafe_fs=True)
            incoming = cfg.resolved_artifacts_dir / ".incoming"
            incoming.mkdir(parents=True)
            old_t = time.time() - 86400 - 300
            stale_a = incoming / "stale-a"
            stale_b = incoming / "stale-b"
            for p in (stale_a, stale_b):
                p.write_bytes(b"leftover")
                os.utime(p, (old_t, old_t))

            # scandir OSError fails open without blocking store start.
            with mock.patch("os.scandir", side_effect=PermissionError("no read")):
                self._start_and_close(cfg)
            self.assertTrue(stale_a.is_file())
            self.assertTrue(stale_b.is_file())

            # Per-file unlink OSError fails open and still sweeps remaining stale files.
            real_unlink = os.unlink

            def flaky_unlink(path: str | os.PathLike[str], *args: object, **kwargs: object) -> None:
                if Path(path) == stale_a:
                    raise PermissionError("locked")
                real_unlink(path, *args, **kwargs)

            with mock.patch("os.unlink", side_effect=flaky_unlink):
                self._start_and_close(cfg)
            self.assertTrue(stale_a.is_file())
            self.assertFalse(stale_b.exists())


if __name__ == "__main__":
    unittest.main()
