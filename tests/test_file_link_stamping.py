# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Tests for #6501 PR 3: path stamping, CLI/TUI OSC 8 hyperlinks, and Venus #89995 end-to-end scenarios."""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import unittest
import urllib.parse
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.file_links import format_file_url
from dasteam.managed.bridge import Bridge, make_server
from dasteam.msg import cli as msg_cli
from dasteam.platform.metrics import HostSampler
from dasteam.queue import cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.tui.top import LINK_END, Style, _visible_len, render_frame
from dasteam.tui.web import LOCAL_HOSTS, Dashboard, make_handler

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


class _FakeTTY(io.StringIO):
    def __init__(self, tty: bool) -> None:
        super().__init__()
        self._tty = tty

    def isatty(self) -> bool:
        return self._tty


def _capture_cli(fn, argv: list[str], *, tty: bool = False) -> tuple[int, str, str]:
    out = _FakeTTY(tty)
    err = _FakeTTY(False)
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = fn(argv)
    return rc, out.getvalue(), err.getvalue()


class TestStampLocalPaths(unittest.TestCase):
    def setUp(self) -> None:
        from dasteam.file_links import stamp_local_paths

        self.stamp = stamp_local_paths
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.report = self.root / "report.md"
        self.report.write_text("# Report\nline 2\n", encoding="utf-8")
        self.other = self.root / "other.txt"
        self.other.write_text("other\n", encoding="utf-8")
        self.subdir = self.root / "subdir"
        self.subdir.mkdir()

    def test_bare_paths_and_line_anchors_with_trailing_punctuation(self) -> None:
        p = str(self.report)
        q = str(self.other)
        text = (
            f"See {p}. Also {p}#L42, ({p}#L7), [{q}]; {q}: "
            f'"{p}" and \'{q}\'!'
        )
        got = self.stamp(text, "box-a")
        expected = (
            f"See box-a:{p}. Also box-a:{p}#L42, (box-a:{p}#L7), [box-a:{q}]; box-a:{q}: "
            f'"box-a:{p}" and \'box-a:{q}\'!'
        )
        self.assertEqual(got, expected)

    def test_file_urls_and_markdown_links(self) -> None:
        p = str(self.report)
        text = (
            f"Direct file://{p}#L7. "
            f"Md [see]({p}#L10) and [uri](file://{p}#L3) and [`rep`]({p})."
        )
        got = self.stamp(text, "allegro")
        expected = (
            f"Direct allegro:{p}#L7. "
            f"Md [see](allegro:{p}#L10) and [uri](allegro:{p}#L3) and [`rep`](allegro:{p})."
        )
        self.assertEqual(got, expected)

    def test_skips_nonexistent_dirs_urls_already_stamped_and_code(self) -> None:
        p = str(self.report)
        missing = str(self.root / "missing.md")
        d = str(self.subdir)
        text = "\n".join([
            f"Missing {missing} and dir {d}.",
            f"URL https://example.com{p} and http://h{p} and ssh://h{p} and mailto:a@b and //{p.lstrip('/')}.",
            f"Stamped other-box:{p}#L5 and flag --out={p} and rel ./report.md and home ~{p}.",
            f"Invalid anchor {p}#L0 and heading {p}#intro.",
            f"Inline `{p}` and `cat {p}`.",
            "```bash",
            f"cat {p}",
            f"echo file://{p}#L2",
            "```",
            "~~~",
            f"{p}",
            "~~~",
            f"Outside again: {p}#L9.",
        ])
        got = self.stamp(text, "box-a")
        expected = "\n".join([
            f"Missing {missing} and dir {d}.",
            f"URL https://example.com{p} and http://h{p} and ssh://h{p} and mailto:a@b and //{p.lstrip('/')}.",
            f"Stamped other-box:{p}#L5 and flag --out={p} and rel ./report.md and home ~{p}.",
            f"Invalid anchor {p}#L0 and heading {p}#intro.",
            f"Inline `{p}` and `cat {p}`.",
            "```bash",
            f"cat {p}",
            f"echo file://{p}#L2",
            "```",
            "~~~",
            f"{p}",
            "~~~",
            f"Outside again: box-a:{p}#L9.",
        ])
        self.assertEqual(got, expected)

    def test_invalid_machine_or_oserror_is_safe(self) -> None:
        p = str(self.report)
        self.assertEqual(self.stamp(f"See {p}", ""), f"See {p}")
        self.assertEqual(self.stamp(f"See {p}", "-bad"), f"See {p}")
        self.assertEqual(self.stamp(f"See {p}", "bad/name"), f"See {p}")
        self.assertEqual(self.stamp(f"See {p}\x00x", "box-a"), f"See {p}\x00x")

        def boom(_path: str) -> bool:
            raise OSError("ENAMETOOLONG")

        self.assertEqual(self.stamp(f"See {p}", "box-a", is_file=boom), f"See {p}")


class TestLinkifyTerminalRefs(unittest.TestCase):
    def setUp(self) -> None:
        from dasteam.file_links import linkify_terminal_refs

        self.linkify = linkify_terminal_refs

    def test_disabled_returns_unchanged(self) -> None:
        text = "See box-a:/tmp/report.md#L5."
        self.assertEqual(self.linkify(text, "https://dash.ts.net", enabled=False), text)
        self.assertEqual(self.linkify(text, "", enabled=True), text)

    def test_emits_osc8_and_preserves_punctuation_urls_and_existing_links(self) -> None:
        dash = "https://dash.ts.net/"
        url1 = format_file_url(dash, "box-a", "/tmp/report.md", 5)
        url2 = format_file_url(dash, "box-b", "/var/log/a.txt", None)
        text = (
            "See box-a:/tmp/report.md#L5. Also (box-b:/var/log/a.txt), "
            "https://dash.ts.net/#file=box-a:/tmp/report.md#L5, "
            "http://example.com/a, file:///tmp/report.md, and box-a:/tmp/bad.md#L0."
        )
        got = self.linkify(text, dash, enabled=True)
        expected = (
            f"See \033]8;;{url1}\033\\box-a:/tmp/report.md#L5\033]8;;\033\\. "
            f"Also (\033]8;;{url2}\033\\box-b:/var/log/a.txt\033]8;;\033\\), "
            "https://dash.ts.net/#file=box-a:/tmp/report.md#L5, "
            "http://example.com/a, file:///tmp/report.md, and box-a:/tmp/bad.md#L0."
        )
        self.assertEqual(got, expected)
        # Idempotent: never double-wraps an existing OSC 8 link.
        self.assertEqual(self.linkify(got, dash, enabled=True), got)

    def test_works_after_ansi_color_sequence(self) -> None:
        dash = "http://localhost:8765"
        url = format_file_url(dash, "box-a", "/tmp/report.md", 2)
        colored = "\033[33mbox-a:/tmp/report.md#L2\033[0m"
        got = self.linkify(colored, dash, enabled=True)
        self.assertEqual(got, f"\033[33m\033]8;;{url}\033\\box-a:/tmp/report.md#L2\033]8;;\033\\\033[0m")


class TestMsgQueueAndTUIIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.home = self.root / "home"
        self.home.mkdir()
        (self.home / "config.toml").write_text(
            '[machine]\nname = "box-a"\n'
            '[web]\nurl = "https://dash.example.ts.net"\nas = "Owner"\n',
            encoding="utf-8",
        )
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("alpha")
        self.store.join_session(session_id="s-ada", agent="Ada", topics=["alpha"], cli="agy", host="box-a", role="manager")
        self.store.join_session(session_id="s-bob", agent="Bob", topics=["alpha"], cli="agy", host="box-a", role="developer")

        self.doc = self.root / "notes.md"
        self.doc.write_text("# Notes\nline 2\n", encoding="utf-8")
        self.repo_dir = self.root / "repo"
        self.repo_dir.mkdir()

    def test_msg_send_task_ask_owner_stamp_and_tty_osc8(self) -> None:
        p = str(self.doc)
        env = {"DASTEAM_ALLOW_UNSAFE_FS": "1", "DASTEAM_HOST_NAME": "box-a"}
        with mock.patch.dict(os.environ, env, clear=False):
            # 1. msg send stamps body
            rc, out, err = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "--as", "Ada", "--topic", "alpha", "--json",
                 "send", "--to", "Bob", "-s", "Check notes", f"Please read {p}#L2 and dir {self.repo_dir}."],
            )
            self.assertEqual(rc, 0, err)
            sent = json.loads(out)
            self.assertEqual(sent["body"], f"Please read box-a:{p}#L2 and dir {self.repo_dir}.")

            # 2. msg read: TTY emits OSC 8; non-TTY & --json stay plain
            expected_url = format_file_url("https://dash.example.ts.net", "box-a", p, 2)
            rc_t, out_t, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "read", str(sent["id"])],
                tty=True,
            )
            self.assertEqual(rc_t, 0)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_t)

            rc_p, out_p, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "read", str(sent["id"])],
                tty=False,
            )
            self.assertEqual(rc_p, 0)
            self.assertNotIn("\033]8;", out_p)
            self.assertIn(f"box-a:{p}#L2", out_p)

            rc_j, out_j, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "--json", "read", str(sent["id"])],
                tty=True,
            )
            self.assertEqual(rc_j, 0)
            self.assertNotIn("\033]8;", out_j)
            self.assertEqual(json.loads(out_j)[0]["body"], f"Please read box-a:{p}#L2 and dir {self.repo_dir}.")

            # 3. msg check on Bob: TTY emits OSC 8
            rc_c, out_c, err_c = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "--as", "Bob", "--topic", "alpha", "check"],
                tty=True,
            )
            self.assertEqual(rc_c, 0, err_c)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_c)

            # 4. msg task add & update stamp goal/done/checks/summary while keeping dir tree untouched
            rc_ta, out_ta, err_ta = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "--as", "Ada", "--topic", "alpha", "--json",
                 "task", "add", "--to", "Bob", "--title", "Review notes",
                 "--summary", f"See {p}",
                 "--goal", f"Read {p}#L2",
                 "--done", f"Updated {p}",
                 "--cap", "30m",
                 "--tree", str(self.repo_dir),
                 "--checks", f"Verify {p}"],
            )
            self.assertEqual(rc_ta, 0, err_ta)
            task = json.loads(out_ta)
            self.assertEqual(task["summary"], f"See box-a:{p}")
            self.assertEqual(task["brief"]["goal"], f"Read box-a:{p}#L2")
            self.assertEqual(task["brief"]["done"], f"Updated box-a:{p}")
            self.assertEqual(task["brief"]["checks"], f"Verify box-a:{p}")
            self.assertEqual(task["brief"]["tree"], str(self.repo_dir))

            rc_tu, out_tu, err_tu = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "--as", "Bob", "--topic", "alpha", "--json",
                 "task", "update", str(task["id"]), "--summary", f"Done with {p}#L2"],
            )
            self.assertEqual(rc_tu, 0, err_tu)
            self.assertEqual(json.loads(out_tu)["summary"], f"Done with box-a:{p}#L2")

            # msg task show: TTY emits OSC 8, non-TTY plain
            rc_ts, out_ts, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "task", "show", str(task["id"])],
                tty=True,
            )
            self.assertEqual(rc_ts, 0)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_ts)

            rc_ts_plain, out_ts_plain, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "task", "show", str(task["id"])],
                tty=False,
            )
            self.assertEqual(rc_ts_plain, 0)
            self.assertNotIn("\033]8;", out_ts_plain)

            # 5. msg thread, msg search --full, and msg brief emit OSC 8 on TTY and plain on non-TTY
            rc_th, out_th, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "thread", str(sent["id"])],
                tty=True,
            )
            self.assertEqual(rc_th, 0)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_th)

            rc_sr, out_sr, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "search", "--full", "notes.md"],
                tty=True,
            )
            self.assertEqual(rc_sr, 0)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_sr)

            rc_br, out_br, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "brief", str(task["id"])],
                tty=True,
            )
            self.assertEqual(rc_br, 0)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_br)

            rc_br_p, out_br_p, _ = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "brief", str(task["id"])],
                tty=False,
            )
            self.assertEqual(rc_br_p, 0)
            self.assertNotIn("\033]8;", out_br_p)

            # 6. msg ask-owner stamps text
            rc_ao, out_ao, err_ao = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home), "--as", "Ada", "--topic", "alpha", "--json",
                 "ask-owner", f"Approve {p}#L2?"],
            )
            self.assertEqual(rc_ao, 0, err_ao)
            q_res = json.loads(out_ao)
            self.assertEqual(q_res["text"], f"Approve box-a:{p}#L2?")

    def test_msg_send_falls_back_to_host_name_when_machine_name_unset(self) -> None:
        home2 = self.root / "home-default-host"
        home2.mkdir()
        (home2 / "config.toml").write_text('[machine]\nname = "shared-worker"\n', encoding="utf-8")
        cfg2 = load_config(home=home2, allow_unsafe_fs=True)
        store2 = LocalStore(cfg2)
        self.addCleanup(store2.close)
        store2.create_topic("alpha")
        store2.join_session(session_id="s1", agent="Ada", topics=["alpha"], cli="agy", host="fallback-host")
        store2.join_session(session_id="s2", agent="Bob", topics=["alpha"], cli="agy", host="fallback-host")
        p = str(self.doc)
        env = {k: v for k, v in os.environ.items() if k != "DASTEAM_HOST_NAME"}
        env["DASTEAM_ALLOW_UNSAFE_FS"] = "1"
        with mock.patch.dict(os.environ, env, clear=True), mock.patch("socket.gethostname", return_value="fallback-host"):
            rc, out, err = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(home2), "--as", "Ada", "--topic", "alpha", "--json",
                 "send", "--to", "Bob", "-s", "Fallback host", f"Read {p}"],
            )
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out)["body"], f"Read fallback-host:{p}")

    def test_queue_dispatcher_mail_stamping_and_queue_show_osc8(self) -> None:
        p = str(self.doc)
        # Submit a job with a stamped file ref in its label:
        job = self.store.submit_job(
            queue_name="default",
            who="Bob",
            team="alpha",
            prio="medium",
            label=f"check box-a:{p}#L2",
            manifest={
                "version": 1,
                "label": f"check box-a:{p}#L2",
                "workspace": str(self.repo_dir),
                "shards": [{"id": "s1", "kind": "task", "cmd": ["true"], "cwd": str(self.repo_dir), "cores": 1, "after": []}],
            },
            notify_to=None,
            notify_topic=None,
        )
        disp = Dispatcher(self.store, self.cfg, queue_name="default")
        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "box-a"}, clear=False):
            ok = disp._mail_result(
                "alpha",
                "Bob",
                kind="queue-fail",
                subject=f"[queue failed] {job['id']} test",
                body=f"queue job {job['id']}: failed; see {p}#L2",
                job_id=job["id"],
                what=f"job {job['id']}",
            )
        self.assertTrue(ok)
        msgs = self.store.recent_messages(topics=["alpha"], limit=10)
        q_msg = next(m for m in msgs if m["kind"] == "queue-fail")
        self.assertEqual(q_msg["body"], f"queue job {job['id']}: failed; see box-a:{p}#L2")

        # Check `queue show` TTY vs non-TTY vs --json:
        expected_url = format_file_url("https://dash.example.ts.net", "box-a", p, 2)
        env = {"DASTEAM_ALLOW_UNSAFE_FS": "1"}
        with mock.patch.dict(os.environ, env, clear=False):
            rc_t, out_t, err_t = _capture_cli(
                queue_cli.run_cli,
                ["--home", str(self.home), "show", job["id"]],
                tty=True,
            )
            self.assertEqual(rc_t, 0, err_t)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_t)

            rc_p, out_p, _ = _capture_cli(
                queue_cli.run_cli,
                ["--home", str(self.home), "show", job["id"]],
                tty=False,
            )
            self.assertEqual(rc_p, 0)
            self.assertNotIn("\033]8;", out_p)

            rc_j, out_j, _ = _capture_cli(
                queue_cli.run_cli,
                ["--home", str(self.home), "--json", "show", job["id"]],
                tty=True,
            )
            self.assertEqual(rc_j, 0)
            self.assertNotIn("\033]8;", out_j)
            self.assertEqual(json.loads(out_j)["label"], f"check box-a:{p}#L2")

            rc_full, out_full, _ = _capture_cli(
                queue_cli.run_cli,
                ["--home", str(self.home), "show", "--full", job["id"]],
                tty=True,
            )
            self.assertEqual(rc_full, 0)
            self.assertIn(f"\033]8;;{expected_url}\033\\box-a:{p}#L2\033]8;;\033\\", out_full)

        # Pin notification mail stamps local existing paths in reason:
        pin_job = {
            **job,
            "manifest": {**job["manifest"], "pin": {"host": "box-a", "reason": f"debug {p}#L2"}},
        }
        queue_cli._tell_managers_of_pin(self.store, "default", pin_job, machine="box-a")
        pin_msg = next(m for m in self.store.recent_messages(topics=["alpha"], limit=10) if m["kind"] == "queue-pin")
        self.assertIn(f"box-a:{p}#L2", pin_msg["body"])

    def test_tui_top_osc8_links_and_clean_truncation(self) -> None:
        ref = "box-a:/Users/wrw/notes.md#L5"
        expected_url = format_file_url("https://dash.example.ts.net", "box-a", "/Users/wrw/notes.md", 5)
        self.store.submit_job(
            queue_name="default",
            who="Bob",
            team="alpha",
            prio="medium",
            label=f"verify {ref}",
            manifest={
                "version": 1,
                "label": f"verify {ref}",
                "workspace": str(self.repo_dir),
                "shards": [{"id": "s1", "kind": "task", "cmd": ["true"], "cwd": str(self.repo_dir), "cores": 1, "after": []}],
            },
            notify_to=None,
            notify_topic=None,
        )
        self.store.send_message(
            topic="alpha", sender="Ada", to=["Bob"], kind="note",
            subject=f"See {ref}", body=f"See {ref}",
        )
        self.store.update_status(agent="Ada", status=f"editing {ref}", session_id="s-ada")
        self.store.create_alert(kind="test_alert", detail=f"check {ref}", topic="alpha")

        with mock.patch("shutil.get_terminal_size", return_value=os.terminal_size((140, 40))):
            linked = render_frame(self.store, self.cfg, HostSampler(), topics=["alpha"], style=Style(links=True))
            plain = render_frame(self.store, self.cfg, HostSampler(), topics=["alpha"], style=Style(links=False))

        osc = f"\033]8;;{expected_url}\033\\{ref}{LINK_END}"
        self.assertGreaterEqual(linked.count(osc), 4, linked)
        self.assertNotIn("\033]8;", plain)
        self.assertIn(ref, plain)

        # Narrow width forces truncation through the OSC 8 hyperlink; visible width must stay <= width and close LINK_END.
        with mock.patch("shutil.get_terminal_size", return_value=os.terminal_size((64, 40))):
            narrow = render_frame(self.store, self.cfg, HostSampler(), topics=["alpha"], style=Style(links=True))
        for ln in narrow.splitlines():
            self.assertLessEqual(_visible_len(ln), 64, ln)
            if "\033]8;;https://" in ln:
                self.assertTrue(ln.endswith(LINK_END) or LINK_END in ln, ln)


class TestVenus89995EndToEnd(unittest.TestCase):
    """All 4 end-to-end tests required by Venus #89995."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()

        self.store_home = self.root / "store-home"
        self.home_a = self.root / "machine-a-home"
        self.home_b = self.root / "machine-b-home"
        self.member_cwd = self.root / "member-cwd-a"
        self.outside_dir = self.root / "outside-a"
        for p in (self.store_home, self.home_a, self.home_b, self.member_cwd, self.outside_dir):
            p.mkdir()

        self.notes_a = self.member_cwd / "notes.md"
        self.notes_a.write_text("# Notes v1\nsecond line on A\n", encoding="utf-8")
        self.secret_a = self.outside_dir / "secret.txt"
        self.secret_a.write_text("do not leak\n", encoding="utf-8")
        self.escape_link = self.member_cwd / "escape.txt"
        self.escape_link.symlink_to(self.secret_a)

        # Shared store daemon:
        self.store_srv, _ = start_daemon(
            load_config(home=self.store_home, allow_unsafe_fs=True),
            host="127.0.0.1",
            port=0,
            token="tok-e2e",
        )
        self.store_thread = threading.Thread(
            target=self.store_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.store_thread.start()
        self.addCleanup(self._stop_server, self.store_srv, self.store_thread)
        self.store_url = f"http://127.0.0.1:{self.store_srv.server_address[1]}"

        # Machine A (sender + live file bridge):
        (self.home_a / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "tok-e2e"\n'
            '[machine]\nname = "machine-a"\n',
            encoding="utf-8",
        )
        self.cfg_a = load_config(home=self.home_a, allow_unsafe_fs=True)
        self.store_a = RemoteStore(self.cfg_a, self.store_url)
        self.store_a.create_topic(name="alpha")
        self.store_a.create_managed_team(
            host="machine-a", topic="alpha", socket="dasteam-e2e-a", bridge_token="bridge-e2e-tok"
        )
        self.store_a.add_managed_member(
            topic="alpha", name="Ada", cli="claude", role="developer", cwd=str(self.member_cwd)
        )
        self.store_a.join_session(session_id="s-ada-a", agent="Ada", topics=["alpha"], cli="agy", host="machine-a")
        self.store_a.join_session(session_id="s-bob-b", agent="Bob", topics=["alpha"], cli="agy", host="machine-b")

        with mock.patch.dict(os.environ, {"DASTEAM_HOST_NAME": "machine-a"}):
            self.bridge_a = Bridge(self.store_a, self.cfg_a)
            self.bridge_a_srv = make_server(self.bridge_a, "127.0.0.1:0")
        self.bridge_a_thread = threading.Thread(
            target=self.bridge_a_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.bridge_a_thread.start()
        self.addCleanup(self._stop_server, self.bridge_a_srv, self.bridge_a_thread)

        # Machine B (separate DASTEAM_HOME & machine name, runs dashboard):
        (self.home_b / "config.toml").write_text(
            f'url = "{self.store_url}"\ndaemon_token = "tok-e2e"\n'
            '[machine]\nname = "machine-b"\n'
            '[web]\nlisten = "127.0.0.1:0"\nurl = "https://dash-b.example.ts.net"\n',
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

    def test_1_mail_on_machine_a_opens_from_dashboard_on_machine_b(self) -> None:
        """Venus #89995 test 1: mail naming plain local path on A stamps A and opens from dashboard on B."""
        env = {"DASTEAM_ALLOW_UNSAFE_FS": "1", "DASTEAM_HOST_NAME": "machine-a"}
        with mock.patch.dict(os.environ, env, clear=False):
            rc, out, err = _capture_cli(
                msg_cli.run_cli,
                ["--home", str(self.home_a), "--as", "Ada", "--topic", "alpha", "--json",
                 "send", "--to", "Bob", "-s", "Notes ready", f"See {self.notes_a}#L2 for details."],
            )
        self.assertEqual(rc, 0, err)
        sent = json.loads(out)
        expected_ref = f"machine-a:{self.notes_a}#L2"
        self.assertIn(expected_ref, sent["body"])

        # Dashboard on B fetches the message via /api/message/<id>:
        code_m, _, body_m = self.dash_get(f"/api/message/{sent['id']}", with_token=False)
        self.assertEqual(code_m, 200, body_m)
        fetched_msg = json.loads(body_m)
        self.assertIn(expected_ref, fetched_msg["body"])

        # Verify web_page.html mdInline parses the link from the fetched mail body and targets machine-a:
        target_machine, target_path, target_line = "machine-a", str(self.notes_a), 2
        if shutil.which("node"):
            script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const body = process.argv[2];
const pick = re => { const m = page.match(re); if (!m) throw new Error("missing: " + re); return m[0]; };
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));
const opened = [];
const openMachineFile = (m, p, l) => opened.push([m, p, l]);
const snap = { ui: { pr_links: "github" } };
const el = (tag, attrs = {}, ...kids) => ({ tag, attrs, kids: kids.flat() });
eval(
  pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
  + fn("parseFileRef") + "\n" + fn("formatFileHash") + "\n" + fn("parseFileHash") + "\n" + fn("urlFileRef") + "\n"
  + fn("prHref") + "\n" + pick(/^const MD_INLINE = .*?^}/ms)
  + "\nglobalThis.mdInline = mdInline;"
);
const nodes = mdInline(body);
const links = nodes.filter(n => typeof n === "object" && n.tag === "a" && n.attrs.class === "flink");
assert.equal(links.length, 1);
links[0].attrs.onclick({ preventDefault() {} });
process.stdout.write(JSON.stringify(opened[0]));
"""
            res = subprocess.run(["node", "-e", script, str(PAGE), fetched_msg["body"]], capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, res.stderr)
            target_machine, target_path, target_line = json.loads(res.stdout)
            self.assertEqual((target_machine, target_path, target_line), ("machine-a", str(self.notes_a), 2))

        # Dashboard on B proxies /file/machine-a to machine A's live bridge and returns the file content:
        q = urllib.parse.urlencode({"path": target_path})
        code_f, _, body_f = self.dash_get(f"/file/{target_machine}?{q}")
        self.assertEqual(code_f, 200, body_f)
        payload = json.loads(body_f)
        self.assertEqual(payload["text"], "# Notes v1\nsecond line on A\n")
        self.assertEqual(payload["path"], str(self.notes_a))

    def test_2_card_rerenders_after_file_changes(self) -> None:
        """Venus #89995 test 2: ETag 304 before edit, 200 + new ETag after edit, and card re-renders in place."""
        q = urllib.parse.urlencode({"path": str(self.notes_a)})
        c1, h1, b1 = self.dash_get(f"/file/machine-a?{q}")
        self.assertEqual(c1, 200)
        etag1 = h1.get("ETag")
        self.assertTrue(etag1)
        d1 = json.loads(b1)
        self.assertEqual(d1["text"], "# Notes v1\nsecond line on A\n")

        # Unchanged -> 304
        c2, h2, b2 = self.dash_get(f"/file/machine-a?{q}", headers={"If-None-Match": etag1})
        self.assertEqual(c2, 304)
        self.assertEqual(b2, b"")
        self.assertEqual(h2.get("ETag"), etag1)

        # Edit on machine A's disk -> 200 with new ETag and updated text
        self.notes_a.write_text("# Notes v2\nupdated on A\n", encoding="utf-8")
        c3, h3, b3 = self.dash_get(f"/file/machine-a?{q}", headers={"If-None-Match": etag1})
        self.assertEqual(c3, 200)
        etag3 = h3.get("ETag")
        self.assertTrue(etag3)
        self.assertNotEqual(etag3, etag1)
        d3 = json.loads(b3)
        self.assertEqual(d3["text"], "# Notes v2\nupdated on A\n")

        if shutil.which("node"):
            from test_multi_file_cards import HARNESS as MULTI_CARD_HARNESS

            script = MULTI_CARD_HARNESS + r"""
(async () => {
  const [p, t1, e1, t2, e2] = process.argv.slice(2);
  const env = makeEnv();
  const { api, remoteFiles, fireTimer, bodyReplaces } = env;
  api.setSnap({ token: "tok" });
  remoteFiles.set("/file/machine-a?" + p, { text: t1, etag: e1 });
  const fc = await api.openMachineFile("machine-a", p, null);
  assert.equal(fc.els.body.children[0].textContent, "MD:" + t1);
  fc.els.body.scrollTop = 75;
  const before = bodyReplaces(fc);
  await fireTimer(fc.pollTimer); // 304
  assert.equal(bodyReplaces(fc), before);
  remoteFiles.set("/file/machine-a?" + p, { text: t2, etag: e2 });
  await fireTimer(fc.pollTimer); // 200 re-render
  assert.equal(fc.els.body.children[0].textContent, "MD:" + t2);
  assert.equal(fc.els.body.scrollTop, 75);
  fc.els.close.click();
})().catch(e => { console.error(e); process.exit(1); });
"""
            subprocess.run(["node", "-e", script, str(PAGE), str(self.notes_a), d1["text"], etag1, d3["text"], etag3], check=True)

    def test_3_out_of_scope_path_and_symlink_escape_refused(self) -> None:
        """Venus #89995 test 3: path outside allowed roots (including symlink escape) is refused with 403."""
        for target in (self.secret_a, self.escape_link):
            with self.subTest(target=target):
                q = urllib.parse.urlencode({"path": str(target)})
                code, _, body = self.dash_get(f"/file/machine-a?{q}")
                self.assertEqual(code, 403, body)
                err = json.loads(body)["error"]
                self.assertIn("[files] roots", err)

    def test_4_offline_machine_says_so_in_card(self) -> None:
        """Venus #89995 test 4: link to offline machine C returns 503 offline and displays it in the file card."""
        q = urllib.parse.urlencode({"path": "/tmp/on-offline-c.md"})
        code, _, body = self.dash_get(f"/file/machine-c?{q}")
        self.assertEqual(code, 503, body)
        err = json.loads(body)["error"]
        self.assertIn("machine-c", err)
        self.assertIn("offline", err.lower())

        if shutil.which("node"):
            from test_multi_file_cards import HARNESS as MULTI_CARD_HARNESS

            script = MULTI_CARD_HARNESS + r"""
(async () => {
  const errMsg = process.argv[2];
  const env = makeEnv();
  const { api, remoteFiles } = env;
  api.setSnap({ token: "tok" });
  remoteFiles.set("/file/machine-c?/tmp/on-offline-c.md", { status: 503, error: errMsg });
  const fc = await api.openMachineFile("machine-c", "/tmp/on-offline-c.md", null);
  assert.equal(fc.open, true);
  assert.equal(fc.els.path.textContent, "machine-c:/tmp/on-offline-c.md");
  assert.match(fc.els.body.children[0].textContent, /machine-c.*offline/i);
})().catch(e => { console.error(e); process.exit(1); });
"""
            subprocess.run(["node", "-e", script, str(PAGE), err], check=True)


if __name__ == "__main__":
    unittest.main()
