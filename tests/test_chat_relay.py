# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The chat view of a member with an execution host: `dasteam managed chat` there, relayed by the team's
bridge. `ssh` is a script that runs the remote command here; no test opens an SSH connection or uses tmux."""

from __future__ import annotations

import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from unittest import mock

from dasteam.adapters.chat import CLAUDE_CHAT_ADAPTER
from dasteam.config import load_config
from dasteam.managed import bridge as bridge_module
from dasteam.managed.bridge import CHAT_HISTORY_MAX, Bridge, RemoteChatTail, TranscriptTail, serve_chat
from dasteam.managed.team import Managed
from dasteam.store.db import LocalStore
from dasteam.util import UsageError

ROOT = Path(__file__).resolve().parents[1]
WAIT_S = 20.0


def user(text: str) -> str:
    return json.dumps({"type": "user", "message": {"content": text}}) + "\n"


def wait_until(pred: Callable[[], object], timeout: float = WAIT_S) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.02)
    return bool(pred())


def running(pid: int) -> bool:
    """Whether `pid` runs: a zombie that its adoptive parent has not reaped does not."""
    p = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False)
    return bool(p.stdout.strip()) and not p.stdout.strip().startswith("Z")


class TestChatRejoin(unittest.TestCase):
    def test_open_card_follows_new_session_while_old_file_still_exists(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": tmp}):
            project = Path(tmp) / "projects" / "example"
            project.mkdir(parents=True)
            old, new = project / "old.jsonl", project / "new.jsonl"
            old.write_text(user("before"), encoding="utf-8")
            current = mock.Mock(return_value=("old", str(old)))
            tail = TranscriptTail(CLAUDE_CHAT_ADAPTER, "old", str(old), session=current)
            self.assertEqual(tail.poll()[0]["events"][0]["text"], "before")
            current.return_value = (None, None)
            tail._refresh_at = 0
            self.assertEqual(tail.poll(), [])
            current.return_value = ("new", None)
            tail._refresh_at = 0
            gap, = tail.poll()
            self.assertTrue(gap["reset"])
            self.assertEqual(gap["events"], [])
            self.assertIsNone(tail.known_path)
            new.write_text(user("after"), encoding="utf-8")
            tail._refresh_at = 0
            frame, = tail.poll()
            self.assertTrue(frame["reset"])
            self.assertEqual([e["text"] for e in frame["events"]], ["after"])

    def test_rejoin_after_old_file_disappears_clears_question_and_context(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": tmp}):
            project = Path(tmp) / "projects" / "example"
            project.mkdir(parents=True)
            old, new = project / "old.jsonl", project / "new.jsonl"
            ask = {"type": "tool_use", "id": "q1", "name": "AskUserQuestion",
                   "input": {"questions": [{"question": "Which host?"}]}}
            old.write_text(json.dumps({"type": "assistant", "message": {
                "model": "claude-opus-5-6", "content": [ask],
                "usage": {"input_tokens": 0, "cache_read_input_tokens": 400000},
            }}) + "\n", encoding="utf-8")
            current = mock.Mock(return_value=("old", str(old)))
            tail = TranscriptTail(CLAUDE_CHAT_ADAPTER, "old", str(old), session=current)
            first, = tail.poll()
            self.assertTrue(first["question"])
            self.assertEqual(first["context"]["tokens"], 400000)
            tail._refresh_at = float("inf")
            old.unlink()
            self.assertEqual(tail.poll(), [])
            self.assertIsNone(tail._path)
            current.return_value = ("new", None)
            gap, = tail.poll()
            self.assertTrue(gap["reset"])
            self.assertEqual(gap["events"], [])
            self.assertFalse(gap["question"])
            self.assertIsNone(gap["context"])
            new.write_text(json.dumps({"type": "assistant", "message": {"content": "after"}}) + "\n",
                           encoding="utf-8")
            frame, = tail.poll()
            self.assertTrue(frame["reset"])
            self.assertEqual([(e["kind"], e["text"]) for e in frame["events"]], [("assistant", "after")])


class FakeWS:
    def __init__(self) -> None:
        self.frames: list[dict] = []
        self.ended = threading.Event()

    def send_text(self, text: str) -> None:
        self.frames.append(json.loads(text)["chat"])

    def texts(self) -> list[str]:
        return [e["text"] for f in list(self.frames) for e in f.get("events", []) if "text" in e]


class RelayCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.home, self.bin = self.tmp / "home", self.tmp / "bin"
        self.home.mkdir()
        self.bin.mkdir()
        self.projects = self.tmp / "claude" / "projects" / "p"
        self.projects.mkdir(parents=True)
        self.transcript = self.projects / "sess1.jsonl"
        self.config = load_config(home=self.home, allow_unsafe_fs=True)
        self.config.managed = {"ssh_hosts": ["box"]}
        self.store = LocalStore(self.config)
        self.addCleanup(self.store.close)
        self.store.create_topic("alpha")
        self.store.create_managed_team(host="local", topic="alpha", socket="dasteam", bridge_token="t")
        self.store.add_managed_member(topic="alpha", name="Far", cli="claude", role="developer", cwd="/w",
                                      host="box", start_token="s")
        self.store.join_session(agent="Far", topics=["alpha"], session_id="sess1", cli="claude", host="box")
        self.store.touch_turn(session_id="sess1", transcript=str(self.transcript))
        self.calls = self.tmp / "calls"
        self.calls.touch()
        env = mock.patch.dict(os.environ, {"PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}"})
        env.start()
        self.addCleanup(env.stop)
        self.ssh()

    def ssh(self, before: str = "") -> None:
        """The `ssh` on the PATH: it notes its pid and arguments, does `before`, and is then the remote command."""
        remote_env = shlex.join(["env", "-u", "DASTEAM_URL", f"DASTEAM_HOME={self.home}",
                                 f"CLAUDE_CONFIG_DIR={self.projects.parents[1]}", "sh", "-c"])
        fake = self.bin / "ssh"
        fake.write_text(f"""#!/bin/sh
echo "$$ $*" >> {shlex.quote(str(self.calls))}
for last; do :; done
{before}
exec {remote_env} "$last"
""", encoding="utf-8")
        fake.chmod(0o755)
        dasteam = self.bin / "dasteam"
        dasteam.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(ROOT / "bin/dasteam"))} "$@"\n',
                           encoding="utf-8")
        dasteam.chmod(0o755)

    def ssh_calls(self) -> list[tuple[int, str]]:
        return [(int(pid), args) for pid, _, args in (ln.partition(" ") for ln in self.calls.read_text().splitlines())]

    def bridge(self) -> Bridge:
        b = object.__new__(Bridge)
        b.store, b.config, b._screens = self.store, self.config, {}
        b.mg = Managed(self.store, self.config, tmux=mock.Mock(socket="dasteam"), host="local", env={}, dasteam=["dasteam"])
        return b

    def card(self, bridge: Bridge | None = None) -> tuple[FakeWS, Callable[[], None]]:
        """An attached card of Far's: its WebSocket, and what detaches it."""
        b = bridge or self.bridge()
        target = b._chat_target("Far")
        assert target is not None
        ws, stop = FakeWS(), threading.Event()
        adapter, sid, path, remote = target
        th = threading.Thread(target=b._tail_chat, args=(ws, stop, "Far", adapter, sid, path),
                              kwargs={"remote": remote, "poll_s": 0.02}, daemon=True)
        th.start()

        def detach() -> None:
            stop.set()
            th.join(10)
            self.assertFalse(th.is_alive())

        self.addCleanup(detach)
        return ws, detach


class TestRelay(RelayCase):
    def test_the_card_shows_the_transcript_on_the_members_host(self) -> None:
        self.transcript.write_text(user("first"), encoding="utf-8")
        b = self.bridge()
        ws, _ = self.card(b)
        self.assertTrue(wait_until(lambda: ws.texts()), ws.frames)
        # Offered once its host has answered, then the history; nothing before the offer.
        self.assertEqual(ws.frames[0], {"available": True, "cli": "claude", "input": dict(CLAUDE_CHAT_ADAPTER.input)})
        self.assertEqual((ws.frames[1]["reset"], ws.frames[1]["waiting"], ws.texts()), (True, False, ["first"]))
        self.assertNotIn("question", ws.frames[1])
        with self.transcript.open("a", encoding="utf-8") as fh:
            fh.write(user("second"))
            fh.write(json.dumps({"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "q1", "name": "AskUserQuestion", "input": {"questions": []}}]}}) + "\n")
        self.assertTrue(wait_until(lambda: ws.frames[-1].get("wait_reason") == "question"), ws.frames)
        self.assertIn("second", ws.texts())
        # What the pane shows is seen on the team's host.
        b._screens["Far"] = {"state": "permission"}
        self.assertTrue(wait_until(lambda: ws.frames[-1].get("wait_reason") == "permission"), ws.frames)
        self.assertEqual(sum(1 for f in ws.frames if f.get("reset")), 1)
        self.assertEqual(len(self.ssh_calls()), 1)

    def test_the_command_names_the_member_only(self) -> None:
        argv = self.bridge().mg.chat_argv("alpha", "box", "Far")
        self.assertEqual(argv, ["ssh", "-o", "BatchMode=yes", "-o", "NumberOfPasswordPrompts=0", "-o", "ConnectTimeout=5",
                                "-o", "ServerAliveInterval=30", "box", "exec dasteam managed chat Far --team alpha"])
        with self.assertRaisesRegex(UsageError, "not a configured SSH host"):
            self.bridge().mg.chat_argv("alpha", "elsewhere", "Far")

    def test_the_first_read_has_the_local_tails_cap(self) -> None:
        self.transcript.write_text("".join(user(f"m{i}") for i in range(CHAT_HISTORY_MAX + 25)), encoding="utf-8")
        ws, _ = self.card()
        self.assertTrue(wait_until(lambda: ws.texts()), ws.frames)
        self.assertEqual(ws.texts(), [f"m{i}" for i in range(25, CHAT_HISTORY_MAX + 25)])
        with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(self.projects.parents[1])}):
            local = TranscriptTail(CLAUDE_CHAT_ADAPTER, "sess1", str(self.transcript)).poll()
        self.assertEqual([e["text"] for e in local[0]["events"]], ws.texts())

    def test_the_last_typed_prompt_comes_with_a_long_turn(self) -> None:
        self.transcript.write_text(user("do it all") + "".join(
            json.dumps({"type": "assistant", "message": {"content": f"r{i}"}}) + "\n" for i in range(CHAT_HISTORY_MAX + 20)),
            encoding="utf-8")
        ws, _ = self.card()
        self.assertTrue(wait_until(lambda: ws.texts()), ws.frames)
        self.assertEqual(ws.texts(), ["do it all"] + [f"r{i}" for i in range(20, CHAT_HISTORY_MAX + 20)])

    def test_a_detached_card_leaves_no_process(self) -> None:
        self.transcript.write_text(user("first"), encoding="utf-8")
        ws, detach = self.card()
        self.assertTrue(wait_until(lambda: ws.texts()), ws.frames)
        pid = self.ssh_calls()[0][0]
        self.assertTrue(running(pid))
        detach()
        self.assertTrue(wait_until(lambda: not running(pid), 5))

    def test_a_killed_bridge_leaves_no_process(self) -> None:
        self.transcript.write_text(user("first"), encoding="utf-8")
        code = """if True:
            import sys, time
            from dasteam.managed.bridge import RemoteChatTail
            tail = RemoteChatTail(lambda: ["ssh", "box", "exec dasteam managed chat Far --team alpha"], print)
            while not any("events" in f for f in tail.poll()):
                time.sleep(0.02)
            print("up", flush=True)
            time.sleep(600)
        """
        proc = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True,
                                env={**os.environ, "PYTHONPATH": str(ROOT / "src")})
        try:
            assert proc.stdout is not None
            self.assertEqual(proc.stdout.readline(), "up\n")
            pid = self.ssh_calls()[0][0]
            self.assertTrue(running(pid))
        finally:
            proc.send_signal(signal.SIGKILL)
            proc.communicate()
        self.assertTrue(wait_until(lambda: not running(pid), 5))

    def test_older_code_there_leaves_the_card_terminal_only_and_is_asked_once(self) -> None:
        for rc in (2, 64, 127):
            with self.subTest(rc=rc), mock.patch.object(bridge_module, "CHAT_RELAY_RETRY_S", 0.01), \
                    mock.patch.object(sys, "stderr", mock.Mock()) as err:
                self.calls.write_text("", encoding="utf-8")
                self.ssh(f"exit {rc}")
                b = self.bridge()
                b._screens["Far"] = {"state": "permission"}
                ws, detach = self.card(b)
                self.assertTrue(wait_until(lambda: err.write.call_count))
                time.sleep(0.3)
                detach()
                self.assertEqual((ws.frames, len(self.ssh_calls())), ([], 1))
                said = "".join(c.args[0] for c in err.write.call_args_list)
                self.assertEqual(said.count("no chat view of Far on box"), 1, said)

    def test_a_lost_connection_is_tried_again_and_starts_over(self) -> None:
        self.transcript.write_text(user("first"), encoding="utf-8")
        flag = self.tmp / "tried"
        self.ssh(f"[ -e {shlex.quote(str(flag))} ] || {{ touch {shlex.quote(str(flag))}; exit 255; }}")
        with mock.patch.object(bridge_module, "CHAT_RELAY_RETRY_S", 0.05):
            ws, _ = self.card()
            self.assertTrue(wait_until(lambda: ws.texts()), ws.frames)
        self.assertEqual(len(self.ssh_calls()), 2)
        os.kill(self.ssh_calls()[1][0], signal.SIGKILL)
        self.assertTrue(wait_until(lambda: len(ws.texts()) == 2), ws.frames)
        self.assertEqual([f["reset"] for f in ws.frames if "reset" in f], [True, True])
        self.assertNotIn({"available": False}, ws.frames)

    def test_retries_wait_longer_each_time(self) -> None:
        self.ssh("exit 255")
        said: list[str] = []
        with mock.patch.object(bridge_module, "CHAT_RELAY_RETRY_S", 0.2):
            tail = RemoteChatTail(self.bridge().mg.chat_argv("alpha", "box", "Far").copy, said.append)
        waits = []
        for _ in range(3):
            self.assertTrue(wait_until(lambda: tail.poll() or tail._retry_at > time.monotonic()))
            waits.append(tail._wait_s)
            tail._retry_at = 0.0
        tail.close()
        self.assertEqual((waits, said), ([0.4, 0.8, 1.6], []))

    def test_an_answer_that_is_none_ends_the_relay(self) -> None:
        for line, want in (("hello", []), ('{"available": 1}', []), ('{"events": ["x"]}', []), ('{"events": []', []),
                           ('{"available": true}\\nMotd', [{"available": True}, {"available": False}])):
            with self.subTest(line=line):
                self.calls.write_text("", encoding="utf-8")
                self.ssh(f"printf '{line}\\n'; exec sleep 600")
                said: list[str] = []
                tail = RemoteChatTail(lambda: ["ssh", "box", "x"], said.append)
                got: list[dict] = []
                self.assertTrue(wait_until(lambda: got.extend(tail.poll()) or said))
                self.assertEqual((got, tail.poll(), len(self.ssh_calls())), (want, [], 1))
                self.assertFalse(running(self.ssh_calls()[0][0]))
                tail.close()


class TestServeChat(RelayCase):
    def serve(self) -> tuple[int, int, threading.Thread]:
        """`serve_chat` in a thread: the ends its caller holds of its stdin and stdout, and the thread."""
        in_r, in_w = os.pipe()
        out_r, out_w = os.pipe()

        def run() -> None:
            try:
                serve_chat(self.store, self.config, "alpha", "Far", stdin=in_r, stdout=out_w, poll_s=0.02)
            finally:
                os.close(in_r)
                os.close(out_w)

        th = threading.Thread(target=run, daemon=True)
        th.start()
        self.assertEqual(json.loads(os.read(out_r, 1 << 16).splitlines()[0]), {"available": True})
        return in_w, out_r, th

    def test_it_ends_when_its_stdin_ends_or_its_stdout_is_closed(self) -> None:
        # No transcript, so nothing is written that could fail: the end is noticed while idle.
        for closed in ("stdin", "stdout"):
            with self.subTest(closed=closed):
                in_w, out_r, th = self.serve()
                time.sleep(0.2)
                self.assertTrue(th.is_alive())
                first, then = (in_w, out_r) if closed == "stdin" else (out_r, in_w)
                os.close(first)
                th.join(5)
                ended = not th.is_alive()
                os.close(then)
                th.join(5)
                self.assertTrue(ended)

    def test_it_reads_the_session_of_the_store_only(self) -> None:
        for name, topic, why in (("Nobody", "alpha", "not a member"), ("Far", "beta", "not a member")):
            with self.assertRaisesRegex(UsageError, why):
                serve_chat(self.store, self.config, topic, name)
        self.store.add_managed_member(topic="alpha", name="Plain", cli="grok", role="developer", cwd="/w",
                                      host="box", start_token="s")
        with mock.patch("dasteam.managed.bridge.get_chat_adapter", return_value=None), \
                self.assertRaisesRegex(UsageError, "no chat view"):
            serve_chat(self.store, self.config, "alpha", "Plain")
        env = {k: v for k, v in os.environ.items() if k != "DASTEAM_URL"}
        run = lambda *args: subprocess.run(
            [sys.executable, str(ROOT / "bin/dasteam"), "managed", "chat", *args], capture_output=True, check=False,
            timeout=WAIT_S, stdin=subprocess.DEVNULL, env={**env, "DASTEAM_HOME": str(self.home)}).returncode
        self.assertEqual(run("Far", "--team", "alpha"), 0)
        for extra in (["--transcript", "/etc/passwd"], ["--session", "x"], ["/etc/passwd"]):
            self.assertNotEqual(run("Far", "--team", "alpha", *extra), 0)


if __name__ == "__main__":
    unittest.main()
