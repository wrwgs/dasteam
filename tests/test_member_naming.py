# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A blank add (docs/managed.md, "A member named by the model"): the CLI's model names the member
in the theme of the team's names. The model call is faked only at its seam, `Managed(ask_model=...)`;
`run_model`, the real call, is run against stand-in executables."""

from __future__ import annotations

import io
import os
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters.launch import adapter
from dasteam.cli import run_cli
from dasteam.managed.bridge import Bridge, make_server
from dasteam.managed.team import MANAGED_ENV, NAME_ATTEMPTS, NAME_TIMEOUT_S, Managed, run_model
from dasteam.util import Conflict, UsageError

from test_managed import HAS_TMUX, Home, http_json


class FakeModel:
    """The seam: answers each call with `answer(prompt)` and records the call."""

    def __init__(self, answer: Any) -> None:
        self.answer = answer if callable(answer) else (lambda prompt, it=iter(answer): next(it))
        self.calls: list[dict[str, Any]] = []
        self.lock = threading.Lock()

    def __call__(self, argv: list[str], env: Any, cwd: str, timeout_s: float) -> str:
        with self.lock:
            self.calls.append({"argv": list(argv), "env": dict(env), "cwd": cwd, "cwd_entries": os.listdir(cwd),
                               "timeout_s": timeout_s})
        return self.answer(argv[-1])

    @property
    def prompts(self) -> list[str]:
        return [c["argv"][-1] for c in self.calls]


def refuse(*_: Any) -> str:
    raise AssertionError("an explicit name asks no model")


class TestAskArgv(unittest.TestCase):
    def test_each_cli_asks_its_model_non_interactively(self) -> None:
        self.assertEqual(adapter("claude").ask_argv("P", model="opus"), ["claude", "--model", "opus", "-p", "P"])
        self.assertEqual(adapter("codex").ask_argv("P", model="m", proxy="prod"),
                         ["codex", "--proxy=prod", "exec", "--skip-git-repo-check", "--ephemeral", "--sandbox",
                          "read-only", "--model", "m", "P"])
        self.assertEqual(adapter("agy").ask_argv("P", proxy="staging"), ["agy", "--proxy=staging", "--print", "P"])
        self.assertEqual(adapter("grok").ask_argv("P"), ["grok", "-p", "P"])


class TestRunModel(unittest.TestCase):
    """The real call: its answer, its failure, and its timeout, with stand-in executables."""

    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)

    def script(self, name: str, body: str) -> str:
        p = self.h.bin / name
        p.write_text("#!/bin/sh\n" + body)
        p.chmod(0o755)
        return name

    def test_answer_failure_and_timeout(self) -> None:
        cwd = str(self.h.work)
        ok = self.script("answers", 'echo "Apollo"\n')
        self.assertEqual(run_model([ok, "-p", "x"], self.h.env, cwd, 10.0).strip(), "Apollo")
        bad = self.script("fails", 'echo "not logged in" >&2\nexit 3\n')
        with self.assertRaisesRegex(UsageError, r"fails failed \(exit 3\): not logged in"):
            run_model([bad], self.h.env, cwd, 10.0)
        with self.assertRaisesRegex(UsageError, "cannot run no-such-cli"):
            run_model(["no-such-cli"], self.h.env, cwd, 10.0)
        # A CLI that does not answer is ended with its children (which hold its output open).
        hangs = self.script("hangs", "sleep 30 &\nwait\n")
        t0 = time.monotonic()
        with self.assertRaisesRegex(UsageError, "hangs did not answer in 1s"):
            run_model([hangs], self.h.env, cwd, 1.0)
        self.assertLess(time.monotonic() - t0, 10.0)


class TestStoreNames(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.store = self.h.store
        for t in ("alpha", "beta"):
            self.store.create_topic(t)
        self.store.create_managed_team(host="h1", topic="alpha", socket="s", bridge_token="t")
        self.store.create_managed_team(host="h2", topic="beta", socket="s", bridge_token="t")

    def test_team_names_and_unused_registration(self) -> None:
        self.store.add_managed_member(topic="alpha", name="Hermes", cli="claude", role="developer", cwd="/")
        self.store.join_session(session_id="s-ares", agent="Ares", topics=["alpha"], cli="claude", host="h1")
        self.store.leave_session(session_id="s-ares")  # left: it may come back
        self.store.join_session(session_id="s-hermes", agent="hermes", topics=["alpha"], cli="claude", host="h1")
        self.store.join_session(session_id="s-zeus", agent="Zeus", topics=["beta"], cli="claude", host="h1")
        self.store.add_managed_member(topic="beta", name="Iris", cli="claude", role="developer", cwd="/")
        self.assertEqual(self.store.team_member_names(topic="alpha"), ["Hermes", "Ares"])
        self.assertEqual(self.store.team_member_names(topic="beta"), ["Zeus", "Iris"])
        # A proposed name is checked against every member and session, any team, in its transaction.
        for taken in ("zeus", "IRIS", "ares"):
            with self.assertRaisesRegex(Conflict, "is taken"):
                self.store.add_managed_member(topic="alpha", name=taken, cli="claude", role="developer", cwd="/",
                                              unused=True)
        self.assertEqual(self.store.add_managed_member(topic="alpha", name="Apollo", cli="claude", role="developer",
                                                       cwd="/", unused=True)["name"], "Apollo")
        # An explicit name is registered as before: a session of that name (a member moved in) is fine.
        self.assertEqual(self.store.add_managed_member(topic="beta", name="Zeus", cli="claude", role="developer",
                                                       cwd="/")["name"], "Zeus")


class TestModelAnswer(unittest.TestCase):
    def test_grok_narrates_before_its_answer(self) -> None:
        out = "I'll check the team skill first.\n\nThe names look mythological.\n\nHermes\n"
        self.assertEqual(adapter("grok").answer(out), "Hermes")
        self.assertEqual(adapter("grok").answer(""), "")
        self.assertEqual(adapter("claude").answer("two\nwords\n"), "two\nwords")


@unittest.skipUnless(HAS_TMUX, "requires tmux")
class TestBlankAdd(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Home()
        self.addCleanup(self.h.close)
        self.h.store.create_topic("alpha")
        self.h.store.create_topic("beta")

    def managed(self, model: Any, env: dict[str, str] | None = None) -> Managed:
        return Managed(self.h.store, self.h.config, tmux=self.h.tmux, host="h1", env=env or self.h.env, grace_s=5.0,
                       poll_s=0.05, ask_model=model)

    def team_with_names(self) -> None:
        mg = self.managed(refuse)
        mg.create("alpha")
        mg.add("Hermes", cli="claude", role="developer", cwd=str(self.h.work))
        self.h.store.join_session(session_id="s-ares", agent="Ares", topics=["alpha"], cli="claude", host="h1")
        self.h.store.leave_session(session_id="s-ares")  # left, not retired: the name stays held
        self.h.store.join_session(session_id="s-zeus", agent="Zeus", topics=["beta"], cli="claude", host="h1")

    def add(self, mg: Managed, name: str | None = None, **kw: Any) -> dict[str, Any]:
        return mg.add(name, cli=kw.pop("cli", "claude"), role="developer", cwd=str(self.h.work), **kw)

    def test_blank_add_picks_a_validated_unused_name(self) -> None:
        self.team_with_names()
        model = FakeModel(["Apollo"])
        env = {**self.h.env, MANAGED_ENV: "alpha/Hermes", "CLAUDE_CODE_SESSION_ID": "x", "DASTEAM_AS": "Hermes"}
        said: list[str] = []
        m = self.add(self.managed(model, env), "", model="opus", proxy="prod", say=said.append)
        self.assertEqual((m["name"], m["named"], m["moved"], m["proxy"]), ("Apollo", True, False, "prod"))
        (call,) = model.calls
        prompt = call["argv"][-1]
        self.assertEqual(call["argv"], ["claude", "--proxy=prod", "--model", "opus", "-p", prompt])
        self.assertIn("The members of team alpha are named: Hermes, Ares.", prompt)
        self.assertIn("Already taken by other teams, do not use: Zeus.", prompt)
        self.assertEqual(call["timeout_s"], NAME_TIMEOUT_S)
        self.assertEqual(call["cwd_entries"], [])  # an empty directory: no project's instructions
        self.assertNotEqual(call["cwd"], str(self.h.work))
        self.assertFalse(Path(call["cwd"]).exists())
        for k in (MANAGED_ENV, "CLAUDE_CODE_SESSION_ID", "DASTEAM_AS"):
            self.assertNotIn(k, call["env"])
        self.assertEqual(said, ["asking claude for a name in the theme of alpha's names"])
        # The member is launched under the chosen name, as an explicit add would launch it.
        argv = self.h.wait_file(self.h.out / "claude-Apollo.argv").splitlines()
        self.assertIn("Join alpha as Apollo", argv[-1])
        self.assertEqual(self.h.store.managed_member(topic="alpha", name="apollo")["name"], "Apollo")
        self.assertIn("Apollo", self.h.tmux.panes())

    def test_clash_and_invalid_answers_are_asked_again_with_the_rejected_listed(self) -> None:
        self.team_with_names()
        # `Zeus` is no name of the team, but a session's: the registration's transaction refuses it.
        model = FakeModel(["two words", "Zeus", "Artemis"])
        self.assertEqual(self.add(self.managed(model))["name"], "Artemis")
        self.assertNotIn("rejected", model.prompts[0])
        self.assertIn("Not these either, they were rejected: 'two words' (not a name).", model.prompts[1])
        self.assertIn("rejected: 'two words' (not a name), Zeus (taken).", model.prompts[2])

        # Bounded: after NAME_ATTEMPTS answers the add fails, naming them; nothing is registered or started.
        model = FakeModel(["HERMES", "ares", "x" * 40])
        before = set(self.h.tmux.panes())
        with self.assertRaisesRegex(UsageError, r"claude gave no usable name in 3 answers \(HERMES \(taken\), "
                                                r"ares \(taken\), 'x{40}' \(not a name\)\): give the new member a name"):
            self.add(self.managed(model))
        self.assertEqual(len(model.calls), NAME_ATTEMPTS)
        self.assertEqual(set(self.h.tmux.panes()), before)
        self.assertEqual([m["name"] for m in self.h.store.list_managed_members(topic="alpha")], ["Hermes", "Artemis"])

        # A model call that fails fails the add at once: no retry, no default name.
        def broken(*_: Any) -> str:
            raise UsageError("claude did not answer in 120s")
        with self.assertRaisesRegex(UsageError, "did not answer"):
            self.add(self.managed(broken))
        self.assertEqual(len(self.h.store.list_managed_members(topic="alpha")), 2)

    def test_two_concurrent_blank_adds_get_distinct_names(self) -> None:
        self.team_with_names()
        both = threading.Barrier(2, timeout=10)

        def answer(prompt: str) -> str:
            if "Apollo (taken)" in prompt:
                return "Artemis"
            both.wait()  # both have read the team's names and get the same proposal
            return "Apollo"
        model = FakeModel(answer)
        mg = self.managed(model)
        results: list[Any] = []

        def run() -> None:
            try:
                results.append(self.add(mg)["name"])
            except BaseException as e:  # noqa: BLE001 (reported below)
                results.append(e)
        threads = [threading.Thread(target=run) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertEqual(sorted(results, key=str), ["Apollo", "Artemis"], results)
        self.assertEqual(len(model.calls), 3)
        self.assertTrue({"Apollo", "Artemis"} <= set(self.h.tmux.panes()))
        self.h.wait_file(self.h.out / "claude-Apollo.argv")
        self.h.wait_file(self.h.out / "claude-Artemis.argv")

    def test_blank_add_on_a_team_without_names_fails_clearly(self) -> None:
        model = FakeModel([])
        mg = self.managed(model)
        mg.create("alpha")
        with self.assertRaisesRegex(UsageError, "team alpha has no member names to take a theme from: "
                                                "give the new member a name"):
            self.add(mg)
        self.assertEqual(model.calls, [])
        self.assertEqual(self.h.store.list_managed_members(topic="alpha"), [])

    def test_explicit_name_asks_no_model(self) -> None:
        mg = self.managed(refuse)
        mg.create("alpha")
        m = self.add(mg, "Hermes")
        self.assertEqual((m["name"], m["named"]), ("Hermes", False))
        self.h.wait_file(self.h.out / "claude-Hermes.argv")

    def test_cli_without_a_name(self) -> None:
        self.team_with_names()
        model = FakeModel(["Apollo"])
        out = io.StringIO()
        with mock.patch.dict(os.environ, self.h.env, clear=True), redirect_stdout(out), redirect_stderr(out), \
                mock.patch("dasteam.managed.cli.Managed", lambda store, config: self.managed(model)):
            rc = run_cli(["--home", str(self.h.home), "managed", "add", "--cli", "claude", "--role", "developer",
                          "--cwd", str(self.h.work), "--", "--flag"])
        self.assertEqual(rc, 0, out.getvalue())
        self.assertIn("added (named by the model) Apollo (claude)", out.getvalue())
        self.assertEqual(self.h.wait_file(self.h.out / "claude-Apollo.argv").splitlines()[0], "--flag")
        self.assertNotIn("--flag", model.calls[0]["argv"])  # the member's arguments are its session's

    def test_bridge_add_without_a_name(self) -> None:
        self.team_with_names()
        model = FakeModel(["Apollo", "Artemis", "Athena"])
        mg = self.managed(model)
        bridge = Bridge(self.h.store, self.h.config, managed=mg, interval_s=0.2)
        server = make_server(bridge, "127.0.0.1:0")
        t = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        t.start()

        def stop() -> None:
            server.shutdown()
            server.server_close()
            t.join(5)
        self.addCleanup(stop)
        token = self.h.store.managed_team(host="h1")["bridge_token"]
        base = {"cli": "claude", "role": "developer", "cwd": str(self.h.work)}
        code, res = http_json(bridge.url or "", "POST", "/add", base, token=token)
        self.assertEqual((code, res["name"], res["named"]), (200, "Apollo", True), res)
        code, res = http_json(bridge.url or "", "POST", "/add", {**base, "name": None}, token=token)
        self.assertEqual((code, res["name"]), (200, "Artemis"), res)
        code, res = http_json(bridge.url or "", "POST", "/add", {**base, "name": " "}, token=token)
        self.assertEqual((code, res["name"]), (200, "Athena"), res)
        code, res = http_json(bridge.url or "", "POST", "/add", {**base, "name": 7}, token=token)
        self.assertEqual((code, res["error"]), (400, "name, model, prompt, proxy and host are strings or null"))


if __name__ == "__main__":
    unittest.main()
