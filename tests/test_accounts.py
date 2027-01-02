# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Provider accounts (docs/accounts.md). Every login here is a made-up string in a temporary home; no
CLI runs."""

from __future__ import annotations

import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.accounts import Accounts, account_for, parse_account
from dasteam.cli import run_cli
from dasteam.config import load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.managed.limits import account_of
from dasteam.managed.team import Managed
from dasteam.store.db import LocalStore
from dasteam.util import Conflict, NotFound, UsageError

TRUSTED = [{"event": "stop", "source": "hooks.json", "state": "trusted"}]


def claude_login(name: str) -> str:
    return json.dumps({"claudeAiOauth": {"accessToken": f"made-up-{name}", "refreshToken": "made-up"}})


def codex_login(name: str) -> str:
    return json.dumps({"auth_mode": "chatgpt", "tokens": {"access_token": f"made-up-{name}", "account_id": name,
                                                          "login_owner_id": name}})


class AccountsCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        limit = mock.patch("dasteam.accounts.SOCKET_PATH_MAX", 4096)  # a temporary home's path may be long
        limit.start()
        self.addCleanup(limit.stop)
        self.tmp = Path(tmp.name).resolve()
        self.home, self.root = self.tmp / "home", self.tmp / "shared" / "accounts"
        (self.home / ".claude" / "skills").mkdir(parents=True)
        (self.home / ".claude" / "settings.json").write_text("{}")
        (self.home / ".codex").mkdir()
        (self.home / ".codex" / "config.toml").write_text("")
        self.config = load_config(home=self.tmp / "dasteam", allow_unsafe_fs=True)
        self.config.accounts = {"root": str(self.root)}
        self.acc = Accounts(self.config, home=self.home, container=True)

    def sign_in(self, account: str, name: str | None = None) -> None:
        provider, label = parse_account(account)
        self.acc.build(account)
        self.acc.login_file(account).write_text({"claude": claude_login, "codex": codex_login}[provider](name or label))


class TestNames(unittest.TestCase):
    def test_account_is_provider_and_label(self) -> None:
        self.assertEqual(parse_account("claude/work-2"), ("claude", "work-2"))
        for bad in ("work", "claude/", "/x", "claude/Work", "claude/a b", "claude/-a", "a/b/c", "claude/" + "x" * 33,
                    "claude/me@example.invalid", "claude/../x", None):
            with self.subTest(bad=bad), self.assertRaises(UsageError):
                parse_account(bad)  # type: ignore[arg-type]

    def test_an_account_serves_the_cli_of_its_provider_only(self) -> None:
        self.assertEqual(account_for("codex", "work"), "codex/work")
        self.assertEqual(account_for("codex", "codex/work"), "codex/work")
        for cli, text in (("codex", "claude/work"), ("claude", "gateway/work"), ("agy", "work"), ("claude", "none")):
            with self.subTest(cli=cli, text=text), self.assertRaises(UsageError):
                account_for(cli, text)


class TestDirectories(AccountsCase):
    def test_only_in_a_container_with_a_root(self) -> None:
        with self.assertRaisesRegex(UsageError, "for containers"):
            Accounts(self.config, home=self.home, container=False).names()
        self.config.accounts = {}
        off = Accounts(self.config, home=self.home, container=True)
        self.assertFalse(off.enabled)
        self.assertIsNone(off.default("claude"))
        with self.assertRaisesRegex(UsageError, "root"):
            off.build("claude/work")

    def test_everything_but_the_login_is_linked_to_the_home(self) -> None:
        (self.home / ".claude" / ".credentials.json").write_text(claude_login("home"))
        self.assertEqual(self.acc.build("claude/work"), [])
        d = self.acc.config_dir("claude/work")
        self.assertEqual(d, self.root / "claude" / "work")
        self.assertEqual({p.name for p in d.iterdir()}, {"projects", "settings.json", "skills"})
        self.assertTrue(all(p.is_symlink() for p in d.iterdir()))
        self.assertTrue((self.home / ".claude" / "projects").is_dir())
        self.assertEqual(d.stat().st_mode & 0o777, 0o700)

    def test_codex_keeps_its_server_in_the_home_and_its_login_under_the_root(self) -> None:
        for name in ("app-server-control", "app-server-daemon"):
            (self.home / ".codex" / name).mkdir()
        for name in ("auth.json", "state_5.sqlite", "state_5.sqlite-wal", "state_5.sqlite-shm", "auth.lock", "models_cache.json"):
            (self.home / ".codex" / name).write_text("")
        self.acc.build("codex/work")
        d = self.acc.config_dir("codex/work")
        self.assertEqual(d, self.home / ".dasteam-accounts" / "codex" / "work")
        links = {p.name: os.readlink(p) for p in d.iterdir()}
        self.assertEqual(links.pop("auth.json"), str(self.root / "codex" / "work" / "auth.json"))
        self.assertEqual(set(links), {"config.toml", "state_5.sqlite", "sessions", "archived_sessions", "thread-writer-locks"})
        self.assertEqual(links["state_5.sqlite"], str(self.home / ".codex" / "state_5.sqlite"))

    def test_a_linked_database_keeps_its_wal_beside_the_real_file(self) -> None:
        real = self.home / ".codex" / "state_5.sqlite"
        self.acc.build("codex/work")  # the home has no database yet: the link is there first
        link = self.acc.config_dir("codex/work") / "state_5.sqlite"
        conn = sqlite3.connect(link)
        self.addCleanup(conn.close)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("CREATE TABLE t (x)")
        conn.commit()
        self.assertTrue(real.exists())
        self.assertTrue(real.with_name("state_5.sqlite-wal").exists())
        self.assertEqual([p.name for p in link.parent.glob("state_5.sqlite-*")], [])

    def test_a_file_in_a_links_place_is_left_and_refused_where_it_matters(self) -> None:
        self.sign_in("codex/work")
        d = self.acc.config_dir("codex/work")
        (d / "config.toml").unlink()
        (d / "config.toml").write_text("mine")
        self.assertEqual(len(self.acc.build("codex/work")), 1)
        self.assertEqual((d / "config.toml").read_text(), "mine")
        err = io.StringIO()
        with redirect_stderr(err):
            self.acc.prepare("codex/work")  # a setting of its own stops nothing, and is said
        self.assertEqual(err.getvalue().count("\n"), 1)
        self.assertIn("codex/work has its own copy of config.toml", err.getvalue())
        (d / "state_6.sqlite").write_text("")  # what a newer Codex made there
        with self.assertRaisesRegex(UsageError, "state_6.sqlite"):
            self.acc.prepare("codex/work")

    def test_a_socket_path_too_long_for_the_system_is_refused(self) -> None:
        acc = Accounts(self.config, home=self.tmp / ("h" * 90), container=True)
        with mock.patch("dasteam.accounts.SOCKET_PATH_MAX", 107), self.assertRaisesRegex(UsageError, "shorter label"):
            acc.build("codex/work")

    def test_a_new_claude_account_takes_over_settings_and_trust_but_no_identity(self) -> None:
        (self.home / ".claude.json").write_text(json.dumps({
            "hasCompletedOnboarding": True, "theme": "dark", "userID": "u", "oauthAccount": {"accountUuid": "a"},
            "projects": {"/w": {"hasTrustDialogAccepted": True, "lastCost": 3}, "/other": {"hasTrustDialogAccepted": True}}}))
        self.sign_in("claude/work")
        self.assertEqual(self.acc.prepare("claude/work", "/w"), {"CLAUDE_CONFIG_DIR": str(self.root / "claude" / "work")})
        path = self.root / "claude" / "work" / ".claude.json"
        self.assertEqual(json.loads(path.read_text()), {"hasCompletedOnboarding": True, "theme": "dark",
                                                        "projects": {"/w": {"hasTrustDialogAccepted": True}}})
        path.write_text('{"theme": "light", "oauthAccount": {"accountUuid": "b"}}')
        self.acc.prepare("claude/work", "/w")
        got = json.loads(path.read_text())
        self.assertEqual((got["theme"], got["oauthAccount"]), ("light", {"accountUuid": "b"}))
        path.write_text("{half")
        self.acc.prepare("claude/work", "/w")
        self.assertEqual(path.read_text(), "{half")

    def test_the_directory_a_thread_was_started_in_is_made_again(self) -> None:
        rollout = self.home / ".dasteam-accounts" / "codex" / "old" / "sessions" / "2027" / "r.jsonl"
        self.acc.build_for(str(rollout))
        self.assertTrue((self.home / ".dasteam-accounts" / "codex" / "old" / "sessions").is_dir())
        self.acc.build_for(str(self.home / ".codex" / "sessions" / "r.jsonl"))
        self.acc.build_for(None)
        self.assertEqual([p.name for p in (self.home / ".dasteam-accounts" / "codex").iterdir()], ["old"])


class TestLogins(AccountsCase):
    def test_an_account_without_a_login_is_refused_with_the_command(self) -> None:
        self.acc.build("claude/work")
        with self.assertRaisesRegex(UsageError, r"CLAUDE_CONFIG_DIR=.*/claude/work claude auth login"):
            self.acc.prepare("claude/work")

    def test_adopting_codex_leaves_a_link(self) -> None:
        home = self.home / ".codex" / "auth.json"
        home.write_text(codex_login("one"))
        self.assertEqual(self.acc.adopt("codex/work"), {"account": "codex/work", "moved": True, "default": False})
        self.assertEqual(os.readlink(home), str(self.root / "codex" / "work" / "auth.json"))
        self.assertEqual(home.read_text(), codex_login("one"))
        self.assertEqual(self.acc.login_file("codex/work").stat().st_mode & 0o777, 0o600)
        self.assertIsNone(self.acc.default("codex"))
        with self.assertRaises(Conflict):
            self.acc.adopt("codex/again")

    def test_adopting_claude_moves_the_login_and_makes_it_the_default(self) -> None:
        home = self.home / ".claude" / ".credentials.json"
        home.write_text(claude_login("one"))
        (self.home / ".claude.json").write_text(json.dumps({"oauthAccount": {"accountUuid": "a", "organizationUuid": "o"},
                                                            "tipsHistory": {}}))
        with self.assertRaisesRegex(Conflict, "signed out"):
            self.acc.adopt("claude/work", running=lambda: [7])
        self.assertTrue(home.exists())
        self.assertTrue(self.acc.adopt("claude/work", running=lambda: [])["moved"])
        self.assertFalse(home.exists())
        self.assertEqual(self.acc.default("claude"), "claude/work")
        self.assertEqual(self.acc.default_env(), {"CLAUDE_CONFIG_DIR": str(self.root / "claude" / "work")})
        self.assertEqual(set(json.loads((self.root / "claude" / "work" / ".claude.json").read_text())), {"oauthAccount"})

        # Another container of the machine, signed in to the same account, then to another one.
        elsewhere = Accounts(self.config, home=self.tmp / "home2", container=True)
        (elsewhere.home / ".claude").mkdir(parents=True)
        with self.assertRaisesRegex(UsageError, "one home path"):  # its links would take the first one's place
            elsewhere.build("claude/work")
        self.home.rename(self.tmp / "first")  # the second container's home has the same path
        other = Accounts(self.config, home=self.home, container=True)
        (other.home / ".claude").mkdir(parents=True)
        (other.home / ".claude" / ".credentials.json").write_text(claude_login("second"))
        (other.home / ".claude.json").write_text(json.dumps({"oauthAccount": {"accountUuid": "a", "organizationUuid": "o"}}))
        with self.assertRaisesRegex(Conflict, "claude/work already"):
            other.adopt("claude/private", running=lambda: [])
        self.assertEqual(other.adopt("claude/work", running=lambda: []), {"account": "claude/work", "moved": False, "default": True})
        self.assertIn("made-up-one", self.acc.login_file("claude/work").read_text())
        (other.home / ".claude.json").write_text(json.dumps({"oauthAccount": {"accountUuid": "b", "organizationUuid": "o"}}))
        with self.assertRaisesRegex(Conflict, "another login"):
            other.adopt("claude/work", running=lambda: [])

    def test_nothing_to_adopt(self) -> None:
        with self.assertRaises(NotFound):
            self.acc.adopt("codex/work")

    def test_codex_hooks_need_the_users_trust(self) -> None:
        self.sign_in("codex/work")
        seen: list[dict[str, str]] = []

        def trust(cwd: Path, *, env: dict[str, str]) -> list[dict[str, str]]:
            seen.append(env)
            return [{**TRUSTED[0], "state": "untrusted"}]

        with self.assertRaisesRegex(UsageError, "approve them"):
            self.acc.check("codex/work", str(self.tmp), trust=trust)
        self.assertEqual(seen[0]["CODEX_HOME"], str(self.acc.config_dir("codex/work")))
        self.acc.check("codex/work", str(self.tmp), trust=lambda cwd, env: TRUSTED)

    def test_the_command_prints_no_login(self) -> None:
        (self.tmp / "dasteam").mkdir(exist_ok=True)
        (self.tmp / "dasteam" / "config.toml").write_text(f'[accounts]\nroot = "{self.root}"\n')
        (self.home / ".codex" / "auth.json").write_text(codex_login("secret-id"))
        out = io.StringIO()
        with mock.patch("dasteam.accounts.is_container", return_value=True), \
                mock.patch.dict(os.environ, {"HOME": str(self.home)}), redirect_stdout(out), redirect_stderr(out):
            codes = [run_cli(["--home", str(self.tmp / "dasteam"), "accounts", *a]) for a in
                     (["create", "claude/work"], ["adopt", "codex/main"], ["list"], ["check", "claude/work"], ["create", "agy/x"])]
        self.assertEqual(codes, [0, 0, 0, 1, 64])
        self.assertIn("codex/main: signed in", out.getvalue())
        self.assertNotIn("secret-id", out.getvalue())


class TestServers(AccountsCase):
    def test_waits_until_the_other_servers_let_the_thread_go(self) -> None:
        for a in ("codex/one", "codex/two"):
            self.acc.build(a)
        said: list[str] = []
        asked: list[str] = []
        held = {str(self.acc.socket("codex/two")): 2}

        def loaded(thread: str, sock: Path) -> bool:
            asked.append(str(sock))
            held[str(sock)] = held.get(str(sock), 0) - 1
            return held[str(sock)] >= 0

        self.acc.wait_released("T", "codex/one", say=said.append, loaded=loaded, poll_s=0)
        self.assertNotIn(str(self.acc.socket("codex/one")), asked)
        self.assertIn(str(self.home / ".codex" / "app-server-control" / "app-server-control.sock"), asked)
        self.assertEqual(len(said), 1)
        with self.assertRaisesRegex(UsageError, "still has the conversation open"):
            self.acc.wait_released("T", "codex/one", say=said.append, loaded=lambda t, s: True, timeout_s=0, poll_s=0)


class TestMember(AccountsCase):
    def setUp(self) -> None:
        super().setUp()
        self.config.managed = {"ssh_hosts": ["box"]}
        self.store = LocalStore(self.config)
        self.addCleanup(self.store.close)
        self.store.create_topic("alpha")
        self.store.create_managed_team(host="local", topic="alpha", socket="dasteam", bridge_token="t")
        self.mg = Managed(self.store, self.config, tmux=mock.Mock(socket="dasteam"), host="local", env={"PATH": "/bin"},
                          dasteam=["dasteam"])
        self.mg.accounts = self.acc
        self.mg.tmux.running.return_value = True
        self.mg.tmux.session_name.return_value = None

    def member(self, cli: str = "claude", **fields: Any) -> dict[str, Any]:
        return self.store.add_managed_member(topic="alpha", name="Ada", cli=cli, role="developer", cwd=str(self.tmp), **fields)

    def stored(self) -> str | None:
        return self.store.managed_member(topic="alpha", name="Ada")["account"]

    def launch(self) -> tuple[list[str], dict[str, str]]:
        with mock.patch("os.execvpe") as execvpe, mock.patch("os.chdir"), mock.patch.object(self.mg, "_enter_cgroup"), \
                redirect_stdout(io.StringIO()):
            self.mg.run("alpha", "Ada")
        return execvpe.call_args.args[1], execvpe.call_args.args[2]

    def test_store_field(self) -> None:
        self.assertIn("set_managed_member_account", ALLOWED_RPC_METHODS)
        self.assertIsNone(self.member()["account"])
        self.assertEqual(self.store.set_managed_member_account(topic="alpha", name="ada", account="claude/work")["account"],
                         "claude/work")
        for bad in ("codex/work", "claude/A", "gateway/x"):
            with self.subTest(bad=bad), self.assertRaises(UsageError):
                self.store.set_managed_member_account(topic="alpha", name="Ada", account=bad)
        self.assertIsNone(self.store.set_managed_member_account(topic="alpha", name="Ada", account=None)["account"])
        with self.assertRaises(NotFound):
            self.store.set_managed_member_account(topic="alpha", name="Nobody", account=None)

    def test_an_older_database_gets_the_column(self) -> None:
        with sqlite3.connect(self.store.db_path) as conn:
            conn.execute("ALTER TABLE managed_members DROP COLUMN account")
            conn.execute("PRAGMA user_version = 61")
        conn.close()
        st = LocalStore(self.config)
        self.addCleanup(st.close)
        self.assertIn("account", {r["name"] for r in st.query_sql("PRAGMA table_info(managed_members)")})

    def test_restart_on_an_account_is_refused_before_anything_ends(self) -> None:
        self.member()
        with mock.patch.object(self.mg, "_stop") as stop, self.assertRaisesRegex(UsageError, "not signed in"):
            self.mg.restart("Ada", account="work")
        stop.assert_not_called()
        self.assertIsNone(self.stored())

    def test_restart_records_the_account_and_takes_it_back_when_the_cli_stays(self) -> None:
        self.member()
        self.sign_in("claude/work")
        with mock.patch.object(self.mg, "_stop", side_effect=UsageError("did not exit")), self.assertRaises(UsageError):
            self.mg.restart("Ada", account="work")
        self.assertIsNone(self.stored())
        self.assertEqual(self.mg.restart("Ada", account="work")["account"], "claude/work")
        self.assertEqual(self.stored(), "claude/work")
        self.mg.restart("Ada")
        self.assertEqual(self.stored(), "claude/work")
        self.assertIsNone(self.mg.restart("Ada", account="none")["account"])
        self.assertIsNone(self.stored())

    def test_a_member_that_does_not_start_again_says_which_account_it_is_on(self) -> None:
        self.member()
        self.sign_in("claude/work")
        with mock.patch.object(self.mg, "start", side_effect=UsageError("no server")), \
                self.assertRaisesRegex(UsageError, "no server.*on account claude/work now.*managed start Ada"):
            self.mg.restart("Ada", account="work")
        self.assertEqual(self.stored(), "claude/work")
        with mock.patch.object(self.mg, "start", side_effect=UsageError("no server")), \
                mock.patch.object(self.mg, "_move_to_host", return_value={"host": "box"}), \
                self.assertRaisesRegex(UsageError, "its host's own login now"):
            self.mg.restart("Ada", account="none", host="box")
        self.assertIsNone(self.stored())

    def test_a_remote_members_account_is_checked_on_its_host(self) -> None:
        self.member(host="box")
        with mock.patch.object(Managed, "run_bounded", return_value=(1, b"", "dasteam accounts: claude/work is not signed in")), \
                self.assertRaisesRegex(UsageError, "^box: claude/work is not signed in"):
            self.mg.restart("Ada", account="work")
        with mock.patch.object(Managed, "run_bounded", return_value=(0, b"", "")) as ssh:
            self.mg.restart("Ada", account="work")
        self.assertEqual(ssh.call_args.args[0][-1], f"dasteam accounts check claude/work --cwd {self.tmp}")
        self.assertEqual(self.stored(), "claude/work")

    def test_restart_on_another_host_checks_the_account_there(self) -> None:
        self.member()
        with mock.patch.object(self.mg, "remote_dirs"), mock.patch.object(self.mg, "_stop") as stop, \
                mock.patch.object(Managed, "run_bounded", return_value=(64, b"", "")), \
                self.assertRaisesRegex(UsageError, "older dasteam"):
            self.mg.restart("Ada", account="work", host="box", fresh=True)
        stop.assert_not_called()
        m = self.store.managed_member(topic="alpha", name="Ada")
        self.assertEqual((m["account"], m["host"]), (None, None))

    def test_a_gateway_member_has_no_account(self) -> None:
        self.member(proxy="prod")
        with self.assertRaisesRegex(UsageError, "gateway"):
            self.mg.restart("Ada", account="work")
        with self.assertRaisesRegex(UsageError, "--proxy"):
            self.mg.add("Bob", cli="claude", role="developer", cwd=str(self.tmp), proxy="prod", account="work")

    def test_add_with_an_account(self) -> None:
        self.sign_in("claude/work")
        self.assertEqual(self.mg.add("Bob", cli="claude", role="developer", cwd=str(self.tmp), account="work")["account"],
                         "claude/work")
        with self.assertRaisesRegex(UsageError, "not signed in"):
            self.mg.add("Eve", cli="claude", role="developer", cwd=str(self.tmp), account="nine")
        self.assertIsNone(self.store.managed_member(topic="alpha", name="Eve"))

    def test_launch_of_claude(self) -> None:
        self.member()
        self.mg.env["CLAUDE_CONFIG_DIR"] = str(self.root / "claude" / "of-the-caller")
        self.assertNotIn("CLAUDE_CONFIG_DIR", self.launch()[1])
        self.mg.env["CLAUDE_CONFIG_DIR"] = "/the/users/own"
        self.assertEqual(self.launch()[1]["CLAUDE_CONFIG_DIR"], "/the/users/own")
        self.sign_in("claude/work")
        self.sign_in("claude/main")
        self.acc._make_default("claude", "claude/main")
        self.assertEqual(self.launch()[1]["CLAUDE_CONFIG_DIR"], str(self.root / "claude" / "main"))
        self.store.set_managed_member_account(topic="alpha", name="Ada", account="claude/work")
        self.assertEqual(self.launch()[1]["CLAUDE_CONFIG_DIR"], str(self.root / "claude" / "work"))

    def test_launch_of_codex_on_its_accounts_server(self) -> None:
        self.member("codex", account="codex/work")
        self.sign_in("codex/work")
        with mock.patch.object(self.acc, "start_server") as server:
            argv, env = self.launch()
        home = str(self.acc.config_dir("codex/work"))
        self.assertEqual(env["CODEX_HOME"], home)
        self.assertIn(f"unix://{home}/app-server-control/app-server-control.sock", argv)
        self.assertIn(f"shell_environment_policy.set.CODEX_HOME={json.dumps(home)}", argv)
        account, server_env = server.call_args.args
        self.assertEqual(account, "codex/work")
        self.assertNotIn("DASTEAM_MANAGED", server_env)
        self.assertEqual(server_env["DASTEAM_HOME"], str(self.config.home))

    def test_a_launch_that_cannot_have_its_account_starts_nothing(self) -> None:
        self.member(account="claude/gone")
        err = io.StringIO()
        with mock.patch("os.execvpe") as execvpe, redirect_stderr(err):
            self.assertEqual(self.mg.run("alpha", "Ada"), 1)
        execvpe.assert_not_called()
        self.assertIn("not signed in", err.getvalue())

    def test_the_hosts_limits_are_not_an_accounts(self) -> None:
        self.assertEqual(account_of("local", {"cli": "claude", "account": None}), ("local", "claude"))
        self.assertEqual(account_of("local", {"cli": "claude", "account": "claude/work"}), ("local", "claude/work"))


class TestState(AccountsCase):
    def test_what_the_bridge_publishes_has_no_login(self) -> None:
        self.sign_in("codex/work", "secret-id")
        self.sign_in("claude/work", "secret-token")  # a login that does not tell whose it is
        self.acc.build("claude/new")
        state = self.acc.state()
        rows = {r["account"]: r for r in state["accounts"]}
        self.assertEqual([rows[a]["signed_in"] for a in ("claude/new", "claude/work", "codex/work")], [False, True, True])
        self.assertRegex(rows["codex/work"]["who"], "^[0-9a-f]{16}$")
        self.assertIsNone(rows["claude/work"]["who"])
        self.assertNotIn("secret", json.dumps(state))
        self.assertEqual(self.acc.reading_env("codex/work"), self.acc.env("codex/work"))
        with self.assertRaisesRegex(UsageError, "^not signed in$"):
            self.acc.reading_env("claude/new")


if __name__ == "__main__":
    unittest.main()
