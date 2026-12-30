# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`dasteam install` loses nothing of the user's: a hook file it cannot read stops it before the first
write, a file it changes is backed up, and a skill that is not DasTeam's stays unless `--force`."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.adapters.install import install_cli_integrations, install_project
from dasteam.cli import run_cli
from dasteam.util import UsageError

CHECKOUT = Path(__file__).resolve().parents[1]
HOOK_FILES = {
    "claude": ".claude/settings.json",
    "codex": ".codex/hooks.json",
    "agy": ".gemini/config/hooks.json",
    "grok": ".grok/hooks/dasteam.json",
}
SKILL_DIRS = {"claude": ".claude/skills", "codex": ".codex/skills", "agy": ".gemini/config/skills", "grok": ".grok/skills"}


def tree(root: Path) -> dict[str, str]:
    """Every path under `root` with its content or link target."""
    return {str(p.relative_to(root)): os.readlink(p) if p.is_symlink() else p.read_text("utf-8") if p.is_file() else ""
            for p in root.rglob("*")}


class TestInstallKeepsSettings(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve() / "home"
        self.home.mkdir()
        env = mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for var in ("DASTEAM_PREFIX", "GROK_HOME"):
            os.environ.pop(var, None)

    def write(self, rel: str, text: str) -> Path:
        path = self.home / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def assert_refused(self, naming: Path, targets: list[str], **kw: object) -> None:
        before = tree(self.home)
        for dry_run in (True, False):
            with self.assertRaises(UsageError) as cm:
                install_cli_integrations(targets, home_dir=self.home, dry_run=dry_run, **kw)  # type: ignore[arg-type]
            self.assertIn(str(naming), str(cm.exception))
            self.assertNotIn("\n", str(cm.exception))
        self.assertEqual(tree(self.home), before)

    def test_unreadable_hook_file_stops_before_any_write(self) -> None:
        for cli, rel in HOOK_FILES.items():
            for text in ('{"model": "x", // mine\n}', "[1]"):
                with self.subTest(cli=cli, text=text):
                    path = self.write(rel, text)
                    self.assert_refused(path, ["all"])  # the other CLIs are not half installed either
                    path.unlink()

    def test_unexpected_shape_is_refused(self) -> None:
        for cli, text in (("claude", '{"hooks": []}'), ("codex", '{"hooks": {"Stop": {}}}'),
                          ("agy", '{"mailbox-stop": "mine"}'), ("grok", '{"hooks": null}')):
            with self.subTest(cli=cli):
                self.assert_refused(self.write(HOOK_FILES[cli], text), [cli])

    def test_empty_hook_file_is_filled(self) -> None:
        path = self.write(HOOK_FILES["claude"], "\n")
        install_cli_integrations(["claude"], home_dir=self.home)
        self.assertIn("Stop", json.loads(path.read_text(encoding="utf-8"))["hooks"])

    def test_backup_before_a_write_only(self) -> None:
        for cli, rel in HOOK_FILES.items():
            with self.subTest(cli=cli):
                path = self.write(rel, '{"mine": 1}')
                path.chmod(0o600)
                actions = install_cli_integrations([cli], home_dir=self.home)
                backups = list(path.parent.glob(f"{path.name}.before-dasteam-*"))
                self.assertEqual([b.read_text(encoding="utf-8") for b in backups], ['{"mine": 1}'])
                self.assertEqual(backups[0].stat().st_mode & 0o777, 0o600)
                self.assertIn(f"backed up {path} to {backups[0]}", actions)
                self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["mine"], 1)
                install_cli_integrations([cli], home_dir=self.home)  # nothing to change: no second backup
                self.assertEqual(list(path.parent.glob(f"{path.name}.before-dasteam-*")), backups)

    def test_backup_of_a_shared_file_is_beside_the_file(self) -> None:
        shared = self.write("shared/settings.json", '{"mine": 1}')
        link = self.home / HOOK_FILES["claude"]
        link.parent.mkdir()
        link.symlink_to(shared)
        install_cli_integrations(["claude"], home_dir=self.home)
        self.assertTrue(link.is_symlink())
        self.assertEqual(len(list(shared.parent.glob("settings.json.before-dasteam-*"))), 1)

    def test_users_own_skill_is_kept_unless_forced(self) -> None:
        for cli, rel in SKILL_DIRS.items():
            with self.subTest(cli=cli):
                own = self.write(f"{rel}/queue/SKILL.md", "mine").parent
                self.assert_refused(own, ["all"])
                install_cli_integrations([cli], home_dir=self.home, force=True)
                self.assertEqual(own.resolve(), CHECKOUT / "skills" / "queue")

    def test_link_to_users_own_skill_is_kept(self) -> None:
        own = self.write("dotfiles/skills/team/SKILL.md", "mine").parent
        link = self.home / ".claude/skills/team"
        link.parent.mkdir(parents=True)
        link.symlink_to(own)
        self.assert_refused(link, ["claude"])

    def test_links_of_another_or_moved_install_are_repointed(self) -> None:
        self.write("old/bin/dasteam", "")
        old = self.write("old/skills/team/SKILL.md", "old").parent
        skills = self.home / ".claude/skills"
        skills.mkdir(parents=True)
        (skills / "team").symlink_to(old)
        (skills / "queue").symlink_to(self.home / "gone/skills/queue")
        install_cli_integrations(["claude"], home_dir=self.home)
        for name in ("team", "queue"):
            self.assertEqual((skills / name).resolve(), CHECKOUT / "skills" / name)

    def test_prefix_with_someone_elses_skills_is_refused(self) -> None:
        prefix = self.home / "prefix"
        own = self.write("prefix/skills/mine/SKILL.md", "mine")
        self.assert_refused(prefix / "skills", [], prefix=prefix)
        install_cli_integrations([], prefix=prefix, force=True)
        self.assertFalse(own.exists())
        install_cli_integrations([], prefix=prefix)  # ours now: an update needs no --force

    def test_project_install_stops_before_any_write(self) -> None:
        path = self.write(".agents/hooks.json", "{,}")  # the last file it handles
        before = tree(self.home)
        with self.assertRaisesRegex(UsageError, "hooks.json"):
            install_project(self.home, CHECKOUT)
        self.assertEqual(tree(self.home), before)
        self.assertTrue(path.is_file())

    def test_command_reports_one_line_and_takes_force(self) -> None:
        self.write(".claude/skills/team/SKILL.md", "mine")
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"HOME": str(self.home), "DASTEAM_HOME": str(self.home / "state")}), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(run_cli(["install", "--cli", "claude"]), 64)
            self.assertEqual(len(err.getvalue().splitlines()), 1, err.getvalue())
            self.assertIn("--force", err.getvalue())
            self.assertEqual(run_cli(["install", "--cli", "claude", "--force"]), 0)
        self.assertTrue((self.home / ".claude/skills/team").is_symlink())

    def test_users_own_bin_file_is_kept_unless_forced(self) -> None:
        prefix = self.home / "prefix"
        bin_dir = self.home / "bin"
        own_msg = self.write("bin/msg", "#!/bin/sh\necho mine\n")
        own_queue = self.write("bin/queue", "#!/bin/sh\necho mine\n")
        for p in (own_msg, own_queue):
            p.chmod(0o755)
        with self.assertRaisesRegex(UsageError, "is not DasTeam's command"):
            install_cli_integrations([], prefix=prefix, bin_dir=bin_dir)
        self.assertEqual(own_msg.read_text(encoding="utf-8"), "#!/bin/sh\necho mine\n")
        self.assertEqual(own_queue.read_text(encoding="utf-8"), "#!/bin/sh\necho mine\n")
        # Replacing with --force succeeds; subsequent updates need no --force.
        install_cli_integrations([], prefix=prefix, bin_dir=bin_dir, force=True)
        self.assertTrue(own_msg.is_symlink())
        self.assertEqual(own_msg.resolve(), (prefix / "bin" / "msg").resolve())
        install_cli_integrations([], prefix=prefix, bin_dir=bin_dir)

    def test_bin_links_of_another_or_moved_install_are_repointed(self) -> None:
        prefix = self.home / "prefix"
        bin_dir = self.home / "bin"
        self.write("old/bin/dasteam", "")
        old_msg = self.write("old/bin/msg", "")
        bin_dir.mkdir(parents=True)
        (bin_dir / "msg").symlink_to(old_msg)
        (bin_dir / "queue").symlink_to(self.home / "gone/bin/queue")
        install_cli_integrations([], prefix=prefix, bin_dir=bin_dir)
        for name in ("msg", "queue"):
            self.assertEqual((bin_dir / name).resolve(), (prefix / "bin" / name).resolve())


if __name__ == "__main__":
    unittest.main()
