# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`scripts/create-workspace` and `scripts/create-docker-workspace` (docs/workspace.md,
docs/docker-workspace.md): what a repository argument means, the workspace the first one makes and
keeps, and the Docker commands the second one runs."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.util import UsageError
from dasteam.workspace import create as native
from dasteam.workspace import docker as dock
from dasteam.workspace.create import Repo, parse_env, parse_repo, parse_repos

ROOT = Path(__file__).resolve().parents[1]


def commit(path: Path, files: dict[str, str], *, origin: str | None = None) -> None:
    for name, text in files.items():
        (path / name).parent.mkdir(parents=True, exist_ok=True)
        (path / name).write_text(text, encoding="utf-8")
    run = lambda *a: subprocess.run(["git", "-C", str(path), *a], check=True, capture_output=True)  # noqa: E731
    run("init", "--quiet")
    run("add", "--all")
    run("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "--quiet", "-m", "first")
    if origin:
        run("remote", "add", "origin", origin)


class TestArguments(unittest.TestCase):
    def test_repository_forms(self) -> None:
        for spec, want in {
            "o/app": Repo("app", "https://github.com/o/app.git"),
            "https://h.example/x/app.git": Repo("app", "https://h.example/x/app.git"),
            "git@h.example:o/app.git": Repo("app", "git@h.example:o/app.git"),
            "ssh://git@h.example/o/app/": Repo("app", "ssh://git@h.example/o/app/"),
            "/srv/app.git": Repo("app", "/srv/app.git"),
            "mine=o/app": Repo("mine", "https://github.com/o/app.git"),
            "https://h.example/app?ref=1": None,
        }.items():
            with self.subTest(spec=spec):
                if want is None:
                    self.assertRaises(UsageError, parse_repo, spec)
                else:
                    self.assertEqual(parse_repo(spec), want)

    def test_refused_repositories(self) -> None:
        for spec in ("app", "", "-x", "state=o/app", "o/dasteam", "o/venv"):
            with self.subTest(spec=spec):
                self.assertRaises(UsageError, parse_repo, spec)
        self.assertRaises(UsageError, parse_repos, ["a/app", "b/app"])

    def test_variables(self) -> None:
        self.assertEqual(parse_env(["A=1=2", "B="]), {"A": "1=2", "B": ""})
        for item in ("A", "1A=x", "A=x\ny", "PATH=/x", "DASTEAM_HOME=/x"):
            with self.subTest(item=item):
                self.assertRaises(UsageError, parse_env, [item])


class TestCreate(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name).resolve()
        self.root = self.tmp / "my team"
        self.home = self.tmp / "home"
        self.home.mkdir()
        dasteam = self.tmp / "src-dasteam"
        commit(dasteam, {"bin/dasteam": "", "skills/team/SKILL.md": "t", "skills/queue/SKILL.md": "q"},
               origin="https://h.example/dasteam.git")
        commit(self.tmp / "app", {".agents/skills/app/SKILL.md": "a", "CLAUDE.md": "c", "AGENTS.md": "a"},
               origin="https://h.example/app.git")
        commit(self.tmp / "lib", {".claude/skills/app/SKILL.md": "other", "AGENTS.md": "a"})
        for patch in (mock.patch.object(native, "CHECKOUT", dasteam), mock.patch.dict(os.environ, HOME=str(self.home))):
            patch.start()
            self.addCleanup(patch.stop)

    def create(self, *repos: str, **kw: object) -> list[str]:
        specs = [str(self.tmp / r) for r in repos]
        return native.create(self.root, parse_repos(specs), kw.pop("env", {}), psutil=False, **kw)  # type: ignore[arg-type]

    def test_a_workspace(self) -> None:
        self.create("app", env={"APP": "it's here"})
        cfg = load_config(home=self.root / "state", allow_unsafe_fs=True)
        self.assertEqual((cfg.url, cfg.machine.remote, cfg.machine.checkouts, cfg.queues["default"].git_root),
                         (None, str(self.root / "git"), str(self.root / "work"), str(self.root / "git")))
        self.assertTrue(cfg.queues["default"].worker.present)
        out = subprocess.run(["sh", "-c", '. "$1"; command -v dasteam; echo "$DASTEAM_HOME|$APP|${DASTEAM_URL-unset}"',
                              "sh", str(self.root / "env.sh")], check=True, capture_output=True, text=True,
                             env={**os.environ, "DASTEAM_URL": "http://elsewhere"}).stdout.splitlines()
        # `command -v` needs an executable, which the stand-in checkout's launcher is not.
        self.assertEqual(out[-1], f"{self.root / 'state'}|it's here|unset")
        self.assertEqual((self.root / "venv/bin/dasteam").resolve(), self.root / "dasteam/bin/dasteam")
        self.assertEqual((self.root / "CLAUDE.md").read_text(), "@AGENTS.md\n@app/CLAUDE.md\n")
        local = json.loads((self.root / ".claude/settings.local.json").read_text())
        self.assertEqual(local["env"], {"DASTEAM_HOME": str(self.root / "state"), "APP": "it's here"})
        self.assertIn("./state/config.toml", local["sandbox"]["filesystem"]["denyWrite"])
        self.assertEqual(native.upstream(self.root / "app"), "https://h.example/app.git")

    def test_the_clis_are_wired_in_the_project_and_not_in_the_home(self) -> None:
        self.create("app")
        for cli, path in {"claude": ".claude/settings.json", "codex": ".codex/hooks.json"}.items():
            hooks = json.loads((self.root / path).read_text())["hooks"]
            expected = {
                "Stop",
                "SubagentStart",
                "SubagentStop",
                "PreToolUse",
                "PostToolUse",
                "SessionStart",
                "PostCompact",
            }
            if cli == "claude":
                expected.add("PreCompact")
            self.assertEqual(set(hooks), expected)
            self.assertEqual(hooks["Stop"][0]["hooks"][0]["command"],
                             f"'{self.root}/dasteam/bin/dasteam' hook stop {cli}")
        agy = json.loads((self.root / ".agents/hooks.json").read_text())
        self.assertTrue(agy["mailbox-stop"]["Stop"][0]["command"].endswith("hook stop agy"))
        self.assertTrue(agy["dasteam-subagent"]["SessionStart"][0]["command"].endswith("hook subagent-start agy"))
        self.assertIn("hook subagent-guard agy", agy["dasteam-subagent"]["PreToolUse"][0]["hooks"][0]["command"])
        self.assertEqual(agy["dasteam-subagent"]["PostToolUse"][0]["matcher"], "manage_subagents")
        self.assertTrue(agy["dasteam-subagent"]["PostToolUse"][0]["hooks"][0]["command"].endswith("hook subagent-stop agy"))
        self.assertTrue(agy["dasteam-compaction"]["PreInvocation"][0]["command"].endswith("hook compact agy"))
        for top in (".claude", ".agents"):
            self.assertEqual({p.parent.name for p in (self.root / top / "skills").glob("*/SKILL.md")},
                             {"team", "queue", "app"})
        self.assertEqual(list(self.home.iterdir()), [])

    def test_a_second_run_keeps_what_exists_and_adds_a_repository(self) -> None:
        self.create("app")
        kept = {}
        for name in ("env.sh", "state/config.toml", "AGENTS.md", ".claude/settings.local.json"):
            with (self.root / name).open("a") as f:
                f.write("\n")
            kept[name] = (self.root / name).read_text()
        hooks = (self.root / ".claude/settings.json").read_text()
        said = self.create("app", "lib", env={"X": "1"})
        self.assertEqual({n: (self.root / n).read_text() for n in kept}, kept)
        self.assertEqual((self.root / ".claude/settings.json").read_text(), hooks)
        self.assertEqual((self.root / "CLAUDE.md").read_text(), "@AGENTS.md\n@app/CLAUDE.md\n@lib/AGENTS.md\n")
        self.assertTrue(any(s.startswith("--env not applied") for s in said))
        # The first repository's skill of a name stays.
        self.assertTrue(any(s.startswith("skill app of lib not linked") for s in said))
        self.assertEqual((self.root / ".claude/skills/app/SKILL.md").read_text(), "a")

    def test_in_a_container(self) -> None:
        self.create("app", container=True, port=9000)
        self.assertNotIn("sandbox", json.loads((self.root / ".claude/settings.local.json").read_text()))
        self.assertIn('listen = "0.0.0.0:9000"', (self.root / "state/config.toml").read_text())

    def test_small_machines_reserve_less_memory(self) -> None:
        for total, reserve in ((64.0, 8.0), (8.0, 2.0), (2.0, 1.0)):
            text = native.config_toml(self.root, listen=None, mem_total_gib=total)
            self.assertIn(f"mem_reserve_gib = {reserve}\nmem_kill_gib = {reserve / 2}\n", text)

    def test_refused_before_anything_is_written(self) -> None:
        self.root.mkdir()
        (self.root / "notes.txt").write_text("mine")
        with self.assertRaisesRegex(UsageError, "not empty and not a workspace"):
            self.create("app")
        self.assertEqual([p.name for p in self.root.iterdir()], ["notes.txt"])
        (self.root / "notes.txt").unlink()
        user = self.home / ".config/dasteam/config.toml"
        user.parent.mkdir(parents=True)
        user.write_text('url = "http://elsewhere:7742"\n')
        with self.assertRaisesRegex(UsageError, "would use that store"):
            self.create("app")
        self.assertEqual(list(self.root.iterdir()), [])


class TestDocker(unittest.TestCase):
    def run_main(self, *argv: str, existing: dict[str, str] | None = None, fail: str | None = None) -> tuple[int, list[list[str]], str]:
        """The exit status, the `docker` commands and stderr of one run against a stand-in `docker`."""
        calls: list[list[str]] = []

        def docker(*args: str, quiet: bool = False) -> str:
            calls.append(list(args))
            if args[0] == fail:
                raise UsageError(f"docker {args[0]} failed")
            return (existing or {}).get(args[0], "")

        err = io.StringIO()
        with mock.patch.object(dock, "docker", docker), mock.patch.object(dock, "clone") as clone, \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            code = dock.main(list(argv))
        self.checkouts = [c.kwargs for c in clone.call_args_list]
        return code, calls, err.getvalue()

    def test_what_it_runs(self) -> None:
        code, calls, _ = self.run_main("team-a", "o/app", "--port", "9000", "--memory", "8g", "--env", "A={root}/app")
        self.assertEqual(code, 0)
        run = next(c for c in calls if c[0] == "run")
        self.assertIn("127.0.0.1:9000:9000", run)
        self.assertIn("team-a-work:/work", run)
        self.assertEqual(run[run.index("--memory") + 1], "8g")
        self.assertEqual([c[-1] for c in calls if c[0] == "cp"], ["team-a:/work/dasteam", "team-a:/work/app"])
        self.assertEqual(self.checkouts, [{"checkout": False}] * 2)  # files are written in the container
        inner = next(c for c in calls if "/work/dasteam/scripts/create-workspace" in c)
        self.assertEqual(inner[inner.index("/work"):], ["/work", "--container", "--port", "9000", "--env", "A={root}/app",
                                                        "app=https://unused.invalid/app"])
        self.assertEqual(calls[-1], ["restart", "team-a"])

    def test_an_existing_container_or_volume_is_left_alone(self) -> None:
        for existing in ({"ps": "x\nteam-a"}, {"volume": "team-a-home"}):
            code, calls, err = self.run_main("team-a", "o/app", existing=existing)
            self.assertEqual((code, "exists" in err), (1, True))
            self.assertLessEqual({c[0] for c in calls}, {"version", "ps", "volume"})

    def test_a_failure_says_how_to_start_over_and_removes_nothing(self) -> None:
        code, calls, err = self.run_main("team-a", "o/app", fail="cp")
        self.assertEqual(code, 1)
        self.assertIn("docker volume rm team-a-work team-a-home", err)
        self.assertFalse([c for c in calls if c[0] == "rm" or c[:2] == ["volume", "rm"]])

    def test_a_bad_name_is_refused(self) -> None:
        self.assertEqual(self.run_main("Team A", "o/app")[:2], (1, []))

    def test_the_page_shows_the_same_container_options(self) -> None:
        """docs/docker-workspace.md creates the container again by hand."""
        page = (ROOT / "docs/docker-workspace.md").read_text(encoding="utf-8").replace("\\\n", " ")
        line = next(x for x in page.splitlines() if x.startswith("docker run "))
        self.assertEqual(line.split()[1:], dock.run_args("my-team", port=8765, memory=None, cpus=None))


class TestLaunchers(unittest.TestCase):
    def test_they_run_without_an_installed_package(self) -> None:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        for name in ("create-workspace", "create-docker-workspace"):
            proc = subprocess.run([str(ROOT / "scripts" / name), "--help"], env=env, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)


if __name__ == "__main__":
    unittest.main()
