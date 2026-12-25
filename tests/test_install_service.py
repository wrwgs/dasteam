# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam install --service` / `--remove-service`: LaunchAgent plist (Linux+macOS) and Linux guidance."""

from __future__ import annotations

import io
import os
import plistlib
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.cli import run_cli
from dasteam.platform import service


class TestInstallService(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.user_home = Path(self.tmp.name) / "user"
        self.dasteam_home = Path(self.tmp.name) / "dasteam"
        self.xdg_home = Path(self.tmp.name) / "xdg"
        self.user_home.mkdir()
        self.dasteam_home.mkdir()
        self.xdg_home.mkdir()
        env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
        env.update({
            "HOME": str(self.user_home),
            "XDG_CONFIG_HOME": str(self.xdg_home),
            "DASTEAM_HOME": str(self.dasteam_home),
            "DASTEAM_ALLOW_UNSAFE_FS": "1",
        })
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))

    def _run(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            rc = run_cli(list(argv))
        return rc, out.getvalue()

    def test_plist_content_runs_on_all_platforms(self) -> None:
        logs = self.dasteam_home / "logs"
        xml = service.render_launch_agent(logs)
        parsed = plistlib.loads(xml.encode("utf-8"))
        self.assertEqual(parsed, {
            "Label": service.DEFAULT_LABEL,
            "ProgramArguments": ["/bin/zsh", "-lc", "dasteam up && dasteam managed restore --all"],
            "RunAtLoad": True,
            "KeepAlive": {"SuccessfulExit": False},
            "ThrottleInterval": 30,
            "AbandonProcessGroup": True,
            "StandardOutPath": str(logs / "launchagent.log"),
            "StandardErrorPath": str(logs / "launchagent.log"),
        })

        xml_no_managed = service.render_launch_agent(logs, managed=False)
        parsed_no_managed = plistlib.loads(xml_no_managed.encode("utf-8"))
        self.assertEqual(parsed_no_managed["ProgramArguments"], ["/bin/zsh", "-lc", "dasteam up"])

    def test_the_workers_unit_delegates_its_cgroup(self) -> None:
        unit = service.render_systemd_unit(user="worker", queue_cmd="/opt/dasteam/bin/queue")
        lines = unit.splitlines()
        # The worker moves itself into `<unit>/dasteam/ctl`: the unit's cgroup is its own, with the
        # controllers, and systemd starts the worker below it, so that a restart does not fail while
        # a shard of the stopped worker runs (219/CGROUP).
        self.assertIn("Delegate=yes", lines)
        self.assertIn(f"DelegateSubgroup={service.DELEGATE_SUBGROUP}", lines)
        self.assertNotEqual(service.DELEGATE_SUBGROUP, "dasteam")  # the worker's own name for its subgroup
        self.assertIn("User=worker", lines)
        self.assertIn("ExecStart=/opt/dasteam/bin/queue worker --queue default", lines)
        self.assertNotIn("--host-cgroups", unit)  # host_cgroups is the home's config, not a flag
        self.assertIn("KillMode=process", lines)  # a restart leaves the running shards

    def test_the_guidance_prints_the_unit_it_does_not_install(self) -> None:
        with mock.patch.object(sys, "platform", "linux"), \
                mock.patch.object(service.shutil, "which", return_value="/opt/dasteam/bin/queue"), \
                mock.patch.object(service.getpass, "getuser", return_value="worker"):
            lines = service.linux_guidance()
        self.assertIn("  [Service]", lines)
        self.assertIn("  DelegateSubgroup=main", lines)
        self.assertIn("  ExecStart=/opt/dasteam/bin/queue worker --queue default", lines)

    def test_macos_service_dry_run_install_and_remove(self) -> None:
        plist_path = self.user_home / "Library" / "LaunchAgents" / f"{service.DEFAULT_LABEL}.plist"
        uid = os.getuid()
        domain = f"gui/{uid}"
        ok = subprocess.CompletedProcess([], 0, "", "")

        with mock.patch.object(sys, "platform", "darwin"), \
                mock.patch.object(service.subprocess, "run", return_value=ok) as run_mock:
            # 1. --dry-run prints valid XML plist and touches nothing (no plist, no launchctl, no CLI hooks)
            rc, out = self._run("install", "--service", "--dry-run")
            self.assertEqual(rc, 0, out)
            parsed = plistlib.loads(out.encode("utf-8"))
            self.assertEqual(parsed["Label"], service.DEFAULT_LABEL)
            self.assertEqual(parsed["ProgramArguments"], ["/bin/zsh", "-lc", "dasteam up && dasteam managed restore --all"])
            self.assertEqual(parsed["KeepAlive"], {"SuccessfulExit": False})
            self.assertEqual(parsed["ThrottleInterval"], 30)
            self.assertTrue(parsed["RunAtLoad"])
            self.assertTrue(parsed["AbandonProcessGroup"])
            self.assertEqual(parsed["StandardOutPath"], str(self.dasteam_home / "logs" / "launchagent.log"))
            self.assertEqual(parsed["StandardErrorPath"], str(self.dasteam_home / "logs" / "launchagent.log"))
            self.assertFalse(plist_path.exists())
            self.assertFalse((self.user_home / ".claude").exists())
            run_mock.assert_not_called()

            # 2. --service writes plist, creates logs dir, boots out old copy and bootstraps into gui/<uid>
            rc, out = self._run("install", "--service")
            self.assertEqual(rc, 0, out)
            self.assertTrue(plist_path.is_file())
            self.assertTrue((self.dasteam_home / "logs").is_dir())
            self.assertFalse((self.user_home / ".claude").exists())
            on_disk = plistlib.loads(plist_path.read_bytes())
            self.assertEqual(on_disk, parsed)
            self.assertEqual(
                [call.args[0] for call in run_mock.call_args_list],
                [
                    ["launchctl", "bootout", f"{domain}/{service.DEFAULT_LABEL}"],
                    ["launchctl", "bootstrap", domain, str(plist_path)],
                ],
            )
            self.assertIn(f"wrote {plist_path}", out)
            self.assertIn(f"loaded {service.DEFAULT_LABEL} into {domain}", out)

            # 3. --remove-service --dry-run reports without deleting or calling launchctl
            run_mock.reset_mock()
            rc, out = self._run("install", "--remove-service", "--dry-run")
            self.assertEqual(rc, 0, out)
            self.assertIn(f"would unload {domain}/{service.DEFAULT_LABEL} and remove {plist_path}", out)
            self.assertTrue(plist_path.is_file())
            run_mock.assert_not_called()

            # 4. --remove-service boots out and unlinks plist
            rc, out = self._run("install", "--remove-service")
            self.assertEqual(rc, 0, out)
            self.assertFalse(plist_path.exists())
            run_mock.assert_called_once_with(
                ["launchctl", "bootout", f"{domain}/{service.DEFAULT_LABEL}"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertIn(f"removed {plist_path}", out)

            # 5. Second remove reports not installed
            rc, out = self._run("install", "--remove-service")
            self.assertEqual(rc, 0, out)
            self.assertIn("service not installed", out)

    def test_macos_managed_disabled_omits_restore_and_bootstrap_error_fails(self) -> None:
        (self.dasteam_home / "config.toml").write_text("[managed]\nenabled = false\n", encoding="utf-8")
        with mock.patch.object(sys, "platform", "darwin"):
            rc, out = self._run("install", "--service", "--dry-run")
            self.assertEqual(rc, 0, out)
            parsed = plistlib.loads(out.encode("utf-8"))
            self.assertEqual(parsed["ProgramArguments"], ["/bin/zsh", "-lc", "dasteam up"])

            fail = subprocess.CompletedProcess([], 5, "", "Bootstrap failed: 5")
            with mock.patch.object(service.subprocess, "run", side_effect=[subprocess.CompletedProcess([], 3, "", ""), fail]):
                rc, out = self._run("install", "--service")
                self.assertEqual(rc, 1, out)
                self.assertIn("launchctl bootstrap", out)
                self.assertIn("Bootstrap failed: 5", out)

    def test_linux_prints_guidance_and_writes_nothing(self) -> None:
        with mock.patch.object(sys, "platform", "linux"), \
                mock.patch.object(service.subprocess, "run") as run_mock:
            rc, out = self._run("install", "--service")
            self.assertEqual(rc, 0, out)
            self.assertIn("dasteam up && dasteam managed restore --all", out)
            self.assertIn("bin/dasteam-cgroup-setup", out)
            self.assertIn("Delegate=yes", out)  # the unit a systemd host runs its worker in
            self.assertFalse((self.user_home / "Library").exists())
            run_mock.assert_not_called()

            (self.dasteam_home / "config.toml").write_text("[managed]\nenabled = false\n", encoding="utf-8")
            rc, out = self._run("install", "--service")
            self.assertEqual(rc, 0, out)
            self.assertIn("  dasteam up\n", out)
            self.assertNotIn("managed restore", out)

            rc, out = self._run("install", "--remove-service")
            self.assertEqual(rc, 0, out)
            self.assertIn("macOS LaunchAgent", out)
            run_mock.assert_not_called()

    def test_service_with_editable_runs_install_and_service(self) -> None:
        prefix = Path(self.tmp.name) / "prefix"
        plist_path = self.user_home / "Library" / "LaunchAgents" / f"{service.DEFAULT_LABEL}.plist"
        ok = subprocess.CompletedProcess([], 0, "", "")

        with mock.patch.dict(os.environ, {"DASTEAM_PREFIX": str(prefix), "GROK_HOME": str(self.user_home / ".grok")}), \
                mock.patch.object(sys, "platform", "darwin"), \
                mock.patch.object(service.subprocess, "run", return_value=ok):
            rc, out = self._run("install", "--service", "--editable")
            self.assertEqual(rc, 0, out)
            self.assertTrue((prefix / "lib" / "dasteam").is_symlink(), out)
            self.assertTrue((prefix / "skills").is_symlink(), out)
            self.assertTrue((self.user_home / ".claude").exists(), out)
            self.assertTrue(plist_path.is_file(), out)
            self.assertIn("pkg: linked ", out)
            self.assertIn(f"wrote {plist_path}", out)

        with mock.patch.object(sys, "platform", "darwin"), \
                mock.patch("dasteam.cli.install_cli_integrations", return_value=["cli-editable"]) as cli_mock:
            rc, out = self._run("install", "--service", "--editable", "--dry-run")
            self.assertEqual(rc, 0, out)
            cli_mock.assert_called_once_with(
                ["all"],
                prefix=None,
                bin_dir=None,
                editable=True,
                dry_run=True,
            )
            self.assertIn("cli-editable", out)

    def test_service_and_remove_service_are_mutually_exclusive(self) -> None:
        rc, out = self._run("install", "--service", "--remove-service")
        self.assertEqual(rc, 64, out)
        self.assertIn("either --service or --remove-service", out)


if __name__ == "__main__":
    unittest.main()
