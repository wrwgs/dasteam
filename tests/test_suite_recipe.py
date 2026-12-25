# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The repository's full-suite queue recipe stays complete and runnable."""

import ast
import contextlib
import io
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from dasteam.config import load_config
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.graph import QueueGraph
from dasteam.store.db import LocalStore
from cluster import Cluster, GIT_ENV, git_server_toml, git_workspace, shard_log


ROOT = Path(__file__).resolve().parents[1]
FAILED_TEST_PREFIX = "unittest.loader._FailedTest."


def modules_in(shard: dict) -> list[str]:
    marker = shard["cmd"].index("--run")
    return shard["cmd"][marker + 1:]


def discovered_modules(suite: unittest.TestSuite) -> set[str]:
    """Return module names from real discovery, including its import-failure tests."""
    modules = set()
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            modules.update(discovered_modules(test))
        else:
            test_id = test.id()
            if test_id.startswith(FAILED_TEST_PREFIX):
                test_id = test_id.removeprefix(FAILED_TEST_PREFIX)
            modules.add(test_id.split(".", 1)[0])
    return modules


def source_capabilities(module: str) -> set[str]:
    """Read the same skip conditions from the test source, independently of a shard."""
    path = ROOT / "tests" / f"{module}.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    capabilities = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(
                alias.name.partition(".")[0] == "torch" for alias in node.names):
            capabilities.add("torch")
        if isinstance(node, ast.ImportFrom) and (node.module or "").partition(".")[0] == "torch":
            capabilities.add("torch")
        if (isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant)
                and isinstance(node.func, ast.Attribute)):
            capability = node.args[0].value
            if node.func.attr == "which" and capability == "node":
                capabilities.add("node")
            if node.func.attr == "find_spec" and capability == "torch":
                capabilities.add("torch")
            if node.func.attr == "get" and capability in ("DASTEAM_TEST_PLAYWRIGHT", "DASTEAM_TEST_CHROMIUM"):
                capabilities.add("browser")
    return capabilities


class TestSuiteRecipe(unittest.TestCase):
    def sharded_manifest(self) -> dict:
        graph = QueueGraph.load(ROOT / "queue.toml")
        manifest, _ = graph.compile_target("dasteam-suite")
        self.assertEqual(manifest["workspace"], str(ROOT))
        return manifest

    def test_shards_cover_exact_unittest_discovery(self) -> None:
        shards = self.sharded_manifest()["shards"]
        self.assertGreater(len(shards), 1)
        covered = [module for shard in shards for module in modules_in(shard)]
        loader = unittest.TestLoader()
        full = loader.discover(str(ROOT / "tests"), top_level_dir=str(ROOT / "tests"))
        self.assertEqual(len(covered), len(set(covered)), "a module occurs in more than one shard")
        self.assertEqual(set(covered), discovered_modules(full))

    def test_discovery_coverage_includes_an_import_failure(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tests = root / "tests"
            tests.mkdir()
            (tests / "test_broken.py").write_text(
                "import module_which_cannot_exist\n", encoding="utf-8")
            loader = unittest.TestLoader()
            full = loader.discover(str(tests), top_level_dir=str(tests))
            self.assertEqual(discovered_modules(full), {"test_broken"})
            generate = runpy.run_path(str(ROOT / "scripts" / "suite-shards"))["generate"]
            shards = generate(root)["shards"]
            self.assertEqual([name for shard in shards for name in modules_in(shard)], ["test_broken"])

    def test_shard_requirements_come_from_test_skips(self) -> None:
        for shard in self.sharded_manifest()["shards"]:
            group = modules_in(shard)
            expected = set().union(*(source_capabilities(module) for module in group))
            self.assertEqual(set(shard.get("requires", [])), expected, group)

    def test_sharded_discovery_count_equals_full_discovery(self) -> None:
        tests_dir = ROOT / "tests"
        loader = unittest.TestLoader()
        full = loader.discover(str(tests_dir), top_level_dir=str(tests_dir))
        sharded = unittest.TestSuite()
        for shard in self.sharded_manifest()["shards"]:
            for module in modules_in(shard):
                sharded.addTests(loader.discover(
                    str(tests_dir), pattern=f"{module}.py", top_level_dir=str(tests_dir)))
        self.assertGreater(full.countTestCases(), 0)
        self.assertEqual(sharded.countTestCases(), full.countTestCases())

    @mock.patch.dict(os.environ, clear=True)
    def test_module_execution_environment_is_hermetic(self) -> None:
        from dasteam.config import load_config

        with tempfile.TemporaryDirectory() as ambient:
            root = Path(ambient)
            xdg = root / "xdg"
            (xdg / "dasteam").mkdir(parents=True)
            (xdg / "dasteam" / "config.toml").write_text(
                '[machine]\nremote = "/ambient/git"\n', encoding="utf-8")
            os.environ.update({
                "HOME": str(root / "home"),
                "XDG_CONFIG_HOME": str(xdg),
                "XDG_DATA_HOME": str(root / "data"),
                "DASTEAM_HOME": str(root / "shared"),
                "DASTEAM_URL": "http://ambient.invalid",
                "DASTEAM_TEST_PLAYWRIGHT": "/explicit/browser/tool",
                "QUEUE_CAPABILITIES": "node,torch",
            })
            expected = dict(os.environ)
            harness = runpy.run_path(str(ROOT / "scripts" / "suite-shards"))
            with harness["isolated_test_environment"]():
                self.assertNotEqual(os.environ["XDG_CONFIG_HOME"], str(xdg))
                self.assertNotEqual(os.environ["HOME"], str(root / "home"))
                self.assertNotIn("DASTEAM_HOME", os.environ)
                self.assertNotIn("DASTEAM_URL", os.environ)
                self.assertNotIn("QUEUE_CAPABILITIES", os.environ)
                self.assertEqual(os.environ["DASTEAM_TEST_PLAYWRIGHT"], "/explicit/browser/tool")
                self.assertIsNone(load_config().machine.remote)
                created = Path(os.environ["XDG_CONFIG_HOME"]) / "dasteam"
                created.mkdir(parents=True)
                (created / "config.toml").write_text('[machine]\nremote = "/test/git"\n', encoding="utf-8")
                self.assertEqual(load_config().machine.remote, "/test/git")
            self.assertEqual(dict(os.environ), expected)

    def test_durations_are_valid_and_only_describe_discovered_modules(self) -> None:
        document = json.loads((ROOT / "tests" / "suite-durations.json").read_text(encoding="utf-8"))
        self.assertEqual(document["version"], 1)
        loader = unittest.TestLoader()
        full = loader.discover(str(ROOT / "tests"), top_level_dir=str(ROOT / "tests"))
        self.assertLessEqual(set(document["modules"]), discovered_modules(full))
        for module, record in document["modules"].items():
            self.assertGreaterEqual(record["seconds"], 0, module)
            self.assertGreater(record["tests"], 0, module)

    def test_generator_filters_requires_by_defined_capabilities(self) -> None:
        graph = QueueGraph.load(ROOT / "queue.toml")
        unfiltered = graph.compile_raw("dasteam-suite")
        by_module = {
            mod: set(sh.get("requires", []))
            for sh in unfiltered["shards"]
            for mod in modules_in(sh)
        }
        self.assertEqual(by_module["test_appearance_browser"], {"browser", "node"})
        self.assertEqual(by_module["test_terminal_visibility"], {"browser", "node"})
        self.assertIn("node", by_module["test_appearance"])
        self.assertIn("torch", by_module["test_trainer"])

        for defined in (
            {"node", "torch", "browser"},
            {"node", "torch"},
            {"node"},
            {"torch"},
            {"browser"},
            set(),
        ):
            with self.subTest(defined=sorted(defined)):
                raw = graph.compile_raw("dasteam-suite", capabilities=defined)
                expected_env = ",".join(sorted(defined))
                for shard in raw["shards"]:
                    group = modules_in(shard)
                    needed = set().union(*(source_capabilities(m) for m in group))
                    self.assertEqual(set(shard.get("requires", [])), needed & defined, group)
                    self.assertEqual(shard["env"]["QUEUE_CAPABILITIES"], expected_env)

    def test_run_groups_explained_skips_and_fails_on_unexplained_skip(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "scripts").mkdir()
            shutil.copy2(ROOT / "scripts" / "suite-shards", root / "scripts" / "suite-shards")
            tests = root / "tests"
            tests.mkdir()
            (tests / "__init__.py").write_text("", encoding="utf-8")
            (tests / "test_explained.py").write_text(
                "import unittest\n"
                "class T(unittest.TestCase):\n"
                "    def test_ok(self): self.assertTrue(True)\n"
                "    @unittest.skip('requires Node to exercise the dashboard JavaScript')\n"
                "    def test_node(self): pass\n"
                "    @unittest.skip('PyTorch is not installed (extra dasteam[train])')\n"
                "    def test_torch(self): pass\n"
                "    @unittest.skip('requires Node, Playwright and Chromium paths')\n"
                "    def test_browser(self): pass\n",
                encoding="utf-8",
            )
            (tests / "test_unexplained.py").write_text(
                "import unittest\n"
                "class T(unittest.TestCase):\n"
                "    @unittest.skip('temporary skip without capability')\n"
                "    def test_bad(self): pass\n",
                encoding="utf-8",
            )

            def run_shard(module: str, caps: str) -> subprocess.CompletedProcess[str]:
                env = {k: v for k, v in os.environ.items() if k != "QUEUE_CAPABILITIES"}
                env["QUEUE_CAPABILITIES"] = caps
                return subprocess.run(
                    [sys.executable, str(root / "scripts" / "suite-shards"), "--run", module],
                    cwd=root, env=env, text=True, capture_output=True,
                )

            # Without node/torch/browser defined: all three skips are explained and reported plainly.
            proc = run_shard("test_explained", "")
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("node: not defined in [capabilities]; 1 test", proc.stderr)
            self.assertIn("torch: not defined in [capabilities]; 1 test", proc.stderr)
            self.assertIn("browser: not defined in [capabilities]; 1 test", proc.stderr)

            # With node defined: the node skip is unexplained and exits non-zero.
            proc_defined = run_shard("test_explained", "node")
            self.assertNotEqual(proc_defined.returncode, 0, proc_defined.stderr)
            self.assertIn("unexplained", proc_defined.stderr)

            # Any unexplained skip exits non-zero.
            proc_bad = run_shard("test_unexplained", "")
            self.assertNotEqual(proc_bad.returncode, 0, proc_bad.stderr)
            self.assertIn("unexplained", proc_bad.stderr)
            self.assertIn("temporary skip without capability", proc_bad.stderr)

            # Platform skip classification: Linux-only is explained on darwin, unexplained on linux;
            # psutil skips are always unexplained on macOS.
            harness = runpy.run_path(str(ROOT / "scripts" / "suite-shards"))
            classify = harness["classify_skip"]
            self.assertEqual(
                classify("requires Linux file-backed RSS accounting", set(), platform="darwin"),
                ("platform", "linux"),
            )
            self.assertEqual(
                classify("dasteam scratch report refuses where /proc processes cannot be listed", set(), platform="darwin"),
                ("platform", "linux"),
            )
            self.assertEqual(
                classify("requires Linux file-backed RSS accounting", set(), platform="linux")[0],
                "unexplained",
            )
            self.assertEqual(
                classify("requires macOS LaunchAgent", set(), platform="linux"),
                ("platform", "darwin"),
            )
            self.assertEqual(
                classify("owners are read from /proc/<pid>/environ or through psutil", set(), platform="darwin")[0],
                "unexplained",
            )
            self.assertEqual(
                classify("Chromium cannot start: error", set(), platform="linux")[0],
                "unexplained",
            )

    def test_terminal_visibility_skips_cleanly_without_node(self) -> None:
        env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_TEST_")}
        env["PYTHONPATH"] = str(ROOT / "src")
        proc = subprocess.run(
            [
                sys.executable, "-c",
                "import shutil, unittest; from unittest import mock; "
                "orig = shutil.which; "
                "p = mock.patch('shutil.which', side_effect=lambda c, *a, **k: None if c == 'node' else orig(c, *a, **k)); "
                "p.start(); "
                "s = unittest.defaultTestLoader.discover('tests', pattern='test_terminal_visibility.py'); "
                "r = unittest.TextTestRunner(verbosity=2).run(s); "
                "raise SystemExit(0 if (r.wasSuccessful() and r.testsRun >= 3 and len(r.skipped) == r.testsRun) else 1)",
            ],
            cwd=ROOT, env=env, text=True, capture_output=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    def test_standalone_installation_without_capabilities_submits_and_runs(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(os.path.realpath(temporary))
            home = root / "home"
            home.mkdir()
            (home / "config.toml").write_text(
                git_server_toml(root / "git", "default", "mem_reserve_gib = 1.0\nmem_kill_gib = 0.5\n"),
                encoding="utf-8",
            )
            ws = git_workspace(root / "ws")
            (ws / "scripts").mkdir()
            shutil.copy2(ROOT / "scripts" / "suite-shards", ws / "scripts" / "suite-shards")
            shutil.copy2(ROOT / "queue.toml", ws / "queue.toml")
            (ws / "tests").mkdir()
            (ws / "tests" / "__init__.py").write_text("", encoding="utf-8")
            (ws / "tests" / "test_sample.py").write_text(
                "import importlib.util, os, shutil, unittest\n"
                "class T(unittest.TestCase):\n"
                "    def test_pass(self): self.assertEqual(1 + 1, 2)\n"
                "    @unittest.skipUnless(False and shutil.which('node'), 'requires Node to exercise the dashboard JavaScript')\n"
                "    def test_needs_node(self): pass\n"
                "    @unittest.skipUnless(False and importlib.util.find_spec('torch'), 'PyTorch is not installed (extra dasteam[train])')\n"
                "    def test_needs_torch(self): pass\n"
                "    @unittest.skipUnless(False and os.environ.get('DASTEAM_TEST_PLAYWRIGHT'), 'requires Node, Playwright and Chromium paths')\n"
                "    def test_needs_browser(self): pass\n",
                encoding="utf-8",
            )
            git_env = {**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, **GIT_ENV}
            subprocess.run(["git", "-C", str(ws), "add", "."], env=git_env, check=True, capture_output=True)
            subprocess.run(["git", "-C", str(ws), "commit", "-m", "add suite"], env=git_env, check=True, capture_output=True)

            cfg = load_config(home=home, allow_unsafe_fs=True)
            self.assertEqual(cfg.capabilities, {})
            store = LocalStore(cfg)
            self.addCleanup(store.close)
            with Cluster(store, cfg, root / "cluster") as cluster:
                cluster.tick()
                out, err = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                    rc = queue_cli([
                        "--home", str(home), "--file", str(ws / "queue.toml"),
                        "run", "dasteam-suite", "--who", "Hector", "--no-notify",
                    ])
                self.assertEqual(rc, 0, err.getvalue())
                jid = out.getvalue().split()[0]
                [job] = cluster.run(jid, timeout_s=30.0)
                self.assertEqual(job["state"], "done", job)
                sh = job["shards"][0]
                self.assertEqual(sh["exit_code"], 0)
                log = shard_log(store, job, sh["shard_id"])
                self.assertIn("node: not defined in [capabilities]; 1 test", log)
                self.assertIn("torch: not defined in [capabilities]; 1 test", log)
                self.assertIn("browser: not defined in [capabilities]; 1 test", log)


if __name__ == "__main__":
    unittest.main()
