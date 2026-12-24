# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The core runs without PyTorch: every module outside the trainer package imports with `torch`
blocked, and only the trainer package names it."""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
TRAINER = SRC / "dasteam" / "train"

_IMPORT_ALL = r"""
import importlib, importlib.abc, pkgutil, sys

class _Block(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path=None, target=None):
        if name == "torch" or name.startswith("torch."):
            raise ImportError("torch is blocked in this test")
        return None

sys.meta_path.insert(0, _Block())
for m in [m for m in list(sys.modules) if m == "torch" or m.startswith("torch.")]:
    del sys.modules[m]
import dasteam
names = []
for info in pkgutil.walk_packages(dasteam.__path__, "dasteam."):
    if info.name == "dasteam.train" or info.name.startswith("dasteam.train."):
        continue
    importlib.import_module(info.name)
    names.append(info.name)
assert "torch" not in sys.modules
print(len(names))
"""


def core_modules() -> list[Path]:
    return [p for p in (SRC / "dasteam").rglob("*.py") if TRAINER not in p.parents]


class TestTorchGuard(unittest.TestCase):
    def test_every_core_module_imports_with_torch_blocked(self) -> None:
        out = subprocess.run([sys.executable, "-c", _IMPORT_ALL], cwd=ROOT, env={"PYTHONPATH": str(SRC)},
                             capture_output=True, text=True, timeout=120)
        self.assertEqual(out.returncode, 0, out.stderr[-2000:])
        # every core module, packages included
        expected = sum(1 for p in core_modules() if p.name != "__init__.py") + sum(
            1 for p in core_modules() if p.name == "__init__.py" and p.parent != SRC / "dasteam")
        self.assertEqual(int(out.stdout.strip()), expected)

    def test_only_the_trainer_package_names_torch(self) -> None:
        pat = re.compile(r"^\s*(import\s+torch|from\s+torch[\s.])", re.M)
        offenders = [str(p.relative_to(ROOT)) for p in core_modules() if pat.search(p.read_text(encoding="utf-8"))]
        self.assertEqual(offenders, [])
        self.assertTrue(any(pat.search(p.read_text(encoding="utf-8")) for p in TRAINER.rglob("*.py")))
        # PyTorch is an optional extra only
        project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
        self.assertEqual(project["dependencies"], [])
        self.assertTrue(any(d.startswith("torch") for d in project["optional-dependencies"]["train"]))
        self.assertFalse(any("torch" in d for k, v in project["optional-dependencies"].items() if k != "train" for d in v))

    def test_importing_the_trainer_package_itself_needs_no_torch(self) -> None:
        code = _IMPORT_ALL.split("import dasteam\n")[0] + "import dasteam.train\nassert 'torch' not in sys.modules\n"
        out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, env={"PYTHONPATH": str(SRC)},
                             capture_output=True, text=True, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr[-2000:])

    def test_train_serve_without_torch_says_what_to_install(self) -> None:
        with tempfile.TemporaryDirectory() as home:
            code = _IMPORT_ALL.split("import dasteam\n")[0] + (
                "from dasteam.queue.cli import run_cli\n"
                f"raise SystemExit(run_cli(['--home', {home!r}, '--queue', 'qm', 'train-serve']))\n")
            out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, env={"PYTHONPATH": str(SRC)},
                                 capture_output=True, text=True, timeout=60)
        self.assertEqual(out.returncode, 69, out.stderr[-2000:])
        self.assertIn("pip install 'dasteam[train]'", out.stderr)


if __name__ == "__main__":
    unittest.main()
