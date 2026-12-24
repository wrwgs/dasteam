# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Appearance mode/pair resolution and persistence migration in the web page."""

from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


def node(source: str) -> None:
    subprocess.run(["node", "-e", PURE + source, str(PAGE)], check=True)


PURE = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
eval(pick(/^const PALETTE_NAMES = .*$/m).replace("const ", "var ") + "\n"
     + pick(/^const APPEARANCE_MODES = .*$/m).replace("const ", "var ") + "\n"
     + ["appearanceRecord", "appearanceResolve"].map(name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"))).join("\n"));
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestAppearance(unittest.TestCase):
    def test_all_nine_mode_os_and_pair_cases(self) -> None:
        node(r"""
const state = appearanceRecord({ saved: { v: 1, mode: "system", pairs: {
  light: { page: "solarized", terminal: "nord" },
  dark: { page: "contrast", terminal: "default" },
} } });
const cases = [
  ["system", false, "light", "solarized", "nord"],
  ["system", true, "dark", "contrast", "default"],
  ["system", null, "light", "solarized", "nord"],
  ["light", false, "light", "solarized", "nord"],
  ["light", true, "light", "solarized", "nord"],
  ["light", null, "light", "solarized", "nord"],
  ["dark", false, "dark", "contrast", "default"],
  ["dark", true, "dark", "contrast", "default"],
  ["dark", null, "dark", "contrast", "default"],
];
assert.equal(cases.length, 9);
for (const [mode, osDark, phase, page, terminal] of cases) {
  assert.deepEqual(appearanceResolve({ ...state, mode }, osDark), { phase, page, terminal }, `${mode} ${osDark}`);
}
""")

    def test_config_defaults_fill_both_pairs(self) -> None:
        node(r"""
for (const palette of PALETTE_NAMES) {
  const state = appearanceRecord({}, { theme: "dark", palette });
  assert.equal(state.mode, "dark");
  for (const phase of ["light", "dark"]) assert.deepEqual(state.pairs[phase], { page: palette, terminal: palette });
}
assert.deepEqual(appearanceRecord({}, { theme: "other", palette: "other" }), appearanceRecord({}, {}));
""")

    def test_saved_and_legacy_values_migrate_without_losing_independence(self) -> None:
        node(r"""
const legacy = appearanceRecord({ theme: "light", palette: "solarized" }, { theme: "dark", palette: "nord" });
assert.equal(legacy.mode, "light");
for (const phase of ["light", "dark"]) assert.deepEqual(legacy.pairs[phase], { page: "solarized", terminal: "solarized" });
const partial = appearanceRecord({ palette: "nord" }, { theme: "dark", palette: "contrast" });
assert.equal(partial.mode, "dark");
for (const phase of ["light", "dark"]) assert.deepEqual(partial.pairs[phase], { page: "nord", terminal: "nord" });
const saved = appearanceRecord({ saved: { v: 1, mode: "system", pairs: {
  light: { page: "nord", terminal: "solarized" }, dark: { page: "default", terminal: "contrast" },
} } }, { theme: "dark", palette: "nord" });
assert.equal(saved.mode, "system");
assert.deepEqual(saved.pairs.light, { page: "nord", terminal: "solarized" });
assert.deepEqual(saved.pairs.dark, { page: "default", terminal: "contrast" });
const repaired = appearanceRecord({ saved: { v: 1, mode: "bad", pairs: {} } }, { theme: "dark", palette: "nord" });
assert.deepEqual(repaired, appearanceRecord({}, { theme: "dark", palette: "nord" }));
""")


if __name__ == "__main__":
    unittest.main()
