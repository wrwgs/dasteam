"""No test reads the host's own configuration (`tests/__init__.py`): a host whose
`~/.config/dasteam/config.toml` names a `[machine] remote` or a `url` changes no test."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from dasteam.config import load_config

_SEEN: list[str] = []


class TestIsolated(unittest.TestCase):
    def test_a_test_sees_no_host_configuration(self) -> None:
        self.assertIsNone(load_config().machine.remote)
        self.assertIsNone(load_config().url)
        with tempfile.TemporaryDirectory() as td:
            self.assertIsNone(load_config(home=td).machine.remote)
        for name in ("HOME", "XDG_CONFIG_HOME", "DASTEAM_HOME"):
            self.assertTrue(os.environ.get(name, "").startswith(tempfile.gettempdir()), (name, os.environ.get(name)))
        self.assertNotIn("DASTEAM_URL", os.environ)

    def test_each_test_has_its_own_directories(self) -> None:
        for _ in range(2):
            _SEEN.append(os.environ["XDG_CONFIG_HOME"])
        self.assertTrue(Path(os.environ["HOME"]).is_dir())

    def test_zz_and_another(self) -> None:
        _SEEN.append(os.environ["XDG_CONFIG_HOME"])
        self.assertEqual(len(set(_SEEN)), 2, _SEEN)


if __name__ == "__main__":
    unittest.main()
