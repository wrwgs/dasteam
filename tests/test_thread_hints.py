# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A shard gets the runtime thread-pool hints from its declared cores unless its manifest sets them."""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from dasteam.config import QueueConfig
from dasteam.queue.dispatcher import Dispatcher


def shard_env(cores: int, env: dict[str, str] | None = None) -> dict[str, str]:
    """The environment the dispatcher builds for a shard that declares `cores` and `env`."""
    cand = SimpleNamespace(spec={"cores": cores, "env": env or {}}, shard_id="s1")
    return Dispatcher._build_shard_env(SimpleNamespace(qcfg=QueueConfig()), {"id": "j1", "manifest": {}}, cand, 1, "tok")


class TestThreadHints(unittest.TestCase):
    def test_make_takes_the_declared_cores(self) -> None:
        for cores in (1, 4, 8):
            env = shard_env(cores)
            # Not LEAN_NUM_THREADS: with one Lean thread the verifier waits on tasks that need it.
            self.assertNotIn("LEAN_NUM_THREADS", env)
            self.assertEqual(env["MAKEFLAGS"], f"-j{cores}")
            self.assertEqual(env["RAYON_NUM_THREADS"], str(cores))  # as the other hints
            self.assertEqual(env["QUEUE_JOBS"], str(cores))

    def test_a_manifest_value_is_kept_and_the_other_hint_is_still_set(self) -> None:
        env = shard_env(4, {"LEAN_NUM_THREADS": "2"})
        self.assertEqual(env["LEAN_NUM_THREADS"], "2")  # a manifest value is passed on
        self.assertEqual(env["MAKEFLAGS"], "-j4")
        env = shard_env(4, {"MAKEFLAGS": "-j16 -s"})
        self.assertEqual(env["MAKEFLAGS"], "-j16 -s")
        self.assertEqual(env["CARGO_BUILD_JOBS"], "4")


if __name__ == "__main__":
    unittest.main()
