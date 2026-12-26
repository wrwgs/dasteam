# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`[queues.<q>] core_env`: the dispatcher sets each listed variable in a shard to the shard's
declared cores rounded up and at least the variable's floor, unless the shard's own `env` sets it; off
(empty) by default
(docs/queue.md, "Thread-count variables from the declared cores")."""

from __future__ import annotations

import unittest
from types import SimpleNamespace
from typing import Any

from dasteam.config import _merge_queue_cfg
from dasteam.queue.dispatcher import Dispatcher


def shard_env(core_env: Any, cores: float, env: dict[str, str] | None = None) -> dict[str, str]:
    """The environment the dispatcher builds for a shard that declares `cores` and `env`, on a
    queue configured with `core_env`."""
    qcfg = _merge_queue_cfg("q", {"core_env": core_env})
    cand: Any = SimpleNamespace(spec={"cores": cores, "env": env or {}}, shard_id="s1")
    return Dispatcher._build_shard_env(SimpleNamespace(qcfg=qcfg), {"id": "j1", "manifest": {}}, cand, 1, "tok")


class TestCoreEnv(unittest.TestCase):
    def test_the_declared_cores(self) -> None:
        self.assertEqual(shard_env(["THREADS_VAR"], 4)["THREADS_VAR"], "4")
        self.assertEqual(shard_env(["THREADS_VAR"], 2)["THREADS_VAR"], "2")

    def test_fractional_cores_round_up(self) -> None:
        self.assertEqual(shard_env(["THREADS_VAR"], 2.5)["THREADS_VAR"], "3")
        self.assertEqual(shard_env(["THREADS_VAR"], 0.2)["THREADS_VAR"], "1")

    def test_the_jobs_own_value_wins(self) -> None:
        self.assertEqual(shard_env(["THREADS_VAR"], 4, {"THREADS_VAR": "2"})["THREADS_VAR"], "2")

    def test_empty_sets_nothing(self) -> None:
        self.assertEqual(_merge_queue_cfg("q", {}).core_env, {})  # the default
        self.assertEqual(_merge_queue_cfg("q", {}).core_env_values(4), {})
        env = shard_env([], 4)
        self.assertNotIn("THREADS_VAR", env)
        self.assertEqual(env["QUEUE_JOBS"], "4")  # the rest of the environment is as before

    def test_two_names_set_both(self) -> None:
        env = shard_env(["THREADS_VAR", "OTHER_VAR"], 3, {"OTHER_VAR": "1"})
        self.assertEqual(env["THREADS_VAR"], "3")
        self.assertEqual(env["OTHER_VAR"], "1")
        env = shard_env(["THREADS_VAR", "OTHER_VAR"], 3)
        self.assertEqual((env["THREADS_VAR"], env["OTHER_VAR"]), ("3", "3"))

    def test_invalid_names_are_refused(self) -> None:
        for bad in (["1BAD"], ["A-B"], ["A B"], [""], ["A=1"], [4], "THREADS_VAR", None, {"1BAD": 1}, {"A-B": 2}, {4: 1}):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, r"queues\.q\.core_env must be a table"):
                _merge_queue_cfg("q", {"core_env": bad})


class TestFloor(unittest.TestCase):
    def test_a_shard_below_the_floor_gets_the_floor(self) -> None:
        self.assertEqual(shard_env({"THREADS_VAR": 2}, 1)["THREADS_VAR"], "2")

    def test_a_shard_above_the_floor_gets_its_cores(self) -> None:
        self.assertEqual(shard_env({"THREADS_VAR": 2}, 4)["THREADS_VAR"], "4")
        self.assertEqual(shard_env({"THREADS_VAR": 2}, 2.5)["THREADS_VAR"], "3")

    def test_each_name_has_its_own_floor(self) -> None:
        env = shard_env({"THREADS_VAR": 2, "OTHER_VAR": 1}, 1)
        self.assertEqual((env["THREADS_VAR"], env["OTHER_VAR"]), ("2", "1"))

    def test_the_list_form_is_floor_one(self) -> None:
        self.assertEqual(_merge_queue_cfg("q", {"core_env": ["THREADS_VAR", "THREADS_VAR"]}).core_env,
                         {"THREADS_VAR": 1})
        self.assertEqual(shard_env(["THREADS_VAR"], 1)["THREADS_VAR"], "1")
        self.assertEqual(shard_env(["THREADS_VAR"], 4)["THREADS_VAR"], "4")

    def test_the_jobs_value_wins_over_the_floor(self) -> None:
        self.assertEqual(shard_env({"THREADS_VAR": 2}, 1, {"THREADS_VAR": "1"})["THREADS_VAR"], "1")

    def test_a_bad_floor_is_refused(self) -> None:
        for bad in (0, -1, True, "2", 2.0, None):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, r"queues\.q\.core_env\.THREADS_VAR must be an integer floor >= 1"):
                _merge_queue_cfg("q", {"core_env": {"THREADS_VAR": bad}})


if __name__ == "__main__":
    unittest.main()
