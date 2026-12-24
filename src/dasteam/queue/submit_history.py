# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What a submission asks of the history of runs, read for its own commands only."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ..config import QueueConfig
from ..util import UnknownMethod
from .scheduler import History, typical_wall_s


class SubmitHistory:
    """Answers `typical_s`, `expected_s`, `exact_runs` and `family_spread` as `History` does, from
    the store's digest of the commands and families asked for (`shard_history_digest`), not from
    every run of the queue. `load` reads many in one call; a key not loaded is read when asked. A
    store daemon from before the digest gives the whole history instead."""

    def __init__(self, store: Any, queue_name: str, cfg: QueueConfig) -> None:
        self._store, self._queue, self._cfg = store, queue_name, cfg
        self._commands: dict[str, dict[str, Any]] = {}
        self._families: dict[str, dict[str, Any]] = {}
        self._whole: History | None = None

    def load(self, keys: Iterable[tuple[str, str]]) -> None:
        """Read what is known of these (command, family) pairs, in one call for those not read yet."""
        if self._whole is not None:
            return
        pairs = list(keys)
        commands = [c for c in dict.fromkeys(c for c, _ in pairs) if c not in self._commands]
        families = [f for f in dict.fromkeys(f for _, f in pairs) if f not in self._families]
        if commands or families:
            self._read(commands, families)

    def _read(self, commands: list[str], families: list[str]) -> None:
        try:
            got = self._store.shard_history_digest(queue_name=self._queue, commands=commands, families=families)
        except UnknownMethod:
            self._whole = History(self._store.load_shard_history(queue_name=self._queue), self._cfg)
            return
        self._commands.update(got["commands"])
        self._families.update(got["families"])

    def typical_s(self, key_exact: str, key_family: str) -> float | None:
        self.load([(key_exact, key_family)])
        if self._whole is not None:
            return self._whole.typical_s(key_exact, key_family)
        return typical_wall_s(self._commands[key_exact]["walls"], self._families[key_family]["walls"])

    def expected_s(self, key_exact: str, key_family: str, declared_s: float) -> float:
        learned = self.typical_s(key_exact, key_family)
        return learned if learned is not None else max(1.0, float(declared_s))

    def exact_runs(self, key_exact: str) -> int:
        if self._whole is None and key_exact not in self._commands:
            self._read(commands=[key_exact], families=[])
        return self._whole.exact_runs(key_exact) if self._whole is not None else self._commands[key_exact]["runs"]

    def family_spread(self, key_family: str) -> tuple[int, int]:
        if self._whole is None and key_family not in self._families:
            self._read(commands=[], families=[key_family])
        if self._whole is not None:
            return self._whole.family_spread(key_family)
        got = self._families[key_family]
        return got["runs"], got["commands"]
