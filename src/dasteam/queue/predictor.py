"""The predictor: what a set of shards will need on a machine over the next minutes.

A queue's `predictor` setting picks the implementation: `default` answers from the measured
history exactly as the scheduler estimates today (`History`), `model` from the learned model's
weights file (`model_weights`), with the default applying while there are no valid weights.
The scheduler does not consult a predictor yet; `plan()` keeps its own estimates.

Stdlib only: the core never imports the trainer or PyTorch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence

from ..config import QueueConfig
from .scheduler import History, expected_remaining_s


@dataclass(frozen=True)
class ShardQuery:
    """One shard of the set asked about: its manifest `spec` (`key_exact`, `key_family`,
    `expected_s`, `cores`, and optionally `mem_gib`, `profile`, `timeout_s`), its full normalized
    command tokens, and how long it has run (0 for one not started)."""

    spec: Mapping[str, Any]
    tokens: tuple[str, ...] = ()
    elapsed_s: float = 0.0


@dataclass(frozen=True)
class ShardNeed:
    """What one shard is expected to need over the next interval: memory (GiB) and CPU (cores)
    at a typical and a high level, and the time it runs still (s), typical and late."""

    mem_gib: float
    mem_hi_gib: float
    cores: float
    cores_hi: float
    remaining_s: float
    remaining_hi_s: float


class Predictor(Protocol):
    name: str

    def need(self, shards: Sequence[ShardQuery], machine: str) -> list[ShardNeed]:
        """What each of `shards`, running together on `machine`, will need over the next
        minutes; one answer per shard, in order."""
        ...


class DefaultPredictor:
    """Today's estimates from the measured history, the numbers admission plans with: memory
    at the level a run holds (its measured mean, else its typical peak) up to its reservation,
    its mean cores, and its expected remaining time. Machine and neighbours do not enter."""

    name = "default"

    def __init__(self, history: History) -> None:
        self.history = history

    def need(self, shards: Sequence[ShardQuery], machine: str) -> list[ShardNeed]:
        return [self.shard_need(q) for q in shards]

    def shard_need(self, q: ShardQuery) -> ShardNeed:
        spec = q.spec
        typical, bound, _ = self.history.shard_mem_profile_gib(dict(spec))
        mean = self.history.mem_mean_gib(spec["key_exact"], spec["key_family"])
        hi = max(bound, typical)
        level = min(mean, hi) if mean is not None else typical
        exp_s, cores = self.history.shard_estimate(dict(spec))
        rem = expected_remaining_s(max(0.0, q.elapsed_s), exp_s, spec.get("timeout_s"))
        return ShardNeed(mem_gib=level, mem_hi_gib=hi, cores=cores, cores_hi=cores,
                         remaining_s=rem, remaining_hi_s=rem)


@dataclass
class PredictorSwitch:
    """A queue's `predictor` setting, held for as long as its holder runs: gives the predictor
    in force for a tick's history. With `model` but no valid weights the default applies, and
    the reason is logged (`log`) once each time it changes."""

    cfg: QueueConfig
    weights_path: Path
    log: Callable[[str], None]
    _reason: str | None = field(default=None, init=False)

    def predictor(self, history: History, now: float) -> Predictor:
        default = DefaultPredictor(history)
        if self.cfg.predictor != "model":
            return default
        self._fall_back("no model forward pass in this version")
        return default

    def status(self, now: float) -> str:
        """One line: the predictor in force and, for `model`, why the default applies."""
        if self.cfg.predictor != "model":
            return "default"
        return "model: default applies (no model forward pass in this version)"

    def _fall_back(self, reason: str) -> None:
        if reason != self._reason:
            self._reason = reason
            self.log(f"queue {self.cfg.name}: predictor model: default applies ({reason})")


def weights_path(home: Path, queue_name: str) -> Path:
    """The queue's weights file, in the state directory (the trainer its one writer)."""
    return Path(home) / f"queue-{queue_name}-weights.bin"
