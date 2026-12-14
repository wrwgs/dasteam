"""Shadow predictions: the learned model beside the default predictor, deciding nothing.

With the queue's `predictor_shadow` on and valid weights, the dispatcher asks both predictors
about each shard it starts, with the shards then running on its machine as its neighbours, and
writes, when the shard ends, one line to the shadow log (`eventlog.QueueShadowLog`):

    {"t", "job", "shard", "attempt", "machine", "state", "steps",
     "actual": [memory mean, memory peak, CPU, wall s],
     "model": P, "default": P}

where a prediction P is [memory, memory high, CPU, CPU high, remaining s, remaining high s]:
for the model, `ModelWeights.roll` (memory: the mean of its median over the run and the largest
of its high quantile; CPU: the means of its median and high quantile; the remaining time at the
start, median and high); for the default, `DefaultPredictor` at the start (memory at the level
a run holds and its bound; its mean cores, also as the high value; its expected time, also as
the high value). `steps` is the weights' training steps. Neither prediction enters `plan()`.

Work, from the construction: at a shard's start one `stat` of the weights file (mapped once per
version), the model's roll (a token sum for each of the shards running on the machine, one first
layer of `hidden x inputs` = 48 x 38 products, then 16 points of 48 + 6 x 48), and the default's
history lookups; at its end one line of about 300 bytes. The predictions wait in a map of at most
PENDING_MAX shards (a shard that never ends with a receipt is dropped oldest first). The log is
bounded: SHADOW_ROTATE_BYTES and one previous file.
"""

from __future__ import annotations

import sys
from typing import Any, Mapping, Sequence

from ..config import QueueConfig
from .eventlog import QueueShadowLog
from .predictor import DefaultPredictor, PredictorSwitch, ShardQuery
from .scheduler import History

PENDING_MAX = 4096


def _r(v: float | None) -> float | None:
    return None if v is None else round(float(v), 4)


class ShadowRecorder:
    """The dispatcher's shadow predictions: `start` when a shard starts, `end` when it ends."""

    def __init__(self, cfg: QueueConfig, switch: PredictorSwitch, log: QueueShadowLog) -> None:
        self.cfg = cfg
        self.switch = switch
        self.log = log
        self._pending: dict[tuple[str, str], tuple[int, str, int, list[float | None], list[float | None]]] = {}
        self._failed: str | None = None

    def start(self, key: tuple[str, str], attempt: int, machine: str, spec: Mapping[str, Any],
              tokens: Sequence[str], neighbours: Sequence[Sequence[str]], history: History, now: float) -> None:
        if not self.cfg.predictor_shadow:
            return
        try:
            weights = self.switch.shadow_weights(now)
            if weights is None:
                return
            model = weights.roll(tokens, spec.get("profile") or None, neighbours, machine)
            d = DefaultPredictor(history).shard_need(ShardQuery(spec, tuple(tokens), 0.0))
            default = (d.mem_gib, d.mem_hi_gib, d.cores, d.cores_hi, d.remaining_s, d.remaining_hi_s)
        except Exception as e:  # never fail a tick over a shadow prediction
            if str(e) != self._failed:
                print(f"queue: shadow prediction failed: {e!r}", file=sys.stderr, flush=True)
            self._failed = str(e)
            return
        self._pending.pop(key, None)
        self._pending[key] = (attempt, machine, weights.steps, [_r(v) for v in model], [_r(v) for v in default])
        while len(self._pending) > PENDING_MAX:
            del self._pending[next(iter(self._pending))]

    def end(self, key: tuple[str, str], attempt: int, *, state: str, wall_s: float, mem_mean_gib: float | None,
            mem_peak_gib: float, cores: float, now: float) -> None:
        got = self._pending.pop(key, None)
        if got is None or got[0] != attempt:
            return
        _, machine, steps, model, default = got
        self.log.line(now, job=key[0], shard=key[1], attempt=attempt, machine=machine, state=state, steps=steps,
                      actual=[_r(mem_mean_gib), _r(mem_peak_gib), _r(cores), _r(wall_s)], model=model, default=default)

    def pending(self) -> int:
        return len(self._pending)
