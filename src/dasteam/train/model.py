# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The shard model in PyTorch: the same function as the plain-Python forward pass
(`dasteam.queue.model_weights`), its quantile loss on runs, and its online trainer.

The peak memory it answers is the default's estimate plus a learned difference (`w3`, `b3`). The
differences read the hidden layer but do not train it: their loss stops there and their gradient is
clipped apart, so every other parameter takes exactly the steps it would take without them, and
memory, CPU and remaining time, which a queue may plan with while the peak is only scored, do not
move with them."""

from __future__ import annotations

import math
import sys
from dataclasses import replace
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

import torch
from torch import nn

from ..queue.model_weights import (
    OUTPUTS, PEAK, PEAK_DIFFS, UNBOUNDED, Dims, ModelWeights, Shard, WeightsInvalid, bucket, default_inputs,
    size_scalars, write_weights,
)
from ..queue.workload_model import VOCABULARY, token_terms
from ..queue.runrecord import RunRecord

# The runs trained on: a cancelled run's series ends when it was stopped, not when its work did.
TRAINED_STATUSES = frozenset({"done", "failed"})


def memory_target(rec: RunRecord, n: int) -> list[float]:
    """The memory the model learns for each of the run's first `n` slots: the slot's value, and in
    the slot holding the run's peak (the slot of `peak_at_s` where known, else the last one) at
    least the peak, which the slot's own samples can miss; so the high quantile learns peaks."""
    mem = [float(v) for v in rec.mem_gib[:n]]
    if rec.peak_gib is not None and mem:
        k = n - 1
        if rec.peak_at_s is not None and rec.interval_s > 0:
            k = min(n - 1, max(0, int(rec.peak_at_s // rec.interval_s)))
        mem[k] = max(mem[k], float(rec.peak_gib))
    return mem


def peak_target(rec: RunRecord, n: int) -> list[float]:
    """The peak memory over the remaining run the model learns at each of the run's first `n`
    slots, at elapsed `t` (the slot's start): the largest slot value from `t` on, and the run's
    peak where it was reached at or after `t` (always where `peak_at_s` is unknown)."""
    out = [0.0] * n
    tail = 0.0
    mem = [float(v) for v in rec.mem_gib]
    for k in range(len(mem) - 1, -1, -1):
        tail = max(tail, mem[k])
        if k < n:
            out[k] = tail
    if rec.peak_gib is not None:
        for k in range(n):
            if rec.peak_at_s is None or rec.peak_at_s >= k * rec.interval_s:
                out[k] = max(out[k], float(rec.peak_gib))
    return out


def run_limits(rec: RunRecord) -> list[float] | None:
    """The largest `log1p` target of each of the 8 outputs over a run's slots (a quantity's two
    quantiles are fitted to the same target, so its pair of outputs holds one value): the memory
    (`memory_target`), the CPU, the time the run still had at its first slot (its wall time) and the
    peak memory over the rest of the run (`peak_target`). The same targets as `ShardModel.targets`,
    in plain Python, so that `queue train-range` takes them over every run of the logs without a
    tensor each. None where `ShardModel.run_losses` learns nothing (no series, no default's estimate)."""
    n = min(len(rec.mem_gib), len(rec.cpu_cores))
    if n == 0 or rec.interval_s <= 0 or rec.default is None:
        return None
    per_quantity = [max(memory_target(rec, n)), max(rec.cpu_cores[:n]), float(rec.wall_s), max(peak_target(rec, n))]
    return [math.log1p(max(0.0, float(v))) for v in per_quantity for _ in range(2)]


def start_weights(n: int) -> list[float]:
    """The weight of each of a run's `n` slots in the loss of what is predicted at a run's start
    (remaining time, peak over the remaining run): the start counts as much as all the other
    slots together, so every run's start counts the same however long the run (with uniform
    weights a run of `n` slots gives its start `1/n`, and the start's quantiles lean to short runs)."""
    if n <= 1:
        return [1.0] * n
    return [0.5] + [0.5 / (n - 1)] * (n - 1)


def decay_weight(age_s: float, half_life_h: float) -> float:
    """The weight of a run `age_s` seconds older than the newest: 2^(-age / half-life), 1 for a
    half-life of 0 (no fading) and for a run not older than the newest."""
    if half_life_h <= 0.0 or age_s <= 0.0:
        return 1.0
    return 2.0 ** (-age_s / (half_life_h * 3600.0))


def run_default_inputs(rec: RunRecord) -> list[float]:
    """The inputs of the default's estimate at a run's start (`default_inputs`); a run without
    one (stored before records carried it) is not learned from (`Trainer.trains_on`)."""
    if rec.default is None:
        raise ValueError(f"run of {rec.key_exact!r} at {rec.start} has no default estimate")
    return default_inputs(rec.default)


class Exclusion:
    """The runs a queue's `train_exclude` names: by machine, all of its runs (bound None) or those
    started before the machine's bound."""

    def __init__(self, exclude: Mapping[str, float | None]) -> None:
        self.exclude = dict(exclude)

    def excluded(self, rec: RunRecord) -> bool:
        if rec.machine not in self.exclude:
            return False
        bound = self.exclude[rec.machine]
        return bound is None or rec.start < bound


class ShardModel(nn.Module):
    """Parameters named and shaped as the weights file's blocks (`Dims.sections`)."""

    def __init__(self, dims: Dims) -> None:
        super().__init__()
        self.dims = dims
        self.machine_rows: dict[str, int] = {}  # machine name -> its row of `machines` (`Trainer.assign_row`)
        self.tokens = nn.Parameter(torch.randn(dims.buckets, dims.embed) * 0.05)
        self.profiles = nn.Parameter(torch.zeros(dims.profiles, dims.embed))
        self.machines = nn.Parameter(torch.zeros(dims.machines, dims.machine_dim))
        hidden = nn.Linear(dims.inputs, dims.hidden)
        out = nn.Linear(dims.hidden, dims.outputs)
        self.w1, self.b1 = hidden.weight, hidden.bias
        self.w2, self.b2 = out.weight, out.bias
        self.w3 = nn.Parameter(torch.zeros(PEAK_DIFFS, dims.hidden))  # zero: the peak is the history's estimate
        self.b3 = nn.Parameter(torch.zeros(PEAK_DIFFS))

    def differences(self) -> list[nn.Parameter]:
        """The parameters of the peak's differences to the history's estimate."""
        return [self.w3, self.b3]

    def network(self) -> list[nn.Parameter]:
        """All other parameters."""
        return [p for p in self.parameters() if p is not self.w3 and p is not self.b3]

    # --- the forward pass ---------------------------------------------------------------

    def token_sum(self, tokens: Sequence[str]) -> torch.Tensor:
        if not tokens:
            return torch.zeros(self.dims.embed)
        return self.token_sums([tokens])[0]

    def token_sums(self, lists: Sequence[Sequence[str]]) -> torch.Tensor:
        """`token_sum` of each token list, `[len(lists), embed]`, in one gather (an empty list:
        zero), each token weighted as `token_terms` gives it."""
        terms = [(bucket(token, self.dims.buckets), weight) for toks in lists for token, weight in token_terms(toks)]
        idx = [index for index, _ in terms]
        weights = torch.tensor([weight for _, weight in terms], dtype=self.tokens.dtype)
        offsets, at = [], 0
        for toks in lists:
            offsets.append(at)
            at += len(toks)
        return nn.functional.embedding_bag(torch.tensor(idx, dtype=torch.long), self.tokens,
                                           torch.tensor(offsets, dtype=torch.long), mode="sum", per_sample_weights=weights)

    def net(self, shard: torch.Tensor, neigh: torch.Tensor, elapsed: torch.Tensor, n_neigh: torch.Tensor,
            default: torch.Tensor, size: torch.Tensor, machine: str) -> tuple[torch.Tensor, torch.Tensor]:
        """The network's outputs `[n, 8]` and the peak from the history's estimate `[n, 2]` (log1p
        scale) for rows of inputs: shard and neighbour vectors `[n, embed]`, elapsed seconds and
        neighbour counts `[n]`, the default's estimate as inputs (`default_inputs`) `[n, 4]` and the
        input size as inputs (`size_scalars`) `[n, 3]`. The second's gradient reaches the
        differences alone."""
        row = self.machine_rows.get(machine) if self.dims.per_machine else None
        if row is not None:
            mvec = self.machines[row].expand(shard.shape[0], -1)
        else:  # machine-generic, or a machine without a row: zero
            mvec = torch.zeros(shard.shape[0], self.dims.machine_dim)
        x = torch.cat([shard, neigh, torch.log1p(elapsed)[:, None], torch.log1p(n_neigh)[:, None], default, size,
                       mvec], 1)
        h = torch.relu(x @ self.w1.T + self.b1)
        return h @ self.w2.T + self.b2, h.detach() @ self.w3.T + self.b3 + default[:, :PEAK_DIFFS]

    @staticmethod
    def answer(outputs: torch.Tensor, peak: torch.Tensor) -> torch.Tensor:
        """What the model answers, as `ModelWeights.raw_outputs`, of what `net` gives."""
        return torch.cat([outputs[:, :PEAK], peak], 1)

    def forward_set(self, shards: Sequence[Shard], machine: str) -> torch.Tensor:
        """As `ModelWeights.raw_outputs`: each shard of a set running together on `machine`."""
        sums = torch.stack([self.token_sum(sh[0]) for sh in shards])
        n_other = len(shards) - 1
        own = sums.clone()
        for i, (_, profile, _, _, _) in enumerate(shards):
            if profile:
                own[i] = own[i] + self.profiles[bucket(profile, self.dims.profiles)]
        neigh = (sums.sum(0, keepdim=True) - sums) / n_other if n_other > 0 else torch.zeros_like(sums)
        elapsed = torch.tensor([max(0.0, float(sh[2])) for sh in shards])
        default = torch.tensor([default_inputs(sh[3]) for sh in shards], dtype=torch.float32)
        size = torch.tensor([size_scalars(sh[4]) for sh in shards], dtype=torch.float32)
        return self.answer(*self.net(own, neigh, elapsed, torch.full((len(shards),), float(n_other)), default, size,
                                     machine))

    def start_outputs(self, recs: Sequence[RunRecord]) -> torch.Tensor:
        """Outputs (log1p scale) at each run's start, `[len(recs), outputs]`, with the runs then
        running beside it (its neighbours started at or before it) as neighbours: what the outcome log
        asks of a shard it starts, and the first row of `run_losses`."""
        if not recs:
            return torch.zeros(0, self.dims.outputs)
        shard = self.token_sums([r.tokens for r in recs])
        for i, rec in enumerate(recs):
            if rec.profile:
                shard[i] = shard[i] + self.profiles[bucket(rec.profile, self.dims.profiles)]
        lists = [[nb.tokens for nb in rec.neighbours if nb.offset_s <= 0.0] for rec in recs]
        counts = torch.tensor([float(len(x)) for x in lists])
        neigh = torch.zeros(len(recs), self.dims.embed)
        flat = [toks for x in lists for toks in x]
        if flat:
            owner = torch.tensor([i for i, x in enumerate(lists) for _ in x], dtype=torch.long)
            neigh = neigh.index_add(0, owner, self.token_sums(flat)) / counts.clamp(min=1.0)[:, None]
        default = torch.tensor([run_default_inputs(rec) for rec in recs], dtype=torch.float32)
        size = torch.tensor([size_scalars(rec.input_size) for rec in recs], dtype=torch.float32)
        rows = []  # the machine vector is per run
        for i, rec in enumerate(recs):
            rows.append(self.answer(*self.net(shard[i:i + 1], neigh[i:i + 1], torch.zeros(1), counts[i:i + 1],
                                              default[i:i + 1], size[i:i + 1], rec.machine)))
        return torch.cat(rows, 0)

    # --- training ---------------------------------------------------------------------

    def run_loss(self, rec: RunRecord) -> torch.Tensor | None:
        """The loss of the network's outputs on a run (the first of `run_losses`)."""
        losses = self.run_losses(rec)
        return None if losses is None else losses[0]

    @staticmethod
    def targets(rec: RunRecord, n: int, t: torch.Tensor) -> torch.Tensor:
        """The `log1p` of what the model learns at each of the run's first `n` slots, starting at
        seconds `t`: its memory, CPU, remaining time and peak memory over the rest of the run, `[n, 4]`."""
        return torch.log1p(torch.stack([
            torch.tensor(memory_target(rec, n), dtype=torch.float32).clamp(min=0.0),
            torch.tensor(rec.cpu_cores[:n], dtype=torch.float32).clamp(min=0.0),
            (float(rec.wall_s) - t).clamp(min=0.0),
            torch.tensor(peak_target(rec, n), dtype=torch.float32).clamp(min=0.0),
        ], 1))

    def run_losses(self, rec: RunRecord) -> tuple[torch.Tensor, torch.Tensor] | None:
        """Two losses that share no parameter's gradient: of the network's outputs, and of the peak
        from the history's estimate, which trains its differences alone. Quantile loss of predicting each sample of the run's series from the time it starts
        at: memory (`memory_target`) and CPU of the slot, the time the run went on from there, and
        the peak memory over the rest of the run (`peak_target`), the mean over the outputs of
        each output's weighted mean over the slots: uniform for the slot's memory and CPU,
        `start_weights` for the remaining time and the peak (the second loss: the same terms of the
        peak). The neighbours at a slot are the
        overlapping runs started by then; the default's estimate at the run's start and the
        run's input size are the same inputs at every slot. None for a run without a series or
        without the default's estimate."""
        n = min(len(rec.mem_gib), len(rec.cpu_cores))
        if n == 0 or rec.interval_s <= 0 or rec.default is None:
            return None
        t = torch.arange(n, dtype=torch.float32) * float(rec.interval_s)
        target = self.targets(rec, n, t)
        shard = self.token_sum(rec.tokens)
        if rec.profile:
            shard = shard + self.profiles[bucket(rec.profile, self.dims.profiles)]
        shard = shard.expand(n, -1)
        if rec.neighbours:
            nvecs = self.token_sums([nb.tokens for nb in rec.neighbours])
            offs = torch.tensor([float(nb.offset_s) for nb in rec.neighbours])
            mask = (offs[None, :] <= t[:, None]).float()
            count = mask.sum(1)
            neigh = (mask @ nvecs) / count.clamp(min=1.0)[:, None]
        else:
            count = torch.zeros(n)
            neigh = torch.zeros(n, self.dims.embed)
        default = torch.tensor(run_default_inputs(rec), dtype=torch.float32).expand(n, -1)
        size = torch.tensor(size_scalars(rec.input_size), dtype=torch.float32).expand(n, -1)
        y, peak = self.net(shard, neigh, t, count, default, size, rec.machine)
        q = torch.tensor([self.dims.q_lo, self.dims.q_hi])
        target = target.repeat_interleave(2, dim=1)  # [n, 8]: each quantity at q_lo, q_hi
        err = target - y
        qq = q.repeat(4)
        uniform = torch.full((n,), 1.0 / n)
        start = torch.tensor(start_weights(n), dtype=torch.float32)
        w = torch.stack([uniform, uniform, start, start], 1).repeat_interleave(2, dim=1)  # [n, 8], columns sum to 1
        err_p = target[:, PEAK:] - peak
        return ((torch.maximum(qq * err, (qq - 1.0) * err) * w).sum() / w.shape[1],
                (torch.maximum(q * err_p, (q - 1.0) * err_p) * w[:, PEAK:]).sum() / w.shape[1])

    # --- the weights file -------------------------------------------------------------

    def blocks(self) -> dict[str, nn.Parameter]:
        """The parameters by their name in the weights file (`Dims.sections`)."""
        return {"tokens": self.tokens, "profiles": self.profiles, "machines": self.machines, "w1": self.w1,
                "b1": self.b1, "w2": self.w2, "b2": self.b2, "w3": self.w3, "b3": self.b3}

    def params(self) -> list[float]:
        """All parameters as float values in file order."""
        blocks = self.blocks()
        out: list[float] = []
        for name, _ in self.dims.sections():
            out.extend(blocks[name].detach().reshape(-1).tolist())
        return out

    def load_params(self, flat: Sequence[float]) -> None:
        blocks = self.blocks()
        off = 0
        with torch.no_grad():
            for name, n in self.dims.sections():
                p = blocks[name]
                p.copy_(torch.tensor(flat[off:off + n], dtype=torch.float32).reshape(p.shape))
                off += n


def read_params(path: Path) -> tuple[Dims, list[float], int, dict[str, int], list[float]]:
    """(dimensions, parameters, steps, machine rows, limits) of a valid weights file, to resume training
    from it. A file without a trained range (before format 9) gives it unbounded: what it was trained on
    is not known."""
    w = ModelWeights(path)
    try:
        return w.dims, w.params(), w.steps, dict(w.machine_rows), list(UNBOUNDED if w.limits is None else w.limits)
    finally:
        w.close()


class Trainer:
    """Online training: one gradient step per finished run (Adam, its norm clipped to bound
    each step), the weights file written by `save`; the runs `exclude` names take none (a
    machine's runs started before its bound, all of them for a bound None: the queue's
    `train_exclude`). Without `dims` it resumes from a valid weights file at `weights_path`
    (dimensions, parameters, step count and machine rows) trained the same way (`per_machine`), or
    from machine-generic weights when `per_machine` is wanted (`switch_per_machine`; `switched`
    then), else starts afresh with the planned dimensions. `say` is told once of each machine the
    full machine table has no row for."""

    def __init__(self, weights_path: Path, dims: Dims | None = None, *, per_machine: bool = False,
                 exclude: Mapping[str, float | None] | None = None, lr: float = 1e-3,
                 max_grad_norm: float = 1.0, seed: int = 0,
                 say: Callable[[str], None] = lambda line: print(line, file=sys.stderr, flush=True)) -> None:
        torch.manual_seed(seed)
        self.exclude = dict(exclude or {})
        self.weights_path = Path(weights_path)
        self.steps = 0
        # Per output the largest `log1p` target the model was fitted to (infinity: unknown, as of weights
        # resumed from before format 9), widened by every run it learns from; saved with the weights.
        self.limits: list[float] = [0.0] * OUTPUTS
        self.say = say
        self.switched = False
        self._rowless: set[str] = set()  # machines the full table has no row for
        resumed = None
        self.resume_note = "no weights"
        if dims is None and self.weights_path.exists():
            try:
                resumed = read_params(self.weights_path)
                dims = resumed[0]
            except WeightsInvalid as e:  # replaced by the first save
                self.resume_note = f"weights invalid ({e}): starting afresh"
            if resumed is not None and resumed[0].per_machine and not per_machine:
                resumed = dims = None
                self.resume_note = "weights trained per machine: starting afresh"
        self.model = ShardModel(dims or Dims(per_machine=per_machine))
        if resumed is not None:
            self.model.load_params(resumed[1])
            self.steps = resumed[2]
            self.model.machine_rows = resumed[3]
            self.limits = resumed[4]
            self.resume_note = f"resumed at step {self.steps}"
            if per_machine and not self.model.dims.per_machine:
                self.switch_per_machine()
                self.resume_note += ", switched from machine-generic to per machine"
            self._clear_free_rows()
        self.opt = torch.optim.Adam(self.model.parameters(), lr=lr)
        self.max_grad_norm = max_grad_norm

    def switch_per_machine(self) -> None:
        """Turn a machine-generic model into a per-machine one with the same outputs: every weight
        stays, no machine has a row yet, so each one's vector is zero as before. The first layer's
        columns that read the vector kept their random start, so a row learns from its first step."""
        self.model.dims = replace(self.model.dims, per_machine=True)
        self.model.machine_rows = {}
        self._clear_free_rows()
        self.switched = True

    def _clear_free_rows(self) -> None:
        """Zero the machine table's rows no machine has (a version 6 file, which named none, may
        hold rows of machines hashed to them), so that a new machine starts from zero."""
        taken = set(self.model.machine_rows.values())
        with torch.no_grad():
            for row in range(self.model.dims.machines):
                if row not in taken:
                    self.model.machines[row] = 0.0

    def assign_row(self, machine: str) -> None:
        """Give a machine learned from its row of the machine table: the first free one, kept from
        then on. With the table full it has none, its vector stays zero, and `say` is told once."""
        rows, dims = self.model.machine_rows, self.model.dims
        if not dims.per_machine or machine in rows or machine in self._rowless:
            return
        taken = set(rows.values())
        free = next((row for row in range(dims.machines) if row not in taken), None)
        if free is None:
            self._rowless.add(machine)
            self.say(f"trainer: machine {machine} gets no vector of its own: all {dims.machines} rows of the "
                     "machine table are taken; it is predicted with the zero vector")
            return
        rows[machine] = free

    def trains_on(self, rec: RunRecord) -> bool:
        """Whether a run is learned from: a finished one (not cancelled), not excluded, with the
        default's estimate at its start (an input of the model), in the model's vocabulary (a
        record stored before it is not, `RunRecord.vocabulary`)."""
        return (rec.status in TRAINED_STATUSES and not self.excluded(rec) and rec.default is not None
                and rec.vocabulary == VOCABULARY)

    def excluded(self, rec: RunRecord) -> bool:
        """Whether `exclude` names the run: its machine's, started before the machine's bound."""
        return Exclusion(self.exclude).excluded(rec)

    def step(self, rec: RunRecord) -> float | None:
        """One gradient step on a finished run; its loss before the step, None when skipped."""
        if not self.trains_on(rec):
            return None
        self.assign_row(rec.machine)
        losses = self.model.run_losses(rec)
        if losses is None or not math.isfinite(float(losses[0].detach())):
            return None
        self._widen(rec)
        self._update(*losses)
        return float(losses[0].detach())

    def _widen(self, rec: RunRecord) -> None:
        """Take the run's targets into the range the model was fitted to (`limits`)."""
        got = run_limits(rec)
        if got is not None:
            self.limits = [max(a, b) for a, b in zip(self.limits, got)]

    def _update(self, loss: torch.Tensor, diff_loss: torch.Tensor) -> None:
        """One step: the network's parameters on `loss`, the peak's differences on `diff_loss`, each
        clipped by its own norm, so the first take the steps they would take without the second."""
        self.opt.zero_grad()
        loss.backward()
        diff_loss.backward()
        nn.utils.clip_grad_norm_(self.model.network(), self.max_grad_norm)
        nn.utils.clip_grad_norm_(self.model.differences(), self.max_grad_norm)
        self.opt.step()
        self.steps += 1

    def step_batch(self, recs: Sequence[RunRecord], weights: Sequence[float] | None = None) -> float | None:
        """One gradient step on the mean loss of a batch of finished runs (those it trains on and
        that have a series), each run's loss times its weight in `weights` (1 without); the
        runs' unweighted mean loss before the step (so the loss logged over time does not move
        with the weights), None when none of them counts."""
        losses: list[torch.Tensor] = []
        diff_losses: list[torch.Tensor] = []
        ws: list[float] = []
        for i, rec in enumerate(recs):
            if not self.trains_on(rec):
                continue
            self.assign_row(rec.machine)
            x = self.model.run_losses(rec)
            if x is not None and math.isfinite(float(x[0].detach())):
                self._widen(rec)
                losses.append(x[0])
                diff_losses.append(x[1])
                ws.append(1.0 if weights is None else float(weights[i]))
        if not losses:
            return None
        stacked, diffs = torch.stack(losses), torch.stack(diff_losses)
        if weights is not None:
            w = torch.tensor(ws)
            self._update((stacked * w).mean(), (diffs * w).mean())
        else:
            self._update(stacked.mean(), diffs.mean())
        return float(stacked.detach().mean())

    def consume(self, records: Iterable[RunRecord]) -> int:
        """A step on each run of `records`; the number of steps taken."""
        return sum(1 for rec in records if self.step(rec) is not None)

    def save(self, now: float) -> None:
        write_weights(self.weights_path, self.model.dims, self.model.params(), written_at=now, steps=self.steps,
                      machine_rows=self.model.machine_rows, limits=self.limits)
