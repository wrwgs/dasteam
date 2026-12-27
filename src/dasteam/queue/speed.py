# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Timeouts in seconds of the queue's reference machine (docs/queue.md, "Timeouts per machine").

A shard's timeout (its manifest's `timeout_s`, a recipe's, the ceiling `max_shard_s`, and the
limit of its checkout's preparation `tree_prepare_timeout_s`) is written in seconds of one machine,
the queue's `timeout_reference`, and scaled on each machine by its factor: how much slower its
single thread is than the reference's, never below 1 (a faster machine does not shorten a
timeout) and never above `FACTOR_MAX`. Where the machine also limits the shard's CPU below what it
is estimated to use (`shard_cpu_cap_factor`), the shard's own timeout is stretched once more by the
estimate over the limit (`PlanEstimate.cpu_stretch`), as its predicted time is, but never above
`CPU_STRETCH_MAX`: a wrong estimate must not keep a hung shard running for long.

The speed is measured, never configured: each worker runs `measure` at its start and every
`REMEASURE_S` while it runs, idle or busy, on a thread of its own (`SpeedProbe`), and publishes
the minimum of `BENCH_RUNS` runs of a fixed stdlib workload in CPU seconds of that thread
(`bench_s`, with the time it was taken, `bench_at`, and the hardware it was taken on,
`bench_identity`). Load only ever adds (a busy sibling thread of the core inflates even CPU
seconds, and all runs of one measurement alike), so a machine's speed is the minimum of its
measurements of the last `WINDOW_S`. The dispatcher keeps it in the store (`SpeedTable`, queue
meta `META_KEY`), so the factor is defined while the reference's worker is offline; a change of
the hardware starts the machine's window anew; `rename-machine` carries a machine's entry to its
new name and `forget-machine` drops it. A minimum that moved by more than `ALERT_CHANGE` raises
one alert (`ALERT_KIND`, an event alert that resolves itself,
`daemon.monitor.EVENT_ALERT_TTL_MIN`).

The effective timeout is fixed when a shard is placed on a machine (`AttemptTimeout`), recorded
on the attempt (`shards.attempt_timeout`) and carried in its run spec; `queue show` prints it and a
timeout's kill names both numbers (`words`). No reference named, or none measured yet: factor 1
everywhere.

Work: `measure` is five runs of about 0.22 s of CPU each on alo-dev2 (four parts, `PARTS`, of
about 50 ms each there), under 3 s in all on the slowest machine, once per `REMEASURE_S`; a
worker's tick that falls into it shares the interpreter lock with it. A machine's entry holds the
measurements that can still become the minimum (`with_measurement`): about ln n of the window's n
when load varies at random, and never more than n (336). Everything else is O(m) in the m
machines of the table.
"""

from __future__ import annotations

import random
import threading
import time
import zlib
from dataclasses import dataclass
from typing import Any, Callable, Mapping, NamedTuple

from ..platform.metrics import machine_identity

META_KEY = "machine_speed"
BENCH_RUNS = 5
REMEASURE_S = 1800.0  # a running worker measures again this long after its last measurement
WINDOW_S = 7 * 86400.0  # a machine's speed is the minimum of its measurements of this long
FACTOR_MAX = 3.0  # no timeout is stretched further, however slow a machine measures
CPU_STRETCH_MAX = 3.0  # nor for a CPU limit, however many more cores its shard is estimated to use
ALERT_KIND = "machine_speed_changed"
ALERT_CHANGE = 0.15  # a machine's speed that moved by more than this share against the stored one alerts


_LCG_A, _LCG_C, _LCG_M = 1103515245, 12345, 0x7FFFFFFF


def _part_loop(_: Any) -> int:
    """The interpreter: integer arithmetic and branches."""
    x, acc = 12345, 0
    for i in range(1_000_000):
        x = (x * _LCG_A + _LCG_C) & _LCG_M
        if x & 1:
            acc += i
        else:
            acc ^= x
    return acc


def _part_alloc(_: Any) -> int:
    """Allocation and hashing of small objects: a dict of lists, filled and summed."""
    x = 54321
    table: dict[int, list[int]] = {}
    for _i in range(750_000):
        x = (x * _LCG_A + _LCG_C) & _LCG_M
        table.setdefault(x % 4096, []).append(x)
    return sum(len(v) for v in table.values())


def _part_sort(inputs: Mapping[str, Any]) -> int:
    """Compiled code on Python objects: timsort of 400k random integers."""
    return sorted(inputs["sort"])[200_000]


def _part_zlib(inputs: Mapping[str, Any]) -> int:
    """Compiled code on bytes: zlib compression of 3 MiB of 6-bit symbols."""
    return len(zlib.compress(inputs["zlib"], 6))


def _inputs() -> dict[str, Any]:
    """The fixed inputs of the compiled parts, made before any part is timed (a fixed seed)."""
    rng = random.Random(6201)
    return {"sort": [rng.getrandbits(31) for _ in range(400_000)],
            "zlib": rng.randbytes(3 << 20).translate(bytes(i % 64 for i in range(256)))}


# The parts of one run, in order, by name: what the control (`python3 -m dasteam.queue.speed`)
# shows one by one.
PARTS = {"loop": _part_loop, "alloc": _part_alloc, "sort": _part_sort, "zlib": _part_zlib}


def run_parts(inputs: Mapping[str, Any] | None = None) -> dict[str, float]:
    """CPU seconds of this thread each part of one run takes."""
    inputs = _inputs() if inputs is None else inputs
    out = {}
    for name, part in PARTS.items():
        t0 = time.thread_time()
        part(inputs)
        out[name] = time.thread_time() - t0
    return out


def measure(runs: int = BENCH_RUNS) -> float:
    """The minimum of `runs` runs of the workload (every part), in CPU seconds of this thread: the
    fastest the machine did now, since load only ever adds to a run."""
    inputs = _inputs()
    return min(sum(run_parts(inputs).values()) for _ in range(runs))


class Measurement(NamedTuple):
    """One `measure`: its result, when it was taken and on what hardware (`machine_identity`)."""

    bench_s: float
    at: float
    identity: str | None


class SpeedProbe:
    """`measure` at `start` and again every `interval_s` until `stop`, on a thread of its own, so
    neither a worker's start nor its heartbeat waits for it; `result` is the last `Measurement`,
    None until the first is done. `rest(interval_s)` waits between two measurements and returns
    True once stopped."""

    def __init__(self, measure_fn: Callable[[], float] = measure, *, interval_s: float = REMEASURE_S,
                 clock: Callable[[], float] = time.time, rest: Callable[[float], bool] | None = None) -> None:
        self._measure = measure_fn
        self._interval_s = interval_s
        self._clock = clock
        self._stopped = threading.Event()
        self._rest = self._stopped.wait if rest is None else rest
        self._measured = threading.Event()
        self._result: Measurement | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="speed-probe", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while True:
            bench = float(self._measure())
            self._result = Measurement(round(bench, 4), round(self._clock(), 3), machine_identity())
            self._measured.set()
            if self._rest(self._interval_s):
                return

    def stop(self) -> None:
        """No further measurement; one under way ends by itself."""
        self._stopped.set()

    def result(self) -> Measurement | None:
        return self._result

    def wait(self, timeout_s: float | None = None) -> Measurement | None:
        """The last measurement, waiting for the first."""
        self._measured.wait(timeout_s)
        return self._result


def ratio_of(bench_s: float | None, ref_bench_s: float | None) -> float | None:
    """A machine's single-thread time against the reference's; None when either is unknown."""
    if not bench_s or not ref_bench_s or bench_s <= 0 or ref_bench_s <= 0:
        return None
    return float(bench_s) / float(ref_bench_s)


def factor_of(bench_s: float | None, ref_bench_s: float | None) -> float:
    """A machine's timeout factor: `ratio_of`, never below 1 nor above `FACTOR_MAX`; 1 when either
    speed is unknown."""
    ratio = ratio_of(bench_s, ref_bench_s)
    return 1.0 if ratio is None else min(FACTOR_MAX, max(1.0, ratio))


@dataclass(frozen=True)
class SpeedTable:
    """The store's record of each machine's speed (queue meta `META_KEY`): `{"machines": {<machine>:
    <entry>}, "reference": <machine> | null}`, the reference being the dispatcher's
    `timeout_reference` as it last wrote the record (what `queue workers` shows on any machine).

    An entry is `{"bench_s": s, "at": epoch, "later": [[at, s], ...], "identity": hardware}`: the
    minimum of the machine's measurements of the last `WINDOW_S` and when it was taken; the later
    measurements that become the minimum when the ones before them expire, by time and so by rising
    `bench_s` (absent when there is none); the hardware they were taken on (absent when unknown).
    An entry of the first two fields alone, from before the window, is a window of one
    measurement."""

    machines: Mapping[str, Mapping[str, Any]]
    reference: str | None = None

    @classmethod
    def from_record(cls, rec: Any) -> SpeedTable:
        out: dict[str, dict[str, Any]] = {}
        ref = None
        if isinstance(rec, Mapping):
            for name, e in (rec.get("machines") or {}).items():
                try:
                    window = [(float(e["at"]), float(e["bench_s"]))]
                    window += [(float(at), float(bench)) for at, bench in e.get("later") or ()]
                    identity = e.get("identity")
                except (AttributeError, KeyError, TypeError, ValueError):
                    continue
                if window[0][1] > 0:
                    out[str(name)] = cls._entry(window, None if identity is None else str(identity))
            ref = str(rec["reference"]) if rec.get("reference") else None
        return cls(out, ref)

    @staticmethod
    def _entry(window: list[tuple[float, float]], identity: str | None) -> dict[str, Any]:
        (at, bench), *later = window
        return {"bench_s": bench, "at": at, **({"later": [list(m) for m in later]} if later else {}),
                **({"identity": identity} if identity is not None else {})}

    def to_record(self) -> dict[str, Any]:
        return {"machines": {m: dict(e) for m, e in sorted(self.machines.items())}, "reference": self.reference}

    def bench(self, machine: str | None) -> float | None:
        e = self.machines.get(machine) if machine else None
        return None if e is None else float(e["bench_s"])

    def ratio(self, machine: str, reference: str | None) -> float | None:
        """`machine`'s single-thread time against `reference`'s (`ratio_of`)."""
        return ratio_of(self.bench(machine), self.bench(reference))

    def factor(self, machine: str, reference: str | None) -> float:
        """`machine`'s factor against `reference` (`factor_of`); 1 without a reference."""
        return factor_of(self.bench(machine), self.bench(reference))

    def with_measurement(self, machine: str, new: Measurement) -> SpeedTable:
        """The table with `new` in `machine`'s window; `self` when it is no news (`new` is not
        later than the window's last measurement).

        The window is the queue of a sliding minimum: `new` removes every measurement not below
        it, since it outlives them all, and then those older than `WINDOW_S` before it leave at
        the front; the front is the exact minimum of the window. Measurements expire against
        `new`, not the clock, so a machine that is offline keeps its speed. Both identities known
        and different: other hardware, a new window."""
        e = self.machines.get(machine)
        window: list[tuple[float, float]] = []
        identity = new.identity
        if e is not None:
            window = [(e["at"], e["bench_s"]), *((at, bench) for at, bench in e.get("later", ()))]
            if new.at <= window[-1][0]:
                return self
            known = e.get("identity")
            if identity is None:  # a worker from before the identity
                identity = known
            elif known is not None and known != identity:
                window = []
        window = [m for m in window if m[1] < new.bench_s and m[0] >= new.at - WINDOW_S]
        window.append((float(new.at), float(new.bench_s)))
        return SpeedTable({**self.machines, machine: self._entry(window, identity)}, self.reference)


@dataclass(frozen=True)
class AttemptTimeout:
    """The timeout of one attempt, fixed at its placement on `machine`: `base_s` the timeout in
    reference seconds (the declared one under the ceiling, `QueueConfig.shard_timeout_s`),
    `declared_s` the manifest's (None: undeclared, the ceiling applies), the `factor` and
    `effective_s` = base x factor x cpu_stretch, the limit the runner enforces there; `reference`
    the machine whose seconds `base_s` counts (None: none named). `prepare_s`: the checkout
    preparation's limit there, scaled by the factor alone (the preparation is not the command whose
    cores were estimated). `cpu_stretch`: the cores the command is estimated to use over the CPU
    limit it has there (`PlanEstimate.cpu_stretch`), at most `CPU_STRETCH_MAX`; 1 where no limit binds.
    `p90_s`, `p90_runs`: a build's `base_s` was raised above the declared timeout, for its last
    `p90_runs` runs that did work, whose 90th percentile is `p90_s` (`build_estimates.work_p90_s`);
    None: it was not."""

    machine: str
    base_s: float
    declared_s: float | None
    factor: float
    effective_s: float
    prepare_s: float
    reference: str | None
    cpu_stretch: float = 1.0
    p90_s: float | None = None
    p90_runs: int = 0

    @classmethod
    def place(cls, machine: str, base_s: float, declared_s: float | None, prepare_base_s: float,
              factor: float, reference: str | None, cpu_stretch: float = 1.0,
              raised_for: tuple[float, int] | None = None) -> AttemptTimeout:
        f, stretch = max(1.0, float(factor)), min(CPU_STRETCH_MAX, max(1.0, float(cpu_stretch)))
        return cls(machine=machine, base_s=float(base_s), declared_s=None if declared_s is None else float(declared_s),
                   factor=round(f, 4), effective_s=round(float(base_s) * f * stretch, 1),
                   prepare_s=round(float(prepare_base_s) * f, 1), reference=reference, cpu_stretch=round(stretch, 4),
                   p90_s=None if raised_for is None else round(raised_for[0], 1),
                   p90_runs=0 if raised_for is None else raised_for[1])

    def to_record(self) -> dict[str, Any]:
        return {"machine": self.machine, "base_s": self.base_s, "declared_s": self.declared_s,
                "factor": self.factor, "effective_s": self.effective_s, "prepare_s": self.prepare_s,
                "reference": self.reference, **({"cpu_stretch": self.cpu_stretch} if self.cpu_stretch != 1.0 else {}),
                **({"p90_s": self.p90_s, "p90_runs": self.p90_runs} if self.p90_s is not None else {})}

    @classmethod
    def from_record(cls, rec: Any) -> AttemptTimeout | None:
        if not isinstance(rec, Mapping):
            return None
        try:
            return cls(machine=str(rec["machine"]), base_s=float(rec["base_s"]),
                       declared_s=None if rec.get("declared_s") is None else float(rec["declared_s"]),
                       factor=float(rec["factor"]), effective_s=float(rec["effective_s"]),
                       prepare_s=float(rec["prepare_s"]),
                       reference=None if rec.get("reference") is None else str(rec["reference"]),
                       cpu_stretch=float(rec.get("cpu_stretch") or 1.0),
                       p90_s=None if rec.get("p90_s") is None else float(rec["p90_s"]),
                       p90_runs=int(rec.get("p90_runs") or 0))
        except (KeyError, TypeError, ValueError):
            return None

    def planning_s(self) -> float | None:
        """The timeout the scheduler's deadline arithmetic takes (`expected_remaining_s`): the
        effective one of a declared timeout; None for an undeclared one, as before scaling."""
        return None if self.declared_s is None else self.effective_s

    @property
    def scaled(self) -> bool:
        """Whether anything scales it on its machine or raised it above the declared one."""
        return self.factor != 1.0 or self.cpu_stretch != 1.0 or self.p90_s is not None

    def words(self) -> str:
        """`timeout 900 s x1.47 = 1323 s on adagio`, and where a CPU limit stretches it `timeout
        900 s x1.47 x1.50 (CPU cap) = 1984.5 s on adagio`; a raised one with why: `timeout 1000 s
        (declared 300 s, raised for the p90 500 s of 20 builds that did work) x1.60 = 1600 s on adagio`."""
        cap = f" x{self.cpu_stretch:.2f} (CPU cap)" if self.cpu_stretch != 1.0 else ""
        why = (f" (declared {self.declared_s:g} s, raised for the p90 {self.p90_s:g} s of {self.p90_runs} builds that did work)"
               if self.p90_s is not None and self.declared_s is not None else "")
        return f"timeout {self.base_s:g} s{why} x{self.factor:.2f}{cap} = {self.effective_s:g} s on {self.machine}"


def planning_timeout_s(sh: Mapping[str, Any], spec: Mapping[str, Any]) -> float | None:
    """The timeout of a running shard row `sh` (manifest spec `spec`) for the deadline
    arithmetic: its attempt's effective one when recorded, else the declared one (an attempt
    placed before the scaling)."""
    rec = AttemptTimeout.from_record(sh.get("attempt_timeout"))
    if rec is not None:
        return rec.planning_s()
    t = spec.get("timeout_s")
    return None if t is None else float(t)


if __name__ == "__main__":  # the benchmark alone, for a control: each part's minimum, and each run
    import platform
    import sys

    inputs = _inputs()
    runs = [run_parts(inputs) for _ in range(BENCH_RUNS)]
    totals = [sum(r.values()) for r in runs]
    print(f"{platform.node()} {platform.machine()} python {platform.python_version()} "
          f"({platform.python_implementation()} {platform.python_compiler()})", file=sys.stdout)
    print("min " + " ".join(f"{n}={min(r[n] for r in runs):.4f}" for n in PARTS)
          + f" total={min(totals):.4f}", file=sys.stdout)
    print("runs " + " ".join(f"{t:.4f}" for t in totals), file=sys.stdout)
