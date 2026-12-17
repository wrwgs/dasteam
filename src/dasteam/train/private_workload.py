"""Offline, no-neighbour workload-identity model for measured private memory.

This experiment is deliberately not a production predictor or weights format. Input
is a frozen JSONL of start/series/end triples; no held-out row is used for training.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
import csv
import json
import math
from pathlib import Path
import random
from typing import Any

import torch

from ..queue.model_weights import Dims
from ..queue.runrecord import RunRecord, start_default
from ..queue.workload_model import model_tokens
from .model import ShardModel


@dataclass(frozen=True)
class Example:
    record: RunRecord
    identity: str
    kind: str
    completed: float
    baseline: float | None
    combined_bound: float | None
    source: str
    job: str
    shard: str
    known_noop_build: bool


def example_from_pair(pair: dict[str, Any], *, local_name: str = 'local') -> Example | None:
    """Use observed start inputs only; no shadow roll or reconstructed neighbours."""
    start, series, end = (pair.get(k) or {} for k in ('start', 'series', 'end'))
    workload, identity = start.get('workload'), start.get('key_workload')
    memory = series.get('memory_v1') or {}
    peak = memory.get('private_peak_gib')
    defaults = start_default(start)
    samples = series.get('series') or {}
    legacy_tokens = start.get('tokens')
    if (not isinstance(identity, str) or not isinstance(workload, dict)
            or not isinstance(workload.get('items'), list) or not isinstance(legacy_tokens, list)
            or not all(isinstance(t, str) for t in legacy_tokens) or defaults is None
            or not isinstance(peak, (int, float)) or isinstance(peak, bool) or not math.isfinite(peak) or peak < 0
            or end.get('state') not in ('done', 'failed')
            or end.get('oom_killed') or end.get('exit') in (-9, 124, 137)):
        return None
    try:
        own = model_tokens({'key_workload': identity, 'workload': workload})
        mem = tuple(float(x) for x in samples['mem_gib'])
        cpu = tuple(float(x) for x in samples['cpu_cores'])
        interval = float(samples['interval_s'])
        start_time = float(start['t'])
        completed = float(series['t'])
        wall = float(series['wall_s'])
        if (not mem or not cpu or not all(math.isfinite(x) for x in (interval, start_time, completed, wall))
                or interval <= 0 or wall <= 0 or completed < start_time):
            return None
        if any(not math.isfinite(x) or x < 0 for x in (*mem, *cpu)):
            return None
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    family = str(start.get('key_family') or '')
    profile = family.removeprefix('profile:') if family.startswith('profile:') else ''
    kind = ('fixture' if '/fixtures/' in f'/{profile}/' else
            'build' if '/build/' in f'/{profile}/' or series.get('kind') == 'build' else 'other')
    size = series.get('inputs_size') or {}
    est = start.get('est') or {}
    split = est.get('checkout') and isinstance(est.get('mapped'), (int, float))
    combined = est.get('combined_bound') if split else None
    baseline = est.get('bound') if split and isinstance(combined, (int, float)) else None
    # Namespace command tokens so an arbitrary argument cannot masquerade as a
    # structured workload quantity token consumed by the workload encoder.
    rec = RunRecord(tokens=tuple('legacy:' + t for t in legacy_tokens) + tuple(own),
                    key_exact=f'profile:{profile}|{identity}',
                    machine=str(start.get('worker') or local_name), start=start_time, wall_s=wall,
                    status=str(series.get('state') or 'done'), exit_code=int(series.get('exit') or 0),
                    interval_s=interval, mem_gib=mem, cpu_cores=cpu, neighbours=(),
                    peak_gib=float(peak), peak_at_s=None,
                    input_files=size.get('files') if isinstance(size.get('files'), int) else None,
                    input_bytes=size.get('bytes') if isinstance(size.get('bytes'), int) else None,
                    default=defaults, workload_context=None, memory_v1=memory)
    return Example(rec, identity, kind, completed,
                   float(baseline) if isinstance(baseline, (int, float)) else None,
                   float(combined) if isinstance(combined, (int, float)) else None,
                   str(memory.get('source') or 'unknown'), str(start.get('job')), str(start.get('shard')),
                   series.get('kind') == 'build' and series.get('work_done') is False
                   and end.get('state') == 'done' and end.get('exit') == 0)


def split_examples(rows: list[Example], cutoff: float) -> tuple[list[Example], list[Example]]:
    # A run that started before the cutoff but finished after it is not training data.
    return ([r for r in rows if r.record.start < cutoff and r.completed <= cutoff],
            [r for r in rows if r.record.start >= cutoff])


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    at = fraction * (len(v) - 1)
    lo = int(at)
    hi = min(lo + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (at - lo)


def evaluate(pairs: list[dict[str, Any]], cutoff: float, *, epochs: int = 3,
             batch_size: int = 32, seed: int = 0,
             adjusted_train_only: bool = False,
             exclude_noop_builds: bool = False,
             local_name: str = 'local') -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Train from scratch on the past; evaluate comparable, later private reservations."""
    if epochs < 1 or batch_size < 1 or not math.isfinite(cutoff):
        raise ValueError('epochs and batch size must be positive; cutoff must be finite')
    rows = [x for pair in pairs if (x := example_from_pair(pair, local_name=local_name)) is not None]
    train, held = split_examples(rows, cutoff)
    excluded_noop_builds = 0
    if exclude_noop_builds:
        excluded_noop_builds = sum(x.known_noop_build for x in train)
        train = [x for x in train if not x.known_noop_build]
    excluded_training_sources = Counter()
    if adjusted_train_only:
        excluded_training_sources = Counter(x.source for x in train if x.source != 'rss_adjusted')
        train = [x for x in train if x.source == 'rss_adjusted']
    if not train or not held:
        raise ValueError('need nonempty training and held-out examples')
    torch.manual_seed(seed)
    torch.set_num_threads(1)
    model = ShardModel(Dims(workload_v2=True, per_machine=True, q_hi=0.98))
    optimizer = torch.optim.Adam(model.parameters(), lr=1e-3)
    rng = random.Random(seed)
    steps = 0
    epoch_losses = []
    for _ in range(epochs):
        order = list(train)
        rng.shuffle(order)
        total_loss = 0.0
        loss_count = 0
        for i in range(0, len(order), batch_size):
            losses = [model.run_loss(x.record) for x in order[i:i + batch_size]]
            losses = [x for x in losses if x is not None]
            if not losses:
                continue
            loss = torch.stack(losses).mean()
            if not bool(torch.isfinite(loss)):
                raise ValueError('non-finite training loss')
            optimizer.zero_grad()
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 5.0)
            optimizer.step()
            steps += 1
            total_loss += float(loss.detach()) * len(losses)
            loss_count += len(losses)
        if not loss_count:
            raise ValueError('no usable training loss')
        epoch_losses.append(total_loss / loss_count)
    counts = Counter(x.identity for x in train)
    comparable = [x for x in held if x.baseline is not None and x.combined_bound is not None]
    results = []
    model.eval()
    with torch.no_grad():
        for i in range(0, len(comparable), batch_size):
            group = comparable[i:i + batch_size]
            logits = model.start_outputs([x.record for x in group])
            highs = torch.maximum(logits[:, 6], logits[:, 7]).clamp(min=0, max=20)
            predictions = torch.expm1(highs).tolist()
            for row, pred in zip(group, predictions):
                # Stage 2 caps a private bound by the same recorded combined bound.
                reserve = min(max(0.25, float(pred)), float(row.combined_bound))
                results.append({'host': row.record.machine, 'kind': row.kind, 'job': row.job,
                                'shard': row.shard, 'identity': row.identity,
                                'training_rows_for_identity': counts[row.identity],
                                'source': row.source, 'actual_private_gib': row.record.peak_gib,
                                'model_bound_gib': reserve, 'history_bound_gib': row.baseline})
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in results:
        groups[(row['host'], row['kind'])].append(row)
    table = []
    for (host, kind), group in sorted(groups.items()):
        for name in ('model', 'history'):
            v = [r[f'{name}_bound_gib'] for r in group]
            missed = sum(r['actual_private_gib'] > r[f'{name}_bound_gib'] for r in group)
            table.append({'host': host, 'kind': kind, 'method': name, 'n': len(group),
                          'exceedances': missed, 'exceedance_pct': 100 * missed / len(group),
                          'median_gib': _percentile(v, .5), 'p90_gib': _percentile(v, .9),
                          'sum_gib': sum(v)})
    report = {'train_rows': len(train), 'holdout_rows': len(held), 'comparable_rows': len(results),
              'held_out_without_baseline': len(held) - len(comparable), 'epochs': epochs,
              'q_high': .98, 'seed': seed, 'training_steps': steps, 'epoch_mean_losses': epoch_losses,
              'training_sources': dict(Counter(x.source for x in train)),
              'excluded_training_sources': dict(excluded_training_sources),
              'excluded_noop_builds': excluded_noop_builds,
              'holdout_sources': dict(Counter(x.source for x in held)),
              'identities_train': len(counts), 'heldout_identity_seen_in_train': sum(counts[x.identity] > 0 for x in held),
              'train_rows_per_identity': dict(counts), 'table': table}
    return report, results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pairs', type=Path, required=True)
    parser.add_argument('--cutoff', type=float, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--epochs', type=int, default=3)
    parser.add_argument('--local-name', default='local', help='name recorded for local dispatcher runs')
    parser.add_argument('--adjusted-train-only', action='store_true',
                        help='sensitivity run: exclude conservative training targets, keep the same holdout')
    parser.add_argument('--exclude-noop-builds', action='store_true',
                        help='exclude confirmed successful no-op builds from training only')
    args = parser.parse_args()
    if args.epochs < 1:
        parser.error('epochs must be positive')
    with args.pairs.open() as stream:
        pairs = [json.loads(line) for line in stream]
    report, results = evaluate(pairs, args.cutoff, epochs=args.epochs,
                               adjusted_train_only=args.adjusted_train_only,
                               exclude_noop_builds=args.exclude_noop_builds, local_name=args.local_name)
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / 'report.json').write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    if results:
        with (args.output / 'heldout.csv').open('w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0]))
            writer.writeheader()
            writer.writerows(results)
    print(f"train={report['train_rows']} held={report['holdout_rows']} comparable={report['comparable_rows']}")


if __name__ == '__main__':
    main()
