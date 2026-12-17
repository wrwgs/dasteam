#!/usr/bin/env python3
"""Freeze joined queue event/series triples for the offline private model experiment."""
import argparse
import gzip
import json
import os
from pathlib import Path
import tempfile
import time


def records(paths):
    for path in paths:
        opener = gzip.open if path.suffix == '.gz' else open
        try:
            with opener(path, 'rt', encoding='utf-8') as stream:
                for line in stream:
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        # A partial line can be present at the active log's end.
                        if not line.endswith('\n'):
                            continue
                        raise
        except FileNotFoundError:
            continue


def key(row):
    return row.get('job'), row.get('shard'), row.get('attempt')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--logs', type=Path, required=True)
    parser.add_argument('--queue', default='default')
    parser.add_argument('--since', type=float, required=True, help='first eligible start, epoch seconds')
    parser.add_argument('--snapshot', type=float, default=None, help='exclusive snapshot time, epoch seconds')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    snapshot = time.time() if args.snapshot is None else args.snapshot
    if not 0 < args.since < snapshot:
        parser.error('since must precede snapshot')
    archive = args.logs / 'archive'
    prefix = f'queue-{args.queue}'
    events = [*sorted(archive.glob(f'{prefix}.jsonl.*.gz')), args.logs / f'{prefix}.jsonl.1',
              args.logs / f'{prefix}.jsonl']
    series_files = [*sorted(archive.glob(f'{prefix}-series.jsonl.*.gz')),
                    args.logs / f'{prefix}-series.jsonl.1', args.logs / f'{prefix}-series.jsonl']
    starts, ends, series = {}, {}, {}
    for row in records(events):
        if row.get('ev') == 'start' and args.since <= row.get('t', 0) < snapshot:
            starts[key(row)] = row
        elif row.get('ev') == 'end' and row.get('t', 0) < snapshot:
            ends[key(row)] = row
    for row in records(series_files):
        if row.get('t', 0) < snapshot and key(row) in starts:
            series[key(row)] = row
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=args.output.parent, prefix='.private-pairs-')
    count = 0
    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
        for identity, start in starts.items():
            sample, end = series.get(identity), ends.get(identity)
            if sample is None or end is None or not start.get('key_workload'):
                continue
            memory = sample.get('memory_v1') or {}
            if not isinstance(memory.get('private_peak_gib'), (int, float)):
                continue
            stream.write(json.dumps({'start': start, 'series': sample, 'end': end},
                                    separators=(',', ':')) + '\n')
            count += 1
    os.replace(name, args.output)
    print(json.dumps({'since': args.since, 'snapshot': snapshot, 'joined_identity_private': count}))


if __name__ == '__main__':
    main()
