"""Classify recorded candidate jobs without inventing missing cold-build data.

This is an evidence census, not a counterfactual completion-time simulator.
It reads an existing wait-interval census and a read-only snapshot of job
manifests; it cannot establish fit, placement, or speedup from aggregate room.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sqlite3

from dasteam.queue.spread import manifest_eligible


def preparation_costs(paths: list[Path]) -> dict[str, dict | None]:
    """Collect frozen-source events; conflicting records remain unknown.

    Dispatcher restarts can repeat an event. Equal records are one observation,
    not multiple measurements. A different snapshot or cost for one job is
    ambiguous and fails closed.
    """
    costs: dict[str, dict | None] = {}
    for path in paths:
        with path.open(encoding='utf-8') as source:
            for line in source:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if (not isinstance(event, dict) or event.get('ev') != 'tree_preparation'
                        or event.get('action') != 'source_frozen' or event.get('ok') is not True):
                    continue
                job, snapshot, duration = event.get('job'), event.get('snapshot'), event.get('duration_s')
                size, copied = event.get('snapshot_bytes'), event.get('source_bytes_copied')
                try:
                    valid_duration = type(duration) in (int, float) and math.isfinite(duration) and duration >= 0
                except OverflowError:
                    valid_duration = False
                if (not isinstance(job, str) or not job or not isinstance(snapshot, str) or not snapshot
                        or not valid_duration
                        or type(size) is not int or size < 0 or type(copied) is not int or copied < 0):
                    continue
                cost = {'snapshot': snapshot, 'snapshot_s': duration, 'snapshot_bytes': size,
                        'source_bytes_copied': copied}
                if job in costs and costs[job] != cost:
                    costs[job] = None
                elif job not in costs:
                    costs[job] = cost
    return costs


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--waits', type=Path, required=True)
    p.add_argument('--database', type=Path, required=True)
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--events', type=Path, nargs='*', default=[], help='event logs with source preparation costs')
    args = p.parse_args()
    waits = json.loads(args.waits.read_text())
    costs = preparation_costs(args.events)
    uri = args.database.resolve().as_uri() + '?mode=ro'
    con = sqlite3.connect(uri, uri=True)
    rows = []
    try:
        for w in waits['wait_job_host']:
            if w['wait_shard_seconds'] <= 0:
                continue
            row = con.execute('SELECT manifest FROM jobs WHERE id = ?', (w['job'],)).fetchone()
            if row is None:
                status = 'manifest unavailable'
            elif not manifest_eligible(json.loads(row[0])):
                status = 'static prerequisites not met'
            else:
                # Historical outcome coverage must be joined to build closures before
                # any cost model scores this job. No synthetic p90 is substituted.
                status = 'cost and finish-time evidence not established'
            rows.append({**w, 'status': status, 'preparation': costs.get(w['job']),
                         'predicted_saving_s': None})
    finally:
        con.close()
    totals = {}
    for row in rows:
        totals[row['status']] = totals.get(row['status'], 0) + 1
    args.output.write_text(json.dumps({'begin': waits['begin'], 'end': waits['end'],
                                      'counts': totals, 'jobs': rows}, indent=2) + '\n')
    print(json.dumps({'counts': totals, 'jobs': len(rows)}))


if __name__ == '__main__':
    main()
