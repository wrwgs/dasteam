"""Queued preparation of one immutable job source snapshot."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import time

from ..util import atomic_write_text
from .mirror import freeze_job_source


def prepare(*, root: str, workspace: str, dest: str, job: str, out: Path,
            max_files: int, lake_identity: bool = False) -> dict:
    """Freeze the source and publish a small receipt after successful preparation."""
    start = time.monotonic()
    rec = freeze_job_source(root, workspace, dest, job=job, max_files=max_files)
    result = {'version': 1, 'job': job, 'path': rec['path'], 'snapshot': rec['snapshot'],
              'source_tree': rec.get('source_tree'), 'file_count': rec.get('file_count'),
              'snapshot_bytes': rec.get('snapshot_bytes'), 'source_bytes_copied': rec.get('source_bytes_copied'),
              'duration_s': round(time.monotonic() - start, 3), 'reused': bool(rec.get('reused'))}
    if lake_identity:
        from .mirror import MirrorError
        from .persistent_lake import lake_source_identity
        try:
            result['lake_compatibility'] = lake_source_identity(rec['path'])
        except MirrorError:
            # Unsupported source stays a valid frozen source, but cannot
            # qualify for persistent Lake reuse.
            result['lake_compatibility'] = None
        result['duration_s'] = round(time.monotonic() - start, 3)
    atomic_write_text(out / 'persistent-snapshot.json', json.dumps(result))
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', required=True)
    p.add_argument('--workspace', required=True)
    p.add_argument('--dest', required=True)
    p.add_argument('--job', required=True)
    p.add_argument('--max-files', type=int, required=True)
    p.add_argument('--lake-identity', action='store_true')
    args = p.parse_args()
    out = os.environ.get('QUEUE_OUT')
    if not out:
        p.error('QUEUE_OUT is required')
    result = prepare(root=args.root, workspace=args.workspace, dest=args.dest, job=args.job,
                     out=Path(out), max_files=args.max_files, lake_identity=args.lake_identity)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
