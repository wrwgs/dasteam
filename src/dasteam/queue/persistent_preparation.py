"""Recoverable preparation of frozen source for persistent Lake trees."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import uuid
from typing import Any

from ..config import DasteamConfig, QueueConfig
from ..util import UsageError
from .manifest import validate_manifest
from .mirror import job_trees_dir


def preparation_job_id(job_id: str) -> str:
    """A deterministic child id makes creation recoverable after a crash."""
    return f'{job_id}-persistent-prepare-v1'


def safe_snapshot_layout(workspace: str, home: Path) -> bool:
    """Do not put the mirror or destination inside the source being copied."""
    if not workspace or not os.path.isabs(workspace):
        return False
    source = os.path.realpath(workspace)
    for dest in (home / 'persistent-sources', home / 'persistent-mirror', home / 'persistent-trees'):
        resolved = os.path.realpath(dest)
        if os.path.commonpath((source, resolved)) == source:
            return False
    return True


def preparation_manifest(job: dict[str, Any], config: DasteamConfig, qcfg: QueueConfig,
                         *, lake_identity: bool = False) -> dict[str, Any]:
    """One ordinary local queue build: snapshot I/O never runs in a dispatcher tick."""
    workspace = str(job['manifest']['workspace'])
    dest = job_trees_dir(config.home / 'persistent-sources', str(job['id'])) / 'source'
    raw = {'version': 1, 'workspace': workspace, 'label': f"prepare persistent source {job['id']}",
           'shards': [{'id': 'snapshot', 'kind': 'build', 'cwd': workspace, 'after': [],
                       # Outside the workspace: the existing home-only rule pins this to the dispatcher host.
                       'outputs': [str(dest)], 'cores': 1, 'expected_s': 30, 'idempotent': True,
                       'cmd': [sys.executable, '-m', 'dasteam.queue.persistent_prepare',
                               '--root', str(config.home / 'persistent-mirror'), '--workspace', workspace,
                               '--dest', str(dest), '--job', str(job['id']), '--max-files', str(qcfg.tree_max_files)]}]}
    if lake_identity:
        raw['shards'][0]['cmd'].append('--lake-identity')
    manifest, _ = validate_manifest(raw, queue_cfg=qcfg)
    return manifest


def reconcile_preparation(store: Any, job: dict[str, Any], config: DasteamConfig, qcfg: QueueConfig,
                          remaining_seconds: list[float]) -> dict[str, Any] | None:
    """Create or reconcile one preparation; pending/running means parent admission must wait.

    A deterministic child id and persisted token allow restart between claiming,
    creating the child, and accepting its receipt. A failed child permits the
    original single-host path. Runtime must cancel a live child if its parent is
    cancelled; callers must not run the original shards until a done receipt is
    used to establish the primary host's isolated tree.
    """
    from .persistent_lake import lake_manifest_eligible
    job_id = str(job['id'])
    prep = store.get_persistent_preparation(job_id=job_id)
    persistent = (qcfg.persistent_trees_enabled and lake_manifest_eligible(
        job.get('manifest') or {}, approved_targets=frozenset(qcfg.persistent_lake_targets)))
    if not (persistent) or job.get('cancel_requested'):
        # A job that already started in a frozen tree must stay on that source
        # even if the feature is turned off while it runs.
        if prep and prep['state'] == 'done' and job.get('host'):
            return prep
        if prep and prep['state'] == 'done':
            # If the original job starts on its mutable workspace while the
            # switch is off, this snapshot must not be reused on re-enabling.
            store.cancel_persistent_preparation(job_id=job_id)
        if prep and prep['state'] in ('pending', 'running'):
            child_id = preparation_job_id(job_id)
            child = store.get_job(child_id)
            if child and child['state'] in ('queued', 'running'):
                store.request_cancel(child_id)
            store.cancel_persistent_preparation(job_id=job_id)
        return None
    if prep is None:
        if not safe_snapshot_layout(str(job['manifest'].get('workspace') or ''), config.home):
            return None
        created = store.create_persistent_preparation(job_id=job_id)
        if not created:
            # A concurrent creator may have inserted the row after our read.
            # Never run on mutable source while that preparation is in flight.
            return store.get_persistent_preparation(job_id=job_id)
        prep = store.get_persistent_preparation(job_id=job_id)
    if prep['state'] == 'pending':
        token = 'persistent-prep-' + uuid.uuid4().hex
        store.claim_persistent_preparation(job_id=job_id, token=token)
        prep = store.get_persistent_preparation(job_id=job_id)
    if prep['state'] != 'running':
        return prep
    child_id = preparation_job_id(job_id)
    from .persistent_lake import qualification_request_key
    request = store.get_queue_meta(qcfg.name, qualification_request_key(job_id))
    manifest = preparation_manifest(job, config, qcfg,
                                    lake_identity=request == {'job': job_id, 'requested': True})
    child = store.get_job(child_id)
    if child is None:
        try:
            store.submit_job(job_id=child_id, queue_name=qcfg.name, who=job['who'], team=job.get('team', 'default'),
                             prio=job['prio'], label=manifest['label'], manifest=manifest)
        except UsageError:
            if store.get_job(child_id) is None:
                raise
        child = store.get_job(child_id)
    if child is None or child['manifest'] != manifest:
        store.finish_persistent_preparation(job_id=job_id, token=prep['token'], result=None)
    elif child['state'] in ('failed', 'cancelled'):
        store.finish_persistent_preparation(job_id=job_id, token=prep['token'], result=None)
    elif child['state'] == 'done':
        row = next((s for s in child['shards'] if s['shard_id'] == 'snapshot'), None)
        attempt = int(row['attempts']) if row else 0
        path = config.home / 'attempts' / qcfg.name / child_id / f'snapshot.{attempt}.out' / 'persistent-snapshot.json'
        try:
            result = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            result = None
        try:
            store.finish_persistent_preparation(job_id=job_id, token=prep['token'], result=result)
        except UsageError:
            store.finish_persistent_preparation(job_id=job_id, token=prep['token'], result=None)
    return store.get_persistent_preparation(job_id=job_id)


def reconcile_jobs(store: Any, jobs: list[dict[str, Any]], config: DasteamConfig, qcfg: QueueConfig,
                   history: Any) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """Return frozen-source records and parents waiting for queued preparation."""
    existing = {p['job_id']: p for p in store.list_active_persistent_preparations(queue_name=qcfg.name)}
    active: dict[str, dict[str, Any]] = {}
    blocked: set[str] = set()
    for job in jobs:
        if not (qcfg.persistent_trees_enabled) and job['id'] not in existing:
            continue
        try:
            specs = {s['id']: s for s in job['manifest'].get('shards', [])}
            remaining = []
            for row in job['shards']:
                spec = specs.get(row['shard_id'])
                if spec and spec.get('kind') != 'build' and row['state'] in ('pending', 'ready'):
                    remaining.append(history.shard_estimate(spec)[0])
            prep = reconcile_preparation(store, job, config, qcfg, remaining)
        except Exception as exc:
            # Never fall through to mutable-workspace execution while a
            # preparation is in flight merely because reconciliation failed.
            print(f"persistent preparation for {job['id']} could not be reconciled: {exc}", file=sys.stderr, flush=True)
            prep = store.get_persistent_preparation(job_id=job['id'])
        if prep and prep['state'] == 'done':
            active[job['id']] = prep
        elif prep and prep['state'] in ('pending', 'running'):
            blocked.add(job['id'])
    return active, blocked
