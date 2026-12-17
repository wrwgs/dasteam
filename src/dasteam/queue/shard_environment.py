"""Construct the exact environment passed to a queue shard."""
from __future__ import annotations

from collections.abc import Iterable, Mapping
import os
from typing import Any

from ..adapters.base import without_agent_identity
from .mirror import SOURCE_TREE_ENV

# A shard must not inherit the queue variables of the agent or shard that
# happened to start the dispatcher or worker.
SHARD_ENV = (
    'QUEUE_ID', 'QUEUE_SHARD', 'QUEUE_ATTEMPT', 'QUEUE_JOBS', 'QUEUE_TOKEN', 'QUEUE_OUT', 'QUEUE_WORKER',
    'QUEUE_WHO', 'VQ_ID', 'VQ_SHARD', 'VQ_JOBS', 'VQ_OUT',
)


def dispatcher_queue_environment(*, job: str, shard: str, attempt: int, token: str,
                                 jobs: str, out: str | None) -> dict[str, str]:
    """Values the dispatcher itself supplies; worker overrides may replace them.

    This is origin information at one stage only. It must not authorize an
    exclusion until later overrides and the actual process are verified.
    """
    injected = {'QUEUE_ID': job, 'QUEUE_SHARD': shard, 'QUEUE_ATTEMPT': str(attempt),
                'QUEUE_JOBS': jobs, 'QUEUE_TOKEN': token, 'VQ_ID': job,
                'VQ_SHARD': shard, 'VQ_JOBS': jobs}
    if out is not None:
        injected.update({'QUEUE_OUT': out, 'VQ_OUT': out})
    return injected


def runner_process_environment(inherited: Mapping[str, str], *, unset: Iterable[str],
                               package_source: str) -> dict[str, str]:
    """Construct the environment inherited by a worker's runner process."""
    env = dict(inherited)
    for name in unset:
        env.pop(name, None)
    existing = env.get('PYTHONPATH', '')
    parts = [part for part in existing.split(os.pathsep) if part]
    if package_source not in parts:
        env['PYTHONPATH'] = os.pathsep.join([package_source, *parts]) if parts else package_source
    return env


def effective_shard_environment(inherited: Mapping[str, str], *, who: Any,
                                explicit: Mapping[Any, Any], source_tree: str | None) -> dict[str, str]:
    """Apply the runner's identity, shard, override and provenance rules."""
    env = {k: v for k, v in without_agent_identity(inherited).items() if k not in SHARD_ENV}
    if who:
        env['QUEUE_WHO'] = str(who)
    for name, value in explicit.items():
        env[str(name)] = str(value)
    env.pop(SOURCE_TREE_ENV, None)
    if source_tree is not None:
        env[SOURCE_TREE_ENV] = source_tree
    return env
