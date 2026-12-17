"""Keyed fingerprints for an effective build environment.

This helper does not approve exclusions or attest external files.  A caller
must supply a stable, secret host key and establish that ignored variables
cannot affect the qualified target before using a fingerprint for reuse.
"""
from __future__ import annotations

import hashlib

from .mirror import MirrorError, SOURCE_TREE_ENV
from .shard_environment import dispatcher_queue_environment


def environment_identity(environment: dict[str, str], *, key: bytes,
                         ignored: frozenset[str] = frozenset()) -> str:
    """Fingerprint every effective variable, with explicit policy-bound exclusions."""
    if not isinstance(key, bytes) or not 32 <= len(key) <= 64:
        raise MirrorError('environment fingerprint needs a secret host key')
    if not isinstance(environment, dict) or not isinstance(ignored, frozenset):
        raise MirrorError('invalid environment fingerprint input')

    def name_ok(name: object) -> bool:
        return isinstance(name, str) and bool(name) and '=' not in name and '\0' not in name

    if (any(not name_ok(name) for name in ignored)
            or any(not name_ok(name) or not isinstance(value, str) or '\0' in value
                   for name, value in environment.items())):
        raise MirrorError('invalid environment variable')
    digest = hashlib.blake2b(key=key, digest_size=32, person=b'dasteam-env-v1')
    def field(text: str) -> None:
        try:
            data = text.encode('utf-8', 'surrogateescape')
        except UnicodeEncodeError as exc:
            raise MirrorError('environment cannot be encoded') from exc
        digest.update(len(data).to_bytes(8, 'big'))
        digest.update(data)

    field('ignored')
    digest.update(len(ignored).to_bytes(4, 'big'))
    for name in sorted(ignored):
        field(name)
    field('included')
    included = sorted(name for name in environment if name not in ignored)
    digest.update(len(included).to_bytes(4, 'big'))
    for name in included:
        field(name)
        field(environment[name])
    return 'environment:' + digest.hexdigest()


def queue_origin_environment_identity(environment: dict[str, str], *, key: bytes,
                                      injected: dict[str, str]) -> str:
    """Fingerprint non-queue values after a trusted caller establishes origin.

    The values in ``injected`` must come from the queue's own environment
    builders after all overrides, not from a job's claimed policy. This helper
    checks the values but cannot authenticate their origin by itself.
    """
    names = set(dispatcher_queue_environment(job='', shard='', attempt=0, token='', jobs='', out=''))
    names.update(('QUEUE_WORKER', SOURCE_TREE_ENV))
    if (not isinstance(environment, dict) or not isinstance(injected, dict) or not set(injected).issubset(names)
            or any(not isinstance(value, str) or environment.get(name) != value
                   for name, value in injected.items())):
        raise MirrorError('queue environment origin does not match effective values')
    identity = environment_identity(environment, key=key, ignored=frozenset(injected))
    versioned = hashlib.sha256(b'dasteam-build-env-origin-v1\0' + identity.encode('ascii')).hexdigest()
    return 'environment:' + versioned
