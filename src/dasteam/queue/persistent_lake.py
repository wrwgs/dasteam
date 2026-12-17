"""Conservative source-side Lake compatibility identity.

This is one necessary check, not qualification of a command, build script,
environment, or installed compiler.  Those must be attested independently
before a scheduler may use persistent trees.
"""
from __future__ import annotations

import hashlib
import math
import os
from pathlib import Path
import re
import stat

from .mirror import MirrorError, TREE_EXCLUDE
from .manifest import paths_inside


_PINNED_LEAN = re.compile(r'leanprover/lean4:v[0-9]+\.[0-9]+\.[0-9]+(?:-rc[0-9]+)?\Z')
_OVERRIDES = ('ELAN_TOOLCHAIN', 'LEAN_SYSROOT', 'LEAN_PATH')
_TARGET = re.compile(r'\+?[A-Za-z0-9_][A-Za-z0-9_.-]*\Z')


def qualification_request_key(job: str) -> str:
    return 'persistent:qualify:' + hashlib.sha256(job.encode('utf-8')).hexdigest()


def qualification_result_key(job: str) -> str:
    return 'persistent:source:' + hashlib.sha256(job.encode('utf-8')).hexdigest()


def reservation_key(job: str) -> str:
    return 'persistent:reservation:' + hashlib.sha256(job.encode('utf-8')).hexdigest()


def valid_placement(value: object, *, worker: str) -> bool:
    """Validate the original scheduler estimate stored with a lease request."""
    if not isinstance(value, dict) or set(value) != {'host', 'wait_s', 'run_s', 'finish_s', 'decided_at'}:
        return False
    def finite(number: object) -> bool:
        try:
            return type(number) in (int, float) and math.isfinite(number) and number >= 0
        except OverflowError:
            return False
    def seconds(number: object) -> bool:
        return number is None or finite(number)
    finish = value.get('finish_s')
    return bool(value.get('host') == worker and seconds(value.get('wait_s')) and seconds(value.get('run_s'))
                and finite(value.get('decided_at')) and isinstance(finish, dict) and 0 < len(finish) <= 256
                and all(isinstance(host, str) and 0 < len(host) <= 256 and seconds(estimate)
                        for host, estimate in finish.items()) and worker in finish)


def valid_reservation(value: object, *, job: str) -> bool:
    if not isinstance(value, dict) or value.get('job') != job:
        return False
    if not all(isinstance(value.get(k), str) and value[k] for k in
               ('worker', 'host', 'boot', 'checkout', 'compatibility', 'snapshot', 'token')):
        return False
    generation = value.get('generation')
    return bool(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}', value['worker'])
                and value['boot'].casefold() not in ('unknown', 'none', 'null')
                and os.path.isabs(value['checkout']) and re.fullmatch(r'lake:[0-9a-f]{64}', value['compatibility'])
                and re.fullmatch(r'persistent-[0-9a-f]{32}', value['token'])
                and (generation is None or (isinstance(generation, str) and re.fullmatch(r'[0-9a-f]{32}', generation))))


def qualified_source_identity(store, *, queue: str, job: str, preparation: dict) -> str | None:
    """Read a durable identity only when it names this completed snapshot."""
    if (not isinstance(preparation, dict) or preparation.get('state') != 'done'
            or not isinstance(preparation.get('snapshot'), str) or not preparation['snapshot']):
        return None
    value = store.get_queue_meta(queue, qualification_result_key(job))
    if (not isinstance(value, dict) or value.get('job') != job
            or value.get('snapshot') != preparation.get('snapshot')):
        return None
    identity = value.get('compatibility')
    return identity if isinstance(identity, str) and re.fullmatch(r'lake:[0-9a-f]{64}', identity) else None


def lake_environment_allowed(inherited: dict, overrides: dict) -> bool:
    """Reject common selectors that can bypass a source's pinned toolchain."""
    return all(not overrides.get(key, inherited.get(key)) for key in _OVERRIDES)


def manifest_eligible(manifest: dict) -> bool:
    """Conservative static prerequisites; not proof that two host trees are ready.

    Until task outputs can be merged, admit only tasks declaring no writes.
    Duplicated build closures may contain builds only, and all declared build
    writes and working directories must stay in the snapshotted workspace.
    Runtime placement must additionally check host capabilities, fresh snapshots,
    per-host completed dependencies, resources and global shard claims.
    """
    workspace = manifest.get('workspace')
    shards = manifest.get('shards')
    if not isinstance(workspace, str) or not workspace or not isinstance(shards, list) or not shards:
        return False
    if not all(isinstance(s, dict) and isinstance(s.get('id'), str) for s in shards):
        return False
    by_id = {s['id']: s for s in shards}
    if len(by_id) != len(shards):
        return False
    # The existing remote scheduler only creates host trees for jobs with a
    # build. No-build jobs otherwise run in the shared mutable workspace.
    if not any(s.get('kind') == 'build' for s in shards):
        return False
    for s in shards:
        if s.get('idempotent') is not True or s.get('always'):
            return False
        if (s.get('pools') or {}).get('exclusive', 0):
            return False
        if not paths_inside(str(s.get('cwd') or workspace), workspace):
            return False
        # Declared inputs outside the snapshot can change independently and
        # cannot be assumed identical on another host.
        if not all(paths_inside(str(path), workspace) for path in (s.get('inputs') or [])):
            return False
        writes = s.get('writes') or []
        if s.get('kind') == 'build':
            if not all(paths_inside(str(path), workspace) for path in writes):
                return False
            if any(by_id.get(dep, {}).get('kind') != 'build' for dep in s.get('after') or []):
                return False
        elif writes:
            return False
    return True



def lake_manifest_eligible(manifest: dict, *, approved_targets: frozenset[str]) -> bool:
    """Narrow static filter; installed toolchain and runtime state still need attestation.

    Only explicitly approved, direct `lake build TARGET...` invocations with
    declared writes in `.lake` qualify. Shell wrappers, flags, implicit default
    targets, mutable environment overrides and undeclared task writes do not.
    """
    if not isinstance(manifest, dict) or not isinstance(approved_targets, frozenset) or not approved_targets:
        return False
    if manifest.get('persistent_tree') is not True:
        return False
    if not all(isinstance(target, str) and _TARGET.fullmatch(target) for target in approved_targets):
        return False
    try:
        valid = manifest_eligible(manifest)
    except (TypeError, ValueError):
        return False
    if not valid:
        return False
    workspace = Path(os.path.normpath(manifest['workspace']))
    if not workspace.is_absolute():
        return False
    for shard in manifest['shards']:
        if shard.get('kind') != 'build':
            continue
        cmd = shard.get('cmd')
        if (not isinstance(cmd, list) or len(cmd) < 3 or cmd[:2] != ['lake', 'build']
                or not all(isinstance(target, str) and _TARGET.fullmatch(target) and target in approved_targets
                           for target in cmd[2:])):
            return False
        env = shard.get('env')
        if env is None:
            env = {}
        if not isinstance(env, dict) or env or not lake_environment_allowed({}, env):
            return False
        writes = shard.get('writes') or []
        if not writes:
            return False
        for path in writes:
            try:
                relative = Path(os.path.normpath(path)).relative_to(workspace)
            except (TypeError, ValueError):
                return False
            if '.lake' not in relative.parts:
                return False
    return True


def lake_source_identity(frozen: str | Path) -> str:
    """Hash every pinned Lean toolchain declaration in an immutable source tree."""
    supplied = Path(os.path.abspath(frozen))
    if supplied.is_symlink() or not supplied.is_dir():
        raise MirrorError('Lake source is not a frozen directory')
    root = Path(os.path.realpath(supplied))
    declarations: list[tuple[str, str]] = []
    def walk_error(exc: OSError) -> None:
        raise MirrorError('Lake source cannot be enumerated') from exc

    for directory, dirs, files in os.walk(root, followlinks=False, onerror=walk_error):
        dirs[:] = [name for name in dirs if name not in TREE_EXCLUDE]
        for name in dirs:
            link = Path(directory) / name
            if link.is_symlink():
                target = Path(os.path.realpath(link))
                if (os.path.isabs(os.readlink(link)) or os.path.commonpath((str(root), str(target))) != str(root)
                        or TREE_EXCLUDE.intersection(target.relative_to(root).parts)):
                    raise MirrorError('Lake source contains an escaping or excluded directory symlink')
        if 'lean-toolchain' not in files:
            continue
        path = Path(directory) / 'lean-toolchain'
        if path.is_symlink():
            raise MirrorError('Lake toolchain declaration cannot be a symlink')
        try:
            fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | getattr(os, 'O_NOFOLLOW', 0))
            with os.fdopen(fd, 'rb') as f:
                if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
                    raise MirrorError('Lake toolchain declaration is not a regular file')
                content = f.read(257)
            if len(content) > 256:
                raise MirrorError('Lake toolchain declaration is too large')
            value = content.decode('ascii').strip()
        except (OSError, UnicodeError) as exc:
            raise MirrorError('Lake toolchain declaration cannot be read') from exc
        if not _PINNED_LEAN.fullmatch(value):
            raise MirrorError('Lake toolchain must be a pinned Lean release')
        declarations.append((path.relative_to(root).as_posix(), value))
        if len(declarations) > 128:
            raise MirrorError('too many Lake toolchain declarations')
    if not any(path == 'lean-toolchain' for path, _ in declarations):
        raise MirrorError('Lake source has no root toolchain declaration')
    digest = hashlib.sha256()
    for path, value in sorted(declarations):
        digest.update(path.encode('utf-8', 'surrogateescape') + b'\0' + value.encode('ascii') + b'\0')
    return 'lake:' + digest.hexdigest()
