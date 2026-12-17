"""Host-local bookkeeping for persistent tree generations.

The worker can pin an explicitly supplied lease, but the dispatcher does not
yet create reservations and no automatic unpin or release is wired. A caller
must verify that every process using a lease has stopped before releasing it.
The token ledger is not yet bounded; this pool must not be enabled in service.
"""
from __future__ import annotations

import hashlib
import fcntl
import os
import re
from pathlib import Path
import sqlite3
import stat
import time
import uuid
from contextlib import closing
from typing import Any

from ..platform import fstype
from ..util import UsageError
from . import mirror

_LOCAL_FS_TYPES = frozenset({'0xef53', '0x58465342', '0x9123683e', '0x1021994', '0x794c7630',
                             '0x2fc12fc1', 'apfs', 'hfs', 'hfsplus'})


def persistent_attachment_evidence(unit: object, token: object, lease: object,
                                   attachment: object) -> dict[str, Any] | None:
    """Bind a verified gate attachment to an attempt and lease.

    This record is necessary but not sufficient to unpin: callers must also
    fence relaunch, rule out escaped processes, and prove the cgroup is empty.
    """
    if (not isinstance(unit, dict) or unit.get('backend') != 'cgroupv2' or not isinstance(lease, dict)
            or not _valid_cgroup_identity(attachment)):
        return None
    group, lease_token, generation, boot = unit.get('cgroup'), lease.get('token'), lease.get('generation'), lease.get('boot')
    if (not isinstance(group, str) or not os.path.isabs(group) or group.startswith('//')
            or os.path.normpath(group) != group or '\0' in group or len(group) > 4096
            or not isinstance(token, str) or not 0 < len(token) <= 256 or not token.isascii()
            or not token.isprintable() or lease.get('attempt_token') != token
            or not isinstance(lease_token, str) or not 0 < len(lease_token) <= 256
            or not lease_token.isascii() or not lease_token.isprintable()
            or not isinstance(generation, str) or len(generation) != 32
            or any(c not in '0123456789abcdef' for c in generation)
            or not isinstance(boot, str) or not boot or len(boot) > 128 or '\0' in boot or boot.strip() != boot
            or boot.casefold() in ('unknown', 'none', 'null')):
        return None
    return {'version': 2, 'attempt_hash': hashlib.sha256(token.encode()).hexdigest(),
            'lease_hash': hashlib.sha256(lease_token.encode()).hexdigest(),
            'generation': generation, 'boot': boot, 'cgroup': group, 'cgroup_identity': attachment}


def _valid_cgroup_identity(value: object) -> bool:
    return bool(isinstance(value, dict) and set(value) == {'device', 'inode'}
                and all(type(value[k]) is int and value[k] >= 0 for k in value))


def _cgroup_snapshot(unit: object, name: str, limit: int) -> tuple[dict[str, int], bytes] | None:
    if not isinstance(unit, dict) or unit.get('backend') != 'cgroupv2':
        return None
    path = unit.get('cgroup')
    if (not isinstance(path, str) or not os.path.isabs(path) or path.startswith('//')
            or os.path.normpath(path) != path or '\0' in path):
        return None
    group = Path(path)
    try:
        if group.is_symlink() or fstype.fs_type(group) != '0x63677270':
            return None
        group_fd = os.open(group, os.O_RDONLY | os.O_CLOEXEC | getattr(os, 'O_DIRECTORY', 0)
                           | getattr(os, 'O_NOFOLLOW', 0))
        try:
            before = os.fstat(group_fd)
            path_before = os.stat(group, follow_symlinks=False)
            identity = {'device': before.st_dev, 'inode': before.st_ino}
            if not stat.S_ISDIR(before.st_mode) or (path_before.st_dev, path_before.st_ino) != (before.st_dev, before.st_ino):
                return None
            fd = os.open(name, os.O_RDONLY | os.O_CLOEXEC | getattr(os, 'O_NOFOLLOW', 0)
                         | getattr(os, 'O_NONBLOCK', 0), dir_fd=group_fd)
            with os.fdopen(fd, 'rb') as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    return None
                data = stream.read(limit + 1)
            after = os.fstat(group_fd)
            path_after = os.stat(group, follow_symlinks=False)
            if (len(data) > limit or (after.st_dev, after.st_ino) != (before.st_dev, before.st_ino)
                    or (path_after.st_dev, path_after.st_ino) != (before.st_dev, before.st_ino)
                    or fstype.fs_type(group) != '0x63677270'):
                return None
            return identity, data
        finally:
            os.close(group_fd)
    except (OSError, ValueError):
        return None


def cgroup_process_attachment(unit: object, pid: int) -> dict[str, int] | None:
    """Observe cgroup-v2 membership together with its device and inode."""
    if type(pid) is not int or pid <= 0:
        return None
    observed = _cgroup_snapshot(unit, 'cgroup.procs', 1048576)
    if observed is None or str(pid).encode('ascii') not in observed[1].splitlines():
        return None
    return observed[0]


def cgroup_process_attached(unit: object, pid: int) -> bool:
    return cgroup_process_attachment(unit, pid) is not None


def cgroup_unit_stopped(unit: object, *, attachment: object = None) -> bool:
    """Return true only on instantaneous cgroup-v2 evidence of no process.

    The caller must prove attachment succeeded, prevent any pending launch or
    new process from entering the group, and preserve that fence through unpinning.
    """
    if not _valid_cgroup_identity(attachment):
        return False
    observed = _cgroup_snapshot(unit, 'cgroup.events', 4096)
    if observed is None or observed[0] != attachment:
        return False
    try:
        lines = [line.split() for line in observed[1].decode('ascii').splitlines()]
        populated = [parts for parts in lines if parts and parts[0] == 'populated']
        return populated == [['populated', '0']]
    except (UnicodeError, ValueError):
        return False


class HeldCgroup:
    """Hold a cgroup directory open; this alone does not authorize unpinning."""

    def __init__(self, path: Path, fd: int, identity: dict[str, int]):
        self._path = path
        self._fd: int | None = fd
        self._identity = identity

    @classmethod
    def open(cls, unit: object) -> HeldCgroup | None:
        if not isinstance(unit, dict) or unit.get('backend') != 'cgroupv2':
            return None
        path = unit.get('cgroup')
        if (not isinstance(path, str) or not os.path.isabs(path) or path.startswith('//')
                or os.path.normpath(path) != path or '\0' in path):
            return None
        group = Path(path)
        fd = None
        try:
            if group.is_symlink() or fstype.fs_type(group) != '0x63677270':
                return None
            fd = os.open(group, os.O_RDONLY | os.O_CLOEXEC | getattr(os, 'O_DIRECTORY', 0)
                         | getattr(os, 'O_NOFOLLOW', 0))
            opened = os.fstat(fd)
            current = os.stat(group, follow_symlinks=False)
            if (not stat.S_ISDIR(opened.st_mode) or (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino)
                    or fstype.fs_type(group) != '0x63677270'):
                os.close(fd)
                return None
            return cls(group, fd, {'device': opened.st_dev, 'inode': opened.st_ino})
        except (OSError, ValueError):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            return None

    def close(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def __enter__(self) -> HeldCgroup:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def matches(self, attachment: object) -> bool:
        if self._fd is None or not _valid_cgroup_identity(attachment) or attachment != self._identity:
            return False
        try:
            held = os.fstat(self._fd)
            current = os.stat(self._path, follow_symlinks=False)
            return bool(stat.S_ISDIR(current.st_mode) and
                        (held.st_dev, held.st_ino) == (current.st_dev, current.st_ino) ==
                        (self._identity['device'], self._identity['inode']) and
                        fstype.fs_type(self._path) == '0x63677270')
        except (OSError, ValueError):
            return False

    def stopped(self, *, attachment: object) -> bool:
        """Read the held group's events, also requiring the original path and identity."""
        if not self.matches(attachment):
            return False
        try:
            fd = os.open('cgroup.events', os.O_RDONLY | os.O_CLOEXEC | getattr(os, 'O_NOFOLLOW', 0)
                         | getattr(os, 'O_NONBLOCK', 0), dir_fd=self._fd)
            with os.fdopen(fd, 'rb') as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    return False
                data = stream.read(4097)
            if len(data) > 4096 or not self.matches(attachment):
                return False
            lines = [line.split() for line in data.decode('ascii').splitlines()]
            return [parts for parts in lines if parts and parts[0] == 'populated'] == [['populated', '0']]
        except (OSError, UnicodeError, ValueError):
            return False


class PersistentTreePool:
    def __init__(self, root: str | Path, *, max_trees: int):
        if type(max_trees) is not int or max_trees < 1:
            raise UsageError('persistent tree limit must be a positive integer')
        self.root = Path(os.path.abspath(root))
        self.max_trees = max_trees
        if self.root.is_symlink():
            raise UsageError('persistent tree pool cannot be a symlink')
        self.root.parent.mkdir(parents=True, exist_ok=True)
        parent_kind = fstype.fs_type(self.root.parent)
        if parent_kind is None or parent_kind.lower() not in _LOCAL_FS_TYPES:
            raise UsageError('persistent tree pool parent must be on a verified local filesystem')
        try:
            self.root.mkdir(parents=True, exist_ok=False, mode=0o700)
            created_root = True
        except FileExistsError:
            created_root = False
        kind = fstype.fs_type(self.root)
        if self.root.is_symlink() or kind is None or kind.lower() not in _LOCAL_FS_TYPES:
            raise UsageError('persistent tree pool must be a verified local directory, not a symlink')
        self.db = self.root / 'pool.sqlite3'
        if self.db.is_symlink():
            raise UsageError('persistent tree pool database cannot be a symlink')
        if not created_root and not self.db.is_file():
            raise UsageError('persistent tree pool metadata is missing; recovery is required')
        with closing(self._connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            version = conn.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0, 1):
                raise UsageError('unsupported persistent tree pool schema')
            if version == 0 and not created_root:
                raise UsageError('uninitialized persistent tree pool needs recovery')
            tables = {row['name'] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            required = {'generations', 'used_tokens', 'pool_meta', 'attempt_pins'}
            if version == 0 and tables.intersection(required):
                raise UsageError('unversioned persistent tree pool needs recovery')
            if version == 1 and not required <= tables:
                raise UsageError('persistent tree pool metadata is incomplete')
            conn.execute('CREATE TABLE IF NOT EXISTS generations ('
                         'id TEXT PRIMARY KEY, checkout TEXT NOT NULL, compatibility TEXT NOT NULL, '
                         'boot TEXT NOT NULL, state TEXT NOT NULL, lease_owner TEXT, lease_job TEXT, lease_token TEXT UNIQUE, '
                         'last_used REAL NOT NULL, size_bytes INTEGER NOT NULL DEFAULT 0, eviction_token TEXT UNIQUE)')
            conn.execute('CREATE TABLE IF NOT EXISTS used_tokens (token TEXT PRIMARY KEY)')
            conn.execute('CREATE TABLE IF NOT EXISTS pool_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS attempt_pins ('
                         'token TEXT PRIMARY KEY, generation TEXT NOT NULL, lease_token TEXT NOT NULL, '
                         'owner TEXT NOT NULL, boot TEXT NOT NULL, state TEXT NOT NULL)')
            columns = {row['name'] for row in conn.execute('PRAGMA table_info(generations)')}
            expected = {'id', 'checkout', 'compatibility', 'boot', 'state', 'lease_owner', 'lease_job',
                        'lease_token', 'last_used', 'size_bytes', 'eviction_token'}
            if not expected <= columns:
                raise UsageError('persistent tree pool schema is incomplete')
            if (not {'token'} <= {row['name'] for row in conn.execute('PRAGMA table_info(used_tokens)')}
                    or not {'key', 'value'} <= {row['name'] for row in conn.execute('PRAGMA table_info(pool_meta)')}
                    or not {'token', 'generation', 'lease_token', 'owner', 'boot', 'state'} <=
                    {row['name'] for row in conn.execute('PRAGMA table_info(attempt_pins)')}):
                raise UsageError('persistent tree pool token metadata is incomplete')
            row = conn.execute("SELECT value FROM pool_meta WHERE key='max_trees'").fetchone()
            if row is None:
                if version != 0:
                    raise UsageError('persistent tree pool limit metadata is missing')
                conn.execute("INSERT INTO pool_meta(key,value) VALUES ('max_trees',?)", (str(max_trees),))
            elif row['value'] != str(max_trees):
                raise UsageError('persistent tree limit differs from the existing host pool')
            conn.execute('PRAGMA user_version = 1')

    def _connect(self) -> sqlite3.Connection:
        # Never hold the worker heartbeat for SQLite's default long timeout.
        # A caller must retry a busy registry without treating it as a lease.
        conn = sqlite3.connect(self.db, timeout=0.5, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    @staticmethod
    def _identifiers(*values: str) -> None:
        if not all(isinstance(value, str) and value and value.strip() == value for value in values):
            raise UsageError('persistent tree identifiers must be nonempty strings')

    @staticmethod
    def _generation_id(value: str) -> None:
        if not isinstance(value, str) or len(value) != 32 or any(c not in '0123456789abcdef' for c in value):
            raise UsageError('invalid persistent generation id')

    @staticmethod
    def _boot(value: str) -> None:
        # This value must come from the local worker's boot_id(), not from a
        # remote request. Without a known session no tree may be reused.
        if value.casefold() in ('unknown', 'none', 'null'):
            raise UsageError('persistent trees require a known local boot')

    def _begin(self, conn: sqlite3.Connection, boot: str) -> None:
        conn.execute('BEGIN IMMEDIATE')
        # A changed host session invalidates even idle trees until a separate
        # recovery protocol verifies their metadata and on-disk content.
        conn.execute("UPDATE generations SET state='quarantined' WHERE boot<>? AND state<>'evicting'", (boot,))

    def environment_key(self, *, boot: str) -> bytes:
        """Create or read the pool-local secret for keyed environment identities.

        Both rows are committed together.  A partially missing or malformed
        key is never silently replaced, since that would mask metadata damage.
        """
        self._identifiers(boot)
        self._boot(boot)
        try:
            root = os.lstat(self.root)
            if not stat.S_ISDIR(root.st_mode) or root.st_uid != os.geteuid() or root.st_mode & 0o077:
                raise UsageError('persistent environment key storage is not private')
            for suffix in ('', '-journal', '-wal', '-shm'):
                path = Path(str(self.db) + suffix)
                try:
                    entry = os.lstat(path)
                except FileNotFoundError:
                    if suffix:
                        continue
                    raise
                if not stat.S_ISREG(entry.st_mode) or entry.st_uid != os.geteuid() or entry.st_nlink != 1:
                    raise UsageError('persistent environment key storage is not private')
        except OSError as exc:
            raise UsageError('persistent environment key storage cannot be verified') from exc
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            rows = {row['key']: row['value'] for row in conn.execute(
                "SELECT key,value FROM pool_meta WHERE key IN ('environment_key_version','environment_key')")}
            if not rows:
                if conn.execute('SELECT 1 FROM generations LIMIT 1').fetchone():
                    raise UsageError('persistent environment key is missing for a nonempty pool')
                key = os.urandom(32)
                conn.execute("INSERT INTO pool_meta(key,value) VALUES ('environment_key_version','1')")
                conn.execute("INSERT INTO pool_meta(key,value) VALUES ('environment_key',?)", (key.hex(),))
                return key
            encoded = rows.get('environment_key')
            if (rows.get('environment_key_version') != '1' or not isinstance(encoded, str)
                    or len(encoded) != 64 or any(c not in '0123456789abcdef' for c in encoded)):
                raise UsageError('persistent environment key metadata is incomplete')
            return bytes.fromhex(encoded)

    def reserve(self, *, checkout: str, compatibility: str, owner: str, job: str, token: str, boot: str) -> dict[str, Any] | None:
        """Lease one generation; a second job of the checkout must wait."""
        self._identifiers(checkout, compatibility, owner, job, token, boot)
        self._boot(boot)
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            same_token = conn.execute('SELECT * FROM generations WHERE lease_token=?', (token,)).fetchone()
            if same_token:
                self._generation_id(same_token['id'])
                if (same_token['checkout'], same_token['compatibility'], same_token['lease_owner'], same_token['lease_job'], same_token['boot']) != (checkout, compatibility, owner, job, boot):
                    raise UsageError('persistent tree lease token already belongs to another reservation')
                return dict(same_token) if same_token['state'] == 'leased' else None
            if conn.execute('SELECT 1 FROM used_tokens WHERE token=?', (token,)).fetchone():
                raise UsageError('persistent tree token was already used')
            if conn.execute("SELECT 1 FROM generations WHERE checkout=? AND lease_token IS NOT NULL", (checkout,)).fetchone():
                return None
            row = conn.execute("SELECT * FROM generations WHERE checkout=? AND compatibility=? AND state='ready' "
                               'AND lease_token IS NULL ORDER BY last_used DESC LIMIT 1', (checkout, compatibility)).fetchone()
            now = time.time()
            if row:
                self._generation_id(row['id'])
                conn.execute("UPDATE generations SET state='leased',lease_owner=?,lease_job=?,lease_token=?,last_used=? WHERE id=?",
                             (owner, job, token, now, row['id']))
                generation = row['id']
            else:
                if conn.execute('SELECT COUNT(*) FROM generations').fetchone()[0] >= self.max_trees:
                    return None
                generation = uuid.uuid4().hex
                conn.execute("INSERT INTO generations(id,checkout,compatibility,boot,state,lease_owner,lease_job,lease_token,last_used) "
                             "VALUES (?,?,?,?,'leased',?,?,?,?)", (generation, checkout, compatibility, boot, owner, job, token, now))
            # Invalidate both a previous size and any scan racing this lease.
            conn.execute('DELETE FROM pool_meta WHERE key IN (?,?)',
                         ('size:' + generation, 'size-scan:' + generation))
            conn.execute('INSERT INTO used_tokens(token) VALUES (?)', (token,))
            return dict(conn.execute('SELECT * FROM generations WHERE id=?', (generation,)).fetchone())

    def release(self, *, generation: str, owner: str, job: str, token: str, boot: str, valid: bool, size_bytes: int) -> bool:
        """Release a stopped lease; callers must first fence all of its processes."""
        self._identifiers(generation, owner, job, token, boot)
        self._generation_id(generation)
        self._boot(boot)
        if type(valid) is not bool or type(size_bytes) is not int or size_bytes < 0:
            raise UsageError('invalid persistent tree release')
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            tree = self.root / generation
            if valid:
                row = conn.execute("SELECT compatibility FROM generations WHERE id=? AND state='leased' "
                                   'AND lease_owner=? AND lease_job=? AND lease_token=? AND boot=?',
                                   (generation, owner, job, token, boot)).fetchone()
                rec = mirror.tree_record(tree) or {}
                if (not row or tree.is_symlink() or not tree.is_dir()
                        or os.path.lexists(self.root / f'.{generation}.dirty')
                        or rec.get('job') != job or rec.get('compatibility') != row['compatibility']
                        or not isinstance(rec.get('snapshot'), str) or not rec['snapshot']):
                    return False
            cur = conn.execute("UPDATE generations SET state=?,lease_owner=NULL,lease_job=NULL,lease_token=NULL,last_used=?,size_bytes=? "
                               "WHERE id=? AND state='leased' AND lease_owner=? AND lease_job=? AND lease_token=? AND boot=? "
                               "AND NOT EXISTS (SELECT 1 FROM attempt_pins WHERE generation=generations.id AND state='running')",
                               ('ready' if valid else 'quarantined', time.time(), size_bytes,
                                generation, owner, job, token, boot))
            return cur.rowcount == 1

    def is_leased(self, *, generation: str, checkout: str, compatibility: str,
                  owner: str, job: str, token: str, boot: str) -> bool:
        """Check the exact current lease before publishing a worker attempt."""
        self._identifiers(generation, checkout, compatibility, owner, job, token, boot)
        self._generation_id(generation)
        self._boot(boot)
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            row = conn.execute("SELECT 1 FROM generations WHERE id=? AND checkout=? AND compatibility=? "
                               "AND lease_owner=? AND lease_job=? AND lease_token=? AND boot=? AND state='leased'",
                               (generation, checkout, compatibility, owner, job, token, boot)).fetchone()
            # A sibling shard may currently be refreshing this same lease.
            # The runner waits on the refresh lock and then checks the dirty
            # marker; rejecting here would spuriously fail concurrent starts.
            return bool(row)

    def bind_environment(self, *, generation: str, owner: str, job: str, token: str,
                         boot: str, identity: str) -> bool:
        """Bind an authenticated environment digest to an exact live lease.

        The caller must collect and authenticate the actual gated environment;
        this bookkeeping alone does not establish either fact. A generation
        that already has on-disk content but no digest fails closed.
        """
        self._identifiers(generation, owner, job, token, boot)
        self._generation_id(generation)
        self._boot(boot)
        if not isinstance(identity, str) or not re.fullmatch(r'environment:[0-9a-f]{64}', identity):
            raise UsageError('invalid persistent environment identity')
        key = 'environment:' + generation
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            lease = conn.execute("SELECT 1 FROM generations WHERE id=? AND state='leased' "
                                 'AND lease_owner=? AND lease_job=? AND lease_token=? AND boot=?',
                                 (generation, owner, job, token, boot)).fetchone()
            if not lease:
                return False
            row = conn.execute('SELECT value FROM pool_meta WHERE key=?', (key,)).fetchone()
            if row is not None:
                return row['value'] == identity
            if os.path.lexists(self.root / generation):
                return False
            conn.execute('INSERT INTO pool_meta(key,value) VALUES (?,?)', (key, identity))
            return True

    def pin_attempt(self, *, generation: str, checkout: str, compatibility: str, owner: str,
                    job: str, token: str, attempt_token: str, boot: str) -> bool:
        """Atomically pin an active lease before starting or recovering an attempt."""
        self._identifiers(generation, checkout, compatibility, owner, job, token, attempt_token, boot)
        self._generation_id(generation)
        self._boot(boot)
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            lease = conn.execute("SELECT 1 FROM generations WHERE id=? AND checkout=? AND compatibility=? "
                                 "AND lease_owner=? AND lease_job=? AND lease_token=? AND boot=? AND state='leased'",
                                 (generation, checkout, compatibility, owner, job, token, boot)).fetchone()
            if not lease:
                return False
            existing = conn.execute('SELECT * FROM attempt_pins WHERE token=?', (attempt_token,)).fetchone()
            if existing:
                return (existing['generation'], existing['lease_token'], existing['owner'], existing['boot'], existing['state']) == (generation, token, owner, boot, 'running')
            if conn.execute('SELECT 1 FROM used_tokens WHERE token=?', (attempt_token,)).fetchone():
                raise UsageError('persistent tree token was already used')
            conn.execute("INSERT INTO attempt_pins(token,generation,lease_token,owner,boot,state) VALUES (?,?,?,?,?,'running')",
                         (attempt_token, generation, token, owner, boot))
            conn.execute('INSERT INTO used_tokens(token) VALUES (?)', (attempt_token,))
            return True

    def unpin_attempt(self, *, generation: str, owner: str, token: str, attempt_token: str, boot: str) -> bool:
        """Unpin only after the caller has verified the attempt's process is stopped."""
        self._identifiers(generation, owner, token, attempt_token, boot)
        self._generation_id(generation)
        self._boot(boot)
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            cur = conn.execute("UPDATE attempt_pins SET state='stopped' WHERE generation=? AND owner=? AND lease_token=? "
                               "AND token=? AND boot=? AND state IN ('running','stopped') AND EXISTS (SELECT 1 FROM generations WHERE id=? "
                               "AND state='leased' AND lease_owner=? AND lease_token=? AND boot=?)",
                               (generation, owner, token, attempt_token, boot, generation, owner, token, boot))
            return cur.rowcount == 1

    def fence_old_boot(self, *, generation: str, owner: str, token: str, boot: str) -> bool:
        """Fence an old-boot lease after the local worker observes its own new boot.

        This is not sufficient for same-boot worker restarts: those need a
        separate check that the previous processes have stopped. The dirty
        generation remains quarantined and cannot be reused.
        """
        self._identifiers(generation, owner, token, boot)
        self._generation_id(generation)
        self._boot(boot)
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            cur = conn.execute("UPDATE generations SET lease_owner=NULL,lease_job=NULL,lease_token=NULL "
                               "WHERE id=? AND state='quarantined' AND lease_owner=? AND lease_token=? AND boot<>?",
                               (generation, owner, token, boot))
            if cur.rowcount == 1:
                conn.execute("UPDATE attempt_pins SET state='stopped' WHERE generation=? AND owner=? AND lease_token=? AND boot<>?",
                             (generation, owner, token, boot))
            return cur.rowcount == 1

    def begin_eviction(self, *, token: str, boot: str, waiting_checkout: str | None = None) -> dict[str, Any] | None:
        """Reserve the least recently used idle generation for deletion.

        With a waiting checkout, evict only when the pool is full and that
        checkout is not already leased. Both conditions are checked atomically.
        """
        self._identifiers(token, boot)
        self._boot(boot)
        if waiting_checkout is not None:
            self._identifiers(waiting_checkout)
        with closing(self._connect()) as conn, conn:
            self._begin(conn, boot)
            prior = conn.execute('SELECT * FROM generations WHERE eviction_token=?', (token,)).fetchone()
            if prior:
                self._generation_id(prior['id'])
                return dict(prior) if prior['state'] == 'evicting' else None
            if conn.execute('SELECT 1 FROM used_tokens WHERE token=?', (token,)).fetchone():
                raise UsageError('persistent tree token was already used')
            if waiting_checkout is not None:
                if (conn.execute('SELECT COUNT(*) FROM generations').fetchone()[0] < self.max_trees
                        or conn.execute("SELECT 1 FROM generations WHERE checkout=? AND state='leased' LIMIT 1",
                                        (waiting_checkout,)).fetchone()):
                    return None
            row = conn.execute("SELECT * FROM generations WHERE state IN ('ready','quarantined') "
                               'AND lease_token IS NULL AND NOT EXISTS '
                               "(SELECT 1 FROM attempt_pins WHERE generation=generations.id AND state='running') "
                               'ORDER BY last_used,id LIMIT 1').fetchone()
            if not row:
                return None
            self._generation_id(row['id'])
            conn.execute("UPDATE generations SET state='evicting',eviction_token=? WHERE id=?", (token, row['id']))
            conn.execute('INSERT INTO used_tokens(token) VALUES (?)', (token,))
            return dict(conn.execute('SELECT * FROM generations WHERE id=?', (row['id'],)).fetchone())

    def finish_eviction(self, *, generation: str, token: str) -> bool:
        """Forget an evicted generation only once its on-disk directory is gone."""
        self._identifiers(generation, token)
        self._generation_id(generation)
        with closing(self._connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            row = conn.execute("SELECT * FROM generations WHERE id=? AND state='evicting' AND eviction_token=?",
                               (generation, token)).fetchone()
            sidecars = (self.root / generation, self.root / f'{generation}.json',
                        self.root / f'{generation}.lock', self.root / f'.{generation}.dirty',
                        self.root / f'.{generation}.source')
            prefixes = (f'.{generation}.source-', f'.tmp-.{generation}.source-',
                        f'.{generation}.json.', f'..{generation}.dirty.')
            staging = any(p.name.startswith(prefixes) for p in self.root.iterdir())
            if not row or staging or any(os.path.lexists(path) for path in sidecars):
                return False
            conn.execute("DELETE FROM attempt_pins WHERE generation=? AND state='stopped'", (generation,))
            conn.execute('DELETE FROM pool_meta WHERE key=?', ('environment:' + generation,))
            conn.execute('DELETE FROM pool_meta WHERE key=?', ('size:' + generation,))
            conn.execute('DELETE FROM pool_meta WHERE key=?', ('size-scan:' + generation,))
            return conn.execute('DELETE FROM generations WHERE id=?', (generation,)).rowcount == 1

    def evict_for_capacity(self, *, checkout: str | None, boot: str) -> bool:
        """Resume an eviction, or evict for a waiting checkout, off the heartbeat."""
        self._identifiers(boot)
        if checkout is not None:
            self._identifiers(checkout)
        lock_flags = os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | getattr(os, 'O_NOFOLLOW', 0)
        lock_fd = os.open(self.root / '.eviction.lock', lock_flags, 0o600)
        try:
            lock_stat = os.fstat(lock_fd)
            if not stat.S_ISREG(lock_stat.st_mode) or lock_stat.st_uid != os.geteuid():
                raise UsageError('persistent eviction lock is unsafe')
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            pending = [row for row in self.list() if row['state'] == 'evicting']
            row = pending[0] if pending else (self.begin_eviction(
                token='evict-' + uuid.uuid4().hex, boot=boot, waiting_checkout=checkout)
                if checkout is not None else None)
            if not row:
                return False
            generation, token = row['id'], row['eviction_token']
            self._generation_id(generation)
            self._identifiers(token)
            generation_lock = self.root / (generation + '.lock')
            gen_fd = os.open(generation_lock, lock_flags, 0o600)
            try:
                info = os.fstat(gen_fd)
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
                    raise UsageError('persistent generation lock is unsafe')
                try:
                    fcntl.flock(gen_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return False
                names = {generation, generation + '.json', '.' + generation + '.dirty', '.' + generation + '.source'}
                prefixes = ('.' + generation + '.source-', '.tmp-.' + generation + '.source-',
                            '.' + generation + '.json.', '..' + generation + '.dirty.')
                names.update(p.name for p in self.root.iterdir() if p.name.startswith(prefixes))
                for name in names:
                    path = self.root / name
                    try:
                        info = os.lstat(path)
                    except FileNotFoundError:
                        continue
                    if stat.S_ISDIR(info.st_mode):
                        mirror.remove_tree(path)
                    else:
                        path.unlink()
                generation_lock.unlink(missing_ok=True)
                return self.finish_eviction(generation=generation, token=token)
            finally:
                os.close(gen_fd)
        finally:
            os.close(lock_fd)

    def measure_ready_size(self, *, generation: str) -> bool:
        """Record regular-file logical bytes only if the same generation stays idle.

        Run off the heartbeat. Hard-linked files count once per directory entry;
        this is not physical disk usage. Failure leaves the size unknown.
        """
        self._generation_id(generation)
        scan_token = uuid.uuid4().hex
        scan_key = 'size-scan:' + generation
        with closing(self._connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            row = conn.execute("SELECT last_used FROM generations WHERE id=? AND state='ready' AND lease_token IS NULL",
                               (generation,)).fetchone()
            if row is None:
                return False
            version = row['last_used']
            conn.execute('INSERT OR REPLACE INTO pool_meta(key,value) VALUES (?,?)', (scan_key, scan_token))
        tree = self.root / generation
        if tree.is_symlink() or not tree.is_dir():
            return False
        total = 0
        count = 0
        def failed(exc: OSError) -> None:
            raise exc
        try:
            for directory, dirs, files in os.walk(tree, followlinks=False, onerror=failed):
                count += len(dirs) + len(files)
                if count > 1_000_000:
                    return False
                for name in files:
                    entry = os.stat(Path(directory) / name, follow_symlinks=False)
                    if stat.S_ISREG(entry.st_mode):
                        total += entry.st_size
        except OSError:
            return False
        with closing(self._connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            cur = conn.execute("UPDATE generations SET size_bytes=? WHERE id=? AND state='ready' "
                               'AND lease_token IS NULL AND last_used=? '
                               'AND EXISTS (SELECT 1 FROM pool_meta WHERE key=? AND value=?)',
                               (total, generation, version, scan_key, scan_token))
            if cur.rowcount != 1:
                return False
            conn.execute('INSERT OR REPLACE INTO pool_meta(key,value) VALUES (?,?)',
                         ('size:' + generation, repr(version)))
            conn.execute('DELETE FROM pool_meta WHERE key=? AND value=?', (scan_key, scan_token))
            return True

    def size_summary(self) -> dict[str, int]:
        """Aggregate logical sizes of idle, successfully measured generations."""
        with closing(self._connect()) as conn:
            rows = conn.execute("SELECT g.state,g.size_bytes,g.last_used,m.value AS measured "
                                "FROM generations g LEFT JOIN pool_meta m ON m.key='size:' || g.id").fetchall()
        ready = [row for row in rows if row['state'] == 'ready']
        known = [row for row in ready if row['measured'] == repr(row['last_used'])]
        return {'generations': len(rows), 'ready': len(ready), 'ready_size_known': len(known),
                'ready_size_unknown': len(ready) - len(known),
                'ready_logical_bytes': sum(int(row['size_bytes']) for row in known)}

    def next_unmeasured_ready(self) -> str | None:
        with closing(self._connect()) as conn:
            rows = conn.execute("SELECT g.id,g.last_used,m.value AS measured FROM generations g "
                                "LEFT JOIN pool_meta m ON m.key='size:' || g.id "
                                "WHERE g.state='ready' AND g.lease_token IS NULL ORDER BY g.last_used,g.id").fetchall()
        return next((row['id'] for row in rows if row['measured'] != repr(row['last_used'])), None)

    def list(self) -> list[dict[str, Any]]:
        with closing(self._connect()) as conn, conn:
            return [dict(row) for row in conn.execute('SELECT * FROM generations ORDER BY last_used,id')]

    def list_pins(self, *, owner: str) -> list[dict[str, Any]]:
        """Expose durable pins for a worker's recovery reconciliation."""
        self._identifiers(owner)
        with closing(self._connect()) as conn, conn:
            return [dict(row) for row in conn.execute("SELECT * FROM attempt_pins WHERE owner=? AND state='running' ORDER BY token", (owner,))]
