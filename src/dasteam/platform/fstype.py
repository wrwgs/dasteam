"""The type of the filesystem a path lies on, from `statfs(2)`, and whether it is a network one.

`statfs` answers for the mount as the calling process sees it, so it is right inside a
container too (its own mount namespace), where `/proc/mounts` of the host would not be.
Linux reports a magic number (`f_type`), macOS a name (`f_fstypename`). Any failure (no libc,
an unknown platform, a path that does not exist) yields None, which callers treat as local.
"""

from __future__ import annotations

import ctypes
import os
import sys

# Linux `f_type` magic numbers of the network filesystems (and their names on macOS)
_LINUX_MAGIC = {
    0x6969: "nfs",
    0x517B: "smb",
    0xFF534D42: "cifs",
    0xFE534D42: "smb2",
    0x5346414F: "afs",
    0x00C36400: "ceph",
}
NETWORK_FSTYPES = frozenset({"nfs", "nfs4", "smb", "smbfs", "cifs", "smb2", "smb3", "afs", "ceph"})

_MAC_FSTYPENAME_OFFSET = 72  # struct statfs (64-bit inodes): f_fstypename[16] follows 72 bytes of counts
_MAC_FSTYPENAME_LEN = 16
_STATFS_BUF = 4096  # larger than struct statfs on every supported system

_libc: ctypes.CDLL | None = None


def _statfs_fn() -> ctypes._CFuncPtr:  # type: ignore[name-defined]
    global _libc
    if _libc is None:
        _libc = ctypes.CDLL(None, use_errno=True)
    fn = None
    if sys.platform == "darwin":  # x86_64 exports the 64-bit-inode layout under this name
        fn = getattr(_libc, "statfs$INODE64", None)
    if fn is None:
        fn = _libc.statfs
    fn.argtypes = [ctypes.c_char_p, ctypes.c_void_p]
    fn.restype = ctypes.c_int
    return fn


def fs_type(path: str | os.PathLike[str]) -> str | None:
    """The filesystem type of `path` (e.g. "nfs"; "apfs" on macOS; "0xef53" for an unnamed
    Linux magic), or None when it cannot be determined."""
    if sys.platform not in ("linux", "darwin"):
        return None
    try:
        buf = ctypes.create_string_buffer(_STATFS_BUF)
        if _statfs_fn()(os.fsencode(path), buf) != 0:
            return None
        if sys.platform == "linux":
            magic = ctypes.c_long.from_buffer(buf).value & 0xFFFFFFFF  # f_type comes first
            return _LINUX_MAGIC.get(magic, f"{magic:#x}")
        raw = buf.raw[_MAC_FSTYPENAME_OFFSET : _MAC_FSTYPENAME_OFFSET + _MAC_FSTYPENAME_LEN]
        return raw.split(b"\0", 1)[0].decode("ascii", "replace") or None
    except Exception:
        return None


def is_network_fs(path: str | os.PathLike[str]) -> bool:
    """Whether `path` lies on a network filesystem (NFS, SMB/CIFS, AFS, Ceph)."""
    t = fs_type(path)
    return t is not None and t.lower() in NETWORK_FSTYPES
