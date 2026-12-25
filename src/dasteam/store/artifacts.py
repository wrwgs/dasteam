# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Artifact storage: topic-scoped immutable files with SHA-256 and portable relative paths."""

from __future__ import annotations

import errno
import os
import re
import shutil
import stat
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..util import NotFound, UsageError, atomic_write_bytes, sha256_bytes, sha256_file, validate_topic

SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
SAFE_KIND_RE = re.compile(r"^[a-z0-9_-]{1,32}$")


def _safe_filename(name: str) -> str:
    clean = SAFE_NAME_RE.sub("_", name.strip()).strip("._")
    return clean[:120] or "artifact"


def validate_artifact_relpath(rel: str) -> tuple[str, ...]:
    """Validate a portable relative artifact path and return its segments.

    Refuses absolute paths, backslashes, NUL bytes, empty segments, `.`, `..`,
    and dot-prefixed segments (such as `.incoming` or temp files).
    """
    if not isinstance(rel, str) or not rel or "\0" in rel or "\\" in rel or rel.startswith("/"):
        raise UsageError(f"invalid artifact path: {rel!r}")
    if Path(rel).is_absolute():
        raise UsageError(f"invalid artifact path: {rel!r}")
    parts = tuple(rel.split("/"))
    if any(not p or p in (".", "..") or p.startswith(".") for p in parts):
        raise UsageError(f"invalid artifact path: {rel!r}")
    return parts


def is_locally_readable(config: DasteamConfig, rel_path: str) -> Path | None:
    """Return the local path under `config.resolved_artifacts_dir` when `rel_path` is a
    readable regular file there with no symlink traversal; otherwise None."""
    try:
        parts = validate_artifact_relpath(rel_path)
        root_real = config.resolved_artifacts_dir.resolve(strict=True)
    except (UsageError, OSError, RuntimeError):
        return None
    cur = root_real
    for part in parts:
        cur = cur / part
        try:
            if cur.is_symlink():
                return None
        except OSError:
            return None
    try:
        st = os.lstat(cur)
        if not stat.S_ISREG(st.st_mode) or not os.access(cur, os.R_OK):
            return None
        if not cur.resolve(strict=True).is_relative_to(root_real):
            return None
    except (OSError, RuntimeError):
        return None
    return config.resolved_artifacts_dir.joinpath(*parts)


def _clean_kind(kind: str | None, filename: str) -> str:
    if not kind:
        return _infer_kind(filename)
    k = str(kind).strip().lower()
    if not SAFE_KIND_RE.match(k):
        raise UsageError(f"invalid artifact kind: {kind!r}")
    return k


class ArtifactStore:
    def __init__(self, config: DasteamConfig) -> None:
        self.config = config
        self.root = config.resolved_artifacts_dir

    def _date_dir(self, topic: str) -> Path:
        topic_slug, _ = validate_topic(topic)
        day = datetime.fromtimestamp(time.time(), tz=timezone.utc).strftime("%Y-%m-%d")
        return self.root / topic_slug / day

    def _check_size(self, name: str, size: int, max_bytes: int | None) -> None:
        if max_bytes is not None and size > max_bytes:
            raise UsageError(f"artifact {name!r} is {size} bytes, over the limit of {max_bytes} bytes")

    def store_bytes(
        self,
        topic: str,
        name: str,
        data: bytes,
        *,
        prefix: str = "",
        kind: str = "file",
        max_bytes: int | None = None,
    ) -> dict[str, Any]:
        if not isinstance(name, str) or not name.strip() or "\0" in name:
            raise UsageError(f"invalid artifact name: {name!r}")
        if "\0" in prefix:
            raise UsageError(f"invalid artifact prefix: {prefix!r}")
        self._check_size(name, len(data), max_bytes)
        inferred_kind = _clean_kind(kind, name)
        digest = sha256_bytes(data)
        safe = _safe_filename(name)
        safe_prefix = _safe_filename(prefix) if prefix else ""
        tag = f"{safe_prefix}-" if safe_prefix else ""
        fname = f"{tag}{digest[:10]}-{safe}"
        dst = self._date_dir(topic) / fname
        if not dst.exists():
            atomic_write_bytes(dst, data)
        rel = dst.relative_to(self.root).as_posix()
        return {
            "path": rel,
            "abs_path": str(dst),
            "sha256": digest,
            "size_bytes": len(data),
            "kind": inferred_kind,
        }

    def store_file(
        self,
        topic: str,
        src_path: str | Path,
        *,
        name: str | None = None,
        prefix: str = "",
        kind: str | None = None,
        copy: bool = True,
        move: bool = False,
        max_bytes: int | None = None,
    ) -> dict[str, Any]:
        src = Path(src_path).expanduser().resolve()
        if not src.is_file():
            raise FileNotFoundError(f"artifact file not found: {src}")
        eff_name = src.name if name is None else name
        if not isinstance(eff_name, str) or not eff_name.strip() or "\0" in eff_name:
            raise UsageError(f"invalid artifact name: {eff_name!r}")
        if "\0" in prefix:
            raise UsageError(f"invalid artifact prefix: {prefix!r}")
        size = src.stat().st_size
        self._check_size(eff_name, size, max_bytes)
        digest, size = sha256_file(src)
        self._check_size(eff_name, size, max_bytes)
        inferred_kind = _clean_kind(kind, eff_name)
        if not copy:
            # Keep the external path (it names a file on this machine)
            return {
                "path": str(src),
                "abs_path": str(src),
                "sha256": digest,
                "size_bytes": size,
                "kind": inferred_kind,
            }
        safe = _safe_filename(eff_name)
        safe_prefix = _safe_filename(prefix) if prefix else ""
        tag = f"{safe_prefix}-" if safe_prefix else ""
        fname = f"{tag}{digest[:10]}-{safe}"
        dst = self._date_dir(topic) / fname
        dst.parent.mkdir(parents=True, exist_ok=True)
        if not dst.exists():
            if move:
                try:
                    os.replace(src, dst)
                except OSError as e:
                    if e.errno != errno.EXDEV:
                        raise
                    tmp = dst.with_name(f".{dst.name}.tmp.{os.getpid()}")
                    shutil.copy2(src, tmp)
                    tmp.replace(dst)
                    src.unlink(missing_ok=True)
            else:
                tmp = dst.with_name(f".{dst.name}.tmp.{os.getpid()}")
                shutil.copy2(src, tmp)
                tmp.replace(dst)
        elif move:
            src.unlink(missing_ok=True)
        rel = dst.relative_to(self.root).as_posix()
        return {
            "path": rel,
            "abs_path": str(dst),
            "sha256": digest,
            "size_bytes": size,
            "kind": inferred_kind,
        }

    def safe_open_read(self, rel: str) -> tuple[Any, os.stat_result, Path]:
        """Safely open a regular artifact file under `self.root` without following symlinks."""
        parts = validate_artifact_relpath(rel)
        try:
            root_real = self.root.resolve(strict=True)
        except OSError as e:
            raise NotFound(f"artifact not found: {rel}") from e
        dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        step_dir_flags = dir_flags | getattr(os, "O_NOFOLLOW", 0)
        file_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        dir_fd: int | None = None
        fd: int | None = None
        cur = root_real
        try:
            dir_fd = os.open(root_real, dir_flags)
            for part in parts[:-1]:
                cur = cur / part
                if cur.is_symlink():
                    raise UsageError(f"artifact path must not traverse symbolic links: {rel!r}")
                next_fd = os.open(part, step_dir_flags, dir_fd=dir_fd)
                os.close(dir_fd)
                dir_fd = next_fd
            cur = cur / parts[-1]
            if cur.is_symlink():
                raise UsageError(f"artifact path must not traverse symbolic links: {rel!r}")
            fd = os.open(parts[-1], file_flags, dir_fd=dir_fd)
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise UsageError(f"not a regular artifact file: {rel!r}")
            fh = os.fdopen(fd, "rb")
            fd = None
            return fh, st, cur
        except OSError as e:
            if e.errno == errno.ELOOP:
                raise UsageError(f"artifact path must not traverse symbolic links: {rel!r}") from e
            if e.errno in (errno.ENOENT, errno.ENOTDIR):
                raise NotFound(f"artifact not found: {rel}") from e
            raise
        finally:
            if fd is not None:
                os.close(fd)
            if dir_fd is not None:
                os.close(dir_fd)

    def resolve(self, rel_or_abs: str) -> Path:
        return self.config.resolve_artifact_path(rel_or_abs)


def _infer_kind(filename: str) -> str:
    low = filename.lower()
    if low.endswith((".patch", ".diff")):
        return "patch"
    if low.endswith(".log"):
        return "log"
    if low.endswith((".md", ".txt")):
        return "report"
    if low.endswith((".json", ".tsv", ".csv", ".toml")):
        return "data"
    return "file"
