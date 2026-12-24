# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Artifact storage: topic-scoped immutable files with SHA-256 and portable relative paths."""

from __future__ import annotations

import os
import re
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..util import atomic_write_bytes, sha256_bytes, sha256_file

SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_filename(name: str) -> str:
    clean = SAFE_NAME_RE.sub("_", name.strip()).strip("._")
    return clean[:120] or "artifact"


class ArtifactStore:
    def __init__(self, config: DasteamConfig) -> None:
        self.config = config
        self.root = config.resolved_artifacts_dir

    def _date_dir(self, topic: str) -> Path:
        day = datetime.fromtimestamp(time.time(), tz=timezone.utc).strftime("%Y-%m-%d")
        return self.root / topic / day

    def store_bytes(
        self,
        topic: str,
        name: str,
        data: bytes,
        *,
        prefix: str = "",
        kind: str = "file",
    ) -> dict[str, Any]:
        digest = sha256_bytes(data)
        safe = _safe_filename(name)
        tag = f"{prefix}-" if prefix else ""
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
            "kind": kind,
        }

    def store_file(
        self,
        topic: str,
        src_path: str | Path,
        *,
        prefix: str = "",
        kind: str | None = None,
        copy: bool = True,
    ) -> dict[str, Any]:
        src = Path(src_path).expanduser().resolve()
        if not src.is_file():
            raise FileNotFoundError(f"artifact file not found: {src}")
        digest, size = sha256_file(src)
        inferred_kind = kind or _infer_kind(src.name)
        if not copy:
            # Keep the external path (it names a file on this machine)
            return {
                "path": str(src),
                "abs_path": str(src),
                "sha256": digest,
                "size_bytes": size,
                "kind": inferred_kind,
            }
        safe = _safe_filename(src.name)
        tag = f"{prefix}-" if prefix else ""
        fname = f"{tag}{digest[:10]}-{safe}"
        dst = self._date_dir(topic) / fname
        dst.parent.mkdir(parents=True, exist_ok=True)
        if not dst.exists():
            tmp = dst.with_name(f".{dst.name}.tmp.{os.getpid()}")
            shutil.copy2(src, tmp)
            tmp.replace(dst)
        rel = dst.relative_to(self.root).as_posix()
        return {
            "path": rel,
            "abs_path": str(dst),
            "sha256": digest,
            "size_bytes": size,
            "kind": inferred_kind,
        }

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
