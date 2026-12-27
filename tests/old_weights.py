# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Weights files as earlier format versions wrote them, for the tests that read those."""

from __future__ import annotations

import hashlib
import struct
from pathlib import Path

from dasteam.queue.model_weights import _HEADER, HEADER_SIZE, OUTPUTS, ModelWeights


def rewrite_as(path: Path, version: int) -> list[float]:
    """Rewrite the weights file at `path` as version 6, 7 or 8 wrote it: without the trained range
    (the 8 limits after the parameters), for 6 and 7 without the differences, the last blocks
    (`Dims.sections`), and for 6 without machine names. The parameters it then holds."""
    w = ModelWeights(path)
    try:
        dims, count = w.dims, w.dims.param_count_of(version)
        params = w.params()[:count]
    finally:
        w.close()
    raw = path.read_bytes()
    fields = list(_HEADER.unpack_from(raw, 0))
    names = b"" if version < 7 else raw[HEADER_SIZE + fields[16]:]
    payload = struct.pack(f"<{count}f", *params)
    assert len(payload) == fields[16] - 4 * (dims.param_count - count) - 4 * OUTPUTS
    fields[1], fields[16], fields[17], fields[18] = (version, len(payload), hashlib.sha256(payload + names).digest(),
                                                     len(names))
    path.write_bytes(_HEADER.pack(*fields).ljust(HEADER_SIZE, b"\0") + payload + names)
    return params
