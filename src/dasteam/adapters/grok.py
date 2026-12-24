# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Read the selected model from Grok Build's local agent-host session metadata."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path

from .base import MODEL_NAME_RE


def session_model(session_id: str) -> str | None:
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}", session_id):
        return None
    home = Path(os.environ.get("GROK_HOME") or Path.home() / ".grok").expanduser()
    path = home / "agent-host" / "sessions" / session_id / "session.sqlite"
    try:
        with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=0.025)) as db:
            row = db.execute("SELECT value FROM ItemTable WHERE key = 'agentHost:turnModel'").fetchone()
        record = json.loads(row[0]) if row else None
    except (OSError, sqlite3.Error, TypeError, ValueError):
        return None
    model = record.get("modelId") if isinstance(record, dict) else None
    return model if isinstance(model, str) and MODEL_NAME_RE.fullmatch(model) else None
