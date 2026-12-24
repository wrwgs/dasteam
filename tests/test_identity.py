# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Who acts, for `msg` and `queue` (`dasteam.identity`): one order, as a table.

The order: the command's flag (`msg --as`, `queue --who`) > `QUEUE_WHO` (queue only) > the CLI
session's agent > `DASTEAM_AS`. A root session with active sub-agents is ambiguous (root and
sub-agent shells share the session id): `queue` refuses it, `msg` takes the root, since its
sub-agents pass `--as` on every call. A session that is not active names no one.
"""

from __future__ import annotations

import argparse
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.config import load_config
from dasteam.msg.cli import _resolve_identity
from dasteam.queue.cli import _known_who
from dasteam.store.db import LocalStore
from dasteam.util import UsageError

REFUSED = "refused"

# (row, CLI session id, flag, environment, sub-agent of the root active, msg's agent, queue's agent)
TABLE = [
    ("a root session", "root-s", None, {}, False, "Root", "Root"),
    ("a root with active sub-agents", "root-s", None, {}, True, "Root", REFUSED),
    ("a sub-agent with its flag", "root-s", "Root.scout", {}, True, "Root.scout", "Root.scout"),
    ("a sub-agent with QUEUE_WHO (queue only)", "root-s", None, {"QUEUE_WHO": "Root.scout"}, True, "Root", "Root.scout"),
    ("DASTEAM_AS with no session", None, None, {"DASTEAM_AS": "Ada"}, False, "Ada", "Ada"),
    # The behaviour change of the one order for msg: the active session wins over DASTEAM_AS.
    ("DASTEAM_AS naming someone else inside an active session", "root-s", None, {"DASTEAM_AS": "Ada"}, False,
     "Root", "Root"),
    ("a retired session", "gone-s", None, {}, False, None, None),
    ("a retired session and DASTEAM_AS", "gone-s", None, {"DASTEAM_AS": "Ada"}, False, "Ada", "Ada"),
]


class TestIdentityOrder(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = load_config(home=Path(tmp.name) / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("t")
        for sid, agent in (("root-s", "Root"), ("ada-s", "Ada"), ("gone-s", "Gone")):
            self.store.join_session(session_id=sid, agent=agent, topics=["t"])
        self.store.leave_session(session_id="gone-s")
        env = {k: v for k, v in os.environ.items() if k not in ("QUEUE_WHO", "DASTEAM_AS", "DASTEAM_TOPIC")}
        self.enterContext(mock.patch.dict(os.environ, env, clear=True))

    def resolve(self, session: str | None, flag: str | None, env: dict[str, str]) -> tuple[str | None, str | None]:
        ctx = SimpleNamespace(session_id=session, thread_id=None, cli=None)
        with mock.patch.dict(os.environ, env), \
                mock.patch("dasteam.identity.detect_cli_session", return_value=ctx), \
                mock.patch("dasteam.msg.cli.detect_cli_session", return_value=ctx):
            args = argparse.Namespace(agent=flag, session=None, topic=None)
            msg_agent = _resolve_identity(self.store, self.cfg, args, require_agent=False, require_topic=False)[0]
            try:
                queue_agent = _known_who(self.store, flag)
            except UsageError as e:
                self.assertIn("identity ambiguous", str(e))
                queue_agent = REFUSED
        return msg_agent, queue_agent

    def test_the_table(self) -> None:
        for row, session, flag, env, scout, msg_agent, queue_agent in TABLE:
            with self.subTest(row=row):
                if scout:
                    self.store.join_session(session_id="scout-s", agent="Root.scout", topics=["t"])
                try:
                    self.assertEqual(self.resolve(session, flag, env), (msg_agent, queue_agent))
                finally:
                    if scout:
                        self.store.leave_session(session_id="scout-s")


if __name__ == "__main__":
    unittest.main()
