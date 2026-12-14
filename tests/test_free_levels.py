"""Free slots by level: `--free L7=1,L6=2` (a plain number refused, `0` valid), stored per level,
a plain count stored before dropped with one notice, and sub-agents taking and returning slots
at their level under the declared limit and the WIP limit."""

from __future__ import annotations

import io
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.platform.metrics import HostSampler
from dasteam.tui.snapshot import collect
from dasteam.tui.top import render_frame
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE

os.environ["DASTEAM_CGROUP"] = "off"

FORM = "--free L6=1 (several: --free L7=1,L6=2; none free: --free 0)"


class TestFreeLevels(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], role="manager", status="managing")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], role="developer", status="coding")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def msg(self, *argv: str, session: str = "h-sid") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": session}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def free(self, agent: str = "Hector") -> dict[int, int]:
        return next(r for r in self.store.who(topic="team-t", include_all=True) if r["agent"] == agent)["free_levels"]

    def join(self, name: str, model: str | None = "claude-opus-5-5", **kw: object) -> None:
        self.store.join_session(session_id=f"s-{name}", agent=name, topics=[], status="working", model=model, **kw)

    def test_a_plain_number_is_refused_with_the_form_and_zero_stays_valid(self) -> None:
        for argv in (("status", "--free", "2", "idle"), ("check", "--status", "idle", "--free", "2"),
                     ("wait", "--status", "idle", "--free", "2", "--timeout", "0.1")):
            rc, _, err = self.msg(*argv)
            self.assertEqual((rc, err.strip()), (EX_USAGE, f"msg: --free takes levels, not a plain number: {FORM}"), argv)
        # Refused before anything starts: no status set, no listener.
        self.assertEqual(self.store.get_session(session_id="h-sid")["status"], "coding")
        self.assertEqual(self.store.active_listeners(session_id="h-sid"), [])
        rc, _, err = self.msg("status", "--free", "L9=1", "idle")
        self.assertEqual((rc, err.strip()), (EX_USAGE, "msg: 'L9' is no level: the levels are L8, L7, L6, L5, L4"))
        rc, _, err = self.msg("status", "--free", "six", "idle")
        self.assertEqual((rc, err.strip()), (EX_USAGE, f"msg: --free 'six': expected levels, {FORM}"))
        rc, out, err = self.msg("status", "--free", "0", "busy")
        self.assertEqual((rc, out.strip()), (0, "status Hector: [free 0] busy"), err)
        self.assertEqual(self.free(), {})

    def test_free_slots_are_stored_per_level(self) -> None:
        rc, out, err = self.msg("status", "--free", "l6=2,L7=1", "two sub-agent slots")
        self.assertEqual((rc, out.strip()), (0, "status Hector: [free L7=1,L6=2] two sub-agent slots"), err)
        self.assertEqual(self.free(), {7: 1, 6: 2})
        self.assertEqual(next(r for r in self.store.who(topic="team-t") if r["agent"] == "Hector")["free"], 3)
        self.store.declare_free(agent="Hector", free={"L5": 1, "6": 0}, session_id="h-sid")  # as JSON carries it
        self.assertEqual(self.free(), {5: 1})
        self.assertEqual(self.store.status_history(agent="Hector")[-1]["free"], "L7=1,L6=2")

    def test_a_plain_count_stored_before_levels_is_dropped_with_one_notice(self) -> None:
        self.store.declare_free(agent="Hector", free={6: 2}, session_id="h-sid")
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        for col in ("free_levels", "slot_limits", "slot_level"):
            conn.execute(f"ALTER TABLE sessions DROP COLUMN {col}")
        conn.execute("ALTER TABLE status_history DROP COLUMN free_levels")
        conn.execute("UPDATE sessions SET free_slots = 2, slot_limit = 2 WHERE agent = 'hector'")
        conn.execute("PRAGMA user_version = 24")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)  # migrates
        row = self.store.get_session(session_id="h-sid")
        self.assertEqual((row["free_slots"], row["free_levels"], row["slot_limit"]), (0, None, None))
        self.assertEqual(self.free(), {})
        notes = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "notice"]
        self.assertEqual([(m["sender_disp"], m["to"], m["priority"], m["subject"]) for m in notes],
                         [("dasteam.store", ["Hector"], "fyi", "Your free slots are now declared by level")])
        self.assertIn("(2) had no level and was dropped", notes[0]["body"])
        self.store.close()
        self.store = LocalStore(self.cfg)  # once only
        self.assertEqual(len([m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "notice"]), 1)

    def test_subagents_take_and_return_slots_at_their_level_under_the_caps(self) -> None:
        self.msg("status", "--free", "L7=1,L6=2", "three slots")
        self.join("Hector.a")                           # opus: L6
        self.join("Hector.b", model="gpt-6.3-astra")   # astra: L7
        self.assertEqual(self.free(), {6: 1})
        self.join("Hector.c", model="claude-haiku-5-5")  # no level: no slot
        self.join("Hector.d", model="claude-haiku-5-5", level="L6")  # its declared level
        self.assertEqual(self.free(), {})
        self.join("Hector.e")  # beyond the declaration: the count stays at 0
        self.assertEqual(self.free(), {})
        self.store.leave_session(session_id="s-Hector.c")
        self.assertEqual(self.free(), {})
        # Returns at the level of the slot taken, up to the limit (L6: 2) less those still live.
        self.store.leave_session(session_id="s-Hector.e")  # L6: 2 still live
        self.assertEqual(self.free(), {})
        self.assertEqual(self.msg("retire", "--as", "Hector.a", "done")[0], 0)
        self.assertEqual(self.free(), {6: 1})
        self.assertEqual(self.msg("status", "--as", "Hector.b", "[DONE] green")[0], 0)
        self.assertEqual(self.free(), {7: 1, 6: 1})
        self.store.leave_session(session_id="s-Hector.d")
        self.assertEqual(self.free(), {7: 1, 6: 2})

    def test_the_wip_limit_caps_the_total_of_returned_slots(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        self.store.set_wip_limit(topic="team-t", agent="Hector", by="Ada", limit=3)
        t = self.store.add_task(topic="team-t", title="t", owner="Hector", assigner="Priam")
        self.store.update_task(task_id=t["id"], state="in_progress", actor="Hector")
        self.store.declare_free(agent="Hector", free={7: 1, 6: 2}, session_id="h-sid")
        for name, model in (("a", "gpt-6.3-astra"), ("b", "claude-opus-5-5"), ("c", "claude-opus-5-5")):
            self.join(f"Hector.{name}", model=model)
        self.assertEqual(self.free(), {})
        for name in "abc":
            self.store.leave_session(session_id=f"s-Hector.{name}")
        self.assertEqual(sum(self.free().values()), 2)  # one task in progress of three: room for two in total
        self.assertEqual(self.free(), {7: 1, 6: 1})


    def test_who_top_and_the_dashboard_show_levels_with_zero_levels_dropped(self) -> None:
        self.store.join_session(session_id="n-sid", agent="Nestor", topics=["team-t"], role="developer", status="new")
        self.msg("status", "--free", "L6=2,L5=0,L7=1", "three slots")
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")
        self.msg("status", "--free", "0", "busy", session="p-sid")  # a manager declares as a member does
        _, who, _ = self.msg("who")
        lines = {ln.split()[0]: ln for ln in who.splitlines()}
        self.assertIn("[free L7=1,L6=2] three slots", lines["Hector"])
        self.assertNotIn("free", lines["Nestor"])  # never declared
        self.assertIn("[free 0] busy", lines["Priam"])
        self.assertNotIn("free", lines["Ada"])  # an architect declares none
        self.store.declare_free(agent="Nestor", free=0, session_id="n-sid")
        self.msg("standby", "Hector", session="p-sid")
        _, who, _ = self.msg("who")
        lines = {ln.split()[0]: ln for ln in who.splitlines()}
        self.assertIn("[free 0] new", lines["Nestor"])
        self.assertIn("[free L7=1,L6=2, standby] three slots", lines["Hector"])
        frame = render_frame(self.store, self.cfg, HostSampler(), topics=["team-t"])
        self.assertIn("[free L7=1,L6=2, standby] three slots", frame)
        self.assertIn("[free 0] new", frame)
        roster = {r["agent"]: r for r in collect(self.store, self.cfg, HostSampler(), topics=["team-t"])["roster"]}
        self.assertEqual((roster["Hector"]["capacity"], roster["Nestor"]["capacity"], roster["Priam"]["capacity"],
                          roster["Ada"]["capacity"]), ("free L7=1,L6=2, standby", "free 0", "free 0", None))
        page = (Path(__file__).parents[1] / "src" / "dasteam" / "tui" / "web_page.html").read_text(encoding="utf-8")
        self.assertIn("text: r.capacity", page)
        self.assertNotIn("free ${r.free}", page)


if __name__ == "__main__":
    unittest.main()
