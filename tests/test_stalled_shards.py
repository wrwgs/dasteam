"""Stalled shards: running but next to no CPU for minutes; the monitor alerts the job's team."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.platform.metrics import HostMetrics, named_tree_private_gib
from dasteam.queue.dispatcher import STALL_CORES, track_idle
from dasteam.tui.top import _mem_breakdown
from dasteam.queue.manifest import single_shard_manifest
from dasteam.store.db import LocalStore
from dasteam.util import UsageError, now_ts
os.environ["DASTEAM_CGROUP"] = "off"  # dispatchers here must not move the test process into a real cgroup


class TestStalledShards(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for t in ("team-t", "perf"):
            self.store.create_topic(t)
        self.store.join_session(session_id="p", agent="Priam", topics=["team-t"], role="manager")
        self.store.join_session(session_id="a", agent="Athens", topics=["perf"], role="manager")
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="q1", who="Dev1", team="perf", prio="medium", label="build", manifest=manifest)
        self.cfg.monitor["disk_alert_gib"] = 0
        self.mon = TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def tick(self, stalled: list[dict]) -> None:
        now = now_ts()
        self.store.set_queue_meta("q1", "dispatcher_lease", {"t": now, "pid": 1, "host": "h"})
        self.store.set_queue_meta("q1", "last_tick", {"t": now, "stalled": stalled})

    def stalled(self, idle_s: float, team: str = "perf", shard: str = "s1") -> dict:
        return {"job_id": "j1", "shard_id": shard, "who": "Dev1", "team": team, "label": "build",
                "idle_since": now_ts() - idle_s, "mem_gib": 0.4, "bound_gib": 6.5}

    def alerts(self) -> list[dict]:
        return [a for a in self.store.list_alerts() if a["kind"] == "shard_stalled"]

    def test_track_idle(self) -> None:
        idle: dict = {}
        k = ("j", "s")
        self.assertFalse(track_idle(idle, k, 0.0, 10.0, 30.0, 100.0))  # still ramping up
        self.assertTrue(track_idle(idle, k, STALL_CORES / 2, 40.0, 30.0, 110.0))
        self.assertTrue(track_idle(idle, k, 0.0, 50.0, 30.0, 120.0))
        self.assertEqual(idle[k], 110.0)  # idle since the first idle tick
        self.assertFalse(track_idle(idle, k, 1.5, 60.0, 30.0, 130.0))
        self.assertNotIn(k, idle)

    def test_alert_goes_to_the_jobs_team_and_resolves(self) -> None:
        self.store.join_session(session_id="d1", agent="Dev1", topics=["perf"])
        self.tick([self.stalled(120)])
        self.mon.check_once()
        self.assertEqual(self.alerts(), [])  # idle, but not for 5 minutes yet

        self.tick([self.stalled(400)])
        self.mon.check_once()
        self.mon.check_once()  # deduplicated: one alert, one message
        [alert] = self.alerts()
        self.assertEqual(alert["topic"], "perf")
        self.assertIn("shard j1/s1 (Dev1: build) has used ~0 CPU for 6m while reserving 6.5G", alert["detail"])
        mail = [m for m in self.store.recent_messages(topics=["perf"]) if m["kind"] == "alert"]
        self.assertEqual(len(mail), 1)
        self.assertEqual((mail[0]["to"], mail[0]["origin_topic"]), (["Dev1"], None))  # its owner, in the team's own topic

        self.tick([])  # it uses CPU again (or ended)
        self.mon.check_once()
        self.assertEqual(self.alerts(), [])

    def test_dismissed_alert_stays_quiet_until_the_stall_ends(self) -> None:
        def mail() -> int:
            return len([m for m in self.store.recent_messages(topics=["perf"]) if m["kind"] == "alert"])

        stall = self.stalled(400)
        self.tick([stall])
        self.mon.check_once()
        [alert] = self.alerts()
        self.store.dismiss_alert(alert["id"])
        for _ in range(2):  # the stall persists: no new alert, no new mail
            self.tick([stall])
            self.mon.check_once()
        self.assertEqual([a["id"] for a in self.alerts()], [alert["id"]])
        self.assertEqual(self.store.list_alerts(include_dismissed=False), [])
        self.assertEqual(mail(), 1)

        self.tick([])  # the stall ends: the dismissed alert resolves
        self.mon.check_once()
        self.assertEqual(self.alerts(), [])
        self.tick([self.stalled(400)])  # a new stall alerts again
        self.mon.check_once()
        self.assertEqual(len(self.alerts()), 1)
        self.assertEqual(mail(), 2)

    def test_unresolved_alert_escalates_with_backoff_until_dismissed(self) -> None:
        def backdate(alert_id: int, column: str, minutes: float) -> None:
            with self.store._tx(write=True) as conn:
                conn.execute(f"UPDATE alerts SET {column} = {column} - ? WHERE id = ?", (minutes * 60.0, alert_id))

        def escalations() -> list[dict]:
            return [m for m in self.store.recent_messages(topics=["perf"]) if "escalated" in m["subject"]]

        stall = self.stalled(400)
        self.tick([stall])
        self.mon.check_once()
        [alert] = self.alerts()
        event = self.store.create_alert(kind="mem_kill", detail="killed a shard")  # expires instead
        backdate(event["id"], "created_at", 29)
        self.mon.check_once()
        self.assertEqual(escalations(), [])  # not 30 minutes yet

        backdate(alert["id"], "created_at", 31)
        self.tick([stall])
        self.mon.check_once()
        self.mon.check_once()
        [first] = escalations()
        self.assertEqual((first["to"], first["priority"]), (["Athens"], "urgent"))
        self.assertIn("reminder 1", first["body"])
        self.assertIn(f"dasteam alerts --resolve {alert['id']}", first["body"])

        backdate(alert["id"], "escalated_at", 59)  # the next one is due after 60 minutes
        self.tick([stall])
        self.mon.check_once()
        self.assertEqual(len(escalations()), 1)
        backdate(alert["id"], "escalated_at", 2)
        self.tick([stall])
        self.mon.check_once()
        self.assertEqual(len(escalations()), 2)
        self.assertFalse(self.store.claim_alert_escalation(alert_id=alert["id"], escalations=1))  # already counted

        self.store.dismiss_alert(alert["id"])
        backdate(alert["id"], "escalated_at", 600)
        self.tick([stall])
        self.mon.check_once()
        self.assertEqual(len(escalations()), 2)

    def test_escalation_can_be_turned_off(self) -> None:
        self.cfg.monitor["escalate_minutes"] = 0
        mon = TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0)
        stall = self.stalled(400)
        self.tick([stall])
        mon.check_once()
        [alert] = self.alerts()
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE alerts SET created_at = created_at - 86400 WHERE id = ?", (alert["id"],))
        self.tick([stall])
        mon.check_once()
        self.assertFalse([m for m in self.store.recent_messages(topics=["perf"]) if "escalated" in m["subject"]])
        self.cfg.monitor["escalate_minutes"] = "soon"
        with self.assertRaises(UsageError):
            TeamMonitor(self.store, self.cfg)

    def test_dismissing_an_event_alert_resolves_it(self) -> None:
        event = self.store.create_alert(kind="mem_kill", detail="killed a shard")
        self.assertEqual(self.store.dismiss_alert(event["id"]), {"dismissed": True, "id": event["id"]})
        [row] = self.store.list_alerts(open_only=False)
        self.assertIsNotNone(row["resolved_at"])
        self.assertIsNotNone(row["dismissed_at"])

    def test_dead_listeners_of_every_team_reach_their_own_managers(self) -> None:
        self.store.join_session(session_id="d1", agent="Dev1", topics=["perf"])
        self.store.join_session(session_id="d2", agent="Dev2", topics=["team-t"])
        mon = TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0, listener_grace_s=0.0)
        mon.check_once()
        mon.check_once()
        dead = {a["agent"]: a["topic"] for a in self.store.list_alerts() if a["kind"] == "listener_dead"}
        self.assertEqual((dead.get("dev1"), dead.get("dev2")), ("perf", "team-t"))
        perf = [m for m in self.store.recent_messages(topics=["perf"]) if m["kind"] == "alert" and "Dev1" in m["body"]]
        own = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert" and "Dev2" in m["body"]]
        self.assertEqual([m["to"] for m in perf], [["Athens"]])
        self.assertEqual([m["to"] for m in own], [["Priam"]])

    def test_own_team_and_unknown_teams_go_to_the_monitors_manager(self) -> None:
        self.tick([self.stalled(400, team="team-t", shard="s1"), self.stalled(400, team="default", shard="s2")])
        self.mon.check_once()
        self.assertEqual(len(self.alerts()), 2)
        mail = [m for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]
        # s1: its owner (who never joined, so nobody is there) and then the monitor's manager; s2: machine-wide.
        self.assertEqual(sorted(m["to"][0] for m in mail), ["Dev1", "Priam", "Priam"])

    def test_alerts_reach_active_team_managers_else_the_monitors_manager(self) -> None:
        self.store.create_topic("ops")
        self.store.join_session(session_id="o", agent="Olaf", topics=["ops"], role="manager")
        self.store.leave_session(agent="Olaf", done_status="retired")  # a retired manager is not woken
        self.store.join_session(session_id="d3", agent="Dev3", topics=["ops"])
        self.tick([self.stalled(400, team="ops", shard="s3"), self.stalled(400, team="nowhere", shard="s4")])
        self.mon.check_once()
        alerts = {a["detail"].split()[1]: a["topic"] for a in self.alerts()}
        self.assertEqual(alerts, {"j1/s3": "ops", "j1/s4": None})  # an unknown team: machine-wide
        def mail(topic: str) -> list[tuple[str, list[str]]]:
            return sorted((m["body"].split()[1], m["to"]) for m in self.store.recent_messages(topics=[topic]) if m["kind"] == "alert")
        self.assertEqual(mail("ops"), [("j1/s3", ["Dev1"])])  # its owner, who is not there
        # so the monitor's manager; machine-wide: every live team's managers.
        self.assertEqual(mail("team-t"), [("j1/s3", ["Priam"]), ("j1/s4", ["Priam"])])
        self.assertEqual(mail("perf"), [("j1/s4", ["Athens"])])

    def test_a_dead_dispatchers_report_does_not_count_and_zero_turns_it_off(self) -> None:
        self.store.set_queue_meta("q1", "last_tick", {"t": now_ts() - 600, "stalled": [self.stalled(900)]})
        self.mon.check_once()
        self.assertEqual(self.alerts(), [])
        self.tick([self.stalled(900)])
        TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0, stall_s=0).check_once()
        self.assertEqual(self.alerts(), [])


def unique_name() -> str:
    """A process name no other process on the host has (15 characters: Linux keeps no more)."""
    return f"svc{uuid.uuid4().hex[:12]}"


class TestServiceMemory(unittest.TestCase):
    def test_named_trees_count_descendants_and_skip_shards(self) -> None:
        # pid, ppid, pgid, name: a compile server (10) running two compilers, a client of it
        # inside a shard's process group (50), and an unrelated process.
        table = [(10, 1, 10, "sccache"), (11, 10, 10, "rustc"), (12, 10, 10, "rustc"),
                 (50, 40, 40, "sccache"), (51, 50, 40, "cc"), (70, 1, 70, "zsh"),
                 (80, 1, 80, "very-long-servi")]  # Linux truncates names to 15 characters
        mem = {10: 0.5, 11: 3.0, 12: 2.0, 50: 0.1, 51: 1.0, 70: 9.0, 80: 1.5}
        with mock.patch("dasteam.platform.metrics.proc_private_gib", side_effect=lambda p: mem[p]):
            self.assertAlmostEqual(named_tree_private_gib({"sccache"}, exclude_pgids={40}, table=table), 5.5)
            self.assertAlmostEqual(named_tree_private_gib({"sccache"}, table=table), 6.6)
            self.assertAlmostEqual(named_tree_private_gib({"very-long-service-name"}, table=table), 1.5)

    def test_services_config_is_read(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "config.toml").write_text('[queues.default]\nservices = ["sccache", " "]\n', encoding="utf-8")
            self.assertEqual(load_config(home=d, allow_unsafe_fs=True).queue_config("default").services, ["sccache"])
            self.assertEqual(load_config(home=d, allow_unsafe_fs=True).queue_config("other").services, [])

    @unittest.skipUnless(sys.platform == "linux", "the token scan of escaped processes is Linux-only")
    def test_a_shared_server_started_by_a_shard_is_not_the_shards(self) -> None:
        from dasteam.platform import containment as cm
        if cm.psutil is None:
            self.skipTest("the token scan needs psutil")
        # The token scan and the service names reach every process on the host: the token and the
        # name are unique to this run, as a shard's are, so a concurrent run of this suite neither
        # adopts this server nor kills it.
        name, token = unique_name(), f"tok-{uuid.uuid4().hex}"
        with tempfile.TemporaryDirectory() as d:
            server = Path(d) / name
            server.symlink_to(sys.executable)
            env = {**os.environ, "QUEUE_TOKEN": token}
            # Like an auto-started compile server: its own session, the shard's environment.
            proc = subprocess.Popen([str(server), "-c", "import time; time.sleep(30)"], env=env, start_new_session=True)
            try:
                time.sleep(0.5)
                backend = cm.PosixPgidBackend()
                self.assertIn(proc.pid, backend.unit_stats({"token": token}).pids)  # adopted by its token
                backend.shared_services = frozenset({name})
                self.assertNotIn(proc.pid, backend.unit_stats({"token": token}).pids)
                backend.kill_unit({"token": token}, grace_s=0.1)
                self.assertIsNone(proc.poll())  # still running: not killed with the shard
            finally:
                proc.kill()
                proc.wait()

    def test_managed_service_is_started_and_restarted(self) -> None:
        from dasteam.queue.dispatcher import Dispatcher
        # The dispatcher finds a service by its process name on the whole host: the name is unique
        # to this run, so a concurrent run's service is neither counted nor killed here.
        name = unique_name()

        def pids() -> list[int]:
            out = subprocess.run(["pgrep", "-x", name], capture_output=True, text=True).stdout
            return [int(x) for x in out.split()]

        with tempfile.TemporaryDirectory() as d:
            server = Path(d) / name
            server.symlink_to(sys.executable)
            daemon = "import os, sys, time\nif os.fork(): sys.exit(0)\nos.setsid(); time.sleep(60)"
            home = Path(d) / "home"
            home.mkdir()
            (home / "config.toml").write_text(
                f'[queues.q.services.fake]\ncmd = [{str(server)!r}, "-c", {daemon!r}]\n'.replace("'", '"'), encoding="utf-8")
            cfg = load_config(home=home, allow_unsafe_fs=True)
            self.assertIn("fake", cfg.queue_config("q").managed_services)
            store = LocalStore(cfg)
            try:
                disp = Dispatcher(store, cfg, queue_name="q")
                self.assertIn(name, disp.containment.shared_services)
                disp._start_managed_services()
                time.sleep(0.5)
                first = pids()
                self.assertEqual(len(first), 1)
                disp._service_started_at["fake"] = 0.0  # as if started long ago
                disp.tick()
                self.assertEqual(pids(), first)  # running: left alone
                self.assertNotIn("service_restarted", [a["kind"] for a in store.list_alerts()])
                os.kill(first[0], 9)
                time.sleep(0.3)
                disp._service_started_at["fake"] = 0.0
                disp.tick()
                time.sleep(0.5)
                second = pids()
                self.assertEqual(len(second), 1)
                self.assertNotEqual(second, first)
                self.assertIn("service 'fake' was not running; started it again",
                              [a["detail"] for a in store.list_alerts() if a["kind"] == "service_restarted"][0])
            finally:
                for p in pids():
                    os.kill(p, 9)
                store.close()

    def test_breakdown_adds_up_to_used_memory(self) -> None:
        m = HostMetrics(30, 30.0, 50.0, 50.0, 0, 78.0, 44.0, 34.0, 8.0, 1.0, 0.0, "normal", "b1", True,
                        mem_slab_gib=5.0, mem_headroom_gib=45.0)
        # used = 78 - 45 - 5 = 28
        self.assertEqual(_mem_breakdown(m, 9.8, 6.1), "mem: shards 9.8G, services 6.1G, rest 12G")
        self.assertEqual(_mem_breakdown(m, 30.0, 6.0), "mem: shards 30.0G, services 6.0G, rest 0G")


if __name__ == "__main__":
    unittest.main()
