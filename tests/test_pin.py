"""A job may be pinned to one host (`queue submit --pin HOST --pin-reason WHY`, or `pin` and
`pin_reason` at the top of a manifest), for the queue's own tests only: its shards are placed only
on that host, by the filter that places a shard only where its `requires` are
(`ineligible_reason`), even where another host would finish sooner. The reason is required; a
host that is neither the dispatcher's nor a registered worker is refused at submit; while the
pinned host is offline the shards wait with the reason in `queue show`. Only a job whose team
is in the queue's `pin_teams` may pin. The pin is kept in the job's manifest, shown by `queue
show` and in each start event."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import threading
import time
import unittest

from dasteam.config import QueueConfig, _merge_queue_cfg
from dasteam.daemon.server import start_daemon
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import worker_state_key
from dasteam.store.client import RemoteStore
from dasteam.util import EX_USAGE, UsageError
from test_job_placement import BUILD_JOB, NO_BUILD_JOB, QUEUE, _Case, with_commit
from test_requires import _CapCase, _SubmitCase

WHY = "dasteam's own placement test"


def pinning(qcfg: QueueConfig) -> QueueConfig:
    """The queue's config with the jobs' team (`default`) in `pin_teams`."""
    return dataclasses.replace(qcfg, pin_teams=["default"])


class _PinCase(_Case):
    def submit_pinned(self, job_id: str, shards: list[dict], host: str) -> None:
        manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": shards, "pin": host, "pin_reason": WHY},
                                        base_dir=self.ws, queue_cfg=pinning(self.cfg.queue_config(QUEUE)),
                                        check_paths=False, team="default")
        self.store.submit_job(job_id=job_id, queue_name=QUEUE, who="Hector", team="default", prio="medium",
                              label=job_id, manifest=with_commit(manifest, self.ws))

    def show(self, job_id: str) -> str:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.root / "home"), "show", job_id]), 0)
        return out.getvalue()


class TestPinnedHereWhereTheWorkerIsSooner(_PinCase):
    """The coordinator has 1 core, mac2 8: unpinned, a job of width 2 goes to mac2
    (`test_job_placement.TestPlacement`)."""

    def test_a_job_pinned_to_the_coordinator_runs_here(self) -> None:
        here = self.c.coordinator
        self.submit_pinned("j", BUILD_JOB, here)
        job = self.ticks("j")
        self.assertEqual((job["state"], self.worker.started), ("done", []))
        for sid in ("B", "T1", "T2"):
            self.assertEqual(list(self.placed("j", sid)["finish_s"]), [here])  # mac2 is not weighed
        self.assertEqual({e["pin"] for e in self.events("start") if e["job"] == "j"}, {here})


class TestPinnedToTheWorkerWhereHereTies(_PinCase):
    """Both hosts have 8 cores: unpinned, a job ties and goes home (`test_job_placement.TestTie`)."""

    local_cores = 8.0

    def test_a_job_pinned_to_the_worker_runs_there(self) -> None:
        self.submit_pinned("j", BUILD_JOB, "mac2")
        job = self.ticks("j")
        self.assertEqual((job["state"], sorted(self.worker.started)), ("done", ["B", "T1", "T2"]))
        self.assertEqual(self.placed("j", "B")["finish_s"], {"mac2": 30.0})
        self.assertEqual({e["pin"] for e in self.events("start") if e["job"] == "j"}, {"mac2"})

    def test_a_job_pinned_to_an_offline_host_waits_with_the_reason(self) -> None:
        """mac3 is not online (here: never registered; submit refuses that, the plan sees an
        offline one alike): the job waits, never fails, and runs nowhere else."""
        self.submit_pinned("j", NO_BUILD_JOB, "mac3")
        self.rounds(3)
        job = self.store.get_job("j")
        self.assertEqual(job["state"], "queued")
        self.assertEqual({s["blocked_why"] for s in job["shards"]}, {"pinned:mac3"})
        self.assertEqual(self.worker.started, [])
        shown = self.show("j")
        self.assertIn(f"pinned to mac3: {WHY}", shown)
        self.assertIn("t1 pinned to mac3: it is not online", shown)


class TestPinnedHostMayNotRunIt(_CapCase):
    """mac2 lacks torch, which t1 requires: pinned to mac2, t1 waits with mac2's reason, although
    the coordinator has torch; t2 runs on mac2."""

    local_has_torch = True

    def test_the_shard_waits_with_the_pinned_hosts_reason(self) -> None:
        manifest, _ = validate_manifest({"workspace": str(self.ws), "pin": "mac2", "pin_reason": WHY,
                                         "shards": self.requiring(NO_BUILD_JOB, t1=["torch"])},
                                        base_dir=self.ws, queue_cfg=pinning(self.cfg.queue_config(QUEUE)),
                                        check_paths=False, team="default")
        self.store.submit_job(job_id="j", queue_name=QUEUE, who="Hector", team="default", prio="medium",
                              label="j", manifest=with_commit(manifest, self.ws))
        self.until(lambda: self.rows(self.store.get_job("j"))["t2"]["state"] == "done")
        self.rounds(2)
        rows = self.rows(self.store.get_job("j"))
        self.assertEqual((rows["t1"]["state"], rows["t1"]["blocked_why"]), ("ready", "pinned:mac2:needs:torch"))
        self.assertTrue(self.on_mac2(rows["t2"]))
        self.assertIn("t1 pinned to mac2, which may not run it: it lacks torch", self.show("j"))


class TestSubmit(_SubmitCase):
    # The submitter's team (Hector is in no team: `default`) may pin in this queue.
    pin_teams: list[str] | None = ["default"]

    def setUp(self) -> None:
        super().setUp()
        self.write_config("" if self.pin_teams is None else f"pin_teams = {json.dumps(self.pin_teams)}", QUEUE)
        self.store.set_queue_meta(QUEUE, worker_state_key("mac2"), {"name": "mac2", "t": time.time(), "units": {}})

    def pinned(self, *pin: str) -> tuple[int, str]:
        return self.submit("--cwd", str(self.ws), "--no-writes", "--after", "none", *pin, "--", "true")

    def stored(self) -> dict:
        [job] = self.store.list_jobs(queue_name=QUEUE, active_only=True, limit=10)
        return job

    def nothing_stored(self) -> None:
        self.assertEqual(self.store.list_jobs(queue_name=QUEUE, active_only=True, limit=10), [])

    def test_coordinator_decides_remote_pins(self) -> None:
        # The daemon starts with no permitted teams. The submitter allows default.
        server, _ = start_daemon(self.cfg, host="127.0.0.1", port=0, token="test")
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}"
        flags = ("--url", url, "--token", "test",
                 "--pin", "mac2", "--pin-reason", WHY)
        with self.subTest(policy="store"):
            remote = RemoteStore(dataclasses.replace(self.cfg, daemon_token="test"), url)
            manifest, _ = validate_manifest({"workspace": str(self.ws), "shards": NO_BUILD_JOB,
                                             "pin": "mac2", "pin_reason": WHY},
                                            base_dir=self.ws, queue_cfg=pinning(self.cfg.queue_config(QUEUE)),
                                            check_paths=False, team="default")
            with self.assertRaisesRegex(UsageError, "pin refused: team 'default'"):
                remote.submit_job(queue_name=QUEUE, who="Hector", team="default", prio="medium", manifest=manifest)
            self.nothing_stored()
        with self.subTest(policy="deny"):
            rc, err = self.pinned(*flags)
            self.assertEqual(rc, EX_USAGE, err)
            self.assertIn("pin refused: team 'default'", err)
            self.nothing_stored()
        with self.subTest(policy="allow"):
            self.cfg.queues[QUEUE] = pinning(self.cfg.queue_config(QUEUE))
            self.write_pin_teams([])
            rc, err = self.pinned(*flags)
            self.assertEqual(rc, 0, err)
            self.assertEqual(self.stored()["manifest"]["pin"]["host"], "mac2")

    def test_a_pin_without_a_reason_is_refused(self) -> None:
        rc, err = self.pinned("--pin", "mac2")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("pin 'mac2' needs a reason", err)
        self.nothing_stored()
        rc, err = self.pinned("--pin", "mac2", "--pin-reason", "  ")
        self.assertEqual(rc, EX_USAGE)
        self.nothing_stored()

    def test_a_reason_without_a_pin_is_refused(self) -> None:
        rc, err = self.pinned("--pin-reason", WHY)
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("'pin_reason' without 'pin'", err)
        self.nothing_stored()

    def test_an_unknown_host_is_refused_naming_the_hosts(self) -> None:
        rc, err = self.pinned("--pin", "mac9", "--pin-reason", WHY)
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("pin 'mac9': not a host of this queue (hosts: mac2)", err)
        self.nothing_stored()

    def test_the_pin_is_recorded_on_the_job_and_shown(self) -> None:
        self.assertEqual(self.pinned("--pin", "mac2", "--pin-reason", WHY)[0], 0)
        job = self.stored()
        self.assertEqual(job["manifest"]["pin"], {"host": "mac2", "reason": WHY})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.home), "show", job["id"]]), 0)
        self.assertIn(f"pinned to mac2: {WHY}", out.getvalue())

    def test_a_manifest_pin_is_the_flags(self) -> None:
        path = self.root / "m.json"
        path.write_text(json.dumps({"label": "m", "workspace": str(self.ws), "pin": "mac2", "pin_reason": WHY,
                                    "shards": [{"id": "t", "cmd": ["true"], "after": []}]}))
        self.assertEqual(self.submit("--manifest", str(path))[0], 0)
        self.assertEqual(self.stored()["manifest"]["pin"], {"host": "mac2", "reason": WHY})

    def test_a_manifest_pin_is_checked_like_the_flags(self) -> None:
        path = self.root / "m.json"
        for extra, words in (({"pin": "mac2"}, "needs a reason"), ({"pin": "mac9", "pin_reason": WHY}, "not a host")):
            path.write_text(json.dumps({"label": "m", "workspace": str(self.ws), **extra,
                                        "shards": [{"id": "t", "cmd": ["true"], "after": []}]}))
            rc, err = self.submit("--manifest", str(path))
            self.assertEqual(rc, EX_USAGE)
            self.assertIn(words, err)
        self.nothing_stored()

    def test_a_job_without_a_pin_is_stored_as_before(self) -> None:
        self.assertEqual(self.pinned()[0], 0)
        self.assertNotIn("pin", self.stored()["manifest"])

    def test_a_team_in_pin_teams_may_pin_and_its_job_is_its_team(self) -> None:
        self.store.create_topic("placement")
        self.store.join_session(session_id="h", agent="Hector", topics=["placement"], status="testing")
        self.write_pin_teams(["placement"])
        self.assertEqual(self.pinned("--pin", "mac2", "--pin-reason", WHY)[0], 0)
        self.assertEqual((self.stored()["team"], self.stored()["manifest"]["pin"]["host"]), ("placement", "mac2"))

    def test_a_team_outside_pin_teams_is_refused_naming_the_rule(self) -> None:
        self.store.create_topic("verex")
        self.store.join_session(session_id="h", agent="Hector", topics=["verex"], status="testing")
        self.write_pin_teams(["placement"])
        rc, err = self.pinned("--pin", "mac2", "--pin-reason", WHY)
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("pin refused: team 'verex' is not in this queue's pin_teams (a pin is for the queue's own tests; "
                      "ordinary work never names a host)", err)
        self.nothing_stored()
        path = self.root / "m.json"  # a manifest's pin alike
        path.write_text(json.dumps({"label": "m", "workspace": str(self.ws), "pin": "mac2", "pin_reason": WHY,
                                    "shards": [{"id": "t", "cmd": ["true"], "after": []}]}))
        rc, err = self.submit("--manifest", str(path))
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("pin refused: team 'verex'", err)
        self.nothing_stored()

    def test_a_team_outside_pin_teams_submits_unpinned_work_as_before(self) -> None:
        self.write_pin_teams(["placement"])
        self.assertEqual(self.pinned()[0], 0)
        self.assertNotIn("pin", self.stored()["manifest"])

    def write_pin_teams(self, teams: list[str]) -> None:
        self.write_config(f"pin_teams = {json.dumps(teams)}", QUEUE)

    def test_a_pin_must_be_a_host_name(self) -> None:
        with self.assertRaisesRegex(UsageError, "'pin' must be a host name"):
            validate_manifest({"workspace": str(self.ws), "pin": ["mac2"], "pin_reason": WHY,
                               "shards": [{"id": "t", "cmd": "x", "after": []}]}, base_dir=self.ws, check_paths=False)


class TestSubmitWithoutPinTeams(_SubmitCase):
    """`pin_teams` unset (the default, none): every pin is refused, also from the `default` team."""

    def setUp(self) -> None:
        super().setUp()
        self.dispatcher_defines({})
        self.store.set_queue_meta(QUEUE, worker_state_key("mac2"), {"name": "mac2", "t": time.time(), "units": {}})

    def test_every_pin_is_refused(self) -> None:
        for config in ("", "pin_teams = []"):
            self.write_config(config, QUEUE)
            rc, err = self.submit("--cwd", str(self.ws), "--no-writes", "--after", "none",
                                  "--pin", "mac2", "--pin-reason", WHY, "--", "true")
            self.assertEqual(rc, EX_USAGE)
            self.assertIn("pin refused: team 'default' is not in this queue's pin_teams", err)
            self.assertEqual(self.store.list_jobs(queue_name=QUEUE, active_only=True, limit=10), [])


class TestPinTeamsConfig(unittest.TestCase):
    def test_pin_teams_is_a_list_of_team_names(self) -> None:
        self.assertEqual(QueueConfig().pin_teams, [])
        self.assertEqual(_merge_queue_cfg("q", {"pin_teams": ["a", "b"]}).pin_teams, ["a", "b"])
        for bad in ("a", ["a", ""], [1]):
            with self.assertRaisesRegex(ValueError, "queues.q.pin_teams must be a list of team names"):
                _merge_queue_cfg("q", {"pin_teams": bad})


if __name__ == "__main__":
    unittest.main()
