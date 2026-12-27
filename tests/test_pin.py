# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A job may be pinned to one host (`queue submit --pin HOST --pin-reason WHY`, or `pin` and
`pin_reason` at the top of a manifest), for a trial, a diagnosis or a manager's stopgap: its shards are placed only
on that host, by the filter that places a shard only where its `requires` are
(`ineligible_reason`), even where another host would finish sooner. The reason is required; a
host that is neither the dispatcher's nor a registered worker is refused at submit; while the
pinned host is offline the shards wait with the reason in `queue show`. Only a job whose team
is in the queue's `pin_teams` may pin. The pin is kept in the job's manifest, shown with its
submitter and reason by `queue show`, `queue list` and `queue load` (from the dispatcher's tick,
`last_tick.pinned`), and in each start event; the managers of the job's team get one passive mail of it per job."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import shutil
import subprocess
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, _merge_queue_cfg
from dasteam.daemon.server import start_daemon
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.cli import run_cli as queue_cli
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.worker import worker_state_key
from dasteam.store.client import RemoteStore
from dasteam.tui.snapshot import collect
from dasteam.util import EX_USAGE, UsageError
from test_job_placement import BUILD_JOB, NO_BUILD_JOB, QUEUE, _Case, with_commit
from test_requires import _CapCase, _SubmitCase

WHY = "dasteam's own placement test"
PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


class _CountingStore:
    """A store that records the name of each method called on it."""

    def __init__(self, store: Any) -> None:
        self.store, self.calls = store, []

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self.store, name)
        if not callable(attr):
            return attr

        def call(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            return attr(*args, **kwargs)
        return call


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
        self.assertIn(f"pinned to mac3 by Hector: {WHY}", shown)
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
        # The daemon starts with no permitted teams. The remote submitter's own home allows default.
        client_home = self.root / "client"
        client_home.mkdir()
        client_cfg = client_home / "config.toml"
        client_cfg.write_text((self.home / "config.toml").read_text(encoding="utf-8"), encoding="utf-8")
        self.write_pin_teams([])
        server, _ = start_daemon(self.cfg, host="127.0.0.1", port=0, token="test")
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}"

        def remote_pinned() -> tuple[int, str]:
            err = io.StringIO()
            with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
                rc = queue_cli([
                    "--home", str(client_home), "submit", "--who", "Hector", "--no-notify",
                    "--cwd", str(self.ws), "--no-writes", "--after", "none",
                    "--url", url, "--token", "test", "--pin", "mac2", "--pin-reason", WHY, "--", "true",
                ])
            return rc, err.getvalue()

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
            rc, err = remote_pinned()
            self.assertEqual(rc, EX_USAGE, err)
            self.assertIn("pin refused: team 'default'", err)
            self.nothing_stored()
        with self.subTest(policy="allow"):
            # Coordinator's config.toml is updated live to allow default; submitter's local config denies it.
            home_cfg = self.home / "config.toml"
            before = home_cfg.stat().st_mtime_ns
            self.write_pin_teams(["default"])
            nxt = max(time.time_ns(), before + 10**9)
            os.utime(home_cfg, ns=(nxt, nxt))
            client_cfg.write_text(
                client_cfg.read_text(encoding="utf-8").replace('pin_teams = ["default"]', "pin_teams = []"),
                encoding="utf-8",
            )
            rc, err = remote_pinned()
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
        self.assertIn(f"pinned to mac2 by Hector: {WHY}", self.output("show", job["id"]))

    def test_list_shows_the_pin_with_who_and_why(self) -> None:
        """`queue list` under the job; an unpinned job shows none."""
        self.assertEqual(self.pinned("--pin", "mac2", "--pin-reason", WHY)[0], 0)
        self.assertEqual(self.pinned()[0], 0)
        listed = self.output("list").splitlines()
        line = f"pinned to mac2 by Hector: {WHY}"
        self.assertEqual(sum(line in ln for ln in listed), 1, listed)
        self.assertEqual(listed[listed.index(f"  {line}") - 1].split()[0], self.pinned_job()["id"])

    def test_the_tick_publishes_the_pinned_jobs_and_load_shows_them(self) -> None:
        """The dispatcher's tick publishes each queued or running pinned job (`last_tick.pinned`);
        `queue load` shows one line per entry, `--json` the tick with it. Before the dispatcher has
        ticked since the submit, load shows no pin: it shows the pin one tick late."""
        self.assertEqual(self.pinned("--pin", "mac2", "--pin-reason", WHY)[0], 0)
        self.assertEqual(self.pinned()[0], 0)
        self.assertEqual(self.output("load").splitlines()[1:], [])
        self.tick()
        job = self.pinned_job()
        published = [{"job": job["id"], "who": "Hector", "host": "mac2", "reason": WHY}]
        self.assertEqual(self.store.get_queue_meta(QUEUE, "last_tick")["pinned"], published)
        self.assertEqual(self.output("load").splitlines()[1:], [f"{job['id']} pinned to mac2 by Hector: {WHY}"])
        self.assertEqual(json.loads(self.output("--json", "load"))["tick"]["pinned"], published)

    def test_no_pinned_job_shows_nothing_in_load(self) -> None:
        self.assertEqual(self.pinned()[0], 0)
        self.tick()
        self.assertEqual(self.store.get_queue_meta(QUEUE, "last_tick")["pinned"], [])
        self.assertEqual(len(self.output("load").splitlines()), 1)
        self.assertEqual(json.loads(self.output("--json", "load"))["tick"]["pinned"], [])

    def test_load_reads_the_store_once(self) -> None:
        """`queue load`, the most frequently run command, reads only the last tick from the store,
        with or without pinned jobs, in text and `--json`."""
        self.assertEqual(self.pinned("--pin", "mac2", "--pin-reason", WHY)[0], 0)
        self.tick()
        for argv in (["load"], ["--json", "load"]):
            counted = _CountingStore(self.store)
            with mock.patch("dasteam.queue.cli.open_store", lambda cfg: counted):
                out = self.output(*argv)
            self.assertIn(self.pinned_job()["id"], out)
            self.assertEqual(counted.calls, ["get_queue_meta"], argv)

    def tick(self) -> None:
        disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE)
        try:
            disp.tick()
        finally:
            disp._release_lock()

    def pinned_job(self) -> dict:
        [job] = [j for j in self.store.list_jobs(queue_name=QUEUE, active_only=True) if j["manifest"].get("pin")]
        return job

    def test_the_dashboard_snapshot_carries_the_pin(self) -> None:
        self.assertEqual(self.pinned("--pin", "mac2", "--pin-reason", WHY)[0], 0)
        self.assertEqual(self.pinned()[0], 0)
        m = HostMetrics(8, 8.0, 0.0, 100.0, 0, 64.0, 48.0, 16.0, 0.0, 0.0, 0.0, "normal", "b1", False)
        jobs = collect(self.store, self.cfg, SimpleNamespace(sample=lambda interval_s=0.0: m), queue_name=QUEUE)["jobs"]
        self.assertEqual(sorted(json.dumps(j["pin"]) for j in jobs),
                         sorted([json.dumps({"host": "mac2", "reason": WHY}), "null"]))

    def output(self, *argv: str) -> str:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.home), "--queue", QUEUE, *argv]), 0)
        return out.getvalue()

    def pin_mails(self) -> list[dict]:
        return [m for m in self.store.recent_messages(limit=100) if m["kind"] == "queue-pin"]

    def in_team(self, team: str, *managers: str) -> None:
        """Hector in `team`, with `managers`; the team may pin."""
        self.store.create_topic(team)
        self.store.join_session(session_id="h", agent="Hector", topics=[team], status="testing")
        for i, name in enumerate(managers):
            self.store.join_session(session_id=f"m{i}", agent=name, topics=[team], role="manager", status="managing")
        self.write_pin_teams([team])

    def test_the_teams_managers_get_one_fyi_per_job(self) -> None:
        """A job of two shards: one passive mail from the queue to the team's managers, with who,
        the job, the host and the reason; the submit says whom it told."""
        self.in_team("placement", "Mira", "Mats")
        path = self.root / "m.json"
        path.write_text(json.dumps({"label": "m", "workspace": str(self.ws), "pin": "mac2", "pin_reason": WHY,
                                    "shards": [{"id": "t1", "cmd": ["true"], "after": []},
                                               {"id": "t2", "cmd": ["true"], "after": []}]}))
        rc, err = self.submit("--manifest", str(path))
        self.assertEqual(rc, 0, err)
        job = self.stored()
        [mail] = self.pin_mails()
        self.assertEqual((mail["topic"], mail["sender"], mail["priority"], sorted(mail["to"])),
                         ("placement", f"queue.{QUEUE}", "fyi", ["Mats", "Mira"]))
        self.assertEqual(mail["body"], f"Hector pinned job {job['id']} (m) to mac2: {WHY}")
        self.assertIn("queue: pinned to mac2; told ", err)
        self.assertIn("(managers of placement)", err)

    def test_a_job_without_a_team_tells_no_manager_and_says_so(self) -> None:
        rc, err = self.pinned("--pin", "mac2", "--pin-reason", WHY)  # Hector is in no team: `default`
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.pin_mails(), [])
        self.assertIn("queue: pinned to mac2; no manager is told of the pin: the job has no team", err)

    def test_a_team_without_a_manager_tells_none_and_says_so(self) -> None:
        self.in_team("placement")
        rc, err = self.pinned("--pin", "mac2", "--pin-reason", WHY)
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.pin_mails(), [])
        self.assertIn("queue: pinned to mac2; no manager is told of the pin: team placement has no manager", err)

    def test_an_unpinned_job_tells_no_manager(self) -> None:
        self.in_team("placement", "Mira")
        rc, err = self.pinned()
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.pin_mails(), [])
        self.assertNotIn("pin", err)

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
        self.assertIn("pin refused: team 'verex' is not in this queue's pin_teams (a pin is for a trial, a diagnosis "
                      "or a manager's stopgap, never to get a faster machine)", err)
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


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestPinOnThePage(unittest.TestCase):
    """The job row marks a pinned job 📌<host> beside its submitter, with a card saying by whom and
    why; the job's card has a `pinned` row. An unpinned job has neither."""

    def test_the_badge_and_the_card(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const why = process.argv[2];
class N { constructor(tag) { this.nodeType = 1; this.tag = tag; this.attrs = {}; this.children = []; this.className = ""; this.dataset = {}; this._text = null; }
  setAttribute(k, v) { this.attrs[k] = String(v); } addEventListener() {}
  append(...ks) { for (const k of ks) this.children.push(k); }
  set textContent(t) { this._text = t; this.children = []; }
  get textContent() { return this._text != null ? this._text : this.children.map(c => c.textContent).join(""); }
  all() { return [this, ...this.children.filter(c => c.nodeType === 1).flatMap(c => c.all())]; } }
const document = { createElement: t => new N(t), createTextNode: t => ({ nodeType: 3, textContent: String(t) }) };
const snap = { t: 1000 };
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const line = re => page.match(re)[0];
eval([fn("el"), fn("valueToken"), fn("nameToken"), fn("age"), fn("when"), fn("pinWords"), fn("pinBadge"), fn("jobCard"),
      line(/^const kv = .*$/m), line(/^const gib = .*$/m), line(/^const cores = .*$/m), line(/^const cpuSplit = .*$/m),
      "globalThis.api = { pinBadge, jobCard }"].join("\n"));
const job = { id: "j1", label: "placement", who: "Hector", team: "placement", prio: "medium", created_at: 990,
              shards: [], workers: {}, cpu_by_host: {}, cpu_cores: 0, mem_gib: 0, pin: { host: "mac2", reason: why } };
const badge = api.pinBadge(job);
assert.equal(badge.textContent, "📌mac2");
assert.equal(badge.dataset.card, "pin:j1");
assert.equal(badge._card().textContent, `pinned to mac2 by Hector: ${why}`);
const rows = n => { const all = [n].flat(9).filter(Boolean).flatMap(x => x.all());
  const dt = all.filter(x => x.tag === "dt").map(x => x.textContent), dd = all.filter(x => x.tag === "dd").map(x => x.textContent);
  return Object.fromEntries(dt.map((k, i) => [k, dd[i]])); };
assert.equal(rows(api.jobCard(job)).pinned, `to mac2 by Hector: ${why}`);
const plain = { ...job, pin: null };
assert.equal(api.pinBadge(plain), null);
assert.ok(!("pinned" in rows(api.jobCard(plain))));
"""
        subprocess.run(["node", "-e", script, str(PAGE), WHY], check=True)


class TestPinInTheJobRow(unittest.TestCase):
    def test_the_job_row_shows_the_badge_beside_the_submitter(self) -> None:
        self.assertIn('el("td", { class: "who" }, nameToken(j.who), nameToken(j.team, { class: "jteam" }), pinBadge(j), jobWorkerBadge(j))',
                      PAGE.read_text(encoding="utf-8"))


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


class TestPinThatCosts(_PinCase):
    """The coordinator has 1 core, mac2 8: of two 1-core shards pinned to the coordinator one waits
    for its core while mac2 has room."""

    def costs(self) -> list[dict]:
        return [m for m in self.store.recent_messages(limit=100) if m["kind"] == "queue-pin-cost"]

    def two_pinned(self) -> None:
        self.store.create_topic("default")
        self.store.join_session(session_id="h", agent="Hector", topics=["default"], status="testing")
        self.store.join_session(session_id="m", agent="Mira", topics=["default"], role="manager", status="managing")
        self.submit_pinned("j", NO_BUILD_JOB, self.c.coordinator)

    def test_one_mail_per_job_to_submitter_and_manager(self) -> None:
        self.two_pinned()
        with mock.patch("dasteam.queue.dispatcher.PIN_COST_S", 0.0):
            self.c.tick()
            self.c.tick()
            self.disp._pin_mailed = None  # as after a restart
            self.c.tick()
        [mail] = self.costs()
        self.assertEqual((mail["sender"], sorted(mail["to"])), (f"queue.{QUEUE}", ["Hector", "Mira"]))
        for words in (f"pinned to {self.c.coordinator}: {WHY}", "mac2 had room", "`queue unpin j`"):
            self.assertIn(words, mail["body"])
        [event] = self.events("pin_cost")
        self.assertEqual((event["job"], event["room"]), ("j", "mac2"))
        self.assertEqual(self.store.get_job("j")["manifest"]["pin"]["host"], self.c.coordinator)

    def test_not_before_ten_minutes(self) -> None:
        self.two_pinned()
        self.c.tick()
        self.c.tick()
        self.assertEqual(self.costs(), [])
        self.assertEqual(list(self.disp._pin_room["j"]), ["mac2"])

    def test_room_must_hold_in_every_tick(self) -> None:
        self.two_pinned()
        jobs = {"j": self.store.get_job("j")}
        note = self.disp._note_pin_waits
        note(jobs, {"j": (["t2"], ["mac2"])}, 0.0)
        note(jobs, {"j": (["t2"], [])}, 300.0)  # no room in one tick: the room's time starts again
        note(jobs, {"j": (["t2"], ["mac2"])}, 310.0)
        note(jobs, {"j": (["t2"], ["mac2"])}, 900.0)
        self.assertEqual(self.costs(), [])
        note(jobs, {"j": (["t2"], ["mac2"])}, 910.0)
        self.assertIn("has waited 15 min", self.costs()[0]["body"])

    def test_the_shards_wait_must_be_unbroken(self) -> None:
        self.two_pinned()
        jobs = {"j": self.store.get_job("j")}
        note = self.disp._note_pin_waits
        note(jobs, {"j": (["t1"], ["mac2"])}, 0.0)
        note(jobs, {"j": (["t2"], ["mac2"])}, 500.0)  # t1 started; t2 has waited from here
        note(jobs, {"j": (["t2"], ["mac2"])}, 1000.0)
        self.assertEqual(self.costs(), [])

    def test_no_mail_when_the_other_host_has_no_room(self) -> None:
        self.worker.avail_room_gib = 0.0
        self.worker.tick()
        self.two_pinned()
        with mock.patch("dasteam.queue.dispatcher.PIN_COST_S", 0.0):
            self.c.tick()
            self.c.tick()
        self.assertEqual((self.costs(), self.disp._pin_room["j"]), ([], {}))

    def test_unpin_takes_the_pin_off(self) -> None:
        self.two_pinned()
        self.c.tick()
        with self.assertRaisesRegex(UsageError, "unpins job j"):
            self.store.remove_job_pin(job_id="j", by="Priam")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli(["--home", str(self.root / "home"), "unpin", "j", "--who", "Mira"]), 0)
        self.assertEqual(out.getvalue(), f"j is no longer pinned to {self.c.coordinator}\n")
        self.assertNotIn("pin", self.store.get_job("j")["manifest"])
        self.assertEqual(self.events("pin_removed")[0]["by"], "Mira")
        self.c.tick()
        self.worker.tick()
        self.assertEqual(self.worker.started, ["t2"])


class TestPinTeamsConfig(unittest.TestCase):
    def test_pin_teams_is_a_list_of_team_names(self) -> None:
        self.assertEqual(QueueConfig().pin_teams, [])
        self.assertEqual(_merge_queue_cfg("q", {"pin_teams": ["a", "b"]}).pin_teams, ["a", "b"])
        for bad in ("a", ["a", ""], [1]):
            with self.assertRaisesRegex(ValueError, "queues.q.pin_teams must be a list of team names"):
                _merge_queue_cfg("q", {"pin_teams": bad})


if __name__ == "__main__":
    unittest.main()
