# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A job's checkout and build keys are taken once per job in a plan (`scheduler.job_keys`): each
walks the job's manifest, so taking them per shard costs a job of n shards n*n per tick. And a
server that holds a build's outputs as another job's build of the same key (a row `via` `key`) is
a source a fetch may take them from: one build per key is the point (docs/scheduling.md, "Archive
transfer")."""

from __future__ import annotations

import unittest
from unittest import mock

from dasteam.config import QueueConfig
from dasteam.queue import scheduler
from dasteam.queue.dispatcher import Dispatcher

from test_shard_placement import _job, _plan, _spec, _view
from cluster import COORDINATOR


class TestOncePerJob(unittest.TestCase):
    def test_a_plan_takes_a_jobs_checkout_key_once(self) -> None:
        job = _job("j", [_spec(f"T{i}") for i in range(40)])
        with mock.patch.object(scheduler, "checkout_key", wraps=scheduler.checkout_key) as ck:
            res = _plan([job], [_view(COORDINATOR, 64.0)])
        self.assertEqual(len(res.starts) + len(res.blocked_reasons), 40)
        self.assertEqual(ck.call_count, 1)


class TestFetchFromAKeyedServer(unittest.TestCase):
    def test_a_build_done_by_key_on_a_server_is_fetched_from_there(self) -> None:
        job = {"id": "j", "shards": [{"shard_id": "B", "state": "done"}],
               "build_hosts": [{"build_id": "B", "host": "allegro", "state": "done", "via": "key", "source": "t1"}]}
        fake = object.__new__(Dispatcher)
        fake.qcfg = QueueConfig(archive_transfer=True)
        online = {"allegro": {"archive": {"ssh": "allegro"}, "platform": "Linux-aarch64"},
                  "moderato": {"platform": "Linux-aarch64"}}
        fetch_from = Dispatcher._fetch_from(fake, [job], {}, online)
        self.assertEqual(fetch_from("j", "B", "moderato"), ("allegro", None))


class TestFetchOnlyBetweenLikePlatforms(unittest.TestCase):
    def test_a_fetch_is_offered_only_between_workers_of_the_same_platform(self) -> None:
        job = {"id": "j", "shards": [{"shard_id": "B", "state": "done"}],
               "build_hosts": [{"build_id": "B", "host": "allegro", "state": "done", "source": "t1"}]}
        fake = object.__new__(Dispatcher)
        fake.qcfg = QueueConfig(archive_transfer=True)
        allegro = {"archive": {"ssh": "allegro"}, "platform": "Linux-aarch64"}
        for mac, offered in [({"platform": "Linux-aarch64"}, ("allegro", None)),
                             ({"platform": "Darwin-arm64"}, None),
                             ({}, None)]:  # a worker that publishes none (older code) is like none
            with self.subTest(mac=mac):
                fetch_from = Dispatcher._fetch_from(fake, [job], {}, {"allegro": allegro, "mac": mac})
                self.assertEqual(fetch_from("j", "B", "mac"), offered)


if __name__ == "__main__":
    unittest.main()
