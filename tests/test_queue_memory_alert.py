# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Memory pressure alerts must survive monitor passes and ignore shard cap kills."""
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.queue.dispatcher import Dispatcher
from dasteam.store.db import LocalStore


class QueueMemoryAlertTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = load_config(home=Path(self.tmp.name), allow_unsafe_fs=True)
        self.cfg.monitor.update(queue_memory_topic="ops", queue_memory_to=["Operator", "Architect"],
                                disk_alert_gib=0)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("ops")
        self.store.join_session(session_id="operator", agent="Operator", topics=["ops"], role="manager")
        self.store.join_session(session_id="architect", agent="Architect", topics=["ops"], role="architect")
        self.dispatcher = Dispatcher.__new__(Dispatcher)
        self.dispatcher.store = self.store
        self.dispatcher.queue_name = "default"
        self.dispatcher.estimator = mock.Mock()
        self.monitor = TeamMonitor(self.store, self.cfg, mem_alert_gib=0, stall_s=0)

    def test_pressure_incident_is_delivered_once_with_details(self):
        event = {"ev": "preempt", "reason": "cgroup_floor", "t": 12.5,
                 "job": "job1", "shard": "build", "worker": "remote",
                 "bound_gib": 3.1, "mem_gib": 4.2}
        self.dispatcher._observe_live_event(event)
        self.monitor.check_once()
        self.monitor.check_once()
        alerts = [a for a in self.store.list_alerts() if a['kind'] == 'queue_memory']
        self.assertEqual(len(alerts), 1)
        for text in ('job1/build', 'remote', '3.1', '4.2'):
            self.assertIn(text, alerts[0]['detail'])
        mail = [m for m in self.store.recent_messages() if 'monitor:queue_memory' in m['subject']]
        self.assertEqual(len(mail), 1)
        self.assertEqual(set(mail[0]['to']), {'Operator', 'Architect'})
        self.assertEqual(mail[0]['kind'], 'block')

    def test_queue_oom_is_alerted_but_cap_kill_is_not(self):
        self.dispatcher._observe_live_event({'ev': 'end', 't': 20, 'job': 'j', 'shard': 's',
                                             'queue_oom': True, 'peak_gib': 1, 'bound_gib': 2})
        self.dispatcher._observe_live_event({'ev': 'end', 't': 21, 'job': 'j', 'shard': 'cap',
                                             'oom_killed': True, 'queue_oom': False, 'peak_gib': 24})
        self.dispatcher._observe_live_event({'ev': 'kill', 'reason': 'cap', 't': 22,
                                             'job': 'j', 'shard': 'cap'})
        pending = [a for a in self.store.list_alerts() if a['kind'] == 'queue_memory_event']
        self.assertEqual(len(pending), 1)
        self.assertIn('queue_oom', pending[0]['detail'])
