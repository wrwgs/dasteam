from types import SimpleNamespace
from unittest import mock

from dasteam.platform.containment import PosixPgidBackend
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue import scheduler
from dasteam.queue.worker import worker_cmd_key, worker_state_key
from test_persistent_reservation import PersistentReservationTests


class PersistentDispatcherTests(PersistentReservationTests):
    def test_revoked_target_selected_remotely_runs_without_reservation(self):
        self.qcfg.persistent_lake_targets = []
        state = self.store.get_queue_meta('default', worker_state_key('remote'))
        state.update({'tree_file_limit': True, 'cpu_budget': 16, 'avail_room_gib': 30,
                      'accepts': ['task'], 'units': {}, 'receipts': {}})
        self.store.set_queue_meta('default', worker_state_key('remote'), state)
        disp = Dispatcher(self.store, self.cfg, queue_name='default', containment=PosixPgidBackend())
        metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
        disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
        original_plan = scheduler.plan

        def choose_remote(**kwargs):
            kwargs['jobs'] = [{**j, 'host': j.get('host') or 'remote'} for j in kwargs['jobs']]
            return original_plan(**kwargs)

        disp._acquire_lock()
        try:
            with mock.patch('dasteam.queue.dispatcher.plan', side_effect=choose_remote):
                disp.tick()
        finally:
            disp._release_lock()
        command = self.store.get_queue_meta('default', worker_cmd_key('remote'))
        self.assertIsNone(self.store.get_persistent_reservation(job_id='j'))
        run, = command['run'].values()
        self.assertNotIn('persistent_tree', run)

    def test_approved_lease_does_not_start_after_target_revoked(self):
        record = self.claim()
        self.state('remote', 'host-a', 'boot-a', {record['token']: self.receipt(record)})
        self.assertIsNotNone(self.store.acknowledge_persistent_reservation(job_id='j'))
        state = self.store.get_queue_meta('default', worker_state_key('remote'))
        state.update({'tree_file_limit': True, 'cpu_budget': 16, 'avail_room_gib': 30})
        self.store.set_queue_meta('default', worker_state_key('remote'), state)
        self.qcfg.persistent_lake_targets = []
        disp = Dispatcher(self.store, self.cfg, queue_name='default', containment=PosixPgidBackend())
        metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
        disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
        disp._acquire_lock()
        try:
            disp.tick()
        finally:
            disp._release_lock()
        self.assertIsNone(self.store.get_job('j')['host'])
        self.assertFalse((self.store.get_queue_meta('default', worker_cmd_key('remote')) or {}).get('run'))

    def test_removed_approval_does_not_force_persistent_placement(self):
        self.qcfg.persistent_lake_targets = []
        state = self.store.get_queue_meta('default', worker_state_key('remote'))
        state.update({'tree_file_limit': True, 'cpu_budget': 16, 'avail_room_gib': 30})
        self.store.set_queue_meta('default', worker_state_key('remote'), state)
        disp = Dispatcher(self.store, self.cfg, queue_name='default', containment=PosixPgidBackend())
        metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
        disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
        observed = []

        def plan_without_start(**kwargs):
            observed.extend(kwargs['jobs'])
            return scheduler.PlanResult()

        disp._acquire_lock()
        try:
            with mock.patch('dasteam.queue.dispatcher.plan', side_effect=plan_without_start):
                disp.tick()
        finally:
            disp._release_lock()
        job, = [job for job in observed if job['id'] == 'j']
        self.assertNotIn('_persistent_workers', job)

    def test_offline_leased_job_moves_home_and_abandons_reservation(self):
        record = self.claim()
        self.state('remote', 'host-a', 'boot-a', {record['token']: self.receipt(record)})
        self.assertIsNotNone(self.store.acknowledge_persistent_reservation(job_id='j'))
        self.store.update_job_state(job_id='j', state='running', host='remote')
        self.store.delete_queue_meta('default', worker_state_key('remote'))
        disp = Dispatcher(self.store, self.cfg, queue_name='default', containment=PosixPgidBackend())
        metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
        disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
        disp._acquire_lock()
        try:
            disp.tick()
        finally:
            disp._release_lock()
        job = self.store.get_job('j')
        self.assertEqual(job['host'], scheduler.LOCAL_HOST)
        self.assertFalse(job['cancel_requested'])
        self.assertIsNone(self.store.get_persistent_reservation(job_id='j'))

    def test_dispatch_waits_for_lease_and_binds_same_worker(self):
        self.state('remote', 'host-a', 'boot-a')
        state = self.store.get_queue_meta('default', worker_state_key('remote'))
        state.update({'tree_file_limit': True, 'cpu_budget': 16, 'avail_room_gib': 30,
                      'accepts': ['task'], 'units': {}, 'receipts': {}})
        self.store.set_queue_meta('default', worker_state_key('remote'), state)
        disp = Dispatcher(self.store, self.cfg, queue_name='default', containment=PosixPgidBackend())
        metrics = HostMetrics(16, 16.0, 0.0, 100.0, 0, 78.0, 48.0, 30.0, 10.0, 1.0, 0.0, 'normal', 'b1', False)
        disp.sampler = SimpleNamespace(sample=lambda interval_s=0.0: metrics)
        original_plan = scheduler.plan

        def remote_plan(**kwargs):
            for worker in kwargs['workers']:
                if worker.is_local:
                    worker.backpressure = 'reclaim'
            return original_plan(**kwargs)

        disp._acquire_lock()
        try:
            with (mock.patch('dasteam.queue.dispatcher.plan', side_effect=remote_plan),
                  mock.patch.object(disp.events, 'event', wraps=disp.events.event) as events):
                disp.tick()
                command = self.store.get_queue_meta('default', worker_cmd_key('remote'))
                record = self.store.get_persistent_reservation(job_id='j')
                self.assertIsNotNone(record)
                self.assertEqual(record['placement']['host'], 'remote')
                self.assertFalse(any(call.args[0] == 'job_placed' for call in events.call_args_list))
                self.assertEqual(set(command['persistent_reserve']), {record['token']})
                self.assertFalse(command['run'])
                self.assertIsNone(self.store.get_job('j')['host'])
                state['persistent_reservations'] = {record['token']: self.receipt(record)}
                self.store.set_queue_meta('default', worker_state_key('remote'), state)
                disp.tick()
                command = self.store.get_queue_meta('default', worker_cmd_key('remote'))
                self.assertEqual(self.store.get_job('j')['host'], 'remote')
                run, = command['run'].values()
                self.assertEqual(run['persistent_tree']['lease_token'], record['token'])
                self.assertEqual(run['persistent_tree']['generation'], 'a' * 32)
                self.assertEqual(run['frozen_snapshot'], record['snapshot'])
                self.assertEqual(run['frozen_source_tree'], 'b' * 40)
                frozen = [call for call in events.call_args_list if call.kwargs.get('action') == 'source_frozen']
                self.assertEqual(len(frozen), 1)
                self.assertEqual(frozen[0].kwargs['source_tree'], 'b' * 40)
                placed = [call for call in events.call_args_list if call.args[0] == 'job_placed']
                self.assertEqual(len(placed), 1)
                self.assertEqual(placed[0].kwargs['host'], 'remote')
                self.assertEqual(placed[0].kwargs['placement_decided_at'], record['placement']['decided_at'])
                self.assertGreaterEqual(placed[0].kwargs['reservation_wait_s'], 0)
        finally:
            disp._release_lock()
