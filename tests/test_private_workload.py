import copy
import importlib.util
import unittest
import warnings

HAVE_TORCH = importlib.util.find_spec('torch') is not None
if HAVE_TORCH:
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        from dasteam.train.private_workload import example_from_pair, evaluate, split_examples


def pair(start=10, completed=11, private=.5, identity='workload:v1:a'):
    return {'start': {'t': start, 'job': 'j', 'shard': 's', 'tokens': ['lean', 'build'],
                      'key_family': 'profile:smoke/fixtures/development-compiled',
                      'key_workload': identity, 'workload': {'items': ['fixture-a']},
                      'typical_gib': 1, 'bound_gib': 3, 'need_cores': 1, 'expected_s': 5,
                      'est': {'checkout': '/tree', 'mapped': 2, 'bound': .8, 'combined_bound': 3,
                              'raw': [1] * 8}, 'shadow': {'raw': [999] * 8}},
            'series': {'t': completed, 'wall_s': 1, 'state': 'done', 'exit': 0,
                       'memory_v1': {'private_peak_gib': private, 'source': 'rss_adjusted'},
                       'series': {'mem_gib': [.4], 'cpu_cores': [.2], 'interval_s': 1}},
            'end': {'t': completed, 'state': 'done', 'exit': 0, 'oom_killed': False}}


@unittest.skipUnless(HAVE_TORCH, 'the offline trainer requires optional PyTorch')
class PrivateWorkloadTests(unittest.TestCase):
    def test_private_target_identity_and_no_neighbour_or_prediction_feature(self):
        row = pair()
        a = example_from_pair(row)
        bdata = copy.deepcopy(row)
        bdata['start']['est']['raw'] = [900] * 8
        bdata['start']['shadow']['raw'] = [200] * 8
        b = example_from_pair(bdata)
        self.assertEqual(a.record, b.record)
        self.assertEqual(a.record.peak_gib, .5)
        self.assertEqual(a.record.neighbours, ())
        self.assertIn('workload:v1:a', a.record.tokens)
        self.assertIn('legacy:lean', a.record.tokens)
        self.assertIsNone(a.record.workload_context)
        self.assertEqual(a.kind, 'fixture')
        self.assertEqual(example_from_pair(row, local_name='host-a').record.machine, 'host-a')

    def test_legacy_tokens_cannot_be_parsed_as_workload_quantities(self):
        rows = [pair(1, 2), pair(2, 3), pair(20, 21)]
        rows[0]['start']['tokens'] = ['quantity-value:not-json']
        report, _ = evaluate(rows, 10, epochs=1, batch_size=2)
        self.assertEqual(report['train_rows'], 2)

    def test_missing_private_or_censored_is_excluded(self):
        row = pair()
        row['series']['memory_v1'] = {}
        self.assertIsNone(example_from_pair(row))
        row = pair()
        row['end']['oom_killed'] = True
        self.assertIsNone(example_from_pair(row))
        row = pair()
        row['end']['state'] = 'cancelled'
        self.assertIsNone(example_from_pair(row))
        row = pair()
        row['end']['exit'] = 124
        self.assertIsNone(example_from_pair(row))

    def test_cutoff_excludes_runs_finishing_after_it(self):
        rows = [example_from_pair(pair(8, 9)), example_from_pair(pair(9, 11)),
                example_from_pair(pair(10, 12))]
        train, held = split_examples(rows, 10)
        self.assertEqual([x.record.start for x in train], [8])
        self.assertEqual([x.record.start for x in held], [10])

    def test_heldout_comparison_uses_private_target_and_stage2_cap(self):
        rows = [pair(1, 2, .5), pair(2, 3, .7), pair(20, 21, .9)]
        report, result = evaluate(rows, 10, epochs=1, batch_size=2)
        self.assertEqual((report['train_rows'], report['holdout_rows'], report['comparable_rows']), (2, 1, 1))
        self.assertEqual(result[0]['training_rows_for_identity'], 2)
        self.assertLessEqual(result[0]['model_bound_gib'], 3)
        self.assertEqual(result[0]['history_bound_gib'], .8)
        history = next(x for x in report['table'] if x['method'] == 'history')
        self.assertEqual(history['exceedances'], 1)

    def test_heldout_target_does_not_influence_model_training(self):
        rows = [pair(1, 2, .5), pair(2, 3, .7), pair(20, 21, .9)]
        _, first = evaluate(rows, 10, epochs=1, batch_size=2)
        changed = copy.deepcopy(rows)
        changed[-1]['series']['memory_v1']['private_peak_gib'] = 90
        _, second = evaluate(changed, 10, epochs=1, batch_size=2)
        self.assertEqual(first[0]['model_bound_gib'], second[0]['model_bound_gib'])

    def test_sensitivity_filters_only_training_sources(self):
        conservative = pair(2, 3, .7)
        conservative['series']['memory_v1']['source'] = 'rss_conservative'
        held = pair(20, 21, .9)
        held['series']['memory_v1']['source'] = 'rss_conservative'
        report, rows = evaluate([pair(1, 2, .5), conservative, held], 10,
                                epochs=1, batch_size=2, adjusted_train_only=True)
        self.assertEqual((report['train_rows'], report['holdout_rows']), (1, 1))
        self.assertEqual(report['excluded_training_sources'], {'rss_conservative': 1})
        self.assertEqual(rows[0]['source'], 'rss_conservative')

    def test_noop_filter_only_excludes_confirmed_successful_training_builds(self):
        noop = pair(2, 3, .7)
        noop['series'].update(kind='build', work_done=False)
        held = pair(20, 21, .9)
        held['series'].update(kind='build', work_done=False)
        report, rows = evaluate([pair(1, 2, .5), noop, held], 10, epochs=1,
                                batch_size=2, exclude_noop_builds=True)
        self.assertEqual((report['train_rows'], report['holdout_rows']), (1, 1))
        self.assertEqual(report['excluded_noop_builds'], 1)
        self.assertEqual(len(rows), 1)
