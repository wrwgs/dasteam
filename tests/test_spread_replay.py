import json
from pathlib import Path
import tempfile
import unittest

from scripts.replay_spread_evidence import preparation_costs


class SpreadReplayTests(unittest.TestCase):
    def test_restarted_event_is_deduplicated_and_conflict_is_unknown(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'events.jsonl'
            base = {'ev': 'tree_preparation', 'action': 'source_frozen', 'ok': True, 'job': 'j',
                    'snapshot': 's', 'duration_s': 2.5, 'snapshot_bytes': 100, 'source_bytes_copied': 40}
            different = {**base, 'job': 'ambiguous', 'duration_s': 3}
            events = [base, base, different, {**different, 'duration_s': 4},
                      {**base, 'job': 'ignored', 'duration_s': -1}, {**base, 'job': 'ignored', 'ok': False}]
            path.write_text('\n'.join(json.dumps(e) for e in events) + '\nnot json\n')
            costs = preparation_costs([path])
            self.assertEqual(costs['j'], {'snapshot': 's', 'snapshot_s': 2.5, 'snapshot_bytes': 100,
                                          'source_bytes_copied': 40})
            self.assertIsNone(costs['ambiguous'])
            self.assertNotIn('ignored', costs)


if __name__ == '__main__':
    unittest.main()
