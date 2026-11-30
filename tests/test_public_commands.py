import json
import pathlib
import tempfile
import unittest
from cloudlab.reconcile_cli import run


EXAMPLES = pathlib.Path(__file__).resolve().parents[1] / 'examples'


class PublicCommandTests(unittest.TestCase):
    def case(self, index, kind):
        return json.loads((EXAMPLES / f'{index}-{kind}.json').read_text(encoding='utf-8'))

    def execute(self, command, case):
        with tempfile.TemporaryDirectory() as folder:
            return run(str(pathlib.Path(folder) / 'queue.sqlite'), case, command)

    def test_observation_version_is_reported(self):
        normal = self.execute('desired-generation', self.case(1, 'normal'))
        failed = self.execute('desired-generation', self.case(1, 'failure'))
        self.assertTrue(normal['trace'][1]['counts_for_latest'])
        self.assertFalse(failed['trace'][1]['counts_for_latest'])
        self.assertEqual(failed['evidence_report']['stale_observation_count'],1)

    def test_retry_budget_changes_terminal(self):
        self.assertEqual(self.execute('reconcile-retry', self.case(2, 'normal'))['outcome'],
                         'succeeded')
        self.assertEqual(self.execute('reconcile-retry', self.case(2, 'failure'))['outcome'],
                         'isolated')

    def test_replay_duplicate_effect_is_blocked(self):
        self.assertEqual(self.execute('terminal-accounting', self.case(3, 'normal'))['outcome'],
                         'succeeded')
        failure = self.execute('terminal-accounting', self.case(3, 'failure'))
        self.assertEqual(failure['outcome'], 'isolated')
        self.assertEqual(failure['trace'][-1]['outcome'], 'duplicate-effect-blocked')
        self.assertEqual(failure['evidence_report']['blocked_duplicate_replays'],['r1'])


if __name__ == '__main__':
    unittest.main()
