import pathlib
import sqlite3
import tempfile
import unittest
from cloudlab.reconcile import ReconcileBook, ReconcileError


class ReconcileLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = sqlite3.connect(str(pathlib.Path(self.tmp.name) / 'queue.sqlite'))
        self.db.row_factory = sqlite3.Row
        self.book = ReconcileBook(self.db)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_desired_generation_dedup_and_conflict(self):
        first = self.book.submit('alpha', 1, {'replicas': 2}, 10)
        same = self.book.submit('alpha', 1, {'replicas': 2}, 10)
        self.assertEqual(first, same)
        with self.assertRaises(ReconcileError):
            self.book.submit('alpha', 1, {'replicas': 3}, 10)

    def test_later_generation_supersedes_prior_ticket(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10)
        self.book.submit('alpha', 2, {'replicas': 3}, 11)
        self.assertEqual(self.book.ticket('alpha', 1).status, 'superseded')
        self.assertEqual([x.generation for x in self.book.due(11)], [2])

    def test_late_observation_cannot_complete_new_generation(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10)
        self.book.submit('alpha', 2, {'replicas': 3}, 11)
        self.assertFalse(self.book.observe('alpha', 1, 12, 'ready'))
        self.assertTrue(self.book.observe('alpha', 2, 13, 'ready'))

    def test_transient_retry_backoff_and_budget(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10, budget=2)
        first = self.book.attempt('alpha', 1, 10, 'transient', None)
        self.assertEqual((first.status, first.due_at), ('waiting', 12))
        with self.assertRaises(ReconcileError):
            self.book.attempt('alpha', 1, 11, 'transient', None)
        second = self.book.attempt('alpha', 1, 12, 'transient', None)
        self.assertEqual(second.status, 'isolated')
        self.assertEqual(self.book.outcome('alpha', 1)['reason'], 'retry budget exhausted')

    def test_success_requires_effect_confirmation(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10)
        with self.assertRaises(ReconcileError):
            self.book.attempt('alpha', 1, 10, None, 'effect-1', False)
        self.assertEqual(self.book.attempt('alpha', 1, 10, None, 'effect-1', True).status,
                         'succeeded')

    def test_isolated_replay_and_duplicate_effect_guard(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10)
        self.book.attempt('alpha', 1, 10, 'permanent', 'uncertain-effect')
        self.assertEqual(self.book.replay('alpha', 1, 'r1', 11, 'uncertain-effect', True),
                         'duplicate-effect-blocked')
        self.assertEqual(self.book.replay('alpha', 1, 'r2', 12, 'effect-2', True), 'recovered')
        self.assertEqual(self.book.outcome('alpha', 1)['status'], 'recovered')

    def test_permanent_error_does_not_retry(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10)
        self.assertEqual(self.book.attempt('alpha', 1, 10, 'permanent', None).status, 'isolated')
        self.assertEqual(self.book.due(100), [])

    def test_replay_cannot_reuse_uncertain_effect_from_older_generation(self):
        self.book.submit('alpha', 1, {'replicas': 2}, 10)
        self.book.attempt('alpha', 1, 10, 'permanent', 'effect-old')
        self.book.submit('alpha', 2, {'replicas': 3}, 11)
        self.book.attempt('alpha', 2, 11, 'permanent', None)
        self.assertEqual(self.book.replay('alpha', 2, 'r2', 12, 'effect-old', True),
                         'duplicate-effect-blocked')


if __name__ == '__main__':
    unittest.main()
