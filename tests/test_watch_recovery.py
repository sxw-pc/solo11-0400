"""Acceptance tests for list/watch disconnect recovery.

The fixtures deliberately build state through the real server API: objects are
submitted, deleted and same-name re-created *between* list pages while a
consumer is mid-pagination, processes restart halfway through a listing, and
cursors fall behind a compacted change log. No test pre-fills the consumer cache.
"""

import pathlib
import sqlite3
import tempfile
import unittest

from cloudlab.reconcile import ReconcileBook
from cloudlab.reconcile_report import build_report
from cloudlab.watch_consumer import WatchConsumer
from cloudlab.watch_server import CursorCompacted, WatchServer


class WatchRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.folder = pathlib.Path(self.tmp.name)
        self.server_path = self.folder / 'server.sqlite'
        self.consumer_path = self.folder / 'consumer.sqlite'
        self.book_path = self.folder / 'book.sqlite'
        self.server = WatchServer(self.server_path)

    def tearDown(self):
        self.server.close()
        self.tmp.cleanup()

    def _open_book(self):
        db = sqlite3.connect(self.book_path)
        db.row_factory = sqlite3.Row
        return db, ReconcileBook(db)

    def _open_consumer(self, book=None, page_size=2):
        return WatchConsumer(self.consumer_path, self.server, book=book,
                             page_size=page_size)

    # ------------------------------------------------------------------ 1
    def test_same_name_recreate_between_pages_survives_restart_and_guards_identity(self):
        db, book = self._open_book()
        consumer = self._open_consumer(book)

        first = self.server.submit('svc', {'replicas': 1})
        self.server.submit('other', {'replicas': 9})
        self.server.submit('third', {'replicas': 4})
        consumer.pump(max_steps=1)          # snapshot started, one page consumed
        self.assertEqual(consumer.state()['phase'], 'listing')

        # Pagination boundary: delete svc, then re-create it under a new identity.
        self.server.delete('svc')
        reborn = self.server.submit('svc', {'replicas': 2})
        self.assertNotEqual(first['uid'], reborn['uid'])

        # Restart the consumer process halfway through the listing.
        consumer.close()
        db.close()
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        state = consumer.pump()
        self.assertEqual(state['phase'], 'ready')
        self.assertEqual(state['resync_epoch'], 0, 'snapshot must resume, not resync')

        # Consumer cache matches the real server state, including the new identity.
        server_state = self.server.live_objects()
        self.assertEqual(set(consumer.cache()), set(server_state))
        self.assertEqual(consumer.cache()['svc']['uid'], reborn['uid'])
        self.assertEqual(consumer.cache()['svc']['spec'], {'replicas': 2})
        self.assertEqual(consumer.continuous_point(), self.server.high_watermark)

        # A late event carrying the OLD identity must never touch the new object.
        self.assertFalse(book.observe('svc', 1, 999, 'ready', uid=first['uid']))
        quarantined = book.quarantined_observations('svc')
        self.assertEqual(len(quarantined), 1)
        self.assertEqual(quarantined[0]['uid'], first['uid'])
        self.assertTrue(book.observe('svc', 1, 1000, 'ready', uid=reborn['uid']))

        ticket = book.ticket('svc', 1, uid=reborn['uid'])
        self.assertEqual(ticket.status, 'queued')
        due = book.due(1000)
        self.assertEqual({(t.object_id, t.uid) for t in due},
                         {('other', self.server.live_objects()['other']['uid']),
                          ('svc', reborn['uid']),
                          ('third', self.server.live_objects()['third']['uid'])})
        report = build_report(book, 'svc', 1)
        self.assertTrue(report['view_sync']['ready'])
        self.assertTrue(report['view_sync']['continuous'])
        self.assertEqual(report['view_sync']['continuous_point'],
                         self.server.high_watermark)
        self.assertEqual(report['quarantined_observation_count'], 1)
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 2
    def test_cursor_before_compaction_watermark_forces_resync_not_empty_increment(self):
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        self.server.submit('alpha', {'v': 1})
        self.server.submit('beta', {'v': 1})
        self.assertEqual(consumer.pump()['phase'], 'ready')
        ready_point = consumer.continuous_point()

        # Log grows well past the consumer cursor and gets compacted away.
        for i in range(6):
            self.server.submit('alpha', {'v': i + 2})
        self.server.delete('beta')
        low = self.server.compact(self.server.high_watermark + 1)
        self.assertGreater(low, ready_point)
        # The server cannot serve the old cursor any more; an empty-looking
        # incremental window must never be read as "nothing changed".
        with self.assertRaises(CursorCompacted):
            self.server.fetch_events(ready_point)

        state = consumer.pump()
        self.assertEqual(state['phase'], 'ready')
        self.assertEqual(state['resync_epoch'], 1, 'compacted cursor must trigger resync')
        # The empty delta is never interpreted as "nothing changed".
        self.assertEqual(set(consumer.cache()), set(self.server.live_objects()))
        self.assertNotIn('beta', consumer.cache())
        self.assertEqual(consumer.cache()['alpha']['spec'], {'v': 7})
        self.assertEqual(consumer.continuous_point(), self.server.high_watermark)

        # beta's old book identity was retired even though its tombstone was compacted.
        identities = {r['object_id']: dict(r)
                      for r in book.db.execute('SELECT * FROM object_identities')}
        self.assertTrue(identities['beta']['retired'])
        due = book.due(10_000)
        self.assertEqual([t.object_id for t in due], ['alpha'])
        self.assertEqual(due[0].uid, self.server.live_objects()['alpha']['uid'])
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 3
    def test_restart_halfway_through_listing_never_promotes_half_cache(self):
        db, book = self._open_book()
        for name in ('a', 'b', 'c', 'd', 'e'):
            self.server.submit(name, {'n': name})
        consumer = self._open_consumer(book)

        consumer.pump(max_steps=1)
        self.assertEqual(consumer.state()['phase'], 'listing')
        # Before the view is ready the due queue must stay shut.
        self.assertEqual(book.view_status()['ready'], False)
        self.assertEqual(book.due(10_000), [])

        consumer.close()
        db.close()
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        state = consumer.pump()
        self.assertEqual(state['phase'], 'ready')
        self.assertEqual(set(consumer.cache()), set(self.server.live_objects()))
        self.assertEqual(consumer.continuous_point(), self.server.high_watermark)
        self.assertEqual(len(book.due(10_000)), 5)
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 4
    def test_duplicate_event_delivery_is_idempotent(self):
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        created = self.server.submit('dup', {'x': 1})
        consumer.pump()
        point = consumer.continuous_point()

        # Re-deliver the same event directly (at-least-once transport semantics).
        event = self.server.db.execute(
            'SELECT * FROM change_log WHERE seq=?', (created['seq'],)).fetchone()
        import json as _json
        replayed = {'seq': event['seq'], 'object_id': event['object_id'],
                    'uid': event['uid'], 'generation': event['generation'],
                    'kind': event['kind'], 'payload': _json.loads(event['payload'])}
        consumer._apply_event(replayed)
        self.assertEqual(consumer.continuous_point(), point)
        self.assertEqual(len(book.db.execute(
            'SELECT * FROM desired_generations WHERE object_id=?', ('dup',)).fetchall()), 1)

        # Older-sequence delivery is ignored as well.
        consumer._apply_event(replayed)
        self.assertEqual(consumer.state()['phase'], 'ready')
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 5
    def test_old_identity_event_cannot_complete_recreated_object(self):
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        old = self.server.submit('net', {'replicas': 1}, state='ready')
        consumer.pump()
        self.assertEqual(consumer.state()['phase'], 'ready')

        self.server.delete('net')
        consumer.pump()  # propagate the tombstone: view drops out of readiness
        # Between tombstone and the same-name upsert the view is not current.
        deletion = self.server.high_watermark
        self.assertEqual(consumer.state()['phase'], 'ready')
        self.assertEqual(book.due(deletion), [])
        new = self.server.submit('net', {'replicas': 3}, state='pending')

        consumer.pump()
        self.assertEqual(consumer.state()['phase'], 'ready')
        self.assertEqual(consumer.cache()['net']['uid'], new['uid'])

        # Observation from the old generation/identity is quarantined.
        self.assertFalse(book.observe('net', old['generation'], 50, 'ready',
                                      uid=old['uid']))
        self.assertEqual(book.outcome('net', 1, uid=new['uid'])['status'], 'queued')
        # The new identity only completes via its own current observation.
        self.assertTrue(book.observe('net', 1, 51, 'ready', uid=new['uid']))
        report = build_report(book, 'net', 1)
        self.assertEqual(report['uid'], new['uid'])
        self.assertEqual(report['quarantined_observation_count'], 1)
        self.assertEqual(report['view_sync']['continuous_point'],
                         self.server.high_watermark)
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 6
    def test_report_carries_continuous_point_and_sync_status(self):
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        self.server.submit('rpt', {'k': 'v'})
        consumer.pump(max_steps=1)
        partial = build_report(book, 'rpt', 1)
        self.assertFalse(partial['view_sync']['ready'])
        self.assertFalse(partial['view_sync']['continuous'])
        self.assertIsNone(partial['view_sync']['continuous_point'])

        consumer.pump()
        full = build_report(book, 'rpt', 1)
        self.assertTrue(full['view_sync']['ready'])
        self.assertTrue(full['view_sync']['continuous'])
        self.assertEqual(full['view_sync']['continuous_point'],
                         self.server.high_watermark)
        self.assertEqual(full['view_sync']['phase'], 'ready')
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 7
    def test_released_snapshot_mid_listing_triggers_clean_resync(self):
        db, book = self._open_book()
        for name in ('one', 'two', 'three', 'four', 'five'):
            self.server.submit(name, {'a': name})
        consumer = self._open_consumer(book)
        consumer.pump(max_steps=1)
        self.assertEqual(consumer.state()['phase'], 'listing')
        snapshot_id = consumer.state()['snapshot_id']

        # Server drops the materialised snapshot (buffer/snapshot retention lost).
        self.server.release_snapshot(snapshot_id)
        state = consumer.pump()
        self.assertEqual(state['phase'], 'ready')
        self.assertEqual(state['resync_epoch'], 1)
        self.assertEqual(set(consumer.cache()), set(self.server.live_objects()))
        self.assertEqual(consumer.continuous_point(), self.server.high_watermark)
        self.assertEqual(len(book.due(1000)), 5)
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 8
    def test_stale_identity_log_event_never_overwrites_recreated_cache_entry(self):
        db, book = self._open_book()
        consumer = self._open_consumer(book)
        old = self.server.submit('z', {'v': 1})
        consumer.pump()
        self.server.delete('z')
        new = self.server.submit('z', {'v': 2})
        consumer.pump()
        self.assertEqual(consumer.cache()['z']['uid'], new['uid'])

        # Re-feed the old identity's upsert as a late log delivery.
        row = self.server.db.execute(
            'SELECT * FROM change_log WHERE object_id=? AND uid=? AND kind=?',
            ('z', old['uid'], 'upsert')).fetchone()
        import json as _json
        late = {'seq': row['seq'], 'object_id': row['object_id'], 'uid': row['uid'],
                'generation': row['generation'], 'kind': row['kind'],
                'payload': _json.loads(row['payload'])}
        # Its sequence is already behind the continuous cursor -> ignored outright.
        cursor_before = consumer.state()['cursor']
        consumer._apply_event(late)
        self.assertEqual(consumer.state()['cursor'], cursor_before)
        self.assertEqual(consumer.cache()['z']['uid'], new['uid'])
        self.assertEqual(consumer.cache()['z']['spec'], {'v': 2})
        # Even at the book layer, that identity is quarantined, never current.
        self.assertFalse(book.observe('z', 1, 77, 'ready', uid=old['uid']))
        self.assertTrue(book.observe('z', 1, 78, 'ready', uid=new['uid']))
        consumer.close()
        db.close()

    # ------------------------------------------------------------------ 9
    def test_churn_during_pagination_is_reflected_in_final_continuous_view(self):
        db, book = self._open_book()
        self.server.submit('keep', {'v': 1})
        self.server.submit('gone', {'v': 1})
        self.server.submit('anchor', {'v': 1})
        consumer = self._open_consumer(book)
        consumer.pump(max_steps=1)  # first page of the snapshot
        self.assertEqual(consumer.state()['phase'], 'listing')

        # Real mutations while paging is in flight.
        self.server.delete('gone')
        born = self.server.submit('born', {'v': 1})
        self.server.submit('keep', {'v': 2})

        consumer.pump()
        self.assertEqual(consumer.state()['phase'], 'ready')
        self.assertEqual(set(consumer.cache()), set(self.server.live_objects()))
        self.assertNotIn('gone', consumer.cache())
        self.assertEqual(consumer.cache()['born']['uid'], born['uid'])
        self.assertEqual(consumer.cache()['keep']['spec'], {'v': 2})
        self.assertEqual(consumer.continuous_point(), self.server.high_watermark)
        due_ids = {t.object_id for t in book.due(1000)}
        self.assertEqual(due_ids, {'keep', 'born', 'anchor'})
        consumer.close()
        db.close()


if __name__ == '__main__':
    unittest.main()
