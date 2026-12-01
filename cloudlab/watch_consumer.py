"""Persistent list/watch consumer driving a ReconcileBook.

State machine (every transition and every cursor is persisted, so a process
restart resumes exactly where it stopped):

* ``resync``  -> take a fixed server snapshot, load its pages into a *staging*
  cache. The live cache is never touched until the whole snapshot is in.
* ``listing`` -> drain remaining snapshot pages; a released/expired snapshot or
  a compacted cursor aborts into a fresh resync.
* ``tailing`` -> apply the change log continuously from ``snapshot_at + 1``.
  Events are applied strictly in sequence order; duplicate deliveries are
  idempotent; an event whose uid no longer matches the cached identity is
  discarded (it belongs to a retired incarnation).
* ``ready``   -> declared only after a tail fetch returns no new events, i.e.
  the cache reaches the server high watermark and corresponds to one continuous
  commit point. Any resync flips the view back to not-ready immediately, so a
  half cache can never be handed to ``ReconcileBook.due`` as a complete view.

A :class:`~cloudlab.watch_server.CursorCompacted` while tailing forces a full
resync: an empty incremental fetch must never be read as "nothing changed".
"""

import json
import sqlite3

from .watch_server import CursorCompacted, SnapshotExpired, WatchServer


class WatchConsumer:
    def __init__(self, path: str, server: WatchServer, book=None, page_size: int = 2):
        self.path = str(path)
        self.server = server
        self.book = book
        self.page_size = page_size
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS sync_meta (
          id INTEGER PRIMARY KEY CHECK (id=1),
          phase TEXT NOT NULL,
          cursor INTEGER NOT NULL,
          snapshot_id TEXT, snapshot_at INTEGER,
          next_offset INTEGER NOT NULL DEFAULT 0,
          resync_epoch INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS object_cache (
          object_id TEXT PRIMARY KEY, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          spec TEXT NOT NULL, state TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS staging_cache (
          object_id TEXT PRIMARY KEY, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          spec TEXT NOT NULL, state TEXT NOT NULL);
        """)
        row = self.db.execute('SELECT * FROM sync_meta WHERE id=1').fetchone()
        if row is None:
            self.db.execute('''INSERT INTO sync_meta
                (id,phase,cursor,snapshot_id,snapshot_at,next_offset,resync_epoch)
                VALUES (1,'resync',0,NULL,NULL,0,0)''')
            self.db.commit()
        if self.book is not None:
            self._declare_book_view()

    def close(self) -> None:
        self.db.close()

    # ------------------------------------------------------------------ state
    def state(self) -> dict:
        row = self.db.execute('SELECT * FROM sync_meta WHERE id=1').fetchone()
        return {'phase': row['phase'], 'cursor': row['cursor'],
                'snapshot_id': row['snapshot_id'], 'snapshot_at': row['snapshot_at'],
                'next_offset': row['next_offset'], 'resync_epoch': row['resync_epoch'],
                'ready': row['phase'] == 'ready'}

    def cache(self) -> dict:
        rows = self.db.execute('SELECT * FROM object_cache ORDER BY object_id').fetchall()
        return {r['object_id']: {'uid': r['uid'], 'generation': r['generation'],
                                 'spec': json.loads(r['spec']), 'state': r['state']}
                for r in rows}

    def continuous_point(self) -> int | None:
        """Log sequence the cache continuously reflects; None while not ready."""
        row = self.db.execute('SELECT * FROM sync_meta WHERE id=1').fetchone()
        return row['cursor'] if row['phase'] == 'ready' else None

    def due(self, now: int) -> list:
        if self.book is None:
            raise ValueError('consumer has no reconcile book attached')
        return self.book.due(now)

    def _set_meta(self, **fields) -> None:
        assignments = ', '.join(f'{k}=?' for k in fields)
        values = list(fields.values()) + [1]
        self.db.execute(f'UPDATE sync_meta SET {assignments} WHERE id=?', values)

    def _declare_book_view(self) -> None:
        s = self.state()
        self.book.declare_view(
            ready=s['phase'] == 'ready',
            continuous_point=s['cursor'] if s['phase'] == 'ready' else None,
            status=s['phase'], low_watermark=self.server.low_watermark)

    # ------------------------------------------------------------------ resync
    def _begin_resync(self) -> None:
        epoch = self.db.execute(
            'SELECT resync_epoch AS e FROM sync_meta WHERE id=1').fetchone()['e'] + 1
        with self.db:
            self.db.execute('DELETE FROM staging_cache')
            self._set_meta(phase='resync', snapshot_id=None, snapshot_at=None,
                           next_offset=0, resync_epoch=epoch)
        if self.book is not None:
            self._declare_book_view()

    def _start_snapshot(self) -> None:
        snap = self.server.start_listing()
        with self.db:
            self._set_meta(phase='listing', snapshot_id=snap['snapshot_id'],
                           snapshot_at=snap['snapshot_at'], next_offset=0)

    # ------------------------------------------------------------- event apply
    def _apply_event(self, event: dict) -> None:
        """Apply one log event. Idempotent on seq; identity guarded on uid."""
        meta = self.db.execute('SELECT * FROM sync_meta WHERE id=1').fetchone()
        cursor, phase = meta['cursor'], meta['phase']
        if event['seq'] <= cursor:
            return  # duplicate / already-applied delivery
        if event['seq'] != cursor + 1:
            raise RuntimeError(
                f"non-contiguous event {event['seq']} after cursor {cursor}")
        oid, uid = event['object_id'], event['uid']
        cached = self.db.execute(
            'SELECT * FROM object_cache WHERE object_id=?', (oid,)).fetchone()
        if cached is not None and cached['uid'] != uid:
            if event['kind'] == 'tombstone':
                # Late tombstone of a retired identity: the new object stays put.
                pass
            else:
                # Stale event from an old same-name incarnation; never overwrite.
                pass
            with self.db:
                self._set_meta(cursor=event['seq'])
            self._drop_readiness(phase)
            return
        with self.db:
            if event['kind'] == 'tombstone':
                self.db.execute('DELETE FROM object_cache WHERE object_id=? AND uid=?', (oid, uid))
                if self.book is not None:
                    self.book.retire(oid, uid, event['seq'])
            else:
                payload = event['payload']
                if cached is not None and event['generation'] < cached['generation']:
                    pass  # superseded delivery for the same identity
                else:
                    self.db.execute('''INSERT INTO object_cache VALUES (?,?,?,?,?)
                        ON CONFLICT(object_id) DO UPDATE SET uid=excluded.uid,
                            generation=excluded.generation, spec=excluded.spec,
                            state=excluded.state''',
                                    (oid, uid, event['generation'],
                                     json.dumps(payload['spec'], sort_keys=True),
                                     payload['state']))
                    if self.book is not None:
                        self.book.submit(oid, event['generation'], payload['spec'],
                                         event['seq'], uid=uid)
                        self.book.observe(oid, event['generation'], event['seq'],
                                          payload['state'], uid=uid)
            self._set_meta(cursor=event['seq'])
        self._drop_readiness(phase)

    def _drop_readiness(self, previous_phase: str) -> None:
        """Any applied change invalidates a previously announced continuous view."""
        if previous_phase == 'ready':
            with self.db:
                self._set_meta(phase='tailing')
            if self.book is not None:
                self._declare_book_view()

    # --------------------------------------------------------------- progress
    def pump(self, max_steps: int = 1000) -> dict:
        """Advance the state machine until ready or ``max_steps`` work units run."""
        steps = 0
        while steps < max_steps:
            s = self.state()
            phase = s['phase']
            if phase == 'resync':
                self._start_snapshot()
            elif phase == 'listing':
                steps += 1
                try:
                    page = self.server.list_page(s['snapshot_id'], s['next_offset'],
                                                 self.page_size)
                except SnapshotExpired:
                    self._begin_resync()
                    continue
                with self.db:
                    for item in page['items']:
                        self.db.execute('''INSERT INTO staging_cache VALUES (?,?,?,?,?)
                            ON CONFLICT(object_id) DO UPDATE SET uid=excluded.uid,
                                generation=excluded.generation, spec=excluded.spec,
                                state=excluded.state''',
                                        (item['object_id'], item['uid'], item['generation'],
                                         json.dumps(item['spec'], sort_keys=True), item['state']))
                    self._set_meta(next_offset=page['next_offset'])
                if page['end']:
                    self._promote_snapshot(page['snapshot_at'])
            elif phase in ('tailing', 'ready'):
                steps += 1
                try:
                    batch = self.server.fetch_events(s['cursor'])
                except CursorCompacted:
                    self._begin_resync()
                    continue
                if not batch['events']:
                    if phase != 'ready':
                        with self.db:
                            self._set_meta(phase='ready')
                        if self.book is not None:
                            self._declare_book_view()
                    break
                for event in batch['events']:
                    self._apply_event(event)
                if phase == 'ready':
                    # New events arrived after readiness: view must drop back.
                    with self.db:
                        self._set_meta(phase='tailing')
                    if self.book is not None:
                        self._declare_book_view()
                if not batch['has_more']:
                    with self.db:
                        self._set_meta(phase='ready')
                    if self.book is not None:
                        self._declare_book_view()
                    break
            else:  # pragma: no cover - defensive
                raise RuntimeError(f'unknown phase {phase}')
        return self.state()

    def _promote_snapshot(self, snapshot_at: int) -> None:
        """Swap the staging cache in as the live cache at one continuous point."""
        snapshot_id = self.state()['snapshot_id']
        with self.db:
            self.db.execute('DELETE FROM object_cache')
            self.db.execute('''INSERT INTO object_cache
                (object_id, uid, generation, spec, state)
                SELECT object_id, uid, generation, spec, state FROM staging_cache''')
            self.db.execute('DELETE FROM staging_cache')
            self._set_meta(phase='tailing', cursor=snapshot_at, snapshot_id=None)
        if self.book is not None:
            # Re-register the whole snapshot view with the reconcile book.
            current = self.cache()
            for oid, item in current.items():
                self.book.submit(oid, item['generation'], item['spec'], snapshot_at,
                                 uid=item['uid'])
                self.book.observe(oid, item['generation'], snapshot_at, item['state'],
                                  uid=item['uid'])
            # A compacted log cannot replay tombstones: retire book identities
            # that the fresh snapshot no longer contains.
            self.book.reconcile_identities(
                {oid: item['uid'] for oid, item in current.items()}, snapshot_at)
            self._declare_book_view()
        # The fixed snapshot has served its purpose; releasing it lets the
        # server compact log history up to the new continuous point.
        if snapshot_id is not None:
            self.server.release_snapshot(snapshot_id)

    def release_snapshot(self) -> None:
        """Explicitly tell the server the materialised snapshot can be dropped."""
        s = self.state()
        if s['snapshot_id']:
            self.server.release_snapshot(s['snapshot_id'])
            with self.db:
                self._set_meta(snapshot_id=None)
