"""Offline list/watch server with object identity, paging, tombstones and log compaction.

Recovery protocol offered to consumers (snapshot-first):

1. :meth:`start_listing` materialises a *fixed snapshot* of the live object set at
   log position ``snapshot_at``. Paging the snapshot is therefore consistent even
   when objects are submitted, deleted or same-name re-created between pages.
2. The consumer drains the snapshot, then tails :meth:`fetch_events` from
   ``snapshot_at + 1``. As long as every fetched sequence is applied in order the
   cursor stays *continuous*; a fetch raising :class:`CursorCompacted` means the
   history behind the cursor was compacted away and a full resync is mandatory.

Snapshots keep the log entries they need reachable: the compactible low watermark
can never move past the oldest retained snapshot. Releasing a snapshot is an
explicit consumer action; a restarted consumer whose snapshot was released
discovers this on the next page and resyncs instead of trusting a half cache.
"""

import json
import sqlite3
import uuid


class WatchError(ValueError):
    pass


class SnapshotExpired(WatchError):
    """The snapshot was released (or never existed); the client must resync."""


class CursorCompacted(WatchError):
    """Log entries at/after the requested cursor were compacted away."""


class WatchServer:
    def __init__(self, path: str):
        self.path = str(path)
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA foreign_keys=ON')
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS objects (
          object_id TEXT NOT NULL, uid TEXT NOT NULL,
          generation INTEGER NOT NULL, spec TEXT NOT NULL, state TEXT NOT NULL,
          deleted INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY(object_id, uid));
        CREATE TABLE IF NOT EXISTS change_log (
          seq INTEGER PRIMARY KEY,
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          kind TEXT NOT NULL, payload TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS log_meta (
          id INTEGER PRIMARY KEY CHECK (id=1),
          next_seq INTEGER NOT NULL DEFAULT 1, low_watermark INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS snapshots (
          snapshot_id TEXT PRIMARY KEY, created_seq INTEGER NOT NULL,
          released INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS snapshot_rows (
          snapshot_id TEXT NOT NULL, object_id TEXT NOT NULL, uid TEXT NOT NULL,
          generation INTEGER NOT NULL, spec TEXT NOT NULL, state TEXT NOT NULL,
          row_index INTEGER NOT NULL,
          PRIMARY KEY(snapshot_id, row_index));
        """)
        self.db.execute('INSERT OR IGNORE INTO log_meta(id,next_seq,low_watermark) VALUES (1,1,0)')
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    # --------------------------------------------------------------- internals
    @property
    def low_watermark(self) -> int:
        return self.db.execute('SELECT low_watermark FROM log_meta WHERE id=1').fetchone()[0]

    @property
    def high_watermark(self) -> int:
        return self.db.execute('SELECT next_seq-1 AS h FROM log_meta WHERE id=1').fetchone()['h']

    def _append(self, object_id: str, uid: str, generation: int, kind: str, payload: dict) -> int:
        with self.db:
            row = self.db.execute('SELECT next_seq FROM log_meta WHERE id=1').fetchone()
            seq = row['next_seq']
            self.db.execute('INSERT INTO change_log VALUES (?,?,?,?,?,?)',
                            (seq, object_id, uid, generation, kind,
                             json.dumps(payload, sort_keys=True)))
            self.db.execute('UPDATE log_meta SET next_seq=? WHERE id=1', (seq + 1,))
        return seq

    # ---------------------------------------------------------------- mutation
    def submit(self, object_id: str, spec: dict, state: str = 'pending',
               uid: str | None = None) -> dict:
        """Create a new object identity, or advance the generation of the live one."""
        new_uid = uid or f'uid-{uuid.uuid4().hex}'
        with self.db:
            live = self.db.execute(
                'SELECT * FROM objects WHERE object_id=? AND deleted=0', (object_id,)).fetchone()
            if live is None:
                generation = 1
                self.db.execute('INSERT INTO objects VALUES (?,?,?,?,?,0)',
                                (object_id, new_uid, generation,
                                 json.dumps(spec, sort_keys=True), state))
            elif live['uid'] == new_uid:
                generation = live['generation'] + 1
                self.db.execute('UPDATE objects SET generation=?, spec=?, state=? '
                                'WHERE object_id=? AND uid=?',
                                (generation, json.dumps(spec, sort_keys=True), state,
                                 object_id, new_uid))
            else:
                # Same name, new identity: tombstone the old one first.
                self._append(object_id, live['uid'], live['generation'], 'tombstone',
                             {'reason': 'same-name re-creation'})
                generation = 1
                self.db.execute('UPDATE objects SET deleted=1 WHERE object_id=? AND uid=?',
                                (object_id, live['uid']))
                self.db.execute('INSERT INTO objects VALUES (?,?,?,?,?,0)',
                                (object_id, new_uid, generation,
                                 json.dumps(spec, sort_keys=True), state))
            seq = self._append(object_id, new_uid, generation, 'upsert',
                               {'spec': spec, 'state': state})
        return {'object_id': object_id, 'uid': new_uid, 'generation': generation, 'seq': seq}

    def update_state(self, object_id: str, state: str) -> dict:
        live = self.db.execute(
            'SELECT * FROM objects WHERE object_id=? AND deleted=0', (object_id,)).fetchone()
        if live is None:
            raise WatchError('live object not found')
        generation = live['generation'] + 1
        spec = json.loads(live['spec'])
        with self.db:
            self.db.execute('UPDATE objects SET generation=?, state=? WHERE object_id=? AND uid=?',
                            (generation, state, object_id, live['uid']))
            seq = self._append(object_id, live['uid'], generation, 'upsert',
                               {'spec': spec, 'state': state})
        return {'object_id': object_id, 'uid': live['uid'], 'generation': generation, 'seq': seq}

    def delete(self, object_id: str, reason: str = 'deleted') -> dict:
        live = self.db.execute(
            'SELECT * FROM objects WHERE object_id=? AND deleted=0', (object_id,)).fetchone()
        if live is None:
            raise WatchError('live object not found')
        with self.db:
            self.db.execute('UPDATE objects SET deleted=1 WHERE object_id=? AND uid=?',
                            (object_id, live['uid']))
            seq = self._append(object_id, live['uid'], live['generation'], 'tombstone',
                               {'reason': reason})
        return {'object_id': object_id, 'uid': live['uid'], 'generation': live['generation'],
                'seq': seq}

    # ------------------------------------------------------------- list paging
    def start_listing(self) -> dict:
        """Materialise a fixed snapshot of the current live set at log position H."""
        snapshot_id = f'snap-{uuid.uuid4().hex}'
        h = self.high_watermark
        with self.db:
            self.db.execute('INSERT INTO snapshots VALUES (?,?,0)', (snapshot_id, h))
            self.db.execute("""INSERT INTO snapshot_rows
                (snapshot_id, object_id, uid, generation, spec, state, row_index)
                SELECT ?, object_id, uid, generation, spec, state,
                       ROW_NUMBER() OVER (ORDER BY object_id, uid) - 1
                FROM objects WHERE deleted=0""", (snapshot_id,))
        size = self.db.execute(
            'SELECT COUNT(*) AS c FROM snapshot_rows WHERE snapshot_id=?',
            (snapshot_id,)).fetchone()['c']
        return {'snapshot_id': snapshot_id, 'snapshot_at': h, 'size': size}

    def list_page(self, snapshot_id: str, offset: int, limit: int) -> dict:
        snap = self.db.execute(
            'SELECT * FROM snapshots WHERE snapshot_id=?', (snapshot_id,)).fetchone()
        if snap is None or snap['released']:
            raise SnapshotExpired('snapshot no longer retained; full resync required')
        total = self.db.execute(
            'SELECT COUNT(*) AS c FROM snapshot_rows WHERE snapshot_id=?',
            (snapshot_id,)).fetchone()['c']
        rows = self.db.execute("""SELECT * FROM snapshot_rows
            WHERE snapshot_id=? AND row_index>=? ORDER BY row_index LIMIT ?""",
                               (snapshot_id, offset, limit)).fetchall()
        items = [{'object_id': r['object_id'], 'uid': r['uid'], 'generation': r['generation'],
                  'spec': json.loads(r['spec']), 'state': r['state'],
                  'row_index': r['row_index']} for r in rows]
        next_offset = offset + len(rows)
        return {'snapshot_id': snapshot_id, 'snapshot_at': snap['created_seq'],
                'items': items, 'offset': offset, 'next_offset': next_offset,
                'total': total, 'end': next_offset >= total}

    def release_snapshot(self, snapshot_id: str) -> None:
        with self.db:
            self.db.execute('UPDATE snapshots SET released=1 WHERE snapshot_id=?', (snapshot_id,))
            self.db.execute('DELETE FROM snapshot_rows WHERE snapshot_id=?', (snapshot_id,))

    # ------------------------------------------------------------- watch tail
    def fetch_events(self, after_seq: int, limit: int = 100) -> dict:
        """Return events with seq > after_seq. Raises when history was compacted."""
        if after_seq < self.low_watermark:
            raise CursorCompacted(
                f'cursor {after_seq} precedes low watermark {self.low_watermark}')
        rows = self.db.execute('''SELECT * FROM change_log WHERE seq>?
            ORDER BY seq LIMIT ?''', (after_seq, limit)).fetchall()
        events = [{'seq': r['seq'], 'object_id': r['object_id'], 'uid': r['uid'],
                   'generation': r['generation'], 'kind': r['kind'],
                   'payload': json.loads(r['payload'])} for r in rows]
        return {'events': events,
                'has_more': len(events) == limit,
                'high_watermark': self.high_watermark,
                'low_watermark': self.low_watermark}

    def compact(self, retain_from_seq: int) -> int:
        """Drop log entries with seq < retain_from_seq, subject to snapshot retention."""
        oldest = self.db.execute(
            'SELECT MIN(created_seq) AS m FROM snapshots WHERE released=0').fetchone()['m']
        # Entries up to and including a snapshot point must stay reachable.
        floor = oldest + 1 if oldest is not None else 1
        target = max(floor, retain_from_seq)
        with self.db:
            self.db.execute('DELETE FROM change_log WHERE seq<?', (target,))
            self.db.execute('UPDATE log_meta SET low_watermark=? WHERE id=1', (target - 1,))
        return self.low_watermark

    # --------------------------------------------------------------- inspection
    def live_objects(self) -> dict:
        rows = self.db.execute(
            'SELECT * FROM objects WHERE deleted=0 ORDER BY object_id').fetchall()
        return {r['object_id']: {'uid': r['uid'], 'generation': r['generation'],
                                 'spec': json.loads(r['spec']), 'state': r['state']}
                for r in rows}

    def log_rows(self) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT seq,object_id,uid,generation,kind,payload FROM change_log ORDER BY seq')]
