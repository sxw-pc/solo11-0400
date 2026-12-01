"""Generation-aware reconciliation queue with retry and terminal accounting.

The book is identity aware: an object name may be deleted and re-created with a
brand-new identity (uid). Desired generations, observations and tickets are all
scoped by ``(object_id, uid)`` so a late event carrying the retired identity can
never complete the new object. A view-readiness gate blocks :meth:`due` while the
upstream cache is not known to reflect one continuous commit point.
"""

import hashlib
import json
import sqlite3
from dataclasses import dataclass

LEGACY_UID = 'legacy'


class ReconcileError(ValueError):
    pass


@dataclass(frozen=True)
class Ticket:
    object_id: str
    generation: int
    status: str
    due_at: int
    attempts: int
    reason: str
    uid: str = LEGACY_UID


class ReconcileBook:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS desired_generations (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          spec_digest TEXT NOT NULL, spec TEXT NOT NULL,
          PRIMARY KEY(object_id,uid,generation));
        CREATE TABLE IF NOT EXISTS observations (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          observed_at INTEGER NOT NULL, state TEXT NOT NULL,
          PRIMARY KEY(object_id,uid,generation,observed_at));
        CREATE TABLE IF NOT EXISTS queue_tickets (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          status TEXT NOT NULL, due_at INTEGER NOT NULL,
          attempts INTEGER NOT NULL, budget INTEGER NOT NULL,
          reason TEXT NOT NULL, PRIMARY KEY(object_id,uid,generation));
        CREATE TABLE IF NOT EXISTS attempt_receipts (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          attempt INTEGER NOT NULL, at_time INTEGER NOT NULL,
          error_class TEXT, effect_id TEXT, effect_confirmed INTEGER NOT NULL,
          PRIMARY KEY(object_id,uid,generation,attempt));
        CREATE TABLE IF NOT EXISTS terminal_outcomes (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          status TEXT NOT NULL, effect_id TEXT, reason TEXT NOT NULL,
          PRIMARY KEY(object_id,uid,generation));
        CREATE TABLE IF NOT EXISTS isolation_replays (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          replay_id TEXT NOT NULL, at_time INTEGER NOT NULL, outcome TEXT NOT NULL,
          PRIMARY KEY(object_id,uid,generation,replay_id));
        CREATE TABLE IF NOT EXISTS object_identities (
          object_id TEXT PRIMARY KEY, uid TEXT NOT NULL,
          created_at INTEGER NOT NULL, retired INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS quarantined_observations (
          object_id TEXT NOT NULL, uid TEXT NOT NULL, generation INTEGER NOT NULL,
          observed_at INTEGER NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(object_id,uid,generation,observed_at));
        CREATE TABLE IF NOT EXISTS view_state (
          id INTEGER PRIMARY KEY CHECK (id=1),
          ready INTEGER NOT NULL, continuous_point INTEGER,
          status TEXT NOT NULL, low_watermark INTEGER NOT NULL DEFAULT 0,
          updated_at INTEGER);
        """)

    # ------------------------------------------------------------------ helpers
    def _effective_uid(self, object_id: str, uid: str | None) -> str:
        """Resolve the uid a legacy call (uid=None) should act upon."""
        if uid is not None:
            return uid
        row = self.db.execute(
            'SELECT uid FROM object_identities WHERE object_id=?', (object_id,)).fetchone()
        return row['uid'] if row else LEGACY_UID

    def _identity(self, object_id: str):
        return self.db.execute(
            'SELECT * FROM object_identities WHERE object_id=?', (object_id,)).fetchone()

    def declare_view(self, ready: bool, continuous_point: int | None, status: str,
                     low_watermark: int = 0, at_time: int | None = None) -> None:
        """Announce which continuous commit point the upstream cache corresponds to."""
        with self.db:
            self.db.execute('''INSERT INTO view_state(id,ready,continuous_point,status,low_watermark,updated_at)
                VALUES (1,?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET ready=excluded.ready,
                    continuous_point=excluded.continuous_point, status=excluded.status,
                    low_watermark=excluded.low_watermark, updated_at=excluded.updated_at''',
                            (int(bool(ready)), continuous_point, status, low_watermark, at_time))

    def view_status(self) -> dict | None:
        row = self.db.execute('SELECT * FROM view_state WHERE id=1').fetchone()
        if not row:
            return None
        return {'ready': bool(row['ready']), 'continuous_point': row['continuous_point'],
                'status': row['status'], 'low_watermark': row['low_watermark']}

    def quarantined_observations(self, object_id: str | None = None) -> list[dict]:
        if object_id is None:
            rows = self.db.execute(
                'SELECT * FROM quarantined_observations ORDER BY observed_at').fetchall()
        else:
            rows = self.db.execute(
                'SELECT * FROM quarantined_observations WHERE object_id=? ORDER BY observed_at',
                (object_id,)).fetchall()
        return [dict(r) for r in rows]

    # ----------------------------------------------------------------- desired
    def submit(self, object_id: str, generation: int, spec: dict, at_time: int,
               budget: int = 3, uid: str | None = None) -> Ticket:
        if generation < 1 or budget < 1:
            raise ReconcileError('invalid generation or retry budget')
        effective_uid = uid or LEGACY_UID
        digest = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
        identity = self._identity(object_id)
        with self.db:
            if identity is None:
                self.db.execute(
                    'INSERT INTO object_identities VALUES (?,?,?,0)',
                    (object_id, effective_uid, at_time))
            elif identity['uid'] != effective_uid:
                # Same name, new incarnation: retire every ticket of the old identity.
                self.db.execute('''UPDATE queue_tickets SET status='retired',
                    reason='object identity replaced by same-name re-creation'
                    WHERE object_id=? AND uid=? AND status IN ('queued','waiting')''',
                                (object_id, identity['uid']))
                self.db.execute(
                    'UPDATE object_identities SET uid=?, created_at=?, retired=0 WHERE object_id=?',
                    (effective_uid, at_time, object_id))
        old = self.db.execute('''SELECT * FROM desired_generations
            WHERE object_id=? AND uid=? AND generation=?''',
                              (object_id, effective_uid, generation)).fetchone()
        if old:
            if old['spec_digest'] != digest:
                raise ReconcileError('same generation has conflicting desired spec')
            # Idempotent re-delivery (e.g. consumer crashed after the book commit
            # but before advancing its cursor): no tickets are touched twice.
            return self.ticket(object_id, generation, effective_uid)
        maximum = self.db.execute(
            'SELECT MAX(generation) AS g FROM desired_generations WHERE object_id=? AND uid=?',
            (object_id, effective_uid)).fetchone()['g'] or 0
        if generation < maximum:
            raise ReconcileError('late desired generation cannot replace latest')
        with self.db:
            self.db.execute('INSERT INTO desired_generations VALUES (?,?,?,?,?)',
                            (object_id, effective_uid, generation, digest,
                             json.dumps(spec, sort_keys=True)))
            self.db.execute('INSERT INTO queue_tickets VALUES (?,?,?, ?,?,0,?,?)',
                            (object_id, effective_uid, generation, 'queued', at_time, budget,
                             'new desired generation'))
            self.db.execute('''UPDATE queue_tickets SET status=?,reason=?
                WHERE object_id=? AND uid=? AND generation<? AND status IN ('queued','waiting')''',
                            ('superseded', 'new desired generation arrived', object_id,
                             effective_uid, generation))
        return self.ticket(object_id, generation, effective_uid)

    def ticket(self, object_id: str, generation: int, uid: str | None = None) -> Ticket:
        effective_uid = self._effective_uid(object_id, uid)
        row = self.db.execute('''SELECT * FROM queue_tickets
            WHERE object_id=? AND uid=? AND generation=?''',
                              (object_id, effective_uid, generation)).fetchone()
        if not row:
            raise ReconcileError('ticket not found')
        return Ticket(row['object_id'], row['generation'], row['status'], row['due_at'],
                      row['attempts'], row['reason'], row['uid'])

    def retire(self, object_id: str, uid: str, at_time: int) -> None:
        """Record deletion of one identity; stale tickets must stop being due."""
        identity = self._identity(object_id)
        if identity is None or identity['uid'] != uid:
            return  # event belongs to an identity that is no longer current
        with self.db:
            self.db.execute(
                'UPDATE object_identities SET retired=1 WHERE object_id=?', (object_id,))
            self.db.execute('''UPDATE queue_tickets SET status='retired',
                reason='object deleted from source view'
                WHERE object_id=? AND uid=? AND status IN ('queued','waiting')''',
                            (object_id, uid))

    def reconcile_identities(self, live: dict, at_time: int) -> list[str]:
        """Retire book identities absent from a freshly materialised snapshot.

        Needed after a forced resync: compaction may have removed the tombstone
        events that would otherwise have retired them. Returns retired object ids.
        """
        retired = []
        rows = self.db.execute('SELECT object_id, uid, retired FROM object_identities').fetchall()
        for row in rows:
            if not row['retired'] and live.get(row['object_id']) != row['uid']:
                self.retire(row['object_id'], row['uid'], at_time)
                retired.append(row['object_id'])
        return retired

    # -------------------------------------------------------------- observation
    def observe(self, object_id: str, generation: int, at_time: int, state: str,
                uid: str | None = None) -> bool:
        effective_uid = self._effective_uid(object_id, uid)
        identity = self._identity(object_id)
        if identity is None:
            raise ReconcileError('desired object absent')
        current = self.db.execute(
            'SELECT MAX(generation) AS g FROM desired_generations WHERE object_id=? AND uid=?',
            (object_id, effective_uid)).fetchone()['g']
        if current is None:
            raise ReconcileError('desired object absent')
        if identity['uid'] != effective_uid or identity['retired']:
            reason = ('observation identity does not match current object'
                      if identity['uid'] != effective_uid
                      else 'observation received for retired object identity')
            with self.db:
                self.db.execute('INSERT OR IGNORE INTO quarantined_observations VALUES (?,?,?,?,?,?)',
                                (object_id, effective_uid, generation, at_time, state, reason))
            return False
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO observations VALUES (?,?,?,?,?)',
                            (object_id, effective_uid, generation, at_time, state))
        return generation == current

    # --------------------------------------------------------------------- queue
    def due(self, now: int) -> list[Ticket]:
        view = self.db.execute('SELECT * FROM view_state WHERE id=1').fetchone()
        if view is not None and not view['ready']:
            # A half cache must never be announced as a complete view.
            return []
        rows = self.db.execute('''SELECT * FROM queue_tickets
            WHERE status IN ('queued','waiting') AND due_at<=?
            ORDER BY due_at,object_id,generation''', (now,)).fetchall()
        return [Ticket(r['object_id'], r['generation'], r['status'], r['due_at'],
                       r['attempts'], r['reason'], r['uid']) for r in rows]

    def attempt(self, object_id: str, generation: int, now: int,
                error_class: str | None, effect_id: str | None,
                effect_confirmed: bool = False, uid: str | None = None) -> Ticket:
        effective_uid = self._effective_uid(object_id, uid)
        ticket = self.ticket(object_id, generation, effective_uid)
        if ticket.status not in ('queued', 'waiting') or ticket.due_at > now:
            raise ReconcileError('ticket not due or no longer active')
        latest = self.db.execute(
            'SELECT MAX(generation) AS g FROM desired_generations WHERE object_id=? AND uid=?',
            (object_id, effective_uid)).fetchone()['g']
        if generation != latest:
            raise ReconcileError('stale generation cannot execute')
        attempt = ticket.attempts + 1
        budget = self.db.execute(
            'SELECT budget FROM queue_tickets WHERE object_id=? AND uid=? AND generation=?',
            (object_id, effective_uid, generation)).fetchone()['budget']
        if error_class not in (None, 'transient', 'permanent'):
            raise ReconcileError('unknown error class')
        if error_class is None and not (effect_id and effect_confirmed):
            raise ReconcileError('success requires confirmed effect ID')
        if error_class is None:
            status, due, reason = 'succeeded', now, 'effect confirmed'
        elif error_class == 'permanent':
            status, due, reason = 'isolated', now, 'permanent failure'
        elif attempt >= budget:
            status, due, reason = 'isolated', now, 'retry budget exhausted'
        else:
            status, due, reason = 'waiting', now + min(2 ** attempt, 64), 'transient retry scheduled'
        with self.db:
            self.db.execute('INSERT INTO attempt_receipts VALUES (?,?,?,?,?,?,?,?)',
                            (object_id, effective_uid, generation, attempt, now, error_class,
                             effect_id, int(effect_confirmed)))
            self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,attempts=?,reason=?
                WHERE object_id=? AND uid=? AND generation=?''',
                            (status, due, attempt, reason, object_id, effective_uid, generation))
            if status in ('succeeded', 'isolated'):
                self.db.execute('INSERT INTO terminal_outcomes VALUES (?,?,?,?,?,?)',
                                (object_id, effective_uid, generation, status, effect_id, reason))
        return self.ticket(object_id, generation, effective_uid)

    def replay(self, object_id: str, generation: int, replay_id: str, now: int,
               effect_id: str | None, confirmed: bool, uid: str | None = None) -> str:
        effective_uid = self._effective_uid(object_id, uid)
        row = self.db.execute('''SELECT * FROM terminal_outcomes
            WHERE object_id=? AND uid=? AND generation=?''',
                              (object_id, effective_uid, generation)).fetchone()
        if not row or row['status'] != 'isolated':
            raise ReconcileError('only isolated generation can replay')
        old = self.db.execute('''SELECT outcome FROM isolation_replays
            WHERE object_id=? AND uid=? AND generation=? AND replay_id=?''',
                              (object_id, effective_uid, generation, replay_id)).fetchone()
        if old:
            return old['outcome']
        prior = self.db.execute('''SELECT effect_id FROM attempt_receipts
            WHERE object_id=? AND effect_id IS NOT NULL''',
                                (object_id,)).fetchall()
        if effect_id and any(r['effect_id'] == effect_id for r in prior):
            outcome = 'duplicate-effect-blocked'
        elif not effect_id or not confirmed:
            outcome = 'awaiting-proof'
        else:
            outcome = 'recovered'
        with self.db:
            self.db.execute('INSERT INTO isolation_replays VALUES (?,?,?,?,?,?)',
                            (object_id, effective_uid, generation, replay_id, now, outcome))
            if outcome == 'recovered':
                self.db.execute('''UPDATE terminal_outcomes SET status=?,effect_id=?,reason=?
                    WHERE object_id=? AND uid=? AND generation=?''',
                                ('recovered', effect_id,
                                 'isolated work recovered with independent effect proof',
                                 object_id, effective_uid, generation))
        return outcome

    def outcome(self, object_id: str, generation: int, uid: str | None = None) -> dict:
        effective_uid = self._effective_uid(object_id, uid)
        row = self.db.execute('''SELECT * FROM terminal_outcomes
            WHERE object_id=? AND uid=? AND generation=?''',
                              (object_id, effective_uid, generation)).fetchone()
        if row:
            return dict(row)
        ticket = self.ticket(object_id, generation, effective_uid)
        return {'object_id': object_id, 'uid': effective_uid, 'generation': generation,
                'status': ticket.status, 'reason': ticket.reason}
