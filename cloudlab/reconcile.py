"""Generation-aware reconciliation queue with retry and terminal accounting."""

import hashlib
import json
import sqlite3
from dataclasses import dataclass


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


class ReconcileBook:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS desired_generations (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          spec_digest TEXT NOT NULL, spec TEXT NOT NULL,
          PRIMARY KEY(object_id,generation));
        CREATE TABLE IF NOT EXISTS observations (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          observed_at INTEGER NOT NULL, state TEXT NOT NULL,
          PRIMARY KEY(object_id,generation,observed_at));
        CREATE TABLE IF NOT EXISTS queue_tickets (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          status TEXT NOT NULL, due_at INTEGER NOT NULL,
          attempts INTEGER NOT NULL, budget INTEGER NOT NULL,
          reason TEXT NOT NULL, PRIMARY KEY(object_id,generation));
        CREATE TABLE IF NOT EXISTS attempt_receipts (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          attempt INTEGER NOT NULL, at_time INTEGER NOT NULL,
          error_class TEXT, effect_id TEXT, effect_confirmed INTEGER NOT NULL,
          PRIMARY KEY(object_id,generation,attempt));
        CREATE TABLE IF NOT EXISTS terminal_outcomes (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          status TEXT NOT NULL, effect_id TEXT, reason TEXT NOT NULL,
          PRIMARY KEY(object_id,generation));
        CREATE TABLE IF NOT EXISTS isolation_replays (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          replay_id TEXT NOT NULL, at_time INTEGER NOT NULL,
          outcome TEXT NOT NULL, PRIMARY KEY(object_id,generation,replay_id));
        """)

    def submit(self, object_id: str, generation: int, spec: dict, at_time: int,
               budget: int = 3) -> Ticket:
        if generation < 1 or budget < 1:
            raise ReconcileError('invalid generation or retry budget')
        digest = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
        old = self.db.execute('SELECT * FROM desired_generations WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if old:
            if old['spec_digest'] != digest:
                raise ReconcileError('same generation has conflicting desired spec')
            return self.ticket(object_id, generation)
        maximum = self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                                  (object_id,)).fetchone()[0] or 0
        if generation < maximum:
            raise ReconcileError('late desired generation cannot replace latest')
        with self.db:
            self.db.execute('INSERT INTO desired_generations VALUES (?,?,?,?)',
                            (object_id, generation, digest, json.dumps(spec, sort_keys=True)))
            self.db.execute('INSERT INTO queue_tickets VALUES (?,?,?, ?,0,?,?)',
                            (object_id, generation, 'queued', at_time, budget, 'new desired generation'))
            self.db.execute('''UPDATE queue_tickets SET status=?,reason=?
                WHERE object_id=? AND generation<? AND status IN ('queued','waiting')''',
                ('superseded', 'new desired generation arrived', object_id, generation))
        return self.ticket(object_id, generation)

    def ticket(self, object_id: str, generation: int) -> Ticket:
        row = self.db.execute('SELECT * FROM queue_tickets WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row:
            raise ReconcileError('ticket not found')
        return Ticket(row['object_id'], row['generation'], row['status'], row['due_at'],
                      row['attempts'], row['reason'])

    def observe(self, object_id: str, generation: int, at_time: int, state: str) -> bool:
        current = self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                                  (object_id,)).fetchone()[0]
        if current is None:
            raise ReconcileError('desired object absent')
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO observations VALUES (?,?,?,?)',
                            (object_id, generation, at_time, state))
        return generation == current

    def due(self, now: int) -> list[Ticket]:
        rows = self.db.execute('''SELECT * FROM queue_tickets
            WHERE status IN ('queued','waiting') AND due_at<=?
            ORDER BY due_at,object_id,generation''', (now,)).fetchall()
        return [Ticket(r['object_id'], r['generation'], r['status'], r['due_at'],
                       r['attempts'], r['reason']) for r in rows]

    def attempt(self, object_id: str, generation: int, now: int,
                error_class: str | None, effect_id: str | None,
                effect_confirmed: bool = False) -> Ticket:
        ticket = self.ticket(object_id, generation)
        if ticket.status not in ('queued', 'waiting') or ticket.due_at > now:
            raise ReconcileError('ticket not due or no longer active')
        latest = self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                                 (object_id,)).fetchone()[0]
        if generation != latest:
            raise ReconcileError('stale generation cannot execute')
        attempt = ticket.attempts + 1
        budget = self.db.execute('SELECT budget FROM queue_tickets WHERE object_id=? AND generation=?',
                                 (object_id, generation)).fetchone()[0]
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
            self.db.execute('INSERT INTO attempt_receipts VALUES (?,?,?,?,?,?,?)',
                            (object_id, generation, attempt, now, error_class, effect_id, int(effect_confirmed)))
            self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,attempts=?,reason=?
                WHERE object_id=? AND generation=?''',
                (status, due, attempt, reason, object_id, generation))
            if status in ('succeeded', 'isolated'):
                self.db.execute('INSERT INTO terminal_outcomes VALUES (?,?,?,?,?)',
                                (object_id, generation, status, effect_id, reason))
        return self.ticket(object_id, generation)

    def replay(self, object_id: str, generation: int, replay_id: str, now: int,
               effect_id: str | None, confirmed: bool) -> str:
        row = self.db.execute('SELECT * FROM terminal_outcomes WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row or row['status'] != 'isolated':
            raise ReconcileError('only isolated generation can replay')
        old = self.db.execute('SELECT outcome FROM isolation_replays WHERE object_id=? AND generation=? AND replay_id=?',
                              (object_id, generation, replay_id)).fetchone()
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
            self.db.execute('INSERT INTO isolation_replays VALUES (?,?,?,?,?)',
                            (object_id, generation, replay_id, now, outcome))
            if outcome == 'recovered':
                self.db.execute('''UPDATE terminal_outcomes SET status=?,effect_id=?,reason=?
                    WHERE object_id=? AND generation=?''',
                    ('recovered', effect_id, 'isolated work recovered with independent effect proof',
                     object_id, generation))
        return outcome

    def outcome(self, object_id: str, generation: int) -> dict:
        row = self.db.execute('SELECT * FROM terminal_outcomes WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        return dict(row) if row else {'object_id': object_id, 'generation': generation,
                                      'status': self.ticket(object_id, generation).status,
                                      'reason': self.ticket(object_id, generation).reason}
