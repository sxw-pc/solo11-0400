"""Generation-aware reconciliation queue with retry and terminal accounting.

The control book also hosts the online authority execution gate used for write
ownership handoff (see ``cloudlab.effect_handoff``).  Gate tables are additive
and live in the control database; target databases are separate SQLite files
and never share a transaction with the ones opened here.
"""

import hashlib
import json
import sqlite3
from dataclasses import dataclass


class ReconcileError(ValueError):
    pass


class LeaseError(ReconcileError):
    pass


class UnknownPermit(ReconcileError):
    pass


class FencedPermit(ReconcileError):
    """Raised when a permit's lease epoch has been fenced by a handoff."""


class PermitConflict(ReconcileError):
    """Raised when one permit is retried with a different effect/receipt."""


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
        -- Online authority execution gate state (write ownership handoff).
        -- One active lease per object; each handoff bumps the epoch and fences
        -- every permit ever issued under older epochs.
        CREATE TABLE IF NOT EXISTS controller_leases (
          object_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL,
          controller_id TEXT NOT NULL, generation INTEGER NOT NULL,
          status TEXT NOT NULL, granted_at INTEGER NOT NULL,
          fenced_at INTEGER);
        CREATE TABLE IF NOT EXISTS write_permits (
          permit_id TEXT PRIMARY KEY, object_id TEXT NOT NULL,
          generation INTEGER NOT NULL, epoch INTEGER NOT NULL,
          controller_id TEXT NOT NULL, target_id TEXT NOT NULL,
          intent_digest TEXT NOT NULL, effect_id TEXT NOT NULL,
          issued_at INTEGER NOT NULL, status TEXT NOT NULL,
          disposition TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS commit_reservations (
          effect_id TEXT PRIMARY KEY, permit_id TEXT NOT NULL,
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          epoch INTEGER NOT NULL, target_id TEXT NOT NULL,
          receipt_id TEXT NOT NULL, at_time INTEGER NOT NULL,
          status TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS handoff_events (
          object_id TEXT NOT NULL, epoch INTEGER NOT NULL,
          old_controller TEXT, new_controller TEXT NOT NULL,
          generation INTEGER NOT NULL, at_time INTEGER NOT NULL,
          phase TEXT NOT NULL, PRIMARY KEY(object_id,epoch,phase));
        CREATE TABLE IF NOT EXISTS effect_attestations (
          effect_id TEXT PRIMARY KEY, object_id TEXT NOT NULL,
          generation INTEGER NOT NULL, epoch INTEGER NOT NULL,
          target_id TEXT NOT NULL, controller_id TEXT NOT NULL,
          intent_digest TEXT NOT NULL, receipt_id TEXT NOT NULL,
          committed_at INTEGER NOT NULL, recorded_at INTEGER NOT NULL,
          disposition TEXT NOT NULL, permit_id TEXT);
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

    # ------------------------------------------------------------------
    # Online authority execution gate (write ownership handoff).
    #
    # Trust boundary: the gate is the ONLY authority on lease epochs, permit
    # validity and commit reservations.  Targets never accept a caller's claim
    # that an effect was confirmed; they ask the gate at commit time, inside
    # their own transaction.  Handoff and commit authorization are serialized
    # by this single control-database write lock, so a validity check can never
    # be cached and reused by a later, post-handoff action.
    # ------------------------------------------------------------------

    def latest_generation(self, object_id: str) -> int:
        return self.db.execute(
            'SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
            (object_id,)).fetchone()[0] or 0

    def grant_lease(self, object_id: str, controller_id: str, generation: int,
                    at_time: int) -> dict:
        if generation < 1:
            raise ReconcileError('invalid generation')
        row = self.db.execute('SELECT * FROM controller_leases WHERE object_id=?',
                              (object_id,)).fetchone()
        if row:
            raise LeaseError('lease already granted; use begin_handoff to transfer ownership')
        with self.db:
            self.db.execute('''INSERT INTO controller_leases
                (object_id,epoch,controller_id,generation,status,granted_at,fenced_at)
                VALUES (?,?,?,?,'active',?,NULL)''',
                            (object_id, 1, controller_id, generation, at_time))
        return dict(self.db.execute('SELECT * FROM controller_leases WHERE object_id=?',
                                    (object_id,)).fetchone())

    def lease(self, object_id: str) -> dict | None:
        row = self.db.execute('SELECT * FROM controller_leases WHERE object_id=?',
                              (object_id,)).fetchone()
        return dict(row) if row else None

    def issue_permit(self, permit_id: str, object_id: str, generation: int,
                     controller_id: str, target_id: str, intent_digest: str,
                     effect_id: str, at_time: int) -> dict:
        lease = self.lease(object_id)
        if not lease or lease['status'] != 'active':
            raise LeaseError('no active controller lease for object')
        if lease['controller_id'] != controller_id or lease['generation'] != generation:
            raise LeaseError('controller does not own the current lease generation')
        existing = self.db.execute('SELECT * FROM write_permits WHERE permit_id=?',
                                   (permit_id,)).fetchone()
        if existing:
            if (existing['object_id'] != object_id or existing['target_id'] != target_id
                    or existing['effect_id'] != effect_id
                    or existing['intent_digest'] != intent_digest):
                raise PermitConflict('permit_id was already issued for a different write')
            return dict(existing)
        with self.db:
            self.db.execute('''INSERT INTO write_permits
                (permit_id,object_id,generation,epoch,controller_id,target_id,
                 intent_digest,effect_id,issued_at,status,disposition)
                VALUES (?,?,?,?,?,?,?,?,?,'issued','outstanding')''',
                            (permit_id, object_id, generation, lease['epoch'], controller_id,
                             target_id, intent_digest, effect_id, at_time))
        return dict(self.db.execute('SELECT * FROM write_permits WHERE permit_id=?',
                                    (permit_id,)).fetchone())

    def permit(self, permit_id: str) -> dict | None:
        row = self.db.execute('SELECT * FROM write_permits WHERE permit_id=?',
                              (permit_id,)).fetchone()
        return dict(row) if row else None

    def permits(self, object_id: str) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM write_permits WHERE object_id=? ORDER BY issued_at,permit_id',
            (object_id,)).fetchall()]

    def controller_for_permit(self, permit_id: str) -> str | None:
        """Resolve the controller that signed a permit (authority-side lookup)."""
        row = self.db.execute('SELECT controller_id FROM write_permits WHERE permit_id=?',
                              (permit_id,)).fetchone()
        return row['controller_id'] if row else None

    def authorize_commit(self, permit_id: str, effect_id: str, receipt_id: str,
                         at_time: int) -> dict:
        """Decide-and-reserve in one control-database transaction.

        A reservation is valid only for this exact (permit, effect, receipt)
        triple and only while the permit's epoch is the active lease.  A
        handoff takes the same write lock, so an old permit can never pass this
        check and still commit after ownership has moved.
        """
        fenced = False
        conflict = None
        with self.db:
            lease = self.db.execute('SELECT * FROM controller_leases WHERE object_id='
                                    '(SELECT object_id FROM write_permits WHERE permit_id=?)',
                                    (permit_id,)).fetchone()
            permit = self.db.execute('SELECT * FROM write_permits WHERE permit_id=?',
                                     (permit_id,)).fetchone()
            if not permit:
                raise UnknownPermit(f'unknown permit {permit_id}')
            if not lease or lease['status'] != 'active' or permit['epoch'] != lease['epoch']:
                self.db.execute('''UPDATE write_permits SET disposition='fenced'
                    WHERE permit_id=? AND disposition='outstanding' ''', (permit_id,))
                fenced = True
            else:
                if permit['effect_id'] != effect_id:
                    conflict = 'permit cannot be retried with a different effect_id'
                else:
                    prior = self.db.execute(
                        'SELECT * FROM commit_reservations WHERE effect_id=?',
                        (effect_id,)).fetchone()
                    if prior:
                        if prior['receipt_id'] != receipt_id or prior['permit_id'] != permit_id:
                            conflict = 'effect already reserved for another receipt/permit'
                        # identical retry: return the existing reservation below
                    else:
                        self.db.execute('''INSERT INTO commit_reservations
                            (effect_id,permit_id,object_id,generation,epoch,target_id,
                             receipt_id,at_time,status)
                            VALUES (?,?,?,?,?,?,?,?,'reserved')''',
                                        (effect_id, permit_id, permit['object_id'],
                                         permit['generation'], permit['epoch'],
                                         permit['target_id'], receipt_id, at_time))
                        self.db.execute(
                            "UPDATE write_permits SET status='reserved' WHERE permit_id=?",
                            (permit_id,))
        if fenced:
            raise FencedPermit('lease epoch fenced by controller handoff')
        if conflict:
            raise PermitConflict(conflict)
        return dict(self.db.execute('SELECT * FROM commit_reservations WHERE effect_id=?',
                                    (effect_id,)).fetchone())

    def note_permit_committed(self, permit_id: str, at_time: int) -> dict:
        permit = self.permit(permit_id)
        if not permit:
            raise UnknownPermit(f'unknown permit {permit_id}')
        with self.db:
            self.db.execute('''UPDATE write_permits SET status='committed',
                disposition='committed' WHERE permit_id=? AND status IN ('reserved','committed')''',
                            (permit_id,))
            self.db.execute("UPDATE commit_reservations SET status='committed' WHERE permit_id=?",
                            (permit_id,))
        return self.permit(permit_id)

    def begin_handoff(self, object_id: str, new_controller: str, at_time: int) -> int:
        lease = self.lease(object_id)
        if not lease:
            raise LeaseError('cannot hand off a lease that was never granted')
        new_epoch = lease['epoch'] + 1
        with self.db:
            self.db.execute('''INSERT OR IGNORE INTO handoff_events
                (object_id,epoch,old_controller,new_controller,generation,at_time,phase)
                VALUES (?,?,?,?,?,?,'begin')''',
                            (object_id, new_epoch, lease['controller_id'], new_controller,
                             lease['generation'], at_time))
            self.db.execute("UPDATE controller_leases SET status='fenced',fenced_at=? "
                            "WHERE object_id=? AND status='active'", (at_time, object_id))
        return new_epoch

    def complete_handoff(self, object_id: str, new_controller: str, generation: int,
                         at_time: int) -> dict:
        lease = self.lease(object_id)
        if not lease:
            raise LeaseError('cannot complete handoff without a prior lease')
        # begin_handoff records epoch N+1 while leaving the lease row on epoch N
        # (status 'fenced'), so completion always targets lease.epoch + 1 and is
        # safe to re-run after a restart in the middle of a handoff.
        new_epoch = lease['epoch'] + 1
        begin = self.db.execute('''SELECT * FROM handoff_events WHERE object_id=? AND epoch=?
            AND phase='begin' ''', (object_id, new_epoch)).fetchone()
        if not begin:
            raise LeaseError('handoff was never begun for this epoch')
        with self.db:
            self.db.execute('''INSERT INTO controller_leases
                (object_id,epoch,controller_id,generation,status,granted_at,fenced_at)
                VALUES (?,?,?,?,'active',?,NULL)
                ON CONFLICT(object_id) DO UPDATE SET epoch=excluded.epoch,
                  controller_id=excluded.controller_id, generation=excluded.generation,
                  status='active', granted_at=excluded.granted_at, fenced_at=NULL''',
                            (object_id, new_epoch, new_controller, generation, at_time))
            self.db.execute('''INSERT OR IGNORE INTO handoff_events
                (object_id,epoch,old_controller,new_controller,generation,at_time,phase)
                VALUES (?,?,?,?,?,?,'complete')''',
                            (object_id, new_epoch, begin['old_controller'], new_controller,
                             generation, at_time))
        return self.lease(object_id)

    def handoffs(self, object_id: str) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM handoff_events WHERE object_id=? ORDER BY epoch,phase',
            (object_id,)).fetchall()]

    def record_effect_attestation(self, *, effect_id: str, object_id: str, generation: int,
                                  epoch: int, target_id: str, controller_id: str,
                                  intent_digest: str, receipt_id: str, committed_at: int,
                                  recorded_at: int, disposition: str = 'foreign-late',
                                  permit_id: str | None = None) -> dict:
        old = self.db.execute('SELECT * FROM effect_attestations WHERE effect_id=?',
                              (effect_id,)).fetchone()
        if old:
            if (old['object_id'] != object_id or old['target_id'] != target_id
                    or old['receipt_id'] != receipt_id):
                raise PermitConflict('attestation effect_id reused for a different write')
            return dict(old)
        with self.db:
            self.db.execute('''INSERT INTO effect_attestations
                (effect_id,object_id,generation,epoch,target_id,controller_id,intent_digest,
                 receipt_id,committed_at,recorded_at,disposition,permit_id)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                            (effect_id, object_id, generation, epoch, target_id, controller_id,
                             intent_digest, receipt_id, committed_at, recorded_at, disposition,
                             permit_id))
        return dict(self.db.execute('SELECT * FROM effect_attestations WHERE effect_id=?',
                                    (effect_id,)).fetchone())

    def adopt_attestations(self, object_id: str, generation: int,
                           intent_digest: str) -> list[dict]:
        """Adopt committed effects that match the current generation/intent.

        Attestations with a different generation or intent digest stay
        ``foreign-late`` forever: they are retained as evidence and can never
        complete the current ticket, and nothing here deletes them.
        """
        adopted = []
        with self.db:
            rows = self.db.execute('''SELECT * FROM effect_attestations
                WHERE object_id=? AND generation=? ORDER BY committed_at,effect_id''',
                                   (object_id, generation)).fetchall()
            for row in rows:
                if row['disposition'] == 'foreign-late' and row['intent_digest'] == intent_digest:
                    self.db.execute(
                        "UPDATE effect_attestations SET disposition='adopted' WHERE effect_id=?",
                        (row['effect_id'],))
                    if row['permit_id']:
                        self.db.execute(
                            "UPDATE write_permits SET disposition='adopted' WHERE permit_id=? "
                            "AND disposition != 'committed'", (row['permit_id'],))
                    adopted.append(row['effect_id'])
        return adopted

    def attestations(self, object_id: str) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM effect_attestations WHERE object_id=? ORDER BY committed_at,effect_id',
            (object_id,)).fetchall()]

    def reservations(self, object_id: str) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM commit_reservations WHERE object_id=? ORDER BY at_time,effect_id',
            (object_id,)).fetchall()]


def intent_digest(spec: dict) -> str:
    """Stable identity of a tuning intent across controllers and retries."""
    return hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
