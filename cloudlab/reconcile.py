"""Generation-aware reconciliation queue with retry, terminal accounting, and
write-authority handoff.

The first half of this module is the original reconcile book: desired
generations, retry tickets, attempt receipts, terminal outcomes and isolation
replays.  The second half adds the write-authority handoff that makes a
generation's *effects* safe when the reconciling controller changes.

Trust boundary of the handoff protocol
--------------------------------------
Write authority is enforced by a **generation/lease fence local to each
target** (see :mod:`cloudlab.effect_target`).  A permit carries the object,
generation, spec digest and the controller lease epoch that issued it.  The
only place a permit becomes a write effect is ``Target.commit``, which re-reads
the target's own fence and inserts the effect in the *same* SQLite transaction.
No cached or online control-plane answer is ever reused for a later commit.

Takeover therefore works like this:

1. a new controller acquires a strictly newer lease epoch for the object;
2. it installs the new fence ``(object, generation, epoch)`` on every target
   over the management channel and collects their acknowledgements;
3. only once *every* target acknowledged may a permit for the new epoch be
   issued (``handoff`` state ``ready``); otherwise the generation is reported
   ``waiting`` -- never recovered;
4. an old permit is refused by the target fence even though it passed the
   issuance check earlier, and the refusal is retained as evidence.

The control database and each target database are independent SQLite
connections; no transaction spans them.
"""

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from typing import Optional

from .effect_target import Target, TargetPaused, TargetRefusal, TargetUnavailable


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


def _digest(spec: dict) -> str:
    return hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()


class ReconcileBook:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        # Control-plane authority (the tables this book writes) can be made
        # unreachable to model a partitioned authority service.  When it is
        # unreachable no new permit may be issued or committed.
        self.authority_available = True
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

        -- write-authority handoff state ------------------------------------
        CREATE TABLE IF NOT EXISTS controller_leases (
          object_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL,
          controller_id TEXT NOT NULL, acquired_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS effect_permits (
          permit_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL,
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          spec_digest TEXT NOT NULL, lease_epoch INTEGER NOT NULL,
          lease_id TEXT NOT NULL, issued_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS effect_handoffs (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          lease_epoch INTEGER NOT NULL, updated_at INTEGER NOT NULL,
          PRIMARY KEY(object_id,generation));
        CREATE TABLE IF NOT EXISTS effect_fence_acks (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          target_name TEXT NOT NULL, lease_epoch INTEGER NOT NULL,
          status TEXT NOT NULL, reason TEXT NOT NULL, updated_at INTEGER NOT NULL,
          PRIMARY KEY(object_id,generation,target_name));
        CREATE TABLE IF NOT EXISTS effect_receipts (
          receipt_id TEXT PRIMARY KEY, permit_id TEXT NOT NULL,
          target_name TEXT NOT NULL, object_id TEXT NOT NULL,
          generation INTEGER NOT NULL, lease_epoch INTEGER NOT NULL,
          outcome TEXT NOT NULL, effect_id TEXT, reason TEXT NOT NULL,
          at_time INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS effect_dispositions (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          target_name TEXT NOT NULL, permit_id TEXT NOT NULL, receipt_id TEXT NOT NULL,
          outcome TEXT NOT NULL, effect_id TEXT, reason TEXT NOT NULL,
          at_time INTEGER NOT NULL,
          UNIQUE(object_id,generation,target_name,permit_id,receipt_id,outcome));
        CREATE TABLE IF NOT EXISTS effect_attempts (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          target_name TEXT NOT NULL, permit_id TEXT, receipt_id TEXT,
          error_class TEXT, at_time INTEGER NOT NULL,
          PRIMARY KEY(object_id,generation,target_name));
        """)

    # -- original desired-generation accounting --------------------------
    def submit(self, object_id: str, generation: int, spec: dict, at_time: int,
               budget: int = 3) -> Ticket:
        if generation < 1 or budget < 1:
            raise ReconcileError('invalid generation or retry budget')
        digest = _digest(spec)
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
        latest = self.latest_generation(object_id)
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
        if row:
            return dict(row)
        handoff = self.handoff(object_id, generation)
        ticket = self.ticket(object_id, generation)
        if ticket.status == 'superseded' and (not handoff or handoff['status'] != 'recovered'):
            # A newer desired generation retired this one; a stale handoff does
            # not resurrect it as an active outcome.
            return {'object_id': object_id, 'generation': generation,
                    'status': 'superseded', 'effect_id': None,
                    'reason': ticket.reason}
        if handoff:
            return {'object_id': object_id, 'generation': generation,
                    'status': handoff['status'], 'effect_id': None,
                    'reason': handoff['reason']}
        return {'object_id': object_id, 'generation': generation,
                'status': ticket.status, 'reason': ticket.reason}

    # -- authority availability -----------------------------------------
    def set_authority_available(self, available: bool) -> None:
        self.authority_available = bool(available)

    def _require_authority(self) -> None:
        if not self.authority_available:
            raise ReconcileError('control authority unreachable')

    # -- desired-generation helpers --------------------------------------
    def latest_generation(self, object_id: str) -> Optional[int]:
        return self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                               (object_id,)).fetchone()[0]

    def spec_digest(self, object_id: str, generation: int) -> str:
        row = self.db.execute('SELECT spec_digest FROM desired_generations WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row:
            raise ReconcileError('desired generation absent')
        return row['spec_digest']

    # -- controller leases -----------------------------------------------
    def acquire_lease(self, object_id: str, controller_id: str, now: int,
                      steal: bool = True) -> int:
        """Acquire (or discover) the object's lease.

        A different controller takes a strictly newer epoch unless ``steal`` is
        false, in which case it learns the current epoch and remains stale
        (used to model an old controller coming back after a takeover).
        """
        self._require_authority()
        row = self.db.execute('SELECT * FROM controller_leases WHERE object_id=?',
                              (object_id,)).fetchone()
        if row and row['controller_id'] == controller_id:
            return row['epoch']
        if row is not None and not steal:
            return row['epoch']
        epoch = (row['epoch'] + 1) if row else 1
        with self.db:
            self.db.execute('''INSERT INTO controller_leases VALUES (?,?,?,?)
                ON CONFLICT(object_id) DO UPDATE SET epoch=excluded.epoch,
                controller_id=excluded.controller_id, acquired_at=excluded.acquired_at''',
                (object_id, epoch, controller_id, now))
        return epoch

    def current_lease(self, object_id: str) -> Optional[dict]:
        row = self.db.execute('SELECT * FROM controller_leases WHERE object_id=?',
                              (object_id,)).fetchone()
        return dict(row) if row else None

    def lease_valid(self, object_id: str, controller_id: str, epoch: int) -> bool:
        row = self.current_lease(object_id)
        return bool(row and row['controller_id'] == controller_id and row['epoch'] == epoch)

    # -- handoff state ---------------------------------------------------
    def set_handoff(self, object_id: str, generation: int, status: str,
                    reason: str, lease_epoch: int, now: int) -> dict:
        with self.db:
            self.db.execute('''INSERT INTO effect_handoffs
                (object_id,generation,status,reason,lease_epoch,updated_at)
                VALUES (?,?,?,?,?,?)
                ON CONFLICT(object_id,generation) DO UPDATE SET
                status=excluded.status, reason=excluded.reason,
                lease_epoch=excluded.lease_epoch, updated_at=excluded.updated_at''',
                (object_id, generation, status, reason, lease_epoch, now))
        return self.handoff(object_id, generation)

    def handoff(self, object_id: str, generation: int) -> Optional[dict]:
        row = self.db.execute('SELECT * FROM effect_handoffs WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        return dict(row) if row else None

    def record_fence_ack(self, object_id: str, generation: int, target_name: str,
                         lease_epoch: int, status: str, reason: str, now: int) -> dict:
        with self.db:
            self.db.execute('''INSERT INTO effect_fence_acks
                (object_id,generation,target_name,lease_epoch,status,reason,updated_at)
                VALUES (?,?,?,?,?,?,?)
                ON CONFLICT(object_id,generation,target_name) DO UPDATE SET
                lease_epoch=excluded.lease_epoch, status=excluded.status,
                reason=excluded.reason, updated_at=excluded.updated_at''',
                (object_id, generation, target_name, lease_epoch, status, reason, now))
        return self.fence_ack(object_id, generation, target_name)

    def fence_ack(self, object_id: str, generation: int, target_name: str) -> Optional[dict]:
        row = self.db.execute('''SELECT * FROM effect_fence_acks
            WHERE object_id=? AND generation=? AND target_name=?''',
            (object_id, generation, target_name)).fetchone()
        return dict(row) if row else None

    def fence_acks(self, object_id: str, generation: int) -> list:
        return [dict(r) for r in self.db.execute('''SELECT * FROM effect_fence_acks
            WHERE object_id=? AND generation=? ORDER BY target_name''',
            (object_id, generation))]

    # -- permits ---------------------------------------------------------
    def create_permit(self, object_id: str, generation: int, lease_epoch: int,
                      lease_id: str, now: int, receipt_id: Optional[str] = None) -> dict:
        digest = self.spec_digest(object_id, generation)
        permit_id = 'permit:%s:g%d:e%d' % (object_id, generation, lease_epoch)
        receipt = receipt_id or 'receipt:%s:g%d:e%d' % (object_id, generation, lease_epoch)
        old = self.permit_by_id(permit_id)
        if old:
            if (old['object_id'] != object_id or old['generation'] != generation
                    or old['spec_digest'] != digest or old['lease_epoch'] != lease_epoch
                    or old['lease_id'] != lease_id):
                raise ReconcileError('permit id reused for a different authority')
            return old
        with self.db:
            self.db.execute('INSERT INTO effect_permits VALUES (?,?,?,?,?,?,?,?)',
                            (permit_id, receipt, object_id, generation, digest,
                             lease_epoch, lease_id, now))
        return self.permit_by_id(permit_id)

    def permit_by_id(self, permit_id: str) -> Optional[dict]:
        row = self.db.execute('SELECT * FROM effect_permits WHERE permit_id=?',
                              (permit_id,)).fetchone()
        return dict(row) if row else None

    def permits(self, object_id: str, generation: Optional[int] = None) -> list:
        if generation is None:
            rows = self.db.execute('SELECT * FROM effect_permits WHERE object_id=? ORDER BY issued_at,permit_id',
                                   (object_id,))
        else:
            rows = self.db.execute('''SELECT * FROM effect_permits
                WHERE object_id=? AND generation=? ORDER BY issued_at,permit_id''',
                (object_id, generation))
        return [dict(r) for r in rows]

    # -- receipts / dispositions / attempts ------------------------------
    def record_effect_receipt(self, receipt_id: str, permit_id: str, target_name: str,
                              object_id: str, generation: int, lease_epoch: int,
                              outcome: str, effect_id: Optional[str], reason: str,
                              now: int) -> dict:
        with self.db:
            self.db.execute('''INSERT OR IGNORE INTO effect_receipts
                (receipt_id,permit_id,target_name,object_id,generation,lease_epoch,
                 outcome,effect_id,reason,at_time)
                VALUES (?,?,?,?,?,?,?,?,?,?)''',
                (receipt_id, permit_id, target_name, object_id, generation,
                 lease_epoch, outcome, effect_id, reason, now))
        return dict(self.db.execute('SELECT * FROM effect_receipts WHERE receipt_id=?',
                                    (receipt_id,)).fetchone())

    def effect_receipts(self, object_id: str, generation: int) -> list:
        return [dict(r) for r in self.db.execute('''SELECT * FROM effect_receipts
            WHERE object_id=? AND generation=? ORDER BY at_time,receipt_id''',
            (object_id, generation))]

    def record_disposition(self, object_id: str, generation: int, target_name: str,
                           permit_id: Optional[str], receipt_id: Optional[str],
                           outcome: str, effect_id: Optional[str], reason: str,
                           now: int) -> dict:
        """Record one outcome for a (permit, receipt) pair.

        Replay of the *same* pair with the same outcome is idempotent; a
        changed outcome is a protocol error rather than a silent overwrite, so
        an earlier blocked/committed fact cannot be erased by a later call.
        """
        permit_id = permit_id or ''
        receipt_id = receipt_id or ''
        existing = self.db.execute('''SELECT * FROM effect_dispositions
            WHERE object_id=? AND generation=? AND target_name=?
              AND permit_id=? AND receipt_id=? AND outcome=?''',
            (object_id, generation, target_name, permit_id, receipt_id, outcome)).fetchone()
        if existing:
            return dict(existing)
        with self.db:
            self.db.execute('''INSERT INTO effect_dispositions
                (object_id,generation,target_name,permit_id,receipt_id,outcome,
                 effect_id,reason,at_time)
                VALUES (?,?,?,?,?,?,?,?,?)''',
                (object_id, generation, target_name, permit_id, receipt_id,
                 outcome, effect_id, reason, now))
        return dict(self.db.execute('''SELECT * FROM effect_dispositions
            WHERE object_id=? AND generation=? AND target_name=?
              AND permit_id=? AND receipt_id=? AND outcome=?''',
            (object_id, generation, target_name, permit_id, receipt_id, outcome)).fetchone())

    def dispositions(self, object_id: str, generation: int) -> list:
        return [dict(r) for r in self.db.execute('''SELECT * FROM effect_dispositions
            WHERE object_id=? AND generation=? ORDER BY id''',
            (object_id, generation))]

    def record_effect_attempt(self, object_id: str, generation: int, target_name: str,
                              permit_id: Optional[str], receipt_id: Optional[str],
                              error_class: Optional[str], now: int) -> None:
        with self.db:
            self.db.execute('''INSERT INTO effect_attempts
                (object_id,generation,target_name,permit_id,receipt_id,error_class,at_time)
                VALUES (?,?,?,?,?,?,?)
                ON CONFLICT(object_id,generation,target_name) DO UPDATE SET
                permit_id=excluded.permit_id, receipt_id=excluded.receipt_id,
                error_class=excluded.error_class, at_time=excluded.at_time''',
                (object_id, generation, target_name, permit_id, receipt_id,
                 error_class, now))

    def effect_attempts(self, object_id: str, generation: int) -> list:
        return [dict(r) for r in self.db.execute('''SELECT * FROM effect_attempts
            WHERE object_id=? AND generation=? ORDER BY target_name''',
            (object_id, generation))]

    def record_effect_terminal(self, object_id: str, generation: int, status: str,
                               effect_id: Optional[str], reason: str, now: int) -> dict:
        """Persist the generation's terminal attribution.

        An already-recorded success is never overwritten by a later, weaker
        status: prior attribution survives takeover and repeated dispatch.
        """
        existing = self.db.execute('SELECT * FROM terminal_outcomes WHERE object_id=? AND generation=?',
                                   (object_id, generation)).fetchone()
        if existing and existing['status'] in ('succeeded', 'recovered') and status not in ('succeeded', 'recovered'):
            return dict(existing)
        with self.db:
            self.db.execute('''INSERT INTO terminal_outcomes VALUES (?,?,?,?,?)
                ON CONFLICT(object_id,generation) DO UPDATE SET
                status=excluded.status, effect_id=excluded.effect_id, reason=excluded.reason''',
                (object_id, generation, status, effect_id, reason))
            self.db.execute('''UPDATE queue_tickets SET status=?, reason=?
                WHERE object_id=? AND generation=? AND status IN ('queued','waiting')''',
                (status, reason, object_id, generation))
        return dict(self.db.execute('SELECT * FROM terminal_outcomes WHERE object_id=? AND generation=?',
                                    (object_id, generation)).fetchone())


class WriteController:
    """A controller identity driving write-authority handoff for one object.

    Two instances (old and new controller) share the same book and targets.
    Every externally visible protocol step -- lease acquisition, fence
    installation, permit issuance, target receive, target commit, receipt
    collection and takeover advancement -- is a separate callable method.
    """

    def __init__(self, book: ReconcileBook, object_id: str, controller_id: str,
                 targets: dict):
        self.book = book
        self.object_id = object_id
        self.controller_id = controller_id
        self.targets = dict(targets)
        self.epoch: Optional[int] = None

    # -- identity --------------------------------------------------------
    def acquire(self, now: int, steal: bool = True) -> int:
        """Acquire (or discover) the object's lease.

        ``steal=True`` performs a real takeover with a strictly newer epoch.
        ``steal=False`` models a returning old controller: if another
        controller holds the lease it only learns the current epoch and stays
        stale.
        """
        self.epoch = self.book.acquire_lease(self.object_id, self.controller_id, now, steal=steal)
        return self.epoch

    def _lease(self) -> int:
        if self.epoch is None:
            raise ReconcileError('controller has not acquired a lease')
        return self.epoch

    def lease_valid(self) -> bool:
        return (self.epoch is not None
                and self.book.lease_valid(self.object_id, self.controller_id, self.epoch))

    def _require_live_lease(self) -> int:
        self.book._require_authority()
        epoch = self._lease()
        if not self.book.lease_valid(self.object_id, self.controller_id, epoch):
            raise ReconcileError('stale controller lease cannot write')
        return epoch

    # -- fence / takeover ------------------------------------------------
    def install_fence(self, target_name: str, generation: int, now: int) -> dict:
        """Advance one target's fence to this controller's epoch (management channel)."""
        epoch = self._require_live_lease()
        target = self._target(target_name)
        digest = self.book.spec_digest(self.object_id, generation)
        try:
            target.set_fence(self.object_id, generation, digest, epoch, now)
        except TargetUnavailable as exc:
            return self.book.record_fence_ack(self.object_id, generation, target_name,
                                              epoch, 'unreachable', str(exc), now)
        return self.book.record_fence_ack(self.object_id, generation, target_name,
                                          epoch, 'acked', 'fence advanced', now)

    def refresh_handoff(self, generation: int, now: int) -> dict:
        """Install/verify the fence on every target and recompute handoff state.

        This is the takeover advancement step.  The generation becomes
        ``ready`` only when every target durably acknowledges the current
        epoch's fence; otherwise it is ``waiting``.
        """
        epoch = self._require_live_lease()
        digest = self.book.spec_digest(self.object_id, generation)
        acks = {}
        for name, target in self.targets.items():
            fence = target.fence(self.object_id)
            if (fence and fence['generation'] == generation
                    and fence['spec_digest'] == digest
                    and fence['lease_epoch'] == epoch):
                self.book.record_fence_ack(self.object_id, generation, name, epoch,
                                           'acked', 'fence already current', now)
                acks[name] = 'acked'
                continue
            try:
                target.set_fence(self.object_id, generation, digest, epoch, now)
            except TargetUnavailable as exc:
                self.book.record_fence_ack(self.object_id, generation, name, epoch,
                                           'unreachable', str(exc), now)
                acks[name] = 'unreachable'
            except ValueError as exc:
                self.book.record_fence_ack(self.object_id, generation, name, epoch,
                                           'conflict', str(exc), now)
                acks[name] = 'conflict'
            else:
                self.book.record_fence_ack(self.object_id, generation, name, epoch,
                                           'acked', 'fence advanced', now)
                acks[name] = 'acked'
        ready = all(status == 'acked' for status in acks.values())
        status = 'ready' if ready else 'waiting'
        if ready:
            reason = 'all target fences acknowledge generation %d under lease epoch %d' % (
                generation, epoch)
        else:
            bad = sorted(n for n, s in acks.items() if s != 'acked')
            reason = 'target fence not acknowledged by: %s' % ', '.join(bad)
        self.book.set_handoff(self.object_id, generation, status, reason, epoch, now)
        return {'status': status, 'reason': reason, 'lease_epoch': epoch, 'acks': acks}

    def acknowledge(self, target_name: str, generation: int, now: int) -> dict:
        """Retry one target's fence acknowledgement, then recompute state."""
        self.install_fence(target_name, generation, now)
        return self.refresh_handoff(generation, now)

    def advance(self, generation: int, now: int) -> dict:
        return self.refresh_handoff(generation, now)

    # -- permit issuance -------------------------------------------------
    def issue(self, generation: int, now: int, receipt_id: Optional[str] = None) -> dict:
        epoch = self._require_live_lease()
        latest = self.book.latest_generation(self.object_id)
        if generation != latest:
            raise ReconcileError('permit generation is not latest desired generation')
        handoff = self.book.handoff(self.object_id, generation)
        if not handoff or handoff['status'] != 'ready' or handoff['lease_epoch'] != epoch:
            raise ReconcileError('target fence handoff is not complete for this lease')
        return self.book.create_permit(self.object_id, generation, epoch,
                                       self.controller_id, now, receipt_id)

    # -- per-target delivery and commit ----------------------------------
    def deliver(self, permit: dict, target_name: str, now: int,
                receipt_id: Optional[str] = None) -> dict:
        receipt_id = receipt_id or ('%s:%s' % (permit['receipt_id'], target_name))
        target = self._target(target_name)
        self.book.record_effect_attempt(self.object_id, permit['generation'], target_name,
                                        permit['permit_id'], receipt_id, None, now)
        try:
            result = target.receive(permit, receipt_id, now)
        except TargetUnavailable as exc:
            self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                         permit['permit_id'], receipt_id, 'unavailable',
                                         None, str(exc), now)
            return {'outcome': 'unavailable', 'reason': str(exc), 'target': target_name}
        except TargetRefusal as exc:
            self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                         permit['permit_id'], receipt_id, 'blocked',
                                         None, str(exc), now)
            return {'outcome': 'blocked', 'reason': str(exc), 'target': target_name}
        return {'outcome': 'accepted', 'already_received': result['already_received'],
                'target': target_name, 'receipt_id': receipt_id,
                'permit_id': permit['permit_id']}

    def commit(self, permit: dict, target_name: str, now: int,
               receipt_id: Optional[str] = None, record_receipt: bool = True) -> dict:
        """Commit a permit at one target.  The target's fence is authoritative.

        ``record_receipt=False`` models the target committing while the receipt
        back to the controller is lost; the target-side evidence still exists.
        """
        receipt_id = receipt_id or ('%s:%s' % (permit['receipt_id'], target_name))
        target = self._target(target_name)
        if not self.book.authority_available:
            # The controller's own authority store is unreachable: stop writing
            # rather than rely on a remembered lease.  Targets are untouched.
            return {'outcome': 'authority-unavailable',
                    'reason': 'control authority unreachable',
                    'target': target_name, 'permit_id': permit['permit_id'],
                    'receipt_id': receipt_id}
        # The target's local fence is the authority: do *not* pre-judge the
        # permit here with a control-plane lease check, because that answer
        # could be stale by the time the effect is written.  The target
        # re-reads its fence and writes the effect in one transaction below.
        try:
            result = target.commit(permit, receipt_id, now)
        except TargetRefusal as exc:
            self.book.record_effect_attempt(self.object_id, permit['generation'], target_name,
                                            permit['permit_id'], receipt_id, 'permanent', now)
            self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                         permit['permit_id'], receipt_id, 'blocked', None,
                                         str(exc), now)
            if record_receipt:
                self.book.record_effect_receipt(receipt_id, permit['permit_id'], target_name,
                                                self.object_id, permit['generation'],
                                                permit['lease_epoch'], 'blocked', None,
                                                str(exc), now)
            return {'outcome': 'blocked', 'reason': str(exc), 'target': target_name,
                    'permit_id': permit['permit_id'], 'receipt_id': receipt_id}
        except TargetPaused as exc:
            self.book.record_effect_attempt(self.object_id, permit['generation'], target_name,
                                            permit['permit_id'], receipt_id, 'transient', now)
            self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                         permit['permit_id'], receipt_id, 'pending', None,
                                         str(exc), now)
            if record_receipt:
                self.book.record_effect_receipt(receipt_id, permit['permit_id'], target_name,
                                                self.object_id, permit['generation'],
                                                permit['lease_epoch'], 'pending', None,
                                                str(exc), now)
            return {'outcome': 'pending', 'reason': str(exc), 'target': target_name}
        except TargetUnavailable as exc:
            self.book.record_effect_attempt(self.object_id, permit['generation'], target_name,
                                            permit['permit_id'], receipt_id, 'transient', now)
            self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                         permit['permit_id'], receipt_id, 'unavailable', None,
                                         str(exc), now)
            if record_receipt:
                self.book.record_effect_receipt(receipt_id, permit['permit_id'], target_name,
                                                self.object_id, permit['generation'],
                                                permit['lease_epoch'], 'unavailable', None,
                                                str(exc), now)
            return {'outcome': 'unavailable', 'reason': str(exc), 'target': target_name}

        # A target commit that succeeded is retained as evidence; the control
        # plane records the target's own effect id.
        disposition = result.outcome
        reason = ('target committed the same intent (already present)'
                  if result.outcome == 'duplicate'
                  else 'target committed effect')
        self.book.record_effect_attempt(self.object_id, permit['generation'], target_name,
                                        permit['permit_id'], receipt_id, None, now)
        self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                     permit['permit_id'], receipt_id, disposition,
                                     result.effect_id, reason, now)
        if record_receipt:
            self.book.record_effect_receipt(receipt_id, permit['permit_id'], target_name,
                                            self.object_id, permit['generation'],
                                            permit['lease_epoch'], disposition,
                                            result.effect_id, reason, now)
        return {'outcome': disposition, 'effect_id': result.effect_id,
                'target': target_name, 'permit_id': permit['permit_id'],
                'receipt_id': receipt_id}

    # -- adoption / late receipts ---------------------------------------
    def adopt(self, target_name: str, generation: int, now: int) -> Optional[dict]:
        """Adopt a target-side effect committed for this intent, without writing."""
        target = self._target(target_name)
        digest = self.book.spec_digest(self.object_id, generation)
        existing = target.commit_for_intent(self.object_id, generation, digest)
        if not existing:
            return None
        receipt_id = 'adopt:%s:%s' % (target_name, existing['effect_id'])
        self.book.record_effect_attempt(self.object_id, generation, target_name,
                                        existing['permit_id'], receipt_id, None, now)
        self.book.record_disposition(self.object_id, generation, target_name,
                                     existing['permit_id'], receipt_id, 'adopted',
                                     existing['effect_id'],
                                     'existing committed effect adopted after takeover', now)
        self.book.record_effect_receipt(receipt_id, existing['permit_id'], target_name,
                                        self.object_id, generation, existing['lease_epoch'],
                                        'adopted', existing['effect_id'],
                                        'existing committed effect adopted after takeover', now)
        return {'outcome': 'adopted', 'effect_id': existing['effect_id'],
                'target': target_name, 'permit_id': existing['permit_id'],
                'receipt_id': receipt_id}

    def record_late_receipt(self, permit: dict, target_name: str, effect_id: str,
                            now: int, receipt_id: Optional[str] = None) -> dict:
        """Record an effect receipt that arrives after takeover.

        It is retained as evidence but never upgrades a generation that was
        not completed through a validated handoff.
        """
        receipt_id = receipt_id or ('late:%s:%s' % (target_name, effect_id))
        self.book.record_effect_receipt(receipt_id, permit['permit_id'], target_name,
                                        self.object_id, permit['generation'],
                                        permit['lease_epoch'], 'late', effect_id,
                                        'effect receipt arrived after authority handoff', now)
        self.book.record_disposition(self.object_id, permit['generation'], target_name,
                                     permit['permit_id'], receipt_id, 'late', effect_id,
                                     'effect receipt arrived after authority handoff', now)
        rows = self.book.effect_receipts(self.object_id, permit['generation'])
        return [r for r in rows if r['receipt_id'] == receipt_id][0]

    # -- full orchestration ----------------------------------------------
    def reconcile(self, generation: int, now: int,
                  receipt_id: Optional[str] = None) -> dict:
        """Advance the handoff and settle the generation if authority permits.

        Returns a structured status; a generation is only ever terminal
        ``succeeded`` when every target holds the effect.  Insufficient
        authority or reachability yields ``waiting`` and is never recorded as
        recovered.  A superseded controller lease yields ``blocked``.
        """
        if not self.book.authority_available:
            return {'status': 'waiting', 'reason': 'control authority unreachable',
                    'generation': generation}
        latest = self.book.latest_generation(self.object_id)
        if generation != latest:
            return {'status': 'blocked', 'reason': 'stale generation cannot execute',
                    'generation': generation}
        if self.epoch is None:
            return {'status': 'blocked', 'reason': 'controller has no lease',
                    'generation': generation}
        terminal = self.book.outcome(self.object_id, generation)
        if terminal.get('status') in ('succeeded', 'recovered'):
            return {'status': terminal['status'], 'reason': 'generation already settled',
                    'generation': generation, 'effect_id': terminal.get('effect_id')}
        if not self.book.lease_valid(self.object_id, self.controller_id, self.epoch):
            return {'status': 'blocked', 'reason': 'stale controller lease cannot write',
                    'generation': generation}
        epoch = self.epoch

        handoff = self.refresh_handoff(generation, now)
        if handoff['status'] != 'ready':
            return {'status': 'waiting', 'reason': handoff['reason'],
                    'generation': generation, 'handoff': handoff}

        # Recover effects that were committed before the receipt reached a
        # controller (adoption), then write the remainder under the new epoch.
        effects = {}
        for name in self.targets:
            adopted = self.adopt(name, generation, now)
            if adopted:
                effects[name] = adopted['effect_id']

        remaining = [name for name in self.targets if name not in effects]
        if remaining:
            permit = self.issue(generation, now, receipt_id)
            pending = []
            for name in remaining:
                delivered = self.deliver(permit, name, now, receipt_id)
                if delivered['outcome'] != 'accepted':
                    pending.append(delivered)
                    continue
                committed = self.commit(permit, name, now, receipt_id)
                if committed['outcome'] in ('committed', 'duplicate'):
                    effects[name] = committed['effect_id']
                else:
                    pending.append(committed)
            if pending:
                blocked = any(p['outcome'] == 'blocked' for p in pending)
                state = 'blocked' if blocked else 'waiting'
                reason = ('target refused the current permit: %s' % pending[0]['reason']
                          if blocked else 'target write channel not ready; handoff retained')
                self.book.set_handoff(self.object_id, generation, state, reason, epoch, now)
                return {'status': state, 'reason': reason, 'generation': generation,
                        'handoff': handoff, 'pending': pending}

        effect_id = ','.join(sorted(set(effects.values())))
        reason = 'effect committed and acknowledged on all targets'
        settled = self.book.record_effect_terminal(self.object_id, generation,
                                                   'succeeded', effect_id, reason, now)
        self.book.set_handoff(self.object_id, generation, 'recovered', reason, epoch, now)
        return {'status': 'succeeded', 'reason': reason, 'generation': generation,
                'effect_id': effect_id, 'effects': effects, 'terminal': settled}

    # -- helpers ---------------------------------------------------------
    def _target(self, name: str):
        try:
            return self.targets[name]
        except KeyError:
            raise ReconcileError('unknown target %r' % (name,))

    def status(self, generation: int) -> dict:
        handoff = self.book.handoff(self.object_id, generation)
        return {
            'object_id': self.object_id,
            'generation': generation,
            'controller_id': self.controller_id,
            'lease_epoch': self.epoch,
            'current_lease': self.book.current_lease(self.object_id),
            'handoff': handoff,
            'fence_acks': self.book.fence_acks(self.object_id, generation),
            'terminal': self.book.outcome(self.object_id, generation),
            'permits': self.book.permits(self.object_id, generation),
            'dispositions': self.book.dispositions(self.object_id, generation),
        }


__all__ = ['ReconcileError', 'Ticket', 'ReconcileBook', 'WriteController',
           'Target', 'TargetUnavailable', 'TargetRefusal', 'TargetPaused']
