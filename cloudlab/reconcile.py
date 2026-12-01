"""Generation-aware reconciliation queue with fair, conserving work claims.

Three quantities are kept separate and are never conflated:

* **actual cost** -- real work units reported through ``progress``.  Settling
  records what ``progress`` actually reported; a caller can never post a
  total into the books after the fact.
* **reserved share** -- the estimate attached to a lease.  It is a hold, not
  performed work, and it is given back when the lease ends, is cancelled, or
  is lost.
* **execution slots** -- a per-tenant limit plus an optional global executor
  limit.  Slots are released on settle, cancel, release, timeout and on
  generation invalidation.  A completed tenant never keeps holding one.

Fairness is **virtual finish time with actual-cost catch-up**.  A tenant's
ordering key is ``(committed + reserved + lost + late debt) / weight``.

* ``committed`` only ever grows, so a timeout re-claim, a cancellation, or a
  new desired generation can never erase the share a tenant already used.
* a reservation makes an about-to-start claim visible before its real cost is
  known, which stops a tenant from queueing a second cheap estimate while a
  first expensive lease is in flight;
* a lost (timed-out) reservation is moved to ``lost`` rather than refunded,
  so re-claiming the same work cannot dilute the cost already incurred;
* late fees become ``late_pending`` / ``late_carried`` debt owned by the
  original executor.  Generation churn never touches it; only an explicit
  settlement (``settle_debt``) can write it off, and always from the same
  executor's account.

``due`` is read-only.  Work is handed out only by ``claim``, which acquires a
lease, holds the estimate, takes an execution slot and returns a lease id.
``progress``, ``settle``, ``cancel`` and ``extend`` are fenced by that lease
and the lease deadline, so a stale executor cannot bill or finish a newer
generation.
"""

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from fractions import Fraction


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


@dataclass(frozen=True)
class Claim:
    object_id: str
    generation: int
    tenant: str
    lease_id: str
    estimate: int


SCHEMA = """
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
  reason TEXT NOT NULL, tenant TEXT NOT NULL,
  PRIMARY KEY(object_id,generation));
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

CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tenant_accounts (
  tenant TEXT PRIMARY KEY, weight INTEGER NOT NULL, limit_leases INTEGER NOT NULL,
  committed INTEGER NOT NULL, reserved INTEGER NOT NULL, lost INTEGER NOT NULL,
  late_pending INTEGER NOT NULL, late_carried INTEGER NOT NULL,
  slots_used INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS claims (
  lease_id TEXT PRIMARY KEY,
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  tenant TEXT NOT NULL, reserved_hold INTEGER NOT NULL,
  hold_remaining INTEGER NOT NULL, charged INTEGER NOT NULL,
  progress_count INTEGER NOT NULL, started_at INTEGER NOT NULL,
  deadline INTEGER NOT NULL, ticket_due INTEGER NOT NULL,
  status TEXT NOT NULL, terminal TEXT, ended_at INTEGER);
CREATE TABLE IF NOT EXISTS progress_receipts (
  lease_id TEXT NOT NULL, seq INTEGER NOT NULL,
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  tenant TEXT NOT NULL, at_time INTEGER NOT NULL, units INTEGER NOT NULL,
  PRIMARY KEY(lease_id,seq));
CREATE TABLE IF NOT EXISTS late_fee_receipts (
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  fee_id TEXT NOT NULL, tenant TEXT NOT NULL,
  amount INTEGER NOT NULL, at_time INTEGER NOT NULL, carried_at INTEGER,
  PRIMARY KEY(object_id,generation,fee_id));
CREATE TABLE IF NOT EXISTS orphaned_reservations (
  lease_id TEXT PRIMARY KEY,
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  tenant TEXT NOT NULL, amount INTEGER NOT NULL,
  released_at INTEGER NOT NULL, reason TEXT NOT NULL);
"""


class ReconcileBook:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA foreign_keys=ON')
        self.db.executescript(SCHEMA)

    # ------------------------------------------------------------------ meta
    def _meta(self, key, value=None):
        if value is not None:
            self.db.execute('INSERT INTO meta(key,value) VALUES (?,?) '
                            'ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                            (key, str(value)))
            return value
        row = self.db.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
        return int(row[0]) if row else 0

    def _tick(self, now: int):
        if now > self._meta('now'):
            self._meta('now', now)

    def clock(self) -> int:
        """Monotonic logical clock used by late receipts and settlements."""
        return self._meta('now')

    # --------------------------------------------------------------- tenants
    def _ensure_tenant(self, name: str):
        self.db.execute('INSERT OR IGNORE INTO tenant_accounts VALUES (?,1,1,0,0,0,0,0,0)',
                        (name,))

    def tenant(self, name: str, weight: int | None = None, limit: int | None = None) -> dict:
        if weight is None and limit is None:
            row = self.db.execute('SELECT * FROM tenant_accounts WHERE tenant=?', (name,)).fetchone()
            if not row:
                raise ReconcileError('unknown tenant')
            return dict(row)
        if weight is not None and weight < 1:
            raise ReconcileError('tenant weight must be positive')
        if limit is not None and limit < 1:
            raise ReconcileError('tenant execution limit must be positive')
        with self.db:
            row = self.db.execute('SELECT * FROM tenant_accounts WHERE tenant=?', (name,)).fetchone()
            if row:
                self.db.execute('UPDATE tenant_accounts SET weight=?,limit_leases=? '
                                'WHERE tenant=?',
                                (weight or row['weight'], limit or row['limit_leases'], name))
            else:
                self.db.execute('INSERT INTO tenant_accounts VALUES (?,?,?,0,0,0,0,0,0)',
                                (name, weight or 1, limit or 1))
        return dict(self.db.execute('SELECT * FROM tenant_accounts WHERE tenant=?',
                                    (name,)).fetchone())

    def tenants(self) -> list[str]:
        return [r[0] for r in self.db.execute('SELECT tenant FROM tenant_accounts '
                                              'ORDER BY tenant')]

    def debt(self, tenant: str) -> int:
        """Outstanding tenant debt, derived rather than stored as a total."""
        row = self.tenant(tenant)
        return row['lost'] + row['late_pending'] + row['late_carried']

    def _fair_key(self, tenant: str) -> Fraction:
        account = self.tenant(tenant)
        weight = max(1, account['weight'])
        consumed = (account['committed'] + account['reserved'] + account['lost']
                    + account['late_pending'] + account['late_carried'])
        return Fraction(consumed, weight)

    # --------------------------------------------------------- desired state
    def submit(self, object_id: str, generation: int, spec: dict, at_time: int,
               budget: int = 3, tenant: str = 'default') -> Ticket:
        if generation < 1 or budget < 1:
            raise ReconcileError('invalid generation or retry budget')
        existing = self.db.execute('SELECT * FROM queue_tickets '
                                   'WHERE object_id=? AND generation=?',
                                   (object_id, generation)).fetchone()
        digest = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
        if existing:
            # Re-submitting a known generation is idempotent, but a changed spec
            # under the same generation is still a conflict.
            prior = self.db.execute('SELECT * FROM desired_generations '
                                    'WHERE object_id=? AND generation=?',
                                    (object_id, generation)).fetchone()
            if prior and prior['spec_digest'] != digest:
                raise ReconcileError('same generation has conflicting desired spec')
            # It must not take a second execution slot or reset incurred cost.
            return self._ticket(existing)
        old = self.db.execute('SELECT * FROM desired_generations '
                              'WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if old:
            if old['spec_digest'] != digest:
                raise ReconcileError('same generation has conflicting desired spec')
            return self.ticket(object_id, generation)
        maximum = self.db.execute('SELECT MAX(generation) FROM desired_generations '
                                  'WHERE object_id=?', (object_id,)).fetchone()[0] or 0
        if generation < maximum:
            raise ReconcileError('late desired generation cannot replace latest')
        with self.db:
            self._tick(at_time)
            self._ensure_tenant(tenant)
            self.db.execute('INSERT INTO desired_generations VALUES (?,?,?,?)',
                            (object_id, generation, digest, json.dumps(spec, sort_keys=True)))
            self.db.execute('INSERT INTO queue_tickets VALUES (?,?,?, ?,0,?,?,?)',
                            (object_id, generation, 'queued', at_time, budget,
                             'new desired generation', tenant))
            for lease in self.db.execute('''SELECT * FROM claims WHERE object_id=?
                    AND generation<? AND status='open' ORDER BY lease_id''',
                                          (object_id, generation)).fetchall():
                self._invalidate(lease, at_time)
            # Any old ticket is superseded, whether it was queued, waiting or
            # leased: an executing generation cannot outlive its successor.
            self.db.execute('''UPDATE queue_tickets SET status=?,reason=?
                WHERE object_id=? AND generation<? AND status IN ('queued','waiting','leased')''',
                            ('superseded', 'new desired generation arrived',
                             object_id, generation))
        return self.ticket(object_id, generation)

    def ticket(self, object_id: str, generation: int) -> Ticket:
        row = self.db.execute('SELECT * FROM queue_tickets WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row:
            raise ReconcileError('ticket not found')
        return self._ticket(row)

    @staticmethod
    def _ticket(row) -> Ticket:
        return Ticket(row['object_id'], row['generation'], row['status'], row['due_at'],
                      row['attempts'], row['reason'])

    def observe(self, object_id: str, generation: int, at_time: int, state: str) -> bool:
        current = self.db.execute('SELECT MAX(generation) FROM desired_generations '
                                  'WHERE object_id=?', (object_id,)).fetchone()[0]
        if current is None:
            raise ReconcileError('desired object absent')
        with self.db:
            self._tick(at_time)
            self.db.execute('INSERT OR IGNORE INTO observations VALUES (?,?,?,?)',
                            (object_id, generation, at_time, state))
        return generation == current

    def tenant_of(self, object_id: str, generation: int) -> str:
        row = self.db.execute('SELECT tenant FROM queue_tickets '
                              'WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        return row['tenant']

    # ----------------------------------------------------------- due / claim
    def due(self, now: int) -> list[Ticket]:
        rows = self.db.execute('''SELECT * FROM queue_tickets
            WHERE status IN ('queued','waiting') AND due_at<=?
            ORDER BY due_at,object_id,generation''', (now,)).fetchall()
        return [self._ticket(r) for r in rows]

    def claim(self, now: int, estimate_fn, max_leases: int | None = None,
              lease_seconds: int = 10) -> list[Claim]:
        """Lease due work in weighted virtual-finish order.

        ``estimate_fn(object_id, generation)`` is used only to size the hold.
        It never becomes actual cost; that only comes from ``progress``.
        """
        if lease_seconds < 1:
            raise ReconcileError('lease duration must be positive')
        open_leases = self.db.execute("SELECT COUNT(*) FROM claims WHERE status='open'"
                                      ).fetchone()[0]
        global_left = None if max_leases is None else max(0, max_leases - open_leases)
        candidates = []
        for ticket in self.due(now):
            tenant = self.tenant_of(ticket.object_id, ticket.generation)
            account = self.tenant(tenant)
            if account['slots_used'] >= account['limit_leases']:
                continue
            estimate = int(estimate_fn(ticket.object_id, ticket.generation))
            if estimate < 1:
                raise ReconcileError('cost estimate must be at least one work unit')
            # Rank by the share already consumed.  The new hold is admitted
            # afterwards so a priority tenant cannot see held cost twice.
            candidates.append((self._fair_key(tenant), ticket.due_at,
                               ticket.object_id, ticket.generation, tenant, estimate))
        candidates.sort(key=lambda c: (c[0], c[1], c[2], c[3]))
        claimed = []
        for _, _, object_id, generation, tenant, estimate in candidates:
            if global_left is not None and global_left <= 0:
                break
            deadline = now + lease_seconds
            with self.db:
                self._tick(now)
                lease_id = self._take(object_id, generation, tenant, now,
                                      estimate, lease_seconds)
                self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,reason=?
                    WHERE object_id=? AND generation=?''',
                                ('leased', deadline, 'work leased to executor',
                                 object_id, generation))
            global_left = None if global_left is None else global_left - 1
            claimed.append(Claim(object_id, generation, tenant, lease_id, estimate))
        return claimed

    def _lease(self, lease_id: str):
        row = self.db.execute('SELECT * FROM claims WHERE lease_id=?', (lease_id,)).fetchone()
        if not row:
            raise ReconcileError('unknown lease')
        return row

    # --------------------------------------------------------------- progress
    def progress(self, lease_id: str, units: int, now: int) -> Ticket:
        """Record one real work step.  Only these units reach the books."""
        if units < 1:
            raise ReconcileError('progress must report a positive work unit')
        lease = self._lease(lease_id)
        if lease['status'] != 'open':
            raise ReconcileError('lease is no longer open')
        if now > lease['deadline']:
            raise ReconcileError('lease deadline passed; work must be re-claimed')
        tenant = lease['tenant']
        offset = min(units, lease['hold_remaining'])
        seq = lease['progress_count'] + 1
        with self.db:
            self._tick(now)
            self.db.execute('INSERT INTO progress_receipts VALUES (?,?,?,?,?,?,?)',
                            (lease_id, seq, lease['object_id'], lease['generation'],
                             tenant, now, units))
            self.db.execute('UPDATE claims SET charged=charged+?, progress_count=?, '
                            'hold_remaining=hold_remaining-? WHERE lease_id=?',
                            (units, seq, offset, lease_id))
            self.db.execute('UPDATE tenant_accounts SET reserved=reserved-?, '
                            'committed=committed+? WHERE tenant=?',
                            (offset, units, tenant))
        return self.ticket(lease['object_id'], lease['generation'])

    def _take(self, object_id: str, generation: int, tenant: str, now: int,
              estimate: int, lease_seconds: int) -> str:
        """Create one lease and hold.  Shared by ``claim`` and legacy ``attempt``."""
        serial = self._meta('lease_serial') + 1
        self._meta('lease_serial', serial)
        lease_id = self._lease_id(object_id, generation, tenant, serial)
        deadline = now + lease_seconds
        due_at = self.ticket(object_id, generation).due_at
        self._tick(now)
        self.db.execute('UPDATE tenant_accounts SET reserved=reserved+? '
                        'WHERE tenant=?', (estimate, tenant))
        self.db.execute('UPDATE tenant_accounts SET slots_used=slots_used+1 '
                        'WHERE tenant=?', (tenant,))
        self.db.execute('INSERT INTO claims VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                        (lease_id, object_id, generation, tenant, estimate, estimate,
                         0, 0, now, deadline, due_at, 'open', None, None))
        return lease_id

    def _lease_id(self, object_id, generation, tenant, serial) -> str:
        digest = hashlib.sha256(json.dumps([object_id, generation, tenant, serial],
                                           sort_keys=True).encode()).hexdigest()
        return 'lease-' + digest[:20]

    # ------------------------------------------------------------- legacy API
    def attempt(self, object_id: str, generation: int, now: int,
                error_class: str | None, effect_id: str | None,
                effect_confirmed: bool = False) -> Ticket:
        """Single-step convenience: take one unit, report it, settle it.

        Kept for callers that model an attempt as one atomic unit.  It still
        bills exactly the work it reported; it cannot post a total.
        """
        ticket = self.ticket(object_id, generation)
        if ticket.status not in ('queued', 'waiting') or ticket.due_at > now:
            raise ReconcileError('ticket not due or no longer active')
        latest = self.db.execute('SELECT MAX(generation) FROM desired_generations '
                                 'WHERE object_id=?', (object_id,)).fetchone()[0]
        if generation != latest:
            raise ReconcileError('stale generation cannot execute')
        # Validate before taking a lease so a rejected attempt changes nothing.
        if error_class not in (None, 'transient', 'permanent'):
            raise ReconcileError('unknown error class')
        if error_class is None and not (effect_id and effect_confirmed):
            raise ReconcileError('success requires confirmed effect ID')
        tenant = self.tenant_of(object_id, generation)
        lease_id = self._take(object_id, generation, tenant, now, 1, 1)
        self.progress(lease_id, 1, now)
        return self.settle(lease_id, now, error_class, effect_id, effect_confirmed)

    # ----------------------------------------------------------- settle path
    def settle(self, lease_id: str, now: int, error_class: str | None,
                effect_id: str | None, effect_confirmed: bool = False) -> Ticket:
        lease = self._lease(lease_id)
        if lease['status'] != 'open':
            raise ReconcileError('lease is no longer open')
        if lease['deadline'] < now:
            raise ReconcileError('lease deadline passed; work must be re-claimed')
        object_id, generation = lease['object_id'], lease['generation']
        ticket = self.ticket(object_id, generation)
        latest = self.db.execute('SELECT MAX(generation) FROM desired_generations '
                                 'WHERE object_id=?', (object_id,)).fetchone()[0]
        if generation != latest:
            raise ReconcileError('stale generation cannot settle')
        if ticket.status not in ('queued', 'waiting', 'leased'):
            raise ReconcileError('ticket not active')
        if error_class not in (None, 'transient', 'permanent'):
            raise ReconcileError('unknown error class')
        if error_class is None and not (effect_id and effect_confirmed):
            raise ReconcileError('success requires confirmed effect ID')
        # Classify the attempt before mutating anything so a rejected settle
        # leaves the lease open and untouched.
        budget = self.db.execute('SELECT budget FROM queue_tickets '
                                 'WHERE object_id=? AND generation=?',
                                 (object_id, generation)).fetchone()[0]
        attempt = ticket.attempts + 1
        if error_class is None:
            status, due, reason = 'succeeded', now, 'effect confirmed'
        elif error_class == 'permanent':
            status, due, reason = 'isolated', now, 'permanent failure'
        elif attempt >= budget:
            status, due, reason = 'isolated', now, 'retry budget exhausted'
        else:
            status, due = 'waiting', now + min(2 ** attempt, 64)
            reason = 'transient retry scheduled'
        # A lease that reported no work may still settle to zero cost -- the
        # attempt happened but produced nothing billable.  It is not a faked
        # total: charged stays at the events actually recorded.
        refund = lease['hold_remaining']
        with self.db:
            self._tick(now)
            self.db.execute('INSERT INTO attempt_receipts VALUES (?,?,?,?,?,?,?)',
                            (object_id, generation, attempt, now,
                             error_class, effect_id, int(effect_confirmed)))
            self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,attempts=?,reason=?
                WHERE object_id=? AND generation=?''',
                            (status, due, attempt, reason, object_id, generation))
            if status in ('succeeded', 'isolated'):
                self.db.execute('INSERT INTO terminal_outcomes VALUES (?,?,?,?,?)',
                                (object_id, generation, status, effect_id, reason))
            # Unused hold is not earned work: give it back.  The slot is freed
            # at the same time so a completed tenant never keeps it.
            self.db.execute('UPDATE claims SET status=?, terminal=?, ended_at=?, '
                            'hold_remaining=0 WHERE lease_id=?',
                            ('settled', status, now, lease_id))
            self.db.execute('UPDATE tenant_accounts SET reserved=reserved-?, '
                            'slots_used=slots_used-1 WHERE tenant=?',
                            (refund, lease['tenant']))
        return self.ticket(object_id, generation)

    # -------------------------------------------------------------- release
    def cancel(self, lease_id: str, now: int, reason: str = 'cancelled by executor') -> int:
        """Give back unearned work only; already reported units stay charged."""
        lease = self._lease(lease_id)
        if lease['status'] == 'settled':
            raise ReconcileError('settled lease cannot be cancelled')
        if lease['status'] != 'open':
            return 0
        refund = lease['hold_remaining']
        ticket_status = 'waiting' if lease['charged'] else 'queued'
        ticket_due = now if lease['charged'] else lease['started_at']
        with self.db:
            self._tick(now)
            self.db.execute('UPDATE claims SET status=?,terminal=?,ended_at=?,'
                            'hold_remaining=0 WHERE lease_id=?',
                            ('cancelled', 'cancelled', now, lease_id))
            self.db.execute('UPDATE tenant_accounts SET reserved=reserved-?, '
                            'slots_used=slots_used-1 WHERE tenant=?',
                            (refund, lease['tenant']))
            self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,reason=?
                WHERE object_id=? AND generation=?''',
                            (ticket_status, ticket_due, reason,
                             lease['object_id'], lease['generation']))
        return refund

    def release(self, lease_id: str, now: int, reason: str = 'lease released without execution') -> int:
        """Abandon a lease that produced no work; no attempt is consumed."""
        lease = self._lease(lease_id)
        if lease['status'] == 'settled':
            raise ReconcileError('settled lease cannot be released')
        if lease['status'] != 'open':
            return 0
        if lease['charged'] > 0:
            raise ReconcileError('lease with real work must be settled or cancelled')
        refund = lease['hold_remaining']
        with self.db:
            self._tick(now)
            self.db.execute('UPDATE claims SET status=?,terminal=?,ended_at=?,'
                            'hold_remaining=0 WHERE lease_id=?',
                            ('released', 'released', now, lease_id))
            self.db.execute('UPDATE tenant_accounts SET reserved=reserved-?, '
                            'slots_used=slots_used-1 WHERE tenant=?',
                            (refund, lease['tenant']))
            self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,reason=?
                WHERE object_id=? AND generation=?''',
                            ('queued', lease['started_at'], reason,
                             lease['object_id'], lease['generation']))
        return refund

    def extend(self, lease_id: str, now: int, lease_seconds: int = 10) -> int:
        """Executor proves it is alive.  A liveness proof is not a re-claim."""
        lease = self._lease(lease_id)
        if lease['status'] != 'open':
            raise ReconcileError('lease is no longer open')
        if now > lease['deadline']:
            raise ReconcileError('lease deadline passed; work must be re-claimed')
        if lease_seconds < 1:
            raise ReconcileError('lease extension must be positive')
        deadline = now + lease_seconds
        with self.db:
            self._tick(now)
            self.db.execute('UPDATE claims SET deadline=? WHERE lease_id=?',
                            (deadline, lease_id))
            self.db.execute('UPDATE queue_tickets SET due_at=? '
                            'WHERE object_id=? AND generation=?',
                            (deadline, lease['object_id'], lease['generation']))
        return deadline

    # -------------------------------------------------- timeout and recovery
    def stale_leases(self, now: int) -> list[str]:
        return [r['lease_id'] for r in self.db.execute(
            "SELECT lease_id FROM claims WHERE status='open' AND deadline<=? "
            'ORDER BY deadline,lease_id', (now,))]

    def expire(self, lease_id: str, now: int, requeue: bool = True) -> dict:
        """Expire a timed-out lease without calling its work free.

        Work already reported through ``progress`` stays charged, and the part
        of the estimate the executor never confirmed becomes ``lost`` pending
        cost rather than a free refund.  The lease row is kept, so re-claim and
        generation churn preserve that incurred share and the same tenant
        cannot make its consumption look smaller by being handed the work
        again.  A cost receipt that arrives after the deadline is still
        accepted through ``late_fee`` and is owed to this executor.
        """
        lease = self._lease(lease_id)
        if lease['status'] != 'open':
            raise ReconcileError('lease is no longer open')
        if now < lease['deadline']:
            raise ReconcileError('lease has not timed out yet')
        # The unconfirmed part of the hold is recoverable pending cost, not a
        # free refund: move it to ``lost`` so re-claiming cannot dilute it.
        incurred = lease['hold_remaining']
        with self.db:
            self._tick(now)
            self.db.execute('INSERT INTO orphaned_reservations VALUES (?,?,?,?,?,?,?)',
                            (lease_id, lease['object_id'], lease['generation'],
                             lease['tenant'], incurred, now, 'lease timed out'))
            self.db.execute('UPDATE claims SET status=?,terminal=?,ended_at=?,'
                            'hold_remaining=0 WHERE lease_id=?',
                            ('expired', 'timeout', now, lease_id))
            self.db.execute('''UPDATE tenant_accounts SET reserved=reserved-?,
                lost=lost+?, slots_used=slots_used-1 WHERE tenant=?''',
                            (incurred, incurred, lease['tenant']))
            if requeue:
                self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,reason=?
                    WHERE object_id=? AND generation=? AND status='leased' ''',
                                ('queued', now, 'lease timed out; incurred cost stays owed',
                                 lease['object_id'], lease['generation']))
        return {'lease_id': lease_id, 'tenant': lease['tenant'],
                'incurred': incurred}

    def reconcile(self, now: int, estimate_fn, max_leases: int | None = None,
                  lease_seconds: int = 10) -> dict:
        """Sweep timeouts (preserving their cost) and then claim due work."""
        expired = [self.expire(lease_id, now) for lease_id in self.stale_leases(now)]
        claims = self.claim(now, estimate_fn, max_leases, lease_seconds)
        return {'expired': expired, 'claims': claims}

    # --------------------------------------------------------- late receipts
    def late_fee(self, object_id: str, generation: int, fee_id: str, tenant: str,
                 amount: int, now: int) -> str:
        """Post a cost receipt that arrived after its generation settled.

        The fee belongs to the executor that ran the work.  It is recorded as
        pending debt for that tenant and is never attached to a later
        generation's estimate or budget.
        """
        if amount < 0:
            raise ReconcileError('late fee cannot be negative')
        if amount == 0:
            raise ReconcileError('late fee must be positive')
        old = self.db.execute('SELECT * FROM late_fee_receipts '
                              'WHERE object_id=? AND generation=? AND fee_id=?',
                              (object_id, generation, fee_id)).fetchone()
        if old:
            return 'carried' if old['carried_at'] is not None else 'pending'
        settled = self.db.execute('SELECT status FROM terminal_outcomes '
                                  'WHERE object_id=? AND generation=?',
                                  (object_id, generation)).fetchone()
        if not settled:
            raise ReconcileError('late fee requires a settled generation')
        owner = self.db.execute('SELECT tenant FROM queue_tickets '
                                'WHERE object_id=? AND generation=?',
                                (object_id, generation)).fetchone()
        # A fee may not be re-attributed away from the executor that ran the
        # generation, so a mismatch is rejected even for a known tenant.
        if not owner or owner['tenant'] != tenant:
            raise ReconcileError('late fee belongs to the original executor only')
        if tenant not in self.tenants():
            raise ReconcileError('late fee must name a known executor tenant')
        with self.db:
            self._tick(now)
            self.db.execute('INSERT INTO late_fee_receipts VALUES (?,?,?,?,?,?,?)',
                            (object_id, generation, fee_id, tenant, amount, now, None))
            self.db.execute('UPDATE tenant_accounts SET late_pending=late_pending+? '
                            'WHERE tenant=?', (amount, tenant))
        return 'pending'

    def carry_late_fees(self, now: int) -> list[dict]:
        """Turn pending late fees into durable debt (never deleted by churn)."""
        rows = self.db.execute('SELECT * FROM late_fee_receipts '
                               'WHERE carried_at IS NULL ORDER BY at_time,object_id,generation,fee_id'
                               ).fetchall()
        carried = []
        for row in rows:
            with self.db:
                self._tick(now)
                self.db.execute('UPDATE late_fee_receipts SET carried_at=? '
                                'WHERE object_id=? AND generation=? AND fee_id=?',
                                (now, row['object_id'], row['generation'], row['fee_id']))
                self.db.execute('UPDATE tenant_accounts SET late_pending=late_pending-?, '
                                'late_carried=late_carried+? WHERE tenant=?',
                                (row['amount'], row['amount'], row['tenant']))
            carried.append(dict(row, carried_at=now))
        return carried

    def settle_debt(self, tenant: str, amount: int | None = None) -> int:
        """Explicit settlement writes off debt for its owner and nobody else.

        Generation churn, timeout, and re-claim never call this; that is what
        makes the debt durable across invalidation.
        """
        account = self.tenant(tenant)
        if amount is None:
            amount = account['late_carried']
        if amount < 0 or amount > account['late_carried']:
            raise ReconcileError('debt settlement exceeds carried debt')
        with self.db:
            self.db.execute('UPDATE tenant_accounts SET late_carried=late_carried-? '
                            'WHERE tenant=?', (amount, tenant))
        return amount

    # ------------------------------------------------------------- internals
    def _invalidate(self, lease, now: int):
        """A newer generation ends an old lease; its pending hold stays owed."""
        incurred = lease['hold_remaining']
        self.db.execute('UPDATE claims SET status=?,terminal=?,ended_at=?,'
                        'hold_remaining=0 WHERE lease_id=?',
                        ('invalidated', 'generation', now, lease['lease_id']))
        self.db.execute('''UPDATE tenant_accounts SET reserved=reserved-?,
            lost=lost+?, slots_used=slots_used-1 WHERE tenant=?''',
                        (incurred, incurred, lease['tenant']))

    def outcome(self, object_id: str, generation: int) -> dict:
        row = self.db.execute('SELECT * FROM terminal_outcomes '
                              'WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if row:
            return dict(row)
        ticket = self.ticket(object_id, generation)
        return {'object_id': object_id, 'generation': generation,
                'status': ticket.status, 'reason': ticket.reason}

    def replay(self, object_id: str, generation: int, replay_id: str, now: int,
               effect_id: str | None, confirmed: bool) -> str:
        row = self.db.execute('SELECT * FROM terminal_outcomes '
                              'WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row or row['status'] != 'isolated':
            raise ReconcileError('only isolated generation can replay')
        old = self.db.execute('''SELECT outcome FROM isolation_replays
            WHERE object_id=? AND generation=? AND replay_id=?''',
                              (object_id, generation, replay_id)).fetchone()
        if old:
            return old['outcome']
        prior = self.db.execute('SELECT effect_id FROM attempt_receipts '
                                'WHERE object_id=? AND effect_id IS NOT NULL',
                                (object_id,)).fetchall()
        if effect_id and any(r['effect_id'] == effect_id for r in prior):
            outcome = 'duplicate-effect-blocked'
        elif not effect_id or not confirmed:
            outcome = 'awaiting-proof'
        else:
            outcome = 'recovered'
        with self.db:
            self._tick(now)
            self.db.execute('INSERT INTO isolation_replays VALUES (?,?,?,?,?)',
                            (object_id, generation, replay_id, now, outcome))
            if outcome == 'recovered':
                self.db.execute('''UPDATE terminal_outcomes SET status=?,effect_id=?,reason=?
                    WHERE object_id=? AND generation=?''',
                                ('recovered', effect_id,
                                 'isolated work recovered with independent effect proof',
                                 object_id, generation))
        return outcome




