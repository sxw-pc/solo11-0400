"""Recompute tenant shares, outstanding debt and wait evidence from receipts.

Nothing here trusts a running total stored in the tenant ledger.  All numbers
are rebuilt from the raw rows -- progress receipts, lease holds and their
outcomes, late fee receipts, late observation receipts, and ticket timestamps --
so a report can be checked independently of the book that wrote it.
"""

from fractions import Fraction


OPEN_CLAIM_STATES = ('open',)


def _rows(db, sql, params):
    return [dict(r) for r in db.execute(sql, params)]


def _generation_states(db, object_id: str) -> list[dict]:
    return _rows(db, '''SELECT q.generation, q.status, q.reason FROM queue_tickets q
        WHERE q.object_id=? ORDER BY q.generation''', (object_id,))


def _claim_shares(db, object_id: str) -> dict:
    """Per-tenant committed, held and lost work for one object."""
    shares = {}
    for claim in _rows(db, 'SELECT * FROM claims WHERE object_id=? ORDER BY lease_id',
                       (object_id,)):
        account = shares.setdefault(claim['tenant'],
                                    {'committed': 0, 'held': 0, 'lost': 0, 'leases': 0})
        account['leases'] += 1
        charged = 0
        for receipt in _rows(db, '''SELECT units FROM progress_receipts
                WHERE lease_id=? ORDER BY seq''', (claim['lease_id'],)):
            charged += receipt['units']
        account['committed'] += charged
        if claim['status'] in OPEN_CLAIM_STATES:
            account['held'] += claim['hold_remaining']
        elif claim['status'] in ('expired', 'invalidated'):
            account['lost'] += claim['hold_remaining']
        elif claim['status'] == 'settled':
            # Settled leases gave back whatever was never earned; it is a hold
            # that ended, not debt.
            pass
    return shares


def _late_receipts(db, object_id: str) -> list[dict]:
    return _rows(db, '''SELECT * FROM late_fee_receipts WHERE object_id=?
        ORDER BY at_time,fee_id''', (object_id,))


def _wait_evidence(db, object_id: str, now: int) -> dict:
    tickets = _rows(db, '''SELECT * FROM queue_tickets WHERE object_id=?
        ORDER BY generation''', (object_id,))
    claims = _rows(db, 'SELECT * FROM claims WHERE object_id=? ORDER BY started_at,lease_id',
                   (object_id,))
    # Queue wait is measured from the ticket's due time (captured on the lease)
    # to the moment it was first leased, so rewriting due_at later cannot hide
    # how long a tenant waited.
    queue_wait = 0
    for claim in claims:
        queue_wait = max(queue_wait, claim['started_at'] - claim['ticket_due'])
    exec_wait = 0
    for claim in claims:
        ended = claim['ended_at'] if claim['ended_at'] is not None else now
        exec_wait = max(exec_wait, ended - claim['started_at'])
    started = [c['started_at'] for c in claims]
    ended = [c['ended_at'] for c in claims if c['ended_at'] is not None]
    return {'tickets': tickets, 'claims': claims,
            'queue_wait': queue_wait, 'max_exec_wait': exec_wait,
            'first_claim': min(started) if started else None,
            'last_end': max(ended) if ended else None}


def _slot_evidence(db, object_id: str, now: int) -> dict:
    """Peak simultaneous leases, counted directly from claim rows.

    A lease occupies a slot at the instant it opens, even if it settles in
    the same logical tick; a lease that already ended at time ``t`` does not
    overlap a new lease opening at ``t``.
    """
    claims = _rows(db, '''SELECT lease_id, started_at, ended_at, tenant FROM claims
        WHERE object_id=? ORDER BY started_at''', (object_id,))
    peak = 0
    per_tenant = {}
    for claim in claims:
        live = [c for c in claims
                if c['started_at'] <= claim['started_at']
                and (c['lease_id'] == claim['lease_id']
                     or c['ended_at'] is None
                     or c['ended_at'] > claim['started_at'])]
        peak = max(peak, len(live))
        same = len([c for c in live if c['tenant'] == claim['tenant']])
        per_tenant[claim['tenant']] = max(per_tenant.get(claim['tenant'], 0), same)
    return {'peak_open_leases': peak, 'peak_by_tenant': per_tenant}


def tenant_reports(db, now: int | None = None) -> dict:
    """Recompute each tenant's share and debt from the raw rows."""
    if now is None:
        row = db.execute("SELECT value FROM meta WHERE key='now'").fetchone()
        now = int(row[0]) if row else 0
    result = {}
    for name, row in ((r['tenant'], dict(r)) for r in db.execute(
            'SELECT * FROM tenant_accounts ORDER BY tenant')):
        committed = held = lost = 0
        for claim in _rows(db, 'SELECT * FROM claims WHERE tenant=? ORDER BY lease_id', (name,)):
            charged = sum(r['units'] for r in _rows(
                db, 'SELECT units FROM progress_receipts WHERE lease_id=?', (claim['lease_id'],)))
            committed += charged
            if claim['status'] in OPEN_CLAIM_STATES:
                held += claim['hold_remaining']
            elif claim['status'] in ('expired', 'invalidated'):
                lost += claim['hold_remaining']
        late_rows = _rows(db, 'SELECT * FROM late_fee_receipts WHERE tenant=? '
                              'ORDER BY at_time,fee_id', (name,))
        pending = sum(r['amount'] for r in late_rows if r['carried_at'] is None)
        carried = sum(r['amount'] for r in late_rows if r['carried_at'] is not None)
        debt = lost + pending + carried
        result[name] = {
            'tenant': name, 'weight': row['weight'],
            'committed': committed, 'held': held, 'lost': lost,
            'late_pending': pending, 'late_carried': carried,
            'debt': debt, 'slots_used': row['slots_used'],
            'slot_limit': row['limit_leases'],
            'virtual_finish': str(Fraction(committed + held + lost + pending + carried,
                                           max(1, row['weight']))),
        }
    return result


def build_report(book, object_id: str, generation: int) -> dict:
    db = book.db
    desired = db.execute('SELECT * FROM desired_generations WHERE object_id=? AND generation=?',
                         (object_id, generation)).fetchone()
    if not desired:
        raise ValueError('desired generation absent')
    latest = db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                        (object_id,)).fetchone()[0]
    observations = _rows(db, 'SELECT * FROM observations WHERE object_id=? '
                              'ORDER BY generation,observed_at', (object_id,))
    attempts = _rows(db, 'SELECT * FROM attempt_receipts WHERE object_id=? '
                         'ORDER BY generation,attempt', (object_id,))
    replays = _rows(db, 'SELECT * FROM isolation_replays WHERE object_id=? '
                        'ORDER BY generation,at_time', (object_id,))
    terminal = book.outcome(object_id, generation)
    shares = _claim_shares(db, object_id)
    tenants = tenant_reports(db, book.clock())
    late = _late_receipts(db, object_id)
    wait = _wait_evidence(db, object_id, book.clock())
    slots = _slot_evidence(db, object_id, book.clock())
    generation_states = _generation_states(db, object_id)
    stale_observations = sum(x['generation'] < latest for x in observations)
    duplicate_effects = [x['replay_id'] for x in replays
                         if x['outcome'] == 'duplicate-effect-blocked']
    outstanding = sum(t['debt'] for t in tenants.values())
    return {
        'object_id': object_id, 'generation': generation,
        'outcome': terminal['status'],
        'shares': shares,
        'tenants': tenants,
        'late_fees': late,
        'outstanding_debt': outstanding,
        'object_outstanding': (sum(s['held'] + s['lost'] for s in shares.values())
                               + sum(r['amount'] for r in late if r['carried_at'] is None)),
        'max_queue_wait': wait['queue_wait'],
        'max_exec_wait': wait['max_exec_wait'],
        'first_claim': wait['first_claim'],
        'last_end': wait['last_end'],
        'peak_open_leases': slots['peak_open_leases'],
        'peak_slots_by_tenant': slots['peak_by_tenant'],
        'stale_observation_count': stale_observations,
        'attempt_count': len([x for x in attempts if x['generation'] == generation]),
        'blocked_duplicate_replays': duplicate_effects,
        'generations': generation_states,
    }
