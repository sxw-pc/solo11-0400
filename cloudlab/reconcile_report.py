"""Recompute generation and effect lineage from persisted reconcile receipts."""

import hashlib
import json


def build_report(book, object_id: str, generation: int, targets=None) -> dict:
    db = book.db
    desired = db.execute('SELECT * FROM desired_generations WHERE object_id=? AND generation=?',
                         (object_id, generation)).fetchone()
    if not desired:
        raise ValueError('desired generation absent')
    observations = [dict(x) for x in db.execute('''SELECT * FROM observations
        WHERE object_id=? ORDER BY generation,observed_at''', (object_id,))]
    tickets = [dict(x) for x in db.execute('''SELECT * FROM queue_tickets
        WHERE object_id=? ORDER BY generation''', (object_id,))]
    attempts = [dict(x) for x in db.execute('''SELECT * FROM attempt_receipts
        WHERE object_id=? ORDER BY generation,attempt''', (object_id,))]
    replays = [dict(x) for x in db.execute('''SELECT * FROM isolation_replays
        WHERE object_id=? ORDER BY generation,at_time''', (object_id,))]
    terminal = book.outcome(object_id, generation)
    latest = max(t['generation'] for t in tickets)
    stale_observations = sum(x['generation'] < latest for x in observations)
    duplicate_effects = [x['replay_id'] for x in replays
                         if x['outcome'] == 'duplicate-effect-blocked']

    # Write-ownership handoff evidence.  Target databases are independent of
    # the control database; their content is inspected read-only and folded
    # into the report digest so a hidden write changes the report hash.
    lease = book.lease(object_id) if hasattr(book, 'lease') else None
    permits = book.permits(object_id) if hasattr(book, 'permits') else []
    reservations = book.reservations(object_id) if hasattr(book, 'reservations') else []
    handoffs = book.handoffs(object_id) if hasattr(book, 'handoffs') else []
    attestations = book.attestations(object_id) if hasattr(book, 'attestations') else []
    target_views = []
    targets = targets or {}
    for target_id, target in sorted(targets.items()):
        target_views.append({
            'target_id': target_id,
            'write_count': target.write_count(),
            'commits': target.commits(),
            'requests': target.requests(),
            'ownership': target.current_ownership(),
        })
    blocked_requests = [
        {'target_id': view['target_id'], 'receipt_id': req['receipt_id'],
         'permit_id': req['permit_id'], 'epoch': req['epoch'],
         'reject_reason': req['reject_reason']}
        for view in target_views for req in view['requests']
        if req['state'] == 'rejected']
    pending_effects = [a['effect_id'] for a in attestations
                       if a['disposition'] == 'foreign-late']
    adopted_effects = [a['effect_id'] for a in attestations
                       if a['disposition'] == 'adopted']
    handoff_evidence = {
        'lease': lease, 'permits': permits, 'reservations': reservations,
        'handoffs': handoffs, 'attestations': attestations,
        'targets': target_views,
    }
    evidence = {'desired': dict(desired), 'observations': observations,
                'tickets': tickets, 'attempts': attempts,
                'replays': replays, 'terminal': terminal,
                'handoff': handoff_evidence}
    digest = hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()
    return {'object_id': object_id, 'generation': generation,
            'outcome': terminal['status'], 'digest': digest,
            'stale_observation_count': stale_observations,
            'attempt_count': len([x for x in attempts if x['generation'] == generation]),
            'blocked_duplicate_replays': duplicate_effects,
            'current_lease': lease,
            'handoff_count': len({h['epoch'] for h in handoffs}),
            'target_write_counts': {v['target_id']: v['write_count']
                                    for v in target_views},
            'blocked_old_requests': blocked_requests,
            'pending_effect_ids': pending_effects,
            'adopted_effect_ids': adopted_effects,
            'generation_terminal': {t['generation']: t['status'] for t in tickets},
            'handoff_evidence': handoff_evidence}
