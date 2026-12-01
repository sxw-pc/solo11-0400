"""Recompute generation, effect lineage and write-authority attribution.

The report is rebuilt from persisted control-plane evidence plus each target's
own database.  It never trusts a caller-supplied ``confirmed`` flag to decide
whether an effect happened: a target-side commit row is the only proof of a
write.  Late effects, blocked old permits and still-pending requests are all
surfaced so a generation can be audited after a takeover.
"""

import hashlib
import json
import sqlite3

from .effect_target import Target


def _target_snapshots(targets) -> dict:
    snapshots = {}
    for name, target in (targets or {}).items():
        path = getattr(target, 'path', None)
        if path is None:
            try:
                snapshots[name] = target.snapshot()
            except Exception as exc:  # pragma: no cover - defensive
                snapshots[name] = {'error': str(exc)}
            continue
        reader = Target(path)
        try:
            snapshots[name] = reader.snapshot()
        finally:
            reader.close()
    return snapshots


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
    handoffs = [dict(x) for x in db.execute('''SELECT * FROM effect_handoffs
        WHERE object_id=? ORDER BY generation''', (object_id,))]
    fence_acks = [dict(x) for x in db.execute('''SELECT * FROM effect_fence_acks
        WHERE object_id=? ORDER BY generation,target_name''', (object_id,))]
    permits = [dict(x) for x in db.execute('''SELECT * FROM effect_permits
        WHERE object_id=? ORDER BY generation,issued_at''', (object_id,))]
    receipts = [dict(x) for x in db.execute('''SELECT * FROM effect_receipts
        WHERE object_id=? ORDER BY generation,at_time,receipt_id''', (object_id,))]
    dispositions = [dict(x) for x in db.execute('''SELECT * FROM effect_dispositions
        WHERE object_id=? ORDER BY generation,id''', (object_id,))]
    leases = [dict(x) for x in db.execute('SELECT * FROM controller_leases WHERE object_id=?',
                                          (object_id,))]
    terminal = book.outcome(object_id, generation)
    target_state = _target_snapshots(targets)
    # An unresolved handoff (waiting / blocked) is the authoritative status for
    # a generation that is not terminal; never report a bare "ready"/"queued"
    # as if it were complete.
    generation_handoffs = [h for h in handoffs if h['generation'] == generation]
    handoff = generation_handoffs[0] if generation_handoffs else None

    # Derive the outcome from persisted target evidence when the control plane
    # has not recorded a terminal verdict.  A generation is never reported as
    # recovered merely because a handoff said "ready": every target must hold a
    # committed effect for this generation, otherwise it is blocked (a refusal
    # was recorded) or waiting (not enough evidence / authority).
    if terminal['status'] in ('succeeded', 'recovered', 'isolated', 'superseded'):
        outcome = terminal['status']
    else:
        gen_dispositions = [d for d in dispositions if d['generation'] == generation]
        if any(d['outcome'] == 'blocked' for d in gen_dispositions):
            outcome = 'blocked'
        else:
            target_effect_counts = {}
            for name, snap in target_state.items():
                commits = snap.get('commits', [])
                target_effect_counts[name] = sum(
                    1 for c in commits
                    if c['object_id'] == object_id and c['generation'] == generation)
            if handoff and target_state and all(count > 0
                                                for count in target_effect_counts.values()):
                # Effects exist but the terminal receipt was not yet recorded.
                outcome = 'waiting'
            elif handoff:
                outcome = handoff['status'] if handoff['status'] in ('waiting', 'blocked') else 'waiting'
            else:
                outcome = terminal['status']
    latest = max(t['generation'] for t in tickets)
    stale_observations = sum(x['generation'] < latest for x in observations)
    duplicate_effects = [x['replay_id'] for x in replays
                         if x['outcome'] == 'duplicate-effect-blocked']

    blocked_old_requests = [
        {'target': x['target_name'], 'permit_id': x['permit_id'],
         'receipt_id': x['receipt_id'], 'reason': x['reason'],
         'generation': x['generation'], 'at_time': x['at_time']}
        for x in dispositions if x['outcome'] == 'blocked']
    pending_effects = [
        {'target': x['target_name'], 'permit_id': x['permit_id'],
         'receipt_id': x['receipt_id'], 'outcome': x['outcome'],
         'reason': x['reason'], 'generation': x['generation']}
        for x in dispositions if x['outcome'] in ('pending', 'unavailable')]
    late_effects = [
        {'target': x['target_name'], 'effect_id': x['effect_id'],
         'permit_id': x['permit_id'], 'receipt_id': x['receipt_id'],
         'outcome': x['outcome'], 'generation': x['generation']}
        for x in dispositions if x['outcome'] in ('late', 'late-effect-after-handoff')]
    adopted_effects = [
        {'target': x['target_name'], 'effect_id': x['effect_id'],
         'permit_id': x['permit_id'], 'generation': x['generation']}
        for x in dispositions if x['outcome'] == 'adopted']
    blocked_receipts = [x['receipt_id'] for x in receipts if x['outcome'] == 'blocked']
    pending_receipts = [x['receipt_id'] for x in receipts
                        if x['outcome'] in ('pending', 'unavailable')]

    target_writes = {name: len(snap.get('commits', []))
                     for name, snap in target_state.items()}
    current_fences = {name: snap.get('fences', {}).get(object_id)
                      for name, snap in target_state.items()}
    evidence = {
        'desired': dict(desired), 'observations': observations,
        'tickets': tickets, 'attempts': attempts,
        'replays': replays, 'terminal': terminal,
        'handoffs': handoffs, 'fence_acks': fence_acks, 'permits': permits,
        'receipts': receipts, 'dispositions': dispositions, 'leases': leases,
        'targets': target_state,
    }
    digest = hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()

    generation_handoffs = [h for h in handoffs if h['generation'] == generation]
    handoff = generation_handoffs[0] if generation_handoffs else None

    return {
        'object_id': object_id,
        'generation': generation,
        'outcome': outcome,
        'digest': digest,
        'stale_observation_count': stale_observations,
        'attempt_count': len([x for x in attempts if x['generation'] == generation]),
        'blocked_duplicate_replays': duplicate_effects,
        # write-authority handoff attribution -----------------------------
        'write_authority': {
            'current_lease': leases[0] if leases else None,
            'handoff': handoff,
            'handoffs': handoffs,
            'fence_acks': fence_acks,
            'permits': [p for p in permits if p['generation'] == generation],
            'receipts': [r for r in receipts if r['generation'] == generation],
            'dispositions': [d for d in dispositions if d['generation'] == generation],
            'blocked_old_requests': [x for x in blocked_old_requests
                                     if x['generation'] == generation],
            'pending_requests': [x for x in pending_effects
                                 if x['generation'] == generation],
            'late_effects': [x for x in late_effects
                             if x['generation'] == generation],
            'adopted_effects': [x for x in adopted_effects
                                if x['generation'] == generation],
            'blocked_receipts': blocked_receipts,
            'pending_receipts': pending_receipts,
        },
        'generation_terminals': [
            {'generation': t['generation'], 'status': t['status'],
             'effect_id': t['effect_id'], 'reason': t['reason']}
            for t in (dict(r) for r in db.execute(
                'SELECT * FROM terminal_outcomes WHERE object_id=? ORDER BY generation',
                (object_id,)))],
        'targets': {
            'write_effect_counts': target_writes,
            'current_fences': current_fences,
            'snapshots': target_state,
        },
    }
