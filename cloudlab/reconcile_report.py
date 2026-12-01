"""Recompute generation and effect lineage from persisted reconcile receipts."""

import hashlib
import json


def build_report(book, object_id: str, generation: int) -> dict:
    db = book.db
    identity = db.execute('SELECT * FROM object_identities WHERE object_id=?',
                          (object_id,)).fetchone()
    current_uid = identity['uid'] if identity else None
    desired = db.execute(
        'SELECT * FROM desired_generations WHERE object_id=? AND generation=?'
        + (' AND uid=?' if current_uid is not None else ''),
        (object_id, generation, *((current_uid,) if current_uid is not None else ()))).fetchone()
    if not desired:
        raise ValueError('desired generation absent')
    observations = [dict(x) for x in db.execute('''SELECT * FROM observations
        WHERE object_id=? ORDER BY uid,generation,observed_at''', (object_id,))]
    tickets = [dict(x) for x in db.execute('''SELECT * FROM queue_tickets
        WHERE object_id=? ORDER BY uid,generation''', (object_id,))]
    attempts = [dict(x) for x in db.execute('''SELECT * FROM attempt_receipts
        WHERE object_id=? ORDER BY uid,generation,attempt''', (object_id,))]
    replays = [dict(x) for x in db.execute('''SELECT * FROM isolation_replays
        WHERE object_id=? ORDER BY uid,generation,at_time''', (object_id,))]
    quarantined = [dict(x) for x in db.execute('''SELECT * FROM quarantined_observations
        WHERE object_id=? ORDER BY observed_at''', (object_id,))]
    terminal = book.outcome(object_id, generation)
    latest = max(t['generation'] for t in tickets)
    stale_observations = sum(x['generation'] < latest for x in observations)
    duplicate_effects = [x['replay_id'] for x in replays
                         if x['outcome'] == 'duplicate-effect-blocked']

    # Upstream list/watch view: report the continuous commit point the cache
    # actually corresponds to and whether it is a complete, ready view.
    view_row = db.execute('SELECT * FROM view_state WHERE id=1').fetchone()
    view_sync = None if not view_row else {
        'ready': bool(view_row['ready']),
        'phase': view_row['status'],
        'continuous_point': view_row['continuous_point'],
        'low_watermark': view_row['low_watermark'],
        'continuous': bool(view_row['ready']) and view_row['continuous_point'] is not None,
    }
    identity = db.execute('SELECT * FROM object_identities WHERE object_id=?',
                          (object_id,)).fetchone()
    evidence = {'desired': dict(desired), 'observations': observations,
                'tickets': tickets, 'attempts': attempts,
                'replays': replays, 'quarantined': quarantined,
                'view_sync': view_sync,
                'identity': dict(identity) if identity else None,
                'terminal': terminal}
    digest = hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()
    return {'object_id': object_id, 'generation': generation,
            'uid': desired['uid'],
            'outcome': terminal['status'], 'digest': digest,
            'stale_observation_count': stale_observations,
            'quarantined_observation_count': len(quarantined),
            'quarantined_observations': quarantined,
            'view_sync': view_sync,
            'attempt_count': len([x for x in attempts if x['generation'] == generation]),
            'blocked_duplicate_replays': duplicate_effects}
