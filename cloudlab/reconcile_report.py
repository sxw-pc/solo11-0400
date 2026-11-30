"""Recompute generation and effect lineage from persisted reconcile receipts."""

import hashlib
import json


def build_report(book, object_id: str, generation: int) -> dict:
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
    evidence = {'desired': dict(desired), 'observations': observations,
                'tickets': tickets, 'attempts': attempts,
                'replays': replays, 'terminal': terminal}
    digest = hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()
    return {'object_id': object_id, 'generation': generation,
            'outcome': terminal['status'], 'digest': digest,
            'stale_observation_count': stale_observations,
            'attempt_count': len([x for x in attempts if x['generation'] == generation]),
            'blocked_duplicate_replays': duplicate_effects}
