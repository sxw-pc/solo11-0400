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


def build_finalizer_report(reconciler, parent_id: str) -> dict:
    """从真实清理证据（目标墓碑/所有权读取 + 责任台账）列出未决与已解除责任。

    报告本身不产生任何状态：完成与否只由 try_remove_finalizer 依据目标证据裁决。
    pending/dispatched/needs-recalc 计为未决；deleted/released 计为已解除，且每条
    已解除责任都附带目标侧证据类型（target-tombstone / target-read）。
    """
    db = reconciler.db
    parent = reconciler.parent(parent_id)
    delete_id = parent['delete_id']
    rows = []
    if delete_id is not None:
        rows = reconciler.responsibilities(delete_id)
    pending_states = ('pending', 'dispatched', 'needs-recalc')
    outstanding, resolved = [], []
    for row in rows:
        item = {'uid': row['uid'], 'observed_version': row['observed_version'],
                'state': row['state']}
        if row['evidence']:
            try:
                evidence = json.loads(row['evidence'])
                item['evidence_basis'] = evidence.get('basis', 'target-verdict')
            except (TypeError, ValueError):
                item['evidence_basis'] = 'target-verdict'
        if row['state'] in pending_states:
            outstanding.append(item)
        else:
            resolved.append(item)
    # 目标侧独立事实，报告同时陈列以便人工核对台账是否与真实目标一致。
    target_living = [{'uid': r['uid'], 'owner': r['owner'],
                      'owner_version': r['owner_version']}
                     for r in reconciler.target.list_owned(parent_id)]
    parked = [p['token'] for p in reconciler.target.parked_requests(delete_id)] \
        if delete_id else []
    receipts = reconciler.receipts(delete_id) if delete_id else []
    unaccepted_receipts = [{'uid': r['uid'], 'claimed_result': r['claimed_result'],
                            'note': r['note']} for r in receipts if not r['accepted']]
    completion_basis = None
    if parent['phase'] == 'deleted':
        completion_basis = (
            'finalizer removed only after every responsibility had committed target '
            'evidence (tombstone for deletes, ownership read for released transfers), '
            'no parked target requests remained, and a final target sweep found no '
            'living resource still owned by the parent')
    evidence = {'parent': parent, 'responsibilities': rows,
                'target_living': target_living, 'parked_requests': parked,
                'receipts': receipts}
    digest = hashlib.sha256(
        json.dumps(evidence, sort_keys=True, ensure_ascii=False, default=str).encode()
    ).hexdigest()
    return {'parent_id': parent_id, 'delete_id': delete_id,
            'parent_phase': parent['phase'], 'digest': digest,
            'outstanding': outstanding, 'resolved': resolved,
            'outstanding_count': len(outstanding),
            'resolved_count': len(resolved),
            'target_living_owned': target_living,
            'parked_target_requests': parked,
            'unaccepted_receipts': unaccepted_receipts,
            'completion_basis': completion_basis}
