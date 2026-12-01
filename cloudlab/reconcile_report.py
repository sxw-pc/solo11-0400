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


def _routed_at(db, object_id: str, tick: int) -> dict[str, bool]:
    """Recompute the routing membership of every instance at a given tick."""
    rows = db.execute('''SELECT r.instance_id, r.in_traffic FROM rollout_routing r
        JOIN rollout_instances i ON i.instance_id=r.instance_id
        WHERE i.object_id=? AND r.at_time=(
            SELECT MAX(at_time) FROM rollout_routing r2
            WHERE r2.instance_id=r.instance_id AND r2.at_time<=?)''',
                      (object_id, tick)).fetchall()
    return {r['instance_id']: bool(r['in_traffic']) for r in rows}


def build_rollout_report(book, object_id: str, generation: int) -> dict:
    """Recompute a rollout verdict purely from persisted runtime evidence.

    Sources are the same tables the simulator writes: instances, instance
    events, routing events, requests and verification windows.  The controller's
    own decision table is used only for the wait trail; nothing here trusts a
    fixture-declared phase or a Ready instance that never carried traffic.
    """
    db = book.db
    config = db.execute('SELECT * FROM rollout_config WHERE object_id=?',
                        (object_id,)).fetchone()
    if not config:
        raise ValueError('rollout object absent')
    config = dict(config)
    now = db.execute('SELECT now_tick FROM rollout_clock WHERE object_id=?',
                     (object_id,)).fetchone()[0]
    instances = [dict(r) for r in db.execute('''SELECT * FROM rollout_instances
        WHERE object_id=? ORDER BY instance_id''', (object_id,)).fetchall()]
    events = [dict(r) for r in db.execute('''SELECT e.* FROM rollout_instance_events e
        JOIN rollout_instances i ON i.instance_id=e.instance_id
        WHERE i.object_id=? ORDER BY e.at_time,e.instance_id,e.event''',
                                          (object_id,)).fetchall()]
    requests = [dict(r) for r in db.execute('''SELECT * FROM rollout_requests
        WHERE object_id=? ORDER BY at_time,request_id''', (object_id,)).fetchall()]
    windows = [dict(r) for r in db.execute('''SELECT * FROM rollout_verification_windows
        WHERE object_id=? AND generation=? ORDER BY window_seq''',
                                           (object_id, generation)).fetchall()]
    decisions = [dict(r) for r in db.execute('''SELECT * FROM rollout_decisions
        WHERE object_id=? ORDER BY at_time''', (object_id,)).fetchall()]

    # Ready-but-never-trafficked instances cannot serve as completion proof.
    # An instance only counts once it has been in traffic for at least one
    # full tick (admitted before the report tick) without serving anything.
    admit_rows = db.execute('''SELECT r.instance_id, MIN(r.at_time) AS first_admit
        FROM rollout_routing r JOIN rollout_instances i ON i.instance_id=r.instance_id
        WHERE i.object_id=? AND r.in_traffic=1 GROUP BY r.instance_id''',
                            (object_id,)).fetchall()
    first_admit = {r['instance_id']: r['first_admit'] for r in admit_rows}
    served_ids = {r['instance_id'] for r in requests if r['instance_id'] is not None}
    ready_no_traffic = [i['instance_id'] for i in instances
                        if i['generation'] == generation and i['state'] == 'ready'
                        and i['ready_at'] is not None
                        and first_admit.get(i['instance_id'], now) < now
                        and i['instance_id'] not in served_ids]

    # Per-generation request accounting; dropped requests carry no generation.
    gen_requests = [r for r in requests if r['generation'] == generation]
    prior_requests = [r for r in requests
                      if r['generation'] is not None and r['generation'] < generation]
    successes = sum(1 for r in gen_requests if r['ok'])
    errors = sum(1 for r in gen_requests if not r['ok'])
    dropped = sum(1 for r in requests if r['instance_id'] is None)
    serving_instances = sorted({r['instance_id'] for r in gen_requests
                                if r['instance_id'] is not None})

    # Recompute committed capacity tick by tick: only Ready instances that are
    # actually routed and carrying traffic count; allocated/unstarted do not.
    capacity_trace = []
    # The committed minimum capacity applies once the service has actually
    # gone live (first confirmed success on the ledger); before that the
    # cluster is still in cold bootstrap and no capacity was promised yet.
    row = db.execute('''SELECT MIN(at_time) FROM attempt_receipts
        WHERE object_id=? AND error_class IS NULL''', (object_id,)).fetchone()
    service_from = row[0] if row and row[0] is not None else now + 1
    events_by_inst: dict[str, list] = {}
    for e in events:
        events_by_inst.setdefault(e['instance_id'], []).append(e)

    def state_at(instance_id: str, tick: int) -> str:
        """Rebuild an instance's state at a tick from its persisted events."""
        state = 'absent'
        for e in events_by_inst.get(instance_id, []):
            if e['at_time'] > tick:
                break
            state = {'start': 'starting', 'ready': 'ready', 'fault': 'failed',
                     'recovered': 'ready', 'retire': 'retired'}[e['event']]
        return state

    for tick in range(1, now + 1):
        routed = _routed_at(db, object_id, tick)
        healthy = [i for i in instances
                   if state_at(i['instance_id'], tick) == 'ready'
                   and routed.get(i['instance_id'])]
        entry = {'tick': tick, 'healthy_serving': len(healthy),
                 'min_capacity': config['min_capacity'],
                 'below_commitment': tick >= service_from
                 and len(healthy) < config['min_capacity']}
        capacity_trace.append(entry)

    # Verification windows of *this* generation: evidence never copies across gens.
    window_evidence = []
    for w in windows:
        end = w['closed_at'] if w['closed_at'] is not None else now
        rows = db.execute('''SELECT ok, COUNT(*) AS n FROM rollout_requests
            WHERE object_id=? AND generation=? AND at_time>=? AND at_time<=?
            GROUP BY ok''', (object_id, generation, w['started_at'], end)).fetchall()
        window_evidence.append({
            'window_seq': w['window_seq'], 'started_at': w['started_at'],
            'closed_at': w['closed_at'], 'reason': w['reason'],
            'successes': sum(r['n'] for r in rows if r['ok']),
            'errors': sum(r['n'] for r in rows if not r['ok'])})

    retired_old = [i['instance_id'] for i in instances
                   if i['generation'] < generation and i['state'] == 'retired']
    active_old = [i['instance_id'] for i in instances
                  if i['generation'] < generation and i['state'] != 'retired']
    current_routed = sorted(k for k, v in _routed_at(db, object_id, now).items() if v)
    wait_trail = [{'tick': d['at_time'], 'phase': d['phase'], 'action': d['action'],
                   'wait_reason': d['wait_reason']}
                  for d in decisions if d['action'] in ('wait', 'rollback-traffic',
                                                        'retire-old-batch')]

    terminal = book.outcome(object_id, generation)
    # Verification is judged on the window the controller sealed as verified
    # (a breached-then-reset window must not poison the final verdict); while
    # the rollout is still running, the current open window is the basis.
    verified_windows = [w for w in window_evidence if w['reason'] == 'verified']
    basis = (verified_windows[-1] if verified_windows
             else (window_evidence[-1] if window_evidence else None))
    recomputed_verified = bool(basis
                               and basis['successes'] >= config['verify_successes']
                               and basis['errors'] <= config['error_budget']
                               and serving_instances)
    ledger_success = terminal['status'] == 'succeeded'
    # If the ledger claims success without independently recomputed real-traffic
    # evidence, the completion proof is invalid (no-traffic Ready / stale gen).
    if ledger_success and not recomputed_verified:
        recomputed_outcome = 'blocked'
    else:
        recomputed_outcome = terminal['status']
    completion_evidence = {
        'served_successes': successes, 'served_errors': errors,
        'required_successes': config['verify_successes'],
        'error_budget': config['error_budget'],
        'serving_instances': serving_instances,
        'ready_without_traffic': ready_no_traffic,
        'prior_generation_traffic_kept_separate': len(prior_requests),
        'verification_windows': window_evidence,
        'recomputed_verified': recomputed_verified}
    evidence = {'config': config, 'instances': instances, 'events': events,
                'requests': requests, 'windows': windows, 'decisions': decisions,
                'completion_evidence': completion_evidence, 'terminal': terminal}
    digest = hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()
    return {
        'object_id': object_id, 'generation': generation, 'now_tick': now,
        'outcome': terminal['status'], 'recomputed_outcome': recomputed_outcome,
        'digest': digest,
        'current_routed_instances': current_routed,
        'retired_old_instances': retired_old,
        'active_old_instances': active_old,
        'dropped_requests': dropped,
        'min_capacity_violations': [e for e in capacity_trace if e['below_commitment']],
        'capacity_trace': capacity_trace,
        'ready_without_traffic': ready_no_traffic,
        'completion_evidence': completion_evidence,
        'wait_trail': wait_trail,
        'last_wait_reason': wait_trail[-1]['wait_reason'] if wait_trail else None}
