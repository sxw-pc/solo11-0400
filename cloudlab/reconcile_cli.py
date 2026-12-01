"""Replay deterministic reconciliation scenarios.

The original commands (``desired-generation``, ``reconcile-retry``,
``terminal-accounting``) drive the queue book.  The ``handoff`` command drives
the write-authority handoff protocol against two independent target databases
derived from the control database path.
"""

import argparse
import json
import pathlib
import sqlite3

from .effect_target import Target
from .reconcile import ReconcileBook, WriteController
from .reconcile_report import build_report


def _target_paths(db_path: str) -> dict:
    base = pathlib.Path(db_path)
    return {name: base.with_name('%s.target-%s%s' % (base.stem, name, base.suffix or '.sqlite'))
            for name in ('t1', 't2')}


def run_handoff(db_path: str, scenario: dict) -> dict:
    targets = {name: Target(str(path)) for name, path in _target_paths(db_path).items()}
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    book = ReconcileBook(db)
    controllers = {}
    trace = []

    def controller(name):
        if name not in controllers:
            controllers[name] = WriteController(book, scenario['object_id'], name, targets)
        return controllers[name]

    last_permit = {}
    try:
        for step in scenario.get('steps', []):
            op = step['op']
            if op == 'submit':
                book.submit(scenario['object_id'], step['generation'], step['spec'],
                            step['at'], step.get('retry_budget', 3))
                trace.append({'stage': 'submit', 'generation': step['generation'],
                              'at': step['at']})
            elif op == 'acquire':
                epoch = controller(step['controller']).acquire(
                    step['at'], steal=step.get('steal', True))
                trace.append({'stage': 'acquire', 'controller': step['controller'],
                              'epoch': epoch, 'at': step['at']})
            elif op == 'reconcile':
                result = controller(step['controller']).reconcile(
                    step['generation'], step['at'], step.get('receipt_id'))
                trace.append({'stage': 'reconcile', 'controller': step['controller'],
                              'generation': step['generation'], 'at': step['at'],
                              'status': result['status'], 'reason': result['reason'],
                              'effects': result.get('effects')})
            elif op == 'advance':
                state = controller(step['controller']).refresh_handoff(
                    step['generation'], step['at'])
                trace.append({'stage': 'advance', 'controller': step['controller'],
                              'generation': step['generation'], 'at': step['at'],
                              'status': state['status'], 'reason': state['reason']})
            elif op == 'issue':
                permit = controller(step['controller']).issue(
                    step['generation'], step['at'], step.get('receipt_id'))
                last_permit[step['controller']] = permit
                trace.append({'stage': 'issue', 'controller': step['controller'],
                              'permit_id': permit['permit_id'], 'at': step['at']})
            elif op == 'deliver':
                permit = last_permit[step['controller']]
                result = controller(step['controller']).deliver(
                    permit, step['target'], step['at'], step.get('receipt_id'))
                trace.append({'stage': 'deliver', 'target': step['target'],
                              'outcome': result['outcome'], 'at': step['at']})
            elif op == 'commit':
                permit = last_permit[step['controller']]
                result = controller(step['controller']).commit(
                    permit, step['target'], step['at'], step.get('receipt_id'),
                    record_receipt=step.get('record_receipt', True))
                trace.append({'stage': 'commit', 'target': step['target'],
                              'outcome': result['outcome'], 'at': step['at']})
            elif op == 'late_receipt':
                permit = last_permit[step['controller']]
                controller(step['controller']).record_late_receipt(
                    permit, step['target'], step['effect_id'], step['at'])
                trace.append({'stage': 'late-receipt', 'target': step['target'],
                              'at': step['at']})
            elif op == 'set_management':
                targets[step['target']].set_management_reachable(step['reachable'])
                trace.append({'stage': 'management', 'target': step['target'],
                              'reachable': step['reachable']})
            elif op == 'set_write':
                targets[step['target']].set_write_reachable(step['reachable'])
                trace.append({'stage': 'write', 'target': step['target'],
                              'reachable': step['reachable']})
            elif op == 'pause_commits':
                targets[step['target']].pause_commits(step['paused'])
                trace.append({'stage': 'pause', 'target': step['target'],
                              'paused': step['paused']})
            elif op == 'reopen':
                for target in targets.values():
                    target.reopen()
                trace.append({'stage': 'reopen'})
            elif op == 'set_authority':
                book.set_authority_available(step['available'])
                trace.append({'stage': 'authority', 'available': step['available']})
            else:
                raise ValueError('unknown step op %r' % (op,))

        object_id = scenario['object_id']
        generations = sorted({step['generation'] for step in scenario.get('steps', [])
                              if 'generation' in step})
        reports = {}
        for generation in generations:
            reports[str(generation)] = build_report(book, object_id, generation, targets)
        return {
            'object_id': object_id,
            'trace': trace,
            'terminal': {str(g): book.outcome(object_id, g) for g in generations},
            'leases': book.current_lease(object_id),
            'targets': {name: {
                'write_effect_count': target.write_effect_count(object_id),
                'fence': target.fence(object_id),
                'rejections': target.rejections(object_id),
            } for name, target in targets.items()},
            'reports': reports,
        }
    finally:
        for target in targets.values():
            target.close()
        db.close()


def run(db_path: str, scenario: dict, command='demo') -> dict:
    if command == 'handoff':
        return run_handoff(db_path, scenario)
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    book = ReconcileBook(db)
    trace = []
    try:
        object_id = scenario['object_id']
        generation = scenario['generation']
        ticket = book.submit(object_id, generation, scenario['spec'], scenario['submitted_at'],
                             scenario.get('retry_budget', 3))
        trace.append({'stage': 'desired', 'generation': ticket.generation, 'status': ticket.status})
        for event in scenario['events']:
            if command == 'desired-generation' and event['kind'] != 'observe':
                continue
            if command == 'reconcile-retry' and event['kind'] == 'replay':
                continue
            if event['kind'] == 'observe':
                current = book.observe(object_id, event['generation'], event['at'], event['state'])
                trace.append({'stage': 'observation', 'generation': event['generation'],
                              'counts_for_latest': current})
            elif event['kind'] == 'attempt':
                ticket = book.attempt(object_id, generation, event['at'], event.get('error_class'),
                                      event.get('effect_id'), event.get('effect_confirmed', False))
                trace.append({'stage': 'attempt', 'status': ticket.status, 'due_at': ticket.due_at,
                              'attempts': ticket.attempts, 'reason': ticket.reason})
            elif event['kind'] == 'replay':
                outcome = book.replay(object_id, generation, event['replay_id'], event['at'],
                                      event.get('effect_id'), event.get('confirmed', False))
                trace.append({'stage': 'replay', 'outcome': outcome})
            else:
                raise ValueError('unknown event kind')
        terminal = book.outcome(object_id, generation)
        return {'outcome': terminal['status'], 'trace': trace, 'terminal': terminal,
                'evidence_report': build_report(book, object_id, generation)}
    finally:
        db.close()


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['demo', 'desired-generation', 'reconcile-retry',
                                            'terminal-accounting', 'handoff'])
    parser.add_argument('--db', default='demo.sqlite')
    parser.add_argument('--fixture')
    args = parser.parse_args(argv)
    if args.command == 'handoff':
        fixture = args.fixture or 'examples/handoff-workflow.json'
    else:
        fixture = args.fixture or 'examples/reconcile-workflow.json'
    with open(fixture, encoding='utf-8') as handle:
        scenario = json.load(handle)
    print(json.dumps(run(args.db, scenario, args.command), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
