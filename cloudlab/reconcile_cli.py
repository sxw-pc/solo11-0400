"""Replay a deterministic object-generation reconciliation scenario."""

import argparse
import json
import sqlite3
from .reconcile import ReconcileBook
from .reconcile_report import build_report


def run(db_path: str, scenario: dict, command='demo') -> dict:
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
    parser.add_argument('command', choices=['demo','desired-generation','reconcile-retry','terminal-accounting'])
    parser.add_argument('--db', default='demo.sqlite')
    parser.add_argument('--fixture')
    args = parser.parse_args(argv)
    fixture=args.fixture or 'examples/reconcile-workflow.json'
    with open(fixture, encoding='utf-8') as handle:
        scenario = json.load(handle)
    print(json.dumps(run(args.db, scenario, args.command), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
