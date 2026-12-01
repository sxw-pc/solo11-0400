"""Generation-aware reconciliation queue with retry and terminal accounting.

The module also hosts a feedback-driven rollout controller built on top of the
generation/attempt ledger.  A local, fully persisted cluster simulator advances
instance startup, intermittent failures, recovery and request delivery on a
deterministic virtual clock; fixtures can only script inputs (fault windows and
traffic), never declare a controller phase passed.
"""

import hashlib
import json
import sqlite3
from dataclasses import dataclass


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


class ReconcileBook:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.db.executescript("""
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
          reason TEXT NOT NULL, PRIMARY KEY(object_id,generation));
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
        CREATE TABLE IF NOT EXISTS rollout_config (
          object_id TEXT PRIMARY KEY, total_slots INTEGER NOT NULL,
          target_replicas INTEGER NOT NULL, min_capacity INTEGER NOT NULL,
          startup_ticks INTEGER NOT NULL,
          verify_successes INTEGER NOT NULL, error_budget INTEGER NOT NULL,
          requests_per_tick INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS rollout_clock (
          object_id TEXT PRIMARY KEY, now_tick INTEGER NOT NULL,
          request_seq INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS rollout_instances (
          instance_id TEXT PRIMARY KEY, object_id TEXT NOT NULL,
          generation INTEGER NOT NULL, slot INTEGER NOT NULL,
          started_at INTEGER NOT NULL, ready_at INTEGER,
          state TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS rollout_instance_events (
          instance_id TEXT NOT NULL, at_time INTEGER NOT NULL,
          event TEXT NOT NULL, detail TEXT NOT NULL,
          PRIMARY KEY(instance_id,at_time,event));
        CREATE TABLE IF NOT EXISTS rollout_faults (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          begin_tick INTEGER NOT NULL, end_tick INTEGER NOT NULL,
          fault_class TEXT NOT NULL,
          PRIMARY KEY(object_id,generation,begin_tick));
        CREATE TABLE IF NOT EXISTS rollout_routing (
          instance_id TEXT NOT NULL, at_time INTEGER NOT NULL,
          in_traffic INTEGER NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(instance_id,at_time));
        CREATE TABLE IF NOT EXISTS rollout_requests (
          request_id TEXT PRIMARY KEY, object_id TEXT NOT NULL,
          at_time INTEGER NOT NULL, generation INTEGER,
          instance_id TEXT, ok INTEGER NOT NULL, detail TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS rollout_decisions (
          object_id TEXT NOT NULL, at_time INTEGER NOT NULL,
          generation INTEGER NOT NULL, phase TEXT NOT NULL,
          action TEXT NOT NULL, wait_reason TEXT NOT NULL,
          healthy_serving INTEGER NOT NULL, routed_new INTEGER NOT NULL,
          routed_old INTEGER NOT NULL, detail TEXT NOT NULL,
          PRIMARY KEY(object_id,at_time));
        CREATE TABLE IF NOT EXISTS rollout_verification_windows (
          object_id TEXT NOT NULL, generation INTEGER NOT NULL,
          window_seq INTEGER NOT NULL, started_at INTEGER NOT NULL,
          closed_at INTEGER, reason TEXT,
          PRIMARY KEY(object_id,generation,window_seq));
        """)

    def submit(self, object_id: str, generation: int, spec: dict, at_time: int,
               budget: int = 3) -> Ticket:
        if generation < 1 or budget < 1:
            raise ReconcileError('invalid generation or retry budget')
        digest = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
        old = self.db.execute('SELECT * FROM desired_generations WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if old:
            if old['spec_digest'] != digest:
                raise ReconcileError('same generation has conflicting desired spec')
            return self.ticket(object_id, generation)
        maximum = self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                                  (object_id,)).fetchone()[0] or 0
        if generation < maximum:
            raise ReconcileError('late desired generation cannot replace latest')
        with self.db:
            self.db.execute('INSERT INTO desired_generations VALUES (?,?,?,?)',
                            (object_id, generation, digest, json.dumps(spec, sort_keys=True)))
            self.db.execute('INSERT INTO queue_tickets VALUES (?,?,?, ?,0,?,?)',
                            (object_id, generation, 'queued', at_time, budget, 'new desired generation'))
            self.db.execute('''UPDATE queue_tickets SET status=?,reason=?
                WHERE object_id=? AND generation<? AND status IN ('queued','waiting')''',
                ('superseded', 'new desired generation arrived', object_id, generation))
        return self.ticket(object_id, generation)

    def ticket(self, object_id: str, generation: int) -> Ticket:
        row = self.db.execute('SELECT * FROM queue_tickets WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row:
            raise ReconcileError('ticket not found')
        return Ticket(row['object_id'], row['generation'], row['status'], row['due_at'],
                      row['attempts'], row['reason'])

    def observe(self, object_id: str, generation: int, at_time: int, state: str) -> bool:
        current = self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                                  (object_id,)).fetchone()[0]
        if current is None:
            raise ReconcileError('desired object absent')
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO observations VALUES (?,?,?,?)',
                            (object_id, generation, at_time, state))
        return generation == current

    def due(self, now: int) -> list[Ticket]:
        rows = self.db.execute('''SELECT * FROM queue_tickets
            WHERE status IN ('queued','waiting') AND due_at<=?
            ORDER BY due_at,object_id,generation''', (now,)).fetchall()
        return [Ticket(r['object_id'], r['generation'], r['status'], r['due_at'],
                       r['attempts'], r['reason']) for r in rows]

    def attempt(self, object_id: str, generation: int, now: int,
                error_class: str | None, effect_id: str | None,
                effect_confirmed: bool = False) -> Ticket:
        ticket = self.ticket(object_id, generation)
        if ticket.status not in ('queued', 'waiting') or ticket.due_at > now:
            raise ReconcileError('ticket not due or no longer active')
        latest = self.db.execute('SELECT MAX(generation) FROM desired_generations WHERE object_id=?',
                                 (object_id,)).fetchone()[0]
        if generation != latest:
            raise ReconcileError('stale generation cannot execute')
        attempt = ticket.attempts + 1
        budget = self.db.execute('SELECT budget FROM queue_tickets WHERE object_id=? AND generation=?',
                                 (object_id, generation)).fetchone()[0]
        if error_class not in (None, 'transient', 'permanent'):
            raise ReconcileError('unknown error class')
        if error_class is None and not (effect_id and effect_confirmed):
            raise ReconcileError('success requires confirmed effect ID')
        if error_class is None:
            status, due, reason = 'succeeded', now, 'effect confirmed'
        elif error_class == 'permanent':
            status, due, reason = 'isolated', now, 'permanent failure'
        elif attempt >= budget:
            status, due, reason = 'isolated', now, 'retry budget exhausted'
        else:
            status, due, reason = 'waiting', now + min(2 ** attempt, 64), 'transient retry scheduled'
        with self.db:
            self.db.execute('INSERT INTO attempt_receipts VALUES (?,?,?,?,?,?,?)',
                            (object_id, generation, attempt, now, error_class, effect_id, int(effect_confirmed)))
            self.db.execute('''UPDATE queue_tickets SET status=?,due_at=?,attempts=?,reason=?
                WHERE object_id=? AND generation=?''',
                (status, due, attempt, reason, object_id, generation))
            if status in ('succeeded', 'isolated'):
                self.db.execute('INSERT INTO terminal_outcomes VALUES (?,?,?,?,?)',
                                (object_id, generation, status, effect_id, reason))
        return self.ticket(object_id, generation)

    def replay(self, object_id: str, generation: int, replay_id: str, now: int,
               effect_id: str | None, confirmed: bool) -> str:
        row = self.db.execute('SELECT * FROM terminal_outcomes WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        if not row or row['status'] != 'isolated':
            raise ReconcileError('only isolated generation can replay')
        old = self.db.execute('SELECT outcome FROM isolation_replays WHERE object_id=? AND generation=? AND replay_id=?',
                              (object_id, generation, replay_id)).fetchone()
        if old:
            return old['outcome']
        prior = self.db.execute('''SELECT effect_id FROM attempt_receipts
            WHERE object_id=? AND effect_id IS NOT NULL''',
            (object_id,)).fetchall()
        if effect_id and any(r['effect_id'] == effect_id for r in prior):
            outcome = 'duplicate-effect-blocked'
        elif not effect_id or not confirmed:
            outcome = 'awaiting-proof'
        else:
            outcome = 'recovered'
        with self.db:
            self.db.execute('INSERT INTO isolation_replays VALUES (?,?,?,?,?)',
                            (object_id, generation, replay_id, now, outcome))
            if outcome == 'recovered':
                self.db.execute('''UPDATE terminal_outcomes SET status=?,effect_id=?,reason=?
                    WHERE object_id=? AND generation=?''',
                    ('recovered', effect_id, 'isolated work recovered with independent effect proof',
                     object_id, generation))
        return outcome

    def outcome(self, object_id: str, generation: int) -> dict:
        row = self.db.execute('SELECT * FROM terminal_outcomes WHERE object_id=? AND generation=?',
                              (object_id, generation)).fetchone()
        return dict(row) if row else {'object_id': object_id, 'generation': generation,
                                      'status': self.ticket(object_id, generation).status,
                                      'reason': self.ticket(object_id, generation).reason}


# ---------------------------------------------------------------------------
# Feedback-driven rollout: persisted local simulator + controller
# ---------------------------------------------------------------------------
#
# Strategy: keep an *independent candidate group* of the new generation beside
# the old one, verify it with real traffic, and only then cut over.  Allocated
# but not-yet-started slots never count as service capacity; a Ready instance
# without routed traffic is not completion evidence; late successes recorded
# against an older generation cannot verify the current one.


class RolloutError(ValueError):
    pass


class ClusterSimulator:
    """Deterministic, fully persisted local cluster.

    The simulator owns the virtual clock, instance lifecycle (startup, fault,
    recovery, retirement), fault scripts and request delivery.  Nothing here
    knows controller phases: a test may script fault windows and traffic, but
    only persisted instance/request evidence can justify a rollout decision.
    """

    def __init__(self, book: ReconcileBook, object_id: str, total_slots: int,
                 target_replicas: int, min_capacity: int, startup_ticks: int = 2,
                 verify_successes: int = 5, error_budget: int = 2,
                 requests_per_tick: int = 2):
        if not (1 <= min_capacity <= target_replicas <= total_slots):
            raise RolloutError('require 1 <= min_capacity <= target_replicas <= total_slots')
        if startup_ticks < 1 or verify_successes < 1 or error_budget < 0 or requests_per_tick < 1:
            raise RolloutError('invalid rollout parameter')
        self.book = book
        self.db = book.db
        self.object_id = object_id
        existing = self.db.execute('SELECT object_id FROM rollout_config WHERE object_id=?',
                                   (object_id,)).fetchone()
        if existing:
            raise RolloutError('rollout object already configured; reopen via RolloutRuntime')
        with self.db:
            self.db.execute('INSERT INTO rollout_config VALUES (?,?,?,?,?,?,?,?)',
                            (object_id, total_slots, target_replicas, min_capacity,
                             startup_ticks, verify_successes, error_budget, requests_per_tick))
            self.db.execute('INSERT INTO rollout_clock VALUES (?,0,0)', (object_id,))

    @classmethod
    def reopen(cls, book: ReconcileBook, object_id: str) -> 'ClusterSimulator':
        sim = cls.__new__(cls)
        sim.book = book
        sim.db = book.db
        sim.object_id = object_id
        if not sim.db.execute('SELECT object_id FROM rollout_config WHERE object_id=?',
                              (object_id,)).fetchone():
            raise RolloutError('rollout object is not configured')
        return sim

    # -- configuration / clock --------------------------------------------
    def config(self) -> dict:
        return dict(self.db.execute('SELECT * FROM rollout_config WHERE object_id=?',
                                    (self.object_id,)).fetchone())

    @property
    def now(self) -> int:
        return self.db.execute('SELECT now_tick FROM rollout_clock WHERE object_id=?',
                               (self.object_id,)).fetchone()[0]

    def latest_generation(self) -> int | None:
        row = self.db.execute('SELECT MAX(generation) AS g FROM desired_generations WHERE object_id=?',
                              (self.object_id,)).fetchone()
        return row['g']

    def submit_generation(self, generation: int, spec: dict, retry_budget: int = 3):
        """Register a new desired generation on the underlying ledger.

        Resubmitting the current latest generation is idempotent (the ledger
        dedups identical specs and rejects conflicting ones).
        """
        current = self.latest_generation() or 0
        if generation not in (current, current + 1):
            raise RolloutError('generations must be submitted in strict order')
        return self.book.submit(self.object_id, generation, spec, self.now, budget=retry_budget)

    def inject_fault(self, generation: int, begin_tick: int, end_tick: int,
                     fault_class: str = 'transient'):
        if fault_class not in ('transient', 'permanent'):
            raise RolloutError('unknown fault class')
        if begin_tick <= self.now or end_tick < begin_tick:
            raise RolloutError('fault window must start in the future and be ordered')
        with self.db:
            self.db.execute('INSERT INTO rollout_faults VALUES (?,?,?,?,?)',
                            (self.object_id, generation, begin_tick, end_tick, fault_class))

    # -- lifecycle ----------------------------------------------------------
    def _event(self, instance_id: str, event: str, detail: str):
        self.db.execute('INSERT OR IGNORE INTO rollout_instance_events VALUES (?,?,?,?)',
                        (instance_id, self.now, event, detail))

    def _fault_active(self, generation: int) -> dict | None:
        return self.db.execute('''SELECT * FROM rollout_faults
            WHERE object_id=? AND generation=? AND begin_tick<=? AND end_tick>=?''',
            (self.object_id, generation, self.now, self.now)).fetchone()

    def lifecycle_tick(self):
        """Advance the virtual clock one tick and resolve startup/fault/recovery."""
        with self.db:
            self.db.execute('UPDATE rollout_clock SET now_tick=now_tick+1 WHERE object_id=?',
                            (self.object_id,))
            for inst in self.db.execute('SELECT * FROM rollout_instances WHERE object_id=?',
                                        (self.object_id,)).fetchall():
                if inst['state'] == 'retired':
                    continue
                if inst['state'] == 'starting' and inst['ready_at'] <= self.now:
                    self.db.execute('UPDATE rollout_instances SET state=? WHERE instance_id=?',
                                    ('ready', inst['instance_id']))
                    self._event(inst['instance_id'], 'ready', 'startup completed')
                    continue
                fault = self._fault_active(inst['generation'])
                if fault and inst['state'] == 'ready':
                    self.db.execute('UPDATE rollout_instances SET state=? WHERE instance_id=?',
                                    ('failed', inst['instance_id']))
                    self._event(inst['instance_id'], 'fault',
                                f"{fault['fault_class']} failure injected")
                elif not fault and inst['state'] == 'failed':
                    self.db.execute('UPDATE rollout_instances SET state=? WHERE instance_id=?',
                                    ('ready', inst['instance_id']))
                    self._event(inst['instance_id'], 'recovered', 'fault window ended')

    def active_instances(self, generation: int | None = None) -> list[dict]:
        if generation is None:
            rows = self.db.execute('''SELECT * FROM rollout_instances
                WHERE object_id=? AND state!='retired' ORDER BY instance_id''',
                (self.object_id,)).fetchall()
        else:
            rows = self.db.execute('''SELECT * FROM rollout_instances
                WHERE object_id=? AND generation=? AND state!='retired' ORDER BY instance_id''',
                (self.object_id, generation)).fetchall()
        return [dict(r) for r in rows]

    def free_slots(self) -> list[int]:
        used = {r['slot'] for r in self.active_instances()}
        return [s for s in range(1, self.config()['total_slots'] + 1) if s not in used]

    def start_instance(self, generation: int) -> str | None:
        """Allocate a real slot and start an instance. Allocated != healthy."""
        free = self.free_slots()
        if not free:
            return None
        slot = free[0]
        seq = self.db.execute('SELECT COUNT(*) AS n FROM rollout_instances WHERE object_id=?',
                              (self.object_id,)).fetchone()[0] + 1
        instance_id = f'{self.object_id}-i{seq}'
        ready_at = self.now + self.config()['startup_ticks']
        with self.db:
            self.db.execute('INSERT INTO rollout_instances VALUES (?,?,?,?,?,?,?)',
                            (instance_id, self.object_id, generation, slot,
                             self.now, ready_at, 'starting'))
            self._event(instance_id, 'start', f'slot {slot} allocated; ready at {ready_at}')
        return instance_id

    def retire(self, instance_id: str, reason: str):
        with self.db:
            self.db.execute('UPDATE rollout_instances SET state=? WHERE instance_id=?',
                            ('retired', instance_id))
            self._event(instance_id, 'retire', reason)
            self.set_routing(instance_id, False, reason)

    # -- routing -------------------------------------------------------------
    def set_routing(self, instance_id: str, in_traffic: bool, reason: str):
        with self.db:
            self.db.execute('INSERT INTO rollout_routing VALUES (?,?,?,?)',
                            (instance_id, self.now, int(in_traffic), reason))

    def routing_state(self, instance_id: str) -> bool:
        row = self.db.execute('''SELECT in_traffic FROM rollout_routing
            WHERE instance_id=? ORDER BY at_time DESC, rowid DESC LIMIT 1''',
            (instance_id,)).fetchone()
        return bool(row and row[0])

    def routed_instances(self, generation: int | None = None) -> list[dict]:
        routed = []
        for inst in self.active_instances(generation):
            if self.routing_state(inst['instance_id']):
                routed.append(inst)
        return routed

    def healthy_serving(self) -> list[dict]:
        """Instances that are both actually Ready and currently carrying traffic."""
        return [i for i in self.routed_instances() if i['state'] == 'ready']

    # -- traffic --------------------------------------------------------------
    def deliver(self, requests_per_tick: int | None = None) -> list[dict]:
        cfg = self.config()
        rpt = cfg['requests_per_tick'] if requests_per_tick is None else requests_per_tick
        members = self.routed_instances()
        delivered = []
        with self.db:
            for _ in range(rpt):
                seq = self.db.execute(
                    'SELECT request_seq FROM rollout_clock WHERE object_id=?',
                    (self.object_id,)).fetchone()[0] + 1
                self.db.execute('UPDATE rollout_clock SET request_seq=? WHERE object_id=?',
                                (seq, self.object_id))
                request_id = f'{self.object_id}-req{seq}'
                if not members:
                    record = (request_id, self.object_id, self.now, None, None, 0,
                              'dropped-no-healthy-serving-instance')
                else:
                    served = dict(self.db.execute('''SELECT instance_id, COUNT(*) AS n
                        FROM rollout_requests WHERE object_id=? GROUP BY instance_id''',
                        (self.object_id,)).fetchall())
                    target = min(members, key=lambda i: (served.get(i['instance_id'], 0),
                                                         i['instance_id']))
                    ok = target['state'] == 'ready'
                    detail = 'served' if ok else f"error-{self._fault_class(target)}"
                    record = (request_id, self.object_id, self.now, target['generation'],
                              target['instance_id'], int(ok), detail)
                self.db.execute('INSERT INTO rollout_requests VALUES (?,?,?,?,?,?,?)', record)
                delivered.append({'request_id': request_id, 'at_time': self.now,
                                  'generation': record[3], 'instance_id': record[4],
                                  'ok': bool(record[5]), 'detail': record[6]})
        return delivered

    def _fault_class(self, inst: dict) -> str:
        fault = self._fault_active(inst['generation'])
        return fault['fault_class'] if fault else 'transient'

    def requests(self) -> list[dict]:
        return [dict(r) for r in self.db.execute('''SELECT * FROM rollout_requests
            WHERE object_id=? ORDER BY at_time,request_id''', (self.object_id,)).fetchall()]

    # -- verification windows --------------------------------------------------
    def open_window(self, generation: int) -> int:
        row = self.db.execute('''SELECT * FROM rollout_verification_windows
            WHERE object_id=? AND generation=? AND closed_at IS NULL''',
            (self.object_id, generation)).fetchone()
        if row:
            return row['started_at']
        seq = self.db.execute(
            'SELECT COALESCE(MAX(window_seq),0)+1 FROM rollout_verification_windows WHERE object_id=? AND generation=?',
            (self.object_id, generation)).fetchone()[0]
        with self.db:
            self.db.execute('INSERT INTO rollout_verification_windows VALUES (?,?,?,?,?,?)',
                            (self.object_id, generation, seq, self.now, None, None))
        return self.now

    def close_window(self, generation: int, reason: str):
        with self.db:
            self.db.execute('''UPDATE rollout_verification_windows SET closed_at=?, reason=?
                WHERE object_id=? AND generation=? AND closed_at IS NULL''',
                (self.now, reason, self.object_id, generation))

    def window_start(self, generation: int) -> int:
        row = self.db.execute('''SELECT started_at FROM rollout_verification_windows
            WHERE object_id=? AND generation=? AND closed_at IS NULL''',
            (self.object_id, generation)).fetchone()
        return row['started_at'] if row else self.now

    def window_stats(self, generation: int, started_at: int) -> dict:
        rows = self.db.execute('''SELECT generation, ok, COUNT(*) AS n FROM rollout_requests
            WHERE object_id=? AND at_time>=? GROUP BY generation, ok''',
            (self.object_id, started_at)).fetchall()
        success = sum(r['n'] for r in rows if r['generation'] == generation and r['ok'])
        errors = sum(r['n'] for r in rows if r['generation'] == generation and not r['ok'])
        dropped = sum(r['n'] for r in rows if r['generation'] is None and not r['ok'])
        return {'successes': success, 'errors': errors, 'dropped': dropped,
                'window_started_at': started_at}


class FeedbackRolloutController:
    """Reconcile desired generation against real instance/request evidence.

    The controller holds no in-memory phase state: every decision is recomputed
    from the persisted ledger and simulator evidence, so replaying the same
    event stream yields the same decisions.
    """

    def __init__(self, sim: ClusterSimulator):
        self.sim = sim
        self.book = sim.book
        self.object_id = sim.object_id

    def _record(self, generation: int, phase: str, action: str, wait_reason: str,
                detail: dict):
        routed_new = len(self.sim.routed_instances(generation))
        routed_old = len(self.sim.routed_instances(generation - 1))
        with self.sim.db:
            self.sim.db.execute('INSERT INTO rollout_decisions VALUES (?,?,?,?,?,?,?,?,?,?)',
                                (self.object_id, self.sim.now, generation, phase, action,
                                 wait_reason, len(self.sim.healthy_serving()),
                                 routed_new, routed_old, json.dumps(detail, sort_keys=True)))

    def reconcile(self) -> dict | None:
        generation = self.sim.latest_generation()
        if generation is None:
            return None
        ticket = self.book.ticket(self.object_id, generation)
        if ticket.status in ('succeeded', 'isolated'):
            return None
        cfg = self.sim.config()
        old_generation = generation - 1
        active_old = self.sim.active_instances(old_generation)
        routed_new = self.sim.routed_instances(generation)
        has_old = bool(active_old)

        # Retry backoff from a transient verification failure: do not advance.
        if ticket.status == 'waiting' and ticket.due_at > self.sim.now:
            phase = 'candidate-verification' if has_old else 'bootstrap-verification'
            self._record(generation, phase, 'wait', 'retry-backoff',
                         {'due_at': ticket.due_at, 'attempts': ticket.attempts})
            return {'action': 'wait', 'wait_reason': 'retry-backoff'}

        # 1) Failure feedback: a routed instance that is no longer Ready is
        #    pulled from traffic before any old replica is retired.
        withdrawn = []
        for inst in routed_new:
            if inst['state'] != 'ready':
                self.sim.set_routing(inst['instance_id'], False,
                                     'failure feedback: unhealthy instance withdrawn')
                withdrawn.append(inst['instance_id'])

        # 2) Start candidate instances into genuinely free slots.
        started = []
        free = self.sim.free_slots()
        while len(self.sim.active_instances(generation)) < cfg['target_replicas'] and free:
            instance_id = self.sim.start_instance(generation)
            if instance_id is None:
                break
            started.append(instance_id)
            free.pop(0)

        # 3) Admit Ready new instances into traffic (opens the verification window).
        admitted = []
        for inst in self.sim.active_instances(generation):
            if inst['state'] == 'ready' and not self.sim.routing_state(inst['instance_id']):
                if not has_old or self.sim.routed_instances(old_generation):
                    self.sim.set_routing(inst['instance_id'], True,
                                         'candidate admitted for verification traffic')
                    admitted.append(inst['instance_id'])
        if admitted:
            self.sim.open_window(generation)

        # Recompute evidence after routing maintenance.
        active_old = self.sim.active_instances(old_generation)
        active_new = self.sim.active_instances(generation)
        routed_old = self.sim.routed_instances(old_generation)
        routed_new = self.sim.routed_instances(generation)
        healthy = self.sim.healthy_serving()
        stats = self.sim.window_stats(generation, self.sim.window_start(generation))
        budget_breached = stats['errors'] > cfg['error_budget']
        verified = (stats['successes'] >= cfg['verify_successes']
                    and stats['errors'] <= cfg['error_budget'])

        if not has_old:
            phase = 'serving-new' if verified else 'bootstrap-verification'
        elif not verified:
            phase = 'candidate-verification'
        elif active_old:
            phase = 'cutover'
        else:
            phase = 'serving-new'

        detail = {'stats': stats, 'withdrawn': withdrawn, 'started': started,
                  'admitted': admitted, 'healthy_serving': len(healthy),
                  'min_capacity': cfg['min_capacity']}

        # 4) Error budget breach: reset verification, keep the old generation.
        if budget_breached:
            for inst in routed_new:
                self.sim.set_routing(inst['instance_id'], False,
                                     'verification error budget breached; traffic rolled back')
            self.sim.close_window(generation, 'error-budget-reset')
            next_ticket = self.book.attempt(self.object_id, generation, self.sim.now,
                                            'transient', None)
            if next_ticket.status == 'isolated':
                self._record(generation, phase, 'isolate', 'retry-budget-exhausted', detail)
                return {'action': 'isolate', 'wait_reason': 'retry-budget-exhausted'}
            detail['backoff_until'] = next_ticket.due_at
            self._record(generation, phase, 'rollback-traffic', 'verification-failure-backoff',
                         detail)
            return {'action': 'rollback-traffic',
                    'wait_reason': 'verification-failure-backoff'}

        # 5) Not enough real verification traffic yet: hold, never retire old.
        if not verified:
            if routed_new:
                wait_reason = 'awaiting-verification-traffic'
            elif active_new:
                # Candidates exist but are starting or recovering from a fault.
                wait_reason = 'awaiting-ready-candidates'
            elif not self.sim.free_slots():
                wait_reason = 'awaiting-free-slot'
            else:
                wait_reason = 'awaiting-ready-candidates'
            self._record(generation, phase, 'wait', wait_reason, detail)
            return {'action': 'wait', 'wait_reason': wait_reason}

        # 6) Verification evidence holds. Gen 1 has nothing to cut over.
        if not has_old:
            effect_id = f'{self.object_id}-g{generation}-verified-effect'
            self.book.attempt(self.object_id, generation, self.sim.now, None,
                              effect_id, True)
            self.sim.close_window(generation, 'verified')
            self._record(generation, phase, 'complete', '', detail)
            return {'action': 'complete', 'effect_id': effect_id}

        # 7) Cut over: retire old replicas only while committed capacity holds.
        retired = []
        healthy_ids = {h['instance_id'] for h in healthy}
        for inst in active_old:
            # Healthy serving after this retirement must stay >= min_capacity.
            if len(healthy_ids) - (1 if inst['instance_id'] in healthy_ids else 0) \
                    >= cfg['min_capacity']:
                self.sim.retire(inst['instance_id'], 'new generation verified; cutover')
                retired.append(inst['instance_id'])
                healthy_ids.discard(inst['instance_id'])
        detail['retired_old'] = retired
        if self.sim.active_instances(old_generation):
            self._record(generation, 'cutover', 'retire-old-batch',
                         'awaiting-healthy-new-capacity', detail)
            return {'action': 'retire-old-batch',
                    'wait_reason': 'awaiting-healthy-new-capacity'}

        effect_id = f'{self.object_id}-g{generation}-verified-effect'
        self.book.attempt(self.object_id, generation, self.sim.now, None, effect_id, True)
        self.sim.close_window(generation, 'verified')
        self._record(generation, 'serving-new', 'complete', '', detail)
        return {'action': 'complete', 'effect_id': effect_id}


class RolloutRuntime:
    """Reopenable deterministic driver wiring simulator and controller together."""

    def __init__(self, book: ReconcileBook, object_id: str, **config):
        self.book = book
        self.object_id = object_id
        existing = book.db.execute('SELECT object_id FROM rollout_config WHERE object_id=?',
                                   (object_id,)).fetchone()
        if existing:
            self.sim = ClusterSimulator.reopen(book, object_id)
        else:
            self.sim = ClusterSimulator(book, object_id, **config)
        self.controller = FeedbackRolloutController(self.sim)

    def advance(self, ticks: int = 1, requests_per_tick: int | None = None) -> list[dict]:
        """Run lifecycle -> real traffic delivery -> feedback reconciliation."""
        trace = []
        for _ in range(ticks):
            self.sim.lifecycle_tick()
            requests = self.sim.deliver(requests_per_tick)
            decision = self.controller.reconcile()
            # Snapshot after reconciliation so the trace matches the live state.
            trace.append({'tick': self.sim.now, 'requests': requests, 'decision': decision,
                          'healthy_serving': len(self.sim.healthy_serving())})
        return trace

    def run_until_terminal(self, max_ticks: int = 500,
                           requests_per_tick: int | None = None) -> list[dict]:
        trace = []
        generation = self.sim.latest_generation()
        for _ in range(max_ticks):
            trace.extend(self.advance(1, requests_per_tick))
            ticket = self.book.ticket(self.object_id, generation)
            if ticket.status in ('succeeded', 'isolated'):
                return trace
        raise RolloutError('rollout did not reach a terminal state within tick budget')

    def decisions(self) -> list[dict]:
        return [dict(r) for r in self.book.db.execute('''SELECT * FROM rollout_decisions
            WHERE object_id=? ORDER BY at_time''', (self.object_id,)).fetchall()]
