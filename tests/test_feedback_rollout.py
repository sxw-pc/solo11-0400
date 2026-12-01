"""Feedback-driven rollout tests driven by the persisted local simulator.

The tests never tell the controller that a phase passed: they only submit
generations and script fault windows.  Instance startup, failure, recovery and
request delivery are advanced by the simulator itself and persisted in SQLite,
and the controller reconciles strictly from that evidence.
"""

import pathlib
import sqlite3
import tempfile
import unittest

from cloudlab.reconcile import ReconcileBook, RolloutRuntime
from cloudlab.reconcile_report import build_rollout_report


def make_runtime(path, object_id='svc', **overrides):
    db = sqlite3.connect(str(path))
    db.row_factory = sqlite3.Row
    book = ReconcileBook(db)
    config = dict(total_slots=4, target_replicas=3, min_capacity=2,
                  startup_ticks=2, verify_successes=5, error_budget=2,
                  requests_per_tick=2)
    config.update(overrides)
    return RolloutRuntime(book, object_id, **config), db


class FeedbackRolloutTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = pathlib.Path(self.tmp.name) / 'rollout.sqlite'
        self.runtime, self.db = make_runtime(self.path)
        self.sim = self.runtime.sim
        self.book = self.runtime.book
        self.object_id = 'svc'

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def advance(self, ticks):
        trace = []
        for _ in range(ticks):
            step = self.runtime.advance(1)[0]
            # Contract checked at every step: the traced serving count is the
            # live count of instances that are both Ready and carrying traffic.
            self.assertEqual(step['healthy_serving'], len(self.sim.healthy_serving()))
            trace.append(step)
        return trace

    def test_full_rollout_then_new_generation_failure_keeps_evidence_separate(self):
        # --- First generation: a full real rollout, not just first readiness ---
        self.sim.submit_generation(1, {'image': 'img:v1'})
        self.runtime.run_until_terminal()
        self.assertEqual(self.book.ticket(self.object_id, 1).status, 'succeeded')
        report1 = build_rollout_report(self.book, self.object_id, 1)
        self.assertGreaterEqual(report1['completion_evidence']['served_successes'], 5)
        self.assertEqual(report1['completion_evidence']['served_errors'], 0)
        self.assertEqual(report1['ready_without_traffic'], [])
        self.assertEqual(report1['min_capacity_violations'], [])
        first_effect = self.book.outcome(self.object_id, 1)['effect_id']

        # Prior traffic evidence remains persisted after a new generation starts.
        requests_after_gen1 = len(self.sim.requests())
        self.assertGreater(requests_after_gen1, 0)

        # --- Second generation submitted after the successful release ---
        self.sim.submit_generation(2, {'image': 'img:v2'})
        self.sim.inject_fault(2, self.sim.now + 3, self.sim.now + 4)
        # New candidate starts into the single spare slot; old replicas stay.
        self.advance(1)
        self.assertEqual(len(self.sim.active_instances(1)), 3)
        self.assertEqual(len(self.sim.active_instances(2)), 1)
        self.assertEqual(len(self.sim.healthy_serving()), 3)  # only old gen serves
        self.assertEqual(
            self.runtime.decisions()[-1]['wait_reason'], 'awaiting-ready-candidates')

        # Candidate becomes Ready and starts receiving verification traffic.
        self.advance(2)
        routed_gen2 = self.sim.routed_instances(2)
        self.assertEqual(len(routed_gen2), 1)
        # Old replicas are still fully present while verification is pending.
        self.assertEqual(len(self.sim.active_instances(1)), 3)

        # The injected intermittent failure actually hits a routed candidate.
        self.advance(1)
        gen2_requests = [r for r in self.sim.requests() if r['generation'] == 2]
        self.assertTrue(any(not r['ok'] for r in gen2_requests),
                        'failure feedback must come from a real failed request')
        # Failure feedback withdraws the candidate; no old replica is retired.
        self.assertEqual(self.sim.routed_instances(2), [])
        self.assertEqual(len(self.sim.active_instances(1)), 3)
        self.assertGreaterEqual(len(self.sim.healthy_serving()), 2)

        # Finish the rollout: recovery re-verifies, then old generation is retired.
        self.runtime.run_until_terminal()
        self.assertEqual(self.book.ticket(self.object_id, 2).status, 'succeeded')
        report2 = build_rollout_report(self.book, self.object_id, 2)
        # The old successful release is not copied as the new one's proof.
        self.assertGreaterEqual(report2['completion_evidence']['served_successes'], 5)
        self.assertLessEqual(report2['completion_evidence']['served_errors'], 2)
        self.assertGreater(
            report2['completion_evidence']['prior_generation_traffic_kept_separate'], 0)
        self.assertEqual(report2['ready_without_traffic'], [])
        self.assertEqual(len(report2['retired_old_instances']), 3)
        self.assertEqual(report2['active_old_instances'], [])
        self.assertNotEqual(self.book.outcome(self.object_id, 2)['effect_id'], first_effect)
        # Late old-generation successes inside the new verification window are
        # persisted but never counted as the new generation's proof.
        windows = report2['completion_evidence']['verification_windows']
        self.assertTrue(windows)
        old_successes_in_window = [r for r in self.sim.requests()
                                   if r['generation'] == 1 and r['ok']
                                   and r['at_time'] >= windows[0]['started_at']]
        self.assertGreater(len(old_successes_in_window), 0)
        gen2_successes = [r for r in self.sim.requests()
                          if r['generation'] == 2 and r['ok']]
        self.assertEqual(report2['completion_evidence']['served_successes'],
                         len(gen2_successes))
        # Gen-1 evidence is still intact and its report still recomputes success.
        self.assertEqual(build_rollout_report(self.book, self.object_id, 1)['outcome'],
                         'succeeded')
        self.assertEqual(report2['min_capacity_violations'], [])
        # Routing is now entirely owned by the new generation.
        routed_gens = {i['generation'] for i in self.sim.routed_instances()}
        self.assertEqual(routed_gens, {2})

    def test_ready_without_traffic_is_not_completion_proof(self):
        self.sim.submit_generation(1, {'image': 'img:v1'})
        # Reconcile once to allocate and start the instances, then advance only
        # the simulator clock so they become Ready without any traffic delivery.
        self.runtime.controller.reconcile()
        self.sim.lifecycle_tick()
        self.sim.lifecycle_tick()
        ready = [i for i in self.sim.active_instances(1) if i['state'] == 'ready']
        self.assertTrue(ready)
        self.assertEqual(self.sim.requests(), [])
        decision = self.runtime.controller.reconcile()
        self.assertEqual(decision['action'], 'wait')
        self.assertEqual(decision['wait_reason'], 'awaiting-verification-traffic')
        self.assertEqual(self.book.ticket(self.object_id, 1).status, 'queued')
        # Now real traffic flows and the release completes on traffic evidence.
        self.runtime.run_until_terminal()
        report = build_rollout_report(self.book, self.object_id, 1)
        self.assertEqual(report['outcome'], 'succeeded')
        self.assertEqual(report['recomputed_outcome'], 'succeeded')
        self.assertEqual(report['ready_without_traffic'], [])

    def test_capacity_shortage_is_a_wait_not_a_fake_success(self):
        # Tight cluster: target=min=3 with only 3 slots leaves no room for a
        # candidate group beside the running old generation.
        path = pathlib.Path(self.tmp.name) / 'tight.sqlite'
        runtime, db = make_runtime(path, object_id='tight',
                                   total_slots=3, target_replicas=3, min_capacity=3)
        try:
            sim = runtime.sim
            sim.submit_generation(1, {'image': 'img:v1'})
            runtime.run_until_terminal()
            sim.submit_generation(2, {'image': 'img:v2'})
            for _ in range(6):
                runtime.advance(1)
                self.assertEqual(len(sim.active_instances(1)), 3,
                                 'old replicas must not be retired without a verified candidate')
            report = build_rollout_report(runtime.book, 'tight', 2)
            # The rollout is stuck waiting on real capacity, not "succeeded".
            self.assertIn(report['outcome'], ('queued', 'waiting'))
            self.assertEqual(report['last_wait_reason'], 'awaiting-free-slot')
            self.assertEqual(report['retired_old_instances'], [])
            self.assertEqual(report['completion_evidence']['served_successes'], 0)
            self.assertEqual(report['min_capacity_violations'], [])
        finally:
            db.close()

    def test_error_budget_breach_rolls_back_and_preserves_old_service(self):
        # Tight error budget: two failed verification requests breach it.
        path = pathlib.Path(self.tmp.name) / 'breach.sqlite'
        runtime, db = make_runtime(path, error_budget=1)
        try:
            sim = runtime.sim
            sim.submit_generation(1, {'image': 'img:v1'})
            runtime.run_until_terminal()
            sim.submit_generation(2, {'image': 'img:v2'}, retry_budget=2)
            now = sim.now
            # Two separate intermittent failures: the first resets verification
            # into backoff, the second exhausts the retry budget.
            sim.inject_fault(2, now + 3, now + 8)
            sim.inject_fault(2, now + 11, now + 16)
            runtime.run_until_terminal(max_ticks=60)
            self.assertEqual(runtime.book.ticket('svc', 2).status, 'isolated')
            report = build_rollout_report(runtime.book, 'svc', 2)
            self.assertGreater(report['completion_evidence']['served_errors'],
                               sim.config()['error_budget'])
            # Rollback removed new-gen traffic; every old replica still serves.
            self.assertEqual(sim.routed_instances(2), [])
            self.assertEqual(len(sim.routed_instances(1)), 3)
            self.assertEqual(report['retired_old_instances'], [])
            self.assertEqual(len(report['active_old_instances']), 3)
            actions = [d['action'] for d in runtime.decisions()]
            self.assertIn('rollback-traffic', actions)
            self.assertIn('isolate', actions)
            self.assertEqual(report['min_capacity_violations'], [])
        finally:
            db.close()

    def test_breach_backoff_then_reverify_and_complete(self):
        # Budget 1: the first intermittent failure breaches, rolls traffic back,
        # backs off via the ledger, then recovery re-verifies and completes.
        path = pathlib.Path(self.tmp.name) / 'retry.sqlite'
        runtime, db = make_runtime(path, error_budget=1)
        try:
            sim = runtime.sim
            sim.submit_generation(1, {'image': 'img:v1'})
            runtime.run_until_terminal()
            sim.submit_generation(2, {'image': 'img:v2'}, retry_budget=3)
            now = sim.now
            sim.inject_fault(2, now + 3, now + 5)
            runtime.run_until_terminal(max_ticks=80)
            self.assertEqual(runtime.book.ticket('svc', 2).status, 'succeeded')
            report = build_rollout_report(runtime.book, 'svc', 2)
            self.assertEqual(report['recomputed_outcome'], 'succeeded')
            windows = report['completion_evidence']['verification_windows']
            self.assertEqual([w['reason'] for w in windows],
                             ['error-budget-reset', 'verified'])
            reasons = [d['wait_reason'] for d in runtime.decisions()]
            self.assertIn('verification-failure-backoff', reasons)
            self.assertIn('retry-backoff', reasons)
            # The old generation served through the whole incident, then retired.
            self.assertEqual(len(report['retired_old_instances']), 3)
            self.assertEqual(report['min_capacity_violations'], [])
        finally:
            db.close()

    def test_deterministic_replay_from_persisted_state(self):
        def drive(path):
            runtime, db = make_runtime(path)
            sim = runtime.sim
            sim.submit_generation(1, {'image': 'img:v1'})
            sim.inject_fault(1, 4, 5)
            runtime.run_until_terminal()
            digest1 = build_rollout_report(runtime.book, 'svc', 1)['digest']
            sim.submit_generation(2, {'image': 'img:v2'})
            sim.inject_fault(2, sim.now + 3, sim.now + 4)
            runtime.run_until_terminal()
            report = build_rollout_report(runtime.book, 'svc', 2)
            decisions = [(d['at_time'], d['phase'], d['action'], d['wait_reason'],
                          d['healthy_serving'], d['routed_new'], d['routed_old'])
                         for d in runtime.decisions()]
            requests = [(r['at_time'], r['generation'], r['instance_id'], r['ok'])
                        for r in sim.requests()]
            db.close()
            return digest1, report, decisions, requests

        a = drive(pathlib.Path(self.tmp.name) / 'a.sqlite')
        b = drive(pathlib.Path(self.tmp.name) / 'b.sqlite')
        self.assertEqual(a[1]['digest'], b[1]['digest'])
        self.assertEqual(a[2], b[2])
        self.assertEqual(a[3], b[3])
        self.assertEqual(a[0], b[0])

    def test_reopen_runtime_continues_from_persisted_clock(self):
        self.sim.submit_generation(1, {'image': 'img:v1'})
        self.advance(3)
        tick_before = self.sim.now
        runtime2 = RolloutRuntime(self.book, self.object_id)
        self.assertEqual(runtime2.sim.now, tick_before)
        runtime2.run_until_terminal()
        self.assertEqual(self.book.ticket(self.object_id, 1).status, 'succeeded')


if __name__ == '__main__':
    unittest.main()
