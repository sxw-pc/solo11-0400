"""Regression tests for stepwise write-ownership handoff.

The fixture is always one object, two controllers and two targets, each target
backed by its own SQLite file.  The control database and the target databases
are separate connections to separate files and never share a transaction.
"""

import json
import pathlib
import sqlite3
import tempfile
import unittest

from cloudlab.effect_handoff import (
    AuthorityGate, Controller, FencedPermit, PermitConflict, TuningHandoff,
    TargetUnavailable, UnknownPermit,
)
from cloudlab.reconcile import ReconcileBook, ReconcileError, intent_digest
from cloudlab.reconcile_report import build_report
from cloudlab.target_adapter import REJECTED, TargetStore

OBJECT = 'object-1'
T1, T2 = 'target-a', 'target-b'
OLD, NEW = 'controller-old', 'controller-new'
SPEC1 = {'replicas': 2, 'image': 'local/example:v1'}
SPEC2 = {'replicas': 4, 'image': 'local/example:v2'}

# Either fence proves the stale permit was stopped at the commit point: the
# target's local generation fence (defence in depth) or the authority gate.
FENCE_REASONS = {'fenced-by-local-generation', 'fenced-permit-lease-handoff'}


class HandoffTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.tmp.name)
        self.control_path = self.root / 'control.sqlite'
        self.target_paths = {T1: self.root / f'{T1}.sqlite',
                             T2: self.root / f'{T2}.sqlite'}
        self.tick = 100
        self.book = ReconcileBook(self._connect_control())
        self.gate = AuthorityGate(self.book)
        self.targets = {tid: TargetStore(path, tid, OBJECT)
                        for tid, path in self.target_paths.items()}
        self.old = Controller(OLD, self.gate, self.clock)
        self.new = Controller(NEW, self.gate, self.clock)
        self.workflow = TuningHandoff(self.book, self.gate, self.clock)

    def tearDown(self):
        self.book.db.close()
        for target in self.targets.values():
            target.close()
        self.tmp.cleanup()

    def clock(self):
        self.tick += 1
        return self.tick

    def _connect_control(self):
        db = sqlite3.connect(str(self.control_path))
        db.row_factory = sqlite3.Row
        return db

    def reopen_all(self):
        """Simulate a restart: reopen every database file from disk."""
        self.book.db.close()
        for target in self.targets.values():
            target.close()
        self.book = ReconcileBook(self._connect_control())
        self.gate = AuthorityGate(self.book)
        self.targets = {tid: TargetStore(path, tid, OBJECT)
                        for tid, path in self.target_paths.items()}
        self.old = Controller(OLD, self.gate, self.clock)
        self.new = Controller(NEW, self.gate, self.clock)
        self.workflow = TuningHandoff(self.book, self.gate, self.clock)

    def open_generation_1(self, budget=3):
        self.workflow.open_generation(OBJECT, 1, SPEC1, OLD, budget=budget)

    def begin_then_complete_handoff(self, controller=NEW, generation=None):
        self.workflow.begin_handoff(OBJECT, controller)
        return self.workflow.complete_handoff(OBJECT, controller, generation,
                                              targets=self.targets)

    def content_of(self, target):
        return [json.loads(c['content']) for c in target.commits()]


class InterruptionFixture(HandoffTestBase):
    """Shared interleaving used to validate both interruption positions."""

    def old_permit_each_target(self):
        permits = {}
        for tid in (T1, T2):
            permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                           target_id=tid, spec=SPEC1)
            request = self.old.send_request(
                self.targets[tid], permit, SPEC1,
                receipt_id=f'r-{tid}-old')
            permits[tid] = (permit, request)
        return permits

    def assert_no_write_sneaks_past_handoff(self, pending_target):
        """A request only received before handoff must never commit after it."""
        permit, request = self.permits[pending_target]
        with self.assertRaises(FencedPermit):
            self.targets[pending_target].commit_write(
                request['receipt_id'], self.clock(), self.gate)
        row = self.targets[pending_target].request(request['receipt_id'])
        self.assertEqual(row['state'], REJECTED)
        self.assertIn(row['reject_reason'], FENCE_REASONS)
        self.assertEqual(self.targets[pending_target].write_count(), 0)
        # Re-sending the same permit cannot manufacture a second write either.
        # Receipt is accepted, but the commit point fences it again durably.
        resent = self.old.send_request(self.targets[pending_target], permit, SPEC1,
                                       receipt_id=f'r-{pending_target}-resend')
        self.assertEqual(resent['state'], 'received')
        with self.assertRaises(FencedPermit):
            self.targets[pending_target].commit_write(
                resent['receipt_id'], self.clock(), self.gate)
        self.assertIn(
            self.targets[pending_target].request(resent['receipt_id'])['reject_reason'],
            FENCE_REASONS)
        self.assertEqual(self.targets[pending_target].write_count(), 0)


class TestWriteHandoffInterruption(InterruptionFixture):

    def test_interruption_one_request_only_received_is_blocked_after_handoff(self):
        self.open_generation_1()
        self.permits = self.old_permit_each_target()
        # Both requests are only RECEIVED (no reservation, no commit) when the
        # old controller loses contact and the ticket is handed over.
        lease = self.begin_then_complete_handoff()
        self.assertEqual(lease['controller_id'], NEW)
        self.assertEqual(lease['epoch'], 2)
        for tid in (T1, T2):
            self.assert_no_write_sneaks_past_handoff(tid)
        # Nothing was ever written on either target.
        self.assertEqual(self.targets[T1].write_count(), 0)
        self.assertEqual(self.targets[T2].write_count(), 0)

    def test_interruption_two_committed_but_receipt_lost_is_recovered(self):
        self.open_generation_1()
        self.permits = self.old_permit_each_target()
        # T1 commits before the handoff; its receipt never reaches the old
        # controller. T2's request stays received-only.
        permit_t1, request_t1 = self.permits[T1]
        commit = self.old.commit_at_target(self.targets[T1], request_t1)
        self.assertEqual(commit['effect_id'], permit_t1['effect_id'])
        self.begin_then_complete_handoff()
        # T2's late commit must be refused at the target.
        self.assert_no_write_sneaks_past_handoff(T2)
        # New controller recovers T1's durable effect from target evidence,
        # without anyone re-supplying effect_confirmed=True.
        recovery = self.workflow.recover_effects(OBJECT, self.targets, SPEC1)
        self.assertEqual(recovery['unreachable_targets'], [])
        self.assertIn(permit_t1['effect_id'], recovery['adopted_effect_ids'])
        # Attribution is preserved: the recovered effect is still owned by the
        # OLD controller, derived from permit evidence rather than a caller flag.
        attestation = next(a for a in self.book.attestations(OBJECT)
                           if a['effect_id'] == permit_t1['effect_id'])
        self.assertEqual(attestation['controller_id'], OLD)
        self.assertEqual(attestation['disposition'], 'adopted')
        self.assertEqual(attestation['permit_id'], permit_t1['permit_id'])
        # T1 still shows exactly one real write; recovery created no new one.
        self.assertEqual(self.targets[T1].write_count(), 1)
        # New controller finishes the current generation on the open target.
        permit2 = self.new.issue_permit(object_id=OBJECT, generation=1,
                                        target_id=T2, spec=SPEC1)
        request2 = self.new.send_request(self.targets[T2], permit2, SPEC1,
                                         receipt_id='r-t2-new')
        self.new.commit_at_target(self.targets[T2], request2)
        settlement = self.workflow.settle_generation(
            OBJECT, 1, self.targets, f'settlement-gen1')
        self.assertTrue(settlement['settled'])
        self.assertEqual(self.book.outcome(OBJECT, 1)['status'], 'succeeded')
        # The adopted effect and the new effect each appear once.
        self.assertEqual(self.targets[T1].write_count(), 1)
        self.assertEqual(self.targets[T2].write_count(), 1)

    def test_same_permit_retry_is_idempotent_and_cannot_renew_identity(self):
        self.open_generation_1()
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        request = self.old.send_request(self.targets[T1], permit, SPEC1,
                                        receipt_id='r-same')
        # Identical retry before commit returns the same request/reservation.
        again = self.old.send_request(self.targets[T1], permit, SPEC1,
                                      receipt_id='r-same')
        self.assertEqual(again['receipt_id'], request['receipt_id'])
        self.old.commit_at_target(self.targets[T1], request)
        # Reusing the receipt with another effect is rejected at the gate.
        with self.assertRaises(PermitConflict):
            forged = self.targets[T1].prepare_write(
                self.gate, permit_id=permit['permit_id'], receipt_id='r-forged',
                generation=1, epoch=permit['epoch'],
                intent_digest=permit['intent_digest'], effect_id='forged-effect',
                content=SPEC1, at_time=self.clock())
            self.targets[T1].commit_write(forged['receipt_id'], self.clock(),
                                          self.gate)
        self.assertEqual(self.targets[T1].write_count(), 1)


class TestGateAndChannelFailures(HandoffTestBase):

    def test_gate_unreachable_blocks_every_write_fail_closed(self):
        self.open_generation_1()
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        # Receipt does not consult the gate: the request is simply received.
        received = self.old.send_request(self.targets[T1], permit, SPEC1,
                                         receipt_id='r-blocked')
        self.assertEqual(received['state'], 'received')
        # With the authority table unreachable the commit point must fail
        # closed: no reservation, no durable write.
        self.gate.available = False
        with self.assertRaises(TargetUnavailable):
            self.targets[T1].commit_write('r-blocked', self.clock(), self.gate)
        self.assertEqual(self.targets[T1].write_count(), 0)
        with self.assertRaises(TargetUnavailable):
            self.workflow.begin_handoff(OBJECT, NEW)
        # Restoring the authority allows the same intent to proceed, using the
        # already-received request rather than re-issuing a permit.
        self.gate.available = True
        commit = self.targets[T1].commit_write('r-blocked', self.clock(),
                                               self.gate)
        self.assertEqual(commit['effect_id'], permit['effect_id'])
        self.gate.book.note_permit_committed(permit['permit_id'], self.clock())
        self.assertEqual(self.targets[T1].write_count(), 1)

    def test_management_channel_down_but_write_channel_up_keeps_tuning_alive(self):
        self.open_generation_1()
        self.begin_then_complete_handoff()
        # T1 management plane is unreachable; the data path still works.
        self.targets[T1].fail_management_channel()
        permit = self.new.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        request = self.new.send_request(self.targets[T1], permit, SPEC1,
                                        receipt_id='r-mgmt-isolated')
        self.new.commit_at_target(self.targets[T1], request)
        self.assertEqual(self.targets[T1].write_count(), 1)
        # Recovery scans cannot claim T1's effect while management is down.
        recovery = self.workflow.recover_effects(OBJECT, self.targets, SPEC1)
        self.assertEqual(recovery['unreachable_targets'], [T1])
        self.assertEqual(recovery['adopted_effect_ids'], [])
        # Waiting must not be mis-recorded as a terminal/recovered state.
        self.assertEqual(self.book.ticket(OBJECT, 1).status, 'queued')
        # After the management channel returns, evidence recovery succeeds.
        self.targets[T1].restore_management_channel()
        recovery = self.workflow.recover_effects(OBJECT, self.targets, SPEC1)
        self.assertEqual(recovery['unreachable_targets'], [])

    def test_target_local_generation_fence_rejects_stale_permit(self):
        self.open_generation_1()
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        request = self.old.send_request(self.targets[T1], permit, SPEC1,
                                        receipt_id='r-local-fence')
        self.begin_then_complete_handoff()
        # The target learned epoch 2 via the management channel; its local
        # fence refuses the epoch-1 request before even consulting the gate.
        self.assertEqual(self.targets[T1].current_ownership()['known_epoch'], 2)
        with self.assertRaises(FencedPermit) as ctx:
            self.targets[T1].commit_write('r-local-fence', self.clock(), self.gate)
        self.assertEqual(str(ctx.exception), 'fenced-by-local-generation')
        self.assertEqual(
            self.targets[T1].request('r-local-fence')['reject_reason'],
            'fenced-by-local-generation')
        self.assertEqual(self.targets[T1].write_count(), 0)


class TestRestartAndLateEvidence(HandoffTestBase):

    def test_partial_handoff_restart_then_resume(self):
        self.open_generation_1()
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        request = self.old.send_request(self.targets[T1], permit, SPEC1,
                                        receipt_id='r-mid')
        self.workflow.begin_handoff(OBJECT, NEW)  # epoch 2 fenced, not completed
        # Process restart with the handoff half-applied.
        self.reopen_all()
        lease = self.book.lease(OBJECT)
        self.assertEqual(lease['status'], 'fenced')
        self.assertEqual(lease['epoch'], 1)
        # The pre-handoff request still cannot commit after the restart: the
        # gate is consulted fresh at commit time, not from any cached check.
        with self.assertRaises(FencedPermit):
            self.targets[T1].commit_write('r-mid', self.clock(), self.gate)
        # Completing the handoff is idempotent/resumable from durable state.
        completed = self.workflow.complete_handoff(OBJECT, NEW,
                                                   targets=self.targets)
        self.assertEqual((completed['epoch'], completed['status']), (2, 'active'))
        self.assertEqual(self.targets[T1].write_count(), 0)

    def test_late_effect_from_other_generation_or_intent_cannot_complete_ticket(self):
        self.open_generation_1()
        # A gen-1 effect commits and is durable.
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        request = self.old.send_request(self.targets[T1], permit, SPEC1,
                                        receipt_id='r-g1')
        self.old.commit_at_target(self.targets[T1], request)
        # Object moves to generation 2 with a different intent.
        self.book.submit(OBJECT, 2, SPEC2, self.clock())
        self.begin_then_complete_handoff(generation=2)
        recovery = self.workflow.recover_effects(OBJECT, self.targets, SPEC2)
        # The gen-1 effect is retained but stays foreign-late and cannot adopt.
        self.assertEqual(recovery['adopted_effect_ids'], [])
        attestation = self.book.attestations(OBJECT)[0]
        self.assertEqual(attestation['disposition'], 'foreign-late')
        self.assertEqual(attestation['generation'], 1)
        # It cannot settle the gen-2 ticket and is never deleted.
        settlement = self.workflow.settle_generation(OBJECT, 2, self.targets,
                                                     'settle-g2')
        self.assertFalse(settlement['settled'])
        self.assertEqual(len(self.book.attestations(OBJECT)), 1)
        # Re-running adoption with the old intent still refuses it for gen 2.
        again = self.workflow.recover_effects(OBJECT, self.targets, SPEC2)
        self.assertEqual(again['adopted_effect_ids'], [])
        self.assertEqual(len(self.book.attestations(OBJECT)), 1)

    def test_pending_pre_handoff_requests_complete_after_targets_recover(self):
        self.open_generation_1()
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        self.old.send_request(self.targets[T1], permit, SPEC1,
                              receipt_id='r-pending')
        # Target write channel fails before the commit; nothing is durable yet.
        self.targets[T1].fail_write_channel()
        with self.assertRaises(TargetUnavailable):
            self.targets[T1].commit_write('r-pending', self.clock(), self.gate)
        self.reopen_all()
        self.targets[T1].restore_write_channel()
        # No handoff happened: once reachable again the same intent completes.
        request = self.targets[T1].request('r-pending')
        self.assertEqual(request['state'], 'received')
        self.old.commit_at_target(self.targets[T1], request)
        self.assertEqual(self.targets[T1].write_count(), 1)
        self.old.collect_receipt(self.targets[T1], permit['effect_id'])
        self.assertEqual(
            self.book.attestations(OBJECT)[0]['disposition'], 'foreign-late')
        # Adopting it against the current intent closes the loop.
        adopted = self.book.adopt_attestations(OBJECT, 1, intent_digest(SPEC1))
        self.assertEqual(adopted, [permit['effect_id']])


class TestOldControllerReturnsAfterSuccess(HandoffTestBase):

    def _finish_generation_one(self):
        self.open_generation_1()
        for tid, receipt in ((T1, 'r1-g1'), (T2, 'r2-g1')):
            permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                           target_id=tid, spec=SPEC1)
            request = self.old.send_request(self.targets[tid], permit, SPEC1,
                                            receipt_id=receipt)
            self.old.commit_at_target(self.targets[tid], request)
        result = self.workflow.settle_generation(OBJECT, 1, self.targets,
                                                 'settle-g1')
        self.assertTrue(result['settled'])

    def test_old_controller_resumes_but_old_permits_stay_blocked(self):
        self._finish_generation_one()
        gen1_attempts = self.book.ticket(OBJECT, 1).attempts
        # New generation and a new owner take over.
        self.book.submit(OBJECT, 2, SPEC2, self.clock())
        self.begin_then_complete_handoff(generation=2)
        # Old controller comes back and replays its gen-1 permits on both
        # targets. Receipt alone cannot write; the commit point fences them.
        old_permits = [p for p in self.book.permits(OBJECT) if p['epoch'] == 1]
        self.assertEqual(len(old_permits), 2)
        for permit in old_permits:
            request = self.old.send_request(
                self.targets[permit['target_id']], permit, SPEC1,
                receipt_id=f"stale-{permit['permit_id']}")
            self.assertEqual(request['state'], 'received')
            with self.assertRaises(FencedPermit):
                self.targets[permit['target_id']].commit_write(
                    request['receipt_id'], self.clock(), self.gate)
            self.assertIn(
                self.targets[permit['target_id']].request(
                    request['receipt_id'])['reject_reason'],
                FENCE_REASONS)
        # No extra writes; gen-1 attribution remains exactly as settled.
        self.assertEqual(self.targets[T1].write_count(), 1)
        self.assertEqual(self.targets[T2].write_count(), 1)
        self.assertEqual(self.book.outcome(OBJECT, 1)['status'], 'succeeded')
        # The settled attempt budget is not re-consumed.
        self.assertEqual(self.book.ticket(OBJECT, 1).attempts, gen1_attempts)
        # The object is not held hostage: a legal gen-2 tuning completes.
        for tid, receipt in ((T1, 'r1-g2'), (T2, 'r2-g2')):
            permit = self.new.issue_permit(object_id=OBJECT, generation=2,
                                           target_id=tid, spec=SPEC2)
            request = self.new.send_request(self.targets[tid], permit, SPEC2,
                                            receipt_id=receipt)
            self.new.commit_at_target(self.targets[tid], request)
        settled = self.workflow.settle_generation(OBJECT, 2, self.targets,
                                                  'settle-g2')
        self.assertTrue(settled['settled'])
        self.assertEqual(self.book.outcome(OBJECT, 2)['status'], 'succeeded')
        self.assertEqual(self.targets[T1].write_count(), 2)
        self.assertEqual(self.targets[T2].write_count(), 2)


class TestPersistenceAndReporting(HandoffTestBase):

    def test_control_and_targets_are_independent_sqlite_databases(self):
        self.open_generation_1()
        permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                       target_id=T1, spec=SPEC1)
        request = self.old.send_request(self.targets[T1], permit, SPEC1,
                                        receipt_id='r-indep')
        self.old.commit_at_target(self.targets[T1], request)
        # Distinct files; the target table cannot exist in the control DB.
        self.assertNotEqual(self.control_path, self.target_paths[T1])
        with self.assertRaises(sqlite3.OperationalError):
            self.book.db.execute('SELECT * FROM target_commits')
        # The control table cannot exist in the target DB.
        with self.assertRaises(sqlite3.OperationalError):
            self.targets[T1].db.execute('SELECT * FROM queue_tickets')

    def test_reopened_databases_show_real_writes_rights_and_rejections(self):
        self.open_generation_1()
        permits = {}
        for tid in (T1, T2):
            permit = self.old.issue_permit(object_id=OBJECT, generation=1,
                                           target_id=tid, spec=SPEC1)
            self.old.send_request(self.targets[tid], permit, SPEC1,
                                  receipt_id=f'pre-{tid}')
            permits[tid] = permit
        self.begin_then_complete_handoff()
        for tid in (T1, T2):
            with self.assertRaises(FencedPermit):
                self.targets[tid].commit_write(f'pre-{tid}', self.clock(),
                                               self.gate)
        # Reopen everything: verification must rely purely on disk state.
        self.reopen_all()
        self.assertEqual(self.book.lease(OBJECT)['controller_id'], NEW)
        self.assertEqual(self.book.lease(OBJECT)['epoch'], 2)
        for tid in (T1, T2):
            self.assertEqual(self.targets[tid].write_count(), 0)
            row = self.targets[tid].request(f'pre-{tid}')
            self.assertIn(row['reject_reason'], FENCE_REASONS)
            self.assertEqual(row['permit_id'], permits[tid]['permit_id'])

    def test_report_contains_attribution_blocked_requests_and_generations(self):
        self.open_generation_1()
        # T1 commits (receipt later lost), T2 only receives.
        p1 = self.old.issue_permit(object_id=OBJECT, generation=1,
                                   target_id=T1, spec=SPEC1)
        r1 = self.old.send_request(self.targets[T1], p1, SPEC1, receipt_id='rp1')
        self.old.commit_at_target(self.targets[T1], r1)
        p2 = self.old.issue_permit(object_id=OBJECT, generation=1,
                                   target_id=T2, spec=SPEC1)
        self.old.send_request(self.targets[T2], p2, SPEC1, receipt_id='rp2')
        self.begin_then_complete_handoff()
        with self.assertRaises(FencedPermit):
            self.targets[T2].commit_write('rp2', self.clock(), self.gate)
        self.workflow.recover_effects(OBJECT, self.targets, SPEC1)
        report = build_report(self.book, OBJECT, 1, self.targets)
        self.assertEqual(report['target_write_counts'], {T1: 1, T2: 0})
        self.assertEqual(report['current_lease']['controller_id'], NEW)
        self.assertEqual(report['handoff_count'], 1)
        blocked = report['blocked_old_requests']
        self.assertEqual([b['receipt_id'] for b in blocked], ['rp2'])
        self.assertIn(blocked[0]['reject_reason'], FENCE_REASONS)
        self.assertIn(p1['effect_id'], report['adopted_effect_ids'])
        self.assertEqual(report['generation_terminal'], {1: 'queued'})
        # The report digest is deterministic and covers target-side evidence.
        again = build_report(self.book, OBJECT, 1, self.targets)
        self.assertEqual(again['digest'], report['digest'])


if __name__ == '__main__':
    unittest.main()
