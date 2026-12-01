"""Regression tests for write-authority handoff.

The tests use one object, two controllers and two targets.  Every target has
its own SQLite database (persistent content + commit log); the control book has
its own SQLite database.  No transaction spans the control and target stores.

Interleavings exercised here (matching the acceptance checklist):

* old request only received by the target, then authority transfers;
* old effect committed but the receipt back to the controller is lost;
* target management channel unreachable / authority table unreachable;
* target accepting but committing later (paused);
* restart after a partial takeover;
* the old controller returning after a successful takeover.

Assertions read real target state -- reopened from disk -- plus the control
book's terminal outcomes and the recomputed report.
"""

import pathlib
import sqlite3
import tempfile
import unittest

from cloudlab.effect_target import (Target, TargetPaused, TargetRefusal,
                                    TargetUnavailable)
from cloudlab.reconcile import ReconcileBook, ReconcileError, WriteController
from cloudlab.reconcile_report import build_report


class HandoffHarness:
    """One control DB + two independent target DBs on a temporary directory."""

    def __init__(self, folder: pathlib.Path):
        self.folder = pathlib.Path(folder)
        self.control_path = self.folder / 'control.sqlite'
        self.target_paths = {'t1': self.folder / 'target-1.sqlite',
                             't2': self.folder / 'target-2.sqlite'}
        self.open()

    def open(self):
        self.db = sqlite3.connect(str(self.control_path))
        self.db.row_factory = sqlite3.Row
        self.book = ReconcileBook(self.db)
        self.targets = {name: Target(str(path)) for name, path in self.target_paths.items()}
        return self

    def reopen(self):
        """Simulate a full process restart: close and reopen every store."""
        for target in self.targets.values():
            target.close()
        self.db.close()
        return self.open()

    def controller(self, controller_id, object_id='alpha'):
        controller = WriteController(self.book, object_id, controller_id, self.targets)
        return controller

    def filed_targets(self):
        """Read target state through *freshly reopened* connections."""
        result = {}
        for name, path in self.target_paths.items():
            fresh = Target(str(path))
            try:
                result[name] = fresh.snapshot()
            finally:
                fresh.close()
        return result

    def control_rows(self, table, object_id='alpha'):
        rows = self.db.execute('SELECT * FROM %s WHERE object_id=? ORDER BY rowid' % table,
                               (object_id,)).fetchall()
        return [dict(r) for r in rows]

    def terminal(self, object_id='alpha'):
        return self.book.outcome(object_id, 1)

    def close(self):
        for target in self.targets.values():
            target.close()
        self.db.close()


class EffectHandoffTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.h = HandoffHarness(pathlib.Path(self.tmp.name))

    def tearDown(self):
        self.h.close()
        self.tmp.cleanup()

    # -- helpers ---------------------------------------------------------
    def submit(self, generation, spec, at_time=1):
        return self.h.book.submit('alpha', generation, spec, at_time)

    def commit_counts(self):
        return {name: snap['commits'] for name, snap in self.h.filed_targets().items()}

    def total_writes(self):
        return {name: len(rows) for name, rows in self.commit_counts().items()}

    def fences(self):
        return {name: snap['fences'].get('alpha')
                for name, snap in self.h.filed_targets().items()}

    # -- 1. baseline -----------------------------------------------------
    def test_baseline_handoff_writes_each_target_once(self):
        self.submit(1, {'replicas': 2})
        controller = self.h.controller('old')
        self.assertEqual(controller.acquire(1), 1)
        result = controller.reconcile(1, 2)
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(report['outcome'], 'succeeded')
        self.assertEqual(report['write_authority']['handoff']['status'], 'recovered')
        self.assertEqual(report['targets']['write_effect_counts'], {'t1': 1, 't2': 1})
        self.assertEqual(self.fences()['t1']['lease_epoch'], 1)

    # -- 2. old request received, then takeover --------------------------
    def test_received_old_request_cannot_commit_after_handoff(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        self.assertEqual(old.deliver(permit, 't1', 3)['outcome'], 'accepted')
        # Old controller stops before committing; authority transfers.
        new = self.h.controller('new')
        new.acquire(3)
        self.assertEqual(new.reconcile(1, 3)['status'], 'succeeded')
        # The stale permit is now refused at the target's commit point.
        late = old.commit(permit, 't1', 4)
        self.assertEqual(late['outcome'], 'blocked')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        blocked = report['write_authority']['blocked_old_requests']
        self.assertTrue(any(x['reason'].startswith('target authority epoch') for x in blocked))
        # The blocked request is retained as evidence, not deleted.
        rejects = self.h.filed_targets()['t1']['rejections']
        self.assertTrue(any(r['permit_id'] == permit['permit_id'] for r in rejects))

    def test_received_old_request_refused_when_new_generation_control_takes_over(self):
        """Generation change also fences the received old request out."""
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit1 = old.issue(1, 2)
        old.deliver(permit1, 't1', 2)
        self.submit(2, {'replicas': 3}, at_time=3)
        new = self.h.controller('new')
        new.acquire(3)
        self.assertEqual(new.reconcile(2, 4)['status'], 'succeeded')
        late = old.commit(permit1, 't1', 5)
        self.assertEqual(late['outcome'], 'blocked')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        generations = {c['generation'] for rows in self.commit_counts().values() for c in rows}
        self.assertEqual(generations, {2})

    # -- 3. committed but receipt lost -----------------------------------
    def test_committed_effect_with_lost_receipt_is_adopted_not_rewritten(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        old.deliver(permit, 't1', 2)
        # The target commits, but the receipt never reaches the controller.
        committed = old.commit(permit, 't1', 3, record_receipt=False)
        self.assertEqual(committed['outcome'], 'committed')
        self.assertEqual(self.h.targets['t1'].write_effect_count('alpha'), 1)

        # Takeover before the receipt is observed by anyone.
        new = self.h.controller('new')
        new.acquire(4)
        result = new.reconcile(1, 4)
        self.assertEqual(result['status'], 'succeeded')
        self.assertIn('t1', result['effects'])
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        adopted = report['write_authority']['adopted_effects']
        self.assertTrue(any(x['target'] == 't1' for x in adopted))
        self.assertEqual(report['outcome'], 'succeeded')
        # Provenance came from the target, not from a caller-supplied flag.
        self.assertEqual(self.h.targets['t1'].commit_for_intent(
            'alpha', 1)['effect_id'], result['effects']['t1'])

    def test_late_receipt_after_takeover_does_not_complete_generation(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        old.deliver(permit, 't1', 2)
        committed = old.commit(permit, 't1', 3, record_receipt=False)
        # Generation 2 arrives before the gen-1 receipt; gen 1 is superseded.
        self.submit(2, {'replicas': 3}, at_time=4)
        new = self.h.controller('new')
        new.acquire(5)
        self.assertEqual(new.reconcile(2, 5)['status'], 'succeeded')
        # The old receipt finally arrives, attributed to generation 1.
        old.record_late_receipt(permit, 't1', committed['effect_id'], 6)
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(report['outcome'], 'superseded')
        self.assertTrue(report['write_authority']['late_effects'])
        # The late effect is retained in the target, not deleted.
        self.assertEqual(self.h.targets['t1'].write_effect_count('alpha'), 2)

    # -- 4. management channel isolation ---------------------------------
    def test_management_unreachable_blocks_new_writes_until_ack(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        for name in ('t1', 't2'):
            old.deliver(permit, name, 2)
            old.commit(permit, name, 3)
        # Restart + takeover; t2's management channel is down, so the new
        # generation's fence cannot be installed everywhere.
        self.submit(2, {'replicas': 5}, at_time=4)
        self.h.targets['t2'].set_management_reachable(False)
        new = self.h.controller('new')
        new.acquire(4)
        waiting = new.reconcile(2, 6)
        self.assertEqual(waiting['status'], 'waiting')
        report = build_report(self.h.book, 'alpha', 2, self.h.targets)
        self.assertEqual(report['outcome'], 'waiting')
        self.assertNotIn(report['outcome'], ('succeeded', 'recovered'))
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})  # no gen-2 write

        # Management channel restored: handoff completes and writes proceed.
        self.h.targets['t2'].set_management_reachable(True)
        done = new.reconcile(2, 7)
        self.assertEqual(done['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 2, 't2': 2})
        self.assertEqual(self.fences()['t2']['generation'], 2)
        self.assertEqual(self.fences()['t2']['lease_epoch'], new.epoch)

    def test_write_channel_only_unreachable_leaves_handoff_waiting(self):
        self.subject_submit_and_handoff_ready()
        new = self.h.controller('new')
        new.acquire(3)
        self.h.targets['t1'].set_write_reachable(False)
        result = new.reconcile(1, 4)
        self.assertEqual(result['status'], 'waiting')
        # t2 may have committed; t1 did not.  The generation is not recovered.
        self.assertEqual(self.h.targets['t1'].write_effect_count('alpha'), 0)
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(report['outcome'], 'waiting')
        self.assertTrue(report['write_authority']['pending_requests'])
        # Restore and finish.
        self.h.targets['t1'].set_write_reachable(True)
        done = new.reconcile(1, 5)
        self.assertEqual(done['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})

    def subject_submit_and_handoff_ready(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 1)

    # -- 5. authority table unreachable ----------------------------------
    def test_authority_unreachable_stops_writes_and_reports_waiting(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        old.deliver(permit, 't1', 2)
        old.commit(permit, 't1', 3)
        # Authority store drops out mid-generation.
        self.h.book.set_authority_available(False)
        stop = old.reconcile(1, 4)
        self.assertEqual(stop['status'], 'waiting')
        self.assertEqual(self.h.targets['t2'].write_effect_count('alpha'), 0)
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(report['outcome'], 'waiting')
        # Authority restored: the run completes, and the earlier t1 effect is
        # not duplicated.
        self.h.book.set_authority_available(True)
        done = old.reconcile(1, 5)
        self.assertEqual(done['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})

    # -- 6. paused commit ------------------------------------------------
    def test_target_receives_then_commits_later(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        self.h.targets['t2'].pause_commits(True)
        for name in ('t1', 't2'):
            self.assertEqual(old.deliver(permit, name, 2)['outcome'], 'accepted')
        self.assertEqual(old.commit(permit, 't1', 3)['outcome'], 'committed')
        paused = old.commit(permit, 't2', 3)
        self.assertEqual(paused['outcome'], 'pending')
        # Request is durably accepted but no effect yet.
        self.assertEqual(self.h.targets['t2'].write_effect_count('alpha'), 0)
        accepts = self.h.targets['t2'].accepts('alpha')
        self.assertEqual(accepts[0]['status'], 'accepted')
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertNotEqual(report['outcome'], 'succeeded')
        # Unpause and let the same permit commit.
        self.h.targets['t2'].pause_commits(False)
        done = old.commit(permit, 't2', 4)
        self.assertEqual(done['outcome'], 'committed')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})

    # -- 7. restart after partial takeover -------------------------------
    def test_partial_handoff_survives_restart(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        old.deliver(permit, 't1', 2)
        old.commit(permit, 't1', 3)
        # Simulate crash: no receipt recorded for t1, no t2 work at all.
        self.h.reopen()
        new = self.h.controller('new')
        new.acquire(4)
        result = new.reconcile(1, 4)
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertTrue(any(x['target'] == 't1'
                            for x in report['write_authority']['adopted_effects']))
        self.assertEqual(report['outcome'], 'succeeded')

    # -- 8. duplicate permit cannot create a second write ----------------
    def test_duplicate_permit_and_receipt_cannot_write_twice(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        old.deliver(permit, 't1', 2)
        first = old.commit(permit, 't1', 3)
        self.assertEqual(first['outcome'], 'committed')
        # Same permit, new receipt id: returns the same effect, no new write.
        again = old.commit(permit, 't1', 4, receipt_id='receipt-swapped')
        self.assertEqual(again['outcome'], 'duplicate')
        self.assertEqual(again['effect_id'], first['effect_id'])
        # A fresh permit id for the same intent is also mapped, not rewritten.
        swapped = dict(permit, permit_id='permit-swapped')
        replay = self.h.targets['t1'].commit(swapped, 'receipt-swapped-2', 5)
        self.assertEqual(replay.outcome, 'duplicate')
        self.assertEqual(replay.effect_id, first['effect_id'])
        self.assertEqual(self.h.targets['t1'].write_effect_count('alpha'), 1)

    # -- 9. old controller returns after successful takeover -------------
    def test_old_controller_resumes_but_cannot_displace_new_generation(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        stale_permit = old.issue(1, 2)
        old.deliver(stale_permit, 't1', 2)
        new = self.h.controller('new')
        new.acquire(3)
        self.assertEqual(new.reconcile(1, 3)['status'], 'succeeded')
        gen1_terminal = self.h.book.outcome('alpha', 1)

        # Old controller wakes up and resumes.  By default acquire() does not
        # steal from the live holder, so it only learns the current epoch and
        # stays stale; its old permit is refused and gen 1 is untouched.
        self.assertEqual(old.acquire(4, steal=False), 2)
        self.assertEqual(old.commit(stale_permit, 't1', 5)['outcome'], 'blocked')
        self.assertEqual(old.reconcile(1, 6)['status'], 'succeeded')
        self.assertEqual(self.h.book.outcome('alpha', 1), gen1_terminal)

        # The live controller (new) still advances the next generation.
        self.submit(2, {'replicas': 4}, at_time=7)
        advanced = new.reconcile(2, 8)
        self.assertEqual(advanced['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 2, 't2': 2})
        generations = sorted(c['generation'] for rows in self.commit_counts().values()
                             for c in rows)
        self.assertEqual(generations, [1, 1, 2, 2])
        # Old permit is still blocked; the new generation's tickets are settled.
        self.assertEqual(self.h.book.outcome('alpha', 1)['status'], 'succeeded')
        self.assertEqual(self.h.book.outcome('alpha', 2)['status'], 'succeeded')
        report = build_report(self.h.book, 'alpha', 2, self.h.targets)
        terminals = {(t['generation'], t['status'])
                     for t in report['generation_terminals']}
        self.assertIn((1, 'succeeded'), terminals)
        self.assertIn((2, 'succeeded'), terminals)

    # -- 10. trust boundary: no cached authority check is reused ---------
    def test_commit_rechecks_fence_in_target_transaction(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        # The controller's own lease is still valid at issuance, but the target
        # fence is advanced behind its back (as a competing controller would).
        self.submit(2, {'replicas': 4}, at_time=3)
        self.h.targets['t1'].set_fence('alpha', 2, self.h.book.spec_digest('alpha', 2),
                                       lease_epoch=2, at_time=3)
        outcome = old.commit(permit, 't1', 4)
        self.assertEqual(outcome['outcome'], 'blocked')
        self.assertEqual(self.h.targets['t1'].write_effect_count('alpha'), 0)

    def test_different_intent_effect_cannot_complete_current_ticket(self):
        self.submit(1, {'replicas': 2})
        # A frozen/stale target holds a fence for a *different* intent version
        # (an earlier spec at the same generation number, e.g. recovered from
        # an older attempt) and the current permit must not match it.
        stale_target = Target(str(self.h.folder / 'target-stale.sqlite'))
        self.addCleanup(stale_target.close)
        stale_target.set_fence('alpha', 1, '0' * 64, 1, 1)
        permit = {'permit_id': 'permit:alpha:g1:e1', 'receipt_id': 'r', 'object_id': 'alpha',
                  'generation': 1, 'spec_digest': self.h.book.spec_digest('alpha', 1),
                  'lease_epoch': 1}
        with self.assertRaises(TargetRefusal) as ctx:
            stale_target.receive(permit, 'r', 2)  # acceptance is fine...
            stale_target.commit(permit, 'r', 2)   # ...commit must refuse the spec
        self.assertIn('spec', str(ctx.exception))
        self.assertEqual(stale_target.write_effect_count('alpha'), 0)

    # -- 11. attempt accounting is not consumed twice --------------------
    def test_settled_generation_does_not_retry_or_consume_attempts(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.reconcile(1, 2)
        attempts_before = len(self.h.book.effect_attempts('alpha', 1))
        again = old.reconcile(1, 3)
        self.assertEqual(again['status'], 'succeeded')
        self.assertEqual(again['reason'], 'generation already settled')
        self.assertEqual(len(self.h.book.effect_attempts('alpha', 1)), attempts_before)
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})

    # -- 12. report evidence readers -------------------------------------
    def test_report_reads_reopened_target_state(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.reconcile(1, 2)
        # Close the live handles; the report must read from disk.
        for target in self.h.targets.values():
            target.close()
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(report['targets']['write_effect_counts'], {'t1': 1, 't2': 1})
        self.assertEqual(report['targets']['current_fences']['t1']['lease_epoch'], 1)
        self.assertEqual(report['outcome'], 'succeeded')

    # -- 13. target local fence refuses an unacknowledged newer epoch ----
    def test_target_fence_refuses_unacknowledged_epoch_monotonicity(self):
        self.h.targets['t1'].set_fence('alpha', 1, 'a' * 64, 2, 1)
        # Epoch cannot move backwards when generation is unchanged.
        with self.assertRaises(ValueError):
            self.h.targets['t1'].set_fence('alpha', 1, 'a' * 64, 1, 2)
        # Generation cannot move backwards at all.
        with self.assertRaises(ValueError):
            self.h.targets['t1'].set_fence('alpha', 0, 'a' * 64, 3, 3)
        # Advancing both is accepted.
        self.h.targets['t1'].set_fence('alpha', 2, 'b' * 64, 3, 4)
        self.assertEqual(self.h.targets['t1'].fence('alpha')['generation'], 2)

    # -- 14. pending old receipt does not delete committed effect --------
    def test_blocked_request_is_retained_with_reason(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        old.deliver(permit, 't1', 2)
        new = self.h.controller('new')
        new.acquire(3)
        new.reconcile(1, 3)
        old.commit(permit, 't1', 4)
        rejections = self.h.filed_targets()['t1']['rejections']
        self.assertTrue(rejections)
        self.assertEqual(rejections[0]['permit_id'], permit['permit_id'])
        self.assertIn('authority epoch', rejections[0]['reason'])
        # And the control-side report retains the blocked request.
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        blocked = report['write_authority']['blocked_old_requests']
        self.assertEqual(blocked[0]['permit_id'], permit['permit_id'])

    # -- 15. stale lease guard on issuance -------------------------------
    def test_stale_controller_cannot_issue_after_new_lease(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        new = self.h.controller('new')
        new.acquire(2)
        with self.assertRaises(ReconcileError):
            old.issue(1, 3)
        # The new controller can only issue after its own fence is acknowledged.
        self.assertEqual(new.refresh_handoff(1, 3)['status'], 'ready')
        self.assertEqual(new.issue(1, 3)['lease_epoch'], 2)

    # -- 16. the required combined interleaving --------------------------
    def test_two_interruption_positions_share_one_generation(self):
        """Old request only *received* on t1; old effect *committed* on t2 with
        its receipt lost.  After takeover t1 must not commit, t2 must be
        adopted from target evidence, and the generation still settles."""
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        # t1: received only.  t2: received then committed, receipt lost.
        self.assertEqual(old.deliver(permit, 't1', 2)['outcome'], 'accepted')
        self.assertEqual(old.deliver(permit, 't2', 2)['outcome'], 'accepted')
        committed = old.commit(permit, 't2', 3, record_receipt=False)
        self.assertEqual(committed['outcome'], 'committed')
        self.assertEqual(self.total_writes(), {'t1': 0, 't2': 1})

        # Takeover.  No caller-supplied confirmed=true is provided anywhere.
        new = self.h.controller('new')
        new.acquire(4)
        result = new.reconcile(1, 4)
        self.assertEqual(result['status'], 'succeeded')
        # t1's stale accepted permit never commits; t2's effect is adopted.
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        self.assertEqual(result['effects']['t2'], committed['effect_id'])
        # The stale controller's late commit is refused at the target.
        self.assertEqual(old.commit(permit, 't1', 5)['outcome'], 'blocked')
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(report['outcome'], 'succeeded')
        self.assertTrue(any(x['target'] == 't2'
                            for x in report['write_authority']['adopted_effects']))
        self.assertTrue(any(x['permit_id'] == permit['permit_id']
                            for x in report['write_authority']['blocked_old_requests']))
        # Target-side evidence still holds the old rejected request.
        rejects = self.h.filed_targets()['t1']['rejections']
        self.assertTrue(any(r['permit_id'] == permit['permit_id'] for r in rejects))

    # -- 18. acceptance is not authority; only the fence decides -------------
    def test_pre_handoff_acceptance_does_not_imply_commit_authority(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        old.refresh_handoff(1, 2)
        permit = old.issue(1, 2)
        # Accepted on both targets before takeover.
        for name in ('t1', 't2'):
            self.assertEqual(old.deliver(permit, name, 2)['outcome'], 'accepted')
            self.assertEqual(self.h.targets[name].write_effect_count('alpha'), 0)
        # Takeover advances the fence to a new epoch without any commit.
        new = self.h.controller('new')
        new.acquire(3)
        self.assertEqual(new.refresh_handoff(1, 3)['status'], 'ready')
        # The accepted-but-uncommitted old permit is refused at every target.
        for name in ('t1', 't2'):
            outcome = old.commit(permit, name, 4)
            self.assertEqual(outcome['outcome'], 'blocked')
            self.assertEqual(self.h.targets[name].write_effect_count('alpha'), 0)
        # And the new controller completes the generation for real.
        self.assertEqual(new.reconcile(1, 5)['status'], 'succeeded')
        self.assertEqual(self.total_writes(), {'t1': 1, 't2': 1})
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        self.assertEqual(len(report['write_authority']['blocked_old_requests']), 2)
        self.assertEqual(report['outcome'], 'succeeded')
    def test_each_target_has_its_own_receipt(self):
        self.submit(1, {'replicas': 2})
        old = self.h.controller('old')
        old.acquire(1)
        result = old.reconcile(1, 2)
        report = build_report(self.h.book, 'alpha', 1, self.h.targets)
        receipts = report['write_authority']['receipts']
        self.assertEqual(len({r['receipt_id'] for r in receipts}), 2)
        self.assertEqual({r['target_name'] for r in receipts}, {'t1', 't2'})
        self.assertEqual(len(result['effects']), 2)


if __name__ == '__main__':
    unittest.main()
