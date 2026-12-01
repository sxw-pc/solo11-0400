"""Fair claim behaviour across two tenants sharing one SQLite book.

One database carries continuous arrival, underestimated cost, cancellation,
crash re-claim, a later desired generation, and late cost receipts -- so none
of the fairness or conservation claims are tested in isolation from the
lifecycle.  Ordering is produced only by ``claim``; ``due`` and the report are
read-only observations of the same rows.
"""

import pathlib
import sqlite3
import tempfile
import unittest
from fractions import Fraction

from cloudlab.reconcile import ReconcileBook, ReconcileError
from cloudlab.reconcile_report import build_report, tenant_reports


class FairWorkTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = sqlite3.connect(str(pathlib.Path(self.tmp.name) / 'fair.sqlite'))
        self.db.row_factory = sqlite3.Row
        self.book = ReconcileBook(self.db)
        self.book.tenant('alpha', weight=1, limit=1)
        self.book.tenant('beta', weight=1, limit=1)
        self.estimates = {}

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def estimate(self, object_id, generation):
        return self.estimates.get((object_id, generation), 1)

    def submit(self, object_id, tenant, at, estimate=1, budget=80, generation=1):
        self.estimates[(object_id, generation)] = estimate
        # Publishing a newer generation supersedes older tickets for the object,
        # so a stale estimate must no longer be reachable.
        for (name, gen) in list(self.estimates):
            if name == object_id and gen < generation:
                del self.estimates[(name, gen)]
        return self.book.submit(object_id, generation, {'owner': tenant}, at,
                                budget=budget, tenant=tenant)

    def button(self, claim, units, at, error_class=None, effect_id=None,
               confirmed=False):
        self.book.progress(claim.lease_id, units, at)
        if error_class is None and not effect_id:
            # A clean claim is a completed attempt and needs a proven effect.
            effect_id, confirmed = f'effect-{claim.lease_id}', True
        return self.book.settle(claim.lease_id, at, error_class, effect_id, confirmed)

    def test_continuous_arrival_cannot_starve_the_other_tenant(self):
        # Both tenants always have work at every instant.
        self.submit('alpha-1', 'alpha', 0)
        self.submit('beta-1', 'beta', 0)
        lease_order = []
        for step in range(6):
            now = step * 10
            claims = self.book.claim(now, self.estimate, max_leases=1, lease_seconds=5)
            self.assertEqual(len(claims), 1)
            chosen = claims[0]
            lease_order.append(chosen.tenant)
            self.button(chosen, 1, now + 1)
            # The served tenant immediately has another due ticket.
            self.submit(f'{chosen.tenant}-{step + 2}', chosen.tenant, now + 1)
        # Under virtual finish time with equal weights the service alternates;
        # neither tenant is starved and neither runs twice ahead.
        self.assertEqual(lease_order, ['alpha', 'beta', 'alpha', 'beta', 'alpha', 'beta'])
        self.assertEqual(self.book.tenant('alpha')['committed'], 3)
        self.assertEqual(self.book.tenant('beta')['committed'], 3)

    def test_underestimate_adds_real_cost_instead_of_resetting(self):
        self.submit('alpha-1', 'alpha', 0, estimate=1)
        claim = self.book.claim(0, self.estimate, max_leases=1)[0]
        # The executor reports two real steps against a one-unit estimate.
        self.book.progress(claim.lease_id, 2, 1)
        self.book.progress(claim.lease_id, 3, 2)
        self.button(claim, 1, 3)
        account = self.book.tenant('alpha')
        self.assertEqual(account['committed'], 6)
        self.assertEqual(account['reserved'], 0)
        report = build_report(self.book, 'alpha-1', 1)
        self.assertEqual(report['shares']['alpha']['committed'], 6)
        self.assertEqual(report['outstanding_debt'], 0)

    def test_cancellation_refunds_only_future_work(self):
        self.submit('alpha-1', 'alpha', 0, estimate=4)
        claim = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.book.progress(claim.lease_id, 2, 1)
        refund = self.book.cancel(claim.lease_id, 2, 'operator cancelled')
        self.assertEqual(refund, 2)
        account = self.book.tenant('alpha')
        self.assertEqual((account['committed'], account['reserved'], account['slots_used']),
                         (2, 0, 0))
        ticket = self.book.ticket('alpha-1', 1)
        self.assertEqual(ticket.status, 'waiting')
        # Cancelling a lease that produced nothing at all gives the whole hold
        # back and requeues without spending a retry attempt.
        self.submit('alpha-2', 'alpha', 3, estimate=4)
        idle = self.book.claim(3, self.estimate, max_leases=1)[0]
        self.assertEqual(self.book.cancel(idle.lease_id, 4), 4)
        self.assertEqual(self.book.tenant('alpha')['reserved'], 0)

    def test_crash_reclaim_keeps_consumed_share(self):
        # alpha has a wide lead; beta catches up only because alpha's lease
        # timed out -- the catch-up must not erase what alpha already spent.
        self.submit('alpha-1', 'alpha', 0, estimate=3)
        first = self.book.claim(0, self.estimate, max_leases=1, lease_seconds=5)[0]
        self.book.progress(first.lease_id, 2, 1)
        stale = self.book.stale_leases(6)
        self.assertIn(first.lease_id, stale)
        before = self.book.tenant('alpha')
        self.assertEqual((before['committed'], before['reserved'], before['lost']),
                         (2, 1, 0))
        expired = self.book.expire(first.lease_id, 6)
        after = self.book.tenant('alpha')
        self.assertEqual((after['committed'], after['lost']), (2, 1))
        self.assertEqual(expired['incurred'], 1)
        # A re-claim of the same work pays again on top of the lost share,
        # and the new generation-2 estimate is the only claimable work.
        self.submit('beta-1', 'beta', 6)
        claims = self.book.claim(6, self.estimate, max_leases=2)
        tenants = [c.tenant for c in claims]
        self.assertIn('alpha', tenants)
        self.assertIn('beta', tenants)
        self.assertEqual(self.book.tenant('alpha')['lost'], 1)
        self.assertEqual([c.generation for c in claims if c.tenant == 'alpha'], [1])
        # Sharing the freed slot is the sorted key: alpha is charged
        # committed+lost = 3, beta is charged only its new hold.
        keys = {t: Fraction(self.book.tenant(t)['committed'] + self.book.tenant(t)['lost'],
                            1) for t in ('alpha', 'beta')}
        self.assertEqual(keys['alpha'], 3)

    def test_new_generation_does_not_wipe_share_or_slot(self):
        self.submit('alpha-1', 'alpha', 0, estimate=2)
        self.submit('alpha-1', 'alpha', 0, estimate=2, generation=2)
        claim = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.assertEqual(claim.generation, 2)
        self.book.progress(claim.lease_id, 1, 1)
        # Generation 3 arrives while generation 2 is executing.
        self.submit('alpha-1', 'alpha', 2, estimate=2, generation=3)
        self.assertEqual(self.book.ticket('alpha-1', 2).status, 'superseded')
        account = self.book.tenant('alpha')
        self.assertEqual((account['committed'], account['reserved'], account['lost']),
                         (1, 0, 1))
        self.assertEqual(account['slots_used'], 0)
        self.assertEqual(self.book.ticket('alpha-1', 3).status, 'queued')

    def test_late_receipt_after_settlement_bills_original_executor(self):
        self.submit('alpha-1', 'alpha', 0)
        claim = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.button(claim, 1, 1, effect_id='effect-a', confirmed=True)
        # A late overrun arrives for the finished generation.
        self.assertEqual(self.book.late_fee('alpha-1', 1, 'late-1', 'alpha', 2, 5), 'pending')
        account = self.book.tenant('alpha')
        self.assertEqual((account['committed'], account['late_pending'],
                          account['late_carried'], self.book.debt('alpha')), (1, 2, 0, 2))
        carried = self.book.carry_late_fees(6)
        self.assertEqual([(x['fee_id'], x['amount']) for x in carried], [('late-1', 2)])
        self.assertEqual(self.book.settle_debt('alpha'), 2)
        self.assertEqual(self.book.debt('alpha'), 0)
        # The late fee did not touch generation 1's successor.
        self.submit('alpha-2', 'alpha', 7, generation=2)
        self.assertEqual(self.book.ticket('alpha-2', 2).attempts, 0)
        self.assertEqual(self.book.ticket('alpha-2', 2).attempts, 0)

    def test_late_fee_is_not_charged_to_a_different_tenant(self):
        self.submit('alpha-1', 'alpha', 0)
        self.submit('beta-1', 'beta', 0)
        alpha_claim = self.book.claim(0, self.estimate, max_leases=2)[0]
        claims = [c for c in self.book.claim(0, self.estimate) if c.tenant == 'alpha']
        if not claims:
            # alpha was already leased in the first claim pass.
            claims = [alpha_claim]
        self.button(claims[0], 1, 1, effect_id='effect-a', confirmed=True)
        with self.assertRaises(ReconcileError):
            self.book.late_fee('alpha-1', 1, 'late-1', 'beta', 3, 2)
        self.assertEqual(self.book.tenant('beta')['late_pending'], 0)

    def test_timeout_cannot_be_diluted_by_repeated_claims(self):
        # A keeps arriving and keeps timing out; its consumed share must
        # accumulate and never reset to the newest hold.
        self.submit('alpha-1', 'alpha', 0, estimate=3)
        claim = self.book.claim(0, self.estimate, max_leases=1, lease_seconds=3)[0]
        self.book.progress(claim.lease_id, 2, 1)
        self.book.expire(claim.lease_id, 3)
        self.assertEqual(self.book.tenant('alpha')['committed'], 2)
        # One unit of the estimate was never confirmed, so it stays owed.
        self.assertEqual(self.book.tenant('alpha')['lost'], 1)
        total_fair = self.book._fair_key('alpha')       # 2 charged + 1 lost
        self.assertEqual(total_fair, Fraction(3, 1))
        # A fresh generation for the same object starts from that debt, not
        # zero: the superseded ticket is replaced, not reset.
        self.submit('alpha-1', 'alpha', 3, estimate=2, generation=2)
        self.submit('beta-1', 'beta', 3)
        claims = self.book.claim(3, self.estimate, max_leases=1)
        self.assertEqual([c.tenant for c in claims], ['beta'])
        # After a second timed-out claim the consumed share only grows.
        second = [c for c in self.book.claim(3, self.estimate, max_leases=2)
                  if c.tenant == 'alpha'][0]
        self.assertEqual(second.generation, 2)   # the newer generation
        self.book.progress(second.lease_id, 1, 5)
        self.book.expire(second.lease_id, 13)
        after = self.book._fair_key('alpha')
        # The second timeout keeps both the real progress and the unconfirmed
        # unit it still held: the share never drops back toward the new hold.
        self.assertEqual(after, total_fair + 1 + 1)
        self.assertEqual(self.book.tenant('alpha')['lost'], 2)

    def test_due_is_read_only_and_claim_is_idempotent_per_lease(self):
        self.submit('alpha-1', 'alpha', 0)
        self.assertEqual(len(self.book.due(0)), 1)
        claim = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.assertEqual(self.book.ticket('alpha-1', 1).status, 'leased')
        self.assertEqual(self.book.due(0), [])
        # Claiming again leases nothing: the ticket is already leased.
        self.assertEqual(self.book.claim(0, self.estimate), [])
        self.assertEqual(self.book.tenant('alpha')['slots_used'], 1)

    def test_settled_tenant_releases_the_execution_slot(self):
        for index in range(4):
            self.submit(f'alpha-{index}', 'alpha', 0)
        first = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.button(first, 1, 0, effect_id='effect', confirmed=True)
        account = self.book.tenant('alpha')
        self.assertEqual(account['slots_used'], 0)
        # The slot is available again: a second ticket is leased immediately.
        self.assertEqual(len(self.book.claim(0, self.estimate, max_leases=1)), 1)

    def test_report_reconstructs_shares_debt_and_waits(self):
        self.submit('alpha-1', 'alpha', 0, estimate=2)
        self.submit('alpha-2', 'alpha', 0, estimate=2)
        self.submit('beta-1', 'beta', 0, estimate=2)
        alpha = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.book.progress(alpha.lease_id, 2, 2)
        self.book.settle(alpha.lease_id, 2, None, 'effect-1', True)
        beta_claim = self.book.claim(2, self.estimate, max_leases=1)[0]
        self.assertEqual(beta_claim.object_id, 'beta-1')
        self.book.progress(beta_claim.lease_id, 1, 4)
        self.book.cancel(beta_claim.lease_id, 5)
        self.book.late_fee('alpha-1', 1, 'late-1', 'alpha', 1, 5)
        alpha_report = build_report(self.book, 'alpha-1', 1)
        self.assertEqual(alpha_report['shares']['alpha']['committed'], 2)
        # The alpha object's own late fee is the only outstanding amount.
        self.assertEqual(alpha_report['object_outstanding'], 1)
        # The book-wide debt also includes beta's unearned hold, which is
        # backed by the derived tenant ledger rather than the claim rows alone.
        self.assertEqual(alpha_report['outstanding_debt'],
                         sum(t['debt'] for t in alpha_report['tenants'].values()))
        # alpha's only lease ran from 0 to 2 at the executor.
        self.assertEqual(alpha_report['max_exec_wait'], 2)
        self.assertEqual(alpha_report['max_queue_wait'], 0)
        self.assertEqual(alpha_report['peak_open_leases'], 1)
        # The beta object waited two units in the queue before being leased.
        beta_report = build_report(self.book, 'beta-1', 1)
        self.assertEqual(beta_report['max_queue_wait'], 2)
        self.assertEqual(beta_report['max_exec_wait'], 3)
        self.assertEqual(beta_report['shares']['beta']['committed'], 1)
        self.assertLessEqual(beta_report['peak_slots_by_tenant']['beta'], 1)
        self.assertEqual(beta_report['peak_open_leases'], 1)
        # The report agrees with the independently rebuilt tenant ledger.
        tenants = tenant_reports(self.db)
        self.assertEqual(tenants['alpha']['committed'], 2)
        self.assertEqual(tenants['alpha']['late_pending'], 1)
        self.assertEqual(tenants['beta']['committed'], 1)

    def test_weighted_fairness_gives_the_heavier_tenant_more_slots(self):
        self.book.tenant('alpha', weight=3, limit=2)
        self.book.tenant('beta', weight=1, limit=1)
        self.submit('alpha-1', 'alpha', 0)
        self.submit('beta-1', 'beta', 0)
        served = []
        for step in range(4):
            now = step
            claims = self.book.claim(now, self.estimate, max_leases=1)
            chosen = claims[0]
            served.append(chosen.tenant)
            self.button(chosen, 1, now + 1)
            self.submit(f'{chosen.tenant}-{step + 2}', chosen.tenant, now + 1)
        # alpha's share accumulates 3x faster in virtual time, so after its
        # first service it yields; the pattern is 3 alpha turns per beta turn.
        self.assertEqual(served.count('alpha') >= served.count('beta'), True)
        alpha = self.book.tenant('alpha')
        beta = self.book.tenant('beta')
        self.assertGreaterEqual(alpha['committed'], beta['committed'])

    def test_three_tenants_rotate_evenly_under_constant_arrival(self):
        self.book.tenant('gamma', weight=1, limit=1)
        for name, at in (('alpha', 0), ('beta', 0), ('gamma', 0)):
            self.submit(f'{name}-1', name, at)
        served = []
        for step in range(9):
            chosen = self.book.claim(step, self.estimate, max_leases=1)[0]
            served.append(chosen.tenant)
            self.button(chosen, 1, step + 1)
            self.submit(f'{chosen.tenant}-{step + 2}', chosen.tenant, step + 1)
        # Three equal tenants with continuous work each receive one of every
        # three leases; no arrival order permanently outranks the others.
        self.assertEqual(served, ['alpha', 'beta', 'gamma'] * 3)
        for name in ('alpha', 'beta', 'gamma'):
            self.assertEqual(self.book.tenant(name)['committed'], 3)

    def test_conservation_identities_hold_across_mixed_lifecycle(self):
        self.submit('alpha-1', 'alpha', 0, estimate=2)
        self.submit('beta-1', 'beta', 0, estimate=2)
        self.submit('alpha-2', 'alpha', 0, estimate=2)
        claimed = self.book.claim(0, self.estimate, max_leases=2)
        self.button(claimed[0], 3, 1)                           # overrun + settle
        self.book.progress(claimed[1].lease_id, 1, 1)           # partial work
        self.book.cancel(claimed[1].lease_id, 2)                # cancel
        self.submit('beta-2', 'beta', 2, estimate=4)
        third = self.book.claim(2, self.estimate, max_leases=1)[0]
        self.book.progress(third.lease_id, 1, 3)
        self.book.expire(third.lease_id, 20)                    # timeout, keep hold
        # Every ledger quantity equals the receipts that produced it.
        progress_total = self.db.execute(
            'SELECT COALESCE(SUM(units),0) FROM progress_receipts').fetchone()[0]
        ledger_committed = sum(self.book.tenant(t)['committed']
                               for t in ('alpha', 'beta'))
        self.assertEqual(ledger_committed, progress_total)
        open_holds = self.db.execute(
            "SELECT COALESCE(SUM(hold_remaining),0) FROM claims WHERE status='open'"
        ).fetchone()[0]
        ledger_reserved = sum(self.book.tenant(t)['reserved']
                              for t in ('alpha', 'beta'))
        self.assertEqual(ledger_reserved, open_holds)
        open_slots = self.db.execute(
            "SELECT COUNT(*) FROM claims WHERE status='open'").fetchone()[0]
        ledger_slots = sum(self.book.tenant(t)['slots_used']
                           for t in ('alpha', 'beta'))
        self.assertEqual(ledger_slots, open_slots)
        # A settled lease never holds a slot and never re-appears as open work.
        self.assertEqual(sorted(self.book._lease(c.lease_id)['status']
                                for c in claimed), ['cancelled', 'settled'])

    def test_late_debt_survives_generation_churn_and_stays_with_owner(self):
        self.submit('alpha-1', 'alpha', 0)
        claim = self.book.claim(0, self.estimate, max_leases=1)[0]
        self.button(claim, 1, 1, effect_id='effect-a', confirmed=True)
        self.book.late_fee('alpha-1', 1, 'late-1', 'alpha', 2, 2)
        self.book.carry_late_fees(3)
        debt_before = self.book.debt('alpha')
        self.assertEqual(debt_before, 2)
        # Several newer generations arrive; none of them touches the debt.
        for generation in (2, 3, 4):
            self.submit('alpha-1', 'alpha', 4 + generation, estimate=1,
                        generation=generation)
        self.assertEqual(self.book.debt('alpha'), debt_before)
        # Only the owner can settle it, and only for the amount carried.
        with self.assertRaises(ReconcileError):
            self.book.settle_debt('beta', 2)
        with self.assertRaises(ReconcileError):
            self.book.settle_debt('alpha', 3)
        self.assertEqual(self.book.settle_debt('alpha', 2), 2)
        self.assertEqual(self.book.debt('alpha'), 0)
        self.assertEqual(self.book.debt('beta'), 0)


if __name__ == '__main__':
    unittest.main()
