"""终结器清理协议的验收测试。

断言以真实目标状态为准：目标存在性、目标侧删除效果次数、父对象终态，
而不是只比较报告文本。覆盖重点时序——旧 delete 在目标接收后暂停、资源被
合法转交或同名重建、旧 delete 才继续——以及回执丢失、重复推进、部分失败、
进程退出和迟到回执。
"""

import pathlib
import sqlite3
import tempfile
import unittest

from cloudlab.reconcile import (
    CLEANUP_FINALIZER, FinalizerReconciler, ReconcileBook, ReconcileError,
    TargetAdapter, TargetError,
)
from cloudlab.reconcile_report import build_finalizer_report


class FinalizerHarness:
    def __init__(self, folder):
        self.folder = pathlib.Path(folder)
        self.control_path = self.folder / 'control.sqlite'
        self.target_path = self.folder / 'target.sqlite'
        self.book = ReconcileBook(sqlite3.connect(self.control_path))
        self.book.db.row_factory = sqlite3.Row
        self.target = TargetAdapter(self.target_path)
        self.reconciler = FinalizerReconciler(self.book, self.target)

    def fresh_reconciler(self):
        """模拟进程退出后重启：新连接、新协调器，持久化状态原样保留。"""
        book = ReconcileBook(sqlite3.connect(self.control_path))
        book.db.row_factory = sqlite3.Row
        target = TargetAdapter(self.target_path)
        return FinalizerReconciler(book, target), book, target

    def close(self):
        self.book.db.close()
        self.target.close()


class FinalizerCleanupTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.h = FinalizerHarness(self.tmp.name)
        self.r = self.h.reconciler
        self.target = self.h.target

    def tearDown(self):
        self.h.close()
        self.tmp.cleanup()

    def seed_children(self, parent='P', names=('a', 'b'), at=1):
        uids = {}
        for name in names:
            uids[name] = self.target.create('widget', name, parent, at, {'v': 1})
        return uids

    def run_full_cleanup(self, parent='P', start=1):
        """枚举 -> 派发 -> 提交 -> 重算 -> 移除终结器 的完整单步序列。"""
        self.r.enumerate_children(parent, start + 1)
        self.r.dispatch_cleanup(parent, start + 2)
        outcomes = self.r.complete_cleanup(parent, start + 3)
        recalc = self.r.recalc_responsibility(parent, start + 4)
        removed = self.r.try_remove_finalizer(parent, start + 5)
        return outcomes, recalc, removed

    # ---- 基础流程 ---------------------------------------------------------

    def test_finalizer_blocks_completion_until_target_resources_gone(self):
        uids = self.seed_children()
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.assertEqual(self.r.parent('P')['phase'], 'deleting')
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        # 仍有 parked 未裁决请求，终结器不得移除。
        blocked = self.r.try_remove_finalizer('P', 5)
        self.assertFalse(blocked['removed'])
        reasons = {b['reason'] for b in blocked['blocked']}
        self.assertIn('uncommitted-target-requests', reasons)
        self.assertIn('responsibilities-without-terminal-evidence', reasons)
        # 目标资源此刻仍真实存在（parked 不产生删除效果）。
        for uid in uids.values():
            self.assertTrue(self.target.inspect(uid)['alive'])

        outcomes, recalc, removed = self.run_full_cleanup('P', start=5)
        self.assertEqual(sorted(o['result'] for o in outcomes), ['deleted', 'deleted'])
        self.assertEqual(recalc, [])
        self.assertTrue(removed['removed'])
        self.assertEqual(self.r.parent('P')['phase'], 'deleted')
        for uid in uids.values():
            self.assertFalse(self.target.inspect(uid)['alive'])
            self.assertEqual(self.target.tombstone(uid)['delete_id'], 'del-P')
        # 删除效果在目标侧每个 uid 恰好一次。
        effects = self.target.db.execute(
            'SELECT uid, COUNT(*) AS n FROM target_delete_effects GROUP BY uid').fetchall()
        self.assertEqual({(e['uid'], e['n']) for e in effects},
                         {(uids['a'], 1), (uids['b'], 1)})

    def test_request_delete_is_idempotent_and_keeps_single_job(self):
        self.seed_children(names=('a',))
        self.r.register_parent('P', 1)
        first = self.r.request_delete('P', 2)
        second = self.r.request_delete('P', 3)
        self.assertEqual(first['delete_id'], second['delete_id'])
        jobs = self.h.book.db.execute(
            'SELECT COUNT(*) AS n FROM delete_jobs WHERE parent_id=?', ('P',)).fetchone()
        self.assertEqual(jobs['n'], 1)

    # ---- 重点验收时序：暂停 + 转交 + 同名重建 -----------------------------

    def test_paused_old_delete_transfer_and_same_name_rebuild(self):
        u1 = self.target.create('widget', 'x', 'P', 1)
        u2 = self.target.create('widget', 'y', 'P', 1)
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        dispatched = self.r.dispatch_cleanup('P', 4)
        self.assertEqual(len(dispatched), 2)
        # 目标已接收但全部 parked：旧 delete 在此暂停，尚未提交任何删除。
        self.assertEqual(
            {p['state'] for p in self.target.requests_for_job('del-P')}, {'parked'})

        # 暂停期间：u1 被合法转交给 Q；u2 被外部清掉后由 Q 同名重建（新 uid）。
        u1_after = self.target.transfer(u1, 'Q', 5)
        self.assertEqual((u1_after['owner'], u1_after['owner_version']), ('Q', 2))
        self.target.externally_delete(u2, 6)
        u2_rebuilt = self.target.create('widget', 'y', 'Q', 7, {'v': 2})
        self.assertNotEqual(u2, u2_rebuilt)

        # 旧 delete 继续：提交时刻做条件裁决。
        outcomes = self.r.complete_cleanup('P', 8)
        by_uid = {o['uid']: o['result'] for o in outcomes}
        self.assertEqual(by_uid[u1], 'ownership-moved')       # 条件拒绝，u1 未被删
        self.assertEqual(by_uid[u2], 'externally-deleted')
        self.assertTrue(self.target.inspect(u1)['alive'])     # 转交资源完好
        self.assertEqual(self.target.inspect(u1)['owner'], 'Q')

        # 责任重算：u1 责任解除；u2 旧身份有外部墓碑 -> deleted；新 uid 与本次删除无关。
        recalc = self.r.recalc_responsibility('P', 9)
        states = {(x['uid'], x['result']) for x in recalc}
        self.assertIn((u1, 'released'), states)
        self.assertIn((u2, 'deleted'), states)

        # 终扫：Q 的资源（含同名重建）不归 P，父对象可以结束。
        removed = self.r.try_remove_finalizer('P', 10)
        self.assertTrue(removed['removed'])
        self.assertEqual(self.r.parent('P')['phase'], 'deleted')

        # 新拥有者的数据未被旧清理触碰，且仍可合法更新。
        rebuilt = self.target.find_living('widget', 'y')
        self.assertEqual(rebuilt['uid'], u2_rebuilt)
        self.target.update_spec(u2_rebuilt, {'v': 3}, 11)
        self.target.update_spec(u1, {'v': 9}, 11)
        self.assertEqual(self.target.inspect(u1)['spec'], {'v': 9})
        self.assertEqual(self.target.inspect(u2_rebuilt)['spec'], {'v': 3})

        # 目标侧没有任何针对新 uid 的删除请求/效果。
        self.assertIsNone(
            self.target.db.execute(
                'SELECT 1 FROM target_delete_requests WHERE uid=?',
                (u2_rebuilt,)).fetchone())
        # u1 从未产生删除效果；u2 旧 uid 只有外部墓碑、无本作业删除效果。
        self.assertIsNone(
            self.target.db.execute(
                'SELECT 1 FROM target_delete_effects WHERE uid=?', (u1,)).fetchone())
        effects_u2 = self.target.db.execute(
            'SELECT * FROM target_delete_effects WHERE uid=?', (u2,)).fetchall()
        self.assertEqual(len(effects_u2), 0)

    def test_parked_delete_never_blocks_transfer(self):
        uid = self.target.create('widget', 'z', 'P', 1)
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        # 转交在 parked 期间无条件成功，不需要删除方撤销任何声明。
        moved = self.target.transfer(uid, 'Q', 5)
        self.assertEqual(moved['owner_version'], 2)
        verdict = self.r.complete_cleanup('P', 6)
        self.assertEqual(verdict[0]['result'], 'ownership-moved')
        self.r.recalc_responsibility('P', 7)
        self.assertTrue(self.r.try_remove_finalizer('P', 8)['removed'])
        self.assertTrue(self.target.inspect(uid)['alive'])

    def test_transfer_back_to_parent_reopens_new_version_responsibility(self):
        uid = self.target.create('widget', 'w', 'P', 1)
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        self.target.transfer(uid, 'Q', 5)
        self.r.complete_cleanup('P', 6)
        first_recalc = self.r.recalc_responsibility('P', 7)
        self.assertEqual(first_recalc, [{'uid': uid, 'result': 'released',
                                         'observed_version': 1}])
        # Q 又把资源转回 P：版本升到 3，父对象仍在 deleting，必须承担新责任。
        self.target.transfer(uid, 'P', 8)
        again = self.r.recalc_responsibility('P', 9)
        self.assertEqual(again, [{'uid': uid, 'result': 'reopened',
                                  'observed_version': 3}])
        ledger = self.r.responsibilities('del-P')
        versions = sorted(x['observed_version'] for x in ledger if x['uid'] == uid)
        self.assertEqual(versions, [1, 3])
        states = {x['observed_version']: x['state'] for x in ledger if x['uid'] == uid}
        self.assertEqual(states, {1: 'released', 3: 'pending'})
        # 新版本责任未处理前，终结器被阻塞。
        blocked = self.r.try_remove_finalizer('P', 10)
        self.assertFalse(blocked['removed'])
        # 走完新一轮清理后才能结束。
        self.r.dispatch_cleanup('P', 11)
        self.r.complete_cleanup('P', 12)
        self.r.recalc_responsibility('P', 13)
        self.assertTrue(self.r.try_remove_finalizer('P', 14)['removed'])
        self.assertFalse(self.target.inspect(uid)['alive'])

    # ---- 重复推进与回执丢失 ----------------------------------------------

    def test_repeated_steps_apply_delete_effect_once(self):
        uids = self.seed_children(names=('a', 'b'))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        # 每个动作重复调用多次（模拟重复推进/重传）。
        for at in (3, 4):
            self.r.enumerate_children('P', at)
        for at in (5, 6):
            self.r.dispatch_cleanup('P', at)
        for at in (7, 8, 9):
            self.r.complete_cleanup('P', at)
        for at in (10, 11):
            self.r.recalc_responsibility('P', at)
        self.assertTrue(self.r.try_remove_finalizer('P', 12)['removed'])
        for uid in uids.values():
            rows = self.target.db.execute(
                'SELECT COUNT(*) AS n FROM target_delete_effects WHERE uid=?',
                (uid,)).fetchone()
            self.assertEqual(rows['n'], 1)
            reqs = self.target.db.execute(
                'SELECT COUNT(*) AS n FROM target_delete_requests WHERE uid=?',
                (uid,)).fetchone()
            self.assertEqual(reqs['n'], 1)  # 重复派发不产生第二个条件请求

    def test_lost_success_receipt_does_not_block_or_repeat_delete(self):
        uids = self.seed_children(names=('a',))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        # 目标提交成功，但“成功回执暂时丢失”：调用方没拿到结果。
        token = self.target.parked_requests('del-P')[0]['token']
        verdict = self.target.commit_delete(token, 5)
        self.assertEqual(verdict['result'], 'deleted')
        # 重推进时从目标已提交状态恢复，不重复删除，台账照样收敛。
        outcomes = self.r.complete_cleanup('P', 6)
        self.assertEqual(outcomes[0]['result'], 'deleted')
        self.assertTrue(self.r.try_remove_finalizer('P', 7)['removed'])
        self.assertEqual(
            self.target.db.execute(
                'SELECT COUNT(*) AS n FROM target_delete_effects WHERE uid=?',
                (uids['a'],)).fetchone()['n'], 1)

    def test_duplicate_cleanup_receipts_are_archived_not_acted_on(self):
        uids = self.seed_children(names=('a',))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.run_full_cleanup('P')
        self.assertEqual(self.r.parent('P')['phase'], 'deleted')
        first = self.r.receive_cleanup_receipt('P', uids['a'], 1, 'deleted', 20)
        second = self.r.receive_cleanup_receipt('P', uids['a'], 1, 'deleted', 21)
        self.assertTrue(first['accepted'])
        self.assertTrue(second['accepted'])
        # 父对象不被迟到回执复活，目标上也没有新增删除效果。
        self.assertEqual(self.r.parent('P')['phase'], 'deleted')
        self.assertEqual(
            self.target.db.execute(
                'SELECT COUNT(*) AS n FROM target_delete_effects WHERE uid=?',
                (uids['a'],)).fetchone()['n'], 1)

    def test_contradictory_late_receipt_cannot_delete_transferred_resource(self):
        uid = self.target.create('widget', 'k', 'P', 1)
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        self.target.transfer(uid, 'Q', 5)
        self.r.complete_cleanup('P', 6)
        self.r.recalc_responsibility('P', 7)
        self.assertTrue(self.r.try_remove_finalizer('P', 8)['removed'])
        # 迟到回执谎称“已删除”，目标显示资源仍由 Q 存活：拒绝接受，资源不动。
        receipt = self.r.receive_cleanup_receipt('P', uid, 1, 'deleted', 9)
        self.assertFalse(receipt['accepted'])
        self.assertTrue(self.target.inspect(uid)['alive'])
        self.assertEqual(self.target.inspect(uid)['owner'], 'Q')
        self.assertIsNone(
            self.target.db.execute(
                'SELECT 1 FROM target_delete_effects WHERE uid=?', (uid,)).fetchone())
        # 声称“已转交”的回执可被目标所有权读取证实。
        released = self.r.receive_cleanup_receipt('P', uid, 1, 'released', 10)
        self.assertTrue(released['accepted'])

    # ---- 部分失败与进程退出 ----------------------------------------------

    def test_partial_transient_failure_keeps_parent_open(self):
        uids = self.seed_children(names=('a', 'b'))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        token_a = self.target.db.execute(
            "SELECT token FROM target_delete_requests WHERE uid=?",
            (uids['a'],)).fetchone()['token']
        self.target.fail_next_commit(token=token_a)  # 只让 a 的下一次提交失败
        outcomes = self.r.complete_cleanup('P', 5)
        results = {o['uid']: o['result'] for o in outcomes}
        self.assertEqual(results[uids['a']], 'transient')
        self.assertEqual(results[uids['b']], 'deleted')
        blocked = self.r.try_remove_finalizer('P', 6)
        self.assertFalse(blocked['removed'])
        self.assertTrue(self.target.inspect(uids['a'])['alive'])
        # 下一轮单步重试收敛：a 完成删除，b 仅回放原裁决，两个效果都恰好一次。
        again = self.r.complete_cleanup('P', 7)
        self.assertEqual(sorted(o['result'] for o in again), ['deleted', 'deleted'])
        self.assertEqual(sum(1 for o in again if not o.get('replayed', False)), 1)
        self.r.recalc_responsibility('P', 8)
        self.assertTrue(self.r.try_remove_finalizer('P', 9)['removed'])
        for uid in uids.values():
            self.assertEqual(
                self.target.db.execute(
                    'SELECT COUNT(*) AS n FROM target_delete_effects WHERE uid=?',
                    (uid,)).fetchone()['n'], 1)

    def test_process_exit_between_target_commit_and_ledger_update_recovers(self):
        uids = self.seed_children(names=('a', 'b'))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        # 目标侧直接提交 a（模拟协调器在台账落账前退出）。
        token_a = self.target.db.execute(
            "SELECT token FROM target_delete_requests WHERE uid=?",
            (uids['a'],)).fetchone()['token']
        self.target.commit_delete(token_a, 5)
        # 全新进程接管：控制库里 a 仍停在 dispatched。
        restarted, book2, target2 = self.h.fresh_reconciler()
        self.assertEqual(
            book2.db.execute(
                "SELECT state FROM cleanup_responsibilities WHERE uid=?",
                (uids['a'],)).fetchone()['state'], 'dispatched')
        outcomes = restarted.complete_cleanup('P', 6)
        results = {o['uid']: o['result'] for o in outcomes}
        self.assertEqual(results[uids['a']], 'deleted')   # 回放目标裁决，无重复删除
        self.assertEqual(results[uids['b']], 'deleted')
        restarted.recalc_responsibility('P', 7)
        self.assertTrue(restarted.try_remove_finalizer('P', 8)['removed'])
        for uid in uids.values():
            self.assertEqual(
                target2.db.execute(
                    'SELECT COUNT(*) AS n FROM target_delete_effects WHERE uid=?',
                    (uid,)).fetchone()['n'], 1)
        book2.db.close()
        target2.close()

    def test_process_exit_while_parked_resumes_without_losing_resources(self):
        uids = self.seed_children(names=('a',))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        restarted, book2, target2 = self.h.fresh_reconciler()
        # 重启后重新派发：已 parked 的请求被补登记而非重复创建。
        restarted.dispatch_cleanup('P', 5)
        self.assertEqual(
            target2.db.execute(
                'SELECT COUNT(*) AS n FROM target_delete_requests WHERE uid=?',
                (uids['a'],)).fetchone()['n'], 1)
        restarted.complete_cleanup('P', 6)
        restarted.recalc_responsibility('P', 7)
        self.assertTrue(restarted.try_remove_finalizer('P', 8)['removed'])
        book2.db.close()
        target2.close()

    # ---- 终态后迟到回执与新拥有者更新 ------------------------------------

    def test_history_holds_after_completion_despite_late_receipt_and_new_owner_update(self):
        uid = self.target.create('widget', 'h', 'P', 1)
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        self.r.dispatch_cleanup('P', 4)
        self.target.transfer(uid, 'Q', 5)
        self.r.complete_cleanup('P', 6)
        self.r.recalc_responsibility('P', 7)
        self.assertTrue(self.r.try_remove_finalizer('P', 8)['removed'])
        # 父对象已删除后：旧清理回执到达 + 新拥有者对转交资源做合法更新。
        receipt = self.r.receive_cleanup_receipt('P', uid, 1, 'released', 9)
        self.assertTrue(receipt['accepted'])
        self.assertEqual(receipt['parent_phase'], 'deleted')
        self.target.update_spec(uid, {'owner': 'Q', 'phase': 2}, 10)
        # 历史删除结论保持，新拥有者数据完好，父对象未复活。
        self.assertEqual(self.r.parent('P')['phase'], 'deleted')
        self.assertEqual(self.target.inspect(uid)['owner'], 'Q')
        self.assertEqual(self.target.inspect(uid)['spec'], {'owner': 'Q', 'phase': 2})
        # 再次尝试删除请求也不能复活作业。
        again = self.r.request_delete('P', 11)
        self.assertEqual(again['phase'], 'deleted')
        self.assertTrue(self.target.inspect(uid)['alive'])

    # ---- 控制库与目标的隔离 ----------------------------------------------

    def test_control_and_target_are_separate_persistent_adapters(self):
        self.assertNotEqual(self.h.control_path, self.h.target_path)
        self.assertIsNot(self.h.book.db, self.target.db)
        self.seed_children(names=('a',))
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        # 控制库中绝无目标表，目标库中绝无控制台账表。
        control_tables = {r[0] for r in self.h.book.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        target_tables = {r[0] for r in self.target.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn('cleanup_responsibilities', control_tables)
        self.assertNotIn('target_resources', control_tables)
        self.assertIn('target_resources', target_tables)
        self.assertNotIn('cleanup_responsibilities', target_tables)

    # ---- 报告基于真实清理证据 --------------------------------------------

    def test_report_lists_outstanding_and_resolved_from_evidence(self):
        u1 = self.target.create('widget', 'm', 'P', 1)
        u2 = self.target.create('widget', 'n', 'P', 1)
        self.r.register_parent('P', 1)
        self.r.request_delete('P', 2)
        self.r.enumerate_children('P', 3)
        mid = build_finalizer_report(self.r, 'P')
        self.assertEqual(mid['outstanding_count'], 2)
        self.assertEqual(mid['resolved_count'], 0)
        self.assertEqual(mid['parent_phase'], 'deleting')

        self.r.dispatch_cleanup('P', 4)
        self.target.transfer(u1, 'Q', 5)
        self.r.complete_cleanup('P', 6)
        self.r.recalc_responsibility('P', 7)
        report = build_finalizer_report(self.r, 'P')
        resolved_uids = {x['uid'] for x in report['resolved']}
        self.assertEqual(resolved_uids, {u1, u2})
        bases = {x['uid']: x['evidence_basis'] for x in report['resolved']}
        self.assertEqual(bases[u1], 'target-read')
        self.assertEqual(bases[u2], 'target-tombstone')
        self.assertEqual(report['outstanding_count'], 0)
        # 终扫仍列出 Q 名下的存活资源，证明它不在父对象责任内但真实存在。
        self.assertEqual([x['uid'] for x in report['target_living_owned']], [])
        self.assertTrue(self.r.try_remove_finalizer('P', 8)['removed'])
        done = build_finalizer_report(self.r, 'P')
        self.assertIsNotNone(done['completion_basis'])
        # 报告摘要里的资源身份与目标实际存在性一致，而不是自说自话。
        self.assertTrue(self.target.inspect(u1)['alive'])
        self.assertFalse(self.target.inspect(u2)['alive'])

    def test_finalizer_constant_and_parent_columns(self):
        self.r.register_parent('P', 1)
        parent = self.r.parent('P')
        self.assertEqual(parent['finalizer'], CLEANUP_FINALIZER)
        self.assertEqual(parent['phase'], 'alive')
        with self.assertRaises(ReconcileError):
            self.r.parent('never-registered')

    def test_target_rejects_unknown_uid_and_living_name_conflict(self):
        with self.assertRaises(TargetError):
            self.target.request_delete('nope', 'del-P', 'P', 1, 1)
        uid = self.target.create('widget', 'dup', 'P', 1)
        with self.assertRaises(TargetError):
            self.target.create('widget', 'dup', 'Q', 2)
        self.target.externally_delete(uid, 3)
        # 墓碑之后同名重建合法，且得到不同 uid。
        rebuilt = self.target.create('widget', 'dup', 'Q', 4)
        self.assertNotEqual(uid, rebuilt)


if __name__ == '__main__':
    unittest.main()
