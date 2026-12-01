"""Generation-aware reconciliation queue with retry and terminal accounting.

终结器删除协议（条件所有权裁决方案，conditional ownership-version adjudication）
================================================================================

背景：删除是否结束只能由“资源在真实目标上是否真的清掉”来证明，票据/回执过期或
丢失都不能作为完成依据。控制库（本文件的 ReconcileBook）与真实目标
（TargetAdapter）是两个独立的本地持久适配器，各自拥有连接与事务，**永远不合成
一次事务**：控制库先登记意图，目标自行条件提交，控制库再依据目标的已提交证据
落账。任一步之间进程退出，重启后重读目标状态即可恢复，不会重复产生删除效果。

核心身份
--------
* 父对象 parent：带终结器 ``cloudlab.cleanup/children``，状态
  ``alive -> deleting -> deleted``。
* 子资源 child：目标内身份是永不复用的 ``uid``（同名重建得到新 uid），外加
  ``owner`` 与单调递增的 ``owner_version``。转交只改 owner 并抬高 owner_version，
  删除过程中始终允许转交（禁止转交不是解决方案）。
* 责任行 responsibility：固定在 ``(delete_id, uid, observed_version)`` 三元组上，
  即本次删除只对“某个所有权版本下的那个资源”负责。

可单步调用的真实动作（FinalizerReconciler）
-------------------------------------------
1. ``request_delete``      建立删除作业并确保终结器存在（幂等）。
2. ``enumerate_children``  从目标拉取当前仍归父对象所有的活资源，生成 pending 责任。
3. ``dispatch_cleanup``    向目标投递“条件删除请求”，目标接收后可暂停（parked），
                           不持有任何锁，转交仍可继续。
4. ``complete_cleanup``    在目标提交处做条件裁决：
                             * owner/version 仍匹配 -> 落墓碑，删除效果恰好一次；
                             * 不匹配 -> ownership-moved，触发责任重算，绝不误删；
                             * 已有本作业墓碑 -> already-deleted，不再产生删除效果；
                             * 同名新资源是新 uid，旧 uid 的请求永远碰不到它。
5. ``recalc_responsibility`` 条件拒绝后重读目标：资源已属新主人则解除责任；
                           若被转交回父对象（更高版本）则按新版本另立一行新责任。
6. ``try_remove_finalizer`` 终扫目标 + 逐条核验证据，全部责任有目标侧已提交证据
                           （deleted 或 released）后才移除终结器，否则阻塞并列出未决。

重点时序中父对象何时可以结束
----------------------------
旧 delete 在目标接收后暂停，期间 u1 被转交（P@v1 -> Q@v2）、u2 被同名重建：
暂停期间没有任何目标提交，所以转交无条件成功。旧 delete 继续时在**提交那一刻**
读取 owner_version：u1 版本已变 -> 条件拒绝 -> 重算确认 Q@v2，责任解除且 u1 不被
删除；u2 旧 uid 命中墓碑（同名新资源 uid 不同，不受影响）。终结器只能在终扫发现
“没有任何活资源仍归 P、且每个责任行都有目标侧墓碑或转交证据、且无未决请求”时
移除。迟到回执只登记不改终态：父对象删除结论不可被复活，新主人的数据不可被抹掉。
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
        -- 终结器协议：父对象、删除作业、责任台账、已派发请求与迟到回执。
        CREATE TABLE IF NOT EXISTS finalizer_parents (
          parent_id TEXT PRIMARY KEY, phase TEXT NOT NULL,
          finalizer TEXT NOT NULL, delete_id TEXT, updated_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS delete_jobs (
          delete_id TEXT PRIMARY KEY, parent_id TEXT NOT NULL,
          status TEXT NOT NULL, created_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS cleanup_responsibilities (
          delete_id TEXT NOT NULL, uid TEXT NOT NULL, observed_version INTEGER NOT NULL,
          state TEXT NOT NULL, evidence TEXT, updated_at INTEGER NOT NULL,
          PRIMARY KEY(delete_id,uid,observed_version));
        CREATE TABLE IF NOT EXISTS cleanup_dispatches (
          delete_id TEXT NOT NULL, uid TEXT NOT NULL, observed_version INTEGER NOT NULL,
          request_token TEXT NOT NULL, dispatched_at INTEGER NOT NULL,
          PRIMARY KEY(delete_id,uid,observed_version));
        CREATE TABLE IF NOT EXISTS cleanup_receipts (
          delete_id TEXT NOT NULL, uid TEXT NOT NULL, observed_version INTEGER NOT NULL,
          receipt_no INTEGER NOT NULL, at_time INTEGER NOT NULL,
          claimed_result TEXT NOT NULL, accepted INTEGER NOT NULL, note TEXT NOT NULL,
          PRIMARY KEY(delete_id,uid,observed_version,receipt_no));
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


CLEANUP_FINALIZER = 'cloudlab.cleanup/children'


class TargetError(ValueError):
    """真实目标适配器返回的协议级错误。"""


class TargetAdapter:
    """真实目标：独立的本地持久适配器（独立 sqlite 文件/连接/事务）。

    与控制库之间没有共享事务。删除在此处是“接收(park) -> 提交(commit)”两段式
    条件请求，用来精确复现“目标接收后暂停、期间发生转交或同名重建、之后才继续”
    的时序。条件裁决只在 commit 的目标事务内发生，因此 parked 请求不阻塞任何
    转交；转交后再 commit 必然得到 ownership-moved。
    """

    def __init__(self, path):
        self.path = str(path)
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA foreign_keys=ON')
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS target_resources (
          uid TEXT PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL,
          owner TEXT NOT NULL, owner_version INTEGER NOT NULL,
          alive INTEGER NOT NULL, spec TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS target_tombstones (
          uid TEXT PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL,
          owner TEXT NOT NULL, owner_version INTEGER NOT NULL,
          delete_id TEXT NOT NULL, at_time INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS target_delete_requests (
          token TEXT PRIMARY KEY, uid TEXT NOT NULL, delete_id TEXT NOT NULL,
          expected_owner TEXT NOT NULL, expected_version INTEGER NOT NULL,
          state TEXT NOT NULL, at_time INTEGER NOT NULL,
          result TEXT);
        CREATE TABLE IF NOT EXISTS target_delete_effects (
          uid TEXT NOT NULL, delete_id TEXT NOT NULL, at_time INTEGER NOT NULL,
          owner_version INTEGER NOT NULL, PRIMARY KEY(uid,delete_id));
        """)
        # 测试注入：下一次（或指定 token 的）commit 以 transient 失败，目标状态不变。
        self._pending_failure = None
        self._fault_token = None

    def close(self):
        self.db.close()

    def _fault(self, token: str | None):
        """目标侧故障注入：提交在进入事务前失败，任何目标状态都不改变。"""
        if self._pending_failure is None:
            return
        if self._fault_token is not None and self._fault_token != token:
            return
        fault = self._pending_failure
        self._pending_failure = None
        self._fault_token = None
        raise TargetError(fault)

    def fail_next_commit(self, reason: str = 'transient target outage', token: str | None = None):
        self._pending_failure = reason
        self._fault_token = token

    # ---- 资源生命周期 -----------------------------------------------------

    def create(self, kind: str, name: str, owner: str, at_time: int,
               spec: dict | None = None) -> str:
        conflict = self.db.execute(
            'SELECT uid FROM target_resources WHERE kind=? AND name=? AND alive=1',
            (kind, name)).fetchone()
        if conflict:
            raise TargetError(f'living resource {kind}/{name} already exists as {conflict["uid"]}')
        row = self.db.execute('SELECT COUNT(*) AS n FROM target_resources').fetchone()
        uid = f'{kind}-{name}-u{row["n"] + 1}'
        with self.db:
            self.db.execute('INSERT INTO target_resources VALUES (?,?,?,?,?,1,?)',
                            (uid, kind, name, owner, 1, json.dumps(spec or {}, sort_keys=True)))
        return uid

    def inspect(self, uid: str) -> dict | None:
        row = self.db.execute('SELECT * FROM target_resources WHERE uid=?', (uid,)).fetchone()
        if not row:
            return None
        result = dict(row)
        result['alive'] = bool(result['alive'])
        result['spec'] = json.loads(result['spec'])
        return result

    def find_living(self, kind: str, name: str) -> dict | None:
        row = self.db.execute(
            'SELECT * FROM target_resources WHERE kind=? AND name=? AND alive=1',
            (kind, name)).fetchone()
        if not row:
            return None
        result = dict(row)
        result['spec'] = json.loads(result['spec'])
        return result

    def list_owned(self, owner: str) -> list[dict]:
        rows = self.db.execute(
            'SELECT * FROM target_resources WHERE owner=? AND alive=1 ORDER BY uid',
            (owner,)).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item['spec'] = json.loads(item['spec'])
            result.append(item)
        return result

    def transfer(self, uid: str, new_owner: str, at_time: int) -> dict:
        """合法转交：删除进行中也允许，owner_version 单调 +1，资源身份(uid)不变。"""
        row = self.db.execute('SELECT * FROM target_resources WHERE uid=?', (uid,)).fetchone()
        if not row:
            raise TargetError(f'uid unknown: {uid}')
        if not row['alive']:
            raise TargetError(f'cannot transfer tombstoned resource: {uid}')
        with self.db:
            self.db.execute('UPDATE target_resources SET owner=?, owner_version=? WHERE uid=?',
                            (new_owner, row['owner_version'] + 1, uid))
        return self.inspect(uid)

    def update_spec(self, uid: str, spec: dict, at_time: int) -> dict:
        """拥有者对存活资源的合法更新；已删除资源不可更新（同名重建是另一个 uid）。"""
        row = self.db.execute('SELECT * FROM target_resources WHERE uid=?', (uid,)).fetchone()
        if not row or not row['alive']:
            raise TargetError(f'no living resource for update: {uid}')
        with self.db:
            self.db.execute('UPDATE target_resources SET spec=? WHERE uid=?',
                            (json.dumps(spec, sort_keys=True), uid))
        return self.inspect(uid)

    # ---- 两段式条件删除 ---------------------------------------------------

    def request_delete(self, uid: str, delete_id: str, expected_owner: str,
                       expected_version: int, at_time: int) -> str:
        """接收条件删除请求并 parked：只登记意图，不检查、不加锁、不删任何东西。"""
        if not self.db.execute('SELECT 1 FROM target_resources WHERE uid=?',
                               (uid,)).fetchone():
            raise TargetError(f'uid unknown: {uid}')
        existing = self.db.execute(
            '''SELECT * FROM target_delete_requests
               WHERE uid=? AND delete_id=? ORDER BY rowid DESC LIMIT 1''',
            (uid, delete_id)).fetchone()
        if existing and existing['expected_version'] == expected_version:
            # 同一身份与所有权版本的请求幂等复用；新版本（转交后转回）另立请求。
            return existing['token']
        count = self.db.execute('SELECT COUNT(*) AS n FROM target_delete_requests').fetchone()['n']
        token = f'req-{delete_id}-{uid}-{count + 1}'
        with self.db:
            self.db.execute('INSERT INTO target_delete_requests VALUES (?,?,?,?,?,? ,?,?)',
                            (token, uid, delete_id, expected_owner, expected_version,
                             'parked', at_time, None))
        return token

    def commit_delete(self, token: str, at_time: int) -> dict:
        """在目标自身事务内做条件裁决——所有权版本的真相以此处为准。"""
        self._fault(token)
        row = self.db.execute('SELECT * FROM target_delete_requests WHERE token=?',
                              (token,)).fetchone()
        if not row:
            raise TargetError(f'request token unknown: {token}')
        if row['state'] == 'committed':
            return {'token': token, 'uid': row['uid'], 'result': row['result'],
                    'replayed': True}
        uid, delete_id = row['uid'], row['delete_id']
        resource = self.db.execute('SELECT * FROM target_resources WHERE uid=?',
                                   (uid,)).fetchone()
        if resource is None:
            result = 'uid-unknown'
        elif not resource['alive']:
            prior = self.db.execute(
                'SELECT 1 FROM target_delete_effects WHERE uid=? AND delete_id=?',
                (uid, delete_id)).fetchone()
            result = 'already-deleted' if prior else 'externally-deleted'
        elif (resource['owner'], resource['owner_version']) != (
                row['expected_owner'], row['expected_version']):
            # 暂停期间资源被合法转交：条件拒绝，绝不误删。
            result = 'ownership-moved'
        else:
            with self.db:
                self.db.execute('UPDATE target_resources SET alive=0 WHERE uid=?', (uid,))
                self.db.execute('INSERT INTO target_tombstones VALUES (?,?,?,?,?,?,?)',
                                (uid, resource['kind'], resource['name'], resource['owner'],
                                 resource['owner_version'], delete_id, at_time))
                self.db.execute('INSERT INTO target_delete_effects VALUES (?,?,?,?)',
                                (uid, delete_id, at_time, resource['owner_version']))
                self.db.execute(
                    'UPDATE target_delete_requests SET state=?,result=?,at_time=? WHERE token=?',
                    ('committed', 'deleted', at_time, token))
            return {'token': token, 'uid': uid, 'result': 'deleted', 'replayed': False,
                    'owner_version': resource['owner_version']}
        with self.db:
            self.db.execute(
                'UPDATE target_delete_requests SET state=?,result=?,at_time=? WHERE token=?',
                ('committed', result, at_time, token))
        return {'token': token, 'uid': uid, 'result': result, 'replayed': False,
                'current': dict(resource) if resource is not None else None}

    def parked_requests(self, delete_id: str) -> list[dict]:
        rows = self.db.execute(
            'SELECT * FROM target_delete_requests WHERE delete_id=? AND state=? ORDER BY uid',
            (delete_id, 'parked')).fetchall()
        return [dict(r) for r in rows]

    def requests_for_job(self, delete_id: str) -> list[dict]:
        rows = self.db.execute(
            'SELECT * FROM target_delete_requests WHERE delete_id=? ORDER BY uid',
            (delete_id,)).fetchall()
        return [dict(r) for r in rows]

    def get_request(self, token: str) -> dict:
        row = self.db.execute('SELECT * FROM target_delete_requests WHERE token=?',
                              (token,)).fetchone()
        if not row:
            raise TargetError(f'request token unknown: {token}')
        return dict(row)

    def externally_delete(self, uid: str, at_time: int) -> dict:
        """外部主体（非本次删除）清掉资源：留下可区分的外部墓碑。"""
        resource = self.db.execute('SELECT * FROM target_resources WHERE uid=?',
                                   (uid,)).fetchone()
        if not resource or not resource['alive']:
            raise TargetError(f'no living resource: {uid}')
        with self.db:
            self.db.execute('UPDATE target_resources SET alive=0 WHERE uid=?', (uid,))
            self.db.execute('INSERT INTO target_tombstones VALUES (?,?,?,?,?,?,?)',
                            (uid, resource['kind'], resource['name'], resource['owner'],
                             resource['owner_version'], 'external', at_time))
        return self.tombstone(uid)

    def tombstone(self, uid: str) -> dict | None:
        row = self.db.execute('SELECT * FROM target_tombstones WHERE uid=?',
                              (uid,)).fetchone()
        return dict(row) if row else None


class FinalizerReconciler:
    """终结器清理协调器：每个公开方法都是可单步调用、可重入的真实动作。

    控制库（book.db）与真实目标（target）分别提交，跨两者不存在原子事务；
    所有状态推进都以目标已提交的证据为准，进程退出后可凭目标状态无损恢复。
    """

    def __init__(self, book: ReconcileBook, target: TargetAdapter,
                 now: callable = None):
        self.book = book
        self.db = book.db
        self.target = target
        self._clock = now

    def _now(self, at_time: int | None) -> int:
        if at_time is not None:
            return at_time
        if self._clock is not None:
            return int(self._clock())
        raise ReconcileError('explicit at_time required (no clock configured)')

    def register_parent(self, parent_id: str, at_time: int) -> dict:
        with self.db:
            self.db.execute(
                'INSERT OR IGNORE INTO finalizer_parents VALUES (?,?,?,?,?)',
                (parent_id, 'alive', CLEANUP_FINALIZER, None, at_time))
        return self.parent(parent_id)

    def parent(self, parent_id: str) -> dict:
        row = self.db.execute('SELECT * FROM finalizer_parents WHERE parent_id=?',
                              (parent_id,)).fetchone()
        if not row:
            raise ReconcileError(f'parent not registered: {parent_id}')
        return dict(row)

    def request_delete(self, parent_id: str, at_time: int) -> dict:
        """动作 1：登记删除作业并确保终结器存在；重复请求合并，不复活已完成作业。"""
        at_time = self._now(at_time)
        self.register_parent(parent_id, at_time)
        parent = self.parent(parent_id)
        if parent['phase'] == 'deleted':
            return parent
        with self.db:
            if parent['delete_id'] is None:
                delete_id = f'del-{parent_id}'
                self.db.execute('INSERT INTO delete_jobs VALUES (?,?,?,?)',
                                (delete_id, parent_id, 'active', at_time))
                self.db.execute(
                    'UPDATE finalizer_parents SET phase=?,delete_id=?,updated_at=? WHERE parent_id=?',
                    ('deleting', delete_id, at_time, parent_id))
        return self.parent(parent_id)

    def _job(self, delete_id: str) -> dict:
        row = self.db.execute('SELECT * FROM delete_jobs WHERE delete_id=?',
                              (delete_id,)).fetchone()
        if not row:
            raise ReconcileError(f'delete job not found: {delete_id}')
        return dict(row)

    def enumerate_children(self, parent_id: str, at_time: int) -> list[dict]:
        """动作 2：从真实目标枚举仍归父对象所有的活资源，建立 pending 责任。

        同名重建的资源 uid 不同，会作为独立资源出现；已转交资源 owner 已变，
        不属于本次枚举，自然不在本次删除责任内。
        """
        at_time = self._now(at_time)
        parent = self.parent(parent_id)
        if parent['phase'] == 'deleted':
            return []
        delete_id = parent['delete_id']
        self._job(delete_id)
        rows = self.target.list_owned(parent_id)
        made = []
        with self.db:
            for resource in rows:
                existing = self.db.execute(
                    '''SELECT state FROM cleanup_responsibilities
                       WHERE delete_id=? AND uid=?''',
                    (delete_id, resource['uid'])).fetchone()
                if existing:
                    continue
                self.db.execute('INSERT INTO cleanup_responsibilities VALUES (?,?,?,?,?,?)',
                                (delete_id, resource['uid'], resource['owner_version'],
                                 'pending', None, at_time))
                made.append({'uid': resource['uid'], 'kind': resource['kind'],
                             'name': resource['name'],
                             'owner_version': resource['owner_version']})
        return made

    def dispatch_cleanup(self, parent_id: str, at_time: int) -> list[dict]:
        """动作 3：为每个 pending 责任向目标投递条件删除请求（目标接收即 parked）。

        先重放目标上已 parked 的本作业请求（崩溃恢复），再投递新责任。派发是
        纯意图登记，目标不持有锁，因此资源转交在此期间完全合法。
        """
        at_time = self._now(at_time)
        parent = self.parent(parent_id)
        if parent['phase'] == 'deleted':
            return []
        delete_id = parent['delete_id']
        results = []
        # 先裁决所有遗留 parked 请求（可能属于已被新版本取代的旧责任行），
        # 避免旧版本请求长期悬挂、阻塞终结器移除。
        for parked in self.target.parked_requests(delete_id):
            try:
                self.target.commit_delete(parked['token'], at_time)
            except TargetError:
                continue  # 目标故障：保持 parked，后续 complete_cleanup 会重试。
        # 恢复：目标里已 parked 但控制库无派发记录的请求先补登记。
        for parked in self.target.parked_requests(delete_id):
            with self.db:
                self.db.execute('INSERT OR IGNORE INTO cleanup_dispatches VALUES (?,?,?,?,?)',
                                (delete_id, parked['uid'], parked['expected_version'],
                                 parked['token'], at_time))
        rows = self.db.execute(
            '''SELECT r.* FROM cleanup_responsibilities r
               WHERE r.delete_id=? AND r.state='pending'
               AND NOT EXISTS (
                 SELECT 1 FROM cleanup_dispatches d
                 WHERE d.delete_id=r.delete_id AND d.uid=r.uid
                   AND d.observed_version=r.observed_version)
               ORDER BY r.uid''', (delete_id,)).fetchall()
        for row in rows:
            resource = self.target.inspect(row['uid'])
            token = self.target.request_delete(
                row['uid'], delete_id, parent_id, row['observed_version'], at_time)
            with self.db:
                self.db.execute('INSERT OR IGNORE INTO cleanup_dispatches VALUES (?,?,?,?,?)',
                                (delete_id, row['uid'], row['observed_version'], token, at_time))
                self.db.execute(
                    'UPDATE cleanup_responsibilities SET state=?,updated_at=? '
                    "WHERE delete_id=? AND uid=? AND observed_version=? AND state='pending'",
                    ('dispatched', at_time, delete_id, row['uid'], row['observed_version']))
            results.append({'uid': row['uid'], 'token': token,
                            'observed_version': row['observed_version'],
                            'resource_alive_at_dispatch': resource is not None and resource['alive']})
        return results

    def complete_cleanup(self, parent_id: str, at_time: int) -> list[dict]:
        """动作 4：提交本作业全部请求，按目标条件裁决结果更新责任台账。

        遍历目标持久化的**全部**请求（含已 committed），因此覆盖“目标已提交、
        控制台账尚未落账进程就退出”的崩溃窗口：重启后 committed 请求被重放读取，
        只回放原结果，删除效果绝不重复。parked 请求当场提交；transient 故障使
        责任保持未决，禁止跳过。
        """
        at_time = self._now(at_time)
        parent = self.parent(parent_id)
        if parent['phase'] == 'deleted':
            return []
        delete_id = parent['delete_id']
        outcomes = []
        requests = self.target.requests_for_job(delete_id)
        for request in requests:
            if request['state'] == 'parked':
                try:
                    verdict = self.target.commit_delete(request['token'], at_time)
                except TargetError as exc:
                    # 目标未提交：证据缺失，责任保持未决，禁止跳过。
                    outcomes.append({'uid': request['uid'], 'result': 'transient',
                                     'error': str(exc)})
                    continue
                request = self.target.get_request(request['token'])
            else:
                # 已 committed（可能由上一轮在崩溃前提交）：只回放存储的裁决。
                verdict = {'result': request['result'], 'replayed': True}
            result = request['result']
            if result == 'ownership-moved' or result in ('externally-deleted',
                                                          'uid-unknown'):
                new_state = 'needs-recalc'
                evidence = json.dumps(
                    {'basis': 'target-verdict', 'result': result, 'verdict': verdict},
                    sort_keys=True)
            else:  # deleted / already-deleted：以目标墓碑/删除效果为证。
                new_state = 'deleted'
                evidence = json.dumps(
                    {'basis': 'target-tombstone', 'result': result, 'verdict': verdict},
                    sort_keys=True)
            with self.db:
                # 已终态（deleted/released）的旧版本责任行不得被旧请求回放改写。
                self.db.execute(
                    'UPDATE cleanup_responsibilities SET state=?,evidence=?,updated_at=? '
                    "WHERE delete_id=? AND uid=? AND observed_version=? "
                    "AND state NOT IN ('deleted','released')",
                    (new_state, evidence, at_time, delete_id, request['uid'],
                     request['expected_version']))
            outcomes.append({'uid': request['uid'], 'result': result,
                             'observed_version': request['expected_version'],
                             'replayed': bool(verdict.get('replayed'))})
        return outcomes

    def recalc_responsibility(self, parent_id: str, at_time: int) -> list[dict]:
        """动作 5：条件拒绝后的责任重算——真相只从目标当前状态读取。

        * 资源属于新主人（任何更高版本）：本次删除责任解除(released)，资源保留；
        * 资源又被转交回父对象（新版本）：旧责任 released，并按新版本另立 pending；
        * 资源在目标已不存在且有本作业墓碑：deleted；
        * uid 无墓碑地消失：保持 needs-recalc（不能凭空宣布完成）。
        """
        at_time = self._now(at_time)
        parent = self.parent(parent_id)
        if parent['phase'] == 'deleted':
            return []
        delete_id = parent['delete_id']
        results = []
        rows = self.db.execute(
            'SELECT * FROM cleanup_responsibilities WHERE delete_id=? AND state=? ORDER BY uid',
            (delete_id, 'needs-recalc')).fetchall()
        for row in rows:
            resource = self.target.inspect(row['uid'])
            tombstone = self.target.tombstone(row['uid'])
            if resource is not None and resource['alive']:
                if resource['owner'] != parent_id:
                    new_state = 'released'
                    note = ('ownership now held by %s@v%d; outside this deletion'
                            % (resource['owner'], resource['owner_version']))
                elif resource['owner_version'] > row['observed_version']:
                    # 转交后又回到父对象：旧版本责任解除，新版本是新责任。
                    new_state = 'released'
                    note = ('ownership returned to parent at v%d; new responsibility opened'
                            % resource['owner_version'])
                    with self.db:
                        self.db.execute(
                            'INSERT OR IGNORE INTO cleanup_responsibilities VALUES (?,?,?,?,?,?)',
                            (delete_id, row['uid'], resource['owner_version'],
                             'pending', None, at_time))
                else:
                    raise ReconcileError(
                        f'recalc contradiction for {row["uid"]}: target still owned at same version')
                evidence = json.dumps(
                    {'basis': 'target-read', 'resource': {k: resource[k] for k in
                     ('uid', 'owner', 'owner_version', 'alive')}, 'note': note},
                    sort_keys=True, ensure_ascii=False)
            elif tombstone is not None:
                new_state = 'deleted'
                evidence = json.dumps({'basis': 'target-tombstone', 'tombstone': tombstone},
                                      sort_keys=True, ensure_ascii=False)
                note = 'target tombstone present'
            else:
                # 无证据：保持 needs-recalc，等目标给出可核验状态。
                results.append({'uid': row['uid'], 'result': 'still-unresolved'})
                continue
            with self.db:
                self.db.execute(
                    'UPDATE cleanup_responsibilities SET state=?,evidence=?,updated_at=? '
                    'WHERE delete_id=? AND uid=? AND observed_version=?',
                    (new_state, evidence, at_time, delete_id, row['uid'],
                     row['observed_version']))
            results.append({'uid': row['uid'], 'result': new_state,
                            'observed_version': row['observed_version']})
        # 终扫式补责：任何仍归父对象所有、且没有未终态责任覆盖的活资源，
        # 按其当前所有权版本另立 pending（覆盖“转交后又转回父对象”与枚举缺口）。
        open_versions = {
            (r['uid'], r['observed_version']) for r in self.db.execute(
                'SELECT uid,observed_version FROM cleanup_responsibilities '
                "WHERE delete_id=? AND state IN ('pending','dispatched','needs-recalc')",
                (delete_id,)).fetchall()}
        with self.db:
            for resource in self.target.list_owned(parent_id):
                if (resource['uid'], resource['owner_version']) in open_versions:
                    continue
                self.db.execute(
                    'INSERT OR IGNORE INTO cleanup_responsibilities VALUES (?,?,?,?,?,?)',
                    (delete_id, resource['uid'], resource['owner_version'],
                     'pending', None, at_time))
                results.append({'uid': resource['uid'], 'result': 'reopened',
                                'observed_version': resource['owner_version']})
        return results

    def try_remove_finalizer(self, parent_id: str, at_time: int) -> dict:
        """动作 6：仅在证据完备时移除终结器；否则阻塞并返回未决责任。

        三个条件全部满足才允许父对象结束：
        1. 目标上没有本作业的 parked（未裁决）请求；
        2. 每条责任都处于终态 deleted/released，且证据来自目标已提交状态；
        3. 终扫目标：当前没有任何活资源仍归父对象所有（防同名重建/漏枚举）。
        """
        at_time = self._now(at_time)
        parent = self.parent(parent_id)
        if parent['phase'] == 'deleted':
            return {'removed': True, 'parent': parent, 'blocked': []}
        delete_id = parent['delete_id']
        blocked = []
        parked = self.target.parked_requests(delete_id)
        if parked:
            blocked.append({'reason': 'uncommitted-target-requests',
                            'tokens': [p['token'] for p in parked]})
        rows = self.db.execute(
            'SELECT * FROM cleanup_responsibilities WHERE delete_id=? ORDER BY uid,observed_version',
            (delete_id,)).fetchall()
        non_terminal = [dict(r) for r in rows if r['state'] not in ('deleted', 'released')]
        if non_terminal:
            blocked.append({'reason': 'responsibilities-without-terminal-evidence',
                            'items': [{'uid': r['uid'], 'state': r['state'],
                                       'observed_version': r['observed_version']}
                                      for r in non_terminal]})
        # 逐条对目标再核验，防止控制库台账与真实目标漂移。
        for row in rows:
            if row['state'] != 'deleted':
                continue
            resource = self.target.inspect(row['uid'])
            if resource is not None and resource['alive'] and \
                    resource['owner_version'] == row['observed_version']:
                blocked.append({'reason': 'evidence-contradicted-by-target',
                                'uid': row['uid']})
        # 终扫：任何仍归父对象的活资源都意味着还有未承担的责任。
        unowned_sweep = self.target.list_owned(parent_id)
        if unowned_sweep:
            blocked.append({'reason': 'living-resources-still-owned-by-parent',
                            'items': [{'uid': r['uid'], 'owner_version': r['owner_version']}
                                      for r in unowned_sweep]})
        if blocked:
            return {'removed': False, 'parent': self.parent(parent_id), 'blocked': blocked}
        with self.db:
            self.db.execute('UPDATE delete_jobs SET status=? WHERE delete_id=?',
                            ('completed', delete_id))
            self.db.execute(
                'UPDATE finalizer_parents SET phase=?,updated_at=? WHERE parent_id=?',
                ('deleted', at_time, parent_id))
        return {'removed': True, 'parent': self.parent(parent_id), 'blocked': []}

    def receive_cleanup_receipt(self, parent_id: str, uid: str, observed_version: int,
                                claimed_result: str, at_time: int) -> dict:
        """迟到/重复清理回执：只登记并与目标证据对账，绝不凭回执改写终态。

        父对象 deleted 后收到的回执同样被接收、归档，但不复活父对象、不触碰目标；
        与目标矛盾的回执标记 accepted=0。
        """
        at_time = self._now(at_time)
        parent = self.parent(parent_id)
        delete_id = parent['delete_id']
        if delete_id is None:
            raise ReconcileError('parent has no deletion in progress')
        ledger = self.db.execute(
            'SELECT * FROM cleanup_responsibilities WHERE delete_id=? AND uid=? AND observed_version=?',
            (delete_id, uid, observed_version)).fetchone()
        accepted, note = False, 'no matching responsibility ledger row'
        if ledger is not None:
            resource = self.target.inspect(uid)
            tombstone = self.target.tombstone(uid)
            if claimed_result == 'deleted':
                accepted = tombstone is not None and \
                    tombstone['owner_version'] == observed_version
                note = 'corroborated by target tombstone' if accepted else \
                    'target shows no matching tombstone; receipt cannot delete anything'
            elif claimed_result == 'released':
                accepted = resource is not None and resource['alive'] and \
                    resource['owner'] != parent_id
                note = 'corroborated by target ownership read' if accepted else \
                    'target does not confirm transfer; receipt ignored'
            else:
                note = f'unknown claimed_result: {claimed_result}'
        number_row = self.db.execute(
            'SELECT COALESCE(MAX(receipt_no),0)+1 AS n FROM cleanup_receipts '
            'WHERE delete_id=? AND uid=? AND observed_version=?',
            (delete_id, uid, observed_version)).fetchone()
        with self.db:
            self.db.execute('INSERT INTO cleanup_receipts VALUES (?,?,?,?,?,?,?,?)',
                            (delete_id, uid, observed_version, number_row['n'], at_time,
                             claimed_result, int(accepted), note))
        return {'accepted': accepted, 'note': note,
                'parent_phase': self.parent(parent_id)['phase']}

    def responsibilities(self, delete_id: str) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM cleanup_responsibilities WHERE delete_id=? '
            'ORDER BY uid,observed_version', (delete_id,)).fetchall()]

    def receipts(self, delete_id: str) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM cleanup_receipts WHERE delete_id=? ORDER BY receipt_no',
            (delete_id,)).fetchall()]
