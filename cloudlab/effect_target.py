"""Write-effect targets with a local generation/authority fence.

Each target owns an independent SQLite database, separate from the control
database, and must never share a transaction with it.  A target has two
channels:

* a *management* channel, used to install the write fence
  (``object generation`` + ``controller lease epoch``);
* a *write* channel, used to receive write requests and to commit them.

The channels are switchable independently.  A target whose management channel
is unreachable keeps the fence it last acknowledged, so it will refuse commits
for any newer epoch *and the controller will not open new-generation writes to
it until it acknowledges the fence*.  A target whose write channel is
unreachable cannot take or commit requests.

Safety boundary of the local fence protocol
-------------------------------------------
Write authority transfer becomes effective *per target* at the moment that
target durably stores the new fence.  The controller collects those
acknowledgements before it issues any permit for the new generation, so the
old permit is refused at commit time on every acknowledged target.  Until a
target acknowledges, the new generation is reported as waiting rather than
recovered, and no writes for it are issued.  Nothing here relies on a cached
control-plane check: :meth:`Target.commit` re-reads the target's own fence and
writes the effect in the same SQLite transaction.

Invariants (all enforced inside the target's own transaction):

* a request is durably accepted at most once per permit;
* a permit whose generation/spec/lease epoch is not the target's current fence
  can never produce a write effect;
* an intent (object + generation + spec) produces at most one effect; a permit
  replayed with a different receipt id returns the *same* effect, and a fresh
  permit for an already-committed intent also returns the existing effect
  instead of writing again;
* rejected requests are retained as evidence, and committed effects are never
  deleted.
"""

import sqlite3
from dataclasses import dataclass
from typing import Optional

WRITE_UNREACHABLE = 'write channel unreachable'
MANAGEMENT_UNREACHABLE = 'management channel unreachable'
COMMITS_PAUSED = 'target commits paused'


class TargetUnavailable(RuntimeError):
    """A channel of the target is not reachable right now."""


class TargetPaused(RuntimeError):
    """The target accepted the request but is not committing yet."""


class TargetRefusal(ValueError):
    """The target's local fence refuses this permit."""


@dataclass(frozen=True)
class CommitResult:
    outcome: str            # 'committed' | 'duplicate'
    effect_id: str
    permit_id: str
    object_id: str
    generation: int
    lease_epoch: int

    def as_dict(self) -> dict:
        return {'outcome': self.outcome, 'effect_id': self.effect_id,
                'permit_id': self.permit_id, 'object_id': self.object_id,
                'generation': self.generation, 'lease_epoch': self.lease_epoch}


SCHEMA = """
CREATE TABLE IF NOT EXISTS target_config (
  key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS target_fence (
  object_id TEXT PRIMARY KEY, generation INTEGER NOT NULL,
  spec_digest TEXT NOT NULL, lease_epoch INTEGER NOT NULL,
  changed_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS target_accepts (
  permit_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL,
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  spec_digest TEXT NOT NULL, lease_epoch INTEGER NOT NULL,
  accepted_at INTEGER NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS target_commits (
  effect_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL,
  permit_id TEXT NOT NULL, object_id TEXT NOT NULL,
  generation INTEGER NOT NULL, spec_digest TEXT NOT NULL,
  lease_epoch INTEGER NOT NULL, committed_at INTEGER NOT NULL,
  UNIQUE(object_id, generation, spec_digest));
CREATE TABLE IF NOT EXISTS target_permit_effects (
  permit_id TEXT PRIMARY KEY, effect_id TEXT NOT NULL,
  receipt_id TEXT NOT NULL, object_id TEXT NOT NULL,
  generation INTEGER NOT NULL, recorded_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS target_rejections (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  permit_id TEXT NOT NULL, receipt_id TEXT,
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  reason TEXT NOT NULL, at_time INTEGER NOT NULL);
"""


class Target:
    """One target with persistent content, commits, fence and channel switches."""

    def __init__(self, path: str):
        self.path = str(path)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    # -- lifecycle -------------------------------------------------------
    def close(self) -> None:
        self.conn.close()

    def reopen(self) -> None:
        """Simulate a process restart; all durable state survives."""
        try:
            self.conn.close()
        except sqlite3.ProgrammingError:
            pass
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row

    def _reopen_if_closed(self) -> None:
        try:
            self.conn.execute('SELECT 1 FROM target_config LIMIT 1')
        except sqlite3.ProgrammingError:
            self.reopen()

    # -- channel switches ------------------------------------------------
    def set_management_reachable(self, reachable: bool) -> None:
        self._set_config('management_reachable', '1' if reachable else '0')

    def set_write_reachable(self, reachable: bool) -> None:
        self._set_config('write_reachable', '1' if reachable else '0')

    def pause_commits(self, paused: bool = True) -> None:
        """Accept requests but defer the actual commit until unpaused."""
        self._set_config('commits_paused', '1' if paused else '0')

    def _set_config(self, key: str, value: str) -> None:
        self._reopen_if_closed()
        with self.conn:
            self.conn.execute('INSERT INTO target_config VALUES (?,?) '
                              'ON CONFLICT(key) DO UPDATE SET value=excluded.value', (key, value))

    def _config(self, key: str, default: str) -> str:
        self._reopen_if_closed()
        row = self.conn.execute('SELECT value FROM target_config WHERE key=?', (key,)).fetchone()
        return row['value'] if row else default

    def management_reachable(self) -> bool:
        return self._config('management_reachable', '1') == '1'

    def write_reachable(self) -> bool:
        return self._config('write_reachable', '1') == '1'

    def commits_paused(self) -> bool:
        return self._config('commits_paused', '0') == '1'

    # -- management channel ----------------------------------------------
    def set_fence(self, object_id: str, generation: int, spec_digest: str,
                  lease_epoch: int, at_time: int) -> dict:
        """Install the write fence; monotonic in generation and lease epoch.

        Advancing the fence is the point at which write authority transfers for
        this target.  It is idempotent and never moves backward.
        """
        self._reopen_if_closed()
        if not self.management_reachable():
            raise TargetUnavailable(MANAGEMENT_UNREACHABLE)
        self.conn.execute('BEGIN IMMEDIATE')
        try:
            row = self.conn.execute('SELECT * FROM target_fence WHERE object_id=?',
                                    (object_id,)).fetchone()
            if row is not None:
                if row['generation'] > generation:
                    raise ValueError('fence cannot move backward')
                if row['generation'] == generation:
                    if row['spec_digest'] != spec_digest:
                        raise ValueError('same fence generation has conflicting spec')
                    if row['lease_epoch'] > lease_epoch:
                        raise ValueError('fence cannot move to an older lease epoch')
                self.conn.execute(
                    'UPDATE target_fence SET generation=?,spec_digest=?,lease_epoch=?,changed_at=? '
                    'WHERE object_id=?',
                    (generation, spec_digest, lease_epoch, at_time, object_id))
            else:
                self.conn.execute('INSERT INTO target_fence VALUES (?,?,?,?,?)',
                                  (object_id, generation, spec_digest, lease_epoch, at_time))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return self.fence(object_id)

    def fence(self, object_id: str) -> Optional[dict]:
        self._reopen_if_closed()
        row = self.conn.execute('SELECT * FROM target_fence WHERE object_id=?',
                                (object_id,)).fetchone()
        return dict(row) if row else None

    # -- write channel ---------------------------------------------------
    def receive(self, permit: dict, receipt_id: str, at_time: int) -> dict:
        """Durably accept a permit; idempotent per permit_id."""
        self._reopen_if_closed()
        if not self.write_reachable():
            raise TargetUnavailable(WRITE_UNREACHABLE)
        permit_id = permit['permit_id']
        with self.conn:
            prior = self.conn.execute('SELECT * FROM target_accepts WHERE permit_id=?',
                                      (permit_id,)).fetchone()
            if prior is not None:
                if (prior['object_id'] != permit['object_id']
                        or prior['generation'] != permit['generation']
                        or prior['spec_digest'] != permit['spec_digest']
                        or prior['lease_epoch'] != permit['lease_epoch']):
                    raise TargetRefusal('permit replayed with different content')
                return {'permit_id': permit_id, 'status': prior['status'],
                        'already_received': True}
            self.conn.execute('INSERT INTO target_accepts VALUES (?,?,?,?,?,?,?,?)',
                              (permit_id, receipt_id, permit['object_id'], permit['generation'],
                               permit['spec_digest'], permit['lease_epoch'], at_time, 'accepted'))
        return {'permit_id': permit_id, 'status': 'accepted', 'already_received': False}

    def commit(self, permit: dict, receipt_id: str, at_time: int) -> CommitResult:
        """Commit ``permit`` only if it matches *this* target's live fence.

        The fence read and the effect insert happen in one transaction.  No
        earlier control-plane check is trusted or reused.
        """
        self._reopen_if_closed()
        if not self.write_reachable():
            raise TargetUnavailable(WRITE_UNREACHABLE)
        if self.commits_paused():
            raise TargetPaused(COMMITS_PAUSED)
        permit_id = permit['permit_id']
        object_id, generation = permit['object_id'], permit['generation']
        spec_digest, lease_epoch = permit['spec_digest'], permit['lease_epoch']

        # Take a write lock before reading the fence so no other connection can
        # advance the fence between the check and the effect insert.
        self.conn.execute('BEGIN IMMEDIATE')
        rejection = None
        result = None
        try:
            mapped = self.conn.execute('SELECT * FROM target_permit_effects WHERE permit_id=?',
                                       (permit_id,)).fetchone()
            if mapped is not None:
                # A re-sent permit always maps to its original effect, even if
                # the caller swaps the receipt id or effect id.  Only a permit
                # id reused for different content is refused.
                if (mapped['object_id'] != object_id or mapped['generation'] != generation):
                    result = 'permit replayed with different content'
                else:
                    existing = self.conn.execute('SELECT * FROM target_commits WHERE effect_id=?',
                                                 (mapped['effect_id'],)).fetchone()
                    out = CommitResult('duplicate', existing['effect_id'], permit_id,
                                       object_id, generation, lease_epoch)
                    self.conn.commit()
                    return out

            if result is not None:
                rejection = result
            else:
                fence = self.conn.execute('SELECT * FROM target_fence WHERE object_id=?',
                                          (object_id,)).fetchone()
                if fence is None:
                    rejection = 'no write fence installed'
                elif fence['generation'] != generation:
                    rejection = ('target fence generation %d does not match permit generation %d'
                                 % (fence['generation'], generation))
                elif fence['spec_digest'] != spec_digest:
                    rejection = 'permit spec does not match target fence'
                elif fence['lease_epoch'] != lease_epoch:
                    rejection = ('target authority epoch %d does not match permit epoch %d'
                                 % (fence['lease_epoch'], lease_epoch))
            if rejection is not None:
                # Commit nothing for the effect; the refusal is recorded below
                # outside the aborted transaction so it survives.
                raise TargetRefusal(rejection)

            # At most one effect per intent; a second permit for the same
            # intent is mapped to the existing effect and never writes again.
            existing = self.conn.execute(
                'SELECT * FROM target_commits WHERE object_id=? AND generation=? AND spec_digest=?',
                (object_id, generation, spec_digest)).fetchone()
            if existing is not None:
                self.conn.execute('INSERT INTO target_permit_effects VALUES (?,?,?,?,?,?)',
                                  (permit_id, existing['effect_id'], receipt_id, object_id,
                                   generation, at_time))
                self.conn.execute('UPDATE target_accepts SET status=? WHERE permit_id=?',
                                  ('duplicate', permit_id))
                result = CommitResult('duplicate', existing['effect_id'], permit_id,
                                      object_id, generation, lease_epoch)
                self.conn.commit()
                return result

            effect_id = 'effect:%s:%s:%d' % (object_id, spec_digest[:16], generation)
            self.conn.execute('INSERT INTO target_commits VALUES (?,?,?,?,?,?,?,?)',
                              (effect_id, receipt_id, permit_id, object_id, generation,
                               spec_digest, lease_epoch, at_time))
            self.conn.execute('INSERT INTO target_permit_effects VALUES (?,?,?,?,?,?)',
                              (permit_id, effect_id, receipt_id, object_id, generation, at_time))
            self.conn.execute('UPDATE target_accepts SET status=? WHERE permit_id=?',
                              ('committed', permit_id))
            self.conn.execute('UPDATE target_accepts SET status=? '
                              'WHERE object_id=? AND generation=? AND status=?',
                              ('superseded', object_id, generation, 'accepted'))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            if rejection is not None:
                # Persist the refusal as durable evidence in its own commit.
                with self.conn:
                    self._record_rejection(permit, receipt_id, rejection, at_time)
            raise
        return CommitResult('committed', effect_id, permit_id, object_id, generation, lease_epoch)

    def _record_rejection(self, permit: dict, receipt_id: Optional[str],
                          reason: str, at_time: int) -> None:
        self.conn.execute('INSERT INTO target_rejections '
                          '(permit_id,receipt_id,object_id,generation,reason,at_time) '
                          'VALUES (?,?,?,?,?,?)',
                          (permit['permit_id'], receipt_id, permit['object_id'],
                           permit['generation'], reason, at_time))

    # -- evidence --------------------------------------------------------
    def write_effect_count(self, object_id: Optional[str] = None) -> int:
        self._reopen_if_closed()
        if object_id is None:
            return self.conn.execute('SELECT COUNT(*) FROM target_commits').fetchone()[0]
        return self.conn.execute('SELECT COUNT(*) FROM target_commits WHERE object_id=?',
                                 (object_id,)).fetchone()[0]

    def commits(self, object_id: Optional[str] = None) -> list:
        self._reopen_if_closed()
        if object_id is None:
            rows = self.conn.execute('SELECT * FROM target_commits ORDER BY committed_at,effect_id')
        else:
            rows = self.conn.execute('SELECT * FROM target_commits WHERE object_id=? '
                                     'ORDER BY committed_at,effect_id', (object_id,))
        return [dict(r) for r in rows]

    def permit_effects(self, object_id: Optional[str] = None) -> list:
        self._reopen_if_closed()
        if object_id is None:
            rows = self.conn.execute('SELECT * FROM target_permit_effects ORDER BY recorded_at,permit_id')
        else:
            rows = self.conn.execute('SELECT * FROM target_permit_effects WHERE object_id=? '
                                     'ORDER BY recorded_at,permit_id', (object_id,))
        return [dict(r) for r in rows]

    def accepts(self, object_id: Optional[str] = None) -> list:
        self._reopen_if_closed()
        if object_id is None:
            rows = self.conn.execute('SELECT * FROM target_accepts ORDER BY accepted_at,permit_id')
        else:
            rows = self.conn.execute('SELECT * FROM target_accepts WHERE object_id=? '
                                     'ORDER BY accepted_at,permit_id', (object_id,))
        return [dict(r) for r in rows]

    def rejections(self, object_id: Optional[str] = None) -> list:
        self._reopen_if_closed()
        if object_id is None:
            rows = self.conn.execute('SELECT * FROM target_rejections ORDER BY id')
        else:
            rows = self.conn.execute('SELECT * FROM target_rejections WHERE object_id=? '
                                     'ORDER BY id', (object_id,))
        return [dict(r) for r in rows]

    def commit_for_permit(self, permit_id: str) -> Optional[dict]:
        self._reopen_if_closed()
        row = self.conn.execute('''SELECT c.* FROM target_commits c
            JOIN target_permit_effects p ON p.effect_id=c.effect_id
            WHERE p.permit_id=?''', (permit_id,)).fetchone()
        return dict(row) if row else None

    def commit_for_intent(self, object_id: str, generation: int,
                          spec_digest: Optional[str] = None) -> Optional[dict]:
        self._reopen_if_closed()
        if spec_digest is None:
            row = self.conn.execute('SELECT * FROM target_commits WHERE object_id=? AND generation=? '
                                    'ORDER BY committed_at LIMIT 1', (object_id, generation)).fetchone()
        else:
            row = self.conn.execute('SELECT * FROM target_commits WHERE object_id=? AND generation=? '
                                    'AND spec_digest=? ORDER BY committed_at LIMIT 1',
                                    (object_id, generation, spec_digest)).fetchone()
        return dict(row) if row else None

    def snapshot(self) -> dict:
        """Everything a test/report needs, read straight from the target DB."""
        self._reopen_if_closed()
        fences = {r['object_id']: dict(r) for r in
                  self.conn.execute('SELECT * FROM target_fence ORDER BY object_id')}
        return {
            'path': self.path,
            'management_reachable': self.management_reachable(),
            'write_reachable': self.write_reachable(),
            'commits_paused': self.commits_paused(),
            'fences': fences,
            'commits': self.commits(),
            'accepts': self.accepts(),
            'permit_effects': self.permit_effects(),
            'rejections': self.rejections(),
        }
