"""Target-side write adapter with a local generation fence.

Each target owns an independent SQLite database with its own persisted
content table and commit history.  A target never shares a transaction with
the control database.

Two separately toggleable channels model the network:

* the **write channel** (``prepare_write`` / ``commit_write``) is the data
  path carrying tuning requests and actual writes;
* the **management channel** (``scan_commits`` and friends) is the path a new
  controller uses to recover committed-effect evidence after a takeover.

A target can therefore keep accepting writes while its management channel is
unreachable.

Trust boundary: the target does not trust any caller's claim that a write is
authorized.  Every prepare call asks the online authority execution gate at
commit-decision time; the returned reservation is the only thing that can
unblock a local commit.  A best-effort local epoch fence is maintained as
defence in depth, but the gate remains the sole authority.
"""

import json
import sqlite3

from .reconcile import FencedPermit, PermitConflict, UnknownPermit


class TargetUnavailable(RuntimeError):
    pass


TARGET_SCHEMA = """
CREATE TABLE IF NOT EXISTS target_ownership (
  object_id TEXT PRIMARY KEY, known_epoch INTEGER NOT NULL,
  known_controller TEXT, updated_at INTEGER);
CREATE TABLE IF NOT EXISTS inbound_requests (
  receipt_id TEXT PRIMARY KEY, permit_id TEXT NOT NULL,
  object_id TEXT NOT NULL, generation INTEGER NOT NULL,
  epoch INTEGER NOT NULL, target_id TEXT NOT NULL,
  intent_digest TEXT NOT NULL, effect_id TEXT NOT NULL,
  content TEXT NOT NULL, received_at INTEGER NOT NULL,
  state TEXT NOT NULL, reject_reason TEXT);
CREATE TABLE IF NOT EXISTS target_commits (
  effect_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL,
  permit_id TEXT NOT NULL, object_id TEXT NOT NULL,
  generation INTEGER NOT NULL, epoch INTEGER NOT NULL,
  target_id TEXT NOT NULL, intent_digest TEXT NOT NULL,
  content TEXT NOT NULL, committed_at INTEGER NOT NULL);
"""

# Terminal states for an inbound request.
RECEIVED = 'received'          # accepted; no gate decision has been made
COMMITTED = 'committed'        # real durable write produced at commit time
REJECTED = 'rejected'          # refused at the gate; reject_reason recorded


class TargetStore:
    def __init__(self, path: str, target_id: str, object_id: str):
        self.path = str(path)
        self.target_id = target_id
        self.object_id = object_id
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(TARGET_SCHEMA)
        self.write_channel_up = True
        self.management_channel_up = True

    def close(self):
        self.db.close()

    # -- channel controls (network simulation) --------------------------

    def fail_write_channel(self):
        self.write_channel_up = False

    def restore_write_channel(self):
        self.write_channel_up = True

    def fail_management_channel(self):
        self.write_channel_up = True
        self.management_channel_up = False

    def restore_management_channel(self):
        self.management_channel_up = True

    def _require_write_channel(self):
        if not self.write_channel_up:
            raise TargetUnavailable(f'write channel to target {self.target_id} is down')

    def _require_management_channel(self):
        if not self.management_channel_up:
            raise TargetUnavailable(
                f'management channel to target {self.target_id} is unreachable')

    # -- write channel ---------------------------------------------------

    def learn_ownership(self, epoch: int, controller_id: str, at_time: int):
        """Best-effort local fence update pushed by a controller.

        This is defence in depth only: the gate remains the sole authority and
        a target with no learned ownership (fresh/reopened) relies on the gate
        alone rather than failing open.
        """
        self._require_management_channel()
        with self.db:
            self.db.execute('''INSERT INTO target_ownership
                (object_id,known_epoch,known_controller,updated_at)
                VALUES (?,?,?,?)
                ON CONFLICT(object_id) DO UPDATE SET
                  known_epoch=MAX(known_epoch,excluded.known_epoch),
                  known_controller=excluded.known_controller,
                  updated_at=excluded.updated_at''',
                            (self.object_id, epoch, controller_id, at_time))

    def prepare_write(self, gate, *, permit_id: str, receipt_id: str, generation: int,
                      epoch: int, intent_digest: str, effect_id: str, content: dict,
                      at_time: int) -> dict:
        """Receive a request only.

        No gate decision is made here and nothing reusable for a later commit
        is stored: the request sits in the ``received`` state.  The authority
        is consulted exclusively at :meth:`commit_write` time, so a handoff
        between receipt and commit cannot be crossed by a stale permit.
        Re-sending an identical receipt is idempotent; reusing a receipt id for
        a different write is rejected.
        """
        self._require_write_channel()
        existing = self.db.execute('SELECT * FROM inbound_requests WHERE receipt_id=?',
                                   (receipt_id,)).fetchone()
        if existing:
            if existing['permit_id'] != permit_id or existing['effect_id'] != effect_id:
                raise PermitConflict('receipt_id was already used for a different write')
            return dict(existing)
        with self.db:
            self.db.execute('''INSERT INTO inbound_requests
                (receipt_id,permit_id,object_id,generation,epoch,target_id,intent_digest,
                 effect_id,content,received_at,state,reject_reason)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,NULL)''',
                            (receipt_id, permit_id, self.object_id, generation, epoch,
                             self.target_id, intent_digest, effect_id,
                             json.dumps(content, sort_keys=True), at_time, RECEIVED))
        return dict(self.db.execute('SELECT * FROM inbound_requests WHERE receipt_id=?',
                                    (receipt_id,)).fetchone())

    def commit_write(self, receipt_id: str, at_time: int, gate=None) -> dict:
        """Authorize at the gate and durably write in one commit-time step.

        The gate's decide-and-reserve transaction runs immediately before the
        local write; no prior online-check result is reused.  A retry of an
        already-committed receipt returns the same commit and never performs a
        second write.  A gated/fenced/conflicting decision is recorded on the
        request as a durable rejection.
        """
        self._require_write_channel()
        request = self.db.execute('SELECT * FROM inbound_requests WHERE receipt_id=?',
                                  (receipt_id,)).fetchone()
        if not request:
            raise UnknownPermit(f'no inbound request for receipt {receipt_id}')
        if request['state'] == COMMITTED:
            return self.commit_for_effect(request['effect_id'])
        if request['state'] == REJECTED:
            raise FencedPermit(
                f'request cannot commit: {request["state"]} ({request["reject_reason"]})')
        if gate is None:
            raise UnknownPermit('commit requires the authority gate at commit time')
        # Local generation fence (defence in depth): if the target has learned
        # of a newer epoch it can refuse an old permit without contacting the
        # gate. An unlearned target does NOT fail open - it still asks the gate.
        ownership = self.current_ownership()
        if ownership and request['epoch'] < ownership['known_epoch']:
            reason = 'fenced-by-local-generation'
            with self.db:
                self.db.execute(
                    'UPDATE inbound_requests SET state=?,reject_reason=? WHERE receipt_id=?',
                    (REJECTED, reason, receipt_id))
            raise FencedPermit(reason)
        reject_reason = None
        conflict = False
        try:
            gate.authorize_commit(request['permit_id'], request['effect_id'],
                                  receipt_id, at_time)
        except FencedPermit:
            reject_reason = 'fenced-permit-lease-handoff'
        except UnknownPermit:
            reject_reason = 'unknown-permit'
        except PermitConflict as exc:
            reject_reason = f'permit-conflict:{exc}'
            conflict = True
        if reject_reason:
            with self.db:
                self.db.execute(
                    'UPDATE inbound_requests SET state=?,reject_reason=? WHERE receipt_id=?',
                    (REJECTED, reject_reason, receipt_id))
            if conflict:
                raise PermitConflict(reject_reason)
            raise FencedPermit(reject_reason)
        with self.db:
            self.db.execute('''INSERT OR IGNORE INTO target_commits
                (effect_id,receipt_id,permit_id,object_id,generation,epoch,target_id,
                 intent_digest,content,committed_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)''',
                            (request['effect_id'], receipt_id, request['permit_id'],
                             request['object_id'], request['generation'], request['epoch'],
                             request['target_id'], request['intent_digest'],
                             request['content'], at_time))
            self.db.execute("UPDATE inbound_requests SET state=?,reject_reason=NULL WHERE receipt_id=?",
                            (COMMITTED, receipt_id))
        return self.commit_for_effect(request['effect_id'])

    # -- management channel ----------------------------------------------

    def scan_commits(self) -> list[dict]:
        """Return durable commit evidence for takeover recovery."""
        self._require_management_channel()
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM target_commits ORDER BY committed_at,effect_id').fetchall()]

    # -- local inspection (works regardless of channel flags) -----------

    def commit_for_effect(self, effect_id: str) -> dict:
        row = self.db.execute('SELECT * FROM target_commits WHERE effect_id=?',
                              (effect_id,)).fetchone()
        return dict(row) if row else None

    def request(self, receipt_id: str) -> dict | None:
        row = self.db.execute('SELECT * FROM inbound_requests WHERE receipt_id=?',
                              (receipt_id,)).fetchone()
        return dict(row) if row else None

    def requests(self) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM inbound_requests ORDER BY received_at,receipt_id').fetchall()]

    def commits(self) -> list[dict]:
        return [dict(r) for r in self.db.execute(
            'SELECT * FROM target_commits ORDER BY committed_at,effect_id').fetchall()]

    def write_count(self) -> int:
        return self.db.execute('SELECT COUNT(*) FROM target_commits').fetchone()[0]

    def current_ownership(self) -> dict | None:
        row = self.db.execute('SELECT * FROM target_ownership WHERE object_id=?',
                              (self.object_id,)).fetchone()
        return dict(row) if row else None
