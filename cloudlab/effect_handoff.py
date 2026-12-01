"""Stepwise write-ownership takeover protocol.

Five independently callable protocol steps, each leaving durable state in
either the control database or a target database (never one shared
transaction):

1. :meth:`Controller.issue_permit`      - authority signs a write permit
2. :meth:`Controller.send_request`      - target receives the request
3. :meth:`Controller.commit_at_target`  - target performs the real write
4. :meth:`Controller.collect_receipt`   - controller accepts the receipt
5. :meth:`TuningHandoff.begin_handoff` / :meth:`complete_handoff` - takeover

Selected architecture: an **online authority execution gate**.  The gate
serializes leader change and commit authorization in the control database.
While the gate is unreachable every write stops (fail closed); a target whose
*management* channel is down but whose write channel is up can still serve
tuning traffic because the data path asks the gate directly.

Effect attribution after a takeover is recovered from target commit evidence
and settled into the existing :class:`~cloudlab.reconcile.ReconcileBook`
attempt/terminal tables - never by asking the caller to pass
``effect_confirmed=True`` again.
"""

from .reconcile import (
    FencedPermit, LeaseError, PermitConflict, ReconcileError, UnknownPermit,
    intent_digest,
)
from .target_adapter import TargetStore, TargetUnavailable

__all__ = [
    'AuthorityGate', 'Controller', 'TuningHandoff', 'TargetStore',
    'TargetUnavailable', 'FencedPermit', 'LeaseError', 'PermitConflict',
    'ReconcileError', 'UnknownPermit', 'intent_digest',
]


class AuthorityGate:
    """Thin fail-closed facade over the gate tables inside the control book.

    ``available=False`` models an unreachable authority table: every gate
    operation raises instead of degrading into an accept decision.
    """

    def __init__(self, book, available: bool = True):
        self.book = book
        self.available = available

    def _require_available(self):
        if not self.available:
            raise TargetUnavailable('authority execution gate is unreachable; writes must stop')

    def grant_lease(self, *args, **kwargs):
        self._require_available()
        return self.book.grant_lease(*args, **kwargs)

    def issue_permit(self, *args, **kwargs):
        self._require_available()
        return self.book.issue_permit(*args, **kwargs)

    def authorize_commit(self, *args, **kwargs):
        self._require_available()
        return self.book.authorize_commit(*args, **kwargs)

    def note_permit_committed(self, *args, **kwargs):
        self._require_available()
        return self.book.note_permit_committed(*args, **kwargs)

    def begin_handoff(self, *args, **kwargs):
        self._require_available()
        return self.book.begin_handoff(*args, **kwargs)

    def complete_handoff(self, *args, **kwargs):
        self._require_available()
        return self.book.complete_handoff(*args, **kwargs)

    def record_effect_attestation(self, *args, **kwargs):
        self._require_available()
        return self.book.record_effect_attestation(*args, **kwargs)

    def adopt_attestations(self, *args, **kwargs):
        self._require_available()
        return self.book.adopt_attestations(*args, **kwargs)


class Controller:
    """Drives one target through the four write-protocol steps."""

    def __init__(self, controller_id: str, gate: AuthorityGate, clock):
        self.controller_id = controller_id
        self.gate = gate
        self.clock = clock
        self._seq = 0

    def _next_id(self, prefix: str) -> str:
        self._seq += 1
        return f'{prefix}-{self.controller_id}-{self._seq}'

    def issue_permit(self, *, object_id: str, generation: int, target_id: str,
                     spec: dict, effect_id: str | None = None) -> dict:
        effect_id = effect_id or self._next_id('effect')
        permit_id = self._next_id('permit')
        return self.gate.issue_permit(
            permit_id, object_id, generation, self.controller_id, target_id,
            intent_digest(spec), effect_id, self.clock())

    def send_request(self, target: TargetStore, permit: dict, content: dict,
                     receipt_id: str | None = None) -> dict:
        receipt_id = receipt_id or self._next_id('receipt')
        return target.prepare_write(
            self.gate, permit_id=permit['permit_id'], receipt_id=receipt_id,
            generation=permit['generation'], epoch=permit['epoch'],
            intent_digest=permit['intent_digest'], effect_id=permit['effect_id'],
            content=content, at_time=self.clock())

    def commit_at_target(self, target: TargetStore, request: dict) -> dict:
        commit = target.commit_write(request['receipt_id'], self.clock(), self.gate)
        if commit:
            self.gate.note_permit_committed(request['permit_id'], self.clock())
        return commit

    def collect_receipt(self, target: TargetStore, effect_id: str,
                        record_at: int | None = None) -> dict:
        """Confirm an effect straight from target evidence, not from a caller flag."""
        commit = target.commit_for_effect(effect_id)
        if not commit:
            raise ReconcileError('target holds no committed effect for that id')
        controller_id = self.gate.book.controller_for_permit(commit['permit_id'])
        return self.gate.record_effect_attestation(
            effect_id=commit['effect_id'], object_id=commit['object_id'],
            generation=commit['generation'], epoch=commit['epoch'],
            target_id=commit['target_id'], controller_id=controller_id,
            intent_digest=commit['intent_digest'], receipt_id=commit['receipt_id'],
            committed_at=commit['committed_at'],
            recorded_at=record_at if record_at is not None else self.clock(),
            disposition='foreign-late', permit_id=commit['permit_id'])


class TuningHandoff:
    """Orchestrates takeover, evidence recovery and reconcile-book settlement."""

    def __init__(self, book, gate: AuthorityGate, clock):
        self.book = book
        self.gate = gate
        self.clock = clock

    def open_generation(self, object_id: str, generation: int, spec: dict,
                        controller_id: str, budget: int = 3):
        """Register desired state and grant the first active lease (epoch 1)."""
        self.book.submit(object_id, generation, spec, self.clock(), budget=budget)
        lease = self.book.lease(object_id)
        if lease is None:
            self.gate.grant_lease(object_id, controller_id, generation, self.clock())
        return self.book.lease(object_id)

    def begin_handoff(self, object_id: str, new_controller: str) -> int:
        return self.gate.begin_handoff(object_id, new_controller, self.clock())

    def complete_handoff(self, object_id: str, new_controller: str,
                         generation: int | None = None, targets=None):
        if generation is None:
            generation = self.book.latest_generation(object_id)
        lease = self.gate.complete_handoff(object_id, new_controller, generation,
                                           self.clock())
        # Best-effort local fence propagation. A target whose management
        # channel is down simply keeps relying on the gate's authoritative
        # fence; its absence never blocks or rolls back the handoff.
        for target in (targets or {}).values():
            try:
                target.learn_ownership(lease['epoch'], new_controller, self.clock())
            except TargetUnavailable:
                pass
        return lease

    def recover_effects(self, object_id: str, targets: dict[str, TargetStore],
                        spec: dict | None = None) -> dict:
        """Recover committed effects from reachable targets after takeover.

        Targets whose management channel is down simply contribute no
        evidence; that is reported as pending, never as recovered.  Effects
        matching the current generation and intent are adopted; others stay
        foreign-late and are retained.
        """
        digest = intent_digest(spec) if spec is not None else None
        unreachable, scanned = [], []
        for target_id, target in targets.items():
            try:
                commits = target.scan_commits()
            except TargetUnavailable:
                unreachable.append(target_id)
                continue
            scanned.append(target_id)
            for commit in commits:
                if commit['object_id'] != object_id:
                    continue
                known = {a['effect_id'] for a in self.book.attestations(object_id)}
                if commit['effect_id'] in known:
                    continue
                controller_id = self.book.controller_for_permit(commit['permit_id'])
                self.gate.record_effect_attestation(
                    effect_id=commit['effect_id'], object_id=commit['object_id'],
                    generation=commit['generation'], epoch=commit['epoch'],
                    target_id=commit['target_id'], controller_id=controller_id,
                    intent_digest=commit['intent_digest'], receipt_id=commit['receipt_id'],
                    committed_at=commit['committed_at'], recorded_at=self.clock(),
                    disposition='foreign-late', permit_id=commit['permit_id'])
        generation = self.book.latest_generation(object_id)
        if digest is None:
            digest = self.book.db.execute(
                'SELECT spec_digest FROM desired_generations WHERE object_id=? AND generation=?',
                (object_id, generation)).fetchone()['spec_digest']
        adopted = self.gate.adopt_attestations(object_id, generation, digest)
        return {'scanned_targets': scanned, 'unreachable_targets': unreachable,
                'adopted_effect_ids': adopted, 'generation': generation}

    def settle_generation(self, object_id: str, generation: int,
                          targets: dict[str, TargetStore], effect_id: str) -> dict:
        """Settle the ticket once every target has one durable effect.

        The single confirmed effect id entering the existing attempt ledger is
        derived purely from gate/target evidence.  Committed permits and
        adopted attestations both count; nothing consumes a fresh retry when
        an effect was already durable.  Returns a waiting report while any
        target is still missing its effect.
        """
        evidence = self._coverage(object_id, generation, targets)
        if not evidence['complete']:
            return {'settled': False, 'status': 'waiting', **evidence}
        ticket = self.book.ticket(object_id, generation)
        if ticket.status == 'succeeded':
            return {'settled': True, 'status': 'succeeded', 'idempotent': True, **evidence}
        receipt = self.book.attempt(object_id, generation, self.clock(), None,
                                    effect_id, True)
        return {'settled': True, 'status': receipt.status, 'idempotent': False, **evidence}

    def record_transient(self, object_id: str, generation: int) -> dict:
        return self.book.attempt(object_id, generation, self.clock(), 'transient', None)

    def _coverage(self, object_id: str, generation: int,
                  targets: dict[str, TargetStore]) -> dict:
        committed_permits = {
            p['target_id']: p['effect_id']
            for p in self.book.permits(object_id)
            if p['generation'] == generation and p['status'] == 'committed'}
        adopted = {
            a['target_id']: a['effect_id']
            for a in self.book.attestations(object_id)
            if a['generation'] == generation and a['disposition'] == 'adopted'}
        per_target = {}
        for target_id in sorted(targets):
            per_target[target_id] = committed_permits.get(target_id) or adopted.get(target_id)
        missing = [t for t, effect in per_target.items() if not effect]
        return {'per_target_effect': per_target, 'missing_targets': missing,
                'complete': not missing}
