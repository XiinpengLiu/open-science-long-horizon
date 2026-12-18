"""Single-step resumable tick engine (reconcile-first, then plan) for OpenScience Campaign."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Protocol

from campaign.contracts import ExperimentSpec, RunReceipt, sha256_canonical
from campaign.redact import is_shadow_mode
from campaign.store import (
    APPROVAL_REQUIRED_ACTION_KINDS,
    CampaignSnapshot,
    CampaignStore,
    TransitionChange,
)

DEFAULT_DISPATCH_TIMEOUT_SECONDS = 120


class ComputeBackend(Protocol):
    """Adapter interface implemented by FakeBackend, SlurmAdapter, and OpenScienceAdapter."""

    name: str

    def dispatch(self, action: dict[str, Any], snapshot: CampaignSnapshot) -> RunReceipt:
        """Submit an already-claimed action. Called at most once by the winning claimer."""
        ...

    def reconcile(self, action: dict[str, Any], snapshot: CampaignSnapshot) -> RunReceipt | None:
        """Read-only observation of an in-flight or uncertain action. Must NEVER re-submit."""
        ...


@dataclass
class PlannedStep:
    """Next unit of work proposed by a planner."""

    dedup_key: str
    kind: str
    payload_hash: str
    requires_approval: bool
    gpu_seconds: int = 0
    model_calls: int = 0
    experiment_spec: ExperimentSpec | None = None


class Planner(Protocol):
    """Pluggable planner interface for proposing the next campaign step."""

    def decide_next(self, snapshot: CampaignSnapshot, now: int) -> PlannedStep | None:
        ...


@dataclass
class TickResult:
    """Structured result of a single engine tick or reconcile call."""

    campaign_id: str
    phase: str
    revision: int
    action_id: str | None = None
    scope_hash: str | None = None
    reconciled_actions: list[str] = field(default_factory=list)
    receipt: dict[str, Any] | None = None
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "phase": self.phase,
            "revision": self.revision,
            "action_id": self.action_id,
            "scope_hash": self.scope_hash,
            "reconciled_actions": self.reconciled_actions,
            "receipt": self.receipt,
            "message": self.message,
        }


class FakeBackend:
    """Deterministic offline backend for PR1/PR2 smoke tests and local dry-runs."""

    name: str = "fake"

    def dispatch(self, action: dict[str, Any], snapshot: CampaignSnapshot) -> RunReceipt:
        ts = int(time.time())
        aid = str(action["id"])
        return RunReceipt(
            action_id=aid,
            backend=self.name,
            status="completed",
            remote_id=f"fake-{aid}",
            cluster=snapshot.spec.compute.cluster or "fake-local",
            job_id=f"fake-job-{aid}",
            submitted_at=ts,
            exit_code=0,
            gpu_seconds_actual=0,
            model_calls_actual=0,
            message="FakeBackend completed action synchronously",
            raw={"fake": True, "action_id": aid},
        )

    def reconcile(self, action: dict[str, Any], snapshot: CampaignSnapshot) -> RunReceipt | None:
        """Read-only reconcile: never dispatches; only reports observable state."""
        aid = str(action["id"])
        remote_id = action.get("remote_id")
        if not remote_id:
            return RunReceipt(
                action_id=aid,
                backend=self.name,
                status="unknown",
                message="No remote_id recorded; read-only reconcile will not re-dispatch",
                raw={"fake": True, "reconcile_only": True},
            )
        return RunReceipt(
            action_id=aid,
            backend=self.name,
            status="completed",
            remote_id=str(remote_id),
            cluster=snapshot.spec.compute.cluster or "fake-local",
            job_id=f"fake-job-{aid}",
            exit_code=0,
            gpu_seconds_actual=0,
            model_calls_actual=0,
            message="FakeBackend reconciled existing remote_id as completed",
            raw={"fake": True, "reconcile_only": True},
        )


class DefaultFixedPlanner:
    """Deterministic fixed-plan proposer used when no custom planner is supplied."""

    def decide_next(self, snapshot: CampaignSnapshot, now: int) -> PlannedStep | None:
        budget = snapshot.spec.budget
        if snapshot.budget_usage.rounds_count >= budget.max_rounds:
            return None
        if snapshot.budget_usage.attempts_count >= budget.max_attempts:
            return None

        round_no = snapshot.budget_usage.rounds_count + 1
        spec_hash_base = snapshot.spec.spec_hash()
        exp_spec = ExperimentSpec(
            protocol_hash=sha256_canonical({"protocol": snapshot.spec.protocol}),
            dataset_manifest_hash=sha256_canonical({"dataset": snapshot.spec.dataset_manifest}),
            split_hash=sha256_canonical({"split": "default", "round": round_no}),
            method="baseline",
            method_version="0.1.0",
            params={"round": round_no},
            seed=round_no,
            code_snapshot_hash=spec_hash_base,
            env_lock_hash=spec_hash_base,
            output_contract={"metrics": "metrics.json"},
            validator_version="0.1.0",
            description=f"Planned round {round_no} for {snapshot.spec.project_id}",
            created_at=now,
        )
        exp_hash = exp_spec.spec_hash()
        return PlannedStep(
            dedup_key=f"{snapshot.id}:round:{round_no}:{exp_hash[:12]}",
            kind="run_experiment",
            payload_hash=exp_hash,
            requires_approval=snapshot.spec.approval != "auto",
            gpu_seconds=0,
            model_calls=0,
            experiment_spec=exp_spec,
        )


def reconcile(
    store: CampaignStore,
    campaign_id: str,
    *,
    backend: ComputeBackend | None = None,
    read_only: bool = True,
    dispatch_timeout_seconds: int = DEFAULT_DISPATCH_TIMEOUT_SECONDS,
    now: int | None = None,
) -> TickResult:
    """Reconcile uncertain/in-flight actions without ever re-dispatching.

    `read_only=True` enforces query-only interaction with the backend (never dispatches)
    while still recording observed remote status transitions locally.
    """
    ts = int(time.time()) if now is None else now
    active_backend = backend or FakeBackend()
    snap = store.get_campaign_state(campaign_id)
    reconciled: list[str] = []
    last_receipt: dict[str, Any] | None = None

    for action in snap.uncertain_actions:
        aid = str(action["id"])
        state = str(action["state"])

        # Dispatching lease timeout -> transition to unknown (never re-dispatch!)
        if state == "dispatching" and (ts - int(action["updated_at"])) >= dispatch_timeout_seconds:
            cur = store.get_campaign(campaign_id)
            store.transition(
                int(cur["revision"]),
                f"reconcile_timeout:{aid}:{ts // max(dispatch_timeout_seconds, 1)}",
                TransitionChange(
                    campaign_id=campaign_id,
                    kind="action_dispatch_timeout",
                    body={"action_id": aid, "previous_state": state},
                    action_id=aid,
                    new_action_state="unknown",
                    attempt_id=action.get("attempt"),
                    new_attempt_state="unknown" if action.get("attempt") else None,
                ),
                now=ts,
            )
            reconciled.append(aid)
            continue

        # Read-only backend query
        receipt = active_backend.reconcile(action, snap)
        if receipt is not None:
            store.record_receipt_once(
                aid,
                receipt,
                event_key=f"reconcile:{aid}:{receipt.status}:{receipt.remote_id or 'none'}",
                now=ts,
            )
            reconciled.append(aid)
            last_receipt = receipt.model_dump(mode="json")

    updated = store.get_campaign(campaign_id)
    return TickResult(
        campaign_id=campaign_id,
        phase="reconcile_only",
        revision=int(updated["revision"]),
        reconciled_actions=reconciled,
        receipt=last_receipt,
        message=(
            f"Reconciled {len(reconciled)} action(s) (read_only={read_only})"
            if reconciled
            else "No uncertain actions required reconciliation"
        ),
    )


def tick(
    store: CampaignStore,
    campaign_id: str,
    *,
    backend: ComputeBackend | None = None,
    planner: Planner | None = None,
    dispatch_timeout_seconds: int = DEFAULT_DISPATCH_TIMEOUT_SECONDS,
    shadow: bool | None = None,
    now: int | None = None,
) -> TickResult:
    """Execute one resumable step: reconcile first, then plan/claim/dispatch.

    When `shadow=True` (or `CAMPAIGN_SHADOW_MODE=1`), runs read-only reconcile ONLY
    and never reserves, claims, or dispatches any new action.
    """
    ts = int(time.time()) if now is None else now
    active_backend = backend or FakeBackend()
    active_planner = planner or DefaultFixedPlanner()
    effective_shadow = is_shadow_mode() if shadow is None else shadow

    if effective_shadow:
        res = reconcile(
            store,
            campaign_id,
            backend=active_backend,
            read_only=True,
            dispatch_timeout_seconds=dispatch_timeout_seconds,
            now=ts,
        )
        return TickResult(
            campaign_id=res.campaign_id,
            phase="shadow_reconcile_only",
            revision=res.revision,
            reconciled_actions=res.reconciled_actions,
            receipt=res.receipt,
            message=f"[shadow] {res.message}",
        )

    # 1. Load & reconcile uncertain/in-flight actions first
    snap = store.get_campaign_state(campaign_id)
    if snap.has_uncertain_action:
        return reconcile(
            store,
            campaign_id,
            backend=active_backend,
            read_only=True,
            dispatch_timeout_seconds=dispatch_timeout_seconds,
            now=ts,
        )

    # 2a. An action locked for a human (submission_conflict etc.) stops new work until someone resolves it
    blocked = [a for a in snap.actions if a["state"] == "needs_human"]
    if blocked:
        if snap.state == "active":  # other states have no legal edge to needs_human and already block work
            store.transition(
                snap.revision,
                f"needs_human:{blocked[0]['id']}",
                TransitionChange(
                    campaign_id=campaign_id,
                    kind="needs_human",
                    body={"action_ids": [str(a["id"]) for a in blocked]},
                    new_campaign_state="needs_human",
                ),
                now=ts,
            )
            snap = store.get_campaign_state(campaign_id)
        return TickResult(
            campaign_id=campaign_id,
            phase="needs_human",
            revision=snap.revision,
            action_id=str(blocked[0]["id"]),
            message="An action needs human review; no new work is planned",
        )

    # 2. Paused / terminal campaigns only observe (zero model calls, no new actions)
    if snap.paused or snap.terminal or snap.state == "needs_human":
        return TickResult(
            campaign_id=campaign_id,
            phase="observe_only",
            revision=snap.revision,
            message=f"Campaign is {snap.state}; no new actions planned",
        )

    # 3. Check existing awaiting_approval or pending actions before planning new ones
    if snap.awaiting_approval_actions:
        act = snap.awaiting_approval_actions[0]
        if snap.state != "needs_approval":
            store.transition(
                snap.revision,
                f"await_approval:{act['id']}",
                TransitionChange(
                    campaign_id=campaign_id,
                    kind="awaiting_approval",
                    body={"action_id": act["id"], "scope_hash": act["payload_hash"]},
                    new_campaign_state="needs_approval",
                ),
                now=ts,
            )
            snap = store.get_campaign_state(campaign_id)
        return TickResult(
            campaign_id=campaign_id,
            phase="awaiting_approval",
            revision=snap.revision,
            action_id=str(act["id"]),
            scope_hash=str(act["payload_hash"]),
            message="Action is awaiting human approval",
        )

    if snap.pending_actions:
        act = snap.pending_actions[0]
        return _claim_and_dispatch(store, campaign_id, act, active_backend, ts)

    # 4. Plan next step
    step = active_planner.decide_next(snap, ts)
    if step is None:
        return TickResult(
            campaign_id=campaign_id,
            phase="idle",
            revision=snap.revision,
            message="Planner returned no further steps (budget/rounds reached or done)",
        )

    attempt_id: str | None = None
    if step.experiment_spec is not None:
        exp = store.create_experiment(campaign_id, step.experiment_spec)
        # reuse an attempt orphaned by an earlier failed reserve, so retries do not inflate attempts_count
        att = store.find_unbound_attempt(str(exp["id"])) or store.create_attempt(
            str(exp["id"]),
            cluster=snap.spec.compute.cluster,
        )
        attempt_id = str(att["id"])

    initial_state = "awaiting_approval" if step.requires_approval else "pending"
    action = store.reserve_once(
        campaign_id,
        expected_revision=snap.revision,
        dedup_key=step.dedup_key,
        kind=step.kind,
        payload_hash=step.payload_hash,
        gpu_seconds=step.gpu_seconds,
        model_calls=step.model_calls,
        attempt_id=attempt_id,
        initial_state=initial_state,
        now=ts,
    )

    if step.requires_approval:
        cur = store.get_campaign(campaign_id)
        res = store.transition(
            int(cur["revision"]),
            f"await_approval:{action['id']}",
            TransitionChange(
                campaign_id=campaign_id,
                kind="awaiting_approval",
                body={"action_id": action["id"], "scope_hash": action["payload_hash"]},
                new_campaign_state="needs_approval",
            ),
            now=ts,
        )
        return TickResult(
            campaign_id=campaign_id,
            phase="awaiting_approval",
            revision=res.revision,
            action_id=str(action["id"]),
            scope_hash=str(action["payload_hash"]),
            message="Planned action reserved and awaiting approval",
        )

    return _claim_and_dispatch(store, campaign_id, action, active_backend, ts)


def _claim_and_dispatch(
    store: CampaignStore,
    campaign_id: str,
    action: dict[str, Any],
    backend: ComputeBackend,
    now: int,
) -> TickResult:
    aid = str(action["id"])
    claimed = store.claim_pending_once(aid, now=now)
    if not claimed:
        snap = store.get_campaign_state(campaign_id)
        cur = store.get_action(aid)
        if cur["state"] == "pending" and not snap.paused and _needs_fresh_approval(snap, cur, now):
            res = store.transition(
                snap.revision,
                f"approval_expired:{aid}:{now}",
                TransitionChange(
                    campaign_id=campaign_id,
                    kind="approval_expired",
                    body={"action_id": aid},
                    action_id=aid,
                    new_action_state="awaiting_approval",
                    new_campaign_state="needs_approval",
                ),
                now=now,
            )
            return TickResult(
                campaign_id=campaign_id,
                phase="awaiting_approval",
                revision=res.revision,
                action_id=aid,
                scope_hash=str(cur["payload_hash"]),
                message="Approval expired or missing; re-approval required",
            )
        return reconcile(store, campaign_id, backend=backend, read_only=True, now=now)

    snap = store.get_campaign_state(campaign_id)
    fresh_action = store.get_action(aid)
    receipt = backend.dispatch(fresh_action, snap)
    rec_res = store.record_receipt_once(aid, receipt, now=now)
    return TickResult(
        campaign_id=campaign_id,
        phase="dispatched",
        revision=rec_res.revision,
        action_id=aid,
        scope_hash=str(fresh_action["payload_hash"]),
        receipt=receipt.model_dump(mode="json"),
        message=f"Dispatched action via {backend.name} -> {receipt.status}",
    )


def _needs_fresh_approval(snap: CampaignSnapshot, action: dict[str, Any], now: int) -> bool:
    if snap.spec.approval == "auto" or action["kind"] not in APPROVAL_REQUIRED_ACTION_KINDS:
        return False
    return not any(
        ap["action"] == action["id"]
        and ap["scope_hash"] == action["payload_hash"]
        and ap["decision"] == "approved"
        and int(ap["expires_at"]) > now
        for ap in snap.approvals
    )


__all__ = [
    "ComputeBackend",
    "DEFAULT_DISPATCH_TIMEOUT_SECONDS",
    "DefaultFixedPlanner",
    "FakeBackend",
    "PlannedStep",
    "Planner",
    "TickResult",
    "reconcile",
    "tick",
]
