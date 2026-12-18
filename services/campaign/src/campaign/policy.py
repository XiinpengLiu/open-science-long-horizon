"""Deterministic governance policy and stop-condition checks (Plan Section 6)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from campaign.contracts import BudgetConfig
from campaign.planner import Proposal
from campaign.store import BudgetUsage


@dataclass(frozen=True)
class PolicyContext:
    """Campaign invariants against which every candidate proposal is validated."""

    primary_metric: str
    budget_limit: BudgetConfig
    budget_usage: BudgetUsage
    known_spec_hashes: frozenset[str] = field(default_factory=frozenset)
    blind_test_ids: frozenset[str] = field(default_factory=frozenset)
    require_evidence_refs: bool = True


@dataclass(frozen=True)
class PolicyDecision:
    allowed: bool
    reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {"allowed": self.allowed, "reasons": list(self.reasons)}


@dataclass(frozen=True)
class StopDecision:
    should_stop: bool
    reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {"should_stop": self.should_stop, "reasons": list(self.reasons)}


def _contains_blind_id(obj: Any, blind_ids: frozenset[str]) -> bool:
    if not blind_ids:
        return False
    if isinstance(obj, str):
        return any(bid in obj for bid in blind_ids)
    if isinstance(obj, dict):
        return any(_contains_blind_id(k, blind_ids) or _contains_blind_id(v, blind_ids) for k, v in obj.items())
    if isinstance(obj, (list, tuple, set, frozenset)):
        return any(_contains_blind_id(item, blind_ids) for item in obj)
    return False


def evaluate_proposal(proposal: Proposal, ctx: PolicyContext) -> PolicyDecision:
    """Validate a proposal against Plan Section 6 guardrails.

    Rejects:
    - duplicate ExperimentSpec (`spec_hash` already seen)
    - missing evidence references
    - budget overflow (gpu_seconds, model_calls, max_attempts)
    - unauthorized change to primary metric
    - touching the blind test set
    """
    reasons: list[str] = []

    # 1. Duplicate spec
    if proposal.spec_hash in ctx.known_spec_hashes:
        reasons.append(f"duplicate_spec: spec_hash {proposal.spec_hash} already exists")

    # 2. Missing evidence citation
    if ctx.require_evidence_refs and len(proposal.evidence_refs) == 0:
        reasons.append("missing_evidence_refs: proposal must cite at least one evidence/protocol ref")

    # 3. Budget limits
    req_gpu = proposal.resources.effective_gpu_seconds()
    req_calls = proposal.resources.model_calls
    if ctx.budget_usage.gpu_seconds_reserved + req_gpu > ctx.budget_limit.max_gpu_seconds:
        reasons.append(
            f"budget_exceeded_gpu: {ctx.budget_usage.gpu_seconds_reserved} + {req_gpu} "
            f"> {ctx.budget_limit.max_gpu_seconds}"
        )
    if ctx.budget_usage.model_calls_reserved + req_calls > ctx.budget_limit.max_model_calls:
        reasons.append(
            f"budget_exceeded_model_calls: {ctx.budget_usage.model_calls_reserved} + {req_calls} "
            f"> {ctx.budget_limit.max_model_calls}"
        )
    if ctx.budget_usage.attempts_count + 1 > ctx.budget_limit.max_attempts:
        reasons.append(
            f"budget_exceeded_attempts: {ctx.budget_usage.attempts_count} + 1 "
            f"> {ctx.budget_limit.max_attempts}"
        )

    # 4. Primary metric immutability
    if proposal.primary_metric is not None and proposal.primary_metric != ctx.primary_metric:
        reasons.append(
            f"primary_metric_changed: proposal requested {proposal.primary_metric!r}, "
            f"campaign requires {ctx.primary_metric!r}"
        )

    # 5. Blind test set isolation
    if proposal.uses_blind_test:
        reasons.append("blind_test_violation: proposal explicitly accesses blind test set")
    elif _contains_blind_id(proposal.candidate_spec.params, ctx.blind_test_ids) or _contains_blind_id(
        proposal.candidate_spec.split_hash, ctx.blind_test_ids
    ):
        reasons.append("blind_test_violation: proposal parameters/split reference blind test IDs")

    return PolicyDecision(allowed=len(reasons) == 0, reasons=tuple(reasons))


def check_stop_conditions(
    *,
    has_valid_proposal: bool,
    rounds_completed: int,
    max_rounds: int,
    consecutive_no_new_evidence: int,
    approval_expired: bool,
    no_new_evidence_limit: int = 2,
) -> StopDecision:
    """Evaluate Plan Section 6 campaign pause/stop conditions."""
    reasons: list[str] = []
    if not has_valid_proposal:
        reasons.append("no_valid_proposal")
    if rounds_completed >= max_rounds:
        reasons.append(f"max_rounds_reached ({rounds_completed}/{max_rounds})")
    if consecutive_no_new_evidence >= no_new_evidence_limit:
        reasons.append(
            f"consecutive_no_new_evidence ({consecutive_no_new_evidence}/{no_new_evidence_limit})"
        )
    if approval_expired:
        reasons.append("approval_expired")

    return StopDecision(should_stop=len(reasons) > 0, reasons=tuple(reasons))


class GovernedPlanner:
    """Engine Planner that only lets a proposal through after evaluate_proposal accepts it.

    Works with FixedPlanPlanner or any ProposalPlanner (incl. a Deep Agents drafter). A rejected proposal
    yields no step; the reasons stay in last_rejection for the CLI/UI to show."""

    def __init__(self, proposer: Any, *, primary_metric: str = "mae", blind_test_ids: frozenset[str] = frozenset()):
        self.proposer, self.primary_metric, self.blind_test_ids = proposer, primary_metric, blind_test_ids
        self.last_rejection: PolicyDecision | None = None

    @classmethod
    def for_spec(cls, proposer: Any, spec: Any) -> "GovernedPlanner":
        meta = spec.metadata or {}
        return cls(proposer, primary_metric=str(meta.get("primary_metric", "mae")),
                   blind_test_ids=frozenset(map(str, meta.get("blind_test_ids", []))))

    def decide_next(self, snapshot: Any, now: int) -> Any:
        prop = self.proposer.propose(snapshot, now)
        if prop is None:
            return None
        ctx = PolicyContext(
            primary_metric=self.primary_metric,
            budget_limit=snapshot.spec.budget,
            budget_usage=snapshot.budget_usage,
            known_spec_hashes=frozenset(str(e["spec_hash"]) for e in snapshot.experiments),
            blind_test_ids=self.blind_test_ids,
        )
        decision = evaluate_proposal(prop, ctx)
        if not decision.allowed:
            self.last_rejection = decision
            return None
        self.last_rejection = None
        return prop.to_planned_step(snapshot, round_no=snapshot.budget_usage.rounds_count + 1)


__all__ = [
    "GovernedPlanner",
    "PolicyContext",
    "PolicyDecision",
    "StopDecision",
    "check_stop_conditions",
    "evaluate_proposal",
]
