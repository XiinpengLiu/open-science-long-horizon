"""Structured scientific proposal schema and deterministic fixed-plan planner (Plan Section 6)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, Sequence

from campaign.contracts import ExperimentSpec, sha256_canonical
from campaign.engine import PlannedStep
from campaign.store import CampaignSnapshot


@dataclass(frozen=True)
class ResourceRequest:
    """Estimated compute/model resource envelope for a proposed experiment."""

    gpu_seconds: int = 0
    model_calls: int = 0
    gpus: int = 0
    walltime_seconds: int = 0

    def effective_gpu_seconds(self) -> int:
        if self.gpu_seconds > 0:
            return self.gpu_seconds
        return max(0, self.gpus * self.walltime_seconds)


@dataclass(frozen=True)
class StopConditions:
    """Explicit stopping criteria attached to a proposal."""

    max_rounds: int | None = None
    min_metric_gain: float | None = None
    no_new_evidence_rounds: int = 2
    notes: tuple[str, ...] = ()


@dataclass(frozen=True)
class Proposal:
    """Structured experiment proposal (Plan Section 6).

    Required fields: claim_id, gap, candidate_spec, expected_information,
    resources, stop_conditions.
    """

    claim_id: str
    gap: str
    candidate_spec: ExperimentSpec
    expected_information: str
    resources: ResourceRequest
    stop_conditions: StopConditions
    evidence_refs: tuple[str, ...] = ()
    primary_metric: str | None = None
    uses_blind_test: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def spec_hash(self) -> str:
        return self.candidate_spec.spec_hash()

    def to_planned_step(
        self,
        snapshot: CampaignSnapshot,
        *,
        round_no: int,
        kind: str = "run_experiment",
    ) -> PlannedStep:
        s_hash = self.spec_hash
        return PlannedStep(
            dedup_key=f"{snapshot.id}:round:{round_no}:{s_hash[:12]}",
            kind=kind,
            payload_hash=s_hash,
            requires_approval=snapshot.spec.approval != "auto",
            gpu_seconds=self.resources.effective_gpu_seconds(),
            model_calls=self.resources.model_calls,
            experiment_spec=self.candidate_spec,
        )


class ProposalPlanner(Protocol):
    """Protocol shared by FixedPlanPlanner and LLM/DeepAgents planners."""

    def propose(self, snapshot: CampaignSnapshot, now: int) -> Proposal | None:
        ...


class FixedPlanPlanner:
    """Deterministic control-group planner executing a fixed sequence of proposals.

    If `proposals` is supplied, yields the next unexecuted proposal whose spec_hash
    is not yet in `snapshot.experiments`. Otherwise synthesizes a deterministic
    baseline schedule up to `budget.max_rounds`.
    """

    def __init__(
        self,
        proposals: Sequence[Proposal] | None = None,
        *,
        default_claim_id: str = "claim_baseline",
        primary_metric: str = "mae",
        experiments: Sequence[dict[str, Any]] | None = None,
    ) -> None:
        self._proposals = list(proposals) if proposals is not None else None
        self._experiments = list(experiments) if experiments else None
        self.default_claim_id = default_claim_id
        self.primary_metric = primary_metric

    def propose(self, snapshot: CampaignSnapshot, now: int) -> Proposal | None:
        budget = snapshot.spec.budget
        if snapshot.budget_usage.rounds_count >= budget.max_rounds:
            return None
        if snapshot.budget_usage.attempts_count >= budget.max_attempts:
            return None

        known_hashes = {str(exp["spec_hash"]) for exp in snapshot.experiments}

        if self._proposals is not None:
            for prop in self._proposals:
                if prop.spec_hash not in known_hashes:
                    return prop
            return None

        if self._experiments is not None:
            for prop in (self._from_config(snapshot, e, now) for e in self._experiments):
                if prop.spec_hash not in known_hashes:
                    return prop
            return None

        round_no = snapshot.budget_usage.rounds_count + 1
        base_hash = snapshot.spec.spec_hash()
        spec = ExperimentSpec(
            protocol_hash=sha256_canonical({"protocol": snapshot.spec.protocol}),
            dataset_manifest_hash=sha256_canonical({"dataset": snapshot.spec.dataset_manifest}),
            split_hash=sha256_canonical({"split": "heldout_val", "round": round_no}),
            method="fixed_baseline",
            method_version="0.1.0",
            params={"round": round_no},
            seed=round_no,
            code_snapshot_hash=base_hash,
            env_lock_hash=base_hash,
            output_contract={"metrics": "metrics.json"},
            validator_version="0.1.0",
            description=f"Fixed plan round {round_no}",
            created_at=now,
        )
        return Proposal(
            claim_id=self.default_claim_id,
            gap=f"Evaluate fixed baseline configuration for round {round_no}",
            candidate_spec=spec,
            expected_information="Establish verified baseline metrics on held-out validation split",
            resources=ResourceRequest(gpu_seconds=0, model_calls=0),
            stop_conditions=StopConditions(max_rounds=budget.max_rounds, no_new_evidence_rounds=2),
            evidence_refs=(f"protocol:{snapshot.spec.protocol}",),
            primary_metric=self.primary_metric,
            uses_blind_test=False,
        )

    def _from_config(self, snapshot: CampaignSnapshot, exp: dict[str, Any], now: int) -> Proposal:
        """One spec.metadata.experiments entry -> Proposal. Resources come from the same params the backend
        submits with (gpus x walltime_seconds), so the reservation and the sbatch limits cannot drift apart."""
        params = dict(exp.get("params", {}))
        base_hash = snapshot.spec.spec_hash()
        spec = ExperimentSpec(
            protocol_hash=sha256_canonical({"protocol": snapshot.spec.protocol}),
            dataset_manifest_hash=sha256_canonical({"dataset": snapshot.spec.dataset_manifest}),
            split_hash=sha256_canonical({"split": exp.get("split", "heldout_val")}),
            method=str(exp["method"]),
            method_version=str(exp.get("method_version", "0.1.0")),
            params=params,
            seed=int(exp.get("seed", 0)),
            code_snapshot_hash=str(params.get("script_sha256") or base_hash),
            env_lock_hash=base_hash,
            output_contract={"metrics": "metrics.json"},
            validator_version="0.1.0",
            description=exp.get("description") or exp.get("name"),
            created_at=now,
        )
        return Proposal(
            claim_id=str(exp.get("claim_id", self.default_claim_id)),
            gap=str(exp.get("gap", f"Run configured experiment {exp.get('name', exp['method'])}")),
            candidate_spec=spec,
            expected_information=str(exp.get("expected_information", "Verified metrics for this configuration")),
            resources=ResourceRequest(gpus=int(params.get("gpus", 0)),
                                      walltime_seconds=int(params.get("walltime_seconds", 0)),
                                      model_calls=int(params.get("model_calls", 0))),
            stop_conditions=StopConditions(max_rounds=snapshot.spec.budget.max_rounds),
            evidence_refs=(f"protocol:{snapshot.spec.protocol}",),
            primary_metric=self.primary_metric,
        )

    def decide_next(self, snapshot: CampaignSnapshot, now: int) -> PlannedStep | None:
        """Engine-compatible Planner adapter method."""
        prop = self.propose(snapshot, now)
        if prop is None:
            return None
        round_no = snapshot.budget_usage.rounds_count + 1
        return prop.to_planned_step(snapshot, round_no=round_no)


__all__ = [
    "FixedPlanPlanner",
    "Proposal",
    "ProposalPlanner",
    "ResourceRequest",
    "StopConditions",
]
