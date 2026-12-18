"""Independent evidence Reviewer interface and deterministic rule-based implementation (Plan Section 6)."""

from __future__ import annotations

import math
import time
from typing import Any, Literal, Protocol

from campaign.contracts import EvidenceRelation, Review


class Reviewer(Protocol):
    """Independent reviewer inspecting protocol, provenance, and metrics before claims."""

    def review(
        self,
        *,
        claim_id: str,
        artifact_id: str,
        protocol: dict[str, Any],
        metrics: dict[str, Any],
        verified: bool,
        proposal_summary: str | None = None,
    ) -> Review:
        ...


class RuleBasedReviewer:
    """Deterministic reviewer enforcing evidence-first evaluation (Plan Section 6).

    Inspects verification status, primary metric finiteness, sample coverage,
    baseline comparison, counterexamples, and limitations before producing a
    candidate `Review` (`is_candidate=True`).
    """

    def __init__(
        self,
        *,
        primary_metric: str = "mae",
        direction: Literal["lower_is_better", "higher_is_better"] = "lower_is_better",
        min_improvement: float = 0.0,
        reviewer_name: str = "rule-based-reviewer",
    ) -> None:
        self.primary_metric = primary_metric
        self.direction = direction
        self.min_improvement = min_improvement
        self.reviewer_name = reviewer_name

    def review(
        self,
        *,
        claim_id: str,
        artifact_id: str,
        protocol: dict[str, Any],
        metrics: dict[str, Any],
        verified: bool,
        proposal_summary: str | None = None,
    ) -> Review:
        now = int(time.time())
        counterexamples: list[str] = []
        limitations: list[str] = []

        # 1. Unverified artifacts can never support or contradict a claim
        if not verified:
            limitations.append("Artifact failed or has not completed independent verification")
            return Review(
                claim_id=claim_id,
                artifact_id=artifact_id,
                relation="inconclusive",
                summary="Artifact is not verified; cannot upgrade scientific conclusion.",
                counterexamples=counterexamples,
                limitations=limitations,
                reviewer=self.reviewer_name,
                is_candidate=True,
                created_at=now,
                metadata={"verified": False, "primary_metric": self.primary_metric},
            )

        # 2. Check sample size & single-sample caveats from protocol/metrics
        n_samples = metrics.get("n_samples")
        if n_samples is not None and int(n_samples) <= 0:
            limitations.append("Effective sample size is zero")
            return Review(
                claim_id=claim_id,
                artifact_id=artifact_id,
                relation="inconclusive",
                summary="No valid evaluation samples present in metrics.",
                counterexamples=counterexamples,
                limitations=limitations,
                reviewer=self.reviewer_name,
                is_candidate=True,
                created_at=now,
                metadata={"n_samples": n_samples},
            )

        if protocol.get("n_embryos") == 1 or metrics.get("n_embryos") == 1:
            limitations.append("Single-embryo evaluation; results are in-sample only")

        # 3. Inspect primary metric & baseline value
        val = metrics.get(self.primary_metric)
        baseline = metrics.get(f"baseline_{self.primary_metric}", protocol.get("baseline_value"))
        if val is None or baseline is None:
            limitations.append(f"Missing primary metric ({self.primary_metric}) or baseline value")
            return Review(
                claim_id=claim_id,
                artifact_id=artifact_id,
                relation="inconclusive",
                summary=f"Missing {self.primary_metric} or baseline for paired comparison.",
                counterexamples=counterexamples,
                limitations=limitations,
                reviewer=self.reviewer_name,
                is_candidate=True,
                created_at=now,
            )

        val_f = float(val)
        base_f = float(baseline)
        if not (math.isfinite(val_f) and math.isfinite(base_f)):
            limitations.append("Non-finite primary metric or baseline value")
            return Review(
                claim_id=claim_id,
                artifact_id=artifact_id,
                relation="inconclusive",
                summary="Primary metric or baseline is NaN/Inf.",
                counterexamples=counterexamples,
                limitations=limitations,
                reviewer=self.reviewer_name,
                is_candidate=True,
                created_at=now,
            )

        # 4. Collect per-slice / per-group counterexamples if present
        per_slice = metrics.get("per_slice", {})
        if isinstance(per_slice, dict):
            for slice_id, s_vals in per_slice.items():
                if not isinstance(s_vals, dict):
                    continue
                sv = s_vals.get(self.primary_metric)
                sb = s_vals.get(f"baseline_{self.primary_metric}")
                if sv is None or sb is None:
                    continue
                if self.direction == "lower_is_better" and float(sv) > float(sb):
                    counterexamples.append(
                        f"Slice {slice_id}: {self.primary_metric}={sv} worse than baseline={sb}"
                    )
                elif self.direction == "higher_is_better" and float(sv) < float(sb):
                    counterexamples.append(
                        f"Slice {slice_id}: {self.primary_metric}={sv} worse than baseline={sb}"
                    )

        # 5. Determine candidate evidence relation
        if self.direction == "lower_is_better":
            gain = base_f - val_f
        else:
            gain = val_f - base_f

        relation: EvidenceRelation
        if gain > self.min_improvement:
            relation = "supports"
            summary = (
                f"Verified {self.primary_metric}={val_f:.6g} improved over "
                f"baseline={base_f:.6g} (gain={gain:.6g})."
            )
        elif gain < -self.min_improvement:
            relation = "contradicts"
            summary = (
                f"Verified {self.primary_metric}={val_f:.6g} degraded relative to "
                f"baseline={base_f:.6g} (gain={gain:.6g})."
            )
        else:
            relation = "inconclusive"
            summary = (
                f"Verified {self.primary_metric}={val_f:.6g} within tie margin of "
                f"baseline={base_f:.6g} (gain={gain:.6g})."
            )

        return Review(
            claim_id=claim_id,
            artifact_id=artifact_id,
            relation=relation,
            summary=summary,
            counterexamples=counterexamples,
            limitations=limitations,
            reviewer=self.reviewer_name,
            is_candidate=True,
            created_at=now,
            metadata={
                "primary_metric": self.primary_metric,
                "value": val_f,
                "baseline": base_f,
                "gain": gain,
                "proposal_summary_present": proposal_summary is not None,
            },
        )


__all__ = ["Reviewer", "RuleBasedReviewer"]
