"""Core data contracts and deterministic spec hashing for OpenScience Campaign."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator


def canonical_json(data: Any) -> str:
    """Serialize data to deterministic canonical JSON (sorted keys, compact, UTF-8)."""
    return json.dumps(
        data,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def sha256_canonical(data: Any) -> str:
    """Compute SHA-256 hex digest over canonical JSON serialization."""
    return hashlib.sha256(canonical_json(data).encode("utf-8")).hexdigest()


def validate_relative_path(path_str: str, project_root: Path | None = None) -> str:
    """Validate that a path is relative, normalized, and does not escape project_root."""
    if not path_str or not path_str.strip():
        raise ValueError("Path must be non-empty")
    if "\x00" in path_str:
        raise ValueError("Path must not contain NUL bytes")
    posix = PurePosixPath(path_str)
    if posix.is_absolute() or Path(path_str).is_absolute():
        raise ValueError(f"Path must be relative to project root: {path_str!r}")
    if ".." in posix.parts:
        raise ValueError(f"Path must not contain parent traversal ('..'): {path_str!r}")

    if project_root is not None:
        root_resolved = project_root.resolve()
        candidate = (root_resolved / path_str).resolve()
        try:
            candidate.relative_to(root_resolved)
        except ValueError as exc:
            raise ValueError(
                f"Path escapes project root via symlink or traversal: {path_str!r}"
            ) from exc

    return path_str


class ComputeConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    backend: str = Field(default="fake", min_length=1)
    max_concurrent: int = Field(default=1, ge=1)
    cluster: str | None = None


class BudgetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_attempts: int = Field(ge=1)
    max_gpu_seconds: int = Field(ge=0)
    max_model_calls: int = Field(default=0, ge=0)
    max_rounds: int = Field(ge=1)
    max_agent_runs: int | None = Field(default=None, ge=0)


class CampaignSpec(BaseModel):
    """Top-level campaign configuration (Plan Section 4.1)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: int = Field(default=1, ge=1)
    project_id: str = Field(min_length=1)
    protocol: str = Field(min_length=1)
    dataset_manifest: str = Field(min_length=1)
    skills: list[str] = Field(default_factory=list)
    compute: ComputeConfig = Field(default_factory=ComputeConfig)
    budget: BudgetConfig
    approval: Literal["each_new_spec", "auto", "manual"] = "each_new_spec"
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("protocol", "dataset_manifest")
    @classmethod
    def _check_relative_path(cls, value: str) -> str:
        return validate_relative_path(value)

    def canonical_payload(self) -> dict[str, Any]:
        return self.model_dump(mode="json", exclude={"metadata"})

    def spec_hash(self) -> str:
        return sha256_canonical(self.canonical_payload())

    @classmethod
    def from_yaml(cls, path: str | Path) -> CampaignSpec:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Expected mapping in campaign spec YAML: {path}")
        return cls.model_validate(raw)


class ExperimentSpec(BaseModel):
    """Immutable experiment specification with deterministic SHA-256 identity (Plan Section 4.1).

    Excludes timestamps (`created_at`), path aliases (`path_aliases`), and descriptive
    text (`description`) from `spec_hash()`.
    """

    model_config = ConfigDict(extra="forbid")

    protocol_hash: str = Field(min_length=1)
    dataset_manifest_hash: str = Field(min_length=1)
    split_hash: str = Field(min_length=1)
    method: str = Field(min_length=1)
    method_version: str = Field(min_length=1)
    params: dict[str, Any] = Field(default_factory=dict)
    seed: int
    code_snapshot_hash: str = Field(min_length=1)
    env_lock_hash: str = Field(min_length=1)
    output_contract: dict[str, Any] = Field(default_factory=dict)
    validator_version: str = Field(min_length=1)
    replicate_id: str | None = None

    # Non-identity metadata excluded from spec_hash()
    description: str | None = None
    created_at: int | None = None
    path_aliases: dict[str, str] = Field(default_factory=dict)

    def canonical_payload(self) -> dict[str, Any]:
        return self.model_dump(
            mode="json",
            exclude={"description", "created_at", "path_aliases"},
        )

    def spec_hash(self) -> str:
        return sha256_canonical(self.canonical_payload())


ReceiptStatus = Literal[
    "pending",
    "accepted",
    "running",
    "completed",
    "failed",
    "interrupted",
    "cancelled",
    "unknown",
    "submission_conflict",
    "needs_human",
]


class RunReceipt(BaseModel):
    """Normalized execution receipt returned by compute or OpenScience adapters."""

    model_config = ConfigDict(extra="forbid")

    schema_version: int = Field(default=1, ge=1)
    action_id: str = Field(min_length=1)
    backend: str = Field(min_length=1)
    status: ReceiptStatus
    remote_id: str | None = None
    cluster: str | None = None
    job_id: str | None = None
    request_id: str | None = None
    run_id: str | None = None
    session_id: str | None = None
    submitted_at: int | None = None
    exit_code: int | None = None
    gpu_seconds_actual: int | None = Field(default=None, ge=0)
    model_calls_actual: int | None = Field(default=None, ge=0)
    message: str | None = None
    raw: dict[str, Any] = Field(default_factory=dict)


class ArtifactFile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str = Field(min_length=1)
    bytes: int = Field(ge=0)
    sha256: str = Field(min_length=1)
    role: str = "output"

    @field_validator("path")
    @classmethod
    def _check_relative_path(cls, value: str) -> str:
        return validate_relative_path(value)


class ResultManifest(BaseModel):
    """Verifiable artifact and provenance manifest for a completed attempt (Plan Section 6)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: int = Field(default=1, ge=1)
    attempt_id: str = Field(min_length=1)
    spec_hash: str = Field(min_length=1)
    input_hash: str = Field(min_length=1)
    code_summary: dict[str, Any] = Field(default_factory=dict)
    env_summary: dict[str, Any] = Field(default_factory=dict)
    files: list[ArtifactFile] = Field(default_factory=list)
    coordinate_system: str | None = None
    metrics_path: str | None = None
    extra: dict[str, Any] = Field(default_factory=dict)

    @field_validator("metrics_path")
    @classmethod
    def _check_metrics_path(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_relative_path(value)

    def manifest_hash(self) -> str:
        return sha256_canonical(self.model_dump(mode="json"))


EvidenceRelation = Literal["supports", "contradicts", "inconclusive"]


class Review(BaseModel):
    """Independent review record linking an artifact to a claim (Plan Section 6)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: int = Field(default=1, ge=1)
    claim_id: str = Field(min_length=1)
    artifact_id: str = Field(min_length=1)
    relation: EvidenceRelation
    summary: str = Field(min_length=1)
    counterexamples: list[str] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)
    reviewer: str = "system"
    is_candidate: bool = True
    created_at: int | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


def export_json_schemas() -> dict[str, dict[str, Any]]:
    """Return JSON Schemas for all top-level campaign contracts."""
    return {
        "CampaignSpec": CampaignSpec.model_json_schema(),
        "ExperimentSpec": ExperimentSpec.model_json_schema(),
        "RunReceipt": RunReceipt.model_json_schema(),
        "ResultManifest": ResultManifest.model_json_schema(),
        "Review": Review.model_json_schema(),
    }


__all__ = [
    "ArtifactFile",
    "BudgetConfig",
    "CampaignSpec",
    "ComputeConfig",
    "EvidenceRelation",
    "ExperimentSpec",
    "ReceiptStatus",
    "ResultManifest",
    "Review",
    "RunReceipt",
    "canonical_json",
    "export_json_schemas",
    "sha256_canonical",
    "validate_relative_path",
]
