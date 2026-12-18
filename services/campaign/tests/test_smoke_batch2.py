"""Minimal smoke tests for Batch 2 (PR4 Slurm/remote/close-attempt, PR6 planner/review/policy, PR8 redact/flag/shadow)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from campaign import cli, contracts, engine, planner, policy, redact, review, store
from campaign.adapters import slurm
from campaign.remote import submit as remote_submit

runner = CliRunner()
EXAMPLE_SPEC = Path(__file__).resolve().parents[1] / "examples" / "tessera.yaml"


def test_pr4_remote_submit_and_slurm_adapter(tmp_path: Path) -> None:
    import hashlib
    calls: list[list[str]] = []
    run_sbatch = tmp_path / "run.sbatch"
    run_sbatch.write_text("#!/bin/sh\n")
    h1 = hashlib.sha256(run_sbatch.read_bytes()).hexdigest()

    def fake_runner(argv: list[str], timeout: int) -> tuple[int, str]:
        calls.append(argv)
        if argv[0] == "sbatch":
            return 0, "424242;arrhenius\n"
        if argv[0] == "squeue":
            return 0, ""
        if argv[0] == "sacct":
            return 0, "424242|COMPLETED|0:0|00:05:00\n424242.batch|COMPLETED|0:0|00:05:00\n"
        if argv[0] == "scancel":
            return 0, ""
        return 1, "unexpected"

    # 1. Remote wrapper: exclusive marker + atomic receipt + idempotent re-entry
    attempt_dir = tmp_path / "att_1"
    r1 = remote_submit.submit_attempt(
        attempt_dir,
        attempt_id="att_1",
        script=str(run_sbatch),
        job_name="tessera_att_1",
        script_hash=h1,
        runner=fake_runner,
        gpus=2,
        walltime_seconds=600,
    )
    assert r1.status == "submitted" and r1.job_id == "424242" and r1.cluster == "arrhenius"
    assert (attempt_dir / "marker.json").exists() and (attempt_dir / "receipt.json").exists()

    # Re-entry sees marker and does NOT re-run sbatch
    r2 = remote_submit.submit_attempt(
        attempt_dir,
        attempt_id="att_1",
        script=str(run_sbatch),
        job_name="tessera_att_1",
        script_hash=h1,
        runner=fake_runner,
    )
    assert r2.reentered is True and r2.job_id == "424242"
    assert sum(1 for c in calls if c[0] == "sbatch") == 1

    # 2. Budget reservation & conservative settlement
    reserved = slurm.estimate_gpu_seconds(2, 600)
    assert reserved == 1200
    assert slurm.settle_gpu_seconds(reserved, 600) == (600, False)
    assert slurm.settle_gpu_seconds(reserved, None) == (1200, True)

    # 3. SlurmAdapter query_status (filters .batch) & cancel_verified_job guard
    adapter = slurm.SlurmAdapter(cluster="arrhenius", user="alice", runner=fake_runner)
    q = adapter.query_status(action_id="act_1", job_id="424242", gpus=2, reserved_gpu_seconds=1200)
    assert q.status == "completed" and q.gpu_seconds_actual == 600

    with pytest.raises(ValueError):
        adapter.cancel_verified_job(action_id="act_1", job_id="424242", verified_job=False)
    c = adapter.cancel_verified_job(action_id="act_1", job_id="424242", verified_job=True)
    assert c.job_id == "424242"


def test_pr4_cli_close_attempt(tmp_path: Path) -> None:
    db_path = tmp_path / "close.sqlite"
    s = store.CampaignStore(db_path)
    s.init_db()
    spec = contracts.CampaignSpec.from_yaml(EXAMPLE_SPEC)
    s.create_campaign(spec, campaign_id="c_close")
    exp = s.create_experiment(
        "c_close",
        contracts.ExperimentSpec(
            protocol_hash="p",
            dataset_manifest_hash="d",
            split_hash="s",
            method="m",
            method_version="1",
            seed=1,
            code_snapshot_hash="c",
            env_lock_hash="e",
            validator_version="1",
        ),
    )
    att = s.create_attempt(exp["id"])
    res = runner.invoke(
        cli.app,
        [
            "close-attempt",
            "c_close",
            "--attempt",
            att["id"],
            "--reason",
            "verified not running on cluster",
            "--db",
            str(db_path),
            "--json",
        ],
    )
    assert res.exit_code == 0
    payload = json.loads(res.stdout)
    assert payload["ok"] is True
    assert payload["transition"]["result"]["final_state"] == "cancelled"


def test_pr6_planner_review_policy(tmp_path: Path) -> None:
    db_path = tmp_path / "pr6.sqlite"
    s = store.CampaignStore(db_path)
    s.init_db()
    spec = contracts.CampaignSpec.from_yaml(EXAMPLE_SPEC)
    s.create_campaign(spec, campaign_id="c6")
    snap = s.get_campaign_state("c6")

    fp = planner.FixedPlanPlanner(primary_metric="mae")
    prop = fp.propose(snap, now=1000)
    assert prop is not None and prop.claim_id == "claim_baseline"

    ctx = policy.PolicyContext(
        primary_metric="mae",
        budget_limit=snap.spec.budget,
        budget_usage=snap.budget_usage,
        known_spec_hashes=frozenset(),
        blind_test_ids=frozenset({"blind_slice_99"}),
    )
    assert policy.evaluate_proposal(prop, ctx).allowed is True

    # Policy rejects duplicate, missing evidence, wrong primary metric, blind test
    bad_ctx = policy.PolicyContext(
        primary_metric="rmse",
        budget_limit=snap.spec.budget,
        budget_usage=snap.budget_usage,
        known_spec_hashes=frozenset({prop.spec_hash}),
        blind_test_ids=frozenset({"blind_slice_99"}),
    )
    bad_prop = planner.Proposal(
        claim_id=prop.claim_id,
        gap=prop.gap,
        candidate_spec=prop.candidate_spec,
        expected_information=prop.expected_information,
        resources=planner.ResourceRequest(gpu_seconds=999999),
        stop_conditions=prop.stop_conditions,
        evidence_refs=(),
        primary_metric="mae",
        uses_blind_test=True,
    )
    decision = policy.evaluate_proposal(bad_prop, bad_ctx)
    assert decision.allowed is False
    assert len(decision.reasons) >= 4

    stop = policy.check_stop_conditions(
        has_valid_proposal=True,
        rounds_completed=1,
        max_rounds=2,
        consecutive_no_new_evidence=2,
        approval_expired=False,
    )
    assert stop.should_stop is True

    rev = review.RuleBasedReviewer(primary_metric="mae", direction="lower_is_better")
    r_ok = rev.review(
        claim_id="clm_1",
        artifact_id="art_1",
        protocol={"n_embryos": 1},
        metrics={"mae": 0.12, "baseline_mae": 0.20, "n_samples": 10},
        verified=True,
    )
    assert r_ok.relation == "supports" and r_ok.is_candidate is True
    assert any("Single-embryo" in lim for lim in r_ok.limitations)


def test_pr8_redact_feature_flag_and_shadow_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CAMPAIGN_ENABLED", raising=False)
    monkeypatch.delenv("CAMPAIGN_SHADOW_MODE", raising=False)

    assert redact.is_campaign_enabled() is False
    assert redact.is_campaign_enabled({"CAMPAIGN_ENABLED": "1"}) is True
    assert redact.is_shadow_mode({"CAMPAIGN_SHADOW_MODE": "true"}) is True

    raw = "User alice@example.com ran /Users/alice/secret.py with sk-1234567890abcdef1234"
    masked = redact.redact_text(raw)
    assert "alice@example.com" not in masked
    assert "/Users/alice" not in masked
    assert "sk-1234567890abcdef1234" not in masked

    # Shadow mode tick does NOT reserve or dispatch any action
    db_path = tmp_path / "shadow.sqlite"
    s = store.CampaignStore(db_path)
    s.init_db()
    s.create_campaign(contracts.CampaignSpec.from_yaml(EXAMPLE_SPEC), campaign_id="c_shadow")
    res = engine.tick(s, "c_shadow", shadow=True)
    assert res.phase == "shadow_reconcile_only"
    assert len(s.list_actions("c_shadow")) == 0

    # Worker refuses to start without CAMPAIGN_ENABLED=1 (unless --shadow)
    r_disabled = runner.invoke(cli.app, ["worker", "--once", "--db", str(db_path), "--json"])
    assert r_disabled.exit_code == 5
    r_shadow = runner.invoke(cli.app, ["worker", "--once", "--shadow", "--db", str(db_path), "--json"])
    assert r_shadow.exit_code == 0
