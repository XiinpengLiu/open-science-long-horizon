"""Minimal smoke tests for PR1 + PR2 (import, init, tick once, event_key idempotency)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

import campaign
from campaign import cli, contracts, engine, store, worker

runner = CliRunner()
EXAMPLE_SPEC = Path(__file__).resolve().parents[1] / "examples" / "tessera.yaml"


def test_imports_and_spec_hash() -> None:
    assert campaign.__version__ == "0.1.0"
    spec_a = contracts.ExperimentSpec(
        protocol_hash="p1",
        dataset_manifest_hash="d1",
        split_hash="s1",
        method="tessera",
        method_version="1.0",
        params={"k": 3, "lr": 0.01},
        seed=42,
        code_snapshot_hash="c1",
        env_lock_hash="e1",
        output_contract={"metrics": "metrics.json"},
        validator_version="1.0",
        description="first run",
        created_at=1000,
        path_aliases={"root": "/tmp/a"},
    )
    spec_b = contracts.ExperimentSpec(
        protocol_hash="p1",
        dataset_manifest_hash="d1",
        split_hash="s1",
        method="tessera",
        method_version="1.0",
        params={"lr": 0.01, "k": 3},
        seed=42,
        code_snapshot_hash="c1",
        env_lock_hash="e1",
        output_contract={"metrics": "metrics.json"},
        validator_version="1.0",
        description="renamed description",
        created_at=2000,
        path_aliases={"root": "/tmp/b"},
    )
    assert spec_a.spec_hash() == spec_b.spec_hash()


def test_init_tick_and_event_idempotency(tmp_path: Path) -> None:
    db_path = tmp_path / "campaign.sqlite"
    s = store.CampaignStore(db_path)
    assert s.init_db() == 1
    assert s.schema_version() == 1

    spec = contracts.CampaignSpec.from_yaml(EXAMPLE_SPEC)
    camp = s.create_campaign(spec, campaign_id="camp_smoke")
    assert camp["state"] == "active"
    assert camp["revision"] == 0

    # Tick once -> plans round 1 and stops at awaiting_approval (approval=each_new_spec)
    res1 = engine.tick(s, "camp_smoke", backend=engine.FakeBackend())
    assert res1.phase == "awaiting_approval"
    assert res1.action_id is not None
    assert res1.scope_hash is not None

    # Duplicate event_key idempotency on store.transition
    cur = s.get_campaign("camp_smoke")
    t1 = s.transition(
        int(cur["revision"]),
        "evt-pause-1",
        store.TransitionChange(
            campaign_id="camp_smoke",
            kind="campaign_paused",
            new_campaign_state="paused",
        ),
    )
    t2 = s.transition(
        int(cur["revision"]),
        "evt-pause-1",
        store.TransitionChange(
            campaign_id="camp_smoke",
            kind="campaign_paused",
            new_campaign_state="paused",
        ),
    )
    assert t1.applied is True
    assert t1.idempotent is False
    assert t2.applied is False
    assert t2.idempotent is True
    assert t2.event_seq == t1.event_seq
    assert t2.revision == t1.revision


def test_cli_init_tick_approve_and_worker_lock(tmp_path: Path) -> None:
    db_path = tmp_path / "cli.sqlite"

    r_doc = runner.invoke(cli.app, ["doctor", "--db", str(db_path), "--json"])
    assert r_doc.exit_code == 0
    assert json.loads(r_doc.stdout)["ok"] is True

    r_init = runner.invoke(
        cli.app,
        ["init", "--spec", str(EXAMPLE_SPEC), "--db", str(db_path), "--campaign-id", "c1", "--json"],
    )
    assert r_init.exit_code == 0
    assert json.loads(r_init.stdout)["campaign"]["id"] == "c1"

    r_tick = runner.invoke(cli.app, ["tick", "c1", "--once", "--db", str(db_path), "--json"])
    assert r_tick.exit_code == 0
    tick_data = json.loads(r_tick.stdout)["tick"]
    assert tick_data["phase"] == "awaiting_approval"

    r_app = runner.invoke(
        cli.app,
        [
            "approve",
            "c1",
            "--action",
            tick_data["action_id"],
            "--scope-hash",
            tick_data["scope_hash"],
            "--db",
            str(db_path),
            "--json",
        ],
    )
    assert r_app.exit_code == 0

    r_tick2 = runner.invoke(cli.app, ["tick", "c1", "--once", "--db", str(db_path), "--json"])
    assert r_tick2.exit_code == 0
    assert json.loads(r_tick2.stdout)["tick"]["phase"] == "dispatched"

    lock_path = tmp_path / "worker.lock"
    with worker.WorkerLock(lock_path):
        with pytest.raises(worker.WorkerLockError):
            with worker.WorkerLock(lock_path):
                pass
