"""Typer CLI for OpenScience Campaign Controller (all commands support --json)."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

import typer

from campaign import __version__
from campaign.contracts import CampaignSpec, sha256_canonical
from campaign.backends import build_backend, default_planner
from campaign.engine import reconcile as engine_reconcile, tick as engine_tick
from campaign.redact import (
    FeatureDisabledError,
    is_campaign_enabled,
    is_shadow_mode,
    require_campaign_enabled,
)
from campaign.store import (
    CampaignStore,
    NotFoundError,
    RevisionConflictError,
    StoreError,
    TransitionChange,
)
from campaign.worker import WorkerLockError, run_worker

app = typer.Typer(help="OpenScience Long-Horizon Campaign Controller CLI", no_args_is_help=True)

DEFAULT_DB_ENV = "CAMPAIGN_DB"
DEFAULT_DB_PATH = "campaign.sqlite"


def _resolve_db(db: Path | None) -> Path:
    if db is not None:
        return db
    return Path(os.environ.get(DEFAULT_DB_ENV, DEFAULT_DB_PATH))


def _emit(payload: dict[str, Any], *, as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        typer.echo(json.dumps(payload, ensure_ascii=False, indent=2))


def _handle_error(exc: Exception, *, as_json: bool, code: int = 1) -> None:
    err = {"ok": False, "error": type(exc).__name__, "message": str(exc)}
    if as_json:
        typer.echo(json.dumps(err, ensure_ascii=False, sort_keys=True))
    else:
        typer.echo(f"Error ({type(exc).__name__}): {exc}", err=True)
    raise typer.Exit(code=code)


@app.command()
def doctor(
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Check runtime environment, SQLite support, and database schema status."""
    db_path = _resolve_db(db)
    store = CampaignStore(db_path)
    db_exists = db_path.exists()
    schema_ver = store.schema_version() if db_exists else 0
    payload = {
        "ok": True,
        "version": __version__,
        "python": sys.version.split()[0],
        "sqlite_version": sqlite3.sqlite_version,
        "db_path": str(db_path),
        "db_exists": db_exists,
        "schema_version": schema_ver,
        "campaign_enabled": is_campaign_enabled(),
        "shadow_mode": is_shadow_mode(),
        "backends": ["fake", "slurm"],
    }
    _emit(payload, as_json=as_json)


@app.command()
def init(
    spec: Path = typer.Option(..., "--spec", exists=True, readable=True, help="Campaign YAML spec"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    campaign_id: str | None = typer.Option(None, "--campaign-id", help="Optional explicit ID"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Initialize database schema (if needed) and create a new campaign from a YAML spec."""
    try:
        campaign_spec = CampaignSpec.from_yaml(spec)
        store = CampaignStore(_resolve_db(db))
        schema_ver = store.init_db()
        camp = store.create_campaign(campaign_spec, campaign_id=campaign_id)
        _emit(
            {
                "ok": True,
                "schema_version": schema_ver,
                "campaign": camp,
                "spec_hash": campaign_spec.spec_hash(),
            },
            as_json=as_json,
        )
    except Exception as exc:
        _handle_error(exc, as_json=as_json)


@app.command()
def status(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Inspect campaign state, budget usage, pending approvals, and in-flight actions."""
    try:
        store = CampaignStore(_resolve_db(db))
        snap = store.get_campaign_state(campaign_id)
        payload = {
            "ok": True,
            "campaign_id": snap.id,
            "project_id": snap.spec.project_id,
            "state": snap.state,
            "revision": snap.revision,
            "next_wake": snap.campaign["next_wake"],
            "budget_limit": snap.spec.budget.model_dump(mode="json"),
            "budget_usage": snap.budget_usage.to_dict(),
            "counts": {
                "experiments": len(snap.experiments),
                "attempts": len(snap.attempts),
                "actions": len(snap.actions),
                "artifacts": len(snap.artifacts),
                "claims": len(snap.claims),
                "evidence": len(snap.evidence),
                "events": snap.event_count,
            },
            "awaiting_approval": [
                {"action_id": a["id"], "kind": a["kind"], "scope_hash": a["payload_hash"]}
                for a in snap.awaiting_approval_actions
            ],
            "uncertain_actions": [
                {"action_id": a["id"], "state": a["state"], "remote_id": a["remote_id"]}
                for a in snap.uncertain_actions
            ],
        }
        _emit(payload, as_json=as_json)
    except NotFoundError as exc:
        _handle_error(exc, as_json=as_json, code=2)
    except Exception as exc:
        _handle_error(exc, as_json=as_json)


@app.command()
def pause(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    expected_revision: int | None = typer.Option(None, "--expected-revision"),
    command_id: str | None = typer.Option(None, "--command-id", help="Idempotency key"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Pause a campaign (blocks new work; in-flight actions continue to reconcile)."""
    try:
        store = CampaignStore(_resolve_db(db))
        camp = store.get_campaign(campaign_id)
        rev = int(camp["revision"]) if expected_revision is None else expected_revision
        ev_key = command_id or f"cmd:pause:{campaign_id}:{uuid.uuid4().hex[:8]}"
        res = store.transition(
            rev,
            ev_key,
            TransitionChange(
                campaign_id=campaign_id,
                kind="campaign_paused",
                body={"previous_state": camp["state"]},
                new_campaign_state="paused",
            ),
        )
        _emit({"ok": True, "transition": res.to_dict()}, as_json=as_json)
    except RevisionConflictError as exc:
        _handle_error(exc, as_json=as_json, code=3)
    except StoreError as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def resume(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    expected_revision: int | None = typer.Option(None, "--expected-revision"),
    command_id: str | None = typer.Option(None, "--command-id", help="Idempotency key"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Resume a paused or frozen campaign."""
    try:
        store = CampaignStore(_resolve_db(db))
        camp = store.get_campaign(campaign_id)
        rev = int(camp["revision"]) if expected_revision is None else expected_revision
        ev_key = command_id or f"cmd:resume:{campaign_id}:{uuid.uuid4().hex[:8]}"
        res = store.transition(
            rev,
            ev_key,
            TransitionChange(
                campaign_id=campaign_id,
                kind="campaign_resumed",
                body={"previous_state": camp["state"]},
                new_campaign_state="active",
                clear_next_wake=True,
            ),
        )
        _emit({"ok": True, "transition": res.to_dict()}, as_json=as_json)
    except RevisionConflictError as exc:
        _handle_error(exc, as_json=as_json, code=3)
    except StoreError as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def approve(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    action: str = typer.Option(..., "--action", help="Action ID to approve or reject"),
    scope_hash: str = typer.Option(..., "--scope-hash", help="Expected action payload_hash"),
    actor: str = typer.Option("researcher", "--actor", help="Approving actor identifier"),
    decision: str = typer.Option("approved", "--decision", help="approved or rejected"),
    ttl: int = typer.Option(86400, "--ttl", help="Approval validity in seconds"),
    expected_revision: int | None = typer.Option(None, "--expected-revision"),
    command_id: str | None = typer.Option(None, "--command-id", help="Idempotency key"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Approve or reject a pending action bound to its scope_hash and TTL."""
    try:
        store = CampaignStore(_resolve_db(db))
        camp = store.get_campaign(campaign_id)
        rev = int(camp["revision"]) if expected_revision is None else expected_revision
        now = int(time.time())
        ev_key = command_id or f"cmd:approve:{action}:{scope_hash}:{decision}"
        res = store.record_approval(
            campaign_id,
            action_id=action,
            scope_hash=scope_hash,
            actor=actor,
            decision=decision,
            expires_at=now + ttl,
            expected_revision=rev,
            event_key=ev_key,
            now=now,
        )
        _emit({"ok": True, "transition": res.to_dict()}, as_json=as_json)
    except RevisionConflictError as exc:
        _handle_error(exc, as_json=as_json, code=3)
    except StoreError as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def export(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    out: Path | None = typer.Option(None, "--out", help="Output JSON file path (atomic write)"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Export full campaign state, artifacts, claims, evidence, and events."""
    try:
        store = CampaignStore(_resolve_db(db))
        data = store.export_campaign(campaign_id)
        if out is not None:
            out.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=".export-", suffix=".tmp", dir=str(out.parent))
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(data, fh, ensure_ascii=False, indent=2, sort_keys=True)
                    fh.write("\n")
                os.replace(tmp_name, out)
            except Exception:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
                raise
            _emit(
                {"ok": True, "campaign_id": campaign_id, "out": str(out), "events": len(data["events"])},
                as_json=as_json,
            )
        else:
            _emit({"ok": True, "export": data}, as_json=as_json)
    except StoreError as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def tick(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    once: bool = typer.Option(True, "--once/--no-once", help="Run a single tick step"),
    shadow: bool = typer.Option(False, "--shadow", help="Read-only reconcile only; never submit"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Advance campaign by one step (reconcile first, then plan/claim/dispatch)."""
    try:
        store = CampaignStore(_resolve_db(db))
        effective_shadow = shadow or is_shadow_mode()
        snap = store.get_campaign_state(campaign_id)
        backend = build_backend(snap)
        if not effective_shadow and backend.name != "fake":
            require_campaign_enabled()  # a real backend submits work; the feature flag gates that
        planner = default_planner(snap)
        res = engine_tick(store, campaign_id, backend=backend, planner=planner, shadow=effective_shadow)
        out = {"ok": True, "once": once, "shadow": effective_shadow, "tick": res.to_dict()}
        if planner.last_rejection is not None:
            out["policy_rejection"] = planner.last_rejection.to_dict()
        if getattr(planner.proposer, "last_error", None):
            out["planner_error"] = planner.proposer.last_error
        if (getattr(planner.proposer, "last_reply", None) or {}).get("stop"):
            out["planner_stop"] = planner.proposer.last_reply["stop"]
        _emit(out, as_json=as_json)
    except FeatureDisabledError as exc:
        _handle_error(exc, as_json=as_json, code=5)
    except (StoreError, ValueError) as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command("close-attempt")
def close_attempt(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    attempt: str = typer.Option(..., "--attempt", help="Attempt ID to close"),
    reason: str = typer.Option(..., "--reason", help="Human-verified reason for closing"),
    actor: str = typer.Option("researcher", "--actor", help="Human actor identifier"),
    state: str = typer.Option("cancelled", "--state", help="Final attempt state: cancelled or failed"),
    expected_revision: int | None = typer.Option(None, "--expected-revision"),
    command_id: str | None = typer.Option(None, "--command-id", help="Idempotency key"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Explicitly close an unknown/in-flight attempt after human verification."""
    try:
        store = CampaignStore(_resolve_db(db))
        res = store.close_attempt(
            campaign_id,
            attempt,
            reason=reason,
            actor=actor,
            final_state=state,
            expected_revision=expected_revision,
            event_key=command_id,
        )
        _emit({"ok": True, "transition": res.to_dict()}, as_json=as_json)
    except RevisionConflictError as exc:
        _handle_error(exc, as_json=as_json, code=3)
    except (StoreError, ValueError) as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def reconcile(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    read_only: bool = typer.Option(True, "--read-only/--no-read-only", help="Query only, never re-dispatch"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Reconcile in-flight or uncertain actions without re-dispatching."""
    try:
        store = CampaignStore(_resolve_db(db))
        backend = build_backend(store.get_campaign_state(campaign_id))
        res = engine_reconcile(store, campaign_id, backend=backend, read_only=read_only)
        _emit({"ok": True, "reconcile": res.to_dict()}, as_json=as_json)
    except StoreError as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def worker(
    project: str | None = typer.Option(None, "--project", help="Filter campaigns by project_id"),
    lock_file: Path | None = typer.Option(None, "--lock-file", help="Explicit worker lock path"),
    once: bool = typer.Option(False, "--once", help="Run a single worker cycle and exit"),
    shadow: bool = typer.Option(False, "--shadow", help="Read-only reconcile only; never submit"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Run single-host file-locked worker loop (requires CAMPAIGN_ENABLED=1 unless --shadow)."""
    try:
        effective_shadow = shadow or is_shadow_mode()
        if not effective_shadow:
            require_campaign_enabled()
        store = CampaignStore(_resolve_db(db))
        results = run_worker(
            store,
            project_id=project,
            lock_path=lock_file,
            backend=None,  # chosen per campaign from its spec
            once=once,
            shadow=effective_shadow,
        )
        _emit({"ok": True, "shadow": effective_shadow, "ticks": results}, as_json=as_json)
    except FeatureDisabledError as exc:
        _handle_error(exc, as_json=as_json, code=5)
    except WorkerLockError as exc:
        _handle_error(exc, as_json=as_json, code=4)
    except StoreError as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def verify(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    attempt: str = typer.Option(..., "--attempt", help="Completed attempt to verify"),
    manifest: Path = typer.Option(..., "--manifest", help="ResultManifest JSON"),
    root: Path = typer.Option(..., "--root", help="Directory the manifest paths are relative to"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
    as_json: bool = typer.Option(False, "--json", help="Emit structured JSON output"),
) -> None:
    """Check a completed attempt's outputs; only a clean check moves it to verified."""
    from campaign.verify import verify_attempt

    try:
        store = CampaignStore(_resolve_db(db))
        m = json.loads(manifest.read_text(encoding="utf-8"))
        snap = store.get_campaign_state(campaign_id)
        att = next((a for a in snap.attempts if a["id"] == attempt), None)
        exp = next((e for e in snap.experiments if att and e["id"] == att["experiment"]), None)
        if exp is None:
            raise KeyError(f"attempt {attempt} not in campaign {campaign_id}")
        if (m.get("attempt_id"), m.get("spec_hash")) != (attempt, exp["spec_hash"]):
            # a manifest for some other run says nothing about this attempt: refuse it, leave the state alone
            _emit({"ok": False, "failures": ["manifest attempt_id/spec_hash do not match this attempt"]},
                  as_json=as_json)
            raise typer.Exit(code=6)
        failures = verify_attempt(root, m, attempt_id=attempt, spec_hash=str(exp["spec_hash"]),
                                  validator=snap.spec.metadata.get("validator"))
        if not failures:
            for f in m["files"]:
                val = {"ok": True, "manifest_sha256": sha256_canonical(m)}
                if Path(f["path"]).name == "metrics.json":  # bytes already hash-checked above
                    val["metrics"] = json.loads((root / f["path"]).read_text(encoding="utf-8"))
                store.record_artifact(attempt, uri=f["path"], sha256=f["sha256"], role=f.get("role", "output"),
                                      validation=val)
        camp = store.get_campaign(campaign_id)
        res = store.transition(
            int(camp["revision"]),
            f"verify:{attempt}:{sha256_canonical(m)}",
            TransitionChange(campaign_id=campaign_id, kind="attempt_verified" if not failures else "attempt_invalid",
                             body={"attempt_id": attempt, "failures": failures}, attempt_id=attempt,
                             new_attempt_state="verified" if not failures else "failed"),
        )
        _emit({"ok": not failures, "failures": failures, "transition": res.to_dict()}, as_json=as_json)
        if failures:
            raise typer.Exit(code=6)
    except RevisionConflictError as exc:
        _handle_error(exc, as_json=as_json, code=3)
    except (StoreError, OSError, ValueError, KeyError) as exc:
        _handle_error(exc, as_json=as_json, code=2)


@app.command()
def fetch(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    attempt: str = typer.Option(..., "--attempt", help="Attempt whose outputs to copy"),
    dest: Path = typer.Option(..., "--dest", help="Local directory; pass it to verify --root"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
) -> None:
    """Copy an attempt's outputs from its compute host (ssh backend) to a local directory."""
    store = CampaignStore(_resolve_db(db))
    backend = build_backend(store.get_campaign_state(campaign_id))
    if not hasattr(backend, "fetch"):
        _handle_error(ValueError(f"backend {backend.name} has no fetch"), as_json=False, code=2)
    backend.fetch(attempt, dest)
    typer.echo(str(dest))


@app.command()
def context(
    campaign_id: str = typer.Argument(..., help="Campaign ID"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
) -> None:
    """Print context.md for a fresh agent session, built only from the campaign database."""
    from campaign.memory import build_context

    conn = sqlite3.connect(str(_resolve_db(db)))
    try:
        typer.echo(build_context(conn, campaign_id), nl=False)
    except KeyError as exc:
        _handle_error(exc, as_json=False, code=2)
    finally:
        conn.close()


@app.command("import-tsv")
def import_tsv(
    tsv: Path = typer.Argument(..., help="Legacy EXPERIMENTS.tsv (never modified)"),
    key_column: str | None = typer.Option(None, "--key-column"),
    dry_run: bool = typer.Option(True, "--dry-run/--no-dry-run", help="Only dry-run is implemented"),
) -> None:
    """Report header, keys, conflicts and status mapping of a legacy TSV."""
    from campaign.legacy import dry_run as legacy_dry_run

    if not dry_run:
        _handle_error(ValueError("only --dry-run is implemented"), as_json=True, code=2)
    _emit(legacy_dry_run(tsv, key_column), as_json=True)


@app.command()
def serve(
    port: int = typer.Option(0, "--port", help="Loopback port (0 picks a free one)"),
    db: Path | None = typer.Option(None, "--db", help="Path to SQLite database"),
) -> None:
    """Serve the loopback desktop API. Prints the port and a fresh bearer token on stdout."""
    import secrets

    from campaign.server import make_server

    token = secrets.token_urlsafe(32)
    srv = make_server(CampaignStore(_resolve_db(db)), token, port)
    typer.echo(json.dumps({"port": srv.server_port, "token": token}))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.shutdown()


__all__ = ["app"]
