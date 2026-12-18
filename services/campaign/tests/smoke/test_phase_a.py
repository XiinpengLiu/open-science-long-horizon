"""Phase A fixes from the external review: planner->backend params, resource binding, verify identity,
unknown->submitted recovery, remote-side Slurm receipt. Smoke level only; no cluster, no model."""
import hashlib
import json
import os
import shlex
import subprocess
import sys

import pytest

from campaign.adapters.slurm import SlurmAdapter
from campaign.backends import SlurmBackend, default_planner
from campaign.contracts import RunReceipt
from campaign.engine import tick
from campaign.remote.submit import submit_attempt
from campaign.verify import verify_attempt

from test_review_fixes import _approve, _store


def _slurm_spec(s, tmp_path, **params):
    script = tmp_path / "job.sh"; script.write_text("#!/bin/sh\n#SBATCH --gres=gpu:8\necho hi\n")
    p = {"script": str(script), "script_sha256": hashlib.sha256(script.read_bytes()).hexdigest(),
         "gpus": 1, "walltime_seconds": 3600, **params}
    spec = s.get_campaign_state("c1").spec
    return spec.model_copy(update={
        "compute": spec.compute.model_copy(update={"backend": "slurm", "cluster": "c", "user": "u",
                                                   "attempts_root": str(tmp_path / "att")}),
        "metadata": {"experiments": [{"name": "baseline", "method": "linear", "params": p}]}})


def test_unknown_to_submitted_after_lost_reply(tmp_path):
    s = _store(tmp_path)
    aid = _approve(s, 1000)
    s.claim_pending_once(aid, now=1001)
    s.record_receipt_once(aid, RunReceipt(action_id=aid, backend="slurm", status="unknown"))
    s.record_receipt_once(aid, RunReceipt(action_id=aid, backend="slurm", status="pending", job_id="7"))
    assert s.get_action(aid)["state"] == "submitted"


def test_real_backend_needs_configured_experiments(tmp_path):
    s = _store(tmp_path)
    spec = _slurm_spec(s, tmp_path)
    snap = s.get_campaign_state("c1")
    snap_bad = _replace_spec(snap, spec.model_copy(update={"metadata": {}}))
    with pytest.raises(ValueError, match="metadata.experiments"):
        default_planner(snap_bad)
    exps = [{"method": "m", "params": {"script": "x.sh"}}]
    with pytest.raises(ValueError, match="script_sha256"):
        default_planner(_replace_spec(snap, spec.model_copy(update={"metadata": {"experiments": exps}})))


def _replace_spec(snap, spec):
    import dataclasses
    return dataclasses.replace(snap, spec=spec) if dataclasses.is_dataclass(snap) else snap.model_copy(update={"spec": spec})


def test_reservation_matches_sbatch_limits(tmp_path):
    s = _store(tmp_path, max_gpu_seconds=10_000)
    spec = _slurm_spec(s, tmp_path)
    calls = []
    def runner(argv, t):
        calls.append(argv); return 0, "123;c\n"
    backend = SlurmBackend(SlurmAdapter(cluster="c", user="u", runner=runner), tmp_path / "att")
    real = s.get_campaign_state
    s.get_campaign_state = lambda cid: _replace_spec(real(cid), spec)
    planner = default_planner(s.get_campaign_state("c1"))
    r = tick(s, "c1", backend=backend, planner=planner, now=1000)
    s.record_approval("c1", action_id=r.action_id, scope_hash=r.scope_hash, actor="t", expires_at=9999,
                      expected_revision=s.get_campaign("c1")["revision"], event_key="a", now=1000)
    tick(s, "c1", backend=backend, planner=planner, now=1001)
    sbatch = next(a for a in calls if a[0] == "sbatch")
    assert "--gres=gpu:1" in sbatch and "--time=60" in sbatch  # overrides the script's #SBATCH --gres=gpu:8
    res = s.get_campaign_state("c1").reservations
    assert res[0]["gpu_seconds"] == 3600


def test_script_hash_mismatch_sends_nothing(tmp_path):
    script = tmp_path / "job.sh"; script.write_text("echo changed\n")
    called = []
    r = submit_attempt(tmp_path / "a1", attempt_id="a1", script=str(script), job_name="j", script_hash="0" * 64,
                       runner=lambda a, t: called.append(a) or (0, "1"))
    assert r.status == "failed" and not called and not (tmp_path / "a1" / "marker.json").exists()


def test_remote_wrapper_runs_on_login_node(tmp_path):
    """Emulate `ssh login <cmd>` by running the quoted command locally with a fake sbatch on PATH."""
    bindir = tmp_path / "bin"; bindir.mkdir()
    (bindir / "sbatch").write_text("#!/bin/sh\necho '42;c'\n"); (bindir / "sbatch").chmod(0o755)
    def runner(argv, t):
        assert argv[:3] == ["ssh", "-o", "BatchMode=yes"]
        cmd = shlex.split(argv[-1]); cmd[0] = sys.executable
        p = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}"})
        return p.returncode, p.stdout + p.stderr
    script = tmp_path / "job.sh"; script.write_text("echo hi\n")
    r = SlurmAdapter(cluster="c", user="u", runner=runner, ssh_host="login").submit_local_wrapper(
        tmp_path / "att" / "a1", action_id="x", attempt_id="a1", script=str(script), job_name="oslh-a1",
        script_hash=hashlib.sha256(script.read_bytes()).hexdigest(), gpus=1, walltime_seconds=60)
    assert r.status == "pending" and r.job_id == "42"
    assert json.loads((tmp_path / "att" / "a1" / "receipt.json").read_text())["job_id"] == "42"


def test_verify_rejects_manifest_of_another_attempt(tmp_path):
    (tmp_path / "m.json").write_text("{}")
    f = {"path": "m.json", "bytes": 2, "sha256": hashlib.sha256(b"{}").hexdigest()}
    m = {"attempt_id": "A", "spec_hash": "h", "files": [f]}
    assert verify_attempt(tmp_path, m, attempt_id="A", spec_hash="h") == []
    assert verify_attempt(tmp_path, m, attempt_id="B", spec_hash="h")
    assert verify_attempt(tmp_path, m, attempt_id="A", spec_hash="other")
    assert any("validation" in x for x in verify_attempt(tmp_path, m, attempt_id="A", spec_hash="h", validator="tessera"))
