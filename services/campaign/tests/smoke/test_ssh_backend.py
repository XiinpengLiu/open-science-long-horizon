"""ssh backend with real local processes (no ssh_host): dispatch, controller restart, reconcile, fetch, verify."""
import hashlib
import json
import os
import subprocess
import time
from pathlib import Path

from campaign.backends import ShellBackend, build_backend, default_planner
from campaign.contracts import CampaignSpec
from campaign.engine import tick
from campaign.remote import run as remote_run
from campaign.store import CampaignStore

EX = Path(__file__).parents[2] / "examples"
TASK = EX / "artificial_task.sh"


def _campaign(tmp_path, **env):
    db = tmp_path / "c.sqlite"
    s = CampaignStore(db); s.init_db()
    spec = CampaignSpec.from_yaml(EX / "tessera.yaml")
    params = {"script": str(TASK), "script_sha256": hashlib.sha256(TASK.read_bytes()).hexdigest(),
              "walltime_seconds": 60, "env": {"TASK_SLEEP": "1", **env}}
    spec = spec.model_copy(update={
        "compute": spec.compute.model_copy(update={"backend": "ssh", "attempts_root": str(tmp_path / "att")}),
        "metadata": {"experiments": [{"name": "artificial", "method": "artificial", "params": params}]}})
    s.create_campaign(spec, campaign_id="c1")
    return db


def _tick(db, now):
    s = CampaignStore(db)  # fresh objects every time: the controller may have died in between
    snap = s.get_campaign_state("c1")
    return s, tick(s, "c1", backend=build_backend(snap), planner=default_planner(snap), now=now)


def _run_to_terminal(db, want, limit=20):
    s, r = _tick(db, 1000)
    s.record_approval("c1", action_id=r.action_id, scope_hash=r.scope_hash, actor="t", expires_at=2**40,
                      expected_revision=s.get_campaign("c1")["revision"], event_key="a", now=1000)
    _tick(db, 1001)
    for i in range(limit):
        s = CampaignStore(db)
        st = s.get_action(r.action_id)["state"]
        if st in want:
            return s, r.action_id, st
        time.sleep(0.5)
        _tick(db, 1002 + i)
    return s, r.action_id, s.get_action(r.action_id)["state"]


def test_artificial_task_end_to_end(tmp_path):
    db = _campaign(tmp_path)
    s, aid, st = _run_to_terminal(db, {"completed", "failed", "needs_human"})
    assert st == "completed"
    att = s.get_campaign_state("c1").attempts[0]["id"]
    dest = tmp_path / "fetched"
    p = subprocess.run(["campaign", "fetch", "c1", "--attempt", att, "--dest", str(dest), "--db", str(db)],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    p = subprocess.run(["campaign", "verify", "c1", "--attempt", att, "--manifest", str(dest / "manifest.json"),
                        "--root", str(dest), "--db", str(db), "--json"], capture_output=True, text=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert CampaignStore(db).get_campaign_state("c1").attempts[0]["state"] == "verified"


def test_failing_task_is_failed_with_exit_code(tmp_path):
    db = _campaign(tmp_path, TASK_FAIL="1")
    s, aid, st = _run_to_terminal(db, {"completed", "failed", "needs_human"})
    assert st == "failed"
    assert json.loads(s.get_action(aid)["result_json"])["exit_code"] == 3


def test_restart_never_starts_twice(tmp_path):
    d = str(tmp_path / "a1")
    h = hashlib.sha256(TASK.read_bytes()).hexdigest()
    env = {"TASK_SLEEP": "30"}
    first = remote_run.start(d, attempt_id="a1", script=str(TASK), script_hash=h, walltime_seconds=60, env=env)
    again = remote_run.start(d, attempt_id="a1", script=str(TASK), script_hash=h, walltime_seconds=60, env=env)
    assert again["reentered"] and again["pid"] == first["pid"]
    time.sleep(1.5)
    assert remote_run.status(d)["status"] == "running"
    assert remote_run.cancel(d)["status"] == "cancelled"
    time.sleep(1)
    pgid = int((tmp_path / "a1" / "task_pgid").read_text())
    assert subprocess.run(["pgrep", "-g", str(pgid)], capture_output=True).returncode == 1  # 1 = nothing matched


def test_dead_supervisor_needs_human(tmp_path):
    d = tmp_path / "a1"; d.mkdir()
    (d / "marker.json").write_text("{}")
    (d / "receipt.json").write_text(json.dumps({"started_at": 1}))
    (d / "heartbeat").write_text("1")
    assert remote_run.status(str(d))["status"] == "needs_human"
