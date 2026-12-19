"""Assisted loop on an ssh host, CLI only; this script stands in for the human approver.
usage: python examples/run_assisted_e2e.py OUT_DIR SHA256_OF_TASK_ON_HOST CAMPAIGN_ID
Needs ANTHROPIC_BASE_URL / ANTHROPIC_API_KEY (and CAMPAIGN_MODEL, default agy-tui/gemini-helium) in the env,
and examples/artificial_task.sh copied to ~/oslh/ on the host named in examples/artificial-ssh.yaml."""
import json, os, subprocess, sys, time, yaml
from pathlib import Path
SP, sha, cid = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
spec = yaml.safe_load(open("examples/artificial-ssh.yaml"))
spec["project_id"] = cid
spec["budget"].update(max_attempts=4, max_rounds=4)
spec["metadata"] = {"primary_metric": "mae", "planner": {"type": "deepagents", "model": os.environ.get("CAMPAIGN_MODEL", "agy-tui/gemini-helium")},
  "experiments": [{"name": "toy", "method": "artificial", "description": "Toy objective: metric mae depends on TASK_X only",
    "tunable": {"TASK_X": "float, any real number"},
    "params": {"script": "~/oslh/artificial_task.sh", "script_sha256": sha, "walltime_seconds": 120,
               "env": {"TASK_SLEEP": "5", "TASK_X": "0"}}}]}
(SP / f"{cid}.yaml").write_text(yaml.safe_dump(spec))
db = str(SP / f"{cid}.sqlite")
env = dict(os.environ, CAMPAIGN_ENABLED="1")
def c(*a):
    r = subprocess.run(["campaign", *a, "--db", db, "--json"], capture_output=True, text=True, env=env)
    try: return r.returncode, json.loads(r.stdout)
    except ValueError: return r.returncode, (r.stdout + r.stderr)[-800:]
from campaign.store import CampaignStore
c("init", "--spec", str(SP / f"{cid}.yaml"), "--campaign-id", cid)
for rnd in range(1, 6):
    t0 = time.time(); rc, out = c("tick", cid)
    t = out.get("tick", {}) if isinstance(out, dict) else {}
    print(f"\n== round {rnd}: plan phase={t.get('phase')} ({time.time()-t0:.0f}s model)",
          {k: out[k] for k in ("planner_error", "policy_rejection", "planner_stop") if isinstance(out, dict) and k in out} or "", "" if rc == 0 else out)
    if t.get("phase") != "awaiting_approval": break
    s = CampaignStore(db); snap = s.get_campaign_state(cid)
    act = s.get_action(t["action_id"]); att = act["attempt"]
    a_row = next(a for a in snap.attempts if a["id"] == att)
    exp = json.loads(next(e for e in snap.experiments if e["id"] == a_row["experiment"])["spec_json"])
    print("   proposal:", exp.get("description"))
    c("approve", cid, "--action", t["action_id"], "--scope-hash", t["scope_hash"])
    for _ in range(40):
        c("tick", cid); st = CampaignStore(db).get_action(t["action_id"])["state"]
        if st in ("completed", "failed", "needs_human"): break
        time.sleep(3)
    dest = SP / f"{cid}_{att}"
    subprocess.run(["campaign", "fetch", cid, "--attempt", att, "--dest", str(dest), "--db", db], capture_output=True, env=env)
    rc, v = c("verify", cid, "--attempt", att, "--manifest", str(dest / "manifest.json"), "--root", str(dest))
    print(f"   action={st} verify_ok={v.get('ok') if isinstance(v, dict) else v} metrics={json.loads((dest/'metrics.json').read_text()) if (dest/'metrics.json').exists() else None}")
