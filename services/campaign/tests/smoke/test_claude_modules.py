import hashlib, json
from campaign.adapters.openscience import OpenScienceAdapter
from campaign.adapters.slurm import FakeBackend, JobInfo, reconcile
from campaign.verify import verify_manifest
from campaign.legacy import dry_run

def test_adapter_unknown_on_garbage():
    a = OpenScienceAdapter(runner=lambda argv, t: (0, "not json"))
    assert a.submit("r1", "p", "x.md").state == "unknown"

def test_adapter_accepted_and_argv():
    seen = []
    def run(argv, t): seen.append(argv); return 0, json.dumps({"status": "accepted", "runId": "R"})
    r = OpenScienceAdapter(runner=run).submit("r1", "p", "x.md", ["s"])
    assert r.state == "accepted" and r.run_id == "R" and "--request-id" in seen[0]

def test_fake_backend_no_duplicate():
    b = FakeBackend(); b.submit("a1", "h"); b.submit("a1", "h")
    assert b.submit_count == 1 and reconcile([]).state == "unknown" and reconcile([JobInfo("1","running"),JobInfo("2","running")]).state == "unknown"

def test_verify(tmp_path):
    (tmp_path / "m.csv").write_text("x")
    ok = {"files": [{"path": "m.csv", "bytes": 1, "sha256": hashlib.sha256(b"x").hexdigest()}]}
    assert verify_manifest(tmp_path, ok) == []
    ok["files"][0]["sha256"] = "0"
    assert verify_manifest(tmp_path, ok)

def test_tsv_dry_run(tmp_path):
    p = tmp_path / "e.tsv"; p.write_text("id\tstatus\nA\trunning\nA\tcompleted\n")
    r = dry_run(p); assert r["rows"] == 2 and len(r["conflicts"]) == 1


def test_openscience_shapes_from_source():
    """Shapes from packages/open-science/cli.mjs and src/shared/task-api.ts."""
    from campaign.adapters.openscience import normalize, normalize_run
    err = '{"error":{"code":"submission_conflict","requestId":"r1"},"exitCode":1}'  # stderr
    assert normalize("r1", 1, err).state == "conflict"
    rec = normalize("r1", 0, '{"requestId":"r1","status":"accepted","createdAt":1,"runId":"run_9"}')
    assert (rec.state, rec.run_id) == ("accepted", "run_9")
    assert normalize("r1", 0, '{"requestId":"r1","status":"pending","createdAt":1}').state == "pending"
    assert normalize_run("x", '{"id":"x","status":"completed","artifacts":[]}') == "completed"
    assert normalize_run("x", '{"id":"x","status":"running","attention":{"kind":"plan-approval"}}') == "needs_human"
    assert normalize_run("x", '{"id":"x","status":"running","execution":{"status":"waiting_for_user"}}') == "needs_human"
    assert normalize_run("x", '{"error":{"code":"run_not_found"},"exitCode":4}') == "unknown"
    assert normalize_run("x", '{"id":"x","status":"succeeded"}') == "unknown"  # not a TaskRunStatus
