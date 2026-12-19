"""Engine ComputeBackend implementations over the OpenScience CLI and Slurm adapters, chosen by spec.compute.backend.

dispatch() is only called by the single claim winner; reconcile() only queries and never resubmits."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
from typing import Any

from campaign.adapters.openscience import OpenScienceAdapter
from campaign.adapters.slurm import SlurmAdapter, _subprocess_runner_for_slurm
from campaign.contracts import RunReceipt, validate_relative_path
from campaign.engine import FakeBackend
from campaign.store import CampaignSnapshot

_RECEIPT_TO_RUN = {"pending": "pending", "accepted": "accepted", "failed": "failed",
                   "interrupted": "interrupted", "conflict": "submission_conflict", "unknown": "unknown"}


def _experiment_params(action: dict[str, Any], snap: CampaignSnapshot) -> dict[str, Any]:
    att = next((a for a in snap.attempts if a["id"] == action.get("attempt")), None)
    exp = next((e for e in snap.experiments if att and e["id"] == att["experiment"]), None)
    return json.loads(exp["spec_json"]).get("params", {}) if exp else {}


def _compute(snap: CampaignSnapshot) -> dict[str, Any]:
    return snap.spec.compute.model_dump()  # extra keys (project, project_root, ssh_host...) are allowed by the model


class OpenScienceBackend:
    name = "openscience"

    def __init__(self, adapter: OpenScienceAdapter | None = None):
        self.adapter = adapter or OpenScienceAdapter()

    def dispatch(self, action: dict[str, Any], snap: CampaignSnapshot) -> RunReceipt:
        c, params, rid = _compute(snap), _experiment_params(action, snap), str(action["id"])
        try:
            root = Path(c["project_root"]).resolve()
            prompt = root / validate_relative_path(str(params["prompt_file"]), root)
            prompt_sha = hashlib.sha256(prompt.read_bytes()).hexdigest()
            project = str(c["project"])
        except (KeyError, OSError, ValueError) as exc:  # nothing was sent, so this is a plain failure, not unknown
            return RunReceipt(action_id=rid, backend=self.name, status="failed", message=f"bad config: {exc}")
        r = self.adapter.submit(rid, project, str(prompt), list(snap.spec.skills))
        return RunReceipt(action_id=rid, backend=self.name, status=_RECEIPT_TO_RUN[r.state],  # type: ignore[arg-type]
                          remote_id=rid, request_id=rid, run_id=r.run_id,
                          raw={"receipt": r.raw, "prompt_sha256": prompt_sha})

    def reconcile(self, action: dict[str, Any], snap: CampaignSnapshot) -> RunReceipt | None:
        rid = str(action["id"])
        prev = json.loads(action["result_json"]) if action.get("result_json") else {}
        run_id = prev.get("run_id")
        if not run_id:  # still only a receipt: query it by the same request id, never resubmit
            r = self.adapter.status(rid)
            if r.state != "accepted" or not r.run_id:
                return RunReceipt(action_id=rid, backend=self.name, status=_RECEIPT_TO_RUN[r.state],  # type: ignore[arg-type]
                                  remote_id=rid, request_id=rid, raw=r.raw)
            run_id = r.run_id
        st = self.adapter.run_status(run_id)
        return RunReceipt(action_id=rid, backend=self.name, remote_id=rid, request_id=rid, run_id=run_id,
                          status=st)  # type: ignore[arg-type]


class SlurmBackend:
    """With compute.ssh_host, remote/submit.py runs on the login node and attempts_root is a cluster path, so the
    marker and receipt live on the cluster; without ssh_host it runs locally (controller on the login node)."""
    name = "slurm"

    def __init__(self, adapter: SlurmAdapter, attempts_root: str | Path):
        self.adapter, self.root = adapter, Path(attempts_root)

    def dispatch(self, action: dict[str, Any], snap: CampaignSnapshot) -> RunReceipt:
        p, aid, act_id = _experiment_params(action, snap), str(action["attempt"]), str(action["id"])
        problems = slurm_param_problems(p)
        gpus, wall = int(p.get("gpus", 0)), int(p.get("walltime_seconds", 0))
        reserved = int(next((r for r in snap.reservations if r["action"] == act_id), {}).get("gpu_seconds", 0))
        if gpus * wall > reserved:  # the sbatch limits are what the cluster will actually allow; never exceed the hold
            problems.append(f"job asks {gpus}x{wall}s GPU but only {reserved} GPU-seconds were reserved")
        if problems:  # nothing was sent
            return RunReceipt(action_id=act_id, backend=self.name, status="failed",
                              message="bad config: " + "; ".join(problems))
        return self.adapter.submit_local_wrapper(
            self.root / aid, action_id=act_id, attempt_id=aid, script=str(p["script"]),
            job_name=f"oslh-{aid}", script_hash=str(p["script_sha256"]), gpus=gpus, walltime_seconds=wall)

    def reconcile(self, action: dict[str, Any], snap: CampaignSnapshot) -> RunReceipt | None:
        p = _experiment_params(action, snap)
        att = next((a for a in snap.attempts if a["id"] == action.get("attempt")), {})
        res = next((r for r in snap.reservations if r["action"] == action["id"]), {})
        # with a recorded job id query it; otherwise fall back to the unique per-attempt job name
        return self.adapter.query_status(action_id=str(action["id"]), job_id=att.get("job_id"),
                                         job_name=f"oslh-{action.get('attempt')}", gpus=int(p.get("gpus", 0)),
                                         reserved_gpu_seconds=int(res.get("gpu_seconds", 0)))


class ShellBackend:
    """Scheduler-less host (compute.backend: ssh). remote/run.py runs on the host (or here without ssh_host):
    marker, receipt, heartbeat and exit code live in attempts_root/<attempt> there. Walltime is enforced by the
    supervisor, so gpus x walltime_seconds bounds the reservation as with Slurm."""
    name = "ssh"

    def __init__(self, attempts_root: str, ssh_host: str | None = None, runner=_subprocess_runner_for_slurm,
                 timeout: int = 60):
        self.root, self.ssh_host, self.runner, self.timeout = attempts_root.rstrip("/"), ssh_host, runner, timeout

    def _call(self, **kw: Any) -> dict[str, Any]:
        import shlex
        import sys
        import campaign.remote.run as remote_run
        argv = ["python3" if self.ssh_host else sys.executable, "-c", Path(remote_run.__file__).read_text(),
                json.dumps(kw)]
        if self.ssh_host:
            argv = ["ssh", "-o", "BatchMode=yes", self.ssh_host, shlex.join(argv)]
        rc, out = self.runner(argv, self.timeout)
        try:
            d = json.loads(out.strip().splitlines()[-1]) if rc == 0 else None
        except (ValueError, IndexError):
            d = None
        return d if isinstance(d, dict) else {"status": "unknown", "message": f"rc={rc}: {out[-500:]}"}

    def attempt_dir(self, attempt_id: str) -> str:
        return f"{self.root}/{attempt_id}"

    def dispatch(self, action: dict[str, Any], snap: CampaignSnapshot) -> RunReceipt:
        p, aid, act_id = _experiment_params(action, snap), str(action["attempt"]), str(action["id"])
        problems = slurm_param_problems(p)
        gpus, wall = int(p.get("gpus", 0)), int(p.get("walltime_seconds", 0))
        reserved = int(next((r for r in snap.reservations if r["action"] == act_id), {}).get("gpu_seconds", 0))
        if gpus * wall > reserved:
            problems.append(f"job asks {gpus}x{wall}s GPU but only {reserved} GPU-seconds were reserved")
        if problems:
            return RunReceipt(action_id=act_id, backend=self.name, status="failed",
                              message="bad config: " + "; ".join(problems))
        att = next(a for a in snap.attempts if a["id"] == aid)
        exp = next(e for e in snap.experiments if e["id"] == att["experiment"])
        env = {**{str(k): str(v) for k, v in p.get("env", {}).items()}, "OSLH_SPEC_HASH": str(exp["spec_hash"]),
               "CUDA_VISIBLE_DEVICES": str(p.get("cuda_visible_devices", "")) if gpus else ""}
        d = self._call(op="start", attempt_dir=self.attempt_dir(aid), attempt_id=aid, script=str(p["script"]),
                       script_hash=str(p["script_sha256"]), walltime_seconds=wall, env=env,
                       workdir=p.get("workdir"))
        st = {"submitted": "pending"}.get(d.get("status"), d.get("status", "unknown"))
        return RunReceipt(action_id=act_id, backend=self.name, status=st, remote_id=self.attempt_dir(aid),  # type: ignore[arg-type]
                          job_id=str(d["pid"]) if d.get("pid") else None, message=d.get("message"), raw=d)

    def reconcile(self, action: dict[str, Any], snap: CampaignSnapshot) -> RunReceipt | None:
        aid = str(action.get("attempt"))
        d = self._call(op="status", attempt_dir=self.attempt_dir(aid))
        st = {"submitted": "pending"}.get(d.get("status"), d.get("status", "unknown"))
        return RunReceipt(action_id=str(action["id"]), backend=self.name, status=st,  # type: ignore[arg-type]
                          remote_id=self.attempt_dir(aid), exit_code=d.get("exit_code"), message=d.get("message"),
                          raw=d)

    def fetch(self, attempt_id: str, dest: Path) -> None:
        """Copy the attempt's outputs here so `campaign verify --root` checks local bytes."""
        import shutil
        import subprocess
        src = self.attempt_dir(attempt_id)
        if self.ssh_host:
            dest.mkdir(parents=True, exist_ok=True)
            subprocess.run(["rsync", "-a", "-e", "ssh -o BatchMode=yes", f"{self.ssh_host}:{src}/", f"{dest}/"],
                           check=True, timeout=600)
        else:
            shutil.copytree(src, dest, dirs_exist_ok=True)


def build_backend(snap: CampaignSnapshot):
    c = _compute(snap)
    kind = c.get("backend", "fake")
    if kind == "fake":
        return FakeBackend()
    if kind == "openscience":
        return OpenScienceBackend(OpenScienceAdapter(c.get("binary", "open-science")))
    if kind == "slurm":
        a = SlurmAdapter(cluster=c["cluster"], user=c["user"], ssh_host=c.get("ssh_host"),
                         runner=_subprocess_runner_for_slurm)
        return SlurmBackend(a, c["attempts_root"])
    if kind == "ssh":
        return ShellBackend(c["attempts_root"], c.get("ssh_host"))
    raise ValueError(f"unknown compute.backend {kind!r}")


def slurm_param_problems(p: dict[str, Any]) -> list[str]:
    return [m for ok, m in ((p.get("script"), "params.script missing"),
                            (p.get("script_sha256"), "params.script_sha256 missing (approved script hash)"),
                            (int(p.get("walltime_seconds", 0)) > 0, "params.walltime_seconds must be > 0"))
            if not ok]


def backend_param_problems(kind: str, p: dict[str, Any]) -> list[str]:
    if kind in ("slurm", "ssh"):
        return slurm_param_problems(p)
    if kind == "openscience":
        return [] if p.get("prompt_file") else ["params.prompt_file missing"]
    return []


def default_planner(snap: CampaignSnapshot):
    """Fixed plan behind the deterministic policy gate; the control arm of the plan's comparison.

    Real backends need spec.metadata.experiments (list of {method, params, description?}); each experiment's
    params are checked for what its backend needs before anything is planned."""
    from campaign.planner import FixedPlanPlanner
    from campaign.policy import GovernedPlanner
    kind, exps = _compute(snap).get("backend", "fake"), snap.spec.metadata.get("experiments")
    if kind != "fake":
        if not exps:
            raise ValueError(f"compute.backend={kind} needs spec.metadata.experiments")
        bad = [f"experiments[{i}]: {m}" for i, e in enumerate(exps)
               for m in backend_param_problems(kind, e.get("params", {}))]
        if bad:
            raise ValueError("; ".join(bad))
    pl = snap.spec.metadata.get("planner") or {}
    if pl.get("type") == "deepagents":  # assisted: the agent picks, policy gates, a human approves
        from campaign.planner_deepagents import AgentProposer, chat_model
        if not exps:
            raise ValueError("planner deepagents needs spec.metadata.experiments")
        proposer = AgentProposer(chat_model(str(pl["model"])), exps,
                                 str(snap.spec.metadata.get("primary_metric", "mae")))
        return GovernedPlanner.for_spec(proposer, snap.spec)
    return GovernedPlanner.for_spec(FixedPlanPlanner(experiments=exps), snap.spec)
