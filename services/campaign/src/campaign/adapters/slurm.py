"""Compute backends (plan 5.3). FakeBackend is idempotent per attempt; Slurm reconcile binds only a single trusted match."""
from __future__ import annotations
from dataclasses import dataclass, field

@dataclass
class JobInfo:
    job_id: str | None
    state: str  # submitted|running|completed|failed|unknown
    exit_code: int | None = None

class FakeBackend:
    """In-memory scheduler. submit(attempt_id) twice returns the same job: the no-duplicate-submit property."""
    def __init__(self):
        self.jobs: dict[str, JobInfo] = {}
        self.submit_count = 0

    def submit(self, attempt_id: str, script_hash: str) -> JobInfo:
        if attempt_id not in self.jobs:
            self.submit_count += 1
            self.jobs[attempt_id] = JobInfo(f"fake-{self.submit_count}", "submitted")
        return self.jobs[attempt_id]

    def status(self, attempt_id: str) -> JobInfo:
        return self.jobs.get(attempt_id, JobInfo(None, "unknown"))

    def finish(self, attempt_id: str, exit_code: int = 0):  # test helper
        j = self.jobs[attempt_id]
        j.state, j.exit_code = ("completed" if exit_code == 0 else "failed"), exit_code

def sbatch_argv(script: str, job_name: str) -> list[str]:
    return ["sbatch", "--parsable", f"--job-name={job_name}", script]

def reconcile(matches: list[JobInfo]) -> JobInfo:
    """Exactly one trusted match binds; empty or many stays unknown (never resubmit)."""
    return matches[0] if len(matches) == 1 else JobInfo(None, "unknown")


# ---------------------------------------------------------------------------
# PR4 extensions: budget reservation/settlement, squeue/sacct parsing,
# SSH-injectable SlurmAdapter, and verified-only cancellation (Plan 5.3).
# ---------------------------------------------------------------------------
import json
import shlex
from pathlib import Path
from typing import Any, Callable

from campaign.contracts import RunReceipt
from campaign.remote.submit import SubmitResult, submit_attempt

Runner = Callable[[list[str], int], tuple[int, str]]

_SLURM_STATE_MAP: dict[str, str] = {
    "PENDING": "submitted",
    "PD": "submitted",
    "CONFIGURING": "submitted",
    "RUNNING": "running",
    "R": "running",
    "COMPLETING": "running",
    "COMPLETED": "completed",
    "CD": "completed",
    "FAILED": "failed",
    "F": "failed",
    "TIMEOUT": "failed",
    "TO": "failed",
    "OUT_OF_MEMORY": "failed",
    "OOM": "failed",
    "NODE_FAIL": "failed",
    "CANCELLED": "cancelled",
    "CA": "cancelled",
    "PREEMPTED": "failed",
}


def estimate_gpu_seconds(gpus: int, walltime_seconds: int) -> int:
    """Reserve budget as GPU count * walltime ceiling (Plan 5.3)."""
    if gpus < 0 or walltime_seconds < 0:
        raise ValueError("gpus and walltime_seconds must be non-negative")
    return int(gpus) * int(walltime_seconds)


def settle_gpu_seconds(
    reserved_gpu_seconds: int,
    actual_gpu_seconds: int | None,
) -> tuple[int, bool]:
    """Settle GPU budget on terminal state; conservatively charge full reservation if missing."""
    if reserved_gpu_seconds < 0:
        raise ValueError("reserved_gpu_seconds must be non-negative")
    if actual_gpu_seconds is None:
        return reserved_gpu_seconds, True
    if actual_gpu_seconds < 0:
        raise ValueError("actual_gpu_seconds must be non-negative")
    return actual_gpu_seconds, False


def _is_allocation_row(raw_job_id: str) -> bool:
    """Filter out `.batch`, `.extern`, and step sub-rows (`12345.0`, `12345.batch`)."""
    token = raw_job_id.strip()
    return bool(token) and "." not in token and "_" not in token


def _parse_exit_code(raw: str) -> int | None:
    token = raw.strip()
    if not token:
        return None
    head = token.split(":", 1)[0]
    return int(head) if head.isdigit() else None


def _parse_slurm_elapsed_seconds(raw: str) -> int | None:
    """Parse Slurm elapsed formats: MM:SS, HH:MM:SS, or D-HH:MM:SS."""
    token = raw.strip()
    if not token:
        return None
    days = 0
    if "-" in token:
        d_part, token = token.split("-", 1)
        if not d_part.isdigit():
            return None
        days = int(d_part)
    parts = token.split(":")
    if not all(p.isdigit() for p in parts):
        return None
    if len(parts) == 2:
        hours, mins, secs = 0, int(parts[0]), int(parts[1])
    elif len(parts) == 3:
        hours, mins, secs = int(parts[0]), int(parts[1]), int(parts[2])
    else:
        return None
    return days * 86400 + hours * 3600 + mins * 60 + secs


def parse_squeue_output(stdout: str) -> list[JobInfo]:
    """Parse `squeue -h -o '%i|%T|%j'` lines into allocation-level JobInfo matches."""
    matches: list[JobInfo] = []
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split("|")
        if len(parts) < 2:
            continue
        raw_id, raw_state = parts[0].strip(), parts[1].strip().upper()
        if not _is_allocation_row(raw_id):
            continue
        mapped = _SLURM_STATE_MAP.get(raw_state.split()[0], "unknown")
        matches.append(JobInfo(job_id=raw_id, state=mapped, exit_code=None))
    return matches


def parse_sacct_output(stdout: str) -> list[tuple[JobInfo, int | None]]:
    """Parse `sacct -n -P -o JobID,State,ExitCode,Elapsed` lines (allocation rows only).

    Returns list of `(JobInfo, elapsed_seconds)`.
    """
    results: list[tuple[JobInfo, int | None]] = []
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split("|")
        if len(parts) < 4:
            continue
        raw_id, raw_state, raw_exit, raw_elapsed = (p.strip() for p in parts[:4])
        if not _is_allocation_row(raw_id):
            continue
        state_key = raw_state.upper().split()[0]
        mapped = _SLURM_STATE_MAP.get(state_key, "unknown")
        exit_code = _parse_exit_code(raw_exit)
        elapsed = _parse_slurm_elapsed_seconds(raw_elapsed)
        results.append((JobInfo(job_id=raw_id, state=mapped, exit_code=exit_code), elapsed))
    return results


class SlurmAdapter:
    """Controllable Slurm adapter using an injectable runner (no direct network calls)."""

    name: str = "slurm"

    def __init__(
        self,
        *,
        cluster: str,
        user: str,
        runner: Runner,
        ssh_host: str | None = None,
        timeout: int = 30,
    ) -> None:
        self.cluster = cluster
        self.user = user
        self.runner = runner
        self.ssh_host = ssh_host
        self.timeout = timeout

    def _wrap_argv(self, remote_argv: list[str]) -> list[str]:
        if self.ssh_host:
            # ssh joins its arguments into one remote shell string; quote each so spec values cannot inject commands
            return ["ssh", "-o", "BatchMode=yes", self.ssh_host, shlex.join(remote_argv)]
        return remote_argv

    def submit_local_wrapper(
        self,
        attempt_dir: str | Path,
        *,
        action_id: str,
        attempt_id: str,
        script: str,
        job_name: str,
        script_hash: str,
        gpus: int = 0,
        walltime_seconds: int = 0,
        extra_sbatch_args: list[str] | None = None,
    ) -> RunReceipt:
        """Run the guarded remote/submit.py wrapper and normalize to RunReceipt.

        With ssh_host the wrapper itself runs on the login node (attempt_dir is a cluster path), so marker.json and
        receipt.json survive the controller dying; without it, it runs here."""
        if self.ssh_host:
            res = self._submit_remote(attempt_dir, attempt_id=attempt_id, script=script, job_name=job_name,
                                      script_hash=script_hash, gpus=gpus, walltime_seconds=walltime_seconds,
                                      extra_sbatch_args=extra_sbatch_args)
        else:
            res = submit_attempt(
            attempt_dir,
            attempt_id=attempt_id,
            script=script,
            job_name=job_name,
            script_hash=script_hash,
            runner=self.runner,
            cluster=self.cluster,
            gpus=gpus,
            walltime_seconds=walltime_seconds,
            extra_sbatch_args=extra_sbatch_args,
            timeout=self.timeout,
            )
        receipt_status = {"submitted": "pending", "failed": "failed"}.get(res.status, "unknown")
        return RunReceipt(
            action_id=action_id,
            backend=self.name,
            status=receipt_status,  # type: ignore[arg-type]
            remote_id=f"{res.cluster or self.cluster}:{res.job_id}" if res.job_id else None,
            cluster=res.cluster or self.cluster,
            job_id=res.job_id,
            message=res.message,
            raw=res.to_dict(),
        )

    def _submit_remote(self, attempt_dir: str | Path, *, attempt_id: str, **kw: Any) -> SubmitResult:
        import campaign.remote.submit as remote_submit
        args = json.dumps({"attempt_dir": str(attempt_dir), "attempt_id": attempt_id, "cluster": self.cluster,
                           "timeout": self.timeout, **kw})
        rc, out = self.runner(self._wrap_argv(["python3", "-c", Path(remote_submit.__file__).read_text(), args]),
                              self.timeout + 30)
        try:
            d = json.loads(out.strip().splitlines()[-1]) if rc == 0 else None
        except (ValueError, IndexError):
            d = None
        if not isinstance(d, dict):  # the remote marker may exist; reconcile by job name, never resubmit
            return SubmitResult(attempt_id=attempt_id, status="unknown", message=f"remote wrapper rc={rc}: {out[-500:]}",
                                raw={"rc": rc})
        return SubmitResult(**{k: d.get(k) for k in ("attempt_id", "status", "job_id", "cluster", "marker_path",
                                                       "receipt_path")}, reentered=bool(d.get("reentered")),
                            message=str(d.get("message", "")), raw=d.get("raw") or {})

    def query_status(
        self,
        *,
        action_id: str,
        job_id: str | None = None,
        job_name: str | None = None,
        gpus: int = 0,
        reserved_gpu_seconds: int = 0,
    ) -> RunReceipt:
        """Read-only reconciliation via squeue + sacct; binds only a single trusted match."""
        # 1. Query squeue first
        squeue_cmd = ["squeue", "-h", "-u", self.user, "-M", self.cluster, "-o", "%i|%T|%j"]
        if job_id:
            squeue_cmd.extend(["-j", job_id])
        elif job_name:
            squeue_cmd.extend(["-n", job_name])
        rc_q, out_q = self.runner(self._wrap_argv(squeue_cmd), self.timeout)
        if rc_q == 0:
            q_matches = parse_squeue_output(out_q)
            if len(q_matches) == 1:
                m = q_matches[0]
                return RunReceipt(
                    action_id=action_id,
                    backend=self.name,
                    status="running" if m.state == "running" else "pending",
                    remote_id=f"{self.cluster}:{m.job_id}",
                    cluster=self.cluster,
                    job_id=m.job_id,
                    message="Reconciled active job from squeue",
                    raw={"source": "squeue", "state": m.state},
                )
            if len(q_matches) > 1:
                return RunReceipt(
                    action_id=action_id,
                    backend=self.name,
                    status="unknown",
                    cluster=self.cluster,
                    message=f"Ambiguous squeue matches ({len(q_matches)}); staying unknown",
                    raw={"source": "squeue", "match_count": len(q_matches)},
                )

        # 2. Query sacct for historical/terminal status
        sacct_cmd = [
            "sacct",
            "-n",
            "-P",
            "-u",
            self.user,
            "-M",
            self.cluster,
            "-o",
            "JobID,State,ExitCode,Elapsed",
        ]
        if job_id:
            sacct_cmd.extend(["-j", job_id])
        elif job_name:
            sacct_cmd.extend(["--name", job_name])
        rc_a, out_a = self.runner(self._wrap_argv(sacct_cmd), self.timeout)
        if rc_a != 0:
            return RunReceipt(
                action_id=action_id,
                backend=self.name,
                status="unknown",
                cluster=self.cluster,
                job_id=job_id,
                message="sacct query failed; staying unknown without re-submitting",
                raw={"source": "sacct", "rc": rc_a},
            )

        parsed = parse_sacct_output(out_a)
        bound = reconcile([item[0] for item in parsed])
        if bound.state == "unknown" or bound.job_id is None:
            return RunReceipt(
                action_id=action_id,
                backend=self.name,
                status="unknown",
                cluster=self.cluster,
                job_id=job_id,
                message=f"sacct returned {len(parsed)} allocation match(es); staying unknown",
                raw={"source": "sacct", "match_count": len(parsed)},
            )

        elapsed = parsed[0][1]
        actual_gpu = (gpus * elapsed) if (elapsed is not None and gpus >= 0) else None
        settled_gpu, conservative = settle_gpu_seconds(reserved_gpu_seconds, actual_gpu)
        status_map = {
            "submitted": "pending",
            "running": "running",
            "completed": "completed",
            "failed": "failed",
            "cancelled": "cancelled",
        }
        return RunReceipt(
            action_id=action_id,
            backend=self.name,
            status=status_map.get(bound.state, "unknown"),  # type: ignore[arg-type]
            remote_id=f"{self.cluster}:{bound.job_id}",
            cluster=self.cluster,
            job_id=bound.job_id,
            exit_code=bound.exit_code,
            gpu_seconds_actual=settled_gpu if bound.state in {"completed", "failed", "cancelled"} else None,
            message="Reconciled job from sacct",
            raw={
                "source": "sacct",
                "elapsed_seconds": elapsed,
                "conservative_fallback": conservative,
            },
        )

    def cancel_verified_job(
        self,
        *,
        action_id: str,
        job_id: str | None,
        verified_job: bool,
        gpus: int = 0,
        reserved_gpu_seconds: int = 0,
    ) -> RunReceipt:
        """Cancel ONLY an explicitly verified Slurm job, then query terminal state."""
        if not verified_job or not job_id:
            raise ValueError("Refusing to cancel unverified or missing Slurm job_id")
        cmd = ["scancel", "-M", self.cluster, job_id]
        rc, out = self.runner(self._wrap_argv(cmd), self.timeout)
        if rc != 0:
            return RunReceipt(
                action_id=action_id,
                backend=self.name,
                status="unknown",
                cluster=self.cluster,
                job_id=job_id,
                message=f"scancel failed with rc={rc}; status unknown",
                raw={"source": "scancel", "rc": rc, "stdout": out},
            )
        # Query terminal status after scancel before settling budget
        return self.query_status(
            action_id=action_id,
            job_id=job_id,
            gpus=gpus,
            reserved_gpu_seconds=reserved_gpu_seconds,
        )



def _subprocess_runner_for_slurm(argv: list[str], timeout: int) -> tuple[int, str]:
    import subprocess
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, ""  # treated as a failed query / unknown submit, never as "not submitted"
    return p.returncode, p.stdout
