"""Remote Slurm submission wrapper (Plan Section 5.3).

Guarantees:
1. Exclusive marker creation (`O_CREAT | O_EXCL`) per attempt directory.
2. Re-entry seeing an existing marker NEVER re-submits; reads existing receipt.json or returns unknown.
3. Submits via `sbatch --parsable` through an injectable runner (no real network calls in tests).
4. Atomically writes `receipt.json` via temp file + `os.replace`.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

Runner = Callable[[list[str], int], tuple[int, str]]


@dataclass
class SubmitResult:
    attempt_id: str
    status: str  # submitted | unknown | failed
    job_id: str | None = None
    cluster: str | None = None
    reentered: bool = False
    marker_path: str | None = None
    receipt_path: str | None = None
    message: str = ""
    raw: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempt_id": self.attempt_id,
            "status": self.status,
            "job_id": self.job_id,
            "cluster": self.cluster,
            "reentered": self.reentered,
            "marker_path": self.marker_path,
            "receipt_path": self.receipt_path,
            "message": self.message,
            "raw": self.raw,
        }


def parse_parsable_output(stdout: str, default_cluster: str | None = None) -> tuple[str, str | None]:
    """Parse `sbatch --parsable` stdout (`<job_id>` or `<job_id>;<cluster>`)."""
    line = stdout.strip().splitlines()[0].strip() if stdout.strip() else ""
    if not line:
        raise ValueError("Empty sbatch --parsable output")
    if ";" in line:
        job_id, cluster = line.split(";", 1)
        job_id = job_id.strip()
        cluster = cluster.strip() or default_cluster
    else:
        job_id, cluster = line, default_cluster
    if not job_id or not job_id.isdigit():
        raise ValueError(f"Unexpected non-numeric Slurm job_id in --parsable output: {line!r}")
    return job_id, cluster


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def _validate_no_array_or_het(extra_args: list[str]) -> None:
    forbidden = ("--array", "-a", "--het-group", ":")
    for arg in extra_args:
        for flag in forbidden:
            if arg == flag or arg.startswith(f"{flag}="):
                raise ValueError(f"Array and heterogeneous Slurm jobs are disabled in v1: {arg!r}")


def submit_attempt(
    attempt_dir: str | Path,
    *,
    attempt_id: str,
    script: str,
    job_name: str,
    script_hash: str,
    runner: Runner,
    cluster: str | None = None,
    gpus: int = 0,
    walltime_seconds: int = 0,
    extra_sbatch_args: list[str] | None = None,
    timeout: int = 30,
    now: int | None = None,
) -> SubmitResult:
    """Execute guarded single-submit wrapper for an attempt directory."""
    extra = list(extra_sbatch_args or [])
    _validate_no_array_or_het(extra)

    root = Path(attempt_dir)
    root.mkdir(parents=True, exist_ok=True)
    marker_path = root / "marker.json"
    # The script that runs must be the one that was approved; checked before the marker so a mismatch sends nothing.
    if script_hash and not marker_path.exists():
        try:
            actual = hashlib.sha256(Path(script).read_bytes()).hexdigest()
        except OSError as exc:
            return SubmitResult(attempt_id=attempt_id, status="failed", message=f"script unreadable: {exc}")
        if actual != script_hash:
            return SubmitResult(attempt_id=attempt_id, status="failed",
                                message=f"script sha256 {actual} != approved {script_hash}", raw={"actual": actual})
    receipt_path = root / "receipt.json"
    ts = int(time.time()) if now is None else now

    intent = {
        "attempt_id": attempt_id,
        "job_name": job_name,
        "script": script,
        "script_hash": script_hash,
        "cluster": cluster,
        "gpus": gpus,
        "walltime_seconds": walltime_seconds,
        "created_at": ts,
    }

    # 1. Exclusive marker creation (O_CREAT | O_EXCL)
    try:
        fd = os.open(str(marker_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        # Re-entry: NEVER re-submit; read existing receipt if present, else unknown
        if receipt_path.exists():
            data = json.loads(receipt_path.read_text(encoding="utf-8"))
            return SubmitResult(
                attempt_id=attempt_id,
                status=str(data.get("status", "submitted")),
                job_id=data.get("job_id"),
                cluster=data.get("cluster"),
                reentered=True,
                marker_path=str(marker_path),
                receipt_path=str(receipt_path),
                message="Re-entered existing attempt; returned recorded receipt without re-submitting",
                raw=data,
            )
        return SubmitResult(
            attempt_id=attempt_id,
            status="unknown",
            reentered=True,
            marker_path=str(marker_path),
            receipt_path=str(receipt_path),
            message="Marker exists without receipt.json; manual or queue reconciliation required",
            raw={"marker_exists": True},
        )

    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(intent, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
    except Exception:
        raise

    # 2. Submit via sbatch --parsable
    # Command-line flags override #SBATCH lines in the script, so the job cannot ask for more than was reserved.
    limits = [f"--gres=gpu:{gpus}" if gpus > 0 else "--gres=none"] + (
        [f"--time={max(1, -(-walltime_seconds // 60))}"] if walltime_seconds > 0 else [])
    argv = ["sbatch", "--parsable", f"--job-name={job_name}", *limits, *extra, script]
    rc, stdout = runner(argv, timeout)
    if rc != 0:
        receipt_data = {
            "attempt_id": attempt_id,
            "status": "unknown",
            "job_id": None,
            "cluster": cluster,
            "script_hash": script_hash,
            "job_name": job_name,
            "submitted_at": ts,
            "rc": rc,
            "stdout": stdout,
        }
        return SubmitResult(
            attempt_id=attempt_id,
            status="unknown",
            cluster=cluster,
            reentered=False,
            marker_path=str(marker_path),
            receipt_path=str(receipt_path),
            message=f"sbatch returned non-zero exit code {rc}; status marked unknown",
            raw=receipt_data,
        )

    try:
        job_id, parsed_cluster = parse_parsable_output(stdout, default_cluster=cluster)
    except ValueError as exc:
        return SubmitResult(
            attempt_id=attempt_id,
            status="unknown",
            cluster=cluster,
            reentered=False,
            marker_path=str(marker_path),
            receipt_path=str(receipt_path),
            message=f"Could not parse sbatch --parsable output: {exc}",
            raw={"rc": rc, "stdout": stdout},
        )

    # 3. Atomic write of receipt.json
    receipt_data = {
        "attempt_id": attempt_id,
        "status": "submitted",
        "job_id": job_id,
        "cluster": parsed_cluster,
        "script_hash": script_hash,
        "job_name": job_name,
        "gpus": gpus,
        "walltime_seconds": walltime_seconds,
        "submitted_at": ts,
    }
    _atomic_write_json(receipt_path, receipt_data)

    return SubmitResult(
        attempt_id=attempt_id,
        status="submitted",
        job_id=job_id,
        cluster=parsed_cluster,
        reentered=False,
        marker_path=str(marker_path),
        receipt_path=str(receipt_path),
        message="Submitted via sbatch --parsable and atomically persisted receipt.json",
        raw=receipt_data,
    )


def _subprocess_runner(argv: list[str], timeout: int) -> tuple[int, str]:
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, "timeout"
    return p.returncode, p.stdout if p.returncode == 0 else p.stdout + p.stderr


if __name__ == "__main__":  # run on the login node: `python3 -c <this file> '<json kwargs>'`, prints the SubmitResult
    kw = json.loads(sys.argv[1])
    print(json.dumps(submit_attempt(kw.pop("attempt_dir"), runner=_subprocess_runner, **kw).to_dict()))


__all__ = [
    "Runner",
    "SubmitResult",
    "parse_parsable_output",
    "submit_attempt",
]
