"""OpenScience CLI adapter (plan 5.2). argv only, never shell. A lost reply is never 'not submitted':
callers re-query by the same request_id."""
from __future__ import annotations
import json, subprocess
from dataclasses import dataclass, field
from typing import Callable

Runner = Callable[[list[str], int], tuple[int, str]]  # (argv, timeout_s) -> (rc, stdout)

def _subprocess_runner(argv: list[str], timeout: int) -> tuple[int, str]:
    p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout

@dataclass
class Receipt:
    request_id: str
    state: str  # pending|accepted|failed|interrupted|conflict|unknown
    run_id: str | None = None
    raw: dict = field(default_factory=dict)

_STATES = {"pending", "accepted", "failed", "interrupted"}

def normalize(request_id: str, rc: int, out: str) -> Receipt:
    try:
        d = json.loads(out)
    except (ValueError, TypeError):
        return Receipt(request_id, "unknown")  # corrupt/lost output: reconcile, never resubmit
    code = str(d.get("code") or d.get("error", {}).get("code", "")) if isinstance(d, dict) else ""
    if code == "submission_conflict":
        return Receipt(request_id, "conflict", raw=d)
    st = str(d.get("status", "")) if isinstance(d, dict) else ""
    # shortcut: field names unverified until PR0 contract samples are recorded
    return Receipt(request_id, st if st in _STATES else "unknown", d.get("runId") or d.get("run_id"), d)

_RUN_STATES = {"completed": "completed", "succeeded": "completed", "success": "completed",
               "failed": "failed", "error": "failed", "cancelled": "cancelled", "canceled": "cancelled",
               "running": "running", "queued": "running", "pending": "running", "starting": "running",
               "waiting": "running", "attention": "running"}

def normalize_run(run_id: str, out: str) -> str:
    """Run (not receipt) status -> completed|failed|cancelled|running|unknown."""
    # shortcut: Run status field names are guessed until PR0 records real samples; unknown values stay unknown
    try:
        d = json.loads(out)
    except (ValueError, TypeError):
        return "unknown"
    d = d.get("result", d) if isinstance(d, dict) else {}
    return _RUN_STATES.get(str(d.get("status") or d.get("state") or "").lower(), "unknown")

class OpenScienceAdapter:
    def __init__(self, binary: str = "open-science", runner: Runner = _subprocess_runner):
        self.bin, self.run = binary, runner

    def _call(self, rid: str, args: list[str], timeout: int) -> Receipt:
        try:
            rc, out = self.run([self.bin, *args, "--json"], timeout)
        except subprocess.TimeoutExpired:
            return Receipt(rid, "unknown")
        return normalize(rid, rc, out)

    def submit(self, rid: str, project: str, prompt_file: str, skills: list[str] = (), timeout: int = 60) -> Receipt:
        a = ["run", "--project", project, "--prompt-file", prompt_file, "--request-id", rid]
        for s in skills:
            a += ["--skill", s]
        return self._call(rid, a, timeout)

    def status(self, rid: str, timeout: int = 30) -> Receipt:
        return self._call(rid, ["run", "status", "--request-id", rid], timeout)

    def run_status(self, run_id: str, timeout: int = 30) -> str:
        try:
            _, out = self.run([self.bin, "run", "status", run_id, "--json"], timeout)
        except subprocess.TimeoutExpired:
            return "unknown"
        return normalize_run(run_id, out)

    def wait(self, rid: str, timeout_ms: int = 30000) -> Receipt:
        return self._call(rid, ["run", "wait", "--request-id", rid, "--timeout-ms", str(timeout_ms)], timeout_ms // 1000 + 15)
