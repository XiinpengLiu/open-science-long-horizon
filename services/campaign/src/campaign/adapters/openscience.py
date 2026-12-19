"""OpenScience CLI adapter (plan 5.2). argv only, never shell. A lost reply is never 'not submitted':
callers re-query by the same request_id.

Shapes checked against the source (packages/open-science/cli.mjs, src/shared/task-api.ts):
- `run --json` without --wait and `run status --request-id` print a TaskSubmission receipt on stdout:
  {requestId, status: pending|accepted|failed|interrupted, runId?, error?}.
- `run status <runId> --json` prints a TaskRun: {id, status: running|completed|failed|cancelled, attention?,
  execution?, failureCode?}.
- Errors go to stderr as {"error": {"code", ...}, "exitCode"}; e.g. code submission_conflict.
- A missing receipt is not a reason to resubmit (agent-capabilities.mjs get_submission), so it stays unknown."""
from __future__ import annotations
import json, subprocess
from dataclasses import dataclass, field
from typing import Callable

Runner = Callable[[list[str], int], tuple[int, str]]  # (argv, timeout_s) -> (rc, stdout)

def _subprocess_runner(argv: list[str], timeout: int) -> tuple[int, str]:
    p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout if p.stdout.strip() else p.stderr  # --json errors are printed on stderr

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
    return Receipt(request_id, st if st in _STATES else "unknown", d.get("runId") or d.get("run_id"), d)

_RUN_STATES = {"running", "completed", "failed", "cancelled"}  # TaskRunStatus

def normalize_run(run_id: str, out: str) -> str:
    """TaskRun -> completed|failed|cancelled|running|needs_human|unknown."""
    try:
        d = json.loads(out)
    except (ValueError, TypeError):
        return "unknown"
    if not isinstance(d, dict) or "error" in d:
        return "unknown"
    st = str(d.get("status", ""))
    # a plan approval, question or Notebook stop waits for a person; polling would wait forever
    if st == "running" and (d.get("attention") or (d.get("execution") or {}).get("status") == "waiting_for_user"):
        return "needs_human"
    return st if st in _RUN_STATES else "unknown"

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
