"""Scheduler-less remote execution (plain ssh host, e.g. a lab workstation). Runs where the work runs:
`python3 -c <this file> '<json>'` over ssh, or locally without a host. Standard library only, Python >= 3.6 (chenlab has 3.6.9): no __future__ annotations, no X | None.

start:  O_EXCL marker -> script sha256 check -> detached supervisor -> receipt.json. Re-entry never starts twice.
status: reads files only: exit_code -> completed/failed; fresh heartbeat -> running; else needs_human
        (supervisor gone without an exit code, e.g. reboot). Never restarts anything.
cancel: kills the supervisor's process group.
"""
import hashlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Optional

HEARTBEAT_SECONDS = 10
STALE_SECONDS = 120

# Written into the attempt dir and run detached; owns the task process group, enforces walltime, records the exit.
SUPERVISOR = r'''
import json, os, signal, subprocess, sys, time
d, kw = sys.argv[1], json.loads(sys.argv[2])
def put(name, text):
    tmp = os.path.join(d, "." + name + ".tmp")
    with open(tmp, "w") as f:
        f.write(text); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, os.path.join(d, name))
env = dict(os.environ, **kw["env"])
with open(os.path.join(d, "stdout.log"), "ab") as out, open(os.path.join(d, "stderr.log"), "ab") as err:
    p = subprocess.Popen(["bash", kw["script"]], cwd=kw["workdir"], env=env, stdout=out, stderr=err,
                         start_new_session=True)
    put("task_pgid", str(p.pid))
    deadline = time.time() + kw["walltime_seconds"] if kw["walltime_seconds"] > 0 else None
    rc = None
    while rc is None:
        put("heartbeat", str(int(time.time())))
        try:
            rc = p.wait(timeout=%d)
        except subprocess.TimeoutExpired:
            if deadline and time.time() > deadline:
                os.killpg(p.pid, signal.SIGTERM); time.sleep(5)
                try: os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError: pass
                rc = p.wait(); put("timed_out", "1")
put("exit_code", str(rc))
''' % HEARTBEAT_SECONDS


def _put_json(path: Path, payload: dict) -> None:
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    with os.fdopen(fd, "w") as f:
        json.dump(payload, f, sort_keys=True); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


def start(attempt_dir: str, *, attempt_id: str, script: str, script_hash: str, walltime_seconds: int,
          env: Optional[dict] = None, workdir: Optional[str] = None) -> dict:
    d, script = Path(attempt_dir).expanduser(), os.path.expanduser(script)  # args arrive quoted: no shell ~ expansion
    d.mkdir(parents=True, exist_ok=True)
    marker, receipt = d / "marker.json", d / "receipt.json"
    if not marker.exists():  # a mismatch sends nothing and leaves no marker
        try:
            actual = hashlib.sha256(Path(script).read_bytes()).hexdigest()
        except OSError as exc:
            return {"status": "failed", "message": f"script unreadable: {exc}"}
        if actual != script_hash:
            return {"status": "failed", "message": f"script sha256 {actual} != approved {script_hash}"}
    try:
        fd = os.open(str(marker), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        if receipt.exists():
            return {**json.loads(receipt.read_text()), "reentered": True}
        return {"status": "unknown", "reentered": True, "message": "marker without receipt; check by hand"}
    with os.fdopen(fd, "w") as f:
        json.dump({"attempt_id": attempt_id, "script": script, "script_hash": script_hash}, f)
    (d / "supervise.py").write_text(SUPERVISOR)
    kw = {"script": str(Path(script).resolve()), "walltime_seconds": walltime_seconds,
          "workdir": os.path.expanduser(workdir) if workdir else str(d), "env": {**(env or {}), "OSLH_ATTEMPT_ID": attempt_id, "OSLH_OUT": str(d.resolve())}}
    p = subprocess.Popen([sys.executable, str(d / "supervise.py"), str(d), json.dumps(kw)], start_new_session=True,
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    rec = {"attempt_id": attempt_id, "status": "submitted", "pid": p.pid, "started_at": int(time.time()),
           "attempt_dir": str(d.resolve())}
    _put_json(receipt, rec)
    return rec


def status(attempt_dir: str, now: Optional[int] = None) -> dict:
    d, now = Path(attempt_dir).expanduser(), int(time.time()) if now is None else now
    if not (d / "marker.json").exists():
        return {"status": "unknown", "message": "no marker: never started here"}
    if (d / "cancelled").exists():
        return {"status": "cancelled"}
    if (d / "exit_code").exists():
        rc = int((d / "exit_code").read_text())
        return {"status": "completed" if rc == 0 else "failed", "exit_code": rc,
                "timed_out": (d / "timed_out").exists()}
    hb = d / "heartbeat"
    if hb.exists() and now - int(hb.read_text() or 0) < STALE_SECONDS:
        return {"status": "running"}
    if not hb.exists() and (d / "receipt.json").exists() and now - json.loads((d / "receipt.json").read_text())["started_at"] < STALE_SECONDS:
        return {"status": "submitted"}
    return {"status": "needs_human", "message": "supervisor stopped without an exit code (reboot or kill?)"}


def cancel(attempt_dir: str) -> dict:
    d = Path(attempt_dir).expanduser()
    (d / "cancelled").write_text(str(int(time.time())))
    if (d / "task_pgid").exists():  # the supervisor then records the signal exit code itself
        try:
            os.killpg(int((d / "task_pgid").read_text()), signal.SIGTERM)
        except ProcessLookupError:
            pass
    return status(attempt_dir)


if __name__ == "__main__":
    kw = json.loads(sys.argv[1])
    op = kw.pop("op")
    print(json.dumps({"start": start, "status": status, "cancel": cancel}[op](**kw)))
