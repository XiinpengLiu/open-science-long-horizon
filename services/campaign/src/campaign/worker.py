"""Single-host process file lock and polling worker loop for OpenScience Campaign."""

from __future__ import annotations

import fcntl
import os
import random
import time
from pathlib import Path
from typing import Any

from campaign.backends import build_backend, default_planner
from campaign.engine import ComputeBackend, FakeBackend, Planner, tick
from campaign.store import CampaignStore

BACKOFF_SCHEDULE_SECONDS = (30, 60, 120, 240, 480, 600)


class WorkerLockError(RuntimeError):
    """Raised when another worker process already holds the host lock."""


class WorkerLock:
    """Exclusive non-blocking OS file lock (released automatically if process crashes)."""

    def __init__(self, lock_path: str | Path) -> None:
        self.lock_path = Path(lock_path)
        self._fd: int | None = None

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise WorkerLockError(
                f"Worker lock already held by another process: {self.lock_path}"
            ) from exc
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        self._fd = fd

    def release(self) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None

    def __enter__(self) -> WorkerLock:
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


def next_backoff_seconds(step: int, *, jitter_ratio: float = 0.1) -> int:
    """Return read-only polling backoff (30s -> 60s -> 120s -> ... -> 600s) with jitter."""
    idx = max(0, min(step, len(BACKOFF_SCHEDULE_SECONDS) - 1))
    base = BACKOFF_SCHEDULE_SECONDS[idx]
    if jitter_ratio <= 0:
        return base
    delta = int(base * jitter_ratio)
    return max(1, base + random.randint(-delta, delta))


def run_worker(
    store: CampaignStore,
    *,
    project_id: str | None = None,
    lock_path: str | Path | None = None,
    backend: ComputeBackend | None = None,
    planner: Planner | None = None,
    once: bool = False,
    shadow: bool | None = None,
    poll_interval: float = 5.0,
) -> list[dict[str, Any]]:
    """Run the campaign worker under an exclusive host file lock."""
    effective_lock = Path(lock_path) if lock_path else store.db_path.with_suffix(".worker.lock")
    results: list[dict[str, Any]] = []
    idle_steps: dict[str, int] = {}  # per-campaign backoff position; resets after real progress

    with WorkerLock(effective_lock):
        while True:
            now = int(time.time())
            campaigns = store.list_campaigns(
                project_id=project_id,
                states=("active", "needs_approval", "needs_human"),
            )
            cycle_results: list[dict[str, Any]] = []
            for camp in campaigns:
                next_wake = camp.get("next_wake")
                if next_wake is not None and int(next_wake) > now:
                    continue
                cid = str(camp["id"])
                try:
                    snap = store.get_campaign_state(cid)
                    res = tick(
                        store,
                        cid,
                        backend=backend or build_backend(snap),
                        planner=planner or default_planner(snap),
                        shadow=shadow,
                        now=now,
                    )
                except Exception as exc:  # one bad campaign must not stop the others; it is retried after backoff
                    cycle_results.append({"campaign_id": cid, "phase": "error", "error": type(exc).__name__,
                                          "message": str(exc)})
                    phase = "error"
                else:
                    cycle_results.append(res.to_dict())
                    phase = res.phase
                if phase == "dispatched":
                    idle_steps[cid] = 0
                    store.set_next_wake(cid, None)
                else:  # waiting on compute, approval or a human: poll with 30 s -> 10 min backoff
                    step = idle_steps.get(cid, 0)
                    idle_steps[cid] = step + 1
                    store.set_next_wake(cid, now + next_backoff_seconds(step))
            if once:
                return cycle_results
            results = cycle_results  # keep only the last cycle so a month-long loop does not grow memory
            time.sleep(poll_interval)


__all__ = [
    "BACKOFF_SCHEDULE_SECONDS",
    "WorkerLock",
    "WorkerLockError",
    "next_backoff_seconds",
    "run_worker",
]
