"""SQLite transactional state store for OpenScience Campaign."""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

from campaign.contracts import (
    CampaignSpec,
    ExperimentSpec,
    Review,
    RunReceipt,
    canonical_json,
)

DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"

TERMINAL_CAMPAIGN_STATES = frozenset({"completed", "failed", "cancelled"})
UNCERTAIN_ACTION_STATES = frozenset({"dispatching", "unknown", "submitted", "running"})
TERMINAL_ACTION_STATES = frozenset({"completed", "failed", "cancelled", "expired"})

CAMPAIGN_TRANSITIONS: dict[str, frozenset[str]] = {
    "active": frozenset(
        {"active", "paused", "needs_approval", "needs_human", "completed", "failed", "cancelled", "frozen"}
    ),
    "needs_approval": frozenset({"needs_approval", "active", "paused", "cancelled", "frozen"}),
    "needs_human": frozenset({"needs_human", "active", "paused", "cancelled", "frozen"}),
    "paused": frozenset({"paused", "active", "cancelled", "frozen"}),
    "frozen": frozenset({"frozen", "active", "paused", "cancelled"}),
    "completed": frozenset({"completed"}),
    "failed": frozenset({"failed"}),
    "cancelled": frozenset({"cancelled"}),
}

ACTION_TRANSITIONS: dict[str, frozenset[str]] = {
    "awaiting_approval": frozenset({"awaiting_approval", "pending", "cancelled", "expired"}),
    "pending": frozenset({"pending", "dispatching", "cancelled", "awaiting_approval"}),
    "dispatching": frozenset(
        {"dispatching", "submitted", "running", "completed", "failed", "unknown", "needs_human", "cancelled"}
    ),
    "submitted": frozenset(
        {"submitted", "running", "completed", "failed", "unknown", "needs_human", "cancelled"}
    ),
    "running": frozenset({"running", "completed", "failed", "unknown", "needs_human", "cancelled"}),
    # submitted: reconcile found the job still queued after a lost reply (Slurm PENDING)
    "unknown": frozenset({"unknown", "submitted", "running", "completed", "failed", "needs_human", "cancelled"}),
    "needs_human": frozenset({"needs_human", "cancelled", "failed", "completed"}),
    "completed": frozenset({"completed"}),
    "failed": frozenset({"failed"}),
    "cancelled": frozenset({"cancelled"}),
    "expired": frozenset({"expired"}),
}

ATTEMPT_TRANSITIONS: dict[str, frozenset[str]] = {
    "created": frozenset({"created", "submitted", "running", "completed", "failed", "unknown", "cancelled"}),
    "submitted": frozenset({"submitted", "running", "completed", "failed", "unknown", "cancelled"}),
    "running": frozenset({"running", "completed", "failed", "unknown", "cancelled"}),
    "completed": frozenset({"completed", "verified", "failed"}),
    "unknown": frozenset({"unknown", "submitted", "running", "completed", "failed", "cancelled"}),
    "verified": frozenset({"verified"}),
    "failed": frozenset({"failed"}),
    "cancelled": frozenset({"cancelled"}),
}

APPROVAL_REQUIRED_ACTION_KINDS = frozenset(
    {"run_experiment", "dispatch_compute", "dispatch_openscience"}
)


class StoreError(Exception):
    """Base error for CampaignStore."""


class NotFoundError(StoreError):
    """Raised when a referenced entity does not exist."""


class RevisionConflictError(StoreError):
    """Raised on optimistic concurrency conflict in store.transition."""

    def __init__(self, campaign_id: str, expected: int, actual: int) -> None:
        self.campaign_id = campaign_id
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"Revision conflict for campaign {campaign_id}: expected {expected}, actual {actual}"
        )


class InvalidTransitionError(StoreError):
    """Raised when an illegal state transition or cross-campaign reference is attempted."""


class BudgetExceededError(StoreError):
    """Raised when a reservation would exceed campaign budget limits."""


@dataclass
class TransitionChange:
    """Declarative + optional custom SQL change applied atomically in store.transition."""

    campaign_id: str
    kind: str
    body: dict[str, Any] = field(default_factory=dict)
    new_campaign_state: str | None = None
    next_wake: int | None = None
    clear_next_wake: bool = False
    action_id: str | None = None
    new_action_state: str | None = None
    remote_id: str | None = None
    result_json: dict[str, Any] | None = None
    attempt_id: str | None = None
    new_attempt_state: str | None = None
    experiment_id: str | None = None
    apply_fn: Callable[[sqlite3.Connection, int], dict[str, Any] | None] | None = None


@dataclass
class TransitionResult:
    """Result returned by store.transition (including idempotent replays)."""

    applied: bool
    idempotent: bool
    campaign_id: str
    revision: int
    event_seq: int
    event_key: str
    kind: str
    result: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "applied": self.applied,
            "idempotent": self.idempotent,
            "campaign_id": self.campaign_id,
            "revision": self.revision,
            "event_seq": self.event_seq,
            "event_key": self.event_key,
            "kind": self.kind,
            "result": self.result,
        }


@dataclass
class BudgetUsage:
    gpu_seconds_reserved: int
    model_calls_reserved: int
    attempts_count: int
    rounds_count: int

    def to_dict(self) -> dict[str, int]:
        return {
            "gpu_seconds_reserved": self.gpu_seconds_reserved,
            "model_calls_reserved": self.model_calls_reserved,
            "attempts_count": self.attempts_count,
            "rounds_count": self.rounds_count,
        }


@dataclass
class CampaignSnapshot:
    """Point-in-time read view of a campaign for engine/CLI/adapters."""

    campaign: dict[str, Any]
    spec: CampaignSpec
    experiments: list[dict[str, Any]]
    attempts: list[dict[str, Any]]
    actions: list[dict[str, Any]]
    reservations: list[dict[str, Any]]
    approvals: list[dict[str, Any]]
    artifacts: list[dict[str, Any]]
    claims: list[dict[str, Any]]
    evidence: list[dict[str, Any]]
    budget_usage: BudgetUsage
    event_count: int

    @property
    def id(self) -> str:
        return str(self.campaign["id"])

    @property
    def state(self) -> str:
        return str(self.campaign["state"])

    @property
    def revision(self) -> int:
        return int(self.campaign["revision"])

    @property
    def paused(self) -> bool:
        return self.state in {"paused", "frozen"}

    @property
    def terminal(self) -> bool:
        return self.state in TERMINAL_CAMPAIGN_STATES

    @property
    def uncertain_actions(self) -> list[dict[str, Any]]:
        return [a for a in self.actions if a["state"] in UNCERTAIN_ACTION_STATES]

    @property
    def has_uncertain_action(self) -> bool:
        return len(self.uncertain_actions) > 0

    @property
    def pending_actions(self) -> list[dict[str, Any]]:
        return [a for a in self.actions if a["state"] == "pending"]

    @property
    def awaiting_approval_actions(self) -> list[dict[str, Any]]:
        return [a for a in self.actions if a["state"] == "awaiting_approval"]


def _now_unix() -> int:
    return int(time.time())


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return dict(row)


class CampaignStore:
    """SQLite-backed store with BEGIN IMMEDIATE transactions and event idempotency."""

    def __init__(
        self,
        db_path: str | Path,
        migrations_dir: str | Path | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.migrations_dir = Path(migrations_dir) if migrations_dir else DEFAULT_MIGRATIONS_DIR

    def _connect(self) -> sqlite3.Connection:
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), isolation_level=None, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        if str(self.db_path) != ":memory:":
            conn.execute("PRAGMA journal_mode = WAL;")
        return conn

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def schema_version(self) -> int:
        with self._read_conn() as conn:
            row = conn.execute("PRAGMA user_version;").fetchone()
            return int(row[0]) if row else 0

    def init_db(self) -> int:
        """Apply pending SQL migrations and return the current schema_version."""
        if not self.migrations_dir.exists():
            raise StoreError(f"Migrations directory not found: {self.migrations_dir}")
        migration_files = sorted(self.migrations_dir.glob("*.sql"))
        if not migration_files:
            raise StoreError(f"No migration files found in: {self.migrations_dir}")

        with self._immediate_tx() as conn:
            current = int(conn.execute("PRAGMA user_version;").fetchone()[0])
            for sql_file in migration_files:
                version = int(sql_file.stem.split("_")[0])
                if version <= current:
                    continue
                sql_text = sql_file.read_text(encoding="utf-8")
                # Execute statements individually so PRAGMA + DDL stay within BEGIN IMMEDIATE
                for stmt in _split_sql_statements(sql_text):
                    if stmt.strip().upper().startswith("PRAGMA "):
                        continue
                    conn.execute(stmt)
                conn.execute(f"PRAGMA user_version = {version};")
                current = version
            return current

    # ------------------------------------------------------------------
    # Core transactional state transition (Plan Section 4.2)
    # ------------------------------------------------------------------
    def transition(
        self,
        expected_revision: int,
        event_key: str,
        change: TransitionChange,
        *,
        now: int | None = None,
    ) -> TransitionResult:
        """Atomically apply a state transition with revision check and event idempotency."""
        ts = _now_unix() if now is None else now
        with self._immediate_tx() as conn:
            # 1. Event idempotency check
            existing_event = conn.execute(
                "SELECT seq, campaign, event_key, kind, body_json FROM events WHERE event_key = ?",
                (event_key,),
            ).fetchone()
            if existing_event is not None:
                camp = conn.execute(
                    "SELECT revision FROM campaigns WHERE id = ?",
                    (existing_event["campaign"],),
                ).fetchone()
                body = json.loads(existing_event["body_json"])
                return TransitionResult(
                    applied=False,
                    idempotent=True,
                    campaign_id=str(existing_event["campaign"]),
                    revision=int(camp["revision"]) if camp else expected_revision,
                    event_seq=int(existing_event["seq"]),
                    event_key=str(existing_event["event_key"]),
                    kind=str(existing_event["kind"]),
                    result=body.get("result", {}),
                )

            # 2. Load campaign and verify revision
            camp = conn.execute(
                "SELECT * FROM campaigns WHERE id = ?",
                (change.campaign_id,),
            ).fetchone()
            if camp is None:
                raise NotFoundError(f"Campaign not found: {change.campaign_id}")
            actual_rev = int(camp["revision"])
            if actual_rev != expected_revision:
                raise RevisionConflictError(change.campaign_id, expected_revision, actual_rev)

            # 3. Verify cross-object campaign consistency & state edges
            if change.new_campaign_state is not None:
                cur_state = str(camp["state"])
                allowed = CAMPAIGN_TRANSITIONS.get(cur_state, frozenset())
                if change.new_campaign_state not in allowed:
                    raise InvalidTransitionError(
                        f"Illegal campaign transition: {cur_state} -> {change.new_campaign_state}"
                    )

            if change.experiment_id is not None:
                exp = conn.execute(
                    "SELECT campaign FROM experiments WHERE id = ?",
                    (change.experiment_id,),
                ).fetchone()
                if exp is None:
                    raise NotFoundError(f"Experiment not found: {change.experiment_id}")
                if exp["campaign"] != change.campaign_id:
                    raise InvalidTransitionError(
                        f"Experiment {change.experiment_id} does not belong to campaign {change.campaign_id}"
                    )

            if change.attempt_id is not None:
                att = conn.execute(
                    """
                    SELECT a.state, e.campaign
                    FROM attempts a
                    JOIN experiments e ON e.id = a.experiment
                    WHERE a.id = ?
                    """,
                    (change.attempt_id,),
                ).fetchone()
                if att is None:
                    raise NotFoundError(f"Attempt not found: {change.attempt_id}")
                if att["campaign"] != change.campaign_id:
                    raise InvalidTransitionError(
                        f"Attempt {change.attempt_id} does not belong to campaign {change.campaign_id}"
                    )
                if change.new_attempt_state is not None:
                    allowed = ATTEMPT_TRANSITIONS.get(str(att["state"]), frozenset())
                    if change.new_attempt_state not in allowed:
                        raise InvalidTransitionError(
                            f"Illegal attempt transition: {att['state']} -> {change.new_attempt_state}"
                        )

            if change.action_id is not None:
                act = conn.execute(
                    "SELECT campaign, state FROM actions WHERE id = ?",
                    (change.action_id,),
                ).fetchone()
                if act is None:
                    raise NotFoundError(f"Action not found: {change.action_id}")
                if act["campaign"] != change.campaign_id:
                    raise InvalidTransitionError(
                        f"Action {change.action_id} does not belong to campaign {change.campaign_id}"
                    )
                if change.new_action_state is not None:
                    allowed = ACTION_TRANSITIONS.get(str(act["state"]), frozenset())
                    if change.new_action_state not in allowed:
                        raise InvalidTransitionError(
                            f"Illegal action transition: {act['state']} -> {change.new_action_state}"
                        )

            # 4. Apply declarative updates
            if change.new_campaign_state is not None:
                conn.execute(
                    "UPDATE campaigns SET state = ? WHERE id = ?",
                    (change.new_campaign_state, change.campaign_id),
                )
            if change.clear_next_wake:
                conn.execute(
                    "UPDATE campaigns SET next_wake = NULL WHERE id = ?",
                    (change.campaign_id,),
                )
            elif change.next_wake is not None:
                conn.execute(
                    "UPDATE campaigns SET next_wake = ? WHERE id = ?",
                    (change.next_wake, change.campaign_id),
                )

            if change.action_id is not None and (
                change.new_action_state is not None
                or change.remote_id is not None
                or change.result_json is not None
            ):
                sets: list[str] = ["updated_at = ?"]
                params: list[Any] = [ts]
                if change.new_action_state is not None:
                    sets.append("state = ?")
                    params.append(change.new_action_state)
                if change.remote_id is not None:
                    sets.append("remote_id = ?")
                    params.append(change.remote_id)
                if change.result_json is not None:
                    sets.append("result_json = ?")
                    params.append(canonical_json(change.result_json))
                params.append(change.action_id)
                conn.execute(f"UPDATE actions SET {', '.join(sets)} WHERE id = ?", params)

            if change.attempt_id is not None and change.new_attempt_state is not None:
                conn.execute(
                    "UPDATE attempts SET state = ? WHERE id = ?",
                    (change.new_attempt_state, change.attempt_id),
                )

            # 5. Apply custom SQL callback (inside same BEGIN IMMEDIATE tx)
            custom_result: dict[str, Any] = {}
            if change.apply_fn is not None:
                maybe = change.apply_fn(conn, ts)
                if maybe:
                    custom_result = maybe

            # 6. Increment revision & append event
            new_rev = expected_revision + 1
            conn.execute(
                "UPDATE campaigns SET revision = ? WHERE id = ?",
                (new_rev, change.campaign_id),
            )
            event_body = {
                **change.body,
                "expected_revision": expected_revision,
                "new_revision": new_rev,
                "result": custom_result,
            }
            cur = conn.execute(
                """
                INSERT INTO events(campaign, event_key, kind, body_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (change.campaign_id, event_key, change.kind, canonical_json(event_body), ts),
            )
            seq = int(cur.lastrowid)
            return TransitionResult(
                applied=True,
                idempotent=False,
                campaign_id=change.campaign_id,
                revision=new_rev,
                event_seq=seq,
                event_key=event_key,
                kind=change.kind,
                result=custom_result,
            )

    # ------------------------------------------------------------------
    # Budget reservation & single-claim execution primitives (Plan 5.1)
    # ------------------------------------------------------------------
    def reserve_once(
        self,
        campaign_id: str,
        *,
        expected_revision: int,
        dedup_key: str,
        kind: str,
        payload_hash: str,
        gpu_seconds: int = 0,
        model_calls: int = 0,
        attempt_id: str | None = None,
        initial_state: str = "pending",
        action_id: str | None = None,
        now: int | None = None,
    ) -> dict[str, Any]:
        """Idempotently create an action and budget reservation inside BEGIN IMMEDIATE."""
        if initial_state not in {"pending", "awaiting_approval"}:
            raise InvalidTransitionError(f"Invalid initial action state: {initial_state}")
        if gpu_seconds < 0 or model_calls < 0:
            raise ValueError("Budget reservation amounts must be non-negative")

        ts = _now_unix() if now is None else now
        with self._immediate_tx() as conn:
            existing = conn.execute(
                "SELECT * FROM actions WHERE dedup_key = ?",
                (dedup_key,),
            ).fetchone()
            if existing is not None:
                if existing["campaign"] != campaign_id:
                    raise InvalidTransitionError(
                        f"dedup_key {dedup_key} already belongs to campaign {existing['campaign']}"
                    )
                return _row_to_dict(existing)

            camp = conn.execute(
                "SELECT * FROM campaigns WHERE id = ?",
                (campaign_id,),
            ).fetchone()
            if camp is None:
                raise NotFoundError(f"Campaign not found: {campaign_id}")
            if int(camp["revision"]) != expected_revision:
                raise RevisionConflictError(campaign_id, expected_revision, int(camp["revision"]))
            if camp["state"] in TERMINAL_CAMPAIGN_STATES or camp["state"] in {"paused", "frozen"}:
                raise InvalidTransitionError(
                    f"Cannot reserve action when campaign is in state {camp['state']!r}"
                )

            if attempt_id is not None:
                att = conn.execute(
                    """
                    SELECT e.campaign FROM attempts a
                    JOIN experiments e ON e.id = a.experiment
                    WHERE a.id = ?
                    """,
                    (attempt_id,),
                ).fetchone()
                if att is None:
                    raise NotFoundError(f"Attempt not found: {attempt_id}")
                if att["campaign"] != campaign_id:
                    raise InvalidTransitionError(
                        f"Attempt {attempt_id} does not belong to campaign {campaign_id}"
                    )

            spec = CampaignSpec.model_validate_json(camp["spec_json"])
            usage = self._compute_budget_usage(conn, campaign_id)
            if usage.gpu_seconds_reserved + gpu_seconds > spec.budget.max_gpu_seconds:
                raise BudgetExceededError(
                    f"GPU seconds budget exceeded: {usage.gpu_seconds_reserved} + {gpu_seconds} "
                    f"> {spec.budget.max_gpu_seconds}"
                )
            if usage.model_calls_reserved + model_calls > spec.budget.max_model_calls:
                raise BudgetExceededError(
                    f"Model calls budget exceeded: {usage.model_calls_reserved} + {model_calls} "
                    f"> {spec.budget.max_model_calls}"
                )
            if usage.attempts_count > spec.budget.max_attempts:
                raise BudgetExceededError(
                    f"Max attempts exceeded: {usage.attempts_count} > {spec.budget.max_attempts}"
                )

            aid = action_id or _new_id("act")
            conn.execute(
                """
                INSERT INTO actions(
                    id, campaign, attempt, kind, dedup_key, payload_hash, state, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (aid, campaign_id, attempt_id, kind, dedup_key, payload_hash, initial_state, ts),
            )
            conn.execute(
                """
                INSERT INTO reservations(action, gpu_seconds, model_calls, state)
                VALUES (?, ?, ?, 'reserved')
                """,
                (aid, gpu_seconds, model_calls),
            )
            new_rev = expected_revision + 1
            conn.execute(
                "UPDATE campaigns SET revision = ? WHERE id = ?",
                (new_rev, campaign_id),
            )
            conn.execute(
                """
                INSERT INTO events(campaign, event_key, kind, body_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    campaign_id,
                    f"reserve:{dedup_key}",
                    "action_reserved",
                    canonical_json(
                        {
                            "action_id": aid,
                            "dedup_key": dedup_key,
                            "kind": kind,
                            "gpu_seconds": gpu_seconds,
                            "model_calls": model_calls,
                            "initial_state": initial_state,
                            "new_revision": new_rev,
                        }
                    ),
                    ts,
                ),
            )
            row = conn.execute("SELECT * FROM actions WHERE id = ?", (aid,)).fetchone()
            return _row_to_dict(row)

    def claim_pending_once(
        self,
        action_id: str,
        *,
        now: int | None = None,
    ) -> bool:
        """Atomically transition pending -> dispatching after re-checking pause, budget, and approval."""
        ts = _now_unix() if now is None else now
        with self._immediate_tx() as conn:
            act = conn.execute("SELECT * FROM actions WHERE id = ?", (action_id,)).fetchone()
            if act is None:
                raise NotFoundError(f"Action not found: {action_id}")
            if act["state"] != "pending":
                return False

            camp = conn.execute(
                "SELECT * FROM campaigns WHERE id = ?",
                (act["campaign"],),
            ).fetchone()
            if camp is None:
                return False
            if camp["state"] in TERMINAL_CAMPAIGN_STATES or camp["state"] in {"paused", "frozen"}:
                return False

            spec = CampaignSpec.model_validate_json(camp["spec_json"])

            # Re-check budget bounds
            usage = self._compute_budget_usage(conn, act["campaign"])
            if usage.gpu_seconds_reserved > spec.budget.max_gpu_seconds:
                return False
            if usage.model_calls_reserved > spec.budget.max_model_calls:
                return False

            # Re-check approval when required by campaign policy
            if spec.approval != "auto" and act["kind"] in APPROVAL_REQUIRED_ACTION_KINDS:
                approval = conn.execute(
                    """
                    SELECT id FROM approvals
                    WHERE action = ?
                      AND scope_hash = ?
                      AND decision = 'approved'
                      AND expires_at > ?
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (action_id, act["payload_hash"], ts),
                ).fetchone()
                if approval is None:
                    return False

            cur = conn.execute(
                "UPDATE actions SET state = 'dispatching', updated_at = ? WHERE id = ? AND state = 'pending'",
                (ts, action_id),
            )
            if cur.rowcount != 1:
                return False

            new_rev = int(camp["revision"]) + 1
            conn.execute(
                "UPDATE campaigns SET revision = ? WHERE id = ?",
                (new_rev, act["campaign"]),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO events(campaign, event_key, kind, body_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    act["campaign"],
                    f"claim:{action_id}",
                    "action_claimed",
                    canonical_json(
                        {"action_id": action_id, "new_revision": new_rev, "claimed_at": ts}
                    ),
                    ts,
                ),
            )
            return True

    def record_receipt_once(
        self,
        action_id: str,
        receipt: RunReceipt,
        *,
        event_key: str | None = None,
        now: int | None = None,
    ) -> TransitionResult:
        """Idempotently persist a RunReceipt and settle reservation if terminal."""
        ts = _now_unix() if now is None else now
        act = self.get_action(action_id)

        target_action_state = _map_receipt_status_to_action_state(receipt.status)
        target_attempt_state = _map_receipt_status_to_attempt_state(receipt.status)
        ev_key = event_key or f"receipt:{action_id}:{receipt.status}:{receipt.remote_id or 'none'}"

        def _apply(conn: sqlite3.Connection, apply_ts: int) -> dict[str, Any]:
            if act["attempt"] is not None:
                conn.execute(
                    """
                    UPDATE attempts
                    SET cluster = COALESCE(?, cluster),
                        job_id = COALESCE(?, job_id),
                        submitted_at = COALESCE(?, submitted_at),
                        receipt_json = ?
                    WHERE id = ?
                    """,
                    (
                        receipt.cluster,
                        receipt.job_id,
                        receipt.submitted_at or apply_ts,
                        canonical_json(receipt.model_dump(mode="json")),
                        act["attempt"],
                    ),
                )
            if target_action_state in TERMINAL_ACTION_STATES:
                res = conn.execute(
                    "SELECT gpu_seconds, model_calls FROM reservations WHERE action = ?",
                    (action_id,),
                ).fetchone()
                if res is not None:
                    # Conservative settlement: if actual usage is missing, charge full reservation
                    actual_gpu = (
                        receipt.gpu_seconds_actual
                        if receipt.gpu_seconds_actual is not None
                        else int(res["gpu_seconds"])
                    )
                    actual_calls = (
                        receipt.model_calls_actual
                        if receipt.model_calls_actual is not None
                        else int(res["model_calls"])
                    )
                    conn.execute(
                        """
                        UPDATE reservations
                        SET state = 'settled',
                            gpu_seconds = ?,
                            model_calls = ?,
                            actual_json = ?
                        WHERE action = ?
                        """,
                        (
                            actual_gpu,
                            actual_calls,
                            canonical_json(
                                {
                                    "gpu_seconds": actual_gpu,
                                    "model_calls": actual_calls,
                                    "settled_at": apply_ts,
                                    "conservative_fallback": receipt.gpu_seconds_actual is None,
                                }
                            ),
                            action_id,
                        ),
                    )
            return {
                "action_id": action_id,
                "action_state": target_action_state,
                "remote_id": receipt.remote_id,
            }

        # A concurrent writer (approval, pause) bumps the revision between read and write. The receipt is an
        # external fact that must not be lost after a successful dispatch, so re-read and retry; ev_key dedups.
        for retry in range(5):
            try:
                return self._record_receipt_tx(act, action_id, receipt, ev_key, target_action_state,
                                               target_attempt_state, _apply, ts)
            except RevisionConflictError:
                if retry == 4:
                    raise
        raise AssertionError("unreachable")

    def _record_receipt_tx(self, act, action_id, receipt, ev_key, target_action_state, target_attempt_state,
                           _apply, ts) -> TransitionResult:
        camp = self.get_campaign(act["campaign"])
        return self.transition(
            int(camp["revision"]),
            ev_key,
            TransitionChange(
                campaign_id=act["campaign"],
                kind="receipt_recorded",
                body={"action_id": action_id, "receipt_status": receipt.status},
                action_id=action_id,
                new_action_state=target_action_state,
                remote_id=receipt.remote_id,
                result_json=receipt.model_dump(mode="json"),
                attempt_id=act["attempt"],
                new_attempt_state=target_attempt_state if act["attempt"] else None,
                apply_fn=_apply,
            ),
            now=ts,
        )

    # ------------------------------------------------------------------
    # Entity creation & read helpers
    # ------------------------------------------------------------------
    def create_campaign(
        self,
        spec: CampaignSpec,
        *,
        campaign_id: str | None = None,
        graph_version: int = 1,
        now: int | None = None,
    ) -> dict[str, Any]:
        ts = _now_unix() if now is None else now
        cid = campaign_id or _new_id("camp")
        spec_json = canonical_json(spec.model_dump(mode="json"))
        with self._immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO campaigns(id, project_id, spec_json, state, revision, next_wake, graph_version)
                VALUES (?, ?, ?, 'active', 0, NULL, ?)
                """,
                (cid, spec.project_id, spec_json, graph_version),
            )
            conn.execute(
                """
                INSERT INTO events(campaign, event_key, kind, body_json, created_at)
                VALUES (?, ?, 'campaign_created', ?, ?)
                """,
                (
                    cid,
                    f"init:{cid}",
                    canonical_json({"project_id": spec.project_id, "spec_hash": spec.spec_hash()}),
                    ts,
                ),
            )
            row = conn.execute("SELECT * FROM campaigns WHERE id = ?", (cid,)).fetchone()
            return _row_to_dict(row)

    def create_experiment(
        self,
        campaign_id: str,
        spec: ExperimentSpec,
        *,
        experiment_id: str | None = None,
    ) -> dict[str, Any]:
        """Idempotently register an ExperimentSpec under a campaign (deduped by spec_hash)."""
        s_hash = spec.spec_hash()
        spec_json = canonical_json(spec.model_dump(mode="json"))
        with self._immediate_tx() as conn:
            existing = conn.execute(
                "SELECT * FROM experiments WHERE campaign = ? AND spec_hash = ?",
                (campaign_id, s_hash),
            ).fetchone()
            if existing is not None:
                return _row_to_dict(existing)
            eid = experiment_id or _new_id("exp")
            conn.execute(
                """
                INSERT INTO experiments(id, campaign, spec_hash, spec_json)
                VALUES (?, ?, ?, ?)
                """,
                (eid, campaign_id, s_hash, spec_json),
            )
            row = conn.execute("SELECT * FROM experiments WHERE id = ?", (eid,)).fetchone()
            return _row_to_dict(row)

    def create_attempt(
        self,
        experiment_id: str,
        *,
        attempt_id: str | None = None,
        cluster: str | None = None,
    ) -> dict[str, Any]:
        with self._immediate_tx() as conn:
            row_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) + 1 AS next_no FROM attempts WHERE experiment = ?",
                (experiment_id,),
            ).fetchone()
            next_no = int(row_no["next_no"])
            aid = attempt_id or _new_id("att")
            conn.execute(
                """
                INSERT INTO attempts(id, experiment, attempt_no, state, cluster)
                VALUES (?, ?, ?, 'created', ?)
                """,
                (aid, experiment_id, next_no, cluster),
            )
            row = conn.execute("SELECT * FROM attempts WHERE id = ?", (aid,)).fetchone()
            return _row_to_dict(row)

    def record_approval(
        self,
        campaign_id: str,
        *,
        action_id: str,
        scope_hash: str,
        actor: str,
        decision: str = "approved",
        expires_at: int,
        expected_revision: int,
        event_key: str,
        now: int | None = None,
    ) -> TransitionResult:
        """Record an approval/rejection decision for an action and unblock it if approved."""
        ts = _now_unix() if now is None else now
        act = self.get_action(action_id)
        if act["campaign"] != campaign_id:
            raise InvalidTransitionError(
                f"Action {action_id} does not belong to campaign {campaign_id}"
            )
        if act["payload_hash"] != scope_hash:
            raise InvalidTransitionError(
                f"Approval scope_hash mismatch: expected {act['payload_hash']}, got {scope_hash}"
            )
        if decision not in {"approved", "rejected"}:
            raise InvalidTransitionError(f"Invalid approval decision: {decision}")

        new_action_state = "pending" if decision == "approved" else "cancelled"
        new_campaign_state = "active" if decision == "approved" else None
        approval_id = _new_id("apr")

        def _apply(conn: sqlite3.Connection, apply_ts: int) -> dict[str, Any]:
            conn.execute(
                """
                INSERT INTO approvals(id, action, scope_hash, actor, decision, expires_at, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (approval_id, action_id, scope_hash, actor, decision, expires_at, apply_ts),
            )
            if decision == "rejected":
                conn.execute(
                    "UPDATE reservations SET state = 'released' WHERE action = ?",
                    (action_id,),
                )
            return {
                "approval_id": approval_id,
                "action_id": action_id,
                "decision": decision,
                "scope_hash": scope_hash,
                "expires_at": expires_at,
            }

        return self.transition(
            expected_revision,
            event_key,
            TransitionChange(
                campaign_id=campaign_id,
                kind="action_approval_recorded",
                body={
                    "action_id": action_id,
                    "scope_hash": scope_hash,
                    "actor": actor,
                    "decision": decision,
                },
                new_campaign_state=new_campaign_state,
                action_id=action_id,
                new_action_state=new_action_state,
                apply_fn=_apply,
            ),
            now=ts,
        )

    def close_attempt(
        self,
        campaign_id: str,
        attempt_id: str,
        *,
        reason: str,
        actor: str = "researcher",
        final_state: str = "cancelled",
        expected_revision: int | None = None,
        event_key: str | None = None,
        now: int | None = None,
    ) -> TransitionResult:
        """Explicitly close an unknown/in-flight attempt after human verification (Plan 5.3)."""
        if not reason or not reason.strip():
            raise ValueError("Closing an attempt requires a non-empty reason")
        if final_state not in {"cancelled", "failed"}:
            raise InvalidTransitionError(f"final_state must be 'cancelled' or 'failed', got {final_state!r}")

        camp = self.get_campaign(campaign_id)
        rev = int(camp["revision"]) if expected_revision is None else expected_revision
        ev_key = event_key or f"close_attempt:{attempt_id}:{final_state}"

        def _apply(conn: sqlite3.Connection, apply_ts: int) -> dict[str, Any]:
            linked_actions = conn.execute(
                """
                SELECT id, state FROM actions
                WHERE attempt = ? AND state NOT IN ('completed', 'failed', 'cancelled', 'expired')
                """,
                (attempt_id,),
            ).fetchall()
            closed_actions: list[str] = []
            for act_row in linked_actions:
                aid = str(act_row["id"])
                conn.execute(
                    "UPDATE actions SET state = ?, updated_at = ? WHERE id = ?",
                    (final_state, apply_ts, aid),
                )
                res = conn.execute(
                    "SELECT gpu_seconds, model_calls FROM reservations WHERE action = ?",
                    (aid,),
                ).fetchone()
                if res is not None:
                    conn.execute(
                        """
                        UPDATE reservations
                        SET state = 'settled',
                            actual_json = ?
                        WHERE action = ?
                        """,
                        (
                            canonical_json(
                                {
                                    "gpu_seconds": int(res["gpu_seconds"]),
                                    "model_calls": int(res["model_calls"]),
                                    "settled_at": apply_ts,
                                    "conservative_fallback": True,
                                    "closed_by_human": True,
                                    "reason": reason,
                                }
                            ),
                            aid,
                        ),
                    )
                closed_actions.append(aid)
            return {
                "attempt_id": attempt_id,
                "final_state": final_state,
                "reason": reason,
                "actor": actor,
                "closed_actions": closed_actions,
            }

        return self.transition(
            rev,
            ev_key,
            TransitionChange(
                campaign_id=campaign_id,
                kind="attempt_closed_by_human",
                body={
                    "attempt_id": attempt_id,
                    "reason": reason,
                    "actor": actor,
                    "final_state": final_state,
                },
                attempt_id=attempt_id,
                new_attempt_state=final_state,
                apply_fn=_apply,
            ),
            now=now,
        )

    def record_artifact(
        self,
        attempt_id: str,
        *,
        uri: str,
        sha256: str,
        role: str,
        validation: dict[str, Any],
        artifact_id: str | None = None,
    ) -> dict[str, Any]:
        with self._immediate_tx() as conn:
            existing = conn.execute(
                "SELECT * FROM artifacts WHERE attempt = ? AND uri = ? AND sha256 = ?",
                (attempt_id, uri, sha256),
            ).fetchone()
            if existing is not None:
                return _row_to_dict(existing)
            art_id = artifact_id or _new_id("art")
            conn.execute(
                """
                INSERT INTO artifacts(id, attempt, uri, sha256, role, validation_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (art_id, attempt_id, uri, sha256, role, canonical_json(validation)),
            )
            row = conn.execute("SELECT * FROM artifacts WHERE id = ?", (art_id,)).fetchone()
            return _row_to_dict(row)

    def record_claim(
        self,
        campaign_id: str,
        *,
        statement: str,
        status: str = "open",
        scope: dict[str, Any] | None = None,
        claim_id: str | None = None,
    ) -> dict[str, Any]:
        cid = claim_id or _new_id("clm")
        with self._immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO claims(id, campaign, statement, status, scope_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (cid, campaign_id, statement, status, canonical_json(scope or {})),
            )
            row = conn.execute("SELECT * FROM claims WHERE id = ?", (cid,)).fetchone()
            return _row_to_dict(row)

    def record_evidence(self, review: Review) -> dict[str, Any]:
        with self._immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO evidence(claim_id, artifact, relation, review_json)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(claim_id, artifact) DO UPDATE SET
                    relation = excluded.relation,
                    review_json = excluded.review_json
                """,
                (
                    review.claim_id,
                    review.artifact_id,
                    review.relation,
                    canonical_json(review.model_dump(mode="json")),
                ),
            )
            row = conn.execute(
                "SELECT * FROM evidence WHERE claim_id = ? AND artifact = ?",
                (review.claim_id, review.artifact_id),
            ).fetchone()
            return _row_to_dict(row)

    def get_campaign(self, campaign_id: str) -> dict[str, Any]:
        with self._read_conn() as conn:
            row = conn.execute("SELECT * FROM campaigns WHERE id = ?", (campaign_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"Campaign not found: {campaign_id}")
            return _row_to_dict(row)

    def list_campaigns(
        self,
        *,
        project_id: str | None = None,
        states: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if project_id is not None:
            clauses.append("project_id = ?")
            params.append(project_id)
        if states:
            placeholders = ",".join("?" for _ in states)
            clauses.append(f"state IN ({placeholders})")
            params.extend(states)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._read_conn() as conn:
            rows = conn.execute(f"SELECT * FROM campaigns {where} ORDER BY id", params).fetchall()
            return [_row_to_dict(r) for r in rows]

    def get_action(self, action_id: str) -> dict[str, Any]:
        with self._read_conn() as conn:
            row = conn.execute("SELECT * FROM actions WHERE id = ?", (action_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"Action not found: {action_id}")
            return _row_to_dict(row)

    def list_actions(
        self,
        campaign_id: str,
        *,
        states: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        clauses = ["campaign = ?"]
        params: list[Any] = [campaign_id]
        if states:
            placeholders = ",".join("?" for _ in states)
            clauses.append(f"state IN ({placeholders})")
            params.extend(states)
        with self._read_conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM actions WHERE {' AND '.join(clauses)} ORDER BY updated_at, id",
                params,
            ).fetchall()
            return [_row_to_dict(r) for r in rows]

    def list_events(
        self,
        campaign_id: str,
        *,
        after_seq: int = 0,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        with self._read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM events
                WHERE campaign = ? AND seq > ?
                ORDER BY seq ASC
                LIMIT ?
                """,
                (campaign_id, after_seq, limit),
            ).fetchall()
            return [_row_to_dict(r) for r in rows]

    def get_campaign_state(self, campaign_id: str) -> CampaignSnapshot:
        """Read full consistent snapshot of a campaign."""
        with self._read_conn() as conn:
            camp = conn.execute("SELECT * FROM campaigns WHERE id = ?", (campaign_id,)).fetchone()
            if camp is None:
                raise NotFoundError(f"Campaign not found: {campaign_id}")
            camp_dict = _row_to_dict(camp)
            spec = CampaignSpec.model_validate_json(camp_dict["spec_json"])

            experiments = [
                _row_to_dict(r)
                for r in conn.execute(
                    "SELECT * FROM experiments WHERE campaign = ? ORDER BY id", (campaign_id,)
                ).fetchall()
            ]
            attempts = [
                _row_to_dict(r)
                for r in conn.execute(
                    """
                    SELECT a.* FROM attempts a
                    JOIN experiments e ON e.id = a.experiment
                    WHERE e.campaign = ?
                    ORDER BY a.id
                    """,
                    (campaign_id,),
                ).fetchall()
            ]
            actions = [
                _row_to_dict(r)
                for r in conn.execute(
                    "SELECT * FROM actions WHERE campaign = ? ORDER BY updated_at, id",
                    (campaign_id,),
                ).fetchall()
            ]
            reservations = [
                _row_to_dict(r)
                for r in conn.execute(
                    """
                    SELECT r.* FROM reservations r
                    JOIN actions a ON a.id = r.action
                    WHERE a.campaign = ?
                    """,
                    (campaign_id,),
                ).fetchall()
            ]
            approvals = [
                _row_to_dict(r)
                for r in conn.execute(
                    """
                    SELECT ap.* FROM approvals ap
                    JOIN actions a ON a.id = ap.action
                    WHERE a.campaign = ?
                    ORDER BY ap.created_at
                    """,
                    (campaign_id,),
                ).fetchall()
            ]
            artifacts = [
                _row_to_dict(r)
                for r in conn.execute(
                    """
                    SELECT art.* FROM artifacts art
                    JOIN attempts att ON att.id = art.attempt
                    JOIN experiments e ON e.id = att.experiment
                    WHERE e.campaign = ?
                    ORDER BY art.id
                    """,
                    (campaign_id,),
                ).fetchall()
            ]
            claims = [
                _row_to_dict(r)
                for r in conn.execute(
                    "SELECT * FROM claims WHERE campaign = ? ORDER BY id", (campaign_id,)
                ).fetchall()
            ]
            evidence = [
                _row_to_dict(r)
                for r in conn.execute(
                    """
                    SELECT ev.* FROM evidence ev
                    JOIN claims c ON c.id = ev.claim_id
                    WHERE c.campaign = ?
                    """,
                    (campaign_id,),
                ).fetchall()
            ]
            ev_count = int(
                conn.execute(
                    "SELECT COUNT(*) FROM events WHERE campaign = ?", (campaign_id,)
                ).fetchone()[0]
            )
            usage = self._compute_budget_usage(conn, campaign_id)

            return CampaignSnapshot(
                campaign=camp_dict,
                spec=spec,
                experiments=experiments,
                attempts=attempts,
                actions=actions,
                reservations=reservations,
                approvals=approvals,
                artifacts=artifacts,
                claims=claims,
                evidence=evidence,
                budget_usage=usage,
                event_count=ev_count,
            )

    def set_next_wake(self, campaign_id: str, next_wake: int | None) -> None:
        with self._immediate_tx() as conn:
            conn.execute("UPDATE campaigns SET next_wake = ? WHERE id = ?", (next_wake, campaign_id))

    def find_unbound_attempt(self, experiment_id: str) -> dict[str, Any] | None:
        """A 'created' attempt no action references: left behind when reserve_once failed after create_attempt."""
        with self._read_conn() as conn:
            row = conn.execute(
                """
                SELECT a.* FROM attempts a
                WHERE a.experiment = ? AND a.state = 'created'
                  AND NOT EXISTS (SELECT 1 FROM actions x WHERE x.attempt = a.id)
                ORDER BY a.attempt_no LIMIT 1
                """,
                (experiment_id,),
            ).fetchone()
            return _row_to_dict(row) if row else None

    def export_campaign(self, campaign_id: str) -> dict[str, Any]:
        """Export full campaign state and event log as a JSON-serializable dict."""
        snap = self.get_campaign_state(campaign_id)
        events = self.list_events(campaign_id, after_seq=0, limit=100_000)
        return {
            "schema_version": self.schema_version(),
            "campaign": snap.campaign,
            "spec": snap.spec.model_dump(mode="json"),
            "budget_usage": snap.budget_usage.to_dict(),
            "experiments": snap.experiments,
            "attempts": snap.attempts,
            "actions": snap.actions,
            "reservations": snap.reservations,
            "approvals": snap.approvals,
            "artifacts": snap.artifacts,
            "claims": snap.claims,
            "evidence": snap.evidence,
            "events": events,
        }

    def backup_to(self, dest_path: str | Path) -> Path:
        """Create a consistent SQLite online backup of the database."""
        dest = Path(dest_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with self._read_conn() as src_conn:
            dst_conn = sqlite3.connect(str(dest))
            try:
                src_conn.backup(dst_conn)
            finally:
                dst_conn.close()
        return dest

    def _compute_budget_usage(self, conn: sqlite3.Connection, campaign_id: str) -> BudgetUsage:
        row = conn.execute(
            """
            SELECT
                COALESCE(SUM(r.gpu_seconds), 0) AS gpu_sum,
                COALESCE(SUM(r.model_calls), 0) AS call_sum
            FROM reservations r
            JOIN actions a ON a.id = r.action
            WHERE a.campaign = ? AND r.state != 'released'
            """,
            (campaign_id,),
        ).fetchone()
        att_count = int(
            conn.execute(
                """
                SELECT COUNT(*) FROM attempts att
                JOIN experiments e ON e.id = att.experiment
                WHERE e.campaign = ? AND att.state != 'cancelled'
                """,
                (campaign_id,),
            ).fetchone()[0]
        )
        rounds_count = int(
            conn.execute(
                """
                SELECT COUNT(*) FROM actions
                WHERE campaign = ? AND state NOT IN ('cancelled', 'expired')
                """,
                (campaign_id,),
            ).fetchone()[0]
        )
        return BudgetUsage(
            gpu_seconds_reserved=int(row["gpu_sum"]),
            model_calls_reserved=int(row["call_sum"]),
            attempts_count=att_count,
            rounds_count=rounds_count,
        )


def _split_sql_statements(sql_text: str) -> list[str]:
    statements: list[str] = []
    buf: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        buf.append(line)
        joined = "\n".join(buf)
        if sqlite3.complete_statement(joined):
            statements.append(joined)
            buf = []
    if buf:
        rem = "\n".join(buf).strip()
        if rem:
            statements.append(rem)
    return statements


def _map_receipt_status_to_action_state(status: str) -> str:
    mapping = {
        "pending": "submitted",
        "accepted": "running",
        "running": "running",
        "completed": "completed",
        "failed": "failed",
        "cancelled": "cancelled",
        "interrupted": "unknown",
        "unknown": "unknown",
        "submission_conflict": "needs_human",
        "needs_human": "needs_human",
    }
    return mapping.get(status, "unknown")


def _map_receipt_status_to_attempt_state(status: str) -> str:
    mapping = {
        "pending": "submitted",
        "accepted": "running",
        "running": "running",
        "completed": "completed",
        "failed": "failed",
        "cancelled": "cancelled",
        "interrupted": "unknown",
        "unknown": "unknown",
        "submission_conflict": "unknown",
        "needs_human": "unknown",
    }
    return mapping.get(status, "unknown")


__all__ = [
    "ACTION_TRANSITIONS",
    "APPROVAL_REQUIRED_ACTION_KINDS",
    "ATTEMPT_TRANSITIONS",
    "BudgetExceededError",
    "BudgetUsage",
    "CAMPAIGN_TRANSITIONS",
    "CampaignSnapshot",
    "CampaignStore",
    "InvalidTransitionError",
    "NotFoundError",
    "RevisionConflictError",
    "StoreError",
    "TERMINAL_ACTION_STATES",
    "TERMINAL_CAMPAIGN_STATES",
    "TransitionChange",
    "TransitionResult",
    "UNCERTAIN_ACTION_STATES",
]
