# `services/campaign` Public Interfaces (PR1 + PR2)

This document specifies the stable Python & CLI interfaces implemented in PR1 + PR2 for integration with `adapters/openscience.py`, `adapters/slurm.py`, `verify.py`, `legacy.py`, and `memory.py`.

---

## 1. `campaign.contracts`

Pydantic v2 models and deterministic canonical hashing helpers:

- `canonical_json(data: Any) -> str` — sorted keys, compact separators, UTF-8, `allow_nan=False`.
- `sha256_canonical(data: Any) -> str` — SHA-256 hex digest of `canonical_json(data)`.
- `validate_relative_path(path_str: str, project_root: Path | None = None) -> str` — rejects absolute paths, `..`, NUL bytes, and symlink escapes outside `project_root`.
- `CampaignSpec` (`schema_version`, `project_id`, `protocol`, `dataset_manifest`, `skills`, `compute: ComputeConfig`, `budget: BudgetConfig`, `approval`, `metadata`)
  - `CampaignSpec.from_yaml(path: str | Path) -> CampaignSpec`
  - `spec.spec_hash() -> str`
- `ExperimentSpec` (required: `protocol_hash`, `dataset_manifest_hash`, `split_hash`, `method`, `method_version`, `params`, `seed`, `code_snapshot_hash`, `env_lock_hash`, `output_contract`, `validator_version`; optional: `replicate_id`; excluded from hash: `description`, `created_at`, `path_aliases`)
  - `spec.canonical_payload() -> dict[str, Any]`
  - `spec.spec_hash() -> str`
- `RunReceipt` (`schema_version`, `action_id`, `backend`, `status`, `remote_id`, `cluster`, `job_id`, `request_id`, `run_id`, `session_id`, `submitted_at`, `exit_code`, `gpu_seconds_actual`, `model_calls_actual`, `message`, `raw`)
  - `ReceiptStatus`: `"pending" | "accepted" | "running" | "completed" | "failed" | "interrupted" | "cancelled" | "unknown" | "submission_conflict" | "needs_human"`
- `ResultManifest` (`schema_version`, `attempt_id`, `spec_hash`, `input_hash`, `code_summary`, `env_summary`, `files: list[ArtifactFile]`, `coordinate_system`, `metrics_path`, `extra`)
  - `manifest.manifest_hash() -> str`
- `Review` (`schema_version`, `claim_id`, `artifact_id`, `relation`, `summary`, `counterexamples`, `limitations`, `reviewer`, `is_candidate`, `created_at`, `metadata`)
  - `EvidenceRelation`: `"supports" | "contradicts" | "inconclusive"`
- `export_json_schemas() -> dict[str, dict[str, Any]]`

---

## 2. `campaign.store`

SQLite store using `migrations/001.sql` (Plan Section 4.2 verbatim), `PRAGMA foreign_keys = ON`, `PRAGMA journal_mode = WAL`, `PRAGMA user_version` for `schema_version`, and explicit `BEGIN IMMEDIATE` transactions.

### Initialization & Schema

- `CampaignStore(db_path: str | Path, migrations_dir: str | Path | None = None)`
- `store.init_db() -> int` — applies pending `migrations/NNN.sql` files and returns `schema_version` (`1`).
- `store.schema_version() -> int` — reads `PRAGMA user_version`.
- `store.backup_to(dest_path: str | Path) -> Path` — SQLite online backup.

### Core Transactional Primitives

- `store.transition(expected_revision: int, event_key: str, change: TransitionChange, *, now: int | None = None) -> TransitionResult`
  - Runs inside `BEGIN IMMEDIATE`.
  - If `event_key` already exists in `events`, returns `TransitionResult(applied=False, idempotent=True, ...)` with the original stored `result` without mutating state or bumping `revision`.
  - Verifies `campaigns.revision == expected_revision` (raises `RevisionConflictError` on mismatch).
  - Verifies campaign ownership for `experiment_id`, `attempt_id`, `action_id` and validates state edges (`CAMPAIGN_TRANSITIONS`, `ACTION_TRANSITIONS`, `ATTEMPT_TRANSITIONS`; raises `InvalidTransitionError`).
  - Applies declarative fields on `TransitionChange` and optional `apply_fn(conn, ts) -> dict | None`.
  - Increments `campaigns.revision` and appends a row to `events`.
- `store.reserve_once(campaign_id, *, expected_revision, dedup_key, kind, payload_hash, gpu_seconds=0, model_calls=0, attempt_id=None, initial_state="pending", action_id=None, now=None) -> dict`
  - Idempotent on `dedup_key`. Checks budget (`max_gpu_seconds`, `max_model_calls`, `max_attempts`; raises `BudgetExceededError`), creates `actions` + `reservations` rows, bumps `revision`, appends `action_reserved` event.
- `store.claim_pending_once(action_id: str, *, now: int | None = None) -> bool`
  - Atomically transitions `actions.state` from `pending` -> `dispatching` inside `BEGIN IMMEDIATE` after re-checking campaign active state, budget bounds, and valid non-expired approval matching `payload_hash` (when `spec.approval != "auto"`).
  - Returns `True` only to the single winning caller; `False` otherwise.
- `store.record_receipt_once(action_id: str, receipt: RunReceipt, *, event_key: str | None = None, now: int | None = None) -> TransitionResult`
  - Idempotently persists `RunReceipt` on the action (and linked attempt), updates states, and settles `reservations` on terminal states (conservatively charging full reservation if actual usage is missing; retaining `reserved` on `unknown`).

### Entity CRUD & Read Snapshots

- `store.create_campaign(spec: CampaignSpec, *, campaign_id=None, graph_version=1, now=None) -> dict`
- `store.get_campaign(campaign_id: str) -> dict`
- `store.list_campaigns(*, project_id=None, states=None) -> list[dict]`
- `store.get_campaign_state(campaign_id: str) -> CampaignSnapshot`
  - Properties: `.id`, `.state`, `.revision`, `.paused`, `.terminal`, `.uncertain_actions`, `.has_uncertain_action`, `.pending_actions`, `.awaiting_approval_actions`, `.budget_usage`, `.spec`, `.experiments`, `.attempts`, `.actions`, `.reservations`, `.approvals`, `.artifacts`, `.claims`, `.evidence`, `.event_count`.
- `store.create_experiment(campaign_id: str, spec: ExperimentSpec, *, experiment_id=None) -> dict` (idempotent on `(campaign, spec_hash)`)
- `store.create_attempt(experiment_id: str, *, attempt_id=None, cluster=None) -> dict`
- `store.get_action(action_id: str) -> dict`
- `store.list_actions(campaign_id: str, *, states=None) -> list[dict]`
- `store.list_events(campaign_id: str, *, after_seq=0, limit=200) -> list[dict]`
- `store.record_approval(campaign_id, *, action_id, scope_hash, actor, decision="approved", expires_at, expected_revision, event_key, now=None) -> TransitionResult`
- `store.record_artifact(attempt_id, *, uri, sha256, role, validation, artifact_id=None) -> dict` (idempotent on `(attempt, uri, sha256)`)
- `store.record_claim(campaign_id, *, statement, status="open", scope=None, claim_id=None) -> dict`
- `store.record_evidence(review: Review) -> dict`
- `store.export_campaign(campaign_id: str) -> dict`

### Exceptions

- `StoreError`, `NotFoundError`, `RevisionConflictError`, `InvalidTransitionError`, `BudgetExceededError`

---

## 3. `campaign.engine`

Single-step resumable scheduler: **reconcile first, then plan**.

### Adapter & Planner Protocols (Integration Points)

```python
class ComputeBackend(Protocol):
    name: str
    def dispatch(self, action: dict[str, Any], snapshot: CampaignSnapshot) -> RunReceipt: ...
    def reconcile(self, action: dict[str, Any], snapshot: CampaignSnapshot) -> RunReceipt | None: ...
```

- `adapters/openscience.py` and `adapters/slurm.py` should implement `ComputeBackend` (returning `RunReceipt` from both `dispatch` and read-only `reconcile`).
- `reconcile(...)` MUST be strictly read-only against remote systems and NEVER re-submit jobs.
- `FakeBackend` is provided as the built-in offline backend (`name = "fake"`).

```python
class Planner(Protocol):
    def decide_next(self, snapshot: CampaignSnapshot, now: int) -> PlannedStep | None: ...
```

### Functions

- `reconcile(store, campaign_id, *, backend=None, read_only=True, dispatch_timeout_seconds=120, now=None) -> TickResult`
  - Inspects `snapshot.uncertain_actions` (`dispatching`, `unknown`, `submitted`, `running`).
  - Transitions timed-out `dispatching` actions to `unknown` (preserving reservation).
  - Queries `backend.reconcile(action, snapshot)` and records observed receipts via `store.record_receipt_once`. Never calls `backend.dispatch`.
- `tick(store, campaign_id, *, backend=None, planner=None, dispatch_timeout_seconds=120, now=None) -> TickResult`
  - Step 1: If `has_uncertain_action`, runs `reconcile(...)` only.
  - Step 2: If `paused` or `terminal`, returns `phase="observe_only"`.
  - Step 3: Handles existing `awaiting_approval` or `pending` actions before planning new ones.
  - Step 4: Calls `planner.decide_next`, creates experiment/attempt, reserves budget via `reserve_once`, and either stops at `awaiting_approval` or claims (`claim_pending_once`) -> dispatches (`backend.dispatch`) -> records (`record_receipt_once`).

---

## 4. `campaign.worker`

- `WorkerLock(lock_path: str | Path)` — exclusive non-blocking `fcntl.flock` context manager; raises `WorkerLockError` if held by another process; released automatically on crash.
- `next_backoff_seconds(step: int, *, jitter_ratio: float = 0.1) -> int` — 30s -> 60s -> 120s -> 240s -> 480s -> 600s with jitter.
- `run_worker(store, *, project_id=None, lock_path=None, backend=None, planner=None, once=False, poll_interval=5.0) -> list[dict]`

---

## 5. `campaign.cli`

Typer app exposed as `campaign` (`campaign.cli:app`). Every command supports `--json` and `--db` (default `$CAMPAIGN_DB` or `campaign.sqlite`):

- `campaign doctor [--db PATH] [--json]`
- `campaign init --spec PATH [--db PATH] [--campaign-id ID] [--json]`
- `campaign status CID [--db PATH] [--json]`
- `campaign pause CID [--expected-revision N] [--command-id KEY] [--db PATH] [--json]`
- `campaign resume CID [--expected-revision N] [--command-id KEY] [--db PATH] [--json]`
- `campaign approve CID --action AID --scope-hash HASH [--actor NAME] [--decision approved|rejected] [--ttl SEC] [--expected-revision N] [--command-id KEY] [--db PATH] [--json]`
- `campaign export CID [--out PATH] [--db PATH] [--json]`
- `campaign tick CID [--once] [--db PATH] [--json]`
- `campaign reconcile CID [--read-only] [--db PATH] [--json]`
- `campaign worker [--project PID] [--lock-file PATH] [--once] [--db PATH] [--json]`

---

DONE
Commands run:
- `cd /Users/liuxinpeng/Documents/OpenScience_Long_Horizon/open-science/services/campaign && UV_CACHE_DIR=/tmp/uv-cache uv sync --python 3.12 && UV_CACHE_DIR=/tmp/uv-cache uv run pytest -q` (8 passed)
- `cd /Users/liuxinpeng/Documents/OpenScience_Long_Horizon/open-science/services/campaign && UV_CACHE_DIR=/tmp/uv-cache uv run campaign doctor --json && UV_CACHE_DIR=/tmp/uv-cache uv run campaign init --spec examples/tessera.yaml --db /tmp/campaign_smoke.sqlite --campaign-id smoke1 --json && UV_CACHE_DIR=/tmp/uv-cache uv run campaign tick smoke1 --once --db /tmp/campaign_smoke.sqlite --json && UV_CACHE_DIR=/tmp/uv-cache uv run campaign status smoke1 --db /tmp/campaign_smoke.sqlite --json && rm -f /tmp/campaign_smoke.sqlite /tmp/campaign_smoke.sqlite-wal /tmp/campaign_smoke.sqlite-shm`
- `git -C /Users/liuxinpeng/Documents/OpenScience_Long_Horizon/open-science status --short`

---

## 6. Batch 2 Interfaces (PR4 + PR6 + PR8)

### PR4: `campaign.remote.submit` & `campaign.adapters.slurm`
- `remote/submit.py`:
  - `submit_attempt(attempt_dir, *, attempt_id, script, job_name, script_hash, runner, cluster=None, gpus=0, walltime_seconds=0, extra_sbatch_args=None, timeout=30, now=None) -> SubmitResult`
    - Exclusive `marker.json` creation (`O_CREAT | O_EXCL`); re-entry never re-submits.
    - Runs `sbatch --parsable --job-name=<job_name> ... <script>` via injectable `runner(argv, timeout) -> (rc, stdout)`.
    - Atomically writes `receipt.json` via temp file + `os.replace`. Rejects array/heterogeneous flags.
  - `parse_parsable_output(stdout, default_cluster=None) -> tuple[str, str | None]`
- `adapters/slurm.py` (preserves `JobInfo`, `FakeBackend`, `sbatch_argv`, `reconcile`):
  - `estimate_gpu_seconds(gpus, walltime_seconds) -> int`
  - `settle_gpu_seconds(reserved_gpu_seconds, actual_gpu_seconds) -> tuple[int, bool]` (missing actual conservatively charges full reservation)
  - `parse_squeue_output(stdout) -> list[JobInfo]` & `parse_sacct_output(stdout) -> list[tuple[JobInfo, int | None]]` (filters `.batch`/`.extern`/step rows)
  - `SlurmAdapter(cluster, user, runner, ssh_host=None, timeout=30)`:
    - `submit_local_wrapper(...) -> RunReceipt`
    - `query_status(action_id, job_id=None, job_name=None, gpus=0, reserved_gpu_seconds=0) -> RunReceipt`
    - `cancel_verified_job(action_id, job_id, verified_job, gpus=0, reserved_gpu_seconds=0) -> RunReceipt` (refuses unless `verified_job=True` and `job_id` present)
- `store.close_attempt(campaign_id, attempt_id, *, reason, actor="researcher", final_state="cancelled", expected_revision=None, event_key=None, now=None) -> TransitionResult`
- CLI: `campaign close-attempt CID --attempt AID --reason TEXT [--actor NAME] [--state cancelled|failed] [--expected-revision N] [--command-id KEY] [--db PATH] [--json]`

### PR6: `campaign.planner`, `campaign.review`, `campaign.policy`
- `planner.py`:
  - `ResourceRequest`, `StopConditions`, `Proposal(claim_id, gap, candidate_spec, expected_information, resources, stop_conditions, evidence_refs=(), primary_metric=None, uses_blind_test=False)`
  - `ProposalPlanner` Protocol & `FixedPlanPlanner` (also implements `decide_next(snapshot, now) -> PlannedStep | None`)
- `review.py`:
  - `Reviewer` Protocol & `RuleBasedReviewer(primary_metric="mae", direction="lower_is_better", min_improvement=0.0)`
  - Inspects verification flag, sample size, metric finiteness, per-slice counterexamples, and limitations; always returns candidate `Review(is_candidate=True)`.
- `policy.py`:
  - `PolicyContext`, `PolicyDecision`, `StopDecision`
  - `evaluate_proposal(proposal, ctx) -> PolicyDecision` (rejects duplicate spec, missing evidence refs, budget overflow, primary metric change, blind test access)
  - `check_stop_conditions(has_valid_proposal, rounds_completed, max_rounds, consecutive_no_new_evidence, approval_expired) -> StopDecision`

### PR8: `campaign.redact`, Feature Flag, Shadow Mode, Rollback
- `redact.py`:
  - `redact_text(text) -> str`, `redact_obj(obj) -> Any` (masks secrets, tokens, emails, user/system paths, sensitive keys)
  - `is_campaign_enabled(env=None) -> bool` (`CAMPAIGN_ENABLED`, defaults to `False`)
  - `is_shadow_mode(env=None) -> bool` (`CAMPAIGN_SHADOW_MODE`, defaults to `False`)
  - `require_campaign_enabled(env=None) -> None` (raises `FeatureDisabledError` when disabled)
- Shadow mode: `engine.tick(..., shadow=True)` / `campaign tick CID --once --shadow` / `campaign worker --shadow` runs read-only reconcile only (`phase="shadow_reconcile_only"`), never reserves or dispatches.
- Rollback & uninstall runbook: `docs/long-horizon/ROLLBACK.md`.

DONE2
Commands run:
- `cd /Users/liuxinpeng/Documents/OpenScience_Long_Horizon/open-science/services/campaign && UV_CACHE_DIR=/tmp/uv-cache uv run pytest -q` (17 passed)
- `cd /Users/liuxinpeng/Documents/OpenScience_Long_Horizon/open-science/services/campaign && UV_CACHE_DIR=/tmp/uv-cache uv run pytest tests/test_smoke.py tests/test_smoke_batch2.py -q` (7 passed)

---

## Integration (review pass, Claude)

- `campaign.backends.build_backend(snapshot)` picks `fake` / `openscience` / `slurm` from `spec.compute.backend`;
  extra keys: openscience `project`, `project_root`, `binary`; slurm `cluster`, `user`, `ssh_host`, `attempts_root`.
  Experiment params: openscience `prompt_file`; slurm `script`, `gpus`, `walltime_seconds`, `script_sha256`.
- `campaign.backends.default_planner(snapshot)` = `policy.GovernedPlanner(FixedPlanPlanner())`; rejections in `.last_rejection`
  (`spec.metadata.primary_metric`, `spec.metadata.blind_test_ids`).
- CLI `tick`/`reconcile`/`worker` use both; non-fake `tick` requires `CAMPAIGN_ENABLED=1`.
- New CLI: `verify --attempt --manifest --root` (completed -> verified|failed), `context`, `import-tsv`, `serve`.
- Store: `set_next_wake`, `find_unbound_attempt`; `record_receipt_once` retries revision conflicts.
- Worker: per-campaign error isolation, 30 s -> 10 min backoff via `next_wake`, keeps only the last cycle.

## Phase A fixes (external review, Claude)

- Real backends plan from `spec.metadata.experiments` (`examples/tessera-slurm.yaml`); `default_planner` refuses a
  non-fake backend without them, or with params its backend cannot run (slurm: script, script_sha256,
  walltime_seconds > 0; openscience: prompt_file).
- One resource source: experiment `params.gpus x params.walltime_seconds` is the reservation, and sbatch gets
  `--gres=gpu:N|none --time=M` (command line beats `#SBATCH`). SlurmBackend refuses a job above its reservation.
- `remote/submit.py` checks the script sha256 before creating the marker. With `ssh_host` it runs on the login
  node (`python3 -c <file> <json>`), so marker/receipt live on the cluster.
- `verify` requires `manifest.attempt_id` and `manifest.spec_hash` to match (mismatch: exit 6, no state change),
  then runs `spec.metadata.validator` (`tessera`: recompute from listed, hash-checked files).
- `unknown -> submitted` allowed for actions and attempts (job found still queued after a lost reply).

## ssh backend: scheduler-less host (Claude)

- `compute.backend: ssh` + optional `ssh_host` + `attempts_root` (host path). `remote/run.py` runs on the host via
  `python3 -c`: O_EXCL marker, script sha256 check, detached supervisor (own session) that heartbeats every 10 s,
  enforces `walltime_seconds`, writes `exit_code`. Status reads files only; no heartbeat for 120 s and no exit code
  -> `needs_human`. Cancel kills the task process group.
- Task env: experiment `params.env`, plus `OSLH_OUT`, `OSLH_ATTEMPT_ID`, `OSLH_SPEC_HASH`, `CUDA_VISIBLE_DEVICES`
  (empty unless `gpus` > 0 and `params.cuda_visible_devices`).
- `campaign fetch c --attempt a --dest dir` copies outputs (rsync over ssh) for `campaign verify --root dir`.
- `examples/artificial_task.sh` + `examples/artificial-ssh.yaml`: artificial end-to-end task that writes a manifest
  bound to its attempt. `tests/smoke/test_ssh_backend.py` runs it with real local processes.

## Assisted planner (Claude)

- `spec.metadata.planner: {type: deepagents, model: <name>}`; endpoint from `ANTHROPIC_BASE_URL` /
  `ANTHROPIC_API_KEY`. `AgentProposer` (planner_deepagents.py) sees only `list_experiments`, `read_results`,
  `list_claims`, `read_evidence`, and answers `{"experiment", "env", "gap", "expected_information"}` or `{"stop"}`.
- It may only pick a configured experiment and set env keys listed in its `tunable`; script, hash and walltime
  come from the spec. The choice is a normal Proposal: policy gate, then human approval (`approval: each_new_spec`).
  The rationale is the experiment description the approver sees. No model call while any attempt is unverified.
- `verify` keeps `metrics.json` (hash-checked) in the artifact's validation; `memory.results_summary` reads it.
- `tick` output adds `planner_error` / `planner_stop`.
- Real run on chenlab (agy-tui/gemini-helium, toy objective (x-3.7)^2): x=0 -> 2 -> 3.7 (mae 0), then stop.
  Reproduce with `examples/run_assisted_e2e.py`.
