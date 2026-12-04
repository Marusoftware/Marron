# Phase 3.1 Job, Worker, and Event Foundation

**Status:** Safety-hardened implementation on `codex/phase3-job-worker-foundation` (PR #6 remains Draft until merged).
**Reviewed:** 2026-12-04
**Scope:** Durable Core-side execution primitives and replay-safety contract. This is an internal engineering record, not a user guide or a claim that Phase 3 HA is complete.

## 1. Status vocabulary

- **Accepted** — an architectural policy or implementation contract selected for this foundation.
- **Proposed** — a direction that fits the architecture but still needs review or implementation evidence.
- **Open** — a decision that must be made before the related capability is enabled or expanded.
- **Implemented** — present in this branch and covered by the verification listed below. A Draft PR is not a merged release.
- **Not implemented** — explicitly outside this foundation.

## 2. Context and boundaries

Phase 2 already provides PostgreSQL-backed Device Discovery scheduling and Operations execution. Discovery Authorization uses a timestamp lease plus an opaque UUID owner token. Its result path locks and validates the exact unexpired owner in the same transaction as Observation, Snapshot, Drift, and scheduler writes. Operations has a separate Resource lock and heartbeat mechanism, with target pinning and Adapter revalidation. Those mechanisms do not yet share a generation-based fencing contract.

This foundation adds a reusable durable Job queue, explicit per-kind replay safety, an external-effect boundary, Indeterminate handling, human/reconciliation resolution records, and a transactional event outbox. It does not migrate Discovery's UUID lease or Operations Resource locks.

### Explicit non-goals

- No WorkPlan, Task, Maintenance, or Protection domain implementation.
- No Reconciliation Engine or automatic Desired State remediation. This slice provides resolution contracts/primitives, not an automated reconciliation engine.
- No IPAM Provider abstraction or external synchronization.
- No general Plugin Manager/runtime, external process isolation, or plugin distribution/signing.
- No Core HA membership/failover implementation, common lease migration for Discovery / Operations, Jam P2P, Jam autonomous journal, relay, or offline queue.
- No mandatory external broker, event bus, or new infrastructure dependency.
- No public Job HTTP API or production domain handlers registered at Core startup.
- No external-device distributed transaction and no exactly-once external side-effect guarantee.

## 3. Accepted safety contract

### 3.1 Persistence and ownership fencing

- PostgreSQL is the single write authority for durable Jobs and coordination. Its clock (`now()`) is authoritative for claim, expiry, renewal, and completion.
- A Job claim uses `FOR UPDATE SKIP LOCKED`, a fresh owner UUID, and a monotonically increasing per-Job Generation.
- Owner UUID, Generation, Attempt number, and unexpired lease are required for renewal, external-start recording, and final outcome persistence. Job and Attempt rows are locked and checked in the same transaction.
- A stale Generation / owner cannot update the Job or its Attempt after a takeover. The Attempt is ended as `lease_lost` before the new Generation is allocated.
- The Generation is exposed in `JobLease` for downstream systems that support fencing. A database-side Generation check only fences Marron's database writes; it does not stop an old Worker from sending a command to a device that does not itself validate the fencing token.
- If an external system supports fencing, the handler must pass the Generation and the external system must reject stale generations. Otherwise the handler must revalidate authorization and target identity immediately before each consequential phase and verify the resulting state. These checks reduce risk but do not make external side effects exactly-once.

### 3.2 Per-kind retry safety

Every `JobRegistry::register` call must declare one `JobRetrySafety` value. A Job's policy is persisted on its first claim, copied into each Attempt, and cannot later be changed. A Worker only claims a Job if the currently registered policy matches the persisted policy. A kind with no registered handler is not claimed; a safety mismatch fails closed and requires an operator to restore the matching handler contract or perform a separately reviewed recovery. No policy is inferred from the kind string or payload.

| Policy | Contract | Ordinary retry | Lease loss after external start |
| --- | --- | --- | --- |
| `idempotent` | Repeating the same request is guaranteed safe by the operation's semantics and stable idempotency key / target contract. | A retryable error can use bounded backoff while attempts remain. | A new Generation may retry when no cancellation is pending and the retry budget remains. At exhaustion, or when cancellation makes the outcome ambiguous, use `indeterminate`. |
| `reconcilable` | A trusted observation can determine whether the external change succeeded, failed, or was not applied. | Retry only if the handler has not crossed the external-effect boundary. | Set `indeterminate`; reconciliation must establish the outcome before success, failure, or retry. |
| `non_replayable` | Repeating the external action is unsafe or cannot be proven safe. | Retry only when failure is known to be before the external-effect boundary. | Set `indeterminate`; never auto-replay. A human decision or a verified reconciliation result is required. |

An absent handler or absent persisted policy is not treated as permission to replay: unregistered kinds stay queued and are not claimed. Legacy Jobs that had prior attempts before this policy existed are conservatively migrated as `non_replayable`. A legacy queued Job with one or more prior attempts is moved to `indeterminate` because the old implementation had no durable effect marker; its last `retry_scheduled` Attempt is marked indeterminate and a migration outbox event is appended. Legacy in-flight Attempts are assumed to have crossed the external boundary.

The policy declaration is a safety assertion by the handler owner. Declaring a non-idempotent operation `idempotent` can still cause duplicate side effects. Review must validate the handler's actual semantics, not just its enum value.

### 3.3 External-operation boundary

Handlers must follow this order for external side effects:

1. Claim: obtain owner UUID + Generation + unexpired lease.
2. Revalidate the lease and target identity.
3. Start the Attempt (persisted with the claim transaction).
4. Call `JobContext::begin_external_operation()`. It locks and revalidates the exact Job and Attempt lease, then persists `external_started_at` transactionally.
5. Only after that method returns success may the handler issue the external command.
6. Observe/verify the external result.
7. Revalidate lease / Generation before further consequential phases and before returning a result.
8. Persist Attempt + Job outcome + corresponding Outbox event under the current unexpired fence in one database transaction.

The marker is written before the command, not after it. A handler must never start an external action if the marker call fails. A crash after the marker but before the command is sent is deliberately treated as uncertain: the marker alone does not prove that the action ran. A crash after the external action but before the result commit is also uncertain. This conservative gap cannot be removed without a transaction or idempotency/fencing protocol supported by the external system.

A failure before the marker is known to be pre-side-effect and can use ordinary retry/backoff according to the retryable flag and attempt budget. Once marked, a `reconcilable` or `non_replayable` action with an unknown result must not enter ordinary Retry; even a handler error marked retryable becomes Indeterminate for these policies. An `idempotent` action may use ordinary retry only when the handler marks the failure retryable and an automatic attempt remains. If that retry is not permitted (non-retryable result or exhausted budget), the result remains Indeterminate rather than being reported as a known failure. An expired lease is different from a reported handler error: an `idempotent` Job with remaining budget may be safely reclaimed and replayed under its frozen policy.

### 3.4 Lifecycle and state transitions

Job state and Attempt outcome are distinct. `lease_lost` is an Attempt terminal reason, not a Job state.

| Job state | Meaning / permitted next state |
| --- | --- |
| `queued` | Accepted work not yet attempted; may be claimed or cancelled. |
| `running` | One fenced Attempt owns a time-bounded lease. |
| `retry_waiting` | Known-safe retry scheduled for `available_at`; becomes `running` when eligible, or `cancelled`. |
| `succeeded` | Terminal confirmed success. |
| `failed` | Terminal known failure or exhausted attempts before an uncertain external action. |
| `cancelled` | Terminal cancellation where the external effect is known not to have started, or handler confirmed cancellation before the boundary. |
| `indeterminate` | External outcome cannot be established safely. Not claimable by ordinary Workers; requires reconciliation or explicit resolution. |

The existing `cancel_requested_at` remains a cooperative signal while `running`. Cancellation after the external boundary does not assert that an already-issued operation was undone; an unknown result becomes `indeterminate`. A queued/retry-waiting Job can be cancelled immediately. An Indeterminate Job cannot be cancelled as though its external effect were absent.

### 3.5 Lease-expiry policy

On an expired running lease the reclaim transaction:

1. closes the matching Attempt as `lease_lost`;
2. appends `job.lease_lost` in the same transaction;
3. inspects the persisted retry policy, external-start marker, cancellation request, and attempt budget;
4. transitions the Job according to the table below, including any state event in that same transaction.

| Conditions at expiry | Job transition |
| --- | --- |
| External marker absent, no cancellation, attempts remain | `retry_waiting` with bounded backoff; next claim gets a higher Generation. |
| External marker absent and cancellation requested | `cancelled`; no external action was authorized past the marker boundary. |
| External marker absent and attempt budget exhausted | `failed`; external operation was not started by contract. |
| External marker present, policy `idempotent`, no cancellation, attempts remain | `retry_waiting`; next Generation may replay under the declared idempotency guarantee. |
| External marker present, policy `idempotent`, but retry is non-retryable or attempts are exhausted | `indeterminate`; replay is no longer automatic, and result reconciliation is required. |
| External marker present for `reconcilable` or `non_replayable` | `indeterminate`; no automatic replay. |
| External marker present and cancellation requested or attempt budget exhausted | `indeterminate`, including for idempotent jobs, until the actual outcome is established. |

The new Worker reclaims expired `running` Jobs even when their handler has been removed or its registered retry policy no longer matches; lease cleanup uses the policy frozen on the Job, not a newly declared value. After recovery, the Job may wait in `retry_waiting`, but it is not claimed for execution until a handler with the exact persisted policy is registered. The Worker only claims `queued` / `retry_waiting` Jobs with an available retry budget or an explicit one-time manual retry authorization. `indeterminate` is never part of the ordinary Claim query.

### 3.6 Indeterminate resolution and manual retry

`resolve_indeterminate_job` is an internal transaction-aware primitive, not a public API. It requires a same-Tenant actor Principal, non-empty rationale, and bounded safe evidence. It appends an immutable `job_resolutions` record and audit event; updates the Job; and writes `job.reconciled` plus any `job.retry_scheduled` event in the same transaction.

Supported decisions:

- `ConfirmSucceeded`: trusted read-back / reconciliation confirms success; transition to `succeeded`.
- `ConfirmNotApplied`: trusted observation confirms the action did not occur; transition to `retry_waiting`.
- `ConfirmFailed`: a human or trusted reconciliation confirms terminal failure; transition to `failed`.
- `AuthorizeReplay`: a human explicitly permits replay. It requires `duplicate_side_effect_risk_acknowledged=true`, records the acknowledgement and rationale, then schedules one manually authorized attempt.

A manual retry preserves the original Job and idempotency key and adds a new immutable Attempt row. The manual authorization permits one claim even if `max_attempts` was reached; the total Attempt number remains bounded by the database smallint limit. The next claim consumes the authorization. Operators must review the prior Attempt history and record evidence/risk acknowledgement; manually resetting attempt history or reusing an idempotency key for a different request is not permitted.

Indeterminate resolution is never triggered by ordinary queue polling. If a reconciliation cannot establish success, non-application, or final failure, the Job remains Indeterminate.

### 3.7 Retry, backoff, and idempotency

- Retry is permitted only for a known pre-effect failure, or for a handler explicitly registered `idempotent` whose semantics make replay safe, whose error is marked retryable, and whose automatic attempt budget remains.
- Retries use capped exponential backoff and retain each claim in `job_attempts`. `max_attempts` bounds automatic attempts; when exhausted before an external action, the Job becomes `failed`. An exhausted attempt after an uncertain external effect becomes `indeterminate`, not a terminal guess.
- `retry_waiting` is distinct from `indeterminate`; only the former is claimable.
- The idempotency key remains unique within a Tenant. Reuse is accepted only when the original kind, payload, priority, and attempt limit match. Manual retry does not create a new Job or change this scope.
- The persisted retry policy is frozen at first claim. Deployments must not silently change a Job kind's safety class. A Worker registration mismatch leaves the Job unclaimed for operator intervention.

### 3.8 Outbox and consumer deduplication

State changes and corresponding events are inserted in the same PostgreSQL transaction. The event keys are deterministic per Job, transition, and Generation/resolution. Relevant types include:

- `job.lease_lost`
- `job.retry_scheduled`
- `job.indeterminate`
- `job.reconciled`
- existing `job.queued`, `job.started`, `job.succeeded`, `job.failed`, and `job.cancelled`

Outbox delivery remains at-least-once. A consumer must call `record_outbox_consumption` inside the same transaction as its own effects. The `(Tenant, consumer, event)` receipt is unique; a duplicate receipt returns `false`, so the consumer must skip repeating its effects. No external dispatcher or broker is introduced in this slice.

## 4. Current schema and Rust contracts

Migration `0016_jobs_worker_outbox.sql` creates:

| Table | Responsibility |
| --- | --- |
| `jobs` | Tenant-scoped queue, schedule, idempotency, retry budget, cancellation, current owner/lease/Generation, and final outcome |
| `job_attempts` | History for each claim, including owner/Generation, frozen retry policy, external-start marker, and terminal Attempt outcome |
| `event_outbox` | Durable transactional event envelopes and fenced delivery state |

Migration `0017_jobs_retry_safety_indeterminate.sql` adds the retry policy, external-effect marker, `retry_waiting` / `indeterminate`, immutable resolution records, and consumer receipts. Its Down migration refuses to remove the new semantics while unresolved Indeterminate Jobs/Attempts remain.

Rust APIs live in `src/jobs.rs`:

- `enqueue_job` / `enqueue_job_in`: transaction-aware enqueue with idempotency and `job.queued` Outbox append.
- `JobRegistry::register(kind, retry_safety, handler)`: explicit per-kind contract.
- `JobContext::begin_external_operation`: fenced durable marker before any external side effect.
- `JobWorker::run_once` / `run`: claim and execute registered kinds only.
- `resolve_indeterminate_job`: explicit reconciliation/human resolution and auditable manual retry decision.
- `record_outbox_consumption`: transactional consumer receipt for deduplication.
- `claim_outbox_event`, `acknowledge_outbox_event`, and `retry_outbox_event`: fenced Outbox delivery primitives.

Payloads, results, resolution evidence, and Outbox envelopes are bounded JSON objects and reject nested secret-like keys. Handler errors are bounded and redacted.

## 5. Discovery and Operations migration safety

**Accepted:** preserve the Phase 2 invariants before unifying lease implementations.

**Implemented in this slice:** no Discovery Authorization lease fields or write paths are changed. Its UUID `lease_owner`, timestamp comparison, row lock, and Observation/Snapshot/Drift/scheduler transaction remain as-is. Operations Resource locks and target pinning are also unchanged. The separate Job fencing model must not be treated as a migration of those contracts.

## 6. Contract for future domain modules and Extensions

WorkPlan / Maintenance, Reconciliation, IPAM Provider, Plugin, and any future domain handler must:

1. register each kind with an explicit reviewed `JobRetrySafety` declaration;
2. validate the kind-specific payload and authorization/target identity;
3. use the stable tenant-scoped idempotency key for replayable requests;
4. call `begin_external_operation` and wait for its commit before issuing an external side effect;
5. pass the Generation to an external target that supports fencing, otherwise revalidate target identity and verify uncertain outcomes;
6. return success only after the effect is verified sufficiently for the declared policy;
7. leave unknown outcomes Indeterminate and use a reconciliation/read-back process or audited human resolution rather than ordinary retry;
8. persist any domain state change and its Outbox event in the caller's transaction, and make consumers deduplicate with transactional receipts.

The handler registry is not a capability/authorization system. Registering a handler does not grant a Tenant permission to invoke it. Any future API, Worker routing, Plugin boundary, and domain service must independently enforce Tenant / Principal / Resource policy and approvals appropriate to the operation.

## 7. Proposed follow-up work

- Register production domain handlers at Core startup, only after their target-specific safety contracts and authorization checks are reviewed.
- Add narrowly scoped public Job APIs with tenant/principal policy checks when a concrete user-facing workflow exists.
- Add a dedicated reconciliation scheduler/worker and evidence model beyond the manual resolution primitive.
- Add Worker concurrency limits, per-Tenant fairness/quotas, metrics, health/readiness, graceful shutdown/drain, and policy-mismatch operational visibility.
- Design the incremental migration of Discovery and Operations leases toward a common owner-node/Generation model, retaining their current stale-owner guarantees.
- Add a concrete Outbox dispatcher and consumer receipt retention/poison-event policies when a real consumer is selected.

## 8. Open decisions

- Whether backoff requires jitter or server-directed retry times; current implementation uses capped exponential backoff.
- Job priority fairness, per-Tenant quotas, queue saturation/backpressure, payload/Attempt/resolution retention, and archival.
- Resource-scoped concurrency keys and cancellation deadlines.
- Outbox ordering, partitioning, retention, poison-event handling, and consumer receipt cleanup.
- How Worker Core-node identity and database failover assumptions fit the future common cross-subsystem lease contract.
- Which downstream device/Provider protocols can enforce a real external Generation fence.

## 9. Verification

The implementation tests must separately establish pre-boundary retry, idempotent lease-loss replay, `reconcilable` / `non_replayable` Indeterminate behavior, non-claimability of Indeterminate, resolution outcomes, one-time manual retry authorization, immutable Attempt history, transactional Outbox state/event updates, consumer receipt deduplication, migration Up/Down/re-Up, and Phase 2 Discovery / Operations regressions.

Only commands actually run for the current commit are reported in the Draft PR and Phase 2 integration status. Unit/database tests do not imply sustained multi-Core behavior or live-device correctness. No live external device is changed by the disposable PostgreSQL integration suite.
