# Phase 3.1 Job, Worker, and Event Foundation

**Status:** Initial implementation on `codex/phase3-job-worker-foundation`
**Reviewed:** 2026-12-04
**Scope:** Durable Core-side work execution primitives. This document is an internal implementation/design record, not a user guide or a claim that Phase 3 HA is complete.

## 1. Status vocabulary

- **Accepted** — an architectural policy or implementation contract selected for this foundation.
- **Proposed** — a direction that fits the architecture but still needs review or implementation evidence.
- **Open** — a decision that must be made before the related capability is enabled or expanded.
- **Implemented** — present in this branch and covered by the verification listed below. A Draft PR is not a merged release.
- **Not implemented** — explicitly outside this foundation.

## 2. Context and boundaries

Phase 2 already provides PostgreSQL-backed Device Discovery scheduling and Operations execution. Discovery Authorization uses a timestamp lease plus an opaque UUID owner token. Its success/failure path locks and validates the exact unexpired owner in the same transaction as Observation, Snapshot, Drift, and scheduler writes. Operations has a separate Resource lock and heartbeat mechanism, with target pinning and Adapter revalidation. These mechanisms do not yet share a generation-based fencing contract.

This foundation adds a reusable durable Job queue and an internal Worker contract without claiming that the old Discovery and Operations ownership models have already been migrated. It also adds a transactional event outbox so a domain change and its event can commit or roll back together.

### Explicit non-goals

- No WorkPlan, Task, Maintenance, or Protection domain implementation. Those accepted future requirements remain in `docs/design/workplan-maintenance.md`.
- No Reconciliation Engine or automatic Desired State remediation. Desired State / Observed State remain separate; Jobs are only an execution substrate.
- No IPAM Provider abstraction or external synchronization.
- No general Plugin Manager/runtime, external process isolation, or plugin distribution/signing.
- No Core HA membership/failover implementation, common lease migration for Discovery / Operations, Jam P2P, Jam autonomous journal, relay, or offline queue.
- No mandatory external broker, event bus, or new infrastructure dependency.
- No public Job HTTP API in this slice. Domain modules can enqueue Jobs through the transaction-aware Rust interface; tenant authorization and public API surface require a separate design.

## 3. Accepted decisions

### 3.1 Persistence and ownership

- PostgreSQL remains the single write authority for durable Jobs and coordination. The database clock (`now()`) is authoritative for claim, lease expiry, renewal, and completion checks.
- Work is claimed at the smallest practical scope: one Job row. `FOR UPDATE SKIP LOCKED` lets several Core processes share the queue without claiming the same eligible row.
- Each claim receives a fresh opaque `lease_owner` UUID and a strictly increasing per-Job `generation`. Both values, plus an unexpired lease, are required for renewal and terminal persistence.
- Heartbeat renewal is time-bounded. A Worker aborts its local handler if renewal returns no current lease, fails, or times out; the lease duration must leave room for both the heartbeat interval and the bounded renewal attempt.
- A lease takeover closes the previous running attempt as `lease_lost` before incrementing the Job generation and creating a new attempt.
- A stale Worker cannot change Job or Attempt outcome state after another Worker has taken ownership. The generation is exposed in `JobLease` so a downstream system that supports fencing can validate it too.
- Lease expiry cannot cancel a command already accepted by an external device. For a target without device-side fencing, callers must revalidate authorization/target identity before consequential phases, verify uncertain results, and avoid blind retries. Marron does not claim exactly-once external side effects.

### 3.2 Job contract

- Job identity is tenant-scoped. `kind` selects an explicitly registered in-process handler; the registry does not dynamically load code or execute arbitrary payload instructions.
- Payload and result are bounded JSON objects. Handlers validate their own kind-specific schema and must not put credentials, tokens, passwords, or private keys in Job payloads or results.
- The persistence boundary rejects nested fields whose names indicate passwords, secrets, tokens, credentials, private keys, API keys, authorization headers, or SNMP community/auth material. This is a guardrail, not a substitute for handler-specific data minimization or secret scanning.
- An optional idempotency key is unique per Tenant. Reuse is accepted only when the original kind, payload, priority, and attempt limit match; otherwise enqueue returns an idempotency conflict.
- The persisted lifecycle is `queued` → `running` → `succeeded` / `failed` / `cancelled`, with retryable failure returning to `queued` after a delay. Terminal states cannot be reopened.
- `max_attempts` is bounded. Retryable errors use exponential backoff with a configured cap. Non-retryable errors and exhausted attempts become terminal failures.
- Every ownership acquisition creates a distinct Attempt row containing attempt number, owner UUID, generation, start/end times, status, and bounded outcome/error data. Completed attempts are immutable.
- Queued cancellation is immediate. Running cancellation is cooperative: a Worker heartbeat propagates a cancellation signal to the handler. Once requested, a failing attempt is cancelled rather than re-queued for retry. If the handler finishes successfully before observing cancellation, the actual successful outcome is retained. Cancellation cannot undo an already-issued external operation; handlers must stop at safe boundaries and report the actual outcome.

### 3.3 Event outbox

- The outbox envelope is tenant-scoped and has an immutable event key, event type, aggregate identity, and JSON payload.
- A domain operation must append its outbox event through the same database transaction that persists the corresponding domain change. `enqueue_job_in` demonstrates this contract for Job creation.
- The outbox is not the security audit log. Existing append-only `audit_events` remains the accountability boundary; a domain service performing a protected action must write its audit event in the same transaction where the existing domain contract requires it.
- Outbox claims have an owner UUID, expiry, and generation. Acknowledgement/retry is accepted only from the current unexpired owner and generation.
- Repeated event keys are idempotent only when the immutable event envelope is identical. Reusing a key for another event is a conflict.
- The outbox is a durable database table, not a delivery guarantee to an external system. Delivery is at-least-once; consumers need deduplication by event identity/key.

## 4. Current schema and contracts

Migration `0016_jobs_worker_outbox.sql` creates:

| Table | Responsibility |
| --- | --- |
| `jobs` | Tenant-scoped queue, schedule, idempotency, retry budget, cancellation request, current lease/generation, and final outcome |
| `job_attempts` | Append-like history for each claim, including owner/generation and terminal attempt outcome |
| `event_outbox` | Durable transactional event envelopes and fenced delivery state |

The migration includes constraints and claim/history indexes. Triggers prevent changing a completed attempt, changing an outbox event's identity/payload, and reopening a terminal Job.

Rust APIs live in `src/jobs.rs`:

- `enqueue_job` wraps its own transaction; `enqueue_job_in` is for a caller's existing transaction.
- `JobRegistry` maps stable kind strings to explicit `JobHandler` implementations.
- `JobWorker::run_once` claims and executes at most one registered Job. `JobWorker::run` provides a poll/shutdown loop for a host that supplies its registry and shutdown signal.
- `JobContext` exposes the current fenced lease, cooperative cancellation, and a lease-current check for consequential handler boundaries.
- `claim_outbox_event`, `acknowledge_outbox_event`, and `retry_outbox_event` provide the fenced outbox dispatcher primitives. No external dispatcher/broker is included.
- A Worker aborts its local handler when it loses the lease or cannot renew because the database is unavailable. Aborting a task still cannot recall an external command already accepted by a device.

## 5. Discovery and Operations migration safety

**Accepted:** preserve the Phase 2 invariants before unifying the lease implementations.

**Implemented in this slice:** no Discovery Authorization lease fields or write paths are changed. Its UUID `lease_owner`, timestamp comparison, row lock, and Observation/Snapshot/Drift/scheduler transaction remain as-is. Operations Resource locks and its target pinning are also unchanged.

**Proposed next step:** define a compatibility adapter for the common lease contract, then migrate one consumer at a time with stale-owner race tests. A common generation service must be introduced without allowing a stale Discovery worker to persist any part of its result or allowing stale Operations work to bypass target revalidation.

## 6. Proposed follow-up work

- Wire specific built-in domain handlers to their owning modules and register them at Core startup. Keep handler capabilities explicit; a generic Job kind must never imply permission to execute infrastructure changes.
- Add tenant/principal authorization and narrowly scoped public APIs only when there is a concrete user-facing Job workflow.
- Add worker concurrency limits, per-tenant fairness/quotas, metrics, health/readiness signals, and graceful shutdown/drain behavior.
- Design the incremental migration of Discovery and Operations leases toward the common owner-node/generation model, including DB failover assumptions.
- Add an outbox dispatcher and consumer receipts when a concrete internal/external event consumer is selected.

## 7. Open decisions

- Whether attempt retry policy is entirely handler-defined or also constrained by a central kind policy; current implementation uses the handler's retryable flag plus the Job attempt limit.
- Whether retry backoff needs jitter and/or server-directed retry times; current implementation uses capped exponential backoff.
- Job priority fairness, per-tenant quotas, queue saturation/backpressure, payload retention, attempt retention, and archival policy.
- Whether Jobs need resource-scoped concurrency keys or cancellation deadlines beyond single-row leases.
- The outbox consumer acknowledgement/receipt contract, event ordering guarantees, partitioning, retention, and poison-event handling.
- Whether an external event transport is ever justified. A broker is not a foundation requirement.
- How workers identify a Core node and how a stable node identity is incorporated into the common cross-subsystem lease contract.
- How to represent an external action whose result is uncertain after Worker/DB loss; never assume retry is safe without idempotency or reconciliation.

## 8. Verification for this slice

The intended PostgreSQL integration suite covers transaction rollback atomicity, idempotent enqueue, retry and Attempt history, expired-lease takeover with a stale Worker completion, cooperative running cancellation, tenant-scoped reads, and outbox acknowledgement. The migration test covers Up / Down / re-Up. Actual command results are recorded in the Phase 3.1 Draft PR and integration status; do not infer a test pass from this design document.
