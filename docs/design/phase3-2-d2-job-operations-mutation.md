# Phase 3.2-D.2 — Job / Operations Mutation Integration

**Status:** D.2-A design accepted. D.2-B ownership / direct Operations recovery was delivered in merged PR #12. D.2-C Job-to-Operations handoff was merged in PR #13 on 2026-12-07. D.2-D's first typed MTU Job Handler is implemented on the PR #14 Draft branch. The 2026-12-19 disposable PostgreSQL / two-Core / real-Agent campaign covers normal Apply / Verify, guarded compensation, admission checks, post-write response-loss Recovery, Indeterminate Rollback, live Job-versus-Direct-Operations contention, and fail-closed Identity / Epoch / ledger recovery refusal. The production Handler remains limited to one Resource and one typed MTU action. Its full stage-by-stage interruption matrix and the remaining Maintenance, Direct Operations Resolution, partial multi-action recovery, and infrastructure stress gates remain open. Both production mutation settings remain default-off and production release remains **Blocked**. See [D.2-D first mutating Job Handler](./phase3-2-d2-d-first-mutating-job-handler.md) and [D.2 release-gate verification](./phase3-2-d2-release-gate-verification.md).

**Baseline:** `main` at `d96faf37f473b8a3415ed68d1c5e054db8a10328`; D.1 implementation at `683d7c007e7e4970825ca3bb12bb80003e120ca2`.

**Related implementation PRs:** [#12 — merged; D.1 / D.2-A / D.2-B](https://github.com/Marusoftware/Marron/pull/12) · [#13 — merged; D.2-C](https://github.com/Marusoftware/Marron/pull/13).

This document preserves the D.2-A design and D.2-B / D.2-C implementation history. D.2-B is recorded in [Resource Execution Ownership Registry and Operations Recovery](./phase3-2-d2-b-resource-execution-ownership-recovery.md); D.2-C is recorded in [Atomic Job to Operations Ownership Handoff](./phase3-2-d2-c-atomic-job-operations-handoff.md). The first D.2-D Handler and its current verification boundary are recorded separately in [the D.2-D implementation record](./phase3-2-d2-d-first-mutating-job-handler.md).

## 1. Decision

Do not register a mutating Job Handler yet. The current two-lock interlock correctly rejects a Job calling Operations Apply while the Job owns its Resource lease. Removing that rejection or deleting and reacquiring locks would create an unsafe path.

The recommended target is a PostgreSQL-backed **Resource Execution Ownership Registry** with exactly one owner per `(tenant_id, resource_id)`. Job lease state and Operations Run state remain separate authorities. The registry unifies only Resource ownership and supports an atomic owner transition from Job Attempt to Operation Run.

The registry alone is not sufficient. Operations Runs also need durable lease fencing, crash recovery, and an Indeterminate state that retains Resource ownership. The present Operations Run lifecycle does not provide those guarantees. Implementing the handoff before that recovery contract would allow an expired Operations lock to be reused while the previous Run remains unresolved.

## 2. Implementation findings at the D.2-A baseline

This section is a snapshot of the code before D.2-B. The follow-up implementation and current owner model are described in [the D.2-B record](./phase3-2-d2-b-resource-execution-ownership-recovery.md).

### 2.1 Job / Worker

- `JobContext::begin_external_operation_for_resources` is implemented in `src/jobs.rs`. It locks the WorkPlan and Task, validates the immutable Task-to-Job binding and exact target Resource set, locks the current Job claim, checks cancellation and the original WorkPlan requester’s `jobs:execute` permission, evaluates Effective Protection, checks active Operations locks, inserts `job_resource_locks`, and writes the Attempt external-start marker in one transaction.
- An active Maintenance owned by the same WorkPlan and Resource selects `maintenance:execute`; otherwise the boundary selects `jobs:execute`. A Resource Job lease starts with an infinite expiry so a Worker crash cannot make the Resource immediately available.
- `JobWorker` uses the Job lease owner and generation as a fencing check. Heartbeats renew the Job lease and its Resource leases. Expired non-replayable work after the external-start marker becomes Indeterminate and retains its Resource lease. Explicit Job resolution controls release or authorized replay.
- `resource.state.collect` uses this boundary for a read-only, idempotent Adapter state read. Its contract and behavior must remain unchanged.

### 2.2 Operations

- `create_plan`, `preview_plan`, and `approve_plan` own Plan creation, Preview, the Plan digest, and Approval history in `src/operations/mod.rs`.
- `approve_plan` requires a different Principal from `requested_by_principal_id` and binds the decision to the submitted Plan digest. `start_run` accepts an approval only when its digest matches the current Plan digest. A new Preview changes the digest and causes old approvals to stop matching.
- `apply_plan`, `verify_plan`, and `rollback_plan` each call `start_run`. `start_run` locks the Plan and target Resources, checks Plan state, digest and expiry, checks Approval for Apply, reevaluates Effective Protection, rejects active Job Resource locks, and inserts the Operation Run plus `operation_resource_locks` in one transaction. Adapter calls start after that transaction commits.
- The HTTP routes in `src/httpapi.rs` additionally check Principal permissions. Apply requires `operations:apply`, `discovery:read`, `devices:apply`, and `devices:config`, plus `devices:backup` when the Plan requires backup. Verify and Rollback have their own route-level action checks. An internal Job caller must explicitly preserve these checks; calling the Operations service function directly does not run the HTTP route checks.
- `operation_resource_locks` uses a 15-minute expiry and a process heartbeat renews it every 60 seconds. The Run table currently permits only `running`, `succeeded`, `partial`, and `failed`. It has no Indeterminate state, no Job Attempt / generation binding, and no Operations resolution record.
- Apply, Verify, and Rollback each release their Operations locks when their individual call finishes. Therefore a Job orchestration that invokes those phases separately would leave an inter-phase window in which another Operation or Job could acquire the Resource.

### 2.3 The current lock boundary

`job_resource_locks` and `operation_resource_locks` are separate tables, each with a primary key on `(tenant_id, resource_id)`. Current acquisition paths serialize on the Resource row before checking the other table and writing their own lock. This is why normal Job and Operations entry points reject conflicting ownership across Core processes.

The tables do not provide a single database constraint spanning both ownership types. A safe handoff therefore needs one transaction, a consistent Resource-row lock order, and a durable way to identify the exact previous owner. Application mutexes cannot provide this guarantee across Core processes.

### 2.4 Crash and Indeterminate gap in Operations

Operations Run creation commits before Adapter execution. If Core exits or a request future is aborted after that commit:

1. The `operation_runs` row can remain `running` indefinitely.
2. The process heartbeat stops, so the 15-minute `operation_resource_locks` lease eventually expires.
3. `start_run` permits an expired lock row to be replaced by a later Run.
4. There is no Operations recovery worker that marks the old Run Indeterminate or retains its Resource ownership for reconciliation.

This is unsafe for a mutating Job. The Job Worker can correctly mark its own Attempt Indeterminate, but it currently has no durable reference to the Operation Run and cannot mark that Run or its lock Indeterminate. The Job and Operations states can consequently disagree.

The Job Worker also aborts a handler after lease loss or heartbeat failure. An Adapter request already sent to a device cannot necessarily be recalled. The safe response to an uncertain result is to stop further work and retain Resource ownership until the external state is reconciled.

### 2.5 Maintenance and Protection

The default Protection snapshot denies `operations:apply`. The Maintenance snapshot adds `maintenance:execute` while retaining the default denial for `operations:apply`. The Job external-start boundary understands this Maintenance-specific action, but Operations `start_run` currently checks `operations:apply`; consequently, the current Operations Apply path remains denied while that Maintenance Protection is active.

A Job Operations path must define a Maintenance-specific authorization branch. It may use `maintenance:execute` only for a confirmed Active Maintenance that belongs to the same WorkPlan and Resource. Other active Protection owners remain deny-monotonic. Scheduled or confirmation-pending Maintenance is not executable. Emergency Maintenance start remains a separate, explicit human action with its reason and authorization.

## 3. Resource ownership options

| Option | Benefits | Limitations | Decision |
|---|---|---|---|
| Merge Job leases and Operations locks into one execution model | One authority can prevent conflicting owners across all Core instances. | Job Worker leases and Operations Run leases have different lifetimes and recovery semantics. Merging their state machines would conflate scheduling with device execution. | Unify Resource ownership only; keep Job and Operations state machines separate. |
| Transfer between the existing two lock tables in one PostgreSQL transaction | A transaction can create the Operations lock and remove the Job lock atomically. With all Resource rows locked in stable order, other compliant transactions cannot observe a committed gap. | No declarative uniqueness constraint spans both tables. Every writer must obey the same locking protocol. It does not solve the Operations crash / Indeterminate gap or the inter-phase gap. | A useful transition technique, but insufficient as the long-term ownership model. |
| Shared Execution Ownership Registry | One row per Tenant / Resource provides a database-enforced single owner. A handoff updates the owner of the same row. Recovery and Indeterminate state are represented in the same authority. | Requires a migration and changes to Job, Operations, Protection, Maintenance, and all lock readers / writers. | **Recommended.** |
| Process-local mutex or Lock deletion followed by a separate acquisition | Simple to implement locally. | Does not coordinate multiple Core processes and creates a race or lock gap. | Reject. |

The registry is the only recommended direction. It must be the source of truth for Resource ownership; a wrapper around the two existing independent lock tables would not meet the database-enforced single-owner requirement.

## 4. Recommended ownership contract

### 4.1 Registry model

Introduce a canonical Resource ownership record keyed by `(tenant_id, resource_id)`. It should identify:

- owner kind: `job` or `operation`;
- the exact owner identity: Job ID plus Attempt / Job generation / lease owner, or Operation Run ID;
- a monotonically increasing ownership generation / fencing token;
- owner state: at least `active` or `indeterminate`;
- acquisition and heartbeat timestamps, plus lease expiry for live-owner monitoring;
- the initiating WorkPlan / Task / Job relationship for audit and recovery where applicable.

Tenant-composite foreign keys must bind every owner and Resource to the same Tenant. A check constraint must make the owner identity mutually exclusive. The unique Resource key is the database boundary that prevents two committed owners.

An expired timestamp must not by itself make an unresolved owner available. Recovery first changes an expired active owner to `indeterminate`; only an explicit, evidence-backed terminal resolution may release or transfer it. An Indeterminate owner has no automatic expiry.

### 4.2 Atomic Job-to-Operations handoff

The handoff transaction must:

1. Lock the WorkPlan and Task and validate their lifecycle and immutable Task-to-Job link.
2. Lock the Operation Plan and verify same-Tenant scope, exact Resource set, current digest, unexpired Preview, and allowed Plan state.
3. Lock and validate the exact Job / Attempt claim, including `lease_owner`, Job generation, Attempt number, live `lease_until`, and cancellation state.
4. Lock all target Resource rows in sorted UUID order. Recheck requester permissions, Operation-specific permissions, Effective Protection, Maintenance scope, and the existing owner identity under those locks.
5. Insert the Operation Run and its Job correlation in the same transaction.
6. Change each registry row from that exact Job generation to that Operation Run. Require the affected row count to equal the complete target set; otherwise roll back the transaction.
7. Record the Job external-start boundary and Audit / Outbox metadata in that transaction, then commit.

No Adapter call may occur inside the transaction. The registry row changes owner in place, so there is no committed ownerless interval and no committed duplicate owner. A stale Job generation cannot perform the handoff because the transaction validates the current claim and the current registry owner.

All callers must follow one lock order. The implementation should standardize it as WorkPlan, Maintenance owner root when applicable, Task, Job / Attempt, Operation Plan, sorted Resource rows, then Execution Ownership rows and Protection Request rows. Direct Operations calls omit the WorkPlan / Job locks but retain the relative Plan-before-Resource order. Every existing writer and reader must be updated before the registry becomes authoritative.

### 4.3 Return, continued phases, and release

Apply, Verify, and Rollback must share one Job-owned execution session. When one phase completes, persist its Run / Step result and atomically return the registry owner to the exact still-current Job generation. The Job can then start the next phase through another atomic handoff. Do not release and reacquire between phases.

If the Job lease is no longer current, the old Worker must not receive ownership back, start another phase, or release the Resource. Keep the Operation Run and registry owner Indeterminate until resolution. On final known success or a known safe failure, release the registry ownership in the same transaction that commits the terminal execution result and Job state.

Direct Operations API calls use the same registry with an Operation Run owner. This keeps the existing API and Job path under one Resource exclusion rule.

### 4.4 Recovery and fencing

Before enabling mutation, Operations needs:

- an `indeterminate` Run state and a resolution history with actor, rationale, evidence, and Audit;
- durable Operation Run ownership generation / lease metadata and a Run-to-Job Attempt binding for Job-originated runs;
- an external-effect boundary persisted before the first mutating Adapter call;
- recovery on every Core deployment, coordinated by PostgreSQL row locking / `SKIP LOCKED`, not process-local state;
- recovery that marks the linked Job, Attempt, Operation Run, and registry owner consistently when a Job lease expires after handoff;
- equivalent recovery for a direct Operations Run whose execution lease expires;
- no automatic lock reclamation while either the Operation Run or its Job is unresolved.

The Job recovery transaction must update the linked Operation Run and ownership registry before another Worker can claim new work. Job resolution must refuse to clear a Resource while its linked Operation Run remains Indeterminate. Operations resolution must likewise preserve the Job / Task relationship and cannot silently mark a Job successful when the operation result is still unknown.

Local fencing can prevent a stale Worker from starting later Adapter steps and from changing database state. It cannot recall a device command that was already accepted by a remote endpoint. Such an outcome remains Indeterminate and keeps the Resource fenced until observed state and evidence support a resolution.

## 5. Approval, Policy, and identity

### 5.1 Requester and executor

- `work_plan_task_jobs.requested_by_principal_id` remains the immutable human initiator.
- The Worker is the executor. It must not construct an `AuthContext` that impersonates the requester and then claim that the requester performed the operation.
- Operation Run records need an explicit execution origin and Job / Attempt / generation reference. Preserve the initiating Principal separately from the Job executor identity. System-generated Audit entries use a null human actor and include requester plus Job / generation metadata.
- Plan creation, Preview, and Approval retain their existing Operations ownership and Audit semantics.

### 5.2 Approval

- An Operation Approval is a human decision recorded by `approve_plan`; a Job, Task, assignment, or existence of a WorkPlan is never an Approval.
- The approver must remain a different Principal from the Plan requester.
- Approval is tied to the exact Plan digest. A changed target, Plan, Adapter Preview, authorization target, or precondition that changes the digest requires a new Approval.
- A Job cannot approve its own Plan and cannot manufacture an Approval from a WorkPlan assignment.
- The initial mutation Handler should accept only an existing, current Plan with its Preview and any required Approval already complete. The current Job state model has no `awaiting_approval` state. Job-driven Plan preparation followed by a human approval wait requires a separate state / event design before it can be added.

### 5.3 Apply-time authorization

Immediately before ownership handoff, recheck both Principal permissions and Effective Protection under the Resource locks. Preserve the Operations route permission set for the selected phase, including backup, discovery-read, device-apply, device-config, and device-verify permissions where the phase requires them. The Job's `jobs:execute` grant alone is not sufficient authority to mutate a device.

For normal WorkPlan execution, check the corresponding Operations action. For a matching Active Maintenance, use the explicit `maintenance:execute` Protection path while still checking the executor's normal Operations / device permissions and all other Protection owners. Do not turn Maintenance into a blanket Apply override. Emergency Maintenance start is not delegated to a Job.

### 5.4 Retry and cancellation

- A mutating Job Handler starts with `non_replayable` retry safety. A timeout, Worker crash, cancellation, or lease loss after the handoff becomes Indeterminate.
- Reuse Approval only while the Plan digest is unchanged, the Preview is still current, and the required Approval remains recorded for that exact digest.
- A retry must not repeat Apply after a successful or partially successful Apply. It must resume from the persisted Operation state or require explicit Verify / Rollback resolution.
- Replay after an Indeterminate result requires explicit human resolution and risk acknowledgement under the existing Job policy, plus reconciliation of the linked Operation Run. An unreviewed Job retry cannot clear the Operation owner.
- Cancellation before ownership handoff may cancel normally. Cancellation after handoff is an uncertain external outcome and retains ownership until reconciliation.

## 6. State ownership and projection

| Layer | Authoritative state | Meaning |
|---|---|---|
| Job | queued, running, succeeded, failed, cancelled, indeterminate; Attempt, generation, retry policy | Worker orchestration and the current execution attempt. |
| Operations Plan / Run | Plan status, digest, Approval, phase Run and Step results | Whether the requested device operation was applied, verified, rolled back, failed, or remains uncertain. |
| WorkPlan Task | Task status and immutable Task Attempt / result projection | Business progress. Job events project Automated Task state through Outbox. |
| WorkPlan Verification Task | Human Task Attempt and explicit outcome | Human verification. It is not satisfied by Job success or Apply success. |
| Resource Execution Ownership | owner kind, owner identity, generation, active / indeterminate state | Exclusive permission to perform work on the Resource. |

Required state behavior:

- Job `succeeded` means the Handler's declared Operation workflow completed. It does not itself mean Apply succeeded or that the WorkPlan is complete.
- Apply success followed by Verify failure remains an Apply Run success plus a Verify Run failure; the Plan becomes `verification_failed`. The Job / Automated Task reports the workflow failure and must not report success. A known failed verification may lead to an explicitly authorized Rollback; an uncertain verification becomes Indeterminate.
- A successful Rollback records a successful Rollback Run and a `rolled_back` Plan, but the Job / Task still reports that the requested change did not complete as intended.
- A Worker timeout or lease loss after the external boundary makes the Job and linked Operation Run Indeterminate and retains the registry owner. No dependent Task or WorkPlan close-out may treat it as complete.
- When all required non-Verification Tasks succeed and required Verification Tasks exist, the existing projection moves the WorkPlan to `verification`. A human must complete those Verification Tasks; only then can WorkPlan close-out complete.
- Attempts and Operation Run Steps retain phase evidence. Task results remain bounded projections. Outbox receipts and Audit continue to be written transactionally; no external command or large secret-bearing Adapter payload is copied into Job evidence.

## 7. Migration and compatibility requirements

Migration `0022_resource_execution_ownership` accounts for existing Job and Operation lock rows. It fails rather than choose an owner if both legacy lock tables contain the same Tenant / Resource, and it fails when a legacy Operation lock points to a terminal Run. An expired or incomplete legacy Operation lock set becomes Indeterminate and every Plan target is retained as a fenced owner. Existing Job and Attempt Indeterminate state is preserved.

The Up migration preserves Tenant-composite foreign keys, Resource uniqueness, a persistent per-Resource generation counter, and unresolved state. Legacy lock names remain read-only compatibility views. The Down migration refuses while Registry rows, generation history, resolution history, Operation Run fencing / external-effect history, or new unified-owner conflict records cannot be represented by the old schema. It does not delete Job / Operation history or release an owner to make rollback succeed.

All lock consumers must migrate together: Job acquisition / renewal / recovery / resolution, Operations Apply / Verify / Rollback, manual Protection, Maintenance start / resume, and any conflict queries. `resource.state.collect` must continue using the same Resource-scoped boundary and remain read-only. Unregistered Task kinds remain fail-closed.

## 8. Implementation sequence

1. **D.2-A — Design (this document):** accepted shared ownership direction, authorization contract, crash behavior, state mapping, and migration constraints.
2. **D.2-B — Ownership and recovery foundation (implemented; merged in PR #12):** adds the Registry, persistent Resource generations, legacy-lock migration / read-only views, direct Operation Run fencing / Indeterminate / resolution, Core recovery worker, and unified lock readers / writers. The configured PostgreSQL 18 migration and runtime integration suite passed for that increment. Multi-process Core crash campaigns and exhaustive simultaneous Job / Operations acquisition stress remain release gates.
3. **D.2-C — Operations Job API (implemented and merged in PR #13):** adds the transactional Job-to-Run handoff and atomic return, keeps ownership across Apply / Verify / Rollback, and connects Job / Run resolution and Audit / Outbox evidence. The PostgreSQL integration case also verifies that a failed Verify is recorded independently and proceeds to Rollback while the Job retains the complete Resource set between phases. At merge time, all 21 configured PostgreSQL integration cases passed against the disposable PostgreSQL 18 container; the later release-gate campaign and its 22-case result are recorded separately.
4. **D.2-D — First mutating Handler (implemented on PR #14):** registers one explicitly typed MTU Task kind behind a separate default-off registration gate and uses an existing current Plan and human Approval. Arbitrary Adapter commands and automatic Approval remain outside the Handler contract. Its incomplete real-Agent and crash-recovery evidence remains a production release gate.

The D.2-D development implementation may proceed behind its default-off gates. Do not enable production mutations until D.2-B, D.2-C, and the new Handler pass the concurrency, multi-Core, stale-generation, crash-recovery, Protection / Maintenance, Approval invalidation, Rollback, Indeterminate, and Tenant-isolation checks below and the outstanding release gates in [the D.2 verification record](./phase3-2-d2-release-gate-verification.md) are closed.

## 9. Required verification before mutation is enabled

- Simultaneous Job and direct Operations acquisition for the same Resource, including multiple Resources and multiple Core processes.
- Atomic Job-to-Run handoff and Run-to-Job return; no committed ownerless or double-owned state.
- Expired / stale Job generation and Worker stop before, during, and after Adapter dispatch.
- Core restart with a live or expired Operation Run lease; recovery to Indeterminate with ownership retained.
- Direct Operations Run crash and resolution; Job-linked Run crash and joint Job / Run resolution.
- Apply / Verify / Rollback transitions, Apply success plus Verify failure, and Rollback failure.
- Requester / executor authorization, distinct human Approval, changed digest, expired Preview, and retry with old Approval.
- Policy denial, other Protection owner denial, normal Maintenance, unconfirmed Maintenance, emergency-start boundary, and cross-Tenant references.
- Cancellation before and after handoff; retry and replay rules; Task Verification and WorkPlan close-out.
- Audit, Outbox, Job Attempt, Operation Run Step, evidence, and migration Down refusal with unresolved ownership.

For D.2-B implementation status and verification history, see [the D.2-B implementation record](./phase3-2-d2-b-resource-execution-ownership-recovery.md). For the D.2-C transaction and verification results, see [the D.2-C implementation record](./phase3-2-d2-c-atomic-job-operations-handoff.md). The [D.2 release-gate verification record](./phase3-2-d2-release-gate-verification.md) tracks the remaining multi-process and multi-Core failure campaigns.

## 10. Plugin Handler boundary

Future Plugin Handlers must call the same Core-owned Operations Execution service and Resource Ownership Registry. They may submit typed Operation intent and consume bounded results; they cannot call device Adapters directly, write lock tables, create Approval records, choose arbitrary Resource IDs outside the Task scope, or resolve Indeterminate ownership without Core authorization. Plugin installation, activation, and declared capabilities do not grant `operations:apply` or `maintenance:execute`.

## 11. Deferred implementation details

- The D.2-B SQL representation is in Migration `0022`: `resource_execution_ownerships` is the sole writable owner table, while the old lock names are read-only compatibility views. Any remaining external reader must be checked before deployment.
- A Job approval-wait state is not present. Initial Job mutation is restricted to an already prepared and approved Plan; asynchronous approval waiting is a separate extension.
- Direct Operations Run resolution is implemented in D.2-B. D.2-C adds Job-originated Run recovery and atomic coordination with Job resolution. The direct Operations resolver continues to refuse Job-originated Runs, and neither resolver may release a Resource while the other side remains Indeterminate.
- Device-side fencing is adapter / protocol dependent. Until an already dispatched command can be proven stopped or completed, the Core must retain Indeterminate ownership and require observation / evidence.

## 12. D.2-D first mutating Handler

The first implementation is limited to one Linux interface MTU change through the existing Operations and enrolled Device Agent path. It has independent Handler-registration and Adapter-mutation gates, requires the current approved Plan digest and a distinct human approver, and declares the Job NonReplayable. The implementation, two gate variables, typed Task schema, Recovery behavior, test results, and remaining release gates are recorded in [D.2-D first mutating Job Handler](./phase3-2-d2-d-first-mutating-job-handler.md).
