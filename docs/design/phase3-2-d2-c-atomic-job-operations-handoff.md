# Phase 3.2-D.2-C — Atomic Job to Operations Ownership Handoff

**Status:** Implemented and merged in [PR #13](https://github.com/Marusoftware/Marron/pull/13) on 2026-12-07. Merge commit: `ed4a4ba2cd1b9fabd6e82682aa2ed2db19eef276`. PR #12 contains the merged D.1 / D.2-A / D.2-B predecessor work. At merge time, formatting, `cargo check --all-targets --locked`, the standard Rust test suite, and all 21 configured PostgreSQL 18 integration cases passed. Subsequent release-gate checks and remaining limits are recorded in [D.2 release-gate verification](./phase3-2-d2-release-gate-verification.md).

**Date:** 2026-12-08

**Migration:** `0023_job_operations_handoff`.

**Parent design:** [Phase 3.2-D.2 Job / Operations Mutation Integration](./phase3-2-d2-job-operations-mutation.md).

**Previous increment:** [D.2-B Resource Execution Ownership Registry and Operations Recovery](./phase3-2-d2-b-resource-execution-ownership-recovery.md).

## 1. Scope and current boundary

D.2-C connects a WorkPlan Task Job Attempt to an Operations Run through a PostgreSQL transaction. It transfers the existing Resource Execution Ownership rows from the exact Job Attempt to the new Run, and returns those same rows to the Job after each completed phase. The Job, Operation Plan / Run, and WorkPlan Task remain separate state machines.

The Operations entry points are `apply_plan_for_job`, `verify_plan_for_job`, and `rollback_plan_for_job` in `src/operations/mod.rs`. They are internal service functions for a future mutating Handler. D.2-C does not register a production mutating Handler or introduce arbitrary device commands. The D.2-D Handler remains separate work.

## 2. Atomic handoff transaction

The handoff transaction locks and validates in this order:

1. The WorkPlan row and its current Resource target set.
2. Matching Active Maintenance roots, their Protection owner rows, and their Requests, ordered by Resource and root identity.
3. The exact WorkPlan Task.
4. The Job and current Attempt, matching tenant, Job ID, Attempt number, lease owner, generation, unexpired lease, and no cancellation request.
5. The Operation Plan.
6. All target Resource rows in sorted UUID order.
7. The corresponding Resource Execution Ownership rows.

It verifies that the Task is a running Automated Task, that the immutable `work_plan_task_jobs` requester and Task binding still match, and that the Operation Plan Resource set equals the complete WorkPlan target set. The caller-supplied digest must match both the stored digest and a fresh canonical digest calculation. The Plan Preview must be current and unexpired. Apply additionally requires a current Approval from another Principal when the risk policy requires one, and no failed Plan validation item.

The transaction then inserts an `operation_runs` row with `execution_origin='job'` and the exact Job / Attempt / generation binding. It updates every existing Registry row from `owner_kind='job'` to `owner_kind='operation'`, attaches the Plan / Run identity, and increments the monotonic per-Resource `ownership_generation`. Every expected owner row must be updated. An incomplete set, competing owner, stale lease, changed target, or failed database constraint aborts the transaction. The Run, complete ownership transfer, Plan transition, Audit record, and Outbox event commit together.

The same Registry row remains present throughout the transition. A committed handoff therefore has one owner per Resource and cannot expose a gap between Job and Operation ownership.

## 3. Requester authority and external-effect boundary

The immutable WorkPlan Job requester remains the initiating human identity. The Worker is the executor and is not recorded as the requester. System-generated Audit records use a null human actor and carry Job, Attempt, generation, Plan, Run, phase, Resource, and ownership-generation references.

At handoff and again immediately before external work, Core checks the requester's current enabled state and relevant policies for each Resource. Phase-specific checks include Operations Apply / Verify / Rollback, Discovery read, device apply / config / verify, and backup actions as applicable. It also rechecks the exact Discovery Authorization target fingerprints, Plan digest and control fields, Approval for Apply, Plan state and expiry, current Job / Run lease, complete Registry ownership set, Effective Protection, and the matching WorkPlan Maintenance path. `maintenance:execute` is used only for Protection evaluation when the same WorkPlan has an Active Maintenance for that Resource; the requester's normal Operations / device permissions are still required.

When a backup is needed, its Adapter read is preceded by a fresh Job / Run / requester / Resource validation. The external-effect marker transaction repeats the authorization and state checks, sets the transaction-local `marron.protection_model='requests'` compatibility declaration, then commits the Job Attempt marker, Operation Run marker, current lease expiry, Registry heartbeat, Audit record, and Outbox event. Apply / Verify / Rollback Adapter calls occur only after that commit.

Approval is bound to the Plan digest. The existing approval schema has no independent expiry timestamp; the Plan Preview has a 30-minute expiry, and a changed digest requires a new Approval. A different approver Principal is required. Job assignment or WorkPlan presence is not an Approval.

## 4. Ownership and phase lifecycle

| Point in workflow | Registry owner | Operation Run | Job |
|---|---|---|---|
| Before a phase | Exact Job / Attempt | No current phase Run | Running |
| Handoff commit | Operation Plan / Run, retaining Job binding | Running | Running |
| Known phase completion | Same row returned to exact Job / Attempt with a new Resource generation | Terminal phase result | Running |
| Next phase | A new atomic handoff to its new Run | New Run for Apply, Verify, or Rollback | Running |
| Uncertain external result | Operation Run, Indeterminate with infinite expiry | Indeterminate | Indeterminate when the Attempt is ended or recovered |
| Human ConfirmNotApplied | Returned to Job / Attempt with a new generation | Failed with immutable resolution history | Retry may proceed only when the full Job Attempt is safe to retry |
| Human ConfirmSucceeded / ConfirmFailed | Released after both resolution records and state changes are persisted | Succeeded / Failed | Succeeded / Failed according to the human decision |

Each phase has its own Operation Run and Plan lifecycle transition. A completed Apply returns the Registry rows to the Job owner; it does not release the Resource for unrelated work. The next Verify or Rollback transfers those same rows to its Run. The Job Attempt and WorkPlan Task states are not overwritten by an Operation Run result.

The Run lease has its own owner UUID and generation. The Job lease, Attempt generation, Operation Run lease, and per-Resource ownership generation are checked independently. The Resource generation increments at every ownership transfer, including Job-to-Operation, Operation-to-Job, and human ConfirmNotApplied return. A stale Job Worker cannot reacquire a Resource while an Operation owns it.

## 5. Recovery, failure, and human resolution

| Failure point | Recovery behavior |
|---|---|
| Handoff transaction fails before commit | Run insert, Plan transition, Audit / Outbox writes, and every partial Registry update roll back. The Job remains owner. |
| Run committed, no external marker | Recovery fences the expired Run, marks it failed, and returns the complete Registry set to the Job with new generations. A safe Job retry may proceed. |
| External marker committed, Adapter outcome is unknown | The Run and full owner set become Indeterminate. Owners receive infinite expiry. Automatic takeover and retry are blocked. |
| Adapter succeeded but result commit did not complete | The external marker remains. Recovery treats the result as uncertain, preserving the owner until human reconciliation. |
| Known Adapter failure before external marker | The Run is failed and the complete Registry set returns to the current Job Attempt. |
| Human ConfirmNotApplied | Requires non-empty evidence and an Indeterminate Run. Complete Resource ownership returns to the Job with new generations. Earlier Apply / Rollback external effects in the same Attempt must also have an explicit ConfirmNotApplied resolution before whole-Job retry can be classified as safe. |
| Human ConfirmSucceeded / ConfirmFailed | The immutable Operation Run resolution, Job resolution, Audit, Outbox, Plan / Run / Job state changes, and complete Registry release occur in the same transaction. |

When a Job Attempt fails after a successful Apply but before the full workflow completes, the existence of an earlier externally-started Apply or Rollback Run blocks automatic Job retry. An Operation Run that completed successfully is not by itself proof that the overall Job workflow can be replayed. A whole-Job ConfirmNotApplied decision is rejected while an earlier mutation in that Attempt remains unresolved.

Recovery and Resolution include per-Resource ownership-generation information in their Audit / Outbox payloads. A missing, extra, or mismatched owner row blocks the transition; code does not repair ownership by silently selecting a subset.

Direct Operations Run recovery remains available through the D.2-B path. Job-originated Runs are reconciled together with their Job Attempt and Resource Registry. An Indeterminate owner is not released based on lease expiry alone.

## 6. Migration 0023

Migration `0023` adjusts the Registry owner constraint so an Operation owner may retain the immutable Job / Attempt / generation / lease-owner and WorkPlan / Task binding alongside its Operation Plan / Run identity. This lets the same primary-key Registry row move between the two owners without an ownerless intermediate state.

A database trigger validates the Job binding against `work_plan_task_jobs`, and validates an Operation owner against its immutable Job-origin Run binding. A partial index supports lookup by Job Attempt and Operation Run state. The Down migration refuses to remove this relationship once Job-origin Run history or Job-linked Operation owners exist; it does not erase execution history to make downgrade succeed.

## 7. Audit and Outbox

The Job Operations lifecycle persists transactional events for handoff completion, external-effect start, phase completion, pre-effect failure, Indeterminate transition, and human resolution. Payloads identify the Job / Attempt / generation, Plan / Run, phase, Resource set, ownership generations, and whether ownership remains fenced or has returned to the Job. Outbox delivery remains at-least-once and consumers must deduplicate by event key.

## 8. Verification and limits

Implemented checks and integration scenarios include:

- Migration registration and the guarded Down migration.
- Exact Job / Attempt / WorkPlan Task / Plan / Resource binding validation.
- Atomic all-Resource handoff and ownership-generation increments.
- An injected database trigger failure on the second Resource transfer; the Run row and first Resource transfer must roll back.
- A competing handoff while the first Adapter Apply is held open, with one active Run and the complete Operation owner set.
- A stale Job Worker attempting to reacquire Operation-owned Resources.
- Apply success followed by an explicit Verify failure and Rollback invocation; the failed Verify remains a distinct Operation Run result, and the complete Resource set returns to the Job between phases.
- Uncertain Rollback after Verify failure, Indeterminate owner retention, and human resolution.
- Rejection of whole-Job ConfirmNotApplied after an earlier successful Apply in the same Attempt.
- Requester / Approval / Protection / Maintenance / target revalidation before the external boundary.

The PostgreSQL integration case `phase3_job_operations_atomic_handoff_integration` is ignored by default and requires `MARRON_TEST_DATABASE_URL` to name a disposable PostgreSQL database. It must not be run against a live deployment database. `scripts/test-integration.sh` provisions and removes its own disposable PostgreSQL 18 container. At D.2-C merge time, the full script passed all 21 configured integration cases. The standard test suite passed 63 tests with 22 database / capability tests ignored by their default configuration. The later release-gate campaign adds independently executed OS-process races and records its separate results in [D.2 release-gate verification](./phase3-2-d2-release-gate-verification.md).

This milestone does not prove device-side fencing after an Adapter command has been accepted. A database lease can prevent stale database writes and subsequent Core work, but it cannot recall a command already accepted by an external device. If the outcome cannot be established, ownership remains Indeterminate until observed state and human evidence support resolution.

Not implemented in D.2-C: a production mutating Job Handler, automatic Approval, arbitrary command execution, Job-driven Plan creation / approval wait, adapter-side distributed fencing, or a long-duration multi-host Core crash campaign. Those remain separate work and release gates.
