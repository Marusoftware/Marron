# Phase 3.3-E — WorkPlan Task / Job / MTU Handler Integration

**Status:** Implementation and scoped PostgreSQL integration verification complete. Live Device Agent execution remains unverified.
**Base:** `22882bf1b27db9cd018fd37fc304fe4637a7958f` (Phase 3.3-D).
**Branch:** `codex/phase3-3-e-workplan-job-mtu-integration`.
**Scope:** One Tenant, one Resource, one Linux Native Interface, and one `configure-interface` MTU mutation using the existing `resource.interface.mtu.set` Job Handler.

## 1. User-controlled execution sequence

Phase 3.3-D still owns Preview, canonical Plan Digest, and human Approval. Approval alone creates no WorkPlan Task and enqueues no Job.

The operator explicitly creates and plans a WorkPlan with exactly one target Resource and a responsible assignee. The approved Reconciliation Task is then created with:

`POST /api/v1/reconciliations/{reconciliation_id}/work-plan-task`

The request carries `work_plan_id`, `expected_work_plan_version`, and a client-generated `client_request_id`. Creation is idempotent for the same request identity and payload. It requires the current approved Plan and Preview, unchanged D provenance, `workplans:write`, and `operations:apply` authority. The transaction inserts one required Automated Task, an immutable binding to the exact Reconciliation / Plan / Preview / Desired State / Authorization / Interface identities, a WorkPlan event, and the `ready_to_execute` Reconciliation transition. The Task payload contains only `operation_plan_id` and `plan_digest`.

The operator starts the WorkPlan and separately enqueues the Task through:

`POST /api/v1/work-plan-tasks/{task_id}/jobs`

The existing Job Registry, Outbox, Job Attempt model, and Resource Execution Ownership handoff are reused. The enqueue transaction revalidates the exact approved Plan and Approval, binds the Job to the Task, and moves Reconciliation to `executing` atomically. Repeated enqueue requests return the existing Job. Enqueue does not execute an Operation inline.

## 2. MTU Handler and execution boundary

The existing `resource.interface.mtu.set` Handler accepts only the fixed Plan ID and Digest payload. It checks the immutable Task / Job relationship, one Resource target, Linux Native Authorization, one interface, one typed MTU value, and the exact approved Plan / Preview / Approval. The Plan must describe one `configure-interface` MTU operation with valid validation results and backup / rollback support.

The Handler obtains the existing Resource Execution Ownership reservation and calls the existing Operations Job Apply path, followed by Operations Verify. The Operations layer keeps direct execution of Reconciliation Plans unavailable and rechecks approval, policy, Discovery Authorization, source evidence, Preview, and Resource protection at the Job handoff and external execution boundaries. The ownership handoff keeps the same Job / Attempt / generation fence through the Operation Run.

When Verify succeeds, the Handler records the exact successful Apply and Verify Run IDs together with the Job Attempt and generation. The same transaction moves Reconciliation to `verification_pending` and creates its durable read-back lease. The Operation Plan must still be verified against the bound Digest and Preview.

The Handler retains the existing rollback behavior for a known Verify failure when rollback is supported. A Job with an ambiguous external outcome remains `indeterminate` under the existing NonReplayable policy. It is never automatically replayed. The operator must use the existing Job resolution endpoint and evidence requirements. A `confirmed_succeeded` resolution schedules read-only verification. A `confirmed_not_applied` resolution follows the existing explicit retry path, while the Reconciliation returns to `executing`. A terminal failed or cancelled Reconciliation Task cannot reuse its old Plan approval for a new execution. A new Preview and Approval are required.

## 3. Post-Apply read-back and convergence

The Core runtime starts a separate Reconciliation Verification Worker. It claims durable read-back work with a database lease and monotonically increasing generation. An expired worker cannot commit after another worker has reclaimed the lease.

The worker performs a fresh read through the exact captured Discovery Authorization. Both the Observation's `observed_at` and `received_at` must be later than the post-Apply verification start. A successful Observation must have a matching persisted Snapshot. The target interface name must resolve exactly once, and its MTU must be a valid integer from 576 through 65535 that matches both the captured Desired State and the normalized network MTU.

The fresh evidence is passed through the existing Drift reconciliation path. A matching Desired State resolves the original `/network/mtu` Drift. A mismatch becomes `conflict`. Before committing `converged`, the worker locks and rechecks the immutable binding, current Plan / Preview, Desired State version and digest, Inventory Interface identity, Discovery Authorization state / fingerprint / target, source Drift status, and the exact latest post-Apply Observation / Snapshot. Any changed or inconsistent evidence prevents convergence.

Read-back errors retain `verification_pending` and reschedule the durable lease with capped exponential backoff. This includes unavailable or changed Discovery Authorization and unsuccessful Discovery. The latest bounded error is stored on the lease for diagnosis. The WorkPlan cannot be completed, failed, or cancelled while this Reconciliation remains in `executing`, `verification_pending`, or `indeterminate`. Restoring valid read-only Discovery evidence allows the worker to continue. No retry path recreates or replays the mutation Job.

## 4. WorkPlan cancellation and Task resolution

Before Job enqueue, cancelling the WorkPlan or approving a required Task skip updates the pending Task and its `ready_to_execute` Reconciliation to `cancelled` in the same transaction. This prevents an approved but abandoned Task from remaining executable. WorkPlan failure and cancellation are rejected while a Task is running or indeterminate. Generic WorkPlan Task resolution cannot override an immutable Reconciliation Task binding. Its Job must be resolved through the linked Job resolution workflow.

Once Job execution has begun, the operator must resolve the Job's execution state first. The WorkPlan cannot be cancelled while a Task remains running or indeterminate. Verification after a successful Job remains owned by the Reconciliation Verification Worker.

## 5. Migration and release gates

Migration `0029_phase3_3_e_workplan_job_mtu_integration` adds the immutable Task binding and durable verification lease, extends the database Task payload guard, and adds the Reconciliation state transitions needed for enqueue, post-Apply verification, and human resolution. Its Down migration refuses to remove binding or verification history. When no such history exists, Down restores the prior Phase 3.3-D guards and constraints.

The mutation release gates remain default-off. Job Handler registration requires the exact opt-in `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1`. Linux Native Device Agent mutations separately require `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1`. Both controls remain independent, and no approval or WorkPlan action enables either gate.

## 6. Scope boundaries

- One Tenant, one Resource, one Linux Native Interface, and one MTU mutation only.
- No automatic WorkPlan Task creation on approval and no automatic Job enqueue on Task creation.
- No arbitrary shell, script, playbook, multi-action payload, or generic mutation execution.
- No mutation Job replay after an ambiguous external outcome.
- No unattended approval and no change to either mutation release gate.
- No user-facing documentation-site update. This is an internal implementation design record.

## 7. Verification

The seven Phase 3.3-E PostgreSQL integration cases cover explicit Task creation without Job enqueue, Task creation idempotency and uniqueness, atomic WorkPlan cancellation, one-time Job enqueue and the Reconciliation execution transition, Indeterminate and human-resolution projections, WorkPlan close guards during post-Apply read-back, and Migration Up / Down / Re-Up including refusal to remove immutable binding history. They use the existing isolated disposable PostgreSQL integration runner. The default Rust test suite and PostgreSQL-backed cases are reported separately because the latter require Docker and a disposable PostgreSQL 18 container.

All seven Phase 3.3-E PostgreSQL integration cases passed. The normal Rust suite, `cargo check --locked`, `cargo clippy --all-targets --locked -- -D warnings`, `cargo test --locked --no-run`, formatting, shell syntax, and whitespace checks passed. These tests validate the database handoffs and state projections with a dormant Job handler. They do not dispatch a real Device Agent mutation or exercise a physical interface. No real Device Agent mutation is part of the integration tests.
