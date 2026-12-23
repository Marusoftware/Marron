# Phase 3.3-D — Preview, Digest, Approval, and Invalidation

**Status:** Implemented and verified. [Draft PR #21](https://github.com/Marusoftware/Marron/pull/21) is open for review.
**Base:** `810fe9a00143015474c82fb9975ba67b24f7ea18` (Phase 3.3-C PR #19 merge).
**Branch:** `codex/phase3-3-d-preview-approval`.
**Scope:** One Tenant, one Resource, one Linux Native Interface, one `configure-interface` MTU mutation represented by the existing `resource.interface.mtu.set` Handler contract.

## 1. Implemented

### 1.1 Existing Operations Preview

Reconciliation Plan Preview uses the existing Operations Adapter bridge and persists the normal Operations fields for Adapter preview, capabilities, validation, impact, and Preconditions. Reconciliation provenance is accepted only for the bounded Phase 3.3-C typed MTU Plan shape. The preview path does not create a WorkPlan Task, enqueue a Job, contact a Device Agent, or invoke a mutation.

Every successful Preview refresh generates a new UUID and increments a database-guarded Preview revision, including when the Adapter result is identical. The Preview expires 30 minutes after creation using PostgreSQL `clock_timestamp()`.

### 1.2 Canonical Plan Digest

The Reconciliation Plan Digest uses recursive canonical JSON serialization with sorted object keys and SHA-256. Its Reconciliation binding contains and therefore binds the Reconciliation ID and revision, Desired State ID / version / canonical digest, Drift Candidate and path / values, source Observation and Snapshot IDs, Plan-generation Observation and Snapshot IDs, Authorization ID / fingerprint / revision, and Inventory Interface ID / name. The Digest also covers the Operations Plan identity and content, Adapter identity and Preview, Preview UUID / revision / expiry, Capabilities, Preconditions, and execution-control fields for risk level, backup / rollback support, management-connection risk, and required Approval. Preview populates these control fields from the Adapter result before calculating the Digest, so approval-time recomputation uses the persisted values.

Changing a Desired State version changes the Digest even when the MTU value is unchanged. Changing Observation / Snapshot evidence, Authorization evidence, Reconciliation revision, or Preview identity also changes the Digest. Non-Reconciliation Operations Plans retain their previous Digest field contract.

### 1.3 Human Approval

Every Reconciliation MTU Preview requires human Approval, even if the Adapter classifies the Plan as normal risk. The requester cannot approve their own Plan. The approver must be a different active user Principal with `operations:approve` permission. The requester must remain active and retain the Plan / Apply authority required by Operations.

An Approval stores the exact Plan Digest, Preview UUID, Preview revision, and an expiry no later than the Preview expiry. PostgreSQL constraints and triggers check these bindings using database time. Approval rows are retained as append-only history.

### 1.4 Invalidation and execution checks

Refreshing Preview invalidates earlier approvals in the same transaction. Invalidations retain timestamp and reason and emit Audit and Outbox records atomically. For Reconciliation Plans, Approval listing also evaluates the current Plan Digest, Preview identity and expiry, Approval expiry, requester and approver Principal state, requester Plan / Apply permissions, approver `operations:approve` permission, Discovery Authorization state / permissions / target fingerprint, Reconciliation and Desired State revisions, source Drift / Observation / Snapshot evidence, Inventory Interface identity, and effective Resource Protection. It reuses the existing Operations authorization, Authorization snapshot, evidence, and Protection checks.

The `currently_valid` value is a read-only projection of whether an Approval can currently satisfy Apply validation. Listing does not change Approval history or write an invalidation timestamp / reason. A state change can therefore produce `currently_valid: false` while `invalidated_at` remains null. Apply rechecks the same authority and evidence inside its existing locked transaction. When Apply encounters a stale Approval or changed evidence, its write path records the invalidation reason and emits Audit / Outbox records atomically. Database failures during listing are returned as errors and are never converted into an invalid Approval result. Non-Reconciliation Operations keep their existing Approval listing behavior.

Before an Apply can progress, Operations rechecks the Plan Digest, Preview and expiry, approval Principal / Digest / Preview binding, requester and approver state and policy, Reconciliation revision, Desired State version and digest, Drift and Observation / Snapshot evidence, Discovery Authorization fingerprint and target, Resource Protection, and the existing Operations execution preconditions. The direct Operations path and Job-to-Operations handoff perform the same database-backed checks. The external-start transaction checks them again while holding the existing Plan, Resource, policy-subject, and execution-ownership locks / fencing.

Phase 3.3-D is intentionally limited to Preview and Approval. Even a fully approved Reconciliation Plan is rejected before an Operation Run or Job-to-Operation ownership handoff can start Apply. This explicit execution deferral remains until a later phase implements the approved mutation workflow. Existing non-Reconciliation Operations execution behavior remains unchanged.

## 2. Migration

Migration `0028_phase3_3_d_preview_approval` adds Preview identity / revision to `operation_plans` and Preview identity / revision, expiry, and append-only invalidation fields to `operation_approvals`. Existing Plans with Digests and existing approvals are assigned a stable Preview identity during migration. The migration also adds the Authorization revision to existing Phase 3.3-C provenance so the Digest binds both Authorization fingerprint and revision.

The migration has a matching Down migration and is included in the migration registry. Up / Down / re-Up is covered by a disposable PostgreSQL test. Down refuses to remove Reconciliation-linked Plans or any Approval history, preserving the binding and invalidation evidence that later phases depend on.

## 3. Constraints and not implemented

- Only one Tenant, one Resource, one Linux Native Interface, and one MTU set operation are supported.
- No WorkPlan Task is automatically created.
- No Job is enqueued and no Device Agent command is sent.
- No MTU Apply, Verify, or Rollback is performed for a Reconciliation Plan in Phase 3.3-D.
- No automatic Approval, unattended execution, multiple mutation actions, arbitrary Adapter payload, shell, script, or playbook execution is introduced.
- Production Mutation Release Gate remains default-off. `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS` and `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS` remain exact-value opt-ins, with no Phase 3.3-D change to either gate.

## 4. Test evidence

The following verification completed successfully for the current implementation commit. The internal design-record update is included in the same Draft PR.

- `cargo fmt --all -- --check`
- `bash -n scripts/test-integration.sh`
- `git diff --check`
- `cargo check --locked`
- `cargo clippy --all-targets --locked -- -D warnings`
- `cargo test --locked` — 77 passed, 0 failed, 100 PostgreSQL-backed tests ignored by the default test harness.
- `scripts/test-integration.sh` — all 84 registered PostgreSQL integration cases passed against its disposable PostgreSQL 18 container.
- 22 Phase 3.3-D PostgreSQL integration cases passed. Coverage includes Migration Up / Down / Re-Up and guarded Down with both Reconciliation and legacy Approval history, Preview and canonical Digest, execution-control tamper detection, Approval binding, refresh races across independent connection pools, Preview expiry, requester / approver / Policy / Authorization / Protection invalidation, read-only `currently_valid` projection after requester / approver / authorization / protection / Desired State / Observation changes, requester Plan / Apply permission revocation, database-error propagation, Audit / Outbox rollback on injected transaction failures, and process interruption during Approval invalidation.
- The relevant Phase 3.3-A/C typed-plan, source-evidence, tenant-scoping, and Migration Up / Down / Re-Up PostgreSQL cases passed.
- Existing Job, WorkPlan, and Operations PostgreSQL regression cases were exercised with the disposable database runner. Migration rollback-depth assumptions in older tests were updated for Migration 0028.

The PostgreSQL integration runner provisions a fresh PostgreSQL 18 Docker container on a random localhost port and removes it on exit. It does not use project Compose volumes, production databases, real network interfaces, or physical devices. No test in this phase applies an MTU change. The Preview-refresh / Approval race uses independent database connection pools to model separate Cores. The process-interruption test SIGKILLs a separate test process while its Apply authorization transaction is paused at the invalidation Outbox insert, terminates only that process's observed disposable PostgreSQL backend, verifies that Approval / Audit / Outbox all rolled back, then retries and verifies one complete invalidation. No Device Agent or Operation Run is started.

The following broader checks are intentionally outside Phase 3.3-D because Apply remains deferred.

- A real Device Agent Apply / Verify / Rollback cycle.
- Production Mutation Release Gate activation or unattended execution.
- Process interruption during an actual Reconciliation mutation, because this phase cannot start one.

## 5. Deferred to later phases

The approved typed Plan must be connected to human WorkPlan management, Job execution, the existing MTU Handler / Device Agent, fresh post-Apply Observation, and Reconciliation convergence in separate increments. Those increments must preserve this Preview / Digest / Approval binding and the existing NonReplayable / Indeterminate recovery rules. Phase 3.3-D does not remove or relax any Mutation Release Gate.
