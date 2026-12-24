# Phase 3.3 — Desired State Reconciliation Foundation

**Status:** Phase 3.3-A through Phase 3.3-F are merged. A–D were merged through PRs #16–#21. E and F were implemented together in PR #22. Phase 3.3-G implementation and focused verification are complete on `codex/phase3-3-g-reconciliation-ui`. Phase 3.3-H remains outstanding.
**Prepared:** 2026-12-21
**Latest verified `main`:** `a938b5e7c273c6176b281e699dc7e16406d82380` (PR #22 merge, 2026-12-24)
**Relevant merge commits:** PR #14 `37b4ff6`; PR #16 `bbdcdd41dba6d3be739b06a1387cd1394c31d6b4`; PR #17 `3c16aeb6bb6dfba35321461793c4c24518c7f646`; PR #18 `4a6849d8a5606b964c51e5628b87b70ca9b95fe9`; PR #19 `810fe9a00143015474c82fb9975ba67b24f7ea18`; PR #21 `db24d1d299ebb7878fec60871a4c63c0d038a73d`; PR #22 merge `a938b5e7c273c6176b281e699dc7e16406d82380`.
**Push status:** A–F are merged. G implementation and focused verification are complete. The final G Head SHA and Draft PR URL will be recorded after the branch is published.
**Updated:** 2026-12-24
**Scope:** Internal engineering plan for a bounded, human-approved reconciliation workflow. This is not a release commitment and does not change any production mutation gate.

## 1. Repository status and evidence boundary

The initial repository review was performed on 2026-12-21. PRs #16 through #18 merged the Phase 3.3-A/B foundations and recovery coverage. PR #19 merged Phase 3.3-C. PR #21 merged Phase 3.3-D on 2026-12-23. PR #22 merged the Phase 3.3-E WorkPlan / Job integration and the post-Apply Fresh Observation / Convergence follow-up on 2026-12-24. The current G implementation is based on the PR #22 tree, which is tree-identical to the `main` merge commit.

| Item | Observed state |
|---|---|
| `main` | `a938b5e7c273c6176b281e699dc7e16406d82380`, PR #22 merge dated 2026-12-24. |
| G implementation branch | `codex/phase3-3-g-reconciliation-ui`, created from `main` at `a938b5e7c273c6176b281e699dc7e16406d82380`. The implementation tree is based on PR #22, whose head tree matches the merge tree. |
| PR #14 | Merged into `main` by merge commit `37b4ff6`. Phase 3.3-A / B preserve its Handler and Device Agent contracts and do not enable mutation. |
| PR #16 | Merged into `main` by merge commit `bbdcdd41dba6d3be739b06a1387cd1394c31d6b4` before B work began. |
| PR #17 | Phase 3.3-B merged into `main` by merge commit `3c16aeb6bb6dfba35321461793c4c24518c7f646`. |
| Phase 3.3-A | Merged through PR #16, including Reconciliation model/API, migration 0025, atomic Desired State version increments, Drift Accept locking, and PostgreSQL regression tests. |
| Phase 3.3-B | Runtime behavior is merged through PR #17, including migration 0026, atomic request intake, fingerprint deduplication, a fenced Worker, startup/shutdown integration, and source-evidence revalidation. PR #18's PostgreSQL recovery, concurrency, and worker-process coverage is also merged. |
| Phase 3.3-C | Merged through PR #19 at `810fe9a00143015474c82fb9975ba67b24f7ea18`. Migration 0027 and the immutable typed MTU Plan provenance are now part of `main`. |
| Phase 3.3-D | Merged through PR #21 (`db24d1d299ebb7878fec60871a4c63c0d038a73d`). Preview identity / revision, canonical Digest, separate-Principal human Approval, expiry, live `currently_valid` projection, persisted invalidation, and execution-boundary revalidation are implemented. |
| Phase 3.3-E | Merged through PR #22. It binds the approved Plan to one WorkPlan Task and one NonReplayable Job, preserves Resource ownership and fencing, and uses the existing Operations / Device Agent execution path. |
| Phase 3.3-F | Implemented with the E follow-up in PR #22. A separate verification worker uses the captured Discovery Authorization to persist a new Observation / Snapshot, retries read-back only, and records Convergence only after the fresh evidence matches the captured Desired State revision. No E/F implementation is repeated in G. |
| Phase 3.3-G | Implementation complete on `codex/phase3-3-g-reconciliation-ui`. Adds tenant- and Policy-scoped paginated list/detail read models and a Svelte lifecycle view for Drift, source evidence, Desired State, Plan / Preview / Approval, WorkPlan / Task / Job / Attempts / Resolution / Operations Runs, verification, Audit, Outbox delivery, and state transitions. Existing API actions are reused. No new mutation action or event consumer is introduced. |
| Phase 3.3-H | Not started. Full multi-Core end-to-end, recovery, process-interruption, duplicate Outbox delivery, and independent Core verification remain outstanding. |
| `docs/README.md` | Already contains a link to this plan. The link is retained. |

The original Phase 3.3-B implementation branch was based on the verified PR #16 merge. Its runtime implementation is now in `main` through PR #17. Later increments that depend on PR #14 must preserve the merged Handler and Device Agent contracts and revalidate their compatibility with subsequent migrations.

## 2. Recommendation and goal

Proceed with **Phase 3.3 — Desired State Reconciliation Foundation**. Build an auditable lifecycle from an explicitly requested Drift item to a typed Operations Plan, human review, existing WorkPlan / Job execution, a new persisted Discovery Observation, and evidence-backed convergence.

The initial vertical slice is deliberately limited to:

- One Tenant and one Resource per reconciliation.
- One explicitly supported Linux interface MTU change.
- One typed Operations Plan and one WorkPlan automated Task.
- Human Approval required for every Apply.
- A Plan Digest bound to the exact source and execution evidence.
- An approver Principal different from the Plan requester.
- Existing Operations, WorkPlan, Job, Device Agent, and Recovery contracts.
- A new successful Discovery Observation and Snapshot after execution before the reconciliation can become `converged`.

Automatic Approval, unattended Apply, multiple Resources, multiple mutation actions, arbitrary Adapter payloads, shell commands, scripts, and general Playbook execution remain outside the initial implementation.

## 3. Current implementation review

This section records the behavior present on the verified `origin/main` baseline at PR #17 merge. PR #18 subsequently adds PostgreSQL recovery / concurrency tests and test-runner registration without changing the Phase 3.3-B runtime contract.

### 3.1 Discovery, Desired State, and Drift

The existing Discovery model stores immutable `device_observations` and `device_snapshots`. A `drift_candidates` row points to an Observation and Snapshot, but a later discovery can update that row's `observation_id`, `snapshot_id`, values, and `last_seen_at`. A reconciliation request therefore must preserve its own source evidence and must not later treat the mutable Drift row as the original evidence.

`resource_desired_states` has a monotonically increasing `version`. Phase 3.3-A changes the setter to one PostgreSQL upsert whose conflict update increments the stored version in the database. Drift `accept` locks both the Drift candidate and Desired State row in one transaction, then increments the checked version without a stale in-memory write. The request intake and Worker in Phase 3.3-B must use this revision as an immutable dispatch precondition.

Phase 3.3-B now creates the `device_plan_requests` row, sets Drift to `plan_requested`, and appends Audit / Outbox records in one PostgreSQL transaction. A stable source fingerprint deduplicates repeated decisions across Principals. Migration 0026 adds the request fingerprint, lease owner / expiry, monotonic claim generation, durable outcome fields, Reconciliation link, and indexes. Legacy requests without fingerprints are preserved as failed with a resubmission reason rather than being claimed without trustworthy idempotency data. The Core Worker uses `FOR UPDATE SKIP LOCKED`, database-clock leases, and generation fencing. It revalidates Drift identity and values, Desired State version / digest, latest successful Observation and freshness, Snapshot-to-Observation content, and current read / configuration-change Authorization.

The Worker is intentionally limited to creating or attaching a Reconciliation. It does not create an Operations Plan, WorkPlan Task, Job, or Device Agent command. Those remain later increments behind the existing human Approval and mutation release gates.

### 3.2 Discovery Authorization and fresh Observation

A Discovery Authorization has an `enabled` flag, `read_allowed`, `config_change_allowed`, target, Adapter identity, and `updated_at`. There is no separate authorization `expires_at` field. Revocation and change detection therefore use the current enabled / permission values and an exact authorization fingerprint or revision. A target, Adapter, capability, or permission change must invalidate pending reconciliation evidence.

`device_discovery::run_authorization` is the existing authorized collection path. It rechecks that the Authorization is enabled and permits reads, takes its own Discovery lease, and persists a new Observation and Snapshot. It also recalculates Drift in the same successful Observation transaction. Its failed-read path persists a failed Observation. This is the existing path that Phase 3.3 should reuse for durable post-Apply read-back.

The current `resource.state.collect` Job Handler calls the Adapter read path and returns the result as Job evidence. It does not persist that result as a Discovery Observation / Snapshot and does not run the Discovery Drift reconciliation transaction. It cannot by itself satisfy the Phase 3.3 convergence condition.

### 3.3 Operations Plan and Approval

The existing Operations API creates a Tenant-scoped Plan, runs the registered Adapter Preview, persists the Adapter output, preconditions and capabilities, and calculates a SHA-256 Plan Digest. The Digest currently covers the Plan identity and contents, Resource set, Adapter authorization mapping, Preview, capabilities, and preconditions.

Preview currently expires after 30 minutes. Apply checks the digest and expiry. The existing approval API requires a different Principal from the Plan requester and records the exact digest. However, the current `approve_plan` path does not check Preview expiry before recording the approval. Phase 3.3 must close this gap and make approval validity explicitly bounded by the Preview instance and its evidence revision.

The Operations Job execution boundary already rechecks Plan identity and digest, expiry, requester authority, current Approval, Discovery authorization target fingerprints, Protection, and other execution controls. Phase 3.3 must extend those checks with the reconciliation source revision and Desired State version.

### 3.4 WorkPlan, Job, Outbox, and Device Agent

The existing WorkPlan Task / Job integration has immutable Task-to-Job links, Task versions, Job idempotency keys, Job claim generations, NonReplayable Job support, and Indeterminate Resolution. The Outbox has a unique `(tenant_id, event_key)` key and fenced delivery leases. These mechanisms should remain the authorities for their respective concerns.

The merged main baseline contains `resource.interface.mtu.set` in `src/job_handlers/mutations.rs`. The typed Task payload accepts only `operation_plan_id` and `plan_digest`. The Handler validates one Resource, one Linux interface, MTU bounds, current Approval by a different Principal, the exact Plan Digest, and rollback support. It delegates Apply / Verify / Rollback to Operations and the enrolled Device Agent. It is registered only when `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1` and uses `NonReplayable` retry safety. The Linux Native Adapter mutation path separately requires `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1`.

PR #14 merged this MTU Handler and Device Agent path into `main`. The current Handler does not carry a Desired State version or reconciliation revision. Phase 3.3 must add a trusted binding for that evidence before it can safely serve reconciliation-originated work. Phase 3.3-A does not invoke the Handler or perform any mutation.

## 4. Required invariants and design decisions

### 4.1 Desired State and Observed State remain separate

Desired State is operator-authored intent, versioned per Resource. Observed State is immutable evidence collected through an authorized Discovery run. A reconciliation reads both and records the exact versions used. A successful Apply never writes to Desired State. Only a new Observation may prove that the Resource currently matches the relevant Desired State revision.

Every Desired State update, including a Drift `accept` decision, must increment its revision atomically under the same locking convention used by reconciliation dispatch. A concurrent update must not silently overwrite a newer revision.

### 4.2 Immutable source evidence and freshness

A reconciliation must preserve at least:

- Tenant ID and Resource ID.
- Original `device_plan_request` ID and requesting Principal.
- Drift Candidate ID and its path.
- Source Observation ID and Snapshot ID.
- Desired State ID, version, and canonical content digest.
- Exact desired and observed values used for the decision.
- Discovery Authorization ID, Adapter identity, and authorization fingerprint / revision.
- A reconciliation revision and request fingerprint.

Plan generation must fail closed when the Drift row no longer points to the captured source Observation / Snapshot, the Desired State version has changed, the Authorization has been disabled or changed, or a newer successful Observation has superseded the source evidence. The initial slice should use a bounded Observation freshness policy. A five-minute maximum age is the recommended starting value. If evidence is older, run a new authorized Discovery before Plan generation. The final threshold must be a named policy and covered by tests.

### 4.3 Discovery Authorization revalidation

Revalidate the same Authorization and target at Plan generation, Preview commit, Approval, Job enqueue, immediately before the external Apply boundary, and post-Apply read-back. Mutation requires the Authorization to remain enabled, readable, and explicitly permitted for configuration change. Read-back requires the Authorization to remain enabled and readable. An authorization update, disablement, target change, Adapter change, or permission reduction invalidates any pending Plan / Approval. Do not substitute a different Authorization automatically.

### 4.4 Plan Digest and Approval validity

The reconciliation binding must be part of the canonical Plan evidence covered by the digest. It must include at least the reconciliation ID and revision, Desired State version and digest, source Observation / Snapshot IDs, source Drift identity and values, and Authorization fingerprint. The digest must change when any of these values change, even when the final MTU number happens to be identical.

Each Preview instance must have a distinct revision or identity included in its digest. Approval is valid only for that exact Preview instance, source revision, and digest. Its validity ends no later than the Preview expiry. A Preview refresh, source Observation change, Desired State version change, Authorization change, Plan content change, requester disablement, or Policy / Protection precondition change invalidates the pending approval. `approve_plan` must reject an expired Preview, and Apply must recheck the Approval validity at the existing external-operation boundary.

The initial slice must always require Approval, even if an Adapter Preview would otherwise classify the operation as low risk. The approver must differ from the requester. No old Approval may be reused after a new Desired State revision or Preview instance.

### 4.5 Single active reconciliation per Resource

The database must enforce at most one active reconciliation for a `(tenant_id, resource_id)`, including processing, approval, execution, read-back pending, and Indeterminate states. Concurrent requests from multiple Workers or Cores must converge on the same active reconciliation or be recorded as duplicate / deferred requests. Application-level checks alone are insufficient.

Use the existing Resource execution ownership and Job / Operations fencing for external mutation. Do not create a second independent mutation lock that can disagree with the existing ownership Registry. A reconciliation-level active-case constraint coordinates the workflow. Operations ownership remains the authority that fences actual Resource mutation.

### 4.6 Multiple Workers and multiple Cores

Request claiming must use PostgreSQL transactions with `FOR UPDATE SKIP LOCKED` or an equivalent atomic claim, a database-clock lease, a unique lease owner, and a monotonically increasing fencing generation. Every state-changing write must verify the current generation. A stale Worker must not create a Plan, Task, Job, or Outbox transition after losing its claim.

Expired claims are recoverable only after inspecting the durable stage. A request whose Plan / Task / Job creation committed must resume from that persisted stage. A non-replayable external operation must never be repeated because a Worker lease expired.

### 4.7 Desired State changes during a reconciliation

The Desired State row and reconciliation source revision must be checked under a consistent database lock at the irreversible Apply boundary.

- Before external Apply starts, a Desired State revision change makes the pending Plan and Approval stale. Cancel or supersede the unstarted workflow and require a new Preview and Approval for the current revision.
- Once the external operation has started, do not assume cancellation can undo it. Preserve the original Job / Operations / Agent recovery path through a known completion, compensation, or human Indeterminate Resolution. Do not mark the old reconciliation converged against a newer Desired State revision.
- After a known execution outcome, obtain a new Observation. If the current Desired State has changed, close the old workflow as superseded and require an explicit new Drift decision / request and a new Approval for any further mutation.
- If the external outcome is unknown, retain Indeterminate state and Resource ownership until the existing authenticated human Resolution process completes. A Desired State edit must not release that owner.

### 4.8 Job, WorkPlan, and Operations state consistency

The Reconciliation record owns the high-level workflow and source revision. WorkPlan Task, Job Attempt, Operation Plan, and Operation Run remain the authorities for their own execution state and recovery history. The Reconciliation record stores their IDs and projects their latest durable outcomes. It must not independently retry an operation or rewrite their state.

A known successful MTU Handler result means the existing Operations Apply / Verify sequence completed. It does not mean the Resource has converged to the current Desired State. Convergence requires the separate fresh Observation step.

An unknown Apply / Rollback outcome remains Indeterminate and follows existing human Resolution. A successful known Apply followed by an unavailable read-back is `verification_pending` (or an equivalent explicit state). Retry only the read-back. Never rerun Apply because Observation collection failed. Do not misclassify a read-only failure as an unknown mutation outcome.

### 4.9 Outbox and Audit idempotency

Each durable Reconciliation transition must be committed with its Audit record and Outbox event in the same database transaction. Event keys must be deterministic from the Reconciliation ID, revision, and transition identity. Duplicate delivery must be safe and must not create a s…4608 tokens truncated…ivery. Desired State change before enqueue, before Job claim, and immediately before the external boundary. Two-Core Resource contention. Lost Agent response, Core stop, Apply result persistence failure, Verify mismatch / compensation, and Indeterminate Resolution. Run mutation tests only with disposable PostgreSQL and dummy interfaces in a temporary namespace, with explicit test-process opt-in.

**Implementation status (2026-12-24):** Implemented and merged in PR #22 (`a938b5e7c273c6176b281e699dc7e16406d82380`). The final E design and verification record is [Phase 3.3-E WorkPlan / Job / MTU Handler Integration](./phase3-3-e-workplan-job-mtu-integration.md). The immutable Task binding, explicit WorkPlan Task creation, Job enqueue, NonReplayable execution, Resource ownership handoff, post-Apply cancellation behavior, and system recovery evidence are present on `main`. Both mutation gates remain default-off.

### 3.3-F — Fresh Observation and Convergence Decision (merged with E follow-up)

**Dependencies:** 3.3-E and the existing `device_discovery::run_authorization` persistence path.

**Scope:** After the MTU Handler has a known successful outcome, schedule a read-only verification step that invokes the same current Discovery Authorization through `run_authorization`. Persist a new Observation and Snapshot and let the existing Drift reconciliation update run. Compare the exact MTU field from this new successful Observation to the current Desired State version and the Reconciliation's source revision.

The `resource.state.collect` Handler is not sufficient because it only returns Job result evidence. Use a typed verification Task / Worker integration that persists a Discovery Observation. If the read-back fails, keep the Reconciliation in `verification_pending` and retry only the read. If the Desired State changed while the mutation was executing, do not call the old Reconciliation converged.

**Completion conditions:**

- Post-Apply verification creates a new persisted Observation and Snapshot using the same current Authorization.
- The Observation is newer than the source Observation and is successful.
- Convergence checks the exact MTU field against the latest Desired State version.
- Only matching fresh evidence transitions to `converged`.
- A known successful Apply with a failed read-back remains `verification_pending`; it never reruns Apply.
- A Desired State change during execution prevents the old revision from being marked converged.
- A disabled or revoked read Authorization prevents read-back and leaves a visible unresolved state.
- An unknown mutation outcome remains Indeterminate and follows human Resolution before further work.

**Test approach:** Fresh Observation success / mismatch. Failed Discovery read and retry. Authorization disabled or target changed between Apply and read-back. A newer Observation superseding the original. Desired State changed while the Job is executing. Worker restart after Apply success but before read-back. Verify no second mutation Job is created by a read-back retry.

**Implementation status (2026-12-24):** Implemented as the E post-Apply recovery follow-up and merged in PR #22. The Core runtime runs a separate fenced verification worker. It performs read-back through the captured Discovery Authorization, persists Observation / Snapshot through the existing Discovery path, checks that both timestamps are newer than verification start, and evaluates the current Desired State / Reconciliation binding before convergence. Failed read-back retains `verification_pending` and retries only Discovery. Recovery after Apply / Verify persistence interruption uses the existing durable Run evidence and never repeats Apply. This behavior is already on `main` and is outside the G code change.

### 3.3-G — UI, Audit, and Outbox Integration

**Dependencies:** 3.3-A through 3.3-F are merged. G consumes their existing state machine, Operations, WorkPlan, Job, Discovery, Audit, and Outbox contracts.

**Scope:** Expose tenant- and Policy-scoped Reconciliation list / detail read models and the Svelte lifecycle view. Display source Drift, immutable Observation / Snapshot, captured Desired State, Plan Digest / Preview / Approval, WorkPlan / Task / Job / Attempt / Operations Run, post-Apply Observation / Snapshot, verification state, transition history, Audit and persisted Outbox delivery / receipt state. Provide explicit Drift Plan request, Preview refresh, human Approval, pre-execution cancellation through the existing WorkPlan API, and the supported non-replay human Job Resolution decisions. Preserve existing API validation and link to the existing Operations screen where its Plan detail is available.

The existing database trigger already writes each Reconciliation state transition, Audit record, and deterministic Outbox event in the same transaction. G reads those records. It does not add another write path, broker, consumer, receipt mechanism, or projection mutation. The current Outbox consumer / receipt infrastructure remains the authority for delivery and idempotency. The UI reloads durable state and does not treat local events as authoritative.

**Completion conditions:**

- Users can trace one request from Drift through Reconciliation, Plan, Approval, Task, Job, Operation Run, Observation, and final state.
- Current and stale evidence are clearly distinguishable, including Apply-not-started, read-back-pending, external-outcome-unknown, observed-state-mismatch, and stale source / approval evidence.
- Approval displays approver Principal, exact digest / Preview revision, expiry, invalidation reason, and the server's `currently_valid` result. Approval API revalidates the requester / approver separation and all source / policy bindings.
- Conflict, unsupported, verification-pending, cancelled, failed, and Indeterminate states have distinct explanations. Indeterminate does not offer a replay action.
- API list / detail reads preserve Tenant and Resource-scoped Policy boundaries. List pagination and status / Resource filters are covered by focused tests.
- Audit / Outbox records are projected from the same Tenant-scoped Reconciliation aggregate and expose event key, attempts, lease generation, delivery timestamp, error, and consumer receipts. Existing transactions and consumers are reused.
- Reloading the UI reads the durable state and cannot duplicate transitions, approvals, Tasks, Jobs, or event receipts.
- UI cannot submit arbitrary command or mutation payloads.

**Test approach:** API permission and Tenant-isolation tests. Frontend state / component tests. List pagination and filters. Stale / expired Approval display and API refusal. Indeterminate / verification-pending / mismatch states. Audit / Outbox projection and receipt visibility. Existing migration / domain tests continue to own the transactional rollback, unique Event Key, and idempotent consumer behavior. Verify no client-provided state can bypass server-side validation.

**Implementation status (2026-12-24):** Implementation is complete on `codex/phase3-3-g-reconciliation-ui`, created from the latest `main` merge `a938b5e7c273c6176b281e699dc7e16406d82380`. The API exposes GET `/api/v1/reconciliations` with `limit`, `offset`, `resource_id`, and `status`, plus GET `/api/v1/reconciliations/{id}`. The read model enforces Tenant filters and `discovery:read` per Resource before pagination, and applies separate `operations:read`, `workplans:read`, `jobs:read`, and Resource-scoped `audit:read` checks to related detail. The Svelte view shows the lifecycle and uses existing Drift, Plan, Approval, WorkPlan, Job, and supported Resolution endpoints. State transitions / Audit / Outbox remain database-trigger-owned. No new mutation action, message broker, Outbox consumer, or event-write path is added. `cargo fmt --all -- --check`, `cargo check --locked`, `cargo test --locked` (81 passed, 114 ignored), `cargo clippy --all-targets --locked -- -D warnings`, frontend Node tests (2 files passed), and `pnpm build` passed. The focused disposable PostgreSQL 18 integration test `reconciliation_views_enforce_tenant_and_resource_policy_and_offset_pagination` passed. The default Rust suite's 114 ignored tests retain their existing PostgreSQL / multi-process / network namespace requirements. The frontend build reports two pre-existing accessibility warnings in the Plan and Map Group dialogs in `App.svelte`.

**Known G limits:** The current API exposes the latest persisted Outbox lease / delivery / receipt state. It does not create a dedicated Reconciliation consumer, and delivery is not implied by visibility in the UI. The existing app has a Plan detail screen, so G links to it where the user has `operations:read`. The repository does not yet contain a separate WorkPlan / Task detail route inside the main Svelte app. Human cancellation is available through the existing one-Task WorkPlan cancellation path before Job enqueue. There is no generic direct Reconciliation cancellation endpoint for a Plan that has not yet been bound to a WorkPlan Task. These are explicit API / application limits for H review.

### 3.3-H — Integration, Multiple-Core, and Recovery Verification

**Dependencies:** 3.3-A through 3.3-G.

**Scope:** Verify the full single-Resource MTU workflow under duplicate requests, multiple Workers, multiple Core processes, process stops, lease loss, stale evidence, Desired State changes, Authorization revocation, Outbox redelivery, and recovery. Record the exact tested boundary and remaining limitations. Do not expand Resource count or mutation action scope.

**Completion conditions:**

- The end-to-end workflow passes from explicit Drift `plan` decision to persisted convergence evidence.
- No duplicate active Reconciliation, Plan, Task, Job, or Device Agent command is created.
- All claim / execution state transitions remain fenced across two or more Core processes.
- Every crash point resumes safely or remains in a visible conflict / Indeterminate state.
- Desired State changes cannot reuse old Plan Approval.
- Apply success followed by unavailable Observation never repeats Apply.
- Unknown Agent outcomes retain Resource ownership until human Resolution.
- Release Gate status and both default-off settings are unchanged.

**Test approach:** Disposable PostgreSQL migrations and integration suite. Independent-Core process tests. Isolated Device Agent namespace tests using dummy interfaces only. Fault injection around every transaction boundary between request claim, Plan creation, Preview, Approval, Task / Job creation, Apply, Verify / Rollback, Observation persistence, convergence, and Outbox delivery. Include clock / lease-boundary tests using database time. No production database, host interface, or physical device.

**Remaining verification:** H must exercise the complete UI/API lifecycle while separate Core processes claim / project the same durable state. It must verify Event Key deduplication and receipt replay, expired Outbox and verification leases, concurrent detail reads during state transitions, server-side stale Approval refusal, Job Indeterminate Resolution, process interruption around Apply / Verify / read-back, and that no read-back retry creates a second mutation. It must also verify UI behavior with denied related-resource permissions, expired / invalidated approvals, missing or delayed Outbox receipts, and stale browser data. A dedicated Reconciliation consumer should be designed only if a concrete consumer use case is identified. Do not add one merely to display Outbox events.

## 7. Dependency order and parallelism

```text
3.3-A Domain Model
       |
3.3-B Request Intake / Worker
       |
3.3-C Typed Drift-to-Plan mapping
       |
3.3-D Preview / Digest / Approval
       |
3.3-E WorkPlan / Job / MTU Handler  <--- merged in PR #22
       |
3.3-F Fresh Observation / Convergence
       |
3.3-G UI completion
       |
3.3-H End-to-end / multi-Core verification
```

The Audit / Outbox transaction contract begins in 3.3-A and 3.3-B. PR #22 merged E and the F read-back / Convergence implementation. G consumes the full durable state model and H verifies it across multiple Core processes and interruption boundaries.

3.3-A through 3.3-F are merged. The earlier PR #16–#21 increments provide the shared evidence model, atomic request intake, typed MTU Plan, Preview / Digest / Approval, and their PostgreSQL recovery coverage. PR #22 adds the explicit WorkPlan Task / Job handoff and the post-Apply Discovery read-back worker. Its documented disposable PostgreSQL suite validates the durable handoffs, recovery, and convergence bookkeeping with isolated test contracts. It does not constitute evidence of a production Device Agent mutation on physical network hardware. Preserve both default-off mutation gates.

## 8. PR #14 dependency and integration requirements

### 8.1 Features merged through PR #14

The following capabilities required by 3.3-E were merged into `main` through PR #14 (`37b4ff6`) and are included in the Phase 3.3-A base revision:

- `src/job_handlers/mutations.rs` and the registered `resource.interface.mtu.set` WorkPlan Job Handler.
- `src/device_agent.rs` and the Device Agent process / command protocol.
- Migration `0024_operation_device_commands.sql` and the corresponding migration runner module.
- Linux Native MTU mutation implementation and the Device Agent command ledger / identity / epoch / generation checks.
- Real-Agent, temporary namespace, and two-Core verification harnesses related to this Handler.

The latest `origin/main` contains the foundational Operations, WorkPlan, Job, Outbox, atomic Job-to-Operations handoff, MTU Handler, and Device Agent implementation used by this design. The Handler and Agent remain an execution dependency for 3.3-E. They are not a dependency for 3.3-A or 3.3-B.

### 8.2 Merged E integration contract

The following contract is implemented in PR #22 and remains a regression boundary for G and H:

1. Migration 0024 and the `operation_device_commands` contract remain compatible with later migrations and Up / Down / re-Up coverage.
2. The MTU Handler remains exactly one Resource, one Linux interface, and one MTU action, with typed payload validation and no arbitrary command surface.
3. The Job payload contains only `operation_plan_id` and `plan_digest`. The trusted binding carries the Reconciliation, Desired State, Authorization, Interface, Preview, and Approval identity.
4. Handler registration and Adapter mutation execution remain independently gated and exact-value opt-in.
5. NonReplayable recovery, Agent identity / epoch / generation fencing, Resource execution ownership, and human Indeterminate Resolution are preserved.
6. Post-Apply Verify and Recovery may schedule fresh Discovery read-back, but cannot repeat Apply after read-back failure or a lost Worker lease.

The E Task binding and F verification worker provide the Reconciliation-specific fencing and persisted post-Apply Observation above the earlier PR #14 Handler / Agent contract. This document records the merged implementation and does not propose changing PR #14 history.

## 9. Production Mutation Release Gate remains separate

The production Mutation Release Gate remains **Blocked** regardless of Phase 3.3 implementation progress or PR #14 merge status.

Both production settings must remain exact-value opt-ins and default-off:

- `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS`
- `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS`

Phase 3.3 must not enable either setting in production, change their defaults, or imply permission to deploy mutation. Isolated automated tests may opt in only inside their disposable test process and temporary namespace, against disposable PostgreSQL and dummy interfaces.

The D.2-D Release Gate work remains an independent workstream. Outstanding Agent ledger recovery procedures, remaining interruption boundaries, Operations / Maintenance recovery cases, sustained infrastructure stress, backup / restore evidence, external-writer threat model, and explicit scope decisions remain governed by the D.2 release verification records. Phase 3.3 must consume the safety guarantees already implemented and must not relax them to make integration easier.

## 10. Phase 3.3 completion criteria

Phase 3.3 is complete when all of the following have passing implementation and test evidence:

1. One explicit `plan` decision creates one durable, tenant-scoped request with immutable source provenance.
2. Duplicate decisions, Worker restarts, lease loss, and multiple Core processes cannot create duplicate active Reconciliations or duplicate execution chains.
3. Only one allow-listed, single-Resource MTU Drift mapping can create an Operations Plan.
4. Plan generation and Approval bind to the exact Desired State version, Observation / Snapshot, Drift values, Authorization fingerprint, Preview revision, and Plan Digest.
5. Expired or stale Preview / Approval cannot be used. A Desired State revision change always invalidates the previous Approval, even if the MTU value is unchanged.
6. Every Apply requires explicit human Approval by a Principal different from the requester.
7. WorkPlan Task, Job, Operations, and Device Agent remain the only execution chain. There is no second mutation engine.
8. Agent interruption and uncertain external outcomes preserve NonReplayable / Indeterminate recovery and Resource ownership.
9. Successful execution is followed by a new authorized, persisted Observation / Snapshot. Only a fresh matching Observation marks the current Desired State revision converged.
10. Observation failure after a known successful Apply retries only read-back. It never replays Apply.
11. Desired State changes during execution cannot make the old workflow appear converged or permit stale Approval reuse.
12. Audit, Outbox, API, and UI expose an idempotent history from request through final resolution.
13. Migration Up / Down / re-Up, service / API tests, multi-Core request races, process-stop tests, and isolated real-Agent namespace tests pass without using production infrastructure.
14. The production Mutation Release Gate remains Blocked and both production mutation settings remain default-off.

## 11. Deferred roadmap

After the initial single-Resource MTU workflow is stable, consider the following work in separate design and release decisions:

1. Broader typed mutation actions and additional Adapter contracts.
2. Multiple Resources and partial Apply / Rollback semantics.
3. Shared cross-domain coordination and broader Core HA guarantees.
4. IPAM Provider service boundary and external synchronization.
5. Internal Plugin / Extension lifecycle and isolated runtime.
6. Jam durable runtime and authenticated P2P.
7. Supported Core / database HA and Limited Autonomous operations.

None of these items is part of the initial Phase 3.3 implementation scope.

## 12. References

- [Phase 3.3-C Typed MTU Operations Plan Mapping](./phase3-3-c-typed-mtu-plan.md)
- [Phase 3.3-D Preview, Digest, Approval, and Invalidation](./phase3-3-d-preview-approval.md)
- [Phase 3.1 Job / Worker / Event Foundation](./phase3-execution-foundation.md)
- [Phase 3.2 WorkPlan / Maintenance / Protection Design](./phase3-workplan-maintenance.md)
- [Phase 3.2-D.2-D First Mutating Job Handler](./phase3-2-d2-d-first-mutating-job-handler.md)
- [D.2 Release Gate Verification](./phase3-2-d2-release-gate-verification.md)
- [Device Agent unresolved-command handover](./phase3-2-d2-device-agent-unresolved-command-handover.md)
- [Atomic Job to Operations Ownership Handoff](./phase3-2-d2-c-atomic-job-operations-handoff.md)
- [IPAM Provider and External Synchronization Design](./ipam-provider.md)
- [Plugin System Design](../plugin-system.md)
- [Core HA and Jam P2P Design](./core-ha-and-jam-p2p.md)
