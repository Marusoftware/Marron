# Phase 3.3 — Desired State Reconciliation Foundation

**Status:** Phase 3.3-A through Phase 3.3-E are merged. Phase 3.3-F (fresh Observation and convergence) was delivered as part of Phase 3.3-E and its post-Apply recovery follow-up. Phase 3.3-G is on Draft PR #23 and remains unmerged. Phase 3.3-H verification is in progress and acceptance is incomplete.
**Prepared:** 2026-12-21
**Current implementation branch:** `codex/phase3-3-h-integration-recovery-verification` (independent worktree based on the latest PR #23 head)
**Current verified base:** `72ab3c260c3ad4008737c05639e14dfd4271d6b9` (PR #23, 2026-12-25)
**Merged increments:** PR #16 (A), #17 and #18 (B and recovery coverage), #19 (C), #21 (D), and #22 (E, including F).
**Updated:** 2026-12-25
**Scope:** Internal engineering plan for a bounded, human-approved reconciliation workflow. This is not a release commitment and does not change any production mutation gate.

## 1. Repository status and evidence boundary

The initial repository review was performed on 2026-12-21. PRs #16 through #18 merged the Phase 3.3-A/B foundations and recovery coverage. PR #19 merged Phase 3.3-C, PR #21 merged Phase 3.3-D, and PR #22 merged Phase 3.3-E plus the post-Apply read-back / convergence work. On 2026-12-25 the latest `main` and PR #23 state were fetched again before H work. G remains an unmerged Draft PR, so H is based on its latest head `72ab3c260c3ad4008737c05639e14dfd4271d6b9`.

| Item | Observed state |
|---|---|
| `main` | `a938b5e7c273c6176b281e699dc7e16406d82380`, fetched on 2026-12-24. It includes Phase 3.3-A through E and the F read-back / convergence implementation. |
| PR #23 | Open Draft, unmerged. Head `72ab3c260c3ad4008737c05639e14dfd4271d6b9`, branch `codex/phase3-3-g-reconciliation-ui`, base `main`. |
| PR #20 | Open, unmerged license-audit PR. Its branch and files were left untouched during H work. |
| Implementation branch | `codex/phase3-3-h-integration-recovery-verification`, based on PR #23 head `72ab3c260c3ad4008737c05639e14dfd4271d6b9` in an independent `/tmp/Marron-phase3-3-h-integration-recovery-verification` worktree. |
| PR #14 | Merged into `main` by merge commit `37b4ff6`. Phase 3.3-A / B preserve its Handler and Device Agent contracts and do not enable mutation. |
| PR #16 | Merged into `main` by merge commit `bbdcdd41dba6d3be739b06a1387cd1394c31d6b4` before B work began. |
| PR #17 | Phase 3.3-B merged into `main` by merge commit `3c16aeb6bb6dfba35321461793c4c24518c7f646`. |
| Phase 3.3-A | Merged through PR #16, including Reconciliation model/API, migration 0025, atomic Desired State version increments, Drift Accept locking, and PostgreSQL regression tests. |
| Phase 3.3-B | Runtime behavior is merged through PR #17, including migration 0026, atomic request intake, fingerprint deduplication, a fenced Worker, startup/shutdown integration, and source-evidence revalidation. PR #18's PostgreSQL recovery, concurrency, and worker-process coverage is also merged. |
| Phase 3.3-C | Merged through PR #19 at `810fe9a00143015474c82fb9975ba67b24f7ea18`. Migration 0027 and the immutable typed MTU Plan provenance are now part of `main`. |
| Phase 3.3-D | Preview, canonical Digest, Approval binding, expiry, read-only live Approval validity evaluation, persisted Apply-time invalidation, and execution-boundary revalidation are merged through PR #21. |
| Phase 3.3-E | WorkPlan Task / Job binding, the single-Resource MTU handler integration, cancellation handling, and post-Apply recovery are merged through PR #22. |
| Phase 3.3-F | Fresh post-Apply Observation / Snapshot, durable read-back lease, and evidence-based convergence are integrated into Phase 3.3-E. There is no separate F implementation branch or additional mutation path. |
| Phase 3.3-G | Tenant-scoped read APIs, the Reconciliation UI, evidence and lifecycle projections, and Audit / Outbox / Consumer Receipt inspection are implemented on `codex/phase3-3-g-reconciliation-ui`. H reran the registered PostgreSQL integration cases on disposable PostgreSQL 18. The G authorization test passed after an information-disclosure fix on H. Publication remains pending. |
| Phase 3.3-H | Verification is in progress on a branch based on G's exact PR head. The disposable PostgreSQL test output, namespace campaign, and a partial two-Core process run are recorded below. Acceptance remains incomplete because one Core-process Resource contention case failed and several H-specific cases have not run. |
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

```text
Discovery Observation / Snapshot
              |
       Desired State compare
              |
        Drift Candidate
              |
  explicit `plan` decision
              |
  device_plan_request (immutable source)
              |
    Reconciliation intake / claim
              |
  source + authorization validation
              |
  typed MTU Operations Plan creation
              |
     Adapter Preview / Digest
              |
  distinct human Approval
              |
     WorkPlan Task / Job enqueue
              |
 Operations + MTU Handler + Device Agent
              |
     Operations Verify / Rollback
              |
 fresh authorized Discovery run
              |
 persisted Observation / Snapshot
              |
       convergence decision
```

The Reconciliation state machine should distinguish at least:

| State | Meaning |
|---|---|
| `pending` | Durable request is accepted and awaits a Worker. |
| `processing` | A fenced Worker owns the current intake / planning stage. |
| `plan_ready` | Typed Operation Plan and Preview exist and passed source validation. |
| `awaiting_approval` | Human Approval is required for the current digest and Preview instance. |
| `ready_to_execute` | Current distinct Approval exists and the Task can be queued. |
| `executing` | WorkPlan / Job / Operations execution is active. |
| `verification_pending` | The known execution outcome requires a fresh persisted Observation, or read-back must be retried. |
| `converged` | A new successful Observation confirms the current Desired State revision. |
| `conflict` | Source evidence, authorization, Policy, Protection, or Plan preconditions changed before execution. |
| `unsupported` | The Drift path or Adapter mapping is outside the initial MTU contract. |
| `failed` | A known terminal failure occurred and no external outcome is uncertain. |
| `indeterminate` | Apply / Rollback outcome is unknown and existing human Resolution is required. |
| `superseded` | A newer Desired State revision replaced this request before further execution can safely proceed. |
| `cancelled` | Explicitly cancelled before external execution started. |

Phase 3.3-A fixes the persisted labels and enforces legal transitions in both the application state machine and database trigger. `indeterminate` is reserved for an unknown outcome of an external Apply or Rollback. A failed read-only Observation remains a verification condition and may retry read-back without repeating mutation.

## 6. Implementation increments

The requested A–H split is appropriate with the following ordering and boundaries. Each increment should be independently reviewable and leave the system fail-closed when the next increment is absent.

### 3.3-A — Desired State / Reconciliation Domain Model

**Dependencies:** Existing Desired State, Drift, Tenant / Resource, Audit, and Outbox foundations. No PR #14 MTU Handler dependency.

**Scope:** Define the Reconciliation aggregate, state transition rules, source-evidence binding, revision / optimistic concurrency contract, and database-level one-active-case-per-Resource invariant. Add the minimal migration and internal domain API needed to create and transition a Reconciliation record. Make Desired State revision updates atomic under the shared locking contract, including the Drift `accept` path. Define how a request is bound to at most one Reconciliation.

The model should keep immutable source identity and values separate from mutable workflow state. State transitions should be version-checked and paired with Audit / Outbox records. Do not add Plan generation, Job creation, or mutation execution in this increment.

**Completion conditions:**

- Reconciliation records preserve all source evidence listed in Section 4.2.
- Cross-Tenant foreign keys and Resource identity constraints prevent evidence from crossing Tenant boundaries.
- State transitions reject invalid or stale-version updates.
- A database constraint prevents two active Reconciliations for one Resource.
- Desired State updates cannot lose a concurrent version increment.
- One request ID can be associated with at most one Reconciliation.
- No Operation Plan, WorkPlan Task, Job, or mutation is created by this increment.

**Test approach:** Disposable PostgreSQL migration Up / Down / re-Up. Constraint and cross-Tenant tests. Concurrent Desired State update tests. Competing Reconciliation insert tests using independent database connections. State-transition and immutable-evidence tests. Confirm that the existing Discovery and Operations workflows remain unchanged.

**Implementation status (2026-12-22):** Completed and merged through PR #16. Migration 0025 and its Down migration are registered. The implementation includes immutable source snapshots, tenant-scoped composite foreign keys, one active Reconciliation per Resource, revision-checked transitions, and transactional state history / Audit / Outbox records. PostgreSQL integration tests cover the new domain and migration Up / Down / re-Up. `scripts/test-integration.sh` registers these cases.

### 3.3-B — Safe `device_plan_requests` Intake, Deduplication, and Worker

**Dependencies:** 3.3-A.

**Scope:** Make `decide_drift(action = plan)` atomic with request creation and Drift status update. Add a stable request fingerprint / idempotency rule, claim owner, claim expiry, and fencing generation. Implement the Worker intake loop using database-coordinated claims. Validate the immutable source evidence against the current Desired State revision, Drift values, latest successful Observation, and current Authorization before creating or advancing a Reconciliation. Enforce the single-active-Resource rule across Workers and Cores.

Use the existing Job / Outbox conventions where appropriate. Do not enqueue a mutation Job in this increment. Duplicate requests must attach to or report the already active Reconciliation and must never create another active Plan / Task chain.

**Completion conditions:**

- Request insertion and Drift `plan_requested` transition commit or roll back together.
- Repeated `plan` decisions with the same source fingerprint create one logical request.
- Two or more Worker processes cannot claim the same request generation.
- An expired claim can be recovered by a newer generation, and the old Worker cannot commit afterwards.
- Repeated delivery or Worker restart creates no duplicate Reconciliation.
- Stale, revoked, cross-Tenant, failed, or unsupported source evidence fails closed with a durable reason.
- Worker recovery resumes from committed stage data instead of blindly recreating records.

**Test approach:** Duplicate API request tests. Parallel claim races with separate DB connections and separate Core processes. Lease expiry / stale-generation tests. Stop-and-restart tests before and after each durable transaction. Outbox redelivery tests. Verify no Operation Plan, Task, Job, or Agent command is created.

**Implementation status (2026-12-22):** Implemented and merged through PR #17. Migration 0026 and its Down migration are registered. `decide_drift(action = plan)` commits request insertion, Drift transition, Audit, and Outbox together. Request fingerprints are unique per Tenant and exclude the requester identity so repeated submissions for identical captured evidence resolve to one canonical request. The Core Worker claims through PostgreSQL `SKIP LOCKED`, database-clock leases, and monotonic fencing generations, then revalidates Desired State / Drift / Observation / Snapshot / Authorization evidence before atomically creating the Reconciliation and completing the request.

The `AlreadyActive` path now deduplicates only when the existing active Reconciliation carries the exact same immutable Device Plan Request fingerprint. A different fingerprint for the same Tenant / Resource is recorded as `deferred` with `active_reconciliation_conflict`; its original payload and fingerprint remain intact, its Reconciliation link and completion timestamp remain null, and the active Reconciliation is not modified. `deferred` is retried only after the active Reconciliation slot becomes empty. On retry, all source evidence is revalidated; a superseded or stale request becomes a durable `failed` result rather than being applied to changed evidence. The Reconciliation stores the same validated fingerprint as its originating request, making the comparison stable and unambiguous.

The supported intake source remains the initial `/network/mtu` numeric Drift path. This increment creates no Operation Plan, WorkPlan Task, Job, or Agent command; all such links remain null on the resulting Reconciliation. The Core Worker participates in graceful shutdown. The post-merge focused suite registers 19 Phase 3.3-A/B disposable-PostgreSQL tests. Coverage includes immutable request evidence, cross-Tenant access, atomic Drift / Request / Audit / Outbox behavior, duplicate fingerprints, same-Resource conflicts, Desired State version / digest changes, Authorization permission revocation, disablement, target and Adapter changes, stale Observation rejection, independent-connection and separate-process claim races, fencing after lease expiry, idempotent replay, recovery after a committed Reconciliation is found before Request acknowledgement, deferred-request retry, and migration Up / Down / re-Up.

Verification on 2026-12-22: all 19 focused Phase 3.3-A/B PostgreSQL tests passed against a fresh disposable PostgreSQL 18 container. `cargo fmt --all -- --check`, `git diff --check`, `bash -n scripts/test-integration.sh`, `cargo check --locked`, `cargo clippy --all-targets --locked -- -D warnings`, and `cargo test --locked` also passed. The non-ignored Rust suite reported 71 passed and 69 ignored. The full repository-wide disposable-PostgreSQL integration matrix was not run. The production Mutation Release Gate and both default-off environment settings remain unchanged. The runtime implementation is merged in PR #17. This branch contains the test and documentation follow-up for Draft PR #18.

### 3.3-C — Drift to Typed Operations Plan Mapping

**Dependencies:** 3.3-A and 3.3-B. Uses the existing Operations Plan creation API available on `main`.

**Scope:** Add a server-side allow-list mapping from one supported Drift path to one Linux interface MTU Plan. Resolve the exact normalized Observation JSON Pointer and stable Interface / Authorization target binding from the current Adapter contract and fixtures. Do not derive an interface from a user-supplied path or accept arbitrary operation JSON. Construct typed `CreatePlan` values from the immutable Reconciliation evidence and the current Authorization.

A stale source Observation must cause a new authorized Discovery run before Plan creation. The implementation must not use a mutable Drift row as a substitute for the captured source values. Unsupported paths remain `unsupported` and produce no Operation Plan.

**Completion conditions:**

- Exactly one reviewed Drift path maps to MTU for exactly one Resource and one authorized interface.
- The exact JSON Pointer and normalized Adapter field are recorded in the implementation design and fixture tests.
- Interface identity is derived from the validated Authorization / Inventory binding.
- MTU values are typed and range-checked before Plan creation.
- Caller-provided command text, arbitrary Adapter payloads, arbitrary Resource IDs, and unknown JSON fields are rejected.
- Unsupported or ambiguous paths create no Operation Plan, Task, Job, or mutation.
- The created Plan is linked to the Reconciliation and includes its immutable source binding.

**Test approach:** Positive mapping fixtures from persisted Discovery Observations. Missing / malformed MTU, unexpected JSON shape, path spoofing, wrong interface, changed Observation, changed Desired State revision, changed Authorization, and cross-Tenant cases. Verify Plan creation uses the one Resource and the current authorization ID.

**Implemented contract:** Linux Native normalization maps raw `ifname` to `interfaces[].name` and preserves numeric `interfaces[].mtu`. For an Authorization-selected interface, it exposes that one MTU at the canonical Drift alias `/network/mtu` while retaining the full interface list. The exact Observation pointer is resolved dynamically as `/interfaces/{index}/mtu`. The Discovery Authorization selector is `target.interface`. Inventory identity is resolved by the unique `(tenant_id, resource_id, name)` key and its stable UUID is retained in Plan provenance. The MTU Handler receives the selected interface name in the fixed three-field `desired_state` (`action`, `interface`, `mtu`). See [Phase 3.3-C typed MTU Plan mapping](./phase3-3-c-typed-mtu-plan.md) for the exact contract and persistence details.

Phase 3.3-C creates and links the typed Plan atomically with its immutable Reconciliation source evidence, Audit, and Outbox transitions. The Plan's canonical digest includes the source binding, but Preview and Digest generation remain Phase 3.3-D. No WorkPlan Task, Job, Device Agent command, Apply, Approval, or automatic execution is created in C.

### 3.3-D — Preview, Digest, Approval, and Invalidation

**Dependencies:** 3.3-C and existing Operations Preview / Approval services.

**Scope:** Run the existing Adapter Preview and include the Reconciliation binding, Desired State revision, source evidence IDs, and Authorization fingerprint in the canonical digest. Give each Preview a distinct revision / identity. Require Approval for every initial-scope MTU reconciliation, even if Adapter risk classification would not otherwise require it. Require a different Principal from the requester.

Close the current expired-Preview approval gap. Approval must be rejected after expiry and must be bounded by the specific Preview instance's expiry. A Desired State revision, source Observation, Authorization, requester authority, Policy, Protection, Plan content, or Preview change invalidates the pending Approval. Apply must recheck those bindings at the external-operation boundary.

**Completion conditions:**

- Digest changes when any source evidence or Desired State revision changes, even if the desired MTU value is unchanged.
- A Preview refresh gets a new revision / identity and cannot reuse Approval from an older Preview.
- An expired Preview cannot receive Approval or proceed to Apply.
- Only a different Principal can approve the current digest.
- Every Apply path requires a current Approval for the exact digest and Preview revision.
- Changes to Authorization, Policy, Protection, requester state, or Desired State prevent Apply.
- There is no automatic Approval or automatic Apply path.

**Test approach:** Digest determinism and invalidation tests. Desired State changes that change the MTU and changes that preserve the MTU value but increment its version. Observation / Snapshot replacement. Authorization disablement and target change. Principal disablement and Policy revocation. Preview expiry before Approval and before Apply. Preview refresh with an identical Adapter preview. Same-Principal Approval rejection.

**Implemented Approval validity behavior:** `get_plan` derives `currently_valid` for Reconciliation Approvals from the current Plan Digest and Preview, both Principal states, the requester's Plan / Apply permissions, the approver's `operations:approve` permission, current Discovery Authorization state / permissions / target fingerprint, Reconciliation and Desired State revisions, source Drift / Observation / Snapshot evidence, Inventory Interface identity, and effective Resource Protection. This is a read-only projection. It can report `currently_valid: false` before an Apply attempt writes `invalidated_at`, `invalidation_reason`, Audit, and Outbox records. Apply repeats the checks in the existing transaction while holding Plan, Resource, and policy-subject locks. Database errors propagate from listing and do not become a false validity result. Non-Reconciliation Operations retain their existing behavior. The integration suite verifies requester / approver disablement, approver Policy revocation, requester Plan / Apply permission revocation, Authorization and Protection changes, Desired State / Observation evidence changes, and database-error propagation.

### 3.3-E — WorkPlan Task, Job, and MTU Handler Integration

**Dependencies:** 3.3-D and PR #14 integration. This increment must not begin execution integration against a `main` branch that lacks the MTU Handler contract.

**Scope:** Create one automated WorkPlan Task linked to the approved Operation Plan and the Reconciliation revision. Enqueue one Job through the existing `workplan_task_jobs` flow and deterministic Job idempotency key. Reuse `resource.interface.mtu.set`, the existing Operations Job handoff, and the enrolled Device Agent. Extend the trusted Task / database binding so the Handler can verify the current Reconciliation revision and Desired State version immediately before the external Apply boundary. The current PR #14 Task payload only carries Operation Plan ID and Plan Digest, so this evidence binding is an explicit compatibility item.

Keep the Handler NonReplayable and preserve existing Apply / Verify / Rollback and Indeterminate recovery behavior. Both mutation gates remain default-off.

**Completion conditions:**

- One Reconciliation creates at most one WorkPlan Task and one logical Job execution.
- The Task is linked to one Resource and the exact Plan ID, digest, and Reconciliation revision.
- The Handler rejects a stale Desired State revision or source binding before external execution.
- Existing Operations Resource ownership remains the only mutation ownership authority.
- Agent identity, epoch, generation, command ledger, and human Resolution guarantees remain intact.
- Job / Task / Operation state transitions are consistent after normal completion, known failure, cancellation, lease loss, and Indeterminate outcome.
- There is no automatic retry of an uncertain external MTU operation.

**Test approach:** Existing PR #14 real-Agent and isolated namespace suites, plus Reconciliation-specific binding tests. Duplicate enqueue and repeated Worker delivery. Desired State change before enqueue, before Job claim, and immediately before the external boundary. Two-Core Resource contention. Lost Agent response, Core stop, Apply result persistence failure, Verify mismatch / compensation, and Indeterminate Resolution. Run mutation tests only with disposable PostgreSQL and dummy interfaces in a temporary namespace, with explicit test-process opt-in.

### 3.3-F — Fresh Observation and Convergence Decision (included in E)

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

**Implementation status (2026-12-24):** Implemented with Phase 3.3-E and merged through PR #22. Migration 0029 adds the immutable WorkPlan Task binding and durable verification lease. Migration 0030 adds constrained recovery from persisted successful Apply and Verify Operation Runs. The Core Verification Worker claims read-back work with a database lease and generation fence, performs a fresh read through the captured Discovery Authorization, verifies the post-Apply Observation and Snapshot, and checks the exact current Desired State / Interface / Authorization / Drift bindings before `converged`. Failures retain `verification_pending` and retry only read-back. Human Job resolution can schedule read-only verification after a confirmed success. This integration does not create a second Job or mutation path for read-back.

### 3.3-G — UI, Audit, and Outbox Integration

**Dependencies:** 3.3-A through 3.3-E. The post-Apply Observation and convergence behavior described in 3.3-F is already included in E through PR #22.

**Scope:** Expose Tenant-scoped Reconciliation list, detail, and event APIs. The list supports bounded pagination, state filtering, and Resource filtering. Detail joins the immutable source Request, Drift, Observation / Snapshot, Desired State revision, current Authorization fingerprint, Plan / Preview / Approval / Operation Runs, WorkPlan / Task, Job / Attempts, and post-Apply Verification lease / latest Observation / Snapshot. The UI supports Drift Request creation, typed MTU Plan creation from captured evidence, Preview / Approval, and adding the approved Task to a selected single-Resource WorkPlan. It reuses the existing Plan Preview / Approval, WorkPlan cancellation, and Job resolution APIs. It also displays the lifecycle, stale evidence, read-back result, state transition history, related Audit records, Outbox delivery state, and Consumer Receipts.

Every Reconciliation state transition already writes its history, Audit, and Outbox event through the existing database transaction / trigger. Phase 3.3-G reads those durable records and existing Consumer Receipts. It adds no duplicate transition writer, new broker, event consumer, or mutation path. No UI action bypasses server-side policy, digest, freshness, or Approval checks.

**Completion conditions:**

- List and detail endpoints enforce Tenant scope. Listing is bounded to 100 rows per page and supports status / Resource filters.
- Detail permission checks cover Operations / Discovery and require WorkPlan / Job read permissions when those linked projections are included. Event history requires Audit read access and Discovery access to the linked Resource.
- Source Observation / Snapshot, captured and current Desired State, and captured Authorization fingerprint are visible with stale-binding indicators.
- Plan Digest, Preview revision / expiry, requester / approver identity, approval validity, Operation Runs, Task / Job Attempts, read-back evidence, and final Reconciliation status are traceable from one view.
- `verification_pending` explicitly means known successful Apply / Verify with fresh read-back still pending. `indeterminate` explicitly means an unresolved external-operation outcome. They are never conflated.
- Human actions reuse existing typed APIs. Plan creation accepts no client-supplied Plan payload. Task creation requires an approved current Preview and a WorkPlan whose only Resource target matches the Reconciliation. Direct cancellation is limited to unlinked work before execution. A linked unstarted Task is cancelled through its WorkPlan. Indeterminate Job Resolution exposes only the existing confirm-succeeded, confirm-not-applied, and confirm-failed decisions. The UI does not expose replay authorization or arbitrary command / mutation payloads.
- State transition history, Audit rows, Outbox status, and Consumer Receipts are read from the existing Tenant-scoped persistence path.

**Test results (2026-12-24):**

- `cargo fmt --all -- --check`, `git diff --check`, and `bash -n scripts/test-integration.sh` pass.
- `cargo test --locked` passes 79 tests. 115 PostgreSQL-backed / environment-dependent tests remain ignored in the default harness.
- `cargo clippy --all-targets --locked -- -D warnings` passes.
- The focused disposable PostgreSQL runner passes both new integration tests. They cover paginated and filtered read projections, Tenant isolation, captured evidence, Audit / Outbox history, stale-revision cancellation, and HTTP Operations / Audit permission requirements.
- `pnpm run build` and `pnpm test` pass. The frontend suite reports 11 passing tests.
- The production build retains two existing Svelte accessibility warnings in unrelated dialogs in `App.svelte`.

The full disposable PostgreSQL suite, multi-Core / Device Agent fault injection, and full end-to-end Apply-to-convergence acceptance remain part of Phase 3.3-H.

**Implementation status (2026-12-24):** Implemented and focused-verified on `codex/phase3-3-g-reconciliation-ui`, based on `a938b5e7c273c6176b281e699dc7e16406d82380`. The read API and Svelte page are in place. The service layer uses tenant-filtered joins and reuses Operations, WorkPlan, Job, and Reconciliation read services. Event history reads the append-only transitions and Audit records, and correlates matching Outbox rows with `event_consumer_receipts`. Pre-execution cancellation uses the existing revision-checked Reconciliation transition, so the database trigger writes history / Audit / Outbox atomically. The focused PostgreSQL tests verify the UI projection, page boundaries, cross-Tenant reads, Audit / Outbox projection, stale cancellation, and HTTP permission boundaries. The frontend suite verifies all persisted state labels, safe cancellation and Task gating, post-Apply Observation recognition, and the exact supported Job Resolution payload. See the test results above. No production database or physical interface was used.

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

**Verification log (2026-12-25):**

- H branch: `codex/phase3-3-h-integration-recovery-verification`, based on G / PR #23 HEAD `72ab3c260c3ad4008737c05639e14dfd4271d6b9`. G's worktree and PR #23 were not modified. PR #20's license audit was not touched.
- `cargo check --locked --features test-core-harness --bin marron-core-test-harness` passed after registering the Phase 3.3 reconciliation modules in the test-only Core harness.
- `cargo fmt --all -- --check`, `git diff --check`, `cargo check --tests --locked`, and `cargo clippy --all-targets --locked -- -D warnings` passed. `cargo test --locked` passed 80 tests with 0 failures and 117 ignored PostgreSQL / environment-dependent tests. `cargo check --tests --locked` compiled the new H concurrent-detail-read integration test.
- `MARRON_KEEP_TEST_LOGS=1 bash scripts/test-integration.sh` completed successfully against a disposable PostgreSQL 18 container after adding the H test. All 100 registered integration cases passed, including `phase3_3_h_concurrent_detail_reads_during_plan_and_task_transitions`. The shell returned exit code 0. The test-only PostgreSQL container was removed by the script.
- This PostgreSQL run exercised the existing request deduplication / Worker fencing and separate Worker-process claim tests, A-G migration / Plan / Approval / Task / Job / read-back / rollback tests, the duplicate Outbox receipt and expired-delivery Lease tests, and G's UI/API projection and authorization tests. The new H concurrent-detail-read test was included in the 100-case run and passed against disposable PostgreSQL 18. It performs four concurrent readers while Plan approval and WorkPlan Task binding transition, then verifies the final Plan Digest and Task projection.
- `scripts/test-device-agent-netns.sh` passed. It created a distinct temporary network namespace (`net:[4026535386]` versus host `net:[4026531833]`), verified `CAP_NET_ADMIN`, created dummy interfaces only, and passed Agent readiness, duplicate / stale-generation rejection, signed identity / epoch mismatch rejection, concurrent Resource command ordering, Agent restart continuation with the same operation ID, status reconciliation after a withheld response, unknown outcome fencing, and independent Resource outcome checks. The namespace was destroyed on exit.
- `MARRON_KEEP_TEST_LOGS=1 bash scripts/test-core-processes.sh` started two independent production Core processes against one disposable PostgreSQL 18 database. Core A was killed and restarted while Core B remained available. The following existing D.2 cases passed before the script stopped: peer-Core Operation / Resource fencing after Core A death, Maintenance scheduler crash and assignee Protection retry, crash after Job claim but before the external-effect boundary, crash after the durable external marker before Adapter dispatch, and one shared Job claimed once across both live Core Worker loops.
- The same two-Core script then failed in the existing D.2 case `phase3_d2_full_core_distinct_jobs_compete_for_one_resource_across_processes`. After the Resource lock was released, the 30-second completion deadline observed Job states `running` and `failed`. The failure is unresolved. The script stopped at this point, so later Job-versus-Operations contention and test-Adapter Apply / Verify / Rollback crash cases in that script were not run. Logs were preserved at `/tmp/marron-core-process-test.HOn5Lf`.
- A second fresh `MARRON_KEEP_TEST_LOGS=1 bash scripts/test-core-processes.sh` run passed the peer-Core Operation / Resource fencing case, then failed earlier in `phase3_d2_full_core_maintenance_scheduler_crash_and_assignee_protection_retry`. After Core A was stopped during the due-state transaction and Core B resumed, the 45-second recovery deadline still observed Maintenance `scheduled` with zero events and zero Outbox rows. The same test had passed in the first run. This establishes a second intermittent / timing-sensitive multi-Core recovery failure. Logs were preserved at `/tmp/marron-core-process-test.Nun9dy`. The script stopped here, so the later Job claim, external marker, Resource contention, Job-versus-Operations, and test-Adapter crash cases were not rerun.
- The complete campaign subsequently passed twice with fresh disposable PostgreSQL 18 databases. First, a diagnostic copy of `scripts/test-core-processes.sh` with PostgreSQL lock-wait logging enabled passed all steps and recorded no PostgreSQL deadlock (`/tmp/marron-core-process-test.mdASp1`). Then the repository's unmodified `MARRON_KEEP_TEST_LOGS=1 bash scripts/test-core-processes.sh` passed from start to finish with exit code 0 (`/tmp/marron-core-process-test.Zfd4oo`). Both independent production Core processes were kept available through peer recovery, Maintenance restart, two-Job / one-Resource arbitration, and Job-versus-direct-Operations exclusion. The test-harness Core pair then passed crashes after Job claim, after the external marker, after Adapter completion but before result persistence, after Job-to-Operation handoff, during Job-origin Verify / Rollback, and during direct Verify / Rollback. Recovery evidence repeatedly showed the complete Resource owner set retained for unknown external outcomes, one Recovery Audit, and zero stale writes. No test asserted that an idempotent read-only Job must execute only once before its external boundary. The D.2 contention assertion now checks that the persisted Job attempt count matches its durable attempt history, allows idempotent read retries before an external effect, and still requires an unknown external outcome to have exactly one external-started attempt. The complete sequential campaign is now verified.
- Each of the two failing process scenarios was then repeated alone with a fresh disposable PostgreSQL 18 database and two newly started production Core processes. `phase3_d2_full_core_maintenance_scheduler_crash_and_assignee_protection_retry` passed 1/1 in 44.06 seconds, with Core B committing `confirmation_pending`, one event, one Outbox row, and the assignee Protection retry completing (`/tmp/marron-core-process-test.Td9AQg`). `phase3_d2_full_core_distinct_jobs_compete_for_one_resource_across_processes` passed 1/1 in 2.03 seconds (`/tmp/marron-core-process-test.E7Vcb3`). These isolated passes show both scenarios can pass with two live Cores. The failures in the sequential full campaign remain unresolved. Interference or timing across scenarios is a working hypothesis only. The overall two-Core process campaign is not accepted as complete.
- A subsequent `MARRON_KEEP_TEST_LOGS=1 bash scripts/test-device-agent-operations.sh` run completed the nested test process with exit code 101 inside its isolated user/network namespace. The multi-Core multi-Resource overlap segment passed and reported Core B's `[20,21]` request rejected with HTTP 409, zero Runs / commands / owners, and Core A completed successfully. The test then failed at `src/operations_integration_tests.rs:14150` while enqueuing the first MTU WorkPlan Job. The legacy D.2 helper creates an MTU Task and tries to enqueue it directly, but the current Phase 3.3 contract returns HTTP 409 with `MTU Tasks can only be enqueued when linked to an approved Reconciliation Plan`. This is an outdated test workflow that needs to exercise Device Plan Request → Reconciliation → typed MTU Plan / Preview / Approval → bound WorkPlan Task before enqueue. No production bypass was added. Preserved artifacts are under `/tmp/mda-4e7bbf37d9674b59be01e807f36d28b4`. The Agent / Core Apply / Verify / Rollback assertions after this point did not run.
- An initial full PostgreSQL run exposed an HTTP information-disclosure issue. Reconciliation detail and event reads returned 404 for an unknown ID before checking the corresponding tenant-wide read permission. The handlers now require `operations:read` or `audit:read` before returning 404 when the row does not exist. The focused `reconciliation_read_api_requires_operations_and_audit_permissions` PostgreSQL test passed after this change.
- The full PostgreSQL rerun also exposed an overly aggressive 100 ms heartbeat interval in the synthetic Phase 3.3-E rollback test. The test-only interval was increased to one second while keeping its eight-second Job lease. The isolated PostgreSQL test passed after this adjustment. Production Worker defaults were not changed.
- `scripts/test-device-agent-operations.sh` was attempted, but its Native execution calls returned `UNAVAILABLE` / connection timeout and no final output or exit status was captured. A preserved `/tmp/mda-1b9cc92fb5e542559de9fd1da2842987` test directory contains startup logs for two test Core processes, so the attempt reached at least the Core startup stage. Device Agent logs in that directory are empty, and there is no evidence that the Operations assertions completed. A later retry again returned `UNAVAILABLE`. Treat this campaign as inconclusive. The separate namespace-only safety campaign above did complete successfully.
- The new `phase3_3_h_concurrent_detail_reads_during_plan_and_task_transitions` test starts four readers on the independent fixture connection pool while the approved MTU Plan is bound to a single-Resource WorkPlan Task. It passed in the 100-case PostgreSQL 18 run and verifies read availability plus the final Plan Digest, approval, and Task binding.
- Added `phase3_3_h_full_core_reconciliation_device_agent_mtu` and `scripts/test-phase3-3-h-device-agent-operations.sh` to exercise the real single-Resource Reconciliation workflow through two independently spawned Core processes and one real Device Agent. The runner starts disposable PostgreSQL 18, enters a new user / network namespace, creates only dummy interface `marron-h`, and enables mutation settings only in the test Core / Agent child processes. Core A and Core B simultaneously submit the same Drift `plan` request. Both responses identify one Request Fingerprint and one Request row, with one request reported as deduplicated. The test then covers Request Worker intake, typed MTU Plan retrieval from the second Core, Preview, a distinct human Approver, idempotent bound WorkPlan Task creation from the second Core, simultaneous duplicate Job enqueue requests through both Cores, Job claim, Device Agent Apply / Verify, fresh Discovery Observation / Snapshot, and `converged` finalization. SQL assertions confirm one Reconciliation for the Request, one Plan for the Reconciliation, one MTU Task, one Task / Job link, `attempts=1`, one successful Apply Run, one successful Verify Run, one successful Apply command, zero remaining Resource owners, one immutable Reconciliation / Task binding, and nine Job-associated Outbox events. This verifies the integrated duplicate-request / duplicate-enqueue happy path under two live Cores, but does not by itself prove lease expiry / fencing or forced competing Worker claims.
- The first end-to-end run exposed a production read-back defect. Migration `0025_phase3_3_a_reconciliation.sql` widens `resource_desired_states.version` to PostgreSQL `BIGINT`, while `reconciliation_execution::DesiredStateRow` decoded it as `i32`. The read-back worker therefore retried and left the Reconciliation in `verification_pending`. Changed the decoded field to `i64` and compare it directly with the captured `i64` version. The successful two-Core end-to-end rerun confirms the read-back now reaches `converged` against a fresh post-Apply Observation. No migration or production Mutation Release Gate change was made.
- `cargo fmt --check`, `git diff --check`, and `cargo test --locked --no-run --bin marron-core --features test-core-harness,device-agent-netns-tests` passed after the H test and read-back fix. The final `scripts/test-phase3-3-h-device-agent-operations.sh` run passed 1/1 in 6.44 seconds. The test output recorded two Core processes, one Resource / Interface / MTU, disposable PostgreSQL, successful Apply / Verify / fresh Observation, and zero remaining ownership rows.
- `cargo test --locked` passed with 80 passed, 0 failed, and 118 ignored PostgreSQL / environment-dependent tests. `cargo clippy --all-targets --locked -- -D warnings` passed. An additional Clippy run with `--features test-core-harness,device-agent-netns-tests` was attempted and stopped on four existing `dead_code` warnings in test-only harness modules (`expire_preview_for_test`, `reconciliation_read::list`, `reconciliation_read::events`, and `workplans_httpapi::router`). No lint warning was reported in the new H test or `DesiredStateRow` correction.
- The existing 100-case disposable PostgreSQL 18 integration run also passed the A-G request / Worker, Plan / Approval / Task / Job, read-back / rollback, duplicate Outbox receipt, expired Outbox delivery lease, and G projection cases. Those are existing test cases. They do not replace the still-pending H-specific process-stop and forced multi-Core race checks below.

**Remaining verification and acceptance gaps:**

- Update the legacy `phase3_d2_full_core_device_agent_operations` integration scenario so MTU WorkPlan Tasks are created through an approved Reconciliation binding, then rerun its broader real Device Agent / Core Verify, Rollback, and crash-recovery campaign inside the dummy-interface namespace. Its current legacy setup remains rejected by the Phase 3.3 enqueue guard before its first MTU Job. The new H happy-path test covers one Apply / Verify / fresh read-back sequence, but does not cover the full legacy scenario's later Rollback and crash boundaries.
- Exercise the Phase 3.3 HTTP API / UI lifecycle against two live Cores, including server-side stale Approval rejection, Job Indeterminate Resolution, missing or delayed Outbox receipts, and stale browser data.
- Add runtime evidence for expired verification-lease reclaim / stale-generation fencing and for process interruption at the remaining H-specific boundaries. Existing E tests already cover read-back persistence rollback and recovery without creating another Apply / Verify Operation Run, and existing Job Outbox tests cover duplicate receipt / expired delivery-generation fencing.
- Extend the H two-Core integration fixture to force Core A to own a Request or Verification lease while Core B concurrently attempts the same work, then stop Core A, expire the lease, and prove the old generation is fenced after Core B reclaims it. The current H test starts two Core processes concurrently and exercises the full workflow successfully, but does not inject this deterministic ownership / crash sequence.
- Keep Phase 3.3-H and overall Phase 3.3 acceptance incomplete until the above gaps are either passed or explicitly resolved with an accepted limitation. Do not report the failed or unrun checks as successful.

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
3.3-E WorkPlan / Job / MTU Handler
       |
       +--- 3.3-F Fresh Observation / Convergence (integrated in E)
       |
3.3-G UI / Audit / Outbox projection
       |
3.3-H End-to-end / multi-Core verification
```

The Audit / Outbox transaction contract begins in 3.3-A and 3.3-B. PR #22 merged E and the F read-back / Convergence implementation. G consumes the full durable state model and H verifies it across multiple Core processes and interruption boundaries.

Phase 3.3-A through D are merged through PR #21. Phase 3.3-E and the F read-back / convergence behavior are merged through PR #22. Phase 3.3-G is implemented and focused-verified on the current branch, with publication pending. H remains the end-to-end, multi-Core, Agent namespace, and recovery acceptance increment. Preserve the existing PR #14 Handler / Agent contracts and both default-off mutation gates.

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
