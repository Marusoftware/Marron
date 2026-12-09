# Phase 3.2-D.2-B — Resource Execution Ownership Registry and Operations Recovery

**Status:** D.2-B implementation and its PostgreSQL 18 migration / Recovery integration checks were delivered in merged PR #12. D.2-C subsequently added the Job-to-Operations handoff and joint Job / Run resolution in merged PR #13; see the [D.2-C implementation record](./phase3-2-d2-c-atomic-job-operations-handoff.md). Independent-process checks were expanded in the [D.2 release-gate verification record](./phase3-2-d2-release-gate-verification.md); full Core crash and multi-host coverage remains outstanding.

**Parent design:** [Phase 3.2-D.2 — Job / Operations Mutation Integration](./phase3-2-d2-job-operations-mutation.md).

**Migration:** `0022_resource_execution_ownership`.

## 1. Scope

D.2-B establishes one durable database owner for each `(tenant_id, resource_id)` and makes direct Operations Runs recoverable. Job scheduling / Attempt state and Operations Run state remain separate state machines. D.2-C extends this Registry with an atomic Job-to-Run handoff and joint Job / Run resolution. A production mutating Job Handler remains deferred to D.2-D.

## 2. Canonical Resource owner

`resource_execution_ownerships` is the only writable Resource execution owner table. Its primary key is `(tenant_id, resource_id)`, so a Job and an Operation cannot both own the same Resource in a committed database state.

The owner discriminator is `job` or `operation`. Job rows identify the exact Job, Attempt number, Job generation, and Attempt lease owner. Operation rows identify the Operation Plan and Run. Both forms carry an ownership generation, state, timestamps, and lease expiry. Optional WorkPlan / Task identity is stored on the owner row for projection and future handoff history.

Tenant-composite foreign keys bind the owner, Run / Plan, Job / Attempt, WorkPlan / Task, and Resource to the same Tenant. Check constraints require the owner fields to be mutually exclusive, require WorkPlan and Task identity to be both present or both absent, and permit only `active` and `indeterminate` owner states. Indeterminate owners have an infinite expiry.

`resource_execution_ownership_generations` preserves a monotonic generation counter for each Tenant / Resource after the live owner row is released. `resource_execution_next_generation(tenant_id, resource_id)` atomically increments the value. A database trigger requires a new owner to use the current counter and rejects owner reassignment without a strictly newer token. An existing owner may renew with its unchanged token even when a failed competing acquisition has consumed a generation. A later owner therefore cannot reuse a prior generation after delete / reacquire. Gaps are allowed, reuse is not.

## 3. Legacy lock migration

Migration `0022` checks the legacy lock tables before changing their authority:

- It aborts when the same Tenant / Resource appears in both `job_resource_locks` and `operation_resource_locks`; it never chooses one owner.
- It aborts when an Operation lock references a terminal Run, because that relationship requires explicit reconciliation.
- It aborts when an Operation lock references a Resource outside the referenced Plan target set, because backfilling the Plan targets alone would otherwise lose that legacy owner.
- It preserves exact Job Attempt / generation / lease-owner identity and preserves Job or Attempt Indeterminate state as a fenced owner.
- It backfills every target of each running Operation Run. An expired or incomplete legacy lock set changes the Run to Indeterminate and retains every Plan target as an Indeterminate owner.
- It adds Run lease metadata and durable resolution history before dropping the writable legacy tables.

The names `job_resource_locks` and `operation_resource_locks` remain as read-only compatibility views for existing diagnostics. An `INSTEAD OF` trigger rejects writes. Runtime acquisition, renewal, recovery, and release paths use `resource_execution_ownerships` directly. The Operation owner has a composite Tenant / Plan / Run foreign key, so its Plan identity must match the referenced Run.

The Down migration first checks whether any owner row, generation history, resolution history, Operation Run fencing / external-effect history, Job-origin binding, Operations Resolve policy snapshot, or unified-owner conflict history would be lost. It fails closed if any such data exists. Only an empty, representable Registry may be removed and the original lock tables restored.

## 4. Direct Operations Run lease and execution boundary

Every direct Apply, Verify, and Rollback Run receives a random lease owner, a positive Run lease generation, and a 15-minute lease. Each target Resource receives its own persistent Registry generation. Resource targets are sorted and locked by UUID before the Registry rows are inserted in the same transaction as the Run.

The process heartbeat renews the Run and the complete Registry owner set together. It stops if the Run identity / lease expires or the Registry update does not affect the entire target set. Before calling an Adapter, Core records `external_started_at` and renews both lease sets in a fenced transaction. Adapter execution happens after that transaction commits.

Finishing a Run checks its exact lease owner / generation / live expiry and releases its complete Resource owner set in the same transaction as the terminal result. A failure before the external boundary is a known failure and releases ownership. A failure after the boundary is Indeterminate: the Run and all of its Resource owners become Indeterminate, and the Resource rows remain present with infinite expiry.

## 5. Recovery across Core instances

Every Core starts an Operations recovery worker. It polls every 15 seconds and selects expired direct Runs through PostgreSQL row locking with `FOR UPDATE ... SKIP LOCKED`. The worker locks the Plan before target Resources, rechecks the Run lease, and appends its state change and Audit record in one transaction.

If `external_started_at` is NULL, the Core has durably recorded that the Adapter boundary was not crossed. Recovery marks the Run `failed`, sets its completion time, updates the Plan (`failed` or `verification_failed` for Verify), and releases only that Run's active Registry rows. If the marker exists, an Adapter call may already have taken effect: Recovery marks the Run and its owners `indeterminate`, repairs missing owner rows only where no other owner exists, retains the complete matching owner set with infinite expiry, and leaves conflicting owners untouched.

No worker reclaims an uncertain owner merely because its timestamp expired. A stale executor cannot commit its Run result after Recovery changes the Run state, and its completion path cannot delete Indeterminate Registry rows. A conflicting owner remains independently fenced; Recovery reports an incomplete owner set in Audit rather than taking ownership away from it.

## 6. Human resolution API

The direct Operations recovery endpoints are:

- `GET /api/v1/operations/runs/{run_id}/resolutions` — list immutable resolution history; requires `operations:read` for every target Resource.
- `POST /api/v1/operations/runs/{run_id}/resolve` — resolve a direct Indeterminate Run; requires `operations:resolve` for every target Resource.

The request carries one of `confirmed_succeeded`, `confirmed_failed`, or `confirmed_not_applied`, a non-empty rationale of at most 2,000 characters, and a non-empty JSON evidence object of at most 64 KiB. Credential / secret / token / password / private-key fields are rejected. Both Tenant Policy authorization and Effective Protection must allow `operations:resolve` on every target Resource; the default Protection snapshot denies it. Resolution records bind the Tenant, Run, actor, decision, rationale, evidence, and timestamp. Database triggers make resolution history append-only and reject a resolution unless the Run is Indeterminate.

The direct Operations resolution transaction locks Plan, all target Resources, and the Run in the shared order. It verifies that every target still has an Indeterminate owner for this Run, appends the resolution and Audit record, updates Run / Plan status, and removes the full owner set atomically. Partial release is rejected. D.2-B recovery scans direct Runs only. Job-originated Run recovery and resolution were added in D.2-C and are recorded in the [D.2-C implementation record](./phase3-2-d2-c-atomic-job-operations-handoff.md).

## 7. Other Resource owner consumers

- Job Resource acquisition / renewal / recovery / replay / resolution writes the Registry. Heartbeat renewal must match the exact Job / Attempt / Generation and cover every WorkPlan target. Cancelling a retry after an external effect moves the Job to Indeterminate and retains its owner until resolution. A different Job, an Operation, or an Indeterminate owner cannot be replaced through expiry alone.
- Direct Operations acquisition checks any existing owner and writes its own Registry row only after locking all target Resources.
- Manual Protection and Maintenance start / resume check for any Registry owner, regardless of expiry or state.
- WorkPlan / Maintenance conflict evaluation reports any Registry owner, including Job / Attempt, Operation Plan / Run, WorkPlan / Task, generation, expiry, and owner state.
- The existing `resource.state.collect` Handler keeps its read-only contract and uses the existing Job external-operation boundary.

## 8. Verification record

The following checks completed successfully on the D.2-B branch:

- `cargo fmt --all`.
- `cargo check --all-targets --locked`.
- `cargo clippy --all-targets --locked -- -D warnings`.
- `cargo test --all-targets --locked`: 63 passed, 0 failed, 21 ignored. The ignored cases are PostgreSQL integration tests and a network-namespace test; the PostgreSQL cases were run separately by the integration script.
- `bash scripts/test-integration.sh` against a disposable PostgreSQL 18 container: all 20 configured integration cases passed. This includes Migration `0022` Up / guarded Down / empty Down / re-Up, legacy compatibility views, Tenant and Resource fixtures, stale Generation rejection, Operations Apply / Verify / Rollback compatibility, concurrent Recovery workers, recovery after the external Adapter boundary, known failure before the boundary, stale executor fencing, evidence validation, explicit resolution, and WorkPlan / Maintenance / Protection / Job / Outbox / `resource.state.collect` regressions.
- `git diff --check`.

The PostgreSQL Recovery test exercises two concurrent Recovery calls against the same PostgreSQL database and simulates an executor whose Adapter call is still outstanding. It does not constitute a long-running multi-process / multi-host Core crash campaign or exhaustive Job-vs-Job and Job-vs-Operations acquisition stress test. Those broader failure and concurrency scenarios remain release gates; the tests that were not run are not represented as successful.

## 9. D.2-C boundary

D.2-C implements the atomic WorkPlan / Task / Job Attempt to Operation Run handoff and the atomic return between phases. It binds the exact Job / Attempt generation to the Operation Run, preserves the original requester and Worker executor identities, checks phase-specific Operations permissions and Effective Protection, retains one Registry owner across Apply / Verify / Rollback, and coordinates Job / Run recovery and resolution. A production mutating Job Handler is still not registered; that belongs to D.2-D.
