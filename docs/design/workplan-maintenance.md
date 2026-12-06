# WorkPlan and Maintenance Design

**Document status (2026-12-06):** Accepted domain direction. Phase 3.2-A WorkPlan Core is merged by PR #8 (`0168f30`); Phase 3.2-C Maintenance lifecycle is merged by PR #11. Phase 3.2-D Task-to-Job integration and Phase 3.2-D.1's first production Handler are implemented on `codex/phase3-2-d-workplan-job` (base `d96faf3`) and included in the existing Draft PR #12. The D.1 focused handler tests, five targeted PostgreSQL integration tests, test-target compilation, and Clippy pass locally.
**Last reviewed:** 2026-12-06
**Implementation baseline:** `main` at `d96faf37f473b8a3415ed68d1c5e054db8a10328` (includes Phase 3.2-A WorkPlan Core, Phase 3.2-B Protection ownership, Phase 3.2-C Maintenance, and the merged Phase 3.1 foundation).
**Phase 3.1 dependency:** PR [#6](https://github.com/Marusoftware/Marron/pull/6) merged by `e0046b1`.
**Scope:** Internal engineering design and implementation status (2026-12-06). Phase 3.2-A WorkPlan Core and Phase 3.2-C Maintenance are merged into `main` (PRs #8 and #11). Phase 3.2-B Protection Multi-owner Registry is present in the merged baseline. Phase 3.2-D WorkPlan Job integration and Phase 3.2-D.1's first production Handler are implemented on `codex/phase3-2-d-workplan-job` (base `d96faf3`) and are included in Draft PR #12.

**Phase 3.2-B implementation:** Merged migration `0019` introduces one typed Owner Registry row per Request, independent Manual Source grouping, a minimal Maintenance identity anchor, immutable Policy snapshots, a PostgreSQL-time Effective Protection evaluator, legacy backfill / compatibility triggers, and a one-way database cutover barrier. Operations and WorkPlan routes use the shared evaluator and Resource lock boundary. The detailed implementation contract and exact API routes are in [the Phase 3.2 detailed design](phase3-workplan-maintenance.md).

The detailed Phase 3.2 specification is [Phase 3.2 — WorkPlan, Maintenance, and Protection Design](phase3-workplan-maintenance.md). This document preserves the accepted domain direction and summarizes the recommended design boundary.

## 1. Status vocabulary

- **Draft** — under discussion; no decision made.
- **Proposed** — a concrete design recommendation that still needs review.
- **Accepted** — a policy or direction explicitly accepted by the user; implementation may still be absent.
- **Implemented** — present in the named code snapshot.
- **Superseded** — replaced by a later decision.

Accepted requirements must not be described as implemented functionality.

## 2. Accepted domain policies

| Topic | Accepted direction |
|---|---|
| WorkPlan scope | Covers manual and automated work. It is not a Maintenance-only ticket. |
| Targets | One WorkPlan may cover multiple targets. Future non-Resource targets must remain possible. |
| Work ownership | Record assignees, responsible person, schedule, Tasks, progress, result, and completion. |
| Operations boundary | WorkPlan is the parent work record. Actual infrastructure changes use the existing Operations workflow. |
| Maintenance | A separate entity and lifecycle. A WorkPlan does not imply Maintenance has started. |
| Start confirmation | Scheduled time alone never activates Maintenance. An authorized person explicitly confirms the start. |
| Initial Maintenance scope | Resource-level. Recurring Maintenance generation is excluded from the first implementation. |
| Protection granularity | Protection is applied per Resource. |
| Protection ownership | A WorkPlan owns only the Protection Requests it creates. Multiple WorkPlans and independent sources may protect one Resource concurrently. |
| Protection release | Completing a WorkPlan releases only its own requests. Other active requests keep the Resource protected. |
| Conflict handling | WorkPlan conflicts warn but do not by themselves block creation, editing, or starting. |
| Observation | Discovery, Observed State, and monitoring continue during Protection where operationally safe. |
| Change control | Automated mutation and Apply must consult Effective Protection. |
| Progress | Support Task-derived and manual progress. Hybrid exposes both values separately. |
| External integrations | Chat / Calendar are future integrations. Marron Core remains the authoritative WorkPlan store and authorization boundary. |

## 3. Current implementation baseline

### 3.1 Operations and Resource Protection

The Phase 2 implementation carried into `main` contains Operations Plan, Preview, digest-bound Approval, Apply, Verify, Rollback, operation Runs, per-Resource execution locks, Adapter integration, and Resource Protection.

Migration `0010_operations.sql` created the original `resource_protections` model. At that stage, its partial unique index allowed at most one active row per Resource. Phase 3.2-B adds migration `0019_protection_multi_owner.sql` with one typed Owner Registry and one immutable-policy Protection Request per owner/resource pair, allowing independent owners to protect the same Resource concurrently. Every legacy row, including released history, is backfilled as an independent manual owner; its old `kind` value is preserved as data and is not used to infer a WorkPlan or Maintenance owner. The old table remains a compatibility source during rollout, is mirrored transactionally while `authority='legacy'`, and becomes read-only after the one-way authority switch. The Request model is the authority after cutover.

The Operations implementation checks Protection during Plan creation and Preview and checks it again while acquiring the run and Resource locks for Apply, Verify, and Rollback. Protection creation locks the Resource and refuses to start while an unexpired Operation run lock exists. Protection creation/release write append-only Audit Events.

The original schema could not represent independent simultaneous requests from two WorkPlans. Migration `0019` supplies the aggregate and transaction boundary; removing the old unique index alone would not have been sufficient. This implementation is included in the merged `main` baseline after PR #11.

### 3.2 Other existing domain models

Phase 2 provides tenant-scoped Resource, Interface, Port, Cable, Connection, VLAN, L2Domain, VRF, IPAM Prefix / Address / Assignment, Discovery authorization, Observation / Snapshot, Desired State, and Drift data. These models use explicit same-Tenant foreign keys. They do not share one universal Managed Object identity.

The Policy engine is default-deny; explicit deny takes precedence. Policy actions may be scoped to a Resource. Audit Events are append-only. New domain records must use the authenticated Tenant and same-Tenant foreign keys and reuse the existing Policy and Audit mechanisms.

### 3.3 Phase 3.1 Job dependency

PR #6 was merged by commit `e0046b1` and provides the durable Job / Worker / Outbox foundation, including PostgreSQL lease fencing, per-kind retry safety (`idempotent`, `reconcilable`, `non_replayable`), an external-effect marker, Indeterminate outcomes / resolution, and transactional event delivery / consumer receipts.

Phase 3.2-A WorkPlan records and Manual Tasks, Phase 3.2-B Protection ownership, and Phase 3.2-C Maintenance are merged. Phase 3.2-D adds the Task-to-Job adapter, Resource-scoped Job leases, Outbox projection, and the atomic Job Lease / Resource lock / Effective Protection boundary on `codex/phase3-2-d-workplan-job`. Phase 3.2-D.1 registers `resource.state.collect` as the first production read-only Handler on that branch. Every other unregistered Automated Task kind remains fail-closed. No fallback queue with weaker replay guarantees is acceptable.

## 4. Proposed domain boundaries

### 4.1 WorkPlan

WorkPlan is the parent record for one unit of work. It owns purpose, work type, status, priority, creator, current responsible person, assignments, planned and actual times, targets, Tasks, progress, result, and completion history.

Work types should be bounded, validated strings rather than a closed enum so that future work categories can be added without changing the domain concept for every category.

### 4.2 Work Targets

**Proposed:** begin with a typed Resource target relation. This provides a direct same-Tenant FK and matches the Resource-level Maintenance and Protection boundary.

Do not add a free `target_type + target_id` pair. Do not force every existing entity into a universal registry in Phase 3.2. When a non-Resource target is implemented, add a type-specific relation with a same-Tenant FK and expose a tagged union in the API. Reconsider a shared Managed Object Identity only if several domains demonstrate a real need for shared identity behavior.

Target role (direct target, impacted, dependency, observer) and Protection are separate concepts. Being listed as an impacted target must not automatically protect it.

### 4.3 Task and Operations Plan

Task is the checklist / coordination record for a Manual, Automated, or Verification step. It records assignee, due date, priority, dependencies, result, evidence, confirmation, and optional Operation Plan / Job references.

Operations remains the authority for target pinning, Adapter capability checks, Plan digest, Preview preconditions, Approval, Resource locks, Apply, Verify, and Rollback. Task records the work-level purpose and result and must not reproduce those execution responsibilities.

Task dependencies belong to one WorkPlan. Reject self-edges and any edge that creates a cycle; serialize graph edits by locking the WorkPlan and verify acyclicity transactionally. `succeeded` is the only default satisfying outcome. Optional `skipped` Tasks satisfy a successor only when that edge explicitly opts in; `failed`, `cancelled`, and `indeterminate` block successors. Required skips need a reason, a distinct Policy-authorized approver, and a separate completion exception; Verification Tasks cannot be skipped. Keep immutable per-execution Task attempts rather than overwriting evidence on retry.

**Phase 3.2-A implementation contract:** Manual and Verification Tasks create append-only Attempts. Closed Attempts and their Evidence references cannot be edited or deleted; re-opening a succeeded Manual Task requires an explicit authorized command and creates a new Attempt. A real-world result that cannot be confirmed remains `indeterminate` until a separate resolution record records `succeeded`, `failed`, or `not_applied`. Optional Task skip is a single authorized decision; Required Task skip requires a second distinct Policy-authorized Principal. A Required skipped Task remains unsatisfied and needs a separate audited Completion Exception; Verification Tasks cannot be skipped or waived. Evidence is reference-only in this slice (same-Tenant Operation Run reference or validated HTTPS URI); local paths and uploads are not accepted. The Task / lifecycle contracts are implemented in the Phase 3.2-A base. Maintenance lifecycle is merged in PR #11; Task-to-Job integration is on `codex/phase3-2-d-workplan-job`. The `resource.state.collect` kind is executable through the first production Handler; other unregistered kinds remain closed.

### 4.4 Progress

Keep Task-derived progress and manual progress as separate values. Manual changes record actor, timestamp, old/new value, and reason. In Hybrid mode show both.

**Proposed:** do not persist or display a single combined Hybrid number in the first release. A 50/50 mean, weighted mean, and maximum were compared in the detailed specification; each implies a policy about evidence quality. If a summary is later required, a 50/50 mean may be considered as display-only and must never drive lifecycle transitions.

For Phase 3.2-A, Task-derived progress counts only succeeded Required Tasks using their configured weights; Optional Tasks do not change the figure, and the value is null when no Required Tasks exist. Manual progress is stored independently with actor, time, old/new values, and reason. Hybrid exposes both values without an aggregate.

## 5. Proposed WorkPlan lifecycle

Proposed states: `draft`, `planned`, `in_progress`, `verification`, `completed`, `failed`, `suspended`, and `cancelled`.

- Draft becomes Planned after validating required metadata, at least one Resource target, a responsible assignee, Task references, and an acyclic dependency graph.
- Planned becomes In Progress only through an explicit authorized start command. In Phase 3.2-A, only Pending Manual Tasks with satisfied dependencies are executable; Automated Tasks await the Job adapter and Verification Tasks wait for the Verification state. Require and record a non-empty work-start reason when no executable Task exists. Record actual start once and show current conflict warnings.
- Verification is used only when required Verification Tasks exist.
- Completion requires required Tasks and verification to finish, Maintenance to be ended/cancelled, no linked Job to remain running/retry-waiting/indeterminate, and a result to be recorded.
- Exceptions for incomplete required Tasks need an explicit reason, Audit record, and the appropriate existing Policy authorization.
- Suspended and Failed retain Protection. Cancelled does not release any Request or implicitly cancel Maintenance; Active / Interrupted Maintenance continues to own and retain its separate Protection. Draft / Planned WorkPlan Requests default to pending activation, while Scheduled / Confirmation Pending Maintenance Requests remain pending until explicit start.
- A separate audited close-out lists each owner Request and explicitly releases or retains it. WorkPlan completion releases only its own Requests as part of an explicit completion close-out; a status change alone never releases Protection. Cancelled and Completed remain terminal; create a new WorkPlan for renewed work.

WorkPlan status never implies Maintenance status or Effective Protection.

## 6. Proposed Maintenance lifecycle

Maintenance is a separate Resource-scoped record associated with a WorkPlan. It stores planned and actual times, responsible person/participants, confirmation actor/time, schedule history, status, result, and its own Protection Request association.

Proposed states include `scheduled`, `confirmation_pending`, `active`, `interrupted`, `completed`, `cancelled`, and `missed`.

At the planned time, a due transition moves the record to confirmation-pending and creates a notification event. It does not start Maintenance or activate its Protection. The notification being delivered/read is not confirmation.

**Proposed:** one designated responsible assignee confirms. If that person changes before activation, invalidate the pending confirmation and require the newly responsible assignee to confirm. An overdue reservation remains pending until explicitly confirmed, rescheduled, or closed; no automatic expiry window is selected initially. An authorized emergency immediate-start path records a reason and actor and still checks Operation locks. During Active Maintenance, a Policy-authorized assignment change becomes effective only after the new responsible assignee explicitly accepts. A pending handover leaves the former responsible person accountable; if disabled, another Resource-scoped `maintenance:end`-authorized Principal may close Maintenance with reason and Audit, or initiate an emergency handover that the new person must accept. WorkPlan completion / close-out is blocked while an Active / Interrupted Maintenance handover remains pending. Maintenance may end before its parent WorkPlan completes.

## 7. Protection Request and Effective Protection

### 7.1 Request ownership and identity

A Protection Request is an independently owned request for one Resource, with Tenant, Resource, owner, kind/policy snapshot, reason/details, creator, effective/expiry times, release attribution, state, and timestamps.

**Implemented in Phase 3.2-B:** exactly one typed Owner Registry row per Protection Request (1:1), not one registry row per WorkPlan. A WorkPlan protecting several Resources gets one Owner Registry row / Request per Resource. The Request has a non-null same-Tenant composite FK to the Owner Registry and `UNIQUE (tenant_id, protection_owner_id)`; deferred constraint triggers on both tables reject either half of an orphan pair. A CHECK couples non-null `owner_kind` to exactly one populated typed FK (WorkPlan, Maintenance identity anchor, or manual source), with composite same-Tenant FKs and ON DELETE RESTRICT. A single manual source may group multiple Requests, but still has one registry row per Request. Never use free `owner_type + owner_id`. Additional owner kinds require a Core migration.

### 7.2 Effective Protection

Effective Protection is a Resource-level projection over all currently active, effective, non-expired Requests. A Request is effective only when its start time has arrived and its expiry has not passed, using PostgreSQL time.

**Implemented aggregation rule:** evaluate each action independently. Any active request that denies an action makes the aggregate deny it; otherwise any warning makes it warn; only when no request restricts the action is it allowed. A less restrictive request cannot weaken another owner's restriction.

Do not persist a materialized Effective Protection row in the first release. Read current Requests in the authoritative transaction. Any later cache is advisory for display only; Apply always checks current Requests under the Resource lock.

Release is owner-scoped. WorkPlan completion releases only its WorkPlan-owned Requests; Maintenance completion releases only its Maintenance-owned Requests; the legacy manual API operates only on independently owned manual requests. Expired Requests stop affecting decisions based on database time even if a sweeper has not recorded the expiry event.

### 7.3 Initial action policy recommendation

The detailed specification records the full action matrix. Key compatibility recommendations are:

- Continue authorized Discovery, Observation, Snapshot, Monitoring, Health Check, and Drift detection.
- Desired State update may warn because it changes declared intent without directly applying it.
- Preserve current denial for Operation Plan creation and Preview while a Resource is protected.
- Approval may be recorded, but Apply always rechecks and denies while protected.
- Preserve current denial for Apply, Verify, and Rollback until separately tested action-specific exceptions are accepted.
- Auto-repair and mutation-capable Job execution are denied while protected. Read-only Jobs follow their own authorization and target policy.

The `None / Soft / Strict / Custom` vocabulary is not Accepted. Policy snapshots and exact Custom policy semantics remain Proposed.

### 7.4 Concurrency and Operations safety

Use one PostgreSQL Resource row lock as the serialization gate for Protection create / activate / release, Maintenance start / end, WorkPlan close-out, Job execution, and Operations. Lock multi-Resource sets in ascending UUID order. The cross-domain lock order is WorkPlan -> Maintenance -> Task / dependency -> Operations Plan -> Job / Attempt lease -> Resource -> Protection Owner Registry -> Protection Request -> Resource Execution Ownership -> Operation Run. Use READ COMMITTED, read Effective Protection in a fresh statement after the Resource lock, and use PostgreSQL `clock_timestamp()` for expiry. Phase 3.2-D.2-B implements the shared Resource Execution Ownership boundary on the Draft PR #12 branch; Job and direct Operations state machines remain separate.

Operations Plan creation locks its targets before checking Protection; Preview locks Plan then Resources; Apply / Verify / Rollback lock Plan then Resources and use the same authoritative Effective Protection evaluator before acquiring Operation Run / Resource Execution Ownership records. The Registry is keyed by `(tenant_id, resource_id)` and enforces one owner across Job and Operation execution. A Resource generation counter survives owner release, and expired / Indeterminate owners cannot be replaced by a new acquisition. If Protection wins the Resource lock, Apply waits and then denies; if Apply wins, it commits the Registry owner and subsequent Protection creation conflicts. No Adapter / external API runs inside the transaction. Retry deadlock / serialization failures at most three times with the same idempotency key, only before any external start.

Job Lease and Operations Run lease are separate: Job Lease fences Worker ownership; the Resource Execution Ownership row serializes infrastructure activity. A mutating Job must check the exact Attempt lease, Resource set, Effective Protection, current owner, and external-start marker in one transaction. D.2-B routes existing Job owner acquisition / renewal / recovery through the Registry. A Job-to-Operation Run owner transfer, return between phases, and joint Job / Run resolution remain D.2-C work.

## 8. WorkPlan conflict detection

Conflicts remain warnings rather than safety locks. Detect shared targets, overlapping Maintenance windows, assignee schedule overlap, impacted/dependency relationships, overdue confirmation, existing Protection, and any Resource Execution Ownership, including expired and Indeterminate owners. The `resource_execution_owner` conflict includes Job / Attempt, Operation Plan / Run, WorkPlan / Task, generation, lease expiry, and owner state. Policy, Effective Protection, and the Registry uniqueness boundary remain independent safety gates.

**Proposed:** severity levels `info`, `warning`, and `critical_warning`; recalculate when targets, assignees, schedule, dependencies, or relevant execution/protection state changes, and again before WorkPlan/Maintenance start. Store a stable fingerprint, detection time, rule, affected objects, and acknowledgement actor/time. Acknowledgement is informational and never required to start. Operations safety checks remain independent.

## 9. Events, Policy, Audit, and external integrations

Keep three concepts separate:
- WorkPlan domain history is the durable business timeline.
- Existing append-only Audit Events record actor and security-sensitive action.
- Transactional Outbox events deliver committed changes to consumers.

**Proposed:** append the WorkPlan state change, associated Maintenance/Protection changes, Audit records, domain event, and Outbox envelope in the same PostgreSQL transaction. External Chat/Calendar delivery occurs after commit; delivery failure never rolls back WorkPlan state. Consumers must be idempotent. Use the merged PR #6 consumer receipts when WorkPlan-specific Outbox consumers are added.

Reuse existing default-deny Policy and Resource-scoped actions. Creator, assignee, responsible person, and approver are business attributes, not fixed global roles; assignment does not grant permission. Inbound Plugin / Chat / Calendar actions become authenticated Marron commands and pass the same Tenant and Policy checks. Plugins receive no direct Core database access.

## 10. Migration and compatibility

Phase 3.2-B implements migration `0019` and the compatibility boundary. Before enabling Request authority in a deployment:

1. Add new records and typed ownership structures additively.
2. Backfill every legacy Protection row, preserving UUID, creator, reason, timestamps, expiry, release history, and release kind.
3. Introduce compatibility-aware Operations reads and an explicit rollout barrier so no old Core can Apply using only the legacy table.
4. Switch one authoritative Protection read/write path at a time; avoid ongoing dual authoritative writes.
5. Keep existing `GET/POST/DELETE /api/v1/operations/protections` compatibility for manual independent Requests. Generic DELETE must reject WorkPlan- or Maintenance-owned Requests.
6. Keep the legacy table as read-only history until its removal has been separately reviewed.

Down migration must refuse to proceed if requests are not representable in the old schema, multiple effective Requests exist for a Resource, or an owner/policy/history would be lost. Never merge owners or silently release Protection to make rollback pass.

## 11. Proposed implementation slices

| Slice | Scope | Dependency |
|---|---|---|
| 3.2-A | WorkPlan core, Resource targets, assignments, Task DAG, lifecycle, progress, history, Policy/Audit, basic API. Automated Tasks remain non-executable. | Implemented on `main` by merged PR #8 (`0168f30`). |
| 3.2-B | Protection owner/request schema, legacy backfill and compatibility barrier, Effective Protection service, Operations guard integration, concurrency tests. | Included in the merged Phase 3.2-C baseline (PR #11). |
| 3.2-C | Maintenance lifecycle, confirmation, emergency start, schedule history, conflict warnings, Protection integration. | Merged in PR #11. |
| 3.2-D | Job-backed Automated Tasks, Task-to-Job relation, Outbox projection, Indeterminate handling, atomic Job/Protection start boundary. | Implemented on `codex/phase3-2-d-workplan-job`; included in Draft PR #12. |
| 3.2-D.1 | First production read-only `resource.state.collect` Handler, Adapter Bridge integration, typed validation, and production Registry registration. | Implemented on `codex/phase3-2-d-workplan-job`; targeted handler and PostgreSQL integration checks pass. |
| 3.2-E | Chat/Calendar, Plugin connectors, non-Resource target relations, richer evidence. | Relevant Plugin and target contracts. |

## 12. Open questions

Unresolved items are classified by when they must be decided. Proposals in this document are not silently promoted to Accepted.

### A. Settled before Phase 3.2-A implementation

The Phase 3.2-A technical contract is described in Sections 4–5 and the detailed specification. It includes Resource-only typed targets, same-Tenant composite FKs, WorkPlan / Task lifecycle and version rules, serialized DAG edits, append-only Attempts / Evidence / skip decisions / Completion Exceptions / progress / Domain History, separate Task and Manual progress, default-deny Policy, transactional Audit, and no Job or Outbox dependency in this slice. These remain Proposed design details and do not change the Accepted policy table.

### B. Implementation follow-up and remaining work

- Phase 3.2-B implementation is merged into `main` after PR #11: reciprocal deferred Owner Registry / Request FKs and parity triggers, typed owner checks, manual source grouping, immutable action snapshots, Effective Protection aggregation, owner-scoped release, legacy backfill, compatibility barrier, and non-lossy Down refusal.
- Phase 3.2-C is implemented and merged in PR #11: Maintenance lifecycle, explicit start confirmation, emergency start, schedule and handover history, new-assignee acceptance, conflict warnings, and Policy action mapping.
- Phase 3.2-D is implemented on `codex/phase3-2-d-workplan-job`: Task-to-Job history, Task Job API, Resource-scoped Job leases, Outbox projection, explicit retry / cancellation / Indeterminate resolution, and Protection / Operations / Maintenance lock interlocks. Phase 3.2-D.1 adds `resource.state.collect` as the first production read-only Handler and registers it in Core's shared Job registry. Other unregistered kinds remain fail-closed. Job lifecycle event history and reconciliation Evidence are available through Task Job read routes. The existing Job model has no dedicated streaming log store; Attempt results / errors and retained lifecycle events are exposed without introducing a second log subsystem. Draft PR #12 contains both D and D.1.

### C. May be decided during implementation or deferred to a future extension

- Exact OpenAPI schemas and unresolved-Protection search presentation. Phase 3.2-A pagination is implemented with `limit` (default 100, maximum 500) and `offset` (default 0) for WorkPlan, Task, Attempt, and Evidence lists; WorkPlan detail returns paginated embedded Tasks with `task_page` metadata.
- UI labels / grouping / filters and conflict-warning display.
- Outbox envelope and notification provider details, warning retention, and acknowledgement expiry.
- Timeline storage choice between dedicated WorkPlan events and an Audit-backed projection, provided immutable business history is preserved.
- Evidence attachment storage / retention details within the security boundary.
- Late-confirmation stale-window warning and bounded Task type validation helper.

Future extensions include:

- Additional Incident / Automation / Plugin Protection owner types.
- Non-Resource target kinds and any decision to introduce a shared Managed Object Identity.
- Chat / Calendar integrations, Plugin workflow actions, and Plugin Runtime.
- Core HA, multi-region coordination, Jam P2P, and external fencing.
- Read-only Verify exception, emergency Rollback override, or separate WorkPlan approval workflow.

The first release continues to omit a combined Hybrid progress number and automatic Maintenance stale timeout.

## 13. Related documents and code

- [Phase 3.2 detailed specification](phase3-workplan-maintenance.md)
- [Architecture decisions](../../ARCHITECTURE.md)
- [Phase 2 integration status](../phase2/integration-status.md)
- [Phase 2 Operations / map contract](../phase2/operations-map-contract.md)
- [Phase 2 Network Model contract](../phase2/network-model-contract.md)
- [IPAM Provider design](ipam-provider.md)
- [Plugin System design](../plugin-system.md)
- [Core HA and Jam P2P design](core-ha-and-jam-p2p.md)
- [Operations implementation](../../src/operations/mod.rs)
- [Operations migration](../../migrations/0010_operations.sql)
- [Phase 3.1 PR #6](https://github.com/Marusoftware/Marron/pull/6) — merged Job / Worker / Outbox foundation.

---

**Implementation status:** Phase 3.2-A and Phase 3.2-C are merged into `main` by PRs #8 and #11. Phase 3.2-B Protection Request ownership / aggregation is included in the merged baseline. Phase 3.2-D and D.1 are implemented on `codex/phase3-2-d-workplan-job`; the API, Job linkage, Worker / Outbox projection, retry / cancellation / reconciliation, Resource safety gates, and first `resource.state.collect` production Handler are included in Draft PR #12. Only that Task kind is registered; other unregistered kinds remain fail-closed. Targeted Handler tests, five PostgreSQL integration tests, test-target compilation, and Clippy pass locally.
