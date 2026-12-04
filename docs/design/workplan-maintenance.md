# WorkPlan and Maintenance Design

**Document status:** Accepted domain direction; Phase 3.2 implementation specification is Proposed. Remaining decisions are listed as Draft / Open.
**Last reviewed:** 2026-12-04
**Implementation baseline:** `main` at `a1a62e4976e43a61443d49176ae58d8253744c45` (Phase 2 integration, 2026-12-03).
**Phase 3.1 dependency:** PR [#6](https://github.com/Marusoftware/Marron/pull/6) is Open / Draft and has not been merged into `main`.
**Scope:** Internal engineering design. WorkPlan, Maintenance, and multi-owner Protection are not implemented by this baseline.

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

The Phase 2 implementation on `main` contains Operations Plan, Preview, digest-bound Approval, Apply, Verify, Rollback, operation Runs, per-Resource execution locks, Adapter integration, and Resource Protection.

Migration `0010_operations.sql` creates `resource_protections`. Each record has a Tenant and Resource, a `human_work` or `maintenance` kind, reason/details, creator and start time, optional expiry, and release attribution. The partial unique index `resource_protections_one_active_per_resource_idx` allows at most one active record per Resource.

The Operations implementation checks Protection during Plan creation and Preview and checks it again while acquiring the run and Resource locks for Apply, Verify, and Rollback. Protection creation locks the Resource and refuses to start while an unexpired Operation run lock exists. Protection creation/release write append-only Audit Events.

This schema cannot represent independent simultaneous requests from two WorkPlans. It must be evolved before overlapping WorkPlans can independently protect the same Resource. Removing the unique index by itself would be unsafe: Operations needs a well-defined aggregate and transaction boundary.

### 3.2 Other existing domain models

Phase 2 provides tenant-scoped Resource, Interface, Port, Cable, Connection, VLAN, L2Domain, VRF, IPAM Prefix / Address / Assignment, Discovery authorization, Observation / Snapshot, Desired State, and Drift data. These models use explicit same-Tenant foreign keys. They do not share one universal Managed Object identity.

The Policy engine is default-deny; explicit deny takes precedence. Policy actions may be scoped to a Resource. Audit Events are append-only. New domain records must use the authenticated Tenant and same-Tenant foreign keys and reuse the existing Policy and Audit mechanisms.

### 3.3 Phase 3.1 Job dependency

PR #6 contains a proposed-to-main but unmerged durable Job / Worker / Outbox foundation. Its reviewed design includes PostgreSQL lease fencing, per-kind retry safety (`idempotent`, `reconcilable`, `non_replayable`), a durable external-effect marker, Indeterminate outcomes/resolution, and transactional event delivery / consumer receipts.

The main branch does not contain this Job foundation yet. Phase 3.2 WorkPlan records, Manual Tasks, Maintenance, progress, conflict warnings, and Protection ownership can be designed independently. Automated Task execution must wait for PR #6 to merge and for a safe Job-to-Protection transaction boundary to be implemented. No fallback queue with weaker replay guarantees is acceptable.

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

Task dependencies belong to one WorkPlan. Reject self-edges and any edge that creates a cycle; serialize graph edits by locking the WorkPlan and verify acyclicity transactionally.

### 4.4 Progress

Keep Task-derived progress and manual progress as separate values. Manual changes record actor, timestamp, old/new value, and reason. In Hybrid mode show both.

**Proposed:** do not persist or display a single combined Hybrid number in the first release. A 50/50 mean, weighted mean, and maximum were compared in the detailed specification; each implies a policy about evidence quality. If a summary is later required, a 50/50 mean may be considered as display-only and must never drive lifecycle transitions.

## 5. Proposed WorkPlan lifecycle

Proposed states: `draft`, `planned`, `in_progress`, `verification`, `completed`, `failed`, `suspended`, and `cancelled`.

- Draft becomes Planned after validating required metadata, at least one Resource target, a responsible assignee, Task references, and an acyclic dependency graph.
- Planned becomes In Progress only through an explicit authorized start command. Record actual start once and show current conflict warnings.
- Verification is used only when required Verification Tasks exist.
- Completion requires required Tasks and verification to finish, Maintenance to be ended/cancelled, no linked Job to remain running/retry-waiting/indeterminate, and a result to be recorded.
- Exceptions for incomplete required Tasks need an explicit reason, Audit record, and the appropriate existing Policy authorization.
- Suspended and Failed retain Protection until an explicit resume or close-out action. Failed may be explicitly re-planned. Cancelled and Completed are terminal; create a new WorkPlan for renewed work.

WorkPlan status never implies Maintenance status or Effective Protection.

## 6. Proposed Maintenance lifecycle

Maintenance is a separate Resource-scoped record associated with a WorkPlan. It stores planned and actual times, responsible person/participants, confirmation actor/time, schedule history, status, result, and its own Protection Request association.

Proposed states include `scheduled`, `confirmation_pending`, `active`, `interrupted`, `completed`, `cancelled`, and `missed`.

At the planned time, a due transition moves the record to confirmation-pending and creates a notification event. It does not start Maintenance or activate its Protection. The notification being delivered/read is not confirmation.

**Proposed:** one designated responsible assignee confirms. If that person changes before activation, invalidate the pending confirmation and require the newly responsible assignee to confirm. An overdue reservation remains pending until explicitly confirmed, rescheduled, or closed; no automatic expiry window is selected initially. An authorized emergency immediate-start path records a reason and actor and still checks Operation locks. Maintenance may end before its parent WorkPlan completes.

## 7. Proposed Protection Request and Effective Protection

### 7.1 Request ownership and identity

A Protection Request is an independently owned request for one Resource, with Tenant, Resource, owner, kind/policy snapshot, reason/details, creator, effective/expiry times, release attribution, state, and timestamps.

**Recommended owner design:** a typed owner registry with explicit nullable FK columns for WorkPlan, Maintenance, and an independent manual-protection source, plus an XOR CHECK that requires exactly one owner and matches the owner kind. Every FK is composite and same-Tenant. Adding Incident / Automation / Plugin owners later requires an explicit migration. This is preferred over repeated owner-specific request tables because it retains one Request model; it is safer than an unconstrained polymorphic FK because PostgreSQL can enforce ownership.

### 7.2 Effective Protection

Effective Protection is a Resource-level projection over all currently active, effective, non-expired Requests. A Request is effective only when its start time has arrived and its expiry has not passed, using PostgreSQL time.

**Proposed aggregation rule:** evaluate each action independently. Any active request that denies an action makes the aggregate deny it; otherwise any warning makes it warn; only when no request restricts the action is it allowed. A less restrictive request cannot weaken another owner's restriction.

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

All Protection mutations and Operation Apply acquisition must serialize through the same Resource row lock. Lock multiple Resource rows in stable UUID order. While holding the Resource locks, the transaction validates Tenant scope, checks current Operation locks, evaluates the latest active Requests, and then performs the corresponding request or Operation Run/lease mutation.

This preserves the current race protection: Protection creation fails while an Operation Run holds an unexpired Resource lock; Apply fails when Protection exists. A separate preflight read is not an authorization decision. Effective Protection must be checked in the same transaction as acquiring the Operation Run lock.

## 8. WorkPlan conflict detection

Conflicts remain warnings rather than safety locks. Detect shared targets, overlapping Maintenance windows, assignee schedule overlap, impacted/dependency relationships, overdue confirmation, existing Protection, and active Operation Run locks.

**Proposed:** severity levels `info`, `warning`, and `critical_warning`; recalculate when targets, assignees, schedule, dependencies, or relevant execution/protection state changes, and again before WorkPlan/Maintenance start. Store a stable fingerprint, detection time, rule, affected objects, and acknowledgement actor/time. Acknowledgement is informational and never required to start. Operations safety checks remain independent.

## 9. Events, Policy, Audit, and external integrations

Keep three concepts separate:
- WorkPlan domain history is the durable business timeline.
- Existing append-only Audit Events record actor and security-sensitive action.
- Transactional Outbox events deliver committed changes to consumers.

**Proposed:** append the WorkPlan state change, associated Maintenance/Protection changes, Audit records, domain event, and Outbox envelope in the same PostgreSQL transaction. External Chat/Calendar delivery occurs after commit; delivery failure never rolls back WorkPlan state. Consumers must be idempotent. Use PR #6's consumer receipts once its contract is merged.

Reuse existing default-deny Policy and Resource-scoped actions. Creator, assignee, responsible person, and approver are business attributes, not fixed global roles; assignment does not grant permission. Inbound Plugin / Chat / Calendar actions become authenticated Marron commands and pass the same Tenant and Policy checks. Plugins receive no direct Core database access.

## 10. Migration and compatibility direction

No migration is approved by this document. Before enabling new WorkPlan protection:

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
| 3.2-A | WorkPlan core, Resource targets, assignments, Task DAG, lifecycle, progress, history, Policy/Audit, basic API. Automated Tasks remain non-executable. | Current main / Phase 2. |
| 3.2-B | Protection owner/request schema, legacy backfill and compatibility barrier, Effective Protection service, Operations guard integration, concurrency tests. | 3.2-A; preserve Operations safeguards. |
| 3.2-C | Maintenance lifecycle, confirmation, emergency start, schedule history, conflict warnings, Protection integration. | 3.2-B. |
| 3.2-D | Job-backed Automated Tasks, Task-to-Job relation, Outbox projection, Indeterminate handling, atomic Job/Protection start boundary. | PR #6 merged and 3.2-A/B available. |
| 3.2-E | Chat/Calendar, Plugin connectors, non-Resource target relations, richer evidence. | Relevant Plugin and target contracts. |

## 12. Open questions

These remain Proposed or Draft and are not Accepted:

1. Does a later release need a shared Managed Object Identity after multiple non-Resource target kinds exist?
2. Which additional owner types (Incident / Automation / Plugin) should be supported in the initial Protection owner registry?
3. What is the final Protection action vocabulary and who may author custom policy snapshots?
4. Should a proven read-only Operations Verify path be allowed during Protection? Current behavior denies it.
5. Should Rollback ever have an emergency override, and what approval/evidence is required?
6. Does every completion exception require a second approver, or should existing Resource Policy decide?
7. Should the durable WorkPlan timeline be a dedicated event table or a projection over domain events and Audit?
8. What warning retention/acknowledgement lifetime is required?
9. What is the exact Outbox event envelope, retention, ordering, and external provider credential model?
10. What evidence attachment storage and retention/privacy policy is required?
11. What scheduler ownership/HA model is needed beyond idempotent PostgreSQL transitions?
12. Does a future WorkPlan approval add value beyond the existing Operation Plan approval?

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
- [Phase 3.1 PR #6](https://github.com/Marusoftware/Marron/pull/6) — Job / Worker / Outbox implementation and its detailed design are on the unmerged PR branch.

---

**Implementation warning:** The accepted policies and proposed design do not mean the feature exists. WorkPlan, Task, Maintenance, Protection Request ownership/aggregation, conflict detection, Job handlers, and their APIs remain unimplemented on `main`.
