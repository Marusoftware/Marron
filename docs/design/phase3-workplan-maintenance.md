# Phase 3.2 — WorkPlan, Maintenance, and Protection Design

**Document status:** Proposed implementation specification built on Accepted product policies. No Phase 3.2 code or migration is included in this design PR.
**Reviewed:** 2026-12-04
**Main baseline:** `a1a62e4976e43a61443d49176ae58d8253744c45` (2026-12-03 Phase 2 integration).
**Phase 3.1 dependency:** PR [#6](https://github.com/Marusoftware/Marron/pull/6), head `78a70181ca58959042147b474fb3f8ffe70e333e`, is Open / Draft and not merged.
**Scope:** Internal Core design specification. This document is not a user guide and does not claim that WorkPlan, Maintenance, or multi-owner Protection exists in the implementation.

## 1. Status vocabulary and decision summary

- **Accepted** — a user-selected domain policy. It is not a claim of implementation.
- **Proposed** — the concrete recommendation in this specification. It needs review before implementation.
- **Draft** — unresolved alternatives or details.
- **Implemented** — verified in the explicitly named repository snapshot.
- **Not implemented** — absent from the named implementation baseline.

### 1.1 Accepted policies

The following are carried forward without changing their meaning:

| Area | Accepted policy |
|---|---|
| WorkPlan scope | WorkPlan covers manual and automated work, not only maintenance tickets. |
| Targets | One WorkPlan can cover multiple targets. Non-Resource target kinds must be possible later. |
| Work ownership | WorkPlan records assignees, responsible person, schedule, Tasks, progress, outcome, and completion history. |
| Operations boundary | WorkPlan is the parent work record. Infrastructure changes use the existing Operations Plan / Preview / Approval / Apply / Verify / Rollback path. |
| Maintenance | Maintenance is a separate entity and lifecycle. A WorkPlan does not imply that Maintenance has started. |
| Start confirmation | Reaching the planned start time never activates Maintenance. An authorized person must explicitly confirm. |
| Initial Maintenance scope | Resource-level Maintenance is the first implementation. Recurring generation is excluded. |
| Protection ownership | A WorkPlan owns only the Protection Requests it creates. Other WorkPlans and independent owners may protect the same Resource simultaneously. |
| Protection release | Completing a WorkPlan releases only its own requests. Other active requests keep Effective Protection active. |
| Conflict policy | WorkPlan conflicts produce warnings. They do not block WorkPlan creation, editing, or start by themselves. |
| Observation | Discovery, Observed State, and monitoring continue during Protection where operationally safe. |
| Change control | Mutating automation and Apply must check Effective Protection. |
| Progress | Task-derived and manually adjusted progress are both supported. Their values remain separately observable in Hybrid mode. |
| External systems | Chat and Calendar are future integrations. Marron Core remains the authoritative WorkPlan store and authorization boundary. |

### 1.2 Proposed design choices

| Decision | Recommendation | Reason |
|---|---|---|
| Initial Work Target persistence | Resource-only typed target relation; add other typed target relations when a real target kind is implemented. | Preserves tenant FK integrity without migrating every current entity into a universal registry. |
| Future Work Target expansion | Explicit per-kind association tables and a discriminated API union. | Strong FKs and clear tenant boundaries; avoids arbitrary type/UUID references. |
| Protection ownership | A typed Protection Owner Registry with explicit nullable FK columns and an XOR CHECK. | Supports multiple owners and database-enforced references without a free polymorphic FK. |
| Effective Protection | Aggregate active Requests at read time; no materialized cache in the first release. | Apply must consult current requests transactionally. |
| Policy aggregation | Deny is monotonic: any active Request that denies an action makes the aggregate deny that action. | A less restrictive Request cannot weaken another owner's restriction. |
| Hybrid progress | Display Task progress and Manual progress side by side. Do not persist a combined value initially. | Avoids an arbitrary formula becoming an apparent source of truth. |
| Maintenance confirmation | One designated responsible assignee confirms; the actor and time are immutable history. | Makes accountability clear without adding a fixed authorization role. |
| Late confirmation | Keep an overdue reservation in confirmation-pending until explicitly rescheduled, cancelled, or started with authorization. | A timer must never silently activate or discard a maintenance window. |
| Automated Task execution | Add a narrow WorkPlan-to-Job adapter after PR #6 merges. | Job retry and external-effect safety must remain owned by the Job foundation. |

## 2. Existing implementation baseline

### 2.1 Phase 2 state on main

The latest main contains the Phase 2 integrated implementation and the following relevant structures:

- Operations: Plan, Preview, digest-bound Approval, Apply, Verify, Rollback, operation Runs, per-Resource execution locks, Adapter bridge, and Resource Protection.
- Network inventory: Resource, Interface, Port, VLAN, L2Domain, VRF, Cable, Connection, and typed network relations.
- IPAM: Prefix, Address, Assignment, and scoped network references.
- Discovery: authorization, observations, snapshots, Desired State, Drift, and fenced scheduler writes.
- Security: Tenant-scoped Principals and Policies, default-deny evaluation, and append-only Audit Events.

The repository main migration sequence ends at the Phase 2 migrations. WorkPlan and Maintenance records, Task workflows, Protection Request ownership, Effective Protection aggregation, and WorkPlan APIs are absent.

### 2.2 Current Protection schema and behavior

Migration 0010 creates resource_protections with Tenant and Resource identity, kind (human_work or maintenance), reason/details, creator, start and optional expiry timestamps, and release actor/time/kind.

The partial unique index resource_protections_one_active_per_resource_idx permits at most one active Protection row for a Resource. Consequently, two WorkPlans cannot independently protect the same Resource under the current schema.

The current Operations code has several relevant safety checks:

- Protection creation locks the Resource row and refuses to start while an unexpired operation_resource_locks entry exists.
- Plan creation checks that all target Resources are unprotected.
- Preview locks target Resources and checks Protection again.
- Apply, Verify, and Rollback acquire the Operation Plan row, lock target Resources, and check Protection before the run is recorded.
- Resource locks are held by a lease while the Adapter phase runs.
- Protection creation and release append operations.resource_protected and operations.resource_protection_released Audit Events.

This design must preserve the Resource-level serialization and the Apply-time check. The current behavior also blocks Verify and Rollback when protected; any future exception for read-only verification or emergency rollback needs a separately reviewed action policy and tests.

### 2.3 Tenant, Policy, and Audit constraints

The existing schema consistently uses composite Tenant foreign keys such as (tenant_id, resource_id) and (tenant_id, principal_id). New WorkPlan, Task, Maintenance, target, assignment, and Protection records must follow the same pattern. Queries and API handlers must always scope by the authenticated Tenant.

Policy evaluation is default-deny. An explicit deny takes precedence over allow. The existing policy engine supports action and optional Resource scope, and current API handlers call require_action or require_resource_actions. WorkPlan-specific responsibilities such as creator, assignee, lead, and approver are business data; they must not become a new global role hierarchy.

Audit Events are append-only. Use auth::append_audit within the same transaction as the state change being audited. Do not create a second security audit system.

### 2.4 Phase 3.1 Job / Worker dependency

PR #6 is Open / Draft and has not been merged into main. Its head includes:

- Migrations 0016 and 0017 for Jobs, Attempts, Outbox, retry safety, external-start markers, Indeterminate state, resolution history, and consumer receipts.
- src/jobs.rs with enqueue, Worker claim/lease, retry policy, begin_external_operation, Indeterminate resolution, and transactional Outbox primitives.
- Job and Outbox entity definitions and the Phase 3.1 execution design record.

The PR #6 contract includes PostgreSQL-authoritative time, owner UUID and generation fencing, explicit per-kind retry safety (idempotent, reconcilable, non_replayable), a durable external-effect marker before a side effect, and audited resolution of uncertain outcomes. It explicitly does not implement WorkPlan handlers, a Reconciliation Engine, a public Job API, a Plugin Runtime, Core HA, or Jam P2P.

Phase 3.2 domain tables and manual WorkPlan flows must be designable and implementable independently of PR #6. Any Job foreign key or Job-backed Task execution migration is a later migration that depends on PR #6 being merged. Until then, automated Tasks remain unavailable or visibly waiting for an executor; there must be no fallback queue that has weaker retry guarantees.

## 3. Domain boundaries and proposed relational model

### 3.1 WorkPlan

WorkPlan is the durable parent record for one unit of work. It may represent maintenance, configuration, incident response, physical work, or a future extension-defined work type.

Proposed work_plans fields:

| Field | Purpose |
|---|---|
| id, tenant_id | Stable identity and Tenant scope. |
| title, description | Human-readable purpose and context. |
| work_type | Extensible namespaced string, not a closed SQL enum. Initial values may include maintenance, configuration, incident_response, and physical_work. |
| status | WorkPlan lifecycle state. |
| priority | Small ordered priority such as low, normal, high, urgent. |
| created_by_principal_id | Creator, retained as historical attribution. |
| responsible_principal_id | Current accountable person; must be a same-Tenant Principal and an assignment. |
| planned_start_at, planned_end_at | Planned work window. |
| actual_started_at, actual_completed_at | Actual lifecycle timestamps. |
| progress_mode | tasks, manual, or hybrid. |
| manual_progress | Nullable 0–100 value, independent from Task-derived progress. |
| result_summary, completion_notes | Outcome and close-out record. |
| version | Monotonic optimistic-concurrency version. |
| created_at, updated_at | UTC timestamps. |

The schema should use a CHECK for valid lifecycle and priority values, a length check for title/description, and a positive version. Work type remains extensible but must be a validated namespaced identifier with bounded length. A Tenant-scoped FK is required for every Principal reference.

### 3.2 WorkPlan assignments

Use work_plan_assignments rather than fixed creator/assignee/approver roles:

- id, tenant_id, work_plan_id, principal_id;
- assignment_kind such as assignee, responsible, or watcher;
- assigned_by_principal_id, assigned_at, optional ended_at;
- unique active assignment for the same WorkPlan / Principal / assignment kind.

Only the WorkPlan's current assignment records determine who may confirm or perform assigned Task actions. Historical assignment rows remain queryable after reassignment. Every Principal FK is composite with tenant_id.

Assignment kind is business data. It does not grant Policy permission. A user still needs the relevant action grant.

### 3.3 Work Targets

A Work Target records what a WorkPlan affects or depends on. Target role is independent of Protection: a dependency or impacted Resource is not automatically protected.

For the first implementation, use work_plan_resource_targets with:

- tenant_id, work_plan_id, resource_id;
- target_role such as target, impacted, dependency, or observer;
- created_by_principal_id, created_at;
- unique (tenant_id, work_plan_id, resource_id).

Both WorkPlan and Resource references use same-Tenant composite FKs. A WorkPlan must have at least one Resource target before it can become Planned. Initial API responses expose a stable target object with kind=resource and the Resource UUID.

Do not add target_type + target_id columns without a real FK. The target list may use a tagged API union, but each accepted kind must resolve through a type-specific relation with a database-enforced FK.

### 3.3.1 Managed Object Identity alternatives

The following options were compared against the current schema. No general Managed Object identity exists on `main`; Resources, network inventory records, and IPAM records currently retain typed identities and Tenant-scoped foreign keys.

| Dimension | 1. Shared Managed Object Identity | 2. Explicit per-kind target relations | 3. Resource first, extend later |
|---|---|---|---|
| PostgreSQL referential integrity | Strong only when the registry row is paired with a typed subtype FK or enforceable registry membership. A bare registry ID does not prove that the matching domain row exists. | Strong: each target relation has a concrete FK to its domain table. | Strong for the first slice: direct composite FK to `resources(tenant_id,id)`. |
| Tenant isolation | Can be strong with composite Tenant keys, but every entity-to-registry binding must enforce the same Tenant. | Strong and explicit in every target relation. | Strong and simple for initial Resource targets. |
| Existing Entity relationship | Requires an additive identity row and binding for each adopted Resource, Interface, Port, Cable, VLAN, IPAM, and future object family. It must not replace typed domain tables. | Keeps existing UUIDs and typed tables authoritative; each target kind gets one WorkPlan association table. | Uses the already central Resource registry. Other entity families are introduced only when a real WorkPlan use case needs them. |
| Search / list performance | Uniform target search is convenient, with joins to typed details and careful Tenant indexes. | A cross-kind view needs UNIONs or multiple queries; kind-specific lookups and indexes stay efficient. | Simplest and fastest initially; later multi-kind search cost grows with the number of explicit target relations. |
| Map integration | Could offer a common key, but existing Map and Relation contracts still need adapters from the registry to topology and layout records. | Uses native IDs and joins to existing Resource / Interface / Port / Cable map contracts. | Resource targets integrate directly with current Map identity; new kinds add explicit map-aware relations later. |
| Plugin / Resource Type Extension | Attractive as a common extension identity, but plugin-defined subtype existence and FK enforcement need a governed Core registry contract. | A new target kind requires a Core migration / relation and API union update; plugin data cannot introduce an unchecked FK at runtime. | Keeps the initial Core small. Future Plugin target kinds must use an approved typed Core extension point and integrity-preserving relation. |
| Migration complexity | Highest: registry creation, entity bindings, backfill, uniqueness, and staged cutover across several existing models. | Moderate per target kind; no global conversion, but each feature adds a relation and query path. | Lowest for Phase 3.2. Future migrations are incremental and limited to the new target kind. |
| API consistency | One uniform identity is appealing, but responses still need typed detail payloads and validation. | A discriminated union such as `{kind, id, role}` maps naturally to typed relations. | Begin with the Resource member of that union; add further members only with their matching FK-backed relation. |

**Recommendation: option 3 for Phase 3.2, with option 2 as the extension mechanism.** This satisfies the immediate Resource Maintenance / Protection model and keeps strong database guarantees. It also avoids a high-risk conversion of existing Network and IPAM entities before there is a demonstrated need for a shared identity. When a second or third non-Resource target is implemented, add its typed relation and API union member in the same feature. Revisit option 1 only if cross-domain identity operations, queries, or Plugin contracts show repeated value that outweighs the registry and migration cost. Do not use an unconstrained `target_type + target_id` pair in any option.

### 3.4 Task model

Use work_plan_tasks as the business checklist and execution coordination record. Proposed fields:

- id, tenant_id, work_plan_id;
- task_type (manual, automated, verification);
- title, description, ordinal, priority, required flag, progress_weight;
- status and optional blocked_reason;
- assignee_principal_id, due_at;
- result_summary and bounded result JSON;
- completion actor/time and verification actor/time;
- optional operation_plan_id;
- created_at, updated_at, version.

Manual Task evidence should reference bounded, authenticated Marron attachments or explicit external evidence references in a future extension. Do not accept arbitrary local paths or untrusted secret-bearing payloads. Notes and result payloads need size limits and must reject secret-like keys consistently with the Job payload contract.

Manual, Automated, and Verification are Task categories, not different authorization systems. A Verification Task may be manual or may be performed by a separately registered, read-only Job handler.

### 3.5 Operations Plan association

A Task may reference an existing Operation Plan. If one logical Task needs more than one Operation Plan, use a typed junction table rather than duplicating execution state in Task.

Operations remains authoritative for:

- Resource target binding and target pinning;
- Adapter capability and precondition checks;
- canonical Plan digest and preview expiry;
- independent approval records and approval rules;
- operation Run / Run Step status and result;
- execution Resource locks;
- Apply, Verify, and Rollback behavior.

Task records the work-level purpose, who owns the step, its dependency order, and the resulting business outcome. It must never copy Adapter commands, step execution engines, approvals, or rollback state into the Task model.

### 3.6 Task dependency graph

Use work_plan_task_dependencies with tenant_id, work_plan_id, predecessor_task_id, successor_task_id, and created_at.

Both Task foreign keys must include tenant_id and work_plan_id so a dependency cannot cross Tenant or WorkPlan boundaries. Add CHECK predecessor != successor and UNIQUE over the directed edge.

Before inserting or changing an edge, lock the parent WorkPlan row and run a recursive reachability query. Reject the edge if the successor can already reach the predecessor. The transaction must serialize graph edits for one WorkPlan. A deferred constraint trigger may repeat the acyclicity check at commit if writes can bypass the domain service. Database tests must prove concurrent edge insertion cannot create a cycle.

A Task whose predecessor is incomplete is shown as Blocked; this may be derived from dependencies rather than stored as a mutable status. A failed or Indeterminate predecessor blocks dependent Tasks until an authorized resolution is recorded.

### 3.7 Progress model

Keep these concepts separate:

- **Task-derived:** calculated from required Tasks and their configured progress weights.
- **Manual:** the explicit WorkPlan manual_progress value.
- **Hybrid:** exposes both figures and does not silently overwrite either.

Proposed Task-derived formula:

  task_progress = 100 × sum(weight for required Tasks in a completed state) / sum(weight for required Tasks)

Use progress_weight >= 1, default 1. A Task counts as complete only when succeeded, or when it is skipped with a recorded authorized waiver. Running, failed, cancelled, or Indeterminate Tasks do not count as complete. If there are no required Tasks, Task-derived progress is null rather than an invented 0 or 100.

Manual changes append work_plan_progress_changes containing Tenant, WorkPlan, actor, timestamp, old value, new value, and reason. The current manual_progress is a projection of the latest accepted change and is updated in the same transaction. Do not update or overwrite history.

Hybrid UI and API must show both values. Candidate combined values, all Proposed:

| Formula | Example | Trade-off |
|---|---|---|
| 50/50 mean: (task_progress + manual_progress) / 2 | 40 and 80 gives 60 | Transparent but gives both sources equal influence even when their reliability differs. |
| Weighted mean: α × task_progress + (1−α) × manual_progress | At α=0.7, 40 and 80 gives 52 | Allows a deliberate weighting policy but creates another configuration and can imply false precision. |
| Maximum | 40 and 80 gives 80 | Optimistic and can hide incomplete required Tasks. |
| No aggregate | Show 40 and 80 independently | Avoids combining two different kinds of evidence. |

Recommendation: do not persist or display a single combined Hybrid percentage in the first implementation. If a later UI requires one, use a documented 50/50 mean as a display-only Proposed summary, while retaining and showing both source values. The formula must never drive lifecycle transitions.

## 4. WorkPlan lifecycle

### 4.1 States

The candidate state names are retained as the Proposed first implementation:

| State | Meaning |
|---|---|
| draft | Editable preparation; not yet committed to a schedule. |
| planned | Required fields, targets, assignments, Tasks, and dependency graph have passed validation. |
| in_progress | An authorized person has explicitly started the WorkPlan. |
| verification | Required work Tasks are complete and post-work verification remains. |
| completed | Work and required verification are closed; outcome is recorded. |
| failed | Work ended in a known unsuccessful outcome. |
| suspended | Work is paused and requires an explicit resume or close-out decision. |
| cancelled | WorkPlan has been cancelled; terminal for this record. |

WorkPlan status is never used as a proxy for Maintenance status or Effective Protection.

### 4.2 Transition contract

| From | To | Guard |
|---|---|---|
| draft | planned | Required metadata present; at least one Resource target; responsible Principal assigned; Task graph acyclic; required Task owners valid; schedule coherent. |
| draft | cancelled | Authorized cancellation with reason. |
| planned | in_progress | Explicit start command, start actor authorized, at least one executable Task or explicit work-start reason; record actual_started_at once. Conflict warnings are displayed but do not block. |
| planned | cancelled | Authorized cancellation with reason. Any owned Protection Requests remain until explicitly released by their owner lifecycle. |
| in_progress | verification | All required non-verification Tasks are complete and one or more required verification Tasks remain. |
| in_progress | completed | No required verification Tasks remain; all completion guards pass. |
| in_progress | suspended | Explicit pause, safety issue, dependency failure, or uncertain external effect. Preserve Protection. |
| in_progress | failed | Known terminal failure recorded with result and reason. Preserve Protection pending close-out. |
| in_progress | cancelled | Explicit cancellation after Task / Job cancellation handling and close-out review. |
| verification | completed | Required verification Tasks pass, Maintenance records are ended, no Task Job is running or Indeterminate, completion result is recorded. |
| verification | suspended / failed / cancelled | Same explicit reason and safety handling as in_progress. |
| suspended | in_progress | Blockers resolved; every Indeterminate Job resolved; actor has resume permission; record resume event and actual continuation. |
| suspended | failed / cancelled | Explicit close-out with reason. Do not implicitly release protection. |
| failed | planned | Explicit reopen/re-plan action. Update Task assignments/schedule as needed and increment version. A new start command is required. |
| cancelled | — | Terminal. Create a new WorkPlan if the work is needed again; do not rewrite cancellation history. |
| completed | — | Terminal. Corrections are new audited events or a linked follow-up WorkPlan. |

A known Task failure does not automatically make the entire WorkPlan Failed; the WorkPlan owner may retry, reassign, suspend, or explicitly close out. An Indeterminate external effect is different: affected automated Task becomes Indeterminate and the WorkPlan is suspended until the effect is resolved or an authorized close-out exception is recorded.

### 4.3 Start checks

Planned to In Progress is an explicit domain command. It must:

1. lock the WorkPlan row and check its version;
2. verify Tenant and Policy authorization;
3. verify required assignments and Task dependencies;
4. recompute and return current conflict warnings;
5. ensure any required preparation Tasks are complete;
6. record actual_started_at only once;
7. append WorkPlan event and Audit Event transactionally;
8. enqueue outbound notifications through the Outbox when available.

Starting a WorkPlan does not start every linked Maintenance record. Each Maintenance has its own confirmation operation. A conflict warning alone is never a reason to reject the transition.

### 4.4 Verification and completion

Verification is optional at WorkPlan level. A WorkPlan enters verification only when it contains required Verification Tasks. If none exist, completion may occur directly from in_progress after all other guards pass.

Normal completion requires:

- all required Manual and Automated Tasks succeeded;
- all required Verification Tasks succeeded;
- all dependency edges satisfied;
- every linked Maintenance ended or cancelled;
- no linked Job is running, retry_waiting, or Indeterminate;
- a result summary is recorded;
- all WorkPlan-owned active Protection Requests are released in the same transaction.

A skipped required Task requires an explicit completion exception. Completion with exceptions records the Task IDs, reason, actor, and, where the Policy requires it, a separate approver. Use an explicit action such as workplans:complete_override and the existing default-deny Policy engine; do not add a fixed “WorkPlan Approver” role. If the exception is not authorized, completion is rejected.

A Task Job with an uncertain external outcome must not be treated as failed or complete. Resolve the Job through the Phase 3.1 Indeterminate resolution contract first.

### 4.5 Failed, Suspended, and Cancelled Protection handling

State changes do not themselves release Protection.

- Suspended retains all active WorkPlan-owned and Maintenance-owned requests.
- Failed retains active requests until explicit recovery or close-out.
- Cancelled does not release active requests automatically. A responsible operator must close each owned source through an audited release command.
- Completed releases only WorkPlan-owned requests after its completion guards pass. Maintenance-owned requests must already have been released by ending Maintenance.
- A separate manual request or another WorkPlan request is never released as a side effect of this WorkPlan transition.

This behavior avoids an unsafe interval where a failed or paused maintenance activity loses its guard while operators are still working.

### 4.6 API and database transition enforcement

The application service owns the transition matrix. It locks the WorkPlan row with SELECT FOR UPDATE, checks the current state and version, validates all guards, applies all related row changes, and appends history/audit/outbox in one transaction.

The schema adds CHECK constraints for valid states and timestamps, composite Tenant FKs, and immutable transition history. State changes must use a single transition service; ordinary PATCH endpoints may edit draft fields but cannot update status directly. Use a version column and conditional update to return 409 on stale writes. Critical invariants such as terminal-state immutability and immutable actual start/completion timestamps should also be protected by database triggers so direct SQL cannot bypass them.

## 5. Task lifecycle and execution boundary

### 5.1 Task lifecycle

Proposed persisted states:

- pending — not started;
- running — a manual Task is being performed or an Automated Task has an active Job;
- succeeded — work/result confirmed;
- failed — known failure;
- skipped — explicitly waived or optional work omitted with a reason;
- cancelled — stopped with known cancellation semantics;
- indeterminate — an external effect may have happened, but its result is unknown.

Blocked is derived when any predecessor Task is not in a completed state. A Task can move from pending to running when its dependencies are satisfied and the caller has workplans:task_start. Manual Tasks are completed by an authorized action that records result/evidence and actor/time. Verification Tasks may require a distinct completion confirmation according to the configured verification rule.

### 5.2 Automated Tasks and Job linkage

Automated Task does not execute code itself. It references a Task kind and a validated payload accepted by a registered handler.

After PR #6 merges, use a WorkPlan Job adapter that:

1. verifies the current WorkPlan / Task / Tenant / target mapping and the actor's permission;
2. creates or reuses the stable tenant-scoped Job idempotency key for that Task execution;
3. links the Job to the Task in a typed work_plan_task_jobs table;
4. registers only explicit, reviewed handler kinds with a JobRetrySafety declaration;
5. records the Job result back into the Task using an idempotent Outbox consumer;
6. leaves uncertain external outcomes Indeterminate and prevents dependent Task execution.

The Task-to-Job junction includes tenant_id, task_id, job_id, execution_number, requested_by_principal_id, and created_at, with same-Tenant FKs to Task, Job, and Principal. A unique key prevents duplicate linkage for one execution number. Job retry attempts remain inside the single Job record; a deliberately new execution after a known terminal failure receives a new linked Job row.

The Job is the source of truth for Attempt, retry, cancellation, lease, external-start, and Indeterminate lifecycle. Task is the source of truth for work checklist, assignee, dependency, and business result. The junction is the association between them.

### 5.3 PR #6 dependency boundary

Before PR #6 merges:

- WorkPlan, Manual Task, Maintenance, progress, conflicts, and Protection design can be implemented without Job tables.
- Automated Task records may be saved as planned, but cannot be executed.
- No local retry loop, ad hoc worker table, or weaker in-process queue may be introduced as a substitute.
- Do not reference the jobs table in the initial Phase 3.2 migration.

After PR #6 merges:

- Add the Task-to-Job FK/junction in a later migration.
- Use enqueue_job_in when the Task and Job creation must commit atomically.
- Use the frozen retry-safety declaration for every handler kind.
- Call begin_external_operation before the first external side effect.
- Revalidate Tenant, Resource, policy, target identity, and Job lease before each consequential phase.
- Use record_outbox_consumption in the same transaction as Task projection updates.

### 5.4 Required Job / Protection atomicity gap

The PR #6 begin_external_operation method currently owns its own Job transaction and writes the external-start marker after validating the Job lease. It does not yet atomically lock target Resources and evaluate Effective Protection.

A future WorkPlan mutation handler must not perform a separate Protection read followed by begin_external_operation: a Protection Request could be created between those operations.

Before enabling mutating Automated Tasks, add a transaction-aware domain boundary such as begin_external_operation_for_resources(resource_ids, action). It must lock target Resources in deterministic UUID order, evaluate the latest Effective Protection, validate the current Job owner/generation/lease, and persist the external-start marker in the same transaction. Only after commit may the handler call an external system. Alternatively, prove an equivalent shared Resource-lock protocol that prevents Protection changes for the full gap. This is an implementation prerequisite, not a feature that PR #6 already provides.

### 5.5 Task retry, cancellation, and evidence

- Automatic retry and backoff belong to Job Attempts.
- A known Job failure can be followed by a new Task execution only through an explicit retry/restart action with reason and a new Job link.
- An Indeterminate Job must be resolved using the Job resolution history. Do not create another Job until the prior effect is confirmed absent or a human explicitly authorizes replay with the duplicate-side-effect risk acknowledgement.
- Task cancellation requests Job cancellation. A running cancellation is cooperative and cannot claim to undo an external side effect.
- Manual Task cancellation records whether work had started and the known result. Unknown results become Indeterminate.
- Completion confirmation, work notes, and evidence references are immutable history entries or append-only events; do not rewrite previous evidence.

## 6. Maintenance model and lifecycle

### 6.1 Maintenance record

Maintenance is a Resource-scoped entity associated with one WorkPlan. A WorkPlan may contain zero, one, or multiple Maintenance records over its lifetime.

Proposed fields:

- id, tenant_id, work_plan_id, resource_id;
- planned_start_at, planned_end_at;
- actual_started_at, actual_ended_at;
- status;
- responsible_principal_id and assigned participants;
- start_confirmed_by_principal_id, start_confirmed_at;
- end_confirmed_by_principal_id, end_confirmed_at;
- start reason / emergency reason and final result;
- version, created_at, updated_at.

The Resource FK and WorkPlan FK must include tenant_id. The responsible Principal must be a current WorkPlan assignee. The start-confirmation actor and time are immutable after activation; schedule and assignment changes are recorded in history.

Maintenance is not a generic Work Target in the first version. A later extension may add typed maintenance target relations once non-Resource operational semantics are designed.

### 6.2 Maintenance lifecycle

| From | To | Trigger |
|---|---|---|
| scheduled | confirmation_pending | Planned start time is reached. A scheduler or idempotent due-state transition changes the state and emits a confirmation request. |
| scheduled | cancelled | Authorized cancellation or reschedule that cancels this reservation. |
| confirmation_pending | active | Explicit confirmation by the authorized responsible assignee, or the emergency immediate-start command. |
| confirmation_pending | scheduled | Authorized reschedule before start; confirmation state is cleared and schedule history is appended. |
| confirmation_pending | cancelled | Explicit cancellation with reason. |
| confirmation_pending | missed | Explicit decision to close the overdue reservation without starting. A clock alone does not set Active or silently discard it. |
| active | completed | Explicit end confirmation; record actual_ended_at, actor, result, and release only this Maintenance's Protection Requests. |
| active | interrupted | Explicit stop/incident action with reason; retain Protection until close-out decision. |
| interrupted | active | Authorized resume with a new confirmation and actual resume event, where operationally meaningful. |
| interrupted | completed / cancelled | Explicit close-out and request release. |
| completed / cancelled / missed | — | Terminal. Create a new Maintenance record for a later window. |

At planned_start_at the system must transition to confirmation_pending. That transition sends a notification request but does not activate Maintenance and does not activate its Protection Request. A notification delivery or read receipt is never a confirmation.

The due-state transition must be idempotent and safe when multiple Core instances process the same time window. Use a row lock and status predicate; notification event creation must share the state-change transaction. Outbox delivery occurs after commit.

### 6.3 Start confirmation policy

Options:

| Option | Benefit | Risk |
|---|---|---|
| Any assigned participant may confirm | Flexible during shift handover. | Accountability can be unclear when several people are assigned. |
| Only the designated responsible assignee may confirm | Clear accountability and minimal role growth. | The responsible person may be unavailable. |
| Any assigned person plus an unrestricted administrator override | Flexible. | Risks making ordinary assignment semantics meaningless. |

Recommendation: require one designated responsible assignee. This is a WorkPlan assignment attribute, not a new Policy role. If the responsible person changes before start, confirmation must be performed again by the new responsible person. A separate emergency immediate-start action may be performed by any Principal granted maintenance:start_immediately, with a mandatory reason and Audit Event.

For multiple participants, one responsible assignee confirms the start for the group; other participants do not generate additional confirmations. The system records the confirmer and the assignment snapshot used for the decision.

### 6.4 Late start and rescheduling

Do not set an automatic deadline in the first release. An unconfirmed Maintenance remains confirmation_pending and is shown as overdue once planned_start_at has passed. This avoids silently discarding a legitimate late start. Starting an overdue reservation requires the responsible assignee's explicit confirmation; after a configurable stale window is introduced later, it may additionally require an override action.

Rescheduling is an explicit command with a reason. Store old and new start/end times, actor, timestamp, and version in maintenance_schedule_changes. Before activation, rescheduling returns the record to scheduled and clears any pending confirmation. After activation, a planned end change does not rewrite actual_started_at; the new planned end is appended to history.

If the responsible assignee changes after confirmation but before activation, invalidate the pending confirmation and require the new responsible assignee to confirm. If the responsible assignee changes while Active, preserve the original confirmer and record a handover event; the new responsible person accepts accountability explicitly.

Maintenance may end before its WorkPlan completes. This is expected when the maintenance window closes but follow-up Tasks or verification continue. WorkPlan completion requires all linked Maintenance records to be ended or cancelled.

### 6.5 Emergency immediate start

Provide a dedicated immediate-start command. It must not be represented as an ordinary scheduled confirmation.

Require:
- maintenance:start_immediately Policy permission scoped to the Resource;
- a non-empty reason;
- explicit actor and current time;
- validation that the Resource belongs to the same Tenant;
- the same Resource row lock and operation_resource_locks check as ordinary Protection creation;
- atomic activation of Maintenance and its Maintenance-owned Protection Requests;
- Audit Event and Outbox event in the same transaction.

This path must not bypass an active Operation Run lock. If an operation is currently executing on the Resource, immediate Maintenance start fails with a conflict and can be retried after the run closes.

## 7. Protection Request and Effective Protection

### 7.1 Protection Request model

Protection Request is an independently owned request for a Resource. Multiple active Requests may coexist on one Resource.

Proposed protection_requests fields:

- id, tenant_id, resource_id;
- protection_owner_id;
- protection_kind and policy_key / policy_version;
- immutable policy_snapshot describing protected actions;
- reason and bounded details;
- created_by_principal_id, created_at;
- effective_from, expires_at;
- status: pending_activation, active, released, expired, or revoked;
- released_by_principal_id, released_at, release_reason;
- updated_at and version.

Use a composite (tenant_id, resource_id) FK to resources and composite Tenant FKs for Principal references. Requests are retained after release for accountability. Expiry makes a request ineffective as soon as expires_at <= database now(); a background sweeper may append the expiry event and update status, but Apply must not depend on the sweeper running.

### 7.2 Owner identity: compared designs

| Design | Referential integrity | Extensibility | Assessment |
|---|---|---|---|
| Explicit owner-specific Request tables | Strong FKs; one table per owner kind. | Every owner kind adds a table and repeated query logic. | Valid and simple for two kinds, but creates repeated schemas and unions as Incident / Automation / Plugin owners appear. |
| Free owner_type + owner_id | No FK can prove that the referenced WorkPlan, Maintenance, or other owner exists in the same Tenant. | Easy to add types, but integrity is application-only. | Rejected. Do not use. |
| Typed Owner Registry with explicit FK columns | Owner kind and exactly one non-null typed FK are enforced by CHECK; every reference has a same-Tenant FK. | Adding an owner type requires a migration to add a column, FK, and CHECK term. | Recommended balance for the initial small set of owners. |
| One universal Managed Object Registry for owners and targets | Could provide uniform identity, but adds a second identity layer for WorkPlan and Maintenance and needs typed subtype rules. | Broad but complex. | Not selected for Protection ownership. |

Proposed protection_request_owners fields:

- tenant_id, id, owner_kind;
- nullable work_plan_id, maintenance_id, manual_protection_source_id;
- created_at.

A CHECK enforces that exactly one owner FK is non-null and that the populated FK matches owner_kind. Each populated FK is a composite same-Tenant FK with ON DELETE RESTRICT. A future Incident or Automation owner adds an explicit nullable FK and matching CHECK clause; it must not use arbitrary polymorphic identity. Each Owner Registry row is created for one Protection Request, allowing one WorkPlan or Maintenance to own many per-Resource Requests.

manual_protection_sources provides a durable typed owner for the existing independent manual Protection API. It records Tenant, creator, reason, created_at, and optional close-out. This permits the same Principal to create multiple independent manual requests.

### 7.3 Effective Protection aggregation

Effective Protection is a Resource-level projection over current active Requests. It is not stored as the authoritative state of any one owner.

For Resource R and action A:

- Consider requests with the same Tenant and Resource, status=active, effective_from <= now(), and no expiry or expires_at > now().
- If any applicable Request denies A, Effective Protection denies A.
- Otherwise, if one or more Requests warn on A, Effective Protection warns on A.
- Otherwise A is allowed by Protection.
- A permissive Request can never override a denial from another Request.
- Different actions are aggregated independently.

The request stores a versioned policy snapshot so historical interpretation does not change when a built-in policy template is updated. Custom policies remain Proposed and must be validated against a closed action vocabulary.

At minimum, Protection actions include Discovery, Observation, Snapshot, Monitoring, HealthCheck, DesiredStateUpdate, DriftDetection, PlanCreate, Preview, Approval, Apply, Rollback, Verify, ManualChange, AutoRepair, and JobExecute.

### 7.4 Proposed initial action matrix

The matrix below is Proposed. It preserves the current Operations block where the current code already rejects protected targets.

| Action | Proposed behavior during Effective Protection | Rationale / compatibility |
|---|---|---|
| Discovery | Allow | Authorized read collection continues. |
| Observation / Snapshot | Allow | Preserve visibility and history. |
| Monitoring / HealthCheck | Allow | Monitoring is read-only and must continue. |
| Drift detection | Allow | Detect and report drift; do not remediate. |
| Desired State update | Warn | This changes declared intent but does not itself change a device; show that Apply is blocked. |
| Operations Plan creation | Deny initially | Current create_plan rejects protected Resources. A later policy change needs explicit review. |
| Preview | Deny initially | Current preview rejects protected Resources. Preserve the existing gate. |
| Approval | Allow | Approval records intent for a digest; it does not apply a device change. Apply still rechecks Protection. |
| Apply | Deny | Mandatory last-moment Effective Protection check. |
| Rollback | Deny by default | Rollback changes the device. A separately authorized emergency override may be designed later. |
| Verify | Deny in the current Operations path | Current acquire_run applies the Protection check to Verify too. A future read-only verification exception requires capability proof and a separate audited policy. Monitoring continues independently. |
| ManualChange through Marron | Deny by default | Marron-mediated changes must use the same safe path. External manual actions cannot be technically blocked by Marron. |
| AutoRepair | Deny | Automated repair must never bypass Protection. |
| JobExecute | Per-handler action | Read-only Jobs may run; any Job that can mutate a protected Resource must be blocked at the transactional external-effect boundary. |

This matrix does not authorize an operation merely because an operator has a WorkPlan. Policy and Operations approval checks remain independent.

### 7.5 Request expiry, release, deletion, and cache

- An expired Request is immediately excluded from Effective Protection using database time.
- The expiry worker may update status to expired and append an event; duplicate expiry processing must be idempotent.
- Manual release is owner-scoped. A generic Protection endpoint may release independent manual requests; it cannot release a WorkPlan- or Maintenance-owned request behind its owner lifecycle.
- WorkPlan completion releases only Requests whose Owner Registry row references that WorkPlan.
- Maintenance completion releases only Requests owned by that Maintenance.
- Archiving a WorkPlan or deleting a Principal does not cascade-delete Requests or history. Use RESTRICT and explicit close-out.
- Do not cache Effective Protection in the first implementation. A view or indexed aggregate query is sufficient until measurements show a performance issue.
- If a cache is introduced later, it is advisory for UI only. Apply and any external side effect must read the latest active Requests under the Resource transaction lock.
- Never use a stale cache to authorize Apply.

### 7.6 Concurrency and transaction boundary

All Protection mutations and change execution must serialize on the same Resource row.

For multiple Resources, lock them in sorted UUID order to avoid deadlocks. Under a transaction:

1. lock the Resource rows;
2. validate Tenant and existing Operation locks;
3. create, activate, expire, or release the exact Request rows;
4. recompute the projection for affected Resource IDs;
5. append Audit and domain events;
6. commit.

Operations Apply must lock its Plan row, then the sorted Resource rows, evaluate current Effective Protection, create the operation Run and Resource locks, and commit before the Adapter call. Protection creation locks the same Resource rows and rejects an unexpired Operation Run lock. Thus a concurrent Apply and Protection request serialize instead of both passing stale checks.

Do not rely on application-only preflight checks. The authoritative check occurs in the same transaction as the Resource lock and Operation Run acquisition.

## 8. WorkPlan conflict detection

Conflict detection is a warning service, not a safety lock. It must never turn a WorkPlan conflict into a failed state transition or reject creation, edits, or start solely because the warning exists.

### 8.1 Detection rules

Evaluate at least:

- overlapping WorkPlans with the same Resource target;
- overlapping Maintenance time windows for the same Resource;
- an assignee scheduled on overlapping WorkPlans;
- overlap between one WorkPlan's impacted/dependency targets and another WorkPlan's direct targets;
- Maintenance still awaiting confirmation after planned_start_at;
- existing Effective Protection on a target;
- an Operation Run lock or other current execution that may delay Maintenance start.

### 8.2 Severity and presentation

Proposed severity:

- info — shared target or informational dependency overlap;
- warning — overlapping Maintenance windows or assignee schedules;
- critical warning — overdue confirmation, active Operation Run, or a protection restriction that will block a planned action.

“Critical warning” remains a WorkPlan UI label. It does not replace an Operations authorization or protection decision.

Show warnings:
- after create and whenever targets, assignees, schedule, or dependencies change;
- in WorkPlan details and task start screens;
- again before WorkPlan start;
- when a Maintenance confirmation is requested.

### 8.3 Recalculation and history

Recompute after a relevant WorkPlan / Maintenance / assignment / target update and before start. Also allow periodic refresh for time-based conflicts such as an overdue reservation. Store each evaluation with detected_at, rule_code, severity, affected WorkPlan/target IDs, and a stable fingerprint. Acknowledge records actor/time and the fingerprint acknowledged; a changed fingerprint creates a new warning that needs separate review.

A warning may be resolved automatically when the conflicting condition disappears, but keep its historical evaluation and acknowledgement record. Acknowledgement is informational and is not required to create or start a WorkPlan.

WorkPlan conflicts are not Operations preconditions. Effective Protection, Policy, Operation locks, preview digest, target pinning, and Adapter capabilities remain mandatory even if no conflict warning exists.

## 9. Domain events, Audit, Outbox, and transaction boundaries

### 9.1 Three distinct records

- **WorkPlan domain history** records business events: created, planned, assigned, started, suspended, resumed, Task changed, progress changed, Maintenance confirmation, completion, waiver, and Protection ownership changes.
- **Audit Events** record who performed a security-sensitive action and against which Tenant / Resource / WorkPlan. Reuse the existing append-only audit_events table and auth::append_audit.
- **Outbox events** publish committed domain changes to asynchronous consumers and external integrations. They are delivery envelopes, not the only permanent activity history.

A dedicated append-only work_plan_events table is Proposed for a durable UI timeline, because Outbox retention and delivery state are not a long-term business history contract. If a future design proves that Audit metadata alone is enough, this can be simplified before migration.

### 9.2 Transaction contracts

| Operation | One transaction must contain |
|---|---|
| Create / update / transition WorkPlan | WorkPlan row + version + domain event + Audit Event + Outbox envelope. |
| Assign / reassign | Assignment history + current responsibility projection + WorkPlan event + Audit + Outbox. |
| Manual progress change | Current manual progress + immutable change history + WorkPlan event + Audit + Outbox. |
| Maintenance start | Maintenance lock/state + confirmer/time + actual start + activate Maintenance-owned Requests + Resource Effective Protection query + WorkPlan event + Audit + Outbox. |
| Maintenance end | Maintenance lock/state + actual end + release only its owned Requests + Effective Protection query + history + Audit + Outbox. |
| WorkPlan completion | WorkPlan lock/state + completion exceptions + end eligible WorkPlan-owned Maintenance only when explicitly permitted + release only WorkPlan-owned Requests + per-Resource Effective Protection recomputation/query + domain events + Audit + Outbox. |
| Job outcome projection | Consumer receipt + Task projection + Task / WorkPlan event + Audit if the transition is policy-significant + any follow-up Outbox event. |

The Outbox append must share the transaction with the state change. Delivery occurs after commit. An unavailable Chat, Calendar, or webhook target cannot roll back a committed WorkPlan transition.

### 9.3 Idempotency

All commands that may be retried by a client should accept an idempotency key or use a versioned compare-and-swap contract. Scheduled Maintenance due processing and Outbox consumer processing must be idempotent. The unique consumer receipt from PR #6 is used when available; a consumer that sees an existing receipt skips its effects.

## 10. Security, authorization, and Audit

### 10.1 Policy boundary

Reuse the existing default-deny Policy engine. Candidate action names include:

- workplans:read, workplans:write, workplans:assign, workplans:start, workplans:suspend, workplans:resume, workplans:complete, workplans:complete_override;
- workplans:task_start, workplans:task_update, workplans:task_verify;
- maintenance:read, maintenance:schedule, maintenance:start, maintenance:start_immediately, maintenance:end;
- operations:protect and a separately reviewed operations:protection_override.

These are Proposed action identifiers, not fixed roles. Policy can scope actions to a Tenant or Resource under the existing model. WorkPlan-specific assignments determine workflow responsibility but never grant permissions by themselves.

### 10.2 Target and Tenant checks

- Resolve each target by a same-Tenant query and composite FK.
- Require read permission for every Resource disclosed by a WorkPlan.
- Require write/start/complete permission on the WorkPlan action and relevant Resource actions for target-affecting operations.
- Validate every assigned Principal in the same Tenant.
- Do not accept tenant_id, principal_id, or permission claims from user-supplied payloads as authority; stamp authenticated identities server-side.
- Recheck authorization and target identity when a queued Job is claimed and immediately before each external side effect.

### 10.3 Audit events

Audit all:
- create, edit, delete/archive, plan, start, suspend, resume, fail, cancel, complete;
- assignment and responsibility changes;
- Task state, evidence, result, skip/waiver, retry, and verification changes;
- Maintenance schedule change, start confirmation, emergency start, handover, end, and cancellation;
- Protection Request create, activate, release, expire, override, and owner close-out;
- manual progress changes and completion exceptions;
- Job / Indeterminate resolution and replay authorization.

Audit metadata should contain stable object IDs, action, old/new state, reason, request/job IDs, and relevant Resource IDs. Do not store credentials or full external secrets. For multi-Resource operations, include the target ID list in bounded metadata; where per-Resource audit visibility is required, append one event per Resource in the same transaction.

## 11. API outline

The paths below are a Proposed outline. Exact response envelopes, pagination, and OpenAPI schemas are finalized during implementation.

| Method and path | Purpose |
|---|---|
| GET /api/v1/work-plans | Tenant-scoped list with filters for status, priority, assignee, Resource, and time window. |
| POST /api/v1/work-plans | Create Draft. |
| GET /api/v1/work-plans/{id} | Read WorkPlan, assignments, targets, Tasks, progress, warnings, and outcome. |
| PATCH /api/v1/work-plans/{id} | Edit mutable fields; require version and reject status mutation. |
| POST /api/v1/work-plans/{id}/plan | Validate and move Draft to Planned. |
| POST /api/v1/work-plans/{id}/start | Explicitly start Planned WorkPlan. |
| POST /api/v1/work-plans/{id}/suspend | Pause with reason. |
| POST /api/v1/work-plans/{id}/resume | Resume after blockers are resolved. |
| POST /api/v1/work-plans/{id}/fail | Record known terminal failure. |
| POST /api/v1/work-plans/{id}/cancel | Cancel with close-out checks. |
| POST /api/v1/work-plans/{id}/complete | Complete with guard checks and optional authorized exception records. |
| POST /api/v1/work-plans/{id}/assignments | Add or change assignment. |
| POST /api/v1/work-plans/{id}/targets | Add typed Resource target. |
| POST /api/v1/work-plans/{id}/tasks | Add Task and dependency edges. |
| PATCH /api/v1/work-plans/{id}/tasks/{task_id} | Edit Task details allowed by Task state. |
| POST /api/v1/work-plans/{id}/tasks/{task_id}/start | Start a Manual Task or enqueue an eligible Automated Task. |
| POST /api/v1/work-plans/{id}/tasks/{task_id}/complete | Record result and evidence. |
| POST /api/v1/work-plans/{id}/tasks/{task_id}/verify | Verify Task completion. |
| POST /api/v1/work-plans/{id}/progress | Set Manual progress with reason and expected version. |
| GET /api/v1/work-plans/{id}/conflicts | Get current warnings and acknowledgement history. |
| POST /api/v1/work-plans/{id}/conflicts/{conflict_id}/acknowledge | Record that the caller has seen the warning. |
| GET /api/v1/maintenances | List Resource Maintenance windows. |
| POST /api/v1/work-plans/{id}/maintenances | Schedule Maintenance for a Resource. |
| POST /api/v1/maintenances/{id}/confirm-start | Explicit start confirmation. |
| POST /api/v1/maintenances/{id}/start-immediately | Emergency authorized start with reason. |
| POST /api/v1/maintenances/{id}/reschedule | Change planned window with reason and history. |
| POST /api/v1/maintenances/{id}/end | End Maintenance and release only its requests. |
| GET /api/v1/operations/protections | Preserve the existing route and response compatibility. |
| POST /api/v1/operations/protections | Preserve the existing manual-protection request shape, mapped to a typed independent owner. |
| DELETE /api/v1/operations/protections/{id} | Release only independent/manual requests; source-owned requests require their owner lifecycle or an explicit override. |

All routes are authenticated. Tenant identity comes from AuthContext. Read and write actions require Policy checks. Resource-specific operations require corresponding Resource-scoped grants.

## 12. Migration and API compatibility strategy

No SQL is written in this design PR. The following is a Proposed staged migration plan.

### 12.1 Expand and backfill

1. Add work_plans, assignments, Resource targets, Tasks, dependency edges, progress history, Maintenance, Maintenance schedule history, typed Protection owner records, Protection Requests, and domain history.
2. Add indexes for Tenant + status + updated time, Resource target lookup, assignee/time overlap, Task ordering/dependencies, and active Protection lookup.
3. Backfill every resource_protections row, including released history, into the new Protection Request model. Preserve the original UUID where possible and copy original creator, timestamps, reason/details, expiry, release actor/time/kind.
4. Add a unique legacy_protection_id mapping or equivalent so each legacy row can be imported only once.
5. During a rolling upgrade, use an additive compatibility trigger or a controlled deployment barrier so legacy application instances cannot create a Protection row that the new Operations guard does not see.

### 12.2 Switch authority safely

Use a staged deployment barrier:

- First deploy the additive schema while old code remains authoritative.
- Deploy a compatibility-aware Core version whose Operations Protection reads both the legacy and new request sources and whose old API routes retain their current request/response shape.
- Wait until all Core instances run the compatibility-aware version. Do not enable WorkPlan Protection creation while an old instance can still Apply using only resource_protections.
- Switch the Protection service to the new request model. The existing API becomes a compatibility facade over independent/manual Protection owners.
- After old application instances are drained, stop legacy writes and retain the old table as a read-only history/archive until a separately approved contract migration.

Do not continuously dual-write one request into two authoritative rows. Use one stable mapping key and one authority at each rollout stage. The compatibility trigger is transitional and must be idempotent.

### 12.3 Existing API compatibility

Keep GET /api/v1/operations/protections, POST, and DELETE paths and existing fields during the first compatibility release.

- GET maps the new Protection Request rows to the legacy DTO. Additive owner metadata may be exposed only as optional fields.
- POST creates an independent manual owner and Request.
- DELETE may release a manual/independent Request. It must reject a WorkPlan- or Maintenance-owned Request with a conflict and direct the caller to the owning lifecycle.
- Operations reads Effective Protection from the new model after the compatibility barrier.
- Existing clients should not be able to release a WorkPlan Request by guessing its UUID.

### 12.4 Down migration

A Down migration must refuse to run unless all of the following are true:

- every new request is representable in the legacy schema and has a legacy mapping;
- no active Resource has more than one effective Request;
- no owner kind other than a representable independent manual request exists;
- no custom action policy or policy snapshot would be lost;
- WorkPlan / Maintenance rows that reference new Requests have been closed and archived safely.

If any check fails, raise an explicit migration error and leave the new schema and data intact. Never choose one Request arbitrarily, silently merge owners, or release protection as part of Down.

### 12.5 Job FK migration

Do not add a jobs FK to the initial Phase 3.2 migration. After PR #6 is merged, add the Task-to-Job link in a later migration that declares the exact Phase 3.1 table and unique-key dependencies. Down migration must not delete Tasks or Jobs; it may be blocked while active or Indeterminate Task Jobs exist.

## 13. Test strategy

No tests are executed by this design-only PR. The following test plan is required for implementation.

### 13.1 Database and Tenant integrity

- Up / Down / re-Up migration against a disposable PostgreSQL database.
- Cross-Tenant WorkPlan / Resource / Principal / Task / Maintenance / Protection owner references rejected by FK.
- Resource target uniqueness and valid Tenant indexes.
- Protection owner XOR CHECK and same-Tenant FK behavior.
- WorkPlan and Task terminal-history constraints.
- Down migration refuses non-representable Protection data.

### 13.2 Lifecycle and concurrency

- Every allowed and forbidden WorkPlan transition.
- Stale version returns conflict; terminal state cannot be rewritten.
- Completion with incomplete required Tasks fails unless an authorized exception is recorded.
- Cancelled WorkPlan cannot resume; Failed requires an explicit re-plan.
- Dependency cycle rejected, including concurrent edge insertions.
- Concurrent maintenance due processing creates one confirmation event.
- Start confirmation and assignment change race is serialized.
- Reschedule clears prior pending confirmation and records history.

### 13.3 Protection and Operations safety

- Two WorkPlans can create independent active Requests for one Resource.
- Completing or cancelling one WorkPlan cannot release another owner's Request.
- Expired Request becomes ineffective immediately under database time.
- Deny dominates warning/allow across policy snapshots.
- Concurrent Protection creation and Apply serialize on the same Resource row.
- Apply rechecks Effective Protection under lock immediately before acquiring the operation Run lock.
- An active Operation Run prevents new Maintenance/Protection activation.
- Read-only Discovery and monitoring remain available.
- Existing Operations Plan / Preview / Apply / Verify / Rollback behavior is regression-tested against the action matrix.
- Generic legacy DELETE cannot release a source-owned Request.

### 13.4 Job, Outbox, and Automation

- Job handler policy mismatch fails closed.
- External marker and Resource Protection check share a transaction/lock boundary.
- Lease loss before the effect marker is retryable only under the frozen Job policy.
- Lease loss after an external effect becomes Indeterminate where required.
- Task projection is idempotent under duplicate Outbox delivery.
- Manual replay requires evidence and explicit duplicate-side-effect risk acknowledgement.
- Outbox delivery failure does not roll back WorkPlan state.

### 13.5 Security and integration

- Default-deny Policy tests for every command.
- Explicit deny overrides allow.
- Assignment does not imply Policy authorization.
- Audit rows are committed atomically with state changes and cannot be mutated.
- No cross-Tenant leakage through list filters, conflict queries, event consumers, or external references.
- Property-based progress tests for 0–100 bounds and empty Task sets.
- Plugin and Chat/Calendar inbound actions resolve to a real Marron Principal and pass the same Policy checks.

## 14. Rollout and implementation phases

The following sequence is Proposed. It is not a committed release schedule.

| Slice | Scope | Dependency |
|---|---|---|
| 3.2-A — WorkPlan core | WorkPlan, Resource targets, assignments, Tasks, Task DAG, lifecycle, manual progress, history, Policy, Audit, basic API. Automated Tasks are not executable. | Main / Phase 2. |
| 3.2-B — Protection migration | Typed owners, multiple Protection Requests, Effective Protection service, legacy API compatibility barrier, Operations guard migration and concurrency tests. | 3.2-A schema boundary; preserve existing Operations safety. |
| 3.2-C — Maintenance | Resource Maintenance, due-to-confirmation transition, responsible-person confirmation, emergency start, schedule history, Protection integration, conflict warnings. | 3.2-B. |
| 3.2-D — Job integration | Task-to-Job link, typed WorkPlan Job adapter, Outbox Task projection, retry/Indeterminate handling, atomic Resource Protection check at external-start boundary. | PR #6 merged and 3.2-A/B available. |
| 3.2-E — External extensions | Chat/Calendar connectors, notification delivery, Plugin integration, richer evidence attachments, non-Resource targets. | Plugin contracts and the relevant target/provider designs. |

The WorkPlan core and manual workflows do not require Job tables. Automated Task execution is explicitly gated on PR #6 and the atomic Protection/Job boundary defined in Section 5.4.

## 15. Plugin, Chat/Calendar, and Core HA / Jam relationship

- Core owns WorkPlan identity, Tenant isolation, Policy, Audit, Operations safety, Job authorization, and final state.
- A Plugin may supply a workflow action or integration connector through a future Host API. It receives no direct Core database connection and cannot self-grant permissions.
- Tenant activation and Plugin permission grants remain separate from package installation. The WorkPlan owner remains a Marron Principal or a typed Core owner record, not an arbitrary plugin-supplied identifier.
- Chat and Calendar are interaction surfaces. Any inbound update becomes an authenticated Marron command with actor, Tenant, Policy, source, idempotency, and Audit attribution.
- Core remains authoritative if Chat, Calendar, Plugin Runtime, or Jam is unavailable.
- Core HA remains future architecture. PostgreSQL remains the coordination authority. Duplicate scheduled transitions and Outbox consumers must be idempotent.
- Jam remains optional. P2P observation or relay does not own WorkPlan or Protection state and cannot bypass Core Policy or Operations Apply checks.
- Do not assume PR #6 delivers Core HA, distributed Jam coordination, or an autonomous remediation engine.

## 16. Open questions

These remain Draft or Proposed and are not silently promoted to Accepted:

1. Whether the initial Task type catalogue needs a separate extension registration contract or only a bounded namespaced string.
2. Whether a single combined Hybrid progress value is ever needed; the first release recommendation is to omit it.
3. Whether a later version should add a finite late-confirmation stale window and the default duration.
4. Whether a read-only Operations Verify path may be explicitly allowed during Protection after Adapter capabilities are proven non-mutating.
5. Whether Rollback receives a narrowly scoped emergency override and what approval/evidence it requires.
6. Whether completion exceptions always require a second approver or only when a Resource Policy says so.
7. Whether the first WorkPlan timeline uses dedicated work_plan_events or an Audit-backed projection.
8. Exact warning retention and acknowledgement expiry.
9. Exact policy-profile authoring and whether custom Protection policies are tenant-configurable.
10. Whether future target kinds should use only explicit per-kind link tables or justify a shared Managed Object Identity once more non-Resource domains need one.
11. The exact event envelope, delivery retention, retry, and provider credential model for Chat and Calendar.
12. Attachment/evidence storage, retention, and privacy rules.
13. Future scheduler ownership and HA behavior beyond idempotent PostgreSQL transitions.

## 17. Related references

- [Architecture decisions](../../ARCHITECTURE.md)
- [WorkPlan and Maintenance accepted direction](workplan-maintenance.md)
- [Phase 2 integration status](../phase2/integration-status.md)
- [Phase 2 Operations / map contract](../phase2/operations-map-contract.md)
- [Phase 2 network model contract](../phase2/network-model-contract.md)
- [IPAM Provider design](ipam-provider.md)
- [Plugin System design](../plugin-system.md)
- [Core HA and Jam P2P design](core-ha-and-jam-p2p.md)
- [Phase 3.1 Job / Worker / Event Foundation design](phase3-execution-foundation.md) — exists on PR #6's head and becomes part of main only when PR #6 is merged.
- [Current Operations implementation](../../src/operations/mod.rs)
- [Current Operations migration](../../migrations/0010_operations.sql)
- [PR #6](https://github.com/Marusoftware/Marron/pull/6)

---

**Implementation warning:** This document is a design specification only. It adds no Entity, migration, API, frontend, Job handler, or Operations behavior. All Phase 3.2 designs remain unimplemented until separately delivered and merged.
