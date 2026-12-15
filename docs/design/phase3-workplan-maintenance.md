# Phase 3.2 — WorkPlan, Maintenance, and Protection Design

**Document status (2026-12-06):** Phase 3.2-A WorkPlan Core is merged by PR #8 (merge commit `0168f30`). Phase 3.2-B Protection Multi-owner Registry and Phase 3.2-C Maintenance lifecycle are included in the merged baseline after PR #11 (`d96faf3`). PR #6 (Job / Worker / Outbox foundation) and PR #7 (WorkPlan design) are also merged. Phase 3.2-D Task-to-Job integration and Phase 3.2-D.1's first production Handler are implemented on `codex/phase3-2-d-workplan-job` (base `d96faf3`) and included in the existing Draft PR #12. The D.1 focused Handler tests and five targeted PostgreSQL integration tests pass locally. Sections labelled Proposed describe accepted follow-on contracts and future extensions, not unimplemented status for completed slices.
**Reviewed:** 2026-12-06
**Main baseline:** `d96faf37f473b8a3415ed68d1c5e054db8a10328` (PR #11 merge; Phase 3.2-A/B/C included).
**Phase 3.1 dependency:** PR [#6](https://github.com/Marusoftware/Marron/pull/6) merged by `e0046b1`; PR [#7](https://github.com/Marusoftware/Marron/pull/7) and PR [#8](https://github.com/Marusoftware/Marron/pull/8) are also present in `main`.
**Scope:** Internal Core design and implementation record. Phase 3.2-A, 3.2-B, and 3.2-C are merged into `main`. Phase 3.2-D and D.1 are implemented on `codex/phase3-2-d-workplan-job` and included in Draft PR #12.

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

### 1.2 Follow-on design choices

| Decision | Recommendation | Reason |
|---|---|---|
| Future Work Target expansion | Explicit per-kind association tables and a discriminated API union. | Strong FKs and clear tenant boundaries; avoids arbitrary type/UUID references. |
| Hybrid progress | Display Task progress and Manual progress side by side. Do not persist a combined value initially. | Avoids an arbitrary formula becoming an apparent source of truth. |
| Maintenance confirmation | One designated responsible assignee confirms; the actor and time are immutable history. | Makes accountability clear without adding a fixed authorization role. |
| Late confirmation | Keep an overdue reservation in confirmation-pending until explicitly rescheduled, cancelled, or started with authorization. | A timer must never silently activate or discard a maintenance window. |
| Automated Task execution | Add a narrow WorkPlan-to-Job adapter in Phase 3.2-D. | PR #6 Job retry and external-effect safety remain authoritative. |

## 2. Existing implementation baseline

### 2.1 Phase 2 state on main

The latest main contains the Phase 2 integrated implementation and the following relevant structures:

- Operations: Plan, Preview, digest-bound Approval, Apply, Verify, Rollback, operation Runs, per-Resource execution locks, Adapter bridge, and Resource Protection.
- Network inventory: Resource, Interface, Port, VLAN, L2Domain, VRF, Cable, Connection, and typed network relations.
- IPAM: Prefix, Address, Assignment, and scoped network references.
- Discovery: authorization, observations, snapshots, Desired State, Drift, and fenced scheduler writes.
- Security: Tenant-scoped Principals and Policies, default-deny evaluation, and append-only Audit Events.

The current `main` includes Phase 3.2-A WorkPlan Core (migration `0018`), Phase 3.2-B Protection Request ownership and Effective Protection (migration `0019`), and Phase 3.2-C Maintenance lifecycle (migration `0020`), in addition to the merged Phase 3.1 Job / Worker / Outbox foundation (migrations `0016` / `0017`). Phase 3.2-D Task-to-Job integration is developed on the follow-on branch recorded below.

### 2.2 Current Protection schema and behavior

Migration 0010 creates resource_protections with Tenant and Resource identity, kind (human_work or maintenance), reason/details, creator, start and optional expiry timestamps, and release actor/time/kind.

The partial unique index `resource_protections_one_active_per_resource_idx` describes the original Phase 2 limitation: it permits at most one active legacy Protection row per Resource. Merged migration `0019` introduces the multi-owner Request model; after the authority switch, overlapping owner Requests are represented in `protection_requests` and `resource_protections` is read-only compatibility history.

The Phase 2 baseline Operations code had several relevant safety checks, which Phase 3.2-B preserves and extends:

- Protection creation locks the Resource row and refuses to start while an unexpired Operation or Job Resource lock exists.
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

PR #6 was merged into main by merge commit `e0046b1`. The merged foundation includes:

- Migrations 0016 and 0017 for Jobs, Attempts, Outbox, retry safety, external-start markers, Indeterminate state, resolution history, and consumer receipts.
- src/jobs.rs with enqueue, Worker claim/lease, retry policy, begin_external_operation, Indeterminate resolution, and transactional Outbox primitives.
- Job and Outbox entity definitions and the Phase 3.1 execution design record.

The PR #6 contract includes PostgreSQL-authoritative time, owner UUID and generation fencing, explicit per-kind retry safety (idempotent, reconcilable, non_replayable), a durable external-effect marker before a side effect, and audited resolution of uncertain outcomes. It explicitly does not implement WorkPlan handlers, a Reconciliation Engine, a public Job API, a Plugin Runtime, Core HA, or Jam P2P.

Phase 3.2-A domain tables and manual WorkPlan flows do not depend on the Job schema. The Phase 3.2-D branch adds the Task-to-Job relation and atomic Job Lease / Resource lock / Effective Protection / external-start boundary. Core starts the Worker with an empty registry, so mutation-capable Automated Tasks remain fail-closed until a concrete handler is registered. No fallback queue with weaker replay guarantees is permitted.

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

Use work_plan_task_dependencies with tenant_id, work_plan_id, predecessor_task_id, successor_task_id, allow_skipped_predecessor (boolean, default false), and created_at. The edge flag is the only way an authorized optional `skipped` predecessor may satisfy that particular dependency.

Both Task foreign keys must include tenant_id and work_plan_id so a dependency cannot cross Tenant or WorkPlan boundaries. Add CHECK predecessor != successor and UNIQUE over the directed edge.

Before inserting or changing an edge, lock the parent WorkPlan row and run a recursive reachability query. Reject the edge if the successor can already reach the predecessor. The transaction must serialize graph edits for one WorkPlan. A deferred constraint trigger may repeat the acyclicity check at commit if writes can bypass the domain service. Database tests must prove concurrent edge insertion cannot create a cycle.

Dependency blocking is derived, not a persisted Task status. A dependency is satisfied only when its predecessor is `succeeded`, or when the edge explicitly permits an optional predecessor to be `skipped` and that skip was authorized. A `failed`, `cancelled`, or `indeterminate` predecessor always blocks downstream Tasks. An Indeterminate predecessor remains blocked until its external outcome is reconciled; a new execution is not a substitute for resolution.

### 3.7 Progress model

Keep these concepts separate:

- **Task-derived:** calculated from required Tasks and their configured progress weights.
- **Manual:** the explicit WorkPlan manual_progress value.
- **Hybrid:** exposes both figures and does not silently overwrite either.

Proposed Task-derived formula:

  task_progress = 100 × sum(weight for required Tasks in succeeded state) / sum(weight for required Tasks)

Use progress_weight >= 1, default 1. Only `succeeded` contributes to Task-derived completion. `skipped` remains a separately visible outcome and never becomes `succeeded`; an authorized waiver may permit a later completion exception but does not rewrite the Task result. Running, failed, skipped, cancelled, and Indeterminate Tasks do not contribute to the numerator. If there are no required Tasks, Task-derived progress is null rather than an invented 0 or 100. Optional Tasks remain visible but do not silently change required-work progress.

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
| verification | completed | Required verification Tasks pass, every linked Maintenance is terminal (`completed`, `cancelled`, or `missed`), no Task Job is running or Indeterminate, completion result is recorded. |
| verification | suspended / failed / cancelled | Same explicit reason and safety handling as in_progress. |
| suspended | in_progress | Blockers resolved; every Indeterminate Job resolved; actor has resume permission; record resume event and actual continuation. |
| suspended | failed / cancelled | Explicit close-out with reason. Do not implicitly release protection. |
| failed | planned | Explicit reopen/re-plan action. Update Task assignments/schedule as needed and increment version. A new start command is required. |
| cancelled | — | Terminal. Create a new WorkPlan if the work is needed again; do not rewrite cancellation history. |
| completed | — | Terminal. Corrections are new audited events or a linked follow-up WorkPlan. |

For Phase 3.2-A, an **executable Task** for the Planned-to-In Progress guard means a Pending Manual Task whose dependency edges are all satisfied. A Pending Task blocked by an unfinished dependency does not qualify. Automated Tasks may be recorded, but they are not executable until the Job adapter and its Protection boundary are implemented. Verification Tasks are executable only after the WorkPlan has entered the Verification state. If no executable Task exists, the start command requires a non-empty work-start reason. The reason is stored in the `start` WorkPlan event metadata and the corresponding Audit Event.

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
- every linked Maintenance is terminal (`completed`, `cancelled`, or `missed`);
- no linked Job is running, retry_waiting, or Indeterminate;
- a result summary is recorded;
- an explicit close-out decision exists for every WorkPlan-owned Protection Request. The normal completed path may release those Requests in the same transaction as the explicit close-out command, but a status assignment by itself never releases Protection. Any unresolved work or retained Request prevents ordinary completion.

A skipped required Task requires an explicit completion exception. Completion with exceptions records the Task IDs, reason, actor, and, where the Policy requires it, a separate approver. Use an explicit action such as workplans:complete_override and the existing default-deny Policy engine; do not add a fixed “WorkPlan Approver” role. If the exception is not authorized, completion is rejected.

A Task Job with an uncertain external outcome must not be treated as failed or complete. Resolve the Job through the Phase 3.1 Indeterminate resolution contract first.

### 4.5 Failed, Suspended, and Cancelled Protection handling

A WorkPlan state transition is not a Protection release command.

- `suspended` and `failed` retain all active WorkPlan-owned Requests. They also retain any independently owned Maintenance Requests.
- `cancelled` does not activate, release, revoke, or delete any Protection Request. Pending WorkPlan Requests remain pending until explicitly closed; active Requests remain effective until their own close-out.
- A cancellation command must first request cancellation of running Task work. It cannot mark a Task cancelled while its external result is unknown. A running Job must reach a known terminal outcome; an Indeterminate Job must be resolved through the Job resolution contract before the WorkPlan can become terminally cancelled.
- WorkPlan cancellation does not implicitly cancel or end a linked Maintenance. Scheduled / confirmation-pending Maintenance remains a reservation until an explicit Maintenance cancel / missed decision. Active / interrupted Maintenance remains independently active and keeps its own Protection.
- WorkPlan completion may release only WorkPlan-owned Requests, and only as part of an explicit, audited completion close-out after all completion guards pass. It never releases Maintenance-owned or manual Requests.
- A separate manual Request or another WorkPlan Request is never released as a side effect of this WorkPlan transition.

A cancelled WorkPlan can therefore retain unresolved Protection. That is intentional: the owner and Request history remain queryable, and an operator must perform explicit close-out. A failed or paused maintenance activity must not lose its guard merely because its parent record changed state.

### 4.5.1 Explicit Protection close-out

Close-out is a separate domain command, not a cascade attached to a state update.

1. List all Requests owned by the WorkPlan, grouped by Resource and status, and all linked Maintenance-owned Requests separately.
2. Require the caller to have the existing default-deny Policy action for WorkPlan close-out and the relevant Resource-scoped Protection release action. Record a non-empty reason and actor.
3. Require every Task / Job to be known terminal. Resolve Indeterminate outcomes first; do not infer success or non-application from timeout.
4. Require each linked Maintenance to be terminal before the WorkPlan can be considered fully closed. A Scheduled or Confirmation Pending record needs an explicit cancel / missed decision. An Active or Interrupted record needs its own explicit end / cancel decision and must release only its Maintenance-owned Requests through that Maintenance lifecycle.
5. For each WorkPlan-owned Request, explicitly choose release or retain. Release updates only that Request's release fields and status. Retain appends a decision but leaves the Request unresolved and effective (where active), visible with its owner, Resource, reason, age, and next action. A later close-out may review a retained Request again and release it. An already expired Request keeps its immutable expiry status; an explicit release decision records that its owner has completed close-out.
6. Append every close-out decision as immutable history and record Audit in the same transaction. Only a release decision resolves the Request for WorkPlan completion. Never delete the Request or its Owner Registry row.

A WorkPlan may be `cancelled` while close-out remains pending, but it cannot be physically deleted or treated as fully closed while unresolved child Maintenance / Task / Protection work remains. A retained Request is not silently transferred to another owner; any future transfer requires an explicit typed owner transition and Audit event.

### 4.6 API and database transition enforcement

The application service owns the transition matrix. It locks the WorkPlan row with SELECT FOR UPDATE, checks the current state and version, validates all guards, applies all related row changes, and appends history/audit/outbox in one transaction.

The schema adds CHECK constraints for valid states and timestamps, composite Tenant FKs, and immutable transition history. State changes must use a single transition service; ordinary PATCH endpoints may edit draft fields but cannot update status directly. Use a version column and conditional update to return 409 on stale writes. Critical invariants such as terminal-state immutability and immutable actual start/completion timestamps should also be protected by database triggers so direct SQL cannot bypass them.

## 5. Task lifecycle and execution boundary

### 5.1 Task lifecycle

Proposed persisted states:

- `pending` — not started or waiting for dependencies.
- `running` — a Manual Task is being performed or an Automated Task has an active Job.
- `succeeded` — work/result is known and confirmed.
- `failed` — known unsuccessful result.
- `skipped` — intentionally omitted as unnecessary / not applicable, with reason and authorization.
- `cancelled` — work was stopped or abandoned; it is not a waiver and does not satisfy dependencies.
- `indeterminate` — an external effect may have happened, but its result is unknown.

Blocked is derived from dependency edges; do not collapse it into `failed` or `skipped`.

**Skipped and dependency rules:**

- An optional Task may be skipped by an authorized actor with `workplans:task_skip` and a non-empty reason. It satisfies a downstream edge only when that edge explicitly has `allow_skipped_predecessor=true`; the default is false.
- A required Task cannot be skipped as an ordinary completion. It requires `workplans:task_skip_required`, a reason, and approval by a second, distinct Principal who independently has the corresponding Policy permission. This records a waiver request, not a successful Task.
- A Verification Task cannot be skipped to satisfy a verification gate. If verification is no longer applicable, the Verification Task must be withdrawn before execution through an explicit, audited plan amendment; after work begins, the only alternative is a separately authorized WorkPlan completion exception, not a Task status rewrite.
- A `failed`, `cancelled`, or `indeterminate` predecessor never satisfies a dependency. A downstream Task remains blocked until a failed Task is explicitly re-executed and succeeds, a cancelled Task is replaced / re-planned with updated edges, or an Indeterminate result is reconciled to a known outcome.
- `skipped` and `cancelled` are distinct: skipped says “intentionally not required”; cancelled says “the planned work was stopped” and carries cancellation context. Neither is equivalent to succeeded.
- A required skipped Task still prevents normal WorkPlan completion. Completion requires the separately authorized completion-exception path and retains the original skipped result in history.

The Task row represents its current business state, not an execution log. Persist an append-only `work_plan_task_attempts` (or equivalent immutable execution history) row for every start / re-run, including execution number, actor / assignee, start / finish times, state, result, evidence references, and any linked Job / Operation identifiers. A retry creates a new attempt; it never overwrites the earlier result or evidence. Task status is a projection of the latest accepted attempt plus any explicit skip / cancel decision.

Manual Tasks are completed by an authorized action that records result/evidence and actor/time. Verification Tasks require their configured verification confirmation and cannot be silently waived. Task lifecycle and dependency mutations lock the parent WorkPlan and serialize graph edits for that WorkPlan.

For Phase 3.2-A, an Automated Task is persisted as `pending` with `execution_available=false` in the API representation. Its `start` command returns a conflict explaining that no approved executor is installed. It must not create an Attempt, become `running`, or invoke a local queue. A required Automated Task therefore prevents ordinary WorkPlan completion until a later Job adapter can execute it.

Manual and Verification Tasks use one Attempt table. Starting either creates the next monotonically numbered Attempt and moves the Task to `running`. An Attempt is inserted once as `running` and may be closed exactly once with a terminal outcome; its identity, actor, start time, and terminal result are immutable after closure. A database trigger rejects deletion or mutation of a terminal Attempt. Re-execution creates a new Attempt and never edits earlier results.

Manual Task re-opening is explicit. An authorized `workplans:task_reopen` command with a reason may move a previously `succeeded` Task back to `pending` only while its WorkPlan is not `completed` or `cancelled`. The previous successful Attempt and Evidence remain intact. Dependents whose predecessor is reopened become derived-blocked until that predecessor succeeds again. Failed or cancelled Tasks may be started again through a new Attempt after an explicit restart decision. An Indeterminate Attempt must first be resolved to a known outcome; a confirmed non-application may return the Task to `pending` for a deliberate new Attempt. A WorkPlan that is already completed or cancelled is immutable; follow-up work uses a new WorkPlan.

An authorized manual completion may explicitly record `indeterminate` when the actor cannot establish whether the real-world action took effect. That Attempt remains Indeterminate and blocks dependents and WorkPlan close-out. A separate `workplans:task_resolve` command records the resolver, reason, and confirmed outcome (`succeeded`, `failed`, or `not_applied`) as a new immutable resolution record. It never rewrites the Attempt. `not_applied` returns the Task to `pending` only after the resolution is committed; it does not silently start another Attempt. Automated Indeterminate outcomes remain owned by the future Job integration.

Evidence in Phase 3.2-A is reference-only. Each Evidence record belongs to one Attempt and is append-only. Supported references are a same-Tenant `operation_runs` record or a validated external HTTPS URI with a bounded label. The API never fetches an external URI and never accepts local filesystem paths or uploaded bytes. Reading Evidence requires `workplans:read`; an Operation Run's result remains subject to the existing Operations read authorization. Attachment storage, richer external evidence providers, and configurable retention are later extensions. Normal lifecycle operations do not delete Attempts or Evidence; they are retained with WorkPlan history. A tenant retention / legal-erasure policy must be designed separately before physical erasure is enabled.

### 5.1.1 Skip approval and Completion Exception contract

- An Optional non-Verification Task can be skipped immediately by a Principal granted `workplans:task_skip`, with a non-empty reason. It is recorded as `skipped`, never `succeeded`.
- A Required Task skip is a two-step waiver. A Principal granted `workplans:task_skip_required` creates a pending skip request with a reason. A different Principal, independently granted `workplans:task_skip_required_approve`, approves or rejects it. The database enforces `requested_by_principal_id <> decided_by_principal_id`. Approval changes the Task to `skipped`; it does not make it complete.
- Verification Tasks cannot be skipped, including through the required-skip path. If verification is no longer applicable, a not-yet-started plan amendment must withdraw the Task with history; after work starts, the Verification Task remains a completion gate.
- Only an Optional skipped predecessor may satisfy a dependency edge, and only when that edge has `allow_skipped_predecessor=true`. A Required skipped Task never satisfies a dependency. `failed`, `cancelled`, and `indeterminate` never satisfy an edge.
- A Required skipped Task still blocks ordinary WorkPlan completion. A separate `workplans:complete_override` command must create an immutable Completion Exception identifying each waived Task and recording actor, reason, and time. The Task remains `skipped`; no exception rewrites it to `succeeded`. Completion Exception cannot waive a Verification Task, a running / Indeterminate Attempt, a non-terminal Maintenance record, or unresolved Protection close-out.
- Skip requests, decisions, Completion Exceptions, and resulting Task / WorkPlan state changes each append Domain History and Audit records in the same transaction. A required skip approval is not a global role; both principals need the corresponding default-deny Policy grants.

### 5.2 Automated Tasks and Job linkage

Automated Task does not execute code itself. It references a Task kind and a validated payload accepted by a registered handler.

In Phase 3.2-D, use a WorkPlan Job adapter that:

1. verifies the current WorkPlan / Task / Tenant / target mapping and the actor's permission;
2. creates or reuses the stable tenant-scoped Job idempotency key for that Task execution;
3. links the Job to the Task in a typed work_plan_task_jobs table;
4. registers only explicit, reviewed handler kinds with a JobRetrySafety declaration;
5. records the Job result back into the Task using an idempotent Outbox consumer;
6. leaves uncertain external outcomes Indeterminate and prevents dependent Task execution.

The Task-to-Job junction includes tenant_id, task_id, job_id, execution_number, requested_by_principal_id, and created_at, with same-Tenant FKs to Task, Job, and Principal. A unique key prevents duplicate linkage for one execution number. Job retry attempts remain inside the single Job record; a deliberately new execution after a known terminal failure receives a new linked Job row.

The Job is the source of truth for Attempt, retry, cancellation, lease, external-start, and Indeterminate lifecycle. Task is the source of truth for work checklist, assignee, dependency, and business result. The junction is the association between them.

### 5.3 PR #6 dependency boundary

Before Phase 3.2-D Job integration:

- WorkPlan, Manual Task, Maintenance, progress, conflicts, and Protection design can be implemented without Job tables.
- Automated Task records may be saved as planned, but cannot be executed.
- No local retry loop, ad hoc worker table, or weaker in-process queue may be introduced as a substitute.
- Do not reference the jobs table in the initial Phase 3.2 migration.

With the PR #6 foundation now merged:

- Add the Task-to-Job FK/junction in a later migration.
- Use enqueue_job_in when the Task and Job creation must commit atomically.
- Use the frozen retry-safety declaration for every handler kind.
- For Resource-targeted WorkPlan Jobs, call `begin_external_operation_for_resources` before the first external side effect; the generic `begin_external_operation` path rejects those Jobs.
- Revalidate Tenant, Resource, policy, target identity, and Job lease before each consequential phase.
- Use record_outbox_consumption in the same transaction as Task projection updates.

### 5.4 Required Job / Protection atomicity gap

The merged PR #6 `begin_external_operation` validates and fences a Job lease and persists the external-start marker in its Job transaction, but it did not atomically coordinate target Resource locking and Effective Protection evaluation. Phase 3.2-D closes this gap with `begin_external_operation_for_resources`; the implementation and current lock semantics are recorded in Section 14.3.

A future handler must not perform a separate Protection preflight followed by `begin_external_operation`. Another owner could add or activate a Protection Request between those operations.

Before any mutation-capable Automated Task is enabled, provide a transaction-aware boundary (for example, `begin_external_operation_for_resources(resource_ids, action)`) that, in one PostgreSQL transaction:

1. locks the applicable WorkPlan / Task rows and any Operation Plan row in the global order defined in Section 7.6;
2. validates the Job owner UUID, generation, Attempt identity, and unexpired lease using PostgreSQL time;
3. locks every target Resource row in ascending UUID order;
4. queries the authoritative Effective Protection projection after those locks are acquired and denies a prohibited action;
5. checks / acquires the distinct Operations Resource lock for a mutation operation (or executes through the existing Operations Apply lock path); a Job Lease is not a substitute for this lock;
6. writes the durable external-start marker and the relevant Operation Run / Resource-lock records before commit.

Only after commit may the handler call an external API or Adapter. The external call must not occur inside the DB transaction. After the call, persist its result through a separately fenced transaction; uncertain external outcomes become Indeterminate. A read-only Job may follow its own read authorization path, but it cannot declare a mutation safe by merely holding a Job Lease.

The atomic transaction is implemented in Phase 3.2-D; it is not a feature provided by the merged PR #6 foundation. No local queue, in-memory mutex, or separate “Protection check then mark” sequence is an acceptable substitute.

### 5.5 Task retry, cancellation, and evidence

- Automatic retry and backoff belong to Job Attempts.
- A known Job failure can be followed by a new Task execution only through an explicit retry/restart action with reason and a new Job link.
- An Indeterminate Job must be resolved using the Job resolution history. Do not create another Job until the prior effect is confirmed absent or a human explicitly authorizes replay with the duplicate-side-effect risk acknowledgement.
- Task cancellation requests Job cancellation. A running cancellation is cooperative and cannot claim to undo an external side effect. The Task remains `running` / cancellation-pending until the Job reports a known terminal result.
- Manual Task cancellation records whether work had started and the known result. Unknown results become Indeterminate.
- An Indeterminate Job blocks Task dependents and WorkPlan close-out until it is resolved. Confirmed success projects to succeeded; confirmed non-application may permit a new execution after an explicit restart decision; unresolved or risk-acknowledged replay does not erase prior attempts.
- Completion confirmation, work notes, and evidence references are immutable history entries or append-only events; do not rewrite previous evidence.

The merged PR #6 foundation owns migrations `0016` and `0017`. Phase 3.2-A WorkPlan Core uses migration `0018` without a Task-to-Job FK. Phase 3.2-B Protection Multi-owner Registry uses migration `0019`. The WorkPlan Core persists Domain History and Audit in the same transaction; Task-to-Job projection and any WorkPlan-specific Outbox consumers remain Phase 3.2-D work.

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

If the responsible assignee changes after confirmation but before activation, invalidate the pending confirmation and require the new responsible assignee to confirm. Active Maintenance responsibility changes use an explicit handover protocol. The actor who proposes the change must have the existing assignment-management / `maintenance:handover` Policy permission scoped to the WorkPlan or Resource; the old responsible person's consent is not a substitute for Policy authorization. The newly designated responsible Principal must accept the handover explicitly before becoming the current responsible person. Until acceptance, the old responsible assignment remains authoritative (or, if disabled, the Maintenance is flagged as requiring emergency handover and no replacement is implied).

Record an immutable handover event with: Maintenance and WorkPlan IDs; Resource ID; previous and proposed responsible Principal IDs; proposer and Policy decision; reason; requested / approved / accepted timestamps; accepting Principal; assignment snapshot; whether the emergency path was used; and the effective timestamp. Reassignment must not rewrite the original start confirmer or earlier handover events.

During a pending handover, the current responsible person may end Maintenance. Another Principal may also end it when independently authorized by the existing `maintenance:end` Policy action; the proposed but not-yet-accepting person gains no authority from the pending handover. WorkPlan completion or close-out is blocked while Maintenance is Active / Interrupted with a pending handover.

If the previous responsible Principal is disabled or removed, do not silently assign a replacement. An already Policy-authorized Principal may initiate an emergency handover with a mandatory reason; the new responsible person must still accept. If no one can accept, any Principal with Resource-scoped `maintenance:end` may explicitly end / cancel the Maintenance with a reason and Audit event. This provides a safe escape path without adding a global administrator role. No handover event releases Protection.

Maintenance may end before its WorkPlan completes. This is expected when the maintenance window closes but follow-up Tasks or verification continue. WorkPlan completion requires all linked Maintenance records to be terminal (`completed`, `cancelled`, or `missed`) and all handover requests resolved.

### 6.4.1 Active Maintenance handover

Use a dedicated `maintenance_handover_events` history (or an equivalent append-only domain event) and a current pending-handover projection. Do not overwrite prior responsibility values. The handover initiator requires the existing assignment-management / `maintenance:handover` Policy authorization; the new responsible assignee must accept with an explicit command. The transition is effective only on acceptance.

While acceptance is pending, the current responsible person remains accountable and may end Maintenance. Any other actor needs the ordinary Resource-scoped `maintenance:end` grant. If the current person is disabled, use an emergency handover (authorized actor + reason + new-person acceptance) or let another `maintenance:end`-authorized Principal close Maintenance with an explicit reason. WorkPlan completion / close-out cannot proceed while an Active / Interrupted Maintenance has a pending handover.

Handover history must include old/new Principal IDs, initiator, authorizing Policy action, request / acceptance times, accepted-by Principal, reason, Resource / WorkPlan / Maintenance IDs, assignment snapshot, emergency flag, and effective time.

This is the Proposed Phase 3.2-C contract. A pending handover never changes the current responsible assignment or Protection owner. Acceptance by the proposed responsible Principal is the only event that makes the handover effective. If the former Principal is disabled, the emergency path still requires acceptance; a separately Policy-authorized `maintenance:end` action remains available to close the Maintenance safely. Phase 3.2-A creates no Maintenance or handover tables.

### 6.5 Emergency immediate start

Provide a dedicated immediate-start command. It must not be represented as an ordinary scheduled confirmation.

Require:
- maintenance:start_immediately Policy permission scoped to the Resource;
- a non-empty reason;
- explicit actor and current time;
- validation that the Resource belongs to the same Tenant;
- the same Resource row lock and Resource Execution Ownership Registry check as ordinary Protection creation;
- atomic activation of Maintenance and its Maintenance-owned Protection Requests;
- Audit Event and Outbox event in the same transaction.

This path must not bypass any Resource Execution Ownership row, including an expired or Indeterminate owner. If another execution owns the Resource, immediate Maintenance start fails with a conflict and can be retried after the owner is reconciled.

## 7. Protection Request and Effective Protection

### 7.1 Protection Request model

Protection Request is an independently owned request for a Resource. Multiple active Requests may coexist on one Resource.

The implemented `protection_requests` fields are:

- id, tenant_id, resource_id;
- protection_owner_id;
- protection_kind and policy_key / policy_version;
- immutable policy_snapshot describing protected actions;
- reason and bounded details;
- created_by_principal_id, created_at;
- activated_by_principal_id, activated_at;
- effective_from, expires_at;
- status: pending_activation, active, released, expired, or revoked;
- released_by_principal_id, released_at, release_kind, release_reason;
- updated_at and version.

Use a composite (tenant_id, resource_id) FK to resources and composite Tenant FKs for Principal references. Requests are retained after release for accountability. Expiry makes a request ineffective as soon as expires_at <= PostgreSQL `clock_timestamp()`; a background sweeper may append the expiry event and update status, but Apply must not depend on the sweeper running.

WorkPlan-owned Requests created while a WorkPlan is Draft / Planned default to `pending_activation` and are not effective until an explicit, authorized activation command. WorkPlan state changes do not activate them. A WorkPlan-level API may create the pending Request and a separate owner-scoped activation command makes it effective; the activation command is serialized through the Resource row lock. Maintenance-owned Requests for Scheduled / Confirmation Pending Maintenance also remain pending and become active only in the confirmed Maintenance-start transaction. Active Maintenance Requests remain active while Interrupted; only explicit Maintenance completion / cancellation close-out releases them. Manual Requests retain their independent API lifecycle.

### 7.2 Owner identity, cardinality, and relational constraints

Use one `protection_request_owners` row for each `protection_requests` row. The Owner Registry row is a typed owner-reference for that single Request; it is not a reusable row representing an entire WorkPlan. Therefore:

- `protection_requests.protection_owner_id` is NOT NULL and has a same-Tenant composite FK to `protection_request_owners(tenant_id,id)`.
- Add `UNIQUE (tenant_id, protection_owner_id)` on `protection_requests`. Together with the Owner Registry primary/unique key, this enforces at most one Request per Owner Registry row (1:1).
- Every Owner Registry row must have exactly one Request, and every Request must have one Owner Registry row. Use DEFERRABLE INITIALLY DEFERRED constraint triggers on both tables for INSERT / UPDATE / DELETE. At commit, if one side exists the counterpart must exist; both sides may be absent only in a separately authorized retention / legal-erasure transaction. The non-null Request FK prevents a Request without an Owner Registry reference during normal operation. A periodic invariant query can additionally report any orphan Owner row during migration / health checks.
- Do not physically delete either row in normal lifecycle operations. Release, expiry, revocation, and archive are status / timestamp changes. The Request FK uses ON DELETE RESTRICT. If retention policy ever permits physical deletion, delete the Request and then its Owner Registry row in one dedicated reviewed transaction; the deferred parity triggers must reject deletion of only one side. Never cascade.
- A single WorkPlan or Maintenance that protects several Resources has several Owner Registry rows—one per Resource Request—and each row points to the same WorkPlan / Maintenance ID. Do not create one Registry row per WorkPlan and attach multiple Resource Requests to it.
- A manual source may be shared as the logical source for several manual Requests, but it still has one distinct Owner Registry row per Request. The manual source is not itself the 1:1 Request registry.

The reciprocal existence invariant is fixed as a database invariant: both tables carry a non-null, unique, same-Tenant composite FK to the other (`protection_requests.protection_owner_id` and `protection_request_owners.protection_request_id`), and both FKs are `DEFERRABLE INITIALLY DEFERRED`. A deferred constraint trigger on each table additionally validates reciprocal identity and Request / Owner Resource parity at commit. This allows the pair to be inserted in either order in one transaction while rejecting a half-pair at commit. The two unique constraints enforce one-to-one cardinality in both directions. This is the chosen Phase 3.2-B schema contract; the exact trigger SQL is implemented and tested in that slice.

The Owner Registry root set is closed to `work_plan`, `maintenance`, and `manual`. A manual source is a durable grouping root and may be referenced by several distinct manual Owner Registry rows. The current API creates one source per manual Request; the schema permits explicit source grouping. A legacy backfill creates one source per legacy row because no broader ownership relationship can be proven from the old schema. The old `human_work` / `maintenance` kind is not proof of a WorkPlan or Maintenance owner. Additional owner kinds require a Core migration and new typed FK / CHECK branch.

Normal lifecycle operations never physically delete Owner Registry or Request records. WorkPlan archive, Principal disablement, release, expiry, and revocation do not cascade-delete them. The system has no default hard-delete retention period. A future tenant retention / legal-erasure process must export or otherwise preserve required audit evidence, confirm there are no active Requests or unresolved owner obligations, and delete the reciprocal pair in one separately authorized transaction. A deferred parity trigger rejects deletion of only one side. The existing Audit Event remains append-only.

The implemented `protection_request_owners` fields are:

- `tenant_id NOT NULL, id, protection_request_id NOT NULL, owner_kind TEXT NOT NULL`;
- nullable `work_plan_id, maintenance_owner_root_id, manual_protection_source_id`;
- `created_at`.

The Owner Registry primary key is `(tenant_id,id)`; `protection_request_id` is unique and uses a same-Tenant FK to `protection_requests(tenant_id,id)`. `owner_kind` and `tenant_id` are NOT NULL so a SQL CHECK cannot pass through UNKNOWN when the discriminator is absent. All parent tables expose a unique `(tenant_id,id)` key for the composite references. The Request's `protection_owner_id` is also unique and references the Owner Registry, so cardinality is enforced in both directions.

Use a DB CHECK that couples the discriminator and the one populated FK, for example:

```sql
CHECK (
  (owner_kind = 'work_plan'
    AND work_plan_id IS NOT NULL
    AND maintenance_id IS NULL
    AND manual_protection_source_id IS NULL)
  OR
  (owner_kind = 'maintenance'
    AND work_plan_id IS NULL
    AND maintenance_owner_root_id IS NOT NULL
    AND manual_protection_source_id IS NULL)
  OR
  (owner_kind = 'manual'
    AND work_plan_id IS NULL
    AND maintenance_id IS NULL
    AND manual_protection_source_id IS NOT NULL)
)
```

The FK columns each use a composite same-Tenant FK, for example `(tenant_id, work_plan_id) REFERENCES work_plans(tenant_id,id) ON DELETE RESTRICT`; do the equivalent for the Maintenance identity anchor and the manual source. Phase 3.2-B creates only `maintenance_owner_roots` (Tenant, UUID, creator, created_at) as the stable FK target. Phase 3.2-C Maintenance records must adopt the same `(tenant_id,id)` identity; the anchor contains no schedule or Maintenance lifecycle state. Also require the parent IDs to be unique on `(tenant_id,id)` so PostgreSQL can enforce the composite FKs. This prevents cross-Tenant references even when UUIDs are known.

The Owner Registry row must be created together with its Request in one transaction. Owner kind is a closed Core discriminator for the implemented kinds (`work_plan`, `maintenance`, `manual`); adding Incident, Automation, or Plugin ownership requires a reviewed migration adding a typed FK and CHECK branch. Never accept a free `owner_type + owner_id` pair, and never allow Plugins to invent owner kinds at runtime.

`manual_protection_sources` is a durable typed root for the existing independent manual Protection API. It records Tenant, creator, reason, created_at, and optional close-out. One manual source may group multiple Resource Requests, but each Request receives its own Owner Registry row.

### 7.3 Effective Protection aggregation

Effective Protection is a Resource-level projection over current active Requests. It is not stored as the authoritative state of any one owner.

For Resource R and action A:

- Consider requests with the same Tenant and Resource, status=active, effective_from <= PostgreSQL `clock_timestamp()`, and no expiry or expires_at > PostgreSQL `clock_timestamp()`.
- If any applicable Request denies A, Effective Protection denies A.
- Otherwise, if one or more Requests warn on A, Effective Protection warns on A.
- Otherwise A is allowed by Protection.
- A permissive Request can never override a denial from another Request.
- Different actions are aggregated independently.

The Request stores a versioned policy snapshot so historical interpretation does not change when a built-in policy template is updated. The initial snapshot is generated by Core when the Request is created and is immutable. New built-in snapshots contain every action supported by that Core version. The database accepts older snapshots that contain only a subset of the closed action vocabulary; any action absent from a snapshot is denied. A pending Request whose policy template version has become stale cannot be activated; the owner must explicitly create a replacement Request with the current template. Custom policies remain Proposed and must be validated against a closed action vocabulary.

The implemented closed action vocabulary uses the existing `namespace:verb` syntax: `discovery:read`, `discovery:ingest`, `devices:backup`, `devices:verify`, `devices:config`, `monitoring:read`, `monitoring:health_check`, `drift:detect`, `desired_state:update`, `operations:plan`, `operations:preview`, `operations:approve`, `operations:apply`, `operations:verify`, `operations:rollback`, `operations:manual_change`, `operations:auto_repair`, `jobs:execute`, and `operations:protect`. The built-in snapshot is versioned (initial key `protection.default`, version `1`) and new version-1 snapshots store all 19 actions with `allow`, `warn`, or `deny`. The database accepts a subset for forward compatibility; an action absent from any snapshot is denied, including when no Request currently contributes. Unknown action keys and effects are rejected. A future Custom Policy may only select from the Core action catalogue and these three effects; it cannot execute expressions or user code.

At minimum, Protection actions include Discovery, Observation, Snapshot, Monitoring, HealthCheck, DesiredStateUpdate, DriftDetection, PlanCreate, Preview, Approval, Apply, Rollback, Verify, ManualChange, AutoRepair, and JobExecute.

### 7.4 Implemented initial action matrix

The built-in `protection.default` version `1` snapshot is generated by Core and stored immutably on every new Request. New snapshots contain all 19 supported action keys. Database constraints permit older snapshots to omit keys, while rejecting unknown keys and unsupported effects; the evaluator denies an action absent from a snapshot.

| Action | Implemented effect | Meaning |
|---|---|---|
| `discovery:read`, `discovery:ingest` | Allow | Authorized inventory reads and ingestion continue. |
| `devices:backup`, `devices:verify` | Allow | Read / verify collection remains available. |
| `monitoring:read`, `monitoring:health_check` | Allow | Monitoring continues. |
| `drift:detect` | Allow | Detect and report drift without remediation. |
| `desired_state:update` | Warn | Declared intent may change; a later Apply remains blocked. |
| `devices:config` | Deny | Direct device configuration is blocked. |
| `operations:plan`, `operations:preview` | Deny | Plan creation and Preview are rejected while protected. |
| `operations:approve` | Allow | Approval records intent only; Apply rechecks. |
| `operations:apply`, `operations:verify`, `operations:rollback` | Deny | Run creation is blocked by the same final Resource-locked evaluator. |
| `operations:manual_change`, `operations:auto_repair`, `jobs:execute` | Deny | Mutation-capable paths do not bypass Protection. |
| `operations:protect` | Allow | A separate Request may be created or managed under its owner lifecycle. |

This matrix does not authorize an operation merely because an operator has a WorkPlan. Policy and Operations approval checks remain independent.

The effective action decision is computed by one shared evaluator used by the effective-decision API and Operations guards: `deny` wins over `warn`, which wins over `allow`; any one active Request may restrict an action, and no Request can grant an exception to another owner's denial. The implemented evaluator also returns each contributing Request ID, Owner Registry ID, owner kind / ID, protection kind, reason, and individual effect. Missing or unrecognized action entries fail closed. The display surface may explain the reason and owner contributing to the decision, but Apply must call the same evaluator after acquiring the Resource row lock and must not trust a cached display result.

### 7.5 Request expiry, release, deletion, and cache

- An expired Request is immediately excluded from Effective Protection using database time.
- The expiry worker runs in every Core instance using PostgreSQL time. It locks business-owner roots before Resource rows, transitions due Requests, closes a Manual Source only after all of its pending / effective Requests are finished, and writes Audit plus WorkPlan history in the same transaction.
- Manual release is owner-scoped. A generic Protection endpoint may release independent manual requests; it cannot release a WorkPlan- or Maintenance-owned request behind its owner lifecycle.
- WorkPlan completion releases only Requests whose Owner Registry row references that WorkPlan.
- Maintenance completion releases only Requests owned by that Maintenance.
- Archiving a WorkPlan or deleting a Principal does not cascade-delete Requests or history. Use RESTRICT and explicit close-out.
- Do not cache Effective Protection in the first implementation. A view or indexed aggregate query is sufficient until measurements show a performance issue.
- If a cache is introduced later, it is advisory for UI only. Apply and any external side effect must read the latest active Requests under the Resource transaction lock.
- Never use a stale cache to authorize Apply.

### 7.6 Concurrency and transaction boundary

Implemented in Phase 3.2-B: every mutation that can change Effective Protection and every mutation-capable Operations Run must serialize through the same PostgreSQL Resource row lock. The Resource row lock is the common serialization gate; it is distinct from the persisted Operations Resource lease / lock record. The Phase 2 implementation was inspected at `src/operations/mod.rs` and `migrations/0010_operations.sql` on main (`a1a62e4976e43a61443d49176ae58d8253744c45`).

Use PostgreSQL `READ COMMITTED` for this protocol. Acquire all applicable row locks first, then issue a separate statement to read current Requests / Effective Protection so the query receives a fresh statement snapshot after any lock wait. Use PostgreSQL `clock_timestamp()` for effective / expiry decisions after lock acquisition; do not rely on a transaction-start timestamp that may have become stale while waiting.

For one or many Resources, lock each `resources` row with `SELECT ... FOR UPDATE` in ascending UUID order. Phase 2's `validate_create_plan` sorts and deduplicates Resource UUIDs, and the execution path passes the resulting ordered target set to `lock_resources`, which acquires row locks one at a time. Never acquire a subset and later request an earlier UUID. The full target set must be validated and locked before creating an Operation Run or external-start marker.

The required flow for a Protection mutation is:

1. Lock its business owner roots first (WorkPlan, then linked Maintenance, then Task / dependency rows when applicable), in stable UUID order.
2. Lock all affected Resource rows in ascending UUID order.
3. Lock / insert the typed Owner Registry rows and then the Request rows in stable UUID order. For a new Request, create Owner Registry and Request in the same transaction.
4. Check for any `resource_execution_ownerships` row for the Resource, including expired and Indeterminate owners. An existing execution owner blocks conflicting Protection start / resume; expiry alone never releases it. Validate owner scope / status / expiry and Policy, then mutate only the selected Request.
5. Append domain history, Audit, and Outbox in the same transaction; commit.

Plan creation now locks its target Resources and calls the shared evaluator for `operations:plan`. Preview performs an early check for feedback and a fresh check before saving its result; the final Run guard remains authoritative if state changes after Preview. Approval evaluates `operations:approve` while holding its target Resource locks. Apply, Verify, and Rollback check the phase-specific action before and after acquiring all target Resource locks, then insert the Operation Run and persisted Resource locks in the same transaction. Apply, Verify, and Rollback are authoritative and must:

1. Lock the Operation Plan row(s) in ascending UUID order.
2. Revalidate Plan status, digest, approval, and other current preconditions.
3. Perform the early Protection query if desired, then lock all target Resource rows in ascending UUID order.
4. Issue a separate Protection query after the Resource locks are acquired. Under PostgreSQL's default `READ COMMITTED` isolation this statement receives a fresh snapshot after any lock wait. Apply must deny if any target is denied.
5. Create the Operation Run and its `resource_execution_ownerships` rows in that same transaction. The Registry primary key enforces one owner per Tenant / Resource across Jobs and Operations. If any Resource owner cannot be acquired, roll back the entire transaction.
6. Commit before invoking any Adapter or external API. The persisted lock / lease prevents a Protection creator from starting while the operation is executing.

Task-backed mutation Jobs lock WorkPlan -> Task -> Operation Plan (if used) -> Job / Attempt lease rows -> all target Resources -> Protection projection -> Resource Execution Ownership -> Operation Run. Validate Job owner UUID, Generation, Attempt identity, and unexpired lease; then evaluate Effective Protection and write `external_started_at` in the same transaction. The Job Lease proves which Worker may advance the Job; the Registry serializes infrastructure changes. Neither substitutes for the other. A mutation-capable Task must use the Operations execution path or an equivalent shared Resource owner; a Job Lease alone is insufficient.

**Global row-lock order for future cross-domain transactions** (omit categories not involved; sort IDs within each category):

1. WorkPlan rows.
2. Maintenance rows.
3. Task and Task dependency / attempt rows.
4. Operations Plan rows.
5. Job and Job Attempt / lease rows.
6. Resource rows (UUID ascending; all targets in one deterministic set).
7. Protection Owner Registry rows, then Protection Request rows.
8. Operation Run and persisted Operations Resource-lock rows.
9. Append-only domain history, Audit, and Outbox inserts.

The direct Operations paths do not lock WorkPlan / Task rows. A WorkPlan completion / cancellation transaction must not lock an Operations Plan row after it has locked a Resource; it inspects the Resource Execution Ownership Registry while holding the Resource gate. This avoids a reverse Plan / Resource ordering. When a transaction participates in multiple domains, it must acquire earlier categories before later ones and must not acquire an earlier category after a later category.

The Phase 3.2-B Apply vs Protection creation paths are linearized as follows:

- If the Protection transaction obtains the Resource row first, Apply waits. After the Protection commit, Apply obtains the Resource row and reads the newly active Request in a fresh statement snapshot, so Apply is denied.
- If Apply obtains the Resource row first, it evaluates the current Request set and creates the Operation Run / Resource Execution Ownership row before commit. A concurrent Protection create / activation waits; after Apply commits, the Protection transaction sees the Registry owner and fails with a conflict. It cannot create a gap between a preflight check and the external operation.
- Request release / activation and WorkPlan completion use the same Resource gate. WorkPlan completion locks the WorkPlan first; a new WorkPlan-owned Request must also lock that WorkPlan, so a terminal WorkPlan cannot acquire a new Request after close-out. A different owner's Request serializes on the Resource and remains independently effective; releasing it never removes another owner's Request.
- Multi-Resource Operations lock the entire validated set in ascending UUID order and make the decision atomically. If any target is denied or any lock cannot be acquired, no partial Run / external marker is committed.

No external API, Adapter, device call, Chat / Calendar delivery, or other network side effect may occur inside a DB transaction. Commit the Operation Run / Resource lock / external-start marker first, call the external system after commit, then persist outcome in a separately fenced transaction. On uncertain outcome, use Indeterminate rather than blind replay.

The code uses `DatabaseConnection::begin()` and PostgreSQL's default `READ COMMITTED` isolation. The Phase 3.2-D.2-B Apply / Verify / Rollback path performs an early shared-evaluator check, locks the Operation Plan and target Resources, then performs the final action-specific evaluator check before inserting `operation_runs` and `resource_execution_ownerships` in the same transaction. The Adapter call starts only after `start_run` commits. Protection creation / activation / release locks the Resource row before checking the Registry. Plan creation and Approval lock Resources while evaluating; Preview rechecks before it saves. The complete Registry / Recovery contract is recorded in [D.2-B](./phase3-2-d2-b-resource-execution-ownership-recovery.md).

For SQLSTATE `40P01` (deadlock) or `40001` (serialization failure), roll back and retry the entire transaction at most three times with bounded jitter, retaining the same idempotency key. Retry only while no external-start marker or external side effect has been committed. After an external start, do not replay the action as a transaction retry; reconcile through the Job / Operation outcome protocol.

### 7.7 Lock ownership and scheduler safety

- A database Resource row lock is a short transaction-scoped serialization gate. A Resource Execution Ownership row is the durable owner record that remains after the transaction commits while work is in progress. It carries a lease for active owner monitoring and an Indeterminate state that does not expire automatically.
- A Job Lease is a Worker ownership / generation fence. It does not reserve a Resource, make Protection ineffective, or replace the Resource Execution Ownership row.
- A WorkPlan / Maintenance / Protection transition must check the Resource Execution Ownership Registry after locking the Resource. Apply must check Protection after locking the same Resource. The unique Tenant / Resource key is the shared owner boundary across all Core instances.
- Maintenance resume must verify its own Maintenance-owned Protection Request is still active, effective at PostgreSQL time, and denies `operations:apply`. A deny contributed only by another Protection owner is not evidence that this Maintenance retained its own Protection.
- Multi-Core schedulers use PostgreSQL predicates and row locks (for example, `FOR UPDATE SKIP LOCKED`) plus a unique idempotency key for due transitions / Outbox events. A process-local mutex or one designated scheduler process is not an authority. Duplicate schedulers must converge on one transition and one event.
- The current design does not claim multi-Core HA, distributed fencing outside PostgreSQL, or protection against an external device that ignores operation fencing.

### 7.8 Protection visibility and unresolved close-out

Provide a Tenant-scoped query over all Requests, not merely the Effective Protection summary. It must filter by Resource, owner kind / owner ID, WorkPlan, Maintenance, status, effective flag, expiry, and unresolved-close-out state. Display both active-effective Requests and pending / expired / released history with the owner and release attribution.

At minimum, the API should support an unresolved view containing active Requests owned by cancelled / failed / suspended WorkPlans, Active / Interrupted Maintenance, and pending Maintenance reservations whose parent WorkPlan is cancelled. The query must not merge owners or hide one Request because another Request also protects the same Resource. UI counts are derived from the same data; Apply still uses the authoritative transaction evaluator.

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
- any Resource Execution Ownership row, including Job / Attempt and Operation Run owners, that may delay Maintenance start.

### 8.2 Severity and presentation

Proposed severity:

- info — shared target or informational dependency overlap;
- warning — overlapping Maintenance windows or assignee schedules;
- critical warning — overdue confirmation, active or Indeterminate execution owner, or a protection restriction that will block a planned action.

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

All commands that may be retried by a client should accept an idempotency key or use a versioned compare-and-swap contract. Scheduled Maintenance due processing and Outbox consumer processing must be idempotent. The unique consumer receipt from the merged PR #6 foundation is used by future WorkPlan-specific consumers; a consumer that sees an existing receipt skips its effects.

## 10. Security, authorization, and Audit

### 10.1 Policy boundary

Reuse the existing default-deny Policy engine. The Phase 3.2-B Protection routes use these existing Policy actions:

- `workplans:protection` authorizes WorkPlan-owned Request creation, activation, release, and close-out. The service rechecks it inside the owner / Resource transaction against every WorkPlan target.
- `operations:protect` authorizes Protection changes for each affected Resource. The service rechecks it inside the same transaction after acquiring the Resource row locks.

Phase 3.2-A implements `workplans:read`, `workplans:write`, `workplans:assign`, `workplans:plan`, `workplans:start`, `workplans:suspend`, `workplans:resume`, `workplans:fail`, `workplans:cancel`, `workplans:complete`, `workplans:complete_override`, `workplans:task_start`, `workplans:task_complete`, `workplans:task_verify`, `workplans:task_skip`, `workplans:task_skip_required`, `workplans:task_skip_required_approve`, `workplans:task_reopen`, `workplans:task_resolve`, and `workplans:progress`. Phase 3.2-B adds the `workplans:protection` action use described above. These are Policy action strings, not roles. WorkPlan assignments never grant permissions. Requests derive Tenant / Principal only from `AuthContext`; bodies cannot supply authority-bearing identity fields.

Phase 3.2-C implements the Resource-scoped Maintenance actions `maintenance:read`, `maintenance:schedule`, `maintenance:start`, `maintenance:start_immediately`, `maintenance:handover`, `maintenance:handover_accept`, and `maintenance:end`. Additional command-specific actions cover `maintenance:cancel`, `maintenance:reschedule`, `maintenance:interrupt`, `maintenance:resume`, `maintenance:missed`, `maintenance:participants`, and `maintenance:conflict_acknowledge`. Every creation, activation, and release of a Maintenance-owned Protection Request also requires `operations:protect` for the Resource. These are Policy action strings, not roles. WorkPlan assignments determine workflow responsibility but never grant permissions by themselves. `operations:protection_release` and a separately reviewed `operations:protection_override` remain future Policy decisions; the current manual Protection API uses `operations:protect` and does not provide an override path.

**Phase 3.2-A multi-Resource authorization contract:** a WorkPlan action on a WorkPlan with Resource targets is evaluated against every target Resource. Every target must authorize the action; a missing Allow on any target is default-deny. Tenant-wide Allows apply to each target, but a Deny scoped to any one target (or a Tenant-wide Deny) denies the whole operation and cannot be overridden by another Allow. A WorkPlan with no Resource targets is evaluated at Tenant scope. Adding a target checks the requested action against all existing targets and the new Resource before the target is persisted. Collection operations such as `GET /api/v1/work-plans`, which have no single WorkPlan / Resource context and may disclose multiple plans, require the Tenant-scoped action. Individual WorkPlan operations and Task / Attempt / Evidence routes resolve their parent WorkPlan and evaluate against all of its Resource targets.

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

The paths below distinguish the implemented Phase 3.2-A / 3.2-B APIs from later Proposed routes. Phase 3.2-A list endpoints use `limit` (default `100`, maximum `500`) and `offset` (default `0`). WorkPlan, Task, Attempt, and Evidence collection responses return `{items, limit, offset}`. `GET /api/v1/work-plans/{id}` also paginates its embedded `tasks` array and returns the applied values in `task_page`; other WorkPlan detail fields remain independent of that Task page.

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
| POST /api/v1/work-plans/{id}/cancel | Cancel with Task cancellation checks; Protection is retained. |
| POST /api/v1/work-plans/{id}/protection-requests/close-out | Record one explicit release / retain decision for every unresolved Request owned by the WorkPlan. |
| POST /api/v1/work-plans/{id}/complete | Complete with guard checks and optional authorized exception records. |
| POST /api/v1/work-plans/{id}/assignments | Add or change assignment. |
| POST /api/v1/work-plans/{id}/targets | Add typed Resource target. |
| POST /api/v1/work-plans/{id}/protection-requests | Create a WorkPlan-owned pending Protection Request for one Resource. |
| POST /api/v1/work-plans/{id}/protection-requests/{request_id}/activate | Explicitly activate a pending WorkPlan-owned Request under WorkPlan and Resource locks. |
| POST /api/v1/work-plans/{id}/protection-requests/{request_id}/release | Release only that WorkPlan-owned Request with a reason. |
| GET /api/v1/work-plans/{id}/protection-requests | List all Requests owned by that WorkPlan, including pending and closed history. |
| POST /api/v1/work-plans/{id}/tasks | Add Task and dependency edges. |
| POST /api/v1/work-plans/{id}/tasks/{task_id}/skip | Skip an optional Task or submit the separately authorized / approved required-Task waiver. Verification Tasks cannot be skipped. |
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
| POST /api/v1/maintenances/{id}/handover | Request responsible-person change with Policy authorization. |
| POST /api/v1/maintenances/{id}/accept-handover | New responsible assignee accepts accountability. |
| POST /api/v1/maintenances/{id}/end | End Maintenance and release only its requests. |
| GET /api/v1/protection-requests | Tenant-scoped Request search, including unresolved WorkPlan / Maintenance close-out and owner / Resource filters. |
| GET /api/v1/operations/protections | Preserve the existing route and legacy DTO. |
| GET /api/v1/operations/protections/effective?resource_id={id}&action={action} | Return the aggregate decision and per-Request contributors for one Resource action. |
| POST /api/v1/operations/protections | Preserve the existing manual-protection request shape, mapped to a typed independent owner. |
| DELETE /api/v1/operations/protections/{id} | Release only a manual-owner Request; WorkPlan / Maintenance owner requests return Conflict. |

All routes are authenticated. Tenant identity comes from AuthContext. Read and write actions require Policy checks. Resource-specific operations require corresponding Resource-scoped grants.

## 12. Migration and API compatibility strategy

The additive migration is implemented in `migrations/0019_protection_multi_owner.sql` with reversible projection logic in `migrations/0019_protection_multi_owner_down.sql`. Phase 3.2-A migration `0018` and the merged Phase 3.1 migrations `0016` / `0017` remain separate. The implementation details below describe the shipped 3.2-B path.

### 12.1 Expand and backfill

1. Phase 3.2-A adds WorkPlans, assignments, Resource targets, Tasks, Task dependency edges, append-only Task attempts, progress history, and domain history. Phase 3.2-B adds typed Protection Owner Registry and Request records plus the minimal Maintenance owner identity anchor; Maintenance lifecycle and schedule / handover tables remain Phase 3.2-C.
2. Migration `0019` defines reciprocal non-null same-Tenant FKs, unique cardinality on both sides, `DEFERRABLE INITIALLY DEFERRED` pair checks, Resource parity, typed discriminator checks, manual-source owner parity, and immutable history guards.
3. Migration `0018` adds WorkPlan / Task lookup and ordering indexes. Migration `0019` adds active Protection and close-out indexes for Tenant, Resource, owner, and Request lookups.
4. Backfill every resource_protections row, including released history, into the new Protection Request model. Preserve the original UUID where possible and copy original creator, timestamps, reason/details, expiry, release actor/time/kind. Unless a durable same-Tenant WorkPlan / Maintenance owner can be proven, migrate a legacy row to an independent manual owner; never infer ownership from the legacy `kind` label alone.
5. `legacy_protection_request_mappings` uniquely maps both each legacy Protection UUID and each new Request; the original UUID is retained for the backfill.
6. A database trigger mirrors legacy writes into Request / Owner / Manual Source while `authority='legacy'`. After the switch to `requests`, legacy writes are rejected and an Operation Run trigger rejects any Core transaction without the new Request-model marker.

### 12.2 Switch authority safely

Use a staged deployment barrier:

- First deploy the additive schema while old code remains authoritative.
- Deploy the compatibility-aware Core version. Legacy writes are transactionally mirrored, so the updated evaluator sees them while legacy authority remains active. Existing manual API request / response shapes are preserved.
- Wait until all Core instances run the compatibility-aware version. Do not enable WorkPlan Protection creation while an old instance can still Apply using only resource_protections.
- After all Core instances are updated and unfinished Operation Runs / active Resource leases are drained, update `protection_migration_control.authority` from `legacy` to `requests`. The database switch guard refuses early cutover.
- The switch trigger makes the legacy table read-only and rejects Run creation from an old Core that does not set `marron.protection_model='requests'`. This DB barrier protects a multi-Core deployment; operator rollout must update every instance before switching authority.

The compatibility trigger is a transitional projection from the authoritative legacy table into the new Request model. After cutover, the Request model becomes authoritative and old writes are rejected. Request IDs are mapped once, and the transition from `legacy` to `requests` is one-way.

### 12.3 Existing API compatibility

Keep GET /api/v1/operations/protections, POST, and DELETE paths and existing fields during the first compatibility release.

- GET maps the new Protection Request rows to the legacy DTO. Additive owner metadata may be exposed only as optional fields.
- POST creates an independent manual owner and Request.
- DELETE may release a manual/independent Request. It must reject a WorkPlan- or Maintenance-owned Request with a conflict and direct the caller to the owning lifecycle.
- Operations Plan / Preview / Approval / Apply / Verify / Rollback checks use the same evaluator. Plan creation and Preview are earlier feedback gates; Apply / Verify / Rollback recheck inside the Resource-locked Run transaction. No UI or preflight-only calculation may be treated as the final decision.
- Existing clients should not be able to release a WorkPlan Request by guessing its UUID.

### 12.4 Down migration

A Down migration must refuse to run unless all of the following are true:

- every Request has a unique legacy mapping and every Manual Source has a matching legacy identity;
- each Manual Source maps to exactly one manual Request and its creator / reason / close-out history matches;
- no Resource has more than one effective Request;
- no WorkPlan or Maintenance owner, Maintenance identity anchor, pending / revoked / future-effective Request, custom policy snapshot, or unrepresentable release reason exists;
- no new manual source or Request history would be lost by the legacy projection.

If any check fails, raise an explicit migration error and leave the new schema and data intact. Never choose one Request arbitrarily, silently merge owners, or release protection as part of Down.

For the Phase 3.2-A WorkPlan migration, Down is stricter: it refuses while any WorkPlan, assignment, target, Task, Attempt, Evidence, skip decision, Completion Exception, progress change, or Domain History row exists. It may drop the empty Phase 3.2-A schema only when all of those tables are empty. This makes ordinary rollback non-destructive; data export / retention is a separate reviewed recovery procedure. Migration `0018` contains WorkPlan Core; PR #6 migrations `0016` / `0017` are already merged. Migration `0019` contains Protection Multi-owner Registry. WorkPlan migration `0018` has no Task-to-Job FK.

### 12.5 Job FK migration

Do not add a Task-to-Job FK in migrations `0018` or `0019`. Phase 3.2-D may add the Task-to-Job relation in a later migration using the merged Phase 3.1 tables and exact unique-key dependencies. Down migration must not delete Tasks or Jobs; it may be blocked while active or Indeterminate Task Jobs exist.

## 13. Test strategy

Implemented test coverage includes Protection snapshot / aggregation unit tests, PostgreSQL migration tests for the legacy Protection backfill and the Maintenance Up / Down / re-Up lifecycle, Operations Apply race coverage, WorkPlan HTTP integration tests, and a Maintenance HTTP lifecycle integration test covering idempotent creation, due-to-confirmation processing, responsible-only start confirmation, retained Protection during interruption, accepted handover, owner-scoped release, and emergency start reason enforcement. PostgreSQL tests are registered in `scripts/test-integration.sh`. The integration tests require a disposable PostgreSQL database; their execution status is reported with the implementation PR.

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
- Any Resource Execution Ownership row, including an expired or Indeterminate owner, prevents new Maintenance / Protection activation until it is reconciled.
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

### 13.6 Additional invariant and race coverage

- Owner Registry / Request 1:1, non-null reciprocal deferred FKs, manual-source ownership parity, discriminator CHECK, composite Tenant FKs, deferred no-orphan trigger, and ON DELETE RESTRICT are tested directly in PostgreSQL.
- Multiple simultaneous Requests aggregate by the shared deny-overrides-warning evaluator; API and Operations return the same decision.
- Releasing one owner never removes another owner's Protection; one WorkPlan protecting N Resources creates N Owner Registry rows / Requests.
- Apply and Protection create / activate / release / Maintenance start-end / WorkPlan close-out races use the same Resource gate; tests force both lock acquisition orders.
- Multi-Resource Operations lock UUID-ascending sets; no partial Run or external marker is created when one target is denied.
- Apply checks current Effective Protection in the same transaction immediately before Operation Run / Resource-lock acquisition.
- Job Lease fencing and Operations Resource locks are tested as separate invariants; neither can replace the other.
- Deadlock / Serialization Failure retry is bounded, idempotent, and disabled after external start; no external call occurs in a DB transaction.
- Task attempts preserve previous execution outcomes; optional / required skip, distinct approver, Verification prohibition, and handover acceptance / disabled-owner recovery are covered.

## 14. Rollout and implementation phases

The implementation status below is current as of 2026-12-06; later slices remain planning dependencies, not completed work.

| Slice | Scope | Dependency |
|---|---|---|
| 3.2-A — WorkPlan core | WorkPlan, Resource targets, assignments, Tasks, Task DAG, lifecycle, manual progress, history, Policy, Audit, basic API. Automated Tasks are not executable. | Implemented in base branch `codex/phase3-workplan-core` (`c4bf40e`). |
| 3.2-B — Protection migration | Typed owners, multiple Protection Requests, Effective Protection service, legacy API compatibility barrier, Operations guard migration and PostgreSQL integration tests. | Merged into `main` in the baseline after PR #11. |
| 3.2-C — Maintenance | Resource Maintenance, due-to-confirmation transition, responsible-person confirmation, emergency start, schedule history, Protection integration, conflict warnings. | Merged into `main` by PR #11. |
| 3.2-D — Job integration | Task-to-Job link, typed WorkPlan Job adapter, Outbox Task projection, retry/Indeterminate handling, atomic Resource Protection check at external-start boundary. | Implemented on `codex/phase3-2-d-workplan-job` (base `d96faf3`); formatting, test-target compilation, 61 default tests, Clippy, and all 18 PostgreSQL integration cases pass. Draft PR #12 is open. |
| 3.2-D.1 — First production Handler | Register `resource.state.collect` for read-only single-Resource collection through the Operations Adapter Bridge, with typed input validation, retry safety, Job lease and Policy enforcement. | Implemented on the existing `codex/phase3-2-d-workplan-job` Draft PR #12; focused Handler tests and five targeted PostgreSQL integration tests pass. |
| 3.2-E — External extensions | Chat/Calendar connectors, notification delivery, Plugin integration, richer evidence attachments, non-Resource targets. | Future extension. |

The WorkPlan Job adapter now uses the merged Phase 3.1 Job foundation. Task Job requests create immutable execution links; Job state reaches Tasks through the Outbox consumer receipt. Resource-targeted handlers must call the Resource-scoped external-start method, which rechecks the requester Policy, Maintenance-aware Effective Protection, Operations locks, Job lease, and Resource lock in one transaction. The Phase 3.2-D baseline originally started with an empty production registry. Phase 3.2-D.1 now registers `resource.state.collect` for read-only state capture; every other unregistered Task kind still fails closed. Core shares this explicit registry between enqueue validation and Worker dispatch.

### 14.1 Cross-domain consistency review

- **Desired / Observed / Drift:** WorkPlan is a record of intended human / automated work, not a replacement for Desired State, Observed State, or Drift. Discovery continues to append provenance-bearing observations; WorkPlan never rewrites Observed State. Desired State updates remain distinct from device mutation and may warn while Protection blocks Apply. Drift detection may continue; automated remediation remains denied while protected.
- **Operations / Job / Worker / Outbox:** Operations remains authoritative for Plan, Preview, digest, Approval, Apply, Verify, Rollback, Operation Runs, and persisted Resource locks. Job remains authoritative for Worker lease, generation, retries, external-start marker, and Indeterminate resolution. Task is a business projection with immutable attempts; Outbox publishes committed state after commit. No duplicate execution engine or weaker fallback queue is introduced.
- **Tenant / Policy / Audit:** Every WorkPlan, Maintenance, Task, Owner Registry, Request, Principal, Resource, and link uses same-Tenant composite FKs. Existing default-deny Policy remains authoritative; assignment is not permission. Domain history, append-only Audit, and Outbox remain distinct and state changes / Audit / Outbox append atomically.
- **Idempotency:** Client commands use idempotency keys or optimistic version checks. Task execution numbers, Job idempotency keys, Maintenance due transitions, expiry processing, and Outbox consumer receipts prevent duplicate effects. A retry never rewrites prior Task or Job evidence.
- **Migration Up / Down:** Legacy Protection backfill preserves IDs and release history; unprovable legacy ownership is mapped to an independent manual owner. Rollout must prevent an old Core from applying without seeing new Requests. Down refuses lossy multi-owner / custom-policy / active-owner states; it never selects one owner or silently releases Protection.
- **Multiple Core schedulers:** PostgreSQL row predicates / locks and unique event keys make due transitions idempotent across Core instances. This is not a claim of full Core HA or external-device fencing.
- **Future targets / Plugins:** Initial Resource-only targets use same-Tenant FKs. Each later target kind needs an explicit typed relation. Plugin owners and Tasks require Core-governed extension points, typed integrity, Policy checks, and Audit; plugins do not write directly to Core tables or invent owner IDs.
- **Protection decision consistency:** UI summaries, previews, and final Operations guards use one evaluator and the same deny-monotonic aggregation. Only the post-Resource-lock, same-transaction Apply decision is authoritative for mutation.

### 14.2 Phase 3.2-C implementation record

The Phase 3.2-C implementation is recorded in the `codex/phase3-maintenance` branch. Its current implementation surface is:

- Migration `0020_phase3_maintenance` adds Resource-scoped Maintenance records, participants, immutable schedule history, two-party handover records, Domain History, warning-only conflict history, Tenant-composite foreign keys, state / ownership constraints, and WorkPlan close guards. Down refuses when Maintenance or its retained history exists.
- `src/maintenance.rs` owns Maintenance commands and queries. A Maintenance creates one typed `maintenance` Protection owner / Request for its Resource. That Request stays `pending_activation` through scheduling and confirmation pending, becomes active atomically with the start command, remains active while interrupted, and is released only by its Maintenance completion / cancellation / missed path.
- Due processing runs inside Core on a short interval. It locks WorkPlans in stable order, locks due Maintenance rows with `SKIP LOCKED`, transitions only to `confirmation_pending`, and appends uniquely keyed Outbox events. It never starts Maintenance automatically.
- Normal start confirmation is restricted to the current responsible Principal. Emergency start uses `maintenance:start_immediately`, requires a reason, and checks both the Resource row lock and the persistent Operations Resource Lock.
- Handover retains the old responsible Principal until the proposed assignee accepts. Acceptance is recorded with the assignment snapshot and applies the new responsible Principal in the same transaction. Ending a Maintenance cancels any still-pending handover.
- Conflict evaluation records Resource / WorkPlan overlaps, Maintenance window overlaps, assignee schedule overlaps, target / impact relationships, overdue confirmation, Effective Protection, and active Operation Resource Locks. These records are warnings; existing Policy, Effective Protection, and Operation locks remain the safety gates.
- HTTP routes are provided under `/api/v1/work-plans/{work_plan_id}/maintenances`, `/api/v1/maintenances/{maintenance_id}`, and `/api/v1/work-plans/{work_plan_id}/conflicts`. Mutation commands use expected versions; creation supports a client idempotency key.
- The normal start / end commands are also exposed at `/api/v1/maintenances/{maintenance_id}/start` and `/api/v1/maintenances/{maintenance_id}/end`; the `confirm-start` / `confirm-end` aliases remain available. Handover acceptance is explicit at `/api/v1/maintenances/{maintenance_id}/handovers/{handover_id}/accept`.
- `src/maintenance_integration_tests.rs` and the Migration registry test add PostgreSQL integration coverage. `scripts/test-integration.sh` includes both Maintenance tests.

The implementation does not add recurring Maintenance generation, non-Resource targets, Chat / Calendar integration, notification delivery, or Job-backed Automated Tasks. Scheduled Maintenance is not auto-started and overdue confirmation remains pending until an authorized explicit action.

### 14.3 Phase 3.2-D implementation record

The Phase 3.2-D implementation is recorded on `codex/phase3-2-d-workplan-job`, based on `main` after PR #11 (`d96faf3`). Its current implementation surface is:

- Migration `0021_workplan_job_integration` adds immutable `work_plan_task_jobs` execution links and tenant-scoped `job_resource_locks`. The link preserves one Job ID per Task execution number; Job Attempts remain owned by the Phase 3.1 Job tables. Down refuses while Task-to-Job links or Resource leases remain and restores the Phase 3.2-A Task transition guard.
- `src/workplan_jobs.rs` owns enqueue / explicit retry, Job history queries, Task-to-Job relation validation, cancellation, Indeterminate reconciliation, and Task projection. Client retries create a new Job and a new immutable execution link. Repeated enqueue while the Task is Running returns its current Job.
- Task Job routes are exposed under `/api/v1/work-plan-tasks/{task_id}/jobs`: `GET` lists executions, `POST` enqueues; `/retry` creates a new execution after a known failed or cancelled outcome; `/{job_id}/attempts` lists immutable Job Attempts; `/{job_id}/cancel` requests cooperative cancellation; and `/{job_id}/resolve` records an Indeterminate decision and evidence. WorkPlan and Job actions are checked separately and remain Resource-scoped.
- The Outbox projection worker consumes only Job events linked to a WorkPlan Task. The consumer receipt, Task / WorkPlan version changes, Domain History and Audit writes share a transaction. Duplicate delivery does not rewrite an unchanged projection, and only the latest Task execution updates the Task projection.
- Resource-targeted handlers must call `JobContext::begin_external_operation_for_resources`. It locks the WorkPlan and Task, validates the exact live Job lease, checks requester authorization for each WorkPlan target, recognizes an active Maintenance-owned Protection request for `maintenance:execute`, evaluates Effective Protection, checks active Operations Resource locks, acquires Job Resource leases, and records the external-start marker before committing. Generic external start is rejected for WorkPlan Jobs that have Resource targets.
- The Resource lease is initially stored with an infinite expiry in the same transaction as the external-start marker. A healthy Worker renews the Job lease and mirrors that expiry to the Resource lease. If the Worker stops after the external marker commits, the Resource remains fenced even after the Worker lease expires; stale-lease recovery or explicit reconciliation decides when it can be released or transferred. This closes the interval in which the Worker lease could expire before recovery marks the Job Indeterminate.
- Operations Apply / Verify / Rollback, Maintenance start / resume, and manual Protection check the canonical Resource Execution Ownership Registry while holding Resource row locks. Indeterminate or post-marker retry retains the Resource owner; explicit terminal reconciliation releases it, and an authorized replay transfers it to the next Job generation.
- The WorkPlan projection worker owns delivery acknowledgement for Task-linked Job lifecycle events in the current Core runtime. The generic Outbox dispatcher is not started by Core. The shared `event_outbox` delivery lease is currently single-owner state; a future second subscriber (for example, a broker dispatcher) needs consumer-specific delivery / lease state before it can independently consume the same Job events.
- Projection-generated WorkPlan history and Audit entries are system actions (`actor_principal_id` is null). The original Job requester remains recorded on the immutable Task-to-Job link and is copied into event / Audit metadata; the Worker does not impersonate that user.
- Worker timeouts use the existing Job outcome model. A timeout before the external-start marker follows the Job retry policy and eventually becomes Failed when retries are exhausted. A non-idempotent timeout after the marker becomes Indeterminate and retains its Resource lease for reconciliation. There is no separate `timed_out` Task status; the Task reflects Failed or Indeterminate according to whether the external outcome is known.
- At the Phase 3.2-D commit, Core started the Job Worker and Task projection worker with graceful shutdown and shared a single, intentionally empty `JobRegistry` with the API. Phase 3.2-D.1 supersedes that registry state by registering the first typed production handler; see section 14.4. Unregistered Task kinds continue to fail closed.
- `src/workplans_integration_tests.rs` adds PostgreSQL integration coverage for duplicate enqueue, execution history, pre-effect failure, explicit retry, queued cancellation, cross-Tenant isolation, Resource-scoped external start, persistent Resource fencing, Task projection, duplicate Outbox delivery, human Verification, and terminal lock release. The test is ignored by default; `scripts/test-integration.sh` provisions the disposable PostgreSQL database and all 18 integration cases passed.

### 14.4 Phase 3.2-D.1 first production Job Handler

Phase 3.2-D.1 adds the first registered Core Job kind on `codex/phase3-2-d-workplan-job`, extending the Phase 3.2-D implementation in Draft PR #12:

- `resource.state.collect` is a read-only Automated Task Handler for exactly one Resource in its WorkPlan. Its typed payload selects an Adapter, may reference a same-Tenant Resource-bound read Discovery Authorization, and supplies a bounded Adapter target. Tenant and Resource identity are always taken from the Task's WorkPlan target.
- `src/job_handlers.rs` verifies the immutable Task-to-Job binding, Task kind/type/status, WorkPlan lifecycle, exact Resource target count, and optional Discovery Authorization. It checks the Job lease and cancellation state, crosses `begin_external_operation_for_resources`, then reads state through `OperationsAdapterBridge::get_state` and rechecks the Job lease before returning.
- The Handler is registered with `JobRetrySafety::Idempotent` because it performs a read only. Existing Job Worker behavior remains responsible for Attempt history, heartbeat fencing, retries, cancellation, Indeterminate handling, and Job Events. Existing Outbox projection writes Task state, WorkPlan history, Audit and consumer receipts.
- Input rejects unknown fields, non-object or oversized targets, tenant / Resource identity overrides, and sensitive key names. Job results are bounded to 64 KiB; Adapter credential redaction and Job result secret-key validation remain in force. Handler errors use bounded generic messages rather than raw adapter output.
- Core uses this same non-empty `JobRegistry` for enqueue validation and Worker dispatch. Only the explicit `resource.state.collect` kind is enabled by this increment. Every other unregistered Automated Task kind continues to fail closed at enqueue.
- No migration is needed: the existing Phase 3.1 / 3.2-D Job, Attempt, Outbox, Task-link, Resource-lease, and Task-result fields are sufficient.
- Mutating Job handlers are not implemented. Migration `0022` replaces the two writable lock tables with one Resource Execution Ownership Registry and leaves read-only compatibility views under the legacy names. Direct Operations and resource-targeted Jobs still have separate state machines; current interlocks reject concurrent ownership in either direction. A Job must not call Apply by bypassing that boundary. Device changes remain on Plan / Preview / Approval / Apply / Verify / Rollback until the D.2-C handoff and approval contract is implemented.
- Multiple Resource targets, streaming / long-running handlers, Job-owned approvals, Plugin Handler discovery and sandboxing, and compound handler orchestration remain future work. The focused integration test covers successful state collection, Job result / Attempt evidence, projection, and a Resource-scoped Policy denial before the Adapter call; the existing Phase 3.2-D suites cover shared lease, retry, cancellation, Protection, Maintenance, and duplicate-delivery guarantees.

The full handler contract and verification scope are recorded in [Phase 3.2-D.1 — First Production Job Handler](./phase3-2-d1-production-job-handler.md).

### 14.5 Phase 3.2-D.2 Job / Operations Mutation Integration

The D.2 design is recorded in [Phase 3.2-D.2 — Job / Operations Mutation Integration](./phase3-2-d2-job-operations-mutation.md). Its D.2-B implementation record is [Resource Execution Ownership and Operations Recovery](./phase3-2-d2-b-resource-execution-ownership-recovery.md). Migration `0022` introduces one Tenant / Resource owner Registry, persistent Resource generations, read-only compatibility views, direct Operation Run lease fencing, Indeterminate recovery, and evidence-backed human resolution. Job and Operations state machines remain separate.

The Registry and direct Operations recovery foundation are implemented on Draft PR #12. It retains unresolved ownership as Indeterminate and prevents stale executors from committing results or releasing Resources. The configured PostgreSQL 18 migration and runtime integration suite passes; multi-process Core crash campaigns and exhaustive simultaneous Job / Operations acquisition stress remain release gates. Atomic Job-to-Run / Run-to-Job transitions and joint Job / Run resolution remain D.2-C work.

No mutating Handler is enabled. D.2-B adds the Registry and direct Run recovery API; D.2-C adds the Operations Job handoff API; D.2-D may then add the first typed mutating Handler. The first Handler remains limited to a pre-existing current Plan with required human Approval; Job-owned Approval and approval waiting are not part of this increment. Existing `resource.state.collect` remains read-only and registered as before.

The D.2 design review covered lock contention, Worker lease loss, Operations Run crash / restart, Approval digest invalidation, normal and Maintenance Protection, Task Verification, Rollback, Tenant boundaries, and Plugin Handler constraints. D.2-B compile, default test, and PostgreSQL 18 integration verification results are recorded in its implementation document.

## 15. Plugin, Chat/Calendar, and Core HA / Jam relationship

- Core owns WorkPlan identity, Tenant isolation, Policy, Audit, Operations safety, Job authorization, and final state.
- A Plugin may supply a workflow action or integration connector through a future Host API. It receives no direct Core database connection and cannot self-grant permissions.
- Tenant activation and Plugin permission grants remain separate from package installation. The WorkPlan owner remains a Marron Principal or a typed Core owner record, not an arbitrary plugin-supplied identifier.
- Chat and Calendar are interaction surfaces. Any inbound update becomes an authenticated Marron command with actor, Tenant, Policy, source, idempotency, and Audit attribution.
- Core remains authoritative if Chat, Calendar, Plugin Runtime, or Jam is unavailable.
- Core HA remains future architecture. PostgreSQL remains the coordination authority. Duplicate scheduled transitions and Outbox consumers must be idempotent. Multi-Core due processing relies on DB row locks / `SKIP LOCKED` and unique event keys, not process-local mutexes.
- Jam remains optional. P2P observation or relay does not own WorkPlan or Protection state and cannot bypass Core Policy or Operations Apply checks.
- PR #6 does not deliver Core HA, distributed Jam coordination, or an autonomous remediation engine.

## 16. Open questions

The following are intentionally not all resolved. Classifications distinguish items that affect persistent invariants from details that can safely be completed during implementation or only when a future extension is selected.

### A. Settled before Phase 3.2-A implementation

No persistent invariant required by Phase 3.2-A remains open. The implementation contract is fixed in Sections 3–5 and 9–12: Resource-only typed targets; Tenant-composite FKs; WorkPlan / Task lifecycle and version checks; serialized DAG edits with a database cycle trigger; append-only Attempts, Evidence references, skip decisions, Completion Exceptions, progress history, and Domain History; separate Task / Manual progress; default-deny Policy and transactional Audit; no Outbox or Job dependency in this slice; and the verified Phase 2 lock boundary remains untouched.

### B. Must be implemented / tested in the corresponding follow-on slice

1. Phase 3.2-C implemented and merged Maintenance and handover history with explicit new-assignee acceptance, emergency handover / end behavior, and the Policy action mapping in Section 6 (PR #11).
2. Phase 3.2-D implements the Task-to-Job relation and atomic Job Lease / Resource lock / Effective Protection / external-start boundary on `codex/phase3-2-d-workplan-job`. Core still needs a concrete handler registration for any Task kind before that kind can be enqueued.

### C. May be decided during implementation or deferred to a future extension

Implementation-time details include exact JSON envelopes, pagination mechanics, UI labels / grouping, Task type catalogue validation, and presentation of warnings. They may be chosen while implementing the applicable slice as long as the invariants above remain true and the documentation is updated with the code.

Future extensions include:
1. Additional typed Protection owners such as Incident or Automation, and any Plugin-provided owner. Each requires a Core-approved typed FK / migration; arbitrary polymorphic owner IDs remain prohibited.
2. Non-Resource Work Targets and whether several such targets justify a shared Managed Object Identity. Each new target must first have an explicit same-Tenant FK relation.
3. Chat / Calendar integrations, delivery providers, and richer notification interactions.
4. Plugin workflow actions / Plugin Runtime extension points; Plugins must not receive direct database access or self-grant owner / Policy authority.
5. Core HA, multi-region coordination, Jam P2P ownership, and distributed fencing outside the PostgreSQL coordination model.
6. A read-only Operations Verify exception during Protection, if Adapter capabilities can prove non-mutation.
7. An emergency Rollback override and its independent approval / evidence requirements.
8. A separate WorkPlan approval workflow beyond existing Policy and Operations Plan approvals.

### Historical alternatives retained

- A later shared Managed Object Identity remains a comparison result, not a Phase 3.2 requirement.
- A single combined Hybrid progress percentage remains deferred; Task and Manual values stay separately observable.
- No automatic Maintenance stale timeout is selected for the initial implementation.

## 17. Related references

- [Architecture decisions](../../ARCHITECTURE.md)
- [WorkPlan and Maintenance accepted direction](workplan-maintenance.md)
- [Phase 2 integration status](../phase2/integration-status.md)
- [Phase 2 Operations / map contract](../phase2/operations-map-contract.md)
- [Phase 2 network model contract](../phase2/network-model-contract.md)
- [IPAM Provider design](ipam-provider.md)
- [Plugin System design](../plugin-system.md)
- [Core HA and Jam P2P design](core-ha-and-jam-p2p.md)
- [Phase 3.1 Job / Worker / Event Foundation design](https://github.com/Marusoftware/Marron/blob/main/docs/design/phase3-execution-foundation.md) — merged with PR #6.
- [Current Operations implementation](../../src/operations/mod.rs)
- [Current Operations migration](../../migrations/0010_operations.sql)
- [PR #6](https://github.com/Marusoftware/Marron/pull/6) — merged foundation.

---

**Implementation status:** This document records the accepted design and implementation status by slice. Phase 3.2-A, 3.2-B, and 3.2-C are merged into `main` (PR #11 includes the Maintenance lifecycle). Phase 3.2-D and D.1 are implemented on `codex/phase3-2-d-workplan-job` and included in Draft PR #12. The first production Handler, `resource.state.collect`, collects read-only state for one Resource; every other unregistered Task kind remains fail-closed. The Job model has no dedicated streaming log store. Chat / Calendar, recurring Maintenance, non-Resource targets, and other later extensions remain unimplemented.
