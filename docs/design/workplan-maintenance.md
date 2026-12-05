# WorkPlan and Maintenance Design

**Document status:** Accepted (domain direction and user-selected policies); detailed schema and integration contracts remain Proposed or Draft where identified below.
**Last reviewed:** 2026-12-03
**Phase 2 implementation baseline:** `codex/phase2-integration` at `bd73076bf263d4bfbd0569f7904cc4398703c049` (PR #2 merged into `main` on 2026-12-03).
**Scope:** Internal engineering design. This document is not a user guide and does not claim that WorkPlan or Maintenance has been implemented.

## 1. Status vocabulary

Every design statement uses one of the repository's design states:

- **Draft** — under discussion; not yet a proposal.
- **Proposed** — a concrete proposal that has not been approved.
- **Accepted** — direction or policy explicitly accepted; not necessarily implemented.
- **Implemented** — present in the inspected code on the referenced branch. A design baseline is not a claim of production validation.
- **Superseded** — replaced by a later design.

Where a section contains both accepted requirements and implementation proposals, the distinction is called out explicitly.

## 2. Context and discussion history

The starting requirement was to extend the existing Resource Protection mechanism into a way to plan and coordinate human work. A maintenance lock alone is insufficient: operators need to describe multi-target work, assign people, schedule it, track tasks and progress, record results, and prevent Marron automation from interfering with work in progress.

The discussion established the following direction:

1. WorkPlan covers both manual and automated work. It is not restricted to maintenance windows.
2. A WorkPlan may cover multiple Resources today and must be extensible to non-Resource managed objects in the future.
3. A scheduled Maintenance reservation and actual work start are separate. Reaching the scheduled time does not itself activate Maintenance; an assigned person must explicitly confirm the start.
4. Protection is configured/applied per Resource.
5. Concurrent or overlapping WorkPlans are permitted. Marron warns about conflicts but does not block creation, editing, or starting solely because of a detected WorkPlan conflict.
6. Progress supports both Task/checklist-derived progress and manual adjustment.
7. Completing a WorkPlan releases the Protection requests owned by that WorkPlan as part of the completion operation. This must not remove protection still required by another source.
8. Recurring maintenance generation is outside the initial implementation.
9. Chat and calendar integration are part of the intended wider Marron direction. WorkPlan must therefore be designed as a Core-owned domain that external integrations can notify, display, and operate through authenticated Marron actions. Chat/calendar services must not become the authoritative store for WorkPlan state.

The design was accepted as the basic direction in the conversation on 2026-12-03. The exact database mapping, event contracts, progress aggregation formula, integration protocols, and detailed state-transition guards remain open unless explicitly marked Accepted below.

## 3. Existing implementation baseline

**Status: The referenced Operations / Resource Protection implementation is present in the Phase 2 integration commit merged into `main` by PR #2 on 2026-12-03. WorkPlan / Maintenance domain entities and workflows remain not implemented.**

The Phase 2 merge baseline already contains an Operations module and a Resource Protection mechanism. WorkPlan / Maintenance domain entities and workflows are not present in the Phase 2 merge baseline.

### 3.1 Existing Operations

The existing implementation provides:

- `operation_plans`, `operation_plan_resources`, and `operation_plan_steps`.
- Plan Preview, digest-bound approval, Apply, Verify, and Rollback workflows.
- `operation_runs`, `operation_run_steps`, and per-Resource execution locks.
- An Adapter bridge; Operations does not independently implement device command execution.
- Tenant-scoped policy checks and append-only audit events.

The existing Operations Plan is an executable change plan, not a human work ticket. WorkPlan should reference or associate with an Operation Plan where a Task requires a controlled infrastructure change; it must not duplicate the Plan / Preview / Approval / Apply / Verify / Rollback engine.

### 3.2 Existing Resource Protection

Migration `0010_operations.sql` and `src/operations/mod.rs` implement `resource_protections` with:

- Tenant and Resource identity.
- `protection_kind` values `human_work` and `maintenance`.
- Reason and optional details.
- Starting Principal and timestamp.
- Optional expiry.
- Release Principal, timestamp, and release kind (`manual` or `expired`).

The API is exposed at:

- `GET /api/v1/operations/protections`
- `POST /api/v1/operations/protections`
- `DELETE /api/v1/operations/protections/{protection_id}`

The database currently enforces **at most one active Protection row per Resource** with the partial unique index `resource_protections_one_active_per_resource_idx`. A second active protection for the same Resource conflicts. Creating Protection also checks that no unexpired Operation run lock is active for that Resource. Operations checks active Protection before creating and previewing a Plan and rejects protected targets.

This is a concrete, narrower mechanism than the future Protection model discussed below. The current implementation does not provide configurable None / Soft / Strict / Custom modes, WorkPlan ownership links, or multiple concurrent protection requests aggregated into an effective policy.

Protection creation and release write audit events (`operations.resource_protected` and `operations.resource_protection_released`). The existing audit store is append-only. Reuse this security/accountability boundary rather than creating a second security audit system.

### 3.3 Existing Discovery and Observed State

The Phase 2 merge baseline includes per-Resource Discovery authorization, bounded polling, Observation / Snapshot / Desired State / Drift records, and scheduler lease fencing. Discovery is not a WorkPlan and does not itself constitute an automatic remediation engine. WorkPlan integration must preserve the distinction between observed facts and administrator-owned managed state.

### 3.4 Important compatibility constraint

The accepted WorkPlan policy allows overlapping WorkPlans and says that completion releases only the completing WorkPlan's Protection. The current one-active-row-per-Resource Protection schema cannot represent several independent WorkPlan protection owners at once.

A future implementation must resolve this mismatch before enabling overlapping WorkPlans to independently protect the same Resource. Do not silently weaken the existing unique constraint or release another WorkPlan's protection. The likely direction is source-owned Protection requests plus an effective-protection calculation, but the exact migration and aggregation contract remain Proposed.

## 4. Accepted domain decisions

| Decision | Status | Accepted direction |
| --- | --- | --- |
| WorkPlan coverage | **Accepted** | Both manual and automated work. |
| WorkPlan targets | **Accepted** | Multiple targets; target abstraction must support non-Resource objects in the future. |
| Scheduled Maintenance start | **Accepted** | Reservation becomes confirmation-pending at the scheduled time. An assigned person explicitly confirms before it becomes Active. |
| Protection granularity | **Accepted** | Protection is applied to each Resource independently. |
| WorkPlan conflicts | **Accepted** | Warn only. Do not block a WorkPlan solely because another WorkPlan overlaps. |
| Progress | **Accepted** | Support Task-derived and manually adjusted progress. |
| Completion and Protection | **Accepted** | WorkPlan completion releases its own Protection request(s) in the same logical completion operation; preserve any other active protection source. |
| Recurrence | **Accepted** | Recurring maintenance generation is not part of the initial implementation. |
| External integrations | **Accepted** | Chat and calendar are future integration targets. Marron Core remains authoritative for WorkPlan state and authorization. |

## 5. Domain boundaries

**Status: Accepted at the conceptual level.**

### 5.1 WorkPlan

WorkPlan is the parent record for a unit of work. It describes why work is being done, its targets, responsible people, schedule, tasks, progress, status, and outcome.

It can represent maintenance, planned configuration work, incident response, physical work, or a combination. Maintenance is not synonymous with WorkPlan.

### 5.2 Work Target

Work Target represents an object affected by or involved in the work. The accepted requirement is to avoid a Resource-only WorkPlan model.

The initial implementation may target Resources. The domain contract must nevertheless allow future target kinds such as Interfaces, Ports, Cables, Racks, VLANs, IPAM networks, or cloud objects where those objects have stable Marron identities.

**Proposed persistence direction:** introduce a stable shared managed-object identity or an equivalent referentially sound typed target registry, then reference that identity from WorkPlan targets. Avoid an unconstrained `target_type + target_id` pair with no database-enforced referential integrity. The exact registry shape is not yet accepted and must be reconciled with the existing Resource, Interface, Port, Cable, Rack, VLAN, and IPAM models before migration design.

Suggested target roles (Target, Impacted, Dependency, Observer) are **Proposed**, not separately approved policy values. Target role and Protection policy must remain separate: adding an impacted or dependency object must not automatically protect it.

### 5.3 Task and Operations Plan

Task tracks an individual manual, automated, or verification step. A Task may reference an existing Operations Plan when the step needs controlled infrastructure changes.

Operations Plan remains responsible for its existing execution lifecycle, approval digest, adapter capability checks, preconditions, run locks, execution results, and rollback. A WorkPlan Task records its relationship and outcome; it must not reimplement those responsibilities.

**Proposed Task categories:** Manual, Automated, Verification, and (future) Approval. Exact task status values, dependencies, retry behavior, and cancellation semantics remain Proposed.

### 5.4 Maintenance

Maintenance records the maintenance reservation and actual maintenance lifecycle for a target Resource. It is separate from WorkPlan state: a WorkPlan can exist before Maintenance starts, and a WorkPlan may contain work that does not require Maintenance.

The first implementation is Resource-focused because the existing Protection API and schema are Resource-scoped. Generalizing Maintenance to every future Work Target is not a requirement to implement in the first slice.

### 5.5 Protection

Protection is an independent safety control that limits Marron-initiated changes to a Resource. It is not a WorkPlan status and not merely a visual maintenance badge.

WorkPlan should own the Protection request it creates. Other workflows may also create Protection independently (for example, emergency human work). Releasing one owner must not release another owner's protection.

The exact future policy vocabulary and action matrix remain Proposed. The previously discussed None / Soft / Strict / Custom modes are options for a future policy model, not existing functionality and not an accepted implementation contract. Read-only monitoring and state collection should normally continue; state-changing automation must consult effective Protection before execution.

## 6. Proposed lifecycle and behavior

### 6.1 WorkPlan lifecycle

**Status: Proposed.**

Candidate states:

- `Draft` — being prepared.
- `Planned` — plan is ready and scheduled.
- `In Progress` — work is underway.
- `Verification` — work is complete but post-work checks remain.
- `Completed` — work is finished.
- `Failed` — work did not complete successfully.
- `Suspended` — temporarily paused.
- `Cancelled` — cancelled.

These names are a useful starting point, not a fully approved transition graph. In particular, the conditions for moving from Failed, Suspended, or Cancelled to another state need detailed design.

A failed, suspended, or cancelled WorkPlan must not silently release an active Protection. Explicit recovery/close-out behavior is required.

### 6.2 Maintenance reservation and start confirmation

**Start-confirmation policy: Accepted. Detailed state names: Proposed.**

Expected behavior:

1. A WorkPlan target receives a Maintenance reservation with planned start/end and one or more responsible assignees.
2. At the scheduled time, Marron moves the reservation to a confirmation-pending state and notifies the responsible person(s).
3. An authorized assigned person explicitly confirms the start.
4. Only then does Maintenance become Active and the associated Protection request become effective.
5. If nobody confirms, the reservation remains pending and Marron reports that it has not started. It must not silently activate at the scheduled time.
6. An urgent/manual path may create a WorkPlan and start Maintenance immediately, subject to authorization and the existing Operation run-lock safety check.

A notification being delivered or read is not a start confirmation. The actor and timestamp for the explicit confirmation must be recorded.

**Still open:** whether any assignee may confirm or only a designated lead; handling multiple assignees; late confirmation limits; rescheduling; and the exact state used when the planned start is missed.

### 6.3 WorkPlan completion and Protection release

**Completion-linked release: Accepted. Atomic implementation details: Proposed.**

The completion action should, in one transaction or equivalent recoverable domain transition:

1. Validate WorkPlan completion conditions.
2. Mark the WorkPlan Completed.
3. End Maintenance periods owned by that WorkPlan that are eligible for completion.
4. Release only Protection requests owned by that WorkPlan.
5. Recalculate effective Protection for each affected Resource.
6. Append domain events and audit records.
7. Enqueue external notifications through a transactional outbox.

If another active WorkPlan or independent human-work source still protects the same Resource, effective Protection remains active. Completion must not clear that other source.

**Still open:** whether Verification must be completed before the completion action is enabled, and how incomplete/failed Tasks may be explicitly waived.

### 6.4 WorkPlan conflict detection

**Status: Accepted policy; detection details Proposed.**

Overlapping WorkPlans are permitted. Marron should warn about, but not block solely on:

- The same target Resource appearing in multiple WorkPlans.
- Overlapping Maintenance windows.
- Assignee schedule overlaps.
- Dependency or impacted-target overlap.
- A Maintenance reservation that is overdue or still awaiting confirmation.

Warnings should be visible when creating/editing a WorkPlan and when starting it. Acknowledging a warning may be useful, but whether acknowledgement is mandatory is not decided.

This warning-only policy does not weaken Protection or Operation execution safety. An Operation Plan must still respect effective Protection and its own resource execution locks.

### 6.5 Progress

**Status: Accepted direction; calculation Proposed.**

Store or derive separate values for:

- Task-derived progress.
- Manually adjusted progress.
- Progress mode (Tasks, Manual, Hybrid).

For Hybrid, show both values rather than silently replacing one with the other. If a single summary percentage is later required, its formula and weighting rules must be explicitly decided. Manual changes must record actor, timestamp, prior value, new value, and optional reason.

A weighted Task formula and the rule that Running Tasks do not count as completed were discussed as examples only; neither is an accepted calculation contract.

### 6.6 Discovery, monitoring, and automated changes

**Status: Proposed integration behavior.**

Maintenance should not turn off visibility into the infrastructure. Continue authorized Discovery, Observed State updates, health monitoring, and critical alerting where operationally safe.

Known, expected maintenance effects may be annotated or deduplicated, but unexpected failures must remain visible. Desired State changes, Drift remediation, automatic repair, and other mutations must consult effective Protection and must not bypass it merely because a WorkPlan exists.

The Phase 2 merge baseline has Discovery / Observation / Snapshot / Desired State / Drift, but a general automatic remediation engine is not established by this design. Do not describe remediation suppression as implemented until the relevant mutation paths exist and are tested.

Post-work verification should compare relevant pre-work and post-work observations. The snapshot scope, retention, and comparison algorithm remain Proposed.

## 7. External chat and calendar integrations

**Status: Accepted integration direction; provider contracts and implementation Proposed.**

WorkPlan is the canonical record in Marron Core. Chat and calendar providers are external interaction surfaces, not alternate sources of truth.

### 7.1 Calendar

Future calendar integration may:

- Publish WorkPlan and Maintenance schedule entries.
- Link one WorkPlan to multiple external calendar events (for example, preparation and execution windows).
- Notify assignees of upcoming work and schedule changes.
- Import external availability as a conflict signal.
- Reflect approved changes back into Marron through authenticated, authorized actions.
- Support future recurring WorkPlan generation.

An external calendar edit must not silently overwrite Marron state. Provider changes need source attribution, conflict handling, idempotency, and an explicit synchronization policy. Calendar recurrence is not equivalent to creating WorkPlan instances.

### 7.2 Chat

Future chat integration may:

- Notify on assignment, schedule, confirmation request, progress, warnings, failures, and completion.
- Provide links to the canonical WorkPlan.
- Allow authenticated actions such as start confirmation, Task update, and progress update.
- Potentially create a WorkPlan from a chat interaction.

A message read receipt is not an action. Commands and interactive actions must resolve to an authenticated Marron principal and pass the same Tenant / Policy checks as the Core API. The integration must record the actual actor and action; a bot identity must not be treated as the human assignee.

### 7.3 Integration boundary

**Proposed architecture:**

- Provider-specific Chat and Calendar adapters live behind the Plugin / Integration boundary.
- WorkPlan domain events are emitted independently of provider APIs.
- A transactional Outbox (or equivalent durable delivery mechanism) prevents a committed WorkPlan change from being lost if provider delivery fails.
- Delivery is retryable and idempotent; provider event IDs and Marron object IDs are stored as external references.
- Inbound provider actions use authenticated Core commands and are authorized by Marron Policy.
- Tenant isolation, provider credentials, event provenance, and revocation are explicit.

No particular chat provider, calendar provider, protocol, or Plugin packaging contract was selected in this discussion. The Plugin system's own accepted design must be consulted before defining those contracts. No chat/calendar connector is claimed to be implemented by the Phase 2 merge.

## 8. Data model direction

**Status: Proposed. Names below are logical candidates, not approved migration names.**

Potential initial domain records:

| Logical record | Responsibility |
| --- | --- |
| WorkPlan | Work identity, purpose, status, schedule, creator/owner, progress |
| WorkPlanTarget | Target identity, role, and per-target Protection configuration |
| WorkPlanAssignment | Principal, responsibility, assignment interval |
| WorkPlanTask | Ordered work step, type, assignee, status, result, optional Operation Plan reference |
| MaintenancePeriod | Planned and actual Maintenance interval, confirmation actor/time, lifecycle |
| WorkPlanEvent | Append-only WorkPlan timeline |
| ProtectionRequest | Source-owned request to protect a Resource |
| ExternalObjectReference | Mapping to external calendar/chat objects |
| IntegrationOutbox | Durable outbound event delivery |

Reuse existing `resources`, `principals`, Policy, Operations Plan / Run, and `audit_events` where appropriate. Do not create a second Principal model, authorization engine, or infrastructure execution engine.

A candidate future Protection schema would associate each request with its source (WorkPlan, independent human work, or another authorized subsystem) and Resource, then derive effective Protection from all active requests. This is the likely way to satisfy overlapping WorkPlans and source-specific release, but the exact table/constraint/policy design is **Proposed** and must be designed as a migration from the current one-active-row schema.

For initial Resource-only Maintenance, a Resource-scoped period record may be sufficient. If a generalized Work Target registry is adopted, the relationship should be revisited so the period references the target identity without losing Resource-specific Protection semantics.

Tenant-scoped foreign keys and database-enforced referential integrity are required. Avoid unconstrained polymorphic foreign keys. Use UTC timestamps and retain the original actor/time for confirmation, release, and status changes.

## 9. Events, audit, and consistency

**Status: Proposed architecture, reusing Implemented audit infrastructure.**

Keep two concepts distinct:

- **WorkPlan timeline events** explain the operational history (created, assigned, scheduled, confirmation requested, started, Task changed, progress changed, verified, completed).
- **Audit events** provide security/accountability records for who performed a protected action and against which Tenant/Resource/WorkPlan.

The existing append-only `audit_events` mechanism should remain the security audit boundary. WorkPlan-specific timeline storage may be a separate append-only event table or a domain-event projection; the final choice is open.

State transitions that change WorkPlan, Maintenance, Protection, and outbox state must be transactionally consistent. External delivery occurs after commit and must be retryable. Corrections to history should be recorded as new events rather than mutating prior history.

## 10. Availability and multi-Core considerations

**Status: Proposed future constraint; do not infer Core HA is implemented.**

The Core database is the authoritative store for WorkPlan, Maintenance, and Protection. A scheduler may run on multiple Core instances only when state transitions and event creation are idempotent and transactionally fenced. A duplicate scheduler tick must not create duplicate confirmations or notifications.

If Core is unavailable across a scheduled start, recovery must not automatically start Maintenance: the accepted explicit-assignee-confirmation rule still applies. Jam may eventually execute work but does not become the authoritative WorkPlan database.

The Phase 2 merge baseline includes Discovery lease fencing, but this does not by itself implement a WorkPlan scheduler or prove full Core HA.

## 11. Initial implementation boundary and future phases

**Status: Proposed sequencing, subject to repository roadmap review.**

Initial implementation should prioritize the smallest complete human workflow:

1. WorkPlan, Resource targets, assignments, Tasks, state history, and basic progress.
2. Resource Maintenance reservation and explicit start confirmation.
3. Integration with the existing Resource Protection API, including a safe migration path for source-owned protection and overlapping WorkPlans.
4. Warning-only conflict detection and completion-linked release.
5. Integration with existing Operations Plan references and Discovery / monitoring visibility.
6. Chat and calendar integration through the established Plugin boundary, after its contracts are available.

Future work, explicitly excluded from the initial implementation:

- Recurring WorkPlan generation and templates.
- Non-Resource target implementations (while keeping the target abstraction extensible from the start).
- WorkPlan-level approvals and richer approval workflows.
- Attachments, photos, and structured reports.
- Provider-specific chat/calendar connectors.
- Advanced scheduling and assignee availability synchronization.
- Generalized Maintenance for non-Resource targets.
- Multi-Core WorkPlan scheduler / HA behavior beyond the required idempotent data model.

The exact phase numbering and dependencies should be aligned with the overall Marron roadmap before implementation tickets are created.

## 12. Alternatives and non-decisions

This section records what was not selected without implying that every alternative was formally rejected.

| Alternative or shortcut | Outcome | Reason / clarification |
| --- | --- | --- |
| Treat Maintenance as the whole WorkPlan | Not selected | WorkPlan must cover manual and automated work that may not require Maintenance. |
| Make WorkPlan itself a Resource lock | Not selected | WorkPlan is work coordination; Protection remains an independent safety control. |
| Automatically activate Scheduled Maintenance at the scheduled time | Not selected | Explicit assignee confirmation is required. |
| Block overlapping WorkPlans | Not selected | The accepted policy is warning-only; Protection still enforces safety independently. |
| Use only Task checklists for progress | Not selected | Manual progress adjustment is also required. |
| Release all protection on a Resource when one WorkPlan completes | Not selected | Completion releases only the completing WorkPlan's own request; other protection sources remain. |
| Implement recurrence in the first release | Deferred | Explicitly excluded from initial implementation; design for later templates/schedules. |
| Make chat/calendar the authoritative WorkPlan store | Not selected | Marron Core remains canonical for state, identity, and authorization. |
| Build a second automation execution engine inside WorkPlan | Not selected | Reuse existing Operations Plan / Adapter execution boundaries. |
| Use arbitrary `target_type + target_id` with no referential integrity | Not recommended | It cannot enforce target existence/tenant integrity at the database boundary. A typed identity registry or equivalent is proposed. |
| Adopt None / Soft / Strict / Custom Protection modes now | Not decided | Discussed as a possible future policy vocabulary; current implementation has only `human_work` / `maintenance` kinds. |
| Adopt a specific chat/calendar vendor or protocol | Not decided | Provider choice and Plugin contract were not part of this decision. |

## 13. Open questions before implementation

The following must be resolved against the then-current code and Plugin design before schema/API implementation:

1. **Protection ownership and migration:** how to evolve the current one-active-Protection-per-Resource constraint into independently owned requests and effective Protection without unsafe release gaps.
2. **Target identity:** whether to introduce a shared managed-object registry or use another typed target registry consistent with Resources, Interfaces, Ports, Cables, Racks, VLANs, and IPAM.
3. **Maintenance ownership:** whether periods belong to WorkPlanTarget or to a separate Resource Maintenance record, and how multiple Maintenance periods on one Resource are represented.
4. **Confirmation authority:** which assignee(s) may confirm start, whether a lead is required, and what happens after a missed start.
5. **Completion guard:** whether Verification is mandatory and how incomplete Tasks may be waived.
6. **Progress summary:** how Task-derived and manual progress are displayed and whether a single combined percentage is needed.
7. **Protection policy:** exact operation/action matrix, expiry behavior, emergency override, and treatment of already-running Operation Plans.
8. **Conflict acknowledgement:** whether users must acknowledge warnings or warnings are informational only.
9. **Timeline vs audit:** whether WorkPlanEvent is a separate table or a projection over domain events plus audit records.
10. **Plugin / Outbox contract:** event envelope, provider identity, inbound action authorization, retry, deduplication, and tenant-scoped credentials.
11. **Calendar synchronization:** conflict resolution when the same schedule is changed in Marron and an external calendar.
12. **Retention and privacy:** retention of assignee history, comments, attachments, and external provider payloads.
13. **Scheduling and HA:** scheduler leases, late-start behavior, timezone / DST rules, and duplicate event prevention.
14. **Approval:** whether WorkPlan-level approval is needed separately from the existing Operation Plan approval.

## 14. Related implementation and design references

- [Architecture decisions](../../ARCHITECTURE.md)
- [Phase 2 integration status](../phase2/integration-status.md)
- [Phase 2 network model contract](../phase2/network-model-contract.md)
- [Operations / Resource Protection implementation](../../src/operations/mod.rs)
- [Operations migration](../../migrations/0010_operations.sql)
- [Operations API routes](../../src/httpapi.rs)
- [Marron PR #2](https://github.com/Marusoftware/Marron/pull/2)

---

**Implementation warning:** This document records an accepted future design direction. It does not claim that WorkPlan, Maintenance scheduling, WorkPlan Tasks, Protection ownership/aggregation, chat/calendar integration, recurring maintenance, or a WorkPlan scheduler currently exist in the Phase 2 merge baseline.
