# Mutation Execution Foundation — Extensibility Assessment and Design Proposal

**Status:** Proposed architecture; investigation only. No implementation, migration, API, or release-gate change is included in this document.
**Reviewed:** 2026-12-25
**Main baseline:** `a938b5e7c273c6176b281e699dc7e16406d82380` (`origin/main`).
**Related work:** PR #25, `codex/phase3-3-j-link-state-mutation`, head `3007a9dfbec9f266d1c40b09dc648b9d26930587` (open and not merged at the time of this review).

## 1. Executive conclusion

Marron already has most of the difficult cross-cutting execution machinery needed for additional typed mutations. Operations provides common Preview, Approval, Backup, Apply, Verify, and Rollback entry points. Its Job-origin path carries the Resource ownership handoff and fencing generations. The Linux Native Adapter and Device Agent already implement a closed set of typed Linux actions, a durable per-device command ledger, stable command identity, and action-dependent Rollback capability reporting.

The main extensibility bottleneck is above those layers: each WorkPlan mutation currently has a largely separate Job Handler that repeats the Task / Job binding checks, Plan and Approval admission, Resource reservation, cancellation boundaries, Apply / Verify / Rollback sequence, and error projection. The second gap is the split between Operations Verify and Reconciliation's later fresh Discovery read-back: the latter is currently MTU-specific.

**Recommendation:** reuse the existing Operations and Device Agent execution path. Extract a small, compile-time typed mutation framework for the common WorkPlan execution lifecycle, while retaining a separate strict schema and validator for every mutation kind. Keep the Device Agent action set closed and explicit. Do not introduce a generic JSON command handler, shell/script execution, caller-selected operations, or a plugin-defined mutation interpreter.

This gives new mutation kinds a repeatable path without weakening the authorization, fencing, recovery, or review boundaries already in place.

## 2. Investigation scope and evidence baseline

This assessment reviewed the merged `main` baseline above, its Operations / Adapter / Device Agent code, the existing MTU Handler and internal design records, and the open Link State PR #25 as a separate, unmerged comparison point.

The Link State PR is not treated as part of `main`. Its branch adds `resource.interface.link_state.set` and a typed WorkPlan Handler, but its own verification record says that a PostgreSQL-backed Handler / real-Agent end-to-end test remains outstanding. Its work is useful evidence of the next supported mutation shape, not evidence that the feature is merged or release-ready.

The scope here is limited to architectural extensibility from an approved Operations Plan through execution, verification, compensation, and recovery. It does not assess production enablement or close any existing Release Gate.

## 3. Existing execution path

The current MTU flow demonstrates the full path:

1. Discovery Authorization and inventory evidence identify one Tenant, Resource, Adapter, and interface.
2. Reconciliation maps the `/network/mtu` Desired State / Drift value to a typed `configure-interface` Operations Plan. Plan provenance is immutable.
3. Operations Preview captures the target state and control fields. A canonical digest binds the Plan, Preview, provenance, risk controls, and execution-relevant data. A different Principal approves the current digest.
4. The operator explicitly creates a WorkPlan Task from the approved Reconciliation Plan and separately enqueues its Job. The Task payload contains only the Operations Plan ID and digest.
5. The production Job Handler validates its immutable WorkPlan / Task / Job binding, exact Resource target, requester, Plan, current Approval, Discovery Authorization, and MTU schema. It then reserves Resource Execution Ownership.
6. Operations atomically hands ownership from Job to Operation Run and creates the per-Resource Device Command records. Apply is dispatched through the Adapter bridge and enrolled Device Agent using the command's stable identity and Generation fence.
7. Operations Verify performs a read-only comparison against the approved Desired State. A known Verify mismatch can be compensated through the saved Backup and the normal Rollback path.
8. After successful Apply and Operations Verify, the MTU Handler schedules durable Reconciliation read-back. A fresh Discovery Observation / Snapshot is required before the Reconciliation can become converged.
9. Any uncertain external outcome remains Indeterminate. NonReplayable Jobs are not automatically replayed; the existing authenticated human Resolution and Operations Recovery paths retain ownership until the outcome is established.

The separate mutation opt-ins remain independent and default-off:

- `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1` controls production mutation Job Handler registration.
- `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1` controls Linux Native Device Agent mutation execution.

Neither approval nor WorkPlan Task creation enables either switch.

## 4. Reusable foundations already present

| Layer | Existing reusable contract | Extensibility implication |
|---|---|---|
| WorkPlan / Job | Durable Task-to-Job binding, lease, Attempt, cancellation, explicit `JobRetrySafety`, Resource Execution Ownership reservation | New handlers should continue using the existing Job lifecycle rather than introduce another queue or ownership model. |
| Operations | `apply_plan_for_job`, `verify_plan_for_job`, and `rollback_plan_for_job`; shared Plan / digest / Approval / policy / Authorization checks; per-Resource Run and command records | The phase orchestration is already operation-kind-neutral. New mutation kinds should not fork it. |
| Adapter bridge | Common `plan`, `backup_config`, `apply`, `verify`, and `rollback` methods; resolves Resource-scoped authorization and dispatches one Resource at a time | This is the intended boundary between Operations and concrete device capabilities. |
| Linux Native Adapter | Typed action validation, state normalization, Preview, read-only Verify, Backup, Device Agent fencing, and action-dependent Rollback support | Additional operations can extend the closed typed action set without changing the Operations Run state machine. |
| Device Agent | Strict command envelope and intent validation, enrolled interface allowlist, signed requests, durable SQLite operation ledger, stable operation IDs, device epoch and monotonic Generation checks | Keep the Agent as the final narrow command boundary; never pass arbitrary commands or scripts to it. |
| Recovery | Lost-response status lookup, Agent restart handling, Indeterminate Runs, complete Resource owner retention, authenticated Resolution, and compensating Rollback | Reuse the same recovery boundary for every new operation. Do not add handler-specific replay shortcuts. |
| Reconciliation | Immutable Desired State / Drift provenance, durable read-back lease and worker, convergence revalidation | The current projection and convergence mapping are MTU-specific and need deliberate generalization before other kinds can claim Desired State convergence. |

The most important reusable APIs and implementation points are:

- `src/operations/mod.rs`: Plan, Approval, Job-origin Apply / Verify / Rollback, Run fencing, Resolution, and Recovery.
- `src/operations/adapter.rs` and `src/operations/adapter_bridge.rs`: the internal Adapter execution contract and production dispatch bridge.
- `src/adapters.rs`: Linux Native typed action validation, capability reporting, Apply / Verify, Backup-derived Agent intent, and Rollback intent.
- `src/device_agent.rs`: signed command envelope, per-Resource fencing / durable command state, action validation, and command construction.
- `src/jobs.rs` and `src/workplans.rs`: Job lease / retry safety / recovery and WorkPlan Task lifecycle.
- `src/reconciliation_execution.rs` and `src/reconciliation_worker.rs`: durable post-Apply read-back and Reconciliation state projection.

## 5. Current mutation capability matrix

The distinction between “the Agent can execute an action”, “the action can be safely rolled back”, “a typed WorkPlan Handler exists”, and “Reconciliation can converge the Desired State” must remain explicit.

| Linux action | Adapter / Agent Apply | Operations Verify | Agent Rollback advertised | Typed WorkPlan Handler on `main` | Reconciliation Desired State / read-back |
|---|---:|---:|---:|---:|---:|
| `set_mtu` | Yes | Yes | Yes | Yes (`resource.interface.mtu.set`) | Yes (`/network/mtu`) |
| `set_link_state` | Yes | Yes | Yes | No on `main`; implemented in open PR #25 | No |
| `set_bridge_vlan_filtering` | Yes | Yes | Yes | No | No |
| `set_address` | Yes | Yes | No | No | No |
| `add_bridge_vlan` / `remove_bridge_vlan` | Yes | Yes | No | No | No |
| Route mutation | No typed action in the current Agent contract | — | — | No | No |

Rollback support is deliberately narrower than Apply support. In `src/adapters.rs`, `supports_device_agent_rollback_action` advertises Rollback only for MTU, Link State, and Bridge VLAN filtering. Address and Bridge VLAN membership are rejected for Device Agent Rollback even though their Apply / Verify action paths exist. Do not infer Rollback capability merely because an action is accepted by `validate_intent` or `validated_operation`.

PR #25 is a useful example of adding a new WorkPlan operation while reusing the same Operations and Agent path. It also illustrates that a successful Operations Verify is not automatically the same as a fresh Discovery read-back or Reconciliation convergence. The Link State change currently has no Desired State mapping or durable post-Apply read-back worker.

## 6. Extensibility gaps

### 6.1 Duplicated WorkPlan Handler lifecycle

The MTU Handler in `src/job_handlers/mutations.rs` and the Link State Handler proposed in PR #25 repeat most of the same orchestration:

- strict WorkPlan Job payload decoding;
- loading and checking the immutable WorkPlan / Task / Job binding;
- checking the sole Resource target;
- validating Plan identity, requester, digest, Preview-bound Approval, successful validation, and one-step scope;
- validating the exact Discovery Authorization and interface target;
- cancellation handling before reservation and before Operations handoff;
- lease checks and Resource reservation;
- Operations Apply followed by Verify;
- known Verify mismatch followed by saved-Backup Rollback;
- `NonReplayable` handling for uncertain outcomes.

The action-specific parts should remain distinct: payload schema, desired-state validation, before-state extraction, risk rules, no-op detection, error/result fields, and post-Apply Reconciliation policy. Duplicating the lifecycle around those differences increases the chance that one handler misses a later security or recovery fix.

### 6.2 The mutation contract is distributed across layers

The same action identity and support facts are represented in several places: Adapter target validation, Device Agent intent validation, Agent command construction, Rollback capability reporting, Backup-to-Rollback intent derivation, Verify projection, and the Job Handler's Plan validator. This is safe while each list is small, but it is easy for one layer to advertise a capability that another layer cannot fulfill.

The immediate need is not a dynamic plugin registry. It is a single reviewed, compile-time action definition that makes the typed schema and supported phase set easy to audit and test. The Agent must still independently validate every received intent; it must not trust the Core's descriptor.

### 6.3 Operations Verify and Reconciliation read-back are different guarantees

Operations Verify checks the current state through the approved Adapter path as part of the Operation Run. MTU Reconciliation then performs a separate fresh Discovery read, requires a persisted Observation / Snapshot, and revalidates the immutable Desired State, Authorization, inventory identity, Drift source, and latest evidence before marking convergence.

That second stage is currently coupled to MTU-specific `/network/mtu` projection and `resource.interface.mtu.set` binding. A new WorkPlan handler must not claim Reconciliation convergence merely because `verify_plan_for_job` succeeded. Each future Desired State mapping needs an explicit projection, fresh-evidence rule, and convergence test.

### 6.4 Action support and operational risk need independent review

An action may be syntactically supported but not safe to expose as a normal mutation. For example, interface DOWN can sever remote access and is treated as critical risk in PR #25. Address changes may affect routing and management reachability. Bridge VLAN membership restoration must preserve the complete relevant membership attributes, not simply reverse an add/remove command. Route mutation requires explicit route and next-hop identity, scope, and rollback semantics.

## 7. Proposed architecture

### 7.1 Keep one common execution pipeline

Introduce a small internal WorkPlan mutation runner that owns the lifecycle common to all typed mutation handlers. It should reuse current WorkPlan, Jobs, Operations, and Adapter services and should not create a second orchestration state machine.

The runner should own:

1. Loading and validating the exact Task / Job / Attempt binding and immutable requester identity.
2. Loading the bounded Resource target set. The initial shared contract should remain exactly one Resource until partial multi-Resource recovery is designed and verified.
3. Loading the referenced Plan and validating Tenant / Resource scope, exact Plan digest, current Preview-bound human Approval, requester permissions, successful validation, backup / rollback contract, and current policy / Authorization through the Operations boundary.
4. Calling an operation-specific typed validator before any Resource reservation. This validator confirms the action schema, target identity, no-op conditions, captured before-state, and action-specific risk classification.
5. Honoring cancellation only before reservation / external handoff. Once Apply has succeeded or may have crossed the external boundary, continue the required Verify / compensation / recovery protocol rather than treating cancellation as proof that the device was unchanged.
6. Checking the current Job lease, reserving the Resource through the existing ownership API, and calling the existing Job-origin Operations Apply / Verify / Rollback APIs.
7. Converting known outcomes into the operation-specific Task result and handing uncertain outcomes to the existing NonReplayable / Indeterminate path.
8. Applying the operation-specific post-Apply policy: immediate Operations verification only, or durable fresh Discovery read-back and Reconciliation convergence.

Operation-specific validators remain small and typed. A handler should not be able to supply arbitrary Adapter JSON, a command line, a shell fragment, a script, or a caller-selected Resource/interface outside the bound Plan and Discovery Authorization.

### 7.2 Use a closed, compile-time mutation catalog

Add one internal catalog / descriptor for each supported action, or an equivalent closed Rust enum with per-variant metadata. It should describe at least:

| Descriptor field | Purpose |
|---|---|
| Stable mutation kind | WorkPlan Task kind and audit identity; continue using separate kinds where permissions or risk differ. |
| Schema version and typed payload | Strictly decode the Task and Plan shapes; reject unknown fields. |
| Adapter and Operation identity | Bind the exact supported Adapter and Operations operation. |
| Typed action identifier | Map to one closed Device Agent intent variant; never to a command string. |
| Target scope | Required Discovery Authorization selector and exact permitted target identity. |
| Phase support | Whether Plan / Preview, Backup, Apply, Verify, and Rollback are implemented and tested. |
| Rollback derivation | Required saved fields and the exact compensating typed intent. |
| Risk policy | Management-connection impact, risk level, approval requirement, and any required recovery prerequisites. |
| Post-Apply policy | Operations Verify only, or a specific Desired State projection and fresh Discovery convergence. |
| Retry safety | Explicit `NonReplayable` by default; any future alternative requires operation-specific idempotency proof. |

The catalog should initially be static code, not Tenant-editable configuration and not a third-party Plugin API. The WorkPlan Job kind remains independently registered with an explicit retry-safety policy. Catalog membership does not grant authorization; the existing Tenant / Principal / Resource policy checks still apply.

### 7.3 Consolidate the Device Agent intent contract without weakening it

The Core Adapter and Device Agent should share one canonical typed intent representation where practical, such as a closed `DeviceMutationIntent` enum with strict serde decoding. Adapter-side code can construct the enum from an approved Plan and serialize it for the Agent. Agent-side validation must still re-check:

- Tenant, Resource, enrolled Device identity and epoch;
- interface is inside the Agent enrollment allowlist;
- exact action-specific required fields and value ranges;
- stable Operation / Run / Step identity and intent digest;
- current monotonically fenced Resource Generation;
- valid Apply versus compensating Rollback linkage.

The Agent remains the authority for what commands it can execute. It should never accept `argv`, executable paths, command strings, scripts, arbitrary JSON instructions, or an extensible command language from Core or a Plugin.

The action descriptor and Agent's accepted action set should be checked against one shared contract test so that unsupported Rollback is never accidentally advertised. Agent-side validation remains defense in depth, not a redundant check to remove.

### 7.4 Make post-Apply verification policy explicit

Represent the distinction between these outcomes explicitly:

- **Operation verified:** Operations Verify matched the exact approved Plan after Apply.
- **Desired State converged:** a fresh Discovery Observation / Snapshot matched the current Desired State and all captured Reconciliation evidence remained valid.
- **Compensated:** a known Verify failure was followed by a successful Rollback restoring the saved pre-change state.
- **Indeterminate:** Apply or Rollback may have crossed the external boundary, but the outcome is not established.

For Reconciliation-backed operations, the shared framework should schedule the existing durable read-back worker using a typed projection for that operation. The worker must retain its lease-generation fencing and revalidate current Desired State version, Authorization, target identity, and post-Apply evidence. Until an operation has this projection, its result must not be described as Reconciliation convergence.

### 7.5 Preserve action-specific Rollback and multi-step boundaries

Rollback is a compensating operation derived from a saved Backup, not an automatic inverse of Apply. Each action must define exactly which before-state fields it needs and demonstrate that the Device Agent can restore them safely. A missing or malformed backup, unsupported action, changed target, or ambiguous Rollback must fail closed and retain the existing Indeterminate owner / resolution boundary.

Keep the first shared runner single-Resource and single-mutation. Operations already models per-Resource steps, but the production MTU Handler's recovery evidence does not establish safe partial multi-Resource / multi-action Job execution. Expanding the Handler's scope requires explicit per-step outcome persistence, partial Apply / Rollback recovery, and Resource owner-set verification—not merely allowing a larger Plan array.

## 8. Suggested implementation sequence

This is a proposed sequence, not an implementation commitment.

### Step A — Establish the second typed handler

Review and complete PR #25 independently. Its existing Plan / Adapter / Agent support makes Link State the next example of a second typed mutation, but the PostgreSQL-backed WorkPlan Handler and real-Agent Apply / Verify / Rollback path should be verified before treating it as a proven reusable pattern. Preserve the critical DOWN risk handling and both default-off switches.

### Step B — Extract the shared WorkPlan mutation runner

After the MTU and Link State contracts are both stable, extract their shared binding, admission, reservation, lease, Apply / Verify / Rollback, and outcome-handling lifecycle. Keep their typed Plan validators and result semantics operation-specific. Regression coverage must show that the extraction does not relax either handler's existing authorization, digest, Approval, cancellation, or recovery checks.

### Step C — Consolidate action metadata and Agent intent typing

Create the closed action catalog / typed intent contract and make Apply, Verify, and Rollback support explicit per action. Add consistency checks across Adapter preview, Agent command validation, capability reporting, saved-state Rollback construction, and Verify mapping.

### Step D — Add one additional rollback-capable action

Bridge VLAN filtering is a plausible next candidate because the current Linux Native Adapter / Device Agent already implement Apply, Verify, and saved-state Rollback for its boolean filtering state. It still needs its own approved Plan validator, Bridge identity checks, risk assessment, typed WorkPlan kind, and isolated real-Agent execution evidence. This is a candidate, not a commitment that it must be next.

### Step E — Add actions only after their compensation contract exists

Address and Bridge VLAN membership must remain unavailable to the production WorkPlan mutation runner until their complete restore semantics and real-Agent Rollback paths are implemented and verified. Routes should be designed as a separate typed domain, with explicit route identity and next-hop / interface scope. Do not enable a feature only because its forward command is easy to execute.

### Step F — Generalize Reconciliation projection separately

Introduce a typed mapping from each supported action to its Desired State paths and fresh-evidence projection. Each mapping needs a canonical field contract, source Observation validation, target identity mapping, convergence state transition, and tests for stale or changed evidence. Keep this separate from the shared mutation runner so non-Reconciliation WorkPlan operations remain possible.

## 9. Required invariants for every new mutation kind

- Both production mutation switches remain exact-value opt-ins and default-off.
- The WorkPlan Job is registered with an explicit retry-safety policy. Use `NonReplayable` unless replay safety is proven against the real external command semantics.
- The Task payload contains only immutable references to the approved Plan and its digest, not the target interface, Resource, command, or mutable operation body.
- The Plan binds one exact Tenant / Resource / target / Discovery Authorization, typed operation, Preview, Backup / Rollback support, and current human Approval. The requester cannot approve their own Plan.
- Risk classification is computed and rechecked from the actual desired change. Management-access risks require the appropriate high / critical Plan controls and an independent recovery procedure.
- The Job lease, Resource Execution Ownership, Operation Run, Device Command identity, device epoch, plan / intent digests, and Agent Generation fencing remain linked through each consequential phase.
- The Device Agent accepts only the exact typed action schema and enrolled interface scope. No arbitrary command or script path is introduced.
- Operations Verify is read-only. Reconciliation convergence requires separate fresh Discovery evidence.
- A known Verify mismatch may be compensated only when the exact action has a valid saved-state Rollback implementation. Unknown Apply / Rollback outcomes remain Indeterminate and are never automatically replayed or released.
- Cancellation after the external-effect boundary cannot be treated as proof of non-application; finish verification / compensation or retain Indeterminate state.
- Any unsupported capability, incomplete Backup, changed Authorization, stale Approval, uncertain fencing, or ambiguous external result fails closed.
- Multi-Resource or multi-action execution is not added without tested partial Apply / Rollback and recovery semantics for the complete Resource owner set.

## 10. Acceptance criteria for the shared foundation

Before the shared runner is used by more than one production mutation kind, verification should demonstrate:

1. Both existing typed handlers pass the same common execution and recovery tests while retaining distinct per-operation schema and risk tests.
2. Wrong Tenant / Resource / Task / Job bindings, changed requester, stale digest, invalidated Approval, revoked Policy, retargeted or disabled Authorization, missing Agent enrollment, identity / epoch mismatch, and stale Generation are rejected before an unintended device write.
3. Apply / Verify / Rollback use the same Resource ownership and Device Agent fencing contract as the current MTU path.
4. Lost Agent response, Agent restart, Core restart, stale Worker lease, and persistence failure remain Indeterminate unless durable evidence establishes a known result.
5. A known Verify mismatch restores only fields covered by the action's saved Backup; failed or uncertain Rollback retains the owner and requires the existing Resolution path.
6. Operation Verify and fresh Discovery convergence are tested as separate outcomes.
7. The action catalog, Adapter capability reporting, Device Agent intent validation, Rollback support, and Verify mapping agree for every enabled action.
8. Both mutation switches remain disabled in ordinary CI and production configurations; test enablement is isolated to disposable resources / namespaces.

This acceptance list does not replace the existing broader D.2-D Release Gate. The existing Release Gate remains Blocked until all of its independently tracked gaps are closed.

## 11. Explicit non-goals

- No generic mutation API accepting arbitrary JSON or command instructions.
- No arbitrary shell, executable, `argv`, script, Ansible playbook, or Plugin-supplied device command.
- No automatic Approval, unattended remediation, or automatic enabling of mutation switches.
- No change to the current Job / Operations / Agent Indeterminate or human Resolution contract.
- No bulk multi-Resource or multi-action Job support in the first shared runner.
- No claim that PR #25 is merged, fully verified, or release-ready.
- No changes to `Marron-docs`; this is an internal design proposal under `Marron/docs/design/`.

## 12. Source references examined

- `src/job_handlers.rs` and `src/job_handlers/mutations.rs` — production MTU Handler registration and lifecycle.
- PR #25 `src/job_handlers/link_state.rs` — second typed Handler shape; unmerged comparison only.
- `src/operations/mod.rs` — Plan / Approval, Job-origin phase entry points, fencing, Resolution, and Recovery.
- `src/operations/adapter.rs` and `src/operations/adapter_bridge.rs` — generic Adapter execution contracts and phase dispatch.
- `src/adapters.rs` — Linux Native action schema, capability reporting, Backup-derived Rollback intent, and Verify mapping.
- `src/device_agent.rs` — Device Agent command protocol, typed intent allowlist, fencing, and durable status.
- `src/reconciliation_execution.rs`, `src/reconciliation_worker.rs`, and `src/reconciliation_plan.rs` — MTU-specific post-Apply read-back and convergence integration.
- `docs/design/phase3-2-d2-job-operations-mutation.md` — Job / Operations ownership and recovery contract.
- `docs/design/phase3-2-d2-release-gate-handover.md` and `docs/design/phase3-2-d2-release-gate-verification.md` — current mutation release evidence and remaining gaps.
- `docs/design/phase3-3-c-typed-mtu-plan.md`, `docs/design/phase3-3-d-preview-approval.md`, and `docs/design/phase3-3-e-workplan-job-mtu-integration.md` — MTU Plan provenance, Approval, WorkPlan integration, and read-back design.
- PR #25 `docs/design/phase3-3-j-link-state-mutation.md` — Link State Handler contract and its outstanding end-to-end verification limitation.
