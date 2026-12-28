# Phase 3.3-J — Typed Linux Interface Link State Mutation

**Status:** Implementation is present on `codex/phase3-3-j-link-state-mutation`. Five focused Handler unit tests, the opt-in registration test, the existing Adapter Rollback test, formatting, Clippy, and the Device Agent namespace campaign pass. Handler-level PostgreSQL / real-Agent end-to-end coverage remains incomplete. The branch has not yet been published.
**Baseline:** Cached `origin/main` commit `a938b5e7c273c6176b281e699dc7e16406d82380` (2026-12-24).
**Scope:** One Tenant, one Resource, one Discovery-Authorization-selected Linux Native interface, and one UP / DOWN transition through the existing Operations and Device Agent execution path.

## 1. Implemented contract

The new WorkPlan Job kind is `resource.interface.link_state.set`. It is registered only when the existing exact opt-in `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1` is set. It uses `JobRetrySafety::NonReplayable`, matching the existing MTU mutation handler. The independent Adapter / Device Agent gate `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1` remains required for device writes. Both gates retain their existing default-off behavior.

The Task payload is a strict object containing only:

- `operation_plan_id`
- `plan_digest`

The referenced Operations Plan is the source of the desired state and target. The handler accepts only `action=set_link_state`, one interface name, and `state=up` or `state=down`. Interface names use the bounded Linux interface-name character set. Unknown Plan, Task, and Job payload fields are rejected. There is no command string, Adapter JSON, caller-selected Resource ID, or caller-selected interface in the Task payload.

The Handler verifies the exact WorkPlan / Task / Job execution binding, exactly one WorkPlan Resource, same-Tenant Operations Plan, requester identity, Linux Native Adapter, `configure-interface` operation, one Plan step, exact Plan Digest, current Preview-bound Approval by a different Principal, successful validation, and Backup / Rollback support. It requires exactly one enabled Discovery Authorization for the same Resource and Adapter with read and configuration-change permission. The Authorization's explicit interface target must equal the interface in the approved Plan.

The Handler reads the pre-change state from the Operations Preview step. The authorized interface must occur exactly once and have a valid flags array. It derives UP / DOWN from the `UP` flag and rejects an operation whose Desired State already matches the captured Observed State. This ensures the approved Plan represents an actual state difference on the exact selected interface.

## 2. Execution and recovery

The Handler obtains the existing Job Resource Execution Ownership reservation and delegates Apply, Verify, and Rollback to the existing Operations Job APIs. Operations retains the Job-to-Run ownership handoff, Resource ownership, fencing generation, stable Device Agent command identity, Device Identity / Epoch, Plan Digest, and intent digest checks.

The Linux Native Adapter and Device Agent already support typed `set_link_state` Apply, observed-state Verify, and Backup-derived Rollback. The new Handler connects those operations to the existing WorkPlan Job lifecycle. A known Verify mismatch invokes the saved pre-change state through the normal Rollback path. A successful Apply and Verify produces a successful Task result.

An uncertain Apply or Rollback result remains subject to the existing NonReplayable / Indeterminate handling. The Handler does not issue a second Apply after losing an Agent response. The Resource owner remains under the existing Operations Recovery boundary until the outcome is known or a human submits the existing resolution with evidence. This new Handler does not add a special automatic recovery shortcut.

## 3. Management connection safety

DOWN is treated as a critical-risk Plan. The existing Operations Adapter Bridge marks `management_connection_risk=true`, sets the risk level to `critical`, and requires human Approval. The Handler independently verifies these values, as well as requiring Approval for UP operations. The existing Plan warning calls out possible management-access loss and the need for an out-of-band recovery path.

The Core-to-Agent command transport uses the protected local Unix socket configured for the enrolled Agent. Changing the interface link state does not itself close that local socket. DOWN can still interrupt remote operator access, dependent routes, or services using the interface. The Handler does not attempt to discover every possible out-of-band path. Operators must review the Plan impact and establish an independent recovery method before approving a DOWN operation. A management interface on a real host is outside this implementation's test scope.

## 4. Compatibility and scope

The existing MTU Handler, Task kind, Plan contract, retry safety, and feature flags retain their behavior. Both mutation flags remain default-off. The new Handler uses the same Job registration gate as MTU, while the Adapter / Agent continue to enforce the separate device-mutation gate.

This increment does not implement Bridge configuration, VLAN membership or filtering, IP address changes, route changes, arbitrary commands, scripts, or arbitrary interface selection. It does not alter the existing MTU handler.

The Phase 3.3 Reconciliation Desired-State mapping and durable read-back worker remain MTU-specific. They currently map `/network/mtu` and use the `resource.interface.mtu.set` Task kind. This Link State Handler can execute an explicitly prepared and approved Operations Plan through a WorkPlan Task. It does not add Link State Desired-State schema, Drift mapping, Reconciliation Plan generation, post-Apply Discovery read-back, or convergence transitions. Those require a separate Reconciliation design increment.

## 5. Verification boundary

Unit tests cover strict Task payload and digest validation, interface / state validation, exact interface selection, missing or duplicated interface observations, missing flags, and cancellation behavior around the Apply boundary.

The following focused checks passed:

- `cargo fmt --all -- --check`.
- `cargo test --locked --bin marron-core job_handlers::link_state::tests` (5 passed).
- `cargo test --locked --bin marron-core job_handlers::tests::mutation_registration_is_exact_opt_in_and_default_off` (1 passed).
- `cargo test --locked --bin marron-core adapters::tests::device_agent_rollback_capability_matches_the_implemented_restore_scope` (1 passed).
- `cargo clippy --locked --bin marron-core -- -D warnings`.
- `scripts/test-device-agent-netns.sh` passed in an elevated disposable user / network namespace. It verified protected Unix sockets, command fencing, restart recovery, response-loss handling, and separate Resource outcomes. This campaign does not exercise the Link State action itself.

The broader `scripts/test-device-agent-operations.sh` campaign was attempted. Its Core test harness initially lacked Phase 3.3 Reconciliation module declarations, so those declarations were added only to this temporary test copy and then reverted. The test then failed earlier at the legacy MTU WorkPlan enqueue with HTTP 409 (`MTU Tasks can only be enqueued when linked to an approved Reconciliation Plan`). That existing test stops before its later real-Agent Link State Apply / Verify / Rollback section. No conclusion is claimed for that unexecuted section. A PostgreSQL-backed end-to-end test of this new Link State WorkPlan Handler is still needed.

No real management interface or production network was changed. The successful namespace campaign explicitly reported that the host network namespace was not modified. The implementation does not enable either mutation flag in production.
