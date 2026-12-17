# Phase 3.2-D.2-D — First Mutating Job Handler

**Date:** 2026-12-18
**Branch:** codex/phase3-2-d2-release-gate
**PR:** #14 (Draft; push and PR metadata update pending)
**Status:** The first typed MTU Job Handler is implemented. Focused Rust tests and the normal Core test binary pass. The real-Agent test reached successful Apply and Verify and passed Job / Run / owner / Audit / Outbox / interface-state assertions. The complete Device Agent campaign remains unverified: two runs stopped at successive mistakes in the new Task projection assertion, and the corrected rerun was blocked by command safety review. Production release remains **Blocked**.

**Parent:** [Job / Operations Mutation Integration](./phase3-2-d2-job-operations-mutation.md)
**Handoff:** [Atomic Job to Operations Ownership Handoff](./phase3-2-d2-c-atomic-job-operations-handoff.md)
**Fencing:** [Device Fencing Design](./phase3-2-d2-device-fencing-design.md)
**Release gates:** [D.2 Release Gate Verification](./phase3-2-d2-release-gate-verification.md)

## 1. Selected operation

The first mutation sets one Linux interface MTU through the existing Linux Native Adapter and its enrolled Device Agent.

MTU has the most complete available end-to-end path: typed Adapter intent, side-effect-free Preview validation, saved pre-change state for Backup and Rollback, observed-state Verify, and production Apply / Rollback through the enrolled Agent with Resource generation, Device Identity / Epoch, signed command, stable Operation ID, and intent digest. Existing real-Agent namespace tests already exercise MTU mutation and restoration.

Link State and Bridge VLAN filtering exist in the lower-level Adapter / Agent path but are not exposed as Job kinds here. Address changes, Bridge VLAN membership, arbitrary shell commands, arbitrary ip command strings, and arbitrary Playbooks remain unsupported.

## 2. Handler contract

The only registered Task kind is **resource.interface.mtu.set**. Its payload is restricted to:

~~~json
{
  "operation_plan_id": "<uuid>",
  "plan_digest": "<64-character-hex-digest>"
}
~~~

Unknown fields are rejected. MTU and interface target come from the immutable Operations Plan and its selected Discovery Authorization. The Handler does not accept command strings, arbitrary Adapter JSON, caller-selected Resource IDs, or unbound interface names.

The Handler admits exactly one WorkPlan Resource and checks the immutable WorkPlan / Task / Job binding, execution number, original requester, Task kind / type / status, WorkPlan status, and complete target set. The Plan must belong to the same Tenant and requester, target exactly that Resource, use linux-native / configure-interface, have a current unexpired Preview, be approved by a different Principal for the exact digest, have successful validation plus Backup and Rollback support, and contain one Resource-scoped config.validate step with set_mtu desired state and no extra keys.

MTU is restricted to 576–65535. Interface names are restricted to 1–15 ASCII letters, digits, underscore, period, or hyphen. Exactly one Discovery Authorization is required for the same Resource / Adapter; it must permit reads and configuration changes and bind the exact interface. Operations rechecks the target fingerprint and current permissions at the execution boundary.

## 3. Execution path

1. WorkPlan Task creates the Job through the existing Task-to-Job link.
2. Worker claims the Job with NonReplayable retry safety.
3. Handler reloads and validates the immutable Task / Job / Resource / requester binding.
4. Handler validates the Plan, digest, human Approval, and Discovery Authorization.
5. Handler reserves the Resource through JobContext::reserve_resources_for_operations.
6. Handler calls operations::apply_plan_for_job. The existing transaction performs the atomic Job-to-Operation Run ownership handoff.
7. Operations rechecks requester / Principal / Policy / authorization / Protection, Plan digest, and Approval before dispatch through Linux Native and the enrolled Agent.
8. After successful Apply, Handler calls operations::verify_plan_for_job using the same digest.
9. Successful Verify returns a bounded Job result with Apply / Verify Run IDs and target values. Normal Job completion records the terminal Job / Attempt result and releases the final Job Resource owners.

Apply / Verify / Rollback use the existing Run lease, ownership handoff, Resource generation, Audit, Outbox, and Recovery machinery. The Handler has no direct Adapter mutation call.

## 4. Approval and authorization

A WorkPlan Job is not Approval. The Task references an already approved Operations Plan with an exact digest match. The approver must differ from the WorkPlan requester. The requester remains the initiating human identity; the Worker only executes the queued Job and receives no administrator authority.

Operations phase boundaries recheck the requester's current enabled state and required phase permissions, current Policy and Effective Protection, Plan digest / expiry / Approval, and selected Discovery Authorization target fingerprint immediately before external work. The Handler does not create Approval records or bypass HTTP route authorization.

## 5. Fencing and Recovery

The production Linux Native bridge requires a durable per-Resource Device Command record before mutation. Apply and Rollback go through the enrolled Agent; Verify remains read-only. The Agent protocol binds Tenant, Resource, Device Identity / Epoch, Operation Run, stable Operation ID / Step ID, Plan / Intent digests, actor Principal, and Resource ownership generation. The endpoint persists acceptance before dispatch, deduplicates the same Operation ID, rejects stale generations and mismatched identity / epoch, and retains uncertain outcomes for reconciliation.

Fencing applies to Marron commands sent through the enrolled Agent. Root / console users, NetworkManager, systemd-networkd, or another privileged writer can change device state outside the Agent.

The Handler is NonReplayable. Once mutation may have started, Worker errors, lease loss, missing Agent results, Core crashes, or uncertain phase results use the existing Indeterminate path. The full Resource owner set stays fenced for human resolution; time expiry alone never releases it.

After Apply succeeds, a known Verify mismatch invokes the saved Plan Backup through rollback_plan_for_job. Rollback errors or uncertain outcomes remain Indeterminate. A successful Rollback may become a known failed Job only when the completion transaction verifies that Apply succeeded and Verify failed for the same Job Attempt / generation / Plan, Rollback succeeded and Plan is rolled_back, no same-Plan Run is running / Indeterminate, no Operation owner remains, and the expected active Job owner set has returned. This guarded result uses JobHandlerError::FailedAfterCompensation. If the database proof is absent, normal NonReplayable handling remains Indeterminate. This guarded path compiles but lacks a dedicated real-Agent Verify-failure / Rollback-success integration test.

## 6. Activation gates

| Setting | Default | Effect |
|---|---|---|
| MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS | Off | Registers only the MTU WorkPlan Job kind when exactly 1. |
| MARRON_ENABLE_DEVICE_AGENT_MUTATIONS | Off | Existing Linux Native Adapter runtime gate; Agent mutation remains unavailable unless exactly 1. |

Both flags must be enabled for this Handler to mutate. Registration alone does not enable Adapter writes; the Adapter flag alone does not register a mutating Job kind. Every mutation still requires the supported Plan, distinct human Approval, current requester authorization, Resource-scoped Discovery Authorization, supported capability, healthy Agent enrollment, and Resource fencing. No generic mutation toggle, generic command API, automatic Approval, or new all-Tenant authorization grant was added. Keep both flags unset in production until the release gates are closed.

## 7. Verification record

| Check | Result |
|---|---|
| cargo fmt --all | Passed. |
| cargo test --locked --bin marron-core job_handlers::tests | Passed: 5 passed, 0 failed. Covers default-off / exact opt-in registration, strict payload, MTU bounds, interface validation, and existing read-only input. |
| cargo test --locked --bin marron-core --no-run | Passed; complete Core test binary compiled. |
| cargo test --locked --bin marron-core | Passed: 68 passed, 0 failed, 48 ignored. Ignored cases require disposable PostgreSQL, multiple Core processes, or isolated namespaces. |
| bash scripts/test-integration.sh | Passed: all 35 configured PostgreSQL 18 integration cases passed against the script-created disposable container, including WorkPlan Job execution, Job / Operations handoff and contention, Policy revalidation, Maintenance, and Recovery-related database paths. |
| bash scripts/test-core-processes.sh | Passed end to end against disposable PostgreSQL and two live Core processes. Peer Recovery, Job claim / Resource contention, Job-origin handoff / Apply / Verify / Rollback crashes, and direct Apply / Verify / Rollback crashes passed. Post-effect recovery retained both Resource owners Indeterminate, recorded one Recovery Audit, and rejected stale writes (0 rows). The new Handler's exact production crash path is still outstanding: the Job-origin process-crash cases use the existing test-only synthetic handler and Adapter. |

### Partial real-Agent execution; complete campaign not passed

bash scripts/test-device-agent-operations.sh uses disposable PostgreSQL 18 and a temporary user / network namespace with dummy interfaces and real Device Agents.

The first privileged run reached the production MTU Job and passed the preceding assertions: Job and Task succeeded; the Job result reported verified; the temporary interface MTU was 1423; exactly one Apply and one Verify Run succeeded; the Job had no remaining Resource owners; two phase Audit records and three Job Outbox events existed. It then failed because the test looked for the Task ID in metadata rather than work_plan_events.object_id.

The second run used object_id and observed three projection events because each Job state transition is projected. The assertion was tightened to require the terminal job_status='succeeded' event. The next execution request for the same isolation script was blocked by command safety review before it ran. The corrected assertion and the remainder of the existing real-Agent campaign therefore remain unverified. No production database was used.

The test harness retained temporary artifacts under /tmp/mda-4a4e4eaa35014e918ec852ce791d3674 and /tmp/mda-eaf1e0c1918949e7a2b34ebe143c3479. They contain temporary Agent state and logs, not deployment state.

## 8. Remaining release gates

- Complete the corrected test-device-agent-operations campaign, including the final Task projection assertion and all pre-existing real-Agent Recovery / Resolution / Rollback cases.
- Add and pass a production Handler test for a known Verify mismatch followed by successful real-Agent Rollback, including the guarded failed Job result and final owner release.
- Exercise Handler failures before reservation, after reservation / before handoff, after handoff, before Agent dispatch, after Agent acceptance / write, lost response, Apply result persistence, Verify, Rollback, and Job / Task completion.
- Verify the Handler with changed Plan digest, missing Approval, changed requester Policy / Principal state, changed Discovery Authorization, missing Agent enrollment, identity / epoch mismatch, old generation, and Job / direct Operations contention. Shared Operations boundaries have existing coverage; Handler-specific admission and projection checks still need integration coverage.
- Run focused PostgreSQL and two-Core Recovery / contention campaigns against this Handler, not only the synthetic Job handler and direct Operations flows.
- Run feature-enabled checks, linting, and the standard disposable-PostgreSQL suite on the final diff.
- Keep Agent-bypass writers, lost / corrupt Agent ledger recovery, external configuration managers, and broader Apply / Rollback actions as deployment risks.

Until these gates are closed, this is a first supported development path, not authorization for production rollout.
