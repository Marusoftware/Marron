# Phase 3.2-D.2-D — First Mutating Job Handler

**Date:** 2026-12-19
**Branch:** codex/phase3-2-d2-release-gate
**PR:** #14 (Open / Draft)
**Status:** The typed MTU Job Handler and its guarded compensation path are implemented. The latest 2026-12-19 disposable PostgreSQL / two-Core / isolated real-Agent campaign passed normal Apply / Verify, known Verify-mismatch compensation, admission rejection for stale Plan digest, missing human Approval, revoked Discovery Authorization, revoked requester `operations:apply` Policy, disabled requester Principal, and missing Agent enrollment. It also passed production Handler response-loss Recovery, Indeterminate Rollback with human reconciliation, Job-versus-Direct-Operations Resource contention, and fail-closed recovery checks for mismatched Device Identity / Epoch, replacement against an unresolved ledger, unavailable ledger, and corrupt ledger. Those refusal cases preserved the Indeterminate Job / Run and Resource owner until the original ledger was restored and an authenticated human Resolution was submitted. Production release remains **Blocked** because the complete Handler interruption matrix, remaining Maintenance / Direct Operations Resolution boundaries, broader multi-action recovery, and infrastructure stress are open.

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

After Apply succeeds, a known Verify mismatch invokes the saved Plan Backup through rollback_plan_for_job. Rollback errors or uncertain outcomes remain Indeterminate. A successful Rollback may become a known failed Job only when the completion transaction verifies that Apply succeeded and Verify failed for the same Job Attempt / generation / Plan, Rollback succeeded and Plan is rolled_back, no same-Plan Run is running / Indeterminate, no Operation owner remains, and the expected active Job owner set has returned. This guarded result uses JobHandlerError::FailedAfterCompensation. If the database proof is absent, normal NonReplayable handling remains Indeterminate. The dedicated real-Agent integration test now exercises this path from the production WorkPlan Handler and verifies the guarded database proof and final owner release.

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

### Complete real-Agent execution — 2026-12-19

`bash scripts/test-device-agent-operations.sh` passed with `1 passed; 0 failed; 0 ignored` (test body 71.15 seconds). The script created and removed a disposable PostgreSQL 18 container and ran the Linux Native Adapter and real Device Agents inside a temporary user / network namespace using dummy interfaces and a bridge. No deployment database or physical host interface was used.

The campaign passed the production MTU WorkPlan Job Apply / Verify path, terminal Task projection, two phase Audit records, three Job Outbox events, and complete owner release. It also passed the pre-existing Job-origin and Direct Operations Recovery / Resolution cases, Agent restart / enrollment checks, and real-Agent Link State / Bridge VLAN filtering Rollback cases.

The new Handler compensation case deliberately changes the isolated interface MTU after the approved Apply and before Verify. The production Handler observes the known Verify mismatch and executes the saved Backup through the enrolled Agent. Evidence from the successful run:

| Assertion | Observed result |
|---|---|
| Job / Task terminal state | `failed` / `failed`; one non-replayable Attempt |
| Operation phase Runs | Apply `succeeded`, Verify `failed`, Rollback `succeeded` |
| Durable Agent command rows | Apply `succeeded`, Rollback `succeeded` |
| Operation Plan | `rolled_back` |
| Job failure Outbox | `confirmed_compensation=true`, `external_operation_started=true`, `retry_safety=non_replayable` |
| Audit and ownership | Three phase Audit records; zero remaining Job / Operation Resource owners |
| Interface state | Original MTU `1500` restored after the injected drift to `1400` |
| WorkPlan projection | One terminal `failed` Task projection for the Job |

The test fixture uses a private, one-shot `ip` wrapper for the enrolled test Agent. It performs the actual `ip link set` requested by the signed Agent operation, then injects a single state change before the read-only Verify. The rollback command is dispatched through the same real Agent and restores the saved pre-change state. The fixture is restricted to the temporary network namespace.

### Production Handler admission and enrollment checks — 2026-12-19

The same isolated real-Agent campaign now submits three invalid MTU WorkPlan Jobs against a Resource whose interface is already at MTU 1423:

| Admission case | Expected result |
|---|---|
| Task carries a stale Plan digest | Job / Task fail before reservation. |
| The Plan's human Approval is removed | Job / Task fail before reservation. |
| The Plan-bound Discovery Authorization is disabled | Job / Task fail before reservation. |
| The requester's `operations:apply` Policy grant is revoked after Plan Approval | Operations rejects the immutable requester before the Job-to-Run handoff. |
| The requester Principal is disabled in the Job insertion transaction | The committed Job is visible to the Worker only after `local_users.disabled_at` is set. The production Handler / Operations path rejects it before creating an Operation Run or dispatching an Agent command. |

For every preflight case, PostgreSQL confirms one NonReplayable failed Attempt, a terminal failed Task projection, zero Job Resource owners, zero Operation Runs, and zero Agent command rows. The isolated interface remains at MTU 1423. The test therefore verifies that these invalidations cannot reach the Device Agent.

The same campaign removes the selected Resource's protected Core Agent enrollment file before enqueuing another approved MTU Job. The Handler validates the Plan and reaches the Operations Apply phase, but the Resource-scoped Adapter capability check fails because no enrolled Agent is available. PostgreSQL confirms one failed Apply Run with `external_started_at IS NULL`, zero Agent command rows, and zero remaining Resource owners. The isolated interface remains at MTU 1423. The enrollment file is restored before the test continues.

## 8. Remaining release gates

- Exercise production Handler interruption before reservation, after reservation / before handoff, after handoff, before Agent dispatch, Verify, Rollback, and Job / Task completion. The Apply Step result-persistence boundary after a successful real Agent write is now covered in Section 11. The broad process-crash campaign still uses the test-only synthetic handler for several other checkpoints and does not replace the remaining matrix.
- Complete the Handler-specific stale Generation / enrollment mismatch matrix at the mutation dispatch boundary. Agent endpoint tests cover signed Identity / Epoch mismatch and stale Generation rejection. The production Handler campaign now verifies Core Recovery refusal when the enrolled Identity / Epoch changes and verifies Job-versus-Direct-Operations contention while the Handler owns the Resource.
- Exercise the remaining Maintenance confirmation / Protection commit boundaries and Direct Operations Core-stop during the other Resolution decision and database commit boundaries. A scheduled Maintenance Core stop with peer-Core recovery and assignee Protection activation rollback / retry is now covered in Section 12. The Direct Operations Audit-insert boundary and peer-Core retry are covered in Section 11.
- Define a separately reviewed operator recovery procedure for lost / corrupt Agent ledgers, older SQLite backup restoration, and physical replacement while commands are unresolved. Current tests prove that missing / corrupt ledgers and replacement Identity / Epoch are refused and retain Indeterminate ownership. They do not implement automated ledger reconstruction or safe physical replacement recovery.
- Verify partial multi-Resource / multi-action Apply and Indeterminate Rollback recovery before any broader mutating Handler or action is supported. The current production MTU Handler remains limited to one Resource.
- Complete sustained database failover / latency, host clock-change, and external-writer threat-model testing.

Until these gates are closed, this is a first supported development path, not authorization for production rollout.

## 9. Process interruption and Indeterminate Rollback recovery — 2026-12-19

The disposable PostgreSQL / two-Core / real-Agent campaign now exercises two additional production Handler interruption boundaries.

### Core response lost after a real device write

The enrolled Agent applied the approved MTU to an isolated dummy interface and persisted a filesystem marker. Its test wrapper then stopped Core A before the command response returned. The test stopped the Agent while its durable command remained `running`, restarted it, and verified that the ledger changed to `unknown` without replay. The surviving Recovery Core marked the NonReplayable Job and Apply Run Indeterminate and retained the Resource owner with infinite expiry. The device state and Agent ledger were inspected before an authenticated human `confirm_succeeded` Resolution. The Job / Run and WorkPlan Task then became succeeded, and the owner was released by the Resolution transaction.

### Agent stops after applying saved Rollback state

The production Handler applied an approved MTU, then a controlled external drift made read-only Verify fail. The Handler dispatched the saved baseline MTU through the enrolled Agent. The device command restored MTU 1500 and the test stopped the Agent after the kernel-side change but before result persistence. After restart the Agent reported `unknown` for the Rollback command. PostgreSQL retained the Job, Rollback Run, command, and Resource owner as Indeterminate. Human Resolution separately confirmed the Rollback command as `confirmed_succeeded` and the overall Job as `confirmed_failed`. The Plan, Job, and Run then reached failed, the Resource owner was released, and the WorkPlan Task projection reached failed.

This proves the single-Resource MTU Handler's post-write lost-response boundary and its Indeterminate Rollback recovery. It does not prove every Handler checkpoint or a multi-Resource partial Apply.

### Multi-Core Resource contention

The same campaign exercised overlapping multi-Resource Direct Operations sets across two live Core processes. Core A held Resources 19 / 20 while Core B requested 20 / 21. Core B received HTTP 409 and left no Run, Device command, or owner, including on Resource 21. Core A completed after the Agent gate was released. The current MTU WorkPlan Handler continues to accept exactly one Resource target.

### Agent admission checks

The Agent-only namespace campaign now sends signed envelopes with a mismatched Device Identity and mismatched Device Epoch. Both return HTTP 403 and create no command ledger entry or device side effect. Existing endpoint checks cover stale Generation rejection. These checks exercise the enrolled Agent endpoint. A full production Handler-specific enrollment mismatch matrix remains open.

### Safety and remaining work

The Handler remains `NonReplayable`. Agent restart converts an interrupted command to `unknown`. Peer Recovery retains the owner as Indeterminate. No automatic replay, automatic Rollback retry, or automatic owner release occurs. The human Resolution carries both the endpoint decision and the overall Job decision, and releases ownership only after the complete database transaction succeeds.

The focused run `bash scripts/test-device-agent-operations.sh` passed with `1 passed; 0 failed; 0 ignored` (90.16-second test body). The separate `bash scripts/test-device-agent-netns.sh` endpoint campaign passed, including signed Identity / Epoch mismatch rejection. `cargo fmt --all -- --check`, test-harness compilation with `--features test-core-harness,device-agent-netns-tests`, and `git diff --check` passed.

Still open are the complete production Handler stage-by-stage process-stop / persistence matrix, Maintenance scheduled-start / assignee / Protection crash combinations, Direct Operations physical Core-stop during Resolution, unresolved-command Agent replacement or lost / corrupt ledger recovery, partial multi-Resource / multi-action Apply and Rollback, and sustained database / clock / failover stress. Both `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS` and `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS` remain default-off. Human Approval and Plan Digest binding remain mandatory. Production release remains **Blocked**.

## 10. Recovery refusal and live Job / Direct Operations contention — 2026-12-19

The latest `bash scripts/test-device-agent-operations.sh` campaign passed (`1 passed; 0 failed; 0 ignored`; 90.98-second test body) using disposable PostgreSQL 18, two Core processes, real Resource-bound Device Agents, and dummy interfaces in a temporary user / network namespace.

### Production Handler versus Direct Operations

The test prepared an approved Direct Operations Plan on Core B for the same Resource targeted by a production MTU WorkPlan Job on Core A. After the Job had crossed the Job-to-Run handoff and the real Agent had performed the device write, Core B's competing Apply returned HTTP 409. PostgreSQL confirmed that the losing Plan had no Operation Run or Device command, while the Job retained its Resource owner. This adds a live production Handler contention case to the earlier synthetic-handler and Direct Operations concurrency coverage.

### Identity, Epoch, replacement, and ledger refusal

After the Agent response-loss case reached Indeterminate, the campaign tried to provision and open a replacement Agent with a new Device Identity / Epoch against the existing state-store path. Provisioning refused to overwrite the file, and opening the old ledger with the replacement enrollment returned `enrollment_mismatch`.

The test then temporarily changed the Core-side protected enrollment record to a different Device Identity and, separately, a different Device Epoch. Human Resolution was rejected in both cases. The original enrollment record was restored before continuing.

The same unresolved command was tested with the SQLite ledger unavailable and then with a corrupt replacement file. Agent startup failed closed, and human Resolution was rejected while each condition was present. The original database and any WAL / SHM files were preserved and restored. After restart, the original command remained `unknown`. PostgreSQL continued to show the Job and Run as Indeterminate with the Resource owner retained. Only the subsequent authenticated human Resolution against the restored enrollment and ledger completed the Run and released ownership.

These tests verify refusal and fence retention. They do not provide an automated repair procedure for lost / corrupt state stores or physical device replacement with unresolved commands. Those remain operator recovery and production-release gates.

### Verification results

| Check | Result |
|---|---|
| `cargo fmt --all` | Passed |
| `cargo test --locked --features test-core-harness,device-agent-netns-tests --bin marron-core --no-run` | Passed |
| `cargo test --locked --bin marron-core` | Passed: 68 passed, 0 failed, 48 ignored. |
| `bash scripts/test-device-agent-operations.sh` | Passed: 1 passed, 0 failed, 0 ignored; 90.98-second test body. |
| `bash scripts/test-device-agent-netns.sh` | Passed all isolated Agent endpoint checks, including stale Generation and signed Device Identity / Epoch rejection. |
| `bash scripts/test-integration.sh` | Passed all 35 configured disposable PostgreSQL integration cases. |
| `bash scripts/test-core-processes.sh` | Passed the two-Core process stop / peer-Recovery campaign, including Job and Direct Operations Apply / Verify / Rollback crash boundaries. |
| `cargo clippy --all-targets --locked -- -D warnings` | Passed. |
| `bash -n scripts/test-device-agent-operations.sh` | Passed |
| `git diff --check` | Passed |

The Agent endpoint's signed Identity / Epoch mismatch and stale Generation checks remain separately recorded in Section 9. This increment does not claim that every production Handler pre-dispatch / post-dispatch interruption boundary has been exercised. Both mutation gates remain default-off, the Handler remains `NonReplayable`, and human Approval / exact Plan Digest binding remain required. D.2-D development may continue, while production release remains **Blocked**.

## 11. Apply result-persistence and Direct Operations Resolution Core-stop boundaries — 2026-12-19

The disposable PostgreSQL / two-Core / real-Agent campaign now covers two additional Core process-stop boundaries. Both cases reuse interfaces already provisioned by the existing contention scenario, preserving the network namespace snapshot used by later Preview tests.

### Production Handler Apply Step result persistence

The test holds the PostgreSQL `operation_run_steps` table while the production MTU Handler is executing an approved WorkPlan Job. It waits until the real Agent has completed the MTU write and the Handler is blocked while persisting the Apply Step result. The test independently checks that the Agent ledger says `succeeded` and that the isolated interface has MTU 1475, then stops Core A before its database result can commit.

After releasing the database lock and expiring only the interrupted Job lease, Core B performs Recovery. PostgreSQL confirms the Job, latest Attempt, Apply Run, and command become Indeterminate, the Resource owner retains an infinite lease, and one Recovery Audit is recorded. The command remains Indeterminate in Core even though the Agent ledger reports success. An authenticated human `confirm_succeeded` Resolution supplies the observed interface and Agent evidence. The Job, Run, and WorkPlan Task then become succeeded, the owner is released, and exactly one Job Resolution, Run Resolution, Audit, and Outbox event are committed.

This covers the production Handler boundary after a successful Agent mutation and before Apply Step result persistence. Other reservation, handoff, dispatch, Verify, Rollback, and final Job / Task interruption points remain subject to the release matrix in Section 8.

### Direct Operations Resolution Audit insert

The test applies an approved two-Resource Direct Operations Plan through two real enrolled Agents. One Agent completes its device write and stops before returning the result. After restart, its ledger reports `unknown` without replay, while the second command and both observed interface MTU values provide evidence for human reconciliation.

Core A begins a `confirmed_succeeded` Resolution. A test-only PostgreSQL trigger pauses its exact `operations.run_indeterminate_resolved` Audit insert. The test stops Core A inside that transaction. PostgreSQL confirms the Core-side Resolution, Audit, and owner release all roll back, leaving the Run Indeterminate and both Resource owners fenced. The Agent-side human decision remains durable. Core B retries the same human decision and commits one Run Resolution and one Audit, marks the Run succeeded, and releases both owners.

This adds the Direct Operations Audit-insert Core-stop and peer-retry boundary. Other Resolution decisions and commit points, together with the scheduled Maintenance process-stop matrix, remain open.

### Verification

`bash scripts/test-device-agent-operations.sh` passed with `1 passed; 0 failed; 0 ignored` (111.95-second test body). The same run repeated the existing production Handler response-loss and Indeterminate Rollback paths, Job / Direct Operations contention, Agent recovery refusal, requester admission checks, and successful Verify-mismatch compensation.

The test-only network snapshot wait now checks both the JSON `tentative` property and address flags for IPv6 Duplicate Address Detection, then requires five consecutive stable IPv4 / IPv6 route observations. This prevents the newly added timing from making later Preview digest checks race with kernel address and route convergence. The test uses a temporary user / network namespace, disposable PostgreSQL, and dummy interfaces.

Both `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS` and `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS` remain default-off outside the isolated test process. Human Approval and exact Plan Digest binding remain required. Unknown external outcomes remain Indeterminate without automatic replay or owner release. No arbitrary command or generic mutation API was added. Production release remains **Blocked**.

## 12. Scheduled Maintenance Core stop and assignee Protection retry — 2026-12-19

The extended `bash scripts/test-core-processes.sh` campaign now drives the real Core Maintenance scheduler against a disposable PostgreSQL 18 database with two live Core processes.

The test creates a future scheduled Maintenance and installs a one-shot PostgreSQL trigger for its `scheduled` to `confirmation_pending` update. Core B is paused while Core A alone runs the due worker. The test uses the authenticated reschedule API to move the planned start into the past, preserving the immutable Maintenance schedule-history invariant. Once Core A is inside the transition transaction, the test sends SIGKILL. Core B resumes and commits exactly one `confirmation_pending` transition, one `confirmation_requested` Maintenance event, and one corresponding Outbox entry. The Maintenance version advances once for the reschedule and once for the scheduler transition.

The responsible assignee then confirms the start through Core B. A test-only PostgreSQL trigger raises an error when the Maintenance-owned Protection Request is changed from `pending_activation` to `active`. The API returns HTTP 500. PostgreSQL confirms the transaction rolled back with Maintenance still `confirmation_pending`, its version unchanged, Protection still pending, and no `started` Maintenance Event or Outbox event.

After removing the injected failure, the same assignee retries with the same expected version. Core B commits Maintenance as `active`, activates Protection, records the responsible Principal, and writes exactly one `started` event to Maintenance Events, WorkPlan Events, Audit, and Outbox. Core B remains Ready throughout. The test does not bypass assignee confirmation or activate Protection independently of the Maintenance transaction.

The new case closes the scheduled due-worker Core-stop / peer-recovery boundary and the assignee Protection activation failure / atomic retry boundary. Other Maintenance start / resume / end process-stop and commit boundaries remain subject to the release matrix. Both mutation gates remain default-off, and production release remains **Blocked**.

## 13. Production Handler final Job completion Core stop — 2026-12-19

The real-Agent disposable PostgreSQL campaign now stops Core A inside the production Job Worker's final completion transaction. A scoped PostgreSQL trigger pauses the exact WorkPlan Job's `jobs.status = 'succeeded'` update after the MTU Handler has completed its Apply and Verify Runs.

Before the stop, the test independently verifies the enrolled Agent ledger as `succeeded`, the isolated interface MTU as 1476, one successful Apply Run, one successful Verify Run, one Agent command, and an active Job Resource owner. The Operation Resource owner has already been removed by successful Verify.

SIGKILL of Core A interrupts the `complete_claim` transaction. PostgreSQL confirms the Job and Attempt remain `running`, the `job.succeeded` Outbox event is absent, and the Job Resource owner remains active. The test expires only this Job lease. Peer Core B marks the Job Indeterminate, changes the Attempt to `lease_lost`, and retains the Job owner with an infinite expiry. The already-completed Apply / Verify Runs and the single Agent command remain unchanged.

An authenticated human `confirm_succeeded` Job Resolution then reconciles the terminal Operation Runs. The WorkPlan Task projection reaches succeeded, exactly one Job Resolution is recorded, and the Resource owner is released. No Operation Run Resolution or Agent command is created because both Operation Runs were already terminal. The interrupted Attempt remains `lease_lost`, and the test does not fabricate a Worker `job.succeeded` event.

This closes the final Job completion transaction boundary for the current single-Resource MTU production Handler. The full stage-by-stage matrix remains open around pre-reservation, reservation, handoff, pre-dispatch, Verify / Rollback failure combinations, and broader Task projection / process failure cases.

`bash scripts/test-device-agent-operations.sh` passed with `1 passed; 0 failed; 0 ignored` (230.61-second test body). It repeated the previous real-Agent Apply result-persistence stop, Direct Operations Resolution Audit-insert stop / peer retry, production Handler response loss, Indeterminate Rollback, multi-Core Resource contention, Handler admission checks, Agent ledger refusal, and existing mutation / compensation scenarios. The test uses disposable PostgreSQL 18, two Core processes, real enrolled Agents, and dummy interfaces in a temporary user / network namespace.

The additional regression checks for this increment also passed. `cargo test --locked --bin marron-core` reported 68 passed, 0 failed, and 49 ignored. `cargo clippy --all-targets --locked -- -D warnings`, `cargo fmt --all -- --check`, and the four-script shell syntax check passed. `bash scripts/test-device-agent-netns.sh` passed the signed Identity / Epoch, stale Generation, Agent restart, lost-response, unresolved-command, and independent-Resource cases. `bash scripts/test-integration.sh` passed all 35 disposable PostgreSQL cases. `bash scripts/test-core-processes.sh` passed end to end, including the Maintenance scheduler / Protection retry, two-Core Job contention, Job-to-Operation handoff, and Job / Direct Operations Apply / Verify / Rollback process-stop matrix. The first process-script attempt timed out in the existing distinct-Job contention test with one Job still running and the other failed. A fresh full run passed the same test and the complete script, so no implementation change was made for that transient result.

Both `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS` and `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS` remain default-off. Human Approval and exact Plan Digest binding remain required. Unknown external outcomes remain Indeterminate without automatic replay or owner release. No arbitrary command or generic mutation API was added. Production release remains **Blocked**.
