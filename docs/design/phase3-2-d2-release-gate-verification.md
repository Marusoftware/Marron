# Phase 3.2-D.2 — Release Gate Verification

**Date:** 2026-12-09
**Code baseline:** `main` at `ed4a4ba2cd1b9fabd6e82682aa2ed2db19eef276` (PR #13 merge).  
**Verification branch:** `codex/phase3-2-d2-release-gate`.  
**Decision:** D.2-D remains blocked. The checks below improve confidence in PostgreSQL coordination, but do not establish full multi-Core crash recovery or device-side fencing.

## 1. Purpose and boundary

This campaign checks the Resource Execution Ownership Registry and the Job / Operations handoff before a production mutating Job Handler is introduced. It adds integration coverage and records the boundary between database-level guarantees, process-level evidence, and behavior that still requires full Core or real Adapter environments.

No production mutating Handler, arbitrary command execution, automatic Approval, replay of uncertain external work, or automatic Indeterminate owner release was added. The existing read-only `resource.state.collect` Handler remains the only production WorkPlan Job Handler in this execution path.

## 2. Verification environment and results

The PostgreSQL integration script created and removed its own disposable `postgres:18-alpine` container, exposed on a loopback ephemeral port. The database was not a deployment database. The independent-process tests start separate Rust test-harness OS processes, each with its own PostgreSQL connection pool, and coordinate only through temporary files plus the shared PostgreSQL database.

| Check | Result |
|---|---|
| `cargo fmt --all` | Passed |
| `cargo check --all-targets --locked` | Passed |
| `cargo clippy --all-targets --locked -- -D warnings` | Passed |
| `cargo test --all-targets --locked` | 63 passed, 0 failed, 27 ignored (one additional full-Core peer-Recovery integration case is intentionally ignored in the ordinary test run and invoked by `scripts/test-core-processes.sh`) |
| `bash scripts/test-integration.sh` | All 22 configured PostgreSQL 18 integration cases passed |
| `git diff --check` | Passed for the final patch |

The additional full-Core process check is run separately because the ordinary integration script does not launch Core executables:

| Check | Result |
|---|---|
| `scripts/test-core-processes.sh` | Passed. Two real Core processes were simultaneously ready against one disposable PostgreSQL 18 database. A third process instance replaced Core A after SIGKILL; Core B stayed ready. The real Worker loops claimed one queued read-only Job exactly once. |

The full-Core Job used the production `resource.state.collect` Handler with a deliberately unregistered Adapter ID. The Adapter bridge therefore could not contact a device. The Handler had already durably committed its external-boundary marker, so the expected safe result was one Indeterminate Attempt and an Indeterminate Job Resource owner with infinite expiry, not a retry or release. The test asserted one Attempt and the retained owner. This verifies shared Job claim arbitration and the conservative post-marker boundary in real Core processes; it does not exercise a successful Adapter call.

### Re-run on 2026-12-08

The current branch HEAD was re-verified with the repository scripts:

| Check | Result |
|---|---|
| `bash scripts/test-core-processes.sh` | Passed. Three Core process instances were launched in total, with at most two alive at once. Core A and Core B both reached `/readyz` against the same disposable PostgreSQL 18 container. Core A was SIGKILLed while idle; Core B stayed Ready. While A was stopped, Core B's real Operations Recovery Worker recovered an expired direct Run seeded by the test with an external-effect marker and three target Resources. Core B's real Job Worker rejected a Job for one of those Resources before its external-effect marker. All three Operation owners remained Indeterminate with infinite expiry, and exactly one Recovery Audit event was recorded. Core A was restarted and returned to Ready. A separate real-Core Job claim check retained one Indeterminate Attempt and one infinite-expiry Job owner. |
| `bash scripts/test-integration.sh` | Passed. All 22 configured PostgreSQL integration cases passed, including the independent-process Job claim and Operations Recovery cases, D.2 ownership migration checks, atomic Job-to-Operations handoff, WorkPlan lifecycle, Protection, and Maintenance scenarios. |
| Post-run cleanup inspection | Passed. No `marron-core-process-test` or `marron-integration-test` container, Marron Core child process, or matching temporary coordination directory remained. |

Both scripts used uniquely named disposable PostgreSQL containers bound to loopback. Core startup logs confirmed the Linux Native Adapter was unbound; the process Jobs selected deliberately unregistered Adapter IDs. No device command was possible in these runs. The peer-Recovery test seeds the expired direct Run and its three Resource owner rows directly in the disposable database; it proves that a surviving full Core Recovery Worker reconciles that durable state and that its Job Worker respects the existing Operation owners. It does not prove that a Core process crashed while executing that Run, or that Job and direct Operations acquisition transactions raced.

One initial parallel invocation of the standard suite failed in the unrelated Ansible capability test `ansible_runner_reads_one_selected_host_and_verifies_observed_mtu`. That test passed when run alone and passed again in the subsequent complete standard-suite run. No Adapter implementation was changed for this transient result.

### Additional gate check on 2026-12-09

| Check | Result |
|---|---|
| `MARRON_TEST_FILTER=phase3_d2_job_authority_changes_after_handoff_block_external_boundary bash scripts/test-integration.sh` | Passed against a fresh disposable PostgreSQL 18 container (1 passed, 0 failed). In separate committed Job-to-Operation handoffs, the test revokes the global `operations:apply` grant, revokes a Resource-scoped `operations:apply` grant, expires the Plan Preview, changes the stored Plan digest while retaining the old Approval, disables the selected Discovery Authorization, and disables the initiating Principal. The Resource-scoped case removes the global Apply grant first, proves that the exact Resource-scoped allow is sufficient to complete handoff, then changes that rule to deny after handoff. Each change is rejected before backup / Apply. Every Job, Attempt, and Operation Run becomes Failed with no external-start marker; Apply / Verify / Rollback are never called and the Resource owner is released. |
| `MARRON_TEST_FILTER=phase3_job_operations_atomic_handoff_integration bash scripts/test-integration.sh` | Passed against a fresh disposable PostgreSQL 18 container (1 passed, 0 failed). The two-Resource Job test removes the requester's global `devices:backup`, `operations:verify`, and `operations:rollback` Allow rules, then grants each action separately on both target Resources. The Job completes its Apply / Backup path and reaches Verify and Rollback using those Resource-scoped grants alone. The fake Verify and Rollback deliberately fail; the existing assertions confirm the complete Resource owner set remains Indeterminate for human reconciliation. The same scoped grants are checked not to authorize a tenant-wide query. |
| `MARRON_TEST_FILTER=phase3_d2_job_phase_policy_revocation_after_handoff_blocks_phase_boundary bash scripts/test-integration.sh` | Passed against a fresh disposable PostgreSQL 18 container (1 passed, 0 failed; three phase-specific subcases). With all corresponding global Allows removed, the test deletes the exact Resource-scoped `devices:backup` Allow after handoff and before Backup, deletes `operations:verify` after Apply, and deletes `operations:rollback` after a deliberately failed Verify. Backup revocation blocks before Backup / Apply and safely releases ownership. Verify revocation blocks before a Verify Run is created; the prior successful Apply keeps the Job and Resource Indeterminate. Rollback revocation blocks before a Rollback Run is created; because Apply and Verify already crossed external boundaries, the Job and complete Resource owner set remain Indeterminate. No blocked-phase Adapter method is called. |
| `MARRON_TEST_FILTER=phase3_d2_job_policy_revocation_while_waiting_for_resource_lock_blocks_handoff bash scripts/test-integration.sh` | Passed against a fresh disposable PostgreSQL 18 container (1 passed, 0 failed). The Job handler reserves its Resource and pauses before Job-to-Operation handoff. The test holds that Resource row, releases the handler, and waits until the handoff transaction is blocked on the row. A concurrent transactional Policy deletion revokes the requester's global `operations:apply` Allow while the handoff waits. After releasing the Resource row, the post-lock authorization check rejects the handoff: no Operation Run or external-start marker is created, no Backup / Apply Adapter method runs, and the known-safe Job owner is released. |
| `MARRON_TEST_FILTER=phase3_d2_job_policy_revocation_while_execution_waits_for_resource_lock_blocks_external_start bash scripts/test-integration.sh` | Passed against a fresh disposable PostgreSQL 18 container (1 passed, 0 failed). This time the Job-to-Operation handoff completes first. A fake Adapter state-read gate pauses the Apply path after handoff; the test locks the target Resource, resumes the state read, and waits until final pre-Backup authority revalidation is blocked on the Resource row. It commits deletion of the requester's global `operations:apply` Allow, then releases the Resource. Revalidation rejects before Backup and before either external-start marker; the existing Operation Run is safely Failed and Job ownership is released. |
| `MARRON_TEST_FILTER=phase3_d2_job_preview_refresh_racing_handoff_cannot_replace_executed_plan bash scripts/test-integration.sh` | Passed against a fresh disposable PostgreSQL 18 container (1 passed, 0 failed). A Preview refresh reads an approved Plan and pauses in the fake Adapter state-read path before the Plan update lock. The Job then acquires the Plan, completes Apply, records the external-start marker, returns the Resource owner to the Job, and leaves the Job / Attempt active under the existing unresolved-effect guard. When the old Preview resumes, it receives `409 Conflict`; the original digest and Preview expiry remain unchanged, and the Plan stays `applied`. The test verifies the retained active Job owner and never releases ownership after the external effect. |

The first check proves six precise Job-origin boundary changes: global `operations:apply` revocation, Resource-scoped `operations:apply` revocation, Preview expiry, stored Plan digest change while the Approval for the former digest remains recorded, Discovery Authorization disablement, and initiating-Principal disablement. Each is committed after the durable handoff and observed before the external-effect boundary. Resource-scoped Policy is evaluated against each exact Resource; a scoped allow does not authorize a tenant-wide query, and a scoped deny overrides a global allow for that Resource. The Preview expiry check confirms that digest-bound Approval has no separate expiry timestamp and becomes unusable when its Preview expires. The digest mutation check confirms the former Approval row remains history but cannot authorize the changed Plan digest. The Operations authorization snapshot now refuses a disabled Discovery Authorization during Preview and execution validation. The phase integration check proves that Resource-scoped `devices:backup`, `operations:verify`, and `operations:rollback` Allows are sufficient for the two-Resource Job phase path after their corresponding global Allows are deleted. The phase-policy revocation check separately proves that revoking each of those scoped Allows after handoff blocks its phase before that phase's external boundary. The two Resource-lock races prove that Policy revocation committed while the Job-to-Operation handoff or final pre-Backup authority revalidation waits for a Resource row is observed before handoff completion or external execution. Handoff and final execution revalidation acquire a shared lock on the requester Principal; transactional Policy creation/deletion and user-disable paths acquire the matching exclusive lock, held through mutation commit. The Preview-refresh race proves an already-running refresh cannot overwrite the Plan after the Job applies it. Preview refreshes racing other Plan / Resource lock waits, target-retargeting during Job execution, `config_change_allowed` revocation, and other SQL-lock wait points remain unverified.

## 3. Gate coverage

### A. Multiple Core / Worker contention

**Verified:**

- `resource_execution_ownerships` uses `(tenant_id, resource_id)` as its unique owner key. The Migration `0022` integration check confirms a competing Job cannot insert a second owner and stale Resource Generation updates are rejected.
- Migration `0022` coverage now also attempts to attach a Resource belonging to Tenant B to a Job belonging to Tenant A. PostgreSQL rejects the cross-Tenant owner row.
- D.2-C coverage runs two handoff attempts against the same Job while the first Apply is held at the fake Adapter. The second handoff is rejected, the single active Run retains the full Resource set, and the prior Job Worker cannot reacquire those Resources.
- New test `phase3_d2_shared_postgres_job_claim_across_processes` starts two independent OS processes against the same PostgreSQL database and releases them to claim one queued Job together. Exactly one process enters the Handler, the other returns Idle, and the Job has one successful Attempt.
- `scripts/test-core-processes.sh` starts two actual `target/debug/marron-core` executables, each with its normal Job Worker, Operations Recovery Worker, WorkPlan projection Worker, and HTTP server, against the same disposable PostgreSQL database. The new ignored integration test enqueues one `resource.state.collect` Job with an intentionally unregistered Adapter ID while both Core processes are live. The Job reaches Indeterminate with exactly one Attempt; the external-effect marker is present and exactly one matching Registry owner remains Indeterminate with infinite expiry. The selected Adapter does not exist, so no device command is possible.
- `phase3_d2_full_core_recovery_worker_fences_job_and_retains_owner_set` runs while Core A is stopped and Core B remains live. It seeds an expired direct Operation Run with an external-effect marker and three Resource owners. Core B's production Recovery Worker marks the Run and all three owners Indeterminate with infinite expiry and appends exactly one Recovery Audit event. Core B's production Job Worker is also given a Job targeting one of those Resources; it fails before the Job external-effect marker, with one Attempt and no Adapter dispatch. This is full-Core Worker evidence for peer Recovery and Job-versus-existing-Operation-owner exclusion. The Run and owner rows are seeded fixtures, so this is not evidence that a Core was killed during a real Apply.
- The multi-Resource handoff test injects a database trigger failure on the second Resource transfer. The Run row and first Resource transfer roll back; the original complete Job owner set and its generations remain unchanged.

**Not verified:**

- A simultaneous Job acquisition and direct Operations acquisition for the same Resource from two independently running full Core processes. The peer-Recovery test above starts with an existing direct Operation owner and proves a full Core Job Worker respects it; it does not race both acquisition transactions.
- Code-path inspection finds both contenders lock the same `resources` rows in sorted Resource-ID order before checking / inserting the unique `(tenant_id, resource_id)` ownership row. WorkPlan Job acquisition locks WorkPlan / Task / Job before those Resource rows; direct Operations locks its Plan before the same Resource rows; Job-to-Operation handoff also locks the Plan before the Resource set. This gives the competing paths a shared PostgreSQL serialization point, but remains code inspection until a two-Core simultaneous acquisition test demonstrates both outcomes.
- Exhaustive simultaneous distinct-Job / Job-versus-Operations contention across multiple Resource sets and multiple Core instances.
- Partial release attempts against every recovery and human-resolution entry point under multi-process contention.
- The actual-Core claim test above covers one Job versus another Core's Job Worker, not direct Operations acquisition. It uses one Resource and one read-only Handler; it does not establish multi-Resource Job-versus-Operations exclusion.

### B. Lease, Generation, and Fencing

**Verified:**

- Job lease expiry and generation takeover are exercised with two Worker instances. A stale Worker cannot commit its delayed result after a newer generation succeeds.
- Operation Run lease expiry after the external-effect marker is exercised while a fake Adapter call is outstanding. Recovery marks the Run and every Resource owner Indeterminate with infinite expiry. When the old executor resumes, its result write is rejected and it cannot release ownership.
- An expired Operation Run with no external-effect marker is recovered as a known pre-effect failure and its complete active owner set is released.
- Migration `0022` verifies monotonic Resource ownership Generation values and rejects a stale Generation update.
- Job-origin handoff and return increment Resource Generation. D.2-C also checks the complete set during phase transitions.

**Not verified:**

- A sustained race between a live lease renewal transaction and a separate Core's Recovery transaction over repeated lease boundaries.
- A long-running stress campaign with delayed SQL responses, database failover, or host clock changes. PostgreSQL time is authoritative in the implementation, but those infrastructure failure modes were not injected here.

### C. Core process stop / restart and Recovery

**Verified:**

- New direct Operations Recovery coverage runs `recover_expired_runs` concurrently in two independent OS processes sharing PostgreSQL. Their reported recovery counts sum to exactly one for the same expired Run.
- The old fake Adapter executor is allowed to resume after Recovery; stale result persistence is rejected and the full Indeterminate owner set remains.
- The pre-external-boundary Recovery path is covered separately and releases only the matching known-safe Run owner set.
- The independent Job Worker process test confirms that a shared queued Job is claimed and completed once under concurrent startup.
- The new full-Core process script confirms two actual Core instances can concurrently start, connect to one shared PostgreSQL database, complete startup migrations without conflicting schema changes, and serve `/readyz`. Core A was then SIGKILLed; its endpoint became unavailable, Core B remained healthy, and a restarted Core A returned to Ready with no pending migrations. The shared read-only Job claim was subsequently handled once across the two live Core Worker loops as described above.
- While Core A was stopped, `phase3_d2_full_core_recovery_worker_fences_job_and_retains_owner_set` waited for Core B's production Recovery Worker to recover a seeded expired direct Run. It observed the Run transition to Indeterminate, all three Resource owners retained with infinite expiry, one Recovery Audit event, and a Job against one owned Resource rejected before its external-effect marker. Core B remained Ready throughout; Core A restarted successfully afterwards.

The SIGKILL in the full-Core script occurred while Core A had no active Job or Operation Run. The peer-Recovery fixture proves Recovery by a surviving full Core process against an expired Run state, but the Run / owner rows are inserted by the test; it does not prove a Core crashed while executing a real Adapter operation. The existing separate-process Recovery test still exercises two Rust test-harness processes calling the Recovery service concurrently.

**Not verified:**

- Full Core SIGKILL / restart at each requested checkpoint: immediately after Job claim, after Job-to-Run handoff, after external-start marker commit, during Adapter execution, after Adapter completion but before result persistence, and during Verify / Rollback.
- Full Core crash / restart during an active Job or Operation Run, followed by Recovery by another complete Core instance. The existing process script SIGKILLs only an idle Core; the peer-Recovery fixture seeds the expired Run rather than creating it through a live Core execution.
- Full Core restart campaign at each requested Job / handoff / external-marker / Adapter / result-save / Verify / Rollback checkpoint.
- Real device or remote Adapter behavior during those crash points.

### D. Protection, Maintenance, Approval, Policy, and Discovery Authorization

**Verified:**

- Operations integration coverage serializes a Protection creation against Apply in both lock orders: Protection wins and Apply is rejected before Adapter execution, or Apply acquires ownership first and the concurrent Protection request is rejected.
- The D.2-C service path rechecks requester state, relevant Policy, Plan digest and Preview, separate human Approval, Discovery Authorization target binding, Effective Protection, Maintenance path, Job / Run leases, and the complete owner set before the external boundary.
- The Operations API integration test changes a Discovery Authorization target after Preview / Approval and confirms Apply, Verify, or Rollback does not reach the Adapter while the target fingerprint differs.
- Maintenance lifecycle integration covers scheduled start, active Protection, handover, end confirmation, and Protection release. WorkPlan / Protection integration checks owner conflicts and release behavior.
- `phase3_d2_job_authority_changes_after_handoff_block_external_boundary` revokes global and Resource-scoped `operations:apply` grants, expires a Plan Preview, changes the stored Plan digest while retaining the old Approval, disables the selected Discovery Authorization, and disables the initiating Principal after Job-to-Run handoff has committed and during the subsequent capability phase. Each changed authority or Plan control rejects the Job before backup or Apply; each Job / Attempt / Run is Failed without an external-start marker, no Apply / Verify / Rollback Adapter method runs, and the complete Resource owner set is released. The Resource-scoped case also verifies scoped allow, scoped deny precedence over global allow, and that scoped rules do not apply to tenant-wide checks. The expiry and digest cases confirm that the old digest-bound Approval cannot bypass either condition. `authorization_target_snapshot` now rechecks the persisted `enabled` flag at Preview and execution validation.
- `phase3_job_operations_atomic_handoff_integration` removes the requester's global `devices:backup`, `operations:verify`, and `operations:rollback` Allows, then grants those actions per Resource across both Job targets. The Apply path's pre-change Backup, Verify, and Rollback phases run using the matching scoped grants; the scoped rules do not authorize tenant-wide checks. Its deliberate Verify and Rollback failures still leave the complete Resource owner set Indeterminate for human resolution.
- `phase3_d2_job_phase_policy_revocation_after_handoff_blocks_phase_boundary` revokes the scoped Backup Allow after handoff and before Backup, the scoped Verify Allow after Apply, and the scoped Rollback Allow after a failed Verify. Backup revocation produces a pre-effect failed Run and releases the Resource. Verify / Rollback revocation is caught by `start_job_run` before the respective later Run is created; the preceding Apply (and Verify in the Rollback case) already crossed an external boundary, so the Job and complete Resource owner set remain Indeterminate. Each blocked phase's Adapter method is not called.
- `phase3_d2_job_policy_revocation_while_waiting_for_resource_lock_blocks_handoff` pauses the handler after Job Resource reservation, holds the target Resource row until the handoff transaction is visibly waiting, then commits deletion of the requester's global Apply Allow. The handoff's post-Resource-lock authority check rejects the now-revoked grant before inserting an Operation Run or calling an Adapter. Execution revalidation takes a shared lock on the requester Principal through the external-start marker transaction; Policy create/delete and user-disable mutations take the matching exclusive lock in their transaction.
- `phase3_d2_job_policy_revocation_while_execution_waits_for_resource_lock_blocks_external_start` lets the handoff complete, pauses the Adapter state read, then holds the Resource row until final pre-Backup authority revalidation is visibly waiting. Deleting the requester's global Apply Allow commits during that wait; after the row is released, the revalidation's shared Principal lock and fresh Policy check reject the operation before Backup and before the external-start marker. The existing Operation Run is marked Failed without an external marker and the complete ownership set is safely released.

**Not verified as a complete Job-execution race matrix:**

- Global and Resource-scoped `operations:apply` revocation, Preview expiry, changed Plan digest with a retained old Approval, Discovery Authorization disablement, and initiating-Principal disablement are covered after handoff. Resource-scoped `devices:backup`, `operations:verify`, and `operations:rollback` Allows are covered both for successful phase use and for post-handoff revocation before the relevant phase. Policy revocation while Job-to-Operation handoff and final pre-Backup execution revalidation wait for a Resource row are covered. Preview refresh racing handoff, other SQL-lock wait points, and more exhaustive phase-transition races remain unverified.
- Discovery Authorization retargeting during Job execution and a `config_change_allowed` transition from true to false still need separate race tests. The post-handoff disabled-target case is covered.
- Maintenance start / resume racing a Job-origin Apply across independent Core processes for the same Resource set.
- Preview refresh racing the Job Apply boundary is covered for a refresh paused before the Plan update lock; refreshes racing other Plan / Resource lock waits, Policy mutation at other SQL-lock wait points, and more exhaustive phase-transition races remain unverified.

The existence of checks in service code is not counted as integration proof for these concurrent state changes.

### E. Indeterminate state and human resolution

**Verified:**

- An uncertain Job-origin Rollback leaves every target Resource owned by the Indeterminate Operation Run with infinite expiry.
- A whole-Job `ConfirmNotApplied` is rejected when an earlier Apply in that same Attempt succeeded. This blocks replay that would ignore a known prior external effect.
- Job integration checks cover `ConfirmNotApplied`, `ConfirmSucceeded`, and `ConfirmFailed`, with explicit evidence and the required replay-risk acknowledgement for non-replayable work.
- Direct Operations recovery tests cover evidence validation, immutable resolution history, and explicit resolution before release.
- New D.2-C coverage submits two competing human `ConfirmFailed` resolutions concurrently. Exactly one transaction succeeds; the Job / Run resolves once and the complete owner set is released atomically.

**Not verified:**

- Independent-Core Recovery versus human Resolution races. The new competing human decisions run concurrently within the integration process; the separate-process Recovery test is a distinct scenario.
- Fault injection into partial owner release during each of `ConfirmNotApplied`, `ConfirmSucceeded`, and `ConfirmFailed` for Job-originated and direct Operations Runs.
- A full crash/restart between writing a human Resolution and its associated Audit / Outbox / owner-set transaction commit. PostgreSQL atomicity is relied upon; this crash boundary was not physically interrupted.

## 4. Adapter fencing boundary

Core's lease owner, Run lease Generation, and Resource ownership Generation fence database writes and later Core-controlled phases. They are not passed to a device as an enforced fencing token. The actual Adapter implementations were inspected; no external endpoint was found that accepts and enforces Marron's monotonic Generation.

| Adapter | External operation boundary | Endpoint fencing / deduplication | What is currently supportable |
|---|---|---|---|
| `linux-native` | `LinuxNativeAdapter.apply` validates the target and operation, then `execute_ip` starts local `ip` or `bridge` through `run_command`. Rollback starts a separate local command. | No fencing token, operation ID, or durable command deduplication is passed to the Linux kernel. `kill_on_drop(true)` and the command timeout can stop the local child process, but cannot prove that an already accepted kernel/network configuration change was not applied. | Resource binding limits the adapter to one local network namespace / Resource. It does not fence an already dispatched command or writers outside Marron. Any uncertain result after dispatch must remain Indeterminate. |
| `ansible-runner` | `run_playbook` starts `ansible-playbook` with a selected inventory / host limit and may execute arbitrary Playbook tasks over the configured connection. | No Generation token or request-deduplication key reaches the remote host or Ansible task. Killing the local process does not prove remote tasks stopped or were rolled back. Arbitrary Playbooks cannot be assumed idempotent. | The standard bridge currently cannot reach mutating Apply through this Adapter: `plan()` explicitly refuses a truthful Preview and `get_capabilities_for()` does not advertise `config.apply` / `config.validate`. The method's existence is not a mutating capability guarantee. |

No other concrete Adapter is registered by `default_registry()`. Test fakes are not external fencing implementations. No adapter-side fencing, device-enforced token, idempotency key, remote cancellation, or multi-host Adapter guarantee was demonstrated.

### Fencing design direction (not implemented)

A future mutating Adapter contract should receive the exact Run / phase operation ID, Tenant / Resource binding, and monotonic Resource Generation. Where supported, the device or a dedicated single-writer agent must persist the highest accepted Generation and reject older requests; it should also deduplicate a stable operation ID and expose queryable operation status. Merely checking the Generation in Core immediately before calling an Adapter is insufficient: an older Adapter can pass that check, pause, and submit after a newer owner has taken over.

For `linux-native`, a local agent could serialize Marron-originated operations and persist per-Resource fencing / deduplication state, but it would only fence calls routed through that agent. It cannot claim protection from NetworkManager, systemd-networkd, administrators, other processes, or any command path that bypasses it. For `ansible-runner`, generic fencing is not achievable for arbitrary Playbooks unless every target-side mutation is mediated by a token-aware agent / module with a defined idempotency contract. Neither proposal is currently implemented or verified.

For an Adapter / endpoint without enforced fencing and queryable completion, timeout, process death, lost connection, or missing result after dispatch must leave the complete owner set Indeterminate. Do not automatically replay the operation or release ownership. Require observation and authorized human reconciliation.

## 5. Remaining release gates

Before enabling a production mutating Job Handler, close these items with integration evidence:

1. Actual Core startup, Job-versus-Job claim arbitration, peer-Core Recovery of an expired direct Run fixture, and Job rejection against its existing three-Resource Operation owner set now have full-Core evidence. Still race direct Operations acquisition against Job acquisition, distinct Job owners, and multiple Resource acquisition sets across full Core processes.
2. Add Core stop / restart tests for a real active Job or Operation Run at each Job claim, Job-to-Run handoff, external-marker commit, Adapter execution, result-save, Verify, and Rollback checkpoint. The current peer-Recovery fixture does not kill a Core during a real operation. Assert complete owner retention or complete safe return, no duplicate phase execution, and no uncertain replay.
3. Race live lease renewal against peer-Core Recovery, including delayed SQL, stale Workers, and partial service failure.
4. Exercise Preview refreshes racing other Plan / Resource lock waits, Discovery Authorization retargeting / `config_change_allowed` revocation, Maintenance start / resume, other SQL-lock wait points, and more exhaustive phase-transition races. Global and Resource-scoped `operations:apply` revocation, Preview expiry, changed Plan digest with a retained old Approval, one stale Preview refresh losing to the Job Apply boundary, Discovery Authorization disablement, initiating-Principal disablement after handoff, scoped Backup / Verify / Rollback Allows across the Job phase path, revocation of those scoped grants after handoff, and Policy revocation during Resource-lock waits at both handoff and final pre-Backup revalidation are now verified.
5. Race peer-Core Recovery with `ConfirmNotApplied`, `ConfirmSucceeded`, and `ConfirmFailed`; fault-inject partial multi-Resource release and Core stop during Resolution / Audit / Outbox commit.
6. Define and verify an enforced Adapter / endpoint fencing contract for each future mutating Adapter. Until the endpoint rejects stale Generations and supports reconciliation, keep uncertain command outcomes Indeterminate and require human reconciliation; do not describe database fencing as device fencing.

## 6. D.2-D decision

**Do not enable or begin the production D.2-D mutating Handler yet.**

The PostgreSQL uniqueness, atomic multi-Resource handoff, stale Worker fencing, two-process test-harness Job claim, two-process test-harness Operations Recovery, Tenant boundary, one-time human resolution checks, and one real two-Core Job-versus-Job claim test passed. Two actual Core executables also started against one test database, one was SIGKILLed and restarted while its peer remained Ready, and the Core Job Worker loops retained one post-marker Indeterminate owner without replay. Resource-scoped Apply / Backup / Verify / Rollback authorization, post-handoff phase-grant revocation, Preview expiry, changed Plan digest with the former Approval retained, one Preview refresh racing the Job Apply boundary, and Policy revocation during Resource-lock waits at handoff and the external-start boundary now have focused PostgreSQL integration coverage. However, real Core Job-versus-direct-Operations acquisition, multi-Resource cross-owner contention, Recovery of an in-flight Run by a peer Core after process death, crash-at-checkpoint campaigns, other Preview refresh lock-wait races, Discovery Authorization retarget / `config_change_allowed` races, Maintenance races, and cross-Core human Resolution races remain unverified. Adapter-side fencing is also unverified and is not supplied by the current Core lease model.

The release gate can be reconsidered after the remaining items in Section 5 are tested and the supported Adapter execution guarantee is documented. The D.2-D implementation must continue to use existing human Approval and current Plan digest checks; it must not add arbitrary commands, automatic Approval, uncertain automatic replay, or automatic release of Indeterminate ownership.
