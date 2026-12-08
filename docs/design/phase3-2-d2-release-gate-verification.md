# Phase 3.2-D.2 — Release Gate Verification

**Date:** 2026-12-08  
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
| `cargo test --all-targets --locked` | 63 passed, 0 failed, 25 ignored |
| `bash scripts/test-integration.sh` | All 22 configured PostgreSQL 18 integration cases passed |
| `git diff --check` | Passed for the final patch |

One initial parallel invocation of the standard suite failed in the unrelated Ansible capability test `ansible_runner_reads_one_selected_host_and_verifies_observed_mtu`. That test passed when run alone and passed again in the subsequent complete standard-suite run. No Adapter implementation was changed for this transient result.

## 3. Gate coverage

### A. Multiple Core / Worker contention

**Verified:**

- `resource_execution_ownerships` uses `(tenant_id, resource_id)` as its unique owner key. The Migration `0022` integration check confirms a competing Job cannot insert a second owner and stale Resource Generation updates are rejected.
- Migration `0022` coverage now also attempts to attach a Resource belonging to Tenant B to a Job belonging to Tenant A. PostgreSQL rejects the cross-Tenant owner row.
- D.2-C coverage runs two handoff attempts against the same Job while the first Apply is held at the fake Adapter. The second handoff is rejected, the single active Run retains the full Resource set, and the prior Job Worker cannot reacquire those Resources.
- New test `phase3_d2_shared_postgres_job_claim_across_processes` starts two independent OS processes against the same PostgreSQL database and releases them to claim one queued Job together. Exactly one process enters the Handler, the other returns Idle, and the Job has one successful Attempt.
- The multi-Resource handoff test injects a database trigger failure on the second Resource transfer. The Run row and first Resource transfer roll back; the original complete Job owner set and its generations remain unchanged.

**Not verified:**

- A Job acquisition competing with a direct Operations acquisition for the same Resource from two independently running full Core processes.
- Exhaustive simultaneous distinct-Job / Job-versus-Operations contention across multiple Resource sets and multiple Core instances.
- Partial release attempts against every recovery and human-resolution entry point under multi-process contention.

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

These are process-level database coordination tests. They expire leases and invoke the actual Recovery service from separate test processes; they do not kill and restart the complete Marron Core executable.

**Not verified:**

- Full Core SIGKILL / restart at each requested checkpoint: immediately after Job claim, after Job-to-Run handoff, after external-start marker commit, during Adapter execution, after Adapter completion but before result persistence, and during Verify / Rollback.
- A restart campaign involving multiple complete Core instances, each running its normal Job Worker, Operations Recovery, WorkPlan projection, and HTTP server loops.
- Real device or remote Adapter behavior during those crash points.

### D. Protection, Maintenance, Approval, Policy, and Discovery Authorization

**Verified:**

- Operations integration coverage serializes a Protection creation against Apply in both lock orders: Protection wins and Apply is rejected before Adapter execution, or Apply acquires ownership first and the concurrent Protection request is rejected.
- The D.2-C service path rechecks requester state, relevant Policy, Plan digest and Preview, separate human Approval, Discovery Authorization target binding, Effective Protection, Maintenance path, Job / Run leases, and the complete owner set before the external boundary.
- The Operations API integration test changes a Discovery Authorization target after Preview / Approval and confirms Apply, Verify, or Rollback does not reach the Adapter while the target fingerprint differs.
- Maintenance lifecycle integration covers scheduled start, active Protection, handover, end confirmation, and Protection release. WorkPlan / Protection integration checks owner conflicts and release behavior.

**Not verified as a complete Job-execution race matrix:**

- Disabling the initiating Principal immediately before the Job's external-effect marker.
- Mutating or revoking the exact Policy grants while a Job waits between handoff and external dispatch.
- Disabling or changing Discovery Authorization scope immediately before dispatch through the Job-originated path.
- Maintenance start / resume racing a Job-origin Apply across independent Core processes for the same Resource set.
- Preview expiry and a changed Plan digest racing an already running Job phase, plus an explicit test that an old Approval cannot authorize the changed digest through this path.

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

The fake Adapter proves that Core checks its persisted lease, Run state, and ownership Generation before later database writes and before subsequent Core-controlled steps. It does not prove that an external device stops or rejects a command after an Adapter has already submitted it.

No adapter-side fencing protocol, device-enforced fencing token, command cancellation guarantee, or multi-host Adapter execution guarantee was demonstrated. If a remote endpoint accepts a command and the result becomes uncertain, the only verified safe behavior is to keep the full Resource owner set Indeterminate and require observation plus an authorized human resolution. This is not adapter-side fencing.

## 5. Remaining release gates

Before enabling a production mutating Job Handler, close these items with integration evidence:

1. Start two or more complete Core processes against one PostgreSQL database. Exercise direct Operations and Job acquisition against the same Resource and multi-Resource sets.
2. Add process-stop / restart tests at the listed Job, handoff, external-marker, Adapter, Verify, and Rollback checkpoints. Assert complete owner retention or complete safe return, no duplicate phase execution, and no uncertain replay.
3. Race lease renewal against Recovery using independent full Core processes, including delayed and stale workers.
4. Cover Principal disablement, Policy mutation, Approval / Preview invalidation, Discovery Authorization disablement / retargeting, and Maintenance start / resume at the Job external-effect boundary.
5. Race Recovery with each human resolution choice across processes, and fault-inject attempts to release only part of a multi-Resource owner set.
6. Define and verify the supported Adapter/device fencing contract for each mutating Adapter. Until a device-side guarantee exists, keep uncertain command outcomes Indeterminate and require explicit reconciliation; do not describe database fencing as device fencing.

## 6. D.2-D decision

**Do not enable or begin the production D.2-D mutating Handler yet.**

The PostgreSQL uniqueness, atomic multi-Resource handoff, stale Worker fencing, two-process Job claim, two-process Operations Recovery, Tenant boundary, and one-time human resolution checks passed. However, independent processes were test-harness processes rather than complete Core deployments. Cross-Core Job-versus-direct-Operations acquisition and full Core kill/restart scenarios remain unverified. Adapter-side fencing is also unverified and is not supplied by the current Core lease model.

The release gate can be reconsidered after the remaining items in Section 5 are tested and the supported Adapter execution guarantee is documented. The D.2-D implementation must continue to use existing human Approval and current Plan digest checks; it must not add arbitrary commands, automatic Approval, uncertain automatic replay, or automatic release of Indeterminate ownership.
