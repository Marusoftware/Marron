# Phase 3.2-D.2 — Test-only Core Adapter Harness

**Status:** Implemented and exercised by the two-Core process campaign on 2026-12-12. Coverage includes the committed Job-to-Operation handoff before external start, Apply during Adapter dispatch and after Adapter completion / before result persistence, and Verify / Rollback during Adapter dispatch for both Job-origin and direct Operations execution.

**Purpose:** Exercise real Core process recovery at Operation phase boundaries without invoking a real device, host configuration, network operation, or arbitrary command.

## Isolation boundary

- The executable is `marron-core-test-harness`, built only with the explicit `test-core-harness` Cargo feature.
- Its Adapter registry contains only `marron-test-crash-gate`. It does not register Linux Native or Ansible.
- Production `marron-core` continues to register `adapters::default_registry()`. Its entrypoint supplies no additional Job handler, and the test-only handoff checkpoint is compiled only with `test-core-harness`.
- The harness registers its additional WorkPlan Job handler only when `MARRON_TEST_APPLY_JOB_HANDLER=enabled` is present. An absent variable leaves it disabled; any other supplied value is rejected. In the process campaign only Core A enables it. Core B has no test handler registration and continues running its normal Job and Operations Recovery workers.
- The test-only Job kind is `test.operations.phase`. Its `NonReplayable` handler validates the immutable WorkPlan Task / Job binding and Plan payload, reserves the complete WorkPlan Resource target set, and invokes the real Job-origin Apply, Verify, or Rollback service according to the Task payload's `phase` (`apply`, `verify`, or `rollback`; omitted means `apply`). It is never registered by production Core.
- The test Adapter accepts only the explicit Plan target binding `marron_test_adapter: phase3-2-d2-direct-apply-v1`, with matching Tenant and Resource IDs.
- The configured control directory must be a real directory with mode `0700`. It must contain `.marron-test-adapter-enabled` with mode `0600` or stricter and exact content `marron-test-only:phase3-2-d2-direct-apply-v1` followed by a newline.
- All Adapter methods use private-file coordination and synthetic JSON results. No process, shell command, device, network, host configuration, or remote endpoint operation is invoked.

## Adapter phase gates

- Apply writes `apply-entered-<pid>-<resource-id>.json`, waits for `apply-release-<pid>` to contain exactly `release` plus a newline, and returns a successful synthetic result.
- Backup returns a synthetic `saved_state` payload. It does not access or change device configuration.
- Verify writes `verify-entered-<pid>-<resource-id>.json` and waits for `verify-release-<pid>`.
- Rollback validates that the bridge supplied approved / change-allowed authorization and the synthetic Backup payload, then writes `rollback-entered-<pid>-<resource-id>.json` and waits for `rollback-release-<pid>`.
- The explicitly bound test Resource advertises `state.read`, `config.validate`, `config.apply`, `config.backup`, `config.verify`, and `config.rollback`. Other Resources receive no capabilities.
- The Apply completion checkpoint is separately opt-in through `MARRON_TEST_ADAPTER_POST_APPLY_GATE=enabled`. After `OperationsAdapterBridge::apply` returns its complete report and before `persist_step_results`, it writes `apply-completed-<pid>-<run-id>.json`, including Plan / Run IDs, the full Resource target list, and the number of successful report steps. It waits for `apply-completion-release-<pid>`. The production default build has no call site.
- The Job handoff checkpoint is separately opt-in through `MARRON_TEST_JOB_OPERATION_HANDOFF_GATE=enabled`. In the feature-gated `start_job_run` path, after the Job-to-Operation transaction commits the Run, Resource ownership transfer, and `operations.job_handoff_completed` Audit event, it writes `job-operation-handoff-entered-<pid>-<run-id>.json` and waits for `job-operation-handoff-release-<pid>`. It runs before the external-start marker and before Adapter dispatch. The production default build has no call site.

All marker files are created exclusively with private permissions and `sync_all`; gate release files must contain the exact release string followed by a newline. The process campaign uses a fresh private control directory for its disposable PostgreSQL run.

## Build and launch

Build the dedicated binary:

```bash
cargo build --locked --features test-core-harness --bin marron-core-test-harness
```

Prepare a private coordination directory:

```bash
control_dir="$(mktemp -d /tmp/marron-test-adapter.XXXXXX)"
chmod 700 "$control_dir"
printf '%s\n' 'marron-test-only:phase3-2-d2-direct-apply-v1' > "$control_dir/.marron-test-adapter-enabled"
chmod 600 "$control_dir/.marron-test-adapter-enabled"
```

Start the binary with `MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir"` and the isolated Core settings (`MARRON_DATABASE_URL`, `MARRON_LISTEN_ADDR`). Set `MARRON_TEST_APPLY_JOB_HANDLER=enabled` only on the Core process that must execute the test WorkPlan Job. Add one of the handoff or post-Apply gate variables only to the process under test. Keep the test database disposable and the test target binding explicit.

## Verified two-Core process campaign

Run:

```bash
bash scripts/test-core-processes.sh
```

The script first checks production Core process recovery, shared Job claiming, distinct Job Resource contention, and both acquisition orders between a production Job and direct Operations. It then stops the production Cores and runs the following cases with two test-harness Core processes sharing the disposable PostgreSQL database:

| Crash point | Origin | Recovery evidence |
|---|---|---|
| Committed Job-to-Operation handoff, before external start / Adapter dispatch | Job | Run `failed`, Job `retry_waiting`, Attempt `lease_lost`; one `operations.job_run_failed_before_external_start` Audit event; the full Resource owner set released; Adapter was not entered; stale result write affected 0 rows. |
| Inside Apply Adapter method | Job and direct Operations | Run (and Job for Job-origin) `indeterminate`; both Resource owners retained `indeterminate` with infinite expiry; one Recovery Audit event; no Apply step result; stale write affected 0 rows. |
| Complete Apply Adapter report returned, before Run step persistence | Job and direct Operations | The completion marker records both target Resources and two successful report steps; PostgreSQL still shows Run `running` and zero `operation_run_steps` before SIGKILL. Peer Recovery retains both owners Indeterminate with infinite expiry, emits one Recovery Audit event, and rejects the stale write (0 rows). Job-origin Recovery also marks the Job Indeterminate and Attempt `lease_lost`. |
| Inside Verify Adapter method, after successful synthetic Apply / Backup | Job and direct Operations | Run (and Job for Job-origin) `indeterminate`; both owners retained Indeterminate with infinite expiry; one Recovery Audit event; no Verify result; stale write affected 0 rows. |
| Inside Rollback Adapter method, after successful synthetic Apply / Backup | Job and direct Operations | Run (and Job for Job-origin) `indeterminate`; both owners retained Indeterminate with infinite expiry; one Recovery Audit event; no Rollback result; stale write affected 0 rows. |

For every case Core A is SIGKILLed only after the test observes the relevant fsynced checkpoint marker and verifies the durable pre-crash state. Core B's actual Recovery worker performs reconciliation and remains Ready. Core A is restarted after each crash. The test does not treat database lease fencing as endpoint-side fencing; no real endpoint is involved.

Exact IDs and full gate evidence are recorded in [`phase3-2-d2-release-gate-verification.md`](./phase3-2-d2-release-gate-verification.md). The complete successful campaign on 2026-12-12 included all cases in the table plus the production-Core checks. D.2-D remains blocked pending heartbeat-vs-Recovery races, human-Resolution-vs-Recovery / partial-release tests, broader multi-Core Resource-set and Maintenance / Discovery Authorization races, and enforced fencing / idempotency / queryable completion at each future mutating endpoint.
