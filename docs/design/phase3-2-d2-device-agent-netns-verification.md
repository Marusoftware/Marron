# Phase 3.2-D.2 — Disposable Network Namespace Device Agent Verification

**Date:** 2026-12-13<br>
**Harness:** `scripts/test-device-agent-netns.sh` / `marron-device-agent-netns-harness`<br>
**Result:** Agent endpoint campaign passed; D.2-D remains blocked

## Purpose and isolation

The campaign exercises the actual Device Agent process, protected Unix socket, SQLite ledger, HMAC client calls, and `iproute2` command boundary. It creates a disposable user namespace and network namespace, then creates two dummy interfaces (`marron0` and `marron1`) inside that namespace. Each interface has a separate enrolled Resource Agent and a separate SQLite state store. The namespace is destroyed when the script exits.

The launcher records the original network namespace identity and refuses to continue if the campaign process remains in it. It checks effective `CAP_NET_ADMIN` before creating interfaces. All device mutations in the campaign target the two dummy interfaces. The test-only bypass for network-manager detection is feature-gated and also requires the Agent to observe a network namespace different from PID 1's namespace. Production mutation remains behind `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1`.

Run from the repository root:

```bash
bash scripts/test-device-agent-netns.sh
```

The script builds the dedicated harness with `device-agent-netns-tests`, enters the namespace using `unshare --user --map-root-user --net --fork`, creates the disposable interfaces, and starts the campaign. It does not fall back to the host namespace. On failure, private Agent state and logs are retained under `/tmp/marron-device-agent-netns-*`; on success, they are removed.

## Executed checks

| Check | Procedure and assertion | Result |
|---|---|---|
| Namespace isolation | The observed network namespace differed from the original host namespace; effective `CAP_NET_ADMIN` was present. Two dummy interfaces were created in the isolated namespace. | Passed |
| Initial command and duplicate operation | Apply MTU to Resource A; submit the exact same immutable operation again; inspect the wrapper log and interface state. The command reached `ip` exactly once. | Passed |
| Stale fencing | A different operation at the already reserved generation was rejected as `generation_conflict`; a lower generation was rejected as `stale_fence`. Neither reached `ip`. | Passed |
| Concurrent operations | Pause generation 21 before its `ip` call, submit generation 22 concurrently, and confirm it remains queued. Release generation 21; both complete in order and the final MTU is generation 22's value. | Passed |
| Restart after durable acceptance | Pause the Agent after the acceptance transaction commits but before dispatch, kill the Agent, restart it, and query the same operation ID. Startup resumes the accepted command exactly once. | Passed |
| Lost command response | Hold the HTTP handler after command completion but before its response. The Core-side client times out, queries status using the same operation ID, and returns the stored success. | Passed |
| Restart during device execution | Pause the direct `ip` wrapper after the kernel accepted the MTU update, confirm the durable status is `running`, and kill the Agent. On restart the operation becomes `unknown`; a higher generation is rejected as `resource_blocked`. A signed `confirmed_succeeded` resolution releases the fence, after which the next generation succeeds. | Passed |
| Two-Resource partial outcome | Resource A completes successfully. Resource B applies its change and is interrupted before recording completion; B restarts as `unknown` while A remains `succeeded` and both interface values remain independently observable. B's next generation stays blocked until signed reconciliation. | Passed |

The successful run reported:

```text
PASS: both Resource Agents are ready over protected Unix sockets
PASS: stale generations are rejected and duplicate operation IDs are idempotent
PASS: concurrent Resource commands serialize in generation order
PASS: an accepted command resumes after Agent restart with the same operation ID
PASS: a withheld HTTP response is reconciled by status lookup for the same operation ID
PASS: restart during a device write yields unknown, blocks later writes, and requires signed reconciliation
PASS: two independent Resources retain separate outcomes during a partial failure
All Disposable Network Namespace Device Agent checks passed.
```

The first unprivileged attempt created the user/network namespace and confirmed the namespace identity and capability bit, but the execution sandbox denied the namespace's netlink socket (`Cannot open netlink socket: Operation not permitted`). Re-running the same isolated script with the Codex execution approval completed the full campaign. The successful run used host namespace `net:[4026531833]` and disposable namespace `net:[4026534375]`; no host interface was targeted. The namespace was discarded on exit.

## Implementation added for the harness

- `src/device_agent_netns_harness_main.rs` provides `campaign` and child `agent` modes. The campaign provisions two independent Resource Agent databases and keys, starts real Agent child processes, signs requests through the same client functions used by Core, and checks kernel-visible MTU state.
- `src/device_agent.rs` has feature-gated checkpoints after durable acceptance and before the command response. They allow deterministic process termination and response withholding without changing production behavior when the feature is disabled.
- The test-only namespace network-manager bypass is available only with `device-agent-netns-tests`, explicit `MARRON_DEVICE_AGENT_TEST_ALLOW_ISOLATED_NETNS=1`, and a namespace identity different from PID 1's. Agent startup still requires `CAP_NET_ADMIN`.
- `scripts/test-device-agent-netns.sh` performs the namespace identity and capability checks before changing any interface, then creates only the two temporary dummy interfaces.

## Limits of this Agent-only campaign

This original campaign is endpoint and Core-client evidence. The harness calls the actual Core-side `submit_device_command`, `lookup_device_operation_status`, and `submit_device_resolution` functions against real Agent processes. It does not start a full PostgreSQL-backed Core HTTP server or Job Worker. The follow-on full Operations evidence is recorded in the section below.

- Agent `confirmed_not_applied` replay-link enforcement across a later full Core Apply, and broader Rollback action coverage.
- Job-origin human Resolution against real Agent command rows, partial multi-Resource Resolution failure injection, and full human Resolution / Audit / Outbox crash boundaries with real Agent endpoints.
- The remaining Resource / Maintenance / Discovery Authorization race matrix recorded in the release-gate verification document.

The harness does not enable mutation by default for the normal Core or Agent binaries. Do not treat this endpoint campaign as D.2-D release approval. No production network interface, real remote device, deployment database, commit, push, or merge was used.

## PostgreSQL Operations and Core process verification — 2026-12-14

The companion campaign `scripts/test-device-agent-operations.sh` now closes the former gap between the Agent-only harness and PostgreSQL-backed Operations. It starts a disposable PostgreSQL 18 container with a Unix socket mounted into the test, enters a disposable user / network namespace, creates eight dummy interfaces, and runs two real Core test-harness processes plus eight independent Device Agent processes. All Core commands use Resource-specific Linux Native bindings and the real UDS Agent client. The production mutation opt-in is set only inside these isolated test processes.

Run it from the repository root:

```bash
scripts/test-device-agent-operations.sh
```

| Check | Evidence | Result |
|---|---|---|
| Direct Operations partial Apply | One Agent executes the MTU write and is killed before it can persist completion; after restart its stable operation ID is `unknown`. The peer Agent succeeds. PostgreSQL retains both Resource owners as `indeterminate` with infinite expiry; command rows are one `indeterminate` and one `succeeded`; one `operations.run_indeterminate` Audit event is present. | Passed |
| Core restart Recovery | The test holds `operation_run_steps` behind a PostgreSQL table lock while both Agent commands execute, kills Core A before its Adapter result transaction can commit, releases the lock, and expires that Run lease. Core B's real Recovery Worker marks the Run, both Resource owners, and both outstanding Device Command rows `indeterminate`; both owners retain infinite expiry; one `operations.run_indeterminate_recovered` Audit event is present; no partial Run steps survived the killed transaction. | Passed |
| Job-origin partial Apply | A real WorkPlan / Task / Job API request triggers the opt-in test-only Job handler and actual Linux Native Agent commands. One endpoint becomes `unknown`, the peer succeeds, and PostgreSQL retains the Job, Run, both Resource owners, and per-Resource command outcomes. One `operations.job_run_indeterminate` Audit event and one `job.operations_indeterminate` Outbox event are present. | Passed |
| Apply / Verify / Rollback | Two real Agents apply MTU 1430 to separate dummy interfaces. Verify reads the live state successfully. Fenced Rollback commands restore both MTUs to 1500; PostgreSQL records two successful compensating command rows linked to their Apply operation IDs. | Passed |

The 2026-12-14 run completed with `1 passed; 0 failed`. The script removes the temporary PostgreSQL container and private namespace state on exit. The Core-to-Agent path and Core restart cases use actual Core and Agent processes; no host interface or real device is touched. This evidence verifies complete Resource owner retention when one endpoint becomes uncertain, including both direct and Job-origin Operations, and verifies peer-Core Recovery against the persisted `operation_device_commands` rows.

The new evidence does not close the remaining items above or approve production mutation. D.2-D stays blocked and `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS` remains unset for production Core and Agent processes.

## Device Identity / Epoch mismatch follow-up — 2026-12-19

The endpoint campaign now sends two additional correctly HMAC-signed commands through the normal Agent client functions. The first uses a different Device Identity in both the client enrollment context and signed envelope. The second uses a different Device Epoch. The enrolled Agent returned HTTP 403 for both requests. The harness queried the original enrollment's ledger and confirmed neither operation ID was persisted. It also re-read the `ip` wrapper log and confirmed the rejected requests caused no device command.

The complete `bash scripts/test-device-agent-netns.sh` run passed. It reported:

```text
PASS: both Resource Agents are ready over protected Unix sockets
PASS: duplicate and stale generations plus signed identity / epoch mismatches are rejected
PASS: concurrent Resource commands serialize in generation order
PASS: an accepted command resumes after Agent restart with the same operation ID
PASS: a withheld HTTP response is reconciled by status lookup for the same operation ID
PASS: restart during a device write yields unknown, blocks later writes, and requires signed reconciliation
PASS: two independent Resources retain separate outcomes during a partial failure
All Disposable Network Namespace Device Agent checks passed.
Namespace will be destroyed on exit; host networking was not modified.
```

The existing stale-generation case remains part of this run. A lower Resource Generation is rejected before device dispatch, same-generation reuse is rejected according to operation identity / digest rules, and duplicate delivery of the same immutable operation remains idempotent. The new Identity / Epoch requests prove endpoint enrollment binding for signed command envelopes. They do not exercise the full production Handler authorization cross-product.

The campaign uses only its disposable user / network namespace and dummy interfaces. The production mutation switches remain default-off outside explicit isolated test processes. D.2-D production release remains **Blocked** pending unresolved / corrupt Agent-ledger recovery, broader process-stop and Maintenance / Resolution boundaries, and infrastructure stress.
