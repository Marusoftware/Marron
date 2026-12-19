# Phase 3.2-D.2 — Device-side Fencing Design

**Status:** Core-to-Agent path implemented; endpoint-only and PostgreSQL-backed Operations campaigns passed; release hardening remains incomplete<br>
**Updated:** 2026-12-19<br>
**Scope:** Mutating Operations Adapter calls for one Resource at a time<br>
**Release gate:** D.2-D remains blocked until a concrete endpoint implements and passes this contract

## 1. Decision summary

Marron's PostgreSQL ownership registry fences Core database writes and later Core phases. It does not currently fence a command that has already crossed the Adapter boundary. A Core process can lose its Job or Operation lease while an external command is still running, and terminating the local Adapter process does not prove that the remote or kernel-side effect stopped.

Every future mutating Adapter must dispatch through a Resource-bound endpoint that durably validates a monotonic Resource ownership generation and a stable operation identity. The endpoint must serialize mutations for that Resource and make the generation check effective at the point where each configuration change is committed. A check performed only by Core, in an Ansible controller, or immediately before starting a shell process is insufficient.

The first implementation target is a small Marron Device Agent for Linux Native. The Core dispatch, status lookup, human reconciliation path, and PostgreSQL-backed multi-Resource Operations integration now exist. Linux Native mutation stays unavailable by default and requires explicit `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1` opt-in in a controlled verification environment. Generic Ansible Playbooks remain read-only; mutating support requires a constrained remote module or agent through which every write is mediated.

### Implementation progress — 2026-12-13

The endpoint and initial Core integration now exist in `src/device_agent.rs`, `src/operations/`, and the `marron-device-agent` binary:

- A per-Resource SQLite state store uses WAL and `synchronous=FULL`. Provisioning is explicit and refuses to overwrite an existing database. Startup refuses a missing database, incompatible schema version, enrollment mismatch, unsafe database / key permissions, or a second process holding the same state store.
- A protected Unix domain socket exposes signed command submission, operation status, and signed human-resolution endpoints. Command envelopes bind tenant, Resource, device identity / epoch, Operation Run, operation and step IDs, phase, Resource ownership generation, plan and intent digests, actor, and acceptance window.
- The Agent serializes one Resource's commands, persists the accepted operation and monotonic generation before dispatch, rejects stale / reused generations, and deduplicates a retry by its immutable operation ID and content. A persisted `accepted` operation resumes with the same ID after restart.
- The `ip` / `bridge` child receives Linux `PR_SET_PDEATHSIG=SIGKILL` before it can start. This makes an abrupt Agent process death terminate the direct mutation process; a parent-PID check closes the fork-to-`prctl` race. The command remains conservatively `unknown` after a dispatch-boundary crash because this signal cannot prove whether the kernel change already completed.
- A process restart converts an interrupted `running` command to `unknown`, preserving the active Resource fence. A command timeout or non-zero command result also remains `unknown`. New Apply commands remain blocked until a signed reconciliation records `confirmed_succeeded` or `confirmed_not_applied`; Rollback must use a newer generation and reference a succeeded Apply. A new Apply may carry `retries_operation_id` only when it links to a prior Apply resolved as `confirmed_not_applied`, with the same Resource enrollment, Plan digest and intent digest, and a lower ownership generation.
- The Linux production Adapter advertises `config.apply` / `config.rollback` only when `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1`, the matching Resource enrollment config and protected shared key are present, and the local Agent health endpoint is available. The mutation method independently enforces the opt-in. Direct production `ip` / `bridge` mutation remains disabled; the fenced UDS path is the only mutation path. Read-only discovery and state collection remain available.
- Core migration `0024_operation_device_commands` persists one stable command UUID, Resource Plan Step, device identity / epoch, plan and intent digests, phase, and exact Resource ownership generation for every Linux Native target. Direct and Job-origin Apply / Rollback create the complete command set in the same PostgreSQL transaction as the external-start marker, before the Adapter is called.
- `AdapterExecutionRequest` carries the immutable per-Resource command fences. The Linux Native Adapter advertises mutations only when the matching Resource enrollment config exists and its local Agent socket is healthy. Apply / Rollback use HMAC-signed envelopes over the Unix socket; the Agent remains responsible for the durable generation check and deduplication.
- The production Operations bridge rejects any mutating Adapter request that has no durable per-Resource fencing record. Unfenced execution remains available only to the isolated unit-test path and the explicitly feature-gated Core crash harness. Ansible stays read-only.
- If the command response is lost, Core queries the same operation ID. If the Agent cannot establish a terminal state, the Adapter returns an indeterminate result. Partial results are retained per Resource, while the Operation Run and its complete Resource owner set remain Indeterminate.
- Human Run resolution checks every Resource command against its enrolled Agent, rejects contradictory decisions or active commands, and sends signed endpoint resolution for `unknown` operations before Core releases the owner set. Agent resolution retries are idempotent for the same actor, decision, rationale, and evidence digest.
- Core persists the per-Resource human `resolution_decision`. A subsequent Apply links `retries_operation_id` only to the most recent same-Resource Apply with matching Plan and Intent digests that was confirmed not applied. Agent-side replay checks remain authoritative. An Agent command rejected before dispatch can also receive a signed not-applied audit resolution without changing its already-released endpoint fence.

This is an initial Core-to-Agent execution path, not a release-ready endpoint guarantee. The normal production Core still withholds mutation unless a Resource has an enrolled, reachable Agent; the new path is enabled only for the narrowly supported Linux Native operations. Core's background lease recovery marks outstanding command records Indeterminate and retains the full owner set; endpoint status is queried during immediate lost-reply handling and authorized human resolution. A failed partial Run with an unknown Resource requires explicit per-Resource evidence. Fenced Rollback intent construction currently supports MTU, link state, and Bridge VLAN filtering; the Bridge VLAN filtering extension is not yet covered by a new verification campaign. Address and Bridge VLAN membership Rollback remain unavailable. **D.2-D remains blocked.**

### Full PostgreSQL Operations evidence — 2026-12-14

[`phase3-2-d2-device-agent-netns-verification.md`](./phase3-2-d2-device-agent-netns-verification.md) now records a second campaign using `scripts/test-device-agent-operations.sh`. Unlike the Agent-only campaign above, it starts two Core OS processes and eight independently enrolled Device Agents against disposable PostgreSQL, with eight dummy interfaces inside a disposable network namespace. The following real Linux Native Operations paths passed:

- Direct two-Resource Apply where one Agent executes the interface mutation, crashes before completion persistence, restarts as `unknown`, and its peer succeeds. PostgreSQL retains both Resource owners Indeterminate with infinite expiry, with one Device Command Indeterminate and the other succeeded.
- Core A process death while its Apply result transaction is blocked on `operation_run_steps`. After releasing the test lock and expiring the killed Run lease, Core B's actual Recovery Worker reconciles the durable command rows, retains both owners Indeterminate with infinite expiry, marks both outstanding command rows Indeterminate, and records one Recovery Audit event.
- Job-origin partial Apply through the real WorkPlan / Task / Job API and Job-to-Operation path. One Agent becomes unknown while the peer succeeds; the Job, Run, both owners, Audit, Outbox, and per-Resource command rows reconcile to the expected Indeterminate result.
- Apply / Verify / Rollback against two healthy Agent endpoints. Apply sets both dummy interface MTUs to 1430; Verify reads the state; Rollback submits two fenced compensating commands and restores both interfaces to MTU 1500.

The command and Core process evidence closes the former gap for multi-Resource owner retention and peer Recovery against real `operation_device_commands`. It does not prove safety for writers that bypass the Agent. Human Resolution against real Job-origin command rows, partial Resolution rollback faults, enrollment replacement, broader Rollback actions, and the remaining Resource / Maintenance / Discovery Authorization matrix remain open. **D.2-D remains blocked.**

### Disposable namespace endpoint evidence — 2026-12-13

The initial Agent campaign in [`phase3-2-d2-device-agent-netns-verification.md`](./phase3-2-d2-device-agent-netns-verification.md) passed. It used two separately enrolled Agent processes, SQLite stores, keys, protected Unix sockets, and two dummy interfaces inside a disposable user / network namespace. It verified monotonic generation rejection, same-operation deduplication, serialized concurrent commands, recovery of an accepted command after restart, Core-client status lookup after a withheld response, `running` to `unknown` recovery after an interrupted device write, signed resolution before the next generation, and independent Resource outcomes during a partial failure. All device mutations were limited to those disposable dummy interfaces.

This result covers the Agent endpoint and the Core UDS client functions. The follow-on 2026-12-14 campaign below adds the PostgreSQL-backed Operations Run, full owner-set, Core Recovery, Job-origin partial failure, and Rollback evidence. It does not complete the Job-origin Resolution / Audit / Outbox crash matrix. The endpoint matrix is therefore partially verified, and **D.2-D remains blocked**.

## 2. Current implementation boundary

The current code already creates a monotonically increasing `resource_execution_ownerships.ownership_generation` when ownership is acquired or transferred. Job-to-Operation handoff verifies the complete Resource set and records each Resource ID and generation in Audit / outbox data. The Job external-start marker also records the complete generation set.

Migration `0024_operation_device_commands` now records the exact generation and stable operation / step IDs per Resource. Direct and Job-origin external-start transactions create the complete command set atomically with the external-start boundary. `AdapterExecutionRequest.device_commands` carries the immutable fence map, and the Operations bridge passes the matching fence to each Resource's `apply_with_fencing` / `rollback_with_fencing` method.

The production Linux Native Adapter now advertises `config.apply` / `config.rollback` only when explicit mutation opt-in is enabled, it can load the matching Resource's Agent enrollment config and protected shared key, and it can connect to its health endpoint. The old direct `ip` / `bridge` mutation path remains compiled only for isolated unit tests. Read-only discovery remains active. The fenced production path builds a signed command and invokes the per-Resource Agent over its Unix socket.

Ansible currently refuses to provide a truthful side-effect-free Preview for arbitrary Playbooks. Its Resource-scoped capabilities omit `config.validate` and `config.apply`; keep that fail-closed behavior. A future controller-side pre-task or Ansible Check Mode is not a fencing mechanism because arbitrary Playbook tasks can mutate the device outside the check.

### Discovery Authorization concurrency boundary — 2026-12-15

Preview commit and the direct / Job external-start transactions re-read selected Discovery Authorizations after acquiring sorted Resource row locks. The snapshot query holds each selected Authorization row with `FOR SHARE` until its transaction commits, so a concurrent retarget or permission revocation cannot slip between the final check and the Plan / Run or external-start boundary. The direct Operations external-start transaction repeats the check in the same transaction that records `external_started_at` and creates the Device command rows. This is implemented code; the broader multi-Plan / multi-Run race matrix still needs dedicated concurrent PostgreSQL evidence.

## 3. Identity and command envelope

Each per-Resource mutation must carry the following immutable envelope. The envelope is persisted by Core before the external-start marker and is authenticated between Core and the endpoint.

| Field | Purpose |
|---|---|
| `schema_version` | Version the signed protocol and permit explicit compatibility rejection. |
| `tenant_id`, `resource_id` | Bind the request to one Marron tenant and one canonical Resource. |
| `device_identity` | Bind the Resource to the enrolled device / agent identity. |
| `device_epoch` | Provisioning epoch changed only during explicit re-enrollment or device replacement; prevents an old agent database from silently accepting a reset generation sequence. |
| `operation_run_id` | Link the command to the immutable Marron Operation Run. |
| `operation_id` | Stable UUID persisted before first dispatch and reused for every transport retry or status query for this exact command. |
| `phase` | `apply` or `rollback` for mutations. Verify is read-only and does not advance the mutation fence. |
| `step_id` | Stable identity for one Resource-scoped Adapter step. It remains unchanged across retries. |
| `ownership_generation` | The monotonic generation allocated for this Resource in the shared ownership registry. |
| `plan_digest` | Bind the command to the approved immutable Operations Plan. |
| `intent_digest` | Digest of the canonical Resource-specific mutation, including its target and desired state. Same-generation retries must match it exactly. |
| `actor_principal_id` | Preserve who initiated or approved the command for endpoint audit. |
| `compensates_operation_id` | For Rollback, identify the successfully completed Apply being compensated. |
| `retries_operation_id` | For a new Apply after a human-confirmed not-applied outcome, link the new operation ID to the prior resolved Apply. |
| `issued_at`, `expires_at` | Limit the acceptance window for a command that has not yet been durably accepted. These timestamps do not replace the generation check. |
| `request_signature` | Authenticate the envelope and prevent tampering or cross-tenant / cross-Resource replay. Prefer mutually authenticated transport plus a signed canonical payload. |

`operation_id` and `step_id` must be generated and committed with the Run's per-Resource execution records in the same database transaction as the `external_started_at` marker. Dispatch begins only after that transaction commits. A transport retry reuses those IDs and the same generation; a deliberate replay after `confirmed_not_applied` uses a new operation ID, a higher generation, and `retries_operation_id` pointing to the prior resolved command. It must never manufacture a new identity to get past a timeout. Secrets and credentials are resolved separately and must not be copied into the durable command record or its digest in plaintext.

The endpoint must reject a request whose tenant, Resource, device identity, epoch, plan digest, or signature does not match its enrollment and accepted command record. A network address or Ansible inventory alias is not a device identity.

## 4. Endpoint durable state

The endpoint keeps a durable record for each enrolled Resource. A minimal logical schema is:

```text
resource_fence_state
  tenant_id
  resource_id
  device_identity
  device_epoch
  highest_accepted_generation
  active_operation_id       nullable
  active_intent_digest      nullable
  updated_at

device_operations
  operation_id               primary key within device identity
  operation_run_id
  step_id
  tenant_id
  resource_id
  device_epoch
  ownership_generation
  plan_digest
  intent_digest
  phase
  status                     accepted | running | succeeded | failed | unknown
  accepted_at
  started_at
  completed_at
  result_digest              nullable
  result_summary             bounded, redacted, nullable
```

The durable store must survive agent restart and ordinary host restart. For a local Linux agent, SQLite with WAL, `synchronous=FULL`, protected file permissions, and storage on a persistent local filesystem is a reasonable first implementation. The agent must fail closed when its state store is missing, corrupt, rolled back, or unavailable. It must not initialize an empty fence database automatically for a previously enrolled Resource. Re-enrollment creates an explicit new `device_epoch` through an authenticated administrative operation.

Persist the accepted generation and operation identity before reporting `accepted` or starting a device mutation. Persist every state transition and the final result before returning the terminal response. Store bounded, redacted summaries and hashes; never store credentials or raw secret-bearing command output.

## 5. Acceptance and fencing rules

The endpoint processes requests through one serialized mutation queue per Resource. The durable generation record and the mutation executor must share this serialization boundary.

| Incoming request | Endpoint behavior |
|---|---|
| `generation < highest_accepted_generation` | Reject as `stale_fence`. Do not run any command. |
| Same generation, same `operation_id`, same `intent_digest` | Return the existing operation state or result. Do not dispatch a second copy. |
| Same generation with another operation ID or intent digest | Reject as `generation_conflict`. |
| Greater generation, no unresolved operation | Durably reserve the new generation and operation identity, then execute it in the Resource queue. |
| Greater generation while an earlier operation is running or unknown | Do not run concurrently. Wait for the earlier operation to reach a reconciled terminal state, or keep the Resource blocked for human reconciliation. Do not silently label a possibly applied operation as superseded. |

The endpoint must check the active generation at the commit boundary for each irreversible configuration step. A request accepted by a network listener must not later mutate the device after a newer generation has been accepted. A single-writer executor provides the required serialization: it completes or reconciles the active step before advancing the generation and starting another mutation. A generation comparison made only before spawning `ip`, `bridge`, SSH, or Ansible is not sufficient.

For the first Linux implementation, the agent must be the only Marron-authorized writer for the managed network configuration scope. It holds a Resource-scoped mutation lock for the complete command sequence, checks its durable generation immediately before each step, and never overlaps commands for the same Resource. A newer generation cannot overtake a command already inside that critical section. The agent must record the outcome or `unknown` before releasing the Resource queue.

This guarantee has an explicit trust boundary. Root, console access, another privileged agent, NetworkManager, systemd-networkd, or an administrator can bypass Marron's agent unless the managed configuration scope is configured so all Marron-authorized writes go through it. Such outside changes are drift / conflict inputs; the agent cannot claim to fence a writer that bypasses it. The first release should protect a narrowly defined Marron-managed interface / bridge / VLAN scope and fail closed when a competing manager is active.

## 6. Lost replies, restart, and reconciliation

Core uses the stable `operation_id` to query endpoint status after a timeout, connection loss, or malformed command response. The UDS client sends a signed `/v1/status` request for the same ID; it never retries the mutation with a new identity. A response distinguishes `accepted`, `running`, `succeeded`, `failed`, and `unknown`, and includes the accepted generation, operation ID, intent digest, and result digest. After a Core process restart, lease recovery conservatively marks all outstanding Core command rows Indeterminate; an authorized human resolution then queries every Resource Agent before any Core owner is released.

On agent startup, every record left `running` is reconciled against actual device state before another mutation for that Resource is admitted. If the agent can prove that the desired state is present, it may complete the same operation record as `succeeded`. If it can prove that no effect occurred, it may mark it `failed` / `not_applied`. If it cannot distinguish partial application from no application, mark it `unknown` and block later mutations for that Resource until a trusted reconciliation or human decision resolves it.

An `unknown` response is never permission to replay with a new ID or generation. Core retains the complete Resource ownership set as Indeterminate, and normal Job / Operation recovery continues to reject new owners. A human may confirm success, confirm not applied, or confirm a partial / failed Run. Core checks all Resource Agent statuses first, rejects contradictory or still-active states, and sends a signed endpoint resolution for each `unknown` command before committing the Core resolution. For a Run-level `confirmed_failed` decision that includes unknown Agent commands, the evidence must carry an explicit decision for each unknown Resource:

```json
{
  "device_operation_resolutions": [
    {
      "resource_id": "<resource-uuid>",
      "decision": "confirmed_not_applied"
    },
    {
      "resource_id": "<another-resource-uuid>",
      "decision": "confirmed_succeeded"
    }
  ]
}
```

## 12. Replacing an Agent with unresolved commands

The operator procedure for transferring a stopped Agent while preserving unresolved command history is documented in [`phase3-2-d2-device-agent-unresolved-command-handover.md`](./phase3-2-d2-device-agent-unresolved-command-handover.md). A same-identity move requires the complete SQLite state-store set and the identical shared key, device identity, and epoch. Physical device replacement or a lost / corrupt Agent ledger still has no safe import or high-water recovery implementation; keep the complete Resource owner set Indeterminate until a reviewed recovery procedure exists.

Only unknown Agent commands may appear in this array. Each listed Resource must be resolved as `confirmed_succeeded` or `confirmed_not_applied`; these endpoint decisions can differ while the overall Operation Run is still recorded as failed. The evidence is hashed into the signed endpoint resolution. A replay after `confirmed_not_applied` gets a new command identity and a higher Resource generation; the existing Agent protocol requires the replay to link to the resolved prior Apply.

There is no generic exactly-once guarantee for shell commands or arbitrary remote Playbooks. Stable identity plus endpoint deduplication ensures that repeating the same request does not start a second command. It does not make a multi-command device configuration atomic. The endpoint must either use operations that are naturally idempotent and verify their resulting state, or preserve `unknown` and require reconciliation.

## 7. Apply, Verify, Rollback, and multiple Resources

- **Apply:** allocate one stable command record per target Resource, each with that Resource's current ownership generation. Persist all command records in the same transaction as the external-start marker; dispatch only after that transaction commits.
- **Verify:** read-only. It queries the Resource and, where useful, the endpoint's durable operation record. It does not acquire a newer mutation generation or clear an unresolved command.
- **Rollback:** a new mutation with its own stable operation ID and a strictly newer ownership generation for each Resource. It links to the Apply operation it compensates. Never dispatch Rollback automatically while Apply is Indeterminate; first reconcile the Apply outcome and retain Resource ownership until that decision is complete.
- **Multiple Resources:** there is no cross-device atomic commit. Each Resource step is independently fenced and deduplicated. The Operation Run is successful only when every required Resource step reaches the required terminal state. A partial result or an unreachable endpoint leaves the complete owner set Indeterminate until the whole Run is reconciled; do not release only the Resource whose endpoint responded.

Because the current Operations bridge invokes the DeviceAdapter one Resource at a time, a first implementation can use a list of per-Resource command envelopes in `AdapterExecutionRequest` and pass one envelope into each `AdapterRequest`. Keep the Resource ID, generation, operation ID, and intent digest together; never use the Job generation or Operation Run lease generation as a substitute for the Resource ownership generation.

## 8. Adapter and Core implementation sequence

1. **Initial implementation complete:** Migration `0024_operation_device_commands` adds durable per-Resource operation IDs, Plan Step IDs, digests, device enrollment identities, and ownership generations. Direct and Job-origin Apply / Rollback persist all rows in the external-start transaction before dispatch.
2. **Initial implementation complete:** `AdapterExecutionRequest.device_commands` carries the immutable Resource fences. Linux Native requires a fence for fenced Apply / Rollback; the generic trait defaults fail closed when an Adapter has not implemented fencing.
3. **Initial implementation complete:** The Core client loads a protected per-Resource enrollment file, signs a bounded envelope, sends it over the local Unix socket, and checks status by the same operation ID when the command response is lost. Off-host transport remains unsupported.
4. **Agent foundation implemented; deployment hardening remaining:** `src/device_agent.rs` implements the per-Resource SQLite store, UDS protocol, HMAC envelope validation, serialized dispatch, stale-generation rejection, stable operation deduplication, accepted-operation restart resume, `unknown` recovery, and signed human resolution. The Linux command allowlist is intentionally narrow. Disposable namespace and PostgreSQL-backed Operations campaigns now exercise the endpoint and Core boundary; the Agent is not yet proven to be the only configured writer for a deployed network scope.
5. **Initial implementation complete:** Lost-reply handling queries the same operation ID. Core lease recovery and multi-Resource partial results retain the full owner set Indeterminate; human resolution queries every Agent and signs endpoint reconciliation before releasing owners.
6. **Production safety updated:** Linux Native `config.apply` / `config.rollback` are advertised only for a Resource with a reachable enrolled Agent. The direct production mutation path remains disabled. Keep the capability withheld until the endpoint verification matrix and release gates pass. Read-only capabilities remain available.
7. **Still required:** Keep Ansible mutating capabilities disabled. A future integration must route every protected write through the same Device Agent or a constrained remote module backed by an equivalent durable fence store; arbitrary Playbooks and unrestricted shell modules cannot claim this contract.

## 9. Required endpoint verification matrix

| Scenario | Required result | Evidence |
|---|---|---|
| First valid generation | Persist acceptance before any side effect; one execution record. | Passed; the accepted command was recorded and executed once. |
| Lower generation arrives after a newer one | Reject; no device mutation. | Passed; lower generation returned `stale_fence` without another `ip` execution. |
| Same generation and same operation ID / digest is retried | Return the prior state or result; execution count remains one. | Passed; the duplicate returned the original success and the wrapper log remained at one execution. |
| Same generation but a different operation ID or digest | Reject as a conflict. | Passed; a different operation ID returned `generation_conflict`. |
| Correctly signed command carries a different enrolled Device Identity or Device Epoch | Reject before ledger persistence and device dispatch. | Passed on 2026-12-19; both mismatches returned HTTP 403, neither operation ID appeared in the enrolled Agent ledger, and the device-command wrapper count did not increase. |
| Older queued request arrives after a newer generation has been accepted | Reject before any write. | Not directly exercised; a lower generation after the accepted generation and serialized concurrent generations were checked separately. |
| New generation arrives while an older operation is running | Serialize; never overlap or let the old operation write after the newer generation takes effect. | Passed; generation 22 remained queued until generation 21 completed, then applied last. |
| Agent restarts after acceptance but before dispatch | Recover the durable record and safely resume the same operation ID. | Passed; a checkpoint after the acceptance transaction was killed and the same operation resumed after restart. |
| Agent restarts during or after a device write but before result persistence | Query actual device state; return terminal state only when proven, otherwise `unknown` and block the Resource. | Passed for conservative recovery; the dummy interface changed, the killed Agent restarted the command as `unknown`, and a later generation remained blocked until signed resolution. |
| Core loses the response after endpoint completion | Status query returns the same operation's durable terminal result; no duplicate dispatch. | Passed through the production Core UDS client functions; a withheld command response was recovered by querying the same operation ID. |
| Apply is followed by Rollback | Rollback uses a new operation ID and higher Resource generation, linked to Apply. | Passed on 2026-12-14: two real Agent endpoints applied MTU 1430, then accepted fenced Rollback commands linked to each Apply operation; both dummy interfaces returned to MTU 1500. |
| Two-Resource Run succeeds on one endpoint and becomes unknown on the other | Core retains both owners Indeterminate; no partial automatic release. | Passed on 2026-12-14 for both direct and Job-origin Apply: PostgreSQL retained both owners Indeterminate with infinite expiry; one command row remained succeeded and the other Indeterminate. |
| Device is replaced or the agent store is restored from an older backup | Epoch / enrollment check rejects stale records and requires explicit re-enrollment. | Not exercised in this campaign. |
| Competing network manager or direct unmanaged writer is detected | Mutating capability is withheld or the affected Resource is blocked as out of scope. | Not exercised; the harness used its explicitly isolated namespace-only network-manager test bypass. |

The 2026-12-14 PostgreSQL campaign additionally covered full Core / Job execution and peer Recovery against persisted command rows; see the campaign evidence above and the companion verification record. The older rows marked 2026-12-13 describe the original Agent-only namespace campaign.

All endpoint tests must run against disposable namespaces, VMs, or synthetic endpoints. A Core process test with a fake Adapter proves only Core recovery. It cannot replace the stale-generation, deduplication, restart, and commit-boundary tests performed by the endpoint itself.

## 10. Release gate

D.2-D stays blocked until the endpoint has a durable generation store, stable per-Resource operation IDs, a serialized mutation executor, stale-generation rejection at the device commit boundary, idempotent same-operation retries, queryable terminal status, restart reconciliation, and the full verification matrix above. Multi-Resource Core owner retention, Core restart Recovery, and the basic Apply / Verify / Rollback sequence now have disposable PostgreSQL / Agent evidence. Stale queued-request ordering, enrollment replacement, managed-network detection without the test bypass, the complete human Resolution / Audit / Outbox matrix, and broader Rollback actions still need evidence. The Linux Native Adapter must not expose mutating capability as production-ready before that gate passes. Ansible remains read-only until it can satisfy the same contract for every remote write.

Until then, uncertain post-dispatch outcomes stay Indeterminate with the complete Resource owner set retained for authorized human reconciliation.

## 13. Production Handler response-loss and Indeterminate Rollback evidence — 2026-12-19

The disposable PostgreSQL / two-Core / real-Agent campaign now proves two production MTU Handler failure boundaries.

First, an enrolled Agent applied the requested MTU and then stopped Core A before returning the response. The Agent was stopped while its command was held. On restart, the durable `running` command became `unknown` without replay. The peer Core marked the Job and Apply Run Indeterminate and retained the Resource owner with infinite expiry. Human Resolution used the observed interface and Agent ledger, then resolved the Job as succeeded and released the owner in the same authorized database transition.

Second, Apply succeeded and Verify observed an injected drift. The production Handler dispatched the saved baseline as Rollback. The real Agent changed the dummy interface back to MTU 1500, then stopped before persisting the Rollback result. Agent restart returned `unknown`. PostgreSQL retained the Job, Rollback Run, command, and Resource owner as Indeterminate. Human Resolution recorded the endpoint Rollback as `confirmed_succeeded` while resolving the overall Job as `confirmed_failed`. The Resource owner was released only after this explicit resolution. The WorkPlan Task projection became failed.

The same two-Core campaign held Resources 19 / 20 on Core A while Core B requested 20 / 21. Core B received HTTP 409 and left no Run, Device command, or partial Resource owner, including on Resource 21. Core A completed successfully after the shared Agent command was released. This verifies multi-Core overlapping multi-Resource acquisition for Direct Operations. The current MTU WorkPlan Handler still requires exactly one Resource target.

`bash scripts/test-device-agent-netns.sh` also passed signed Device Identity / Epoch mismatch rejection and the existing stale Generation, duplicate-operation, serialization, restart, Unknown, and signed-resolution cases. The endpoint rejected both enrollment mismatches with HTTP 403 before creating ledger rows or reaching the device command. The full `bash scripts/test-device-agent-operations.sh` campaign passed with `1 passed; 0 failed; 0 ignored` in 90.16 seconds.

These tests do not implement safe recovery from a lost or corrupt SQLite ledger, an older state-store backup, or physical replacement while commands remain unresolved. The Resource must remain Indeterminate until a reviewed recovery procedure exists. External writers that bypass the Agent also remain outside this fencing guarantee. Production mutation remains default-off and the D.2-D production release gate remains **Blocked**.

## 11. Agent process configuration

The `marron-device-agent` binary accepts `provision` and `run` subcommands. It requires these environment variables:

| Variable | Purpose |
|---|---|
| `MARRON_DEVICE_AGENT_TENANT_ID` | Enrolled tenant UUID |
| `MARRON_DEVICE_AGENT_RESOURCE_ID` | The single Resource UUID fenced by this Agent |
| `MARRON_DEVICE_AGENT_DEVICE_IDENTITY` | Stable enrolled device identity UUID |
| `MARRON_DEVICE_AGENT_DEVICE_EPOCH` | Persistent enrollment epoch UUID; do not rotate on ordinary restart |
| `MARRON_DEVICE_AGENT_DATABASE_PATH` | Absolute path to the durable SQLite database |
| `MARRON_DEVICE_AGENT_SOCKET_PATH` | Absolute Unix domain socket path |
| `MARRON_DEVICE_AGENT_SHARED_KEY_FILE` | 32–64 random bytes in a regular file with mode `0600` or stricter |
| `MARRON_DEVICE_AGENT_ALLOWED_INTERFACES` | Comma-separated exact interface allowlist |
| `MARRON_DEVICE_AGENT_IP_BINARY` | Optional absolute path to `ip` (default `/usr/sbin/ip`) |
| `MARRON_DEVICE_AGENT_BRIDGE_BINARY` | Optional absolute path to `bridge` (default `/usr/sbin/bridge`) |

Provisioning is an explicit one-time action. It creates a new database with mode `0600` and a protected parent directory. A normal `run` refuses to create an empty database. Replacing or restoring the state database requires an explicit enrollment / epoch procedure; copying an older database must never silently reset the generation counter.

The Core side reads `MARRON_DEVICE_AGENT_CONFIG_DIR/<resource-uuid>.json`. The directory must be an absolute, non-symlink directory with mode `0700` or stricter. The file must be a regular non-symlink file with mode `0600` or stricter and no more than 16 KiB. Mutation capability also requires `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1`; it is unset by default and should remain unset until the endpoint verification matrix passes. Example:

```json
{
  "tenant_id": "<tenant-uuid>",
  "resource_id": "<resource-uuid>",
  "device_identity": "<device-identity-uuid>",
  "device_epoch": "<device-epoch-uuid>",
  "socket_path": "/run/marron/device-agent.sock",
  "shared_key_file": "/etc/marron/device-agent.key"
}
```

The shared key is 32–64 random bytes and is loaded from a regular non-symlink file with mode `0600` or stricter. Do not put the key in this JSON file or in PostgreSQL command records.

The socket exposes `POST /v1/commands`, `POST /v1/status`, and `POST /v1/resolutions`. Access is restricted to the socket owner (mode `0600`) and each mutating or status request is HMAC authenticated. Resolution accepts only `confirmed_succeeded` and `confirmed_not_applied`; it stores the actor, rationale and evidence digest in an append-only local resolution table and releases the Resource fence in the same SQLite transaction for an `unknown` command. A `failed` command rejected before dispatch can also receive an audit-only `confirmed_not_applied` resolution so a later Apply can link to it; this does not change the already-released fence. Core performs human authorization and evidence validation before generating that signed request. Fenced Rollback intent construction supports MTU, link-state, and Bridge VLAN filtering restoration; address and Bridge VLAN membership remain unsupported, and the VLAN filtering extension still requires disposable Agent verification.
