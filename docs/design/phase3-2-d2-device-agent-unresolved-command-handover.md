# Device Agent Replacement While Commands Are Unresolved

**Status:** Operational design; the automatic lost-ledger recovery procedure is not implemented.<br>
**Scope:** A Linux Device Agent has one or more Core command records in a non-terminal state, and its process or host must be replaced.

## 1. Safety rule

The Agent's SQLite database, shared HMAC key, device identity, and enrollment epoch form one durable endpoint identity. A replacement that must continue reconciling existing commands must retain that identity and its complete command ledger.

Do not provision a fresh database, rotate the device identity or epoch, or lower the accepted Resource generation while any command may have crossed the device boundary. A new empty Agent cannot establish whether an old `unknown` command changed the device. Creating one would also discard the endpoint's duplicate-operation history and monotonic fence.

When a Core Run or Job is Indeterminate, keep its complete Resource owner set in place with infinite expiry until authorized human reconciliation has committed. An unreachable Agent is not evidence that a command was not applied.

## 2. Determine whether the ledger is unresolved

Check the Core database for the enrolled Resource. The exact table is `operation_device_commands`:

```sql
SELECT operation_id, plan_id, run_id, phase, ownership_generation,
       device_identity, device_epoch, status, resolution_decision,
       created_at, updated_at
FROM operation_device_commands
WHERE tenant_id = '<tenant-uuid>'
  AND resource_id = '<resource-uuid>'
  AND status NOT IN ('succeeded', 'failed')
ORDER BY ownership_generation, created_at;
```

Any returned row needs reconciliation. In particular, `prepared`, `dispatching`, `accepted`, `running`, `unknown`, and `indeterminate` are not safe grounds for replacement enrollment.

When the Agent database is available, inspect its matching ledger without modifying it:

```sql
SELECT operation_id, phase, ownership_generation, status,
       accepted_at, started_at, completed_at, result_summary
FROM device_operations
WHERE status NOT IN ('succeeded', 'failed')
ORDER BY ownership_generation, accepted_at;
```

Compare the Core and Agent records by stable `operation_id`, Resource, device identity, epoch, and generation. A missing row, an epoch mismatch, or a Core / Agent disagreement is a reconciliation problem; it is not permission to create a new enrollment.

## 3. Move the same Agent identity with its ledger

This procedure applies when the Agent process or its host is being replaced while the managed Resource and interface identity remain the same.

1. Stop new operator initiated Plans / Apply for the affected Resource. Leave any existing Indeterminate Run / Job and its full Resource owner set fenced. Do not release Protection or Resource ownership to make the replacement easier.
2. Stop the old Agent service and confirm that the Agent process and its `ip` / `bridge` child processes have exited. Ensure the old host can no longer dispatch commands to the managed interface. A local SQLite instance lock does not fence a database copy on another host.
3. After the Agent has stopped and closed SQLite, preserve the database file and any matching `-wal` and `-shm` files as one state-store set. Do not copy the main database from a live Agent, and do not delete WAL files manually. Keep an immutable backup of the original set.
4. Transfer the state-store set and the exact same shared-key bytes through a protected channel. Preserve file ownership and permissions: the state directory must be `0700` or stricter, the database and key must be `0600` or stricter, and the key must never be printed or included in logs.
5. Keep `tenant_id`, `resource_id`, `device_identity`, and `device_epoch` identical to the old enrollment. Keep the same managed device and verify that every configured interface name still refers to the intended interface in the Agent's network namespace. The Agent must run with exclusive access to that managed scope.
6. Update only local paths such as `MARRON_DEVICE_AGENT_DATABASE_PATH`, `MARRON_DEVICE_AGENT_SOCKET_PATH`, and `MARRON_DEVICE_AGENT_SHARED_KEY_FILE` as required. The matching Core file under `MARRON_DEVICE_AGENT_CONFIG_DIR/<resource-uuid>.json` must contain the same tenant, Resource, device identity, and epoch, with the new local socket / key paths.
7. Start the replacement with `marron-device-agent run`. Do not run `marron-device-agent provision`; `run` must open the preserved existing store and will fail closed on a missing store or enrollment mismatch. Confirm a successful `/health` response over the protected Unix socket.
8. Re-query every unresolved command through Core's normal signed status / human Resolution path. Resolve each affected Run using real device evidence and the existing authorized human workflow. For multi-Resource Runs, inspect every Resource and reconcile every Agent command before Core releases the complete owner set.
9. Keep the old host isolated and the original ledger backup intact until all affected Core command rows and the associated Run / Job are terminal. Do not run two Agents concurrently with copies of the same database and key.

The replacement may resume accepted commands using the same operation identity. Commands left `running` at process restart are conservatively changed to `unknown`; the Agent does not replay them automatically. Human Resolution remains responsible for deciding whether the effect occurred.

## 4. Physical device replacement or lost / corrupt Agent state

Replacing the managed network device is a different operation from moving the Agent process. A new physical endpoint must not inherit the old endpoint's identity merely because it represents the same Marron Resource.

If the old ledger is available, first recover it with the original identity, epoch, and key, reconcile every unresolved command, and reach terminal Core command / Run / Job states. Only then use the separately verified clean-enrollment procedure for the new endpoint, with a fresh database, key, identity, and epoch. Preserve the old ledger as audit evidence.

If the old database is lost or corrupt, a backup is usable only when its consistency and freshness prove that it contains the latest accepted generation and every possibly dispatched command. A stale snapshot can roll the endpoint fence backwards and omit a command that may already have changed the device.

There is currently no supported import, high-water re-baseline, or lost-ledger recovery command that safely transfers unresolved command history to a new physical endpoint. In this case:

- Keep the Resource owner Indeterminate and retain the complete owner set.
- Do not provision a fresh Agent or change the Core enrollment identity / epoch.
- Preserve available Core command rows, Agent backups, device logs, and operator evidence.
- Treat recovery as blocked until a separately designed and reviewed recovery procedure can account for every old operation ID and generation, reconcile the actual device state, and establish a monotonic fence on the new endpoint.

Manual inspection alone does not update the Agent's durable command ledger or the Core's signed Resolution history. Do not edit either database by hand to make the Resource appear clear.

## 5. Prohibited shortcuts

- Starting `provision` over an existing or missing ledger while any command is unresolved.
- Rotating `device_identity`, `device_epoch`, or the HMAC key to bypass an `unknown` command.
- Copying only the SQLite main file while the Agent is running, or deleting `-wal` / `-shm` files to make a copy appear clean.
- Starting the old and replacement Agents at the same time, including with separate copies of the same ledger.
- Deleting Agent operation rows, lowering `highest_accepted_generation`, or fabricating a Core command result.
- Treating an unavailable endpoint, timeout, or missing status row as `confirmed_not_applied`.
- Releasing any Resource owner before all Resources in the Run have been reconciled and the authenticated Core Resolution transaction has committed.

## 6. Implementation gaps

The same-identity ledger transfer is an operator procedure that relies on the existing `run` startup validation and signed status / Resolution protocol. It has not yet been exercised as a replacement-host campaign. The following automation remains unimplemented:

- A supported, consistent Agent ledger export / import operation that handles SQLite WAL state and verifies the enrollment metadata and generation high-water mark.
- An explicit administrative recovery flow for an irrecoverably lost Agent ledger that imports all Core command IDs and generations and records evidence for every unresolved operation before enabling a new endpoint.
- A replacement readiness check that proves the old endpoint is fenced from the managed interface before the new endpoint is allowed to mutate it.

Until those capabilities and their failure cases are verified, unresolved-command physical replacement remains a blocked operator recovery case. The default-off production mutation gate and the D.2-D release decision remain unchanged.
