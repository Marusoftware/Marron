# Phase 3.3-I — Linux Bridge VLAN Mutation

**Status:** The Operations / WorkPlan / Device Agent mutation path is implemented for individual Bridge VLAN filtering and membership changes. Automated Desired State Reconciliation mapping and isolated kernel-level verification remain pending. The current execution environment denies rtnetlink sockets inside a disposable network namespace.

**Scope:** Internal implementation record. This document distinguishes the implemented Operations / WorkPlan / Device Agent path from the remaining automatic Reconciliation integration.

## Implemented

### Supported typed operations

The Linux Native Adapter and enrolled Device Agent accept two fixed mutation actions.

| Action | Target | Fields |
| --- | --- | --- |
| `set_bridge_vlan_filtering` | Bridge interface | `enabled` |
| `set_bridge_vlan_membership` | Bridge member Port | `bridge_interface`, `vlan_id`, `present`, `tagged`, `pvid` |

Membership constraints are enforced at the Operations / Job / Adapter / Device Agent boundaries. VLAN IDs are limited to 1–4094. PVID must be untagged. An absent membership must use the canonical `present=false`, `tagged=true`, `pvid=false` form. Unknown fields and arbitrary command input are rejected.

Rollback captures the Port's previous PVID VLAN as well as the requested VLAN's previous membership. When those VLAN IDs differ, the Device Agent restores the target membership first and then restores the previous PVID with a second fixed `bridge vlan add ... untagged pvid` command. Both commands share one durable Agent operation and Resource fence. If a later command fails or times out after an earlier command succeeded, the Agent records an unknown outcome and retains the fence for human Resolution. A Verify result that is itself Indeterminate also blocks automatic Rollback. Compensation runs only after a known Verify mismatch.

The selected interface and Bridge must be valid Linux interface names. Membership Plans require exactly one Resource, an Inventory Bridge with VLAN filtering enabled, an Inventory Port belonging to that Bridge through a `bridge_member` relation, and a VLAN record scoped to that Bridge. The Resource-scoped Discovery Authorization must name the same Port. Filtering Plans require the selected interface to be an Inventory Bridge. These bindings are checked during Preview and again under row locks at the Apply boundary.

The Device Agent independently checks its enrollment scope and the live Bridge / Port relationship. The Linux Native Adapter also checks the live Bridge and Port before building the fixed iproute2 argument vector. Neither path accepts a shell command or arbitrary executable arguments.

### Operations safety and execution

Both actions use the existing Operations lifecycle. Plan Preview, Digest, a current approval from a Principal other than the requester, Backup, Apply, Verify, and compensating Rollback are required. VLAN filtering and membership changes are classified as critical management-connection risks and require human approval.

Operations retains its existing Resource ownership and Fencing. Apply and Rollback are sent through the enrolled Device Agent. Agent command records retain the operation identity and fencing generation. Unknown Apply or Rollback outcomes remain Indeterminate and follow the existing human Resolution path. No automatic command replay is introduced.

The production Job path has two typed WorkPlan Task kinds.

- `resource.bridge.vlan.filtering.set`
- `resource.bridge.vlan.membership.set`

Both Task payloads accept only `operation_plan_id` and `plan_digest`. Each handler validates the WorkPlan / Job binding, one Resource target, Plan identity, current Preview Digest, distinct human Approval, Backup / Rollback support, and the Resource-scoped Discovery Authorization before reserving the Resource and handing execution to Operations. Both Jobs use `NonReplayable` retry safety.

Handler registration requires `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1`. The Linux Native Adapter continues to require its independent `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1` gate. Both settings remain unset by default.

### VLAN dependency and partial results

Each Operation Plan and WorkPlan Task represents one mutation. Enable Bridge VLAN filtering before adding or changing memberships. If filtering is being disabled as part of a cleanup, remove the affected memberships first and disable filtering last. Device Agent validation rejects membership changes against a Bridge whose live VLAN filtering is disabled. Inventory validation also requires the Bridge's recorded filtering state to be enabled before membership Preview / Apply.

Use WorkPlan Task dependencies to encode this order. A dependent Task remains blocked until its predecessor succeeds. Each Task retains its own Job, Operation Runs, result, and failure state. If a later Task fails, already-succeeded Tasks remain explicitly succeeded and are not silently represented as rolled back. A Verify mismatch within one Task triggers its own approved compensating Rollback. A Rollback with an unknown outcome remains Indeterminate.

There is no multi-membership atomic Operation Plan or global rollback across several WorkPlan Tasks. The existing system records each completed and failed Task separately, and preserves the actual partial state for operator review.

## Verification

`cargo test --locked` passes 84 Core tests and one Device Agent test, with 114 PostgreSQL / process / namespace-specific tests ignored by their existing environment guards. `cargo check --locked --all-targets` and `cargo clippy --locked --all-targets -- -D warnings` pass. `cargo fmt --all -- --check` and `git diff --check` pass.

Unit coverage verifies Bridge VLAN JSON normalization, tagged / untagged / PVID state comparison, backup parsing including a PVID on a different VLAN, ordered previous-PVID restore arguments, the rule that only a known Verify failure starts compensation, typed Task intent validation, invalid PVID combinations, invalid VLAN IDs, Bridge / Port identity validation, and rejection of extra fields.

The opt-in `scripts/test-device-agent-netns.sh` harness was extended to create a temporary Bridge and exercise filtering enablement, tagged membership, conversion to untagged PVID, restoration to tagged while restoring the prior PVID VLAN, membership removal, and compensating Rollback. It also checks that an Agent cannot use a Bridge outside its enrollment scope.

The harness built successfully, created a disposable user / network namespace, and confirmed the namespace differs from the host namespace. It then failed before creating test interfaces because `ip` could not open a rtnetlink socket (`Cannot open netlink socket: Operation not permitted`), even though the namespace reported `CAP_NET_ADMIN`. The same failure was reproduced with read-only `ip link show`. No host network command was run and no real host Bridge or VLAN setting was changed. Kernel-level Apply / Verify / Rollback therefore remains unverified in this environment.

## Not implemented

- The automated Desired State Reconciliation intake and Plan mapper remain MTU-specific. They do not yet translate Bridge VLAN Drift / Desired State into these Task kinds. A Bridge VLAN Operation Plan can be executed through the typed WorkPlan Task path after a user has created and approved it.
- Several Bridge VLAN changes are represented as separate Operation Plans / WorkPlan Tasks with explicit dependencies. There is no multi-change typed Plan with ordered Agent subcommands.
- Kernel-level behavior, including iproute2 PVID replacement semantics, still needs a successful isolated network-namespace run on a host where rtnetlink is available inside the namespace.
- The automated Reconciliation path remains MTU-only, so Bridge VLAN Desired State / Drift does not yet automatically produce a typed Plan and WorkPlan Task. The current Bridge VLAN mutation path requires an explicitly created and approved Operations Plan and corresponding typed Task.
- Multi-setting transactions remain represented as individually ordered WorkPlan Tasks. A single multi-VLAN Plan with an ordered list of Agent commands and one combined compensation boundary is not implemented.

No changes were made to MTU, Link State, or IP Address mutation behavior. `Marron-docs` is not part of this internal design update.
