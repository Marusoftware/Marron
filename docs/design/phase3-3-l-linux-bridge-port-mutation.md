# Phase 3.3-L — Linux Bridge Port Join / Leave Mutation

**Status:** Typed Operations, WorkPlan Job, Device Agent Apply / Verify / Rollback, unit coverage, PostgreSQL-backed Inventory synchronization, and the disposable Network Namespace campaign have passed on this branch. The persistent network configuration backends and combined Bridge Create / Delete WorkPlan sequence remain deferred.
**Base:** `1b9125ef9f4676ff18f10ccf197d8a7c509b81ae` (`origin/main` at implementation start).
**Branch:** `codex/phase3-3-l-bridge-port-mutation`.
**Scope:** One Tenant, one Resource, one Inventory Bridge, one authorized Port Interface, and one Join or Leave operation.

## 1. Supported operation

The typed action is `set_bridge_port_membership` with the following fields.

| Field | Meaning |
| --- | --- |
| `action` | Fixed value `set_bridge_port_membership` |
| `interface` | Interface that joins or leaves the Bridge |
| `bridge_interface` | Existing Linux Bridge interface |
| `present` | `true` to join, `false` to leave |

Interface names are bounded Linux names. The Plan contains one Resource and identifies the Port through that Resource's Discovery Authorization. The selected Bridge and Port must both exist in the same Tenant and Resource Inventory. The Bridge must be an Inventory Interface of type `bridge`. A Port already attached to any Bridge or Bond is rejected for Join. Leave requires the Port to belong to the selected Bridge in Inventory and on the live device. Bridge, Bond, and tunnel interfaces cannot be selected as Ports.

The typed WorkPlan Task kind is `resource.bridge.port.membership.set`. Its payload accepts only `operation_plan_id` and `plan_digest`. It validates the WorkPlan / Task / Job binding, exact Plan identity and Digest, one Resource target, current Preview-bound Approval by a different Principal, critical risk, Backup / Rollback support, and the enabled Resource-scoped Discovery Authorization for the exact Port.

## 2. VLAN, address, route, and management-path checks

Join is rejected when Inventory already records a Bridge or Bond master for the Port, or when stale Bridge VLAN membership rows remain for a detached Port. Leave requires the exact selected `bridge_member` relation. After a successful Verify, the Bridge Port relation is inserted or removed in the same PostgreSQL transaction that completes the Verify Run and releases the Resource owner. A successful device change therefore cannot be committed as a successful Operation while its Inventory topology update fails.

The Adapter and Device Agent independently confirm the live Bridge kind and current Port master. IPv4 and IPv6 addresses on the Port are inspected. Global or otherwise non-link-local addresses block the change. Link-local addresses are allowed. IPv4 and IPv6 routes bound to the Port are inspected, and non-link-local routes block the change. Any IPAM Assignment on the selected Port also blocks the Operation until its ownership is migrated through an address workflow.

Bridge Port Join / Leave is always classified as a critical management-connection risk because Inventory and interface-local inspection cannot prove that the Port is unused by every remote management path. It therefore requires an explicit Approval by a different Principal. The Plan must be reviewed with an independent recovery path available before approval.

The existing `bridge_vlan_memberships` rows are checked before Join. Leave removes those rows only after the device has passed Verify. The current Inventory schema does not model every implicit Linux Bridge default-PVID effect as a separate VLAN record. Operators should review the Bridge's default PVID and resulting live VLAN state when approving a Join. A future inventory projection can represent implicit/default VLAN membership explicitly.

## 3. Backup, Apply, Verify, and Rollback

The existing Operations lifecycle is used for Preview, canonical Plan Digest, separate human Approval, Backup, Apply, Verify, and compensating Rollback. The Linux Adapter emits only fixed iproute2 argument vectors. The Device Agent accepts only the typed action and its bounded fields. It checks its enrolled Interface scope and independently inspects the live device immediately before constructing commands. No shell, script, arbitrary executable, or arbitrary command arguments are accepted.

Backup records the Port's previous Bridge master and complete observed Bridge VLAN entries, including tagged state and PVID flags. It also records whether the VLAN snapshot command was available. A failed Verify builds the inverse membership action from that Backup. Rollback refuses an absent, unavailable, ambiguous, malformed, or unsupported VLAN snapshot whenever a previous Bridge membership must be restored. When restoring a previous Bridge membership, it reattaches the Port and reconstructs the VLAN entries. A post-command read-back compares the exact Port master and restored VLAN state. A normal Leave must also read back an empty VLAN membership list on the detached Port. A mismatch after command execution is recorded as an unknown Agent outcome and leaves the Resource fenced for Indeterminate Recovery. A failed or incomplete Rollback cannot be reported as successful compensation.

The Inventory relation is changed only after Verify succeeds. If the Inventory update itself fails after the device changed, the database transaction fails and the existing external-operation recovery boundary keeps the run unresolved and the Resource fenced. No shortcut releases ownership while the topology state is uncertain.

## 4. Runtime configuration and compatibility

This increment changes runtime Linux state through the existing Linux Native Adapter and enrolled Device Agent. It does not modify Netplan YAML, NetworkManager connection profiles, systemd-networkd files, or any other persistent network configuration. A network configuration service may later reapply its stored settings. Persistent configuration support requires a separately designed backend contract that can preview, backup, apply, verify, and restore its own representation.

No new dependency on Netplan, NetworkManager, or systemd-networkd is introduced. The Device Agent operation remains typed at the Adapter boundary so additional runtime / persistent backends can implement the same semantic operation later.

Both existing mutation gates remain unchanged and default-off.

- `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1` registers mutating WorkPlan handlers.
- `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1` enables the independent Adapter / Device Agent mutation capability.

The Port operation requires the Bridge Interface to exist in Inventory and on the device before Preview. It composes sequentially with the Phase 3.3-M Bridge Create / Delete Tasks, which materialize a previously modeled Bridge Interface. Bring-up orders Bridge Create before Port Join. Teardown orders Port Leave for every member before Bridge Delete. The Phase 3.3-M implementation is on a separate branch from this branch's `main` base, so the combined WorkPlan sequence still requires an integration test after both branches are merged.

## 5. Verification

Unit tests cover VLAN backup parsing and strictness, confirmed-snapshot requirements for Rollback, exact PVID / tagged restoration representation, Leave read-back of empty VLAN state, IPv4 / IPv6 link-local address and route filtering, bounded Task payloads, and bounded Interface names. The existing Adapter discovery mock also covers the additional IPv6 route snapshot read.

The opt-in `scripts/test-device-agent-netns.sh` harness now includes disposable-interface scenarios for:

- Rejecting Join when a global IPv4 address or a non-link-local route remains on the Port.
- Rejecting a Bridge outside the Device Agent enrollment scope.
- Joining and leaving an existing Bridge.
- Saving the Port's tagged / untagged / PVID VLAN state, leaving, and restoring the previous Bridge membership and VLAN state through Rollback.
- Verifying the live Bridge master and exact VLAN state after execution.

Verified in the implementation environment:

- `cargo fmt --all` — passed.
- `cargo test --bin marron-core bridge_port -- --nocapture` — 11 passed.
- `cargo test --bin marron-core` — 109 passed, 118 ignored, 0 failed. The ignored tests require PostgreSQL, multiple live Core processes, or other isolated runtime capabilities.
- `MARRON_TEST_FILTER=phase3_3_i_bridge_vlan_inventory_binding_requires_exact_topology bash scripts/test-integration.sh` — 1 PostgreSQL 18 integration test passed against the script's disposable container.
- `bash scripts/test-device-agent-netns.sh` — all disposable Network Namespace Device Agent checks passed, including Bridge Port Join / Leave, L3 preconditions, VLAN state restoration, and Rollback. The namespace and its dummy interfaces were destroyed on exit.
- `cargo build --locked --features device-agent-netns-tests --bin marron-device-agent-netns-harness` — passed.
- `git diff --check` — passed.

The Agent harness uses a stable Plan Digest across each Apply / Rollback pair and keeps `previous_pvid_vlan_id` on Rollback inputs only. Route preconditions ignore kernel local / multicast routes and accept link-local routes whose scope is implicit in iproute2 JSON output.

## 6. Deferred scope

- Combined Bridge Create → Port Join and Port Leave → Bridge Delete WorkPlan integration coverage after Phase 3.3-M is merged.
- Persistent Netplan, NetworkManager, and systemd-networkd configuration backends.
- Explicit Inventory projection of implicit/default PVID state.
- Automated Reconciliation mapping from Bridge membership Desired State / Drift to this WorkPlan Task kind.
- Dedicated PostgreSQL failure-injection coverage for transaction failure after device Verify and the resulting Indeterminate Recovery boundary.

