# Linux Network Configuration Backends

**Status:** Proposed design. Investigation only. No Mutation implementation or shared execution-foundation changes are included in this change.
**Reviewed baseline:** `origin/main` at `1b9125e` (2026-12-30).
**Scope:** Linux Native Device Agent network configuration, management-authority detection, operation capabilities, persistent configuration, and safe Apply / Verify / Rollback.

## 1. Summary

Linux does not provide one universal persistent network-configuration API. `iproute2` changes kernel state. NetworkManager and systemd-networkd manage links through different native models. Netplan reads declarative YAML, generates configuration for a selected renderer, and hands network management to that renderer. Other distributions may use ifupdown / ifupdown2, wicked, ConnMan, or distribution-specific tooling.

Marron should detect the authority responsible for each target Interface and select an operation-specific backend from the capabilities that authority actually provides. Netplan must be represented as a configuration source and renderer coordinator. When Netplan selects NetworkManager or systemd-networkd, the renderer remains the runtime manager. An interface configured directly through NetworkManager must not also be edited through Netplan, and generated files under `/run` must not be treated as the source of truth.

The proposed backend contract distinguishes:

- **Runtime-only** operations, which change the current kernel state and may disappear after reboot or be overwritten by a manager.
- **Persistent** operations, which update the authoritative configuration and apply it through its manager, then verify both the saved configuration and the live kernel state.

The current Linux Native mutation path is runtime-only. It uses fixed `ip` / `bridge` command arguments, snapshots runtime state, and has no persistent configuration backend. Current production writes are additionally guarded by default-off Mutation gates and a Resource-fenced Device Agent. This proposal preserves the existing Plan, Approval, Ownership, fencing, and Indeterminate recovery model while adding management ownership and persistence as explicit capability dimensions.

## 2. Findings from the current implementation

### 2.1 Agent execution model

The Linux Device Agent receives a signed command envelope and a typed JSON intent. It validates the enrolled Tenant / Resource / Device identity and epoch, Operation identity, Plan and intent digests, interface allowlist, action schema, and durable Resource ownership generation. It persists the command as `running` before starting the child process. A restart after that boundary is conservatively treated as an unknown result. Commands are assembled inside the Agent and dispatched to configured absolute paths for `ip` or `bridge`; the caller cannot supply an executable, shell text, or arbitrary argument vector.

The command vocabulary currently includes:

- `set_mtu` and `set_link_state`.
- `add_address` and `remove_address`.
- `set_bridge_vlan_filtering` and `set_bridge_vlan_membership`.
- `add_bridge_vlan` and `remove_bridge_vlan` at the Agent / Adapter command layer.

The production Agent path checks `CAP_NET_ADMIN`, the enrolled network namespace identity, and the host network-manager heuristic immediately before dispatch. This is a good final safety check, but it is not a complete interface ownership detector.

### 2.2 Current management detection is host-wide

`network_manager_state()` in `src/device_agent.rs` currently:

1. Treats the presence of any YAML file in `/etc/netplan` as managed.
2. Checks systemd load and active state for `NetworkManager`, `systemd-networkd`, `connman`, `wicked`, and `networking`.
3. Returns Managed if any checked service is active, Unknown when a check cannot be completed or has an unexpected result, and Unmanaged only when all five checks are conclusively inactive / absent / masked.

Both Managed and Unknown prevent mutation. The check does not identify the target Interface's matching NetworkManager connection, matching `.network` file, Netplan renderer, or whether a service manages some other Interface on the same host. It also does not cover every possible source of configuration, including cloud-init-generated configuration, dhcpcd, OpenWrt netifd, or locally installed orchestration.

The current check is therefore intentionally conservative, but it may reject safe changes on a host where a manager is active for unrelated interfaces. Presence of a Netplan YAML file is not proof that every Interface is managed by Netplan. Conversely, absence of these signals is not sufficient proof that an Interface is unmanaged.

### 2.3 Mutations change runtime state only

`LinuxNativeAdapter::validated_operation()` in `src/adapters.rs` maps approved actions to fixed `ip` / `bridge` command arguments. `LinuxNativeAdapter::backup_config()` collects live state using JSON output from `ip -j` and `bridge -j`, and labels the backup `runtime-iproute2-snapshot`. It does not back up Netplan YAML, NetworkManager profiles, systemd-networkd files, ifupdown configuration, or other persistent state.

Production Adapter `apply()` and `rollback()` explicitly reject direct execution outside tests. Production execution uses the Resource-fenced Device Agent path. The Agent invokes the same class of runtime `ip` / `bridge` commands. No current code writes the persistent configuration understood by a network manager or invokes a manager-specific persistent apply operation.

Consequences:

- Runtime state can match the approved Plan while persistent configuration still describes the previous state.
- A reboot can restore the old configuration.
- An active manager can reapply its own configuration during the operation or later, undoing the runtime mutation.
- A runtime snapshot is not sufficient to restore persistent settings.
- A successful `ip` / `bridge` exit and runtime Verify do not establish persistence or reboot safety.

### 2.4 Existing operation coverage

The current production path has WorkPlan / Operations integration for MTU, Link State, IPv4 / IPv6 address Add / Remove, and Bridge VLAN filtering / membership. The existing Job and Adapter mutation gates remain independent, exact-value opt-ins and default off.

There are important distinctions between command grammar, phase support, and production Job support:

- Static routes can be discovered with `ip -j route show table all`, but there is no typed route mutation action in the Device Agent.
- Bridge VLAN membership and filtering have typed paths. They do not create or delete a Bridge interface.
- A Bridge Port's VLAN membership is different from attaching or detaching that port from a Bridge. The latter has no current Agent action.
- Creating an 802.1Q VLAN netdev is different from adding a VLAN membership to a Bridge Port. VLAN netdev creation has no current Agent action.
- `add_bridge_vlan` / `remove_bridge_vlan` are recognized by the Agent command builder, but are not listed in `supports_device_agent_rollback_action`. Their presence in the command grammar must not be presented as a complete rollback-capable production mutation.
- Address Rollback and Bridge VLAN membership Rollback depend on validated saved state. The supported phase set is narrower than the set of syntactically accepted actions.

There is also a stale fallback error message in `LinuxNativeAdapter::rollback_agent_intent()` that describes only MTU, Link State, and VLAN filtering restoration. The actual capability predicate and the Bridge VLAN membership WorkPlan path include membership Rollback. This is a diagnostic-text inconsistency, not evidence that membership Rollback is unsupported. A future action catalog should make the advertised phases, implementation, and diagnostics come from one definition.

See `src/device_agent.rs`, `src/adapters.rs`, `src/job_handlers.rs`, `src/job_handlers/mutations.rs`, `src/job_handlers/link_state.rs`, and the operation-specific records listed in [Source inventory](#14-source-inventory).

## 3. Management model and backend responsibilities

### 3.1 Separate configuration authority from runtime executor

The design should represent two related layers.

**Configuration authority** identifies the source of truth that owns the Interface configuration. Examples are a Netplan YAML set, a NetworkManager connection profile, a systemd-networkd `.network` / `.netdev` set, or an ifupdown configuration set.

**Runtime executor** applies that configuration to the kernel. Examples are NetworkManager, systemd-networkd, or the Netplan-selected renderer. For Runtime-only operations, the executor may be iproute2.

Netplan is not another competing link-management daemon. It reads and merges YAML from its configuration directories, generates renderer configuration under `/run`, and hands management to NetworkManager or systemd-networkd. The renderer can be set globally and overridden at the device definition. The effective renderer must be resolved for each target device. A YAML file's mere presence does not prove that a specific Interface is covered by it.

Recent Netplan versions also expose a D-Bus configuration API that can read the merged configuration, build a candidate configuration object, and write a configuration snippet. This is a useful structured integration point when installed and supported, but Marron must detect its availability and feature set. It must still retain the source snippet identity and independent rollback copy.

### 3.2 Backend contract

Introduce a closed, versioned backend interface. Start with an internal compile-time registry. A third-party Plugin API is out of scope for the initial implementation.

The backend contract should own:

| Responsibility | Required behavior |
|---|---|
| Detect | Identify configuration authorities and runtime managers for the target Interface and its dependent links. Return evidence, source paths / profile IDs, effective renderer, version, and confidence. |
| Capabilities | Report support for the exact operation and each required phase. Include persistence mode, prerequisites, version gates, risk, and Rollback scope. |
| Read / normalize | Return canonical desired configuration and current runtime state in a backend-independent form, retaining provenance and unsupported attributes. |
| Prepare | Build a candidate change against the authoritative configuration and capture the exact pre-change state. Reject overlapping or ambiguous ownership. |
| Validate | Validate the candidate using the native manager's supported parser / verifier and check dependency and policy constraints before installation. |
| Backup | Produce a verifiable snapshot of relevant persistent configuration and runtime state. Preserve file identity and metadata required for restoration. |
| Apply | Install the candidate using the native manager's supported apply mechanism and an automatic recovery boundary. |
| Verify | Verify the manager's effective configuration and the live kernel state. For disruptive operations, also require an independent management-path confirmation. |
| Rollback | Restore saved persistent state and reapply it through the same authority, then verify runtime restoration. Never synthesize an inverse when the saved state is incomplete or ambiguous. |

The backend must not accept arbitrary shell fragments or caller-supplied executable paths. It should accept only typed Marron operation values and construct native manager objects / files itself. The common Operations pipeline remains responsible for Plan provenance, Approval, Resource Ownership, Device Agent fencing, audit, and Indeterminate recovery.

### 3.3 Ownership result

Detection should return one of the following for every affected Interface, not only a host-wide boolean.

| Result | Meaning | Mutation policy |
|---|---|---|
| `Managed(authority)` | One authoritative configuration source and a known runtime executor own the Interface. | Only that authority's backend may offer Persistent capabilities. |
| `UnmanagedConfirmed` | Supported probes establish that no known manager owns the Interface or its configuration dependencies. | iproute2 may offer explicitly Runtime-only capabilities. Persistent capabilities remain unavailable. |
| `Conflicting(authorities)` | Multiple authorities have overlapping claims over the target or a dependent Interface. | Reject all mutations. |
| `Unknown(reason)` | Detection is incomplete, an API is unavailable, evidence conflicts, or an unknown management mechanism may exist. | Reject all mutations. |

For a bridge or VLAN operation, detection must include the dependency closure: lower links, master / port relationships, bridge, VLAN parent, and any affected routing or management path. A manager active elsewhere on the host does not automatically conflict. A manager with a matching profile or `.network` file on the target does.

## 4. Management detection

Detection should combine manager APIs with source-file and effective-device inspection. Process presence, systemd service state, and configuration file existence are supporting signals, not sole proof of per-Interface ownership.

### 4.1 Netplan

Read and merge the effective YAML from `/lib/netplan`, `/etc/netplan`, and `/run/netplan` according to Netplan's documented precedence. Account for file ordering, same-name replacement, permissions, generated files, and cloud-init ownership. Resolve global and per-device `renderer` values for each target device. Determine which renderer-generated object corresponds to the Interface.

Do not write renderer-generated output in `/run`. It is regenerated from the source YAML. If Netplan owns the Interface, a Persistent operation must update the Netplan source model and invoke the appropriate Netplan flow. If a manually managed NetworkManager profile or `.network` file competes with that definition, report conflicting ownership and reject.

### 4.2 NetworkManager

Use NetworkManager's D-Bus API or libnm as the primary source of device and profile state. Inspect at least:

- Whether the target device is known and currently managed by NetworkManager.
- Active connection profile(s), interface binding, connection type, master / slave relationship, and profile UUID.
- The profile settings for IPv4, IPv6, routes, Bridge, VLAN, and autoconnect behavior relevant to the requested operation.
- Unmanaged-device configuration and udev-based unmanaged state.
- NetworkManager version and required API / checkpoint availability.

An active NetworkManager process does not prove it manages every Interface. A device marked unmanaged is not automatically safe for iproute2 writes if another authority owns it.

For Persistent operations, modify the identified connection profile via supported NetworkManager APIs. Use a NetworkManager device checkpoint where available for timed rollback of runtime activation. Checkpoints supplement Marron's persistent backup and recovery journal. A checkpoint by itself does not prove that the saved keyfile configuration was restored.

### 4.3 systemd-networkd

Use networkd's D-Bus link state and `networkctl status` as runtime evidence. Resolve the first matching `.network` file using the documented search directories and lexical ordering. Inspect `.netdev` files for virtual-device definitions and the `[Network]` / `[Bridge]` / `[BridgeVLAN]` relationships that affect the requested Interface.

Where supported by the installed systemd version, inspect the udev `ID_NET_MANAGED_BY` property as an explicit ownership signal. A value other than `io.systemd.Network` excludes the link from networkd's `.network` matching. This is useful evidence for detecting intended ownership, but it does not replace inspection of other managers and configuration sources.

File precedence and match ordering matter. The first matching `.network` file is selected, and later matching files are not merged as additional configuration for that link. A broad file with no match keys may match all links. The backend must identify the effective file and all relevant `.netdev` dependencies before editing.

Networkd's `reload` and `reconfigure` behavior is version-dependent. Some `.netdev` properties cannot be changed while the device exists, and a reload does not necessarily remove an existing virtual device. Report per-property support rather than assuming that all file edits are applied by reload.

### 4.4 Other managers and automation

At minimum, detect these where installed or configured:

- ifupdown / ifupdown2, including `/etc/network/interfaces` and included files.
- wicked and its distribution-specific `ifcfg-*` configuration.
- ConnMan.
- dhcpcd where it owns address configuration.
- netifd on distributions that use it.
- cloud-init-generated network configuration and other known distribution generators.

The first implementation may report these as `Managed(unsupported)` and deny mutation. Do not infer that a host is unmanaged because its manager is absent from a short systemd service list. Arbitrary scripts and third-party network automation cannot be exhaustively detected. The detection contract must expose incomplete evidence as Unknown and fail closed.

### 4.5 Conflicts and races

Before Preview and again immediately before Apply, detect ownership for every target and dependency Interface. Bind the Plan to an ownership evidence digest, manager identity, configuration source identity, effective profile / file match, manager version, and relevant configuration fingerprints. Recheck them before file replacement and activation.

If ownership changes, a new matching config file appears, the selected profile changes, or the effective renderer changes after Preview, invalidate the Plan and require a new Preview / Approval. Hold an Agent-local lock for the affected dependency set during Apply / Rollback. The lock coordinates Marron operations only. It cannot prevent an administrator or another network manager from editing files concurrently, so compare file fingerprints immediately before replacement and reject unexpected changes.

## 5. Operation capabilities

Capabilities must be determined for the exact operation and target, not inferred from the presence of a manager or an executable. Report Apply, Verify, Backup, Rollback, and Persistence independently. Use tri-state or richer values such as `supported`, `unsupported`, and `unknown`, with a reason and evidence for every non-supported result.

Suggested capability identity:

`network.<operation>.<family-or-kind>.<phase>`

Each descriptor should include:

- Backend ID and backend / capability schema version.
- Effective manager, renderer, manager version, and target Interface identity.
- `execution_semantics` (`runtime_only` or `persistent`).
- Typed operation parameters and required native feature / property.
- Support for Preview / Validate, Backup, Apply, Verify, and Rollback separately.
- Rollback fidelity (`exact`, `bounded`, or `unsupported`) and the saved fields required.
- Required privileges, kernel features, tools / APIs, and version gates.
- Management-connection risk and prerequisites for external confirmation.
- Evidence digest and the expiry / invalidation condition for the detection result.

An operation is executable only when every required phase is Supported and the target ownership result is unambiguous. If a backend can apply an operation but cannot persist it, advertise Runtime-only only when the Plan explicitly requests it. If it cannot restore the exact affected state, it must not advertise Rollback. A preview may describe an unsupported operation, but the Plan must not be approved for execution.

## 6. Runtime-only and Persistent semantics

| Semantics | Meaning | Required guarantee |
|---|---|---|
| `runtime_only` | Change live kernel state through iproute2 or a manager's transient API without updating its authoritative saved configuration. | Verify current runtime state. Clearly mark as ephemeral. Do not claim reboot persistence or Desired State durability. Reject if a manager may reapply conflicting state. |
| `persistent` | Change the authoritative source, apply through its runtime manager, and establish that saved and effective state agree. | Verify authoritative config, manager-effective config, and kernel runtime state. Capture enough state to restore both persistent and runtime state. |

For future Reconciliation-backed network mutations, the desired semantics should normally be Persistent. Runtime-only changes can remain useful for explicitly temporary operational tasks, but they must not be mistaken for a durable Desired State convergence. The execution semantics must be part of the typed Plan and its digest.

Do not silently change existing Plan meaning. Plans created under the current runtime-only contract must retain that meaning. A future schema version can add an explicit persistence mode and backend binding. A Persistent request must fail closed if the selected backend only supports Runtime-only.

## 7. Backend coverage matrix

The matrix below describes native configuration models that Marron can evaluate for a future backend. It does not claim that the current Marron Agent already implements those Persistent operations. Exact support must be gated by the installed manager / Netplan version, kernel support, and the properties exposed by the selected backend.

| Operation | Current Marron Agent | NetworkManager | Netplan | systemd-networkd | iproute2 |
|---|---|---|---|---|---|
| IPv4 / IPv6 static address | Runtime Add / Remove. Existing IPAM-backed Plan path for ordinary managed unicast addresses. | Persistent profile addresses and manual / automatic methods. | Address definitions rendered to selected backend. | `Address=` and related address properties. | Runtime `ip address add / del / replace`. |
| IPv4 / IPv6 static route | Discovery only. No typed mutation. | Persistent profile route settings, subject to family and route-property support. | Route definitions rendered to selected backend. | `[Route]` and route properties. | Runtime `ip route add / del / replace`. |
| Bridge create / delete | Unsupported. | Bridge connection profile. | `bridges:` definition rendered to selected backend. | Bridge `.netdev` plus matching `.network`. | Runtime link creation / deletion. |
| Bridge Port attach / detach | Unsupported. | Port profile bound to Bridge master. | Bridge member device configuration. | `Bridge=` relationship in `.network`. | Runtime `ip link set master` / `nomaster`. |
| 802.1Q VLAN netdev create / delete | Unsupported. | VLAN connection profile with parent / ID. | `vlans:` definition rendered to selected backend. | VLAN `.netdev` plus parent relationship. | Runtime VLAN link creation / deletion. |
| Bridge VLAN filtering / port membership | Typed filtering and membership operations exist. Rollback support is action-specific. | Bridge VLAN profile properties where the installed NM API supports the exact flags and semantics. | Renderer / Netplan feature coverage must be proven per version. Otherwise Unsupported. | Bridge `VLANFiltering=` and `BridgeVLAN=` with PVID / egress-untagged settings. | Runtime `ip link` bridge options and `bridge vlan` commands. |
| Link UP / DOWN | Runtime Apply / Verify / Rollback. DOWN is critical-risk. | Device / connection activation state; Persistent autoconnect / activation policy is a distinct setting. | Indirect through renderer settings; not a universal raw link-state primitive. | `ActivationPolicy=` and networkd link state controls, version-gated. | Runtime `ip link set up / down`. |

### 7.1 Operation-specific constraints

**Addresses.** Keep the existing IPAM Assignment, Prefix, VRF, L2Domain, Interface binding, static / dynamic classification, and duplicate-scope checks. A manager backend must not bypass these checks. DHCP / RA-managed addresses and group addresses such as VRRP, Anycast, and Multicast require their own protocol-aware operations.

**Static routes.** Define route identity before implementing mutation. At minimum, consider address family, destination prefix, gateway, output Interface, routing table, metric, route type, scope, protocol, source preference, and on-link semantics. A route `replace` that silently overwrites an administrator's route is not an acceptable default. Management and default-route changes require a critical-risk recovery plan.

**Bridges and ports.** Treat Bridge creation, Bridge deletion, port attachment, and port detachment as separate typed operations. Their backups must include Bridge identity and relevant parameters, port master relationship, link state, addresses, routes, and dependent VLAN state. Do not collapse Bridge Port attachment into Bridge VLAN membership.

**VLANs.** Distinguish an 802.1Q VLAN netdev from VLAN membership on a VLAN-aware Bridge Port. The latter includes tagged / untagged behavior, PVID, and the previous PVID. Rollback must restore the complete relevant membership, not just reverse the add / delete command. Netdev lifecycle and parent changes need a separate capability contract.

**Link state.** Persistent state is manager-specific. A one-shot UP / DOWN command may be undone by a manager's activation policy. DOWN, changing a management Bridge port, and changing an uplink require independent recovery connectivity and critical-risk Approval.

## 8. Persistent Apply / Verify / Rollback transaction

The following transaction is a design requirement for every Persistent mutation. It deliberately uses the existing Operations phase boundary and Device Agent Resource fence.

### 8.1 Prepare and bind

1. Resolve the exact Resource, Interface, related links, manager authority, renderer, source configuration, manager version, and operation capabilities.
2. Read live kernel state and manager-effective state. Read authoritative saved configuration and identify every source file / profile that contributes to the requested property.
3. Reject conflicting or Unknown ownership, unsupported attributes, unsupported version features, changed manager identity, or an operation whose required Rollback scope is unavailable.
4. Bind all evidence, typed intent, selected backend, persistence semantics, and configuration fingerprints into the Plan digest. Preserve the existing Discovery Authorization and immutable Reconciliation bindings.

### 8.2 Capture backup and construct a candidate

Capture both runtime and persistent pre-change state. Persistent backup metadata should include original bytes or a backend-native serialized profile, canonical path / object ID, content digest, owner, group, permissions, ACLs, extended attributes, symlink status, and relevant directory metadata. Secrets must be excluded or protected using existing secret handling. The backup must be immutable and associated with the exact Plan / Resource / ownership generation.

Build a candidate using the manager's typed data model. Do not make blind text replacements in a user's full configuration file. Prefer a Marron-owned configuration fragment or a profile update through NetworkManager's API. When a manager lacks a structured API, use a parser that preserves unknown keys and comments or reject the operation.

Validate before installing. Examples include `netplan generate` against the candidate source set, NetworkManager profile verification through its native API, supported networkd parser / D-Bus validation, or ifupdown2 syntax checks. A command's availability is not proof that it validates the same effective configuration that will be activated. Validation capability must be explicit and version-gated.

For file-backed configuration, create a temporary file in the same filesystem, set ownership and metadata, write the candidate, `fsync` the file, atomically rename it into place, and `fsync` the containing directory. Compare the original fingerprint immediately before replacement. A single rename is atomic for one file. A multi-file configuration is not an atomic filesystem transaction, so use an Agent-persisted transaction journal, ordered replacement, and recoverable rollback. Never overwrite files that changed after Preview without invalidating the Plan.

### 8.3 Establish rollback before activation

Before applying a candidate that can interrupt management access, establish a local rollback watchdog independent of the Core connection and the Agent request task. Persist enough journal state to recover after Agent restart and host reboot. The watchdog should restore the previous persistent configuration and reactivate it if no valid confirmation arrives before its deadline.

Native facilities should be used as additional safeguards where available:

- Netplan `try` provides timed apply and confirmation with rollback behavior. Its documented caveats require checking the resulting configuration after timeout / cancellation. It is not a substitute for Marron's saved source files and verification.
- NetworkManager D-Bus checkpoints and `nmcli device checkpoint` can restore device runtime state after a timeout. They complement persistent profile backup and a Marron recovery journal.
- systemd-networkd has reload / reconfigure mechanisms, but no universal transaction checkpoint equivalent. Marron must provide its own timer and saved-state recovery.

If a backend cannot establish a reliable recovery boundary for a disruptive operation, it must report Rollback unsupported and refuse the operation.

### 8.4 Apply and verify

Apply through the owning manager. Examples are Netplan `try` / apply for Netplan-owned configuration, NetworkManager profile activation / update APIs for direct NM-owned profiles, and networkd reload followed by targeted reconfigure for networkd-owned configuration. Do not use iproute2 as the Persistent apply path for an Interface owned by another manager.

Verify at three levels:

1. **Saved configuration:** the authoritative source now contains the approved values and the expected fingerprint.
2. **Manager-effective configuration:** the selected manager has loaded the intended profile / file and reports the expected state.
3. **Kernel runtime state:** `ip -j` / `bridge -j` read-back matches the full typed operation, including relevant flags and relationships.

For operations with management-connection risk, require a fourth confirmation from an independent management path. A local Agent process or Unix socket does not establish that an SSH / API path from the operator or Core remains reachable. The Plan must identify the protected management path and the independent probe / approver that confirms it. If this evidence is unavailable, reject the disruptive operation or let the local rollback watchdog expire.

Only after every required Verify phase succeeds should the Agent commit the transaction, cancel the watchdog, and report the operation as verified. Reconciliation convergence remains a separate fresh Discovery / Observation step as in the current architecture.

### 8.5 Rollback and uncertain outcomes

Rollback restores the exact captured persistent source through the owning backend, revalidates it, reapplies it, and checks both manager-effective and kernel runtime state. Restore file metadata and multi-file ordering from the transaction journal. Use a manager checkpoint when it exists, but do not rely on it as the only copy of persistent state.

An inverse command is not an adequate substitute for a saved-state Rollback when the operation may have changed additional dependent fields. Missing backup data, changed source fingerprints, manager changes, or an unrecognized post-Apply state must cause Rollback to fail closed.

If Apply or Rollback may have crossed the external boundary and the result cannot be established, retain the existing Resource Ownership and Operations Indeterminate / human Resolution workflow. Do not automatically replay a mutation. A successful command exit without post-Apply verification is not sufficient evidence to release ownership.

## 9. Management connectivity safeguards

The most consequential network operations can sever the channel needed to observe or reverse them. Risk classification must be derived from the actual before / after topology and management-path evidence, not only from the action name.

Critical-risk examples include:

- Setting the management Interface DOWN or removing its address.
- Changing a default route, route table, gateway, or source policy used by Core / operator access.
- Removing a Bridge Port, changing its PVID / tagging, or changing Bridge membership on the management path.
- Deleting or replacing a Bridge, VLAN device, or uplink used by the management path.
- Applying a renderer or profile change that moves the target Interface to another manager or connection.

Require a separate management path such as an out-of-band console, a second independent interface / route, or an explicitly configured external probe able to confirm the new path. Capture its identity and expected endpoint in the Plan. Do not assume that a second IP address, the local Unix socket, or a successful local ping proves operator reachability.

For a disruptive Apply, the timed rollback must run locally even if Core, Jam, DNS, or the remote control path is unavailable. Confirmation should be bounded by an explicit timeout and bound to the same Plan digest and Resource ownership generation. A stale confirmation must not commit a newer operation.

## 10. Distribution and version compatibility

Do not choose a backend from a distribution name alone. Detect the installed manager, package / API version, kernel features, configured renderer, and operation-specific properties at runtime. Maintain a compatibility table in code and tests for minimum known API versions and known limitations.

Examples of version-sensitive areas include:

- Netplan renderer support, per-device renderer overrides, YAML schema additions, and `netplan try` behavior.
- NetworkManager checkpoint APIs, connection profile properties, Bridge / VLAN capabilities, and runtime managed-state behavior.
- systemd-networkd `networkctl reload` / `reconfigure` availability and the per-property mutability of existing `.netdev` devices. `ActivationPolicy=` and Bridge VLAN features also require version checks.
- Kernel bridge VLAN filtering, bridge netlink attributes, VLAN device support, and iproute2 JSON fields / command syntax.
- ifupdown2, wicked, and distribution-specific config layout differences.

Unknown versions or unknown property semantics must reduce advertised capabilities. Do not silently fall back from a Persistent backend to Runtime-only. The capability response should record the detected versions and exact reasons an operation is unavailable.

## 11. Migration from current Mutation handlers

Migration should be incremental and preserve the current execution safety model.

1. **Inventory only.** Add detection and capability reporting without enabling new writes. Expose per-Interface manager, renderer, source, versions, and evidence quality. Keep all current mutation gates disabled by default.
2. **Add versioned execution semantics.** Extend the typed Plan / intent contract with explicit `runtime_only` or `persistent` semantics and a selected backend identity. Include the fields in the Plan digest and the signed Agent intent. Existing schema-v1 Plans remain Runtime-only and are not silently reinterpreted.
3. **Add persistent snapshots and recovery journal.** Store persistent backup references and transaction state alongside existing Operations Backup evidence. Preserve Resource fencing and NonReplayable / Indeterminate behavior.
4. **Implement one manager backend end-to-end.** Include detection, typed configuration update, validation, atomic installation, timed rollback, Apply, Verify, and Rollback for a narrow operation set. Do not advertise capabilities until every required phase is implemented and verified.
5. **Migrate operation families individually.** Start with IPv4 / IPv6 static addresses and static routes, then Bridge / Bridge Port / VLAN, and finally disruptive Link State changes. The ordering can be adjusted by actual host needs and backend capability evidence.
6. **Retire direct runtime-only paths only after parity.** Continue to support explicit ephemeral operations where useful. Do not convert them to Persistent implicitly. A migration plan must address old Plans, old backups, and mixed Agent versions.

Keep the existing Operations Plan / Preview / Approval / Ownership / Apply / Verify / Rollback boundaries. Backend selection is additional immutable evidence for the Plan. The Agent must independently re-detect the manager and revalidate the exact capability before every consequential phase.

## 12. Implementation roadmap

| Stage | Scope | Exit condition |
|---|---|---|
| A. Detection foundation | Per-Interface ownership detection for Netplan, NetworkManager, networkd, ifupdown / ifupdown2, wicked, and known additional managers. | Accurate Managed / UnmanagedConfirmed / Conflicting / Unknown results with evidence and version data. No mutation. |
| B. Capability contract | Closed operation / backend / phase capability catalog and version gating. | Preview can explain why each operation is supported or rejected. Unknown is never executable. |
| C. Persistent transaction foundation | Persistent backup, fingerprint checks, atomic file updates, journal, local rollback watchdog, Agent restart / reboot recovery. | Simulated and disposable-environment recovery proves files and runtime state return to the captured state. |
| D. First persistent backend | Implement the first selected environment based on actual Marron host inventory. Prefer one narrowly scoped source / renderer combination. | Complete Persistent Apply / Verify / Rollback for one address / route operation with management-path protections. |
| E. Broaden operation coverage | Add static routes, Bridge creation, Bridge Port attachment, VLAN netdev, Bridge VLAN membership, and Link State in separate increments. | Each operation has a complete typed capability and saved-state Rollback contract. |
| F. Additional managers | Add other manager backends only where needed, including ifupdown2 / wicked as justified by demand. | Dedicated compatibility and recovery evidence per supported manager / distro family. |
| G. Migration and release gate | Migrate existing operations and validate mixed-version / failure recovery. | Release Gate evidence covers reboot persistence, manager reapply, lost connectivity, concurrent edits, and Agent / Core restart. |

The first Persistent backend should be selected after Stage A inventories the real hosts. NetworkManager direct profiles and Netplan-managed NetworkManager are different ownership modes and must be treated separately. The same distinction applies to systemd-networkd managed directly and Netplan-rendered networkd. Do not select an implementation target based only on popularity.

## 13. Open questions and required evidence

- Which Marron-supported distributions and release versions are in scope for the first Persistent backend?
- Which managers / renderers actually exist on intended deployment hosts, and which interfaces are managed by each?
- How will cloud-init and other generators declare ownership and avoid overwriting Marron-managed snippets on reboot or package upgrade?
- Which APIs reliably expose effective per-device ownership for each supported manager version? In particular, how should detection combine NetworkManager unmanaged state, networkd matching rules, and external udev policy?
- What file / profile formats can be edited without losing comments, unknown keys, or administrator-owned settings? Which sources will Marron own exclusively?
- What local watchdog survives Agent restart and host reboot, and how is its confirmation bound to a Plan digest and ownership generation?
- What independent management-path probe can be required when no out-of-band console is available?
- Which NetworkManager Bridge VLAN properties and Netplan renderer combinations provide the required tagged / untagged / PVID semantics across supported versions?
- What policy governs routes with multipath, policy routing, VRFs, link-local gateways, on-link routes, protocol metadata, and administrator-owned route entries?
- How are multi-file transactions recovered when the machine reboots between two file replacements?
- What is the compatibility policy for custom network automation that Marron cannot inspect?

Until each question is resolved for a target host and operation, the corresponding capability remains Unsupported or Unknown and Apply is rejected.

## 14. Source inventory

### Marron implementation inspected

| Path | Evidence used |
|---|---|
| `src/device_agent.rs` | `DeviceAgentConfig`, signed command envelope, durable command fence, `execute_accepted`, `validate_intent`, `validated_commands`, `ensure_runtime_ready`, `network_manager_state`, and Agent command status / recovery. |
| `src/adapters.rs` | `LinuxNativeAdapter::runtime_capabilities`, `collect_state`, `validated_operation`, `backup_config`, `apply_with_fencing`, `verify`, `rollback_with_fencing`, `apply_agent_intent`, `rollback_agent_intent`, and `supports_device_agent_rollback_action`. |
| `src/job_handlers/mutations.rs` | MTU / address and Bridge VLAN WorkPlan validation, immutable Plan binding, Apply / Verify / Rollback orchestration, and action-specific rollback handling. |
| `src/job_handlers/link_state.rs` | Link State WorkPlan validation, risk handling, and execution lifecycle. |
| `src/job_handlers.rs` | Default-off mutation handler registration and task kinds. |
| `docs/design/mutation-execution-foundation.md` | Existing mutation lifecycle, action catalog, phase distinctions, and Reconciliation read-back separation. |
| `docs/design/phase3-3-i-linux-bridge-vlan-mutation.md` | Bridge VLAN mutation boundary and implementation evidence. |
| `docs/design/phase3-3-j-link-state-mutation.md` | Link State risk and execution behavior. |
| `docs/design/phase3-3-k-interface-ip-address-mutation.md` | Address / IPAM constraints and management-connection risk. |

### External documentation

The following official or upstream documentation was consulted for the backend behavior and version-sensitive constraints. The installed host version must still be detected at runtime.

- [Netplan — Introduction](https://netplan.readthedocs.io/en/stable/structure-id/) — YAML sources, merge behavior, renderer generation, and handoff to NetworkManager / systemd-networkd.
- [Netplan — `netplan try`](https://netplan.readthedocs.io/en/stable/netplan-try/) — timed application and confirmation / rollback caveats.
- [Netplan — D-Bus configuration API](https://netplan.readthedocs.io/en/stable/dbus-config/) — reading merged configuration and creating / validating structured configuration objects.
- [NetworkManager — `nmcli` reference](https://networkmanager.dev/docs/api/latest/nmcli.html) — connection profiles, device state, and device checkpoints.
- [NetworkManager — D-Bus API](https://networkmanager.dev/docs/api/latest/) — manager / device / connection API and checkpoint operations.
- [systemd — `systemd.network`](https://www.freedesktop.org/software/systemd/man/latest/systemd.network.html) — `.network` matching and network configuration precedence.
- [systemd — `systemd.netdev`](https://www.freedesktop.org/software/systemd/man/latest/systemd.netdev.html) — Bridge and VLAN virtual device definitions.
- [systemd — `systemd.network` Bridge VLAN settings](https://www.freedesktop.org/software/systemd/man/latest/systemd.network.html#%5BBridgeVLAN%5D%20Section%20Options) — PVID / egress-untagged membership configuration.
- [systemd — `networkctl`](https://www.freedesktop.org/software/systemd/man/latest/networkctl.html) — reload and reconfigure operations and version notes.
- [ifupdown2 — `ifreload(8)`](https://github.com/CumulusNetworks/ifupdown2/blob/master/ifupdown2/man/ifreload.8.rst) — runtime reconciliation behavior and cases that may still require an interface flap.
- [iproute2 — `ip(8)`](https://man7.org/linux/man-pages/man8/ip.8.html), [`ip-link(8)`](https://man7.org/linux/man-pages/man8/ip-link.8.html), [`ip-address(8)`](https://man7.org/linux/man-pages/man8/ip-address.8.html), and [`ip-route(8)`](https://man7.org/linux/man-pages/man8/ip-route.8.html) — kernel runtime manipulation surface.

---

This document is a design proposal. It does not claim that any Persistent backend, manager detector, watchdog, or new Mutation has been implemented. The current runtime-only Mutation implementation and its existing release gates remain unchanged.
