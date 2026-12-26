# Marron Home Lab Mutation Validation Plan

**Date:** 2026-12-25<br>
**Status:** Investigation and test-environment design<br>
**Audit base:** `origin/main` snapshot `a938b5e7c273c6176b281e699dc7e16406d82380`

## 1. Purpose and operating policy

Marron is currently being developed for operation in the project owner's home-lab environment. Development should use real Linux networking behavior early, with problems recorded as GitHub Issues and addressed incrementally. The formal Release Gate is intentionally deferred until the required mutation surface has been implemented.

This document records the current implementation boundary and a safe, repeatable path for development validation. It does not enable a mutation flag, enroll or start an Agent, change a host network, or execute an Apply. Every future live experiment must have an isolated target, a known baseline, an observable result, and a tested recovery path appropriate to that operation.

## 2. Repository and implementation snapshot

### 2.1 Git state

The local `main` branch in the development checkout was at `fa3616e3a48f4a2592a54ae1331922918a6973e1` (2026-12-01) and is stale. The locally cached `origin/main` points to `a938b5e7c273c6176b281e699dc7e16406d82380` (2026-12-24 21:06 JST), whose first-parent history includes the merges for PRs #14, #16, #17, and #22. This cached ref is the audit baseline and the base used for this document.

The GitHub API and remote Git transport could not be reached during this audit because name resolution for `github.com` / `api.github.com` failed. Consequently, the current live `main` SHA, current open PR list, and live Draft/Open state of related PRs could not be independently refreshed. PR numbers above are confirmed from the locally cached `origin/main` merge history, not from a live GitHub query. Recheck these when connectivity returns before creating or updating a PR.

### 2.2 Current Codex execution host

The local command environment reported:

| Item | Observed value |
|---|---|
| OS | Linux Mint 22.3 (Zena) |
| Kernel | `7.0.0-44-generic` |
| Architecture | x86_64 |
| User | `maruo`, UID 1000 |
| Effective capabilities | `CapEff=0000000000000000` |
| Network inspection | `ip` and `bridge` netlink queries returned `Operation not permitted` |
| Network namespaces | `ip netns list` was denied by the same restriction |
| Marron Agent service/process | No matching systemd unit or process was observed |
| Listening TCP sockets | No Marron listener was observed |
| Containers | No Docker/Podman container listing was returned |

This is the local development execution environment. It is not evidence about the home server's live network. The host does not have effective `CAP_NET_ADMIN`, and the sandbox denied network inspection. It therefore cannot currently run the real Linux mutation campaign itself.

### 2.3 Home server observation status

A read-only SSH inspection was attempted using the configured alias `maruo-fujitsu-server`. The alias did not resolve in this execution environment (`Could not resolve hostname`). A direct-address attempt did not return an SSH result before the local tool timed out. The home server's current OS, interface names, routes, management path, Agent status, and installed packages therefore remain unverified by this audit.

Do not treat values from earlier conversations, inventory notes, or another machine as a fresh observation. Before a home-server campaign, collect a dated baseline directly on that server and record the exact management path and interface mapping. No command in this audit changed the home server.

## 3. Device Agent execution and enrollment

### 3.1 Process and transport model

`marron-device-agent` is a separate Linux process. The production mutation entry point is its protected Unix domain socket. The Agent exposes `/health`, `/v1/commands`, `/v1/status`, and `/v1/resolutions` on that socket. It does not expose a TCP mutation listener.

The Agent has an explicit `provision` action that creates a new SQLite state database and refuses to overwrite an existing file. `run` opens the provisioned database, checks its schema and enrollment identity, recovers interrupted commands conservatively, and binds the Unix socket. The socket is set to mode `0600`. Its parent directory, database, key, and Core-side enrollment configuration must also have restrictive ownership and permissions.

One Agent enrollment is bound to one Tenant and one Resource, with a Device Identity and Device Epoch. The Agent records a durable per-Resource command generation and operation ledger. Commands use an HMAC-SHA256 signed envelope containing the Tenant, Resource, device identity/epoch, Operation Run, operation and step identifiers, phase, ownership generation, Plan digest, and intent digest. The accepted time window is bounded. Stale generations, identity mismatches, conflicting operation IDs, and changed signed content are rejected.

A command is durably marked `running` before the child `ip` or `bridge` process is started. If the Agent restarts while a command is running, its status becomes `unknown`. The Agent does not assume whether the kernel change happened and does not blindly replay it. A status lookup uses the original operation ID. An unresolved command fences later writes until an authenticated resolution has been recorded.

### 3.2 Configuration inputs

`DeviceAgentConfig::from_env` currently requires:

- `MARRON_DEVICE_AGENT_TENANT_ID`
- `MARRON_DEVICE_AGENT_RESOURCE_ID`
- `MARRON_DEVICE_AGENT_DEVICE_IDENTITY`
- `MARRON_DEVICE_AGENT_DEVICE_EPOCH`
- `MARRON_DEVICE_AGENT_DATABASE_PATH`
- `MARRON_DEVICE_AGENT_SOCKET_PATH`
- `MARRON_DEVICE_AGENT_SHARED_KEY_FILE`
- `MARRON_DEVICE_AGENT_ALLOWED_INTERFACES`

`MARRON_DEVICE_AGENT_IP_BINARY` and `MARRON_DEVICE_AGENT_BRIDGE_BINARY` are optional absolute executable paths. Their defaults are `/usr/sbin/ip` and `/usr/sbin/bridge`.

Core reads one Resource configuration file from `MARRON_DEVICE_AGENT_CONFIG_DIR/<resource-uuid>.json`. The directory must be absolute and mode `0700` or stricter. The JSON file must be a regular file, mode `0600` or stricter, no more than 16 KiB, and must match the requested Tenant and Resource plus the enrolled Device Identity and Epoch. The socket and shared-key paths must be absolute. The shared key is loaded from a protected file and is never part of a command intent.

`MARRON_DEVICE_AGENT_ALLOWED_INTERFACES` is an exact interface-name allowlist. Interface names are limited to 15 ASCII alphanumeric, underscore, period, or hyphen characters. Every mutation intent must identify an allowed interface. For isolated testing, use only generated names such as `marron0`, `marronbr0`, or another test-specific prefix.

### 3.3 Runtime checks

Before dispatch, the Agent checks that:

1. Its current network namespace identity still matches the namespace captured when the Agent opened.
2. `CAP_NET_ADMIN` is effective.
3. The network-manager probe confirms an unmanaged scope. An active NetworkManager, systemd-networkd, ConnMan, Wicked, or networking service causes refusal. An unknown probe result also causes refusal.
4. The requested interface is in the enrollment allowlist.
5. The signed command identity, digest, phase, and Resource generation remain valid.

Core-side Adapter capability discovery exposes `config.apply` only when the explicit mutation setting is enabled, a matching Resource enrollment can be loaded, and the protected Agent socket is healthy. Rollback capability is advertised only for actions supported by the fenced Agent rollback implementation. Preview and read-only discovery do not themselves enable writes.

### 3.4 Deployment status in the repository

The current Compose file starts Core, the frontend, and PostgreSQL. It does not define a Device Agent service or a privileged network container. The repository contains the Agent binary and test launchers, but no production systemd unit or home-server Agent deployment manifest was found in the audited paths. A home-server installation procedure, service hardening profile, key provisioning procedure, and per-Resource enrollment lifecycle still need to be defined before unattended service deployment.

For the first live development campaign, launch a manually supervised Agent only inside the dedicated test network namespace. Do not install it as a general host service or give it an allowlist containing physical or management interfaces.

## 4. Linux Native Adapter capability boundary

### 4.1 Read-only operations

The Linux Native Adapter uses `iproute2` JSON output and `bridge` JSON output. Depending on executable availability, it can discover interfaces, link details, addresses, routes, VLAN data, bridges, bonds, and VLAN subinterfaces. It can take a runtime snapshot of these observations for Backup. The regular Adapter path does not advertise mutation merely because the Core process has network privileges.

The Adapter binding includes Tenant ID, Resource ID, and the current network namespace identity. Requests outside that binding, or after the process changes namespace, are rejected. Production direct `apply` and `rollback` methods reject unfenced mutation. Production changes must pass through the Resource-fenced Device Agent route.

### 4.2 Requested mutation matrix

The table distinguishes command implementation, end-to-end test evidence, and usable recovery capability. “Supported” in the Agent means that a constrained command exists. It does not by itself make the action eligible for production Apply.

| Operation | Linux command path in Agent | Verify / observed state | Fenced Agent Rollback | Current end-to-end evidence | Assessment |
|---|---|---|---|---|---|
| MTU | `set_mtu` | Yes | Yes | Real Agent Apply / Verify / Rollback and the MTU Job path are covered by disposable integration campaigns | Most complete mutation. Suitable for the first supervised development campaign in a dedicated namespace. |
| Link State | `set_link_state` (`up` / `down`) | Yes | Yes | `phase3_d2_full_core_device_agent_operations` applies `down`, verifies it, rolls back, and checks the original `UP` state on a disposable dummy interface | Technically testable now through a typed Operations Plan and enrolled Agent. Keep it inside a disposable namespace first. No general WorkPlan Job kind exists for it. |
| Bridge VLAN Filtering | `set_bridge_vlan_filtering` on an existing Bridge | Yes | Yes | The same real-Agent integration campaign enables filtering, verifies it, rolls back, and checks that filtering returns to disabled | Technically testable now through a typed Operations Plan and enrolled Agent. Use an isolated Bridge with no physical ports. |
| VLAN Membership | `add_bridge_vlan` / `remove_bridge_vlan` via `bridge vlan` | Yes | No | Command validation and state verification exist. The tested real-Agent Apply / Verify / Rollback campaign covers Bridge VLAN Filtering, not VLAN Membership rollback | Agent command execution and observation exist, but fenced Rollback is not implemented and `config.rollback` is not advertised for these actions. Do not Apply through a workflow that requires compensation yet. |
| IPv4 / IPv6 address add | `set_address` uses `ip address replace <CIDR> dev ...` | Yes, exact CIDR presence is checked against address observations | No | Validation and Verify logic exist. No complete real-Agent Apply / Verify / Rollback campaign for addresses was found | A constrained add/replace command exists and CIDR validation accepts both address families. There is no separately typed delete action and no fenced Rollback. Not ready for a compensatable mutation workflow. |
| Static Route | No Agent mutation action | Routes are read and included in Backup | No | No route mutation end-to-end test | Discovery and backup only. Route add/change/delete, desired-state validation, Verify, and Rollback must be implemented. |

### 4.3 Consequences for development order

The current first production Job Handler is `resource.interface.mtu.set`. Its schema is closed, it targets one WorkPlan Resource and one authorized interface, and it requires a current approved Plan digest, a distinct human Approval, Backup support, Rollback support, requester permissions, and Resource ownership fencing. It performs Apply, Verify, and compensating Rollback after a known Verify mismatch. Its retry classification is NonReplayable.

Link State and Bridge VLAN Filtering already have an end-to-end direct Operations / Agent test path. They can be developed and validated in the same controlled environment without introducing a broad generic command API. If those actions are later exposed through WorkPlan Jobs, each should receive its own closed Task kind and compensation rules.

VLAN Membership and address changes should remain capability-hidden for compensatable workflows until the Agent has a baseline-aware, fenced Rollback operation and the relevant failure cases are tested. Address rollback needs special care because restoring a full address set can interact with IPv6 link-local addresses, Duplicate Address Detection, temporary addresses, lifetimes, and addresses added by another actor after Backup. VLAN Membership rollback must distinguish the target membership from PVID, untagged, self, and range attributes so that unrelated entries are not overwritten.

Static Route requires its own explicit schema. At minimum, model address family, destination prefix, gateway, output interface, table, metric, scope, protocol, and relevant route flags. Rollback should restore only the exact route entry owned by the Plan and should fail closed if the route changed independently after Backup. Avoid accepting arbitrary `ip route` strings.

## 5. Safe test topology

### 5.1 Disposable user and network namespace

The existing `scripts/test-device-agent-netns.sh` is the preferred starting point. It builds the feature-gated Agent harness, records the original network namespace identity, and enters a disposable user namespace and network namespace with `unshare --user --map-root-user --net --fork`. Inside, it verifies that the namespace identity differs from the original host namespace and that `CAP_NET_ADMIN` is available. It creates only `marron0` and `marron1` dummy interfaces, then runs the endpoint campaign. The namespace disappears when the command exits.

The harness checks the Agent Unix socket, HMAC signatures, enrollment identity and epoch, operation deduplication, stale and conflicting generations, per-Resource serialization, restart handling, lost response reconciliation, Indeterminate fencing, and authenticated resolution. Its current device command cases exercise MTU. It is not evidence that all the other actions have equivalent endpoint tests.

The existing `scripts/test-device-agent-operations.sh` goes further. It starts a disposable PostgreSQL 18 container on a local Unix socket, enters a disposable user and network namespace, creates dummy interfaces, and runs the real Agent Operations integration campaign using test Core processes and enrolled Agents. Its current scenarios cover MTU Apply / Verify / Rollback, selected recovery cases, plus real-Agent Link State and Bridge VLAN Filtering Rollback. No home-lab PostgreSQL database or physical network interface is needed for that campaign.

### 5.2 Proposed extended topology

Extend the isolated campaign incrementally, keeping all created interfaces inside the disposable network namespace:

```text
Disposable user namespace + network namespace

  lo
  marron0 (dummy)             MTU / Link State / address tests
  marron1 (dummy)             independent Resource and concurrency tests

  marronbr0 (Linux Bridge)    vlan_filtering tests
    marronv0 (veth port)      tagged / untagged VLAN membership
    marronv1 (veth port)      second bridge port

  marron-r0 (veth endpoint)   IPv4 / IPv6 address and route tests
  marron-r1 (veth peer)       isolated peer for ping / route assertions
```

Create the Bridge and veth links only after namespace separation has been verified. Do not attach a veth or Bridge port to a physical interface. Do not move a host NIC into the test namespace. Use a small, documented VLAN ID set reserved for the test, and include the exact PVID / untagged state in both the baseline and assertions.

For IPv4, use a documentation or benchmark-only range reserved in the test design, such as `198.18.0.0/15`, and avoid overlap with the home LAN. For IPv6, use a test-specific Unique Local Address prefix under `fd00::/8`. The specific prefixes should be allocated once in the test fixture and must not appear on a host-facing NIC. Keep the test peer inside the same disposable namespace or a second disposable namespace connected only by a test veth pair.

For route tests, create a peer topology with at least two test-only links or namespaces so that route selection can be observed without changing the host default route. Test non-default routes first. Do not install a default route in the home-server namespace or in the root network namespace as part of this test plan.

### 5.3 Preconditions before any test writes

The launcher should fail closed unless all of the following are true:

- Current network namespace identity differs from the identity captured before `unshare`.
- `CAP_NET_ADMIN` is effective inside the disposable namespace.
- The Agent and Core test processes run inside the intended namespace. Their namespace identities are recorded in the test output.
- The Agent's exact interface allowlist contains only the generated test interfaces.
- The Agent socket, SQLite state, key, and Core Resource configuration live in a temporary private directory with restrictive permissions.
- PostgreSQL is disposable and test-only. The integration launcher must not use the home-lab production database URL.
- No physical NIC, existing bridge, VLAN trunk, management interface, or host default route is in the test topology.
- The test harness has a bounded timeout and removes only its own temporary resources after success. On failure, retain logs and state for diagnosis, and destroy the disposable namespace when the process exits.

A launcher must print the expected host namespace identity, current test namespace identity, test interface inventory, and enabled test flags before the first test mutation. Any mismatch aborts before creating the first link.

## 6. Home-server live testing precautions

### 6.1 Baseline and protected management path

Before connecting an Agent to the home server, perform a read-only inventory and save a timestamped baseline outside the target network. Record at least:

- `ip -d -j link show`
- `ip -4 -j address show` and `ip -6 -j address show`
- `ip -4 route show table all` and `ip -6 route show table all`
- `bridge -j link show` and `bridge -j vlan show`
- `ip netns list`
- `systemctl is-active NetworkManager systemd-networkd` and relevant network service state
- `readlink /proc/self/ns/net` and the Agent's `/proc/<pid>/ns/net`
- `CapEff` from `/proc/<pid>/status`
- Agent service status, socket path and mode, database path and mode, and the configured interface allowlist

Do not dump key contents, passwords, bearer tokens, or complete service environments into the audit log. Record whether the Agent is enabled and which flags are set without printing secret values.

Identify the exact interface and route carrying SSH, the home-server default route, and any bridge or VLAN through which the management session passes. Save an out-of-band recovery method such as local console access before attempting any mutation that could affect the host network. A second SSH session alone is not an adequate recovery plan if both sessions use the same interface or route.

### 6.2 Interfaces that must be excluded initially

The initial live campaign must not target:

- The physical NIC carrying SSH or the default route.
- Any physical NIC enslaved to a production Bridge or bond.
- The management Bridge, its ports, or any bridge carrying host or service traffic.
- Existing VLAN subinterfaces or trunk ports.
- The host loopback interface, default route, DNS path, or routes used to reach PostgreSQL, Core, or the Agent.

Do not set an Agent allowlist that includes these interfaces. Use a dedicated dummy interface or a dedicated virtual test link with a name reserved for Marron tests. Keep the first actual home-server test read-only until the same interface and target-binding path has been proven in the disposable namespace.

### 6.3 Network manager ownership

The production Agent currently refuses mutation when its network-manager probe reports Managed or Unknown. Do not bypass this check or disable NetworkManager / systemd-networkd on the home server to make a test pass. If the Agent and Core are intended to control an interface managed by one of those services, a future supported ownership / integration model must be designed and tested first.

The Linux Native Adapter binds to the namespace identity in which it was configured. For an initial Agent-on-home-server experiment, run both the relevant Adapter binding and Agent in the intended isolated test namespace. Merely setting an interface allowlist does not isolate an operation from the rest of the namespace.

### 6.4 Staged exposure

Use this order for future live work:

1. Complete the isolated namespace campaign for the exact operation and its rollback path.
2. Run read-only discovery and confirm the Agent's namespace, Resource binding, interface allowlist, network-manager result, and baseline on the intended home server.
3. Start with a dedicated disposable interface and non-routed test address. Verify that no host, service, or management route depends on it.
4. Use a single-resource Plan with the smallest possible scope and a distinct human Approval.
5. Observe Apply and Verify from the host and, where applicable, from a peer endpoint.
6. Exercise Rollback and independently verify the original state.
7. Record command ID, Run ID, Plan digest, Agent status, before/after state, and recovery result. Redact sensitive configuration.

Do not broaden the allowlist or switch to a production bridge / VLAN trunk as a shortcut after a successful dummy-interface test. Treat each newly exposed interface class as a separate risk and validation item.

## 7. Per-operation validation procedures

All procedures below are designs for future isolated tests. They were not executed during this audit.

### 7.1 Link State

**Current readiness:** end-to-end Apply / Verify / Rollback exists for a disposable dummy interface.

1. Create a dummy interface in the test namespace and record its original link flags.
2. Bind one Resource to that exact interface and verify `config.apply` and `config.rollback` are reported only when the dev flag and Agent are available.
3. Create a typed `set_link_state` Plan, Preview it, and record its immutable digest. Obtain a separate human Approval.
4. Apply `down`. Check the Agent operation status and then run Operations Verify.
5. Confirm the interface is down from `ip -j -d link show`.
6. Roll back through the same saved Backup. Verify that the original administrative state is restored.
7. Repeat with `up` only if the baseline and expected result differ. Include a negative test for an interface outside the Agent allowlist.

Do not conduct the first `down` test on a physical interface or a bridge carrying traffic. Verify distinguishes the administrative `UP` flag from carrier state; capture both flags and `operstate` in the evidence.

### 7.2 Bridge VLAN Filtering

**Current readiness:** end-to-end Apply / Verify / Rollback exists for a disposable Bridge.

1. Create `marronbr0` inside the test namespace with no physical ports and record `vlan_filtering` before the test.
2. Confirm the target is actually a Bridge and the Agent is authorized for that Bridge interface.
3. Preview and approve one `set_bridge_vlan_filtering` Plan.
4. Apply the opposite of the current filtering value and Verify it from the Bridge link JSON.
5. Roll back and verify the exact original filtering value.
6. Repeat with an injected Verify mismatch or interrupted Agent response only within the namespace, then exercise status lookup / Indeterminate handling before starting another write.

Changing filtering on an existing production Bridge can change how tagged and untagged frames are handled across every attached port. This operation remains excluded from a home-server production Bridge during development.

### 7.3 VLAN Membership

**Current readiness:** constrained Agent commands and read-only Verify exist. Production fenced Rollback is missing.

Before Apply can be considered, implement Agent-side Rollback that restores only the membership touched by the Plan while preserving PVID, untagged, self, and range attributes. Add capability tests proving `config.rollback` stays absent until this support is complete.

After that implementation, test in this order:

1. Create a disposable Bridge and at least two veth ports in the namespace.
2. Record the full Bridge VLAN state for the Bridge and each port, including PVID and untagged flags.
3. Apply one VLAN add or remove to a single test port and Verify the exact membership state.
4. Roll back and compare the complete saved membership set, not just the target VLAN number.
5. Test pre-existing membership, absent membership, duplicate add, absent delete, command timeout, Agent restart after dispatch, and independent membership drift.

Until these conditions pass, restrict VLAN Membership to validation and isolated command experiments that cannot be mistaken for a supported compensatable Operations workflow.

### 7.4 IPv4 / IPv6 address changes

**Current readiness:** one-address `set_address` command and address-presence Verify exist. Delete semantics and fenced Agent Rollback are missing.

Before enabling Apply in an Operations workflow, define explicit address add and remove actions, and implement a fenced Rollback that respects the original address attributes and concurrent changes. Consider IPv6 Duplicate Address Detection, tentative / deprecated status, scope, lifetimes, label, and automatically generated link-local / temporary addresses. A Backup taken before Apply must not authorize removal of a different address added later by another process.

Once implemented:

1. Use only a dummy or veth interface inside the disposable namespace.
2. Record the full IPv4 and IPv6 address inventory on the target interface.
3. Add one unique test prefix from the reserved test ranges, then wait for IPv6 DAD to finish where applicable.
4. Verify the exact address and its stable state from `ip -j address show`.
5. Roll back and confirm the original address inventory is restored while unrelated addresses remain unchanged.
6. Test already-present addresses, duplicate requests, address removal, IPv6 DAD failure, timeout, process restart, and concurrent external address changes.

The current `set_address` is an upsert (`ip address replace`), and its Verify check is address presence. That is insufficient to prove safe restoration of the previous address set.

### 7.5 Static Routes

**Current readiness:** read-only route discovery and Backup only. No route mutation path exists.

Do not try to encode static route changes using `set_address`, arbitrary command strings, or an Ansible fallback. First design a typed route object and desired-state schema, then implement validation, exact route observation, Agent command vocabulary, Apply, Verify, Backup, Rollback, and operation identity / fencing. Test unicast routes in a disposable namespace with a peer topology. Include IPv4 and IPv6, non-default tables, metric, gateway reachability, route replacement, duplicate route, missing route deletion, and concurrent route drift.

Avoid default route mutations until non-default route operations and their recovery behavior are complete. A host default route is part of the management plane and is outside the initial home-server test scope.

## 8. Apply, Verify, Rollback, and Indeterminate Recovery

### 8.1 Normal sequence

For each supported action, the intended Operations lifecycle is:

1. Read current observed state and create a Resource-bound Plan.
2. Preview validates the action and captures a digest. Preview is read-only.
3. Confirm Backup contains all fields needed for the specific rollback implementation.
4. Obtain a distinct human Approval bound to the exact Plan digest.
5. Apply checks requester authority, Discovery Authorization, Plan digest, Approval, Resource ownership, and Agent identity / epoch / generation before dispatch.
6. The Agent records the operation and generation before it invokes the constrained iproute2 command.
7. Verify independently reads observed kernel state and compares it with the Plan target.
8. If Verify fails with a known completed result, run the approved compensating Rollback and Verify the restored baseline.
9. Record Run IDs, Agent operation IDs, status transitions, before/after snapshots, and any errors.

A successful process exit is evidence that the command returned success. The independent Verify observation is still required to establish the desired state.

### 8.2 Unknown result and human reconciliation

If the Agent response is lost, the Agent restarts after the dispatch marker, or the command times out after it may have changed the kernel, treat the result as uncertain. Use the signed status lookup for the same operation ID. Do not create a replacement operation ID to retry the same intended change.

If status is `unknown`, or Core cannot reconcile the Agent status, stop further mutations to the Resource. Preserve the Agent database and its WAL / SHM files. Do not reprovision the Agent, delete its ledger, rotate Device Identity / Epoch, restore an older ledger, or clear Resource ownership as a shortcut. Collect current observed device state and trustworthy logs, compare them with the original Backup and command intent, and escalate to an authenticated human resolution with concrete evidence and rationale.

Marron's current Operations Recovery design retains the Resource Execution Ownership rows as Indeterminate and blocks new conflicting work until an explicit resolution. A lease timeout alone is not proof that the device change did not happen. Release the Resource only through the existing authorized resolution path after the device-side state and Agent ledger have been reconciled.

### 8.3 Rollback failure

A failed or uncertain Rollback is itself an uncertain external operation. Do not issue another Apply or a blind second Rollback. Retain the Resource owner, inspect the Agent operation status and actual device state, then record an evidence-backed human resolution. For a home-server incident that affects connectivity, restore management access through local / out-of-band console and the previously recorded baseline. Do not rely on an SSH command whose connection depends on the interface being changed.

## 9. Development-only mutation controls

### 9.1 Existing independent flags

The current code has two independent, default-off environment controls:

| Variable | Purpose | Required value |
|---|---|---|
| `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS` | Enables Resource-scoped Agent-backed Adapter mutation capability and the command dispatch guard | Exactly `1` |
| `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS` | Registers the current MTU mutating WorkPlan Job kind in the Core Job registry | Exactly `1` |

The first flag is required for direct Operations mutation through the Agent. The second is only required for the MTU WorkPlan Job handler. Registration alone does not make Adapter writes available, and the Adapter flag alone does not register the MTU Job kind. Both are unset by default in `compose.yaml` and in normal project startup. The existing namespace test launcher sets the Adapter flag only inside the namespace command. The operations campaign starts test Core processes with explicit test environment configuration.

Do not enable either variable on the home-server system service or the normal home-lab Compose deployment as part of this audit. No mutation flag was set during this work.

### 9.2 Recommended development profile

For repeatable development validation, use a dedicated launcher or service unit with a separate environment file available only to the test profile. It should:

- Refuse to start if the current network namespace identity equals the recorded host namespace identity.
- Require `CAP_NET_ADMIN` and confirm that the test namespace is unmanaged.
- Require a test-only Resource enrollment, temporary Agent database, temporary key, private socket directory, and a strict interface allowlist containing only test-created interfaces.
- Set `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1` only in the isolated Agent / Core test process tree.
- Set `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1` only when a test specifically exercises the MTU WorkPlan Job handler.
- Never inherit these variables from the login shell or normal Compose environment. Print their enabled / disabled state without dumping key material.
- Stop and fail closed if the namespace identity changes, the allowlist contains a non-test interface, or the Agent is unavailable.

The present code does not have a separate named development profile or a central profile guard. Those safeguards are recommendations for the launcher / deployment layer. The existing two flags remain the only implemented mutation switches. A future configuration improvement could add a single explicit `isolated-development` policy that checks namespace identity and the test-interface allowlist before allowing either flag to become effective. It should preserve default-off behavior and should not grant a generic mutation capability.

### 9.3 Production separation

Do not place either mutation flag in the ordinary home-lab Compose file, shared `.env`, shell profile, or production Agent unit. For a dedicated development campaign, use an explicit command-scoped environment and a separate Core / Agent process tree. Keep credentials and state in a private temporary directory and destroy only resources owned by that test fixture.

## 10. Execution roadmap

The following order allows useful development validation while the broader feature set is still being implemented:

| Step | Work | Exit condition |
|---|---|---|
| A | Run the existing Agent netns and real-Agent Operations campaigns in an execution environment with user namespaces, `unshare`, iproute2, Docker, and CAP_NET_ADMIN inside the disposable namespace | Existing MTU, Link State, Bridge VLAN Filtering, and recovery scenarios pass without a home-server network dependency |
| B | Add repeatable Bridge + veth + VLAN Membership fixtures and complete fenced Agent Rollback | VLAN add/remove Apply / Verify / Rollback and interrupted-operation cases pass |
| C | Define explicit IPv4 / IPv6 add/remove semantics and complete Agent Rollback | Address inventory is restored without deleting unrelated or kernel-managed addresses |
| D | Design and implement typed Static Route Apply / Verify / Rollback | IPv4 / IPv6 route cases pass in disposable topologies, including unknown-result recovery |
| E | Add an isolated-development launcher/profile guard and deployment instructions for the Agent | Guard proves that only a disposable namespace and test interface allowlist can receive mutation flags |
| F | Begin limited home-server live development checks, initially using read-only discovery and a dedicated disposable virtual interface | Management path, namespace, Agent identity, allowlist, baseline, rollback, and out-of-band recovery are documented and checked |
| G | Once the required mutation surface is implemented, run the consolidated formal Release Gate | All required actions and cross-cutting recovery / security conditions pass on the supported deployment matrix |

Do not make Step F a prerequisite for continuing implementation of Steps B through E. The current local Codex sandbox cannot provide the required `CAP_NET_ADMIN` and netlink visibility, so execute Step A on an appropriately provisioned disposable Linux environment when available.

## 11. Release Gate relationship

The existing D.2-D documentation records useful real-Agent and multi-Core recovery campaigns and also records remaining formal release gaps. That work provides reusable test evidence for the implemented MTU, Link State, and Bridge VLAN Filtering paths. It does not close the future mutation operations listed in this document.

Per the current project direction, continue development-time testing incrementally and record newly discovered problems as GitHub Issues. Defer the consolidated formal Release Gate until the required mutation operations have been implemented. Before calling that gate complete, cover each supported mutation action across Preview, Backup, distinct Approval, Apply, Verify, Rollback, lost response, Agent restart, Core restart, Indeterminate Recovery, human resolution, resource fencing, and negative authorization / target-binding cases. Also verify the deployment-specific network-manager and namespace constraints. Keep all production-facing mutation flags off until the project's release decision explicitly changes that state.

## 12. Audit limitations and follow-up evidence

The audit was read-only. It did not run Cargo tests, build or provision a Device Agent, enter a new network namespace, set mutation flags, create virtual network interfaces, or call any Apply / Verify / Rollback endpoint. The local environment lacked effective capabilities and denied netlink access, and the home server was unreachable by its SSH hostname in this session.

The following items remain unverified and should be recorded as follow-up work:

- The actual home-server OS, kernel, package versions, physical interface / Bridge / VLAN topology, current SSH path, and default route.
- Whether the home server has `CAP_NET_ADMIN` available to a dedicated Agent process and whether its network-manager probe would report Unmanaged.
- Whether an Agent is already installed or enrolled on the home server, and the exact service / socket / key / database locations.
- A complete live GitHub refresh of `main`, all related PRs, and their current Open / Draft states. The available `origin/main` ref is a cached snapshot.
- Real-Agent Apply / Verify / Rollback for VLAN Membership and IPv4 / IPv6 address operations after their missing Rollback paths are implemented.
- All Static Route mutation behavior, which is not implemented in the current Agent / Adapter path.
- Reproducible bridge, veth, VLAN membership, and dual-stack address / route fixtures in the existing automated netns campaign.
- A dedicated home-lab Agent installation and operational recovery runbook.

No conclusion in this document should be interpreted as approval to mutate the home-server management network.

### 12.1 Implementation references

The conclusions above were checked against these files in the audit-base checkout:

| File | Relevant implementation or evidence |
|---|---|
| `src/device_agent.rs` | Agent configuration, protected enrollment, signed commands, interface allowlist, supported actions, runtime guards, status and resolution |
| `src/device_agent_main.rs` | Separate Agent `provision` and `run` entry points |
| `src/adapters.rs` | Linux Native Resource / namespace binding, discovery, capabilities, Preview / Apply / Verify / Backup, Agent Rollback support |
| `src/job_handlers.rs` and `src/job_handlers/mutations.rs` | Independently gated registration and the single MTU mutating WorkPlan Job handler |
| `src/device_agent_netns_harness_main.rs` | Actual Agent process / Unix socket endpoint harness, currently exercising MTU commands and recovery |
| `scripts/test-device-agent-netns.sh` | Disposable user + network namespace launcher for the Agent endpoint harness |
| `scripts/test-device-agent-operations.sh` | Disposable PostgreSQL and network namespace launcher for the real-Agent Operations campaign |
| `src/operations_integration_tests.rs` | `phase3_d2_full_core_device_agent_operations`, including real-Agent Link State and Bridge VLAN Filtering Apply / Verify / Rollback cases |
| `compose.yaml` | Normal Core / frontend / PostgreSQL deployment, with no Device Agent service or mutation flags |
