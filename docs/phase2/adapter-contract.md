# Phase 2 Device Adapter and Discovery Contract

**Status:** Agent 3 implementation contract
**API prefix:** `/api/v1`
**Persistence migration:** `m20261202_000009_device_adapters_discovery` (`migrations/0009_device_adapters_discovery.sql`)
**Depends on:** Phase 1 Resource / Relation / Auth / Discovery tables. Network inventory consumers must follow [network-model-contract.md](./network-model-contract.md) when that Agent 1 contract is merged.

This document defines the Core service boundary for Agent 4 Operations / Map. It describes adapter execution, capability checking, authorization, data returned from device reads, errors, and the explicit hand-off for creating an operational Plan.

## Responsibilities and data ownership

- `resources` remains the identity registry. Every Discovery authorization, observation, Desired State, Snapshot, Drift candidate and backup references a Resource in the same tenant.
- Device Interface, Port, VLAN, VRF, L2Domain, Cable and Connection records belong to Agent 1's Network Model. Agent 3 does not create a parallel network inventory. It produces normalized observed facts; a future reconciliation mapper may propose typed Network Model changes for explicit review.
- IP addresses, prefixes and allocations belong to Agent 2. Discovery output can include addresses and prefixes as evidence, but does not allocate or claim them.
- `resource_desired_states` stores operator-owned Desired State. `device_observations` stores immutable facts returned by an Adapter. `device_snapshots` stores immutable successful read snapshots. A Discovery run never writes Desired State or managed Network Model records.
- `drift_candidates` stores differences and user decisions. Agent 4 can turn a candidate into a Plan through the `device_plan_requests` hand-off table or by directly invoking the Adapter service contract below.

## Adapter registry

Core owns one process-local `AdapterRegistry`, keyed by the stable adapter ID returned by `DeviceAdapter::id()`. Registration replaces an existing entry with the same ID. The default registry contains:

| Adapter ID | Purpose | Runtime availability |
| --- | --- | --- |
| `linux-native` | Read and limited runtime changes through Linux `iproute2` and `bridge` | Advertises only capabilities whose commands and permissions can be confirmed |
| `ansible-runner` | Read-only Discovery and Verify through a static INI inventory | Advertises target-scoped read / verify capabilities only; generic Playbook Preview and Apply are unavailable |

The registry is independent of Discovery source configuration. A `discovery_sources.driver` value refers to the adapter ID selected for reads. Operations may select another adapter for `plan`, `apply`, `verify`, backup or rollback when that Adapter advertises the required capability. One Resource may use `linux-native` for Discovery and `ansible-runner` for additional read-only collection / Verify; Ansible configuration remains unavailable until it has a truthful, constrained Plan implementation.

### Rust service interface

The service API is in `src/adapters.rs`:

```rust
#[async_trait]
pub trait DeviceAdapter: Send + Sync {
    fn id(&self) -> &'static str;
    async fn get_capabilities(&self) -> CapabilitySet;
    async fn get_capabilities_for(&self, request: &AdapterRequest) -> CapabilitySet;
    async fn discover(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError>;
    async fn get_state(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError>;
    async fn plan(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError>;
    async fn apply(
        &self,
        request: &AdapterRequest,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError>;
    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError>;
    async fn backup_config(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError>;
    async fn rollback(
        &self,
        request: &AdapterRequest,
        backup: &serde_json::Value,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError>;
    async fn subscribe(
        &self,
        request: &AdapterRequest,
    ) -> Result<AdapterEventStream, AdapterError>;
}
```

The source code gives the optional methods safe defaults that return `unsupported_operation`. `get_capabilities_for` defaults to an empty set: a process-wide declaration cannot prove that an individual Resource supports an operation. An Adapter must opt in after validating the target. Do not infer support from an SSH, NETCONF, REST or other protocol name.

`AdapterRequest` contains `tenant_id`, `resource_id`, a set of requested capabilities, the complete authorized `protocols` list, an Adapter-specific JSON target, and an optional credential value. Agent 4 can resolve credentials with `device_discovery::load_authorized_credential(db, tenant_id, resource_id, authorization_id, for_configuration, vault)`. The secret is carried inside a non-cloneable `SecretValue` that redacts `Debug` output, can scrub its values from Adapter results and errors, and zeroizes its contents on drop. The helper confirms the tenant and Resource match, the authorization is enabled, read access is granted, and (for configuration operations) `config_change_allowed` is true. It returns a `SecretValue` whose contents are cleared when dropped. Agent 4 must still perform its own `devices:config` policy check and Plan approval. Credentials are decrypted only at the point of use, are not persisted in request logs or Adapter results, and must be cleared as soon as execution finishes. `AdapterResult` contains `data` and non-secret `metadata` JSON values. `AdapterEventStream` is a Tokio channel carrying normalized `AdapterEvent` values (or structured stream errors) for adapters that support pushed updates. The current built-in adapters return `unsupported_operation`; the Discovery scheduler polls those sources at their authorized interval.

`AdapterError` is stable structured failure data:

| Field | Meaning |
| --- | --- |
| `code` | Machine-readable identifier such as `capability_unavailable`, `permission_denied`, `timeout`, `ansible_failed` or `network_manager_unknown` |
| `message` | Sanitized human-readable explanation; never include credentials or command environment values |
| `retryable` | Whether retrying the same request may succeed without changing the request |

Callers should preserve `code` and `retryable` when translating an error to an API response or Plan result. Unsupported operations and missing capabilities are rejected before the Adapter operation is called.

### Capability identifiers

Capabilities are per Adapter instance and are checked immediately before execution:

| Capability | Operation |
| --- | --- |
| `discovery.interfaces` | Read interface identity, MAC, MTU and link state |
| `discovery.addresses` | Read interface addresses |
| `discovery.vlans` | Read VLAN interfaces and bridge VLAN membership |
| `discovery.routes` | Read routing tables |
| `state.read` | Read the Adapter's supported current state |
| `config.backup` | Produce a configuration/runtime backup payload |
| `config.validate` | Validate or preview a proposed configuration |
| `config.apply` | Apply a configuration change |
| `config.rollback` | Restore a supported prior configuration |
| `config.verify` | Verify the resulting state |
| `config.subscribe` | Receive pushed change notifications |

The Linux Native Adapter is bound to one explicit `(tenant_id, resource_id, network namespace identity)` tuple. `bind_to_current_namespace` records the current namespace device/inode and symlink identity; every read and configuration phase rechecks that identity and request IDs before running a command. The default registry binds only when both `MARRON_LINUX_NATIVE_TENANT_ID` and `MARRON_LINUX_NATIVE_RESOURCE_ID` are valid UUIDs. Otherwise it remains unbound and advertises no target capabilities. It never infers a local target from an arbitrary Resource ID. Namespace changes or disappearance fail closed. A remote Linux host must be reached through a separately authenticated Host Agent / Marron Jam connection; the local adapter must not be used as a remote-host substitute.

For a bound target, Linux Native advertises only discovery capabilities supported by installed `ip` / `bridge` commands. It reports `config.apply` and `config.rollback` only when it has `CAP_NET_ADMIN`, no Netplan configuration files are present, and `NetworkManager`, `systemd-networkd`, ConnMan, Wicked and the `networking` service are confirmed inactive (or confirmed not installed / masked) through systemd unit load and active states. If process privileges or service state cannot be inspected, change capabilities remain unavailable. Its implemented actions are MTU, link state, address assignment, bridge VLAN membership and Bridge VLAN filtering. Verify compares the requested field against a fresh observed state and returns expected / actual / match / error details. Backup captures runtime state and Rollback restores the supported action from that snapshot. Its `subscribe` operation is unsupported, so authorized sources use bounded polling.

The optional Ansible Runner is currently a read-only Discovery / Verify adapter. A generic Ansible Playbook is arbitrary executable code: `--check --diff` is not a side-effect boundary, and a read-only facts comparison is not a truthful preview of the tasks that would run. Marron therefore returns `ansible_preview_unavailable` from `plan()` and does not advertise `config.validate` or `config.apply`; Operations cannot create a successful Preview or proceed to Apply with this Adapter. This is intentional fail-closed behavior, not a successful empty diff. A future declarative Ansible planner must validate every supported task and reject `command`, `shell`, `raw`, `check_mode: false`, custom modules, callbacks, lookups and other execution hooks before those capabilities can be exposed.

For read-only Discovery and Verify, `get_capabilities_for` requires a static INI inventory and a single unique host alias selected by `limit`. SSH hosts must also have a Resource-authorized `management_address`. Only `ansible_connection=ssh|local`, `ansible_host`, `ansible_port`, and `ansible_user` host variables are accepted; duplicate aliases, duplicate variables, arbitrary `ansible_*` variables, directives, dynamic inventory and inventory scripts are rejected without invoking Ansible. The Resource-to-host mapping is explicit in the Discovery Authorization: `tenant_id`, `resource_id`, `adapter_id`, `inventory`, `limit`, and `management_address` are stored together. Before a grant is created or retargeted, its `management_address` must be a unicast IPAM address assigned to exactly one Interface on that Resource. The same address must not be assigned to another Resource in any L2Domain or VRF; this deliberately rejects overlapping IPAM addresses because the Ansible Runner has no network-scope selector. The selected host's resolved `ansible_host` (or its alias when no `ansible_host` is set) must equal that IP address, and exactly one Inventory alias may resolve to it. Discovery and every Operations Adapter phase recheck the IPAM binding, so later IPAM reassignment or an Inventory edit cannot silently retarget the Resource. Operations also captures the authorization's Resource / Adapter / target fingerprint in Plan preconditions and includes it in the Plan digest. It checks the mapping again after Preview and before Apply, Verify, or Rollback, while the production bridge compares the live authorization target with the pinned target again before every adapter call. A retargeted Plan is rejected and needs a fresh Preview and approval. Request fields cannot replace or change any saved authorization property. A Resource without one explicit, unique host and matching management address cannot use this Adapter through Operations.

Read-only collection invokes only fixed `ip -j` / `bridge -j` commands through Ansible's built-in `command` module. It does not parse or execute the configured playbook during Discovery / Verify. The process receives a cleared environment, a private temporary HOME / result directory, `/dev/null` Ansible configuration, the INI inventory plugin only, and SSH configuration hooks are disabled; trusted known-host keys and an explicitly connected SSH agent may be forwarded. Only a small allowlist of connection credentials is passed through a mode-`0600` temporary extra-vars file. Backup and rollback remain unavailable. A truthful plan and explicit approval are required before any future configuration capability is advertised.

The `/api/v1/adapters` and `/api/v1/adapters/{adapter_id}/capabilities` endpoints expose process availability only. Use `POST /api/v1/resources/{resource_id}/adapters/{adapter_id}/capabilities` with an Adapter-specific target to resolve capabilities for a tenant-scoped Resource. Operations and Discovery also call `get_capabilities_for` for each Resource immediately before use; a multi-Resource report contains only capabilities supported by every selected target. These endpoints are tenant-authenticated and require `adapters:read`.

## Plan / Apply boundary for Agent 4

Agent 4 owns user-facing Plan lifecycle, approvals, Plan digests, apply job state, and operational UI. It can use the `AdapterRegistry` and `DeviceAdapter` trait directly inside Core:

1. Resolve the tenant-scoped Resource and selected Adapter.
2. Check the relevant capability (`config.validate`, then `config.apply`, `config.verify`, and optionally `config.backup` / `config.rollback`). Reject unsupported capabilities before execution.
3. Call `plan()` to obtain a non-mutating preview. Persist the preview, its inputs and preconditions in the Agent 4 Plan model.
4. On approval, re-check the target Resource, Adapter capability, policy, Plan digest and preview preconditions. Do not reuse a stale approval.
5. Call `apply()` with `ApplyAuthorization { approved: true, change_allowed: true }` only after those checks succeed. `change_allowed` must reflect a tenant and Resource scoped permission, not a Discovery read grant.
6. Record the Adapter result or structured error on the execution. Call `verify()` only when `config.verify` is present. Keep partial failures and verification failures visible.
7. Call `rollback()` only when `config.rollback` is present and the Plan policy explicitly authorizes the rollback. Load a backup through `device_discovery::get_config_backup` (or the protected backup API), verify its Adapter and Resource binding, then supply its `backup_payload` and explicit authorization. The Linux Adapter independently rejects a backup whose adapter ID or Resource ID does not match the request.

The Adapter `apply` and `rollback` methods independently fail closed unless both authorization flags are true. The HTTP API in this Agent exposes Plan preview, verification and backup, but deliberately does not expose a generic Apply endpoint. Agent 4 should bind Apply to its Plan and approval lifecycle. Do not call an Adapter directly from an unauthenticated worker or treat `discovery_authorizations.config_change_allowed` as approval of a particular Plan.

### Agent 4 hand-off for drift Plans

`POST /api/v1/drift/{drift_id}/decision` with `{"action":"plan"}` creates a `device_plan_requests` row containing the tenant, Resource, Drift candidate, source Observation / Snapshot identifiers, JSON Pointer path, desired and observed values, and requester principal. The Drift status becomes `plan_requested`. Agent 4 can claim and translate this request into its own canonical Plan. The hand-off does not apply a change and does not mark Desired State as satisfied.

## Authorized Discovery

Discovery is opt-in per Resource. A tenant must have a Phase 1 Discovery source whose `driver` is a registered Adapter ID. An authorization then binds that source to one Resource and records:

- allowed protocol identifiers and read capabilities;
- an optional tenant-scoped credential reference;
- polling interval (300 to 86,400 seconds; default one hour);
- read permission and a separate configuration-change permission;
- enabled state and the next scheduled run time.

Creating an authorization validates the source, Resource, Adapter registration, selected capabilities and credential tenant. The read capabilities must be Discovery capabilities or `state.read`; configuration permissions cannot be added to the read capability list. The configuration-change flag requires a separate `devices:config` Resource policy grant. It is not by itself an Apply approval.

The background scheduler wakes every 30 seconds, selects at most 20 due enabled authorizations at a time, runs a newly granted or re-enabled authorization on its next scheduler tick, then schedules later runs at the configured interval. Each authorization stores an Adapter-specific `target` object (for Ansible, a static inventory path, one-host `limit`, and a management address verified against the Resource's IPAM assignments); Core rejects mismatched tenant and Resource identifiers and stamps the authenticated database identities. Ansible rechecks the IPAM relationship when Discovery runs and before every Operations Adapter call, so removed, reassigned, or ambiguous addresses invalidate the grant. PostgreSQL leases have unique UUID owners. Before an Observation, Snapshot, Drift candidate, or scheduler result is persisted, the worker locks the authorization row in the same transaction and verifies that its non-expired lease timestamp and owner still match; a worker that lost its lease cannot persist late results. Failures persist their code/message and use bounded exponential backoff up to 24 hours; success clears the failure counter. No source is polled until an authorization is explicitly created. Adapters without push subscriptions use this scheduler; the minimum interval is five minutes.

### Credential vault

`device_credentials` stores only an AES-256-GCM encrypted JSON object and its 12-byte nonce. Tenant UUID is authenticated as AEAD additional data, preventing a ciphertext from being decrypted in another tenant. The encryption key is supplied out of band through one of:

- `MARRON_CREDENTIAL_MASTER_KEY`: exactly 64 hexadecimal characters;
- `MARRON_CREDENTIAL_MASTER_KEY_FILE`: a file containing that key, with Unix permissions `0600` or stricter.

The key is never stored in PostgreSQL. If the key is absent, credential creation and credential-backed runs are unavailable. If it is malformed or the key file permissions are too broad, the vault is not initialized. Credential API responses return metadata only. Audit entries contain credential identifiers and type, never the encrypted or decrypted payload. A production deployment must manage and back up this key independently from database backups.

Ansible read-only credentials are filtered to `ansible_user`, `ansible_password`, and `ansible_ssh_pass`, passed through a temporary mode-`0600` extra-vars file and deleted after process completion. Arbitrary credential keys cannot override Ansible connection, module or command selection. The Runner clears the inherited environment, uses a private temporary HOME, disables user Ansible / SSH configuration and plugins, restores only the minimum process environment, and retains trusted known-host keys. Captured errors and results are redacted. Do not print secrets from custom modules or callbacks if a future constrained planner adds them.

## Observation, Snapshot and Desired State

Successful reads produce immutable `device_observations` and `device_snapshots`. An Observation records the authorization, Resource, Adapter, protocol, observation and receive times, success state, normalized facts, and optional sanitized error code/message. Successful observations get a Snapshot. Failed observations are stored with an empty normalized object and no Snapshot. Snapshots and observations are append-only at the database level.

Normalized Linux facts currently contain:

- interfaces, interface type/kind, ifindex, MAC address, MTU, link state, flags, master and parent;
- addresses and prefixes from `ip -j address`;
- routes from `ip -j route show table all`;
- bridge VLAN membership from `bridge -j vlan show`;
- derived VLAN, Bridge and Bond interface groups.

The Adapter strips keys that look like passwords, secrets, tokens, credentials, private keys, authorization headers and API keys before facts are persisted. Payloads are bounded to 512 KiB. Error messages are also bounded and sanitized. High-frequency metrics are outside this model.

`resource_desired_states` is a separate tenant-scoped, one-row-per-Resource record with a monotonically increasing version and the principal that last updated it. Desired State must be a JSON object under 512 KiB and may not contain credential-like keys. It changes only through the explicit Desired State API or the explicit Accept decision described below. Discovery never copies Observed State into Desired State automatically.

## Drift decisions

When a Resource has Desired State, each successful Snapshot is flattened to JSON Pointer paths and compared with the Desired State. A differing path becomes a tenant-scoped `drift_candidates` record with desired and observed values, source Observation and Snapshot IDs, first / last seen times, status and optional decision metadata. Equal values do not create a candidate. Candidates that are no longer different are marked `resolved`.

`POST /api/v1/drift/{drift_id}/decision` supports:

| Action | Effect |
| --- | --- |
| `accept` | Explicitly copies that observed value into Desired State and increments its version; a later successful read resolves the candidate |
| `ignore` | Marks the candidate ignored; it remains visible and returns to pending if the compared values change |
| `investigate` | Marks it for human investigation |
| `plan` | Creates a `device_plan_requests` hand-off for Agent 4 and marks it `plan_requested` |

All decisions require the caller's `discovery:manage` permission scoped to the Resource and are audited. They do not mutate Agent 1's Network Model. A future typed reconciliation workflow can use the same provenance identifiers and explicit review boundary.

## HTTP API summary

All listed routes require bearer authentication and tenant-scoped policy authorization. List routes return `{ "items": [...] }`; create routes return `201 Created`; normal reads and decisions return `200 OK`.

| Route | Method | Policy action | Purpose |
| --- | --- | --- | --- |
| `/api/v1/adapters` | GET | `adapters:read` | List adapters and current capabilities |
| `/api/v1/adapters/{adapter_id}/capabilities` | GET | `adapters:read` | Query one Adapter's capabilities |
| `/api/v1/device-credentials` | POST | `discovery:manage` | Encrypt and store a credential, return metadata only |
| `/api/v1/discovery/authorizations` | GET / POST | `discovery:read` / `discovery:manage` | List or grant per-Resource discovery |
| `/api/v1/discovery/authorizations/{id}` | PATCH | `discovery:manage` on Resource | Disable/revoke or update interval/read/config permission |
| `/api/v1/discovery/authorizations/{id}/run` | POST | `discovery:read` on Resource | Trigger one authorized read |
| `/api/v1/resources/{id}/observations` | GET | `discovery:read` on Resource | List immutable observations |
| `/api/v1/resources/{id}/snapshots` | GET | `discovery:read` on Resource | List immutable snapshots |
| `/api/v1/resources/{id}/desired-state` | GET / PUT | `discovery:read` / `desired:write` | Read or set Desired State |
| `/api/v1/resources/{id}/drift` | GET | `discovery:read` on Resource | List drift candidates |
| `/api/v1/drift/{id}/decision` | POST | `discovery:manage` on Resource | Accept, Ignore, Investigate or request a Plan |
| `/api/v1/resources/{id}/adapters/{adapter_id}/plan` | POST | `discovery:read`, `devices:plan` | Request an Adapter preview |
| `/api/v1/resources/{id}/adapters/{adapter_id}/verify` | POST | `discovery:read`, `devices:verify` | Verify state through a capable Adapter |
| `/api/v1/resources/{id}/adapters/{adapter_id}/backup` | POST | `discovery:read`, `devices:backup` | Store an immutable Adapter backup |
| `/api/v1/resources/{id}/config-backups` | GET | `devices:backup` on Resource | List backup metadata |
| `/api/v1/resources/{id}/config-backups/{backup_id}` | GET | `devices:backup` on Resource | Retrieve a tenant- and Resource-scoped backup payload for a Plan rollback |

Adapter-specific `target` bodies are validated by the selected Adapter. Linux currently accepts `{"target":{"action":"set_mtu","interface":"eth0","mtu":1500}}` and `{"target":{"action":"set_link_state","interface":"eth0","state":"up"}}`. These requests go to Plan preview; direct API Apply is not exposed.

## Migration and integration notes

Migration 0009 is additive and creates only Device Adapter / Discovery tables. It follows Phase 1 migration 0006 in this branch. When Phase 2 branches are integrated, keep Agent 1's Network Model migration 0007 and Agent 2's IPAM migration 0008 before migration 0009, and preserve all existing migration files. The contract depends on the shared Resource / Relation identity and Agent 1's stable Interface / Port / VLAN identifiers without copying their tables.

The periodic scheduler timer and due-item selection are process-local, but execution is claimed through PostgreSQL leases with unique UUID owners. Multiple Core replicas sharing the database may wake and select the same due authorization, but only one can hold its unexpired lease; result and scheduler writes are fenced by a row lock and owner check in one transaction. This prevents concurrent duplicate execution across replicas, but it is not a durable distributed job queue or leader-election service. Retention, event streaming and a durable job queue remain future work; the polling interval is intentionally conservative and no high-frequency metrics are collected.

## Relationship to the Plugin System

The process-local `AdapterRegistry` and `DeviceAdapter` trait described here are implemented on the Phase 2 branch. They are an Adapter mechanism, not a general Plugin Manager. Plugin installation, OCI distribution, Tenant activation, Extension Registry, Plugin-specific Permission grants, and external Plugin Runtime are not implemented. Future integration should preserve the per-target capability checks, authorization binding, Secret handling, and fail-closed behavior defined by this contract. See [Plugin System Design](../plugin-system.md).
