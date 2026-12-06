# Phase 2 Agent 4: Operations and Integrated Infrastructure Map

## Ownership

Agent 4 owns the Operations lifecycle, work / maintenance protection, map view
groups, the integrated map UI, and the internal orchestration boundary used to
call Agent 3 adapters. It consumes the shared Resource / Relation and Network
Model identities, IPAM endpoints, and Discovery state. It does not create
parallel resource, network, IPAM, or adapter registries.

## Operations lifecycle

```text
Desired State
  -> Plan
  -> Preview (capability check, state snapshot, validation, impact, digest)
  -> Approval when required
  -> Apply (backup, resource lease, precondition check)
  -> Verify
  -> Result / optional Rollback
```

Preview expires after 30 minutes. Apply, Verify, and Rollback require the
current SHA-256 plan digest. Every target Resource must belong to the current
tenant. Resource database rows are locked while execution leases are acquired;
an active lease prevents a second operation and prevents a new work /
maintenance protection from racing with an operation. A heartbeat renews the
15-minute lease while an adapter call is running.

High or critical risk, missing backup, missing rollback support, and management
connection risk require a second principal to approve. The plan creator cannot
approve their own plan. Failed validations block Apply. Device calls are only
made by the explicit Apply, Verify, or Rollback endpoint. The production Core
entry point injects `AdapterRegistryOperationsBridge`; missing adapters and
missing capabilities fail closed. The unavailable bridge remains a test-only
fallback.

Apply stores backup references and the Plan Digest in the operation run. Backup
payloads remain in Agent 3's tenant-scoped `device_config_backups` store. A
Rollback resolves every reference by tenant, Resource, backup ID, and Adapter
ID, then passes those payloads to the bridge in memory. Incomplete, missing, or
cross-resource backup references block Rollback. Per-step results are retained
and aggregate as succeeded, partial, or failed.

## Agent 3 integration

The internal `OperationsAdapterBridge` is the orchestration-facing injection
point in `src/operations/adapter.rs`. It is not a second public Adapter API. Its
production implementation must use Agent 3's shared `AdapterRegistry`,
`DeviceAdapter`, `AdapterRequest`, `AdapterResult`, `CapabilitySet`, and
`ApplyAuthorization` contracts. The production implementation is
`src/operations/adapter_bridge.rs`, constructed by `src/main.rs` and injected
through `httpapi::router_with_components`:

| Operations bridge method | Agent 3 adapter operation |
| --- | --- |
| `get_capabilities` | `AdapterRegistry::get` + `DeviceAdapter::get_capabilities_for` for each selected Resource |
| `get_state` | `DeviceAdapter::get_state` with that Resource's target and authorized credential |
| `plan` | `DeviceAdapter::plan` |
| `backup_config` | `DeviceAdapter::backup_config`, then persist its payload through the shared `device_config_backups` store and return IDs |
| `apply` | `DeviceAdapter::apply` with approved `ApplyAuthorization` |
| `verify` | `DeviceAdapter::verify` |
| `rollback` | `DeviceAdapter::rollback` with the resolved original backup payload and approved `ApplyAuthorization` |

Adapter calls are scoped to one Resource per `AdapterRequest`. The bridge
validates each optional Discovery Authorization against the current tenant,
Resource, Adapter, enabled state and read grant. Backup, Apply and Rollback also
require its configuration-change grant. Credentials are resolved only when an
operation needs them, remain in memory, and are redacted from Adapter results.
Apply resolves all Resource grants, target-specific capabilities and
credentials before the first device change. A failed Resource stops subsequent
Apply / Rollback steps and records them as skipped. An Adapter result without
an explicit boolean `success: true` is a failure. The complete pre-change Backup set is persisted in one database
transaction. Operations still owns the independent policy checks, approval,
digest, resource lease and execution state.

The current bridge deliberately assigns `high` risk to its plans (or `critical`
when a management link may be disabled), so Apply requires approval from a
second principal. `ApplyAuthorization` is passed as approved only after the
Operations workflow has validated that approval.

The built-in Ansible Runner currently provides read-only Discovery and Verify
only. It resolves a static INI inventory to one unique host alias and binds
that inventory / alias pair plus the Resource's `management_address` to one
Resource through the persisted Discovery Authorization target. SSH inventory
hosts must resolve to that exact address, and exactly one Inventory alias may
resolve to it. The address must be a unicast IPAM assignment on exactly one
Interface belonging to the selected Resource, with no other Resource using the
same address in another L2Domain / VRF. The Operations bridge rechecks this
IPAM relationship and treats the saved authorization target as authoritative,
rejecting Resource, Adapter, inventory, host, or management-address mismatches
in every execution phase.
Because arbitrary Ansible Playbooks cannot be safely simulated (Check Mode can execute tasks,
including `check_mode: false`, and state-only comparison is not a truthful
preview), `plan()` returns `ansible_preview_unavailable` and the Runner does
not advertise `config.validate` or `config.apply`. Operations therefore
cannot treat an Ansible Plan as previewed or proceed to Apply. This is an
intentional safety restriction until a constrained declarative planner exists.
Backup and Rollback are unavailable. Linux Native exposes target capabilities
only when the Adapter is bound to that Resource and its original network
namespace still matches; Apply / Rollback additionally require
`CAP_NET_ADMIN` and confirmed absence of competing network managers.

`POST /operations/plans` accepts an optional `authorization_ids` object keyed
by Resource UUID. Each value is that Resource's Discovery Authorization UUID.
The IDs are tenant-bound, unique within a Plan, persisted in
`operation_plans.adapter_authorizations`, included in the Plan digest, and
passed with the tenant ID through `AdapterPlanRequest` and
`AdapterExecutionRequest`. Preview also captures each selected authorization's
Resource / Adapter / target fingerprint in Plan preconditions, so the Plan
digest pins the exact host mapping that was reviewed and approved. Preview
checks the mapping again after Adapter planning; Apply, Verify, and Rollback
recheck it before starting a run, and the production bridge compares the live
authorization target with the pinned target again at each Adapter call. A
changed mapping requires a new Preview and approval; it cannot silently
retarget an already-approved Plan. The UI lists the readable authorizations for the
selected Adapter and only lets configuration-granted authorizations be
selected. An omitted authorization is suitable only for an Adapter that does
not need a Discovery credential or protocol grant. A production bridge must
reject missing or mismatched grants when the selected Adapter needs them, then
use Agent 3's authorization and credential helpers at the point of use; it must
never copy credentials into Operations records.

## HTTP API

All routes are under `/api/v1` and pass through the existing authenticated,
tenant-scoped Core router.

| Method | Path | Purpose |
| --- | --- | --- |
| GET / POST | `/operations/plans` | List / create a Plan |
| GET | `/operations/plans/{plan_id}` | Read a Plan, steps, approvals, and runs |
| POST | `/operations/plans/{plan_id}/preview` | Generate a fresh capability and impact preview |
| POST | `/operations/plans/{plan_id}/approvals` | Approve or reject the current Plan digest |
| POST | `/operations/plans/{plan_id}/apply` | Explicitly Apply a previously reviewed Plan |
| POST | `/operations/plans/{plan_id}/verify` | Verify the applied state |
| POST | `/operations/plans/{plan_id}/rollback` | Restore from the stored pre-change backup |
| GET / POST | `/operations/protections` | List / protect Resources |
| DELETE | `/operations/protections/{protection_id}` | Release a protection |
| GET / POST | `/map-views/{view_id}/groups` | List / create view-scoped visual groups |
| GET / DELETE | `/map-groups/{group_id}` | Read / delete a group |
| POST | `/map-groups/{group_id}/members` | Add a Resource, VLAN, or L2Domain member |
| DELETE | `/map-groups/{group_id}/members/{member_id}` | Remove a group member |

Operations permissions are checked per target Resource (`operations:read`,
`operations:plan`, `operations:approve`, `operations:apply`,
`operations:verify`, `operations:rollback`, and `operations:protect`). Preview
and execution also check the applicable existing Discovery / Device actions.
Map group access uses the existing `maps:read` and `maps:write` actions.

## Persistence boundaries

- `operation_*` tables hold Plan, step, approval, run, and execution lock data.
- `protection_requests` and `protection_request_owners` hold the canonical
  owner-scoped Protection state after the Phase 3.2-B authority switch.
  `manual_protection_sources` groups independent manual requests. The legacy
  `resource_protections` table is mirrored during compatibility rollout and
  becomes read-only after cutover; it is no longer the authoritative model.
- `map_groups` and `map_group_members` hold view-scoped visual grouping only.
- Existing `map_view_layout_items` continues to own coordinates. Coordinates
  are never written into Resource, Interface, VLAN, Port, or Connection records.
- Resource, Relation, Network Model, IPAM, Discovery, and adapter backup data
  remain owned by their original modules.

## Frontend

`frontend/` is the Svelte 4 / Vite / Tailwind UI mounted by the `web` Compose
service on `127.0.0.1:8081`. The six map modes share the Core Map view and the
same underlying Resource identities. Physical edges are assembled from
Connection -> Port -> Resource; logical edges from Interface Relation ->
Interface -> Resource. Resource groups are drawn as map regions; VLAN and
L2Domain group memberships are persisted for their respective views. Device
changes from the map always open the Operations Plan flow.

## Local validation

Run Rust checks and tests from the repository root:

```sh
cargo fmt --check
cargo test --offline
```

Build the UI from `frontend/`:

```sh
npm install
npm run build
```

`cargo clippy --all-targets --locked -- -D warnings` is also part of the Rust
verification. PostgreSQL integration tests require a disposable PostgreSQL 18
database; the IPAM integration test includes the concurrent duplicate-allocation
case. The frontend currently has a production build but no automated component
or browser E2E test script.

The default Core container is built from a minimal Debian image and runs as UID
10001. It does not install `iproute2` / `bridge` or `ansible-playbook`, and the
Compose file does not configure the credential master key. Therefore the
default Compose deployment does not provide a ready-to-use host-network Adapter
or credential-backed Discovery. A deployment must deliberately provide the
required Adapter runtime, privileges / host network access, Ansible root and
vault key. Do not grant broad host networking privileges merely to make a
capability appear; use a separately reviewed device-agent design for that.

Live-device Apply is not part of the automated test workflow. Adapter unit tests
use temporary fake commands, and PostgreSQL integration tests use isolated
databases. A production device Apply and recovery drill still require a human
operator and an isolated maintenance window.
