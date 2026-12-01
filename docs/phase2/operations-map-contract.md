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
made by the explicit Apply, Verify, or Rollback endpoint. The default Core router
uses `UnavailableOperationsAdapterBridge`, which returns an unavailable error
until the Agent 3 bridge is injected; it never fabricates a successful result.

Apply stores backup references and the Plan Digest in the operation run. Backup
payloads remain in Agent 3's tenant-scoped `device_config_backups` store. A
Rollback resolves every reference by tenant, Resource, backup ID, and Adapter
ID, then passes those payloads to the bridge in memory. Incomplete, missing, or
cross-resource backup references block Rollback. Per-step results are retained
and aggregate as succeeded, partial, or failed.

## Agent 3 integration seam

The internal `OperationsAdapterBridge` is the orchestration-facing injection
point in `src/operations/adapter.rs`. It is not a second public Adapter API. Its
production implementation must use Agent 3's shared `AdapterRegistry`,
`DeviceAdapter`, `AdapterRequest`, `AdapterResult`, `CapabilitySet`, and
`ApplyAuthorization` contracts:

| Operations bridge method | Agent 3 adapter operation |
| --- | --- |
| `get_capabilities` | `AdapterRegistry::get` + `DeviceAdapter::get_capabilities` |
| `get_state` | `DeviceAdapter::get_state` |
| `plan` | `DeviceAdapter::plan` |
| `backup_config` | `DeviceAdapter::backup_config`, then persist its payload through the shared `device_config_backups` store and return IDs |
| `apply` | `DeviceAdapter::apply` with approved `ApplyAuthorization` |
| `verify` | `DeviceAdapter::verify` |
| `rollback` | `DeviceAdapter::rollback` with the resolved original backup payload and approved `ApplyAuthorization` |

Adapter calls are scoped to one Resource per `AdapterRequest`; the bridge
aggregates results without losing failed or skipped steps. It must map explicit
capability strings such as `config.backup`, `config.apply`, `config.verify`,
and `config.rollback`, and pass the approval decision from the Operations
workflow into `ApplyAuthorization`. The Agent 3 Rust implementation currently
lives in its separate Phase 2 worktree, so this bridge is left injectable and
unavailable by default until the branches are integrated.

`POST /operations/plans` accepts an optional `authorization_ids` object keyed
by Resource UUID. Each value is that Resource's Discovery Authorization UUID.
The IDs are tenant-bound, unique within a Plan, persisted in
`operation_plans.adapter_authorizations`, included in the Plan digest, and
passed with the tenant ID through `AdapterPlanRequest` and
`AdapterExecutionRequest`. The UI lists the readable authorizations for the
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
- `resource_protections` protects a shared Resource while a human is working or
  while maintenance is in progress. Expiry is recorded separately from manual
  release.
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

The Agent 3 bridge must be injected through `httpapi::router_with_adapter_bridge`
when all Phase 2 modules are merged. Live-device Apply is not part of a test
workflow; adapter tests must use an isolated fixture or a fail-closed fake.
