# Phase 2 Network Data Model Contract

**Status:** Agent 1 implementation contract  
**Schema migration:** `m20261202_000007_create_network_model` (`migrations/0007_network_model.sql`)  
**API prefix:** `/api/v1`  
**Tenant scope:** every network record is owned by `tenant_id` from the authenticated principal.

This document is the integration contract for Phase 2 agents. Agent 2 (IPAM) may build against the tables and fields below. Adapter / Discovery and Operations / Map agents should use the API and identifiers without adding a second network inventory.

The current built-in IPAM implementation and its future Provider abstraction are described separately in [the internal IPAM Provider and External Synchronization Design](../design/ipam-provider.md). That design preserves this document's Resource, Interface, L2Domain, VRF Domain, and Tenant contracts; it does not introduce a second network identity model. Provider abstraction and external synchronization are future work, not implemented by this network-model contract.

## Design invariants

- `resources` remains the shared identity registry. Every Interface, Port and VLAN points to an existing Resource in the same tenant.
- Interface and Port are separate records with independent identifiers and lifecycles. A Port describes a physical chassis or panel connector; an Interface describes a logical network endpoint.
- `interface_port_bindings` is optional. A physical Interface may have no binding. Replacing a NIC updates its binding to another Port and preserves the Interface UUID.
- Interface types are extensible text values. The initial canonical values are `physical`, `bridge`, `vlan`, `bond`, `loopback`, `tunnel`, and `virtual`; PostgreSQL does not restrict the registry to this list.
- Interface relationships are directed, typed many-to-many edges. They are not a fixed tree. Self-edges and cycles are rejected.
- Changing an Interface's type is rejected while existing typed outgoing relations would become invalid; remove or replace those relations first.
- VLAN IDs are scoped identifiers. They are never globally unique across a tenant, Resource, device or Bridge.
- `l2_domains` describe actual L2 reachability and can contain several scoped VLAN records. VLANs can exist without an L2Domain record. L2Domain and VRF are independent.
- `interfaces.vrf_id` is an optional association with a device-local VRF Instance. A VRF Instance belongs to a tenant-wide logical `vrf_domains` record. IPAM uniqueness is scoped by that logical Domain, not by the device-local Instance. No L2Domain foreign key points to a VRF.
- Map coordinates, rack positions and rendering state do not belong in these tables. Keep layout in `map_view_layout_items` or other view-specific records.

## Tables and primary keys

All primary keys below are UUIDs unless stated otherwise. Every table has a `tenant_id` foreign key to `tenants(id)`. Tenant-bound relationships use composite foreign keys `(tenant_id, referenced_id)` so cross-tenant links are rejected in PostgreSQL.

| Table | Primary key | Important columns and links |
| --- | --- | --- |
| `interfaces` | `id` | `resource_id`, `name`, `interface_type`, `mac_address`, `mtu`, `admin_state`, `oper_state`, `vlan_filtering`, nullable `vrf_id`, `description`, timestamps. Resource and optional VRF are same-tenant references. |
| `ports` | `id` | `resource_id`, `port_number`, nullable extensible `face`, nullable descriptive `position`, `connector`, `speed_bps`, `standard`, `admin_state`, `description`, timestamps. Port numbers are unique per Resource. |
| `interface_port_bindings` | `id` | `interface_id`, `port_id`, timestamps. One current binding per Interface and one Interface per Port. |
| `interface_relations` | `id` | `source_interface_id`, `target_interface_id`, `kind`, JSONB `metadata`, timestamps. Unique directed edge per tenant/source/target/kind. |
| `vrf_domains` | `id` | `name`, `description`, timestamps. A logical routing domain can be shared by VRF Instances on multiple Resources. |
| `vrfs` | `id` | `resource_id`, `vrf_domain_id`, `name`, nullable `table_id`, `route_distinguisher`, `description`, timestamps. Name and non-null table ID are unique per Resource. |
| `l2_domains` | `id` | `name`, `kind` (default `broadcast`), `description`, timestamps. Name is tenant-unique. |
| `vlans` | `id` | `resource_id`, nullable `scope_interface_id`, `vlan_id`, `name`, `description`, timestamps. `vlan_id` is 1–4094. NULL interface scope means Resource scope; non-NULL scope means Bridge Interface scope. |
| `l2_domain_vlans` | `id` | `l2_domain_id`, `vlan_record_id`, `created_at`. Many-to-many mapping from a real L2Domain to VLAN records. |
| `interface_l2_domain_memberships` | `id` | `interface_id`, `l2_domain_id`, optional `vlan_record_id`, `created_at`. An optional VLAN must already be mapped into that L2Domain. |
| `bridge_vlan_memberships` | `id` | `bridge_interface_id`, `port_interface_id`, `vlan_record_id`, `tagged`, `pvid`, timestamps. |
| `cables` | `id` | optional `label`, `cable_type`, optional `length_mm`, `standard`, `status`, `description`, timestamps. Cable identity is independent of either endpoint Port. |
| `connections` | `id` | `source_port_id`, `target_port_id`, optional `cable_id`, `state` (`planned`, `connected`, `disconnected`), `description`, timestamps. |
| `port_links` | `id` | `source_port_id`, `target_port_id`, `kind` (`patch_panel_through`), `description`, timestamps. Represents an internal front-to-rear pass-through within one Resource, independently of external Cable Connections. |

### Resource and Interface / Port fields

`interfaces.resource_id` and `ports.resource_id` both reference the existing `resources(id)`. They are separate one-to-many collections on a Resource; creating an Interface does not create a Port, and vice versa.

`interfaces.interface_type` is extensible text. `mac_address` is nullable and stored as lowercase colon-separated six-octet text. `mtu` is nullable and positive when set. `admin_state` and `oper_state` are extensible non-empty strings; initial defaults are `up` and `unknown`. `vlan_filtering` is a boolean that can be enabled only on an Interface whose `interface_type` is `bridge`.

`ports.port_number` is a human-readable identity within its Resource (for example `Gi1/0/1`, `SFP28-1`, or `PP-01-F`). `face` records the oriented side of a Port (`front`, `rear`, or a future/vendor-specific value); it is extensible text rather than a closed enum. `position` remains free-form physical placement detail such as a slot, rack-unit position, or chassis location. Legacy `position: "front"` / `"rear"` / `"back"` input is accepted and normalized into `face`; new clients should send `face` explicitly. `connector` describes the connector, `speed_bps` is a positive bit/s integer, and `standard` records the applicable physical/electrical/optical standard.

### InterfacePortBinding

`interface_port_bindings` pairs one Interface UUID with one Port UUID. The database enforces that the Interface type is `physical`, both records belong to the same Resource and tenant, and neither endpoint is already bound elsewhere. Binding is optional. For a NIC replacement, keep the Interface and update its `port_id`; do not recreate the Interface. A virtual Interface does not need a binding and cannot be bound.

### InterfaceRelation kinds and direction

The initial relation kinds are:

| Kind | Source | Target | Meaning |
| --- | --- | --- | --- |
| `bridge_member` | Bridge Interface | member Interface | Interface is a member of the Bridge. |
| `bond_member` | Bond Interface | member Interface | Interface is a member of the Bond. |
| `vlan_parent` | VLAN Interface | parent Interface | VLAN Interface is layered on the parent. |
| `lower_interface` | upper Interface | lower Interface | General lower-layer dependency. |
| `virtual_parent` | Virtual Interface | parent Interface | Virtual Interface is backed by the parent. |
| `tunnel_underlay` | Tunnel Interface | underlay Interface | Tunnel uses the underlay. |

The `kind` column is extensible text. The database checks that `bridge_member`, `bond_member`, `vlan_parent`, `virtual_parent`, and `tunnel_underlay` use the expected source Interface type. For existing Bridge / Bond memberships, changing either the source or target Interface type is also validated: Bridge sources must remain `bridge`, Bond sources must remain `bond`, Bridge members cannot become `bridge` / `tunnel`, and Bond members must remain `physical`. Rust API validation returns Conflict for these incompatible changes, and the PostgreSQL trigger independently rejects direct SQL updates. Migration `0013_phase2_hardening` adds source-side checks while retaining target-side checks; its Down migration restores the earlier target-only trigger function. `lower_interface` is intentionally generic. The database rejects self-edges and any directed cycle, including cycles spanning multiple relation kinds. Relation direction is significant; consumers should not silently reverse edges.

## VLAN and L2Domain contract for Agent 2

Agent 2 can reference these stable tables directly:

### `interfaces`

| Column | Type | Contract |
| --- | --- | --- |
| `id` | UUID | Stable network Interface identifier; primary key. |
| `tenant_id` | UUID | Required tenant scope. |
| `resource_id` | UUID | Existing Resource identifier in the same tenant. |
| `name` | text | Name unique within a Resource. |
| `interface_type` | text | Extensible Interface type. |
| `mac_address` | text, nullable | Normalized MAC address. |
| `mtu` | integer, nullable | Positive MTU when known. |
| `admin_state` | text | Administrative state, default `up`. |
| `oper_state` | text | Observed/operational state, default `unknown`. |
| `vlan_filtering` | boolean | Bridge VLAN filtering flag; default false. |
| `vrf_id` | UUID, nullable | Optional same-tenant FK to `vrfs(id)`. |
| `description` | text, nullable | User-maintained details. |

Agent 2 should use `interfaces.id` when allocating addresses or binding prefixes to interfaces. Interface identity survives a physical NIC/Port replacement.

### `l2_domains`

| Column | Type | Contract |
| --- | --- | --- |
| `id` | UUID | Stable L2Domain identifier; primary key. |
| `tenant_id` | UUID | Required tenant scope. |
| `name` | text | Unique within a tenant. |
| `kind` | text | L2 domain kind, initially `broadcast`. |
| `description` | text, nullable | User-maintained details. |

VLAN membership is represented by `l2_domain_vlans(tenant_id, l2_domain_id, vlan_record_id)`. This allows an L2Domain to aggregate multiple VLAN records, and allows a VLAN record to be mapped into more than one L2Domain where required. An interface's actual membership is recorded in `interface_l2_domain_memberships`; an optional `vlan_record_id` must belong to the same L2Domain through `l2_domain_vlans`.

### `vrfs`

| Column | Type | Contract |
| --- | --- | --- |
| `id` | UUID | Stable VRF identifier; primary key. |
| `tenant_id` | UUID | Required tenant scope. |
| `resource_id` | UUID | Resource that owns this routing table instance, in the same tenant. |
| `name` | text | Unique within the Resource. |
| `table_id` | bigint, nullable | Optional routing table ID, unique within the Resource; non-negative. |
| `route_distinguisher` | text, nullable | Optional routing distinguisher. |
| `description` | text, nullable | User-maintained details. |

`vrf_domains` represent logical routing separation across the tenant. Each `vrfs` row is a device-local Instance with its own Resource, table ID and optional RD, and references one `vrf_domain_id`. Multiple Resources can have different Instance IDs and table IDs while sharing one Domain. `interfaces.vrf_id` still references the device-local Instance on the same Resource. IPAM prefix, assignment and special-group `vrf_domain_id` fields reference the logical Domain so duplicate-address checks span devices in the same VRF. Different Domains can reuse an address; the same Domain can reuse an address in a different L2Domain. Existing VRF rows are migrated to one Domain each with the original UUID retained, so existing IPAM references keep their identity. `/api/v1/vrf-domains` manages logical Domains and `POST /api/v1/vrfs` can reference an existing Domain; omitting it creates a private Domain for that Instance.

### VLAN scoping

`vlans.id` is the primary key used by foreign keys. `vlan_id` is a 1–4094 identifier scoped by the following columns:

- Resource-scoped VLAN: `scope_interface_id IS NULL`; unique `(tenant_id, resource_id, vlan_id)`.
- Bridge-scoped VLAN: `scope_interface_id = interfaces.id`; unique `(tenant_id, scope_interface_id, vlan_id)`. The Bridge must belong to `resource_id` and have `interface_type='bridge'`.

The same numeric VLAN ID may exist on different Resources and on different Bridges on the same Resource. A Resource-scoped VLAN and a Bridge-scoped VLAN with the same numeric ID may coexist.

## Bridge VLAN filtering

Linux Bridge filtering is represented explicitly:

1. The Bridge is an Interface with `interface_type='bridge'` and `vlan_filtering=true`.
2. Each member Interface is linked by `interface_relations` with `kind='bridge_member'` and the Bridge as the source.
3. Each Bridge VLAN is a `vlans` row whose `scope_interface_id` is that Bridge Interface.
4. `bridge_vlan_memberships` joins `(bridge_interface_id, port_interface_id, vlan_record_id)` and stores `tagged` and `pvid`.

`pvid=true` requires `tagged=false`, and each Bridge member Interface can have at most one PVID. The database rejects membership unless filtering is enabled, the Bridge has a `bridge_member` edge to the port Interface, and the VLAN is scoped to that Bridge. Remove Bridge VLAN memberships before removing the corresponding `bridge_member` relation.

The PVID represents the untagged/native VLAN ingress classification. The data model does not impose that every bridge port has a PVID; platform defaults and native VLAN behavior can be represented when known.

## Cable and Connection

`cables` represents the physical cable itself, independent of endpoint records. `connections` represents one physical link between two `ports` and may reference one Cable. A Port may have only one `connected` Connection at a time. Planned/disconnected records remain available for inventory/history.

A patch panel path is a sequence of Connections through patch panel Ports, for example:

`server NIC Port -> patch panel front Port` and `patch panel rear Port -> switch Port`.

Each leg may have its own Cable record. A single Connection does not attempt to encode an entire multi-hop route.

The internal front-to-rear relationship is a separate `port_links` row. Its source must be a `face='front'` Port and its target must be a `face='rear'` Port on the same Resource. A Port can participate in at most one internal pass-through. The API validates these rules before writing; PostgreSQL triggers remain authoritative for direct SQL writes and also prevent changing a linked Port's Resource or face in a way that invalidates the link. The Physical Port view renders Ports as graph nodes, external Cable Connections as solid edges, and internal PortLinks as dashed edges.

Migration 0015 backfills legacy `position` values `front`, `rear`, and `back` into `face`. It refuses to upgrade while existing PortLinks are ambiguous or do not already satisfy the front-to-rear, same-Resource contract; correct the affected Port placement data before retrying the migration. Downgrade refuses to collapse a Port that has both a face and a descriptive position into the legacy single `position` field.

## API read and update contract

All routes below are authenticated. Responses for list routes use `{ "items": [...] }`. Single GET/create/update routes return the record directly. Create returns `201 Created`; successful GET/PATCH/PUT returns `200 OK`; successful DELETE returns `204 No Content`. Invalid request bodies/values return `400`; records outside the caller tenant return `404`; uniqueness or topology conflicts return `409`.

All network routes require the policy actions `network:read`, `network:write`, or `network:delete`. Policy evaluation is tenant-scoped as in Phase 1.

| Resource | Read | Create | Update | Delete |
| --- | --- | --- | --- | --- |
| Interfaces | `GET /interfaces`, `GET /interfaces/{id}` | `POST /interfaces` | `PATCH /interfaces/{id}` | `DELETE /interfaces/{id}` |
| Interface/Port binding | `GET /interfaces/{id}/port-binding` | `PUT /interfaces/{id}/port-binding` (upsert) | same `PUT` (replace Port) | `DELETE /interfaces/{id}/port-binding` |
| Ports | `GET /ports`, `GET /ports/{id}` | `POST /ports` | `PATCH /ports/{id}` | `DELETE /ports/{id}` |
| InterfaceRelation | `GET /interface-relations?interface_id={id}`, `GET /interface-relations/{id}` | `POST /interface-relations` | `PATCH /interface-relations/{id}` | `DELETE /interface-relations/{id}` |
| VRFs | `GET /vrfs`, `GET /vrfs/{id}` | `POST /vrfs` | `PATCH /vrfs/{id}` | `DELETE /vrfs/{id}` |
| L2Domains | `GET /l2-domains`, `GET /l2-domains/{id}` | `POST /l2-domains` | `PATCH /l2-domains/{id}` | `DELETE /l2-domains/{id}` |
| VLAN records | `GET /vlans`, `GET /vlans/{id}` | `POST /vlans` | `PATCH /vlans/{id}` | `DELETE /vlans/{id}` |
| L2Domain VLANs | `GET /l2-domains/{id}/vlans` | `POST /l2-domains/{id}/vlans` | — | `DELETE /l2-domains/{id}/vlans/{vlan_record_id}` |
| Interface L2 membership | `GET /interface-l2-domain-memberships` | `POST /interface-l2-domain-memberships` | — | `DELETE /interface-l2-domain-memberships/{id}` |
| Bridge VLAN membership | `GET /bridge-vlan-memberships?bridge_interface_id={id}` | `POST /bridge-vlan-memberships` | `PATCH /bridge-vlan-memberships/{id}` | `DELETE /bridge-vlan-memberships/{id}` |
| Cables | `GET /cables`, `GET /cables/{id}` | `POST /cables` | `PATCH /cables/{id}` | `DELETE /cables/{id}` |
| Connections | `GET /connections`, `GET /connections/{id}` | `POST /connections` | `PATCH /connections/{id}` | `DELETE /connections/{id}` |
| PortLinks | `GET /port-links` | `POST /port-links` | `PATCH /port-links/{id}` | `DELETE /port-links/{id}` |

List endpoints accept `limit` (clamped by the Core to at most 500). Relevant optional filters are `resource_id` for Interfaces, Ports and VLANs; `interface_id` for InterfaceRelations and Interface L2 memberships; `scope_interface_id` for VLANs; `port_id` for Connections; and `bridge_interface_id` for Bridge VLAN memberships.

The Interface and Port binding API uses `PUT` as an upsert keyed by the Interface ID. `GET` returns `null` when no binding exists. To replace a NIC, send the new `port_id`; the response retains the same `interface_id`.

## Migration and implementation boundary

Migration 0007 is additive and leaves Phase 1 migrations untouched. Migration 0012 adds the logical VRF Domain layer, maps existing VRFs one-to-one without changing their IDs, retargets IPAM foreign keys, strengthens Bridge/Bond membership cardinality and Resource checks, and protects special IPAM group membership from VRF/L2 scope changes. SQL constraints and tenant-serialized triggers are authoritative for these invariants; Rust validates and normalizes API input before executing parameterized SQL. Downgrade is refused once several device Instances share one Domain because mapping that shared Domain back to independent per-device VRFs would lose logical scope.

IP address, prefix, pool, allocation, and assignment models belong to Agent 2. Device discovery adapters and reconciliation belong to Agent 3. Map coordinates and operational plans belong to Agent 4. These modules should reference the stable UUIDs defined here and use the API/policy boundary.
