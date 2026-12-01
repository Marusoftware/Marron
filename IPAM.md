# Phase 2 IPAM Contract

**Migration:** `m20261202_000008_create_ipam` (`migrations/0008_ipam.sql`)
**Depends on:** Agent 1 Network Data Model migration `m20261202_000007_create_network_model`
**API prefix:** `/api/v1/ipam`
**Tenant scope:** every IPAM record uses the authenticated principal's `tenant_id`.

IPAM extends the shared network model. It does not create another Interface, L2Domain, or VRF registry. `interfaces.id`, `l2_domains.id`, and `vrfs.id` are the stable foreign-key targets.

## Scope rules

- An assignment stores its `interface_id`, `l2_domain_id`, and `vrf_id` explicitly. Its L2Domain must already be an `interface_l2_domain_memberships` entry for that Interface.
- The assignment VRF must equal `interfaces.vrf_id`. A `NULL` Interface VRF and assignment VRF means the tenant's default/global VRF.
- An optional Prefix VRF must equal the assignment VRF. An optional Prefix L2Domain constrains the assignment to that L2Domain; a `NULL` Prefix L2Domain is a tenant-scoped prefix that can be used by multiple L2Domains.
- The duplicate-address key is `(tenant_id, l2_domain_id, vrf_id, ip_address_id)`. Its unique index uses `NULLS NOT DISTINCT`, so two default-VRF allocations collide. The same IP is valid in another L2Domain or another VRF.
- PostgreSQL unique indexes are the final concurrency guard. The assignment trigger also takes the network model's per-tenant advisory transaction lock before checking Interface, L2Domain, and VRF state.
- `ip_addresses` keeps one record per `(tenant_id, address)`. Its address type cannot be reused as a different kind in the same tenant.
- Normal IPAssignment rows accept only `unicast`. VRRP, Anycast, and Multicast addresses have dedicated groups and member records.

## Tables

| Table | Purpose |
| --- | --- |
| `ip_prefixes` | IPv4/IPv6 `cidr`, optional L2Domain and VRF, description, management state. |
| `ip_addresses` | Normalized host `inet`, address family, type, scope, description, management state. |
| `ip_assignments` | Interface/address/L2Domain/VRF/Prefix relationship and assignment state. An Interface may have many assignments. |
| `vrrp_groups`, `vrrp_group_addresses`, `vrrp_group_members` | Virtual router ID, one or more virtual addresses, member Interfaces, priority and preemption. |
| `anycast_groups`, `anycast_group_members` | Shared Anycast address and participating Interfaces. |
| `multicast_groups`, `multicast_group_members` | Multicast group address and participating Interfaces. |

Management state is one of `managed`, `reserved`, `excluded`, or `discovered`. Assignment type is one of `primary`, `secondary`, `loopback`, or `service`.

Prefix address counts are returned as decimal strings so IPv6 `/0` values do not lose precision in JSON clients. IPv4 network and broadcast addresses are excluded from the displayed available count for prefixes through `/30`; `/31` and `/32` have no such subtraction. The displayed number is capacity minus the recorded non-excluded assignments, not a guarantee that the full range is allocatable on a particular platform.

Address scope labels include `global`, `private`, `unique_local`, `link_local`, `loopback`, `multicast`, `unspecified`, and `reserved` where applicable. The API accepts IPv4 and IPv6 literals and stores their canonical textual form.

## HTTP API

All endpoints require authentication and an explicit `ipam:read`, `ipam:write`, or `ipam:delete` policy grant. State-changing endpoints commit the IPAM record and append-only audit event in the same transaction.

| Operation | Endpoint |
| --- | --- |
| Prefix list/create | `GET/POST /prefixes` |
| Prefix get/update/delete | `GET/PATCH/DELETE /prefixes/{prefix_id}` |
| Prefix capacity | `GET /prefixes/{prefix_id}/usage` |
| Address list/create | `GET/POST /addresses` |
| Address get/update/delete | `GET/PATCH/DELETE /addresses/{address_id}` |
| Assignment list/create | `GET/POST /assignments` |
| Assignment get/update/release | `GET/PATCH/DELETE /assignments/{assignment_id}` |
| Address/prefix search | `GET /search?q=...` |
| VRRP groups | `/vrrp-groups` and `/vrrp-groups/{group_id}/members` |
| VRRP additional virtual IPs | `/vrrp-groups/{group_id}/addresses` |
| Anycast groups | `/anycast-groups` and `/anycast-groups/{group_id}/members` |
| Multicast groups | `/multicast-groups` and `/multicast-groups/{group_id}/members` |

List endpoints return `{ "items": [...] }` and support `limit` (maximum 500). `family=4` or `family=6` filters address family. Prefix and assignment listings additionally accept `l2_domain_id` and `vrf_id`; use `vrf_id=default` to explicitly filter the default VRF. Assignment lists accept `interface_id`. Address lists accept `q` for a substring search, while `/search` searches both Prefix and IPAddress records.

An assignment request must include `interface_id`, `address`, and `l2_domain_id`; `vrf_id` is explicit and may be `null`. An optional `prefix_id` associates the allocation with a Prefix. The response includes Interface and Resource names, L2Domain and VRF names, address family and scope, and Prefix details.

Unique or address-scope conflicts return `409`; invalid input returns `400`; identifiers outside the caller's tenant return `404`; missing policy grants return `403`; unauthenticated calls return `401`.

## Migration dependency

Migration 0008 must run after Agent 1's 0007 network model migration, because it references `interfaces`, `l2_domains`, `vrfs`, and `interface_l2_domain_memberships`, as well as the `network_tenant_write_lock(uuid)` function. It is additive and has a reverse-order down migration. It adds a `(tenant_id,id)` unique index to Agent 1's resource-scoped VRF table so the IPAM tables can enforce same-tenant VRF foreign keys without duplicating VRF data.

When combining Agent 1's branch, register `m20261202_000008_create_ipam` in `src/migration/mod.rs` immediately after `m20261202_000007_create_network_model`, and add that name to the ordered migration registry test. This branch keeps the network model migration under Agent 1's ownership; therefore the 0008 module is provided here but its registry entry must be applied after the 0007 branch is integrated.

## Frontend integration

`frontend/src/components/IpamView.svelte` is a standalone Svelte 4 view. It uses the shared `api.js`, `StatusBadge.svelte`, and the existing `/interfaces`, `/resources`, `/l2-domains`, and `/vrfs` APIs. On the Operations / Map frontend branch, import `IpamView` into the existing `App.svelte` and render it from the existing page-content switch for the `ipam` page. Add the entry to the existing navigation list; keep the existing navigation and map components as their owners' implementation.
