# Phase 2 IPAM Contract

**Migration:** 0008 (migrations/0008_ipam.sql), with VRF Domain conversion in 0012 (migrations/0012_phase2_review_fixes.sql)  
**Depends on:** Network Model migration 0007 and VRF Domain conversion 0012  
**API prefix:** /api/v1/ipam  
**Tenant scope:** every IPAM record uses the authenticated principal's tenant_id.

IPAM extends the shared Network Model. It does not create a second Interface, L2Domain, or VRF registry. IPAM uses a logical VRF Domain, while an Interface is attached to a device-local VRF Instance.

## VRF Domain and VRF Instance

- vrf_domains stores logical VRF management domains that may span multiple Resources / devices.
- vrfs stores device-local VRF Instances. Each Instance belongs to one Resource and references one Domain.
- Multiple Instances on different Resources may reference the same Domain to represent one logical VRF across devices.
- interfaces.vrf_id references the local VRF Instance on the Interface's Resource.
- IPAM Prefixes, Assignments, and special groups use the logical VRF Domain. The API field is vrf_domain_id. Some database / Rust compatibility names retain vrf_id; in IPAM context they mean Domain, not Interface Instance.
- Migration 0012 creates a Domain for each pre-existing VRF while preserving its UUID, then changes IPAM foreign keys to reference vrf_domains. New Instances may share a Domain.
- An Instance's Domain cannot be changed while Interfaces reference it. A move requires an explicit topology / IPAM migration.

A NULL VRF Domain means the tenant's Default / Global VRF. It is one concrete scope, not a wildcard.

## Scope and duplicate rules

An Assignment stores interface_id, l2_domain_id, vrf_domain_id (database compatibility column vrf_id), and ip_address_id.

- The selected L2Domain must already be an interface_l2_domain_memberships entry for that Interface.
- The Assignment's VRF Domain must equal the Domain referenced by the Interface's local VRF Instance. NULL Instance and NULL Assignment Domain mean the tenant's Default / Global VRF.
- The unicast duplicate key is (tenant_id, l2_domain_id, vrf_domain_id, ip_address_id). Duplicate assignment in the same L2Domain and VRF Domain is rejected across Interfaces / Resources.
- The same address may be used in another L2Domain or another VRF Domain.
- PostgreSQL's unique index uses NULLS NOT DISTINCT, so two Default / Global VRF assignments in the same L2Domain collide. The index is the final concurrency guard; triggers serialize tenant topology writes and validate Interface, L2Domain, VRF Domain, and Prefix scope.
- ip_addresses has one row per (tenant_id, address). Scope-specific use is represented by Assignments / Groups, not duplicate IPAddress rows.

## Tables

| Table | Purpose |
| --- | --- |
| ip_prefixes | IPv4 / IPv6 CIDR Prefix, optional L2Domain and VRF Domain, description, management state. |
| ip_addresses | Normalized IPv4 / IPv6 host inet, address type, scope, description, management state. |
| ip_assignments | Interface/address/L2Domain/VRF Domain/Prefix relationship. One Interface may have many Assignments. |
| vrrp_groups, vrrp_group_addresses, vrrp_group_members | VRRP group, one or more virtual addresses, member Interfaces, priority, preemption. |
| anycast_groups, anycast_group_members | Shared Anycast address and participating Interfaces. |
| multicast_groups, multicast_group_members | Multicast group address and participating Interfaces. |

## Special address semantics

Ordinary IPAssignment rows accept only unicast. VRRP, Anycast, and Multicast use dedicated Group / Membership models, not the ordinary unicast assignment index. VRRP groups are scoped by L2Domain / VRF Domain and may contain multiple virtual addresses, but all addresses in one group must use the same family. Anycast and Multicast groups associate their address with member Interfaces. All group members are validated against the group's L2Domain / VRF Domain. The database validates address types and multicast ranges. These records do not mean Marron configures protocols on devices; actual operations depend on Adapter capabilities.

## Interface and IP address cardinality

An Interface can have multiple IPAssignments, including multiple addresses of the same family. Assignment type distinguishes primary, secondary, loopback, and service use. No single-address-per-Interface constraint exists.

## Prefix accounting

Prefix counts are returned as decimal strings to preserve IPv6 /0 precision. IPv4 network and broadcast addresses are excluded from displayed available count for prefixes through /30; /31 and /32 have no such subtraction. This is capacity minus recorded non-excluded assignments, not a guarantee that every address is allocatable on every platform. A Prefix with NULL L2Domain is tenant-scoped; its optional VRF Domain must still match the Assignment.

## HTTP API

All endpoints require authentication and an explicit ipam:read, ipam:write, or ipam:delete grant. Mutations commit the IPAM record and append-only audit event in one transaction.

| Operation | Endpoint |
| --- | --- |
| Prefix list/create | GET/POST /prefixes |
| Prefix get/update/delete | GET/PATCH/DELETE /prefixes/{prefix_id} |
| Prefix capacity | GET /prefixes/{prefix_id}/usage |
| Address list/create | GET/POST /addresses |
| Address get/update/delete | GET/PATCH/DELETE /addresses/{address_id} |
| Assignment list/create | GET/POST /assignments |
| Assignment get/update/release | GET/PATCH/DELETE /assignments/{assignment_id} |
| Address/prefix search | GET /search?q=... |
| VRRP groups | /vrrp-groups and /vrrp-groups/{group_id}/members |
| VRRP additional virtual IPs | /vrrp-groups/{group_id}/addresses |
| Anycast groups | /anycast-groups and /anycast-groups/{group_id}/members |
| Multicast groups | /multicast-groups and /multicast-groups/{group_id}/members |

List endpoints support limit (maximum 500) and family=4 / family=6. Prefix / Assignment lists accept l2_domain_id and vrf_domain_id; vrf_domain_id=default filters the Default / Global VRF. Assignment lists accept interface_id. Address lists accept q; /search searches Prefix and IPAddress records.

Assignment requests include interface_id, address, and l2_domain_id; vrf_domain_id is explicit and may be NULL. Optional prefix_id associates a Prefix. Responses include Interface / Resource, L2Domain / VRF Domain, address family / scope, and Prefix details. IPv4 / IPv6 literals are normalized to canonical text.

Conflicts return 409; invalid input 400; cross-tenant identifiers 404; missing grants 403; unauthenticated calls 401.

## Migration dependency

Migration 0008 runs after 0007 because it references interfaces, l2_domains, vrfs, interface_l2_domain_memberships, and network_tenant_write_lock(uuid). Migration 0012 adds vrf_domains, migrates existing VRFs one-to-one preserving UUIDs, and retargets IPAM foreign keys to Domains. Migration registry order is 0007 through 0013. Downgrading the Domain conversion is refused once multiple Instances share a Domain because it would lose logical scope.

## Current implementation boundaries

Built-in IPAM is the current standard. An interchangeable IpamProvider interface and external IPAM backends are future work. Other subsystems should use an IPAM service boundary rather than depend directly on the built-in database schema; that abstraction is not yet implemented.

AdapterRegistry is not a general Plugin System. Plugin installation / lifecycle / version compatibility / permission isolation are future work.

## Frontend integration

The IPAM view is a Svelte view integrated into the Phase 2 application navigation and uses the shared API and Network Model APIs.

## Provider extensibility direction

The accepted direction is Tenant-scoped, replaceable IPAM Provider selection with bidirectional synchronization for synchronized external IPAM. Provider outage behavior is read-only; Marron must not silently fall back to Built-in IPAM. Unambiguous external changes may be applied automatically, while ambiguous Interface mapping requires assisted selection. These are accepted design decisions, not implemented Provider functionality. The Provider interface, Tenant binding, reconciliation engine, and external synchronization remain future work. See [IPAM Provider and External Synchronization Design](docs/design/ipam-provider.md) for the detailed contract, and [Plugin System Design](docs/plugin-system.md) for the extension boundary.
