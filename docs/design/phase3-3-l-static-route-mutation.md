# Phase 3.3-L — IPv4 / IPv6 Static Route Mutation

**Status:** Implemented on `codex/phase3-3-l-static-route-mutation`. Verification and Draft PR are pending.

## Contract

Adds one WorkPlan Job kind, `resource.network.static_route.mutate`, for IPv4 / IPv6 static route Add and Remove operations. The Operation Plan has exactly ten fields: `action`, `interface`, `destination`, `gateway`, `metric`, `table`, `vrf_id`, `destination_prefix_id`, `gateway_prefix_id`, and `gateway_scope_interface`.

Destinations must be canonical CIDR network prefixes. Gateways must be canonical unicast addresses in the same family. Metrics and table IDs are unsigned 32-bit values. Unknown, missing, non-canonical, unsupported, or ambiguous values are rejected. Default routes use `0.0.0.0/0` or `::/0` and still require critical Approval.

## Inventory binding

- Exactly one Resource and one output Interface selected by its Resource-scoped Discovery Authorization are allowed.
- The Interface must belong to that Resource. `vrf_id` must match exactly.
- An Interface without a VRF uses main table `254`. A VRF Interface uses its explicit `vrfs.table_id`. Missing or reserved custom VRF tables are rejected.
- `destination_prefix_id` must identify a managed `ip_prefixes` record in the same Tenant. Its prefix must exactly match `destination`, and its VRF must match the Interface.
- A non-link-local gateway requires a managed connected Prefix in the same VRF. The gateway must fall inside that Prefix, the Prefix L2Domain must be attached to the output Interface, and the Interface must have a managed unicast IP assignment from that Prefix in the same L2Domain and VRF Domain.
- An IPv6 link-local gateway requires `gateway_scope_interface` to equal the output Interface and `gateway_prefix_id` to be null. Core and Device Agent both validate this scope.
- Preview checks Inventory. Apply repeats the checks while holding row locks.

There is no Static Route Inventory table in the current schema. The Plan records the typed route intent and links it to existing IPAM Prefix records. Static routes are not yet a Desired State Reconciliation inventory feature.

## Route conflicts

The conflict identity is destination prefix, routing table, and metric. Add requires that no route with this identity exists. Remove requires exactly one unicast `static` route with the approved gateway and output Interface. A different gateway, Interface, protocol, route type, multipath record, duplicate, or ambiguous row at the same identity is rejected. Routes with a different metric may coexist. The Device Agent repeats the check immediately before dispatch. The default IPv6 route preference `medium` reported by iproute2 is accepted. Explicit `low` or `high` preference values and other unmodeled route attributes are rejected.

## Execution safety

The only generated commands are fixed `ip -4 route add|del` and `ip -6 route add|del` argument vectors with the approved route tuple and `proto static`. No shell or arbitrary command field is accepted.

All route changes are classified as management-connection risk and `critical`. Plans require a current Preview and Digest, Approval by a different Principal, Backup and Rollback support, Resource-scoped Authorization, and the existing Resource execution ownership and fencing. The WorkPlan handler is `NonReplayable` and remains behind the existing exact opt-in flags.

Backup-based compensation is allowed only if the saved route snapshot proves the route was absent before Add or existed exactly once before Remove. A known Verify mismatch is represented by a machine-readable mismatch marker and may trigger the approved Rollback. A Verify read error, missing capability, indeterminate outcome, incomplete Backup, or ambiguous route state never triggers automatic replay or speculative compensation.

## Runtime-only limitation

The implementation changes the live kernel routing table through `iproute2`. It does not edit Netplan, NetworkManager, systemd-networkd, or any persistent configuration source. A reboot or a configuration-manager reconciliation may remove or replace the route. Adapter Preview, the Plan API `impact`, the append-only `operations.plan_previewed` audit event / Outbox event, and WorkPlan results expose `configuration_persistence` as unsupported with `scope: runtime_only` and `persistent_configuration_changed: false`.

No persistent backend is selected by this work. A future backend must define how route state is represented and verified against persistent configuration before Marron can claim durable route changes.

## Verification and limits

Unit tests cover typed route validation, IPv4 / IPv6 families, IPv6 link-local scope, fixed argv, conflict classification, approval checks, and the rule that only a known Verify failure permits compensation. The disposable network-namespace Device Agent campaign passed IPv4 / IPv6 Add, duplicate rejection, Remove, live route readback, and fenced compensating Rollback. The same campaign also passed the existing Agent restart, Indeterminate recovery, Resource fencing, and Bridge VLAN Rollback cases. The PostgreSQL integration test for Resource / Interface / VRF / IPAM binding is added and compiles, but it has not been run because this environment has no configured `MARRON_TEST_DATABASE_URL` or accessible PostgreSQL service.

Policy rules, multipath, non-unicast route types, on-link overrides, encapsulation, source-specific routing, and arbitrary route attributes are unsupported.
