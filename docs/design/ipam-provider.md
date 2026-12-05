# IPAM Provider and External Synchronization Design

**Document status:** Accepted (provider-selection and synchronization policies); Provider API, persistence mapping, and reconciliation mechanics remain Proposed or Draft as identified below.
**Last reviewed:** 2026-12-03
**Phase 2 implementation baseline:** `codex/phase2-integration` at `bd73076bf263d4bfbd0569f7904cc4398703c049` (PR #2 merged into `main` on 2026-12-03).
**Scope:** Internal engineering design. This document does not claim that Provider abstraction, external IPAM integration, or external synchronization has been implemented.

## 1. Status vocabulary

- **Draft** — under discussion; not yet a concrete proposal.
- **Proposed** — a concrete design proposal that has not been approved.
- **Accepted** — a direction or policy explicitly accepted; it is not necessarily implemented.
- **Implemented** — present in the inspected code on the referenced branch. A design baseline is not a claim of production validation.
- **Superseded** — replaced by a later design.

A section may contain decisions with different statuses. Do not infer that an entire proposed API or schema is Accepted merely because its high-level direction is accepted.

## 2. Context and discussion history

The current Phase 2 implementation adds built-in IPv4/IPv6 IPAM to the shared Network Model. The design discussion considered how to keep that built-in implementation usable by default while allowing a Tenant to use an external IPAM service later, without making the rest of Marron depend on a particular vendor or database.

The discussion established these decisions:

1. The built-in IPAM remains the default and must implement the same future Provider boundary as external implementations.
2. Provider selection is made per Tenant. One Tenant has one active Provider binding at a time.
3. A Provider Instance may be shared by multiple Tenants, provided each Tenant's external data scope and credentials/permissions are isolated.
4. Synchronization is bidirectional: Marron-originated changes can be sent to the external Provider, and external changes can be ingested by Marron.
5. External changes use **auto** handling: changes that pass identity, authorization, and network consistency checks are automatically reflected; ambiguous or conflicting changes are held for resolution rather than overwritten.
6. External Interface matching uses **assist**: Marron proposes candidate matches using stable identifiers and supporting attributes, but a person confirms the initial binding.
7. If the selected Provider is unavailable, the affected Tenant's IPAM becomes read-only. Cached data may be displayed with freshness information; writes do not silently switch to another Provider or queue as if they had succeeded.
8. Duplicate address space is allowed across different Tenants by default. Tenant boundaries are independent address-space boundaries. Connectivity between Tenants requires an explicit collision/overlap check.
9. The design should be compatible with a future Plugin System, but the initial Provider boundary must not depend on a general-purpose Plugin System.

The selected Provider, sync, matching, outage, and address-space policies were explicitly confirmed in the discussion on 2026-12-03. Details not listed as decisions below remain open.

## 3. Existing implementation baseline

**Status: Built-in IPAM is implemented on the Phase 2 integration commit, which was merged into `main` by PR #2 on 2026-12-03. The Provider abstraction described later remains not implemented.**

The Phase 2 merge baseline already includes built-in IPAM and the shared Network Model. It does **not** include the Provider abstraction described later in this document.

### 3.1 Existing IPAM

The current implementation includes:

- IPv4 and IPv6 Prefixes, Addresses, and Assignments.
- Address management states and address scope classification.
- Prefix usage and IPAM search.
- VRRP, Anycast, and Multicast groups and their members.
- Tenant-scoped records and constraints, with Prefix/Assignment scope linked to L2Domain and logical VRF Domain.
- Authenticated HTTP routes under `/api/v1/ipam`.

The principal implementation is `src/ipam.rs`. It currently accepts SeaORM `ConnectionTrait` values and performs persistence through parameterized raw SQL. This is a database-access abstraction, not an IPAM Provider contract: callers still select the built-in SQL implementation directly.

`src/ipam_httpapi.rs` stores a `DatabaseConnection` in its router state and invokes the IPAM functions directly. There is no Provider registry, Tenant-to-Provider binding, external Provider configuration, capability negotiation, or external object identity mapping.

### 3.1.1 Existing uniqueness and scope constraints

**Status: Implemented in migrations 0008 and 0012.**

The current schema is already Tenant-scoped, but it does not treat every repeated address as a duplicate:

- A Prefix's exact identity is unique by `(tenant_id, prefix, l2_domain_id, vrf_id)`; NULL scope values are treated as concrete values, not wildcards.
- An Address host value is unique by `(tenant_id, address)`. Within one Tenant, the same host address is represented by one Address row.
- Unicast Assignment uniqueness is enforced by `(tenant_id, l2_domain_id, vrf_id, ip_address_id)`, with NULL VRF treated as one concrete default/global scope. Thus the same Address row may be assigned in distinct L2Domain or logical VRF Domain scopes, but not twice in the same scope.
- Migration 0012 changes IPAM's VRF foreign keys to the logical `vrf_domains` identity. The Interface's device-local VRF Instance must resolve to the same logical Domain as the Assignment.

The accepted cross-Tenant reuse policy is compatible with this model: each Tenant may have its own Address and Prefix rows for the same values because uniqueness includes `tenant_id`. This design does not relax the existing intra-Tenant constraints or authorize overlapping assignments within one L2Domain/VRF scope.

### 3.2 Existing Network Model and consumers

The Network Model is the authoritative source for Resource, Interface, L2Domain, and VRF identity. IPAM refers to those stable identifiers; an external IPAM must not create a second competing Resource or Interface registry.

The existing network contract defines:

- `resources` as the shared Resource identity registry.
- Stable Interface UUIDs independent of physical Port replacement.
- L2Domain as an L2 reachability concept.
- A logical `vrf_domains` record that may be shared by device-local VRF Instances.
- IPAM Prefix, Assignment, and special-group VRF references to the logical VRF Domain.
- Tenant-scoped foreign keys and authorization boundaries.

The existing Discovery path also consumes IPAM state. `src/device_discovery.rs` validates Ansible management addresses by querying IPAM assignments, Interfaces, Resources, and network scope directly. `src/operations/adapter_bridge.rs` relies on those Discovery authorization checks before Adapter execution. Provider extraction must preserve these safety checks and their tenant/resource/network-scope semantics; it must not bypass them by trusting an external IPAM response.

### 3.3 Current Tenant limitations

The current application seeds a `default` Tenant. General Tenant provisioning and a complete public multi-organization lifecycle are not implemented in the Phase 2 merge baseline.

This design uses Tenant as the security, data-ownership, and IP address-space isolation boundary. A Tenant may represent an independent customer/organization in a hosted deployment. A separate Organization entity, Organization-to-Tenant cardinality, delegated billing, and cross-organization administration are **not decided** here and must not be introduced as an assumed requirement.

### 3.4 Implementation gap

The Phase 2 merge baseline has no external IPAM synchronization, Provider health/read-only mode, synchronization cache, conflict queue, webhook receiver, or polling worker. The proposed Provider design is future work and requires a deliberate refactor of the direct IPAM call paths, not just adding a new HTTP client.

## 4. Accepted domain and tenancy decisions

### 4.1 Tenant is the Provider selection boundary

**Status: Accepted.**

Each Tenant has one active IPAM Provider binding. The binding selects the authoritative Provider for that Tenant's IPAM operations.

A Tenant is an independent security and data boundary. All Provider operations, caches, external object mappings, sync jobs, and conflicts must be scoped by Tenant. A caller must never select or override a Provider binding by supplying an arbitrary Provider ID in an ordinary IPAM request.

The current seeded `default` Tenant remains the only implemented Tenant provisioning path. This decision does not imply that hosted multi-Tenant provisioning already exists.

### 4.2 Provider Instance sharing

**Status: Accepted.**

Provider Instance configuration is separate from the Tenant binding. Multiple Tenant bindings may refer to the same Provider Instance when the external service supports safe partitioning.

Example:

| Tenant | Provider Instance | External scope |
| --- | --- | --- |
| Tenant A | `netbox-shared` | Organization A's designated VRF/tenant/prefix scope |
| Tenant B | `netbox-shared` | Organization B's designated VRF/tenant/prefix scope |
| Tenant C | `builtin-default` | Built-in IPAM |

Sharing a connection does not mean sharing data. The adapter must enforce the configured external scope on every read and write. If the external system cannot prove that the configured scope prevents cross-Tenant access, sharing that Provider Instance must be rejected or use separate credentials/instances.

The exact external scope-mapping model is **Proposed**, not yet an accepted schema. Provider implementations must not assume that an external Tenant, VRF, Namespace, or Prefix is equivalent to a Marron Tenant, VRF Domain, or L2Domain without an explicit mapping.

### 4.3 Tenant address-space isolation

**Status: Accepted.**

Marron permits the same CIDR or IP address to exist in different Tenants. For example, Tenant A and Tenant B may each independently use `192.168.1.0/24`.

This does not remove the current intra-Tenant IPAM uniqueness and network-scope rules. Within a Tenant, duplicate-use decisions continue to follow the applicable L2Domain and logical VRF Domain semantics defined by the Network Model/IPAM contract.

When a future feature connects, routes, bridges, or otherwise joins networks belonging to different Tenants, it must perform an explicit overlap/collision analysis before enabling connectivity. Tenant separation alone is not proof that overlapping networks can be connected safely.

The detailed cross-Tenant connectivity model, including whether selected shared services may cross Tenant boundaries and how their authorization is delegated, remains **Draft**.

## 5. Accepted Provider and synchronization policies

### 5.1 Provider boundary

**Status: Accepted (architectural direction); exact Rust trait is Proposed.**

Introduce an application/domain-facing IPAM service between HTTP handlers and Provider implementations:

```text
HTTP API / Discovery / Operations / Map
                 |
              IpamService
                 |
          Tenant Provider Binding
                 |
          Provider Registry
             /         \\
   Built-in Provider   External Provider
```

Responsibilities:

- **IpamService:** resolve the authenticated Tenant's binding; enforce authorization and Tenant boundaries; validate Marron Resource/Interface/L2Domain/VRF references; normalize requests; check Provider capabilities; coordinate audit and synchronization state; translate Provider errors into stable Marron errors.
- **Provider:** perform Provider-specific Prefix/Address/Assignment operations, external API/database access, and Provider-side atomic allocation/reservation where supported.
- **Marron Network Model:** remain authoritative for Resource, Interface, L2Domain, VRF Domain, and Tenant identity.
- **Operations:** continue to own Plan/Preview/Approval/Apply semantics for infrastructure changes. A Provider must not bypass these workflows for operations that are explicitly modeled as Operations.
- **Built-in Provider:** implement the same Provider boundary as external Providers while continuing to use the current PostgreSQL IPAM tables.

The Provider interface returns Marron-owned DTOs and stable Marron semantics. Provider-specific IDs and metadata are stored as mapping/extension data, not substituted for Marron UUIDs.

### 5.2 Bidirectional synchronization

**Status: Accepted.**

Both directions are supported:

- **Marron → Provider:** a user or authorized Marron workflow changes IPAM state through `IpamService`; the service sends the operation to the bound Provider and records the resulting synchronization state.
- **Provider → Marron:** external changes are detected through a future webhook and/or polling mechanism, fetched from the Provider, normalized, validated against Marron identity and scope, and then reconciled.

Bidirectional does not mean unconditional last-write-wins. A change is automatically accepted only when the system can establish that it is unambiguous and does not conflict with a concurrent/local change or a Marron invariant.

Webhook delivery must not be the only source of truth. A periodic reconciliation pass is required to recover missed notifications and detect drift.

### 5.3 External change policy: auto

**Status: Accepted.**

External changes that have a unique Marron object mapping and pass all validation checks are automatically reflected in Marron. Examples include a non-conflicting description update or an update to an object whose Marron counterpart has not changed since the last synchronization.

The following conditions require a Conflict/Review state rather than automatic overwrite:

- Both Marron and the external Provider changed the same object since the last common synchronized revision.
- An external object cannot be mapped uniquely to a Marron object.
- A change would violate Tenant, Resource, Interface, L2Domain, VRF, address uniqueness, or other network invariants.
- An external deletion would remove or invalidate a Marron-owned relationship or active dependency.
- The change appears to cross the configured Tenant scope.
- The Provider response is ambiguous (for example, a write timed out after the remote side may have committed).

No policy is accepted here for automatically choosing one side in a true concurrent conflict. Conflicts remain visible and unresolved until an explicit resolution is made.

### 5.4 Interface mapping policy: assist

**Status: Accepted.**

For an external object that refers to a device Interface, Marron may generate candidate matches using evidence such as:

1. Existing Provider-object mapping or an explicit stable Marron UUID carried by the external object.
2. MAC address.
3. Resource/device identity plus Interface name.
4. IP assignment and network-scope context as supporting evidence only.

Candidate generation is automatic; the initial mapping is confirmed by an authorized person. A weak or ambiguous match must not be silently bound. Once confirmed, the external object ID ↔ Marron Interface UUID mapping is persisted and reused on later sync runs.

MAC address or name alone is not a globally unique identity. Virtual interfaces, cloned MACs, device replacement, renaming, and stale inventory can create false matches. A mismatch in an existing confirmed mapping must create a conflict/review item, not silently rebind the object.

### 5.5 Provider outage policy: read-only

**Status: Accepted.**

When the bound Provider is unavailable:

- Marron may serve cached reads, including Prefix, Address, Assignment, search, and map data, if a cache exists and the caller is authorized.
- Cached responses must expose freshness/last-success information and must not be presented as current authoritative data.
- New allocations, assignments, releases, reservations, Prefix changes, and other Provider-backed writes are rejected as unavailable/read-only.
- Marron must not silently switch to the built-in Provider or another external Provider.
- Marron must not report a queued write as successful unless a separately designed durable operation contract explicitly says it is pending. Such an offline-write queue is not accepted by this design.
- Discovery may use available cached data for read-only validation, but it must not treat stale data as a new allocation or as proof that an address is currently free.
- An Operations Apply that depends on a Provider-backed IPAM mutation must not proceed while the Provider is unavailable.

After recovery, reconciliation runs before write operations are re-enabled. In a multi-Core deployment, the read-only/write gate and sync ownership must be coordinated; independent Core caches must not permit competing writes.

## 6. Proposed Provider contract

**Status: Proposed.** The following is a conceptual boundary, not a frozen Rust API.

The interface should cover the domain operations actually required by Marron, such as:

- Read/list/search Prefixes, Addresses, and Assignments.
- Create/update/delete Prefixes where supported.
- Allocate/reserve/assign/release addresses.
- Read and manage special address groups where supported.
- Fetch external changes and expose synchronization revisions.
- Report health and capabilities.

An illustrative trait shape:

```rust
#[async_trait]
pub trait IpamProvider: Send + Sync {
    async fn capabilities(&self) -> IpamCapabilities;
    async fn allocate_address(
        &self,
        request: AllocateAddressRequest,
    ) -> Result<IpAssignment, IpamError>;
    async fn assign_address(
        &self,
        request: AssignAddressRequest,
    ) -> Result<IpAssignment, IpamError>;
    async fn release_assignment(
        &self,
        request: ReleaseAssignmentRequest,
    ) -> Result<(), IpamError>;
    async fn get_assignment(
        &self,
        request: AssignmentQuery,
    ) -> Result<Option<IpAssignment>, IpamError>;
    async fn list_assignments(
        &self,
        request: AssignmentQuery,
    ) -> Result<Vec<IpAssignment>, IpamError>;
    async fn synchronize(
        &self,
        request: IpamSyncRequest,
    ) -> Result<IpamSyncReport, IpamError>;
}
```

The method names, request/response types, error variants, transaction boundaries, and complete operation set remain **Proposed** and require review before implementation. In particular, address allocation must be atomic at the authoritative Provider: a separate “find free address” followed by “claim address” is race-prone. Idempotency keys are required for retryable writes so a timeout/retry cannot create duplicate allocations.

### 6.1 Capabilities

**Status: Proposed.**

Providers need not implement every Marron IPAM feature. A capability declaration should describe supported read/write operations and special groups. Unsupported operations must fail explicitly; they must not be simulated with lossy or unsafe behavior.

Candidate capability families include Prefix read/write, Address read/allocate/reserve/release, Assignment read/write, search, VRRP/Anycast/Multicast, and sync pull/push. The exact names and granularity are not decided.

### 6.2 Provider errors

**Status: Proposed.**

Normalize errors into stable categories such as invalid request, not found, conflict, unsupported capability, unauthorized, unavailable, rate limited, and indeterminate outcome. Preserve a safe Provider diagnostic for operators without leaking credentials or cross-Tenant data.

## 7. Proposed configuration and persistence model

**Status: Proposed.** Names and columns are conceptual; no migration is approved by this document.

Separate Provider connection configuration from Tenant selection:

- `ipam_provider_instances`: Provider type, endpoint/configuration, secret reference, status, and timestamps.
- `tenant_ipam_bindings`: Tenant, Provider Instance, active status, and Tenant-specific scope/configuration.
- `ipam_provider_objects`: mapping from Marron object type/UUID to Provider external object ID and external revision.
- `ipam_cache`: Tenant-scoped read model and source revision/freshness.
- `ipam_sync_operations`: durable operation state and idempotency key.
- `ipam_sync_conflicts`: local/remote versions, conflict reason, and resolution state.

These are design candidates, not approved table definitions. They must be checked against the existing schema and actual transaction needs before migrations are authored.

Secret values must not be stored as plaintext configuration. Provider Instance records should refer to a secret-management mechanism; its exact integration and rotation lifecycle remain open. Reusing a Provider Instance across Tenants must not cause one Tenant's secret or external scope to become visible to another Tenant.

The cache is a read model for external Provider use. It is not a second copy of the built-in IPAM database and must not introduce two competing authorities for a Tenant.

## 8. Proposed synchronization and reconciliation mechanics

**Status: Proposed**, constrained by the Accepted policies in Section 5.

A future sync engine should:

1. Receive a webhook notification or schedule a poll for a Provider Instance/Tenant binding.
2. Fetch the authoritative remote object rather than trusting a webhook payload as the complete object.
3. Resolve the Tenant binding and external scope before processing data.
4. Translate the external object into Marron DTOs.
5. Resolve existing mappings; if no mapping exists, use assist matching for Interface-related objects and retain ambiguous candidates for human confirmation.
6. Compare the remote revision and last synchronized/local revision to detect remote-only, local-only, and concurrent changes.
7. Automatically apply safe remote-only changes; create conflicts for ambiguous or concurrent changes.
8. Record sync results, source revision, timestamps, and errors durably.
9. Run periodic reconciliation even when webhooks are available.

Outbox/Inbox records, idempotent event handling, retry/backoff, tombstones for deletions, and a per-object synchronization cursor are **Proposed** implementation techniques. Their exact schemas and retention policies remain Draft.

A remote write with an indeterminate result must enter a pending/reconciliation-required state. It must not be blindly repeated with a new identity or treated as failed if the remote Provider may have committed it.

## 9. Rejected or deferred alternatives

| Alternative | Decision and reason |
| --- | --- |
| One global Provider for the whole Marron deployment | Not selected. Independent Tenants may have different IPAM ownership and isolation requirements. |
| Provider binding per Resource or Interface | Not selected. It complicates a coherent IPAM address-space authority and can create inconsistent Prefix/Assignment behavior inside one Tenant. |
| Require a separate Provider Instance for every Tenant | Not required. Instance reuse is accepted when external scope isolation is demonstrable. |
| Approval for every external change | Not selected. The accepted `auto` policy applies safe, unambiguous changes automatically and reserves review for conflicts. |
| Observe-only external sync | Not selected. The accepted direction is bidirectional synchronization. |
| Automatically bind Interface candidates without confirmation | Not selected. The accepted `assist` policy requires confirmation for initial mapping because names and MAC addresses can be ambiguous. |
| Automatically fail over to Built-in IPAM when an external Provider is down | Rejected. It would create two authorities and risks divergent allocations. |
| Accept offline writes and reconcile later | Not accepted. A durable queued-write contract, conflict semantics, and user-visible pending state would need separate design. |
| Depend on a general Plugin System before introducing Providers | Deferred. Use an internal Rust trait/registry first; preserve a future plugin seam without making Provider operation depend on plugin lifecycle/security. |

## 10. Implementation phases and dependencies

All phases below are **Proposed future work**, not a committed release schedule.

1. **Provider boundary extraction:** define Marron DTOs/errors/capabilities; introduce `IpamService`; move current PostgreSQL behavior behind the Built-in Provider; keep current HTTP routes and semantics stable.
2. **Consumer migration:** route HTTP, Discovery IPAM validation, and any Operations/Map IPAM reads through the service boundary. Preserve tenant/resource/network-scope authorization and existing safety checks.
3. **Provider configuration:** add Provider Instance and Tenant binding lifecycle, validation, secret references, health reporting, and safe reconfiguration rules.
4. **External read integration:** implement one external Provider's read/list/search and explicit external-object mapping; add assist-based Interface candidate review.
5. **Bidirectional synchronization:** add durable sync operations, revision tracking, safe auto reconciliation, conflict records/resolution, webhook and/or polling, and periodic full reconciliation.
6. **Outage and multi-Core hardening:** implement freshness-aware cache reads, read-only enforcement, recovery reconciliation, and coordinated sync/write ownership for HA.
7. **Additional Providers / Plugin integration:** add further external Providers and only then decide how the general Plugin System should package, authorize, upgrade, and isolate them.

Provider extraction depends on the existing Network Model and IPAM contracts. External synchronization depends on stable Provider DTOs, external object mappings, and idempotent operation semantics. HA synchronization depends on durable coordination and fencing; it must not be inferred from a local in-process registry.

## 11. Open questions

The following remain **Draft** or **Proposed**, not Accepted:

- Exact Rust trait, DTOs, error taxonomy, capability identifiers, and API compatibility strategy.
- Exact Provider Instance and Tenant Binding schemas, scope-mapping semantics, and secret storage/rotation mechanism.
- Whether a Tenant can have a temporary migration binding or staged Provider switch, and the required cutover/rollback procedure.
- Per-object conflict resolution UX and policy, including who may resolve a conflict and whether field-level merges are safe.
- Exact deletion/tombstone semantics and protection for objects referenced by active Assignments, Operations, or network configuration.
- Webhook authentication, polling intervals, rate limits, retry/backoff, event retention, and sync scheduling.
- Cache consistency/freshness guarantees and which read endpoints may serve stale values.
- Atomic allocation behavior for each Provider and the exact idempotency contract.
- How external Prefix/Address metadata that has no Marron equivalent is retained without polluting core domain models.
- Cross-Tenant connectivity and overlap detection, including any future explicitly shared network constructs.
- Tenant provisioning and whether a future Organization entity is needed above Tenant.
- Multi-Core fencing/leader coordination and how Provider outage state is shared.
- Which external Provider should be implemented first. NetBox/Nautobot integration is not selected as an immediate implementation commitment.

## 12. Related documents

- [Phase 2 Network Data Model Contract](../phase2/network-model-contract.md) — authoritative Resource, Interface, L2Domain, VRF Domain, and network scope semantics.
- [Phase 2 Integration Status](../phase2/integration-status.md) — inspected Phase 2 implementation and verification boundary.
- [Architecture decisions](../../ARCHITECTURE.md) — accepted Core foundation decisions and unresolved architecture questions.

## Plugin architecture relationship

The IPAM Provider is one Domain Extension Point within Marron's broader Plugin System. Plugin packaging, OCI distribution, Tenant activation, and Extension lifecycle are described in [Plugin System Design](../plugin-system.md). This document remains authoritative for detailed IPAM synchronization and Provider-specific policy.
