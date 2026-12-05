# Marron Plugin System Design

**Status:** Accepted architecture direction; implementation details staged as Proposed / Draft  
**Reviewed:** 2026-12-03  
**Historical Phase 2 baseline:** `codex/phase2-integration` at `bd73076bf263d4bfbd0569f7904cc4398703c049` (PR #2 merged into `main` on 2026-12-03)

This is an internal engineering design record. It distinguishes decisions made during discussion from current implementation and from proposals that still need a separate decision. It is not a claim that every Extension Point or runtime described here exists.

## 1. Status vocabulary

- **Draft** — under discussion; no decision made.
- **Proposed** — concrete proposal, not accepted as a project decision.
- **Accepted** — direction explicitly selected; implementation may still be absent.
- **Implemented** — code exists in the explicitly identified implementation snapshot. This does not imply production validation.
- **Superseded** — replaced by a later decision.

Do not infer a Plugin feature from similarly named code. The current Device Adapter Registry is not the Plugin Manager described here.

## 2. Context and design history

Marron is a modular infrastructure-management system with shared Resource / Relation identity, integrated Network Model and IPAM, device discovery and adapters, safe Operations workflows, and optional Jam agents.

The initial architecture selected a Rust modular monolith backed by PostgreSQL. Domain modules remain inside Core unless a demonstrated isolation or scaling boundary justifies process separation. Jam is optional; Core must remain useful without a Jam process.

As Network Model, IPAM, Discovery, and Operations were implemented in the Phase 2 merge baseline, the design discussion identified a need to make domain implementations replaceable and to support independently distributed extensions without turning every feature into a microservice.

The design separates Core responsibilities, Extension Points, Plugins that supply Extensions, Plugin runtime, and Tenant-specific activation / permissions.

## 3. Accepted decisions

| Topic | Selected direction | Status |
|---|---|---|
| Execution model | Hybrid: built-in and isolated external Extensions | **Accepted** |
| Scope | Broad Extension Points, not only device Adapters | **Accepted** |
| IPAM | Replaceable Provider | **Accepted** |
| External distribution | OCI image | **Accepted** |
| Activation unit | Tenant | **Accepted** |
| Custom Plugin onboarding | Both administrator direct registration and Plugin Repository | **Accepted** |
| IPAM Provider selection | Per Tenant | **Accepted** |
| External IPAM synchronization | Bidirectional in synchronized mode | **Accepted** |
| Provider outage | Read-only while selected Provider is unavailable | **Accepted** |
| External changes | Automatically apply when identity / mapping is unambiguous | **Accepted** |
| Interface mapping | Assisted candidate selection when ambiguous | **Accepted** |
| Provider outage fallback | No silent switch to Built-in IPAM | **Accepted** |

These are architectural decisions, not claims of completed functionality.

### 3.1 Rationale captured during discussion

- Hybrid keeps trusted, tightly integrated built-in code efficient while permitting isolation for third-party code.
- Broad scope avoids limiting the system to device adapters.
- Provider replacement lets each Tenant select an IPAM implementation without coupling other Domains to a particular schema.
- OCI is the selected standard package format.
- Tenant activation follows Marron's organization / customer boundary.
- Direct registration supports private and internal Plugins; Repository discovery supports discoverable Plugins.
- Read-only outage behavior avoids allocating against a second authority without an explicit cutover.
- Automatic synchronization is safe only when mapping is unambiguous; uncertain Interface mapping must be assisted.

## 4. Terms and boundaries

| Term | Meaning |
|---|---|
| Plugin | Distribution, installation, versioning, and lifecycle unit |
| Extension | Functionality supplied by a Plugin |
| Extension Point | Core contract that accepts an Extension |
| Provider | Extension implementing a domain service behind a stable service boundary |
| Adapter | Implementation communicating with a device or external system |
| Plugin Instance | Installed / configured runtime instance |
| Activation | Enabling a Plugin / Extension for a Tenant |
| Capability | Operation or feature a Plugin can provide |
| Permission | Operation Core authorizes the Plugin to perform |

One Plugin may provide multiple Extensions. A Provider is not necessarily a separate Plugin; an Adapter is not automatically a Plugin.

## 5. Core boundary

**Status: Accepted**

The following remain Core-owned and are not delegated to Plugins:

- shared Resource identity, UUIDs, and Tenant ownership;
- Relation integrity and cross-domain references;
- authentication, authorization, and Tenant isolation;
- append-only audit history;
- safe change lifecycle: Plan, Preview, approval, Apply, Verify;
- Job ownership, idempotency, leases, and fencing where required;
- Plugin Permission enforcement and Secret access control;
- authoritative validation of Tenant / Resource scope;
- Core schema migrations and integrity constraints.

Plugins must not receive a direct Core database connection. They use a versioned Host API. A Plugin cannot bypass authorization by declaring a Tenant ID or requesting a Permission in its manifest.

This extends existing architecture: the Phase 1 policy engine is default-deny and scopes decisions by Tenant, Principal, Action, and Resource. Phase 2 Operations rechecks authorization and target preconditions across execution phases.

## 6. Extension Points

**Status: Proposed catalogue under the Accepted Broad direction**

The following are candidate Extension Points, not a commitment to implement each one in the first release.

| Candidate | Responsibility |
|---|---|
| Compute Provider | Compute / VM lifecycle |
| Network Provider | Network resource operations |
| Storage Provider | Storage operations |
| IPAM Provider | Prefix, address, assignment services |
| Discovery Adapter | Device discovery |
| Monitoring Collector | Metrics / state collection |
| Alert Handler | Alert ingestion |
| Provisioner | Resource provisioning |
| Workflow Action Provider | Controlled Workflow actions |
| Identity Provider | External identity integration |
| Secret Provider | External Secret storage |
| Integration Connector | External APIs / event integrations |
| Resource Type Extension | Additional typed Resource attributes / validation |
| UI Extension | UI contributions |

Initial contract validation should prioritize IPAM Provider, Discovery Adapter integration, and a small Monitoring Collector. The exact sequence remains a roadmap proposal.

### 6.1 Resource Type Extension

**Status: Proposed**

An Extension may contribute metadata, custom attributes, validation schemas, and presentation hints. Shared Resource identity, Tenant ID, lifecycle, and Relation integrity remain Core-owned. A Plugin must not create a parallel Resource registry or alter Core-owned Resource columns.

A schema-based custom-attribute model (for example JSON Schema) is a candidate. Storage, indexing, query, migration, and UI semantics require a separate design.

## 7. Plugin API and Host API

**Status: Proposed**

The API is expected to have three logical surfaces:

1. **Lifecycle API** — descriptor, initialization, health, shutdown.
2. **Host API** — authorized access to Core services.
3. **Extension API** — versioned contract for each Extension Point.

Candidate Host API operations: scoped Resource / Relation reads; Discovery Observation submission; IPAM requests; Workflow / Plan / Job requests; event publish / subscribe; Plugin configuration; authorized Secret references; audit submission.

The Core database connection is never part of Plugin context.

A request context should carry Plugin ID, Plugin Instance ID, Tenant ID, calling Principal or Service Principal, granted Permissions, request / trace IDs, deadline, and cancellation state. Core validates the context against current policy.

### 7.1 Version compatibility

**Status: Proposed**

Keep Plugin package version, Plugin API version, Extension Contract version, and Manifest schema version distinct. Validate compatibility before activation. Breaking Extension changes require an explicit contract-version transition.

## 8. Runtime architecture

**Status: Accepted hybrid direction; concrete runtime contracts Proposed**

### 8.1 Built-in Extensions

A built-in Extension may execute in-process as a trusted Rust implementation using an internal trait or equivalent typed interface. This is a proposed implementation mechanism, not a public binary ABI. Arbitrary third-party Rust dynamic libraries must not be loaded into Core.

### 8.2 External Extensions

External Plugins should execute in a separate process or container so Plugin failure / restart does not terminate Core.

Proposed implementation choices:
- OCI container runtime;
- Protocol Buffers + gRPC;
- Unix Domain Socket for local communication;
- authenticated TLS for remote runtime communication;
- bounded CPU / memory;
- non-root execution and read-only filesystem where practical;
- explicit outbound network allowlists;
- no Docker Socket access;
- no implicit Core Secret or host filesystem access.

OCI distribution is Accepted. The exact supervisor, RPC transport, remote placement, and sandbox profile remain Proposed until specified and tested.

### 8.3 Future runtime

**Status: Draft**

WASM may be evaluated for constrained transformations or small Workflow actions. It is not an initial requirement and needs a separate security / capability review.

## 9. Distribution and onboarding

### 9.1 OCI

**Status: Accepted**

OCI image is the standard external Plugin distribution format. Runtime identity should use an immutable image digest, not a mutable tag alone.

Signature verification, publisher trust, SBOM policy, and provenance checks are important supply-chain controls, but their precise policy and tooling remain Proposed.

### 9.2 Direct registration and Repository

**Status: Accepted**

Both paths are supported:
- **Direct registration:** administrator supplies an OCI image / registry reference for a private or internally managed Plugin.
- **Plugin Repository:** administrator discovers Plugins from configured repositories and selects one for installation.

A Repository is a discovery / metadata source, not an authorization authority. Listing or publisher identity does not automatically grant runtime permissions.

Repository format, trust roots, signing policy, mirroring, and a first-party repository service remain Proposed.

## 10. Tenant activation and isolation

**Status: Accepted Tenant activation; data model Proposed**

Plugin installation and Tenant activation are separate:
- Installation makes a package available to Core.
- Activation enables a Plugin / Extension for a Tenant.
- Extension binding selects the implementation used by that Tenant.
- Permission grants define what the Plugin may do for that Tenant.

A Tenant may select a different IPAM Provider from another Tenant. One installed package / runtime may be shared only if it safely supports multi-tenant operation.

Runtime sharing does not imply data sharing. Tenant-specific configuration, credentials, scopes, Pools, VRFs, Jobs, caches, and synchronization state must remain isolated. Core validates Tenant scope on every Host API call.

Resource Group or individual Resource activation was not selected. The model may be extended later, but initial activation scope is Tenant.

## 11. Capability and Permission model

**Status: Accepted security principle; Plugin-specific grant model Proposed**

Capability describes what a Plugin can provide. Permission describes what Core allows it to do. Manifest Permissions are requests, not grants.

The proposed authorization rule is the intersection of:
- caller Principal / Service Principal authorization;
- Plugin Permission grant;
- Tenant scope;
- Resource / Action scope;
- Core policy decision.

Default-deny is consistent with the implemented Core policy model. Core must check Permissions at operation time, not only at install / activation. Background work uses an explicit Service Principal rather than silently inheriting a human user's authority. Sensitive operations must be auditable.

## 12. IPAM Provider architecture

**Status: Accepted replaceable-provider direction and synchronization policy; implementation Proposed**

### 12.1 Service boundary

IPAM consumers should call an IPAM service boundary rather than read or write IPAM tables directly. A Provider Registry and Tenant Provider Resolver select the implementation for a Tenant.

The current built-in IPAM module is the only implemented Provider. The interchangeable \`IpamProvider\` interface, Provider Registry, Tenant binding, and external synchronization are not implemented.

### 12.2 Candidate modes

- **Native / Authoritative:** one Provider is authoritative for an address space. Built-in IPAM is the initial implementation; an external Provider may also be authoritative.
- **Synchronized:** Marron and an external IPAM exchange changes bidirectionally according to a reconciliation policy.

Exact authority, ownership, conflict, scope mapping, and reconciliation rules are specified separately in [IPAM Provider and External Synchronization Design](./design/ipam-provider.md); that document is the detailed IPAM contract, while this document defines the Plugin / Extension boundary.

### 12.3 Accepted synchronization behavior

- Provider selection is Tenant-scoped.
- Synchronized mode is bidirectional.
- Unambiguous external changes may be applied automatically.
- Ambiguous Interface mapping uses assisted candidate selection.
- When the selected Provider is unavailable, IPAM operations are read-only.
- Provider failure must not silently trigger allocation against Built-in IPAM.

### 12.4 Proposed safety rules

These safeguards need detailed API / transaction design:
- no two independent writers for the same address space without an explicit coordination protocol;
- map external object IDs to Marron UUIDs;
- hold ambiguous, duplicate, or Tenant / VRF-inconsistent changes as conflicts;
- make reconciliation idempotent and auditable;
- treat Provider migration as explicit export, import, validation, and cutover;
- define allocation / release behavior when a Provider is degraded or synchronization is behind.

Finalize these safeguards before implementing external synchronization.

## 13. Events and Workflow

**Status: Proposed**

Plugins may subscribe to approved events and request work through Core workflows. Receiving an event does not grant permission to mutate infrastructure.

A candidate initial implementation is PostgreSQL Transactional Outbox with event IDs, idempotent consumers, retries, and dead-letter handling. A separate broker is not required by the current design baseline; decide from measured scale and delivery requirements.

Infrastructure changes continue through:

\`Workflow → Plan → Preview → Approval (when required) → Apply → Verify\`

## 14. Lifecycle and persistence

**Status: Proposed**

Candidate management states: Discovered, Verified, Installed, Disabled, Enabled, Uninstalling, Uninstalled.

Candidate runtime states: Starting, Running, Degraded, Unhealthy, Stopping, Failed, Quarantined.

Management state and runtime health are separate dimensions.

Candidate persistence includes Plugin package / version, Plugin Instance, Tenant Activation, Extension binding, dependencies, Permission grants, configuration / Secret references, events, and data migrations. Names and normalization are not final schema decisions.

Disabling should stop new work and drain / safely cancel in-flight work. Uninstalling must not delete Core-owned Resources, Relations, Discovery history, or Audit history. Plugin-owned data retention / export needs an explicit policy.

## 15. HA and failure handling

**Status: Proposed**

Plugin configuration and activation should be durable in PostgreSQL. Runtime placement may eventually span Core nodes, but Plugin HA is separate from Core HA.

Potential mechanisms include Job leases, idempotency keys, fencing for singleton operations, health checks, restart / rescheduling. Runtime should be stateless where practical.

The repository does not implement a general Plugin scheduler, distributed Plugin Runtime, or Plugin HA. Existing Discovery scheduler leases are specific to Discovery authorization execution, not a general Plugin execution framework.

## 16. Alternatives not selected

| Alternative | Outcome | Reason recorded |
|---|---|---|
| Adapter-only extensibility | Not selected | Broad scope includes Domain Providers and other Extension Points. |
| Pure in-process execution | Not selected | Hybrid execution was selected to permit external isolation. |
| Pure external execution for all built-ins | Not selected | Hybrid allows trusted built-ins to remain integrated. |
| Custom archive as standard distribution | Not selected | OCI was explicitly selected. |
| Repository-only onboarding | Not selected | Direct administrator registration is also required. |
| Direct-registration-only onboarding | Not selected | Repository discovery is also required. |
| Core-wide-only activation | Not selected | Tenant is the selected activation unit. |
| Automatic Built-in IPAM fallback on external outage | Rejected | Read-only outage behavior avoids silent authority switching and split-brain allocation. |

A custom archive, Resource-level activation, and a separate marketplace are not part of the accepted baseline and require a new decision if revisited.

## 17. Implementation status at the Phase 2 merge baseline

This table describes the historical Phase 2 implementation snapshot identified at the top of this document. PR #2 subsequently merged that integration into `main` on 2026-12-03; this table does not claim later Phase 3 work is implemented.

| Area | Status at Phase 2 merge baseline | Evidence / boundary |
|---|---|---|
| Rust modular-monolith Core | **Implemented** | \`src/main.rs\`, domain modules, Cargo manifest |
| Tenant-scoped Resource / Relation and policy | **Implemented** | Phase 1 entities, APIs, migrations, policy checks |
| Device Adapter trait and process-local AdapterRegistry | **Implemented** | \`src/adapters.rs\`; see [Adapter Contract](./phase2/adapter-contract.md) |
| Linux Native and Ansible Runner | **Implemented with capability limits** | Ansible configuration Preview / Apply remains unavailable |
| Discovery authorization, observations, snapshots, scheduler | **Implemented with stated limits** | \`src/device_discovery.rs\`, \`src/discovery.rs\`, migration 0009 and hardening |
| Built-in IPAM tables and API/service | **Implemented** | \`src/ipam.rs\`, \`src/ipam_httpapi.rs\`, migrations 0007–0014 |
| Replaceable IPAM Provider | **Not implemented; Accepted direction** | \`IPAM.md\` identifies it as future work |
| General Plugin Manager / Registry | **Not implemented** | No installation, activation, or lifecycle implementation |
| Tenant Plugin activation / Extension binding | **Not implemented** | No activation model or migration |
| Plugin Manifest / OCI installation | **Not implemented** | No manifest validation or OCI runtime |
| External Plugin RPC Runtime | **Not implemented** | No general Plugin Host / RPC contract |
| Plugin-specific Permission grants | **Not implemented** | Core policy exists; Plugin grant layer does not |
| Plugin Repository | **Not implemented** | No catalog or installation workflow |
| Jam | **Implemented as optional observer-only agent** | \`src/jam.rs\`; not a general Plugin Runtime or P2P network |
| Jam P2P / distributed Plugin placement | **Not implemented** | Future design work |

The current AdapterRegistry is a useful foundation for a future Discovery / device Adapter Extension Point. It is process-local, uses a Rust trait, and is not a package manager, lifecycle manager, Tenant activation system, or external Plugin runtime.

The current IPAM implementation is built-in and Tenant-scoped at the data / API level. Tenant-scoped selection among multiple Providers is not implemented.

## 18. Roadmap and dependencies

**Status: Proposed sequence**

1. **Contract and boundary review**
   - settle Plugin API / Extension Contract versioning;
   - define Tenant context propagation and Plugin Permission checks;
   - define error, timeout, cancellation, and health semantics;
   - reconcile with current Adapter and Operations contracts.

2. **Internal Plugin framework**
   - Plugin metadata and Extension Registry;
   - built-in Extension registration;
   - Tenant activation / binding;
   - Host API and Permission enforcement;
   - begin with Built-in IPAM behind the service boundary.

3. **First Extension integrations**
   - adapt existing Device Adapter Registry without weakening target capability checks;
   - validate IPAM Provider selection and built-in behavior;
   - add a small Monitoring Collector only after collection semantics are specified.

4. **External Plugin runtime**
   - OCI verification and immutable digest identity;
   - Plugin Host and RPC contract;
   - process / container isolation and resource limits;
   - health, restart, drain, and audit.

5. **Distribution ecosystem**
   - direct registration API / UI;
   - configured Plugin Repositories;
   - signing, provenance, SBOM, update / rollback policy;
   - community and private Plugin workflows.

Design the IPAM service boundary and Provider contract before external IPAM implementation. Provider migration, bidirectional reconciliation, conflict resolution, and read-only recovery need tests for duplicate allocation and recovery before enablement.

## 19. Open questions

These details remain open and must not be treated as Accepted:
- exact Extension Point list and each Domain contract;
- public Plugin API schema and compatibility policy;
- gRPC versus another RPC contract and authentication details;
- Plugin supervisor and container runtime choice;
- signature trust roots, publisher verification, SBOM policy, repository metadata format;
- Plugin / Instance / Activation / Extension Binding schema;
- whether one external process may serve multiple Tenants and required isolation;
- Plugin-owned data storage, migration, export, and uninstall retention;
- event delivery guarantees, retry schedule, dead-letter operations;
- remote Plugin host placement and HA / fencing;
- Resource Type Extension query / indexing / schema evolution;
- WASM support and allowed capabilities;
- IPAM Provider authority, synchronization conflict, and migration contracts.

No open item should be silently promoted to Accepted. Record later decisions in an ADR or explicit review and update this document.

## 20. Related documents

- [Architecture decisions](../ARCHITECTURE.md)
- [Phase 2 IPAM Contract](../IPAM.md)
- [Phase 2 Device Adapter and Discovery Contract](./phase2/adapter-contract.md)
- [Phase 2 Integration Status](./phase2/integration-status.md)
- [Network Model Contract](./phase2/network-model-contract.md)
- [Operations and Map Contract](./phase2/operations-map-contract.md)
