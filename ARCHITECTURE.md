# Architecture decisions

## ADR 0001: Core foundation stack

- Status: Accepted for the initial implementation
- Date: 2026-12-01

### Context

Marron is an infrastructure management system with a unified Resource / Relation model, built-in IPAM, optional Jam agents, safe change workflows, and multiple map views. The architecture documentation specifies a modular monolith first and does not prescribe a programming language or database.

### Decision

- Implement the Core as a Go modular monolith backed by PostgreSQL.
- Expose a versioned JSON REST API. Keep OpenAPI as the contract to add as the resource surface grows.
- Use explicit SQL and PostgreSQL migrations. Avoid an ORM and additional distributed infrastructure in the foundation.
- Keep domain modules inside one deployable process with package-level boundaries. The HTTP layer calls application services; only infrastructure adapters access persistence.
- Use PostgreSQL as the authoritative store for Resources, Relations, and integrated IPAM. Keep type-specific fields in typed domain tables and use JSON only for genuinely variable metadata.
- Treat Jam as optional. Core health, configuration, API, and resource administration must work without any Jam process.
- Keep observed facts separate from administrator-owned resource identity and desired state. Discovery ingestion must not silently overwrite managed values.
- Model state-changing operations later as immutable, previewable Plans. Approval must bind to a canonical plan digest and execution must recheck preview preconditions.
- Provide Docker Compose for repeatable local development.

### Initial implementation scope

The first vertical slice is Resource create/list persistence through PostgreSQL. It also establishes configuration, structured logging, startup/shutdown, migrations, liveness/readiness endpoints, and containerized development. This slice does not claim to implement IPAM, authentication, authorization, discovery, Jam, or Plan/Apply.

### Consequences

- PostgreSQL is required for the initial Core; SQLite is not a supported backend in this milestone.
- PostgreSQL's transactions and constraints can protect resource and IP allocation invariants.
- SQL and migrations remain visible and reviewable, with less generated code and fewer runtime abstractions.
- A single process simplifies local setup and transactional domain operations. Process separation remains a later evidence-based decision.

### Alternatives considered

- TypeScript/Node: viable, but Go better fits the network and agent workloads while producing a simple Core binary.
- SQLite-first: simpler to run, but it would create a second production behavior surface before the IPAM and concurrency requirements are understood.
- ORM: rejected for the initial foundation because schema and query behavior should remain explicit.
- Microservices: rejected because the current architecture calls for a modular monolith and has no demonstrated independent scaling boundary.

## ADR 0002: Initial Resource and Relation persistence

- Status: Accepted for the first vertical slice
- Date: 2026-12-01

Resources have a stable UUID, tenant scope, kind, name, lifecycle, and timestamps. Relations will have their own typed records with source and target Resource IDs, tenant scope, and relation kind. Type-specific Resource attributes belong in dedicated tables; arbitrary JSON blobs are not the universal schema.

The first migration creates only the shared Resource registry needed by the API. Relation kinds, endpoint constraints, cable endpoints, and specialized domain tables will be introduced with their first use cases rather than guessed in advance. Database constraints must enforce same-tenant references and uniqueness where the concrete invariant is known.

IP addresses, prefixes, VLANs, and allocation state belong to the built-in IPAM module and relate to Resources through explicit assignments. PostgreSQL `inet`/`cidr` types are the leading storage choice. Address-space overlap and allocation invariants require dedicated design before the IPAM implementation.

## Unresolved design questions

- Exact Resource kind registry, lifecycle transitions, and tenant bootstrap model.
- Relation cardinality and endpoint rules; physical Cable / endpoint model and port identity.
- IPAM address-space/VRF model, prefix overlap policy, allocation transaction strategy, and VLAN scope.
- Identity provider and policy evaluation model; tenant isolation guarantees and backup encryption/key custody.
- API versioning and generated OpenAPI workflow.
- Discovery source provenance and reconciliation precedence.
- Job execution/idempotency model, adapter API compatibility, Plan canonicalization, and approval policy.
- Time-series observation storage and retention; avoid putting high-frequency telemetry in registry tables.
- Jam enrollment, credential lifecycle, transport, P2P, and fencing.
- Backup/restore format and tested recovery objectives before any HA work.
- Supported production PostgreSQL versions and upgrade policy.

## Documentation review findings

The English architecture pages on the published site match the design branch `docs/marron-architecture-2026-11` for the reviewed overview and architecture content. The implementation repository itself still has an older README describing Marron as an IDE with OAuth/build/publishing features; that description conflicts with the current architecture direction and needs replacement.

The design branch has English `policy.md` and `contribution.md` pages without Japanese counterparts. These are legacy project/community pages rather than architecture decisions. The roadmap intentionally puts IPAM in Phase 2, while the agreed architectural constraint is that IPAM is part of Core from the outset; this is compatible if the initial foundation owns its data model boundary and the user-facing IPAM features arrive in Phase 2.

## Luna second opinion

Luna supported Go + PostgreSQL, typed shared Resource identity with dedicated detail tables, typed Relations, built-in IPAM, optional Jam, Compose, and keeping discovery separate from management. Additional useful cautions were to capture provenance for discovered values, explicitly model cable endpoints, recheck Plan preconditions at execution, and distinguish desired, observed, and applied state. These are design inputs, not claims that those features exist in this milestone.
