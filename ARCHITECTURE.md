# Architecture decisions

## ADR 0001: Core foundation stack

- Status: Accepted for the initial implementation
- Date: 2026-12-01

### Context

Marron is an infrastructure management system with a unified Resource / Relation model, built-in IPAM, optional Jam agents, safe change workflows, and multiple map views. The architecture documentation specifies a modular monolith first and does not prescribe a programming language or database.

### Decision

- Implement the Core as a Rust modular monolith backed by PostgreSQL.
- Use stable Rust 2024 edition, with the repository toolchain pinned by the container image and Cargo lockfile.
- Use Tokio for async execution, Axum for HTTP, and SeaORM with PostgreSQL. Keep schema migrations explicit and versioned.
- Expose a versioned JSON REST API. Keep OpenAPI as the contract to add as the resource surface grows.
- Use SeaORM for PostgreSQL entity persistence. Keep schema evolution explicit in versioned SQL migrations run by SeaORM's migration runner. Avoid additional distributed infrastructure in the foundation.
- Keep the initial core migration replay-safe so development databases created by the previous foundation can move to SeaORM's migration history without dropping Resources.
- Keep domain modules inside one deployable process with Rust module boundaries. HTTP handlers call domain/application functions; SeaORM access stays behind those modules.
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
- SQL migrations remain visible and reviewable, while SeaORM entities and Rust types provide a consistent persistence model.
- A single process simplifies local setup and transactional domain operations. Process separation remains a later evidence-based decision.

### Alternatives considered

- Go: remains viable for network and agent workloads; Rust was selected for explicit domain types, memory safety, and a single deployable Core binary.
- SQLite-first: simpler to run, but it would create a second production behavior surface before the IPAM and concurrency requirements are understood.
- SQLx-only persistence: replaced at the user's request for an ORM. SQL remains explicit in versioned migration files.
- Microservices: rejected because the current architecture calls for a modular monolith and has no demonstrated independent scaling boundary.

## ADR 0002: Initial Resource and Relation persistence

- Status: Accepted for the first vertical slice
- Date: 2026-12-01

Resources have a stable UUID, tenant scope, kind, name, lifecycle, and timestamps. Relations will have their own typed records with source and target Resource IDs, tenant scope, and relation kind. Type-specific Resource attributes belong in dedicated tables; arbitrary JSON blobs are not the universal schema.

The first migration creates the shared Resource registry. The follow-up migration adds typed Relation records with same-tenant foreign keys, explicit physical/logical scope, and duplicate/self-link constraints. Relation kinds remain extensible text values; detailed cable endpoints and specialized resource tables will be added with their first concrete use cases.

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

The local `Marron-docs` checkout's `docs/marron-architecture-2026-11` branch defines the source architecture: modular monolith, optional Jam, unified Resource / Relation, built-in IPAM, combined physical/logical maps, and Plan / Preview / Apply / Verify. The roadmap places user-facing IPAM work in Phase 2; this can coexist with IPAM being a Core module from the outset.

The implementation repository's previous README described Marron as an IDE with OAuth/build/publishing features, which conflicted with the current architecture. It has been replaced with the infrastructure-management description. The docs branch has English `policy.md` and `contribution.md` pages without Japanese counterparts; these are community/policy pages rather than architecture decisions.

## Luna second opinion

Luna supported a typed shared Resource identity with dedicated detail tables, typed Relations, built-in IPAM, optional Jam, Compose, and keeping discovery separate from management. Additional useful cautions were to capture provenance for discovered values, explicitly model cable endpoints, recheck Plan preconditions at execution, and distinguish desired, observed, and applied state. These are design inputs, not claims that those features exist in this milestone. Rust was selected after the initial Go foundation based on the user's preference.
