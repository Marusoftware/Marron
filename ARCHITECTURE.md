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

The first vertical slice established Resource create/list persistence through PostgreSQL, configuration, structured logging, startup/shutdown, migrations, liveness/readiness endpoints, and containerized development. Subsequent Phase 1 work now adds tenant-scoped Resource/Relation CRUD, protected map APIs, local authentication and policy evaluation, audit history, Discovery ingestion, and optional observer-only Jam lifecycle. It still does not claim to implement full IPAM workflows or Plan/Apply.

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

IP addresses, prefixes, pools, and allocation state belong to the built-in IPAM module and relate to the network inventory through explicit assignments. VLAN records belong to the network inventory and can be mapped into L2Domains. PostgreSQL `inet`/`cidr` types are the leading storage choice. Address-space overlap and allocation invariants require dedicated design before the IPAM implementation.

## ADR 0003: Phase 1 completion scope and security baseline

- Status: Accepted for Phase 1 implementation
- Date: 2026-12-01

Phase 1 follows the local Marron-docs roadmap: standalone Core, optional Jam enrollment, Resource / Relation, Discovery with basic Observed State, basic infrastructure-map views, authentication / policy / audit, and tested backup / restore. The implementation now includes:

- Tenant-scoped Resource and Relation create/read/update/delete APIs.
- Authenticated Map / View / layout / bounded graph APIs using the shared Resource and Relation registry.
- Local username/password login with Argon2id hashes, opaque SHA-256-indexed bearer tokens, 12-hour expiry, logout revocation, disabled-user handling, one-time bootstrap, and a break-glass system administrator.
- User create/list/disable/password-reset API. The break-glass administrator cannot be disabled through the API; disabling a user or changing their password revokes all active sessions.
- Default-deny, tenant/principal/action/resource-scoped policy evaluation. Explicit deny takes precedence over allow and over the system-administrator bypass. Ordinary users receive no grants automatically.
- Append-only audit records for state-changing user, policy, resource, relation, map, Discovery-source, and Jam administration operations. The database rejects audit UPDATE, DELETE, and TRUNCATE.
- Read-only Discovery source and observation ingestion, immutable Observed State history, freshness and provenance, candidate browsing, and explicit candidate registration into managed Resources.
- Optional Jam enrollment using one-time, expiring tokens whose SHA-256 digests alone are stored. Jam has a distinct observer-only principal, scoped heartbeat/capability endpoints, token and agent revocation, and no managed-resource mutation permissions.
- A per-process login attempt throttle of five attempts per normalized username per 15 minutes. It is not distributed; a public multi-replica deployment must also rate-limit at the trusted ingress.

Migrations 0003 through 0006 add maps, security, Discovery/Jam, and compatibility-safe account/audit hardening. Migration 0006 is deliberately additive: it adds `local_users.disabled_at` and removes the audit-event-to-live-Resource foreign key without editing the already registered 0004 migration.

The initial tenant remains the seeded `default` tenant. Backup and restore scripts are implemented with safe target handling and isolated test fixtures, but live backup/restore verification has not yet run in a PostgreSQL-capable environment.

The first human authentication method is local username/password with Argon2id password hashes and revocable opaque bearer sessions. Bootstrap credentials are supplied out of band and are never assigned a default password. OIDC, passkeys, and OTP remain future authentication providers. Authorization uses default-deny policy grants scoped to a tenant or Resource; an explicit deny overrides any matching allow. The bootstrap administrator is a single break-glass principal, not a family of fixed operational roles. Login throttling is currently process-local and must be supplemented by ingress-level rate limits when horizontally scaled.

Jam remains optional and is represented as a separate non-human principal. Initial Jam scope is observer-only: one-time enrollment, pending-token and agent revocation, heartbeat, and capability reporting. Jam credentials cannot authorize human administrative APIs or perform infrastructure changes. The current agent may submit read-only Discovery observations but cannot register candidates or alter managed Resources / Relations.

Discovery is read-only. Observed facts retain their source, receive/observation times, freshness, and payload version; failed or missing observations never delete or rewrite Resource identity or Relations. High-frequency metrics are excluded. Discovery candidates require explicit registration into the managed Resource registry.

Basic maps are persisted views over shared Resources and Relations, with per-view layout kept separate from Resource data. Map edges are derived from Relations. Detailed rack elevations, IPAM allocation workflows, Desired State, Plan / Preview / Apply / Verify, approvals, work tickets, and physical changes are Phase 2 or later.

Backup and restore use PostgreSQL logical dumps including schema and migration history. A restore must target a new, empty database and be verified by comparing application-visible data and performing a post-restore write. The recovery-check script has been executed successfully against an isolated PostgreSQL 18 container; repeat the check against the actual deployment database and storage before treating production recovery as validated. HA and multi-instance migration coordination are not part of Phase 1.

## WorkPlan, Maintenance, and Protection design

The accepted WorkPlan domain direction and the Phase 3.2 design specification are recorded in [WorkPlan and Maintenance Design](docs/design/workplan-maintenance.md) and [Phase 3.2 — WorkPlan, Maintenance, and Protection Design](docs/design/phase3-workplan-maintenance.md). These are design records; **WorkPlan, Task, Maintenance, Protection Request ownership/aggregation, and their APIs are not implemented on `main`**.

The Phase 2 Operations implementation on `main` provides Plan / Preview / Approval / Apply / Verify / Rollback, Resource execution locks, and Resource Protection. The current `resource_protections` schema permits at most one active Protection row per Resource. Phase 3.2 proposes independently owned Protection Requests and an Effective Protection aggregate so multiple WorkPlans can protect one Resource safely. The proposed schema uses one typed Owner Registry row per Request (1:1), a unique Request FK, a deferred no-orphan invariant, discriminator / typed-FK CHECK constraints, and same-Tenant composite FKs. A WorkPlan protecting multiple Resources therefore has multiple Owner Registry rows. This remains design-only and requires a reviewed migration and compatibility rollout.

The proposed transaction protocol serializes Protection and Operations through the same Resource row lock, with deterministic UUID ordering, explicit cross-domain lock order, and one Effective Protection evaluator used by read surfaces and the final Apply decision. The Phase 2 code review confirmed the actual safety boundary: Apply / Verify / Rollback lock the Operation Plan, lock Resource rows in sorted UUID order, re-read Protection in a fresh statement, and create the Run plus persisted Resource locks in the same transaction before the Adapter call. Plan creation and Preview Protection checks are preflight only. Protection creation locks the Resource before checking active Operation locks. The Phase 2 legacy release path does not yet take the Resource row lock; Phase 3.2-B must address this before switching Protection authority. The design distinguishes short PostgreSQL row locks, persisted Operations Resource locks, and Job Lease fencing; they are not interchangeable.

The Phase 3.2-A implementation contract is defined separately in the detailed design: Resource-only typed Work Targets; append-only Task Attempts and Evidence references; explicit reopen and Indeterminate resolution; distinct Optional skip, Required skip approval, and Completion Exception records; Task-derived and Manual progress remain separate; and Automated Tasks are non-executable until the Job and Protection boundary is available. The reciprocal Protection Owner Registry / Request schema, legacy migration, and compatibility barrier are assigned to 3.2-B; Maintenance and handover implementation is assigned to 3.2-C. All of these remain Proposed design details in this design-only PR. No Phase 3.2 implementation is claimed on `main`.

Phase 3.2 can establish WorkPlan, Manual Task, Resource-target, Maintenance, progress, and conflict design independently of the Job foundation. Automated Task execution depends on [PR #6 — Phase 3.1 Job / Worker / Event Foundation](https://github.com/Marusoftware/Marron/pull/6), which is currently Draft and unmerged. Its Job implementation and detailed design are on that PR branch and are not part of `main`. PR #6 does not itself provide WorkPlan handlers or the atomic Job / Effective Protection boundary required before mutation-capable automated Tasks can run.

## IPAM Provider and external synchronization design

The [internal IPAM Provider and External Synchronization Design](docs/design/ipam-provider.md) records the accepted future direction for Tenant-level Provider selection, shared Provider Instances with Tenant-scoped external data boundaries, bidirectional synchronization, safe automatic reconciliation, assisted Interface matching, read-only behavior during Provider outages, and duplicate address space across independent Tenants. The Provider trait, registry, external adapters, synchronization engine, cache, conflict records, and related migrations are **not implemented** in this branch. The document distinguishes Accepted policies from Proposed contracts and Draft questions.

## Unresolved design questions

- Exact Resource kind registry, lifecycle transitions, and tenant bootstrap model.
- Additional Relation cardinality and endpoint rules beyond the initial network edge constraints.
- Intra-Tenant prefix-overlap rules and atomic allocation transaction strategy; cross-Tenant address-space reuse is accepted in `docs/design/ipam-provider.md`.
- Exact IPAM Provider contract, external scope mapping, synchronization/conflict semantics, and Tenant provisioning lifecycle (see `docs/design/ipam-provider.md`).
- Tenant creation/provisioning lifecycle; the current bootstrap and API operate on the seeded `default` tenant.
- Durable/distributed login rate limiting; the current Core throttle is process-local and should be combined with ingress protection.
- Tenant isolation guarantees and backup encryption/key custody.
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

## ADR 0005: Phase 3.1 durable Jobs, Worker fencing, and event outbox

- Status: Implemented as an initial foundation on `codex/phase3-job-worker-foundation`
- Date: 2026-12-04

### Decision

- Add PostgreSQL-backed tenant-scoped `jobs`, `job_attempts`, and `event_outbox` tables. Job kinds are handled by explicitly registered in-process handlers; payloads do not encode arbitrary executable instructions.
- Claim Jobs with PostgreSQL row locking / `SKIP LOCKED`. PostgreSQL time is authoritative. Each claim receives an opaque owner UUID and a monotonically increasing per-Job generation; owner, generation, and unexpired lease must match for heartbeat and completion writes.
- Keep each claim as an Attempt history record. Lease takeover closes the prior attempt as `lease_lost`; terminal Job and completed Attempt states cannot be reopened.
- Support idempotent tenant-scoped enqueue, bounded retry attempts, capped exponential backoff, and cooperative cancellation. Running cancellation is a signal, not a guarantee that an external side effect can be undone.
- Persist outbox envelopes transactionally with their domain change. Outbox event keys and immutable payloads are tenant-scoped; dispatch leases are owner/generation fenced. Delivery is at-least-once, so consumers must deduplicate.
- Keep Discovery Authorization's existing UUID `lease_owner` checks and transaction that writes Observation / Snapshot / Drift / scheduler state unchanged in this milestone. Keep Operations Resource locks and target pinning unchanged as well.

### Consequences and boundaries

Migration 0016 and the `src/jobs.rs` module establish reusable database and Worker primitives, not a completed distributed execution platform. The current foundation does not register production domain handlers at startup, expose a public Job API, implement a common lease service across Discovery / Operations, or validate sustained multi-Core behavior. Stale database completions are fenced, but a database token cannot cancel a command already accepted by an external device; uncertain external effects require verification and must not be blindly retried.

WorkPlan / Task / Maintenance / Protection, Reconciliation, IPAM Provider, Plugin Runtime, Core HA, Jam P2P, and an external broker remain outside this ADR's implementation scope. Accepted policies and proposed follow-up work are detailed in [the Phase 3.1 execution foundation design](docs/design/phase3-execution-foundation.md).

## Luna second opinion

Luna supported a typed shared Resource identity with dedicated detail tables, typed Relations, built-in IPAM, optional Jam, Compose, and keeping discovery separate from management. Additional useful cautions were to capture provenance for discovered values, explicitly model cable endpoints, recheck Plan preconditions at execution, and distinguish desired, observed, and applied state. These are design inputs, not claims that those features exist in this milestone. Rust was selected after the initial Go foundation based on the user's preference.

## Future architecture: Core HA and Jam P2P

The accepted-but-not-yet-implemented direction for multi-Core operation, PostgreSQL-backed distributed coordination, database HA, and hybrid Jam deployment/P2P is documented in [Core High Availability, Database Coordination, and Marron Jam P2P](docs/design/core-ha-and-jam-p2p.md).

That document explicitly separates accepted design decisions from proposals, open questions, and the current Phase 2 implementation. In particular, current Discovery lease ownership and Operations resource locks are not yet a shared fencing system; current Jam remains optional and observer-only. Do not interpret the future architecture as implemented functionality.

## Plugin System design

Plugin architecture decisions and implementation boundaries are recorded in [docs/plugin-system.md](docs/plugin-system.md). That document distinguishes accepted direction from proposed runtime details and records branch-scoped implementation status. The current Device Adapter Registry is not itself a general Plugin Manager.
