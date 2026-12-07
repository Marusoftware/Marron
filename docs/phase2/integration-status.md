# Phase 2 Integration Status

**Reviewed:** 2026-12-04
**Implementation baseline:** `main` at the Phase 2 merge commit `a1a62e4976e43a61443d49176ae58d8253744c45` (PR #2, merged 2026-12-03).

This document records the Phase 2 implementation integrated into `main` and the verification actually completed for that implementation. It is a Phase 2 delivery record, not a claim that every capability in the broader architecture is production-ready or that every listed verification was run against a production deployment.

## Related future design: WorkPlan / Maintenance

[The internal WorkPlan / Maintenance design](../design/workplan-maintenance.md) records an accepted future direction; it is not implemented by this Phase 2 integration. The Operations module currently implements Resource Protection and Plan / Preview / Approval / Apply / Verify / Rollback. WorkPlan, Maintenance scheduling and assignee confirmation, Task tracking, source-owned Protection requests, and chat/calendar integration remain future work. The current Protection schema permits only one active protection per Resource, which must be reconciled before overlapping WorkPlans can independently own protection.

## Related future design: IPAM Provider / external synchronization

[The internal IPAM Provider and External Synchronization Design](../design/ipam-provider.md) records the accepted Tenant-level Provider selection, bidirectional synchronization, safe automatic external-change handling, assisted Interface matching, Provider-outage read-only behavior, and cross-Tenant address-space isolation. Provider abstraction, external integrations, synchronization workers, caches, and conflict handling are **not implemented** in the Phase 2 merge baseline.


## Merged workstreams

| Branch | Integrated changes |
| --- | --- |
| `codex/phase2-network-model` | Shared network schema and API, Interface / Port / Binding, L2Domain / VRF / VLAN, cabling and map graph support |
| `codex/phase2-ipam` | IPv4 / IPv6 Prefix / Address / Assignment APIs, scoped uniqueness and concurrency protection, special address groups, IPAM UI |
| `codex/phase2-adapters-discovery` | Device Adapter registry, Linux Native and Ansible Runner, encrypted Credential Vault, authorized Discovery, Observation / Snapshot / Desired State / Drift / Backup |
| `codex/phase2-operations-map` | Plan / Preview / Approval / Apply / Verify / Rollback, Resource Protections, map groups, integrated Svelte map and Operations UI |

The integrated code was reviewed and merged into `main` by [Marron PR #2](https://github.com/Marusoftware/Marron/pull/2) on 2026-12-03. The merge establishes the Phase 2 source baseline; it does not expand the test evidence below or imply production/live-device validation.

## Migration order

The Phase 2 migrations are registered in `src/migration/mod.rs` and covered by `src/migration_tests.rs`:

1. `m20261202_000007_create_network_model` — `migrations/0007_network_model.sql`
2. `m20261202_000008_create_ipam` — `migrations/0008_ipam.sql`
3. `m20261202_000009_device_adapters_discovery` — `migrations/0009_device_adapters_discovery.sql`
4. `m20261202_000010_create_operations` — `migrations/0010_operations.sql`
5. `m20261202_000011_create_map_groups` — `migrations/0011_map_groups.sql`
6. `m20261202_000012_phase2_review_fixes` — `migrations/0012_phase2_review_fixes.sql`
7. `m20261202_000013_phase2_hardening` — `migrations/0013_phase2_hardening.sql`
8. `m20261203_000014_phase2_p1` — `migrations/0014_phase2_p1.sql`
9. `m20261203_000015_physical_port_faces` — `migrations/0015_physical_port_faces.sql`

IPAM depends on the Network Model tables and the `network_tenant_write_lock(uuid)` function. Its omission from the IPAM branch's migration registry was corrected during integration. No duplicate tables for the same Phase 2 responsibility were found.

## API inventory

All API paths below are under `/api/v1`.

| Area | Routes |
| --- | --- |
| Network Model | `/interfaces`, `/interfaces/{id}/port-binding`, `/ports`, `/interface-relations`, `/vrfs`, `/l2-domains`, `/l2-domains/{id}/vlans`, `/vlans`, `/interface-l2-domain-memberships`, `/bridge-vlan-memberships`, `/cables`, `/connections` |
| IPAM | `/ipam/prefixes`, `/ipam/addresses`, `/ipam/assignments`, `/ipam/prefixes/{id}/usage`, `/ipam/search`, `/ipam/vrrp-groups`, `/ipam/anycast-groups`, `/ipam/multicast-groups` and their membership routes |
| Adapter / Discovery | `/adapters`, `/adapters/{id}/capabilities`, `/device-credentials`, `/discovery/authorizations`, `/discovery/authorizations/{id}/run`, `/resources/{id}/observations`, `/resources/{id}/snapshots`, `/resources/{id}/desired-state`, `/resources/{id}/drift`, `/drift/{id}/decision`, `/resources/{id}/adapters/{adapter}/plan|verify|backup`, `/resources/{id}/config-backups` |
| Operations | `/operations/plans`, `/operations/plans/{id}/preview|approvals|apply|verify|rollback`, `/operations/protections` |
| Map Groups | `/map-views/{id}/groups`, `/map-groups/{id}`, `/map-groups/{id}/members` |

The Core endpoints use bearer authentication and tenant / Resource-scoped Policy actions. IPAM endpoints have their own bearer and IPAM policy checks. Unsupported adapter capabilities are rejected by the Adapter layer.

## Integration corrections

- Combined the conflicting migration registries and kept 0007 → 0008 → 0009 → 0010 → 0011 → 0012 → 0013 → 0014 → 0015 ordering.
- Combined network, Adapter, credential-vault, and Operations state in `AppState` and preserved both router modules.
- Removed a duplicate `async-trait` dependency key introduced by merging the Adapter branch.
- Added `src/operations/adapter_bridge.rs` as the production `OperationsAdapterBridge`. It validates optional Discovery grants, resolves credentials at point of use, redacts results, persists the full Backup set atomically, and stops later Apply / Rollback steps after a failure.
- Added the execution principal to `AdapterExecutionRequest` so Backup records can be attributed correctly.
- Allowed a successfully verified Plan to enter Rollback while its original Plan digest and complete pre-change backups remain valid.
- Added a PostgreSQL-backed Operations HTTP integration test covering Plan creation, Preview, separate-principal approval, Apply, Verify, Rollback after Verify, response redaction, and Plan listing. The test uses a fake Adapter bridge and does not change a live device.
- Corrected Rust lint findings without suppressing failed tests.

## Implemented with restrictions

- Linux Native reads Interfaces, Addresses, Routes, and VLANs through `iproute2` / `bridge`. Runtime changes are limited to MTU and Link State. Apply / Rollback are exposed only when `CAP_NET_ADMIN` is available and network-manager state is confirmed unmanaged.
- Ansible Runner supports read-only Discovery / state collection and Verify only. Arbitrary Playbooks have no trustworthy dry-run boundary, so `plan()` returns `ansible_preview_unavailable`; `config.validate` and `config.apply` are not advertised. Operations cannot mark an Ansible Plan previewed or proceed to Apply. Backup and Rollback are also unavailable.
- Operations plans are conservatively marked high risk (critical for a management-link shutdown) and require a separate approver. The bridge passes approval to an Adapter only after the Operations layer has validated the current digest and approval.
- Discovery uses per-Resource authorization and bounded polling. PostgreSQL Lease / Claim supports multi-Core scheduling, with unique lease-owner UUIDs and transactional row-lock ownership checks fencing both successful and failed results before any observation, snapshot, drift, or scheduler state is persisted. Push subscriptions are not implemented.
- Map modes are overview, physical wiring, network, rack, Resource, and VLAN / L2Domain. Frontend has responsive breakpoints but no automated browser E2E suite.

## Physical Port View and front / rear topology — 2026-12-03

- The Port View now builds an explicit graph of Port nodes grouped by Resource, with external Cable-backed Connection edges and visually distinct internal PortLink edges. It supports tracing multi-hop paths through patch-panel front / rear pairs in either direction.
- Migration 0015 adds the dedicated `ports.face` field, preserving `position` for free-form physical placement. Existing `front` / `rear` / `back` values in `position` are migrated to `face`.
- PortLinks must connect a `front` Port to a `rear` Port on the same Resource. PostgreSQL triggers enforce this on writes and prevent changing a linked Port's Resource or face in a way that invalidates the link. The API performs the same validation; the database remains the integrity boundary.
- Migration 0015 intentionally fails if existing PortLinks do not satisfy the new same-Resource and front-to-rear rules. Operators must correct such data before upgrading; the migration does not silently rewrite ambiguous topology.
- The migration has a Down migration. Frontend graph construction and route tracing have focused unit tests; browser-level visual / interaction verification remains unrun as noted below.

## Runtime and security requirements

- The default Core Docker image is minimal Debian, runs as UID 10001, and does not include `iproute2`, `bridge`, or `ansible-playbook`. It does not share the host network namespace. The default Compose deployment is therefore not a host-network management runtime.
- Credential-backed Discovery requires `MARRON_CREDENTIAL_MASTER_KEY` or `MARRON_CREDENTIAL_MASTER_KEY_FILE` with permissions no broader than `0600`. The key is external to PostgreSQL and must be backed up separately.
- Do not grant broad container privileges or host networking solely to make Adapter capabilities appear. A host-level device agent and its trust boundary need separate design and review.
- External SNMP / NETCONF / RESTCONF / gNMI / vendor adapters, Network Model auto-reconciliation, Core HA, Jam P2P, and DHCP / DNS integrations remain future work.

## Current review-fix state — 2026-12-02

The following descriptions supersede earlier integration notes wherever they differ.

| Review area | Current implementation and boundary |
| --- | --- |
| Ansible Resource / Host binding | A Discovery Authorization binds Tenant, Resource, Adapter, static inventory path, unique host alias (`limit`), and `management_address`. That must be a unicast IPAM address assigned to exactly one Interface on the Resource and to no other Resource across L2Domains / VRFs; exactly one Inventory alias may resolve to it. Discovery and every Operations phase recheck the binding. The inventory's resolved `ansible_host` (or alias fallback) must equal that address. Operations captures the exact per-Resource authorization target fingerprint in Plan preconditions and the Plan digest, checks it again after Preview and before Apply / Verify / Rollback, and the production bridge compares the live target to the pinned value at every Adapter call. Retargeting requires a new Preview and approval. |
| Ansible Preview / Apply | Arbitrary Playbooks are executable code and Ansible Check Mode is not a side-effect boundary. `plan()` returns `ansible_preview_unavailable`; the Runner does not advertise `config.validate` or `config.apply`. Operations cannot create a successful Ansible Preview or proceed to Apply. This is an intentional unavailable capability, not a completed generic Preview implementation. Read-only Discovery and Verify remain available for a uniquely mapped host. |
| Bridge / Bond relations | API validation and PostgreSQL trigger validation cover both source and target Interface type changes. Existing source Bridges must remain `bridge`, source Bonds must remain `bond`, Bridge members cannot become `bridge` / `tunnel`, and Bond members must remain `physical`. Invalid API writes return Conflict; direct SQL updates are rejected. Migration 0013 has a Down migration restoring the previous trigger function. |
| Discovery scheduler | Each lease has a UUID owner token. Result persistence and scheduler changes lock the authorization row and validate the unexpired timestamp / owner in the same transaction. The PostgreSQL race test has Worker B reclaim the expired lease and persist Observation / Snapshot / Drift; delayed Worker A's success and failure writes and scheduler update are rejected, leaving B's data intact. |
| Operations target pinning | Preview fingerprints each selected Discovery authorization's Tenant / Resource / Adapter / target binding into Plan preconditions and digest. Apply, Verify, and Rollback reject a changed target before a run is created; the production Adapter bridge also checks the live target against the pinned value at every call. PostgreSQL HTTP integration mutates the target before each phase and proves the fake Adapter bridge is not invoked until a fresh Preview / approval is created. |
| Target capabilities and verification | Capability resolution is per target; Operations intersects capabilities across selected Resources. Linux Native remains bound to one Tenant, Resource, and network namespace. Desired State Verify compares fresh state. Credential redaction covers short, overlapping, and Unicode secrets. |
| Network / IPAM model hardening | Migration 0012 contains VRF Domain conversion, nullable patch behavior and special IPAM scope checks. Migration 0013 adds the source Interface trigger and UUID lease-owner schema. |
| Frontend component choice | No component library is adopted. Flowbite Svelte remains removed; the existing Svelte and Tailwind stack with project-owned components is intentional. |

### Phase 2 verification — 2026-12-03

| Command / test | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed on the current review worktree. |
| `cargo check --offline --all-targets --locked` | Passed on the current review worktree. |
| `cargo clippy --offline --all-targets --locked -- -D warnings` | Passed on the current review worktree. |
| `cargo test --offline --locked` | 53 passed, 0 failed, 8 ignored (PostgreSQL integration tests and one privileged Linux network-namespace test are ignored by default). |
| `bash scripts/test-integration.sh` | All eight PostgreSQL 18 integration test suites passed against one disposable container: Phase 1 HTTP API, Phase 2 IPAM HTTP API, Phase 2 Operations HTTP API, Phase 2 P1 Rack / Port / MapGroup HTTP API, Discovery lease-owner race, and migration 0013, 0014, and 0015 Up / Down / re-Up. |
| Ansible focused unit tests | Passed as part of the Rust suite: unique host binding, inventory/address mismatch and ambiguity rejection, and Preview unavailable without running a state probe or Playbook task. |
| `pnpm build` (from `frontend/`) | Passed; Vite produced the production bundle. |
| `git diff --check` | Passed before commit. |
| Linux Native network-namespace E2E | Not run. The required `unshare --net` invocation returned `Operation not permitted`; no namespace or live device configuration was changed. |
| Browser E2E | Not run. No browser E2E script or configured Playwright / Cypress suite is available in this runtime. The frontend production build passed, but interactive rendering was not inspected in a browser. |
| CI | Checks for the current PR HEAD have not been independently verified. Local results do not imply CI success. |

The PostgreSQL tests used only a disposable local PostgreSQL 18 container. Adapter unit tests use fake commands and temporary directories. Operations integration uses a fake Adapter bridge and does not change a live device. No production database or live network device was modified. The stale-owner lease race is covered at the database layer, but a sustained multi-Core deployment and live-device Apply / Rollback remain unverified. Linux Namespace E2E and Browser E2E remain unverified for the reasons above.

## Future Core HA and Jam P2P design

The accepted architectural direction and unresolved design questions for Core HA, PostgreSQL placement/replication, DB-backed coordination, and mixed Host/Dedicated Jam P2P are recorded in [Core High Availability, Database Coordination, and Marron Jam P2P](../design/core-ha-and-jam-p2p.md).

This is future architecture, not a Phase 2 implementation claim. The Phase 2 merge baseline has Discovery Authorization lease-owner fencing and Operations Resource execution locks, but not a shared generation/fencing service or a sustained multi-Core runtime. Jam remains optional and observer-only; Jam P2P, relay, local offline journal, and Limited Autonomous operations are not implemented.

## Plugin System status

The general Plugin System is **not implemented** in the Phase 2 merge baseline. The process-local Device `AdapterRegistry` and `DeviceAdapter` trait are implemented and can inform a future Discovery Adapter Extension Point, but they do not provide Plugin installation, lifecycle, OCI execution, Tenant activation, or Plugin-specific Permission isolation. Built-in IPAM is implemented; a replaceable IPAM Provider interface and external bidirectional synchronization are not. See [Plugin System Design](../plugin-system.md) and [IPAM Provider Design](../design/ipam-provider.md) for accepted decisions, implementation status, proposals, and open questions.

## Phase 3.1 Job / Worker / Event Foundation

**Branch:** `codex/phase3-job-worker-foundation` (follow-on Phase 3.1 work; merged PR #6)

**Status:** Phase 3.1 execution foundation plus retry-safety / Indeterminate hardening is merged by PR #6. This follow-on work does not change the Phase 2 completion claim above.

The follow-on Phase 3.1 branch adds PostgreSQL-backed tenant-scoped `jobs`, `job_attempts`, and `event_outbox` (migration 0016), then migration 0017 adds explicit per-kind retry safety (`idempotent`, `reconcilable`, `non_replayable`), the durable external-operation start marker, `retry_waiting` / `indeterminate`, immutable resolution history, and consumer receipts. Workers use `SKIP LOCKED`, owner UUID + monotonic Generation fencing, capped backoff, cooperative cancellation, and fenced outbox acknowledgement/retry. Job state changes and their lifecycle events are appended to the outbox in the same transaction.

The existing Phase 2 Discovery Authorization lease remains deliberately unchanged: its UUID owner check and transaction boundary covering Observation / Snapshot / Drift / scheduler writes are preserved. Operations Resource locks and target pinning also remain unchanged. The common cross-subsystem lease migration is a later step and must retain the current stale-owner race guarantees.

This is an execution substrate, not a general automation catalog. Phase 3.2-A WorkPlan, Phase 3.2-B Protection ownership, and Phase 3.2-C Maintenance are merged. Phase 3.2-D adds the Task Job adapter on `codex/phase3-2-d-workplan-job`; Phase 3.2-D.1 registers `resource.state.collect` as the first production read-only Handler through the Operations Adapter Bridge. Other unregistered Task kinds remain fail-closed. An uncertain external result enters `indeterminate` and requires explicit reconciliation; database fencing cannot cancel an external operation already accepted by a device, and external side effects are not exactly-once.

### Phase 3.2-D WorkPlan Job integration — implementation record

The Task-to-Job integration and first production Handler are implemented on `codex/phase3-2-d-workplan-job` after PR #11. Migration `0021` adds immutable Task execution links and Resource-scoped Job leases. The WorkPlan API supports Job enqueue / explicit retry / cancellation / Indeterminate resolution and Job Attempt history. Job lifecycle events are projected from the Outbox to the latest Task execution with a durable consumer receipt. Core starts the Job Worker and projection worker with graceful shutdown and registers `resource.state.collect` in the same Job registry used for enqueue validation.

Resource-targeted handlers must establish the external-effect marker with the Resource-scoped Job context method, which rechecks Tenant, requester Policy, Task / WorkPlan lifecycle, Maintenance-aware Effective Protection, Operations locks and Job Lease fencing in one transaction. Operations, Maintenance and manual Protection paths observe active Job Resource leases. Indeterminate outcomes retain those leases pending reconciliation.

The `resource.state.collect` Handler supports one Resource and uses read-only Adapter state collection. Mutating Jobs, multi-Resource handlers, long-running command protocols, approvals, and Plugin Handler discovery remain deferred. All other unregistered Task kinds fail closed. PostgreSQL integration tests cover duplicate enqueue, pre-effect failure, explicit retry, Resource-scoped execution, Outbox projection and lock release, plus the new Handler's success, Evidence, Policy denial, and Task / Audit projection; they require `MARRON_TEST_DATABASE_URL` and are ignored by default.

See [Phase 3.1 Job / Worker / Event Foundation](../design/phase3-execution-foundation.md) for Accepted / Proposed / Open decisions, per-kind replay safety, the external-effect boundary, Indeterminate resolution, and future handler contracts. The Phase 3.1 verification results are recorded below; earlier Phase 2 results above are not evidence for Phase 3.1.

### Phase 3.1 verification — 2026-12-04

| Command / test | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed. |
| `cargo check --all-targets --locked` | Passed. |
| `cargo clippy --all-targets --locked -- -D warnings` | Passed with no warnings. |
| `cargo test --locked` | 58 passed, 0 failed, 11 ignored (PostgreSQL integration tests and the privileged Linux network-namespace test are ignored by default). |
| `bash -n scripts/test-integration.sh` | Passed. |
| `bash scripts/test-integration.sh` | All 10 PostgreSQL 18 integration suites passed against a fresh disposable PostgreSQL 18 container. Coverage includes Phase 1 / Phase 2 API regressions, Discovery lease-owner fencing, migrations 0016 / 0017 Up / Down / re-Up plus legacy uncertain-retry quarantine, Phase 2 migration rollbacks, Job retry-safety / Indeterminate / resolution / idempotency / fencing / cancellation / Outbox deduplication. |

The PostgreSQL integration script used only its disposable local PostgreSQL 18 container and did not use the project's Compose volume or an existing Marron database. These tests validate database-level Job lease takeover and stale completion rejection; they do not constitute a sustained multi-Core deployment test or a live-device execution test. No production domain Job handlers or public Job HTTP routes are enabled by this foundation.
