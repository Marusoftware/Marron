# Phase 2 Integration Status

**Reviewed:** 2026-12-02
**Branch:** `codex/phase2-integration`

This document records the integrated implementation and the verification completed on this branch. It is not a claim that every capability in the broader Phase 2 design is production-ready.

## Merged workstreams

| Branch | Integrated changes |
| --- | --- |
| `codex/phase2-network-model` | Shared network schema and API, Interface / Port / Binding, L2Domain / VRF / VLAN, cabling and map graph support |
| `codex/phase2-ipam` | IPv4 / IPv6 Prefix / Address / Assignment APIs, scoped uniqueness and concurrency protection, special address groups, IPAM UI |
| `codex/phase2-adapters-discovery` | Device Adapter registry, Linux Native and Ansible Runner, encrypted Credential Vault, authorized Discovery, Observation / Snapshot / Desired State / Drift / Backup |
| `codex/phase2-operations-map` | Plan / Preview / Approval / Apply / Verify / Rollback, Resource Protections, map groups, integrated Svelte map and Operations UI |

The integrated code is proposed for review in [Marron PR #2](https://github.com/Marusoftware/Marron/pull/2). This PR is not a release approval; it must not be merged without the maintainer's final review.

## Migration order

The Phase 2 migrations are registered in `src/migration/mod.rs` and covered by `src/migration_tests.rs`:

1. `m20261202_000007_create_network_model` — `migrations/0007_network_model.sql`
2. `m20261202_000008_create_ipam` — `migrations/0008_ipam.sql`
3. `m20261202_000009_device_adapters_discovery` — `migrations/0009_device_adapters_discovery.sql`
4. `m20261202_000010_create_operations` — `migrations/0010_operations.sql`
5. `m20261202_000011_create_map_groups` — `migrations/0011_map_groups.sql`
6. `m20261202_000012_phase2_review_fixes` — `migrations/0012_phase2_review_fixes.sql`
7. `m20261202_000013_phase2_hardening` — `migrations/0013_phase2_hardening.sql`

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

- Combined the conflicting migration registries and kept 0007 → 0008 → 0009 → 0010 → 0011 → 0012 → 0013 ordering.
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

## Runtime and security requirements

- The default Core Docker image is minimal Debian, runs as UID 10001, and does not include `iproute2`, `bridge`, or `ansible-playbook`. It does not share the host network namespace. The default Compose deployment is therefore not a host-network management runtime.
- Credential-backed Discovery requires `MARRON_CREDENTIAL_MASTER_KEY` or `MARRON_CREDENTIAL_MASTER_KEY_FILE` with permissions no broader than `0600`. The key is external to PostgreSQL and must be backed up separately.
- Do not grant broad container privileges or host networking solely to make Adapter capabilities appear. A host-level device agent and its trust boundary need separate design and review.
- External SNMP / NETCONF / RESTCONF / gNMI / vendor adapters, Network Model auto-reconciliation, Core HA, Jam P2P, and DHCP / DNS integrations remain future work.

## Current review-fix state — 2026-12-02

The following descriptions supersede earlier integration notes wherever they differ.

| Review area | Current implementation and boundary |
| --- | --- |
| Ansible Resource / Host binding | A Discovery Authorization binds Tenant, Resource, Adapter, static inventory path, unique host alias (`limit`), and `management_address`. The inventory's resolved `ansible_host` (or alias fallback) must equal that address. Operations captures the exact per-Resource authorization target fingerprint in Plan preconditions and the Plan digest, checks it again after Preview and before Apply / Verify / Rollback, and the production bridge compares the live target to the pinned value at every Adapter call. Retargeting requires a new Preview and approval. |
| Ansible Preview / Apply | Arbitrary Playbooks are executable code and Ansible Check Mode is not a side-effect boundary. `plan()` returns `ansible_preview_unavailable`; the Runner does not advertise `config.validate` or `config.apply`. Operations cannot create a successful Ansible Preview or proceed to Apply. This is an intentional unavailable capability, not a completed generic Preview implementation. Read-only Discovery and Verify remain available for a uniquely mapped host. |
| Bridge / Bond relations | API validation and PostgreSQL trigger validation cover both source and target Interface type changes. Existing source Bridges must remain `bridge`, source Bonds must remain `bond`, Bridge members cannot become `bridge` / `tunnel`, and Bond members must remain `physical`. Invalid API writes return Conflict; direct SQL updates are rejected. Migration 0013 has a Down migration restoring the previous trigger function. |
| Discovery scheduler | Each lease has a UUID owner token. Result persistence and scheduler changes lock the authorization row and validate the unexpired timestamp / owner in the same transaction. The PostgreSQL race test has Worker B reclaim the expired lease and persist Observation / Snapshot / Drift; delayed Worker A's success and failure writes and scheduler update are rejected, leaving B's data intact. |
| Operations target pinning | Preview fingerprints each selected Discovery authorization's Tenant / Resource / Adapter / target binding into Plan preconditions and digest. Apply, Verify, and Rollback reject a changed target before a run is created; the production Adapter bridge also checks the live target against the pinned value at every call. PostgreSQL HTTP integration mutates the target before each phase and proves the fake Adapter bridge is not invoked until a fresh Preview / approval is created. |
| Target capabilities and verification | Capability resolution is per target; Operations intersects capabilities across selected Resources. Linux Native remains bound to one Tenant, Resource, and network namespace. Desired State Verify compares fresh state. Credential redaction covers short, overlapping, and Unicode secrets. |
| Network / IPAM model hardening | Migration 0012 contains VRF Domain conversion, nullable patch behavior and special IPAM scope checks. Migration 0013 adds the source Interface trigger and UUID lease-owner schema. |
| Frontend component choice | No component library is adopted. Flowbite Svelte remains removed; the existing Svelte and Tailwind stack with project-owned components is intentional. |

### Latest verification

| Command / test | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo check --offline --all-targets --locked` | Passed |
| `cargo clippy --offline --all-targets --locked -- -D warnings` | Passed |
| `cargo test --offline --all-targets --locked` | 51 passed, 0 failed, 6 ignored (five PostgreSQL integration tests and one privileged network-namespace test are ignored by default) |
| `bash scripts/test-integration.sh` | All five PostgreSQL integration tests passed against a disposable PostgreSQL 18 container: Phase 1 HTTP API, Phase 2 IPAM HTTP API, Phase 2 Operations HTTP API (including retargeted authorization rejection at Apply / Verify / Rollback), Discovery lease-owner race, and migration 0013 Up / Down / re-Up. |
| Ansible focused unit tests | Passed as part of the Rust test suite; verify one mapped host, reject inventory / management-address mismatch and ambiguous inventory, and confirm unavailable Preview invokes neither read probes nor playbook tasks. |
| `pnpm run build` in `frontend/` | Passed with Vite 5.3.1. |
| `git diff --check` | Passed |
| Linux Native network-namespace E2E | Not run. The isolated `unshare --net` attempt returned `Operation not permitted`; no namespace or live device configuration was changed. |
| Browser E2E | Not run. `frontend/package.json` has no browser E2E script and the repository has no configured Playwright / Cypress suite. The production build is not a substitute for browser interaction tests. |
The PostgreSQL tests used only a disposable local container. Adapter unit tests use fake commands and temporary directories. No production database or live network device was modified. Multi-Core behavior is covered by a stale-owner lease race at the database layer, but a sustained multi-Core deployment and live-device Apply / Rollback were not tested. Linux Namespace E2E and Browser E2E remain unverified for the reasons above.
