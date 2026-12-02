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

- Combined the conflicting migration registries and kept 0007 → 0008 → 0009 → 0010 → 0011 ordering.
- Combined network, Adapter, credential-vault, and Operations state in `AppState` and preserved both router modules.
- Removed a duplicate `async-trait` dependency key introduced by merging the Adapter branch.
- Added `src/operations/adapter_bridge.rs` as the production `OperationsAdapterBridge`. It validates optional Discovery grants, resolves credentials at point of use, redacts results, persists the full Backup set atomically, and stops later Apply / Rollback steps after a failure.
- Added the execution principal to `AdapterExecutionRequest` so Backup records can be attributed correctly.
- Allowed a successfully verified Plan to enter Rollback while its original Plan digest and complete pre-change backups remain valid.
- Added a PostgreSQL-backed Operations HTTP integration test covering Plan creation, Preview, separate-principal approval, Apply, Verify, Rollback after Verify, response redaction, and Plan listing. The test uses a fake Adapter bridge and does not change a live device.
- Corrected Rust lint findings without suppressing failed tests.

## Implemented with restrictions

- Linux Native reads Interfaces, Addresses, Routes, and VLANs through `iproute2` / `bridge`. Runtime changes are limited to MTU and Link State. Apply / Rollback are exposed only when `CAP_NET_ADMIN` is available and network-manager state is confirmed unmanaged.
- Ansible Runner supports Check Mode / Diff, Apply, Verify, and output redaction. It does not provide `state.read`, `config.backup`, or `config.rollback`, so it cannot complete the current Operations Plan lifecycle.
- Operations plans are conservatively marked high risk (critical for a management-link shutdown) and require a separate approver. The bridge passes approval to an Adapter only after the Operations layer has validated the current digest and approval.
- Discovery uses per-Resource authorization and bounded polling. The scheduler is process-local; a database Lease / Claim for multi-Core scheduling and push subscriptions are not implemented.
- Map modes are overview, physical wiring, network, rack, Resource, and VLAN / L2Domain. Frontend has responsive breakpoints but no automated browser E2E suite.

## Runtime and security requirements

- The default Core Docker image is minimal Debian, runs as UID 10001, and does not include `iproute2`, `bridge`, or `ansible-playbook`. It does not share the host network namespace. The default Compose deployment is therefore not a host-network management runtime.
- Credential-backed Discovery requires `MARRON_CREDENTIAL_MASTER_KEY` or `MARRON_CREDENTIAL_MASTER_KEY_FILE` with permissions no broader than `0600`. The key is external to PostgreSQL and must be backed up separately.
- Do not grant broad container privileges or host networking solely to make Adapter capabilities appear. A host-level device agent and its trust boundary need separate design and review.
- External SNMP / NETCONF / RESTCONF / gNMI / vendor adapters, Network Model auto-reconciliation, Core HA, Jam P2P, and DHCP / DNS integrations remain future work.

## Verification

| Command / Test | Result |
| --- | --- |
| `cargo fmt --check` | Passed |
| `cargo check --all-targets --locked` | Passed |
| `cargo clippy --all-targets --locked -- -D warnings` | Passed |
| `cargo test --locked` | 39 passed, 0 failed, 3 PostgreSQL tests ignored by default |
| `phase1_http_api_integration` | Passed on a disposable PostgreSQL 18 database |
| `phase2_ipam_http_api_integration` | Passed on the disposable PostgreSQL 18 server, including concurrent duplicate allocation |
| `phase2_operations_http_api_integration` | Passed on the same disposable PostgreSQL 18 server; covers Plan / Preview / separate approval / Apply / Verify / Rollback and confirms raw backup payloads are not returned |
| `npm run build` in `frontend/` | Passed |
| Linux Native network-namespace round trip | Passed inside a disposable Docker network namespace with `CAP_NET_ADMIN`; creates a dummy interface, applies an MTU change, verifies it, rolls it back, and confirms the original MTU and link state are restored |
| `scripts/postgres-backup-restore-check.sh` | Passed on a disposable PostgreSQL 18 server |

No live device settings were changed. Adapter unit tests use fake commands in temporary directories, the Linux Native round trip uses only a disposable dummy interface in an isolated network namespace, and the Operations HTTP integration uses a fake Adapter bridge. Browser E2E, multi-Core scheduler behavior, and live-device Apply / Rollback remain unverified.

## PR #2 review correction addendum — 2026-12-02

This addendum supersedes the pre-review capability descriptions above where they differ. The review-fix work is on `codex/phase2-integration`; it has not been committed, pushed, or merged.

| Review area | Current implementation state |
| --- | --- |
| Linux Native target safety | Bound to one Tenant, Resource and network-namespace identity. Unbound or mismatched requests fail before commands. Reads, Preview, Apply, Verify, Backup and Rollback recheck the binding. Remote Linux remains a Host Agent / Marron Jam responsibility. |
| Desired State Verify | Linux Native and Ansible use fresh observed state and report target, expected, actual, match and error for MTU, link state, IP Address, bridge VLAN membership and Bridge VLAN filtering. Missing Adapter `success` is failure. |
| Credential redaction | Embedded one-character and longer secrets, overlapping secrets, Unicode, stdout and stderr are redacted; empty secrets are ignored. |
| VRF model | New logical `vrf_domains` shared by device-local VRF Instances. Migration 0012 retains old VRF UUIDs as initial Domain IDs and retargets IPAM foreign keys. |
| Nullable network updates | Shared Serde helper distinguishes omitted, explicit `null`, and values; Interface, Port, VRF, L2Domain, VLAN, Cable and Connection DTOs carry the nullable patch semantics. |
| Bridge / Bond relations | PostgreSQL partial unique index and trigger enforce single Bridge/Bond membership and same-Resource / type-valid relations; Rust validates API writes too. |
| Special IPAM groups | VRF and L2 scope changes check normal assignments and VRRP / Anycast / Multicast members; VRRP address-family consistency is checked in PostgreSQL. |
| Discovery scheduler | Target details are persisted. Atomic leases prevent concurrent authorization runs. Failure count, code and message persist; retry delay backs off to 24 hours and resets after success. |
| Ansible state | Inventory selector must resolve to exactly one host. Read-only `ip` / `bridge` state supports Preview and Verify. Backup and Rollback remain unavailable and are not advertised. |
| Target capabilities | Adapter capability resolution accepts a target. Operations and Discovery use target-scoped capabilities; a multi-Resource capability report is the intersection across selected Resources. |
| Svelte Component Library | No component library is adopted. Flowbite Svelte was removed after review because it was used only by one simple badge, while Marron's map, topology, and Operations UI require substantial project-specific components. The badge uses Tailwind utilities directly; reconsider a library only if it provides clear value for several shared controls. |

### Verification in this review-fix run

| Command / check | Result |
| --- | --- |
| `cargo fmt --all` | Passed |
| `cargo check --offline --all-targets --locked` | Passed |
| `cargo clippy --offline --all-targets --locked -- -D warnings` | Passed |
| `cargo test --offline --all-targets --locked` | 48 passed, 0 failed, 4 ignored (database-backed tests are ignored without a configured PostgreSQL test URL; Namespace e2e is ignored unless run in an appropriately privileged isolated namespace) |
| `pnpm install --offline` in `frontend/` | Passed; the lockfile is up to date and Flowbite Svelte is absent from the installed dependency tree. |
| `pnpm run build` in `frontend/` | Passed with Vite 5.3.1 using Tailwind utilities and project-owned Svelte components. |
| `git diff --check` | Passed |
| Linux Native privileged Namespace e2e | Not run in this runtime: it has neither `CAP_NET_ADMIN` nor `CAP_SYS_ADMIN`. The ignored test remains available for a privileged disposable namespace. |
| PostgreSQL migration / IPAM concurrency / Operations lifecycle HTTP integration | Not run in this runtime: `DATABASE_URL` and `TEST_DATABASE_URL` are unset, no `psql`/PostgreSQL server is available, and Docker socket access is denied. The Rust integration test targets compile but their database behavior is not verified here. |
| Browser E2E | Not run. |
| Component package installation | Not applicable: the frontend does not depend on an external Svelte component library. |
| GitHub PR / review API | Not reachable from this runtime (`api.github.com` connection failure); latest comments could not be re-fetched and PR #2 was not updated. |

### Additional findings fixed during retry — 2026-12-02

- The production Operations-to-Adapter Verify bridge previously constructed a target containing only tenant and Resource IDs. It now forwards the complete approved Desired State and retains the authorized credential, allowing Linux Native and Ansible Verify to resolve the same target and expected values as Preview / Apply. A focused unit test asserts the action, interface, MTU, tenant, and Resource values received by the Adapter.
- Linux Bridge `vlan_filtering` verification now accepts both JSON booleans and the numeric `0` / `1` representation emitted by iproute2. The adapter unit test uses the numeric representation.
- Bridge/Bond member type checks now also run when an existing member Interface is changed, not only when the relation row is inserted or updated. The migration rollback removes this additional trigger and function.
- Discovery authorization edits now refuse a live lease, stale configuration reads cannot claim work after an intervening update, and completion/failure updates are fenced by the exact lease timestamp. This prevents an expired worker from clearing a newer worker's lease or writing an old authorization snapshot over newer settings.
- The latest complete offline test run is 48 passed, 0 failed, 4 ignored. `cargo check`, Clippy with warnings denied, formatting, frontend production build, and `git diff --check` all pass.
- The frontend package contains no browser test script or Playwright / Cypress configuration, so there is no configured Browser E2E suite to execute; only the production Vite build was verified.

No device configuration or production database was changed in this run. PostgreSQL-backed integration, privileged Namespace E2E, and Browser E2E remain unverified in this runtime.
