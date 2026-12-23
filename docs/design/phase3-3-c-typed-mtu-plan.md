# Phase 3.3-C — Drift to Typed MTU Operations Plan Mapping

**Status:** Merged into `main` through PR #19 (`810fe9a00143015474c82fb9975ba67b24f7ea18`).
**Updated:** 2026-12-23
**Scope:** One Tenant, one Resource, one Linux Native Interface, one MTU change. This increment creates an Operations Plan and links it to immutable Reconciliation evidence. It does not Preview, approve, enqueue, or execute the Plan.

## 1. Adapter observation contract

The Linux Native Adapter reads link data through its existing iproute2 collection and normalization path. The raw interface key ifname is normalized to interfaces[].name. The numeric raw mtu remains interfaces[].mtu.

The canonical Desired State / Drift path supported by Phase 3.3-B is /network/mtu. For a Discovery Authorization that selects one interface, the Linux Native normalization step projects that interface's numeric MTU into /network/mtu while retaining the complete interfaces array. The projection is emitted only when exactly one normalized interface has the selected name and its MTU is an unsigned integer. A missing, duplicated, or malformed selection does not produce the alias.

Example normalized Observation:

    {
      "interfaces": [
        { "name": "eth0", "mtu": 9000 },
        { "name": "br0", "mtu": 1500 }
      ],
      "network": {
        "mtu": 1500
      }
    }

For this example, the Authorization-selected interface is br0. Its exact normalized MTU JSON Pointer is /interfaces/1/mtu. The canonical Drift alias /network/mtu must equal the numeric value at that pointer. The array index is calculated from each immutable Observation. It is not assumed to remain constant between Discovery runs.

## 2. Authorization and Inventory interface mapping

The existing Discovery Authorization contract stores the interface selector as the string target.interface. Authorization creation already binds target.tenant_id and target.resource_id. It does not store an interface_id.

The mapping therefore validates:

1. The Reconciliation and Authorization belong to the same Tenant and Resource.
2. The Authorization is enabled and permits both reads and configuration changes.
3. The Adapter is exactly linux-native.
4. target.interface is a valid Linux interface name.
5. Exactly one normalized interfaces[] entry has name equal to target.interface.
6. Exactly one Inventory Interface exists for (tenant_id, resource_id, name).

The Inventory table has a unique index on (tenant_id, resource_id, name). The resolved Inventory UUID is recorded in Plan provenance. The Operations Plan payload receives the interface name because the existing MTU Handler / Adapter contract uses a textual interface name.

| Boundary | Exact field |
|---|---|
| Discovery Authorization target | target.interface |
| Normalized Observation identity | interfaces[].name |
| Normalized Observation MTU | interfaces[].mtu |
| Dynamic MTU JSON Pointer | /interfaces/{index}/mtu |
| Drift / Desired State alias | /network/mtu |
| Inventory lookup | (tenant_id, resource_id, name) → interfaces.id |
| Operations Plan interface | desired_state.interface (the authorized name) |

The Plan's desired_state is exactly:

    {
      "action": "set_mtu",
      "interface": "br0",
      "mtu": 1500
    }

Only the server constructs this shape. The configure-interface operation is fixed in code. The MTU is an integer in the supported range 576..65535. The Plan endpoint accepts no request body and rejects caller-supplied fields, arbitrary operation IDs, commands, scripts, and adapter payloads.

## 3. Immutable Plan provenance

Migration 0027_phase3_3_c_typed_mtu_plan.sql adds nullable operation_plans.reconciliation_id and operation_plans.reconciliation_binding. A composite Tenant foreign key links the Plan to its Reconciliation. A unique partial index permits at most one Plan for each Reconciliation. A database trigger prevents deletion of a linked Plan and prevents changing its Reconciliation binding after it has been set.

The binding records:

- Reconciliation ID and revision.
- Desired State ID, version, and canonical digest.
- Drift Candidate ID, source path, desired value, and observed value.
- Source Observation / Snapshot IDs and source dynamic MTU pointer.
- The current Observation / Snapshot IDs and current dynamic MTU pointer used for Plan generation.
- Discovery Authorization ID and fingerprint.
- Inventory Interface UUID and the authorized interface name.

The provenance is stored separately from desired_state, preserving the strict three-field MTU payload expected by the existing Handler. It is included in the canonical Operations Plan digest when Preview is later added in Phase 3.3-D.

Plan insertion, provenance attachment, Reconciliation transitions (pending → processing → plan_ready), Plan linkage, Audit entries, and Reconciliation Outbox events commit in one PostgreSQL transaction. A unique index and row locks make repeated or concurrent requests resolve to the one persisted Plan. A Plan is stored before Preview, so its plan_digest remains null at this stage.

## 4. Evidence revalidation and failure handling

Plan generation starts with the immutable Reconciliation record. It rechecks the captured Desired State ID, version, digest, and value. It validates the captured source Observation / Snapshot relationship and verifies that /network/mtu equals the dynamically resolved authorized interfaces[index].mtu.

An Observation older than five minutes causes a new read through the same current Discovery Authorization before a Plan can be produced. The final transaction locks the Reconciliation, Desired State, Authorization, and Inventory Interface. It rechecks the Authorization fingerprint, active Discovery lease, latest Observation identity, and all source mappings before inserting the Plan.

The following inputs fail closed and cannot create an Operations Plan:

- Unsupported Drift path or Adapter.
- Missing, malformed, duplicated, or out-of-range MTU.
- A mismatched /network/mtu alias or interface-specific pointer.
- Missing or ambiguous Inventory Interface mapping.
- Disabled, revoked, retargeted, or otherwise changed Authorization.
- Changed Desired State version, digest, or value.
- A newer Observation that no longer agrees with the captured source.
- Cross-Tenant Reconciliation, Authorization, Resource, or Observation references.
- A Discovery lease still in progress at the final commit boundary.

Validation failures move the Reconciliation to an appropriate terminal state (unsupported, conflict, superseded, or failed) with Audit / Outbox consistency. Database failures roll back Plan creation and the linked transitions together.

## 5. Scope boundary

Implemented in Phase 3.3-C:

- One Resource and one authorized Linux Native Interface.
- One MTU Drift mapping and a fixed typed configure-interface Plan.
- Current Observation refresh when captured evidence is older than five minutes.
- Immutable provenance and one-Plan-per-Reconciliation enforcement.
- Atomic Plan / Reconciliation / Audit / Outbox persistence.

Deferred to later increments:

- Adapter Preview, canonical Plan Digest creation, and human Approval.
- WorkPlan Task, Job, Device Agent command, Apply, Verify, and Rollback.
- Automatic execution, multiple Resources, and additional operation types.
- Fresh post-Apply Observation and convergence.

The Production Mutation Release Gate is unchanged. MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS and MARRON_ENABLE_DEVICE_AGENT_MUTATIONS remain exact-value opt-ins and default-off.

## 6. Test evidence

Unit fixtures pin the normalized field names, dynamic JSON Pointer, exact interface selection, missing / duplicated interface rejection, malformed MTU rejection, MTU bounds, and rejection of caller-supplied Plan request bodies. PostgreSQL integration tests use a fresh schema in a disposable database and cover Plan generation, concurrent idempotency, immutable provenance, source pointer mismatch, Desired State change, Authorization disablement, out-of-range MTU, and Tenant isolation.

PR #18 has since merged the Phase 3.3-B PostgreSQL recovery coverage and repaired the affected test source on `main`. The prior compile blocker is resolved. After rebasing this branch onto merge commit `4a6849d8a5606b964c51e5628b87b70ca9b95fe9`, verification on the updated branch passed:

- `cargo fmt --all -- --check` — passed.
- `cargo check --locked` — passed.
- `cargo test --locked` — 76 passed, 0 failed, 77 ignored (PostgreSQL / process / network-namespace integration cases are run separately or require specialized isolation).
- `cargo clippy --all-targets --locked -- -D warnings` — passed.
- Focused Phase 3.3-A/B/C PostgreSQL integration suite on a fresh disposable PostgreSQL 18 container — 27 passed, 0 failed (19 A/B recovery / worker cases and all 8 C Plan / migration cases).
- `git diff --check` and `bash -n scripts/test-integration.sh` — passed.

The integration runner now includes all eight Phase 3.3-C cases alongside the Phase 3.3-A/B suite. These tests create isolated schemas in the disposable container; they do not use project Compose volumes, production databases, or real network configuration.

PR #19 merged this implementation into `main` at `810fe9a00143015474c82fb9975ba67b24f7ea18`. Preview / Digest / Approval behavior is specified in [Phase 3.3-D — Preview, Digest, Approval, and Invalidation](./phase3-3-d-preview-approval.md).
