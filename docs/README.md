# Engineering design documents

This directory contains internal architecture, contract, and implementation-status documents for Marron. It is not the end-user guide; user-facing documentation belongs in the separate Marron-docs repository.

## Architecture and cross-domain design
- [Plugin System Design](./plugin-system.md) — Plugin / Extension boundaries, Tenant activation, OCI distribution, runtime direction, implementation status, and open questions.
- [IPAM Provider and External Synchronization](./design/ipam-provider.md) — Tenant-scoped Provider selection, external synchronization, conflict handling, and migration questions.
- [Core HA and Jam P2P](./design/core-ha-and-jam-p2p.md) — future HA and Jam architecture.
- [Phase 3.3 Desired State Reconciliation Plan](./design/phase3-3-desired-state-reconciliation-plan.md) — proposed next phase, implementation scope, dependencies, acceptance criteria, and D.2-D release-gate work split.
- [Phase 3.3-L Linux Bridge Port Join / Leave Mutation](./design/phase3-3-l-linux-bridge-port-mutation.md) — typed Bridge Port membership mutation, Inventory synchronization, VLAN-aware Rollback, runtime-only behavior, and verification limits.
- [Phase 3.2-D.1 Production Job Handler](./design/phase3-2-d1-production-job-handler.md) — the first registered Core Job handler, its safety boundary, and deferred operation types.
- [Phase 3.2-D.2 Job / Operations Mutation Integration](./design/phase3-2-d2-job-operations-mutation.md) — Resource ownership options, atomic handoff requirements, approval / Policy contract, crash recovery, and the implementation sequence for mutating Job Handlers.
- [Phase 3.2-D.2-B Resource Execution Ownership and Operations Recovery](./design/phase3-2-d2-b-resource-execution-ownership-recovery.md) — canonical Resource ownership, legacy lock migration, per-Resource fencing generations, direct Operations Run recovery, and evidence-backed human resolution.

## Phase 2 contracts and implementation records
- [Network Model Contract](./phase2/network-model-contract.md)
- [IPAM Contract](../IPAM.md)
- [Device Adapter and Discovery Contract](./phase2/adapter-contract.md)
- [Operations and Map Contract](./phase2/operations-map-contract.md)
- [Phase 2 Integration Status](./phase2/integration-status.md)

## Status convention
Design documents distinguish Draft, Proposed, Accepted, Implemented, and Superseded. Implemented status is scoped to a branch or release when it has not reached \`main\`.
