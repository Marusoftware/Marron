# Engineering design documents

This directory contains internal architecture, contract, and implementation-status documents for Marron. It is not the end-user guide; user-facing documentation belongs in the separate Marron-docs repository.

## Architecture
- [Plugin System Design](./plugin-system.md) — Plugin / Extension boundaries, Tenant activation, OCI distribution, runtime direction, IPAM Provider direction, implementation status, and open questions.

## Phase 2 contracts and implementation records
- [Network Model Contract](./phase2/network-model-contract.md)
- [IPAM Contract](../IPAM.md)
- [Device Adapter and Discovery Contract](./phase2/adapter-contract.md)
- [Operations and Map Contract](./phase2/operations-map-contract.md)
- [Phase 2 Integration Status](./phase2/integration-status.md)

## Status convention
Design documents distinguish Draft, Proposed, Accepted, Implemented, and Superseded. Implemented status is scoped to a branch or release when it has not reached \`main\`.
