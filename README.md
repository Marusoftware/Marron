# Marron

Marron is an infrastructure management platform for physical and logical infrastructure, networks, virtualization, storage, and services. Its architecture starts with a modular monolith called Marron Core. Marron Jam agents are optional.

The implementation design source of truth is [ARCHITECTURE.md](ARCHITECTURE.md) and the internal engineering documents under [docs/](docs/). User-facing guides and feature explanations are maintained separately in Marron-docs. The accepted future [WorkPlan / Maintenance design](docs/design/workplan-maintenance.md) is not implemented yet. The accepted future [IPAM Provider and External Synchronization design](docs/design/ipam-provider.md) is also not implemented yet.

## Current milestone

The Phase 1 foundation now includes:

- Rust modular-monolith Core, Axum HTTP API, SeaORM 2, PostgreSQL migrations, structured logs, and health/readiness checks.
- Tenant-scoped Resource and Relation create/read/update/delete APIs.
- Authenticated Map, View, layout, and bounded graph APIs over shared Resource / Relation records.
- Local username/password authentication using Argon2id hashes and opaque, revocable 12-hour bearer sessions.
- One-time bootstrap of a break-glass administrator, user creation/disable/password reset, default-deny policy evaluation, explicit-deny precedence, and append-only audit history.
- Read-only Discovery ingestion with provenance, observation timestamps, freshness, immutable observation history, and explicit candidate registration.
- Optional observer-only Jam enrollment, enrollment-token revocation, agent revocation, heartbeat, and capability reporting.
- PostgreSQL custom-format backup and restore tooling with checksum manifests and an isolated recovery-check script.

The initial tenant is the seeded `default` tenant. Tenant provisioning, OIDC/passkeys, distributed login throttling, actual network polling adapters, IPAM workflows, Plan/Preview/Apply, detailed rack elevations, HA, and multi-Core coordination are not part of this Phase 1 slice. Phase 2 Agent 1 has since added the base physical/logical network inventory described below; IP allocation workflows remain separate work. The backup/restore recovery-check script was executed successfully against an isolated PostgreSQL 18 container; it is still important to run it against the actual deployment database before relying on production recovery procedures.

## Phase 2 network data model (Agent 1)

Migration 0007 adds tenant-scoped Interfaces, physical Ports, optional Interface/Port bindings, typed InterfaceRelations, scoped VLAN records, L2Domains, resource-scoped VRFs, Bridge VLAN filtering memberships, and separate Cable / Connection records. It reuses the existing Resource registry. An Interface keeps its UUID when its physical Port binding is replaced. VLAN IDs are unique only within their Resource or Bridge scope; L2Domains and VRFs remain independent concepts.

The schema, common Agent 2 IPAM contract, relation directions, and read/update API are documented in [the Phase 2 network model contract](docs/phase2/network-model-contract.md). The primary API groups are `/api/v1/interfaces`, `/api/v1/ports`, `/api/v1/interface-relations`, `/api/v1/vlans`, `/api/v1/l2-domains`, `/api/v1/vrfs`, `/api/v1/bridge-vlan-memberships`, `/api/v1/cables`, and `/api/v1/connections`. These routes require `network:read`, `network:write`, or `network:delete` policy grants.

## Run locally

Requirements: Docker Engine with Compose, `curl`, and `jq` for the example login command.

On the first start only, supply a bootstrap username and a strong password (at least 12 characters). The Core creates the administrator only while no local users exist; it does not install a default credential. Compose reads these values from read-only, file-backed mounts instead of container environment variables, so Docker's container configuration does not expose the password.

```sh
scripts/prepare-bootstrap-secrets.sh
read -rp 'Marron bootstrap username: ' bootstrap_username
read -rsp 'Marron bootstrap password: ' bootstrap_password; echo
printf '%s' "$bootstrap_username" > .secrets/bootstrap-username
printf '%s' "$bootstrap_password" > .secrets/bootstrap-password
chmod 644 .secrets/bootstrap-username .secrets/bootstrap-password
unset bootstrap_username bootstrap_password
docker compose up --build -d --wait
# Clear the one-time credentials after Core has become healthy.
: > .secrets/bootstrap-username
: > .secrets/bootstrap-password
```

Keep `.secrets/` mode `0700`; this lets the non-root Core container read the mounted files while preventing other host users from traversing the directory. The secret directory is ignored by Git. Leave the files in place but empty after bootstrap so Compose can recreate the file mounts on later starts. For a fresh database, populate them again before starting Core.

The API is bound to `127.0.0.1:8080`; PostgreSQL is bound to `127.0.0.1:5432`. PostgreSQL data is stored in a named Docker volume.

```sh
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
TOKEN=$(curl --fail --silent http://127.0.0.1:8080/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"operator","password":"<bootstrap password>"}' | jq -r .access_token)

curl --fail http://127.0.0.1:8080/api/v1/auth/me \
  -H "Authorization: Bearer $TOKEN"
curl --fail http://127.0.0.1:8080/api/v1/resources \
  -H "Authorization: Bearer $TOKEN"
```

The one-time bootstrap administrator is a system administrator and can manage users and policies. Normal user principals start with no permissions: explicitly grant policies before giving them access to resources or other APIs. Example resource creation after login:

```sh
curl --fail -X POST http://127.0.0.1:8080/api/v1/resources \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"kind":"server","name":"host-01"}'
```

Grant a user read access to one Resource with a policy rule (the bootstrap administrator can create this rule):

```sh
curl --fail -X POST http://127.0.0.1:8080/api/v1/policies \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"principal_id":"<user UUID>","resource_id":"<resource UUID>","action":"resources:read","effect":"allow"}'
```

Set `resource_id` to `null` for a tenant-wide rule. A matching `deny` rule takes precedence over any `allow`, including the break-glass administrator bypass. Supported action families are `users:manage`, `resources:{read,write,delete}`, `relations:{read,write,delete}`, `network:{read,write,delete}`, `maps:{read,write}`, `policies:{read,write}`, `audit:read`, `discovery:{read,manage,ingest,register}`, and Jam's observer-only `jam:{heartbeat,capabilities}`. Wildcard permissions are intentionally not accepted.

All `/api/v1` routes are authenticated except `POST /api/v1/auth/login` and the one-time `POST /api/v1/jam/enroll` endpoint. `/healthz` and `/readyz` are intentionally public. The main protected endpoint groups are:

| Area | Endpoints |
| --- | --- |
| Auth and users | `/auth/me`, `/auth/logout`, `/users` |
| Resources and Relations | `/resources`, `/relations` |
| Network inventory | `/interfaces`, `/ports`, `/interface-relations`, `/vlans`, `/l2-domains`, `/vrfs`, `/bridge-vlan-memberships`, `/cables`, `/connections` |
| Maps | `/maps`, `/maps/{map_id}/views`, `/map-views/{view_id}/layout`, `/maps/{map_id}/views/{view_id}/graph` |
| Authorization and audit | `/policies`, `/audit` |
| Discovery | `/discovery/sources`, `/discovery/candidates`, and their observation/registration routes |
| Jam | `/jam/enrollments`, `/jam/agents`, `/jam/heartbeat`, `/jam/capabilities` |

Use `Authorization: Bearer <access_token>` for protected requests. Sessions expire after 12 hours and can be revoked via logout, password reset, account disablement, or Jam-agent revocation. Discovery does not automatically create or update managed Resources; candidate registration is an explicit operation.

The login endpoint applies a per-Core-process throttle of five attempts per normalized username in a 15-minute window. Successful login clears the counter. This is an additional local safeguard, not a distributed rate limiter; a public multi-replica deployment should also enforce request throttling at its trusted ingress/reverse proxy. Use HTTPS at that ingress and never expose the database port publicly.

Configuration uses environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `MARRON_LISTEN_ADDR` | `0.0.0.0:8080` | HTTP listen address |
| `MARRON_DATABASE_URL` | required | PostgreSQL connection URL |
| `MARRON_LOG_LEVEL` | `info` | `trace`, `debug`, `info`, `warn`, or `error` |
| `MARRON_BOOTSTRAP_USERNAME_FILE` | unset | File containing the initial administrator username; used only while no local users exist |
| `MARRON_BOOTSTRAP_PASSWORD_FILE` | unset | File containing the initial administrator password; minimum 12 characters |
| `MARRON_BOOTSTRAP_USERNAME` | unset | Direct-value fallback for non-Compose deployments; prefer the file setting |
| `MARRON_BOOTSTRAP_PASSWORD` | unset | Direct-value fallback for non-Compose deployments; prefer the file setting |

## PostgreSQL backup and restore

The scripts in `scripts/` use PostgreSQL custom-format logical dumps and SHA-256 sidecar manifests. The restore command verifies the manifest and restores only into a database that does not already exist. A failed restore removes only the new database created by that invocation.

```sh
mkdir -p ./backups
DATABASE_URL="$MARRON_DATABASE_URL" scripts/postgres-backup.sh ./backups/marron.dump
DATABASE_URL="$MARRON_DATABASE_URL" scripts/postgres-restore.sh ./backups/marron.dump marron_restore
DATABASE_URL="$MARRON_DATABASE_URL" scripts/postgres-backup-restore-check.sh
```

The recovery check creates two uniquely named fixture databases, compares restored data, verifies a post-restore write, and removes those fixture databases. These tools require `pg_dump`, `pg_restore`, and `psql`. Treat dump files and manifests as sensitive backup material.

## Verify

Run checks from the repository source with Rust and Cargo installed:

```sh
cargo fmt --check
cargo check --all-targets --locked
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
bash -n scripts/*.sh
git diff --check
```

Run the PostgreSQL-backed HTTP integration suite with:

```sh
scripts/test-integration.sh
```

This starts a disposable PostgreSQL 18 container on a random localhost port,
runs the ignored `phase1_http_api_integration` test, and removes the container
on exit. It does not use or modify the project's Compose database or volumes.
Docker access and the `postgres:18-alpine` image are required. To use an
already-provisioned disposable database instead, set
`MARRON_TEST_DATABASE_URL` and run
`cargo test --locked phase1_http_api_integration -- --ignored --nocapture`.

Or run them in a temporary Rust container (Rust 1.95+, SeaORM 2 requires Rust 1.94+):

```sh
docker run --rm -v "$PWD:/src" -w /src rust:1.95-bookworm cargo test --locked
```

## Architecture and open decisions

See [ARCHITECTURE.md](ARCHITECTURE.md) for accepted foundation decisions, design review findings, and unresolved questions. Keep domain behavior inside modules, keep database access behind repositories, and introduce abstractions when a real use case needs them.
