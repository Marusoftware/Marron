# Marron

Marron is an infrastructure management platform for physical and logical infrastructure, networks, virtualization, storage, and services. Its architecture starts with a modular monolith called Marron Core. Marron Jam agents are optional.

The design source of truth is the [Marron architecture documentation](https://github.com/Marusoftware/Marron-docs/tree/docs/marron-architecture-2026-11/src/content/docs).

## Current milestone

This repository currently contains the Core foundation in Rust with SeaORM 2: configuration, JSON logs, PostgreSQL persistence and versioned migrations, health endpoints, and Resource and Relation create/list APIs. It is a development foundation, not a production-ready management system. Authentication, authorization, API documentation, IPAM, discovery, Plan/Apply, Jam, and backup/restore are not implemented yet.

The current API uses one seeded `default` tenant and has no authentication or authorization. Do not expose it beyond a trusted local development environment.

## Run locally

Requirements: Docker Engine with Compose.

```sh
docker compose up --build
```

The API is bound to `127.0.0.1:8080`; PostgreSQL is bound to `127.0.0.1:5432`. PostgreSQL data is stored in a named Docker volume.

```sh
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
curl -X POST http://127.0.0.1:8080/api/v1/resources \
  -H 'Content-Type: application/json' \
  -d '{"kind":"server","name":"host-01"}'
curl http://127.0.0.1:8080/api/v1/resources
curl -X POST http://127.0.0.1:8080/api/v1/relations \
  -H 'Content-Type: application/json' \
  -d '{"source_resource_id":"<source UUID>","target_resource_id":"<target UUID>","kind":"connected_to","plane":"physical"}'
curl http://127.0.0.1:8080/api/v1/relations
```

Configuration uses environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `MARRON_LISTEN_ADDR` | `0.0.0.0:8080` | HTTP listen address |
| `MARRON_DATABASE_URL` | required | PostgreSQL connection URL |
| `MARRON_LOG_LEVEL` | `info` | `trace`, `debug`, `info`, `warn`, or `error` |

## Verify

Run checks from the repository source with Rust and Cargo installed:

```sh
cargo fmt --check
cargo test --locked
```

Or run them in a temporary Rust container (Rust 1.95+, SeaORM 2 requires Rust 1.94+):

```sh
docker run --rm -v "$PWD:/src" -w /src rust:1.95-bookworm cargo test --locked
```

## Architecture and open decisions

See [ARCHITECTURE.md](ARCHITECTURE.md) for accepted foundation decisions, design review findings, and unresolved questions. Keep domain behavior inside modules, keep database access behind repositories, and introduce abstractions when a real use case needs them.
