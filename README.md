# Marron

Marron is an infrastructure management platform for physical and logical infrastructure, networks, virtualization, storage, and services. Its architecture starts with a modular monolith called Marron Core. Marron Jam agents are optional.

The design source of truth is the [Marron architecture documentation](https://github.com/Marusoftware/Marron-docs/tree/docs/marron-architecture-2026-11/src/content/docs).

## Current milestone

This repository currently contains the first Core foundation: configuration, JSON logs, PostgreSQL connection and embedded migrations, health endpoints, and a small Resource create/list API. It is a development foundation, not a production-ready management system. Authentication, authorization, API documentation, IPAM, Relations, discovery, Plan/Apply, Jam, and backup/restore are not implemented yet.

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
```

Configuration uses environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `MARRON_LISTEN_ADDR` | `:8080` | HTTP listen address |
| `MARRON_DATABASE_URL` | required | PostgreSQL connection URL |
| `MARRON_SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown timeout |
| `MARRON_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARN`, or `ERROR` |

## Verify

Run tests from the repository source with Go installed:

```sh
go test ./...
```

Or run them in a temporary Go container:

```sh
docker run --rm -v "$PWD:/src" -w /src golang:1.25-alpine go test ./...
```

## Architecture and open decisions

See [ARCHITECTURE.md](ARCHITECTURE.md) for accepted foundation decisions, design review findings, and unresolved questions. Keep domain behavior inside modules, keep database access behind repositories, and introduce abstractions when a real use case needs them.
