#!/usr/bin/env bash
set -Eeuo pipefail

# End-to-end verification of real PostgreSQL Operations Runs backed by
# per-Resource Linux Device Agents. PostgreSQL is disposable and is reached
# through a Unix socket mounted into the isolated network namespace.

command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }
command -v cargo >/dev/null || { echo "cargo is required" >&2; exit 1; }
command -v unshare >/dev/null || { echo "unshare is required" >&2; exit 1; }
command -v ip >/dev/null || { echo "iproute2 is required" >&2; exit 1; }

container="marron-device-agent-operations-$$-${RANDOM}"
root="$(mktemp -d /tmp/marron-device-agent-operations.XXXXXX)"
socket_dir="$root/postgresql-socket"
mkdir -m 0777 "$socket_dir"

cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
  rm -rf -- "$root"
}
trap cleanup EXIT INT TERM

docker run --rm -d \
  --name "$container" \
  -e POSTGRES_USER=marron \
  -e POSTGRES_PASSWORD=marron-test-only \
  -e POSTGRES_DB=marron \
  -v "$socket_dir:/var/run/postgresql" \
  postgres:18-alpine >/dev/null

ready=false
for _ in $(seq 1 60); do
  if docker exec "$container" pg_isready -h /var/run/postgresql -U marron -d marron >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  echo "temporary PostgreSQL did not become ready" >&2
  docker logs "$container" >&2 || true
  exit 1
fi
docker exec "$container" chmod 0777 /var/run/postgresql

database_url="postgres://marron:marron-test-only@localhost/marron?host=$socket_dir&sslmode=disable"

cargo build --locked \
  --features test-core-harness,device-agent-netns-tests \
  --bin marron-core-test-harness \
  --bin marron-device-agent

MARRON_TEST_DATABASE_URL="$database_url" \
unshare --user --map-root-user --net --fork bash -s <<'INNER'
set -Eeuo pipefail

for index in $(seq 0 15); do
  interface="marron${index}"
  ip link add "$interface" type dummy
  ip link set dev "$interface" up
done
ip link set dev lo up

cargo test --locked \
  --features test-core-harness,device-agent-netns-tests \
  --bin marron-core \
  operations_integration_tests::phase3_d2_full_core_device_agent_operations -- \
  --ignored --exact --nocapture
INNER
