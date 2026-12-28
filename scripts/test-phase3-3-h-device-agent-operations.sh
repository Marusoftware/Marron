#!/usr/bin/env bash
set -Eeuo pipefail

# Phase 3.3-H single-Resource Reconciliation / WorkPlan / Job / Device Agent
# verification with two independent Core processes and disposable PostgreSQL.
# Every device command is limited to one dummy interface in a temporary netns.

for command_name in docker cargo unshare ip; do
  command -v "$command_name" >/dev/null || {
    echo "$command_name is required" >&2
    exit 1
  }
done

container="marron-phase3-3-h-agent-$$-${RANDOM}"
root="$(mktemp -d /tmp/marron-phase3-3-h-agent.XXXXXX)"
socket_dir="$root/postgresql-socket"
mkdir -m 0777 "$socket_dir"

cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
  if [[ "${MARRON_KEEP_TEST_LOGS:-0}" == "1" ]]; then
    echo "Preserved Phase 3.3-H PostgreSQL socket and test artifacts at $root"
  else
    rm -rf -- "$root"
  fi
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
ip link set dev lo up
ip link add marron-h type dummy
ip link set dev marron-h up

cargo test --locked \
  --features test-core-harness,device-agent-netns-tests \
  --bin marron-core \
  operations_integration_tests::phase3_3_h_full_core_reconciliation_device_agent_mtu -- \
  --ignored --exact --nocapture
INNER
