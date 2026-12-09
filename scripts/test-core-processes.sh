#!/usr/bin/env bash
set -Eeuo pipefail

# Start two real Marron Core executables against one disposable PostgreSQL 18
# container, exercise their shared Job claim loop, then SIGKILL and restart one
# Core while the other remains available. No deployment DB, real device,
# privileged container, or seccomp override is used.

for command_name in docker cargo curl python3; do
  command -v "$command_name" >/dev/null || {
    echo "$command_name is required" >&2
    exit 1
  }
done

container="marron-core-process-test-$$-${RANDOM}"
tmp="$(mktemp -d /tmp/marron-core-process-test.XXXXXX)"
core_a_pid=""
core_b_pid=""

cleanup() {
  [[ -n "$core_a_pid" ]] && kill "$core_a_pid" 2>/dev/null || true
  [[ -n "$core_b_pid" ]] && kill "$core_b_pid" 2>/dev/null || true
  [[ -n "$core_a_pid" ]] && wait "$core_a_pid" 2>/dev/null || true
  [[ -n "$core_b_pid" ]] && wait "$core_b_pid" 2>/dev/null || true
  docker rm -f "$container" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT INT TERM

free_port() {
  python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
}

wait_ready() {
  local url="$1" log_file="$2" pid="$3"
  for _ in $(seq 1 90); do
    if curl --fail --silent "$url/readyz" >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      cat "$log_file" >&2
      return 1
    fi
    sleep 1
  done
  cat "$log_file" >&2
  return 1
}

echo "Building Marron Core..."
cargo build --locked

port_a="$(free_port)"
port_b="$(free_port)"
while [[ "$port_a" == "$port_b" ]]; do port_b="$(free_port)"; done

docker run --rm -d \
  --name "$container" \
  -e POSTGRES_USER=marron \
  -e POSTGRES_PASSWORD=marron-test-only \
  -e POSTGRES_DB=marron \
  -p 127.0.0.1::5432 \
  postgres:18-alpine >/dev/null

database_port=""
for _ in $(seq 1 60); do
  mapping="$(docker port "$container" 5432/tcp 2>/dev/null | head -1 || true)"
  database_port="${mapping##*:}"
  if [[ -n "$database_port" ]] && docker exec "$container" \
    pg_isready -h 127.0.0.1 -U marron -d marron >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
if [[ -z "$database_port" ]] || ! docker exec "$container" \
  pg_isready -h 127.0.0.1 -U marron -d marron >/dev/null 2>&1; then
  docker logs "$container" >&2 || true
  echo "disposable PostgreSQL did not become ready" >&2
  exit 1
fi

database_url="postgres://marron:marron-test-only@127.0.0.1:${database_port}/marron?sslmode=disable"
export MARRON_DATABASE_URL="$database_url"
export MARRON_TEST_DATABASE_URL="$database_url"
export MARRON_LOG_LEVEL=info

echo "Starting Core A on 127.0.0.1:${port_a}..."
MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a.log" "$core_a_pid"

echo "Starting Core B on 127.0.0.1:${port_b}..."
MARRON_LISTEN_ADDR="127.0.0.1:${port_b}" target/debug/marron-core \
  >"$tmp/core-b.log" 2>&1 &
core_b_pid=$!
wait_ready "http://127.0.0.1:${port_b}" "$tmp/core-b.log" "$core_b_pid"

echo "Both Core processes are ready on the same PostgreSQL database."
printf 'Core A PID: %s\nCore B PID: %s\n' "$core_a_pid" "$core_b_pid"

echo "Sending SIGKILL to Core A..."
kill -KILL "$core_a_pid"
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""
if curl --fail --silent "http://127.0.0.1:${port_a}/readyz" >/dev/null 2>&1; then
  echo "Core A unexpectedly remained ready after SIGKILL" >&2
  exit 1
fi

echo "Testing peer-Core Recovery and Job-versus-Operations Resource fencing..."
cargo test --locked workplans_integration_tests::phase3_d2_full_core_recovery_worker_fences_job_and_retains_owner_set -- \
  --ignored --exact --nocapture
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

echo "Restarting Core A..."
MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a-restarted.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a-restarted.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null
echo "Restarted Core A is ready; Core B remained ready."

echo "Testing one shared Job claim across the two live Core Worker loops..."
cargo test --locked workplans_integration_tests::phase3_d2_real_core_processes_claim_shared_job_once -- \
  --ignored --exact --nocapture
curl --fail --silent "http://127.0.0.1:${port_a}/readyz" >/dev/null
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

echo "Core process test passed. Three Core process instances were launched (at most two simultaneously)."
echo "--- Core A startup ---"
tail -n 8 "$tmp/core-a.log"
echo "--- Core B startup ---"
tail -n 8 "$tmp/core-b.log"
echo "--- Core A restart ---"
tail -n 8 "$tmp/core-a-restarted.log"
