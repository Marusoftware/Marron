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
  # Core B can be SIGSTOPped by the active-Job and Maintenance crash tests.
  # Resume tracked children first so SIGTERM and wait cannot hang on a stopped process.
  [[ -n "$core_a_pid" ]] && kill -CONT "$core_a_pid" 2>/dev/null || true
  [[ -n "$core_b_pid" ]] && kill -CONT "$core_b_pid" 2>/dev/null || true
  [[ -n "$core_a_pid" ]] && kill "$core_a_pid" 2>/dev/null || true
  [[ -n "$core_b_pid" ]] && kill "$core_b_pid" 2>/dev/null || true
  [[ -n "$core_a_pid" ]] && wait "$core_a_pid" 2>/dev/null || true
  [[ -n "$core_b_pid" ]] && wait "$core_b_pid" 2>/dev/null || true
  docker rm -f "$container" >/dev/null 2>&1 || true
  if [[ "${MARRON_KEEP_TEST_LOGS:-0}" == "1" ]]; then
    echo "Preserved process-test logs and control files at $tmp"
  else
    rm -rf "$tmp"
  fi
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
    if ! kill -0 "$pid" 2>/dev/null; then
      cat "$log_file" >&2
      return 1
    fi
    if curl --fail --silent "$url/readyz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  cat "$log_file" >&2
  return 1
}

echo "Building Marron Core..."
cargo build --locked
echo "Building the opt-in test-only Core Adapter harness..."
cargo build --locked --features test-core-harness --bin marron-core-test-harness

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
database_url_a="${database_url}&application_name=marron-core-a"
database_url_b="${database_url}&application_name=marron-core-b"
export MARRON_DATABASE_URL="$database_url"
export MARRON_TEST_DATABASE_URL="$database_url"
export MARRON_LOG_LEVEL=info

echo "Starting Core A on 127.0.0.1:${port_a}..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a.log" "$core_a_pid"

echo "Starting Core B on 127.0.0.1:${port_b}..."
MARRON_DATABASE_URL="$database_url_b" MARRON_LISTEN_ADDR="127.0.0.1:${port_b}" target/debug/marron-core \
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
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a-restarted.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a-restarted.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null
echo "Restarted Core A is ready; Core B remained ready."

echo "Testing scheduled Maintenance Core-stop, peer transition, and assignee Protection retry..."
MARRON_CORE_A_PID="$core_a_pid" \
MARRON_CORE_B_PID="$core_b_pid" \
MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
  cargo test --locked operations_integration_tests::phase3_d2_full_core_maintenance_scheduler_crash_and_assignee_protection_retry -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting Core A after the Maintenance scheduler crash test..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a-after-maintenance-crash.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a-after-maintenance-crash.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null
echo "Core A restarted after Maintenance scheduler recovery; Core B remained ready."

echo "Testing Core stop after a real Job claim, before its external-effect boundary..."
MARRON_CORE_A_PID="$core_a_pid" MARRON_CORE_B_PID="$core_b_pid" \
  cargo test --locked workplans_integration_tests::phase3_d2_full_core_crash_after_job_claim_retries_before_external_boundary -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting Core A after the active-Job crash test..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a-after-job-crash.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a-after-job-crash.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null
echo "Core A restarted after the active-Job crash; Core B remained ready."

echo "Testing Core stop after the durable external marker, before Adapter dispatch..."
MARRON_CORE_A_PID="$core_a_pid" MARRON_CORE_B_PID="$core_b_pid" \
  cargo test --locked workplans_integration_tests::phase3_d2_full_core_crash_after_external_marker_retries_idempotent_read_and_retains_owner -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting Core A after the external-marker crash test..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" target/debug/marron-core \
  >"$tmp/core-a-after-marker-crash.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/core-a-after-marker-crash.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null
echo "Core A restarted after the external-marker crash; Core B remained ready."

echo "Testing one shared Job claim across the two live Core Worker loops..."
cargo test --locked workplans_integration_tests::phase3_d2_real_core_processes_claim_shared_job_once -- \
  --ignored --exact --nocapture
echo "Testing distinct production Jobs competing for one Resource across the two live Core processes..."
cargo test --locked workplans_integration_tests::phase3_d2_full_core_distinct_jobs_compete_for_one_resource_across_processes -- \
  --ignored --exact --nocapture
echo "Testing real Core Job Workers against direct Operations Resource acquisition..."
cargo test --locked operations_integration_tests::phase3_d2_full_core_job_vs_direct_operations_acquisition_are_mutually_exclusive -- \
  --ignored --exact --nocapture
curl --fail --silent "http://127.0.0.1:${port_a}/readyz" >/dev/null
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

echo "Stopping production Core processes before the isolated test-Adapter scenario..."
kill "$core_a_pid" "$core_b_pid"
wait "$core_a_pid" 2>/dev/null || true
wait "$core_b_pid" 2>/dev/null || true
core_a_pid=""
core_b_pid=""

control_dir="$tmp/test-adapter-control"
mkdir -m 700 "$control_dir"
printf '%s\n' 'marron-test-only:phase3-2-d2-direct-apply-v1' > "$control_dir/.marron-test-adapter-enabled"
chmod 600 "$control_dir/.marron-test-adapter-enabled"

echo "Starting isolated test-harness Core A on 127.0.0.1:${port_a}..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
  MARRON_TEST_APPLY_JOB_HANDLER=enabled \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
  >"$tmp/test-harness-core-a.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/test-harness-core-a.log" "$core_a_pid"

echo "Starting isolated test-harness Core B on 127.0.0.1:${port_b}..."
MARRON_DATABASE_URL="$database_url_b" MARRON_LISTEN_ADDR="127.0.0.1:${port_b}" \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
  >"$tmp/test-harness-core-b.log" 2>&1 &
core_b_pid=$!
wait_ready "http://127.0.0.1:${port_b}" "$tmp/test-harness-core-b.log" "$core_b_pid"

echo "Testing Job-origin handoff and Adapter-dispatch crash recovery..."
MARRON_CORE_A_PID="$core_a_pid" \
MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
  cargo test --locked operations_integration_tests::phase3_d2_full_core_job_apply_crash_recovery -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting test-harness Core A after the Job-origin Apply crash..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
  MARRON_TEST_APPLY_JOB_HANDLER=enabled \
  MARRON_TEST_ADAPTER_POST_APPLY_GATE=enabled \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
  >"$tmp/test-harness-core-a-job-post-apply-gate.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/test-harness-core-a-job-post-apply-gate.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

echo "Testing Job-origin Apply crash after the complete Adapter report returns but before result persistence..."
MARRON_CORE_A_PID="$core_a_pid" \
MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
MARRON_TEST_ADAPTER_CRASH_CHECKPOINT=after-adapter-completion \
  cargo test --locked operations_integration_tests::phase3_d2_full_core_job_apply_crash_recovery -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting test-harness Core A after the Job-origin Adapter-completion crash..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
  MARRON_TEST_APPLY_JOB_HANDLER=enabled \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
  >"$tmp/test-harness-core-a-after-job-completion-crash.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/test-harness-core-a-after-job-completion-crash.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

echo "Testing direct Operations Apply after the test Adapter has entered its gated method..."
MARRON_CORE_A_PID="$core_a_pid" \
MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
  cargo test --locked operations_integration_tests::phase3_d2_full_core_direct_apply_crash_recovery -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting test-harness Core A after the direct Apply crash..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
  MARRON_TEST_APPLY_JOB_HANDLER=enabled \
  MARRON_TEST_ADAPTER_POST_APPLY_GATE=enabled \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
  >"$tmp/test-harness-core-a-post-apply-gate.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/test-harness-core-a-post-apply-gate.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

echo "Testing direct Operations Apply crash after the complete Adapter report returns but before result persistence..."
MARRON_CORE_A_PID="$core_a_pid" \
MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
MARRON_TEST_ADAPTER_CRASH_CHECKPOINT=after-adapter-completion \
  cargo test --locked operations_integration_tests::phase3_d2_full_core_direct_apply_crash_recovery -- \
    --ignored --exact --nocapture
wait "$core_a_pid" 2>/dev/null || true
core_a_pid=""

echo "Restarting test-harness Core A after the Adapter-completion/result-save crash..."
MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
  MARRON_TEST_APPLY_JOB_HANDLER=enabled \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
  >"$tmp/test-harness-core-a-final.log" 2>&1 &
core_a_pid=$!
wait_ready "http://127.0.0.1:${port_a}" "$tmp/test-harness-core-a-final.log" "$core_a_pid"
curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null

restart_test_harness_core_a() {
  local log_name="$1" handoff_gate="${2:-}"
  echo "Restarting test-harness Core A (${log_name})..."
  if [[ "$handoff_gate" == "enabled" ]]; then
    MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
      MARRON_TEST_APPLY_JOB_HANDLER=enabled \
      MARRON_TEST_JOB_OPERATION_HANDOFF_GATE=enabled \
      MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
      >"$tmp/${log_name}.log" 2>&1 &
  else
    MARRON_DATABASE_URL="$database_url_a" MARRON_LISTEN_ADDR="127.0.0.1:${port_a}" \
      MARRON_TEST_APPLY_JOB_HANDLER=enabled \
      MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" target/debug/marron-core-test-harness \
      >"$tmp/${log_name}.log" 2>&1 &
  fi
  core_a_pid=$!
  wait_ready "http://127.0.0.1:${port_a}" "$tmp/${log_name}.log" "$core_a_pid"
  curl --fail --silent "http://127.0.0.1:${port_b}/readyz" >/dev/null
}

stop_test_harness_core_a() {
  if [[ -n "$core_a_pid" ]]; then
    echo "Stopping test-harness Core A (PID $core_a_pid) before changing its test gates..."
    kill -TERM "$core_a_pid" 2>/dev/null || true
    wait "$core_a_pid" 2>/dev/null || true
    core_a_pid=""
  fi
}

run_job_handoff_crash() {
  echo "Testing crash immediately after the committed Job-to-Operation handoff and before Adapter dispatch..."
  MARRON_CORE_A_PID="$core_a_pid" \
  MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
  MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
  MARRON_TEST_OPERATIONS_CRASH_PHASE=apply \
  MARRON_TEST_ADAPTER_CRASH_CHECKPOINT=after-job-operation-handoff \
    cargo test --locked operations_integration_tests::phase3_d2_full_core_job_apply_crash_recovery -- \
      --ignored --exact --nocapture
  wait "$core_a_pid" 2>/dev/null || true
  core_a_pid=""
}

run_job_phase_crash() {
  local phase="$1"
  echo "Testing Job-origin ${phase^} crash recovery..."
  MARRON_CORE_A_PID="$core_a_pid" \
  MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
  MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
  MARRON_TEST_OPERATIONS_CRASH_PHASE="$phase" \
    cargo test --locked operations_integration_tests::phase3_d2_full_core_job_apply_crash_recovery -- \
      --ignored --exact --nocapture
  wait "$core_a_pid" 2>/dev/null || true
  core_a_pid=""
}

run_direct_phase_crash() {
  local phase="$1"
  echo "Testing direct Operations ${phase^} crash recovery..."
  MARRON_CORE_A_PID="$core_a_pid" \
  MARRON_CORE_A_URL="http://127.0.0.1:${port_a}" \
  MARRON_CORE_B_URL="http://127.0.0.1:${port_b}" \
  MARRON_TEST_ADAPTER_CONTROL_DIR="$control_dir" \
  MARRON_TEST_OPERATIONS_CRASH_PHASE="$phase" \
    cargo test --locked operations_integration_tests::phase3_d2_full_core_direct_apply_crash_recovery -- \
      --ignored --exact --nocapture
  wait "$core_a_pid" 2>/dev/null || true
  core_a_pid=""
}

stop_test_harness_core_a
restart_test_harness_core_a "test-harness-core-a-job-handoff-gate" enabled
run_job_handoff_crash
restart_test_harness_core_a "test-harness-core-a-after-job-handoff-crash"
run_job_phase_crash verify
restart_test_harness_core_a "test-harness-core-a-after-job-verify-crash"
run_job_phase_crash rollback
restart_test_harness_core_a "test-harness-core-a-after-job-rollback-crash"
run_direct_phase_crash verify
restart_test_harness_core_a "test-harness-core-a-after-direct-verify-crash"
run_direct_phase_crash rollback
restart_test_harness_core_a "test-harness-core-a-final"

echo "Core process test passed, including scheduled Maintenance Core-stop / assignee Protection retry, the pre-Adapter Job handoff crash, and Job-origin / direct Apply / Verify / Rollback crash recovery with peer-Core Recovery."
echo "--- Core A startup ---"
tail -n 8 "$tmp/core-a.log"
echo "--- Core B startup ---"
tail -n 8 "$tmp/core-b.log"
echo "--- Core A restart ---"
tail -n 8 "$tmp/core-a-restarted.log"
echo "--- Core A post-Job-crash restart ---"
tail -n 8 "$tmp/core-a-after-job-crash.log"
echo "--- Core A post-marker-crash restart ---"
tail -n 8 "$tmp/core-a-after-marker-crash.log"
echo "--- Test-harness Core B startup ---"
tail -n 8 "$tmp/test-harness-core-b.log"
echo "--- Test-harness Core A post-Job-origin Apply crash restart ---"
tail -n 8 "$tmp/test-harness-core-a-job-post-apply-gate.log"
echo "--- Test-harness Core A post-Job-origin Adapter-completion crash restart ---"
tail -n 8 "$tmp/test-harness-core-a-after-job-completion-crash.log"
echo "--- Test-harness Core A post-direct-Apply-crash restart ---"
tail -n 8 "$tmp/test-harness-core-a-post-apply-gate.log"
echo "--- Test-harness Core A final restart after Adapter-completion crash ---"
tail -n 8 "$tmp/test-harness-core-a-final.log"
echo "--- Test-harness Core A restart after Job Verify crash ---"
tail -n 8 "$tmp/test-harness-core-a-after-job-verify-crash.log"
echo "--- Test-harness Core A restart after Job-to-Operation handoff crash ---"
tail -n 8 "$tmp/test-harness-core-a-job-handoff-gate.log"
tail -n 8 "$tmp/test-harness-core-a-after-job-handoff-crash.log"
echo "--- Test-harness Core A restart after Job Rollback crash ---"
tail -n 8 "$tmp/test-harness-core-a-after-job-rollback-crash.log"
echo "--- Test-harness Core A restart after direct Verify crash ---"
tail -n 8 "$tmp/test-harness-core-a-after-direct-verify-crash.log"
echo "--- Test-harness Core A final restart after direct Rollback crash ---"
tail -n 8 "$tmp/test-harness-core-a-final.log"
