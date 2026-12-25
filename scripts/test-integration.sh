#!/usr/bin/env bash
set -Eeuo pipefail

# Run the PostgreSQL-backed HTTP integration suite against a fresh, disposable
# PostgreSQL 18 container. This script never uses the project's Compose volumes
# or an existing Marron database.

command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }
command -v cargo >/dev/null || { echo "cargo is required" >&2; exit 1; }

container="marron-integration-test-$$-${RANDOM}"
cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

docker run --rm -d \
  --name "$container" \
  -e POSTGRES_USER=marron \
  -e POSTGRES_PASSWORD=marron-test-only \
  -e POSTGRES_DB=marron \
  -p 127.0.0.1::5432 \
  postgres:18-alpine >/dev/null

port=""
for _ in $(seq 1 60); do
  port="$(docker port "$container" 5432/tcp 2>/dev/null | awk -F: 'NR == 1 {print $NF}')"
  # The official image briefly starts a socket-only bootstrap server while it
  # creates POSTGRES_DB. Check TCP so this loop waits for the final server.
  if [[ -n "$port" ]] && docker exec "$container" pg_isready -h 127.0.0.1 -U marron -d marron >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

if [[ -z "$port" ]] || ! docker exec "$container" pg_isready -h 127.0.0.1 -U marron -d marron >/dev/null 2>&1; then
  echo "temporary PostgreSQL did not become ready" >&2
  docker logs "$container" >&2 || true
  exit 1
fi

export MARRON_TEST_DATABASE_URL="postgres://marron:marron-test-only@127.0.0.1:${port}/marron?sslmode=disable"

# Keep all PostgreSQL-backed suites on this one disposable server. Each suite
# creates uniquely named tenants/resources and never uses the Compose volume.
integration_tests=(
  phase1_http_api_integration
  phase2_ipam_http_api_integration
  phase2_p1_rack_ports_map_group_http_api_integration
  discovery_lease_ownership_rejects_expired_workers
  phase3_jobs_outbox_migration_up_down_is_reversible
  phase3_2_d2b_resource_execution_registry_up_down_up_and_fencing
  phase2_hardening_migration_up_down_is_reversible
  phase2_p1_migration_up_down_is_reversible
  physical_port_faces_migration_up_down_is_reversible
  phase3_workplan_migration_up_down_up_is_safe
  phase3_protection_migration_up_backfill_down_and_barrier
  phase3_maintenance_migration_up_down_up_is_safe
  phase2_operations_http_api_integration
  phase3_jobs_worker_outbox_postgres_integration
  phase3_d2_shared_postgres_job_claim_across_processes
  phase3_workplan_http_api_integration
  phase3_maintenance_lifecycle_http_api_integration
  phase3_workplan_protection_owners_http_api_integration
  phase3_workplan_start_and_attempt_guards_integration
  phase3_workplan_automated_job_lifecycle_integration
  phase3_workplan_production_state_collect_handler_integration
  phase3_d2_job_worker_heartbeat_and_job_origin_resolution_races_integration
  phase3_job_operations_atomic_handoff_integration
  phase3_d2_distinct_jobs_competing_for_one_resource_are_mutually_exclusive
  phase3_d2_job_and_direct_operations_acquisition_are_mutually_exclusive
  phase3_d2_multi_resource_job_reservation_conflicts_atomically_with_direct_operations
  phase3_d2_job_authority_changes_after_handoff_block_external_boundary
  phase3_d2_job_preview_refresh_racing_handoff_cannot_replace_executed_plan
  phase3_d2_preview_revalidates_discovery_authorization_after_resource_lock_wait
  phase3_d2_maintenance_and_operations_resource_lock_contention_is_serialized
  phase3_d2_due_maintenance_scheduler_recovers_after_transaction_abort
  phase3_d2_maintenance_start_resume_completion_and_apply_are_atomic
  phase3_d2_job_phase_policy_revocation_after_handoff_blocks_phase_boundary
  phase3_d2_job_policy_revocation_while_waiting_for_resource_lock_blocks_handoff
  phase3_d2_job_policy_revocation_while_execution_waits_for_resource_lock_blocks_external_start
  reconciliation_domain_idempotency_tenant_isolation_transitions_and_atomic_events
  reconciliation_rejects_stale_desired_state_authorization_and_observation_evidence
  competing_reconciliation_creates_from_independent_connections_keep_one_active_case
  concurrent_desired_state_writes_and_drift_accepts_increment_versions_atomically
  device_plan_request_is_atomic_and_deduplicated_by_source_fingerprint
  reconciliation_worker_creates_only_a_domain_record_and_completes_request
  reconciliation_worker_persists_stale_source_failure_without_creating_case
  reconciliation_worker_fencing_rejects_expired_owner_after_reclaim
  reconciliation_worker_competing_connections_claim_a_request_once
  reconciliation_worker_reprocessing_the_same_request_is_idempotent
  reconciliation_worker_recovers_existing_reconciliation_before_request_ack
  reconciliation_worker_separate_core_processes_claim_once
  reconciliation_worker_same_fingerprint_requests_share_one_reconciliation
  reconciliation_worker_defers_different_fingerprint_for_same_resource
  reconciliation_worker_different_desired_state_version_is_not_deduplicated
  reconciliation_worker_different_observation_and_drift_preserve_both_requests
  reconciliation_worker_parallel_distinct_requests_preserve_source_evidence
  reconciliation_worker_lease_reclaim_defers_then_retries_after_active_case_closes
  reconciliation_migration_supports_up_down_and_reup
  reconciliation_ui_read_projections_are_tenant_scoped_paginated_and_event_complete
  reconciliation_read_api_requires_operations_and_audit_permissions
  reconciliation_plan_maps_one_interface_and_persists_immutable_provenance
  reconciliation_plan_rejects_changed_desired_state_and_creates_no_plan
  reconciliation_plan_rejects_disabled_authorization_without_a_plan
  reconciliation_plan_rejects_pointer_alias_spoof_and_out_of_range_mtu
  reconciliation_plan_tenant_scoping_hides_other_tenant_reconciliations
  reconciliation_plan_rejects_missing_inventory_interface
  reconciliation_plan_rejects_newer_observation_that_changes_the_mtu
  phase3_3_c_migration_supports_up_down_and_reup
  phase3_3_d_migration_supports_up_down_and_reup
  phase3_3_d_migration_down_preserves_reconciliation_and_approval_history
  phase3_3_d_migration_down_refuses_legacy_operations_approval_history
  phase3_3_e_migration_supports_up_down_and_reup
  phase3_3_e_migration_down_refuses_to_remove_immutable_task_bindings
  phase3_3_h_concurrent_detail_reads_during_plan_and_task_transitions
  phase3_3_e_task_creation_is_explicit_and_workplan_cancellation_is_atomic
  phase3_3_e_task_creation_is_idempotent_and_one_per_reconciliation
  phase3_3_e_explicit_enqueue_hands_off_to_one_job_and_moves_reconciliation_to_executing
  phase3_3_e_indeterminate_human_resolution_updates_reconciliation_and_schedules_readback
  phase3_3_e_workplan_cannot_close_while_post_apply_readback_is_pending
  phase3_3_e_worker_honors_cancellation_before_apply
  phase3_3_e_worker_completes_verify_and_readback_after_apply_cancellation
  phase3_3_e_worker_rolls_back_after_verify_failure
  phase3_3_e_successful_apply_verify_schedules_readback_idempotently
  phase3_3_e_readback_database_failure_recovers_verified_runs_after_core_restart
  phase3_3_e_recovery_without_successful_verify_remains_indeterminate
  reconciliation_plan_preview_digest_approval_and_refresh_invalidation
  reconciliation_plan_preview_refresh_racing_approval_cannot_restore_old_approval
  reconciliation_plan_expired_preview_rejects_approval
  reconciliation_plan_expired_preview_after_approval_rejects_apply
  reconciliation_plan_disabled_approver_invalidates_approval_before_apply
  reconciliation_plan_revoked_approver_policy_invalidates_approval
  reconciliation_plan_disabled_authorization_invalidates_approval
  reconciliation_plan_authorization_target_change_invalidates_approval
  reconciliation_plan_protection_change_invalidates_approval
  reconciliation_plan_content_tampering_invalidates_approval
  reconciliation_plan_execution_control_tampering_invalidates_approval
  reconciliation_plan_authorization_permission_change_invalidates_approval
  reconciliation_plan_disabled_requester_invalidates_approval
  reconciliation_plan_revoked_requester_apply_policy_invalidates_approval
  reconciliation_plan_approval_projection_surfaces_database_errors
  reconciliation_plan_newer_observation_invalidates_approval
  reconciliation_plan_preview_refresh_outbox_failure_is_atomic
  reconciliation_plan_approval_outbox_failure_rolls_back_all_records
  reconciliation_plan_invalidation_process_interruption_rolls_back_and_recovers
)

if [[ -n "${MARRON_TEST_FILTERS:-}" ]]; then
  IFS=',' read -r -a integration_tests <<< "$MARRON_TEST_FILTERS"
elif [[ -n "${MARRON_TEST_FILTER:-}" ]]; then
  integration_tests=("$MARRON_TEST_FILTER")
fi

for test_name in "${integration_tests[@]}"; do
  cargo test --locked "$test_name" -- --ignored --nocapture
done
