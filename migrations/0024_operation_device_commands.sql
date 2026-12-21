-- Durable Core-side identity for each Resource-scoped Device Agent mutation.
-- Rows are inserted in the same transaction as operation_runs.external_started_at.

ALTER TABLE operation_plan_steps
    ADD CONSTRAINT operation_plan_steps_tenant_plan_step_resource_unique
        UNIQUE (tenant_id, plan_id, id, resource_id);

CREATE TABLE operation_device_commands (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    run_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    plan_step_id uuid NOT NULL,
    operation_id uuid NOT NULL UNIQUE,
    phase text NOT NULL,
    ownership_generation bigint NOT NULL,
    device_identity uuid NOT NULL,
    device_epoch uuid NOT NULL,
    plan_digest text NOT NULL,
    intent_digest text NOT NULL,
    compensates_operation_id uuid,
    retries_operation_id uuid,
    resolution_decision text,
    status text NOT NULL DEFAULT 'prepared',
    result_digest text,
    result_summary text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT operation_device_commands_run_fk
        FOREIGN KEY (tenant_id, plan_id, run_id)
        REFERENCES operation_runs (tenant_id, plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_device_commands_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_device_commands_step_fk
        FOREIGN KEY (tenant_id, plan_id, plan_step_id, resource_id)
        REFERENCES operation_plan_steps (tenant_id, plan_id, id, resource_id)
        ON DELETE RESTRICT,
    CONSTRAINT operation_device_commands_phase_valid
        CHECK (phase IN ('apply', 'rollback')),
    CONSTRAINT operation_device_commands_generation_positive
        CHECK (ownership_generation > 0),
    CONSTRAINT operation_device_commands_digests_valid
        CHECK (length(plan_digest) = 64 AND length(intent_digest) = 64),
    CONSTRAINT operation_device_commands_status_valid
        CHECK (status IN ('prepared', 'dispatching', 'accepted', 'running', 'succeeded', 'failed', 'unknown', 'indeterminate')),
    CONSTRAINT operation_device_commands_result_summary_bounded
        CHECK (result_summary IS NULL OR length(result_summary) <= 512),
    CONSTRAINT operation_device_commands_run_resource_phase_unique
        UNIQUE (tenant_id, run_id, resource_id, phase),
    CONSTRAINT operation_device_commands_resource_generation_unique
        UNIQUE (tenant_id, resource_id, ownership_generation),
    CONSTRAINT operation_device_commands_resource_operation_unique
        UNIQUE (tenant_id, resource_id, operation_id),
    CONSTRAINT operation_device_commands_compensation_fk
        FOREIGN KEY (tenant_id, resource_id, compensates_operation_id)
        REFERENCES operation_device_commands (tenant_id, resource_id, operation_id)
        ON DELETE RESTRICT,
    CONSTRAINT operation_device_commands_compensation_phase_valid
        CHECK (compensates_operation_id IS NULL OR phase = 'rollback'),
    CONSTRAINT operation_device_commands_retry_fk
        FOREIGN KEY (tenant_id, resource_id, retries_operation_id)
        REFERENCES operation_device_commands (tenant_id, resource_id, operation_id)
        ON DELETE RESTRICT,
    CONSTRAINT operation_device_commands_retry_phase_valid
        CHECK (retries_operation_id IS NULL OR phase = 'apply'),
    CONSTRAINT operation_device_commands_resolution_decision_valid
        CHECK (resolution_decision IS NULL OR resolution_decision IN (
            'confirmed_succeeded', 'confirmed_failed', 'confirmed_not_applied'
        ))
);

CREATE INDEX operation_device_commands_run_status_idx
    ON operation_device_commands (tenant_id, run_id, status);
CREATE INDEX operation_device_commands_resource_history_idx
    ON operation_device_commands (tenant_id, resource_id, created_at DESC);
