-- Never discard an ownership lease or a human reconciliation decision.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM resource_execution_ownerships) THEN
        RAISE EXCEPTION 'cannot roll back Resource Execution Ownership while any Resource remains owned or fenced'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT 1 FROM resource_execution_ownership_generations) THEN
        RAISE EXCEPTION 'cannot roll back Resource Execution Ownership while fencing generation history exists'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT 1 FROM operation_run_resolutions) THEN
        RAISE EXCEPTION 'cannot roll back Operations recovery while immutable Run resolution history exists'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM protection_requests WHERE policy_snapshot ? 'operations:resolve'
    ) THEN
        RAISE EXCEPTION 'cannot roll back while Protection policy snapshots use operations:resolve'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM operation_runs
         WHERE status = 'indeterminate'
            OR external_started_at IS NOT NULL
            OR execution_origin <> 'direct'
            OR job_id IS NOT NULL
            OR job_attempt_number IS NOT NULL
            OR job_generation IS NOT NULL
            OR lease_owner IS NOT NULL
            OR lease_generation IS NOT NULL
            OR lease_until IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'cannot roll back Operations recovery while Run fencing, external-effect, or Job-origin history exists'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT 1 FROM maintenance_conflicts WHERE rule_code='resource_execution_owner') THEN
        RAISE EXCEPTION 'cannot roll back Resource Execution conflict projection while unified ownership conflicts remain recorded'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION protection_policy_snapshot_valid(snapshot jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF jsonb_typeof(snapshot) IS DISTINCT FROM 'object' THEN RETURN false; END IF;
    RETURN NOT EXISTS (
        SELECT 1 FROM jsonb_each_text(snapshot) AS entry(action, effect)
        WHERE action NOT IN (
            'discovery:read', 'discovery:ingest', 'devices:backup', 'devices:verify',
            'devices:config', 'monitoring:read', 'monitoring:health_check', 'drift:detect',
            'desired_state:update', 'operations:plan', 'operations:preview',
            'operations:approve', 'operations:apply', 'operations:verify',
            'operations:rollback', 'operations:manual_change', 'operations:auto_repair',
            'jobs:execute', 'maintenance:execute', 'operations:protect'
        ) OR effect NOT IN ('allow', 'warn', 'deny')
    );
END;
$$;

DROP VIEW job_resource_locks;
DROP VIEW operation_resource_locks;
DROP FUNCTION resource_execution_legacy_view_reject_write();
DROP TRIGGER resource_execution_ownerships_generation_guard ON resource_execution_ownerships;
DROP FUNCTION resource_execution_ownerships_guard_generation();
DROP TABLE resource_execution_ownerships;
DROP FUNCTION resource_execution_next_generation(uuid, uuid);
DROP TABLE resource_execution_ownership_generations;

DROP TRIGGER operation_runs_guard_update ON operation_runs;
DROP FUNCTION operation_runs_guard_update();
DROP TRIGGER operation_run_resolutions_append_only ON operation_run_resolutions;
DROP TRIGGER operation_run_resolutions_reject_truncate ON operation_run_resolutions;
DROP TRIGGER operation_run_resolutions_guard_state ON operation_run_resolutions;
DROP FUNCTION operation_run_resolutions_guard_state();
DROP FUNCTION operation_run_resolutions_reject_mutation();
DROP TABLE operation_run_resolutions;

ALTER TABLE operation_runs
    DROP CONSTRAINT operation_runs_job_attempt_fk,
    DROP CONSTRAINT operation_runs_tenant_plan_id_unique,
    DROP CONSTRAINT operation_runs_job_binding_consistent,
    DROP CONSTRAINT operation_runs_execution_origin_valid,
    DROP CONSTRAINT operation_runs_lease_consistent,
    DROP CONSTRAINT operation_runs_completion_consistent,
    DROP CONSTRAINT operation_runs_status_valid,
    DROP COLUMN job_generation,
    DROP COLUMN job_attempt_number,
    DROP COLUMN job_id,
    DROP COLUMN execution_origin,
    DROP COLUMN external_started_at,
    DROP COLUMN lease_until,
    DROP COLUMN lease_generation,
    DROP COLUMN lease_owner;

ALTER TABLE job_attempts
    DROP CONSTRAINT job_attempts_resource_owner_unique,
    DROP CONSTRAINT job_attempts_resource_generation_unique;

ALTER TABLE maintenance_conflicts
    DROP CONSTRAINT maintenance_conflicts_rule_valid,
    ADD CONSTRAINT maintenance_conflicts_rule_valid CHECK (rule_code IN (
        'resource_workplan_overlap', 'maintenance_window_overlap',
        'assignee_schedule_overlap', 'target_impact_overlap',
        'overdue_confirmation', 'effective_protection', 'operation_lock'
    ));

ALTER TABLE operation_runs
    ADD CONSTRAINT operation_runs_status_valid
        CHECK (status IN ('running', 'succeeded', 'partial', 'failed')),
    ADD CONSTRAINT operation_runs_completion_consistent
        CHECK ((status = 'running') = (completed_at IS NULL));

CREATE TABLE operation_resource_locks (
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    run_id uuid NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT now(),
    lease_expires_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, resource_id),
    CONSTRAINT operation_resource_locks_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_resource_locks_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_resource_locks_run_fk
        FOREIGN KEY (tenant_id, run_id)
        REFERENCES operation_runs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_resource_locks_lease_valid CHECK (lease_expires_at > acquired_at)
);
CREATE INDEX operation_resource_locks_expiry_idx
    ON operation_resource_locks (lease_expires_at);

CREATE TABLE job_resource_locks (
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    job_id uuid NOT NULL,
    attempt_number smallint NOT NULL,
    generation bigint NOT NULL,
    lease_owner uuid NOT NULL,
    lease_expires_at timestamptz NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, resource_id),
    CONSTRAINT job_resource_locks_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT job_resource_locks_job_fk
        FOREIGN KEY (tenant_id, job_id)
        REFERENCES jobs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT job_resource_locks_attempt_fk
        FOREIGN KEY (tenant_id, job_id, attempt_number)
        REFERENCES job_attempts (tenant_id, job_id, attempt_number) ON DELETE RESTRICT,
    CONSTRAINT job_resource_locks_generation_positive CHECK (generation > 0),
    CONSTRAINT job_resource_locks_lease_valid CHECK (lease_expires_at > acquired_at)
);
CREATE INDEX job_resource_locks_expiry_idx ON job_resource_locks (lease_expires_at);
CREATE INDEX job_resource_locks_job_idx ON job_resource_locks (tenant_id, job_id, generation);
