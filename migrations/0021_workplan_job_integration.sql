-- Phase 3.2-D: durable Task-to-Job links and Resource-scoped Job leases.
-- The Job remains the authority for execution attempts and retry state.

CREATE TABLE work_plan_task_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    job_id uuid NOT NULL,
    execution_number integer NOT NULL,
    requested_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT work_plan_task_jobs_task_fk
        FOREIGN KEY (tenant_id, work_plan_id, task_id)
        REFERENCES work_plan_tasks (tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_jobs_job_fk
        FOREIGN KEY (tenant_id, job_id)
        REFERENCES jobs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_jobs_requester_fk
        FOREIGN KEY (tenant_id, requested_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_jobs_execution_positive CHECK (execution_number > 0),
    CONSTRAINT work_plan_task_jobs_task_execution_unique
        UNIQUE (tenant_id, task_id, execution_number),
    CONSTRAINT work_plan_task_jobs_job_unique UNIQUE (tenant_id, job_id),
    CONSTRAINT work_plan_task_jobs_identity_unique
        UNIQUE (tenant_id, work_plan_id, task_id, job_id)
);
CREATE INDEX work_plan_task_jobs_history_idx
    ON work_plan_task_jobs (tenant_id, task_id, execution_number DESC);
CREATE INDEX work_plan_task_jobs_work_plan_idx
    ON work_plan_task_jobs (tenant_id, work_plan_id, created_at DESC);

CREATE FUNCTION work_plan_task_jobs_reject_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'WorkPlan Task Job links are immutable history';
END;
$$;
CREATE TRIGGER work_plan_task_jobs_immutable
BEFORE UPDATE OR DELETE ON work_plan_task_jobs
FOR EACH ROW EXECUTE FUNCTION work_plan_task_jobs_reject_mutation();

-- Generic resource-mutating Jobs use this lease. Operations Apply continues to
-- use operation_resource_locks, acquired atomically with its Job marker.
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

-- Only a Maintenance-owned Protection request allows the dedicated action.
-- Other owners default to deny and remain part of the deny-monotonic aggregate.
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

-- Explicitly reconciled Job replay is the only permitted
-- indeterminate -> running Task transition.
CREATE OR REPLACE FUNCTION workplans_guard_task_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.work_plan_id <> OLD.work_plan_id OR NEW.created_at <> OLD.created_at
       OR NEW.client_request_id IS DISTINCT FROM OLD.client_request_id
       OR NEW.client_request_fingerprint IS DISTINCT FROM OLD.client_request_fingerprint
       OR NEW.task_type <> OLD.task_type OR NEW.task_kind <> OLD.task_kind
       OR NEW.ordinal <> OLD.ordinal
       OR NEW.version <> OLD.version + 1 THEN
        RAISE EXCEPTION 'Task identity is immutable and version must increment by one' USING ERRCODE = '23514';
    END IF;
    IF NEW.status <> OLD.status AND NOT (
        (OLD.status = 'pending' AND NEW.status IN ('running', 'skipped', 'cancelled')) OR
        (OLD.status = 'running' AND NEW.status IN ('pending', 'succeeded', 'failed', 'cancelled', 'indeterminate')) OR
        (OLD.status IN ('succeeded', 'failed', 'cancelled') AND NEW.status = 'pending') OR
        (OLD.status = 'indeterminate' AND NEW.status IN ('pending', 'succeeded', 'failed')) OR
        (OLD.status = 'indeterminate' AND NEW.status = 'running' AND OLD.task_type = 'automated'
            AND EXISTS (
                SELECT 1 FROM work_plan_task_jobs link
                JOIN jobs job ON job.tenant_id=link.tenant_id AND job.id=link.job_id
                WHERE link.tenant_id=NEW.tenant_id AND link.work_plan_id=NEW.work_plan_id
                  AND link.task_id=NEW.id AND job.status='retry_waiting'
            ))
    ) THEN
        RAISE EXCEPTION 'Invalid Task status transition' USING ERRCODE = '23514';
    END IF;
    IF OLD.status IN ('succeeded', 'failed', 'skipped', 'cancelled', 'indeterminate')
       AND NEW.status = OLD.status
       AND (NEW.result_summary IS DISTINCT FROM OLD.result_summary OR NEW.result IS DISTINCT FROM OLD.result) THEN
        RAISE EXCEPTION 'Terminal Task result is immutable; create a new Attempt or explicit resolution' USING ERRCODE = '23514';
    END IF;
    IF OLD.status = 'succeeded' AND NEW.status = 'pending' AND OLD.task_type <> 'manual' THEN
        RAISE EXCEPTION 'Only a succeeded Manual Task may be reopened' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
