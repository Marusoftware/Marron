-- Preserve history and active leases rather than silently losing them.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM work_plan_task_jobs) THEN
        RAISE EXCEPTION 'cannot roll back WorkPlan Job integration while Task Job history exists';
    END IF;
    IF EXISTS (SELECT 1 FROM job_resource_locks) THEN
        RAISE EXCEPTION 'cannot roll back WorkPlan Job integration while Job Resource locks exist';
    END IF;
    IF EXISTS (SELECT 1 FROM protection_requests WHERE policy_snapshot ? 'maintenance:execute') THEN
        RAISE EXCEPTION 'cannot roll back while Maintenance policy snapshots use maintenance:execute';
    END IF;
END;
$$;
DROP TABLE job_resource_locks;
DROP TRIGGER work_plan_task_jobs_immutable ON work_plan_task_jobs;
DROP FUNCTION work_plan_task_jobs_reject_mutation();
DROP TABLE work_plan_task_jobs;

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
            'jobs:execute', 'operations:protect'
        ) OR effect NOT IN ('allow', 'warn', 'deny')
    );
END;
$$;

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
        (OLD.status = 'indeterminate' AND NEW.status IN ('pending', 'succeeded', 'failed'))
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
