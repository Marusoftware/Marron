DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM operation_runs WHERE execution_origin='job') THEN
        RAISE EXCEPTION 'cannot roll back Job-to-Operations handoff while Job-origin Operation Run history exists'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM resource_execution_ownerships
         WHERE owner_kind='operation' AND job_id IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'cannot roll back Job-to-Operations handoff while Job-linked Operation ownership exists'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

DROP TRIGGER resource_execution_ownerships_job_handoff_guard ON resource_execution_ownerships;
DROP FUNCTION resource_execution_ownerships_guard_job_handoff();
DROP INDEX operation_runs_job_binding_idx;

ALTER TABLE resource_execution_ownerships
    DROP CONSTRAINT resource_execution_ownerships_owner_valid,
    ADD CONSTRAINT resource_execution_ownerships_owner_valid CHECK (
        (owner_kind = 'job'
            AND job_id IS NOT NULL AND job_attempt_number > 0 AND job_generation > 0
            AND job_lease_owner IS NOT NULL
            AND operation_plan_id IS NULL AND operation_run_id IS NULL)
        OR
        (owner_kind = 'operation'
            AND operation_plan_id IS NOT NULL AND operation_run_id IS NOT NULL
            AND job_id IS NULL AND job_attempt_number IS NULL AND job_generation IS NULL
            AND job_lease_owner IS NULL)
    );
