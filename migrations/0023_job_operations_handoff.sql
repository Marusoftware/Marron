-- Phase 3.2-D.2-C: keep the Job Attempt binding on Operation-owned rows so
-- the same Registry row can move atomically between a Job and its Run.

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
            AND (
                (job_id IS NULL AND job_attempt_number IS NULL AND job_generation IS NULL
                    AND job_lease_owner IS NULL AND work_plan_id IS NULL AND task_id IS NULL)
                OR
                (job_id IS NOT NULL AND job_attempt_number > 0 AND job_generation > 0
                    AND job_lease_owner IS NOT NULL AND work_plan_id IS NOT NULL AND task_id IS NOT NULL)
            ))
    );

CREATE INDEX operation_runs_job_binding_idx
    ON operation_runs (tenant_id, job_id, job_attempt_number, job_generation, status)
    WHERE execution_origin = 'job';

CREATE FUNCTION resource_execution_ownerships_guard_job_handoff()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    run_origin text;
    run_job_id uuid;
    run_attempt smallint;
    run_generation bigint;
    linked_work_plan uuid;
    linked_task uuid;
BEGIN
    IF NEW.owner_kind = 'job' THEN
        SELECT link.work_plan_id, link.task_id
          INTO linked_work_plan, linked_task
          FROM work_plan_task_jobs link
         WHERE link.tenant_id=NEW.tenant_id AND link.job_id=NEW.job_id;
        IF linked_work_plan IS DISTINCT FROM NEW.work_plan_id
           OR linked_task IS DISTINCT FROM NEW.task_id THEN
            RAISE EXCEPTION 'Job Resource owner has an invalid WorkPlan Task binding'
                USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.job_id IS NULL THEN
        RETURN NEW;
    END IF;

    SELECT execution_origin, job_id, job_attempt_number, job_generation
      INTO run_origin, run_job_id, run_attempt, run_generation
      FROM operation_runs
     WHERE tenant_id=NEW.tenant_id AND plan_id=NEW.operation_plan_id
       AND id=NEW.operation_run_id;

    IF run_origin IS DISTINCT FROM 'job'
       OR run_job_id IS DISTINCT FROM NEW.job_id
       OR run_attempt IS DISTINCT FROM NEW.job_attempt_number
       OR run_generation IS DISTINCT FROM NEW.job_generation THEN
        RAISE EXCEPTION 'Job-linked Operation owner does not match its immutable Operation Run binding'
            USING ERRCODE = '23514';
    END IF;

    SELECT link.work_plan_id, link.task_id
      INTO linked_work_plan, linked_task
      FROM work_plan_task_jobs link
     WHERE link.tenant_id=NEW.tenant_id AND link.job_id=NEW.job_id;
    IF linked_work_plan IS DISTINCT FROM NEW.work_plan_id
       OR linked_task IS DISTINCT FROM NEW.task_id THEN
        RAISE EXCEPTION 'Job-linked Operation owner has an invalid WorkPlan Task binding'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER resource_execution_ownerships_job_handoff_guard
BEFORE INSERT OR UPDATE ON resource_execution_ownerships
FOR EACH ROW EXECUTE FUNCTION resource_execution_ownerships_guard_job_handoff();
