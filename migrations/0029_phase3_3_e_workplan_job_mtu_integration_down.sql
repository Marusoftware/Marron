-- Keep immutable execution provenance and pending verification work intact.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM reconciliation_work_plan_task_bindings)
       OR EXISTS (SELECT 1 FROM reconciliation_verification_leases) THEN
        RAISE EXCEPTION 'cannot roll back Phase 3.3-E while bound Tasks or verification work exist';
    END IF;
END;
$$;

DROP INDEX reconciliation_verification_lease_due_idx;
DROP TABLE reconciliation_verification_leases;
DROP TRIGGER reconciliation_work_plan_task_bindings_immutable ON reconciliation_work_plan_task_bindings;
DROP FUNCTION reconciliation_work_plan_task_binding_immutable();
DROP TABLE reconciliation_work_plan_task_bindings;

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

CREATE OR REPLACE FUNCTION reconciliation_transition_allowed(old_state text, new_state text)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE old_state
        WHEN 'pending' THEN new_state IN ('processing', 'conflict', 'unsupported', 'failed', 'superseded', 'cancelled')
        WHEN 'processing' THEN new_state IN ('plan_ready', 'conflict', 'unsupported', 'failed', 'superseded', 'cancelled')
        WHEN 'plan_ready' THEN new_state IN ('awaiting_approval', 'ready_to_execute', 'conflict', 'unsupported', 'failed', 'superseded', 'cancelled')
        WHEN 'awaiting_approval' THEN new_state IN ('ready_to_execute', 'conflict', 'failed', 'superseded', 'cancelled')
        WHEN 'ready_to_execute' THEN new_state IN ('executing', 'conflict', 'failed', 'superseded', 'cancelled')
        WHEN 'executing' THEN new_state IN ('verification_pending', 'conflict', 'failed', 'indeterminate', 'superseded')
        WHEN 'verification_pending' THEN new_state IN ('conflict', 'failed', 'indeterminate', 'superseded')
        WHEN 'indeterminate' THEN new_state IN ('verification_pending', 'failed', 'conflict', 'superseded')
        ELSE false
    END
$$;

ALTER TABLE resource_desired_states
    DROP CONSTRAINT resource_desired_states_tenant_resource_id_id_unique;
ALTER TABLE resource_reconciliations
    DROP CONSTRAINT resource_reconciliations_tenant_resource_id_unique;
