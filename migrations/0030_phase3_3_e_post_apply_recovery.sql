-- Phase 3.3-E follow-up: record narrowly-scoped system recovery when the
-- exact non-replayable Job Attempt has durable successful Apply and Verify
-- Operation Runs but lost its Job finalization lease.

ALTER TABLE job_resolutions
    ALTER COLUMN actor_principal_id DROP NOT NULL;

ALTER TABLE job_resolutions
    DROP CONSTRAINT job_resolutions_decision_valid,
    ADD CONSTRAINT job_resolutions_decision_valid
        CHECK (decision IN (
            'confirmed_succeeded', 'confirmed_not_applied', 'authorize_replay',
            'confirmed_failed', 'operation_runs_verified'
        ));

CREATE OR REPLACE FUNCTION jobs_guard_terminal_state()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF OLD.status IN ('succeeded', 'failed', 'cancelled') THEN
        RAISE EXCEPTION 'terminal Job is immutable';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.kind IS DISTINCT FROM OLD.kind
       OR NEW.payload IS DISTINCT FROM OLD.payload
       OR NEW.priority IS DISTINCT FROM OLD.priority
       OR NEW.max_attempts IS DISTINCT FROM OLD.max_attempts
       OR NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key
       OR NEW.requested_by_principal_id IS DISTINCT FROM OLD.requested_by_principal_id
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'Job identity and request envelope are immutable';
    END IF;
    IF OLD.retry_safety IS NOT NULL AND NEW.retry_safety IS DISTINCT FROM OLD.retry_safety THEN
        RAISE EXCEPTION 'Job retry safety policy is immutable after first claim';
    END IF;
    IF OLD.retry_safety IS NULL AND NEW.retry_safety IS NOT NULL AND OLD.attempts <> 0 THEN
        RAISE EXCEPTION 'Job retry safety cannot be assigned after an earlier attempt';
    END IF;
    IF OLD.status = 'indeterminate' AND NEW.status IS DISTINCT FROM OLD.status THEN
        IF NOT EXISTS (
            SELECT 1 FROM job_resolutions resolution
             WHERE resolution.tenant_id = OLD.tenant_id
               AND resolution.job_id = OLD.id
               AND resolution.id = (
                   SELECT latest.id FROM job_resolutions latest
                    WHERE latest.tenant_id = OLD.tenant_id AND latest.job_id = OLD.id
                    ORDER BY latest.created_at DESC, latest.id DESC LIMIT 1
               )
               AND (
                   (NEW.status = 'succeeded' AND resolution.decision IN ('confirmed_succeeded','operation_runs_verified'))
                   OR (NEW.status = 'failed' AND resolution.decision = 'confirmed_failed')
                   OR (NEW.status = 'retry_waiting' AND resolution.decision IN ('confirmed_not_applied','authorize_replay'))
               )
        ) THEN
            RAISE EXCEPTION 'Indeterminate Job requires a matching latest immutable resolution record';
        END IF;
    END IF;
    IF NEW.manual_retry_authorized AND NOT EXISTS (
        SELECT 1 FROM job_resolutions resolution
         WHERE resolution.tenant_id = NEW.tenant_id
           AND resolution.job_id = NEW.id
           AND resolution.id = (
               SELECT latest.id FROM job_resolutions latest
                WHERE latest.tenant_id = NEW.tenant_id AND latest.job_id = NEW.id
                ORDER BY latest.created_at DESC, latest.id DESC LIMIT 1
           )
           AND resolution.decision IN ('confirmed_not_applied', 'authorize_replay')
    ) THEN
        RAISE EXCEPTION 'manual retry requires a latest immutable resolution record';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION job_resolutions_guard_state()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_status text;
BEGIN
    SELECT status INTO current_status
      FROM jobs
     WHERE tenant_id = NEW.tenant_id AND id = NEW.job_id
     FOR UPDATE;
    IF current_status IS DISTINCT FROM 'indeterminate' THEN
        RAISE EXCEPTION 'resolution records may only be added for an indeterminate Job';
    END IF;

    IF NEW.decision = 'operation_runs_verified' THEN
        IF NEW.actor_principal_id IS NOT NULL
           OR NEW.duplicate_side_effect_risk_acknowledged
           OR NOT EXISTS (
               SELECT 1
                 FROM jobs job
                 JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id
                   AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts
                   AND attempt.generation=job.generation
                 JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id
                 JOIN reconciliation_work_plan_task_bindings binding ON binding.tenant_id=link.tenant_id
                   AND binding.work_plan_id=link.work_plan_id AND binding.task_id=link.task_id
                 JOIN resource_reconciliations reconciliation ON reconciliation.tenant_id=binding.tenant_id
                   AND reconciliation.id=binding.reconciliation_id AND reconciliation.job_id=job.id
                 JOIN operation_plans plan ON plan.tenant_id=binding.tenant_id
                   AND plan.id=binding.operation_plan_id
                 JOIN work_plans work_plan ON work_plan.tenant_id=binding.tenant_id
                   AND work_plan.id=binding.work_plan_id
                 JOIN work_plan_tasks task ON task.tenant_id=binding.tenant_id
                   AND task.work_plan_id=binding.work_plan_id AND task.id=binding.task_id
                 JOIN resource_execution_ownerships owner ON owner.tenant_id=binding.tenant_id
                   AND owner.resource_id=binding.resource_id AND owner.owner_kind='job'
                   AND owner.job_id=job.id AND owner.job_attempt_number=job.attempts
                   AND owner.job_generation=job.generation AND owner.job_lease_owner=attempt.lease_owner
                   AND owner.state='indeterminate'
                   AND owner.work_plan_id=binding.work_plan_id AND owner.task_id=binding.task_id
                WHERE job.tenant_id=NEW.tenant_id AND job.id=NEW.job_id
                  AND NEW.evidence->>'recovery'='operation_runs_verified'
                  AND NEW.evidence->>'job_id'=job.id::text
                  AND NEW.evidence->>'attempt_number'=job.attempts::text
                  AND NEW.evidence->>'generation'=job.generation::text
                  AND NEW.evidence->>'operation_plan_id'=binding.operation_plan_id::text
                  AND NEW.evidence->>'plan_digest'=binding.plan_digest
                  AND job.status='indeterminate' AND job.kind='resource.interface.mtu.set'
                  AND job.retry_safety='non_replayable'
                  AND attempt.status IN ('indeterminate','lease_lost')
                  AND attempt.external_started_at IS NOT NULL
                  AND plan.status='verified' AND plan.plan_digest=binding.plan_digest
                  AND plan.operation='configure-interface'
                  AND plan.preview_id=binding.preview_id AND plan.preview_revision=binding.preview_revision
                  AND reconciliation.status IN ('executing','indeterminate','verification_pending')
                  AND work_plan.status IN ('in_progress','verification')
                  AND task.task_type='automated' AND task.task_kind='resource.interface.mtu.set'
                  AND task.status IN ('running','indeterminate')
                  AND (
                      SELECT count(*)=2
                         AND count(*) FILTER (WHERE run.plan_id=binding.operation_plan_id AND run.phase='apply' AND run.status='succeeded' AND run.external_started_at IS NOT NULL)=1
                         AND count(*) FILTER (WHERE run.plan_id=binding.operation_plan_id AND run.phase='verify' AND run.status='succeeded' AND run.external_started_at IS NOT NULL)=1
                         AND count(*) FILTER (WHERE run.plan_id<>binding.operation_plan_id OR run.phase NOT IN ('apply','verify') OR run.status<>'succeeded'
                           OR run.external_started_at IS NULL OR run.phase='rollback')=0
                        FROM operation_runs run
                       WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.job_attempt_number=job.attempts
                         AND run.job_generation=job.generation AND run.execution_origin='job'
                  )
                  AND (SELECT count(*) FROM operation_plan_resources target
                        WHERE target.tenant_id=binding.tenant_id AND target.plan_id=binding.operation_plan_id
                          AND target.resource_id=binding.resource_id)=1
                  AND EXISTS (SELECT 1 FROM operation_runs apply_run
                        WHERE apply_run.tenant_id=job.tenant_id AND apply_run.id=(NEW.evidence->>'apply_run_id')::uuid
                          AND apply_run.plan_id=binding.operation_plan_id AND apply_run.job_id=job.id
                          AND apply_run.job_attempt_number=job.attempts AND apply_run.job_generation=job.generation
                          AND apply_run.execution_origin='job' AND apply_run.phase='apply'
                          AND apply_run.status='succeeded' AND apply_run.external_started_at IS NOT NULL)
                  AND EXISTS (SELECT 1 FROM operation_runs verify_run
                        WHERE verify_run.tenant_id=job.tenant_id AND verify_run.id=(NEW.evidence->>'verify_run_id')::uuid
                          AND verify_run.plan_id=binding.operation_plan_id AND verify_run.job_id=job.id
                          AND verify_run.job_attempt_number=job.attempts AND verify_run.job_generation=job.generation
                          AND verify_run.execution_origin='job' AND verify_run.phase='verify'
                          AND verify_run.status='succeeded' AND verify_run.external_started_at IS NOT NULL)
                  AND (SELECT count(*) FROM resource_execution_ownerships current_owner
                        WHERE current_owner.tenant_id=job.tenant_id AND current_owner.job_id=job.id
                          AND current_owner.owner_kind IN ('job','operation'))=1
           ) THEN
            RAISE EXCEPTION 'system recovery requires exact successful Apply and Verify evidence for the current non-replayable MTU Attempt';
        END IF;
    ELSIF NEW.actor_principal_id IS NULL THEN
        RAISE EXCEPTION 'human Job resolutions require an actor Principal';
    END IF;
    RETURN NEW;
END;
$$;
