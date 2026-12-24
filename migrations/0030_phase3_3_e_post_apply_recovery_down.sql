DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM job_resolutions WHERE decision='operation_runs_verified') THEN
        RAISE EXCEPTION 'cannot roll back verified Operation Run recovery history';
    END IF;
END;
$$;

ALTER TABLE job_resolutions
    DROP CONSTRAINT job_resolutions_decision_valid,
    ADD CONSTRAINT job_resolutions_decision_valid
        CHECK (decision IN ('confirmed_succeeded','confirmed_not_applied','authorize_replay','confirmed_failed'));
ALTER TABLE job_resolutions ALTER COLUMN actor_principal_id SET NOT NULL;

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
               AND resolution.decision = CASE NEW.status
                   WHEN 'succeeded' THEN 'confirmed_succeeded'
                   WHEN 'failed' THEN 'confirmed_failed'
                   WHEN 'retry_waiting' THEN resolution.decision
                   ELSE ''
               END
               AND (NEW.status <> 'retry_waiting'
                    OR resolution.decision IN ('confirmed_not_applied', 'authorize_replay'))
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
    RETURN NEW;
END;
$$;
