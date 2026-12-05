DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM jobs WHERE status = 'indeterminate') THEN
        RAISE EXCEPTION 'cannot downgrade while Jobs remain indeterminate; reconcile or explicitly resolve them first';
    END IF;
    IF EXISTS (SELECT 1 FROM jobs WHERE status = 'retry_waiting' AND attempts > 0) THEN
        RAISE EXCEPTION 'cannot downgrade while attempted Jobs are waiting for a safety-reviewed retry';
    END IF;
    IF EXISTS (SELECT 1 FROM jobs WHERE attempts > max_attempts)
       OR EXISTS (SELECT 1 FROM job_attempts WHERE attempt_number > 25) THEN
        RAISE EXCEPTION 'cannot downgrade while manually authorized retries exceed the original attempt limit';
    END IF;
END;
$$;

DROP TRIGGER job_attempts_guard_identity ON job_attempts;
UPDATE job_attempts attempt
   SET status = 'lease_lost'
  FROM jobs job
 WHERE attempt.tenant_id = job.tenant_id
   AND attempt.job_id = job.id
   AND attempt.status = 'indeterminate'
   AND job.status <> 'indeterminate';
UPDATE jobs
   SET status = 'queued', manual_retry_authorized = false
 WHERE status = 'retry_waiting' AND attempts = 0;

DROP TRIGGER event_consumer_receipts_reject_truncate ON event_consumer_receipts;
DROP TRIGGER event_consumer_receipts_reject_mutation ON event_consumer_receipts;
DROP FUNCTION event_consumer_receipts_reject_mutation();
DROP TABLE event_consumer_receipts;
ALTER TABLE event_outbox DROP CONSTRAINT event_outbox_tenant_id_id_unique;
DROP TRIGGER job_resolutions_guard_state ON job_resolutions;
DROP FUNCTION job_resolutions_guard_state();
DROP TRIGGER job_resolutions_reject_truncate ON job_resolutions;
DROP TRIGGER job_resolutions_reject_mutation ON job_resolutions;
DROP FUNCTION job_resolutions_reject_mutation();
DROP TABLE job_resolutions;

-- Restore the original Phase 3.1 immutability guards.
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
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION jobs_guard_attempt_identity()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.job_id IS DISTINCT FROM OLD.job_id
       OR NEW.attempt_number IS DISTINCT FROM OLD.attempt_number
       OR NEW.lease_owner IS DISTINCT FROM OLD.lease_owner
       OR NEW.generation IS DISTINCT FROM OLD.generation
       OR NEW.started_at IS DISTINCT FROM OLD.started_at THEN
        RAISE EXCEPTION 'job attempt identity is immutable';
    END IF;
    IF OLD.status <> 'running' THEN
        RAISE EXCEPTION 'completed job attempts are immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER job_attempts_guard_identity
    BEFORE UPDATE ON job_attempts
    FOR EACH ROW EXECUTE FUNCTION jobs_guard_attempt_identity();

ALTER TABLE job_attempts DROP CONSTRAINT job_attempts_status_valid;
ALTER TABLE job_attempts ADD CONSTRAINT job_attempts_status_valid
    CHECK (status IN ('running', 'succeeded', 'retry_scheduled', 'failed', 'cancelled', 'lease_lost'));
ALTER TABLE job_attempts DROP CONSTRAINT job_attempts_retry_safety_valid;
ALTER TABLE job_attempts DROP COLUMN external_started_at;
ALTER TABLE job_attempts DROP COLUMN retry_safety;
ALTER TABLE job_attempts DROP CONSTRAINT job_attempts_number_positive;
ALTER TABLE job_attempts ADD CONSTRAINT job_attempts_number_positive CHECK (attempt_number BETWEEN 1 AND 25);

ALTER TABLE jobs DROP CONSTRAINT jobs_manual_retry_state_valid;
ALTER TABLE jobs DROP CONSTRAINT jobs_retry_safety_consistent;
ALTER TABLE jobs DROP CONSTRAINT jobs_retry_safety_valid;
ALTER TABLE jobs DROP CONSTRAINT jobs_status_valid;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_valid
    CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled'));
ALTER TABLE jobs DROP CONSTRAINT jobs_attempts_valid;
ALTER TABLE jobs ADD CONSTRAINT jobs_attempts_valid CHECK (attempts BETWEEN 0 AND max_attempts);
ALTER TABLE jobs DROP COLUMN manual_retry_authorized;
ALTER TABLE jobs DROP COLUMN retry_safety;
