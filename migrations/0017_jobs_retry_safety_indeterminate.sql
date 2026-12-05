-- Explicit per-kind replay policy, external-effect boundary, indeterminate
-- recovery decisions, and transactional consumer deduplication.

ALTER TABLE jobs
    ADD COLUMN retry_safety text,
    ADD COLUMN manual_retry_authorized boolean NOT NULL DEFAULT false;

ALTER TABLE jobs DROP CONSTRAINT jobs_status_valid;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_valid
    CHECK (status IN ('queued', 'retry_waiting', 'running', 'succeeded', 'failed', 'cancelled', 'indeterminate'));
ALTER TABLE jobs DROP CONSTRAINT jobs_attempts_valid;
ALTER TABLE jobs ADD CONSTRAINT jobs_attempts_valid CHECK (attempts BETWEEN 0 AND 32767);
ALTER TABLE jobs ADD CONSTRAINT jobs_retry_safety_valid
    CHECK (retry_safety IS NULL OR retry_safety IN ('idempotent', 'reconcilable', 'non_replayable'));
ALTER TABLE jobs ADD CONSTRAINT jobs_manual_retry_state_valid
    CHECK (NOT manual_retry_authorized OR status = 'retry_waiting');

ALTER TABLE job_attempts
    ADD COLUMN retry_safety text,
    ADD COLUMN external_started_at timestamptz;
DROP TRIGGER job_attempts_guard_identity ON job_attempts;

-- Any attempt already in progress before this boundary has no trustworthy
-- external-operation marker. Treat it as potentially side-effecting.
UPDATE jobs SET retry_safety = 'non_replayable' WHERE (status = 'running' OR attempts > 0) AND retry_safety IS NULL;
UPDATE job_attempts attempt
   SET retry_safety = COALESCE(job.retry_safety, 'non_replayable'),
       external_started_at = CASE WHEN attempt.status = 'running' THEN attempt.started_at ELSE NULL END
  FROM jobs job
 WHERE job.tenant_id = attempt.tenant_id AND job.id = attempt.job_id;
UPDATE job_attempts SET retry_safety = 'non_replayable' WHERE retry_safety IS NULL;
ALTER TABLE job_attempts ALTER COLUMN retry_safety SET NOT NULL;
ALTER TABLE job_attempts ADD CONSTRAINT job_attempts_retry_safety_valid
    CHECK (retry_safety IN ('idempotent', 'reconcilable', 'non_replayable'));
ALTER TABLE job_attempts DROP CONSTRAINT job_attempts_status_valid;

-- Before this policy existed, a queued Job with attempts > 0 had already
-- failed and been scheduled for replay without a durable side-effect marker.
-- Its previous external effect is therefore unknowable: quarantine it instead
-- of letting a newly registered handler replay it automatically.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM jobs job
         WHERE job.status = 'queued' AND job.attempts > 0
           AND NOT EXISTS (
               SELECT 1 FROM job_attempts attempt
                WHERE attempt.tenant_id = job.tenant_id
                  AND attempt.job_id = job.id
                  AND attempt.attempt_number = job.attempts
                  AND attempt.status = 'retry_scheduled'
           )
    ) THEN
        RAISE EXCEPTION 'legacy queued Job with prior attempts has no matching retry-scheduled Attempt';
    END IF;
END;
$$;

WITH uncertain_jobs AS (
    UPDATE jobs
       SET status = 'indeterminate', updated_at = now(),
           last_error_code = 'legacy_retry_outcome_unknown',
           last_error_message = 'A prior attempt was retried before external-effect tracking existed; outcome requires reconciliation'
     WHERE status = 'queued' AND attempts > 0
     RETURNING tenant_id, id, attempts, generation
), marked_attempts AS (
    UPDATE job_attempts attempt
       SET status = 'indeterminate',
           error_code = 'legacy_retry_outcome_unknown',
           error_message = 'Prior retry outcome is unknown because external-effect tracking did not exist'
      FROM uncertain_jobs job
     WHERE attempt.tenant_id = job.tenant_id
       AND attempt.job_id = job.id
       AND attempt.attempt_number = job.attempts
       AND attempt.status = 'retry_scheduled'
     RETURNING attempt.tenant_id, attempt.job_id
)
INSERT INTO event_outbox
    (id, tenant_id, event_key, event_type, aggregate_type, aggregate_id, payload)
SELECT gen_random_uuid(), job.tenant_id,
       'job:' || job.id::text || ':indeterminate:legacy-migration-0017',
       'job.indeterminate', 'job', job.id,
       jsonb_build_object(
           'job_id', job.id,
           'generation', job.generation,
           'reason', 'legacy_retry_outcome_unknown',
           'retry_safety', 'non_replayable'
       )
  FROM uncertain_jobs job
  JOIN marked_attempts attempt
    ON attempt.tenant_id = job.tenant_id AND attempt.job_id = job.id;

ALTER TABLE jobs ADD CONSTRAINT jobs_retry_safety_consistent
    CHECK ((attempts = 0 OR retry_safety IS NOT NULL) AND (status <> 'indeterminate' OR retry_safety IS NOT NULL));

ALTER TABLE job_attempts DROP CONSTRAINT job_attempts_number_positive;
ALTER TABLE job_attempts ADD CONSTRAINT job_attempts_number_positive CHECK (attempt_number BETWEEN 1 AND 32767);
ALTER TABLE job_attempts ADD CONSTRAINT job_attempts_status_valid
    CHECK (status IN ('running', 'succeeded', 'retry_scheduled', 'failed', 'cancelled', 'lease_lost', 'indeterminate'));

CREATE TABLE job_resolutions (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    job_id uuid NOT NULL,
    actor_principal_id uuid NOT NULL,
    decision text NOT NULL,
    rationale text NOT NULL,
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb,
    duplicate_side_effect_risk_acknowledged boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT job_resolutions_job_same_tenant_fk
        FOREIGN KEY (tenant_id, job_id) REFERENCES jobs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT job_resolutions_actor_same_tenant_fk
        FOREIGN KEY (tenant_id, actor_principal_id) REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT job_resolutions_decision_valid
        CHECK (decision IN ('confirmed_succeeded', 'confirmed_not_applied', 'authorize_replay', 'confirmed_failed')),
    CONSTRAINT job_resolutions_rationale_not_empty CHECK (length(trim(rationale)) BETWEEN 1 AND 2000),
    CONSTRAINT job_resolutions_evidence_object CHECK (jsonb_typeof(evidence) = 'object'),
    CONSTRAINT job_resolutions_replay_risk_ack_valid
        CHECK ((decision = 'authorize_replay') = duplicate_side_effect_risk_acknowledged)
);
CREATE INDEX job_resolutions_job_history_idx
    ON job_resolutions (tenant_id, job_id, created_at DESC, id DESC);

ALTER TABLE event_outbox
    ADD CONSTRAINT event_outbox_tenant_id_id_unique UNIQUE (tenant_id, id);

CREATE TABLE event_consumer_receipts (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    event_id uuid NOT NULL,
    consumer_name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT event_consumer_receipts_event_fk
        FOREIGN KEY (tenant_id, event_id) REFERENCES event_outbox (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT event_consumer_receipts_name_not_empty CHECK (length(trim(consumer_name)) BETWEEN 1 AND 150),
    CONSTRAINT event_consumer_receipts_unique UNIQUE (tenant_id, consumer_name, event_id)
);
CREATE INDEX event_consumer_receipts_event_idx
    ON event_consumer_receipts (tenant_id, event_id);

-- Freeze the declared policy once a Job has been claimed. It may be assigned
-- only on the first claim, and never loosened by a later deployment.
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
       OR NEW.retry_safety IS DISTINCT FROM OLD.retry_safety
       OR NEW.started_at IS DISTINCT FROM OLD.started_at THEN
        RAISE EXCEPTION 'job attempt identity is immutable';
    END IF;
    IF OLD.external_started_at IS NOT NULL
       AND NEW.external_started_at IS DISTINCT FROM OLD.external_started_at THEN
        RAISE EXCEPTION 'external operation start marker is immutable';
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

CREATE FUNCTION job_resolutions_guard_state()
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
CREATE TRIGGER job_resolutions_guard_state
    BEFORE INSERT ON job_resolutions
    FOR EACH ROW EXECUTE FUNCTION job_resolutions_guard_state();

CREATE FUNCTION job_resolutions_reject_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'job resolution history is append-only';
END;
$$;
CREATE TRIGGER job_resolutions_reject_mutation
    BEFORE UPDATE OR DELETE ON job_resolutions
    FOR EACH ROW EXECUTE FUNCTION job_resolutions_reject_mutation();
CREATE TRIGGER job_resolutions_reject_truncate
    BEFORE TRUNCATE ON job_resolutions
    FOR EACH STATEMENT EXECUTE FUNCTION job_resolutions_reject_mutation();

CREATE FUNCTION event_consumer_receipts_reject_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'event consumer receipts are append-only';
END;
$$;
CREATE TRIGGER event_consumer_receipts_reject_mutation
    BEFORE UPDATE OR DELETE ON event_consumer_receipts
    FOR EACH ROW EXECUTE FUNCTION event_consumer_receipts_reject_mutation();
CREATE TRIGGER event_consumer_receipts_reject_truncate
    BEFORE TRUNCATE ON event_consumer_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION event_consumer_receipts_reject_mutation();
