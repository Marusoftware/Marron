-- Phase 3.3-B: stable Device Plan Request identity and fenced Worker intake.
-- The Worker only creates a durable Reconciliation. It never creates an
-- Operation Plan, WorkPlan Task, Job, or Device Agent command.

ALTER TABLE device_plan_requests
    ADD COLUMN request_fingerprint char(64),
    ADD COLUMN claim_owner uuid,
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN claim_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN claimed_at timestamptz,
    ADD COLUMN completed_at timestamptz,
    ADD COLUMN resource_reconciliation_id uuid,
    ADD COLUMN result_code text,
    ADD COLUMN result_message text,
    ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp();

-- Requests created before the fingerprint / fencing contract cannot safely
-- be claimed. Preserve them as durable failed records instead of silently
-- processing mutable or unkeyed legacy work.
UPDATE device_plan_requests
   SET status = 'failed',
       claim_owner = NULL,
       lease_until = NULL,
       completed_at = clock_timestamp(),
       result_code = 'legacy_request_requires_resubmission',
       result_message = 'This request predates Phase 3.3-B request fingerprinting and fenced intake. Re-submit from current Drift evidence.',
       updated_at = clock_timestamp()
 WHERE request_fingerprint IS NULL
   AND status IN ('pending', 'claimed', 'completed');

UPDATE device_plan_requests
   SET result_code = COALESCE(result_code, 'legacy_request_failed'),
       result_message = COALESCE(result_message, 'This legacy request was already marked failed before Phase 3.3-B.'),
       completed_at = COALESCE(completed_at, clock_timestamp()),
       updated_at = clock_timestamp()
 WHERE status = 'failed';

ALTER TABLE device_plan_requests
    DROP CONSTRAINT device_plan_requests_status_valid,
    ADD CONSTRAINT device_plan_requests_status_valid
        CHECK (status IN ('pending', 'claimed', 'completed', 'deduplicated', 'deferred', 'failed')),
    ADD CONSTRAINT device_plan_requests_fingerprint_valid
        CHECK (request_fingerprint IS NULL OR request_fingerprint ~ '^[0-9a-f]{64}$'),
    ADD CONSTRAINT device_plan_requests_claim_generation_nonnegative
        CHECK (claim_generation >= 0),
    ADD CONSTRAINT device_plan_requests_claim_consistent
        CHECK (
            (status = 'claimed' AND claim_owner IS NOT NULL AND lease_until IS NOT NULL)
            OR
            (status <> 'claimed' AND claim_owner IS NULL AND lease_until IS NULL)
        ),
    ADD CONSTRAINT device_plan_requests_result_pair
        CHECK ((result_code IS NULL) = (result_message IS NULL)),
    ADD CONSTRAINT device_plan_requests_failed_has_reason
        CHECK (status <> 'failed' OR (result_code IS NOT NULL AND result_message IS NOT NULL)),
    ADD CONSTRAINT device_plan_requests_deferred_has_reason
        CHECK (status <> 'deferred' OR (result_code IS NOT NULL AND result_message IS NOT NULL AND completed_at IS NULL)),
    ADD CONSTRAINT device_plan_requests_reconciliation_result
        CHECK (
            (status IN ('completed', 'deduplicated') AND resource_reconciliation_id IS NOT NULL)
            OR
            (status NOT IN ('completed', 'deduplicated') AND resource_reconciliation_id IS NULL)
        ),
    ADD CONSTRAINT device_plan_requests_reconciliation_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_reconciliation_id)
        REFERENCES resource_reconciliations (tenant_id, id) ON DELETE RESTRICT;

CREATE UNIQUE INDEX device_plan_requests_fingerprint_unique
    ON device_plan_requests (tenant_id, request_fingerprint)
    WHERE request_fingerprint IS NOT NULL;
CREATE INDEX device_plan_requests_pending_claim_idx
    ON device_plan_requests (created_at, id)
    WHERE status = 'pending';
CREATE INDEX device_plan_requests_expired_claim_idx
    ON device_plan_requests (lease_until, created_at, id)
    WHERE status = 'claimed';
CREATE INDEX device_plan_requests_deferred_claim_idx
    ON device_plan_requests (created_at, id, tenant_id, resource_id)
    WHERE status = 'deferred';
CREATE INDEX device_plan_requests_reconciliation_idx
    ON device_plan_requests (tenant_id, resource_reconciliation_id)
    WHERE resource_reconciliation_id IS NOT NULL;

-- Keep the captured identity immutable while permitting only monotonic claim
-- generation changes and one terminal result link.
CREATE OR REPLACE FUNCTION device_plan_requests_guard_source()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP IN ('DELETE', 'TRUNCATE') THEN
        RAISE EXCEPTION 'Device Plan Request source evidence is immutable';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.resource_id IS DISTINCT FROM OLD.resource_id
       OR NEW.drift_candidate_id IS DISTINCT FROM OLD.drift_candidate_id
       OR NEW.requested_by_principal_id IS DISTINCT FROM OLD.requested_by_principal_id
       OR NEW.request_payload IS DISTINCT FROM OLD.request_payload
       OR NEW.created_at IS DISTINCT FROM OLD.created_at
       OR (OLD.request_fingerprint IS NOT NULL
           AND NEW.request_fingerprint IS DISTINCT FROM OLD.request_fingerprint) THEN
        RAISE EXCEPTION 'Device Plan Request source evidence and identity are immutable'
            USING ERRCODE = '23514';
    END IF;
    IF OLD.resource_reconciliation_id IS NOT NULL
       AND NEW.resource_reconciliation_id IS DISTINCT FROM OLD.resource_reconciliation_id THEN
        RAISE EXCEPTION 'Device Plan Request Reconciliation link is immutable once set'
            USING ERRCODE = '23514';
    END IF;
    IF NEW.claim_generation < OLD.claim_generation THEN
        RAISE EXCEPTION 'Device Plan Request claim generation cannot decrease'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION device_plan_requests_guard_lifecycle()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status IN ('completed', 'deduplicated', 'failed') THEN
        IF NEW.status IS DISTINCT FROM OLD.status
           OR NEW.claim_generation IS DISTINCT FROM OLD.claim_generation
           OR NEW.resource_reconciliation_id IS DISTINCT FROM OLD.resource_reconciliation_id
           OR NEW.result_code IS DISTINCT FROM OLD.result_code
           OR NEW.result_message IS DISTINCT FROM OLD.result_message THEN
            RAISE EXCEPTION 'Device Plan Request terminal result is immutable'
                USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.claim_generation = OLD.claim_generation + 1 THEN
        IF NEW.status <> 'claimed'
           OR NEW.claim_owner IS NULL
           OR NEW.lease_until IS NULL
           OR NEW.lease_until <= clock_timestamp() THEN
            RAISE EXCEPTION 'Device Plan Request claim requires a live owner lease'
                USING ERRCODE = '23514';
        END IF;
        IF OLD.status = 'claimed' AND OLD.lease_until > clock_timestamp() THEN
            RAISE EXCEPTION 'Device Plan Request live claim cannot be stolen'
                USING ERRCODE = '23514';
        END IF;
    ELSIF NEW.claim_generation IS DISTINCT FROM OLD.claim_generation THEN
        RAISE EXCEPTION 'Device Plan Request claim generation must increment exactly once'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.status = 'pending' AND NEW.status NOT IN ('pending', 'claimed', 'failed') THEN
        RAISE EXCEPTION 'invalid Device Plan Request transition from pending to %', NEW.status
            USING ERRCODE = '23514';
    END IF;
    IF OLD.status = 'claimed' AND NEW.status NOT IN ('claimed', 'completed', 'deduplicated', 'deferred', 'failed') THEN
        RAISE EXCEPTION 'invalid Device Plan Request transition from claimed to %', NEW.status
            USING ERRCODE = '23514';
    END IF;
    IF OLD.status = 'deferred' AND NEW.status NOT IN ('deferred', 'claimed', 'failed') THEN
        RAISE EXCEPTION 'invalid Device Plan Request transition from deferred to %', NEW.status
            USING ERRCODE = '23514';
    END IF;
    IF NEW.status <> 'claimed' AND (NEW.claim_owner IS NOT NULL OR NEW.lease_until IS NOT NULL) THEN
        RAISE EXCEPTION 'terminal Device Plan Request cannot retain a Worker lease'
            USING ERRCODE = '23514';
    END IF;
    IF NEW.status = 'claimed' AND (NEW.claim_owner IS NULL OR NEW.lease_until IS NULL) THEN
        RAISE EXCEPTION 'claimed Device Plan Request requires an owner and lease'
            USING ERRCODE = '23514';
    END IF;
    IF NEW.status IN ('completed', 'deduplicated') AND NEW.resource_reconciliation_id IS NULL THEN
        RAISE EXCEPTION 'completed Device Plan Request requires a Reconciliation link'
            USING ERRCODE = '23514';
    END IF;
    IF NEW.status = 'failed' AND (NEW.result_code IS NULL OR NEW.result_message IS NULL) THEN
        RAISE EXCEPTION 'failed Device Plan Request requires a durable reason'
            USING ERRCODE = '23514';
    END IF;
    IF NEW.status = 'deferred'
       AND (NEW.result_code IS NULL OR NEW.result_message IS NULL
            OR NEW.completed_at IS NOT NULL OR NEW.resource_reconciliation_id IS NOT NULL) THEN
        RAISE EXCEPTION 'deferred Device Plan Request requires a durable conflict reason and no completion link'
            USING ERRCODE = '23514';
    END IF;
    IF (NEW.result_code IS NULL) <> (NEW.result_message IS NULL) THEN
        RAISE EXCEPTION 'Device Plan Request result code and message must be paired'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER device_plan_requests_guard_lifecycle
    BEFORE UPDATE ON device_plan_requests
    FOR EACH ROW EXECUTE FUNCTION device_plan_requests_guard_lifecycle();