DROP TRIGGER device_plan_requests_guard_lifecycle ON device_plan_requests;
DROP FUNCTION device_plan_requests_guard_lifecycle();
UPDATE device_plan_requests
   SET status='pending', result_code=NULL, result_message=NULL, completed_at=NULL
 WHERE status='deferred';
DROP INDEX device_plan_requests_reconciliation_idx;
DROP INDEX device_plan_requests_deferred_claim_idx;
DROP INDEX device_plan_requests_expired_claim_idx;
DROP INDEX device_plan_requests_pending_claim_idx;
DROP INDEX device_plan_requests_fingerprint_unique;
UPDATE device_plan_requests SET status='completed' WHERE status='deduplicated';

ALTER TABLE device_plan_requests
    DROP CONSTRAINT device_plan_requests_reconciliation_same_tenant_fk,
    DROP CONSTRAINT device_plan_requests_reconciliation_result,
    DROP CONSTRAINT device_plan_requests_deferred_has_reason,
    DROP CONSTRAINT device_plan_requests_failed_has_reason,
    DROP CONSTRAINT device_plan_requests_result_pair,
    DROP CONSTRAINT device_plan_requests_claim_consistent,
    DROP CONSTRAINT device_plan_requests_claim_generation_nonnegative,
    DROP CONSTRAINT device_plan_requests_fingerprint_valid,
    DROP CONSTRAINT device_plan_requests_status_valid,
    ADD CONSTRAINT device_plan_requests_status_valid
        CHECK (status IN ('pending', 'claimed', 'completed', 'failed')),
    DROP COLUMN updated_at,
    DROP COLUMN result_message,
    DROP COLUMN result_code,
    DROP COLUMN resource_reconciliation_id,
    DROP COLUMN completed_at,
    DROP COLUMN claimed_at,
    DROP COLUMN claim_generation,
    DROP COLUMN lease_until,
    DROP COLUMN claim_owner,
    DROP COLUMN request_fingerprint;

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
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'Device Plan Request source evidence and identity are immutable'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;