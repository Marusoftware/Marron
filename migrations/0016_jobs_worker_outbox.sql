-- Phase 3.1 durable Job execution and transactional event outbox foundation.
--
-- A Job lease is fenced by both an opaque per-claim owner UUID and a
-- monotonically increasing generation. The database clock is authoritative.
-- Existing Discovery Authorization leases are intentionally not migrated by
-- this change: their UUID-owner checks and observation writes remain intact.

CREATE TABLE jobs (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'queued',
    priority integer NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    max_attempts smallint NOT NULL DEFAULT 5,
    attempts smallint NOT NULL DEFAULT 0,
    idempotency_key text,
    requested_by_principal_id uuid,
    cancel_requested_at timestamptz,
    lease_owner uuid,
    lease_until timestamptz,
    generation bigint NOT NULL DEFAULT 0,
    result jsonb,
    last_error_code text,
    last_error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    completed_at timestamptz,
    CONSTRAINT jobs_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT jobs_requester_same_tenant_fk
        FOREIGN KEY (tenant_id, requested_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT jobs_kind_not_empty CHECK (length(trim(kind)) BETWEEN 1 AND 100),
    CONSTRAINT jobs_payload_object CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT jobs_status_valid CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    CONSTRAINT jobs_priority_valid CHECK (priority BETWEEN -100 AND 100),
    CONSTRAINT jobs_attempt_limit_valid CHECK (max_attempts BETWEEN 1 AND 25),
    CONSTRAINT jobs_attempts_valid CHECK (attempts BETWEEN 0 AND max_attempts),
    CONSTRAINT jobs_generation_nonnegative CHECK (generation >= 0),
    CONSTRAINT jobs_idempotency_key_not_blank
        CHECK (idempotency_key IS NULL OR length(trim(idempotency_key)) BETWEEN 1 AND 255),
    CONSTRAINT jobs_error_code_not_blank
        CHECK (last_error_code IS NULL OR length(trim(last_error_code)) > 0),
    CONSTRAINT jobs_lease_consistent CHECK (
        (status = 'running' AND lease_owner IS NOT NULL AND lease_until IS NOT NULL)
        OR (status <> 'running' AND lease_owner IS NULL AND lease_until IS NULL)
    ),
    CONSTRAINT jobs_completion_consistent CHECK (
        (status IN ('succeeded', 'failed', 'cancelled')) = (completed_at IS NOT NULL)
    ),
    CONSTRAINT jobs_started_consistent CHECK ((attempts = 0) = (started_at IS NULL)),
    CONSTRAINT jobs_result_object CHECK (result IS NULL OR jsonb_typeof(result) = 'object')
);

CREATE UNIQUE INDEX jobs_tenant_idempotency_unique_idx
    ON jobs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX jobs_queued_claim_idx
    ON jobs (priority DESC, available_at, created_at, id)
    WHERE status = 'queued';

CREATE INDEX jobs_expired_lease_idx
    ON jobs (lease_until, priority DESC, created_at, id)
    WHERE status = 'running';

CREATE INDEX jobs_tenant_created_idx
    ON jobs (tenant_id, created_at DESC, id DESC);

CREATE TABLE job_attempts (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    job_id uuid NOT NULL,
    attempt_number smallint NOT NULL,
    lease_owner uuid NOT NULL,
    generation bigint NOT NULL,
    status text NOT NULL DEFAULT 'running',
    result jsonb,
    error_code text,
    error_message text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CONSTRAINT job_attempts_job_same_tenant_fk
        FOREIGN KEY (tenant_id, job_id)
        REFERENCES jobs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT job_attempts_number_positive CHECK (attempt_number BETWEEN 1 AND 25),
    CONSTRAINT job_attempts_generation_positive CHECK (generation > 0),
    CONSTRAINT job_attempts_status_valid
        CHECK (status IN ('running', 'succeeded', 'retry_scheduled', 'failed', 'cancelled', 'lease_lost')),
    CONSTRAINT job_attempts_completion_consistent CHECK
        ((status = 'running') = (finished_at IS NULL)),
    CONSTRAINT job_attempts_result_object CHECK (result IS NULL OR jsonb_typeof(result) = 'object'),
    CONSTRAINT job_attempts_error_code_not_blank
        CHECK (error_code IS NULL OR length(trim(error_code)) > 0),
    CONSTRAINT job_attempts_tenant_job_number_unique UNIQUE (tenant_id, job_id, attempt_number),
    CONSTRAINT job_attempts_tenant_job_generation_unique UNIQUE (tenant_id, job_id, generation)
);

CREATE INDEX job_attempts_job_history_idx
    ON job_attempts (tenant_id, job_id, attempt_number DESC);

CREATE TABLE event_outbox (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    event_key text NOT NULL,
    event_type text NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id uuid NOT NULL,
    payload jsonb NOT NULL,
    available_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0,
    lease_owner uuid,
    lease_until timestamptz,
    generation bigint NOT NULL DEFAULT 0,
    delivered_at timestamptz,
    last_error_code text,
    last_error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT event_outbox_event_key_unique UNIQUE (tenant_id, event_key),
    CONSTRAINT event_outbox_event_key_not_empty CHECK (length(trim(event_key)) BETWEEN 1 AND 255),
    CONSTRAINT event_outbox_event_type_not_empty CHECK (length(trim(event_type)) BETWEEN 1 AND 150),
    CONSTRAINT event_outbox_aggregate_type_not_empty CHECK (length(trim(aggregate_type)) BETWEEN 1 AND 100),
    CONSTRAINT event_outbox_payload_object CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT event_outbox_attempts_nonnegative CHECK (attempts >= 0),
    CONSTRAINT event_outbox_generation_nonnegative CHECK (generation >= 0),
    CONSTRAINT event_outbox_lease_consistent CHECK
        ((lease_owner IS NULL) = (lease_until IS NULL)),
    CONSTRAINT event_outbox_delivered_not_leased CHECK
        (delivered_at IS NULL OR lease_owner IS NULL),
    CONSTRAINT event_outbox_error_code_not_blank
        CHECK (last_error_code IS NULL OR length(trim(last_error_code)) > 0)
);

CREATE INDEX event_outbox_pending_idx
    ON event_outbox (available_at, created_at, id)
    WHERE delivered_at IS NULL AND lease_owner IS NULL;

CREATE INDEX event_outbox_expired_lease_idx
    ON event_outbox (lease_until, created_at, id)
    WHERE delivered_at IS NULL AND lease_owner IS NOT NULL;

CREATE INDEX event_outbox_tenant_created_idx
    ON event_outbox (tenant_id, created_at DESC, id DESC);

-- Immutable identity and payload fields keep event keys and attempt history
-- stable while allowing delivery / outcome fields to advance.
CREATE FUNCTION jobs_guard_attempt_identity()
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

CREATE FUNCTION jobs_guard_outbox_payload()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF OLD.delivered_at IS NOT NULL THEN
        RAISE EXCEPTION 'delivered outbox event is immutable';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.event_key IS DISTINCT FROM OLD.event_key
       OR NEW.event_type IS DISTINCT FROM OLD.event_type
       OR NEW.aggregate_type IS DISTINCT FROM OLD.aggregate_type
       OR NEW.aggregate_id IS DISTINCT FROM OLD.aggregate_id
       OR NEW.payload IS DISTINCT FROM OLD.payload
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'outbox event identity and payload are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER event_outbox_guard_payload
    BEFORE UPDATE ON event_outbox
    FOR EACH ROW EXECUTE FUNCTION jobs_guard_outbox_payload();

CREATE FUNCTION jobs_guard_terminal_state()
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

CREATE TRIGGER jobs_guard_terminal_state
    BEFORE UPDATE ON jobs
    FOR EACH ROW EXECUTE FUNCTION jobs_guard_terminal_state();
