-- Phase 3.3-A: immutable source binding and a tenant-scoped Reconciliation
-- aggregate. State history, Audit, and Outbox are written by the same database
-- transition trigger so they cannot be committed independently.

ALTER TABLE resource_desired_states
    ALTER COLUMN version TYPE bigint USING version::bigint;

ALTER TABLE drift_candidates
    ADD CONSTRAINT drift_candidates_tenant_resource_id_unique
        UNIQUE (tenant_id, resource_id, id),
    ADD CONSTRAINT drift_candidates_tenant_resource_source_unique
        UNIQUE (tenant_id, resource_id, id, observation_id, snapshot_id);

ALTER TABLE device_plan_requests
    ADD CONSTRAINT device_plan_requests_resource_drift_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id, drift_candidate_id)
        REFERENCES drift_candidates (tenant_id, resource_id, id) ON DELETE RESTRICT,
    ADD CONSTRAINT device_plan_requests_tenant_resource_request_drift_requester_unique
        UNIQUE (tenant_id, resource_id, id, drift_candidate_id, requested_by_principal_id);

ALTER TABLE device_observations
    ADD CONSTRAINT device_observations_tenant_resource_authorization_unique
        UNIQUE (tenant_id, resource_id, id, authorization_id);

ALTER TABLE device_snapshots
    ADD CONSTRAINT device_snapshots_tenant_resource_observation_unique
        UNIQUE (tenant_id, resource_id, observation_id, id);

ALTER TABLE resource_desired_states
    ADD CONSTRAINT resource_desired_states_tenant_resource_identity_unique
        UNIQUE (tenant_id, resource_id, id);

ALTER TABLE discovery_authorizations
    ADD CONSTRAINT discovery_authorizations_tenant_resource_identity_unique
        UNIQUE (tenant_id, resource_id, id);

-- A Device Plan Request may advance through its existing status lifecycle,
-- but its captured request identity and source payload are immutable evidence.
CREATE FUNCTION device_plan_requests_guard_source()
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

CREATE TRIGGER device_plan_requests_guard_source
    BEFORE UPDATE OR DELETE ON device_plan_requests
    FOR EACH ROW EXECUTE FUNCTION device_plan_requests_guard_source();
CREATE TRIGGER device_plan_requests_reject_truncate
    BEFORE TRUNCATE ON device_plan_requests
    FOR EACH STATEMENT EXECUTE FUNCTION device_plan_requests_guard_source();

CREATE TABLE resource_reconciliations (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    device_plan_request_id uuid NOT NULL,
    drift_candidate_id uuid NOT NULL,
    source_observation_id uuid NOT NULL,
    source_snapshot_id uuid NOT NULL,
    desired_state_id uuid NOT NULL,
    desired_state_version bigint NOT NULL,
    desired_state_digest char(64) NOT NULL,
    desired_state_snapshot jsonb NOT NULL,
    source_path text NOT NULL,
    desired_value jsonb NOT NULL,
    observed_value jsonb NOT NULL,
    discovery_authorization_id uuid NOT NULL,
    discovery_adapter_id text NOT NULL,
    authorization_fingerprint char(64) NOT NULL,
    requested_by_principal_id uuid NOT NULL,
    source_request_payload jsonb NOT NULL,
    request_fingerprint char(64) NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    revision bigint NOT NULL DEFAULT 1,
    plan_id uuid,
    plan_digest char(64),
    work_plan_id uuid,
    work_plan_task_id uuid,
    job_id uuid,
    last_transition_principal_id uuid NOT NULL,
    transition_metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT resource_reconciliations_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_request_source_fk
        FOREIGN KEY (
            tenant_id, resource_id, device_plan_request_id,
            drift_candidate_id, requested_by_principal_id
        ) REFERENCES device_plan_requests (
            tenant_id, resource_id, id, drift_candidate_id, requested_by_principal_id
        ) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_drift_source_fk
        FOREIGN KEY (
            tenant_id, resource_id, drift_candidate_id,
            source_observation_id, source_snapshot_id
        ) REFERENCES drift_candidates (
            tenant_id, resource_id, id, observation_id, snapshot_id
        ) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_observation_authorization_fk
        FOREIGN KEY (
            tenant_id, resource_id, source_observation_id, discovery_authorization_id
        ) REFERENCES device_observations (
            tenant_id, resource_id, id, authorization_id
        ) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_snapshot_source_fk
        FOREIGN KEY (
            tenant_id, resource_id, source_observation_id, source_snapshot_id
        ) REFERENCES device_snapshots (
            tenant_id, resource_id, observation_id, id
        ) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_desired_state_fk
        FOREIGN KEY (tenant_id, resource_id, desired_state_id)
        REFERENCES resource_desired_states (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_authorization_fk
        FOREIGN KEY (tenant_id, resource_id, discovery_authorization_id)
        REFERENCES discovery_authorizations (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_requester_fk
        FOREIGN KEY (tenant_id, requested_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_transition_actor_fk
        FOREIGN KEY (tenant_id, last_transition_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_task_requires_work_plan
        CHECK (work_plan_task_id IS NULL OR work_plan_id IS NOT NULL),
    CONSTRAINT resource_reconciliations_task_fk
        FOREIGN KEY (tenant_id, work_plan_id, work_plan_task_id)
        REFERENCES work_plan_tasks (tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_job_fk
        FOREIGN KEY (tenant_id, job_id)
        REFERENCES jobs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_reconciliations_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT resource_reconciliations_request_unique UNIQUE (tenant_id, device_plan_request_id),
    CONSTRAINT resource_reconciliations_state_valid CHECK (status IN (
        'pending', 'processing', 'plan_ready', 'awaiting_approval',
        'ready_to_execute', 'executing', 'verification_pending', 'converged',
        'conflict', 'unsupported', 'failed', 'indeterminate', 'superseded', 'cancelled'
    )),
    CONSTRAINT resource_reconciliations_revision_positive CHECK (revision > 0),
    CONSTRAINT resource_reconciliations_desired_version_positive CHECK (desired_state_version > 0),
    CONSTRAINT resource_reconciliations_digests_valid CHECK (
        desired_state_digest ~ '^[0-9a-f]{64}$'
        AND authorization_fingerprint ~ '^[0-9a-f]{64}$'
        AND request_fingerprint ~ '^[0-9a-f]{64}$'
        AND (plan_digest IS NULL OR plan_digest ~ '^[0-9a-f]{64}$')
    ),
    CONSTRAINT resource_reconciliations_snapshot_shapes CHECK (
        jsonb_typeof(desired_state_snapshot) = 'object'
        AND jsonb_typeof(source_request_payload) = 'object'
        AND jsonb_typeof(transition_metadata) = 'object'
    ),
    CONSTRAINT resource_reconciliations_path_valid CHECK (length(trim(source_path)) BETWEEN 1 AND 1024),
    CONSTRAINT resource_reconciliations_plan_digest_pair CHECK ((plan_id IS NULL) = (plan_digest IS NULL))
);

CREATE INDEX resource_reconciliations_tenant_resource_history_idx
    ON resource_reconciliations (tenant_id, resource_id, created_at DESC, id DESC);
CREATE INDEX resource_reconciliations_tenant_state_idx
    ON resource_reconciliations (tenant_id, status, updated_at DESC);

-- Indeterminate remains active because Resource ownership and human
-- resolution may still be in progress. Conflict and all terminal outcomes
-- release the one-active-case slot.
CREATE UNIQUE INDEX resource_reconciliations_one_active_resource_idx
    ON resource_reconciliations (tenant_id, resource_id)
    WHERE status IN (
        'pending', 'processing', 'plan_ready', 'awaiting_approval',
        'ready_to_execute', 'executing', 'verification_pending', 'indeterminate'
    );

CREATE TABLE reconciliation_state_transitions (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    reconciliation_id uuid NOT NULL,
    revision bigint NOT NULL,
    from_state text,
    to_state text NOT NULL,
    actor_principal_id uuid NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT reconciliation_state_transitions_parent_fk
        FOREIGN KEY (tenant_id, reconciliation_id)
        REFERENCES resource_reconciliations (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_state_transitions_actor_fk
        FOREIGN KEY (tenant_id, actor_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_state_transitions_revision_unique
        UNIQUE (tenant_id, reconciliation_id, revision),
    CONSTRAINT reconciliation_state_transitions_revision_positive CHECK (revision > 0),
    CONSTRAINT reconciliation_state_transitions_state_valid CHECK (
        to_state IN (
            'pending', 'processing', 'plan_ready', 'awaiting_approval',
            'ready_to_execute', 'executing', 'verification_pending', 'converged',
            'conflict', 'unsupported', 'failed', 'indeterminate', 'superseded', 'cancelled'
        )
        AND (from_state IS NULL OR from_state IN (
            'pending', 'processing', 'plan_ready', 'awaiting_approval',
            'ready_to_execute', 'executing', 'verification_pending', 'converged',
            'conflict', 'unsupported', 'failed', 'indeterminate', 'superseded', 'cancelled'
        ))
    ),
    CONSTRAINT reconciliation_state_transitions_metadata_object
        CHECK (jsonb_typeof(metadata) = 'object'),
    CONSTRAINT reconciliation_state_transitions_initial_valid
        CHECK ((revision = 1 AND from_state IS NULL AND to_state = 'pending')
            OR (revision > 1 AND from_state IS NOT NULL))
);

CREATE INDEX reconciliation_state_transitions_history_idx
    ON reconciliation_state_transitions (tenant_id, reconciliation_id, revision);

CREATE FUNCTION reconciliation_transition_allowed(old_state text, new_state text)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE old_state
        WHEN 'pending' THEN new_state IN ('processing', 'conflict', 'unsupported', 'failed', 'superseded', 'cancelled')
        WHEN 'processing' THEN new_state IN ('plan_ready', 'conflict', 'unsupported', 'failed', 'superseded', 'cancelled')
        WHEN 'plan_ready' THEN new_state IN ('awaiting_approval', 'ready_to_execute', 'conflict', 'unsupported', 'failed', 'superseded', 'cancelled')
        WHEN 'awaiting_approval' THEN new_state IN ('ready_to_execute', 'conflict', 'failed', 'superseded', 'cancelled')
        WHEN 'ready_to_execute' THEN new_state IN ('executing', 'conflict', 'failed', 'superseded', 'cancelled')
        -- Convergence is disabled in 3.3-A. A later increment may enable it
        -- only when it also persists and validates a fresh successful
        -- Observation / Snapshot against the captured Desired State revision.
        WHEN 'executing' THEN new_state IN ('verification_pending', 'conflict', 'failed', 'indeterminate', 'superseded')
        WHEN 'verification_pending' THEN new_state IN ('conflict', 'failed', 'indeterminate', 'superseded')
        WHEN 'indeterminate' THEN new_state IN ('verification_pending', 'failed', 'conflict', 'superseded')
        ELSE false
    END
$$;

CREATE FUNCTION reconciliation_guard_write()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'pending' OR NEW.revision <> 1 THEN
            RAISE EXCEPTION 'Reconciliation must start in pending at revision 1'
                USING ERRCODE = '23514';
        END IF;
        IF NEW.last_transition_principal_id IS DISTINCT FROM NEW.requested_by_principal_id THEN
            RAISE EXCEPTION 'initial Reconciliation actor must be its requester'
                USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.resource_id IS DISTINCT FROM OLD.resource_id
       OR NEW.device_plan_request_id IS DISTINCT FROM OLD.device_plan_request_id
       OR NEW.drift_candidate_id IS DISTINCT FROM OLD.drift_candidate_id
       OR NEW.source_observation_id IS DISTINCT FROM OLD.source_observation_id
       OR NEW.source_snapshot_id IS DISTINCT FROM OLD.source_snapshot_id
       OR NEW.desired_state_id IS DISTINCT FROM OLD.desired_state_id
       OR NEW.desired_state_version IS DISTINCT FROM OLD.desired_state_version
       OR NEW.desired_state_digest IS DISTINCT FROM OLD.desired_state_digest
       OR NEW.desired_state_snapshot IS DISTINCT FROM OLD.desired_state_snapshot
       OR NEW.source_path IS DISTINCT FROM OLD.source_path
       OR NEW.desired_value IS DISTINCT FROM OLD.desired_value
       OR NEW.observed_value IS DISTINCT FROM OLD.observed_value
       OR NEW.discovery_authorization_id IS DISTINCT FROM OLD.discovery_authorization_id
       OR NEW.discovery_adapter_id IS DISTINCT FROM OLD.discovery_adapter_id
       OR NEW.authorization_fingerprint IS DISTINCT FROM OLD.authorization_fingerprint
       OR NEW.requested_by_principal_id IS DISTINCT FROM OLD.requested_by_principal_id
       OR NEW.source_request_payload IS DISTINCT FROM OLD.source_request_payload
       OR NEW.request_fingerprint IS DISTINCT FROM OLD.request_fingerprint
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'Reconciliation source evidence and identity are immutable'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.plan_id IS NOT NULL AND NEW.plan_id IS DISTINCT FROM OLD.plan_id THEN
        RAISE EXCEPTION 'Reconciliation Plan link is immutable once set' USING ERRCODE = '23514';
    END IF;
    IF OLD.plan_digest IS NOT NULL AND NEW.plan_digest IS DISTINCT FROM OLD.plan_digest THEN
        RAISE EXCEPTION 'Reconciliation Plan digest is immutable once set' USING ERRCODE = '23514';
    END IF;
    IF OLD.work_plan_id IS NOT NULL AND NEW.work_plan_id IS DISTINCT FROM OLD.work_plan_id THEN
        RAISE EXCEPTION 'Reconciliation WorkPlan link is immutable once set' USING ERRCODE = '23514';
    END IF;
    IF OLD.work_plan_task_id IS NOT NULL AND NEW.work_plan_task_id IS DISTINCT FROM OLD.work_plan_task_id THEN
        RAISE EXCEPTION 'Reconciliation Task link is immutable once set' USING ERRCODE = '23514';
    END IF;
    IF OLD.job_id IS NOT NULL AND NEW.job_id IS DISTINCT FROM OLD.job_id THEN
        RAISE EXCEPTION 'Reconciliation Job link is immutable once set' USING ERRCODE = '23514';
    END IF;

    IF NEW.status IS DISTINCT FROM OLD.status THEN
        IF NEW.revision <> OLD.revision + 1 THEN
            RAISE EXCEPTION 'Reconciliation revision must increment exactly once'
                USING ERRCODE = '23514';
        END IF;
        IF NOT reconciliation_transition_allowed(OLD.status, NEW.status) THEN
            RAISE EXCEPTION 'invalid Reconciliation state transition from % to %', OLD.status, NEW.status
                USING ERRCODE = '23514';
        END IF;
        IF NEW.last_transition_principal_id IS NULL
           OR NEW.transition_metadata IS NULL
           OR jsonb_typeof(NEW.transition_metadata) <> 'object' THEN
            RAISE EXCEPTION 'Reconciliation transition requires an actor and object metadata'
                USING ERRCODE = '23514';
        END IF;
    ELSE
        IF NEW.revision IS DISTINCT FROM OLD.revision
           OR NEW.last_transition_principal_id IS DISTINCT FROM OLD.last_transition_principal_id
           OR NEW.transition_metadata IS DISTINCT FROM OLD.transition_metadata
           OR NEW.updated_at IS DISTINCT FROM OLD.updated_at
           OR NEW.plan_id IS DISTINCT FROM OLD.plan_id
           OR NEW.plan_digest IS DISTINCT FROM OLD.plan_digest
           OR NEW.work_plan_id IS DISTINCT FROM OLD.work_plan_id
           OR NEW.work_plan_task_id IS DISTINCT FROM OLD.work_plan_task_id
           OR NEW.job_id IS DISTINCT FROM OLD.job_id THEN
            RAISE EXCEPTION 'Reconciliation revision metadata changes require a state transition'
                USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER resource_reconciliations_guard_write
    BEFORE INSERT OR UPDATE ON resource_reconciliations
    FOR EACH ROW EXECUTE FUNCTION reconciliation_guard_write();

CREATE FUNCTION reconciliation_append_only_history()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Reconciliation state history is append-only';
END;
$$;

CREATE TRIGGER reconciliation_state_transitions_reject_mutation
    BEFORE UPDATE OR DELETE ON reconciliation_state_transitions
    FOR EACH ROW EXECUTE FUNCTION reconciliation_append_only_history();
CREATE TRIGGER reconciliation_state_transitions_reject_truncate
    BEFORE TRUNCATE ON reconciliation_state_transitions
    FOR EACH STATEMENT EXECUTE FUNCTION reconciliation_append_only_history();

CREATE FUNCTION reconciliation_record_transition()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    transition_from text;
    transition_event_type text;
    transition_key text;
    transition_payload jsonb;
    inserted_count integer;
BEGIN
    IF TG_OP = 'INSERT' THEN
        transition_from := NULL;
        transition_event_type := 'reconciliation.created';
    ELSE
        transition_from := OLD.status;
        transition_event_type := 'reconciliation.state_changed';
    END IF;

    INSERT INTO reconciliation_state_transitions (
        id, tenant_id, reconciliation_id, revision, from_state,
        to_state, actor_principal_id, metadata
    ) VALUES (
        gen_random_uuid(), NEW.tenant_id, NEW.id, NEW.revision,
        transition_from, NEW.status, NEW.last_transition_principal_id,
        NEW.transition_metadata
    );

    transition_key := 'reconciliation:' || NEW.id::text || ':revision:' || NEW.revision::text;
    transition_payload := jsonb_build_object(
        'reconciliation_id', NEW.id,
        'tenant_id', NEW.tenant_id,
        'resource_id', NEW.resource_id,
        'revision', NEW.revision,
        'from_state', transition_from,
        'to_state', NEW.status,
        'actor_principal_id', NEW.last_transition_principal_id,
        'metadata', NEW.transition_metadata
    );

    INSERT INTO audit_events (
        id, tenant_id, principal_id, resource_id, event_type, metadata
    ) VALUES (
        gen_random_uuid(), NEW.tenant_id, NEW.last_transition_principal_id,
        NEW.resource_id, transition_event_type, transition_payload
    );

    INSERT INTO event_outbox (
        id, tenant_id, event_key, event_type, aggregate_type,
        aggregate_id, payload
    ) VALUES (
        gen_random_uuid(), NEW.tenant_id, transition_key, transition_event_type,
        'reconciliation', NEW.id, transition_payload
    ) ON CONFLICT (tenant_id, event_key) DO NOTHING;
    GET DIAGNOSTICS inserted_count = ROW_COUNT;

    IF inserted_count = 0 AND NOT EXISTS (
        SELECT 1 FROM event_outbox
        WHERE tenant_id = NEW.tenant_id
          AND event_key = transition_key
          AND event_type = transition_event_type
          AND aggregate_type = 'reconciliation'
          AND aggregate_id = NEW.id
          AND payload = transition_payload
    ) THEN
        RAISE EXCEPTION 'Reconciliation Outbox event key was reused with a different envelope'
            USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER resource_reconciliations_record_insert
    AFTER INSERT ON resource_reconciliations
    FOR EACH ROW EXECUTE FUNCTION reconciliation_record_transition();
CREATE TRIGGER resource_reconciliations_record_state_change
    AFTER UPDATE OF status ON resource_reconciliations
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION reconciliation_record_transition();
