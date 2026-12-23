-- Phase 3.3-E binds one approved Reconciliation MTU Plan to one explicit
-- WorkPlan Task. Job enqueue remains a separate user action.

ALTER TABLE resource_reconciliations
    ADD CONSTRAINT resource_reconciliations_tenant_resource_id_unique
    UNIQUE (tenant_id, resource_id, id);
ALTER TABLE resource_desired_states
    ADD CONSTRAINT resource_desired_states_tenant_resource_id_id_unique
    UNIQUE (tenant_id, resource_id, id);

CREATE TABLE reconciliation_work_plan_task_bindings (
    tenant_id uuid NOT NULL,
    reconciliation_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    operation_plan_id uuid NOT NULL,
    plan_digest char(64) NOT NULL,
    preview_id uuid NOT NULL,
    preview_revision bigint NOT NULL,
    plan_reconciliation_revision bigint NOT NULL,
    desired_state_id uuid NOT NULL,
    desired_state_version bigint NOT NULL,
    desired_state_digest char(64) NOT NULL,
    authorization_id uuid NOT NULL,
    authorization_fingerprint char(64) NOT NULL,
    authorization_revision timestamptz NOT NULL,
    interface_id uuid NOT NULL,
    interface_name text NOT NULL,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, reconciliation_id),
    CONSTRAINT reconciliation_work_plan_task_binding_reconciliation_fk
        FOREIGN KEY (tenant_id, resource_id, reconciliation_id)
        REFERENCES resource_reconciliations (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_task_fk
        FOREIGN KEY (tenant_id, work_plan_id, task_id)
        REFERENCES work_plan_tasks (tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_plan_fk
        FOREIGN KEY (tenant_id, operation_plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_desired_fk
        FOREIGN KEY (tenant_id, resource_id, desired_state_id)
        REFERENCES resource_desired_states (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_authorization_fk
        FOREIGN KEY (tenant_id, authorization_id)
        REFERENCES discovery_authorizations (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_interface_fk
        FOREIGN KEY (tenant_id, resource_id, interface_id)
        REFERENCES interfaces (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_actor_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_work_plan_task_binding_task_unique
        UNIQUE (tenant_id, task_id),
    CONSTRAINT reconciliation_work_plan_task_binding_digest_valid
        CHECK (plan_digest ~ '^[0-9a-f]{64}$'
           AND desired_state_digest ~ '^[0-9a-f]{64}$'
           AND authorization_fingerprint ~ '^[0-9a-f]{64}$'),
    CONSTRAINT reconciliation_work_plan_task_binding_revisions_positive
        CHECK (preview_revision > 0 AND plan_reconciliation_revision > 0
           AND desired_state_version > 0),
    CONSTRAINT reconciliation_work_plan_task_binding_interface_name_valid
        CHECK (length(trim(interface_name)) BETWEEN 1 AND 15)
);

CREATE FUNCTION reconciliation_work_plan_task_binding_immutable()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Reconciliation WorkPlan Task bindings are immutable'
        USING ERRCODE = '23514';
END;
$$;

CREATE TRIGGER reconciliation_work_plan_task_bindings_immutable
    BEFORE UPDATE OR DELETE ON reconciliation_work_plan_task_bindings
    FOR EACH ROW EXECUTE FUNCTION reconciliation_work_plan_task_binding_immutable();

CREATE TABLE reconciliation_verification_leases (
    tenant_id uuid NOT NULL,
    reconciliation_id uuid NOT NULL,
    verification_started_at timestamptz NOT NULL,
    attempt_count integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_owner uuid,
    lease_until timestamptz,
    lease_generation bigint NOT NULL DEFAULT 0,
    last_error text,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, reconciliation_id),
    CONSTRAINT reconciliation_verification_lease_parent_fk
        FOREIGN KEY (tenant_id, reconciliation_id)
        REFERENCES resource_reconciliations (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT reconciliation_verification_lease_attempts_nonnegative
        CHECK (attempt_count >= 0 AND lease_generation >= 0),
    CONSTRAINT reconciliation_verification_lease_owner_pair
        CHECK ((lease_owner IS NULL) = (lease_until IS NULL))
);

CREATE INDEX reconciliation_verification_lease_due_idx
    ON reconciliation_verification_leases (next_attempt_at, lease_until);

-- A bound MTU Task's immutable payload is part of the approval boundary.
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
    IF EXISTS (
        SELECT 1 FROM reconciliation_work_plan_task_bindings binding
         WHERE binding.tenant_id=OLD.tenant_id AND binding.task_id=OLD.id
    ) AND NEW.task_payload IS DISTINCT FROM OLD.task_payload THEN
        RAISE EXCEPTION 'Reconciliation MTU Task payload is immutable after its Plan binding' USING ERRCODE = '23514';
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
        WHEN 'executing' THEN new_state IN ('verification_pending', 'conflict', 'failed', 'indeterminate', 'superseded', 'cancelled')
        WHEN 'verification_pending' THEN new_state IN ('converged', 'conflict', 'failed', 'indeterminate', 'superseded')
        WHEN 'indeterminate' THEN new_state IN ('executing', 'verification_pending', 'failed', 'conflict', 'superseded')
        ELSE false
    END
$$;
