-- Phase 3.2-C: Resource-scoped Maintenance lifecycle, ownership, handover,
-- schedule history, warning-only conflict tracking, and due confirmation.

ALTER TABLE work_plan_events DROP CONSTRAINT work_plan_events_object_kind_valid;
ALTER TABLE work_plan_events ADD CONSTRAINT work_plan_events_object_kind_valid
    CHECK (object_kind IN (
        'work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence',
        'progress', 'protection_request', 'maintenance', 'handover',
        'maintenance_conflict'
    ));

CREATE TABLE maintenances (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    work_plan_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    planned_start_at timestamptz NOT NULL,
    planned_end_at timestamptz NOT NULL,
    actual_started_at timestamptz,
    actual_ended_at timestamptz,
    status text NOT NULL DEFAULT 'scheduled',
    responsible_principal_id uuid NOT NULL,
    start_confirmed_by_principal_id uuid,
    start_confirmed_at timestamptz,
    start_assignment_snapshot jsonb,
    immediate_start_reason text,
    end_confirmed_by_principal_id uuid,
    end_confirmed_at timestamptz,
    final_result text,
    end_reason text,
    client_request_id uuid,
    client_request_fingerprint text,
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT maintenances_owner_root_fk
        FOREIGN KEY (tenant_id, id)
        REFERENCES maintenance_owner_roots (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenances_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenances_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenances_responsible_fk
        FOREIGN KEY (tenant_id, responsible_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenances_start_confirmer_fk
        FOREIGN KEY (tenant_id, start_confirmed_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenances_end_confirmer_fk
        FOREIGN KEY (tenant_id, end_confirmed_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenances_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT maintenances_identity_resource_unique UNIQUE (tenant_id, id, resource_id),
    CONSTRAINT maintenances_schedule_valid CHECK (planned_end_at > planned_start_at),
    CONSTRAINT maintenances_status_valid CHECK (status IN (
        'scheduled', 'confirmation_pending', 'active', 'interrupted',
        'completed', 'cancelled', 'missed'
    )),
    CONSTRAINT maintenances_version_positive CHECK (version > 0),
    CONSTRAINT maintenances_idempotency_pair CHECK (
        (client_request_id IS NULL) = (client_request_fingerprint IS NULL)
    ),
    CONSTRAINT maintenances_idempotency_fingerprint_length CHECK (
        client_request_fingerprint IS NULL OR length(client_request_fingerprint) = 64
    ),
    CONSTRAINT maintenances_start_confirmation_pair CHECK (
        (start_confirmed_by_principal_id IS NULL) = (start_confirmed_at IS NULL)
        AND (start_assignment_snapshot IS NULL OR jsonb_typeof(start_assignment_snapshot) = 'object')
        AND (start_confirmed_by_principal_id IS NULL) = (start_assignment_snapshot IS NULL)
    ),
    CONSTRAINT maintenances_end_confirmation_pair CHECK (
        (end_confirmed_by_principal_id IS NULL) = (end_confirmed_at IS NULL)
    ),
    CONSTRAINT maintenances_started_state_consistent CHECK (
        (status IN ('active', 'interrupted', 'completed') AND actual_started_at IS NOT NULL
            AND start_confirmed_by_principal_id IS NOT NULL)
        OR (status IN ('scheduled', 'confirmation_pending', 'missed') AND actual_started_at IS NULL
            AND start_confirmed_by_principal_id IS NULL)
        OR (status = 'cancelled' AND (actual_started_at IS NULL) = (start_confirmed_by_principal_id IS NULL))
    ),
    CONSTRAINT maintenances_ended_state_consistent CHECK (
        (status = 'completed' AND actual_ended_at IS NOT NULL
            AND end_confirmed_by_principal_id IS NOT NULL AND final_result IS NOT NULL
            AND length(trim(final_result)) BETWEEN 1 AND 4000)
        OR (status <> 'completed' AND actual_ended_at IS NULL
            AND end_confirmed_by_principal_id IS NULL AND end_confirmed_at IS NULL
            AND final_result IS NULL)
    ),
    CONSTRAINT maintenances_end_reason_length CHECK (
        end_reason IS NULL OR length(trim(end_reason)) BETWEEN 1 AND 2000
    ),
    CONSTRAINT maintenances_immediate_reason_length CHECK (
        immediate_start_reason IS NULL OR length(trim(immediate_start_reason)) BETWEEN 1 AND 2000
    ),
    CONSTRAINT maintenances_idempotency_unique
        UNIQUE (tenant_id, work_plan_id, client_request_id)
);

CREATE INDEX maintenances_work_plan_status_idx
    ON maintenances (tenant_id, work_plan_id, status, id);
CREATE INDEX maintenances_resource_schedule_idx
    ON maintenances (tenant_id, resource_id, planned_start_at, planned_end_at)
    WHERE status IN ('scheduled', 'confirmation_pending', 'active', 'interrupted');
CREATE INDEX maintenances_due_idx
    ON maintenances (planned_start_at, tenant_id, work_plan_id, id)
    WHERE status = 'scheduled';
CREATE INDEX maintenances_responsible_idx
    ON maintenances (tenant_id, responsible_principal_id, status);

-- An individual Maintenance is a Resource-scoped owner, so it owns exactly
-- one Protection Request for its Resource. Other owners remain independent.
CREATE UNIQUE INDEX protection_request_owners_one_maintenance_request_idx
    ON protection_request_owners (tenant_id, maintenance_owner_root_id)
    WHERE owner_kind = 'maintenance';
ALTER TABLE protection_request_owners
    ADD CONSTRAINT protection_request_owners_maintenance_resource_fk
    FOREIGN KEY (tenant_id, maintenance_owner_root_id, resource_id)
    REFERENCES maintenances (tenant_id, id, resource_id) ON DELETE RESTRICT
    DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE maintenance_participants (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    maintenance_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    added_by_principal_id uuid NOT NULL,
    added_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_by_principal_id uuid,
    ended_at timestamptz,
    end_reason text,
    CONSTRAINT maintenance_participants_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_id)
        REFERENCES maintenances (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_participants_principal_fk
        FOREIGN KEY (tenant_id, principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_participants_adder_fk
        FOREIGN KEY (tenant_id, added_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_participants_ender_fk
        FOREIGN KEY (tenant_id, ended_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_participants_end_consistent CHECK (
        (ended_at IS NULL AND ended_by_principal_id IS NULL AND end_reason IS NULL)
        OR (ended_at IS NOT NULL AND ended_by_principal_id IS NOT NULL
            AND length(trim(end_reason)) BETWEEN 1 AND 1000)
    )
);
CREATE UNIQUE INDEX maintenance_participants_active_unique_idx
    ON maintenance_participants (tenant_id, maintenance_id, principal_id)
    WHERE ended_at IS NULL;
CREATE INDEX maintenance_participants_principal_idx
    ON maintenance_participants (tenant_id, principal_id, maintenance_id)
    WHERE ended_at IS NULL;

CREATE TABLE maintenance_schedule_changes (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    maintenance_id uuid NOT NULL,
    previous_planned_start_at timestamptz NOT NULL,
    previous_planned_end_at timestamptz NOT NULL,
    new_planned_start_at timestamptz NOT NULL,
    new_planned_end_at timestamptz NOT NULL,
    previous_version bigint NOT NULL,
    new_version bigint NOT NULL,
    changed_by_principal_id uuid NOT NULL,
    reason text NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT maintenance_schedule_changes_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_id)
        REFERENCES maintenances (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_schedule_changes_actor_fk
        FOREIGN KEY (tenant_id, changed_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_schedule_changes_times_valid CHECK (
        previous_planned_end_at > previous_planned_start_at
        AND new_planned_end_at > new_planned_start_at
    ),
    CONSTRAINT maintenance_schedule_changes_versions_valid CHECK (
        previous_version > 0 AND new_version = previous_version + 1
    ),
    CONSTRAINT maintenance_schedule_changes_reason CHECK (
        length(trim(reason)) BETWEEN 1 AND 2000
    ),
    CONSTRAINT maintenance_schedule_changes_one_per_version
        UNIQUE (tenant_id, maintenance_id, new_version)
);
CREATE INDEX maintenance_schedule_changes_history_idx
    ON maintenance_schedule_changes (tenant_id, maintenance_id, changed_at DESC, id DESC);

CREATE TABLE maintenance_handovers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    maintenance_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    previous_responsible_principal_id uuid NOT NULL,
    proposed_responsible_principal_id uuid NOT NULL,
    proposed_by_principal_id uuid NOT NULL,
    accepted_by_principal_id uuid,
    reason text NOT NULL,
    policy_action text NOT NULL,
    policy_allowed boolean NOT NULL DEFAULT true,
    assignment_snapshot jsonb NOT NULL,
    emergency boolean NOT NULL DEFAULT false,
    status text NOT NULL DEFAULT 'pending',
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    accepted_at timestamptz,
    effective_at timestamptz,
    CONSTRAINT maintenance_handovers_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_id)
        REFERENCES maintenances (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT maintenance_handovers_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_previous_fk
        FOREIGN KEY (tenant_id, previous_responsible_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_proposed_fk
        FOREIGN KEY (tenant_id, proposed_responsible_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_proposer_fk
        FOREIGN KEY (tenant_id, proposed_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_accepter_fk
        FOREIGN KEY (tenant_id, accepted_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handovers_assignment_snapshot_object
        CHECK (jsonb_typeof(assignment_snapshot) = 'object'),
    CONSTRAINT maintenance_handovers_principals_distinct
        CHECK (previous_responsible_principal_id <> proposed_responsible_principal_id),
    CONSTRAINT maintenance_handovers_reason CHECK (length(trim(reason)) BETWEEN 1 AND 2000),
    CONSTRAINT maintenance_handovers_policy_action CHECK (policy_action IN (
        'maintenance:handover', 'workplans:assign'
    )),
    CONSTRAINT maintenance_handovers_status_valid CHECK (status IN ('pending', 'accepted', 'cancelled')),
    CONSTRAINT maintenance_handovers_acceptance_consistent CHECK (
        (status = 'accepted' AND accepted_by_principal_id = proposed_responsible_principal_id
            AND accepted_at IS NOT NULL AND effective_at IS NOT NULL)
        OR (status <> 'accepted' AND accepted_by_principal_id IS NULL
            AND accepted_at IS NULL AND effective_at IS NULL)
    )
);
CREATE UNIQUE INDEX maintenance_handovers_one_pending_idx
    ON maintenance_handovers (tenant_id, maintenance_id)
    WHERE status = 'pending';
CREATE INDEX maintenance_handovers_work_plan_status_idx
    ON maintenance_handovers (tenant_id, work_plan_id, status, requested_at DESC);

CREATE TABLE maintenance_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    maintenance_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    actor_principal_id uuid,
    event_type text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT maintenance_events_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_id)
        REFERENCES maintenances (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_events_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_events_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_events_actor_fk
        FOREIGN KEY (tenant_id, actor_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_events_type_valid CHECK (length(trim(event_type)) BETWEEN 1 AND 120),
    CONSTRAINT maintenance_events_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
);
CREATE INDEX maintenance_events_timeline_idx
    ON maintenance_events (tenant_id, maintenance_id, created_at DESC, id DESC);

CREATE TABLE maintenance_handover_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    maintenance_id uuid NOT NULL,
    handover_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    actor_principal_id uuid NOT NULL,
    event_type text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT maintenance_handover_events_handover_fk
        FOREIGN KEY (tenant_id, handover_id)
        REFERENCES maintenance_handovers (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handover_events_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_id)
        REFERENCES maintenances (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handover_events_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handover_events_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handover_events_actor_fk
        FOREIGN KEY (tenant_id, actor_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_handover_events_type_valid CHECK (
        event_type IN ('proposed', 'accepted', 'cancelled')
    ),
    CONSTRAINT maintenance_handover_events_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
);
CREATE INDEX maintenance_handover_events_history_idx
    ON maintenance_handover_events (tenant_id, maintenance_id, created_at, id);

CREATE TABLE maintenance_conflicts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    maintenance_id uuid,
    resource_id uuid,
    affected_work_plan_id uuid,
    rule_code text NOT NULL,
    severity text NOT NULL,
    fingerprint text NOT NULL,
    details jsonb NOT NULL DEFAULT '{}'::jsonb,
    status text NOT NULL DEFAULT 'active',
    detected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at timestamptz,
    acknowledged_by_principal_id uuid,
    acknowledged_at timestamptz,
    CONSTRAINT maintenance_conflicts_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_conflicts_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_id)
        REFERENCES maintenances (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_conflicts_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_conflicts_affected_work_plan_fk
        FOREIGN KEY (tenant_id, affected_work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_conflicts_acknowledger_fk
        FOREIGN KEY (tenant_id, acknowledged_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_conflicts_rule_valid CHECK (rule_code IN (
        'resource_workplan_overlap', 'maintenance_window_overlap',
        'assignee_schedule_overlap', 'target_impact_overlap',
        'overdue_confirmation', 'effective_protection', 'operation_lock'
    )),
    CONSTRAINT maintenance_conflicts_severity_valid CHECK (severity IN ('info', 'warning', 'critical_warning')),
    CONSTRAINT maintenance_conflicts_fingerprint_valid CHECK (length(fingerprint) = 64),
    CONSTRAINT maintenance_conflicts_details_object CHECK (jsonb_typeof(details) = 'object'),
    CONSTRAINT maintenance_conflicts_status_valid CHECK (status IN ('active', 'resolved')),
    CONSTRAINT maintenance_conflicts_resolution_consistent CHECK (
        (status = 'active' AND resolved_at IS NULL)
        OR (status = 'resolved' AND resolved_at IS NOT NULL)
    ),
    CONSTRAINT maintenance_conflicts_ack_consistent CHECK (
        (acknowledged_by_principal_id IS NULL) = (acknowledged_at IS NULL)
    )
);
CREATE UNIQUE INDEX maintenance_conflicts_active_fingerprint_idx
    ON maintenance_conflicts (tenant_id, work_plan_id, fingerprint)
    WHERE status = 'active';
CREATE INDEX maintenance_conflicts_work_plan_idx
    ON maintenance_conflicts (tenant_id, work_plan_id, status, detected_at DESC, id DESC);
CREATE INDEX maintenance_conflicts_resource_idx
    ON maintenance_conflicts (tenant_id, resource_id, detected_at DESC)
    WHERE status = 'active';

-- Responsible Principal must remain a current WorkPlan assignee. The
-- constraint is deferred because assignment rotation and responsibility
-- updates are deliberately committed as one transaction.
CREATE FUNCTION maintenance_validate_responsible_assignment()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_tenant_id uuid;
    v_maintenance_id uuid;
    v_work_plan_id uuid;
    v_responsible uuid;
BEGIN
    IF TG_TABLE_NAME = 'maintenances' THEN
        v_tenant_id := NEW.tenant_id;
        v_maintenance_id := NEW.id;
        v_work_plan_id := NEW.work_plan_id;
        v_responsible := NEW.responsible_principal_id;
        IF NOT EXISTS (
            SELECT 1 FROM work_plan_assignments a
            WHERE a.tenant_id = v_tenant_id AND a.work_plan_id = v_work_plan_id
              AND a.principal_id = v_responsible
              AND a.assignment_kind IN ('assignee','responsible') AND a.ended_at IS NULL
        ) THEN
            RAISE EXCEPTION 'Maintenance responsible Principal must be a current WorkPlan assignee'
                USING ERRCODE = '23514';
        END IF;
    ELSE
        IF TG_OP = 'DELETE' THEN
            v_tenant_id := OLD.tenant_id;
            v_work_plan_id := OLD.work_plan_id;
        ELSE
            v_tenant_id := NEW.tenant_id;
            v_work_plan_id := NEW.work_plan_id;
        END IF;
        IF EXISTS (
            SELECT 1 FROM maintenances m
            WHERE m.tenant_id = v_tenant_id AND m.work_plan_id = v_work_plan_id
              AND m.status IN ('scheduled','confirmation_pending','active','interrupted')
              AND NOT EXISTS (
                    SELECT 1 FROM work_plan_assignments a
                    WHERE a.tenant_id=m.tenant_id AND a.work_plan_id=m.work_plan_id
                      AND a.principal_id=m.responsible_principal_id
                      AND a.assignment_kind IN ('assignee','responsible') AND a.ended_at IS NULL
              )
        ) THEN
            RAISE EXCEPTION 'Maintenance responsible Principal must remain a current WorkPlan assignee'
                USING ERRCODE = '23514';
    END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER maintenances_responsible_assignment_check
AFTER INSERT OR UPDATE OF responsible_principal_id, work_plan_id ON maintenances
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION maintenance_validate_responsible_assignment();
CREATE CONSTRAINT TRIGGER maintenance_assignments_responsible_check
AFTER UPDATE OR DELETE ON work_plan_assignments
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION maintenance_validate_responsible_assignment();

CREATE FUNCTION maintenance_validate_participant_assignment()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_work_plan_id uuid;
BEGIN
    SELECT work_plan_id INTO v_work_plan_id FROM maintenances
    WHERE tenant_id = NEW.tenant_id AND id = NEW.maintenance_id;
    IF v_work_plan_id IS NULL OR NOT EXISTS (
        SELECT 1 FROM work_plan_assignments a
        WHERE a.tenant_id = NEW.tenant_id AND a.work_plan_id = v_work_plan_id
          AND a.principal_id = NEW.principal_id
          AND a.assignment_kind IN ('assignee','watcher') AND a.ended_at IS NULL
    ) THEN
        RAISE EXCEPTION 'Maintenance participant must be a current WorkPlan assignee or watcher'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER maintenance_participants_assignment_guard
BEFORE INSERT ON maintenance_participants
FOR EACH ROW EXECUTE FUNCTION maintenance_validate_participant_assignment();

CREATE FUNCTION maintenance_guard_schedule_and_state()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.work_plan_id <> OLD.work_plan_id OR NEW.resource_id <> OLD.resource_id
       OR NEW.created_at <> OLD.created_at OR NEW.client_request_id IS DISTINCT FROM OLD.client_request_id
       OR NEW.client_request_fingerprint IS DISTINCT FROM OLD.client_request_fingerprint THEN
        RAISE EXCEPTION 'Maintenance identity is immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.version <> OLD.version + 1 OR NEW.updated_at <= OLD.updated_at THEN
        RAISE EXCEPTION 'Maintenance updates must advance version and timestamp' USING ERRCODE = '23514';
    END IF;
    IF OLD.actual_started_at IS NOT NULL AND (
        NEW.actual_started_at IS DISTINCT FROM OLD.actual_started_at
        OR NEW.start_confirmed_by_principal_id IS DISTINCT FROM OLD.start_confirmed_by_principal_id
        OR NEW.start_confirmed_at IS DISTINCT FROM OLD.start_confirmed_at
        OR NEW.start_assignment_snapshot IS DISTINCT FROM OLD.start_assignment_snapshot
        OR NEW.immediate_start_reason IS DISTINCT FROM OLD.immediate_start_reason
    ) THEN
        RAISE EXCEPTION 'Maintenance start confirmation history is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.actual_started_at IS NOT NULL AND NEW.planned_start_at IS DISTINCT FROM OLD.planned_start_at THEN
        RAISE EXCEPTION 'Maintenance planned start time cannot change after it has started' USING ERRCODE = '23514';
    END IF;
    IF OLD.actual_ended_at IS NOT NULL AND (
        NEW.actual_ended_at IS DISTINCT FROM OLD.actual_ended_at
        OR NEW.end_confirmed_by_principal_id IS DISTINCT FROM OLD.end_confirmed_by_principal_id
        OR NEW.end_confirmed_at IS DISTINCT FROM OLD.end_confirmed_at
        OR NEW.final_result IS DISTINCT FROM OLD.final_result
        OR NEW.end_reason IS DISTINCT FROM OLD.end_reason
    ) THEN
        RAISE EXCEPTION 'Maintenance end confirmation history is immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.status <> OLD.status AND NOT (
        (OLD.status = 'scheduled' AND (
            NEW.status IN ('confirmation_pending','cancelled')
            OR (NEW.status = 'active' AND NEW.actual_started_at IS NOT NULL
                AND NEW.immediate_start_reason IS NOT NULL)
        ))
        OR (OLD.status = 'confirmation_pending' AND NEW.status IN ('active','scheduled','cancelled','missed'))
        OR (OLD.status = 'active' AND NEW.status IN ('completed','interrupted'))
        OR (OLD.status = 'interrupted' AND NEW.status IN ('active','completed','cancelled'))
    ) THEN
        RAISE EXCEPTION 'Invalid Maintenance state transition: % -> %', OLD.status, NEW.status
            USING ERRCODE = '23514';
    END IF;
    IF NEW.planned_start_at IS DISTINCT FROM OLD.planned_start_at
       OR NEW.planned_end_at IS DISTINCT FROM OLD.planned_end_at THEN
        IF NOT EXISTS (
            SELECT 1 FROM maintenance_schedule_changes c
            WHERE c.tenant_id = OLD.tenant_id AND c.maintenance_id = OLD.id
              AND c.previous_version = OLD.version AND c.new_version = NEW.version
              AND c.previous_planned_start_at = OLD.planned_start_at
              AND c.previous_planned_end_at = OLD.planned_end_at
              AND c.new_planned_start_at = NEW.planned_start_at
              AND c.new_planned_end_at = NEW.planned_end_at
        ) THEN
            RAISE EXCEPTION 'Maintenance schedule changes require an immutable schedule history row'
                USING ERRCODE = '23514';
        END IF;
    END IF;
    IF NEW.responsible_principal_id IS DISTINCT FROM OLD.responsible_principal_id
       AND NOT EXISTS (
            SELECT 1 FROM maintenance_handovers h
            WHERE h.tenant_id = OLD.tenant_id AND h.maintenance_id = OLD.id
              AND h.previous_responsible_principal_id = OLD.responsible_principal_id
              AND h.proposed_responsible_principal_id = NEW.responsible_principal_id
              AND h.status = 'accepted'
       ) THEN
        RAISE EXCEPTION 'Maintenance responsibility changes require an accepted handover'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER maintenances_guard_update
BEFORE UPDATE ON maintenances
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_schedule_and_state();
CREATE FUNCTION maintenance_reject_delete()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is retained as Maintenance history', TG_TABLE_NAME USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER maintenances_no_delete BEFORE DELETE ON maintenances
FOR EACH ROW EXECUTE FUNCTION maintenance_reject_delete();

CREATE FUNCTION maintenance_guard_participant_history()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.maintenance_id <> OLD.maintenance_id OR NEW.principal_id <> OLD.principal_id
       OR NEW.added_by_principal_id <> OLD.added_by_principal_id OR NEW.added_at <> OLD.added_at
       OR OLD.ended_at IS NOT NULL OR NEW.ended_at IS NULL OR NEW.ended_by_principal_id IS NULL
       OR length(trim(NEW.end_reason)) NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'Maintenance participant may only be ended once with an actor and reason'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER maintenance_participants_history_guard
BEFORE UPDATE OR DELETE ON maintenance_participants
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_participant_history();

CREATE FUNCTION maintenance_guard_handover_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.maintenance_id <> OLD.maintenance_id OR NEW.work_plan_id <> OLD.work_plan_id
       OR NEW.resource_id <> OLD.resource_id
       OR NEW.previous_responsible_principal_id <> OLD.previous_responsible_principal_id
       OR NEW.proposed_responsible_principal_id <> OLD.proposed_responsible_principal_id
       OR NEW.proposed_by_principal_id <> OLD.proposed_by_principal_id
       OR NEW.reason <> OLD.reason OR NEW.policy_action <> OLD.policy_action
       OR NEW.policy_allowed <> OLD.policy_allowed OR NEW.assignment_snapshot <> OLD.assignment_snapshot
       OR NEW.emergency <> OLD.emergency OR NEW.requested_at <> OLD.requested_at
       OR OLD.status <> 'pending' OR NEW.status NOT IN ('accepted','cancelled') THEN
        RAISE EXCEPTION 'Maintenance handover proposal is immutable and may only be decided once'
            USING ERRCODE = '23514';
    END IF;
    IF NEW.status = 'accepted' AND (
        NEW.accepted_by_principal_id <> NEW.proposed_responsible_principal_id
        OR NEW.accepted_at IS NULL OR NEW.effective_at IS NULL
    ) THEN
        RAISE EXCEPTION 'Handover acceptance must be performed by the proposed responsible Principal'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER maintenance_handovers_guard_update
BEFORE UPDATE OR DELETE ON maintenance_handovers
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_handover_update();

CREATE FUNCTION maintenance_guard_history_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER maintenance_schedule_changes_append_only
BEFORE UPDATE OR DELETE ON maintenance_schedule_changes
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_history_mutation();
CREATE TRIGGER maintenance_events_append_only
BEFORE UPDATE OR DELETE ON maintenance_events
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_history_mutation();
CREATE TRIGGER maintenance_handover_events_append_only
BEFORE UPDATE OR DELETE ON maintenance_handover_events
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_history_mutation();

CREATE FUNCTION maintenance_guard_conflict_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.work_plan_id <> OLD.work_plan_id OR NEW.maintenance_id IS DISTINCT FROM OLD.maintenance_id
       OR NEW.resource_id IS DISTINCT FROM OLD.resource_id
       OR NEW.affected_work_plan_id IS DISTINCT FROM OLD.affected_work_plan_id
       OR NEW.rule_code <> OLD.rule_code OR NEW.severity <> OLD.severity
       OR NEW.fingerprint <> OLD.fingerprint OR NEW.details <> OLD.details
       OR NEW.detected_at <> OLD.detected_at THEN
        RAISE EXCEPTION 'Maintenance conflict evaluation identity is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.acknowledged_at IS NOT NULL AND (
        NEW.acknowledged_at IS DISTINCT FROM OLD.acknowledged_at
        OR NEW.acknowledged_by_principal_id IS DISTINCT FROM OLD.acknowledged_by_principal_id
    ) THEN
        RAISE EXCEPTION 'Maintenance conflict acknowledgement is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.resolved_at IS NOT NULL AND NEW.resolved_at IS DISTINCT FROM OLD.resolved_at THEN
        RAISE EXCEPTION 'Maintenance conflict resolution history is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.status = 'resolved' AND NEW.status <> 'resolved' THEN
        RAISE EXCEPTION 'Resolved conflict history cannot be reopened' USING ERRCODE = '23514';
    END IF;
    IF OLD.status = 'active' AND NEW.status = 'resolved' AND NEW.resolved_at IS NULL THEN
        RAISE EXCEPTION 'Resolving a Maintenance conflict requires a timestamp' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER maintenance_conflicts_guard_update
BEFORE UPDATE OR DELETE ON maintenance_conflicts
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_conflict_update();

CREATE FUNCTION maintenance_guard_work_plan_close()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IN ('completed','cancelled','failed') AND OLD.status IS DISTINCT FROM NEW.status
       AND EXISTS (
            SELECT 1 FROM maintenances m
            WHERE m.tenant_id = NEW.tenant_id AND m.work_plan_id = NEW.id
              AND (m.status NOT IN ('completed','cancelled','missed')
                   OR EXISTS (SELECT 1 FROM maintenance_handovers h
                              WHERE h.tenant_id=m.tenant_id AND h.maintenance_id=m.id
                                AND h.status='pending'))
       ) THEN
        RAISE EXCEPTION 'WorkPlan cannot close while Maintenance is non-terminal or has a pending handover'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plans_maintenance_close_guard
BEFORE UPDATE OF status ON work_plans
FOR EACH ROW EXECUTE FUNCTION maintenance_guard_work_plan_close();

-- Maintenance must be paired with exactly one maintenance-owned Request and
-- that Request must use the same Resource and the maintenance Protection kind.
CREATE FUNCTION maintenance_validate_protection_owner()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.owner_kind <> 'maintenance' THEN
        RETURN NEW;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM maintenance_owner_roots
        WHERE tenant_id=NEW.tenant_id AND id=NEW.maintenance_owner_root_id
    ) OR NOT EXISTS (
        SELECT 1 FROM maintenances m
        WHERE m.tenant_id=NEW.tenant_id AND m.id=NEW.maintenance_owner_root_id
          AND m.resource_id=NEW.resource_id
    ) OR NOT EXISTS (
        SELECT 1 FROM protection_requests r
        WHERE r.tenant_id=NEW.tenant_id AND r.id=NEW.protection_request_id
          AND r.resource_id=NEW.resource_id AND r.protection_kind='maintenance'
    ) THEN
        RAISE EXCEPTION 'Maintenance Protection owner must match a Maintenance Resource and maintenance Request'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER protection_request_owners_maintenance_validate
AFTER INSERT OR UPDATE ON protection_request_owners
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION maintenance_validate_protection_owner();
