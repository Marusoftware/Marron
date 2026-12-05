-- Phase 3.2-A WorkPlan Core. This migration intentionally has no Job or
-- Protection Request dependency; PR #6 is still an independent, unmerged line.

CREATE TABLE work_plans (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    title text NOT NULL,
    description text,
    work_type text NOT NULL DEFAULT 'general',
    status text NOT NULL DEFAULT 'draft',
    priority text NOT NULL DEFAULT 'normal',
    created_by_principal_id uuid NOT NULL,
    responsible_principal_id uuid,
    planned_start_at timestamptz,
    planned_end_at timestamptz,
    actual_started_at timestamptz,
    actual_completed_at timestamptz,
    progress_mode text NOT NULL DEFAULT 'tasks',
    manual_progress integer,
    result_summary text,
    completion_notes text,
    version bigint NOT NULL DEFAULT 1,
    client_request_id uuid,
    client_request_fingerprint text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plans_creator_fk FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plans_responsible_fk FOREIGN KEY (tenant_id, responsible_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plans_title_length CHECK (length(trim(title)) BETWEEN 1 AND 255),
    CONSTRAINT work_plans_description_length CHECK (description IS NULL OR length(description) <= 8000),
    CONSTRAINT work_plans_type_valid CHECK (work_type ~ '^[a-z][a-z0-9_.-]{0,63}$'),
    CONSTRAINT work_plans_status_valid CHECK (status IN (
        'draft', 'planned', 'in_progress', 'verification', 'completed',
        'failed', 'suspended', 'cancelled'
    )),
    CONSTRAINT work_plans_priority_valid CHECK (priority IN ('low', 'normal', 'high', 'urgent')),
    CONSTRAINT work_plans_progress_mode_valid CHECK (progress_mode IN ('tasks', 'manual', 'hybrid')),
    CONSTRAINT work_plans_manual_progress_valid CHECK (manual_progress IS NULL OR manual_progress BETWEEN 0 AND 100),
    CONSTRAINT work_plans_schedule_valid CHECK (
        planned_start_at IS NULL OR planned_end_at IS NULL OR planned_end_at > planned_start_at
    ),
    CONSTRAINT work_plans_completion_time_valid CHECK (
        actual_completed_at IS NULL OR actual_started_at IS NOT NULL
    ),
    CONSTRAINT work_plans_terminal_time_valid CHECK (
        (status = 'completed') = (actual_completed_at IS NOT NULL)
    ),
    CONSTRAINT work_plans_result_length CHECK (
        (result_summary IS NULL OR length(result_summary) <= 4000)
        AND (completion_notes IS NULL OR length(completion_notes) <= 8000)
    ),
    CONSTRAINT work_plans_version_positive CHECK (version > 0),
    CONSTRAINT work_plans_idempotency_pair CHECK ((client_request_id IS NULL) = (client_request_fingerprint IS NULL)),
    CONSTRAINT work_plans_idempotency_fingerprint_length CHECK (client_request_fingerprint IS NULL OR length(client_request_fingerprint) = 64),
    CONSTRAINT work_plans_idempotency_unique UNIQUE (tenant_id, created_by_principal_id, client_request_id),
    CONSTRAINT work_plans_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE FUNCTION workplans_guard_work_plan_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.created_by_principal_id <> OLD.created_by_principal_id
       OR NEW.client_request_id IS DISTINCT FROM OLD.client_request_id
       OR NEW.client_request_fingerprint IS DISTINCT FROM OLD.client_request_fingerprint
       OR NEW.created_at <> OLD.created_at OR NEW.version <> OLD.version + 1 THEN
        RAISE EXCEPTION 'WorkPlan identity is immutable and version must increment by one' USING ERRCODE = '23514';
    END IF;
    IF OLD.status IN ('completed', 'cancelled') THEN
        RAISE EXCEPTION 'Completed and Cancelled WorkPlans are immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.actual_started_at IS DISTINCT FROM OLD.actual_started_at
       AND OLD.actual_started_at IS NOT NULL THEN
        RAISE EXCEPTION 'actual_started_at is immutable once set' USING ERRCODE = '23514';
    END IF;
    IF NEW.actual_completed_at IS DISTINCT FROM OLD.actual_completed_at
       AND OLD.actual_completed_at IS NOT NULL THEN
        RAISE EXCEPTION 'actual_completed_at is immutable once set' USING ERRCODE = '23514';
    END IF;
    IF NEW.status <> OLD.status AND NOT (
        (OLD.status = 'draft' AND NEW.status IN ('planned', 'cancelled')) OR
        (OLD.status = 'planned' AND NEW.status IN ('in_progress', 'cancelled')) OR
        (OLD.status = 'in_progress' AND NEW.status IN ('verification', 'completed', 'suspended', 'failed', 'cancelled')) OR
        (OLD.status = 'verification' AND NEW.status IN ('in_progress', 'completed', 'suspended', 'failed', 'cancelled')) OR
        (OLD.status = 'suspended' AND NEW.status IN ('in_progress', 'failed', 'cancelled')) OR
        (OLD.status = 'failed' AND NEW.status IN ('planned', 'cancelled'))
    ) THEN
        RAISE EXCEPTION 'Invalid WorkPlan status transition' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plans_guard_update
BEFORE UPDATE ON work_plans
FOR EACH ROW EXECUTE FUNCTION workplans_guard_work_plan_update();

CREATE FUNCTION workplans_reject_aggregate_delete()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% records are retained as WorkPlan history', TG_TABLE_NAME
        USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER work_plans_no_delete
BEFORE DELETE ON work_plans
FOR EACH ROW EXECUTE FUNCTION workplans_reject_aggregate_delete();

CREATE INDEX work_plans_tenant_status_updated_idx
    ON work_plans (tenant_id, status, updated_at DESC, id DESC);
CREATE INDEX work_plans_tenant_created_idx
    ON work_plans (tenant_id, created_at DESC, id DESC);
CREATE INDEX work_plans_tenant_responsible_idx
    ON work_plans (tenant_id, responsible_principal_id, status)
    WHERE responsible_principal_id IS NOT NULL;

CREATE TABLE work_plan_assignments (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    assignment_kind text NOT NULL,
    assigned_by_principal_id uuid NOT NULL,
    assigned_at timestamptz NOT NULL DEFAULT now(),
    ended_at timestamptz,
    ended_by_principal_id uuid,
    end_reason text,
    CONSTRAINT work_plan_assignments_plan_fk FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_assignments_principal_fk FOREIGN KEY (tenant_id, principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_assignments_assigner_fk FOREIGN KEY (tenant_id, assigned_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_assignments_ender_fk FOREIGN KEY (tenant_id, ended_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_assignments_kind_valid CHECK (assignment_kind IN ('assignee', 'responsible', 'watcher')),
    CONSTRAINT work_plan_assignments_end_consistent CHECK (
        (ended_at IS NULL AND ended_by_principal_id IS NULL AND end_reason IS NULL)
        OR (ended_at IS NOT NULL AND ended_by_principal_id IS NOT NULL AND length(trim(end_reason)) BETWEEN 1 AND 1000)
    ),
    CONSTRAINT work_plan_assignments_tenant_id_id_unique UNIQUE (tenant_id, id)
);
CREATE UNIQUE INDEX work_plan_assignments_active_unique_idx
    ON work_plan_assignments (tenant_id, work_plan_id, principal_id, assignment_kind)
    WHERE ended_at IS NULL;
CREATE UNIQUE INDEX work_plan_assignments_one_responsible_idx
    ON work_plan_assignments (tenant_id, work_plan_id)
    WHERE ended_at IS NULL AND assignment_kind = 'responsible';
CREATE INDEX work_plan_assignments_principal_active_idx
    ON work_plan_assignments (tenant_id, principal_id, work_plan_id)
    WHERE ended_at IS NULL;

CREATE FUNCTION workplans_guard_assignment_history()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'WorkPlan assignments are retained as history' USING ERRCODE = '23514';
    END IF;
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.work_plan_id <> OLD.work_plan_id OR NEW.principal_id <> OLD.principal_id
       OR NEW.assignment_kind <> OLD.assignment_kind
       OR NEW.assigned_by_principal_id <> OLD.assigned_by_principal_id
       OR NEW.assigned_at <> OLD.assigned_at
       OR OLD.ended_at IS NOT NULL
       OR NEW.ended_at IS NULL OR NEW.ended_by_principal_id IS NULL
       OR NEW.end_reason IS NULL OR length(trim(NEW.end_reason)) NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'An active assignment may only be ended once with an actor and reason' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_assignments_history_guard
BEFORE UPDATE OR DELETE ON work_plan_assignments
FOR EACH ROW EXECUTE FUNCTION workplans_guard_assignment_history();

CREATE FUNCTION workplans_validate_responsible_assignment()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_tenant_id uuid;
    v_work_plan_id uuid;
    v_responsible_id uuid;
BEGIN
    IF TG_TABLE_NAME = 'work_plans' THEN
        v_tenant_id := NEW.tenant_id;
        v_work_plan_id := NEW.id;
        v_responsible_id := NEW.responsible_principal_id;
    ELSE
        IF TG_OP = 'DELETE' THEN
            v_tenant_id := OLD.tenant_id;
            v_work_plan_id := OLD.work_plan_id;
        ELSE
            v_tenant_id := NEW.tenant_id;
            v_work_plan_id := NEW.work_plan_id;
        END IF;
        SELECT responsible_principal_id INTO v_responsible_id
        FROM work_plans WHERE tenant_id = v_tenant_id AND id = v_work_plan_id;
    END IF;
    IF v_responsible_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM work_plan_assignments
        WHERE tenant_id = v_tenant_id AND work_plan_id = v_work_plan_id
          AND principal_id = v_responsible_id AND assignment_kind = 'responsible' AND ended_at IS NULL
    ) THEN
        RAISE EXCEPTION 'responsible Principal must have an active responsible assignment'
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER work_plans_responsible_assignment_check
AFTER INSERT OR UPDATE OF responsible_principal_id ON work_plans
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION workplans_validate_responsible_assignment();

CREATE CONSTRAINT TRIGGER work_plan_assignments_responsible_check
AFTER INSERT OR UPDATE OR DELETE ON work_plan_assignments
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION workplans_validate_responsible_assignment();

CREATE TABLE work_plan_resource_targets (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    target_role text NOT NULL DEFAULT 'target',
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_resource_targets_plan_fk FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_resource_targets_resource_fk FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_resource_targets_creator_fk FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_resource_targets_role_valid CHECK (target_role IN ('target', 'impacted', 'dependency', 'observer')),
    CONSTRAINT work_plan_resource_targets_unique UNIQUE (tenant_id, work_plan_id, resource_id),
    CONSTRAINT work_plan_resource_targets_tenant_id_id_unique UNIQUE (tenant_id, id)
);
CREATE TRIGGER work_plan_resource_targets_immutable
BEFORE UPDATE OR DELETE ON work_plan_resource_targets
FOR EACH ROW EXECUTE FUNCTION workplans_reject_aggregate_delete();
CREATE INDEX work_plan_resource_targets_resource_idx
    ON work_plan_resource_targets (tenant_id, resource_id, work_plan_id);

CREATE TABLE work_plan_tasks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_type text NOT NULL DEFAULT 'manual',
    task_kind text NOT NULL DEFAULT 'general',
    title text NOT NULL,
    description text,
    ordinal integer NOT NULL,
    priority text NOT NULL DEFAULT 'normal',
    required boolean NOT NULL DEFAULT true,
    progress_weight integer NOT NULL DEFAULT 1,
    status text NOT NULL DEFAULT 'pending',
    assignee_principal_id uuid,
    due_at timestamptz,
    task_payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    result_summary text,
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    version bigint NOT NULL DEFAULT 1,
    client_request_id uuid,
    client_request_fingerprint text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_tasks_plan_fk FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_tasks_assignee_fk FOREIGN KEY (tenant_id, assignee_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_tasks_title_length CHECK (length(trim(title)) BETWEEN 1 AND 255),
    CONSTRAINT work_plan_tasks_description_length CHECK (description IS NULL OR length(description) <= 8000),
    CONSTRAINT work_plan_tasks_type_valid CHECK (task_type IN ('manual', 'automated', 'verification')),
    CONSTRAINT work_plan_tasks_kind_valid CHECK (task_kind ~ '^[a-z][a-z0-9_.-]{0,63}$'),
    CONSTRAINT work_plan_tasks_priority_valid CHECK (priority IN ('low', 'normal', 'high', 'urgent')),
    CONSTRAINT work_plan_tasks_status_valid CHECK (status IN (
        'pending', 'running', 'succeeded', 'failed', 'skipped', 'cancelled', 'indeterminate'
    )),
    CONSTRAINT work_plan_tasks_ordinal_positive CHECK (ordinal > 0),
    CONSTRAINT work_plan_tasks_weight_positive CHECK (progress_weight > 0),
    CONSTRAINT work_plan_tasks_payload_object CHECK (jsonb_typeof(task_payload) = 'object' AND jsonb_typeof(result) = 'object'),
    CONSTRAINT work_plan_tasks_result_length CHECK (result_summary IS NULL OR length(result_summary) <= 4000),
    CONSTRAINT work_plan_tasks_version_positive CHECK (version > 0),
    CONSTRAINT work_plan_tasks_idempotency_pair CHECK ((client_request_id IS NULL) = (client_request_fingerprint IS NULL)),
    CONSTRAINT work_plan_tasks_idempotency_fingerprint_length CHECK (client_request_fingerprint IS NULL OR length(client_request_fingerprint) = 64),
    CONSTRAINT work_plan_tasks_idempotency_unique UNIQUE (tenant_id, work_plan_id, client_request_id),
    CONSTRAINT work_plan_tasks_ordinal_unique UNIQUE (tenant_id, work_plan_id, ordinal),
    CONSTRAINT work_plan_tasks_tenant_work_plan_id_unique UNIQUE (tenant_id, work_plan_id, id),
    CONSTRAINT work_plan_tasks_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT work_plan_tasks_verification_required CHECK (task_type <> 'verification' OR required),
    CONSTRAINT work_plan_tasks_verification_not_skipped CHECK (task_type <> 'verification' OR status <> 'skipped')
);
CREATE FUNCTION workplans_guard_task_update()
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
    IF NEW.status <> OLD.status AND NOT (
        (OLD.status = 'pending' AND NEW.status IN ('running', 'skipped', 'cancelled')) OR
        (OLD.status = 'running' AND NEW.status IN ('pending', 'succeeded', 'failed', 'cancelled', 'indeterminate')) OR
        (OLD.status IN ('succeeded', 'failed', 'cancelled') AND NEW.status = 'pending') OR
        (OLD.status = 'indeterminate' AND NEW.status IN ('pending', 'succeeded', 'failed'))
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
CREATE TRIGGER work_plan_tasks_guard_update
BEFORE UPDATE ON work_plan_tasks
FOR EACH ROW EXECUTE FUNCTION workplans_guard_task_update();
CREATE TRIGGER work_plan_tasks_no_delete
BEFORE DELETE ON work_plan_tasks
FOR EACH ROW EXECUTE FUNCTION workplans_reject_aggregate_delete();
CREATE INDEX work_plan_tasks_plan_order_idx
    ON work_plan_tasks (tenant_id, work_plan_id, ordinal, id);
CREATE INDEX work_plan_tasks_assignee_idx
    ON work_plan_tasks (tenant_id, assignee_principal_id, status)
    WHERE assignee_principal_id IS NOT NULL;

CREATE TABLE work_plan_task_dependencies (
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    predecessor_task_id uuid NOT NULL,
    successor_task_id uuid NOT NULL,
    allow_skipped_predecessor boolean NOT NULL DEFAULT false,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, work_plan_id, predecessor_task_id, successor_task_id),
    CONSTRAINT work_plan_task_dependencies_predecessor_fk FOREIGN KEY (tenant_id, work_plan_id, predecessor_task_id)
        REFERENCES work_plan_tasks(tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_dependencies_successor_fk FOREIGN KEY (tenant_id, work_plan_id, successor_task_id)
        REFERENCES work_plan_tasks(tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_dependencies_creator_fk FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_dependencies_not_self CHECK (predecessor_task_id <> successor_task_id)
);
CREATE INDEX work_plan_task_dependencies_successor_idx
    ON work_plan_task_dependencies (tenant_id, work_plan_id, successor_task_id);

CREATE FUNCTION workplans_reject_dependency_cycle()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_locked_id uuid;
BEGIN
    SELECT id INTO v_locked_id FROM work_plans
    WHERE tenant_id = NEW.tenant_id AND id = NEW.work_plan_id FOR UPDATE;
    IF v_locked_id IS NULL THEN
        RAISE EXCEPTION 'WorkPlan not found for Task dependency' USING ERRCODE = '23503';
    END IF;

    IF EXISTS (
        WITH RECURSIVE reachable(task_id) AS (
            SELECT successor_task_id
            FROM work_plan_task_dependencies
            WHERE tenant_id = NEW.tenant_id AND work_plan_id = NEW.work_plan_id
              AND predecessor_task_id = NEW.successor_task_id
              AND NOT (TG_OP = 'UPDATE'
                       AND predecessor_task_id = OLD.predecessor_task_id
                       AND successor_task_id = OLD.successor_task_id)
            UNION
            SELECT d.successor_task_id
            FROM work_plan_task_dependencies d
            JOIN reachable r ON d.predecessor_task_id = r.task_id
            WHERE d.tenant_id = NEW.tenant_id AND d.work_plan_id = NEW.work_plan_id
              AND NOT (TG_OP = 'UPDATE'
                       AND d.predecessor_task_id = OLD.predecessor_task_id
                       AND d.successor_task_id = OLD.successor_task_id)
        )
        SELECT 1 FROM reachable WHERE task_id = NEW.predecessor_task_id
    ) THEN
        RAISE EXCEPTION 'Task dependency would create a cycle' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_task_dependencies_acyclic
BEFORE INSERT OR UPDATE ON work_plan_task_dependencies
FOR EACH ROW EXECUTE FUNCTION workplans_reject_dependency_cycle();

CREATE TABLE work_plan_task_attempts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    attempt_number integer NOT NULL,
    status text NOT NULL DEFAULT 'running',
    started_by_principal_id uuid NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    result_summary text,
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_task_attempts_task_fk FOREIGN KEY (tenant_id, work_plan_id, task_id)
        REFERENCES work_plan_tasks(tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_attempts_starter_fk FOREIGN KEY (tenant_id, started_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_attempts_number_positive CHECK (attempt_number > 0),
    CONSTRAINT work_plan_task_attempts_status_valid CHECK (status IN ('running', 'succeeded', 'failed', 'cancelled', 'indeterminate')),
    CONSTRAINT work_plan_task_attempts_finish_consistent CHECK ((status = 'running') = (finished_at IS NULL)),
    CONSTRAINT work_plan_task_attempts_result_object CHECK (jsonb_typeof(result) = 'object'),
    CONSTRAINT work_plan_task_attempts_result_length CHECK (result_summary IS NULL OR length(result_summary) <= 4000),
    CONSTRAINT work_plan_task_attempts_number_unique UNIQUE (tenant_id, task_id, attempt_number),
    CONSTRAINT work_plan_task_attempts_reference_unique UNIQUE (tenant_id, work_plan_id, task_id, id),
    CONSTRAINT work_plan_task_attempts_tenant_id_id_unique UNIQUE (tenant_id, id)
);
CREATE INDEX work_plan_task_attempts_task_idx
    ON work_plan_task_attempts (tenant_id, task_id, attempt_number DESC);
CREATE UNIQUE INDEX work_plan_task_attempts_one_running_idx
    ON work_plan_task_attempts (tenant_id, task_id)
    WHERE status = 'running';

CREATE FUNCTION workplans_guard_task_attempt()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_task_type text;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Task Attempts are immutable and cannot be deleted' USING ERRCODE = '23514';
    END IF;
    SELECT task_type INTO v_task_type FROM work_plan_tasks
    WHERE tenant_id = NEW.tenant_id AND work_plan_id = NEW.work_plan_id AND id = NEW.task_id;
    IF v_task_type IS NULL OR v_task_type = 'automated' THEN
        RAISE EXCEPTION 'Automated Tasks cannot create Attempts before Job integration' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'INSERT' AND (NEW.status <> 'running' OR NEW.finished_at IS NOT NULL) THEN
        RAISE EXCEPTION 'New Task Attempts must begin in running state' USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF OLD.status <> 'running'
           OR NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
           OR NEW.work_plan_id <> OLD.work_plan_id OR NEW.task_id <> OLD.task_id
           OR NEW.attempt_number <> OLD.attempt_number
           OR NEW.started_by_principal_id <> OLD.started_by_principal_id
           OR NEW.started_at <> OLD.started_at OR NEW.created_at <> OLD.created_at
           OR NEW.status NOT IN ('succeeded', 'failed', 'cancelled', 'indeterminate')
           OR NEW.finished_at IS NULL THEN
            RAISE EXCEPTION 'A running Attempt may only be closed once with a terminal result' USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_task_attempts_immutable
BEFORE INSERT OR UPDATE OR DELETE ON work_plan_task_attempts
FOR EACH ROW EXECUTE FUNCTION workplans_guard_task_attempt();

CREATE TABLE work_plan_task_resolutions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    resolved_by_principal_id uuid NOT NULL,
    outcome text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_task_resolutions_attempt_fk FOREIGN KEY (tenant_id, work_plan_id, task_id, attempt_id)
        REFERENCES work_plan_task_attempts(tenant_id, work_plan_id, task_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_resolutions_resolver_fk FOREIGN KEY (tenant_id, resolved_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_resolutions_outcome_valid CHECK (outcome IN ('succeeded', 'failed', 'not_applied')),
    CONSTRAINT work_plan_task_resolutions_reason CHECK (length(trim(reason)) BETWEEN 1 AND 2000),
    CONSTRAINT work_plan_task_resolutions_one_per_attempt UNIQUE (tenant_id, attempt_id)
);

CREATE FUNCTION workplans_validate_task_resolution()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_attempt_status text;
BEGIN
    SELECT status INTO v_attempt_status FROM work_plan_task_attempts
    WHERE tenant_id = NEW.tenant_id AND work_plan_id = NEW.work_plan_id
      AND task_id = NEW.task_id AND id = NEW.attempt_id;
    IF v_attempt_status <> 'indeterminate' THEN
        RAISE EXCEPTION 'Only an Indeterminate Attempt can be resolved' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_task_resolutions_validate
BEFORE INSERT ON work_plan_task_resolutions
FOR EACH ROW EXECUTE FUNCTION workplans_validate_task_resolution();

CREATE TABLE work_plan_task_evidence (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    evidence_kind text NOT NULL,
    operation_run_id uuid,
    external_uri text,
    label text NOT NULL,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_task_evidence_attempt_fk FOREIGN KEY (tenant_id, work_plan_id, task_id, attempt_id)
        REFERENCES work_plan_task_attempts(tenant_id, work_plan_id, task_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_evidence_operation_run_fk FOREIGN KEY (tenant_id, operation_run_id)
        REFERENCES operation_runs(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_evidence_creator_fk FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_evidence_kind_valid CHECK (evidence_kind IN ('operation_run', 'external_uri')),
    CONSTRAINT work_plan_task_evidence_reference_valid CHECK (
        (evidence_kind = 'operation_run' AND operation_run_id IS NOT NULL AND external_uri IS NULL)
        OR (evidence_kind = 'external_uri' AND operation_run_id IS NULL
            AND external_uri IS NOT NULL AND lower(external_uri) LIKE 'https://%' AND length(external_uri) <= 2048)
    ),
    CONSTRAINT work_plan_task_evidence_label_length CHECK (length(trim(label)) BETWEEN 1 AND 255)
);
CREATE INDEX work_plan_task_evidence_attempt_idx
    ON work_plan_task_evidence (tenant_id, attempt_id, created_at, id);

CREATE TABLE work_plan_task_skip_requests (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    requested_by_principal_id uuid NOT NULL,
    reason text NOT NULL,
    decision_status text NOT NULL DEFAULT 'pending',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_task_skip_requests_task_fk FOREIGN KEY (tenant_id, work_plan_id, task_id)
        REFERENCES work_plan_tasks(tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_skip_requests_requester_fk FOREIGN KEY (tenant_id, requested_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_skip_requests_reason CHECK (length(trim(reason)) BETWEEN 1 AND 2000),
    CONSTRAINT work_plan_task_skip_requests_status_valid CHECK (decision_status IN ('pending', 'approved', 'rejected')),
    CONSTRAINT work_plan_task_skip_requests_tenant_id_id_unique UNIQUE (tenant_id, id)
);
CREATE UNIQUE INDEX work_plan_task_skip_requests_one_pending_idx
    ON work_plan_task_skip_requests (tenant_id, task_id)
    WHERE decision_status = 'pending';

CREATE TABLE work_plan_task_skip_decisions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    skip_request_id uuid NOT NULL,
    decided_by_principal_id uuid NOT NULL,
    decision text NOT NULL,
    reason text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_task_skip_decisions_request_fk FOREIGN KEY (tenant_id, skip_request_id)
        REFERENCES work_plan_task_skip_requests(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_skip_decisions_decider_fk FOREIGN KEY (tenant_id, decided_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_task_skip_decisions_valid CHECK (
        decision IN ('approved', 'rejected') AND (reason IS NULL OR length(reason) <= 2000)
    ),
    CONSTRAINT work_plan_task_skip_decisions_one_per_request UNIQUE (tenant_id, skip_request_id)
);

CREATE FUNCTION workplans_validate_skip_decision()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_requester uuid;
    v_required boolean;
    v_task_type text;
    v_request_status text;
BEGIN
    SELECT r.requested_by_principal_id, t.required, t.task_type, r.decision_status
      INTO v_requester, v_required, v_task_type, v_request_status
    FROM work_plan_task_skip_requests r
    JOIN work_plan_tasks t ON t.tenant_id = r.tenant_id AND t.work_plan_id = r.work_plan_id AND t.id = r.task_id
    WHERE r.tenant_id = NEW.tenant_id AND r.id = NEW.skip_request_id;
    IF v_requester IS NULL OR v_request_status <> 'pending' OR NOT v_required OR v_task_type = 'verification'
       OR v_requester = NEW.decided_by_principal_id THEN
        RAISE EXCEPTION 'Required Task skip needs a distinct approver and cannot skip Verification Tasks' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_task_skip_decisions_validate
BEFORE INSERT ON work_plan_task_skip_decisions
FOR EACH ROW EXECUTE FUNCTION workplans_validate_skip_decision();

CREATE FUNCTION workplans_apply_skip_decision()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE work_plan_task_skip_requests
    SET decision_status = NEW.decision
    WHERE tenant_id = NEW.tenant_id AND id = NEW.skip_request_id AND decision_status = 'pending';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Skip request has already been decided' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_task_skip_decisions_apply
AFTER INSERT ON work_plan_task_skip_decisions
FOR EACH ROW EXECUTE FUNCTION workplans_apply_skip_decision();

CREATE FUNCTION workplans_guard_skip_request_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Task skip requests are retained as history' USING ERRCODE = '23514';
    END IF;
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.work_plan_id <> OLD.work_plan_id OR NEW.task_id <> OLD.task_id
       OR NEW.requested_by_principal_id <> OLD.requested_by_principal_id
       OR NEW.reason <> OLD.reason OR NEW.created_at <> OLD.created_at
       OR OLD.decision_status <> 'pending'
       OR NEW.decision_status NOT IN ('approved', 'rejected')
       OR NOT EXISTS (
           SELECT 1 FROM work_plan_task_skip_decisions d
           WHERE d.tenant_id = NEW.tenant_id AND d.skip_request_id = NEW.id
             AND d.decision = NEW.decision_status
       ) THEN
        RAISE EXCEPTION 'Only the append-only decision trigger may close a pending skip request' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_task_skip_requests_guard
BEFORE UPDATE OR DELETE ON work_plan_task_skip_requests
FOR EACH ROW EXECUTE FUNCTION workplans_guard_skip_request_update();

CREATE TABLE work_plan_completion_exceptions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    task_id uuid NOT NULL,
    granted_by_principal_id uuid NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_completion_exceptions_task_fk FOREIGN KEY (tenant_id, work_plan_id, task_id)
        REFERENCES work_plan_tasks(tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_completion_exceptions_granter_fk FOREIGN KEY (tenant_id, granted_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_completion_exceptions_reason CHECK (length(trim(reason)) BETWEEN 1 AND 2000),
    CONSTRAINT work_plan_completion_exceptions_one_per_task UNIQUE (tenant_id, task_id)
);

CREATE FUNCTION workplans_validate_completion_exception()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_required boolean;
    v_task_type text;
    v_status text;
BEGIN
    SELECT required, task_type, status INTO v_required, v_task_type, v_status
    FROM work_plan_tasks
    WHERE tenant_id = NEW.tenant_id AND work_plan_id = NEW.work_plan_id AND id = NEW.task_id;
    IF NOT v_required OR v_task_type = 'verification' OR v_status <> 'skipped' THEN
        RAISE EXCEPTION 'Completion Exception applies only to a skipped Required non-Verification Task' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_plan_completion_exceptions_validate
BEFORE INSERT ON work_plan_completion_exceptions
FOR EACH ROW EXECUTE FUNCTION workplans_validate_completion_exception();

CREATE TABLE work_plan_progress_changes (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    changed_by_principal_id uuid NOT NULL,
    previous_value integer,
    new_value integer NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_progress_changes_plan_fk FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_progress_changes_actor_fk FOREIGN KEY (tenant_id, changed_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_progress_changes_value CHECK (
        new_value BETWEEN 0 AND 100 AND (previous_value IS NULL OR previous_value BETWEEN 0 AND 100)
    ),
    CONSTRAINT work_plan_progress_changes_reason CHECK (length(trim(reason)) BETWEEN 1 AND 2000)
);
CREATE INDEX work_plan_progress_changes_plan_idx
    ON work_plan_progress_changes (tenant_id, work_plan_id, created_at DESC, id DESC);

CREATE TABLE work_plan_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    actor_principal_id uuid,
    event_type text NOT NULL,
    object_kind text NOT NULL DEFAULT 'work_plan',
    object_id uuid,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT work_plan_events_plan_fk FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_events_actor_fk FOREIGN KEY (tenant_id, actor_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT work_plan_events_type_length CHECK (length(trim(event_type)) BETWEEN 1 AND 120),
    CONSTRAINT work_plan_events_object_kind_valid CHECK (object_kind IN ('work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence', 'progress')),
    CONSTRAINT work_plan_events_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
);
CREATE INDEX work_plan_events_timeline_idx
    ON work_plan_events (tenant_id, work_plan_id, created_at DESC, id DESC);

CREATE FUNCTION workplans_reject_history_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER work_plan_task_evidence_append_only
BEFORE UPDATE OR DELETE ON work_plan_task_evidence
FOR EACH ROW EXECUTE FUNCTION workplans_reject_history_mutation();
CREATE TRIGGER work_plan_task_resolutions_append_only
BEFORE UPDATE OR DELETE ON work_plan_task_resolutions
FOR EACH ROW EXECUTE FUNCTION workplans_reject_history_mutation();
CREATE TRIGGER work_plan_task_skip_decisions_append_only
BEFORE UPDATE OR DELETE ON work_plan_task_skip_decisions
FOR EACH ROW EXECUTE FUNCTION workplans_reject_history_mutation();
CREATE TRIGGER work_plan_completion_exceptions_append_only
BEFORE UPDATE OR DELETE ON work_plan_completion_exceptions
FOR EACH ROW EXECUTE FUNCTION workplans_reject_history_mutation();
CREATE TRIGGER work_plan_progress_changes_append_only
BEFORE UPDATE OR DELETE ON work_plan_progress_changes
FOR EACH ROW EXECUTE FUNCTION workplans_reject_history_mutation();
CREATE TRIGGER work_plan_events_append_only
BEFORE UPDATE OR DELETE ON work_plan_events
FOR EACH ROW EXECUTE FUNCTION workplans_reject_history_mutation();
