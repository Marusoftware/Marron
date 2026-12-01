-- Operations workflows, human-maintenance protection, and execution leases.
-- This migration follows Network Model (0007), IPAM (0008), and Adapter /
-- Discovery (0009) so the migration sequence remains deterministic across
-- the independently developed Phase 2 worktrees.

CREATE TABLE resource_protections (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    resource_id uuid NOT NULL,
    protection_kind text NOT NULL,
    reason text NOT NULL,
    details text,
    started_by_principal_id uuid NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    released_by_principal_id uuid,
    released_at timestamptz,
    release_kind text NOT NULL DEFAULT 'manual',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT resource_protections_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_protections_starter_fk
        FOREIGN KEY (tenant_id, started_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_protections_releaser_fk
        FOREIGN KEY (tenant_id, released_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_protections_kind_valid
        CHECK (protection_kind IN ('human_work', 'maintenance')),
    CONSTRAINT resource_protections_reason_not_empty
        CHECK (length(trim(reason)) BETWEEN 1 AND 500),
    CONSTRAINT resource_protections_details_length
        CHECK (details IS NULL OR length(details) <= 4000),
    CONSTRAINT resource_protections_release_kind_valid
        CHECK (release_kind IN ('manual', 'expired')),
    CONSTRAINT resource_protections_release_consistent CHECK (
        (released_at IS NULL AND released_by_principal_id IS NULL AND release_kind = 'manual')
        OR (released_at IS NOT NULL AND release_kind = 'expired' AND released_by_principal_id IS NULL)
        OR (released_at IS NOT NULL AND release_kind = 'manual' AND released_by_principal_id IS NOT NULL)
    ),
    CONSTRAINT resource_protections_expiry_after_start
        CHECK (expires_at IS NULL OR expires_at > started_at),
    CONSTRAINT resource_protections_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE UNIQUE INDEX resource_protections_one_active_per_resource_idx
    ON resource_protections (tenant_id, resource_id)
    WHERE released_at IS NULL;
CREATE INDEX resource_protections_tenant_active_idx
    ON resource_protections (tenant_id, started_at DESC)
    WHERE released_at IS NULL;

CREATE TABLE operation_plans (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    title text NOT NULL,
    operation text NOT NULL,
    adapter_id text NOT NULL,
    status text NOT NULL DEFAULT 'draft',
    requested_by_principal_id uuid NOT NULL,
    desired_state jsonb NOT NULL,
    adapter_authorizations jsonb NOT NULL DEFAULT '{}'::jsonb,
    adapter_preview jsonb NOT NULL DEFAULT '{}'::jsonb,
    capabilities jsonb NOT NULL DEFAULT '{}'::jsonb,
    validation jsonb NOT NULL DEFAULT '[]'::jsonb,
    impact jsonb NOT NULL DEFAULT '[]'::jsonb,
    preconditions jsonb NOT NULL DEFAULT '{}'::jsonb,
    plan_digest char(64),
    risk_level text NOT NULL DEFAULT 'normal',
    backup_supported boolean NOT NULL DEFAULT false,
    rollback_supported boolean NOT NULL DEFAULT false,
    management_connection_risk boolean NOT NULL DEFAULT false,
    approval_required boolean NOT NULL DEFAULT false,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    CONSTRAINT operation_plans_requester_fk
        FOREIGN KEY (tenant_id, requested_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_plans_title_not_empty
        CHECK (length(trim(title)) BETWEEN 1 AND 255),
    CONSTRAINT operation_plans_operation_not_empty
        CHECK (length(trim(operation)) BETWEEN 1 AND 100),
    CONSTRAINT operation_plans_adapter_id_not_empty
        CHECK (length(trim(adapter_id)) BETWEEN 1 AND 255),
    CONSTRAINT operation_plans_status_valid CHECK (status IN (
        'draft', 'previewed', 'approval_required', 'approved',
        'applying', 'partially_applied', 'applied',
        'verification_failed', 'verified', 'failed', 'rolled_back',
        'stale', 'cancelled'
    )),
    CONSTRAINT operation_plans_risk_valid
        CHECK (risk_level IN ('normal', 'elevated', 'high', 'critical')),
    CONSTRAINT operation_plans_json_shapes CHECK (
        jsonb_typeof(desired_state) = 'object'
        AND jsonb_typeof(adapter_authorizations) = 'object'
        AND jsonb_typeof(adapter_preview) = 'object'
        AND jsonb_typeof(capabilities) = 'object'
        AND jsonb_typeof(validation) = 'array'
        AND jsonb_typeof(impact) = 'array'
        AND jsonb_typeof(preconditions) = 'object'
    ),
    CONSTRAINT operation_plans_digest_valid CHECK (
        plan_digest IS NULL OR plan_digest ~ '^[0-9a-f]{64}$'
    ),
    CONSTRAINT operation_plans_last_error_length
        CHECK (last_error IS NULL OR length(last_error) <= 4000),
    CONSTRAINT operation_plans_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX operation_plans_tenant_created_idx
    ON operation_plans (tenant_id, created_at DESC, id DESC);
CREATE INDEX operation_plans_tenant_status_idx
    ON operation_plans (tenant_id, status, updated_at DESC);

CREATE TABLE operation_plan_resources (
    tenant_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, plan_id, resource_id),
    CONSTRAINT operation_plan_resources_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_plan_resources_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT
);

CREATE INDEX operation_plan_resources_resource_idx
    ON operation_plan_resources (tenant_id, resource_id, plan_id);

CREATE TABLE operation_plan_steps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    ordinal integer NOT NULL,
    resource_id uuid,
    capability text NOT NULL,
    action text NOT NULL,
    description text NOT NULL,
    before_state jsonb,
    desired_state jsonb NOT NULL DEFAULT '{}'::jsonb,
    rollback_supported boolean NOT NULL DEFAULT false,
    management_connection_risk boolean NOT NULL DEFAULT false,
    status text NOT NULL DEFAULT 'pending',
    last_result jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT operation_plan_steps_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_plan_steps_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_plan_steps_ordinal_positive CHECK (ordinal > 0),
    CONSTRAINT operation_plan_steps_capability_not_empty CHECK (length(trim(capability)) > 0),
    CONSTRAINT operation_plan_steps_action_not_empty CHECK (length(trim(action)) > 0),
    CONSTRAINT operation_plan_steps_description_not_empty CHECK (length(trim(description)) > 0),
    CONSTRAINT operation_plan_steps_status_valid
        CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'skipped', 'rolled_back')),
    CONSTRAINT operation_plan_steps_json_shapes CHECK (
        jsonb_typeof(desired_state) = 'object' AND jsonb_typeof(last_result) = 'object'
    ),
    CONSTRAINT operation_plan_steps_ordinal_unique UNIQUE (tenant_id, plan_id, ordinal),
    CONSTRAINT operation_plan_steps_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX operation_plan_steps_tenant_plan_idx
    ON operation_plan_steps (tenant_id, plan_id, ordinal);

CREATE TABLE operation_approvals (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    approver_principal_id uuid NOT NULL,
    plan_digest char(64) NOT NULL,
    decision text NOT NULL,
    comment text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT operation_approvals_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_approvals_approver_fk
        FOREIGN KEY (tenant_id, approver_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_approvals_digest_valid
        CHECK (plan_digest ~ '^[0-9a-f]{64}$'),
    CONSTRAINT operation_approvals_decision_valid
        CHECK (decision IN ('approved', 'rejected')),
    CONSTRAINT operation_approvals_comment_length
        CHECK (comment IS NULL OR length(comment) <= 4000),
    CONSTRAINT operation_approvals_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX operation_approvals_tenant_plan_idx
    ON operation_approvals (tenant_id, plan_id, created_at DESC);

CREATE TABLE operation_runs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    phase text NOT NULL,
    status text NOT NULL DEFAULT 'running',
    started_by_principal_id uuid NOT NULL,
    adapter_run_id text,
    summary text,
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    error text,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CONSTRAINT operation_runs_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_runs_starter_fk
        FOREIGN KEY (tenant_id, started_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_runs_phase_valid
        CHECK (phase IN ('backup', 'apply', 'verify', 'rollback')),
    CONSTRAINT operation_runs_status_valid
        CHECK (status IN ('running', 'succeeded', 'partial', 'failed')),
    CONSTRAINT operation_runs_result_object CHECK (jsonb_typeof(result) = 'object'),
    CONSTRAINT operation_runs_completion_consistent
        CHECK ((status = 'running') = (completed_at IS NULL)),
    CONSTRAINT operation_runs_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX operation_runs_tenant_plan_idx
    ON operation_runs (tenant_id, plan_id, started_at DESC);

CREATE TABLE operation_run_steps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    run_id uuid NOT NULL,
    plan_step_id uuid NOT NULL,
    status text NOT NULL,
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    error text,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CONSTRAINT operation_run_steps_run_fk
        FOREIGN KEY (tenant_id, run_id)
        REFERENCES operation_runs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_run_steps_plan_step_fk
        FOREIGN KEY (tenant_id, plan_step_id)
        REFERENCES operation_plan_steps (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_run_steps_status_valid
        CHECK (status IN ('running', 'succeeded', 'failed', 'skipped')),
    CONSTRAINT operation_run_steps_result_object CHECK (jsonb_typeof(result) = 'object'),
    CONSTRAINT operation_run_steps_completion_consistent
        CHECK ((status = 'running') = (completed_at IS NULL))
);

CREATE INDEX operation_run_steps_tenant_run_idx
    ON operation_run_steps (tenant_id, run_id, started_at);

CREATE TABLE operation_resource_locks (
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    run_id uuid NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT now(),
    lease_expires_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, resource_id),
    CONSTRAINT operation_resource_locks_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_resource_locks_plan_fk
        FOREIGN KEY (tenant_id, plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_resource_locks_run_fk
        FOREIGN KEY (tenant_id, run_id)
        REFERENCES operation_runs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_resource_locks_lease_valid CHECK (lease_expires_at > acquired_at)
);

CREATE INDEX operation_resource_locks_expiry_idx
    ON operation_resource_locks (lease_expires_at);
