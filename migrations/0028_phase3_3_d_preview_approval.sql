-- Phase 3.3-D: give every Preview a durable identity and bind human
-- Approvals to that exact Preview instance. Historical Approval rows remain
-- available and can be invalidated without deleting audit evidence.

-- Phase 3.3-C did not persist the Authorization row revision separately from
-- its fingerprint. Add the updated_at revision to already-created immutable
-- bindings as a one-time schema migration while the guard trigger is paused.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM operation_plans plan
         WHERE plan.reconciliation_id IS NOT NULL
           AND NOT EXISTS (
               SELECT 1 FROM discovery_authorizations authz
                WHERE authz.tenant_id=plan.tenant_id
                  AND authz.id=(plan.reconciliation_binding->>'authorization_id')::uuid
           )
    ) THEN
        RAISE EXCEPTION 'cannot add Reconciliation Authorization revision because a bound Authorization is missing';
    END IF;
END;
$$;

DROP TRIGGER operation_plans_guard_reconciliation_binding ON operation_plans;
UPDATE operation_plans plan
   SET reconciliation_binding = plan.reconciliation_binding || jsonb_build_object(
       'authorization_revision', authz.updated_at
   )
  FROM discovery_authorizations authz
 WHERE plan.reconciliation_id IS NOT NULL
   AND authz.tenant_id=plan.tenant_id
   AND authz.id=(plan.reconciliation_binding->>'authorization_id')::uuid
   AND NOT (plan.reconciliation_binding ? 'authorization_revision');
CREATE TRIGGER operation_plans_guard_reconciliation_binding
    BEFORE UPDATE OR DELETE ON operation_plans
    FOR EACH ROW EXECUTE FUNCTION operation_plans_guard_reconciliation_binding();

ALTER TABLE operation_plans
    ADD COLUMN preview_id uuid,
    ADD COLUMN preview_revision bigint NOT NULL DEFAULT 0;

-- Preserve existing non-Reconciliation Plans and their existing digests.
-- Their initial Preview identity is recorded for Approval consistency, while
-- the legacy digest contract remains unchanged.
UPDATE operation_plans
   SET preview_id = gen_random_uuid(),
       preview_revision = 1,
       expires_at = COALESCE(expires_at, clock_timestamp() + interval '30 minutes')
 WHERE plan_digest IS NOT NULL;

ALTER TABLE operation_plans
    ADD CONSTRAINT operation_plans_preview_identity_consistent CHECK (
        (plan_digest IS NULL AND preview_id IS NULL AND preview_revision = 0)
        OR
        (plan_digest IS NOT NULL AND preview_id IS NOT NULL AND preview_revision > 0 AND expires_at IS NOT NULL)
    ),
    ADD CONSTRAINT operation_plans_preview_revision_nonnegative CHECK (preview_revision >= 0);

CREATE UNIQUE INDEX operation_plans_preview_identity_idx
    ON operation_plans (tenant_id, id, preview_id, preview_revision)
    WHERE preview_id IS NOT NULL;

ALTER TABLE operation_approvals
    ADD COLUMN preview_id uuid,
    ADD COLUMN preview_revision bigint NOT NULL DEFAULT 0,
    ADD COLUMN expires_at timestamptz,
    ADD COLUMN invalidated_at timestamptz,
    ADD COLUMN invalidation_reason text;

UPDATE operation_approvals approval
   SET preview_id = plan.preview_id,
       preview_revision = plan.preview_revision,
       expires_at = GREATEST(
           approval.created_at + interval '1 second',
           LEAST(plan.expires_at, approval.created_at + interval '30 minutes')
       ),
       invalidated_at = CASE
           WHEN plan.expires_at <= approval.created_at THEN clock_timestamp()
           ELSE NULL
       END,
       invalidation_reason = CASE
           WHEN plan.expires_at <= approval.created_at THEN 'legacy_approval_after_preview_expiry'
           ELSE NULL
       END
  FROM operation_plans plan
 WHERE plan.tenant_id = approval.tenant_id
   AND plan.id = approval.plan_id;

ALTER TABLE operation_approvals
    ALTER COLUMN preview_id SET NOT NULL,
    ALTER COLUMN expires_at SET NOT NULL,
    ADD CONSTRAINT operation_approvals_preview_revision_positive CHECK (preview_revision > 0),
    ADD CONSTRAINT operation_approvals_expiry_after_creation CHECK (expires_at > created_at),
    ADD CONSTRAINT operation_approvals_invalidation_consistent CHECK (
        (invalidated_at IS NULL AND invalidation_reason IS NULL)
        OR
        (invalidated_at IS NOT NULL AND invalidation_reason IS NOT NULL
         AND length(trim(invalidation_reason)) BETWEEN 1 AND 255)
    );

CREATE INDEX operation_approvals_current_preview_idx
    ON operation_approvals (tenant_id, plan_id, preview_id, preview_revision, plan_digest, expires_at)
    WHERE decision = 'approved' AND invalidated_at IS NULL;

-- Serialize inserts with Preview refresh by locking the owning Plan row.
-- This prevents a delayed Approval insert from resurrecting an old Preview.
CREATE FUNCTION operation_approvals_validate_preview_binding()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_plan record;
BEGIN
    SELECT requested_by_principal_id, preview_id, preview_revision,
           plan_digest, expires_at
      INTO current_plan
      FROM operation_plans
     WHERE tenant_id = NEW.tenant_id AND id = NEW.plan_id
     FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Approval Plan does not exist' USING ERRCODE = '23503';
    END IF;
    IF NEW.approver_principal_id = current_plan.requested_by_principal_id THEN
        RAISE EXCEPTION 'Plan requester cannot approve their own Plan' USING ERRCODE = '23514';
    END IF;
    IF NEW.preview_id IS DISTINCT FROM current_plan.preview_id
       OR NEW.preview_revision IS DISTINCT FROM current_plan.preview_revision
       OR NEW.plan_digest IS DISTINCT FROM current_plan.plan_digest THEN
        RAISE EXCEPTION 'Approval must bind to the current Plan Preview identity and digest'
            USING ERRCODE = '23514';
    END IF;
    IF current_plan.expires_at IS NULL
       OR current_plan.expires_at <= clock_timestamp()
       OR NEW.expires_at <= clock_timestamp()
       OR NEW.expires_at > current_plan.expires_at THEN
        RAISE EXCEPTION 'Approval Preview has expired or Approval exceeds Preview expiry'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER operation_approvals_validate_preview_binding
    BEFORE INSERT ON operation_approvals
    FOR EACH ROW EXECUTE FUNCTION operation_approvals_validate_preview_binding();

CREATE FUNCTION operation_approvals_guard_history()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'Operation Approval history is append-only';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.plan_id IS DISTINCT FROM OLD.plan_id
       OR NEW.approver_principal_id IS DISTINCT FROM OLD.approver_principal_id
       OR NEW.plan_digest IS DISTINCT FROM OLD.plan_digest
       OR NEW.preview_id IS DISTINCT FROM OLD.preview_id
       OR NEW.preview_revision IS DISTINCT FROM OLD.preview_revision
       OR NEW.expires_at IS DISTINCT FROM OLD.expires_at
       OR NEW.decision IS DISTINCT FROM OLD.decision
       OR NEW.comment IS DISTINCT FROM OLD.comment
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'Operation Approval identity and decision are immutable'
            USING ERRCODE = '23514';
    END IF;
    IF OLD.invalidated_at IS NOT NULL
       AND (NEW.invalidated_at IS DISTINCT FROM OLD.invalidated_at
            OR NEW.invalidation_reason IS DISTINCT FROM OLD.invalidation_reason) THEN
        RAISE EXCEPTION 'Operation Approval invalidation is immutable once recorded'
            USING ERRCODE = '23514';
    END IF;
    IF OLD.invalidated_at IS NULL AND NEW.invalidated_at IS NOT NULL
       AND (NEW.invalidated_at < OLD.created_at
            OR NEW.invalidation_reason IS NULL
            OR length(trim(NEW.invalidation_reason)) NOT BETWEEN 1 AND 255) THEN
        RAISE EXCEPTION 'Operation Approval invalidation requires a valid timestamp and reason'
            USING ERRCODE = '23514';
    END IF;
    IF OLD.invalidated_at IS NULL AND NEW.invalidated_at IS NULL
       AND NEW.invalidation_reason IS DISTINCT FROM OLD.invalidation_reason THEN
        RAISE EXCEPTION 'Operation Approval invalidation reason requires an invalidation timestamp'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER operation_approvals_guard_history
    BEFORE UPDATE OR DELETE ON operation_approvals
    FOR EACH ROW EXECUTE FUNCTION operation_approvals_guard_history();

CREATE TRIGGER operation_approvals_reject_truncate
    BEFORE TRUNCATE ON operation_approvals
    FOR EACH STATEMENT EXECUTE FUNCTION operation_approvals_guard_history();
