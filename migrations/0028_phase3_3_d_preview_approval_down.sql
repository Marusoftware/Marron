-- Do not discard the Preview / Approval evidence that this migration adds.
-- Phase 3.3-C already protects Reconciliation-linked Plans from removal, so
-- D must preserve its binding while that data exists as well.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM operation_plans WHERE reconciliation_id IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'cannot roll back Phase 3.3-D while Reconciliation-linked Operations Plans exist';
    END IF;
    IF EXISTS (SELECT 1 FROM operation_approvals) THEN
        RAISE EXCEPTION 'cannot roll back Phase 3.3-D while Operation Approval history exists';
    END IF;
END;
$$;

DROP TRIGGER operation_plans_guard_reconciliation_binding ON operation_plans;
UPDATE operation_plans
   SET reconciliation_binding = reconciliation_binding - 'authorization_revision'
 WHERE reconciliation_id IS NOT NULL;
CREATE TRIGGER operation_plans_guard_reconciliation_binding
    BEFORE UPDATE OR DELETE ON operation_plans
    FOR EACH ROW EXECUTE FUNCTION operation_plans_guard_reconciliation_binding();

DROP TRIGGER operation_approvals_reject_truncate ON operation_approvals;
DROP TRIGGER operation_approvals_guard_history ON operation_approvals;
DROP FUNCTION operation_approvals_guard_history();
DROP TRIGGER operation_approvals_validate_preview_binding ON operation_approvals;
DROP FUNCTION operation_approvals_validate_preview_binding();

DROP INDEX operation_approvals_current_preview_idx;
ALTER TABLE operation_approvals
    DROP CONSTRAINT operation_approvals_invalidation_consistent,
    DROP CONSTRAINT operation_approvals_expiry_after_creation,
    DROP CONSTRAINT operation_approvals_preview_revision_positive,
    DROP COLUMN invalidation_reason,
    DROP COLUMN invalidated_at,
    DROP COLUMN expires_at,
    DROP COLUMN preview_revision,
    DROP COLUMN preview_id;

DROP INDEX operation_plans_preview_identity_idx;
ALTER TABLE operation_plans
    DROP CONSTRAINT operation_plans_preview_revision_nonnegative,
    DROP CONSTRAINT operation_plans_preview_identity_consistent,
    DROP COLUMN preview_revision,
    DROP COLUMN preview_id;
