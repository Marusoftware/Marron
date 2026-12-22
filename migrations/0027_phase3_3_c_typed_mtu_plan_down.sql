DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM operation_plans
         WHERE reconciliation_id IS NOT NULL
    ) THEN
            RAISE EXCEPTION 'cannot roll back Phase 3.3-C while Reconciliation-linked Operations Plans exist';
    END IF;
END;
$$;

DROP TRIGGER operation_plans_guard_reconciliation_binding ON operation_plans;
DROP FUNCTION operation_plans_guard_reconciliation_binding();
DROP INDEX operation_plans_one_per_reconciliation_idx;

ALTER TABLE operation_plans
    DROP CONSTRAINT operation_plans_reconciliation_binding_pair,
    DROP CONSTRAINT operation_plans_reconciliation_same_tenant_fk,
    DROP COLUMN reconciliation_binding,
    DROP COLUMN reconciliation_id;

ALTER TABLE resource_reconciliations
    DROP CONSTRAINT resource_reconciliations_plan_digest_pair,
    ADD CONSTRAINT resource_reconciliations_plan_digest_pair
        CHECK ((plan_id IS NULL) = (plan_digest IS NULL));
