-- Phase 3.3-C: bind a typed MTU Operation Plan to immutable Reconciliation
-- evidence. Plan provenance is kept outside desired_state so existing Adapter
-- and MTU Handler contracts continue to receive only action/interface/mtu.

ALTER TABLE resource_reconciliations
    DROP CONSTRAINT resource_reconciliations_plan_digest_pair,
    ADD CONSTRAINT resource_reconciliations_plan_digest_pair
        CHECK (plan_id IS NOT NULL OR plan_digest IS NULL);

ALTER TABLE operation_plans
    ADD COLUMN reconciliation_id uuid,
    ADD COLUMN reconciliation_binding jsonb,
    ADD CONSTRAINT operation_plans_reconciliation_same_tenant_fk
        FOREIGN KEY (tenant_id, reconciliation_id)
        REFERENCES resource_reconciliations (tenant_id, id) ON DELETE RESTRICT,
    ADD CONSTRAINT operation_plans_reconciliation_binding_pair
        CHECK (
            (reconciliation_id IS NULL AND reconciliation_binding IS NULL)
            OR
            (reconciliation_id IS NOT NULL
             AND reconciliation_binding IS NOT NULL
             AND jsonb_typeof(reconciliation_binding) = 'object'
             AND reconciliation_binding->>'reconciliation_id' = reconciliation_id::text)
        );

CREATE UNIQUE INDEX operation_plans_one_per_reconciliation_idx
    ON operation_plans (tenant_id, reconciliation_id)
    WHERE reconciliation_id IS NOT NULL;

CREATE FUNCTION operation_plans_guard_reconciliation_binding()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND OLD.reconciliation_id IS NOT NULL
       AND (NEW.reconciliation_id IS DISTINCT FROM OLD.reconciliation_id
            OR NEW.reconciliation_binding IS DISTINCT FROM OLD.reconciliation_binding) THEN
        RAISE EXCEPTION 'Operation Plan Reconciliation provenance is immutable once set'
            USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'DELETE' AND OLD.reconciliation_id IS NOT NULL THEN
        RAISE EXCEPTION 'Operation Plan with Reconciliation provenance cannot be deleted'
            USING ERRCODE = '23514';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER operation_plans_guard_reconciliation_binding
    BEFORE UPDATE OR DELETE ON operation_plans
    FOR EACH ROW EXECUTE FUNCTION operation_plans_guard_reconciliation_binding();
