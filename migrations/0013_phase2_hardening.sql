-- Keep Bridge/Bond source types valid when an existing master Interface is
-- edited, not only when a relation is created.
CREATE OR REPLACE FUNCTION network_validate_interface_relation_member_type()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);

    IF EXISTS (
        SELECT 1
          FROM interface_relations relation
         WHERE relation.tenant_id = NEW.tenant_id
           AND relation.source_interface_id = NEW.id
           AND (
                (relation.kind = 'bridge_member' AND NEW.interface_type <> 'bridge')
                OR (relation.kind = 'bond_member' AND NEW.interface_type <> 'bond')
           )
    ) THEN
        RAISE EXCEPTION 'Interface type cannot change while it is the source of an invalid Bridge/Bond membership relation'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM interface_relations relation
         WHERE relation.tenant_id = NEW.tenant_id
           AND relation.target_interface_id = NEW.id
           AND (
                (relation.kind = 'bridge_member' AND NEW.interface_type IN ('bridge', 'tunnel'))
                OR (relation.kind = 'bond_member' AND NEW.interface_type <> 'physical')
           )
    ) THEN
        RAISE EXCEPTION 'Interface type cannot change while it violates an existing Bridge/Bond membership relation'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_target_type_valid';
    END IF;

    RETURN NEW;
END;
$$;

-- Lease timestamps alone are not ownership tokens: a worker could finish
-- after expiry and accidentally persist results after another Core claimed
-- the same authorization. Each claim now has an unguessable UUID owner.
ALTER TABLE discovery_authorizations
    ADD COLUMN lease_owner uuid;

UPDATE discovery_authorizations
   SET lease_owner = gen_random_uuid()
 WHERE lease_until IS NOT NULL;

ALTER TABLE discovery_authorizations
    ADD CONSTRAINT discovery_authorizations_lease_owner_consistent
    CHECK ((lease_until IS NULL) = (lease_owner IS NULL));
