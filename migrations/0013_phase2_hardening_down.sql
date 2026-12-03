ALTER TABLE discovery_authorizations
    DROP CONSTRAINT discovery_authorizations_lease_owner_consistent,
    DROP COLUMN lease_owner;

-- Restore the previous target-only validation trigger implementation.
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
