DROP TRIGGER IF EXISTS ports_protect_port_link_endpoints ON ports;
DROP FUNCTION IF EXISTS network_protect_port_link_endpoints();

-- Restore the original free-form position representation on downgrade.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM ports WHERE face IS NOT NULL AND position IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'cannot downgrade Port faces while a Port also has descriptive position data';
    END IF;
END;
$$;

UPDATE ports SET position = COALESCE(position, face) WHERE face IS NOT NULL;

CREATE OR REPLACE FUNCTION network_validate_port_link()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    source_resource_id uuid;
    target_resource_id uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT resource_id INTO source_resource_id
      FROM ports WHERE tenant_id = NEW.tenant_id AND id = NEW.source_port_id;
    SELECT resource_id INTO target_resource_id
      FROM ports WHERE tenant_id = NEW.tenant_id AND id = NEW.target_port_id;
    IF source_resource_id IS NULL OR target_resource_id IS NULL THEN
        RAISE EXCEPTION 'PortLink endpoints must exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'port_links_port_fk';
    END IF;
    IF source_resource_id <> target_resource_id THEN
        RAISE EXCEPTION 'PortLink endpoints must belong to the same Resource'
            USING ERRCODE = '23514', CONSTRAINT = 'port_links_same_resource';
    END IF;
    IF EXISTS (
        SELECT 1 FROM port_links existing
         WHERE existing.tenant_id = NEW.tenant_id
           AND existing.id IS DISTINCT FROM NEW.id
           AND NEW.source_port_id IN (existing.source_port_id, existing.target_port_id)
    ) OR EXISTS (
        SELECT 1 FROM port_links existing
         WHERE existing.tenant_id = NEW.tenant_id
           AND existing.id IS DISTINCT FROM NEW.id
           AND NEW.target_port_id IN (existing.source_port_id, existing.target_port_id)
    ) THEN
        RAISE EXCEPTION 'a Port can have only one internal pass-through link'
            USING ERRCODE = '23505', CONSTRAINT = 'port_links_port_unique';
    END IF;
    RETURN NEW;
END;
$$;

ALTER TABLE ports DROP CONSTRAINT IF EXISTS ports_face_not_empty;
ALTER TABLE ports DROP COLUMN IF EXISTS face;
