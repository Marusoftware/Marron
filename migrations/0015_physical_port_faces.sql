-- Separate a Port's oriented face from its free-form chassis/panel location.
-- This keeps front/rear topology explicit while leaving room for other faces
-- (for example top, bottom, left, right, or vendor-specific orientations).
ALTER TABLE ports ADD COLUMN face text;

-- Earlier clients stored front/rear in the free-form position field. Preserve
-- that meaning and free position for descriptive placement data.
UPDATE ports
   SET face = CASE lower(btrim(position))
       WHEN 'front' THEN 'front'
       WHEN 'rear' THEN 'rear'
       WHEN 'back' THEN 'rear'
   END,
       position = NULL
 WHERE lower(btrim(position)) IN ('front', 'rear', 'back');

-- PortLinks created by the earlier API did not yet enforce front/rear roles.
-- Do not silently bless ambiguous existing topology during an upgrade: ask
-- operators to correct those endpoints before this migration is applied.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM port_links link
          JOIN ports source ON source.tenant_id = link.tenant_id AND source.id = link.source_port_id
          JOIN ports target ON target.tenant_id = link.tenant_id AND target.id = link.target_port_id
         WHERE source.resource_id <> target.resource_id
            OR lower(btrim(source.face)) IS DISTINCT FROM 'front'
            OR lower(btrim(target.face)) IS DISTINCT FROM 'rear'
    ) THEN
        RAISE EXCEPTION 'existing PortLinks must connect a front Port to a rear Port on the same Resource before applying migration 0015';
    END IF;
END;
$$;

ALTER TABLE ports
    ADD CONSTRAINT ports_face_not_empty
        CHECK (face IS NULL OR (length(btrim(face)) > 0 AND length(face) <= 80));

CREATE OR REPLACE FUNCTION network_validate_port_link()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    source_resource_id uuid;
    target_resource_id uuid;
    source_face text;
    target_face text;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT resource_id, lower(btrim(face))
      INTO source_resource_id, source_face
      FROM ports WHERE tenant_id = NEW.tenant_id AND id = NEW.source_port_id;
    SELECT resource_id, lower(btrim(face))
      INTO target_resource_id, target_face
      FROM ports WHERE tenant_id = NEW.tenant_id AND id = NEW.target_port_id;

    IF source_resource_id IS NULL OR target_resource_id IS NULL THEN
        RAISE EXCEPTION 'PortLink endpoints must exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'port_links_port_fk';
    END IF;
    IF source_resource_id <> target_resource_id THEN
        RAISE EXCEPTION 'PortLink endpoints must belong to the same Resource'
            USING ERRCODE = '23514', CONSTRAINT = 'port_links_same_resource';
    END IF;
    IF source_face IS DISTINCT FROM 'front' OR target_face IS DISTINCT FROM 'rear' THEN
        RAISE EXCEPTION 'PortLink must connect a front Port to a rear Port'
            USING ERRCODE = '23514', CONSTRAINT = 'port_links_front_rear_faces';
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

-- A Port cannot be moved to another Resource or face when an existing
-- pass-through would become invalid. PortLink and Port writes share the same
-- tenant advisory lock, so these checks serialize with topology mutations.
CREATE FUNCTION network_protect_port_link_endpoints()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    IF EXISTS (
        SELECT 1
          FROM port_links link
          JOIN ports peer
            ON peer.tenant_id = link.tenant_id AND peer.id = link.target_port_id
         WHERE link.tenant_id = NEW.tenant_id
           AND link.source_port_id = NEW.id
           AND (
               peer.resource_id <> NEW.resource_id
               OR lower(btrim(NEW.face)) IS DISTINCT FROM 'front'
               OR lower(btrim(peer.face)) IS DISTINCT FROM 'rear'
           )
    ) OR EXISTS (
        SELECT 1
          FROM port_links link
          JOIN ports peer
            ON peer.tenant_id = link.tenant_id AND peer.id = link.source_port_id
         WHERE link.tenant_id = NEW.tenant_id
           AND link.target_port_id = NEW.id
           AND (
               peer.resource_id <> NEW.resource_id
               OR lower(btrim(NEW.face)) IS DISTINCT FROM 'rear'
               OR lower(btrim(peer.face)) IS DISTINCT FROM 'front'
           )
    ) THEN
        RAISE EXCEPTION 'Port update would invalidate an existing PortLink'
            USING ERRCODE = '23514', CONSTRAINT = 'port_links_port_face_protected';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER ports_protect_port_link_endpoints
    BEFORE UPDATE OF resource_id, face ON ports
    FOR EACH ROW EXECUTE FUNCTION network_protect_port_link_endpoints();
