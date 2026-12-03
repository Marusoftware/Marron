-- Phase 2 P1: rack placement, internal Port links, and MapGroup target integrity.

CREATE TABLE racks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    total_units integer NOT NULL,
    location text,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT racks_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT racks_resource_unique UNIQUE (tenant_id, resource_id),
    CONSTRAINT racks_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT racks_units_valid CHECK (total_units BETWEEN 1 AND 100),
    CONSTRAINT racks_location_length CHECK (location IS NULL OR length(location) <= 255),
    CONSTRAINT racks_description_length CHECK (description IS NULL OR length(description) <= 2000)
);

CREATE INDEX racks_tenant_resource_idx ON racks (tenant_id, resource_id);

CREATE FUNCTION racks_validate_resource_kind()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    resource_kind text;
BEGIN
    SELECT lower(kind) INTO resource_kind
      FROM resources
     WHERE tenant_id = NEW.tenant_id AND id = NEW.resource_id
     FOR KEY SHARE;
    IF resource_kind IS DISTINCT FROM 'rack' THEN
        RAISE EXCEPTION 'Rack profile requires a Resource with kind rack'
            USING ERRCODE = '23514', CONSTRAINT = 'racks_resource_kind_valid';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER racks_validate_resource_kind
    BEFORE INSERT OR UPDATE OF tenant_id, resource_id ON racks
    FOR EACH ROW EXECUTE FUNCTION racks_validate_resource_kind();

CREATE FUNCTION resources_protect_rack_kind()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.kind IS DISTINCT FROM OLD.kind AND lower(NEW.kind) <> 'rack'
       AND EXISTS (
           SELECT 1 FROM racks
            WHERE tenant_id = OLD.tenant_id AND resource_id = OLD.id
       ) THEN
        RAISE EXCEPTION 'remove the Rack profile before changing its Resource kind'
            USING ERRCODE = '23514', CONSTRAINT = 'racks_resource_kind_valid';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER resources_protect_rack_kind
    BEFORE UPDATE OF kind ON resources
    FOR EACH ROW EXECUTE FUNCTION resources_protect_rack_kind();

CREATE TABLE rack_mounts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    rack_id uuid NOT NULL,
    mounted_resource_id uuid NOT NULL,
    start_u integer NOT NULL,
    height_u integer NOT NULL,
    side text NOT NULL DEFAULT 'front',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT rack_mounts_rack_fk
        FOREIGN KEY (tenant_id, rack_id)
        REFERENCES racks (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT rack_mounts_resource_fk
        FOREIGN KEY (tenant_id, mounted_resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT rack_mounts_resource_unique UNIQUE (tenant_id, mounted_resource_id),
    CONSTRAINT rack_mounts_units_positive CHECK (start_u > 0 AND height_u > 0),
    CONSTRAINT rack_mounts_side_valid CHECK (side IN ('front', 'rear', 'both'))
);

CREATE INDEX rack_mounts_tenant_rack_idx ON rack_mounts (tenant_id, rack_id, start_u);

CREATE FUNCTION rack_mounts_validate_placement()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    rack_resource_id uuid;
    rack_units integer;
BEGIN
    SELECT resource_id, total_units
      INTO rack_resource_id, rack_units
      FROM racks
     WHERE tenant_id = NEW.tenant_id AND id = NEW.rack_id
     FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Rack does not exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'rack_mounts_rack_fk';
    END IF;
    IF NEW.mounted_resource_id = rack_resource_id THEN
        RAISE EXCEPTION 'a Rack Resource cannot be mounted inside itself'
            USING ERRCODE = '23514', CONSTRAINT = 'rack_mounts_not_rack_itself';
    END IF;
    IF NEW.start_u + NEW.height_u - 1 > rack_units THEN
        RAISE EXCEPTION 'rack mount exceeds the Rack unit capacity'
            USING ERRCODE = '23514', CONSTRAINT = 'rack_mounts_within_capacity';
    END IF;
    IF EXISTS (
        SELECT 1
          FROM rack_mounts existing
         WHERE existing.tenant_id = NEW.tenant_id
           AND existing.rack_id = NEW.rack_id
           AND existing.id IS DISTINCT FROM NEW.id
           AND (NEW.side = 'both' OR existing.side = 'both' OR existing.side = NEW.side)
           AND NEW.start_u < existing.start_u + existing.height_u
           AND existing.start_u < NEW.start_u + NEW.height_u
    ) THEN
        RAISE EXCEPTION 'Rack unit range is already occupied on the selected side'
            USING ERRCODE = '23505', CONSTRAINT = 'rack_mounts_no_overlap';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER rack_mounts_validate_placement
    BEFORE INSERT OR UPDATE OF tenant_id, rack_id, mounted_resource_id, start_u, height_u, side
    ON rack_mounts
    FOR EACH ROW EXECUTE FUNCTION rack_mounts_validate_placement();

CREATE FUNCTION racks_protect_capacity_reduction()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.total_units < OLD.total_units AND EXISTS (
        SELECT 1
          FROM rack_mounts
         WHERE tenant_id = OLD.tenant_id
           AND rack_id = OLD.id
           AND start_u + height_u - 1 > NEW.total_units
    ) THEN
        RAISE EXCEPTION 'remove or move Rack mounts before reducing unit capacity'
            USING ERRCODE = '23514', CONSTRAINT = 'racks_capacity_covers_mounts';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER racks_protect_capacity_reduction
    BEFORE UPDATE OF total_units ON racks
    FOR EACH ROW EXECUTE FUNCTION racks_protect_capacity_reduction();

-- A PortLink represents an internal pass-through (for example, a patch panel
-- front-to-rear pair). External patch cords remain Connections with Cables.
CREATE TABLE port_links (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    source_port_id uuid NOT NULL,
    target_port_id uuid NOT NULL,
    kind text NOT NULL DEFAULT 'patch_panel_through',
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT port_links_source_fk
        FOREIGN KEY (tenant_id, source_port_id)
        REFERENCES ports (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT port_links_target_fk
        FOREIGN KEY (tenant_id, target_port_id)
        REFERENCES ports (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT port_links_not_self CHECK (source_port_id <> target_port_id),
    CONSTRAINT port_links_kind_valid CHECK (kind IN ('patch_panel_through')),
    CONSTRAINT port_links_description_length CHECK (description IS NULL OR length(description) <= 2000)
);

CREATE UNIQUE INDEX port_links_pair_unique_idx
    ON port_links (tenant_id, LEAST(source_port_id, target_port_id), GREATEST(source_port_id, target_port_id));
CREATE UNIQUE INDEX port_links_source_unique_idx ON port_links (tenant_id, source_port_id);
CREATE UNIQUE INDEX port_links_target_unique_idx ON port_links (tenant_id, target_port_id);
CREATE INDEX port_links_tenant_target_idx ON port_links (tenant_id, target_port_id);

CREATE FUNCTION network_validate_port_link()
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

CREATE TRIGGER port_links_validate
    BEFORE INSERT OR UPDATE OF tenant_id, source_port_id, target_port_id, kind
    ON port_links
    FOR EACH ROW EXECUTE FUNCTION network_validate_port_link();

-- member_kind/member_id remains a compact polymorphic presentation reference.
-- The target-row lock closes the insert-vs-delete race. Target deletes clean up
-- membership in the same transaction, including direct SQL deletes.
DELETE FROM map_group_members member
 WHERE (member.member_kind = 'resource' AND NOT EXISTS (
            SELECT 1 FROM resources target
             WHERE target.tenant_id = member.tenant_id AND target.id = member.member_id
        ))
    OR (member.member_kind = 'vlan' AND NOT EXISTS (
            SELECT 1 FROM vlans target
             WHERE target.tenant_id = member.tenant_id AND target.id = member.member_id
        ))
    OR (member.member_kind = 'l2_domain' AND NOT EXISTS (
            SELECT 1 FROM l2_domains target
             WHERE target.tenant_id = member.tenant_id AND target.id = member.member_id
        ));

CREATE FUNCTION map_group_members_validate_target()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    target_exists boolean := false;
BEGIN
    IF NEW.member_kind = 'resource' THEN
        SELECT true INTO target_exists FROM resources
         WHERE tenant_id = NEW.tenant_id AND id = NEW.member_id FOR KEY SHARE;
    ELSIF NEW.member_kind = 'vlan' THEN
        SELECT true INTO target_exists FROM vlans
         WHERE tenant_id = NEW.tenant_id AND id = NEW.member_id FOR KEY SHARE;
    ELSIF NEW.member_kind = 'l2_domain' THEN
        SELECT true INTO target_exists FROM l2_domains
         WHERE tenant_id = NEW.tenant_id AND id = NEW.member_id FOR KEY SHARE;
    ELSE
        RAISE EXCEPTION 'unsupported MapGroup member kind: %', NEW.member_kind
            USING ERRCODE = '23514', CONSTRAINT = 'map_group_members_kind_valid';
    END IF;
    IF target_exists IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'MapGroup member target does not exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'map_group_members_target_fk';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER map_group_members_validate_target
    BEFORE INSERT OR UPDATE OF tenant_id, member_kind, member_id
    ON map_group_members
    FOR EACH ROW EXECUTE FUNCTION map_group_members_validate_target();

CREATE FUNCTION map_group_members_cleanup_deleted_target()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    DELETE FROM map_group_members
     WHERE tenant_id = OLD.tenant_id
       AND member_kind = CASE TG_TABLE_NAME
           WHEN 'resources' THEN 'resource'
           WHEN 'vlans' THEN 'vlan'
           WHEN 'l2_domains' THEN 'l2_domain'
       END
       AND member_id = OLD.id;
    RETURN OLD;
END;
$$;

CREATE TRIGGER resources_cleanup_map_group_members
    AFTER DELETE ON resources
    FOR EACH ROW EXECUTE FUNCTION map_group_members_cleanup_deleted_target();
CREATE TRIGGER vlans_cleanup_map_group_members
    AFTER DELETE ON vlans
    FOR EACH ROW EXECUTE FUNCTION map_group_members_cleanup_deleted_target();
CREATE TRIGGER l2_domains_cleanup_map_group_members
    AFTER DELETE ON l2_domains
    FOR EACH ROW EXECUTE FUNCTION map_group_members_cleanup_deleted_target();
