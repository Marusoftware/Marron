-- Phase 2 network inventory. All rows are tenant-scoped and extend the
-- existing Resource registry. Presentation coordinates remain in map tables.

CREATE TABLE vrfs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    resource_id uuid NOT NULL,
    name text NOT NULL,
    table_id bigint,
    route_distinguisher text,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT vrfs_tenant_resource_id_id_unique UNIQUE (tenant_id, resource_id, id),
    CONSTRAINT vrfs_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrfs_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT vrfs_table_id_nonnegative CHECK (table_id IS NULL OR table_id >= 0)
);

CREATE UNIQUE INDEX vrfs_resource_name_unique_idx ON vrfs (tenant_id, resource_id, name);
CREATE UNIQUE INDEX vrfs_resource_table_id_unique_idx
    ON vrfs (tenant_id, resource_id, table_id) WHERE table_id IS NOT NULL;

CREATE TABLE l2_domains (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    kind text NOT NULL DEFAULT 'broadcast',
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT l2_domains_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT l2_domains_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT l2_domains_kind_not_empty CHECK (length(trim(kind)) > 0)
);

CREATE UNIQUE INDEX l2_domains_tenant_name_unique_idx ON l2_domains (tenant_id, name);

CREATE TABLE interfaces (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    resource_id uuid NOT NULL,
    name text NOT NULL,
    interface_type text NOT NULL,
    mac_address text,
    mtu integer,
    admin_state text NOT NULL DEFAULT 'up',
    oper_state text NOT NULL DEFAULT 'unknown',
    vlan_filtering boolean NOT NULL DEFAULT false,
    vrf_id uuid,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT interfaces_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT interfaces_tenant_resource_id_id_unique UNIQUE (tenant_id, resource_id, id),
    CONSTRAINT interfaces_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interfaces_vrf_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id, vrf_id)
        REFERENCES vrfs (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT interfaces_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT interfaces_type_not_empty CHECK (length(trim(interface_type)) > 0),
    CONSTRAINT interfaces_admin_state_not_empty CHECK (length(trim(admin_state)) > 0),
    CONSTRAINT interfaces_oper_state_not_empty CHECK (length(trim(oper_state)) > 0),
    CONSTRAINT interfaces_mtu_positive CHECK (mtu IS NULL OR mtu > 0),
    CONSTRAINT interfaces_mac_address_format CHECK (
        mac_address IS NULL OR mac_address ~* '^([0-9a-f]{2}:){5}[0-9a-f]{2}$'
    )
);

CREATE UNIQUE INDEX interfaces_resource_name_unique_idx
    ON interfaces (tenant_id, resource_id, name);
CREATE INDEX interfaces_tenant_resource_idx ON interfaces (tenant_id, resource_id);
CREATE INDEX interfaces_tenant_vrf_idx ON interfaces (tenant_id, vrf_id) WHERE vrf_id IS NOT NULL;

CREATE TABLE ports (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    resource_id uuid NOT NULL,
    port_number text NOT NULL,
    position text,
    connector text,
    speed_bps bigint,
    standard text,
    admin_state text NOT NULL DEFAULT 'up',
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ports_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT ports_tenant_resource_id_id_unique UNIQUE (tenant_id, resource_id, id),
    CONSTRAINT ports_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ports_number_not_empty CHECK (length(trim(port_number)) > 0),
    CONSTRAINT ports_admin_state_not_empty CHECK (length(trim(admin_state)) > 0),
    CONSTRAINT ports_speed_positive CHECK (speed_bps IS NULL OR speed_bps > 0)
);

CREATE UNIQUE INDEX ports_resource_number_unique_idx
    ON ports (tenant_id, resource_id, port_number);
CREATE INDEX ports_tenant_resource_idx ON ports (tenant_id, resource_id);

-- A VLAN is a scoped identifier. A NULL scope_interface_id means the VLAN is
-- defined on the Resource; otherwise it is scoped to one Bridge Interface.
CREATE TABLE vlans (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    resource_id uuid NOT NULL,
    scope_interface_id uuid,
    vlan_id integer NOT NULL,
    name text,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT vlans_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT vlans_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vlans_scope_interface_same_resource_fk
        FOREIGN KEY (tenant_id, resource_id, scope_interface_id)
        REFERENCES interfaces (tenant_id, resource_id, id) ON DELETE RESTRICT,
    CONSTRAINT vlans_id_range CHECK (vlan_id BETWEEN 1 AND 4094)
);

CREATE UNIQUE INDEX vlans_resource_scope_unique_idx
    ON vlans (tenant_id, resource_id, vlan_id) WHERE scope_interface_id IS NULL;
CREATE UNIQUE INDEX vlans_bridge_scope_unique_idx
    ON vlans (tenant_id, scope_interface_id, vlan_id) WHERE scope_interface_id IS NOT NULL;
CREATE INDEX vlans_tenant_resource_idx ON vlans (tenant_id, resource_id);

CREATE TABLE l2_domain_vlans (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    l2_domain_id uuid NOT NULL,
    vlan_record_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT l2_domain_vlans_l2_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT l2_domain_vlans_vlan_fk
        FOREIGN KEY (tenant_id, vlan_record_id)
        REFERENCES vlans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT l2_domain_vlans_unique UNIQUE (tenant_id, l2_domain_id, vlan_record_id)
);

CREATE INDEX l2_domain_vlans_vlan_idx ON l2_domain_vlans (tenant_id, vlan_record_id);

-- Direct L2 attachment is useful for access interfaces and untagged segments.
-- A VLAN-specific membership can coexist with other L2 domains on a trunk.
CREATE TABLE interface_l2_domain_memberships (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    interface_id uuid NOT NULL,
    l2_domain_id uuid NOT NULL,
    vlan_record_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT interface_l2_memberships_interface_fk
        FOREIGN KEY (tenant_id, interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_l2_memberships_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_l2_memberships_vlan_fk
        FOREIGN KEY (tenant_id, vlan_record_id)
        REFERENCES vlans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_l2_memberships_vlan_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id, vlan_record_id)
        REFERENCES l2_domain_vlans (tenant_id, l2_domain_id, vlan_record_id) ON DELETE RESTRICT
);

CREATE UNIQUE INDEX interface_l2_memberships_untagged_unique_idx
    ON interface_l2_domain_memberships (tenant_id, interface_id, l2_domain_id)
    WHERE vlan_record_id IS NULL;
CREATE UNIQUE INDEX interface_l2_memberships_vlan_unique_idx
    ON interface_l2_domain_memberships (tenant_id, interface_id, vlan_record_id)
    WHERE vlan_record_id IS NOT NULL;
CREATE INDEX interface_l2_memberships_domain_idx
    ON interface_l2_domain_memberships (tenant_id, l2_domain_id);

CREATE TABLE interface_relations (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    source_interface_id uuid NOT NULL,
    target_interface_id uuid NOT NULL,
    kind text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT interface_relations_source_fk
        FOREIGN KEY (tenant_id, source_interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_relations_target_fk
        FOREIGN KEY (tenant_id, target_interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_relations_not_self CHECK (source_interface_id <> target_interface_id),
    CONSTRAINT interface_relations_kind_not_empty CHECK (length(trim(kind)) > 0),
    CONSTRAINT interface_relations_unique
        UNIQUE (tenant_id, source_interface_id, target_interface_id, kind)
);

CREATE INDEX interface_relations_source_idx
    ON interface_relations (tenant_id, source_interface_id);
CREATE INDEX interface_relations_target_idx
    ON interface_relations (tenant_id, target_interface_id);

CREATE FUNCTION network_validate_interface_configuration()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    IF NEW.vlan_filtering AND NEW.interface_type <> 'bridge' THEN
        RAISE EXCEPTION 'VLAN filtering can only be enabled on bridge interfaces'
            USING ERRCODE = '23514', CONSTRAINT = 'interfaces_vlan_filtering_bridge_only';
    END IF;
    IF NEW.interface_type <> 'physical' AND EXISTS (
        SELECT 1 FROM interface_port_bindings
         WHERE tenant_id = NEW.tenant_id AND interface_id = NEW.id
    ) THEN
        RAISE EXCEPTION 'remove the physical Port binding before changing the Interface type'
            USING ERRCODE = '23514', CONSTRAINT = 'interfaces_type_binding_consistency';
    END IF;
    IF EXISTS (
        SELECT 1
          FROM interface_relations relation
         WHERE relation.tenant_id = NEW.tenant_id
           AND relation.source_interface_id = NEW.id
           AND (
               (relation.kind = 'bridge_member' AND NEW.interface_type <> 'bridge')
               OR (relation.kind = 'bond_member' AND NEW.interface_type <> 'bond')
               OR (relation.kind = 'vlan_parent' AND NEW.interface_type <> 'vlan')
               OR (relation.kind = 'virtual_parent' AND NEW.interface_type <> 'virtual')
               OR (relation.kind = 'tunnel_underlay' AND NEW.interface_type <> 'tunnel')
           )
    ) THEN
        RAISE EXCEPTION 'update or remove typed Interface relations before changing the Interface type'
            USING ERRCODE = '23514', CONSTRAINT = 'interfaces_type_relation_consistency';
    END IF;
    IF NEW.interface_type <> 'bridge' AND EXISTS (
        SELECT 1 FROM vlans
         WHERE tenant_id = NEW.tenant_id AND scope_interface_id = NEW.id
    ) THEN
        RAISE EXCEPTION 'move or remove scoped VLANs before changing the Bridge Interface type'
            USING ERRCODE = '23514', CONSTRAINT = 'interfaces_type_vlan_scope_consistency';
    END IF;
    IF NOT NEW.vlan_filtering AND EXISTS (
        SELECT 1 FROM bridge_vlan_memberships
         WHERE tenant_id = NEW.tenant_id AND bridge_interface_id = NEW.id
    ) THEN
        RAISE EXCEPTION 'remove Bridge VLAN memberships before disabling VLAN filtering'
            USING ERRCODE = '23514', CONSTRAINT = 'interfaces_vlan_filtering_memberships_consistency';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER interfaces_validate_configuration
    BEFORE INSERT OR UPDATE OF interface_type, vlan_filtering
    ON interfaces
    FOR EACH ROW EXECUTE FUNCTION network_validate_interface_configuration();

CREATE FUNCTION network_protect_bridge_membership_relation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF OLD.kind = 'bridge_member' AND EXISTS (
        SELECT 1 FROM bridge_vlan_memberships
         WHERE tenant_id = OLD.tenant_id
           AND bridge_interface_id = OLD.source_interface_id
           AND port_interface_id = OLD.target_interface_id
    ) THEN
        RAISE EXCEPTION 'remove bridge VLAN memberships before removing the bridge_member relation'
            USING ERRCODE = '23514', CONSTRAINT = 'bridge_vlan_memberships_relation_fk';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER interface_relations_protect_bridge_membership
    BEFORE DELETE OR UPDATE OF tenant_id, source_interface_id, target_interface_id, kind
    ON interface_relations
    FOR EACH ROW EXECUTE FUNCTION network_protect_bridge_membership_relation();

-- One current binding per logical interface and physical port. Replacing a
-- NIC changes the binding/Port while preserving the Interface UUID.
CREATE TABLE interface_port_bindings (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    interface_id uuid NOT NULL,
    port_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT interface_port_bindings_interface_fk
        FOREIGN KEY (tenant_id, interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_port_bindings_port_fk
        FOREIGN KEY (tenant_id, port_id)
        REFERENCES ports (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT interface_port_bindings_interface_unique UNIQUE (tenant_id, interface_id),
    CONSTRAINT interface_port_bindings_port_unique UNIQUE (tenant_id, port_id)
);

CREATE TABLE bridge_vlan_memberships (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    bridge_interface_id uuid NOT NULL,
    port_interface_id uuid NOT NULL,
    vlan_record_id uuid NOT NULL,
    tagged boolean NOT NULL DEFAULT true,
    pvid boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT bridge_vlan_memberships_bridge_fk
        FOREIGN KEY (tenant_id, bridge_interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT bridge_vlan_memberships_port_fk
        FOREIGN KEY (tenant_id, port_interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT bridge_vlan_memberships_vlan_fk
        FOREIGN KEY (tenant_id, vlan_record_id)
        REFERENCES vlans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT bridge_vlan_memberships_not_self CHECK (bridge_interface_id <> port_interface_id),
    CONSTRAINT bridge_vlan_memberships_pvid_untagged CHECK (NOT pvid OR NOT tagged),
    CONSTRAINT bridge_vlan_memberships_unique
        UNIQUE (tenant_id, bridge_interface_id, port_interface_id, vlan_record_id)
);

CREATE UNIQUE INDEX bridge_vlan_memberships_one_pvid_idx
    ON bridge_vlan_memberships (tenant_id, bridge_interface_id, port_interface_id)
    WHERE pvid;
CREATE INDEX bridge_vlan_memberships_port_idx
    ON bridge_vlan_memberships (tenant_id, port_interface_id);

CREATE TABLE cables (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    label text,
    cable_type text NOT NULL DEFAULT 'copper',
    length_mm integer,
    standard text,
    status text NOT NULL DEFAULT 'available',
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT cables_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT cables_type_not_empty CHECK (length(trim(cable_type)) > 0),
    CONSTRAINT cables_status_not_empty CHECK (length(trim(status)) > 0),
    CONSTRAINT cables_length_nonnegative CHECK (length_mm IS NULL OR length_mm >= 0)
);

CREATE TABLE connections (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    source_port_id uuid NOT NULL,
    target_port_id uuid NOT NULL,
    cable_id uuid,
    state text NOT NULL DEFAULT 'connected',
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT connections_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT connections_source_port_fk
        FOREIGN KEY (tenant_id, source_port_id)
        REFERENCES ports (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT connections_target_port_fk
        FOREIGN KEY (tenant_id, target_port_id)
        REFERENCES ports (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT connections_cable_fk
        FOREIGN KEY (tenant_id, cable_id)
        REFERENCES cables (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT connections_not_self CHECK (source_port_id <> target_port_id),
    CONSTRAINT connections_state_valid CHECK (state IN ('planned', 'connected', 'disconnected'))
);

CREATE INDEX connections_tenant_source_idx ON connections (tenant_id, source_port_id);
CREATE INDEX connections_tenant_target_idx ON connections (tenant_id, target_port_id);
CREATE UNIQUE INDEX connections_cable_unique_idx
    ON connections (tenant_id, cable_id) WHERE cable_id IS NOT NULL;

-- Serialize topology writes per tenant before validating uniqueness/cycles.
CREATE FUNCTION network_tenant_write_lock(target_tenant_id uuid)
RETURNS void
LANGUAGE sql
AS $$
    SELECT pg_advisory_xact_lock(hashtextextended(target_tenant_id::text, 68492026));
$$;

CREATE FUNCTION network_validate_interface_relation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    source_type text;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT interface_type INTO source_type
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.source_interface_id;

    IF NEW.kind = 'bridge_member' AND source_type <> 'bridge' THEN
        RAISE EXCEPTION 'bridge_member source must be a bridge interface'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
    ELSIF NEW.kind = 'bond_member' AND source_type <> 'bond' THEN
        RAISE EXCEPTION 'bond_member source must be a bond interface'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
    ELSIF NEW.kind = 'vlan_parent' AND source_type <> 'vlan' THEN
        RAISE EXCEPTION 'vlan_parent source must be a VLAN interface'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
    ELSIF NEW.kind = 'virtual_parent' AND source_type <> 'virtual' THEN
        RAISE EXCEPTION 'virtual_parent source must be a virtual interface'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
    ELSIF NEW.kind = 'tunnel_underlay' AND source_type <> 'tunnel' THEN
        RAISE EXCEPTION 'tunnel_underlay source must be a tunnel interface'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
    END IF;

    IF EXISTS (
        WITH RECURSIVE reachable(interface_id) AS (
            SELECT target_interface_id
              FROM interface_relations
             WHERE tenant_id = NEW.tenant_id
               AND source_interface_id = NEW.target_interface_id
               AND id <> NEW.id
            UNION
            SELECT relation.target_interface_id
              FROM interface_relations relation
              JOIN reachable ON relation.source_interface_id = reachable.interface_id
             WHERE relation.tenant_id = NEW.tenant_id
               AND relation.id <> NEW.id
        )
        SELECT 1 FROM reachable WHERE interface_id = NEW.source_interface_id
    ) THEN
        RAISE EXCEPTION 'interface relation would create a cycle'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_acyclic';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER interface_relations_validate
    BEFORE INSERT OR UPDATE OF tenant_id, source_interface_id, target_interface_id, kind
    ON interface_relations
    FOR EACH ROW EXECUTE FUNCTION network_validate_interface_relation();

CREATE FUNCTION network_validate_interface_port_binding()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    interface_resource_id uuid;
    interface_type_value text;
    port_resource_id uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT resource_id, interface_type
      INTO interface_resource_id, interface_type_value
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.interface_id;
    SELECT resource_id INTO port_resource_id
      FROM ports
     WHERE tenant_id = NEW.tenant_id AND id = NEW.port_id;

    IF interface_type_value <> 'physical' THEN
        RAISE EXCEPTION 'only physical interfaces can bind to ports'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_port_bindings_physical_only';
    END IF;
    IF interface_resource_id IS DISTINCT FROM port_resource_id THEN
        RAISE EXCEPTION 'interface and port must belong to the same Resource'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_port_bindings_same_resource';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER interface_port_bindings_validate
    BEFORE INSERT OR UPDATE OF tenant_id, interface_id, port_id
    ON interface_port_bindings
    FOR EACH ROW EXECUTE FUNCTION network_validate_interface_port_binding();

CREATE FUNCTION network_validate_vlan_scope()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    interface_type_value text;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    IF NEW.scope_interface_id IS NOT NULL THEN
        SELECT interface_type INTO interface_type_value
          FROM interfaces
         WHERE tenant_id = NEW.tenant_id AND id = NEW.scope_interface_id;
        IF interface_type_value <> 'bridge' THEN
            RAISE EXCEPTION 'VLAN interface scope must reference a bridge interface'
                USING ERRCODE = '23514', CONSTRAINT = 'vlans_scope_must_be_bridge';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER vlans_validate_scope
    BEFORE INSERT OR UPDATE OF tenant_id, resource_id, scope_interface_id
    ON vlans
    FOR EACH ROW EXECUTE FUNCTION network_validate_vlan_scope();

CREATE FUNCTION network_validate_interface_l2_membership()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.vlan_record_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM l2_domain_vlans
         WHERE tenant_id = NEW.tenant_id
           AND l2_domain_id = NEW.l2_domain_id
           AND vlan_record_id = NEW.vlan_record_id
    ) THEN
        RAISE EXCEPTION 'VLAN must be associated with the selected L2 domain'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_l2_memberships_vlan_domain_valid';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER interface_l2_memberships_validate
    BEFORE INSERT OR UPDATE OF tenant_id, l2_domain_id, vlan_record_id
    ON interface_l2_domain_memberships
    FOR EACH ROW EXECUTE FUNCTION network_validate_interface_l2_membership();

CREATE FUNCTION network_validate_bridge_vlan_membership()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    bridge_type text;
    bridge_vlan_filtering boolean;
    vlan_scope uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT interface_type, vlan_filtering INTO bridge_type, bridge_vlan_filtering
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.bridge_interface_id;
    IF bridge_type <> 'bridge' THEN
        RAISE EXCEPTION 'bridge VLAN membership requires a bridge interface'
            USING ERRCODE = '23514', CONSTRAINT = 'bridge_vlan_memberships_bridge_type_valid';
    END IF;

    IF NOT bridge_vlan_filtering THEN
        RAISE EXCEPTION 'VLAN filtering must be enabled on the bridge interface'
            USING ERRCODE = '23514', CONSTRAINT = 'bridge_vlan_memberships_filtering_enabled';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM interface_relations
         WHERE tenant_id = NEW.tenant_id
           AND source_interface_id = NEW.bridge_interface_id
           AND target_interface_id = NEW.port_interface_id
           AND kind = 'bridge_member'
    ) THEN
        RAISE EXCEPTION 'bridge VLAN member must be related through bridge_member'
            USING ERRCODE = '23514', CONSTRAINT = 'bridge_vlan_memberships_bridge_member_relation';
    END IF;

    SELECT scope_interface_id INTO vlan_scope
      FROM vlans
     WHERE tenant_id = NEW.tenant_id AND id = NEW.vlan_record_id;
    IF vlan_scope IS DISTINCT FROM NEW.bridge_interface_id THEN
        RAISE EXCEPTION 'VLAN must be scoped to the selected bridge interface'
            USING ERRCODE = '23514', CONSTRAINT = 'bridge_vlan_memberships_vlan_scope_valid';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER bridge_vlan_memberships_validate
    BEFORE INSERT OR UPDATE OF tenant_id, bridge_interface_id, port_interface_id, vlan_record_id
    ON bridge_vlan_memberships
    FOR EACH ROW EXECUTE FUNCTION network_validate_bridge_vlan_membership();

CREATE FUNCTION network_validate_connection()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.state = 'connected' THEN
        PERFORM network_tenant_write_lock(NEW.tenant_id);
        IF EXISTS (
            SELECT 1 FROM connections existing
             WHERE existing.tenant_id = NEW.tenant_id
               AND existing.state = 'connected'
               AND existing.id <> NEW.id
               AND (
                   existing.source_port_id IN (NEW.source_port_id, NEW.target_port_id)
                   OR existing.target_port_id IN (NEW.source_port_id, NEW.target_port_id)
               )
        ) THEN
            RAISE EXCEPTION 'a port can have only one active physical connection'
                USING ERRCODE = '23505', CONSTRAINT = 'connections_port_already_connected';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER connections_validate
    BEFORE INSERT OR UPDATE OF tenant_id, source_port_id, target_port_id, state
    ON connections
    FOR EACH ROW EXECUTE FUNCTION network_validate_connection();

