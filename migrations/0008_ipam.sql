-- Built-in, tenant-scoped IPv4 / IPv6 IP address management.
--
-- This migration depends on 0007_network_model.sql (interfaces, vrfs,
-- l2_domains, and interface_l2_domain_memberships). IPAM deliberately stores
-- the L2Domain and VRF selected at assignment time; it never infers the scope
-- from Interface identity.

-- Agent 1's VRFs are resource scoped and expose a composite tenant/resource/id
-- key for Interfaces. IPAM also needs a tenant-scoped target for Prefixes and
-- Assignments, where the Interface/Resource relationship is checked separately.
CREATE UNIQUE INDEX vrfs_tenant_id_id_unique_idx ON vrfs (tenant_id, id);

CREATE TABLE ip_prefixes (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    prefix cidr NOT NULL,
    l2_domain_id uuid,
    vrf_id uuid,
    description text,
    management_state text NOT NULL DEFAULT 'managed',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ip_prefixes_l2_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_prefixes_vrf_fk
        FOREIGN KEY (tenant_id, vrf_id)
        REFERENCES vrfs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_prefixes_management_state_valid
        CHECK (management_state IN ('managed', 'reserved', 'excluded', 'discovered')),
    CONSTRAINT ip_prefixes_description_length
        CHECK (description IS NULL OR length(description) <= 4000),
    CONSTRAINT ip_prefixes_tenant_id_id_unique UNIQUE (tenant_id, id)
);

-- A NULL VRF is the tenant's default/global VRF. It is one concrete scope,
-- not a wildcard, so duplicate prefixes in that scope are rejected.
CREATE UNIQUE INDEX ip_prefixes_scope_identity_unique_idx
    ON ip_prefixes (tenant_id, prefix, l2_domain_id, vrf_id) NULLS NOT DISTINCT;
CREATE INDEX ip_prefixes_tenant_family_idx
    ON ip_prefixes (tenant_id, family(prefix));
CREATE INDEX ip_prefixes_l2_scope_idx
    ON ip_prefixes (tenant_id, l2_domain_id, vrf_id);

CREATE TABLE ip_addresses (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    address inet NOT NULL,
    address_type text NOT NULL DEFAULT 'unicast',
    scope text NOT NULL,
    description text,
    management_state text NOT NULL DEFAULT 'managed',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ip_addresses_host_address_only
        CHECK (masklen(address) = CASE family(address) WHEN 4 THEN 32 ELSE 128 END),
    CONSTRAINT ip_addresses_type_valid
        CHECK (address_type IN ('unicast', 'vrrp', 'anycast', 'multicast')),
    CONSTRAINT ip_addresses_multicast_scope_valid CHECK (
        address_type <> 'multicast'
        OR (family(address) = 4 AND address <<= '224.0.0.0/4'::cidr)
        OR (family(address) = 6 AND address <<= 'ff00::/8'::cidr)
    ),
    CONSTRAINT ip_addresses_non_multicast_type_unicast_range CHECK (
        address_type = 'multicast'
        OR NOT (
            (family(address) = 4 AND address <<= '224.0.0.0/4'::cidr)
            OR (family(address) = 6 AND address <<= 'ff00::/8'::cidr)
        )
    ),
    CONSTRAINT ip_addresses_management_state_valid
        CHECK (management_state IN ('managed', 'reserved', 'excluded', 'discovered')),
    CONSTRAINT ip_addresses_description_length
        CHECK (description IS NULL OR length(description) <= 4000),
    CONSTRAINT ip_addresses_tenant_address_unique UNIQUE (tenant_id, address),
    CONSTRAINT ip_addresses_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX ip_addresses_tenant_family_idx
    ON ip_addresses (tenant_id, family(address));
CREATE INDEX ip_addresses_tenant_scope_idx
    ON ip_addresses (tenant_id, scope);

CREATE TABLE ip_assignments (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    interface_id uuid NOT NULL,
    ip_address_id uuid NOT NULL,
    l2_domain_id uuid NOT NULL,
    vrf_id uuid,
    prefix_id uuid,
    assignment_type text NOT NULL DEFAULT 'primary',
    management_state text NOT NULL DEFAULT 'managed',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ip_assignments_interface_fk
        FOREIGN KEY (tenant_id, interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_assignments_address_fk
        FOREIGN KEY (tenant_id, ip_address_id)
        REFERENCES ip_addresses (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_assignments_l2_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_assignments_vrf_fk
        FOREIGN KEY (tenant_id, vrf_id)
        REFERENCES vrfs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_assignments_prefix_fk
        FOREIGN KEY (tenant_id, prefix_id)
        REFERENCES ip_prefixes (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT ip_assignments_type_valid
        CHECK (assignment_type IN ('primary', 'secondary', 'loopback', 'service')),
    CONSTRAINT ip_assignments_management_state_valid
        CHECK (management_state IN ('managed', 'reserved', 'excluded', 'discovered')),
    CONSTRAINT ip_assignments_tenant_id_id_unique UNIQUE (tenant_id, id)
);

-- NULL VRF is deliberately treated as one value: the default/global VRF.
-- PostgreSQL's unique index arbitrates concurrent inserts, so two Core
-- replicas cannot allocate the same unicast address in the same scope.
CREATE UNIQUE INDEX ip_assignments_unicast_scope_unique_idx
    ON ip_assignments (tenant_id, l2_domain_id, vrf_id, ip_address_id) NULLS NOT DISTINCT;
CREATE INDEX ip_assignments_interface_idx
    ON ip_assignments (tenant_id, interface_id, created_at DESC);
CREATE INDEX ip_assignments_address_idx
    ON ip_assignments (tenant_id, ip_address_id);
CREATE INDEX ip_assignments_prefix_idx
    ON ip_assignments (tenant_id, prefix_id) WHERE prefix_id IS NOT NULL;
CREATE INDEX ip_assignments_scope_idx
    ON ip_assignments (tenant_id, l2_domain_id, vrf_id);

CREATE FUNCTION ipam_validate_assignment()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    assigned_address inet;
    address_kind text;
    selected_vrf uuid;
    interface_vrf uuid;
    selected_prefix cidr;
    prefix_l2_domain uuid;
    prefix_vrf uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT address, address_type
      INTO assigned_address, address_kind
      FROM ip_addresses
     WHERE tenant_id = NEW.tenant_id AND id = NEW.ip_address_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'IP address does not exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'ip_assignments_address_fk';
    END IF;
    IF address_kind <> 'unicast' THEN
        RAISE EXCEPTION 'VRRP, Anycast, and Multicast addresses must use their dedicated group models'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_address_type_valid';
    END IF;

    SELECT vrf_id INTO interface_vrf
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.interface_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Interface does not exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'ip_assignments_interface_fk';
    END IF;
    IF interface_vrf IS DISTINCT FROM NEW.vrf_id THEN
        RAISE EXCEPTION 'assignment VRF must match the Interface VRF; NULL denotes the default VRF'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_vrf_match';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id
           AND interface_id = NEW.interface_id
           AND l2_domain_id = NEW.l2_domain_id
    ) THEN
        RAISE EXCEPTION 'Interface must be a member of the selected L2Domain before assigning an address'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_l2_membership';
    END IF;

    IF NEW.prefix_id IS NOT NULL THEN
        SELECT prefix, l2_domain_id, vrf_id
          INTO selected_prefix, prefix_l2_domain, prefix_vrf
          FROM ip_prefixes
         WHERE tenant_id = NEW.tenant_id AND id = NEW.prefix_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Prefix does not exist in this tenant'
                USING ERRCODE = '23503', CONSTRAINT = 'ip_assignments_prefix_fk';
        END IF;
        IF NOT (assigned_address <<= selected_prefix) THEN
            RAISE EXCEPTION 'IP address is outside the selected Prefix'
                USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_address_in_prefix';
        END IF;
        IF prefix_l2_domain IS NOT NULL AND prefix_l2_domain IS DISTINCT FROM NEW.l2_domain_id THEN
            RAISE EXCEPTION 'assignment L2Domain must match the Prefix L2Domain'
                USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_prefix_l2_domain_match';
        END IF;
        IF prefix_vrf IS DISTINCT FROM NEW.vrf_id THEN
            RAISE EXCEPTION 'assignment VRF must match the Prefix VRF'
                USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_prefix_vrf_match';
        END IF;
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER ip_assignments_validate
    BEFORE INSERT OR UPDATE OF tenant_id, interface_id, ip_address_id, l2_domain_id, vrf_id, prefix_id
    ON ip_assignments
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_assignment();

CREATE FUNCTION ipam_protect_prefix_updates()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF EXISTS (
        SELECT 1
          FROM ip_assignments assignment
          JOIN ip_addresses address
            ON address.tenant_id = assignment.tenant_id AND address.id = assignment.ip_address_id
         WHERE assignment.tenant_id = OLD.tenant_id
           AND assignment.prefix_id = OLD.id
           AND (
               NOT (address.address <<= NEW.prefix)
               OR (NEW.l2_domain_id IS NOT NULL AND assignment.l2_domain_id IS DISTINCT FROM NEW.l2_domain_id)
               OR assignment.vrf_id IS DISTINCT FROM NEW.vrf_id
           )
    ) THEN
        RAISE EXCEPTION 'Prefix cannot be changed while an assigned address would fall outside its scope'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_prefixes_assigned_addresses_scope';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER ip_prefixes_protect_assignments
    BEFORE UPDATE OF prefix, l2_domain_id, vrf_id
    ON ip_prefixes
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_prefix_updates();

CREATE FUNCTION ipam_protect_interface_l2_membership()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF EXISTS (
        SELECT 1
          FROM ip_assignments
         WHERE tenant_id = OLD.tenant_id
           AND interface_id = OLD.interface_id
           AND l2_domain_id = OLD.l2_domain_id
    ) THEN
        RAISE EXCEPTION 'remove IP assignments before removing the Interface L2Domain membership'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_l2_membership';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER ip_assignments_protect_l2_membership
    BEFORE DELETE OR UPDATE OF tenant_id, interface_id, l2_domain_id
    ON interface_l2_domain_memberships
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_interface_l2_membership();

CREATE FUNCTION ipam_protect_interface_vrf_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF EXISTS (
        SELECT 1
          FROM ip_assignments
         WHERE tenant_id = OLD.tenant_id
           AND interface_id = OLD.id
           AND vrf_id IS DISTINCT FROM NEW.vrf_id
    ) THEN
        RAISE EXCEPTION 'remove or update IP assignments before changing the Interface VRF'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_vrf_match';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER ip_assignments_protect_interface_vrf
    BEFORE UPDATE OF vrf_id
    ON interfaces
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_interface_vrf_update();

-- VRRP keeps a single virtual router identity per L2Domain / VRF. Virtual IPs
-- and members are records of the VRRP group, never normal IP assignments.
CREATE TABLE vrrp_groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    l2_domain_id uuid NOT NULL,
    vrf_id uuid,
    virtual_router_id integer NOT NULL,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT vrrp_groups_l2_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrrp_groups_vrf_fk
        FOREIGN KEY (tenant_id, vrf_id)
        REFERENCES vrfs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrrp_groups_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT vrrp_groups_vrid_valid CHECK (virtual_router_id BETWEEN 1 AND 255),
    CONSTRAINT vrrp_groups_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE UNIQUE INDEX vrrp_groups_scope_vrid_unique_idx
    ON vrrp_groups (tenant_id, l2_domain_id, vrf_id, virtual_router_id) NULLS NOT DISTINCT;

CREATE TABLE vrrp_group_addresses (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    group_id uuid NOT NULL,
    ip_address_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT vrrp_group_addresses_group_fk
        FOREIGN KEY (tenant_id, group_id)
        REFERENCES vrrp_groups (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrrp_group_addresses_address_fk
        FOREIGN KEY (tenant_id, ip_address_id)
        REFERENCES ip_addresses (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrrp_group_addresses_group_address_unique UNIQUE (tenant_id, group_id, ip_address_id)
);

CREATE TABLE vrrp_group_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    group_id uuid NOT NULL,
    interface_id uuid NOT NULL,
    priority integer NOT NULL DEFAULT 100,
    preempt boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT vrrp_group_members_group_fk
        FOREIGN KEY (tenant_id, group_id)
        REFERENCES vrrp_groups (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrrp_group_members_interface_fk
        FOREIGN KEY (tenant_id, interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT vrrp_group_members_priority_valid CHECK (priority BETWEEN 1 AND 254),
    CONSTRAINT vrrp_group_members_interface_unique UNIQUE (tenant_id, group_id, interface_id),
    CONSTRAINT vrrp_group_members_priority_unique UNIQUE (tenant_id, group_id, priority)
);

CREATE FUNCTION ipam_validate_vrrp_address()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    address_kind text;
    group_l2_domain uuid;
    group_vrf uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT address_type INTO address_kind
      FROM ip_addresses
     WHERE tenant_id = NEW.tenant_id AND id = NEW.ip_address_id;
    IF address_kind IS DISTINCT FROM 'vrrp' THEN
        RAISE EXCEPTION 'VRRP group addresses must have address_type vrrp'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_addresses_address_type';
    END IF;
    SELECT l2_domain_id, vrf_id
      INTO group_l2_domain, group_vrf
      FROM vrrp_groups
     WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    IF EXISTS (
        SELECT 1
          FROM vrrp_group_addresses existing_address
          JOIN vrrp_groups existing_group
            ON existing_group.tenant_id = existing_address.tenant_id
           AND existing_group.id = existing_address.group_id
         WHERE existing_address.tenant_id = NEW.tenant_id
           AND existing_address.ip_address_id = NEW.ip_address_id
           AND existing_group.l2_domain_id = group_l2_domain
           AND existing_group.vrf_id IS NOT DISTINCT FROM group_vrf
           AND existing_address.group_id <> NEW.group_id
    ) THEN
        RAISE EXCEPTION 'VRRP virtual address is already used by another group in this L2Domain and VRF'
            USING ERRCODE = '23505', CONSTRAINT = 'vrrp_group_addresses_scope_unique';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER vrrp_group_addresses_validate
    BEFORE INSERT OR UPDATE OF ip_address_id, tenant_id
    ON vrrp_group_addresses
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_vrrp_address();

CREATE FUNCTION ipam_validate_vrrp_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    group_l2_domain uuid;
    group_vrf uuid;
    interface_vrf uuid;
BEGIN
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM vrrp_groups
     WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    SELECT vrf_id INTO interface_vrf
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.interface_id;
    IF interface_vrf IS DISTINCT FROM group_vrf THEN
        RAISE EXCEPTION 'VRRP member Interface VRF must match the group VRF'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_members_vrf_match';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id
           AND interface_id = NEW.interface_id
           AND l2_domain_id = group_l2_domain
    ) THEN
        RAISE EXCEPTION 'VRRP member Interface must belong to the group L2Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_members_l2_membership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER vrrp_group_members_validate
    BEFORE INSERT OR UPDATE OF group_id, interface_id, tenant_id
    ON vrrp_group_members
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_vrrp_member();

-- Anycast is a shared group address with one or more participating Interfaces.
CREATE TABLE anycast_groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    ip_address_id uuid NOT NULL,
    l2_domain_id uuid NOT NULL,
    vrf_id uuid,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT anycast_groups_address_fk
        FOREIGN KEY (tenant_id, ip_address_id)
        REFERENCES ip_addresses (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT anycast_groups_l2_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT anycast_groups_vrf_fk
        FOREIGN KEY (tenant_id, vrf_id)
        REFERENCES vrfs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT anycast_groups_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT anycast_groups_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE TABLE anycast_group_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    group_id uuid NOT NULL,
    interface_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT anycast_group_members_group_fk
        FOREIGN KEY (tenant_id, group_id)
        REFERENCES anycast_groups (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT anycast_group_members_interface_fk
        FOREIGN KEY (tenant_id, interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT anycast_group_members_interface_unique UNIQUE (tenant_id, group_id, interface_id)
);

CREATE UNIQUE INDEX anycast_groups_scope_address_unique_idx
    ON anycast_groups (tenant_id, ip_address_id, l2_domain_id, vrf_id) NULLS NOT DISTINCT;

CREATE FUNCTION ipam_validate_anycast_group()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    address_kind text;
BEGIN
    SELECT address_type INTO address_kind
      FROM ip_addresses
     WHERE tenant_id = NEW.tenant_id AND id = NEW.ip_address_id;
    IF address_kind IS DISTINCT FROM 'anycast' THEN
        RAISE EXCEPTION 'Anycast groups require an address_type anycast address'
            USING ERRCODE = '23514', CONSTRAINT = 'anycast_groups_address_type';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER anycast_groups_validate
    BEFORE INSERT OR UPDATE OF ip_address_id, tenant_id
    ON anycast_groups
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_anycast_group();

CREATE FUNCTION ipam_validate_anycast_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    group_l2_domain uuid;
    group_vrf uuid;
    interface_vrf uuid;
BEGIN
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM anycast_groups
     WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    SELECT vrf_id INTO interface_vrf
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.interface_id;
    IF interface_vrf IS DISTINCT FROM group_vrf THEN
        RAISE EXCEPTION 'Anycast member Interface VRF must match the group VRF'
            USING ERRCODE = '23514', CONSTRAINT = 'anycast_group_members_vrf_match';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id
           AND interface_id = NEW.interface_id
           AND l2_domain_id = group_l2_domain
    ) THEN
        RAISE EXCEPTION 'Anycast member Interface must belong to the group L2Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'anycast_group_members_l2_membership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER anycast_group_members_validate
    BEFORE INSERT OR UPDATE OF group_id, interface_id, tenant_id
    ON anycast_group_members
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_anycast_member();

-- Multicast membership models group joins, not unicast address assignment.
CREATE TABLE multicast_groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    ip_address_id uuid NOT NULL,
    l2_domain_id uuid NOT NULL,
    vrf_id uuid,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT multicast_groups_address_fk
        FOREIGN KEY (tenant_id, ip_address_id)
        REFERENCES ip_addresses (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT multicast_groups_l2_domain_fk
        FOREIGN KEY (tenant_id, l2_domain_id)
        REFERENCES l2_domains (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT multicast_groups_vrf_fk
        FOREIGN KEY (tenant_id, vrf_id)
        REFERENCES vrfs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT multicast_groups_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT multicast_groups_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE TABLE multicast_group_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    group_id uuid NOT NULL,
    interface_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT multicast_group_members_group_fk
        FOREIGN KEY (tenant_id, group_id)
        REFERENCES multicast_groups (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT multicast_group_members_interface_fk
        FOREIGN KEY (tenant_id, interface_id)
        REFERENCES interfaces (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT multicast_group_members_interface_unique UNIQUE (tenant_id, group_id, interface_id)
);

CREATE UNIQUE INDEX multicast_groups_scope_address_unique_idx
    ON multicast_groups (tenant_id, ip_address_id, l2_domain_id, vrf_id) NULLS NOT DISTINCT;

CREATE FUNCTION ipam_validate_multicast_group()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    address_kind text;
BEGIN
    SELECT address_type INTO address_kind
      FROM ip_addresses
     WHERE tenant_id = NEW.tenant_id AND id = NEW.ip_address_id;
    IF address_kind IS DISTINCT FROM 'multicast' THEN
        RAISE EXCEPTION 'Multicast groups require an address_type multicast address'
            USING ERRCODE = '23514', CONSTRAINT = 'multicast_groups_address_type';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER multicast_groups_validate
    BEFORE INSERT OR UPDATE OF ip_address_id, tenant_id
    ON multicast_groups
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_multicast_group();

CREATE FUNCTION ipam_validate_multicast_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    group_l2_domain uuid;
    group_vrf uuid;
    interface_vrf uuid;
BEGIN
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM multicast_groups
     WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    SELECT vrf_id INTO interface_vrf
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.interface_id;
    IF interface_vrf IS DISTINCT FROM group_vrf THEN
        RAISE EXCEPTION 'Multicast member Interface VRF must match the group VRF'
            USING ERRCODE = '23514', CONSTRAINT = 'multicast_group_members_vrf_match';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id
           AND interface_id = NEW.interface_id
           AND l2_domain_id = group_l2_domain
    ) THEN
        RAISE EXCEPTION 'Multicast member Interface must belong to the group L2Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'multicast_group_members_l2_membership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER multicast_group_members_validate
    BEFORE INSERT OR UPDATE OF group_id, interface_id, tenant_id
    ON multicast_group_members
    FOR EACH ROW EXECUTE FUNCTION ipam_validate_multicast_member();
