-- Additive Phase 2 review fixes. Existing VRF IDs are retained as the
-- initial logical Domain IDs so existing IPAM references remain valid.

CREATE TABLE vrf_domains (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT vrf_domains_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT vrf_domains_name_not_empty CHECK (length(trim(name)) > 0)
);

INSERT INTO vrf_domains (id, tenant_id, name, description, created_at, updated_at)
SELECT id, tenant_id, name, description, created_at, updated_at
  FROM vrfs;

ALTER TABLE vrfs ADD COLUMN vrf_domain_id uuid;
UPDATE vrfs SET vrf_domain_id = id;
ALTER TABLE vrfs ALTER COLUMN vrf_domain_id SET NOT NULL;
ALTER TABLE vrfs
    ADD CONSTRAINT vrfs_domain_same_tenant_fk
    FOREIGN KEY (tenant_id, vrf_domain_id)
    REFERENCES vrf_domains (tenant_id, id) ON DELETE RESTRICT;
CREATE INDEX vrfs_domain_idx ON vrfs (tenant_id, vrf_domain_id);

-- IPAM scope now refers to logical Domains. Existing IDs are unchanged by
-- the migration, while new Instances can share a Domain across Resources.
ALTER TABLE ip_prefixes DROP CONSTRAINT ip_prefixes_vrf_fk;
ALTER TABLE ip_prefixes ADD CONSTRAINT ip_prefixes_vrf_domain_fk
    FOREIGN KEY (tenant_id, vrf_id)
    REFERENCES vrf_domains (tenant_id, id) ON DELETE RESTRICT;
ALTER TABLE ip_assignments DROP CONSTRAINT ip_assignments_vrf_fk;
ALTER TABLE ip_assignments ADD CONSTRAINT ip_assignments_vrf_domain_fk
    FOREIGN KEY (tenant_id, vrf_id)
    REFERENCES vrf_domains (tenant_id, id) ON DELETE RESTRICT;
ALTER TABLE vrrp_groups DROP CONSTRAINT vrrp_groups_vrf_fk;
ALTER TABLE vrrp_groups ADD CONSTRAINT vrrp_groups_vrf_domain_fk
    FOREIGN KEY (tenant_id, vrf_id)
    REFERENCES vrf_domains (tenant_id, id) ON DELETE RESTRICT;
ALTER TABLE anycast_groups DROP CONSTRAINT anycast_groups_vrf_fk;
ALTER TABLE anycast_groups ADD CONSTRAINT anycast_groups_vrf_domain_fk
    FOREIGN KEY (tenant_id, vrf_id)
    REFERENCES vrf_domains (tenant_id, id) ON DELETE RESTRICT;
ALTER TABLE multicast_groups DROP CONSTRAINT multicast_groups_vrf_fk;
ALTER TABLE multicast_groups ADD CONSTRAINT multicast_groups_vrf_domain_fk
    FOREIGN KEY (tenant_id, vrf_id)
    REFERENCES vrf_domains (tenant_id, id) ON DELETE RESTRICT;

CREATE UNIQUE INDEX interface_relations_one_bridge_or_bond_master_idx
    ON interface_relations (tenant_id, target_interface_id)
    WHERE kind IN ('bridge_member', 'bond_member');

CREATE OR REPLACE FUNCTION network_validate_interface_relation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    source_type text;
    target_type text;
    source_resource uuid;
    target_resource uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT interface_type, resource_id INTO source_type, source_resource
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.source_interface_id;
    SELECT interface_type, resource_id INTO target_type, target_resource
      FROM interfaces
     WHERE tenant_id = NEW.tenant_id AND id = NEW.target_interface_id;

    IF NEW.kind IN ('bridge_member', 'bond_member') THEN
        IF source_resource IS DISTINCT FROM target_resource THEN
            RAISE EXCEPTION 'Bridge/Bond and member Interfaces must belong to the same Resource'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_same_resource';
        END IF;
        IF NEW.kind = 'bridge_member' AND source_type <> 'bridge' THEN
            RAISE EXCEPTION 'bridge_member source must be a bridge interface'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
        END IF;
        IF NEW.kind = 'bond_member' AND source_type <> 'bond' THEN
            RAISE EXCEPTION 'bond_member source must be a bond interface'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
        END IF;
        IF NEW.kind = 'bridge_member' AND target_type IN ('bridge', 'tunnel') THEN
            RAISE EXCEPTION 'a Bridge cannot contain another Bridge or a tunnel Interface'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_target_type_valid';
        END IF;
        IF NEW.kind = 'bond_member' AND target_type <> 'physical' THEN
            RAISE EXCEPTION 'a Bond can contain only physical Interfaces'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_target_type_valid';
        END IF;
    ELSE
        IF NEW.kind = 'vlan_parent' AND source_type <> 'vlan' THEN
            RAISE EXCEPTION 'vlan_parent source must be a VLAN interface'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
        ELSIF NEW.kind = 'virtual_parent' AND source_type <> 'virtual' THEN
            RAISE EXCEPTION 'virtual_parent source must be a virtual interface'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
        ELSIF NEW.kind = 'tunnel_underlay' AND source_type <> 'tunnel' THEN
            RAISE EXCEPTION 'tunnel_underlay source must be a tunnel interface'
                USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_source_type_valid';
        END IF;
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

CREATE FUNCTION network_protect_interface_resource_relations()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF NEW.resource_id IS DISTINCT FROM OLD.resource_id AND EXISTS (
        SELECT 1
          FROM interface_relations relation
          JOIN interfaces other_interface
            ON other_interface.tenant_id = relation.tenant_id
           AND other_interface.id = CASE
                WHEN relation.source_interface_id = OLD.id THEN relation.target_interface_id
                ELSE relation.source_interface_id
              END
         WHERE relation.tenant_id = OLD.tenant_id
           AND OLD.id IN (relation.source_interface_id, relation.target_interface_id)
           AND relation.kind IN ('bridge_member', 'bond_member')
           AND other_interface.resource_id IS DISTINCT FROM NEW.resource_id
    ) THEN
        RAISE EXCEPTION 'Resource cannot change while it would split a Bridge/Bond relation across Resources'
            USING ERRCODE = '23514', CONSTRAINT = 'interface_relations_same_resource';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER interfaces_protect_relation_resource
    BEFORE UPDATE OF resource_id ON interfaces
    FOR EACH ROW EXECUTE FUNCTION network_protect_interface_resource_relations();

-- Relation validation runs when a relation is written. Keep the same type
-- invariant when an already-related member Interface changes type later.
CREATE FUNCTION network_validate_interface_relation_member_type()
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

CREATE TRIGGER interfaces_validate_relation_member_type
    BEFORE UPDATE OF interface_type ON interfaces
    FOR EACH ROW EXECUTE FUNCTION network_validate_interface_relation_member_type();

CREATE OR REPLACE FUNCTION ipam_validate_assignment()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    assigned_address inet;
    address_kind text;
    interface_vrf_domain uuid;
    selected_prefix cidr;
    prefix_l2_domain uuid;
    prefix_vrf uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT address, address_type INTO assigned_address, address_kind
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

    SELECT vrf.vrf_domain_id INTO interface_vrf_domain
      FROM interfaces interface
      LEFT JOIN vrfs vrf
        ON vrf.tenant_id = interface.tenant_id AND vrf.id = interface.vrf_id
     WHERE interface.tenant_id = NEW.tenant_id AND interface.id = NEW.interface_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Interface does not exist in this tenant'
            USING ERRCODE = '23503', CONSTRAINT = 'ip_assignments_interface_fk';
    END IF;
    IF interface_vrf_domain IS DISTINCT FROM NEW.vrf_id THEN
        RAISE EXCEPTION 'assignment VRF Domain must match the Interface VRF Instance Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_vrf_match';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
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
            RAISE EXCEPTION 'assignment VRF Domain must match the Prefix VRF Domain'
                USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_prefix_vrf_match';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION ipam_protect_interface_l2_membership()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF EXISTS (
        SELECT 1 FROM ip_assignments
         WHERE tenant_id = OLD.tenant_id
           AND interface_id = OLD.interface_id
           AND l2_domain_id = OLD.l2_domain_id
    ) OR EXISTS (
        SELECT 1 FROM vrrp_group_members member
        JOIN vrrp_groups group_record
          ON group_record.tenant_id = member.tenant_id AND group_record.id = member.group_id
         WHERE member.tenant_id = OLD.tenant_id
           AND member.interface_id = OLD.interface_id
           AND group_record.l2_domain_id = OLD.l2_domain_id
    ) OR EXISTS (
        SELECT 1 FROM anycast_group_members member
        JOIN anycast_groups group_record
          ON group_record.tenant_id = member.tenant_id AND group_record.id = member.group_id
         WHERE member.tenant_id = OLD.tenant_id
           AND member.interface_id = OLD.interface_id
           AND group_record.l2_domain_id = OLD.l2_domain_id
    ) OR EXISTS (
        SELECT 1 FROM multicast_group_members member
        JOIN multicast_groups group_record
          ON group_record.tenant_id = member.tenant_id AND group_record.id = member.group_id
         WHERE member.tenant_id = OLD.tenant_id
           AND member.interface_id = OLD.interface_id
           AND group_record.l2_domain_id = OLD.l2_domain_id
    ) THEN
        RAISE EXCEPTION 'remove normal IP assignments and special group memberships before removing the Interface L2Domain membership'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_l2_membership';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION ipam_protect_interface_vrf_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    old_domain uuid;
    new_domain uuid;
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    SELECT vrf_domain_id INTO old_domain FROM vrfs
     WHERE tenant_id = OLD.tenant_id AND id = OLD.vrf_id;
    SELECT vrf_domain_id INTO new_domain FROM vrfs
     WHERE tenant_id = NEW.tenant_id AND id = NEW.vrf_id;
    IF old_domain IS DISTINCT FROM new_domain AND (
        EXISTS (
            SELECT 1 FROM ip_assignments
             WHERE tenant_id = OLD.tenant_id AND interface_id = OLD.id
               AND vrf_id IS DISTINCT FROM new_domain
        ) OR EXISTS (
            SELECT 1 FROM vrrp_group_members member
            JOIN vrrp_groups group_record
              ON group_record.tenant_id = member.tenant_id AND group_record.id = member.group_id
             WHERE member.tenant_id = OLD.tenant_id AND member.interface_id = OLD.id
               AND group_record.vrf_id IS DISTINCT FROM new_domain
        ) OR EXISTS (
            SELECT 1 FROM anycast_group_members member
            JOIN anycast_groups group_record
              ON group_record.tenant_id = member.tenant_id AND group_record.id = member.group_id
             WHERE member.tenant_id = OLD.tenant_id AND member.interface_id = OLD.id
               AND group_record.vrf_id IS DISTINCT FROM new_domain
        ) OR EXISTS (
            SELECT 1 FROM multicast_group_members member
            JOIN multicast_groups group_record
              ON group_record.tenant_id = member.tenant_id AND group_record.id = member.group_id
             WHERE member.tenant_id = OLD.tenant_id AND member.interface_id = OLD.id
               AND group_record.vrf_id IS DISTINCT FROM new_domain
        )
    ) THEN
        RAISE EXCEPTION 'remove or update normal IP assignments and special group memberships before changing the Interface VRF Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_interface_vrf_match';
    END IF;
    RETURN NEW;
END;
$$;

-- VRRP virtual addresses in one group must all belong to one address family.
CREATE OR REPLACE FUNCTION ipam_validate_vrrp_address()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    address_kind text;
    assigned_family integer;
    group_l2_domain uuid;
    group_vrf uuid;
BEGIN
    PERFORM network_tenant_write_lock(NEW.tenant_id);
    SELECT address_type, family(address) INTO address_kind, assigned_family
      FROM ip_addresses
     WHERE tenant_id = NEW.tenant_id AND id = NEW.ip_address_id;
    IF address_kind IS DISTINCT FROM 'vrrp' THEN
        RAISE EXCEPTION 'VRRP group addresses must have address_type vrrp'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_addresses_address_type';
    END IF;
    IF EXISTS (
        SELECT 1 FROM vrrp_group_addresses existing
        JOIN ip_addresses existing_address
          ON existing_address.tenant_id = existing.tenant_id
         AND existing_address.id = existing.ip_address_id
         WHERE existing.tenant_id = NEW.tenant_id
           AND existing.group_id = NEW.group_id
           AND existing.id <> NEW.id
           AND family(existing_address.address) <> assigned_family
    ) THEN
        RAISE EXCEPTION 'all addresses in a VRRP group must use the same address family'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_addresses_family_match';
    END IF;
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM vrrp_groups
     WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    IF EXISTS (
        SELECT 1 FROM vrrp_group_addresses existing_address
        JOIN vrrp_groups existing_group
          ON existing_group.tenant_id = existing_address.tenant_id
         AND existing_group.id = existing_address.group_id
         WHERE existing_address.tenant_id = NEW.tenant_id
           AND existing_address.ip_address_id = NEW.ip_address_id
           AND existing_group.l2_domain_id = group_l2_domain
           AND existing_group.vrf_id IS NOT DISTINCT FROM group_vrf
           AND existing_address.group_id <> NEW.group_id
    ) THEN
        RAISE EXCEPTION 'VRRP virtual address is already used by another group in this L2Domain and VRF Domain'
            USING ERRCODE = '23505', CONSTRAINT = 'vrrp_group_addresses_scope_unique';
    END IF;
    RETURN NEW;
END;
$$;

-- Updating an IPAM address must not invalidate address-family or address-type
-- invariants in the normal-assignment and special-group tables.
CREATE FUNCTION ipam_protect_special_group_address_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    required_type text;
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF EXISTS (
        SELECT 1 FROM ip_assignments
         WHERE tenant_id = OLD.tenant_id AND ip_address_id = OLD.id
    ) AND NEW.address_type <> 'unicast' THEN
        RAISE EXCEPTION 'an IP address used by a normal assignment must remain unicast'
            USING ERRCODE = '23514', CONSTRAINT = 'ip_assignments_address_type_valid';
    END IF;
    FOR required_type IN
        SELECT DISTINCT expected.address_type
          FROM (
              SELECT 'vrrp'::text AS address_type
               WHERE EXISTS (SELECT 1 FROM vrrp_group_addresses WHERE tenant_id=OLD.tenant_id AND ip_address_id=OLD.id)
              UNION ALL
              SELECT 'anycast'::text
               WHERE EXISTS (SELECT 1 FROM anycast_groups WHERE tenant_id=OLD.tenant_id AND ip_address_id=OLD.id)
              UNION ALL
              SELECT 'multicast'::text
               WHERE EXISTS (SELECT 1 FROM multicast_groups WHERE tenant_id=OLD.tenant_id AND ip_address_id=OLD.id)
          ) expected
    LOOP
        IF NEW.address_type <> required_type THEN
            RAISE EXCEPTION 'an IP address used by a special group must retain its group address type'
                USING ERRCODE = '23514', CONSTRAINT = 'ipam_special_group_address_type_valid';
        END IF;
    END LOOP;
    IF EXISTS (
        SELECT 1 FROM vrrp_group_addresses current_address
        JOIN vrrp_group_addresses other_address
          ON other_address.tenant_id = current_address.tenant_id
         AND other_address.group_id = current_address.group_id
         AND other_address.ip_address_id <> current_address.ip_address_id
        JOIN ip_addresses other_ip
          ON other_ip.tenant_id = other_address.tenant_id
         AND other_ip.id = other_address.ip_address_id
         WHERE current_address.tenant_id = OLD.tenant_id
           AND current_address.ip_address_id = OLD.id
           AND family(other_ip.address) <> family(NEW.address)
    ) THEN
        RAISE EXCEPTION 'all addresses in a VRRP group must use the same address family'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_addresses_family_match';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER ip_addresses_protect_special_group_scope
    BEFORE UPDATE OF address, address_type ON ip_addresses
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_special_group_address_update();

CREATE OR REPLACE FUNCTION ipam_validate_vrrp_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    group_l2_domain uuid;
    group_vrf uuid;
    interface_vrf_domain uuid;
BEGIN
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM vrrp_groups WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    SELECT vrf.vrf_domain_id INTO interface_vrf_domain
      FROM interfaces interface
      LEFT JOIN vrfs vrf ON vrf.tenant_id = interface.tenant_id AND vrf.id = interface.vrf_id
     WHERE interface.tenant_id = NEW.tenant_id AND interface.id = NEW.interface_id;
    IF interface_vrf_domain IS DISTINCT FROM group_vrf THEN
        RAISE EXCEPTION 'VRRP member Interface VRF Domain must match the group VRF Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_members_vrf_match';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id AND interface_id = NEW.interface_id
           AND l2_domain_id = group_l2_domain
    ) THEN
        RAISE EXCEPTION 'VRRP member Interface must belong to the group L2Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_members_l2_membership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION ipam_validate_anycast_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    group_l2_domain uuid;
    group_vrf uuid;
    interface_vrf_domain uuid;
BEGIN
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM anycast_groups WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    SELECT vrf.vrf_domain_id INTO interface_vrf_domain
      FROM interfaces interface
      LEFT JOIN vrfs vrf ON vrf.tenant_id = interface.tenant_id AND vrf.id = interface.vrf_id
     WHERE interface.tenant_id = NEW.tenant_id AND interface.id = NEW.interface_id;
    IF interface_vrf_domain IS DISTINCT FROM group_vrf THEN
        RAISE EXCEPTION 'Anycast member Interface VRF Domain must match the group VRF Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'anycast_group_members_vrf_match';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id AND interface_id = NEW.interface_id
           AND l2_domain_id = group_l2_domain
    ) THEN
        RAISE EXCEPTION 'Anycast member Interface must belong to the group L2Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'anycast_group_members_l2_membership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION ipam_validate_multicast_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    group_l2_domain uuid;
    group_vrf uuid;
    interface_vrf_domain uuid;
BEGIN
    SELECT l2_domain_id, vrf_id INTO group_l2_domain, group_vrf
      FROM multicast_groups WHERE tenant_id = NEW.tenant_id AND id = NEW.group_id;
    SELECT vrf.vrf_domain_id INTO interface_vrf_domain
      FROM interfaces interface
      LEFT JOIN vrfs vrf ON vrf.tenant_id = interface.tenant_id AND vrf.id = interface.vrf_id
     WHERE interface.tenant_id = NEW.tenant_id AND interface.id = NEW.interface_id;
    IF interface_vrf_domain IS DISTINCT FROM group_vrf THEN
        RAISE EXCEPTION 'Multicast member Interface VRF Domain must match the group VRF Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'multicast_group_members_vrf_match';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM interface_l2_domain_memberships
         WHERE tenant_id = NEW.tenant_id AND interface_id = NEW.interface_id
           AND l2_domain_id = group_l2_domain
    ) THEN
        RAISE EXCEPTION 'Multicast member Interface must belong to the group L2Domain'
            USING ERRCODE = '23514', CONSTRAINT = 'multicast_group_members_l2_membership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION ipam_protect_special_group_scope_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    member record;
    interface_vrf_domain uuid;
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    FOR member IN
        SELECT interface_id FROM vrrp_group_members
         WHERE tenant_id=OLD.tenant_id AND group_id=OLD.id
    LOOP
        SELECT vrf.vrf_domain_id INTO interface_vrf_domain
          FROM interfaces interface
          LEFT JOIN vrfs vrf ON vrf.tenant_id=interface.tenant_id AND vrf.id=interface.vrf_id
         WHERE interface.tenant_id=OLD.tenant_id AND interface.id=member.interface_id;
        IF interface_vrf_domain IS DISTINCT FROM NEW.vrf_id OR NOT EXISTS (
            SELECT 1 FROM interface_l2_domain_memberships
             WHERE tenant_id=OLD.tenant_id AND interface_id=member.interface_id
               AND l2_domain_id=NEW.l2_domain_id
        ) THEN
            RAISE EXCEPTION 'VRRP group scope cannot change while a member Interface would be outside its VRF Domain or L2Domain'
                USING ERRCODE = '23514', CONSTRAINT = 'vrrp_group_members_scope_match';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

CREATE FUNCTION ipam_protect_anycast_group_scope_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    member record;
    interface_vrf_domain uuid;
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    FOR member IN
        SELECT interface_id FROM anycast_group_members
         WHERE tenant_id=OLD.tenant_id AND group_id=OLD.id
    LOOP
        SELECT vrf.vrf_domain_id INTO interface_vrf_domain
          FROM interfaces interface
          LEFT JOIN vrfs vrf ON vrf.tenant_id=interface.tenant_id AND vrf.id=interface.vrf_id
         WHERE interface.tenant_id=OLD.tenant_id AND interface.id=member.interface_id;
        IF interface_vrf_domain IS DISTINCT FROM NEW.vrf_id OR NOT EXISTS (
            SELECT 1 FROM interface_l2_domain_memberships
             WHERE tenant_id=OLD.tenant_id AND interface_id=member.interface_id
               AND l2_domain_id=NEW.l2_domain_id
        ) THEN
            RAISE EXCEPTION 'Anycast group scope cannot change while a member Interface would be outside its VRF Domain or L2Domain'
                USING ERRCODE = '23514', CONSTRAINT = 'anycast_group_members_scope_match';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

CREATE FUNCTION ipam_protect_multicast_group_scope_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    member record;
    interface_vrf_domain uuid;
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    FOR member IN
        SELECT interface_id FROM multicast_group_members
         WHERE tenant_id=OLD.tenant_id AND group_id=OLD.id
    LOOP
        SELECT vrf.vrf_domain_id INTO interface_vrf_domain
          FROM interfaces interface
          LEFT JOIN vrfs vrf ON vrf.tenant_id=interface.tenant_id AND vrf.id=interface.vrf_id
         WHERE interface.tenant_id=OLD.tenant_id AND interface.id=member.interface_id;
        IF interface_vrf_domain IS DISTINCT FROM NEW.vrf_id OR NOT EXISTS (
            SELECT 1 FROM interface_l2_domain_memberships
             WHERE tenant_id=OLD.tenant_id AND interface_id=member.interface_id
               AND l2_domain_id=NEW.l2_domain_id
        ) THEN
            RAISE EXCEPTION 'Multicast group scope cannot change while a member Interface would be outside its VRF Domain or L2Domain'
                USING ERRCODE = '23514', CONSTRAINT = 'multicast_group_members_scope_match';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

CREATE TRIGGER vrrp_groups_protect_scope
    BEFORE UPDATE OF l2_domain_id, vrf_id ON vrrp_groups
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_special_group_scope_update();
CREATE TRIGGER anycast_groups_protect_scope
    BEFORE UPDATE OF l2_domain_id, vrf_id ON anycast_groups
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_anycast_group_scope_update();
CREATE TRIGGER multicast_groups_protect_scope
    BEFORE UPDATE OF l2_domain_id, vrf_id ON multicast_groups
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_multicast_group_scope_update();

-- An Instance's logical Domain is stable once Interfaces or IPAM data refer
-- to it. Moving it requires an explicit topology/IPAM migration.
CREATE FUNCTION ipam_protect_vrf_instance_domain_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM network_tenant_write_lock(OLD.tenant_id);
    IF NEW.vrf_domain_id IS DISTINCT FROM OLD.vrf_domain_id AND EXISTS (
        SELECT 1 FROM interfaces
         WHERE tenant_id = OLD.tenant_id AND vrf_id = OLD.id
    ) THEN
        RAISE EXCEPTION 'VRF Instance Domain cannot change while Interfaces reference the Instance'
            USING ERRCODE = '23514', CONSTRAINT = 'vrfs_domain_immutable_while_used';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER vrfs_protect_domain_update
    BEFORE UPDATE OF vrf_domain_id ON vrfs
    FOR EACH ROW EXECUTE FUNCTION ipam_protect_vrf_instance_domain_update();

-- Discovery scheduling state is persisted so restarts and multiple Core
-- replicas retain retry backoff and do not process one Resource concurrently.
ALTER TABLE discovery_authorizations
    ADD COLUMN target jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN consecutive_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN last_error_code text,
    ADD COLUMN last_error_message text,
    ADD COLUMN lease_until timestamptz,
    ADD CONSTRAINT discovery_authorizations_failures_nonnegative
        CHECK (consecutive_failures >= 0);

CREATE INDEX discovery_authorizations_lease_idx
    ON discovery_authorizations (lease_until)
    WHERE enabled AND read_allowed;
