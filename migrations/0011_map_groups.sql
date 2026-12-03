-- View-scoped visual groups. Group membership stores references to the shared
-- Resource / VLAN / L2Domain identities; it does not duplicate their data.
CREATE TABLE map_groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    map_view_id uuid NOT NULL,
    name text NOT NULL,
    group_kind text NOT NULL,
    color text NOT NULL DEFAULT '#6477d8',
    description text,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT map_groups_view_fk
        FOREIGN KEY (tenant_id, map_view_id)
        REFERENCES map_views (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT map_groups_creator_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT map_groups_name_not_empty
        CHECK (length(trim(name)) BETWEEN 1 AND 255),
    CONSTRAINT map_groups_kind_valid
        CHECK (group_kind IN ('resource', 'vlan', 'l2_domain')),
    CONSTRAINT map_groups_color_valid
        CHECK (color ~ '^#[0-9a-fA-F]{6}$'),
    CONSTRAINT map_groups_description_length
        CHECK (description IS NULL OR length(description) <= 2000),
    CONSTRAINT map_groups_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT map_groups_tenant_view_name_unique UNIQUE (tenant_id, map_view_id, name)
);

CREATE INDEX map_groups_tenant_view_idx
    ON map_groups (tenant_id, map_view_id, group_kind, created_at);

CREATE TABLE map_group_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    group_id uuid NOT NULL,
    member_kind text NOT NULL,
    member_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT map_group_members_group_fk
        FOREIGN KEY (tenant_id, group_id)
        REFERENCES map_groups (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT map_group_members_kind_valid
        CHECK (member_kind IN ('resource', 'vlan', 'l2_domain')),
    CONSTRAINT map_group_members_unique UNIQUE (tenant_id, group_id, member_kind, member_id),
    CONSTRAINT map_group_members_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX map_group_members_tenant_group_idx
    ON map_group_members (tenant_id, group_id, created_at);
CREATE INDEX map_group_members_tenant_member_idx
    ON map_group_members (tenant_id, member_kind, member_id);
