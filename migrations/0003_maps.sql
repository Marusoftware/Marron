CREATE TABLE maps (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    description text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT maps_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT maps_description_not_blank CHECK (description IS NULL OR length(trim(description)) > 0),
    CONSTRAINT maps_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT maps_tenant_name_unique UNIQUE (tenant_id, name)
);

CREATE TABLE map_views (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    map_id uuid NOT NULL,
    name text NOT NULL,
    kind text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT map_views_map_same_tenant_fk
        FOREIGN KEY (tenant_id, map_id)
        REFERENCES maps (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT map_views_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT map_views_kind_not_empty CHECK (length(trim(kind)) > 0),
    CONSTRAINT map_views_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT map_views_tenant_map_name_unique UNIQUE (tenant_id, map_id, name)
);

CREATE TABLE map_view_layout_items (
    tenant_id uuid NOT NULL,
    map_view_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    x double precision NOT NULL,
    y double precision NOT NULL,
    pinned boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (map_view_id, resource_id),
    CONSTRAINT map_view_layout_items_view_same_tenant_fk
        FOREIGN KEY (tenant_id, map_view_id)
        REFERENCES map_views (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT map_view_layout_items_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT map_view_layout_items_finite_coordinates
        CHECK (
            x > '-Infinity'::double precision AND x < 'Infinity'::double precision
            AND y > '-Infinity'::double precision AND y < 'Infinity'::double precision
        )
);

CREATE INDEX map_views_tenant_map_idx ON map_views (tenant_id, map_id);
CREATE INDEX map_view_layout_items_tenant_view_idx
    ON map_view_layout_items (tenant_id, map_view_id);
CREATE INDEX map_view_layout_items_tenant_resource_idx
    ON map_view_layout_items (tenant_id, resource_id);
