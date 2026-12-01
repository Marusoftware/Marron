CREATE TABLE IF NOT EXISTS tenants (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    slug text NOT NULL UNIQUE,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT tenants_slug_not_empty CHECK (length(trim(slug)) > 0),
    CONSTRAINT tenants_name_not_empty CHECK (length(trim(name)) > 0)
);

INSERT INTO tenants (slug, name) VALUES ('default', 'Default')
    ON CONFLICT (slug) DO NOTHING;

CREATE TABLE IF NOT EXISTS resources (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    kind text NOT NULL,
    name text NOT NULL,
    lifecycle text NOT NULL DEFAULT 'registered',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT resources_kind_not_empty CHECK (length(trim(kind)) > 0),
    CONSTRAINT resources_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT resources_lifecycle_not_empty CHECK (length(trim(lifecycle)) > 0)
);

CREATE INDEX IF NOT EXISTS resources_tenant_name_idx ON resources (tenant_id, name);
