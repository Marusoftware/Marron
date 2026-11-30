ALTER TABLE resources
    ADD CONSTRAINT resources_tenant_id_id_unique UNIQUE (tenant_id, id);

CREATE TABLE relations (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    source_resource_id uuid NOT NULL,
    target_resource_id uuid NOT NULL,
    kind text NOT NULL,
    plane text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT relations_source_same_tenant_fk
        FOREIGN KEY (tenant_id, source_resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT relations_target_same_tenant_fk
        FOREIGN KEY (tenant_id, target_resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT relations_not_self CHECK (source_resource_id <> target_resource_id),
    CONSTRAINT relations_kind_not_empty CHECK (length(trim(kind)) > 0),
    CONSTRAINT relations_plane_valid CHECK (plane IN ('physical', 'logical')),
    CONSTRAINT relations_unique UNIQUE
        (tenant_id, source_resource_id, target_resource_id, kind, plane)
);

CREATE INDEX relations_tenant_source_idx ON relations (tenant_id, source_resource_id);
CREATE INDEX relations_tenant_target_idx ON relations (tenant_id, target_resource_id);
