-- Phase 1 local authentication, policy, and audit foundation.
--
-- All identities are tenant-scoped. Jam remains a distinct principal kind and
-- cannot be marked as a system administrator. Passwords and bearer secrets are
-- deliberately absent from this schema: only password hashes and token hashes
-- are persisted.

CREATE TABLE principals (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    kind text NOT NULL,
    is_system_admin boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT principals_kind_valid CHECK (kind IN ('user', 'jam')),
    CONSTRAINT principals_jam_not_system_admin CHECK (kind = 'user' OR NOT is_system_admin),
    CONSTRAINT principals_tenant_id_id_unique UNIQUE (tenant_id, id)
);

-- Exactly one break-glass administrator may exist. Bootstrap also serializes on
-- local_users so it only succeeds while there are no local users at all.
CREATE UNIQUE INDEX principals_one_system_admin_idx
    ON principals ((is_system_admin))
    WHERE is_system_admin;

CREATE TABLE local_users (
    principal_id uuid PRIMARY KEY REFERENCES principals(id) ON DELETE RESTRICT,
    username text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT local_users_username_not_empty CHECK (length(trim(username)) > 0),
    CONSTRAINT local_users_password_hash_not_empty CHECK (length(trim(password_hash)) > 0)
);

CREATE TABLE bearer_sessions (
    id uuid PRIMARY KEY,
    principal_id uuid NOT NULL REFERENCES principals(id) ON DELETE RESTRICT,
    token_hash bytea NOT NULL UNIQUE,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT bearer_sessions_token_hash_sha256 CHECK (octet_length(token_hash) = 32),
    CONSTRAINT bearer_sessions_expiry_after_creation CHECK (expires_at > created_at)
);

CREATE INDEX bearer_sessions_active_principal_idx
    ON bearer_sessions (principal_id, expires_at)
    WHERE revoked_at IS NULL;

CREATE TABLE policy_rules (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    principal_id uuid NOT NULL,
    resource_id uuid,
    action text NOT NULL,
    effect text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT policy_rules_principal_same_tenant_fk
        FOREIGN KEY (tenant_id, principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT policy_rules_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT policy_rules_action_not_empty CHECK (length(trim(action)) > 0),
    CONSTRAINT policy_rules_effect_valid CHECK (effect IN ('allow', 'deny')),
    CONSTRAINT policy_rules_resource_unique UNIQUE
        (tenant_id, principal_id, resource_id, action, effect)
);

CREATE UNIQUE INDEX policy_rules_tenant_scope_unique_idx
    ON policy_rules (tenant_id, principal_id, action, effect)
    WHERE resource_id IS NULL;

CREATE INDEX policy_rules_lookup_idx
    ON policy_rules (tenant_id, principal_id, action, resource_id);

CREATE TABLE audit_events (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    principal_id uuid,
    resource_id uuid,
    event_type text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT audit_events_principal_same_tenant_fk
        FOREIGN KEY (tenant_id, principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT audit_events_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT audit_events_event_type_not_empty CHECK (length(trim(event_type)) > 0)
);

CREATE INDEX audit_events_tenant_created_idx
    ON audit_events (tenant_id, created_at DESC, id DESC);

-- Audit history is immutable even if a future caller obtains direct table
-- access. The application exposes no mutation helper for this table either.
CREATE FUNCTION security_audit_events_append_only()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'audit_events is append-only';
END;
$$;

CREATE TRIGGER audit_events_reject_mutation
    BEFORE UPDATE OR DELETE ON audit_events
    FOR EACH ROW EXECUTE FUNCTION security_audit_events_append_only();

CREATE TRIGGER audit_events_reject_truncate
    BEFORE TRUNCATE ON audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION security_audit_events_append_only();
