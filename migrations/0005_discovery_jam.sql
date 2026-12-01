-- Phase 1 read-only discovery records and the optional observer-only Jam agent.

CREATE TABLE discovery_sources (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name text NOT NULL,
    driver text NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT discovery_sources_creator_same_tenant_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT discovery_sources_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT discovery_sources_driver_not_empty CHECK (length(trim(driver)) > 0),
    CONSTRAINT discovery_sources_tenant_name_unique UNIQUE (tenant_id, name),
    CONSTRAINT discovery_sources_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE TABLE discovery_candidates (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    source_id uuid NOT NULL,
    external_id text NOT NULL,
    kind text NOT NULL,
    name text NOT NULL,
    first_seen_at timestamptz NOT NULL,
    last_seen_at timestamptz NOT NULL,
    candidate_data jsonb NOT NULL DEFAULT '{}'::jsonb,
    registered_resource_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT discovery_candidates_source_same_tenant_fk
        FOREIGN KEY (tenant_id, source_id)
        REFERENCES discovery_sources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT discovery_candidates_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, registered_resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE SET NULL (registered_resource_id),
    CONSTRAINT discovery_candidates_external_id_not_empty CHECK (length(trim(external_id)) > 0),
    CONSTRAINT discovery_candidates_kind_not_empty CHECK (length(trim(kind)) > 0),
    CONSTRAINT discovery_candidates_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT discovery_candidates_seen_order CHECK (last_seen_at >= first_seen_at),
    CONSTRAINT discovery_candidates_source_external_unique UNIQUE (tenant_id, source_id, external_id),
    CONSTRAINT discovery_candidates_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE TABLE observed_states (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    candidate_id uuid NOT NULL,
    observed_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    freshness_seconds integer NOT NULL,
    payload_version text NOT NULL,
    facts jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT observed_states_candidate_same_tenant_fk
        FOREIGN KEY (tenant_id, candidate_id)
        REFERENCES discovery_candidates (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT observed_states_freshness_valid CHECK (freshness_seconds BETWEEN 1 AND 2592000),
    CONSTRAINT observed_states_payload_version_not_empty CHECK (length(trim(payload_version)) > 0),
    CONSTRAINT observed_states_facts_object CHECK (jsonb_typeof(facts) = 'object')
);

CREATE TABLE jam_enrollment_tokens (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    token_hash bytea NOT NULL UNIQUE,
    agent_name text NOT NULL,
    created_by_principal_id uuid NOT NULL,
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT jam_enrollment_tokens_hash_sha256 CHECK (octet_length(token_hash) = 32),
    CONSTRAINT jam_enrollment_tokens_name_not_empty CHECK (length(trim(agent_name)) > 0),
    CONSTRAINT jam_enrollment_tokens_creator_same_tenant_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT jam_enrollment_tokens_expiry_after_creation CHECK (expires_at > created_at)
);

CREATE TABLE jam_agents (
    principal_id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    name text NOT NULL,
    last_seen_at timestamptz,
    capabilities jsonb NOT NULL DEFAULT '{}'::jsonb,
    capability_version text NOT NULL DEFAULT '1',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CONSTRAINT jam_agents_principal_same_tenant_fk
        FOREIGN KEY (tenant_id, principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT jam_agents_name_not_empty CHECK (length(trim(name)) > 0),
    CONSTRAINT jam_agents_capabilities_object CHECK (jsonb_typeof(capabilities) = 'object')
);

CREATE INDEX discovery_candidates_tenant_seen_idx
    ON discovery_candidates (tenant_id, last_seen_at DESC);
CREATE INDEX observed_states_candidate_received_idx
    ON observed_states (tenant_id, candidate_id, received_at DESC);
CREATE INDEX jam_enrollment_tokens_active_idx
    ON jam_enrollment_tokens (tenant_id, expires_at)
    WHERE consumed_at IS NULL AND revoked_at IS NULL;
CREATE INDEX jam_agents_tenant_active_idx
    ON jam_agents (tenant_id, last_seen_at DESC)
    WHERE revoked_at IS NULL;

-- Observation records are immutable history. Corrections are new observations.
CREATE FUNCTION security_observed_states_append_only()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'observed_states is append-only';
END;
$$;

CREATE TRIGGER observed_states_reject_mutation
    BEFORE UPDATE OR DELETE ON observed_states
    FOR EACH ROW EXECUTE FUNCTION security_observed_states_append_only();

CREATE TRIGGER observed_states_reject_truncate
    BEFORE TRUNCATE ON observed_states
    FOR EACH STATEMENT EXECUTE FUNCTION security_observed_states_append_only();
