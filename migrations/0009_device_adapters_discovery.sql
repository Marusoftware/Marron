-- Phase 2 Device Adapter / Discovery persistence. Credentials are encrypted
-- before reaching this schema; observation and snapshot records are immutable.

CREATE TABLE device_credentials (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    credential_type text NOT NULL,
    description text,
    encrypted_payload bytea NOT NULL,
    nonce bytea NOT NULL,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT device_credentials_creator_same_tenant_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_credentials_ciphertext_nonempty CHECK (octet_length(encrypted_payload) > 16),
    CONSTRAINT device_credentials_nonce_size CHECK (octet_length(nonce) = 12),
    CONSTRAINT device_credentials_type_valid CHECK (length(trim(credential_type)) BETWEEN 1 AND 80),
    CONSTRAINT device_credentials_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE TABLE discovery_authorizations (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    source_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    adapter_id text NOT NULL,
    protocols jsonb NOT NULL,
    capabilities jsonb NOT NULL,
    credential_id uuid,
    poll_interval_seconds integer NOT NULL DEFAULT 3600,
    read_allowed boolean NOT NULL DEFAULT true,
    config_change_allowed boolean NOT NULL DEFAULT false,
    enabled boolean NOT NULL DEFAULT true,
    next_run_at timestamptz NOT NULL DEFAULT now(),
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT discovery_authorizations_source_same_tenant_fk
        FOREIGN KEY (tenant_id, source_id)
        REFERENCES discovery_sources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT discovery_authorizations_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT discovery_authorizations_credential_same_tenant_fk
        FOREIGN KEY (tenant_id, credential_id)
        REFERENCES device_credentials (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT discovery_authorizations_creator_same_tenant_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT discovery_authorizations_protocols_array CHECK (jsonb_typeof(protocols) = 'array'),
    CONSTRAINT discovery_authorizations_capabilities_array CHECK (jsonb_typeof(capabilities) = 'array'),
    CONSTRAINT discovery_authorizations_interval_valid CHECK (poll_interval_seconds BETWEEN 300 AND 86400),
    CONSTRAINT discovery_authorizations_adapter_not_empty CHECK (length(trim(adapter_id)) > 0),
    CONSTRAINT discovery_authorizations_read_required CHECK (read_allowed OR NOT config_change_allowed),
    CONSTRAINT discovery_authorizations_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT discovery_authorizations_source_resource_unique UNIQUE (tenant_id, source_id, resource_id)
);

CREATE INDEX discovery_authorizations_due_idx
    ON discovery_authorizations (next_run_at)
    WHERE enabled AND read_allowed;
CREATE INDEX discovery_authorizations_resource_idx
    ON discovery_authorizations (tenant_id, resource_id, enabled);

CREATE TABLE device_observations (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    authorization_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    adapter_id text NOT NULL,
    protocol text NOT NULL,
    observed_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    success boolean NOT NULL,
    normalized_data jsonb NOT NULL DEFAULT '{}'::jsonb,
    error_code text,
    error_message text,
    CONSTRAINT device_observations_authorization_same_tenant_fk
        FOREIGN KEY (tenant_id, authorization_id)
        REFERENCES discovery_authorizations (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_observations_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_observations_data_object CHECK (jsonb_typeof(normalized_data) = 'object'),
    CONSTRAINT device_observations_error_consistent CHECK (
        (success AND error_code IS NULL AND error_message IS NULL)
        OR (NOT success AND error_code IS NOT NULL)
    ),
    CONSTRAINT device_observations_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX device_observations_resource_received_idx
    ON device_observations (tenant_id, resource_id, received_at DESC);

CREATE TABLE device_snapshots (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    observation_id uuid NOT NULL,
    normalized_data jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT device_snapshots_observation_same_tenant_fk
        FOREIGN KEY (tenant_id, observation_id)
        REFERENCES device_observations (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_snapshots_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_snapshots_data_object CHECK (jsonb_typeof(normalized_data) = 'object'),
    CONSTRAINT device_snapshots_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX device_snapshots_resource_created_idx
    ON device_snapshots (tenant_id, resource_id, created_at DESC);

CREATE TABLE resource_desired_states (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    state jsonb NOT NULL,
    version integer NOT NULL DEFAULT 1,
    updated_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT resource_desired_states_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_desired_states_updater_same_tenant_fk
        FOREIGN KEY (tenant_id, updated_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_desired_states_object CHECK (jsonb_typeof(state) = 'object'),
    CONSTRAINT resource_desired_states_version_positive CHECK (version > 0),
    CONSTRAINT resource_desired_states_resource_unique UNIQUE (tenant_id, resource_id)
);

CREATE TABLE drift_candidates (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    observation_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    path text NOT NULL,
    desired_value jsonb,
    observed_value jsonb,
    status text NOT NULL DEFAULT 'pending',
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    decision_by_principal_id uuid,
    decided_at timestamptz,
    note text,
    CONSTRAINT drift_candidates_observation_same_tenant_fk
        FOREIGN KEY (tenant_id, observation_id)
        REFERENCES device_observations (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT drift_candidates_snapshot_same_tenant_fk
        FOREIGN KEY (tenant_id, snapshot_id)
        REFERENCES device_snapshots (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT drift_candidates_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT drift_candidates_decider_same_tenant_fk
        FOREIGN KEY (tenant_id, decision_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT drift_candidates_path_not_empty CHECK (length(trim(path)) > 0),
    CONSTRAINT drift_candidates_status_valid CHECK (status IN ('pending', 'accepted', 'ignored', 'investigating', 'plan_requested', 'resolved')),
    CONSTRAINT drift_candidates_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT drift_candidates_resource_path_unique UNIQUE (tenant_id, resource_id, path)
);

CREATE INDEX drift_candidates_status_idx
    ON drift_candidates (tenant_id, resource_id, status, last_seen_at DESC);

CREATE TABLE device_plan_requests (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    drift_candidate_id uuid NOT NULL,
    requested_by_principal_id uuid NOT NULL,
    request_payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT device_plan_requests_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_plan_requests_drift_same_tenant_fk
        FOREIGN KEY (tenant_id, drift_candidate_id)
        REFERENCES drift_candidates (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_plan_requests_requester_same_tenant_fk
        FOREIGN KEY (tenant_id, requested_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_plan_requests_status_valid CHECK (status IN ('pending', 'claimed', 'completed', 'failed'))
);

CREATE TABLE device_config_backups (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    adapter_id text NOT NULL,
    backup_payload jsonb NOT NULL,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT device_config_backups_resource_same_tenant_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_config_backups_creator_same_tenant_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT device_config_backups_payload_object CHECK (jsonb_typeof(backup_payload) = 'object'),
    CONSTRAINT device_config_backups_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE INDEX device_config_backups_resource_created_idx
    ON device_config_backups (tenant_id, resource_id, created_at DESC);

-- Observation, snapshot, and backup records are append-only history.
CREATE FUNCTION security_device_history_append_only()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'device history records are append-only';
END;
$$;

CREATE TRIGGER device_observations_reject_mutation
    BEFORE UPDATE OR DELETE ON device_observations
    FOR EACH ROW EXECUTE FUNCTION security_device_history_append_only();
CREATE TRIGGER device_observations_reject_truncate
    BEFORE TRUNCATE ON device_observations
    FOR EACH STATEMENT EXECUTE FUNCTION security_device_history_append_only();
CREATE TRIGGER device_snapshots_reject_mutation
    BEFORE UPDATE OR DELETE ON device_snapshots
    FOR EACH ROW EXECUTE FUNCTION security_device_history_append_only();
CREATE TRIGGER device_snapshots_reject_truncate
    BEFORE TRUNCATE ON device_snapshots
    FOR EACH STATEMENT EXECUTE FUNCTION security_device_history_append_only();
CREATE TRIGGER device_config_backups_reject_mutation
    BEFORE UPDATE OR DELETE ON device_config_backups
    FOR EACH ROW EXECUTE FUNCTION security_device_history_append_only();
CREATE TRIGGER device_config_backups_reject_truncate
    BEFORE TRUNCATE ON device_config_backups
    FOR EACH STATEMENT EXECUTE FUNCTION security_device_history_append_only();

CREATE INDEX device_plan_requests_status_idx
    ON device_plan_requests (tenant_id, status, created_at);
