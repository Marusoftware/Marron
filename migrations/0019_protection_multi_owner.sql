-- Phase 3.2-B: independently owned Protection Requests and a database-enforced
-- rollout barrier. Legacy rows remain authoritative until the explicit switch.


ALTER TABLE work_plan_events DROP CONSTRAINT work_plan_events_object_kind_valid;
ALTER TABLE work_plan_events ADD CONSTRAINT work_plan_events_object_kind_valid
    CHECK (object_kind IN ('work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence', 'progress', 'protection_request'));

CREATE TABLE protection_migration_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    authority text NOT NULL DEFAULT 'legacy' CHECK (authority IN ('legacy', 'requests')),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO protection_migration_control (singleton, authority) VALUES (true, 'legacy');

-- Typed identity anchor reserved for Phase 3.2-C Maintenance rows. This table
-- has no schedule, confirmation, or lifecycle fields; the Maintenance entity
-- will use the same (tenant_id,id) as its own primary key / foreign key.
CREATE TABLE maintenance_owner_roots (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT maintenance_owner_roots_creator_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT maintenance_owner_roots_tenant_id_id_unique UNIQUE (tenant_id, id)
);

CREATE TABLE manual_protection_sources (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    legacy_protection_id uuid UNIQUE,
    created_by_principal_id uuid NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_by_principal_id uuid,
    closed_at timestamptz,
    close_reason text,
    CONSTRAINT manual_protection_sources_creator_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT manual_protection_sources_closer_fk
        FOREIGN KEY (tenant_id, closed_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    -- This is a stable legacy projection key. After authority cutover, a new
    -- manual Request can reserve its future legacy UUID without writing the
    -- read-only resource_protections table.
    CONSTRAINT manual_protection_sources_reason_length
        CHECK (length(trim(reason)) BETWEEN 1 AND 2000),
    CONSTRAINT manual_protection_sources_close_consistent CHECK (
        (closed_by_principal_id IS NULL AND closed_at IS NULL AND close_reason IS NULL)
        OR (closed_at IS NOT NULL AND close_reason IS NOT NULL
            AND length(trim(close_reason)) BETWEEN 1 AND 2000)
    ),
    CONSTRAINT manual_protection_sources_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT manual_protection_sources_tenant_legacy_id_unique UNIQUE (tenant_id, legacy_protection_id)
);

CREATE TABLE protection_requests (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    resource_id uuid NOT NULL,
    protection_owner_id uuid NOT NULL,
    protection_kind text NOT NULL,
    policy_key text NOT NULL DEFAULT 'protection.default',
    policy_version integer NOT NULL DEFAULT 1,
    policy_snapshot jsonb NOT NULL,
    reason text NOT NULL,
    details text,
    created_by_principal_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    activated_by_principal_id uuid,
    activated_at timestamptz,
    effective_from timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz,
    status text NOT NULL DEFAULT 'active',
    released_by_principal_id uuid,
    released_at timestamptz,
    release_kind text NOT NULL DEFAULT 'manual',
    release_reason text,
    version bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT protection_requests_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_creator_fk
        FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_activator_fk
        FOREIGN KEY (tenant_id, activated_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_releaser_fk
        FOREIGN KEY (tenant_id, released_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_kind_valid
        CHECK (protection_kind IN ('human_work', 'maintenance')),
    CONSTRAINT protection_requests_policy_key_valid
        CHECK (policy_key = 'protection.default' AND policy_version > 0),
    CONSTRAINT protection_requests_policy_snapshot_object
        CHECK (jsonb_typeof(policy_snapshot) = 'object'),
    CONSTRAINT protection_requests_reason_length
        CHECK (length(trim(reason)) BETWEEN 1 AND 500),
    CONSTRAINT protection_requests_details_length
        CHECK (details IS NULL OR length(details) <= 4000),
    CONSTRAINT protection_requests_status_valid
        CHECK (status IN ('pending_activation', 'active', 'released', 'expired', 'revoked')),
    CONSTRAINT protection_requests_release_kind_valid
        CHECK (release_kind IN ('manual', 'expired', 'revoked')),
    CONSTRAINT protection_requests_release_consistent CHECK (
        (status IN ('pending_activation', 'active')
            AND released_by_principal_id IS NULL AND released_at IS NULL AND release_reason IS NULL
            AND release_kind = 'manual')
        OR (status = 'released' AND released_by_principal_id IS NOT NULL
            AND released_at IS NOT NULL AND release_reason IS NOT NULL
            AND length(trim(release_reason)) BETWEEN 1 AND 2000 AND release_kind = 'manual')
        OR (status = 'expired' AND released_by_principal_id IS NULL
            AND released_at IS NOT NULL AND release_reason IS NOT NULL
            AND length(trim(release_reason)) BETWEEN 1 AND 2000 AND release_kind = 'expired')
        OR (status = 'revoked' AND released_by_principal_id IS NOT NULL
            AND released_at IS NOT NULL AND release_reason IS NOT NULL
            AND length(trim(release_reason)) BETWEEN 1 AND 2000 AND release_kind = 'revoked')
    ),
    CONSTRAINT protection_requests_activation_consistent CHECK (
        (status = 'pending_activation' AND activated_by_principal_id IS NULL AND activated_at IS NULL)
        OR (status = 'active' AND activated_by_principal_id IS NOT NULL AND activated_at IS NOT NULL)
        OR (status IN ('released', 'expired', 'revoked') AND (
            (activated_by_principal_id IS NULL AND activated_at IS NULL)
            OR (activated_by_principal_id IS NOT NULL AND activated_at IS NOT NULL)
        ))
    ),
    CONSTRAINT protection_requests_time_order CHECK (
        (expires_at IS NULL OR expires_at > effective_from
            OR status IN ('released', 'expired', 'revoked'))
        AND (released_at IS NULL OR released_at >= created_at)
    ),
    CONSTRAINT protection_requests_version_positive CHECK (version > 0),
    CONSTRAINT protection_requests_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT protection_requests_owner_unique UNIQUE (tenant_id, protection_owner_id)
);

CREATE TABLE protection_request_owners (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    protection_request_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    owner_kind text NOT NULL,
    work_plan_id uuid,
    maintenance_owner_root_id uuid,
    manual_protection_source_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT protection_request_owners_request_unique UNIQUE (tenant_id, protection_request_id),
    CONSTRAINT protection_request_owners_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT protection_request_owners_close_out_identity_unique
        UNIQUE (tenant_id, id, protection_request_id, work_plan_id),
    CONSTRAINT protection_request_owners_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_owners_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_owners_work_plan_resource_fk
        FOREIGN KEY (tenant_id, work_plan_id, resource_id)
        REFERENCES work_plan_resource_targets (tenant_id, work_plan_id, resource_id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_owners_maintenance_fk
        FOREIGN KEY (tenant_id, maintenance_owner_root_id)
        REFERENCES maintenance_owner_roots (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_owners_manual_source_fk
        FOREIGN KEY (tenant_id, manual_protection_source_id)
        REFERENCES manual_protection_sources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_owners_discriminator_valid CHECK (
        (owner_kind = 'work_plan' AND work_plan_id IS NOT NULL
            AND maintenance_owner_root_id IS NULL AND manual_protection_source_id IS NULL)
        OR (owner_kind = 'maintenance' AND work_plan_id IS NULL
            AND maintenance_owner_root_id IS NOT NULL AND manual_protection_source_id IS NULL)
        OR (owner_kind = 'manual' AND work_plan_id IS NULL
            AND maintenance_owner_root_id IS NULL AND manual_protection_source_id IS NOT NULL)
    )
);

-- Reciprocal, deferred, same-Tenant references enforce a true 1:1 pair. The
-- triggers below also validate the Resource identity at transaction commit.
ALTER TABLE protection_requests
    ADD CONSTRAINT protection_requests_owner_fk
        FOREIGN KEY (tenant_id, protection_owner_id)
        REFERENCES protection_request_owners (tenant_id, id)
        ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;
ALTER TABLE protection_request_owners
    ADD CONSTRAINT protection_request_owners_request_fk
        FOREIGN KEY (tenant_id, protection_request_id)
        REFERENCES protection_requests (tenant_id, id)
        ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE legacy_protection_request_mappings (
    tenant_id uuid NOT NULL,
    legacy_protection_id uuid NOT NULL,
    protection_request_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT legacy_protection_request_mappings_pk PRIMARY KEY (tenant_id, legacy_protection_id),
    CONSTRAINT legacy_protection_request_mappings_request_unique UNIQUE (tenant_id, protection_request_id),
    CONSTRAINT legacy_protection_request_mappings_request_fk
        FOREIGN KEY (tenant_id, protection_request_id)
        REFERENCES protection_requests (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT legacy_protection_request_mappings_manual_source_fk
        FOREIGN KEY (tenant_id, legacy_protection_id)
        REFERENCES manual_protection_sources (tenant_id, legacy_protection_id) ON DELETE RESTRICT
);

CREATE TABLE protection_request_close_outs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    work_plan_id uuid NOT NULL,
    protection_owner_id uuid NOT NULL,
    protection_request_id uuid NOT NULL,
    decision text NOT NULL,
    decided_by_principal_id uuid NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT protection_request_close_outs_work_plan_fk
        FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_close_outs_owner_fk
        FOREIGN KEY (tenant_id, protection_owner_id, protection_request_id, work_plan_id)
        REFERENCES protection_request_owners (tenant_id, id, protection_request_id, work_plan_id)
        ON DELETE RESTRICT,
    CONSTRAINT protection_request_close_outs_request_fk
        FOREIGN KEY (tenant_id, protection_request_id)
        REFERENCES protection_requests (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_close_outs_actor_fk
        FOREIGN KEY (tenant_id, decided_by_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_close_outs_decision_valid
        CHECK (decision IN ('release', 'retain')),
    CONSTRAINT protection_request_close_outs_reason_length
        CHECK (length(trim(reason)) BETWEEN 1 AND 2000)
);

CREATE INDEX protection_requests_resource_active_idx
    ON protection_requests (tenant_id, resource_id, effective_from, expires_at, id)
    WHERE status = 'active';
CREATE INDEX protection_requests_owner_status_idx
    ON protection_request_owners (tenant_id, work_plan_id, owner_kind, protection_request_id);
CREATE INDEX protection_request_close_outs_work_plan_idx
    ON protection_request_close_outs (tenant_id, work_plan_id, created_at, id);
CREATE INDEX protection_request_close_outs_request_idx
    ON protection_request_close_outs (tenant_id, protection_request_id, created_at DESC, id DESC);

CREATE FUNCTION protection_policy_snapshot_valid(snapshot jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF jsonb_typeof(snapshot) IS DISTINCT FROM 'object' THEN
        RETURN false;
    END IF;
    -- Older immutable snapshots may omit actions added by a newer Core.
    -- The evaluator interprets every absent action as deny.
    RETURN NOT EXISTS (
        SELECT 1 FROM jsonb_each_text(snapshot) AS entry(action, effect)
        WHERE action NOT IN (
            'discovery:read', 'discovery:ingest', 'devices:backup', 'devices:verify',
            'devices:config', 'monitoring:read', 'monitoring:health_check', 'drift:detect',
            'desired_state:update', 'operations:plan', 'operations:preview',
            'operations:approve', 'operations:apply', 'operations:verify',
            'operations:rollback', 'operations:manual_change', 'operations:auto_repair',
            'jobs:execute', 'operations:protect'
        ) OR effect NOT IN ('allow', 'warn', 'deny')
    );
END;
$$;

ALTER TABLE protection_requests
    ADD CONSTRAINT protection_requests_snapshot_vocabulary
    CHECK (protection_policy_snapshot_valid(policy_snapshot));

CREATE FUNCTION protection_validate_owner_request_pair()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_tenant_id uuid;
    v_request_id uuid;
    v_request_exists boolean;
    v_owner_exists boolean;
    v_request_resource uuid;
    v_owner_resource uuid;
    v_request_owner uuid;
    v_owner_request uuid;
BEGIN
    IF TG_TABLE_NAME = 'protection_requests' THEN
        IF TG_OP = 'DELETE' THEN
            v_tenant_id := OLD.tenant_id;
            v_request_id := OLD.id;
        ELSE
            v_tenant_id := NEW.tenant_id;
            v_request_id := NEW.id;
        END IF;
    ELSE
        IF TG_OP = 'DELETE' THEN
            v_tenant_id := OLD.tenant_id;
            v_request_id := OLD.protection_request_id;
        ELSE
            v_tenant_id := NEW.tenant_id;
            v_request_id := NEW.protection_request_id;
        END IF;
    END IF;

    SELECT EXISTS (SELECT 1 FROM protection_requests WHERE tenant_id = v_tenant_id AND id = v_request_id),
           EXISTS (SELECT 1 FROM protection_request_owners WHERE tenant_id = v_tenant_id AND protection_request_id = v_request_id)
      INTO v_request_exists, v_owner_exists;
    IF v_request_exists IS DISTINCT FROM v_owner_exists THEN
        RAISE EXCEPTION 'Protection Request and Owner Registry must exist as a pair'
            USING ERRCODE = '23514';
    END IF;
    IF v_request_exists THEN
        SELECT resource_id, protection_owner_id INTO v_request_resource, v_request_owner
        FROM protection_requests WHERE tenant_id = v_tenant_id AND id = v_request_id;
        SELECT resource_id, id INTO v_owner_resource, v_owner_request
        FROM protection_request_owners WHERE tenant_id = v_tenant_id AND protection_request_id = v_request_id;
        IF v_request_resource IS DISTINCT FROM v_owner_resource OR v_request_owner IS DISTINCT FROM v_owner_request THEN
            RAISE EXCEPTION 'Protection Request and Owner Registry identity / Resource do not match'
                USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER protection_requests_pair_check
    AFTER INSERT OR UPDATE OR DELETE ON protection_requests
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION protection_validate_owner_request_pair();
CREATE CONSTRAINT TRIGGER protection_request_owners_pair_check
    AFTER INSERT OR UPDATE OR DELETE ON protection_request_owners
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION protection_validate_owner_request_pair();

CREATE FUNCTION protection_guard_request_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Protection Requests are retained as history' USING ERRCODE = '23514';
    END IF;
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.resource_id <> OLD.resource_id OR NEW.protection_owner_id <> OLD.protection_owner_id
       OR NEW.protection_kind <> OLD.protection_kind OR NEW.policy_key <> OLD.policy_key
       OR NEW.policy_version <> OLD.policy_version OR NEW.policy_snapshot <> OLD.policy_snapshot
       OR NEW.reason <> OLD.reason OR NEW.details IS DISTINCT FROM OLD.details
       OR NEW.created_by_principal_id <> OLD.created_by_principal_id
       OR NEW.created_at <> OLD.created_at OR NEW.effective_from <> OLD.effective_from
       OR NEW.expires_at IS DISTINCT FROM OLD.expires_at THEN
        RAISE EXCEPTION 'Protection Request identity and policy snapshot are immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.status <> OLD.status AND NOT (
        (OLD.status = 'pending_activation' AND NEW.status IN ('active', 'released', 'expired', 'revoked'))
        OR (OLD.status = 'active' AND NEW.status IN ('released', 'expired', 'revoked'))
    ) THEN
        RAISE EXCEPTION 'Invalid Protection Request state transition' USING ERRCODE = '23514';
    END IF;
    IF OLD.status IN ('released', 'expired', 'revoked')
       AND (NEW.released_by_principal_id IS DISTINCT FROM OLD.released_by_principal_id
            OR NEW.released_at IS DISTINCT FROM OLD.released_at
            OR NEW.release_kind IS DISTINCT FROM OLD.release_kind
            OR NEW.release_reason IS DISTINCT FROM OLD.release_reason) THEN
        RAISE EXCEPTION 'Protection Request release attribution is immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.activated_by_principal_id IS DISTINCT FROM OLD.activated_by_principal_id
       OR NEW.activated_at IS DISTINCT FROM OLD.activated_at THEN
        IF OLD.status <> 'pending_activation' OR NEW.status <> 'active'
           OR NEW.activated_by_principal_id IS NULL OR NEW.activated_at IS NULL THEN
            RAISE EXCEPTION 'Protection activation attribution is immutable' USING ERRCODE = '23514';
        END IF;
    END IF;
    IF NEW.version <> OLD.version + 1 OR NEW.updated_at <= OLD.updated_at THEN
        RAISE EXCEPTION 'Protection Request updates must advance version and timestamp' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protection_requests_update_guard
    BEFORE UPDATE OR DELETE ON protection_requests
    FOR EACH ROW EXECUTE FUNCTION protection_guard_request_update();

CREATE FUNCTION protection_reject_owner_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Protection Owner Registry rows are retained as typed ownership history'
        USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER protection_request_owners_immutable
    BEFORE UPDATE OR DELETE ON protection_request_owners
    FOR EACH ROW EXECUTE FUNCTION protection_reject_owner_mutation();

CREATE FUNCTION protection_guard_history_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER protection_request_close_outs_append_only
    BEFORE UPDATE OR DELETE ON protection_request_close_outs
    FOR EACH ROW EXECUTE FUNCTION protection_guard_history_mutation();

CREATE FUNCTION protection_guard_manual_source_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Manual Protection Sources are retained as history' USING ERRCODE = '23514';
    END IF;
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.legacy_protection_id IS DISTINCT FROM OLD.legacy_protection_id
       OR NEW.created_by_principal_id <> OLD.created_by_principal_id
       OR NEW.reason <> OLD.reason OR NEW.created_at <> OLD.created_at
       OR OLD.closed_at IS NOT NULL
       OR NEW.closed_at IS NULL OR NEW.close_reason IS NULL THEN
        RAISE EXCEPTION 'Manual Protection Source close-out is immutable and may be recorded once' USING ERRCODE = '23514';
    END IF;
    IF EXISTS (
        SELECT 1 FROM protection_request_owners o
        JOIN protection_requests r ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id
        WHERE o.tenant_id=OLD.tenant_id AND o.manual_protection_source_id=OLD.id
          AND (r.status='pending_activation'
               OR (r.status='active' AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp())))
    ) THEN
        RAISE EXCEPTION 'Manual Protection Source cannot close while a pending or effective Request remains' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER manual_protection_sources_update_guard
    BEFORE UPDATE OR DELETE ON manual_protection_sources
    FOR EACH ROW EXECUTE FUNCTION protection_guard_manual_source_update();

CREATE FUNCTION protection_validate_manual_source_owner()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_tenant_id uuid;
    v_source_id uuid;
    v_source_exists boolean;
    v_owner_count bigint;
BEGIN
    IF TG_OP = 'DELETE' THEN
        v_tenant_id := OLD.tenant_id;
        IF TG_TABLE_NAME = 'manual_protection_sources' THEN
            v_source_id := OLD.id;
        ELSE
            v_source_id := OLD.manual_protection_source_id;
        END IF;
    ELSE
        v_tenant_id := NEW.tenant_id;
        IF TG_TABLE_NAME = 'manual_protection_sources' THEN
            v_source_id := NEW.id;
        ELSE
            v_source_id := NEW.manual_protection_source_id;
        END IF;
    END IF;
    IF v_source_id IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT EXISTS (
        SELECT 1 FROM manual_protection_sources WHERE tenant_id=v_tenant_id AND id=v_source_id
    ), (
        SELECT count(*) FROM protection_request_owners
        WHERE tenant_id=v_tenant_id AND owner_kind='manual' AND manual_protection_source_id=v_source_id
    ) INTO v_source_exists,v_owner_count;
    IF (v_source_exists AND v_owner_count < 1) OR (NOT v_source_exists AND v_owner_count <> 0) THEN
        RAISE EXCEPTION 'Manual Protection Source must have at least one typed Owner Registry row'
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER manual_protection_sources_owner_check
    AFTER INSERT OR UPDATE OR DELETE ON manual_protection_sources
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION protection_validate_manual_source_owner();
CREATE CONSTRAINT TRIGGER protection_request_owners_manual_source_check
    AFTER INSERT OR UPDATE OR DELETE ON protection_request_owners
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION protection_validate_manual_source_owner();

CREATE FUNCTION protection_guard_legacy_write()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_authority text;
BEGIN
    SELECT authority INTO v_authority FROM protection_migration_control
    WHERE singleton = true FOR SHARE;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Legacy Protection rows are history and cannot be deleted' USING ERRCODE = '55000';
    END IF;
    IF v_authority = 'requests' THEN
        RAISE EXCEPTION 'Legacy Protection table is read-only after Request authority switch' USING ERRCODE = '55000';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
           OR NEW.resource_id <> OLD.resource_id OR NEW.protection_kind <> OLD.protection_kind
           OR NEW.reason <> OLD.reason OR NEW.details IS DISTINCT FROM OLD.details
           OR NEW.started_by_principal_id <> OLD.started_by_principal_id
           OR NEW.started_at <> OLD.started_at OR NEW.expires_at IS DISTINCT FROM OLD.expires_at
           OR NEW.created_at <> OLD.created_at OR OLD.released_at IS NOT NULL
           OR NEW.released_at IS NULL THEN
            RAISE EXCEPTION 'Legacy Protection rows are immutable except for one-time release / expiry'
                USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER resource_protections_compatibility_guard
    BEFORE INSERT OR UPDATE OR DELETE ON resource_protections
    FOR EACH ROW EXECUTE FUNCTION protection_guard_legacy_write();

CREATE FUNCTION protection_sync_legacy_row()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_source_id uuid;
    v_owner_id uuid;
    v_status text;
    v_release_kind text;
    v_release_reason text;
BEGIN
    IF TG_OP = 'INSERT' THEN
        v_source_id := gen_random_uuid();
        v_owner_id := gen_random_uuid();
        v_status := CASE WHEN NEW.released_at IS NULL THEN 'active'
                         WHEN NEW.release_kind = 'expired' THEN 'expired' ELSE 'released' END;
        v_release_kind := CASE WHEN v_status = 'expired' THEN 'expired' ELSE 'manual' END;
        v_release_reason := CASE WHEN v_status = 'expired' THEN 'expired by legacy expiry'
                                 WHEN v_status = 'released' THEN 'released through legacy Protection API' ELSE NULL END;
        INSERT INTO manual_protection_sources
            (id, tenant_id, legacy_protection_id, created_by_principal_id, reason, created_at,
             closed_by_principal_id, closed_at, close_reason)
        VALUES
            (v_source_id, NEW.tenant_id, NEW.id, NEW.started_by_principal_id, NEW.reason, NEW.created_at,
             NEW.released_by_principal_id, NEW.released_at, v_release_reason);
        INSERT INTO protection_request_owners
            (id, tenant_id, protection_request_id, resource_id, owner_kind, manual_protection_source_id, created_at)
        VALUES
            (v_owner_id, NEW.tenant_id, NEW.id, NEW.resource_id, 'manual', v_source_id, NEW.created_at);
        INSERT INTO protection_requests
            (id, tenant_id, resource_id, protection_owner_id, protection_kind, policy_key, policy_version,
             policy_snapshot, reason, details, created_by_principal_id, created_at,
             activated_by_principal_id, activated_at, effective_from, expires_at, status,
             released_by_principal_id, released_at, release_kind, release_reason, version, updated_at)
        VALUES
            (NEW.id, NEW.tenant_id, NEW.resource_id, v_owner_id, NEW.protection_kind,
             'protection.default', 1,
             '{"discovery:read":"allow","discovery:ingest":"allow","devices:backup":"allow","devices:verify":"allow","devices:config":"deny","monitoring:read":"allow","monitoring:health_check":"allow","drift:detect":"allow","desired_state:update":"warn","operations:plan":"deny","operations:preview":"deny","operations:approve":"allow","operations:apply":"deny","operations:verify":"deny","operations:rollback":"deny","operations:manual_change":"deny","operations:auto_repair":"deny","jobs:execute":"deny","operations:protect":"allow"}'::jsonb,
             NEW.reason, NEW.details, NEW.started_by_principal_id, NEW.created_at,
             NEW.started_by_principal_id, NEW.started_at, NEW.started_at, NEW.expires_at, v_status,
             NEW.released_by_principal_id, NEW.released_at, v_release_kind, v_release_reason, 1, NEW.created_at);
        INSERT INTO legacy_protection_request_mappings (tenant_id, legacy_protection_id, protection_request_id)
        VALUES (NEW.tenant_id, NEW.id, NEW.id);
        RETURN NEW;
    END IF;

    SELECT protection_request_id INTO v_owner_id
    FROM legacy_protection_request_mappings
    WHERE tenant_id = NEW.tenant_id AND legacy_protection_id = NEW.id;
    IF v_owner_id IS NULL THEN
        RAISE EXCEPTION 'Legacy Protection row has no backfill mapping' USING ERRCODE = '23514';
    END IF;
    IF NEW.released_at IS NOT NULL THEN
        v_status := CASE WHEN NEW.release_kind = 'expired' THEN 'expired' ELSE 'released' END;
        v_release_kind := CASE WHEN v_status = 'expired' THEN 'expired' ELSE 'manual' END;
        v_release_reason := CASE WHEN v_status = 'expired' THEN 'expired by legacy expiry'
                                 ELSE 'released through legacy Protection API' END;
        UPDATE protection_requests
        SET status = v_status,
            released_by_principal_id = NEW.released_by_principal_id,
            released_at = NEW.released_at,
            release_kind = v_release_kind,
            release_reason = v_release_reason,
            version = version + 1,
            updated_at = clock_timestamp()
        WHERE tenant_id = NEW.tenant_id AND id = v_owner_id AND status IN ('active', 'pending_activation');
        UPDATE manual_protection_sources
        SET closed_by_principal_id = NEW.released_by_principal_id,
            closed_at = NEW.released_at,
            close_reason = v_release_reason
        WHERE tenant_id = NEW.tenant_id AND legacy_protection_id = NEW.id AND closed_at IS NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER resource_protections_request_shadow
    AFTER INSERT OR UPDATE ON resource_protections
    FOR EACH ROW EXECUTE FUNCTION protection_sync_legacy_row();

CREATE FUNCTION protection_guard_operation_run_insert()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_authority text;
BEGIN
    SELECT authority INTO v_authority FROM protection_migration_control
    WHERE singleton = true FOR SHARE;
    IF v_authority = 'requests'
       AND current_setting('marron.protection_model', true) IS DISTINCT FROM 'requests' THEN
        RAISE EXCEPTION 'This Core instance does not support Protection Request authority; Apply is disabled'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER operation_runs_protection_compatibility
    BEFORE INSERT ON operation_runs
    FOR EACH ROW EXECUTE FUNCTION protection_guard_operation_run_insert();

CREATE FUNCTION protection_guard_authority_switch()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.authority = 'legacy' AND NEW.authority = 'requests' THEN
        IF EXISTS (SELECT 1 FROM operation_runs WHERE completed_at IS NULL) THEN
            RAISE EXCEPTION 'Cannot switch Protection authority while an Operation Run is unfinished'
                USING ERRCODE = '55000';
        END IF;
        IF EXISTS (SELECT 1 FROM operation_resource_locks WHERE lease_expires_at > clock_timestamp()) THEN
            RAISE EXCEPTION 'Cannot switch Protection authority while an Operation Resource lock is active'
                USING ERRCODE = '55000';
        END IF;
    ELSIF OLD.authority <> NEW.authority THEN
        RAISE EXCEPTION 'Protection authority may only move from legacy to requests'
            USING ERRCODE = '55000';
    END IF;
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$;
CREATE TRIGGER protection_migration_control_switch_guard
    BEFORE UPDATE OF authority ON protection_migration_control
    FOR EACH ROW EXECUTE FUNCTION protection_guard_authority_switch();

-- Backfill every legacy row, including released and expired history. The kind
-- label is copied as data and never used to infer a WorkPlan / Maintenance owner.
INSERT INTO manual_protection_sources
    (tenant_id, legacy_protection_id, created_by_principal_id, reason, created_at,
     closed_by_principal_id, closed_at, close_reason)
SELECT tenant_id, id, started_by_principal_id, reason, created_at,
       released_by_principal_id, released_at,
       CASE WHEN released_at IS NULL THEN NULL
            WHEN release_kind = 'expired' THEN 'expired by legacy expiry'
            ELSE 'released through legacy Protection API' END
FROM resource_protections;

INSERT INTO protection_request_owners
    (tenant_id, protection_request_id, resource_id, owner_kind, manual_protection_source_id, created_at)
SELECT rp.tenant_id, rp.id, rp.resource_id, 'manual', mps.id, rp.created_at
FROM resource_protections rp
JOIN manual_protection_sources mps
  ON mps.tenant_id = rp.tenant_id AND mps.legacy_protection_id = rp.id;

INSERT INTO protection_requests
    (id, tenant_id, resource_id, protection_owner_id, protection_kind, policy_key, policy_version,
     policy_snapshot, reason, details, created_by_principal_id, created_at,
     activated_by_principal_id, activated_at, effective_from, expires_at, status,
     released_by_principal_id, released_at, release_kind, release_reason, version, updated_at)
SELECT rp.id, rp.tenant_id, rp.resource_id, owner.id, rp.protection_kind, 'protection.default', 1,
       '{"discovery:read":"allow","discovery:ingest":"allow","devices:backup":"allow","devices:verify":"allow","devices:config":"deny","monitoring:read":"allow","monitoring:health_check":"allow","drift:detect":"allow","desired_state:update":"warn","operations:plan":"deny","operations:preview":"deny","operations:approve":"allow","operations:apply":"deny","operations:verify":"deny","operations:rollback":"deny","operations:manual_change":"deny","operations:auto_repair":"deny","jobs:execute":"deny","operations:protect":"allow"}'::jsonb,
       rp.reason, rp.details, rp.started_by_principal_id, rp.created_at,
       rp.started_by_principal_id, rp.started_at, rp.started_at, rp.expires_at,
       CASE WHEN rp.released_at IS NULL THEN 'active'
            WHEN rp.release_kind = 'expired' THEN 'expired' ELSE 'released' END,
       rp.released_by_principal_id, rp.released_at, rp.release_kind,
       CASE WHEN rp.released_at IS NULL THEN NULL
            WHEN rp.release_kind = 'expired' THEN 'expired by legacy expiry'
            ELSE 'released through legacy Protection API' END,
       1, rp.created_at
FROM resource_protections rp
JOIN protection_request_owners owner
  ON owner.tenant_id = rp.tenant_id AND owner.protection_request_id = rp.id;

INSERT INTO legacy_protection_request_mappings (tenant_id, legacy_protection_id, protection_request_id)
SELECT tenant_id, id, id FROM resource_protections;
