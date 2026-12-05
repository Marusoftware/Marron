-- Phase 3.2-B: multi-owner Protection Requests.
-- resource_protections remains a compatibility ingress / legacy projection.

-- Establish the deployment barrier before taking the legacy backfill snapshot.
-- Existing writes finish before these locks are granted; subsequent old-Core
-- writes wait until the compatibility triggers are committed and then pass
-- through the new Protection evaluator.
LOCK TABLE resource_protections, operation_plan_resources, operation_plan_steps,
    operation_runs, operation_resource_locks
    IN SHARE ROW EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM resource_protections p
          JOIN operation_resource_locks l
            ON l.tenant_id = p.tenant_id AND l.resource_id = p.resource_id
         WHERE p.released_at IS NULL
           AND (p.expires_at IS NULL OR p.expires_at > clock_timestamp())
           AND l.lease_expires_at > clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'Cannot install Protection Multi-owner while a legacy active Protection and an in-flight Operation lease overlap on a Resource. Let the Operation finish and retry the migration.' USING ERRCODE = '55000';
    END IF;
END;
$$;

ALTER TABLE work_plan_events DROP CONSTRAINT work_plan_events_object_kind_valid;
ALTER TABLE work_plan_events ADD CONSTRAINT work_plan_events_object_kind_valid
    CHECK (object_kind IN ('work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence', 'progress', 'protection_request'));

CREATE TABLE manual_protection_sources (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    created_by_principal_id uuid NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_at timestamptz,
    closed_by_principal_id uuid,
    close_reason text,
    CONSTRAINT manual_protection_sources_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT manual_protection_sources_creator_fk FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT manual_protection_sources_closer_fk FOREIGN KEY (tenant_id, closed_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT manual_protection_sources_reason_length CHECK (length(trim(reason)) BETWEEN 1 AND 500),
    CONSTRAINT manual_protection_sources_close_consistent CHECK (
        (closed_at IS NULL AND closed_by_principal_id IS NULL AND close_reason IS NULL)
        OR (closed_at IS NOT NULL AND length(trim(close_reason)) BETWEEN 1 AND 1000)
    )
);

CREATE OR REPLACE FUNCTION protection_policy_snapshot_valid(p_snapshot jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN jsonb_typeof(p_snapshot) <> 'object' THEN false ELSE
        (SELECT count(*) FROM jsonb_object_keys(p_snapshot)) BETWEEN 1 AND 32
        AND NOT EXISTS (
            SELECT 1
            FROM jsonb_each_text(p_snapshot) AS entry(action, effect)
            WHERE action NOT IN (
                'discovery:read', 'discovery:ingest', 'devices:backup', 'devices:verify',
                'devices:config', 'operations:plan', 'operations:preview',
                'operations:approve', 'operations:apply', 'operations:verify',
                'operations:rollback', 'operations:manual_change',
                'operations:auto_repair', 'jobs:execute', 'desired_state:update',
                'monitoring:read', 'health:read', 'drift:detect'
            ) OR effect IS NULL OR effect NOT IN ('allow', 'warn', 'deny')
        )
    END;
$$;

CREATE TABLE protection_policy_templates (
    policy_key text NOT NULL,
    version integer NOT NULL,
    policy_snapshot jsonb NOT NULL,
    is_current boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (policy_key, version),
    CONSTRAINT protection_policy_templates_key_length CHECK (length(trim(policy_key)) BETWEEN 1 AND 120),
    CONSTRAINT protection_policy_templates_version_positive CHECK (version > 0),
    CONSTRAINT protection_policy_templates_snapshot_valid CHECK (protection_policy_snapshot_valid(policy_snapshot))
);

CREATE UNIQUE INDEX protection_policy_templates_one_current_idx
    ON protection_policy_templates (policy_key) WHERE is_current;

CREATE OR REPLACE FUNCTION protection_policy_template_guard()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Protection policy template versions are retained' USING ERRCODE = '23514';
    END IF;
    IF NEW.policy_key <> OLD.policy_key OR NEW.version <> OLD.version
       OR NEW.policy_snapshot <> OLD.policy_snapshot OR NEW.created_at <> OLD.created_at THEN
        RAISE EXCEPTION 'Protection policy template identity and snapshot are immutable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protection_policy_templates_immutable
BEFORE UPDATE OR DELETE ON protection_policy_templates
FOR EACH ROW EXECUTE FUNCTION protection_policy_template_guard();

CREATE OR REPLACE FUNCTION protection_default_policy_snapshot()
RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
    SELECT jsonb_build_object(
        'discovery:read', 'allow',
        'discovery:ingest', 'allow',
        'devices:backup', 'allow',
        'devices:verify', 'deny',
        'devices:config', 'deny',
        'operations:plan', 'deny',
        'operations:preview', 'deny',
        'operations:approve', 'allow',
        'operations:apply', 'deny',
        'operations:verify', 'deny',
        'operations:rollback', 'deny',
        'operations:manual_change', 'deny',
        'operations:auto_repair', 'deny',
        'jobs:execute', 'deny',
        'desired_state:update', 'warn',
        'monitoring:read', 'allow',
        'health:read', 'allow',
        'drift:detect', 'allow'
    );
$$;

INSERT INTO protection_policy_templates (policy_key, version, policy_snapshot, is_current)
VALUES ('protection.default', 1, protection_default_policy_snapshot(), true);

CREATE TABLE protection_requests (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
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
    effective_from timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz,
    status text NOT NULL,
    released_by_principal_id uuid,
    released_at timestamptz,
    release_reason text,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    version bigint NOT NULL DEFAULT 1,
    CONSTRAINT protection_requests_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT protection_requests_owner_unique UNIQUE (tenant_id, protection_owner_id),
    CONSTRAINT protection_requests_resource_fk FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_creator_fk FOREIGN KEY (tenant_id, created_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_releaser_fk FOREIGN KEY (tenant_id, released_by_principal_id)
        REFERENCES principals(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_policy_fk FOREIGN KEY (policy_key, policy_version)
        REFERENCES protection_policy_templates(policy_key, version) ON DELETE RESTRICT,
    CONSTRAINT protection_requests_kind_valid CHECK (protection_kind IN ('human_work', 'maintenance')),
    CONSTRAINT protection_requests_reason_length CHECK (length(trim(reason)) BETWEEN 1 AND 500),
    CONSTRAINT protection_requests_details_length CHECK (details IS NULL OR length(details) <= 4000),
    CONSTRAINT protection_requests_policy_snapshot_valid CHECK (protection_policy_snapshot_valid(policy_snapshot)),
    CONSTRAINT protection_requests_status_valid CHECK (status IN ('pending_activation', 'active', 'released', 'expired', 'revoked')),
    CONSTRAINT protection_requests_release_consistent CHECK (
        (status IN ('pending_activation', 'active') AND released_by_principal_id IS NULL AND released_at IS NULL AND release_reason IS NULL)
        OR (status IN ('released', 'revoked') AND released_by_principal_id IS NOT NULL AND released_at IS NOT NULL AND length(trim(release_reason)) BETWEEN 1 AND 1000)
        OR (status = 'expired' AND released_by_principal_id IS NULL AND released_at IS NOT NULL AND release_reason = 'expired')
    ),
    CONSTRAINT protection_requests_expiry_after_effective CHECK (expires_at IS NULL OR expires_at > effective_from),
    CONSTRAINT protection_requests_version_positive CHECK (version > 0)
);

CREATE INDEX protection_requests_effective_resource_idx
    ON protection_requests (tenant_id, resource_id, effective_from, expires_at)
    WHERE status = 'active';
CREATE INDEX protection_requests_owner_status_idx
    ON protection_requests (tenant_id, protection_owner_id, status, created_at DESC);
CREATE INDEX protection_requests_tenant_created_idx
    ON protection_requests (tenant_id, created_at DESC, id DESC);

CREATE TABLE protection_request_owners (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    protection_request_id uuid NOT NULL,
    owner_kind text NOT NULL,
    work_plan_id uuid,
    maintenance_id uuid,
    manual_protection_source_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT protection_request_owners_tenant_id_id_unique UNIQUE (tenant_id, id),
    CONSTRAINT protection_request_owners_request_unique UNIQUE (tenant_id, protection_request_id),
    CONSTRAINT protection_request_owners_request_fk FOREIGN KEY (tenant_id, protection_request_id)
        REFERENCES protection_requests(tenant_id, id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT protection_request_owners_work_plan_fk FOREIGN KEY (tenant_id, work_plan_id)
        REFERENCES work_plans(tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT protection_request_owners_manual_source_fk FOREIGN KEY (tenant_id, manual_protection_source_id)
        REFERENCES manual_protection_sources(tenant_id, id) ON DELETE RESTRICT,
    -- maintenance_id is a reserved typed slot. Phase 3.2-C adds its parent
    -- table, FK and discriminator branch in one additive migration.
    CONSTRAINT protection_request_owners_kind_xor CHECK (
        (owner_kind = 'work_plan' AND work_plan_id IS NOT NULL AND maintenance_id IS NULL AND manual_protection_source_id IS NULL)
        OR (owner_kind = 'manual' AND work_plan_id IS NULL AND maintenance_id IS NULL AND manual_protection_source_id IS NOT NULL)
    )
);

ALTER TABLE protection_requests
    ADD CONSTRAINT protection_requests_owner_fk FOREIGN KEY (tenant_id, protection_owner_id)
    REFERENCES protection_request_owners(tenant_id, id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE protection_legacy_mappings (
    tenant_id uuid NOT NULL,
    legacy_protection_id uuid NOT NULL,
    protection_request_id uuid NOT NULL,
    protection_owner_id uuid NOT NULL,
    manual_protection_source_id uuid NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, legacy_protection_id),
    CONSTRAINT protection_legacy_mappings_request_unique UNIQUE (tenant_id, protection_request_id),
    CONSTRAINT protection_legacy_mappings_owner_unique UNIQUE (tenant_id, protection_owner_id),
    CONSTRAINT protection_legacy_mappings_legacy_fk FOREIGN KEY (tenant_id, legacy_protection_id)
        REFERENCES resource_protections(tenant_id, id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT protection_legacy_mappings_request_fk FOREIGN KEY (tenant_id, protection_request_id)
        REFERENCES protection_requests(tenant_id, id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT protection_legacy_mappings_owner_fk FOREIGN KEY (tenant_id, protection_owner_id)
        REFERENCES protection_request_owners(tenant_id, id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT protection_legacy_mappings_source_fk FOREIGN KEY (tenant_id, manual_protection_source_id)
        REFERENCES manual_protection_sources(tenant_id, id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED
);

CREATE OR REPLACE FUNCTION protection_legacy_mapping_immutable()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Legacy Protection mappings are immutable and retained' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER protection_legacy_mappings_immutable
BEFORE UPDATE OR DELETE ON protection_legacy_mappings
FOR EACH ROW EXECUTE FUNCTION protection_legacy_mapping_immutable();

CREATE OR REPLACE FUNCTION protection_legacy_mapping_pair_guard()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_owner_id uuid;
    v_source_id uuid;
    v_owner_kind text;
BEGIN
    SELECT r.protection_owner_id, o.manual_protection_source_id, o.owner_kind
      INTO v_owner_id, v_source_id, v_owner_kind
      FROM protection_requests r
      JOIN protection_request_owners o
        ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id
     WHERE r.tenant_id = NEW.tenant_id AND r.id = NEW.protection_request_id;
    IF NOT FOUND OR v_owner_id <> NEW.protection_owner_id
       OR v_owner_kind <> 'manual' OR v_source_id <> NEW.manual_protection_source_id THEN
        RAISE EXCEPTION 'Legacy mapping must reference its exact Manual Request, Owner, and Source' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER protection_legacy_mappings_pair_deferred
AFTER INSERT ON protection_legacy_mappings
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION protection_legacy_mapping_pair_guard();

CREATE OR REPLACE FUNCTION protection_request_pair_guard()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_tenant_id uuid;
    v_request_id uuid;
    v_owner_id uuid;
    v_backref uuid;
BEGIN
    IF TG_TABLE_NAME = 'protection_requests' THEN
        v_tenant_id := COALESCE(NEW.tenant_id, OLD.tenant_id);
        v_request_id := COALESCE(NEW.id, OLD.id);
        SELECT protection_owner_id INTO v_owner_id
          FROM protection_requests WHERE tenant_id = v_tenant_id AND id = v_request_id;
        IF FOUND THEN
            SELECT protection_request_id INTO v_backref
              FROM protection_request_owners WHERE tenant_id = v_tenant_id AND id = v_owner_id;
            IF NOT FOUND OR v_backref <> v_request_id THEN
                RAISE EXCEPTION 'Protection Request % has no reciprocal Owner Registry row', v_request_id USING ERRCODE = '23514';
            END IF;
        ELSIF EXISTS (SELECT 1 FROM protection_request_owners WHERE tenant_id = v_tenant_id AND protection_request_id = v_request_id) THEN
            RAISE EXCEPTION 'Protection Owner Registry row for deleted Request % remains', v_request_id USING ERRCODE = '23514';
        END IF;
    ELSE
        v_tenant_id := COALESCE(NEW.tenant_id, OLD.tenant_id);
        v_request_id := COALESCE(NEW.protection_request_id, OLD.protection_request_id);
        v_owner_id := COALESCE(NEW.id, OLD.id);
        SELECT protection_owner_id INTO v_backref
          FROM protection_requests WHERE tenant_id = v_tenant_id AND id = v_request_id;
        IF FOUND AND v_backref <> v_owner_id THEN
            RAISE EXCEPTION 'Protection Request % points to a different Owner Registry row', v_request_id USING ERRCODE = '23514';
        ELSIF NOT FOUND AND EXISTS (SELECT 1 FROM protection_requests WHERE tenant_id = v_tenant_id AND protection_owner_id = v_owner_id) THEN
            RAISE EXCEPTION 'Protection Owner Registry row % has no reciprocal Request', v_owner_id USING ERRCODE = '23514';
        END IF;
        IF v_backref IS NOT NULL AND EXISTS (
            SELECT 1
              FROM protection_request_owners o
              JOIN protection_requests r ON r.tenant_id = o.tenant_id AND r.id = o.protection_request_id
             WHERE o.tenant_id = v_tenant_id AND o.id = v_owner_id
               AND o.owner_kind = 'work_plan'
               AND NOT EXISTS (
                   SELECT 1 FROM work_plan_resource_targets t
                   WHERE t.tenant_id = r.tenant_id
                     AND t.work_plan_id = o.work_plan_id
                     AND t.resource_id = r.resource_id
               )
        ) THEN
            RAISE EXCEPTION 'WorkPlan Protection Request must target a Resource assigned to its WorkPlan' USING ERRCODE = '23514';
        END IF;
        IF v_backref IS NOT NULL AND EXISTS (
            SELECT 1
              FROM protection_request_owners o
              JOIN protection_requests r ON r.tenant_id = o.tenant_id AND r.id = o.protection_request_id
              JOIN manual_protection_sources s ON s.tenant_id = o.tenant_id AND s.id = o.manual_protection_source_id
             WHERE o.tenant_id = v_tenant_id AND o.id = v_owner_id
               AND o.owner_kind = 'manual' AND s.closed_at IS NOT NULL
               AND r.status IN ('active', 'pending_activation')
        ) THEN
            RAISE EXCEPTION 'An active Manual Request cannot be attached to a closed Manual Source' USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER protection_requests_pair_deferred
AFTER INSERT OR UPDATE OR DELETE ON protection_requests
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION protection_request_pair_guard();
CREATE CONSTRAINT TRIGGER protection_request_owners_pair_deferred
AFTER INSERT OR UPDATE OR DELETE ON protection_request_owners
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION protection_request_pair_guard();

CREATE OR REPLACE FUNCTION protection_request_guard_update()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Protection Requests are retained as history' USING ERRCODE = '23514';
    END IF;
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id OR NEW.resource_id <> OLD.resource_id
       OR NEW.protection_owner_id <> OLD.protection_owner_id OR NEW.protection_kind <> OLD.protection_kind
       OR NEW.policy_key <> OLD.policy_key OR NEW.policy_version <> OLD.policy_version
       OR NEW.policy_snapshot <> OLD.policy_snapshot OR NEW.reason <> OLD.reason
       OR NEW.details IS DISTINCT FROM OLD.details OR NEW.created_by_principal_id <> OLD.created_by_principal_id
       OR NEW.created_at <> OLD.created_at
       OR (NEW.effective_from <> OLD.effective_from AND NOT (
           OLD.status = 'pending_activation' AND NEW.status = 'active'
           AND NEW.effective_from >= OLD.effective_from
       ))
       OR NEW.expires_at IS DISTINCT FROM OLD.expires_at OR NEW.version <> OLD.version + 1 THEN
        RAISE EXCEPTION 'Protection Request identity, policy snapshot and request details are immutable; version must increment by one' USING ERRCODE = '23514';
    END IF;
    IF OLD.status NOT IN ('pending_activation', 'active') OR NOT (
        NEW.status = OLD.status
        OR (OLD.status = 'pending_activation' AND NEW.status IN ('active', 'released', 'expired', 'revoked'))
        OR (OLD.status = 'active' AND NEW.status IN ('released', 'expired', 'revoked'))
    ) THEN
        RAISE EXCEPTION 'Invalid Protection Request lifecycle transition' USING ERRCODE = '23514';
    END IF;
    IF NEW.status = 'active' AND OLD.status = 'pending_activation' THEN
        IF NOT EXISTS (
            SELECT 1 FROM protection_policy_templates t
            WHERE t.policy_key = NEW.policy_key AND t.is_current AND t.version = NEW.policy_version
        ) THEN
            RAISE EXCEPTION 'Protection Request policy template is stale; create a replacement request' USING ERRCODE = '23514';
        END IF;
    END IF;
    IF NEW.status = 'expired' AND (NEW.expires_at IS NULL OR NEW.expires_at > clock_timestamp()) THEN
        RAISE EXCEPTION 'Protection Request may expire only at or after its expiry time' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protection_requests_guard_update
BEFORE UPDATE OR DELETE ON protection_requests
FOR EACH ROW EXECUTE FUNCTION protection_request_guard_update();

CREATE OR REPLACE FUNCTION protection_request_activation_guard()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' AND NEW.status <> 'active' THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' AND NOT (OLD.status = 'pending_activation' AND NEW.status = 'active') THEN
        RETURN NEW;
    END IF;
    PERFORM 1 FROM resources
     WHERE tenant_id = NEW.tenant_id AND id = NEW.resource_id
     FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Protection Request Resource is not present in this Tenant' USING ERRCODE = '23503';
    END IF;
    IF EXISTS (
        SELECT 1 FROM operation_resource_locks
         WHERE tenant_id = NEW.tenant_id AND resource_id = NEW.resource_id
           AND lease_expires_at > clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'An Operation Run currently holds this Resource; Protection cannot be activated until it finishes' USING ERRCODE = '23505';
    END IF;
    IF NEW.expires_at IS NOT NULL AND NEW.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'An already-expired Protection Request cannot become active' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION protection_request_owner_immutable()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Protection Owner Registry rows are immutable and retained' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER protection_request_owners_immutable
BEFORE UPDATE OR DELETE ON protection_request_owners
FOR EACH ROW EXECUTE FUNCTION protection_request_owner_immutable();

CREATE OR REPLACE FUNCTION protection_manual_source_guard()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Manual Protection Sources are retained as history' USING ERRCODE = '23514';
    END IF;
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id
       OR NEW.created_by_principal_id <> OLD.created_by_principal_id
       OR NEW.reason <> OLD.reason OR NEW.created_at <> OLD.created_at THEN
        RAISE EXCEPTION 'Manual Protection Source identity is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.closed_at IS NOT NULL AND (NEW.closed_at IS DISTINCT FROM OLD.closed_at
       OR NEW.closed_by_principal_id IS DISTINCT FROM OLD.closed_by_principal_id
       OR NEW.close_reason IS DISTINCT FROM OLD.close_reason) THEN
        RAISE EXCEPTION 'Manual Protection Source close-out is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.closed_at IS NULL AND NEW.closed_at IS NOT NULL AND EXISTS (
        SELECT 1
          FROM protection_request_owners o
          JOIN protection_requests r ON r.tenant_id = o.tenant_id AND r.protection_owner_id = o.id
         WHERE o.tenant_id = OLD.tenant_id
           AND o.manual_protection_source_id = OLD.id
           AND r.status IN ('active', 'pending_activation')
    ) THEN
        RAISE EXCEPTION 'Manual Source cannot close while an owned Request remains active' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER manual_protection_sources_guard
BEFORE UPDATE OR DELETE ON manual_protection_sources
FOR EACH ROW EXECUTE FUNCTION protection_manual_source_guard();

CREATE OR REPLACE FUNCTION protection_effective_decision(p_tenant_id uuid, p_resource_id uuid, p_action text)
RETURNS text LANGUAGE sql VOLATILE AS $$
    SELECT CASE
        WHEN bool_or(effect = 'deny') THEN 'deny'
        WHEN bool_or(effect = 'warn') THEN 'warn'
        ELSE 'allow'
    END
    FROM (
        SELECT CASE
            WHEN COALESCE(policy_snapshot -> 'actions' ->> p_action, policy_snapshot ->> p_action, 'deny') IN ('allow', 'warn', 'deny')
                THEN COALESCE(policy_snapshot -> 'actions' ->> p_action, policy_snapshot ->> p_action, 'deny')
            ELSE 'deny'
        END AS effect
        FROM protection_requests
        WHERE tenant_id = p_tenant_id AND resource_id = p_resource_id
          AND status = 'active' AND effective_from <= clock_timestamp()
          AND (expires_at IS NULL OR expires_at > clock_timestamp())
    ) AS active_requests
$$;

CREATE OR REPLACE FUNCTION protection_assert_allowed(p_tenant_id uuid, p_resource_id uuid, p_action text)
RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    v_effect text;
BEGIN
    v_effect := protection_effective_decision(p_tenant_id, p_resource_id, p_action);
    IF v_effect = 'deny' THEN
        RAISE EXCEPTION 'Effective Protection denies % for Resource %', p_action, p_resource_id USING ERRCODE = '23514';
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION protection_guard_operation_plan_resource()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM resources WHERE tenant_id = NEW.tenant_id AND id = NEW.resource_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Operation Resource is not present in this Tenant' USING ERRCODE = '23503';
    END IF;
    PERFORM protection_assert_allowed(NEW.tenant_id, NEW.resource_id, 'operations:plan');
    RETURN NEW;
END;
$$;
CREATE TRIGGER operation_plan_resources_protection_guard
BEFORE INSERT OR UPDATE ON operation_plan_resources
FOR EACH ROW EXECUTE FUNCTION protection_guard_operation_plan_resource();

CREATE OR REPLACE FUNCTION protection_guard_preview_steps()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_resource_id uuid;
BEGIN
    FOR v_resource_id IN
        SELECT resource_id FROM operation_plan_resources
        WHERE tenant_id = NEW.tenant_id AND plan_id = NEW.plan_id
        ORDER BY resource_id
    LOOP
        PERFORM 1 FROM resources WHERE tenant_id = NEW.tenant_id AND id = v_resource_id FOR UPDATE;
        PERFORM protection_assert_allowed(NEW.tenant_id, v_resource_id, 'operations:preview');
    END LOOP;
    RETURN NEW;
END;
$$;
CREATE TRIGGER operation_plan_steps_protection_guard
BEFORE INSERT OR UPDATE ON operation_plan_steps
FOR EACH ROW EXECUTE FUNCTION protection_guard_preview_steps();

CREATE OR REPLACE FUNCTION protection_guard_operation_run()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_resource_id uuid;
    v_action text;
BEGIN
    v_action := CASE NEW.phase
        WHEN 'apply' THEN 'operations:apply'
        WHEN 'verify' THEN 'operations:verify'
        WHEN 'rollback' THEN 'operations:rollback'
        ELSE NULL
    END;
    IF v_action IS NULL THEN
        RETURN NEW;
    END IF;
    FOR v_resource_id IN
        SELECT resource_id FROM operation_plan_resources
        WHERE tenant_id = NEW.tenant_id AND plan_id = NEW.plan_id
        ORDER BY resource_id
    LOOP
        PERFORM 1 FROM resources WHERE tenant_id = NEW.tenant_id AND id = v_resource_id FOR UPDATE;
        PERFORM protection_assert_allowed(NEW.tenant_id, v_resource_id, v_action);
    END LOOP;
    RETURN NEW;
END;
$$;
CREATE TRIGGER operation_runs_protection_guard
BEFORE INSERT OR UPDATE OF phase ON operation_runs
FOR EACH ROW EXECUTE FUNCTION protection_guard_operation_run();

CREATE OR REPLACE FUNCTION protection_import_legacy_row()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_owner_id uuid;
    v_source_id uuid;
    v_status text;
    v_released_at timestamptz;
    v_release_reason text;
    v_policy_key text;
    v_policy_version integer;
    v_policy_snapshot jsonb;
BEGIN
    SELECT protection_owner_id, manual_protection_source_id
      INTO v_owner_id, v_source_id
      FROM protection_legacy_mappings
     WHERE tenant_id = NEW.tenant_id AND legacy_protection_id = NEW.id;
    IF NOT FOUND THEN
        v_owner_id := gen_random_uuid();
        v_source_id := gen_random_uuid();
        v_released_at := COALESCE(
            NEW.released_at,
            CASE WHEN NEW.expires_at IS NOT NULL AND NEW.expires_at <= clock_timestamp() THEN NEW.expires_at END
        );
        INSERT INTO protection_legacy_mappings (
            tenant_id, legacy_protection_id, protection_request_id, protection_owner_id, manual_protection_source_id
        ) VALUES (NEW.tenant_id, NEW.id, NEW.id, v_owner_id, v_source_id);
        INSERT INTO manual_protection_sources (
            id, tenant_id, created_by_principal_id, reason, created_at,
            closed_at, closed_by_principal_id, close_reason
        ) VALUES (
            v_source_id, NEW.tenant_id, NEW.started_by_principal_id, NEW.reason, NEW.created_at,
            v_released_at,
            CASE WHEN v_released_at IS NOT NULL AND NEW.released_at IS NOT NULL THEN NEW.released_by_principal_id ELSE NULL END,
            CASE WHEN v_released_at IS NULL THEN NULL
                 WHEN NEW.released_at IS NULL OR NEW.release_kind = 'expired' THEN 'expired'
                 ELSE 'legacy manual release' END
        );
        INSERT INTO protection_request_owners (
            id, tenant_id, protection_request_id, owner_kind, manual_protection_source_id
        ) VALUES (v_owner_id, NEW.tenant_id, NEW.id, 'manual', v_source_id);
        SELECT policy_key, version, policy_snapshot
          INTO v_policy_key, v_policy_version, v_policy_snapshot
          FROM protection_policy_templates WHERE policy_key = 'protection.default' AND is_current;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'No current default Protection policy template is available' USING ERRCODE = '23514';
        END IF;
        v_status := CASE
            WHEN v_released_at IS NULL THEN 'active'
            WHEN NEW.release_kind = 'expired' OR NEW.released_at IS NULL THEN 'expired'
            ELSE 'released'
        END;
        v_release_reason := CASE WHEN v_status = 'expired' THEN 'expired' WHEN v_status = 'released' THEN 'legacy manual release' ELSE NULL END;
        INSERT INTO protection_requests (
            id, tenant_id, resource_id, protection_owner_id, protection_kind,
            policy_key, policy_version, policy_snapshot, reason, details,
            created_by_principal_id, created_at, effective_from, expires_at, status,
            released_by_principal_id, released_at, release_reason, updated_at
        ) VALUES (
            NEW.id, NEW.tenant_id, NEW.resource_id, v_owner_id, NEW.protection_kind,
            v_policy_key, v_policy_version, v_policy_snapshot, NEW.reason, NEW.details,
            NEW.started_by_principal_id, NEW.created_at, NEW.started_at, NEW.expires_at, v_status,
            CASE WHEN v_status = 'released' THEN NEW.released_by_principal_id ELSE NULL END,
            v_released_at, v_release_reason, clock_timestamp()
        );
    ELSE
        IF TG_OP = 'UPDATE' AND NEW.expires_at IS DISTINCT FROM OLD.expires_at AND NEW.released_at IS NULL THEN
            RAISE EXCEPTION 'Legacy Protection expiry is immutable after creation' USING ERRCODE = '23514';
        END IF;
        v_released_at := COALESCE(
            NEW.released_at,
            CASE WHEN NEW.expires_at IS NOT NULL AND NEW.expires_at <= clock_timestamp() THEN NEW.expires_at END
        );
        IF v_released_at IS NOT NULL THEN
            v_status := CASE WHEN NEW.release_kind = 'expired' OR NEW.released_by_principal_id IS NULL THEN 'expired' ELSE 'released' END;
            v_release_reason := CASE WHEN v_status = 'expired' THEN 'expired' ELSE 'legacy manual release' END;
            UPDATE protection_requests
               SET status = v_status,
                   released_by_principal_id = CASE WHEN v_status = 'released' THEN NEW.released_by_principal_id ELSE NULL END,
                   released_at = v_released_at,
                   release_reason = v_release_reason,
                   version = version + 1,
                   updated_at = clock_timestamp()
             WHERE tenant_id = NEW.tenant_id AND id = NEW.id AND status IN ('pending_activation', 'active');
        UPDATE manual_protection_sources s
               SET closed_at = v_released_at,
                   closed_by_principal_id = CASE WHEN v_status = 'released' THEN NEW.released_by_principal_id ELSE NULL END,
                   close_reason = v_release_reason
         WHERE s.tenant_id = NEW.tenant_id AND s.id = v_source_id AND s.closed_at IS NULL
           AND NOT EXISTS (
               SELECT 1 FROM protection_request_owners o
               JOIN protection_requests r ON r.tenant_id = o.tenant_id AND r.protection_owner_id = o.id
               WHERE o.tenant_id = s.tenant_id AND o.manual_protection_source_id = s.id
                 AND r.status IN ('active', 'pending_activation')
           );
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

-- Backfill every legacy row (active and historical) before installing the
-- compatibility ingress triggers. UUIDs are retained as Request IDs.
INSERT INTO protection_legacy_mappings (
    tenant_id, legacy_protection_id, protection_request_id, protection_owner_id, manual_protection_source_id
)
SELECT tenant_id, id, id, gen_random_uuid(), gen_random_uuid()
FROM resource_protections;

INSERT INTO manual_protection_sources (
    id, tenant_id, created_by_principal_id, reason, created_at,
    closed_at, closed_by_principal_id, close_reason
)
SELECT m.manual_protection_source_id, p.tenant_id, p.started_by_principal_id, p.reason, p.created_at,
       COALESCE(p.released_at, CASE WHEN p.expires_at IS NOT NULL AND p.expires_at <= clock_timestamp() THEN p.expires_at END),
       p.released_by_principal_id,
       CASE WHEN p.released_at IS NULL AND (p.expires_at IS NULL OR p.expires_at > clock_timestamp()) THEN NULL
            WHEN p.release_kind = 'expired' OR p.released_at IS NULL THEN 'expired'
            ELSE 'legacy manual release' END
FROM resource_protections p
JOIN protection_legacy_mappings m ON m.tenant_id = p.tenant_id AND m.legacy_protection_id = p.id;

INSERT INTO protection_request_owners (
    id, tenant_id, protection_request_id, owner_kind, manual_protection_source_id, created_at
)
SELECT m.protection_owner_id, p.tenant_id, p.id, 'manual', m.manual_protection_source_id, p.created_at
FROM resource_protections p
JOIN protection_legacy_mappings m ON m.tenant_id = p.tenant_id AND m.legacy_protection_id = p.id;

INSERT INTO protection_requests (
    id, tenant_id, resource_id, protection_owner_id, protection_kind,
    policy_key, policy_version, policy_snapshot, reason, details,
    created_by_principal_id, created_at, effective_from, expires_at, status,
    released_by_principal_id, released_at, release_reason, updated_at
)
SELECT p.id, p.tenant_id, p.resource_id, m.protection_owner_id, p.protection_kind,
       'protection.default', 1, protection_default_policy_snapshot(), p.reason, p.details,
       p.started_by_principal_id, p.created_at, p.started_at, p.expires_at,
       CASE WHEN p.released_at IS NOT NULL AND p.release_kind = 'manual' THEN 'released'
            WHEN p.released_at IS NOT NULL OR (p.expires_at IS NOT NULL AND p.expires_at <= clock_timestamp()) THEN 'expired'
            ELSE 'active' END,
       CASE WHEN p.released_at IS NOT NULL AND p.release_kind = 'manual' THEN p.released_by_principal_id ELSE NULL END,
       COALESCE(p.released_at, CASE WHEN p.expires_at IS NOT NULL AND p.expires_at <= clock_timestamp() THEN p.expires_at END),
       CASE WHEN p.released_at IS NOT NULL AND p.release_kind = 'manual' THEN 'legacy manual release'
            WHEN p.released_at IS NOT NULL OR (p.expires_at IS NOT NULL AND p.expires_at <= clock_timestamp()) THEN 'expired'
            ELSE NULL END,
       p.started_at
FROM resource_protections p
JOIN protection_legacy_mappings m ON m.tenant_id = p.tenant_id AND m.legacy_protection_id = p.id;

-- Do not invoke the Resource-locking active-Request guard during the initial
-- backfill. Migration 0019 has already checked that no live legacy Protection
-- overlaps an Operation lease and holds the Operation write tables locked;
-- installing the guard after backfill avoids reversing Resource/table lock
-- order with a new Apply that was already waiting at its Run insert.
CREATE TRIGGER protection_requests_activation_guard
BEFORE INSERT OR UPDATE OF status ON protection_requests
FOR EACH ROW EXECUTE FUNCTION protection_request_activation_guard();

-- A legacy partial unique index would prevent multiple manual owners on one
-- Resource. The old Core already treats any matching row as protected, so
-- removing this cardinality limit preserves its safety behavior.
DROP INDEX resource_protections_one_active_per_resource_idx;

CREATE TRIGGER resource_protections_import_insert
AFTER INSERT ON resource_protections
FOR EACH ROW EXECUTE FUNCTION protection_import_legacy_row();
CREATE TRIGGER resource_protections_import_legacy_release
AFTER UPDATE OF released_by_principal_id, released_at, release_kind, expires_at ON resource_protections
FOR EACH ROW EXECUTE FUNCTION protection_import_legacy_row();

