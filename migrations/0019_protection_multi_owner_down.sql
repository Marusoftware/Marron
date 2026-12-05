-- A lossy rollback is an explicit error. Never merge owners or release Requests.
DO $$
DECLARE
    v_default_snapshot jsonb := '{"discovery:read":"allow","discovery:ingest":"allow","devices:backup":"allow","devices:verify":"allow","devices:config":"deny","monitoring:read":"allow","monitoring:health_check":"allow","drift:detect":"allow","desired_state:update":"warn","operations:plan":"deny","operations:preview":"deny","operations:approve":"allow","operations:apply":"deny","operations:verify":"deny","operations:rollback":"deny","operations:manual_change":"deny","operations:auto_repair":"deny","jobs:execute":"deny","operations:protect":"allow"}'::jsonb;
BEGIN
    IF EXISTS (
        SELECT 1 FROM protection_requests r
        LEFT JOIN legacy_protection_request_mappings m
          ON m.tenant_id = r.tenant_id AND m.protection_request_id = r.id
        WHERE m.protection_request_id IS NULL
    ) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: one or more Requests have no legacy mapping'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM protection_request_owners
        WHERE owner_kind <> 'manual' OR manual_protection_source_id IS NULL
    ) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: WorkPlan or Maintenance owned Requests cannot be represented in the legacy schema'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM protection_requests
        WHERE status IN ('pending_activation', 'revoked')
           OR policy_key <> 'protection.default'
           OR policy_version <> 1
           OR policy_snapshot <> v_default_snapshot
           OR effective_from > clock_timestamp()
           OR (release_reason IS NOT NULL AND release_reason NOT IN (
                'released through legacy Protection API',
                'expired by legacy expiry'
           ))
    ) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: pending, revoked, future-effective, or non-default policy state would be lost'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM manual_protection_sources s
        LEFT JOIN protection_request_owners o
          ON o.tenant_id = s.tenant_id AND o.manual_protection_source_id = s.id
        GROUP BY s.tenant_id, s.id
        HAVING count(o.id) <> 1
    ) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: grouped Manual Source ownership cannot be represented by the legacy schema'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT 1 FROM manual_protection_sources s
        JOIN protection_request_owners o
          ON o.tenant_id=s.tenant_id AND o.manual_protection_source_id=s.id
        JOIN protection_requests r
          ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id
        WHERE s.created_by_principal_id <> r.created_by_principal_id
           OR s.reason <> r.reason
           OR s.created_at IS DISTINCT FROM r.created_at
           OR s.close_reason IS DISTINCT FROM r.release_reason
           OR s.closed_by_principal_id IS DISTINCT FROM r.released_by_principal_id
           OR s.closed_at IS DISTINCT FROM r.released_at
           OR (s.legacy_protection_id IS NOT NULL AND s.legacy_protection_id IS DISTINCT FROM (
                SELECT m.legacy_protection_id FROM legacy_protection_request_mappings m
                WHERE m.tenant_id=r.tenant_id AND m.protection_request_id=r.id
           ))
    ) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: Manual Source history differs from the legacy Request projection'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT 1 FROM maintenance_owner_roots) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: Maintenance owner identity rows cannot be represented in the legacy schema'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT tenant_id, resource_id
        FROM protection_requests
        WHERE status = 'active' AND effective_from <= clock_timestamp()
          AND (expires_at IS NULL OR expires_at > clock_timestamp())
        GROUP BY tenant_id, resource_id
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'Refusing Protection rollback: multiple effective Requests exist for one Resource'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

-- Restore the old projection in one controlled migration transaction. Existing
-- legacy rows may be stale after the authority switch; the Request is canonical.
ALTER TABLE resource_protections DISABLE TRIGGER resource_protections_compatibility_guard;
ALTER TABLE resource_protections DISABLE TRIGGER resource_protections_request_shadow;
INSERT INTO resource_protections
    (id, tenant_id, resource_id, protection_kind, reason, details,
     started_by_principal_id, started_at, expires_at,
     released_by_principal_id, released_at, release_kind, created_at)
SELECT m.legacy_protection_id, r.tenant_id, r.resource_id, r.protection_kind, r.reason, r.details,
       r.created_by_principal_id, r.effective_from, r.expires_at,
       CASE WHEN r.status = 'released' THEN r.released_by_principal_id ELSE NULL END,
       CASE WHEN r.status = 'released' THEN r.released_at
            WHEN r.status = 'expired' THEN COALESCE(r.released_at, r.expires_at, clock_timestamp())
            WHEN r.status = 'active' AND r.expires_at <= clock_timestamp() THEN r.expires_at
            ELSE NULL END,
       CASE WHEN r.status = 'expired'
                  OR (r.status = 'active' AND r.expires_at <= clock_timestamp())
            THEN 'expired' ELSE 'manual' END,
       r.created_at
FROM protection_requests r
JOIN legacy_protection_request_mappings m
  ON m.tenant_id = r.tenant_id AND m.protection_request_id = r.id
ON CONFLICT (id) DO UPDATE SET
    resource_id = EXCLUDED.resource_id,
    protection_kind = EXCLUDED.protection_kind,
    reason = EXCLUDED.reason,
    details = EXCLUDED.details,
    started_by_principal_id = EXCLUDED.started_by_principal_id,
    started_at = EXCLUDED.started_at,
    expires_at = EXCLUDED.expires_at,
    released_by_principal_id = EXCLUDED.released_by_principal_id,
    released_at = EXCLUDED.released_at,
    release_kind = EXCLUDED.release_kind,
    created_at = EXCLUDED.created_at;

ALTER TABLE work_plan_events DROP CONSTRAINT work_plan_events_object_kind_valid;
ALTER TABLE work_plan_events ADD CONSTRAINT work_plan_events_object_kind_valid
    CHECK (object_kind IN ('work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence', 'progress'));

DROP TRIGGER protection_migration_control_switch_guard ON protection_migration_control;
DROP TRIGGER operation_runs_protection_compatibility ON operation_runs;
DROP TRIGGER resource_protections_request_shadow ON resource_protections;
DROP TRIGGER resource_protections_compatibility_guard ON resource_protections;
DROP TRIGGER protection_request_owners_manual_source_check ON protection_request_owners;
DROP TRIGGER manual_protection_sources_owner_check ON manual_protection_sources;
DROP TRIGGER manual_protection_sources_update_guard ON manual_protection_sources;
DROP TRIGGER protection_request_close_outs_append_only ON protection_request_close_outs;
DROP TRIGGER protection_request_owners_immutable ON protection_request_owners;
DROP TRIGGER protection_requests_update_guard ON protection_requests;
DROP TRIGGER protection_request_owners_pair_check ON protection_request_owners;
DROP TRIGGER protection_requests_pair_check ON protection_requests;

ALTER TABLE protection_requests DROP CONSTRAINT protection_requests_snapshot_vocabulary;

DROP FUNCTION protection_guard_authority_switch();
DROP FUNCTION protection_guard_operation_run_insert();
DROP FUNCTION protection_sync_legacy_row();
DROP FUNCTION protection_guard_legacy_write();
DROP FUNCTION protection_validate_manual_source_owner();
DROP FUNCTION protection_guard_manual_source_update();
DROP FUNCTION protection_guard_history_mutation();
DROP FUNCTION protection_reject_owner_mutation();
DROP FUNCTION protection_guard_request_update();
DROP FUNCTION protection_validate_owner_request_pair();
DROP FUNCTION protection_policy_snapshot_valid(jsonb);

DROP TABLE protection_request_close_outs;
DROP TABLE legacy_protection_request_mappings;
ALTER TABLE protection_requests DROP CONSTRAINT protection_requests_owner_fk;
ALTER TABLE protection_request_owners DROP CONSTRAINT protection_request_owners_request_fk;
DROP TABLE protection_requests;
DROP TABLE protection_request_owners;
DROP TABLE manual_protection_sources;
DROP TABLE maintenance_owner_roots;
DROP TABLE protection_migration_control;
