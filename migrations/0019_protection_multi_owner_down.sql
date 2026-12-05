-- Roll back only when every new request can be represented by the legacy
-- single-owner table without changing ownership or losing policy semantics.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM protection_requests r
        JOIN protection_request_owners o ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id
        WHERE o.owner_kind <> 'manual'
           OR r.status IN ('pending_activation', 'revoked')
           OR r.policy_key <> 'protection.default'
           OR r.policy_version <> 1
           OR r.policy_snapshot <> protection_default_policy_snapshot()
           OR NOT EXISTS (
               SELECT 1 FROM protection_legacy_mappings m
               WHERE m.tenant_id = r.tenant_id AND m.protection_request_id = r.id
           )
    ) THEN
        RAISE EXCEPTION 'Refusing to roll back Protection Requests: non-manual owners, pending/revoked requests, custom policy snapshots or missing legacy mappings are not representable.' USING ERRCODE = '55000';
    END IF;

    IF EXISTS (
        SELECT 1 FROM protection_requests
        WHERE status = 'active'
        GROUP BY tenant_id, resource_id
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'Refusing to roll back Protection Requests: multiple active owners exist for one Resource.' USING ERRCODE = '55000';
    END IF;
END;
$$;

DROP TRIGGER resource_protections_import_legacy_release ON resource_protections;
DROP TRIGGER resource_protections_import_insert ON resource_protections;

-- Rebuild the legacy projection for manual Requests created after migration.
INSERT INTO resource_protections (
    id, tenant_id, resource_id, protection_kind, reason, details,
    started_by_principal_id, started_at, expires_at,
    released_by_principal_id, released_at, release_kind, created_at
)
SELECT r.id, r.tenant_id, r.resource_id, r.protection_kind, r.reason, r.details,
       r.created_by_principal_id, r.effective_from, r.expires_at,
       CASE WHEN r.status = 'released' THEN r.released_by_principal_id ELSE NULL END,
       CASE WHEN r.status = 'expired' THEN COALESCE(r.released_at, r.expires_at)
            WHEN r.status = 'released' THEN r.released_at ELSE NULL END,
       CASE WHEN r.status = 'expired' THEN 'expired' ELSE 'manual' END,
       r.created_at
FROM protection_requests r
JOIN protection_request_owners o ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id
LEFT JOIN protection_legacy_mappings m ON m.tenant_id = r.tenant_id AND m.protection_request_id = r.id
WHERE m.protection_request_id IS NULL;

UPDATE resource_protections p
   SET released_at = COALESCE(p.released_at, r.expires_at),
       release_kind = 'expired'
  FROM protection_requests r
  JOIN protection_request_owners o ON o.tenant_id = r.tenant_id AND o.id = r.protection_owner_id
 WHERE p.tenant_id = r.tenant_id AND p.id = r.id
   AND r.status = 'expired' AND p.released_at IS NULL;

CREATE UNIQUE INDEX resource_protections_one_active_per_resource_idx
    ON resource_protections (tenant_id, resource_id) WHERE released_at IS NULL;

ALTER TABLE work_plan_events DROP CONSTRAINT work_plan_events_object_kind_valid;
ALTER TABLE work_plan_events ADD CONSTRAINT work_plan_events_object_kind_valid
    CHECK (object_kind IN ('work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence', 'progress'));

DROP TRIGGER operation_runs_protection_guard ON operation_runs;
DROP TRIGGER operation_plan_steps_protection_guard ON operation_plan_steps;
DROP TRIGGER operation_plan_resources_protection_guard ON operation_plan_resources;
DROP TRIGGER protection_requests_activation_guard ON protection_requests;

ALTER TABLE protection_requests DROP CONSTRAINT protection_requests_owner_fk;
ALTER TABLE protection_request_owners DROP CONSTRAINT protection_request_owners_request_fk;

DROP TABLE protection_legacy_mappings;
DROP TABLE protection_requests;
DROP TABLE protection_request_owners;
DROP TABLE manual_protection_sources;
DROP TABLE protection_policy_templates;

DROP FUNCTION protection_import_legacy_row();
DROP FUNCTION protection_legacy_mapping_pair_guard();
DROP FUNCTION protection_legacy_mapping_immutable();
DROP FUNCTION protection_manual_source_guard();
DROP FUNCTION protection_policy_template_guard();
DROP FUNCTION protection_request_owner_immutable();
DROP FUNCTION protection_request_activation_guard();
DROP FUNCTION protection_request_guard_update();
DROP FUNCTION protection_request_pair_guard();
DROP FUNCTION protection_guard_operation_run();
DROP FUNCTION protection_guard_preview_steps();
DROP FUNCTION protection_guard_operation_plan_resource();
DROP FUNCTION protection_assert_allowed(uuid, uuid, text);
DROP FUNCTION protection_effective_decision(uuid, uuid, text);
DROP FUNCTION protection_default_policy_snapshot();
DROP FUNCTION protection_policy_snapshot_valid(jsonb);
