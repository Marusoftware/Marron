-- Phase 3.2-D.2-B: one PostgreSQL-enforced owner per Tenant / Resource.
-- The existing Job and Operations state machines remain independent.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM (
              SELECT tenant_id, resource_id FROM job_resource_locks
              UNION ALL
              SELECT tenant_id, resource_id FROM operation_resource_locks
          ) owners
         GROUP BY tenant_id, resource_id
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'cannot create Resource Execution Ownership: a Resource has conflicting Job and Operation owners'
            USING ERRCODE = '23505';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM operation_resource_locks lock
          JOIN operation_runs run
            ON run.tenant_id = lock.tenant_id AND run.id = lock.run_id
         WHERE run.status <> 'running'
    ) THEN
        RAISE EXCEPTION 'cannot migrate a legacy Operation lock attached to a terminal Run; reconcile the stale lock before upgrading'
            USING ERRCODE = '55000';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM operation_resource_locks lock
         WHERE NOT EXISTS (
             SELECT 1
               FROM operation_plan_resources target
              WHERE target.tenant_id=lock.tenant_id
                AND target.plan_id=lock.plan_id
                AND target.resource_id=lock.resource_id
         )
    ) THEN
        RAISE EXCEPTION 'cannot migrate a legacy Operation lock outside its Plan Resource set; reconcile the inconsistent lock before upgrading'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

-- Operations Run resolution is an explicit Protection action. Extend the
-- immutable snapshot vocabulary while preserving older snapshots that omit
-- the action (their effective value remains deny).
CREATE OR REPLACE FUNCTION protection_policy_snapshot_valid(snapshot jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF jsonb_typeof(snapshot) IS DISTINCT FROM 'object' THEN
        RETURN false;
    END IF;
    RETURN NOT EXISTS (
        SELECT 1 FROM jsonb_each_text(snapshot) AS entry(action, effect)
        WHERE action NOT IN (
            'discovery:read', 'discovery:ingest', 'devices:backup', 'devices:verify',
            'devices:config', 'monitoring:read', 'monitoring:health_check', 'drift:detect',
            'desired_state:update', 'operations:plan', 'operations:preview',
            'operations:approve', 'operations:apply', 'operations:verify',
            'operations:rollback', 'operations:resolve', 'operations:manual_change',
            'operations:auto_repair', 'jobs:execute', 'maintenance:execute',
            'operations:protect'
        ) OR effect NOT IN ('allow', 'warn', 'deny')
    );
END;
$$;

ALTER TABLE job_attempts
    ADD CONSTRAINT job_attempts_resource_generation_unique
        UNIQUE (tenant_id, job_id, attempt_number, generation),
    ADD CONSTRAINT job_attempts_resource_owner_unique
        UNIQUE (tenant_id, job_id, attempt_number, generation, lease_owner);

ALTER TABLE operation_runs
    DROP CONSTRAINT operation_runs_status_valid,
    DROP CONSTRAINT operation_runs_completion_consistent;

ALTER TABLE operation_runs
    ADD COLUMN lease_owner uuid,
    ADD COLUMN lease_generation bigint,
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN external_started_at timestamptz,
    ADD COLUMN execution_origin text NOT NULL DEFAULT 'direct',
    ADD COLUMN job_id uuid,
    ADD COLUMN job_attempt_number smallint,
    ADD COLUMN job_generation bigint;

UPDATE operation_runs run
   SET lease_owner = gen_random_uuid(),
       lease_generation = 1,
       lease_until = (
           SELECT min(lock.lease_expires_at)
             FROM operation_resource_locks lock
            WHERE lock.tenant_id = run.tenant_id AND lock.run_id = run.id
       ),
       external_started_at = run.started_at
 WHERE run.status = 'running';

-- A running Run without a complete Resource lease set, or with any expired
-- legacy lease, is uncertain. Preserve every target as an Indeterminate owner.
UPDATE operation_runs run
   SET status = 'indeterminate',
       lease_owner = NULL,
       lease_until = NULL,
       completed_at = NULL,
       external_started_at = COALESCE(run.external_started_at, run.started_at),
       error = COALESCE(run.error, 'Legacy Operation lease expired or incomplete during ownership migration; reconciliation is required')
 WHERE run.status = 'running'
   AND (
       EXISTS (
           SELECT 1 FROM operation_resource_locks lock
            WHERE lock.tenant_id = run.tenant_id AND lock.run_id = run.id
              AND lock.lease_expires_at <= clock_timestamp()
       )
       OR (SELECT count(*) FROM operation_resource_locks lock
            WHERE lock.tenant_id = run.tenant_id AND lock.run_id = run.id)
          <> (SELECT count(*) FROM operation_plan_resources target
               WHERE target.tenant_id = run.tenant_id AND target.plan_id = run.plan_id)
       OR EXISTS (
           SELECT 1 FROM operation_plan_resources target
            WHERE target.tenant_id = run.tenant_id AND target.plan_id = run.plan_id
              AND NOT EXISTS (
                  SELECT 1 FROM operation_resource_locks lock
                   WHERE lock.tenant_id=target.tenant_id
                     AND lock.run_id=run.id
                     AND lock.resource_id=target.resource_id
              )
       )
   );

ALTER TABLE operation_runs
    ADD CONSTRAINT operation_runs_status_valid
        CHECK (status IN ('running', 'succeeded', 'partial', 'failed', 'indeterminate')),
    ADD CONSTRAINT operation_runs_completion_consistent
        CHECK ((status IN ('running', 'indeterminate')) = (completed_at IS NULL)),
    ADD CONSTRAINT operation_runs_lease_consistent CHECK (
        (status = 'running' AND lease_owner IS NOT NULL AND lease_generation > 0 AND lease_until IS NOT NULL)
        OR (status <> 'running' AND lease_owner IS NULL AND lease_until IS NULL)
    ),
    ADD CONSTRAINT operation_runs_execution_origin_valid
        CHECK (execution_origin IN ('direct', 'job')),
    ADD CONSTRAINT operation_runs_job_binding_consistent CHECK (
        (execution_origin = 'direct' AND job_id IS NULL AND job_attempt_number IS NULL AND job_generation IS NULL)
        OR (execution_origin = 'job' AND job_id IS NOT NULL AND job_attempt_number > 0 AND job_generation > 0)
    ),
    ADD CONSTRAINT operation_runs_job_attempt_fk
        FOREIGN KEY (tenant_id, job_id, job_attempt_number, job_generation)
        REFERENCES job_attempts (tenant_id, job_id, attempt_number, generation) ON DELETE RESTRICT,
    ADD CONSTRAINT operation_runs_tenant_plan_id_unique
        UNIQUE (tenant_id, plan_id, id);

ALTER TABLE maintenance_conflicts
    DROP CONSTRAINT maintenance_conflicts_rule_valid,
    ADD CONSTRAINT maintenance_conflicts_rule_valid CHECK (rule_code IN (
        'resource_workplan_overlap', 'maintenance_window_overlap',
        'assignee_schedule_overlap', 'target_impact_overlap',
        'overdue_confirmation', 'effective_protection', 'operation_lock',
        'resource_execution_owner'
    ));

CREATE TABLE operation_run_resolutions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    run_id uuid NOT NULL,
    actor_principal_id uuid NOT NULL,
    decision text NOT NULL,
    rationale text NOT NULL,
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT operation_run_resolutions_run_fk
        FOREIGN KEY (tenant_id, run_id)
        REFERENCES operation_runs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_run_resolutions_actor_fk
        FOREIGN KEY (tenant_id, actor_principal_id)
        REFERENCES principals (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT operation_run_resolutions_decision_valid
        CHECK (decision IN ('confirmed_succeeded', 'confirmed_failed', 'confirmed_not_applied')),
    CONSTRAINT operation_run_resolutions_rationale_not_empty
        CHECK (length(trim(rationale)) BETWEEN 1 AND 2000),
    CONSTRAINT operation_run_resolutions_evidence_object
        CHECK (jsonb_typeof(evidence) = 'object' AND evidence <> '{}'::jsonb AND pg_column_size(evidence) <= 65536),
    CONSTRAINT operation_run_resolutions_tenant_id_id_unique UNIQUE (tenant_id, id)
);
CREATE INDEX operation_run_resolutions_history_idx
    ON operation_run_resolutions (tenant_id, run_id, created_at DESC, id DESC);

CREATE FUNCTION operation_run_resolutions_reject_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Operation Run resolution history is immutable' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER operation_run_resolutions_append_only
BEFORE UPDATE OR DELETE ON operation_run_resolutions
FOR EACH ROW EXECUTE FUNCTION operation_run_resolutions_reject_mutation();
CREATE TRIGGER operation_run_resolutions_reject_truncate
BEFORE TRUNCATE ON operation_run_resolutions
FOR EACH STATEMENT EXECUTE FUNCTION operation_run_resolutions_reject_mutation();

CREATE FUNCTION operation_run_resolutions_guard_state()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_status text;
BEGIN
    SELECT status INTO current_status
      FROM operation_runs
     WHERE tenant_id=NEW.tenant_id AND id=NEW.run_id
     FOR UPDATE;
    IF current_status IS DISTINCT FROM 'indeterminate' THEN
        RAISE EXCEPTION 'Operation Run resolutions may only be appended while the Run is Indeterminate'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER operation_run_resolutions_guard_state
BEFORE INSERT ON operation_run_resolutions
FOR EACH ROW EXECUTE FUNCTION operation_run_resolutions_guard_state();

CREATE FUNCTION operation_runs_guard_update()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    latest_decision text;
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
       OR NEW.plan_id IS DISTINCT FROM OLD.plan_id
       OR NEW.phase IS DISTINCT FROM OLD.phase
       OR NEW.started_by_principal_id IS DISTINCT FROM OLD.started_by_principal_id
       OR NEW.started_at IS DISTINCT FROM OLD.started_at
       OR NEW.execution_origin IS DISTINCT FROM OLD.execution_origin
       OR NEW.job_id IS DISTINCT FROM OLD.job_id
       OR NEW.job_attempt_number IS DISTINCT FROM OLD.job_attempt_number
       OR NEW.job_generation IS DISTINCT FROM OLD.job_generation THEN
        RAISE EXCEPTION 'Operation Run identity and execution origin are immutable' USING ERRCODE = '23514';
    END IF;

    IF OLD.status='running' AND NEW.status='running'
       AND (NEW.lease_owner IS DISTINCT FROM OLD.lease_owner
            OR NEW.lease_generation IS DISTINCT FROM OLD.lease_generation) THEN
        RAISE EXCEPTION 'a running Operation Run cannot change its fencing identity' USING ERRCODE = '23514';
    END IF;

    IF OLD.status IN ('succeeded', 'partial', 'failed') AND NEW.status IS DISTINCT FROM OLD.status THEN
        RAISE EXCEPTION 'terminal Operation Run state is immutable' USING ERRCODE = '23514';
    END IF;

    IF OLD.status = 'running' AND NEW.status = 'indeterminate'
       AND OLD.external_started_at IS NULL
       AND OLD.lease_until > clock_timestamp() THEN
        RAISE EXCEPTION 'a live Operation Run can become Indeterminate only after its external boundary or lease expiry'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.status = 'indeterminate' AND NEW.status IS DISTINCT FROM OLD.status THEN
        SELECT resolution.decision INTO latest_decision
          FROM operation_run_resolutions resolution
         WHERE resolution.tenant_id = OLD.tenant_id
           AND resolution.run_id = OLD.id
         ORDER BY resolution.created_at DESC, resolution.id DESC
         LIMIT 1;
        IF latest_decision IS NULL
           OR (NEW.status = 'succeeded' AND latest_decision <> 'confirmed_succeeded')
           OR (NEW.status = 'failed' AND latest_decision NOT IN ('confirmed_failed', 'confirmed_not_applied'))
           OR NEW.status NOT IN ('succeeded', 'failed') THEN
            RAISE EXCEPTION 'Indeterminate Operation Run requires a matching immutable human resolution'
                USING ERRCODE = '23514';
        END IF;
    END IF;

    RETURN NEW;
END;
$$;
CREATE TRIGGER operation_runs_guard_update
BEFORE UPDATE ON operation_runs
FOR EACH ROW EXECUTE FUNCTION operation_runs_guard_update();

CREATE TABLE resource_execution_ownership_generations (
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    generation bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, resource_id),
    CONSTRAINT resource_execution_ownership_generations_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE CASCADE,
    CONSTRAINT resource_execution_ownership_generations_positive CHECK (generation > 0)
);

-- Seed every imported owner and every target of a still-running legacy Run.
INSERT INTO resource_execution_ownership_generations (tenant_id,resource_id,generation)
SELECT tenant_id,resource_id,1
  FROM (
      SELECT tenant_id,resource_id FROM job_resource_locks
      UNION
      SELECT tenant_id,resource_id FROM operation_resource_locks
      UNION
      SELECT run.tenant_id,target.resource_id
        FROM operation_runs run
        JOIN operation_plan_resources target
          ON target.tenant_id=run.tenant_id AND target.plan_id=run.plan_id
       WHERE run.status IN ('running','indeterminate')
  ) imported;

CREATE FUNCTION resource_execution_next_generation(p_tenant_id uuid,p_resource_id uuid)
RETURNS bigint LANGUAGE sql VOLATILE AS $$
    INSERT INTO resource_execution_ownership_generations (tenant_id,resource_id,generation,updated_at)
    VALUES (p_tenant_id,p_resource_id,1,clock_timestamp())
    ON CONFLICT (tenant_id,resource_id) DO UPDATE
       SET generation=resource_execution_ownership_generations.generation+1,
           updated_at=clock_timestamp()
    RETURNING generation;
$$;

CREATE TABLE resource_execution_ownerships (
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    owner_kind text NOT NULL,
    job_id uuid,
    job_attempt_number smallint,
    job_generation bigint,
    job_lease_owner uuid,
    operation_plan_id uuid,
    operation_run_id uuid,
    ownership_generation bigint NOT NULL DEFAULT 1,
    state text NOT NULL DEFAULT 'active',
    work_plan_id uuid,
    task_id uuid,
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    heartbeat_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_expires_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, resource_id),
    CONSTRAINT resource_execution_ownerships_resource_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resources (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_generation_fk
        FOREIGN KEY (tenant_id, resource_id)
        REFERENCES resource_execution_ownership_generations (tenant_id, resource_id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_job_fk
        FOREIGN KEY (tenant_id, job_id)
        REFERENCES jobs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_job_attempt_fk
        FOREIGN KEY (tenant_id, job_id, job_attempt_number, job_generation, job_lease_owner)
        REFERENCES job_attempts (tenant_id, job_id, attempt_number, generation, lease_owner) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_operation_plan_fk
        FOREIGN KEY (tenant_id, operation_plan_id)
        REFERENCES operation_plans (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_operation_run_fk
        FOREIGN KEY (tenant_id, operation_run_id)
        REFERENCES operation_runs (tenant_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_operation_run_plan_fk
        FOREIGN KEY (tenant_id, operation_plan_id, operation_run_id)
        REFERENCES operation_runs (tenant_id, plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_task_fk
        FOREIGN KEY (tenant_id, work_plan_id, task_id)
        REFERENCES work_plan_tasks (tenant_id, work_plan_id, id) ON DELETE RESTRICT,
    CONSTRAINT resource_execution_ownerships_owner_valid CHECK (
        (owner_kind = 'job'
            AND job_id IS NOT NULL AND job_attempt_number > 0 AND job_generation > 0
            AND job_lease_owner IS NOT NULL
            AND operation_plan_id IS NULL AND operation_run_id IS NULL)
        OR
        (owner_kind = 'operation'
            AND operation_plan_id IS NOT NULL AND operation_run_id IS NOT NULL
            AND job_id IS NULL AND job_attempt_number IS NULL AND job_generation IS NULL
            AND job_lease_owner IS NULL)
    ),
    CONSTRAINT resource_execution_ownerships_state_valid
        CHECK (state IN ('active', 'indeterminate')),
    CONSTRAINT resource_execution_ownerships_active_lease_valid
        CHECK (state <> 'active' OR lease_expires_at > acquired_at),
    CONSTRAINT resource_execution_ownerships_generation_positive
        CHECK (ownership_generation > 0),
    CONSTRAINT resource_execution_ownerships_task_binding CHECK (
        (work_plan_id IS NULL AND task_id IS NULL)
        OR (work_plan_id IS NOT NULL AND task_id IS NOT NULL)
    ),
    CONSTRAINT resource_execution_ownerships_indeterminate_fenced CHECK (
        state <> 'indeterminate' OR lease_expires_at = 'infinity'::timestamptz
    )
);
CREATE INDEX resource_execution_ownerships_job_idx
    ON resource_execution_ownerships (tenant_id, job_id, job_generation)
    WHERE owner_kind = 'job';
CREATE INDEX resource_execution_ownerships_operation_idx
    ON resource_execution_ownerships (tenant_id, operation_run_id)
    WHERE owner_kind = 'operation';
CREATE INDEX resource_execution_ownerships_expiry_idx
    ON resource_execution_ownerships (lease_expires_at)
    WHERE state = 'active';

-- The persisted counter is the authority for the per-Resource fencing token.
-- Every insert / update must carry its current value. Reassigning an existing
-- row requires a strictly newer token, so a delayed writer cannot restore an
-- older owner generation after a handoff.
CREATE FUNCTION resource_execution_ownerships_guard_generation()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_generation bigint;
    owner_identity_changed boolean := false;
BEGIN
    SELECT generation INTO current_generation
      FROM resource_execution_ownership_generations
     WHERE tenant_id=NEW.tenant_id AND resource_id=NEW.resource_id
     FOR UPDATE;

    IF current_generation IS NULL THEN
        RAISE EXCEPTION 'stale Resource ownership generation'
            USING ERRCODE = '40001';
    END IF;

    IF TG_OP = 'UPDATE' THEN
        owner_identity_changed :=
            OLD.owner_kind IS DISTINCT FROM NEW.owner_kind
            OR OLD.job_id IS DISTINCT FROM NEW.job_id
            OR OLD.job_attempt_number IS DISTINCT FROM NEW.job_attempt_number
            OR OLD.job_generation IS DISTINCT FROM NEW.job_generation
            OR OLD.job_lease_owner IS DISTINCT FROM NEW.job_lease_owner
            OR OLD.operation_plan_id IS DISTINCT FROM NEW.operation_plan_id
            OR OLD.operation_run_id IS DISTINCT FROM NEW.operation_run_id;

        IF NEW.ownership_generation < OLD.ownership_generation
           OR (owner_identity_changed
               AND NEW.ownership_generation <= OLD.ownership_generation)
           OR (NEW.ownership_generation > OLD.ownership_generation
               AND NEW.ownership_generation <> current_generation) THEN
            RAISE EXCEPTION 'Resource ownership reassignment requires a newer fencing generation'
                USING ERRCODE = '40001';
        END IF;
    ELSIF NEW.ownership_generation IS DISTINCT FROM current_generation THEN
        RAISE EXCEPTION 'new Resource owner must use the current fencing generation'
            USING ERRCODE = '40001';
    END IF;

    RETURN NEW;
END;
$$;
CREATE TRIGGER resource_execution_ownerships_generation_guard
BEFORE INSERT OR UPDATE ON resource_execution_ownerships
FOR EACH ROW EXECUTE FUNCTION resource_execution_ownerships_guard_generation();

-- Migrate all Job owners, including expired and Indeterminate leases. An
-- expired owner remains present until the normal fenced recovery path handles it.
INSERT INTO resource_execution_ownerships (
    tenant_id, resource_id, owner_kind,
    job_id, job_attempt_number, job_generation, job_lease_owner,
    ownership_generation, state, work_plan_id, task_id,
    acquired_at, heartbeat_at, lease_expires_at
)
SELECT lock.tenant_id, lock.resource_id, 'job',
       lock.job_id, lock.attempt_number, lock.generation, lock.lease_owner,
       1,
       CASE WHEN job.status = 'indeterminate' OR attempt.status = 'indeterminate'
            THEN 'indeterminate' ELSE 'active' END,
       link.work_plan_id, link.task_id,
       lock.acquired_at, lock.acquired_at,
       CASE WHEN job.status = 'indeterminate' OR attempt.status = 'indeterminate'
            THEN 'infinity'::timestamptz ELSE lock.lease_expires_at END
  FROM job_resource_locks lock
  JOIN jobs job ON job.tenant_id = lock.tenant_id AND job.id = lock.job_id
  JOIN job_attempts attempt ON attempt.tenant_id = lock.tenant_id
       AND attempt.job_id = lock.job_id AND attempt.attempt_number = lock.attempt_number
       AND attempt.generation = lock.generation
  LEFT JOIN work_plan_task_jobs link ON link.tenant_id = lock.tenant_id AND link.job_id = lock.job_id;

-- Migrate every target of every still-running Run. Complete, unexpired legacy
-- lock sets remain active. Expired or incomplete sets become Indeterminate.
INSERT INTO resource_execution_ownerships (
    tenant_id, resource_id, owner_kind,
    operation_plan_id, operation_run_id,
    ownership_generation, state,
    acquired_at, heartbeat_at, lease_expires_at
)
SELECT run.tenant_id, target.resource_id, 'operation',
       run.plan_id, run.id,
       1,
       CASE WHEN run.status = 'indeterminate' THEN 'indeterminate' ELSE 'active' END,
       COALESCE(lock.acquired_at, run.started_at),
       COALESCE(lock.acquired_at, run.started_at),
       CASE WHEN run.status = 'indeterminate' THEN 'infinity'::timestamptz
            ELSE lock.lease_expires_at END
  FROM operation_runs run
  JOIN operation_plan_resources target
    ON target.tenant_id = run.tenant_id AND target.plan_id = run.plan_id
  LEFT JOIN operation_resource_locks lock
    ON lock.tenant_id = run.tenant_id AND lock.run_id = run.id
   AND lock.resource_id = target.resource_id
 WHERE run.status IN ('running', 'indeterminate');

DROP TABLE job_resource_locks;
DROP TABLE operation_resource_locks;

-- Compatibility views keep existing read-only diagnostics and integrations
-- working while ensuring the Registry is the only writable ownership store.
CREATE VIEW job_resource_locks AS
SELECT tenant_id, resource_id, job_id,
       job_attempt_number AS attempt_number,
       job_generation AS generation,
       job_lease_owner AS lease_owner,
       lease_expires_at,
       acquired_at
  FROM resource_execution_ownerships
 WHERE owner_kind = 'job';

CREATE VIEW operation_resource_locks AS
SELECT tenant_id, resource_id, operation_plan_id AS plan_id,
       operation_run_id AS run_id, acquired_at, lease_expires_at
  FROM resource_execution_ownerships
 WHERE owner_kind = 'operation';

CREATE FUNCTION resource_execution_legacy_view_reject_write()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'legacy Resource lock views are read-only; update resource_execution_ownerships through the Core service'
        USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER job_resource_locks_read_only
INSTEAD OF INSERT OR UPDATE OR DELETE ON job_resource_locks
FOR EACH ROW EXECUTE FUNCTION resource_execution_legacy_view_reject_write();
CREATE TRIGGER operation_resource_locks_read_only
INSTEAD OF INSERT OR UPDATE OR DELETE ON operation_resource_locks
FOR EACH ROW EXECUTE FUNCTION resource_execution_legacy_view_reject_write();

-- There must be no implicit upgrade path which reclaims an expired owner.
-- New Operation Run leases are acquired only by the updated Core service.
