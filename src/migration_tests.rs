//! Registry-level tests for the migration sequence.
//!
//! Include this module from the crate's test configuration to run these checks.

#[cfg(test)]
mod tests {
    use sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection, Statement,
        TransactionTrait,
    };
    use sea_orm_migration::MigratorTrait;
    use uuid::Uuid;

    use crate::migration::Migrator;

    async fn rollback_from(db: &DatabaseConnection, migration_name: &str) {
        let applied = Migrator::get_applied_migrations(db)
            .await
            .expect("read applied migration list");
        let steps = applied
            .iter()
            .filter(|migration| migration.name() >= migration_name)
            .count();
        assert!(steps > 0, "target migration {migration_name} is applied");
        Migrator::down(db, Some(steps as u32))
            .await
            .unwrap_or_else(|error| panic!("rollback from {migration_name}: {error}"));
    }

    #[test]
    fn migration_registry_has_expected_names_in_order() {
        let migrations = Migrator::migrations();
        let names: Vec<&str> = migrations
            .iter()
            .map(|migration| migration.name())
            .collect();

        assert_eq!(
            names,
            [
                "m20261201_000001_create_core",
                "m20261201_000002_create_relations",
                "m20261201_000003_create_maps",
                "m20261201_000004_create_security",
                "m20261201_000005_create_discovery_jam",
                "m20261201_000006_phase1_user_audit_hardening",
                "m20261202_000007_create_network_model",
                "m20261202_000008_create_ipam",
                "m20261202_000009_device_adapters_discovery",
                "m20261202_000010_create_operations",
                "m20261202_000011_create_map_groups",
                "m20261202_000012_phase2_review_fixes",
                "m20261202_000013_phase2_hardening",
                "m20261203_000014_phase2_p1",
                "m20261203_000015_physical_port_faces",
                "m20261204_000016_jobs_worker_outbox",
                "m20261204_000017_jobs_retry_safety_indeterminate",
                "m20261204_000018_phase3_workplans",
                "m20261206_000019_protection_multi_owner",
                "m20261206_000020_phase3_maintenance",
                "m20261206_000021_workplan_job_integration",
                "m20261207_000022_resource_execution_ownership",
                "m20261207_000023_job_operations_handoff",
                "m20261213_000024_operation_device_commands",
                "m20261221_000025_phase3_3_a_reconciliation",
                "m20261222_000026_phase3_3_b_request_intake_worker",
                "m20261222_000027_phase3_3_c_typed_mtu_plan",
                "m20261223_000028_phase3_3_d_preview_approval",
                "m20261224_000029_phase3_3_e_workplan_job_mtu_integration",
                "m20261224_000030_phase3_3_e_post_apply_recovery",
            ]
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_2_d2b_resource_execution_registry_up_down_up_and_fencing() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let base_db = Database::connect(database_url.clone())
            .await
            .expect("connect Resource Execution migration integration database");
        let schema = format!("resource_execution_{}", Uuid::new_v4().simple());
        base_db
            .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("create isolated Resource Execution migration schema");

        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(1)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect isolated Resource Execution migration schema");
        db.execute_unprepared(&format!("SET search_path TO {schema}, public"))
            .await
            .expect("select isolated Resource Execution migration schema");

        Migrator::up(&db, None)
            .await
            .expect("apply all migrations including Resource Execution Ownership");
        for relation in [
            "resource_execution_ownerships",
            "resource_execution_ownership_generations",
            "operation_run_resolutions",
        ] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM pg_class WHERE oid=to_regclass('{relation}')"),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect {relation}: {error}"))
                .is_some();
            assert!(exists, "Resource Execution Up must create {relation}");
        }
        for view in ["job_resource_locks", "operation_resource_locks"] {
            let kind: Option<String> = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!(
                        "SELECT relkind::text AS kind FROM pg_class WHERE oid=to_regclass('{view}')"
                    ),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect compatibility view {view}: {error}"))
                .map(|row| row.try_get_by("kind").expect("read compatibility relkind"));
            assert_eq!(
                kind.as_deref(),
                Some("v"),
                "{view} must be a compatibility view"
            );
        }

        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Resource Execution migration fixture')",
            vec![tenant_id.into(), format!("execution-{}", tenant_id.simple()).into()],
        ))
        .await
        .expect("create Resource Execution test Tenant");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','execution-generation-fixture')",
            vec![resource_id.into(), tenant_id.into()],
        ))
        .await
        .expect("create Resource Execution test Resource");
        let other_tenant_id = Uuid::new_v4();
        let other_resource_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Resource Execution other Tenant fixture')",
            vec![other_tenant_id.into(), format!("execution-other-{}", other_tenant_id.simple()).into()],
        ))
        .await
        .expect("create second Tenant for ownership isolation check");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','execution-other-tenant-fixture')",
            vec![other_resource_id.into(), other_tenant_id.into()],
        ))
        .await
        .expect("create second Tenant Resource for ownership isolation check");
        let principal_id = Uuid::new_v4();
        let work_plan_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
            vec![principal_id.into(), tenant_id.into()],
        ))
        .await
        .expect("create immutable WorkPlan Job requester fixture");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO work_plans (id,tenant_id,title,status,created_by_principal_id) VALUES ($1,$2,'Resource owner fixture','in_progress',$3)",
            vec![work_plan_id.into(), tenant_id.into(), principal_id.into()],
        ))
        .await
        .expect("create WorkPlan owner fixture");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO work_plan_tasks (id,tenant_id,work_plan_id,task_type,task_kind,title,ordinal,status) VALUES ($1,$2,$3,'automated','general','Resource owner fixture',1,'running')",
            vec![task_id.into(), tenant_id.into(), work_plan_id.into()],
        ))
        .await
        .expect("create WorkPlan Task owner fixture");

        let first: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT resource_execution_next_generation($1,$2) AS generation",
                vec![tenant_id.into(), resource_id.into()],
            ))
            .await
            .expect("allocate first Resource ownership generation")
            .expect("first generation result")
            .try_get_by("generation")
            .expect("read first Resource generation");
        let second: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT resource_execution_next_generation($1,$2) AS generation",
                vec![tenant_id.into(), resource_id.into()],
            ))
            .await
            .expect("allocate second Resource ownership generation")
            .expect("second generation result")
            .try_get_by("generation")
            .expect("read second Resource generation");
        assert_eq!(
            (first, second),
            (1, 2),
            "Resource fencing generations must increase monotonically"
        );

        let job_ids = [Uuid::new_v4(), Uuid::new_v4()];
        let attempt_ids = [Uuid::new_v4(), Uuid::new_v4()];
        let lease_owners = [Uuid::new_v4(), Uuid::new_v4()];
        for index in 0..2 {
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO jobs (id,tenant_id,kind,payload) VALUES ($1,$2,'resource.execution.test','{}'::jsonb)",
                vec![job_ids[index].into(), tenant_id.into()],
            ))
            .await
            .expect("create Job owner fixture");
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO job_attempts (id,tenant_id,job_id,attempt_number,lease_owner,generation,retry_safety) VALUES ($1,$2,$3,1,$4,1,'non_replayable')",
                vec![attempt_ids[index].into(),tenant_id.into(),job_ids[index].into(),lease_owners[index].into()],
            ))
            .await
            .expect("create Job Attempt owner fixture");
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO work_plan_task_jobs (tenant_id,work_plan_id,task_id,job_id,execution_number,requested_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6)",
                vec![tenant_id.into(), work_plan_id.into(), task_id.into(), job_ids[index].into(), ((index + 1) as i32).into(), principal_id.into()],
            ))
            .await
            .expect("create immutable Job-to-WorkPlan Task link fixture");
        }
        let first_owner = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO resource_execution_ownerships (tenant_id,resource_id,owner_kind,job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,work_plan_id,task_id,acquired_at,heartbeat_at,lease_expires_at) \
                 VALUES ($1,$2,'job',$3,1,1,$4,resource_execution_next_generation($1,$2),'active',(SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$3),(SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$3),clock_timestamp(),clock_timestamp(),'infinity'::timestamptz)",
                vec![tenant_id.into(),resource_id.into(),job_ids[0].into(),lease_owners[0].into()],
            ))
            .await
            .expect("acquire the Resource for the first Job");
        assert_eq!(first_owner.rows_affected(), 1);
        let cross_tenant_owner = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO resource_execution_ownerships (tenant_id,resource_id,owner_kind,job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,work_plan_id,task_id,acquired_at,heartbeat_at,lease_expires_at) \
                 VALUES ($1,$2,'job',$3,1,1,$4,1,'active',(SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$3),(SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$3),clock_timestamp(),clock_timestamp(),'infinity'::timestamptz)",
                vec![tenant_id.into(), other_resource_id.into(), job_ids[0].into(), lease_owners[0].into()],
            ))
            .await;
        assert!(
            cross_tenant_owner.is_err(),
            "a Job from one Tenant must not acquire a Resource owned by another Tenant"
        );
        let competing_owner = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO resource_execution_ownerships (tenant_id,resource_id,owner_kind,job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,work_plan_id,task_id,acquired_at,heartbeat_at,lease_expires_at) \
                 VALUES ($1,$2,'job',$3,1,1,$4,resource_execution_next_generation($1,$2),'active',(SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$3),(SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$3),clock_timestamp(),clock_timestamp(),'infinity'::timestamptz) ON CONFLICT (tenant_id,resource_id) DO NOTHING",
                vec![tenant_id.into(),resource_id.into(),job_ids[1].into(),lease_owners[1].into()],
            ))
            .await
            .expect("a competing Job must not replace the current Resource owner");
        assert_eq!(
            competing_owner.rows_affected(),
            0,
            "the Resource primary key must reject a second owner"
        );
        let stale_generation_update = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_execution_ownerships SET ownership_generation=1 WHERE tenant_id=$1 AND resource_id=$2",
                vec![tenant_id.into(), resource_id.into()],
            ))
            .await;
        assert!(
            stale_generation_update.is_err(),
            "the database must reject a write carrying a stale ownership generation"
        );
        let legacy_view_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM job_resource_locks WHERE tenant_id=$1 AND resource_id=$2",
                vec![tenant_id.into(),resource_id.into()],
            ))
            .await
            .expect("read the legacy Job lock compatibility view")
            .expect("legacy Job lock view count")
            .try_get_by("count")
            .expect("read legacy Job lock count");
        assert_eq!(
            legacy_view_count, 1,
            "the old lock view must project the canonical owner"
        );

        rollback_from(&db, "m20261207_000023_job_operations_handoff").await;
        let handoff_guard_removed = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_trigger trigger_row JOIN pg_class relation ON relation.oid=trigger_row.tgrelid JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace WHERE namespace.nspname=current_schema() AND relation.relname='resource_execution_ownerships' AND trigger_row.tgname='resource_execution_ownerships_job_handoff_guard' AND NOT trigger_row.tgisinternal".to_owned(),
            ))
            .await
            .expect("inspect handoff trigger after empty Migration 0023 Down")
            .is_some();
        assert!(
            !handoff_guard_removed,
            "empty Migration 0023 Down must remove its handoff guard"
        );

        let down_with_generation_history = Migrator::down(&db, Some(1)).await;
        assert!(
            down_with_generation_history.is_err(),
            "Down must refuse to erase a Resource fencing generation history"
        );
        let registry_remains = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='resource_execution_ownerships'"
                    .to_owned(),
            ))
            .await
            .expect("verify rejected Down preserved Registry")
            .is_some();
        assert!(
            registry_remains,
            "a refused Down must preserve the Registry schema"
        );

        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("release isolated Registry owner before empty Down");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM resource_execution_ownership_generations WHERE tenant_id=$1 AND resource_id=$2",
            vec![tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("remove isolated generation fixture before empty Down");
        rollback_from(&db, "m20261207_000022_resource_execution_ownership").await;
        for table in ["job_resource_locks", "operation_resource_locks"] {
            let kind: Option<String> = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT relkind::text AS kind FROM pg_class WHERE oid=to_regclass('{table}')"),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect restored legacy table {table}: {error}"))
                .map(|row| row.try_get_by("kind").expect("read legacy relkind"));
            assert_eq!(
                kind.as_deref(),
                Some("r"),
                "Down must restore {table} as a table"
            );
        }
        let registry_after_down = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='resource_execution_ownerships'"
                    .to_owned(),
            ))
            .await
            .expect("inspect Registry after Down")
            .is_some();
        assert!(!registry_after_down, "Down must remove the Registry table");

        Migrator::up(&db, None)
            .await
            .expect("re-apply Resource Execution Ownership after empty Down");
        let registry_after_reapply = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='resource_execution_ownerships'"
                    .to_owned(),
            ))
            .await
            .expect("inspect Registry after re-Up")
            .is_some();
        assert!(
            registry_after_reapply,
            "Resource Execution Up must be repeatable after empty Down"
        );

        db.close()
            .await
            .expect("close isolated Resource Execution migration connection");
        base_db
            .execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE"))
            .await
            .expect("remove isolated Resource Execution migration schema");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_maintenance_migration_up_down_up_is_safe() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect Maintenance migration integration PostgreSQL database");

        Migrator::up(&db, None)
            .await
            .expect("apply all migrations including Maintenance");
        for table in [
            "maintenances",
            "maintenance_participants",
            "maintenance_schedule_changes",
            "maintenance_handovers",
            "maintenance_handover_events",
            "maintenance_events",
            "maintenance_conflicts",
        ] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect {table} after Maintenance Up: {error}"))
                .is_some();
            assert!(exists, "Maintenance Up must create {table}");
        }
        for table in ["work_plan_task_jobs", "job_resource_locks"] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect {table} after WorkPlan Job Up: {error}"))
                .is_some();
            assert!(exists, "WorkPlan Job Up must create {table}");
        }

        let owner_index = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_indexes WHERE schemaname=current_schema() AND indexname='protection_request_owners_one_maintenance_request_idx'".to_owned(),
            ))
            .await
            .expect("inspect Maintenance Protection owner index")
            .is_some();
        assert!(
            owner_index,
            "Maintenance must enforce one owned Request per Resource-scoped Maintenance"
        );

        rollback_from(&db, "m20261206_000020_phase3_maintenance").await;
        let after_down = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='maintenances'".to_owned(),
            ))
            .await
            .expect("inspect Maintenance table after Down")
            .is_some();
        assert!(!after_down, "Maintenance Down must remove its tables");
        for table in ["work_plan_task_jobs", "job_resource_locks"] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect {table} after WorkPlan Job Down: {error}"))
                .is_some();
            assert!(!exists, "WorkPlan Job Down must remove {table}");
        }

        Migrator::up(&db, None)
            .await
            .expect("re-apply Maintenance after an empty rollback");
        let after_reapply = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='maintenances'".to_owned(),
            ))
            .await
            .expect("inspect Maintenance table after second Up")
            .is_some();
        assert!(
            after_reapply,
            "Maintenance Up must be repeatable after an empty Down"
        );
        for table in ["work_plan_task_jobs", "job_resource_locks"] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .unwrap_or_else(|error| panic!("inspect {table} after WorkPlan Job re-Up: {error}"))
                .is_some();
            assert!(exists, "WorkPlan Job re-Up must recreate {table}");
        }
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_jobs_outbox_migration_up_down_is_reversible() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect Phase 3 migration integration PostgreSQL database");

        Migrator::up(&db, None)
            .await
            .expect("apply all migrations including Phase 3 Jobs foundation");
        for table in [
            "jobs",
            "job_attempts",
            "event_outbox",
            "job_resolutions",
            "event_consumer_receipts",
        ] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .expect("inspect Phase 3 table after Up")
                .is_some();
            assert!(exists, "Up must create {table}");
        }
        let retry_safety_column = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='jobs' AND column_name='retry_safety'".to_owned(),
            ))
            .await
            .expect("inspect Job retry-safety column")
            .is_some();
        assert!(
            retry_safety_column,
            "the retry safety policy must be persisted"
        );
        let external_start_column = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='job_attempts' AND column_name='external_started_at'".to_owned(),
            ))
            .await
            .expect("inspect external-operation boundary marker")
            .is_some();
        assert!(
            external_start_column,
            "attempts must persist the external-operation boundary"
        );
        let claim_index = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_indexes WHERE schemaname=current_schema() AND indexname='jobs_queued_claim_idx'".to_owned(),
            ))
            .await
            .expect("inspect Job claim index after Up")
            .is_some();
        assert!(claim_index, "Up must create the queued Job claim index");

        // Re-apply 0017 over a deliberately old-schema pending retry. The old
        // implementation had no external-effect marker, so the migration must
        // quarantine this Job and its last Attempt instead of replaying it.
        rollback_from(&db, "m20261204_000017_jobs_retry_safety_indeterminate").await;
        let legacy_tenant_id = Uuid::new_v4();
        let legacy_job_id = Uuid::new_v4();
        let legacy_attempt_id = Uuid::new_v4();
        let legacy_owner_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO tenants (id, slug, name) VALUES ($1, $2, 'Legacy Job migration fixture')",
            vec![
                legacy_tenant_id.into(),
                format!("legacy-job-{}", legacy_tenant_id.simple()).into(),
            ],
        ))
        .await
        .expect("create legacy Job migration Tenant");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO jobs (id, tenant_id, kind, payload, status, max_attempts, attempts, generation, started_at) \
             VALUES ($1, $2, 'legacy.retry', '{}'::jsonb, 'queued', 5, 1, 1, now() - interval '1 minute')",
            vec![legacy_job_id.into(), legacy_tenant_id.into()],
        ))
        .await
        .expect("insert legacy queued Job with one prior attempt");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO job_attempts (id, tenant_id, job_id, attempt_number, lease_owner, generation, status, started_at, finished_at, error_code, error_message) \
             VALUES ($1, $2, $3, 1, $4, 1, 'retry_scheduled', now() - interval '1 minute', now(), 'legacy_retry', 'legacy implementation scheduled retry')",
            vec![legacy_attempt_id.into(), legacy_tenant_id.into(), legacy_job_id.into(), legacy_owner_id.into()],
        ))
        .await
        .expect("insert legacy retry-scheduled Attempt");
        Migrator::up(&db, None)
            .await
            .expect("re-apply retry-safety and subsequent migrations over legacy Job data");
        let quarantined_job = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM jobs WHERE tenant_id = $1 AND id = $2 AND status = 'indeterminate' AND retry_safety = 'non_replayable'",
                vec![legacy_tenant_id.into(), legacy_job_id.into()],
            ))
            .await
            .expect("inspect migrated legacy Job")
            .is_some();
        assert!(
            quarantined_job,
            "legacy queued Job must become Indeterminate"
        );
        let quarantined_attempt = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM job_attempts WHERE tenant_id = $1 AND job_id = $2 AND status = 'indeterminate' AND retry_safety = 'non_replayable'",
                vec![legacy_tenant_id.into(), legacy_job_id.into()],
            ))
            .await
            .expect("inspect migrated legacy Attempt")
            .is_some();
        assert!(
            quarantined_attempt,
            "the last legacy Attempt must be marked Indeterminate"
        );
        let quarantine_event = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM event_outbox WHERE tenant_id = $1 AND aggregate_id = $2 AND event_type = 'job.indeterminate' AND payload->>'reason' = 'legacy_retry_outcome_unknown'",
                vec![legacy_tenant_id.into(), legacy_job_id.into()],
            ))
            .await
            .expect("inspect legacy Indeterminate outbox event")
            .is_some();
        assert!(
            quarantine_event,
            "legacy migration quarantine must append an outbox event"
        );

        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM job_attempts WHERE tenant_id = $1 AND job_id = $2",
            vec![legacy_tenant_id.into(), legacy_job_id.into()],
        ))
        .await
        .expect("remove the resolved disposable legacy Attempt fixture");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM jobs WHERE tenant_id = $1 AND id = $2",
            vec![legacy_tenant_id.into(), legacy_job_id.into()],
        ))
        .await
        .expect("remove the resolved disposable legacy Job fixture");

        rollback_from(&db, "m20261204_000016_jobs_worker_outbox").await;
        for table in [
            "jobs",
            "job_attempts",
            "event_outbox",
            "job_resolutions",
            "event_consumer_receipts",
        ] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .expect("inspect Phase 3 table after Down")
                .is_some();
            assert!(!exists, "Down must remove {table}");
        }

        Migrator::up(&db, None)
            .await
            .expect("re-apply Phase 3 Jobs migration after rollback test");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase2_hardening_migration_up_down_is_reversible() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect migration integration PostgreSQL database");

        Migrator::up(&db, None)
            .await
            .expect("apply all migrations including Phase 2 hardening");
        let has_lease_owner = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='discovery_authorizations' AND column_name='lease_owner'".to_owned(),
            ))
            .await
            .expect("inspect lease owner after Up")
            .is_some();
        assert!(has_lease_owner, "Up must add the lease-owner fence");
        let source_guard = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 WHERE position('relation.source_interface_id = NEW.id' in pg_get_functiondef('network_validate_interface_relation_member_type()'::regprocedure)) > 0".to_owned(),
            ))
            .await
            .expect("inspect source Interface trigger after Up")
            .is_some();
        assert!(source_guard, "Up must install source Interface validation");

        rollback_from(&db, "m20261202_000013_phase2_hardening").await;
        let has_lease_owner = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='discovery_authorizations' AND column_name='lease_owner'".to_owned(),
            ))
            .await
            .expect("inspect lease owner after Down")
            .is_some();
        assert!(!has_lease_owner, "Down must remove the lease-owner column");
        let source_guard = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 WHERE position('relation.source_interface_id = NEW.id' in pg_get_functiondef('network_validate_interface_relation_member_type()'::regprocedure)) > 0".to_owned(),
            ))
            .await
            .expect("inspect source Interface trigger after Down")
            .is_some();
        assert!(
            !source_guard,
            "Down must restore the previous trigger behavior"
        );

        let has_rack_table = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='racks'".to_owned(),
            ))
            .await
            .expect("inspect Rack table after P1 Down")
            .is_some();
        assert!(!has_rack_table, "P1 Down must remove the Rack model");

        Migrator::up(&db, None)
            .await
            .expect("re-apply Phase 2 migrations after rollback test");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase2_p1_migration_up_down_is_reversible() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect migration integration PostgreSQL database");

        Migrator::up(&db, None)
            .await
            .expect("apply all migrations including Phase 2 P1");
        for table in ["racks", "rack_mounts", "port_links"] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .expect("inspect P1 table after Up")
                .is_some();
            assert!(exists, "Up must create {table}");
        }
        let group_guard = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_trigger WHERE tgname='map_group_members_validate_target' AND NOT tgisinternal".to_owned(),
            ))
            .await
            .expect("inspect MapGroup target trigger after Up")
            .is_some();
        assert!(group_guard, "Up must enforce MapGroup target existence");

        rollback_from(&db, "m20261203_000014_phase2_p1").await;
        for table in ["racks", "rack_mounts", "port_links"] {
            let exists = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='{table}'"),
                ))
                .await
                .expect("inspect P1 table after Down")
                .is_some();
            assert!(!exists, "Down must remove {table}");
        }
        let group_guard = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_trigger WHERE tgname='map_group_members_validate_target' AND NOT tgisinternal".to_owned(),
            ))
            .await
            .expect("inspect MapGroup target trigger after Down")
            .is_some();
        assert!(!group_guard, "Down must remove MapGroup target triggers");

        Migrator::up(&db, None)
            .await
            .expect("re-apply the P1 migration after rollback test");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn physical_port_faces_migration_up_down_is_reversible() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect physical Port face migration PostgreSQL database");

        Migrator::up(&db, None)
            .await
            .expect("apply all migrations including physical Port faces");
        let has_face = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='ports' AND column_name='face'".to_owned(),
            ))
            .await
            .expect("inspect Port face after Up")
            .is_some();
        assert!(has_face, "Up must add the explicit Port face");
        let endpoint_guard = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_trigger WHERE tgname='ports_protect_port_link_endpoints' AND NOT tgisinternal".to_owned(),
            ))
            .await
            .expect("inspect Port endpoint guard after Up")
            .is_some();
        assert!(
            endpoint_guard,
            "Up must protect existing PortLink endpoints"
        );

        // Downgrade projects an oriented face back into the legacy position
        // field; the next Up must recover it as face rather than free-form
        // position. The disposable integration suite has prior Port fixtures.
        rollback_from(&db, "m20261203_000015_physical_port_faces").await;
        let has_face = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='ports' AND column_name='face'".to_owned(),
            ))
            .await
            .expect("inspect Port face after Down")
            .is_some();
        assert!(!has_face, "Down must remove the explicit Port face");
        let endpoint_guard = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_trigger WHERE tgname='ports_protect_port_link_endpoints' AND NOT tgisinternal".to_owned(),
            ))
            .await
            .expect("inspect Port endpoint guard after Down")
            .is_some();
        assert!(
            !endpoint_guard,
            "Down must remove the PortLink endpoint guard"
        );

        let has_legacy_face = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM ports WHERE lower(btrim(position)) IN ('front', 'rear', 'back') LIMIT 1".to_owned(),
            ))
            .await
            .expect("inspect legacy Port position after Down")
            .is_some();

        Migrator::up(&db, None)
            .await
            .expect("re-apply the physical Port face migration after rollback test");
        if has_legacy_face {
            let has_backfilled_face = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    "SELECT 1 FROM ports WHERE face IN ('front', 'rear') AND position IS NULL LIMIT 1".to_owned(),
                ))
                .await
                .expect("inspect Port face backfill after re-Up")
                .is_some();
            assert!(
                has_backfilled_face,
                "re-Up must move legacy front/rear position values to face"
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_protection_migration_up_backfill_down_and_barrier() {
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let base_db = Database::connect(database_url.clone())
            .await
            .expect("connect protection migration integration database");
        let schema = format!("protection_migration_{}", Uuid::new_v4().simple());
        base_db
            .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("create isolated Protection migration schema");

        let mut options = ConnectOptions::new(database_url);
        options
            .max_connections(1)
            .min_connections(1)
            .connect_timeout(std::time::Duration::from_secs(5))
            .sqlx_logging(false);
        let db = Database::connect(options)
            .await
            .expect("connect isolated Protection migration schema");
        db.execute_unprepared(&format!("SET search_path TO {schema}, public"))
            .await
            .expect("select isolated Protection migration schema");
        Migrator::up(&db, None)
            .await
            .expect("apply Protection Migration Up");

        let snapshot_validation = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT protection_policy_snapshot_valid('{\"operations:apply\":\"deny\"}'::jsonb) AS partial, \
                        protection_policy_snapshot_valid('{\"future:action\":\"allow\"}'::jsonb) AS unknown, \
                        protection_policy_snapshot_valid('[]'::jsonb) AS non_object"
                    .to_owned(),
            ))
            .await
            .expect("validate partial immutable Protection snapshots")
            .expect("Protection snapshot validation result");
        let partial_snapshot_valid: bool = snapshot_validation
            .try_get_by("partial")
            .expect("read partial snapshot validity");
        let unknown_snapshot_valid: bool = snapshot_validation
            .try_get_by("unknown")
            .expect("read unknown action validity");
        let non_object_snapshot_valid: bool = snapshot_validation
            .try_get_by("non_object")
            .expect("read non-object snapshot validity");
        assert!(
            partial_snapshot_valid,
            "older snapshots may omit actions that the current Core denies by default"
        );
        assert!(!unknown_snapshot_valid, "unknown action keys are rejected");
        assert!(
            !non_object_snapshot_valid,
            "snapshot values must be JSON objects"
        );

        let tenant_id = Uuid::new_v4();
        let principal_id = Uuid::new_v4();
        let resource_active = Uuid::new_v4();
        let resource_released = Uuid::new_v4();
        let resource_expired = Uuid::new_v4();
        let resource_manual_after_switch = Uuid::new_v4();
        let legacy_active_id = Uuid::new_v4();
        let legacy_released_id = Uuid::new_v4();
        let legacy_expired_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Protection migration fixture')",
            vec![
                tenant_id.into(),
                format!("protection-{}", tenant_id.simple()).into(),
            ],
        ))
        .await
        .expect("create Protection migration Tenant");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
            vec![principal_id.into(), tenant_id.into()],
        ))
        .await
        .expect("create Protection migration Principal");
        for (resource_id, name) in [
            (resource_active, "legacy-maintenance-kind"),
            (resource_released, "legacy-human-work-kind"),
            (resource_expired, "legacy-expired-kind"),
            (resource_manual_after_switch, "manual-after-switch"),
        ] {
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
                vec![resource_id.into(), tenant_id.into(), name.into()],
            ))
            .await
            .expect("create Protection migration Resource");
        }
        for (id, resource_id, kind, reason) in [
            (
                legacy_active_id,
                resource_active,
                "maintenance",
                "legacy maintenance label must not imply Maintenance owner",
            ),
            (
                legacy_released_id,
                resource_released,
                "human_work",
                "legacy human_work label must not imply WorkPlan owner",
            ),
        ] {
            db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,details,started_by_principal_id) \
         VALUES ($1,$2,$3,$4,$5,'legacy details',$6)",
        vec![id.into(),tenant_id.into(),resource_id.into(),kind.into(),reason.into(),principal_id.into()],
    ))
    .await
    .expect("insert legacy Protection row");
        }
        db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "UPDATE resource_protections SET released_by_principal_id=$3,released_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
    vec![tenant_id.into(),legacy_released_id.into(),principal_id.into()],
))
.await
.expect("release legacy Protection row through compatibility trigger");
        db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "WITH clock AS (SELECT clock_timestamp()-interval '2 seconds' AS started_at) \
     INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id,started_at,expires_at,created_at) \
     SELECT $1,$2,$3,'maintenance','already expired legacy row',$4,clock.started_at,clock.started_at+interval '1 second',clock.started_at FROM clock",
    vec![legacy_expired_id.into(),tenant_id.into(),resource_expired.into(),principal_id.into()],
))
.await
.expect("insert already expired legacy Protection row");

        let backfilled: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM protection_requests WHERE tenant_id=$1",
                vec![tenant_id.into()],
            ))
            .await
            .expect("count backfilled Protection Requests")
            .expect("backfilled Protection count row")
            .try_get_by("count")
            .expect("read backfilled Protection count");
        assert_eq!(
            backfilled, 3,
            "all legacy rows including released history are backfilled"
        );
        let manual_owners: i64 = db
    .query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM protection_request_owners WHERE tenant_id=$1 AND owner_kind='manual'",
        vec![tenant_id.into()],
    ))
    .await
    .expect("count manual Owner Registry rows")
    .expect("manual Owner count row")
    .try_get_by("count")
    .expect("read manual Owner count");
        assert_eq!(
            manual_owners, 3,
            "legacy kind labels are not used to infer owners"
        );
        let id_preserved = db
    .query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT 1 FROM protection_requests r JOIN legacy_protection_request_mappings m \
         ON m.tenant_id=r.tenant_id AND m.protection_request_id=r.id \
         JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND r.id=$2 AND m.legacy_protection_id=$2 AND o.owner_kind='manual'",
        vec![tenant_id.into(),legacy_active_id.into()],
    ))
    .await
    .expect("verify legacy UUID mapping")
    .is_some();
        assert!(
            id_preserved,
            "legacy Request and Owner mapping must preserve the original Request UUID"
        );

        // Reciprocal deferred FKs and pair triggers reject either orphan side
        // at transaction commit, while composite Resource FKs reject cross-Tenant
        // ownership immediately.
        let orphan_request_id = Uuid::new_v4();
        let orphan_owner_id = Uuid::new_v4();
        let policy_snapshot = crate::protection::default_policy_snapshot().to_string();
        let orphan_request_tx = db.begin().await.expect("begin orphan Request check");
        orphan_request_tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,created_by_principal_id,activated_by_principal_id,activated_at,effective_from,status) \
             VALUES ($1,$2,$3,$4,'human_work','protection.default',1,$5::jsonb,'orphan Request check',$6,$6,clock_timestamp(),clock_timestamp(),'active')",
            vec![orphan_request_id.into(),tenant_id.into(),resource_active.into(),orphan_owner_id.into(),policy_snapshot.clone().into(),principal_id.into()],
        )).await.expect("insert Request with deferred missing Owner");
        let orphan_request_commit = orphan_request_tx.commit().await;
        assert!(
            orphan_request_commit.is_err(),
            "a Protection Request cannot commit without exactly one Owner Registry row"
        );

        let orphan_source_id = Uuid::new_v4();
        let orphan_owner_tx = db.begin().await.expect("begin orphan Owner check");
        orphan_owner_tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO manual_protection_sources (id,tenant_id,created_by_principal_id,reason) VALUES ($1,$2,$3,'orphan Owner check')",
            vec![orphan_source_id.into(),tenant_id.into(),principal_id.into()],
        )).await.expect("insert Manual Source for deferred Owner check");
        orphan_owner_tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,resource_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,$4,'manual',$5)",
            vec![Uuid::new_v4().into(),tenant_id.into(),Uuid::new_v4().into(),resource_active.into(),orphan_source_id.into()],
        )).await.expect("insert Owner with deferred missing Request");
        let orphan_owner_commit = orphan_owner_tx.commit().await;
        assert!(
            orphan_owner_commit.is_err(),
            "an Owner Registry row cannot commit without exactly one Protection Request"
        );

        let second_tenant_id = Uuid::new_v4();
        let second_tenant_resource_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Cross Tenant Protection fixture')",
            vec![
                second_tenant_id.into(),
                format!("protection-cross-{}", second_tenant_id.simple()).into(),
            ],
        ))
        .await
        .expect("create second Tenant for isolation check");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','cross-tenant-resource')",
            vec![second_tenant_resource_id.into(),second_tenant_id.into()],
        )).await.expect("create second Tenant Resource");
        let cross_tenant_source_id = Uuid::new_v4();
        let cross_tenant_tx = db.begin().await.expect("begin cross-Tenant Owner check");
        cross_tenant_tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO manual_protection_sources (id,tenant_id,created_by_principal_id,reason) VALUES ($1,$2,$3,'cross-Tenant check')",
            vec![cross_tenant_source_id.into(),tenant_id.into(),principal_id.into()],
        )).await.expect("insert same-Tenant Manual Source");
        let cross_tenant_owner = cross_tenant_tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,resource_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,$4,'manual',$5)",
            vec![Uuid::new_v4().into(),tenant_id.into(),Uuid::new_v4().into(),second_tenant_resource_id.into(),cross_tenant_source_id.into()],
        )).await;
        assert!(
            cross_tenant_owner.is_err(),
            "composite Resource FK must reject a cross-Tenant Protection Owner"
        );
        cross_tenant_tx
            .rollback()
            .await
            .expect("rollback cross-Tenant Owner fixture");

        let before_sweep = crate::protection::evaluate_action(
            &db,
            tenant_id,
            resource_expired,
            "operations:apply",
        )
        .await
        .expect("evaluate already expired Protection before the sweeper");
        assert_eq!(
            before_sweep.effect, "allow",
            "expiry is effective immediately by PostgreSQL time"
        );
        let expired_count = crate::protection::expire_due_requests(&db)
            .await
            .expect("expire due Protection Requests");
        assert_eq!(expired_count, 1, "the expiry worker closes one due Request");
        let expired_history = db
    .query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT 1 FROM protection_requests WHERE tenant_id=$1 AND id=$2 AND status='expired' AND release_kind='expired' AND released_at IS NOT NULL",
        vec![tenant_id.into(),legacy_expired_id.into()],
    ))
    .await
    .expect("verify expired Request history")
    .is_some();
        assert!(
            expired_history,
            "expiry worker must persist its terminal state"
        );
        let expiry_audit = db
    .query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT 1 FROM audit_events WHERE tenant_id=$1 AND resource_id=$2 AND event_type='operations.resource_protection_expired'",
        vec![tenant_id.into(),resource_expired.into()],
    ))
    .await
    .expect("verify expiry Audit Event")
    .is_some();
        assert!(expiry_audit, "expiry must be audited transactionally");

        let plan_id = Uuid::new_v4();
        let active_run_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "INSERT INTO operation_plans (id,tenant_id,title,operation,adapter_id,requested_by_principal_id,desired_state) \
     VALUES ($1,$2,'compatibility barrier fixture','apply','test.adapter',$3,'{}'::jsonb)",
    vec![plan_id.into(),tenant_id.into(),principal_id.into()],
))
.await
.expect("create Compatibility Barrier Operation Plan");
        db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id,lease_owner,lease_generation,lease_until) VALUES ($1,$2,$3,'apply',$4,$5,1,clock_timestamp()+interval '15 minutes')",
    vec![active_run_id.into(),tenant_id.into(),plan_id.into(),principal_id.into(),Uuid::new_v4().into()],
))
.await
.expect("create a legacy Core unfinished Operation Run");
        let switch_blocked = db
            .execute_unprepared(
                "UPDATE protection_migration_control SET authority='requests' WHERE singleton=true",
            )
            .await;
        assert!(
            switch_blocked.is_err(),
            "authority switch must wait for all unfinished Operations Runs to drain"
        );
        db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "UPDATE operation_runs SET status='succeeded',completed_at=clock_timestamp(),lease_owner=NULL,lease_generation=NULL,lease_until=NULL WHERE tenant_id=$1 AND id=$2",
    vec![tenant_id.into(),active_run_id.into()],
))
.await
.expect("drain legacy Operation Run");
        db.execute_unprepared(
            "UPDATE protection_migration_control SET authority='requests' WHERE singleton=true",
        )
        .await
        .expect("switch Protection authority after Operations drain");

        let post_cutover_manual = crate::protection::create_manual_protection(
            &db,
            tenant_id,
            principal_id,
            crate::operations::CreateProtection {
                resource_id: resource_manual_after_switch,
                protection_kind: "human_work".into(),
                reason: "manual owner created after authority switch".into(),
                details: Some("rollback projection fixture".into()),
                expires_at: None,
            },
        )
        .await
        .expect("create a new Manual Source / Request after authority cutover");
        crate::protection::release_manual_protection(
            &db,
            tenant_id,
            principal_id,
            post_cutover_manual.id,
        )
        .await
        .expect("release the post-cutover manual Request");
        let unknown_action_without_requests = crate::protection::evaluate_action(
            &db,
            tenant_id,
            resource_manual_after_switch,
            "future:action",
        )
        .await
        .expect("evaluate unknown action on a Resource with no effective Requests");
        assert_eq!(
            unknown_action_without_requests.effect, "deny",
            "unknown actions must fail closed even when no active Request contributes"
        );

        let legacy_write_blocked = db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id) VALUES ($1,$2,$3,'human_work','old Core write',$4)",
    vec![Uuid::new_v4().into(),tenant_id.into(),resource_active.into(),principal_id.into()],
)).await;
        assert!(
            legacy_write_blocked.is_err(),
            "Legacy Protection writes must be blocked after the authority switch"
        );
        let old_core_run_blocked = db.execute_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id) VALUES ($1,$2,$3,'apply',$4)",
    vec![Uuid::new_v4().into(),tenant_id.into(),plan_id.into(),principal_id.into()],
)).await;
        assert!(
            old_core_run_blocked.is_err(),
            "a Core without the new Request-model transaction marker cannot create an Operation Run after cutover"
        );

        db.execute_unprepared(
            "ALTER TABLE protection_requests DISABLE TRIGGER protection_requests_update_guard",
        )
        .await
        .expect("temporarily disable the immutable Request guard for isolated rollback fixture");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE protection_requests SET policy_snapshot=policy_snapshot-'operations:resolve' WHERE tenant_id=$1",
            vec![tenant_id.into()],
        ))
        .await
        .expect("remove the D.2-B-only action from snapshots before testing the older Protection Down");
        db.execute_unprepared(
            "ALTER TABLE protection_requests ENABLE TRIGGER protection_requests_update_guard",
        )
        .await
        .expect("restore the immutable Request guard after rollback fixture update");
        let applied = Migrator::get_applied_migrations(&db)
            .await
            .expect("read Protection migration history before Down");
        let protection_and_later_steps = applied
            .iter()
            .filter(|migration| migration.name() >= "m20261206_000019_protection_multi_owner")
            .count();
        Migrator::down(&db, Some(protection_and_later_steps as u32))
            .await
            .expect("Down projects all representable Requests back to legacy history");
        for (legacy_id, resource_id) in [
            (legacy_active_id, resource_active),
            (legacy_released_id, resource_released),
            (legacy_expired_id, resource_expired),
        ] {
            let restored = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT 1 FROM resource_protections WHERE tenant_id=$1 AND id=$2 AND resource_id=$3",
        vec![tenant_id.into(),legacy_id.into(),resource_id.into()],
    )).await.expect("inspect restored legacy Protection").is_some();
            assert!(
                restored,
                "Down must preserve every legacy UUID / Resource mapping"
            );
        }
        let released_restored = db.query_one_raw(Statement::from_sql_and_values(
    DatabaseBackend::Postgres,
    "SELECT 1 FROM resource_protections WHERE tenant_id=$1 AND id=$2 AND released_by_principal_id=$3 AND released_at IS NOT NULL",
    vec![tenant_id.into(),legacy_released_id.into(),principal_id.into()],
)).await.expect("verify restored release attribution").is_some();
        assert!(released_restored, "Down must retain release actor and time");
        let post_cutover_restored = db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM resource_protections WHERE tenant_id=$1 AND id=$2 AND resource_id=$3 AND released_by_principal_id=$4 AND released_at IS NOT NULL AND details='rollback projection fixture'",
            vec![tenant_id.into(),post_cutover_manual.id.into(),resource_manual_after_switch.into(),principal_id.into()],
        )).await.expect("verify post-cutover manual request rollback projection").is_some();
        assert!(
            post_cutover_restored,
            "Down must restore a new Manual Request even when its Manual Source has no legacy row"
        );
        Migrator::up(&db, None)
            .await
            .expect("reapply Protection migration and verify backfill idempotency");
        let rebackfilled: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM protection_requests WHERE tenant_id=$1",
                vec![tenant_id.into()],
            ))
            .await
            .expect("count re-backfilled requests")
            .expect("request count row")
            .try_get_by("count")
            .expect("read request count");
        assert_eq!(
            rebackfilled, 4,
            "re-Up maps each legacy row and post-cutover Manual Request exactly once"
        );

        // Create a second Request for the same Resource with a valid legacy
        // identity mapping. This makes Down reach the multiple-effective-Request
        // guard rather than failing earlier on a non-representable Manual Source.
        let second_legacy_id = Uuid::new_v4();
        let second_source_id = Uuid::new_v4();
        let second_owner_id = Uuid::new_v4();
        let second_request_id = Uuid::new_v4();
        db.execute_unprepared(
            "ALTER TABLE resource_protections DISABLE TRIGGER resource_protections_compatibility_guard",
        )
        .await
        .expect("disable compatibility guard while seeding a stale released legacy projection");
        db.execute_unprepared(
            "ALTER TABLE resource_protections DISABLE TRIGGER resource_protections_request_shadow",
        )
        .await
        .expect("disable shadow trigger while seeding a stale released legacy projection");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "WITH clock AS (SELECT clock_timestamp()-interval '5 seconds' AS started_at) \
             INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id,started_at,expires_at,released_by_principal_id,released_at,release_kind,created_at) \
             SELECT $1,$2,$3,'human_work','second manual source',$4,clock.started_at,NULL,$4,clock.started_at+interval '1 second','manual',clock.started_at FROM clock",
            vec![second_legacy_id.into(),tenant_id.into(),resource_active.into(),principal_id.into()],
        )).await.expect("insert released legacy identity for the second Request");
        db.execute_unprepared(
            "ALTER TABLE resource_protections ENABLE TRIGGER resource_protections_compatibility_guard",
        )
        .await
        .expect("restore compatibility guard");
        db.execute_unprepared(
            "ALTER TABLE resource_protections ENABLE TRIGGER resource_protections_request_shadow",
        )
        .await
        .expect("restore shadow trigger");

        let tx = db
            .begin()
            .await
            .expect("begin multiple-owner migration fixture");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO manual_protection_sources (id,tenant_id,legacy_protection_id,created_by_principal_id,reason,created_at) \
             SELECT $1,$2,$3,$4,'second manual source',created_at FROM resource_protections WHERE tenant_id=$2 AND id=$3",
            vec![second_source_id.into(),tenant_id.into(),second_legacy_id.into(),principal_id.into()],
        )).await.expect("insert second Manual Source with an exact legacy identity");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,resource_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,$4,'manual',$5)",
            vec![second_owner_id.into(),tenant_id.into(),second_request_id.into(),resource_active.into(),second_source_id.into()],
        )).await.expect("insert second Owner Registry row");
        let snapshot = crate::protection::default_policy_snapshot().to_string();
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,created_by_principal_id,created_at,activated_by_principal_id,activated_at,effective_from,status) \
             SELECT $1,$2,$3,$4,'human_work','protection.default',1,$5::jsonb,'second manual source',$6,created_at,$6,started_at,started_at,'active' FROM resource_protections WHERE tenant_id=$2 AND id=$7",
            vec![second_request_id.into(),tenant_id.into(),resource_active.into(),second_owner_id.into(),snapshot.into(),principal_id.into(),second_legacy_id.into()],
        )).await.expect("insert second active Request row");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO legacy_protection_request_mappings (tenant_id,legacy_protection_id,protection_request_id) VALUES ($1,$2,$3)",
            vec![tenant_id.into(),second_legacy_id.into(),second_request_id.into()],
        )).await.expect("map second Request to the released legacy identity");
        tx.commit()
            .await
            .expect("commit second active Request Owner pair");
        db.execute_unprepared(
            "ALTER TABLE protection_requests DISABLE TRIGGER protection_requests_update_guard",
        )
        .await
        .expect("temporarily disable the immutable Request guard for isolated rollback fixture");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE protection_requests SET policy_snapshot=policy_snapshot-'operations:resolve' WHERE tenant_id=$1",
            vec![tenant_id.into()],
        ))
        .await
        .expect("remove the D.2-B-only action before testing the older Protection Down guard");
        db.execute_unprepared(
            "ALTER TABLE protection_requests ENABLE TRIGGER protection_requests_update_guard",
        )
        .await
        .expect("restore the immutable Request guard after rollback fixture update");
        let applied = Migrator::get_applied_migrations(&db)
            .await
            .expect("read Protection migration history before guarded Down");
        let protection_and_later_steps = applied
            .iter()
            .filter(|migration| migration.name() >= "m20261206_000019_protection_multi_owner")
            .count();
        let down_refused = Migrator::down(&db, Some(protection_and_later_steps as u32)).await;
        assert!(
            down_refused.is_err(),
            "Down must refuse multiple effective Requests on one Resource"
        );
        let still_present=db.query_one_raw(Statement::from_string(
    DatabaseBackend::Postgres,
    "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='protection_requests'".to_owned(),
)).await.expect("verify Protection schema after refused Down").is_some();
        assert!(
            still_present,
            "a rejected Down must preserve Protection Request data"
        );

        db.close()
            .await
            .expect("close isolated Protection migration connection");
        base_db
            .execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE"))
            .await
            .expect("remove isolated Protection migration schema");
    }
}
