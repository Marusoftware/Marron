//! Registry-level tests for the migration sequence.
//!
//! Include this module from the crate's test configuration to run these checks.

#[cfg(test)]
mod tests {
    use sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection, Statement,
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
                "m20261205_000019_protection_multi_owner",
            ]
        );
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
}
