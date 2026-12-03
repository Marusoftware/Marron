//! Registry-level tests for the migration sequence.
//!
//! Include this module from the crate's test configuration to run these checks.

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use crate::migration::Migrator;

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
        for table in ["jobs", "job_attempts", "event_outbox"] {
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
        let claim_index = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM pg_indexes WHERE schemaname=current_schema() AND indexname='jobs_queued_claim_idx'".to_owned(),
            ))
            .await
            .expect("inspect Job claim index after Up")
            .is_some();
        assert!(claim_index, "Up must create the queued Job claim index");

        Migrator::down(&db, Some(1))
            .await
            .expect("revert Phase 3 Jobs and outbox migration");
        for table in ["jobs", "job_attempts", "event_outbox"] {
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

        // Migration 0016 is now the latest migration; also roll it back so
        // this test still exercises exactly 0015, 0014, and 0013.
        Migrator::down(&db, Some(4))
            .await
            .expect("revert physical Port faces, P1, and Phase 2 hardening migrations");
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

        // Include the newly added 0016 migration before rolling back 0015/0014.
        Migrator::down(&db, Some(3))
            .await
            .expect("revert physical Port faces and the Phase 2 P1 migration");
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
        // Include 0016 before rolling back the 0015 Port-face migration.
        Migrator::down(&db, Some(2))
            .await
            .expect("revert the physical Port face migration");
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
