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
            ]
        );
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

        Migrator::down(&db, Some(2))
            .await
            .expect("revert the P1 and Phase 2 hardening migrations");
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

        Migrator::down(&db, Some(1))
            .await
            .expect("revert the Phase 2 P1 migration");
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
}
