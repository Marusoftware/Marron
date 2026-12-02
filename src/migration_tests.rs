//! Registry-level tests for the migration sequence.
//!
//! Include this module from the crate's test configuration to run these checks.

#[cfg(test)]
mod tests {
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
            ]
        );
    }
}
