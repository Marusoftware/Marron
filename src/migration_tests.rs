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
            ]
        );
    }
}
