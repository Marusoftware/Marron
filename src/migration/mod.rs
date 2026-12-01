pub mod m20261201_000001_create_core;
pub mod m20261201_000002_create_relations;
pub mod m20261201_000003_create_maps;
pub mod m20261201_000004_create_security;
pub mod m20261201_000005_create_discovery_jam;
pub mod m20261201_000006_phase1_user_audit_hardening;
pub mod m20261202_000010_create_operations;
pub mod m20261202_000011_create_map_groups;

use sea_orm_migration::prelude::*;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261201_000001_create_core::Migration),
            Box::new(m20261201_000002_create_relations::Migration),
            Box::new(m20261201_000003_create_maps::Migration),
            Box::new(m20261201_000004_create_security::Migration),
            Box::new(m20261201_000005_create_discovery_jam::Migration),
            Box::new(m20261201_000006_phase1_user_audit_hardening::Migration),
            Box::new(m20261202_000010_create_operations::Migration),
            Box::new(m20261202_000011_create_map_groups::Migration),
        ]
    }
}
