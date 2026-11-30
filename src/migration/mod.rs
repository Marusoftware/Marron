pub mod m20261201_000001_create_core;
pub mod m20261201_000002_create_relations;

use sea_orm_migration::prelude::*;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261201_000001_create_core::Migration),
            Box::new(m20261201_000002_create_relations::Migration),
        ]
    }
}
