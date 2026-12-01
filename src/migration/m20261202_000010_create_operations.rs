use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("../../migrations/0010_operations.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TABLE operation_resource_locks; \
                 DROP TABLE operation_run_steps; \
                 DROP TABLE operation_runs; \
                 DROP TABLE operation_approvals; \
                 DROP TABLE operation_plan_steps; \
                 DROP TABLE operation_plan_resources; \
                 DROP TABLE operation_plans; \
                 DROP TABLE resource_protections;",
            )
            .await?;
        Ok(())
    }
}
