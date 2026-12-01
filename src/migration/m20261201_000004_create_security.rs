use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("../../migrations/0004_security.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TABLE audit_events; \
                 DROP FUNCTION security_audit_events_append_only(); \
                 DROP TABLE policy_rules; \
                 DROP TABLE bearer_sessions; \
                 DROP TABLE local_users; \
                 DROP TABLE principals;",
            )
            .await?;
        Ok(())
    }
}
