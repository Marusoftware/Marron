use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "../../migrations/0006_phase1_user_audit_hardening.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "ALTER TABLE audit_events \
                 ADD CONSTRAINT audit_events_resource_same_tenant_fk \
                 FOREIGN KEY (tenant_id, resource_id) \
                 REFERENCES resources (tenant_id, id) ON DELETE RESTRICT NOT VALID; \
                 ALTER TABLE local_users DROP COLUMN disabled_at;",
            )
            .await?;
        Ok(())
    }
}
