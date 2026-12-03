use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!(
                "../../migrations/0009_device_adapters_discovery.sql"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TRIGGER device_config_backups_reject_truncate ON device_config_backups; \
                 DROP TRIGGER device_config_backups_reject_mutation ON device_config_backups; \
                 DROP TRIGGER device_snapshots_reject_truncate ON device_snapshots; \
                 DROP TRIGGER device_snapshots_reject_mutation ON device_snapshots; \
                 DROP TRIGGER device_observations_reject_truncate ON device_observations; \
                 DROP TRIGGER device_observations_reject_mutation ON device_observations; \
                 DROP TABLE device_config_backups; \
                 DROP TABLE device_plan_requests; \
                 DROP TABLE drift_candidates; \
                 DROP TABLE resource_desired_states; \
                 DROP TABLE device_snapshots; \
                 DROP TABLE device_observations; \
                 DROP TABLE discovery_authorizations; \
                 DROP TABLE device_credentials; \
                 DROP FUNCTION security_device_history_append_only();",
            )
            .await?;
        Ok(())
    }
}
