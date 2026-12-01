use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("../../migrations/0005_discovery_jam.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TABLE jam_agents; \
                 DROP TABLE jam_enrollment_tokens; \
                 DROP TRIGGER observed_states_reject_truncate ON observed_states; \
                 DROP TRIGGER observed_states_reject_mutation ON observed_states; \
                 DROP TABLE observed_states; \
                 DROP TABLE discovery_candidates; \
                 DROP TABLE discovery_sources; \
                 DROP FUNCTION security_observed_states_append_only();",
            )
            .await?;
        Ok(())
    }
}
