use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "discovery_authorizations")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub source_id: Uuid,
    pub resource_id: Uuid,
    pub adapter_id: String,
    pub protocols: Json,
    pub capabilities: Json,
    pub target: Json,
    pub credential_id: Option<Uuid>,
    pub poll_interval_seconds: i32,
    pub read_allowed: bool,
    pub config_change_allowed: bool,
    pub enabled: bool,
    pub next_run_at: DateTimeUtc,
    pub consecutive_failures: i32,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub lease_until: Option<DateTimeUtc>,
    pub lease_owner: Option<Uuid>,
    pub created_by_principal_id: Uuid,
    pub created_at: DateTimeUtc,
    pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
