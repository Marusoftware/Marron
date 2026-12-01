use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "device_observations")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub authorization_id: Uuid,
    pub resource_id: Uuid,
    pub adapter_id: String,
    pub protocol: String,
    pub observed_at: DateTimeUtc,
    pub received_at: DateTimeUtc,
    pub success: bool,
    pub normalized_data: Json,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
