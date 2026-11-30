use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "relations")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub source_resource_id: Uuid,
    pub target_resource_id: Uuid,
    pub kind: String,
    pub plane: String,
    pub created_at: DateTimeUtc,
    pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "super::resource::Entity",
        from = "(Column::TenantId, Column::SourceResourceId)",
        to = "(super::resource::Column::TenantId, super::resource::Column::Id)"
    )]
    SourceResource,
    #[sea_orm(
        belongs_to = "super::resource::Entity",
        from = "(Column::TenantId, Column::TargetResourceId)",
        to = "(super::resource::Column::TenantId, super::resource::Column::Id)"
    )]
    TargetResource,
}

impl ActiveModelBehavior for ActiveModel {}
