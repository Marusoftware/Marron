use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "device_plan_requests")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub drift_candidate_id: Uuid,
    pub requested_by_principal_id: Uuid,
    pub request_payload: Json,
    pub request_fingerprint: Option<String>,
    pub status: String,
    pub claim_owner: Option<Uuid>,
    pub lease_until: Option<DateTimeUtc>,
    pub claim_generation: i64,
    pub claimed_at: Option<DateTimeUtc>,
    pub completed_at: Option<DateTimeUtc>,
    pub resource_reconciliation_id: Option<Uuid>,
    pub result_code: Option<String>,
    pub result_message: Option<String>,
    pub created_at: DateTimeUtc,
    pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
