use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "resource_reconciliations")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_plan_request_id: Uuid,
    pub drift_candidate_id: Uuid,
    pub source_observation_id: Uuid,
    pub source_snapshot_id: Uuid,
    pub desired_state_id: Uuid,
    pub desired_state_version: i64,
    pub desired_state_digest: String,
    pub desired_state_snapshot: Json,
    pub source_path: String,
    pub desired_value: Json,
    pub observed_value: Json,
    pub discovery_authorization_id: Uuid,
    pub discovery_adapter_id: String,
    pub authorization_fingerprint: String,
    pub requested_by_principal_id: Uuid,
    pub source_request_payload: Json,
    pub request_fingerprint: String,
    pub status: String,
    pub revision: i64,
    pub plan_id: Option<Uuid>,
    pub plan_digest: Option<String>,
    pub work_plan_id: Option<Uuid>,
    pub work_plan_task_id: Option<Uuid>,
    pub job_id: Option<Uuid>,
    pub last_transition_principal_id: Uuid,
    pub transition_metadata: Json,
    pub created_at: DateTimeUtc,
    pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
