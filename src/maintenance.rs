//! Resource-scoped Maintenance lifecycle for Phase 3.2-C.
//!
//! WorkPlans remain the parent work record. Each Maintenance owns one typed
//! Protection Request and uses the Resource row as the shared serialization
//! gate with Operations. No device or external API is called from a DB txn.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use tokio::time::sleep;
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    jobs::{self, JobsError},
    operations::OperationsError,
    protection,
};

#[derive(Debug)]
pub enum MaintenanceError {
    Invalid(&'static str),
    NotFound,
    PermissionDenied,
    Conflict(&'static str),
    Database(DbErr),
    Outbox(JobsError),
}

impl std::fmt::Display for MaintenanceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) => formatter.write_str(message),
            Self::NotFound => formatter.write_str("Maintenance not found in this Tenant"),
            Self::PermissionDenied => {
                formatter.write_str("Policy denied the Maintenance operation")
            }
            Self::Database(error) => write!(formatter, "database operation failed: {error}"),
            Self::Outbox(error) => write!(
                formatter,
                "could not append Maintenance Outbox event: {error}"
            ),
        }
    }
}

impl std::error::Error for MaintenanceError {}

impl From<DbErr> for MaintenanceError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<JobsError> for MaintenanceError {
    fn from(error: JobsError) -> Self {
        Self::Outbox(error)
    }
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Maintenance {
    pub id: Uuid,
    pub work_plan_id: Uuid,
    pub resource_id: Uuid,
    pub planned_start_at: DateTime<Utc>,
    pub planned_end_at: DateTime<Utc>,
    pub actual_started_at: Option<DateTime<Utc>>,
    pub actual_ended_at: Option<DateTime<Utc>>,
    pub status: String,
    pub responsible_principal_id: Uuid,
    pub start_confirmed_by_principal_id: Option<Uuid>,
    pub start_confirmed_at: Option<DateTime<Utc>>,
    pub start_assignment_snapshot: Option<JsonValue>,
    pub immediate_start_reason: Option<String>,
    pub end_confirmed_by_principal_id: Option<Uuid>,
    pub end_confirmed_at: Option<DateTime<Utc>>,
    pub final_result: Option<String>,
    pub end_reason: Option<String>,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub protection_request_id: Option<Uuid>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct MaintenanceParticipant {
    pub id: Uuid,
    pub principal_id: Uuid,
    pub added_by_principal_id: Uuid,
    pub added_at: DateTime<Utc>,
    pub ended_by_principal_id: Option<Uuid>,
    pub ended_at: Option<DateTime<Utc>>,
    pub end_reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct MaintenanceConflict {
    pub id: Uuid,
    pub maintenance_id: Option<Uuid>,
    pub resource_id: Option<Uuid>,
    pub affected_work_plan_id: Option<Uuid>,
    pub rule_code: String,
    pub severity: String,
    pub fingerprint: String,
    pub details: JsonValue,
    pub status: String,
    pub detected_at: DateTime<Utc>,
    pub resolved_at: Option<DateTime<Utc>>,
    pub acknowledged_by_principal_id: Option<Uuid>,
    pub acknowledged_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct MaintenanceEvent {
    pub id: Uuid,
    pub actor_principal_id: Option<Uuid>,
    pub event_type: String,
    pub metadata: JsonValue,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MaintenanceDetails {
    #[serde(flatten)]
    pub maintenance: Maintenance,
    pub participants: Vec<MaintenanceParticipant>,
    pub events: Vec<MaintenanceEvent>,
    pub pending_handover: Option<MaintenanceHandover>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct MaintenanceHandover {
    pub id: Uuid,
    pub previous_responsible_principal_id: Uuid,
    pub proposed_responsible_principal_id: Uuid,
    pub proposed_by_principal_id: Uuid,
    pub accepted_by_principal_id: Option<Uuid>,
    pub reason: String,
    pub policy_action: String,
    pub emergency: bool,
    pub status: String,
    pub requested_at: DateTime<Utc>,
    pub accepted_at: Option<DateTime<Utc>>,
    pub effective_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateMaintenance {
    #[serde(default)]
    pub client_request_id: Option<Uuid>,
    pub resource_id: Uuid,
    pub planned_start_at: DateTime<Utc>,
    pub planned_end_at: DateTime<Utc>,
    pub responsible_principal_id: Uuid,
    #[serde(default)]
    pub participant_principal_ids: Vec<Uuid>,
    pub protection_reason: String,
    pub details: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedVersion {
    pub expected_version: i64,
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmEnd {
    pub expected_version: i64,
    pub result: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reschedule {
    pub expected_version: i64,
    pub planned_start_at: DateTime<Utc>,
    pub planned_end_at: DateTime<Utc>,
    pub reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddParticipant {
    pub expected_version: i64,
    pub principal_id: Uuid,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveParticipant {
    pub expected_version: i64,
    pub reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposeHandover {
    pub expected_version: i64,
    pub proposed_responsible_principal_id: Uuid,
    pub reason: String,
    #[serde(default)]
    pub emergency: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcknowledgeConflict {
    pub reason: Option<String>,
}

#[derive(FromQueryResult)]
struct WorkPlanLock {
    id: Uuid,
    status: String,
}

#[derive(FromQueryResult)]
struct RequestId {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct HandoverContext {
    work_plan_id: Uuid,
    resource_id: Uuid,
    responsible_principal_id: Uuid,
    status: String,
    planned_start_at: DateTime<Utc>,
    planned_end_at: DateTime<Utc>,
    actual_started_at: Option<DateTime<Utc>>,
    version: i64,
}

#[derive(FromQueryResult)]
struct DueMaintenance {
    id: Uuid,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    resource_id: Uuid,
    version: i64,
}

#[derive(FromQueryResult)]
struct DueWorkPlan {
    id: Uuid,
    tenant_id: Uuid,
}

#[derive(FromQueryResult)]
struct MaintenanceProtectionState {
    resource_id: Uuid,
    status: String,
    effective: bool,
    apply_effect: Option<String>,
}

#[derive(FromQueryResult)]
struct ConflictCandidate {
    maintenance_id: Option<Uuid>,
    resource_id: Option<Uuid>,
    affected_work_plan_id: Option<Uuid>,
    rule_code: String,
    severity: String,
    details: JsonValue,
}

fn statement(db: &impl ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(db.get_database_backend(), sql, values)
}

async fn fetch_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, DbErr> {
    db.query_one_raw(statement(db, sql, values))
        .await?
        .as_ref()
        .map(|row| T::from_query_result(row, ""))
        .transpose()
}

async fn fetch_all<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Vec<T>, DbErr> {
    db.query_all_raw(statement(db, sql, values))
        .await?
        .iter()
        .map(|row| T::from_query_result(row, ""))
        .collect()
}

async fn execute(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<sea_orm::ExecResult, DbErr> {
    db.execute_raw(statement(db, sql, values)).await
}

fn required_text(
    value: &str,
    max: usize,
    message: &'static str,
) -> Result<String, MaintenanceError> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > max {
        return Err(MaintenanceError::Invalid(message));
    }
    Ok(value.to_owned())
}

fn fingerprint(value: &JsonValue) -> Result<String, MaintenanceError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| MaintenanceError::Invalid("request payload cannot be fingerprinted"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn check_version(actual: i64, expected: i64) -> Result<(), MaintenanceError> {
    if expected < 1 || expected != actual {
        return Err(MaintenanceError::Conflict(
            "Maintenance version is stale; reload and retry",
        ));
    }
    Ok(())
}

async fn require_policy(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    action: &str,
    resource_id: Uuid,
) -> Result<(), MaintenanceError> {
    if auth::authorize(db, context, action, Some(resource_id)).await? {
        Ok(())
    } else {
        Err(MaintenanceError::PermissionDenied)
    }
}

async fn lock_work_plan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<WorkPlanLock, MaintenanceError> {
    fetch_one(
        db,
        "SELECT id,status FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?
    .ok_or(MaintenanceError::NotFound)
}

async fn lock_maintenance(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    maintenance_id: Uuid,
) -> Result<HandoverContext, MaintenanceError> {
    fetch_one(
        db,
        "SELECT work_plan_id,resource_id,responsible_principal_id,status,planned_start_at,planned_end_at,actual_started_at,version FROM maintenances WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await?
    .ok_or(MaintenanceError::NotFound)
}

async fn lock_resource(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<(), MaintenanceError> {
    let row: Option<RequestId> = fetch_one(
        db,
        "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), resource_id.into()],
    )
    .await?;
    if row.is_none() {
        return Err(MaintenanceError::NotFound);
    }
    Ok(())
}

async fn ensure_no_operation_lock(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<(), MaintenanceError> {
    let active: Option<RequestId> = fetch_one(
        db,
        "SELECT resource_id AS id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 LIMIT 1",
        vec![tenant_id.into(), resource_id.into()],
    )
    .await?;
    if active.is_some() {
        return Err(MaintenanceError::Conflict(
            "an Operation or Job is running on this Resource; Maintenance can start after it finishes",
        ));
    }
    Ok(())
}

async fn ensure_assignee(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    principal_id: Uuid,
) -> Result<JsonValue, MaintenanceError> {
    let assignment: Option<JsonValueRow> = fetch_one(
        db,
        "SELECT jsonb_build_object('principal_id',a.principal_id,'assignment_kind',a.assignment_kind,'assignment_id',a.id,'assigned_at',a.assigned_at) AS value FROM work_plan_assignments a WHERE a.tenant_id=$1 AND a.work_plan_id=$2 AND a.principal_id=$3 AND a.assignment_kind IN ('assignee','responsible') AND a.ended_at IS NULL ORDER BY CASE a.assignment_kind WHEN 'responsible' THEN 0 ELSE 1 END LIMIT 1",
        vec![tenant_id.into(), work_plan_id.into(), principal_id.into()],
    )
    .await?;
    assignment
        .map(|row| row.value)
        .ok_or(MaintenanceError::Conflict(
            "Maintenance responsible Principal must be a current WorkPlan assignee",
        ))
}

#[derive(FromQueryResult)]
struct JsonValueRow {
    value: JsonValue,
}

async fn validate_work_plan_target(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    resource_id: Uuid,
) -> Result<(), MaintenanceError> {
    let target: Option<RequestId> = fetch_one(
        db,
        "SELECT id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 AND resource_id=$3 AND target_role IN ('target','impacted')",
        vec![tenant_id.into(), work_plan_id.into(), resource_id.into()],
    )
    .await?;
    if target.is_none() {
        return Err(MaintenanceError::Conflict(
            "Maintenance Resource must be a target or impacted Resource of its WorkPlan",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)] // Event audit fields are deliberately explicit at each lifecycle call site.
async fn append_event(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    maintenance_id: Uuid,
    resource_id: Uuid,
    actor: Option<Uuid>,
    event_type: &str,
    metadata: JsonValue,
) -> Result<(), MaintenanceError> {
    execute(
        db,
        "INSERT INTO maintenance_events (tenant_id,work_plan_id,maintenance_id,resource_id,actor_principal_id,event_type,metadata) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![tenant_id.into(),work_plan_id.into(),maintenance_id.into(),resource_id.into(),actor.into(),event_type.to_owned().into(),metadata.clone().into()],
    )
    .await?;
    execute(
        db,
        "INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) VALUES ($1,$2,$3,$4,'maintenance',$5,$6)",
        vec![tenant_id.into(),work_plan_id.into(),actor.into(),format!("maintenance.{event_type}").into(),maintenance_id.into(),metadata.clone().into()],
    )
    .await?;
    auth::append_audit(
        db,
        tenant_id,
        actor,
        Some(resource_id),
        &format!("maintenance.{event_type}"),
        json!({"work_plan_id":work_plan_id,"maintenance_id":maintenance_id,"details":metadata}),
    )
    .await?;
    Ok(())
}

async fn append_outbox(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    maintenance_id: Uuid,
    event_key: String,
    event_type: &str,
    payload: JsonValue,
) -> Result<(), MaintenanceError> {
    jobs::append_outbox_event(
        db,
        tenant_id,
        &event_key,
        event_type,
        "maintenance",
        maintenance_id,
        payload,
    )
    .await?;
    Ok(())
}

async fn fetch_maintenance(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    maintenance_id: Uuid,
) -> Result<Option<Maintenance>, DbErr> {
    fetch_one(
        db,
        "SELECT m.id,m.work_plan_id,m.resource_id,m.planned_start_at,m.planned_end_at,m.actual_started_at,m.actual_ended_at,m.status,m.responsible_principal_id,m.start_confirmed_by_principal_id,m.start_confirmed_at,m.start_assignment_snapshot,m.immediate_start_reason,m.end_confirmed_by_principal_id,m.end_confirmed_at,m.final_result,m.end_reason,m.version,m.created_at,m.updated_at,r.id AS protection_request_id FROM maintenances m LEFT JOIN protection_request_owners o ON o.tenant_id=m.tenant_id AND o.maintenance_owner_root_id=m.id AND o.owner_kind='maintenance' LEFT JOIN protection_requests r ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id WHERE m.tenant_id=$1 AND m.id=$2",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await
}

pub async fn get_maintenance(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    maintenance_id: Uuid,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let maintenance = fetch_maintenance(db, tenant_id, maintenance_id)
        .await?
        .ok_or(MaintenanceError::NotFound)?;
    let participants = fetch_all(
        db,
        "SELECT id,principal_id,added_by_principal_id,added_at,ended_by_principal_id,ended_at,end_reason FROM maintenance_participants WHERE tenant_id=$1 AND maintenance_id=$2 ORDER BY added_at,id",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await?;
    let events = fetch_all(
        db,
        "SELECT id,actor_principal_id,event_type,metadata,created_at FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 ORDER BY created_at,id",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await?;
    let pending_handover = fetch_one(
        db,
        "SELECT id,previous_responsible_principal_id,proposed_responsible_principal_id,proposed_by_principal_id,accepted_by_principal_id,reason,policy_action,emergency,status,requested_at,accepted_at,effective_at FROM maintenance_handovers WHERE tenant_id=$1 AND maintenance_id=$2 AND status='pending'",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await?;
    Ok(MaintenanceDetails {
        maintenance,
        participants,
        events,
        pending_handover,
    })
}

pub async fn list_maintenances(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    status: Option<&str>,
    limit: u64,
    offset: u64,
) -> Result<Vec<Maintenance>, MaintenanceError> {
    let limit = limit.clamp(1, 500) as i64;
    let offset = offset as i64;
    Ok(fetch_all(
        db,
        "SELECT m.id,m.work_plan_id,m.resource_id,m.planned_start_at,m.planned_end_at,m.actual_started_at,m.actual_ended_at,m.status,m.responsible_principal_id,m.start_confirmed_by_principal_id,m.start_confirmed_at,m.start_assignment_snapshot,m.immediate_start_reason,m.end_confirmed_by_principal_id,m.end_confirmed_at,m.final_result,m.end_reason,m.version,m.created_at,m.updated_at,r.id AS protection_request_id FROM maintenances m LEFT JOIN protection_request_owners o ON o.tenant_id=m.tenant_id AND o.maintenance_owner_root_id=m.id AND o.owner_kind='maintenance' LEFT JOIN protection_requests r ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND ($3::text IS NULL OR m.status=$3) ORDER BY m.planned_start_at,m.id LIMIT $4 OFFSET $5",
        vec![tenant_id.into(), work_plan_id.into(), status.map(str::to_owned).into(), limit.into(), offset.into()],
    ).await?)
}

pub async fn create_maintenance(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: CreateMaintenance,
) -> Result<MaintenanceDetails, MaintenanceError> {
    if input.planned_end_at <= input.planned_start_at {
        return Err(MaintenanceError::Invalid(
            "planned_end_at must be later than planned_start_at",
        ));
    }
    let protection_reason = required_text(
        &input.protection_reason,
        500,
        "Protection reason is required (up to 500 characters)",
    )?;
    let details = input
        .details
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if details
        .as_ref()
        .is_some_and(|value| value.chars().count() > 4000)
    {
        return Err(MaintenanceError::Invalid("Protection details are too long"));
    }
    let mut participants = input.participant_principal_ids;
    participants.sort_unstable();
    participants.dedup();
    if participants.len() > 100 || participants.contains(&input.responsible_principal_id) {
        return Err(MaintenanceError::Invalid(
            "participant list is invalid or contains the responsible Principal",
        ));
    }
    let request_fingerprint = fingerprint(&json!({
        "resource_id":input.resource_id,
        "planned_start_at":input.planned_start_at,
        "planned_end_at":input.planned_end_at,
        "responsible_principal_id":input.responsible_principal_id,
        "participant_principal_ids":participants.clone(),
        "protection_reason":protection_reason,
        "details":details
    }))?;
    let tx = db.begin().await?;
    let work_plan = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    if matches!(
        work_plan.status.as_str(),
        "completed" | "cancelled" | "failed"
    ) {
        return Err(MaintenanceError::Conflict(
            "Maintenance cannot be added to a terminal WorkPlan",
        ));
    }
    if let Some(request_id) = input.client_request_id {
        let existing: Option<ExistingMaintenanceRequest> = fetch_one(
            &tx,
            "SELECT id,client_request_fingerprint FROM maintenances WHERE tenant_id=$1 AND work_plan_id=$2 AND client_request_id=$3",
            vec![context.tenant_id.into(), work_plan_id.into(), request_id.into()],
        ).await?;
        if let Some(existing) = existing {
            if existing.client_request_fingerprint.as_deref() != Some(request_fingerprint.as_str())
            {
                return Err(MaintenanceError::Conflict(
                    "client_request_id was already used with a different Maintenance payload",
                ));
            }
            tx.rollback().await?;
            return get_maintenance(db, context.tenant_id, existing.id).await;
        }
    }
    validate_work_plan_target(&tx, context.tenant_id, work_plan_id, input.resource_id).await?;
    let _responsible_snapshot = ensure_assignee(
        &tx,
        context.tenant_id,
        work_plan_id,
        input.responsible_principal_id,
    )
    .await?;
    require_policy(&tx, context, "maintenance:schedule", input.resource_id).await?;
    require_policy(&tx, context, "operations:protect", input.resource_id).await?;
    lock_resource(&tx, context.tenant_id, input.resource_id).await?;
    let maintenance_id = Uuid::new_v4();
    let request_id = Uuid::new_v4();
    let owner_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO maintenance_owner_roots (id,tenant_id,created_by_principal_id) VALUES ($1,$2,$3)",
        vec![maintenance_id.into(),context.tenant_id.into(),context.principal_id.into()],
    ).await?;
    execute(
        &tx,
        "INSERT INTO maintenances (id,tenant_id,work_plan_id,resource_id,planned_start_at,planned_end_at,responsible_principal_id,client_request_id,client_request_fingerprint) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        vec![maintenance_id.into(),context.tenant_id.into(),work_plan_id.into(),input.resource_id.into(),input.planned_start_at.into(),input.planned_end_at.into(),input.responsible_principal_id.into(),input.client_request_id.into(),input.client_request_id.map(|_| request_fingerprint.clone()).into()],
    ).await?;
    execute(
        &tx,
        "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,resource_id,owner_kind,maintenance_owner_root_id) VALUES ($1,$2,$3,$4,'maintenance',$5)",
        vec![owner_id.into(),context.tenant_id.into(),request_id.into(),input.resource_id.into(),maintenance_id.into()],
    ).await?;
    execute(
        &tx,
        "INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,details,created_by_principal_id,effective_from,status) VALUES ($1,$2,$3,$4,'maintenance',$5,$6,$7,$8,$9,$10,clock_timestamp(),'pending_activation')",
        vec![request_id.into(),context.tenant_id.into(),input.resource_id.into(),owner_id.into(),protection::DEFAULT_POLICY_KEY.into(),protection::DEFAULT_POLICY_VERSION.into(),protection::maintenance_policy_snapshot().into(),protection_reason.clone().into(),details.into(),context.principal_id.into()],
    ).await?;
    for principal_id in participants {
        ensure_participant_assignee(&tx, context.tenant_id, work_plan_id, principal_id).await?;
        execute(
            &tx,
            "INSERT INTO maintenance_participants (tenant_id,maintenance_id,principal_id,added_by_principal_id) VALUES ($1,$2,$3,$4)",
            vec![context.tenant_id.into(),maintenance_id.into(),principal_id.into(),context.principal_id.into()],
        ).await?;
    }
    execute(
        &tx,
        "UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), work_plan_id.into()],
    ).await?;
    append_event(
        &tx, context.tenant_id, work_plan_id, maintenance_id, input.resource_id,
        Some(context.principal_id), "created",
        json!({"status":"scheduled","protection_request_id":request_id,"responsible_principal_id":input.responsible_principal_id}),
    ).await?;
    append_outbox(
        &tx, context.tenant_id, maintenance_id,
        format!("maintenance:{maintenance_id}:created:v1"), "maintenance.created",
        json!({"maintenance_id":maintenance_id,"work_plan_id":work_plan_id,"resource_id":input.resource_id,"status":"scheduled"}),
    ).await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

#[derive(FromQueryResult)]
struct ExistingMaintenanceRequest {
    id: Uuid,
    client_request_fingerprint: Option<String>,
}

async fn ensure_participant_assignee(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    principal_id: Uuid,
) -> Result<(), MaintenanceError> {
    let row: Option<RequestId> = fetch_one(
        db,
        "SELECT id FROM work_plan_assignments WHERE tenant_id=$1 AND work_plan_id=$2 AND principal_id=$3 AND assignment_kind IN ('assignee','watcher') AND ended_at IS NULL LIMIT 1",
        vec![tenant_id.into(), work_plan_id.into(), principal_id.into()],
    ).await?;
    if row.is_none() {
        return Err(MaintenanceError::Conflict(
            "Maintenance participant must be a current WorkPlan assignee or watcher",
        ));
    }
    Ok(())
}

async fn lock_maintenance_with_parent(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    maintenance_id: Uuid,
) -> Result<(WorkPlanLock, HandoverContext), MaintenanceError> {
    let reference: Option<HandoverContext> = fetch_one(
        db,
        "SELECT work_plan_id,resource_id,responsible_principal_id,status,planned_start_at,planned_end_at,actual_started_at,version FROM maintenances WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), maintenance_id.into()],
    ).await?;
    let reference = reference.ok_or(MaintenanceError::NotFound)?;
    let work_plan = lock_work_plan(db, tenant_id, reference.work_plan_id).await?;
    let current = lock_maintenance(db, tenant_id, maintenance_id).await?;
    if current.work_plan_id != work_plan.id || current.resource_id != reference.resource_id {
        return Err(MaintenanceError::Conflict(
            "Maintenance parent relationship changed; reload and retry",
        ));
    }
    Ok((work_plan, current))
}

async fn maintenance_request_id(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    maintenance_id: Uuid,
) -> Result<Uuid, MaintenanceError> {
    fetch_one(
        db,
        "SELECT protection_request_id AS id FROM protection_request_owners WHERE tenant_id=$1 AND owner_kind='maintenance' AND maintenance_owner_root_id=$2",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await?
    .map(|row: RequestId| row.id)
    .ok_or(MaintenanceError::Conflict("Maintenance Protection Request is missing"))
}

async fn activate_maintenance_request(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    maintenance_id: Uuid,
) -> Result<Uuid, MaintenanceError> {
    let request_id = maintenance_request_id(db, context.tenant_id, maintenance_id).await?;
    let resource_id = request_resource_id(db, context.tenant_id, request_id).await?;
    require_policy(db, context, "operations:protect", resource_id).await?;
    let updated = execute(
        db,
        "UPDATE protection_requests r SET status='active',activated_by_principal_id=$3,activated_at=clock_timestamp(),version=version+1,updated_at=clock_timestamp() FROM protection_request_owners o WHERE r.tenant_id=$1 AND r.id=$2 AND o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$4 AND r.status='pending_activation' AND r.policy_key=$5 AND r.policy_version=$6 AND (r.expires_at IS NULL OR r.expires_at > clock_timestamp())",
        vec![context.tenant_id.into(),request_id.into(),context.principal_id.into(),maintenance_id.into(),protection::DEFAULT_POLICY_KEY.into(),protection::DEFAULT_POLICY_VERSION.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(MaintenanceError::Conflict(
            "Maintenance Protection Request is not pending or uses an outdated policy snapshot",
        ));
    }
    protection::ensure_action_allowed(db, context.tenant_id, &[resource_id], "operations:protect")
        .await
        .map_err(map_protection_error)?;
    ensure_maintenance_blocks_apply(db, context.tenant_id, maintenance_id, resource_id).await?;
    Ok(request_id)
}

async fn request_resource_id(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    request_id: Uuid,
) -> Result<Uuid, MaintenanceError> {
    fetch_one(
        db,
        "SELECT resource_id AS id FROM protection_requests WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), request_id.into()],
    )
    .await?
    .map(|row: RequestId| row.id)
    .ok_or(MaintenanceError::NotFound)
}

async fn ensure_maintenance_blocks_apply(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    maintenance_id: Uuid,
    resource_id: Uuid,
) -> Result<(), MaintenanceError> {
    let own_request: Option<MaintenanceProtectionState> = fetch_one(
        db,
        "SELECT r.resource_id,r.status,(r.effective_from<=clock_timestamp() AND (r.expires_at IS NULL OR r.expires_at>clock_timestamp())) AS effective,r.policy_snapshot->>'operations:apply' AS apply_effect FROM protection_request_owners o JOIN protection_requests r ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id AND r.protection_owner_id=o.id WHERE o.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
        vec![tenant_id.into(), maintenance_id.into()],
    )
    .await?;
    let Some(own_request) = own_request else {
        return Err(MaintenanceError::Conflict(
            "Maintenance Protection Request is missing",
        ));
    };
    if own_request.resource_id != resource_id
        || own_request.status != "active"
        || !own_request.effective
        || own_request.apply_effect.as_deref() != Some("deny")
    {
        return Err(MaintenanceError::Conflict(
            "Maintenance-owned Protection Request is not active and effective for this Resource",
        ));
    }

    let decision =
        protection::evaluate_action(db, tenant_id, resource_id, "operations:apply").await?;
    if decision.effect != "deny" {
        return Err(MaintenanceError::Conflict(
            "Effective Protection does not deny Operations Apply for this Maintenance Resource",
        ));
    }
    Ok(())
}

async fn release_maintenance_request(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    maintenance_id: Uuid,
    reason: &str,
) -> Result<Uuid, MaintenanceError> {
    let request_id = maintenance_request_id(db, context.tenant_id, maintenance_id).await?;
    let resource_id = request_resource_id(db, context.tenant_id, request_id).await?;
    require_policy(db, context, "operations:protect", resource_id).await?;
    let updated = execute(
        db,
        "UPDATE protection_requests r SET status='released',released_by_principal_id=$3,released_at=clock_timestamp(),release_kind='manual',release_reason=$4,version=version+1,updated_at=clock_timestamp() FROM protection_request_owners o WHERE r.tenant_id=$1 AND r.id=$2 AND o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$5 AND r.status IN ('pending_activation','active')",
        vec![context.tenant_id.into(),request_id.into(),context.principal_id.into(),reason.to_owned().into(),maintenance_id.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(MaintenanceError::Conflict(
            "Maintenance-owned Protection Request is already closed or unavailable",
        ));
    }
    protection::evaluate_action(db, context.tenant_id, resource_id, "operations:apply").await?;
    Ok(request_id)
}

fn map_protection_error(error: OperationsError) -> MaintenanceError {
    match error {
        OperationsError::Invalid(_) => MaintenanceError::Invalid("invalid Protection action"),
        OperationsError::NotFound => MaintenanceError::NotFound,
        OperationsError::PermissionDenied => MaintenanceError::PermissionDenied,
        OperationsError::Conflict(_) => MaintenanceError::Conflict(
            "Resource Protection conflicts with this Maintenance operation",
        ),
        OperationsError::Protected(_, _) => {
            MaintenanceError::Conflict("Effective Protection prevents this Maintenance operation")
        }
        OperationsError::MissingCapability(_) | OperationsError::Adapter(_) => {
            MaintenanceError::Conflict("Maintenance operation is unavailable")
        }
        OperationsError::Database(error) => MaintenanceError::Database(error),
    }
}

pub async fn confirm_start(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    expected_version: i64,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, expected_version)?;
    if current.status != "confirmation_pending" {
        return Err(MaintenanceError::Conflict(
            "Maintenance is not awaiting start confirmation",
        ));
    }
    if current.responsible_principal_id != context.principal_id {
        return Err(MaintenanceError::PermissionDenied);
    }
    let snapshot = ensure_assignee(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        current.responsible_principal_id,
    )
    .await?;
    require_policy(&tx, context, "maintenance:start", current.resource_id).await?;
    require_policy(&tx, context, "operations:protect", current.resource_id).await?;
    lock_resource(&tx, context.tenant_id, current.resource_id).await?;
    ensure_no_operation_lock(&tx, context.tenant_id, current.resource_id).await?;
    let request_id = activate_maintenance_request(&tx, context, maintenance_id).await?;
    let updated = execute(
        &tx,
        "UPDATE maintenances SET status='active',actual_started_at=clock_timestamp(),start_confirmed_by_principal_id=$3,start_confirmed_at=clock_timestamp(),start_assignment_snapshot=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='confirmation_pending' AND version=$5",
        vec![context.tenant_id.into(),maintenance_id.into(),context.principal_id.into(),snapshot.into(),expected_version.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(MaintenanceError::Conflict(
            "Maintenance changed while confirming its start",
        ));
    }
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "started",
        json!({"request_id":request_id,"confirmation":"responsible_assignee"}),
    )
    .await?;
    append_outbox(&tx,context.tenant_id,maintenance_id,format!("maintenance:{maintenance_id}:started:v{}",expected_version+1),"maintenance.started",json!({"maintenance_id":maintenance_id,"work_plan_id":current.work_plan_id,"resource_id":current.resource_id,"request_id":request_id,"emergency":false})).await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn start_immediately(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: ExpectedVersion,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(
        input.reason.as_deref().unwrap_or(""),
        2000,
        "Emergency start reason is required",
    )?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending"
    ) {
        return Err(MaintenanceError::Conflict(
            "Only Scheduled or Confirmation Pending Maintenance can start immediately",
        ));
    }
    let snapshot = ensure_assignee(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        current.responsible_principal_id,
    )
    .await?;
    require_policy(
        &tx,
        context,
        "maintenance:start_immediately",
        current.resource_id,
    )
    .await?;
    require_policy(&tx, context, "operations:protect", current.resource_id).await?;
    lock_resource(&tx, context.tenant_id, current.resource_id).await?;
    ensure_no_operation_lock(&tx, context.tenant_id, current.resource_id).await?;
    let request_id = activate_maintenance_request(&tx, context, maintenance_id).await?;
    let updated = execute(
        &tx,
        "UPDATE maintenances SET status='active',actual_started_at=clock_timestamp(),start_confirmed_by_principal_id=$3,start_confirmed_at=clock_timestamp(),start_assignment_snapshot=$4,immediate_start_reason=$5,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('scheduled','confirmation_pending') AND version=$6",
        vec![context.tenant_id.into(),maintenance_id.into(),context.principal_id.into(),snapshot.into(),reason.clone().into(),input.expected_version.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(MaintenanceError::Conflict(
            "Maintenance changed while starting immediately",
        ));
    }
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "started_immediately",
        json!({"request_id":request_id,"reason":reason}),
    )
    .await?;
    append_outbox(&tx,context.tenant_id,maintenance_id,format!("maintenance:{maintenance_id}:started:v{}",input.expected_version+1),"maintenance.started",json!({"maintenance_id":maintenance_id,"work_plan_id":current.work_plan_id,"resource_id":current.resource_id,"request_id":request_id,"emergency":true})).await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn confirm_end(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: ConfirmEnd,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let result = required_text(&input.result, 4000, "Maintenance result is required")?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(current.status.as_str(), "active" | "interrupted") {
        return Err(MaintenanceError::Conflict(
            "Only Active or Interrupted Maintenance can be completed",
        ));
    }
    require_policy(&tx, context, "maintenance:end", current.resource_id).await?;
    lock_resource(&tx, context.tenant_id, current.resource_id).await?;
    let pending: Option<RequestId> = fetch_one(
        &tx,
        "SELECT id FROM maintenance_handovers WHERE tenant_id=$1 AND maintenance_id=$2 AND status='pending'",
        vec![context.tenant_id.into(),maintenance_id.into()],
    ).await?;
    let released_request =
        release_maintenance_request(&tx, context, maintenance_id, "Maintenance completed").await?;
    let updated = execute(
        &tx,
        "UPDATE maintenances SET status='completed',actual_ended_at=clock_timestamp(),end_confirmed_by_principal_id=$3,end_confirmed_at=clock_timestamp(),final_result=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('active','interrupted') AND version=$5",
        vec![context.tenant_id.into(),maintenance_id.into(),context.principal_id.into(),result.clone().into(),input.expected_version.into()],
    ).await?;
    if updated.rows_affected() != 1 {
        return Err(MaintenanceError::Conflict(
            "Maintenance changed while ending",
        ));
    }
    if let Some(handover_id) = pending {
        cancel_pending_handover(
            &tx,
            context,
            current.work_plan_id,
            maintenance_id,
            current.resource_id,
            handover_id.id,
            "Maintenance ended before handover acceptance",
        )
        .await?;
    }
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "completed",
        json!({"request_id":released_request,"result":result}),
    )
    .await?;
    append_outbox(&tx,context.tenant_id,maintenance_id,format!("maintenance:{maintenance_id}:completed:v{}",input.expected_version+1),"maintenance.completed",json!({"maintenance_id":maintenance_id,"work_plan_id":current.work_plan_id,"resource_id":current.resource_id,"request_id":released_request})).await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn interrupt(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: ExpectedVersion,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(
        input.reason.as_deref().unwrap_or(""),
        2000,
        "Interruption reason is required",
    )?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if current.status != "active" {
        return Err(MaintenanceError::Conflict(
            "Only Active Maintenance can be interrupted",
        ));
    }
    require_policy(&tx, context, "maintenance:interrupt", current.resource_id).await?;
    execute(&tx,"UPDATE maintenances SET status='interrupted',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='active' AND version=$3",vec![context.tenant_id.into(),maintenance_id.into(),input.expected_version.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "interrupted",
        json!({"reason":reason,"protection_retained":true}),
    )
    .await?;
    append_outbox(
        &tx,
        context.tenant_id,
        maintenance_id,
        format!(
            "maintenance:{maintenance_id}:interrupted:v{}",
            input.expected_version + 1
        ),
        "maintenance.interrupted",
        json!({"maintenance_id":maintenance_id,"reason":reason,"protection_retained":true}),
    )
    .await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn resume(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    expected_version: i64,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, expected_version)?;
    if current.status != "interrupted" {
        return Err(MaintenanceError::Conflict(
            "Only Interrupted Maintenance can be resumed",
        ));
    }
    require_policy(&tx, context, "maintenance:resume", current.resource_id).await?;
    require_policy(&tx, context, "operations:protect", current.resource_id).await?;
    lock_resource(&tx, context.tenant_id, current.resource_id).await?;
    ensure_no_operation_lock(&tx, context.tenant_id, current.resource_id).await?;
    protection::ensure_action_allowed(
        &tx,
        context.tenant_id,
        &[current.resource_id],
        "operations:protect",
    )
    .await
    .map_err(map_protection_error)?;
    ensure_maintenance_blocks_apply(&tx, context.tenant_id, maintenance_id, current.resource_id)
        .await?;
    execute(&tx,"UPDATE maintenances SET status='active',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='interrupted' AND version=$3",vec![context.tenant_id.into(),maintenance_id.into(),expected_version.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "resumed",
        json!({"protection_retained":true}),
    )
    .await?;
    append_outbox(
        &tx,
        context.tenant_id,
        maintenance_id,
        format!(
            "maintenance:{maintenance_id}:resumed:v{}",
            expected_version + 1
        ),
        "maintenance.resumed",
        json!({"maintenance_id":maintenance_id,"protection_retained":true}),
    )
    .await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn cancel(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: ExpectedVersion,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(
        input.reason.as_deref().unwrap_or(""),
        2000,
        "Maintenance cancellation reason is required",
    )?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending" | "interrupted"
    ) {
        return Err(MaintenanceError::Conflict(
            "Maintenance cannot be cancelled in its current state",
        ));
    }
    require_policy(&tx, context, "maintenance:cancel", current.resource_id).await?;
    lock_resource(&tx, context.tenant_id, current.resource_id).await?;
    let request_id = release_maintenance_request(&tx, context, maintenance_id, &reason).await?;
    let pending: Option<RequestId> = fetch_one(&tx,"SELECT id FROM maintenance_handovers WHERE tenant_id=$1 AND maintenance_id=$2 AND status='pending'",vec![context.tenant_id.into(),maintenance_id.into()]).await?;
    execute(&tx,"UPDATE maintenances SET status='cancelled',end_reason=$3,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('scheduled','confirmation_pending','interrupted') AND version=$4",vec![context.tenant_id.into(),maintenance_id.into(),reason.clone().into(),input.expected_version.into()]).await?;
    if let Some(handover_id) = pending {
        cancel_pending_handover(
            &tx,
            context,
            current.work_plan_id,
            maintenance_id,
            current.resource_id,
            handover_id.id,
            "Maintenance was cancelled",
        )
        .await?;
    }
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "cancelled",
        json!({"reason":reason,"request_id":request_id}),
    )
    .await?;
    append_outbox(
        &tx,
        context.tenant_id,
        maintenance_id,
        format!(
            "maintenance:{maintenance_id}:cancelled:v{}",
            input.expected_version + 1
        ),
        "maintenance.cancelled",
        json!({"maintenance_id":maintenance_id,"reason":reason,"request_id":request_id}),
    )
    .await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn mark_missed(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: ExpectedVersion,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(
        input.reason.as_deref().unwrap_or(""),
        2000,
        "Reason is required to mark Maintenance missed",
    )?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if current.status != "confirmation_pending" {
        return Err(MaintenanceError::Conflict(
            "Only Confirmation Pending Maintenance can be marked missed",
        ));
    }
    require_policy(&tx, context, "maintenance:missed", current.resource_id).await?;
    lock_resource(&tx, context.tenant_id, current.resource_id).await?;
    let request_id = release_maintenance_request(&tx, context, maintenance_id, &reason).await?;
    let pending: Option<RequestId> = fetch_one(
        &tx,
        "SELECT id FROM maintenance_handovers WHERE tenant_id=$1 AND maintenance_id=$2 AND status='pending'",
        vec![context.tenant_id.into(), maintenance_id.into()],
    )
    .await?;
    execute(&tx,"UPDATE maintenances SET status='missed',end_reason=$3,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='confirmation_pending' AND version=$4",vec![context.tenant_id.into(),maintenance_id.into(),reason.clone().into(),input.expected_version.into()]).await?;
    if let Some(handover_id) = pending {
        cancel_pending_handover(
            &tx,
            context,
            current.work_plan_id,
            maintenance_id,
            current.resource_id,
            handover_id.id,
            "Maintenance was marked missed",
        )
        .await?;
    }
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "missed",
        json!({"reason":reason,"request_id":request_id}),
    )
    .await?;
    append_outbox(
        &tx,
        context.tenant_id,
        maintenance_id,
        format!(
            "maintenance:{maintenance_id}:missed:v{}",
            input.expected_version + 1
        ),
        "maintenance.missed",
        json!({"maintenance_id":maintenance_id,"reason":reason,"request_id":request_id}),
    )
    .await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn reschedule(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: Reschedule,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(&input.reason, 2000, "Reschedule reason is required")?;
    if input.planned_end_at <= input.planned_start_at {
        return Err(MaintenanceError::Invalid(
            "planned_end_at must be later than planned_start_at",
        ));
    }
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending" | "active" | "interrupted"
    ) {
        return Err(MaintenanceError::Conflict(
            "Terminal Maintenance cannot be rescheduled",
        ));
    }
    if current.actual_started_at.is_some() && input.planned_start_at != current.planned_start_at {
        return Err(MaintenanceError::Conflict(
            "The planned start time is immutable after Maintenance has started",
        ));
    }
    require_policy(&tx, context, "maintenance:reschedule", current.resource_id).await?;
    let next_status = if current.status == "confirmation_pending" {
        "scheduled"
    } else {
        current.status.as_str()
    };
    execute(
        &tx,
        "INSERT INTO maintenance_schedule_changes (tenant_id,maintenance_id,previous_planned_start_at,previous_planned_end_at,new_planned_start_at,new_planned_end_at,previous_version,new_version,changed_by_principal_id,reason) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        vec![context.tenant_id.into(),maintenance_id.into(),current.planned_start_at.into(),current.planned_end_at.into(),input.planned_start_at.into(),input.planned_end_at.into(),input.expected_version.into(),(input.expected_version+1).into(),context.principal_id.into(),reason.clone().into()],
    ).await?;
    execute(
        &tx,
        "UPDATE maintenances SET planned_start_at=$3,planned_end_at=$4,status=$5,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND version=$6",
        vec![context.tenant_id.into(),maintenance_id.into(),input.planned_start_at.into(),input.planned_end_at.into(),next_status.into(),input.expected_version.into()],
    ).await?;
    append_event(&tx,context.tenant_id,current.work_plan_id,maintenance_id,current.resource_id,Some(context.principal_id),"rescheduled",json!({"planned_start_at":input.planned_start_at,"planned_end_at":input.planned_end_at,"reason":reason,"status":next_status})).await?;
    append_outbox(&tx,context.tenant_id,maintenance_id,format!("maintenance:{maintenance_id}:rescheduled:v{}",input.expected_version+1),"maintenance.rescheduled",json!({"maintenance_id":maintenance_id,"planned_start_at":input.planned_start_at,"planned_end_at":input.planned_end_at,"status":next_status})).await?;
    tx.commit().await?;
    refresh_work_plan_conflicts_best_effort(db, context.tenant_id, current.work_plan_id).await;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn add_participant(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: AddParticipant,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending" | "active" | "interrupted"
    ) {
        return Err(MaintenanceError::Conflict(
            "Participants cannot be changed after Maintenance is terminal",
        ));
    }
    require_policy(
        &tx,
        context,
        "maintenance:participants",
        current.resource_id,
    )
    .await?;
    ensure_participant_assignee(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        input.principal_id,
    )
    .await?;
    execute(&tx,"INSERT INTO maintenance_participants (tenant_id,maintenance_id,principal_id,added_by_principal_id) VALUES ($1,$2,$3,$4)",vec![context.tenant_id.into(),maintenance_id.into(),input.principal_id.into(),context.principal_id.into()]).await?;
    execute(&tx,"UPDATE maintenances SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),maintenance_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "participant_added",
        json!({"principal_id":input.principal_id}),
    )
    .await?;
    append_outbox(
        &tx,
        context.tenant_id,
        maintenance_id,
        format!(
            "maintenance:{maintenance_id}:participant-added:{}",
            input.principal_id
        ),
        "maintenance.participant_added",
        json!({"maintenance_id":maintenance_id,"principal_id":input.principal_id}),
    )
    .await?;
    tx.commit().await?;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn remove_participant(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    principal_id: Uuid,
    input: RemoveParticipant,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(
        &input.reason,
        1000,
        "Participant removal reason is required",
    )?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending" | "active" | "interrupted"
    ) {
        return Err(MaintenanceError::Conflict(
            "Participants cannot be changed after Maintenance is terminal",
        ));
    }
    require_policy(
        &tx,
        context,
        "maintenance:participants",
        current.resource_id,
    )
    .await?;
    let updated = execute(&tx,"UPDATE maintenance_participants SET ended_by_principal_id=$4,ended_at=clock_timestamp(),end_reason=$5 WHERE tenant_id=$1 AND maintenance_id=$2 AND principal_id=$3 AND ended_at IS NULL",vec![context.tenant_id.into(),maintenance_id.into(),principal_id.into(),context.principal_id.into(),reason.clone().into()]).await?;
    if updated.rows_affected() != 1 {
        return Err(MaintenanceError::NotFound);
    }
    execute(&tx,"UPDATE maintenances SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),maintenance_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        maintenance_id,
        current.resource_id,
        Some(context.principal_id),
        "participant_removed",
        json!({"principal_id":principal_id,"reason":reason}),
    )
    .await?;
    append_outbox(
        &tx,
        context.tenant_id,
        maintenance_id,
        format!(
            "maintenance:{maintenance_id}:participant-removed:{}:v{}",
            principal_id,
            input.expected_version + 1
        ),
        "maintenance.participant_removed",
        json!({"maintenance_id":maintenance_id,"principal_id":principal_id,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn propose_handover(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    input: ProposeHandover,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let reason = required_text(&input.reason, 2000, "Handover reason is required")?;
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending" | "active" | "interrupted"
    ) {
        return Err(MaintenanceError::Conflict(
            "Terminal Maintenance cannot be handed over",
        ));
    }
    if current.responsible_principal_id == input.proposed_responsible_principal_id {
        return Err(MaintenanceError::Invalid(
            "The proposed responsible Principal is already responsible",
        ));
    }
    let proposed_snapshot = ensure_assignee(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        input.proposed_responsible_principal_id,
    )
    .await?;
    let pending: Option<RequestId> = fetch_one(&tx,"SELECT id FROM maintenance_handovers WHERE tenant_id=$1 AND maintenance_id=$2 AND status='pending'",vec![context.tenant_id.into(),maintenance_id.into()]).await?;
    if pending.is_some() {
        return Err(MaintenanceError::Conflict(
            "A Maintenance handover is already awaiting acceptance",
        ));
    }
    let policy_action = if auth::authorize(
        &tx,
        context,
        "maintenance:handover",
        Some(current.resource_id),
    )
    .await?
    {
        "maintenance:handover"
    } else if auth::authorize(&tx, context, "workplans:assign", Some(current.resource_id)).await? {
        "workplans:assign"
    } else {
        return Err(MaintenanceError::PermissionDenied);
    };
    let assignment_snapshot: JsonValue = fetch_one(
        &tx,
        "SELECT jsonb_build_object('assignments',COALESCE(jsonb_agg(jsonb_build_object('principal_id',a.principal_id,'assignment_kind',a.assignment_kind,'assignment_id',a.id,'assigned_at',a.assigned_at) ORDER BY a.principal_id,a.id),'[]'::jsonb)) AS value FROM work_plan_assignments a WHERE a.tenant_id=$1 AND a.work_plan_id=$2 AND a.ended_at IS NULL",
        vec![context.tenant_id.into(),current.work_plan_id.into()],
    ).await?.map(|row:JsonValueRow|row.value).unwrap_or_else(||json!({"assignments":[]}));
    let handover_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO maintenance_handovers (id,tenant_id,maintenance_id,work_plan_id,resource_id,previous_responsible_principal_id,proposed_responsible_principal_id,proposed_by_principal_id,reason,policy_action,policy_allowed,assignment_snapshot,emergency) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,true,$11,$12)",
        vec![handover_id.into(),context.tenant_id.into(),maintenance_id.into(),current.work_plan_id.into(),current.resource_id.into(),current.responsible_principal_id.into(),input.proposed_responsible_principal_id.into(),context.principal_id.into(),reason.clone().into(),policy_action.into(),assignment_snapshot.clone().into(),input.emergency.into()],
    ).await?;
    execute(
        &tx,
        "INSERT INTO maintenance_handover_events (tenant_id,maintenance_id,handover_id,work_plan_id,resource_id,actor_principal_id,event_type,metadata) VALUES ($1,$2,$3,$4,$5,$6,'proposed',$7)",
        vec![context.tenant_id.into(),maintenance_id.into(),handover_id.into(),current.work_plan_id.into(),current.resource_id.into(),context.principal_id.into(),json!({"previous_responsible_principal_id":current.responsible_principal_id,"proposed_responsible_principal_id":input.proposed_responsible_principal_id,"reason":reason,"policy_action":policy_action,"policy_allowed":true,"assignment_snapshot":assignment_snapshot,"emergency":input.emergency,"proposed_assignment":proposed_snapshot}).into()],
    ).await?;
    execute(&tx,"UPDATE maintenances SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND version=$3",vec![context.tenant_id.into(),maintenance_id.into(),input.expected_version.into()]).await?;
    append_event(&tx,context.tenant_id,current.work_plan_id,maintenance_id,current.resource_id,Some(context.principal_id),"handover_proposed",json!({"handover_id":handover_id,"previous_responsible_principal_id":current.responsible_principal_id,"proposed_responsible_principal_id":input.proposed_responsible_principal_id,"reason":reason,"policy_action":policy_action,"emergency":input.emergency})).await?;
    append_outbox(&tx,context.tenant_id,maintenance_id,format!("maintenance:{maintenance_id}:handover-proposed:{handover_id}"),"maintenance.handover_proposed",json!({"maintenance_id":maintenance_id,"handover_id":handover_id,"proposed_responsible_principal_id":input.proposed_responsible_principal_id})).await?;
    tx.commit().await?;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

pub async fn accept_handover(
    db: &DatabaseConnection,
    context: &AuthContext,
    maintenance_id: Uuid,
    handover_id: Uuid,
    expected_version: i64,
) -> Result<MaintenanceDetails, MaintenanceError> {
    let tx = db.begin().await?;
    let (_work_plan, current) =
        lock_maintenance_with_parent(&tx, context.tenant_id, maintenance_id).await?;
    check_version(current.version, expected_version)?;
    let handover: Option<MaintenanceHandover> = fetch_one(
        &tx,
        "SELECT id,previous_responsible_principal_id,proposed_responsible_principal_id,proposed_by_principal_id,accepted_by_principal_id,reason,policy_action,emergency,status,requested_at,accepted_at,effective_at FROM maintenance_handovers WHERE tenant_id=$1 AND maintenance_id=$2 AND id=$3 AND status='pending' FOR UPDATE",
        vec![context.tenant_id.into(),maintenance_id.into(),handover_id.into()],
    ).await?;
    let handover = handover.ok_or(MaintenanceError::NotFound)?;
    if handover.proposed_responsible_principal_id != context.principal_id {
        return Err(MaintenanceError::PermissionDenied);
    }
    if !matches!(
        current.status.as_str(),
        "scheduled" | "confirmation_pending" | "active" | "interrupted"
    ) {
        return Err(MaintenanceError::Conflict(
            "Maintenance is no longer available for handover",
        ));
    }
    require_policy(
        &tx,
        context,
        "maintenance:handover_accept",
        current.resource_id,
    )
    .await?;
    let assignment_snapshot = ensure_assignee(
        &tx,
        context.tenant_id,
        current.work_plan_id,
        context.principal_id,
    )
    .await?;
    execute(
        &tx,
        "UPDATE maintenance_handovers SET status='accepted',accepted_by_principal_id=$4,accepted_at=clock_timestamp(),effective_at=clock_timestamp() WHERE tenant_id=$1 AND maintenance_id=$2 AND id=$3 AND status='pending'",
        vec![context.tenant_id.into(),maintenance_id.into(),handover_id.into(),context.principal_id.into()],
    ).await?;
    execute(
        &tx,
        "UPDATE maintenances SET responsible_principal_id=$3,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND responsible_principal_id=$4 AND version=$5",
        vec![context.tenant_id.into(),maintenance_id.into(),context.principal_id.into(),handover.previous_responsible_principal_id.into(),expected_version.into()],
    ).await?;
    execute(
        &tx,
        "INSERT INTO maintenance_handover_events (tenant_id,maintenance_id,handover_id,work_plan_id,resource_id,actor_principal_id,event_type,metadata) VALUES ($1,$2,$3,$4,$5,$6,'accepted',$7)",
        vec![context.tenant_id.into(),maintenance_id.into(),handover_id.into(),current.work_plan_id.into(),current.resource_id.into(),context.principal_id.into(),json!({"previous_responsible_principal_id":handover.previous_responsible_principal_id,"new_responsible_principal_id":context.principal_id,"assignment_snapshot":assignment_snapshot,"accepted_at":"database_clock"}).into()],
    ).await?;
    append_event(&tx,context.tenant_id,current.work_plan_id,maintenance_id,current.resource_id,Some(context.principal_id),"handover_accepted",json!({"handover_id":handover_id,"previous_responsible_principal_id":handover.previous_responsible_principal_id,"new_responsible_principal_id":context.principal_id})).await?;
    append_outbox(&tx,context.tenant_id,maintenance_id,format!("maintenance:{maintenance_id}:handover-accepted:{handover_id}"),"maintenance.handover_accepted",json!({"maintenance_id":maintenance_id,"handover_id":handover_id,"responsible_principal_id":context.principal_id})).await?;
    tx.commit().await?;
    get_maintenance(db, context.tenant_id, maintenance_id).await
}

async fn cancel_pending_handover(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    work_plan_id: Uuid,
    maintenance_id: Uuid,
    resource_id: Uuid,
    handover_id: Uuid,
    reason: &str,
) -> Result<(), MaintenanceError> {
    let updated = execute(
        db,
        "UPDATE maintenance_handovers SET status='cancelled' WHERE tenant_id=$1 AND maintenance_id=$2 AND id=$3 AND status='pending'",
        vec![context.tenant_id.into(),maintenance_id.into(),handover_id.into()],
    ).await?;
    if updated.rows_affected() == 1 {
        execute(
            db,
            "INSERT INTO maintenance_handover_events (tenant_id,maintenance_id,handover_id,work_plan_id,resource_id,actor_principal_id,event_type,metadata) VALUES ($1,$2,$3,$4,$5,$6,'cancelled',$7)",
            vec![context.tenant_id.into(),maintenance_id.into(),handover_id.into(),work_plan_id.into(),resource_id.into(),context.principal_id.into(),json!({"reason":reason}).into()],
        ).await?;
        auth::append_audit(
            db,
            context.tenant_id,
            Some(context.principal_id),
            Some(resource_id),
            "maintenance.handover_cancelled",
            json!({"maintenance_id":maintenance_id,"handover_id":handover_id,"reason":reason}),
        )
        .await?;
        append_outbox(
            db,
            context.tenant_id,
            maintenance_id,
            format!("maintenance:{maintenance_id}:handover-cancelled:{handover_id}"),
            "maintenance.handover_cancelled",
            json!({"maintenance_id":maintenance_id,"handover_id":handover_id,"reason":reason}),
        )
        .await?;
    }
    Ok(())
}

/// Claim due reservations with database row locks. Multiple Core instances
/// converge on one confirmation_pending transition and one Outbox event.
pub async fn process_due_maintenances(db: &DatabaseConnection) -> Result<usize, MaintenanceError> {
    let tx = db.begin().await?;
    // Lock all eligible parent WorkPlans in ascending order first. Each
    // Maintenance row is then locked below, preserving WP -> Maintenance.
    let due_work_plans: Vec<DueWorkPlan> = fetch_all(
        &tx,
        "SELECT wp.id,wp.tenant_id FROM work_plans wp WHERE wp.status NOT IN ('completed','cancelled','failed') AND EXISTS (SELECT 1 FROM maintenances m WHERE m.tenant_id=wp.tenant_id AND m.work_plan_id=wp.id AND m.status='scheduled' AND m.planned_start_at<=clock_timestamp()) ORDER BY wp.id LIMIT 100 FOR UPDATE OF wp SKIP LOCKED",
        vec![],
    ).await?;
    let mut transitioned = 0;
    let mut affected_work_plans = Vec::new();
    for work_plan in due_work_plans {
        let due: Vec<DueMaintenance> = fetch_all(
            &tx,
            "SELECT id,tenant_id,work_plan_id,resource_id,version FROM maintenances WHERE tenant_id=$1 AND work_plan_id=$2 AND status='scheduled' AND planned_start_at<=clock_timestamp() ORDER BY id FOR UPDATE SKIP LOCKED",
            vec![work_plan.tenant_id.into(),work_plan.id.into()],
        ).await?;
        for row in due {
            let updated = execute(
                &tx,
                "UPDATE maintenances SET status='confirmation_pending',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='scheduled' AND planned_start_at<=clock_timestamp() AND version=$3",
                vec![row.tenant_id.into(),row.id.into(),row.version.into()],
            ).await?;
            if updated.rows_affected() == 0 {
                continue;
            }
            append_event(
                &tx,
                row.tenant_id,
                row.work_plan_id,
                row.id,
                row.resource_id,
                None,
                "confirmation_requested",
                json!({"status":"confirmation_pending","planned_start_due":true}),
            )
            .await?;
            append_outbox(&tx,row.tenant_id,row.id,format!("maintenance:{}:confirmation-pending:v{}",row.id,row.version+1),"maintenance.confirmation_requested",json!({"maintenance_id":row.id,"work_plan_id":row.work_plan_id,"resource_id":row.resource_id,"status":"confirmation_pending"})).await?;
            affected_work_plans.push((row.tenant_id, row.work_plan_id));
            transitioned += 1;
        }
    }
    tx.commit().await?;

    affected_work_plans.sort_unstable();
    affected_work_plans.dedup();
    for (tenant_id, work_plan_id) in affected_work_plans {
        refresh_work_plan_conflicts_best_effort(db, tenant_id, work_plan_id).await;
    }

    Ok(transitioned)
}

pub fn start_due_worker(db: DatabaseConnection) {
    tokio::spawn(async move {
        loop {
            match process_due_maintenances(&db).await {
                Ok(count) if count > 0 => tracing::info!(
                    count,
                    "Maintenance reservations moved to confirmation_pending"
                ),
                Ok(_) => {}
                Err(error) => tracing::error!(%error, "Maintenance due-state processing failed"),
            }
            sleep(Duration::from_secs(15)).await;
        }
    });
}

/// Refreshes the warning-only WorkPlan conflict projection. Conflicts never
/// reject the operation which caused their reevaluation.
pub async fn refresh_work_plan_conflicts(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<Vec<MaintenanceConflict>, MaintenanceError> {
    let tx = db.begin().await?;
    let _ = lock_work_plan(&tx, tenant_id, work_plan_id).await?;
    refresh_work_plan_conflicts_in(&tx, tenant_id, work_plan_id).await?;
    tx.commit().await?;
    list_work_plan_conflicts(db, tenant_id, work_plan_id).await
}

/// Refresh the warning-only conflict projection after the owning operation
/// has committed. A refresh failure must not turn a successful Maintenance
/// lifecycle transition into an apparent failure.
async fn refresh_work_plan_conflicts_best_effort(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) {
    if let Err(error) = refresh_work_plan_conflicts(db, tenant_id, work_plan_id).await {
        tracing::warn!(
            %error,
            %tenant_id,
            %work_plan_id,
            "Maintenance conflict refresh failed; committed lifecycle change remains successful"
        );
    }
}

async fn refresh_work_plan_conflicts_in(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<(), MaintenanceError> {
    let candidates: Vec<ConflictCandidate> = fetch_all(db, r#"
        WITH current_wp AS (
            SELECT id,planned_start_at,planned_end_at FROM work_plans
            WHERE tenant_id=$1 AND id=$2
        ), current_targets AS (
            SELECT resource_id,target_role FROM work_plan_resource_targets
            WHERE tenant_id=$1 AND work_plan_id=$2
        ), candidates AS (
            SELECT NULL::uuid AS maintenance_id,t.resource_id,other.id AS affected_work_plan_id,
                   'resource_workplan_overlap'::text AS rule_code,'warning'::text AS severity,
                   jsonb_build_object('other_work_plan_id',other.id,'other_status',other.status,'resource_id',t.resource_id) AS details
            FROM current_wp wp JOIN current_targets t ON true
            JOIN work_plan_resource_targets ot ON ot.tenant_id=$1 AND ot.resource_id=t.resource_id AND ot.work_plan_id<>$2
              AND ot.target_role IN ('target','impacted') AND t.target_role IN ('target','impacted')
            JOIN work_plans other ON other.tenant_id=ot.tenant_id AND other.id=ot.work_plan_id
            WHERE wp.planned_start_at IS NOT NULL AND wp.planned_end_at IS NOT NULL
              AND other.planned_start_at IS NOT NULL AND other.planned_end_at IS NOT NULL
              AND wp.planned_start_at < other.planned_end_at AND other.planned_start_at < wp.planned_end_at
              AND other.status NOT IN ('completed','cancelled','failed')
            UNION ALL
            SELECT own.id,own.resource_id,other.work_plan_id,'maintenance_window_overlap','warning',
                   jsonb_build_object('other_maintenance_id',other.id,'other_work_plan_id',other.work_plan_id,'resource_id',own.resource_id)
            FROM maintenances own JOIN maintenances other
              ON other.tenant_id=own.tenant_id AND other.resource_id=own.resource_id AND other.id<>own.id
             AND other.status IN ('scheduled','confirmation_pending','active','interrupted')
             AND own.planned_start_at < other.planned_end_at AND other.planned_start_at < own.planned_end_at
            WHERE own.tenant_id=$1 AND own.work_plan_id=$2
              AND own.status IN ('scheduled','confirmation_pending','active','interrupted')
            UNION ALL
            SELECT NULL::uuid,NULL::uuid,other.id,'assignee_schedule_overlap','warning',
                   jsonb_build_object('principal_id',a.principal_id,'other_work_plan_id',other.id)
            FROM current_wp wp JOIN work_plan_assignments a
              ON a.tenant_id=$1 AND a.work_plan_id=$2 AND a.ended_at IS NULL
             AND a.assignment_kind IN ('assignee','responsible')
            JOIN work_plan_assignments oa ON oa.tenant_id=a.tenant_id AND oa.principal_id=a.principal_id
              AND oa.work_plan_id<>a.work_plan_id AND oa.ended_at IS NULL
              AND oa.assignment_kind IN ('assignee','responsible')
            JOIN work_plans other ON other.tenant_id=oa.tenant_id AND other.id=oa.work_plan_id
            WHERE wp.planned_start_at IS NOT NULL AND wp.planned_end_at IS NOT NULL
              AND other.planned_start_at IS NOT NULL AND other.planned_end_at IS NOT NULL
              AND wp.planned_start_at < other.planned_end_at AND other.planned_start_at < wp.planned_end_at
              AND other.status NOT IN ('completed','cancelled','failed')
            UNION ALL
            SELECT NULL::uuid,ct.resource_id,ot.work_plan_id,'target_impact_overlap','info',
                   jsonb_build_object('current_role',ct.target_role,'other_role',ot.target_role,'other_work_plan_id',ot.work_plan_id,'resource_id',ct.resource_id)
            FROM current_targets ct JOIN work_plan_resource_targets ot
              ON ot.tenant_id=$1 AND ot.resource_id=ct.resource_id AND ot.work_plan_id<>$2
             AND ((ct.target_role IN ('impacted','dependency') AND ot.target_role='target')
                  OR (ct.target_role='target' AND ot.target_role IN ('impacted','dependency')))
            JOIN work_plans other ON other.tenant_id=ot.tenant_id AND other.id=ot.work_plan_id
            WHERE other.status NOT IN ('completed','cancelled','failed')
            UNION ALL
            SELECT m.id,m.resource_id,NULL::uuid,'overdue_confirmation','critical_warning',
                   jsonb_build_object('planned_start_at',m.planned_start_at,'status',m.status)
            FROM maintenances m WHERE m.tenant_id=$1 AND m.work_plan_id=$2
              AND m.status='confirmation_pending' AND m.planned_start_at<=clock_timestamp()
            UNION ALL
            SELECT m.id,t.resource_id,NULL::uuid,'effective_protection',
                   CASE WHEN r.policy_snapshot->>'operations:apply'='deny' THEN 'critical_warning' ELSE 'warning' END,
                   jsonb_build_object('request_id',r.id,'owner_kind',o.owner_kind,'owner_id',COALESCE(o.work_plan_id,o.maintenance_owner_root_id,o.manual_protection_source_id),'protection_kind',r.protection_kind,'reason',r.reason)
            FROM current_targets t
            LEFT JOIN LATERAL (
                SELECT m.id FROM maintenances m
                WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=t.resource_id
                  AND m.status IN ('scheduled','confirmation_pending','active','interrupted')
                ORDER BY m.id LIMIT 1
            ) m ON true
            JOIN protection_requests r ON r.tenant_id=$1 AND r.resource_id=t.resource_id AND r.status='active'
              AND r.effective_from<=clock_timestamp() AND (r.expires_at IS NULL OR r.expires_at>clock_timestamp())
            JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id
            WHERE r.policy_snapshot->>'operations:apply' IN ('deny','warn')
            UNION ALL
            SELECT m.id,t.resource_id,NULL::uuid,'resource_execution_owner','critical_warning',
                   jsonb_build_object('owner_kind',l.owner_kind,'job_id',l.job_id,'job_attempt_number',l.job_attempt_number,'job_generation',l.job_generation,'operation_plan_id',l.operation_plan_id,'run_id',l.operation_run_id,'work_plan_id',l.work_plan_id,'task_id',l.task_id,'ownership_generation',l.ownership_generation,'lease_expires_at',l.lease_expires_at,'ownership_state',l.state)
            FROM current_targets t
            LEFT JOIN LATERAL (
                SELECT m.id FROM maintenances m
                WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=t.resource_id
                  AND m.status IN ('scheduled','confirmation_pending','active','interrupted')
                ORDER BY m.id LIMIT 1
            ) m ON true
            JOIN resource_execution_ownerships l
              ON l.tenant_id=$1 AND l.resource_id=t.resource_id
        )
        SELECT maintenance_id,resource_id,affected_work_plan_id,rule_code,severity,details
        FROM candidates ORDER BY rule_code,resource_id NULLS LAST,affected_work_plan_id NULLS LAST,maintenance_id NULLS LAST
    "#,vec![tenant_id.into(),work_plan_id.into()]).await?;
    let mut active_fingerprints = Vec::new();
    for candidate in candidates {
        let fp = fingerprint(&json!({
            "rule_code":candidate.rule_code,
            "maintenance_id":candidate.maintenance_id,
            "resource_id":candidate.resource_id,
            "affected_work_plan_id":candidate.affected_work_plan_id,
            "details":candidate.details
        }))?;
        active_fingerprints.push(fp.clone());
        execute(
            db,
            "INSERT INTO maintenance_conflicts (tenant_id,work_plan_id,maintenance_id,resource_id,affected_work_plan_id,rule_code,severity,fingerprint,details) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (tenant_id,work_plan_id,fingerprint) WHERE status='active' DO NOTHING",
            vec![tenant_id.into(),work_plan_id.into(),candidate.maintenance_id.into(),candidate.resource_id.into(),candidate.affected_work_plan_id.into(),candidate.rule_code.into(),candidate.severity.into(),fp.into(),candidate.details.into()],
        ).await?;
    }
    let existing: Vec<ActiveFingerprint> = fetch_all(
        db,
        "SELECT id,fingerprint FROM maintenance_conflicts WHERE tenant_id=$1 AND work_plan_id=$2 AND status='active'",
        vec![tenant_id.into(),work_plan_id.into()],
    ).await?;
    for row in existing {
        if !active_fingerprints.iter().any(|fp| fp == &row.fingerprint) {
            execute(db,"UPDATE maintenance_conflicts SET status='resolved',resolved_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='active'",vec![tenant_id.into(),row.id.into()]).await?;
            auth::append_audit(db,tenant_id,None,None,"maintenance.conflict_resolved",json!({"work_plan_id":work_plan_id,"conflict_id":row.id,"fingerprint":row.fingerprint})).await?;
        }
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct ActiveFingerprint {
    id: Uuid,
    fingerprint: String,
}

pub async fn list_work_plan_conflicts(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<Vec<MaintenanceConflict>, MaintenanceError> {
    Ok(fetch_all(
        db,
        "SELECT id,maintenance_id,resource_id,affected_work_plan_id,rule_code,severity,fingerprint,details,status,detected_at,resolved_at,acknowledged_by_principal_id,acknowledged_at FROM maintenance_conflicts WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY CASE status WHEN 'active' THEN 0 ELSE 1 END,detected_at DESC,id DESC LIMIT 500",
        vec![tenant_id.into(),work_plan_id.into()],
    ).await?)
}

pub async fn acknowledge_conflict(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    conflict_id: Uuid,
    reason: Option<String>,
) -> Result<MaintenanceConflict, MaintenanceError> {
    let tx = db.begin().await?;
    let _ = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    let conflict: Option<MaintenanceConflict> = fetch_one(
        &tx,
        "SELECT id,maintenance_id,resource_id,affected_work_plan_id,rule_code,severity,fingerprint,details,status,detected_at,resolved_at,acknowledged_by_principal_id,acknowledged_at FROM maintenance_conflicts WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",
        vec![context.tenant_id.into(),work_plan_id.into(),conflict_id.into()],
    ).await?;
    let conflict = conflict.ok_or(MaintenanceError::NotFound)?;
    let resource_ids = if let Some(id) = conflict.resource_id {
        vec![id]
    } else {
        vec![]
    };
    if resource_ids.is_empty() {
        if !auth::authorize(&tx, context, "maintenance:conflict_acknowledge", None).await? {
            return Err(MaintenanceError::PermissionDenied);
        }
    } else {
        require_policy(
            &tx,
            context,
            "maintenance:conflict_acknowledge",
            resource_ids[0],
        )
        .await?;
    }
    if conflict.status != "active" || conflict.acknowledged_at.is_some() {
        return Err(MaintenanceError::Conflict(
            "Conflict is already resolved or acknowledged",
        ));
    }
    let reason = reason
        .map(|value| required_text(&value, 1000, "Acknowledgement reason is too long"))
        .transpose()?;
    execute(&tx,"UPDATE maintenance_conflicts SET acknowledged_by_principal_id=$4,acknowledged_at=clock_timestamp() WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 AND status='active' AND acknowledged_at IS NULL",vec![context.tenant_id.into(),work_plan_id.into(),conflict_id.into(),context.principal_id.into()]).await?;
    execute(&tx,"INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) VALUES ($1,$2,$3,'maintenance.conflict_acknowledged','maintenance_conflict',$4,$5)",vec![context.tenant_id.into(),work_plan_id.into(),context.principal_id.into(),conflict_id.into(),json!({"reason":reason,"fingerprint":conflict.fingerprint}).into()]).await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        conflict.resource_id,
        "maintenance.conflict_acknowledged",
        json!({"work_plan_id":work_plan_id,"conflict_id":conflict_id,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(db,"SELECT id,maintenance_id,resource_id,affected_work_plan_id,rule_code,severity,fingerprint,details,status,detected_at,resolved_at,acknowledged_by_principal_id,acknowledged_at FROM maintenance_conflicts WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),conflict_id.into()]).await?.ok_or(MaintenanceError::NotFound)
}
