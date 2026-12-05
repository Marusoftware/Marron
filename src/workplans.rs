//! Tenant-scoped WorkPlan and manual Task domain services.
//!
//! Phase 3.2-A deliberately does not execute Automated Tasks or integrate with
//! the unmerged Job foundation. Mutations serialize on the parent WorkPlan row;
//! append-only history and Audit are committed with the state change.

use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{auth, auth::AuthContext, protection};

const MAX_PAGE_SIZE: u64 = 500;

#[derive(Debug)]
pub enum WorkPlanError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    Database(DbErr),
}

impl std::fmt::Display for WorkPlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) => f.write_str(message),
            Self::NotFound => f.write_str("WorkPlan or Task not found in this Tenant"),
            Self::Database(error) => write!(f, "database operation failed: {error}"),
        }
    }
}

impl std::error::Error for WorkPlanError {}

impl From<DbErr> for WorkPlanError {
    fn from(value: DbErr) -> Self {
        Self::Database(value)
    }
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct WorkPlan {
    pub id: Uuid,
    pub title: String,
    pub description: Option<String>,
    pub work_type: String,
    pub status: String,
    pub priority: String,
    pub created_by_principal_id: Uuid,
    pub responsible_principal_id: Option<Uuid>,
    pub planned_start_at: Option<DateTime<Utc>>,
    pub planned_end_at: Option<DateTime<Utc>>,
    pub actual_started_at: Option<DateTime<Utc>>,
    pub actual_completed_at: Option<DateTime<Utc>>,
    pub progress_mode: String,
    pub manual_progress: Option<i32>,
    pub result_summary: Option<String>,
    pub completion_notes: Option<String>,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct WorkPlanTask {
    pub id: Uuid,
    pub work_plan_id: Uuid,
    pub task_type: String,
    pub task_kind: String,
    pub title: String,
    pub description: Option<String>,
    pub ordinal: i32,
    pub priority: String,
    pub required: bool,
    pub progress_weight: i32,
    pub status: String,
    pub assignee_principal_id: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
    pub task_payload: JsonValue,
    pub result_summary: Option<String>,
    pub result: JsonValue,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct WorkPlanAssignment {
    pub id: Uuid,
    pub principal_id: Uuid,
    pub assignment_kind: String,
    pub assigned_by_principal_id: Uuid,
    pub assigned_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub ended_by_principal_id: Option<Uuid>,
    pub end_reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct WorkPlanTarget {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub target_role: String,
    pub created_by_principal_id: Uuid,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskAttempt {
    pub id: Uuid,
    pub attempt_number: i32,
    pub status: String,
    pub started_by_principal_id: Uuid,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub result_summary: Option<String>,
    pub result: JsonValue,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskEvidence {
    pub id: Uuid,
    pub attempt_id: Uuid,
    pub evidence_kind: String,
    pub operation_run_id: Option<Uuid>,
    pub external_uri: Option<String>,
    pub label: String,
    pub created_by_principal_id: Uuid,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskSkipRequest {
    pub id: Uuid,
    pub work_plan_id: Uuid,
    pub task_id: Uuid,
    pub requested_by_principal_id: Uuid,
    pub reason: String,
    pub decision_status: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskSkipDecision {
    pub id: Uuid,
    pub skip_request_id: Uuid,
    pub decided_by_principal_id: Uuid,
    pub decision: String,
    pub reason: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct WorkPlanProgress {
    pub task_progress: Option<i32>,
    pub manual_progress: Option<i32>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct WorkPlanEvent {
    pub id: Uuid,
    pub actor_principal_id: Option<Uuid>,
    pub event_type: String,
    pub object_kind: String,
    pub object_id: Option<Uuid>,
    pub metadata: JsonValue,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize)]
pub struct WorkPlanTaskDetails {
    #[serde(flatten)]
    pub task: WorkPlanTask,
    pub blocked: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateWorkPlan {
    #[serde(default)]
    pub client_request_id: Option<Uuid>,
    pub title: String,
    pub description: Option<String>,
    pub work_type: Option<String>,
    pub priority: Option<String>,
    pub planned_start_at: Option<DateTime<Utc>>,
    pub planned_end_at: Option<DateTime<Utc>>,
    pub progress_mode: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateWorkPlan {
    pub expected_version: i64,
    pub title: String,
    pub description: Option<String>,
    pub work_type: Option<String>,
    pub priority: Option<String>,
    pub planned_start_at: Option<DateTime<Utc>>,
    pub planned_end_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssignWorkPlan {
    pub expected_version: i64,
    pub principal_id: Uuid,
    pub assignment_kind: String,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddResourceTarget {
    pub expected_version: i64,
    pub resource_id: Uuid,
    pub target_role: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTask {
    pub expected_version: i64,
    #[serde(default)]
    pub client_request_id: Option<Uuid>,
    pub task_type: Option<String>,
    pub task_kind: Option<String>,
    pub title: String,
    pub description: Option<String>,
    pub ordinal: i32,
    pub priority: Option<String>,
    pub required: Option<bool>,
    pub progress_weight: Option<i32>,
    pub assignee_principal_id: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
    pub task_payload: Option<JsonValue>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateTask {
    pub expected_version: i64,
    pub title: String,
    pub description: Option<String>,
    pub priority: Option<String>,
    pub required: Option<bool>,
    pub progress_weight: Option<i32>,
    pub assignee_principal_id: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddTaskDependency {
    pub expected_version: i64,
    pub predecessor_task_id: Uuid,
    pub allow_skipped_predecessor: Option<bool>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedVersion {
    pub expected_version: i64,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteTask {
    pub expected_version: i64,
    pub outcome: String,
    pub result_summary: Option<String>,
    pub result: Option<JsonValue>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveTask {
    pub expected_version: i64,
    pub attempt_id: Uuid,
    pub outcome: String,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkipTask {
    pub expected_version: i64,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecideSkip {
    pub decision: String,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddEvidence {
    pub evidence_kind: String,
    pub operation_run_id: Option<Uuid>,
    pub external_uri: Option<String>,
    pub label: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetManualProgress {
    pub expected_version: i64,
    pub value: i32,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteWorkPlan {
    pub expected_version: i64,
    pub result_summary: String,
    pub completion_notes: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteWorkPlanOverride {
    pub expected_version: i64,
    pub result_summary: String,
    pub completion_notes: Option<String>,
    pub task_ids: Vec<Uuid>,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantCompletionExceptions {
    pub expected_version: i64,
    pub task_ids: Vec<Uuid>,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateWorkPlanProtectionRequest {
    pub expected_version: i64,
    pub resource_id: Uuid,
    pub protection_kind: String,
    pub reason: String,
    pub details: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkPlanProtectionCommand {
    pub expected_version: i64,
    pub expected_request_version: i64,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct WorkPlanDetails {
    #[serde(flatten)]
    pub work_plan: WorkPlan,
    pub assignments: Vec<WorkPlanAssignment>,
    pub targets: Vec<WorkPlanTarget>,
    pub tasks: Vec<WorkPlanTaskDetails>,
    pub task_page: WorkPlanTaskPage,
    pub progress: WorkPlanProgress,
    pub protection_requests: Vec<protection::ProtectionRequest>,
    pub history: Vec<WorkPlanEvent>,
}

#[derive(Clone, Debug, Serialize)]
pub struct WorkPlanTaskPage {
    pub limit: u64,
    pub offset: u64,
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

fn payload_fingerprint(value: &JsonValue) -> Result<String, WorkPlanError> {
    let encoded = serde_json::to_vec(value)
        .map_err(|_| WorkPlanError::Invalid("request payload cannot be fingerprinted"))?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

#[derive(FromQueryResult)]
struct InsertedId {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct ExistingFingerprint {
    id: Uuid,
    client_request_fingerprint: Option<String>,
}

#[allow(clippy::too_many_arguments)] // Event fields map directly to the append-only history schema.
async fn append_event(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    actor_id: Uuid,
    event_type: &str,
    object_kind: &str,
    object_id: Option<Uuid>,
    metadata: JsonValue,
) -> Result<(), DbErr> {
    execute(
        db,
        "INSERT INTO work_plan_events (tenant_id, work_plan_id, actor_principal_id, event_type, object_kind, object_id, metadata) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![tenant_id.into(), work_plan_id.into(), actor_id.into(), event_type.into(), object_kind.into(), object_id.into(), metadata.clone().into()],
    )
    .await?;
    auth::append_audit(
        db,
        tenant_id,
        Some(actor_id),
        None,
        &format!("workplans.{event_type}"),
        json!({"work_plan_id":work_plan_id,"object_kind":object_kind,"object_id":object_id,"details":metadata}),
    )
    .await?;
    Ok(())
}

async fn lock_work_plan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<WorkPlan, WorkPlanError> {
    fetch_one(
        db,
        "SELECT id,title,description,work_type,status,priority,created_by_principal_id,responsible_principal_id,planned_start_at,planned_end_at,actual_started_at,actual_completed_at,progress_mode,manual_progress,result_summary,completion_notes,version,created_at,updated_at FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?
    .ok_or(WorkPlanError::NotFound)
}

fn check_version(actual: i64, expected: i64) -> Result<(), WorkPlanError> {
    if expected < 1 || expected != actual {
        return Err(WorkPlanError::Conflict(
            "WorkPlan or Task version is stale; reload and retry",
        ));
    }
    Ok(())
}

fn validate_text(value: &str, max: usize, field: &'static str) -> Result<String, WorkPlanError> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > max {
        return Err(WorkPlanError::Invalid(field));
    }
    Ok(value.to_owned())
}

fn validate_optional_text(
    value: Option<String>,
    max: usize,
    field: &'static str,
) -> Result<Option<String>, WorkPlanError> {
    value
        .map(|v| {
            let trimmed = v.trim().to_owned();
            if trimmed.chars().count() > max {
                Err(WorkPlanError::Invalid(field))
            } else if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed))
            }
        })
        .transpose()
        .map(Option::flatten)
}

pub async fn list_work_plans(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    status: Option<&str>,
    limit: u64,
    offset: u64,
) -> Result<Vec<WorkPlan>, WorkPlanError> {
    let status = status.map(str::trim).filter(|s| !s.is_empty());
    if let Some(status) = status
        && !matches!(
            status,
            "draft"
                | "planned"
                | "in_progress"
                | "verification"
                | "completed"
                | "failed"
                | "suspended"
                | "cancelled"
        )
    {
        return Err(WorkPlanError::Invalid("unknown WorkPlan status filter"));
    }
    Ok(fetch_all(
        db,
        "SELECT id,title,description,work_type,status,priority,created_by_principal_id,responsible_principal_id,planned_start_at,planned_end_at,actual_started_at,actual_completed_at,progress_mode,manual_progress,result_summary,completion_notes,version,created_at,updated_at FROM work_plans WHERE tenant_id=$1 AND ($2::text IS NULL OR status=$2) ORDER BY updated_at DESC,id DESC LIMIT $3 OFFSET $4",
        vec![tenant_id.into(), status.map(|s| s.to_owned()).into(), (limit.clamp(1, MAX_PAGE_SIZE) as i64).into(), (offset.min(i64::MAX as u64) as i64).into()],
    ).await?)
}

pub async fn get_work_plan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    task_limit: u64,
    task_offset: u64,
) -> Result<WorkPlanDetails, WorkPlanError> {
    let work_plan = get_work_plan_record(db, tenant_id, work_plan_id).await?;
    let assignments = fetch_all(
        db,
        "SELECT id,principal_id,assignment_kind,assigned_by_principal_id,assigned_at,ended_at,ended_by_principal_id,end_reason FROM work_plan_assignments WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY assigned_at,id",
        vec![tenant_id.into(), work_plan_id.into()],
    ).await?;
    let targets = fetch_all(
        db,
        "SELECT id,resource_id,target_role,created_by_principal_id,created_at FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id,id",
        vec![tenant_id.into(), work_plan_id.into()],
    ).await?;
    let tasks = list_task_details(db, tenant_id, work_plan_id, task_limit, task_offset).await?;
    let history = fetch_all(
        db,
        "SELECT id,actor_principal_id,event_type,object_kind,object_id,metadata,created_at FROM work_plan_events WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY created_at,id",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    let progress = fetch_one(
        db,
        "SELECT CASE WHEN sum(progress_weight) FILTER (WHERE required) IS NULL OR sum(progress_weight) FILTER (WHERE required)=0 THEN NULL ELSE round(100.0 * sum(progress_weight) FILTER (WHERE required AND status='succeeded') / sum(progress_weight) FILTER (WHERE required))::integer END AS task_progress, (SELECT manual_progress FROM work_plans WHERE tenant_id=$1 AND id=$2) AS manual_progress FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2",
        vec![tenant_id.into(), work_plan_id.into()],
    ).await?.unwrap_or(WorkPlanProgress { task_progress: None, manual_progress: work_plan.manual_progress });
    let protection_requests =
        protection::list_requests_for_work_plan(db, tenant_id, work_plan_id).await?;
    Ok(WorkPlanDetails {
        work_plan,
        assignments,
        targets,
        tasks,
        task_page: WorkPlanTaskPage {
            limit: task_limit.clamp(1, MAX_PAGE_SIZE),
            offset: task_offset.min(i64::MAX as u64),
        },
        progress,
        protection_requests,
        history,
    })
}

pub async fn list_resource_target_ids(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<Vec<Uuid>, WorkPlanError> {
    #[derive(FromQueryResult)]
    struct ResourceTargetId {
        resource_id: Uuid,
    }

    let rows: Vec<ResourceTargetId> = fetch_all(
        db,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    Ok(rows.into_iter().map(|row| row.resource_id).collect())
}

#[derive(FromQueryResult)]
struct ProtectionResource {
    resource_id: Uuid,
}

#[derive(FromQueryResult)]
struct LockedProtectionResource {
    #[allow(dead_code)]
    id: Uuid,
}

async fn lock_protection_resources(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_ids: &[Uuid],
) -> Result<(), WorkPlanError> {
    let mut ids = resource_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    for resource_id in ids {
        let found: Option<LockedProtectionResource> = fetch_one(
            db,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), resource_id.into()],
        )
        .await?;
        if found.is_none() {
            return Err(WorkPlanError::NotFound);
        }
    }
    Ok(())
}

fn validate_protection_input(
    mut input: CreateWorkPlanProtectionRequest,
) -> Result<CreateWorkPlanProtectionRequest, WorkPlanError> {
    input.protection_kind = input.protection_kind.trim().to_ascii_lowercase();
    input.reason = validate_text(
        &input.reason,
        500,
        "Protection Request reason is required (up to 500 characters)",
    )?;
    input.details = validate_optional_text(
        input.details,
        4000,
        "Protection Request details are too long",
    )?;
    if !matches!(input.protection_kind.as_str(), "human_work" | "maintenance") {
        return Err(WorkPlanError::Invalid(
            "protection_kind must be human_work or maintenance",
        ));
    }
    if input.expected_version < 1 {
        return Err(WorkPlanError::Invalid("expected_version must be positive"));
    }
    if input.expires_at.is_some_and(|value| value <= Utc::now()) {
        return Err(WorkPlanError::Invalid("expires_at must be in the future"));
    }
    Ok(input)
}

pub async fn create_work_plan_protection_request(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: CreateWorkPlanProtectionRequest,
) -> Result<protection::ProtectionRequest, WorkPlanError> {
    let input = validate_protection_input(input)?;
    let tx = db.begin().await?;
    let work_plan = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(work_plan.version, input.expected_version)?;
    if matches!(work_plan.status.as_str(), "completed" | "cancelled") {
        return Err(WorkPlanError::Conflict(
            "Protection Requests cannot be added to a completed or cancelled WorkPlan",
        ));
    }
    let target: Option<Exists> = fetch_one(
        &tx,
        "SELECT EXISTS(SELECT 1 FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 AND resource_id=$3) AS exists",
        vec![context.tenant_id.into(), work_plan_id.into(), input.resource_id.into()],
    )
    .await?;
    if !target.is_some_and(|row| row.exists) {
        return Err(WorkPlanError::Conflict(
            "Protection Request Resource must be a target of this WorkPlan",
        ));
    }
    lock_protection_resources(&tx, context.tenant_id, &[input.resource_id]).await?;
    protection::expire_due_for_resources(&tx, context.tenant_id, &[input.resource_id]).await?;

    let request_id = Uuid::new_v4();
    let owner_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO protection_request_owners \
         (id, tenant_id, protection_request_id, owner_kind, work_plan_id) \
         VALUES ($1, $2, $3, 'work_plan', $4)",
        vec![
            owner_id.into(),
            context.tenant_id.into(),
            request_id.into(),
            work_plan_id.into(),
        ],
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO protection_requests \
         (id, tenant_id, resource_id, protection_owner_id, protection_kind, expires_at, \
          policy_key, policy_version, policy_snapshot, reason, details, \
          created_by_principal_id, status) \
         SELECT $1, $2, $3, $4, $5, $6, t.policy_key, t.version, t.policy_snapshot, \
                $7, $8, $9, 'pending_activation' \
         FROM protection_policy_templates t WHERE t.policy_key='protection.default' AND t.is_current",
        vec![
            request_id.into(), context.tenant_id.into(), input.resource_id.into(), owner_id.into(),
            input.protection_kind.clone().into(), input.expires_at.into(), input.reason.clone().into(), input.details.into(),
            context.principal_id.into(),
        ],
    )
    .await?;
    execute(
        &tx,
        "UPDATE work_plans SET version=version+1, updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "protection_request_created",
        "protection_request",
        Some(request_id),
        json!({ "resource_id": input.resource_id, "status": "pending_activation", "reason": input.reason }),
    )
    .await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        Some(input.resource_id),
        "operations.protection_request_created",
        json!({ "request_id": request_id, "owner_kind": "work_plan", "work_plan_id": work_plan_id, "protection_kind": input.protection_kind, "reason": input.reason }),
    )
    .await?;
    tx.commit().await?;
    protection::get_request(db, context.tenant_id, request_id)
        .await?
        .ok_or(WorkPlanError::NotFound)
}

#[derive(FromQueryResult)]
struct WorkPlanOwnedRequest {
    resource_id: Uuid,
    status: String,
    version: i64,
}

async fn lock_work_plan_owned_request(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    request_id: Uuid,
) -> Result<WorkPlanOwnedRequest, WorkPlanError> {
    fetch_one(
        db,
        "SELECT r.resource_id, r.status, r.version \
         FROM protection_requests r JOIN protection_request_owners o \
           ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND r.id=$2 AND o.owner_kind='work_plan' AND o.work_plan_id=$3 \
         ",
        vec![tenant_id.into(), request_id.into(), work_plan_id.into()],
    )
    .await?
    .ok_or(WorkPlanError::NotFound)
}

async fn ensure_no_operation_run(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<(), WorkPlanError> {
    let running: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM operation_resource_locks WHERE tenant_id=$1 AND resource_id=$2 AND lease_expires_at > clock_timestamp()) AS exists",
        vec![tenant_id.into(), resource_id.into()],
    )
    .await?;
    if running.is_some_and(|row| row.exists) {
        return Err(WorkPlanError::Conflict(
            "an Operation Run currently holds this Resource; Protection can be activated after it finishes",
        ));
    }
    Ok(())
}

pub async fn activate_work_plan_protection_request(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    request_id: Uuid,
    input: WorkPlanProtectionCommand,
) -> Result<protection::ProtectionRequest, WorkPlanError> {
    if input.expected_request_version < 1 {
        return Err(WorkPlanError::Invalid(
            "expected_request_version must be positive",
        ));
    }
    let tx = db.begin().await?;
    let work_plan = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(work_plan.version, input.expected_version)?;
    if matches!(work_plan.status.as_str(), "completed" | "cancelled") {
        return Err(WorkPlanError::Conflict(
            "Protection Requests cannot be activated for a completed or cancelled WorkPlan",
        ));
    }
    let preview =
        lock_work_plan_owned_request(&tx, context.tenant_id, work_plan_id, request_id).await?;
    lock_protection_resources(&tx, context.tenant_id, &[preview.resource_id]).await?;
    protection::expire_due_for_resources(&tx, context.tenant_id, &[preview.resource_id]).await?;
    ensure_no_operation_run(&tx, context.tenant_id, preview.resource_id).await?;
    let current =
        lock_work_plan_owned_request(&tx, context.tenant_id, work_plan_id, request_id).await?;
    check_version(current.version, input.expected_request_version)?;
    if current.status != "pending_activation" {
        return Err(WorkPlanError::Conflict(
            "only pending Protection Requests can be activated",
        ));
    }
    execute(
        &tx,
        "UPDATE protection_requests SET status='active', effective_from=clock_timestamp(), version=version+1, updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='pending_activation'",
        vec![context.tenant_id.into(), request_id.into()],
    )
    .await?;
    execute(
        &tx,
        "UPDATE work_plans SET version=version+1, updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "protection_request_activated",
        "protection_request",
        Some(request_id),
        json!({ "resource_id": preview.resource_id }),
    )
    .await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        Some(preview.resource_id),
        "operations.protection_request_activated",
        json!({ "request_id": request_id, "owner_kind": "work_plan", "work_plan_id": work_plan_id }),
    )
    .await?;
    tx.commit().await?;
    protection::get_request(db, context.tenant_id, request_id)
        .await?
        .ok_or(WorkPlanError::NotFound)
}

pub async fn release_work_plan_protection_request(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    request_id: Uuid,
    input: WorkPlanProtectionCommand,
) -> Result<protection::ProtectionRequest, WorkPlanError> {
    let reason = validate_text(
        input.reason.as_deref().unwrap_or(""),
        1000,
        "Protection Request release reason is required",
    )?;
    if input.expected_request_version < 1 {
        return Err(WorkPlanError::Invalid(
            "expected_request_version must be positive",
        ));
    }
    let tx = db.begin().await?;
    let work_plan = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(work_plan.version, input.expected_version)?;
    let preview =
        lock_work_plan_owned_request(&tx, context.tenant_id, work_plan_id, request_id).await?;
    lock_protection_resources(&tx, context.tenant_id, &[preview.resource_id]).await?;
    protection::expire_due_for_resources(&tx, context.tenant_id, &[preview.resource_id]).await?;
    let current =
        lock_work_plan_owned_request(&tx, context.tenant_id, work_plan_id, request_id).await?;
    check_version(current.version, input.expected_request_version)?;
    if !matches!(current.status.as_str(), "active" | "pending_activation") {
        return Err(WorkPlanError::Conflict(
            "only active or pending Protection Requests can be released",
        ));
    }
    execute(
        &tx,
        "UPDATE protection_requests SET status='released', released_by_principal_id=$3, released_at=clock_timestamp(), release_reason=$4, version=version+1, updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('active','pending_activation')",
        vec![context.tenant_id.into(), request_id.into(), context.principal_id.into(), reason.clone().into()],
    )
    .await?;
    execute(
        &tx,
        "UPDATE work_plans SET version=version+1, updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "protection_request_released",
        "protection_request",
        Some(request_id),
        json!({ "resource_id": preview.resource_id, "reason": reason }),
    )
    .await?;
    auth::append_audit(
        &tx,
        context.tenant_id,
        Some(context.principal_id),
        Some(preview.resource_id),
        "operations.protection_request_released",
        json!({ "request_id": request_id, "owner_kind": "work_plan", "work_plan_id": work_plan_id, "reason": reason }),
    )
    .await?;
    tx.commit().await?;
    protection::get_request(db, context.tenant_id, request_id)
        .await?
        .ok_or(WorkPlanError::NotFound)
}

async fn close_out_work_plan_protection_requests(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    actor_id: Uuid,
    reason: &str,
) -> Result<(), WorkPlanError> {
    let resources: Vec<ProtectionResource> = fetch_all(
        db,
        "SELECT DISTINCT r.resource_id FROM protection_requests r \
         JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND o.owner_kind='work_plan' AND o.work_plan_id=$2 \
           AND r.status IN ('active','pending_activation') ORDER BY r.resource_id",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    let resource_ids: Vec<Uuid> = resources.into_iter().map(|item| item.resource_id).collect();
    lock_protection_resources(db, tenant_id, &resource_ids).await?;
    protection::expire_due_for_resources(db, tenant_id, &resource_ids).await?;
    let requests: Vec<OwnedRequestId> = fetch_all(
        db,
        "SELECT r.id, r.resource_id FROM protection_requests r \
         JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id \
         WHERE r.tenant_id=$1 AND o.owner_kind='work_plan' AND o.work_plan_id=$2 \
           AND r.status IN ('active','pending_activation') ORDER BY r.resource_id, r.id",
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    for request in requests {
        execute(
            db,
            "UPDATE protection_requests SET status='released', released_by_principal_id=$3, released_at=clock_timestamp(), release_reason=$4, version=version+1, updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('active','pending_activation')",
            vec![tenant_id.into(), request.id.into(), actor_id.into(), reason.to_owned().into()],
        )
        .await?;
        auth::append_audit(
            db,
            tenant_id,
            Some(actor_id),
            Some(request.resource_id),
            "operations.protection_request_released",
            json!({ "request_id": request.id, "owner_kind": "work_plan", "work_plan_id": work_plan_id, "reason": reason }),
        )
        .await?;
        append_event(
            db,
            tenant_id,
            work_plan_id,
            actor_id,
            "protection_request_closed_out",
            "protection_request",
            Some(request.id),
            json!({ "resource_id": request.resource_id, "reason": reason }),
        )
        .await?;
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct OwnedRequestId {
    id: Uuid,
    resource_id: Uuid,
}

pub async fn get_work_plan_record(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<WorkPlan, WorkPlanError> {
    fetch_one(
        db,
        "SELECT id,title,description,work_type,status,priority,created_by_principal_id,responsible_principal_id,planned_start_at,planned_end_at,actual_started_at,actual_completed_at,progress_mode,manual_progress,result_summary,completion_notes,version,created_at,updated_at FROM work_plans WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), work_plan_id.into()],
    ).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn list_tasks(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    limit: u64,
    offset: u64,
) -> Result<Vec<WorkPlanTask>, WorkPlanError> {
    let _ = get_work_plan_record(db, tenant_id, work_plan_id).await?;
    Ok(fetch_all(
        db,
        "SELECT id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,status,assignee_principal_id,due_at,task_payload,result_summary,result,version,created_at,updated_at FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY ordinal,id LIMIT $3 OFFSET $4",
        vec![tenant_id.into(), work_plan_id.into(), (limit.clamp(1, MAX_PAGE_SIZE) as i64).into(), (offset.min(i64::MAX as u64) as i64).into()],
    ).await?)
}

pub async fn list_task_details(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    limit: u64,
    offset: u64,
) -> Result<Vec<WorkPlanTaskDetails>, WorkPlanError> {
    let tasks = list_tasks(db, tenant_id, work_plan_id, limit, offset).await?;
    let blocked: Vec<TaskId> = fetch_all(
        db,
        "SELECT DISTINCT d.successor_task_id AS id FROM work_plan_task_dependencies d JOIN work_plan_tasks p ON p.tenant_id=d.tenant_id AND p.work_plan_id=d.work_plan_id AND p.id=d.predecessor_task_id WHERE d.tenant_id=$1 AND d.work_plan_id=$2 AND d.successor_task_id IN (SELECT id FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY ordinal,id LIMIT $3 OFFSET $4) AND NOT (p.status='succeeded' OR (p.status='skipped' AND NOT p.required AND d.allow_skipped_predecessor))",
        vec![tenant_id.into(), work_plan_id.into(), (limit.clamp(1, MAX_PAGE_SIZE) as i64).into(), (offset.min(i64::MAX as u64) as i64).into()],
    )
    .await?;
    let blocked_ids: std::collections::HashSet<Uuid> =
        blocked.into_iter().map(|row| row.id).collect();
    Ok(tasks
        .into_iter()
        .map(|task| {
            let blocked = blocked_ids.contains(&task.id);
            WorkPlanTaskDetails { task, blocked }
        })
        .collect())
}

pub async fn get_task(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    task_id: Uuid,
) -> Result<WorkPlanTask, WorkPlanError> {
    fetch_one(
        db,
        "SELECT id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,status,assignee_principal_id,due_at,task_payload,result_summary,result,version,created_at,updated_at FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), task_id.into()],
    ).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn get_task_details(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    task_id: Uuid,
) -> Result<WorkPlanTaskDetails, WorkPlanError> {
    let task = get_task(db, tenant_id, task_id).await?;
    let blocked = task_is_blocked(db, tenant_id, task.work_plan_id, task_id).await?;
    Ok(WorkPlanTaskDetails { task, blocked })
}

pub async fn create_work_plan(
    db: &DatabaseConnection,
    context: &AuthContext,
    input: CreateWorkPlan,
) -> Result<WorkPlan, WorkPlanError> {
    let title = validate_text(
        &input.title,
        255,
        "title is required and must be at most 255 characters",
    )?;
    let description = validate_optional_text(input.description, 8000, "description is too long")?;
    let work_type = input
        .work_type
        .unwrap_or_else(|| "general".into())
        .trim()
        .to_ascii_lowercase();
    if work_type.is_empty()
        || work_type.len() > 64
        || !work_type
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
        || !work_type.as_bytes()[0].is_ascii_lowercase()
    {
        return Err(WorkPlanError::Invalid(
            "work_type must be a bounded lowercase identifier",
        ));
    }
    let priority = input
        .priority
        .unwrap_or_else(|| "normal".into())
        .trim()
        .to_ascii_lowercase();
    if !matches!(priority.as_str(), "low" | "normal" | "high" | "urgent") {
        return Err(WorkPlanError::Invalid(
            "priority must be low, normal, high, or urgent",
        ));
    }
    let progress_mode = input
        .progress_mode
        .unwrap_or_else(|| "tasks".into())
        .trim()
        .to_ascii_lowercase();
    if !matches!(progress_mode.as_str(), "tasks" | "manual" | "hybrid") {
        return Err(WorkPlanError::Invalid(
            "progress_mode must be tasks, manual, or hybrid",
        ));
    }
    if input
        .planned_start_at
        .zip(input.planned_end_at)
        .is_some_and(|(start, end)| end <= start)
    {
        return Err(WorkPlanError::Invalid(
            "planned_end_at must be later than planned_start_at",
        ));
    }
    let fingerprint = payload_fingerprint(&json!({
        "title": title,
        "description": description,
        "work_type": work_type,
        "priority": priority,
        "planned_start_at": input.planned_start_at,
        "planned_end_at": input.planned_end_at,
        "progress_mode": progress_mode,
    }))?;
    let tx = db.begin().await?;
    let id = Uuid::new_v4();
    let inserted: Option<InsertedId> = fetch_one(
        &tx,
        "INSERT INTO work_plans (id,tenant_id,title,description,work_type,priority,created_by_principal_id,planned_start_at,planned_end_at,progress_mode,client_request_id,client_request_fingerprint) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT (tenant_id,created_by_principal_id,client_request_id) DO NOTHING RETURNING id",
        vec![id.into(),context.tenant_id.into(),title.clone().into(),description.clone().into(),work_type.clone().into(),priority.clone().into(),context.principal_id.into(),input.planned_start_at.into(),input.planned_end_at.into(),progress_mode.clone().into(),input.client_request_id.into(),input.client_request_id.map(|_| fingerprint.clone()).into()],
    ).await?;
    let id = match inserted {
        Some(row) => row.id,
        None => {
            let request_id = input.client_request_id.ok_or(WorkPlanError::Conflict(
                "WorkPlan could not be created because its identifier already exists",
            ))?;
            let existing: ExistingFingerprint = fetch_one(
                &tx,
                "SELECT id,client_request_fingerprint FROM work_plans WHERE tenant_id=$1 AND created_by_principal_id=$2 AND client_request_id=$3",
                vec![context.tenant_id.into(), context.principal_id.into(), request_id.into()],
            )
            .await?
            .ok_or(WorkPlanError::Conflict("idempotent WorkPlan request could not be resolved"))?;
            if existing.client_request_fingerprint.as_deref() != Some(fingerprint.as_str()) {
                return Err(WorkPlanError::Conflict(
                    "client_request_id was already used with a different WorkPlan payload",
                ));
            }
            tx.rollback().await?;
            return get_work_plan_record(db, context.tenant_id, existing.id).await;
        }
    };
    append_event(
        &tx,
        context.tenant_id,
        id,
        context.principal_id,
        "created",
        "work_plan",
        Some(id),
        json!({"title":title}),
    )
    .await?;
    tx.commit().await?;
    get_work_plan_record(db, context.tenant_id, id).await
}

pub async fn update_work_plan(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: UpdateWorkPlan,
) -> Result<WorkPlan, WorkPlanError> {
    let title = validate_text(
        &input.title,
        255,
        "title is required and must be at most 255 characters",
    )?;
    let description = validate_optional_text(input.description, 8000, "description is too long")?;
    let tx = db.begin().await?;
    let current = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(current.status.as_str(), "draft" | "planned" | "suspended") {
        return Err(WorkPlanError::Conflict(
            "WorkPlan fields cannot be edited in its current state",
        ));
    }
    let work_type = input
        .work_type
        .unwrap_or(current.work_type.clone())
        .trim()
        .to_ascii_lowercase();
    if work_type.is_empty()
        || work_type.len() > 64
        || !work_type
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
        || !work_type.as_bytes()[0].is_ascii_lowercase()
    {
        return Err(WorkPlanError::Invalid(
            "work_type must be a bounded lowercase identifier",
        ));
    }
    let priority = input
        .priority
        .unwrap_or(current.priority.clone())
        .trim()
        .to_ascii_lowercase();
    if !matches!(priority.as_str(), "low" | "normal" | "high" | "urgent") {
        return Err(WorkPlanError::Invalid(
            "priority must be low, normal, high, or urgent",
        ));
    }
    if input
        .planned_start_at
        .zip(input.planned_end_at)
        .is_some_and(|(start, end)| end <= start)
    {
        return Err(WorkPlanError::Invalid(
            "planned_end_at must be later than planned_start_at",
        ));
    }
    execute(
        &tx,
        "UPDATE work_plans SET title=$3,description=$4,work_type=$5,priority=$6,planned_start_at=$7,planned_end_at=$8,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(),work_plan_id.into(),title.into(),description.into(),work_type.into(),priority.into(),input.planned_start_at.into(),input.planned_end_at.into()],
    ).await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "updated",
        "work_plan",
        Some(work_plan_id),
        json!({"previous_version":current.version}),
    )
    .await?;
    tx.commit().await?;
    get_work_plan_record(db, context.tenant_id, work_plan_id).await
}

pub async fn assign_work_plan(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: AssignWorkPlan,
) -> Result<WorkPlanAssignment, WorkPlanError> {
    let kind = input.assignment_kind.trim().to_ascii_lowercase();
    if !matches!(kind.as_str(), "assignee" | "responsible" | "watcher") {
        return Err(WorkPlanError::Invalid(
            "assignment_kind must be assignee, responsible, or watcher",
        ));
    }
    let reason = validate_optional_text(input.reason, 1000, "assignment reason is too long")?;
    let tx = db.begin().await?;
    let current = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(current.version, input.expected_version)?;
    if matches!(current.status.as_str(), "completed" | "cancelled") {
        return Err(WorkPlanError::Conflict(
            "terminal WorkPlans cannot be assigned",
        ));
    }
    if kind == "responsible" {
        if current.responsible_principal_id == Some(input.principal_id) {
            tx.rollback().await?;
            return fetch_one(
                db,
                "SELECT id,principal_id,assignment_kind,assigned_by_principal_id,assigned_at,ended_at,ended_by_principal_id,end_reason FROM work_plan_assignments WHERE tenant_id=$1 AND work_plan_id=$2 AND principal_id=$3 AND assignment_kind='responsible' AND ended_at IS NULL",
                vec![context.tenant_id.into(),work_plan_id.into(),input.principal_id.into()],
            ).await?.ok_or(WorkPlanError::NotFound);
        }
        if current.responsible_principal_id.is_some() {
            execute(
                &tx,
                "UPDATE work_plan_assignments SET ended_at=clock_timestamp(),ended_by_principal_id=$3,end_reason=$4 WHERE tenant_id=$1 AND work_plan_id=$2 AND assignment_kind='responsible' AND ended_at IS NULL",
                vec![context.tenant_id.into(),work_plan_id.into(),context.principal_id.into(),reason.clone().unwrap_or_else(|| "responsible assignment changed".into()).into()],
            ).await?;
        }
        execute(
            &tx,
            "UPDATE work_plans SET responsible_principal_id=$3,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![context.tenant_id.into(),work_plan_id.into(),input.principal_id.into()],
        ).await?;
    } else {
        execute(
            &tx,
            "UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![context.tenant_id.into(),work_plan_id.into()],
        ).await?;
    }
    let assignment_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO work_plan_assignments (id,tenant_id,work_plan_id,principal_id,assignment_kind,assigned_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6)",
        vec![assignment_id.into(),context.tenant_id.into(),work_plan_id.into(),input.principal_id.into(),kind.clone().into(),context.principal_id.into()],
    ).await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "assignment_added",
        "assignment",
        Some(assignment_id),
        json!({"principal_id":input.principal_id,"kind":kind}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(
        db,
        "SELECT id,principal_id,assignment_kind,assigned_by_principal_id,assigned_at,ended_at,ended_by_principal_id,end_reason FROM work_plan_assignments WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(),assignment_id.into()],
    ).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn add_resource_target(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: AddResourceTarget,
) -> Result<WorkPlanTarget, WorkPlanError> {
    let role = input
        .target_role
        .unwrap_or_else(|| "target".into())
        .trim()
        .to_ascii_lowercase();
    if !matches!(
        role.as_str(),
        "target" | "impacted" | "dependency" | "observer"
    ) {
        return Err(WorkPlanError::Invalid(
            "target_role must be target, impacted, dependency, or observer",
        ));
    }
    let tx = db.begin().await?;
    let current = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(current.status.as_str(), "draft" | "planned" | "suspended") {
        return Err(WorkPlanError::Conflict(
            "targets cannot be changed in the current WorkPlan state",
        ));
    }
    let id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO work_plan_resource_targets (id,tenant_id,work_plan_id,resource_id,target_role,created_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6)",
        vec![id.into(),context.tenant_id.into(),work_plan_id.into(),input.resource_id.into(),role.clone().into(),context.principal_id.into()],
    ).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "target_added",
        "target",
        Some(id),
        json!({"resource_id":input.resource_id,"role":role}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(db,"SELECT id,resource_id,target_role,created_by_principal_id,created_at FROM work_plan_resource_targets WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),id.into()]).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn create_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: CreateTask,
) -> Result<WorkPlanTask, WorkPlanError> {
    let title = validate_text(
        &input.title,
        255,
        "Task title is required and must be at most 255 characters",
    )?;
    let description =
        validate_optional_text(input.description, 8000, "Task description is too long")?;
    let task_type = input
        .task_type
        .unwrap_or_else(|| "manual".into())
        .trim()
        .to_ascii_lowercase();
    if !matches!(task_type.as_str(), "manual" | "automated" | "verification") {
        return Err(WorkPlanError::Invalid(
            "task_type must be manual, automated, or verification",
        ));
    }
    if task_type == "verification" && input.required == Some(false) {
        return Err(WorkPlanError::Invalid(
            "Verification Tasks must be Required",
        ));
    }
    let task_kind = input
        .task_kind
        .unwrap_or_else(|| "general".into())
        .trim()
        .to_ascii_lowercase();
    if task_kind.is_empty()
        || task_kind.len() > 64
        || !task_kind
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
        || !task_kind.as_bytes()[0].is_ascii_lowercase()
    {
        return Err(WorkPlanError::Invalid(
            "task_kind must be a bounded lowercase identifier",
        ));
    }
    let priority = input
        .priority
        .unwrap_or_else(|| "normal".into())
        .trim()
        .to_ascii_lowercase();
    if !matches!(priority.as_str(), "low" | "normal" | "high" | "urgent") {
        return Err(WorkPlanError::Invalid(
            "Task priority must be low, normal, high, or urgent",
        ));
    }
    let weight = input.progress_weight.unwrap_or(1);
    if !(1..=1000).contains(&weight) || input.ordinal < 1 {
        return Err(WorkPlanError::Invalid(
            "ordinal and progress_weight must be positive and bounded",
        ));
    }
    let payload = input.task_payload.unwrap_or_else(|| json!({}));
    if !payload.is_object() {
        return Err(WorkPlanError::Invalid("task_payload must be a JSON object"));
    }
    let required = input.required.unwrap_or(true);
    let fingerprint = payload_fingerprint(&json!({
        "task_type": task_type,
        "task_kind": task_kind,
        "title": title,
        "description": description,
        "ordinal": input.ordinal,
        "priority": priority,
        "required": required,
        "progress_weight": weight,
        "assignee_principal_id": input.assignee_principal_id,
        "due_at": input.due_at,
        "task_payload": payload,
    }))?;
    let tx = db.begin().await?;
    let current = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    if let Some(request_id) = input.client_request_id {
        let existing: Option<ExistingFingerprint> = fetch_one(
            &tx,
            "SELECT id,client_request_fingerprint FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND client_request_id=$3",
            vec![context.tenant_id.into(), work_plan_id.into(), request_id.into()],
        )
        .await?;
        if let Some(existing) = existing {
            if existing.client_request_fingerprint.as_deref() != Some(fingerprint.as_str()) {
                return Err(WorkPlanError::Conflict(
                    "client_request_id was already used with a different Task payload",
                ));
            }
            tx.rollback().await?;
            return get_task(db, context.tenant_id, existing.id).await;
        }
    }
    check_version(current.version, input.expected_version)?;
    if !matches!(current.status.as_str(), "draft" | "planned" | "suspended") {
        return Err(WorkPlanError::Conflict(
            "Tasks cannot be added in the current WorkPlan state",
        ));
    }
    let id = Uuid::new_v4();
    let inserted: Option<InsertedId> = fetch_one(
        &tx,
        "INSERT INTO work_plan_tasks (id,tenant_id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,assignee_principal_id,due_at,task_payload,client_request_id,client_request_fingerprint) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) ON CONFLICT (tenant_id,work_plan_id,client_request_id) DO NOTHING RETURNING id",
        vec![id.into(),context.tenant_id.into(),work_plan_id.into(),task_type.clone().into(),task_kind.clone().into(),title.clone().into(),description.clone().into(),input.ordinal.into(),priority.clone().into(),required.into(),weight.into(),input.assignee_principal_id.into(),input.due_at.into(),payload.clone().into(),input.client_request_id.into(),input.client_request_id.map(|_| fingerprint.clone()).into()],
    ).await?;
    let id = match inserted {
        Some(row) => row.id,
        None => {
            let request_id = input.client_request_id.ok_or(WorkPlanError::Conflict(
                "Task could not be created because its identifier already exists",
            ))?;
            let existing: ExistingFingerprint = fetch_one(
                &tx,
                "SELECT id,client_request_fingerprint FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND client_request_id=$3",
                vec![context.tenant_id.into(), work_plan_id.into(), request_id.into()],
            )
            .await?
            .ok_or(WorkPlanError::Conflict("idempotent Task request could not be resolved"))?;
            if existing.client_request_fingerprint.as_deref() != Some(fingerprint.as_str()) {
                return Err(WorkPlanError::Conflict(
                    "client_request_id was already used with a different Task payload",
                ));
            }
            tx.rollback().await?;
            return get_task(db, context.tenant_id, existing.id).await;
        }
    };
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "task_created",
        "task",
        Some(id),
        json!({"task_type":task_type,"ordinal":input.ordinal}),
    )
    .await?;
    tx.commit().await?;
    get_task(db, context.tenant_id, id).await
}

pub async fn add_task_dependency(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    task_id: Uuid,
    input: AddTaskDependency,
) -> Result<(), WorkPlanError> {
    if task_id == input.predecessor_task_id {
        return Err(WorkPlanError::Invalid("a Task cannot depend on itself"));
    }
    let tx = db.begin().await?;
    let current = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(current.version, input.expected_version)?;
    if !matches!(current.status.as_str(), "draft" | "planned" | "suspended") {
        return Err(WorkPlanError::Conflict(
            "Task dependencies cannot be changed in the current WorkPlan state",
        ));
    }
    let _successor = fetch_one::<WorkPlanTask>(&tx,"SELECT id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,status,assignee_principal_id,due_at,task_payload,result_summary,result,version,created_at,updated_at FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",vec![context.tenant_id.into(),work_plan_id.into(),task_id.into()]).await?.ok_or(WorkPlanError::NotFound)?;
    let id = input.predecessor_task_id;
    execute(
        &tx,
        "INSERT INTO work_plan_task_dependencies (tenant_id,work_plan_id,predecessor_task_id,successor_task_id,allow_skipped_predecessor,created_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6)",
        vec![context.tenant_id.into(),work_plan_id.into(),id.into(),task_id.into(),input.allow_skipped_predecessor.unwrap_or(false).into(),context.principal_id.into()],
    ).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    append_event(&tx,context.tenant_id,work_plan_id,context.principal_id,"task_dependency_added","task",Some(task_id),json!({"predecessor_task_id":id,"allow_skipped_predecessor":input.allow_skipped_predecessor.unwrap_or(false)})).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn update_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: UpdateTask,
) -> Result<WorkPlanTask, WorkPlanError> {
    let title = validate_text(
        &input.title,
        255,
        "Task title is required and must be at most 255 characters",
    )?;
    let description =
        validate_optional_text(input.description, 8000, "Task description is too long")?;
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if !matches!(wp.status.as_str(), "draft" | "planned" | "suspended")
        || !matches!(task.status.as_str(), "pending")
    {
        return Err(WorkPlanError::Conflict(
            "Task details cannot be edited after execution starts",
        ));
    }
    let priority = input
        .priority
        .unwrap_or(task.priority)
        .trim()
        .to_ascii_lowercase();
    if !matches!(priority.as_str(), "low" | "normal" | "high" | "urgent")
        || !input
            .progress_weight
            .unwrap_or(task.progress_weight)
            .clamp(1, 1000)
            .eq(&input.progress_weight.unwrap_or(task.progress_weight))
    {
        return Err(WorkPlanError::Invalid(
            "Task priority or progress_weight is invalid",
        ));
    }
    let required = input.required.unwrap_or(task.required);
    if task.task_type == "verification" && !required {
        return Err(WorkPlanError::Invalid(
            "Verification Tasks must remain Required",
        ));
    }
    execute(&tx,"UPDATE work_plan_tasks SET title=$3,description=$4,priority=$5,required=$6,progress_weight=$7,assignee_principal_id=$8,due_at=$9,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task_id.into(),title.into(),description.into(),priority.into(),required.into(),input.progress_weight.unwrap_or(task.progress_weight).into(),input.assignee_principal_id.into(),input.due_at.into()]).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_updated",
        "task",
        Some(task_id),
        json!({"previous_version":task.version}),
    )
    .await?;
    tx.commit().await?;
    get_task(db, context.tenant_id, task_id).await
}

async fn task_is_blocked(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    task_id: Uuid,
) -> Result<bool, DbErr> {
    let blocked: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_dependencies d JOIN work_plan_tasks p ON p.tenant_id=d.tenant_id AND p.work_plan_id=d.work_plan_id AND p.id=d.predecessor_task_id WHERE d.tenant_id=$1 AND d.work_plan_id=$2 AND d.successor_task_id=$3 AND NOT (p.status='succeeded' OR (p.status='skipped' AND NOT p.required AND d.allow_skipped_predecessor))) AS exists",
        vec![tenant_id.into(),work_plan_id.into(),task_id.into()],
    ).await?;
    Ok(blocked.is_some_and(|value| value.exists))
}

#[derive(FromQueryResult)]
struct Exists {
    exists: bool,
}

#[derive(FromQueryResult)]
struct TaskOwner {
    work_plan_id: Uuid,
}

async fn lock_task_with_work_plan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    task_id: Uuid,
) -> Result<(WorkPlan, WorkPlanTask), WorkPlanError> {
    let owner: TaskOwner = fetch_one(
        db,
        "SELECT work_plan_id FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), task_id.into()],
    )
    .await?
    .ok_or(WorkPlanError::NotFound)?;
    let work_plan = lock_work_plan(db, tenant_id, owner.work_plan_id).await?;
    let task = fetch_one(
        db,
        "SELECT id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,status,assignee_principal_id,due_at,task_payload,result_summary,result,version,created_at,updated_at FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), task_id.into()],
    )
    .await?
    .ok_or(WorkPlanError::NotFound)?;
    Ok((work_plan, task))
}

pub async fn start_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: ExpectedVersion,
) -> Result<TaskAttempt, WorkPlanError> {
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if !matches!(wp.status.as_str(), "in_progress" | "verification") {
        return Err(WorkPlanError::Conflict(
            "Tasks can only be started while the WorkPlan is In Progress or in Verification",
        ));
    }
    if task.task_type == "automated" {
        return Err(WorkPlanError::Conflict(
            "Automated Task execution is unavailable until the Job and Protection integration is implemented",
        ));
    }
    if task.task_type == "verification" && wp.status != "verification" {
        return Err(WorkPlanError::Conflict(
            "Verification Tasks can only start during the WorkPlan Verification stage",
        ));
    }
    if wp.status == "verification" && task.task_type != "verification" {
        return Err(WorkPlanError::Conflict(
            "only Verification Tasks can start during the WorkPlan Verification stage",
        ));
    }
    if task_is_blocked(&tx, context.tenant_id, task.work_plan_id, task_id).await? {
        return Err(WorkPlanError::Conflict(
            "Task is blocked by an unfinished dependency",
        ));
    }
    if matches!(task.status.as_str(), "failed" | "cancelled") {
        let reason = validate_text(
            input.reason.as_deref().unwrap_or(""),
            2000,
            "restarting a failed or cancelled Task requires a reason",
        )?;
        append_event(
            &tx,
            context.tenant_id,
            task.work_plan_id,
            context.principal_id,
            "task_restarted",
            "task",
            Some(task_id),
            json!({"reason":reason}),
        )
        .await?;
        execute(
            &tx,
            "UPDATE work_plan_tasks SET status='pending',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![context.tenant_id.into(), task_id.into()],
        )
        .await?;
    } else if task.status != "pending" {
        return Err(WorkPlanError::Conflict(
            "Task is not Pending; explicitly reopen or resolve it before starting again",
        ));
    }
    let previous_attempts: Option<AttemptNumber> = fetch_one(&tx,"SELECT max(attempt_number) AS last_number FROM work_plan_task_attempts WHERE tenant_id=$1 AND task_id=$2",vec![context.tenant_id.into(),task_id.into()]).await?;
    let attempt_number = previous_attempts.and_then(|a| a.last_number).unwrap_or(0) + 1;
    let attempt_id = Uuid::new_v4();
    execute(&tx,"INSERT INTO work_plan_task_attempts (id,tenant_id,work_plan_id,task_id,attempt_number,started_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6)",vec![attempt_id.into(),context.tenant_id.into(),task.work_plan_id.into(),task_id.into(),attempt_number.into(),context.principal_id.into()]).await?;
    execute(&tx,"UPDATE work_plan_tasks SET status='running',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task_id.into()]).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_attempt_started",
        "attempt",
        Some(attempt_id),
        json!({"task_id":task_id,"attempt_number":attempt_number}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(db,"SELECT id,attempt_number,status,started_by_principal_id,started_at,finished_at,result_summary,result FROM work_plan_task_attempts WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),attempt_id.into()]).await?.ok_or(WorkPlanError::NotFound)
}

#[derive(FromQueryResult)]
struct AttemptNumber {
    last_number: Option<i32>,
}

pub async fn complete_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: CompleteTask,
    verification: bool,
) -> Result<WorkPlanTask, WorkPlanError> {
    if !matches!(
        input.outcome.as_str(),
        "succeeded" | "failed" | "cancelled" | "indeterminate"
    ) {
        return Err(WorkPlanError::Invalid(
            "Task outcome must be succeeded, failed, cancelled, or indeterminate",
        ));
    }
    let result_summary = validate_optional_text(
        input.result_summary,
        4000,
        "Task result summary is too long",
    )?;
    let result = input.result.unwrap_or_else(|| json!({}));
    if !result.is_object() {
        return Err(WorkPlanError::Invalid("Task result must be a JSON object"));
    }
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if task.status != "running" {
        return Err(WorkPlanError::Conflict(
            "Task must have a running Attempt before it can be completed",
        ));
    }
    if verification != (task.task_type == "verification") {
        return Err(WorkPlanError::Conflict(
            "use the Verification command only for Verification Tasks",
        ));
    }
    if task.task_type == "automated" {
        return Err(WorkPlanError::Conflict(
            "Automated Task results are owned by the future Job integration",
        ));
    }
    if task.task_type == "verification" && wp.status != "verification" {
        return Err(WorkPlanError::Conflict("WorkPlan is not in Verification"));
    }
    let attempt:Option<TaskAttempt>=fetch_one(&tx,"SELECT id,attempt_number,status,started_by_principal_id,started_at,finished_at,result_summary,result FROM work_plan_task_attempts WHERE tenant_id=$1 AND task_id=$2 AND status='running' FOR UPDATE",vec![context.tenant_id.into(),task_id.into()]).await?;
    let attempt = attempt.ok_or(WorkPlanError::Conflict("no running Task Attempt exists"))?;
    execute(&tx,"UPDATE work_plan_task_attempts SET status=$3,finished_at=clock_timestamp(),result_summary=$4,result=$5 WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),attempt.id.into(),input.outcome.clone().into(),result_summary.clone().into(),result.clone().into()]).await?;
    execute(&tx,"UPDATE work_plan_tasks SET status=$3,result_summary=$4,result=$5,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task_id.into(),input.outcome.clone().into(),result_summary.clone().into(),result.into()]).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        if verification {
            "task_verified"
        } else {
            "task_attempt_completed"
        },
        "attempt",
        Some(attempt.id),
        json!({"task_id":task_id,"outcome":input.outcome}),
    )
    .await?;
    if input.outcome == "succeeded" && !verification && wp.status == "in_progress" {
        let unfinished: Option<Exists> = fetch_one(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM work_plan_tasks t WHERE t.tenant_id=$1 AND t.work_plan_id=$2 AND t.required AND t.task_type<>'verification' AND NOT (t.status='succeeded' OR (t.status='skipped' AND EXISTS (SELECT 1 FROM work_plan_completion_exceptions e WHERE e.tenant_id=t.tenant_id AND e.work_plan_id=t.work_plan_id AND e.task_id=t.id)))) AS exists",
            vec![context.tenant_id.into(), task.work_plan_id.into()],
        )
        .await?;
        let has_verification: Option<Exists> = fetch_one(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND task_type='verification' AND required) AS exists",
            vec![context.tenant_id.into(), task.work_plan_id.into()],
        )
        .await?;
        if !unfinished.is_some_and(|row| row.exists)
            && has_verification.is_some_and(|row| row.exists)
        {
            execute(
                &tx,
                "UPDATE work_plans SET status='verification',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='in_progress'",
                vec![context.tenant_id.into(), task.work_plan_id.into()],
            )
            .await?;
            append_event(
                &tx,
                context.tenant_id,
                task.work_plan_id,
                context.principal_id,
                "verification_started",
                "work_plan",
                Some(task.work_plan_id),
                json!({"reason":"required non-Verification Tasks are complete"}),
            )
            .await?;
        }
    }
    tx.commit().await?;
    get_task(db, context.tenant_id, task_id).await
}

pub async fn add_evidence(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    attempt_id: Uuid,
    input: AddEvidence,
) -> Result<TaskEvidence, WorkPlanError> {
    let label = validate_text(
        &input.label,
        255,
        "Evidence label is required and must be at most 255 characters",
    )?;
    let kind = input.evidence_kind.trim().to_ascii_lowercase();
    let external_uri = input.external_uri.map(|value| value.trim().to_owned());
    match kind.as_str() {
        "operation_run" if input.operation_run_id.is_some() && external_uri.is_none() => {}
        "external_uri"
            if input.operation_run_id.is_none()
                && external_uri.as_ref().is_some_and(|value| {
                    value.len() <= 2048
                        && url::Url::parse(value).is_ok_and(|uri| {
                            uri.scheme() == "https"
                                && uri.host_str().is_some()
                                && uri.username().is_empty()
                                && uri.password().is_none()
                        })
                }) => {}
        _ => {
            return Err(WorkPlanError::Invalid(
                "Evidence must reference one same-Tenant Operation Run or one HTTPS URI",
            ));
        }
    }
    let tx = db.begin().await?;
    let (_work_plan, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    let attempt: Option<TaskAttempt> = fetch_one(
        &tx,
        "SELECT id,attempt_number,status,started_by_principal_id,started_at,finished_at,result_summary,result FROM work_plan_task_attempts WHERE tenant_id=$1 AND work_plan_id=$2 AND task_id=$3 AND id=$4 FOR UPDATE",
        vec![context.tenant_id.into(), task.work_plan_id.into(), task_id.into(), attempt_id.into()],
    )
    .await?;
    if attempt.is_none() {
        return Err(WorkPlanError::NotFound);
    }
    let id = Uuid::new_v4();
    execute(&tx,"INSERT INTO work_plan_task_evidence (id,tenant_id,work_plan_id,task_id,attempt_id,evidence_kind,operation_run_id,external_uri,label,created_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",vec![id.into(),context.tenant_id.into(),task.work_plan_id.into(),task_id.into(),attempt_id.into(),kind.into(),input.operation_run_id.into(),external_uri.into(),label.into(),context.principal_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_evidence_added",
        "evidence",
        Some(id),
        json!({"task_id":task_id,"attempt_id":attempt_id}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(db,"SELECT id,attempt_id,evidence_kind,operation_run_id,external_uri,label,created_by_principal_id,created_at FROM work_plan_task_evidence WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),id.into()]).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn list_attempts(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    task_id: Uuid,
    limit: u64,
    offset: u64,
) -> Result<Vec<TaskAttempt>, WorkPlanError> {
    let _ = get_task(db, tenant_id, task_id).await?;
    Ok(fetch_all(db,"SELECT id,attempt_number,status,started_by_principal_id,started_at,finished_at,result_summary,result FROM work_plan_task_attempts WHERE tenant_id=$1 AND task_id=$2 ORDER BY attempt_number,id LIMIT $3 OFFSET $4",vec![tenant_id.into(),task_id.into(),(limit.clamp(1, MAX_PAGE_SIZE) as i64).into(),(offset.min(i64::MAX as u64) as i64).into()]).await?)
}

pub async fn list_evidence(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    task_id: Uuid,
    attempt_id: Uuid,
    limit: u64,
    offset: u64,
) -> Result<Vec<TaskEvidence>, WorkPlanError> {
    let _task = get_task(db, tenant_id, task_id).await?;
    let attempt_exists: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_attempts WHERE tenant_id=$1 AND task_id=$2 AND id=$3) AS exists",
        vec![tenant_id.into(), task_id.into(), attempt_id.into()],
    )
    .await?;
    if !attempt_exists.is_some_and(|row| row.exists) {
        return Err(WorkPlanError::NotFound);
    }
    Ok(fetch_all(db,"SELECT id,attempt_id,evidence_kind,operation_run_id,external_uri,label,created_by_principal_id,created_at FROM work_plan_task_evidence WHERE tenant_id=$1 AND task_id=$2 AND attempt_id=$3 ORDER BY created_at,id LIMIT $4 OFFSET $5",vec![tenant_id.into(),task_id.into(),attempt_id.into(),(limit.clamp(1, MAX_PAGE_SIZE) as i64).into(),(offset.min(i64::MAX as u64) as i64).into()]).await?)
}

pub async fn skip_optional_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: SkipTask,
) -> Result<WorkPlanTask, WorkPlanError> {
    let reason = validate_text(
        &input.reason,
        2000,
        "skip reason is required and must be at most 2000 characters",
    )?;
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if task.required || task.task_type == "verification" {
        return Err(WorkPlanError::Conflict(
            "Required and Verification Tasks cannot use the Optional skip command",
        ));
    }
    if !matches!(
        wp.status.as_str(),
        "draft" | "planned" | "in_progress" | "verification"
    ) || task.status != "pending"
    {
        return Err(WorkPlanError::Conflict(
            "only a Pending Optional Task can be skipped",
        ));
    }
    if task_is_blocked(&tx, context.tenant_id, task.work_plan_id, task_id).await? {
        return Err(WorkPlanError::Conflict(
            "blocked Tasks cannot be skipped before their dependencies are resolved",
        ));
    }
    execute(&tx,"UPDATE work_plan_tasks SET status='skipped',result_summary=$3,result=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task_id.into(),Some(reason.clone()).into(),json!({"skip_reason":reason}).into()]).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_optional_skipped",
        "task",
        Some(task_id),
        json!({"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    get_task(db, context.tenant_id, task_id).await
}

pub async fn request_required_task_skip(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: SkipTask,
) -> Result<TaskSkipRequest, WorkPlanError> {
    let reason = validate_text(
        &input.reason,
        2000,
        "skip reason is required and must be at most 2000 characters",
    )?;
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if !task.required
        || task.task_type == "verification"
        || task.status != "pending"
        || !matches!(
            wp.status.as_str(),
            "draft" | "planned" | "in_progress" | "verification"
        )
    {
        return Err(WorkPlanError::Conflict(
            "only a Pending Required non-Verification Task can request a skip",
        ));
    }
    if task_is_blocked(&tx, context.tenant_id, task.work_plan_id, task_id).await? {
        return Err(WorkPlanError::Conflict(
            "blocked Tasks cannot request a skip before their dependencies are resolved",
        ));
    }
    let id = Uuid::new_v4();
    execute(&tx,"INSERT INTO work_plan_task_skip_requests (id,tenant_id,work_plan_id,task_id,requested_by_principal_id,reason) VALUES ($1,$2,$3,$4,$5,$6)",vec![id.into(),context.tenant_id.into(),task.work_plan_id.into(),task_id.into(),context.principal_id.into(),reason.clone().into()]).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_required_skip_requested",
        "task",
        Some(task_id),
        json!({"skip_request_id":id,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(db,"SELECT id,work_plan_id,task_id,requested_by_principal_id,reason,decision_status,created_at FROM work_plan_task_skip_requests WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),id.into()]).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn get_skip_request(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    request_id: Uuid,
) -> Result<TaskSkipRequest, WorkPlanError> {
    fetch_one(db,"SELECT id,work_plan_id,task_id,requested_by_principal_id,reason,decision_status,created_at FROM work_plan_task_skip_requests WHERE tenant_id=$1 AND id=$2",vec![tenant_id.into(),request_id.into()]).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn decide_required_task_skip(
    db: &DatabaseConnection,
    context: &AuthContext,
    request_id: Uuid,
    input: DecideSkip,
) -> Result<TaskSkipDecision, WorkPlanError> {
    let decision = input.decision.trim().to_ascii_lowercase();
    if !matches!(decision.as_str(), "approved" | "rejected") {
        return Err(WorkPlanError::Invalid(
            "decision must be approved or rejected",
        ));
    }
    let reason = validate_optional_text(input.reason, 2000, "decision reason is too long")?;
    let tx = db.begin().await?;
    let request = get_skip_request(&tx, context.tenant_id, request_id).await?;
    let wp = lock_work_plan(&tx, context.tenant_id, request.work_plan_id).await?;
    let request:TaskSkipRequest=fetch_one(&tx,"SELECT id,work_plan_id,task_id,requested_by_principal_id,reason,decision_status,created_at FROM work_plan_task_skip_requests WHERE tenant_id=$1 AND id=$2 FOR UPDATE",vec![context.tenant_id.into(),request_id.into()]).await?.ok_or(WorkPlanError::NotFound)?;
    if request.decision_status != "pending" {
        return Err(WorkPlanError::Conflict(
            "Task skip request has already been decided",
        ));
    }
    if request.requested_by_principal_id == context.principal_id {
        return Err(WorkPlanError::Conflict(
            "the requester cannot approve their own Required Task skip",
        ));
    }
    let task:WorkPlanTask=fetch_one(&tx,"SELECT id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,status,assignee_principal_id,due_at,task_payload,result_summary,result,version,created_at,updated_at FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE",vec![context.tenant_id.into(),request.task_id.into()]).await?.ok_or(WorkPlanError::NotFound)?;
    if !task.required
        || task.task_type == "verification"
        || task.status != "pending"
        || matches!(wp.status.as_str(), "completed" | "cancelled")
    {
        return Err(WorkPlanError::Conflict(
            "Task is no longer eligible for a Required skip decision",
        ));
    }
    if decision == "approved"
        && task_is_blocked(
            &tx,
            context.tenant_id,
            request.work_plan_id,
            request.task_id,
        )
        .await?
    {
        return Err(WorkPlanError::Conflict(
            "blocked Tasks cannot be skipped before their dependencies are resolved",
        ));
    }
    let id = Uuid::new_v4();
    execute(&tx,"INSERT INTO work_plan_task_skip_decisions (id,tenant_id,skip_request_id,decided_by_principal_id,decision,reason) VALUES ($1,$2,$3,$4,$5,$6)",vec![id.into(),context.tenant_id.into(),request_id.into(),context.principal_id.into(),decision.clone().into(),reason.clone().into()]).await?;
    if decision == "approved" {
        execute(&tx,"UPDATE work_plan_tasks SET status='skipped',result_summary=$3,result=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),request.task_id.into(),Some(request.reason.clone()).into(),json!({"skip_reason":request.reason,"approved_by":context.principal_id}).into()]).await?;
    }
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),request.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        request.work_plan_id,
        context.principal_id,
        if decision == "approved" {
            "task_required_skip_approved"
        } else {
            "task_required_skip_rejected"
        },
        "task",
        Some(request.task_id),
        json!({"skip_request_id":request_id,"decision":decision,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    fetch_one(db,"SELECT id,skip_request_id,decided_by_principal_id,decision,reason,created_at FROM work_plan_task_skip_decisions WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),id.into()]).await?.ok_or(WorkPlanError::NotFound)
}

pub async fn reopen_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: ExpectedVersion,
) -> Result<WorkPlanTask, WorkPlanError> {
    let reason = validate_text(
        input.reason.as_deref().unwrap_or(""),
        2000,
        "reopening a succeeded Task requires a reason",
    )?;
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if task.task_type != "manual"
        || task.status != "succeeded"
        || matches!(wp.status.as_str(), "completed" | "cancelled")
    {
        return Err(WorkPlanError::Conflict(
            "only a succeeded Manual Task in an open WorkPlan can be reopened",
        ));
    }
    execute(&tx,"UPDATE work_plan_tasks SET status='pending',result_summary=NULL,result='{}'::jsonb,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task_id.into()]).await?;
    execute(&tx,"UPDATE work_plans SET status=CASE WHEN status='verification' THEN 'in_progress' ELSE status END,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_reopened",
        "task",
        Some(task_id),
        json!({"reason":reason,"prior_status":task.status}),
    )
    .await?;
    if wp.status == "verification" {
        append_event(
            &tx,
            context.tenant_id,
            task.work_plan_id,
            context.principal_id,
            "verification_reopened",
            "work_plan",
            Some(task.work_plan_id),
            json!({"reason":"a Manual Task was explicitly reopened","task_id":task_id}),
        )
        .await?;
    }
    tx.commit().await?;
    get_task(db, context.tenant_id, task_id).await
}

pub async fn resolve_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    input: ResolveTask,
) -> Result<WorkPlanTask, WorkPlanError> {
    let reason = validate_text(&input.reason, 2000, "Task resolution reason is required")?;
    if !matches!(
        input.outcome.as_str(),
        "succeeded" | "failed" | "not_applied"
    ) {
        return Err(WorkPlanError::Invalid(
            "resolution outcome must be succeeded, failed, or not_applied",
        ));
    }
    let tx = db.begin().await?;
    let (wp, task) = lock_task_with_work_plan(&tx, context.tenant_id, task_id).await?;
    check_version(task.version, input.expected_version)?;
    if task.status != "indeterminate" || matches!(wp.status.as_str(), "completed" | "cancelled") {
        return Err(WorkPlanError::Conflict(
            "only an unresolved Indeterminate Task in an open WorkPlan can be resolved",
        ));
    }
    let attempt:Option<TaskAttempt>=fetch_one(&tx,"SELECT id,attempt_number,status,started_by_principal_id,started_at,finished_at,result_summary,result FROM work_plan_task_attempts WHERE tenant_id=$1 AND task_id=$2 AND id=$3",vec![context.tenant_id.into(),task_id.into(),input.attempt_id.into()]).await?;
    let attempt = attempt.ok_or(WorkPlanError::NotFound)?;
    if attempt.status != "indeterminate" {
        return Err(WorkPlanError::Conflict(
            "selected Attempt is not Indeterminate",
        ));
    }
    let resolution_id = Uuid::new_v4();
    execute(&tx,"INSERT INTO work_plan_task_resolutions (id,tenant_id,work_plan_id,task_id,attempt_id,resolved_by_principal_id,outcome,reason) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",vec![resolution_id.into(),context.tenant_id.into(),task.work_plan_id.into(),task_id.into(),input.attempt_id.into(),context.principal_id.into(),input.outcome.clone().into(),reason.clone().into()]).await?;
    let new_status = if input.outcome == "not_applied" {
        "pending"
    } else if input.outcome == "succeeded" {
        "succeeded"
    } else {
        "failed"
    };
    execute(&tx,"UPDATE work_plan_tasks SET status=$3,result_summary=$4,result=$5,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task_id.into(),new_status.into(),Some(reason.clone()).into(),json!({"resolution_id":resolution_id,"attempt_id":input.attempt_id,"outcome":input.outcome}).into()]).await?;
    execute(&tx,"UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),task.work_plan_id.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        "task_indeterminate_resolved",
        "attempt",
        Some(input.attempt_id),
        json!({"resolution_id":resolution_id,"outcome":input.outcome,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    get_task(db, context.tenant_id, task_id).await
}

pub async fn set_manual_progress(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: SetManualProgress,
) -> Result<WorkPlan, WorkPlanError> {
    if !(0..=100).contains(&input.value) {
        return Err(WorkPlanError::Invalid(
            "manual progress must be between 0 and 100",
        ));
    }
    let reason = validate_text(
        &input.reason,
        2000,
        "manual progress change requires a reason",
    )?;
    let tx = db.begin().await?;
    let wp = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(wp.version, input.expected_version)?;
    if wp.progress_mode == "tasks" {
        return Err(WorkPlanError::Conflict(
            "Manual progress is disabled for this WorkPlan",
        ));
    }
    if matches!(wp.status.as_str(), "completed" | "cancelled") {
        return Err(WorkPlanError::Conflict(
            "terminal WorkPlans cannot change progress",
        ));
    }
    execute(&tx,"INSERT INTO work_plan_progress_changes (tenant_id,work_plan_id,changed_by_principal_id,previous_value,new_value,reason) VALUES ($1,$2,$3,$4,$5,$6)",vec![context.tenant_id.into(),work_plan_id.into(),context.principal_id.into(),wp.manual_progress.into(),input.value.into(),reason.clone().into()]).await?;
    execute(&tx,"UPDATE work_plans SET manual_progress=$3,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),work_plan_id.into(),input.value.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "manual_progress_changed",
        "progress",
        Some(work_plan_id),
        json!({"previous":wp.manual_progress,"value":input.value,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    get_work_plan_record(db, context.tenant_id, work_plan_id).await
}

pub async fn grant_completion_exceptions(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: GrantCompletionExceptions,
) -> Result<WorkPlan, WorkPlanError> {
    let reason = validate_text(
        &input.reason,
        2000,
        "Completion Exception reason is required",
    )?;
    let mut task_ids = input.task_ids;
    task_ids.sort_unstable();
    task_ids.dedup();
    if task_ids.is_empty() || task_ids.len() > 100 {
        return Err(WorkPlanError::Invalid(
            "provide between 1 and 100 Completion Exception Task IDs",
        ));
    }
    let tx = db.begin().await?;
    let work_plan = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(work_plan.version, input.expected_version)?;
    if !matches!(work_plan.status.as_str(), "in_progress" | "verification") {
        return Err(WorkPlanError::Conflict(
            "Completion Exceptions can only be granted while a WorkPlan is In Progress or in Verification",
        ));
    }

    let eligible: Vec<TaskId> = fetch_all(
        &tx,
        "SELECT id FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=ANY($3) AND required AND status='skipped' AND task_type<>'verification' ORDER BY id",
        vec![context.tenant_id.into(), work_plan_id.into(), task_ids.clone().into()],
    )
    .await?;
    let eligible_ids: std::collections::HashSet<Uuid> =
        eligible.into_iter().map(|row| row.id).collect();
    if task_ids
        .iter()
        .any(|task_id| !eligible_ids.contains(task_id))
    {
        return Err(WorkPlanError::Conflict(
            "Completion Exceptions apply only to skipped Required non-Verification Tasks in this WorkPlan",
        ));
    }

    let mut created = 0usize;
    for task_id in &task_ids {
        let already_exists: Option<Exists> = fetch_one(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM work_plan_completion_exceptions WHERE tenant_id=$1 AND task_id=$2) AS exists",
            vec![context.tenant_id.into(), (*task_id).into()],
        )
        .await?;
        if already_exists.is_some_and(|row| row.exists) {
            continue;
        }
        execute(
            &tx,
            "INSERT INTO work_plan_completion_exceptions (tenant_id,work_plan_id,task_id,granted_by_principal_id,reason) VALUES ($1,$2,$3,$4,$5)",
            vec![context.tenant_id.into(), work_plan_id.into(), (*task_id).into(), context.principal_id.into(), reason.clone().into()],
        )
        .await?;
        created += 1;
        append_event(
            &tx,
            context.tenant_id,
            work_plan_id,
            context.principal_id,
            "completion_exception_granted",
            "task",
            Some(*task_id),
            json!({"reason":reason}),
        )
        .await?;
    }

    if created > 0 {
        execute(
            &tx,
            "UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![context.tenant_id.into(), work_plan_id.into()],
        )
        .await?;
    }

    if work_plan.status == "in_progress" {
        let unfinished: Option<Exists> = fetch_one(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM work_plan_tasks t WHERE t.tenant_id=$1 AND t.work_plan_id=$2 AND t.required AND t.task_type<>'verification' AND NOT (t.status='succeeded' OR (t.status='skipped' AND EXISTS (SELECT 1 FROM work_plan_completion_exceptions e WHERE e.tenant_id=t.tenant_id AND e.work_plan_id=t.work_plan_id AND e.task_id=t.id)))) AS exists",
            vec![context.tenant_id.into(), work_plan_id.into()],
        )
        .await?;
        let has_verification: Option<Exists> = fetch_one(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND task_type='verification' AND required) AS exists",
            vec![context.tenant_id.into(), work_plan_id.into()],
        )
        .await?;
        if !unfinished.is_some_and(|row| row.exists)
            && has_verification.is_some_and(|row| row.exists)
        {
            execute(
                &tx,
                "UPDATE work_plans SET status='verification',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='in_progress'",
                vec![context.tenant_id.into(), work_plan_id.into()],
            )
            .await?;
            append_event(
                &tx,
                context.tenant_id,
                work_plan_id,
                context.principal_id,
                "verification_started",
                "work_plan",
                Some(work_plan_id),
                json!({"reason":"required non-Verification Tasks and Completion Exceptions are resolved"}),
            )
            .await?;
        }
    }
    tx.commit().await?;
    get_work_plan_record(db, context.tenant_id, work_plan_id).await
}

/// Phase 3.2-A can execute only Pending Manual Tasks whose dependencies are
/// satisfied. Automated Tasks remain gated on the Job adapter, and Verification
/// Tasks become runnable only after the WorkPlan enters Verification. Keep this
/// decision centralized so a future executor can extend it deliberately.
async fn has_executable_work_plan_task(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
) -> Result<bool, DbErr> {
    let runnable: Option<Exists> = fetch_one(
        db,
        r#"SELECT EXISTS (
            SELECT 1
            FROM work_plan_tasks AS wp_task
            WHERE wp_task.tenant_id = $1
              AND wp_task.work_plan_id = $2
              AND wp_task.task_type = 'manual'
              AND wp_task.status = 'pending'
              AND NOT EXISTS (
                  SELECT 1
                  FROM work_plan_task_dependencies AS edge
                  JOIN work_plan_tasks AS predecessor
                    ON predecessor.tenant_id = edge.tenant_id
                   AND predecessor.work_plan_id = edge.work_plan_id
                   AND predecessor.id = edge.predecessor_task_id
                  WHERE edge.tenant_id = wp_task.tenant_id
                    AND edge.work_plan_id = wp_task.work_plan_id
                    AND edge.successor_task_id = wp_task.id
                    AND NOT (
                        predecessor.status = 'succeeded'
                        OR (predecessor.status = 'skipped'
                            AND NOT predecessor.required
                            AND edge.allow_skipped_predecessor)
                    )
              )
        ) AS exists"#,
        vec![tenant_id.into(), work_plan_id.into()],
    )
    .await?;
    Ok(runnable.is_some_and(|row| row.exists))
}

pub async fn transition_work_plan(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    expected_version: i64,
    action: &str,
    reason: Option<String>,
) -> Result<WorkPlan, WorkPlanError> {
    let reason = validate_optional_text(reason, 2000, "reason is too long")?;
    let tx = db.begin().await?;
    let wp = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(wp.version, expected_version)?;
    let (next, start_now) = match (action, wp.status.as_str()) {
        ("plan", "draft") => {
            let target:Option<Exists>=fetch_one(&tx,"SELECT EXISTS(SELECT 1 FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 AND target_role='target') AS exists",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
            if !target.is_some_and(|x| x.exists) {
                return Err(WorkPlanError::Conflict(
                    "WorkPlan requires at least one Resource target before planning",
                ));
            }
            if wp.responsible_principal_id.is_none() {
                return Err(WorkPlanError::Conflict(
                    "WorkPlan requires a responsible assignee before planning",
                ));
            }
            ("planned", false)
        }
        ("start", "planned") => {
            let has_runnable_manual_task =
                has_executable_work_plan_task(&tx, context.tenant_id, work_plan_id).await?;
            if !has_runnable_manual_task && reason.is_none() {
                return Err(WorkPlanError::Conflict(
                    "starting a WorkPlan without an executable Task requires a work-start reason",
                ));
            }
            if wp.actual_started_at.is_some() {
                return Err(WorkPlanError::Conflict(
                    "WorkPlan actual_started_at has already been recorded",
                ));
            }
            ("in_progress", true)
        }
        ("suspend", "in_progress" | "verification") => ("suspended", false),
        ("resume", "suspended") => ("in_progress", false),
        ("fail", "in_progress" | "verification" | "suspended") => {
            if reason.as_deref().unwrap_or("").is_empty() {
                return Err(WorkPlanError::Invalid(
                    "failing a WorkPlan requires a reason",
                ));
            }
            ("failed", false)
        }
        ("cancel", status) if !matches!(status, "completed" | "cancelled") => {
            let blockers:Option<Exists>=fetch_one(&tx,"SELECT EXISTS(SELECT 1 FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND status IN ('running','indeterminate')) AS exists",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
            if blockers.is_some_and(|x| x.exists) {
                return Err(WorkPlanError::Conflict(
                    "running or Indeterminate Tasks must be resolved before cancelling the WorkPlan",
                ));
            }
            close_out_work_plan_protection_requests(
                &tx,
                context.tenant_id,
                work_plan_id,
                context.principal_id,
                reason.as_deref().unwrap_or("WorkPlan cancelled"),
            )
            .await?;
            execute(&tx,"UPDATE work_plan_tasks SET status='cancelled',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND work_plan_id=$2 AND status='pending'",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
            ("cancelled", false)
        }
        _ => {
            return Err(WorkPlanError::Conflict(
                "WorkPlan action is invalid for its current state",
            ));
        }
    };
    if start_now {
        let updated = execute(
            &tx,
            "UPDATE work_plans SET status=$3,actual_started_at=clock_timestamp(),version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND actual_started_at IS NULL",
            vec![context.tenant_id.into(), work_plan_id.into(), next.into()],
        )
        .await?;
        if updated.rows_affected() != 1 {
            return Err(WorkPlanError::Conflict(
                "WorkPlan actual_started_at has already been recorded",
            ));
        }
    } else {
        execute(&tx,"UPDATE work_plans SET status=$3,result_summary=CASE WHEN $3='failed' THEN $4 ELSE result_summary END,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),work_plan_id.into(),next.into(),reason.clone().into()]).await?;
    }
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        action,
        "work_plan",
        Some(work_plan_id),
        json!({"from":wp.status,"to":next,"reason":reason}),
    )
    .await?;
    tx.commit().await?;
    get_work_plan_record(db, context.tenant_id, work_plan_id).await
}

pub async fn complete_work_plan(
    db: &DatabaseConnection,
    context: &AuthContext,
    work_plan_id: Uuid,
    input: CompleteWorkPlan,
    override_tasks: Option<Vec<Uuid>>,
    override_reason: Option<String>,
) -> Result<WorkPlan, WorkPlanError> {
    let result = validate_text(
        &input.result_summary,
        4000,
        "WorkPlan completion result is required",
    )?;
    let notes = validate_optional_text(
        input.completion_notes,
        8000,
        "completion notes are too long",
    )?;
    let override_reason = override_reason
        .map(|v| validate_text(&v, 2000, "Completion Exception reason is required"))
        .transpose()?;
    let mut requested_exceptions = override_tasks.unwrap_or_default();
    requested_exceptions.sort_unstable();
    requested_exceptions.dedup();
    if requested_exceptions.len() > 100 {
        return Err(WorkPlanError::Invalid(
            "at most 100 Completion Exceptions may be recorded at once",
        ));
    }
    if !requested_exceptions.is_empty() && override_reason.is_none() {
        return Err(WorkPlanError::Invalid(
            "Completion Exception reason is required",
        ));
    }
    let tx = db.begin().await?;
    let wp = lock_work_plan(&tx, context.tenant_id, work_plan_id).await?;
    check_version(wp.version, input.expected_version)?;
    if !matches!(wp.status.as_str(), "in_progress" | "verification") {
        return Err(WorkPlanError::Conflict(
            "only an In Progress or Verification WorkPlan can be completed",
        ));
    }
    let required_skips:Vec<TaskId>=fetch_all(&tx,"SELECT id FROM work_plan_tasks t WHERE tenant_id=$1 AND work_plan_id=$2 AND required AND status='skipped' AND task_type<>'verification' ORDER BY id",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    let current_exceptions:Vec<TaskId>=fetch_all(&tx,"SELECT task_id AS id FROM work_plan_completion_exceptions WHERE tenant_id=$1 AND work_plan_id=$2",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    let mut exception_ids: Vec<Uuid> = current_exceptions.into_iter().map(|r| r.id).collect();
    if requested_exceptions
        .iter()
        .any(|id| !required_skips.iter().any(|t| t.id == *id))
    {
        return Err(WorkPlanError::Conflict(
            "Completion Exceptions may only cover skipped Required non-Verification Tasks",
        ));
    }
    let new_exceptions: Vec<Uuid> = requested_exceptions
        .iter()
        .copied()
        .filter(|id| !exception_ids.contains(id))
        .collect();
    for task_id in new_exceptions {
        execute(&tx,"INSERT INTO work_plan_completion_exceptions (tenant_id,work_plan_id,task_id,granted_by_principal_id,reason) VALUES ($1,$2,$3,$4,$5)",vec![context.tenant_id.into(),work_plan_id.into(),task_id.into(),context.principal_id.into(),override_reason.clone().unwrap().into()]).await?;
        exception_ids.push(task_id);
        append_event(
            &tx,
            context.tenant_id,
            work_plan_id,
            context.principal_id,
            "completion_exception_granted",
            "task",
            Some(task_id),
            json!({"reason":override_reason}),
        )
        .await?;
    }
    let blockers:Option<Exists>=fetch_one(&tx,"SELECT EXISTS(SELECT 1 FROM work_plan_tasks t WHERE t.tenant_id=$1 AND t.work_plan_id=$2 AND (t.status IN ('running','indeterminate') OR (t.required AND t.status<>'succeeded' AND NOT (t.status='skipped' AND EXISTS (SELECT 1 FROM work_plan_completion_exceptions e WHERE e.tenant_id=t.tenant_id AND e.work_plan_id=t.work_plan_id AND e.task_id=t.id))))) AS exists",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    if blockers.is_some_and(|x| x.exists) {
        return Err(WorkPlanError::Conflict(
            "required Tasks, Verification, or unresolved Attempts are not complete",
        ));
    }
    let active:Option<Exists>=fetch_one(&tx,"SELECT EXISTS(SELECT 1 FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND task_type='verification' AND required AND status<>'succeeded') AS exists",vec![context.tenant_id.into(),work_plan_id.into()]).await?;
    if active.is_some_and(|x| x.exists) {
        return Err(WorkPlanError::Conflict(
            "all Verification Tasks must succeed before WorkPlan completion",
        ));
    }
    close_out_work_plan_protection_requests(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "WorkPlan completed",
    )
    .await?;
    execute(&tx,"UPDATE work_plans SET status='completed',actual_completed_at=clock_timestamp(),result_summary=$3,completion_notes=$4,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",vec![context.tenant_id.into(),work_plan_id.into(),result.into(),notes.into()]).await?;
    append_event(
        &tx,
        context.tenant_id,
        work_plan_id,
        context.principal_id,
        "completed",
        "work_plan",
        Some(work_plan_id),
        json!({"completion_exception_task_ids":requested_exceptions,"reason":override_reason}),
    )
    .await?;
    tx.commit().await?;
    get_work_plan_record(db, context.tenant_id, work_plan_id).await
}

#[derive(FromQueryResult)]
struct TaskId {
    id: Uuid,
}
