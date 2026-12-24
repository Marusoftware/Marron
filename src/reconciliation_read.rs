//! Tenant-scoped read projections for the Reconciliation UI.
//!
//! State transitions, Audit records, and Outbox events remain owned by the
//! existing domain transaction and database trigger. This module only reads
//! those records and joins the linked evidence for presentation.

use std::collections::HashSet;

use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, EntityTrait, FromQueryResult, QueryFilter,
    QueryOrder, Statement, Value,
};
use serde::Serialize;
use serde_json::{Value as JsonValue, json};
use uuid::Uuid;

use crate::entities::{
    device_observation, device_plan_request, device_snapshot, discovery_authorization,
    drift_candidate, reconciliation_state_transition, resource, resource_desired_state,
    resource_reconciliation,
};

const MAX_PAGE_SIZE: u64 = 100;

#[derive(Debug)]
pub enum ReconciliationReadError {
    Invalid(&'static str),
    Conflict(&'static str),
    NotFound,
    Database(sea_orm::DbErr),
    Reconciliation(crate::reconciliation::ReconciliationError),
    Operations(crate::operations::OperationsError),
    WorkPlan(crate::workplans::WorkPlanError),
    Jobs(crate::jobs::JobsError),
}

impl std::fmt::Display for ReconciliationReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::Conflict(message) => formatter.write_str(message),
            Self::NotFound => formatter.write_str("Reconciliation not found"),
            Self::Database(_) => formatter.write_str("Reconciliation read failed"),
            Self::Reconciliation(error) => write!(formatter, "{error}"),
            Self::Operations(error) => write!(formatter, "{error}"),
            Self::WorkPlan(error) => write!(formatter, "{error}"),
            Self::Jobs(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for ReconciliationReadError {}

impl From<sea_orm::DbErr> for ReconciliationReadError {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<crate::reconciliation::ReconciliationError> for ReconciliationReadError {
    fn from(error: crate::reconciliation::ReconciliationError) -> Self {
        Self::Reconciliation(error)
    }
}

impl From<crate::operations::OperationsError> for ReconciliationReadError {
    fn from(error: crate::operations::OperationsError) -> Self {
        Self::Operations(error)
    }
}

impl From<crate::workplans::WorkPlanError> for ReconciliationReadError {
    fn from(error: crate::workplans::WorkPlanError) -> Self {
        Self::WorkPlan(error)
    }
}

impl From<crate::jobs::JobsError> for ReconciliationReadError {
    fn from(error: crate::jobs::JobsError) -> Self {
        Self::Jobs(error)
    }
}

fn statement(db: &impl ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(db.get_database_backend(), sql, values)
}

async fn fetch_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, ReconciliationReadError> {
    Ok(db
        .query_one_raw(statement(db, sql, values))
        .await?
        .as_ref()
        .map(|row| T::from_query_result(row, ""))
        .transpose()?)
}

async fn fetch_all<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Vec<T>, ReconciliationReadError> {
    Ok(db
        .query_all_raw(statement(db, sql, values))
        .await?
        .iter()
        .map(|row| T::from_query_result(row, ""))
        .collect::<Result<Vec<_>, _>>()?)
}

async fn load_reconciliation(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    reconciliation_id: Uuid,
) -> Result<resource_reconciliation::Model, ReconciliationReadError> {
    match crate::reconciliation::get(db, tenant_id, reconciliation_id).await {
        Ok(item) => Ok(item),
        Err(crate::reconciliation::ReconciliationError::NotFound) => {
            Err(ReconciliationReadError::NotFound)
        }
        Err(error) => Err(ReconciliationReadError::Reconciliation(error)),
    }
}

#[derive(Debug, Clone)]
pub struct ReconciliationListQuery {
    pub limit: u64,
    pub offset: u64,
    pub status: Option<String>,
    pub resource_id: Option<Uuid>,
}

#[derive(Debug, Serialize, FromQueryResult)]
pub struct ReconciliationListItem {
    pub id: Uuid,
    pub resource_id: Uuid,
    resource_name: String,
    resource_kind: String,
    device_plan_request_id: Option<Uuid>,
    device_plan_request_status: Option<String>,
    drift_candidate_id: Option<Uuid>,
    source_path: Option<String>,
    desired_state_version: Option<i64>,
    desired_value: Option<JsonValue>,
    observed_value: Option<JsonValue>,
    pub status: String,
    revision: i64,
    plan_id: Option<Uuid>,
    plan_digest: Option<String>,
    plan_status: Option<String>,
    pub work_plan_id: Option<Uuid>,
    work_plan_title: Option<String>,
    work_plan_status: Option<String>,
    pub work_plan_task_id: Option<Uuid>,
    task_status: Option<String>,
    pub job_id: Option<Uuid>,
    job_status: Option<String>,
    job_attempts: Option<i16>,
    verification_started_at: Option<chrono::DateTime<chrono::Utc>>,
    verification_attempt_count: Option<i32>,
    verification_next_attempt_at: Option<chrono::DateTime<chrono::Utc>>,
    verification_last_error: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize)]
pub struct ReconciliationPage {
    pub items: Vec<ReconciliationListItem>,
    pub limit: u64,
    pub offset: u64,
    pub total: i64,
}

/// Resource-scoped visibility applied to the Reconciliation read projection.
/// `operations` controls whether the Reconciliation row itself is visible;
/// the other sets control whether their corresponding related projection is
/// included on that visible row.
#[derive(Debug, Clone, Default)]
pub struct ReconciliationReadPermissions {
    pub operations: HashSet<Uuid>,
    pub discovery: HashSet<Uuid>,
    pub workplans: HashSet<Uuid>,
    pub jobs: HashSet<Uuid>,
    pub audit: HashSet<Uuid>,
    /// WorkPlans and their projections are visible only when the caller can
    /// read every Resource targeted by that WorkPlan.
    pub work_plan_ids: HashSet<Uuid>,
    /// Tasks and Jobs are additionally gated by jobs:read on every target.
    pub jobs_work_plan_ids: HashSet<Uuid>,
}

#[derive(Debug, Clone, FromQueryResult)]
pub struct ReconciliationLinkedResourceScope {
    pub work_plan_id: Uuid,
    pub resource_id: Uuid,
}

/// Expand visible Reconciliation candidates to the complete Resource scope of
/// every linked WorkPlan. WorkPlans can target multiple Resources, so checking
/// only the Reconciliation's primary Resource would expose other targets.
pub async fn linked_resource_scopes(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    visible_resource_ids: &[Uuid],
) -> Result<Vec<ReconciliationLinkedResourceScope>, ReconciliationReadError> {
    if visible_resource_ids.is_empty() {
        return Ok(Vec::new());
    }
    fetch_all(
        db,
        "SELECT DISTINCT reconciliation.work_plan_id,scope.resource_id \
         FROM resource_reconciliations reconciliation \
         JOIN ( \
           SELECT tenant_id,work_plan_id,resource_id FROM work_plan_resource_targets \
           UNION \
           SELECT tenant_id,work_plan_id,resource_id FROM resource_reconciliations \
            WHERE work_plan_id IS NOT NULL \
         ) scope ON scope.tenant_id=reconciliation.tenant_id \
                AND scope.work_plan_id=reconciliation.work_plan_id \
         WHERE reconciliation.tenant_id=$1 \
           AND reconciliation.resource_id=ANY($2::uuid[]) \
           AND reconciliation.work_plan_id IS NOT NULL \
         ORDER BY reconciliation.work_plan_id,scope.resource_id",
        vec![tenant_id.into(), visible_resource_ids.to_vec().into()],
    )
    .await
}

#[derive(FromQueryResult)]
struct ResourceIdRow {
    resource_id: Uuid,
}

fn validate_status_filter(status: Option<&str>) -> Result<(), ReconciliationReadError> {
    if let Some(status) = status
        && ![
            "pending",
            "processing",
            "plan_ready",
            "awaiting_approval",
            "ready_to_execute",
            "executing",
            "verification_pending",
            "converged",
            "conflict",
            "unsupported",
            "failed",
            "indeterminate",
            "superseded",
            "cancelled",
        ]
        .contains(&status)
    {
        return Err(ReconciliationReadError::Invalid(
            "unknown Reconciliation status filter",
        ));
    }
    Ok(())
}

/// Return the distinct Resources represented by the requested Tenant-scoped
/// Reconciliations. The HTTP layer batch-evaluates all Resource Policies for
/// this bounded set before asking `list_with_permissions` to paginate.
pub async fn resource_ids(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    query: &ReconciliationListQuery,
) -> Result<Vec<Uuid>, ReconciliationReadError> {
    validate_status_filter(query.status.as_deref())?;
    let rows: Vec<ResourceIdRow> = fetch_all(
        db,
        "SELECT DISTINCT resource_id FROM resource_reconciliations \
         WHERE tenant_id=$1 AND ($2::text IS NULL OR status=$2) \
           AND ($3::uuid IS NULL OR resource_id=$3) ORDER BY resource_id",
        vec![
            tenant_id.into(),
            query.status.clone().into(),
            query.resource_id.into(),
        ],
    )
    .await?;
    Ok(rows.into_iter().map(|row| row.resource_id).collect())
}

#[cfg(test)]
pub async fn list(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    query: ReconciliationListQuery,
) -> Result<ReconciliationPage, ReconciliationReadError> {
    list_internal(db, tenant_id, query, None).await
}

/// List only Reconciliations on Resources allowed by `operations:read`, with
/// total and pagination computed from that filtered set. Related data is
/// independently redacted according to its matching Resource-scoped Policy.
pub async fn list_with_permissions(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    query: ReconciliationListQuery,
    permissions: &ReconciliationReadPermissions,
) -> Result<ReconciliationPage, ReconciliationReadError> {
    list_internal(db, tenant_id, query, Some(permissions)).await
}

async fn list_internal(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    query: ReconciliationListQuery,
    permissions: Option<&ReconciliationReadPermissions>,
) -> Result<ReconciliationPage, ReconciliationReadError> {
    let limit = query.limit.clamp(1, MAX_PAGE_SIZE);
    let offset = query.offset.min(i64::MAX as u64);
    validate_status_filter(query.status.as_deref())?;

    if let Some(permissions) = permissions
        && permissions.operations.is_empty()
    {
        return Ok(ReconciliationPage {
            items: Vec::new(),
            limit,
            offset,
            total: 0,
        });
    }

    let filter_values = vec![
        tenant_id.into(),
        query.status.clone().into(),
        query.resource_id.into(),
    ];
    let resource_filter =
        permissions.map(|permissions| permissions.operations.iter().copied().collect::<Vec<_>>());
    let resource_predicate = if resource_filter.is_some() {
        " AND r.resource_id=ANY($4::uuid[])"
    } else {
        ""
    };
    let mut count_sql = "SELECT count(*)::bigint AS total FROM resource_reconciliations r \
         WHERE r.tenant_id=$1 AND ($2::text IS NULL OR r.status=$2) \
           AND ($3::uuid IS NULL OR r.resource_id=$3)"
        .to_owned();
    let mut count_values = filter_values.clone();
    if let Some(ids) = &resource_filter {
        count_sql.push_str(resource_predicate);
        count_values.push(ids.clone().into());
    }
    let total: CountRow = fetch_one(db, &count_sql, count_values)
        .await?
        .expect("count query always returns one row");

    let mut values = filter_values;
    if let Some(ids) = &resource_filter {
        values.push(ids.clone().into());
    }
    let limit_placeholder = values.len() + 1;
    let offset_placeholder = values.len() + 2;
    values.push((limit as i64).into());
    values.push((offset as i64).into());
    let items: Vec<ReconciliationListItem> = fetch_all(
        db,
        &format!("SELECT r.id,r.resource_id,resource.name AS resource_name,resource.kind AS resource_kind, \
                r.device_plan_request_id,request.status AS device_plan_request_status, \
                r.drift_candidate_id,r.source_path,r.desired_state_version,r.desired_value,r.observed_value, \
                r.status,r.revision,r.plan_id,plan.plan_digest,plan.status AS plan_status, \
                r.work_plan_id,work_plan.title AS work_plan_title,work_plan.status AS work_plan_status, \
                r.work_plan_task_id,task.status AS task_status,r.job_id,job.status AS job_status, \
                job.attempts AS job_attempts,lease.verification_started_at, \
                lease.attempt_count AS verification_attempt_count,lease.next_attempt_at AS verification_next_attempt_at, \
                lease.last_error AS verification_last_error,r.created_at,r.updated_at \
         FROM resource_reconciliations r \
         JOIN resources resource ON resource.tenant_id=r.tenant_id AND resource.id=r.resource_id \
         JOIN device_plan_requests request ON request.tenant_id=r.tenant_id AND request.id=r.device_plan_request_id \
         LEFT JOIN operation_plans plan ON plan.tenant_id=r.tenant_id AND plan.id=r.plan_id \
         LEFT JOIN work_plans work_plan ON work_plan.tenant_id=r.tenant_id AND work_plan.id=r.work_plan_id \
         LEFT JOIN work_plan_tasks task ON task.tenant_id=r.tenant_id AND task.id=r.work_plan_task_id \
         LEFT JOIN jobs job ON job.tenant_id=r.tenant_id AND job.id=r.job_id \
         LEFT JOIN reconciliation_verification_leases lease ON lease.tenant_id=r.tenant_id AND lease.reconciliation_id=r.id \
         WHERE r.tenant_id=$1 AND ($2::text IS NULL OR r.status=$2) \
           AND ($3::uuid IS NULL OR r.resource_id=$3){resource_predicate} \
         ORDER BY r.updated_at DESC,r.id DESC LIMIT ${limit_placeholder} OFFSET ${offset_placeholder}"),
        values,
    )
    .await?;

    let mut items = items;
    if let Some(permissions) = permissions {
        for item in &mut items {
            if !permissions.discovery.contains(&item.resource_id) {
                item.device_plan_request_id = None;
                item.device_plan_request_status = None;
                item.drift_candidate_id = None;
                item.source_path = None;
                item.desired_state_version = None;
                item.desired_value = None;
                item.observed_value = None;
            }
            if !item
                .work_plan_id
                .is_some_and(|id| permissions.work_plan_ids.contains(&id))
            {
                item.work_plan_id = None;
                item.work_plan_title = None;
                item.work_plan_status = None;
                item.work_plan_task_id = None;
                item.task_status = None;
                item.job_id = None;
                item.job_status = None;
                item.job_attempts = None;
            } else if item
                .work_plan_id
                .is_some_and(|id| !permissions.jobs_work_plan_ids.contains(&id))
            {
                item.work_plan_task_id = None;
                item.task_status = None;
                item.job_id = None;
                item.job_status = None;
                item.job_attempts = None;
            }
        }
    }

    Ok(ReconciliationPage {
        items,
        limit,
        offset,
        total: total.total,
    })
}

#[derive(FromQueryResult)]
struct CountRow {
    total: i64,
}

#[derive(FromQueryResult)]
struct VerificationLeaseRow {
    verification_started_at: chrono::DateTime<chrono::Utc>,
    attempt_count: i32,
    next_attempt_at: chrono::DateTime<chrono::Utc>,
    lease_until: Option<chrono::DateTime<chrono::Utc>>,
    lease_generation: i64,
    last_error: Option<String>,
}

pub async fn get(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    reconciliation_id: Uuid,
) -> Result<JsonValue, ReconciliationReadError> {
    let reconciliation = load_reconciliation(db, tenant_id, reconciliation_id).await?;
    let resource_model = resource::Entity::find_by_id(reconciliation.resource_id)
        .filter(resource::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .ok_or(ReconciliationReadError::NotFound)?;
    let request = device_plan_request::Entity::find_by_id(reconciliation.device_plan_request_id)
        .filter(device_plan_request::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?;
    let drift = drift_candidate::Entity::find_by_id(reconciliation.drift_candidate_id)
        .filter(drift_candidate::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?;
    let source_observation =
        device_observation::Entity::find_by_id(reconciliation.source_observation_id)
            .filter(device_observation::Column::TenantId.eq(tenant_id))
            .one(db)
            .await?;
    let source_snapshot = device_snapshot::Entity::find_by_id(reconciliation.source_snapshot_id)
        .filter(device_snapshot::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?;
    let desired = resource_desired_state::Entity::find_by_id(reconciliation.desired_state_id)
        .filter(resource_desired_state::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?;
    let authorization =
        discovery_authorization::Entity::find_by_id(reconciliation.discovery_authorization_id)
            .filter(discovery_authorization::Column::TenantId.eq(tenant_id))
            .one(db)
            .await?;
    let latest_observation = device_observation::Entity::find()
        .filter(device_observation::Column::TenantId.eq(tenant_id))
        .filter(device_observation::Column::ResourceId.eq(reconciliation.resource_id))
        .order_by_desc(device_observation::Column::ObservedAt)
        .order_by_desc(device_observation::Column::Id)
        .one(db)
        .await?;
    let latest_snapshot = if let Some(observation) = latest_observation.as_ref() {
        device_snapshot::Entity::find()
            .filter(device_snapshot::Column::TenantId.eq(tenant_id))
            .filter(device_snapshot::Column::ResourceId.eq(reconciliation.resource_id))
            .filter(device_snapshot::Column::ObservationId.eq(observation.id))
            .one(db)
            .await?
    } else {
        None
    };
    let verification_lease: Option<VerificationLeaseRow> = fetch_one(
        db,
        "SELECT verification_started_at,attempt_count,next_attempt_at,lease_until,lease_generation,last_error \
         FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2",
        vec![tenant_id.into(), reconciliation_id.into()],
    )
    .await?;
    let history = crate::reconciliation::history(db, tenant_id, reconciliation_id).await?;

    let plan = if let Some(plan_id) = reconciliation.plan_id {
        Some(crate::operations::get_plan(db, tenant_id, plan_id).await?)
    } else {
        None
    };
    let work_plan = if let Some(work_plan_id) = reconciliation.work_plan_id {
        match crate::workplans::get_work_plan(db, tenant_id, work_plan_id, 50, 0).await {
            Ok(value) => Some(value),
            Err(crate::workplans::WorkPlanError::NotFound) => None,
            Err(error) => return Err(error.into()),
        }
    } else {
        None
    };
    let task = if let Some(task_id) = reconciliation.work_plan_task_id {
        match crate::workplans::get_task_details(db, tenant_id, task_id).await {
            Ok(value) => Some(value),
            Err(crate::workplans::WorkPlanError::NotFound) => None,
            Err(error) => return Err(error.into()),
        }
    } else {
        None
    };
    let job = if let Some(job_id) = reconciliation.job_id {
        crate::jobs::get_job(db, tenant_id, job_id).await?
    } else {
        None
    };
    let job_attempts = if let Some(job_id) = reconciliation.job_id {
        crate::jobs::list_job_attempts(db, tenant_id, job_id, 100).await?
    } else {
        Vec::new()
    };

    let history = history
        .into_iter()
        .map(|item| {
            json!({
                "id": item.id,
                "revision": item.revision,
                "from_state": item.from_state,
                "to_state": item.to_state,
                "actor_principal_id": item.actor_principal_id,
                "metadata": item.metadata,
                "created_at": item.created_at,
            })
        })
        .collect::<Vec<_>>();
    let lease_json = verification_lease.map(|lease| {
        json!({
            "verification_started_at": lease.verification_started_at,
            "attempt_count": lease.attempt_count,
            "next_attempt_at": lease.next_attempt_at,
            "lease_until": lease.lease_until,
            "lease_generation": lease.lease_generation,
            "last_error": lease.last_error,
        })
    });

    Ok(json!({
        "reconciliation": {
            "id": reconciliation.id,
            "tenant_id": reconciliation.tenant_id,
            "resource_id": reconciliation.resource_id,
            "device_plan_request_id": reconciliation.device_plan_request_id,
            "drift_candidate_id": reconciliation.drift_candidate_id,
            "source_observation_id": reconciliation.source_observation_id,
            "source_snapshot_id": reconciliation.source_snapshot_id,
            "desired_state_id": reconciliation.desired_state_id,
            "desired_state_version": reconciliation.desired_state_version,
            "desired_state_digest": reconciliation.desired_state_digest,
            "desired_state_snapshot": reconciliation.desired_state_snapshot,
            "source_path": reconciliation.source_path,
            "desired_value": reconciliation.desired_value,
            "observed_value": reconciliation.observed_value,
            "discovery_authorization_id": reconciliation.discovery_authorization_id,
            "discovery_adapter_id": reconciliation.discovery_adapter_id,
            "authorization_fingerprint": reconciliation.authorization_fingerprint,
            "requested_by_principal_id": reconciliation.requested_by_principal_id,
            "source_request_payload": reconciliation.source_request_payload,
            "request_fingerprint": reconciliation.request_fingerprint,
            "status": reconciliation.status,
            "revision": reconciliation.revision,
            "plan_id": reconciliation.plan_id,
            "plan_digest": reconciliation.plan_digest,
            "work_plan_id": reconciliation.work_plan_id,
            "work_plan_task_id": reconciliation.work_plan_task_id,
            "job_id": reconciliation.job_id,
            "last_transition_principal_id": reconciliation.last_transition_principal_id,
            "transition_metadata": reconciliation.transition_metadata,
            "created_at": reconciliation.created_at,
            "updated_at": reconciliation.updated_at,
        },
        "resource": {
            "id": resource_model.id,
            "name": resource_model.name,
            "kind": resource_model.kind,
            "lifecycle": resource_model.lifecycle,
        },
        "request": request.map(|item| json!({
            "id": item.id,
            "status": item.status,
            "request_payload": item.request_payload,
            "request_fingerprint": item.request_fingerprint,
            "result_code": item.result_code,
            "result_message": item.result_message,
            "created_at": item.created_at,
            "completed_at": item.completed_at,
        })),
        "drift": drift.map(|item| json!({
            "id": item.id,
            "path": item.path,
            "status": item.status,
            "desired_value": item.desired_value,
            "observed_value": item.observed_value,
            "first_seen_at": item.first_seen_at,
            "last_seen_at": item.last_seen_at,
            "note": item.note,
        })),
        "source_observation": source_observation.map(|item| json!({
            "id": item.id,
            "authorization_id": item.authorization_id,
            "adapter_id": item.adapter_id,
            "protocol": item.protocol,
            "observed_at": item.observed_at,
            "received_at": item.received_at,
            "success": item.success,
            "normalized_data": item.normalized_data,
            "error_code": item.error_code,
            "error_message": item.error_message,
        })),
        "source_snapshot": source_snapshot.map(|item| json!({
            "id": item.id,
            "observation_id": item.observation_id,
            "normalized_data": item.normalized_data,
            "created_at": item.created_at,
        })),
        "desired_state": desired.map(|item| json!({
            "id": item.id,
            "version": item.version,
            "state": item.state,
            "updated_by_principal_id": item.updated_by_principal_id,
            "updated_at": item.updated_at,
            "is_current_revision": item.version == reconciliation.desired_state_version
                && item.state == reconciliation.desired_state_snapshot,
        })),
        "authorization": authorization.map(|item| json!({
            "id": item.id,
            "adapter_id": item.adapter_id,
            "enabled": item.enabled,
            "read_allowed": item.read_allowed,
            "config_change_allowed": item.config_change_allowed,
            "target": item.target,
            "updated_at": item.updated_at,
            "matches_captured_fingerprint": crate::reconciliation::authorization_fingerprint(&item)
                .map(|value| value == reconciliation.authorization_fingerprint).unwrap_or(false),
        })),
        "latest_observation": latest_observation.map(|item| json!({
            "id": item.id,
            "authorization_id": item.authorization_id,
            "observed_at": item.observed_at,
            "received_at": item.received_at,
            "success": item.success,
            "normalized_data": item.normalized_data,
            "error_code": item.error_code,
            "error_message": item.error_message,
        })),
        "latest_snapshot": latest_snapshot.map(|item| json!({
            "id": item.id,
            "observation_id": item.observation_id,
            "normalized_data": item.normalized_data,
            "created_at": item.created_at,
        })),
        "verification": lease_json,
        "plan": plan,
        "work_plan": work_plan,
        "task": task,
        "job": job,
        "job_attempts": job_attempts,
        "history": history,
    }))
}

/// Remove related projections which the caller cannot read on the target
/// Resource. The primary Reconciliation and Resource remain available to an
/// `operations:read` caller even when Discovery / WorkPlan / Job read access is
/// independently denied.
pub fn redact_detail(
    detail: &mut JsonValue,
    discovery_read: bool,
    workplans_read: bool,
    jobs_read: bool,
) {
    let Some(root) = detail.as_object_mut() else {
        return;
    };
    if !discovery_read {
        for key in [
            "request",
            "drift",
            "source_observation",
            "source_snapshot",
            "desired_state",
            "authorization",
            "latest_observation",
            "latest_snapshot",
        ] {
            root.remove(key);
        }
        if let Some(reconciliation) = root
            .get_mut("reconciliation")
            .and_then(JsonValue::as_object_mut)
        {
            for key in [
                "device_plan_request_id",
                "drift_candidate_id",
                "source_observation_id",
                "source_snapshot_id",
                "desired_state_id",
                "desired_state_version",
                "desired_state_digest",
                "desired_state_snapshot",
                "source_path",
                "desired_value",
                "observed_value",
                "discovery_authorization_id",
                "discovery_adapter_id",
                "authorization_fingerprint",
                "source_request_payload",
                "request_fingerprint",
            ] {
                reconciliation.remove(key);
            }
        }
    }
    if !workplans_read {
        root.remove("work_plan");
        if let Some(reconciliation) = root
            .get_mut("reconciliation")
            .and_then(JsonValue::as_object_mut)
        {
            reconciliation.remove("work_plan_id");
        }
    }
    if !jobs_read {
        for key in ["task", "job", "job_attempts"] {
            root.remove(key);
        }
        if let Some(reconciliation) = root
            .get_mut("reconciliation")
            .and_then(JsonValue::as_object_mut)
        {
            reconciliation.remove("work_plan_task_id");
            reconciliation.remove("job_id");
        }
        if let Some(work_plan) = root.get_mut("work_plan").and_then(JsonValue::as_object_mut) {
            work_plan.remove("tasks");
            if let Some(history) = work_plan
                .get_mut("history")
                .and_then(JsonValue::as_array_mut)
            {
                history.retain(|event| {
                    !event
                        .get("object_kind")
                        .and_then(JsonValue::as_str)
                        .is_some_and(|kind| matches!(kind, "task" | "attempt" | "evidence"))
                        && !event.get("metadata").is_some_and(|metadata| {
                            json_has_any_key(metadata, &["job_id", "task_id"])
                        })
                });
                for event in history {
                    if let Some(metadata) = event.get_mut("metadata") {
                        redact_event_json(metadata, discovery_read, workplans_read, jobs_read);
                    }
                }
            }
        }
    }
    if let Some(reconciliation) = root
        .get_mut("reconciliation")
        .and_then(JsonValue::as_object_mut)
        && let Some(metadata) = reconciliation.get_mut("transition_metadata")
    {
        redact_event_json(metadata, discovery_read, workplans_read, jobs_read);
    }
    if let Some(history) = root.get_mut("history").and_then(JsonValue::as_array_mut) {
        for transition in history {
            if let Some(metadata) = transition.get_mut("metadata") {
                redact_event_json(metadata, discovery_read, workplans_read, jobs_read);
            }
        }
    }
}

#[derive(Debug, Serialize, FromQueryResult)]
struct AuditHistoryItem {
    id: Uuid,
    principal_id: Option<Uuid>,
    resource_id: Option<Uuid>,
    event_type: String,
    metadata: JsonValue,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize, FromQueryResult)]
struct OutboxHistoryItem {
    id: Uuid,
    event_key: String,
    event_type: String,
    aggregate_type: String,
    aggregate_id: Uuid,
    available_at: chrono::DateTime<chrono::Utc>,
    attempts: i32,
    lease_until: Option<chrono::DateTime<chrono::Utc>>,
    lease_active: bool,
    generation: i64,
    delivered_at: Option<chrono::DateTime<chrono::Utc>>,
    last_error_code: Option<String>,
    last_error_message: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
    consumer_receipts: JsonValue,
    payload: JsonValue,
}

#[cfg(test)]
pub async fn events(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    reconciliation_id: Uuid,
) -> Result<JsonValue, ReconciliationReadError> {
    events_with_permissions(db, tenant_id, reconciliation_id, true, true, true).await
}

/// Read the Audit / Outbox projection for a single Resource, while filtering
/// references to Discovery, WorkPlan, and Job records whose Resource-scoped
/// read Policies are not granted.
pub async fn events_with_permissions(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    reconciliation_id: Uuid,
    discovery_read: bool,
    workplans_read: bool,
    jobs_read: bool,
) -> Result<JsonValue, ReconciliationReadError> {
    let reconciliation = load_reconciliation(db, tenant_id, reconciliation_id).await?;
    let mut audit: Vec<AuditHistoryItem> = fetch_all(
        db,
        "SELECT id,principal_id,resource_id,event_type,metadata,created_at \
         FROM audit_events WHERE tenant_id=$1 AND ( \
           metadata->>'reconciliation_id'=$2 OR \
           metadata->>'request_id'=$3 OR \
           metadata->>'plan_id'=$4 OR \
           metadata->>'job_id'=$5 OR \
           metadata->>'drift_id'=$6 OR \
           metadata->>'work_plan_id'=$7 OR \
           metadata->>'task_id'=$8 \
         ) ORDER BY created_at DESC,id DESC LIMIT 200",
        vec![
            tenant_id.into(),
            reconciliation.id.to_string().into(),
            reconciliation.device_plan_request_id.to_string().into(),
            reconciliation.plan_id.map(|id| id.to_string()).into(),
            reconciliation.job_id.map(|id| id.to_string()).into(),
            reconciliation.drift_candidate_id.to_string().into(),
            reconciliation.work_plan_id.map(|id| id.to_string()).into(),
            reconciliation
                .work_plan_task_id
                .map(|id| id.to_string())
                .into(),
        ],
    )
    .await?;
    let outbox = fetch_all(
        db,
        "SELECT event.id,event.event_key,event.event_type,event.aggregate_type,event.aggregate_id, \
                event.available_at,event.attempts,event.lease_until,COALESCE(event.lease_until > clock_timestamp(),false) AS lease_active, \
                event.generation,event.delivered_at,event.last_error_code,event.last_error_message,event.created_at,event.payload, \
                COALESCE((SELECT jsonb_agg(jsonb_build_object( \
                    'consumer_name',receipt.consumer_name,'created_at',receipt.created_at \
                ) ORDER BY receipt.created_at,receipt.consumer_name) \
                FROM event_consumer_receipts receipt \
                WHERE receipt.tenant_id=event.tenant_id AND receipt.event_id=event.id), '[]'::jsonb) AS consumer_receipts \
         FROM event_outbox event WHERE event.tenant_id=$1 AND ( \
           (event.aggregate_type='reconciliation' AND event.aggregate_id=$2) OR \
           (event.aggregate_type='operation_plan' AND event.aggregate_id=$5::uuid) OR \
           (event.aggregate_type='job' AND event.aggregate_id=$6::uuid) OR \
           (event.aggregate_type='work_plan' AND event.aggregate_id=$7::uuid) OR \
           event.payload->>'reconciliation_id'=$3 OR \
           event.payload->>'request_id'=$4 OR \
           event.payload->>'plan_id'=$5::text OR \
           event.payload->>'job_id'=$6::text OR \
           event.payload->>'work_plan_id'=$7::text OR \
           event.payload->>'task_id'=$8 \
         ) ORDER BY event.created_at DESC,event.id DESC LIMIT 200",
        vec![
            tenant_id.into(),
            reconciliation.id.into(),
            reconciliation.id.to_string().into(),
            reconciliation.device_plan_request_id.to_string().into(),
            reconciliation.plan_id.map(|id| id.to_string()).into(),
            reconciliation.job_id.map(|id| id.to_string()).into(),
            reconciliation.work_plan_id.into(),
            reconciliation.work_plan_task_id.map(|id| id.to_string()).into(),
        ],
    )
    .await?;
    audit.retain(|item| {
        item.resource_id
            .is_none_or(|id| id == reconciliation.resource_id)
            && (discovery_read
                || (!item.event_type.starts_with("discovery.")
                    && !item.event_type.starts_with("device_plan_request.")
                    && !item.event_type.starts_with("drift.")))
            && (workplans_read
                || (!item.event_type.starts_with("workplan.")
                    && !item.event_type.starts_with("workplans.")
                    && !json_has_any_key(&item.metadata, &["work_plan_id"])))
            && (jobs_read
                || (!item.event_type.starts_with("job.")
                    && !item.event_type.contains(".task.")
                    && !item.event_type.contains(".attempt.")
                    && !item.event_type.contains(".evidence.")
                    && !json_has_any_key(&item.metadata, &["job_id", "task_id"])))
    });
    let audit = audit
        .into_iter()
        .map(|mut item| {
            redact_event_json(
                &mut item.metadata,
                discovery_read,
                workplans_read,
                jobs_read,
            );
            item
        })
        .collect::<Vec<_>>();
    let transitions = reconciliation_state_transition::Entity::find()
        .filter(reconciliation_state_transition::Column::TenantId.eq(tenant_id))
        .filter(reconciliation_state_transition::Column::ReconciliationId.eq(reconciliation_id))
        .order_by_asc(reconciliation_state_transition::Column::Revision)
        .all(db)
        .await?
        .into_iter()
        .map(|item| {
            let mut metadata = item.metadata;
            redact_event_json(&mut metadata, discovery_read, workplans_read, jobs_read);
            json!({
                "id": item.id,
                "revision": item.revision,
                "from_state": item.from_state,
                "to_state": item.to_state,
                "actor_principal_id": item.actor_principal_id,
                "metadata": metadata,
                "created_at": item.created_at,
            })
        })
        .collect::<Vec<_>>();
    let outbox = outbox
        .into_iter()
        .map(|item: OutboxHistoryItem| {
            let delivery_status = if item.delivered_at.is_some() {
                "delivered"
            } else if item.lease_active {
                "leased"
            } else if item.attempts > 0 {
                "retry_waiting"
            } else {
                "pending"
            };
            (item, delivery_status)
        })
        .filter(|(item, _)| {
            (workplans_read || item.aggregate_type != "work_plan")
                && (jobs_read || item.aggregate_type != "job")
                && (jobs_read
                    || (!item.event_type.contains(".task.")
                        && !item.event_type.contains(".attempt.")
                        && !item.event_type.contains(".evidence.")))
                && (discovery_read
                    || !json_has_any_key(
                        &item.payload,
                        &[
                            "request_id",
                            "drift_id",
                            "drift_candidate_id",
                            "observation_id",
                            "snapshot_id",
                            "desired_state_id",
                            "discovery_authorization_id",
                            "source_path",
                            "desired_value",
                            "observed_value",
                            "normalized_data",
                            "source_request_payload",
                            "request_fingerprint",
                            "authorization_fingerprint",
                            "desired_state_version",
                            "desired_state_digest",
                            "desired_state_snapshot",
                            "discovery_adapter_id",
                        ],
                    ))
                && (workplans_read || !json_has_any_key(&item.payload, &["work_plan_id"]))
                && (jobs_read || !json_has_any_key(&item.payload, &["job_id", "task_id"]))
        })
        .map(|(item, delivery_status)| {
            json!({
                "id": item.id,
                "event_key": item.event_key,
                "event_type": item.event_type,
                "aggregate_type": item.aggregate_type,
                "aggregate_id": item.aggregate_id,
                "available_at": item.available_at,
                "attempts": item.attempts,
                "lease_until": item.lease_until,
                "generation": item.generation,
                "delivered_at": item.delivered_at,
                "last_error_code": item.last_error_code,
                "last_error_message": item.last_error_message,
                "created_at": item.created_at,
                "delivery_status": delivery_status,
                "consumer_receipts": item.consumer_receipts,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "audit": audit,
        "transitions": transitions,
        "outbox": outbox,
    }))
}

fn json_has_any_key(value: &JsonValue, keys: &[&str]) -> bool {
    match value {
        JsonValue::Object(object) => object
            .iter()
            .any(|(key, value)| keys.contains(&key.as_str()) || json_has_any_key(value, keys)),
        JsonValue::Array(items) => items.iter().any(|item| json_has_any_key(item, keys)),
        _ => false,
    }
}

fn redact_event_json(
    value: &mut JsonValue,
    discovery_read: bool,
    workplans_read: bool,
    jobs_read: bool,
) {
    match value {
        JsonValue::Object(object) => {
            object.retain(|key, _| {
                (discovery_read
                    || ![
                        "request_id",
                        "drift_id",
                        "drift_candidate_id",
                        "observation_id",
                        "source_observation_id",
                        "snapshot_id",
                        "source_snapshot_id",
                        "desired_state_id",
                        "discovery_authorization_id",
                        "source_path",
                        "desired_value",
                        "observed_value",
                        "normalized_data",
                        "source_request_payload",
                        "request_fingerprint",
                        "authorization_fingerprint",
                        "desired_state_version",
                        "desired_state_digest",
                        "desired_state_snapshot",
                        "discovery_adapter_id",
                        "resource_ids",
                        "resource_name",
                        "resource_names",
                    ]
                    .contains(&key.as_str()))
                    && (workplans_read || key != "work_plan_id")
                    && (jobs_read || !["job_id", "task_id"].contains(&key.as_str()))
                    && ![
                        "resource_id",
                        "resource_ids",
                        "resource_name",
                        "resource_names",
                    ]
                    .contains(&key.as_str())
            });
            object.values_mut().for_each(|item| {
                redact_event_json(item, discovery_read, workplans_read, jobs_read)
            });
        }
        JsonValue::Array(items) => items
            .iter_mut()
            .for_each(|item| redact_event_json(item, discovery_read, workplans_read, jobs_read)),
        _ => {}
    }
}

pub async fn cancel_before_execution(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    actor_principal_id: Uuid,
    reconciliation_id: Uuid,
    expected_revision: i64,
    reason: String,
) -> Result<resource_reconciliation::Model, ReconciliationReadError> {
    let reason = reason.trim();
    if reason.is_empty() || reason.chars().count() > 500 {
        return Err(ReconciliationReadError::Invalid(
            "cancellation reason is required and must be at most 500 characters",
        ));
    }
    let current = load_reconciliation(db, tenant_id, reconciliation_id).await?;
    if current.revision != expected_revision {
        return Err(ReconciliationReadError::Conflict(
            "Reconciliation revision changed. Refresh before cancelling.",
        ));
    }
    if current.work_plan_id.is_some()
        || current.work_plan_task_id.is_some()
        || current.job_id.is_some()
    {
        return Err(ReconciliationReadError::Conflict(
            "a linked WorkPlan must be cancelled through its WorkPlan workflow",
        ));
    }
    let expected_state =
        crate::reconciliation::ReconciliationState::try_from(current.status.as_str())
            .map_err(ReconciliationReadError::Reconciliation)?;
    if !matches!(
        expected_state,
        crate::reconciliation::ReconciliationState::Pending
            | crate::reconciliation::ReconciliationState::Processing
            | crate::reconciliation::ReconciliationState::PlanReady
            | crate::reconciliation::ReconciliationState::AwaitingApproval
            | crate::reconciliation::ReconciliationState::ReadyToExecute
    ) {
        return Err(ReconciliationReadError::Conflict(
            "Reconciliation can only be cancelled before execution starts",
        ));
    }
    crate::reconciliation::transition(
        db,
        crate::reconciliation::ReconciliationTransitionCommand {
            tenant_id,
            reconciliation_id,
            expected_state,
            expected_revision,
            next_state: crate::reconciliation::ReconciliationState::Cancelled,
            actor_principal_id,
            metadata: json!({ "reason": reason, "source": "reconciliation_ui" }),
            links: crate::reconciliation::ReconciliationLinks::default(),
        },
    )
    .await
    .map_err(|error| match error {
        crate::reconciliation::ReconciliationError::StaleRevision => {
            ReconciliationReadError::Conflict(
                "Reconciliation revision changed. Refresh before cancelling.",
            )
        }
        other => ReconciliationReadError::Reconciliation(other),
    })
}
