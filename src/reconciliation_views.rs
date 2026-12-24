//! Tenant- and Policy-scoped read models for the Reconciliation UI.
//!
//! State transitions, Audit and Outbox writes remain owned by the existing
//! domain/database trigger. This module only projects their persisted records.

use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, DatabaseConnection, DbErr, EntityTrait, FromQueryResult, QueryFilter, QueryOrder,
    Statement,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    entities::{
        device_observation, device_plan_request, device_snapshot, drift_candidate, resource,
        resource_reconciliation,
    },
    jobs, operations, reconciliation, workplan_jobs, workplans,
};

const MAX_PAGE_SIZE: i64 = 100;

#[derive(Debug)]
pub enum ReconciliationViewError {
    Invalid(&'static str),
    NotFound,
    PermissionDenied,
    Database(DbErr),
    Operations(operations::OperationsError),
    WorkPlan(workplans::WorkPlanError),
    Jobs(jobs::JobsError),
    WorkPlanJobs(workplan_jobs::WorkPlanJobError),
}

impl std::fmt::Display for ReconciliationViewError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::NotFound => formatter.write_str("Reconciliation not found"),
            Self::PermissionDenied => formatter.write_str("permission denied"),
            Self::Database(_) => formatter.write_str("Reconciliation view query failed"),
            Self::Operations(error) => write!(formatter, "Operation Plan lookup failed: {error}"),
            Self::WorkPlan(error) => write!(formatter, "WorkPlan lookup failed: {error}"),
            Self::Jobs(error) => write!(formatter, "Job lookup failed: {error}"),
            Self::WorkPlanJobs(error) => write!(formatter, "WorkPlan Job lookup failed: {error}"),
        }
    }
}

impl std::error::Error for ReconciliationViewError {}

impl From<DbErr> for ReconciliationViewError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}
impl From<operations::OperationsError> for ReconciliationViewError {
    fn from(error: operations::OperationsError) -> Self {
        Self::Operations(error)
    }
}
impl From<workplans::WorkPlanError> for ReconciliationViewError {
    fn from(error: workplans::WorkPlanError) -> Self {
        Self::WorkPlan(error)
    }
}
impl From<jobs::JobsError> for ReconciliationViewError {
    fn from(error: jobs::JobsError) -> Self {
        Self::Jobs(error)
    }
}
impl From<workplan_jobs::WorkPlanJobError> for ReconciliationViewError {
    fn from(error: workplan_jobs::WorkPlanJobError) -> Self {
        Self::WorkPlanJobs(error)
    }
}

#[derive(Debug, Clone, Default)]
pub struct ReconciliationListFilter {
    pub resource_id: Option<Uuid>,
    pub status: Option<String>,
}

#[derive(Debug, Clone, FromQueryResult)]
struct ReconciliationListRow {
    id: Uuid,
    resource_id: Uuid,
    resource_name: String,
    resource_kind: String,
    status: String,
    revision: i64,
    desired_state_version: i64,
    updated_at: DateTime<Utc>,
    drift_candidate_id: Uuid,
    drift_path: String,
    drift_status: String,
    plan_id: Option<Uuid>,
    plan_digest: Option<String>,
    plan_status: Option<String>,
    preview_id: Option<Uuid>,
    preview_revision: Option<i64>,
    preview_expires_at: Option<DateTime<Utc>>,
    work_plan_id: Option<Uuid>,
    work_plan_status: Option<String>,
    task_id: Option<Uuid>,
    task_status: Option<String>,
    job_id: Option<Uuid>,
    job_status: Option<String>,
    verification_started_at: Option<DateTime<Utc>>,
    verification_attempt_count: Option<i32>,
    verification_next_attempt_at: Option<DateTime<Utc>>,
    verification_last_error: Option<Value>,
    latest_transition_metadata: Value,
}

pub async fn list(
    db: &DatabaseConnection,
    context: &AuthContext,
    filter: ReconciliationListFilter,
    limit: i64,
    offset: i64,
) -> Result<Value, ReconciliationViewError> {
    if !(1..=MAX_PAGE_SIZE).contains(&limit) || offset < 0 {
        return Err(ReconciliationViewError::Invalid(
            "limit must be between 1 and 100 and offset must be non-negative",
        ));
    }
    if let Some(status) = filter.status.as_deref()
        && !is_valid_status(status)
    {
        return Err(ReconciliationViewError::Invalid(
            "unknown Reconciliation status filter",
        ));
    }
    let permitted_resource_ids = if let Some(resource_id) = filter.resource_id {
        let exists = resource::Entity::find_by_id(resource_id)
            .filter(resource::Column::TenantId.eq(context.tenant_id))
            .one(db)
            .await?;
        if exists.is_none() {
            return Err(ReconciliationViewError::NotFound);
        }
        ensure_allowed(db, context, "discovery:read", resource_id).await?;
        vec![resource_id]
    } else {
        let tenant_resources = resource::Entity::find()
            .filter(resource::Column::TenantId.eq(context.tenant_id))
            .all(db)
            .await?;
        let mut permitted = Vec::with_capacity(tenant_resources.len());
        for resource in tenant_resources {
            if auth::authorize(db, context, "discovery:read", Some(resource.id))
                .await
                .map_err(ReconciliationViewError::Database)?
            {
                permitted.push(resource.id);
            }
        }
        permitted
    };

    if permitted_resource_ids.is_empty() {
        return Ok(json!({"items":[],"total":0,"limit":limit,"offset":offset,"has_more":false}));
    }

    // Apply Resource Policy before SQL pagination so invisible rows cannot
    // affect page boundaries or the total returned to the caller.
    let mut values: Vec<sea_orm::Value> = vec![context.tenant_id.into()];
    let resource_placeholders = permitted_resource_ids
        .iter()
        .map(|resource_id| {
            values.push((*resource_id).into());
            format!("${}", values.len())
        })
        .collect::<Vec<_>>();
    let state_filter = filter
        .status
        .as_ref()
        .map(|status| {
            values.push(status.clone().into());
            format!(" AND rec.status=${}", values.len())
        })
        .unwrap_or_default();
    let resource_filter = format!("rec.resource_id IN ({})", resource_placeholders.join(","));
    let count_query = format!(
        "SELECT count(*)::bigint AS count FROM resource_reconciliations rec WHERE rec.tenant_id=$1 AND {resource_filter}{state_filter}"
    );
    let total = CountRow::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Postgres,
        count_query,
        values.clone(),
    ))
    .one(db)
    .await?
    .map(|row| row.count)
    .unwrap_or(0);
    let count_placeholders = values.len();
    values.push(limit.into());
    let limit_placeholder = format!("${}", count_placeholders + 1);
    values.push(offset.into());
    let offset_placeholder = format!("${}", count_placeholders + 2);
    let list_query = format!(
        r#"
        SELECT rec.id, rec.resource_id, resource.name AS resource_name, resource.kind AS resource_kind,
               rec.status, rec.revision, rec.desired_state_version, rec.updated_at,
               rec.drift_candidate_id, rec.source_path AS drift_path, drift.status AS drift_status,
               rec.plan_id, rec.plan_digest, plan.status AS plan_status, plan.preview_id,
               plan.preview_revision, plan.expires_at AS preview_expires_at,
               rec.work_plan_id, work_plan.status AS work_plan_status,
               rec.work_plan_task_id AS task_id, task.status AS task_status,
               rec.job_id, job.status AS job_status, lease.verification_started_at,
               lease.attempt_count AS verification_attempt_count, lease.next_attempt_at AS verification_next_attempt_at,
               lease.last_error AS verification_last_error, COALESCE(latest.metadata, '{{}}'::jsonb) AS latest_transition_metadata
          FROM resource_reconciliations rec
          JOIN resources resource ON resource.tenant_id = rec.tenant_id AND resource.id = rec.resource_id
          JOIN drift_candidates drift ON drift.tenant_id = rec.tenant_id AND drift.resource_id = rec.resource_id AND drift.id = rec.drift_candidate_id
          LEFT JOIN operation_plans plan ON plan.tenant_id = rec.tenant_id AND plan.id = rec.plan_id
          LEFT JOIN work_plans work_plan ON work_plan.tenant_id = rec.tenant_id AND work_plan.id = rec.work_plan_id
          LEFT JOIN work_plan_tasks task ON task.tenant_id = rec.tenant_id AND task.work_plan_id = rec.work_plan_id AND task.id = rec.work_plan_task_id
          LEFT JOIN jobs job ON job.tenant_id = rec.tenant_id AND job.id = rec.job_id
          LEFT JOIN reconciliation_verification_leases lease ON lease.tenant_id = rec.tenant_id AND lease.reconciliation_id = rec.id
          LEFT JOIN LATERAL (
              SELECT history.metadata
                FROM reconciliation_state_transitions history
               WHERE history.tenant_id = rec.tenant_id AND history.reconciliation_id = rec.id
               ORDER BY history.revision DESC
               LIMIT 1
          ) latest ON TRUE
         WHERE rec.tenant_id = $1 AND {resource_filter}{state_filter}
         ORDER BY rec.updated_at DESC, rec.id DESC
         LIMIT {limit_placeholder} OFFSET {offset_placeholder}
        "#
    );
    let page = ReconciliationListRow::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Postgres,
        list_query,
        values,
    ))
    .all(db)
    .await?;
    let items = page.into_iter().map(|row| {
        let (verification_status, verification_message) = verification_projection(
            &row.status,
            row.verification_last_error.as_ref(),
            &row.latest_transition_metadata,
        );
        json!({
            "id": row.id,
            "resource": {"id": row.resource_id, "name": row.resource_name, "kind": row.resource_kind},
            "status": row.status,
            "revision": row.revision,
            "desired_state_version": row.desired_state_version,
            "updated_at": row.updated_at,
            "source_drift": {"id": row.drift_candidate_id, "path": row.drift_path, "status": row.drift_status},
            "plan": {"id": row.plan_id, "digest": row.plan_digest, "status": row.plan_status,
                "preview_id": row.preview_id, "preview_revision": row.preview_revision, "expires_at": row.preview_expires_at},
            "work_plan": {"id": row.work_plan_id, "status": row.work_plan_status, "task_id": row.task_id, "task_status": row.task_status},
            "job": {"id": row.job_id, "status": row.job_status},
            "verification": {"status": verification_status, "message": verification_message,
                "started_at": row.verification_started_at, "attempt_count": row.verification_attempt_count,
                "next_attempt_at": row.verification_next_attempt_at},
        })
    }).collect::<Vec<_>>();
    let has_more = offset.saturating_add(items.len() as i64) < total;
    Ok(json!({
        "items": items,
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": has_more,
    }))
}

fn is_valid_status(status: &str) -> bool {
    matches!(
        status,
        "pending"
            | "processing"
            | "plan_ready"
            | "awaiting_approval"
            | "ready_to_execute"
            | "executing"
            | "verification_pending"
            | "converged"
            | "conflict"
            | "unsupported"
            | "failed"
            | "indeterminate"
            | "superseded"
            | "cancelled"
    )
}

fn verification_projection(
    status: &str,
    last_error: Option<&Value>,
    metadata: &Value,
) -> (&'static str, String) {
    if status == "verification_pending" {
        let detail = last_error
            .map(Value::to_string)
            .unwrap_or_else(|| "Read-back is scheduled".into());
        return ("waiting_for_readback", detail);
    }
    if status == "indeterminate" {
        return (
            "external_outcome_unknown",
            "The external operation outcome requires human resolution".into(),
        );
    }
    let stage = metadata
        .pointer("/verification/reason")
        .and_then(Value::as_str)
        .or_else(|| metadata.get("reason_code").and_then(Value::as_str))
        .unwrap_or_default();
    if status == "conflict" && stage == "fresh_observation_does_not_match_desired_state" {
        return (
            "observed_state_mismatch",
            "Fresh Observation did not match Desired State".into(),
        );
    }
    if status == "conflict"
        && matches!(
            stage,
            "desired_state_changed_during_execution"
                | "desired_state_changed"
                | "desired_state_changed_at_commit"
        )
    {
        return (
            "stale_desired_state",
            "Desired State changed while the external operation was executing. The captured revision is no longer current.".into(),
        );
    }
    if status == "conflict"
        && matches!(
            stage,
            "source_observation_mismatch"
                | "source_interface_pointer_mismatch"
                | "observation_changed_at_commit"
                | "current_observation_not_usable"
                | "current_snapshot_mismatch"
        )
    {
        return (
            "stale_observation",
            "The captured Observation or Snapshot is stale or no longer matches the current Discovery evidence.".into(),
        );
    }
    if status == "conflict"
        && matches!(
            stage,
            "authorization_changed"
                | "authorization_not_usable"
                | "authorization_changed_at_commit"
                | "authorization_fingerprint_changed_at_commit"
                | "authorization_missing_at_commit"
        )
    {
        return (
            "stale_authorization",
            "The captured Discovery Authorization has changed or is no longer usable.".into(),
        );
    }
    if status == "converged" {
        return (
            "converged",
            "Fresh Observation matched the captured Desired State".into(),
        );
    }
    ("not_started", "Post-Apply read-back has not started".into())
}

#[derive(Debug, Clone, FromQueryResult)]
struct OutboxHistoryRow {
    id: Uuid,
    event_key: String,
    event_type: String,
    payload: Value,
    available_at: DateTime<Utc>,
    attempts: i32,
    generation: i64,
    lease_owner: Option<Uuid>,
    lease_until: Option<DateTime<Utc>>,
    delivered_at: Option<DateTime<Utc>>,
    last_error_code: Option<String>,
    last_error_message: Option<String>,
    created_at: DateTime<Utc>,
    receipts: Value,
}

#[derive(Debug, Clone, FromQueryResult)]
struct VerificationLeaseRow {
    verification_started_at: DateTime<Utc>,
    attempt_count: i32,
    next_attempt_at: DateTime<Utc>,
    lease_owner: Option<Uuid>,
    lease_until: Option<DateTime<Utc>>,
    lease_generation: i64,
    last_error: Option<Value>,
}

#[derive(Debug, Clone, FromQueryResult)]
struct CountRow {
    count: i64,
}

pub async fn get(
    db: &DatabaseConnection,
    context: &AuthContext,
    reconciliation_id: Uuid,
) -> Result<Value, ReconciliationViewError> {
    let item = reconciliation::get(db, context.tenant_id, reconciliation_id)
        .await
        .map_err(|error| match error {
            reconciliation::ReconciliationError::NotFound => ReconciliationViewError::NotFound,
            reconciliation::ReconciliationError::Database(error) => {
                ReconciliationViewError::Database(error)
            }
            _ => ReconciliationViewError::Invalid("Reconciliation record is invalid"),
        })?;
    ensure_allowed(db, context, "discovery:read", item.resource_id).await?;

    let resource_record = resource::Entity::find_by_id(item.resource_id)
        .filter(resource::Column::TenantId.eq(context.tenant_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let drift = drift_candidate::Entity::find_by_id(item.drift_candidate_id)
        .filter(drift_candidate::Column::TenantId.eq(context.tenant_id))
        .filter(drift_candidate::Column::ResourceId.eq(item.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let source_observation = device_observation::Entity::find_by_id(item.source_observation_id)
        .filter(device_observation::Column::TenantId.eq(context.tenant_id))
        .filter(device_observation::Column::ResourceId.eq(item.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let source_snapshot = device_snapshot::Entity::find_by_id(item.source_snapshot_id)
        .filter(device_snapshot::Column::TenantId.eq(context.tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(item.resource_id))
        .filter(device_snapshot::Column::ObservationId.eq(item.source_observation_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let source_request = device_plan_request::Entity::find_by_id(item.device_plan_request_id)
        .filter(device_plan_request::Column::TenantId.eq(context.tenant_id))
        .filter(device_plan_request::Column::ResourceId.eq(item.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let transitions = reconciliation::history(db, context.tenant_id, reconciliation_id)
        .await
        .map_err(|error| match error {
            reconciliation::ReconciliationError::NotFound => ReconciliationViewError::NotFound,
            reconciliation::ReconciliationError::Database(error) => {
                ReconciliationViewError::Database(error)
            }
            _ => ReconciliationViewError::Invalid("Reconciliation history is invalid"),
        })?;

    let operation_access =
        auth::authorize(db, context, "operations:read", Some(item.resource_id)).await?;
    let plan = if operation_access {
        match item.plan_id {
            Some(plan_id) => Some(operations::get_plan(db, context.tenant_id, plan_id).await?),
            None => None,
        }
    } else {
        None
    };

    let workplan_access =
        auth::authorize(db, context, "workplans:read", Some(item.resource_id)).await?;
    let work_plan = if workplan_access {
        match item.work_plan_id {
            Some(work_plan_id) => {
                Some(workplans::get_work_plan_record(db, context.tenant_id, work_plan_id).await?)
            }
            None => None,
        }
    } else {
        None
    };
    let work_plan_task_count = if let Some(work_plan_id) =
        item.work_plan_id.filter(|_| workplan_access)
    {
        let count: Option<CountRow> = CountRow::find_by_statement(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2",
            [context.tenant_id.into(), work_plan_id.into()],
        )).one(db).await?;
        count.map(|row| row.count).unwrap_or(0)
    } else {
        0
    };
    let task = if workplan_access {
        match item.work_plan_task_id {
            Some(task_id) => Some(workplans::get_task(db, context.tenant_id, task_id).await?),
            None => None,
        }
    } else {
        None
    };

    let job_access = auth::authorize(db, context, "jobs:read", Some(item.resource_id)).await?;
    let job = if job_access {
        match item.job_id {
            Some(job_id) => jobs::get_job(db, context.tenant_id, job_id).await?,
            None => None,
        }
    } else {
        None
    };
    let (job_attempts, job_resolutions, task_jobs) = if job_access {
        match (item.job_id, item.work_plan_task_id) {
            (Some(job_id), Some(task_id)) => (
                jobs::list_job_attempts(db, context.tenant_id, job_id, 100).await?,
                workplan_jobs::list_task_job_resolutions(db, context.tenant_id, task_id, job_id)
                    .await?,
                workplan_jobs::list_task_jobs(db, context.tenant_id, task_id).await?,
            ),
            _ => (Vec::new(), Vec::new(), Vec::new()),
        }
    } else {
        (Vec::new(), Vec::new(), Vec::new())
    };

    let verification_lease = VerificationLeaseRow::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Postgres,
        r#"SELECT verification_started_at, attempt_count, next_attempt_at, lease_owner, lease_until, lease_generation, last_error
             FROM reconciliation_verification_leases
            WHERE tenant_id = $1 AND reconciliation_id = $2"#,
        [context.tenant_id.into(), reconciliation_id.into()],
    )).one(db).await?;
    let latest_verification = transitions.iter().rev().find_map(|transition| {
        let verification = transition.metadata.get("verification")?;
        let observation_id = verification
            .get("observation_id")?
            .as_str()?
            .parse::<Uuid>()
            .ok()?;
        let snapshot_id = verification
            .get("snapshot_id")?
            .as_str()?
            .parse::<Uuid>()
            .ok()?;
        Some((observation_id, snapshot_id))
    });
    let (post_apply_observation, post_apply_snapshot) =
        if let Some((observation_id, snapshot_id)) = latest_verification {
            let observation = device_observation::Entity::find_by_id(observation_id)
                .filter(device_observation::Column::TenantId.eq(context.tenant_id))
                .filter(device_observation::Column::ResourceId.eq(item.resource_id))
                .one(db)
                .await?;
            let snapshot = device_snapshot::Entity::find_by_id(snapshot_id)
                .filter(device_snapshot::Column::TenantId.eq(context.tenant_id))
                .filter(device_snapshot::Column::ResourceId.eq(item.resource_id))
                .filter(device_snapshot::Column::ObservationId.eq(observation_id))
                .one(db)
                .await?;
            (observation, snapshot)
        } else {
            (None, None)
        };

    let audit_access = auth::authorize(db, context, "audit:read", Some(item.resource_id)).await?;
    let audit = if audit_access {
        let rows = crate::entities::audit_event::Entity::find()
            .filter(crate::entities::audit_event::Column::TenantId.eq(context.tenant_id))
            .filter(crate::entities::audit_event::Column::ResourceId.eq(Some(item.resource_id)))
            .filter(
                crate::entities::audit_event::Column::EventType
                    .is_in(["reconciliation.created", "reconciliation.state_changed"]),
            )
            .order_by_asc(crate::entities::audit_event::Column::CreatedAt)
            .all(db)
            .await?;
        let reconciliation_id_text = reconciliation_id.to_string();
        rows.into_iter().filter(|event| event.metadata.get("reconciliation_id").and_then(Value::as_str) == Some(reconciliation_id_text.as_str()))
            .map(|event| json!({"id":event.id,"principal_id":event.principal_id,"resource_id":event.resource_id,"event_type":event.event_type,"metadata":event.metadata,"created_at":event.created_at})).collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    let outbox = if audit_access {
        OutboxHistoryRow::find_by_statement(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            r#"SELECT event.id, event.event_key, event.event_type, event.payload, event.available_at, event.attempts, event.generation, event.lease_owner, event.lease_until, event.delivered_at, event.last_error_code, event.last_error_message, event.created_at,
                      COALESCE(
                          json_agg(json_build_object('consumer_name', receipt.consumer_name, 'created_at', receipt.created_at))
                              FILTER (WHERE receipt.id IS NOT NULL),
                          '[]'::json
                      ) AS receipts
                 FROM event_outbox event
                 LEFT JOIN event_consumer_receipts receipt
                   ON receipt.tenant_id = event.tenant_id AND receipt.event_id = event.id
                WHERE event.tenant_id = $1 AND event.aggregate_type = 'reconciliation' AND event.aggregate_id = $2
                GROUP BY event.id
                ORDER BY event.created_at, event.id"#,
            [context.tenant_id.into(), reconciliation_id.into()],
        )).all(db).await?.into_iter().map(|event| json!({
            "id":event.id,"event_key":event.event_key,"event_type":event.event_type,"payload":event.payload,"available_at":event.available_at,
            "attempts":event.attempts,"generation":event.generation,"lease_owner":event.lease_owner,
            "lease_until":event.lease_until,"delivered_at":event.delivered_at,
            "delivery_status":if event.delivered_at.is_some() {"delivered"} else if event.lease_until.is_some_and(|until| until > Utc::now()) {"leased"} else if event.lease_until.is_some() {"lease_expired"} else if event.last_error_code.is_some() {"retry_waiting"} else if event.available_at > Utc::now() {"scheduled"} else {"pending"},
            "last_error_code":event.last_error_code,"last_error_message":event.last_error_message,
            "created_at":event.created_at,"consumer_receipts":event.receipts
        })).collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    let transitions = transitions.into_iter().map(|row| json!({
        "id":row.id,"revision":row.revision,"from_state":row.from_state,"to_state":row.to_state,
        "actor_principal_id":row.actor_principal_id,"metadata":row.metadata,"created_at":row.created_at
    })).collect::<Vec<_>>();

    Ok(json!({
        "reconciliation": {
            "id":item.id,"tenant_id":item.tenant_id,"resource_id":item.resource_id,
            "device_plan_request_id":item.device_plan_request_id,"drift_candidate_id":item.drift_candidate_id,
            "source_observation_id":item.source_observation_id,"source_snapshot_id":item.source_snapshot_id,
            "desired_state_id":item.desired_state_id,"desired_state_version":item.desired_state_version,
            "desired_state_digest":item.desired_state_digest,"desired_state_snapshot":item.desired_state_snapshot,
            "source_path":item.source_path,"desired_value":item.desired_value,"observed_value":item.observed_value,
            "discovery_authorization_id":item.discovery_authorization_id,"discovery_adapter_id":item.discovery_adapter_id,
            "authorization_fingerprint":item.authorization_fingerprint,"requested_by_principal_id":item.requested_by_principal_id,
            "request_fingerprint":item.request_fingerprint,"status":item.status,"revision":item.revision,
            "plan_id":item.plan_id,"plan_digest":item.plan_digest,"work_plan_id":item.work_plan_id,
            "work_plan_task_id":item.work_plan_task_id,"job_id":item.job_id,
            "last_transition_principal_id":item.last_transition_principal_id,"transition_metadata":item.transition_metadata,
            "created_at":item.created_at,"updated_at":item.updated_at
        },
        "resource":{"id":resource_record.id,"name":resource_record.name,"kind":resource_record.kind,"lifecycle":resource_record.lifecycle},
        "source":{"request":request_json(&source_request),"drift":drift_json(&drift, &item),
            "observation":observation_json(&source_observation),"snapshot":snapshot_json(&source_snapshot)},
        "desired_state":{"id":item.desired_state_id,"version":item.desired_state_version,"digest":item.desired_state_digest,
            "state":item.desired_state_snapshot,"path":item.source_path,"desired_value":item.desired_value,"observed_value":item.observed_value},
        "plan":{"access_allowed":operation_access,"details":plan},
        "work_plan":{"access_allowed":workplan_access,"details":work_plan,"task":task,"task_count":work_plan_task_count},
        "job":{"access_allowed":job_access,"details":job,"attempts":job_attempts,"resolutions":job_resolutions,"task_executions":task_jobs},
        "verification":{"lease":verification_lease.as_ref().map(|lease| json!({
            "verification_started_at":lease.verification_started_at,"attempt_count":lease.attempt_count,
            "next_attempt_at":lease.next_attempt_at,"lease_owner":lease.lease_owner,"lease_until":lease.lease_until,
            "lease_generation":lease.lease_generation,"last_error":lease.last_error
        })),"post_apply_observation":post_apply_observation.as_ref().map(observation_json),
            "post_apply_snapshot":post_apply_snapshot.as_ref().map(snapshot_json),
            "status":verification_projection(&item.status, verification_lease.as_ref().and_then(|lease|lease.last_error.as_ref()),
                &item.transition_metadata).0},
        "history":{"transitions":transitions,"audit_access_allowed":audit_access,"audit":audit,"outbox":outbox}
    }))
}

async fn ensure_allowed(
    db: &DatabaseConnection,
    context: &AuthContext,
    action: &str,
    resource_id: Uuid,
) -> Result<(), ReconciliationViewError> {
    if auth::authorize(db, context, action, Some(resource_id)).await? {
        Ok(())
    } else {
        Err(ReconciliationViewError::PermissionDenied)
    }
}

fn request_json(row: &device_plan_request::Model) -> Value {
    json!({"id":row.id,"status":row.status,"request_fingerprint":row.request_fingerprint,
        "requested_by_principal_id":row.requested_by_principal_id,"claim_generation":row.claim_generation,
        "created_at":row.created_at,"updated_at":row.updated_at,"completed_at":row.completed_at,
        "resource_reconciliation_id":row.resource_reconciliation_id,"result_code":row.result_code,"result_message":row.result_message})
}
fn drift_json(
    row: &drift_candidate::Model,
    reconciliation: &resource_reconciliation::Model,
) -> Value {
    json!({"id":row.id,"path":reconciliation.source_path,"desired_value":reconciliation.desired_value,
        "observed_value":reconciliation.observed_value,"status":row.status,
        "current_path":row.path,"current_desired_value":row.desired_value,"current_observed_value":row.observed_value,
        "first_seen_at":row.first_seen_at,"last_seen_at":row.last_seen_at,
        "decision_by_principal_id":row.decision_by_principal_id,"decided_at":row.decided_at,"note":row.note})
}
fn observation_json(row: &device_observation::Model) -> Value {
    json!({"id":row.id,"authorization_id":row.authorization_id,"resource_id":row.resource_id,
        "adapter_id":row.adapter_id,"protocol":row.protocol,"observed_at":row.observed_at,"received_at":row.received_at,
        "success":row.success,"normalized_data":row.normalized_data,"error_code":row.error_code,"error_message":row.error_message})
}
fn snapshot_json(row: &device_snapshot::Model) -> Value {
    json!({"id":row.id,"resource_id":row.resource_id,"observation_id":row.observation_id,
        "normalized_data":row.normalized_data,"created_at":row.created_at})
}

#[cfg(test)]
mod tests {
    use super::{is_valid_status, verification_projection};
    use serde_json::json;

    #[test]
    fn accepts_every_persisted_reconciliation_state() {
        for status in [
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
            "cancelled",
            "failed",
            "indeterminate",
            "superseded",
        ] {
            assert!(is_valid_status(status), "state {status} must be filterable");
        }
        assert!(!is_valid_status("unknown"));
    }

    #[test]
    fn distinguishes_apply_pending_readback_indeterminate_and_stale_evidence() {
        assert_eq!(
            verification_projection("ready_to_execute", None, &json!({})).0,
            "not_started"
        );
        assert_eq!(
            verification_projection("verification_pending", None, &json!({})).0,
            "waiting_for_readback"
        );
        assert_eq!(
            verification_projection("indeterminate", None, &json!({})).0,
            "external_outcome_unknown"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"verification":{"reason":"fresh_observation_does_not_match_desired_state"}})
            )
            .0,
            "observed_state_mismatch"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"reason_code":"desired_state_changed_at_commit"})
            )
            .0,
            "stale_desired_state"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"reason_code":"observation_changed_at_commit"})
            )
            .0,
            "stale_observation"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"reason_code":"authorization_changed_at_commit"})
            )
            .0,
            "stale_authorization"
        );
        assert_eq!(
            verification_projection("converged", None, &json!({})).0,
            "converged"
        );
    }
}
