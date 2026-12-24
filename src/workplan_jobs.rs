//! WorkPlan Task integration with the durable Job queue.
//!
//! The WorkPlan/Task records describe business progress. Jobs own execution
//! attempts, cancellation, retry policy, leases and indeterminate outcomes.
//! This module stores immutable Task-to-Job execution links and projects Job
//! lifecycle events back to the Task aggregate through the transactional
//! Outbox receipt mechanism.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, FromQueryResult, Statement,
    TransactionTrait, Value,
};
use serde::Serialize;
use serde_json::{Value as JsonValue, json};
use tokio::{sync::watch, time::sleep};
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    jobs::{
        self, CancellationOutcome, EnqueueJob, JobExecutionError, JobRegistry, OutboxEvent,
        OutboxLease, ResolveIndeterminateJob,
    },
};

const PROJECTION_CONSUMER: &str = "workplans.job_projection.v1";

#[derive(Debug)]
pub enum WorkPlanJobError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    PermissionDenied,
    Database(DbErr),
    Job(jobs::JobsError),
    Reconciliation(crate::reconciliation_execution::ReconciliationExecutionError),
}

impl std::fmt::Display for WorkPlanJobError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) => formatter.write_str(message),
            Self::NotFound => formatter.write_str("WorkPlan Task Job not found in this Tenant"),
            Self::PermissionDenied => formatter.write_str("Policy denied this Job operation"),
            Self::Database(error) => write!(formatter, "database operation failed: {error}"),
            Self::Job(error) => write!(formatter, "Job operation failed: {error}"),
            Self::Reconciliation(error) => {
                write!(formatter, "Reconciliation execution failed: {error}")
            }
        }
    }
}

impl std::error::Error for WorkPlanJobError {}

impl From<DbErr> for WorkPlanJobError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<jobs::JobsError> for WorkPlanJobError {
    fn from(error: jobs::JobsError) -> Self {
        Self::Job(error)
    }
}

impl From<crate::reconciliation_execution::ReconciliationExecutionError> for WorkPlanJobError {
    fn from(error: crate::reconciliation_execution::ReconciliationExecutionError) -> Self {
        Self::Reconciliation(error)
    }
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskJobExecution {
    pub job_id: Uuid,
    pub execution_number: i32,
    pub kind: String,
    pub status: String,
    pub priority: i32,
    pub attempts: i16,
    pub max_attempts: i16,
    pub available_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub result: Option<JsonValue>,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskJobAttempt {
    pub attempt_number: i16,
    pub retry_safety: String,
    pub external_started_at: Option<DateTime<Utc>>,
    pub status: String,
    pub result: Option<JsonValue>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskJobEvent {
    pub event_id: Uuid,
    pub event_key: String,
    pub event_type: String,
    pub payload: JsonValue,
    pub created_at: DateTime<Utc>,
    pub delivered_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct TaskJobResolution {
    pub id: Uuid,
    pub actor_principal_id: Option<Uuid>,
    pub decision: String,
    pub rationale: String,
    pub evidence: JsonValue,
    pub duplicate_side_effect_risk_acknowledged: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(FromQueryResult)]
struct TaskState {
    work_plan_id: Uuid,
    task_type: String,
    task_kind: String,
    status: String,
    priority: String,
    task_payload: JsonValue,
    version: i64,
}

#[derive(FromQueryResult)]
struct PlanState {
    status: String,
}

#[derive(FromQueryResult)]
struct TaskExecutionNumber {
    latest: Option<i32>,
}

#[derive(FromQueryResult)]
struct Exists {
    exists: bool,
}

#[derive(FromQueryResult)]
struct TaskJobLink {
    work_plan_id: Uuid,
    task_id: Uuid,
    execution_number: i32,
    requested_by_principal_id: Uuid,
}

#[derive(FromQueryResult)]
struct JobProjectionState {
    status: String,
    attempts: i16,
    max_attempts: i16,
    result: Option<JsonValue>,
    last_error_code: Option<String>,
    last_error_message: Option<String>,
}

#[derive(FromQueryResult)]
struct JobId {
    job_id: Uuid,
}

#[derive(FromQueryResult)]
struct ResourceId {
    resource_id: Uuid,
}

#[derive(FromQueryResult)]
struct ProjectedTask {
    status: String,
    result_summary: Option<String>,
    result: JsonValue,
}

fn statement(sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(DatabaseBackend::Postgres, sql, values)
}

async fn fetch_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, DbErr> {
    db.query_one_raw(statement(sql, values))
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
    db.query_all_raw(statement(sql, values))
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
    db.execute_raw(statement(sql, values)).await
}

async fn append_task_event(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    actor_id: Uuid,
    event_type: &str,
    object_id: Uuid,
    metadata: JsonValue,
) -> Result<(), DbErr> {
    execute(
        db,
        "INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) VALUES ($1,$2,$3,$4,'task',$5,$6)",
        vec![tenant_id.into(), work_plan_id.into(), actor_id.into(), event_type.into(), object_id.into(), metadata.clone().into()],
    )
    .await?;
    auth::append_audit(
        db,
        tenant_id,
        Some(actor_id),
        None,
        &format!("workplans.{event_type}"),
        json!({"work_plan_id":work_plan_id,"task_id":object_id,"details":metadata}),
    )
    .await?;
    Ok(())
}

fn priority_value(priority: &str) -> i32 {
    match priority {
        "low" => -10,
        "high" => 10,
        "urgent" => 25,
        _ => 0,
    }
}

async fn latest_job_for_task(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    task_id: Uuid,
) -> Result<Option<TaskJobExecution>, DbErr> {
    fetch_one(
        db,
        "SELECT job.id AS job_id,link.execution_number,job.kind,job.status,job.priority,job.attempts,job.max_attempts,job.available_at,job.started_at,job.completed_at,job.result,job.last_error_code,job.last_error_message,job.created_at FROM work_plan_task_jobs link JOIN jobs job ON job.tenant_id=link.tenant_id AND job.id=link.job_id WHERE link.tenant_id=$1 AND link.task_id=$2 ORDER BY link.execution_number DESC LIMIT 1",
        vec![tenant_id.into(), task_id.into()],
    )
    .await
}

pub async fn list_task_jobs(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    task_id: Uuid,
) -> Result<Vec<TaskJobExecution>, WorkPlanJobError> {
    Ok(fetch_all(
        db,
        "SELECT job.id AS job_id,link.execution_number,job.kind,job.status,job.priority,job.attempts,job.max_attempts,job.available_at,job.started_at,job.completed_at,job.result,job.last_error_code,job.last_error_message,job.created_at FROM work_plan_task_jobs link JOIN jobs job ON job.tenant_id=link.tenant_id AND job.id=link.job_id WHERE link.tenant_id=$1 AND link.task_id=$2 ORDER BY link.execution_number DESC",
        vec![tenant_id.into(), task_id.into()],
    )
    .await?)
}

pub async fn list_task_job_attempts(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    task_id: Uuid,
    job_id: Uuid,
) -> Result<Vec<TaskJobAttempt>, WorkPlanJobError> {
    let link: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 AND job_id=$3) AS exists",
        vec![tenant_id.into(), task_id.into(), job_id.into()],
    )
    .await?;
    if !link.is_some_and(|row| row.exists) {
        return Err(WorkPlanJobError::NotFound);
    }
    Ok(fetch_all(
        db,
        "SELECT attempt_number,retry_safety,external_started_at,status,result,error_code,error_message,started_at,finished_at FROM job_attempts WHERE tenant_id=$1 AND job_id=$2 ORDER BY attempt_number DESC",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?)
}

pub async fn list_task_job_events(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    task_id: Uuid,
    job_id: Uuid,
) -> Result<Vec<TaskJobEvent>, WorkPlanJobError> {
    let link: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 AND job_id=$3) AS exists",
        vec![tenant_id.into(), task_id.into(), job_id.into()],
    )
    .await?;
    if !link.is_some_and(|row| row.exists) {
        return Err(WorkPlanJobError::NotFound);
    }
    Ok(fetch_all(
        db,
        "SELECT id AS event_id,event_key,event_type,payload,created_at,delivered_at FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='job' AND aggregate_id=$2 AND event_type LIKE 'job.%' ORDER BY created_at,id",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?)
}

pub async fn list_task_job_resolutions(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    task_id: Uuid,
    job_id: Uuid,
) -> Result<Vec<TaskJobResolution>, WorkPlanJobError> {
    let link: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 AND job_id=$3) AS exists",
        vec![tenant_id.into(), task_id.into(), job_id.into()],
    )
    .await?;
    if !link.is_some_and(|row| row.exists) {
        return Err(WorkPlanJobError::NotFound);
    }
    Ok(fetch_all(
        db,
        "SELECT id,actor_principal_id,decision,rationale,evidence,duplicate_side_effect_risk_acknowledged,created_at FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2 ORDER BY created_at,id",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?)
}

/// Create a new Job execution for an Automated Task. Repeated POSTs while the
/// Task is Running return its existing latest Job link; an explicit retry is
/// required after a known failed/cancelled execution.
pub async fn enqueue_task_job(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    expected_version: i64,
    reason: Option<&str>,
    retry: bool,
    registry: &JobRegistry,
) -> Result<TaskJobExecution, WorkPlanJobError> {
    let transaction = db.begin().await?;
    let task_snapshot: Option<TaskState> = fetch_one(
        &transaction,
        "SELECT work_plan_id,task_type,task_kind,status,priority,task_payload,version FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), task_id.into()],
    )
    .await?;
    let task_snapshot = task_snapshot.ok_or(WorkPlanJobError::NotFound)?;
    let plan: Option<PlanState> = fetch_one(
        &transaction,
        "SELECT status FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), task_snapshot.work_plan_id.into()],
    )
    .await?;
    let plan = plan.ok_or(WorkPlanJobError::NotFound)?;
    let task: TaskState = fetch_one(
        &transaction,
        "SELECT work_plan_id,task_type,task_kind,status,priority,task_payload,version FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), task_id.into()],
    )
    .await?
    .ok_or(WorkPlanJobError::NotFound)?;

    if task.task_type != "automated" {
        return Err(WorkPlanJobError::Conflict(
            "only Automated Tasks can enqueue a Job",
        ));
    }
    if !registry.supports_kind(&task.task_kind) {
        return Err(WorkPlanJobError::Conflict(
            "no Job handler is registered for this Task kind",
        ));
    }
    if plan.status != "in_progress" {
        return Err(WorkPlanJobError::Conflict(
            "Automated Tasks can only execute while the WorkPlan is In Progress",
        ));
    }

    // A repeated request can arrive after the first transaction has already
    // committed. Return the existing execution without creating a second Job.
    if task.status == "running" && !retry {
        let existing = latest_job_for_task(&transaction, context.tenant_id, task_id)
            .await?
            .ok_or(WorkPlanJobError::Conflict(
                "Task is Running but its Job link is missing",
            ))?;
        transaction.commit().await?;
        return Ok(existing);
    }
    if task.version != expected_version {
        return Err(WorkPlanJobError::Conflict(
            "Task version changed; refresh before requesting Job execution",
        ));
    }

    let is_retry = matches!(task.status.as_str(), "failed" | "cancelled");
    if is_retry {
        let reconciliation_bound: Option<Exists> = fetch_one(
            &transaction,
            "SELECT EXISTS(SELECT 1 FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND task_id=$2) AS exists",
            vec![context.tenant_id.into(), task_id.into()],
        )
        .await?;
        if reconciliation_bound.is_some_and(|row| row.exists) {
            return Err(WorkPlanJobError::Conflict(
                "a terminal Reconciliation Job requires a new Preview and Approval before another execution",
            ));
        }
    }
    if retry != is_retry {
        return Err(WorkPlanJobError::Conflict(if retry {
            "only a known failed or cancelled Task execution can be retried"
        } else if is_retry {
            "failed or cancelled Automated Tasks require the explicit retry operation"
        } else {
            "Task is not Pending and cannot start a new Job execution"
        }));
    }
    if task.status == "indeterminate" || task.status == "succeeded" {
        return Err(WorkPlanJobError::Conflict(
            "Indeterminate or succeeded Automated Tasks cannot be retried",
        ));
    }
    if !matches!(task.status.as_str(), "pending" | "failed" | "cancelled") {
        return Err(WorkPlanJobError::Conflict(
            "Task is not Pending and cannot start a new Job execution",
        ));
    }

    let blocked: Option<Exists> = fetch_one(
        &transaction,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_dependencies d JOIN work_plan_tasks predecessor ON predecessor.tenant_id=d.tenant_id AND predecessor.work_plan_id=d.work_plan_id AND predecessor.id=d.predecessor_task_id WHERE d.tenant_id=$1 AND d.work_plan_id=$2 AND d.successor_task_id=$3 AND NOT (predecessor.status='succeeded' OR (predecessor.status='skipped' AND d.allow_skipped_predecessor))) AS exists",
        vec![context.tenant_id.into(), task.work_plan_id.into(), task_id.into()],
    )
    .await?;
    if blocked.is_some_and(|row| row.exists) {
        return Err(WorkPlanJobError::Conflict(
            "Task is blocked by an unfinished dependency",
        ));
    }

    if is_retry {
        let reason = reason
            .map(str::trim)
            .filter(|value| !value.is_empty() && value.len() <= 2000)
            .ok_or(WorkPlanJobError::Invalid(
                "restarting a failed or cancelled Task requires a reason up to 2000 characters",
            ))?;
        append_task_event(
            &transaction,
            context.tenant_id,
            task.work_plan_id,
            context.principal_id,
            "automated_task_retry_requested",
            task_id,
            json!({"reason":reason}),
        )
        .await?;
        execute(
            &transaction,
            "UPDATE work_plan_tasks SET status='pending',result_summary=NULL,result='{}'::jsonb,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status IN ('failed','cancelled')",
            vec![context.tenant_id.into(), task_id.into()],
        )
        .await?;
    }

    let targets: Vec<ResourceId> = fetch_all(
        &transaction,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![context.tenant_id.into(), task.work_plan_id.into()],
    )
    .await?;
    let required_actions = std::iter::once("jobs:execute").chain(retry.then_some("jobs:retry"));
    if targets.is_empty() {
        for action in required_actions {
            if !auth::authorize(&transaction, context, action, None).await? {
                return Err(WorkPlanJobError::PermissionDenied);
            }
        }
    } else {
        for action in required_actions {
            for target in &targets {
                if !auth::authorize(&transaction, context, action, Some(target.resource_id)).await?
                {
                    return Err(WorkPlanJobError::PermissionDenied);
                }
            }
        }
    }

    let previous: TaskExecutionNumber = fetch_one(
        &transaction,
        "SELECT max(execution_number) AS latest FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2",
        vec![context.tenant_id.into(), task_id.into()],
    )
    .await?
    .expect("aggregate max always returns one row");
    let execution_number = previous.latest.unwrap_or(0) + 1;
    let idempotency_key = format!("workplan-task:{task_id}:execution:{execution_number}");
    let payload = json!({
        "work_plan_id": task.work_plan_id,
        "task_id": task_id,
        "execution_number": execution_number,
        "task_payload": task.task_payload,
    });
    let job = jobs::enqueue_job_in(
        &transaction,
        context.tenant_id,
        EnqueueJob {
            kind: task.task_kind.clone(),
            payload,
            idempotency_key: Some(idempotency_key),
            priority: priority_value(&task.priority),
            max_attempts: 5,
            available_at: None,
            requested_by_principal_id: Some(context.principal_id),
        },
    )
    .await?;
    execute(
        &transaction,
        "INSERT INTO work_plan_task_jobs (tenant_id,work_plan_id,task_id,job_id,execution_number,requested_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6)",
        vec![context.tenant_id.into(), task.work_plan_id.into(), task_id.into(), job.job.id.into(), execution_number.into(), context.principal_id.into()],
    )
    .await?;
    crate::reconciliation_execution::mark_job_enqueued_in(
        &transaction,
        context.tenant_id,
        task.work_plan_id,
        task_id,
        job.job.id,
        context.principal_id,
    )
    .await
    .map_err(WorkPlanJobError::Reconciliation)?;
    let update = execute(
        &transaction,
        "UPDATE work_plan_tasks SET status='running',result_summary=NULL,result='{}'::jsonb,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='pending'",
        vec![context.tenant_id.into(), task_id.into()],
    )
    .await?;
    if update.rows_affected() != 1 {
        return Err(WorkPlanJobError::Conflict(
            "Task changed while its Job was being enqueued",
        ));
    }
    execute(
        &transaction,
        "UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), task.work_plan_id.into()],
    )
    .await?;
    append_task_event(
        &transaction,
        context.tenant_id,
        task.work_plan_id,
        context.principal_id,
        if retry {
            "automated_task_job_retried"
        } else {
            "automated_task_job_queued"
        },
        task_id,
        json!({"job_id":job.job.id,"execution_number":execution_number,"kind":task.task_kind}),
    )
    .await?;
    transaction.commit().await?;
    latest_job_for_task(db, context.tenant_id, task_id)
        .await?
        .ok_or(WorkPlanJobError::NotFound)
}

pub async fn cancel_task_job(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    job_id: Uuid,
    reason: &str,
) -> Result<CancellationOutcome, WorkPlanJobError> {
    let linked: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 AND job_id=$3) AS exists",
        vec![context.tenant_id.into(), task_id.into(), job_id.into()],
    )
    .await?;
    if !linked.is_some_and(|row| row.exists) {
        return Err(WorkPlanJobError::NotFound);
    }
    authorize_task_job_action(db, context, task_id, "jobs:cancel").await?;
    Ok(jobs::request_cancellation_by(db, context, job_id, reason).await?)
}

async fn authorize_task_job_action(
    db: &impl ConnectionTrait,
    context: &AuthContext,
    task_id: Uuid,
    action: &str,
) -> Result<(), WorkPlanJobError> {
    let task: Option<PlanTaskReference> = fetch_one(
        db,
        "SELECT work_plan_id FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), task_id.into()],
    )
    .await?;
    let task = task.ok_or(WorkPlanJobError::NotFound)?;
    let resources: Vec<ResourceId> = fetch_all(
        db,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![context.tenant_id.into(), task.work_plan_id.into()],
    )
    .await?;
    if resources.is_empty() {
        if !auth::authorize(db, context, action, None).await? {
            return Err(WorkPlanJobError::PermissionDenied);
        }
    } else {
        for resource in resources {
            if !auth::authorize(db, context, action, Some(resource.resource_id)).await? {
                return Err(WorkPlanJobError::PermissionDenied);
            }
        }
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct PlanTaskReference {
    work_plan_id: Uuid,
}

pub async fn resolve_task_job(
    db: &DatabaseConnection,
    context: &AuthContext,
    task_id: Uuid,
    job_id: Uuid,
    resolution: ResolveIndeterminateJob,
) -> Result<jobs::JobRecord, WorkPlanJobError> {
    let linked: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 AND job_id=$3) AS exists",
        vec![context.tenant_id.into(), task_id.into(), job_id.into()],
    )
    .await?;
    if !linked.is_some_and(|row| row.exists) {
        return Err(WorkPlanJobError::NotFound);
    }
    if resolution.actor_principal_id != context.principal_id {
        return Err(WorkPlanJobError::PermissionDenied);
    }
    authorize_task_job_action(db, context, task_id, "jobs:resolve").await?;
    Ok(jobs::resolve_indeterminate_job_by(db, context, job_id, resolution).await?)
}

pub(crate) async fn project_job_event(
    db: &DatabaseConnection,
    event: &OutboxEvent,
) -> Result<(), WorkPlanJobError> {
    let transaction = db.begin().await?;
    if !jobs::record_outbox_consumption(
        &transaction,
        event.tenant_id,
        event.id,
        PROJECTION_CONSUMER,
    )
    .await?
    {
        transaction.commit().await?;
        return Ok(());
    }

    let link: Option<TaskJobLink> = fetch_one(
        &transaction,
        "SELECT work_plan_id,task_id,execution_number,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![event.tenant_id.into(), event.aggregate_id.into()],
    )
    .await?;
    let Some(link) = link else {
        // The consumer also sees ordinary Jobs; they have no WorkPlan projection.
        transaction.commit().await?;
        return Ok(());
    };

    let plan: Option<PlanState> = fetch_one(
        &transaction,
        "SELECT status FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![event.tenant_id.into(), link.work_plan_id.into()],
    )
    .await?;
    let plan = plan.ok_or(WorkPlanJobError::NotFound)?;
    let task: Option<ProjectedTask> = fetch_one(
        &transaction,
        "SELECT status,result_summary,result FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",
        vec![event.tenant_id.into(), link.work_plan_id.into(), link.task_id.into()],
    )
    .await?;
    let task = task.ok_or(WorkPlanJobError::NotFound)?;

    let latest: Option<JobId> = fetch_one(
        &transaction,
        "SELECT job_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 ORDER BY execution_number DESC LIMIT 1",
        vec![event.tenant_id.into(), link.task_id.into()],
    )
    .await?;
    if latest.is_none_or(|row| row.job_id != event.aggregate_id) {
        transaction.commit().await?;
        return Ok(());
    }

    let job: JobProjectionState = fetch_one(
        &transaction,
        "SELECT status,attempts,max_attempts,result,last_error_code,last_error_message FROM jobs WHERE tenant_id=$1 AND id=$2",
        vec![event.tenant_id.into(), event.aggregate_id.into()],
    )
    .await?
    .ok_or(WorkPlanJobError::NotFound)?;
    crate::reconciliation_execution::project_job_event_in(
        &transaction,
        crate::reconciliation_execution::JobEventProjection {
            tenant_id: event.tenant_id,
            task_id: link.task_id,
            job_id: event.aggregate_id,
            requested_by_principal_id: link.requested_by_principal_id,
            job_status: &job.status,
            event_type: &event.event_type,
            event_payload: &event.payload,
        },
    )
    .await
    .map_err(WorkPlanJobError::Reconciliation)?;
    let task_status = match job.status.as_str() {
        "queued" | "retry_waiting" | "running" => "running",
        "succeeded" => "succeeded",
        "failed" => "failed",
        "cancelled" => "cancelled",
        "indeterminate" => "indeterminate",
        _ => {
            return Err(WorkPlanJobError::Conflict(
                "Job has an unsupported lifecycle state",
            ));
        }
    };
    let result_summary = match job.status.as_str() {
        "queued" => Some("Automated Job is queued".to_owned()),
        "retry_waiting" => Some("Automated Job retry is scheduled".to_owned()),
        "running" => Some("Automated Job is running".to_owned()),
        "succeeded" => Some("Automated Job completed successfully".to_owned()),
        "failed" => Some(
            job.last_error_message
                .clone()
                .unwrap_or_else(|| "Automated Job failed".to_owned()),
        ),
        "cancelled" => Some("Automated Job was cancelled".to_owned()),
        "indeterminate" => {
            Some("Automated Job outcome is unknown; human reconciliation is required".to_owned())
        }
        _ => None,
    };
    let projection = json!({
        "job_id": event.aggregate_id,
        "execution_number": link.execution_number,
        "job_status": job.status,
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "last_error_code": job.last_error_code,
        "result_available": job.result.is_some(),
    });
    let task_changed = task.status != task_status
        || task.result_summary != result_summary
        || task.result != projection;
    if task_changed {
        execute(
            &transaction,
            "UPDATE work_plan_tasks SET status=$4,result_summary=$5,result=$6,version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3",
            vec![event.tenant_id.into(), link.work_plan_id.into(), link.task_id.into(), task_status.into(), result_summary.clone().into(), projection.clone().into()],
        )
        .await?;
    }
    if task_changed {
        execute(
            &transaction,
            "UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![event.tenant_id.into(), link.work_plan_id.into()],
        )
        .await?;
        execute(
            &transaction,
            "INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) VALUES ($1,$2,NULL,'automated_task_job_state_projected','task',$3,$4)",
            vec![event.tenant_id.into(), link.work_plan_id.into(), link.task_id.into(), json!({"job_id":event.aggregate_id,"execution_number":link.execution_number,"job_event_type":event.event_type,"job_status":job.status,"requested_by_principal_id":link.requested_by_principal_id,"projection_changed_task":true}).into()],
        )
        .await?;
        auth::append_audit(
            &transaction,
            event.tenant_id,
            None,
            None,
            "workplans.automated_task_job_state_projected",
            json!({"work_plan_id":link.work_plan_id,"task_id":link.task_id,"job_id":event.aggregate_id,"execution_number":link.execution_number,"job_event_type":event.event_type,"job_status":job.status,"requested_by_principal_id":link.requested_by_principal_id}),
        )
        .await?;
    }

    // The Job can satisfy an Automated Task, but only the existing Verification
    // stage can satisfy a required human confirmation Task.
    if task_changed && task_status == "succeeded" && plan.status == "in_progress" {
        let unfinished: Option<Exists> = fetch_one(
            &transaction,
            "SELECT EXISTS(SELECT 1 FROM work_plan_tasks t WHERE t.tenant_id=$1 AND t.work_plan_id=$2 AND t.required AND t.task_type<>'verification' AND NOT (t.status='succeeded' OR (t.status='skipped' AND EXISTS (SELECT 1 FROM work_plan_completion_exceptions e WHERE e.tenant_id=t.tenant_id AND e.work_plan_id=t.work_plan_id AND e.task_id=t.id)))) AS exists",
            vec![event.tenant_id.into(), link.work_plan_id.into()],
        )
        .await?;
        let has_verification: Option<Exists> = fetch_one(
            &transaction,
            "SELECT EXISTS(SELECT 1 FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND task_type='verification' AND required) AS exists",
            vec![event.tenant_id.into(), link.work_plan_id.into()],
        )
        .await?;
        if !unfinished.is_some_and(|row| row.exists)
            && has_verification.is_some_and(|row| row.exists)
        {
            execute(
                &transaction,
                "UPDATE work_plans SET status='verification',version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='in_progress'",
                vec![event.tenant_id.into(), link.work_plan_id.into()],
            )
            .await?;
            execute(
                &transaction,
                "INSERT INTO work_plan_events (tenant_id,work_plan_id,actor_principal_id,event_type,object_kind,object_id,metadata) VALUES ($1,$2,NULL,'verification_started','work_plan',$2,$3)",
                vec![event.tenant_id.into(), link.work_plan_id.into(), json!({"reason":"required non-Verification Tasks are complete","requested_by_principal_id":link.requested_by_principal_id,"triggering_job_id":event.aggregate_id}).into()],
            )
            .await?;
            auth::append_audit(
                &transaction,
                event.tenant_id,
                None,
                None,
                "workplans.verification_started",
                json!({"work_plan_id":link.work_plan_id,"reason":"required non-Verification Tasks are complete","requested_by_principal_id":link.requested_by_principal_id,"triggering_job_id":event.aggregate_id}),
            )
            .await?;
        }
    }
    transaction.commit().await?;
    Ok(())
}

/// Process one Job event. The consumer receipt and Task projection share a
/// transaction; the Outbox lease is acknowledged only after that commit.
pub async fn process_next_job_event(db: &DatabaseConnection) -> Result<bool, WorkPlanJobError> {
    let Some(event) = jobs::claim_job_outbox_event(db, Duration::from_secs(30)).await? else {
        return Ok(false);
    };
    let lease = OutboxLease {
        event_id: event.id,
        tenant_id: event.tenant_id,
        lease_owner: event.lease_owner,
        generation: event.generation,
        lease_until: event.lease_until,
    };
    match project_job_event(db, &event).await {
        Ok(()) => {
            jobs::acknowledge_outbox_event(db, &lease).await?;
            Ok(true)
        }
        Err(error) => {
            let message = error.to_string();
            jobs::retry_outbox_event(
                db,
                &lease,
                JobExecutionError::new("workplan_projection_failed", message, true),
                Duration::from_secs(5),
            )
            .await?;
            Err(error)
        }
    }
}

pub async fn run_projection_worker(db: DatabaseConnection, mut shutdown: watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            break;
        }
        match process_next_job_event(&db).await {
            Ok(true) => continue,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%error, "WorkPlan Job projection failed; event will retry")
            }
        }
        tokio::select! {
            _ = sleep(Duration::from_millis(500)) => {},
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { break; }
            }
        }
    }
}
