//! Explicit WorkPlan Task binding and fresh post-Apply read-back for the
//! initial single-Resource Linux interface MTU reconciliation contract.

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbErr, EntityTrait, FromQueryResult,
    QueryFilter, QuerySelect, Statement, TransactionTrait, Value,
};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use tokio::{sync::watch, time::sleep};
use uuid::Uuid;

use crate::{
    adapters::AdapterRegistry,
    auth::{self, AuthContext},
    device_discovery::{self},
    entities::{
        discovery_authorization, drift_candidate, resource_desired_state, resource_reconciliation,
    },
    operations::{self, ReconciliationMtuBinding},
    reconciliation::{
        self, ReconciliationLinks, ReconciliationState, ReconciliationTransitionCommand,
    },
    vault::CredentialVault,
    workplans::{self, WorkPlanTask},
};

const TASK_KIND: &str = "resource.interface.mtu.set";
const ADDRESS_TASK_KIND: &str = "resource.interface.address.mutate";
const VERIFICATION_LEASE_SECONDS: i64 = 60;
const MAX_RETRY_SECONDS: i64 = 15 * 60;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateReconciliationTask {
    pub work_plan_id: Uuid,
    pub expected_work_plan_version: i64,
    pub client_request_id: Uuid,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SuccessfulOperationRuns {
    pub job_id: Uuid,
    pub job_attempt_number: i16,
    pub job_generation: i64,
    pub apply_run_id: Uuid,
    pub verify_run_id: Uuid,
}

pub(crate) struct JobEventProjection<'a> {
    pub tenant_id: Uuid,
    pub task_id: Uuid,
    pub job_id: Uuid,
    pub requested_by_principal_id: Uuid,
    pub job_status: &'a str,
    pub event_type: &'a str,
    pub event_payload: &'a JsonValue,
}

#[derive(Debug)]
pub enum ReconciliationExecutionError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    PermissionDenied,
    Database(DbErr),
    Jobs(crate::jobs::JobsError),
    Reconciliation(reconciliation::ReconciliationError),
    Operations(operations::OperationsError),
}

impl std::fmt::Display for ReconciliationExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) => f.write_str(message),
            Self::NotFound => f.write_str("Reconciliation or WorkPlan not found in this Tenant"),
            Self::PermissionDenied => f.write_str("permission denied"),
            Self::Database(error) => write!(f, "database operation failed: {error}"),
            Self::Jobs(error) => write!(f, "Job recovery failed: {error}"),
            Self::Reconciliation(error) => write!(f, "Reconciliation operation failed: {error}"),
            Self::Operations(error) => write!(f, "Operations validation failed: {error}"),
        }
    }
}

impl std::error::Error for ReconciliationExecutionError {}

impl From<DbErr> for ReconciliationExecutionError {
    fn from(value: DbErr) -> Self {
        Self::Database(value)
    }
}

impl From<crate::jobs::JobsError> for ReconciliationExecutionError {
    fn from(value: crate::jobs::JobsError) -> Self {
        Self::Jobs(value)
    }
}

impl From<reconciliation::ReconciliationError> for ReconciliationExecutionError {
    fn from(value: reconciliation::ReconciliationError) -> Self {
        Self::Reconciliation(value)
    }
}

impl From<operations::OperationsError> for ReconciliationExecutionError {
    fn from(value: operations::OperationsError) -> Self {
        Self::Operations(value)
    }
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
        .map(|row| T::from_query_result(&row, ""))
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

#[derive(FromQueryResult)]
struct WorkPlanTargetRow {
    resource_id: Uuid,
}

#[derive(FromQueryResult)]
struct ExistingTaskRow {
    id: Uuid,
    client_request_fingerprint: Option<String>,
}

#[derive(FromQueryResult)]
struct ExistsRow {
    exists: bool,
}

#[allow(dead_code)]
#[derive(FromQueryResult)]
struct BoundTaskRow {
    reconciliation_id: Uuid,
    operation_plan_id: Uuid,
    plan_digest: String,
    preview_id: Uuid,
    preview_revision: i64,
    plan_reconciliation_revision: i64,
    desired_state_id: Uuid,
    desired_state_version: i64,
    desired_state_digest: String,
}

#[derive(FromQueryResult)]
struct ReadbackLease {
    tenant_id: Uuid,
    reconciliation_id: Uuid,
    verification_started_at: DateTime<Utc>,
    lease_owner: Uuid,
    lease_generation: i64,
    attempt_count: i32,
}

#[derive(FromQueryResult)]
struct VerificationContext {
    reconciliation_status: String,
    reconciliation_revision: i64,
    reconciliation_plan_id: Option<Uuid>,
    reconciliation_plan_digest: Option<String>,
    work_plan_id: Option<Uuid>,
    task_id: Option<Uuid>,
    job_id: Option<Uuid>,
    resource_id: Uuid,
    desired_state_id: Uuid,
    desired_state_version: i64,
    desired_state_digest: String,
    authorization_id: Uuid,
    interface_id: Uuid,
    interface_name: String,
    source_path: String,
    source_desired_value: JsonValue,
    source_observed_value: JsonValue,
    operation_plan_id: Uuid,
    plan_digest: String,
    plan_reconciliation_revision: i64,
    authorization_fingerprint: String,
    authorization_revision: DateTime<Utc>,
}

#[derive(FromQueryResult)]
struct LatestObservation {
    id: Uuid,
    success: bool,
    authorization_id: Uuid,
    adapter_id: String,
    observed_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    normalized_data: JsonValue,
}

#[derive(FromQueryResult)]
struct VerificationSnapshot {
    id: Uuid,
    normalized_data: JsonValue,
}

#[derive(FromQueryResult)]
struct DesiredStateRow {
    version: i32,
    state: JsonValue,
}

#[derive(FromQueryResult)]
struct ReconciliationStateRow {
    status: String,
    revision: i64,
    requested_by_principal_id: Uuid,
}

#[derive(FromQueryResult)]
struct VerificationFinalizeBinding {
    resource_id: Uuid,
    desired_state_id: Uuid,
    desired_state_version: i64,
    desired_state_digest: String,
    authorization_id: Uuid,
    authorization_fingerprint: String,
    authorization_revision: DateTime<Utc>,
    interface_id: Uuid,
    interface_name: String,
    source_path: String,
    source_desired_value: JsonValue,
    source_observed_value: JsonValue,
    source_drift_id: Uuid,
    operation_plan_id: Uuid,
    plan_digest: String,
    preview_id: Uuid,
    preview_revision: i64,
    plan_reconciliation_revision: i64,
    reconciliation_status: String,
    reconciliation_revision: i64,
    reconciliation_resource_id: Uuid,
    reconciliation_plan_id: Option<Uuid>,
    reconciliation_plan_digest: Option<String>,
    reconciliation_work_plan_id: Option<Uuid>,
    reconciliation_task_id: Option<Uuid>,
    reconciliation_job_id: Option<Uuid>,
}

#[derive(FromQueryResult)]
struct VerificationPlanState {
    status: String,
    plan_digest: Option<String>,
    preview_id: Option<Uuid>,
    preview_revision: i64,
}

#[derive(FromQueryResult)]
struct VerificationTransitionState {
    status: String,
    revision: i64,
    requested_by_principal_id: Uuid,
    plan_id: Option<Uuid>,
    plan_digest: Option<String>,
    job_id: Option<Uuid>,
}

fn fingerprint(value: &JsonValue) -> Result<String, ReconciliationExecutionError> {
    let encoded = serde_json::to_vec(value).map_err(|_| {
        ReconciliationExecutionError::Invalid("Task request could not be fingerprinted")
    })?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

/// Create the one explicit automated Task for a current approved Plan.
/// The immutable DB binding and Reconciliation links commit atomically with
/// the Task and its WorkPlan event. No Job is enqueued here.
pub async fn create_work_plan_task(
    db: &DatabaseConnection,
    context: &AuthContext,
    reconciliation_id: Uuid,
    input: CreateReconciliationTask,
) -> Result<WorkPlanTask, ReconciliationExecutionError> {
    if input.expected_work_plan_version < 1 {
        return Err(ReconciliationExecutionError::Invalid(
            "expected_work_plan_version must be positive",
        ));
    }
    let tx = db.begin().await?;
    let plan: Option<workplans::WorkPlan> = fetch_one(
        &tx,
        "SELECT id,title,description,work_type,status,priority,created_by_principal_id,responsible_principal_id,planned_start_at,planned_end_at,actual_started_at,actual_completed_at,progress_mode,manual_progress,result_summary,completion_notes,version,created_at,updated_at FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), input.work_plan_id.into()],
    ).await?;
    let plan = plan.ok_or(ReconciliationExecutionError::NotFound)?;

    let source = resource_reconciliation::Entity::find_by_id(reconciliation_id)
        .filter(resource_reconciliation::Column::TenantId.eq(context.tenant_id))
        .lock_exclusive()
        .one(&tx)
        .await?
        .ok_or(ReconciliationExecutionError::NotFound)?;

    let operation_plan_id = source
        .plan_id
        .ok_or(ReconciliationExecutionError::Conflict(
            "Reconciliation Operation Plan is missing",
        ))?;
    let plan_identity: Option<OperationPlanIdentity> = fetch_one(
        &tx,
        "SELECT plan_digest FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![context.tenant_id.into(), operation_plan_id.into()],
    )
    .await?;
    let plan_identity = plan_identity.ok_or(ReconciliationExecutionError::Conflict(
        "Reconciliation Operation Plan is missing",
    ))?;
    let current_plan_digest =
        plan_identity
            .plan_digest
            .ok_or(ReconciliationExecutionError::Conflict(
                "Reconciliation Operation Plan has no current Preview Digest",
            ))?;
    let task_kind = if source.source_path == "/network/mtu" {
        TASK_KIND
    } else if crate::interface_address::cidr_from_desired_state_path(&source.source_path).is_some()
    {
        ADDRESS_TASK_KIND
    } else {
        return Err(ReconciliationExecutionError::Conflict(
            "Reconciliation source path has no registered interface mutation Task kind",
        ));
    };
    let request_fingerprint = fingerprint(&json!({
        "work_plan_id": input.work_plan_id,
        "reconciliation_id": reconciliation_id,
        "plan_id": operation_plan_id,
        "plan_digest": current_plan_digest,
        "task_kind": task_kind,
    }))?;

    if let Some(existing) = fetch_one::<ExistingTaskRow>(
        &tx,
        "SELECT id,client_request_fingerprint FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND client_request_id=$3",
        vec![context.tenant_id.into(), input.work_plan_id.into(), input.client_request_id.into()],
    ).await? {
        if existing.client_request_fingerprint.as_deref() != Some(request_fingerprint.as_str()) {
            return Err(ReconciliationExecutionError::Conflict("client_request_id was already used with a different Reconciliation Task request"));
        }
        tx.rollback().await?;
        return workplans::get_task(db, context.tenant_id, existing.id)
            .await.map_err(|_| ReconciliationExecutionError::NotFound);
    }

    if plan.version != input.expected_work_plan_version
        || !matches!(plan.status.as_str(), "draft" | "planned" | "suspended")
    {
        return Err(ReconciliationExecutionError::Conflict(
            "WorkPlan version or state changed. Refresh before creating the Reconciliation Task",
        ));
    }
    let targets: Vec<WorkPlanTargetRow> = fetch_all(
        &tx,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![context.tenant_id.into(), input.work_plan_id.into()],
    ).await?;
    if targets.len() != 1 || targets[0].resource_id != source.resource_id {
        return Err(ReconciliationExecutionError::Conflict(
            "The WorkPlan must target exactly the Reconciliation Resource",
        ));
    }
    if !auth::authorize(&tx, context, "workplans:write", None).await?
        || !auth::authorize(&tx, context, "operations:apply", Some(source.resource_id)).await?
    {
        return Err(ReconciliationExecutionError::PermissionDenied);
    }

    if source.status != ReconciliationState::PlanReady.as_str()
        || source.plan_id != Some(operation_plan_id)
        || source.work_plan_id.is_some()
        || source.work_plan_task_id.is_some()
        || source.job_id.is_some()
    {
        return Err(ReconciliationExecutionError::Conflict(
            "Only an unbound PlanReady Reconciliation can create its WorkPlan Task",
        ));
    }
    if fetch_one::<ExistsRow>(
        &tx,
        "SELECT EXISTS(SELECT 1 FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND reconciliation_id=$2) AS exists",
        vec![context.tenant_id.into(), reconciliation_id.into()],
    ).await?.is_some_and(|row| row.exists) {
        return Err(ReconciliationExecutionError::Conflict("Reconciliation already has a WorkPlan Task"));
    }
    let details = operations::get_plan(&tx, context.tenant_id, operation_plan_id).await?;
    if details.plan.status != "approved"
        || details.plan.plan_digest.as_deref() != Some(current_plan_digest.as_str())
        || source
            .plan_digest
            .as_deref()
            .is_some_and(|digest| digest != current_plan_digest)
        || details.plan.preview_id.is_none()
        || details.plan.preview_revision <= 0
        || details.plan.reconciliation_id != Some(reconciliation_id)
        || details.resource_ids.as_slice() != [source.resource_id]
    {
        return Err(ReconciliationExecutionError::Conflict(
            "Operation Plan must be approved for the current Reconciliation Preview and single Resource",
        ));
    }
    operations::validate_reconciliation_mtu_evidence(&tx, &details, true).await?;
    operations::validate_reconciliation_apply_approval(&tx, &details, true).await?;
    let binding: ReconciliationMtuBinding = serde_json::from_value(
        details.plan.reconciliation_binding.clone().ok_or(
            ReconciliationExecutionError::Conflict(
                "Operation Plan Reconciliation binding is missing",
            ),
        )?,
    )
    .map_err(|_| {
        ReconciliationExecutionError::Conflict("Operation Plan Reconciliation binding is invalid")
    })?;

    let task_id = Uuid::new_v4();
    let ordinal: i32 = fetch_one::<OrdinalRow>(
        &tx,
        "SELECT COALESCE(max(ordinal),0)::integer + 1 AS ordinal FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2",
        vec![context.tenant_id.into(), input.work_plan_id.into()],
    ).await?.ok_or(ReconciliationExecutionError::Conflict("could not determine Task order"))?.ordinal;
    let task_payload =
        json!({ "operation_plan_id": operation_plan_id, "plan_digest": details.plan.plan_digest });
    execute(
        &tx,
        "INSERT INTO work_plan_tasks (id,tenant_id,work_plan_id,task_type,task_kind,title,description,ordinal,priority,required,progress_weight,task_payload,client_request_id,client_request_fingerprint) VALUES ($1,$2,$3,'automated',$4,$5,$6,$7,'high',true,1,$8,$9,$10)",
        vec![task_id.into(), context.tenant_id.into(), input.work_plan_id.into(), task_kind.into(), format!("Apply approved interface mutation to {}", binding.interface_name).into(), Some("Execute the approved Reconciliation interface mutation Plan through the existing Operations Job handler".to_owned()).into(), ordinal.into(), task_payload.clone().into(), input.client_request_id.into(), request_fingerprint.clone().into()],
    ).await?;
    execute(
        &tx,
        "INSERT INTO reconciliation_work_plan_task_bindings (tenant_id,reconciliation_id,resource_id,work_plan_id,task_id,operation_plan_id,plan_digest,preview_id,preview_revision,plan_reconciliation_revision,desired_state_id,desired_state_version,desired_state_digest,authorization_id,authorization_fingerprint,authorization_revision,interface_id,interface_name,created_by_principal_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)",
        vec![context.tenant_id.into(), reconciliation_id.into(), source.resource_id.into(), input.work_plan_id.into(), task_id.into(), operation_plan_id.into(), details.plan.plan_digest.clone().unwrap_or_default().into(), details.plan.preview_id.ok_or(ReconciliationExecutionError::Conflict("Preview identity is missing"))?.into(), details.plan.preview_revision.into(), binding.reconciliation_revision.into(), binding.desired_state_id.into(), binding.desired_state_version.into(), binding.desired_state_digest.into(), binding.authorization_id.into(), binding.authorization_fingerprint.into(), binding.authorization_revision.into(), binding.interface_id.into(), binding.interface_name.clone().into(), context.principal_id.into()],
    ).await?;
    execute(
        &tx,
        "UPDATE work_plans SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![context.tenant_id.into(), input.work_plan_id.into()],
    ).await?;
    workplans::append_event(
        &tx, context.tenant_id, input.work_plan_id, context.principal_id,
        "reconciliation_interface_mutation_task_created", "task", Some(task_id),
        json!({"reconciliation_id":reconciliation_id,"operation_plan_id":operation_plan_id,"plan_digest":details.plan.plan_digest,"preview_id":details.plan.preview_id,"preview_revision":details.plan.preview_revision,"resource_id":source.resource_id}),
    ).await?;
    reconciliation::transition_in(
        &tx,
        ReconciliationTransitionCommand {
            tenant_id: context.tenant_id,
            reconciliation_id,
            expected_state: ReconciliationState::PlanReady,
            expected_revision: source.revision,
            next_state: ReconciliationState::ReadyToExecute,
            actor_principal_id: context.principal_id,
            metadata: json!({"stage":"approved_interface_plan_bound_to_workplan_task","task_id":task_id,"work_plan_id":input.work_plan_id,"operation_plan_id":operation_plan_id}),
            links: ReconciliationLinks {
                plan: Some((operation_plan_id, Some(current_plan_digest))),
                work_plan_id: Some(input.work_plan_id),
                work_plan_task_id: Some(task_id),
                ..Default::default()
            },
        },
    ).await?;
    tx.commit().await?;
    workplans::get_task(db, context.tenant_id, task_id)
        .await
        .map_err(|_| ReconciliationExecutionError::NotFound)
}

#[derive(FromQueryResult)]
struct OrdinalRow {
    ordinal: i32,
}

/// Called inside the existing atomic Task→Job enqueue transaction.
pub(crate) async fn mark_job_enqueued_in(
    tx: &sea_orm::DatabaseTransaction,
    tenant_id: Uuid,
    work_plan_id: Uuid,
    task_id: Uuid,
    job_id: Uuid,
    actor_principal_id: Uuid,
) -> Result<(), ReconciliationExecutionError> {
    let binding: Option<BoundTaskRow> = fetch_one(
        tx,
        "SELECT reconciliation_id,resource_id,work_plan_id,task_id,operation_plan_id,plan_digest,preview_id,preview_revision,plan_reconciliation_revision,desired_state_id,desired_state_version,desired_state_digest,authorization_id,authorization_fingerprint,authorization_revision,interface_id,interface_name,created_by_principal_id FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND work_plan_id=$2 AND task_id=$3 FOR UPDATE",
        vec![tenant_id.into(), work_plan_id.into(), task_id.into()],
    ).await?;
    if let Some(binding) = binding {
        let plan_lock: Option<IdReference> = fetch_one(
            tx,
            "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), binding.operation_plan_id.into()],
        )
        .await?;
        if plan_lock.is_none() {
            return Err(ReconciliationExecutionError::NotFound);
        }
        let plan = operations::get_plan(tx, tenant_id, binding.operation_plan_id).await?;
        if actor_principal_id != plan.plan.requested_by_principal_id
            || plan.plan.plan_digest.as_deref() != Some(binding.plan_digest.as_str())
            || plan.plan.preview_id != Some(binding.preview_id)
            || plan.plan.preview_revision != binding.preview_revision
            || plan.plan.status != "approved"
        {
            return Err(ReconciliationExecutionError::Conflict(
                "Only the approved Plan requester can enqueue this Reconciliation Task, and its exact Preview must remain current",
            ));
        }
        operations::validate_reconciliation_mtu_evidence(tx, &plan, true).await?;
        operations::validate_reconciliation_apply_approval(tx, &plan, true).await?;
        reconciliation::transition_in(
            tx,
            ReconciliationTransitionCommand {
                tenant_id,
                reconciliation_id: binding.reconciliation_id,
                expected_state: ReconciliationState::ReadyToExecute,
                expected_revision: binding.plan_reconciliation_revision + 1,
                next_state: ReconciliationState::Executing,
                actor_principal_id,
                metadata: json!({"stage":"approved_interface_mutation_task_job_enqueued","task_id":task_id,"job_id":job_id}),
                links: ReconciliationLinks { job_id: Some(job_id), ..Default::default() },
            },
        ).await?;
    } else {
        let task_kind: Option<TaskKindReference> = fetch_one(
            tx,
            "SELECT task_kind FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3",
            vec![tenant_id.into(), work_plan_id.into(), task_id.into()],
        ).await?;
        if task_kind
            .is_some_and(|row| matches!(row.task_kind.as_str(), TASK_KIND | ADDRESS_TASK_KIND))
        {
            return Err(ReconciliationExecutionError::Conflict(
                "interface mutation Tasks can only be enqueued when linked to an approved Reconciliation Plan",
            ));
        }
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct TaskKindReference {
    task_kind: String,
}

#[derive(FromQueryResult)]
#[allow(dead_code)]
struct IdReference {
    id: Uuid,
}

#[derive(FromQueryResult)]
struct OperationPlanIdentity {
    plan_digest: Option<String>,
}

/// Called by the MTU Handler only after both Apply and Operations Verify have
/// completed with known success. Discovery remains a separate read-only job.
pub(crate) async fn mark_verification_pending(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    task_id: Uuid,
    runs: SuccessfulOperationRuns,
) -> Result<(), ReconciliationExecutionError> {
    let SuccessfulOperationRuns {
        job_id,
        job_attempt_number,
        job_generation,
        apply_run_id,
        verify_run_id,
    } = runs;
    let tx = db.begin().await?;
    let binding: Option<BoundTaskRow> = fetch_one(
        &tx,
        "SELECT reconciliation_id,resource_id,work_plan_id,task_id,operation_plan_id,plan_digest,preview_id,preview_revision,plan_reconciliation_revision,desired_state_id,desired_state_version,desired_state_digest,authorization_id,authorization_fingerprint,authorization_revision,interface_id,interface_name,created_by_principal_id FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND task_id=$2",
        vec![tenant_id.into(), task_id.into()],
    ).await?;
    let binding = binding.ok_or(ReconciliationExecutionError::Conflict(
        "successful MTU Apply has no immutable Reconciliation Task binding",
    ))?;
    let current: VerificationTransitionState = fetch_one(
        &tx,
        "SELECT status,revision,requested_by_principal_id,plan_id,plan_digest,job_id FROM resource_reconciliations WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), binding.reconciliation_id.into()],
    ).await?.ok_or(ReconciliationExecutionError::NotFound)?;
    if current.plan_id != Some(binding.operation_plan_id)
        || current.plan_digest.as_deref() != Some(binding.plan_digest.as_str())
        || current.job_id != Some(job_id)
    {
        return Err(ReconciliationExecutionError::Conflict(
            "Reconciliation Plan or Job links do not match the successful Operation runs",
        ));
    }
    let successful_runs = fetch_one::<ExistsRow>(
        &tx,
        "SELECT EXISTS( \
           SELECT 1 FROM operation_runs apply_run \
           JOIN operation_runs verify_run ON verify_run.tenant_id=apply_run.tenant_id \
             AND verify_run.plan_id=apply_run.plan_id AND verify_run.job_id=apply_run.job_id \
             AND verify_run.job_attempt_number=apply_run.job_attempt_number \
             AND verify_run.job_generation=apply_run.job_generation \
             AND verify_run.execution_origin='job' AND verify_run.phase='verify' \
             AND verify_run.status='succeeded' AND verify_run.id=$5 \
           WHERE apply_run.tenant_id=$1 AND apply_run.plan_id=$2 AND apply_run.job_id=$3 \
             AND apply_run.execution_origin='job' AND apply_run.phase='apply' \
             AND apply_run.status='succeeded' AND apply_run.id=$4 \
             AND apply_run.job_attempt_number=$6 AND apply_run.job_generation=$7 \
             AND EXISTS(SELECT 1 FROM jobs job WHERE job.tenant_id=$1 AND job.id=$3 \
               AND job.status='running' AND job.attempts=$6 AND job.generation=$7) \
         ) AS exists",
        vec![
            tenant_id.into(),
            binding.operation_plan_id.into(),
            job_id.into(),
            apply_run_id.into(),
            verify_run_id.into(),
            job_attempt_number.into(),
            job_generation.into(),
        ],
    )
    .await?;
    if !successful_runs.is_some_and(|row| row.exists) {
        return Err(ReconciliationExecutionError::Conflict(
            "Apply and Verify run records do not prove successful completion for this Job",
        ));
    }
    let plan = operations::get_plan(&tx, tenant_id, binding.operation_plan_id).await?;
    if plan.plan.status != "verified"
        || plan.plan.plan_digest.as_deref() != Some(binding.plan_digest.as_str())
        || plan.plan.preview_id != Some(binding.preview_id)
        || plan.plan.preview_revision != binding.preview_revision
    {
        return Err(ReconciliationExecutionError::Conflict(
            "Operation Plan is not verified against the Task's approved Preview",
        ));
    }
    if current.status == ReconciliationState::VerificationPending.as_str() {
        let lease_exists = fetch_one::<ExistsRow>(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2) AS exists",
            vec![tenant_id.into(), binding.reconciliation_id.into()],
        )
        .await?;
        if !lease_exists.is_some_and(|row| row.exists) {
            return Err(ReconciliationExecutionError::Conflict(
                "VerificationPending Reconciliation has no durable read-back lease",
            ));
        }
        tx.commit().await?;
        return Ok(());
    }
    if current.status != ReconciliationState::Executing.as_str() {
        return Err(ReconciliationExecutionError::Conflict(
            "Reconciliation is not Executing after the MTU Operation Verify phase",
        ));
    }
    reconciliation::transition_in(
        &tx,
        ReconciliationTransitionCommand {
            tenant_id,
            reconciliation_id: binding.reconciliation_id,
            expected_state: ReconciliationState::Executing,
            expected_revision: current.revision,
            next_state: ReconciliationState::VerificationPending,
            actor_principal_id: current.requested_by_principal_id,
            metadata: json!({
                "stage":"operations_verify_succeeded_readback_pending",
                "job_id":job_id,
                "task_id":task_id,
                "operation_plan_id":binding.operation_plan_id,
                "apply_run_id":apply_run_id,
                "verify_run_id":verify_run_id,
                "desired_state_id":binding.desired_state_id,
                "desired_state_version":binding.desired_state_version,
                "desired_state_digest":binding.desired_state_digest
            }),
            links: ReconciliationLinks::default(),
        },
    )
    .await?;
    execute(
        &tx,
        "INSERT INTO reconciliation_verification_leases (tenant_id,reconciliation_id,verification_started_at,attempt_count,next_attempt_at,lease_owner,lease_until,lease_generation,last_error,updated_at) VALUES ($1,$2,clock_timestamp(),0,clock_timestamp(),NULL,NULL,0,NULL,clock_timestamp()) ON CONFLICT (tenant_id,reconciliation_id) DO NOTHING",
        vec![tenant_id.into(), binding.reconciliation_id.into()],
    ).await?;
    tx.commit().await?;
    Ok(())
}

/// Project Job terminal / human-resolution outcomes into the Reconciliation
/// aggregate in the same transaction as WorkPlan Task projection.
pub(crate) async fn project_job_event_in(
    tx: &sea_orm::DatabaseTransaction,
    event: JobEventProjection<'_>,
) -> Result<(), ReconciliationExecutionError> {
    let JobEventProjection {
        tenant_id,
        task_id,
        job_id,
        requested_by_principal_id,
        job_status,
        event_type,
        event_payload,
    } = event;
    let Some(binding) = fetch_one::<BoundTaskRow>(
        tx,
        "SELECT reconciliation_id,resource_id,work_plan_id,task_id,operation_plan_id,plan_digest,preview_id,preview_revision,plan_reconciliation_revision,desired_state_id,desired_state_version,desired_state_digest,authorization_id,authorization_fingerprint,authorization_revision,interface_id,interface_name,created_by_principal_id FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND task_id=$2 AND work_plan_id=(SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2 AND job_id=$3)",
        vec![tenant_id.into(), task_id.into(), job_id.into()],
    ).await? else {
        return Ok(());
    };
    let current: ReconciliationStateRow = fetch_one(
        tx,
        "SELECT status,revision,resource_id,requested_by_principal_id FROM resource_reconciliations WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), binding.reconciliation_id.into()],
    ).await?.ok_or(ReconciliationExecutionError::NotFound)?;
    let actor = if event_type == "job.reconciled" {
        if let Some(resolution_id) = event_payload
            .get("resolution_id")
            .and_then(JsonValue::as_str)
        {
            let actor: Option<ActorId> = fetch_one(
                tx,
                "SELECT actor_principal_id FROM job_resolutions WHERE tenant_id=$1 AND id=$2 AND job_id=$3",
                vec![tenant_id.into(), Uuid::parse_str(resolution_id).map_err(|_| ReconciliationExecutionError::Conflict("Job resolution identity is invalid"))?.into(), job_id.into()],
            ).await?;
            actor
                .and_then(|row| row.actor_principal_id)
                .unwrap_or(requested_by_principal_id)
        } else {
            requested_by_principal_id
        }
    } else {
        requested_by_principal_id
    };
    let transition = match (
        current.status.as_str(),
        job_status,
        event_type,
        event_payload.get("decision").and_then(JsonValue::as_str),
    ) {
        ("executing", "indeterminate", _, _) => Some((
            ReconciliationState::Indeterminate,
            json!({"stage":"job_outcome_indeterminate","job_id":job_id}),
        )),
        ("executing", "failed", _, _) => Some((
            ReconciliationState::Failed,
            json!({"stage":"job_failed","job_id":job_id}),
        )),
        ("executing", "cancelled", _, _) => Some((
            ReconciliationState::Cancelled,
            json!({"stage":"job_cancelled","job_id":job_id}),
        )),
        ("indeterminate", "failed", "job.reconciled", _) => Some((
            ReconciliationState::Failed,
            json!({"stage":"human_resolution_confirmed_failure","job_id":job_id,"resolution":event_payload}),
        )),
        ("indeterminate", "retry_waiting", "job.reconciled", Some("confirmed_not_applied")) => {
            Some((
                ReconciliationState::Executing,
                json!({"stage":"human_resolution_confirmed_not_applied","job_id":job_id,"resolution":event_payload}),
            ))
        }
        ("indeterminate", "succeeded", "job.reconciled", Some("confirmed_succeeded")) => Some((
            ReconciliationState::VerificationPending,
            json!({"stage":"human_resolution_confirmed_success_readback_pending","job_id":job_id,"resolution":event_payload}),
        )),
        (
            "executing" | "indeterminate",
            "succeeded",
            "job.reconciled",
            Some("operation_runs_verified"),
        ) => Some((
            ReconciliationState::VerificationPending,
            json!({"stage":"verified_operation_runs_recovered_readback_pending","job_id":job_id,"recovery_evidence":event_payload.get("recovery_evidence")}),
        )),
        _ => None,
    };
    if let Some((next_state, metadata)) = transition {
        let previous = ReconciliationState::try_from(current.status.as_str())?;
        reconciliation::transition_in(
            tx,
            ReconciliationTransitionCommand {
                tenant_id,
                reconciliation_id: binding.reconciliation_id,
                expected_state: previous,
                expected_revision: current.revision,
                next_state,
                actor_principal_id: actor,
                metadata,
                links: ReconciliationLinks::default(),
            },
        )
        .await?;
        if next_state == ReconciliationState::VerificationPending {
            execute(
                tx,
                "INSERT INTO reconciliation_verification_leases (tenant_id,reconciliation_id,verification_started_at,attempt_count,next_attempt_at,lease_owner,lease_until,lease_generation,last_error,updated_at) VALUES ($1,$2,clock_timestamp(),0,clock_timestamp(),NULL,NULL,0,NULL,clock_timestamp()) ON CONFLICT (tenant_id,reconciliation_id) DO NOTHING",
                vec![tenant_id.into(), binding.reconciliation_id.into()],
            ).await?;
        }
    } else if current.status == ReconciliationState::VerificationPending.as_str()
        && event_type == "job.reconciled"
        && event_payload.get("decision").and_then(JsonValue::as_str)
            == Some("operation_runs_verified")
    {
        execute(
            tx,
            "INSERT INTO reconciliation_verification_leases (tenant_id,reconciliation_id,verification_started_at,attempt_count,next_attempt_at,lease_owner,lease_until,lease_generation,last_error,updated_at) VALUES ($1,$2,clock_timestamp(),0,clock_timestamp(),NULL,NULL,0,NULL,clock_timestamp()) ON CONFLICT (tenant_id,reconciliation_id) DO NOTHING",
            vec![tenant_id.into(), binding.reconciliation_id.into()],
        )
        .await?;
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct ActorId {
    actor_principal_id: Option<Uuid>,
}

/// Durable worker for read-only post-Apply Discovery. A failed read schedules
/// another read and never recreates or retries the mutation Job.
pub struct ReconciliationVerificationWorker {
    db: DatabaseConnection,
    adapters: AdapterRegistry,
    vault: Option<Arc<CredentialVault>>,
}

impl ReconciliationVerificationWorker {
    pub fn new(
        db: DatabaseConnection,
        adapters: AdapterRegistry,
        vault: Option<Arc<CredentialVault>>,
    ) -> Self {
        Self {
            db,
            adapters,
            vault,
        }
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            match self.run_once().await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%error, "Reconciliation read-back worker iteration failed")
                }
            }
            tokio::select! {
                _ = sleep(Duration::from_millis(900)) => {},
                changed = shutdown.changed() => if changed.is_err() || *shutdown.borrow() { break; },
            }
        }
    }

    pub async fn run_once(&self) -> Result<bool, ReconciliationExecutionError> {
        if crate::jobs::recover_verified_workplan_job_once(&self.db).await? {
            return Ok(true);
        }
        let owner = Uuid::new_v4();
        let lease: Option<ReadbackLease> = fetch_one(
            &self.db,
            "WITH candidate AS (SELECT lease.tenant_id,lease.reconciliation_id FROM reconciliation_verification_leases lease JOIN resource_reconciliations reconciliation ON reconciliation.tenant_id=lease.tenant_id AND reconciliation.id=lease.reconciliation_id WHERE reconciliation.status='verification_pending' AND lease.next_attempt_at<=clock_timestamp() AND (lease.lease_owner IS NULL OR lease.lease_until<=clock_timestamp()) ORDER BY lease.next_attempt_at,lease.reconciliation_id FOR UPDATE OF lease SKIP LOCKED LIMIT 1) UPDATE reconciliation_verification_leases lease SET lease_owner=$1,lease_until=clock_timestamp()+($2::text || ' seconds')::interval,lease_generation=lease_generation+1,attempt_count=attempt_count+1,updated_at=clock_timestamp() FROM candidate WHERE lease.tenant_id=candidate.tenant_id AND lease.reconciliation_id=candidate.reconciliation_id RETURNING lease.tenant_id,lease.reconciliation_id,lease.verification_started_at,lease.lease_owner,lease.lease_generation,lease.attempt_count",
            vec![owner.into(), VERIFICATION_LEASE_SECONDS.into()],
        ).await?;
        let Some(lease) = lease else {
            return Ok(false);
        };
        if let Err(error) = self.verify_one(&lease).await {
            tracing::warn!(%error, reconciliation_id=%lease.reconciliation_id, "Fresh Reconciliation read-back did not complete");
            self.schedule_retry(&lease, &error.to_string()).await?;
        }
        Ok(true)
    }

    async fn verify_one(&self, lease: &ReadbackLease) -> Result<(), ReconciliationExecutionError> {
        let binding: VerificationContext = fetch_one(
            &self.db,
            "SELECT reconciliation.status AS reconciliation_status,reconciliation.revision AS reconciliation_revision, \
                    reconciliation.plan_id AS reconciliation_plan_id,reconciliation.plan_digest AS reconciliation_plan_digest, \
                    reconciliation.work_plan_id,reconciliation.work_plan_task_id AS task_id,reconciliation.job_id, \
                    binding.resource_id,binding.desired_state_id,binding.desired_state_version,binding.desired_state_digest, \
                    binding.authorization_id,binding.interface_id,binding.interface_name,reconciliation.source_path, \
                    reconciliation.desired_value AS source_desired_value,reconciliation.observed_value AS source_observed_value,binding.operation_plan_id, \
                    binding.plan_digest,binding.preview_id,binding.preview_revision,binding.plan_reconciliation_revision, \
                    binding.authorization_fingerprint,binding.authorization_revision \
             FROM reconciliation_work_plan_task_bindings binding \
             JOIN resource_reconciliations reconciliation ON reconciliation.tenant_id=binding.tenant_id \
               AND reconciliation.id=binding.reconciliation_id \
             JOIN operation_plans plan ON plan.tenant_id=binding.tenant_id AND plan.id=binding.operation_plan_id \
             WHERE binding.tenant_id=$1 AND binding.reconciliation_id=$2 \
               AND reconciliation.status='verification_pending' \
               AND reconciliation.plan_id=binding.operation_plan_id \
               AND reconciliation.plan_digest=binding.plan_digest \
               AND reconciliation.revision>=binding.plan_reconciliation_revision+3 \
               AND plan.plan_digest=binding.plan_digest AND plan.preview_id=binding.preview_id \
               AND plan.preview_revision=binding.preview_revision AND plan.status IN ('applied','verified')",
            vec![lease.tenant_id.into(), lease.reconciliation_id.into()],
        ).await?.ok_or(ReconciliationExecutionError::Conflict("verification binding is missing"))?;
        if binding.reconciliation_status != ReconciliationState::VerificationPending.as_str()
            || binding.reconciliation_revision < binding.plan_reconciliation_revision + 3
            || binding.reconciliation_plan_id != Some(binding.operation_plan_id)
            || binding.reconciliation_plan_digest.as_deref() != Some(binding.plan_digest.as_str())
            || binding.work_plan_id.is_none()
            || binding.task_id.is_none()
            || binding.job_id.is_none()
        {
            return Err(ReconciliationExecutionError::Conflict(
                "Reconciliation lifecycle links are not ready for fresh read-back",
            ));
        }
        let authorization = device_discovery::get_authorization(
            &self.db,
            lease.tenant_id,
            binding.authorization_id,
        )
        .await
        .map_err(|_| {
            ReconciliationExecutionError::Conflict("Discovery Authorization is unavailable")
        })?;
        if !authorization.enabled
            || !authorization.read_allowed
            || authorization.resource_id != binding.resource_id
            || authorization
                .target
                .get("interface")
                .and_then(JsonValue::as_str)
                != Some(binding.interface_name.as_str())
            || authorization.updated_at != binding.authorization_revision
            || reconciliation::authorization_fingerprint(&authorization)
                .map_err(ReconciliationExecutionError::Reconciliation)?
                != binding.authorization_fingerprint
        {
            return Err(ReconciliationExecutionError::Conflict(
                "Discovery Authorization is disabled or its approved target changed",
            ));
        }

        let observation: Option<LatestObservation> = fetch_one(
            &self.db,
            "SELECT id,success,authorization_id,adapter_id,observed_at,received_at,normalized_data FROM device_observations WHERE tenant_id=$1 AND resource_id=$2 AND authorization_id=$3 AND received_at>$4 AND observed_at>$4 ORDER BY received_at DESC,observed_at DESC,id DESC LIMIT 1",
            vec![lease.tenant_id.into(), binding.resource_id.into(), binding.authorization_id.into(), lease.verification_started_at.into()],
        ).await?;
        let observation = if let Some(observation) = observation.filter(|item| item.success) {
            observation
        } else {
            let result = device_discovery::run_authorization(
                &self.db,
                lease.tenant_id,
                binding.authorization_id,
                &self.adapters,
                self.vault.as_deref(),
            )
            .await
            .map_err(|error| {
                ReconciliationExecutionError::Conflict(match error {
                    device_discovery::DeviceDiscoveryError::Disabled => {
                        "Discovery Authorization was disabled before read-back"
                    }
                    device_discovery::DeviceDiscoveryError::AlreadyRunning => {
                        "Discovery Authorization is already running"
                    }
                    _ => "fresh Discovery read-back failed",
                })
            })?;
            if !result.observation.success || result.snapshot.is_none() {
                return Err(ReconciliationExecutionError::Conflict(
                    "fresh Discovery did not produce a successful Observation and Snapshot",
                ));
            }
            let observed: Option<LatestObservation> = fetch_one(
                &self.db,
                "SELECT id,success,authorization_id,adapter_id,observed_at,received_at,normalized_data FROM device_observations WHERE tenant_id=$1 AND id=$2 AND resource_id=$3 AND authorization_id=$4 AND received_at>$5 AND observed_at>$5",
                vec![lease.tenant_id.into(), result.observation.id.into(), binding.resource_id.into(), binding.authorization_id.into(), lease.verification_started_at.into()],
            ).await?;
            observed.ok_or(ReconciliationExecutionError::Conflict(
                "fresh Discovery Observation was not persisted",
            ))?
        };

        let snapshot: Option<VerificationSnapshot> = fetch_one(
            &self.db,
            "SELECT id,normalized_data FROM device_snapshots WHERE tenant_id=$1 AND resource_id=$2 AND observation_id=$3",
            vec![lease.tenant_id.into(), binding.resource_id.into(), observation.id.into()],
        ).await?;
        let Some(snapshot) = snapshot else {
            return Err(ReconciliationExecutionError::Conflict(
                "fresh Observation has no persisted Snapshot",
            ));
        };
        if !observation.success
            || observation.authorization_id != binding.authorization_id
            || observation.adapter_id != "linux-native"
            || observation.received_at <= lease.verification_started_at
            || observation.observed_at <= lease.verification_started_at
            || snapshot.normalized_data != observation.normalized_data
        {
            return Err(ReconciliationExecutionError::Conflict(
                "fresh read-back evidence is incomplete or inconsistent",
            ));
        }

        let desired: DesiredStateRow = fetch_one(
            &self.db,
            "SELECT version,state FROM resource_desired_states WHERE tenant_id=$1 AND resource_id=$2 AND id=$3",
            vec![lease.tenant_id.into(), binding.resource_id.into(), binding.desired_state_id.into()],
        ).await?.ok_or(ReconciliationExecutionError::Conflict("captured Desired State no longer exists"))?;
        let desired_digest = reconciliation::digest_json(&desired.state)
            .map_err(ReconciliationExecutionError::Reconciliation)?;
        if desired.version as i64 != binding.desired_state_version
            || desired_digest != binding.desired_state_digest
        {
            self.finish_verification(lease, false, json!({"reason":"desired_state_changed_during_execution","observation_id":observation.id,"snapshot_id":snapshot.id})).await?;
            return Ok(());
        }
        let converged = interface_desired_state_matches(
            &self.db,
            lease.tenant_id,
            binding.resource_id,
            binding.interface_id,
            &binding.interface_name,
            &binding.source_path,
            &binding.source_desired_value,
            &binding.source_observed_value,
            &desired.state,
            &observation.normalized_data,
        )
        .await?;
        if !converged {
            self.finish_verification(lease, false, json!({"reason":"fresh_observation_does_not_match_desired_interface_state","source_path":binding.source_path,"observation_id":observation.id,"snapshot_id":snapshot.id})).await?;
            return Ok(());
        }
        let desired_value = desired.state.pointer(&binding.source_path).cloned();
        self.finish_verification(
            lease,
            true,
            json!({
                "observation_id":observation.id,
                "snapshot_id":snapshot.id,
                "observed_at":observation.observed_at,
                "desired_state_id":binding.desired_state_id,
                "desired_state_version":binding.desired_state_version,
                "desired_state_digest":binding.desired_state_digest,
                "interface_id":binding.interface_id,
                "interface_name":binding.interface_name,
                "source_path":binding.source_path,
                "desired_value":desired_value
            }),
        )
        .await?;
        Ok(())
    }

    async fn finish_verification(
        &self,
        lease: &ReadbackLease,
        mut converged: bool,
        mut metadata: JsonValue,
    ) -> Result<(), ReconciliationExecutionError> {
        let tx = self.db.begin().await?;
        let current: ReconciliationStateRow = fetch_one(
            &tx,
            "SELECT status,revision,resource_id,requested_by_principal_id FROM resource_reconciliations WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![lease.tenant_id.into(), lease.reconciliation_id.into()],
        ).await?.ok_or(ReconciliationExecutionError::NotFound)?;
        let lease_owned: Option<ExistsRow> = fetch_one(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2 AND lease_owner=$3 AND lease_generation=$4 AND lease_until>clock_timestamp()) AS exists",
            vec![lease.tenant_id.into(), lease.reconciliation_id.into(), lease.lease_owner.into(), lease.lease_generation.into()],
        ).await?;
        if current.status != ReconciliationState::VerificationPending.as_str()
            || !lease_owned.is_some_and(|row| row.exists)
        {
            tx.rollback().await?;
            return Ok(());
        }
        if converged {
            if let Some(reason) = final_convergence_check(&tx, lease, &metadata).await? {
                converged = false;
                metadata["reason"] = json!(reason);
                metadata["final_revalidation"] = json!("failed");
            } else {
                metadata["final_revalidation"] = json!("passed");
            }
        }
        let next_state = if converged {
            ReconciliationState::Converged
        } else {
            ReconciliationState::Conflict
        };
        reconciliation::transition_in(
            &tx,
            ReconciliationTransitionCommand {
                tenant_id: lease.tenant_id,
                reconciliation_id: lease.reconciliation_id,
                expected_state: ReconciliationState::VerificationPending,
                expected_revision: current.revision,
                next_state,
                actor_principal_id: current.requested_by_principal_id,
                metadata: json!({"stage":if converged {"fresh_discovery_converged"} else {"fresh_discovery_conflict"},"verification":metadata}),
                links: ReconciliationLinks::default(),
            },
        ).await?;
        execute(
            &tx,
            "DELETE FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2 AND lease_owner=$3 AND lease_generation=$4 AND lease_until>clock_timestamp()",
            vec![lease.tenant_id.into(), lease.reconciliation_id.into(), lease.lease_owner.into(), lease.lease_generation.into()],
        ).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn schedule_retry(
        &self,
        lease: &ReadbackLease,
        reason: &str,
    ) -> Result<(), ReconciliationExecutionError> {
        let shift = lease.attempt_count.min(10) as u32;
        let delay_seconds = (1_i64 << shift).min(MAX_RETRY_SECONDS);
        execute(
            &self.db,
            "UPDATE reconciliation_verification_leases SET lease_owner=NULL,lease_until=NULL,next_attempt_at=clock_timestamp()+($5::text || ' seconds')::interval,last_error=$6,updated_at=clock_timestamp() WHERE tenant_id=$1 AND reconciliation_id=$2 AND lease_owner=$3 AND lease_generation=$4",
            vec![lease.tenant_id.into(), lease.reconciliation_id.into(), lease.lease_owner.into(), lease.lease_generation.into(), delay_seconds.into(), reason.chars().take(500).collect::<String>().into()],
        ).await?;
        Ok(())
    }
}

async fn interface_desired_state_matches(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    interface_id: Uuid,
    interface_name: &str,
    source_path: &str,
    source_desired_value: &JsonValue,
    source_observed_value: &JsonValue,
    desired_state: &JsonValue,
    observation: &JsonValue,
) -> Result<bool, ReconciliationExecutionError> {
    if source_path == "/network/mtu" {
        let desired = desired_state.pointer(source_path);
        let observed = observation.pointer(source_path);
        let matching = observation
            .get("interfaces")
            .and_then(JsonValue::as_array)
            .into_iter()
            .flatten()
            .filter(|item| item.get("name").and_then(JsonValue::as_str) == Some(interface_name))
            .collect::<Vec<_>>();
        let interface_mtu = (matching.len() == 1)
            .then(|| matching[0].get("mtu"))
            .flatten();
        return Ok(desired
            .and_then(JsonValue::as_u64)
            .is_some_and(|mtu| (576..=65_535).contains(&mtu))
            && desired == observed
            && desired == interface_mtu);
    }

    let Some(cidr) = crate::interface_address::cidr_from_desired_state_path(source_path) else {
        return Ok(false);
    };
    let Some(desired) = desired_state.pointer(source_path) else {
        return Ok(false);
    };
    let Some(source_desired) =
        crate::interface_address::AddressDesiredState::from_value(source_desired_value)
    else {
        return Ok(false);
    };
    let Some(source_observed) =
        crate::interface_address::AddressObservedState::from_value(source_observed_value)
    else {
        return Ok(false);
    };
    let expected_pair = matches!(
        (source_desired, source_observed),
        (
            crate::interface_address::AddressDesiredState::Static,
            crate::interface_address::AddressObservedState::Absent
        ) | (
            crate::interface_address::AddressDesiredState::Absent,
            crate::interface_address::AddressObservedState::Static
        )
    );
    if !expected_pair
        || crate::interface_address::AddressDesiredState::from_value(desired)
            != Some(source_desired)
    {
        return Ok(false);
    }
    let (observed_state, _) = crate::interface_address::resolve_interface_address_state(
        observation,
        interface_name,
        &cidr,
    )
    .map_err(|_| {
        ReconciliationExecutionError::Conflict(
            "fresh Observation address state is inconsistent with its raw Interface data",
        )
    })?;
    if observed_state != source_desired_observed_state(source_desired) {
        return Ok(false);
    }
    let assignment = crate::interface_address::resolve_managed_ipam_assignment(
        db,
        tenant_id,
        resource_id,
        interface_id,
        &cidr,
    )
    .await;
    Ok(assignment.is_ok_and(|assignment| assignment.cidr == cidr))
}

fn source_desired_observed_state(
    desired: crate::interface_address::AddressDesiredState,
) -> crate::interface_address::AddressObservedState {
    match desired {
        crate::interface_address::AddressDesiredState::Static => {
            crate::interface_address::AddressObservedState::Static
        }
        crate::interface_address::AddressDesiredState::Absent => {
            crate::interface_address::AddressObservedState::Absent
        }
    }
}

/// Recheck every mutable source of convergence evidence while holding the
/// final transaction locks. The external Discovery call happens before this
/// function, so Desired State, Authorization, Drift, Plan, and the selected
/// Observation are all re-read at the commit boundary.
async fn final_convergence_check(
    tx: &sea_orm::DatabaseTransaction,
    lease: &ReadbackLease,
    metadata: &JsonValue,
) -> Result<Option<&'static str>, ReconciliationExecutionError> {
    let Some(binding) = fetch_one::<VerificationFinalizeBinding>(
        tx,
        "SELECT binding.resource_id,binding.desired_state_id,binding.desired_state_version,binding.desired_state_digest, \
                binding.authorization_id,binding.authorization_fingerprint,binding.authorization_revision, \
                binding.interface_id,binding.interface_name,reconciliation.source_path, \
                reconciliation.desired_value AS source_desired_value,reconciliation.observed_value AS source_observed_value, \
                reconciliation.drift_candidate_id AS source_drift_id, \
                binding.operation_plan_id,binding.plan_digest,binding.preview_id,binding.preview_revision, \
                binding.plan_reconciliation_revision,reconciliation.status AS reconciliation_status, \
                reconciliation.revision AS reconciliation_revision,reconciliation.resource_id AS reconciliation_resource_id, \
                reconciliation.plan_id AS reconciliation_plan_id,reconciliation.plan_digest AS reconciliation_plan_digest, \
                reconciliation.work_plan_id AS reconciliation_work_plan_id, \
                reconciliation.work_plan_task_id AS reconciliation_task_id,reconciliation.job_id AS reconciliation_job_id \
         FROM reconciliation_work_plan_task_bindings binding \
         JOIN resource_reconciliations reconciliation ON reconciliation.tenant_id=binding.tenant_id \
           AND reconciliation.id=binding.reconciliation_id \
         WHERE binding.tenant_id=$1 AND binding.reconciliation_id=$2 \
         FOR UPDATE OF binding,reconciliation",
        vec![lease.tenant_id.into(), lease.reconciliation_id.into()],
    )
    .await?
    else {
        return Ok(Some("immutable WorkPlan Task binding is missing"));
    };

    if binding.reconciliation_status != ReconciliationState::VerificationPending.as_str()
        || binding.reconciliation_revision < binding.plan_reconciliation_revision + 3
        || binding.reconciliation_resource_id != binding.resource_id
        || binding.reconciliation_plan_id != Some(binding.operation_plan_id)
        || binding.reconciliation_plan_digest.as_deref() != Some(binding.plan_digest.as_str())
        || binding.reconciliation_work_plan_id.is_none()
        || binding.reconciliation_task_id.is_none()
        || binding.reconciliation_job_id.is_none()
    {
        return Ok(Some(
            "Reconciliation lifecycle links changed before convergence commit",
        ));
    }

    let plan: Option<VerificationPlanState> = fetch_one(
        tx,
        "SELECT status,plan_digest,preview_id,preview_revision FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![lease.tenant_id.into(), binding.operation_plan_id.into()],
    )
    .await?;
    let Some(plan) = plan else {
        return Ok(Some(
            "approved Operation Plan disappeared before convergence commit",
        ));
    };
    if !matches!(plan.status.as_str(), "applied" | "verified")
        || plan.plan_digest.as_deref() != Some(binding.plan_digest.as_str())
        || plan.preview_id != Some(binding.preview_id)
        || plan.preview_revision != binding.preview_revision
    {
        return Ok(Some(
            "approved Operation Plan or Preview changed before convergence commit",
        ));
    }

    let desired = resource_desired_state::Entity::find_by_id(binding.desired_state_id)
        .filter(resource_desired_state::Column::TenantId.eq(lease.tenant_id))
        .filter(resource_desired_state::Column::ResourceId.eq(binding.resource_id))
        .lock_exclusive()
        .one(tx)
        .await?;
    let Some(desired) = desired else {
        return Ok(Some("captured Desired State no longer exists"));
    };
    let desired_digest = reconciliation::digest_json(&desired.state)
        .map_err(ReconciliationExecutionError::Reconciliation)?;
    if desired.version != binding.desired_state_version
        || desired_digest != binding.desired_state_digest
    {
        return Ok(Some("Desired State changed before convergence commit"));
    }

    let interface_exists = fetch_one::<ExistsRow>(
        tx,
        "SELECT EXISTS(SELECT 1 FROM interfaces WHERE tenant_id=$1 AND resource_id=$2 AND id=$3 AND name=$4) AS exists",
        vec![lease.tenant_id.into(), binding.resource_id.into(), binding.interface_id.into(), binding.interface_name.clone().into()],
    )
    .await?;
    if !interface_exists.is_some_and(|row| row.exists) {
        return Ok(Some(
            "the approved Inventory interface identity changed before convergence commit",
        ));
    }

    let authorization = discovery_authorization::Entity::find_by_id(binding.authorization_id)
        .filter(discovery_authorization::Column::TenantId.eq(lease.tenant_id))
        .filter(discovery_authorization::Column::ResourceId.eq(binding.resource_id))
        .lock_exclusive()
        .one(tx)
        .await?;
    let Some(authorization) = authorization else {
        return Ok(Some("Discovery Authorization no longer exists"));
    };
    if !authorization.enabled
        || !authorization.read_allowed
        || !authorization.config_change_allowed
        || authorization.adapter_id != "linux-native"
        || authorization.updated_at != binding.authorization_revision
        || authorization
            .lease_until
            .is_some_and(|until| until > Utc::now())
        || authorization
            .target
            .get("interface")
            .and_then(JsonValue::as_str)
            != Some(binding.interface_name.as_str())
        || reconciliation::authorization_fingerprint(&authorization)
            .map_err(ReconciliationExecutionError::Reconciliation)?
            != binding.authorization_fingerprint
    {
        return Ok(Some(
            "Discovery Authorization changed or is running before convergence commit",
        ));
    }

    let drift = drift_candidate::Entity::find_by_id(binding.source_drift_id)
        .filter(drift_candidate::Column::TenantId.eq(lease.tenant_id))
        .filter(drift_candidate::Column::ResourceId.eq(binding.resource_id))
        .lock_exclusive()
        .one(tx)
        .await?;
    if !drift.is_some_and(|item| item.path == binding.source_path && item.status == "resolved") {
        return Ok(Some(
            "fresh Discovery has not resolved the source interface mutation Drift",
        ));
    }

    let observation_id = metadata
        .get("observation_id")
        .and_then(JsonValue::as_str)
        .and_then(|value| Uuid::parse_str(value).ok());
    let snapshot_id = metadata
        .get("snapshot_id")
        .and_then(JsonValue::as_str)
        .and_then(|value| Uuid::parse_str(value).ok());
    let (Some(observation_id), Some(snapshot_id)) = (observation_id, snapshot_id) else {
        return Ok(Some(
            "fresh Observation and Snapshot identities are missing",
        ));
    };
    let latest: Option<LatestObservation> = fetch_one(
        tx,
        "SELECT id,success,authorization_id,adapter_id,observed_at,received_at,normalized_data \
         FROM device_observations WHERE tenant_id=$1 AND resource_id=$2 AND authorization_id=$3 \
           AND success=true AND received_at>$4 AND observed_at>$4 \
         ORDER BY received_at DESC,observed_at DESC,id DESC LIMIT 1 FOR UPDATE",
        vec![
            lease.tenant_id.into(),
            binding.resource_id.into(),
            binding.authorization_id.into(),
            lease.verification_started_at.into(),
        ],
    )
    .await?;
    let Some(latest) = latest else {
        return Ok(Some(
            "no successful post-Apply Observation remains available",
        ));
    };
    if latest.id != observation_id
        || latest.adapter_id != "linux-native"
        || latest.authorization_id != binding.authorization_id
        || latest.received_at <= lease.verification_started_at
        || latest.observed_at <= lease.verification_started_at
    {
        return Ok(Some(
            "a newer or inconsistent Observation superseded the verified evidence",
        ));
    }
    let snapshot: Option<VerificationSnapshot> = fetch_one(
        tx,
        "SELECT id,normalized_data FROM device_snapshots WHERE tenant_id=$1 AND resource_id=$2 AND id=$3 AND observation_id=$4 FOR UPDATE",
        vec![lease.tenant_id.into(), binding.resource_id.into(), snapshot_id.into(), observation_id.into()],
    )
    .await?;
    let Some(snapshot) = snapshot else {
        return Ok(Some("post-Apply Observation Snapshot no longer exists"));
    };
    if snapshot.normalized_data != latest.normalized_data {
        return Ok(Some("post-Apply Observation and Snapshot content differ"));
    }

    let converged = interface_desired_state_matches(
        tx,
        lease.tenant_id,
        binding.resource_id,
        binding.interface_id,
        &binding.interface_name,
        &binding.source_path,
        &binding.source_desired_value,
        &binding.source_observed_value,
        &desired.state,
        &latest.normalized_data,
    )
    .await?;
    if !converged {
        return Ok(Some(
            "post-Apply interface state no longer matches the captured Desired State and managed IPAM Assignment",
        ));
    }

    Ok(None)
}
