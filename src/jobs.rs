//! PostgreSQL-backed Job execution primitives.
//!
//! Jobs use per-claim owner UUIDs plus monotonically increasing generations.
//! The database clock is authoritative, and every lease-sensitive write checks
//! ownership in the same transaction as the state change it protects.
//! Discovery Authorization scheduling intentionally remains on its existing
//! UUID-owner implementation until a separate migration can preserve its
//! observation/snapshot/drift transaction boundary.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tracing::{debug, warn};
use uuid::Uuid;

const MAX_KIND_LENGTH: usize = 100;
const MAX_IDEMPOTENCY_KEY_LENGTH: usize = 255;
const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
const MAX_RESULT_BYTES: usize = 64 * 1024;
const MAX_ERROR_CODE_LENGTH: usize = 100;
const MAX_ERROR_MESSAGE_LENGTH: usize = 2_000;
const MAX_CLAIM_SCAN: usize = 32;

#[derive(Debug)]
pub enum JobsError {
    Invalid(&'static str),
    NotFound,
    IdempotencyConflict,
    EventKeyConflict,
    LeaseLost,
    PermissionDenied,
    ResourceProtected(Uuid, String),
    Database(DbErr),
}

impl std::fmt::Display for JobsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => write!(formatter, "invalid Job operation: {message}"),
            Self::NotFound => formatter.write_str("Job or outbox event not found"),
            Self::IdempotencyConflict => {
                formatter.write_str("idempotency key was already used for a different Job")
            }
            Self::EventKeyConflict => {
                formatter.write_str("outbox event key was already used for a different event")
            }
            Self::LeaseLost => formatter.write_str("Job lease ownership was lost"),
            Self::PermissionDenied => {
                formatter.write_str("Policy denied Job execution for this Resource")
            }
            Self::ResourceProtected(resource_id, reason) => {
                write!(formatter, "Resource {resource_id} is protected: {reason}")
            }
            Self::Database(error) => write!(formatter, "database error: {error}"),
        }
    }
}

impl std::error::Error for JobsError {}

impl From<DbErr> for JobsError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

/// The replay contract is registered explicitly with every Job handler.
/// A Job's first claim persists this value so a later deployment cannot
/// silently loosen the safety policy for already-enqueued work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobRetrySafety {
    Idempotent,
    Reconcilable,
    NonReplayable,
}

impl JobRetrySafety {
    fn as_str(self) -> &'static str {
        match self {
            Self::Idempotent => "idempotent",
            Self::Reconcilable => "reconcilable",
            Self::NonReplayable => "non_replayable",
        }
    }

    fn parse(value: &str) -> Result<Self, JobsError> {
        match value {
            "idempotent" => Ok(Self::Idempotent),
            "reconcilable" => Ok(Self::Reconcilable),
            "non_replayable" => Ok(Self::NonReplayable),
            _ => Err(JobsError::Invalid(
                "unknown persisted Job retry safety policy",
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub enum IndeterminateDecision {
    /// A safe observation confirms that the external operation succeeded.
    ConfirmSucceeded { result: JsonValue },
    /// A reconciliation check confirms that the external operation did not run.
    ConfirmNotApplied,
    /// A human explicitly authorizes replay despite possible duplicate effects.
    AuthorizeReplay {
        acknowledge_duplicate_side_effect_risk: bool,
    },
    /// A human or trusted reconciliation confirms a final failure.
    ConfirmFailed { code: String, message: String },
}

#[derive(Debug, Clone)]
pub struct ResolveIndeterminateJob {
    pub actor_principal_id: Uuid,
    pub rationale: String,
    pub evidence: JsonValue,
    pub decision: IndeterminateDecision,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnqueueJob {
    pub kind: String,
    pub payload: JsonValue,
    pub idempotency_key: Option<String>,
    pub priority: i32,
    pub max_attempts: i16,
    pub available_at: Option<DateTime<Utc>>,
    pub requested_by_principal_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, FromQueryResult)]
pub struct JobRecord {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub kind: String,
    pub retry_safety: Option<String>,
    pub manual_retry_authorized: bool,
    pub payload: JsonValue,
    pub status: String,
    pub priority: i32,
    pub available_at: DateTime<Utc>,
    pub max_attempts: i16,
    pub attempts: i16,
    pub idempotency_key: Option<String>,
    pub requested_by_principal_id: Option<Uuid>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub lease_owner: Option<Uuid>,
    pub lease_until: Option<DateTime<Utc>>,
    pub generation: i64,
    pub result: Option<JsonValue>,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, FromQueryResult)]
pub struct JobAttemptRecord {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub job_id: Uuid,
    pub attempt_number: i16,
    pub lease_owner: Uuid,
    pub generation: i64,
    pub retry_safety: String,
    pub external_started_at: Option<DateTime<Utc>>,
    pub status: String,
    pub result: Option<JsonValue>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EnqueueResult {
    pub job: JobRecord,
    pub created: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancellationOutcome {
    CancelledBeforeStart,
    Requested,
    AlreadyRequested,
    IndeterminateRequiresResolution,
    AlreadyFinished,
}

/// A capability identifying one exact Job lease. Pass the generation to any
/// downstream system that supports fencing; owner UUID alone is not ordered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobLease {
    pub job_id: Uuid,
    pub tenant_id: Uuid,
    pub lease_owner: Uuid,
    pub generation: i64,
    pub attempt_number: i16,
    pub lease_until: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub lease: JobLease,
    pub kind: String,
    pub retry_safety: JobRetrySafety,
    pub payload: JsonValue,
    pub max_attempts: i16,
}

#[derive(Debug, Clone, FromQueryResult)]
pub struct OutboxEvent {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub event_key: String,
    pub event_type: String,
    pub aggregate_type: String,
    pub aggregate_id: Uuid,
    pub payload: JsonValue,
    pub attempts: i32,
    pub generation: i64,
    pub lease_owner: Uuid,
    pub lease_until: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct OutboxLease {
    pub event_id: Uuid,
    pub tenant_id: Uuid,
    pub lease_owner: Uuid,
    pub generation: i64,
    pub lease_until: DateTime<Utc>,
}

/// Insert an event in the caller's transaction. Reusing an event key is
/// idempotent only when the immutable event envelope is identical.
pub async fn append_outbox_event(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    event_key: &str,
    event_type: &str,
    aggregate_type: &str,
    aggregate_id: Uuid,
    payload: JsonValue,
) -> Result<(), JobsError> {
    validate_event_envelope(event_key, event_type, aggregate_type, &payload)?;
    let id = Uuid::new_v4();
    let inserted = execute(
        db,
        "INSERT INTO event_outbox \
         (id, tenant_id, event_key, event_type, aggregate_type, aggregate_id, payload) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (tenant_id, event_key) DO NOTHING",
        vec![
            id.into(),
            tenant_id.into(),
            event_key.to_owned().into(),
            event_type.to_owned().into(),
            aggregate_type.to_owned().into(),
            aggregate_id.into(),
            payload.clone().into(),
        ],
    )
    .await?;
    if inserted.rows_affected() == 1 {
        return Ok(());
    }

    let existing: Option<ExistingOutboxEnvelope> = fetch_one(
        db,
        "SELECT event_type, aggregate_type, aggregate_id, payload \
         FROM event_outbox WHERE tenant_id = $1 AND event_key = $2",
        vec![tenant_id.into(), event_key.to_owned().into()],
    )
    .await?;
    match existing {
        Some(existing)
            if existing.event_type == event_type
                && existing.aggregate_type == aggregate_type
                && existing.aggregate_id == aggregate_id
                && existing.payload == payload =>
        {
            Ok(())
        }
        _ => Err(JobsError::EventKeyConflict),
    }
}

#[derive(FromQueryResult)]
struct ExistingOutboxEnvelope {
    event_type: String,
    aggregate_type: String,
    aggregate_id: Uuid,
    payload: JsonValue,
}

/// Enqueue a Job and its `job.queued` event atomically.
pub async fn enqueue_job(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    input: EnqueueJob,
) -> Result<EnqueueResult, JobsError> {
    let transaction = db.begin().await?;
    let result = enqueue_job_in(&transaction, tenant_id, input).await?;
    transaction.commit().await?;
    Ok(result)
}

/// Transaction-aware variant for domain mutations that must commit with the
/// Job and outbox event as one unit.
pub async fn enqueue_job_in(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: EnqueueJob,
) -> Result<EnqueueResult, JobsError> {
    let input = validate_enqueue(input)?;
    let id = Uuid::new_v4();
    let inserted: Option<JobRecord> = fetch_one(
        db,
        "INSERT INTO jobs \
         (id, tenant_id, kind, payload, priority, available_at, max_attempts, \
          idempotency_key, requested_by_principal_id) \
         VALUES ($1, $2, $3, $4, $5, COALESCE($6, now()), $7, $8, $9) \
         ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING \
         RETURNING id, tenant_id, kind, retry_safety, manual_retry_authorized, payload, status, priority, available_at, max_attempts, \
                   attempts, idempotency_key, requested_by_principal_id, cancel_requested_at, \
                   lease_owner, lease_until, generation, result, last_error_code, last_error_message, \
                   created_at, updated_at, started_at, completed_at",
        vec![
            id.into(),
            tenant_id.into(),
            input.kind.clone().into(),
            input.payload.clone().into(),
            input.priority.into(),
            input.available_at.into(),
            input.max_attempts.into(),
            input.idempotency_key.clone().into(),
            input.requested_by_principal_id.into(),
        ],
    )
    .await?;

    if let Some(job) = inserted {
        append_job_event(
            db,
            &job,
            &format!("job:{}:queued", job.id),
            "job.queued",
            json!({ "job_id": job.id, "kind": job.kind, "status": "queued" }),
        )
        .await?;
        return Ok(EnqueueResult { job, created: true });
    }

    let Some(idempotency_key) = input.idempotency_key else {
        return Err(JobsError::Database(DbErr::Custom(
            "Job insert returned no row without an idempotency conflict".into(),
        )));
    };
    let existing: Option<JobRecord> = fetch_one(
        db,
        "SELECT id, tenant_id, kind, retry_safety, manual_retry_authorized, payload, status, priority, available_at, max_attempts, \
                attempts, idempotency_key, requested_by_principal_id, cancel_requested_at, \
                lease_owner, lease_until, generation, result, last_error_code, last_error_message, \
                created_at, updated_at, started_at, completed_at \
         FROM jobs WHERE tenant_id = $1 AND idempotency_key = $2 FOR UPDATE",
        vec![tenant_id.into(), idempotency_key.into()],
    )
    .await?;
    let Some(existing) = existing else {
        return Err(JobsError::NotFound);
    };
    if existing.kind != input.kind
        || existing.payload != input.payload
        || existing.priority != input.priority
        || existing.max_attempts != input.max_attempts
    {
        return Err(JobsError::IdempotencyConflict);
    }
    Ok(EnqueueResult {
        job: existing,
        created: false,
    })
}

pub async fn get_job(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    job_id: Uuid,
) -> Result<Option<JobRecord>, JobsError> {
    Ok(fetch_one(
        db,
        "SELECT id, tenant_id, kind, retry_safety, manual_retry_authorized, payload, status, priority, available_at, max_attempts, \
                attempts, idempotency_key, requested_by_principal_id, cancel_requested_at, \
                lease_owner, lease_until, generation, result, last_error_code, last_error_message, \
                created_at, updated_at, started_at, completed_at \
         FROM jobs WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?)
}

pub async fn list_job_attempts(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    job_id: Uuid,
    limit: u64,
) -> Result<Vec<JobAttemptRecord>, JobsError> {
    Ok(fetch_all(
        db,
        "SELECT id, tenant_id, job_id, attempt_number, lease_owner, generation, retry_safety, \
                external_started_at, status, result, error_code, error_message, started_at, finished_at \
         FROM job_attempts WHERE tenant_id = $1 AND job_id = $2 \
         ORDER BY attempt_number DESC LIMIT $3",
        vec![tenant_id.into(), job_id.into(), limit.clamp(1, 100).into()],
    )
    .await?)
}

#[derive(FromQueryResult)]
struct VerifiedOperationRecoveryCandidate {
    tenant_id: Uuid,
    job_id: Uuid,
    attempt_number: i16,
    generation: i64,
    lease_owner: Uuid,
    task_id: Uuid,
    work_plan_id: Uuid,
    resource_id: Uuid,
    operation_plan_id: Uuid,
    plan_digest: String,
    preview_id: Uuid,
    preview_revision: i64,
    interface_name: String,
    task_kind: String,
}

#[derive(FromQueryResult)]
struct VerifiedOperationRecoveryPlan {
    operation: String,
    status: String,
    plan_digest: Option<String>,
    preview_id: Option<Uuid>,
    preview_revision: i64,
}

#[derive(FromQueryResult)]
struct VerifiedOperationRecoveryRuns {
    apply_count: i64,
    apply_run_id: Option<Uuid>,
    verify_count: i64,
    verify_run_id: Option<Uuid>,
    unexpected_run_count: i64,
}

#[derive(FromQueryResult)]
struct VerifiedOperationRecoveryOwner {
    owner_kind: String,
    resource_id: Uuid,
    work_plan_id: Option<Uuid>,
    task_id: Option<Uuid>,
    job_attempt_number: Option<i16>,
    job_generation: Option<i64>,
    job_lease_owner: Option<Uuid>,
    state: String,
}

/// Recover a non-replayable Phase 3.3-E Job only when the persisted Operation
/// Runs prove that the exact current Attempt completed both Apply and Verify.
/// The immutable Job Attempt remains historical evidence of the lost lease.
/// The append-only Job resolution and outbox record the database-backed
/// recovery decision, and the normal WorkPlan projection schedules read-back.
pub(crate) async fn recover_verified_workplan_job_once(
    db: &DatabaseConnection,
) -> Result<bool, JobsError> {
    let tx = db.begin().await?;
    let candidate: Option<VerifiedOperationRecoveryCandidate> = fetch_one(
        &tx,
        "SELECT job.tenant_id,job.id AS job_id,job.attempts AS attempt_number,job.generation, \
                attempt.lease_owner,binding.task_id,binding.work_plan_id,binding.resource_id, \
                binding.operation_plan_id,binding.plan_digest,binding.preview_id,binding.preview_revision, \
                binding.interface_name,task.task_kind \
         FROM jobs job \
         JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id \
           AND attempt.attempt_number=job.attempts AND attempt.generation=job.generation \
           AND attempt.status IN ('indeterminate','lease_lost') AND attempt.external_started_at IS NOT NULL \
         JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id \
         JOIN reconciliation_work_plan_task_bindings binding ON binding.tenant_id=link.tenant_id \
           AND binding.work_plan_id=link.work_plan_id AND binding.task_id=link.task_id \
         JOIN resource_reconciliations reconciliation ON reconciliation.tenant_id=binding.tenant_id \
           AND reconciliation.id=binding.reconciliation_id AND reconciliation.job_id=job.id \
         JOIN work_plans work_plan ON work_plan.tenant_id=link.tenant_id AND work_plan.id=link.work_plan_id \
         JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id \
           AND task.id=link.task_id \
         WHERE job.status='indeterminate' AND job.kind IN ('resource.interface.mtu.set','resource.interface.address.mutate') \
           AND job.retry_safety='non_replayable' \
           AND reconciliation.status IN ('executing','indeterminate','verification_pending') \
           AND work_plan.status IN ('in_progress','verification') \
           AND task.status IN ('running','indeterminate') \
           AND task.task_type='automated' AND task.task_kind IN ('resource.interface.mtu.set','resource.interface.address.mutate') \
         ORDER BY job.updated_at,job.id \
         LIMIT 1 FOR UPDATE OF job,attempt SKIP LOCKED",
        vec![],
    )
    .await?;
    let Some(candidate) = candidate else {
        tx.commit().await?;
        return Ok(false);
    };

    // Match the ordinary Job-resolution lock order before inspecting the
    // linked Plan, Task and Resource execution ownership.
    let work_plan_locked: Option<RowId> = fetch_one(
        &tx,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![candidate.tenant_id.into(), candidate.work_plan_id.into()],
    )
    .await?;
    let task_locked: Option<RowId> = fetch_one(
        &tx,
        "SELECT id FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",
        vec![candidate.tenant_id.into(), candidate.work_plan_id.into(), candidate.task_id.into()],
    )
    .await?;
    let Some(_work_plan_locked) = work_plan_locked else {
        tx.rollback().await?;
        return Ok(false);
    };
    let Some(_task_locked) = task_locked else {
        tx.rollback().await?;
        return Ok(false);
    };

    let plan: Option<VerifiedOperationRecoveryPlan> = fetch_one(
        &tx,
        "SELECT operation,status,plan_digest,preview_id,preview_revision FROM operation_plans \
         WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![
            candidate.tenant_id.into(),
            candidate.operation_plan_id.into(),
        ],
    )
    .await?;
    let Some(plan) = plan else {
        tx.rollback().await?;
        return Ok(false);
    };
    if plan.operation != "configure-interface"
        || plan.status != "verified"
        || plan.plan_digest.as_deref() != Some(candidate.plan_digest.as_str())
        || plan.preview_id != Some(candidate.preview_id)
        || plan.preview_revision != candidate.preview_revision
    {
        tx.rollback().await?;
        return Ok(false);
    }

    let plan_resources: Vec<JobResolutionResource> = fetch_all(
        &tx,
        "SELECT resource_id FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2 ORDER BY resource_id FOR UPDATE",
        vec![candidate.tenant_id.into(), candidate.operation_plan_id.into()],
    )
    .await?;
    if plan_resources.len() != 1 || plan_resources[0].resource_id != candidate.resource_id {
        tx.rollback().await?;
        return Ok(false);
    }

    let runs: Option<VerifiedOperationRecoveryRuns> = fetch_one(
        &tx,
        "SELECT \
           count(*) FILTER (WHERE plan_id=$2 AND phase='apply' AND status='succeeded' AND external_started_at IS NOT NULL)::bigint AS apply_count, \
           (array_agg(id) FILTER (WHERE plan_id=$2 AND phase='apply' AND status='succeeded' AND external_started_at IS NOT NULL))[1] AS apply_run_id, \
           count(*) FILTER (WHERE plan_id=$2 AND phase='verify' AND status='succeeded' AND external_started_at IS NOT NULL)::bigint AS verify_count, \
           (array_agg(id) FILTER (WHERE plan_id=$2 AND phase='verify' AND status='succeeded' AND external_started_at IS NOT NULL))[1] AS verify_run_id, \
           count(*) FILTER (WHERE plan_id<>$2 OR phase NOT IN ('apply','verify') OR status<>'succeeded' \
             OR external_started_at IS NULL OR phase='rollback')::bigint AS unexpected_run_count \
         FROM operation_runs WHERE tenant_id=$1 AND job_id=$3 \
           AND job_attempt_number=$4 AND job_generation=$5 AND execution_origin='job'",
        vec![
            candidate.tenant_id.into(),
            candidate.operation_plan_id.into(),
            candidate.job_id.into(),
            candidate.attempt_number.into(),
            candidate.generation.into(),
        ],
    )
    .await?;
    let Some(runs) = runs else {
        tx.rollback().await?;
        return Ok(false);
    };
    if runs.apply_count != 1 || runs.verify_count != 1 || runs.unexpected_run_count != 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    let (Some(apply_run_id), Some(verify_run_id)) = (runs.apply_run_id, runs.verify_run_id) else {
        tx.rollback().await?;
        return Ok(false);
    };

    let owners: Vec<VerifiedOperationRecoveryOwner> = fetch_all(
        &tx,
        "SELECT owner_kind,resource_id,work_plan_id,task_id,job_attempt_number,job_generation,job_lease_owner,state \
         FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 \
           AND (owner_kind='job' OR owner_kind='operation') ORDER BY resource_id FOR UPDATE",
        vec![candidate.tenant_id.into(), candidate.job_id.into()],
    )
    .await?;
    if owners.len() != 1
        || owners[0].owner_kind != "job"
        || owners[0].resource_id != candidate.resource_id
        || owners[0].work_plan_id != Some(candidate.work_plan_id)
        || owners[0].task_id != Some(candidate.task_id)
        || owners[0].job_attempt_number != Some(candidate.attempt_number)
        || owners[0].job_generation != Some(candidate.generation)
        || owners[0].job_lease_owner != Some(candidate.lease_owner)
        || owners[0].state != "indeterminate"
    {
        tx.rollback().await?;
        return Ok(false);
    }

    let evidence = json!({
        "recovery":"operation_runs_verified",
        "task_kind":candidate.task_kind,
        "job_id":candidate.job_id,
        "attempt_number":candidate.attempt_number,
        "generation":candidate.generation,
        "operation_plan_id":candidate.operation_plan_id,
        "plan_digest":candidate.plan_digest,
        "apply_run_id":apply_run_id,
        "verify_run_id":verify_run_id,
        "resource_id":candidate.resource_id,
        "interface":candidate.interface_name,
        "resource_ownership_released_after_apply_verify":true
    });
    let result = json!({
        "operation":candidate.task_kind,
        "operation_plan_id":candidate.operation_plan_id,
        "plan_digest":candidate.plan_digest,
        "apply_run_id":apply_run_id,
        "verify_run_id":verify_run_id,
        "resource_id":candidate.resource_id,
        "interface":candidate.interface_name,
        "outcome":"apply_verified_readback_pending",
        "desired_state_verified":false,
        "readback_required":true,
        "recovered_from_operation_runs":true
    });
    let resolution_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO job_resolutions (id,tenant_id,job_id,actor_principal_id,decision,rationale,evidence,duplicate_side_effect_risk_acknowledged) \
         VALUES ($1,$2,$3,NULL,'operation_runs_verified',$4,$5,false)",
        vec![
            resolution_id.into(),
            candidate.tenant_id.into(),
            candidate.job_id.into(),
            "Both immutable Operation Runs prove successful Apply and Verify for the fenced non-replayable Job Attempt. Fresh Discovery read-back remains required.".into(),
            evidence.clone().into(),
        ],
    )
    .await?;
    let attempt = execute(
        &tx,
        "UPDATE jobs SET status='succeeded',result=$3,lease_owner=NULL,lease_until=NULL, \
                completed_at=clock_timestamp(),updated_at=clock_timestamp(),last_error_code=NULL,last_error_message=NULL \
         WHERE tenant_id=$1 AND id=$2 AND status='indeterminate' AND attempts=$4 AND generation=$5",
        vec![
            candidate.tenant_id.into(),
            candidate.job_id.into(),
            result.clone().into(),
            candidate.attempt_number.into(),
            candidate.generation.into(),
        ],
    )
    .await?;
    if attempt.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    let released_owner = execute(
        &tx,
        "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 \
           AND owner_kind='job' AND job_id=$3 AND job_attempt_number=$4 AND job_generation=$5 \
           AND job_lease_owner=$6 AND state='indeterminate'",
        vec![
            candidate.tenant_id.into(),
            candidate.resource_id.into(),
            candidate.job_id.into(),
            candidate.attempt_number.into(),
            candidate.generation.into(),
            candidate.lease_owner.into(),
        ],
    )
    .await?;
    if released_owner.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    crate::auth::append_audit(
        &tx,
        candidate.tenant_id,
        None,
        Some(candidate.resource_id),
        "job.recovered_from_verified_operation_runs",
        json!({"job_id":candidate.job_id,"resolution_id":resolution_id,"evidence":evidence}),
    )
    .await?;
    append_raw_job_event(
        &tx,
        candidate.tenant_id,
        candidate.job_id,
        &format!(
            "job:{}:reconciled:operations-verified:{}",
            candidate.job_id, candidate.generation
        ),
        "job.reconciled",
        json!({
            "job_id":candidate.job_id,
            "resolution_id":resolution_id,
            "decision":"operation_runs_verified",
            "status":"succeeded",
            "attempt_number":candidate.attempt_number,
            "generation":candidate.generation,
            "apply_run_id":apply_run_id,
            "verify_run_id":verify_run_id,
            "recovery_evidence":evidence
        }),
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Cancellation of queued work is immediate. Running handlers receive a
/// cooperative cancellation signal on their next worker heartbeat; the lease
/// remains held until the handler returns or expires.
pub async fn request_cancellation(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
) -> Result<CancellationOutcome, JobsError> {
    request_cancellation_inner(db, tenant_id, job_id, None).await
}

/// Request cancellation on behalf of an authenticated Principal. The state
/// change, Job event, and actor Audit record commit in one transaction.
pub async fn request_cancellation_by(
    db: &DatabaseConnection,
    context: &crate::auth::AuthContext,
    job_id: Uuid,
    reason: &str,
) -> Result<CancellationOutcome, JobsError> {
    let reason = reason.trim();
    if reason.is_empty() || reason.chars().count() > 2_000 {
        return Err(JobsError::Invalid(
            "cancellation reason must be 1-2000 characters",
        ));
    }
    request_cancellation_inner(
        db,
        context.tenant_id,
        job_id,
        Some((context.clone(), reason.to_owned())),
    )
    .await
}

async fn request_cancellation_inner(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
    actor: Option<(crate::auth::AuthContext, String)>,
) -> Result<CancellationOutcome, JobsError> {
    let transaction = db.begin().await?;
    let state: Option<CancelState> = fetch_one(
        &transaction,
        "SELECT job.status,job.cancel_requested_at, \
                COALESCE(attempt.external_started_at IS NOT NULL,false) AS external_operation_started \
         FROM jobs job \
         LEFT JOIN LATERAL ( \
             SELECT external_started_at FROM job_attempts \
              WHERE tenant_id=job.tenant_id AND job_id=job.id \
              ORDER BY attempt_number DESC LIMIT 1 \
         ) attempt ON true \
         WHERE job.tenant_id = $1 AND job.id = $2 FOR UPDATE OF job",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?;
    let Some(state) = state else {
        return Err(JobsError::NotFound);
    };
    if let Some((context, _)) = &actor {
        authorize_job_action(&transaction, context, job_id, "jobs:cancel").await?;
    }
    let outcome = match state.status.as_str() {
        "queued" | "retry_waiting" if state.external_operation_started => {
            execute(
                &transaction,
                "UPDATE jobs SET status='indeterminate',cancel_requested_at=COALESCE(cancel_requested_at,now()), \
                        manual_retry_authorized=false,lease_owner=NULL,lease_until=NULL, \
                        completed_at=NULL,updated_at=now(),last_error_code='external_outcome_unknown', \
                        last_error_message='Cancellation stopped further retries; the previous external result requires reconciliation' \
                 WHERE tenant_id=$1 AND id=$2 AND status IN ('queued','retry_waiting')",
                vec![tenant_id.into(), job_id.into()],
            )
            .await?;
            execute(
                &transaction,
                "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
                 WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2",
                vec![tenant_id.into(), job_id.into()],
            )
            .await?;
            append_raw_job_event(
                &transaction,
                tenant_id,
                job_id,
                &format!("job:{job_id}:indeterminate:cancel-after-external"),
                "job.indeterminate",
                json!({
                    "job_id":job_id,
                    "status":"indeterminate",
                    "reason":"cancellation_after_external_operation_start",
                    "external_operation_started":true
                }),
            )
            .await?;
            CancellationOutcome::IndeterminateRequiresResolution
        }
        "queued" | "retry_waiting" => {
            execute(
                &transaction,
                "UPDATE jobs SET status = 'cancelled', cancel_requested_at = now(), \
                        manual_retry_authorized = false, completed_at = now(), updated_at = now() \
                 WHERE tenant_id = $1 AND id = $2 AND status IN ('queued', 'retry_waiting')",
                vec![tenant_id.into(), job_id.into()],
            )
            .await?;
            append_raw_job_event(
                &transaction,
                tenant_id,
                job_id,
                &format!("job:{job_id}:cancelled"),
                "job.cancelled",
                json!({ "job_id": job_id, "status": "cancelled", "before_start": true }),
            )
            .await?;
            execute(
                &transaction,
                "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2",
                vec![tenant_id.into(), job_id.into()],
            )
            .await?;
            CancellationOutcome::CancelledBeforeStart
        }
        "running" if state.cancel_requested_at.is_some() => CancellationOutcome::AlreadyRequested,
        "running" => {
            execute(
                &transaction,
                "UPDATE jobs SET cancel_requested_at = now(), updated_at = now() \
                 WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
                   AND cancel_requested_at IS NULL",
                vec![tenant_id.into(), job_id.into()],
            )
            .await?;
            append_raw_job_event(
                &transaction,
                tenant_id,
                job_id,
                &format!("job:{job_id}:cancel-requested"),
                "job.cancel_requested",
                json!({ "job_id": job_id, "status": "running" }),
            )
            .await?;
            CancellationOutcome::Requested
        }
        "indeterminate" => CancellationOutcome::IndeterminateRequiresResolution,
        _ => CancellationOutcome::AlreadyFinished,
    };
    if let Some((context, reason)) = actor {
        let outcome_name = match outcome {
            CancellationOutcome::CancelledBeforeStart => "cancelled_before_start",
            CancellationOutcome::Requested => "requested",
            CancellationOutcome::AlreadyRequested => "already_requested",
            CancellationOutcome::IndeterminateRequiresResolution => {
                "indeterminate_requires_resolution"
            }
            CancellationOutcome::AlreadyFinished => "already_finished",
        };
        crate::auth::append_audit(
            &transaction,
            tenant_id,
            Some(context.principal_id),
            None,
            "jobs.cancellation_requested",
            json!({
                "job_id": job_id,
                "reason": reason,
                "outcome": outcome_name,
            }),
        )
        .await?;
    }
    transaction.commit().await?;
    Ok(outcome)
}

#[derive(FromQueryResult)]
struct CancelState {
    status: String,
    cancel_requested_at: Option<DateTime<Utc>>,
    external_operation_started: bool,
}

#[derive(FromQueryResult)]
struct WorkPlanJobScope {
    work_plan_id: Uuid,
}

#[derive(FromQueryResult)]
struct WorkPlanJobResource {
    resource_id: Uuid,
}

async fn authorize_job_action(
    db: &impl ConnectionTrait,
    context: &crate::auth::AuthContext,
    job_id: Uuid,
    action: &str,
) -> Result<(), JobsError> {
    let scope: Option<WorkPlanJobScope> = fetch_one(
        db,
        "SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![context.tenant_id.into(), job_id.into()],
    )
    .await?;
    let resources = if let Some(scope) = scope {
        fetch_all::<WorkPlanJobResource>(
            db,
            "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
            vec![context.tenant_id.into(), scope.work_plan_id.into()],
        )
        .await?
    } else {
        Vec::new()
    };
    if resources.is_empty() {
        if !crate::auth::authorize(db, context, action, None).await? {
            return Err(JobsError::PermissionDenied);
        }
    } else {
        for resource in resources {
            if !crate::auth::authorize(db, context, action, Some(resource.resource_id)).await? {
                return Err(JobsError::PermissionDenied);
            }
        }
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct IndeterminateJobState {
    status: String,
    retry_safety: Option<String>,
}

#[derive(FromQueryResult)]
struct JobResolutionAttempt {
    attempt_number: i16,
    generation: i64,
    lease_owner: Uuid,
}

#[derive(FromQueryResult)]
struct JobResolutionRun {
    id: Uuid,
    plan_id: Uuid,
    phase: String,
    status: String,
    external_started: bool,
}

#[derive(FromQueryResult)]
struct JobResolutionPlan {
    approval_required: bool,
    plan_digest: Option<String>,
}

#[derive(FromQueryResult)]
struct JobResolutionResource {
    resource_id: Uuid,
}

#[derive(FromQueryResult)]
struct JobResolutionOwner {
    resource_id: Uuid,
    owner_kind: String,
    state: String,
    ownership_generation: i64,
}

#[derive(FromQueryResult)]
struct JobRecoveryOwnerGeneration {
    resource_id: Uuid,
    owner_kind: String,
    state: String,
    ownership_generation: i64,
}

#[derive(FromQueryResult)]
struct JobResolutionMaintenance {
    id: Uuid,
}

#[derive(Clone, Copy)]
struct JobOperationResolutionContext<'a> {
    tenant_id: Uuid,
    job_id: Uuid,
    attempt_number: i16,
    generation: i64,
    lease_owner: Uuid,
    actor_principal_id: Uuid,
    actor: Option<&'a crate::auth::AuthContext>,
}

/// Resolve a Job-origin Operation Run in the same transaction as its Job.
/// A retry decision returns the same fenced Registry rows to the Job Attempt;
/// terminal decisions release them only after both immutable resolution
/// records and both state transitions have been written.
async fn resolve_linked_job_operation_in(
    transaction: &sea_orm::DatabaseTransaction,
    resolution: JobOperationResolutionContext<'_>,
    decision: &str,
    rationale: &str,
    evidence: &JsonValue,
) -> Result<bool, JobsError> {
    let JobOperationResolutionContext {
        tenant_id,
        job_id,
        attempt_number,
        generation,
        lease_owner,
        actor_principal_id,
        actor,
    } = resolution;
    let binding: Option<WorkPlanJobBinding> = fetch_one(
        transaction,
        "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![tenant_id.into(), job_id.into()],
    ).await?;
    if let Some(binding) = binding {
        if fetch_one::<RowId>(
            transaction,
            "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), binding.work_plan_id.into()],
        )
        .await?
        .is_none()
        {
            return Err(JobsError::Invalid(
                "linked WorkPlan no longer exists; Operation resolution is blocked",
            ));
        }
        let maintenance: Vec<JobResolutionMaintenance> = fetch_all(
            transaction,
            "SELECT m.id FROM maintenances m \
             JOIN protection_request_owners owner ON owner.tenant_id=m.tenant_id \
               AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id \
               AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.status IN ('active','interrupted') \
             ORDER BY m.resource_id,m.id FOR UPDATE OF m,owner,request",
            vec![tenant_id.into(), binding.work_plan_id.into()],
        )
        .await?;
        let _maintenance_root_ids = maintenance.iter().map(|row| row.id).collect::<Vec<_>>();
        if fetch_one::<RowId>(
            transaction,
            "SELECT id FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",
            vec![tenant_id.into(), binding.work_plan_id.into(), binding.task_id.into()],
        ).await?.is_none() {
            return Err(JobsError::Invalid("linked WorkPlan Task no longer exists; Operation resolution is blocked"));
        }
    }

    let latest_run: Option<JobResolutionRun> = fetch_one(
        transaction,
        "SELECT id,plan_id,phase,status,(external_started_at IS NOT NULL) AS external_started \
         FROM operation_runs WHERE tenant_id=$1 AND execution_origin='job' AND job_id=$2 \
           AND job_attempt_number=$3 AND job_generation=$4 ORDER BY started_at DESC,id DESC LIMIT 1",
        vec![tenant_id.into(), job_id.into(), attempt_number.into(), generation.into()],
    ).await?;
    let operation_owner_exists: Option<Exists> = fetch_one(
        transaction,
        "SELECT EXISTS(SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 \
           AND job_id=$2 AND owner_kind='operation') AS exists",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?;
    let has_operation_owner = operation_owner_exists.is_some_and(|row| row.exists);
    let Some(run) = latest_run else {
        if has_operation_owner {
            return Err(JobsError::Invalid(
                "Job has an Operation Resource owner without a linked Run; resolution is blocked",
            ));
        }
        return Ok(false);
    };
    if decision == "confirmed_not_applied" {
        let prior_side_effect: Option<Exists> = fetch_one(
            transaction,
            "SELECT EXISTS(SELECT 1 FROM operation_runs prior \
             WHERE prior.tenant_id=$1 AND prior.execution_origin='job' AND prior.job_id=$2 \
               AND prior.job_attempt_number=$3 AND prior.job_generation=$4 AND prior.id<>$5 \
               AND prior.phase IN ('apply','rollback') AND prior.external_started_at IS NOT NULL \
               AND NOT EXISTS (SELECT 1 FROM operation_run_resolutions resolution \
                 WHERE resolution.tenant_id=prior.tenant_id AND resolution.run_id=prior.id \
                   AND resolution.decision='confirmed_not_applied')) AS exists",
            vec![
                tenant_id.into(),
                job_id.into(),
                attempt_number.into(),
                generation.into(),
                run.id.into(),
            ],
        )
        .await?;
        if prior_side_effect.is_some_and(|row| row.exists) {
            return Err(JobsError::Invalid(
                "Job cannot be retried as not applied because an earlier Apply or Rollback in this Attempt crossed the external-effect boundary; resolve the overall Job outcome or explicitly authorize replay",
            ));
        }
        if !matches!(run.status.as_str(), "running" | "indeterminate")
            && run.external_started
            && matches!(run.phase.as_str(), "apply" | "rollback")
        {
            let explicitly_not_applied: Option<Exists> = fetch_one(
                transaction,
                "SELECT EXISTS(SELECT 1 FROM operation_run_resolutions \
                 WHERE tenant_id=$1 AND run_id=$2 AND decision='confirmed_not_applied') AS exists",
                vec![tenant_id.into(), run.id.into()],
            )
            .await?;
            if !explicitly_not_applied.is_some_and(|row| row.exists) {
                return Err(JobsError::Invalid(
                    "Job cannot be retried as not applied after a terminal Apply or Rollback crossed the external-effect boundary",
                ));
            }
        }
    }
    if !matches!(run.status.as_str(), "running" | "indeterminate") {
        if has_operation_owner {
            return Err(JobsError::Invalid(
                "terminal Operation Run still has a Resource owner; resolution is blocked",
            ));
        }
        return Ok(false);
    }
    if decision == "authorize_replay" {
        return Err(JobsError::Invalid(
            "explicit Job replay is blocked while a linked Operation Run remains unresolved; resolve its outcome first",
        ));
    }
    if run.status != "indeterminate" {
        return Err(JobsError::Invalid(
            "linked Operation Run is still active; lease recovery must fence it before human resolution",
        ));
    }
    if !run.external_started {
        return Err(JobsError::Invalid(
            "Operation Run is Indeterminate without its external-effect marker; automated resolution is blocked",
        ));
    }
    if !evidence.is_object() || *evidence == json!({}) {
        return Err(JobsError::Invalid(
            "resolving a Job-linked Operation Run requires non-empty JSON evidence",
        ));
    }

    // Lock Plan, then sorted Resource rows, then the Run and Registry rows.
    let plan: Option<JobResolutionPlan> = fetch_one(
        transaction,
        "SELECT approval_required,plan_digest FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), run.plan_id.into()],
    ).await?;
    let Some(plan) = plan else {
        return Err(JobsError::Invalid(
            "linked Operation Plan no longer exists; resolution is blocked",
        ));
    };
    let resource_rows: Vec<JobResolutionResource> = fetch_all(
        transaction,
        "SELECT resource_id FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2 ORDER BY resource_id",
        vec![tenant_id.into(), run.plan_id.into()],
    ).await?;
    let resource_ids = resource_rows
        .into_iter()
        .map(|row| row.resource_id)
        .collect::<Vec<_>>();
    if resource_ids.is_empty() || resource_ids.len() > 100 {
        return Err(JobsError::Invalid(
            "linked Operation Run has no valid bounded Resource set",
        ));
    }
    let _locked_resources: Vec<JobResolutionResource> = fetch_all(
        transaction,
        "SELECT id AS resource_id FROM resources WHERE tenant_id=$1 AND id=ANY($2) ORDER BY id FOR UPDATE",
        vec![tenant_id.into(), resource_ids.clone().into()],
    ).await?;
    let current: Option<JobResolutionRun> = fetch_one(
        transaction,
        "SELECT id,plan_id,phase,status,(external_started_at IS NOT NULL) AS external_started \
         FROM operation_runs WHERE tenant_id=$1 AND id=$2 AND plan_id=$3 \
           AND execution_origin='job' AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 FOR UPDATE",
        vec![tenant_id.into(), run.id.into(), run.plan_id.into(), job_id.into(), attempt_number.into(), generation.into()],
    ).await?;
    let Some(current) = current else {
        return Err(JobsError::Invalid(
            "linked Operation Run changed during resolution",
        ));
    };
    if current.status != "indeterminate" || !current.external_started {
        return Err(JobsError::Invalid(
            "linked Operation Run is no longer Indeterminate",
        ));
    }
    let owners: Vec<JobResolutionOwner> = fetch_all(
        transaction,
        "SELECT resource_id,owner_kind,state,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND operation_plan_id=$2 AND operation_run_id=$3 \
           AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 \
         ORDER BY resource_id FOR UPDATE",
        vec![
            tenant_id.into(),
            run.plan_id.into(),
            run.id.into(),
            job_id.into(),
            attempt_number.into(),
            generation.into(),
            lease_owner.into(),
        ],
    )
    .await?;
    if owners.len() != resource_ids.len()
        || owners
            .iter()
            .zip(resource_ids.iter())
            .any(|(owner, resource_id)| {
                owner.resource_id != *resource_id
                    || owner.owner_kind != "operation"
                    || owner.state != "indeterminate"
            })
    {
        return Err(JobsError::Invalid(
            "the complete Indeterminate Operation Resource ownership set could not be verified",
        ));
    }
    if let Some(actor) = actor {
        for resource_id in &resource_ids {
            if !crate::auth::authorize(transaction, actor, "operations:resolve", Some(*resource_id))
                .await?
            {
                return Err(JobsError::PermissionDenied);
            }
        }
        match crate::protection::ensure_action_allowed(
            transaction,
            tenant_id,
            &resource_ids,
            "operations:resolve",
        )
        .await
        {
            Ok(()) => {}
            Err(crate::operations::OperationsError::Protected(id, reason)) => {
                return Err(JobsError::ResourceProtected(id, reason));
            }
            Err(crate::operations::OperationsError::Database(error)) => {
                return Err(JobsError::Database(error));
            }
            Err(_) => {
                return Err(JobsError::Invalid(
                    "Protection denied Operations resolution",
                ));
            }
        }
    }

    let op_decision = match decision {
        "confirmed_succeeded" => "confirmed_succeeded",
        "confirmed_failed" => "confirmed_failed",
        "confirmed_not_applied" => "confirmed_not_applied",
        _ => {
            return Err(JobsError::Invalid(
                "unsupported Operation Run resolution decision",
            ));
        }
    };
    let operation_resolution_id = Uuid::new_v4();
    crate::operations::reconcile_device_agent_commands(
        transaction,
        tenant_id,
        run.id,
        &resource_ids,
        actor_principal_id,
        operation_resolution_id,
        op_decision,
        rationale,
        evidence,
    )
    .await
    .map_err(|error| match error {
        crate::operations::OperationsError::Database(error) => JobsError::Database(error),
        crate::operations::OperationsError::PermissionDenied => JobsError::PermissionDenied,
        crate::operations::OperationsError::Protected(resource_id, reason) => {
            JobsError::ResourceProtected(resource_id, reason)
        }
        crate::operations::OperationsError::NotFound => JobsError::NotFound,
        crate::operations::OperationsError::Invalid(message)
        | crate::operations::OperationsError::Conflict(message) => JobsError::Invalid(message),
        crate::operations::OperationsError::MissingCapability(_)
        | crate::operations::OperationsError::Adapter(_) => JobsError::Invalid(
            "Device Agent reconciliation could not safely complete for the linked Operation Run",
        ),
    })?;
    execute(
        transaction,
        "INSERT INTO operation_run_resolutions (id,tenant_id,run_id,actor_principal_id,decision,rationale,evidence) \
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![operation_resolution_id.into(), tenant_id.into(), run.id.into(), actor_principal_id.into(), op_decision.into(), rationale.to_owned().into(), evidence.clone().into()],
    ).await?;
    let resolved_status = if decision == "confirmed_succeeded" {
        "succeeded"
    } else {
        "failed"
    };
    let run_summary = format!(
        "Human Job resolution: {}",
        rationale.chars().take(1800).collect::<String>()
    );
    execute(
        transaction,
        "UPDATE operation_runs SET status=$3,summary=$4,error=CASE WHEN $3='failed' THEN $4 ELSE NULL END, \
                result=result||jsonb_build_object('human_resolution',jsonb_build_object('id',$5,'decision',$6,'evidence',$7)),completed_at=clock_timestamp() \
         WHERE tenant_id=$1 AND id=$2 AND status='indeterminate' AND external_started_at IS NOT NULL",
        vec![tenant_id.into(), run.id.into(), resolved_status.into(), run_summary.into(), operation_resolution_id.into(), op_decision.into(), evidence.clone().into()],
    ).await?;

    let plan_status = match (run.phase.as_str(), decision) {
        ("apply", "confirmed_succeeded") => Some("applied"),
        ("apply", "confirmed_failed") => Some("failed"),
        ("verify", "confirmed_succeeded") => Some("verified"),
        ("verify", "confirmed_failed") => Some("verification_failed"),
        ("rollback", "confirmed_succeeded") => Some("rolled_back"),
        ("rollback", "confirmed_failed") => Some("failed"),
        ("apply", "confirmed_not_applied") => {
            let current_digest = plan.plan_digest.as_deref().unwrap_or_default();
            let approval: Option<Exists> = fetch_one(
                transaction,
                "SELECT EXISTS(SELECT 1 FROM operation_approvals approval WHERE approval.tenant_id=$1 AND approval.plan_id=$2 \
                   AND approval.plan_digest=$3 AND approval.decision='approved' AND approval.invalidated_at IS NULL \
                   AND approval.preview_id=(SELECT preview_id FROM operation_plans WHERE tenant_id=$1 AND id=$2) \
                   AND approval.preview_revision=(SELECT preview_revision FROM operation_plans WHERE tenant_id=$1 AND id=$2) \
                   AND approval.expires_at>clock_timestamp() \
                   AND approval.expires_at<=(SELECT expires_at FROM operation_plans WHERE tenant_id=$1 AND id=$2) \
                   AND (SELECT expires_at FROM operation_plans WHERE tenant_id=$1 AND id=$2)>clock_timestamp() \
                   AND approval.approver_principal_id <> ( \
                     SELECT requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$4)) AS exists",
                vec![tenant_id.into(), run.plan_id.into(), current_digest.to_owned().into(), job_id.into()],
            ).await?;
            Some(
                if plan.approval_required && approval.is_some_and(|row| row.exists) {
                    "approved"
                } else if plan.approval_required {
                    "approval_required"
                } else {
                    "previewed"
                },
            )
        }
        _ => None,
    };
    if let Some(status) = plan_status {
        execute(
            transaction,
            "UPDATE operation_plans SET status=$3,last_error=CASE WHEN $3 IN ('failed','verification_failed') THEN $4 ELSE NULL END,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(), run.plan_id.into(), status.into(), rationale.to_owned().into()],
        ).await?;
    }

    if decision == "confirmed_not_applied" {
        let returned = execute(
            transaction,
            "UPDATE resource_execution_ownerships SET owner_kind='job',operation_plan_id=NULL,operation_run_id=NULL, \
                    ownership_generation=resource_execution_next_generation(tenant_id,resource_id), \
                    state='active',heartbeat_at=clock_timestamp(),lease_expires_at='infinity'::timestamptz \
             WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 \
               AND job_id=$3 AND job_attempt_number=$4 AND job_generation=$5 AND job_lease_owner=$6 AND state='indeterminate'",
            vec![tenant_id.into(), run.id.into(), job_id.into(), attempt_number.into(), generation.into(), lease_owner.into()],
        ).await?;
        if returned.rows_affected() as usize != resource_ids.len() {
            return Err(JobsError::Invalid(
                "Operation resolution could not return every Resource owner to the Job",
            ));
        }
    } else {
        let released = execute(
            transaction,
            "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 \
               AND job_id=$3 AND job_attempt_number=$4 AND job_generation=$5 AND job_lease_owner=$6 AND state='indeterminate'",
            vec![tenant_id.into(), run.id.into(), job_id.into(), attempt_number.into(), generation.into(), lease_owner.into()],
        ).await?;
        if released.rows_affected() as usize != resource_ids.len() {
            return Err(JobsError::Invalid(
                "Operation resolution could not release every Resource owner",
            ));
        }
    }
    let resource_ownership_generations = if decision == "confirmed_not_applied" {
        let current_owners: Vec<JobRecoveryOwnerGeneration> = fetch_all(
            transaction,
            "SELECT resource_id,owner_kind,state,ownership_generation FROM resource_execution_ownerships \
             WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_attempt_number=$3 \
               AND job_generation=$4 AND job_lease_owner=$5 ORDER BY resource_id",
            vec![tenant_id.into(), job_id.into(), attempt_number.into(), generation.into(), lease_owner.into()],
        ).await?;
        if current_owners.len() != resource_ids.len()
            || current_owners
                .iter()
                .map(|owner| owner.resource_id)
                .collect::<Vec<_>>()
                != resource_ids
        {
            return Err(JobsError::Invalid(
                "human resolution returned an incomplete Resource fencing generation set",
            ));
        }
        current_owners
            .into_iter()
            .map(|owner| {
                json!({
                    "resource_id": owner.resource_id,
                    "owner_kind": owner.owner_kind,
                    "state": owner.state,
                    "ownership_generation": owner.ownership_generation,
                })
            })
            .collect::<Vec<_>>()
    } else {
        owners
            .iter()
            .map(|owner| {
                json!({
                    "resource_id": owner.resource_id,
                    "owner_kind": owner.owner_kind,
                    "state_after_resolution": "released",
                    "ownership_generation": owner.ownership_generation,
                })
            })
            .collect::<Vec<_>>()
    };
    let payload = json!({
        "job_id": job_id,
        "attempt_number": attempt_number,
        "job_generation": generation,
        "plan_id": run.plan_id,
        "run_id": run.id,
        "operation_resolution_id": operation_resolution_id,
        "decision": op_decision,
        "run_status": resolved_status,
        "resource_ownership_returned_to_job": decision == "confirmed_not_applied",
        "resource_count": resource_ids.len(),
        "resource_ownership_generations": resource_ownership_generations,
    });
    crate::auth::append_audit(
        transaction,
        tenant_id,
        actor.map(|context| context.principal_id),
        resource_ids.first().copied(),
        "operations.job_run_indeterminate_resolved",
        payload.clone(),
    )
    .await?;
    append_outbox_event(
        transaction,
        tenant_id,
        &format!(
            "job:{}:operations-resolved:{}:{}",
            job_id, run.id, operation_resolution_id
        ),
        "job.operations_indeterminate_resolved",
        "job",
        job_id,
        payload,
    )
    .await?;
    Ok(true)
}

/// Resolve an indeterminate Job after a verified observation or explicit
/// human decision. The decision row, audit record, state change, and outbox
/// events commit atomically. A manual replay requires explicit risk acceptance.
pub async fn resolve_indeterminate_job(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
    resolution: ResolveIndeterminateJob,
) -> Result<JobRecord, JobsError> {
    resolve_indeterminate_job_inner(db, tenant_id, job_id, resolution, None).await
}

/// Resolve a WorkPlan-linked Job on behalf of an authenticated Principal.
/// Policy is rechecked in the same transaction as the resolution and Audit.
pub async fn resolve_indeterminate_job_by(
    db: &DatabaseConnection,
    context: &crate::auth::AuthContext,
    job_id: Uuid,
    resolution: ResolveIndeterminateJob,
) -> Result<JobRecord, JobsError> {
    if resolution.actor_principal_id != context.principal_id {
        return Err(JobsError::PermissionDenied);
    }
    resolve_indeterminate_job_inner(
        db,
        context.tenant_id,
        job_id,
        resolution,
        Some(context.clone()),
    )
    .await
}

async fn resolve_indeterminate_job_inner(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
    resolution: ResolveIndeterminateJob,
    actor: Option<crate::auth::AuthContext>,
) -> Result<JobRecord, JobsError> {
    let rationale = bounded_text(&resolution.rationale, 2_000, "");
    if rationale.is_empty() {
        return Err(JobsError::Invalid("resolution rationale is required"));
    }
    if !resolution.evidence.is_object()
        || serde_json::to_vec(&resolution.evidence)
            .map_or(true, |bytes| bytes.len() > MAX_RESULT_BYTES)
        || contains_sensitive_key(&resolution.evidence)
    {
        return Err(JobsError::Invalid(
            "resolution evidence must be a safe JSON object up to 64 KiB",
        ));
    }

    let (decision, new_status, result, error, risk_acknowledged, authorize_retry) = match resolution
        .decision
    {
        IndeterminateDecision::ConfirmSucceeded { result } => {
            validate_result(&result)?;
            (
                "confirmed_succeeded",
                "succeeded",
                Some(result),
                None,
                false,
                false,
            )
        }
        IndeterminateDecision::ConfirmNotApplied => (
            "confirmed_not_applied",
            "retry_waiting",
            None,
            None,
            false,
            true,
        ),
        IndeterminateDecision::AuthorizeReplay {
            acknowledge_duplicate_side_effect_risk,
        } => {
            if !acknowledge_duplicate_side_effect_risk {
                return Err(JobsError::Invalid(
                    "manual replay requires explicit duplicate-side-effect risk acknowledgement",
                ));
            }
            ("authorize_replay", "retry_waiting", None, None, true, true)
        }
        IndeterminateDecision::ConfirmFailed { code, message } => {
            let error = sanitize_execution_error(JobExecutionError::new(code, message, false));
            (
                "confirmed_failed",
                "failed",
                None,
                Some(error),
                false,
                false,
            )
        }
    };

    let transaction = db.begin().await?;
    let prelock_binding: Option<WorkPlanJobBinding> = fetch_one(
        &transaction,
        "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![tenant_id.into(), job_id.into()],
    ).await?;
    // Job Recovery locks the Job before fencing its linked Operation and
    // Resource owners. Resolution must take the same first lock; otherwise
    // a Task lock held here can deadlock Recovery's Job -> owner transition.
    let Some(state): Option<IndeterminateJobState> = fetch_one(
        &transaction,
        "SELECT status, retry_safety FROM jobs WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?
    else {
        transaction.rollback().await?;
        return Err(JobsError::NotFound);
    };
    if let Some(binding) = prelock_binding {
        if fetch_one::<RowId>(
            &transaction,
            "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), binding.work_plan_id.into()],
        )
        .await?
        .is_none()
        {
            return Err(JobsError::Invalid(
                "linked WorkPlan no longer exists; resolution is blocked",
            ));
        }
        let _maintenance_roots: Vec<JobResolutionMaintenance> = fetch_all(
            &transaction,
            "SELECT m.id FROM maintenances m \
             JOIN protection_request_owners owner ON owner.tenant_id=m.tenant_id \
               AND owner.maintenance_owner_root_id=m.id AND owner.owner_kind='maintenance' \
             JOIN protection_requests request ON request.tenant_id=owner.tenant_id \
               AND request.id=owner.protection_request_id \
             WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.status IN ('active','interrupted') \
             ORDER BY m.resource_id,m.id FOR UPDATE OF m,owner,request",
            vec![tenant_id.into(), binding.work_plan_id.into()],
        )
        .await?;
        if fetch_one::<RowId>(
            &transaction,
            "SELECT id FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",
            vec![tenant_id.into(), binding.work_plan_id.into(), binding.task_id.into()],
        ).await?.is_none() {
            return Err(JobsError::Invalid("linked WorkPlan Task no longer exists; resolution is blocked"));
        }
    }
    if let Some(context) = &actor {
        authorize_job_action(&transaction, context, job_id, "jobs:resolve").await?;
    }
    if state.status != "indeterminate" || state.retry_safety.is_none() {
        transaction.rollback().await?;
        return Err(JobsError::Invalid(
            "only an indeterminate Job with a frozen retry policy can be resolved",
        ));
    }
    let attempt: Option<JobResolutionAttempt> = fetch_one(
        &transaction,
        "SELECT attempt_number,generation,lease_owner FROM job_attempts \
         WHERE tenant_id=$1 AND job_id=$2 ORDER BY attempt_number DESC LIMIT 1 FOR UPDATE",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?;
    let attempt = attempt.ok_or(JobsError::Invalid(
        "Indeterminate Job has no persisted Attempt to resolve",
    ))?;
    resolve_linked_job_operation_in(
        &transaction,
        JobOperationResolutionContext {
            tenant_id,
            job_id,
            attempt_number: attempt.attempt_number,
            generation: attempt.generation,
            lease_owner: attempt.lease_owner,
            actor_principal_id: resolution.actor_principal_id,
            actor: actor.as_ref(),
        },
        decision,
        &rationale,
        &resolution.evidence,
    )
    .await?;

    let retry_safety = JobRetrySafety::parse(state.retry_safety.as_deref().unwrap_or_default())?;
    let resolution_id = Uuid::new_v4();
    execute(
        &transaction,
        "INSERT INTO job_resolutions \
         (id, tenant_id, job_id, actor_principal_id, decision, rationale, evidence, duplicate_side_effect_risk_acknowledged) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        vec![
            resolution_id.into(),
            tenant_id.into(),
            job_id.into(),
            resolution.actor_principal_id.into(),
            decision.into(),
            rationale.clone().into(),
            resolution.evidence.clone().into(),
            risk_acknowledged.into(),
        ],
    )
    .await?;

    let (error_code, error_message) = error
        .as_ref()
        .map(|error| (Some(error.code.as_str()), Some(error.message.as_str())))
        .unwrap_or((None, None));
    execute(
        &transaction,
        "UPDATE jobs SET status = $3, result = $4, available_at = CASE WHEN $3 = 'retry_waiting' THEN now() ELSE available_at END, \
                manual_retry_authorized = $5, lease_owner = NULL, lease_until = NULL, \
                cancel_requested_at = CASE WHEN $3 = 'retry_waiting' THEN NULL ELSE cancel_requested_at END, \
                completed_at = CASE WHEN $3 IN ('succeeded', 'failed') THEN now() ELSE NULL END, \
                updated_at = now(), last_error_code = $6, last_error_message = $7 \
         WHERE tenant_id = $1 AND id = $2 AND status = 'indeterminate'",
        vec![
            tenant_id.into(),
            job_id.into(),
            new_status.into(),
            result.clone().into(),
            authorize_retry.into(),
            error_code.into(),
            error_message.into(),
        ],
    )
    .await?;

    // Terminal reconciliation releases the Resource lease. Explicit replay
    // keeps it fenced until the next attempt revalidates and transfers it.
    if authorize_retry {
        execute(
            &transaction,
            "UPDATE resource_execution_ownerships SET state='active',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
             WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_attempt_number=$3 \
               AND job_generation=$4 AND job_lease_owner=$5",
            vec![tenant_id.into(), job_id.into(), attempt.attempt_number.into(), attempt.generation.into(), attempt.lease_owner.into()],
        )
        .await?;
    } else {
        execute(
            &transaction,
            "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 \
               AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
            vec![tenant_id.into(), job_id.into(), attempt.attempt_number.into(), attempt.generation.into(), attempt.lease_owner.into()],
        )
        .await?;
    }

    crate::auth::append_audit(
        &transaction,
        tenant_id,
        Some(resolution.actor_principal_id),
        None,
        "job.indeterminate_resolved",
        json!({
            "job_id": job_id,
            "resolution_id": resolution_id,
            "decision": decision,
            "retry_safety": retry_safety.as_str(),
            "duplicate_side_effect_risk_acknowledged": risk_acknowledged,
        }),
    )
    .await?;

    append_raw_job_event(
        &transaction,
        tenant_id,
        job_id,
        &format!("job:{job_id}:reconciled:{resolution_id}"),
        "job.reconciled",
        json!({
            "job_id": job_id,
            "resolution_id": resolution_id,
            "decision": decision,
            "status": new_status,
            "retry_safety": retry_safety.as_str(),
            "duplicate_side_effect_risk_acknowledged": risk_acknowledged,
        }),
    )
    .await?;
    if authorize_retry {
        append_raw_job_event(
            &transaction,
            tenant_id,
            job_id,
            &format!("job:{job_id}:retry-scheduled:resolution:{resolution_id}"),
            "job.retry_scheduled",
            json!({
                "job_id": job_id,
                "resolution_id": resolution_id,
                "reason": decision,
                "explicit_retry_approved": true,
                "duplicate_side_effect_risk_acknowledged": risk_acknowledged,
            }),
        )
        .await?;
    }

    let job: Option<JobRecord> = fetch_one(
        &transaction,
        "SELECT id, tenant_id, kind, retry_safety, manual_retry_authorized, payload, status, priority, available_at, max_attempts, \
                attempts, idempotency_key, requested_by_principal_id, cancel_requested_at, \
                lease_owner, lease_until, generation, result, last_error_code, last_error_message, \
                created_at, updated_at, started_at, completed_at \
         FROM jobs WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?;
    let Some(job) = job else {
        transaction.rollback().await?;
        return Err(JobsError::NotFound);
    };
    transaction.commit().await?;
    Ok(job)
}

/// Record a consumer receipt in the caller's transaction, alongside the
/// consumer's own database effects. `false` means this event was already
/// applied by this consumer and its effects must not be repeated.
pub async fn record_outbox_consumption(
    db: &sea_orm::DatabaseTransaction,
    tenant_id: Uuid,
    event_id: Uuid,
    consumer_name: &str,
) -> Result<bool, JobsError> {
    let consumer_name = consumer_name.trim();
    if consumer_name.is_empty() || consumer_name.len() > 150 {
        return Err(JobsError::Invalid("consumer name must be 1-150 bytes"));
    }
    let inserted = execute(
        db,
        "INSERT INTO event_consumer_receipts (id, tenant_id, event_id, consumer_name) \
         VALUES ($1, $2, $3, $4) ON CONFLICT (tenant_id, consumer_name, event_id) DO NOTHING",
        vec![
            Uuid::new_v4().into(),
            tenant_id.into(),
            event_id.into(),
            consumer_name.to_owned().into(),
        ],
    )
    .await?;
    Ok(inserted.rows_affected() == 1)
}

#[derive(Debug, Clone)]
pub struct JobExecutionError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl JobExecutionError {
    pub fn new(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable,
        }
    }
}

#[derive(Debug, Clone)]
pub enum JobHandlerError {
    Failed(JobExecutionError),
    /// A handler completed an approved compensating Rollback. The Worker
    /// still verifies the linked Apply / Verify / Rollback records in the
    /// database before committing this as a known failed Job.
    FailedAfterCompensation(JobExecutionError),
    Cancelled {
        reason: String,
    },
}

impl From<JobExecutionError> for JobHandlerError {
    fn from(error: JobExecutionError) -> Self {
        Self::Failed(error)
    }
}

#[derive(Clone)]
pub struct JobContext {
    db: DatabaseConnection,
    lease: JobLease,
    retry_safety: JobRetrySafety,
    cancellation: watch::Receiver<bool>,
}

impl JobContext {
    pub fn lease(&self) -> &JobLease {
        &self.lease
    }

    pub fn retry_safety(&self) -> JobRetrySafety {
        self.retry_safety
    }

    /// Persist the external-effect boundary before issuing a non-transactional
    /// external command. If this marker exists after a crash, the outcome is
    /// treated as uncertain unless the kind is explicitly idempotent.
    pub async fn begin_external_operation(&self) -> Result<(), JobsError> {
        let transaction = self.db.begin().await?;
        let claim = lock_current_claim(&transaction, &self.lease)
            .await?
            .ok_or(JobsError::LeaseLost)?;
        if claim.cancel_requested {
            return Err(JobsError::Invalid(
                "Job cancellation was requested before its external operation started",
            ));
        }
        // Resource-scoped WorkPlan Jobs must declare targets at the effect boundary.
        let binding: Option<WorkPlanJobBinding> = fetch_one(
            &transaction,
            "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![self.lease.tenant_id.into(), self.lease.job_id.into()],
        )
        .await?;
        if let Some(binding) = binding {
            let eligibility: Option<WorkPlanTaskEligibility> = fetch_one(
                &transaction,
                "SELECT plan.status AS work_plan_status,task.status AS task_status,task.task_type FROM work_plans plan JOIN work_plan_tasks task ON task.tenant_id=plan.tenant_id AND task.work_plan_id=plan.id WHERE plan.tenant_id=$1 AND plan.id=$2 AND task.id=$3 FOR UPDATE OF plan,task",
                vec![
                    self.lease.tenant_id.into(),
                    binding.work_plan_id.into(),
                    binding.task_id.into(),
                ],
            )
            .await?;
            if !eligibility.is_some_and(|state| {
                matches!(
                    state.work_plan_status.as_str(),
                    "in_progress" | "verification"
                ) && state.task_status == "running"
                    && state.task_type == "automated"
            }) {
                return Err(JobsError::Invalid(
                    "WorkPlan or Automated Task is no longer eligible for execution",
                ));
            }
            let has_targets: Option<Exists> = fetch_one(
                &transaction,
                "SELECT EXISTS(SELECT 1 FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2) AS exists",
                vec![self.lease.tenant_id.into(), binding.work_plan_id.into()],
            )
            .await?;
            if has_targets.is_some_and(|row| row.exists) {
                return Err(JobsError::Invalid(
                    "WorkPlan Jobs with Resource targets must use begin_external_operation_for_resources",
                ));
            }
            let principal: JobPrincipal = fetch_one(
                &transaction,
                "SELECT kind,is_system_admin FROM principals WHERE tenant_id=$1 AND id=$2",
                vec![
                    self.lease.tenant_id.into(),
                    binding.requested_by_principal_id.into(),
                ],
            )
            .await?
            .ok_or(JobsError::PermissionDenied)?;
            if !crate::auth::authorize_principal(
                &transaction,
                self.lease.tenant_id,
                binding.requested_by_principal_id,
                &principal.kind,
                principal.is_system_admin,
                "jobs:execute",
                None,
            )
            .await?
            {
                return Err(JobsError::PermissionDenied);
            }
        }
        let updated = execute(
            &transaction,
            "UPDATE job_attempts SET external_started_at = COALESCE(external_started_at, now()) \
             WHERE tenant_id = $1 AND job_id = $2 AND attempt_number = $3 \
               AND lease_owner = $4 AND generation = $5 AND status = 'running' \
               AND EXISTS (SELECT 1 FROM jobs job WHERE job.tenant_id = $1 AND job.id = $2 \
                    AND job.status = 'running' AND job.lease_owner = $4 \
                    AND job.generation = $5 AND job.lease_until > now())",
            vec![
                self.lease.tenant_id.into(),
                self.lease.job_id.into(),
                self.lease.attempt_number.into(),
                self.lease.lease_owner.into(),
                self.lease.generation.into(),
            ],
        )
        .await?;
        if updated.rows_affected() != 1 {
            transaction.rollback().await?;
            return Err(JobsError::LeaseLost);
        }
        transaction.commit().await?;
        Ok(())
    }

    /// Acquire the WorkPlan Task's Resource leases and record the external
    /// start marker in one transaction. This is the required entry point for
    /// handlers that mutate a Resource outside Operations Apply.
    pub async fn begin_external_operation_for_resources(
        &self,
        resource_ids: &[Uuid],
    ) -> Result<(), JobsError> {
        acquire_work_plan_resources(&self.db, &self.lease, resource_ids, true).await
    }

    /// Reserve every WorkPlan target Resource for an ensuing Operations Plan.
    /// This creates the Job-owned Registry rows without marking an external
    /// effect. `operations::*_plan_for_job` atomically transfers those rows to
    /// its Run immediately before the Apply / Verify / Rollback phase.
    pub async fn reserve_resources_for_operations(
        &self,
        resource_ids: &[Uuid],
    ) -> Result<(), JobsError> {
        acquire_work_plan_resources(&self.db, &self.lease, resource_ids, false).await
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancellation.borrow()
    }

    pub async fn cancelled(&self) {
        let mut receiver = self.cancellation.clone();
        if *receiver.borrow() {
            return;
        }
        let _ = receiver.changed().await;
    }

    /// Revalidate the exact lease before a handler performs a consequential
    /// external action. This does not make a non-fencing device transactional.
    pub async fn ensure_lease_current(&self) -> Result<(), JobsError> {
        if lease_is_current(&self.db, &self.lease).await? {
            Ok(())
        } else {
            Err(JobsError::LeaseLost)
        }
    }
}

#[derive(FromQueryResult)]
struct WorkPlanJobBinding {
    work_plan_id: Uuid,
    task_id: Uuid,
    requested_by_principal_id: Uuid,
}

#[derive(FromQueryResult)]
struct WorkPlanTaskEligibility {
    work_plan_status: String,
    task_status: String,
    task_type: String,
}

#[derive(FromQueryResult)]
struct WorkPlanTaskState {
    status: String,
    task_type: String,
}

#[derive(FromQueryResult)]
struct JobPrincipal {
    kind: String,
    is_system_admin: bool,
}

#[derive(FromQueryResult)]
struct Exists {
    exists: bool,
}

#[derive(FromQueryResult)]
struct RowId {
    id: Uuid,
}

async fn acquire_work_plan_resources(
    db: &DatabaseConnection,
    lease: &JobLease,
    resource_ids: &[Uuid],
    mark_external: bool,
) -> Result<(), JobsError> {
    let mut resources = resource_ids.to_vec();
    resources.sort_unstable();
    resources.dedup();
    if resources.is_empty() || resources.len() > 100 {
        return Err(JobsError::Invalid(
            "Resource-mutating WorkPlan Jobs require 1-100 distinct Resource IDs",
        ));
    }

    let transaction = db.begin().await?;
    let binding: WorkPlanJobBinding = fetch_one(
        &transaction,
        "SELECT work_plan_id,task_id,requested_by_principal_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
        vec![lease.tenant_id.into(), lease.job_id.into()],
    )
    .await?
    .ok_or(JobsError::Invalid(
        "Resource-scoped execution requires a WorkPlan Task Job link",
    ))?;
    // Match peer Recovery's Job-first lock order. A Worker must not hold
    // WorkPlan rows while waiting for Recovery to finish fencing this Job.
    let claim = lock_current_claim(&transaction, lease)
        .await?
        .ok_or(JobsError::LeaseLost)?;
    if claim.cancel_requested {
        return Err(JobsError::Invalid(
            "Job cancellation was requested before its external operation started",
        ));
    }
    let plan: Option<RowId> = fetch_one(
        &transaction,
        "SELECT id FROM work_plans WHERE tenant_id=$1 AND id=$2 AND status IN ('in_progress','verification') FOR UPDATE",
        vec![lease.tenant_id.into(), binding.work_plan_id.into()],
    )
    .await?;
    let task: Option<WorkPlanTaskState> = fetch_one(
        &transaction,
        "SELECT status,task_type FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND id=$3 FOR UPDATE",
        vec![lease.tenant_id.into(), binding.work_plan_id.into(), binding.task_id.into()],
    )
    .await?;
    if plan.map(|row| row.id).is_none()
        || !task.is_some_and(|row| row.status == "running" && row.task_type == "automated")
    {
        return Err(JobsError::Invalid(
            "WorkPlan or Automated Task is no longer eligible for execution",
        ));
    }

    let work_plan_targets: Vec<WorkPlanJobResource> = fetch_all(
        &transaction,
        "SELECT resource_id FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 ORDER BY resource_id",
        vec![lease.tenant_id.into(), binding.work_plan_id.into()],
    )
    .await?;
    let expected_resources = work_plan_targets
        .into_iter()
        .map(|target| target.resource_id)
        .collect::<Vec<_>>();
    if expected_resources != resources {
        return Err(JobsError::Invalid(
            "Resource-scoped execution must lock and check every WorkPlan target Resource",
        ));
    }

    let principal: JobPrincipal = fetch_one(
        &transaction,
        "SELECT kind,is_system_admin FROM principals WHERE tenant_id=$1 AND id=$2",
        vec![
            lease.tenant_id.into(),
            binding.requested_by_principal_id.into(),
        ],
    )
    .await?
    .ok_or(JobsError::PermissionDenied)?;
    for resource_id in &resources {
        let target: Option<Exists> = fetch_one(
            &transaction,
            "SELECT EXISTS(SELECT 1 FROM work_plan_resource_targets WHERE tenant_id=$1 AND work_plan_id=$2 AND resource_id=$3) AS exists",
            vec![lease.tenant_id.into(), binding.work_plan_id.into(), (*resource_id).into()],
        )
        .await?;
        if !target.is_some_and(|row| row.exists) {
            return Err(JobsError::Invalid("Job Resource is not a WorkPlan target"));
        }
        if !crate::auth::authorize_principal(
            &transaction,
            lease.tenant_id,
            binding.requested_by_principal_id,
            &principal.kind,
            principal.is_system_admin,
            "jobs:execute",
            Some(*resource_id),
        )
        .await?
        {
            return Err(JobsError::PermissionDenied);
        }
        let resource: Option<RowId> = fetch_one(
            &transaction,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![lease.tenant_id.into(), (*resource_id).into()],
        )
        .await?;
        if resource.is_none() {
            return Err(JobsError::Invalid("Job Resource no longer exists"));
        }
    }

    for resource_id in &resources {
        let maintenance: Option<Exists> = fetch_one(
            &transaction,
            "SELECT EXISTS(SELECT 1 FROM maintenances m JOIN protection_request_owners o ON o.tenant_id=m.tenant_id AND o.maintenance_owner_root_id=m.id AND o.owner_kind='maintenance' JOIN protection_requests r ON r.tenant_id=o.tenant_id AND r.id=o.protection_request_id WHERE m.tenant_id=$1 AND m.work_plan_id=$2 AND m.resource_id=$3 AND m.status='active' AND r.status='active' AND r.effective_from<=clock_timestamp() AND (r.expires_at IS NULL OR r.expires_at>clock_timestamp())) AS exists",
            vec![lease.tenant_id.into(), binding.work_plan_id.into(), (*resource_id).into()],
        )
        .await?;
        let action = if maintenance.is_some_and(|row| row.exists) {
            "maintenance:execute"
        } else {
            "jobs:execute"
        };
        match crate::protection::ensure_action_allowed(
            &transaction,
            lease.tenant_id,
            &[*resource_id],
            action,
        )
        .await
        {
            Ok(()) => {}
            Err(crate::operations::OperationsError::Protected(id, reason)) => {
                return Err(JobsError::ResourceProtected(id, reason));
            }
            Err(crate::operations::OperationsError::Database(error)) => {
                return Err(JobsError::Database(error));
            }
            Err(_) => return Err(JobsError::Invalid("Protection denied Job execution")),
        }
        let operation_lock: Option<Exists> = fetch_one(
            &transaction,
            "SELECT EXISTS(SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='operation') AS exists",
            vec![lease.tenant_id.into(), (*resource_id).into()],
        )
        .await?;
        if operation_lock.is_some_and(|row| row.exists) {
            return Err(JobsError::Invalid(
                "an Operation currently holds this Resource",
            ));
        }
        // The external-effect marker and Resource lease commit together. Keep
        // the Resource fenced even if this Worker's Job lease expires before
        // another Worker can classify the old attempt. A live Worker renewal
        // replaces infinity with its renewed Job lease; a crash leaves the
        // Resource protected until reconciliation or a safe new attempt.
        let inserted = execute(
            &transaction,
            "INSERT INTO resource_execution_ownerships (tenant_id,resource_id,owner_kind,job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,work_plan_id,task_id,acquired_at,heartbeat_at,lease_expires_at) VALUES ($1,$2,'job',$3,$4,$5,$6,resource_execution_next_generation($1,$2),'active',(SELECT link.work_plan_id FROM work_plan_task_jobs link WHERE link.tenant_id=$1 AND link.job_id=$3),(SELECT link.task_id FROM work_plan_task_jobs link WHERE link.tenant_id=$1 AND link.job_id=$3),clock_timestamp(),clock_timestamp(),'infinity'::timestamptz) ON CONFLICT (tenant_id,resource_id) DO UPDATE SET job_attempt_number=EXCLUDED.job_attempt_number,job_generation=EXCLUDED.job_generation,job_lease_owner=EXCLUDED.job_lease_owner,ownership_generation=EXCLUDED.ownership_generation,state='active',work_plan_id=EXCLUDED.work_plan_id,task_id=EXCLUDED.task_id,acquired_at=clock_timestamp(),heartbeat_at=clock_timestamp(),lease_expires_at='infinity'::timestamptz WHERE resource_execution_ownerships.owner_kind='job' AND resource_execution_ownerships.job_id=EXCLUDED.job_id AND resource_execution_ownerships.state='active' AND (resource_execution_ownerships.job_generation<EXCLUDED.job_generation OR (resource_execution_ownerships.job_generation=EXCLUDED.job_generation AND resource_execution_ownerships.job_attempt_number=EXCLUDED.job_attempt_number AND resource_execution_ownerships.job_lease_owner=EXCLUDED.job_lease_owner))",
            vec![lease.tenant_id.into(), (*resource_id).into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into()],
        )
        .await?;
        if inserted.rows_affected() != 1 {
            return Err(JobsError::Invalid(
                "another Job currently holds this Resource",
            ));
        }
    }
    if mark_external {
        mark_external_operation_in(&transaction, lease).await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// Mark the exact live Job Attempt inside a caller-owned transaction. The
/// caller must already have acquired the relevant WorkPlan / Resource locks.
pub async fn mark_external_operation_in(
    transaction: &sea_orm::DatabaseTransaction,
    lease: &JobLease,
) -> Result<(), JobsError> {
    if lock_current_claim(transaction, lease).await?.is_none() {
        return Err(JobsError::LeaseLost);
    }
    let updated = execute(
        transaction,
        "UPDATE job_attempts SET external_started_at=COALESCE(external_started_at,clock_timestamp()) WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=$3 AND lease_owner=$4 AND generation=$5 AND status='running'",
        vec![lease.tenant_id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.lease_owner.into(), lease.generation.into()],
    )
    .await?;
    if updated.rows_affected() != 1 {
        return Err(JobsError::LeaseLost);
    }
    Ok(())
}

#[async_trait]
pub trait JobHandler: Send + Sync + 'static {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError>;
}

#[derive(Clone)]
struct RegisteredJobHandler {
    retry_safety: JobRetrySafety,
    handler: Arc<dyn JobHandler>,
}

#[derive(Clone, Default)]
pub struct JobRegistry {
    handlers: Arc<HashMap<String, RegisteredJobHandler>>,
}

impl JobRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        kind: &str,
        retry_safety: JobRetrySafety,
        handler: impl JobHandler,
    ) -> Result<(), JobsError> {
        let kind = validate_kind(kind.to_owned())?;
        let handlers = Arc::make_mut(&mut self.handlers);
        if handlers.contains_key(&kind) {
            return Err(JobsError::Invalid(
                "a handler is already registered for this kind",
            ));
        }
        handlers.insert(
            kind,
            RegisteredJobHandler {
                retry_safety,
                handler: Arc::new(handler),
            },
        );
        Ok(())
    }

    pub fn supports_kind(&self, kind: &str) -> bool {
        self.handlers.contains_key(kind)
    }

    fn registrations(&self) -> Vec<(String, JobRetrySafety)> {
        let mut registrations = self
            .handlers
            .iter()
            .map(|(kind, registration)| (kind.clone(), registration.retry_safety))
            .collect::<Vec<_>>();
        registrations.sort_by(|left, right| left.0.cmp(&right.0));
        registrations
    }

    fn get(&self, kind: &str) -> Option<RegisteredJobHandler> {
        self.handlers.get(kind).cloned()
    }
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    pub heartbeat_interval: Duration,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(2),
            lease_duration: Duration::from_secs(60),
            heartbeat_interval: Duration::from_secs(15),
            base_backoff: Duration::from_secs(5),
            max_backoff: Duration::from_secs(60 * 60),
        }
    }
}

impl WorkerConfig {
    fn validate(&self) -> Result<(), &'static str> {
        if self.poll_interval < Duration::from_millis(50)
            || self.poll_interval > Duration::from_secs(60)
        {
            return Err("poll_interval must be between 50ms and 60s");
        }
        if self.heartbeat_interval < Duration::from_millis(50)
            || self.lease_duration < self.heartbeat_interval.saturating_mul(4)
            || self.lease_duration > Duration::from_secs(60 * 60)
        {
            return Err("lease_duration must be at least four heartbeats and at most one hour");
        }
        if self.base_backoff.is_zero()
            || self.max_backoff < self.base_backoff
            || self.max_backoff > Duration::from_secs(24 * 60 * 60)
        {
            return Err("backoff must be positive, ordered, and no greater than one day");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerTick {
    Idle,
    Processed { job_id: Uuid, status: &'static str },
    LeaseLost { job_id: Uuid },
}

pub struct JobWorker {
    db: DatabaseConnection,
    registry: JobRegistry,
    config: WorkerConfig,
}

impl JobWorker {
    pub fn new(
        db: DatabaseConnection,
        registry: JobRegistry,
        config: WorkerConfig,
    ) -> Result<Self, &'static str> {
        config.validate()?;
        Ok(Self {
            db,
            registry,
            config,
        })
    }

    /// Recover one expired lease and execute at most one registered Job.
    /// Multiple Core processes may run this concurrently; PostgreSQL
    /// `SKIP LOCKED` arbitrates claims while Generation fencing rejects stale owners.
    pub async fn run_once(&self) -> Result<WorkerTick, JobsError> {
        let registrations = self.registry.registrations();
        let Some(claim) = claim_next_job(
            &self.db,
            &registrations,
            self.config.lease_duration,
            retry_delay(1, &self.config),
        )
        .await?
        else {
            return Ok(WorkerTick::Idle);
        };
        let Some(registration) = self.registry.get(&claim.kind) else {
            // The claim query is restricted to registered kinds. Treat an
            // impossible registry mismatch as a lease-safe retryable failure.
            let persisted = fail_claim(
                &self.db,
                &claim,
                JobExecutionError::new(
                    "handler_unavailable",
                    "no handler is registered for the claimed Job kind",
                    true,
                ),
                retry_delay(claim.lease.attempt_number, &self.config),
            )
            .await?;
            return Ok(match persisted {
                Some(status) => WorkerTick::Processed {
                    job_id: claim.lease.job_id,
                    status,
                },
                None => WorkerTick::LeaseLost {
                    job_id: claim.lease.job_id,
                },
            });
        };

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let context = JobContext {
            db: self.db.clone(),
            lease: claim.lease.clone(),
            retry_safety: claim.retry_safety,
            cancellation: cancel_rx,
        };
        let payload = claim.payload.clone();
        let mut task =
            tokio::spawn(async move { registration.handler.execute(context, payload).await });

        loop {
            tokio::select! {
                joined = &mut task => {
                    let outcome = match joined {
                        Ok(outcome) => outcome,
                        Err(error) => Err(JobHandlerError::Failed(JobExecutionError::new(
                            "handler_panicked",
                            format!("Job handler task failed: {error}"),
                            false,
                        ))),
                    };
                    return self.persist_handler_outcome(&claim, outcome).await;
                }
                _ = sleep(self.config.heartbeat_interval) => {
                    let renewal = timeout(
                        self.config.heartbeat_interval,
                        renew_job_lease_once(&self.db, &claim.lease, self.config.lease_duration),
                    ).await;
                    match renewal {
                        Ok(Ok(Some(cancel_requested))) => {
                            if cancel_requested {
                                let _ = cancel_tx.send(true);
                            }
                        }
                        Ok(Ok(None)) => {
                            let _ = cancel_tx.send(true);
                            task.abort();
                            return Ok(WorkerTick::LeaseLost { job_id: claim.lease.job_id });
                        }
                        Ok(Err(error)) => {
                            // A DB outage means the Worker can no longer prove
                            // ownership. Stop the local handler rather than
                            // letting it continue detached without a fence.
                            let _ = cancel_tx.send(true);
                            task.abort();
                            return Err(error);
                        }
                        Err(_) => {
                            let _ = cancel_tx.send(true);
                            task.abort();
                            return Err(JobsError::Database(DbErr::Custom(
                                "Job lease heartbeat timed out".into(),
                            )));
                        }
                    }
                }
            }
        }
    }

    async fn persist_handler_outcome(
        &self,
        claim: &ClaimedJob,
        outcome: Result<JsonValue, JobHandlerError>,
    ) -> Result<WorkerTick, JobsError> {
        match outcome {
            Ok(result) => {
                match validate_result(&result) {
                    Ok(()) => {}
                    Err(JobsError::Invalid(message)) => {
                        if let Some(status) = fail_claim(
                            &self.db,
                            claim,
                            JobExecutionError::new("invalid_handler_result", message, false),
                            self.config.base_backoff,
                        )
                        .await?
                        {
                            return Ok(WorkerTick::Processed {
                                job_id: claim.lease.job_id,
                                status,
                            });
                        }
                        return Ok(WorkerTick::LeaseLost {
                            job_id: claim.lease.job_id,
                        });
                    }
                    Err(error) => return Err(error),
                }
                if complete_claim(&self.db, claim, result).await? {
                    Ok(WorkerTick::Processed {
                        job_id: claim.lease.job_id,
                        status: "succeeded",
                    })
                } else {
                    Ok(WorkerTick::LeaseLost {
                        job_id: claim.lease.job_id,
                    })
                }
            }
            Err(JobHandlerError::Cancelled { reason }) => {
                if let Some(status) = cancel_claim(&self.db, claim, &reason).await? {
                    Ok(WorkerTick::Processed {
                        job_id: claim.lease.job_id,
                        status,
                    })
                } else {
                    Ok(WorkerTick::LeaseLost {
                        job_id: claim.lease.job_id,
                    })
                }
            }
            Err(JobHandlerError::Failed(error)) => {
                if let Some(status) = fail_claim(
                    &self.db,
                    claim,
                    error,
                    retry_delay(claim.lease.attempt_number, &self.config),
                )
                .await?
                {
                    Ok(WorkerTick::Processed {
                        job_id: claim.lease.job_id,
                        status,
                    })
                } else {
                    Ok(WorkerTick::LeaseLost {
                        job_id: claim.lease.job_id,
                    })
                }
            }
            Err(JobHandlerError::FailedAfterCompensation(error)) => {
                if let Some(status) = fail_claim_after_compensation(
                    &self.db,
                    claim,
                    error,
                    retry_delay(claim.lease.attempt_number, &self.config),
                )
                .await?
                {
                    Ok(WorkerTick::Processed {
                        job_id: claim.lease.job_id,
                        status,
                    })
                } else {
                    Ok(WorkerTick::LeaseLost {
                        job_id: claim.lease.job_id,
                    })
                }
            }
        }
    }

    /// Long-running loop. Even with an empty registry, the Worker reclaims
    /// expired running leases using the Job's frozen policy. New attempts for
    /// unregistered or policy-mismatched kinds remain unclaimed.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = sleep(self.config.poll_interval) => {
                    if let Err(error) = self.run_once().await {
                        warn!(%error, "Job worker poll failed; it will retry");
                    }
                }
            }
        }
        debug!("Job worker loop stopped");
    }
}

#[derive(FromQueryResult)]
struct ClaimCandidate {
    id: Uuid,
    tenant_id: Uuid,
    status: String,
    attempts: i16,
    max_attempts: i16,
    lease_owner: Option<Uuid>,
    generation: i64,
    cancel_requested: bool,
    expected_retry_safety: String,
    external_operation_started: bool,
    operation_external_started: bool,
    has_unresolved_operation: bool,
}

async fn claim_next_job(
    db: &DatabaseConnection,
    registrations: &[(String, JobRetrySafety)],
    lease_duration: Duration,
    lease_lost_backoff: Duration,
) -> Result<Option<ClaimedJob>, JobsError> {
    // Keep expired running Jobs visible even when a handler was removed or
    // its declared policy changed. Lease cleanup uses the policy frozen on
    // the Job; only a later queued claim requires a matching registration.
    let values_clause = if registrations.is_empty() {
        "(NULL::text, NULL::text)".to_owned()
    } else {
        registrations
            .iter()
            .enumerate()
            .map(|(index, _)| {
                let kind_parameter = index * 2 + 1;
                let safety_parameter = kind_parameter + 1;
                format!("(${kind_parameter}::text, ${safety_parameter}::text)")
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut values = Vec::with_capacity(registrations.len() * 2);
    for (kind, safety) in registrations {
        values.push(kind.clone().into());
        values.push(safety.as_str().to_owned().into());
    }
    let sql = format!(
        "SELECT job.id, job.tenant_id, job.status, job.attempts, job.max_attempts, \
                job.lease_owner, job.generation, (job.cancel_requested_at IS NOT NULL) AS cancel_requested, \
                CASE WHEN job.status = 'running' \
                     THEN COALESCE(job.retry_safety, 'non_replayable') \
                     ELSE COALESCE(job.retry_safety, registered.expected_retry_safety, 'non_replayable') \
                END AS expected_retry_safety, \
                (attempt.external_started_at IS NOT NULL) AS external_operation_started, \
                EXISTS (SELECT 1 FROM operation_runs run WHERE run.tenant_id=job.tenant_id \
                  AND run.job_id=job.id AND run.job_attempt_number=job.attempts \
                  AND run.job_generation=job.generation AND run.execution_origin='job' \
                  AND run.status IN ('running','indeterminate') AND run.external_started_at IS NOT NULL) AS operation_external_started, \
                (EXISTS (SELECT 1 FROM operation_runs run WHERE run.tenant_id=job.tenant_id \
                  AND run.job_id=job.id AND run.execution_origin='job' \
                  AND run.status IN ('running','indeterminate')) OR EXISTS ( \
                  SELECT 1 FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id \
                    AND owner.job_id=job.id AND owner.owner_kind='operation') OR EXISTS ( \
                  SELECT 1 FROM operation_runs effect_run WHERE effect_run.tenant_id=job.tenant_id \
                    AND effect_run.execution_origin='job' AND effect_run.job_id=job.id \
                    AND effect_run.job_attempt_number=job.attempts AND effect_run.job_generation=job.generation \
                    AND effect_run.phase IN ('apply','rollback') AND effect_run.external_started_at IS NOT NULL \
                    AND NOT EXISTS (SELECT 1 FROM operation_run_resolutions resolution \
                      WHERE resolution.tenant_id=effect_run.tenant_id AND resolution.run_id=effect_run.id \
                        AND resolution.decision='confirmed_not_applied') \
                    AND NOT EXISTS (SELECT 1 FROM operation_runs completed \
                      WHERE completed.tenant_id=effect_run.tenant_id AND completed.job_id=effect_run.job_id \
                        AND completed.job_attempt_number=effect_run.job_attempt_number \
                        AND completed.job_generation=effect_run.job_generation \
                        AND completed.execution_origin='job' AND completed.plan_id=effect_run.plan_id \
                        AND ((completed.phase='verify' AND completed.status='succeeded') \
                          OR (completed.phase='rollback' AND completed.status='succeeded'))))) AS has_unresolved_operation \
         FROM jobs job \
         LEFT JOIN (VALUES {values_clause}) AS registered(kind, expected_retry_safety) \
           ON registered.kind = job.kind \
         LEFT JOIN job_attempts attempt \
           ON attempt.tenant_id = job.tenant_id AND attempt.job_id = job.id \
          AND attempt.attempt_number = job.attempts AND attempt.status = 'running' \
         WHERE (job.status = 'running' AND job.lease_until <= now()) \
            OR (registered.kind IS NOT NULL \
                AND (job.retry_safety IS NULL OR job.retry_safety = registered.expected_retry_safety) \
                AND job.status IN ('queued', 'retry_waiting') AND job.available_at <= now() \
                AND (job.attempts < job.max_attempts OR job.manual_retry_authorized) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM work_plan_task_jobs link \
                    JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.id=link.task_id \
                    JOIN work_plans plan ON plan.tenant_id=link.tenant_id AND plan.id=link.work_plan_id \
                    WHERE link.tenant_id=job.tenant_id AND link.job_id=job.id \
                      AND (task.status <> 'running' OR plan.status NOT IN ('in_progress', 'verification')) \
                )) \
         ORDER BY job.priority DESC, job.available_at ASC, job.created_at ASC, job.id ASC \
         LIMIT 1 FOR UPDATE OF job SKIP LOCKED"
    );
    let transaction = db.begin().await?;
    for _ in 0..MAX_CLAIM_SCAN {
        let Some(candidate): Option<ClaimCandidate> =
            fetch_one(&transaction, &sql, values.clone()).await?
        else {
            transaction.commit().await?;
            return Ok(None);
        };

        let retry_safety = JobRetrySafety::parse(&candidate.expected_retry_safety)?;
        if candidate.status == "running" {
            let Some(old_owner) = candidate.lease_owner else {
                return Err(JobsError::Database(DbErr::Custom(
                    "running Job did not have a lease owner".into(),
                )));
            };
            let attempt_update = execute(
                &transaction,
                "UPDATE job_attempts SET status = 'lease_lost', finished_at = now(), \
                        error_code = 'lease_expired', \
                        error_message = 'Worker lease expired before completion' \
                 WHERE tenant_id = $1 AND job_id = $2 AND attempt_number = $3 \
                   AND lease_owner = $4 AND generation = $5 AND status = 'running'",
                vec![
                    candidate.tenant_id.into(),
                    candidate.id.into(),
                    candidate.attempts.into(),
                    old_owner.into(),
                    candidate.generation.into(),
                ],
            )
            .await?;
            if attempt_update.rows_affected() != 1 {
                return Err(JobsError::Database(DbErr::Custom(
                    "expired Job lease did not have one matching running attempt".into(),
                )));
            }

            append_raw_job_event(
                &transaction,
                candidate.tenant_id,
                candidate.id,
                &format!("job:{}:lease-lost:{}", candidate.id, candidate.generation),
                "job.lease_lost",
                json!({
                    "job_id": candidate.id,
                    "attempt_number": candidate.attempts,
                    "generation": candidate.generation,
                    "retry_safety": retry_safety.as_str(),
                    "external_operation_started": candidate.external_operation_started,
                }),
            )
            .await?;

            let external_started =
                candidate.external_operation_started || candidate.operation_external_started;
            let needs_indeterminate = external_started
                && (retry_safety != JobRetrySafety::Idempotent
                    || candidate.cancel_requested
                    || candidate.attempts >= candidate.max_attempts
                    || candidate.has_unresolved_operation);
            let recovered_lease = JobLease {
                job_id: candidate.id,
                tenant_id: candidate.tenant_id,
                lease_owner: old_owner,
                generation: candidate.generation,
                attempt_number: candidate.attempts,
                lease_until: Utc::now(),
            };
            reconcile_active_job_operation_in(
                &transaction,
                &recovered_lease,
                "Job Worker lease expired before the Operation Run completed",
            )
            .await?;
            if needs_indeterminate {
                execute(
                    &transaction,
                    "UPDATE jobs SET status = 'indeterminate', lease_owner = NULL, lease_until = NULL, \
                            manual_retry_authorized = false, updated_at = now(), \
                            last_error_code = 'lease_lost_indeterminate', \
                            last_error_message = 'External operation may have completed; reconciliation or explicit human resolution is required' \
                     WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
                       AND lease_owner = $3 AND generation = $4",
                    vec![
                        candidate.tenant_id.into(),
                        candidate.id.into(),
                        old_owner.into(),
                        candidate.generation.into(),
                    ],
                )
                .await?;
                execute(
                    &transaction,
                    "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
                     WHERE tenant_id=$1 AND owner_kind IN ('job','operation') AND job_id=$2 \
                       AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
                    vec![candidate.tenant_id.into(), candidate.id.into(), candidate.attempts.into(), candidate.generation.into(), old_owner.into()],
                )
                .await?;
                append_raw_job_event(
                    &transaction,
                    candidate.tenant_id,
                    candidate.id,
                    &format!(
                        "job:{}:indeterminate:{}",
                        candidate.id, candidate.generation
                    ),
                    "job.indeterminate",
                    json!({
                        "job_id": candidate.id,
                        "generation": candidate.generation,
                        "retry_safety": retry_safety.as_str(),
                        "reason": "lease_lost_after_external_operation_start",
                    }),
                )
                .await?;
                continue;
            }

            if candidate.cancel_requested {
                execute(
                    &transaction,
                    "UPDATE jobs SET status = 'cancelled', lease_owner = NULL, lease_until = NULL, \
                            manual_retry_authorized = false, completed_at = now(), updated_at = now() \
                     WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
                       AND lease_owner = $3 AND generation = $4",
                    vec![
                        candidate.tenant_id.into(),
                        candidate.id.into(),
                        old_owner.into(),
                        candidate.generation.into(),
                    ],
                )
                .await?;
                execute(
                    &transaction,
                    "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind IN ('job','operation') \
                       AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
                    vec![candidate.tenant_id.into(), candidate.id.into(), candidate.attempts.into(), candidate.generation.into(), old_owner.into()],
                )
                .await?;
                append_raw_job_event(
                    &transaction,
                    candidate.tenant_id,
                    candidate.id,
                    &format!("job:{}:cancelled", candidate.id),
                    "job.cancelled",
                    json!({ "job_id": candidate.id, "status": "cancelled", "before_external_operation": true }),
                )
                .await?;
                continue;
            }

            if candidate.attempts >= candidate.max_attempts {
                execute(
                    &transaction,
                    "UPDATE jobs SET status = 'failed', lease_owner = NULL, lease_until = NULL, \
                            manual_retry_authorized = false, completed_at = now(), updated_at = now(), \
                            last_error_code = 'lease_expired', \
                            last_error_message = 'Job exhausted its attempts before an external operation started' \
                     WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
                       AND lease_owner = $3 AND generation = $4",
                    vec![
                        candidate.tenant_id.into(),
                        candidate.id.into(),
                        old_owner.into(),
                        candidate.generation.into(),
                    ],
                )
                .await?;
                execute(
                    &transaction,
                    "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind IN ('job','operation') \
                       AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
                    vec![candidate.tenant_id.into(), candidate.id.into(), candidate.attempts.into(), candidate.generation.into(), old_owner.into()],
                )
                .await?;
                append_raw_job_event(
                    &transaction,
                    candidate.tenant_id,
                    candidate.id,
                    &format!("job:{}:failed:{}", candidate.id, candidate.generation),
                    "job.failed",
                    json!({ "job_id": candidate.id, "status": "failed", "reason": "lease_expired_before_external_operation" }),
                )
                .await?;
                continue;
            }

            execute(
                &transaction,
                "UPDATE jobs SET status = 'retry_waiting', available_at = now() + ($5::bigint * interval '1 millisecond'), \
                        lease_owner = NULL, lease_until = NULL, manual_retry_authorized = false, updated_at = now(), \
                        last_error_code = 'lease_expired_before_result', \
                        last_error_message = 'Lease expired; retry is permitted by the persisted Job kind policy' \
                 WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
                   AND lease_owner = $3 AND generation = $4",
                vec![
                    candidate.tenant_id.into(),
                    candidate.id.into(),
                    old_owner.into(),
                    candidate.generation.into(),
                    duration_millis(lease_lost_backoff).into(),
                ],
            )
            .await?;
            if external_started {
                execute(
                    &transaction,
                    "UPDATE resource_execution_ownerships SET state='active',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
                     WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_attempt_number=$3 \
                       AND job_generation=$4 AND job_lease_owner=$5",
                    vec![candidate.tenant_id.into(), candidate.id.into(), candidate.attempts.into(), candidate.generation.into(), old_owner.into()],
                )
                .await?;
            } else {
                execute(
                    &transaction,
                    "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind IN ('job','operation') \
                       AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
                    vec![candidate.tenant_id.into(), candidate.id.into(), candidate.attempts.into(), candidate.generation.into(), old_owner.into()],
                )
                .await?;
            }
            append_raw_job_event(
                &transaction,
                candidate.tenant_id,
                candidate.id,
                &format!(
                    "job:{}:retry-scheduled:lease-lost:{}",
                    candidate.id, candidate.generation
                ),
                "job.retry_scheduled",
                json!({
                    "job_id": candidate.id,
                    "generation": candidate.generation,
                    "retry_safety": retry_safety.as_str(),
                    "reason": "lease_lost_before_uncertain_external_effect",
                }),
            )
            .await?;
            continue;
        }

        let owner = Uuid::new_v4();
        let claimed: Option<ClaimedRow> = fetch_one(
            &transaction,
            "UPDATE jobs SET status = 'running', attempts = attempts + 1, \
                    retry_safety = COALESCE(retry_safety, $5), manual_retry_authorized = false, \
                    lease_owner = $3, lease_until = now() + ($4::bigint * interval '1 millisecond'), \
                    generation = generation + 1, started_at = COALESCE(started_at, now()), updated_at = now() \
             WHERE tenant_id = $1 AND id = $2 AND status IN ('queued', 'retry_waiting') \
               AND available_at <= now() AND (attempts < max_attempts OR manual_retry_authorized) \
             RETURNING id, tenant_id, kind, payload, attempts, max_attempts, lease_owner, generation, lease_until",
            vec![
                candidate.tenant_id.into(),
                candidate.id.into(),
                owner.into(),
                duration_millis(lease_duration).into(),
                Value::from(retry_safety.as_str()),
            ],
        )
        .await?;
        let Some(claimed) = claimed else {
            continue;
        };
        let attempt_number = claimed.attempts;
        let attempt_id = Uuid::new_v4();
        execute(
            &transaction,
            "INSERT INTO job_attempts \
             (id, tenant_id, job_id, attempt_number, lease_owner, generation, retry_safety, status) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, 'running')",
            vec![
                attempt_id.into(),
                claimed.tenant_id.into(),
                claimed.id.into(),
                attempt_number.into(),
                claimed.lease_owner.into(),
                claimed.generation.into(),
                retry_safety.as_str().into(),
            ],
        )
        .await?;
        append_raw_job_event(
            &transaction,
            claimed.tenant_id,
            claimed.id,
            &format!("job:{}:attempt:{}:started", claimed.id, attempt_number),
            "job.started",
            json!({
                "job_id": claimed.id,
                "attempt_number": attempt_number,
                "generation": claimed.generation,
                "retry_safety": retry_safety.as_str(),
            }),
        )
        .await?;
        transaction.commit().await?;
        return Ok(Some(ClaimedJob {
            lease: JobLease {
                job_id: claimed.id,
                tenant_id: claimed.tenant_id,
                lease_owner: claimed.lease_owner,
                generation: claimed.generation,
                attempt_number,
                lease_until: claimed.lease_until,
            },
            kind: claimed.kind,
            retry_safety,
            payload: claimed.payload,
            max_attempts: claimed.max_attempts,
        }));
    }
    transaction.commit().await?;
    Ok(None)
}

#[derive(FromQueryResult)]
struct ClaimedRow {
    id: Uuid,
    tenant_id: Uuid,
    kind: String,
    payload: JsonValue,
    attempts: i16,
    max_attempts: i16,
    lease_owner: Uuid,
    generation: i64,
    lease_until: DateTime<Utc>,
}

pub(crate) async fn renew_job_lease_once(
    db: &DatabaseConnection,
    lease: &JobLease,
    duration: Duration,
) -> Result<Option<bool>, JobsError> {
    let transaction = db.begin().await?;
    let renewed: Option<RenewedLease> = fetch_one(
        &transaction,
        "UPDATE jobs SET lease_until = clock_timestamp() + ($5::bigint * interval '1 millisecond'), updated_at = now() \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
           AND lease_owner = $3 AND generation = $4 AND lease_until > now() \
         RETURNING (cancel_requested_at IS NOT NULL) AS cancel_requested,lease_until",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
            duration_millis(duration).into(),
        ],
    )
    .await?;
    let Some(renewed) = renewed else {
        transaction.rollback().await?;
        return Ok(None);
    };
    let resource_owner_state: Option<ResourceOwnerState> = fetch_one(
        &transaction,
        "SELECT \
           (SELECT count(*) FROM work_plan_task_jobs link \
             JOIN work_plan_resource_targets target \
               ON target.tenant_id=link.tenant_id AND target.work_plan_id=link.work_plan_id \
            WHERE link.tenant_id=$1 AND link.job_id=$2) AS expected, \
           (SELECT count(*) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.owner_kind IN ('job','operation') AND owner.job_id=$2 \
               AND owner.job_lease_owner=$3 AND owner.job_generation=$4 \
               AND owner.job_attempt_number=$5 AND owner.state='active' \
               AND EXISTS (SELECT 1 FROM work_plan_task_jobs link \
                 JOIN work_plan_resource_targets target ON target.tenant_id=link.tenant_id \
                   AND target.work_plan_id=link.work_plan_id \
                 WHERE link.tenant_id=owner.tenant_id AND link.job_id=owner.job_id \
                   AND link.work_plan_id=owner.work_plan_id AND link.task_id=owner.task_id \
                   AND target.resource_id=owner.resource_id)) AS current, \
           (SELECT count(*) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.job_id=$2 AND owner.job_lease_owner=$3 \
               AND owner.job_generation=$4 AND owner.job_attempt_number=$5 \
               AND owner.state='active' AND NOT EXISTS (SELECT 1 FROM work_plan_task_jobs link \
                 JOIN work_plan_resource_targets target ON target.tenant_id=link.tenant_id \
                   AND target.work_plan_id=link.work_plan_id \
                 WHERE link.tenant_id=owner.tenant_id AND link.job_id=owner.job_id \
                   AND link.work_plan_id=owner.work_plan_id AND link.task_id=owner.task_id \
                   AND target.resource_id=owner.resource_id)) AS unexpected, \
           (SELECT count(*) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.owner_kind='operation' AND owner.job_id=$2 \
               AND owner.job_lease_owner=$3 AND owner.job_generation=$4 \
               AND owner.job_attempt_number=$5 AND owner.state='active') AS operation_owned, \
           (SELECT count(DISTINCT owner.operation_run_id) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.owner_kind='operation' AND owner.job_id=$2 \
               AND owner.job_lease_owner=$3 AND owner.job_generation=$4 \
               AND owner.job_attempt_number=$5 AND owner.state='active') AS operation_run_count, \
           (SELECT count(*) FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=$1 AND owner.job_id=$2 AND owner.job_lease_owner=$3 \
               AND owner.job_generation=$4 AND owner.job_attempt_number=$5) AS all_owners, \
           EXISTS (SELECT 1 FROM job_attempts attempt WHERE attempt.tenant_id=$1 AND attempt.job_id=$2 \
             AND attempt.attempt_number=$5 AND attempt.lease_owner=$3 AND attempt.generation=$4 \
             AND attempt.external_started_at IS NOT NULL) AS external_started",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
            lease.attempt_number.into(),
        ],
    )
    .await?;
    let resource_owner_state = resource_owner_state.ok_or(JobsError::LeaseLost)?;
    // WorkPlan Jobs can be heartbeated between claim and atomic Resource
    // reservation. An empty ownership set is safe only while no owner row or
    // external-start marker exists. This lets pre-Apply cancellation reach
    // the handler without weakening fencing after reservation or handoff.
    let unreserved_before_external = resource_owner_state.expected > 0
        && resource_owner_state.current == 0
        && resource_owner_state.all_owners == 0
        && !resource_owner_state.external_started;
    if (!unreserved_before_external
        && resource_owner_state.expected != resource_owner_state.current)
        || resource_owner_state.unexpected != 0
        || (resource_owner_state.operation_owned > 0
            && (resource_owner_state.operation_owned != resource_owner_state.expected
                || resource_owner_state.operation_run_count != 1))
    {
        transaction.rollback().await?;
        return Ok(None);
    }
    let operation_renewed = execute(
        &transaction,
        "UPDATE operation_runs run SET lease_until=$6 \
         WHERE run.tenant_id=$1 AND run.execution_origin='job' AND run.job_id=$2 \
           AND run.job_attempt_number=$3 AND run.job_generation=$4 AND run.status='running' \
           AND EXISTS (SELECT 1 FROM resource_execution_ownerships owner \
             WHERE owner.tenant_id=run.tenant_id AND owner.owner_kind='operation' \
               AND owner.operation_run_id=run.id AND owner.job_id=run.job_id \
               AND owner.job_attempt_number=run.job_attempt_number \
               AND owner.job_generation=run.job_generation AND owner.job_lease_owner=$5)",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.generation.into(),
            lease.lease_owner.into(),
            renewed.lease_until.into(),
        ],
    )
    .await?;
    if (resource_owner_state.operation_owned > 0 && operation_renewed.rows_affected() != 1)
        || (resource_owner_state.operation_owned == 0 && operation_renewed.rows_affected() != 0)
    {
        transaction.rollback().await?;
        return Ok(None);
    }
    let ownership_renewed = execute(
        &transaction,
        "UPDATE resource_execution_ownerships SET lease_expires_at=$6,heartbeat_at=clock_timestamp() \
         WHERE tenant_id=$1 AND owner_kind IN ('job','operation') AND job_id=$2 AND job_lease_owner=$3 \
           AND job_generation=$4 AND job_attempt_number=$5 AND state='active' \
           AND EXISTS (SELECT 1 FROM work_plan_task_jobs link \
             JOIN work_plan_resource_targets target \
               ON target.tenant_id=link.tenant_id AND target.work_plan_id=link.work_plan_id \
            WHERE link.tenant_id=resource_execution_ownerships.tenant_id \
              AND link.job_id=resource_execution_ownerships.job_id \
              AND link.work_plan_id=resource_execution_ownerships.work_plan_id \
              AND link.task_id=resource_execution_ownerships.task_id \
              AND target.resource_id=resource_execution_ownerships.resource_id)",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
            lease.attempt_number.into(),
            renewed.lease_until.into(),
        ],
    )
    .await?;
    let expected_ownership_renewals = if unreserved_before_external {
        0
    } else {
        resource_owner_state.expected as u64
    };
    if ownership_renewed.rows_affected() != expected_ownership_renewals {
        transaction.rollback().await?;
        return Ok(None);
    }
    transaction.commit().await?;
    Ok(Some(renewed.cancel_requested))
}

#[derive(FromQueryResult)]
struct ResourceOwnerState {
    expected: i64,
    current: i64,
    unexpected: i64,
    operation_owned: i64,
    operation_run_count: i64,
    all_owners: i64,
    external_started: bool,
}

#[derive(FromQueryResult)]
struct RenewedLease {
    cancel_requested: bool,
    lease_until: DateTime<Utc>,
}

async fn lease_is_current(db: &DatabaseConnection, lease: &JobLease) -> Result<bool, JobsError> {
    let current: Option<LeaseCheck> = fetch_one(
        db,
        "SELECT true AS current FROM jobs WHERE tenant_id = $1 AND id = $2 \
           AND status = 'running' AND lease_owner = $3 AND generation = $4 \
           AND lease_until > now()",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
        ],
    )
    .await?;
    Ok(current.is_some_and(|row| row.current))
}

#[derive(FromQueryResult)]
struct LeaseCheck {
    current: bool,
}

async fn complete_claim(
    db: &DatabaseConnection,
    claim: &ClaimedJob,
    result: JsonValue,
) -> Result<bool, JobsError> {
    let transaction = db.begin().await?;
    let Some(guard) = lock_current_claim(&transaction, &claim.lease).await? else {
        transaction.rollback().await?;
        return Ok(false);
    };
    if guard.has_unresolved_operation {
        transaction.rollback().await?;
        return Ok(false);
    }
    let attempt = execute(
        &transaction,
        "UPDATE job_attempts SET status = 'succeeded', result = $6, finished_at = now() \
         WHERE tenant_id = $1 AND job_id = $2 AND attempt_number = $3 \
           AND lease_owner = $4 AND generation = $5 AND status = 'running'",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.attempt_number.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            result.clone().into(),
        ],
    )
    .await?;
    if attempt.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(false);
    }
    let job = execute(
        &transaction,
        "UPDATE jobs SET status = 'succeeded', result = $5, lease_owner = NULL, lease_until = NULL, \
                completed_at = now(), updated_at = now(), last_error_code = NULL, last_error_message = NULL \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running' AND lease_owner = $3 \
           AND generation = $4 AND lease_until > now()",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            result.clone().into(),
        ],
    )
    .await?;
    if job.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(false);
    }
    execute(
        &transaction,
        "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_lease_owner=$3 AND job_generation=$4",
        vec![claim.lease.tenant_id.into(), claim.lease.job_id.into(), claim.lease.lease_owner.into(), claim.lease.generation.into()],
    )
    .await?;
    append_raw_job_event(
        &transaction,
        claim.lease.tenant_id,
        claim.lease.job_id,
        &format!(
            "job:{}:succeeded:{}",
            claim.lease.job_id, claim.lease.generation
        ),
        "job.succeeded",
        json!({
            "job_id": claim.lease.job_id,
            "attempt_number": claim.lease.attempt_number,
            "generation": claim.lease.generation,
            "cancel_was_requested": guard.cancel_requested,
        }),
    )
    .await?;
    transaction.commit().await?;
    Ok(true)
}

#[derive(FromQueryResult)]
struct ClaimGuard {
    cancel_requested: bool,
    external_operation_started: bool,
    operation_external_started: bool,
    has_unresolved_operation: bool,
    confirmed_compensation: bool,
    retry_safety: String,
}

async fn lock_current_claim(
    transaction: &sea_orm::DatabaseTransaction,
    lease: &JobLease,
) -> Result<Option<ClaimGuard>, JobsError> {
    Ok(fetch_one(
        transaction,
        "SELECT (job.cancel_requested_at IS NOT NULL) AS cancel_requested, \
                (attempt.external_started_at IS NOT NULL) AS external_operation_started, \
                EXISTS (SELECT 1 FROM operation_runs run WHERE run.tenant_id=job.tenant_id \
                  AND run.job_id=job.id AND run.job_attempt_number=attempt.attempt_number \
                  AND run.job_generation=attempt.generation AND run.execution_origin='job' \
                  AND run.status IN ('running','indeterminate') AND run.external_started_at IS NOT NULL) AS operation_external_started, \
                (EXISTS (SELECT 1 FROM operation_runs run WHERE run.tenant_id=job.tenant_id \
                  AND run.job_id=job.id AND run.execution_origin='job' \
                  AND run.status IN ('running','indeterminate')) OR EXISTS ( \
                  SELECT 1 FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id \
                    AND owner.job_id=job.id AND owner.owner_kind='operation') OR EXISTS ( \
                  SELECT 1 FROM operation_runs effect_run WHERE effect_run.tenant_id=job.tenant_id \
                    AND effect_run.execution_origin='job' AND effect_run.job_id=job.id \
                    AND effect_run.job_attempt_number=job.attempts AND effect_run.job_generation=job.generation \
                    AND effect_run.phase IN ('apply','rollback') AND effect_run.external_started_at IS NOT NULL \
                    AND NOT EXISTS (SELECT 1 FROM operation_run_resolutions resolution \
                      WHERE resolution.tenant_id=effect_run.tenant_id AND resolution.run_id=effect_run.id \
                        AND resolution.decision='confirmed_not_applied') \
                    AND NOT EXISTS (SELECT 1 FROM operation_runs completed \
                      WHERE completed.tenant_id=effect_run.tenant_id AND completed.job_id=effect_run.job_id \
                        AND completed.job_attempt_number=effect_run.job_attempt_number \
                        AND completed.job_generation=effect_run.job_generation \
                        AND completed.execution_origin='job' AND completed.plan_id=effect_run.plan_id \
                        AND ((completed.phase='verify' AND completed.status='succeeded') \
                          OR (completed.phase='rollback' AND completed.status='succeeded'))))) AS has_unresolved_operation, \
                EXISTS (SELECT 1 FROM operation_runs rollback_run \
                  JOIN operation_plans operation_plan ON operation_plan.tenant_id=rollback_run.tenant_id \
                    AND operation_plan.id=rollback_run.plan_id \
                  WHERE rollback_run.tenant_id=job.tenant_id AND rollback_run.job_id=job.id \
                    AND rollback_run.job_attempt_number=attempt.attempt_number \
                    AND rollback_run.job_generation=attempt.generation \
                    AND rollback_run.execution_origin='job' AND rollback_run.phase='rollback' \
                    AND rollback_run.status='succeeded' AND rollback_run.external_started_at IS NOT NULL \
                    AND operation_plan.status='rolled_back' \
                    AND EXISTS (SELECT 1 FROM operation_runs apply_run \
                      WHERE apply_run.tenant_id=rollback_run.tenant_id AND apply_run.job_id=rollback_run.job_id \
                        AND apply_run.job_attempt_number=rollback_run.job_attempt_number \
                        AND apply_run.job_generation=rollback_run.job_generation \
                        AND apply_run.execution_origin='job' AND apply_run.plan_id=rollback_run.plan_id \
                        AND apply_run.phase='apply' AND apply_run.status='succeeded') \
                    AND EXISTS (SELECT 1 FROM operation_runs verify_run \
                      WHERE verify_run.tenant_id=rollback_run.tenant_id AND verify_run.job_id=rollback_run.job_id \
                        AND verify_run.job_attempt_number=rollback_run.job_attempt_number \
                        AND verify_run.job_generation=rollback_run.job_generation \
                        AND verify_run.execution_origin='job' AND verify_run.plan_id=rollback_run.plan_id \
                        AND verify_run.phase='verify' AND verify_run.status IN ('failed','partial')) \
                    AND NOT EXISTS (SELECT 1 FROM operation_runs pending_run \
                      WHERE pending_run.tenant_id=rollback_run.tenant_id AND pending_run.job_id=rollback_run.job_id \
                        AND pending_run.job_attempt_number=rollback_run.job_attempt_number \
                        AND pending_run.job_generation=rollback_run.job_generation \
                        AND pending_run.execution_origin='job' AND pending_run.plan_id=rollback_run.plan_id \
                        AND pending_run.status IN ('running','indeterminate')) \
                    AND NOT EXISTS (SELECT 1 FROM resource_execution_ownerships operation_owner \
                      WHERE operation_owner.tenant_id=job.tenant_id AND operation_owner.job_id=job.id \
                        AND operation_owner.owner_kind='operation') \
                    AND EXISTS (SELECT 1 FROM resource_execution_ownerships job_owner \
                      WHERE job_owner.tenant_id=job.tenant_id AND job_owner.job_id=job.id \
                        AND job_owner.owner_kind='job' AND job_owner.job_attempt_number=attempt.attempt_number \
                        AND job_owner.job_generation=attempt.generation AND job_owner.state='active')) AS confirmed_compensation, \
                attempt.retry_safety \
         FROM jobs job \
         JOIN job_attempts attempt ON attempt.tenant_id = job.tenant_id \
          AND attempt.job_id = job.id AND attempt.attempt_number = $3 \
          AND attempt.lease_owner = $4 AND attempt.generation = $5 \
         WHERE job.tenant_id = $1 AND job.id = $2 AND job.status = 'running' \
           AND job.lease_owner = $4 AND job.generation = $5 AND job.lease_until > now() \
           AND attempt.status = 'running' \
         FOR UPDATE OF job, attempt",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
        ],
    )
    .await?)
}

#[derive(FromQueryResult)]
struct ActiveJobOperationRun {
    id: Uuid,
    plan_id: Uuid,
    phase: String,
    external_started: bool,
}

#[derive(FromQueryResult)]
struct ActiveJobOperationOwnerGeneration {
    resource_id: Uuid,
    owner_kind: String,
    state: String,
    ownership_generation: i64,
}

/// Close the single active Job-origin Operation Run when a Job Attempt ends.
/// A Run whose external-effect marker is present becomes Indeterminate and
/// keeps its Operation owner fenced. A Run which never crossed that boundary
/// is failed and atomically hands its Registry rows back to the Job Attempt.
async fn reconcile_active_job_operation_in(
    transaction: &sea_orm::DatabaseTransaction,
    lease: &JobLease,
    reason: &str,
) -> Result<bool, JobsError> {
    let runs: Vec<ActiveJobOperationRun> = fetch_all(
        transaction,
        "SELECT id,plan_id,phase,(external_started_at IS NOT NULL) AS external_started \
         FROM operation_runs WHERE tenant_id=$1 AND execution_origin='job' AND job_id=$2 \
           AND job_attempt_number=$3 AND job_generation=$4 AND status='running' \
         ORDER BY id FOR UPDATE",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.attempt_number.into(),
            lease.generation.into(),
        ],
    )
    .await?;
    if runs.is_empty() {
        return Ok(false);
    }
    if runs.len() != 1 {
        return Err(JobsError::Invalid(
            "more than one Job-origin Operation Run is active for this Job Attempt",
        ));
    }
    let run = &runs[0];
    let safe_reason = bounded_text(
        reason,
        4_000,
        "Job Attempt ended while an Operation Run was active",
    );
    let expected: Option<RowCount> = fetch_one(
        transaction,
        "SELECT count(*) AS count FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2",
        vec![lease.tenant_id.into(), run.plan_id.into()],
    )
    .await?;
    let expected = expected.map(|row| row.count).unwrap_or_default();
    if expected <= 0 {
        return Err(JobsError::Invalid(
            "Job-origin Operation Run has no persisted Resource targets",
        ));
    }

    if run.external_started {
        let updated = execute(
            transaction,
            "UPDATE operation_runs SET status='indeterminate',error=$4,lease_owner=NULL,lease_until=NULL \
             WHERE tenant_id=$1 AND id=$2 AND plan_id=$3 AND status='running' AND external_started_at IS NOT NULL",
            vec![lease.tenant_id.into(), run.id.into(), run.plan_id.into(), safe_reason.clone().into()],
        ).await?;
        if updated.rows_affected() != 1 {
            return Err(JobsError::Invalid(
                "active Operation Run could not be fenced as Indeterminate",
            ));
        }
        let fenced = execute(
            transaction,
            "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
             WHERE tenant_id=$1 AND owner_kind='operation' AND operation_run_id=$2 \
               AND job_id=$3 AND job_attempt_number=$4 AND job_generation=$5 AND job_lease_owner=$6 AND state='active'",
            vec![lease.tenant_id.into(), run.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into()],
        ).await?;
        if fenced.rows_affected() != expected as u64 {
            return Err(JobsError::Invalid(
                "Indeterminate Operation Run did not retain every Resource owner row",
            ));
        }
        execute(
            transaction,
            "UPDATE operation_device_commands SET status='indeterminate', \
                    result_summary=COALESCE(result_summary,'Job Recovery fenced the Run after external dispatch'), \
                    updated_at=clock_timestamp() \
             WHERE tenant_id=$1 AND run_id=$2 AND status NOT IN ('succeeded','failed')",
            vec![lease.tenant_id.into(), run.id.into()],
        )
        .await?;
        execute(
            transaction,
            "UPDATE operation_plans SET last_error=$3,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![lease.tenant_id.into(), run.plan_id.into(), safe_reason.clone().into()],
        ).await?;
    } else {
        let updated = execute(
            transaction,
            "UPDATE operation_runs SET status='failed',error=$4,completed_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL \
             WHERE tenant_id=$1 AND id=$2 AND plan_id=$3 AND status='running' AND external_started_at IS NULL",
            vec![lease.tenant_id.into(), run.id.into(), run.plan_id.into(), safe_reason.clone().into()],
        ).await?;
        if updated.rows_affected() != 1 {
            return Err(JobsError::Invalid(
                "pre-effect Operation Run could not be marked failed",
            ));
        }
        let returned = execute(
            transaction,
            "UPDATE resource_execution_ownerships SET owner_kind='job',operation_plan_id=NULL,operation_run_id=NULL, \
                    ownership_generation=resource_execution_next_generation(tenant_id,resource_id), \
                    heartbeat_at=clock_timestamp(),lease_expires_at='infinity'::timestamptz,state='active' \
             WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3 \
               AND job_id=$4 AND job_attempt_number=$5 AND job_generation=$6 AND job_lease_owner=$7 AND state='active'",
            vec![lease.tenant_id.into(), run.plan_id.into(), run.id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into()],
        ).await?;
        if returned.rows_affected() != expected as u64 {
            return Err(JobsError::Invalid(
                "pre-effect Operation Run did not return every Resource owner row to its Job",
            ));
        }
        let plan_status = match run.phase.as_str() {
            "verify" => "verification_failed",
            "apply" | "rollback" => "failed",
            _ => "failed",
        };
        execute(
            transaction,
            "UPDATE operation_plans SET status=$3,last_error=$4,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![lease.tenant_id.into(), run.plan_id.into(), plan_status.into(), safe_reason.clone().into()],
        ).await?;
    }

    let resource_ownership_generations: Vec<ActiveJobOperationOwnerGeneration> = fetch_all(
        transaction,
        "SELECT resource_id,owner_kind,state,ownership_generation FROM resource_execution_ownerships \
         WHERE tenant_id=$1 AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4 \
           AND job_lease_owner=$5 AND ( \
             (owner_kind='operation' AND operation_run_id=$6) OR \
             (owner_kind='job' AND work_plan_id=(SELECT work_plan_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2) \
               AND task_id=(SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2))) \
         ORDER BY resource_id",
        vec![lease.tenant_id.into(), lease.job_id.into(), lease.attempt_number.into(), lease.generation.into(), lease.lease_owner.into(), run.id.into()],
    ).await?;
    if resource_ownership_generations.len() != expected as usize {
        return Err(JobsError::Invalid(
            "Operation recovery did not retain a complete Resource fencing generation set",
        ));
    }

    let action = if run.external_started {
        "operations.job_run_indeterminate"
    } else {
        "operations.job_run_failed_before_external_start"
    };
    let event = if run.external_started {
        "job.operations_indeterminate"
    } else {
        "job.operations_phase_failed"
    };
    let payload = json!({
        "job_id": lease.job_id,
        "attempt_number": lease.attempt_number,
        "job_generation": lease.generation,
        "plan_id": run.plan_id,
        "run_id": run.id,
        "phase": run.phase,
        "external_started": run.external_started,
        "resource_ownership_retained": run.external_started,
        "resource_ownership_generations": resource_ownership_generations.iter().map(|owner| json!({
            "resource_id": owner.resource_id,
            "owner_kind": owner.owner_kind,
            "state": owner.state,
            "generation": owner.ownership_generation,
        })).collect::<Vec<_>>(),
        "reason": safe_reason,
    });
    crate::auth::append_audit(
        transaction,
        lease.tenant_id,
        None,
        None,
        action,
        payload.clone(),
    )
    .await?;
    append_outbox_event(
        transaction,
        lease.tenant_id,
        &format!("job:{}:operations-recovery:{}", lease.job_id, run.id),
        event,
        "job",
        lease.job_id,
        payload,
    )
    .await?;
    Ok(true)
}

#[derive(FromQueryResult)]
struct RowCount {
    count: i64,
}

async fn fail_claim(
    db: &DatabaseConnection,
    claim: &ClaimedJob,
    error: JobExecutionError,
    delay: Duration,
) -> Result<Option<&'static str>, JobsError> {
    fail_claim_inner(db, claim, error, delay, false).await
}

async fn fail_claim_after_compensation(
    db: &DatabaseConnection,
    claim: &ClaimedJob,
    error: JobExecutionError,
    delay: Duration,
) -> Result<Option<&'static str>, JobsError> {
    fail_claim_inner(db, claim, error, delay, true).await
}

async fn fail_claim_inner(
    db: &DatabaseConnection,
    claim: &ClaimedJob,
    error: JobExecutionError,
    delay: Duration,
    accept_confirmed_compensation: bool,
) -> Result<Option<&'static str>, JobsError> {
    let error = sanitize_execution_error(error);
    let transaction = db.begin().await?;
    let Some(guard) = lock_current_claim(&transaction, &claim.lease).await? else {
        transaction.rollback().await?;
        return Ok(None);
    };
    let retry_safety = JobRetrySafety::parse(&guard.retry_safety)?;
    // The marker means the external result may be unknown. Idempotency only
    // permits another attempt when it is explicitly retryable and budget
    // remains; it does not turn an exhausted/non-retryable unknown result into
    // a known failure. Those cases require reconciliation too.
    let has_retry_budget = claim.lease.attempt_number < claim.max_attempts;
    let may_retry = error.retryable && has_retry_budget;
    let external_started = guard.external_operation_started || guard.operation_external_started;
    let compensation_confirmed = accept_confirmed_compensation && guard.confirmed_compensation;
    let indeterminate = external_started
        && !compensation_confirmed
        && (retry_safety != JobRetrySafety::Idempotent
            || guard.cancel_requested
            || !may_retry
            || guard.has_unresolved_operation);
    let cancelled = guard.cancel_requested && (!external_started || compensation_confirmed);
    let retry = !cancelled && !indeterminate && may_retry;
    let attempt_status = if indeterminate {
        "indeterminate"
    } else if cancelled {
        "cancelled"
    } else if retry {
        "retry_scheduled"
    } else {
        "failed"
    };
    let attempt = execute(
        &transaction,
        "UPDATE job_attempts SET status = $6, error_code = $7, error_message = $8, finished_at = now() \
         WHERE tenant_id = $1 AND job_id = $2 AND attempt_number = $3 \
           AND lease_owner = $4 AND generation = $5 AND status = 'running'",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.attempt_number.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            attempt_status.to_owned().into(),
            if indeterminate { "external_outcome_unknown".to_owned() } else { error.code.clone() }.into(),
            if indeterminate {
                "External operation may have completed; reconciliation or explicit human resolution is required".to_owned()
            } else {
                error.message.clone()
            }.into(),
        ],
    )
    .await?;
    if attempt.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(None);
    }

    if indeterminate {
        let job = execute(
            &transaction,
            "UPDATE jobs SET status = 'indeterminate', lease_owner = NULL, lease_until = NULL, \
                    manual_retry_authorized = false, updated_at = now(), \
                    last_error_code = 'external_outcome_unknown', \
                    last_error_message = 'External operation may have completed; reconciliation or explicit human resolution is required' \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4 AND lease_until > now()",
            vec![
                claim.lease.tenant_id.into(),
                claim.lease.job_id.into(),
                claim.lease.lease_owner.into(),
                claim.lease.generation.into(),
            ],
        )
        .await?;
        if job.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(None);
        }
    } else if cancelled {
        let job = execute(
            &transaction,
            "UPDATE jobs SET status = 'cancelled', lease_owner = NULL, lease_until = NULL, \
                    completed_at = now(), updated_at = now(), last_error_code = $5, last_error_message = $6 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4 AND lease_until > now()",
            vec![
                claim.lease.tenant_id.into(),
                claim.lease.job_id.into(),
                claim.lease.lease_owner.into(),
                claim.lease.generation.into(),
                error.code.clone().into(),
                error.message.clone().into(),
            ],
        )
        .await?;
        if job.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(None);
        }
    } else if retry {
        let job = execute(
            &transaction,
            "UPDATE jobs SET status = 'retry_waiting', available_at = now() + ($5::bigint * interval '1 millisecond'), \
                    lease_owner = NULL, lease_until = NULL, updated_at = now(), \
                    last_error_code = $6, last_error_message = $7 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4 AND lease_until > now()",
            vec![
                claim.lease.tenant_id.into(),
                claim.lease.job_id.into(),
                claim.lease.lease_owner.into(),
                claim.lease.generation.into(),
                duration_millis(delay).into(),
                error.code.clone().into(),
                error.message.clone().into(),
            ],
        )
        .await?;
        if job.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(None);
        }
    } else {
        let job = execute(
            &transaction,
            "UPDATE jobs SET status = 'failed', lease_owner = NULL, lease_until = NULL, \
                    completed_at = now(), updated_at = now(), last_error_code = $5, last_error_message = $6 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4 AND lease_until > now()",
            vec![
                claim.lease.tenant_id.into(),
                claim.lease.job_id.into(),
                claim.lease.lease_owner.into(),
                claim.lease.generation.into(),
                error.code.clone().into(),
                error.message.clone().into(),
            ],
        )
        .await?;
        if job.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(None);
        }
    }
    reconcile_active_job_operation_in(
        &transaction,
        &claim.lease,
        if indeterminate {
            "Job Attempt ended while its external Operation outcome requires reconciliation"
        } else {
            &error.message
        },
    )
    .await?;
    if indeterminate {
        execute(
            &transaction,
            "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
             WHERE tenant_id=$1 AND owner_kind IN ('job','operation') AND job_id=$2 \
               AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
            vec![claim.lease.tenant_id.into(), claim.lease.job_id.into(), claim.lease.attempt_number.into(), claim.lease.generation.into(), claim.lease.lease_owner.into()],
        )
        .await?;
    } else if retry && external_started {
        execute(
            &transaction,
            "UPDATE resource_execution_ownerships SET state='active',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
             WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_attempt_number=$3 \
               AND job_generation=$4 AND job_lease_owner=$5",
            vec![claim.lease.tenant_id.into(), claim.lease.job_id.into(), claim.lease.attempt_number.into(), claim.lease.generation.into(), claim.lease.lease_owner.into()],
        )
        .await?;
    } else {
        execute(
            &transaction,
            "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind IN ('job','operation') \
               AND job_id=$2 AND job_attempt_number=$3 AND job_lease_owner=$4 AND job_generation=$5",
            vec![claim.lease.tenant_id.into(), claim.lease.job_id.into(), claim.lease.attempt_number.into(), claim.lease.lease_owner.into(), claim.lease.generation.into()],
        )
        .await?;
    }
    let (event_type, event_key) = if indeterminate {
        (
            "job.indeterminate",
            format!(
                "job:{}:indeterminate:{}",
                claim.lease.job_id, claim.lease.generation
            ),
        )
    } else if cancelled {
        (
            "job.cancelled",
            format!("job:{}:cancelled", claim.lease.job_id),
        )
    } else if retry {
        (
            "job.retry_scheduled",
            format!(
                "job:{}:retry_scheduled:{}",
                claim.lease.job_id, claim.lease.generation
            ),
        )
    } else {
        (
            "job.failed",
            format!(
                "job:{}:failed:{}",
                claim.lease.job_id, claim.lease.generation
            ),
        )
    };
    append_raw_job_event(
        &transaction,
        claim.lease.tenant_id,
        claim.lease.job_id,
        &event_key,
        event_type,
        json!({
            "job_id": claim.lease.job_id,
            "attempt_number": claim.lease.attempt_number,
            "generation": claim.lease.generation,
            "retry_safety": retry_safety.as_str(),
            "external_operation_started": external_started,
            "confirmed_compensation": compensation_confirmed,
            "error_code": if indeterminate { "external_outcome_unknown" } else { error.code.as_str() },
            "retryable": error.retryable,
            "cancel_requested": guard.cancel_requested,
        }),
    )
    .await?;
    transaction.commit().await?;
    Ok(Some(if indeterminate {
        "indeterminate"
    } else if cancelled {
        "cancelled"
    } else if retry {
        "retry_scheduled"
    } else {
        "failed"
    }))
}

async fn cancel_claim(
    db: &DatabaseConnection,
    claim: &ClaimedJob,
    reason: &str,
) -> Result<Option<&'static str>, JobsError> {
    let reason = bounded_text(reason, MAX_ERROR_MESSAGE_LENGTH, "cancelled by handler");
    let transaction = db.begin().await?;
    let Some(guard) = lock_current_claim(&transaction, &claim.lease).await? else {
        transaction.rollback().await?;
        return Ok(None);
    };
    let external_started = guard.external_operation_started || guard.operation_external_started;
    let (status, error_code, error_message) = if external_started {
        (
            "indeterminate",
            "external_outcome_unknown",
            "External operation may have completed; reconciliation or explicit human resolution is required".to_owned(),
        )
    } else {
        ("cancelled", "cancelled", reason.clone())
    };
    let attempt = execute(
        &transaction,
        "UPDATE job_attempts SET status = $6, error_code = $7, error_message = $8, finished_at = now() \
         WHERE tenant_id = $1 AND job_id = $2 AND attempt_number = $3 \
           AND lease_owner = $4 AND generation = $5 AND status = 'running'",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.attempt_number.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            status.to_owned().into(),
            error_code.into(),
            error_message.clone().into(),
        ],
    )
    .await?;
    if attempt.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(None);
    }
    let completed_at = if status == "cancelled" {
        "now()"
    } else {
        "NULL"
    };
    let job = execute(
        &transaction,
        &format!(
            "UPDATE jobs SET status = $5, lease_owner = NULL, lease_until = NULL, \
                    cancel_requested_at = COALESCE(cancel_requested_at, now()), \
                    completed_at = {completed_at}, updated_at = now(), last_error_code = $6, last_error_message = $7 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4 AND lease_until > now()"
        ),
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            status.to_owned().into(),
            error_code.into(),
            error_message.clone().into(),
        ],
    )
    .await?;
    if job.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(None);
    }
    reconcile_active_job_operation_in(
        &transaction,
        &claim.lease,
        if status == "indeterminate" {
            "Job cancellation occurred while an Operation Run outcome required reconciliation"
        } else {
            &reason
        },
    )
    .await?;
    if status == "indeterminate" {
        execute(
            &transaction,
            "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() \
             WHERE tenant_id=$1 AND owner_kind IN ('job','operation') AND job_id=$2 \
               AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5",
            vec![claim.lease.tenant_id.into(), claim.lease.job_id.into(), claim.lease.attempt_number.into(), claim.lease.generation.into(), claim.lease.lease_owner.into()],
        )
        .await?;
    } else {
        execute(
            &transaction,
        "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind IN ('job','operation') \
           AND job_id=$2 AND job_attempt_number=$3 AND job_lease_owner=$4 AND job_generation=$5",
        vec![claim.lease.tenant_id.into(), claim.lease.job_id.into(), claim.lease.attempt_number.into(), claim.lease.lease_owner.into(), claim.lease.generation.into()],
        )
        .await?;
    }
    let (event_type, event_key) = if status == "indeterminate" {
        (
            "job.indeterminate",
            format!(
                "job:{}:indeterminate:{}",
                claim.lease.job_id, claim.lease.generation
            ),
        )
    } else {
        (
            "job.cancelled",
            format!("job:{}:cancelled", claim.lease.job_id),
        )
    };
    append_raw_job_event(
        &transaction,
        claim.lease.tenant_id,
        claim.lease.job_id,
        &event_key,
        event_type,
        json!({
            "job_id": claim.lease.job_id,
            "status": status,
            "reason": if status == "indeterminate" { "external_outcome_unknown" } else { reason.as_str() },
            "external_operation_started": external_started,
            "retry_safety": guard.retry_safety,
        }),
    )
    .await?;
    transaction.commit().await?;
    Ok(Some(if status == "indeterminate" {
        "indeterminate"
    } else {
        "cancelled"
    }))
}

/// Claim the next Job lifecycle event for the WorkPlan projection consumer.
/// Non-Job events remain available to their own dispatchers.
pub async fn claim_job_outbox_event(
    db: &DatabaseConnection,
    lease_duration: Duration,
) -> Result<Option<OutboxEvent>, JobsError> {
    let owner = Uuid::new_v4();
    Ok(fetch_one(
        db,
        "WITH candidate AS ( SELECT event.id FROM event_outbox event WHERE event.delivered_at IS NULL AND event.available_at<=now() AND (event.lease_until IS NULL OR event.lease_until<=now()) AND event.event_type LIKE 'job.%' AND event.aggregate_type='job' AND EXISTS (SELECT 1 FROM work_plan_task_jobs link WHERE link.tenant_id=event.tenant_id AND link.job_id=event.aggregate_id) ORDER BY event.available_at,event.created_at,event.id LIMIT 1 FOR UPDATE OF event SKIP LOCKED ) UPDATE event_outbox event SET lease_owner=$1,lease_until=now()+($2::bigint*interval '1 millisecond'),generation=event.generation+1,attempts=event.attempts+1,updated_at=now() FROM candidate WHERE event.id=candidate.id RETURNING event.id,event.tenant_id,event.event_key,event.event_type,event.aggregate_type,event.aggregate_id,event.payload,event.attempts,event.generation,event.lease_owner,event.lease_until",
        vec![owner.into(), duration_millis(lease_duration).into()],
    )
    .await?)
}

/// Claim one durable event for an outbox dispatcher. Claims are fenced in the
/// same way as Jobs; this foundation deliberately does not choose or require
/// an external broker.
pub async fn claim_outbox_event(
    db: &DatabaseConnection,
    lease_duration: Duration,
) -> Result<Option<OutboxEvent>, JobsError> {
    let owner = Uuid::new_v4();
    Ok(fetch_one(
        db,
        "WITH candidate AS ( \
             SELECT id FROM event_outbox WHERE delivered_at IS NULL AND available_at <= now() \
               AND (lease_until IS NULL OR lease_until <= now()) \
             ORDER BY available_at ASC, created_at ASC, id ASC \
             LIMIT 1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE event_outbox event SET lease_owner = $1, \
             lease_until = now() + ($2::bigint * interval '1 millisecond'), \
             generation = event.generation + 1, attempts = event.attempts + 1, updated_at = now() \
         FROM candidate WHERE event.id = candidate.id \
         RETURNING event.id, event.tenant_id, event.event_key, event.event_type, \
                   event.aggregate_type, event.aggregate_id, event.payload, event.attempts, \
                   event.generation, event.lease_owner, event.lease_until",
        vec![owner.into(), duration_millis(lease_duration).into()],
    )
    .await?)
}

pub async fn acknowledge_outbox_event(
    db: &impl ConnectionTrait,
    lease: &OutboxLease,
) -> Result<bool, JobsError> {
    let result = execute(
        db,
        "UPDATE event_outbox SET delivered_at = now(), lease_owner = NULL, lease_until = NULL, \
                updated_at = now() \
         WHERE tenant_id = $1 AND id = $2 AND delivered_at IS NULL \
           AND lease_owner = $3 AND generation = $4 AND lease_until > now()",
        vec![
            lease.tenant_id.into(),
            lease.event_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
        ],
    )
    .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn retry_outbox_event(
    db: &impl ConnectionTrait,
    lease: &OutboxLease,
    error: JobExecutionError,
    delay: Duration,
) -> Result<bool, JobsError> {
    let error = sanitize_execution_error(error);
    let result = execute(
        db,
        "UPDATE event_outbox SET available_at = now() + ($5::bigint * interval '1 millisecond'), \
                lease_owner = NULL, lease_until = NULL, last_error_code = $6, \
                last_error_message = $7, updated_at = now() \
         WHERE tenant_id = $1 AND id = $2 AND delivered_at IS NULL \
           AND lease_owner = $3 AND generation = $4 AND lease_until > now()",
        vec![
            lease.tenant_id.into(),
            lease.event_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
            duration_millis(delay).into(),
            error.code.into(),
            error.message.into(),
        ],
    )
    .await?;
    Ok(result.rows_affected() == 1)
}

async fn append_job_event(
    db: &impl ConnectionTrait,
    job: &JobRecord,
    event_key: &str,
    event_type: &str,
    payload: JsonValue,
) -> Result<(), JobsError> {
    append_outbox_event(
        db,
        job.tenant_id,
        event_key,
        event_type,
        "job",
        job.id,
        payload,
    )
    .await
}

async fn append_raw_job_event(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    job_id: Uuid,
    event_key: &str,
    event_type: &str,
    payload: JsonValue,
) -> Result<(), JobsError> {
    append_outbox_event(db, tenant_id, event_key, event_type, "job", job_id, payload).await
}

fn validate_enqueue(mut input: EnqueueJob) -> Result<EnqueueJob, JobsError> {
    input.kind = validate_kind(input.kind)?;
    if !input.payload.is_object() {
        return Err(JobsError::Invalid("Job payload must be a JSON object"));
    }
    if contains_sensitive_key(&input.payload) {
        return Err(JobsError::Invalid(
            "Job payload must not contain credentials, tokens, passwords or private keys",
        ));
    }
    if serde_json::to_vec(&input.payload).map_or(true, |bytes| bytes.len() > MAX_PAYLOAD_BYTES) {
        return Err(JobsError::Invalid("Job payload exceeds 256 KiB"));
    }
    if !(-100..=100).contains(&input.priority) {
        return Err(JobsError::Invalid(
            "Job priority must be between -100 and 100",
        ));
    }
    if !(1..=25).contains(&input.max_attempts) {
        return Err(JobsError::Invalid("max_attempts must be between 1 and 25"));
    }
    input.idempotency_key = input
        .idempotency_key
        .map(|key| key.trim().to_owned())
        .filter(|key| !key.is_empty());
    if input
        .idempotency_key
        .as_ref()
        .is_some_and(|key| key.len() > MAX_IDEMPOTENCY_KEY_LENGTH)
    {
        return Err(JobsError::Invalid("idempotency_key exceeds 255 bytes"));
    }
    Ok(input)
}

fn validate_kind(kind: String) -> Result<String, JobsError> {
    let kind = kind.trim().to_ascii_lowercase();
    if kind.is_empty()
        || kind.len() > MAX_KIND_LENGTH
        || !kind.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
    {
        return Err(JobsError::Invalid(
            "Job kind must be 1-100 lowercase ASCII letters, digits, '.', '_' or '-'",
        ));
    }
    Ok(kind)
}

fn validate_result(result: &JsonValue) -> Result<(), JobsError> {
    if !result.is_object() {
        return Err(JobsError::Invalid(
            "Job handler result must be a JSON object",
        ));
    }
    if contains_sensitive_key(result) {
        return Err(JobsError::Invalid(
            "Job result must not contain credentials, tokens, passwords or private keys",
        ));
    }
    if serde_json::to_vec(result).map_or(true, |bytes| bytes.len() > MAX_RESULT_BYTES) {
        return Err(JobsError::Invalid("Job handler result exceeds 64 KiB"));
    }
    Ok(())
}

fn validate_event_envelope(
    event_key: &str,
    event_type: &str,
    aggregate_type: &str,
    payload: &JsonValue,
) -> Result<(), JobsError> {
    if event_key.trim().is_empty() || event_key.len() > MAX_IDEMPOTENCY_KEY_LENGTH {
        return Err(JobsError::Invalid("event_key must be 1-255 bytes"));
    }
    if event_type.trim().is_empty() || event_type.len() > 150 {
        return Err(JobsError::Invalid("event_type must be 1-150 bytes"));
    }
    if aggregate_type.trim().is_empty() || aggregate_type.len() > 100 {
        return Err(JobsError::Invalid("aggregate_type must be 1-100 bytes"));
    }
    if !payload.is_object()
        || serde_json::to_vec(payload).map_or(true, |bytes| bytes.len() > MAX_RESULT_BYTES)
    {
        return Err(JobsError::Invalid(
            "outbox payload must be a JSON object up to 64 KiB",
        ));
    }
    if contains_sensitive_key(payload) {
        return Err(JobsError::Invalid(
            "outbox payload must not contain credentials, tokens, passwords or private keys",
        ));
    }
    Ok(())
}

pub(crate) fn contains_sensitive_key(value: &JsonValue) -> bool {
    match value {
        JsonValue::Object(object) => object.iter().any(|(key, value)| {
            // `authorization_id` is a safe reference only when its value is
            // actually a UUID. Keep rejecting bearer tokens or other secret
            // strings even when they are placed under this field name.
            let is_discovery_authorization_reference = key.eq_ignore_ascii_case("authorization_id")
                && value
                    .as_str()
                    .is_some_and(|candidate| Uuid::parse_str(candidate).is_ok());
            (!is_discovery_authorization_reference && is_sensitive_key(key))
                || contains_sensitive_key(value)
        }),
        JsonValue::Array(items) => items.iter().any(contains_sensitive_key),
        _ => false,
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    [
        "password",
        "passphrase",
        "secret",
        "token",
        "credential",
        "private_key",
        "privatekey",
        "priv_key",
        "authorization",
        "api_key",
        "apikey",
        "community",
        "auth_key",
        "snmp_v3_auth",
        "snmp_v3_priv",
    ]
    .iter()
    .any(|needle| key.contains(needle))
}

fn sanitize_execution_error(mut error: JobExecutionError) -> JobExecutionError {
    error.code = bounded_text(&error.code, MAX_ERROR_CODE_LENGTH, "job_failed")
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || "._-".contains(character) {
                character.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if error.code.is_empty() {
        error.code = "job_failed".into();
    }
    let lower = error.message.to_ascii_lowercase();
    if [
        "password",
        "passphrase",
        "secret",
        "token",
        "private_key",
        "authorization",
        "api_key",
        "community",
        "auth_key",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        error.message = "Job execution failed; sensitive error details were redacted".into();
    } else {
        error.message = bounded_text(
            &error.message,
            MAX_ERROR_MESSAGE_LENGTH,
            "Job handler failed",
        );
    }
    error
}

fn bounded_text(value: &str, max_chars: usize, fallback: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        return fallback.to_owned();
    }
    value.chars().take(max_chars).collect()
}

fn retry_delay(attempt_number: i16, config: &WorkerConfig) -> Duration {
    let exponent = attempt_number.saturating_sub(1).clamp(0, 16) as u32;
    config
        .base_backoff
        .saturating_mul(1_u32 << exponent)
        .min(config.max_backoff)
}

fn duration_millis(duration: Duration) -> i64 {
    duration.as_millis().clamp(100, 60 * 60 * 1_000) as i64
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

#[cfg(test)]
mod tests {
    use super::{
        EnqueueJob, JobExecutionError, JobsError, WorkerConfig, retry_delay,
        sanitize_execution_error, validate_enqueue, validate_event_envelope, validate_kind,
        validate_result,
    };
    use serde_json::json;
    use std::time::Duration;
    use uuid::Uuid;

    fn sample_job() -> EnqueueJob {
        EnqueueJob {
            kind: " Example.Task ".into(),
            payload: json!({ "resource_id": "a" }),
            idempotency_key: Some(" request-1 ".into()),
            priority: 0,
            max_attempts: 5,
            available_at: None,
            requested_by_principal_id: None,
        }
    }

    #[test]
    fn validates_and_normalizes_job_envelopes() {
        let normalized = validate_enqueue(sample_job()).unwrap();
        assert_eq!(normalized.kind, "example.task");
        assert_eq!(normalized.idempotency_key.as_deref(), Some("request-1"));

        assert!(matches!(
            validate_enqueue(EnqueueJob {
                payload: json!(["not", "an", "object"]),
                ..sample_job()
            }),
            Err(JobsError::Invalid(_))
        ));
        assert!(matches!(
            validate_enqueue(EnqueueJob {
                max_attempts: 26,
                ..sample_job()
            }),
            Err(JobsError::Invalid(_))
        ));
        assert!(matches!(
            validate_enqueue(EnqueueJob {
                payload: json!({ "nested": { "api_token": "not-persisted" } }),
                ..sample_job()
            }),
            Err(JobsError::Invalid(_))
        ));
        assert!(
            validate_enqueue(EnqueueJob {
                payload: json!({ "authorization_id": Uuid::new_v4() }),
                ..sample_job()
            })
            .is_ok()
        );
        assert!(matches!(
            validate_enqueue(EnqueueJob {
                payload: json!({ "authorization": "Bearer secret" }),
                ..sample_job()
            }),
            Err(JobsError::Invalid(_))
        ));
        assert!(matches!(
            validate_enqueue(EnqueueJob {
                payload: json!({ "authorization_id": "Bearer secret" }),
                ..sample_job()
            }),
            Err(JobsError::Invalid(_))
        ));
        assert!(matches!(
            validate_kind("bad kind".into()),
            Err(JobsError::Invalid(_))
        ));
    }

    #[test]
    fn retry_backoff_grows_exponentially_and_is_capped() {
        let config = WorkerConfig {
            base_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(10),
            ..WorkerConfig::default()
        };
        assert_eq!(retry_delay(1, &config), Duration::from_secs(2));
        assert_eq!(retry_delay(2, &config), Duration::from_secs(4));
        assert_eq!(retry_delay(3, &config), Duration::from_secs(8));
        assert_eq!(retry_delay(4, &config), Duration::from_secs(10));
        assert_eq!(retry_delay(20, &config), Duration::from_secs(10));
    }

    #[test]
    fn validates_worker_results_and_outbox_envelopes() {
        assert!(validate_result(&json!({ "ok": true })).is_ok());
        assert!(validate_result(&json!("not an object")).is_err());
        assert!(validate_result(&json!({ "credentials": { "password": "hidden" } })).is_err());
        assert!(
            validate_event_envelope(
                "event-1",
                "resource.updated",
                "resource",
                &json!({ "resource_id": Uuid::new_v4() }),
            )
            .is_ok()
        );
        assert!(validate_event_envelope("", "resource.updated", "resource", &json!({})).is_err());
    }

    #[test]
    fn redacts_sensitive_handler_error_details() {
        let redacted = sanitize_execution_error(JobExecutionError::new(
            "remote_failure",
            "request failed with authorization token=abc123",
            true,
        ));
        assert_eq!(
            redacted.message,
            "Job execution failed; sensitive error details were redacted"
        );
        assert_eq!(redacted.code, "remote_failure");
    }
}
