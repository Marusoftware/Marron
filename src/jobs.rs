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
         RETURNING id, tenant_id, kind, payload, status, priority, available_at, max_attempts, \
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
        "SELECT id, tenant_id, kind, payload, status, priority, available_at, max_attempts, \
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
        "SELECT id, tenant_id, kind, payload, status, priority, available_at, max_attempts, \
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
        "SELECT id, tenant_id, job_id, attempt_number, lease_owner, generation, status, \
                result, error_code, error_message, started_at, finished_at \
         FROM job_attempts WHERE tenant_id = $1 AND job_id = $2 \
         ORDER BY attempt_number DESC LIMIT $3",
        vec![tenant_id.into(), job_id.into(), limit.clamp(1, 100).into()],
    )
    .await?)
}

/// Cancellation of queued work is immediate. Running handlers receive a
/// cooperative cancellation signal on their next worker heartbeat; the lease
/// remains held until the handler returns or expires.
pub async fn request_cancellation(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
) -> Result<CancellationOutcome, JobsError> {
    let transaction = db.begin().await?;
    let state: Option<CancelState> = fetch_one(
        &transaction,
        "SELECT status, cancel_requested_at FROM jobs \
         WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), job_id.into()],
    )
    .await?;
    let Some(state) = state else {
        return Err(JobsError::NotFound);
    };
    let outcome = match state.status.as_str() {
        "queued" => {
            execute(
                &transaction,
                "UPDATE jobs SET status = 'cancelled', cancel_requested_at = now(), \
                        completed_at = now(), updated_at = now() \
                 WHERE tenant_id = $1 AND id = $2 AND status = 'queued'",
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
        _ => CancellationOutcome::AlreadyFinished,
    };
    transaction.commit().await?;
    Ok(outcome)
}

#[derive(FromQueryResult)]
struct CancelState {
    status: String,
    cancel_requested_at: Option<DateTime<Utc>>,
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
    Cancelled { reason: String },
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
    cancellation: watch::Receiver<bool>,
}

impl JobContext {
    pub fn lease(&self) -> &JobLease {
        &self.lease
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

#[async_trait]
pub trait JobHandler: Send + Sync + 'static {
    async fn execute(
        &self,
        context: JobContext,
        payload: JsonValue,
    ) -> Result<JsonValue, JobHandlerError>;
}

#[derive(Clone, Default)]
pub struct JobRegistry {
    handlers: Arc<HashMap<String, Arc<dyn JobHandler>>>,
}

impl JobRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, kind: &str, handler: impl JobHandler) -> Result<(), JobsError> {
        let kind = validate_kind(kind.to_owned())?;
        let handlers = Arc::make_mut(&mut self.handlers);
        if handlers.contains_key(&kind) {
            return Err(JobsError::Invalid(
                "a handler is already registered for this kind",
            ));
        }
        handlers.insert(kind, Arc::new(handler));
        Ok(())
    }

    fn kinds(&self) -> Vec<String> {
        let mut kinds = self.handlers.keys().cloned().collect::<Vec<_>>();
        kinds.sort();
        kinds
    }

    fn get(&self, kind: &str) -> Option<Arc<dyn JobHandler>> {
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

    /// Claim and execute at most one registered Job. Multiple Core processes
    /// may run this method concurrently; PostgreSQL `SKIP LOCKED` arbitrates
    /// claims while generation fencing rejects delayed owners.
    pub async fn run_once(&self) -> Result<WorkerTick, JobsError> {
        let kinds = self.registry.kinds();
        if kinds.is_empty() {
            return Ok(WorkerTick::Idle);
        }
        let Some(claim) = claim_next_job(&self.db, &kinds, self.config.lease_duration).await?
        else {
            return Ok(WorkerTick::Idle);
        };
        let Some(handler) = self.registry.get(&claim.kind) else {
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
            cancellation: cancel_rx,
        };
        let payload = claim.payload.clone();
        let mut task = tokio::spawn(async move { handler.execute(context, payload).await });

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
                        renew_job_lease(&self.db, &claim.lease, self.config.lease_duration),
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
                if cancel_claim(&self.db, claim, &reason).await? {
                    Ok(WorkerTick::Processed {
                        job_id: claim.lease.job_id,
                        status: "cancelled",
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
        }
    }

    /// Long-running loop. An empty registry is a safe idle worker; unregistered
    /// Job kinds are not claimed and remain available to a later handler.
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
}

async fn claim_next_job(
    db: &DatabaseConnection,
    kinds: &[String],
    lease_duration: Duration,
) -> Result<Option<ClaimedJob>, JobsError> {
    if kinds.is_empty() {
        return Ok(None);
    }
    let placeholders = (1..=kinds.len())
        .map(|index| format!("${index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT id, tenant_id, kind, payload, status, attempts, max_attempts, \
                lease_owner, generation, (cancel_requested_at IS NOT NULL) AS cancel_requested \
         FROM jobs WHERE kind IN ({placeholders}) AND ( \
             (status = 'queued' AND available_at <= now()) OR \
             (status = 'running' AND lease_until <= now()) \
         ) ORDER BY priority DESC, available_at ASC, created_at ASC, id ASC \
         LIMIT 1 FOR UPDATE SKIP LOCKED"
    );
    let kind_values = kinds.iter().cloned().map(Value::from).collect::<Vec<_>>();
    let transaction = db.begin().await?;
    for _ in 0..MAX_CLAIM_SCAN {
        let Some(candidate): Option<ClaimCandidate> =
            fetch_one(&transaction, &sql, kind_values.clone()).await?
        else {
            transaction.commit().await?;
            return Ok(None);
        };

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

            if candidate.cancel_requested {
                execute(
                    &transaction,
                    "UPDATE jobs SET status = 'cancelled', lease_owner = NULL, lease_until = NULL, \
                            completed_at = now(), updated_at = now() \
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
                append_raw_job_event(
                    &transaction,
                    candidate.tenant_id,
                    candidate.id,
                    &format!("job:{}:cancelled", candidate.id),
                    "job.cancelled",
                    json!({ "job_id": candidate.id, "status": "cancelled", "after_lease_expiry": true }),
                )
                .await?;
                continue;
            }

            if candidate.attempts >= candidate.max_attempts {
                execute(
                    &transaction,
                    "UPDATE jobs SET status = 'failed', lease_owner = NULL, lease_until = NULL, \
                            completed_at = now(), updated_at = now(), \
                            last_error_code = 'lease_expired', \
                            last_error_message = 'Job exhausted its attempts after a worker lease expired' \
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
                append_raw_job_event(
                    &transaction,
                    candidate.tenant_id,
                    candidate.id,
                    &format!("job:{}:failed:{}", candidate.id, candidate.generation),
                    "job.failed",
                    json!({ "job_id": candidate.id, "status": "failed", "reason": "lease_expired" }),
                )
                .await?;
                continue;
            }
        }

        let owner = Uuid::new_v4();
        let claimed: Option<ClaimedRow> = fetch_one(
            &transaction,
            "UPDATE jobs SET status = 'running', attempts = attempts + 1, \
                    lease_owner = $3, lease_until = now() + ($4::bigint * interval '1 millisecond'), \
                    generation = generation + 1, started_at = COALESCE(started_at, now()), updated_at = now() \
             WHERE tenant_id = $1 AND id = $2 AND ( \
                 (status = 'queued' AND available_at <= now()) OR \
                 (status = 'running' AND lease_until <= now()) \
             ) \
             RETURNING id, tenant_id, kind, payload, attempts, max_attempts, lease_owner, generation, lease_until",
            vec![
                candidate.tenant_id.into(),
                candidate.id.into(),
                owner.into(),
                duration_millis(lease_duration).into(),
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
             (id, tenant_id, job_id, attempt_number, lease_owner, generation, status) \
             VALUES ($1, $2, $3, $4, $5, $6, 'running')",
            vec![
                attempt_id.into(),
                claimed.tenant_id.into(),
                claimed.id.into(),
                attempt_number.into(),
                claimed.lease_owner.into(),
                claimed.generation.into(),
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

async fn renew_job_lease(
    db: &DatabaseConnection,
    lease: &JobLease,
    duration: Duration,
) -> Result<Option<bool>, JobsError> {
    let renewed: Option<RenewedLease> = fetch_one(
        db,
        "UPDATE jobs SET lease_until = now() + ($5::bigint * interval '1 millisecond'), updated_at = now() \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
           AND lease_owner = $3 AND generation = $4 AND lease_until > now() \
         RETURNING (cancel_requested_at IS NOT NULL) AS cancel_requested",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
            duration_millis(duration).into(),
        ],
    )
    .await?;
    Ok(renewed.map(|row| row.cancel_requested))
}

#[derive(FromQueryResult)]
struct RenewedLease {
    cancel_requested: bool,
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
    execute(
        &transaction,
        "UPDATE jobs SET status = 'succeeded', result = $5, lease_owner = NULL, lease_until = NULL, \
                completed_at = now(), updated_at = now(), last_error_code = NULL, last_error_message = NULL \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running' AND lease_owner = $3 AND generation = $4",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            result.clone().into(),
        ],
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
}

async fn lock_current_claim(
    transaction: &sea_orm::DatabaseTransaction,
    lease: &JobLease,
) -> Result<Option<ClaimGuard>, JobsError> {
    Ok(fetch_one(
        transaction,
        "SELECT (cancel_requested_at IS NOT NULL) AS cancel_requested FROM jobs \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
           AND lease_owner = $3 AND generation = $4 AND lease_until > now() \
         FOR UPDATE",
        vec![
            lease.tenant_id.into(),
            lease.job_id.into(),
            lease.lease_owner.into(),
            lease.generation.into(),
        ],
    )
    .await?)
}

async fn fail_claim(
    db: &DatabaseConnection,
    claim: &ClaimedJob,
    error: JobExecutionError,
    delay: Duration,
) -> Result<Option<&'static str>, JobsError> {
    let error = sanitize_execution_error(error);
    let transaction = db.begin().await?;
    let Some(guard) = lock_current_claim(&transaction, &claim.lease).await? else {
        transaction.rollback().await?;
        return Ok(None);
    };
    // A cancellation request takes precedence over retry. Do not re-queue a
    // Job that was explicitly cancelled while its handler was running.
    let cancelled = guard.cancel_requested;
    let retry = !cancelled && error.retryable && claim.lease.attempt_number < claim.max_attempts;
    let attempt_status = if cancelled {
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
            error.code.clone().into(),
            error.message.clone().into(),
        ],
    )
    .await?;
    if attempt.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(None);
    }
    if cancelled {
        execute(
            &transaction,
            "UPDATE jobs SET status = 'cancelled', lease_owner = NULL, lease_until = NULL, \
                    completed_at = now(), updated_at = now(), last_error_code = $5, last_error_message = $6 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4",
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
    } else if retry {
        execute(
            &transaction,
            "UPDATE jobs SET status = 'queued', available_at = now() + ($5::bigint * interval '1 millisecond'), \
                    lease_owner = NULL, lease_until = NULL, updated_at = now(), \
                    last_error_code = $6, last_error_message = $7 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4",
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
    } else {
        execute(
            &transaction,
            "UPDATE jobs SET status = 'failed', lease_owner = NULL, lease_until = NULL, \
                    completed_at = now(), updated_at = now(), last_error_code = $5, last_error_message = $6 \
             WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND generation = $4",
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
    }
    let event_type = if cancelled {
        "job.cancelled"
    } else if retry {
        "job.retry_scheduled"
    } else {
        "job.failed"
    };
    let event_key = if cancelled {
        format!("job:{}:cancelled", claim.lease.job_id)
    } else {
        format!(
            "job:{}:{}:{}",
            claim.lease.job_id, attempt_status, claim.lease.generation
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
            "error_code": error.code,
            "retryable": error.retryable,
            "cancel_requested": cancelled,
        }),
    )
    .await?;
    transaction.commit().await?;
    Ok(Some(if cancelled {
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
) -> Result<bool, JobsError> {
    let reason = bounded_text(reason, MAX_ERROR_MESSAGE_LENGTH, "cancelled by handler");
    let transaction = db.begin().await?;
    if lock_current_claim(&transaction, &claim.lease)
        .await?
        .is_none()
    {
        transaction.rollback().await?;
        return Ok(false);
    }
    let attempt = execute(
        &transaction,
        "UPDATE job_attempts SET status = 'cancelled', error_code = 'cancelled', \
                error_message = $6, finished_at = now() \
         WHERE tenant_id = $1 AND job_id = $2 AND attempt_number = $3 \
           AND lease_owner = $4 AND generation = $5 AND status = 'running'",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.attempt_number.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            reason.clone().into(),
        ],
    )
    .await?;
    if attempt.rows_affected() != 1 {
        transaction.rollback().await?;
        return Ok(false);
    }
    execute(
        &transaction,
        "UPDATE jobs SET status = 'cancelled', lease_owner = NULL, lease_until = NULL, \
                cancel_requested_at = COALESCE(cancel_requested_at, now()), \
                completed_at = now(), updated_at = now(), last_error_code = 'cancelled', last_error_message = $5 \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running' \
           AND lease_owner = $3 AND generation = $4",
        vec![
            claim.lease.tenant_id.into(),
            claim.lease.job_id.into(),
            claim.lease.lease_owner.into(),
            claim.lease.generation.into(),
            reason.clone().into(),
        ],
    )
    .await?;
    append_raw_job_event(
        &transaction,
        claim.lease.tenant_id,
        claim.lease.job_id,
        &format!("job:{}:cancelled", claim.lease.job_id),
        "job.cancelled",
        json!({ "job_id": claim.lease.job_id, "status": "cancelled", "reason": reason }),
    )
    .await?;
    transaction.commit().await?;
    Ok(true)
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

fn contains_sensitive_key(value: &JsonValue) -> bool {
    match value {
        JsonValue::Object(object) => object
            .iter()
            .any(|(key, value)| is_sensitive_key(key) || contains_sensitive_key(value)),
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
