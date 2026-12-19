//! PostgreSQL-backed tests for durable Jobs, Worker fencing, cancellation,
//! attempt history, and the transactional event outbox.
//!
//! Run with `scripts/test-integration.sh` against a disposable PostgreSQL DB.

use std::{
    fs,
    path::PathBuf,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use chrono::Utc;
use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend, Set, Statement,
    TransactionTrait,
};
use sea_orm_migration::MigratorTrait;
use serde_json::{Value, json};
use tokio::{sync::Notify, time::sleep};
use uuid::Uuid;

use crate::{
    entities::{principal, tenant},
    jobs::{
        CancellationOutcome, EnqueueJob, IndeterminateDecision, JobContext, JobExecutionError,
        JobHandler, JobHandlerError, JobRegistry, JobRetrySafety, JobWorker, JobsError,
        OutboxLease, ResolveIndeterminateJob, WorkerConfig, WorkerTick, acknowledge_outbox_event,
        claim_outbox_event, enqueue_job, enqueue_job_in, get_job, list_job_attempts,
        record_outbox_consumption, request_cancellation, resolve_indeterminate_job,
    },
    migration::Migrator,
};

async fn test_database() -> sea_orm::DatabaseConnection {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(6)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Phase 3 Jobs integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply migrations including Phase 3 Jobs foundation");
    db
}

async fn create_tenant(db: &sea_orm::DatabaseConnection) -> Uuid {
    let id = Uuid::new_v4();
    tenant::ActiveModel {
        id: Set(id),
        slug: Set(format!("phase3-jobs-{}", Uuid::new_v4().simple())),
        name: Set("Phase 3 Jobs integration".into()),
        created_at: Set(Utc::now()),
    }
    .insert(db)
    .await
    .expect("create unique Phase 3 test tenant");
    id
}

fn job(kind: &str, key: &str) -> EnqueueJob {
    EnqueueJob {
        kind: kind.into(),
        payload: json!({ "purpose": "integration-test" }),
        idempotency_key: Some(key.into()),
        priority: 0,
        max_attempts: 4,
        available_at: None,
        requested_by_principal_id: None,
    }
}

fn short_worker_config() -> WorkerConfig {
    WorkerConfig {
        poll_interval: Duration::from_millis(50),
        lease_duration: Duration::from_millis(500),
        heartbeat_interval: Duration::from_millis(50),
        base_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_millis(500),
    }
}

#[derive(Clone)]
struct RetryOnce {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl JobHandler for RetryOnce {
    async fn execute(
        &self,
        context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        context
            .begin_external_operation()
            .await
            .expect("mark the external-effect boundary");
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            Err(JobHandlerError::Failed(JobExecutionError::new(
                "temporary_failure",
                "retry this integration fixture",
                true,
            )))
        } else {
            Ok(json!({ "call": call + 1 }))
        }
    }
}

#[derive(Clone)]
struct FencingHandler {
    calls: Arc<AtomicUsize>,
    first_started: Arc<Notify>,
    release_first: Arc<Notify>,
}

#[async_trait]
impl JobHandler for FencingHandler {
    async fn execute(
        &self,
        _context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            self.first_started.notify_one();
            self.release_first.notified().await;
        }
        Ok(json!({ "worker_call": call + 1 }))
    }
}

#[derive(Clone)]
struct WaitBeforeExternalStart {
    started: Arc<Notify>,
}

#[async_trait]
impl JobHandler for WaitBeforeExternalStart {
    async fn execute(
        &self,
        _context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        self.started.notify_one();
        std::future::pending::<()>().await;
        Ok(json!({ "unreachable": true }))
    }
}

#[derive(Clone)]
struct WaitAfterExternalStart {
    calls: Arc<AtomicUsize>,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl JobHandler for WaitAfterExternalStart {
    async fn execute(
        &self,
        context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        context
            .begin_external_operation()
            .await
            .expect("mark external start");
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.release.notified().await;
        Ok(json!({ "completed": true }))
    }
}

#[derive(Clone)]
struct ExternalTimeout;

#[async_trait]
impl JobHandler for ExternalTimeout {
    async fn execute(
        &self,
        context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        context
            .begin_external_operation()
            .await
            .expect("mark external start");
        Err(JobHandlerError::Failed(JobExecutionError::new(
            "device_timeout",
            "timed out while awaiting external operation result",
            true,
        )))
    }
}

#[derive(Clone)]
struct CompleteAfterReconciliation;

#[async_trait]
impl JobHandler for CompleteAfterReconciliation {
    async fn execute(
        &self,
        _context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        Ok(json!({ "reconciled_retry": true }))
    }
}

#[derive(Clone)]
struct WaitForCancellation {
    started: Arc<Notify>,
}

#[async_trait]
impl JobHandler for WaitForCancellation {
    async fn execute(
        &self,
        context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        self.started.notify_one();
        context.cancelled().await;
        Err(JobHandlerError::Failed(JobExecutionError::new(
            "interrupted_operation",
            "handler stopped after observing cancellation",
            true,
        )))
    }
}

async fn expire_job_lease(db: &impl ConnectionTrait, tenant_id: Uuid, job_id: Uuid) {
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE jobs SET lease_until = now() - interval '1 second' \
         WHERE tenant_id = $1 AND id = $2 AND status = 'running'",
        vec![tenant_id.into(), job_id.into()],
    ))
    .await
    .expect("expire the test Job lease without altering its owner or generation");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_jobs_worker_outbox_postgres_integration() {
    let db = test_database().await;
    let tenant_id = create_tenant(&db).await;

    // Job and its outbox event share the caller's transaction.
    let rollback_tx = db.begin().await.expect("begin rollback fixture");
    let rolled_back = enqueue_job_in(
        &rollback_tx,
        tenant_id,
        job("test.rollback", "rollback-key"),
    )
    .await
    .expect("enqueue within transaction");
    rollback_tx.rollback().await.expect("rollback Job enqueue");
    assert!(
        get_job(&db, tenant_id, rolled_back.job.id)
            .await
            .expect("read rolled-back Job")
            .is_none(),
        "a rolled-back domain transaction must not leave a Job"
    );
    let orphan_event = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM event_outbox WHERE tenant_id = $1 AND event_key = $2",
            vec![
                tenant_id.into(),
                format!("job:{}:queued", rolled_back.job.id).into(),
            ],
        ))
        .await
        .expect("inspect rolled-back Job outbox event");
    assert!(
        orphan_event.is_none(),
        "a rolled-back domain transaction must not leave an outbox event"
    );

    let enqueued = enqueue_job(&db, tenant_id, job("test.retry", "retry-key"))
        .await
        .expect("enqueue retry Job");
    assert!(enqueued.created);
    let repeated = enqueue_job(&db, tenant_id, job("test.retry", "retry-key"))
        .await
        .expect("repeat idempotent enqueue");
    assert!(!repeated.created);
    assert_eq!(repeated.job.id, enqueued.job.id);
    assert!(matches!(
        enqueue_job(
            &db,
            tenant_id,
            EnqueueJob {
                payload: json!({ "different": true }),
                ..job("test.retry", "retry-key")
            }
        )
        .await,
        Err(JobsError::IdempotencyConflict)
    ));

    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = JobRegistry::new();
    registry
        .register(
            "test.retry",
            JobRetrySafety::Idempotent,
            RetryOnce {
                calls: calls.clone(),
            },
        )
        .expect("register retry handler");
    let worker =
        JobWorker::new(db.clone(), registry, short_worker_config()).expect("build retry worker");
    assert!(matches!(
        worker.run_once().await.expect("first retry attempt"),
        WorkerTick::Processed {
            status: "retry_scheduled",
            ..
        }
    ));
    sleep(Duration::from_millis(150)).await;
    assert!(matches!(
        worker.run_once().await.expect("second retry attempt"),
        WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));
    let attempts = list_job_attempts(&db, tenant_id, enqueued.job.id, 10)
        .await
        .expect("read retry history");
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].status, "succeeded");
    assert_eq!(attempts[1].status, "retry_scheduled");
    assert!(attempts[0].generation > attempts[1].generation);

    // Expire Worker A's lease and let Worker B reclaim and finish. A's delayed
    // completion must be rejected even though the handler eventually returns.
    let fenced_job = enqueue_job(&db, tenant_id, job("test.fence", "fence-key"))
        .await
        .expect("enqueue fenced Job");
    let fencing_handler = FencingHandler {
        calls: Arc::new(AtomicUsize::new(0)),
        first_started: Arc::new(Notify::new()),
        release_first: Arc::new(Notify::new()),
    };
    let first_started = fencing_handler.first_started.clone();
    let release_first = fencing_handler.release_first.clone();
    let mut fencing_registry_a = JobRegistry::new();
    fencing_registry_a
        .register(
            "test.fence",
            JobRetrySafety::Idempotent,
            fencing_handler.clone(),
        )
        .expect("register fenced handler A");
    let mut fencing_registry_b = JobRegistry::new();
    fencing_registry_b
        .register("test.fence", JobRetrySafety::Idempotent, fencing_handler)
        .expect("register fenced handler B");
    let long_lease_config = WorkerConfig::default();
    let worker_a =
        JobWorker::new(db.clone(), fencing_registry_a, long_lease_config).expect("build Worker A");
    let worker_b = JobWorker::new(db.clone(), fencing_registry_b, short_worker_config())
        .expect("build Worker B");
    let worker_a_task = tokio::spawn(async move { worker_a.run_once().await });
    first_started.notified().await;
    expire_job_lease(&db, tenant_id, fenced_job.job.id).await;
    assert!(matches!(
        worker_b
            .run_once()
            .await
            .expect("Worker B records safe retry after lease loss"),
        WorkerTick::Idle
    ));
    sleep(Duration::from_millis(150)).await;
    assert!(matches!(
        worker_b
            .run_once()
            .await
            .expect("Worker B safely reclaims idempotent Job"),
        WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));
    release_first.notify_one();
    assert!(matches!(
        worker_a_task
            .await
            .expect("join Worker A")
            .expect("Worker A result"),
        WorkerTick::LeaseLost { .. }
    ));
    let fenced_record = get_job(&db, tenant_id, fenced_job.job.id)
        .await
        .expect("read fenced result")
        .expect("fenced Job exists");
    assert_eq!(fenced_record.status, "succeeded");
    assert_eq!(fenced_record.generation, 2);
    assert_eq!(fenced_record.result, Some(json!({ "worker_call": 2 })));
    let fenced_attempts = list_job_attempts(&db, tenant_id, fenced_job.job.id, 10)
        .await
        .expect("read fenced attempt history");
    assert_eq!(fenced_attempts.len(), 2);
    assert_eq!(fenced_attempts[0].status, "succeeded");
    assert_eq!(fenced_attempts[1].status, "lease_lost");

    // Lease expiry before begin_external_operation is known pre-effect even
    // for a non-replayable kind. It can enter backoff and be claimed again.
    let pre_effect_job = enqueue_job(&db, tenant_id, job("test.pre-effect", "pre-effect-key"))
        .await
        .expect("enqueue pre-effect Job");
    let pre_effect_handler = WaitBeforeExternalStart {
        started: Arc::new(Notify::new()),
    };
    let pre_effect_started = pre_effect_handler.started.clone();
    let mut pre_effect_registry_a = JobRegistry::new();
    pre_effect_registry_a
        .register(
            "test.pre-effect",
            JobRetrySafety::NonReplayable,
            pre_effect_handler,
        )
        .expect("register pre-effect handler A");
    let pre_effect_registry_b = JobRegistry::new();
    let pre_effect_worker_a =
        JobWorker::new(db.clone(), pre_effect_registry_a, short_worker_config())
            .expect("build pre-effect Worker A");
    let pre_effect_worker_b =
        JobWorker::new(db.clone(), pre_effect_registry_b, short_worker_config())
            .expect("build pre-effect Worker B");
    let pre_effect_task = tokio::spawn(async move { pre_effect_worker_a.run_once().await });
    pre_effect_started.notified().await;
    expire_job_lease(&db, tenant_id, pre_effect_job.job.id).await;
    assert!(matches!(
        pre_effect_worker_b
            .run_once()
            .await
            .expect("record safe pre-effect lease loss"),
        WorkerTick::Idle
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), pre_effect_task)
            .await
            .expect("expired Worker stops after it loses the lease")
            .expect("join pre-effect Worker")
            .expect("pre-effect Worker result"),
        WorkerTick::LeaseLost { .. }
    ));
    sleep(Duration::from_millis(150)).await;
    let mut pre_effect_registry_c = JobRegistry::new();
    pre_effect_registry_c
        .register(
            "test.pre-effect",
            JobRetrySafety::Idempotent,
            CompleteAfterReconciliation,
        )
        .expect("register mismatched pre-effect handler C");
    let pre_effect_worker_c =
        JobWorker::new(db.clone(), pre_effect_registry_c, short_worker_config())
            .expect("build mismatched pre-effect Worker C");
    assert!(matches!(
        pre_effect_worker_c
            .run_once()
            .await
            .expect("policy mismatch remains unclaimable"),
        WorkerTick::Idle
    ));
    let waiting_record = get_job(&db, tenant_id, pre_effect_job.job.id)
        .await
        .expect("read pre-effect Job with mismatched handler")
        .expect("pre-effect Job exists");
    assert_eq!(waiting_record.status, "retry_waiting");
    assert_eq!(waiting_record.attempts, 1);
    assert_eq!(
        waiting_record.retry_safety.as_deref(),
        Some("non_replayable")
    );
    let mut pre_effect_registry_d = JobRegistry::new();
    pre_effect_registry_d
        .register(
            "test.pre-effect",
            JobRetrySafety::NonReplayable,
            CompleteAfterReconciliation,
        )
        .expect("register matching pre-effect handler D");
    let pre_effect_worker_d =
        JobWorker::new(db.clone(), pre_effect_registry_d, short_worker_config())
            .expect("build matching pre-effect Worker D");
    assert!(matches!(
        pre_effect_worker_d
            .run_once()
            .await
            .expect("claim pre-effect-safe Job with matching handler"),
        WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));
    let pre_effect_attempts = list_job_attempts(&db, tenant_id, pre_effect_job.job.id, 10)
        .await
        .expect("read pre-effect Attempt history");
    assert_eq!(pre_effect_attempts.len(), 2);
    assert_eq!(pre_effect_attempts[1].status, "lease_lost");
    assert!(pre_effect_attempts[1].external_started_at.is_none());

    // Running cancellation is cooperative: the worker signals the handler,
    // and the handler records a terminal cancelled attempt.
    let cancel_job = enqueue_job(&db, tenant_id, job("test.cancel", "cancel-key"))
        .await
        .expect("enqueue cancellable Job");
    let cancel_handler = WaitForCancellation {
        started: Arc::new(Notify::new()),
    };
    let started = cancel_handler.started.clone();
    let mut cancel_registry = JobRegistry::new();
    cancel_registry
        .register("test.cancel", JobRetrySafety::NonReplayable, cancel_handler)
        .expect("register cancellation handler");
    let cancel_worker = JobWorker::new(db.clone(), cancel_registry, short_worker_config())
        .expect("build cancellation worker");
    let cancel_task = tokio::spawn(async move { cancel_worker.run_once().await });
    started.notified().await;
    assert_eq!(
        request_cancellation(&db, tenant_id, cancel_job.job.id)
            .await
            .expect("request cancellation"),
        CancellationOutcome::Requested
    );
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), cancel_task)
            .await
            .expect("worker observes cancellation before timeout")
            .expect("join cancellation worker")
            .expect("cancellation worker result"),
        WorkerTick::Processed {
            status: "cancelled",
            ..
        }
    ));
    assert_eq!(
        get_job(&db, tenant_id, cancel_job.job.id)
            .await
            .expect("read cancelled Job")
            .expect("cancelled Job exists")
            .status,
        "cancelled"
    );
    let cancelled_attempts = list_job_attempts(&db, tenant_id, cancel_job.job.id, 10)
        .await
        .expect("read cancelled attempt history");
    assert_eq!(cancelled_attempts.len(), 1);
    assert_eq!(cancelled_attempts[0].status, "cancelled");
    assert_eq!(
        request_cancellation(&db, tenant_id, cancel_job.job.id)
            .await
            .expect("repeat terminal cancellation"),
        CancellationOutcome::AlreadyFinished
    );

    // An idempotent external attempt may be scheduled for retry while its
    // Resource owner remains fenced. Cancelling that retry must turn the Job
    // Indeterminate and retain the owner until explicit reconciliation.
    let retry_cancel_job = enqueue_job(
        &db,
        tenant_id,
        job(
            "test.retry-cancel-after-external",
            "retry-cancel-after-external",
        ),
    )
    .await
    .expect("enqueue retryable external Job for cancellation test");
    let mut retry_cancel_registry = JobRegistry::new();
    retry_cancel_registry
        .register(
            "test.retry-cancel-after-external",
            JobRetrySafety::Idempotent,
            ExternalTimeout,
        )
        .expect("register retryable external timeout handler");
    let retry_cancel_worker =
        JobWorker::new(db.clone(), retry_cancel_registry, short_worker_config())
            .expect("build retryable external Worker");
    assert!(matches!(
        retry_cancel_worker
            .run_once()
            .await
            .expect("schedule retry after the external boundary"),
        WorkerTick::Processed {
            status: "retry_scheduled",
            ..
        }
    ));
    let retry_cancel_attempts = list_job_attempts(&db, tenant_id, retry_cancel_job.job.id, 10)
        .await
        .expect("read retryable external Attempt");
    assert_eq!(retry_cancel_attempts.len(), 1);
    assert!(retry_cancel_attempts[0].external_started_at.is_some());
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','retry-cancel-resource-owner')",
        vec![resource_id.into(), tenant_id.into()],
    ))
    .await
    .expect("create Resource for retry cancellation ownership");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resource_execution_ownerships \
         (tenant_id,resource_id,owner_kind,job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
         VALUES ($1,$2,'job',$3,$4,$5,$6,resource_execution_next_generation($1,$2),'active',clock_timestamp(),clock_timestamp(),'infinity'::timestamptz)",
        vec![
            tenant_id.into(),
            resource_id.into(),
            retry_cancel_job.job.id.into(),
            retry_cancel_attempts[0].attempt_number.into(),
            retry_cancel_attempts[0].generation.into(),
            retry_cancel_attempts[0].lease_owner.into(),
        ],
    ))
    .await
    .expect("seed the Resource owner retained by the retrying Job");
    assert_eq!(
        request_cancellation(&db, tenant_id, retry_cancel_job.job.id)
            .await
            .expect("cancel retry after an external effect"),
        CancellationOutcome::IndeterminateRequiresResolution
    );
    let retry_cancel_record = get_job(&db, tenant_id, retry_cancel_job.job.id)
        .await
        .expect("read cancelled retry Job")
        .expect("retry Job exists");
    assert_eq!(retry_cancel_record.status, "indeterminate");
    let retained_owner = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT state,lease_expires_at='infinity'::timestamptz AS fenced \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3",
            vec![tenant_id.into(), resource_id.into(), retry_cancel_job.job.id.into()],
        ))
        .await
        .expect("inspect retained Job Resource owner")
        .expect("Indeterminate Job keeps its Resource owner");
    assert_eq!(
        retained_owner
            .try_get_by::<String, _>("state")
            .expect("read Registry state"),
        "indeterminate"
    );
    assert!(
        retained_owner
            .try_get_by::<bool, _>("fenced")
            .expect("read Registry fencing"),
        "a cancelled retry with an external effect must retain an infinite Resource fence"
    );

    // An expired lease after an external operation has started is not proof
    // of failure. Reconcilable and non-replayable kinds become Indeterminate
    // and are not ordinary Worker claim candidates.
    let mut non_replayable_job_id = None;
    for (kind, safety) in [
        ("test.reconcile", JobRetrySafety::Reconcilable),
        ("test.non-replayable", JobRetrySafety::NonReplayable),
    ] {
        let indeterminate_job = enqueue_job(&db, tenant_id, job(kind, &format!("{kind}-key")))
            .await
            .expect("enqueue external-operation Job");
        let handler = WaitAfterExternalStart {
            calls: Arc::new(AtomicUsize::new(0)),
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        };
        let calls = handler.calls.clone();
        let started = handler.started.clone();
        let release = handler.release.clone();
        let mut registry_a = JobRegistry::new();
        registry_a
            .register(kind, safety, handler.clone())
            .expect("register external-operation handler A");
        let mut registry_b = JobRegistry::new();
        registry_b
            .register(kind, safety, handler)
            .expect("register external-operation handler B");
        let worker_a = JobWorker::new(db.clone(), registry_a, WorkerConfig::default())
            .expect("build external-operation Worker A");
        let worker_b = JobWorker::new(db.clone(), registry_b, short_worker_config())
            .expect("build external-operation Worker B");
        let task_a = tokio::spawn(async move { worker_a.run_once().await });
        started.notified().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        expire_job_lease(&db, tenant_id, indeterminate_job.job.id).await;
        assert!(matches!(
            worker_b
                .run_once()
                .await
                .expect("observe expired external-operation lease"),
            WorkerTick::Idle
        ));
        let record = get_job(&db, tenant_id, indeterminate_job.job.id)
            .await
            .expect("read indeterminate Job")
            .expect("Job exists");
        assert_eq!(record.status, "indeterminate");
        assert_eq!(record.attempts, 1);
        let indeterminate_event = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT 1 FROM event_outbox WHERE tenant_id = $1 AND aggregate_id = $2 AND event_type = 'job.indeterminate' LIMIT 1",
                vec![tenant_id.into(), indeterminate_job.job.id.into()],
            ))
            .await
            .expect("query Indeterminate outbox event")
            .is_some();
        assert!(
            indeterminate_event,
            "Indeterminate state and its event commit together"
        );
        if kind == "test.non-replayable" {
            non_replayable_job_id = Some(indeterminate_job.job.id);
        }
        assert!(matches!(
            worker_b
                .run_once()
                .await
                .expect("Indeterminate is not claimable"),
            WorkerTick::Idle
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release.notify_one();
        assert!(matches!(
            task_a
                .await
                .expect("join old Worker")
                .expect("old Worker result"),
            WorkerTick::LeaseLost { .. }
        ));
    }

    // A timeout after the persisted external-effect boundary cannot flow into
    // ordinary backoff for a reconcilable kind, even when marked retryable.
    let timeout_job = enqueue_job(
        &db,
        tenant_id,
        EnqueueJob {
            max_attempts: 1,
            ..job("test.timeout", "timeout-key")
        },
    )
    .await
    .expect("enqueue external timeout Job");
    let mut timeout_registry = JobRegistry::new();
    timeout_registry
        .register(
            "test.timeout",
            JobRetrySafety::Reconcilable,
            ExternalTimeout,
        )
        .expect("register timeout handler");
    let timeout_worker = JobWorker::new(db.clone(), timeout_registry, short_worker_config())
        .expect("build timeout Worker");
    assert!(matches!(
        timeout_worker
            .run_once()
            .await
            .expect("execute external timeout"),
        WorkerTick::Processed {
            status: "indeterminate",
            ..
        }
    ));
    let timeout_record = get_job(&db, tenant_id, timeout_job.job.id)
        .await
        .expect("read timeout Job")
        .expect("timeout Job exists");
    assert_eq!(timeout_record.status, "indeterminate");
    let timeout_attempts = list_job_attempts(&db, tenant_id, timeout_job.job.id, 10)
        .await
        .expect("read timeout attempt history");
    assert_eq!(timeout_attempts.len(), 1);
    assert_eq!(timeout_attempts[0].status, "indeterminate");
    assert!(timeout_attempts[0].external_started_at.is_some());

    // Idempotency permits replay only while retryable attempts remain. Once
    // the budget is exhausted, an external timeout is still an unknown result
    // and must become Indeterminate rather than a guessed terminal failure.
    let exhausted_idempotent_job = enqueue_job(
        &db,
        tenant_id,
        EnqueueJob {
            max_attempts: 1,
            ..job("test.idempotent-exhausted", "idempotent-exhausted-key")
        },
    )
    .await
    .expect("enqueue exhausted idempotent Job");
    let mut exhausted_registry = JobRegistry::new();
    exhausted_registry
        .register(
            "test.idempotent-exhausted",
            JobRetrySafety::Idempotent,
            ExternalTimeout,
        )
        .expect("register exhausted idempotent timeout handler");
    let exhausted_worker = JobWorker::new(db.clone(), exhausted_registry, short_worker_config())
        .expect("build exhausted idempotent Worker");
    assert!(matches!(
        exhausted_worker
            .run_once()
            .await
            .expect("execute exhausted idempotent timeout"),
        WorkerTick::Processed {
            status: "indeterminate",
            ..
        }
    ));
    assert_eq!(
        get_job(&db, tenant_id, exhausted_idempotent_job.job.id)
            .await
            .expect("read exhausted idempotent Job")
            .expect("exhausted idempotent Job exists")
            .status,
        "indeterminate"
    );

    // Human resolution is append-only, audited, and atomic with the Job and
    // outbox update. A verified-not-applied decision can authorize one retry
    // even after max_attempts, while replay without risk acknowledgement fails.
    let principal_id = Uuid::new_v4();
    principal::ActiveModel {
        id: Set(principal_id),
        tenant_id: Set(tenant_id),
        kind: Set("user".into()),
        is_system_admin: Set(false),
        created_at: Set(Utc::now()),
    }
    .insert(&db)
    .await
    .expect("create resolution actor");
    // Explicit risk acknowledgement is required to replay a non-replayable
    // operation after an uncertain outcome. Without it resolution is rejected;
    // with it the decision is auditable and permits exactly one claim.
    let non_replayable_job_id = non_replayable_job_id.expect("non-replayable test Job exists");
    let rejected_non_replayable_replay = resolve_indeterminate_job(
        &db,
        tenant_id,
        non_replayable_job_id,
        ResolveIndeterminateJob {
            actor_principal_id: principal_id,
            rationale: "Operator accepts possible duplicate side effects".into(),
            evidence: json!({ "reviewed_attempts": 1 }),
            decision: IndeterminateDecision::AuthorizeReplay {
                acknowledge_duplicate_side_effect_risk: false,
            },
        },
    )
    .await;
    assert!(matches!(
        rejected_non_replayable_replay,
        Err(JobsError::Invalid(_))
    ));
    let manually_authorized = resolve_indeterminate_job(
        &db,
        tenant_id,
        non_replayable_job_id,
        ResolveIndeterminateJob {
            actor_principal_id: principal_id,
            rationale: "Operator accepts possible duplicate side effects after reviewing evidence"
                .into(),
            evidence: json!({ "reviewed_attempts": 1, "change_window": "approved" }),
            decision: IndeterminateDecision::AuthorizeReplay {
                acknowledge_duplicate_side_effect_risk: true,
            },
        },
    )
    .await
    .expect("authorize human-reviewed non-replayable retry");
    assert_eq!(manually_authorized.status, "retry_waiting");
    assert!(manually_authorized.manual_retry_authorized);
    let mut manual_registry = JobRegistry::new();
    manual_registry
        .register(
            "test.non-replayable",
            JobRetrySafety::NonReplayable,
            CompleteAfterReconciliation,
        )
        .expect("register non-replayable handler after human authorization");
    let manual_worker = JobWorker::new(db.clone(), manual_registry, short_worker_config())
        .expect("build manually authorized Worker");
    assert!(matches!(
        manual_worker
            .run_once()
            .await
            .expect("run manually authorized replay"),
        WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));

    let direct_retry_bypass = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET status = 'retry_waiting', manual_retry_authorized = true WHERE tenant_id = $1 AND id = $2",
            vec![tenant_id.into(), timeout_job.job.id.into()],
        ))
        .await;
    assert!(
        direct_retry_bypass.is_err(),
        "DB must require an immutable resolution before leaving Indeterminate or authorizing replay"
    );

    let rejected_replay = resolve_indeterminate_job(
        &db,
        tenant_id,
        timeout_job.job.id,
        ResolveIndeterminateJob {
            actor_principal_id: principal_id,
            rationale: "Replay attempt for verification".into(),
            evidence: json!({}),
            decision: IndeterminateDecision::AuthorizeReplay {
                acknowledge_duplicate_side_effect_risk: false,
            },
        },
    )
    .await;
    assert!(matches!(rejected_replay, Err(JobsError::Invalid(_))));
    let resolved = resolve_indeterminate_job(
        &db,
        tenant_id,
        timeout_job.job.id,
        ResolveIndeterminateJob {
            actor_principal_id: principal_id,
            rationale: "Read-back confirms the requested setting was not applied".into(),
            evidence: json!({ "read_back": "old-value", "expected": "new-value" }),
            decision: IndeterminateDecision::ConfirmNotApplied,
        },
    )
    .await
    .expect("resolve outcome as not applied");
    assert_eq!(resolved.status, "retry_waiting");
    assert!(resolved.manual_retry_authorized);
    let mut resolved_registry = JobRegistry::new();
    resolved_registry
        .register(
            "test.timeout",
            JobRetrySafety::Reconcilable,
            CompleteAfterReconciliation,
        )
        .expect("register post-reconciliation handler with frozen policy");
    let resolved_worker = JobWorker::new(db.clone(), resolved_registry, short_worker_config())
        .expect("build post-reconciliation Worker");
    assert!(matches!(
        resolved_worker
            .run_once()
            .await
            .expect("run explicitly authorized retry"),
        WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));
    let resolved_record = get_job(&db, tenant_id, timeout_job.job.id)
        .await
        .expect("read resolved Job")
        .expect("resolved Job exists");
    assert_eq!(resolved_record.status, "succeeded");
    assert_eq!(resolved_record.attempts, 2);

    let confirmed_success_job = enqueue_job(
        &db,
        tenant_id,
        EnqueueJob {
            max_attempts: 1,
            ..job("test.confirm-success", "confirm-success-key")
        },
    )
    .await
    .expect("enqueue Job for confirmed-success reconciliation");
    let mut success_registry = JobRegistry::new();
    success_registry
        .register(
            "test.confirm-success",
            JobRetrySafety::Reconcilable,
            ExternalTimeout,
        )
        .expect("register successful-reconciliation test handler");
    let success_worker = JobWorker::new(db.clone(), success_registry, short_worker_config())
        .expect("build successful-reconciliation Worker");
    assert!(matches!(
        success_worker
            .run_once()
            .await
            .expect("make outcome uncertain before reconciliation"),
        WorkerTick::Processed {
            status: "indeterminate",
            ..
        }
    ));
    let confirmed_success = resolve_indeterminate_job(
        &db,
        tenant_id,
        confirmed_success_job.job.id,
        ResolveIndeterminateJob {
            actor_principal_id: principal_id,
            rationale: "Read-back confirms the requested external state is present".into(),
            evidence: json!({ "read_back": "new-value", "expected": "new-value" }),
            decision: IndeterminateDecision::ConfirmSucceeded {
                result: json!({ "verified": true }),
            },
        },
    )
    .await
    .expect("resolve Indeterminate to Succeeded");
    assert_eq!(confirmed_success.status, "succeeded");
    assert_eq!(confirmed_success.result, Some(json!({ "verified": true })));

    let confirmed_failure_job = enqueue_job(
        &db,
        tenant_id,
        EnqueueJob {
            max_attempts: 1,
            ..job("test.confirm-failure", "confirm-failure-key")
        },
    )
    .await
    .expect("enqueue Job for confirmed-failure reconciliation");
    let mut failure_registry = JobRegistry::new();
    failure_registry
        .register(
            "test.confirm-failure",
            JobRetrySafety::Reconcilable,
            ExternalTimeout,
        )
        .expect("register failure-reconciliation test handler");
    let failure_worker = JobWorker::new(db.clone(), failure_registry, short_worker_config())
        .expect("build failure-reconciliation Worker");
    assert!(matches!(
        failure_worker
            .run_once()
            .await
            .expect("make result uncertain for terminal-failure reconciliation"),
        WorkerTick::Processed {
            status: "indeterminate",
            ..
        }
    ));
    let confirmed_failure = resolve_indeterminate_job(
        &db,
        tenant_id,
        confirmed_failure_job.job.id,
        ResolveIndeterminateJob {
            actor_principal_id: principal_id,
            rationale: "Read-back confirms the operation was rejected and no state changed".into(),
            evidence: json!({ "device_state": "rejected", "read_back": "old-value" }),
            decision: IndeterminateDecision::ConfirmFailed {
                code: "device_rejected".into(),
                message: "Device confirms request was rejected".into(),
            },
        },
    )
    .await
    .expect("resolve Indeterminate to Failed");
    assert_eq!(confirmed_failure.status, "failed");
    assert_eq!(
        confirmed_failure.last_error_code.as_deref(),
        Some("device_rejected")
    );

    // An unregistered kind is never claimed and therefore has no inferred
    // retry policy. Its policy remains unset until explicit registration.
    let unregistered_job =
        enqueue_job(&db, tenant_id, job("test.unregistered", "unregistered-key"))
            .await
            .expect("enqueue unregistered Job");
    let mut unrelated_registry = JobRegistry::new();
    unrelated_registry
        .register(
            "test.other",
            JobRetrySafety::Idempotent,
            CompleteAfterReconciliation,
        )
        .expect("register unrelated handler");
    let unrelated_worker = JobWorker::new(db.clone(), unrelated_registry, short_worker_config())
        .expect("build unrelated Worker");
    assert!(matches!(
        unrelated_worker
            .run_once()
            .await
            .expect("skip unregistered Job"),
        WorkerTick::Idle
    ));
    let unregistered_record = get_job(&db, tenant_id, unregistered_job.job.id)
        .await
        .expect("read unregistered Job")
        .expect("unregistered Job exists");
    assert_eq!(unregistered_record.status, "queued");
    assert!(unregistered_record.retry_safety.is_none());

    // Outbox delivery has its own owner/generation fence and idempotent ack.
    let event = claim_outbox_event(&db, Duration::from_secs(30))
        .await
        .expect("claim outbox event")
        .expect("at least one job event is pending");
    let receipt_tx = db.begin().await.expect("begin consumer transaction");
    assert!(
        record_outbox_consumption(
            &receipt_tx,
            event.tenant_id,
            event.id,
            "integration-test-consumer",
        )
        .await
        .expect("record first consumer receipt")
    );
    assert!(
        !record_outbox_consumption(
            &receipt_tx,
            event.tenant_id,
            event.id,
            "integration-test-consumer",
        )
        .await
        .expect("duplicate delivery is deduplicated")
    );
    receipt_tx.commit().await.expect("commit consumer receipt");

    let outbox_lease = OutboxLease {
        event_id: event.id,
        tenant_id: event.tenant_id,
        lease_owner: event.lease_owner,
        generation: event.generation,
        lease_until: event.lease_until,
    };
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE event_outbox SET lease_until = now() - interval '1 second' \
         WHERE tenant_id = $1 AND id = $2 AND lease_owner = $3 AND generation = $4",
        vec![
            outbox_lease.tenant_id.into(),
            outbox_lease.event_id.into(),
            outbox_lease.lease_owner.into(),
            outbox_lease.generation.into(),
        ],
    ))
    .await
    .expect("expire the first outbox claim");
    let reclaimed_event = claim_outbox_event(&db, Duration::from_secs(30))
        .await
        .expect("reclaim expired outbox event")
        .expect("the expired event remains pending");
    assert_eq!(reclaimed_event.id, event.id);
    assert_eq!(reclaimed_event.generation, event.generation + 1);
    let reclaimed_lease = OutboxLease {
        event_id: reclaimed_event.id,
        tenant_id: reclaimed_event.tenant_id,
        lease_owner: reclaimed_event.lease_owner,
        generation: reclaimed_event.generation,
        lease_until: reclaimed_event.lease_until,
    };
    assert!(
        !acknowledge_outbox_event(&db, &outbox_lease)
            .await
            .expect("stale outbox acknowledgement is rejected")
    );
    assert!(
        acknowledge_outbox_event(&db, &reclaimed_lease)
            .await
            .expect("acknowledge outbox event")
    );
    assert!(
        !acknowledge_outbox_event(&db, &reclaimed_lease)
            .await
            .expect("duplicate outbox acknowledgement")
    );

    // A tenant cannot read another tenant's Job through the repository API.
    assert!(
        get_job(&db, Uuid::new_v4(), enqueued.job.id)
            .await
            .expect("cross-tenant Job lookup")
            .is_none()
    );
}

#[derive(Clone)]
struct MultiProcessClaimGate {
    gate_dir: PathBuf,
    worker_id: String,
}

#[async_trait]
impl JobHandler for MultiProcessClaimGate {
    async fn execute(
        &self,
        _context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
        let claim_path = self.gate_dir.join(format!("claimed-{}", self.worker_id));
        fs::write(&claim_path, std::process::id().to_string()).map_err(|error| {
            JobHandlerError::Failed(JobExecutionError::new(
                "integration_gate_io",
                format!("write process claim marker: {error}"),
                false,
            ))
        })?;

        tokio::time::timeout(Duration::from_secs(25), async {
            while !self.gate_dir.join("release").exists() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| {
            JobHandlerError::Failed(JobExecutionError::new(
                "integration_gate_timeout",
                "the parent process did not release the shared Job claim gate",
                false,
            ))
        })?;

        Ok(json!({"worker_id": self.worker_id, "pid": std::process::id()}))
    }
}

#[tokio::test]
#[ignore = "subprocess helper for phase3_d2_shared_postgres_job_claim_across_processes"]
async fn phase3_d2_job_claim_process_child() {
    let Ok(gate_dir) = std::env::var("MARRON_D2_CLAIM_GATE_DIR") else {
        return;
    };
    let gate_dir = PathBuf::from(gate_dir);
    let worker_id = std::env::var("MARRON_D2_CLAIM_WORKER_ID")
        .expect("parent provides the isolated process worker ID");
    let db = test_database().await;
    fs::write(
        gate_dir.join(format!("ready-{worker_id}")),
        std::process::id().to_string(),
    )
    .expect("write process readiness marker");

    tokio::time::timeout(Duration::from_secs(15), async {
        while !gate_dir.join("go").exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("parent releases both independent worker processes together");

    let mut registry = JobRegistry::new();
    registry
        .register(
            "test.d2.multiprocess-claim",
            JobRetrySafety::Idempotent,
            MultiProcessClaimGate {
                gate_dir: gate_dir.clone(),
                worker_id: worker_id.clone(),
            },
        )
        .expect("register the same test Handler in each process");
    let worker = JobWorker::new(db, registry, short_worker_config())
        .expect("create an independent PostgreSQL-backed Job Worker");
    let outcome = match worker.run_once().await.expect("claim one shared Job") {
        WorkerTick::Idle => "idle".to_owned(),
        WorkerTick::Processed { status, .. } => format!("processed:{status}"),
        other => format!("unexpected:{other:?}"),
    };
    fs::write(gate_dir.join(format!("result-{worker_id}")), outcome)
        .expect("write process WorkerTick result");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL and spawns independent Worker processes"]
async fn phase3_d2_shared_postgres_job_claim_across_processes() {
    let db = test_database().await;
    let tenant_id = create_tenant(&db).await;
    let enqueued = enqueue_job(
        &db,
        tenant_id,
        EnqueueJob {
            max_attempts: 1,
            ..job(
                "test.d2.multiprocess-claim",
                &format!("multiprocess-{}", Uuid::new_v4()),
            )
        },
    )
    .await
    .expect("enqueue one Job for two independent Worker processes");

    let gate_dir = std::env::temp_dir().join(format!("marron-job-claim-{}", Uuid::new_v4()));
    fs::create_dir_all(&gate_dir).expect("create isolated process coordination directory");
    let executable = std::env::current_exe().expect("locate the Rust test harness executable");
    let mut children = Vec::new();
    for worker_id in ["a", "b"] {
        let child = Command::new(&executable)
            .args([
                "--exact",
                "jobs_integration_tests::phase3_d2_job_claim_process_child",
                "--ignored",
                "--nocapture",
            ])
            .env("MARRON_D2_CLAIM_GATE_DIR", &gate_dir)
            .env("MARRON_D2_CLAIM_WORKER_ID", worker_id)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn an independent Worker process");
        children.push(child);
    }

    let readiness_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !(gate_dir.join("ready-a").exists() && gate_dir.join("ready-b").exists()) {
        assert!(
            tokio::time::Instant::now() < readiness_deadline,
            "both independent Worker processes must connect to the shared PostgreSQL database"
        );
        sleep(Duration::from_millis(20)).await;
    }
    fs::write(gate_dir.join("go"), "start").expect("release both Worker processes together");

    let claim_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let claim_count = ["a", "b"]
            .into_iter()
            .filter(|worker_id| gate_dir.join(format!("claimed-{worker_id}")).exists())
            .count();
        let idle_count = ["a", "b"]
            .into_iter()
            .filter(|worker_id| {
                fs::read_to_string(gate_dir.join(format!("result-{worker_id}")))
                    .is_ok_and(|result| result == "idle")
            })
            .count();
        if claim_count == 1 && idle_count == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < claim_deadline,
            "exactly one process must claim the Job while the other observes it as unavailable"
        );
        sleep(Duration::from_millis(20)).await;
    }

    let claim_pids = ["a", "b"]
        .into_iter()
        .filter_map(|worker_id| {
            fs::read_to_string(gate_dir.join(format!("claimed-{worker_id}"))).ok()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        claim_pids.len(),
        1,
        "one OS process owns the active Attempt"
    );
    fs::write(gate_dir.join("release"), "finish").expect("release the single winning Handler");

    for child in &mut children {
        let status = child.wait().expect("wait for independent Worker process");
        assert!(status.success(), "Worker subprocess exited with {status}");
    }
    let results = ["a", "b"].map(|worker_id| {
        fs::read_to_string(gate_dir.join(format!("result-{worker_id}")))
            .expect("read each process WorkerTick")
    });
    assert_eq!(
        results
            .iter()
            .filter(|result| result.as_str() == "processed:succeeded")
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|result| result.as_str() == "idle")
            .count(),
        1
    );

    let record = get_job(&db, tenant_id, enqueued.job.id)
        .await
        .expect("read Job after independent Workers exit")
        .expect("Job remains present");
    assert_eq!(record.status, "succeeded");
    assert_eq!(
        record.attempts, 1,
        "the shared Job was executed exactly once"
    );
    assert_eq!(
        list_job_attempts(&db, tenant_id, enqueued.job.id, 10)
            .await
            .expect("read cross-process Attempt history")
            .len(),
        1
    );
    fs::remove_dir_all(&gate_dir).expect("remove isolated process coordination directory");
}
