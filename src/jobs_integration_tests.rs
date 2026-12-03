//! PostgreSQL-backed tests for durable Jobs, Worker fencing, cancellation,
//! attempt history, and the transactional event outbox.
//!
//! Run with `scripts/test-integration.sh` against a disposable PostgreSQL DB.

use std::{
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
    entities::tenant,
    jobs::{
        CancellationOutcome, EnqueueJob, JobContext, JobExecutionError, JobHandler,
        JobHandlerError, JobRegistry, JobWorker, JobsError, OutboxLease, WorkerConfig, WorkerTick,
        acknowledge_outbox_event, claim_outbox_event, enqueue_job, enqueue_job_in, get_job,
        list_job_attempts, request_cancellation,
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
        _context: JobContext,
        _payload: Value,
    ) -> Result<Value, JobHandlerError> {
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
        .register("test.fence", fencing_handler.clone())
        .expect("register fenced handler A");
    let mut fencing_registry_b = JobRegistry::new();
    fencing_registry_b
        .register("test.fence", fencing_handler)
        .expect("register fenced handler B");
    let long_lease_config = WorkerConfig::default();
    let worker_a = JobWorker::new(db.clone(), fencing_registry_a, long_lease_config.clone())
        .expect("build Worker A");
    let worker_b =
        JobWorker::new(db.clone(), fencing_registry_b, long_lease_config).expect("build Worker B");
    let worker_a_task = tokio::spawn(async move { worker_a.run_once().await });
    first_started.notified().await;
    expire_job_lease(&db, tenant_id, fenced_job.job.id).await;
    assert!(matches!(
        worker_b.run_once().await.expect("Worker B takeover"),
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
        .register("test.cancel", cancel_handler)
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

    // Outbox delivery has its own owner/generation fence and idempotent ack.
    let event = claim_outbox_event(&db, Duration::from_secs(30))
        .await
        .expect("claim outbox event")
        .expect("at least one job event is pending");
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
