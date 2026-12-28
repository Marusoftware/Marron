//! PostgreSQL-backed HTTP integration coverage for the Phase 2 Operations API.
//!
//! Run against a disposable PostgreSQL database with:
//! `MARRON_TEST_DATABASE_URL=... cargo test --locked phase2_operations_http_api_integration -- --ignored --nocapture`

use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    net::TcpListener,
    os::unix::{
        fs::{OpenOptionsExt, PermissionsExt},
        net::UnixStream as StdUnixStream,
    },
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use chrono::{Duration as ChronoDuration, Utc};
use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend, Set, Statement,
    TransactionTrait,
};
use sea_orm_migration::MigratorTrait;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    adapters,
    auth::{self, CreatePolicyRule},
    device_agent::{self, DeviceAgent, DeviceAgentClientConfig, DeviceAgentConfig},
    entities::{local_user, principal, tenant},
    httpapi,
    maintenance::{self, CreateMaintenance},
    migration::Migrator,
    operations::adapter::{
        AdapterError, AdapterExecutionReport, AdapterExecutionRequest, AdapterPlan,
        AdapterPlanRequest, AdapterPlanStep, AdapterStepResult, AdapterVerifyReport,
        BackupReference, BackupReport, CapabilityReport, OperationsAdapterBridge, ValidationResult,
    },
    operations::{self, ApprovePlan, CreatePlan, CreateProtection, ExecutePlan, OperationsError},
    workplans::{self, AddResourceTarget, AssignWorkPlan, CreateWorkPlan},
    workplans_httpapi,
};

struct Identity {
    tenant_id: Uuid,
    principal_id: Uuid,
    token: String,
}

#[tokio::test]
#[ignore = "subprocess helper for the PostgreSQL Operations Recovery process race"]
async fn phase3_d2_operation_recovery_process_child() {
    let Ok(gate_dir) = std::env::var("MARRON_D2_RECOVERY_GATE_DIR") else {
        return;
    };
    let gate_dir = PathBuf::from(gate_dir);
    let worker_id = std::env::var("MARRON_D2_RECOVERY_WORKER_ID")
        .expect("parent provides the isolated Recovery worker ID");
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(1)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect independent Operations Recovery process to shared PostgreSQL");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared schema is current before Recovery starts");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("SET application_name = 'marron-d2-recovery-{worker_id}'"),
    ))
    .await
    .expect("tag the single Recovery process database session for lock observation");
    fs::write(
        gate_dir.join(format!("ready-{worker_id}")),
        std::process::id().to_string(),
    )
    .expect("write Recovery process readiness marker");

    tokio::time::timeout(Duration::from_secs(15), async {
        while !gate_dir.join("go").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("parent releases both Recovery processes together");

    let recovered = operations::recover_expired_runs(&db)
        .await
        .expect("recover expired Operation Runs from this independent process");
    fs::write(
        gate_dir.join(format!("result-{worker_id}")),
        recovered.to_string(),
    )
    .expect("write this process Recovery count");
}

#[tokio::test]
#[ignore = "subprocess helper for the PostgreSQL Job Worker Recovery race"]
async fn phase3_d2_job_recovery_worker_process_child() {
    let Ok(gate_dir) = std::env::var("MARRON_D2_JOB_RECOVERY_GATE_DIR") else {
        return;
    };
    let gate_dir = PathBuf::from(gate_dir);
    let worker_id = std::env::var("MARRON_D2_JOB_RECOVERY_WORKER_ID")
        .expect("parent provides the Job Recovery worker ID");
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(1)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect independent Job Worker process to shared PostgreSQL");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared schema is current before Job Recovery starts");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("SET application_name = 'marron-d2-job-recovery-{worker_id}'"),
    ))
    .await
    .expect("tag the Job Worker PostgreSQL session for lock observation");
    fs::write(
        gate_dir.join(format!("ready-{worker_id}")),
        std::process::id().to_string(),
    )
    .expect("write Job Worker process readiness marker");

    tokio::time::timeout(Duration::from_secs(15), async {
        while !gate_dir.join("go").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("parent releases the Job Worker process");

    let worker = crate::jobs::JobWorker::new(
        db,
        crate::jobs::JobRegistry::new(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create peer Job Worker with no handler registrations");
    let tick = worker
        .run_once()
        .await
        .expect("run the production Job lease-recovery path");
    assert_eq!(tick, crate::jobs::WorkerTick::Idle);
    fs::write(gate_dir.join(format!("result-{worker_id}")), "idle")
        .expect("write peer Job Worker result");
}

struct JobRecoveryProcess {
    gate_dir: PathBuf,
    child: Child,
    completed: bool,
}

impl JobRecoveryProcess {
    fn release(&self) {
        fs::write(self.gate_dir.join("go"), "start").expect("release the peer Job Worker process");
    }

    async fn wait(mut self) {
        let status = self
            .child
            .wait()
            .expect("wait for independent Job Worker process");
        assert!(
            status.success(),
            "Job Worker subprocess exited with {status}"
        );
        let result = fs::read_to_string(self.gate_dir.join("result-peer"))
            .expect("read peer Job Worker result");
        assert_eq!(result, "idle");
        fs::remove_dir_all(&self.gate_dir)
            .expect("remove isolated Job Worker coordination directory");
        self.completed = true;
    }
}

impl Drop for JobRecoveryProcess {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = fs::remove_dir_all(&self.gate_dir);
        }
    }
}

async fn start_job_recovery_process() -> JobRecoveryProcess {
    let gate_dir = std::env::temp_dir().join(format!("marron-job-recovery-{}", Uuid::new_v4()));
    fs::create_dir_all(&gate_dir)
        .expect("create isolated Job Worker process coordination directory");
    let executable = std::env::current_exe().expect("locate the Rust test harness executable");
    let child = Command::new(&executable)
        .args([
            "--exact",
            "operations_integration_tests::phase3_d2_job_recovery_worker_process_child",
            "--ignored",
            "--nocapture",
        ])
        .env("MARRON_D2_JOB_RECOVERY_GATE_DIR", &gate_dir)
        .env("MARRON_D2_JOB_RECOVERY_WORKER_ID", "peer")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn an independent Job Worker process");

    let readiness_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !gate_dir.join("ready-peer").exists() {
        assert!(
            tokio::time::Instant::now() < readiness_deadline,
            "the peer Job Worker did not connect to the shared PostgreSQL database"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    JobRecoveryProcess {
        gate_dir,
        child,
        completed: false,
    }
}

struct OperationsRecoveryProcesses {
    gate_dir: PathBuf,
    children: Vec<Child>,
    completed: bool,
}

impl OperationsRecoveryProcesses {
    fn release(&self) {
        fs::write(self.gate_dir.join("go"), "start")
            .expect("release the independent Operations Recovery processes");
    }

    async fn wait(mut self) -> [usize; 2] {
        for child in &mut self.children {
            let status = child.wait().expect("wait for independent Recovery process");
            assert!(status.success(), "Recovery subprocess exited with {status}");
        }
        let counts = ["a", "b"].map(|worker_id| {
            fs::read_to_string(self.gate_dir.join(format!("result-{worker_id}")))
                .expect("read each process Recovery count")
                .parse::<usize>()
                .expect("Recovery count is an integer")
        });
        fs::remove_dir_all(&self.gate_dir)
            .expect("remove isolated Recovery process coordination directory");
        self.completed = true;
        counts
    }
}

impl Drop for OperationsRecoveryProcesses {
    fn drop(&mut self) {
        if !self.completed {
            for child in &mut self.children {
                let _ = child.kill();
                let _ = child.wait();
            }
            let _ = fs::remove_dir_all(&self.gate_dir);
        }
    }
}

async fn start_operations_recovery_processes() -> OperationsRecoveryProcesses {
    let gate_dir =
        std::env::temp_dir().join(format!("marron-operation-recovery-{}", Uuid::new_v4()));
    fs::create_dir_all(&gate_dir).expect("create isolated Recovery process coordination directory");
    let executable = std::env::current_exe().expect("locate the Rust test harness executable");
    let mut children = Vec::new();
    for worker_id in ["a", "b"] {
        let child = Command::new(&executable)
            .args([
                "--exact",
                "operations_integration_tests::phase3_d2_operation_recovery_process_child",
                "--ignored",
                "--nocapture",
            ])
            .env("MARRON_D2_RECOVERY_GATE_DIR", &gate_dir)
            .env("MARRON_D2_RECOVERY_WORKER_ID", worker_id)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn an independent Operations Recovery process");
        children.push(child);
    }

    let readiness_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !(gate_dir.join("ready-a").exists() && gate_dir.join("ready-b").exists()) {
        assert!(
            tokio::time::Instant::now() < readiness_deadline,
            "both Recovery processes must connect to the shared PostgreSQL database"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    OperationsRecoveryProcesses {
        gate_dir,
        children,
        completed: false,
    }
}

async fn run_operations_recovery_in_two_processes() -> [usize; 2] {
    let processes = start_operations_recovery_processes().await;
    processes.release();
    processes.wait().await
}

async fn wait_for_pg_activity_lock_wait(
    db: &sea_orm::DatabaseConnection,
    application_name_pattern: &str,
    query_prefix: &str,
    blocking_pid: Option<i32>,
    description: &str,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name LIKE $1 AND wait_event_type='Lock' AND query LIKE $2 AND ($3::integer IS NULL OR $3=ANY(pg_blocking_pids(pid)))) AS waiting",
                vec![
                    application_name_pattern.to_owned().into(),
                    format!("{query_prefix}%").into(),
                    blocking_pid.into(),
                ],
            ))
            .await
            .expect("inspect PostgreSQL lock wait state")
            .expect("PostgreSQL lock wait observation row")
            .try_get_by("waiting")
            .expect("decode PostgreSQL lock wait state");
        if waiting {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_operation_run_lease_expiry(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    run_id: Uuid,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let expired: bool = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT lease_until<=clock_timestamp() AS expired FROM operation_runs WHERE tenant_id=$1 AND id=$2",
                vec![tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect original Operation Run lease expiry")
            .expect("Operation Run lease row")
            .try_get_by("expired")
            .expect("decode Operation Run lease expiry");
        if expired {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Operation Run lease did not reach its scheduled expiry"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_job_lease_expiry(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let expired: bool = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT lease_until<=clock_timestamp() AS expired FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("inspect original Job lease expiry")
            .expect("Job lease row")
            .try_get_by("expired")
            .expect("decode Job lease expiry");
        if expired {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Job lease did not reach its scheduled expiry"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct JobOriginRecoveryFixture {
    lease: crate::jobs::JobLease,
    run_id: Uuid,
}

async fn seed_job_origin_recovery_fixture(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    job_id: Uuid,
    plan_id: Uuid,
    resource_ids: &[Uuid],
) -> JobOriginRecoveryFixture {
    let binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT work_plan_id,task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("read immutable WorkPlan Job binding")
        .expect("WorkPlan Job binding exists");
    let work_plan_id: Uuid = binding
        .try_get_by("work_plan_id")
        .expect("decode WorkPlan binding ID");
    let task_id: Uuid = binding
        .try_get_by("task_id")
        .expect("decode WorkPlan Task binding ID");
    let lease_owner = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let run_lease_owner = Uuid::new_v4();
    let claimed = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET status='running',attempts=1,retry_safety='non_replayable',lease_owner=$3, \
                    lease_until=clock_timestamp()+interval '15 minutes',generation=1, \
                    started_at=clock_timestamp(),updated_at=clock_timestamp() \
             WHERE tenant_id=$1 AND id=$2 AND status='queued'",
            vec![tenant_id.into(), job_id.into(), lease_owner.into()],
        ))
        .await
        .expect("seed the active Job lease");
    assert_eq!(claimed.rows_affected(), 1);
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO job_attempts (id,tenant_id,job_id,attempt_number,lease_owner,generation,status,retry_safety,external_started_at,started_at) \
         VALUES ($1,$2,$3,1,$4,1,'running','non_replayable',clock_timestamp(),clock_timestamp())",
        vec![Uuid::new_v4().into(), tenant_id.into(), job_id.into(), lease_owner.into()],
    ))
    .await
    .expect("seed the externally started Job Attempt");
    let run_tx = db
        .begin()
        .await
        .expect("begin the Job-origin Operation Run fixture transaction");
    run_tx
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT set_config('marron.protection_model', 'requests', true)".to_owned(),
        ))
        .await
        .expect("declare Protection Request authority for the Job-origin Run fixture");
    run_tx
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id,lease_owner,lease_generation,lease_until,external_started_at,execution_origin,job_id,job_attempt_number,job_generation,status) \
             VALUES ($1,$2,$3,'apply',$4,$5,1,clock_timestamp()+interval '15 minutes',clock_timestamp(),'job',$6,1,1,'running')",
            vec![
                run_id.into(),
                tenant_id.into(),
                plan_id.into(),
                principal_id.into(),
                run_lease_owner.into(),
                job_id.into(),
            ],
        ))
        .await
        .expect("seed the active Job-origin Operation Run");
    run_tx
        .commit()
        .await
        .expect("commit the Job-origin Operation Run fixture");
    for resource_id in resource_ids {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resource_execution_ownerships (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id, \
                 job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,work_plan_id,task_id, \
                 acquired_at,heartbeat_at,lease_expires_at) \
             VALUES ($1,$2,'operation',$3,$4,$5,1,1,$6,resource_execution_next_generation($1,$2),'active',$7,$8, \
                 clock_timestamp(),clock_timestamp(),clock_timestamp()+interval '15 minutes')",
            vec![
                tenant_id.into(),
                (*resource_id).into(),
                plan_id.into(),
                run_id.into(),
                job_id.into(),
                lease_owner.into(),
                work_plan_id.into(),
                task_id.into(),
            ],
        ))
        .await
        .expect("seed a Job-origin Operation Resource owner");
    }

    JobOriginRecoveryFixture {
        lease: crate::jobs::JobLease {
            job_id,
            tenant_id,
            lease_owner,
            generation: 1,
            attempt_number: 1,
            lease_until: Utc::now() + chrono::Duration::minutes(15),
        },
        run_id,
    }
}

async fn exercise_job_recovery_first_resolution_race(
    db: &sea_orm::DatabaseConnection,
    owner: &Identity,
    fixture: &JobOriginRecoveryFixture,
    resource_id: Uuid,
    decision: crate::jobs::IndeterminateDecision,
    expected_job_status: &str,
    expected_run_status: &str,
) {
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND status='running'",
        vec![owner.tenant_id.into(), fixture.lease.job_id.into()],
    ))
    .await
    .expect("expire the Job before peer Recovery starts");

    let gate = db
        .begin()
        .await
        .expect("begin Resource-owner gate for Job Recovery-first ordering");
    let gate_pid: i32 = gate
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT pg_backend_pid() AS pid",
        ))
        .await
        .expect("read Job Recovery Resource lock gate PID")
        .expect("Job Recovery Resource lock gate PID row")
        .try_get_by("pid")
        .expect("decode Job Recovery Resource lock gate PID");
    gate.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3 FOR UPDATE",
        vec![owner.tenant_id.into(), resource_id.into(), fixture.lease.job_id.into()],
    ))
    .await
    .expect("lock one Job-origin Operation Resource owner")
    .expect("Job-origin Resource owner exists");

    let peer = start_job_recovery_process().await;
    peer.release();
    wait_for_pg_activity_lock_wait(
        db,
        "marron-d2-job-recovery-%",
        "UPDATE resource_execution_ownerships SET state='indeterminate'",
        Some(gate_pid),
        "peer Job Recovery to fence the Operation owners after claiming the expired Job",
    )
    .await;

    let heartbeat_db = db.clone();
    let heartbeat_lease = fixture.lease.clone();
    let heartbeat = tokio::spawn(async move {
        crate::jobs::renew_job_lease_once(&heartbeat_db, &heartbeat_lease, Duration::from_secs(60))
            .await
    });
    let stale_heartbeat_result = tokio::time::timeout(Duration::from_secs(5), heartbeat)
        .await
        .expect("expired Job heartbeat must be rejected while Recovery is still active")
        .expect("join stale Job heartbeat")
        .expect("stale Job heartbeat database operation");
    assert!(
        stale_heartbeat_result.is_none(),
        "Heartbeat must not renew a Job after its lease expired and peer Recovery claimed it"
    );

    let context = auth::authenticate(db, Some(&format!("Bearer {}", owner.token)))
        .await
        .expect("authenticate Job resolution actor")
        .expect("Job resolution actor is active");
    let resolution = crate::jobs::ResolveIndeterminateJob {
        actor_principal_id: owner.principal_id,
        rationale: "Peer Recovery fenced the expired Job-origin Operation before the operator reconciled it.".into(),
        evidence: json!({"source":"controlled peer Job Recovery race","observed":true}),
        decision,
    };
    let resolution_db = db.clone();
    let job_id = fixture.lease.job_id;
    let resolution_task_context = context.clone();
    let resolution_task_input = resolution.clone();
    let resolution_task = tokio::spawn(async move {
        crate::jobs::resolve_indeterminate_job_by(
            &resolution_db,
            &resolution_task_context,
            job_id,
            resolution_task_input,
        )
        .await
    });
    wait_for_pg_activity_lock_wait(
        db,
        "%",
        "SELECT status, retry_safety FROM jobs WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        None,
        "human Job-origin Resolution to wait for peer Recovery's Job row",
    )
    .await;

    gate.rollback()
        .await
        .expect("release Job Recovery Resource owner gate");
    peer.wait().await;
    let resolution_result = resolution_task
        .await
        .expect("join human Job-origin Resolution");
    let resolved = resolution_result.expect("resolve the peer-Recovered Job-origin Operation");
    assert_eq!(resolved.status, expected_job_status);

    let run_status: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_runs WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), fixture.run_id.into()],
        ))
        .await
        .expect("inspect Job-origin Operation Run after human Resolution")
        .expect("Job-origin Operation Run remains present")
        .try_get_by("status")
        .expect("decode Job-origin Operation Run status");
    assert_eq!(run_status, expected_run_status);

    let owners = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id,owner_kind,state,lease_expires_at='infinity'::timestamptz AS infinite \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 ORDER BY resource_id",
            vec![owner.tenant_id.into(), fixture.lease.job_id.into()],
        ))
        .await
        .expect("inspect complete Job-origin Resource owner set after resolution");
    if expected_job_status == "retry_waiting" {
        assert_eq!(owners.len(), 2);
        for row in owners {
            assert_eq!(row.try_get_by::<String, _>("owner_kind").unwrap(), "job");
            assert_eq!(row.try_get_by::<String, _>("state").unwrap(), "active");
            assert!(row.try_get_by::<bool, _>("infinite").unwrap());
        }
    } else {
        assert!(
            owners.is_empty(),
            "terminal Job resolution releases the complete owner set"
        );
    }

    let resolution_counts = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_count, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_count",
            vec![owner.tenant_id.into(), fixture.lease.job_id.into(), fixture.run_id.into()],
        ))
        .await
        .expect("inspect atomic Job and Operation resolution records")
        .expect("Job and Operation resolution count row");
    assert_eq!(
        resolution_counts.try_get_by::<i64, _>("job_count").unwrap(),
        1
    );
    assert_eq!(
        resolution_counts.try_get_by::<i64, _>("run_count").unwrap(),
        1
    );

    let attempts = crate::jobs::list_job_attempts(db, owner.tenant_id, fixture.lease.job_id, 10)
        .await
        .expect("inspect Attempt after Job Recovery and human Resolution");
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, "lease_lost");
}

async fn exercise_operation_heartbeat_peer_recovery_races(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    resource_id: Uuid,
    rounds: usize,
) {
    let lease_row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT lease_owner,lease_generation FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running'",
            vec![tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("read direct Operation Run heartbeat fencing metadata")
        .expect("running direct Operation Run");
    let lease_owner: Uuid = lease_row
        .try_get_by("lease_owner")
        .expect("decode direct Operation Run lease owner");
    let lease_generation: i64 = lease_row
        .try_get_by("lease_generation")
        .expect("decode direct Operation Run lease generation");

    for round in 0..rounds {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_runs SET lease_until=clock_timestamp()+interval '350 milliseconds' WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running'",
            vec![tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("set a short Run lease for the heartbeat / Recovery race");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE resource_execution_ownerships SET lease_expires_at=clock_timestamp()+interval '5 seconds' WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='operation' AND operation_run_id=$3 AND state='active'",
            vec![tenant_id.into(), resource_id.into(), run_id.into()],
        ))
        .await
        .expect("keep the active Resource lease valid across the controlled Run-row wait");

        let gate = db
            .begin()
            .await
            .expect("begin a transaction that delays the Resource-owner heartbeat update");
        let gate_pid: i32 = gate
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT pg_backend_pid() AS pid",
            ))
            .await
            .expect("read the Resource-owner lock gate backend PID")
            .expect("Resource-owner lock gate PID row")
            .try_get_by("pid")
            .expect("decode Resource-owner lock gate backend PID");
        let locked_owner = gate
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='operation' AND operation_run_id=$3 FOR UPDATE",
                vec![tenant_id.into(), resource_id.into(), run_id.into()],
            ))
            .await
            .expect("lock the active Resource owner to delay heartbeat SQL")
            .expect("active Resource owner row to lock");
        assert_eq!(
            locked_owner
                .try_get_by::<Uuid, _>("resource_id")
                .expect("decode locked Resource owner ID"),
            resource_id
        );

        let heartbeat = {
            let db = db.clone();
            tokio::spawn(async move {
                operations::renew_operation_lease_once(
                    &db,
                    tenant_id,
                    plan_id,
                    run_id,
                    lease_owner,
                    lease_generation,
                    1,
                )
                .await
            })
        };
        wait_for_pg_activity_lock_wait(
            db,
            "%",
            "UPDATE resource_execution_ownerships SET lease_expires_at=clock_timestamp()+interval '15 minutes'",
            Some(gate_pid),
            "the Heartbeat to hold the Run row while waiting for the Resource-owner row",
        )
        .await;
        wait_for_operation_run_lease_expiry(db, tenant_id, run_id).await;

        let recovery_processes = start_operations_recovery_processes().await;
        recovery_processes.release();
        wait_for_pg_activity_lock_wait(
            db,
            "marron-d2-recovery-%",
            "SELECT status,phase,lease_owner,lease_generation,lease_until",
            None,
            "a peer Recovery process to wait for the Run row held by Heartbeat",
        )
        .await;

        gate.rollback()
            .await
            .expect("release the delayed Resource-owner heartbeat update");
        let heartbeat_committed = heartbeat
            .await
            .expect("join direct Operation Heartbeat transaction")
            .expect("direct Operation Heartbeat database operation");
        assert!(
            heartbeat_committed,
            "Heartbeat must renew the complete owner set when it acquired the Run row before expiry (round {round})"
        );
        let recovered = recovery_processes.wait().await;
        assert_eq!(
            recovered.iter().sum::<usize>(),
            0,
            "peer Recovery must recheck the Run lease after Heartbeat commits (round {round})"
        );

        let run_status: String = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM operation_runs WHERE tenant_id=$1 AND id=$2",
                vec![tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect Run after the Heartbeat / Recovery race")
            .expect("Operation Run state after Heartbeat / Recovery race")
            .try_get_by("status")
            .expect("decode Operation Run status after Heartbeat / Recovery race");
        let owner_row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT state,lease_expires_at::text AS expiry,lease_expires_at>clock_timestamp() AS fresh FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND operation_run_id=$3",
                vec![tenant_id.into(), resource_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect Resource owner after the Heartbeat / Recovery race")
            .expect("Resource owner state after Heartbeat / Recovery race");
        let owner_state: String = owner_row
            .try_get_by("state")
            .expect("decode Resource owner state after Heartbeat / Recovery race");
        let owner_fresh: bool = owner_row
            .try_get_by("fresh")
            .expect("decode Resource owner lease freshness after Heartbeat / Recovery race");
        let owner_expiry: String = owner_row
            .try_get_by("expiry")
            .expect("decode Resource owner lease expiry after Heartbeat / Recovery race");
        assert_eq!(run_status, "running");
        assert_eq!(owner_state, "active");
        assert!(owner_fresh);
        assert_ne!(owner_expiry, "infinity");
    }
}

struct RecoveryRaceResolution<'a> {
    app: &'a Router,
    actor_token: &'a str,
    decision: &'static str,
    expected_status: &'static str,
}

async fn exercise_peer_recovery_wins_operation_heartbeat_race(
    db: &sea_orm::DatabaseConnection,
    resolution_input: RecoveryRaceResolution<'_>,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    resource_id: Uuid,
) {
    let lease_row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT lease_owner,lease_generation FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND id=$3 AND status='running'",
            vec![tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("read the expired Run's Heartbeat fencing metadata")
        .expect("running expired Operation Run");
    let lease_owner: Uuid = lease_row
        .try_get_by("lease_owner")
        .expect("decode expired Run lease owner");
    let lease_generation: i64 = lease_row
        .try_get_by("lease_generation")
        .expect("decode expired Run lease generation");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE operation_runs SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND status='running'",
        vec![tenant_id.into(), run_id.into()],
    ))
    .await
    .expect("expire the Run before peer Recovery starts");

    let gate = db
        .begin()
        .await
        .expect("begin the Resource-owner lock gate for Recovery-first ordering");
    let gate_pid: i32 = gate
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT pg_backend_pid() AS pid",
        ))
        .await
        .expect("read Recovery-first Resource lock gate backend PID")
        .expect("Recovery-first Resource lock gate PID")
        .try_get_by("pid")
        .expect("decode Recovery-first Resource lock gate PID");
    gate.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='operation' AND operation_run_id=$3 FOR UPDATE",
        vec![tenant_id.into(), resource_id.into(), run_id.into()],
    ))
    .await
    .expect("lock the Resource owner before starting peer Recovery")
    .expect("active Resource owner for Recovery-first ordering");

    let recovery_processes = start_operations_recovery_processes().await;
    recovery_processes.release();
    wait_for_pg_activity_lock_wait(
        db,
        "marron-d2-recovery-%",
        "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'",
        Some(gate_pid),
        "peer Recovery to fence the Run before waiting for its Resource owner",
    )
    .await;

    let heartbeat = {
        let db = db.clone();
        tokio::spawn(async move {
            operations::renew_operation_lease_once(
                &db,
                tenant_id,
                plan_id,
                run_id,
                lease_owner,
                lease_generation,
                1,
            )
            .await
        })
    };
    let resolution = {
        let app = resolution_input.app.clone();
        let token = resolution_input.actor_token.to_owned();
        let decision = resolution_input.decision;
        tokio::spawn(async move {
            request(
                &app,
                Method::POST,
                &format!("/api/v1/operations/runs/{run_id}/resolve"),
                Some(&token),
                Some(json!({
                    "decision": decision,
                    "rationale": "The operator reconciled the external result after peer Recovery fenced the expired Run.",
                    "evidence": {"verification_source":"controlled PostgreSQL recovery and resolution race"}
                })),
            )
            .await
        })
    };
    wait_for_pg_activity_lock_wait(
        db,
        "%",
        "SELECT id FROM operation_plans WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        None,
        "human Resolution to wait for the plan lock held by peer Recovery",
    )
    .await;
    gate.rollback()
        .await
        .expect("release Resource owner after Recovery and Resolution are waiting");
    let recovered = recovery_processes.wait().await;
    assert_eq!(
        recovered.iter().sum::<usize>(),
        1,
        "peer Recovery must win exactly once before the stale Heartbeat resumes"
    );
    assert!(
        !heartbeat
            .await
            .expect("join the stale Heartbeat after Recovery commits")
            .expect("stale Heartbeat database operation"),
        "a stale Heartbeat started while Recovery held the Run cannot renew the now-Indeterminate Run"
    );
    let resolution = resolution
        .await
        .expect("join human Resolution after peer Recovery commits");
    assert_eq!(resolution.status(), StatusCode::OK);
    let resolved_run = json_body(resolution).await;
    assert_eq!(resolved_run["status"], resolution_input.expected_status);
    let run_status: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_runs WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect Recovery-first Run status")
        .expect("Recovery-first Run row")
        .try_get_by("status")
        .expect("decode Recovery-first Run status");
    assert_eq!(run_status, resolution_input.expected_status);
    let remaining_owner: bool = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND operation_run_id=$3) AS exists",
            vec![tenant_id.into(), resource_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect Resource owner after Recovery and Resolution")
        .expect("Resource owner existence row")
        .try_get_by("exists")
        .expect("decode Resource owner existence after Resolution");
    assert!(
        !remaining_owner,
        "terminal human Resolution must release the retained owner set atomically"
    );
}

async fn create_identity(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Option<Uuid>,
    slug: &str,
) -> Identity {
    let now = Utc::now();
    let tenant_id = match tenant_id {
        Some(id) => id,
        None => {
            let id = Uuid::new_v4();
            tenant::ActiveModel {
                id: Set(id),
                slug: Set(format!("operations-{slug}-{}", Uuid::new_v4().simple())),
                name: Set(format!("Operations {slug}")),
                created_at: Set(now),
            }
            .insert(db)
            .await
            .expect("create Operations integration tenant");
            id
        }
    };

    let principal_id = Uuid::new_v4();
    let model = principal::Model {
        id: principal_id,
        tenant_id,
        kind: "user".into(),
        is_system_admin: false,
        created_at: now,
    };
    principal::ActiveModel {
        id: Set(principal_id),
        tenant_id: Set(tenant_id),
        kind: Set("user".into()),
        is_system_admin: Set(false),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create Operations integration principal");
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(format!("operations-{slug}-{}", Uuid::new_v4().simple())),
        password_hash: Set("integration-test-session-only".into()),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create Operations integration local user");

    let session = auth::issue_session(db, &model)
        .await
        .expect("issue Operations integration session");
    Identity {
        tenant_id,
        principal_id,
        token: session.access_token,
    }
}

async fn grant_operations_actions(db: &sea_orm::DatabaseConnection, identity: &Identity) {
    const ACTIONS: &[&str] = &[
        "operations:read",
        "operations:plan",
        "operations:preview",
        "operations:approve",
        "operations:apply",
        "operations:verify",
        "operations:rollback",
        "operations:resolve",
        "discovery:read",
        "devices:plan",
        "devices:apply",
        "devices:verify",
        "devices:config",
        "devices:backup",
    ];
    for action in ACTIONS {
        auth::create_policy_rule(
            db,
            identity.tenant_id,
            CreatePolicyRule {
                principal_id: identity.principal_id,
                resource_id: None,
                action: (*action).into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }
}

async fn create_due_maintenance_for_resource(
    db: &sea_orm::DatabaseConnection,
    identity: &Identity,
    resource_id: Uuid,
    label: &str,
) -> (Uuid, Uuid, auth::AuthContext) {
    let context = auth::AuthContext {
        principal_id: identity.principal_id,
        tenant_id: identity.tenant_id,
        kind: "user".into(),
        is_system_admin: false,
        session_id: Uuid::new_v4(),
    };
    let work_plan = workplans::create_work_plan(
        db,
        &context,
        CreateWorkPlan {
            client_request_id: None,
            title: format!("{label} WorkPlan"),
            description: None,
            work_type: Some("maintenance".into()),
            priority: None,
            planned_start_at: Some(Utc::now() - ChronoDuration::hours(1)),
            planned_end_at: Some(Utc::now() + ChronoDuration::hours(4)),
            progress_mode: None,
        },
    )
    .await
    .expect("create WorkPlan for the Maintenance / Operations contention test");
    workplans::assign_work_plan(
        db,
        &context,
        work_plan.id,
        AssignWorkPlan {
            expected_version: work_plan.version,
            principal_id: identity.principal_id,
            assignment_kind: "responsible".into(),
            reason: None,
        },
    )
    .await
    .expect("assign the Maintenance responsible Principal");
    workplans::add_resource_target(
        db,
        &context,
        work_plan.id,
        AddResourceTarget {
            expected_version: work_plan.version + 1,
            resource_id,
            target_role: Some("target".into()),
        },
    )
    .await
    .expect("add the Maintenance Resource target");
    let maintenance = maintenance::create_maintenance(
        db,
        &context,
        work_plan.id,
        CreateMaintenance {
            client_request_id: None,
            resource_id,
            planned_start_at: Utc::now() - ChronoDuration::minutes(5),
            planned_end_at: Utc::now() + ChronoDuration::hours(2),
            responsible_principal_id: identity.principal_id,
            participant_principal_ids: Vec::new(),
            protection_reason: format!("{label} Protection"),
            details: Some("PostgreSQL Resource ownership race verification".into()),
        },
    )
    .await
    .expect("schedule Maintenance for the Resource");
    assert_eq!(maintenance.maintenance.status, "scheduled");
    assert_eq!(
        maintenance::process_due_maintenances(db)
            .await
            .expect("advance due Maintenance to confirmation"),
        1
    );
    (work_plan.id, maintenance.maintenance.id, context)
}

async fn create_scheduled_maintenance_for_resource(
    db: &sea_orm::DatabaseConnection,
    identity: &Identity,
    resource_id: Uuid,
    label: &str,
    start_due: bool,
) -> (Uuid, Uuid, auth::AuthContext) {
    let context = auth::AuthContext {
        principal_id: identity.principal_id,
        tenant_id: identity.tenant_id,
        kind: "user".into(),
        is_system_admin: false,
        session_id: Uuid::new_v4(),
    };
    let work_plan = workplans::create_work_plan(
        db,
        &context,
        CreateWorkPlan {
            client_request_id: None,
            title: format!("{label} WorkPlan"),
            description: None,
            work_type: Some("maintenance".into()),
            priority: None,
            planned_start_at: Some(Utc::now() - ChronoDuration::hours(1)),
            planned_end_at: Some(Utc::now() + ChronoDuration::hours(4)),
            progress_mode: None,
        },
    )
    .await
    .expect("create scheduled Maintenance WorkPlan");
    workplans::assign_work_plan(
        db,
        &context,
        work_plan.id,
        AssignWorkPlan {
            expected_version: work_plan.version,
            principal_id: identity.principal_id,
            assignment_kind: "responsible".into(),
            reason: None,
        },
    )
    .await
    .expect("assign scheduled Maintenance responsible Principal");
    workplans::add_resource_target(
        db,
        &context,
        work_plan.id,
        AddResourceTarget {
            expected_version: work_plan.version + 1,
            resource_id,
            target_role: Some("target".into()),
        },
    )
    .await
    .expect("add scheduled Maintenance Resource target");
    let maintenance = maintenance::create_maintenance(
        db,
        &context,
        work_plan.id,
        CreateMaintenance {
            client_request_id: None,
            resource_id,
            planned_start_at: if start_due {
                Utc::now() - ChronoDuration::minutes(5)
            } else {
                Utc::now() + ChronoDuration::hours(1)
            },
            planned_end_at: Utc::now() + ChronoDuration::hours(2),
            responsible_principal_id: identity.principal_id,
            participant_principal_ids: Vec::new(),
            protection_reason: format!("{label} Protection"),
            details: Some("Disposable PostgreSQL due-worker recovery verification".into()),
        },
    )
    .await
    .expect("create scheduled Maintenance");
    assert_eq!(maintenance.maintenance.status, "scheduled");
    (work_plan.id, maintenance.maintenance.id, context)
}

async fn request(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    payload: Option<Value>,
) -> Response {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = if let Some(payload) = payload {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(payload.to_string())
    } else {
        Body::empty()
    };
    app.clone()
        .oneshot(builder.body(body).expect("build Operations API request"))
        .await
        .expect("execute Operations API request")
}

async fn json_body(response: Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("read Operations API response body");
    serde_json::from_slice(&bytes).expect("decode Operations API JSON response")
}

fn core_process_http_post(
    base_url: &str,
    path: &str,
    token: &str,
    payload: &Value,
) -> (u16, Value) {
    let output = Command::new("curl")
        .args([
            "--silent",
            "--show-error",
            "--max-time",
            "30",
            "--write-out",
            "\n%{http_code}",
        ])
        .args([
            "-X",
            "POST",
            "-H",
            &format!("Authorization: Bearer {token}"),
            "-H",
            "Content-Type: application/json",
        ])
        .arg("--data-binary")
        .arg(payload.to_string())
        .arg(format!("{base_url}{path}"))
        .output()
        .expect("invoke curl against the actual Core process HTTP API");
    assert!(
        output.status.success(),
        "Core process HTTP request failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let response = String::from_utf8(output.stdout).expect("Core HTTP response is UTF-8");
    let (body, status) = response
        .rsplit_once('\n')
        .expect("curl appends the HTTP status code");
    let status = status
        .trim()
        .parse::<u16>()
        .expect("curl HTTP status is numeric");
    let body = serde_json::from_str(body).expect("Core HTTP response is JSON");
    (status, body)
}

fn core_process_http_post_empty(base_url: &str, path: &str, token: &str) -> (u16, Value) {
    let output = Command::new("curl")
        .args([
            "--silent",
            "--show-error",
            "--max-time",
            "30",
            "--write-out",
            "\\n%{http_code}",
            "-X",
            "POST",
            "-H",
            &format!("Authorization: Bearer {token}"),
        ])
        .arg(format!("{base_url}{path}"))
        .output()
        .expect("invoke empty POST against the actual Core process HTTP API");
    assert!(
        output.status.success(),
        "Core process HTTP request failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let response = String::from_utf8(output.stdout).expect("Core HTTP response is UTF-8");
    let (body, status) = response
        .rsplit_once('\n')
        .expect("curl appends the HTTP status code");
    let status = status
        .trim()
        .parse::<u16>()
        .expect("curl HTTP status is numeric");
    let body = serde_json::from_str(body).expect("Core HTTP response is JSON");
    (status, body)
}

async fn enqueue_operation_job(
    workplans_app: &Router,
    owner: &Identity,
    resource_id: Uuid,
    operation_plan_id: Uuid,
    plan_digest: &str,
    title: &str,
) -> Uuid {
    enqueue_operation_job_for_resources(
        workplans_app,
        owner,
        &[resource_id],
        operation_plan_id,
        plan_digest,
        title,
    )
    .await
}

async fn enqueue_operation_job_for_resources(
    workplans_app: &Router,
    owner: &Identity,
    resource_ids: &[Uuid],
    operation_plan_id: Uuid,
    plan_digest: &str,
    title: &str,
) -> Uuid {
    enqueue_operation_job_for_resources_with_kind(
        workplans_app,
        owner,
        resource_ids,
        operation_plan_id,
        plan_digest,
        "general",
        title,
    )
    .await
}

async fn enqueue_operation_job_for_resources_with_kind(
    workplans_app: &Router,
    owner: &Identity,
    resource_ids: &[Uuid],
    operation_plan_id: Uuid,
    plan_digest: &str,
    task_kind: &str,
    title: &str,
) -> Uuid {
    assert!(!resource_ids.is_empty(), "WorkPlan Job requires targets");
    let work_plan = request(
        workplans_app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":title})),
    )
    .await;
    assert_eq!(work_plan.status(), StatusCode::CREATED);
    let work_plan = json_body(work_plan).await;
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let assignment = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({
            "expected_version":1,
            "principal_id":owner.principal_id,
            "assignment_kind":"responsible"
        })),
    )
    .await;
    assert_eq!(assignment.status(), StatusCode::CREATED);
    let mut work_plan_version = 2_u64;
    for resource_id in resource_ids {
        let target = request(
            workplans_app,
            Method::POST,
            &format!("/api/v1/work-plans/{work_plan_id}/targets"),
            Some(&owner.token),
            Some(json!({
                "expected_version":work_plan_version,
                "resource_id":resource_id,
                "target_role":"target"
            })),
        )
        .await;
        assert_eq!(target.status(), StatusCode::CREATED);
        work_plan_version += 1;
    }
    let task = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version,
            "title":"Execute the approved Operation Plan",
            "task_type":"automated",
            "task_kind":task_kind,
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":operation_plan_id,"plan_digest":plan_digest}
        })),
    )
    .await;
    assert_eq!(task.status(), StatusCode::CREATED);
    let task = json_body(task).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let planned = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version + 1})),
    )
    .await;
    assert_eq!(planned.status(), StatusCode::OK);
    let planned = json_body(planned).await;
    let started = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({
            "expected_version":planned["version"],
            "reason":"start the controlled Operation Plan Job scenario"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);
    let enqueued = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap()
}

async fn create_approved_fake_operations_plan(
    operations_app: &Router,
    owner: &Identity,
    approver: &Identity,
    resource_id: Uuid,
    title: &str,
) -> (Uuid, String) {
    create_approved_fake_operations_plan_for_resources(
        operations_app,
        owner,
        approver,
        &[resource_id],
        title,
    )
    .await
}

async fn create_approved_fake_operations_plan_for_resources(
    operations_app: &Router,
    owner: &Identity,
    approver: &Identity,
    resource_ids: &[Uuid],
    title: &str,
) -> (Uuid, String) {
    assert!(!resource_ids.is_empty(), "Operations Plan requires targets");
    let created = request(
        operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":title,
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":resource_ids,
            "desired_state":{"interface":"eth0","mtu":9000}
        })),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let created = json_body(created).await;
    let plan_id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    let preview = request(
        operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(preview.status(), StatusCode::OK);
    let preview = json_body(preview).await;
    let digest = preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(preview["status"], "approval_required");
    let approved = request(
        operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::OK);
    (plan_id, digest)
}

async fn prepare_full_core_state_collect_job(
    db: &sea_orm::DatabaseConnection,
    owner: &Identity,
    resource_id: Uuid,
    title: &str,
) -> (Router, Uuid, u64) {
    let mut registry = crate::jobs::JobRegistry::new();
    let bridge: Arc<dyn OperationsAdapterBridge> =
        Arc::new(operations::adapter::UnavailableOperationsAdapterBridge);
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register the read-only production state-collection handler");
    let app = workplans_httpapi::router_with_registry(db.clone(), registry);

    let work_plan = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":title})),
    )
    .await;
    assert_eq!(work_plan.status(), StatusCode::CREATED);
    let work_plan = json_body(work_plan).await;
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let assignment = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({
            "expected_version":1,
            "principal_id":owner.principal_id,
            "assignment_kind":"responsible"
        })),
    )
    .await;
    assert_eq!(assignment.status(), StatusCode::CREATED);
    let target = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(target.status(), StatusCode::CREATED);
    let task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "title":"read-only state collection against an absent test Adapter",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":1,
            "task_payload":{
                "adapter_id":"missing-full-core-acquisition-test-adapter",
                "target":{"test_only":true}
            }
        })),
    )
    .await;
    assert_eq!(task_response.status(), StatusCode::CREATED);
    let task = json_body(task_response).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let task_version = task["version"]
        .as_u64()
        .expect("Task version is an integer");
    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(planned.status(), StatusCode::OK);
    let planned = json_body(planned).await;
    let started = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({
            "expected_version":planned["version"],
            "reason":"exercise the real Core Job Worker Resource ownership boundary"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);
    (app, task_id, task_version)
}

async fn enqueue_full_core_state_collect_job(
    app: &Router,
    owner: &Identity,
    task_id: Uuid,
    task_version: u64,
) -> Uuid {
    let enqueued = request(
        app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task_version})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PhasePolicyRevocationPoint {
    BeforeCapabilities,
    AfterApply,
    AfterVerify,
}

type SharedAtomicBool = Arc<std::sync::atomic::AtomicBool>;
type SharedOptionalUuid = Arc<std::sync::Mutex<Option<Uuid>>>;
type SharedOptionalResourcePolicyTarget = Arc<std::sync::Mutex<Option<(Uuid, Uuid)>>>;

#[derive(Clone)]
struct FakeOperationsBridge {
    db: sea_orm::DatabaseConnection,
    apply_calls: Arc<AtomicUsize>,
    verify_calls: Arc<AtomicUsize>,
    rollback_calls: Arc<AtomicUsize>,
    apply_gate: Option<Arc<ApplyGate>>,
    revoke_policy_before_next_capabilities: Option<(Uuid, SharedAtomicBool)>,
    revoke_resource_policy_before_next_capabilities:
        Option<(SharedOptionalResourcePolicyTarget, SharedAtomicBool)>,
    expire_plan_before_next_capabilities: Option<(SharedOptionalUuid, SharedAtomicBool)>,
    change_plan_digest_before_next_capabilities: Option<(SharedOptionalUuid, SharedAtomicBool)>,
    disable_principal_before_next_capabilities: Option<(Uuid, SharedAtomicBool)>,
    disable_discovery_authorization_before_next_capabilities: Option<(Uuid, SharedAtomicBool)>,
    pause_precondition_once: Option<(SharedAtomicBool, Arc<ApplyGate>)>,
    phase_policy_revocation: Option<(
        PhasePolicyRevocationPoint,
        Uuid,
        Uuid,
        String,
        SharedAtomicBool,
    )>,
    verify_fails: bool,
    rollback_fails: bool,
}

impl FakeOperationsBridge {
    async fn maybe_revoke_phase_policy(
        &self,
        tenant_id: Uuid,
        point: PhasePolicyRevocationPoint,
    ) -> Result<(), AdapterError> {
        let Some((configured_point, policy_rule_id, resource_id, action, armed)) =
            &self.phase_policy_revocation
        else {
            return Ok(());
        };
        if *configured_point != point || !armed.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        let deleted = self
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "DELETE FROM policy_rules WHERE tenant_id=$1 AND id=$2 AND resource_id=$3 AND action=$4 AND effect='allow'",
                vec![
                    tenant_id.into(),
                    (*policy_rule_id).into(),
                    (*resource_id).into(),
                    action.clone().into(),
                ],
            ))
            .await
            .map_err(|error| AdapterError::Failed(error.to_string()))?;
        if deleted.rows_affected() != 1 {
            return Err(AdapterError::Failed(format!(
                "test Resource-scoped {action} revocation did not delete exactly one Allow rule"
            )));
        }
        Ok(())
    }
}

struct ApplyGate {
    started: Notify,
    release: Notify,
}

fn successful_steps(request: &AdapterExecutionRequest) -> Vec<AdapterStepResult> {
    request
        .preview
        .steps
        .iter()
        .enumerate()
        .map(|(index, _)| AdapterStepResult {
            ordinal: (index + 1) as u32,
            status: "succeeded".into(),
            result: json!({"verified_by": "fake-adapter", "step": index + 1}),
            error: None,
        })
        .collect()
}

#[async_trait]
impl OperationsAdapterBridge for FakeOperationsBridge {
    async fn get_capabilities(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        _resource_ids: &[Uuid],
        _authorization_ids: &BTreeMap<Uuid, Uuid>,
        _authorization_targets: &BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<CapabilityReport, AdapterError> {
        self.maybe_revoke_phase_policy(tenant_id, PhasePolicyRevocationPoint::BeforeCapabilities)
            .await?;
        if let Some((policy_rule_id, armed)) = &self.revoke_policy_before_next_capabilities
            && armed.swap(false, Ordering::SeqCst)
        {
            let updated = self
                .db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "DELETE FROM policy_rules WHERE tenant_id=$1 AND id=$2 AND resource_id IS NULL AND action='operations:apply' AND effect='allow'",
                    vec![tenant_id.into(), (*policy_rule_id).into()],
                ))
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            if updated.rows_affected() != 1 {
                return Err(AdapterError::Failed(
                    "test global Apply Policy revocation did not delete exactly one allow rule"
                        .into(),
                ));
            }
        }
        if let Some((policy_target, armed)) = &self.revoke_resource_policy_before_next_capabilities
            && armed.swap(false, Ordering::SeqCst)
        {
            let (policy_rule_id, resource_id) = policy_target
                .lock()
                .expect("lock the configured Resource-scoped Policy target")
                .ok_or_else(|| {
                    AdapterError::Failed("test Resource-scoped Policy target is missing".into())
                })?;
            let updated = self
                .db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE policy_rules SET effect='deny' WHERE tenant_id=$1 AND id=$2 AND resource_id=$3 AND action='operations:apply'",
                    vec![tenant_id.into(), policy_rule_id.into(), resource_id.into()],
                ))
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            if updated.rows_affected() != 1 {
                return Err(AdapterError::Failed(
                    "test Resource-scoped Policy revocation did not update exactly one rule".into(),
                ));
            }
        }
        if let Some((plan_id, armed)) = &self.expire_plan_before_next_capabilities
            && armed.swap(false, Ordering::SeqCst)
        {
            let plan_id = plan_id
                .lock()
                .expect("lock the configured Plan expiry target")
                .ok_or_else(|| AdapterError::Failed("test Plan expiry target is missing".into()))?;
            let updated = self
                .db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE operation_plans SET expires_at=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2",
                    vec![tenant_id.into(), plan_id.into()],
                ))
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            if updated.rows_affected() != 1 {
                return Err(AdapterError::Failed(
                    "test Plan expiry mutation did not update exactly one row".into(),
                ));
            }
        }
        if let Some((plan_id, armed)) = &self.change_plan_digest_before_next_capabilities
            && armed.swap(false, Ordering::SeqCst)
        {
            let plan_id = plan_id
                .lock()
                .expect("lock the configured Plan digest target")
                .ok_or_else(|| AdapterError::Failed("test Plan digest target is missing".into()))?;
            let updated = self
                .db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE operation_plans SET plan_digest=CASE WHEN plan_digest=repeat('0',64) THEN repeat('1',64) ELSE repeat('0',64) END WHERE tenant_id=$1 AND id=$2",
                    vec![tenant_id.into(), plan_id.into()],
                ))
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            if updated.rows_affected() != 1 {
                return Err(AdapterError::Failed(
                    "test Plan digest mutation did not update exactly one row".into(),
                ));
            }
        }
        if let Some((principal_id, armed)) = &self.disable_principal_before_next_capabilities
            && armed.swap(false, Ordering::SeqCst)
        {
            let updated = self
                .db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE local_users SET disabled_at=COALESCE(disabled_at,clock_timestamp()) WHERE principal_id=$1",
                    vec![(*principal_id).into()],
                ))
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            if updated.rows_affected() != 1 {
                return Err(AdapterError::Failed(
                    "test Principal disablement did not update exactly one local user".into(),
                ));
            }
        }
        if let Some((authorization_id, armed)) =
            &self.disable_discovery_authorization_before_next_capabilities
            && armed.swap(false, Ordering::SeqCst)
        {
            let updated = self
                .db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE discovery_authorizations SET enabled=false WHERE tenant_id=$1 AND id=$2",
                    vec![tenant_id.into(), (*authorization_id).into()],
                ))
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            if updated.rows_affected() != 1 {
                return Err(AdapterError::Failed(
                    "test Discovery Authorization disablement did not update exactly one row"
                        .into(),
                ));
            }
        }
        Ok(CapabilityReport {
            adapter_id: adapter_id.into(),
            capabilities: [
                "state.read",
                "config.validate",
                "config.backup",
                "config.apply",
                "config.rollback",
                "config.verify",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        })
    }

    async fn get_state(
        &self,
        _tenant_id: Uuid,
        _adapter_id: &str,
        _resource_id: Uuid,
        _authorization_ids: &BTreeMap<Uuid, Uuid>,
        _authorization_targets: &BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<Value, AdapterError> {
        if let Some((armed, gate)) = &self.pause_precondition_once
            && armed.swap(false, Ordering::SeqCst)
        {
            let released = gate.release.notified();
            gate.started.notify_one();
            released.await;
        }
        Ok(json!({"link": "up", "mtu": 1500}))
    }

    async fn plan(&self, request: AdapterPlanRequest) -> Result<AdapterPlan, AdapterError> {
        let steps = request
            .resource_ids
            .iter()
            .map(|resource_id| AdapterPlanStep {
                resource_id: Some(*resource_id),
                capability: "config.apply".into(),
                action: "set_mtu".into(),
                description: "Set the interface MTU".into(),
                before_state: Some(json!({"mtu": 1500})),
                desired_state: request.desired_state.clone(),
                rollback_supported: true,
                management_connection_risk: false,
            })
            .collect();
        Ok(AdapterPlan {
            required_capabilities: vec!["config.apply".into()],
            steps,
            impact: vec![json!({"scope": "interface", "effect": "mtu-change"})],
            validation: vec![ValidationResult {
                severity: "info".into(),
                code: "fake-validation-passed".into(),
                message: "fake adapter validation passed".into(),
                passed: true,
            }],
            preconditions: json!({"generation": "stable"}),
            backup_supported: true,
            rollback_supported: true,
            management_connection_risk: false,
            // Exercise separate-principal approval through the full HTTP flow.
            risk_level: "high".into(),
        })
    }

    async fn backup_config(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<BackupReport, AdapterError> {
        let mut backups = Vec::new();
        for resource_id in &request.plan.resource_ids {
            let backup_id = Uuid::new_v4();
            let statement = Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_config_backups \
                 (id, tenant_id, resource_id, adapter_id, backup_payload, created_by_principal_id) \
                 VALUES ($1, $2, $3, $4, $5, $6)",
                vec![
                    backup_id.into(),
                    request.plan.tenant_id.into(),
                    (*resource_id).into(),
                    request.plan.adapter_id.clone().into(),
                    json!({"prior_state": {"mtu": 1500}, "secret_marker": "backup-payload-must-not-leak"}).into(),
                    request.actor_principal_id.into(),
                ],
            );
            self.db
                .execute_raw(statement)
                .await
                .map_err(|error| AdapterError::Failed(error.to_string()))?;
            backups.push(BackupReference {
                resource_id: *resource_id,
                backup_id,
            });
        }
        Ok(BackupReport {
            supported: true,
            created: true,
            backups,
            summary: "fake pre-change backup created".into(),
        })
    }

    async fn apply(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError> {
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.apply_gate {
            let released = gate.release.notified();
            gate.started.notify_one();
            released.await;
        }
        self.maybe_revoke_phase_policy(
            request.plan.tenant_id,
            PhasePolicyRevocationPoint::AfterApply,
        )
        .await?;
        assert_eq!(
            request.backup_references.len(),
            request.plan.resource_ids.len()
        );
        Ok(AdapterExecutionReport {
            adapter_run_id: Some("fake-apply-run".into()),
            summary: "fake apply succeeded".into(),
            steps: successful_steps(request),
        })
    }

    async fn verify(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterVerifyReport, AdapterError> {
        self.verify_calls.fetch_add(1, Ordering::SeqCst);
        self.maybe_revoke_phase_policy(
            request.plan.tenant_id,
            PhasePolicyRevocationPoint::AfterVerify,
        )
        .await?;
        Ok(AdapterVerifyReport {
            verified: !self.verify_fails,
            summary: if self.verify_fails {
                "fake verification found drift"
            } else {
                "fake verification succeeded"
            }
            .into(),
            result: json!({"matches_desired_state": !self.verify_fails}),
            steps: successful_steps(request),
        })
    }

    async fn rollback(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError> {
        self.rollback_calls.fetch_add(1, Ordering::SeqCst);
        if request.backup_payloads.is_none() || request.backup_references.is_empty() {
            return Err(AdapterError::Failed(
                "rollback did not receive the stored backup payload".into(),
            ));
        }
        if self.rollback_fails {
            return Err(AdapterError::Failed(
                "fake Adapter returned an uncertain Rollback outcome".into(),
            ));
        }
        Ok(AdapterExecutionReport {
            adapter_run_id: Some("fake-rollback-run".into()),
            summary: "fake rollback succeeded".into(),
            steps: successful_steps(request),
        })
    }
}

#[derive(Clone)]
struct ApplyOperationsJobHandler {
    db: sea_orm::DatabaseConnection,
    bridge: Arc<FakeOperationsBridge>,
    resource_ids: Vec<Uuid>,
    ownership_returned: Arc<AtomicUsize>,
    force_handoff_rollback_once: bool,
    compete_first_handoff: bool,
    handoff_gate: Option<Arc<ApplyGate>>,
}

#[derive(Clone)]
struct ApplyOnlyOperationsJobHandler {
    db: sea_orm::DatabaseConnection,
    bridge: Arc<FakeOperationsBridge>,
    resource_ids: Vec<Uuid>,
}

#[derive(Clone)]
struct ReserveResourcesJobHandler {
    resource_ids: Vec<Uuid>,
    gate: Option<Arc<ApplyGate>>,
}

#[async_trait]
impl crate::jobs::JobHandler for ReserveResourcesJobHandler {
    async fn execute(
        &self,
        context: crate::jobs::JobContext,
        _payload: Value,
    ) -> Result<Value, crate::jobs::JobHandlerError> {
        context
            .reserve_resources_for_operations(&self.resource_ids)
            .await
            .map_err(|error| {
                crate::jobs::JobHandlerError::Failed(crate::jobs::JobExecutionError::new(
                    "resource_reservation_failed",
                    error.to_string(),
                    false,
                ))
            })?;
        if let Some(gate) = &self.gate {
            let released = gate.release.notified();
            gate.started.notify_one();
            released.await;
        }
        Ok(json!({"resource_reservation":"completed"}))
    }
}

#[async_trait]
impl crate::jobs::JobHandler for ApplyOnlyOperationsJobHandler {
    async fn execute(
        &self,
        context: crate::jobs::JobContext,
        payload: Value,
    ) -> Result<Value, crate::jobs::JobHandlerError> {
        let fail = |message: String| {
            crate::jobs::JobHandlerError::Failed(crate::jobs::JobExecutionError::new(
                "operations_job_apply_failed",
                message,
                false,
            ))
        };
        let task_payload = payload
            .get("task_payload")
            .ok_or_else(|| fail("WorkPlan Task payload is missing".into()))?;
        let plan_id = task_payload
            .get("operation_plan_id")
            .and_then(Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok())
            .ok_or_else(|| fail("Operation Plan ID is missing or invalid".into()))?;
        let plan_digest = task_payload
            .get("plan_digest")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("Operation Plan digest is missing".into()))?
            .to_owned();

        context
            .reserve_resources_for_operations(&self.resource_ids)
            .await
            .map_err(|error| fail(error.to_string()))?;
        let response = operations::apply_plan_for_job(
            &self.db,
            self.bridge.as_ref(),
            context.lease(),
            plan_id,
            ExecutePlan { plan_digest },
        )
        .await
        .map_err(|error| fail(error.to_string()))?;
        if response.run.status != "succeeded" {
            return Err(fail(format!(
                "Operations Apply completed with Run status {}",
                response.run.status
            )));
        }
        Ok(json!({
            "operation_plan_id": plan_id,
            "operation_run_id": response.run.id,
            "phase": "apply",
        }))
    }
}

#[async_trait]
impl crate::jobs::JobHandler for ApplyOperationsJobHandler {
    async fn execute(
        &self,
        context: crate::jobs::JobContext,
        payload: Value,
    ) -> Result<Value, crate::jobs::JobHandlerError> {
        let fail = |message: String| {
            crate::jobs::JobHandlerError::Failed(crate::jobs::JobExecutionError::new(
                "operations_job_handoff_failed",
                message,
                false,
            ))
        };
        let task_payload = payload
            .get("task_payload")
            .ok_or_else(|| fail("WorkPlan Task payload is missing".into()))?;
        let plan_id = task_payload
            .get("operation_plan_id")
            .and_then(Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok())
            .ok_or_else(|| fail("Operation Plan ID is missing or invalid".into()))?;
        let plan_digest = task_payload
            .get("plan_digest")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("Operation Plan digest is missing".into()))?
            .to_owned();

        if self.force_handoff_rollback_once {
            // Fail the second sorted Resource transfer after the Run row and
            // first Resource update have executed. The single handoff
            // transaction must roll both back.
            self.db
                .execute_unprepared(
                    "DROP TRIGGER IF EXISTS phase3_test_reject_job_handoff ON resource_execution_ownerships",
                )
                .await
                .map_err(|error| fail(error.to_string()))?;
            self.db
                .execute_unprepared("DROP FUNCTION IF EXISTS phase3_test_reject_job_handoff()")
                .await
                .map_err(|error| fail(error.to_string()))?;
            self.db
                .execute_unprepared(&format!(
                    "CREATE FUNCTION phase3_test_reject_job_handoff() RETURNS trigger \
                     LANGUAGE plpgsql AS $$ BEGIN \
                       IF NEW.owner_kind='operation' AND NEW.job_id IS NOT NULL \
                          AND NEW.resource_id='{}'::uuid THEN \
                         RAISE EXCEPTION 'injected second Resource handoff failure' USING ERRCODE='23514'; \
                       END IF; RETURN NEW; END $$",
                    self.resource_ids[1]
                ))
                .await
                .map_err(|error| fail(error.to_string()))?;
            self.db
                .execute_unprepared(
                    "CREATE TRIGGER phase3_test_reject_job_handoff \
                     BEFORE UPDATE OF owner_kind ON resource_execution_ownerships \
                     FOR EACH ROW EXECUTE FUNCTION phase3_test_reject_job_handoff()",
                )
                .await
                .map_err(|error| fail(error.to_string()))?;

            context
                .reserve_resources_for_operations(&self.resource_ids)
                .await
                .map_err(|error| fail(error.to_string()))?;
            let before: Vec<(Uuid, i64)> = self
                .db
                .query_all_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
                     WHERE tenant_id=$1 AND job_id=$2 AND job_attempt_number=$3 \
                       AND job_generation=$4 AND job_lease_owner=$5 ORDER BY resource_id",
                    vec![
                        context.lease().tenant_id.into(),
                        context.lease().job_id.into(),
                        context.lease().attempt_number.into(),
                        context.lease().generation.into(),
                        context.lease().lease_owner.into(),
                    ],
                ))
                .await
                .map_err(|error| fail(error.to_string()))?
                .into_iter()
                .map(|row| {
                    (
                        row.try_get_by("resource_id").expect("Resource owner ID"),
                        row.try_get_by("ownership_generation")
                            .expect("Resource ownership generation"),
                    )
                })
                .collect();
            let failed_handoff = operations::apply_plan_for_job(
                &self.db,
                self.bridge.as_ref(),
                context.lease(),
                plan_id,
                ExecutePlan {
                    plan_digest: plan_digest.clone(),
                },
            )
            .await;
            assert!(
                failed_handoff.is_err(),
                "injected Resource transfer must abort the handoff"
            );
            let persisted_runs: i64 = self.db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 \
                     AND execution_origin='job' AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4",
                    vec![context.lease().tenant_id.into(), context.lease().job_id.into(), context.lease().attempt_number.into(), context.lease().generation.into()],
                ))
                .await
                .map_err(|error| fail(error.to_string()))?
                .expect("Job Operation Run count")
                .try_get_by("count")
                .expect("read Job Operation Run count");
            let after: Vec<(Uuid, i64)> = self
                .db
                .query_all_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT resource_id,ownership_generation FROM resource_execution_ownerships \
                     WHERE tenant_id=$1 AND job_id=$2 AND job_attempt_number=$3 \
                       AND job_generation=$4 AND job_lease_owner=$5 ORDER BY resource_id",
                    vec![
                        context.lease().tenant_id.into(),
                        context.lease().job_id.into(),
                        context.lease().attempt_number.into(),
                        context.lease().generation.into(),
                        context.lease().lease_owner.into(),
                    ],
                ))
                .await
                .map_err(|error| fail(error.to_string()))?
                .into_iter()
                .map(|row| {
                    (
                        row.try_get_by("resource_id").expect("Resource owner ID"),
                        row.try_get_by("ownership_generation")
                            .expect("Resource ownership generation"),
                    )
                })
                .collect();
            assert_eq!(
                persisted_runs, 0,
                "failed handoff must roll back its Run row"
            );
            assert_eq!(
                after, before,
                "failed handoff must roll back every Resource owner and generation"
            );
            self.db
                .execute_unprepared(
                    "DROP TRIGGER phase3_test_reject_job_handoff ON resource_execution_ownerships",
                )
                .await
                .map_err(|error| fail(error.to_string()))?;
            self.db
                .execute_unprepared("DROP FUNCTION phase3_test_reject_job_handoff()")
                .await
                .map_err(|error| fail(error.to_string()))?;
        }

        let mut run_ids = Vec::new();
        for phase in ["apply", "verify", "rollback"] {
            context
                .reserve_resources_for_operations(&self.resource_ids)
                .await
                .map_err(|error| fail(error.to_string()))?;
            if phase == "apply"
                && let Some(gate) = &self.handoff_gate
            {
                let released = gate.release.notified();
                gate.started.notify_one();
                released.await;
            }
            let response = match phase {
                "apply" => {
                    if self.compete_first_handoff {
                        let gate = self.bridge.apply_gate.as_ref()
                            .expect("competing handoff test needs an Apply gate")
                            .clone();
                        let started = gate.started.notified();
                        let db = self.db.clone();
                        let bridge = self.bridge.clone();
                        let lease = context.lease().clone();
                        let digest = plan_digest.clone();
                        let first = tokio::spawn(async move {
                            operations::apply_plan_for_job(
                                &db,
                                bridge.as_ref(),
                                &lease,
                                plan_id,
                                ExecutePlan { plan_digest: digest },
                            ).await
                        });
                        if tokio::time::timeout(Duration::from_secs(5), started)
                            .await
                            .is_err()
                        {
                            let early_result = first.await;
                            panic!(
                                "first Job Operations Apply did not reach the gated Adapter; task result: {early_result:?}"
                            );
                        }

                        let stale_job_write = context
                            .reserve_resources_for_operations(&self.resource_ids)
                            .await;
                        assert!(stale_job_write.is_err(), "the old Job worker must not reacquire Operation-owned Resources");

                        let competing = operations::apply_plan_for_job(
                            &self.db,
                            self.bridge.as_ref(),
                            context.lease(),
                            plan_id,
                            ExecutePlan { plan_digest: plan_digest.clone() },
                        ).await;
                        assert!(competing.is_err(), "a second handoff must not start while the Plan is applying");
                        let concurrent_state = self.db
                            .query_one_raw(Statement::from_sql_and_values(
                                DatabaseBackend::Postgres,
                                "SELECT \
                                  (SELECT count(*) FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='job' AND job_id=$3 AND status='running')::bigint AS runs, \
                                  (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$3 AND owner_kind='operation' AND state='active')::bigint AS owners",
                                vec![context.lease().tenant_id.into(), plan_id.into(), context.lease().job_id.into()],
                            ))
                            .await
                            .map_err(|error| fail(error.to_string()))?
                            .expect("competing handoff state");
                        assert_eq!(concurrent_state.try_get_by::<i64, _>("runs").unwrap(), 1);
                        assert_eq!(concurrent_state.try_get_by::<i64, _>("owners").unwrap(), self.resource_ids.len() as i64);
                        gate.release.notify_one();
                        first.await.map_err(|error| fail(error.to_string()))?
                    } else {
                        operations::apply_plan_for_job(
                            &self.db,
                            self.bridge.as_ref(),
                            context.lease(),
                            plan_id,
                            ExecutePlan { plan_digest: plan_digest.clone() },
                        ).await
                    }
                }
                "verify" => {
                    operations::verify_plan_for_job(
                        &self.db,
                        self.bridge.as_ref(),
                        context.lease(),
                        plan_id,
                        ExecutePlan {
                            plan_digest: plan_digest.clone(),
                        },
                    )
                    .await
                }
                "rollback" => {
                    operations::rollback_plan_for_job(
                        &self.db,
                        self.bridge.as_ref(),
                        context.lease(),
                        plan_id,
                        ExecutePlan {
                            plan_digest: plan_digest.clone(),
                        },
                    )
                    .await
                }
                _ => unreachable!(),
            }
            .map_err(|error| fail(error.to_string()))?;
            let expected_status = if phase == "verify" && self.bridge.verify_fails {
                "failed"
            } else {
                "succeeded"
            };
            if response.run.status != expected_status {
                return Err(fail(format!(
                    "Operations {phase} completed with Run status {}, expected {expected_status}",
                    response.run.status,
                )));
            }
            run_ids.push(response.run.id);

            let owned_resource_rows = self
                .db
                .query_all_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='job' AND job_id=$2 AND job_attempt_number=$3 AND job_generation=$4 AND job_lease_owner=$5 AND state='active' ORDER BY resource_id",
                    vec![
                        context.lease().tenant_id.into(),
                        context.lease().job_id.into(),
                        context.lease().attempt_number.into(),
                        context.lease().generation.into(),
                        context.lease().lease_owner.into(),
                    ],
                ))
                .await
                .map_err(|error| fail(error.to_string()))?;
            let owned_resource_ids = owned_resource_rows
                .iter()
                .map(|row| {
                    row.try_get_by::<Uuid, _>("resource_id")
                        .expect("read Job-owned Resource ID")
                })
                .collect::<Vec<_>>();
            let mut expected_resource_ids = self.resource_ids.clone();
            expected_resource_ids.sort_unstable();
            if owned_resource_ids != expected_resource_ids {
                return Err(fail(format!(
                    "Operations {phase} returned Resource owner set {owned_resource_ids:?}, expected {expected_resource_ids:?} for the current Job Attempt"
                )));
            }
            self.ownership_returned.fetch_add(1, Ordering::SeqCst);
        }
        Ok(json!({
            "operation_plan_id": plan_id,
            "operation_run_ids": run_ids,
            "phases": ["apply", "verify", "rollback"],
        }))
    }
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_job_worker_heartbeat_and_job_origin_resolution_races_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Job Worker Recovery race integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all migrations before Job Worker Recovery race coverage");

    let owner = create_identity(&db, None, "job-recovery-race-owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "job-recovery-race-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
        "jobs:resolve",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let mut resource_ids = vec![Uuid::new_v4(), Uuid::new_v4()];
    resource_ids.sort_unstable();
    for (index, resource_id) in resource_ids.iter().enumerate() {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("job-recovery-race-resource-{index}").into(),
            ],
        ))
        .await
        .expect("create Resource for Job Worker Recovery race");
    }

    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let operations_app =
        httpapi::router_with_components(db.clone(), adapters::default_registry(), None, bridge);
    let mut enqueue_registry = crate::jobs::JobRegistry::new();
    enqueue_registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: resource_ids.clone(),
                gate: None,
            },
        )
        .expect("register test-only handler required to enqueue general WorkPlan Jobs");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), enqueue_registry);

    // Heartbeat owns the Job and Run rows while its Resource renewal waits.
    // A separate Core Worker must skip the locked Job, then the Heartbeat
    // must renew the entire Resource owner set.
    let (plan_id, plan_digest) = create_approved_fake_operations_plan_for_resources(
        &operations_app,
        &owner,
        &approver,
        &resource_ids,
        "Job heartbeat wins before peer Recovery",
    )
    .await;
    let job_id = enqueue_operation_job_for_resources(
        &workplans_app,
        &owner,
        &resource_ids,
        plan_id,
        &plan_digest,
        "Exercise Job heartbeat and peer Recovery ordering",
    )
    .await;
    let fixture = seed_job_origin_recovery_fixture(
        &db,
        owner.tenant_id,
        owner.principal_id,
        job_id,
        plan_id,
        &resource_ids,
    )
    .await;
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE jobs SET lease_until=clock_timestamp()+interval '350 milliseconds' WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), job_id.into()],
    ))
    .await
    .expect("set a short Job lease for Heartbeat-first ordering");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE operation_runs SET lease_until=clock_timestamp()+interval '350 milliseconds' WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), fixture.run_id.into()],
    ))
    .await
    .expect("set a matching short Operation Run lease");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE resource_execution_ownerships SET lease_expires_at=clock_timestamp()+interval '5 seconds' WHERE tenant_id=$1 AND job_id=$2",
        vec![owner.tenant_id.into(), job_id.into()],
    ))
    .await
    .expect("keep both Resource owners valid during the controlled renewal wait");
    let gate = db
        .begin()
        .await
        .expect("begin the Heartbeat-first Resource-owner lock gate");
    let gate_pid: i32 = gate
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT pg_backend_pid() AS pid",
        ))
        .await
        .expect("read Heartbeat-first Resource lock gate PID")
        .expect("Heartbeat-first Resource lock gate PID row")
        .try_get_by("pid")
        .expect("decode Heartbeat-first Resource lock gate PID");
    gate.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3 FOR UPDATE",
        vec![owner.tenant_id.into(), resource_ids[0].into(), job_id.into()],
    ))
    .await
    .expect("lock one Resource owner to delay the Job Heartbeat")
    .expect("first Job-origin Resource owner exists");

    let heartbeat_db = db.clone();
    let heartbeat_lease = fixture.lease.clone();
    let heartbeat = tokio::spawn(async move {
        crate::jobs::renew_job_lease_once(&heartbeat_db, &heartbeat_lease, Duration::from_secs(60))
            .await
    });
    wait_for_pg_activity_lock_wait(
        &db,
        "%",
        "UPDATE resource_execution_ownerships SET lease_expires_at=$6",
        Some(gate_pid),
        "Job Heartbeat to hold Job and Run rows while waiting for the Resource owner",
    )
    .await;
    wait_for_job_lease_expiry(&db, owner.tenant_id, job_id).await;

    let peer = start_job_recovery_process().await;
    peer.release();
    peer.wait().await;
    let still_running: bool = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status='running' AS running FROM jobs WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Job while Heartbeat still owns its row")
        .expect("Job state while Heartbeat owns its row")
        .try_get_by("running")
        .expect("decode Job running state");
    assert!(
        still_running,
        "peer Recovery must skip the Job row locked by the Heartbeat transaction"
    );
    gate.rollback()
        .await
        .expect("release the Heartbeat-first Resource owner gate");
    assert_eq!(
        heartbeat
            .await
            .expect("join Job Heartbeat transaction")
            .expect("Job Heartbeat database operation"),
        Some(false),
        "the original Heartbeat must renew the still-current Job lease"
    );
    let renewed = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status='running' AND job.lease_until>clock_timestamp() AS job_fresh, \
                    run.status='running' AND run.lease_until>clock_timestamp() AS run_fresh, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id \
                       AND owner.job_id=job.id AND owner.owner_kind='operation' AND owner.state='active' \
                       AND owner.lease_expires_at>clock_timestamp())::bigint AS fresh_owners \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
               AND run.execution_origin='job' WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect renewed Job, Run and complete Resource owner set")
        .expect("renewed Job-origin state row");
    assert!(renewed.try_get_by::<bool, _>("job_fresh").unwrap());
    assert!(renewed.try_get_by::<bool, _>("run_fresh").unwrap());
    assert_eq!(
        renewed.try_get_by::<i64, _>("fresh_owners").unwrap(),
        resource_ids.len() as i64
    );

    // Recovery-first ordering: the peer Worker fences the Run and Resource
    // owner set before a stale Heartbeat and human Resolution resume.
    exercise_job_recovery_first_resolution_race(
        &db,
        &owner,
        &fixture,
        resource_ids[0],
        crate::jobs::IndeterminateDecision::ConfirmSucceeded {
            result: json!({"reconciled":true,"source":"operator-observation"}),
        },
        "succeeded",
        "succeeded",
    )
    .await;

    // Exercise every Job-origin Resolution decision. ConfirmNotApplied is
    // last because it deliberately returns the full owner set to the Job.
    for (decision, expected_job_status, expected_run_status, title) in [
        (
            crate::jobs::IndeterminateDecision::ConfirmFailed {
                code: "operator_confirmed_failure".into(),
                message: "Reconciliation confirmed the operation failed".into(),
            },
            "failed",
            "failed",
            "Job-origin ConfirmFailed race",
        ),
        (
            crate::jobs::IndeterminateDecision::ConfirmNotApplied,
            "retry_waiting",
            "failed",
            "Job-origin ConfirmNotApplied race",
        ),
    ] {
        let (plan_id, plan_digest) = create_approved_fake_operations_plan_for_resources(
            &operations_app,
            &owner,
            &approver,
            &resource_ids,
            title,
        )
        .await;
        let job_id = enqueue_operation_job_for_resources(
            &workplans_app,
            &owner,
            &resource_ids,
            plan_id,
            &plan_digest,
            title,
        )
        .await;
        let fixture = seed_job_origin_recovery_fixture(
            &db,
            owner.tenant_id,
            owner.principal_id,
            job_id,
            plan_id,
            &resource_ids,
        )
        .await;
        exercise_job_recovery_first_resolution_race(
            &db,
            &owner,
            &fixture,
            resource_ids[0],
            decision,
            expected_job_status,
            expected_run_status,
        )
        .await;
        if expected_job_status == "retry_waiting" {
            // This integration script shares one disposable database across
            // cases. Keep the deliberately retryable ConfirmNotApplied Job
            // out of later tests' generic `general` Worker claims.
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE jobs SET available_at=clock_timestamp()+interval '1 day' WHERE tenant_id=$1 AND id=$2 AND status='retry_waiting'",
                vec![owner.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("defer the retryable Job fixture until its owning test completes");
        }
    }

    db.close()
        .await
        .expect("close Job Worker Recovery race integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_job_operations_atomic_handoff_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(10)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Job Operations handoff integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all Marron migrations including Job Operations handoff");
    let handoff_guard_exists: bool = db
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgname='resource_execution_ownerships_job_handoff_guard' AND NOT tgisinternal) AS exists".to_owned(),
        ))
        .await
        .expect("inspect Job Operations database handoff guard")
        .expect("handoff guard result")
        .try_get_by("exists")
        .expect("read handoff guard presence");
    assert!(
        handoff_guard_exists,
        "Migration 0023 must install its immutable Job-to-Run binding trigger"
    );

    let owner = create_identity(&db, None, "job-operations-owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "job-operations-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
        "jobs:resolve",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let mut resource_ids = vec![Uuid::new_v4(), Uuid::new_v4()];
    resource_ids.sort_unstable();
    for (index, resource_id) in resource_ids.iter().enumerate() {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("job-operations-handoff-resource-{index}").into(),
            ],
        ))
        .await
        .expect("create Job Operations target Resource");
    }

    // Verify that each Job phase can rely on Resource-scoped grants. Remove
    // the requester's global grants for pre-change backup, Verify, and
    // Rollback, then grant those actions separately on both target Resources.
    let removed_global_phase_grants = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND resource_id IS NULL AND action IN ('devices:backup','operations:verify','operations:rollback') AND effect='allow'",
            vec![owner.tenant_id.into(), owner.principal_id.into()],
        ))
        .await
        .expect("remove global backup, Verify, and Rollback grants");
    assert_eq!(
        removed_global_phase_grants.rows_affected(),
        3,
        "the test must remove one global Allow rule for each phase-specific action"
    );
    for resource_id in &resource_ids {
        for action in ["devices:backup", "operations:verify", "operations:rollback"] {
            auth::create_policy_rule(
                &db,
                owner.tenant_id,
                CreatePolicyRule {
                    principal_id: owner.principal_id,
                    resource_id: Some(*resource_id),
                    action: action.into(),
                    effect: "allow".into(),
                },
            )
            .await
            .unwrap_or_else(|error| {
                panic!("grant Resource-scoped {action} for {resource_id}: {error}")
            });
            assert!(
                auth::authorize_principal(
                    &db,
                    owner.tenant_id,
                    owner.principal_id,
                    "user",
                    false,
                    action,
                    Some(*resource_id),
                )
                .await
                .unwrap_or_else(|error| panic!("evaluate Resource-scoped {action}: {error}")),
                "Resource-scoped {action} must authorize its matching Resource"
            );
        }
    }
    for action in ["devices:backup", "operations:verify", "operations:rollback"] {
        assert!(
            !auth::authorize_principal(
                &db,
                owner.tenant_id,
                owner.principal_id,
                "user",
                false,
                action,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("evaluate tenant-wide {action}: {error}")),
            "Resource-scoped {action} must not create a tenant-wide grant"
        );
    }

    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'job-operations-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Job Operations Discovery source");
    let mut authorization_ids = serde_json::Map::new();
    for (index, resource_id) in resource_ids.iter().enumerate() {
        let authorization_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
            vec![
                authorization_id.into(),
                owner.tenant_id.into(),
                source_id.into(),
                (*resource_id).into(),
                json!({"endpoint":format!("192.0.2.{}",71+index)}).into(),
                owner.principal_id.into(),
            ],
        ))
        .await
        .expect("create Job Operations Discovery authorization");
        authorization_ids.insert(resource_id.to_string(), json!(authorization_id));
    }

    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(Arc::new(ApplyGate {
            started: Notify::new(),
            release: Notify::new(),
        })),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: true,
        rollback_fails: true,
    });
    let operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        bridge.clone(),
    );
    let created_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"WorkPlan managed interface change",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":resource_ids,
            "authorization_ids":authorization_ids,
            "desired_state":{"interface":"eth0","mtu":9000}
        })),
    )
    .await;
    assert_eq!(created_plan.status(), StatusCode::CREATED);
    let created_plan = json_body(created_plan).await;
    let operation_plan_id = Uuid::parse_str(created_plan["id"].as_str().unwrap()).unwrap();
    let preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{operation_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(preview.status(), StatusCode::OK);
    let preview = json_body(preview).await;
    let plan_digest = preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(preview["status"], "approval_required");
    let approved = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{operation_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":plan_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::OK);

    let ownership_returned = Arc::new(AtomicUsize::new(0));
    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ApplyOperationsJobHandler {
                db: db.clone(),
                bridge: bridge.clone(),
                resource_ids: resource_ids.clone(),
                ownership_returned: ownership_returned.clone(),
                force_handoff_rollback_once: true,
                compete_first_handoff: true,
                handoff_gate: None,
            },
        )
        .expect("register test-only Job Operations handler");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let work_plan = request(
        &workplans_app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Atomic Job Operations handoff"})),
    )
    .await;
    assert_eq!(work_plan.status(), StatusCode::CREATED);
    let work_plan = json_body(work_plan).await;
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let assignment = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(assignment.status(), StatusCode::CREATED);
    let target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_ids[0],"target_role":"target"})),
    )
    .await;
    assert_eq!(target.status(), StatusCode::CREATED);
    let second_target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":3,"resource_id":resource_ids[1],"target_role":"target"})),
    )
    .await;
    assert_eq!(second_target.status(), StatusCode::CREATED);
    let task = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":4,
            "title":"Apply the approved Operations Plan",
            "task_type":"automated",
            "task_kind":"general",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":operation_plan_id,"plan_digest":plan_digest}
        })),
    )
    .await;
    assert_eq!(task.status(), StatusCode::CREATED);
    let task = json_body(task).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let planned = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":5})),
    )
    .await;
    assert_eq!(planned.status(), StatusCode::OK);
    let planned = json_body(planned).await;
    let started = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned["version"],"reason":"begin the approved automated execution"})),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    let enqueued = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    let job_id = Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap();
    let worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create Job Operations test worker");
    let worker_tick = worker
        .run_once()
        .await
        .expect("execute WorkPlan Job Operations Apply, Verify and failing Rollback");
    let persisted_job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
        .await
        .expect("read Job result after Operations phases");
    assert!(
        matches!(
            worker_tick,
            crate::jobs::WorkerTick::Processed { job_id: processed, status: "indeterminate" }
                if processed == job_id
        ),
        "unexpected Worker result {worker_tick:?} for expected Job {job_id}; persisted Job: {:?}",
        persisted_job.map(|job| (job.status, job.last_error_code, job.last_error_message))
    );
    assert_eq!(ownership_returned.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        bridge.rollback_calls.load(Ordering::SeqCst),
        1,
        "Rollback must be invoked after the Adapter reports Verify failure"
    );
    let failed_verify_runs: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='job' AND phase='verify' AND status='failed'",
            vec![owner.tenant_id.into(), operation_plan_id.into()],
        ))
        .await
        .expect("read failed Job-origin Verify Run")
        .expect("failed Verify Run count row")
        .try_get_by("count")
        .unwrap();
    assert_eq!(
        failed_verify_runs, 1,
        "the Verify failure remains an explicit Operation Run result"
    );

    let run_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status,execution_origin,job_id,job_attempt_number,job_generation,started_by_principal_id,external_started_at IS NOT NULL AS external_started FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='job' ORDER BY started_at DESC LIMIT 1",
            vec![owner.tenant_id.into(), operation_plan_id.into()],
        ))
        .await
        .expect("read Job-origin Operation Run")
        .expect("Job-origin Operation Run exists");
    assert_eq!(
        run_state.try_get_by::<String, _>("status").unwrap(),
        "indeterminate"
    );
    assert_eq!(
        run_state
            .try_get_by::<String, _>("execution_origin")
            .unwrap(),
        "job"
    );
    assert_eq!(run_state.try_get_by::<Uuid, _>("job_id").unwrap(), job_id);
    assert_eq!(
        run_state
            .try_get_by::<Uuid, _>("started_by_principal_id")
            .unwrap(),
        owner.principal_id
    );
    assert!(run_state.try_get_by::<bool, _>("external_started").unwrap());
    let job_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("read completed Job")
        .expect("Job exists");
    assert_eq!(
        job_state.try_get_by::<String, _>("status").unwrap(),
        "indeterminate"
    );
    let remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 AND owner_kind='operation' AND state='indeterminate'",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("read final Job Resource owner count")
        .expect("owner count row")
        .try_get_by("count")
        .unwrap();
    assert_eq!(
        remaining_owners,
        resource_ids.len() as i64,
        "uncertain Rollback must retain every Resource under the Indeterminate Operation Run"
    );
    let audit_events: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type IN ('operations.job_handoff_completed','operations.job_external_start_recorded','operations.job_phase_completed','operations.job_run_indeterminate')",
            vec![owner.tenant_id.into()],
        ))
        .await
        .expect("read Job Operations handoff Audit events")
        .expect("Audit count row")
        .try_get_by("count")
        .unwrap();
    assert_eq!(
        audit_events, 9,
        "Apply, Verify and Rollback must audit their handoff and external boundary; successful phases and uncertain Rollback must be audited"
    );

    let owner_context = auth::authenticate(&db, Some(&format!("Bearer {}", owner.token)))
        .await
        .expect("authenticate Operations resolution actor")
        .expect("Operations resolution actor is active");
    let unsafe_retry = crate::jobs::resolve_indeterminate_job_by(
        &db,
        &owner_context,
        job_id,
        crate::jobs::ResolveIndeterminateJob {
            actor_principal_id: owner.principal_id,
            rationale: "Attempt to classify the final Rollback as not applied despite an earlier successful Apply".into(),
            evidence: json!({"source":"integration-test-reconciliation","reviewed":true}),
            decision: crate::jobs::IndeterminateDecision::ConfirmNotApplied,
        },
    ).await;
    assert!(
        unsafe_retry.is_err(),
        "a successful Apply earlier in the same Job Attempt must prevent whole-Job ConfirmNotApplied replay"
    );
    let second_owner_context = auth::authenticate(&db, Some(&format!("Bearer {}", owner.token)))
        .await
        .expect("authenticate competing Operations resolution actor")
        .expect("competing Operations resolution actor is active");
    let (first_resolution, second_resolution) = tokio::join!(
        crate::jobs::resolve_indeterminate_job_by(
            &db,
            &owner_context,
            job_id,
            crate::jobs::ResolveIndeterminateJob {
                actor_principal_id: owner.principal_id,
                rationale: "The adapter-side reconciliation confirmed the Rollback failed without restoring the prior configuration".into(),
                evidence: json!({"source":"integration-test-reconciliation","observed_state":"rollback-failed","reviewed":true}),
                decision: crate::jobs::IndeterminateDecision::ConfirmFailed {
                    code: "rollback_reconciled_failed".into(),
                    message: "Rollback failure was confirmed by reconciliation".into(),
                },
            },
        ),
        crate::jobs::resolve_indeterminate_job_by(
            &db,
            &second_owner_context,
            job_id,
            crate::jobs::ResolveIndeterminateJob {
                actor_principal_id: owner.principal_id,
                rationale: "A competing resolution must not resolve the same Indeterminate Job twice".into(),
                evidence: json!({"source":"competing-integration-resolution","reviewed":true}),
                decision: crate::jobs::IndeterminateDecision::ConfirmFailed {
                    code: "rollback_reconciled_failed".into(),
                    message: "Rollback failure was confirmed by reconciliation".into(),
                },
            },
        ),
    );
    let successful_resolutions = [first_resolution, second_resolution]
        .into_iter()
        .filter(|result| result.is_ok())
        .count();
    assert_eq!(
        successful_resolutions, 1,
        "concurrent human resolutions must commit exactly once"
    );
    let resolved = crate::jobs::get_job(&db, owner.tenant_id, job_id)
        .await
        .expect("read Job after competing human resolution")
        .expect("resolved Job remains present");
    assert_eq!(resolved.status, "failed");
    let resolved_run = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='job' ORDER BY started_at DESC LIMIT 1",
            vec![owner.tenant_id.into(), operation_plan_id.into()],
        ))
        .await
        .expect("read human-resolved Operation Run")
        .expect("human-resolved Operation Run exists");
    assert_eq!(
        resolved_run.try_get_by::<String, _>("status").unwrap(),
        "failed"
    );
    let remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("read resolved Job Resource owner count")
        .expect("resolved owner count row")
        .try_get_by("count")
        .unwrap();
    assert_eq!(
        remaining_owners, 0,
        "human resolution must release every linked Operation owner in the Job transaction"
    );

    while crate::workplan_jobs::process_next_job_event(&db)
        .await
        .expect("project Job Operations lifecycle events")
    {}
    let task_state: Option<String> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), task_id.into()],
        ))
        .await
        .expect("read projected WorkPlan Task state")
        .map(|row| row.try_get_by("status").expect("read Task status"));
    assert_eq!(task_state.as_deref(), Some("failed"));

    // Roll back Phase 3.3-A/B/C/D and the 0024 schema step first, then let
    // Migration 0023's history guard reject the sixth rollback step.
    let guarded_down = Migrator::down(&db, Some(6)).await;
    assert!(
        guarded_down.is_err(),
        "Migration 0023 Down must refuse to remove Job-to-Run binding after Job-origin Run history exists"
    );
    let handoff_guard_after_down: bool = db
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgname='resource_execution_ownerships_job_handoff_guard' AND NOT tgisinternal) AS exists".to_owned(),
        ))
        .await
        .expect("inspect handoff guard after rejected Down")
        .expect("handoff guard result after rejected Down")
        .try_get_by("exists")
        .expect("read retained handoff guard presence");
    assert!(
        handoff_guard_after_down,
        "rejected Migration 0023 Down must preserve the handoff database guard"
    );

    db.close()
        .await
        .expect("close Job Operations handoff integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_distinct_jobs_competing_for_one_resource_are_mutually_exclusive() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect distinct-Job Resource contention integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "distinct-job-contention-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "distinct-job-contention-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','distinct-job-contention-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create shared Resource for distinct Jobs");

    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let operations_app =
        httpapi::router_with_components(db.clone(), adapters::default_registry(), None, bridge);
    let (plan_id, plan_digest) = create_approved_fake_operations_plan(
        &operations_app,
        &owner,
        &approver,
        resource_id,
        "Two distinct Jobs compete for one Resource",
    )
    .await;

    let reservation_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "d2.reserve.winner",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: vec![resource_id],
                gate: Some(reservation_gate.clone()),
            },
        )
        .expect("register first Job's controlled reservation handler");
    registry
        .register(
            "d2.reserve.contender",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: vec![resource_id],
                gate: None,
            },
        )
        .expect("register competing Job's controlled reservation handler");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());

    let first_job_id = enqueue_operation_job_for_resources_with_kind(
        &workplans_app,
        &owner,
        &[resource_id],
        plan_id,
        &plan_digest,
        "d2.reserve.winner",
        "First Job reserves and holds the Resource",
    )
    .await;
    let first_worker = crate::jobs::JobWorker::new(
        db.clone(),
        registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create first independent Job Worker");
    let reservation_started = reservation_gate.started.notified();
    let first_worker_task = tokio::spawn(async move { first_worker.run_once().await });
    tokio::time::timeout(Duration::from_secs(10), reservation_started)
        .await
        .expect("first Job must reserve the Resource before the second Job is enqueued");

    let first_job = crate::jobs::get_job(&db, owner.tenant_id, first_job_id)
        .await
        .expect("read first Job while its Handler holds the Resource")
        .expect("first Job exists");
    assert_eq!(first_job.status, "running");
    let first_attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, first_job_id, 10)
        .await
        .expect("inspect first Job Attempt while Resource is held");
    assert_eq!(first_attempts.len(), 1);
    assert!(first_attempts[0].external_started_at.is_none());

    let second_job_id = enqueue_operation_job_for_resources_with_kind(
        &workplans_app,
        &owner,
        &[resource_id],
        plan_id,
        &plan_digest,
        "d2.reserve.contender",
        "Second Job contends for the held Resource",
    )
    .await;
    assert_ne!(first_job_id, second_job_id);
    let second_worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create second independent Job Worker");
    let second_tick = tokio::time::timeout(Duration::from_secs(10), second_worker.run_once())
        .await
        .expect("second Job Worker must resolve the Resource conflict")
        .expect("run second Job Worker");
    assert!(matches!(
        second_tick,
        crate::jobs::WorkerTick::Processed {
            job_id,
            status: "failed"
        } if job_id == second_job_id
    ));

    let second_job = crate::jobs::get_job(&db, owner.tenant_id, second_job_id)
        .await
        .expect("read failed competing Job")
        .expect("second Job exists");
    assert_eq!(second_job.status, "failed");
    let second_attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, second_job_id, 10)
        .await
        .expect("inspect failed competing Job Attempt");
    assert_eq!(second_attempts.len(), 1);
    assert!(second_attempts[0].external_started_at.is_none());

    let owners: Vec<(Uuid, Uuid, String, String)> = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id,job_id,owner_kind,state FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 ORDER BY job_id",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect shared Resource ownership while first Job is paused")
        .into_iter()
        .map(|row| {
            (
                row.try_get_by("resource_id").expect("owner Resource ID"),
                row.try_get_by("job_id").expect("owner Job ID"),
                row.try_get_by("owner_kind").expect("owner kind"),
                row.try_get_by("state").expect("owner state"),
            )
        })
        .collect();
    assert_eq!(
        owners,
        vec![(resource_id, first_job_id, "job".into(), "active".into())],
        "only the first Job may own the shared Resource while the second fails"
    );
    let operation_runs: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id=ANY($2)",
            vec![owner.tenant_id.into(), vec![first_job_id, second_job_id].into()],
        ))
        .await
        .expect("inspect Operation Runs for both competing Jobs")
        .expect("Operation Run count row")
        .try_get_by("count")
        .expect("decode Operation Run count");
    assert_eq!(operation_runs, 0);

    reservation_gate.release.notify_one();
    let first_tick = tokio::time::timeout(Duration::from_secs(15), first_worker_task)
        .await
        .expect("first Job Worker must finish after the reservation gate is released")
        .expect("join first Job Worker")
        .expect("run first Job Worker");
    assert!(matches!(
        first_tick,
        crate::jobs::WorkerTick::Processed {
            job_id,
            status: "succeeded"
        } if job_id == first_job_id
    ));
    let first_job = crate::jobs::get_job(&db, owner.tenant_id, first_job_id)
        .await
        .expect("read completed first Job")
        .expect("first Job remains present");
    assert_eq!(first_job.status, "succeeded");
    let final_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource ownership after the winning Job completes")
        .expect("final Resource owner count row")
        .try_get_by("count")
        .expect("decode final Resource owner count");
    assert_eq!(final_owners, 0);

    db.close()
        .await
        .expect("close distinct-Job Resource contention integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_job_and_direct_operations_acquisition_are_mutually_exclusive() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Job-versus-direct-Operations acquisition database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "job-direct-acquisition-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "job-direct-acquisition-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_job_first = Uuid::new_v4();
    let resource_direct_first = Uuid::new_v4();
    for (name, resource_id) in [
        ("job-wins", resource_job_first),
        ("direct-operations-wins", resource_direct_first),
    ] {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![resource_id.into(), owner.tenant_id.into(), name.into()],
        ))
        .await
        .expect("create isolated Resource for acquisition-order scenario");
    }

    // Scenario 1: a Job commits its Resource reservation and pauses before
    // completing its no-effect handler. A direct Operations Apply must observe
    // the Job owner and fail before creating a direct Run or invoking Adapter.
    let job_first_bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let job_first_operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        job_first_bridge.clone(),
    );
    let (job_first_plan_id, job_first_digest) = create_approved_fake_operations_plan(
        &job_first_operations_app,
        &owner,
        &approver,
        resource_job_first,
        "Job wins the shared Resource acquisition",
    )
    .await;
    let handoff_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let mut job_first_registry = crate::jobs::JobRegistry::new();
    job_first_registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: vec![resource_job_first],
                gate: Some(handoff_gate.clone()),
            },
        )
        .expect("register controlled Job Resource reservation handler");
    let job_first_workplans_app =
        workplans_httpapi::router_with_registry(db.clone(), job_first_registry.clone());
    let job_first_job_id = enqueue_operation_job(
        &job_first_workplans_app,
        &owner,
        resource_job_first,
        job_first_plan_id,
        &job_first_digest,
        "Job wins before direct Operations acquisition",
    )
    .await;
    let job_first_worker = crate::jobs::JobWorker::new(
        db.clone(),
        job_first_registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create Job-first contention Worker");
    let handoff_started = handoff_gate.started.notified();
    let job_first_worker_task = tokio::spawn(async move { job_first_worker.run_once().await });
    tokio::time::timeout(Duration::from_secs(10), handoff_started)
        .await
        .expect("Job must reserve its Resource before the direct acquisition attempt");

    let rejected_direct = request(
        &job_first_operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{job_first_plan_id}/apply"),
        Some(&owner.token),
        Some(json!({"plan_digest":job_first_digest})),
    )
    .await;
    assert_eq!(
        rejected_direct.status(),
        StatusCode::CONFLICT,
        "direct Operations must not acquire a Job-owned Resource"
    );
    assert_eq!(
        job_first_bridge.apply_calls.load(Ordering::SeqCst),
        0,
        "the rejected direct Apply must not cross the Adapter boundary"
    );
    let direct_runs_while_job_owns: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='direct'",
            vec![owner.tenant_id.into(), job_first_plan_id.into()],
        ))
        .await
        .expect("inspect direct Runs while the Job owns the Resource")
        .expect("direct Run count row")
        .try_get_by("count")
        .expect("decode direct Run count");
    assert_eq!(direct_runs_while_job_owns, 0);

    handoff_gate.release.notify_one();
    let job_first_result = tokio::time::timeout(Duration::from_secs(15), job_first_worker_task)
        .await
        .expect("Job-first Worker must finish after handoff is released")
        .expect("join Job-first Worker")
        .expect("run Job-first Worker");
    assert!(
        matches!(
            &job_first_result,
            crate::jobs::WorkerTick::Processed {
                job_id: processed,
                status: "succeeded"
            } if *processed == job_first_job_id
        ),
        "Job-first acquisition result: {job_first_result:?}"
    );
    assert_eq!(job_first_bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(job_first_bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(job_first_bridge.rollback_calls.load(Ordering::SeqCst), 0);

    // Scenario 2: direct Operations acquires the Resource and pauses inside
    // the fake Adapter Apply. A WorkPlan Job attempting the same reservation
    // must fail before an external marker or Job-origin Operation Run exists.
    let direct_first_apply_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let direct_first_bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(direct_first_apply_gate.clone()),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let direct_first_operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        direct_first_bridge.clone(),
    );
    let (direct_first_plan_id, direct_first_digest) = create_approved_fake_operations_plan(
        &direct_first_operations_app,
        &owner,
        &approver,
        resource_direct_first,
        "Direct Operations wins the shared Resource acquisition",
    )
    .await;
    let mut direct_first_registry = crate::jobs::JobRegistry::new();
    direct_first_registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: vec![resource_direct_first],
                gate: None,
            },
        )
        .expect("register Resource reservation handler for direct-first contention");
    let direct_first_workplans_app =
        workplans_httpapi::router_with_registry(db.clone(), direct_first_registry.clone());
    let direct_first_job_id = enqueue_operation_job(
        &direct_first_workplans_app,
        &owner,
        resource_direct_first,
        direct_first_plan_id,
        &direct_first_digest,
        "Job attempts acquisition while direct Operations owns Resource",
    )
    .await;

    let adapter_apply_started = direct_first_apply_gate.started.notified();
    let direct_apply_task = tokio::spawn(async move {
        request(
            &direct_first_operations_app,
            Method::POST,
            &format!("/api/v1/operations/plans/{direct_first_plan_id}/apply"),
            Some(&owner.token),
            Some(json!({"plan_digest":direct_first_digest})),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), adapter_apply_started)
        .await
        .expect("direct Apply must own the Resource before entering the gated Adapter");

    let direct_first_worker = crate::jobs::JobWorker::new(
        db.clone(),
        direct_first_registry,
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create direct-first contention Worker");
    let job_rejected = direct_first_worker
        .run_once()
        .await
        .expect("Job Worker observes the active direct Operations owner");
    assert!(matches!(
        job_rejected,
        crate::jobs::WorkerTick::Processed {
            job_id: processed,
            status: "failed"
        } if processed == direct_first_job_id
    ));
    assert_eq!(
        direct_first_bridge.apply_calls.load(Ordering::SeqCst),
        1,
        "the losing Job must not invoke Adapter Apply"
    );
    let attempt = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status,external_started_at FROM job_attempts WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1",
            vec![owner.tenant_id.into(), direct_first_job_id.into()],
        ))
        .await
        .expect("inspect Job Attempt rejected by direct Operations ownership")
        .expect("direct-first Job Attempt exists");
    assert_eq!(attempt.try_get_by::<String, _>("status").unwrap(), "failed");
    assert!(
        attempt
            .try_get_by::<Option<chrono::DateTime<Utc>>, _>("external_started_at")
            .unwrap()
            .is_none(),
        "the losing Job must fail before its external-effect marker"
    );
    let direct_owner = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT owner_kind,operation_run_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_direct_first.into()],
        ))
        .await
        .expect("inspect direct Operation owner while Adapter Apply is paused")
        .expect("direct Operation owner remains present");
    assert_eq!(
        direct_owner.try_get_by::<String, _>("owner_kind").unwrap(),
        "operation"
    );
    assert!(
        direct_owner
            .try_get_by::<Option<Uuid>, _>("operation_run_id")
            .unwrap()
            .is_some()
    );
    let job_runs: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='job'",
            vec![owner.tenant_id.into(), direct_first_plan_id.into()],
        ))
        .await
        .expect("inspect Job-origin Runs after rejected reservation")
        .expect("Job-origin Run count row")
        .try_get_by("count")
        .expect("decode Job-origin Run count");
    assert_eq!(job_runs, 0);

    direct_first_apply_gate.release.notify_one();
    let direct_response = tokio::time::timeout(Duration::from_secs(15), direct_apply_task)
        .await
        .expect("direct Operations Apply must finish after Adapter gate release")
        .expect("join direct Operations Apply request");
    assert_eq!(direct_response.status(), StatusCode::OK);
    let direct_response = json_body(direct_response).await;
    assert_eq!(direct_response["run"]["status"], "succeeded");
    assert_eq!(direct_first_bridge.apply_calls.load(Ordering::SeqCst), 1);
    let remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id IN ($2,$3)",
            vec![
                owner.tenant_id.into(),
                resource_job_first.into(),
                resource_direct_first.into(),
            ],
        ))
        .await
        .expect("inspect final Resource ownership after both acquisition orders")
        .expect("final Resource owner count row")
        .try_get_by("count")
        .expect("decode final Resource owner count");
    assert_eq!(remaining_owners, 0);

    db.close()
        .await
        .expect("close Job-versus-direct-Operations acquisition database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_multi_resource_job_reservation_conflicts_atomically_with_direct_operations() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect multi-Resource acquisition integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "multi-resource-acquisition-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "multi-resource-acquisition-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let mut overlap_resources = vec![Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    overlap_resources.sort_unstable();
    let job_first_resources = overlap_resources[..2].to_vec(); // Job A: Resource 1, 2.
    let direct_first_resources = overlap_resources[1..].to_vec(); // Job B: Resource 2, 3.
    let direct_plan_resources = vec![overlap_resources[0], overlap_resources[2]]; // Operations: 1, 3.
    for (name, resource_id) in overlap_resources
        .iter()
        .enumerate()
        .map(|(index, id)| (["resource-1", "resource-2", "resource-3"][index], *id))
    {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![resource_id.into(), owner.tenant_id.into(), name.into()],
        ))
        .await
        .expect("create isolated Resource for multi-Resource acquisition scenario");
    }

    // Job-first: one WorkPlan Job reserves its complete two-Resource target
    // set. Direct Operations targets that same set and must reject before a
    // Run is created or the Adapter is entered.
    let job_first_bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let job_first_operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        job_first_bridge.clone(),
    );
    let (job_first_plan_id, job_first_digest) = create_approved_fake_operations_plan_for_resources(
        &job_first_operations_app,
        &owner,
        &approver,
        &direct_plan_resources,
        "Direct Apply overlaps Job A and Job B on different Resources",
    )
    .await;
    let job_first_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let mut job_first_registry = crate::jobs::JobRegistry::new();
    job_first_registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: job_first_resources.clone(),
                gate: Some(job_first_gate.clone()),
            },
        )
        .expect("register multi-Resource reservation handler");
    job_first_registry
        .register(
            "d2.reserve.overlap.contender",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: direct_first_resources.clone(),
                gate: None,
            },
        )
        .expect("register overlapping Job B reservation handler");
    let job_first_workplans_app =
        workplans_httpapi::router_with_registry(db.clone(), job_first_registry.clone());
    let job_first_id = enqueue_operation_job_for_resources(
        &job_first_workplans_app,
        &owner,
        &job_first_resources,
        job_first_plan_id,
        &job_first_digest,
        "Reserve two Resources before direct Operations Apply",
    )
    .await;
    let job_first_worker = crate::jobs::JobWorker::new(
        db.clone(),
        job_first_registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create multi-Resource Job-first Worker");
    let reservation_started = job_first_gate.started.notified();
    let job_first_worker_task = tokio::spawn(async move { job_first_worker.run_once().await });
    tokio::time::timeout(Duration::from_secs(10), reservation_started)
        .await
        .expect("Job must reserve both Resources before direct Apply");

    // While Job A owns Resources 1 and 2, Job B (2 and 3) must fail without
    // retaining Resource 3. The direct Operation (1 and 3) must also fail;
    // all three differently shaped sets now contend in one campaign.
    let overlap_job_b_id = enqueue_operation_job_for_resources_with_kind(
        &job_first_workplans_app,
        &owner,
        &direct_first_resources,
        job_first_plan_id,
        &job_first_digest,
        "d2.reserve.overlap.contender",
        "Job B reserves Resources 2 and 3 while Job A owns Resources 1 and 2",
    )
    .await;
    let overlap_job_b_worker = crate::jobs::JobWorker::new(
        db.clone(),
        job_first_registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create overlapping Job B Worker");
    let overlap_job_b_tick =
        tokio::time::timeout(Duration::from_secs(10), overlap_job_b_worker.run_once())
            .await
            .expect("Job B must resolve the shared Resource conflict")
            .expect("run overlapping Job B Worker");
    assert!(matches!(
        overlap_job_b_tick,
        crate::jobs::WorkerTick::Processed {
            job_id,
            status: "failed"
        } if job_id == overlap_job_b_id
    ));
    let job_b_partial_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), overlap_job_b_id.into()],
        ))
        .await
        .expect("inspect Job B after overlapping reservation rollback")
        .expect("Job B owner count row")
        .try_get_by("count")
        .expect("decode Job B owner count");
    assert_eq!(job_b_partial_owners, 0);
    let resource_three_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), overlap_resources[2].into()],
        ))
        .await
        .expect("inspect Resource 3 while Job A holds Resources 1 and 2")
        .expect("Resource 3 owner count row")
        .try_get_by("count")
        .expect("decode Resource 3 owner count");
    assert_eq!(resource_three_owners, 0);

    let reserved_ids: Vec<Uuid> = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 AND owner_kind='job' AND state='active' ORDER BY resource_id",
            vec![owner.tenant_id.into(), job_first_id.into()],
        ))
        .await
        .expect("inspect complete two-Resource Job owner set")
        .into_iter()
        .map(|row| row.try_get_by("resource_id").expect("read reserved Resource ID"))
        .collect();
    assert_eq!(reserved_ids, job_first_resources);

    let rejected_direct = request(
        &job_first_operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{job_first_plan_id}/apply"),
        Some(&owner.token),
        Some(json!({"plan_digest":job_first_digest})),
    )
    .await;
    assert_eq!(rejected_direct.status(), StatusCode::CONFLICT);
    assert_eq!(job_first_bridge.apply_calls.load(Ordering::SeqCst), 0);
    let direct_runs_while_job_owns: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='direct'",
            vec![owner.tenant_id.into(), job_first_plan_id.into()],
        ))
        .await
        .expect("inspect direct Runs while both Resources are Job-owned")
        .expect("direct Run count row")
        .try_get_by("count")
        .expect("decode direct Run count");
    assert_eq!(direct_runs_while_job_owns, 0);

    job_first_gate.release.notify_one();
    let job_first_result = tokio::time::timeout(Duration::from_secs(15), job_first_worker_task)
        .await
        .expect("multi-Resource Job finishes after reservation gate release")
        .expect("join multi-Resource Job-first Worker")
        .expect("run multi-Resource Job-first Worker");
    assert!(matches!(
        job_first_result,
        crate::jobs::WorkerTick::Processed {
            job_id,
            status: "succeeded"
        } if job_id == job_first_id
    ));
    let remaining_job_first_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=ANY($2)",
            vec![owner.tenant_id.into(), job_first_resources.clone().into()],
        ))
        .await
        .expect("inspect Job-first Resource release")
        .expect("Job-first owner count row")
        .try_get_by("count")
        .expect("decode Job-first owner count");
    assert_eq!(remaining_job_first_owners, 0);

    // Direct-first partial overlap: direct Operations owns only the larger
    // Resource. The Job must first tentatively reserve the smaller Resource,
    // then fail on the occupied second Resource; its transaction must roll
    // back the earlier insert so no partial Job owner remains.
    let direct_first_bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(Arc::new(ApplyGate {
            started: Notify::new(),
            release: Notify::new(),
        })),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let direct_first_operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        direct_first_bridge.clone(),
    );
    let (direct_first_plan_id, direct_first_digest) =
        create_approved_fake_operations_plan_for_resources(
            &direct_first_operations_app,
            &owner,
            &approver,
            &direct_plan_resources,
            "Direct Apply owns Resources 1 and 3 while Job B targets 2 and 3",
        )
        .await;
    let mut direct_first_registry = crate::jobs::JobRegistry::new();
    direct_first_registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: direct_first_resources.clone(),
                gate: None,
            },
        )
        .expect("register partial-overlap Job reservation handler");
    let direct_first_workplans_app =
        workplans_httpapi::router_with_registry(db.clone(), direct_first_registry.clone());
    let direct_first_job_id = enqueue_operation_job_for_resources(
        &direct_first_workplans_app,
        &owner,
        &direct_first_resources,
        direct_first_plan_id,
        &direct_first_digest,
        "Reserve two Resources while direct Operations owns one",
    )
    .await;
    let apply_gate = direct_first_bridge
        .apply_gate
        .as_ref()
        .expect("direct-first Adapter gate exists")
        .clone();
    let adapter_apply_started = apply_gate.started.notified();
    let direct_apply_task = {
        let app = direct_first_operations_app.clone();
        let token = owner.token.clone();
        tokio::spawn(async move {
            request(
                &app,
                Method::POST,
                &format!("/api/v1/operations/plans/{direct_first_plan_id}/apply"),
                Some(&token),
                Some(json!({"plan_digest":direct_first_digest})),
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(10), adapter_apply_started)
        .await
        .expect("direct Apply must own the overlapping Resource before Job acquisition");

    let direct_first_worker = crate::jobs::JobWorker::new(
        db.clone(),
        direct_first_registry,
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create partial-overlap Job Worker");
    let rejected_job = direct_first_worker
        .run_once()
        .await
        .expect("multi-Resource Job must observe the direct owner");
    assert!(matches!(
        rejected_job,
        crate::jobs::WorkerTick::Processed {
            job_id,
            status: "failed"
        } if job_id == direct_first_job_id
    ));
    let attempt = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status,external_started_at FROM job_attempts WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1",
            vec![owner.tenant_id.into(), direct_first_job_id.into()],
        ))
        .await
        .expect("inspect failed partial-overlap Job Attempt")
        .expect("partial-overlap Job Attempt exists");
    assert_eq!(attempt.try_get_by::<String, _>("status").unwrap(), "failed");
    assert!(
        attempt
            .try_get_by::<Option<chrono::DateTime<Utc>>, _>("external_started_at")
            .unwrap()
            .is_none()
    );

    let remaining_job_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=ANY($2) AND owner_kind='job' AND job_id=$3",
            vec![
                owner.tenant_id.into(),
                direct_first_resources.clone().into(),
                direct_first_job_id.into(),
            ],
        ))
        .await
        .expect("inspect rolled-back partial Job reservation")
        .expect("remaining Job owner count row")
        .try_get_by("count")
        .expect("decode remaining Job owner count");
    assert_eq!(
        remaining_job_owners, 0,
        "the earlier sorted Resource reservation must roll back when a later target is already owned"
    );
    let direct_owners: Vec<Uuid> = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_plan_id=$2 AND owner_kind='operation' AND state='active' ORDER BY resource_id",
            vec![owner.tenant_id.into(), direct_first_plan_id.into()],
        ))
        .await
        .expect("inspect active direct owner set during partial-overlap race")
        .into_iter()
        .map(|row| row.try_get_by("resource_id").expect("read direct owner Resource ID"))
        .collect();
    assert_eq!(direct_owners, direct_plan_resources);
    assert_eq!(direct_first_bridge.apply_calls.load(Ordering::SeqCst), 1);

    apply_gate.release.notify_one();
    let direct_response = tokio::time::timeout(Duration::from_secs(20), direct_apply_task)
        .await
        .expect("direct Apply completes after releasing its Adapter gate")
        .expect("join direct-first multi-Resource Apply task");
    assert_eq!(direct_response.status(), StatusCode::OK);
    let direct_response = json_body(direct_response).await;
    assert_eq!(direct_response["run"]["status"], "succeeded");
    assert_eq!(direct_first_bridge.apply_calls.load(Ordering::SeqCst), 1);
    let final_direct_owner_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=ANY($2)",
            vec![owner.tenant_id.into(), overlap_resources.clone().into()],
        ))
        .await
        .expect("inspect final direct-first multi-Resource owner count")
        .expect("final owner count row")
        .try_get_by("count")
        .expect("decode final owner count");
    assert_eq!(final_direct_owner_count, 0);

    // A WorkPlan in another Tenant must not be able to reserve a foreign
    // Resource by supplying its ID in a test-only Handler. The Job's actual
    // tenant-local target set is checked before any owner row is written.
    let other_tenant = create_identity(&db, None, "overlap-cross-tenant-owner").await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            other_tenant.tenant_id,
            CreatePolicyRule {
                principal_id: other_tenant.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant cross-Tenant {action}: {error}"));
    }
    let local_resource = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','cross-tenant-local-resource')",
        vec![local_resource.into(), other_tenant.tenant_id.into()],
    ))
    .await
    .expect("create local Resource for cross-Tenant WorkPlan");
    let mut cross_tenant_registry = crate::jobs::JobRegistry::new();
    cross_tenant_registry
        .register(
            "d2.cross.tenant",
            crate::jobs::JobRetrySafety::NonReplayable,
            ReserveResourcesJobHandler {
                resource_ids: vec![overlap_resources[0]],
                gate: None,
            },
        )
        .expect("register test-only cross-Tenant Resource reservation handler");
    let cross_tenant_app =
        workplans_httpapi::router_with_registry(db.clone(), cross_tenant_registry.clone());
    let cross_tenant_job_id = enqueue_operation_job_for_resources_with_kind(
        &cross_tenant_app,
        &other_tenant,
        &[local_resource],
        Uuid::new_v4(),
        "test-only-cross-tenant-payload",
        "d2.cross.tenant",
        "Reject cross-Tenant Resource acquisition",
    )
    .await;
    let cross_tenant_worker = crate::jobs::JobWorker::new(
        db.clone(),
        cross_tenant_registry,
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create cross-Tenant Resource reservation Worker");
    let cross_tenant_tick = cross_tenant_worker
        .run_once()
        .await
        .expect("reject cross-Tenant Resource acquisition");
    assert!(matches!(
        cross_tenant_tick,
        crate::jobs::WorkerTick::Processed {
            job_id,
            status: "failed"
        } if job_id == cross_tenant_job_id
    ));
    let foreign_owner_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE (tenant_id=$1 AND resource_id=$2) OR (tenant_id=$3 AND resource_id=$2)",
            vec![other_tenant.tenant_id.into(), overlap_resources[0].into(), owner.tenant_id.into()],
        ))
        .await
        .expect("inspect foreign Resource ownership after rejected cross-Tenant reservation")
        .expect("cross-Tenant owner count row")
        .try_get_by("count")
        .expect("decode cross-Tenant owner count");
    assert_eq!(foreign_owner_count, 0);

    db.close()
        .await
        .expect("close multi-Resource acquisition integration database");
}

/// Exercise the real production Job handler in two simultaneously running
/// Core processes against direct Operations execution. The Job uses only the
/// read-only state-collection handler with a deliberately absent Adapter ID;
/// no device command can be dispatched by either scenario.
#[tokio::test]
#[ignore = "requires two real Marron Core processes sharing the disposable PostgreSQL database"]
async fn phase3_d2_full_core_job_vs_direct_operations_acquisition_are_mutually_exclusive() {
    use std::time::Instant;

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core-process test database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(20)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect shared full-Core acquisition PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared Core-process schema is current");

    let owner = create_identity(&db, None, "full-core-direct-acquisition-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "full-core-direct-acquisition-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let job_first_resource = Uuid::new_v4();
    let job_first_unshared_resource = Uuid::new_v4();
    let direct_first_resource = Uuid::new_v4();
    let direct_first_unshared_resource = Uuid::new_v4();
    let mut job_first_plan_resources = vec![job_first_resource, job_first_unshared_resource];
    let mut direct_first_plan_resources =
        vec![direct_first_resource, direct_first_unshared_resource];
    job_first_plan_resources.sort_unstable();
    direct_first_plan_resources.sort_unstable();
    for (name, resource_id) in [
        ("full-core-job-first", job_first_resource),
        ("full-core-job-first-unshared", job_first_unshared_resource),
        ("full-core-direct-first", direct_first_resource),
        (
            "full-core-direct-first-unshared",
            direct_first_unshared_resource,
        ),
    ] {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![resource_id.into(), owner.tenant_id.into(), name.into()],
        ))
        .await
        .expect("create isolated full-Core acquisition Resource");
    }

    // First order: both production Core Worker loops are live. Their real
    // read-only handler takes the Job ownership and then fails closed because
    // the explicitly selected Adapter ID is not registered. The committed
    // external marker therefore retains an Indeterminate owner. Direct Apply
    // must reject that owner before Adapter capabilities or dispatch.
    let job_first_bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let job_first_operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        job_first_bridge.clone(),
    );
    let (job_first_plan_id, job_first_digest) = create_approved_fake_operations_plan_for_resources(
        &job_first_operations_app,
        &owner,
        &approver,
        &job_first_plan_resources,
        "Full Core Job owner blocks a two-Resource Operations Plan",
    )
    .await;
    let (job_first_workplans_app, job_first_task_id, job_first_task_version) =
        prepare_full_core_state_collect_job(
            &db,
            &owner,
            job_first_resource,
            "Full Core Job acquires before direct Operations",
        )
        .await;
    let job_first_job_id = enqueue_full_core_state_collect_job(
        &job_first_workplans_app,
        &owner,
        job_first_task_id,
        job_first_task_version,
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(30);
    let job_first_completed = loop {
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_first_job_id)
            .await
            .expect("read Job while the real Core workers race")
            .expect("Job exists");
        if matches!(
            job.status.as_str(),
            "failed" | "succeeded" | "indeterminate"
        ) {
            break job;
        }
        assert!(
            Instant::now() < deadline,
            "the full Core Job Workers did not process the first ownership case; latest state {}",
            job.status
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        job_first_completed.status, "indeterminate",
        "a read dispatched after the durable external marker but without a known result must retain the Job owner"
    );
    let job_first_attempts =
        crate::jobs::list_job_attempts(&db, owner.tenant_id, job_first_job_id, 10)
            .await
            .expect("inspect first full-Core Job Attempt");
    assert_eq!(job_first_attempts.len(), 1);
    assert!(job_first_attempts[0].external_started_at.is_some());
    let retained_job_owner: Option<serde_json::Value> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT jsonb_build_object('owner_kind',owner_kind,'state',state,'infinite',lease_expires_at='infinity'::timestamptz) AS owner FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3",
            vec![owner.tenant_id.into(), job_first_resource.into(), job_first_job_id.into()],
        ))
        .await
        .expect("inspect full-Core Indeterminate Job owner")
        .and_then(|row| row.try_get_by("owner").ok());
    assert_eq!(
        retained_job_owner,
        Some(json!({"owner_kind":"job","state":"indeterminate","infinite":true}))
    );

    let rejected_direct = request(
        &job_first_operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{job_first_plan_id}/apply"),
        Some(&owner.token),
        Some(json!({"plan_digest":job_first_digest})),
    )
    .await;
    assert_eq!(rejected_direct.status(), StatusCode::CONFLICT);
    assert_eq!(job_first_bridge.apply_calls.load(Ordering::SeqCst), 0);
    let direct_runs_while_job_owns: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='direct'",
            vec![owner.tenant_id.into(), job_first_plan_id.into()],
        ))
        .await
        .expect("inspect direct Operation Runs rejected by full-Core Job owner")
        .expect("direct Run count row")
        .try_get_by("count")
        .expect("decode direct Run count");
    assert_eq!(direct_runs_while_job_owns, 0);
    let unshared_direct_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), job_first_unshared_resource.into()],
        ))
        .await
        .expect("inspect non-overlapping Resource after rejected two-Resource Apply")
        .expect("non-overlapping owner count row")
        .try_get_by("count")
        .expect("decode non-overlapping owner count");
    assert_eq!(
        unshared_direct_owners, 0,
        "a rejected multi-Resource Apply must not retain a partial owner on its unshared Resource"
    );

    // Reverse order: direct Operations starts first and pauses in the fake
    // Adapter after its Operation ownership and external marker commit. Only
    // then enqueue the production read-only Job. Either live Core Worker may
    // claim it, but reservation must fail before the Job Attempt marker.
    let direct_first_bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(Arc::new(ApplyGate {
            started: Notify::new(),
            release: Notify::new(),
        })),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let direct_first_operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        direct_first_bridge.clone(),
    );
    let (direct_first_plan_id, direct_first_digest) =
        create_approved_fake_operations_plan_for_resources(
            &direct_first_operations_app,
            &owner,
            &approver,
            &direct_first_plan_resources,
            "Direct Operations owns two Resources before the production Job",
        )
        .await;
    let (direct_first_workplans_app, direct_first_task_id, direct_first_task_version) =
        prepare_full_core_state_collect_job(
            &db,
            &owner,
            direct_first_resource,
            "Full Core Job attempts after direct Operations acquisition",
        )
        .await;

    let apply_gate = direct_first_bridge
        .apply_gate
        .as_ref()
        .expect("direct-first full-Core case has an Apply gate")
        .clone();
    let adapter_apply_started = apply_gate.started.notified();
    let direct_apply_task = {
        let app = direct_first_operations_app.clone();
        let token = owner.token.clone();
        tokio::spawn(async move {
            request(
                &app,
                Method::POST,
                &format!("/api/v1/operations/plans/{direct_first_plan_id}/apply"),
                Some(&token),
                Some(json!({"plan_digest":direct_first_digest})),
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(15), adapter_apply_started)
        .await
        .expect("direct Operations must hold the Resource before the full-Core Job is enqueued");

    let direct_first_job_id = enqueue_full_core_state_collect_job(
        &direct_first_workplans_app,
        &owner,
        direct_first_task_id,
        direct_first_task_version,
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let direct_first_job = loop {
        let job = crate::jobs::get_job(&db, owner.tenant_id, direct_first_job_id)
            .await
            .expect("read direct-first Job while real Core workers process it")
            .expect("direct-first Job exists");
        if matches!(
            job.status.as_str(),
            "failed" | "succeeded" | "indeterminate"
        ) {
            break job;
        }
        assert!(
            Instant::now() < deadline,
            "full Core workers did not process the direct-first Job; latest state {}",
            job.status
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        direct_first_job.status, "failed",
        "the Job must fail safely before reserving a Resource owned by direct Operations"
    );
    let direct_first_attempts =
        crate::jobs::list_job_attempts(&db, owner.tenant_id, direct_first_job_id, 10)
            .await
            .expect("inspect direct-first full-Core Job Attempt");
    assert_eq!(direct_first_attempts.len(), 1);
    assert!(direct_first_attempts[0].external_started_at.is_none());
    let direct_first_run_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='job'",
            vec![owner.tenant_id.into(), direct_first_plan_id.into()],
        ))
        .await
        .expect("inspect Job-origin Runs after Resource reservation rejection")
        .expect("Job Run count row")
        .try_get_by("count")
        .expect("decode Job Run count");
    assert_eq!(direct_first_run_count, 0);
    let losing_job_owner_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='job' AND job_id=$3",
            vec![
                owner.tenant_id.into(),
                direct_first_resource.into(),
                direct_first_job_id.into(),
            ],
        ))
        .await
        .expect("inspect losing production Job owner after multi-Resource Operation conflict")
        .expect("losing Job owner count row")
        .try_get_by("count")
        .expect("decode losing Job owner count");
    assert_eq!(
        losing_job_owner_count, 0,
        "the rejected production Job must not leave a partial Resource owner"
    );
    let direct_owners: Vec<(Uuid, String, Uuid)> = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id,owner_kind,operation_run_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=ANY($2) AND operation_plan_id=$3 AND state='active' ORDER BY resource_id",
            vec![
                owner.tenant_id.into(),
                direct_first_plan_resources.clone().into(),
                direct_first_plan_id.into(),
            ],
        ))
        .await
        .expect("inspect the complete two-Resource Operation owner set while the fake Adapter is paused")
        .into_iter()
        .map(|row| {
            (
                row.try_get_by("resource_id").expect("direct owner Resource ID"),
                row.try_get_by("owner_kind").expect("direct owner kind"),
                row.try_get_by("operation_run_id").expect("direct owner Run ID"),
            )
        })
        .collect();
    assert_eq!(
        direct_owners.iter().map(|row| row.0).collect::<Vec<_>>(),
        direct_first_plan_resources,
        "direct Operations must retain the complete two-Resource owner set while Apply is paused"
    );
    assert!(direct_owners.iter().all(|row| row.1 == "operation"));
    assert_eq!(
        direct_owners
            .iter()
            .map(|row| row.2)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        1,
        "both Resource owners must belong to the same Operation Run"
    );

    apply_gate.release.notify_one();
    let direct_response = tokio::time::timeout(Duration::from_secs(20), direct_apply_task)
        .await
        .expect("direct Apply completes after releasing the fake Adapter gate")
        .expect("join direct Operations HTTP task");
    assert_eq!(direct_response.status(), StatusCode::OK);
    let direct_response = json_body(direct_response).await;
    assert_eq!(direct_response["run"]["status"], "succeeded");
    assert_eq!(direct_first_bridge.apply_calls.load(Ordering::SeqCst), 1);
    let final_direct_owner_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=ANY($2)",
            vec![owner.tenant_id.into(), direct_first_plan_resources.into()],
        ))
        .await
        .expect("inspect direct-first Resource ownership after Apply completes")
        .expect("final direct owner count row")
        .try_get_by("count")
        .expect("decode final direct owner count");
    assert_eq!(final_direct_owner_count, 0);

    db.close()
        .await
        .expect("close full-Core Job-versus-direct-Operations acquisition database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_job_preview_refresh_racing_handoff_cannot_replace_executed_plan() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Preview refresh and Job handoff race integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "preview-handoff-owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "preview-handoff-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','preview-handoff-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the isolated Preview refresh Resource");
    let source_id = Uuid::new_v4();
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'preview-handoff-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create test Discovery source");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!({"endpoint":"192.0.2.91"}).into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create test Discovery authorization");

    let preview_pause_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let preview_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: Some((preview_pause_armed.clone(), preview_gate.clone())),
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        bridge.clone(),
    );
    let created_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Preview refresh concurrent with Job handoff",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9100}
        })),
    )
    .await;
    assert_eq!(created_plan.status(), StatusCode::CREATED);
    let created_plan = json_body(created_plan).await;
    let plan_id = Uuid::parse_str(created_plan["id"].as_str().unwrap()).unwrap();
    let preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(preview.status(), StatusCode::OK);
    let preview = json_body(preview).await;
    let plan_digest = preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(preview["status"], "approval_required");
    let approval = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":plan_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(approval.status(), StatusCode::OK);

    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ApplyOnlyOperationsJobHandler {
                db: db.clone(),
                bridge: bridge.clone(),
                resource_ids: vec![resource_id],
            },
        )
        .expect("register test-only Job Operations handler");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let job_id = enqueue_operation_job(
        &workplans_app,
        &owner,
        resource_id,
        plan_id,
        &plan_digest,
        "Preview refresh competing with Job handoff",
    )
    .await;

    let before_refresh = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT plan_digest,expires_at FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), plan_id.into()],
        ))
        .await
        .expect("read the approved Plan before concurrent Preview refresh")
        .expect("approved Operation Plan exists");
    let original_expiry: chrono::DateTime<Utc> = before_refresh
        .try_get_by("expires_at")
        .expect("read original Preview expiry");
    assert_eq!(
        before_refresh
            .try_get_by::<String, _>("plan_digest")
            .expect("read original Plan digest"),
        plan_digest
    );

    // Pause the refresh after it has read the approved Plan and entered the
    // Adapter precondition path, but before it reaches the Plan update lock.
    // The Job can then acquire the Plan lock, complete Apply, and make
    // the old Preview update ineligible before the refresh resumes.
    preview_pause_armed.store(true, Ordering::SeqCst);
    let preview_started = preview_gate.started.notified();
    let refresh_app = operations_app.clone();
    let refresh_token = owner.token.clone();
    let refresh_uri = format!("/api/v1/operations/plans/{plan_id}/preview");
    let refresh = tokio::spawn(async move {
        request(
            &refresh_app,
            Method::POST,
            &refresh_uri,
            Some(&refresh_token),
            None,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), preview_started)
        .await
        .expect("Preview refresh reaches the controlled Adapter precondition pause");

    let worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create Job Operations handoff race worker");
    let worker_tick = worker
        .run_once()
        .await
        .expect("complete the approved Job while Preview refresh is paused");
    let job_diagnostics = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT jsonb_build_object('job_status',job.status,'job_error_code',job.last_error_code,'job_error_message',job.last_error_message,'attempt_status',attempt.status,'attempt_error_code',attempt.error_code,'attempt_error_message',attempt.error_message) AS state \
             FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id \
               AND attempt.attempt_number=(SELECT max(latest.attempt_number) FROM job_attempts latest WHERE latest.tenant_id=job.tenant_id AND latest.job_id=job.id) \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Job and Attempt state after execution");
    let job_diagnostics: Value = job_diagnostics
        .expect("Job and Attempt row exists")
        .try_get_by("state")
        .expect("decode Job and Attempt diagnostic state");
    let run_diagnostics: Value = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT COALESCE(jsonb_agg(jsonb_build_object('phase',phase,'status',status,'external_started',external_started_at IS NOT NULL,'error',error) ORDER BY started_at,id),'[]'::jsonb) AS states FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2",
            vec![owner.tenant_id.into(), plan_id.into()],
        ))
        .await
        .expect("inspect Operation Run state after execution")
        .first()
        .expect("Operation Run diagnostic row exists")
        .try_get_by("states")
        .expect("decode Operation Run diagnostic state");
    assert!(
        matches!(
            worker_tick,
            crate::jobs::WorkerTick::LeaseLost { job_id: processed } if processed == job_id
        ),
        "the completed Apply must remain fenced pending external-effect resolution: {worker_tick:?}; Job/Attempt={job_diagnostics:?}; Runs={run_diagnostics:?}"
    );
    assert_eq!(job_diagnostics["job_status"], "running");
    assert_eq!(job_diagnostics["attempt_status"], "running");
    assert_eq!(run_diagnostics[0]["phase"], "apply");
    assert_eq!(run_diagnostics[0]["status"], "succeeded");
    assert_eq!(run_diagnostics[0]["external_started"], true);
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);

    preview_gate.release.notify_one();
    let refresh_response = refresh
        .await
        .expect("await the resumed concurrent Preview refresh");
    assert_eq!(
        refresh_response.status(),
        StatusCode::CONFLICT,
        "a Preview that started before handoff must not overwrite an executed Plan"
    );

    let after_refresh = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT plan_digest,expires_at,status FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), plan_id.into()],
        ))
        .await
        .expect("read the Plan after the stale Preview refresh is rejected")
        .expect("Operation Plan remains present after execution");
    assert_eq!(
        after_refresh
            .try_get_by::<String, _>("plan_digest")
            .expect("read retained Plan digest"),
        plan_digest,
        "the stale Preview must not replace the digest approved for execution"
    );
    let final_expiry: chrono::DateTime<Utc> = after_refresh
        .try_get_by("expires_at")
        .expect("read retained Preview expiry");
    assert_eq!(
        final_expiry, original_expiry,
        "the rejected Preview must not extend or replace the original Preview expiry"
    );
    let final_status: String = after_refresh
        .try_get_by("status")
        .expect("read final Operation Plan status");
    assert_eq!(
        final_status, "applied",
        "the completed Apply state must survive the rejected Preview refresh"
    );

    let retained_job_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='job' AND job_id=$3 AND state='active'",
            vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect retained Job Resource ownership after Apply")
        .expect("retained Job owner count row")
        .try_get_by("count")
        .expect("decode retained Job owner count");
    assert_eq!(
        retained_job_owners, 1,
        "the Resource owner must remain with the Job while its external effect is unresolved"
    );

    let boundary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job' AND run.phase='apply'",
            vec![owner.tenant_id.into(), plan_id.into()],
        ))
        .await
        .expect("inspect successful Job execution markers after the Preview race")
        .expect("Job Apply phase Run exists");
    assert_eq!(
        boundary.try_get_by::<String, _>("run_status").unwrap(),
        "succeeded"
    );
    assert!(boundary.try_get_by::<bool, _>("run_external").unwrap());
    assert_eq!(
        boundary.try_get_by::<String, _>("attempt_status").unwrap(),
        "running"
    );
    assert!(boundary.try_get_by::<bool, _>("attempt_external").unwrap());
    assert_eq!(
        boundary.try_get_by::<String, _>("job_status").unwrap(),
        "running"
    );

    db.close()
        .await
        .expect("close Preview refresh and Job handoff race database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_preview_revalidates_discovery_authorization_after_resource_lock_wait() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Discovery Authorization Preview race database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "preview-authorization-race-owner").await;
    grant_operations_actions(&db, &owner).await;
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','preview-authorization-race-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create Preview race Resource");
    let source_id = Uuid::new_v4();
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'preview-authorization-race-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Preview race Discovery source");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!({"endpoint":"192.0.2.111"}).into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create enabled Discovery Authorization");

    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });

    for (case, retarget) in [("retarget", true), ("configuration_permission", false)] {
        let plan = operations::create_plan(
            &db,
            owner.tenant_id,
            owner.principal_id,
            CreatePlan {
                title: format!("Preview Authorization race: {case}"),
                operation: "configure-interface".into(),
                adapter_id: "fake-operations".into(),
                resource_ids: vec![resource_id],
                authorization_ids: [(resource_id, authorization_id)].into(),
                desired_state: json!({"interface":"eth0","mtu":9200}),
            },
        )
        .await
        .expect("create Plan for the Discovery Authorization race");

        let blocker = db.begin().await.expect("begin Resource lock blocker");
        blocker
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
                vec![owner.tenant_id.into(), resource_id.into()],
            ))
            .await
            .expect("hold Resource row while Preview reaches its commit transaction");
        let preview_db = db.clone();
        let preview_bridge = bridge.clone();
        let preview_plan_id = plan.plan.id;
        let tenant_id = owner.tenant_id;
        let principal_id = owner.principal_id;
        let preview = tokio::spawn(async move {
            operations::preview_plan(
                &preview_db,
                preview_bridge.as_ref(),
                tenant_id,
                principal_id,
                preview_plan_id,
            )
            .await
        });
        wait_for_pg_activity_lock_wait(
            &db,
            "%",
            "SELECT id FROM resources",
            None,
            "Preview to wait for the locked Resource after Adapter planning",
        )
        .await;

        if retarget {
            blocker
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE discovery_authorizations SET target=$3 WHERE tenant_id=$1 AND id=$2",
                    vec![
                        owner.tenant_id.into(),
                        authorization_id.into(),
                        json!({"endpoint":"192.0.2.112"}).into(),
                    ],
                ))
                .await
                .expect("retarget Discovery Authorization during Preview lock wait");
        } else {
            blocker
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE discovery_authorizations SET config_change_allowed=false WHERE tenant_id=$1 AND id=$2",
                    vec![owner.tenant_id.into(), authorization_id.into()],
                ))
                .await
                .expect("revoke Discovery configuration permission during Preview lock wait");
        }
        blocker
            .commit()
            .await
            .expect("commit Discovery Authorization change before Preview resumes");

        let preview_result = preview
            .await
            .expect("join Preview after the Authorization change");
        assert!(
            matches!(preview_result, Err(OperationsError::Conflict(_))),
            "Preview must reject Discovery Authorization {case} after its Resource lock wait"
        );
        let persisted = operations::get_plan(&db, owner.tenant_id, plan.plan.id)
            .await
            .expect("read Plan after rejected Preview");
        assert_eq!(persisted.plan.status, "draft");
        assert!(
            persisted.plan.plan_digest.is_none(),
            "rejected Preview must not persist a digest after Authorization {case}"
        );
    }

    db.close()
        .await
        .expect("close Discovery Authorization Preview race database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_maintenance_and_operations_resource_lock_contention_is_serialized() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Maintenance / Operations contention database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "maintenance-operations-race-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "maintenance-operations-race-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "maintenance:schedule",
        "maintenance:start",
        "maintenance:end",
        "operations:protect",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action} to Maintenance owner: {error}"));
    }

    let resource_ids = [Uuid::new_v4(), Uuid::new_v4()];
    for (index, resource_id) in resource_ids.iter().enumerate() {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("maintenance-operations-race-resource-{index}").into(),
            ],
        ))
        .await
        .expect("create Resource for Maintenance / Operations contention");
    }

    let gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(gate.clone()),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });

    let owner_tenant_id = owner.tenant_id;
    let prepare_plan = |resource_id: Uuid, title: &'static str| {
        let db = db.clone();
        let bridge = bridge.clone();
        let owner = owner.principal_id;
        let tenant_id = owner_tenant_id;
        let approver_id = approver.principal_id;
        async move {
            let plan = operations::create_plan(
                &db,
                tenant_id,
                owner,
                CreatePlan {
                    title: title.into(),
                    operation: "configure-interface".into(),
                    adapter_id: "fake-operations".into(),
                    resource_ids: vec![resource_id],
                    authorization_ids: BTreeMap::new(),
                    desired_state: json!({"action":"set_mtu","mtu":9200}),
                },
            )
            .await
            .expect("create Plan for Maintenance / Operations contention");
            let preview =
                operations::preview_plan(&db, bridge.as_ref(), tenant_id, owner, plan.plan.id)
                    .await
                    .expect("Preview Plan for Maintenance / Operations contention");
            let digest = preview
                .plan
                .plan_digest
                .expect("Preview returns immutable Plan digest");
            operations::approve_plan(
                &db,
                tenant_id,
                approver_id,
                plan.plan.id,
                ApprovePlan {
                    plan_digest: digest.clone(),
                    decision: "approved".into(),
                    comment: Some("approve Maintenance contention test".into()),
                },
            )
            .await
            .expect("separate approver approves contention Plan");
            (plan.plan.id, digest)
        }
    };
    // Ordering 1: Operations acquires the Resource owner first. Maintenance
    // must observe that owner and leave its Protection Request pending. Once
    // Apply completes and releases the owner, the same start confirmation
    // can succeed.
    let (_work_plan_a, maintenance_a, maintenance_context_a) = create_due_maintenance_for_resource(
        &db,
        &owner,
        resource_ids[0],
        "Operations wins Maintenance contention",
    )
    .await;
    let (plan_a, digest_a) =
        prepare_plan(resource_ids[0], "Operations wins Maintenance contention").await;
    let gate_started = gate.started.notified();
    let apply_db = db.clone();
    let apply_bridge = bridge.clone();
    let tenant_id = owner.tenant_id;
    let principal_id = owner.principal_id;
    let apply_a = tokio::spawn(async move {
        operations::apply_plan(
            &apply_db,
            apply_bridge.as_ref(),
            tenant_id,
            principal_id,
            plan_a,
            ExecutePlan {
                plan_digest: digest_a,
            },
        )
        .await
    });
    gate_started.await;
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 1);
    let start_while_apply =
        maintenance::confirm_start(&db, &maintenance_context_a, maintenance_a, 2).await;
    assert!(
        matches!(
            start_while_apply,
            Err(maintenance::MaintenanceError::Conflict(_))
        ),
        "Maintenance start must reject an existing Operation owner"
    );
    let pending_a = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_a)
        .await
        .expect("read Maintenance after it loses the Resource ownership race");
    assert_eq!(pending_a.maintenance.status, "confirmation_pending");
    let protection_a: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_a.into()],
        ))
        .await
        .expect("inspect losing Maintenance Protection Request")
        .expect("losing Maintenance Protection Request exists")
        .try_get_by("status")
        .expect("decode pending Maintenance Protection status");
    assert_eq!(protection_a, "pending_activation");
    gate.release.notify_one();
    let apply_a = apply_a
        .await
        .expect("join Operations Apply that acquired the Resource first")
        .expect("Operations Apply completes while Maintenance waits");
    assert_eq!(apply_a.run.status, "succeeded");
    let started_a = maintenance::confirm_start(&db, &maintenance_context_a, maintenance_a, 2)
        .await
        .expect("Maintenance starts after the Operation releases its Resource");
    assert_eq!(started_a.maintenance.status, "active");

    // Ordering 2: Maintenance is first in PostgreSQL's Resource row-lock
    // queue. Operations waits behind it, then sees the activated Protection
    // and fails before the Adapter's Apply method is called.
    let (_work_plan_b, maintenance_b, maintenance_context_b) = create_due_maintenance_for_resource(
        &db,
        &owner,
        resource_ids[1],
        "Maintenance wins Operations contention",
    )
    .await;
    let (plan_b, digest_b) =
        prepare_plan(resource_ids[1], "Maintenance wins Operations contention").await;
    let blocker = db
        .begin()
        .await
        .expect("begin PostgreSQL Resource lock queue blocker");
    blocker
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_ids[1].into()],
        ))
        .await
        .expect("hold Resource while queuing Maintenance first");
    let maintenance_db = db.clone();
    let maintenance_context = maintenance_context_b.clone();
    let maintenance_start = tokio::spawn(async move {
        maintenance::confirm_start(&maintenance_db, &maintenance_context, maintenance_b, 2).await
    });
    wait_for_pg_activity_lock_wait(
        &db,
        "%",
        "SELECT id FROM resources",
        None,
        "Maintenance to queue first for the Resource row lock",
    )
    .await;

    let apply_db = db.clone();
    let apply_bridge = bridge.clone();
    let tenant_id = owner.tenant_id;
    let principal_id = owner.principal_id;
    let apply_start = tokio::spawn(async move {
        operations::apply_plan(
            &apply_db,
            apply_bridge.as_ref(),
            tenant_id,
            principal_id,
            plan_b,
            ExecutePlan {
                plan_digest: digest_b,
            },
        )
        .await
    });
    let contention_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: i64 = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS waiting FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT id FROM resources%'",
            ))
            .await
            .expect("inspect Maintenance-first Resource lock queue")
            .expect("Resource lock queue observation row")
            .try_get_by("waiting")
            .expect("decode Resource lock waiter count");
        if waiting >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < contention_deadline,
            "Operations did not queue behind Maintenance for the Resource row"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    blocker
        .commit()
        .await
        .expect("release Resource lock and let PostgreSQL resolve the queue");
    let started_b = tokio::time::timeout(Duration::from_secs(10), maintenance_start)
        .await
        .expect("Maintenance wins its queued Resource lock")
        .expect("join Maintenance start")
        .expect("Maintenance activates Protection before Operations");
    assert_eq!(started_b.maintenance.status, "active");
    let apply_b = tokio::time::timeout(Duration::from_secs(10), apply_start)
        .await
        .expect("Operations resumes after Maintenance activates Protection")
        .expect("join Operations Apply behind Maintenance");
    assert!(
        apply_b.is_err(),
        "Operations Apply must be rejected by Maintenance Protection"
    );
    assert_eq!(
        bridge.apply_calls.load(Ordering::SeqCst),
        1,
        "the second Apply must be rejected before the Adapter side effect"
    );
    let apply_runs_b: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND phase='apply'",
            vec![owner.tenant_id.into(), plan_b.into()],
        ))
        .await
        .expect("inspect Maintenance-first Apply Run boundary")
        .expect("Apply Run count row")
        .try_get_by("count")
        .expect("decode Maintenance-first Apply Run count");
    assert_eq!(apply_runs_b, 0);

    db.close()
        .await
        .expect("close Maintenance / Operations contention database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_due_maintenance_scheduler_recovers_after_transaction_abort() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect scheduled Maintenance recovery database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "scheduled-maintenance-recovery-owner").await;
    for action in [
        "maintenance:schedule",
        "maintenance:start",
        "operations:protect",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action} to scheduled Maintenance owner: {error}"));
    }
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','scheduled-maintenance-recovery-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create scheduled Maintenance Resource");
    let (_work_plan_id, maintenance_id, context) = create_scheduled_maintenance_for_resource(
        &db,
        &owner,
        resource_id,
        "Scheduled Maintenance due-worker recovery",
        true,
    )
    .await;

    // Stop a due-worker transaction after it has claimed the WorkPlan and
    // Maintenance rows but before the confirmation-pending transition can
    // commit. This is a service-process cancellation simulation; the next
    // worker pass must see the original Scheduled row and retry safely.
    let suffix = maintenance_id.simple().to_string();
    let function = format!("test_pause_due_maintenance_fn_{suffix}");
    let trigger = format!("test_pause_due_maintenance_{suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.id = '{maintenance_id}' AND OLD.status = 'scheduled' AND NEW.status = 'confirmation_pending' THEN \
               PERFORM pg_sleep(5); \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create scheduled Maintenance due-worker pause");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {trigger} BEFORE UPDATE ON maintenances FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
    ))
    .await
    .expect("install scheduled Maintenance due-worker pause");

    let worker_db = db.clone();
    let worker =
        tokio::spawn(async move { maintenance::process_due_maintenances(&worker_db).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let sleeping: bool = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%UPDATE maintenances SET status=%') AS sleeping",
                ))
                .await
                .expect("inspect due-worker SQL checkpoint")
                .expect("due-worker SQL checkpoint row")
                .try_get_by("sleeping")
                .expect("decode due-worker SQL checkpoint");
            if sleeping {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("due worker reaches the in-transaction Maintenance update");
    worker.abort();
    let aborted = worker.await.expect_err("cancel the paused due worker");
    assert!(aborted.is_cancelled());

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let sleeping: bool = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%UPDATE maintenances SET status=%') AS sleeping",
                ))
                .await
                .expect("wait for cancelled due-worker SQL to leave PostgreSQL")
                .expect("cancelled due-worker SQL observation row")
                .try_get_by("sleeping")
                .expect("decode cancelled due-worker SQL state");
            if !sleeping {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled due-worker transaction releases PostgreSQL locks");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {trigger} ON maintenances"),
    ))
    .await
    .expect("remove scheduled Maintenance due-worker pause");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {function}()"),
    ))
    .await
    .expect("remove scheduled Maintenance due-worker pause function");

    let rolled_back = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_id)
        .await
        .expect("read Maintenance after due-worker transaction cancellation");
    assert_eq!(rolled_back.maintenance.status, "scheduled");
    assert_eq!(rolled_back.maintenance.version, 1);
    let event_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 AND event_type='confirmation_requested'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count rolled-back Maintenance events")
        .expect("rolled-back Maintenance event count row")
        .try_get_by("count")
        .expect("decode rolled-back Maintenance event count");
    let outbox_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=$2 AND event_type='maintenance.confirmation_requested'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count rolled-back Maintenance Outbox events")
        .expect("rolled-back Maintenance Outbox count row")
        .try_get_by("count")
        .expect("decode rolled-back Maintenance Outbox count");
    assert_eq!(event_count, 0);
    assert_eq!(outbox_count, 0);

    // Two scheduler instances race after the interrupted transaction. Their
    // row locks and the versioned status predicate must commit one transition
    // and one Outbox key across both workers.
    let worker_a_db = db.clone();
    let worker_b_db = db.clone();
    let (worker_a, worker_b) = tokio::join!(
        maintenance::process_due_maintenances(&worker_a_db),
        maintenance::process_due_maintenances(&worker_b_db),
    );
    let transitioned = worker_a.expect("retry due Maintenance on worker A")
        + worker_b.expect("retry due Maintenance on worker B");
    assert_eq!(transitioned, 1);
    assert_eq!(
        maintenance::process_due_maintenances(&db)
            .await
            .expect("repeat due Maintenance processing after commit"),
        0
    );

    let pending = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_id)
        .await
        .expect("read assignee-pending Maintenance after recovery");
    assert_eq!(pending.maintenance.status, "confirmation_pending");
    assert_eq!(pending.maintenance.version, 2);
    let event_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 AND event_type='confirmation_requested'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count committed Maintenance events")
        .expect("committed Maintenance event count row")
        .try_get_by("count")
        .expect("decode committed Maintenance event count");
    let outbox_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=$2 AND event_type='maintenance.confirmation_requested'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count committed Maintenance Outbox events")
        .expect("committed Maintenance Outbox count row")
        .try_get_by("count")
        .expect("decode committed Maintenance Outbox count");
    assert_eq!(event_count, 1);
    assert_eq!(outbox_count, 1);

    let protection_pending: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("inspect Maintenance Protection while awaiting assignee")
        .expect("pending Maintenance Protection Request")
        .try_get_by("status")
        .expect("decode pending Maintenance Protection status");
    assert_eq!(protection_pending, "pending_activation");
    assert_eq!(
        maintenance::confirm_start(&db, &context, maintenance_id, 2)
            .await
            .expect("responsible assignee confirms the recovered Maintenance")
            .maintenance
            .status,
        "active"
    );
    let protection_active: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("inspect Maintenance Protection after assignee confirmation")
        .expect("active Maintenance Protection Request")
        .try_get_by("status")
        .expect("decode active Maintenance Protection status");
    assert_eq!(protection_active, "active");

    db.close()
        .await
        .expect("close scheduled Maintenance recovery database");
}

#[tokio::test]
#[ignore = "requires two live Core processes and a disposable PostgreSQL database"]
async fn phase3_d2_full_core_maintenance_scheduler_crash_and_assignee_protection_retry() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core process-test database");
    let core_a_url = std::env::var("MARRON_CORE_A_URL")
        .expect("the process-test script provides Core A's HTTP URL");
    let core_b_url = std::env::var("MARRON_CORE_B_URL")
        .expect("the process-test script provides Core B's HTTP URL");
    let core_a_pid = std::env::var("MARRON_CORE_A_PID")
        .expect("the process-test script provides Core A's PID")
        .parse::<u32>()
        .expect("Core A PID is numeric");
    let core_b_pid = std::env::var("MARRON_CORE_B_PID")
        .expect("the process-test script provides Core B's PID")
        .parse::<u32>()
        .expect("Core B PID is numeric");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Maintenance process-stop test database");
    Migrator::up(&db, None)
        .await
        .expect("apply current schema before Maintenance process-stop test");

    let owner = create_identity(&db, None, "maintenance-process-stop-owner").await;
    for action in [
        "maintenance:schedule",
        "maintenance:reschedule",
        "maintenance:start",
        "operations:protect",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| {
            panic!("grant {action} for Maintenance process-stop test: {error}")
        });
    }
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','maintenance-process-stop-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create isolated Maintenance process-stop Resource");
    let (work_plan_id, maintenance_id, _context) = create_scheduled_maintenance_for_resource(
        &db,
        &owner,
        resource_id,
        "Maintenance scheduler Core-stop and assignee Protection retry",
        false,
    )
    .await;
    let protection_request_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT protection_request_id AS id FROM protection_request_owners WHERE tenant_id=$1 AND owner_kind='maintenance' AND maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("read Maintenance-owned Protection Request")
        .expect("Maintenance Protection owner exists")
        .try_get_by("id")
        .expect("decode Maintenance Protection Request ID");

    // Pause only Core A inside the Scheduled -> Confirmation Pending SQL
    // transaction. Core B's scheduler remains able to retry after A exits.
    let suffix = maintenance_id.simple().to_string();
    let due_function = format!("test_pause_core_maintenance_due_fn_{suffix}");
    let due_trigger = format!("test_pause_core_maintenance_due_{suffix}");
    let pause_core_b = Command::new("kill")
        .args(["-STOP", &core_b_pid.to_string()])
        .status()
        .expect("pause Core B scheduler while Core A enters the due transition");
    assert!(pause_core_b.success(), "SIGSTOP of Core B must succeed");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {due_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF current_setting('application_name', true) = 'marron-core-a' \
               AND OLD.id = '{maintenance_id}' AND OLD.status = 'scheduled' AND NEW.status = 'confirmation_pending' THEN \
               PERFORM pg_sleep(30); \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Core A scheduled Maintenance transaction pause");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {due_trigger} BEFORE UPDATE ON maintenances FOR EACH ROW EXECUTE FUNCTION {due_function}()"
        ),
    ))
    .await
    .expect("install Core A scheduled Maintenance transaction pause");
    let (reschedule_status, reschedule_body) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/maintenances/{maintenance_id}/reschedule"),
        &owner.token,
        &json!({
            "expected_version":1,
            "planned_start_at":Utc::now()-ChronoDuration::minutes(5),
            "planned_end_at":Utc::now()+ChronoDuration::hours(2),
            "reason":"Start the isolated process-stop scenario after its SQL pause is installed"
        }),
    );
    assert_eq!(
        reschedule_status, 200,
        "make the isolated Maintenance due through the schedule-history API: {reschedule_body}"
    );
    assert_eq!(reschedule_body["status"], "scheduled");
    assert_eq!(reschedule_body["version"], 2);

    let due_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(50);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='marron-core-a' AND wait_event='PgSleep' AND query ILIKE '%UPDATE maintenances SET status=%') AS waiting",
            ))
            .await
            .expect("inspect Core A Maintenance due-worker process-stop boundary")
            .expect("Core A Maintenance due-worker observation row")
            .try_get_by::<bool, _>("waiting")
            .expect("decode Core A Maintenance due-worker state");
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < due_wait_deadline,
            "Core A did not reach Scheduled -> Confirmation Pending transaction boundary"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let kill_status = Command::new("kill")
        .args(["-KILL", &core_a_pid.to_string()])
        .status()
        .expect("send SIGKILL to Core A during the Maintenance scheduler transaction");
    assert!(kill_status.success(), "SIGKILL of Core A must succeed");
    let resume_core_b = Command::new("kill")
        .args(["-CONT", &core_b_pid.to_string()])
        .status()
        .expect("resume Core B so it can recover the due Maintenance transition");
    assert!(resume_core_b.success(), "SIGCONT of Core B must succeed");
    let core_a_ready_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let ready = Command::new("curl")
            .args(["--fail", "--silent"])
            .arg(format!("{core_a_url}/readyz"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        if !ready {
            break;
        }
        assert!(
            tokio::time::Instant::now() < core_a_ready_deadline,
            "Core A remained Ready after SIGKILL during Maintenance scheduler transaction"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let state = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT m.status,m.version, \
                        (SELECT count(*) FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=m.id AND event_type='confirmation_requested')::bigint AS events, \
                        (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=m.id AND event_type='maintenance.confirmation_requested')::bigint AS outbox \
                 FROM maintenances m WHERE m.tenant_id=$1 AND m.id=$2",
                vec![owner.tenant_id.into(), maintenance_id.into()],
            ))
            .await
            .expect("inspect peer-Core Maintenance scheduler Recovery")
            .expect("Maintenance scheduler Recovery row");
        let status: String = state
            .try_get_by("status")
            .expect("decode Maintenance status after scheduler Recovery");
        let events: i64 = state
            .try_get_by("events")
            .expect("decode Maintenance confirmation event count");
        let outbox: i64 = state
            .try_get_by("outbox")
            .expect("decode Maintenance confirmation Outbox count");
        if status == "confirmation_pending" && events == 1 && outbox == 1 {
            assert_eq!(state.try_get_by::<i64, _>("version").unwrap(), 3);
            break;
        }
        assert!(
            tokio::time::Instant::now() < recovery_deadline,
            "Core B did not commit the single scheduled Maintenance transition after Core A stop, status={status}, events={events}, outbox={outbox}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {due_trigger} ON maintenances"),
    ))
    .await
    .expect("remove Core A scheduled Maintenance pause trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {due_function}()"),
    ))
    .await
    .expect("remove Core A scheduled Maintenance pause function");

    let pending_protection: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM protection_requests WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), protection_request_id.into()],
        ))
        .await
        .expect("inspect Protection before responsible-assignee confirmation")
        .expect("Maintenance Protection Request remains present")
        .try_get_by("status")
        .expect("decode pending Protection status");
    assert_eq!(pending_protection, "pending_activation");

    // Fail after Protection activation has been attempted but before the
    // assignee-confirmation transaction can commit. The Maintenance row,
    // Protection state, audit, and Outbox must all remain unchanged.
    let protection_function = format!("test_fail_assignee_protection_fn_{suffix}");
    let protection_trigger = format!("test_fail_assignee_protection_{suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {protection_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.tenant_id = '{tenant}' AND NEW.id = '{protection_request_id}' \
               AND OLD.status = 'pending_activation' AND NEW.status = 'active' THEN \
               RAISE EXCEPTION 'injected Maintenance assignee Protection activation failure'; \
             END IF; RETURN NEW; END $$",
            tenant = owner.tenant_id,
        ),
    ))
    .await
    .expect("create Maintenance assignee Protection failure injection");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {protection_trigger} BEFORE UPDATE ON protection_requests FOR EACH ROW EXECUTE FUNCTION {protection_function}()"
        ),
    ))
    .await
    .expect("install Maintenance assignee Protection failure injection");
    let confirm_path = format!("/api/v1/maintenances/{maintenance_id}/confirm-start");
    let (failed_confirmation_status, failed_confirmation_body) = core_process_http_post(
        &core_b_url,
        &confirm_path,
        &owner.token,
        &json!({"expected_version":3}),
    );
    assert_eq!(
        failed_confirmation_status, 500,
        "injected Protection failure must abort assignee confirmation: {failed_confirmation_body}"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {protection_trigger} ON protection_requests"),
    ))
    .await
    .expect("remove Maintenance assignee Protection failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {protection_function}()"),
    ))
    .await
    .expect("remove Maintenance assignee Protection failure function");

    let rolled_back = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_id)
        .await
        .expect("inspect Maintenance after failed assignee Protection activation");
    assert_eq!(rolled_back.maintenance.status, "confirmation_pending");
    assert_eq!(rolled_back.maintenance.version, 3);
    assert!(rolled_back.maintenance.actual_started_at.is_none());
    let protection_after_failure: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM protection_requests WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), protection_request_id.into()],
        ))
        .await
        .expect("inspect Protection after failed assignee confirmation")
        .expect("Maintenance Protection after failure remains present")
        .try_get_by("status")
        .expect("decode Protection rollback state");
    assert_eq!(protection_after_failure, "pending_activation");
    assert_eq!(
        db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 AND event_type='started'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count uncommitted Maintenance start events")
        .expect("Maintenance start event count after rollback")
        .try_get_by::<i64, _>("count")
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=$2 AND event_type='maintenance.started'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count uncommitted Maintenance start Outbox entries")
        .expect("Maintenance start Outbox count after rollback")
        .try_get_by::<i64, _>("count")
        .unwrap(),
        0
    );

    let (confirmed_status, confirmed_body) = core_process_http_post(
        &core_b_url,
        &confirm_path,
        &owner.token,
        &json!({"expected_version":3}),
    );
    assert_eq!(
        confirmed_status, 200,
        "responsible assignee retry after Protection failure: {confirmed_body}"
    );
    assert_eq!(confirmed_body["status"], "active");
    assert_eq!(confirmed_body["version"], 4);
    assert_eq!(
        confirmed_body["start_confirmed_by_principal_id"],
        owner.principal_id.to_string()
    );
    let completed_state = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_id)
        .await
        .expect("inspect Maintenance after successful responsible-assignee retry");
    assert_eq!(completed_state.maintenance.status, "active");
    let active_protection: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM protection_requests WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), protection_request_id.into()],
        ))
        .await
        .expect("inspect active Protection after responsible-assignee retry")
        .expect("Maintenance Protection after successful retry")
        .try_get_by("status")
        .expect("decode active Protection state");
    assert_eq!(active_protection, "active");
    for (table, event_type) in [
        ("maintenance_events", "started"),
        ("work_plan_events", "maintenance.started"),
        ("audit_events", "maintenance.started"),
        ("event_outbox", "maintenance.started"),
    ] {
        let query = match table {
            "maintenance_events" => format!(
                "SELECT count(*)::bigint AS count FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 AND event_type='{event_type}'"
            ),
            "work_plan_events" => format!(
                "SELECT count(*)::bigint AS count FROM work_plan_events WHERE tenant_id=$1 AND work_plan_id=$2 AND event_type='{event_type}' AND object_id=$3"
            ),
            "audit_events" => format!(
                "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND resource_id=$2 AND event_type='{event_type}' AND metadata->>'maintenance_id'='{maintenance_id}'"
            ),
            "event_outbox" => format!(
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=$2 AND event_type='{event_type}'"
            ),
            _ => unreachable!(),
        };
        let values = match table {
            "work_plan_events" => vec![
                owner.tenant_id.into(),
                work_plan_id.into(),
                maintenance_id.into(),
            ],
            "audit_events" => vec![owner.tenant_id.into(), resource_id.into()],
            _ => vec![owner.tenant_id.into(), maintenance_id.into()],
        };
        let count = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                query,
                values,
            ))
            .await
            .unwrap_or_else(|error| panic!("count {table} Maintenance start event: {error}"))
            .expect("Maintenance start event count row")
            .try_get_by::<i64, _>("count")
            .unwrap_or_else(|error| {
                panic!("decode {table} Maintenance start event count: {error}")
            });
        assert_eq!(count, 1, "{table} records one committed Maintenance start");
    }
    let core_b_ready = Command::new("curl")
        .args(["--fail", "--silent"])
        .arg(format!("{core_b_url}/readyz"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("check peer Core after Maintenance Recovery");
    assert!(core_b_ready.success(), "Core B must remain Ready");
    eprintln!(
        "Maintenance Core-stop / Protection retry evidence: work_plan={work_plan_id}, maintenance={maintenance_id}, scheduler_core_a=stopped, peer_core_b=confirmation_pending, assignee_protection_failure=rolled_back, retry=active, protection=active, start_events=1"
    );
    db.close()
        .await
        .expect("close Maintenance process-stop test database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_maintenance_start_resume_completion_and_apply_are_atomic() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Maintenance lifecycle race database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "maintenance-lifecycle-race-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "maintenance-lifecycle-race-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "maintenance:schedule",
        "maintenance:start",
        "maintenance:end",
        "maintenance:interrupt",
        "maintenance:resume",
        "operations:protect",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action} to Maintenance owner: {error}"));
    }

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','maintenance-lifecycle-race-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create Maintenance lifecycle Resource");

    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let plan = operations::create_plan(
        &db,
        owner.tenant_id,
        owner.principal_id,
        CreatePlan {
            title: "Apply after Maintenance Protection release".into(),
            operation: "configure-interface".into(),
            adapter_id: "fake-operations".into(),
            resource_ids: vec![resource_id],
            authorization_ids: BTreeMap::new(),
            desired_state: json!({"action":"set_mtu","mtu":9200}),
        },
    )
    .await
    .expect("create Operations Plan before Maintenance starts");
    let preview = operations::preview_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        plan.plan.id,
    )
    .await
    .expect("Preview Operations Plan before Maintenance starts");
    let digest = preview
        .plan
        .plan_digest
        .expect("Preview returns an immutable Plan digest");
    operations::approve_plan(
        &db,
        owner.tenant_id,
        approver.principal_id,
        plan.plan.id,
        ApprovePlan {
            plan_digest: digest.clone(),
            decision: "approved".into(),
            comment: Some("approve Apply after Maintenance completion".into()),
        },
    )
    .await
    .expect("approve Operations Plan before Maintenance starts");

    let (_work_plan_id, maintenance_id, context) = create_due_maintenance_for_resource(
        &db,
        &owner,
        resource_id,
        "Maintenance lifecycle transaction atomicity",
    )
    .await;
    let suffix = maintenance_id.simple().to_string();
    let start_function = format!("test_fail_maintenance_start_fn_{suffix}");
    let start_trigger = format!("test_fail_maintenance_start_{suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {start_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.id = '{maintenance_id}' AND OLD.status = 'confirmation_pending' AND NEW.status = 'active' THEN \
               RAISE EXCEPTION 'injected Maintenance confirmation failure'; \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Maintenance start failure injection");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {start_trigger} BEFORE UPDATE ON maintenances FOR EACH ROW EXECUTE FUNCTION {start_function}()"
        ),
    ))
    .await
    .expect("install Maintenance start failure injection");

    assert!(
        maintenance::confirm_start(&db, &context, maintenance_id, 2)
            .await
            .is_err(),
        "an error after Protection activation must abort Maintenance confirmation"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {start_trigger} ON maintenances"),
    ))
    .await
    .expect("remove Maintenance start failure injection");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {start_function}()"),
    ))
    .await
    .expect("remove Maintenance start failure function");

    let after_start_abort = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_id)
        .await
        .expect("read Maintenance after the failed confirmation transaction");
    assert_eq!(after_start_abort.maintenance.status, "confirmation_pending");
    assert_eq!(after_start_abort.maintenance.version, 2);
    let protection_pending: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("inspect Protection after failed Maintenance confirmation")
        .expect("read Maintenance Protection state")
        .try_get_by("status")
        .expect("decode Maintenance Protection state");
    assert_eq!(protection_pending, "pending_activation");
    let started_events_after_abort: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 AND event_type='started'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count rolled-back Maintenance start events")
        .expect("Maintenance start event count")
        .try_get_by("count")
        .expect("decode Maintenance start event count");
    let started_outbox_after_abort: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=$2 AND event_type='maintenance.started'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count rolled-back Maintenance start Outbox events")
        .expect("Maintenance start Outbox count")
        .try_get_by("count")
        .expect("decode Maintenance start Outbox count");
    assert_eq!(started_events_after_abort, 0);
    assert_eq!(started_outbox_after_abort, 0);

    let started = maintenance::confirm_start(&db, &context, maintenance_id, 2)
        .await
        .expect("retry assignee confirmation after the aborted transaction");
    assert_eq!(started.maintenance.status, "active");
    assert_eq!(started.maintenance.version, 3);
    let protection_active: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("inspect Protection after successful Maintenance confirmation")
        .expect("read active Maintenance Protection")
        .try_get_by("status")
        .expect("decode active Maintenance Protection");
    assert_eq!(protection_active, "active");

    let interrupted = maintenance::interrupt(
        &db,
        &context,
        maintenance_id,
        maintenance::ExpectedVersion {
            expected_version: 3,
            reason: Some("verify Protection remains active while interrupted".into()),
        },
    )
    .await
    .expect("interrupt active Maintenance while retaining Protection");
    assert_eq!(interrupted.maintenance.status, "interrupted");
    assert_eq!(interrupted.maintenance.version, 4);

    let resume_function = format!("test_pause_maintenance_resume_fn_{suffix}");
    let resume_trigger = format!("test_pause_maintenance_resume_{suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {resume_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.id = '{maintenance_id}' AND OLD.status = 'interrupted' AND NEW.status = 'active' THEN \
               PERFORM pg_sleep(3); \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Maintenance resume race checkpoint");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {resume_trigger} BEFORE UPDATE ON maintenances FOR EACH ROW EXECUTE FUNCTION {resume_function}()"
        ),
    ))
    .await
    .expect("install Maintenance resume race checkpoint");

    let resume_db = db.clone();
    let resume_context = context.clone();
    let resume = tokio::spawn(async move {
        maintenance::resume(&resume_db, &resume_context, maintenance_id, 4).await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let sleeping: bool = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%UPDATE maintenances SET status=%') AS sleeping",
                ))
                .await
                .expect("inspect Maintenance resume lock checkpoint")
                .expect("Maintenance resume checkpoint row")
                .try_get_by("sleeping")
                .expect("decode Maintenance resume checkpoint");
            if sleeping {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Maintenance resume reaches the in-transaction pause");

    let apply_during_resume = operations::apply_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        plan.plan.id,
        ExecutePlan {
            plan_digest: digest.clone(),
        },
    )
    .await;
    assert!(
        apply_during_resume.is_err(),
        "Operations Apply must remain blocked while Maintenance resumes"
    );
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    let resumed = tokio::time::timeout(Duration::from_secs(10), resume)
        .await
        .expect("Maintenance resume finishes")
        .expect("join Maintenance resume")
        .expect("resume Maintenance with retained Protection");
    assert_eq!(resumed.maintenance.status, "active");
    assert_eq!(resumed.maintenance.version, 5);
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {resume_trigger} ON maintenances"),
    ))
    .await
    .expect("remove Maintenance resume race checkpoint");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {resume_function}()"),
    ))
    .await
    .expect("remove Maintenance resume checkpoint function");

    let complete_function = format!("test_fail_maintenance_complete_fn_{suffix}");
    let complete_trigger = format!("test_fail_maintenance_complete_{suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {complete_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.id = '{maintenance_id}' AND OLD.status = 'active' AND NEW.status = 'completed' THEN \
               RAISE EXCEPTION 'injected Maintenance completion failure'; \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Maintenance completion failure injection");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {complete_trigger} BEFORE UPDATE ON maintenances FOR EACH ROW EXECUTE FUNCTION {complete_function}()"
        ),
    ))
    .await
    .expect("install Maintenance completion failure injection");

    assert!(
        maintenance::confirm_end(
            &db,
            &context,
            maintenance_id,
            maintenance::ConfirmEnd {
                expected_version: 5,
                result: "completion transaction rollback check".into(),
            },
        )
        .await
        .is_err(),
        "an error after Protection release must roll back Maintenance completion"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {complete_trigger} ON maintenances"),
    ))
    .await
    .expect("remove Maintenance completion failure injection");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {complete_function}()"),
    ))
    .await
    .expect("remove Maintenance completion failure function");

    let after_complete_abort = maintenance::get_maintenance(&db, owner.tenant_id, maintenance_id)
        .await
        .expect("read Maintenance after the failed completion transaction");
    assert_eq!(after_complete_abort.maintenance.status, "active");
    assert_eq!(after_complete_abort.maintenance.version, 5);
    let protection_after_complete_abort: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("inspect Protection after failed Maintenance completion")
        .expect("read Protection after failed completion")
        .try_get_by("status")
        .expect("decode Protection after failed completion");
    assert_eq!(protection_after_complete_abort, "active");
    let apply_before_completion = operations::apply_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        plan.plan.id,
        ExecutePlan {
            plan_digest: digest.clone(),
        },
    )
    .await;
    assert!(
        apply_before_completion.is_err(),
        "Apply must remain blocked after a rolled-back Maintenance completion"
    );
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);

    let completed = maintenance::confirm_end(
        &db,
        &context,
        maintenance_id,
        maintenance::ConfirmEnd {
            expected_version: 5,
            result: "Maintenance completed after successful reconciliation".into(),
        },
    )
    .await
    .expect("complete Maintenance after retrying the rolled-back transaction");
    assert_eq!(completed.maintenance.status, "completed");
    assert_eq!(completed.maintenance.version, 6);
    let protection_released: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("inspect Protection after successful Maintenance completion")
        .expect("read released Maintenance Protection")
        .try_get_by("status")
        .expect("decode released Maintenance Protection");
    assert_eq!(protection_released, "released");

    assert!(
        maintenance::confirm_end(
            &db,
            &context,
            maintenance_id,
            maintenance::ConfirmEnd {
                expected_version: 5,
                result: "duplicate completion resend".into(),
            },
        )
        .await
        .is_err(),
        "a duplicate completion request with the old version must be rejected"
    );
    let completed_events: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM maintenance_events WHERE tenant_id=$1 AND maintenance_id=$2 AND event_type='completed'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count committed Maintenance completion events")
        .expect("Maintenance completion event count")
        .try_get_by("count")
        .expect("decode Maintenance completion event count");
    let completed_outbox: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_id=$2 AND event_type='maintenance.completed'",
            vec![owner.tenant_id.into(), maintenance_id.into()],
        ))
        .await
        .expect("count committed Maintenance completion Outbox events")
        .expect("Maintenance completion Outbox count")
        .try_get_by("count")
        .expect("decode Maintenance completion Outbox count");
    assert_eq!(completed_events, 1);
    assert_eq!(completed_outbox, 1);

    let applied = operations::apply_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        plan.plan.id,
        ExecutePlan {
            plan_digest: digest,
        },
    )
    .await
    .expect("Operations Apply becomes available only after Maintenance completion commits");
    assert_eq!(applied.run.status, "succeeded");
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 1);
    let apply_run_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND phase='apply'",
            vec![owner.tenant_id.into(), plan.plan.id.into()],
        ))
        .await
        .expect("inspect the Apply Run created after Maintenance completion")
        .expect("Apply Run count row")
        .try_get_by("count")
        .expect("decode Apply Run count");
    assert_eq!(apply_run_count, 1);

    db.close()
        .await
        .expect("close Maintenance lifecycle race database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_d2_job_authority_changes_after_handoff_block_external_boundary() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(10)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Job Policy revocation integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "job-policy-revocation-owner").await;
    let approver =
        create_identity(&db, Some(owner.tenant_id), "job-policy-revocation-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','job-policy-revocation-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the isolated Job target Resource");
    let source_id = Uuid::new_v4();
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'job-policy-revocation-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create test Discovery source");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!({"endpoint":"192.0.2.111"}).into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create target-bound Discovery authorization");

    let mut policy_rule_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND action='operations:apply' AND resource_id IS NULL AND effect='allow' ORDER BY created_at LIMIT 1",
            vec![owner.tenant_id.into(), owner.principal_id.into()],
        ))
        .await
        .expect("find the exact Apply Policy grant to revoke")
        .expect("Apply Policy grant exists")
        .try_get_by("id")
        .expect("decode Apply Policy rule ID");
    let revoke_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let scoped_revoke_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let scoped_policy_target = Arc::new(std::sync::Mutex::new(None));
    let expire_plan_target = Arc::new(std::sync::Mutex::new(None));
    let expire_plan_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let change_plan_digest_target = Arc::new(std::sync::Mutex::new(None));
    let change_plan_digest_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let disable_principal_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let disable_authorization_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: Some((policy_rule_id, revoke_armed.clone())),
        revoke_resource_policy_before_next_capabilities: Some((
            scoped_policy_target.clone(),
            scoped_revoke_armed.clone(),
        )),
        expire_plan_before_next_capabilities: Some((
            expire_plan_target.clone(),
            expire_plan_armed.clone(),
        )),
        change_plan_digest_before_next_capabilities: Some((
            change_plan_digest_target.clone(),
            change_plan_digest_armed.clone(),
        )),
        disable_principal_before_next_capabilities: Some((
            owner.principal_id,
            disable_principal_armed.clone(),
        )),
        disable_discovery_authorization_before_next_capabilities: Some((
            authorization_id,
            disable_authorization_armed.clone(),
        )),
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        bridge.clone(),
    );
    let created_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Apply Policy revocation boundary",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9001}
        })),
    )
    .await;
    assert_eq!(created_plan.status(), StatusCode::CREATED);
    let created_plan = json_body(created_plan).await;
    let operation_plan_id = Uuid::parse_str(created_plan["id"].as_str().unwrap()).unwrap();
    let preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{operation_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(preview.status(), StatusCode::OK);
    let preview = json_body(preview).await;
    let plan_digest = preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(preview["status"], "approval_required");
    let approved = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{operation_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":plan_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::OK);

    let ownership_returned = Arc::new(AtomicUsize::new(0));
    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ApplyOperationsJobHandler {
                db: db.clone(),
                bridge: bridge.clone(),
                resource_ids: vec![resource_id],
                ownership_returned: ownership_returned.clone(),
                force_handoff_rollback_once: false,
                compete_first_handoff: false,
                handoff_gate: None,
            },
        )
        .expect("register the Job Operations handler");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let work_plan = request(
        &workplans_app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Policy revocation during Job handoff"})),
    )
    .await;
    assert_eq!(work_plan.status(), StatusCode::CREATED);
    let work_plan = json_body(work_plan).await;
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let assignment = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(assignment.status(), StatusCode::CREATED);
    let target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(target.status(), StatusCode::CREATED);
    let task = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "title":"Apply the approved Plan",
            "task_type":"automated",
            "task_kind":"general",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":operation_plan_id,"plan_digest":plan_digest}
        })),
    )
    .await;
    assert_eq!(task.status(), StatusCode::CREATED);
    let task = json_body(task).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let planned = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(planned.status(), StatusCode::OK);
    let planned = json_body(planned).await;
    let started = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned["version"],"reason":"start the controlled Policy revocation scenario"})),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);
    let enqueued = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    let job_id = Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap();

    // The Job handler commits its Job-to-Run handoff before asking the Adapter
    // for capabilities. Revoke the exact Apply grant at that point; the next
    // transaction must revalidate it before backup or Apply can begin.
    revoke_armed.store(true, Ordering::SeqCst);
    let worker = crate::jobs::JobWorker::new(
        db.clone(),
        registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create Policy revocation Job Worker");
    assert!(matches!(
        worker.run_once().await.expect("execute the Policy revocation scenario"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
            if processed == job_id
    ));

    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);
    assert_eq!(ownership_returned.load(Ordering::SeqCst), 0);
    let remaining_global_allows: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM policy_rules WHERE tenant_id=$1 AND id=$2 AND resource_id IS NULL AND action='operations:apply' AND effect='allow'",
            vec![owner.tenant_id.into(), policy_rule_id.into()],
        ))
        .await
        .expect("inspect the revoked global Apply grant")
        .expect("global Apply grant count row")
        .try_get_by("count")
        .expect("decode remaining global Apply allow count");
    assert_eq!(remaining_global_allows, 0);

    let boundary_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job'",
            vec![owner.tenant_id.into(), operation_plan_id.into()],
        ))
        .await
        .expect("read Job-to-Run and external-boundary state")
        .expect("the durable handoff Run exists");
    assert_eq!(
        boundary_state
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !boundary_state
            .try_get_by::<bool, _>("run_external")
            .unwrap()
    );
    assert_eq!(
        boundary_state
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !boundary_state
            .try_get_by::<bool, _>("attempt_external")
            .unwrap()
    );
    assert_eq!(
        boundary_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );

    let remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource owner after pre-boundary rejection")
        .expect("Resource owner count row")
        .try_get_by("count")
        .expect("decode Resource owner count");
    assert_eq!(
        remaining_owners, 0,
        "known pre-effect rejection releases the full owner set"
    );

    let external_audits: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_external_start_recorded' AND metadata->>'plan_id'=$2",
            vec![owner.tenant_id.into(), operation_plan_id.to_string().into()],
        ))
        .await
        .expect("inspect external-start Audit events")
        .expect("external-start Audit count row")
        .try_get_by("count")
        .expect("decode external-start Audit count");
    assert_eq!(
        external_audits, 0,
        "Policy revocation must stop before the external boundary"
    );

    assert!(
        !auth::authorize_principal(
            &db,
            owner.tenant_id,
            owner.principal_id,
            "user",
            false,
            "operations:apply",
            Some(resource_id),
        )
        .await
        .expect("evaluate Apply after deleting the global allow"),
        "deleting the global allow must deny the Resource before any scoped rule exists"
    );

    let scoped_policy_rule = auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: owner.principal_id,
            resource_id: Some(resource_id),
            action: "operations:apply".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("grant Resource-scoped Apply for the scoped Policy scenario");
    *scoped_policy_target
        .lock()
        .expect("configure Resource-scoped Policy revocation target") =
        Some((scoped_policy_rule.id, resource_id));

    // A Resource-scoped allow alone must authorize this Resource, but must
    // not authorize a tenant-wide check.
    assert!(
        auth::authorize_principal(
            &db,
            owner.tenant_id,
            owner.principal_id,
            "user",
            false,
            "operations:apply",
            Some(resource_id),
        )
        .await
        .expect("evaluate the Resource-scoped Apply grant"),
        "a matching Resource-scoped allow must authorize its Resource"
    );
    assert!(
        !auth::authorize_principal(
            &db,
            owner.tenant_id,
            owner.principal_id,
            "user",
            false,
            "operations:apply",
            None,
        )
        .await
        .expect("evaluate Apply without a Resource scope"),
        "a Resource-scoped allow must not become a tenant-wide grant"
    );

    let scoped_plan_response = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Resource-scoped Apply grant revocation boundary",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9010}
        })),
    )
    .await;
    assert_eq!(scoped_plan_response.status(), StatusCode::CREATED);
    let scoped_plan_response = json_body(scoped_plan_response).await;
    let scoped_plan_id = Uuid::parse_str(scoped_plan_response["id"].as_str().unwrap()).unwrap();
    let scoped_preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{scoped_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(scoped_preview.status(), StatusCode::OK);
    let scoped_preview = json_body(scoped_preview).await;
    let scoped_digest = scoped_preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(scoped_preview["status"], "approval_required");
    let scoped_approval = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{scoped_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":scoped_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(scoped_approval.status(), StatusCode::OK);

    let scoped_work_plan = request(
        &workplans_app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Resource-scoped Policy changes after handoff"})),
    )
    .await;
    assert_eq!(scoped_work_plan.status(), StatusCode::CREATED);
    let scoped_work_plan = json_body(scoped_work_plan).await;
    let scoped_work_plan_id = Uuid::parse_str(scoped_work_plan["id"].as_str().unwrap()).unwrap();
    let scoped_assignment = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(scoped_assignment.status(), StatusCode::CREATED);
    let scoped_target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(scoped_target.status(), StatusCode::CREATED);
    let scoped_task = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "title":"Apply the Plan using only its Resource-scoped grant",
            "task_type":"automated",
            "task_kind":"general",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":scoped_plan_id,"plan_digest":scoped_digest}
        })),
    )
    .await;
    assert_eq!(scoped_task.status(), StatusCode::CREATED);
    let scoped_task = json_body(scoped_task).await;
    let scoped_task_id = Uuid::parse_str(scoped_task["id"].as_str().unwrap()).unwrap();
    let scoped_work_plan_plan = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(scoped_work_plan_plan.status(), StatusCode::OK);
    let scoped_work_plan_plan = json_body(scoped_work_plan_plan).await;
    let scoped_work_plan_start = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":scoped_work_plan_plan["version"],"reason":"start the Resource-scoped Policy boundary scenario"})),
    )
    .await;
    assert_eq!(scoped_work_plan_start.status(), StatusCode::OK);
    let scoped_enqueued = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{scoped_task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":scoped_task["version"]})),
    )
    .await;
    assert_eq!(scoped_enqueued.status(), StatusCode::ACCEPTED);
    let scoped_enqueued = json_body(scoped_enqueued).await;
    let scoped_job_id = Uuid::parse_str(scoped_enqueued["job_id"].as_str().unwrap()).unwrap();

    // The Resource-scoped allow passed the durable handoff checks. Revoke it
    // from the fake Adapter capability callback after handoff; the external
    // boundary must evaluate the same Resource scope again and fail closed.
    scoped_revoke_armed.store(true, Ordering::SeqCst);
    let scoped_worker = crate::jobs::JobWorker::new(
        db.clone(),
        registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create Resource-scoped Policy Job Worker");
    assert!(matches!(
        scoped_worker
            .run_once()
            .await
            .expect("execute the Resource-scoped Policy scenario"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
            if processed == scoped_job_id
    ));
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);
    assert_eq!(ownership_returned.load(Ordering::SeqCst), 0);

    let scoped_effect: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT effect FROM policy_rules WHERE tenant_id=$1 AND id=$2 AND resource_id=$3",
            vec![
                owner.tenant_id.into(),
                scoped_policy_rule.id.into(),
                resource_id.into(),
            ],
        ))
        .await
        .expect("read the revoked Resource-scoped Policy rule")
        .expect("Resource-scoped Policy rule remains present")
        .try_get_by("effect")
        .expect("decode Resource-scoped Policy effect");
    assert_eq!(scoped_effect, "deny");
    let scoped_boundary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job'",
            vec![owner.tenant_id.into(), scoped_plan_id.into()],
        ))
        .await
        .expect("read Resource-scoped Policy handoff and external-boundary state")
        .expect("Resource-scoped Policy Operation Run exists after handoff");
    assert_eq!(
        scoped_boundary
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !scoped_boundary
            .try_get_by::<bool, _>("run_external")
            .unwrap()
    );
    assert_eq!(
        scoped_boundary
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !scoped_boundary
            .try_get_by::<bool, _>("attempt_external")
            .unwrap()
    );
    assert_eq!(
        scoped_boundary
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );
    let scoped_remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource owner after scoped Policy rejection")
        .expect("Resource-scoped owner count row")
        .try_get_by("count")
        .expect("decode Resource-scoped owner count");
    assert_eq!(scoped_remaining_owners, 0);

    // A scoped deny overrides a global allow for this Resource, while the
    // same global grant remains valid for a tenant-wide Policy query.
    let restored_global_policy = auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: owner.principal_id,
            resource_id: None,
            action: "operations:apply".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("restore a global Apply Policy grant");
    policy_rule_id = restored_global_policy.id;
    assert!(
        !auth::authorize_principal(
            &db,
            owner.tenant_id,
            owner.principal_id,
            "user",
            false,
            "operations:apply",
            Some(resource_id),
        )
        .await
        .expect("evaluate scoped deny against global allow"),
        "a Resource-scoped deny must override a matching global allow"
    );
    assert!(
        auth::authorize_principal(
            &db,
            owner.tenant_id,
            owner.principal_id,
            "user",
            false,
            "operations:apply",
            None,
        )
        .await
        .expect("evaluate the global Apply grant without a Resource scope"),
        "a Resource-scoped deny must not deny a tenant-wide query"
    );
    assert!(
        auth::delete_policy_rule(&db, owner.tenant_id, scoped_policy_rule.id)
            .await
            .expect("remove the scoped deny before the remaining scenarios")
    );

    // Approval has no separate expiry timestamp. Its usability follows the
    // digest-bound Preview expiry, which must be checked again after handoff.
    let expiry_plan_response = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Preview expiry after Job handoff",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9020}
        })),
    )
    .await;
    assert_eq!(expiry_plan_response.status(), StatusCode::CREATED);
    let expiry_plan_response = json_body(expiry_plan_response).await;
    let expiry_plan_id = Uuid::parse_str(expiry_plan_response["id"].as_str().unwrap()).unwrap();
    let expiry_preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{expiry_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(expiry_preview.status(), StatusCode::OK);
    let expiry_preview = json_body(expiry_preview).await;
    let expiry_digest = expiry_preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(expiry_preview["status"], "approval_required");
    let expiry_approval = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{expiry_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":expiry_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(expiry_approval.status(), StatusCode::OK);
    let expiry_job_id = enqueue_operation_job(
        &workplans_app,
        &owner,
        resource_id,
        expiry_plan_id,
        &expiry_digest,
        "Expire an approved Preview after Job handoff",
    )
    .await;
    *expire_plan_target
        .lock()
        .expect("set the Plan whose Preview expires") = Some(expiry_plan_id);
    expire_plan_armed.store(true, Ordering::SeqCst);
    let expiry_worker = crate::jobs::JobWorker::new(
        db.clone(),
        registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create Preview expiry Job Worker");
    assert!(matches!(
        expiry_worker
            .run_once()
            .await
            .expect("execute the Preview expiry scenario"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
            if processed == expiry_job_id
    ));
    let expired_plan = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT expires_at<=clock_timestamp() AS expired,status FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), expiry_plan_id.into()],
        ))
        .await
        .expect("inspect the expired Operation Plan Preview")
        .expect("expired Operation Plan row");
    let is_expired: bool = expired_plan
        .try_get_by("expired")
        .expect("read expired Preview flag");
    let plan_status: String = expired_plan
        .try_get_by("status")
        .expect("read Plan state after Preview expiry");
    assert!(is_expired, "the test must expire the persisted Preview");
    assert_eq!(plan_status, "failed");
    let expiry_boundary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job'",
            vec![owner.tenant_id.into(), expiry_plan_id.into()],
        ))
        .await
        .expect("inspect expired Preview Job handoff state")
        .expect("expired Preview Operation Run exists");
    assert_eq!(
        expiry_boundary
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !expiry_boundary
            .try_get_by::<bool, _>("run_external")
            .unwrap()
    );
    assert_eq!(
        expiry_boundary
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !expiry_boundary
            .try_get_by::<bool, _>("attempt_external")
            .unwrap()
    );
    assert_eq!(
        expiry_boundary
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);
    let expiry_remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource ownership after Preview expiry rejection")
        .expect("Preview expiry Resource owner count row")
        .try_get_by("count")
        .expect("decode Preview expiry Resource owner count");
    assert_eq!(expiry_remaining_owners, 0);

    // Change the persisted Plan digest after handoff while leaving the old
    // digest-bound Approval row intact. The external boundary must reject the
    // stale Approval and must not dispatch Apply.
    let digest_plan_response = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Plan digest change after Job handoff",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9030}
        })),
    )
    .await;
    assert_eq!(digest_plan_response.status(), StatusCode::CREATED);
    let digest_plan_response = json_body(digest_plan_response).await;
    let digest_plan_id = Uuid::parse_str(digest_plan_response["id"].as_str().unwrap()).unwrap();
    let digest_preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{digest_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(digest_preview.status(), StatusCode::OK);
    let digest_preview = json_body(digest_preview).await;
    let original_plan_digest = digest_preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(digest_preview["status"], "approval_required");
    let digest_approval = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{digest_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":original_plan_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(digest_approval.status(), StatusCode::OK);
    let digest_job_id = enqueue_operation_job(
        &workplans_app,
        &owner,
        resource_id,
        digest_plan_id,
        &original_plan_digest,
        "Change an approved Plan digest after Job handoff",
    )
    .await;
    *change_plan_digest_target
        .lock()
        .expect("set the Plan whose digest changes") = Some(digest_plan_id);
    change_plan_digest_armed.store(true, Ordering::SeqCst);
    let digest_worker = crate::jobs::JobWorker::new(
        db.clone(),
        registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create Plan digest change Job Worker");
    assert!(matches!(
        digest_worker
            .run_once()
            .await
            .expect("execute the Plan digest change scenario"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
            if processed == digest_job_id
    ));
    let digest_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT plan_digest,status FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), digest_plan_id.into()],
        ))
        .await
        .expect("inspect changed Plan digest")
        .expect("changed Plan row");
    let changed_plan_digest: String = digest_state
        .try_get_by("plan_digest")
        .expect("read changed Plan digest");
    let changed_plan_status: String = digest_state
        .try_get_by("status")
        .expect("read Plan state after digest change");
    assert_ne!(changed_plan_digest, original_plan_digest);
    assert_eq!(changed_plan_status, "failed");
    let old_approval_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_approvals WHERE tenant_id=$1 AND plan_id=$2 AND plan_digest=$3 AND decision='approved'",
            vec![owner.tenant_id.into(), digest_plan_id.into(), original_plan_digest.into()],
        ))
        .await
        .expect("inspect the old Approval bound to the original digest")
        .expect("old Approval count row")
        .try_get_by("count")
        .expect("decode old Approval count");
    assert_eq!(old_approval_count, 1);
    let digest_boundary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job'",
            vec![owner.tenant_id.into(), digest_plan_id.into()],
        ))
        .await
        .expect("inspect Plan digest Job handoff state")
        .expect("Plan digest Operation Run exists");
    assert_eq!(
        digest_boundary
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !digest_boundary
            .try_get_by::<bool, _>("run_external")
            .unwrap()
    );
    assert_eq!(
        digest_boundary
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !digest_boundary
            .try_get_by::<bool, _>("attempt_external")
            .unwrap()
    );
    assert_eq!(
        digest_boundary
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);
    let digest_remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource ownership after Plan digest rejection")
        .expect("Plan digest Resource owner count row")
        .try_get_by("count")
        .expect("decode Plan digest Resource owner count");
    assert_eq!(digest_remaining_owners, 0);

    // Disable the selected Discovery Authorization after another durable
    // handoff. A current Resource / Adapter / target fingerprint alone is
    // insufficient: the authorization's enabled and config-change flags
    // must still permit this operation at the external-effect boundary.
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE policy_rules SET effect='allow' WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), policy_rule_id.into()],
    ))
    .await
    .expect("restore the Policy grant for the Discovery authorization scenario");
    let created_authorization_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Discovery Authorization disablement after handoff",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9003}
        })),
    )
    .await;
    assert_eq!(created_authorization_plan.status(), StatusCode::CREATED);
    let created_authorization_plan = json_body(created_authorization_plan).await;
    let authorization_plan_id =
        Uuid::parse_str(created_authorization_plan["id"].as_str().unwrap()).unwrap();
    let authorization_preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{authorization_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(authorization_preview.status(), StatusCode::OK);
    let authorization_preview = json_body(authorization_preview).await;
    let authorization_digest = authorization_preview["plan_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(authorization_preview["status"], "approval_required");
    let authorization_approved = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{authorization_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":authorization_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(authorization_approved.status(), StatusCode::OK);

    let authorization_work_plan = request(
        &workplans_app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Discovery Authorization disablement during Job handoff"})),
    )
    .await;
    assert_eq!(authorization_work_plan.status(), StatusCode::CREATED);
    let authorization_work_plan = json_body(authorization_work_plan).await;
    let authorization_work_plan_id =
        Uuid::parse_str(authorization_work_plan["id"].as_str().unwrap()).unwrap();
    let authorization_assignment = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{authorization_work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(authorization_assignment.status(), StatusCode::CREATED);
    let authorization_target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{authorization_work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(authorization_target.status(), StatusCode::CREATED);
    let authorization_task = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{authorization_work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "title":"Apply only while Discovery authorization remains enabled",
            "task_type":"automated",
            "task_kind":"general",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":authorization_plan_id,"plan_digest":authorization_digest}
        })),
    )
    .await;
    assert_eq!(authorization_task.status(), StatusCode::CREATED);
    let authorization_task = json_body(authorization_task).await;
    let authorization_task_id =
        Uuid::parse_str(authorization_task["id"].as_str().unwrap()).unwrap();
    let authorization_planned = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{authorization_work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(authorization_planned.status(), StatusCode::OK);
    let authorization_planned = json_body(authorization_planned).await;
    let authorization_started = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{authorization_work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":authorization_planned["version"],"reason":"start the controlled Discovery authorization scenario"})),
    )
    .await;
    assert_eq!(authorization_started.status(), StatusCode::OK);
    let authorization_enqueued = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{authorization_task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":authorization_task["version"]})),
    )
    .await;
    assert_eq!(authorization_enqueued.status(), StatusCode::ACCEPTED);
    let authorization_enqueued = json_body(authorization_enqueued).await;
    let authorization_job_id =
        Uuid::parse_str(authorization_enqueued["job_id"].as_str().unwrap()).unwrap();

    disable_authorization_armed.store(true, Ordering::SeqCst);
    let authorization_worker = crate::jobs::JobWorker::new(
        db.clone(),
        registry.clone(),
        crate::jobs::WorkerConfig::default(),
    )
    .expect("create Discovery Authorization disablement Job Worker");
    assert!(matches!(
        authorization_worker
            .run_once()
            .await
            .expect("execute the Discovery Authorization disablement scenario"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
            if processed == authorization_job_id
    ));
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);
    assert_eq!(ownership_returned.load(Ordering::SeqCst), 0);

    let authorization_enabled: bool = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT enabled FROM discovery_authorizations WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), authorization_id.into()],
        ))
        .await
        .expect("inspect Discovery Authorization after handoff")
        .expect("Discovery Authorization remains present")
        .try_get_by("enabled")
        .expect("decode Discovery Authorization enabled state");
    assert!(!authorization_enabled);
    let authorization_boundary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job'",
            vec![owner.tenant_id.into(), authorization_plan_id.into()],
        ))
        .await
        .expect("read Discovery Authorization external-boundary state")
        .expect("Discovery Authorization Operation Run exists");
    assert_eq!(
        authorization_boundary
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !authorization_boundary
            .try_get_by::<bool, _>("run_external")
            .unwrap()
    );
    assert_eq!(
        authorization_boundary
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !authorization_boundary
            .try_get_by::<bool, _>("attempt_external")
            .unwrap()
    );
    assert_eq!(
        authorization_boundary
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );
    let authorization_remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource owner after Discovery Authorization disablement")
        .expect("Discovery Authorization Resource owner count row")
        .try_get_by("count")
        .expect("decode Discovery Authorization Resource owner count");
    assert_eq!(authorization_remaining_owners, 0);

    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE discovery_authorizations SET enabled=true WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), authorization_id.into()],
    ))
    .await
    .expect("restore Discovery Authorization for the subsequent Principal scenario");

    // Repeat the same handoff with Principal disablement. The disabled_at
    // change is committed by the fake Adapter callback only after the Job has
    // durably handed the complete Resource set to its Operation Run.
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE policy_rules SET effect='allow' WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), policy_rule_id.into()],
    ))
    .await
    .expect("restore the Policy grant for the Principal-disablement scenario");
    let created_principal_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Principal disablement after handoff",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9002}
        })),
    )
    .await;
    assert_eq!(created_principal_plan.status(), StatusCode::CREATED);
    let created_principal_plan = json_body(created_principal_plan).await;
    let principal_plan_id =
        Uuid::parse_str(created_principal_plan["id"].as_str().unwrap()).unwrap();
    let principal_preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{principal_plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(principal_preview.status(), StatusCode::OK);
    let principal_preview = json_body(principal_preview).await;
    let principal_digest = principal_preview["plan_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(principal_preview["status"], "approval_required");
    let principal_approved = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{principal_plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":principal_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(principal_approved.status(), StatusCode::OK);

    let principal_work_plan = request(
        &workplans_app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Principal disablement during Job handoff"})),
    )
    .await;
    assert_eq!(principal_work_plan.status(), StatusCode::CREATED);
    let principal_work_plan = json_body(principal_work_plan).await;
    let principal_work_plan_id =
        Uuid::parse_str(principal_work_plan["id"].as_str().unwrap()).unwrap();
    let principal_assignment = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{principal_work_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(principal_assignment.status(), StatusCode::CREATED);
    let principal_target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{principal_work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(principal_target.status(), StatusCode::CREATED);
    let principal_task = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{principal_work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "title":"Apply the approved Plan after Principal disablement",
            "task_type":"automated",
            "task_kind":"general",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":principal_plan_id,"plan_digest":principal_digest}
        })),
    )
    .await;
    assert_eq!(principal_task.status(), StatusCode::CREATED);
    let principal_task = json_body(principal_task).await;
    let principal_task_id = Uuid::parse_str(principal_task["id"].as_str().unwrap()).unwrap();
    let principal_planned = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{principal_work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(principal_planned.status(), StatusCode::OK);
    let principal_planned = json_body(principal_planned).await;
    let principal_started = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{principal_work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":principal_planned["version"],"reason":"start the controlled Principal disablement scenario"})),
    )
    .await;
    assert_eq!(principal_started.status(), StatusCode::OK);
    let principal_enqueued = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{principal_task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":principal_task["version"]})),
    )
    .await;
    assert_eq!(principal_enqueued.status(), StatusCode::ACCEPTED);
    let principal_enqueued = json_body(principal_enqueued).await;
    let principal_job_id = Uuid::parse_str(principal_enqueued["job_id"].as_str().unwrap()).unwrap();

    disable_principal_armed.store(true, Ordering::SeqCst);
    let principal_worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create Principal disablement Job Worker");
    assert!(matches!(
        principal_worker
            .run_once()
            .await
            .expect("execute the Principal disablement scenario"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
            if processed == principal_job_id
    ));
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);
    assert_eq!(ownership_returned.load(Ordering::SeqCst), 0);

    let disabled_row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT disabled_at FROM local_users WHERE principal_id=$1",
            vec![owner.principal_id.into()],
        ))
        .await
        .expect("inspect the initiating Principal after handoff")
        .expect("initiating LocalUser remains present");
    let disabled_at: chrono::DateTime<Utc> = disabled_row
        .try_get_by("disabled_at")
        .expect("the initiating Principal was disabled after handoff");
    assert!(disabled_at <= Utc::now());

    let principal_boundary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status AS run_status,run.external_started_at IS NOT NULL AS run_external,attempt.status AS attempt_status,attempt.external_started_at IS NOT NULL AS attempt_external,job.status AS job_status \
             FROM operation_runs run JOIN jobs job ON job.tenant_id=run.tenant_id AND job.id=run.job_id \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=run.job_attempt_number \
             WHERE run.tenant_id=$1 AND run.plan_id=$2 AND run.execution_origin='job'",
            vec![owner.tenant_id.into(), principal_plan_id.into()],
        ))
        .await
        .expect("read Principal-disablement external-boundary state")
        .expect("Principal-disablement Operation Run exists");
    assert_eq!(
        principal_boundary
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !principal_boundary
            .try_get_by::<bool, _>("run_external")
            .unwrap()
    );
    assert_eq!(
        principal_boundary
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert!(
        !principal_boundary
            .try_get_by::<bool, _>("attempt_external")
            .unwrap()
    );
    assert_eq!(
        principal_boundary
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );

    let principal_remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource owner after Principal disablement")
        .expect("Principal-disablement Resource owner count row")
        .try_get_by("count")
        .expect("decode Principal-disablement Resource owner count");
    assert_eq!(principal_remaining_owners, 0);

    db.close()
        .await
        .expect("close Policy revocation integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable integration PostgreSQL database"]
async fn phase3_d2_job_phase_policy_revocation_after_handoff_blocks_phase_boundary() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Job phase Policy revocation integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "job-phase-policy-owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "job-phase-policy-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let removed_global_phase_grants = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND resource_id IS NULL AND action IN ('devices:backup','operations:verify','operations:rollback') AND effect='allow'",
            vec![owner.tenant_id.into(), owner.principal_id.into()],
        ))
        .await
        .expect("remove global Backup, Verify, and Rollback grants");
    assert_eq!(
        removed_global_phase_grants.rows_affected(),
        3,
        "each phase must depend on its matching Resource-scoped Allow"
    );

    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'job-phase-policy-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Job phase Policy Discovery source");

    let cases = [
        (
            "backup",
            "devices:backup",
            PhasePolicyRevocationPoint::BeforeCapabilities,
            false,
            "failed",
            "apply",
            "apply",
            "failed",
            false,
            0usize,
            0usize,
            0usize,
            0usize,
        ),
        (
            "verify",
            "operations:verify",
            PhasePolicyRevocationPoint::AfterApply,
            false,
            "indeterminate",
            "verify",
            "apply",
            "succeeded",
            true,
            1usize,
            0usize,
            0usize,
            1usize,
        ),
        (
            "rollback",
            "operations:rollback",
            PhasePolicyRevocationPoint::AfterVerify,
            true,
            "indeterminate",
            "rollback",
            "verify",
            "failed",
            true,
            1usize,
            1usize,
            0usize,
            1usize,
        ),
    ];

    for (
        case_name,
        revoked_action,
        revocation_point,
        verify_fails,
        expected_job_status,
        blocked_phase,
        expected_last_phase,
        expected_last_run_status,
        expected_last_run_external,
        expected_apply_calls,
        expected_verify_calls,
        expected_rollback_calls,
        expected_backup_count,
    ) in cases
    {
        let resource_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                resource_id.into(),
                owner.tenant_id.into(),
                format!("job-phase-policy-{case_name}-resource").into(),
            ],
        ))
        .await
        .unwrap_or_else(|error| panic!("create {case_name} Resource: {error}"));

        let authorization_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
            vec![
                authorization_id.into(),
                owner.tenant_id.into(),
                source_id.into(),
                resource_id.into(),
                json!({"endpoint":format!("192.0.2.{}",150+cases.iter().position(|item| item.0 == case_name).unwrap())}).into(),
                owner.principal_id.into(),
            ],
        ))
        .await
        .unwrap_or_else(|error| panic!("create {case_name} Discovery authorization: {error}"));

        let mut revoked_policy_rule_id = None;
        for action in ["devices:backup", "operations:verify", "operations:rollback"] {
            auth::create_policy_rule(
                &db,
                owner.tenant_id,
                CreatePolicyRule {
                    principal_id: owner.principal_id,
                    resource_id: Some(resource_id),
                    action: action.into(),
                    effect: "allow".into(),
                },
            )
            .await
            .unwrap_or_else(|error| panic!("grant Resource-scoped {action}: {error}"));
            if action == revoked_action {
                revoked_policy_rule_id = Some(
                    db.query_one_raw(Statement::from_sql_and_values(
                        DatabaseBackend::Postgres,
                        "SELECT id FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND resource_id=$3 AND action=$4 AND effect='allow' ORDER BY created_at DESC LIMIT 1",
                        vec![
                            owner.tenant_id.into(),
                            owner.principal_id.into(),
                            resource_id.into(),
                            action.into(),
                        ],
                    ))
                    .await
                    .expect("find the exact Resource-scoped phase Policy grant")
                    .expect("Resource-scoped phase Policy grant exists")
                    .try_get_by("id")
                    .expect("decode Resource-scoped phase Policy rule ID"),
                );
            }
        }
        let revoked_policy_rule_id =
            revoked_policy_rule_id.expect("the selected phase Allow rule was created");

        let revocation_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bridge = Arc::new(FakeOperationsBridge {
            db: db.clone(),
            apply_calls: Arc::new(AtomicUsize::new(0)),
            verify_calls: Arc::new(AtomicUsize::new(0)),
            rollback_calls: Arc::new(AtomicUsize::new(0)),
            apply_gate: None,
            revoke_policy_before_next_capabilities: None,
            revoke_resource_policy_before_next_capabilities: None,
            expire_plan_before_next_capabilities: None,
            change_plan_digest_before_next_capabilities: None,
            disable_principal_before_next_capabilities: None,
            disable_discovery_authorization_before_next_capabilities: None,
            pause_precondition_once: None,
            phase_policy_revocation: Some((
                revocation_point,
                revoked_policy_rule_id,
                resource_id,
                revoked_action.into(),
                revocation_armed.clone(),
            )),
            verify_fails,
            rollback_fails: false,
        });

        let operations_app = httpapi::router_with_components(
            db.clone(),
            adapters::default_registry(),
            None,
            bridge.clone(),
        );
        let created_plan = request(
            &operations_app,
            Method::POST,
            "/api/v1/operations/plans",
            Some(&owner.token),
            Some(json!({
                "title":format!("Post-handoff {revoked_action} revocation"),
                "operation":"configure-interface",
                "adapter_id":"fake-operations",
                "resource_ids":[resource_id],
                "authorization_ids":{resource_id.to_string():authorization_id},
                "desired_state":{"interface":"eth0","mtu":9200}
            })),
        )
        .await;
        assert_eq!(created_plan.status(), StatusCode::CREATED);
        let created_plan = json_body(created_plan).await;
        let plan_id = Uuid::parse_str(created_plan["id"].as_str().unwrap()).unwrap();
        let preview = request(
            &operations_app,
            Method::POST,
            &format!("/api/v1/operations/plans/{plan_id}/preview"),
            Some(&owner.token),
            None,
        )
        .await;
        assert_eq!(preview.status(), StatusCode::OK);
        let preview = json_body(preview).await;
        let plan_digest = preview["plan_digest"].as_str().unwrap().to_owned();
        assert_eq!(preview["status"], "approval_required");
        let approved = request(
            &operations_app,
            Method::POST,
            &format!("/api/v1/operations/plans/{plan_id}/approvals"),
            Some(&approver.token),
            Some(json!({"plan_digest":plan_digest,"decision":"approved"})),
        )
        .await;
        assert_eq!(approved.status(), StatusCode::OK);

        let ownership_returned = Arc::new(AtomicUsize::new(0));
        let mut registry = crate::jobs::JobRegistry::new();
        registry
            .register(
                "general",
                crate::jobs::JobRetrySafety::NonReplayable,
                ApplyOperationsJobHandler {
                    db: db.clone(),
                    bridge: bridge.clone(),
                    resource_ids: vec![resource_id],
                    ownership_returned: ownership_returned.clone(),
                    force_handoff_rollback_once: false,
                    compete_first_handoff: false,
                    handoff_gate: None,
                },
            )
            .expect("register the phase Policy revocation Job handler");
        let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
        let job_id = enqueue_operation_job(
            &workplans_app,
            &owner,
            resource_id,
            plan_id,
            &plan_digest,
            &format!("Test post-handoff {revoked_action} revocation"),
        )
        .await;

        // The exact scoped Allow is deleted only after the durable handoff.
        // Backup is revoked immediately before its first external boundary;
        // Verify and Rollback are revoked from the preceding successful phase.
        revocation_armed.store(true, Ordering::SeqCst);
        let worker =
            crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
                .expect("create phase Policy revocation Job Worker");
        let tick = worker
            .run_once()
            .await
            .unwrap_or_else(|error| panic!("run {case_name} phase Policy revocation Job: {error}"));
        assert!(
            matches!(
                tick,
                crate::jobs::WorkerTick::Processed { job_id: processed, status }
                    if processed == job_id && status == expected_job_status
            ),
            "unexpected {case_name} Job result: {tick:?}"
        );

        assert_eq!(
            bridge.apply_calls.load(Ordering::SeqCst),
            expected_apply_calls
        );
        assert_eq!(
            bridge.verify_calls.load(Ordering::SeqCst),
            expected_verify_calls
        );
        assert_eq!(
            bridge.rollback_calls.load(Ordering::SeqCst),
            expected_rollback_calls
        );
        assert_eq!(
            ownership_returned.load(Ordering::SeqCst),
            expected_apply_calls + expected_verify_calls,
            "each completed earlier phase must return the complete Resource owner set to the Job"
        );

        let backups: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM device_config_backups WHERE tenant_id=$1 AND resource_id=$2",
                vec![owner.tenant_id.into(), resource_id.into()],
            ))
            .await
            .expect("inspect phase revocation backup side effects")
            .expect("backup count row")
            .try_get_by("count")
            .expect("decode backup count");
        assert_eq!(backups, expected_backup_count as i64);

        let blocked_phase_runs: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND phase=$3",
                vec![owner.tenant_id.into(), plan_id.into(), blocked_phase.into()],
            ))
            .await
            .expect("inspect blocked phase Run count")
            .expect("blocked phase Run count row")
            .try_get_by("count")
            .expect("decode blocked phase Run count");
        if blocked_phase == "apply" {
            assert_eq!(blocked_phase_runs, 1);
        } else {
            assert_eq!(
                blocked_phase_runs, 0,
                "revoked {revoked_action} must prevent creation of its phase Run"
            );
        }
        let latest_run = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT phase,status,external_started_at IS NOT NULL AS external_started FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 ORDER BY started_at DESC LIMIT 1",
                vec![owner.tenant_id.into(), plan_id.into()],
            ))
            .await
            .expect("inspect latest Operation Run after phase revocation")
            .expect("the preceding or blocked phase Run exists");
        assert_eq!(
            latest_run.try_get_by::<String, _>("phase").unwrap(),
            expected_last_phase
        );
        assert_eq!(
            latest_run.try_get_by::<String, _>("status").unwrap(),
            expected_last_run_status
        );
        assert_eq!(
            latest_run
                .try_get_by::<bool, _>("external_started")
                .unwrap(),
            expected_last_run_external,
            "the revoked phase must not cross its external-start boundary"
        );

        let attempt = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status,external_started_at IS NOT NULL AS external_started FROM job_attempts WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1",
                vec![owner.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("inspect phase revocation Job Attempt")
            .expect("phase revocation Job Attempt exists");
        assert_eq!(
            attempt.try_get_by::<String, _>("status").unwrap(),
            if expected_job_status == "failed" {
                "failed"
            } else {
                "indeterminate"
            }
        );
        assert_eq!(
            attempt.try_get_by::<bool, _>("external_started").unwrap(),
            expected_job_status == "indeterminate"
        );

        let owners: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='job' AND job_id=$3 AND state='indeterminate'",
                vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
            ))
            .await
            .expect("inspect phase revocation Resource fencing")
            .expect("Resource owner count row")
            .try_get_by("count")
            .expect("decode Resource owner count");
        assert_eq!(
            owners,
            if expected_job_status == "indeterminate" {
                1
            } else {
                0
            },
            "known-safe failure releases the Resource; earlier external effects keep it fenced"
        );

        let revoked_allows: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM policy_rules WHERE tenant_id=$1 AND id=$2 AND resource_id=$3 AND action=$4 AND effect='allow'",
                vec![
                    owner.tenant_id.into(),
                    revoked_policy_rule_id.into(),
                    resource_id.into(),
                    revoked_action.into(),
                ],
            ))
            .await
            .expect("inspect deleted Resource-scoped phase Allow")
            .expect("revoked phase Allow count row")
            .try_get_by("count")
            .expect("decode revoked phase Allow count");
        assert_eq!(revoked_allows, 0);
    }

    db.close()
        .await
        .expect("close Job phase Policy revocation integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable integration PostgreSQL database"]
async fn phase3_d2_job_policy_revocation_while_waiting_for_resource_lock_blocks_handoff() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Resource-lock Policy race integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "resource-lock-policy-owner").await;
    let approver =
        create_identity(&db, Some(owner.tenant_id), "resource-lock-policy-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','resource-lock-policy-race')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create Resource for Policy lock-wait race");
    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'resource-lock-policy-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Discovery source for Policy lock-wait race");
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!({"endpoint":"192.0.2.199"}).into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create Discovery authorization for Policy lock-wait race");

    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        bridge.clone(),
    );
    let created_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Policy revoked while waiting for Resource lock",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9300}
        })),
    )
    .await;
    assert_eq!(created_plan.status(), StatusCode::CREATED);
    let created_plan = json_body(created_plan).await;
    let plan_id = Uuid::parse_str(created_plan["id"].as_str().unwrap()).unwrap();
    let preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(preview.status(), StatusCode::OK);
    let preview = json_body(preview).await;
    let plan_digest = preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(preview["status"], "approval_required");
    let approved = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":plan_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::OK);

    let policy_rule_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND action='operations:apply' AND resource_id IS NULL AND effect='allow' ORDER BY created_at LIMIT 1",
            vec![owner.tenant_id.into(), owner.principal_id.into()],
        ))
        .await
        .expect("find the exact global Apply grant for the lock-wait race")
        .expect("global Apply grant exists")
        .try_get_by("id")
        .expect("decode global Apply grant ID");

    let ownership_returned = Arc::new(AtomicUsize::new(0));
    let handoff_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ApplyOperationsJobHandler {
                db: db.clone(),
                bridge: bridge.clone(),
                resource_ids: vec![resource_id],
                ownership_returned,
                force_handoff_rollback_once: false,
                compete_first_handoff: false,
                handoff_gate: Some(handoff_gate.clone()),
            },
        )
        .expect("register Resource-lock Policy race Job handler");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let job_id = enqueue_operation_job(
        &workplans_app,
        &owner,
        resource_id,
        plan_id,
        &plan_digest,
        "Policy lock-wait revocation Job",
    )
    .await;

    let handler_ready = handoff_gate.started.notified();
    let worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create Resource-lock Policy race Job Worker");
    let worker_task = tokio::spawn(async move { worker.run_once().await });
    tokio::time::timeout(Duration::from_secs(5), handler_ready)
        .await
        .expect("Job handler must reserve the Resource before the handoff gate");

    // The handler has committed Job ownership but is paused immediately
    // before apply_plan_for_job. Hold the Resource row so the handoff checks
    // Policy, then waits on the lock before its ownership transfer.
    let resource_locker = db
        .begin()
        .await
        .expect("begin external Resource row lock transaction");
    let locked_resource = resource_locker
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("lock the target Resource row");
    assert!(locked_resource.is_some());
    handoff_gate.release.notify_one();

    let mut waiting_for_resource_lock = false;
    for _ in 0..200 {
        let waiters: i64 = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM pg_stat_activity \
                 WHERE datname=current_database() AND pid<>pg_backend_pid() \
                   AND state='active' AND wait_event_type='Lock' \
                   AND query ILIKE '%FROM resources%' AND query ILIKE '%FOR UPDATE%'",
            ))
            .await
            .expect("inspect PostgreSQL Resource lock waiters")
            .expect("Resource lock waiter count row")
            .try_get_by("count")
            .expect("decode Resource lock waiter count");
        if waiters > 0 {
            waiting_for_resource_lock = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        waiting_for_resource_lock,
        "Job-to-Operation handoff must reach and wait on the locked Resource row"
    );

    // This transaction uses the same exclusive Principal lock as the Policy
    // API. It must be able to commit while the handoff is still waiting for
    // the Resource, because execution has not yet acquired its shared lock.
    let policy_mutation = db
        .begin()
        .await
        .expect("begin concurrent Policy revocation transaction");
    assert!(
        auth::delete_policy_rule(&policy_mutation, owner.tenant_id, policy_rule_id)
            .await
            .expect("revoke global Apply grant during Resource lock wait")
    );
    policy_mutation
        .commit()
        .await
        .expect("commit Policy revocation while handoff waits");
    resource_locker
        .commit()
        .await
        .expect("release Resource row lock after Policy revocation");

    let tick = tokio::time::timeout(Duration::from_secs(10), worker_task)
        .await
        .expect("Job Worker must finish after the Resource lock is released")
        .expect("join Resource-lock Policy race Job Worker")
        .expect("execute Resource-lock Policy race Job Worker");
    assert!(
        matches!(
            tick,
            crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
                if processed == job_id
        ),
        "revoked Apply authority must fail the Job before handoff: {tick:?}"
    );

    let persisted_runs: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND job_id=$3",
            vec![owner.tenant_id.into(), plan_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Operation Runs after lock-wait revocation")
        .expect("Operation Run count row")
        .try_get_by("count")
        .expect("decode Operation Run count");
    assert_eq!(
        persisted_runs, 0,
        "stale authority must not complete handoff"
    );
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);

    let backups: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM device_config_backups WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Backup side effects after lock-wait revocation")
        .expect("Backup count row")
        .try_get_by("count")
        .expect("decode Backup count");
    assert_eq!(
        backups, 0,
        "no Adapter Backup may run after Policy revocation"
    );

    let attempt = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status,external_started_at FROM job_attempts WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Job Attempt after lock-wait revocation")
        .expect("Job Attempt exists");
    assert_eq!(attempt.try_get_by::<String, _>("status").unwrap(), "failed");
    assert!(
        attempt
            .try_get_by::<Option<chrono::DateTime<Utc>>, _>("external_started_at")
            .unwrap()
            .is_none()
    );

    let owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3 AND state IN ('active','indeterminate')",
            vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Job Resource ownership after lock-wait revocation")
        .expect("Job Resource ownership count row")
        .try_get_by("count")
        .expect("decode Job Resource ownership count");
    assert_eq!(owners, 0, "safe pre-handoff failure releases Job ownership");

    db.close()
        .await
        .expect("close Resource-lock Policy race integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable integration PostgreSQL database"]
async fn phase3_d2_job_policy_revocation_while_execution_waits_for_resource_lock_blocks_external_start()
 {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect execution-lock Policy race integration database");
    Migrator::up(&db, None)
        .await
        .expect("apply current Marron schema");

    let owner = create_identity(&db, None, "execution-lock-policy-owner").await;
    let approver =
        create_identity(&db, Some(owner.tenant_id), "execution-lock-policy-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "jobs:read",
        "jobs:execute",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','execution-lock-policy-race')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create Resource for execution Policy lock-wait race");
    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'execution-lock-policy-source','fake-operations',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Discovery source for execution Policy lock-wait race");
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'fake-operations','[]'::jsonb,'[]'::jsonb,$5,true,true,true,$6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!({"endpoint":"192.0.2.198"}).into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create Discovery authorization for execution Policy lock-wait race");

    let precondition_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let precondition_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: Some((precondition_armed.clone(), precondition_gate.clone())),
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let operations_app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        bridge.clone(),
    );
    let created_plan = request(
        &operations_app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title":"Policy revoked while execution waits for Resource lock",
            "operation":"configure-interface",
            "adapter_id":"fake-operations",
            "resource_ids":[resource_id],
            "authorization_ids":{resource_id.to_string():authorization_id},
            "desired_state":{"interface":"eth0","mtu":9400}
        })),
    )
    .await;
    assert_eq!(created_plan.status(), StatusCode::CREATED);
    let created_plan = json_body(created_plan).await;
    let plan_id = Uuid::parse_str(created_plan["id"].as_str().unwrap()).unwrap();
    let preview = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(preview.status(), StatusCode::OK);
    let preview = json_body(preview).await;
    let plan_digest = preview["plan_digest"].as_str().unwrap().to_owned();
    assert_eq!(preview["status"], "approval_required");
    let approved = request(
        &operations_app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest":plan_digest,"decision":"approved"})),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::OK);

    let policy_rule_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND action='operations:apply' AND resource_id IS NULL AND effect='allow' ORDER BY created_at LIMIT 1",
            vec![owner.tenant_id.into(), owner.principal_id.into()],
        ))
        .await
        .expect("find global Apply grant for execution lock-wait race")
        .expect("global Apply grant exists")
        .try_get_by("id")
        .expect("decode global Apply grant ID");

    let ownership_returned = Arc::new(AtomicUsize::new(0));
    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            ApplyOperationsJobHandler {
                db: db.clone(),
                bridge: bridge.clone(),
                resource_ids: vec![resource_id],
                ownership_returned,
                force_handoff_rollback_once: false,
                compete_first_handoff: false,
                handoff_gate: None,
            },
        )
        .expect("register execution-lock Policy race Job handler");
    let workplans_app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let job_id = enqueue_operation_job(
        &workplans_app,
        &owner,
        resource_id,
        plan_id,
        &plan_digest,
        "Execution lock-wait revocation Job",
    )
    .await;

    precondition_armed.store(true, Ordering::SeqCst);
    let precondition_ready = precondition_gate.started.notified();
    let worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create execution-lock Policy race Job Worker");
    let worker_task = tokio::spawn(async move { worker.run_once().await });
    tokio::time::timeout(Duration::from_secs(10), precondition_ready)
        .await
        .expect("Job Apply must complete handoff and pause during device precondition read");

    let resource_locker = db
        .begin()
        .await
        .expect("begin external Resource lock before execution authority revalidation");
    let locked_resource = resource_locker
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("lock Resource before execution authority revalidation");
    assert!(locked_resource.is_some());
    precondition_gate.release.notify_one();

    let mut waiting_for_resource_lock = false;
    for _ in 0..200 {
        let waiters: i64 = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM pg_stat_activity \
                 WHERE datname=current_database() AND pid<>pg_backend_pid() \
                   AND state='active' AND wait_event_type='Lock' \
                   AND query ILIKE '%FROM resources%' AND query ILIKE '%FOR UPDATE%'",
            ))
            .await
            .expect("inspect PostgreSQL execution Resource lock waiters")
            .expect("execution Resource lock waiter count row")
            .try_get_by("count")
            .expect("decode execution Resource lock waiter count");
        if waiters > 0 {
            waiting_for_resource_lock = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        waiting_for_resource_lock,
        "external-boundary authority revalidation must wait on the locked Resource"
    );

    let policy_mutation = db
        .begin()
        .await
        .expect("begin Policy revocation while execution waits on Resource");
    assert!(
        auth::delete_policy_rule(&policy_mutation, owner.tenant_id, policy_rule_id)
            .await
            .expect("revoke Apply grant while external-boundary validation waits")
    );
    policy_mutation
        .commit()
        .await
        .expect("commit Policy revocation while external-boundary validation waits");
    resource_locker
        .commit()
        .await
        .expect("release Resource row after execution Policy revocation");

    let tick = tokio::time::timeout(Duration::from_secs(10), worker_task)
        .await
        .expect("Job Worker must finish after execution Resource lock is released")
        .expect("join execution-lock Policy race Job Worker")
        .expect("execute execution-lock Policy race Job Worker");
    assert!(
        matches!(
            tick,
            crate::jobs::WorkerTick::Processed { job_id: processed, status: "failed" }
                if processed == job_id
        ),
        "revoked Apply authority must block before Backup and external start: {tick:?}"
    );

    let run = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status,external_started_at FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND job_id=$3 AND phase='apply'",
            vec![owner.tenant_id.into(), plan_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect handed-off Operation Run after execution Policy revocation")
        .expect("Job handoff must have created an Operation Run before precondition pause");
    assert_eq!(run.try_get_by::<String, _>("status").unwrap(), "failed");
    assert!(
        run.try_get_by::<Option<chrono::DateTime<Utc>>, _>("external_started_at")
            .unwrap()
            .is_none()
    );
    assert_eq!(bridge.apply_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.verify_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.rollback_calls.load(Ordering::SeqCst), 0);

    let backups: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM device_config_backups WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Backup side effects after execution Policy revocation")
        .expect("Backup count row")
        .try_get_by("count")
        .expect("decode Backup count");
    assert_eq!(
        backups, 0,
        "Backup must not run after Apply authority is revoked"
    );

    let attempt = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status,external_started_at FROM job_attempts WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Job Attempt after execution Policy revocation")
        .expect("Job Attempt exists");
    assert_eq!(attempt.try_get_by::<String, _>("status").unwrap(), "failed");
    assert!(
        attempt
            .try_get_by::<Option<chrono::DateTime<Utc>>, _>("external_started_at")
            .unwrap()
            .is_none()
    );

    let remaining_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND state IN ('active','indeterminate')",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect Resource ownership after execution Policy revocation")
        .expect("remaining Resource owner count row")
        .try_get_by("count")
        .expect("decode remaining Resource owner count");
    assert_eq!(
        remaining_owners, 0,
        "known-safe pre-effect failure releases ownership"
    );

    db.close()
        .await
        .expect("close execution-lock Policy race integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase2_operations_http_api_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Operations integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all Marron migrations");

    let owner = create_identity(&db, None, "owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id, tenant_id, kind, name) VALUES ($1, $2, 'server', 'operations-test-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create Operations integration Resource");

    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id, tenant_id, name, driver, created_by_principal_id) VALUES ($1, $2, 'operations-integration-source', 'fake-operations', $3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Operations integration Discovery source");
    let authorization_id = Uuid::new_v4();
    let original_target = json!({"endpoint": "192.0.2.10"});
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id, tenant_id, source_id, resource_id, adapter_id, protocols, capabilities, target, read_allowed, config_change_allowed, enabled, created_by_principal_id) VALUES ($1, $2, $3, $4, 'fake-operations', '[]'::jsonb, '[]'::jsonb, $5, true, true, true, $6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            original_target.clone().into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create Resource-scoped Discovery authorization");

    let apply_calls = Arc::new(AtomicUsize::new(0));
    let verify_calls = Arc::new(AtomicUsize::new(0));
    let rollback_calls = Arc::new(AtomicUsize::new(0));
    let bridge = Arc::new(FakeOperationsBridge {
        db: db.clone(),
        apply_calls: apply_calls.clone(),
        verify_calls: verify_calls.clone(),
        rollback_calls: rollback_calls.clone(),
        apply_gate: None,
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    });
    let app = httpapi::router_with_components(
        db.clone(),
        adapters::default_registry(),
        None,
        bridge.clone(),
    );

    let response = request(
        &app,
        Method::POST,
        "/api/v1/operations/plans",
        Some(&owner.token),
        Some(json!({
            "title": "Integration MTU change",
            "operation": "configure-interface",
            "adapter_id": "fake-operations",
            "resource_ids": [resource_id],
            "authorization_ids": {(resource_id.to_string()): authorization_id},
            "desired_state": {"interface": "eth0", "mtu": 9000}
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = json_body(response).await;
    let plan_id = created["id"].as_str().expect("created plan id");
    assert_eq!(created["status"], "draft");

    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let preview = json_body(response).await;
    let mut digest = preview["plan_digest"]
        .as_str()
        .expect("preview digest")
        .to_owned();
    assert_eq!(preview["status"], "approval_required");
    assert_eq!(preview["backup_supported"], true);
    assert_eq!(preview["rollback_supported"], true);
    assert_eq!(preview["steps"].as_array().unwrap().len(), 1);

    // A creator cannot approve their own high-risk plan.
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest, "decision": "approved"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // A distinct principal in the same tenant can approve the exact digest.
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest": digest, "decision": "approved"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let approved = json_body(response).await;
    assert_eq!(approved["status"], "approved");
    assert_eq!(approved["approvals"].as_array().unwrap().len(), 1);

    // An authorization retargeted after approval no longer matches the
    // fingerprint included in the Plan digest and must not reach Apply.
    let retargeted_target = json!({"endpoint": "192.0.2.99"});
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE discovery_authorizations SET target = $1 WHERE tenant_id = $2 AND id = $3",
        vec![
            retargeted_target.clone().into(),
            owner.tenant_id.into(),
            authorization_id.into(),
        ],
    ))
    .await
    .expect("retarget Discovery authorization after Preview");
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/apply"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(
        json_body(response)
            .await
            .to_string()
            .contains("target changed after Preview")
    );
    assert_eq!(
        apply_calls.load(Ordering::SeqCst),
        0,
        "retargeted Apply must not reach the Adapter bridge"
    );

    // A new Preview pins the newly selected target and requires a fresh
    // approval of the new digest before Apply can proceed.
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let refreshed_preview = json_body(response).await;
    digest = refreshed_preview["plan_digest"]
        .as_str()
        .expect("refreshed preview digest")
        .to_owned();
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        Some(&approver.token),
        Some(json!({"plan_digest": digest, "decision": "approved"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/apply"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let applied = json_body(response).await;
    assert_eq!(applied["plan"]["status"], "applied");
    assert_eq!(applied["run"]["phase"], "apply");
    assert_eq!(applied["run"]["status"], "succeeded");
    assert_eq!(apply_calls.load(Ordering::SeqCst), 1);
    assert!(
        !applied.to_string().contains("backup-payload-must-not-leak"),
        "raw backup payloads must not be serialized into operation responses"
    );

    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE discovery_authorizations SET target = $1 WHERE tenant_id = $2 AND id = $3",
        vec![
            original_target.clone().into(),
            owner.tenant_id.into(),
            authorization_id.into(),
        ],
    ))
    .await
    .expect("change Discovery target after Apply");

    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/verify"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        verify_calls.load(Ordering::SeqCst),
        0,
        "retargeted Verify must not reach the Adapter bridge"
    );

    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE discovery_authorizations SET target = $1 WHERE tenant_id = $2 AND id = $3",
        vec![
            retargeted_target.clone().into(),
            owner.tenant_id.into(),
            authorization_id.into(),
        ],
    ))
    .await
    .expect("restore pinned Discovery target before Verify");
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/verify"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(verify_calls.load(Ordering::SeqCst), 1);
    let verified = json_body(response).await;
    assert_eq!(verified["plan"]["status"], "verified");
    assert_eq!(verified["run"]["phase"], "verify");
    assert_eq!(verified["run"]["status"], "succeeded");

    // A successfully verified change remains explicitly reversible while its
    // preview digest and complete pre-change backup are still available.
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE discovery_authorizations SET target = $1 WHERE tenant_id = $2 AND id = $3",
        vec![
            original_target.clone().into(),
            owner.tenant_id.into(),
            authorization_id.into(),
        ],
    ))
    .await
    .expect("change Discovery target before Rollback");
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/rollback"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        rollback_calls.load(Ordering::SeqCst),
        0,
        "retargeted Rollback must not reach the Adapter bridge"
    );

    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE discovery_authorizations SET target = $1 WHERE tenant_id = $2 AND id = $3",
        vec![
            retargeted_target.clone().into(),
            owner.tenant_id.into(),
            authorization_id.into(),
        ],
    ))
    .await
    .expect("restore pinned Discovery target before Rollback");
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/plans/{plan_id}/rollback"),
        Some(&owner.token),
        Some(json!({"plan_digest": digest})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(rollback_calls.load(Ordering::SeqCst), 1);
    let rolled_back = json_body(response).await;
    assert_eq!(rolled_back["plan"]["status"], "rolled_back");
    assert_eq!(rolled_back["run"]["phase"], "rollback");
    assert_eq!(rolled_back["run"]["status"], "succeeded");

    // Prepare a second approved Plan while the Resource is unprotected. Hold
    // the Resource row lock, let Apply pass its preflight evaluator and block
    // at that row, then insert a legacy Protection row in the holding
    // transaction. The final in-transaction evaluator must observe it.
    let race_plan = operations::create_plan(
        &db,
        owner.tenant_id,
        owner.principal_id,
        CreatePlan {
            title: "Protection wins the Resource lock".into(),
            operation: "configure-interface".into(),
            adapter_id: "fake-operations".into(),
            resource_ids: vec![resource_id],
            authorization_ids: [(resource_id, authorization_id)].into(),
            desired_state: json!({"interface":"eth0","mtu":9100}),
        },
    )
    .await
    .expect("create race test Operation Plan");
    let race_preview = operations::preview_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        race_plan.plan.id,
    )
    .await
    .expect("preview race test Operation Plan");
    assert!(race_preview.plan.approval_required);
    let race_digest = race_preview
        .plan
        .plan_digest
        .clone()
        .expect("race test Plan digest");
    operations::approve_plan(
        &db,
        owner.tenant_id,
        approver.principal_id,
        race_plan.plan.id,
        ApprovePlan {
            plan_digest: race_digest.clone(),
            decision: "approved".into(),
            comment: Some("approve deterministic Resource lock race".into()),
        },
    )
    .await
    .expect("approve race test Operation Plan");

    let race_protection_id = Uuid::new_v4();
    let protection_first_tx = db.begin().await.expect("begin Protection-first race");
    protection_first_tx
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("lock Resource before competing Apply");
    let apply_calls_before_protection_wins = apply_calls.load(Ordering::SeqCst);
    let apply_waiting = {
        let db = db.clone();
        let bridge = bridge.clone();
        let tenant_id = owner.tenant_id;
        let principal_id = owner.principal_id;
        let plan_id = race_plan.plan.id;
        let plan_digest = race_digest.clone();
        tokio::spawn(async move {
            operations::apply_plan(
                &db,
                bridge.as_ref(),
                tenant_id,
                principal_id,
                plan_id,
                ExecutePlan { plan_digest },
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting = db
                .query_one_raw(Statement::from_string(
                    DatabaseBackend::Postgres,
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE datname=current_database() AND wait_event_type='Lock' \
                       AND query ILIKE '%FROM resources%' \
                       AND cardinality(pg_blocking_pids(pid)) > 0) AS waiting"
                        .to_owned(),
                ))
                .await
                .expect("inspect Apply waiting for the Resource row")
                .expect("Resource lock wait inspection row");
            let is_waiting: bool = waiting
                .try_get_by("waiting")
                .expect("read Resource lock wait state");
            if is_waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Apply reaches the Resource lock while Protection owns it");
    protection_first_tx
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resource_protections \
             (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id) \
             VALUES ($1,$2,$3,'human_work','wins Resource serialization gate',$4)",
            vec![
                race_protection_id.into(),
                owner.tenant_id.into(),
                resource_id.into(),
                owner.principal_id.into(),
            ],
        ))
        .await
        .expect("create and mirror Protection while holding the Resource lock");
    protection_first_tx
        .commit()
        .await
        .expect("commit Protection before the waiting Apply proceeds");
    let protection_first_result = apply_waiting
        .await
        .expect("join Apply after Protection acquired the gate");
    assert!(
        matches!(
            protection_first_result,
            Err(OperationsError::Protected(_, _))
        ),
        "Apply must re-evaluate Protection after it acquires the Resource lock"
    );
    assert_eq!(
        apply_calls.load(Ordering::SeqCst),
        apply_calls_before_protection_wins,
        "a Protection winner must prevent all Adapter execution"
    );
    assert!(
        operations::release_protection(
            &db,
            owner.tenant_id,
            owner.principal_id,
            race_protection_id,
        )
        .await
        .expect("release Protection after the serialization race")
    );

    // Reverse the lock order. Apply creates its persisted Resource execution
    // lock before entering the gated Adapter call; a concurrent Protection
    // request must then fail before it can be committed.
    let reverse_plan = operations::create_plan(
        &db,
        owner.tenant_id,
        owner.principal_id,
        CreatePlan {
            title: "Apply wins the Resource lock".into(),
            operation: "configure-interface".into(),
            adapter_id: "fake-operations".into(),
            resource_ids: vec![resource_id],
            authorization_ids: [(resource_id, authorization_id)].into(),
            desired_state: json!({"interface":"eth0","mtu":9200}),
        },
    )
    .await
    .expect("create reverse-order race Operation Plan");
    let reverse_preview = operations::preview_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        reverse_plan.plan.id,
    )
    .await
    .expect("preview reverse-order race Operation Plan");
    let reverse_digest = reverse_preview
        .plan
        .plan_digest
        .clone()
        .expect("reverse-order race Plan digest");
    operations::approve_plan(
        &db,
        owner.tenant_id,
        approver.principal_id,
        reverse_plan.plan.id,
        ApprovePlan {
            plan_digest: reverse_digest.clone(),
            decision: "approved".into(),
            comment: Some("approve reverse Resource lock race".into()),
        },
    )
    .await
    .expect("approve reverse-order race Operation Plan");
    let apply_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let gated_bridge = FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(apply_gate.clone()),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    };
    let apply_started = apply_gate.started.notified();
    let reverse_apply = {
        let db = db.clone();
        let bridge = gated_bridge;
        let tenant_id = owner.tenant_id;
        let principal_id = owner.principal_id;
        let plan_id = reverse_plan.plan.id;
        tokio::spawn(async move {
            operations::apply_plan(
                &db,
                &bridge,
                tenant_id,
                principal_id,
                plan_id,
                ExecutePlan {
                    plan_digest: reverse_digest,
                },
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), apply_started)
        .await
        .expect("Apply reaches the Adapter after committing its Resource execution lock");
    let protection_while_apply_runs = operations::create_protection(
        &db,
        owner.tenant_id,
        owner.principal_id,
        CreateProtection {
            resource_id,
            protection_kind: "human_work".into(),
            reason: "attempted while Apply holds its execution lock".into(),
            details: None,
            expires_at: None,
        },
    )
    .await;
    assert!(
        matches!(
            protection_while_apply_runs,
            Err(OperationsError::Conflict(_))
        ),
        "Protection creation must observe the persisted Operation Resource lock"
    );
    apply_gate.release.notify_one();
    let reverse_apply_result = reverse_apply
        .await
        .expect("join Apply after releasing the fake Adapter gate");
    assert!(
        reverse_apply_result.is_ok(),
        "Apply that acquired the execution lock first may finish before Protection is retried"
    );

    // Simulate a Core crash after the Adapter boundary: hold the Adapter
    // response, expire the durable Run lease, and let the recovery worker
    // fence the Run and its Resource before the old executor can finish.
    let recovery_plan = operations::create_plan(
        &db,
        owner.tenant_id,
        owner.principal_id,
        CreatePlan {
            title: "Recover an expired direct Operation Run".into(),
            operation: "configure-interface".into(),
            adapter_id: "fake-operations".into(),
            resource_ids: vec![resource_id],
            authorization_ids: [(resource_id, authorization_id)].into(),
            desired_state: json!({"interface":"eth0","mtu":9300}),
        },
    )
    .await
    .expect("create Operation Plan for Run recovery");
    let recovery_preview = operations::preview_plan(
        &db,
        bridge.as_ref(),
        owner.tenant_id,
        owner.principal_id,
        recovery_plan.plan.id,
    )
    .await
    .expect("preview Operation Plan for Run recovery");
    let recovery_digest = recovery_preview
        .plan
        .plan_digest
        .clone()
        .expect("recovery Plan digest");
    operations::approve_plan(
        &db,
        owner.tenant_id,
        approver.principal_id,
        recovery_plan.plan.id,
        ApprovePlan {
            plan_digest: recovery_digest.clone(),
            decision: "approved".into(),
            comment: Some("approve Operation Run recovery fixture".into()),
        },
    )
    .await
    .expect("approve Operation Plan for Run recovery");

    let recovery_gate = Arc::new(ApplyGate {
        started: Notify::new(),
        release: Notify::new(),
    });
    let recovery_bridge = FakeOperationsBridge {
        db: db.clone(),
        apply_calls: Arc::new(AtomicUsize::new(0)),
        verify_calls: Arc::new(AtomicUsize::new(0)),
        rollback_calls: Arc::new(AtomicUsize::new(0)),
        apply_gate: Some(recovery_gate.clone()),
        revoke_policy_before_next_capabilities: None,
        revoke_resource_policy_before_next_capabilities: None,
        expire_plan_before_next_capabilities: None,
        change_plan_digest_before_next_capabilities: None,
        disable_principal_before_next_capabilities: None,
        disable_discovery_authorization_before_next_capabilities: None,
        pause_precondition_once: None,
        phase_policy_revocation: None,
        verify_fails: false,
        rollback_fails: false,
    };
    let recovery_apply_started = recovery_gate.started.notified();
    let recovery_apply = {
        let db = db.clone();
        let bridge = recovery_bridge;
        let tenant_id = owner.tenant_id;
        let principal_id = owner.principal_id;
        let plan_id = recovery_plan.plan.id;
        tokio::spawn(async move {
            operations::apply_plan(
                &db,
                &bridge,
                tenant_id,
                principal_id,
                plan_id,
                ExecutePlan {
                    plan_digest: recovery_digest,
                },
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), recovery_apply_started)
        .await
        .expect(
            "Recovery fixture reaches the mutating Adapter after persisting its external boundary",
        );
    let recovery_run_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND phase='apply' ORDER BY started_at DESC LIMIT 1",
            vec![owner.tenant_id.into(), recovery_plan.plan.id.into()],
        ))
        .await
        .expect("find the running Operation Run")
        .expect("running Operation Run row")
        .try_get_by("id")
        .expect("read running Operation Run ID");
    exercise_operation_heartbeat_peer_recovery_races(
        &db,
        owner.tenant_id,
        recovery_plan.plan.id,
        recovery_run_id,
        resource_id,
        3,
    )
    .await;
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE operation_runs SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND status='running'",
        vec![owner.tenant_id.into(), recovery_run_id.into()],
    ))
    .await
    .expect("expire the held Operation Run lease");

    let recovery_counts = run_operations_recovery_in_two_processes().await;
    assert_eq!(
        recovery_counts.iter().sum::<usize>(),
        1,
        "independent processes sharing PostgreSQL must recover one expired Run exactly once"
    );
    let recovered: Option<String> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_runs WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), recovery_run_id.into()],
        ))
        .await
        .expect("inspect recovered Operation Run")
        .map(|row| row.try_get_by("status").expect("read recovered Run status"));
    assert_eq!(recovered.as_deref(), Some("indeterminate"));
    let retained_owner: Option<(String, String)> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT state,lease_expires_at::text AS expiry FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='operation' AND operation_run_id=$3",
            vec![owner.tenant_id.into(),resource_id.into(),recovery_run_id.into()],
        ))
        .await
        .expect("inspect fenced Resource ownership")
        .map(|row| {
            (
                row.try_get_by("state").expect("read Registry state"),
                row.try_get_by("expiry").expect("read Registry expiry"),
            )
        });
    assert_eq!(
        retained_owner.as_ref().map(|value| value.0.as_str()),
        Some("indeterminate")
    );
    assert_eq!(
        retained_owner.as_ref().map(|value| value.1.as_str()),
        Some("infinity")
    );

    recovery_gate.release.notify_one();
    let stale_result = recovery_apply
        .await
        .expect("join the stale Operation executor after recovery");
    assert!(
        matches!(stale_result, Err(OperationsError::Conflict(_))),
        "a stale executor must not commit a result after Recovery fenced its Run"
    );
    let stale_step_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
            vec![owner.tenant_id.into(), recovery_run_id.into()],
        ))
        .await
        .expect("inspect stale Operation Run step writes")
        .expect("stale Operation Run step count")
        .try_get_by("count")
        .expect("read stale Operation Run step count");
    assert_eq!(
        stale_step_count, 0,
        "a stale executor must not persist step results after Recovery"
    );
    let owner_blocked = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND state='indeterminate'",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("confirm the Resource remains fenced after stale executor returns")
        .is_some();
    assert!(
        owner_blocked,
        "the stale executor must not release an Indeterminate Resource"
    );

    let invalid_resolution = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/runs/{recovery_run_id}/resolve"),
        Some(&owner.token),
        Some(json!({
            "decision":"confirmed_succeeded",
            "rationale":"must reject credential-bearing evidence",
            "evidence":{"password":"must-not-be-stored"}
        })),
    )
    .await;
    assert_eq!(invalid_resolution.status(), StatusCode::BAD_REQUEST);

    let resolution = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/runs/{recovery_run_id}/resolve"),
        Some(&owner.token),
        Some(json!({
            "decision":"confirmed_succeeded",
            "rationale":"Observed device state confirms the requested MTU change was applied.",
            "evidence":{"observed_state":{"interface":"eth0","mtu":9300},"verification_source":"operator reconciliation"}
        })),
    )
    .await;
    assert_eq!(resolution.status(), StatusCode::OK);
    let resolved_run = json_body(resolution).await;
    assert_eq!(resolved_run["status"], "succeeded");
    let resolution_history = request(
        &app,
        Method::GET,
        &format!("/api/v1/operations/runs/{recovery_run_id}/resolutions"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(resolution_history.status(), StatusCode::OK);
    assert_eq!(
        json_body(resolution_history)
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let owner_released = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("confirm explicit resolution released the Resource owner")
        .is_some();
    assert!(
        !owner_released,
        "the Resource owner is released only after explicit resolution"
    );

    // Exercise the opposite lock order: peer Recovery commits its Run fence
    // while waiting to retain the Resource owner, then a stale Heartbeat must
    // lose when it resumes against the now-Indeterminate Run.
    for (decision, expected_status) in [
        ("confirmed_not_applied", "failed"),
        ("confirmed_succeeded", "succeeded"),
        ("confirmed_failed", "failed"),
    ] {
        let recovery_first_run_id = Uuid::new_v4();
        let recovery_first_lease_owner = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id,lease_owner,lease_generation,lease_until,external_started_at,execution_origin) \
             VALUES ($1,$2,$3,'apply',$4,$5,1,clock_timestamp()+interval '15 minutes',clock_timestamp(),'direct')",
            vec![
                recovery_first_run_id.into(),
                owner.tenant_id.into(),
                recovery_plan.plan.id.into(),
                owner.principal_id.into(),
                recovery_first_lease_owner.into(),
            ],
        ))
        .await
        .expect("seed an externally started Run for Recovery / human Resolution race");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resource_execution_ownerships \
             (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
             VALUES ($1,$2,'operation',$3,$4,resource_execution_next_generation($1,$2),'active',clock_timestamp(),clock_timestamp(),clock_timestamp()+interval '15 minutes')",
            vec![
                owner.tenant_id.into(),
                resource_id.into(),
                recovery_plan.plan.id.into(),
                recovery_first_run_id.into(),
            ],
        ))
        .await
        .expect("seed the Recovery / human Resolution Run's active Resource owner");
        exercise_peer_recovery_wins_operation_heartbeat_race(
            &db,
            RecoveryRaceResolution {
                app: &app,
                actor_token: &owner.token,
                decision,
                expected_status,
            },
            owner.tenant_id,
            recovery_plan.plan.id,
            recovery_first_run_id,
            resource_id,
        )
        .await;
    }

    // An expired Run that never persisted the external Adapter boundary is
    // known not to have changed the device. Recovery must fail it and release
    // only that Run's active Registry rows without requiring human resolution.
    let pre_start_run_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id,lease_owner,lease_generation,lease_until) \
         VALUES ($1,$2,$3,'verify',$4,$5,1,clock_timestamp()-interval '1 second')",
        vec![
            pre_start_run_id.into(),
            owner.tenant_id.into(),
            recovery_plan.plan.id.into(),
            owner.principal_id.into(),
            Uuid::new_v4().into(),
        ],
    ))
    .await
    .expect("seed an expired Operation Run before its external Adapter boundary");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resource_execution_ownerships \
         (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
         VALUES ($1,$2,'operation',$3,$4,resource_execution_next_generation($1,$2),'active',clock_timestamp(),clock_timestamp(),clock_timestamp()+interval '15 minutes')",
        vec![
            owner.tenant_id.into(),
            resource_id.into(),
            recovery_plan.plan.id.into(),
            pre_start_run_id.into(),
        ],
    ))
    .await
    .expect("seed the pre-start Run's active Registry owner");
    assert_eq!(
        operations::recover_expired_runs(&db)
            .await
            .expect("recover Run that expired before Adapter execution"),
        1
    );
    let pre_start_status: Option<String> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status || ':' || (completed_at IS NOT NULL)::text AS state FROM operation_runs WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), pre_start_run_id.into()],
        ))
        .await
        .expect("inspect pre-start Run recovery")
        .map(|row| row.try_get_by("state").expect("read pre-start recovery state"));
    assert_eq!(pre_start_status.as_deref(), Some("failed:true"));
    let pre_start_owner_remains = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2",
            vec![owner.tenant_id.into(), pre_start_run_id.into()],
        ))
        .await
        .expect("inspect pre-start Resource owner after Recovery")
        .is_some();
    assert!(
        !pre_start_owner_remains,
        "a Run known not to have crossed the Adapter boundary must release its own active owner"
    );
    let recovered_plan_status: Option<String> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), recovery_plan.plan.id.into()],
        ))
        .await
        .expect("inspect Plan status after pre-start recovery")
        .map(|row| row.try_get_by("status").expect("read Plan status"));
    assert_eq!(
        recovered_plan_status.as_deref(),
        Some("verification_failed")
    );

    // A direct human resolution must refuse an incomplete owner set. When a
    // later DELETE fails after earlier rows were visited, PostgreSQL must
    // roll back the entire resolution transaction and retain every owner.
    let partial_release_resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','operations-partial-resolution-resource')",
        vec![partial_release_resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the second Resource for partial-release resolution coverage");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO operation_plan_resources (tenant_id,plan_id,resource_id) VALUES ($1,$2,$3)",
        vec![
            owner.tenant_id.into(),
            recovery_plan.plan.id.into(),
            partial_release_resource_id.into(),
        ],
    ))
    .await
    .expect("extend the Recovery Plan target set for partial-release coverage");
    let partial_release_run_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id,lease_generation,external_started_at,execution_origin,status) \
         VALUES ($1,$2,$3,'apply',$4,1,clock_timestamp(),'direct','indeterminate')",
        vec![
            partial_release_run_id.into(),
            owner.tenant_id.into(),
            recovery_plan.plan.id.into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("seed an Indeterminate direct Run with two Resource targets");
    for partial_resource_id in [resource_id, partial_release_resource_id] {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resource_execution_ownerships \
             (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
             VALUES ($1,$2,'operation',$3,$4,resource_execution_next_generation($1,$2),'indeterminate',clock_timestamp(),clock_timestamp(),'infinity'::timestamptz)",
            vec![
                owner.tenant_id.into(),
                partial_resource_id.into(),
                recovery_plan.plan.id.into(),
                partial_release_run_id.into(),
            ],
        ))
        .await
        .expect("seed a retained Indeterminate Resource owner");
    }

    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "DELETE FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND operation_run_id=$3",
        vec![
            owner.tenant_id.into(),
            partial_release_resource_id.into(),
            partial_release_run_id.into(),
        ],
    ))
    .await
    .expect("remove one owner to simulate an incomplete Indeterminate Resource set");
    let incomplete_resolution = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/runs/{partial_release_run_id}/resolve"),
        Some(&owner.token),
        Some(json!({
            "decision":"confirmed_failed",
            "rationale":"Test that incomplete Resource ownership prevents resolution.",
            "evidence":{"verification_source":"partial-owner-set-test"}
        })),
    )
    .await;
    assert_eq!(incomplete_resolution.status(), StatusCode::CONFLICT);
    let incomplete_state: (String, i64) = {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT run.status,(SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2)::bigint AS owner_count FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
                vec![owner.tenant_id.into(), partial_release_run_id.into()],
            ))
            .await
            .expect("inspect Run after incomplete-owner resolution is rejected")
            .expect("incomplete-owner Run state");
        (
            row.try_get_by("status")
                .expect("read incomplete-owner Run status"),
            row.try_get_by("owner_count")
                .expect("read incomplete-owner owner count"),
        )
    };
    assert_eq!(incomplete_state, ("indeterminate".into(), 1));
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resource_execution_ownerships \
         (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
         VALUES ($1,$2,'operation',$3,$4,resource_execution_next_generation($1,$2),'indeterminate',clock_timestamp(),clock_timestamp(),'infinity'::timestamptz)",
        vec![
            owner.tenant_id.into(),
            partial_release_resource_id.into(),
            recovery_plan.plan.id.into(),
            partial_release_run_id.into(),
        ],
    ))
    .await
    .expect("restore the missing owner after incomplete-set rejection");

    let trigger_suffix = partial_release_run_id.simple().to_string();
    let trigger_name = format!("test_fail_owner_release_{trigger_suffix}");
    let function_name = format!("test_fail_owner_release_fn_{trigger_suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.operation_run_id = '{partial_release_run_id}' AND OLD.resource_id = '{partial_release_resource_id}' THEN \
               RAISE EXCEPTION 'injected Resource owner release failure'; \
             END IF; RETURN OLD; END $$"
        ),
    ))
    .await
    .expect("create the targeted Resource owner DELETE failure function");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {trigger_name} BEFORE DELETE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {function_name}()"
        ),
    ))
    .await
    .expect("install the targeted Resource owner DELETE failure trigger");
    let failed_release = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/runs/{partial_release_run_id}/resolve"),
        Some(&owner.token),
        Some(json!({
            "decision":"confirmed_failed",
            "rationale":"Test that a database error during owner release rolls back the complete resolution.",
            "evidence":{"verification_source":"injected-owner-delete-failure-test"}
        })),
    )
    .await;
    assert_eq!(failed_release.status(), StatusCode::INTERNAL_SERVER_ERROR);
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {trigger_name} ON resource_execution_ownerships"),
    ))
    .await
    .expect("remove the targeted Resource owner failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {function_name}()"),
    ))
    .await
    .expect("remove the targeted Resource owner failure function");
    let rollback_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status,(SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2)::bigint AS owner_count,(SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$2)::bigint AS resolution_count FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![owner.tenant_id.into(), partial_release_run_id.into()],
        ))
        .await
        .expect("inspect transaction state after injected partial-release failure")
        .expect("partial-release rollback state");
    assert_eq!(
        rollback_state
            .try_get_by::<String, _>("status")
            .expect("read Run status after failed release"),
        "indeterminate"
    );
    assert_eq!(
        rollback_state
            .try_get_by::<i64, _>("owner_count")
            .expect("read owner count after failed release"),
        2
    );
    assert_eq!(
        rollback_state
            .try_get_by::<i64, _>("resolution_count")
            .expect("read resolution count after failed release"),
        0
    );
    let complete_resolution = request(
        &app,
        Method::POST,
        &format!("/api/v1/operations/runs/{partial_release_run_id}/resolve"),
        Some(&owner.token),
        Some(json!({
            "decision":"confirmed_failed",
            "rationale":"The database fault was removed and the complete owner set was reconciled.",
            "evidence":{"verification_source":"successful-retry-after-release-rollback"}
        })),
    )
    .await;
    assert_eq!(complete_resolution.status(), StatusCode::OK);
    assert_eq!(json_body(complete_resolution).await["status"], "failed");

    let response = request(
        &app,
        Method::GET,
        "/api/v1/operations/plans",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let plans = json_body(response).await;
    let listed_plans = plans["items"].as_array().unwrap();
    assert_eq!(listed_plans.len(), 4);
    assert!(
        listed_plans
            .iter()
            .any(|plan| plan["status"] == "rolled_back")
    );
    assert!(listed_plans.iter().any(|plan| plan["status"] == "approved"));
    assert!(listed_plans.iter().any(|plan| plan["status"] == "applied"));

    db.close()
        .await
        .expect("close Operations integration database");
}

#[tokio::test]
#[ignore = "requires two live test-Core processes and a disposable PostgreSQL database"]
async fn phase3_d2_full_core_direct_apply_crash_recovery() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core process-test database");
    let core_a_url = std::env::var("MARRON_CORE_A_URL")
        .expect("the process-test script provides Core A's HTTP URL");
    let core_b_url = std::env::var("MARRON_CORE_B_URL")
        .expect("the process-test script provides Core B's HTTP URL");
    let core_a_pid = std::env::var("MARRON_CORE_A_PID")
        .expect("the process-test script provides Core A's PID")
        .parse::<u32>()
        .expect("Core A PID is numeric");
    let control_dir = PathBuf::from(
        std::env::var("MARRON_TEST_ADAPTER_CONTROL_DIR")
            .expect("the process-test script provides the private test Adapter control directory"),
    );
    let crash_phase =
        std::env::var("MARRON_TEST_OPERATIONS_CRASH_PHASE").unwrap_or_else(|_| "apply".into());
    assert!(
        matches!(crash_phase.as_str(), "apply" | "verify" | "rollback"),
        "unsupported direct Operations crash phase: {crash_phase}"
    );
    let crash_checkpoint = std::env::var("MARRON_TEST_ADAPTER_CRASH_CHECKPOINT")
        .unwrap_or_else(|_| "inside-adapter-apply".into());
    if crash_phase == "apply" {
        assert!(
            matches!(
                crash_checkpoint.as_str(),
                "inside-adapter-apply" | "after-adapter-completion"
            ),
            "unsupported direct Apply crash checkpoint: {crash_checkpoint}"
        );
    }
    let after_adapter_completion =
        crash_phase == "apply" && crash_checkpoint == "after-adapter-completion";
    assert!(
        control_dir.join(".marron-test-adapter-enabled").is_file(),
        "the explicitly activated test Adapter must be enabled"
    );

    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(10)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect to the same disposable PostgreSQL database as both Core processes");
    Migrator::up(&db, None)
        .await
        .expect("ensure the database schema is current");

    let owner = create_identity(&db, None, "full-core-direct-apply-crash-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "full-core-direct-apply-crash-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;

    let mut resource_ids = vec![Uuid::new_v4(), Uuid::new_v4()];
    resource_ids.sort_unstable();
    for (index, resource_id) in resource_ids.iter().enumerate() {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("full-core-direct-apply-crash-resource-{index}").into(),
            ],
        ))
        .await
        .expect("create a target Resource for the real Core Adapter test");
    }

    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'full-core-test-adapter-source','marron-test-crash-gate',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create the test Adapter Discovery source");

    let mut authorization_ids = serde_json::Map::new();
    for resource_id in &resource_ids {
        let authorization_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO discovery_authorizations \
             (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) \
             VALUES ($1,$2,$3,$4,'marron-test-crash-gate','[]'::jsonb,$5,$6,true,true,true,$7)",
            vec![
                authorization_id.into(),
                owner.tenant_id.into(),
                source_id.into(),
                (*resource_id).into(),
                json!([
                    "state.read",
                    "config.validate",
                    "config.apply",
                    "config.backup",
                    "config.verify",
                    "config.rollback"
                ])
                .into(),
                json!({
                    "tenant_id": owner.tenant_id,
                    "resource_id": resource_id,
                    "marron_test_adapter": "phase3-2-d2-direct-apply-v1"
                })
                .into(),
                owner.principal_id.into(),
            ],
        ))
        .await
        .expect("create the explicitly bound test Adapter Discovery authorization");
        authorization_ids.insert(resource_id.to_string(), json!(authorization_id));
    }

    let (status, created) = core_process_http_post(
        &core_a_url,
        "/api/v1/operations/plans",
        &owner.token,
        &json!({
            "title":"Full-Core direct Apply crash checkpoint",
            "operation":"configure-interface",
            "adapter_id":"marron-test-crash-gate",
            "resource_ids":resource_ids,
            "authorization_ids":authorization_ids,
            "desired_state":{"interface":"test0","mtu":1500}
        }),
    );
    assert_eq!(status, 201, "Core A must create the Plan: {created}");
    let plan_id = Uuid::parse_str(created["id"].as_str().expect("created Plan ID"))
        .expect("created Plan ID is a UUID");

    let (status, preview) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        &owner.token,
        &json!({}),
    );
    assert_eq!(status, 200, "Core A must preview the test Plan: {preview}");
    let plan_digest = preview["plan_digest"]
        .as_str()
        .expect("Core A Preview returns a Plan digest")
        .to_owned();

    let (status, approval) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        &approver.token,
        &json!({
            "plan_digest":plan_digest,
            "decision":"approved",
            "comment":"approve the isolated test-only Adapter crash checkpoint"
        }),
    );
    assert_eq!(
        status, 200,
        "a second Principal must approve the Plan: {approval}"
    );

    if crash_phase != "apply" {
        fs::write(
            control_dir.join(format!("apply-release-{core_a_pid}")),
            "release\n",
        )
        .expect("pre-release the setup Apply Adapter gate");
        let (status, applied) = core_process_http_post(
            &core_a_url,
            &format!("/api/v1/operations/plans/{plan_id}/apply"),
            &owner.token,
            &json!({"plan_digest":plan_digest}),
        );
        assert_eq!(
            status, 200,
            "complete setup Apply before {crash_phase}: {applied}"
        );
        assert_eq!(applied["run"]["phase"], "apply");
        assert_eq!(applied["run"]["status"], "succeeded");
    }

    // Keep the HTTP request open while Core A is blocked inside the test
    // Adapter. The only external effect is a private marker file; no device,
    // host command, or network configuration is touched.
    let phase_path = match crash_phase.as_str() {
        "apply" => "apply",
        "verify" => "verify",
        "rollback" => "rollback",
        _ => unreachable!(),
    };
    let mut phase_request = Command::new("curl")
        .args([
            "--silent",
            "--show-error",
            "--max-time",
            "120",
            "--output",
            "/dev/null",
            "-X",
            "POST",
            "-H",
        ])
        .arg(format!("Authorization: Bearer {}", owner.token))
        .args(["-H", "Content-Type: application/json", "--data-binary"])
        .arg(json!({"plan_digest":plan_digest}).to_string())
        .arg(format!(
            "{core_a_url}/api/v1/operations/plans/{plan_id}/{phase_path}"
        ))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start the real HTTP Operations phase request against Core A");

    let marker_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let marker_path = loop {
        let mut observed = None;
        for entry in
            fs::read_dir(&control_dir).expect("read private test Adapter control directory")
        {
            let entry = entry.expect("read test Adapter control entry");
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(&format!("{phase_path}-entered-{core_a_pid}-"))
                && name.ends_with(".json")
            {
                observed = Some(entry.path());
                break;
            }
        }
        if let Some(path) = observed {
            break path;
        }
        assert!(
            tokio::time::Instant::now() < marker_deadline,
            "Core A did not reach the test Adapter {phase_path} marker; curl status: {:?}",
            phase_request
                .try_wait()
                .expect("inspect pending Apply request")
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let marker: Value = serde_json::from_slice(
        &fs::read(&marker_path).expect("read fsynced test Adapter phase-entry marker"),
    )
    .expect("phase-entry marker is valid JSON");
    assert_eq!(marker["pid"], json!(core_a_pid));
    assert_eq!(marker["adapter_id"], "marron-test-crash-gate");
    assert_eq!(
        marker["checkpoint"],
        format!("inside_{phase_path}_before_result")
    );
    let reached_resource = Uuid::parse_str(
        marker["resource_id"]
            .as_str()
            .expect("marker contains its Resource ID"),
    )
    .expect("marker Resource ID is a UUID");
    assert!(resource_ids.contains(&reached_resource));

    let mut completed_run_id = None;
    if after_adapter_completion {
        // Release the Adapter's own gate so every per-Resource Apply call can
        // return. The Operations-only post-bridge checkpoint then proves the
        // full Adapter report exists while its step results are still absent.
        fs::write(
            control_dir.join(format!("apply-release-{core_a_pid}")),
            "release\n",
        )
        .expect("release the controlled Adapter after its entry marker");

        let completion_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let completion_marker_path = loop {
            let mut observed = None;
            for entry in fs::read_dir(&control_dir).expect("read post-Apply test control directory")
            {
                let entry = entry.expect("read post-Apply test control entry");
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with(&format!("apply-completed-{core_a_pid}-"))
                    && name.ends_with(".json")
                {
                    observed = Some(entry.path());
                    break;
                }
            }
            if let Some(path) = observed {
                break path;
            }
            assert!(
                tokio::time::Instant::now() < completion_deadline,
                "Core A did not reach the post-Adapter completion checkpoint; curl status: {:?}",
                phase_request
                    .try_wait()
                    .expect("inspect pending Apply request")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let completion_marker: Value = serde_json::from_slice(
            &fs::read(&completion_marker_path)
                .expect("read fsynced post-Adapter completion marker"),
        )
        .expect("post-Adapter completion marker is valid JSON");
        assert_eq!(completion_marker["pid"], json!(core_a_pid));
        assert_eq!(completion_marker["adapter_id"], "marron-test-crash-gate");
        assert_eq!(completion_marker["plan_id"], json!(plan_id));
        assert_eq!(completion_marker["resource_ids"], json!(resource_ids));
        assert_eq!(completion_marker["step_count"], json!(resource_ids.len()));
        assert_eq!(
            completion_marker["succeeded_step_count"],
            json!(resource_ids.len())
        );
        assert_eq!(
            completion_marker["checkpoint"],
            "after_adapter_completion_before_result_persistence"
        );
        completed_run_id = Some(
            Uuid::parse_str(
                completion_marker["run_id"]
                    .as_str()
                    .expect("completion marker contains its Operation Run ID"),
            )
            .expect("completion marker Run ID is a UUID"),
        );
    }

    let running_row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id,status,lease_owner::text AS lease_owner,lease_generation \
             FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND phase=$3 \
               AND status='running' AND external_started_at IS NOT NULL",
            vec![owner.tenant_id.into(), plan_id.into(), phase_path.into()],
        ))
        .await
        .expect("inspect the direct Operations Run after Adapter entry")
        .expect("Operations Run is durable before Adapter dispatch");
    let run_id: Uuid = running_row
        .try_get_by("id")
        .expect("read direct Operations Run ID");
    if after_adapter_completion {
        assert_eq!(completed_run_id, Some(run_id));
        let run_status: String = running_row
            .try_get_by("status")
            .expect("read direct Operations Run status at the completion checkpoint");
        assert_eq!(run_status, "running");
        let persisted_steps: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
                vec![owner.tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect Run steps before process death at the completion checkpoint")
            .expect("pre-crash Run step count row")
            .try_get_by("count")
            .expect("read pre-crash Run step count");
        assert_eq!(
            persisted_steps, 0,
            "the Adapter report is complete but no step result is persisted yet"
        );
    }
    if crash_phase != "apply" {
        let persisted_steps: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
                vec![owner.tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect Verify / Rollback Run steps before process death inside the Adapter")
            .expect("pre-crash phase Run step count row")
            .try_get_by("count")
            .expect("read pre-crash phase Run step count");
        assert_eq!(
            persisted_steps, 0,
            "no {phase_path} result can be persisted while the Adapter is blocked"
        );
    }
    let stale_lease_owner: String = running_row
        .try_get_by("lease_owner")
        .expect("read direct Operations Run lease owner");
    let stale_lease_generation: i64 = running_row
        .try_get_by("lease_generation")
        .expect("read direct Operations Run lease generation");
    assert!(!stale_lease_owner.is_empty());

    let owners_before_crash = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE state='active')::bigint AS active \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' \
               AND operation_plan_id=$2 AND operation_run_id=$3",
            vec![owner.tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect the complete Resource owner set before Core A crash")
        .expect("owner-set count row");
    let owner_total: i64 = owners_before_crash
        .try_get_by("total")
        .expect("read Resource owner count");
    let active_owner_total: i64 = owners_before_crash
        .try_get_by("active")
        .expect("read active Resource owner count");
    assert_eq!(owner_total, resource_ids.len() as i64);
    assert_eq!(active_owner_total, resource_ids.len() as i64);

    let kill_status = Command::new("kill")
        .args(["-KILL", &core_a_pid.to_string()])
        .status()
        .expect("send SIGKILL to the Core A process recorded by the test Adapter");
    assert!(kill_status.success(), "SIGKILL of Core A must succeed");

    let apply_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = phase_request
            .try_wait()
            .expect("inspect the in-flight curl request after Core A SIGKILL")
        {
            assert!(
                !status.success(),
                "the HTTP {phase_path} request must not report synthetic success after Core A was killed"
            );
            break;
        }
        if tokio::time::Instant::now() >= apply_deadline {
            let _ = phase_request.kill();
            let _ = phase_request.wait();
            panic!(
                "the in-flight HTTP {phase_path} request did not terminate after Core A SIGKILL"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let expired = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_runs SET lease_until=clock_timestamp()-interval '1 second' \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 AND lease_generation=$4",
            vec![
                owner.tenant_id.into(),
                run_id.into(),
                stale_lease_owner.clone().into(),
                stale_lease_generation.into(),
            ],
        ))
        .await
        .expect("expire only the crashed direct Apply Run lease");
    assert_eq!(
        expired.rows_affected(),
        1,
        "expire exactly the targeted Run lease"
    );

    let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    loop {
        let recovered: Option<String> = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM operation_runs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("poll direct Apply Run status after peer-Core Recovery")
            .map(|row| row.try_get_by("status").expect("read recovered Run status"));
        if recovered.as_deref() == Some("indeterminate") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < recovery_deadline,
            "Core B Recovery Worker did not mark the crashed direct Apply Run Indeterminate"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let recovery_audits: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events \
             WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_recovered' \
               AND metadata->>'run_id'=$2",
            vec![owner.tenant_id.into(), run_id.to_string().into()],
        ))
        .await
        .expect("count peer-Core Recovery Audit events")
        .expect("Recovery Audit count row")
        .try_get_by("count")
        .expect("read Recovery Audit count");
    assert_eq!(
        recovery_audits, 1,
        "peer-Core Recovery emits exactly one Audit event"
    );

    let recovered_owners = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE state='indeterminate')::bigint AS indeterminate, \
                    count(*) FILTER (WHERE lease_expires_at='infinity'::timestamptz)::bigint AS infinite \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' \
               AND operation_plan_id=$2 AND operation_run_id=$3",
            vec![owner.tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect complete owner set after peer-Core Recovery")
        .expect("recovered owner-set count row");
    let recovered_total: i64 = recovered_owners
        .try_get_by("total")
        .expect("read recovered Resource owner count");
    let indeterminate_total: i64 = recovered_owners
        .try_get_by("indeterminate")
        .expect("read Indeterminate Resource owner count");
    let infinite_total: i64 = recovered_owners
        .try_get_by("infinite")
        .expect("read infinite-expiry Resource owner count");
    assert_eq!(recovered_total, resource_ids.len() as i64);
    assert_eq!(indeterminate_total, resource_ids.len() as i64);
    assert_eq!(infinite_total, resource_ids.len() as i64);

    // Attempt the same lease-fenced result write with the pre-crash owner and
    // Generation. The recovered Run is no longer writable by that executor.
    let stale_write = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_runs SET result=result||'{\"stale_crash_test_write\":true}'::jsonb \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 \
               AND lease_generation=$4 AND lease_until>clock_timestamp()",
            vec![
                owner.tenant_id.into(),
                run_id.into(),
                stale_lease_owner.into(),
                stale_lease_generation.into(),
            ],
        ))
        .await
        .expect("attempt a stale executor result write using its old lease fence");
    assert_eq!(
        stale_write.rows_affected(),
        0,
        "stale Run lease must reject result persistence"
    );

    let stale_steps: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
            vec![owner.tenant_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect Run steps after killed Adapter execution")
        .expect("Run step count row")
        .try_get_by("count")
        .expect("read Run step count");
    assert_eq!(
        stale_steps, 0,
        "no {crash_phase} result step may be persisted after process death"
    );

    let core_b_ready = Command::new("curl")
        .args(["--fail", "--silent", "--show-error"])
        .arg(format!("{core_b_url}/readyz"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("check that the peer Core remains Ready");
    assert!(
        core_b_ready.success(),
        "Core B must remain Ready during Recovery"
    );

    eprintln!(
        "Direct {crash_phase} process-crash evidence: plan={plan_id}, run={run_id}, crashed_core_pid={core_a_pid}, owners_retained={recovered_total}, recovery_audits={recovery_audits}, stale_write_rows={}",
        stale_write.rows_affected()
    );
    db.close()
        .await
        .expect("close direct Operations phase process-crash test database connection");
}

#[tokio::test]
#[ignore = "requires two live test-Core processes and a disposable PostgreSQL database"]
async fn phase3_d2_full_core_job_apply_crash_recovery() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core process-test database");
    let core_a_url = std::env::var("MARRON_CORE_A_URL")
        .expect("the process-test script provides Core A's HTTP URL");
    let core_b_url = std::env::var("MARRON_CORE_B_URL")
        .expect("the process-test script provides Core B's HTTP URL");
    let core_a_pid = std::env::var("MARRON_CORE_A_PID")
        .expect("the process-test script provides Core A's PID")
        .parse::<u32>()
        .expect("Core A PID is numeric");
    let control_dir = PathBuf::from(
        std::env::var("MARRON_TEST_ADAPTER_CONTROL_DIR")
            .expect("the process-test script provides the private test Adapter control directory"),
    );
    let crash_phase =
        std::env::var("MARRON_TEST_OPERATIONS_CRASH_PHASE").unwrap_or_else(|_| "apply".into());
    assert!(
        matches!(crash_phase.as_str(), "apply" | "verify" | "rollback"),
        "unsupported Job-origin Operations crash phase: {crash_phase}"
    );
    let crash_checkpoint = std::env::var("MARRON_TEST_ADAPTER_CRASH_CHECKPOINT")
        .unwrap_or_else(|_| "inside-adapter-apply".into());
    if crash_phase == "apply" {
        assert!(
            matches!(
                crash_checkpoint.as_str(),
                "inside-adapter-apply" | "after-adapter-completion" | "after-job-operation-handoff"
            ),
            "unsupported Job-origin Apply crash checkpoint: {crash_checkpoint}"
        );
    }
    let after_adapter_completion =
        crash_phase == "apply" && crash_checkpoint == "after-adapter-completion";
    let after_job_operation_handoff =
        crash_phase == "apply" && crash_checkpoint == "after-job-operation-handoff";
    assert!(
        control_dir.join(".marron-test-adapter-enabled").is_file(),
        "the explicitly activated test Adapter must be enabled"
    );

    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(10)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect to the same disposable PostgreSQL database as both Core processes");
    Migrator::up(&db, None)
        .await
        .expect("ensure the database schema is current");

    let owner = create_identity(&db, None, "full-core-job-apply-crash-owner").await;
    let approver = create_identity(
        &db,
        Some(owner.tenant_id),
        "full-core-job-apply-crash-approver",
    )
    .await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "workplans:task_verify",
        "jobs:read",
        "jobs:execute",
        "jobs:retry",
        "jobs:cancel",
        "jobs:resolve",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let mut resource_ids = vec![Uuid::new_v4(), Uuid::new_v4()];
    resource_ids.sort_unstable();
    for (index, resource_id) in resource_ids.iter().enumerate() {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("full-core-job-apply-crash-resource-{index}").into(),
            ],
        ))
        .await
        .expect("create a target Resource for the real Core Job Adapter test");
    }

    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'full-core-test-adapter-source','marron-test-crash-gate',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create the test Adapter Discovery source");

    let mut authorization_ids = serde_json::Map::new();
    for resource_id in &resource_ids {
        let authorization_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO discovery_authorizations \
             (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) \
             VALUES ($1,$2,$3,$4,'marron-test-crash-gate','[]'::jsonb,$5,$6,true,true,true,$7)",
            vec![
                authorization_id.into(),
                owner.tenant_id.into(),
                source_id.into(),
                (*resource_id).into(),
                json!([
                    "state.read",
                    "config.validate",
                    "config.apply",
                    "config.backup",
                    "config.verify",
                    "config.rollback"
                ])
                .into(),
                json!({
                    "tenant_id": owner.tenant_id,
                    "resource_id": resource_id,
                    "marron_test_adapter": "phase3-2-d2-direct-apply-v1"
                })
                .into(),
                owner.principal_id.into(),
            ],
        ))
        .await
        .expect("create the explicitly bound test Adapter Discovery authorization");
        authorization_ids.insert(resource_id.to_string(), json!(authorization_id));
    }

    let (status, created) = core_process_http_post(
        &core_a_url,
        "/api/v1/operations/plans",
        &owner.token,
        &json!({
            "title":"Full-Core Job-origin Apply crash checkpoint",
            "operation":"configure-interface",
            "adapter_id":"marron-test-crash-gate",
            "resource_ids":resource_ids,
            "authorization_ids":authorization_ids,
            "desired_state":{"interface":"test-job0","mtu":1500}
        }),
    );
    assert_eq!(status, 201, "Core A must create the Plan: {created}");
    let plan_id = Uuid::parse_str(created["id"].as_str().expect("created Plan ID"))
        .expect("created Plan ID is a UUID");

    let (status, preview) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        &owner.token,
        &json!({}),
    );
    assert_eq!(status, 200, "Core A must preview the test Plan: {preview}");
    let plan_digest = preview["plan_digest"]
        .as_str()
        .expect("Core A Preview returns a Plan digest")
        .to_owned();

    let (status, approval) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        &approver.token,
        &json!({
            "plan_digest":plan_digest,
            "decision":"approved",
            "comment":"approve the isolated test-only Job-origin Adapter crash checkpoint"
        }),
    );
    assert_eq!(
        status, 200,
        "a second Principal must approve the Plan: {approval}"
    );

    if crash_phase != "apply" {
        // Establish a complete successful Apply and its synthetic Backup
        // before dispatching the Job-origin Verify / Rollback phase.
        fs::write(
            control_dir.join(format!("apply-release-{core_a_pid}")),
            "release\n",
        )
        .expect("pre-release the setup Apply Adapter gate");
        let (status, applied) = core_process_http_post(
            &core_a_url,
            &format!("/api/v1/operations/plans/{plan_id}/apply"),
            &owner.token,
            &json!({"plan_digest":plan_digest}),
        );
        assert_eq!(
            status, 200,
            "complete setup Apply before {crash_phase}: {applied}"
        );
        assert_eq!(applied["run"]["phase"], "apply");
        assert_eq!(applied["run"]["status"], "succeeded");
    }

    // Core A alone registers the NonReplayable test Job handler. Core B still
    // runs the real Job / Operations Recovery workers, but cannot claim this
    // queued test kind before the crash checkpoint is reached.
    let (status, work_plan) = core_process_http_post(
        &core_a_url,
        "/api/v1/work-plans",
        &owner.token,
        &json!({"title":"Full-Core Job Apply crash WorkPlan"}),
    );
    assert_eq!(status, 201, "Core A must create the WorkPlan: {work_plan}");
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().expect("WorkPlan ID"))
        .expect("WorkPlan ID is a UUID");
    let (status, assignment) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        &owner.token,
        &json!({
            "expected_version":1,
            "principal_id":owner.principal_id,
            "assignment_kind":"responsible"
        }),
    );
    assert_eq!(status, 201, "assign WorkPlan owner: {assignment}");
    let mut work_plan_version = 2_i64;
    for resource_id in &resource_ids {
        let (status, target) = core_process_http_post(
            &core_a_url,
            &format!("/api/v1/work-plans/{work_plan_id}/targets"),
            &owner.token,
            &json!({
                "expected_version":work_plan_version,
                "resource_id":resource_id,
                "target_role":"target"
            }),
        );
        assert_eq!(status, 201, "add WorkPlan Resource target: {target}");
        work_plan_version += 1;
    }
    let (status, task) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        &owner.token,
        &json!({
            "expected_version":work_plan_version,
            "title":"Apply the approved Operation Plan",
            "task_type":"automated",
            "task_kind":"test.operations.phase",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":plan_id,"plan_digest":plan_digest,"phase":crash_phase}
        }),
    );
    assert_eq!(
        status, 201,
        "create test Apply Task (custom kind must be registered): {task}"
    );
    let task_id =
        Uuid::parse_str(task["id"].as_str().expect("Task ID")).expect("Task ID is a UUID");
    let (status, planned) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        &owner.token,
        &json!({"expected_version":work_plan_version + 1}),
    );
    assert_eq!(status, 200, "plan the test WorkPlan: {planned}");
    let (status, started) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        &owner.token,
        &json!({
            "expected_version":planned["version"],
            "reason":"start the controlled Job-origin Operations Apply crash scenario"
        }),
    );
    assert_eq!(status, 200, "start the test WorkPlan: {started}");
    let (status, enqueued) = core_process_http_post(
        &core_a_url,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        &owner.token,
        &json!({"expected_version":task["version"]}),
    );
    assert_eq!(status, 202, "enqueue the test Job: {enqueued}");
    let job_id =
        Uuid::parse_str(enqueued["job_id"].as_str().expect("Job ID")).expect("Job ID is a UUID");

    let marker_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let marker_path = loop {
        let mut observed = None;
        for entry in
            fs::read_dir(&control_dir).expect("read private test Adapter control directory")
        {
            let entry = entry.expect("read test Adapter control entry");
            let name = entry.file_name().to_string_lossy().into_owned();
            let expected_prefix = if after_job_operation_handoff {
                format!("job-operation-handoff-entered-{core_a_pid}-")
            } else {
                format!("{crash_phase}-entered-{core_a_pid}-")
            };
            if name.starts_with(&expected_prefix) && name.ends_with(".json") {
                observed = Some(entry.path());
                break;
            }
        }
        if let Some(path) = observed {
            break path;
        }
        assert!(
            tokio::time::Instant::now() < marker_deadline,
            "Core A Job Worker did not reach the {} marker; Job status: {:?}",
            if after_job_operation_handoff {
                "committed Job-to-Operation handoff"
            } else {
                "Adapter phase"
            },
            db.query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("inspect Job while waiting for Adapter Apply marker")
            .map(|row| row
                .try_get_by::<String, _>("status")
                .expect("read Job status"))
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let marker: Value = serde_json::from_slice(
        &fs::read(&marker_path).expect("read fsynced Job / Adapter checkpoint marker"),
    )
    .expect("Job / Adapter checkpoint marker is valid JSON");
    assert_eq!(marker["pid"], json!(core_a_pid));
    if after_job_operation_handoff {
        assert_eq!(
            marker["checkpoint"],
            "after_job_operation_handoff_before_adapter_dispatch"
        );
        assert_eq!(marker["plan_id"], json!(plan_id));
        assert_eq!(marker["job_id"], json!(job_id));
        assert_eq!(marker["phase"], "apply");
        assert!(marker["ownership_transferred"].as_bool().unwrap_or(false));
        assert!(!marker["external_started"].as_bool().unwrap_or(true));
        assert_eq!(marker["resource_ids"], json!(resource_ids));
    } else {
        assert_eq!(marker["adapter_id"], "marron-test-crash-gate");
        assert_eq!(
            marker["checkpoint"],
            format!("inside_{crash_phase}_before_result")
        );
        let reached_resource = Uuid::parse_str(
            marker["resource_id"]
                .as_str()
                .expect("marker contains its Resource ID"),
        )
        .expect("marker Resource ID is a UUID");
        assert!(resource_ids.contains(&reached_resource));
    }

    let mut completed_run_id = None;
    if after_adapter_completion {
        // Release the Adapter's own gate so all Resource Apply calls can
        // return. The Operations checkpoint then proves the complete report
        // exists while the Job / Attempt / Run are still awaiting persistence.
        fs::write(
            control_dir.join(format!("apply-release-{core_a_pid}")),
            "release\n",
        )
        .expect("release the controlled Job-origin Adapter calls");

        let completion_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let completion_marker_path = loop {
            let mut observed = None;
            for entry in
                fs::read_dir(&control_dir).expect("read post-Apply Job test control directory")
            {
                let entry = entry.expect("read post-Apply Job test control entry");
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with(&format!("apply-completed-{core_a_pid}-"))
                    && name.ends_with(".json")
                {
                    observed = Some(entry.path());
                    break;
                }
            }
            if let Some(path) = observed {
                break path;
            }
            assert!(
                tokio::time::Instant::now() < completion_deadline,
                "Core A did not reach the Job-origin post-Adapter completion checkpoint; Job status: {:?}",
                db.query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                    vec![owner.tenant_id.into(), job_id.into()],
                ))
                .await
                .expect("inspect Job while waiting for post-Adapter completion")
                .map(|row| row
                    .try_get_by::<String, _>("status")
                    .expect("read Job status"))
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let completion_marker: Value = serde_json::from_slice(
            &fs::read(&completion_marker_path)
                .expect("read fsynced Job-origin post-Adapter completion marker"),
        )
        .expect("Job-origin post-Adapter completion marker is valid JSON");
        assert_eq!(completion_marker["pid"], json!(core_a_pid));
        assert_eq!(completion_marker["adapter_id"], "marron-test-crash-gate");
        assert_eq!(completion_marker["plan_id"], json!(plan_id));
        assert_eq!(completion_marker["resource_ids"], json!(resource_ids));
        assert_eq!(completion_marker["step_count"], json!(resource_ids.len()));
        assert_eq!(
            completion_marker["succeeded_step_count"],
            json!(resource_ids.len())
        );
        assert_eq!(
            completion_marker["checkpoint"],
            "after_adapter_completion_before_result_persistence"
        );
        completed_run_id = Some(
            Uuid::parse_str(
                completion_marker["run_id"]
                    .as_str()
                    .expect("Job-origin completion marker contains its Operation Run ID"),
            )
            .expect("Job-origin completion marker Run ID is a UUID"),
        );
    }

    let running_row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,job.attempts,job.generation,job.lease_owner::text AS job_lease_owner, \
                    attempt.status AS attempt_status,(attempt.external_started_at IS NOT NULL) AS attempt_external_started, \
                    run.id AS run_id,run.phase AS run_phase,run.status AS run_status,run.lease_owner::text AS run_lease_owner,run.lease_generation AS run_lease_generation, \
                    (run.external_started_at IS NOT NULL) AS run_external_started \
             FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id \
               AND attempt.attempt_number=job.attempts AND attempt.generation=job.generation \
             JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
               AND run.job_attempt_number=job.attempts AND run.job_generation=job.generation AND run.execution_origin='job' \
             WHERE job.tenant_id=$1 AND job.id=$2 AND job.status='running' AND attempt.status='running' AND run.status='running'",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect live Job / Attempt / Job-origin Operation Run")
        .expect("Job handoff and Adapter dispatch must have created one live Operation Run");
    let job_status: String = running_row
        .try_get_by("job_status")
        .expect("read Job status");
    let attempt_status: String = running_row
        .try_get_by("attempt_status")
        .expect("read Attempt status");
    let attempt_external_started: bool = running_row
        .try_get_by("attempt_external_started")
        .expect("read Job Attempt external-start marker");
    let run_id: Uuid = running_row
        .try_get_by("run_id")
        .expect("read Job-origin Operation Run ID");
    if after_adapter_completion {
        assert_eq!(completed_run_id, Some(run_id));
        let persisted_steps: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
                vec![owner.tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect Job-origin Run steps before process death after Adapter completion")
            .expect("pre-crash Job-origin Run step count row")
            .try_get_by("count")
            .expect("read pre-crash Job-origin Run step count");
        assert_eq!(
            persisted_steps, 0,
            "the Job-origin Adapter report is complete but no step result is persisted yet"
        );
    }
    let run_status: String = running_row
        .try_get_by("run_status")
        .expect("read Operation Run status");
    let run_phase: String = running_row
        .try_get_by("run_phase")
        .expect("read Operation Run phase");
    let run_external_started: bool = running_row
        .try_get_by("run_external_started")
        .expect("read Operation Run external-start marker");
    let stale_job_lease_owner: String = running_row
        .try_get_by("job_lease_owner")
        .expect("read Job lease owner");
    let stale_run_lease_owner: String = running_row
        .try_get_by("run_lease_owner")
        .expect("read Operation Run lease owner");
    let job_generation: i64 = running_row
        .try_get_by("generation")
        .expect("read Job Generation");
    let run_lease_generation: i64 = running_row
        .try_get_by("run_lease_generation")
        .expect("read Operation Run lease Generation");
    assert_eq!(job_status, "running");
    assert_eq!(attempt_status, "running");
    assert_eq!(
        attempt_external_started, !after_job_operation_handoff,
        "Job Attempt external-start marker must match the observed crash checkpoint"
    );
    assert_eq!(run_status, "running");
    assert_eq!(run_phase, crash_phase);
    assert_eq!(
        run_external_started, !after_job_operation_handoff,
        "Operation Run external-start marker must match the observed crash checkpoint"
    );

    if after_job_operation_handoff {
        let marker_run_id = Uuid::parse_str(
            marker["run_id"]
                .as_str()
                .expect("handoff marker contains the committed Run ID"),
        )
        .expect("handoff marker Run ID is a UUID");
        assert_eq!(marker_run_id, run_id);
        let handoff_audits: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM audit_events \
                 WHERE tenant_id=$1 AND event_type='operations.job_handoff_completed' \
                   AND metadata->>'job_id'=$2 AND metadata->>'run_id'=$3",
                vec![
                    owner.tenant_id.into(),
                    job_id.to_string().into(),
                    run_id.to_string().into(),
                ],
            ))
            .await
            .expect("inspect the committed Job-to-Operation handoff Audit event")
            .expect("Job handoff Audit count row")
            .try_get_by("count")
            .expect("read Job handoff Audit count");
        assert_eq!(handoff_audits, 1, "handoff commits one Audit event");
        for resource_id in &resource_ids {
            assert!(
                !control_dir
                    .join(format!("apply-entered-{core_a_pid}-{resource_id}.json"))
                    .exists(),
                "the Adapter must not have been entered before the handoff crash"
            );
        }
    }

    let owners_before_crash = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE state='active')::bigint AS active, \
                    count(*) FILTER (WHERE owner_kind='operation' AND operation_run_id=$3)::bigint AS operation_owned \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), job_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect complete Job-origin Resource owner set before crash")
        .expect("Job-origin owner-set count row");
    let owner_total: i64 = owners_before_crash
        .try_get_by("total")
        .expect("read Resource owner count");
    let active_owner_total: i64 = owners_before_crash
        .try_get_by("active")
        .expect("read active Resource owner count");
    let operation_owner_total: i64 = owners_before_crash
        .try_get_by("operation_owned")
        .expect("read Operation-owned Resource count");
    assert_eq!(owner_total, resource_ids.len() as i64);
    assert_eq!(active_owner_total, resource_ids.len() as i64);
    assert_eq!(operation_owner_total, resource_ids.len() as i64);

    if !after_adapter_completion {
        let persisted_steps: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
                vec![owner.tenant_id.into(), run_id.into()],
            ))
            .await
            .expect("inspect phase Run steps before process death inside the Adapter")
            .expect("phase Run step count row")
            .try_get_by("count")
            .expect("read phase Run step count");
        assert_eq!(
            persisted_steps, 0,
            "no {crash_phase} result can be persisted while the Adapter is blocked"
        );
    }

    let kill_status = Command::new("kill")
        .args(["-KILL", &core_a_pid.to_string()])
        .status()
        .expect("send SIGKILL to the Core A process recorded by the test Adapter");
    assert!(kill_status.success(), "SIGKILL of Core A must succeed");

    let expired = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 AND generation=$4",
            vec![
                owner.tenant_id.into(),
                job_id.into(),
                stale_job_lease_owner.into(),
                job_generation.into(),
            ],
        ))
        .await
        .expect("expire only the crashed Job lease");
    assert_eq!(
        expired.rows_affected(),
        1,
        "expire exactly the targeted Job lease"
    );
    let run_expired = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_runs SET lease_until=clock_timestamp()-interval '1 second' \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 AND lease_generation=$4",
            vec![
                owner.tenant_id.into(),
                run_id.into(),
                stale_run_lease_owner.clone().into(),
                run_lease_generation.into(),
            ],
        ))
        .await
        .expect("expire only the crashed Job-origin Operation Run lease");
    assert_eq!(
        run_expired.rows_affected(),
        1,
        "expire exactly the targeted Operation Run lease"
    );

    let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    loop {
        let recovered: Option<(String, String, String)> = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT job.status AS job_status,attempt.status AS attempt_status,run.status AS run_status \
                 FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id \
                   AND attempt.attempt_number=job.attempts \
                 JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
                   AND run.job_attempt_number=job.attempts AND run.job_generation=job.generation AND run.execution_origin='job' \
                 WHERE job.tenant_id=$1 AND job.id=$2",
                vec![owner.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("poll Job / Attempt / Operation Run after peer-Core Recovery")
            .map(|row| {
                (
                    row.try_get_by("job_status").expect("read recovered Job status"),
                    row.try_get_by("attempt_status").expect("read recovered Attempt status"),
                    row.try_get_by("run_status").expect("read recovered Run status"),
                )
            });
        if recovered.as_ref().is_some_and(|(job, attempt, run)| {
            attempt == "lease_lost"
                && if after_job_operation_handoff {
                    job == "retry_waiting" && run == "failed"
                } else {
                    job == "indeterminate" && run == "indeterminate"
                }
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < recovery_deadline,
            "Core B Job Worker / Recovery did not reconcile the Job / Operation Run at the expected {} checkpoint while marking the crashed Attempt lease_lost; state: {recovered:?}",
            if after_job_operation_handoff {
                "pre-external-start handoff"
            } else {
                "post-external-start"
            }
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let recovery_event = if after_job_operation_handoff {
        "operations.job_run_failed_before_external_start"
    } else {
        "operations.job_run_indeterminate"
    };
    let recovery_audits: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events \
             WHERE tenant_id=$1 AND event_type=$4 \
               AND metadata->>'job_id'=$2 AND metadata->>'run_id'=$3",
            vec![
                owner.tenant_id.into(),
                job_id.to_string().into(),
                run_id.to_string().into(),
                recovery_event.into(),
            ],
        ))
        .await
        .expect("count Job-origin Recovery Audit events")
        .expect("Job-origin Recovery Audit count row")
        .try_get_by("count")
        .expect("read Job-origin Recovery Audit count");
    assert_eq!(
        recovery_audits, 1,
        "Job-origin Recovery emits one {recovery_event} Audit event"
    );

    let recovered_owners = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE state='indeterminate')::bigint AS indeterminate, \
                    count(*) FILTER (WHERE lease_expires_at='infinity'::timestamptz)::bigint AS infinite, \
                    count(*) FILTER (WHERE owner_kind='operation' AND operation_run_id=$3)::bigint AS operation_owned \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), job_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect complete Job-origin owner set after peer-Core Recovery")
        .expect("recovered Job-origin owner-set count row");
    let recovered_total: i64 = recovered_owners
        .try_get_by("total")
        .expect("read recovered Resource owner count");
    let indeterminate_total: i64 = recovered_owners
        .try_get_by("indeterminate")
        .expect("read Indeterminate Resource owner count");
    let infinite_total: i64 = recovered_owners
        .try_get_by("infinite")
        .expect("read infinite-expiry Resource owner count");
    let operation_owned_total: i64 = recovered_owners
        .try_get_by("operation_owned")
        .expect("read retained Operation-owned Resource count");
    if after_job_operation_handoff {
        assert_eq!(
            recovered_total, 0,
            "pre-effect Recovery releases the full owner set"
        );
        assert_eq!(indeterminate_total, 0);
        assert_eq!(infinite_total, 0);
        assert_eq!(operation_owned_total, 0);
    } else {
        assert_eq!(recovered_total, resource_ids.len() as i64);
        assert_eq!(indeterminate_total, resource_ids.len() as i64);
        assert_eq!(infinite_total, resource_ids.len() as i64);
        assert_eq!(operation_owned_total, resource_ids.len() as i64);
    }

    let stale_write = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_runs SET result=result||'{\"stale_job_crash_test_write\":true}'::jsonb \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 \
               AND lease_generation=$4 AND lease_until>clock_timestamp()",
            vec![
                owner.tenant_id.into(),
                run_id.into(),
                stale_run_lease_owner.into(),
                run_lease_generation.into(),
            ],
        ))
        .await
        .expect("attempt a stale Job-origin Run result write using its old lease fence");
    assert_eq!(
        stale_write.rows_affected(),
        0,
        "stale Run lease must reject result persistence"
    );

    let stale_steps: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
            vec![owner.tenant_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect Run steps after killed Job Adapter execution")
        .expect("Job-origin Run step count row")
        .try_get_by("count")
        .expect("read Job-origin Run step count");
    assert_eq!(
        stale_steps, 0,
        "no {crash_phase} result step may persist after process death"
    );

    let core_b_ready = Command::new("curl")
        .args(["--fail", "--silent", "--show-error"])
        .arg(format!("{core_b_url}/readyz"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("check that the peer Core remains Ready");
    assert!(
        core_b_ready.success(),
        "Core B must remain Ready during Job Recovery"
    );

    eprintln!(
        "Job-origin {} process-crash evidence: plan={plan_id}, job={job_id}, run={run_id}, crashed_core_pid={core_a_pid}, owners_after_recovery={recovered_total}, recovery_audits={recovery_audits}, stale_write_rows={}",
        if after_job_operation_handoff {
            "pre-external-start handoff"
        } else {
            crash_phase.as_str()
        },
        stale_write.rows_affected()
    );
    db.close()
        .await
        .expect("close Job-origin Apply Core process-crash test database connection");
}

struct DeviceAgentOperationsChild {
    child: Option<Child>,
}

impl DeviceAgentOperationsChild {
    fn spawn(command: &mut Command) -> Self {
        Self {
            child: Some(
                command
                    .spawn()
                    .expect("spawn isolated Device Agent / Core process"),
            ),
        }
    }

    fn try_wait(&mut self) -> Option<std::process::ExitStatus> {
        self.child
            .as_mut()
            .expect("process is running")
            .try_wait()
            .expect("inspect isolated process")
    }

    fn process_id(&self) -> u32 {
        self.child.as_ref().expect("process is running").id()
    }

    fn kill_and_wait(&mut self) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("process is running");
        if child
            .try_wait()
            .expect("inspect process before stop")
            .is_none()
        {
            let _ = child.kill();
        }
        child.wait().expect("wait for isolated process exit")
    }
}

impl Drop for DeviceAgentOperationsChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill();
            }
            let _ = child.wait();
        }
    }
}

struct DeviceAgentOperationsCore {
    process: DeviceAgentOperationsChild,
    url: String,
    log_path: PathBuf,
}

struct DeviceAgentOperationsTempDir(PathBuf);

impl Drop for DeviceAgentOperationsTempDir {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "preserving failed Device Agent integration artifacts at {}",
                self.0.display()
            );
            return;
        }
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct DeviceAgentOperationsAgent {
    config: DeviceAgentConfig,
    client: DeviceAgentClientConfig,
    log_path: PathBuf,
    crash_marker: Option<PathBuf>,
    process: DeviceAgentOperationsChild,
}

#[derive(Default)]
struct DeviceAgentOperationsAgentOptions {
    crash_on_command: bool,
    crash_before_command: bool,
    kill_core_after_command_pid: Option<u32>,
    ip_binary_override: Option<PathBuf>,
}

fn device_operations_log(path: &std::path::Path) -> (Stdio, Stdio) {
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true).write(true).mode(0o600);
    let output = options.open(path).expect("open private process log");
    let error = output.try_clone().expect("clone private process log");
    (Stdio::from(output), Stdio::from(error))
}

fn device_operations_write_private(path: &std::path::Path, bytes: &[u8]) {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true).mode(0o600);
    let mut file = options
        .open(path)
        .expect("create private Device Agent file");
    file.write_all(bytes)
        .expect("write private Device Agent file");
    file.sync_all().expect("sync private Device Agent file");
}

fn device_agent_mtu_verify_drift_wrapper(
    root: &std::path::Path,
    resource_id: Uuid,
    interface: &str,
    planned_mtu: u64,
    drift_mtu: u64,
) -> (PathBuf, PathBuf) {
    let directory = root.join(resource_id.to_string());
    fs::create_dir_all(&directory).expect("create MTU drift Agent directory");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
        .expect("protect MTU drift Agent directory");

    let wrapper = directory.join("ip-mtu-verify-drift-wrapper");
    let marker = directory.join("mtu-verify-drift-injected");
    let quoted_interface = interface.replace('\'', "'\\''");
    let quoted_marker = marker.display().to_string().replace('\'', "'\\''");
    let script = format!(
        "#!/usr/bin/env bash\n\
         set -euo pipefail\n\
         /usr/sbin/ip \"$@\"\n\
         if [[ \"$#\" -eq 6 && \"$1\" == link && \"$2\" == set && \\
              \"$3\" == dev && \"$4\" == '{quoted_interface}' && \\
              \"$5\" == mtu && \"$6\" == '{planned_mtu}' && \\
              ! -e '{quoted_marker}' ]]; then\n\
           /usr/sbin/ip link set dev '{quoted_interface}' mtu '{drift_mtu}'\n\
           printf '%s\\n' injected > '{quoted_marker}'\n\
           sync -f '{quoted_marker}'\n\
         fi\n"
    );
    fs::write(&wrapper, script).expect("write isolated MTU Verify-drift wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700))
        .expect("make MTU Verify-drift wrapper executable");
    (wrapper, marker)
}

fn device_agent_mtu_drift_then_crash_rollback_wrapper(
    root: &std::path::Path,
    resource_id: Uuid,
    interface: &str,
    planned_mtu: u64,
    drift_mtu: u64,
    rollback_mtu: u64,
) -> (PathBuf, PathBuf, PathBuf) {
    let directory = root.join(resource_id.to_string());
    fs::create_dir_all(&directory).expect("create Indeterminate Rollback Agent directory");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
        .expect("protect Indeterminate Rollback Agent directory");

    let wrapper = directory.join("ip-mtu-drift-crash-rollback-wrapper");
    let drift_marker = directory.join("mtu-verify-drift-injected");
    let rollback_marker = directory.join("mtu-rollback-applied-agent-stopped");
    let quoted_interface = interface.replace('\'', "'\\''");
    let quoted_drift_marker = drift_marker.display().to_string().replace('\'', "'\\''");
    let quoted_rollback_marker = rollback_marker.display().to_string().replace('\'', "'\\''");
    let script = format!(
        "#!/usr/bin/env bash\nset -euo pipefail\n/usr/sbin/ip \"$@\"\nif [[ \"$#\" -eq 6 && \"$1\" == link && \"$2\" == set && \"$3\" == dev && \"$4\" == '{quoted_interface}' && \"$5\" == mtu && \"$6\" == '{planned_mtu}' && ! -e '{quoted_drift_marker}' ]]; then\n/usr/sbin/ip link set dev '{quoted_interface}' mtu '{drift_mtu}'\nprintf '%s\\n' drift > '{quoted_drift_marker}'\nsync -f '{quoted_drift_marker}'\nelif [[ \"$#\" -eq 6 && \"$1\" == link && \"$2\" == set && \"$3\" == dev && \"$4\" == '{quoted_interface}' && \"$5\" == mtu && \"$6\" == '{rollback_mtu}' && -e '{quoted_drift_marker}' && ! -e '{quoted_rollback_marker}' ]]; then\nprintf '%s\\n' applied > '{quoted_rollback_marker}'\nsync -f '{quoted_rollback_marker}'\nkill -KILL \"$PPID\"\nfi\n"
    );
    fs::write(&wrapper, script).expect("write Indeterminate Rollback Agent wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700))
        .expect("make Indeterminate Rollback Agent wrapper executable");
    (wrapper, drift_marker, rollback_marker)
}

impl DeviceAgentOperationsAgent {
    async fn create(
        root: &std::path::Path,
        config_directory: &std::path::Path,
        tenant_id: Uuid,
        resource_id: Uuid,
        interface: &str,
        options: DeviceAgentOperationsAgentOptions,
    ) -> Self {
        let directory = root.join(resource_id.to_string());
        let state_directory = directory.join("state");
        let socket_directory = directory.join("socket");
        fs::create_dir_all(&state_directory).expect("create Agent state directory");
        fs::create_dir_all(&socket_directory).expect("create Agent socket directory");
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
            .expect("protect Agent directory");
        fs::set_permissions(&state_directory, fs::Permissions::from_mode(0o700))
            .expect("protect Agent state directory");
        fs::set_permissions(&socket_directory, fs::Permissions::from_mode(0o700))
            .expect("protect Agent socket directory");

        let mut key = [0_u8; 32];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut key))
            .expect("generate Agent shared key");
        let key_path = state_directory.join("agent.key");
        device_operations_write_private(&key_path, &key);

        let device_identity = Uuid::new_v4();
        let device_epoch = Uuid::new_v4();
        let database_path = state_directory.join("agent.sqlite");
        let socket_path = socket_directory.join("agent.sock");
        let crash_marker = (options.crash_on_command
            || options.kill_core_after_command_pid.is_some())
        .then(|| directory.join("agent-command-crash-checkpoint"));
        let ip_binary = if let Some(core_pid) = options.kill_core_after_command_pid {
            let wrapper = directory.join("ip-kill-core-after-command-wrapper");
            let marker = crash_marker
                .as_ref()
                .expect("Core-stop Agent wrapper has a marker")
                .display()
                .to_string()
                .replace('\'', "'\\''");
            let release = directory.join("agent-command-release");
            let release = release.display().to_string().replace('\'', "'\\''");
            let script = format!(
                "#!/usr/bin/env bash\nset -euo pipefail\n/usr/sbin/ip \"$@\"\nprintf '%s\\n' applied > '{marker}'\nsync -f '{marker}'\nkill -KILL {core_pid}\nwhile [[ ! -e '{release}' ]]; do sleep 0.01; done\n"
            );
            fs::write(&wrapper, script).expect("write isolated Agent-to-Core crash wrapper");
            fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700))
                .expect("make Agent-to-Core crash wrapper executable");
            wrapper
        } else if let Some(marker_path) = crash_marker.as_ref() {
            let wrapper = directory.join("ip-agent-crash-wrapper");
            let marker = marker_path.display().to_string().replace('\'', "'\\''");
            let script = if options.crash_before_command {
                format!(
                    "#!/usr/bin/env bash\nset -euo pipefail\nprintf '%s\\n' not-applied > '{marker}'\nsync -f '{marker}'\nkill -KILL \"$PPID\"\nexit 137\n"
                )
            } else {
                format!(
                    "#!/usr/bin/env bash\nset -euo pipefail\n/usr/sbin/ip \"$@\"\nprintf '%s\\n' applied > '{marker}'\nsync -f '{marker}'\nkill -KILL \"$PPID\"\n"
                )
            };
            fs::write(&wrapper, script).expect("write isolated Agent crash wrapper");
            fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700))
                .expect("make isolated Agent crash wrapper executable");
            wrapper
        } else {
            options
                .ip_binary_override
                .unwrap_or_else(|| PathBuf::from("/usr/sbin/ip"))
        };
        let config = DeviceAgentConfig {
            tenant_id,
            resource_id,
            device_identity,
            device_epoch,
            database_path: database_path.clone(),
            socket_path: socket_path.clone(),
            shared_key_file: key_path.clone(),
            allowed_interfaces: vec![interface.to_owned()],
            ip_binary: ip_binary.clone(),
            bridge_binary: PathBuf::from("/usr/sbin/bridge"),
        };
        DeviceAgent::provision(config.clone())
            .await
            .expect("provision independent durable Device Agent SQLite store");
        let client = DeviceAgentClientConfig {
            tenant_id,
            resource_id,
            device_identity,
            device_epoch,
            socket_path: socket_path.clone(),
            shared_key_file: key_path.clone(),
        };
        let client_path = config_directory.join(format!("{resource_id}.json"));
        device_operations_write_private(
            &client_path,
            &serde_json::to_vec(&json!({
                "tenant_id":tenant_id,
                "resource_id":resource_id,
                "device_identity":device_identity,
                "device_epoch":device_epoch,
                "socket_path":socket_path,
                "shared_key_file":key_path
            }))
            .expect("encode protected Core Agent enrollment config"),
        );

        let log_path = directory.join("agent.log");
        let process = Self::spawn_process(&config, &log_path);
        let mut agent = Self {
            config,
            client,
            log_path,
            crash_marker,
            process,
        };
        agent.wait_ready().await;
        agent
    }

    fn spawn_process(
        config: &DeviceAgentConfig,
        log_path: &std::path::Path,
    ) -> DeviceAgentOperationsChild {
        let mut command = Command::new("target/debug/marron-device-agent");
        command
            .arg("run")
            .env(
                "MARRON_DEVICE_AGENT_TENANT_ID",
                config.tenant_id.to_string(),
            )
            .env(
                "MARRON_DEVICE_AGENT_RESOURCE_ID",
                config.resource_id.to_string(),
            )
            .env(
                "MARRON_DEVICE_AGENT_DEVICE_IDENTITY",
                config.device_identity.to_string(),
            )
            .env(
                "MARRON_DEVICE_AGENT_DEVICE_EPOCH",
                config.device_epoch.to_string(),
            )
            .env("MARRON_DEVICE_AGENT_DATABASE_PATH", &config.database_path)
            .env("MARRON_DEVICE_AGENT_SOCKET_PATH", &config.socket_path)
            .env(
                "MARRON_DEVICE_AGENT_SHARED_KEY_FILE",
                &config.shared_key_file,
            )
            .env(
                "MARRON_DEVICE_AGENT_ALLOWED_INTERFACES",
                config.allowed_interfaces.join(","),
            )
            .env("MARRON_DEVICE_AGENT_IP_BINARY", &config.ip_binary)
            .env("MARRON_DEVICE_AGENT_BRIDGE_BINARY", &config.bridge_binary)
            .env("MARRON_DEVICE_AGENT_TEST_ALLOW_ISOLATED_NETNS", "1")
            .env("RUST_LOG", "warn");
        let (stdout, stderr) = device_operations_log(log_path);
        command.stdout(stdout).stderr(stderr);
        DeviceAgentOperationsChild::spawn(&mut command)
    }

    async fn wait_ready(&mut self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let ready = StdUnixStream::connect(&self.client.socket_path).and_then(|mut stream| {
                stream.set_read_timeout(Some(Duration::from_secs(1)))?;
                stream.write_all(
                    b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )?;
                let mut response = [0_u8; 128];
                let length = std::io::Read::read(&mut stream, &mut response)?;
                if String::from_utf8_lossy(&response[..length]).starts_with("HTTP/1.1 200") {
                    Ok(())
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "Device Agent health endpoint is not Ready",
                    ))
                }
            });
            if ready.is_ok() {
                return;
            }
            assert!(
                self.process.process_alive(),
                "Device Agent exited before its socket appeared: {}\n{}",
                self.log_path.display(),
                fs::read_to_string(&self.log_path)
                    .unwrap_or_else(|error| format!("<could not read Agent log: {error}>"))
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "Device Agent did not become ready"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn restart(&mut self) {
        self.process.kill_and_wait();
        self.process = Self::spawn_process(&self.config, &self.log_path);
        self.wait_ready().await;
    }
}

impl DeviceAgentOperationsChild {
    fn process_alive(&mut self) -> bool {
        self.try_wait().is_none()
    }
}

impl DeviceAgentOperationsCore {
    fn start(
        database_url: &str,
        tenant_id: Uuid,
        resource_ids: &[Uuid],
        agent_config_directory: &std::path::Path,
        port: u16,
        root: &std::path::Path,
        enable_job_handler: bool,
    ) -> Self {
        Self::start_with_mutating_job_handler(
            database_url,
            tenant_id,
            resource_ids,
            agent_config_directory,
            port,
            root,
            enable_job_handler,
            true,
        )
    }

    fn start_recovery_peer(
        database_url: &str,
        tenant_id: Uuid,
        resource_ids: &[Uuid],
        agent_config_directory: &std::path::Path,
        port: u16,
        root: &std::path::Path,
    ) -> Self {
        Self::start_with_mutating_job_handler(
            database_url,
            tenant_id,
            resource_ids,
            agent_config_directory,
            port,
            root,
            false,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start_with_mutating_job_handler(
        database_url: &str,
        tenant_id: Uuid,
        resource_ids: &[Uuid],
        agent_config_directory: &std::path::Path,
        port: u16,
        root: &std::path::Path,
        enable_job_handler: bool,
        enable_mutating_job_handler: bool,
    ) -> Self {
        let url = format!("http://127.0.0.1:{port}");
        let log_path = root.join(format!("core-{port}.log"));
        let mut command = Command::new("target/debug/marron-core-test-harness");
        command
            .env("MARRON_DATABASE_URL", database_url)
            .env("MARRON_LISTEN_ADDR", format!("127.0.0.1:{port}"))
            .env("MARRON_TEST_DEVICE_AGENT_ADAPTER", "enabled")
            .env("MARRON_ENABLE_DEVICE_AGENT_MUTATIONS", "1")
            .env("MARRON_DEVICE_AGENT_CONFIG_DIR", agent_config_directory)
            .env("MARRON_LINUX_NATIVE_TENANT_ID", tenant_id.to_string())
            .env(
                "MARRON_LINUX_NATIVE_RESOURCE_IDS",
                resource_ids
                    .iter()
                    .map(Uuid::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .env("MARRON_LOG_LEVEL", "info");
        if enable_mutating_job_handler {
            command.env("MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS", "1");
        }
        if enable_job_handler {
            command.env("MARRON_TEST_APPLY_JOB_HANDLER", "enabled");
        }
        let (stdout, stderr) = device_operations_log(&log_path);
        command.stdout(stdout).stderr(stderr);
        Self {
            process: DeviceAgentOperationsChild::spawn(&mut command),
            url,
            log_path,
        }
    }

    async fn wait_ready(&mut self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            if Command::new("curl")
                .args(["--fail", "--silent"])
                .arg(format!("{}/readyz", self.url))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|status| status.success())
            {
                return;
            }
            assert!(
                self.process.process_alive(),
                "Core exited before Ready: {}",
                self.log_path.display()
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "Core did not become Ready"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

async fn create_device_agent_operation_plan(
    db: &sea_orm::DatabaseConnection,
    core_url: &str,
    owner: &Identity,
    approver: &Identity,
    resource_specs: &[(Uuid, String)],
    title: &str,
    mtu: u64,
) -> (Uuid, String) {
    create_device_agent_action_plan(
        db,
        core_url,
        owner,
        approver,
        resource_specs,
        title,
        json!({"action":"set_mtu","mtu":mtu}),
    )
    .await
}

async fn create_device_agent_action_plan(
    db: &sea_orm::DatabaseConnection,
    core_url: &str,
    owner: &Identity,
    approver: &Identity,
    resource_specs: &[(Uuid, String)],
    title: &str,
    desired_state: Value,
) -> (Uuid, String) {
    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,$3,'linux-native',$4)",
        vec![source_id.into(), owner.tenant_id.into(), title.to_owned().into(), owner.principal_id.into()],
    ))
    .await
    .expect("create Device Agent Discovery source");

    let mut authorization_ids = serde_json::Map::new();
    for (resource_id, interface) in resource_specs {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3) ON CONFLICT (id) DO NOTHING",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("{title}-{interface}").into(),
            ],
        ))
        .await
        .expect("create Device Agent target Resource");
        let authorization_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO discovery_authorizations \
             (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) \
             VALUES ($1,$2,$3,$4,'linux-native','[]'::jsonb,$5,$6,true,true,true,$7)",
            vec![
                authorization_id.into(),
                owner.tenant_id.into(),
                source_id.into(),
                (*resource_id).into(),
                json!([
                    "state.read", "discovery.interfaces", "discovery.addresses", "discovery.routes", "discovery.vlans",
                    "config.validate", "config.backup", "config.verify", "config.apply", "config.rollback"
                ]).into(),
                json!({"tenant_id":owner.tenant_id,"resource_id":resource_id,"interface":interface}).into(),
                owner.principal_id.into(),
            ],
        ))
        .await
        .expect("create Resource-bound Linux Native authorization");
        authorization_ids.insert(resource_id.to_string(), json!(authorization_id));
    }

    let resource_ids = resource_specs.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let (status, created) = core_process_http_post(
        core_url,
        "/api/v1/operations/plans",
        &owner.token,
        &json!({
            "title":title,
            "operation":"configure-interface",
            "adapter_id":"linux-native",
            "resource_ids":resource_ids,
            "authorization_ids":authorization_ids,
            "desired_state":desired_state
        }),
    );
    assert_eq!(status, 201, "create real Linux Native Plan: {created}");
    let plan_id = Uuid::parse_str(created["id"].as_str().expect("created Plan ID"))
        .expect("created Plan ID is a UUID");
    let (status, preview) = core_process_http_post(
        core_url,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        &owner.token,
        &json!({}),
    );
    assert_eq!(status, 200, "preview real Linux Native Plan: {preview}");
    let digest = preview["plan_digest"]
        .as_str()
        .expect("Preview returns Plan digest")
        .to_owned();
    let (status, approval) = core_process_http_post(
        core_url,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        &approver.token,
        &json!({"plan_digest":digest,"decision":"approved","comment":"approve isolated PostgreSQL Device Agent verification"}),
    );
    assert_eq!(status, 200, "approve real Linux Native Plan: {approval}");
    (plan_id, digest)
}

fn spawn_device_agent_operations_post(
    url: &str,
    path: &str,
    token: &str,
    payload: &Value,
) -> Child {
    Command::new("curl")
        .args([
            "--silent",
            "--show-error",
            "--max-time",
            "120",
            "--output",
            "/dev/null",
            "-X",
            "POST",
            "-H",
        ])
        .arg(format!("Authorization: Bearer {token}"))
        .args(["-H", "Content-Type: application/json", "--data-binary"])
        .arg(payload.to_string())
        .arg(format!("{url}{path}"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start in-flight real Operations Apply request")
}

async fn wait_device_agent_marker(path: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "Device Agent did not reach its crash checkpoint: {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_linux_network_snapshot_stable(interfaces: &[&str]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut previous_routes: Option<(Vec<u8>, Vec<u8>)> = None;
    let mut stable_route_observations = 0;
    loop {
        let mut addresses_ready = true;
        for interface in interfaces {
            let output = Command::new("/usr/sbin/ip")
                .args(["-j", "address", "show", "dev", interface])
                .output()
                .expect("inspect isolated interface address state");
            assert!(output.status.success());
            let state: Value = serde_json::from_slice(&output.stdout)
                .expect("decode isolated interface address state");
            let has_tentative_address = state.as_array().is_some_and(|links| {
                links.iter().any(|link| {
                    link.get("addr_info")
                        .and_then(Value::as_array)
                        .is_some_and(|addresses| {
                            addresses.iter().any(|address| {
                                address
                                    .get("tentative")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false)
                                    || address.get("flags").and_then(Value::as_array).is_some_and(
                                        |flags| flags.iter().any(|flag| flag == "tentative"),
                                    )
                            })
                        })
                })
            });
            if has_tentative_address {
                addresses_ready = false;
                break;
            }
        }
        let ipv4_routes = Command::new("/usr/sbin/ip")
            .args(["-j", "route", "show", "table", "all"])
            .output()
            .expect("inspect isolated IPv4 route snapshot");
        assert!(ipv4_routes.status.success());
        let ipv6_routes = Command::new("/usr/sbin/ip")
            .args(["-j", "-6", "route", "show", "table", "all"])
            .output()
            .expect("inspect isolated IPv6 route snapshot");
        assert!(ipv6_routes.status.success());
        let current_routes = (ipv4_routes.stdout, ipv6_routes.stdout);
        if addresses_ready && previous_routes.as_ref() == Some(&current_routes) {
            stable_route_observations += 1;
            if stable_route_observations >= 5 {
                return;
            }
        } else {
            stable_route_observations = 0;
        }
        previous_routes = Some(current_routes);
        assert!(
            tokio::time::Instant::now() < deadline,
            "isolated interface address / route snapshot did not settle"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_operation_run_status(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    expected: &str,
) -> Uuid {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut last_observed = "no Operation Run row".to_owned();
    loop {
        if let Some(row) = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT id,status,error,summary FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 ORDER BY started_at DESC,id DESC LIMIT 1",
                vec![tenant_id.into(), plan_id.into()],
            ))
            .await
            .expect("poll real Operation Run")
        {
            let run_id: Uuid = row.try_get_by("id").expect("read Operation Run ID");
            let status: String = row.try_get_by("status").expect("read Operation Run status");
            let error: Option<String> = row.try_get_by("error").expect("read Operation Run error");
            let summary: Option<String> = row.try_get_by("summary").expect("read Operation Run summary");
            last_observed = format!("run={run_id} status={status} error={error:?} summary={summary:?}");
            if status == expected {
                return run_id;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Operation Run did not reach status {expected}; last observation: {last_observed}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn assert_indeterminate_device_owner_set(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    expected_commands_indeterminate: i64,
) {
    let run_status: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND id=$3",
            vec![tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("read persisted Device Agent Operation Run")
        .expect("Device Agent Operation Run exists")
        .try_get_by("status")
        .expect("decode Device Agent Operation Run status");
    assert_eq!(run_status, "indeterminate");
    let owners = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, count(*) FILTER (WHERE state='indeterminate')::bigint AS indeterminate, \
                    count(*) FILTER (WHERE lease_expires_at='infinity'::timestamptz)::bigint AS infinite \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3",
            vec![tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect complete Resource ownership after real Agent uncertainty")
        .expect("Resource owner set row");
    let total: i64 = owners.try_get_by("total").expect("read owner count");
    let indeterminate: i64 = owners
        .try_get_by("indeterminate")
        .expect("read Indeterminate owner count");
    let infinite: i64 = owners
        .try_get_by("infinite")
        .expect("read permanently fenced owner count");
    assert_eq!(
        total, 2,
        "the complete two-Resource owner set remains present"
    );
    assert_eq!(
        indeterminate, 2,
        "both Resource owners remain Indeterminate"
    );
    assert_eq!(infinite, 2, "both Resource owners retain an infinite lease");

    let commands = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, count(*) FILTER (WHERE status='indeterminate')::bigint AS indeterminate, \
                    count(*) FILTER (WHERE status='succeeded')::bigint AS succeeded \
             FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2",
            vec![tenant_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect PostgreSQL Device Agent command records")
        .expect("Device Agent command count row");
    let command_total: i64 = commands.try_get_by("total").expect("read command count");
    let command_indeterminate: i64 = commands
        .try_get_by("indeterminate")
        .expect("read Indeterminate command count");
    let command_succeeded: i64 = commands
        .try_get_by("succeeded")
        .expect("read succeeded command count");
    assert_eq!(command_total, 2);
    assert_eq!(command_indeterminate, expected_commands_indeterminate);
    assert_eq!(command_succeeded, 2 - expected_commands_indeterminate);
}

#[derive(Clone, Copy)]
enum JobResolutionCrashPoint {
    OperationResolutionInsert,
    OwnerReturnUpdate,
}

#[derive(Clone, Copy)]
enum JobResolutionCrashDecision {
    ConfirmFailed,
    ConfirmNotApplied,
}

/// Stop one Core after the Device Agents have durably accepted a Job-origin
/// human Resolution, but before PostgreSQL can commit the selected boundary.
/// The peer Core must be able to retry the same operator decision and commit
/// exactly one Resolution / Audit / Outbox set.
#[allow(clippy::too_many_arguments)]
async fn run_job_resolution_core_stop_case(
    db: &sea_orm::DatabaseConnection,
    database_url: &str,
    owner: &Identity,
    approver: &Identity,
    core_a: &mut DeviceAgentOperationsCore,
    core_b_url: &str,
    resource_specs: &[(Uuid, String)],
    agents: &mut [DeviceAgentOperationsAgent],
    all_resource_ids: &[Uuid],
    config_directory: &std::path::Path,
    port_a: u16,
    root: &std::path::Path,
    title: &str,
    desired_mtu: u64,
    crash_point: JobResolutionCrashPoint,
    decision: JobResolutionCrashDecision,
) {
    assert_eq!(resource_specs.len(), 2);
    let unknown_resource_ids = match decision {
        JobResolutionCrashDecision::ConfirmFailed => vec![resource_specs[0].0],
        JobResolutionCrashDecision::ConfirmNotApplied => {
            vec![resource_specs[0].0, resource_specs[1].0]
        }
    };
    for resource_id in &unknown_resource_ids {
        let agent = agents
            .iter()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("Resolution crash Resource has an Agent");
        if let Some(marker) = agent.crash_marker.as_ref()
            && marker.exists()
        {
            fs::remove_file(marker).expect("clear prior Device Agent crash marker");
        }
    }

    let (plan_id, plan_digest) = create_device_agent_operation_plan(
        db,
        &core_a.url,
        owner,
        approver,
        resource_specs,
        title,
        desired_mtu,
    )
    .await;
    let job_id = create_device_agent_job(
        &core_a.url,
        owner,
        &resource_specs
            .iter()
            .map(|(resource_id, _)| *resource_id)
            .collect::<Vec<_>>(),
        plan_id,
        &plan_digest,
    )
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let run_id = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("poll Job before Resolution Core-stop case")
            .expect("Resolution Core-stop Job exists");
        let status: String = row
            .try_get_by("status")
            .expect("decode Resolution Core-stop Job status");
        if status == "indeterminate" {
            let run = db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT id FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at DESC LIMIT 1",
                    vec![owner.tenant_id.into(), job_id.into()],
                ))
                .await
                .expect("read Resolution Core-stop Operation Run")
                .expect("Resolution Core-stop Run exists");
            break run
                .try_get_by("id")
                .expect("decode Resolution Core-stop Run ID");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Job did not become Indeterminate before the Resolution Core-stop case"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    for resource_id in &unknown_resource_ids {
        let agent = agents
            .iter_mut()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("uncertain Resolution Resource has its dedicated Agent");
        let marker = agent
            .crash_marker
            .clone()
            .expect("uncertain Resolution Agent is configured with a crash wrapper");
        wait_device_agent_marker(&marker).await;
        agent.restart().await;
    }
    assert_indeterminate_device_owner_set(
        db,
        owner.tenant_id,
        plan_id,
        run_id,
        unknown_resource_ids.len() as i64,
    )
    .await;

    let mut observed_interfaces = Vec::with_capacity(resource_specs.len());
    for (resource_id, interface) in resource_specs {
        let output = Command::new("/usr/sbin/ip")
            .args(["-j", "link", "show", "dev", interface])
            .output()
            .expect("inspect dummy interface before human Resolution");
        assert!(
            output.status.success(),
            "inspect isolated interface {interface}"
        );
        let state: Value =
            serde_json::from_slice(&output.stdout).expect("decode dummy interface state");
        let observed_mtu = state[0]["mtu"]
            .as_u64()
            .expect("dummy interface exposes its MTU");
        if unknown_resource_ids.contains(resource_id) {
            assert_eq!(
                observed_mtu, 1500,
                "unknown command left {interface} unchanged"
            );
        } else {
            assert_eq!(
                observed_mtu, desired_mtu,
                "peer command changed {interface}"
            );
        }
        observed_interfaces.push(json!({
            "resource_id":resource_id,
            "interface":interface,
            "mtu":observed_mtu
        }));

        let command = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
                vec![owner.tenant_id.into(), run_id.into(), (*resource_id).into()],
            ))
            .await
            .expect("read per-Resource command before Resolution")
            .expect("per-Resource command exists");
        let operation_id: Uuid = command
            .try_get_by("operation_id")
            .expect("decode per-Resource operation ID");
        let agent = agents
            .iter()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("per-Resource command Agent exists");
        let status = device_agent::lookup_device_operation_status(&agent.client, operation_id)
            .await
            .expect("inspect Agent status before human Resolution")
            .expect("Agent command is queryable");
        assert_eq!(
            status.status,
            if unknown_resource_ids.contains(resource_id) {
                "unknown"
            } else {
                "succeeded"
            }
        );
    }

    let resolution_payload = match decision {
        JobResolutionCrashDecision::ConfirmFailed => json!({
            "rationale":"The partial Apply failed; the unresolved Resource was verified unchanged.",
            "evidence":{
                "source":"isolated-network-namespace-interface-inspection",
                "observed_interfaces":observed_interfaces,
                "device_operation_resolutions":[{
                    "resource_id":resource_specs[0].0,
                    "decision":"confirmed_not_applied"
                }]
            },
            "decision":{
                "decision":"confirm_failed",
                "code":"operator_confirmed_failure",
                "message":"The operator confirmed that the partial Apply failed."
            }
        }),
        JobResolutionCrashDecision::ConfirmNotApplied => json!({
            "rationale":"Both isolated interfaces remain unchanged and both commands stopped before invoking iproute2.",
            "evidence":{
                "source":"isolated-network-namespace-interface-inspection",
                "observed_interfaces":observed_interfaces
            },
            "decision":{"decision":"confirm_not_applied"}
        }),
    };
    let task_binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("read Resolution Core-stop WorkPlan Task binding")
        .expect("Resolution Core-stop Job Task binding exists");
    let task_id: Uuid = task_binding
        .try_get_by("task_id")
        .expect("decode Resolution Core-stop Task ID");
    let path = format!("/api/v1/work-plan-tasks/{task_id}/jobs/{job_id}/resolve");

    let suffix = run_id.simple().to_string();
    let trigger = format!("t_job_res_crash_{suffix}");
    let function = format!("f_job_res_crash_{suffix}");
    let (function_sql, trigger_sql, activity_query, boundary_label) = match crash_point {
        JobResolutionCrashPoint::OperationResolutionInsert => (
            format!(
                r#"CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.run_id = '{run_id}' THEN PERFORM pg_sleep(5); END IF; RETURN NEW; END $$"#
            ),
            format!(
                "CREATE TRIGGER {trigger} BEFORE INSERT ON operation_run_resolutions FOR EACH ROW EXECUTE FUNCTION {function}()"
            ),
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%INSERT INTO operation_run_resolutions%') AS waiting",
            "operation_run_resolutions INSERT",
        ),
        JobResolutionCrashPoint::OwnerReturnUpdate => (
            format!(
                r#"CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.operation_run_id = '{run_id}' AND OLD.owner_kind = 'operation' AND NEW.owner_kind = 'job' AND pg_try_advisory_xact_lock(39101,hashtext('{run_id}')) THEN PERFORM pg_sleep(5); END IF; RETURN NEW; END $$"#
            ),
            format!(
                "CREATE TRIGGER {trigger} BEFORE UPDATE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {function}()"
            ),
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%UPDATE resource_execution_ownerships%') AS waiting",
            "Resource owner return UPDATE",
        ),
    };
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        function_sql,
    ))
    .await
    .expect("create Job Resolution Core-stop trigger function");
    let trigger_table = match crash_point {
        JobResolutionCrashPoint::OperationResolutionInsert => "operation_run_resolutions",
        JobResolutionCrashPoint::OwnerReturnUpdate => "resource_execution_ownerships",
    };
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        trigger_sql,
    ))
    .await
    .expect("install Job Resolution Core-stop trigger");

    let mut resolution_request =
        spawn_device_agent_operations_post(&core_a.url, &path, &owner.token, &resolution_payload);
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                activity_query,
            ))
            .await
            .expect("inspect Job Resolution Core-stop trigger")
            .expect("Core-stop trigger activity row")
            .try_get_by::<bool, _>("waiting")
            .expect("decode Core-stop trigger activity");
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "Core did not reach the {boundary_label} boundary"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let stopped_core_status = core_a.process.kill_and_wait();
    assert!(
        !stopped_core_status.success(),
        "Core A must stop during {boundary_label}"
    );
    let request_status = resolution_request
        .wait()
        .expect("wait for HTTP Resolution request after Core stop");
    assert!(
        !request_status.success(),
        "the interrupted Core cannot return a committed {boundary_label} Resolution"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {trigger} ON {trigger_table}"),
    ))
    .await
    .expect("remove Job Resolution Core-stop trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {function}()"),
    ))
    .await
    .expect("remove Job Resolution Core-stop trigger function");

    // The database transaction rolled back, while each Agent's signed human
    // decision remains durable and queryable for the peer Core retry.
    assert_indeterminate_device_owner_set(
        db,
        owner.tenant_id,
        plan_id,
        run_id,
        unknown_resource_ids.len() as i64,
    )
    .await;
    let rollback = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            r#"SELECT job.status AS job_status,run.status AS run_status,
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions,
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions,
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits,
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox,
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3 AND owner_kind='operation' AND state='indeterminate')::bigint AS operation_owners,
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 AND owner_kind='job')::bigint AS job_owners
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3"#,
            vec![
                owner.tenant_id.into(),
                job_id.into(),
                run_id.into(),
                run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect Job Resolution rollback after Core stop")
        .expect("Job Resolution rollback state row");
    assert_eq!(
        rollback.try_get_by::<String, _>("job_status").unwrap(),
        "indeterminate"
    );
    assert_eq!(
        rollback.try_get_by::<String, _>("run_status").unwrap(),
        "indeterminate"
    );
    assert_eq!(
        rollback.try_get_by::<i64, _>("operation_owners").unwrap(),
        2
    );
    assert_eq!(rollback.try_get_by::<i64, _>("job_owners").unwrap(), 0);
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            rollback.try_get_by::<i64, _>(column).unwrap(),
            0,
            "{column} must roll back when Core stops at {boundary_label}"
        );
    }

    for (resource_id, _) in resource_specs {
        let command = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
                vec![owner.tenant_id.into(), run_id.into(), (*resource_id).into()],
            ))
            .await
            .expect("read Agent command after Core-stop rollback")
            .expect("Agent command survives Core-stop rollback");
        let operation_id: Uuid = command
            .try_get_by("operation_id")
            .expect("decode Agent operation ID after Core-stop rollback");
        let agent = agents
            .iter()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("Agent exists for Core-stop Resource");
        let status = device_agent::lookup_device_operation_status(&agent.client, operation_id)
            .await
            .expect("read durable Agent Resolution after Core stop")
            .expect("Agent command remains queryable after Core stop");
        assert_eq!(
            status.status,
            if unknown_resource_ids.contains(resource_id) {
                "failed"
            } else {
                "succeeded"
            },
            "Agent decision remains durable after Core stops at {boundary_label}"
        );
    }

    let (retry_status, retry_body) =
        core_process_http_post(core_b_url, &path, &owner.token, &resolution_payload);
    assert_eq!(
        retry_status, 200,
        "peer Core must retry the Agent reconciliation after {boundary_label}: {retry_body}"
    );
    let (expected_job_status, expected_run_decision, expected_job_owners) = match decision {
        JobResolutionCrashDecision::ConfirmFailed => ("failed", "confirmed_failed", 0_i64),
        JobResolutionCrashDecision::ConfirmNotApplied => {
            ("retry_waiting", "confirmed_not_applied", 2_i64)
        }
    };
    assert_eq!(retry_body["status"], expected_job_status);
    let final_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            r#"SELECT job.status AS job_status,run.status AS run_status,
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3)::bigint AS owner_count,
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 AND owner_kind='job' AND state='active')::bigint AS job_owners,
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions,
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3 AND decision=$5)::bigint AS run_resolutions,
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits,
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox,
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$3 AND status='failed')::bigint AS failed_commands,
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$3 AND status='succeeded')::bigint AS succeeded_commands
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3"#,
            vec![
                owner.tenant_id.into(),
                job_id.into(),
                run_id.into(),
                run_id.to_string().into(),
                expected_run_decision.into(),
            ],
        ))
        .await
        .expect("inspect peer-Core Job Resolution retry")
        .expect("peer-Core final Resolution state row");
    assert_eq!(
        final_state.try_get_by::<String, _>("job_status").unwrap(),
        expected_job_status
    );
    assert_eq!(
        final_state.try_get_by::<String, _>("run_status").unwrap(),
        "failed"
    );
    assert_eq!(final_state.try_get_by::<i64, _>("owner_count").unwrap(), 0);
    assert_eq!(
        final_state.try_get_by::<i64, _>("job_owners").unwrap(),
        expected_job_owners
    );
    assert_eq!(
        final_state.try_get_by::<i64, _>("failed_commands").unwrap(),
        unknown_resource_ids.len() as i64
    );
    assert_eq!(
        final_state
            .try_get_by::<i64, _>("succeeded_commands")
            .unwrap(),
        2 - unknown_resource_ids.len() as i64
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            final_state.try_get_by::<i64, _>(column).unwrap(),
            1,
            "{column} commits exactly once after peer-Core retry"
        );
    }

    *core_a = DeviceAgentOperationsCore::start(
        database_url,
        owner.tenant_id,
        all_resource_ids,
        config_directory,
        port_a,
        root,
        true,
    );
    core_a.wait_ready().await;
    eprintln!(
        "Job-origin Resolution Core-stop evidence: boundary={boundary_label}, decision={expected_run_decision}, plan={plan_id}, job={job_id}, run={run_id}, job_status={expected_job_status}, retained_job_owners={expected_job_owners}"
    );
}

#[allow(clippy::too_many_arguments)]
async fn run_direct_agent_resolution_rollback_retry(
    db: &sea_orm::DatabaseConnection,
    core_url: &str,
    owner: &Identity,
    approver: &Identity,
    resource_specs: &[(Uuid, String)],
    agents: &mut [DeviceAgentOperationsAgent],
    title: &str,
    mtu: u64,
    decision: &str,
) {
    assert_eq!(resource_specs.len(), 2);
    let mut operation_ids = Vec::with_capacity(resource_specs.len());
    // ConfirmNotApplied requires every Agent command to stop after durable
    // acceptance and before invoking iproute2. Some earlier scenarios use a
    // healthy peer Agent from this pair, so switch that already-terminal
    // enrollment to a test-only pre-command crash wrapper while retaining
    // its exact SQLite ledger, key, identity, and epoch.
    if decision == "confirmed_not_applied" {
        for (resource_id, _) in resource_specs {
            let agent = agents
                .iter_mut()
                .find(|agent| agent.client.resource_id == *resource_id)
                .expect("find Direct Operations ConfirmNotApplied Agent");
            if agent.crash_marker.is_none() {
                let directory = agent
                    .log_path
                    .parent()
                    .expect("Device Agent log has a parent directory");
                let marker = directory.join("agent-command-not-applied-checkpoint");
                let wrapper = directory.join("ip-agent-not-applied-wrapper");
                let marker_literal = marker.display().to_string().replace('\'', "'\\''");
                let script = format!(
                    "#!/usr/bin/env bash\nset -euo pipefail\nprintf '%s\\n' not-applied > '{marker_literal}'\nsync -f '{marker_literal}'\nkill -KILL \"$PPID\"\nexit 137\n"
                );
                fs::write(&wrapper, script)
                    .expect("write Direct Operations pre-command crash wrapper");
                fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700))
                    .expect("make Direct Operations crash wrapper executable");
                agent.config.ip_binary = wrapper;
                agent.crash_marker = Some(marker);
                agent.restart().await;
            }
        }
    }
    for (resource_id, _) in resource_specs {
        let agent = agents
            .iter_mut()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("find direct Resolution Agent");
        if let Some(marker) = agent.crash_marker.as_ref()
            && marker.exists()
        {
            fs::remove_file(marker).expect("remove previous Agent crash marker");
        }
        if !agent.process.process_alive() {
            agent.restart().await;
        }
    }

    let baseline_mtus = resource_specs
        .iter()
        .map(|(resource_id, interface)| {
            let output = Command::new("/usr/sbin/ip")
                .args(["-j", "link", "show", "dev", interface])
                .output()
                .expect("inspect isolated Resource interface before Direct Operations Apply");
            assert!(
                output.status.success(),
                "read baseline interface state for {interface}"
            );
            let state: Value =
                serde_json::from_slice(&output.stdout).expect("decode baseline interface state");
            let mtu = state[0]["mtu"]
                .as_u64()
                .expect("read baseline Resource MTU");
            (*resource_id, mtu)
        })
        .collect::<Vec<_>>();

    let (plan_id, plan_digest) = create_device_agent_operation_plan(
        db,
        core_url,
        owner,
        approver,
        resource_specs,
        title,
        mtu,
    )
    .await;
    let (apply_status, apply_body) = core_process_http_post(
        core_url,
        &format!("/api/v1/operations/plans/{plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":plan_digest}),
    );
    assert!(
        apply_status >= 500,
        "the deliberately interrupted real Agent Apply must reach the Agent failure boundary, not stop at Preview / authorization conflict (HTTP {apply_status}): {apply_body}"
    );
    let run_id = wait_operation_run_status(db, owner.tenant_id, plan_id, "indeterminate").await;
    let pre_resolution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT (SELECT count(*) FROM operation_plan_resources WHERE tenant_id=$1 AND plan_id=$2)::bigint AS plan_resources, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$3)::bigint AS commands, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3 AND owner_kind='operation' AND state='indeterminate')::bigint AS indeterminate_owners",
            vec![owner.tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect Direct Operations owner set before human Resolution")
        .expect("Direct Operations pre-Resolution evidence row");
    assert_eq!(
        pre_resolution
            .try_get_by::<i64, _>("plan_resources")
            .unwrap(),
        2
    );
    assert_eq!(pre_resolution.try_get_by::<i64, _>("commands").unwrap(), 2);
    assert_eq!(
        pre_resolution
            .try_get_by::<i64, _>("indeterminate_owners")
            .unwrap(),
        2
    );
    eprintln!(
        "Direct Operations pre-Resolution evidence: decision={decision}, plan={plan_id}, run={run_id}, plan_resources=2, commands=2, indeterminate_owners=2"
    );

    let mut observed_interfaces = Vec::with_capacity(resource_specs.len());
    for (resource_id, interface) in resource_specs {
        let agent = agents
            .iter_mut()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("find direct Resolution Agent after Apply");
        if let Some(marker) = agent.crash_marker.as_ref() {
            wait_device_agent_marker(marker).await;
            agent.restart().await;
        }
        let command = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3 AND phase='apply'",
                vec![owner.tenant_id.into(), run_id.into(), (*resource_id).into()],
            ))
            .await
            .expect("read direct Agent command identity before Resolution")
            .expect("direct Agent command row exists");
        let operation_id: Uuid = command
            .try_get_by("operation_id")
            .expect("decode direct Agent operation identity");
        operation_ids.push(operation_id);
        let status = device_agent::lookup_device_operation_status(&agent.client, operation_id)
            .await
            .expect("query real Agent before human Resolution")
            .expect("Agent retains direct Operation command");

        let interface_state = Command::new("/usr/sbin/ip")
            .args(["-j", "link", "show", "dev", interface])
            .output()
            .expect("inspect isolated Resource interface before human Resolution");
        assert!(interface_state.status.success());
        let interface_state: Value = serde_json::from_slice(&interface_state.stdout)
            .expect("decode isolated Resource interface state");
        let observed_mtu = interface_state[0]["mtu"]
            .as_u64()
            .expect("read isolated Resource MTU");
        let baseline_mtu = baseline_mtus
            .iter()
            .find(|(baseline_resource_id, _)| baseline_resource_id == resource_id)
            .map(|(_, mtu)| *mtu)
            .expect("baseline MTU exists for every Resolution Resource");
        observed_interfaces.push(json!({
            "resource_id":resource_id,
            "interface":interface,
            "mtu":observed_mtu,
            "baseline_mtu":baseline_mtu,
            "agent_status":status.status
        }));

        if decision == "confirmed_failed" && *resource_id == resource_specs[0].0 {
            assert_eq!(status.status, "unknown");
            assert_eq!(observed_mtu, baseline_mtu);
        } else if decision == "confirmed_failed" {
            assert_eq!(status.status, "succeeded");
            assert_eq!(observed_mtu, mtu);
        } else {
            assert_eq!(decision, "confirmed_not_applied");
            assert_eq!(status.status, "unknown");
            assert_eq!(observed_mtu, baseline_mtu);
        }
    }

    let mut evidence = json!({
        "source":"isolated-network-namespace-interface-inspection",
        "observed_interfaces":observed_interfaces
    });
    if decision == "confirmed_failed" {
        evidence["device_operation_resolutions"] = json!([{
            "resource_id":resource_specs[0].0,
            "decision":"confirmed_not_applied"
        }]);
    }
    let payload = json!({
        "decision":decision,
        "rationale":format!("Operator inspected both isolated interfaces and reconciled the {title} outcome."),
        "evidence":evidence
    });
    let resolution_path = format!("/api/v1/operations/runs/{run_id}/resolve");
    let trigger_suffix = run_id.simple().to_string();
    let trigger_name = format!("test_fail_direct_resolution_{trigger_suffix}");
    let function_name = format!("test_fail_direct_resolution_fn_{trigger_suffix}");
    let failed_resource_id = resource_specs[1].0;
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.operation_run_id = '{run_id}' AND OLD.resource_id = '{failed_resource_id}' THEN \
               RAISE EXCEPTION 'injected Direct Operations {decision} owner release failure'; \
             END IF; RETURN OLD; END $$"
        ),
    ))
    .await
    .expect("create Direct Operations owner release failure function");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {trigger_name} BEFORE DELETE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {function_name}()"
        ),
    ))
    .await
    .expect("install Direct Operations owner release failure trigger");
    let (failed_status, failed_body) =
        core_process_http_post(core_url, &resolution_path, &owner.token, &payload);
    assert_eq!(
        failed_status, 500,
        "injected Direct Operations {decision} owner failure must roll back Core Resolution: {failed_body}"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {trigger_name} ON resource_execution_ownerships"),
    ))
    .await
    .expect("remove Direct Operations owner release failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {function_name}()"),
    ))
    .await
    .expect("remove Direct Operations owner release failure function");

    let rollback = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$2)::bigint AS resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_resolved' AND metadata->>'run_id'=$3)::bigint AS audits, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND status='indeterminate')::bigint AS indeterminate_commands, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND status='succeeded')::bigint AS succeeded_commands \
             FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![owner.tenant_id.into(), run_id.into(), run_id.to_string().into()],
        ))
        .await
        .expect("inspect direct Resolution rollback after owner failure")
        .expect("direct Resolution rollback row");
    assert_eq!(
        rollback.try_get_by::<String, _>("status").unwrap(),
        "indeterminate"
    );
    let owner_rows: Vec<String> = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id::text || ':' || owner_kind || ':' || state || ':plan=' || COALESCE(operation_plan_id::text,'null') || ':run=' || COALESCE(operation_run_id::text,'null') || ':job=' || COALESCE(job_id::text,'null') || ':lease=' || lease_expires_at::text AS detail FROM resource_execution_ownerships WHERE tenant_id=$1 ORDER BY resource_id",
            vec![owner.tenant_id.into()],
        ))
        .await
        .expect("inspect all Tenant owner rows after failed Direct Resolution")
        .into_iter()
        .map(|row| row.try_get_by("detail").expect("decode owner row detail"))
        .collect();
    assert_eq!(
        rollback.try_get_by::<i64, _>("owners").unwrap(),
        2,
        "failed Direct Resolution must restore both owners; rows={owner_rows:?}"
    );
    assert_eq!(rollback.try_get_by::<i64, _>("resolutions").unwrap(), 0);
    assert_eq!(rollback.try_get_by::<i64, _>("audits").unwrap(), 0);
    assert_eq!(
        rollback
            .try_get_by::<i64, _>("indeterminate_commands")
            .unwrap(),
        if decision == "confirmed_failed" { 1 } else { 2 }
    );
    assert_eq!(
        rollback.try_get_by::<i64, _>("succeeded_commands").unwrap(),
        if decision == "confirmed_failed" { 1 } else { 0 }
    );

    let retry = core_process_http_post(core_url, &resolution_path, &owner.token, &payload);
    assert_eq!(
        retry.0, 200,
        "identical Agent Resolution retry: {}",
        retry.1
    );
    assert_eq!(retry.1["status"], "failed");
    let completed = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$2)::bigint AS resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_resolved' AND metadata->>'run_id'=$3)::bigint AS audits, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND status='failed' AND resolution_decision='confirmed_not_applied')::bigint AS failed_commands \
             FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![owner.tenant_id.into(), run_id.into(), run_id.to_string().into()],
        ))
        .await
        .expect("inspect completed Direct Operations human Resolution retry")
        .expect("completed direct Resolution row");
    assert_eq!(
        completed.try_get_by::<String, _>("status").unwrap(),
        "failed"
    );
    assert_eq!(completed.try_get_by::<i64, _>("owners").unwrap(), 0);
    assert_eq!(completed.try_get_by::<i64, _>("resolutions").unwrap(), 1);
    assert_eq!(completed.try_get_by::<i64, _>("audits").unwrap(), 1);
    assert_eq!(
        completed.try_get_by::<i64, _>("failed_commands").unwrap(),
        if decision == "confirmed_failed" { 1 } else { 2 }
    );

    for (index, (resource_id, _)) in resource_specs.iter().enumerate() {
        let command_status = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status,resolution_decision FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
                vec![owner.tenant_id.into(), run_id.into(), (*resource_id).into()],
            ))
            .await
            .expect("inspect final per-Resource Core command state")
            .expect("per-Resource Core command remains present");
        if decision == "confirmed_failed" && index == 1 {
            assert_eq!(
                command_status.try_get_by::<String, _>("status").unwrap(),
                "succeeded"
            );
            assert_eq!(
                command_status
                    .try_get_by::<String, _>("resolution_decision")
                    .unwrap(),
                "confirmed_succeeded"
            );
        } else {
            assert_eq!(
                command_status.try_get_by::<String, _>("status").unwrap(),
                "failed"
            );
            assert_eq!(
                command_status
                    .try_get_by::<String, _>("resolution_decision")
                    .unwrap(),
                "confirmed_not_applied"
            );
        }
    }
    assert_eq!(operation_ids.len(), resource_specs.len());
}

async fn create_device_agent_job(
    core_url: &str,
    owner: &Identity,
    resource_ids: &[Uuid],
    plan_id: Uuid,
    digest: &str,
) -> Uuid {
    let (status, work_plan) = core_process_http_post(
        core_url,
        "/api/v1/work-plans",
        &owner.token,
        &json!({"title":"Real Device Agent partial Apply Job"}),
    );
    assert_eq!(status, 201, "create Device Agent WorkPlan: {work_plan}");
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let (status, assignment) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        &owner.token,
        &json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"}),
    );
    assert_eq!(status, 201, "assign Device Agent WorkPlan: {assignment}");
    let mut version = 2_i64;
    for resource_id in resource_ids {
        let (status, target) = core_process_http_post(
            core_url,
            &format!("/api/v1/work-plans/{work_plan_id}/targets"),
            &owner.token,
            &json!({"expected_version":version,"resource_id":resource_id,"target_role":"target"}),
        );
        assert_eq!(status, 201, "add Device Agent WorkPlan target: {target}");
        version += 1;
    }
    let (status, task) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        &owner.token,
        &json!({
            "expected_version":version,
            "title":"Apply the approved real Linux Native Plan",
            "task_type":"automated",
            "task_kind":"test.operations.phase",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":plan_id,"plan_digest":digest,"phase":"apply"}
        }),
    );
    assert_eq!(status, 201, "create Device Agent WorkPlan Task: {task}");
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let (status, planned) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        &owner.token,
        &json!({"expected_version":version + 1}),
    );
    assert_eq!(status, 200, "plan Device Agent WorkPlan: {planned}");
    let (status, started) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        &owner.token,
        &json!({"expected_version":planned["version"],"reason":"execute real PostgreSQL-backed Device Agent Job Apply"}),
    );
    assert_eq!(status, 200, "start Device Agent WorkPlan: {started}");
    let (status, enqueued) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        &owner.token,
        &json!({"expected_version":task["version"]}),
    );
    assert_eq!(status, 202, "enqueue Device Agent WorkPlan Job: {enqueued}");
    Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap()
}

async fn create_device_agent_mtu_job(
    core_url: &str,
    owner: &Identity,
    resource_id: Uuid,
    plan_id: Uuid,
    digest: &str,
) -> (Uuid, Uuid, Uuid) {
    let (work_plan_id, task_id, task_version) =
        create_device_agent_mtu_work_plan(core_url, owner, resource_id, plan_id, digest).await;
    let job_id = enqueue_device_agent_mtu_job(core_url, owner, task_id, task_version);
    (job_id, work_plan_id, task_id)
}

async fn create_device_agent_mtu_work_plan(
    core_url: &str,
    owner: &Identity,
    resource_id: Uuid,
    plan_id: Uuid,
    digest: &str,
) -> (Uuid, Uuid, i64) {
    let (status, work_plan) = core_process_http_post(
        core_url,
        "/api/v1/work-plans",
        &owner.token,
        &json!({"title":"Verified Linux interface MTU Job"}),
    );
    assert_eq!(status, 201, "create MTU WorkPlan: {work_plan}");
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let (status, assignment) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        &owner.token,
        &json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"}),
    );
    assert_eq!(status, 201, "assign MTU WorkPlan: {assignment}");
    let (status, target) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        &owner.token,
        &json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"}),
    );
    assert_eq!(status, 201, "add MTU WorkPlan target: {target}");
    let (status, task) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        &owner.token,
        &json!({
            "expected_version":3,
            "title":"Set and verify one Linux interface MTU",
            "task_type":"automated",
            "task_kind":"resource.interface.mtu.set",
            "ordinal":1,
            "required":true,
            "task_payload":{"operation_plan_id":plan_id,"plan_digest":digest}
        }),
    );
    assert_eq!(status, 201, "create MTU WorkPlan Task: {task}");
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let (status, planned) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        &owner.token,
        &json!({"expected_version":4}),
    );
    assert_eq!(status, 200, "plan MTU WorkPlan: {planned}");
    let (status, started) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        &owner.token,
        &json!({"expected_version":planned["version"],"reason":"execute approved MTU mutation through the production handler"}),
    );
    assert_eq!(status, 200, "start MTU WorkPlan: {started}");
    let task_version = task["version"]
        .as_i64()
        .expect("created MTU Task returns an integer version");
    (work_plan_id, task_id, task_version)
}

fn enqueue_device_agent_mtu_job(
    core_url: &str,
    owner: &Identity,
    task_id: Uuid,
    task_version: i64,
) -> Uuid {
    let (status, enqueued) = core_process_http_post(
        core_url,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        &owner.token,
        &json!({"expected_version":task_version}),
    );
    assert_eq!(status, 202, "enqueue MTU WorkPlan Job: {enqueued}");
    Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap()
}

async fn wait_device_agent_mtu_job(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
) -> (String, Option<serde_json::Value>, String) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT job.status,job.result,task.status AS task_status \
                 FROM jobs job JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id \
                 JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
                 WHERE job.tenant_id=$1 AND job.id=$2",
                vec![tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("inspect production MTU Job and WorkPlan projection")
            .expect("production MTU Job binding exists");
        let job_status: String = row.try_get_by("status").expect("decode MTU Job status");
        let job_result: Option<serde_json::Value> =
            row.try_get_by("result").expect("decode MTU Job result");
        let task_status: String = row
            .try_get_by("task_status")
            .expect("decode MTU WorkPlan Task status");
        if matches!(
            job_status.as_str(),
            "succeeded" | "failed" | "cancelled" | "indeterminate"
        ) && matches!(
            task_status.as_str(),
            "succeeded" | "failed" | "cancelled" | "indeterminate"
        ) {
            return (job_status, job_result, task_status);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "production MTU Job and WorkPlan Task did not reach a terminal state"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_device_agent_mtu_job_rejected_before_operations(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    job_id: Uuid,
    work_plan_id: Uuid,
    task_id: Uuid,
    interface: &str,
    expected_mtu: u64,
) {
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status,job.retry_safety,job.attempts,task.status AS task_status, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id)::bigint AS job_owners, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS operation_runs, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS agent_commands, \
                    (SELECT count(*) FROM work_plan_events event WHERE event.tenant_id=job.tenant_id AND event.work_plan_id=$3 AND event.event_type='automated_task_job_state_projected' AND event.object_kind='task' AND event.object_id=$4 AND event.metadata->>'job_id'=job.id::text AND event.metadata->>'job_status'='failed')::bigint AS failed_task_projections \
             FROM jobs job \
             JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                tenant_id.into(),
                job_id.into(),
                work_plan_id.into(),
                task_id.into(),
            ],
        ))
        .await
        .expect("inspect rejected production MTU Job admission")
        .expect("rejected production MTU Job exists");
    let status: String = row.try_get_by("status").expect("read rejected Job status");
    let retry_safety: String = row
        .try_get_by("retry_safety")
        .expect("read rejected Job retry safety");
    let attempts: i16 = row
        .try_get_by("attempts")
        .expect("read rejected Job attempts");
    let task_status: String = row
        .try_get_by("task_status")
        .expect("read rejected Task status");
    let job_owners: i64 = row
        .try_get_by("job_owners")
        .expect("read rejected Job owner count");
    let operation_runs: i64 = row
        .try_get_by("operation_runs")
        .expect("read rejected Operation Run count");
    let agent_commands: i64 = row
        .try_get_by("agent_commands")
        .expect("read rejected Agent command count");
    let failed_task_projections: i64 = row
        .try_get_by("failed_task_projections")
        .expect("read rejected Task projection count");

    assert_eq!(status, "failed");
    assert_eq!(retry_safety, "non_replayable");
    assert_eq!(attempts, 1);
    assert_eq!(task_status, "failed");
    assert_eq!(job_owners, 0, "preflight rejection retains no Job owner");
    assert_eq!(
        operation_runs, 0,
        "preflight rejection creates no Operation Run"
    );
    assert_eq!(
        agent_commands, 0,
        "preflight rejection sends no Agent command"
    );
    assert_eq!(failed_task_projections, 1);

    let observed = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", interface])
        .output()
        .expect("inspect interface after preflight rejection");
    assert!(observed.status.success(), "read MTU target after rejection");
    let observed: Value =
        serde_json::from_slice(&observed.stdout).expect("decode interface after rejection");
    assert_eq!(observed[0]["mtu"], expected_mtu);
}

#[tokio::test]
#[ignore = "requires isolated network namespace, disposable PostgreSQL socket, and real Device Agent processes"]
async fn phase3_d2_full_core_device_agent_operations() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable PostgreSQL server socket");
    let bootstrap_db = Database::connect(&database_url)
        .await
        .expect("connect disposable PostgreSQL");
    Migrator::up(&bootstrap_db, None)
        .await
        .expect("migrate real Device Agent integration database");
    bootstrap_db
        .close()
        .await
        .expect("close bootstrap PostgreSQL connection");
    let mut options = ConnectOptions::new(database_url.clone());
    options
        .max_connections(16)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect real Device Agent PostgreSQL database");

    let owner = create_identity(&db, None, "real-device-agent-owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "real-device-agent-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "workplans:task_verify",
        "jobs:read",
        "jobs:execute",
        "jobs:retry",
        "jobs:cancel",
        "jobs:resolve",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let root = std::env::temp_dir().join(format!("mda-{}", Uuid::new_v4().simple()));
    fs::create_dir(&root).expect("create private real Device Agent test root");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))
        .expect("protect real Device Agent test root");
    let _root_guard = DeviceAgentOperationsTempDir(root.clone());
    let config_directory = root.join("core-agent-config");
    fs::create_dir(&config_directory).expect("create Core Agent config directory");
    fs::set_permissions(&config_directory, fs::Permissions::from_mode(0o700))
        .expect("protect Core Agent config directory");

    let mut resource_specs = (0..16)
        .map(|index| (Uuid::new_v4(), format!("marron{index}")))
        .collect::<Vec<_>>();
    resource_specs.sort_by_key(|(resource_id, _)| *resource_id);
    // Keep the original sixteen-resource scenarios and their deterministic
    // sorted crash roles intact. Additional Rollback devices are enrolled
    // later, immediately before their own Preview / Apply campaign.
    resource_specs.push((Uuid::new_v4(), "marron16".into()));
    resource_specs.push((Uuid::new_v4(), "marronbr0".into()));
    resource_specs.push((Uuid::new_v4(), "marroncrash".into()));
    resource_specs.push((Uuid::new_v4(), "marron19".into()));
    resource_specs.push((Uuid::new_v4(), "marron20".into()));
    resource_specs.push((Uuid::new_v4(), "marron21".into()));
    resource_specs.push((Uuid::new_v4(), "marronrollback".into()));
    let all_resource_ids = resource_specs
        .iter()
        .map(|(resource_id, _)| *resource_id)
        .collect::<Vec<_>>();
    let mut agents = Vec::new();
    for (index, (resource_id, interface)) in resource_specs[..16].iter().enumerate() {
        agents.push(
            DeviceAgentOperationsAgent::create(
                &root,
                &config_directory,
                owner.tenant_id,
                *resource_id,
                interface,
                DeviceAgentOperationsAgentOptions {
                    crash_on_command: matches!(index, 0 | 2 | 4 | 8 | 10 | 12 | 13 | 14 | 15),
                    crash_before_command: matches!(index, 10 | 12 | 13 | 14 | 15),
                    kill_core_after_command_pid: None,
                    ip_binary_override: None,
                },
            )
            .await,
        );
    }
    let listener_a = TcpListener::bind(("127.0.0.1", 0)).expect("allocate Core A test port");
    let listener_b = TcpListener::bind(("127.0.0.1", 0)).expect("allocate Core B test port");
    let port_a = listener_a
        .local_addr()
        .expect("read Core A test port")
        .port();
    let port_b = listener_b
        .local_addr()
        .expect("read Core B test port")
        .port();
    drop((listener_a, listener_b));
    let mut core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    let mut core_b = DeviceAgentOperationsCore::start_recovery_peer(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_b,
        &root,
    );
    core_a.wait_ready().await;
    core_b.wait_ready().await;

    // Exercise overlapping but non-identical multi-Resource sets across two
    // independent production Core processes. Core A owns Resources 19 / 20
    // while its real Agent command for Resource 20 is held at the device
    // boundary. Core B then requests Resources 20 / 21 and must fail before
    // creating a Run, command rows, or a partial owner on Resource 21.
    for (_, interface) in &resource_specs[19..22] {
        let created = Command::new("/usr/sbin/ip")
            .args(["link", "add", interface, "type", "dummy"])
            .status()
            .expect("create isolated multi-Core contention dummy interface");
        assert!(created.success(), "create {interface}");
        let up = Command::new("/usr/sbin/ip")
            .args(["link", "set", "dev", interface, "up"])
            .status()
            .expect("bring up isolated multi-Core contention interface");
        assert!(up.success(), "bring up {interface}");
    }
    let (set_a_resource_id, set_a_interface) = &resource_specs[19];
    let (shared_resource_id, shared_interface) = &resource_specs[20];
    let (set_b_resource_id, set_b_interface) = &resource_specs[21];
    let shared_agent_directory = root.join(shared_resource_id.to_string());
    fs::create_dir_all(&shared_agent_directory)
        .expect("create shared Resource Agent wrapper directory");
    fs::set_permissions(&shared_agent_directory, fs::Permissions::from_mode(0o700))
        .expect("protect shared Resource Agent wrapper directory");
    let shared_command_entered = shared_agent_directory.join("multi-core-command-entered");
    let shared_command_release = shared_agent_directory.join("multi-core-command-release");
    let shared_ip_wrapper = shared_agent_directory.join("ip-multi-core-contention-wrapper");
    let quoted_entered = shared_command_entered
        .display()
        .to_string()
        .replace('\'', "'\\''");
    let quoted_release = shared_command_release
        .display()
        .to_string()
        .replace('\'', "'\\''");
    let quoted_shared_interface = shared_interface.replace('\'', "'\\''");
    let shared_wrapper_script = format!(
        "#!/usr/bin/env bash\nset -euo pipefail\nif [[ \"$#\" -eq 6 && \"$1\" == link && \"$2\" == set && \"$3\" == dev && \"$4\" == '{quoted_shared_interface}' && \"$5\" == mtu && \"$6\" == 1460 && ! -e '{quoted_entered}' ]]; then\nprintf '%s\\n' entered > '{quoted_entered}'\nsync -f '{quoted_entered}'\nwhile [[ ! -e '{quoted_release}' ]]; do sleep 0.01; done\nfi\nexec /usr/sbin/ip \"$@\"\n"
    );
    fs::write(&shared_ip_wrapper, shared_wrapper_script)
        .expect("write shared Resource Agent contention wrapper");
    fs::set_permissions(&shared_ip_wrapper, fs::Permissions::from_mode(0o700))
        .expect("make shared Resource Agent contention wrapper executable");
    agents.push(
        DeviceAgentOperationsAgent::create(
            &root,
            &config_directory,
            owner.tenant_id,
            *set_a_resource_id,
            set_a_interface,
            DeviceAgentOperationsAgentOptions::default(),
        )
        .await,
    );
    agents.push(
        DeviceAgentOperationsAgent::create(
            &root,
            &config_directory,
            owner.tenant_id,
            *shared_resource_id,
            shared_interface,
            DeviceAgentOperationsAgentOptions {
                ip_binary_override: Some(shared_ip_wrapper),
                ..Default::default()
            },
        )
        .await,
    );
    agents.push(
        DeviceAgentOperationsAgent::create(
            &root,
            &config_directory,
            owner.tenant_id,
            *set_b_resource_id,
            set_b_interface,
            DeviceAgentOperationsAgentOptions::default(),
        )
        .await,
    );
    let multi_core_set_a = vec![resource_specs[19].clone(), resource_specs[20].clone()];
    let multi_core_set_b = vec![resource_specs[20].clone(), resource_specs[21].clone()];
    let (multi_core_plan_a, multi_core_digest_a) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &multi_core_set_a,
        "Core A multi-Resource overlapping acquisition",
        1460,
    )
    .await;
    let (multi_core_plan_b, multi_core_digest_b) = create_device_agent_operation_plan(
        &db,
        &core_b.url,
        &owner,
        &approver,
        &multi_core_set_b,
        "Core B multi-Resource overlapping acquisition",
        1470,
    )
    .await;
    let core_a_url = core_a.url.clone();
    let owner_token = owner.token.clone();
    let apply_plan_a_task = tokio::task::spawn_blocking(move || {
        core_process_http_post(
            &core_a_url,
            &format!("/api/v1/operations/plans/{multi_core_plan_a}/apply"),
            &owner_token,
            &json!({"plan_digest":multi_core_digest_a}),
        )
    });
    let shared_command_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !shared_command_entered.is_file() {
        assert!(
            core_a.process.process_alive() && core_b.process.process_alive(),
            "a production Core exited while the overlapping-set command was starting"
        );
        assert!(
            tokio::time::Instant::now() < shared_command_deadline,
            "Core A did not reach the shared Resource Agent command boundary"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let held_owner_rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_plan_id=$2 AND owner_kind='operation' AND state='active' ORDER BY resource_id",
            vec![owner.tenant_id.into(), multi_core_plan_a.into()],
        ))
        .await
        .expect("inspect full Core A owner set while shared Agent command is held")
        .into_iter()
        .map(|row| row.try_get_by("resource_id").expect("read Core A owned Resource"))
        .collect::<Vec<Uuid>>();
    let mut expected_owner_rows = vec![*set_a_resource_id, *shared_resource_id];
    expected_owner_rows.sort_unstable();
    assert_eq!(held_owner_rows, expected_owner_rows);
    let (core_b_overlap_status, core_b_overlap_body) = core_process_http_post(
        &core_b.url,
        &format!("/api/v1/operations/plans/{multi_core_plan_b}/apply"),
        &owner.token,
        &json!({"plan_digest":multi_core_digest_b}),
    );
    assert_eq!(
        core_b_overlap_status, 409,
        "Core B must reject its overlapping multi-Resource set before dispatch: {core_b_overlap_body}"
    );
    let rejected_overlap = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT \
               (SELECT count(*) FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND execution_origin='direct')::bigint AS runs, \
               (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE command.tenant_id=$1 AND run.plan_id=$2)::bigint AS commands, \
               (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_plan_id=$2)::bigint AS plan_owners, \
               (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$3)::bigint AS non_overlapping_resource_owners",
            vec![
                owner.tenant_id.into(),
                multi_core_plan_b.into(),
                (*set_b_resource_id).into(),
            ],
        ))
        .await
        .expect("verify Core B overlapping-set conflict rolled back atomically")
        .expect("Core B overlap rollback evidence row");
    assert_eq!(rejected_overlap.try_get_by::<i64, _>("runs").unwrap(), 0);
    assert_eq!(
        rejected_overlap.try_get_by::<i64, _>("commands").unwrap(),
        0
    );
    assert_eq!(
        rejected_overlap
            .try_get_by::<i64, _>("plan_owners")
            .unwrap(),
        0
    );
    assert_eq!(
        rejected_overlap
            .try_get_by::<i64, _>("non_overlapping_resource_owners")
            .unwrap(),
        0,
        "Core B must not retain Resource 21 after its Resource 20 conflict"
    );
    fs::write(&shared_command_release, "release\n")
        .expect("release Core A's shared Resource Agent command");
    let (core_a_apply_status, core_a_apply_body) = apply_plan_a_task
        .await
        .expect("join Core A overlapping multi-Resource Apply");
    assert_eq!(
        core_a_apply_status, 200,
        "Core A's complete multi-Resource Apply succeeds after release: {core_a_apply_body}"
    );
    assert_eq!(core_a_apply_body["run"]["status"], "succeeded");
    let completed_owners: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=ANY($2)",
            vec![
                owner.tenant_id.into(),
                vec![*set_a_resource_id, *shared_resource_id].into(),
            ],
        ))
        .await
        .expect("verify Core A released its entire overlapping Resource set")
        .expect("Core A final owner count row")
        .try_get_by("count")
        .expect("decode Core A final owner count");
    assert_eq!(completed_owners, 0);
    for (interface, expected_mtu) in [(set_a_interface, 1460), (shared_interface, 1460)] {
        let output = Command::new("/usr/sbin/ip")
            .args(["-j", "link", "show", "dev", interface])
            .output()
            .expect("inspect interface after multi-Core Apply");
        assert!(output.status.success());
        let state: Value = serde_json::from_slice(&output.stdout)
            .expect("decode interface after multi-Core Apply");
        assert_eq!(state[0]["mtu"], expected_mtu);
    }
    eprintln!(
        "Multi-Core multi-Resource overlap evidence: Core A plan={multi_core_plan_a} owns [19,20], Core B plan={multi_core_plan_b} requests [20,21], conflict=HTTP 409, Core B runs=0 commands=0 owners=0, Resource 21 owners=0, Core A final=succeeded"
    );
    let (persistence_resource_id, persistence_interface) = &resource_specs[21];

    // Stop the production MTU Handler after the enrolled Agent has completed
    // its real device write, but while Core is waiting to persist the Apply
    // Step result. Peer Recovery must treat the missing Core commit as
    // Indeterminate even though the Agent ledger proves the command succeeded.
    let (persistence_plan_id, persistence_plan_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &resource_specs[21..22],
        "Production MTU Handler Core-stop at Apply result persistence",
        1475,
    )
    .await;
    let persistence_lock_tx = db
        .begin()
        .await
        .expect("begin production Handler Apply result persistence gate");
    persistence_lock_tx
        .execute_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "LOCK TABLE operation_run_steps IN ACCESS EXCLUSIVE MODE",
        ))
        .await
        .expect("hold production Handler Apply result persistence");
    let (persistence_job_id, _persistence_work_plan_id, persistence_task_id) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            *persistence_resource_id,
            persistence_plan_id,
            &persistence_plan_digest,
        )
        .await;
    let persistence_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query ILIKE '%operation_run_steps%') AS waiting",
            ))
            .await
            .expect("inspect production Handler Apply result persistence gate")
            .expect("production Handler persistence activity row");
        if waiting
            .try_get_by::<bool, _>("waiting")
            .expect("decode production Handler persistence wait")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < persistence_wait_deadline,
            "production MTU Handler did not reach the Apply result persistence boundary"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let persistence_run = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.id AS run_id,command.operation_id,job.lease_owner::text AS lease_owner,job.generation \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='apply' \
             JOIN operation_device_commands command ON command.tenant_id=run.tenant_id AND command.run_id=run.id AND command.resource_id=$3 \
             WHERE job.tenant_id=$1 AND job.id=$2 ORDER BY run.started_at DESC LIMIT 1",
            vec![
                owner.tenant_id.into(),
                persistence_job_id.into(),
                (*persistence_resource_id).into(),
            ],
        ))
        .await
        .expect("inspect production Handler before Apply result persistence stop")
        .expect("production Handler Apply Run and Agent command exist");
    let persistence_run_id: Uuid = persistence_run
        .try_get_by("run_id")
        .expect("decode persistence-boundary Operation Run ID");
    let persistence_operation_id: Uuid = persistence_run
        .try_get_by("operation_id")
        .expect("decode persistence-boundary Agent operation ID");
    let persistence_lease_owner: String = persistence_run
        .try_get_by("lease_owner")
        .expect("decode persistence-boundary Job lease owner");
    let persistence_job_generation: i64 = persistence_run
        .try_get_by("generation")
        .expect("decode persistence-boundary Job generation");
    let persistence_agent = agents
        .iter()
        .find(|agent| agent.client.resource_id == *persistence_resource_id)
        .expect("find production Handler persistence-boundary Agent");
    let persistence_agent_result = device_agent::lookup_device_operation_status(
        &persistence_agent.client,
        persistence_operation_id,
    )
    .await
    .expect("query real Agent before Core persistence-boundary stop")
    .expect("Agent retains production Handler command");
    assert_eq!(
        persistence_agent_result.status, "succeeded",
        "the Agent must have durably completed the device write before Core is stopped"
    );
    let persistence_interface_state = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", persistence_interface])
        .output()
        .expect("inspect interface after successful Agent Apply");
    assert!(persistence_interface_state.status.success());
    let persistence_interface_state: Value =
        serde_json::from_slice(&persistence_interface_state.stdout)
            .expect("decode persistence-boundary interface state");
    assert_eq!(persistence_interface_state[0]["mtu"], 1475);

    let persistence_core_status = core_a.process.kill_and_wait();
    assert!(
        !persistence_core_status.success(),
        "Core A must stop while the production Handler is waiting to persist its Apply Step"
    );
    persistence_lock_tx
        .rollback()
        .await
        .expect("release production Handler result-persistence gate after Core stop");
    let expired_persistence_job = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 AND generation=$4",
            vec![
                owner.tenant_id.into(),
                persistence_job_id.into(),
                persistence_lease_owner.into(),
                persistence_job_generation.into(),
            ],
        ))
        .await
        .expect("expire only the Job interrupted at Apply result persistence");
    assert_eq!(expired_persistence_job.rows_affected(), 1);
    let persistence_recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let recovered = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT job.status AS job_status,attempt.status AS attempt_status,run.status AS run_status, \
                        (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id AND owner.state='indeterminate' AND owner.lease_expires_at='infinity'::timestamptz)::bigint AS owners, \
                        (SELECT count(*) FROM audit_events audit WHERE audit.tenant_id=$1 AND audit.event_type='operations.job_run_indeterminate' AND audit.metadata->>'job_id'=job.id::text AND audit.metadata->>'run_id'=$3::text)::bigint AS recovery_audits \
                 FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
                 JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.id=$3 \
                 WHERE job.tenant_id=$1 AND job.id=$2",
                vec![
                    owner.tenant_id.into(),
                    persistence_job_id.into(),
                    persistence_run_id.into(),
                ],
            ))
            .await
            .expect("inspect peer Recovery after production Handler persistence stop")
            .expect("production Handler persistence Recovery row exists");
        if recovered.try_get_by::<String, _>("job_status").unwrap() == "indeterminate"
            && recovered.try_get_by::<String, _>("attempt_status").unwrap() == "lease_lost"
            && recovered.try_get_by::<String, _>("run_status").unwrap() == "indeterminate"
            && recovered.try_get_by::<i64, _>("owners").unwrap() == 1
            && recovered.try_get_by::<i64, _>("recovery_audits").unwrap() == 1
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < persistence_recovery_deadline,
            "peer Core did not retain Indeterminate ownership after the production Handler persistence stop"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let persisted_command_status: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND operation_id=$3",
            vec![
                owner.tenant_id.into(),
                persistence_run_id.into(),
                persistence_operation_id.into(),
            ],
        ))
        .await
        .expect("inspect Core command after persistence-boundary Recovery")
        .expect("production Handler command row remains present")
        .try_get_by("status")
        .expect("decode Core command status after persistence-boundary Recovery");
    assert_eq!(
        persisted_command_status, "indeterminate",
        "Core must retain its uncertain command state until human Resolution"
    );
    let persistence_resolution_path =
        format!("/api/v1/work-plan-tasks/{persistence_task_id}/jobs/{persistence_job_id}/resolve");
    let persistence_resolution_payload = json!({
        "rationale":"The Core process stopped while persisting the Apply result. The isolated interface and durable Agent ledger both confirm the approved MTU write completed.",
        "evidence":{
            "source":"isolated-network-namespace-interface-and-agent-ledger",
            "observed_interface":{"name":persistence_interface,"mtu":1475},
            "agent_command_status":"succeeded"
        },
        "decision":{
            "decision":"confirm_succeeded",
            "result":{"operation":"resource.interface.mtu.set","outcome":"human-confirmed-after-result-persistence-stop","resource_id":persistence_resource_id,"mtu":1475}
        }
    });
    let (persistence_resolution_status, persistence_resolution_body) = core_process_http_post(
        &core_b.url,
        &persistence_resolution_path,
        &owner.token,
        &persistence_resolution_payload,
    );
    assert_eq!(
        persistence_resolution_status, 200,
        "human Resolution after production Handler result-persistence stop: {persistence_resolution_body}"
    );
    assert_eq!(persistence_resolution_body["status"], "succeeded");
    let persistence_task_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let task_status: String = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT task.status FROM work_plan_tasks task WHERE task.tenant_id=$1 AND task.id=$2",
                vec![owner.tenant_id.into(), persistence_task_id.into()],
            ))
            .await
            .expect("poll WorkPlan Task projection after human Resolution")
            .expect("production Handler persistence Task remains present")
            .try_get_by("status")
            .expect("decode WorkPlan Task projection status");
        if task_status == "succeeded" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < persistence_task_deadline,
            "WorkPlan Task projection did not reach succeeded after human Resolution, status={task_status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let persistence_final_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status,task.status AS task_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=job.id)::bigint AS owners, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=job.id)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=run.id)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$3::text)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=job.id)::bigint AS resolution_outbox \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.id=$3 \
             JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                persistence_job_id.into(),
                persistence_run_id.into(),
            ],
        ))
        .await
        .expect("inspect final production Handler persistence-boundary Resolution")
        .expect("production Handler persistence-boundary final state exists");
    assert_eq!(
        persistence_final_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        persistence_final_state
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        persistence_final_state
            .try_get_by::<String, _>("task_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        persistence_final_state
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        0
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            persistence_final_state
                .try_get_by::<i64, _>(column)
                .unwrap(),
            1,
            "{column} commits once after explicit human Resolution"
        );
    }
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;
    eprintln!(
        "Production MTU Handler result-persistence Core-stop evidence: plan={persistence_plan_id}, job={persistence_job_id}, run={persistence_run_id}, Agent=succeeded, peer Recovery=indeterminate, human Resolution=confirm_succeeded, owners=0"
    );

    // Stop Core A inside complete_claim after the production Handler has
    // durably completed Apply and Verify. The Job / Attempt success updates,
    // owner release, and success event must roll back together. Peer Recovery
    // must retain the Job owner as Indeterminate until a human resolves the
    // already-terminal Operation Run and Job outcome.
    let (finalization_resource_id, finalization_interface) = &resource_specs[21];
    let (finalization_plan_id, finalization_plan_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &resource_specs[21..22],
        "Production MTU Handler Core-stop at Job finalization",
        1476,
    )
    .await;
    let (_finalization_work_plan_id, finalization_task_id, finalization_task_version) =
        create_device_agent_mtu_work_plan(
            &core_a.url,
            &owner,
            *finalization_resource_id,
            finalization_plan_id,
            &finalization_plan_digest,
        )
        .await;
    let finalization_trigger_suffix = Uuid::new_v4().simple().to_string();
    let finalization_trigger =
        format!("test_pause_mtu_job_finalization_{finalization_trigger_suffix}");
    let finalization_function = format!("{finalization_trigger}_fn");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {finalization_function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF NEW.status='succeeded' AND EXISTS ( \
                 SELECT 1 FROM work_plan_task_jobs link \
                 WHERE link.tenant_id=NEW.tenant_id AND link.job_id=NEW.id \
                   AND link.task_id='{finalization_task_id}'::uuid) THEN \
                 PERFORM pg_sleep(120); \
               END IF; \
               RETURN NEW; \
             END $$"
        ),
    ))
    .await
    .expect("install scoped Job finalization transaction pause");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {finalization_trigger} BEFORE UPDATE OF status ON jobs \
             FOR EACH ROW EXECUTE FUNCTION {finalization_function}()"
        ),
    ))
    .await
    .expect("install production Handler Job finalization trigger");
    let finalization_job_id = enqueue_device_agent_mtu_job(
        &core_a.url,
        &owner,
        finalization_task_id,
        finalization_task_version,
    );
    let finalization_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity \
                 WHERE wait_event='PgSleep' \
                   AND query ILIKE 'UPDATE jobs SET status = ''succeeded''%') AS waiting",
            ))
            .await
            .expect("inspect production Handler Job finalization transaction")
            .expect("Job finalization activity row");
        if waiting
            .try_get_by::<bool, _>("waiting")
            .expect("decode Job finalization wait state")
        {
            break;
        }
        assert!(
            core_a.process.process_alive(),
            "Core A exited before reaching the Job finalization boundary"
        );
        assert!(
            tokio::time::Instant::now() < finalization_wait_deadline,
            "production MTU Handler did not reach complete_claim Job status persistence"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let finalization_pre_stop = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,attempt.status AS attempt_status, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.execution_origin='job' AND run.phase='apply' AND run.status='succeeded')::bigint AS apply_runs, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.execution_origin='job' AND run.phase='verify' AND run.status='succeeded')::bigint AS verify_runs, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND command.status='succeeded')::bigint AS succeeded_commands, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id AND owner.owner_kind='job' AND owner.state='active')::bigint AS active_job_owners, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id AND owner.owner_kind='operation')::bigint AS operation_owners \
             FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), finalization_job_id.into()],
        ))
        .await
        .expect("inspect Job and completed Operation phases before finalization stop")
        .expect("Job finalization boundary rows exist");
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "running"
    );
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "running"
    );
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<i64, _>("apply_runs")
            .unwrap(),
        1
    );
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<i64, _>("verify_runs")
            .unwrap(),
        1
    );
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<i64, _>("succeeded_commands")
            .unwrap(),
        1
    );
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<i64, _>("active_job_owners")
            .unwrap(),
        1
    );
    assert_eq!(
        finalization_pre_stop
            .try_get_by::<i64, _>("operation_owners")
            .unwrap(),
        0,
        "successful Verify has already completed the Operation ownership phase"
    );
    let finalization_operation_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT command.operation_id FROM operation_device_commands command \
             JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id \
             WHERE run.tenant_id=$1 AND run.job_id=$2 AND command.status='succeeded'",
            vec![owner.tenant_id.into(), finalization_job_id.into()],
        ))
        .await
        .expect("inspect production Handler command before Job finalization stop")
        .expect("finalization Agent command exists")
        .try_get_by("operation_id")
        .expect("decode finalization Agent operation ID");
    let finalization_agent = agents
        .iter()
        .find(|agent| agent.client.resource_id == *finalization_resource_id)
        .expect("find finalization-boundary Device Agent");
    let finalization_agent_result = device_agent::lookup_device_operation_status(
        &finalization_agent.client,
        finalization_operation_id,
    )
    .await
    .expect("read durable Agent ledger before Job finalization stop")
    .expect("finalization-boundary Agent command exists in its ledger");
    assert_eq!(
        finalization_agent_result.status, "succeeded",
        "the Agent ledger must confirm the command before stopping Job completion"
    );
    let finalization_interface_state = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", finalization_interface])
        .output()
        .expect("inspect interface before Job finalization Core stop");
    assert!(finalization_interface_state.status.success());
    let finalization_interface_state: Value =
        serde_json::from_slice(&finalization_interface_state.stdout)
            .expect("decode interface before Job finalization Core stop");
    assert_eq!(finalization_interface_state[0]["mtu"], 1476);

    let finalization_core_status = core_a.process.kill_and_wait();
    assert!(
        !finalization_core_status.success(),
        "Core A must stop inside the Job completion transaction"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {finalization_trigger} ON jobs"),
    ))
    .await
    .expect("remove Job finalization pause after Core stop");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {finalization_function}()"),
    ))
    .await
    .expect("remove Job finalization trigger function");

    let finalization_rollback_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,attempt.status AS attempt_status, \
                    (SELECT count(*) FROM event_outbox event WHERE event.tenant_id=job.tenant_id AND event.aggregate_id=job.id AND event.event_type='job.succeeded')::bigint AS success_events, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id AND owner.owner_kind='job' AND owner.state='active')::bigint AS active_job_owners \
             FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), finalization_job_id.into()],
        ))
        .await
        .expect("inspect atomic rollback of interrupted Job completion")
        .expect("Job state remains after completion rollback");
    assert_eq!(
        finalization_rollback_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "running"
    );
    assert_eq!(
        finalization_rollback_state
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "running",
        "Attempt success must roll back with the interrupted Job update"
    );
    assert_eq!(
        finalization_rollback_state
            .try_get_by::<i64, _>("success_events")
            .unwrap(),
        0
    );
    assert_eq!(
        finalization_rollback_state
            .try_get_by::<i64, _>("active_job_owners")
            .unwrap(),
        1,
        "the transaction rollback must retain the Job Resource owner"
    );

    let finalization_lease = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT lease_owner,generation FROM jobs WHERE tenant_id=$1 AND id=$2 AND status='running'",
            vec![owner.tenant_id.into(), finalization_job_id.into()],
        ))
        .await
        .expect("read interrupted Job lease for deterministic Recovery")
        .expect("interrupted Job retains its original lease");
    let finalization_lease_owner: Uuid = finalization_lease
        .try_get_by("lease_owner")
        .expect("decode finalization Job lease owner");
    let finalization_generation: i64 = finalization_lease
        .try_get_by("generation")
        .expect("decode finalization Job generation");
    let expired_finalization_job = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' \
             WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner=$3 AND generation=$4",
            vec![
                owner.tenant_id.into(),
                finalization_job_id.into(),
                finalization_lease_owner.into(),
                finalization_generation.into(),
            ],
        ))
        .await
        .expect("expire only the Job stopped during final completion");
    assert_eq!(expired_finalization_job.rows_affected(), 1);
    let finalization_recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let recovered = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT job.status AS job_status,attempt.status AS attempt_status, \
                        (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id AND owner.owner_kind='job' AND owner.state='indeterminate' AND owner.lease_expires_at='infinity'::timestamptz)::bigint AS fenced_job_owners, \
                        (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id AND owner.owner_kind='operation')::bigint AS operation_owners, \
                        (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.execution_origin='job' AND run.phase='apply' AND run.status='succeeded')::bigint AS apply_runs, \
                        (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.execution_origin='job' AND run.phase='verify' AND run.status='succeeded')::bigint AS verify_runs, \
                        (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS command_count \
                 FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
                 WHERE job.tenant_id=$1 AND job.id=$2",
                vec![owner.tenant_id.into(), finalization_job_id.into()],
            ))
            .await
            .expect("inspect peer Recovery at Job finalization boundary")
            .expect("Job finalization Recovery row exists");
        if recovered.try_get_by::<String, _>("job_status").unwrap() == "indeterminate"
            && recovered.try_get_by::<String, _>("attempt_status").unwrap() == "lease_lost"
            && recovered.try_get_by::<i64, _>("fenced_job_owners").unwrap() == 1
            && recovered.try_get_by::<i64, _>("operation_owners").unwrap() == 0
            && recovered.try_get_by::<i64, _>("apply_runs").unwrap() == 1
            && recovered.try_get_by::<i64, _>("verify_runs").unwrap() == 1
            && recovered.try_get_by::<i64, _>("command_count").unwrap() == 1
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < finalization_recovery_deadline,
            "peer Core did not preserve Indeterminate Job ownership after finalization stop"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let finalization_resolution_path = format!(
        "/api/v1/work-plan-tasks/{finalization_task_id}/jobs/{finalization_job_id}/resolve"
    );
    let finalization_resolution_payload = json!({
        "rationale":"Core stopped inside the Job completion transaction after the approved MTU Apply and Verify Runs had both committed. The enrolled Agent ledger and isolated interface confirm the completed state.",
        "evidence":{
            "source":"isolated-network-namespace-interface-and-completed-operation-runs",
            "observed_interface":{"name":finalization_interface,"mtu":1476},
            "completed_phases":["apply:succeeded","verify:succeeded"],
            "agent_command_count":1
        },
        "decision":{
            "decision":"confirm_succeeded",
            "result":{"operation":"resource.interface.mtu.set","outcome":"human-confirmed-after-job-finalization-stop","resource_id":finalization_resource_id,"mtu":1476}
        }
    });
    let (finalization_resolution_status, finalization_resolution_body) = core_process_http_post(
        &core_b.url,
        &finalization_resolution_path,
        &owner.token,
        &finalization_resolution_payload,
    );
    assert_eq!(
        finalization_resolution_status, 200,
        "human Resolution after Job finalization Core stop: {finalization_resolution_body}"
    );
    assert_eq!(finalization_resolution_body["status"], "succeeded");
    let finalization_task_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let task_status: String = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), finalization_task_id.into()],
            ))
            .await
            .expect("poll WorkPlan Task after finalization Resolution")
            .expect("finalization WorkPlan Task remains present")
            .try_get_by("status")
            .expect("decode finalization WorkPlan Task status");
        if task_status == "succeeded" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < finalization_task_deadline,
            "WorkPlan Task projection did not reach succeeded after finalization Resolution"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let finalization_final_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,attempt.status AS attempt_status,task.status AS task_status, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id)::bigint AS owners, \
                    (SELECT count(*) FROM job_resolutions resolution WHERE resolution.tenant_id=job.tenant_id AND resolution.job_id=job.id)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions resolution JOIN operation_runs run ON run.tenant_id=resolution.tenant_id AND run.id=resolution.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS operation_resolutions, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS command_count, \
                    (SELECT count(*) FROM event_outbox event WHERE event.tenant_id=job.tenant_id AND event.aggregate_id=job.id AND event.event_type='job.succeeded')::bigint AS success_events \
             FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
             JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), finalization_job_id.into()],
        ))
        .await
        .expect("inspect final Job completion-boundary Resolution")
        .expect("finalization Job and Task state exists");
    assert_eq!(
        finalization_final_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "lease_lost",
        "the interrupted Worker Attempt stays lease_lost after human Job resolution"
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<String, _>("task_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        0
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<i64, _>("job_resolutions")
            .unwrap(),
        1
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<i64, _>("operation_resolutions")
            .unwrap(),
        0,
        "already-succeeded Apply / Verify Runs need no synthetic Agent Resolution"
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<i64, _>("command_count")
            .unwrap(),
        1,
        "human Job completion must not dispatch or replay the Agent command"
    );
    assert_eq!(
        finalization_final_state
            .try_get_by::<i64, _>("success_events")
            .unwrap(),
        0,
        "Job resolution records reconciliation without fabricating a Worker success event"
    );
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;
    eprintln!(
        "Production MTU Handler Job-finalization Core-stop evidence: plan={finalization_plan_id}, job={finalization_job_id}, completed phases=Apply/Verify, Core completion transaction rolled back, peer Recovery=indeterminate, human Resolution=confirm_succeeded, Agent commands=1, owners=0"
    );

    // Direct Operations Resolution has its own Core-side Audit commit
    // boundary. Reconcile one real Agent command, stop Core A while the Audit
    // insert is blocked, then let Core B retry the identical human decision.
    let direct_resolution_specs = resource_specs[19..21].to_vec();
    let (direct_crash_resource_id, direct_crash_interface) = &direct_resolution_specs[0];
    let direct_crash_agent = agents
        .iter_mut()
        .find(|agent| agent.client.resource_id == *direct_crash_resource_id)
        .expect("find the Direct Operations Resolution crash Agent");
    let direct_crash_directory = root.join(direct_crash_resource_id.to_string());
    let direct_crash_marker = direct_crash_directory.join("direct-resolution-agent-crash-marker");
    let direct_crash_wrapper = direct_crash_directory.join("ip-direct-resolution-crash-wrapper");
    let quoted_direct_interface = direct_crash_interface.replace('\'', "'\\''");
    let quoted_direct_marker = direct_crash_marker
        .display()
        .to_string()
        .replace('\'', "'\\''");
    let direct_crash_script = format!(
        "#!/usr/bin/env bash\nset -euo pipefail\n/usr/sbin/ip \"$@\"\nif [[ \"$#\" -eq 6 && \"$1\" == link && \"$2\" == set && \"$3\" == dev && \"$4\" == '{quoted_direct_interface}' && \"$5\" == mtu && \"$6\" == 1481 && ! -e '{quoted_direct_marker}' ]]; then\nprintf '%s\\n' applied > '{quoted_direct_marker}'\nsync -f '{quoted_direct_marker}'\nkill -KILL \"$PPID\"\nfi\n"
    );
    fs::write(&direct_crash_wrapper, direct_crash_script)
        .expect("write Direct Operations Resolution crash wrapper");
    fs::set_permissions(&direct_crash_wrapper, fs::Permissions::from_mode(0o700))
        .expect("make Direct Operations Resolution wrapper executable");
    direct_crash_agent.config.ip_binary = direct_crash_wrapper;
    direct_crash_agent.crash_marker = Some(direct_crash_marker.clone());
    direct_crash_agent.restart().await;
    let (direct_resolution_plan_id, direct_resolution_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &direct_resolution_specs,
        "Direct Operations Resolution Core-stop at Audit insert",
        1481,
    )
    .await;
    let (direct_apply_status, direct_apply_body) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{direct_resolution_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":direct_resolution_digest}),
    );
    assert!(
        direct_apply_status >= 500,
        "the injected Agent stop must interrupt Direct Operations after the real device write: {direct_apply_body}"
    );
    wait_device_agent_marker(&direct_crash_marker).await;
    let direct_resolution_run_id = wait_operation_run_status(
        &db,
        owner.tenant_id,
        direct_resolution_plan_id,
        "indeterminate",
    )
    .await;
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        direct_resolution_plan_id,
        direct_resolution_run_id,
        1,
    )
    .await;
    let direct_crash_agent = agents
        .iter_mut()
        .find(|agent| agent.client.resource_id == *direct_crash_resource_id)
        .expect("find Direct Operations Agent after the injected stop");
    direct_crash_agent.restart().await;
    let direct_unknown_operation_id: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![
                owner.tenant_id.into(),
                direct_resolution_run_id.into(),
                (*direct_crash_resource_id).into(),
            ],
        ))
        .await
        .expect("read Direct Operations unknown command before Resolution")
        .expect("Direct Operations crash command exists")
        .try_get_by("operation_id")
        .expect("decode Direct Operations unknown operation ID");
    let direct_unknown_agent_status = device_agent::lookup_device_operation_status(
        &direct_crash_agent.client,
        direct_unknown_operation_id,
    )
    .await
    .expect("inspect restarted Direct Operations Agent ledger")
    .expect("Direct Operations command remains in its durable ledger");
    assert_eq!(direct_unknown_agent_status.status, "unknown");
    let direct_observed_interfaces = direct_resolution_specs
        .iter()
        .map(|(resource_id, interface)| {
            let output = Command::new("/usr/sbin/ip")
                .args(["-j", "link", "show", "dev", interface])
                .output()
                .expect("inspect interface before Direct Operations Resolution");
            assert!(output.status.success());
            let state: Value =
                serde_json::from_slice(&output.stdout).expect("decode observed interface state");
            json!({"resource_id":resource_id,"interface":interface,"mtu":state[0]["mtu"]})
        })
        .collect::<Vec<_>>();
    assert!(
        direct_observed_interfaces
            .iter()
            .all(|interface| interface["mtu"] == 1481)
    );
    let direct_resolution_path =
        format!("/api/v1/operations/runs/{direct_resolution_run_id}/resolve");
    let direct_resolution_payload = json!({
        "decision":"confirmed_succeeded",
        "rationale":"Both isolated interfaces were inspected after the interrupted Apply. The durable Agent ledger and observed MTU values confirm the approved change completed.",
        "evidence":{
            "source":"isolated-network-namespace-interface-and-agent-ledger",
            "observed_interfaces":direct_observed_interfaces,
            "agent_command_status":"unknown-after-restart"
        }
    });
    let direct_audit_trigger_suffix = direct_resolution_run_id.simple().to_string();
    let direct_audit_trigger =
        format!("test_pause_direct_resolution_audit_{direct_audit_trigger_suffix}");
    let direct_audit_function =
        format!("test_pause_direct_resolution_audit_fn_{direct_audit_trigger_suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {direct_audit_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.event_type = 'operations.run_indeterminate_resolved' AND NEW.metadata->>'run_id' = '{direct_resolution_run_id}' THEN \
               PERFORM pg_sleep(5); \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Direct Operations Resolution Audit gate");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {direct_audit_trigger} BEFORE INSERT ON audit_events FOR EACH ROW EXECUTE FUNCTION {direct_audit_function}()"
        ),
    ))
    .await
    .expect("install Direct Operations Resolution Audit gate");
    let mut direct_audit_resolution_request = spawn_device_agent_operations_post(
        &core_a.url,
        &direct_resolution_path,
        &owner.token,
        &direct_resolution_payload,
    );
    let direct_audit_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%INSERT INTO%audit_events%') AS waiting",
            ))
            .await
            .expect("inspect Direct Operations Resolution Audit gate")
            .expect("Direct Operations Audit gate activity row");
        if waiting
            .try_get_by::<bool, _>("waiting")
            .expect("decode Direct Operations Audit gate activity")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < direct_audit_wait_deadline,
            "Core A did not reach the Direct Operations Resolution Audit commit boundary"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let direct_audit_crash_status = core_a.process.kill_and_wait();
    assert!(
        !direct_audit_crash_status.success(),
        "Core A must stop inside the Direct Operations Resolution Audit insert"
    );
    let direct_audit_request_status = direct_audit_resolution_request
        .wait()
        .expect("wait for Direct Operations Resolution request after Core stop");
    assert!(
        !direct_audit_request_status.success(),
        "the stopped Core cannot return a committed Direct Operations Resolution"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {direct_audit_trigger} ON audit_events"),
    ))
    .await
    .expect("remove Direct Operations Resolution Audit gate");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {direct_audit_function}()"),
    ))
    .await
    .expect("remove Direct Operations Resolution Audit gate function");
    let interrupted_direct_resolution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=run.id)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=run.id)::bigint AS resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_resolved' AND metadata->>'run_id'=$2::text)::bigint AS audits \
             FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![
                owner.tenant_id.into(),
                direct_resolution_run_id.into(),
            ],
        ))
        .await
        .expect("inspect Direct Operations Resolution rollback after Core stop")
        .expect("Direct Operations interrupted Resolution row");
    assert_eq!(
        interrupted_direct_resolution
            .try_get_by::<String, _>("status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        interrupted_direct_resolution
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        2
    );
    assert_eq!(
        interrupted_direct_resolution
            .try_get_by::<i64, _>("resolutions")
            .unwrap(),
        0
    );
    assert_eq!(
        interrupted_direct_resolution
            .try_get_by::<i64, _>("audits")
            .unwrap(),
        0
    );
    let direct_agent_decision: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![
                owner.tenant_id.into(),
                direct_resolution_run_id.into(),
                (*direct_crash_resource_id).into(),
            ],
        ))
        .await
        .expect("inspect Core command after interrupted Direct Operations Resolution")
        .expect("Direct Operations command remains present")
        .try_get_by("status")
        .expect("decode Core command state after interrupted Resolution");
    assert_eq!(
        direct_agent_decision, "indeterminate",
        "Core-side state must roll back while the Agent-side decision remains durable"
    );
    let direct_agent_terminal = device_agent::lookup_device_operation_status(
        &direct_crash_agent.client,
        direct_unknown_operation_id,
    )
    .await
    .expect("query Agent-side direct Resolution decision after Core stop")
    .expect("Direct Operations Agent decision survives Core stop");
    assert_eq!(direct_agent_terminal.status, "succeeded");
    let (direct_peer_retry_status, direct_peer_retry_body) = core_process_http_post(
        &core_b.url,
        &direct_resolution_path,
        &owner.token,
        &direct_resolution_payload,
    );
    assert_eq!(
        direct_peer_retry_status, 200,
        "peer Core retries Direct Operations Resolution after Audit-boundary stop: {direct_peer_retry_body}"
    );
    assert_eq!(direct_peer_retry_body["status"], "succeeded");
    let completed_direct_resolution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=run.id)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=run.id)::bigint AS resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_resolved' AND metadata->>'run_id'=$2::text)::bigint AS audits \
             FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![
                owner.tenant_id.into(),
                direct_resolution_run_id.into(),
            ],
        ))
        .await
        .expect("inspect Direct Operations Resolution after peer-Core retry")
        .expect("Direct Operations final Resolution row");
    assert_eq!(
        completed_direct_resolution
            .try_get_by::<String, _>("status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        completed_direct_resolution
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        0
    );
    assert_eq!(
        completed_direct_resolution
            .try_get_by::<i64, _>("resolutions")
            .unwrap(),
        1
    );
    assert_eq!(
        completed_direct_resolution
            .try_get_by::<i64, _>("audits")
            .unwrap(),
        1
    );
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;
    eprintln!(
        "Direct Operations Resolution Audit Core-stop evidence: plan={direct_resolution_plan_id}, run={direct_resolution_run_id}, Agent decision=succeeded, Core transaction=rolled_back, peer retry=succeeded, owners=0"
    );

    // This isolated Agent writes the MTU, fsyncs a marker, and then kills
    // Core A while the production Handler is still waiting for the Agent
    // response. The Agent remains alive and durably records its result.
    let (lost_response_resource_id, lost_response_interface) = &resource_specs[18];
    let interface_created = Command::new("/usr/sbin/ip")
        .args(["link", "add", lost_response_interface, "type", "dummy"])
        .status()
        .expect("create isolated Agent lost-response dummy interface");
    assert!(interface_created.success());
    let interface_up = Command::new("/usr/sbin/ip")
        .args(["link", "set", "dev", lost_response_interface, "up"])
        .status()
        .expect("bring isolated Agent lost-response interface up");
    assert!(interface_up.success());
    let mut lost_response_agent = DeviceAgentOperationsAgent::create(
        &root,
        &config_directory,
        owner.tenant_id,
        *lost_response_resource_id,
        lost_response_interface,
        DeviceAgentOperationsAgentOptions {
            kill_core_after_command_pid: Some(core_a.process.process_id()),
            ..Default::default()
        },
    )
    .await;
    let lost_response_specs = resource_specs[18..19].to_vec();
    // Prepare a competing Direct Operations Plan before the WorkPlan Job
    // acquires the Resource. Its Apply must lose against the production
    // Handler's live Job-to-Operations owner on Core B.
    let (competing_direct_plan_id, competing_direct_digest) = create_device_agent_operation_plan(
        &db,
        &core_b.url,
        &owner,
        &approver,
        &lost_response_specs,
        "Direct Operations competing with production MTU Job",
        1450,
    )
    .await;
    let (lost_response_plan_id, lost_response_plan_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &lost_response_specs,
        "Production MTU Handler Agent response loss",
        1449,
    )
    .await;
    let (lost_response_job_id, lost_response_work_plan_id, lost_response_task_id) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            *lost_response_resource_id,
            lost_response_plan_id,
            &lost_response_plan_digest,
        )
        .await;
    wait_device_agent_marker(
        lost_response_agent
            .crash_marker
            .as_ref()
            .expect("lost-response Agent has a durable command marker"),
    )
    .await;
    let stopped_core_status = core_a.process.kill_and_wait();
    assert!(
        !stopped_core_status.success(),
        "the enrolled Agent must stop Core A after the device write and before its response"
    );
    let (competing_apply_status, competing_apply_body) = core_process_http_post(
        &core_b.url,
        &format!("/api/v1/operations/plans/{competing_direct_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":competing_direct_digest}),
    );
    assert_eq!(
        competing_apply_status, 409,
        "Direct Operations must conflict with the production WorkPlan Handler's Resource owner: {competing_apply_body}"
    );
    let competing_direct_counts = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT \
                (SELECT count(*) FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2)::bigint AS runs, \
                (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=$1 AND run.plan_id=$2)::bigint AS commands, \
                (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$3 AND job_id=$4)::bigint AS job_owners",
            vec![
                owner.tenant_id.into(),
                competing_direct_plan_id.into(),
                (*lost_response_resource_id).into(),
                lost_response_job_id.into(),
            ],
        ))
        .await
        .expect("inspect production Job versus Direct Operations contention")
        .expect("production Job versus Direct Operations contention row");
    assert_eq!(
        competing_direct_counts
            .try_get_by::<i64, _>("runs")
            .unwrap(),
        0,
        "losing Direct Operations request creates no Run"
    );
    assert_eq!(
        competing_direct_counts
            .try_get_by::<i64, _>("commands")
            .unwrap(),
        0,
        "losing Direct Operations request creates no Agent command"
    );
    assert_eq!(
        competing_direct_counts
            .try_get_by::<i64, _>("job_owners")
            .unwrap(),
        1,
        "the production Job retains its Resource owner after the competing Apply is rejected"
    );
    let stopped_agent_status = lost_response_agent.process.kill_and_wait();
    assert!(
        !stopped_agent_status.success(),
        "stop the Agent while its post-write command response is still held, preserving the durable running boundary"
    );

    let lost_response_run = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.id AS run_id,job.lease_owner::text AS job_lease_owner,job.generation, \
                    job.status AS job_status,attempt.status AS attempt_status, \
                    (attempt.external_started_at IS NOT NULL) AS attempt_external_started, \
                    run.phase AS run_phase,run.status AS run_status, \
                    (run.external_started_at IS NOT NULL) AS run_external_started, \
                    command.operation_id,command.status AS command_status \
             FROM jobs job \
             JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts AND attempt.generation=job.generation \
             JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.job_attempt_number=job.attempts AND run.job_generation=job.generation AND run.execution_origin='job' \
             JOIN operation_device_commands command ON command.tenant_id=run.tenant_id AND command.run_id=run.id AND command.resource_id=$3 \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                lost_response_job_id.into(),
                (*lost_response_resource_id).into(),
            ],
        ))
        .await
        .expect("inspect production Handler after Agent-side write and Core stop")
        .expect("lost-response Job / Run / command row exists");
    assert_eq!(
        lost_response_run
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "running"
    );
    assert_eq!(
        lost_response_run
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "running"
    );
    assert!(
        lost_response_run
            .try_get_by::<bool, _>("attempt_external_started")
            .unwrap()
    );
    assert_eq!(
        lost_response_run
            .try_get_by::<String, _>("run_phase")
            .unwrap(),
        "apply"
    );
    assert_eq!(
        lost_response_run
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "running"
    );
    assert!(
        lost_response_run
            .try_get_by::<bool, _>("run_external_started")
            .unwrap()
    );
    let lost_response_run_id: Uuid = lost_response_run
        .try_get_by("run_id")
        .expect("decode lost-response Operation Run ID");
    let lost_response_operation_id: Uuid = lost_response_run
        .try_get_by("operation_id")
        .expect("decode lost-response Agent Operation ID");
    let lost_response_job_lease_owner: String = lost_response_run
        .try_get_by("job_lease_owner")
        .expect("decode lost-response Job lease owner");
    let lost_response_job_generation: i64 = lost_response_run
        .try_get_by("generation")
        .expect("decode lost-response Job generation");

    // The disconnected HTTP request cancels the in-flight child command
    // future. The Agent has already persisted `running` and the device write
    // happened, so restart must convert that durable record to `unknown`
    // without replaying it. Human Resolution will reconcile the outcome.
    lost_response_agent.process = DeviceAgentOperationsAgent::spawn_process(
        &lost_response_agent.config,
        &lost_response_agent.log_path,
    );
    lost_response_agent.wait_ready().await;
    let agent_ledger_result = device_agent::lookup_device_operation_status(
        &lost_response_agent.client,
        lost_response_operation_id,
    )
    .await
    .expect("query restarted Agent ledger after Core response loss")
    .expect("interrupted Agent command remains in the durable ledger");
    assert_eq!(
        agent_ledger_result.status, "unknown",
        "Agent restart fences the interrupted command without replay"
    );
    let applied_after_lost_response = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", lost_response_interface])
        .output()
        .expect("inspect interface after Agent response loss");
    assert!(applied_after_lost_response.status.success());
    let applied_after_lost_response: Value =
        serde_json::from_slice(&applied_after_lost_response.stdout)
            .expect("decode interface after Agent response loss");
    assert_eq!(applied_after_lost_response[0]["mtu"], 1449);

    let current_job_status: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), lost_response_job_id.into()],
        ))
        .await
        .expect("inspect response-loss Job before prompting peer Recovery")
        .expect("response-loss Job remains present")
        .try_get_by("status")
        .expect("decode response-loss Job status");
    if current_job_status == "running" {
        let expired_job = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' \
                 WHERE tenant_id=$1 AND id=$2 AND status='running' AND lease_owner::text=$3 AND generation=$4",
                vec![
                    owner.tenant_id.into(),
                    lost_response_job_id.into(),
                    lost_response_job_lease_owner.into(),
                    lost_response_job_generation.into(),
                ],
            ))
            .await
            .expect("expire only the Job lease interrupted by Agent response loss");
        assert_eq!(expired_job.rows_affected(), 1);
    } else {
        assert_eq!(
            current_job_status, "indeterminate",
            "only peer Recovery may advance the interrupted Job before human Resolution"
        );
    }

    let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    loop {
        let recovered = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT job.status AS job_status,attempt.status AS attempt_status,run.status AS run_status, \
                        (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id)::bigint AS owner_count, \
                        (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id AND owner.owner_kind='operation' AND owner.operation_run_id=$3 AND owner.state='indeterminate' AND owner.lease_expires_at='infinity'::timestamptz)::bigint AS fenced_operation_owners, \
                        (SELECT count(*) FROM audit_events audit WHERE audit.tenant_id=$1 AND audit.event_type='operations.job_run_indeterminate' AND audit.metadata->>'job_id'=job.id::text AND audit.metadata->>'run_id'=$3::text)::bigint AS recovery_audits \
                 FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
                 JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.id=$3 \
                 WHERE job.tenant_id=$1 AND job.id=$2",
                vec![
                    owner.tenant_id.into(),
                    lost_response_job_id.into(),
                    lost_response_run_id.into(),
                ],
            ))
            .await
            .expect("inspect peer-Core Recovery after production Handler response loss");
        if let Some(row) = recovered {
            let job_status: String = row.try_get_by("job_status").unwrap();
            let attempt_status: String = row.try_get_by("attempt_status").unwrap();
            let run_status: String = row.try_get_by("run_status").unwrap();
            let owner_count: i64 = row.try_get_by("owner_count").unwrap();
            let recovery_audits: i64 = row.try_get_by("recovery_audits").unwrap();
            if job_status == "indeterminate"
                && attempt_status == "lease_lost"
                && run_status == "indeterminate"
                && owner_count == 1
                && recovery_audits == 1
            {
                assert_eq!(
                    row.try_get_by::<i64, _>("fenced_operation_owners").unwrap(),
                    1
                );
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < recovery_deadline,
            "peer Core did not fence the production Handler's lost-response outcome"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let indeterminate_agent_command = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2",
            vec![owner.tenant_id.into(), lost_response_run_id.into()],
        ))
        .await
        .expect("inspect Core command state after lost-response Recovery")
        .expect("Core Agent command row remains present");
    assert_eq!(
        indeterminate_agent_command
            .try_get_by::<String, _>("status")
            .unwrap(),
        "indeterminate"
    );
    let agent_ledger_result = device_agent::lookup_device_operation_status(
        &lost_response_agent.client,
        lost_response_operation_id,
    )
    .await
    .expect("read durable unknown Agent result before human Resolution")
    .expect("Agent unknown result remains in the durable ledger");
    assert_eq!(agent_ledger_result.status, "unknown");

    let lost_response_resolution_path = format!(
        "/api/v1/work-plan-tasks/{lost_response_task_id}/jobs/{lost_response_job_id}/resolve"
    );
    let lost_response_resolution_payload = json!({
        "rationale":"The isolated interface was inspected after the Agent restarted with an unknown command. The observed MTU confirms the requested write completed before the response was lost.",
        "evidence":{
            "source":"isolated-network-namespace-interface-and-restarted-agent-ledger",
            "observed_interface":{"name":lost_response_interface,"mtu":1449},
            "agent_command_status":"unknown"
        },
        "decision":{
            "decision":"confirm_succeeded",
            "result":{"operation":"resource.interface.mtu.set","outcome":"human-confirmed-after-response-loss","resource_id":lost_response_resource_id,"mtu":1449}
        }
    });

    // Preserve the original enrollment and reject every replacement shape
    // while the command remains unresolved. A new identity / epoch cannot
    // overwrite the old SQLite file or be opened against its metadata.
    let stopped_for_enrollment_test = lost_response_agent.process.kill_and_wait();
    assert!(
        !stopped_for_enrollment_test.success(),
        "stop the Agent before checking replacement against its existing ledger"
    );
    let mut replacement_identity_config = lost_response_agent.config.clone();
    replacement_identity_config.device_identity = Uuid::new_v4();
    replacement_identity_config.device_epoch = Uuid::new_v4();
    let replacement_provision_error = DeviceAgent::provision(replacement_identity_config.clone())
        .await
        .expect_err("an unresolved Agent ledger cannot be overwritten by replacement enrollment");
    assert!(
        replacement_provision_error.contains("could not create Agent database"),
        "unresolved Agent database remains protected against replacement: {replacement_provision_error}"
    );
    let replacement_open_error = match DeviceAgent::open(replacement_identity_config).await {
        Ok(_) => panic!("an unresolved Agent ledger must reject replacement identity / epoch"),
        Err(error) => error,
    };
    assert!(
        replacement_open_error
            .to_string()
            .contains("enrollment_mismatch"),
        "unresolved Agent ledger rejects replacement identity / epoch: {replacement_open_error}"
    );

    let enrollment_config_path = config_directory.join(format!("{lost_response_resource_id}.json"));
    let original_enrollment_config = fs::read(&enrollment_config_path)
        .expect("preserve original Core enrollment while testing mismatch rejection");
    let mut mismatched_enrollment: Value = serde_json::from_slice(&original_enrollment_config)
        .expect("decode original Core Agent enrollment");
    mismatched_enrollment["device_identity"] = json!(Uuid::new_v4());
    fs::write(
        &enrollment_config_path,
        serde_json::to_vec(&mismatched_enrollment)
            .expect("encode mismatched Device Identity enrollment"),
    )
    .expect("install temporary mismatched Device Identity enrollment");
    let (identity_resolution_status, identity_resolution_body) = core_process_http_post(
        &core_b.url,
        &lost_response_resolution_path,
        &owner.token,
        &lost_response_resolution_payload,
    );
    assert_eq!(
        identity_resolution_status, 400,
        "Core must reject human Resolution against a mismatched Device Identity: {identity_resolution_body}"
    );
    mismatched_enrollment["device_identity"] = json!(lost_response_agent.client.device_identity);
    mismatched_enrollment["device_epoch"] = json!(Uuid::new_v4());
    fs::write(
        &enrollment_config_path,
        serde_json::to_vec(&mismatched_enrollment)
            .expect("encode mismatched Device Epoch enrollment"),
    )
    .expect("install temporary mismatched Device Epoch enrollment");
    let (epoch_resolution_status, epoch_resolution_body) = core_process_http_post(
        &core_b.url,
        &lost_response_resolution_path,
        &owner.token,
        &lost_response_resolution_payload,
    );
    assert_eq!(
        epoch_resolution_status, 400,
        "Core must reject human Resolution against a mismatched Device Epoch: {epoch_resolution_body}"
    );
    fs::write(&enrollment_config_path, &original_enrollment_config)
        .expect("restore original Core Agent enrollment after identity / epoch checks");

    // Missing and corrupt local ledgers must block Agent startup and human
    // Resolution. Keep the original files intact so the positive recovery
    // below can prove that the same Unknown operation is still present.
    let ledger_path = &lost_response_agent.config.database_path;
    let ledger_wal_path = PathBuf::from(format!("{}-wal", ledger_path.display()));
    let ledger_shm_path = PathBuf::from(format!("{}-shm", ledger_path.display()));
    let missing_ledger_path = ledger_path.with_extension("sqlite.missing-test-backup");
    let missing_wal_path = ledger_wal_path.with_extension("wal.missing-test-backup");
    let missing_shm_path = ledger_shm_path.with_extension("shm.missing-test-backup");
    fs::rename(ledger_path, &missing_ledger_path)
        .expect("simulate unavailable Agent SQLite ledger without destroying test evidence");
    if ledger_wal_path.exists() {
        fs::rename(&ledger_wal_path, &missing_wal_path)
            .expect("preserve Agent WAL while simulating ledger loss");
    }
    if ledger_shm_path.exists() {
        fs::rename(&ledger_shm_path, &missing_shm_path)
            .expect("preserve Agent shared-memory file while simulating ledger loss");
    }
    let missing_ledger_open_error =
        match DeviceAgent::open(lost_response_agent.config.clone()).await {
            Ok(_) => panic!("Agent must refuse to start when its durable ledger is missing"),
            Err(error) => error,
        };
    assert!(
        missing_ledger_open_error
            .to_string()
            .contains("state_store_unavailable"),
        "missing Agent ledger is a startup failure: {missing_ledger_open_error}"
    );
    let (missing_ledger_resolution_status, missing_ledger_resolution_body) = core_process_http_post(
        &core_b.url,
        &lost_response_resolution_path,
        &owner.token,
        &lost_response_resolution_payload,
    );
    assert_eq!(
        missing_ledger_resolution_status, 400,
        "human Resolution must remain blocked while the Agent ledger is unavailable: {missing_ledger_resolution_body}"
    );
    fs::rename(&missing_ledger_path, ledger_path)
        .expect("restore original Agent ledger after missing-ledger fail-closed check");
    if missing_wal_path.exists() {
        fs::rename(&missing_wal_path, &ledger_wal_path)
            .expect("restore preserved Agent WAL after missing-ledger check");
    }
    if missing_shm_path.exists() {
        fs::rename(&missing_shm_path, &ledger_shm_path)
            .expect("restore preserved Agent shared-memory file after missing-ledger check");
    }

    let corrupt_ledger_path = ledger_path.with_extension("sqlite.corrupt-test-backup");
    let corrupt_wal_path = ledger_wal_path.with_extension("wal.corrupt-test-backup");
    let corrupt_shm_path = ledger_shm_path.with_extension("shm.corrupt-test-backup");
    fs::rename(ledger_path, &corrupt_ledger_path)
        .expect("preserve original Agent ledger before corruption test");
    if ledger_wal_path.exists() {
        fs::rename(&ledger_wal_path, &corrupt_wal_path)
            .expect("preserve Agent WAL before corruption test");
    }
    if ledger_shm_path.exists() {
        fs::rename(&ledger_shm_path, &corrupt_shm_path)
            .expect("preserve Agent shared-memory file before corruption test");
    }
    device_operations_write_private(ledger_path, b"marron-corrupt-agent-ledger\n");
    let corrupt_ledger_open_error =
        match DeviceAgent::open(lost_response_agent.config.clone()).await {
            Ok(_) => panic!("Agent must refuse to start with a corrupt durable ledger"),
            Err(error) => error,
        };
    assert!(
        corrupt_ledger_open_error
            .to_string()
            .contains("state_store_unavailable")
            || corrupt_ledger_open_error
                .to_string()
                .contains("internal_error"),
        "corrupt Agent ledger is a startup failure: {corrupt_ledger_open_error}"
    );
    let (corrupt_ledger_resolution_status, corrupt_ledger_resolution_body) = core_process_http_post(
        &core_b.url,
        &lost_response_resolution_path,
        &owner.token,
        &lost_response_resolution_payload,
    );
    assert_eq!(
        corrupt_ledger_resolution_status, 400,
        "human Resolution must remain blocked while the Agent ledger is corrupt: {corrupt_ledger_resolution_body}"
    );
    fs::remove_file(ledger_path).expect("remove corrupt test ledger file");
    fs::rename(&corrupt_ledger_path, ledger_path)
        .expect("restore original Agent ledger after corrupt-ledger fail-closed check");
    if corrupt_wal_path.exists() {
        fs::rename(&corrupt_wal_path, &ledger_wal_path)
            .expect("restore preserved Agent WAL after corrupt-ledger check");
    }
    if corrupt_shm_path.exists() {
        fs::rename(&corrupt_shm_path, &ledger_shm_path)
            .expect("restore preserved Agent shared-memory file after corrupt-ledger check");
    }
    lost_response_agent.process = DeviceAgentOperationsAgent::spawn_process(
        &lost_response_agent.config,
        &lost_response_agent.log_path,
    );
    lost_response_agent.wait_ready().await;
    let restored_ledger_result = device_agent::lookup_device_operation_status(
        &lost_response_agent.client,
        lost_response_operation_id,
    )
    .await
    .expect("query restored durable Agent ledger before human Resolution")
    .expect("restored Agent ledger retains the interrupted operation");
    assert_eq!(restored_ledger_result.status, "unknown");

    let retained_indeterminate_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id AND owner.state='indeterminate' AND owner.lease_expires_at='infinity'::timestamptz)::bigint AS owners \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.id=$3 \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                lost_response_job_id.into(),
                lost_response_run_id.into(),
            ],
        ))
        .await
        .expect("verify fail-closed Agent recovery state")
        .expect("Indeterminate Job / Run remains present");
    assert_eq!(
        retained_indeterminate_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        retained_indeterminate_state
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        retained_indeterminate_state
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        1,
        "Agent identity mismatch, replacement, missing ledger, and corrupt ledger do not release the Resource owner"
    );

    let (resolution_status, resolution_body) = core_process_http_post(
        &core_b.url,
        &lost_response_resolution_path,
        &owner.token,
        &lost_response_resolution_payload,
    );
    assert_eq!(
        resolution_status, 200,
        "human Resolution must reconcile the durable Agent command after lost response: {resolution_body}"
    );
    assert_eq!(resolution_body["status"], "succeeded");
    let resolved_lost_response = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions resolution WHERE resolution.tenant_id=$1 AND resolution.run_id=run.id AND resolution.decision='confirmed_succeeded')::bigint AS run_resolutions, \
                    (SELECT count(*) FROM job_resolutions resolution WHERE resolution.tenant_id=$1 AND resolution.job_id=job.id AND resolution.decision='confirmed_succeeded')::bigint AS job_resolutions \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.id=$3 \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                lost_response_job_id.into(),
                lost_response_run_id.into(),
            ],
        ))
        .await
        .expect("verify human Resolution after production Handler response loss")
        .expect("resolved production Handler Job row remains present");
    assert_eq!(
        resolved_lost_response
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        resolved_lost_response
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        resolved_lost_response
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        0
    );
    assert_eq!(
        resolved_lost_response
            .try_get_by::<i64, _>("run_resolutions")
            .unwrap(),
        1
    );
    assert_eq!(
        resolved_lost_response
            .try_get_by::<i64, _>("job_resolutions")
            .unwrap(),
        1
    );
    let projection_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let projection_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM work_plan_events \
                 WHERE tenant_id=$1 AND work_plan_id=$2 AND object_id=$3 \
                   AND event_type='automated_task_job_state_projected' \
                   AND metadata->>'job_id'=$4 AND metadata->>'job_status'='succeeded'",
                vec![
                    owner.tenant_id.into(),
                    lost_response_work_plan_id.into(),
                    lost_response_task_id.into(),
                    lost_response_job_id.to_string().into(),
                ],
            ))
            .await
            .expect("inspect WorkPlan projection after lost-response Resolution")
            .expect("lost-response WorkPlan projection count row")
            .try_get_by("count")
            .expect("decode lost-response WorkPlan projection count");
        if projection_count == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < projection_deadline,
            "WorkPlan Task did not receive the human-resolved Job projection"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;
    eprintln!(
        "Production MTU Handler lost-response evidence: plan={lost_response_plan_id}, job={lost_response_job_id}, run={lost_response_run_id}, Agent restart=unknown without replay, Peer Recovery=indeterminate, human Resolution=succeeded, Resource owners=0"
    );

    // Production MTU Job path: WorkPlan -> Worker -> shared ownership ->
    // atomic Operations handoff -> real Device Agent Apply -> Verify.
    // Resource 1 has a healthy Agent and is independent of the crash fixtures
    // used by the later Recovery scenarios.
    let mtu_specs = resource_specs[1..2].to_vec();
    let (mtu_plan_id, mtu_plan_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &mtu_specs,
        "Real Device Agent production MTU Job",
        1423,
    )
    .await;
    let (mtu_job_id, mtu_work_plan_id, mtu_task_id) = create_device_agent_mtu_job(
        &core_a.url,
        &owner,
        mtu_specs[0].0,
        mtu_plan_id,
        &mtu_plan_digest,
    )
    .await;
    let (mtu_job_status, mtu_job_result, mtu_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, mtu_job_id).await;
    assert_eq!(
        mtu_job_status, "succeeded",
        "production MTU Job must complete Apply and Verify"
    );
    assert_eq!(mtu_task_status, "succeeded");
    let mtu_job_result = mtu_job_result.expect("successful MTU Job persists its result");
    assert_eq!(mtu_job_result["operation"], "resource.interface.mtu.set");
    assert_eq!(mtu_job_result["outcome"], "verified");
    assert_eq!(mtu_job_result["desired_state_verified"], true);
    assert_eq!(mtu_job_result["resource_id"], mtu_specs[0].0.to_string());
    assert_eq!(mtu_job_result["interface"], mtu_specs[0].1);
    assert_eq!(mtu_job_result["mtu"], 1423);

    let observed_mtu = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", &mtu_specs[0].1])
        .output()
        .expect("inspect real interface after production MTU Job");
    assert!(observed_mtu.status.success(), "read MTU target interface");
    let observed_mtu: Value = serde_json::from_slice(&observed_mtu.stdout)
        .expect("decode real interface MTU after production Job");
    assert_eq!(observed_mtu[0]["mtu"], 1423);

    let mtu_execution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.retry_safety,job.attempts, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='apply' AND run.status='succeeded')::bigint AS apply_runs, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='verify' AND run.status='succeeded')::bigint AS verify_runs, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS total_runs, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id)::bigint AS remaining_owners, \
                    (SELECT count(*) FROM audit_events audit WHERE audit.tenant_id=job.tenant_id AND audit.event_type='operations.job_phase_completed' AND audit.metadata->>'job_id'=job.id::text)::bigint AS phase_audits, \
                    (SELECT count(*) FROM event_outbox event WHERE event.tenant_id=job.tenant_id AND event.aggregate_id=job.id AND event.event_type IN ('job.operations_phase_completed','job.succeeded'))::bigint AS job_outbox \
             FROM jobs job WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), mtu_job_id.into()],
        ))
        .await
        .expect("inspect persisted production MTU Job lifecycle")
        .expect("production MTU Job lifecycle row exists");
    assert_eq!(
        mtu_execution
            .try_get_by::<String, _>("retry_safety")
            .unwrap(),
        "non_replayable"
    );
    assert_eq!(mtu_execution.try_get_by::<i64, _>("apply_runs").unwrap(), 1);
    assert_eq!(
        mtu_execution.try_get_by::<i64, _>("verify_runs").unwrap(),
        1
    );
    assert_eq!(mtu_execution.try_get_by::<i64, _>("total_runs").unwrap(), 2);
    assert_eq!(
        mtu_execution
            .try_get_by::<i64, _>("remaining_owners")
            .unwrap(),
        0
    );
    assert_eq!(
        mtu_execution.try_get_by::<i64, _>("phase_audits").unwrap(),
        2
    );
    assert_eq!(mtu_execution.try_get_by::<i64, _>("job_outbox").unwrap(), 3);

    let mtu_task_projection: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM work_plan_events WHERE tenant_id=$1 AND work_plan_id=$2 AND event_type='automated_task_job_state_projected' AND object_kind='task' AND object_id::text=$4 AND metadata->>'job_id'=$3 AND metadata->>'job_status'='succeeded'",
            vec![
                owner.tenant_id.into(),
                mtu_work_plan_id.into(),
                mtu_job_id.to_string().into(),
                mtu_task_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect MTU WorkPlan Task projection event")
        .expect("MTU WorkPlan projection count row")
        .try_get_by("count")
        .expect("decode MTU WorkPlan projection count");
    assert_eq!(mtu_task_projection, 1);

    eprintln!(
        "Production MTU Job evidence: plan={mtu_plan_id}, job={mtu_job_id}, work_plan={mtu_work_plan_id}, task={mtu_task_id}, apply_run={}, verify_run={}, interface={}, mtu=1423, task_status={mtu_task_status}",
        mtu_job_result["apply_run_id"], mtu_job_result["verify_run_id"], mtu_specs[0].1,
    );

    // Handler admission rejects stale Plan digests and missing / revoked
    // Discovery authorization before Resource reservation or Agent dispatch.
    let (stale_digest_plan, _) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &mtu_specs,
        "Reject stale MTU Plan digest",
        1424,
    )
    .await;
    let (stale_digest_job, stale_digest_work_plan, stale_digest_task) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            mtu_specs[0].0,
            stale_digest_plan,
            &"0".repeat(64),
        )
        .await;
    let (stale_digest_status, _, stale_digest_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, stale_digest_job).await;
    assert_eq!(stale_digest_status, "failed");
    assert_eq!(stale_digest_task_status, "failed");
    assert_device_agent_mtu_job_rejected_before_operations(
        &db,
        owner.tenant_id,
        stale_digest_job,
        stale_digest_work_plan,
        stale_digest_task,
        &mtu_specs[0].1,
        1423,
    )
    .await;

    let (missing_approval_plan, missing_approval_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &mtu_specs,
        "Reject MTU Plan without human Approval",
        1424,
    )
    .await;
    let invalidated_approvals = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_approvals SET invalidated_at=clock_timestamp(),invalidation_reason='test_missing_approval' WHERE tenant_id=$1 AND plan_id=$2 AND invalidated_at IS NULL",
            vec![owner.tenant_id.into(), missing_approval_plan.into()],
        ))
        .await
        .expect("invalidate the human Approval for the missing-approval test");
    assert_eq!(invalidated_approvals.rows_affected(), 1);
    let (missing_approval_job, missing_approval_work_plan, missing_approval_task) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            mtu_specs[0].0,
            missing_approval_plan,
            &missing_approval_digest,
        )
        .await;
    let (missing_approval_status, _, missing_approval_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, missing_approval_job).await;
    assert_eq!(missing_approval_status, "failed");
    assert_eq!(missing_approval_task_status, "failed");
    assert_device_agent_mtu_job_rejected_before_operations(
        &db,
        owner.tenant_id,
        missing_approval_job,
        missing_approval_work_plan,
        missing_approval_task,
        &mtu_specs[0].1,
        1423,
    )
    .await;

    let (revoked_authorization_plan, revoked_authorization_digest) =
        create_device_agent_operation_plan(
            &db,
            &core_a.url,
            &owner,
            &approver,
            &mtu_specs,
            "Reject MTU Plan after Discovery Authorization revocation",
            1424,
        )
        .await;
    let revoked_authorization = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT adapter_authorizations ->> $3 AS authorization_id FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![
                owner.tenant_id.into(),
                revoked_authorization_plan.into(),
                mtu_specs[0].0.to_string().into(),
            ],
        ))
        .await
        .expect("read Plan-bound Discovery Authorization")
        .expect("Plan-bound Discovery Authorization exists");
    let revoked_authorization_id: Uuid = revoked_authorization
        .try_get_by::<String, _>("authorization_id")
        .expect("decode Plan-bound Discovery Authorization ID")
        .parse()
        .expect("Plan-bound Discovery Authorization ID is a UUID");
    let revoked = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET enabled=false WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), revoked_authorization_id.into()],
        ))
        .await
        .expect("revoke the Plan-bound Discovery Authorization");
    assert_eq!(revoked.rows_affected(), 1);
    let (revoked_authorization_job, revoked_authorization_work_plan, revoked_authorization_task) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            mtu_specs[0].0,
            revoked_authorization_plan,
            &revoked_authorization_digest,
        )
        .await;
    let (revoked_authorization_status, _, revoked_authorization_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, revoked_authorization_job).await;
    assert_eq!(revoked_authorization_status, "failed");
    assert_eq!(revoked_authorization_task_status, "failed");
    assert_device_agent_mtu_job_rejected_before_operations(
        &db,
        owner.tenant_id,
        revoked_authorization_job,
        revoked_authorization_work_plan,
        revoked_authorization_task,
        &mtu_specs[0].1,
        1423,
    )
    .await;

    let (revoked_policy_plan, revoked_policy_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &mtu_specs,
        "Reject MTU Job after requester Apply Policy revocation",
        1424,
    )
    .await;
    let apply_policy_rule: Uuid = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND resource_id IS NULL AND action='operations:apply' AND effect='allow' ORDER BY created_at LIMIT 1",
            vec![owner.tenant_id.into(), owner.principal_id.into()],
        ))
        .await
        .expect("find the requester's global Apply Policy grant")
        .expect("requester Apply Policy grant exists")
        .try_get_by("id")
        .expect("decode requester Apply Policy rule ID");
    let revoked_policy = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM policy_rules WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), apply_policy_rule.into()],
        ))
        .await
        .expect("revoke requester Apply Policy after Plan Approval");
    assert_eq!(revoked_policy.rows_affected(), 1);
    let (revoked_policy_job, revoked_policy_work_plan, revoked_policy_task) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            mtu_specs[0].0,
            revoked_policy_plan,
            &revoked_policy_digest,
        )
        .await;
    let (revoked_policy_status, _, revoked_policy_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, revoked_policy_job).await;
    assert_eq!(revoked_policy_status, "failed");
    assert_eq!(revoked_policy_task_status, "failed");
    assert_device_agent_mtu_job_rejected_before_operations(
        &db,
        owner.tenant_id,
        revoked_policy_job,
        revoked_policy_work_plan,
        revoked_policy_task,
        &mtu_specs[0].1,
        1423,
    )
    .await;
    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: owner.principal_id,
            resource_id: None,
            action: "operations:apply".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("restore requester Apply Policy for later real-Agent scenarios");

    // Disable the immutable requester in the same transaction that inserts
    // the matching Job. The worker cannot observe the queued Job until this
    // transaction commits, so it deterministically sees the disabled
    // Principal before the production Handler reaches Operations handoff.
    let (disabled_principal_plan, disabled_principal_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &mtu_specs,
        "Reject MTU Job after requester Principal disablement",
        1424,
    )
    .await;
    let (disabled_principal_work_plan, disabled_principal_task, disabled_principal_task_version) =
        create_device_agent_mtu_work_plan(
            &core_a.url,
            &owner,
            mtu_specs[0].0,
            disabled_principal_plan,
            &disabled_principal_digest,
        )
        .await;
    let trigger_suffix = Uuid::new_v4().simple().to_string();
    let trigger_function = format!("marron_test_disable_requester_{trigger_suffix}");
    let trigger_name = format!("marron_test_disable_requester_job_{trigger_suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {trigger_function}() RETURNS trigger LANGUAGE plpgsql AS $function$ \
             BEGIN \
               IF NEW.kind = 'resource.interface.mtu.set' AND NEW.payload->>'task_id' = '{disabled_principal_task}' THEN \
                 UPDATE local_users SET disabled_at=COALESCE(disabled_at,clock_timestamp()) WHERE principal_id='{owner_principal}'; \
               END IF; \
               RETURN NEW; \
             END; \
             $function$",
            owner_principal = owner.principal_id,
        ),
    ))
    .await
    .expect("install test-only transactional requester disable trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {trigger_name} AFTER INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION {trigger_function}()"
        ),
    ))
    .await
    .expect("attach requester disable trigger to Job insertion");
    let disabled_principal_job = enqueue_device_agent_mtu_job(
        &core_a.url,
        &owner,
        disabled_principal_task,
        disabled_principal_task_version,
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {trigger_name} ON jobs"),
    ))
    .await
    .expect("remove requester disable trigger after its targeted Job insert");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {trigger_function}()"),
    ))
    .await
    .expect("remove requester disable trigger function");
    let disabled_before_worker: Option<chrono::DateTime<Utc>> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT disabled_at FROM local_users WHERE principal_id=$1",
            vec![owner.principal_id.into()],
        ))
        .await
        .expect("verify requester was disabled before queued Job became visible")
        .expect("requester Local User remains available")
        .try_get_by("disabled_at")
        .expect("decode pre-worker requester disabled_at");
    assert!(disabled_before_worker.is_some());
    let (disabled_principal_status, _, disabled_principal_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, disabled_principal_job).await;
    assert_eq!(disabled_principal_status, "failed");
    assert_eq!(disabled_principal_task_status, "failed");
    assert_device_agent_mtu_job_rejected_before_operations(
        &db,
        owner.tenant_id,
        disabled_principal_job,
        disabled_principal_work_plan,
        disabled_principal_task,
        &mtu_specs[0].1,
        1423,
    )
    .await;
    let requester_disabled_at: Option<chrono::DateTime<Utc>> = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT disabled_at FROM local_users WHERE principal_id=$1",
            vec![owner.principal_id.into()],
        ))
        .await
        .expect("inspect requester Principal disablement")
        .expect("requester Local User remains available")
        .try_get_by("disabled_at")
        .expect("decode requester Principal disabled_at");
    assert!(requester_disabled_at.is_some());
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE local_users SET disabled_at=NULL WHERE principal_id=$1",
        vec![owner.principal_id.into()],
    ))
    .await
    .expect("restore requester Principal after its disabled-state rejection test");

    let (missing_enrollment_plan, missing_enrollment_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &mtu_specs,
        "Reject MTU Job when Agent enrollment is missing",
        1424,
    )
    .await;
    let enrollment_path = config_directory.join(format!("{}.json", mtu_specs[0].0));
    let disabled_enrollment_path =
        config_directory.join(format!("{}.json.disabled", mtu_specs[0].0));
    fs::rename(&enrollment_path, &disabled_enrollment_path)
        .expect("temporarily remove the Resource's Core Agent enrollment");
    let (missing_enrollment_job, _missing_enrollment_work_plan, _missing_enrollment_task) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            mtu_specs[0].0,
            missing_enrollment_plan,
            &missing_enrollment_digest,
        )
        .await;
    let (missing_enrollment_status, _, missing_enrollment_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, missing_enrollment_job).await;
    fs::rename(&disabled_enrollment_path, &enrollment_path)
        .expect("restore the Resource's Core Agent enrollment after rejection");
    assert_eq!(missing_enrollment_status, "failed");
    assert_eq!(missing_enrollment_task_status, "failed");
    let missing_enrollment_evidence = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.retry_safety,job.attempts,task.status AS task_status, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id)::bigint AS remaining_owners, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS operation_runs, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='apply' AND run.status='failed' AND run.external_started_at IS NULL)::bigint AS safely_failed_runs, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id)::bigint AS agent_commands \
             FROM jobs job JOIN work_plan_task_jobs link ON link.tenant_id=job.tenant_id AND link.job_id=job.id \
             JOIN work_plan_tasks task ON task.tenant_id=link.tenant_id AND task.work_plan_id=link.work_plan_id AND task.id=link.task_id \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), missing_enrollment_job.into()],
        ))
        .await
        .expect("inspect missing-Agent-enrollment Job outcome")
        .expect("missing-Agent-enrollment Job evidence exists");
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<String, _>("retry_safety")
            .unwrap(),
        "non_replayable"
    );
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<i16, _>("attempts")
            .unwrap(),
        1
    );
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<String, _>("task_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<i64, _>("remaining_owners")
            .unwrap(),
        0,
        "known pre-dispatch enrollment failure releases the Resource owner"
    );
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<i64, _>("operation_runs")
            .unwrap(),
        1
    );
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<i64, _>("safely_failed_runs")
            .unwrap(),
        1,
        "missing enrollment fails before the external-start marker"
    );
    assert_eq!(
        missing_enrollment_evidence
            .try_get_by::<i64, _>("agent_commands")
            .unwrap(),
        0,
        "missing enrollment sends no Agent command"
    );
    let enrollment_failure_interface = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", &mtu_specs[0].1])
        .output()
        .expect("inspect interface after missing enrollment rejection");
    assert!(enrollment_failure_interface.status.success());
    let enrollment_failure_interface: Value =
        serde_json::from_slice(&enrollment_failure_interface.stdout)
            .expect("decode interface after missing enrollment rejection");
    assert_eq!(enrollment_failure_interface[0]["mtu"], 1423);
    eprintln!(
        "Production MTU Handler admission evidence: stale Plan digest, missing human Approval, revoked Discovery Authorization, revoked requester Apply Policy, and disabled requester Principal were rejected before Operations handoff; missing Agent enrollment failed before external start and dispatch."
    );

    // Live partial Apply: one Agent dies after the iproute2 write, its restart
    // reports Unknown, and the peer Resource completes successfully.
    let direct_specs = resource_specs[0..2].to_vec();
    let (direct_plan_id, direct_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &direct_specs,
        "Real Device Agent direct partial Apply",
        1400,
    )
    .await;
    let (direct_http_status, direct_response) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{direct_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":direct_digest}),
    );
    assert_ne!(
        direct_http_status, 200,
        "one Unknown Resource and one successful Resource cannot produce a successful multi-Resource Apply: {direct_response}"
    );
    let direct_run_id =
        wait_operation_run_status(&db, owner.tenant_id, direct_plan_id, "indeterminate").await;
    assert_indeterminate_device_owner_set(&db, owner.tenant_id, direct_plan_id, direct_run_id, 1)
        .await;
    for resource_id in direct_specs.iter().map(|(id, _)| *id) {
        let command_row = db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![owner.tenant_id.into(), direct_run_id.into(), resource_id.into()],
        )).await.expect("read per-Resource Device Agent operation ID").expect("per-Resource command exists");
        let operation_id: Uuid = command_row
            .try_get_by("operation_id")
            .expect("decode Device Agent operation ID");
        let agent = agents
            .iter_mut()
            .find(|agent| agent.client.resource_id == resource_id)
            .unwrap();
        if let Some(marker) = agent.crash_marker.as_ref() {
            wait_device_agent_marker(marker).await;
            agent.restart().await;
            let status = device_agent::lookup_device_operation_status(&agent.client, operation_id)
                .await
                .expect("query restarted Agent state")
                .expect("uncertain Agent operation remains queryable");
            assert_eq!(
                status.status, "unknown",
                "Agent restart preserves an uncertain command as Unknown"
            );
        } else {
            let status = device_agent::lookup_device_operation_status(&agent.client, operation_id)
                .await
                .expect("query successful Agent state")
                .expect("successful Agent operation is queryable");
            assert_eq!(status.status, "succeeded");
        }
    }
    let direct_audits: i64 = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate' AND metadata->>'run_id'=$2",
        vec![owner.tenant_id.into(), direct_run_id.to_string().into()],
    )).await.expect("count direct partial Apply audit").expect("direct audit count row").try_get_by("count").expect("decode direct audit count");
    assert_eq!(direct_audits, 1);

    // Direct Operations human Resolution uses the real Agent command rows.
    // Force a later Resource-owner DELETE to fail after the Agent has durably
    // reconciled the unknown command, then retry the identical request.
    let direct_resolution_path = format!("/api/v1/operations/runs/{direct_run_id}/resolve");
    let direct_resolution_payload = json!({
        "decision":"confirmed_succeeded",
        "rationale":"Both isolated interfaces were inspected and confirm the requested MTU was applied.",
        "evidence":{
            "source":"isolated-network-namespace-interface-inspection",
            "observed_mtu":1400
        }
    });
    let direct_resolution_failure_resource = direct_specs[1].0;
    let direct_resolution_trigger_suffix = direct_run_id.simple().to_string();
    let direct_resolution_trigger =
        format!("test_fail_direct_owner_release_{direct_resolution_trigger_suffix}");
    let direct_resolution_function =
        format!("test_fail_direct_owner_release_fn_{direct_resolution_trigger_suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {direct_resolution_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.operation_run_id = '{direct_run_id}' AND OLD.resource_id = '{direct_resolution_failure_resource}' THEN \
               RAISE EXCEPTION 'injected direct Operations owner release failure'; \
             END IF; RETURN OLD; END $$"
        ),
    ))
    .await
    .expect("create direct Operations owner release failure function");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {direct_resolution_trigger} BEFORE DELETE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {direct_resolution_function}()"
        ),
    ))
    .await
    .expect("install direct Operations owner DELETE failure trigger");
    let (failed_direct_resolution_status, failed_direct_resolution_body) = core_process_http_post(
        &core_a.url,
        &direct_resolution_path,
        &owner.token,
        &direct_resolution_payload,
    );
    assert_eq!(
        failed_direct_resolution_status, 500,
        "injected direct owner release failure must roll back Core Resolution: {failed_direct_resolution_body}"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {direct_resolution_trigger} ON resource_execution_ownerships"),
    ))
    .await
    .expect("remove direct Operations owner failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {direct_resolution_function}()"),
    ))
    .await
    .expect("remove direct Operations owner failure function");

    let direct_resolution_rollback = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$2)::bigint AS resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_resolved' AND metadata->>'run_id'=$3)::bigint AS audits \
             FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![owner.tenant_id.into(), direct_run_id.into(), direct_run_id.to_string().into()],
        ))
        .await
        .expect("inspect direct Operations Resolution transaction rollback")
        .expect("direct Operations Resolution rollback row");
    assert_eq!(
        direct_resolution_rollback
            .try_get_by::<String, _>("status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        direct_resolution_rollback
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        2
    );
    assert_eq!(
        direct_resolution_rollback
            .try_get_by::<i64, _>("resolutions")
            .unwrap(),
        0
    );
    assert_eq!(
        direct_resolution_rollback
            .try_get_by::<i64, _>("audits")
            .unwrap(),
        0
    );
    let reconciled_direct_command = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![owner.tenant_id.into(), direct_run_id.into(), direct_specs[0].0.into()],
        ))
        .await
        .expect("inspect Agent command after failed direct Core Resolution")
        .expect("direct unknown command row exists");
    let reconciled_direct_operation_id: Uuid = reconciled_direct_command
        .try_get_by("operation_id")
        .expect("decode direct Agent command identity");
    let reconciled_direct_agent = agents
        .iter()
        .find(|agent| agent.client.resource_id == direct_specs[0].0)
        .expect("find direct partial Apply Agent");
    let reconciled_direct_status = device_agent::lookup_device_operation_status(
        &reconciled_direct_agent.client,
        reconciled_direct_operation_id,
    )
    .await
    .expect("query direct Agent after Core rollback")
    .expect("direct Agent command remains durable");
    assert_eq!(reconciled_direct_status.status, "succeeded");

    let (direct_resolution_status, direct_resolution_body) = core_process_http_post(
        &core_a.url,
        &direct_resolution_path,
        &owner.token,
        &direct_resolution_payload,
    );
    assert_eq!(
        direct_resolution_status, 200,
        "identical Direct Operations Resolution must succeed after Agent-side idempotent reconciliation: {direct_resolution_body}"
    );
    assert_eq!(direct_resolution_body["status"], "succeeded");
    let direct_resolution_counts = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT run.status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$2)::bigint AS owners, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$2)::bigint AS resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_resolved' AND metadata->>'run_id'=$3)::bigint AS audits, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND status='succeeded' AND resolution_decision='confirmed_succeeded')::bigint AS commands \
             FROM operation_runs run WHERE run.tenant_id=$1 AND run.id=$2",
            vec![owner.tenant_id.into(), direct_run_id.into(), direct_run_id.to_string().into()],
        ))
        .await
        .expect("inspect completed Direct Operations Agent Resolution")
        .expect("Direct Operations final Resolution row");
    assert_eq!(
        direct_resolution_counts
            .try_get_by::<String, _>("status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        direct_resolution_counts
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        0
    );
    assert_eq!(
        direct_resolution_counts
            .try_get_by::<i64, _>("resolutions")
            .unwrap(),
        1
    );
    assert_eq!(
        direct_resolution_counts
            .try_get_by::<i64, _>("audits")
            .unwrap(),
        1
    );
    assert_eq!(
        direct_resolution_counts
            .try_get_by::<i64, _>("commands")
            .unwrap(),
        2
    );

    // Core restart Recovery: hold the Run-step persistence table so the real
    // Adapter report cannot be committed, then kill Core A. Core B must
    // recover the expired PostgreSQL Run and fence both Resource owners.
    let recovery_specs = resource_specs[2..4].to_vec();
    let (recovery_plan_id, recovery_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &recovery_specs,
        "Real Device Agent Core restart Recovery",
        1410,
    )
    .await;
    let lock_tx = db
        .begin()
        .await
        .expect("begin real Run-step persistence gate");
    lock_tx
        .execute_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "LOCK TABLE operation_run_steps IN ACCESS EXCLUSIVE MODE",
        ))
        .await
        .expect("hold Operation Run result persistence until the Core process is killed");
    let mut in_flight = spawn_device_agent_operations_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{recovery_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":recovery_digest}),
    );
    let failed_agent = agents
        .iter_mut()
        .find(|agent| agent.client.resource_id == recovery_specs[0].0)
        .unwrap();
    wait_device_agent_marker(
        failed_agent
            .crash_marker
            .as_ref()
            .expect("Recovery scenario has one crash Agent"),
    )
    .await;
    let recovery_run_id = loop {
        if let Some(row) = db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND phase='apply' ORDER BY started_at DESC LIMIT 1",
            vec![owner.tenant_id.into(), recovery_plan_id.into()],
        )).await.expect("poll Core restart Recovery Run") {
            let run_id: Uuid = row.try_get_by("id").expect("read Recovery Run ID");
            let count: i64 = db.query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2",
                vec![owner.tenant_id.into(), run_id.into()],
            )).await.expect("poll persisted Resource command set").expect("command count row").try_get_by("count").expect("decode command count");
            if count == 2 { break run_id; }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let failed_command = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
        vec![owner.tenant_id.into(), recovery_run_id.into(), recovery_specs[0].0.into()],
    )).await.expect("read Recovery Agent operation identity").expect("Recovery Agent command row");
    let failed_operation_id: Uuid = failed_command
        .try_get_by("operation_id")
        .expect("decode Recovery Agent operation ID");
    failed_agent.restart().await;
    let failed_agent_status =
        device_agent::lookup_device_operation_status(&failed_agent.client, failed_operation_id)
            .await
            .expect("read recovered Agent Unknown status")
            .expect("recovered Agent operation exists");
    assert_eq!(failed_agent_status.status, "unknown");
    let successful_agent = agents
        .iter()
        .find(|agent| agent.client.resource_id == recovery_specs[1].0)
        .unwrap();
    let success_command = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
        vec![owner.tenant_id.into(), recovery_run_id.into(), recovery_specs[1].0.into()],
    )).await.expect("read successful Recovery Agent command identity").expect("successful Recovery Agent command row");
    let success_operation_id: Uuid = success_command
        .try_get_by("operation_id")
        .expect("decode successful Recovery Agent operation ID");
    let successful_status = device_agent::lookup_device_operation_status(
        &successful_agent.client,
        success_operation_id,
    )
    .await
    .expect("read successful Agent completion")
    .expect("successful Agent operation exists");
    assert_eq!(successful_status.status, "succeeded");
    let crash_status = core_a.process.kill_and_wait();
    assert!(
        !crash_status.success(),
        "Core A was SIGKILLed while Run result persistence was blocked"
    );
    let request_status = in_flight
        .wait()
        .expect("wait for HTTP request after Core crash");
    assert!(
        !request_status.success(),
        "the killed Core cannot return synthetic Apply success"
    );
    lock_tx
        .rollback()
        .await
        .expect("release Run-step persistence gate after Core death");
    let persisted_steps_after_crash: i64 = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM operation_run_steps WHERE tenant_id=$1 AND run_id=$2",
        vec![owner.tenant_id.into(), recovery_run_id.into()],
    )).await.expect("inspect Run steps after the killed Core transaction rolled back").expect("Run step count row").try_get_by("count").expect("decode Run step count");
    assert_eq!(
        persisted_steps_after_crash, 0,
        "Core did not persist a partial Adapter report after its process was killed"
    );
    let expired = db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE operation_runs SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND status='running'",
        vec![owner.tenant_id.into(), recovery_run_id.into()],
    )).await.expect("expire only the killed Core's Operation Run lease");
    assert_eq!(expired.rows_affected(), 1);
    let _ =
        wait_operation_run_status(&db, owner.tenant_id, recovery_plan_id, "indeterminate").await;
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        recovery_plan_id,
        recovery_run_id,
        2,
    )
    .await;
    let recovery_audits: i64 = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_recovered' AND metadata->>'run_id'=$2",
        vec![owner.tenant_id.into(), recovery_run_id.to_string().into()],
    )).await.expect("count Core restart Recovery audit").expect("Recovery audit count row").try_get_by("count").expect("decode Recovery audit count");
    assert_eq!(recovery_audits, 1, "peer Core records one Recovery event");
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;
    let peer_ready = Command::new("curl")
        .args(["--fail", "--silent"])
        .arg(format!("{}/readyz", core_b.url))
        .status()
        .expect("check peer Core readiness");
    assert!(peer_ready.success());

    // Job-origin partial failure: the real Worker performs the Operation Run,
    // one Agent becomes Unknown, and the Job/Run/owner records are reconciled.
    let job_specs = resource_specs[4..6].to_vec();
    let (job_plan_id, job_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &job_specs,
        "Real Device Agent Job-origin partial Apply",
        1420,
    )
    .await;
    let job_id = create_device_agent_job(
        &core_a.url,
        &owner,
        &job_specs.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        job_plan_id,
        &job_digest,
    )
    .await;
    let job_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let job_run_id = loop {
        let job_row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("poll Job-origin Device Agent run")
            .expect("Job exists");
        let status: String = job_row.try_get_by("status").expect("read Job status");
        if status == "indeterminate" {
            let row = db.query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT id FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at DESC LIMIT 1",
                vec![owner.tenant_id.into(), job_id.into()],
            )).await.expect("read Job-origin Operation Run").expect("Job-origin Run exists");
            break row.try_get_by("id").expect("decode Job-origin Run ID");
        }
        assert!(
            tokio::time::Instant::now() < job_deadline,
            "Job-origin partial Apply did not become Indeterminate"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_indeterminate_device_owner_set(&db, owner.tenant_id, job_plan_id, job_run_id, 1).await;
    let job_audits: i64 = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate' AND metadata->>'run_id'=$2",
        vec![owner.tenant_id.into(), job_run_id.to_string().into()],
    )).await.expect("count Job-origin Indeterminate audit").expect("Job audit count row").try_get_by("count").expect("decode Job audit count");
    assert_eq!(job_audits, 1);
    let job_events: i64 = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate' AND aggregate_id=$2",
        vec![owner.tenant_id.into(), job_id.into()],
    )).await.expect("count Job-origin Recovery Outbox event").expect("Job Outbox count row").try_get_by("count").expect("decode Job Outbox count");
    assert_eq!(job_events, 1);
    let job_failed_agent = agents
        .iter_mut()
        .find(|agent| agent.client.resource_id == job_specs[0].0)
        .unwrap();
    wait_device_agent_marker(
        job_failed_agent
            .crash_marker
            .as_ref()
            .expect("Job-origin scenario has one crash Agent"),
    )
    .await;
    job_failed_agent.restart().await;

    // Resolve the real Job-origin command rows through the authenticated
    // WorkPlan Job endpoint. The Agent command that lost its response has
    // already changed the dummy interface, so the operator confirms that
    // Resource as succeeded. Inject a failure during the multi-Resource
    // owner DELETE after Agent reconciliation; PostgreSQL must roll back the
    // Run, Job, command rows, resolution history, Audit, and Outbox together.
    let job_task_binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("read real Device Agent WorkPlan Task binding")
        .expect("real Device Agent Job has a WorkPlan Task binding");
    let job_task_id: Uuid = job_task_binding
        .try_get_by("task_id")
        .expect("decode real Device Agent WorkPlan Task ID");
    let job_resolution_path =
        format!("/api/v1/work-plan-tasks/{job_task_id}/jobs/{job_id}/resolve");
    let job_resolution_payload = json!({
        "rationale":"The isolated interface state confirms that the command completed before its Agent response was lost.",
        "evidence":{
            "source":"isolated-network-namespace-interface-inspection",
            "observed_mtu":1420
        },
        "decision":{
            "decision":"confirm_succeeded",
            "result":{"reconciled":true,"source":"operator-interface-observation"}
        }
    });
    let trigger_suffix = job_run_id.simple().to_string();
    let trigger_name = format!("test_fail_job_owner_release_{trigger_suffix}");
    let function_name = format!("test_fail_job_owner_release_fn_{trigger_suffix}");
    let release_failure_resource_id = job_specs[1].0;
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.operation_run_id = '{job_run_id}' AND OLD.resource_id = '{release_failure_resource_id}' THEN \
               RAISE EXCEPTION 'injected Job-origin multi-Resource owner release failure'; \
             END IF; RETURN OLD; END $$"
        ),
    ))
    .await
    .expect("create targeted Job-origin Resource owner release failure function");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {trigger_name} BEFORE DELETE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {function_name}()"
        ),
    ))
    .await
    .expect("install targeted Job-origin Resource owner DELETE failure trigger");
    let (failed_resolution_status, failed_resolution_body) = core_process_http_post(
        &core_a.url,
        &job_resolution_path,
        &owner.token,
        &job_resolution_payload,
    );
    assert_eq!(
        failed_resolution_status, 500,
        "injected owner release failure must fail Job-origin Resolution: {failed_resolution_body}"
    );

    // The external Agent accepted the human decision before the PostgreSQL
    // transaction failed. The retry below must be idempotent at the Agent.
    let job_failed_command = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![owner.tenant_id.into(), job_run_id.into(), job_specs[0].0.into()],
        ))
        .await
        .expect("read unresolved Job-origin Device Agent command identity")
        .expect("Job-origin Device Agent command row exists");
    let job_failed_operation_id: Uuid = job_failed_command
        .try_get_by("operation_id")
        .expect("decode Job-origin Device Agent operation ID");
    let job_agent_reconciled = device_agent::lookup_device_operation_status(
        &job_failed_agent.client,
        job_failed_operation_id,
    )
    .await
    .expect("inspect Agent after database Resolution rollback")
    .expect("reconciled Job-origin Agent operation remains queryable");
    assert_eq!(job_agent_reconciled.status, "succeeded");
    assert_indeterminate_device_owner_set(&db, owner.tenant_id, job_plan_id, job_run_id, 1).await;
    let rollback_counts = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox \
             FROM jobs job WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                job_id.into(),
                job_run_id.into(),
                job_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect Job and Run Resolution rollback")
        .expect("Job Resolution rollback count row");
    assert_eq!(
        rollback_counts
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "indeterminate"
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            rollback_counts.try_get_by::<i64, _>(column).unwrap(),
            0,
            "{column} must roll back with the complete owner set"
        );
    }
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {trigger_name} ON resource_execution_ownerships"),
    ))
    .await
    .expect("remove targeted Job-origin Resource owner failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {function_name}()"),
    ))
    .await
    .expect("remove targeted Job-origin Resource owner failure function");

    let (resolved_status, resolved_job) = core_process_http_post(
        &core_a.url,
        &job_resolution_path,
        &owner.token,
        &job_resolution_payload,
    );
    assert_eq!(
        resolved_status, 200,
        "retry must finish Job-origin Resolution after Agent-side idempotent reconciliation: {resolved_job}"
    );
    assert_eq!(resolved_job["status"], "succeeded");
    let final_resolution_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3)::bigint AS owner_count, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3",
            vec![
                owner.tenant_id.into(),
                job_id.into(),
                job_run_id.into(),
                job_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect completed Job-origin Agent Resolution")
        .expect("completed Job-origin Resolution state row");
    assert_eq!(
        final_resolution_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        final_resolution_state
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        final_resolution_state
            .try_get_by::<i64, _>("owner_count")
            .unwrap(),
        0
    );
    for column in [
        "run_resolutions",
        "job_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            final_resolution_state.try_get_by::<i64, _>(column).unwrap(),
            1,
            "{column} must be committed exactly once after Resolution retry"
        );
    }
    let completed_commands = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 ORDER BY resource_id",
            vec![owner.tenant_id.into(), job_run_id.into()],
        ))
        .await
        .expect("inspect resolved Job-origin Device Agent command rows");
    assert_eq!(completed_commands.len(), 2);
    for command in completed_commands {
        assert_eq!(
            command.try_get_by::<String, _>("status").unwrap(),
            "succeeded"
        );
    }

    // Exercise the Job-origin ConfirmFailed mapping with real Agent command
    // rows. The unknown Resource is explicitly reconciled as not applied;
    // the peer Resource already completed successfully. A failure during
    // owner DELETE must roll back Core state without undoing the Agent's
    // durable decision, and the identical Resolution must then be retryable.
    let failed_resolution_specs = resource_specs[10..12].to_vec();
    let failed_resolution_plan = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &failed_resolution_specs,
        "Real Device Agent Job ConfirmFailed Resolution",
        1422,
    )
    .await;
    let failed_resolution_job_id = create_device_agent_job(
        &core_a.url,
        &owner,
        &failed_resolution_specs
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        failed_resolution_plan.0,
        &failed_resolution_plan.1,
    )
    .await;
    let failed_resolution_agent = agents
        .iter_mut()
        .find(|agent| agent.client.resource_id == failed_resolution_specs[0].0)
        .expect("ConfirmFailed scenario has its own crash Agent");
    let failed_resolution_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let failed_resolution_run_id = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), failed_resolution_job_id.into()],
            ))
            .await
            .expect("poll Job before ConfirmFailed Resolution")
            .expect("ConfirmFailed Job exists");
        let status: String = row
            .try_get_by("status")
            .expect("decode ConfirmFailed Job status");
        if status == "indeterminate" {
            let run = db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT id FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at DESC LIMIT 1",
                    vec![owner.tenant_id.into(), failed_resolution_job_id.into()],
                ))
                .await
                .expect("read ConfirmFailed Operation Run")
                .expect("ConfirmFailed Operation Run exists");
            break run.try_get_by("id").expect("decode ConfirmFailed Run ID");
        }
        assert!(
            tokio::time::Instant::now() < failed_resolution_deadline,
            "ConfirmFailed Job did not become Indeterminate"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    wait_device_agent_marker(
        failed_resolution_agent
            .crash_marker
            .as_ref()
            .expect("ConfirmFailed scenario has a crash marker"),
    )
    .await;
    failed_resolution_agent.restart().await;
    let not_applied_interface = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", &failed_resolution_specs[0].1])
        .output()
        .expect("inspect the pre-dispatch-crash dummy interface");
    assert!(
        not_applied_interface.status.success(),
        "inspect the Resource whose Agent stopped before invoking ip"
    );
    let not_applied_state: Value = serde_json::from_slice(&not_applied_interface.stdout)
        .expect("decode pre-dispatch-crash interface state");
    assert_eq!(
        not_applied_state[0]["mtu"], 1500,
        "the unknown command must not have changed the Resource interface"
    );
    let succeeded_interface = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", &failed_resolution_specs[1].1])
        .output()
        .expect("inspect the peer interface after successful Apply");
    assert!(
        succeeded_interface.status.success(),
        "inspect the peer Resource interface"
    );
    let succeeded_state: Value = serde_json::from_slice(&succeeded_interface.stdout)
        .expect("decode peer interface state after successful Apply");
    assert_eq!(
        succeeded_state[0]["mtu"], 1422,
        "the peer Agent should have completed its Apply command"
    );
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        failed_resolution_plan.0,
        failed_resolution_run_id,
        1,
    )
    .await;
    let failed_resolution_binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), failed_resolution_job_id.into()],
        ))
        .await
        .expect("read ConfirmFailed WorkPlan Task binding")
        .expect("ConfirmFailed Job Task binding exists");
    let failed_resolution_task_id: Uuid = failed_resolution_binding
        .try_get_by("task_id")
        .expect("decode ConfirmFailed Task ID");
    let failed_resolution_path = format!(
        "/api/v1/work-plan-tasks/{failed_resolution_task_id}/jobs/{failed_resolution_job_id}/resolve"
    );
    let failed_resolution_payload = json!({
        "rationale":"The failed partial Apply is confirmed; the unresolved Resource change was not applied.",
        "evidence":{
            "source":"isolated-network-namespace-interface-inspection",
            "observed_interfaces":[
                {"resource_id":failed_resolution_specs[0].0,"interface":failed_resolution_specs[0].1,"mtu":1500},
                {"resource_id":failed_resolution_specs[1].0,"interface":failed_resolution_specs[1].1,"mtu":1422}
            ],
            "device_operation_resolutions":[{
                "resource_id":failed_resolution_specs[0].0,
                "decision":"confirmed_not_applied"
            }]
        },
        "decision":{
            "decision":"confirm_failed",
            "code":"operator_confirmed_failure",
            "message":"Operator reconciliation confirmed the partial Apply failed."
        }
    });
    let failed_release_suffix = failed_resolution_run_id.simple().to_string();
    let failed_release_trigger =
        format!("test_fail_job_confirm_failed_release_{failed_release_suffix}");
    let failed_release_function =
        format!("test_fail_job_confirm_failed_release_fn_{failed_release_suffix}");
    let failed_release_resource_id = failed_resolution_specs[1].0;
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {failed_release_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.operation_run_id = '{failed_resolution_run_id}' AND OLD.resource_id = '{failed_release_resource_id}' THEN \
               RAISE EXCEPTION 'injected Job ConfirmFailed owner release failure'; \
             END IF; RETURN OLD; END $$"
        ),
    ))
    .await
    .expect("create ConfirmFailed Resource owner release failure function");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {failed_release_trigger} BEFORE DELETE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {failed_release_function}()"
        ),
    ))
    .await
    .expect("install ConfirmFailed Resource owner release failure trigger");
    let (failed_release_status, failed_release_body) = core_process_http_post(
        &core_a.url,
        &failed_resolution_path,
        &owner.token,
        &failed_resolution_payload,
    );
    assert_eq!(
        failed_release_status, 500,
        "injected ConfirmFailed owner release failure must roll back Resolution: {failed_release_body}"
    );
    let failed_agent_command = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![
                owner.tenant_id.into(),
                failed_resolution_run_id.into(),
                failed_resolution_specs[0].0.into(),
            ],
        ))
        .await
        .expect("read ConfirmFailed Agent command after Core rollback")
        .expect("ConfirmFailed Agent command exists");
    let failed_agent_operation_id: Uuid = failed_agent_command
        .try_get_by("operation_id")
        .expect("decode ConfirmFailed Agent operation ID");
    let failed_agent_status = device_agent::lookup_device_operation_status(
        &failed_resolution_agent.client,
        failed_agent_operation_id,
    )
    .await
    .expect("inspect Agent-side ConfirmFailed reconciliation")
    .expect("ConfirmFailed Agent operation remains queryable");
    assert_eq!(failed_agent_status.status, "failed");
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        failed_resolution_plan.0,
        failed_resolution_run_id,
        1,
    )
    .await;
    let failed_resolution_rollback = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox \
             FROM jobs job WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                failed_resolution_job_id.into(),
                failed_resolution_run_id.into(),
                failed_resolution_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect ConfirmFailed Job / Run rollback")
        .expect("ConfirmFailed rollback state row");
    assert_eq!(
        failed_resolution_rollback
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "indeterminate"
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            failed_resolution_rollback
                .try_get_by::<i64, _>(column)
                .unwrap(),
            0,
            "{column} must roll back after ConfirmFailed owner release failure"
        );
    }
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {failed_release_trigger} ON resource_execution_ownerships"),
    ))
    .await
    .expect("remove ConfirmFailed owner release failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {failed_release_function}()"),
    ))
    .await
    .expect("remove ConfirmFailed owner release failure function");
    let (failed_retry_status, failed_retry_body) = core_process_http_post(
        &core_a.url,
        &failed_resolution_path,
        &owner.token,
        &failed_resolution_payload,
    );
    assert_eq!(
        failed_retry_status, 200,
        "idempotent Agent ConfirmFailed retry must complete Job Resolution: {failed_retry_body}"
    );
    assert_eq!(failed_retry_body["status"], "failed");
    let failed_resolution_final = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3)::bigint AS owner_count, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3",
            vec![
                owner.tenant_id.into(),
                failed_resolution_job_id.into(),
                failed_resolution_run_id.into(),
                failed_resolution_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect completed ConfirmFailed Job Resolution")
        .expect("ConfirmFailed final Resolution state row");
    assert_eq!(
        failed_resolution_final
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        failed_resolution_final
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        failed_resolution_final
            .try_get_by::<i64, _>("owner_count")
            .unwrap(),
        0
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            failed_resolution_final
                .try_get_by::<i64, _>(column)
                .unwrap(),
            1,
            "{column} commits once after ConfirmFailed retry"
        );
    }
    let failed_command_counts = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*) FILTER (WHERE status='failed')::bigint AS failed, \
                    count(*) FILTER (WHERE status='succeeded')::bigint AS succeeded \
             FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2",
            vec![owner.tenant_id.into(), failed_resolution_run_id.into()],
        ))
        .await
        .expect("inspect final ConfirmFailed command rows")
        .expect("ConfirmFailed command count row");
    assert_eq!(
        failed_command_counts
            .try_get_by::<i64, _>("failed")
            .unwrap(),
        1
    );
    assert_eq!(
        failed_command_counts
            .try_get_by::<i64, _>("succeeded")
            .unwrap(),
        1
    );

    // Exercise Job-origin ConfirmNotApplied with two real Agent commands
    // that both stop after durable acceptance and before invoking ip. Human
    // reconciliation must mark both commands not applied and return the
    // complete Operation owner set to the Job. A failure on the second owner
    // UPDATE must roll the PostgreSQL transaction back while both Agent-side
    // decisions remain durable and safely retryable.
    let not_applied_specs = resource_specs[12..14].to_vec();
    let not_applied_plan = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &not_applied_specs,
        "Real Device Agent Job ConfirmNotApplied Resolution",
        1424,
    )
    .await;
    let not_applied_job_id = create_device_agent_job(
        &core_a.url,
        &owner,
        &not_applied_specs
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        not_applied_plan.0,
        &not_applied_plan.1,
    )
    .await;
    let not_applied_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let not_applied_run_id = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), not_applied_job_id.into()],
            ))
            .await
            .expect("poll Job before ConfirmNotApplied Resolution")
            .expect("ConfirmNotApplied Job exists");
        let status: String = row
            .try_get_by("status")
            .expect("decode ConfirmNotApplied Job status");
        if status == "indeterminate" {
            let run = db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT id FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at DESC LIMIT 1",
                    vec![owner.tenant_id.into(), not_applied_job_id.into()],
                ))
                .await
                .expect("read ConfirmNotApplied Operation Run")
                .expect("ConfirmNotApplied Operation Run exists");
            break run
                .try_get_by("id")
                .expect("decode ConfirmNotApplied Run ID");
        }
        assert!(
            tokio::time::Instant::now() < not_applied_deadline,
            "ConfirmNotApplied Job did not become Indeterminate"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        not_applied_plan.0,
        not_applied_run_id,
        2,
    )
    .await;

    // Both commands must have reached the Agent's durable running boundary,
    // then become Unknown on restart. Inspect the actual interfaces too, so
    // the human not-applied evidence is grounded in the isolated namespace.
    for (resource_id, interface) in &not_applied_specs {
        let agent = agents
            .iter_mut()
            .find(|agent| agent.client.resource_id == *resource_id)
            .expect("ConfirmNotApplied Resource has its dedicated Agent");
        wait_device_agent_marker(
            agent
                .crash_marker
                .as_ref()
                .expect("ConfirmNotApplied Agent stops before invoking ip"),
        )
        .await;
        agent.restart().await;
        let command = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
                vec![owner.tenant_id.into(), not_applied_run_id.into(), (*resource_id).into()],
            ))
            .await
            .expect("read ConfirmNotApplied Agent command identity")
            .expect("ConfirmNotApplied Agent command row exists");
        let operation_id: Uuid = command
            .try_get_by("operation_id")
            .expect("decode ConfirmNotApplied Agent operation ID");
        let agent_status =
            device_agent::lookup_device_operation_status(&agent.client, operation_id)
                .await
                .expect("read restarted ConfirmNotApplied Agent status")
                .expect("ConfirmNotApplied Agent operation remains queryable");
        assert_eq!(agent_status.status, "unknown");

        let interface_state = Command::new("/usr/sbin/ip")
            .args(["-j", "link", "show", "dev", interface])
            .output()
            .expect("inspect ConfirmNotApplied dummy interface");
        assert!(
            interface_state.status.success(),
            "inspect ConfirmNotApplied interface {interface}"
        );
        let interface_state: Value = serde_json::from_slice(&interface_state.stdout)
            .expect("decode ConfirmNotApplied interface state");
        assert_eq!(
            interface_state[0]["mtu"], 1500,
            "ConfirmNotApplied interface {interface} remains unchanged"
        );
    }

    let not_applied_binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), not_applied_job_id.into()],
        ))
        .await
        .expect("read ConfirmNotApplied WorkPlan Task binding")
        .expect("ConfirmNotApplied Job Task binding exists");
    let not_applied_task_id: Uuid = not_applied_binding
        .try_get_by("task_id")
        .expect("decode ConfirmNotApplied Task ID");
    let not_applied_path =
        format!("/api/v1/work-plan-tasks/{not_applied_task_id}/jobs/{not_applied_job_id}/resolve");
    let not_applied_payload = json!({
        "rationale":"Both isolated interfaces remain at their original MTU, and both Agents confirm that neither command crossed the iproute2 dispatch boundary.",
        "evidence":{
            "source":"isolated-network-namespace-interface-inspection",
            "observed_interfaces":not_applied_specs.iter().map(|(resource_id, interface)| json!({
                "resource_id":resource_id,
                "interface":interface,
                "mtu":1500
            })).collect::<Vec<_>>()
        },
        "decision":{"decision":"confirm_not_applied"}
    });
    let not_applied_suffix = not_applied_run_id.simple().to_string();
    let not_applied_trigger =
        format!("test_fail_job_confirm_not_applied_return_{not_applied_suffix}");
    let not_applied_function =
        format!("test_fail_job_confirm_not_applied_return_fn_{not_applied_suffix}");
    let not_applied_failure_resource_id = not_applied_specs[1].0;
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {not_applied_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF OLD.operation_run_id = '{not_applied_run_id}' AND OLD.resource_id = '{not_applied_failure_resource_id}' \
                AND OLD.owner_kind = 'operation' AND NEW.owner_kind = 'job' THEN \
               RAISE EXCEPTION 'injected Job ConfirmNotApplied owner return failure'; \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create ConfirmNotApplied Resource owner return failure function");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {not_applied_trigger} BEFORE UPDATE ON resource_execution_ownerships FOR EACH ROW EXECUTE FUNCTION {not_applied_function}()"
        ),
    ))
    .await
    .expect("install ConfirmNotApplied Resource owner return failure trigger");
    let (not_applied_failure_status, not_applied_failure_body) = core_process_http_post(
        &core_a.url,
        &not_applied_path,
        &owner.token,
        &not_applied_payload,
    );
    assert_eq!(
        not_applied_failure_status, 500,
        "injected owner return failure must fail Job-origin ConfirmNotApplied: {not_applied_failure_body}"
    );

    // Each Agent has already committed its not-applied decision. The Core
    // transaction must nevertheless preserve the full Indeterminate owner
    // set, Job / Run status, command rows, and empty Resolution / Audit /
    // Outbox history when one owner transition fails.
    let returned_agents = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT resource_id,operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 ORDER BY resource_id",
            vec![owner.tenant_id.into(), not_applied_run_id.into()],
        ))
        .await
        .expect("read ConfirmNotApplied Agent command identities after rollback");
    assert_eq!(returned_agents.len(), 2);
    for row in returned_agents {
        let resource_id: Uuid = row
            .try_get_by("resource_id")
            .expect("decode ConfirmNotApplied Resource ID");
        let operation_id: Uuid = row
            .try_get_by("operation_id")
            .expect("decode ConfirmNotApplied operation ID");
        let agent = agents
            .iter()
            .find(|agent| agent.client.resource_id == resource_id)
            .expect("ConfirmNotApplied command Agent exists");
        let agent_status =
            device_agent::lookup_device_operation_status(&agent.client, operation_id)
                .await
                .expect("inspect durable Agent ConfirmNotApplied decision")
                .expect("resolved Agent command remains queryable");
        assert_eq!(agent_status.status, "failed");
    }
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        not_applied_plan.0,
        not_applied_run_id,
        2,
    )
    .await;
    let not_applied_rollback = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3 AND owner_kind='operation' AND state='indeterminate')::bigint AS operation_owners, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3 AND owner_kind='job')::bigint AS job_owners, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$3 AND status='indeterminate')::bigint AS indeterminate_commands \
             FROM jobs job WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                not_applied_job_id.into(),
                not_applied_run_id.into(),
                not_applied_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect ConfirmNotApplied transaction rollback")
        .expect("ConfirmNotApplied rollback state row");
    assert_eq!(
        not_applied_rollback
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        not_applied_rollback
            .try_get_by::<i64, _>("operation_owners")
            .unwrap(),
        2
    );
    assert_eq!(
        not_applied_rollback
            .try_get_by::<i64, _>("job_owners")
            .unwrap(),
        0
    );
    assert_eq!(
        not_applied_rollback
            .try_get_by::<i64, _>("indeterminate_commands")
            .unwrap(),
        2
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            not_applied_rollback.try_get_by::<i64, _>(column).unwrap(),
            0,
            "{column} rolls back after partial owner return failure"
        );
    }

    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {not_applied_trigger} ON resource_execution_ownerships"),
    ))
    .await
    .expect("remove ConfirmNotApplied Resource owner return failure trigger");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {not_applied_function}()"),
    ))
    .await
    .expect("remove ConfirmNotApplied Resource owner return failure function");

    let (not_applied_retry_status, not_applied_retry_body) = core_process_http_post(
        &core_a.url,
        &not_applied_path,
        &owner.token,
        &not_applied_payload,
    );
    assert_eq!(
        not_applied_retry_status, 200,
        "idempotent Agent ConfirmNotApplied retry must return the complete owner set to the Job: {not_applied_retry_body}"
    );
    assert_eq!(not_applied_retry_body["status"], "retry_waiting");
    let not_applied_final = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2 AND owner_kind='job' AND state='active' AND lease_expires_at='infinity'::timestamptz)::bigint AS active_job_owners, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3)::bigint AS operation_owners, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2 AND decision='confirmed_not_applied')::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3 AND decision='confirmed_not_applied')::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox, \
                    (SELECT count(*) FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$3 AND status='failed' AND resolution_decision='confirmed_not_applied')::bigint AS resolved_commands \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3",
            vec![
                owner.tenant_id.into(),
                not_applied_job_id.into(),
                not_applied_run_id.into(),
                not_applied_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect completed ConfirmNotApplied Job Resolution")
        .expect("ConfirmNotApplied final Resolution state row");
    assert_eq!(
        not_applied_final
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "retry_waiting"
    );
    assert_eq!(
        not_applied_final
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        not_applied_final
            .try_get_by::<i64, _>("active_job_owners")
            .unwrap(),
        2
    );
    assert_eq!(
        not_applied_final
            .try_get_by::<i64, _>("operation_owners")
            .unwrap(),
        0
    );
    assert_eq!(
        not_applied_final
            .try_get_by::<i64, _>("resolved_commands")
            .unwrap(),
        2
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            not_applied_final.try_get_by::<i64, _>(column).unwrap(),
            1,
            "{column} commits once after ConfirmNotApplied retry"
        );
    }

    // Successful Apply, real Verify, then fenced Rollback through both real
    // Agent endpoints. The saved pre-change snapshots restore MTU to 1500.
    let rollback_specs = resource_specs[6..8].to_vec();
    let (rollback_plan_id, rollback_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &rollback_specs,
        "Real Device Agent Apply Verify Rollback",
        1430,
    )
    .await;
    let (apply_status, applied) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{rollback_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":rollback_digest}),
    );
    assert_eq!(
        apply_status, 200,
        "real Device Agent Apply succeeds on both Resources: {applied}"
    );
    assert_eq!(applied["run"]["status"], "succeeded");
    let (verify_status, verified) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{rollback_plan_id}/verify"),
        &owner.token,
        &json!({"plan_digest":rollback_digest}),
    );
    assert_eq!(
        verify_status, 200,
        "real Device Agent Verify succeeds: {verified}"
    );
    assert_eq!(verified["run"]["status"], "succeeded");
    let (rollback_status, rolled_back) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{rollback_plan_id}/rollback"),
        &owner.token,
        &json!({"plan_digest":rollback_digest}),
    );
    assert_eq!(
        rollback_status, 200,
        "real fenced Device Agent Rollback succeeds: {rolled_back}"
    );
    assert_eq!(rolled_back["run"]["phase"], "rollback");
    assert_eq!(rolled_back["run"]["status"], "succeeded");
    for (_, interface) in &rollback_specs {
        let output = Command::new("/usr/sbin/ip")
            .args(["-j", "link", "show", "dev", interface])
            .output()
            .expect("read isolated link state after Rollback");
        assert!(
            output.status.success(),
            "read restored interface {interface}"
        );
        let state: Value =
            serde_json::from_slice(&output.stdout).expect("decode restored link state");
        assert_eq!(
            state[0]["mtu"], 1500,
            "Rollback restores the original MTU for {interface}"
        );
    }
    let rollback_run_id: Uuid = rolled_back["run"]["id"]
        .as_str()
        .expect("Rollback Run ID")
        .parse()
        .expect("Rollback Run ID is a UUID");
    let rollback_commands: i64 = db.query_one_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND phase='rollback' AND status='succeeded' AND compensates_operation_id IS NOT NULL",
        vec![owner.tenant_id.into(), rollback_run_id.into()],
    )).await.expect("inspect successful compensating Agent commands").expect("Rollback command count row").try_get_by("count").expect("decode Rollback command count");
    assert_eq!(
        rollback_commands, 2,
        "each Resource has a successful Rollback command linked to its Apply operation"
    );

    // Stop Core A after the real Agents have accepted human reconciliation,
    // while the Job-origin Resolution transaction is blocked inserting its
    // Outbox event. The entire PostgreSQL transaction must roll back. Core B
    // then retries the same decision; the Agent-side resolution is idempotent.
    let resolution_crash_specs = resource_specs[8..10].to_vec();
    let resolution_crash_agent_index = agents
        .iter()
        .position(|agent| agent.client.resource_id == resolution_crash_specs[0].0)
        .expect("Resolution Core-stop scenario has its own crash Agent");
    let next_crash_marker = agents[resolution_crash_agent_index]
        .crash_marker
        .clone()
        .expect("Job-origin Resolution crash scenario uses the crash Agent");
    let (resolution_crash_plan_id, resolution_crash_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &resolution_crash_specs,
        "Real Device Agent Job Resolution Core-stop boundary",
        1421,
    )
    .await;
    let resolution_crash_job_id = create_device_agent_job(
        &core_a.url,
        &owner,
        &resolution_crash_specs
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        resolution_crash_plan_id,
        &resolution_crash_digest,
    )
    .await;
    let resolution_crash_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let resolution_crash_run_id = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), resolution_crash_job_id.into()],
            ))
            .await
            .expect("poll Job before Resolution Core-stop scenario")
            .expect("Resolution Core-stop Job exists");
        let status: String = row
            .try_get_by("status")
            .expect("decode Resolution Core-stop Job status");
        if status == "indeterminate" {
            let run = db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT id FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at DESC LIMIT 1",
                    vec![owner.tenant_id.into(), resolution_crash_job_id.into()],
                ))
                .await
                .expect("read Resolution Core-stop Operation Run")
                .expect("Resolution Core-stop Run exists");
            break run
                .try_get_by("id")
                .expect("decode Resolution Core-stop Run ID");
        }
        assert!(
            tokio::time::Instant::now() < resolution_crash_deadline,
            "Job did not become Indeterminate before Resolution Core-stop scenario"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    wait_device_agent_marker(&next_crash_marker).await;
    agents[resolution_crash_agent_index].restart().await;
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        resolution_crash_plan_id,
        resolution_crash_run_id,
        1,
    )
    .await;
    let resolution_crash_binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), resolution_crash_job_id.into()],
        ))
        .await
        .expect("read Resolution Core-stop WorkPlan Task binding")
        .expect("Resolution Core-stop Job Task binding exists");
    let resolution_crash_task_id: Uuid = resolution_crash_binding
        .try_get_by("task_id")
        .expect("decode Resolution Core-stop Task ID");
    let resolution_crash_path = format!(
        "/api/v1/work-plan-tasks/{resolution_crash_task_id}/jobs/{resolution_crash_job_id}/resolve"
    );
    let resolution_crash_payload = json!({
        "rationale":"The isolated interface state confirms that the command completed before its Agent response was lost.",
        "evidence":{
            "source":"isolated-network-namespace-interface-inspection",
            "observed_mtu":1421
        },
        "decision":{
            "decision":"confirm_succeeded",
            "result":{"reconciled":true,"source":"operator-interface-observation"}
        }
    });
    let outbox_trigger_suffix = resolution_crash_job_id.simple().to_string();
    let outbox_trigger = format!("test_pause_job_resolution_outbox_{outbox_trigger_suffix}");
    let outbox_function = format!("test_pause_job_resolution_outbox_fn_{outbox_trigger_suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {outbox_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.event_type = 'job.operations_indeterminate_resolved' AND NEW.aggregate_id = '{resolution_crash_job_id}' THEN \
               PERFORM pg_sleep(5); \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Job-origin Resolution Outbox commit gate");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {outbox_trigger} BEFORE INSERT ON event_outbox FOR EACH ROW EXECUTE FUNCTION {outbox_function}()"
        ),
    ))
    .await
    .expect("install Job-origin Resolution Outbox commit gate");
    let mut resolution_request = spawn_device_agent_operations_post(
        &core_a.url,
        &resolution_crash_path,
        &owner.token,
        &resolution_crash_payload,
    );
    let outbox_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query LIKE 'INSERT INTO event_outbox%') AS waiting",
            ))
            .await
            .expect("inspect Job-origin Resolution Outbox gate")
            .expect("Outbox gate activity row");
        let waiting: bool = waiting
            .try_get_by("waiting")
            .expect("decode Outbox gate activity");
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < outbox_wait_deadline,
            "Core did not reach the Job-origin Resolution Outbox commit gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let resolution_crash_status = core_a.process.kill_and_wait();
    assert!(
        !resolution_crash_status.success(),
        "Core A must be stopped while the Resolution transaction is inside its Outbox insert"
    );
    let request_status = resolution_request
        .wait()
        .expect("wait for HTTP Resolution request after Core stop");
    assert!(
        !request_status.success(),
        "the stopped Core cannot return a committed Job Resolution"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {outbox_trigger} ON event_outbox"),
    ))
    .await
    .expect("remove Job-origin Resolution Outbox commit gate");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {outbox_function}()"),
    ))
    .await
    .expect("remove Job-origin Resolution Outbox commit gate function");

    // The Agent has committed the same decision, while every Core-side row
    // remains Indeterminate because the transaction was interrupted.
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        resolution_crash_plan_id,
        resolution_crash_run_id,
        1,
    )
    .await;
    let agent_resolution_status = device_agent::lookup_device_operation_status(
        &agents[resolution_crash_agent_index].client,
        db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![owner.tenant_id.into(), resolution_crash_run_id.into(), resolution_crash_specs[0].0.into()],
        ))
        .await
        .expect("read Agent command after interrupted Resolution")
        .expect("interrupted Resolution command row")
        .try_get_by("operation_id")
        .expect("decode interrupted Resolution operation ID"),
    )
    .await
    .expect("read Agent state after interrupted Core Resolution")
    .expect("Agent command remains queryable after Core stop");
    assert_eq!(agent_resolution_status.status, "succeeded");
    let (retry_status, retry_body) = core_process_http_post(
        &core_b.url,
        &resolution_crash_path,
        &owner.token,
        &resolution_crash_payload,
    );
    assert_eq!(
        retry_status, 200,
        "peer Core must retry the same Agent reconciliation and commit Job Resolution: {retry_body}"
    );
    assert_eq!(retry_body["status"], "succeeded");
    let committed_crash_resolution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3)::bigint AS owner_count, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3",
            vec![
                owner.tenant_id.into(),
                resolution_crash_job_id.into(),
                resolution_crash_run_id.into(),
                resolution_crash_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect peer-Core Job-origin Resolution retry")
        .expect("peer-Core Resolution state row");
    assert_eq!(
        committed_crash_resolution
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        committed_crash_resolution
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        committed_crash_resolution
            .try_get_by::<i64, _>("owner_count")
            .unwrap(),
        0
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            committed_crash_resolution
                .try_get_by::<i64, _>(column)
                .unwrap(),
            1,
            "{column} commits once after peer-Core retry"
        );
    }
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;

    // Stop Core A at the Audit INSERT boundary as a second Resolution
    // transaction checkpoint (the preceding scenario stops at Outbox).
    // Reuse the same terminally resolved Resource / Agent pair with a new
    // Operation and Job so the Agent's durable decision must be replayed
    // idempotently after Core B takes over.
    let audit_crash_specs = resolution_crash_specs.clone();
    let audit_crash_marker = next_crash_marker.clone();
    fs::remove_file(&audit_crash_marker)
        .expect("clear the prior Agent crash marker before the Audit crash scenario");
    let (audit_crash_plan_id, audit_crash_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &audit_crash_specs,
        "Real Device Agent Job Resolution Audit Core-stop boundary",
        1419,
    )
    .await;
    let audit_crash_job_id = create_device_agent_job(
        &core_a.url,
        &owner,
        &audit_crash_specs
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        audit_crash_plan_id,
        &audit_crash_digest,
    )
    .await;
    let audit_crash_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let audit_crash_run_id = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM jobs WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), audit_crash_job_id.into()],
            ))
            .await
            .expect("poll Job before Resolution Audit Core-stop scenario")
            .expect("Resolution Audit Core-stop Job exists");
        let status: String = row
            .try_get_by("status")
            .expect("decode Resolution Audit Core-stop Job status");
        if status == "indeterminate" {
            let run = db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT id FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at DESC LIMIT 1",
                    vec![owner.tenant_id.into(), audit_crash_job_id.into()],
                ))
                .await
                .expect("read Resolution Audit Core-stop Operation Run")
                .expect("Resolution Audit Core-stop Run exists");
            break run
                .try_get_by("id")
                .expect("decode Resolution Audit Core-stop Run ID");
        }
        assert!(
            tokio::time::Instant::now() < audit_crash_deadline,
            "Job did not become Indeterminate before Resolution Audit Core-stop scenario"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    wait_device_agent_marker(&audit_crash_marker).await;
    agents[resolution_crash_agent_index].restart().await;
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        audit_crash_plan_id,
        audit_crash_run_id,
        1,
    )
    .await;
    let audit_crash_binding = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_id FROM work_plan_task_jobs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), audit_crash_job_id.into()],
        ))
        .await
        .expect("read Resolution Audit Core-stop WorkPlan Task binding")
        .expect("Resolution Audit Core-stop Job Task binding exists");
    let audit_crash_task_id: Uuid = audit_crash_binding
        .try_get_by("task_id")
        .expect("decode Resolution Audit Core-stop Task ID");
    let audit_crash_path =
        format!("/api/v1/work-plan-tasks/{audit_crash_task_id}/jobs/{audit_crash_job_id}/resolve");
    let audit_crash_payload = json!({
        "rationale":"The isolated interface state confirms that the command completed before its Agent response was lost.",
        "evidence":{
            "source":"isolated-network-namespace-interface-inspection",
            "observed_mtu":1419
        },
        "decision":{
            "decision":"confirm_succeeded",
            "result":{"reconciled":true,"source":"operator-interface-observation"}
        }
    });
    let audit_trigger_suffix = audit_crash_job_id.simple().to_string();
    let audit_trigger = format!("test_pause_job_resolution_audit_{audit_trigger_suffix}");
    let audit_function = format!("test_pause_job_resolution_audit_fn_{audit_trigger_suffix}");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE FUNCTION {audit_function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.event_type = 'operations.job_run_indeterminate_resolved' AND NEW.metadata->>'run_id' = '{audit_crash_run_id}' THEN \
               PERFORM pg_sleep(5); \
             END IF; RETURN NEW; END $$"
        ),
    ))
    .await
    .expect("create Job-origin Resolution Audit commit gate");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!(
            "CREATE TRIGGER {audit_trigger} BEFORE INSERT ON audit_events FOR EACH ROW EXECUTE FUNCTION {audit_function}()"
        ),
    ))
    .await
    .expect("install Job-origin Resolution Audit commit gate");
    let mut audit_resolution_request = spawn_device_agent_operations_post(
        &core_a.url,
        &audit_crash_path,
        &owner.token,
        &audit_crash_payload,
    );
    let audit_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        let waiting = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='PgSleep' AND query ILIKE '%INSERT INTO%audit_events%') AS waiting",
            ))
            .await
            .expect("inspect Job-origin Resolution Audit gate")
            .expect("Audit gate activity row");
        let waiting: bool = waiting
            .try_get_by("waiting")
            .expect("decode Audit gate activity");
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < audit_wait_deadline,
            "Core did not reach the Job-origin Resolution Audit commit gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let audit_crash_status = core_a.process.kill_and_wait();
    assert!(
        !audit_crash_status.success(),
        "Core A must be stopped while the Resolution transaction is inside its Audit insert"
    );
    let audit_request_status = audit_resolution_request
        .wait()
        .expect("wait for HTTP Resolution request after Audit-boundary Core stop");
    assert!(
        !audit_request_status.success(),
        "the stopped Core cannot return a committed Audit-boundary Resolution"
    );
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP TRIGGER {audit_trigger} ON audit_events"),
    ))
    .await
    .expect("remove Job-origin Resolution Audit commit gate");
    db.execute_raw(Statement::from_string(
        DatabaseBackend::Postgres,
        format!("DROP FUNCTION {audit_function}()"),
    ))
    .await
    .expect("remove Job-origin Resolution Audit commit gate function");
    assert_indeterminate_device_owner_set(
        &db,
        owner.tenant_id,
        audit_crash_plan_id,
        audit_crash_run_id,
        1,
    )
    .await;
    let audit_agent_resolution_status = device_agent::lookup_device_operation_status(
        &agents[resolution_crash_agent_index].client,
        db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND resource_id=$3",
            vec![owner.tenant_id.into(), audit_crash_run_id.into(), audit_crash_specs[0].0.into()],
        ))
        .await
        .expect("read Agent command after interrupted Audit-boundary Resolution")
        .expect("interrupted Audit-boundary Resolution command row")
        .try_get_by("operation_id")
        .expect("decode interrupted Audit-boundary Resolution operation ID"),
    )
    .await
    .expect("read Agent state after Audit-boundary Core stop")
    .expect("Agent command remains queryable after Audit-boundary Core stop");
    assert_eq!(audit_agent_resolution_status.status, "succeeded");
    let (audit_retry_status, audit_retry_body) = core_process_http_post(
        &core_b.url,
        &audit_crash_path,
        &owner.token,
        &audit_crash_payload,
    );
    assert_eq!(
        audit_retry_status, 200,
        "peer Core must retry the Audit-boundary Agent reconciliation and commit Job Resolution: {audit_retry_body}"
    );
    assert_eq!(audit_retry_body["status"], "succeeded");
    let committed_audit_resolution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status, \
                    (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND operation_run_id=$3)::bigint AS owner_count, \
                    (SELECT count(*) FROM job_resolutions WHERE tenant_id=$1 AND job_id=$2)::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions WHERE tenant_id=$1 AND run_id=$3)::bigint AS run_resolutions, \
                    (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_run_indeterminate_resolved' AND metadata->>'run_id'=$4)::bigint AS resolution_audits, \
                    (SELECT count(*) FROM event_outbox WHERE tenant_id=$1 AND event_type='job.operations_indeterminate_resolved' AND aggregate_id=$2)::bigint AS resolution_outbox \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id \
             WHERE job.tenant_id=$1 AND job.id=$2 AND run.id=$3",
            vec![
                owner.tenant_id.into(),
                audit_crash_job_id.into(),
                audit_crash_run_id.into(),
                audit_crash_run_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect peer-Core Job-origin Audit-boundary Resolution retry")
        .expect("peer-Core Audit-boundary Resolution state row");
    assert_eq!(
        committed_audit_resolution
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        committed_audit_resolution
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "succeeded"
    );
    assert_eq!(
        committed_audit_resolution
            .try_get_by::<i64, _>("owner_count")
            .unwrap(),
        0
    );
    for column in [
        "job_resolutions",
        "run_resolutions",
        "resolution_audits",
        "resolution_outbox",
    ] {
        assert_eq!(
            committed_audit_resolution
                .try_get_by::<i64, _>(column)
                .unwrap(),
            1,
            "{column} commits once after peer-Core Audit-boundary retry"
        );
    }
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        true,
    );
    core_a.wait_ready().await;

    // Exercise the earlier Resolution-row boundary with ConfirmFailed. The
    // unknown Agent command is confirmed not applied; the peer command has
    // succeeded. Core B must repeat the same per-Resource reconciliation.
    run_job_resolution_core_stop_case(
        &db,
        &database_url,
        &owner,
        &approver,
        &mut core_a,
        &core_b.url,
        &resource_specs[10..12],
        &mut agents,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        "Job ConfirmFailed Core-stop at Resolution row INSERT",
        1425,
        JobResolutionCrashPoint::OperationResolutionInsert,
        JobResolutionCrashDecision::ConfirmFailed,
    )
    .await;

    // Exercise the Operation-to-Job owner transition with ConfirmNotApplied.
    // Both fresh Agents stop before invoking iproute2, so Core B can safely
    // return the complete owner set to the retryable Job after Core A dies.
    run_job_resolution_core_stop_case(
        &db,
        &database_url,
        &owner,
        &approver,
        &mut core_a,
        &core_b.url,
        &resource_specs[14..16],
        &mut agents,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        "Job ConfirmNotApplied Core-stop at owner return UPDATE",
        1445,
        JobResolutionCrashPoint::OwnerReturnUpdate,
        JobResolutionCrashDecision::ConfirmNotApplied,
    )
    .await;

    // ConfirmNotApplied returns the Job to retry_waiting. Stop the Core that
    // has the test-only mutating Job handler and restart it with the normal
    // handler registry before running Direct Operations scenarios. Otherwise
    // an automatic Job retry can mutate another dummy interface while a
    // Direct Operations Preview is checking the namespace snapshot.
    core_a.process.kill_and_wait();
    core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &all_resource_ids,
        &config_directory,
        port_a,
        &root,
        false,
    );
    core_a.wait_ready().await;

    // Direct Operations must reconcile each of the same three human
    // decisions against real Agent ledgers. ConfirmSucceeded is covered
    // above; these two cases exercise ConfirmFailed and ConfirmNotApplied
    // with a later Resource-owner DELETE failure and an identical retry.
    run_direct_agent_resolution_rollback_retry(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &resource_specs[10..12],
        &mut agents,
        "Direct Operations real-Agent ConfirmFailed Resolution",
        1426,
        "confirmed_failed",
    )
    .await;
    run_direct_agent_resolution_rollback_retry(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &resource_specs[10..12],
        &mut agents,
        "Direct Operations real-Agent ConfirmNotApplied Resolution",
        1446,
        "confirmed_not_applied",
    )
    .await;

    // Explicit Device Agent enrollment replacement is permitted only after
    // the previous enrollment has no unresolved command. Preserve its old
    // ledger, rotate identity / epoch / key, provision a new ledger, update
    // the protected Core config, and prove the next real Apply uses the new
    // enrollment and the Resource's continuing PostgreSQL generation.
    let replacement_index = 7;
    let replacement_resource_id = resource_specs[replacement_index].0;
    let old_config = agents[replacement_index].config.clone();
    agents[replacement_index].process.kill_and_wait();

    let mut stale_replacement_config = old_config.clone();
    stale_replacement_config.device_identity = Uuid::new_v4();
    stale_replacement_config.device_epoch = Uuid::new_v4();
    let overwrite_error = match DeviceAgent::provision(stale_replacement_config.clone()).await {
        Ok(()) => panic!("provisioning must refuse to overwrite an existing Agent ledger"),
        Err(error) => error,
    };
    assert!(
        overwrite_error.contains("could not create Agent database"),
        "an existing enrollment cannot be overwritten: {overwrite_error}"
    );
    let mismatch_error = match DeviceAgent::open(stale_replacement_config).await {
        Ok(_) => panic!("an existing Agent ledger must reject a replacement identity / epoch"),
        Err(error) => error,
    };
    assert!(
        mismatch_error.to_string().contains("enrollment_mismatch"),
        "replacement identity / epoch must be rejected by the old ledger: {mismatch_error}"
    );

    let replacement_directory = root.join(format!("{replacement_resource_id}-replacement"));
    let replacement_state = replacement_directory.join("state");
    let replacement_socket = root.join(format!("s-{}", replacement_resource_id.simple()));
    fs::create_dir_all(&replacement_state).expect("create replacement Agent state directory");
    fs::create_dir_all(&replacement_socket).expect("create replacement Agent socket directory");
    for directory in [
        &replacement_directory,
        &replacement_state,
        &replacement_socket,
    ] {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .expect("protect replacement Agent directory");
    }
    let mut replacement_key = [0_u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut replacement_key))
        .expect("generate replacement Agent key");
    let replacement_key_path = replacement_state.join("agent.key");
    device_operations_write_private(&replacement_key_path, &replacement_key);
    let replacement_config = DeviceAgentConfig {
        tenant_id: old_config.tenant_id,
        resource_id: old_config.resource_id,
        device_identity: Uuid::new_v4(),
        device_epoch: Uuid::new_v4(),
        database_path: replacement_state.join("agent.sqlite"),
        socket_path: replacement_socket.join("agent.sock"),
        shared_key_file: replacement_key_path.clone(),
        allowed_interfaces: old_config.allowed_interfaces.clone(),
        ip_binary: old_config.ip_binary.clone(),
        bridge_binary: old_config.bridge_binary.clone(),
    };
    DeviceAgent::provision(replacement_config.clone())
        .await
        .expect("explicitly provision the replacement enrollment in a new ledger");
    let opened_replacement = DeviceAgent::open(replacement_config.clone())
        .await
        .expect("open the newly provisioned replacement enrollment");
    drop(opened_replacement);
    let replacement_client = DeviceAgentClientConfig {
        tenant_id: replacement_config.tenant_id,
        resource_id: replacement_config.resource_id,
        device_identity: replacement_config.device_identity,
        device_epoch: replacement_config.device_epoch,
        socket_path: replacement_config.socket_path.clone(),
        shared_key_file: replacement_config.shared_key_file.clone(),
    };
    let replacement_config_path = config_directory.join(format!("{replacement_resource_id}.json"));
    fs::write(
        &replacement_config_path,
        serde_json::to_vec(&json!({
            "tenant_id":replacement_client.tenant_id,
            "resource_id":replacement_client.resource_id,
            "device_identity":replacement_client.device_identity,
            "device_epoch":replacement_client.device_epoch,
            "socket_path":replacement_client.socket_path,
            "shared_key_file":replacement_client.shared_key_file
        }))
        .expect("encode protected replacement enrollment config"),
    )
    .expect("replace Core's protected Resource enrollment config");
    fs::set_permissions(&replacement_config_path, fs::Permissions::from_mode(0o600))
        .expect("retain private Core enrollment config permissions");
    let replacement_log_path = agents[replacement_index].log_path.clone();
    agents[replacement_index].config = replacement_config.clone();
    agents[replacement_index].client = replacement_client.clone();
    agents[replacement_index].process =
        DeviceAgentOperationsAgent::spawn_process(&replacement_config, &replacement_log_path);
    agents[replacement_index].wait_ready().await;

    let replacement_specs = vec![resource_specs[replacement_index].clone()];
    let (replacement_plan_id, replacement_digest) = create_device_agent_operation_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &replacement_specs,
        "Device Agent replacement enrollment Apply",
        1441,
    )
    .await;
    let (replacement_apply_status, replacement_apply) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{replacement_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":replacement_digest}),
    );
    assert_eq!(
        replacement_apply_status, 200,
        "Core Apply succeeds after explicit Agent enrollment replacement: {replacement_apply}"
    );
    assert_eq!(replacement_apply["run"]["status"], "succeeded");
    let replacement_command = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT command.device_identity,command.device_epoch,command.status \
             FROM operation_device_commands command JOIN operation_runs run \
               ON run.tenant_id=command.tenant_id AND run.id=command.run_id \
             WHERE command.tenant_id=$1 AND run.plan_id=$2 AND command.resource_id=$3 AND command.phase='apply'",
            vec![
                owner.tenant_id.into(),
                replacement_plan_id.into(),
                replacement_resource_id.into(),
            ],
        ))
        .await
        .expect("inspect command bound to the replacement enrollment")
        .expect("replacement enrollment Apply command exists");
    assert_eq!(
        replacement_command
            .try_get_by::<Uuid, _>("device_identity")
            .expect("read replacement command identity"),
        replacement_client.device_identity
    );
    assert_eq!(
        replacement_command
            .try_get_by::<Uuid, _>("device_epoch")
            .expect("read replacement command epoch"),
        replacement_client.device_epoch
    );
    assert_eq!(
        replacement_command
            .try_get_by::<String, _>("status")
            .expect("read replacement command outcome"),
        "succeeded"
    );

    // Add the two isolated interfaces only after the existing sixteen-Agent
    // recovery scenarios. Preview snapshots cover the whole namespace, so
    // introducing a bridge earlier would invalidate those existing Plans.
    let link_interface_created = Command::new("/usr/sbin/ip")
        .args(["link", "add", "marron16", "type", "dummy"])
        .status()
        .expect("create isolated Link State dummy interface");
    assert!(link_interface_created.success());
    let link_interface_up = Command::new("/usr/sbin/ip")
        .args(["link", "set", "dev", "marron16", "up"])
        .status()
        .expect("bring isolated Link State dummy interface up");
    assert!(link_interface_up.success());
    let bridge_created = Command::new("/usr/sbin/ip")
        .args([
            "link",
            "add",
            "marronbr0",
            "type",
            "bridge",
            "vlan_filtering",
            "0",
        ])
        .status()
        .expect("create isolated Bridge for VLAN filtering Rollback");
    assert!(bridge_created.success());
    let bridge_up = Command::new("/usr/sbin/ip")
        .args(["link", "set", "dev", "marronbr0", "up"])
        .status()
        .expect("bring isolated Bridge up");
    assert!(bridge_up.success());
    let rollback_interface_created = Command::new("/usr/sbin/ip")
        .args(["link", "add", "marronrollback", "type", "dummy"])
        .status()
        .expect("create isolated Indeterminate Rollback dummy interface");
    assert!(rollback_interface_created.success());
    let rollback_interface_up = Command::new("/usr/sbin/ip")
        .args(["link", "set", "dev", "marronrollback", "up"])
        .status()
        .expect("bring Indeterminate Rollback interface up");
    assert!(rollback_interface_up.success());
    wait_linux_network_snapshot_stable(&["marron16", "marronbr0", "marronrollback"]).await;
    let (mtu_drift_ip_binary, mtu_verify_drift_marker) =
        device_agent_mtu_verify_drift_wrapper(&root, resource_specs[16].0, "marron16", 1427, 1400);
    agents.push(
        DeviceAgentOperationsAgent::create(
            &root,
            &config_directory,
            owner.tenant_id,
            resource_specs[16].0,
            "marron16",
            DeviceAgentOperationsAgentOptions {
                ip_binary_override: Some(mtu_drift_ip_binary),
                ..Default::default()
            },
        )
        .await,
    );
    let (indeterminate_rollback_ip_binary, rollback_drift_marker, rollback_crash_marker) =
        device_agent_mtu_drift_then_crash_rollback_wrapper(
            &root,
            resource_specs[22].0,
            "marronrollback",
            1431,
            1400,
            1500,
        );
    agents.push(
        DeviceAgentOperationsAgent::create(
            &root,
            &config_directory,
            owner.tenant_id,
            resource_specs[22].0,
            "marronrollback",
            DeviceAgentOperationsAgentOptions {
                ip_binary_override: Some(indeterminate_rollback_ip_binary),
                ..Default::default()
            },
        )
        .await,
    );
    agents.push(
        DeviceAgentOperationsAgent::create(
            &root,
            &config_directory,
            owner.tenant_id,
            resource_specs[17].0,
            "marronbr0",
            DeviceAgentOperationsAgentOptions::default(),
        )
        .await,
    );

    // Production Handler Verify failure: the isolated Agent wrapper applies
    // the approved MTU, then simulates an external writer changing it before
    // Verify. The Handler must use the saved Backup through the same fenced
    // Agent Rollback path and release ownership only after SQL proves that
    // Apply succeeded, Verify failed, and Rollback completed successfully.
    let mtu_verify_failure_specs = resource_specs[16..17].to_vec();
    let before_mtu_rollback = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", "marron16"])
        .output()
        .expect("inspect isolated MTU Verify-failure interface baseline");
    assert!(before_mtu_rollback.status.success());
    let before_mtu_rollback: Value = serde_json::from_slice(&before_mtu_rollback.stdout)
        .expect("decode isolated MTU Verify-failure interface baseline");
    assert_eq!(before_mtu_rollback[0]["mtu"], 1500);

    let (mtu_verify_failure_plan_id, mtu_verify_failure_digest) =
        create_device_agent_operation_plan(
            &db,
            &core_a.url,
            &owner,
            &approver,
            &mtu_verify_failure_specs,
            "Real Device Agent MTU Verify failure compensation",
            1427,
        )
        .await;
    let (mtu_verify_failure_job_id, mtu_verify_failure_work_plan_id, mtu_verify_failure_task_id) =
        create_device_agent_mtu_job(
            &core_a.url,
            &owner,
            mtu_verify_failure_specs[0].0,
            mtu_verify_failure_plan_id,
            &mtu_verify_failure_digest,
        )
        .await;
    let (mtu_verify_failure_job_status, mtu_verify_failure_result, mtu_verify_failure_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, mtu_verify_failure_job_id).await;
    assert_eq!(mtu_verify_failure_job_status, "failed");
    assert!(mtu_verify_failure_result.is_none());
    assert_eq!(mtu_verify_failure_task_status, "failed");
    let compensation_job = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status,job.retry_safety,job.attempts,job.last_error_code, \
                    attempt.status AS attempt_status,attempt.error_code AS attempt_error_code \
             FROM jobs job JOIN job_attempts attempt ON attempt.tenant_id=job.tenant_id \
               AND attempt.job_id=job.id AND attempt.attempt_number=job.attempts \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), mtu_verify_failure_job_id.into()],
        ))
        .await
        .expect("inspect compensated production MTU Job")
        .expect("compensated production MTU Job exists");
    assert!(
        mtu_verify_drift_marker.exists(),
        "the isolated Agent must inject state drift after the requested MTU Apply, last_error_code={}, attempt_error_code={}",
        compensation_job
            .try_get_by::<String, _>("last_error_code")
            .unwrap(),
        compensation_job
            .try_get_by::<String, _>("attempt_error_code")
            .unwrap()
    );
    assert_eq!(
        compensation_job.try_get_by::<String, _>("status").unwrap(),
        "failed"
    );
    assert_eq!(
        compensation_job
            .try_get_by::<String, _>("retry_safety")
            .unwrap(),
        "non_replayable"
    );
    assert_eq!(
        compensation_job.try_get_by::<i16, _>("attempts").unwrap(),
        1
    );
    assert_eq!(
        compensation_job
            .try_get_by::<String, _>("last_error_code")
            .unwrap(),
        "mtu_verification_failed_rolled_back"
    );
    assert_eq!(
        compensation_job
            .try_get_by::<String, _>("attempt_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        compensation_job
            .try_get_by::<String, _>("attempt_error_code")
            .unwrap(),
        "mtu_verification_failed_rolled_back"
    );

    let compensation_plan_status: String = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT status FROM operation_plans WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), mtu_verify_failure_plan_id.into()],
        ))
        .await
        .expect("inspect compensated Operation Plan")
        .expect("compensated Operation Plan exists")
        .try_get_by("status")
        .expect("decode compensated Operation Plan status");
    assert_eq!(compensation_plan_status, "rolled_back");

    let compensation_phase_rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT phase,status FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at,id",
            vec![owner.tenant_id.into(), mtu_verify_failure_job_id.into()],
        ))
        .await
        .expect("inspect compensated Job Operation phases");
    let compensation_phases = compensation_phase_rows
        .iter()
        .map(|row| {
            (
                row.try_get_by::<String, _>("phase")
                    .expect("decode compensation phase"),
                row.try_get_by::<String, _>("status")
                    .expect("decode compensation phase status"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        compensation_phases,
        vec![
            ("apply".into(), "succeeded".into()),
            ("verify".into(), "failed".into()),
            ("rollback".into(), "succeeded".into()),
        ]
    );

    let compensation_command_rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT command.phase,command.status FROM operation_device_commands command \
             JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id \
             WHERE command.tenant_id=$1 AND run.job_id=$2 ORDER BY command.phase",
            vec![owner.tenant_id.into(), mtu_verify_failure_job_id.into()],
        ))
        .await
        .expect("inspect fenced Agent Apply and Rollback command rows");
    let compensation_commands = compensation_command_rows
        .iter()
        .map(|row| {
            (
                row.try_get_by::<String, _>("phase")
                    .expect("decode Agent command phase"),
                row.try_get_by::<String, _>("status")
                    .expect("decode Agent command status"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        compensation_commands,
        vec![
            ("apply".into(), "succeeded".into()),
            ("rollback".into(), "succeeded".into()),
        ]
    );

    let compensation_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT \
                (SELECT count(*) FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id=$2)::bigint AS remaining_owners, \
                (SELECT count(*) FROM audit_events WHERE tenant_id=$1 AND event_type='operations.job_phase_completed' AND metadata->>'job_id'=$2::text)::bigint AS phase_audits",
            vec![owner.tenant_id.into(), mtu_verify_failure_job_id.into()],
        ))
        .await
        .expect("inspect compensated Job ownership and phase Audit")
        .expect("compensated Job ownership and Audit row exists");
    let remaining_compensation_owners: i64 = compensation_state
        .try_get_by("remaining_owners")
        .expect("decode remaining compensated Job owners");
    let compensation_phase_audits: i64 = compensation_state
        .try_get_by("phase_audits")
        .expect("decode compensated Job phase Audit count");
    assert_eq!(remaining_compensation_owners, 0);
    assert_eq!(compensation_phase_audits, 3);

    let compensation_failure_event: Value = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT payload FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='job' \
             AND aggregate_id=$2 AND event_type='job.failed'",
            vec![owner.tenant_id.into(), mtu_verify_failure_job_id.into()],
        ))
        .await
        .expect("inspect compensated Job failure Outbox event")
        .expect("compensated Job failure event exists")
        .try_get_by("payload")
        .expect("decode compensated Job failure event");
    assert_eq!(compensation_failure_event["confirmed_compensation"], true);
    assert_eq!(
        compensation_failure_event["external_operation_started"],
        true
    );
    assert_eq!(compensation_failure_event["retry_safety"], "non_replayable");

    let compensation_task_projection: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM work_plan_events WHERE tenant_id=$1 \
             AND work_plan_id=$2 AND event_type='automated_task_job_state_projected' \
             AND object_kind='task' AND object_id=$3 AND metadata->>'job_id'=$4 \
             AND metadata->>'job_status'='failed'",
            vec![
                owner.tenant_id.into(),
                mtu_verify_failure_work_plan_id.into(),
                mtu_verify_failure_task_id.into(),
                mtu_verify_failure_job_id.to_string().into(),
            ],
        ))
        .await
        .expect("inspect failed MTU WorkPlan Task projection")
        .expect("failed MTU WorkPlan Task projection count row")
        .try_get_by("count")
        .expect("decode failed MTU WorkPlan Task projection count");
    assert_eq!(compensation_task_projection, 1);

    let after_mtu_rollback = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", "marron16"])
        .output()
        .expect("inspect isolated interface after Handler Rollback");
    assert!(after_mtu_rollback.status.success());
    let after_mtu_rollback: Value = serde_json::from_slice(&after_mtu_rollback.stdout)
        .expect("decode isolated interface after Handler Rollback");
    assert_eq!(
        after_mtu_rollback[0]["mtu"], before_mtu_rollback[0]["mtu"],
        "successful Handler Rollback restores the saved pre-change MTU"
    );

    eprintln!(
        "Production MTU Job compensation evidence: plan={mtu_verify_failure_plan_id}, job={mtu_verify_failure_job_id}, work_plan={mtu_verify_failure_work_plan_id}, task={mtu_verify_failure_task_id}, phases={compensation_phases:?}, commands={compensation_commands:?}, confirmed_compensation=true, remaining_owners={remaining_compensation_owners}, mtu_restored={}",
        after_mtu_rollback[0]["mtu"],
    );

    // The next Verify failure enters real compensating Rollback, applies the
    // saved baseline MTU, and then kills the Device Agent before it can persist
    // the command result. The Agent ledger must recover as Unknown, the Job
    // and Resource owner stay Indeterminate, and only explicit human
    // Resolution may release the fence.
    let indeterminate_rollback_specs = resource_specs[22..23].to_vec();
    let rollback_baseline = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", "marronrollback"])
        .output()
        .expect("inspect Indeterminate Rollback interface baseline");
    assert!(rollback_baseline.status.success());
    let rollback_baseline: Value = serde_json::from_slice(&rollback_baseline.stdout)
        .expect("decode Indeterminate Rollback interface baseline");
    assert_eq!(rollback_baseline[0]["mtu"], 1500);
    let (indeterminate_rollback_plan_id, indeterminate_rollback_digest) =
        create_device_agent_operation_plan(
            &db,
            &core_a.url,
            &owner,
            &approver,
            &indeterminate_rollback_specs,
            "Real Device Agent Indeterminate Rollback recovery",
            1431,
        )
        .await;
    let (
        indeterminate_rollback_job_id,
        indeterminate_rollback_work_plan_id,
        indeterminate_rollback_task_id,
    ) = create_device_agent_mtu_job(
        &core_a.url,
        &owner,
        indeterminate_rollback_specs[0].0,
        indeterminate_rollback_plan_id,
        &indeterminate_rollback_digest,
    )
    .await;
    let (indeterminate_rollback_job_status, _, indeterminate_rollback_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, indeterminate_rollback_job_id).await;
    assert_eq!(indeterminate_rollback_job_status, "indeterminate");
    assert_eq!(indeterminate_rollback_task_status, "indeterminate");
    assert!(rollback_drift_marker.exists());
    assert!(
        rollback_crash_marker.exists(),
        "the saved-baseline Rollback must complete on the device before Agent termination"
    );
    let rollback_agent = agents
        .iter_mut()
        .find(|agent| agent.client.resource_id == indeterminate_rollback_specs[0].0)
        .expect("find Indeterminate Rollback Agent");
    assert!(
        !rollback_agent.process.process_alive(),
        "Agent must have stopped after applying the saved baseline and before persisting its result"
    );

    let indeterminate_rollback_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,job.attempts,run.id AS run_id,run.status AS run_status,run.phase AS run_phase, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id AND owner.owner_kind='operation' AND owner.state='indeterminate' AND owner.lease_expires_at='infinity'::timestamptz)::bigint AS fenced_owners, \
                    (SELECT count(*) FROM operation_runs phase WHERE phase.tenant_id=$1 AND phase.job_id=job.id AND phase.phase='apply' AND phase.status='succeeded')::bigint AS successful_apply_phases, \
                    (SELECT count(*) FROM operation_runs phase WHERE phase.tenant_id=$1 AND phase.job_id=job.id AND phase.phase='verify' AND phase.status='failed')::bigint AS failed_verify_phases, \
                    (SELECT count(*) FROM operation_runs phase WHERE phase.tenant_id=$1 AND phase.job_id=job.id AND phase.phase='rollback' AND phase.status='indeterminate')::bigint AS indeterminate_rollback_phases, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs phase ON phase.tenant_id=command.tenant_id AND phase.id=command.run_id WHERE command.tenant_id=$1 AND job.id=phase.job_id AND phase.phase='apply' AND command.status='succeeded')::bigint AS successful_apply_commands, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs phase ON phase.tenant_id=command.tenant_id AND phase.id=command.run_id WHERE command.tenant_id=$1 AND job.id=phase.job_id AND phase.phase='rollback' AND command.status='indeterminate')::bigint AS indeterminate_rollback_commands \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='rollback' \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), indeterminate_rollback_job_id.into()],
        ))
        .await
        .expect("inspect Job and phase state after Agent loss during Rollback")
        .expect("Indeterminate Rollback state row");
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "indeterminate"
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<String, _>("run_phase")
            .unwrap(),
        "rollback"
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i16, _>("attempts")
            .unwrap(),
        1
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i64, _>("fenced_owners")
            .unwrap(),
        1
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i64, _>("successful_apply_phases")
            .unwrap(),
        1
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i64, _>("failed_verify_phases")
            .unwrap(),
        1
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i64, _>("indeterminate_rollback_phases")
            .unwrap(),
        1
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i64, _>("successful_apply_commands")
            .unwrap(),
        1
    );
    assert_eq!(
        indeterminate_rollback_state
            .try_get_by::<i64, _>("indeterminate_rollback_commands")
            .unwrap(),
        1
    );
    let indeterminate_rollback_run_id: Uuid = indeterminate_rollback_state
        .try_get_by("run_id")
        .expect("decode Indeterminate Rollback Run ID");

    rollback_agent.restart().await;
    let rollback_command = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT operation_id FROM operation_device_commands WHERE tenant_id=$1 AND run_id=$2 AND phase='rollback' AND resource_id=$3",
            vec![owner.tenant_id.into(), indeterminate_rollback_run_id.into(), indeterminate_rollback_specs[0].0.into()],
        ))
        .await
        .expect("read Indeterminate Rollback Agent command ID")
        .expect("Indeterminate Rollback Agent command row exists");
    let rollback_operation_id: Uuid = rollback_command
        .try_get_by("operation_id")
        .expect("decode Indeterminate Rollback Agent operation ID");
    let rollback_agent_status =
        device_agent::lookup_device_operation_status(&rollback_agent.client, rollback_operation_id)
            .await
            .expect("query Agent after restart during Rollback")
            .expect("Agent retains the interrupted Rollback ledger row");
    assert_eq!(rollback_agent_status.status, "unknown");
    let restored_interface = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", "marronrollback"])
        .output()
        .expect("inspect real interface after Indeterminate Rollback Agent restart");
    assert!(restored_interface.status.success());
    let restored_interface: Value = serde_json::from_slice(&restored_interface.stdout)
        .expect("decode interface after Indeterminate Rollback Agent restart");
    assert_eq!(restored_interface[0]["mtu"], 1500);

    let rollback_resolution_path = format!(
        "/api/v1/work-plan-tasks/{indeterminate_rollback_task_id}/jobs/{indeterminate_rollback_job_id}/resolve"
    );
    let rollback_resolution_payload = json!({
        "rationale":"Verify observed external drift. The Agent restarted with an unknown Rollback command, and the isolated interface inspection confirms the saved baseline MTU was restored before the Agent response was lost.",
        "evidence":{
            "source":"isolated-network-namespace-interface-and-agent-ledger-inspection",
            "observed_interface":{"name":"marronrollback","mtu":1500},
            "agent_rollback_command_status":"unknown",
            "device_operation_resolutions":[{
                "resource_id":indeterminate_rollback_specs[0].0,
                "decision":"confirmed_succeeded"
            }]
        },
        "decision":{
            "decision":"confirm_failed",
            "code":"operator_confirmed_verify_failure_after_restored_rollback",
            "message":"Verify failed. The operator confirmed from the device and Agent ledger that the saved configuration was restored by Rollback."
        }
    });
    let (rollback_resolution_status, rollback_resolution_body) = core_process_http_post(
        &core_a.url,
        &rollback_resolution_path,
        &owner.token,
        &rollback_resolution_payload,
    );
    assert_eq!(
        rollback_resolution_status, 200,
        "human Resolution reconciles the unknown Rollback command and failed Job outcome: {rollback_resolution_body}"
    );
    assert_eq!(rollback_resolution_body["status"], "failed");
    let resolved_rollback_state = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.status AS job_status,run.status AS run_status,plan.status AS plan_status, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=$1 AND owner.job_id=job.id)::bigint AS owners, \
                    (SELECT count(*) FROM job_resolutions resolution WHERE resolution.tenant_id=$1 AND resolution.job_id=job.id AND resolution.decision='confirmed_failed')::bigint AS job_resolutions, \
                    (SELECT count(*) FROM operation_run_resolutions resolution WHERE resolution.tenant_id=$1 AND resolution.run_id=run.id AND resolution.decision='confirmed_failed')::bigint AS run_resolutions, \
                    (SELECT count(*) FROM operation_device_commands command WHERE command.tenant_id=$1 AND command.run_id=$3 AND command.phase='rollback' AND command.status='succeeded' AND command.resolution_decision='confirmed_succeeded')::bigint AS resolved_rollback_commands \
             FROM jobs job JOIN operation_runs run ON run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.id=$3 \
             JOIN operation_plans plan ON plan.tenant_id=run.tenant_id AND plan.id=run.plan_id \
             WHERE job.tenant_id=$1 AND job.id=$2",
            vec![owner.tenant_id.into(), indeterminate_rollback_job_id.into(), indeterminate_rollback_run_id.into()],
        ))
        .await
        .expect("verify persisted Indeterminate Rollback human Resolution")
        .expect("resolved Indeterminate Rollback state row");
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<String, _>("job_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<String, _>("run_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<String, _>("plan_status")
            .unwrap(),
        "failed"
    );
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<i64, _>("owners")
            .unwrap(),
        0
    );
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<i64, _>("job_resolutions")
            .unwrap(),
        1
    );
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<i64, _>("run_resolutions")
            .unwrap(),
        1
    );
    assert_eq!(
        resolved_rollback_state
            .try_get_by::<i64, _>("resolved_rollback_commands")
            .unwrap(),
        1
    );
    let rollback_projection_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let projected_failures: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM work_plan_events \
                 WHERE tenant_id=$1 AND work_plan_id=$2 AND object_id=$3 \
                   AND event_type='automated_task_job_state_projected' \
                   AND metadata->>'job_id'=$4 AND metadata->>'job_status'='failed'",
                vec![
                    owner.tenant_id.into(),
                    indeterminate_rollback_work_plan_id.into(),
                    indeterminate_rollback_task_id.into(),
                    indeterminate_rollback_job_id.to_string().into(),
                ],
            ))
            .await
            .expect("inspect WorkPlan projection after Indeterminate Rollback Resolution")
            .expect("Indeterminate Rollback WorkPlan projection row")
            .try_get_by("count")
            .expect("decode Indeterminate Rollback WorkPlan projection count");
        if projected_failures == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < rollback_projection_deadline,
            "WorkPlan Task did not receive the human-resolved Rollback failure projection"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!(
        "Production MTU Job Indeterminate Rollback evidence: plan={indeterminate_rollback_plan_id}, job={indeterminate_rollback_job_id}, run={indeterminate_rollback_run_id}, phases=Apply:succeeded/Verify:failed/Rollback:indeterminate, Agent restart=unknown, observed MTU=1500, human Resolution=confirmed_failed with rollback confirmed_succeeded, owners=0"
    );

    // Real-Agent Link State Rollback: restore the UP state captured by the
    // Agent-backed Backup after Apply and Verify have driven the interface
    // DOWN. The final read is performed against the isolated dummy device.
    let link_state_specs = resource_specs[16..17].to_vec();
    let (link_state_plan_id, link_state_digest) = create_device_agent_action_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &link_state_specs,
        "Real Device Agent Link State Rollback",
        json!({"action":"set_link_state","state":"down"}),
    )
    .await;
    let (link_apply_status, link_apply) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{link_state_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":link_state_digest}),
    );
    assert_eq!(
        link_apply_status, 200,
        "real-Agent Link State Apply: {link_apply}"
    );
    assert_eq!(link_apply["run"]["status"], "succeeded");
    let (link_verify_status, link_verify) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{link_state_plan_id}/verify"),
        &owner.token,
        &json!({"plan_digest":link_state_digest}),
    );
    assert_eq!(
        link_verify_status, 200,
        "real-Agent Link State Verify: {link_verify}"
    );
    assert_eq!(link_verify["run"]["status"], "succeeded");
    let link_down = Command::new("/usr/sbin/ip")
        .args(["-j", "-d", "link", "show", "dev", "marron16"])
        .output()
        .expect("inspect isolated Link State dummy interface after Apply");
    assert!(link_down.status.success());
    let link_down: Value = serde_json::from_slice(&link_down.stdout)
        .expect("decode Link State dummy interface after Apply");
    assert!(
        !link_down[0]["flags"]
            .as_array()
            .is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("UP"))),
        "Link State Apply and Verify must leave the dummy interface DOWN"
    );
    let (link_rollback_status, link_rollback) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{link_state_plan_id}/rollback"),
        &owner.token,
        &json!({"plan_digest":link_state_digest}),
    );
    assert_eq!(
        link_rollback_status, 200,
        "real-Agent Link State Rollback: {link_rollback}"
    );
    assert_eq!(link_rollback["run"]["status"], "succeeded");
    let link_restored = Command::new("/usr/sbin/ip")
        .args(["-j", "-d", "link", "show", "dev", "marron16"])
        .output()
        .expect("inspect isolated Link State dummy interface after Rollback");
    assert!(link_restored.status.success());
    let link_restored: Value = serde_json::from_slice(&link_restored.stdout)
        .expect("decode Link State dummy interface after Rollback");
    assert!(
        link_restored[0]["flags"]
            .as_array()
            .is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("UP"))),
        "Agent Rollback must restore the original UP link state"
    );

    // Real-Agent Bridge VLAN filtering Rollback: exercise the Agent's bridge
    // type check and restore the original filtering value from its Backup.
    let bridge_specs = resource_specs[17..18].to_vec();
    let (bridge_plan_id, bridge_digest) = create_device_agent_action_plan(
        &db,
        &core_a.url,
        &owner,
        &approver,
        &bridge_specs,
        "Real Device Agent Bridge VLAN filtering Rollback",
        json!({"action":"set_bridge_vlan_filtering","enabled":true}),
    )
    .await;
    let (bridge_apply_status, bridge_apply) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{bridge_plan_id}/apply"),
        &owner.token,
        &json!({"plan_digest":bridge_digest}),
    );
    assert_eq!(
        bridge_apply_status, 200,
        "real-Agent Bridge VLAN filtering Apply: {bridge_apply}"
    );
    assert_eq!(bridge_apply["run"]["status"], "succeeded");
    let (bridge_verify_status, bridge_verify) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{bridge_plan_id}/verify"),
        &owner.token,
        &json!({"plan_digest":bridge_digest}),
    );
    assert_eq!(
        bridge_verify_status, 200,
        "real-Agent Bridge VLAN filtering Verify: {bridge_verify}"
    );
    assert_eq!(bridge_verify["run"]["status"], "succeeded");
    let bridge_enabled = Command::new("/usr/sbin/ip")
        .args(["-j", "-d", "link", "show", "dev", "marronbr0"])
        .output()
        .expect("inspect isolated Bridge VLAN filtering after Apply");
    assert!(bridge_enabled.status.success());
    let bridge_enabled: Value = serde_json::from_slice(&bridge_enabled.stdout)
        .expect("decode Bridge VLAN filtering after Apply");
    assert_eq!(
        bridge_enabled[0]["linkinfo"]["info_data"]["vlan_filtering"], 1,
        "Bridge VLAN filtering Apply must enable filtering"
    );
    let (bridge_rollback_status, bridge_rollback) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{bridge_plan_id}/rollback"),
        &owner.token,
        &json!({"plan_digest":bridge_digest}),
    );
    assert_eq!(
        bridge_rollback_status, 200,
        "real-Agent Bridge VLAN filtering Rollback: {bridge_rollback}"
    );
    assert_eq!(bridge_rollback["run"]["status"], "succeeded");
    let bridge_restored = Command::new("/usr/sbin/ip")
        .args(["-j", "-d", "link", "show", "dev", "marronbr0"])
        .output()
        .expect("inspect isolated Bridge VLAN filtering after Rollback");
    assert!(bridge_restored.status.success());
    let bridge_restored: Value = serde_json::from_slice(&bridge_restored.stdout)
        .expect("decode Bridge VLAN filtering after Rollback");
    assert_eq!(
        bridge_restored[0]["linkinfo"]["info_data"]["vlan_filtering"], 0,
        "Agent Rollback must restore the original disabled Bridge VLAN filtering value"
    );

    for agent in &mut agents {
        agent.process.kill_and_wait();
    }
    core_a.process.kill_and_wait();
    core_b.process.kill_and_wait();
    fs::remove_dir_all(&root).expect("remove isolated real Device Agent test state");
    db.close()
        .await
        .expect("close real Device Agent integration database");
}

#[tokio::test]
#[ignore = "requires an isolated network namespace, disposable PostgreSQL socket, and real Device Agent processes"]
async fn phase3_3_h_full_core_reconciliation_device_agent_mtu() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable PostgreSQL server socket");
    let bootstrap_db = Database::connect(&database_url)
        .await
        .expect("connect disposable PostgreSQL");
    Migrator::up(&bootstrap_db, None)
        .await
        .expect("migrate Phase 3.3-H PostgreSQL database");
    bootstrap_db
        .close()
        .await
        .expect("close bootstrap PostgreSQL connection");
    let mut options = ConnectOptions::new(database_url.clone());
    options
        .max_connections(20)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect disposable Phase 3.3-H PostgreSQL database");

    let owner = create_identity(&db, None, "phase3-3-h-agent-owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "phase3-3-h-agent-approver").await;
    grant_operations_actions(&db, &owner).await;
    grant_operations_actions(&db, &approver).await;
    for action in [
        "discovery:manage",
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:task_start",
        "workplans:task_verify",
        "jobs:read",
        "jobs:execute",
        "jobs:retry",
        "jobs:cancel",
        "jobs:resolve",
    ] {
        auth::create_policy_rule(
            &db,
            owner.tenant_id,
            CreatePolicyRule {
                principal_id: owner.principal_id,
                resource_id: None,
                action: action.into(),
                effect: "allow".into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {action}: {error}"));
    }

    let resource_id = Uuid::new_v4();
    let interface = "marron-h";
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Phase 3.3-H isolated Device Agent Resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the single Phase 3.3-H target Resource");

    let interface_state = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", interface])
        .output()
        .expect("inspect isolated dummy interface before the test");
    assert!(
        interface_state.status.success(),
        "isolated dummy interface exists"
    );
    let interface_state: Value = serde_json::from_slice(&interface_state.stdout)
        .expect("decode isolated dummy interface state");
    let initial_mtu = interface_state[0]["mtu"]
        .as_u64()
        .expect("isolated dummy interface has an integer MTU");
    let desired_mtu = if initial_mtu == 9000 { 8900 } else { 9000 };
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO interfaces (id,tenant_id,resource_id,name,interface_type,mtu) VALUES ($1,$2,$3,$4,'ethernet',$5)",
        vec![
            Uuid::new_v4().into(),
            owner.tenant_id.into(),
            resource_id.into(),
            interface.into(),
            (initial_mtu as i32).into(),
        ],
    ))
    .await
    .expect("create the matching single Inventory Interface");

    let source_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'phase3-3-h-isolated-linux-native','linux-native',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create the isolated Linux Native Discovery source");
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations \
         (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,next_run_at,created_by_principal_id) \
         VALUES ($1,$2,$3,$4,'linux-native','[]'::jsonb,$5,$6::jsonb,true,true,true,clock_timestamp()+interval '1 day',$7)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!([
                "state.read",
                "discovery.interfaces",
                "discovery.addresses",
                "discovery.routes",
                "discovery.vlans"
            ])
            .into(),
            json!({"tenant_id":owner.tenant_id,"resource_id":resource_id,"interface":interface})
                .into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create the Resource-bound Linux Native Authorization");
    crate::device_discovery::set_desired_state(
        &db,
        owner.tenant_id,
        resource_id,
        owner.principal_id,
        json!({"network":{"mtu":desired_mtu}}),
    )
    .await
    .expect("persist the single Resource Desired MTU");

    let normalized = json!({
        "network":{"mtu":initial_mtu},
        "interfaces":[{"name":interface,"mtu":initial_mtu}]
    });
    let now = Utc::now();
    let observation_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','unknown',$5,$5,true,$6::jsonb)",
        vec![
            observation_id.into(),
            owner.tenant_id.into(),
            authorization_id.into(),
            resource_id.into(),
            now.into(),
            normalized.to_string().into(),
        ],
    ))
    .await
    .expect("persist the immutable source Observation");
    let snapshot_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data,created_at) VALUES ($1,$2,$3,$4,$5::jsonb,$6)",
        vec![
            snapshot_id.into(),
            owner.tenant_id.into(),
            resource_id.into(),
            observation_id.into(),
            normalized.to_string().into(),
            now.into(),
        ],
    ))
    .await
    .expect("persist the immutable source Snapshot");
    let drift_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO drift_candidates (id,tenant_id,resource_id,observation_id,snapshot_id,path,desired_value,observed_value,status,first_seen_at,last_seen_at) VALUES ($1,$2,$3,$4,$5,'/network/mtu',$6::jsonb,$7::jsonb,'pending',$8,$8)",
        vec![
            drift_id.into(),
            owner.tenant_id.into(),
            resource_id.into(),
            observation_id.into(),
            snapshot_id.into(),
            json!(desired_mtu).to_string().into(),
            json!(initial_mtu).to_string().into(),
            now.into(),
        ],
    ))
    .await
    .expect("persist the single MTU Drift Candidate");

    let root = std::env::temp_dir().join(format!("marron-h-{}", Uuid::new_v4().simple()));
    fs::create_dir(&root).expect("create private Phase 3.3-H Device Agent root");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))
        .expect("protect private Phase 3.3-H Device Agent root");
    let _root_guard = DeviceAgentOperationsTempDir(root.clone());
    let config_directory = root.join("core-agent-config");
    fs::create_dir(&config_directory).expect("create Phase 3.3-H Core Agent config directory");
    fs::set_permissions(&config_directory, fs::Permissions::from_mode(0o700))
        .expect("protect Phase 3.3-H Core Agent config directory");
    let mut agent = DeviceAgentOperationsAgent::create(
        &root,
        &config_directory,
        owner.tenant_id,
        resource_id,
        interface,
        DeviceAgentOperationsAgentOptions::default(),
    )
    .await;

    let listener_a = TcpListener::bind(("127.0.0.1", 0)).expect("allocate Phase 3.3-H Core A port");
    let listener_b = TcpListener::bind(("127.0.0.1", 0)).expect("allocate Phase 3.3-H Core B port");
    let port_a = listener_a.local_addr().expect("read Core A port").port();
    let port_b = listener_b.local_addr().expect("read Core B port").port();
    drop((listener_a, listener_b));
    let mut core_a = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &[resource_id],
        &config_directory,
        port_a,
        &root,
        true,
    );
    let mut core_b = DeviceAgentOperationsCore::start(
        &database_url,
        owner.tenant_id,
        &[resource_id],
        &config_directory,
        port_b,
        &root,
        true,
    );
    core_a.wait_ready().await;
    core_b.wait_ready().await;

    let request_path = format!("/api/v1/drift/{drift_id}/decision");
    let request_payload =
        json!({"action":"plan","note":"Phase 3.3-H isolated end-to-end verification"});
    let request_barrier = Arc::new(std::sync::Barrier::new(2));
    let request_barrier_a = request_barrier.clone();
    let request_url_a = core_a.url.clone();
    let request_token_a = owner.token.clone();
    let request_path_a = request_path.clone();
    let request_payload_a = request_payload.clone();
    let request_a = tokio::task::spawn_blocking(move || {
        request_barrier_a.wait();
        core_process_http_post(
            &request_url_a,
            &request_path_a,
            &request_token_a,
            &request_payload_a,
        )
    });
    let request_barrier_b = request_barrier.clone();
    let request_url_b = core_b.url.clone();
    let request_token_b = owner.token.clone();
    let request_b = tokio::task::spawn_blocking(move || {
        request_barrier_b.wait();
        core_process_http_post(
            &request_url_b,
            &request_path,
            &request_token_b,
            &request_payload,
        )
    });
    let (request_a, request_b) = tokio::join!(request_a, request_b);
    let (request_status_a, decision_a) = request_a.expect("join duplicate Drift request A");
    let (request_status_b, decision_b) = request_b.expect("join duplicate Drift request B");
    assert_eq!(request_status_a, 200, "Core A Drift request: {decision_a}");
    assert_eq!(
        request_status_b, 200,
        "Core B duplicate Drift request: {decision_b}"
    );
    assert_eq!(decision_a["request_id"], decision_b["request_id"]);
    assert_eq!(
        decision_a["request_fingerprint"],
        decision_b["request_fingerprint"]
    );
    assert_ne!(decision_a["deduplicated"], decision_b["deduplicated"]);
    let request_id = Uuid::parse_str(
        decision_a["request_id"]
            .as_str()
            .expect("Drift decision returns its Device Plan Request ID"),
    )
    .expect("Device Plan Request ID is a UUID");
    let request_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM device_plan_requests WHERE tenant_id=$1 AND drift_candidate_id=$2",
            vec![owner.tenant_id.into(), drift_id.into()],
        ))
        .await
        .expect("count duplicate Plan Requests across both Cores")
        .expect("Plan Request count row exists")
        .try_get_by("count")
        .expect("decode Plan Request count");
    assert_eq!(
        request_count, 1,
        "duplicate same-fingerprint requests share one row"
    );
    let request_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    let reconciliation_id = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status,resource_reconciliation_id,result_code,result_message FROM device_plan_requests WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), request_id.into()],
            ))
            .await
            .expect("read durable Device Plan Request outcome")
            .expect("Device Plan Request remains present");
        let status: String = row.try_get_by("status").expect("decode request status");
        let reconciliation_id: Option<Uuid> = row
            .try_get_by("resource_reconciliation_id")
            .expect("decode request Reconciliation link");
        if let Some(reconciliation_id) = reconciliation_id {
            assert!(
                matches!(status.as_str(), "completed" | "deduplicated"),
                "request must complete or deduplicate before planning, got {status}"
            );
            break reconciliation_id;
        }
        assert!(
            tokio::time::Instant::now() < request_deadline,
            "two Core processes did not complete the Device Plan Request in time, status={status}"
        );
        if status == "failed" {
            let code: Option<String> = row
                .try_get_by("result_code")
                .expect("decode request error code");
            let message: Option<String> = row
                .try_get_by("result_message")
                .expect("decode request error message");
            panic!("Device Plan Request failed, code={code:?}, message={message:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let request_reconciliation_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_reconciliations WHERE tenant_id=$1 AND device_plan_request_id=$2",
            vec![owner.tenant_id.into(), request_id.into()],
        ))
        .await
        .expect("count Reconciliations attached to the canonical Request")
        .expect("Request Reconciliation count row exists")
        .try_get_by("count")
        .expect("decode Request Reconciliation count");
    assert_eq!(
        request_reconciliation_count, 1,
        "two Core Workers retain one Reconciliation"
    );

    let (typed_plan_status, typed_plan) = core_process_http_post_empty(
        &core_a.url,
        &format!("/api/v1/reconciliations/{reconciliation_id}/plan"),
        &owner.token,
    );
    assert_eq!(
        typed_plan_status, 200,
        "create typed single-Resource MTU Plan: {typed_plan}"
    );
    let plan_id = Uuid::parse_str(
        typed_plan["id"]
            .as_str()
            .or_else(|| typed_plan["plan"]["id"].as_str())
            .expect("typed Plan response includes its Plan ID"),
    )
    .expect("typed Operation Plan ID is a UUID");
    let (duplicate_plan_status, duplicate_plan) = core_process_http_post_empty(
        &core_b.url,
        &format!("/api/v1/reconciliations/{reconciliation_id}/plan"),
        &owner.token,
    );
    assert_eq!(
        duplicate_plan_status, 200,
        "Core B retrieves the existing typed Plan"
    );
    assert_eq!(
        duplicate_plan["id"]
            .as_str()
            .or_else(|| duplicate_plan["plan"]["id"].as_str()),
        Some(plan_id.to_string().as_str()),
        "repeated typed Plan request must return the same Plan"
    );
    let reconciliation_plan_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_plans WHERE tenant_id=$1 AND reconciliation_id=$2",
            vec![owner.tenant_id.into(), reconciliation_id.into()],
        ))
        .await
        .expect("count Plans attached to the Reconciliation")
        .expect("Reconciliation Plan count row exists")
        .try_get_by("count")
        .expect("decode Reconciliation Plan count");
    assert_eq!(
        reconciliation_plan_count, 1,
        "one Reconciliation has one typed Plan"
    );
    let (preview_status, preview) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{plan_id}/preview"),
        &owner.token,
        &json!({}),
    );
    assert_eq!(preview_status, 200, "Preview typed MTU Plan: {preview}");
    let plan_digest = preview["plan_digest"]
        .as_str()
        .expect("typed Plan Preview returns its digest")
        .to_owned();
    assert_eq!(preview["status"], "approval_required");
    let (approval_status, approval) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/operations/plans/{plan_id}/approvals"),
        &approver.token,
        &json!({
            "plan_digest":plan_digest,
            "decision":"approved",
            "comment":"Human approval for isolated Phase 3.3-H MTU verification"
        }),
    );
    assert_eq!(
        approval_status, 200,
        "human Approval of typed MTU Plan: {approval}"
    );

    let (work_plan_status, work_plan) = core_process_http_post(
        &core_a.url,
        "/api/v1/work-plans",
        &owner.token,
        &json!({"title":"Phase 3.3-H approved MTU reconciliation"}),
    );
    assert_eq!(work_plan_status, 201, "create H WorkPlan: {work_plan}");
    let work_plan_id = Uuid::parse_str(work_plan["id"].as_str().unwrap()).unwrap();
    let (assignment_status, assignment) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/work-plans/{work_plan_id}/assignments"),
        &owner.token,
        &json!({
            "expected_version":work_plan["version"],
            "principal_id":owner.principal_id,
            "assignment_kind":"responsible"
        }),
    );
    assert_eq!(assignment_status, 201, "assign H WorkPlan: {assignment}");
    let current_work_plan_version = assignment["version"].as_i64().unwrap_or(2);
    let (target_status, target) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        &owner.token,
        &json!({
            "expected_version":current_work_plan_version,
            "resource_id":resource_id,
            "target_role":"target"
        }),
    );
    assert_eq!(
        target_status, 201,
        "add the single H Resource target: {target}"
    );
    let (work_plan_planned_status, work_plan_planned) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        &owner.token,
        &json!({"expected_version":current_work_plan_version+1}),
    );
    assert_eq!(
        work_plan_planned_status, 200,
        "plan H WorkPlan: {work_plan_planned}"
    );
    let task_client_request_id = Uuid::new_v4();
    let task_payload = json!({
        "work_plan_id":work_plan_id,
        "expected_work_plan_version":work_plan_planned["version"],
        "client_request_id":task_client_request_id
    });
    let (task_status, task) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/reconciliations/{reconciliation_id}/work-plan-task"),
        &owner.token,
        &task_payload,
    );
    assert_eq!(
        task_status, 201,
        "create explicitly bound Reconciliation Task: {task}"
    );
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let (duplicate_task_status, duplicate_task) = core_process_http_post(
        &core_b.url,
        &format!("/api/v1/reconciliations/{reconciliation_id}/work-plan-task"),
        &owner.token,
        &task_payload,
    );
    assert_eq!(
        duplicate_task_status, 201,
        "Core B repeats the same Task request"
    );
    assert_eq!(duplicate_task["id"], task_id.to_string());
    let reconciliation_task_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2 AND task_kind='resource.interface.mtu.set'",
            vec![owner.tenant_id.into(), work_plan_id.into()],
        ))
        .await
        .expect("count MTU Tasks in the H WorkPlan")
        .expect("WorkPlan Task count row exists")
        .try_get_by("count")
        .expect("decode WorkPlan Task count");
    assert_eq!(
        reconciliation_task_count, 1,
        "repeated client request creates one Task"
    );
    let (work_plan_started_status, work_plan_started) = core_process_http_post(
        &core_a.url,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        &owner.token,
        &json!({
            "expected_version":work_plan_planned["version"].as_i64().unwrap()+1,
            "reason":"Start the explicitly approved single-Resource H reconciliation"
        }),
    );
    assert_eq!(
        work_plan_started_status, 200,
        "start H WorkPlan: {work_plan_started}"
    );
    let task_version = task["version"]
        .as_i64()
        .expect("Task version is an integer");
    let job_path = format!("/api/v1/work-plan-tasks/{task_id}/jobs");
    let job_payload = json!({"expected_version":task_version});
    let job_barrier = Arc::new(std::sync::Barrier::new(2));
    let job_barrier_a = job_barrier.clone();
    let job_url_a = core_a.url.clone();
    let job_token_a = owner.token.clone();
    let job_path_a = job_path.clone();
    let job_payload_a = job_payload.clone();
    let job_a = tokio::task::spawn_blocking(move || {
        job_barrier_a.wait();
        core_process_http_post(&job_url_a, &job_path_a, &job_token_a, &job_payload_a)
    });
    let job_barrier_b = job_barrier.clone();
    let job_url_b = core_b.url.clone();
    let job_token_b = owner.token.clone();
    let job_b = tokio::task::spawn_blocking(move || {
        job_barrier_b.wait();
        core_process_http_post(&job_url_b, &job_path, &job_token_b, &job_payload)
    });
    let (job_a, job_b) = tokio::join!(job_a, job_b);
    let (job_status_a, job_a) = job_a.expect("join duplicate Job enqueue A");
    let (job_status_b, job_b) = job_b.expect("join duplicate Job enqueue B");
    assert_eq!(job_status_a, 202, "Core A Job enqueue: {job_a}");
    assert_eq!(job_status_b, 202, "Core B duplicate Job enqueue: {job_b}");
    let job_id = Uuid::parse_str(job_a["job_id"].as_str().unwrap()).unwrap();
    assert_eq!(job_b["job_id"], job_id.to_string());
    let task_job_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM work_plan_task_jobs WHERE tenant_id=$1 AND task_id=$2",
            vec![owner.tenant_id.into(), task_id.into()],
        ))
        .await
        .expect("count duplicate Task Job links")
        .expect("Task Job count row exists")
        .try_get_by("count")
        .expect("decode Task Job count");
    assert_eq!(
        task_job_count, 1,
        "two Core enqueue requests retain one logical Job"
    );

    let (final_job_status, job_result, final_task_status) =
        wait_device_agent_mtu_job(&db, owner.tenant_id, job_id).await;
    assert_eq!(
        final_job_status, "succeeded",
        "the single approved MTU Job must succeed"
    );
    assert_eq!(final_task_status, "succeeded");
    let job_result = job_result.expect("successful MTU Job has a durable result");
    assert_eq!(job_result["operation"], "resource.interface.mtu.set");
    assert_eq!(job_result["outcome"], "apply_verified_readback_pending");
    assert_eq!(job_result["desired_state_verified"], false);
    assert_eq!(job_result["resource_id"], resource_id.to_string());
    assert_eq!(job_result["interface"], interface);
    assert_eq!(job_result["mtu"], desired_mtu);

    let applied_interface = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", interface])
        .output()
        .expect("inspect isolated dummy interface after Apply and Verify");
    assert!(applied_interface.status.success());
    let applied_interface: Value = serde_json::from_slice(&applied_interface.stdout)
        .expect("decode isolated interface after Apply and Verify");
    assert_eq!(applied_interface[0]["mtu"], desired_mtu);

    let convergence_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let final_reconciliation_state = loop {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM resource_reconciliations WHERE tenant_id=$1 AND id=$2",
                vec![owner.tenant_id.into(), reconciliation_id.into()],
            ))
            .await
            .expect("read final Reconciliation state")
            .expect("H Reconciliation remains persisted");
        let status: String = row
            .try_get_by("status")
            .expect("decode Reconciliation state");
        if matches!(
            status.as_str(),
            "converged" | "conflict" | "indeterminate" | "failed"
        ) {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < convergence_deadline,
            "Reconciliation did not reach a terminal verification state, current={status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        final_reconciliation_state, "converged",
        "fresh post-Apply Discovery must verify the Desired MTU"
    );

    let evidence = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job.attempts, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='apply' AND run.status='succeeded')::bigint AS apply_runs, \
                    (SELECT count(*) FROM operation_runs run WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='verify' AND run.status='succeeded')::bigint AS verify_runs, \
                    (SELECT count(*) FROM operation_device_commands command JOIN operation_runs run ON run.tenant_id=command.tenant_id AND run.id=command.run_id WHERE run.tenant_id=job.tenant_id AND run.job_id=job.id AND run.phase='apply' AND command.status='succeeded')::bigint AS apply_commands, \
                    (SELECT count(*) FROM resource_execution_ownerships owner WHERE owner.tenant_id=job.tenant_id AND owner.job_id=job.id) AS remaining_owners, \
                    (SELECT count(*) FROM reconciliation_work_plan_task_bindings binding WHERE binding.tenant_id=job.tenant_id AND binding.reconciliation_id=$3 AND binding.operation_plan_id=$4 AND binding.work_plan_id=$5 AND binding.task_id=$6)::bigint AS immutable_bindings, \
                    (SELECT count(*) FROM event_outbox event WHERE event.tenant_id=job.tenant_id AND event.aggregate_id=job.id)::bigint AS job_outbox_events \
             FROM jobs job WHERE job.tenant_id=$1 AND job.id=$2",
            vec![
                owner.tenant_id.into(),
                job_id.into(),
                reconciliation_id.into(),
                plan_id.into(),
                work_plan_id.into(),
                task_id.into(),
            ],
        ))
        .await
        .expect("inspect persisted H Run, ownership, binding, and Outbox evidence")
        .expect("H Job evidence row exists");
    assert_eq!(evidence.try_get_by::<i16, _>("attempts").unwrap(), 1);
    assert_eq!(evidence.try_get_by::<i64, _>("apply_runs").unwrap(), 1);
    assert_eq!(evidence.try_get_by::<i64, _>("verify_runs").unwrap(), 1);
    assert_eq!(evidence.try_get_by::<i64, _>("apply_commands").unwrap(), 1);
    assert_eq!(
        evidence.try_get_by::<i64, _>("remaining_owners").unwrap(),
        0
    );
    assert_eq!(
        evidence.try_get_by::<i64, _>("immutable_bindings").unwrap(),
        1
    );
    assert!(evidence.try_get_by::<i64, _>("job_outbox_events").unwrap() >= 1);

    eprintln!(
        "Phase 3.3-H single-Resource/two-Core evidence: resource={resource_id}, request={request_id}, reconciliation={reconciliation_id}, plan={plan_id}, work_plan={work_plan_id}, task={task_id}, job={job_id}, attempts=1, apply_runs=1, verify_runs=1, apply_commands=1, post_apply_observation={final_reconciliation_state}, owners=0, job_outbox_events={}",
        evidence.try_get_by::<i64, _>("job_outbox_events").unwrap(),
    );

    agent.process.kill_and_wait();
    core_a.process.kill_and_wait();
    core_b.process.kill_and_wait();
    db.close()
        .await
        .expect("close disposable Phase 3.3-H PostgreSQL database");
}
