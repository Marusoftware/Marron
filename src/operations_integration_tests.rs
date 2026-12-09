//! PostgreSQL-backed HTTP integration coverage for the Phase 2 Operations API.
//!
//! Run against a disposable PostgreSQL database with:
//! `MARRON_TEST_DATABASE_URL=... cargo test --locked phase2_operations_http_api_integration -- --ignored --nocapture`

use std::{
    collections::BTreeMap,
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
use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use chrono::Utc;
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
    entities::{local_user, principal, tenant},
    httpapi,
    migration::Migrator,
    operations::adapter::{
        AdapterError, AdapterExecutionReport, AdapterExecutionRequest, AdapterPlan,
        AdapterPlanRequest, AdapterPlanStep, AdapterStepResult, AdapterVerifyReport,
        BackupReference, BackupReport, CapabilityReport, OperationsAdapterBridge, ValidationResult,
    },
    operations::{self, ApprovePlan, CreatePlan, CreateProtection, ExecutePlan, OperationsError},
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
        .max_connections(4)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect independent Operations Recovery process to shared PostgreSQL");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared schema is current before Recovery starts");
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

async fn run_operations_recovery_in_two_processes() -> [usize; 2] {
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
    fs::write(gate_dir.join("go"), "start").expect("release both Recovery processes together");

    for child in &mut children {
        let status = child.wait().expect("wait for independent Recovery process");
        assert!(status.success(), "Recovery subprocess exited with {status}");
    }
    let counts = ["a", "b"].map(|worker_id| {
        fs::read_to_string(gate_dir.join(format!("result-{worker_id}")))
            .expect("read each process Recovery count")
            .parse::<usize>()
            .expect("Recovery count is an integer")
    });
    fs::remove_dir_all(&gate_dir).expect("remove isolated Recovery process coordination directory");
    counts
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

async fn enqueue_operation_job(
    workplans_app: &Router,
    owner: &Identity,
    resource_id: Uuid,
    operation_plan_id: Uuid,
    plan_digest: &str,
    title: &str,
) -> Uuid {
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
    let target = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(target.status(), StatusCode::CREATED);
    let task = request(
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "title":"Execute the approved Operation Plan",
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
        workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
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
    assert!(matches!(
        worker
            .run_once()
            .await
            .expect("execute WorkPlan Job Operations Apply, Verify and failing Rollback"),
        crate::jobs::WorkerTick::Processed { job_id: processed, status: "indeterminate" }
            if processed == job_id
    ));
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

    let guarded_down = Migrator::down(&db, Some(1)).await;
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
        "operations:preview",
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
