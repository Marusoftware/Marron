//! PostgreSQL-backed HTTP integration coverage for the Phase 2 Operations API.
//!
//! Run against a disposable PostgreSQL database with:
//! `MARRON_TEST_DATABASE_URL=... cargo test --locked phase2_operations_http_api_integration -- --ignored --nocapture`

use std::{
    collections::BTreeMap,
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
};

struct Identity {
    tenant_id: Uuid,
    principal_id: Uuid,
    token: String,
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

#[derive(Clone)]
struct FakeOperationsBridge {
    db: sea_orm::DatabaseConnection,
    apply_calls: Arc<AtomicUsize>,
    verify_calls: Arc<AtomicUsize>,
    rollback_calls: Arc<AtomicUsize>,
    apply_gate: Option<Arc<ApplyGate>>,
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
        _tenant_id: Uuid,
        adapter_id: &str,
        _resource_ids: &[Uuid],
        _authorization_ids: &BTreeMap<Uuid, Uuid>,
        _authorization_targets: &BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<CapabilityReport, AdapterError> {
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
        Ok(AdapterVerifyReport {
            verified: true,
            summary: "fake verification succeeded".into(),
            result: json!({"matches_desired_state": true}),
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
        Ok(AdapterExecutionReport {
            adapter_run_id: Some("fake-rollback-run".into()),
            summary: "fake rollback succeeded".into(),
            steps: successful_steps(request),
        })
    }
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

    let (recovery_a, recovery_b) = tokio::join!(
        operations::recover_expired_runs(&db),
        operations::recover_expired_runs(&db),
    );
    assert_eq!(
        recovery_a.expect("first Core recovers expired Operation Run")
            + recovery_b.expect("second Core checks expired Operation Run"),
        1,
        "concurrent Recovery workers must process one Run exactly once"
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
