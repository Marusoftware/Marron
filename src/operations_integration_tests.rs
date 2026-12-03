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
};
use sea_orm_migration::MigratorTrait;
use serde_json::{Value, json};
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
    });
    let app =
        httpapi::router_with_components(db.clone(), adapters::default_registry(), None, bridge);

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
    assert_eq!(plans["items"].as_array().unwrap().len(), 1);
    assert_eq!(plans["items"][0]["status"], "rolled_back");

    db.close()
        .await
        .expect("close Operations integration database");
}
