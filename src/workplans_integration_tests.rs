//! PostgreSQL-backed integration coverage for Phase 3.2-A WorkPlan Core.
//!
//! Run only against the disposable PostgreSQL instance created by
//! `scripts/test-integration.sh`:
//! `MARRON_TEST_DATABASE_URL=... cargo test --locked phase3_workplan_http_api_integration -- --ignored --nocapture`

use axum::{
    Router,
    body::{Body, to_bytes},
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
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    auth::{self, CreatePolicyRule},
    entities::{local_user, principal, tenant},
    httpapi,
    migration::Migrator,
    workplans_httpapi,
};

struct Identity {
    tenant_id: Uuid,
    principal_id: Uuid,
    token: String,
}

async fn create_identity(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Option<Uuid>,
    label: &str,
) -> Identity {
    let now = Utc::now();
    let tenant_id = match tenant_id {
        Some(id) => id,
        None => {
            let id = Uuid::new_v4();
            tenant::ActiveModel {
                id: Set(id),
                slug: Set(format!("workplans-{label}-{}", Uuid::new_v4().simple())),
                name: Set(format!("WorkPlans {label}")),
                created_at: Set(now),
            }
            .insert(db)
            .await
            .expect("create WorkPlan integration Tenant");
            id
        }
    };
    let principal_id = Uuid::new_v4();
    let principal_model = principal::Model {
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
    .expect("create WorkPlan integration Principal");
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(format!("workplans-{label}-{}", Uuid::new_v4().simple())),
        password_hash: Set("integration-test-session-only".into()),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create WorkPlan integration LocalUser");
    let session = auth::issue_session(db, &principal_model)
        .await
        .expect("issue WorkPlan integration session");
    Identity {
        tenant_id,
        principal_id,
        token: session.access_token,
    }
}

async fn grant_actions(db: &sea_orm::DatabaseConnection, identity: &Identity, actions: &[&str]) {
    for action in actions {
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
    if payload.is_some() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    let body = payload
        .map(|value| Body::from(value.to_string()))
        .unwrap_or_else(Body::empty);
    app.clone()
        .oneshot(builder.body(body).expect("build request"))
        .await
        .expect("run WorkPlan request")
}

async fn json_body(response: Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    serde_json::from_slice(&bytes).expect("parse JSON response")
}

async fn create_task(
    app: &Router,
    token: &str,
    work_plan_id: Uuid,
    expected_version: i64,
    title: &str,
    task_type: &str,
) -> Value {
    let response = request(
        app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(token),
        Some(json!({
            "expected_version": expected_version,
            "title": title,
            "task_type": task_type,
            "ordinal": expected_version,
            "required": true
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    json_body(response).await
}

async fn create_targeted_work_plan(
    app: &Router,
    owner: &Identity,
    resource_id: Uuid,
    title: &str,
) -> (Uuid, i64) {
    let created = request(
        app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":title})),
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let created = json_body(created).await;
    let work_plan_id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();

    let assignment = request(
        app,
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
        app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id,"target_role":"target"})),
    )
    .await;
    assert_eq!(target.status(), StatusCode::CREATED);
    (work_plan_id, 3)
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to the disposable integration PostgreSQL database"]
async fn phase3_workplan_start_and_attempt_guards_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect WorkPlan guard integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all migrations including WorkPlan Attempt guards");

    let owner = create_identity(&db, None, "start-attempt-guards").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:suspend",
            "workplans:resume",
            "workplans:task_start",
        ],
    )
    .await;
    let app = workplans_httpapi::router(db.clone());
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','workplan-start-attempt-guard')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create WorkPlan guard test Resource");

    // No executable Task: no reason and whitespace-only reason both fail. A
    // meaningful reason starts the plan and is present in both history stores.
    let (reason_plan_id, reason_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "start reason required").await;
    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{reason_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":reason_plan_version})),
    )
    .await;
    assert_eq!(planned.status(), StatusCode::OK);
    let planned = json_body(planned).await;
    let no_reason = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{reason_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned["version"]})),
    )
    .await;
    assert_eq!(no_reason.status(), StatusCode::CONFLICT);
    let blank_reason = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{reason_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned["version"],"reason":"  \t\n "})),
    )
    .await;
    assert_eq!(blank_reason.status(), StatusCode::CONFLICT);
    let work_start_reason = "field work coordinated outside the Task list";
    let started = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{reason_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned["version"],"reason":work_start_reason})),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);
    let started = json_body(started).await;
    assert_eq!(started["status"], "in_progress");
    assert!(started["actual_started_at"].as_str().is_some());

    let details = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{reason_plan_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(details.status(), StatusCode::OK);
    let details = json_body(details).await;
    let start_event = details["history"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["event_type"] == "start")
        .expect("start reason exists in WorkPlan event history");
    assert_eq!(start_event["metadata"]["reason"], work_start_reason);
    let audit_count = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='workplans.start' AND metadata #>> '{details,reason}'=$2",
            vec![owner.tenant_id.into(), work_start_reason.into()],
        ))
        .await.unwrap().unwrap()
        .try_get_by::<i64, _>("count").expect("read start reason Audit count");
    assert_eq!(
        audit_count, 1,
        "start reason must be copied into Audit metadata"
    );

    // A runnable Pending Manual Task allows start without a reason. Suspending
    // and resuming must preserve the original actual_started_at timestamp.
    let (manual_plan_id, manual_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "manual task start").await;
    let manual_task = create_task(
        &app,
        &owner.token,
        manual_plan_id,
        manual_plan_version,
        "manual work",
        "manual",
    )
    .await;
    let manual_plan_version = manual_plan_version + 1;
    let planned_manual = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{manual_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":manual_plan_version})),
    )
    .await;
    assert_eq!(planned_manual.status(), StatusCode::OK);
    let planned_manual = json_body(planned_manual).await;
    let started_manual = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{manual_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned_manual["version"]})),
    )
    .await;
    assert_eq!(started_manual.status(), StatusCode::OK);
    let started_manual = json_body(started_manual).await;
    let original_started_at = started_manual["actual_started_at"]
        .as_str()
        .unwrap()
        .to_owned();
    let suspended = request(
        &app, Method::POST, &format!("/api/v1/work-plans/{manual_plan_id}/suspend"),
        Some(&owner.token), Some(json!({"expected_version":started_manual["version"],"reason":"pause before field work"})),
    )
    .await;
    assert_eq!(suspended.status(), StatusCode::OK);
    let suspended = json_body(suspended).await;
    let resumed = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{manual_plan_id}/resume"),
        Some(&owner.token),
        Some(json!({"expected_version":suspended["version"]})),
    )
    .await;
    assert_eq!(resumed.status(), StatusCode::OK);
    let resumed = json_body(resumed).await;
    assert_eq!(resumed["actual_started_at"], original_started_at);
    assert_eq!(manual_task["task_type"], "manual");

    // An Automated-only plan does not count that Task as executable. A reason
    // can still start the WorkPlan for explicitly coordinated manual activity,
    // but the Automated Task execution API remains disabled.
    let (automated_plan_id, automated_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "automated task unavailable").await;
    let automated_task = create_task(
        &app,
        &owner.token,
        automated_plan_id,
        automated_plan_version,
        "automated operation",
        "automated",
    )
    .await;
    let planned_automated = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{automated_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":automated_plan_version + 1})),
    )
    .await;
    assert_eq!(planned_automated.status(), StatusCode::OK);
    let planned_automated = json_body(planned_automated).await;
    let automated_without_reason = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{automated_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned_automated["version"]})),
    )
    .await;
    assert_eq!(automated_without_reason.status(), StatusCode::CONFLICT);
    let started_automated = request(
        &app, Method::POST, &format!("/api/v1/work-plans/{automated_plan_id}/start"),
        Some(&owner.token), Some(json!({"expected_version":planned_automated["version"],"reason":"operator is coordinating this manually"})),
    )
    .await;
    assert_eq!(started_automated.status(), StatusCode::OK);
    let automated_task_id = automated_task["id"].as_str().unwrap();
    let automated_api_attempt = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{automated_task_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(automated_api_attempt.status(), StatusCode::CONFLICT);

    // A Manual Attempt can be inserted at the database boundary. An Automated
    // Attempt is rejected there even when bypassing the HTTP API. Existing
    // running-to-terminal and append-only UPDATE / DELETE constraints remain.
    let (attempt_plan_id, attempt_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "attempt insert guard").await;
    let attempt_manual_task = create_task(
        &app,
        &owner.token,
        attempt_plan_id,
        attempt_plan_version,
        "manual attempt",
        "manual",
    )
    .await;
    let attempt_automated_task = create_task(
        &app,
        &owner.token,
        attempt_plan_id,
        attempt_plan_version + 1,
        "automated attempt",
        "automated",
    )
    .await;
    let planned_attempts = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{attempt_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":attempt_plan_version + 2})),
    )
    .await;
    assert_eq!(planned_attempts.status(), StatusCode::OK);
    let planned_attempts = json_body(planned_attempts).await;
    let started_attempts = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{attempt_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned_attempts["version"]})),
    )
    .await;
    assert_eq!(started_attempts.status(), StatusCode::OK);

    let manual_task_id = Uuid::parse_str(attempt_manual_task["id"].as_str().unwrap()).unwrap();
    let manual_attempt_id = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO work_plan_task_attempts (tenant_id,work_plan_id,task_id,attempt_number,started_by_principal_id) VALUES ($1,$2,$3,1,$4) RETURNING id",
            vec![owner.tenant_id.into(), attempt_plan_id.into(), manual_task_id.into(), owner.principal_id.into()],
        ))
        .await.unwrap().expect("Manual Task Attempt INSERT must succeed")
        .try_get_by::<Uuid, _>("id").expect("read Manual Attempt ID");

    let automated_task_id =
        Uuid::parse_str(attempt_automated_task["id"].as_str().unwrap()).unwrap();
    let automated_insert = db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO work_plan_task_attempts (tenant_id,work_plan_id,task_id,attempt_number,started_by_principal_id) VALUES ($1,$2,$3,1,$4)",
        vec![owner.tenant_id.into(), attempt_plan_id.into(), automated_task_id.into(), owner.principal_id.into()],
    )).await;
    assert!(
        automated_insert.is_err(),
        "Automated Task Attempt INSERT must fail in PostgreSQL"
    );

    let closed_attempt = db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE work_plan_task_attempts SET status='succeeded',finished_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), manual_attempt_id.into()],
    )).await;
    assert!(
        closed_attempt.is_ok(),
        "running Manual Attempt must transition to a terminal state"
    );
    let terminal_update = db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE work_plan_task_attempts SET result_summary='tampered after completion' WHERE tenant_id=$1 AND id=$2",
        vec![owner.tenant_id.into(), manual_attempt_id.into()],
    )).await;
    assert!(
        terminal_update.is_err(),
        "terminal Attempt must reject further UPDATE"
    );
    let terminal_delete = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM work_plan_task_attempts WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), manual_attempt_id.into()],
        ))
        .await;
    assert!(
        terminal_delete.is_err(),
        "Attempt DELETE must remain forbidden"
    );

    db.close()
        .await
        .expect("close WorkPlan guard integration database");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to the disposable integration PostgreSQL database"]
async fn phase3_workplan_http_api_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect WorkPlan integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all Marron migrations including Phase 3.2-A");

    const ACTIONS: &[&str] = &[
        "workplans:read",
        "workplans:write",
        "workplans:assign",
        "workplans:plan",
        "workplans:start",
        "workplans:suspend",
        "workplans:resume",
        "workplans:fail",
        "workplans:cancel",
        "workplans:complete",
        "workplans:complete_override",
        "workplans:task_start",
        "workplans:task_complete",
        "workplans:task_verify",
        "workplans:task_skip",
        "workplans:task_skip_required",
        "workplans:task_skip_required_approve",
        "workplans:task_reopen",
        "workplans:task_resolve",
        "workplans:progress",
    ];
    let owner = create_identity(&db, None, "owner").await;
    let approver = create_identity(&db, Some(owner.tenant_id), "approver").await;
    let same_tenant_without_policy = create_identity(&db, Some(owner.tenant_id), "no-policy").await;
    let other_tenant = create_identity(&db, None, "other-tenant").await;
    grant_actions(&db, &owner, ACTIONS).await;
    grant_actions(&db, &approver, ACTIONS).await;
    grant_actions(&db, &other_tenant, &["workplans:read"]).await;

    let app = workplans_httpapi::router(db.clone());
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','workplan-test-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create WorkPlan test Resource");

    let work_plan_request_id = Uuid::new_v4();
    let create_work_plan_payload = json!({
        "client_request_id":work_plan_request_id,
        "title":"Phase 3.2-A integration",
        "description":"Lifecycle, dependency, attempt and progress coverage",
        "progress_mode":"hybrid"
    });
    let response = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(create_work_plan_payload.clone()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = json_body(response).await;
    let work_plan_id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    assert_eq!(created["status"], "draft");
    assert_eq!(created["version"], 1);
    let duplicate = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(create_work_plan_payload.clone()),
    )
    .await;
    assert_eq!(duplicate.status(), StatusCode::CREATED);
    let duplicate = json_body(duplicate).await;
    assert_eq!(duplicate["id"], created["id"]);
    assert_eq!(duplicate["version"], created["version"]);
    let mismatched_duplicate = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({
            "client_request_id":work_plan_request_id,
            "title":"different payload",
            "progress_mode":"hybrid"
        })),
    )
    .await;
    assert_eq!(mismatched_duplicate.status(), StatusCode::CONFLICT);

    let denied = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}"),
        Some(&same_tenant_without_policy.token),
        None,
    )
    .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let isolated = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}"),
        Some(&other_tenant.token),
        None,
    )
    .await;
    assert_eq!(isolated.status(), StatusCode::NOT_FOUND);

    let response = request(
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
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({
            "expected_version":2,
            "resource_id":resource_id,
            "target_role":"target"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let task_request_id = Uuid::new_v4();
    let task_payload = json!({
        "client_request_id":task_request_id,
        "expected_version":3,
        "title":"prepare",
        "task_type":"manual",
        "ordinal":3,
        "required":true
    });
    let task_a_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(task_payload.clone()),
    )
    .await;
    assert_eq!(task_a_response.status(), StatusCode::CREATED);
    let task_a = json_body(task_a_response).await;
    let task_a_duplicate = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(task_payload),
    )
    .await;
    assert_eq!(task_a_duplicate.status(), StatusCode::CREATED);
    let task_a_duplicate = json_body(task_a_duplicate).await;
    assert_eq!(task_a_duplicate["id"], task_a["id"]);
    let task_a_mismatch = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "client_request_id":task_request_id,
            "expected_version":3,
            "title":"different task",
            "task_type":"manual",
            "ordinal":3,
            "required":true
        })),
    )
    .await;
    assert_eq!(task_a_mismatch.status(), StatusCode::CONFLICT);
    let task_b = create_task(&app, &owner.token, work_plan_id, 4, "configure", "manual").await;
    let task_d = create_task(&app, &owner.token, work_plan_id, 5, "retryable", "manual").await;
    let task_e = create_task(&app, &owner.token, work_plan_id, 6, "uncertain", "manual").await;
    let verify_task = create_task(
        &app,
        &owner.token,
        work_plan_id,
        7,
        "verify change",
        "verification",
    )
    .await;
    let task_a_id = Uuid::parse_str(task_a["id"].as_str().unwrap()).unwrap();
    let task_b_id = Uuid::parse_str(task_b["id"].as_str().unwrap()).unwrap();
    let task_d_id = Uuid::parse_str(task_d["id"].as_str().unwrap()).unwrap();
    let task_e_id = Uuid::parse_str(task_e["id"].as_str().unwrap()).unwrap();
    let verify_task_id = Uuid::parse_str(verify_task["id"].as_str().unwrap()).unwrap();

    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_b_id}/dependencies"),
        Some(&owner.token),
        Some(json!({
            "expected_version":8,
            "predecessor_task_id":task_a_id,
            "allow_skipped_predecessor":false
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let cycle = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/dependencies"),
        Some(&owner.token),
        Some(json!({
            "expected_version":9,
            "predecessor_task_id":task_b_id
        })),
    )
    .await;
    assert_eq!(cycle.status(), StatusCode::CONFLICT);

    let listed = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        None,
    )
    .await;
    let listed = json_body(listed).await;
    assert_eq!(listed["items"].as_array().unwrap().len(), 5);
    assert_eq!(
        listed["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["id"] == task_b_id.to_string())
            .unwrap()["blocked"],
        true
    );
    let listed_page = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks?limit=2&offset=1"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(listed_page.status(), StatusCode::OK);
    let listed_page = json_body(listed_page).await;
    assert_eq!(listed_page["items"].as_array().unwrap().len(), 2);
    assert_eq!(listed_page["limit"], 2);
    assert_eq!(listed_page["offset"], 1);

    let stale_version = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":8})),
    )
    .await;
    assert_eq!(stale_version.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":9})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let planned = json_body(response).await;
    assert_eq!(planned["status"], "planned");
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned["version"]})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let started = json_body(response).await;
    assert_eq!(started["status"], "in_progress");

    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/progress"),
        Some(&owner.token),
        Some(json!({
            "expected_version":started["version"],
            "value":35,
            "reason":"on-site work estimate"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let progress_plan = json_body(response).await;
    assert_eq!(progress_plan["manual_progress"], 35);

    let blocked = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_b_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(blocked.status(), StatusCode::CONFLICT);

    let start_a = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(start_a.status(), StatusCode::CREATED);
    let attempt_a = json_body(start_a).await;
    let attempt_a_id = attempt_a["id"].as_str().unwrap().to_owned();
    let completed_a = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"outcome":"succeeded","result_summary":"prepared","result":{}})),
    )
    .await;
    assert_eq!(completed_a.status(), StatusCode::OK);

    let evidence = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/attempts/{attempt_a_id}/evidence"),
        Some(&owner.token),
        Some(json!({"evidence_kind":"external_uri","external_uri":"https://example.invalid/proof","label":"pre-change evidence"})),
    )
    .await;
    assert_eq!(evidence.status(), StatusCode::CREATED);
    let evidence = json_body(evidence).await;
    assert_eq!(evidence["evidence_kind"], "external_uri");
    let second_evidence = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/attempts/{attempt_a_id}/evidence"),
        Some(&owner.token),
        Some(json!({"evidence_kind":"external_uri","external_uri":"https://example.invalid/proof-2","label":"post-change evidence"})),
    )
    .await;
    assert_eq!(second_evidence.status(), StatusCode::CREATED);
    let evidence_page = request(
        &app,
        Method::GET,
        &format!(
            "/api/v1/work-plan-tasks/{task_a_id}/attempts/{attempt_a_id}/evidence?limit=1&offset=1"
        ),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(evidence_page.status(), StatusCode::OK);
    let evidence_page = json_body(evidence_page).await;
    assert_eq!(evidence_page["items"].as_array().unwrap().len(), 1);
    assert_eq!(evidence_page["limit"], 1);
    assert_eq!(evidence_page["offset"], 1);
    let wrong_task_evidence = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_b_id}/attempts/{attempt_a_id}/evidence"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(wrong_task_evidence.status(), StatusCode::NOT_FOUND);

    let start_b = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_b_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(start_b.status(), StatusCode::CREATED);
    let completed_b = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_b_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"outcome":"succeeded","result_summary":"configured","result":{}})),
    )
    .await;
    assert_eq!(completed_b.status(), StatusCode::OK);

    let start_d = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_d_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(start_d.status(), StatusCode::CREATED);
    let failed_d = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_d_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"outcome":"failed","result_summary":"first attempt failed","result":{}})),
    )
    .await;
    assert_eq!(failed_d.status(), StatusCode::OK);
    let retry_d = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_d_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":3,"reason":"retry after correcting prerequisite"})),
    )
    .await;
    assert_eq!(retry_d.status(), StatusCode::CREATED);
    let retry_d = json_body(retry_d).await;
    assert_eq!(retry_d["attempt_number"], 2);
    let completed_d = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_d_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":5,"outcome":"succeeded","result_summary":"retry succeeded","result":{}})),
    )
    .await;
    assert_eq!(completed_d.status(), StatusCode::OK);
    let attempts_d = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_d_id}/attempts"),
        Some(&owner.token),
        None,
    )
    .await;
    let attempts_d = json_body(attempts_d).await;
    assert_eq!(attempts_d["items"].as_array().unwrap().len(), 2);
    assert_eq!(attempts_d["items"][0]["status"], "failed");
    assert_eq!(attempts_d["items"][1]["status"], "succeeded");
    let attempts_page = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_d_id}/attempts?limit=1&offset=1"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(attempts_page.status(), StatusCode::OK);
    let attempts_page = json_body(attempts_page).await;
    assert_eq!(attempts_page["items"].as_array().unwrap().len(), 1);
    assert_eq!(attempts_page["items"][0]["status"], "succeeded");

    let start_e = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_e_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(start_e.status(), StatusCode::CREATED);
    let attempt_e = json_body(start_e).await;
    let attempt_e_id = attempt_e["id"].as_str().unwrap().to_owned();
    let indeterminate = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_e_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"outcome":"indeterminate","result_summary":"result not confirmed","result":{}})),
    )
    .await;
    assert_eq!(indeterminate.status(), StatusCode::OK);
    let indeterminate_task = json_body(indeterminate).await;
    assert_eq!(indeterminate_task["status"], "indeterminate");
    let resolved = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_e_id}/resolve"),
        Some(&owner.token),
        Some(json!({
            "expected_version":indeterminate_task["version"],
            "attempt_id":attempt_e_id,
            "outcome":"not_applied",
            "reason":"checked device state; the change was not applied"
        })),
    )
    .await;
    assert_eq!(resolved.status(), StatusCode::OK);
    let resolved = json_body(resolved).await;
    assert_eq!(resolved["status"], "pending");
    let start_e_retry = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_e_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":resolved["version"]})),
    )
    .await;
    assert_eq!(start_e_retry.status(), StatusCode::CREATED);
    let start_e_retry = json_body(start_e_retry).await;
    assert_eq!(start_e_retry["attempt_number"], 2);
    let completed_e = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_e_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":5,"outcome":"succeeded","result_summary":"checked and applied","result":{}})),
    )
    .await;
    assert_eq!(completed_e.status(), StatusCode::OK);
    let attempts_e = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_e_id}/attempts"),
        Some(&owner.token),
        None,
    )
    .await;
    let attempts_e = json_body(attempts_e).await;
    assert_eq!(attempts_e["items"][0]["status"], "indeterminate");
    assert_eq!(attempts_e["items"][1]["status"], "succeeded");

    let verification_skip = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{verify_task_id}/skip"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"reason":"cannot skip verification"})),
    )
    .await;
    assert_eq!(verification_skip.status(), StatusCode::CONFLICT);

    let work_plan = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}?limit=2&offset=1"),
        Some(&owner.token),
        None,
    )
    .await;
    let work_plan = json_body(work_plan).await;
    assert_eq!(work_plan["tasks"].as_array().unwrap().len(), 2);
    assert_eq!(work_plan["task_page"]["limit"], 2);
    assert_eq!(work_plan["task_page"]["offset"], 1);
    assert_eq!(work_plan["status"], "verification");
    assert_eq!(work_plan["progress"]["task_progress"], 80);
    assert_eq!(work_plan["progress"]["manual_progress"], 35);
    assert!(
        work_plan["history"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["event_type"] == "verification_started")
    );

    let reopen_manual_task = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/reopen"),
        Some(&owner.token),
        Some(json!({
            "expected_version":3,
            "reason":"additional change discovered during verification"
        })),
    )
    .await;
    assert_eq!(reopen_manual_task.status(), StatusCode::OK);
    assert_eq!(json_body(reopen_manual_task).await["status"], "pending");
    let reopened_plan = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(json_body(reopened_plan).await["status"], "in_progress");
    let restart_manual_task = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(restart_manual_task.status(), StatusCode::CREATED);
    let recomplete_manual_task = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_a_id}/complete"),
        Some(&owner.token),
        Some(json!({
            "expected_version":5,
            "outcome":"succeeded",
            "result_summary":"rechecked during verification",
            "result":{}
        })),
    )
    .await;
    assert_eq!(recomplete_manual_task.status(), StatusCode::OK);
    let reverified_plan = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    let reverified_plan = json_body(reverified_plan).await;
    assert_eq!(reverified_plan["status"], "verification");
    assert!(
        reverified_plan["history"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["event_type"] == "verification_reopened")
    );

    let start_verify = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{verify_task_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(start_verify.status(), StatusCode::CREATED);
    let verify_complete = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{verify_task_id}/verify"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"outcome":"succeeded","result_summary":"verified","result":{}})),
    )
    .await;
    assert_eq!(verify_complete.status(), StatusCode::OK);
    let before_complete = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    let before_complete = json_body(before_complete).await;
    assert_eq!(before_complete["progress"]["task_progress"], 100);
    let completed = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/complete"),
        Some(&owner.token),
        Some(json!({
            "expected_version":before_complete["version"],
            "result_summary":"all work and verification completed"
        })),
    )
    .await;
    assert_eq!(completed.status(), StatusCode::OK);
    let completed = json_body(completed).await;
    assert_eq!(completed["status"], "completed");

    // Required skip is a distinct two-person decision, then an independently
    // audited Completion Exception is needed to satisfy the WorkPlan gate.
    let skip_plan_response = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Required skip decision","progress_mode":"tasks"})),
    )
    .await;
    assert_eq!(skip_plan_response.status(), StatusCode::CREATED);
    let skip_plan = json_body(skip_plan_response).await;
    let skip_plan_id = Uuid::parse_str(skip_plan["id"].as_str().unwrap()).unwrap();
    let assign = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(assign.status(), StatusCode::CREATED);
    let target = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id})),
    )
    .await;
    assert_eq!(target.status(), StatusCode::CREATED);
    let required_task = create_task(
        &app,
        &owner.token,
        skip_plan_id,
        3,
        "waived required step",
        "manual",
    )
    .await;
    let required_task_id = Uuid::parse_str(required_task["id"].as_str().unwrap()).unwrap();
    let optional_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":4,
            "title":"optional follow-up",
            "ordinal":5,
            "required":false
        })),
    )
    .await;
    assert_eq!(optional_response.status(), StatusCode::CREATED);
    let optional_task = json_body(optional_response).await;
    let optional_task_id = Uuid::parse_str(optional_task["id"].as_str().unwrap()).unwrap();
    let optional_skip = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{optional_task_id}/skip"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"reason":"optional work outside this window"})),
    )
    .await;
    assert_eq!(optional_skip.status(), StatusCode::OK);
    assert_eq!(json_body(optional_skip).await["status"], "skipped");
    let skip_request = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{required_task_id}/skip-requests"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"reason":"not required for this execution window"})),
    )
    .await;
    assert_eq!(skip_request.status(), StatusCode::CREATED);
    let skip_request = json_body(skip_request).await;
    let skip_request_id = Uuid::parse_str(skip_request["id"].as_str().unwrap()).unwrap();
    let prerequisite_task = create_task(
        &app,
        &owner.token,
        skip_plan_id,
        7,
        "resolve required skip prerequisite",
        "manual",
    )
    .await;
    let prerequisite_task_id = Uuid::parse_str(prerequisite_task["id"].as_str().unwrap()).unwrap();
    let add_skip_dependency = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{required_task_id}/dependencies"),
        Some(&owner.token),
        Some(json!({
            "expected_version":8,
            "predecessor_task_id":prerequisite_task_id
        })),
    )
    .await;
    assert_eq!(add_skip_dependency.status(), StatusCode::NO_CONTENT);
    let self_approval = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-skip-requests/{skip_request_id}/decision"),
        Some(&owner.token),
        Some(json!({"decision":"approved"})),
    )
    .await;
    assert_eq!(self_approval.status(), StatusCode::CONFLICT);
    let blocked_approval = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-skip-requests/{skip_request_id}/decision"),
        Some(&approver.token),
        Some(json!({"decision":"approved","reason":"must wait for prerequisite"})),
    )
    .await;
    assert_eq!(blocked_approval.status(), StatusCode::CONFLICT);

    let plan_skip = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":9})),
    )
    .await;
    assert_eq!(plan_skip.status(), StatusCode::OK);
    let plan_skip = json_body(plan_skip).await;
    let start_skip = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":plan_skip["version"]})),
    )
    .await;
    assert_eq!(start_skip.status(), StatusCode::OK);

    let start_prerequisite = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{prerequisite_task_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(start_prerequisite.status(), StatusCode::CREATED);
    let complete_prerequisite = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{prerequisite_task_id}/complete"),
        Some(&owner.token),
        Some(json!({
            "expected_version":2,
            "outcome":"succeeded",
            "result_summary":"prerequisite resolved",
            "result":{}
        })),
    )
    .await;
    assert_eq!(complete_prerequisite.status(), StatusCode::OK);

    let approved = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-skip-requests/{skip_request_id}/decision"),
        Some(&approver.token),
        Some(json!({"decision":"approved","reason":"approved after prerequisite completion"})),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::CREATED);
    let approved = json_body(approved).await;
    assert_eq!(approved["decision"], "approved");

    let current_skip_plan = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{skip_plan_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(current_skip_plan.status(), StatusCode::OK);
    let current_skip_plan = json_body(current_skip_plan).await;
    let exception = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/completion-exceptions"),
        Some(&approver.token),
        Some(json!({
            "expected_version":current_skip_plan["version"],
            "task_ids":[required_task_id],
            "reason":"approved waiver for this plan"
        })),
    )
    .await;
    assert_eq!(exception.status(), StatusCode::OK);
    let exception = json_body(exception).await;
    let completed_skip = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{skip_plan_id}/complete-override"),
        Some(&approver.token),
        Some(json!({
            "expected_version":exception["version"],
            "result_summary":"completed with an approved exception",
            "task_ids":[required_task_id],
            "reason":"the previously approved exception remains in force"
        })),
    )
    .await;
    assert_eq!(completed_skip.status(), StatusCode::OK);
    let completed_skip = json_body(completed_skip).await;
    assert_eq!(completed_skip["status"], "completed");

    let cancel_plan_response = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Running task cancellation guard"})),
    )
    .await;
    assert_eq!(cancel_plan_response.status(), StatusCode::CREATED);
    let cancel_plan = json_body(cancel_plan_response).await;
    let cancel_plan_id = Uuid::parse_str(cancel_plan["id"].as_str().unwrap()).unwrap();
    let cancel_assignment = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{cancel_plan_id}/assignments"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"principal_id":owner.principal_id,"assignment_kind":"responsible"})),
    )
    .await;
    assert_eq!(cancel_assignment.status(), StatusCode::CREATED);
    let cancel_target = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{cancel_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"resource_id":resource_id})),
    )
    .await;
    assert_eq!(cancel_target.status(), StatusCode::CREATED);
    let cancel_task = create_task(
        &app,
        &owner.token,
        cancel_plan_id,
        3,
        "running task",
        "manual",
    )
    .await;
    let cancel_task_id = Uuid::parse_str(cancel_task["id"].as_str().unwrap()).unwrap();
    let planned_cancel = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{cancel_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(planned_cancel.status(), StatusCode::OK);
    let planned_cancel = json_body(planned_cancel).await;
    let started_cancel = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{cancel_plan_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":planned_cancel["version"]})),
    )
    .await;
    assert_eq!(started_cancel.status(), StatusCode::OK);
    let started_cancel = json_body(started_cancel).await;
    let started_cancel_version = started_cancel["version"]
        .as_i64()
        .expect("started WorkPlan version is an integer");
    let started_cancel_task = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{cancel_task_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(started_cancel_task.status(), StatusCode::CREATED);
    let running_cancel = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{cancel_plan_id}/cancel"),
        Some(&owner.token),
        Some(json!({"expected_version":started_cancel_version + 1})),
    )
    .await;
    assert_eq!(running_cancel.status(), StatusCode::CONFLICT);
    let finish_cancel_task = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{cancel_task_id}/complete"),
        Some(&owner.token),
        Some(json!({"expected_version":2,"outcome":"cancelled","result_summary":"stopped safely","result":{}})),
    )
    .await;
    assert_eq!(finish_cancel_task.status(), StatusCode::OK);
    let cancelled = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{cancel_plan_id}/cancel"),
        Some(&owner.token),
        Some(json!({"expected_version":started_cancel_version + 2})),
    )
    .await;
    assert_eq!(cancelled.status(), StatusCode::OK);
    assert_eq!(json_body(cancelled).await["status"], "cancelled");

    // Resource-scoped Policy is conjunctive across every WorkPlan target.
    // A scoped Allow on one target must not authorize access to another.
    let second_resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','workplan-test-resource-2')",
        vec![second_resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create second WorkPlan test Resource");
    let scoped_plan_response = request(
        &app,
        Method::POST,
        "/api/v1/work-plans",
        Some(&owner.token),
        Some(json!({"title":"Multi-resource Policy check"})),
    )
    .await;
    assert_eq!(scoped_plan_response.status(), StatusCode::CREATED);
    let scoped_plan = json_body(scoped_plan_response).await;
    let scoped_plan_id = Uuid::parse_str(scoped_plan["id"].as_str().unwrap()).unwrap();
    let first_target = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_plan_id}/targets"),
        Some(&owner.token),
        Some(json!({"expected_version":1,"resource_id":resource_id})),
    )
    .await;
    assert_eq!(first_target.status(), StatusCode::CREATED);

    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: same_tenant_without_policy.principal_id,
            resource_id: Some(resource_id),
            action: "workplans:write".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("grant target-scoped WorkPlan write on the first Resource");
    let denied_target = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_plan_id}/targets"),
        Some(&same_tenant_without_policy.token),
        Some(json!({"expected_version":2,"resource_id":second_resource_id})),
    )
    .await;
    assert_eq!(denied_target.status(), StatusCode::FORBIDDEN);

    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: same_tenant_without_policy.principal_id,
            resource_id: Some(second_resource_id),
            action: "workplans:write".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("grant target-scoped WorkPlan write on the second Resource");
    let second_target = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{scoped_plan_id}/targets"),
        Some(&same_tenant_without_policy.token),
        Some(json!({"expected_version":2,"resource_id":second_resource_id})),
    )
    .await;
    assert_eq!(second_target.status(), StatusCode::CREATED);

    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: same_tenant_without_policy.principal_id,
            resource_id: Some(resource_id),
            action: "workplans:read".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("grant target-scoped WorkPlan read on the first Resource");
    let partial_read = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{scoped_plan_id}"),
        Some(&same_tenant_without_policy.token),
        None,
    )
    .await;
    assert_eq!(partial_read.status(), StatusCode::FORBIDDEN);

    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: same_tenant_without_policy.principal_id,
            resource_id: Some(second_resource_id),
            action: "workplans:read".into(),
            effect: "allow".into(),
        },
    )
    .await
    .expect("grant target-scoped WorkPlan read on the second Resource");
    let both_reads = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{scoped_plan_id}"),
        Some(&same_tenant_without_policy.token),
        None,
    )
    .await;
    assert_eq!(both_reads.status(), StatusCode::OK);

    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: same_tenant_without_policy.principal_id,
            resource_id: Some(second_resource_id),
            action: "workplans:read".into(),
            effect: "deny".into(),
        },
    )
    .await
    .expect("deny WorkPlan read on the second Resource");
    let denied_by_one_target = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{scoped_plan_id}"),
        Some(&same_tenant_without_policy.token),
        None,
    )
    .await;
    assert_eq!(denied_by_one_target.status(), StatusCode::FORBIDDEN);
    let tenant_collection_without_tenant_policy = request(
        &app,
        Method::GET,
        "/api/v1/work-plans",
        Some(&same_tenant_without_policy.token),
        None,
    )
    .await;
    assert_eq!(
        tenant_collection_without_tenant_policy.status(),
        StatusCode::FORBIDDEN
    );

    let audit_count = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type LIKE 'workplans.%'",
            vec![owner.tenant_id.into()],
        ))
        .await
        .expect("read WorkPlan audit count")
        .expect("audit aggregate row")
        .try_get_by::<i64, _>("count")
        .expect("read audit count");
    assert!(
        audit_count >= 20,
        "expected transactional WorkPlan Audit records"
    );

    let applied_migrations = Migrator::get_applied_migrations(&db)
        .await
        .expect("read migration history before checking WorkPlan rollback protection");
    let workplan_and_later_steps = applied_migrations
        .iter()
        .filter(|migration| migration.name() >= "m20261204_000018_phase3_workplans")
        .count();
    let down_is_blocked = Migrator::down(&db, Some(workplan_and_later_steps as u32)).await;
    assert!(
        down_is_blocked.is_err(),
        "Down must refuse while WorkPlan data exists"
    );
    let schema_remains = db
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='work_plans'".to_owned(),
        ))
        .await
        .expect("inspect WorkPlan schema after refused Down")
        .is_some();
    assert!(
        schema_remains,
        "a refused Down must leave schema and data intact"
    );
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to the disposable integration PostgreSQL database"]
async fn phase3_workplan_migration_up_down_up_is_safe() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let base_db = Database::connect(database_url.clone())
        .await
        .expect("connect migration integration database");
    let schema = format!("workplan_migration_{}", Uuid::new_v4().simple());
    base_db
        .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
        .await
        .expect("create isolated migration test schema");

    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(1)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let scoped_db = Database::connect(options)
        .await
        .expect("connect isolated migration test schema");
    scoped_db
        .execute_unprepared(&format!("SET search_path TO {schema}, public"))
        .await
        .expect("select isolated migration schema");

    Migrator::up(&scoped_db, None)
        .await
        .expect("migrate isolated schema up");
    let applied = Migrator::get_applied_migrations(&scoped_db)
        .await
        .expect("read isolated migration history");
    let workplan_and_later_steps = applied
        .iter()
        .filter(|migration| migration.name() >= "m20261204_000018_phase3_workplans")
        .count();
    Migrator::down(&scoped_db, Some(workplan_and_later_steps as u32))
        .await
        .expect("empty Protection and WorkPlan migrations can roll back safely");
    let removed = scoped_db
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='work_plans'".to_owned(),
        ))
        .await
        .expect("check empty migration Down")
        .is_none();
    assert!(removed, "Down removes the empty Phase 3.2-A schema");

    Migrator::up(&scoped_db, None)
        .await
        .expect("migrate isolated schema up after Down");
    let restored = scoped_db
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='work_plans'".to_owned(),
        ))
        .await
        .expect("check migration Up after Down")
        .is_some();
    assert!(restored, "Up restores the Phase 3.2-A schema after Down");

    scoped_db
        .close()
        .await
        .expect("close isolated migration connection");
    base_db
        .execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .expect("remove isolated migration test schema");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to the disposable integration PostgreSQL database"]
async fn phase3_workplan_protection_owners_http_api_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect WorkPlan Protection integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all Marron migrations including Protection Multi-owner Registry");

    let owner = create_identity(&db, None, "protection-owners").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:protection",
            "operations:protect",
            "operations:read",
        ],
    )
    .await;
    let workplans_app = workplans_httpapi::router(db.clone());
    let operations_app = httpapi::router(db.clone());
    let resource_one = Uuid::new_v4();
    let resource_two = Uuid::new_v4();
    for (id, name) in [
        (resource_one, "shared-resource-one"),
        (resource_two, "shared-resource-two"),
    ] {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![id.into(), owner.tenant_id.into(), name.into()],
        ))
        .await
        .expect("create WorkPlan Protection test Resource");
    }

    // WorkPlan A owns Requests on two Resources, while WorkPlan B independently
    // owns another Request on the first Resource.
    let (plan_a, plan_a_version) =
        create_targeted_work_plan(&workplans_app, &owner, resource_one, "Protection owner A").await;
    let add_second_target = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/targets"),
        Some(&owner.token),
        Some(json!({
            "expected_version":plan_a_version,
            "resource_id":resource_two,
            "target_role":"target"
        })),
    )
    .await;
    assert_eq!(add_second_target.status(), StatusCode::CREATED);
    let (plan_b, plan_b_version) =
        create_targeted_work_plan(&workplans_app, &owner, resource_one, "Protection owner B").await;

    for (work_plan_id, version) in [(plan_a, plan_a_version + 1), (plan_b, plan_b_version)] {
        let planned = request(
            &workplans_app,
            Method::POST,
            &format!("/api/v1/work-plans/{work_plan_id}/plan"),
            Some(&owner.token),
            Some(json!({"expected_version":version})),
        )
        .await;
        assert_eq!(planned.status(), StatusCode::OK);
        let planned = json_body(planned).await;
        assert_eq!(planned["status"], "planned");
        let planned_version = planned["version"].as_i64().unwrap();
        let started = request(
            &workplans_app,
            Method::POST,
            &format!("/api/v1/work-plans/{work_plan_id}/start"),
            Some(&owner.token),
            Some(json!({"expected_version":planned_version,"reason":"manual field work starts"})),
        )
        .await;
        assert_eq!(started.status(), StatusCode::OK);
        assert_eq!(json_body(started).await["status"], "in_progress");
    }

    let create_request = |resource_id: Uuid, reason: &'static str| {
        json!({
            "resource_id":resource_id,
            "protection_kind":"human_work",
            "reason":reason
        })
    };
    let created_a1 = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests"),
        Some(&owner.token),
        Some(create_request(resource_one, "WorkPlan A field work")),
    )
    .await;
    assert_eq!(created_a1.status(), StatusCode::CREATED);
    let request_a1 = json_body(created_a1).await;
    let request_a1_id = Uuid::parse_str(request_a1["id"].as_str().unwrap()).unwrap();
    assert_eq!(request_a1["status"], "pending_activation");
    assert_eq!(request_a1["owner_kind"], "work_plan");
    assert_eq!(request_a1["owner_work_plan_id"], plan_a.to_string());

    let created_a2 = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests"),
        Some(&owner.token),
        Some(create_request(resource_two, "WorkPlan A second target")),
    )
    .await;
    assert_eq!(created_a2.status(), StatusCode::CREATED);
    let request_a2 = json_body(created_a2).await;
    let request_a2_id = Uuid::parse_str(request_a2["id"].as_str().unwrap()).unwrap();

    let created_b1 = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_b}/protection-requests"),
        Some(&owner.token),
        Some(create_request(resource_one, "WorkPlan B independent work")),
    )
    .await;
    assert_eq!(created_b1.status(), StatusCode::CREATED);
    let request_b1 = json_body(created_b1).await;
    let request_b1_id = Uuid::parse_str(request_b1["id"].as_str().unwrap()).unwrap();
    assert_ne!(request_a1_id, request_b1_id);
    assert_eq!(request_b1["owner_work_plan_id"], plan_b.to_string());

    let premature_activation = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests/{request_a1_id}/activate"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        premature_activation.status(),
        StatusCode::CONFLICT,
        "pending WorkPlan Requests cannot become effective until all Core instances have crossed the DB compatibility barrier"
    );

    db.execute_unprepared(
        "UPDATE protection_migration_control SET authority='requests' WHERE singleton=true",
    )
    .await
    .expect("switch test Tenant to Request authority after its single Core instance is current");
    for (work_plan_id, request_id) in [
        (plan_a, request_a1_id),
        (plan_a, request_a2_id),
        (plan_b, request_b1_id),
    ] {
        let activated = request(
            &workplans_app,
            Method::POST,
            &format!("/api/v1/work-plans/{work_plan_id}/protection-requests/{request_id}/activate"),
            Some(&owner.token),
            None,
        )
        .await;
        assert_eq!(activated.status(), StatusCode::OK);
        assert_eq!(json_body(activated).await["status"], "active");
    }

    let released_a1 = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests/{request_a1_id}/release"),
        Some(&owner.token),
        Some(json!({"reason":"WorkPlan A completed its first Resource work"})),
    )
    .await;
    assert_eq!(released_a1.status(), StatusCode::NO_CONTENT);

    // Generic Resource DELETE cannot release a Request owned by a WorkPlan.
    let generic_release = request(
        &operations_app,
        Method::DELETE,
        &format!("/api/v1/operations/protections/{request_a2_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(generic_release.status(), StatusCode::CONFLICT);

    let effective_one =
        crate::protection::evaluate_action(&db, owner.tenant_id, resource_one, "operations:apply")
            .await
            .expect("evaluate shared Resource Protection after releasing WorkPlan A owner");
    assert_eq!(effective_one.effect, "deny");
    assert_eq!(effective_one.contributions.len(), 1);
    assert_eq!(effective_one.contributions[0].request_id, request_b1_id);
    assert_eq!(effective_one.contributions[0].owner_id, plan_b);

    // WorkPlan A explicitly retains only its remaining Request. That close-out
    // does not release WorkPlan B's Request on the shared Resource.
    let close_out_a = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests/close-out"),
        Some(&owner.token),
        Some(json!({
            "reason":"WorkPlan A hand-off reviewed",
            "requests":[{"request_id":request_a2_id,"decision":"retain"}]
        })),
    )
    .await;
    assert_eq!(close_out_a.status(), StatusCode::OK);
    assert_eq!(json_body(close_out_a).await["closed_out"], 1);

    let list_a = request(
        &workplans_app,
        Method::GET,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(list_a.status(), StatusCode::OK);
    let list_a = json_body(list_a).await;
    let owner_a_requests = list_a["items"].as_array().unwrap();
    assert_eq!(owner_a_requests.len(), 2);
    assert!(
        owner_a_requests
            .iter()
            .any(|item| item["id"] == request_a1_id.to_string() && item["status"] == "released")
    );
    assert!(
        owner_a_requests
            .iter()
            .any(|item| item["id"] == request_a2_id.to_string() && item["status"] == "active")
    );

    // A retain decision is append-only history, not a terminal close-out. The
    // same Request can be reviewed again and later released explicitly.
    let repeated_retain = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests/close-out"),
        Some(&owner.token),
        Some(json!({
            "reason":"WorkPlan A retained the active Request for an additional hand-off period",
            "requests":[{"request_id":request_a2_id,"decision":"retain"}]
        })),
    )
    .await;
    assert_eq!(repeated_retain.status(), StatusCode::OK);
    assert_eq!(json_body(repeated_retain).await["closed_out"], 1);

    let release_retained = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_a}/protection-requests/close-out"),
        Some(&owner.token),
        Some(json!({
            "reason":"WorkPlan A no longer needs Resource protection",
            "requests":[{"request_id":request_a2_id,"decision":"release"}]
        })),
    )
    .await;
    assert_eq!(release_retained.status(), StatusCode::OK);
    assert_eq!(json_body(release_retained).await["closed_out"], 1);
    let released_a2 =
        crate::protection::get_work_plan_request(&db, owner.tenant_id, plan_a, request_a2_id)
            .await
            .expect("read final WorkPlan Protection close-out")
            .expect("retained WorkPlan Protection Request remains in history");
    assert_eq!(released_a2.status, "released");

    let released_b1 = request(
        &workplans_app,
        Method::POST,
        &format!("/api/v1/work-plans/{plan_b}/protection-requests/{request_b1_id}/release"),
        Some(&owner.token),
        Some(json!({"reason":"WorkPlan B finished its Resource work"})),
    )
    .await;
    assert_eq!(released_b1.status(), StatusCode::NO_CONTENT);
    let effective_one_after_b =
        crate::protection::evaluate_action(&db, owner.tenant_id, resource_one, "operations:apply")
            .await
            .expect("evaluate Resource after both independent owners closed their Requests");
    assert_eq!(effective_one_after_b.effect, "allow");
    assert!(effective_one_after_b.contributions.is_empty());

    let closeout_audit_count: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='workplans.protection_request_closed_out' AND metadata->>'work_plan_id'=$2",
            vec![owner.tenant_id.into(), plan_a.to_string().into()],
        ))
        .await
        .expect("read WorkPlan Protection close-out Audit count")
        .expect("close-out Audit aggregate row")
        .try_get_by("count")
        .expect("read close-out Audit count");
    assert_eq!(closeout_audit_count, 3);

    db.close()
        .await
        .expect("close WorkPlan Protection integration database");
}

#[derive(Clone)]
struct FailBeforeEffectOnce {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    resource_id: Uuid,
    db: sea_orm::DatabaseConnection,
    resource_lock_was_infinite: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl crate::jobs::JobHandler for FailBeforeEffectOnce {
    async fn execute(
        &self,
        context: crate::jobs::JobContext,
        _payload: Value,
    ) -> Result<Value, crate::jobs::JobHandlerError> {
        use std::sync::atomic::Ordering;

        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            // A failure before the external-effect marker is known safe and
            // can be explicitly retried as a new Task execution.
            return Err(crate::jobs::JobHandlerError::Failed(
                crate::jobs::JobExecutionError::new(
                    "fixture_pre_effect_failure",
                    "integration fixture failed before the external boundary",
                    false,
                ),
            ));
        }
        match context.begin_external_operation().await {
            Err(crate::jobs::JobsError::Invalid(
                "WorkPlan Jobs with Resource targets must use begin_external_operation_for_resources",
            )) => {}
            _ => {
                return Err(crate::jobs::JobHandlerError::Failed(
                    crate::jobs::JobExecutionError::new(
                        "fixture_generic_boundary_not_rejected",
                        "generic external-operation boundary was not rejected for a Resource-targeted WorkPlan Job",
                        false,
                    ),
                ));
            }
        }
        context
            .begin_external_operation_for_resources(&[self.resource_id])
            .await
            .map_err(|error| {
                crate::jobs::JobHandlerError::Failed(crate::jobs::JobExecutionError::new(
                    "fixture_resource_guard",
                    error.to_string(),
                    false,
                ))
            })?;
        let lock = self
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT (lease_expires_at='infinity'::timestamptz) AS fenced FROM job_resource_locks WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3",
                vec![context.lease().tenant_id.into(), self.resource_id.into(), context.lease().job_id.into()],
            ))
            .await
            .map_err(|error| {
                crate::jobs::JobHandlerError::Failed(crate::jobs::JobExecutionError::new(
                    "fixture_resource_lock_read",
                    error.to_string(),
                    false,
                ))
            })?;
        let fenced = lock
            .as_ref()
            .and_then(|row| row.try_get_by::<bool, _>("fenced").ok())
            .unwrap_or(false);
        self.resource_lock_was_infinite
            .store(fenced, Ordering::SeqCst);
        if !fenced {
            return Err(crate::jobs::JobHandlerError::Failed(
                crate::jobs::JobExecutionError::new(
                    "fixture_resource_lock_not_fenced",
                    "Resource lease was not retained independently of the Worker lease",
                    false,
                ),
            ));
        }
        Ok(json!({"applied":true,"call":call+1}))
    }
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to the disposable integration PostgreSQL database"]
async fn phase3_workplan_automated_job_lifecycle_integration() {
    use std::{sync::Arc, sync::atomic::AtomicUsize, time::Duration};

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect WorkPlan Job integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all migrations including WorkPlan Job integration");

    let owner = create_identity(&db, None, "automated-job-lifecycle").await;
    grant_actions(
        &db,
        &owner,
        &[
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
        ],
    )
    .await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','workplan-automated-job-lifecycle')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create WorkPlan Job test Resource");

    let calls = Arc::new(AtomicUsize::new(0));
    let resource_lock_was_infinite = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registry = crate::jobs::JobRegistry::new();
    registry
        .register(
            "general",
            crate::jobs::JobRetrySafety::NonReplayable,
            FailBeforeEffectOnce {
                calls: calls.clone(),
                resource_id,
                db: db.clone(),
                resource_lock_was_infinite: resource_lock_was_infinite.clone(),
            },
        )
        .expect("register Task Job handler");

    let app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let (work_plan_id, work_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "automated Job lifecycle").await;
    let task = create_task(
        &app,
        &owner.token,
        work_plan_id,
        work_plan_version,
        "automated action",
        "automated",
    )
    .await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let verification_task = create_task(
        &app,
        &owner.token,
        work_plan_id,
        work_plan_version + 1,
        "human verification",
        "verification",
    )
    .await;
    let verification_task_id = Uuid::parse_str(verification_task["id"].as_str().unwrap()).unwrap();
    let optional_task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version+2,
            "title":"optional automated action",
            "task_type":"automated",
            "task_kind":"general",
            "ordinal":work_plan_version+2,
            "required":false
        })),
    )
    .await;
    assert_eq!(optional_task_response.status(), StatusCode::CREATED);
    let optional_task = json_body(optional_task_response).await;
    let optional_task_id = Uuid::parse_str(optional_task["id"].as_str().unwrap()).unwrap();

    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version+3})),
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
            "reason":"run the automated Task through the Job worker"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    let enqueue = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueue.status(), StatusCode::ACCEPTED);
    let enqueue = json_body(enqueue).await;
    let first_job_id = Uuid::parse_str(enqueue["job_id"].as_str().unwrap()).unwrap();
    assert_eq!(enqueue["execution_number"], 1);
    assert_eq!(enqueue["status"], "queued");

    // A duplicate start request returns the original immutable link / Job.
    let repeated = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(repeated.status(), StatusCode::ACCEPTED);
    let repeated = json_body(repeated).await;
    assert_eq!(repeated["job_id"], enqueue["job_id"]);

    let optional_enqueue = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{optional_task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":optional_task["version"]})),
    )
    .await;
    assert_eq!(optional_enqueue.status(), StatusCode::ACCEPTED);
    let optional_enqueue = json_body(optional_enqueue).await;
    let optional_job_id = Uuid::parse_str(optional_enqueue["job_id"].as_str().unwrap()).unwrap();
    let cancelled = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{optional_task_id}/jobs/{optional_job_id}/cancel"),
        Some(&owner.token),
        Some(json!({"reason":"optional work is no longer needed"})),
    )
    .await;
    assert_eq!(cancelled.status(), StatusCode::OK);
    assert_eq!(
        json_body(cancelled).await["outcome"],
        "cancelled_before_start"
    );

    let worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("create WorkPlan Task Job worker");
    assert!(matches!(
        worker
            .run_once()
            .await
            .expect("first execution fails before external effect"),
        crate::jobs::WorkerTick::Processed {
            status: "failed",
            ..
        }
    ));
    while crate::workplan_jobs::process_next_job_event(&db)
        .await
        .expect("project first Job lifecycle events")
    {}

    let optional_task_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{optional_task_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(optional_task_response.status(), StatusCode::OK);
    assert_eq!(
        json_body(optional_task_response).await["status"],
        "cancelled"
    );

    let failed_task_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(failed_task_response.status(), StatusCode::OK);
    let failed_task = json_body(failed_task_response).await;
    assert_eq!(failed_task["status"], "failed");

    // Known pre-effect failure gets a new Task execution number. The next
    // handler call crosses the atomic Resource / Protection boundary.
    let retry = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs/retry"),
        Some(&owner.token),
        Some(json!({
            "expected_version":failed_task["version"],
            "reason":"retry after confirming the first attempt made no change"
        })),
    )
    .await;
    assert_eq!(retry.status(), StatusCode::ACCEPTED);
    let retry = json_body(retry).await;
    let second_job_id = Uuid::parse_str(retry["job_id"].as_str().unwrap()).unwrap();
    assert_ne!(first_job_id, second_job_id);
    assert_eq!(retry["execution_number"], 2);

    assert!(matches!(
        worker.run_once().await.expect("second execution succeeds"),
        crate::jobs::WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));
    assert!(
        resource_lock_was_infinite.load(std::sync::atomic::Ordering::SeqCst),
        "Resource lease must remain fenced independently of the Worker lease after the external-effect marker commits"
    );

    // Simulate at-least-once delivery after the projection transaction commits
    // but before acknowledgement. Replaying the same immutable event must hit
    // the existing consumer receipt and skip all projection side effects.
    let first_delivery = crate::jobs::claim_job_outbox_event(&db, Duration::from_secs(30))
        .await
        .expect("claim first delivery before acknowledgement")
        .expect("a Task-linked Job event is pending");
    crate::workplan_jobs::project_job_event(&db, &first_delivery)
        .await
        .expect("commit first delivery projection");
    let first_projection_version = crate::workplans::get_task(&db, owner.tenant_id, task_id)
        .await
        .expect("load Task after first delivery")
        .version;
    crate::workplan_jobs::project_job_event(&db, &first_delivery)
        .await
        .expect("duplicate delivery is suppressed by the consumer receipt");
    let delivery_lease = crate::jobs::OutboxLease {
        event_id: first_delivery.id,
        tenant_id: first_delivery.tenant_id,
        lease_owner: first_delivery.lease_owner,
        generation: first_delivery.generation,
        lease_until: first_delivery.lease_until,
    };
    assert!(
        crate::jobs::acknowledge_outbox_event(&db, &delivery_lease)
            .await
            .expect("acknowledge delivery after duplicate receipt check")
    );
    let duplicate_projection_version = crate::workplans::get_task(&db, owner.tenant_id, task_id)
        .await
        .expect("load Task after duplicate delivery")
        .version;
    assert_eq!(
        duplicate_projection_version, first_projection_version,
        "duplicate delivery must not repeat the Task projection"
    );

    while crate::workplan_jobs::process_next_job_event(&db)
        .await
        .expect("project second Job lifecycle events")
    {}

    let jobs_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(jobs_response.status(), StatusCode::OK);
    let jobs = json_body(jobs_response).await;
    assert_eq!(jobs["items"].as_array().unwrap().len(), 2);
    assert_eq!(jobs["items"][0]["job_id"], second_job_id.to_string());
    assert_eq!(jobs["items"][0]["status"], "succeeded");
    assert_eq!(jobs["items"][1]["job_id"], first_job_id.to_string());
    assert_eq!(jobs["items"][1]["status"], "failed");

    let attempts_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs/{second_job_id}/attempts"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(attempts_response.status(), StatusCode::OK);
    assert_eq!(
        json_body(attempts_response).await["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let events_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs/{second_job_id}/events"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(events_response.status(), StatusCode::OK);
    let events = json_body(events_response).await;
    let event_types = events["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["event_type"].as_str())
        .collect::<Vec<_>>();
    assert!(event_types.contains(&"job.queued"));
    assert!(event_types.contains(&"job.started"));
    assert!(event_types.contains(&"job.succeeded"));

    let resolutions_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs/{second_job_id}/resolutions"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(resolutions_response.status(), StatusCode::OK);
    assert!(
        json_body(resolutions_response).await["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let optional_jobs_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{optional_task_id}/jobs"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(optional_jobs_response.status(), StatusCode::OK);
    let optional_jobs = json_body(optional_jobs_response).await;
    assert_eq!(
        optional_jobs["items"][0]["job_id"],
        optional_job_id.to_string()
    );
    assert_eq!(optional_jobs["items"][0]["status"], "cancelled");

    // A different Tenant cannot enumerate another Tenant's Task Job history.
    let foreign = create_identity(&db, None, "foreign-job-reader").await;
    let foreign_read = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&foreign.token),
        None,
    )
    .await;
    assert_eq!(foreign_read.status(), StatusCode::NOT_FOUND);

    let completed_task_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{task_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    let completed_task = json_body(completed_task_response).await;
    assert_eq!(completed_task["status"], "succeeded");

    let projection_attribution = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT actor_principal_id IS NULL AS is_system,metadata->>'requested_by_principal_id' AS requested_by FROM work_plan_events WHERE tenant_id=$1 AND work_plan_id=$2 AND object_kind='task' AND object_id=$3 AND event_type='automated_task_job_state_projected' ORDER BY created_at DESC LIMIT 1",
            vec![owner.tenant_id.into(), work_plan_id.into(), task_id.into()],
        ))
        .await
        .expect("query projection event attribution")
        .expect("projection event exists");
    assert!(
        projection_attribution
            .try_get_by::<bool, _>("is_system")
            .expect("decode projection event actor"),
        "projection history must identify the system as the actor"
    );
    assert_eq!(
        projection_attribution
            .try_get_by::<String, _>("requested_by")
            .expect("decode original Job requester"),
        owner.principal_id.to_string(),
        "projection history must retain the original Job requester"
    );

    let plan_response = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plans/{work_plan_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(plan_response.status(), StatusCode::OK);
    assert_eq!(json_body(plan_response).await["status"], "verification");

    // Automated Job success advances the WorkPlan to Verification, but the
    // separate human Verification Task remains an explicit operation.
    let verification_start = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{verification_task_id}/start"),
        Some(&owner.token),
        Some(json!({"expected_version":verification_task["version"]})),
    )
    .await;
    assert_eq!(verification_start.status(), StatusCode::CREATED);
    let verification_running = request(
        &app,
        Method::GET,
        &format!("/api/v1/work-plan-tasks/{verification_task_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    let verification_running = json_body(verification_running).await;
    assert_eq!(verification_running["status"], "running");
    let verification_complete = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{verification_task_id}/verify"),
        Some(&owner.token),
        Some(json!({
            "expected_version":verification_running["version"],
            "outcome":"succeeded",
            "result_summary":"Human verification completed",
            "result":{"confirmed":true}
        })),
    )
    .await;
    assert_eq!(verification_complete.status(), StatusCode::OK);
    assert_eq!(
        json_body(verification_complete).await["status"],
        "succeeded"
    );

    let active_lock: (bool,) = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM job_resource_locks WHERE tenant_id=$1 AND resource_id=$2) AS exists",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("query Job Resource lock")
        .expect("read Job Resource lock result")
        .try_get_by::<bool, _>("exists")
        .map(|exists| (exists,))
        .expect("decode Job Resource lock state");
    assert!(
        !active_lock.0,
        "successful Job must release its Resource lease"
    );

    let stable_version = completed_task["version"].as_i64().unwrap();
    assert!(
        !crate::workplan_jobs::process_next_job_event(&db)
            .await
            .expect("projection outbox is drained"),
        "projection worker must have no duplicate Task events"
    );
    let stable_task = crate::workplans::get_task(&db, owner.tenant_id, task_id)
        .await
        .expect("load stable Task projection");
    assert_eq!(stable_task.version, stable_version);
}

#[derive(Clone)]
struct StateCollectionBridge {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl crate::operations::adapter::OperationsAdapterBridge for StateCollectionBridge {
    async fn get_capabilities(
        &self,
        _tenant_id: Uuid,
        adapter_id: &str,
        _resource_ids: &[Uuid],
        _authorization_ids: &std::collections::BTreeMap<Uuid, Uuid>,
        _authorization_targets: &std::collections::BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<
        crate::operations::adapter::CapabilityReport,
        crate::operations::adapter::AdapterError,
    > {
        Ok(crate::operations::adapter::CapabilityReport {
            adapter_id: adapter_id.to_owned(),
            capabilities: vec!["state.read".into()],
        })
    }

    async fn get_state(
        &self,
        _tenant_id: Uuid,
        _adapter_id: &str,
        _resource_id: Uuid,
        _authorization_ids: &std::collections::BTreeMap<Uuid, Uuid>,
        _authorization_targets: &std::collections::BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<Value, crate::operations::adapter::AdapterError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(json!({"link_state":"up","mtu":1500}))
    }

    async fn plan(
        &self,
        _request: crate::operations::adapter::AdapterPlanRequest,
    ) -> Result<crate::operations::adapter::AdapterPlan, crate::operations::adapter::AdapterError>
    {
        Err(crate::operations::adapter::AdapterError::Unsupported(
            "not used by state collection".into(),
        ))
    }

    async fn backup_config(
        &self,
        _request: &crate::operations::adapter::AdapterExecutionRequest,
    ) -> Result<crate::operations::adapter::BackupReport, crate::operations::adapter::AdapterError>
    {
        Err(crate::operations::adapter::AdapterError::Unsupported(
            "not used by state collection".into(),
        ))
    }

    async fn apply(
        &self,
        _request: &crate::operations::adapter::AdapterExecutionRequest,
    ) -> Result<
        crate::operations::adapter::AdapterExecutionReport,
        crate::operations::adapter::AdapterError,
    > {
        Err(crate::operations::adapter::AdapterError::Unsupported(
            "not used by state collection".into(),
        ))
    }

    async fn verify(
        &self,
        _request: &crate::operations::adapter::AdapterExecutionRequest,
    ) -> Result<
        crate::operations::adapter::AdapterVerifyReport,
        crate::operations::adapter::AdapterError,
    > {
        Err(crate::operations::adapter::AdapterError::Unsupported(
            "not used by state collection".into(),
        ))
    }

    async fn rollback(
        &self,
        _request: &crate::operations::adapter::AdapterExecutionRequest,
    ) -> Result<
        crate::operations::adapter::AdapterExecutionReport,
        crate::operations::adapter::AdapterError,
    > {
        Err(crate::operations::adapter::AdapterError::Unsupported(
            "not used by state collection".into(),
        ))
    }
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to the disposable integration PostgreSQL database"]
async fn phase3_workplan_production_state_collect_handler_integration() {
    use std::{sync::atomic::Ordering, time::Duration};

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable integration PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect production Job handler integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply migrations including WorkPlan Job integration");

    let owner = create_identity(&db, None, "production-state-collect").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:task_start",
            "jobs:read",
            "jobs:execute",
        ],
    )
    .await;
    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','production-state-collect-handler')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create state collection Resource");

    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let bridge: std::sync::Arc<dyn crate::operations::adapter::OperationsAdapterBridge> =
        std::sync::Arc::new(StateCollectionBridge {
            calls: calls.clone(),
        });
    let mut registry = crate::jobs::JobRegistry::new();
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register production state collection handler");
    assert!(registry.supports_kind(crate::job_handlers::RESOURCE_STATE_COLLECT_KIND));
    assert!(!registry.supports_kind("unregistered.future.kind"));

    let app = workplans_httpapi::router_with_registry(db.clone(), registry.clone());
    let (work_plan_id, work_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "production state collection").await;
    let create_task = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version,
            "title":"collect Resource state",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":1,
            "task_payload":{
                "adapter_id":"test-adapter",
                "target":{"interface":"br0"}
            }
        })),
    )
    .await;
    assert_eq!(create_task.status(), StatusCode::CREATED);
    let task = json_body(create_task).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let denied_task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version+1,
            "title":"collect state after Policy revocation",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":2,
            "task_payload":{
                "adapter_id":"test-adapter",
                "target":{"interface":"br0"}
            }
        })),
    )
    .await;
    assert_eq!(denied_task_response.status(), StatusCode::CREATED);
    let denied_task = json_body(denied_task_response).await;
    let denied_task_id = Uuid::parse_str(denied_task["id"].as_str().unwrap()).unwrap();

    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version+2})),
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
            "reason":"capture the current state through the production Job handler"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    let enqueue = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueue.status(), StatusCode::ACCEPTED);
    let enqueue = json_body(enqueue).await;
    let job_id = Uuid::parse_str(enqueue["job_id"].as_str().unwrap()).unwrap();

    let worker =
        crate::jobs::JobWorker::new(db.clone(), registry, crate::jobs::WorkerConfig::default())
            .expect("construct production Job Worker");
    assert!(matches!(
        worker.run_once().await.expect("execute state collection"),
        crate::jobs::WorkerTick::Processed {
            status: "succeeded",
            ..
        }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
        .await
        .expect("read completed Job")
        .expect("Job exists in the requesting Tenant");
    assert_eq!(job.retry_safety.as_deref(), Some("idempotent"));
    assert_eq!(job.status, "succeeded");
    assert_eq!(job.result.as_ref().unwrap()["observed_state"]["mtu"], 1500);
    assert_eq!(
        job.result.as_ref().unwrap()["resource_id"],
        resource_id.to_string()
    );

    let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("read immutable Job Attempt evidence");
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, "succeeded");
    assert!(attempts[0].external_started_at.is_some());
    assert_eq!(
        attempts[0].result.as_ref().unwrap()["observed_state"]["link_state"],
        "up"
    );

    while crate::workplan_jobs::process_next_job_event(&db)
        .await
        .expect("project Job event into the Task")
    {}
    let completed_task = crate::workplans::get_task(&db, owner.tenant_id, task_id)
        .await
        .expect("read projected Task state");
    assert_eq!(completed_task.status, "succeeded");
    let task_events =
        crate::workplan_jobs::list_task_job_events(&db, owner.tenant_id, task_id, job_id)
            .await
            .expect("read Job lifecycle events");
    assert!(
        task_events
            .iter()
            .any(|event| event.event_type == "job.succeeded")
    );
    let projection_audit_count = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='workplans.automated_task_job_state_projected' AND metadata->>'job_id'=$2",
            vec![owner.tenant_id.into(), job_id.to_string().into()],
        ))
        .await
        .expect("query Task projection Audit")
        .expect("read Task projection Audit aggregate")
        .try_get_by::<i64, _>("count")
        .expect("decode Task projection Audit count");
    assert_eq!(projection_audit_count, 1);
    assert!(matches!(
        worker
            .run_once()
            .await
            .expect("completed Job is not dispatched twice"),
        crate::jobs::WorkerTick::Idle
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let denied_enqueue = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{denied_task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":denied_task["version"]})),
    )
    .await;
    assert_eq!(denied_enqueue.status(), StatusCode::ACCEPTED);
    let denied_enqueue = json_body(denied_enqueue).await;
    let denied_job_id = Uuid::parse_str(denied_enqueue["job_id"].as_str().unwrap()).unwrap();
    auth::create_policy_rule(
        &db,
        owner.tenant_id,
        CreatePolicyRule {
            principal_id: owner.principal_id,
            resource_id: Some(resource_id),
            action: "jobs:execute".into(),
            effect: "deny".into(),
        },
    )
    .await
    .expect("add Resource-scoped execution denial after enqueue");

    assert!(matches!(
        worker
            .run_once()
            .await
            .expect("Policy denial fails before Adapter call"),
        crate::jobs::WorkerTick::Processed {
            status: "failed",
            ..
        }
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "Policy denial must occur before the Adapter call"
    );
    let denied_job = crate::jobs::get_job(&db, owner.tenant_id, denied_job_id)
        .await
        .expect("read denied Job")
        .expect("denied Job exists");
    assert_eq!(denied_job.status, "failed");
    let denied_attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, denied_job_id, 10)
        .await
        .expect("read denied Job Attempt");
    assert_eq!(denied_attempts.len(), 1);
    assert!(denied_attempts[0].external_started_at.is_none());

    db.close()
        .await
        .expect("close production Job handler integration database");
}

/// Exercise the production Core Job Worker loops in separate full Core
/// processes. The test only enqueues a read-only state collection against an
/// intentionally unregistered Adapter ID, so the production handler must fail
/// closed without contacting a device. Run via scripts/test-core-processes.sh.
#[tokio::test]
#[ignore = "requires two real Marron Core processes sharing the disposable PostgreSQL database"]
async fn phase3_d2_real_core_processes_claim_shared_job_once() {
    use std::time::{Duration, Instant};

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core-process test database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect shared Core-process test PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared Core-process schema is current");

    let owner = create_identity(&db, None, "real-core-worker-race").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:task_start",
            "jobs:read",
            "jobs:execute",
        ],
    )
    .await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','real-core-worker-race')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the isolated WorkPlan Resource");

    // The router is used only to create a valid WorkPlan / Job. The two
    // separately running marron-core executables own all Worker execution.
    let mut registry = crate::jobs::JobRegistry::new();
    let bridge: std::sync::Arc<dyn crate::operations::adapter::OperationsAdapterBridge> =
        std::sync::Arc::new(crate::operations::adapter::UnavailableOperationsAdapterBridge);
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register the same read-only production Job kind used by Core");
    let app = workplans_httpapi::router_with_registry(db.clone(), registry);
    let (work_plan_id, work_plan_version) = create_targeted_work_plan(
        &app,
        &owner,
        resource_id,
        "full Core process Job claim race",
    )
    .await;

    let task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version,
            "title":"read-only state collection with no registered device Adapter",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":1,
            "task_payload":{
                "adapter_id":"missing-core-process-test-adapter",
                "target":{"test_only":true}
            }
        })),
    )
    .await;
    assert_eq!(task_response.status(), StatusCode::CREATED);
    let task = json_body(task_response).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version+1})),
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
            "reason":"verify one Job claim across independently running Core processes"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    let enqueued = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    let job_id = Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap();

    // The production Worker polls every two seconds. Wait for its terminal
    // AdapterUnavailable result; any actual Adapter or device call is
    // impossible because the selected ID is deliberately not registered.
    let deadline = Instant::now() + Duration::from_secs(20);
    let completed = loop {
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
            .await
            .expect("read Job while the Core Workers race")
            .expect("enqueued Job remains present");
        if matches!(
            job.status.as_str(),
            "failed" | "succeeded" | "indeterminate"
        ) {
            break job;
        }
        assert!(
            Instant::now() < deadline,
            "neither Core Worker completed the queued Job; last status was {}",
            job.status
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    assert_eq!(
        completed.status, "indeterminate",
        "the committed external boundary must retain uncertainty"
    );
    assert_eq!(completed.attempts, 1, "the shared Job must have one claim");
    assert_eq!(
        completed.last_error_code.as_deref(),
        Some("external_outcome_unknown")
    );
    // Give both Core poll loops another turn. An Indeterminate Job must not
    // be reclaimed or dispatched again without explicit human resolution.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let stable_job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
        .await
        .expect("re-read Job after another pair of Worker polls")
        .expect("Indeterminate Job remains present");
    assert_eq!(stable_job.status, "indeterminate");
    assert_eq!(
        stable_job.attempts, 1,
        "Indeterminate work must not be replayed"
    );
    let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("read process-worker Attempt evidence");
    assert_eq!(
        attempts.len(),
        1,
        "two Core processes must not create duplicate Attempts"
    );
    assert_eq!(attempts[0].status, "indeterminate");
    assert!(
        attempts[0].external_started_at.is_some(),
        "the external-boundary marker must be durable before Adapter dispatch"
    );
    assert_eq!(
        attempts[0].error_code.as_deref(),
        Some("external_outcome_unknown")
    );

    let owners = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='job' AND job_id=$3 AND state='indeterminate' AND lease_expires_at='infinity'::timestamptz",
            vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
        ))
        .await
        .expect("query Resource Execution Ownership after terminal Job failure")
        .expect("read ownership count")
        .try_get_by::<i64, _>("count")
        .expect("decode ownership count");
    assert_eq!(
        owners, 1,
        "the external-boundary marker must leave the owner Indeterminate until human resolution"
    );
}

/// Hold the shared Resource row until both real Core Worker loops have claimed
/// distinct production Jobs and are waiting at the same Resource lock. After
/// releasing it, exactly one Job may cross the external boundary; the other
/// must fail before its marker. The deliberately missing Adapter ID makes any
/// device operation impossible. Run via scripts/test-core-processes.sh.
#[tokio::test]
#[ignore = "requires two real Marron Core processes sharing the disposable PostgreSQL database"]
async fn phase3_d2_full_core_distinct_jobs_compete_for_one_resource_across_processes() {
    use std::time::{Duration, Instant};

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core-process test database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect shared Core-process test PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared Core-process schema is current");

    let owner = create_identity(&db, None, "full-core-distinct-job-contention").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:task_start",
            "jobs:read",
            "jobs:execute",
        ],
    )
    .await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','full-core-distinct-job-contention')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the shared Resource targeted by both production Jobs");

    // This router validates and enqueues the real production task kind. The
    // separate Core processes perform all Job claims and Handler execution.
    let mut registry = crate::jobs::JobRegistry::new();
    let bridge: std::sync::Arc<dyn crate::operations::adapter::OperationsAdapterBridge> =
        std::sync::Arc::new(crate::operations::adapter::UnavailableOperationsAdapterBridge);
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register production read-only Job handler for enqueue validation");
    let app = workplans_httpapi::router_with_registry(db.clone(), registry);

    let mut task_bindings = Vec::new();
    for index in 0..2 {
        let (work_plan_id, work_plan_version) = create_targeted_work_plan(
            &app,
            &owner,
            resource_id,
            &format!("distinct production Job {index} against one Resource"),
        )
        .await;
        let task_response = request(
            &app,
            Method::POST,
            &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
            Some(&owner.token),
            Some(json!({
                "expected_version":work_plan_version,
                "title":format!("read-only Resource state collection {index}"),
                "task_type":"automated",
                "task_kind":"resource.state.collect",
                "ordinal":1,
                "task_payload":{
                    "adapter_id":"missing-full-core-contention-test-adapter",
                    "target":{"test_only":true,"case":index}
                }
            })),
        )
        .await;
        assert_eq!(task_response.status(), StatusCode::CREATED);
        let task = json_body(task_response).await;
        let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
        let task_version = task["version"].clone();

        let planned = request(
            &app,
            Method::POST,
            &format!("/api/v1/work-plans/{work_plan_id}/plan"),
            Some(&owner.token),
            Some(json!({"expected_version":work_plan_version + 1})),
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
                "reason":"exercise two production Job IDs across two live Core processes"
            })),
        )
        .await;
        assert_eq!(started.status(), StatusCode::OK);
        task_bindings.push((task_id, task_version));
    }

    // Keep both production Workers at the Resource row lock. A Core's Worker
    // loop runs one Job at a time, so two simultaneously claimed Jobs waiting
    // here prove that both live Core processes are processing separate Jobs.
    let resource_locker = db
        .begin()
        .await
        .expect("begin deterministic Resource acquisition gate");
    let locked_resource = resource_locker
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("lock shared Resource until both Core Workers reach acquisition");
    assert!(locked_resource.is_some());
    let resource_locker_pid: i32 = resource_locker
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT pg_backend_pid() AS pid".to_owned(),
        ))
        .await
        .expect("identify the PostgreSQL backend holding the test Resource lock")
        .expect("Resource lock backend PID row")
        .try_get_by("pid")
        .expect("read Resource lock backend PID");

    let mut job_ids = Vec::new();
    for (task_id, task_version) in task_bindings {
        let enqueued = request(
            &app,
            Method::POST,
            &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
            Some(&owner.token),
            Some(json!({"expected_version":task_version})),
        )
        .await;
        assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
        let enqueued = json_body(enqueued).await;
        job_ids.push(Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap());
    }
    assert_ne!(job_ids[0], job_ids[1]);

    let deadline = Instant::now() + Duration::from_secs(35);
    let mut both_workers_waiting = false;
    let mut last_running = 0_i64;
    let mut last_waiters = 0_i64;
    while Instant::now() < deadline {
        let running: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM jobs WHERE tenant_id=$1 AND id=ANY($2) AND status='running' AND lease_owner IS NOT NULL",
                vec![owner.tenant_id.into(), job_ids.clone().into()],
            ))
            .await
            .expect("inspect distinct Job claims while Resource is locked")
            .expect("running Job count row")
            .try_get_by("count")
            .expect("decode running Job count");
        let waiters: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "WITH RECURSIVE wait_chain(waiter_pid,blocking_pid,depth,visited) AS ( \
                   SELECT activity.pid,blocker.pid,1,ARRAY[activity.pid,blocker.pid] \
                   FROM pg_stat_activity activity \
                   CROSS JOIN LATERAL unnest(pg_blocking_pids(activity.pid)) AS blocker(pid) \
                   WHERE activity.datname=current_database() AND activity.pid<>pg_backend_pid() \
                     AND activity.state='active' AND activity.wait_event_type='Lock' \
                     AND activity.query ILIKE '%FROM resources%' AND activity.query ILIKE '%FOR UPDATE%' \
                   UNION ALL \
                   SELECT chain.waiter_pid,next_blocker.pid,chain.depth+1,chain.visited||next_blocker.pid \
                   FROM wait_chain chain \
                   CROSS JOIN LATERAL unnest(pg_blocking_pids(chain.blocking_pid)) AS next_blocker(pid) \
                   WHERE chain.depth<8 AND NOT next_blocker.pid=ANY(chain.visited) \
                 ) \
                 SELECT count(DISTINCT waiter_pid)::bigint AS count FROM wait_chain WHERE blocking_pid=$1",
                vec![resource_locker_pid.into()],
            ))
            .await
            .expect("inspect Core Worker queries blocked by the test Resource lock")
            .expect("Resource lock waiter count row")
            .try_get_by("count")
            .expect("decode Resource lock waiter count");
        last_running = running;
        last_waiters = waiters;
        if running == 2 && waiters >= 2 {
            both_workers_waiting = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        both_workers_waiting,
        "both distinct production Jobs must be claimed by the two Core loops and wait on the shared Resource lock (running={last_running}, waiters={last_waiters}, blocker_pid={resource_locker_pid})"
    );

    resource_locker
        .commit()
        .await
        .expect("release shared Resource after both Core Workers are waiting");

    let deadline = Instant::now() + Duration::from_secs(30);
    let completed = loop {
        let first = crate::jobs::get_job(&db, owner.tenant_id, job_ids[0])
            .await
            .expect("read first production Job result")
            .expect("first production Job remains present");
        let second = crate::jobs::get_job(&db, owner.tenant_id, job_ids[1])
            .await
            .expect("read second production Job result")
            .expect("second production Job remains present");
        if matches!(first.status.as_str(), "failed" | "indeterminate")
            && matches!(second.status.as_str(), "failed" | "indeterminate")
        {
            break [first, second];
        }
        assert!(
            Instant::now() < deadline,
            "both Core Workers must finish after Resource arbitration; statuses were {} and {}",
            first.status,
            second.status
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    let winners = completed
        .iter()
        .filter(|job| job.status == "indeterminate")
        .collect::<Vec<_>>();
    let losers = completed
        .iter()
        .filter(|job| job.status == "failed")
        .collect::<Vec<_>>();
    assert_eq!(
        winners.len(),
        1,
        "exactly one Job may cross the external boundary"
    );
    assert_eq!(
        losers.len(),
        1,
        "the competing Job must fail before that boundary"
    );
    let winning_job_id = winners[0].id;
    let losing_job_id = losers[0].id;
    for job in &completed {
        let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job.id, 10)
            .await
            .expect("read each production Job Attempt");
        assert_eq!(
            attempts.len(),
            job.attempts as usize,
            "the Job attempt counter must match its durable Attempt history"
        );
        assert_eq!(attempts[0].status, job.status);
        if job.id == winning_job_id {
            assert_eq!(
                attempts.len(),
                1,
                "a Job with an unknown external outcome must not be replayed"
            );
            assert!(attempts[0].external_started_at.is_some());
            assert_eq!(
                attempts[0].error_code.as_deref(),
                Some("external_outcome_unknown")
            );
        } else {
            assert!(
                attempts
                    .iter()
                    .all(|attempt| attempt.external_started_at.is_none()),
                "the competing read-only Job must remain before its external boundary"
            );
            assert!(
                attempts
                    .iter()
                    .all(|attempt| attempt.retry_safety == "idempotent"),
                "retries while waiting for a Resource are permitted only for the read-only idempotent handler"
            );
        }
    }

    let owners = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT job_id,owner_kind,state,lease_expires_at='infinity'::timestamptz AS infinite \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect final shared Resource owner");
    assert_eq!(
        owners.len(),
        1,
        "the shared Resource may have one owner only"
    );
    assert_eq!(
        owners[0].try_get_by::<Uuid, _>("job_id").unwrap(),
        winning_job_id
    );
    assert_eq!(
        owners[0].try_get_by::<String, _>("owner_kind").unwrap(),
        "job"
    );
    assert_eq!(
        owners[0].try_get_by::<String, _>("state").unwrap(),
        "indeterminate"
    );
    assert!(owners[0].try_get_by::<bool, _>("infinite").unwrap());
    assert_ne!(winning_job_id, losing_job_id);

    let runs: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id=ANY($2)",
            vec![owner.tenant_id.into(), job_ids.into()],
        ))
        .await
        .expect("inspect Operation Runs for read-only production Job contenders")
        .expect("Operation Run count row")
        .try_get_by("count")
        .expect("decode Operation Run count");
    assert_eq!(
        runs, 0,
        "read-only state collection creates no Operation Run"
    );

    db.close()
        .await
        .expect("close full-Core distinct production Job contention database");
}

/// Run while the full Core process test script has stopped Core A and left
/// Core B alive. A seeded expired direct Operation Run owns three Resources;
/// Core B's real Recovery Worker must retain the complete set as Indeterminate,
/// while its real Job Worker rejects a Job targeting one of those Resources
/// before writing the Job external-effect marker.
#[tokio::test]
#[ignore = "requires a surviving full Marron Core process and disposable PostgreSQL"]
async fn phase3_d2_full_core_recovery_worker_fences_job_and_retains_owner_set() {
    use std::time::{Duration, Instant};

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core-process test database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(8)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect shared Core-process test PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared Core-process schema is current");

    let owner = create_identity(&db, None, "full-core-operation-recovery").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:task_start",
            "jobs:read",
            "jobs:execute",
        ],
    )
    .await;

    let resource_ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    for (index, resource_id) in resource_ids.iter().enumerate() {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![
                (*resource_id).into(),
                owner.tenant_id.into(),
                format!("full-core-operation-recovery-{index}").into(),
            ],
        ))
        .await
        .expect("create isolated Operation Resource");
    }

    // Prepare the WorkPlan before reserving the direct Operation owner. The
    // actual Job execution is performed by the surviving Core process below.
    let mut registry = crate::jobs::JobRegistry::new();
    let bridge: std::sync::Arc<dyn crate::operations::adapter::OperationsAdapterBridge> =
        std::sync::Arc::new(crate::operations::adapter::UnavailableOperationsAdapterBridge);
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register the production read-only Job handler for enqueue validation");
    let app = workplans_httpapi::router_with_registry(db.clone(), registry);
    let (work_plan_id, work_plan_version) = create_targeted_work_plan(
        &app,
        &owner,
        resource_ids[0],
        "full Core Job versus expired Operation owner",
    )
    .await;

    let task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version,
            "title":"read-only collection blocked by direct Operation ownership",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":1,
            "task_payload":{
                "adapter_id":"missing-core-operation-test-adapter",
                "target":{"test_only":true}
            }
        })),
    )
    .await;
    assert_eq!(task_response.status(), StatusCode::CREATED);
    let task = json_body(task_response).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version + 1})),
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
            "reason":"verify peer-Core Recovery and Resource ownership fencing"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    // Seed the durable shape of a direct Operation Run that crossed the
    // external boundary and whose Core owner has disappeared. The test does
    // not call recover_expired_runs; only the surviving Core Recovery Worker
    // is allowed to transition this Run.
    let plan_id = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let lease_owner = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO operation_plans (id,tenant_id,title,operation,adapter_id,status,requested_by_principal_id,desired_state) \
         VALUES ($1,$2,'full Core Recovery fixture','configure-interface','release-gate-test','applying',$3,'{}'::jsonb)",
        vec![plan_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("insert direct Operation Plan fixture");
    for resource_id in resource_ids {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO operation_plan_resources (tenant_id,plan_id,resource_id) VALUES ($1,$2,$3)",
            vec![owner.tenant_id.into(), plan_id.into(), resource_id.into()],
        ))
        .await
        .expect("bind the complete three-Resource Operation target set");
    }
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,status,started_by_principal_id,lease_owner,lease_generation,lease_until,external_started_at) \
         VALUES ($1,$2,$3,'apply','running',$4,$5,1,clock_timestamp()-interval '2 seconds',clock_timestamp()-interval '3 seconds')",
        vec![
            run_id.into(),
            owner.tenant_id.into(),
            plan_id.into(),
            owner.principal_id.into(),
            lease_owner.into(),
        ],
    ))
    .await
    .expect("insert expired externally-started Operation Run fixture");
    for resource_id in resource_ids {
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resource_execution_ownerships \
             (tenant_id,resource_id,owner_kind,operation_plan_id,operation_run_id,ownership_generation,state,acquired_at,heartbeat_at,lease_expires_at) \
             VALUES ($1,$2,'operation',$3,$4,resource_execution_next_generation($1,$2),'active',clock_timestamp(),clock_timestamp(),clock_timestamp()+interval '15 minutes')",
            vec![
                owner.tenant_id.into(),
                resource_id.into(),
                plan_id.into(),
                run_id.into(),
            ],
        ))
        .await
        .expect("seed one active Operation owner for each target Resource");
    }

    let enqueued = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    let job_id = Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap();

    // The real Worker must fail closed at Resource acquisition. No Adapter is
    // called and the Job Attempt must not cross its own external-effect marker.
    let job_deadline = Instant::now() + Duration::from_secs(20);
    let blocked_job = loop {
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
            .await
            .expect("read Job handled by the surviving Core")
            .expect("enqueued Job remains present");
        if matches!(
            job.status.as_str(),
            "failed" | "succeeded" | "indeterminate"
        ) {
            break job;
        }
        assert!(
            Instant::now() < job_deadline,
            "the surviving Core did not process the queued Job; last status was {}",
            job.status
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(blocked_job.status, "failed");
    assert_eq!(blocked_job.attempts, 1);
    let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("read blocked Job Attempt");
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, "failed");
    assert!(
        attempts[0].external_started_at.is_none(),
        "the Job must be rejected before its external-effect marker"
    );
    assert_eq!(
        attempts[0].error_code.as_deref(),
        Some("resource_execution_guard_rejected")
    );

    // Both the Core Recovery Worker and Job Worker are live in the peer
    // process. Wait for its 15-second Recovery interval rather than invoking
    // Recovery in this test process.
    let recovery_deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let run = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT status FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2 AND id=$3",
                vec![owner.tenant_id.into(), plan_id.into(), run_id.into()],
            ))
            .await
            .expect("read Operation Run after peer-Core Recovery");
        let status = run.as_ref().map(|row| {
            row.try_get_by::<String, _>("status")
                .expect("read Run status")
        });
        if status.as_deref() == Some("indeterminate") {
            break;
        }
        assert!(
            Instant::now() < recovery_deadline,
            "the surviving Core Recovery Worker did not recover the expired Run; status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let owner_summary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE state='indeterminate' AND lease_expires_at='infinity'::timestamptz)::bigint AS fenced, \
                    count(DISTINCT resource_id)::bigint AS resources, \
                    count(*) FILTER (WHERE ownership_generation > 0)::bigint AS valid_generations \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND owner_kind='operation' AND operation_plan_id=$2 AND operation_run_id=$3",
            vec![owner.tenant_id.into(), plan_id.into(), run_id.into()],
        ))
        .await
        .expect("inspect complete peer-Recovery owner set")
        .expect("read owner summary");
    let total = owner_summary
        .try_get_by::<i64, _>("total")
        .expect("read owner count");
    let fenced = owner_summary
        .try_get_by::<i64, _>("fenced")
        .expect("read fenced owner count");
    let resources = owner_summary
        .try_get_by::<i64, _>("resources")
        .expect("read distinct Resource count");
    let valid_generations = owner_summary
        .try_get_by::<i64, _>("valid_generations")
        .expect("read positive ownership Generation count");
    assert_eq!(total, 3, "Recovery must retain all three Resource owners");
    assert_eq!(
        fenced, 3,
        "every retained Resource owner must be Indeterminate and infinite"
    );
    assert_eq!(
        resources, 3,
        "the full Resource target set must remain present"
    );
    assert_eq!(
        valid_generations, 3,
        "every Resource owner must retain a positive per-Resource Generation"
    );

    let recovery_audits = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events \
             WHERE tenant_id=$1 AND event_type='operations.run_indeterminate_recovered' AND metadata::text LIKE '%' || $2 || '%'",
            vec![owner.tenant_id.into(), run_id.to_string().into()],
        ))
        .await
        .expect("inspect Recovery Audit event")
        .expect("read Recovery Audit count")
        .try_get_by::<i64, _>("count")
        .expect("decode Recovery Audit count");
    assert_eq!(
        recovery_audits, 1,
        "one atomic Recovery Audit must identify the Run"
    );

    let stable_job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
        .await
        .expect("re-read blocked Job after Recovery")
        .expect("blocked Job remains present");
    assert_eq!(stable_job.status, "failed");
    assert_eq!(
        stable_job.attempts, 1,
        "the blocked Job must not be replayed"
    );
    let stable_attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("confirm no second Job Attempt was created");
    assert_eq!(stable_attempts.len(), 1);
    assert!(stable_attempts[0].external_started_at.is_none());

    db.close()
        .await
        .expect("close full-Core Recovery integration database connection");
}

/// Stop Core A after its real Job Worker has claimed a production Job but is
/// blocked before the Resource reservation / external-start transaction.
/// Core B must recover the expired lease, safely retry the pre-effect attempt,
/// and retain only the second attempt's owner after the deliberately missing
/// Adapter fails closed. Run via scripts/test-core-processes.sh.
#[tokio::test]
#[ignore = "requires two real Marron Core processes sharing the disposable PostgreSQL database"]
async fn phase3_d2_full_core_crash_after_job_claim_retries_before_external_boundary() {
    use std::{fs, process::Command, thread, time::Instant};

    use std::time::Duration;

    let core_a_pid = std::env::var("MARRON_CORE_A_PID")
        .expect("the Core process script must provide MARRON_CORE_A_PID")
        .parse::<u32>()
        .expect("Core A PID must be an integer");
    let core_b_pid = std::env::var("MARRON_CORE_B_PID")
        .expect("the Core process script must provide MARRON_CORE_B_PID")
        .parse::<u32>()
        .expect("Core B PID must be an integer");
    let signal = |pid: u32, signal: &str| {
        let status = Command::new("kill")
            .args([format!("-{signal}"), pid.to_string()])
            .status()
            .expect("invoke kill for the isolated Core process test");
        assert!(
            status.success(),
            "could not send SIG{signal} to Core PID {pid}"
        );
    };
    let process_state = |pid: u32| -> Option<char> {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        status
            .lines()
            .find(|line| line.starts_with("State:"))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|state| state.chars().next())
    };

    // Freeze the peer before enqueue so this attempt is unambiguously owned
    // by Core A. The shell script restarts A after this test returns.
    signal(core_b_pid, "STOP");
    let stopped_deadline = Instant::now() + Duration::from_secs(5);
    while process_state(core_b_pid).is_none_or(|state| state != 'T' && state != 't') {
        assert!(
            Instant::now() < stopped_deadline,
            "Core B did not enter SIGSTOP state"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core-process test database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect shared Core-process Job-crash PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared Core-process schema is current");

    let owner = create_identity(&db, None, "full-core-job-claim-crash").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:task_start",
            "jobs:read",
            "jobs:execute",
        ],
    )
    .await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','full-core-job-claim-crash')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the crash-test target Resource");

    let mut registry = crate::jobs::JobRegistry::new();
    let bridge: std::sync::Arc<dyn crate::operations::adapter::OperationsAdapterBridge> =
        std::sync::Arc::new(crate::operations::adapter::UnavailableOperationsAdapterBridge);
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register the production read-only Job Handler for enqueue validation");
    let app = workplans_httpapi::router_with_registry(db.clone(), registry);
    let (work_plan_id, work_plan_version) =
        create_targeted_work_plan(&app, &owner, resource_id, "full Core crash after Job claim")
            .await;

    let task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version,
            "title":"read-only state collection for active-claim crash test",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":1,
            "task_payload":{
                "adapter_id":"missing-job-claim-crash-test-adapter",
                "target":{"test_only":true}
            }
        })),
    )
    .await;
    assert_eq!(task_response.status(), StatusCode::CREATED);
    let task = json_body(task_response).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();

    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version + 1})),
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
            "reason":"verify real Core recovery after a pre-effect Job claim crash"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    // Resource acquisition happens only after the Core Worker has committed
    // its Job / Attempt claim and loaded the Task. Holding the Resource row
    // leaves enqueue free to lock the WorkPlan while guaranteeing that no
    // Resource owner or external-start marker can be committed yet.
    let resource_locker = db
        .begin()
        .await
        .expect("begin pre-effect Resource acquisition gate");
    let locked_resource = resource_locker
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("lock Resource until Core A reaches Resource reservation");
    assert!(locked_resource.is_some());

    let enqueued = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    assert_eq!(enqueued.status(), StatusCode::ACCEPTED);
    let enqueued = json_body(enqueued).await;
    let job_id = Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap();

    let claim_deadline = Instant::now() + Duration::from_secs(35);
    let blocked_backend_pid: i32;
    loop {
        let waiter = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT min(pid)::integer AS pid,count(DISTINCT pid)::bigint AS count FROM pg_stat_activity \
                 WHERE datname=current_database() AND pid<>pg_backend_pid() \
                   AND state='active' AND wait_event_type='Lock' \
                   AND query ILIKE '%FROM resources%' AND query ILIKE '%FOR UPDATE%'",
            ))
            .await
            .expect("inspect the Core Resource row-lock wait")
            .expect("read Resource lock waiter summary");
        let waiters = waiter
            .try_get_by::<i64, _>("count")
            .expect("decode Resource lock waiter count");
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
            .await
            .expect("inspect the real Core Job claim")
            .expect("the enqueued Job remains present");
        if job.status == "running" && job.attempts == 1 && waiters >= 1 {
            blocked_backend_pid = waiter
                .try_get_by("pid")
                .expect("read the Core Worker's blocked PostgreSQL backend PID");
            break;
        }
        assert!(
            Instant::now() < claim_deadline,
            "Core A did not reach the pre-effect Resource lock after claiming the Job (status={}, attempts={}, waiters={waiters})",
            job.status,
            job.attempts
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let first_attempt = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("inspect the claimed pre-effect Attempt");
    assert_eq!(first_attempt.len(), 1);
    assert_eq!(first_attempt[0].status, "running");
    assert!(first_attempt[0].external_started_at.is_none());
    let owners_before_crash: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("inspect ownership before the pre-effect crash")
        .expect("read pre-effect owner count")
        .try_get_by("count")
        .expect("decode pre-effect owner count");
    assert_eq!(owners_before_crash, 0);

    signal(core_a_pid, "KILL");
    let killed_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match process_state(core_a_pid) {
            None | Some('Z') | Some('X') => break,
            _ => {}
        }
        assert!(
            Instant::now() < killed_deadline,
            "Core A did not exit after SIGKILL"
        );
        thread::sleep(Duration::from_millis(20));
    }

    // A PostgreSQL backend waiting on a row lock may not observe the dead
    // client's socket closure until the lock wait ends. Terminate only the
    // captured Worker backend so its interrupted transaction rolls back and
    // releases the Job row; this is not a Recovery action or state mutation.
    let backend_still_exists: bool = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1) AS exists",
            vec![blocked_backend_pid.into()],
        ))
        .await
        .expect("check whether the killed Core's PostgreSQL backend is still waiting")
        .expect("read blocked backend presence")
        .try_get_by("exists")
        .expect("decode blocked backend presence");
    if backend_still_exists {
        let terminated: bool = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT pg_terminate_backend($1) AS terminated",
                vec![blocked_backend_pid.into()],
            ))
            .await
            .expect("terminate the orphaned PostgreSQL backend from the killed Core")
            .expect("read PostgreSQL backend termination result")
            .try_get_by("terminated")
            .expect("decode PostgreSQL backend termination result");
        assert!(
            terminated,
            "the killed Core's PostgreSQL backend must be terminated"
        );
    }

    // The production default lease is 60s. Expire this already-claimed Job
    // immediately after the process death so the peer recovery path is tested
    // without a wall-clock delay; no execution state is fabricated or edited.
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND status='running'",
        vec![owner.tenant_id.into(), job_id.into()],
    ))
    .await
    .expect("expire the crashed Core A Job lease");
    resource_locker
        .commit()
        .await
        .expect("release the Resource row after Core A has died");
    signal(core_b_pid, "CONT");

    let recovery_deadline = Instant::now() + Duration::from_secs(45);
    let recovered_job = loop {
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
            .await
            .expect("read Job after peer-Core lease recovery")
            .expect("Job remains present after Recovery");
        if matches!(
            job.status.as_str(),
            "failed" | "succeeded" | "indeterminate"
        ) {
            break job;
        }
        assert!(
            Instant::now() < recovery_deadline,
            "Core B did not recover and finish the pre-effect-crash Job; last state was {} (attempts={})",
            job.status,
            job.attempts
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        recovered_job.status, "indeterminate",
        "the retry reaches the deliberately unavailable Adapter only after its own marker"
    );
    assert_eq!(
        recovered_job.attempts, 2,
        "the pre-effect claim is retried once"
    );

    let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("inspect both Attempts after peer-Core recovery");
    assert_eq!(attempts.len(), 2);
    // list_job_attempts returns newest first.
    assert_eq!(attempts[0].attempt_number, 2);
    assert_eq!(attempts[0].status, "indeterminate");
    assert!(
        attempts[0].external_started_at.is_some(),
        "only the peer's second Attempt may cross the read-only Adapter boundary"
    );
    assert_eq!(attempts[1].attempt_number, 1);
    assert_eq!(attempts[1].status, "lease_lost");
    assert!(
        attempts[1].external_started_at.is_none(),
        "the crashed pre-effect Attempt must never receive an external marker"
    );

    let owner_summary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE owner_kind='job' AND state='indeterminate' AND lease_expires_at='infinity'::timestamptz AND job_id=$3 AND job_attempt_number=2)::bigint AS fenced, \
                    count(DISTINCT resource_id)::bigint AS resources \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect final peer-Core Resource owner")
        .expect("read final owner summary");
    assert_eq!(
        owner_summary.try_get_by::<i64, _>("total").unwrap(),
        1,
        "the Resource must have one owner after Recovery"
    );
    assert_eq!(
        owner_summary.try_get_by::<i64, _>("fenced").unwrap(),
        1,
        "only the second Attempt's uncertain owner remains Indeterminate"
    );
    assert_eq!(owner_summary.try_get_by::<i64, _>("resources").unwrap(), 1);

    db.close()
        .await
        .expect("close full-Core active-claim crash integration database connection");
}

/// Stop Core A after its production Job handler has committed both the
/// external-start marker and its Resource owner, but before the second
/// Discovery Authorization read can reach the Adapter. Core B must safely
/// retry the Idempotent read, then retain Indeterminate ownership when the
/// deliberately unbound Linux Native Adapter rejects the retry. Run via
/// scripts/test-core-processes.sh.
#[tokio::test]
#[ignore = "requires two real Marron Core processes sharing the disposable PostgreSQL database"]
async fn phase3_d2_full_core_crash_after_external_marker_retries_idempotent_read_and_retains_owner()
{
    use std::{fs, process::Command, thread, time::Instant};

    use std::time::Duration;

    let core_a_pid = std::env::var("MARRON_CORE_A_PID")
        .expect("the Core process script must provide MARRON_CORE_A_PID")
        .parse::<u32>()
        .expect("Core A PID must be an integer");
    let core_b_pid = std::env::var("MARRON_CORE_B_PID")
        .expect("the Core process script must provide MARRON_CORE_B_PID")
        .parse::<u32>()
        .expect("Core B PID must be an integer");
    let signal = |pid: u32, signal: &str| {
        let status = Command::new("kill")
            .args([format!("-{signal}"), pid.to_string()])
            .status()
            .expect("invoke kill for the isolated Core process test");
        assert!(
            status.success(),
            "could not send SIG{signal} to Core PID {pid}"
        );
    };
    let process_state = |pid: u32| -> Option<char> {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        status
            .lines()
            .find(|line| line.starts_with("State:"))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|state| state.chars().next())
    };

    // Keep the peer from claiming the Job so the external boundary belongs to
    // Core A. It resumes only after A is dead and its lease is expired.
    signal(core_b_pid, "STOP");
    signal(core_a_pid, "STOP");
    let stopped_deadline = Instant::now() + Duration::from_secs(5);
    while process_state(core_b_pid).is_none_or(|state| state != 'T' && state != 't')
        || process_state(core_a_pid).is_none_or(|state| state != 'T' && state != 't')
    {
        assert!(
            Instant::now() < stopped_deadline,
            "both Core processes did not enter SIGSTOP state"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to the disposable Core-process test database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect shared Core-process external-marker PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("ensure the shared Core-process schema is current");

    let owner = create_identity(&db, None, "full-core-external-marker-crash").await;
    grant_actions(
        &db,
        &owner,
        &[
            "workplans:read",
            "workplans:write",
            "workplans:assign",
            "workplans:plan",
            "workplans:start",
            "workplans:task_start",
            "jobs:read",
            "jobs:execute",
        ],
    )
    .await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','full-core-external-marker-crash')",
        vec![resource_id.into(), owner.tenant_id.into()],
    ))
    .await
    .expect("create the external-marker crash-test Resource");

    let source_id = Uuid::new_v4();
    let authorization_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'full-core-external-marker-source','linux-native',$3)",
        vec![source_id.into(), owner.tenant_id.into(), owner.principal_id.into()],
    ))
    .await
    .expect("create the Linux Native Discovery source");
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'linux-native','[]'::jsonb,'[\"state.read\"]'::jsonb,$5,true,false,true,$6)",
        vec![
            authorization_id.into(),
            owner.tenant_id.into(),
            source_id.into(),
            resource_id.into(),
            json!({"interface":"lo","tenant_id":owner.tenant_id,"resource_id":resource_id}).into(),
            owner.principal_id.into(),
        ],
    ))
    .await
    .expect("create the read-only Linux Native Discovery authorization");

    let mut registry = crate::jobs::JobRegistry::new();
    let bridge: std::sync::Arc<dyn crate::operations::adapter::OperationsAdapterBridge> =
        std::sync::Arc::new(crate::operations::adapter::UnavailableOperationsAdapterBridge);
    crate::job_handlers::register_production_handlers(&mut registry, db.clone(), bridge)
        .expect("register the production read-only Job Handler for enqueue validation");
    let app = workplans_httpapi::router_with_registry(db.clone(), registry);
    let (work_plan_id, work_plan_version) = create_targeted_work_plan(
        &app,
        &owner,
        resource_id,
        "full Core crash after external marker",
    )
    .await;

    let task_response = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/tasks"),
        Some(&owner.token),
        Some(json!({
            "expected_version":work_plan_version,
            "title":"read-only state collection held after its external marker",
            "task_type":"automated",
            "task_kind":"resource.state.collect",
            "ordinal":1,
            "task_payload":{
                "adapter_id":"linux-native",
                "authorization_id":authorization_id,
                "target":{"interface":"lo"}
            }
        })),
    )
    .await;
    assert_eq!(task_response.status(), StatusCode::CREATED);
    let task = json_body(task_response).await;
    let task_id = Uuid::parse_str(task["id"].as_str().unwrap()).unwrap();
    let persisted_task_payload = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT task_payload FROM work_plan_tasks WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), task_id.into()],
        ))
        .await
        .expect("verify the typed Authorization reference is stored on the Task")
        .expect("the newly created state-collection Task remains present")
        .try_get_by::<serde_json::Value, _>("task_payload")
        .expect("decode persisted state-collection Task payload");
    let authorization_id_text = authorization_id.to_string();
    assert_eq!(
        persisted_task_payload["authorization_id"].as_str(),
        Some(authorization_id_text.as_str())
    );

    let planned = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{work_plan_id}/plan"),
        Some(&owner.token),
        Some(json!({"expected_version":work_plan_version + 1})),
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
            "reason":"verify peer-Core recovery after the durable external marker"
        })),
    )
    .await;
    assert_eq!(started.status(), StatusCode::OK);

    // The Handler validates this authorization before acquiring the Resource.
    // Once the Worker is blocked on the Resource row, taking an ACCESS EXCLUSIVE
    // table lock guarantees that its second authorization read (inside the
    // Adapter bridge, after the marker transaction commits) cannot complete.
    let resource_locker = db
        .begin()
        .await
        .expect("begin Resource acquisition gate before the external marker");
    let locked_resource = resource_locker
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![owner.tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("lock the Resource until Core A reaches ownership acquisition");
    assert!(locked_resource.is_some());

    let enqueued = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plan-tasks/{task_id}/jobs"),
        Some(&owner.token),
        Some(json!({"expected_version":task["version"]})),
    )
    .await;
    if enqueued.status() != StatusCode::ACCEPTED {
        let status = enqueued.status();
        let body = to_bytes(enqueued.into_body(), usize::MAX)
            .await
            .expect("read external-marker Job enqueue error response");
        panic!(
            "expected external-marker Job enqueue to be accepted, got {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    let enqueued = json_body(enqueued).await;
    let job_id = Uuid::parse_str(enqueued["job_id"].as_str().unwrap()).unwrap();

    signal(core_a_pid, "CONT");

    let claim_deadline = Instant::now() + Duration::from_secs(35);
    loop {
        let waiter = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT min(pid)::integer AS pid,count(DISTINCT pid)::bigint AS count FROM pg_stat_activity \
                 WHERE datname=current_database() AND pid<>pg_backend_pid() \
                   AND state='active' AND wait_event_type='Lock' \
                   AND query ILIKE '%FROM resources%' AND query ILIKE '%FOR UPDATE%'",
            ))
            .await
            .expect("inspect the Core Resource row-lock wait")
            .expect("read Resource lock waiter summary");
        let waiters = waiter
            .try_get_by::<i64, _>("count")
            .expect("decode Resource lock waiter count");
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
            .await
            .expect("inspect the real Core Job claim")
            .expect("the enqueued Job remains present");
        if job.status == "running" && job.attempts == 1 && waiters >= 1 {
            break;
        }
        assert!(
            Instant::now() < claim_deadline,
            "Core A did not reach Resource acquisition after claiming the Job (status={}, attempts={}, waiters={waiters})",
            job.status,
            job.attempts
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let first_attempt = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("inspect the claimed pre-marker Attempt");
    assert_eq!(first_attempt.len(), 1);
    assert_eq!(first_attempt[0].status, "running");
    assert!(first_attempt[0].external_started_at.is_none());

    let authorization_locker = db
        .begin()
        .await
        .expect("begin post-marker Adapter authorization gate");
    authorization_locker
        .execute_unprepared("SET LOCAL lock_timeout = '5s'")
        .await
        .expect("bound the test authorization-table lock acquisition");
    authorization_locker
        .execute_unprepared("LOCK TABLE discovery_authorizations IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("block Adapter authorization reads after the external marker");
    let authorization_lock_pid: i32 = authorization_locker
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT pg_backend_pid()::integer AS pid",
        ))
        .await
        .expect("inspect the Authorization gate backend")
        .expect("read Authorization gate backend PID")
        .try_get_by("pid")
        .expect("decode Authorization gate backend PID");
    let authorization_lock_held: bool = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 \
               AND locktype='relation' AND relation='discovery_authorizations'::regclass \
               AND mode='AccessExclusiveLock' AND granted) AS held",
            vec![authorization_lock_pid.into()],
        ))
        .await
        .expect("verify the test owns the Authorization relation lock")
        .expect("read Authorization relation lock state")
        .try_get_by("held")
        .expect("decode Authorization relation lock state");
    assert!(authorization_lock_held);

    resource_locker
        .commit()
        .await
        .expect("release the Resource row so Core A can commit its owner and marker");

    let marker_deadline = Instant::now() + Duration::from_secs(20);
    let adapter_waiter_count: i64;
    loop {
        let waiter = db
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT min(activity.pid)::integer AS pid,count(DISTINCT activity.pid)::bigint AS count \
                 FROM pg_stat_activity activity JOIN pg_locks waiting ON waiting.pid=activity.pid \
                 WHERE activity.datname=current_database() AND activity.pid<>pg_backend_pid() \
                   AND activity.application_name='marron-core-a' AND activity.state='active' \
                   AND waiting.locktype='relation' \
                   AND waiting.relation='discovery_authorizations'::regclass AND NOT waiting.granted",
            ))
            .await
            .expect("inspect the Adapter authorization-table lock wait")
            .expect("read authorization lock waiter summary");
        let waiters = waiter
            .try_get_by::<i64, _>("count")
            .expect("decode authorization lock waiter count");
        let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
            .await
            .expect("inspect the Attempt after Resource acquisition");
        if waiters >= 1 && attempts.len() == 1 && attempts[0].external_started_at.is_some() {
            adapter_waiter_count = waiters;
            break;
        }
        assert!(
            Instant::now() < marker_deadline,
            "Core A did not commit the external marker and block its Adapter authorization read (waiters={waiters}, marker={})",
            attempts
                .first()
                .is_some_and(|attempt| attempt.external_started_at.is_some())
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let owner_before_crash: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM resource_execution_ownerships \
             WHERE tenant_id=$1 AND resource_id=$2 AND owner_kind='job' AND job_id=$3 \
               AND state='active' AND lease_expires_at='infinity'::timestamptz \
               AND job_attempt_number=1",
            vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect the active Resource owner before the post-marker crash")
        .expect("read pre-crash owner count")
        .try_get_by("count")
        .expect("decode pre-crash owner count");
    assert_eq!(owner_before_crash, 1);

    signal(core_a_pid, "KILL");
    let killed_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match process_state(core_a_pid) {
            None | Some('Z') | Some('X') => break,
            _ => {}
        }
        assert!(
            Instant::now() < killed_deadline,
            "Core A did not exit after SIGKILL at the post-marker Adapter boundary"
        );
        thread::sleep(Duration::from_millis(20));
    }

    // The Worker backend can remain attached while blocked on the table lock.
    // Terminate only that orphaned connection, then expire the already-marked
    // lease. The read-only Handler is Idempotent, so peer Recovery may safely
    // start a second Attempt; that Attempt must still fail closed because the
    // Linux Native Adapter is unbound in both real Core processes.
    let orphaned_waiters = db
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT DISTINCT activity.pid::integer AS pid FROM pg_stat_activity activity \
             JOIN pg_locks waiting ON waiting.pid=activity.pid \
             WHERE activity.datname=current_database() AND activity.pid<>pg_backend_pid() \
               AND activity.application_name='marron-core-a' AND waiting.locktype='relation' \
               AND waiting.relation='discovery_authorizations'::regclass AND NOT waiting.granted",
        ))
        .await
        .expect("list Core A PostgreSQL sessions blocked on the Authorization gate");
    assert!(
        orphaned_waiters.len() as i64 >= adapter_waiter_count,
        "all observed Authorization waiters must remain accounted for until termination"
    );
    for waiter in orphaned_waiters {
        let backend_pid: i32 = waiter
            .try_get_by("pid")
            .expect("decode orphaned Authorization waiter backend PID");
        let terminated: bool = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT pg_terminate_backend($1) AS terminated",
                vec![backend_pid.into()],
            ))
            .await
            .expect("terminate an orphaned backend from killed Core A")
            .expect("read orphaned backend termination result")
            .try_get_by("terminated")
            .expect("decode orphaned backend termination result");
        assert!(
            terminated,
            "orphaned Core A backend {backend_pid} must terminate"
        );
    }
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second' \
         WHERE tenant_id=$1 AND id=$2 AND status='running'",
        vec![owner.tenant_id.into(), job_id.into()],
    ))
    .await
    .expect("expire the crashed Core A lease after its durable marker");

    authorization_locker
        .commit()
        .await
        .expect("release the Adapter authorization-table lock after Core A has died");
    signal(core_b_pid, "CONT");

    let recovery_deadline = Instant::now() + Duration::from_secs(35);
    let recovered_job = loop {
        let job = crate::jobs::get_job(&db, owner.tenant_id, job_id)
            .await
            .expect("read Job after peer-Core Recovery")
            .expect("Job remains present after Recovery");
        if matches!(
            job.status.as_str(),
            "failed" | "succeeded" | "indeterminate"
        ) {
            break job;
        }
        assert!(
            Instant::now() < recovery_deadline,
            "Core B did not reconcile the already-marked Job; last state was {} (attempts={})",
            job.status,
            job.attempts
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        recovered_job.status, "indeterminate",
        "the retried read still must not release ownership after an external marker"
    );
    assert_eq!(recovered_job.attempts, 2);
    assert_eq!(
        recovered_job.last_error_code.as_deref(),
        Some("external_outcome_unknown")
    );

    let attempts = crate::jobs::list_job_attempts(&db, owner.tenant_id, job_id, 10)
        .await
        .expect("inspect both Attempts after post-marker Recovery");
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].attempt_number, 2);
    assert_eq!(attempts[0].status, "indeterminate");
    assert!(attempts[0].external_started_at.is_some());
    assert_eq!(
        attempts[0].error_code.as_deref(),
        Some("external_outcome_unknown")
    );
    assert_eq!(attempts[1].attempt_number, 1);
    assert_eq!(attempts[1].status, "lease_lost");
    assert!(
        attempts[1].external_started_at.is_some(),
        "the crashed Attempt must retain its committed external-start marker"
    );

    let owner_summary = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS total, \
                    count(*) FILTER (WHERE owner_kind='job' AND state='indeterminate' \
                      AND lease_expires_at='infinity'::timestamptz AND job_id=$3 \
                      AND job_attempt_number=2)::bigint AS fenced \
             FROM resource_execution_ownerships WHERE tenant_id=$1 AND resource_id=$2",
            vec![owner.tenant_id.into(), resource_id.into(), job_id.into()],
        ))
        .await
        .expect("inspect Resource ownership after post-marker Recovery")
        .expect("read post-marker owner summary");
    assert_eq!(owner_summary.try_get_by::<i64, _>("total").unwrap(), 1);
    assert_eq!(owner_summary.try_get_by::<i64, _>("fenced").unwrap(), 1);

    let operation_runs: i64 = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id=$2",
            vec![owner.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("confirm read-only state collection did not create an Operation Run")
        .expect("read Operation Run count")
        .try_get_by("count")
        .expect("decode Operation Run count");
    assert_eq!(operation_runs, 0);

    db.close()
        .await
        .expect("close full-Core post-marker crash integration database connection");
}
