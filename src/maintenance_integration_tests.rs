//! PostgreSQL-backed Maintenance lifecycle and HTTP integration coverage.
//!
//! Run against the disposable database created by scripts/test-integration.sh:
//! `cargo test --locked phase3_maintenance_lifecycle_http_api_integration -- --ignored --nocapture`

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use chrono::{Duration as ChronoDuration, Utc};
use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend, Set, Statement,
};
use sea_orm_migration::MigratorTrait;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext, CreatePolicyRule},
    entities::{local_user, principal, tenant},
    maintenance, maintenance_httpapi,
    migration::Migrator,
    operations::OperationsError,
    protection,
    workplans::{self, AddResourceTarget, AssignWorkPlan, CreateWorkPlan},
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
                slug: Set(format!("maintenance-{label}-{}", Uuid::new_v4().simple())),
                name: Set(format!("Maintenance {label}")),
                created_at: Set(now),
            }
            .insert(db)
            .await
            .expect("create Maintenance integration Tenant");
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
    .expect("create Maintenance integration Principal");
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(format!("maintenance-{label}-{}", Uuid::new_v4().simple())),
        password_hash: Set("integration-test-session-only".into()),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create Maintenance integration LocalUser");
    let session = auth::issue_session(db, &principal_model)
        .await
        .expect("issue Maintenance integration session");
    Identity {
        tenant_id,
        principal_id,
        token: session.access_token,
    }
}

fn auth_context(identity: &Identity) -> AuthContext {
    AuthContext {
        principal_id: identity.principal_id,
        tenant_id: identity.tenant_id,
        kind: "user".into(),
        is_system_admin: false,
        session_id: Uuid::new_v4(),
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
    token: &str,
    payload: Option<Value>,
) -> Response {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    if payload.is_some() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    let body = payload
        .map(|value| Body::from(value.to_string()))
        .unwrap_or_else(Body::empty);
    app.clone()
        .oneshot(builder.body(body).expect("build Maintenance request"))
        .await
        .expect("run Maintenance request")
}

async fn json_body(response: Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read Maintenance response body");
    serde_json::from_slice(&bytes).expect("parse Maintenance response JSON")
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_maintenance_lifecycle_http_api_integration() {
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
        .expect("connect Maintenance integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply migrations before Maintenance integration");

    let owner = create_identity(&db, None, "owner").await;
    let successor = create_identity(&db, Some(owner.tenant_id), "successor").await;
    grant_actions(
        &db,
        &owner,
        &[
            "maintenance:schedule",
            "maintenance:read",
            "maintenance:start",
            "maintenance:start_immediately",
            "maintenance:end",
            "maintenance:interrupt",
            "maintenance:resume",
            "maintenance:handover",
            "maintenance:cancel",
            "maintenance:reschedule",
            "maintenance:participants",
            "maintenance:conflict_acknowledge",
            "operations:protect",
        ],
    )
    .await;
    grant_actions(
        &db,
        &successor,
        &[
            "maintenance:read",
            "maintenance:handover_accept",
            "maintenance:end",
            "operations:protect",
        ],
    )
    .await;

    let resource_id = Uuid::new_v4();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','maintenance-lifecycle-resource')",
        vec![resource_id.into(), owner.tenant_id.into()],
    )).await.expect("create Maintenance Resource");

    let owner_context = auth_context(&owner);
    let work_plan = workplans::create_work_plan(
        &db,
        &owner_context,
        CreateWorkPlan {
            client_request_id: None,
            title: "Maintenance lifecycle integration".into(),
            description: None,
            work_type: Some("maintenance".into()),
            priority: None,
            planned_start_at: Some(Utc::now() - ChronoDuration::hours(1)),
            planned_end_at: Some(Utc::now() + ChronoDuration::hours(4)),
            progress_mode: None,
        },
    )
    .await
    .expect("create parent WorkPlan");
    workplans::assign_work_plan(
        &db,
        &owner_context,
        work_plan.id,
        AssignWorkPlan {
            expected_version: work_plan.version,
            principal_id: owner.principal_id,
            assignment_kind: "responsible".into(),
            reason: None,
        },
    )
    .await
    .expect("assign initial Maintenance responsible");
    workplans::assign_work_plan(
        &db,
        &owner_context,
        work_plan.id,
        AssignWorkPlan {
            expected_version: work_plan.version + 1,
            principal_id: successor.principal_id,
            assignment_kind: "assignee".into(),
            reason: Some("prepare to accept a future Maintenance handover".into()),
        },
    )
    .await
    .expect("assign successor as WorkPlan assignee");
    workplans::add_resource_target(
        &db,
        &owner_context,
        work_plan.id,
        AddResourceTarget {
            expected_version: work_plan.version + 2,
            resource_id,
            target_role: Some("target".into()),
        },
    )
    .await
    .expect("add Maintenance Resource target");

    let app = maintenance_httpapi::router(db.clone());
    let client_request_id = Uuid::new_v4();
    let planned_start_at = Utc::now() - ChronoDuration::minutes(5);
    let planned_end_at = Utc::now() + ChronoDuration::hours(2);
    let create_payload = json!({
        "client_request_id":client_request_id,
        "resource_id":resource_id,
        "planned_start_at":planned_start_at,
        "planned_end_at":planned_end_at,
        "responsible_principal_id":owner.principal_id,
        "participant_principal_ids":[successor.principal_id],
        "protection_reason":"Maintenance integration test",
        "details":"Disposable PostgreSQL lifecycle verification"
    });
    let created = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{}/maintenances", work_plan.id),
        &owner.token,
        Some(create_payload.clone()),
    )
    .await;
    assert_eq!(
        created.status(),
        StatusCode::CREATED,
        "{}",
        json_body(created).await
    );
    let created = json_body(
        request(
            &app,
            Method::POST,
            &format!("/api/v1/work-plans/{}/maintenances", work_plan.id),
            &owner.token,
            Some(create_payload),
        )
        .await,
    )
    .await;
    let maintenance_id = Uuid::parse_str(created["id"].as_str().expect("Maintenance ID"))
        .expect("parse Maintenance ID");
    assert_eq!(created["status"], "scheduled");
    assert_eq!(created["version"], 1);
    assert_eq!(created["participants"].as_array().map(Vec::len), Some(1));

    let duplicate = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{}/maintenances", work_plan.id),
        &owner.token,
        Some(json!({
            "client_request_id":client_request_id,
            "resource_id":resource_id,
            "planned_start_at":planned_start_at,
            "planned_end_at":planned_end_at,
            "responsible_principal_id":owner.principal_id,
            "participant_principal_ids":[successor.principal_id],
            "protection_reason":"Maintenance integration test",
            "details":"Disposable PostgreSQL lifecycle verification"
        })),
    )
    .await;
    assert_eq!(duplicate.status(), StatusCode::CREATED);
    assert_eq!(json_body(duplicate).await["id"], created["id"]);

    assert_eq!(
        maintenance::process_due_maintenances(&db)
            .await
            .expect("process due Maintenance"),
        1
    );
    assert_eq!(
        maintenance::process_due_maintenances(&db)
            .await
            .expect("repeat due Maintenance poll"),
        0
    );
    let due = json_body(
        request(
            &app,
            Method::GET,
            &format!("/api/v1/maintenances/{maintenance_id}"),
            &owner.token,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(due["status"], "confirmation_pending");
    assert_eq!(due["version"], 2);

    let non_responsible = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/confirm-start"),
        &successor.token,
        Some(json!({"expected_version":2})),
    )
    .await;
    assert_eq!(non_responsible.status(), StatusCode::FORBIDDEN);

    let started = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/confirm-start"),
        &owner.token,
        Some(json!({"expected_version":2})),
    )
    .await;
    assert_eq!(
        started.status(),
        StatusCode::OK,
        "{}",
        json_body(started).await
    );
    let started = json_body(
        request(
            &app,
            Method::GET,
            &format!("/api/v1/maintenances/{maintenance_id}"),
            &owner.token,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(started["status"], "active");
    assert_eq!(started["version"], 3);
    assert!(started["actual_started_at"].is_string());
    let owned_request_id = Uuid::parse_str(
        started["protection_request_id"]
            .as_str()
            .expect("Maintenance-owned Protection Request ID"),
    )
    .expect("parse Maintenance-owned Protection Request ID");
    assert!(
        matches!(
            protection::release_manual_protection(
                &db,
                owner.tenant_id,
                owner.principal_id,
                owned_request_id,
            )
            .await,
            Err(OperationsError::Conflict(_))
        ),
        "the generic manual Protection API must reject a Maintenance-owned Request"
    );
    let effective_apply =
        protection::evaluate_action(&db, owner.tenant_id, resource_id, "operations:apply")
            .await
            .expect("evaluate effective Maintenance Protection");
    assert_eq!(effective_apply.effect, "deny");

    let interrupted = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/interrupt"),
        &owner.token,
        Some(json!({"expected_version":3,"reason":"test interruption"})),
    )
    .await;
    assert_eq!(interrupted.status(), StatusCode::OK);
    let protection_status: StatusRow = sea_orm::FromQueryResult::find_by_statement(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
        vec![owner.tenant_id.into(), maintenance_id.into()],
    )).one(&db).await.expect("read Maintenance Protection status").expect("Maintenance Protection Request exists");
    assert_eq!(
        protection_status.status, "active",
        "interruption retains Protection"
    );

    let resumed = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/resume"),
        &owner.token,
        Some(json!({"expected_version":4})),
    )
    .await;
    assert_eq!(resumed.status(), StatusCode::OK);

    let proposed = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/handovers"),
        &owner.token,
        Some(json!({
            "expected_version":5,
            "proposed_responsible_principal_id":successor.principal_id,
            "reason":"planned handover during integration test",
            "emergency":false
        })),
    )
    .await;
    assert_eq!(
        proposed.status(),
        StatusCode::CREATED,
        "{}",
        json_body(proposed).await
    );
    let pending = json_body(
        request(
            &app,
            Method::GET,
            &format!("/api/v1/maintenances/{maintenance_id}"),
            &owner.token,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(
        pending["responsible_principal_id"],
        owner.principal_id.to_string()
    );
    let handover_id = Uuid::parse_str(
        pending["pending_handover"]["id"]
            .as_str()
            .expect("pending handover ID"),
    )
    .expect("parse handover ID");

    let accepted = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/handovers/{handover_id}/accept"),
        &successor.token,
        Some(json!({"expected_version":6})),
    )
    .await;
    assert_eq!(
        accepted.status(),
        StatusCode::OK,
        "{}",
        json_body(accepted).await
    );
    let after_handover = json_body(
        request(
            &app,
            Method::GET,
            &format!("/api/v1/maintenances/{maintenance_id}"),
            &successor.token,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(
        after_handover["responsible_principal_id"],
        successor.principal_id.to_string()
    );
    assert!(after_handover["pending_handover"].is_null());

    let completed = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{maintenance_id}/confirm-end"),
        &successor.token,
        Some(json!({"expected_version":7,"result":"Maintenance completed successfully"})),
    )
    .await;
    assert_eq!(
        completed.status(),
        StatusCode::OK,
        "{}",
        json_body(completed).await
    );
    let final_state = json_body(
        request(
            &app,
            Method::GET,
            &format!("/api/v1/maintenances/{maintenance_id}"),
            &successor.token,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(final_state["status"], "completed");
    assert_eq!(final_state["version"], 8);
    assert!(final_state["actual_ended_at"].is_string());

    let released: StatusRow = sea_orm::FromQueryResult::find_by_statement(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.protection_request_id=r.id WHERE r.tenant_id=$1 AND o.owner_kind='maintenance' AND o.maintenance_owner_root_id=$2",
        vec![owner.tenant_id.into(), maintenance_id.into()],
    )).one(&db).await.expect("read completed Maintenance Protection").expect("Maintenance Protection Request remains as history");
    assert_eq!(released.status, "released");
    let after_release =
        protection::evaluate_action(&db, owner.tenant_id, resource_id, "operations:apply")
            .await
            .expect("re-evaluate Protection after Maintenance release");
    assert_eq!(after_release.effect, "allow");

    // Starting a scheduled Maintenance immediately is an explicit emergency
    // path and must carry a reason. This also exercises Scheduled -> Active.
    let immediate_created = request(
        &app,
        Method::POST,
        &format!("/api/v1/work-plans/{}/maintenances", work_plan.id),
        &owner.token,
        Some(json!({
            "client_request_id":Uuid::new_v4(),
            "resource_id":resource_id,
            "planned_start_at":Utc::now()+ChronoDuration::hours(3),
            "planned_end_at":Utc::now()+ChronoDuration::hours(5),
            "responsible_principal_id":owner.principal_id,
            "participant_principal_ids":[],
            "protection_reason":"emergency Maintenance test",
            "details":null
        })),
    )
    .await;
    assert_eq!(immediate_created.status(), StatusCode::CREATED);
    let immediate_created = json_body(immediate_created).await;
    let immediate_id = immediate_created["id"]
        .as_str()
        .expect("immediate Maintenance ID");
    let no_reason = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{immediate_id}/start-immediately"),
        &owner.token,
        Some(json!({"expected_version":1})),
    )
    .await;
    assert_eq!(no_reason.status(), StatusCode::BAD_REQUEST);
    let immediate_started = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{immediate_id}/start-immediately"),
        &owner.token,
        Some(
            json!({"expected_version":1,"reason":"service outage requires immediate maintenance"}),
        ),
    )
    .await;
    assert_eq!(
        immediate_started.status(),
        StatusCode::OK,
        "{}",
        json_body(immediate_started).await
    );
    let immediate_state = json_body(
        request(
            &app,
            Method::GET,
            &format!("/api/v1/maintenances/{immediate_id}"),
            &owner.token,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(immediate_state["status"], "active");
    assert_eq!(
        immediate_state["immediate_start_reason"],
        "service outage requires immediate maintenance"
    );
    let immediate_end = request(
        &app,
        Method::POST,
        &format!("/api/v1/maintenances/{immediate_id}/confirm-end"),
        &owner.token,
        Some(json!({"expected_version":2,"result":"Emergency Maintenance completed"})),
    )
    .await;
    assert_eq!(immediate_end.status(), StatusCode::OK);

    let outbox: CountRow = sea_orm::FromQueryResult::find_by_statement(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='maintenance' AND aggregate_id=$2",
        vec![owner.tenant_id.into(), maintenance_id.into()],
    )).one(&db).await.expect("count Maintenance Outbox events").expect("Outbox count row");
    assert!(
        outbox.count >= 8,
        "each primary Maintenance lifecycle transition should be in the Outbox (actual: {})",
        outbox.count
    );
    let emergency_outbox: CountRow = sea_orm::FromQueryResult::find_by_statement(
        Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='maintenance' AND aggregate_id=$2",
            vec![owner.tenant_id.into(),Uuid::parse_str(immediate_id).expect("parse emergency Maintenance ID").into()],
        ),
    )
    .one(&db)
    .await
    .expect("count emergency Maintenance Outbox events")
    .expect("emergency Outbox count row");
    assert!(
        emergency_outbox.count >= 3,
        "emergency create, start, and end must be Outbox events (actual: {})",
        emergency_outbox.count
    );
}

#[derive(sea_orm::FromQueryResult)]
struct StatusRow {
    status: String,
}

#[derive(sea_orm::FromQueryResult)]
struct CountRow {
    count: i64,
}
