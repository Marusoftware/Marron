//! PostgreSQL-backed HTTP integration coverage for the Phase 1 API.
//!
//! Run with `MARRON_TEST_DATABASE_URL` set to a disposable PostgreSQL database:
//! `cargo test --locked -- --ignored phase1_http_api_integration`.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use chrono::{Duration, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend,
    EntityTrait, QueryFilter, Set, Statement,
};
use sea_orm_migration::MigratorTrait;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    auth::{self, CreatePolicyRule},
    entities::{bearer_session, local_user, principal, tenant},
    httpapi,
    migration::Migrator,
};

struct Identity {
    tenant_id: Uuid,
    principal_id: Uuid,
    session_id: Uuid,
    token: String,
}

async fn create_identity(db: &sea_orm::DatabaseConnection, slug: &str) -> Identity {
    let now = Utc::now();
    let tenant_id = Uuid::new_v4();
    tenant::ActiveModel {
        id: Set(tenant_id),
        slug: Set(format!("{slug}-{}", Uuid::new_v4().simple())),
        name: Set(format!("Integration {slug}")),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create integration tenant");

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
    .expect("create integration principal");
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(format!("{slug}-{}", Uuid::new_v4().simple())),
        // These sessions are issued directly; this is intentionally not a
        // password hash and is never used by the login endpoint.
        password_hash: Set("integration-test-session-only".into()),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create integration local user");

    let session = auth::issue_session(db, &principal_model)
        .await
        .expect("issue integration session");
    let session_id = bearer_session::Entity::find()
        .filter(bearer_session::Column::PrincipalId.eq(principal_id))
        .one(db)
        .await
        .expect("find integration session")
        .expect("integration session exists")
        .id;
    Identity {
        tenant_id,
        principal_id,
        session_id,
        token: session.access_token,
    }
}

async fn grant_all_phase1_actions(db: &sea_orm::DatabaseConnection, identity: &Identity) {
    const ACTIONS: &[&str] = &[
        "users:manage",
        "resources:read",
        "resources:write",
        "resources:delete",
        "relations:read",
        "relations:write",
        "relations:delete",
        "network:read",
        "network:write",
        "network:delete",
        "maps:read",
        "maps:write",
        "policies:read",
        "policies:write",
        "audit:read",
        "discovery:read",
        "discovery:manage",
        "discovery:ingest",
        "discovery:register",
        "jam:manage",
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
        .oneshot(builder.body(body).expect("build API request"))
        .await
        .expect("execute API request")
}

async fn json_body(response: Response) -> Value {
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("read API response body");
    serde_json::from_slice(&bytes).expect("decode API JSON response")
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase1_http_api_integration() {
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
        .expect("connect integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply all Marron migrations");
    let app = httpapi::router(db.clone());

    // Public and protected boundaries, followed by default-deny behavior.
    let response = request(&app, Method::GET, "/healthz", None, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(&app, Method::GET, "/api/v1/resources", None, None).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let owner = create_identity(&db, "owner").await;
    let other = create_identity(&db, "other").await;
    let response = request(
        &app,
        Method::GET,
        "/api/v1/resources",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    grant_all_phase1_actions(&db, &owner).await;
    grant_all_phase1_actions(&db, &other).await;

    // User management, password/session invalidation, and explicit deny.
    let response = request(&app, Method::GET, "/api/v1/users", Some(&owner.token), None).await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let managed_username = format!("managed-{}", Uuid::new_v4().simple());
    let original_password = "original-integration-password";
    let response = request(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&owner.token),
        Some(json!({"username":managed_username,"password":original_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let managed_user = json_body(response).await;
    let managed_principal_id = managed_user["principal_id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&owner.token),
        Some(json!({"username":managed_username,"password":original_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&owner.token),
        Some(json!({"username":"invalid-password","password":"short"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({"username":managed_username,"password":original_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let managed_login = json_body(response).await;
    let managed_token = managed_login["access_token"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/users/{managed_principal_id}"),
        Some(&owner.token),
        Some(json!({"disabled":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/auth/me",
        Some(&managed_token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({"username":managed_username,"password":original_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/users/{managed_principal_id}"),
        Some(&owner.token),
        Some(json!({"disabled":false})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({"username":managed_username,"password":original_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let managed_token_after_enable = json_body(response).await["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let replacement_password = "replacement-integration-password";
    let response = request(
        &app,
        Method::PUT,
        &format!("/api/v1/users/{managed_principal_id}/password"),
        Some(&owner.token),
        Some(json!({"password":replacement_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/auth/me",
        Some(&managed_token_after_enable),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({"username":managed_username,"password":replacement_password})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/users/{}", owner.principal_id),
        Some(&owner.token),
        Some(json!({"disabled":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/policies",
        Some(&owner.token),
        Some(json!({
            "principal_id":owner.principal_id,
            "resource_id":null,
            "action":"resources:read",
            "effect":"deny"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let deny_policy = json_body(response).await;
    let deny_policy_id = deny_policy["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::GET,
        "/api/v1/resources",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/policies",
        Some(&owner.token),
        Some(json!({
            "principal_id":other.principal_id,
            "resource_id":null,
            "action":"resources:read",
            "effect":"deny"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/policies",
        Some(&owner.token),
        None,
    )
    .await;
    assert!(
        !json_body(response).await["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/policies/{deny_policy_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/policies/{deny_policy_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // Resource CRUD, validation, list bounds, and delete protection by FKs.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/resources",
        Some(&owner.token),
        Some(json!({"kind":"server", "name":"node-a"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let resource_a = json_body(response).await;
    let resource_a_id = resource_a["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::POST,
        "/api/v1/resources",
        Some(&owner.token),
        Some(json!({"kind":"", "name":"invalid"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/resources?limit=0",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/resources",
        Some(&owner.token),
        Some(json!({"kind":"switch", "name":"switch-a"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let resource_b = json_body(response).await;
    let resource_b_id = resource_b["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/resources/{resource_a_id}"),
        Some(&owner.token),
        Some(json!({"name":"node-a-renamed"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["name"], "node-a-renamed");
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/resources/{resource_a_id}"),
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/resources",
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        0
    );

    // Relation CRUD and cross-tenant endpoint rejection.
    let relation_payload = json!({
        "source_resource_id": resource_a_id,
        "target_resource_id": resource_b_id,
        "kind": "connected_to",
        "plane": "physical"
    });
    let response = request(
        &app,
        Method::POST,
        "/api/v1/relations",
        Some(&owner.token),
        Some(relation_payload.clone()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let relation = json_body(response).await;
    let relation_id = relation["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::GET,
        "/api/v1/relations",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let response = request(
        &app,
        Method::POST,
        "/api/v1/relations",
        Some(&owner.token),
        Some(relation_payload),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/relations",
        Some(&owner.token),
        Some(json!({
            "source_resource_id": resource_a_id,
            "target_resource_id": resource_a_id,
            "kind": "loop",
            "plane": "physical"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/relations",
        Some(&other.token),
        Some(json!({
            "source_resource_id": resource_a_id,
            "target_resource_id": resource_b_id,
            "kind": "cross_tenant",
            "plane": "logical"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/relations/{relation_id}"),
        Some(&owner.token),
        Some(json!({"kind":"uplink"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/resources/{resource_a_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // Network model: tenant isolation, typed interfaces, optional physical
    // bindings, bridge VLAN filtering, scoped VLANs, VRFs, and cabling.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({
            "resource_id":resource_a_id,
            "name":"br0",
            "interface_type":"bridge",
            "vlan_filtering":true
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let bridge = json_body(response).await;
    let bridge_id = bridge["id"].as_str().unwrap().to_owned();
    assert_eq!(bridge["vlan_filtering"], true);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({
            "resource_id":resource_a_id,
            "name":"eth0",
            "interface_type":"physical",
            "mac_address":"AA-BB-CC-DD-EE-01",
            "mtu":9000,
            "description":"primary uplink"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let eth0 = json_body(response).await;
    let eth0_id = eth0["id"].as_str().unwrap().to_owned();
    assert_eq!(eth0["mac_address"], "aa:bb:cc:dd:ee:01");

    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{eth0_id}"),
        Some(&owner.token),
        Some(json!({"mac_address":null})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let patched_interface = json_body(response).await;
    assert_eq!(patched_interface["mac_address"], Value::Null);
    assert_eq!(patched_interface["description"], "primary uplink");
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{eth0_id}"),
        Some(&owner.token),
        Some(json!({"description":null})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["description"], Value::Null);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({
            "resource_id":resource_a_id,
            "name":"eth1",
            "interface_type":"physical"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let eth1 = json_body(response).await;
    let eth1_id = eth1["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({
            "resource_id":resource_a_id,
            "name":"future0",
            "interface_type":"vendor-specific-future-kind"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let future_interface = json_body(response).await;
    let future_interface_id = future_interface["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::POST,
        "/api/v1/ports",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"port_number":"NIC-1","position":"front","connector":"SFP+","speed_bps":10000000000_i64,"description":"primary port"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let host_port = json_body(response).await;
    let host_port_id = host_port["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/ports/{host_port_id}"),
        Some(&owner.token),
        Some(json!({"connector":null})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let patched_port = json_body(response).await;
    assert_eq!(patched_port["connector"], Value::Null);
    assert_eq!(patched_port["position"], "front");
    assert_eq!(patched_port["description"], "primary port");

    let response = request(
        &app,
        Method::POST,
        "/api/v1/ports",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"port_number":"NIC-2"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let replacement_port = json_body(response).await;
    let replacement_port_id = replacement_port["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::PUT,
        &format!("/api/v1/interfaces/{eth0_id}/port-binding"),
        Some(&owner.token),
        Some(json!({"port_id":host_port_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::PUT,
        &format!("/api/v1/interfaces/{eth0_id}/port-binding"),
        Some(&owner.token),
        Some(json!({"port_id":replacement_port_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["interface_id"], eth0_id);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/interfaces/{eth0_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(json_body(response).await["id"], eth0_id);

    let response = request(
        &app,
        Method::PUT,
        &format!("/api/v1/interfaces/{bridge_id}/port-binding"),
        Some(&owner.token),
        Some(json!({"port_id":host_port_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":bridge_id,"target_interface_id":eth0_id,"kind":"bridge_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let bridge_member_id = json_body(response).await["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"name":"br1","interface_type":"bridge"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let second_bridge_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":second_bridge_id,"target_interface_id":eth0_id,"kind":"bridge_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"name":"bond0","interface_type":"bond"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let bond_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":bond_id,"target_interface_id":eth1_id,"kind":"bond_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{bond_id}"),
        Some(&owner.token),
        Some(json!({"interface_type":"physical"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{eth1_id}"),
        Some(&owner.token),
        Some(json!({"interface_type":"virtual"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"name":"bond1","interface_type":"bond"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let second_bond_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":second_bond_id,"target_interface_id":eth1_id,"kind":"bond_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":bond_id,"target_interface_id":eth0_id,"kind":"bond_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({"resource_id":resource_b_id,"name":"br-remote","interface_type":"bridge"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let remote_bridge_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":remote_bridge_id,"target_interface_id":future_interface_id,"kind":"bridge_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{bridge_id}"),
        Some(&owner.token),
        Some(json!({"interface_type":"physical"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let source_type_change = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE interfaces SET interface_type='physical' WHERE tenant_id=$1 AND id=$2",
            vec![
                owner.tenant_id.into(),
                Uuid::parse_str(&bridge_id).unwrap().into(),
            ],
        ))
        .await;
    assert!(
        source_type_change.is_err(),
        "PostgreSQL must prevent a Bridge source from changing to a non-Bridge type"
    );
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":eth0_id,"target_interface_id":eth1_id,"kind":"lower_interface"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let lower_relation_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":eth1_id,"target_interface_id":eth0_id,"kind":"lower_interface"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let target_type_change = db
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE interfaces SET interface_type='virtual' WHERE tenant_id=$1 AND id=$2",
            vec![
                owner.tenant_id.into(),
                Uuid::parse_str(&eth1_id).unwrap().into(),
            ],
        ))
        .await;
    assert!(
        target_type_change.is_err(),
        "PostgreSQL must prevent a Bond member from changing to a non-physical type"
    );
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-relations",
        Some(&owner.token),
        Some(json!({"source_interface_id":eth0_id,"target_interface_id":eth1_id,"kind":"bridge_member"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/vrf-domains",
        Some(&owner.token),
        Some(json!({"name":"tenant-blue","description":"shared routing context"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let domain = json_body(response).await;
    let domain_id = domain["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/vrfs",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"name":"tenant-blue-a","table_id":100,"vrf_domain_id":domain_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let vrf = json_body(response).await;
    let vrf_id = vrf["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/vrfs",
        Some(&owner.token),
        Some(json!({"resource_id":resource_b_id,"name":"tenant-blue-b","table_id":200,"vrf_domain_id":domain_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let vrf_b = json_body(response).await;
    let vrf_b_id = vrf_b["id"].as_str().unwrap().to_owned();
    assert_eq!(vrf["vrf_domain_id"], domain_id);
    assert_eq!(vrf_b["vrf_domain_id"], domain_id);
    assert_eq!(vrf_b["table_id"], 200);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{eth0_id}"),
        Some(&owner.token),
        Some(json!({"vrf_id":vrf_b_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{eth0_id}"),
        Some(&owner.token),
        Some(json!({"vrf_id":vrf_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["vrf_id"], vrf_id);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/l2-domains",
        Some(&owner.token),
        Some(json!({"name":"floor-1-broadcast"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let l2_domain = json_body(response).await;
    let l2_domain_id = l2_domain["id"].as_str().unwrap().to_owned();

    let response = request(
        &app,
        Method::POST,
        "/api/v1/vlans",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"scope_interface_id":bridge_id,"vlan_id":100,"name":"users"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let vlan_users = json_body(response).await;
    let vlan_users_id = vlan_users["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/vlans",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"scope_interface_id":bridge_id,"vlan_id":200,"name":"servers"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let vlan_servers_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/vlans",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"scope_interface_id":bridge_id,"vlan_id":100})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/vlans",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"vlan_id":100,"name":"resource-scoped"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/l2-domains/invalid/vlans",
        Some(&owner.token),
        Some(json!({"vlan_record_id":vlan_users_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/l2-domains/{l2_domain_id}/vlans"),
        Some(&owner.token),
        Some(json!({"vlan_record_id":vlan_users_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/l2-domains/{l2_domain_id}/vlans"),
        Some(&owner.token),
        Some(json!({"vlan_record_id":vlan_servers_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/vlans/{vlan_users_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interface-l2-domain-memberships",
        Some(&owner.token),
        Some(json!({"interface_id":eth0_id,"l2_domain_id":l2_domain_id,"vlan_record_id":vlan_users_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/bridge-vlan-memberships",
        Some(&owner.token),
        Some(json!({"bridge_interface_id":bridge_id,"port_interface_id":eth0_id,"vlan_record_id":vlan_users_id,"tagged":false,"pvid":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let bridge_vlan = json_body(response).await;
    let bridge_vlan_id = bridge_vlan["id"].as_str().unwrap().to_owned();
    assert_eq!(bridge_vlan["pvid"], true);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/bridge-vlan-memberships",
        Some(&owner.token),
        Some(json!({"bridge_interface_id":bridge_id,"port_interface_id":eth0_id,"vlan_record_id":vlan_servers_id,"tagged":true,"pvid":false})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/bridge-vlan-memberships",
        Some(&owner.token),
        Some(json!({"bridge_interface_id":bridge_id,"port_interface_id":eth0_id,"vlan_record_id":vlan_servers_id,"tagged":false,"pvid":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/interface-relations/{bridge_member_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // VLAN IDs can be reused by a different bridge on another Resource.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&owner.token),
        Some(json!({"resource_id":resource_b_id,"name":"br1","interface_type":"bridge","vlan_filtering":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let bridge_b_id = json_body(response).await["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/vlans",
        Some(&owner.token),
        Some(json!({"resource_id":resource_b_id,"scope_interface_id":bridge_b_id,"vlan_id":100})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    // A physical path can cross a patch panel as two separate cable legs.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ports",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"port_number":"PP-01-F"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let panel_front = json_body(response).await;
    let panel_front_id = panel_front["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ports",
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"port_number":"PP-01-R"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let panel_rear = json_body(response).await;
    let panel_rear_id = panel_rear["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ports",
        Some(&owner.token),
        Some(json!({"resource_id":resource_b_id,"port_number":"SW-01"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let switch_port = json_body(response).await;
    let switch_port_id = switch_port["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/cables",
        Some(&owner.token),
        Some(json!({"label":"PP-01 to SW-01","cable_type":"fiber","length_mm":5000})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let cable = json_body(response).await;
    let cable_id = cable["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/connections",
        Some(&owner.token),
        Some(json!({"source_port_id":host_port_id,"target_port_id":panel_front_id,"cable_id":cable_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let leg_one = json_body(response).await;
    let connection_id = leg_one["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/connections",
        Some(&owner.token),
        Some(json!({"source_port_id":panel_rear_id,"target_port_id":switch_port_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/connections",
        Some(&owner.token),
        Some(json!({"source_port_id":host_port_id,"target_port_id":switch_port_id})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/cables/{cable_id}"),
        Some(&owner.token),
        Some(json!({"status":"installed"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/connections/{connection_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/interfaces",
        Some(&other.token),
        Some(
            json!({"resource_id":resource_a_id,"name":"cross-tenant","interface_type":"physical"}),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/interfaces/{eth0_id}"),
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/interfaces",
        Some(&other.token),
        None,
    )
    .await;
    assert!(
        json_body(response).await["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/interfaces/{future_interface_id}"),
        Some(&owner.token),
        Some(json!({"name":"future0-renamed"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/interfaces/{future_interface_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/interface-relations/{lower_relation_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/bridge-vlan-memberships?bridge_interface_id={bridge_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        2
    );
    let response = request(
        &app,
        Method::PATCH,
        &format!("/api/v1/bridge-vlan-memberships/{bridge_vlan_id}"),
        Some(&owner.token),
        Some(json!({"tagged":true,"pvid":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // Map, view, layout, and graph; every object remains tenant-scoped.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/maps",
        Some(&owner.token),
        Some(json!({"name":"network", "description":"integration graph"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let map = json_body(response).await;
    let map_id = map["id"].as_str().unwrap().to_owned();
    let response = request(&app, Method::GET, "/api/v1/maps", Some(&owner.token), None).await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/maps/{map_id}/views"),
        Some(&owner.token),
        Some(json!({"name":"default", "kind":"topology"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let view = json_body(response).await;
    let view_id = view["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/maps/{map_id}/views"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let response = request(
        &app,
        Method::PUT,
        &format!("/api/v1/map-views/{view_id}/layout"),
        Some(&owner.token),
        Some(json!({"resource_id":resource_a_id,"x":12.5,"y":-3.0,"pinned":true})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::PUT,
        &format!("/api/v1/map-views/{view_id}/layout"),
        Some(&owner.token),
        Some(json!({"resource_id":Uuid::new_v4(),"x":1.0,"y":1.0,"pinned":false})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/maps/{map_id}/views/{view_id}/graph?resource_limit=0"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/maps/{map_id}/views/{view_id}/graph"),
        Some(&owner.token),
        None,
    )
    .await;
    let graph = json_body(response).await;
    assert_eq!(graph["resources"].as_array().unwrap().len(), 2);
    assert_eq!(graph["relations"].as_array().unwrap().len(), 1);
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/maps/{map_id}/views/{view_id}/graph"),
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(&app, Method::GET, "/api/v1/maps", Some(&other.token), None).await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        0
    );

    // Discovery is observational until an explicit, one-time registration.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/discovery/sources",
        Some(&owner.token),
        Some(json!({"name":"lab-scan", "driver":"manual"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let source = json_body(response).await;
    let source_id = source["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::GET,
        "/api/v1/discovery/sources",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let observed_at = Utc::now().to_rfc3339();
    let observation_payload = json!({
        "external_id":"device-001",
        "kind":"server",
        "name":"discovered-node",
        "observed_at":observed_at,
        "freshness_seconds":300,
        "payload_version":"1",
        "facts":{"management_ip":"192.0.2.10"}
    });
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/discovery/sources/{source_id}/observations"),
        Some(&owner.token),
        Some(json!({
            "external_id":"bad-freshness",
            "kind":"server",
            "name":"bad",
            "observed_at":Utc::now().to_rfc3339(),
            "freshness_seconds":0,
            "payload_version":"1",
            "facts":{}
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/discovery/sources/{}/observations", Uuid::new_v4()),
        Some(&owner.token),
        Some(observation_payload.clone()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/discovery/sources/{source_id}/observations"),
        Some(&owner.token),
        Some(observation_payload),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let observed = json_body(response).await;
    let candidate_id = observed["candidate"]["id"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::GET,
        "/api/v1/discovery/candidates",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/discovery/candidates/{candidate_id}/observations"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/discovery/candidates/{candidate_id}/observations"),
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/discovery/candidates/{candidate_id}/register"),
        Some(&other.token),
        Some(json!({})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/discovery/candidates/{candidate_id}/register"),
        Some(&owner.token),
        Some(json!({"name":"managed-discovered-node"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::POST,
        &format!("/api/v1/discovery/candidates/{candidate_id}/register"),
        Some(&owner.token),
        Some(json!({})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // Jam enrollment is one-shot, sessions are observer-only, and revocation
    // invalidates the agent's already-issued bearer session.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enrollments",
        Some(&owner.token),
        Some(json!({"name":"invalid-ttl", "ttl_seconds":1})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enroll",
        None,
        Some(json!({"enrollment_token":"not-a-token"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enrollments",
        Some(&owner.token),
        Some(json!({"name":"jam-integration-agent", "ttl_seconds":600})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let enrollment = json_body(response).await;
    let enrollment_token = enrollment["enrollment_token"].as_str().unwrap().to_owned();
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enroll",
        None,
        Some(json!({"enrollment_token":enrollment_token})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let enrolled = json_body(response).await;
    assert_eq!(enrolled["observer_only"], true);
    let jam_token = enrolled["session"]["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let jam_principal_id = enrolled["session"]["principal_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = request(
        &app,
        Method::GET,
        "/api/v1/jam/agents",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(
        json_body(response).await["items"].as_array().unwrap().len(),
        1
    );
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enroll",
        None,
        Some(json!({"enrollment_token":enrollment["enrollment_token"]})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/heartbeat",
        Some(&jam_token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::PUT,
        "/api/v1/jam/capabilities",
        Some(&jam_token),
        Some(json!({"capabilities":{"discovery":"passive"},"capability_version":"1"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(
        &app,
        Method::PUT,
        "/api/v1/jam/capabilities",
        Some(&jam_token),
        Some(json!({"capabilities":[],"capability_version":"1"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/resources",
        Some(&jam_token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/heartbeat",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/jam/agents/{jam_principal_id}"),
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/jam/agents/{jam_principal_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/heartbeat",
        Some(&jam_token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/jam/agents/{jam_principal_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // A separate unused enrollment can be revoked; it then cannot be consumed.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enrollments",
        Some(&owner.token),
        Some(json!({"name":"revoked-before-use"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let revoke_enrollment = json_body(response).await;
    let revoke_id = revoke_enrollment["id"].as_str().unwrap().to_owned();
    let revoke_token = revoke_enrollment["enrollment_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/jam/enrollments/{revoke_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/jam/enroll",
        None,
        Some(json!({"enrollment_token":revoke_token})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/jam/enrollments/{revoke_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // Expired sessions are rejected at middleware; logout revokes immediately.
    let expired = create_identity(&db, "expired").await;
    let session = bearer_session::Entity::find_by_id(expired.session_id)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let mut active: bearer_session::ActiveModel = session.into();
    active.created_at = Set(Utc::now() - Duration::minutes(1));
    active.expires_at = Set(Utc::now() - Duration::seconds(1));
    active.update(&db).await.unwrap();
    let response = request(
        &app,
        Method::GET,
        "/api/v1/auth/me",
        Some(&expired.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = request(&app, Method::GET, "/api/v1/audit", Some(&owner.token), None).await;
    let audit = json_body(response).await;
    assert!(
        audit["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| { event["event_type"] == "resource.created" })
    );

    // Delete child rows before parents; related Resources remain protected.
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/relations/{relation_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/relations/{relation_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/map-views/{view_id}/layout/{resource_a_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/maps/{map_id}/views/{view_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/maps/{map_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/resources/{resource_a_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    // Network inventory rows intentionally restrict Resource deletion.
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/resources/{resource_a_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/auth/logout",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(
        &app,
        Method::GET,
        "/api/v1/auth/me",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    db.close().await.expect("close integration database");
}
