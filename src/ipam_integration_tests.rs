//! PostgreSQL-backed IPAM API coverage.
//!
//! Run against a disposable PostgreSQL database with:
//! `MARRON_TEST_DATABASE_URL=... cargo test --locked phase2_ipam_http_api_integration -- --ignored --nocapture`.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use chrono::Utc;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseConnection,
    EntityTrait, FromQueryResult, QueryFilter, Set, Statement,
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
    .expect("create IPAM integration tenant");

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
    .expect("create IPAM integration principal");
    local_user::ActiveModel {
        principal_id: Set(principal_id),
        username: Set(format!("{slug}-{}", Uuid::new_v4().simple())),
        password_hash: Set("integration-test-session-only".into()),
        disabled_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await
    .expect("create IPAM integration local user");

    let session = auth::issue_session(db, &principal_model)
        .await
        .expect("issue IPAM integration session");
    let session_exists = bearer_session::Entity::find()
        .filter(bearer_session::Column::PrincipalId.eq(principal_id))
        .one(db)
        .await
        .expect("find IPAM integration session")
        .is_some();
    assert!(session_exists);

    Identity {
        tenant_id,
        principal_id,
        token: session.access_token,
    }
}

async fn grant_ipam_actions(db: &sea_orm::DatabaseConnection, identity: &Identity) {
    for action in ["ipam:read", "ipam:write", "ipam:delete"] {
        auth::create_policy_rule(
            db,
            identity.tenant_id,
            CreatePolicyRule {
                principal_id: identity.principal_id,
                resource_id: None,
                action: action.into(),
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
        .oneshot(builder.body(body).expect("build IPAM API request"))
        .await
        .expect("execute IPAM API request")
}

async fn json_body(response: Response) -> Value {
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("read IPAM API response");
    serde_json::from_slice(&bytes).expect("decode IPAM API JSON")
}

async fn execute_fixture_sql(
    db: &sea_orm::DatabaseConnection,
    sql: &str,
    values: Vec<sea_orm::Value>,
) {
    db.execute_raw(Statement::from_sql_and_values(
        db.get_database_backend(),
        sql,
        values,
    ))
    .await
    .expect("create IPAM integration network fixture");
}

#[derive(FromQueryResult)]
struct IpamSchemaStatus {
    ready: bool,
}

async fn has_ipam_schema(db: &DatabaseConnection) -> bool {
    db.query_one_raw(Statement::from_sql_and_values(
        db.get_database_backend(),
        "SELECT to_regclass('public.ip_assignments') IS NOT NULL AS ready",
        vec![],
    ))
    .await
    .expect("inspect IPAM integration schema")
    .as_ref()
    .map(|row| IpamSchemaStatus::from_query_result(row, ""))
    .transpose()
    .expect("decode IPAM schema status")
    .is_some_and(|status| status.ready)
}

struct NetworkFixture {
    resource_one: Uuid,
    resource_two: Uuid,
    l2_one: Uuid,
    l2_two: Uuid,
    interface_default_one: Uuid,
    interface_default_two: Uuid,
    interface_vrf: Uuid,
    interface_vrf_two: Uuid,
    interface_other_l2: Uuid,
    vrf_domain: Uuid,
}

async fn create_network_fixture(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
) -> NetworkFixture {
    let resource_one = Uuid::new_v4();
    let resource_two = Uuid::new_v4();
    let resource_three = Uuid::new_v4();
    let l2_one = Uuid::new_v4();
    let l2_two = Uuid::new_v4();
    let vrf_instance = Uuid::new_v4();
    let vrf_instance_two = Uuid::new_v4();
    let vrf_domain = Uuid::new_v4();
    let interface_default_one = Uuid::new_v4();
    let interface_default_two = Uuid::new_v4();
    let interface_vrf = Uuid::new_v4();
    let interface_vrf_two = Uuid::new_v4();
    let interface_other_l2 = Uuid::new_v4();

    for (resource_id, name) in [
        (resource_one, "ipam-fixture-server-1"),
        (resource_two, "ipam-fixture-server-2"),
        (resource_three, "ipam-fixture-server-3"),
    ] {
        execute_fixture_sql(
            db,
            "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
            vec![resource_id.into(), tenant_id.into(), name.into()],
        )
        .await;
    }
    execute_fixture_sql(
        db,
        "INSERT INTO vrf_domains (id,tenant_id,name) VALUES ($1,$2,'ipam-blue')",
        vec![vrf_domain.into(), tenant_id.into()],
    )
    .await;
    for (instance_id, resource_id, name) in [
        (vrf_instance, resource_three, "blue"),
        (vrf_instance_two, resource_two, "blue"),
    ] {
        execute_fixture_sql(
            db,
            "INSERT INTO vrfs (id,tenant_id,resource_id,vrf_domain_id,name) VALUES ($1,$2,$3,$4,$5)",
            vec![instance_id.into(), tenant_id.into(), resource_id.into(), vrf_domain.into(), name.into()],
        )
        .await;
    }
    for (domain_id, name) in [(l2_one, "ipam-fixture-l2-1"), (l2_two, "ipam-fixture-l2-2")] {
        execute_fixture_sql(
            db,
            "INSERT INTO l2_domains (id,tenant_id,name) VALUES ($1,$2,$3)",
            vec![domain_id.into(), tenant_id.into(), name.into()],
        )
        .await;
    }
    for (interface_id, resource_id, name, vrf_id) in [
        (interface_default_one, resource_one, "eth0", None),
        (interface_default_two, resource_two, "eth0", None),
        (interface_vrf, resource_three, "eth0", Some(vrf_instance)),
        (
            interface_vrf_two,
            resource_two,
            "eth2",
            Some(vrf_instance_two),
        ),
        (interface_other_l2, resource_two, "eth1", None),
    ] {
        execute_fixture_sql(
            db,
            "INSERT INTO interfaces (id,tenant_id,resource_id,name,interface_type,vrf_id) VALUES ($1,$2,$3,$4,'physical',$5)",
            vec![interface_id.into(), tenant_id.into(), resource_id.into(), name.into(), vrf_id.into()],
        )
        .await;
    }
    for (interface_id, domain_id) in [
        (interface_default_one, l2_one),
        (interface_default_two, l2_one),
        (interface_vrf, l2_one),
        (interface_vrf_two, l2_one),
        (interface_vrf_two, l2_two),
        (interface_other_l2, l2_two),
    ] {
        execute_fixture_sql(
            db,
            "INSERT INTO interface_l2_domain_memberships (tenant_id,interface_id,l2_domain_id) VALUES ($1,$2,$3)",
            vec![tenant_id.into(), interface_id.into(), domain_id.into()],
        )
        .await;
    }

    NetworkFixture {
        resource_one,
        resource_two,
        l2_one,
        l2_two,
        interface_default_one,
        interface_default_two,
        interface_vrf,
        interface_vrf_two,
        interface_other_l2,
        vrf_domain,
    }
}

fn assignment_payload(
    interface_id: Uuid,
    address: &str,
    l2_domain_id: Uuid,
    vrf_id: Option<Uuid>,
    prefix_id: Option<Uuid>,
) -> Value {
    json!({
        "interface_id": interface_id,
        "address": address,
        "l2_domain_id": l2_domain_id,
        "vrf_domain_id": vrf_id,
        "prefix_id": prefix_id,
    })
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase2_ipam_http_api_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(12)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect IPAM integration PostgreSQL database");
    if !has_ipam_schema(&db).await {
        Migrator::up(&db, None)
            .await
            .expect("apply all Marron migrations (including Network Model and IPAM)");
    }
    assert!(
        has_ipam_schema(&db).await,
        "IPAM schema is missing; register Agent 1 migration 0007 and IPAM migration 0008 before running this integration test on a clean database"
    );
    let app = httpapi::router(db.clone());

    let response = request(&app, Method::GET, "/api/v1/ipam/prefixes", None, None).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let owner = create_identity(&db, "ipam-owner").await;
    let other = create_identity(&db, "ipam-other").await;
    let response = request(
        &app,
        Method::GET,
        "/api/v1/ipam/prefixes",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    grant_ipam_actions(&db, &owner).await;
    grant_ipam_actions(&db, &other).await;
    let fixture = create_network_fixture(&db, owner.tenant_id).await;

    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/prefixes",
        Some(&owner.token),
        Some(json!({
            "prefix":"198.51.100.129/24",
            "l2_domain_id":fixture.l2_one,
            "vrf_id":null,
            "description":"IPv4 integration range"
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let ipv4_prefix = json_body(response).await;
    let ipv4_prefix_id = Uuid::parse_str(ipv4_prefix["id"].as_str().unwrap()).unwrap();
    assert_eq!(ipv4_prefix["prefix"], "198.51.100.0/24");
    assert_eq!(ipv4_prefix["family"], 4);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/prefixes",
        Some(&owner.token),
        Some(json!({
            "prefix":"2001:db8:1::1234/64",
            "l2_domain_id":fixture.l2_one,
            "vrf_id":null
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let ipv6_prefix = json_body(response).await;
    let ipv6_prefix_id = Uuid::parse_str(ipv6_prefix["id"].as_str().unwrap()).unwrap();
    assert_eq!(ipv6_prefix["prefix"], "2001:db8:1::/64");
    assert_eq!(ipv6_prefix["family"], 6);

    // One Interface can hold multiple IPv4/IPv6 assignments.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "198.51.100.10",
            fixture.l2_one,
            None,
            Some(ipv4_prefix_id),
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let first_assignment = json_body(response).await;
    let assignment_id = first_assignment["id"].as_str().unwrap().to_owned();
    assert_eq!(
        first_assignment["interface_id"],
        fixture.interface_default_one.to_string()
    );
    assert_eq!(first_assignment["resource_name"], "ipam-fixture-server-1");
    assert_eq!(first_assignment["family"], 4);

    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "2001:db8:1::10",
            fixture.l2_one,
            None,
            Some(ipv6_prefix_id),
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    // A repeated unicast in the same L2Domain + default VRF is rejected.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_two,
            "198.51.100.10",
            fixture.l2_one,
            None,
            Some(ipv4_prefix_id),
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // The same address is valid in another L2Domain and in another VRF.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_other_l2,
            "198.51.100.10",
            fixture.l2_two,
            None,
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_vrf,
            "198.51.100.10",
            fixture.l2_one,
            Some(fixture.vrf_domain),
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    // A second device Instance in the same logical VRF Domain shares address
    // uniqueness on the same L2Domain.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_vrf_two,
            "198.51.100.10",
            fixture.l2_one,
            Some(fixture.vrf_domain),
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // The same logical VRF Domain may reuse an address in a different L2Domain.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_vrf_two,
            "198.51.100.10",
            fixture.l2_two,
            Some(fixture.vrf_domain),
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    // Assignment VRF and Interface VRF must agree exactly, including NULL.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "198.51.100.11",
            fixture.l2_one,
            Some(fixture.vrf_domain),
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // The selected Prefix must contain the address.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "203.0.113.9",
            fixture.l2_one,
            None,
            Some(ipv4_prefix_id),
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // Prefix usage counts any assigned address inside its CIDR and scope,
    // even when the caller omitted prefix_id from that assignment.
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "198.51.100.11",
            fixture.l2_one,
            None,
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    // The mutation-side resolver accepts only one fully managed Assignment
    // whose explicit Prefix, VRF, L2Domain, and Interface all agree.
    let ipv4_binding = crate::interface_address::resolve_managed_ipam_assignment(
        &db,
        owner.tenant_id,
        fixture.resource_one,
        fixture.interface_default_one,
        "198.51.100.10/24",
    )
    .await
    .expect("resolve the explicitly managed IPv4 Assignment");
    assert_eq!(ipv4_binding.cidr, "198.51.100.10/24");
    assert_eq!(ipv4_binding.linux_scope, "global");

    let ipv6_binding = crate::interface_address::resolve_managed_ipam_assignment(
        &db,
        owner.tenant_id,
        fixture.resource_one,
        fixture.interface_default_one,
        "2001:db8:1::10/64",
    )
    .await
    .expect("resolve the explicitly managed IPv6 Assignment");
    assert_eq!(ipv6_binding.cidr, "2001:db8:1::10/64");
    assert_eq!(ipv6_binding.linux_scope, "global");

    assert!(
        crate::interface_address::resolve_managed_ipam_assignment(
            &db,
            owner.tenant_id,
            fixture.resource_one,
            fixture.interface_default_two,
            "198.51.100.10/24",
        )
        .await
        .is_err(),
        "an Assignment on another Resource / Interface must not bind"
    );

    // Prefixless Assignments remain valid IPAM rows but are deliberately
    // ineligible for a mutation because the kernel prefix is not backed by IPAM.
    assert!(
        crate::interface_address::resolve_managed_ipam_assignment(
            &db,
            owner.tenant_id,
            fixture.resource_one,
            fixture.interface_default_one,
            "198.51.100.11/32",
        )
        .await
        .is_err(),
        "a Prefixless Assignment must not be accepted for mutation"
    );

    let now = Utc::now();
    let authorization = crate::entities::discovery_authorization::Model {
        id: Uuid::new_v4(),
        tenant_id: owner.tenant_id,
        source_id: Uuid::new_v4(),
        resource_id: fixture.resource_one,
        adapter_id: "linux-native".into(),
        protocols: json!(["ssh"]),
        capabilities: json!(["network.read", "network.address.write"]),
        target: json!({"interface":"eth0"}),
        credential_id: None,
        poll_interval_seconds: 300,
        read_allowed: true,
        config_change_allowed: true,
        enabled: true,
        next_run_at: now,
        consecutive_failures: 0,
        last_error_code: None,
        last_error_message: None,
        lease_until: None,
        lease_owner: None,
        created_by_principal_id: owner.principal_id,
        created_at: now,
        updated_at: now,
    };
    let normalized = json!({
        "interfaces":[{"name":"eth0"}],
        "addresses":[{"ifname":"eth0","addr_info":[
            {"local":"198.51.100.10","prefixlen":24,"scope":"global"},
            {"local":"2001:db8:1::10","prefixlen":64,"scope":"global"}
        ]}]
    });
    let projected = crate::device_discovery::project_ipam_interface_address_states(
        &db,
        &authorization,
        normalized.clone(),
    )
    .await
    .expect("project managed IPv4 and IPv6 assignment states");
    assert_eq!(
        projected["network"]["addresses"]["198.51.100.10/24"],
        "static"
    );
    assert_eq!(
        projected["network"]["addresses"]["2001:db8:1::10/64"],
        "static"
    );
    assert_eq!(
        projected["network"]["addresses"]["198.51.100.11/32"],
        "unmanaged"
    );

    let dynamic = json!({
        "interfaces":[{"name":"eth0"}],
        "addresses":[{"ifname":"eth0","addr_info":[
            {"local":"198.51.100.10","prefixlen":24,"scope":"global","protocol":"dhcp"}
        ]}]
    });
    let projected_dynamic = crate::device_discovery::project_ipam_interface_address_states(
        &db,
        &authorization,
        dynamic,
    )
    .await
    .expect("project dynamic IPAM-backed address state");
    assert_eq!(
        projected_dynamic["network"]["addresses"]["198.51.100.10/24"],
        "dynamic"
    );
    assert_eq!(
        projected_dynamic["network"]["addresses"]["2001:db8:1::10/64"],
        "absent"
    );

    // Ansible can bind to a Resource only through one unambiguous unicast
    // IPAM address. The same address reused on another Resource in a different
    // L2Domain / VRF is deliberately rejected as an ambiguous endpoint.
    crate::device_discovery::validate_ansible_resource_target_binding(
        &db,
        owner.tenant_id,
        fixture.resource_one,
        &json!({"management_address":"198.51.100.11"}),
    )
    .await
    .expect("a uniquely assigned IPAM address binds to its Resource");
    assert!(
        crate::device_discovery::validate_ansible_resource_target_binding(
            &db,
            owner.tenant_id,
            fixture.resource_two,
            &json!({"management_address":"198.51.100.11"}),
        )
        .await
        .is_err(),
        "an address assigned to another Resource must not be rebound"
    );
    assert!(
        crate::device_discovery::validate_ansible_resource_target_binding(
            &db,
            owner.tenant_id,
            fixture.resource_one,
            &json!({"management_address":"198.51.100.10"}),
        )
        .await
        .is_err(),
        "an address reused across Resources / network scopes is ambiguous for Ansible"
    );
    assert!(
        crate::device_discovery::validate_ansible_resource_target_binding(
            &db,
            owner.tenant_id,
            fixture.resource_one,
            &json!({"management_address":"198.51.100.250"}),
        )
        .await
        .is_err(),
        "an unassigned IPAM address must not be used as a Resource endpoint"
    );

    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/ipam/prefixes/{ipv4_prefix_id}/usage"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let usage = json_body(response).await;
    assert_eq!(usage["allocated_addresses"], "2");

    let response = request(
        &app,
        Method::GET,
        "/api/v1/ipam/addresses?family=6",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let addresses = json_body(response).await;
    assert!(
        addresses["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["address"] == "2001:db8:1::10")
    );

    let response = request(
        &app,
        Method::GET,
        "/api/v1/ipam/search?q=198.51.100&family=4",
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        !json_body(response).await["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // VRRP, Anycast, and Multicast have their own group/member model and their
    // addresses cannot be allocated through ordinary IPAssignment.
    for (path, name, address, virtual_router_id) in [
        ("vrrp-groups", "vrrp-test", "198.51.100.254", Some(42)),
        ("anycast-groups", "anycast-test", "198.51.100.253", None),
        ("multicast-groups", "multicast-test", "239.1.1.1", None),
        ("multicast-groups", "multicast-v6-test", "ff02::1", None),
    ] {
        let response = request(
            &app,
            Method::POST,
            &format!("/api/v1/ipam/{path}"),
            Some(&owner.token),
            Some(json!({
                "name":name,
                "address":address,
                "l2_domain_id":fixture.l2_one,
                "vrf_domain_id":if path == "vrrp-groups" { Some(fixture.vrf_domain) } else { None },
                "virtual_router_id":virtual_router_id
            })),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED, "create {path}");
        let group = json_body(response).await;
        let group_id = group["id"].as_str().unwrap();
        if path == "vrrp-groups" {
            let response = request(
                &app,
                Method::POST,
                &format!("/api/v1/ipam/{path}/{group_id}/addresses"),
                Some(&owner.token),
                Some(json!({"address":"2001:db8:1::254"})),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let response = request(
                &app,
                Method::POST,
                &format!("/api/v1/ipam/{path}/{group_id}/members"),
                Some(&owner.token),
                Some(json!({"interface_id":fixture.interface_vrf})),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CREATED);
            let response = request(
                &app,
                Method::POST,
                &format!("/api/v1/ipam/{path}/{group_id}/members"),
                Some(&owner.token),
                // VRRP member priorities are unique within the group; use a
                // distinct priority so this assertion isolates shared VRF
                // Domain membership across two device-local Instances.
                Some(json!({"interface_id":fixture.interface_vrf_two,"priority":90})),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CREATED);
        } else {
            let response = request(
                &app,
                Method::POST,
                &format!("/api/v1/ipam/{path}/{group_id}/members"),
                Some(&owner.token),
                Some(json!({"interface_id":fixture.interface_default_one})),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CREATED, "add {path} member");
        }
    }

    // Direct database updates must preserve special-group membership scope.
    let change_vrf = db
        .execute_raw(Statement::from_sql_and_values(
            db.get_database_backend(),
            "UPDATE interfaces SET vrf_id=NULL WHERE tenant_id=$1 AND id=$2",
            vec![owner.tenant_id.into(), fixture.interface_vrf.into()],
        ))
        .await;
    assert!(
        change_vrf.is_err(),
        "VRRP member Interface VRF changes must be rejected by PostgreSQL"
    );
    let remove_l2 = db
        .execute_raw(Statement::from_sql_and_values(
            db.get_database_backend(),
            "DELETE FROM interface_l2_domain_memberships WHERE tenant_id=$1 AND interface_id=$2 AND l2_domain_id=$3",
            vec![owner.tenant_id.into(), fixture.interface_vrf.into(), fixture.l2_one.into()],
        ))
        .await;
    assert!(
        remove_l2.is_err(),
        "special-group member L2 membership removal must be rejected by PostgreSQL"
    );
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/vrrp-groups",
        Some(&owner.token),
        Some(json!({
            "name":"vrrp-duplicate-address",
            "address":"198.51.100.254",
            "l2_domain_id":fixture.l2_one,
            "vrf_domain_id":fixture.vrf_domain,
            "virtual_router_id":43
        })),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "198.51.100.254",
            fixture.l2_one,
            None,
            None,
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // Two requests that race for a new address have exactly one winner.
    let concurrent_a = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_one,
            "198.51.100.99",
            fixture.l2_one,
            None,
            None,
        )),
    );
    let concurrent_b = request(
        &app,
        Method::POST,
        "/api/v1/ipam/assignments",
        Some(&owner.token),
        Some(assignment_payload(
            fixture.interface_default_two,
            "198.51.100.99",
            fixture.l2_one,
            None,
            None,
        )),
    );
    let (response_a, response_b) = tokio::join!(concurrent_a, concurrent_b);
    let statuses = [response_a.status(), response_b.status()];
    assert!(statuses.contains(&StatusCode::CREATED));
    assert!(statuses.contains(&StatusCode::CONFLICT));

    // Another tenant cannot retrieve this Prefix even with its own IPAM grants.
    let response = request(
        &app,
        Method::GET,
        &format!("/api/v1/ipam/prefixes/{ipv4_prefix_id}"),
        Some(&other.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // Releasing an assignment is audited and returns No Content.
    let response = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/ipam/assignments/{assignment_id}"),
        Some(&owner.token),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}
