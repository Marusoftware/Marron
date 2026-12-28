use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post, put},
};
use sea_orm::{
    ColumnTrait, DatabaseConnection, DbErr, EntityTrait, QueryFilter, RuntimeErr, SqlErr,
    TransactionTrait,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::time::timeout;
use tower_http::{limit::RequestBodyLimitLayer, trace::TraceLayer};
use tracing::error;
use uuid::Uuid;

use crate::{
    adapters::{self, AdapterRegistry, AdapterRequest, CapabilitySet},
    auth::{self, AuthContext},
    device_discovery::{self, DeviceDiscoveryError},
    discovery::{self, DiscoveryError},
    jam::{self, JamError},
    map_groups::{self, GroupError},
    maps::{self, CreateMap, CreateView, GraphLimits, MapError, UpsertLayoutItem},
    network::{self, NetworkError},
    operations::{self, adapter::OperationsAdapterBridge},
    protection,
    racks::{self, RackError},
    relations::{self, CreateError as RelationCreateError, CreateRelation, UpdateRelation},
    resources::{self, CreateResource, UpdateResource},
    vault::CredentialVault,
};

#[cfg(test)]
use crate::operations::adapter::UnavailableOperationsAdapterBridge;

#[derive(Clone)]
struct AppState {
    db: DatabaseConnection,
    login_limiter: LoginRateLimiter,
    adapters: AdapterRegistry,
    credential_vault: Option<Arc<CredentialVault>>,
    adapter_bridge: Arc<dyn OperationsAdapterBridge>,
}

#[derive(Clone, Default)]
struct LoginRateLimiter {
    attempts: Arc<Mutex<HashMap<String, VecDeque<Instant>>>>,
}

impl LoginRateLimiter {
    async fn reserve(&self, username: &str) -> bool {
        const WINDOW: Duration = Duration::from_secs(15 * 60);
        const MAX_ATTEMPTS: usize = 5;
        let key = username.trim().to_ascii_lowercase();
        let now = Instant::now();
        let mut attempts = self.attempts.lock().await;
        if !attempts.contains_key(&key) && attempts.len() >= 10_000 {
            attempts.retain(|_, history| {
                while history
                    .front()
                    .is_some_and(|time| now.duration_since(*time) >= WINDOW)
                {
                    history.pop_front();
                }
                !history.is_empty()
            });
            if attempts.len() >= 10_000 {
                return false;
            }
        }
        let history = attempts.entry(key.clone()).or_default();
        while history
            .front()
            .is_some_and(|time| now.duration_since(*time) >= WINDOW)
        {
            history.pop_front();
        }
        if history.len() >= MAX_ATTEMPTS {
            return false;
        }
        history.push_back(now);
        true
    }

    async fn clear(&self, username: &str) {
        self.attempts
            .lock()
            .await
            .remove(&username.trim().to_ascii_lowercase());
    }
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(ErrorBody { error: self.1 })).into_response()
    }
}

#[derive(Deserialize)]
struct ListQuery {
    limit: Option<i64>,
}

#[derive(Deserialize)]
struct ReconciliationListQuery {
    limit: Option<i64>,
    offset: Option<i64>,
    status: Option<String>,
    resource_id: Option<Uuid>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelReconciliationInput {
    expected_revision: i64,
    reason: String,
}

#[derive(Deserialize)]
struct EffectiveProtectionQuery {
    resource_id: Uuid,
    action: String,
}

#[derive(Deserialize)]
struct GraphQuery {
    resource_limit: Option<u64>,
    relation_limit: Option<u64>,
}

#[derive(Deserialize)]
struct NetworkListQuery {
    limit: Option<i64>,
    resource_id: Option<Uuid>,
    interface_id: Option<Uuid>,
    bridge_interface_id: Option<Uuid>,
    port_id: Option<Uuid>,
    scope_interface_id: Option<Uuid>,
}

#[derive(Serialize)]
struct ItemList<T> {
    items: Vec<T>,
}

#[derive(Serialize)]
struct ResourceList {
    items: Vec<resources::Resource>,
}

#[derive(Serialize)]
struct RelationList {
    items: Vec<relations::Relation>,
}

#[derive(Serialize)]
struct MapList {
    items: Vec<maps::Map>,
}

#[derive(Serialize)]
struct ViewList {
    items: Vec<maps::View>,
}

#[derive(Serialize)]
struct PolicyList {
    items: Vec<auth::PolicyRule>,
}

#[derive(Serialize)]
struct UserList {
    items: Vec<auth::UserSummary>,
}

#[derive(Serialize)]
struct AuditList {
    items: Vec<auth::AuditRecord>,
}

#[derive(Serialize)]
struct SourceList {
    items: Vec<discovery::Source>,
}

#[derive(Serialize)]
struct CandidateList {
    items: Vec<discovery::Candidate>,
}

#[derive(Serialize)]
struct ObservationList {
    items: Vec<discovery::Observation>,
}

#[derive(Serialize)]
struct ObservationResponse {
    candidate: discovery::Candidate,
    observation: discovery::Observation,
}

#[derive(Serialize)]
struct AgentList {
    items: Vec<jam::Agent>,
}

#[cfg(test)]
pub fn router(db: DatabaseConnection) -> Router {
    let adapters = adapters::default_registry();
    let credential_vault = match CredentialVault::from_env() {
        Ok(vault) => vault.map(Arc::new),
        Err(message) => {
            error!(%message, "credential vault is unavailable");
            None
        }
    };
    router_with_components(
        db,
        adapters,
        credential_vault,
        Arc::new(UnavailableOperationsAdapterBridge),
    )
}

#[cfg(test)]
pub fn router_with_components(
    db: DatabaseConnection,
    adapters: AdapterRegistry,
    credential_vault: Option<Arc<CredentialVault>>,
    adapter_bridge: Arc<dyn OperationsAdapterBridge>,
) -> Router {
    router_with_components_and_job_registry(
        db,
        adapters,
        credential_vault,
        adapter_bridge,
        crate::jobs::JobRegistry::new(),
    )
}

pub fn router_with_components_and_job_registry(
    db: DatabaseConnection,
    adapters: AdapterRegistry,
    credential_vault: Option<Arc<CredentialVault>>,
    adapter_bridge: Arc<dyn OperationsAdapterBridge>,
    job_registry: crate::jobs::JobRegistry,
) -> Router {
    let state = AppState {
        db,
        login_limiter: LoginRateLimiter::default(),
        adapters,
        credential_vault,
        adapter_bridge,
    };
    let protected = Router::new()
        .route("/api/v1/auth/me", get(auth_me))
        .route("/api/v1/auth/logout", post(auth_logout))
        .route("/api/v1/users", get(list_users).post(create_user))
        .route("/api/v1/users/{principal_id}", patch(set_user_disabled))
        .route(
            "/api/v1/users/{principal_id}/password",
            put(reset_user_password),
        )
        .route(
            "/api/v1/resources",
            get(list_resources).post(create_resource),
        )
        .route(
            "/api/v1/resources/{resource_id}",
            get(get_resource)
                .patch(update_resource)
                .delete(delete_resource),
        )
        .route(
            "/api/v1/relations",
            get(list_relations).post(create_relation),
        )
        .route(
            "/api/v1/relations/{relation_id}",
            patch(update_relation).delete(delete_relation),
        )
        .route(
            "/api/v1/interfaces",
            get(list_interfaces).post(create_interface),
        )
        .route(
            "/api/v1/interfaces/{interface_id}",
            get(get_interface)
                .patch(update_interface)
                .delete(delete_interface),
        )
        .route(
            "/api/v1/interfaces/{interface_id}/port-binding",
            get(get_interface_port_binding)
                .put(set_interface_port_binding)
                .delete(delete_interface_port_binding),
        )
        .route("/api/v1/ports", get(list_ports).post(create_port))
        .route(
            "/api/v1/ports/{port_id}",
            get(get_port).patch(update_port).delete(delete_port),
        )
        .route(
            "/api/v1/port-links",
            get(list_port_links).post(create_port_link),
        )
        .route(
            "/api/v1/port-links/{link_id}",
            patch(update_port_link).delete(delete_port_link),
        )
        .route("/api/v1/racks", get(list_racks).post(create_rack))
        .route(
            "/api/v1/racks/{rack_id}",
            get(get_rack).patch(update_rack).delete(delete_rack),
        )
        .route("/api/v1/racks/{rack_id}/mounts", post(add_rack_mount))
        .route(
            "/api/v1/racks/{rack_id}/mounts/{mount_id}",
            delete(remove_rack_mount),
        )
        .route(
            "/api/v1/interface-relations",
            get(list_interface_relations).post(create_interface_relation),
        )
        .route(
            "/api/v1/interface-relations/{relation_id}",
            get(get_interface_relation)
                .patch(update_interface_relation)
                .delete(delete_interface_relation),
        )
        .route("/api/v1/vrfs", get(list_vrfs).post(create_vrf))
        .route(
            "/api/v1/vrfs/{vrf_id}",
            get(get_vrf).patch(update_vrf).delete(delete_vrf),
        )
        .route(
            "/api/v1/vrf-domains",
            get(list_vrf_domains).post(create_vrf_domain),
        )
        .route(
            "/api/v1/vrf-domains/{domain_id}",
            get(get_vrf_domain)
                .patch(update_vrf_domain)
                .delete(delete_vrf_domain),
        )
        .route(
            "/api/v1/l2-domains",
            get(list_l2_domains).post(create_l2_domain),
        )
        .route(
            "/api/v1/l2-domains/{domain_id}",
            get(get_l2_domain)
                .patch(update_l2_domain)
                .delete(delete_l2_domain),
        )
        .route(
            "/api/v1/l2-domains/{domain_id}/vlans",
            get(list_l2_domain_vlans).post(add_l2_domain_vlan),
        )
        .route(
            "/api/v1/l2-domains/{domain_id}/vlans/{vlan_record_id}",
            delete(remove_l2_domain_vlan),
        )
        .route("/api/v1/vlans", get(list_vlans).post(create_vlan))
        .route(
            "/api/v1/vlans/{vlan_record_id}",
            get(get_vlan).patch(update_vlan).delete(delete_vlan),
        )
        .route(
            "/api/v1/interface-l2-domain-memberships",
            get(list_interface_l2_domain_memberships).post(create_interface_l2_domain_membership),
        )
        .route(
            "/api/v1/interface-l2-domain-memberships/{membership_id}",
            delete(delete_interface_l2_domain_membership),
        )
        .route(
            "/api/v1/bridge-vlan-memberships",
            get(list_bridge_vlan_memberships).post(create_bridge_vlan_membership),
        )
        .route(
            "/api/v1/bridge-vlan-memberships/{membership_id}",
            patch(update_bridge_vlan_membership).delete(delete_bridge_vlan_membership),
        )
        .route("/api/v1/cables", get(list_cables).post(create_cable))
        .route(
            "/api/v1/cables/{cable_id}",
            get(get_cable).patch(update_cable).delete(delete_cable),
        )
        .route(
            "/api/v1/connections",
            get(list_connections).post(create_connection),
        )
        .route(
            "/api/v1/connections/{connection_id}",
            get(get_connection)
                .patch(update_connection)
                .delete(delete_connection),
        )
        .route("/api/v1/maps", get(list_maps).post(create_map))
        .route("/api/v1/maps/{map_id}", delete(delete_map))
        .route(
            "/api/v1/maps/{map_id}/views",
            get(list_views).post(create_view),
        )
        .route("/api/v1/maps/{map_id}/views/{view_id}", delete(delete_view))
        .route(
            "/api/v1/map-views/{view_id}/layout",
            put(upsert_layout_item),
        )
        .route(
            "/api/v1/map-views/{view_id}/layout/{resource_id}",
            delete(delete_layout_item),
        )
        .route(
            "/api/v1/maps/{map_id}/views/{view_id}/graph",
            get(get_map_graph),
        )
        .route(
            "/api/v1/map-views/{view_id}/groups",
            get(list_map_groups).post(create_map_group),
        )
        .route(
            "/api/v1/map-groups/{group_id}",
            get(get_map_group).delete(delete_map_group),
        )
        .route(
            "/api/v1/map-groups/{group_id}/members",
            post(add_map_group_member),
        )
        .route(
            "/api/v1/map-groups/{group_id}/members/{member_id}",
            delete(remove_map_group_member),
        )
        .route("/api/v1/policies", get(list_policies).post(create_policy))
        .route("/api/v1/policies/{policy_id}", delete(delete_policy))
        .route("/api/v1/audit", get(list_audit_events))
        .route("/api/v1/reconciliations", get(list_reconciliations))
        .route(
            "/api/v1/reconciliations/{reconciliation_id}",
            get(get_reconciliation),
        )
        .route(
            "/api/v1/reconciliations/{reconciliation_id}/events",
            get(list_reconciliation_events),
        )
        .route(
            "/api/v1/reconciliations/{reconciliation_id}/cancel",
            post(cancel_reconciliation),
        )
        .route("/api/v1/adapters", get(list_adapters))
        .route(
            "/api/v1/adapters/{adapter_id}/capabilities",
            get(get_adapter_capabilities),
        )
        .route(
            "/api/v1/resources/{resource_id}/adapters/{adapter_id}/capabilities",
            post(get_resource_adapter_capabilities),
        )
        .route("/api/v1/device-credentials", post(create_device_credential))
        .route(
            "/api/v1/discovery/authorizations",
            get(list_discovery_authorizations).post(create_discovery_authorization),
        )
        .route(
            "/api/v1/discovery/authorizations/{authorization_id}",
            patch(update_discovery_authorization),
        )
        .route(
            "/api/v1/discovery/authorizations/{authorization_id}/run",
            post(run_discovery_authorization),
        )
        .route(
            "/api/v1/resources/{resource_id}/observations",
            get(list_device_observations),
        )
        .route(
            "/api/v1/resources/{resource_id}/snapshots",
            get(list_device_snapshots),
        )
        .route(
            "/api/v1/resources/{resource_id}/desired-state",
            get(get_resource_desired_state).put(put_resource_desired_state),
        )
        .route(
            "/api/v1/resources/{resource_id}/drift",
            get(list_resource_drift),
        )
        .route(
            "/api/v1/drift/{drift_id}/decision",
            post(decide_resource_drift),
        )
        .route(
            "/api/v1/reconciliations/{reconciliation_id}/plan",
            post(create_reconciliation_operation_plan),
        )
        .route(
            "/api/v1/reconciliations/{reconciliation_id}/work-plan-task",
            post(create_reconciliation_work_plan_task),
        )
        .route(
            "/api/v1/resources/{resource_id}/adapters/{adapter_id}/plan",
            post(plan_device_change),
        )
        .route(
            "/api/v1/resources/{resource_id}/adapters/{adapter_id}/verify",
            post(verify_device_change),
        )
        .route(
            "/api/v1/resources/{resource_id}/adapters/{adapter_id}/backup",
            post(backup_device_config),
        )
        .route(
            "/api/v1/resources/{resource_id}/config-backups",
            get(list_resource_config_backups),
        )
        .route(
            "/api/v1/resources/{resource_id}/config-backups/{backup_id}",
            get(get_resource_config_backup),
        )
        .route(
            "/api/v1/operations/plans",
            get(list_operation_plans).post(create_operation_plan),
        )
        .route(
            "/api/v1/operations/plans/{plan_id}",
            get(get_operation_plan),
        )
        .route(
            "/api/v1/operations/plans/{plan_id}/preview",
            post(preview_operation_plan),
        )
        .route(
            "/api/v1/operations/plans/{plan_id}/approvals",
            post(approve_operation_plan),
        )
        .route(
            "/api/v1/operations/plans/{plan_id}/apply",
            post(apply_operation_plan),
        )
        .route(
            "/api/v1/operations/plans/{plan_id}/verify",
            post(verify_operation_plan),
        )
        .route(
            "/api/v1/operations/plans/{plan_id}/rollback",
            post(rollback_operation_plan),
        )
        .route(
            "/api/v1/operations/runs/{run_id}/resolutions",
            get(list_operation_run_resolutions),
        )
        .route(
            "/api/v1/operations/runs/{run_id}/resolve",
            post(resolve_operation_run),
        )
        .route(
            "/api/v1/operations/protections",
            get(list_resource_protections).post(create_resource_protection),
        )
        .route(
            "/api/v1/operations/protections/effective",
            get(get_effective_protection_decision),
        )
        .route(
            "/api/v1/operations/protections/{protection_id}",
            delete(release_resource_protection),
        )
        .route(
            "/api/v1/discovery/sources",
            get(list_sources).post(create_source),
        )
        .route(
            "/api/v1/discovery/sources/{source_id}/observations",
            post(ingest_observation),
        )
        .route("/api/v1/discovery/candidates", get(list_candidates))
        .route(
            "/api/v1/discovery/candidates/{candidate_id}/observations",
            get(list_observations),
        )
        .route(
            "/api/v1/discovery/candidates/{candidate_id}/register",
            post(register_candidate),
        )
        .route("/api/v1/jam/enrollments", post(create_jam_enrollment))
        .route(
            "/api/v1/jam/enrollments/{enrollment_id}",
            delete(revoke_jam_enrollment),
        )
        .route("/api/v1/jam/agents", get(list_jam_agents))
        .route(
            "/api/v1/jam/agents/{principal_id}",
            delete(revoke_jam_agent),
        )
        .route("/api/v1/jam/heartbeat", post(jam_heartbeat))
        .route("/api/v1/jam/capabilities", put(jam_capabilities))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    let ipam_routes = crate::ipam_httpapi::router(state.db.clone());
    let workplan_routes =
        crate::workplans_httpapi::router_with_registry(state.db.clone(), job_registry);
    let maintenance_routes = crate::maintenance_httpapi::router(state.db.clone());
    Router::new()
        .route("/healthz", get(liveness))
        .route("/readyz", get(readiness))
        .route("/api/v1/auth/login", post(auth_login))
        .route("/api/v1/jam/enroll", post(enroll_jam))
        .merge(protected)
        .layer(RequestBodyLimitLayer::new(1024 * 1024))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
        .merge(ipam_routes)
        .merge(workplan_routes)
        .merge(maintenance_routes)
}

async fn require_auth(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let authorization = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    match auth::authenticate(&state.db, authorization).await {
        Ok(Some(context)) => {
            request.extensions_mut().insert(context);
            next.run(request).await
        }
        Ok(None) => {
            ApiError(StatusCode::UNAUTHORIZED, "authentication required".into()).into_response()
        }
        Err(database_error) => {
            error!(%database_error, "authenticate request failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not authenticate request".into(),
            )
            .into_response()
        }
    }
}

async fn liveness() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn readiness(State(state): State<AppState>) -> Result<Json<serde_json::Value>, ApiError> {
    let check = timeout(Duration::from_secs(2), state.db.ping()).await;
    match check {
        Ok(Ok(())) => Ok(Json(serde_json::json!({"status": "ready"}))),
        Ok(Err(database_error)) => {
            error!(%database_error, "database readiness check failed");
            Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable".into(),
            ))
        }
        Err(_) => Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable".into(),
        )),
    }
}

async fn auth_login(
    State(state): State<AppState>,
    Json(input): Json<auth::LoginInput>,
) -> Result<Json<auth::SessionResponse>, ApiError> {
    let login_key = input.username.clone();
    if !state.login_limiter.reserve(&login_key).await {
        return Err(ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            "too many login attempts; retry after 15 minutes".into(),
        ));
    }
    match auth::login(&state.db, input).await {
        Ok(Some(session)) => {
            state.login_limiter.clear(&login_key).await;
            Ok(Json(session))
        }
        Ok(None) => Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "invalid username or password".into(),
        )),
        Err(auth_error) => Err(auth_error_to_api(auth_error)),
    }
}

async fn auth_me(Extension(context): Extension<AuthContext>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "principal_id": context.principal_id,
        "tenant_id": context.tenant_id,
        "kind": context.kind,
        "is_system_admin": context.is_system_admin
    }))
}

async fn auth_logout(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> Result<StatusCode, ApiError> {
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin logout transaction failed"))?;
    auth::logout(&transaction, &context)
        .await
        .map_err(|error| database_api_error(error, "logout failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit logout transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_users(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<UserList>, ApiError> {
    require_action(&state.db, &context, "users:manage", None).await?;
    let items = auth::list_users(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list users failed"))?;
    Ok(Json(UserList { items }))
}

async fn create_user(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<auth::CreateUserInput>,
) -> Result<(StatusCode, Json<auth::UserSummary>), ApiError> {
    require_action(&state.db, &context, "users:manage", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin user creation transaction failed"))?;
    let created = auth::create_user(&transaction, context.tenant_id, input)
        .await
        .map_err(auth_error_to_api)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "user.created",
        serde_json::json!({ "principal_id": created.principal_id, "username": created.username }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit user creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit user creation transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn set_user_disabled(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<Uuid>,
    Json(input): Json<auth::SetUserDisabledInput>,
) -> Result<Json<auth::UserSummary>, ApiError> {
    require_action(&state.db, &context, "users:manage", None).await?;
    if principal_id == context.principal_id && input.disabled {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "cannot disable the currently authenticated account".into(),
        ));
    }
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin user update transaction failed"))?;
    let updated = auth::set_user_disabled(
        &transaction,
        context.tenant_id,
        principal_id,
        input.disabled,
    )
    .await
    .map_err(auth_error_to_api)?
    .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "user not found".into()))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "user.status_changed",
        serde_json::json!({ "principal_id": principal_id, "disabled": updated.disabled }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit user status update failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit user update transaction failed"))?;
    Ok(Json(updated))
}

async fn reset_user_password(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<Uuid>,
    Json(input): Json<auth::ResetPasswordInput>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "users:manage", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin password reset transaction failed")
        })?;
    if !auth::reset_user_password(&transaction, context.tenant_id, principal_id, input)
        .await
        .map_err(auth_error_to_api)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "user not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "user.password_reset",
        serde_json::json!({ "principal_id": principal_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit password reset failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit password reset transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_resource(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
) -> Result<Json<resources::Resource>, ApiError> {
    require_action(&state.db, &context, "resources:read", Some(resource_id)).await?;
    let resource = resources::get(&state.db, context.tenant_id, resource_id)
        .await
        .map_err(|error| database_api_error(error, "get resource failed"))?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "resource not found".into()))?;
    Ok(Json(resource))
}

async fn list_resources(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ResourceList>, ApiError> {
    require_action(&state.db, &context, "resources:read", None).await?;
    let limit = parse_limit(query.limit)?;
    let items = resources::list(&state.db, context.tenant_id, limit)
        .await
        .map_err(|database_error| database_api_error(database_error, "list resources failed"))?;
    Ok(Json(ResourceList { items }))
}

async fn create_resource(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<CreateResource>,
) -> Result<(StatusCode, Json<resources::Resource>), ApiError> {
    require_action(&state.db, &context, "resources:write", None).await?;
    let input = resources::validate(input)
        .map_err(|message| ApiError(StatusCode::BAD_REQUEST, message.into()))?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin resource transaction failed"))?;
    let created = resources::create(&transaction, context.tenant_id, input)
        .await
        .map_err(|database_error| database_api_error(database_error, "create resource failed"))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(created.id),
        "resource.created",
        serde_json::json!({ "kind": created.kind, "name": created.name }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit resource creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit resource transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_resource(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
    Json(input): Json<UpdateResource>,
) -> Result<Json<resources::Resource>, ApiError> {
    require_action(&state.db, &context, "resources:write", Some(resource_id)).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin resource transaction failed"))?;
    let updated = resources::update(&transaction, context.tenant_id, resource_id, input)
        .await
        .map_err(|error| match error {
            DbErr::Custom(message) => ApiError(StatusCode::BAD_REQUEST, message),
            other => database_api_error(other, "update resource failed"),
        })?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "resource not found".into()))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource_id),
        "resource.updated",
        serde_json::json!({ "kind": updated.kind, "name": updated.name }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit resource update failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit resource transaction failed"))?;
    Ok(Json(updated))
}

async fn delete_resource(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "resources:delete", Some(resource_id)).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin resource transaction failed"))?;
    if !resources::delete(&transaction, context.tenant_id, resource_id)
        .await
        .map_err(|error| database_api_error(error, "delete resource failed"))?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "resource not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "resource.deleted",
        serde_json::json!({ "resource_id": resource_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit resource deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit resource transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_relations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<RelationList>, ApiError> {
    require_action(&state.db, &context, "relations:read", None).await?;
    let items = relations::list(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list relations failed"))?;
    Ok(Json(RelationList { items }))
}

async fn create_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<CreateRelation>,
) -> Result<(StatusCode, Json<relations::Relation>), ApiError> {
    require_action(&state.db, &context, "relations:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin relation transaction failed"))?;
    let created = relations::create(&transaction, context.tenant_id, input)
        .await
        .map_err(relation_create_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "relation.created",
        serde_json::json!({ "relation_id": created.id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit relation creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit relation transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(relation_id): Path<Uuid>,
    Json(input): Json<UpdateRelation>,
) -> Result<Json<relations::Relation>, ApiError> {
    require_action(&state.db, &context, "relations:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin relation transaction failed"))?;
    let updated = relations::update(&transaction, context.tenant_id, relation_id, input)
        .await
        .map_err(relation_create_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "relation not found".into()))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "relation.updated",
        serde_json::json!({ "relation_id": updated.id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit relation update failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit relation transaction failed"))?;
    Ok(Json(updated))
}

async fn delete_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(relation_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "relations:delete", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin relation transaction failed"))?;
    if !relations::delete(&transaction, context.tenant_id, relation_id)
        .await
        .map_err(|error| database_api_error(error, "delete relation failed"))?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "relation not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "relation.deleted",
        serde_json::json!({ "relation_id": relation_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit relation deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit relation transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_interfaces(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::Interface>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_interfaces(
        &state.db,
        context.tenant_id,
        query.resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_interface(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(interface_id): Path<Uuid>,
) -> Result<Json<network::Interface>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_interface(&state.db, context.tenant_id, interface_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "interface not found".into()))?;
    Ok(Json(item))
}

async fn create_interface(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateInterface>,
) -> Result<(StatusCode, Json<network::Interface>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_interface(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_interface(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(interface_id): Path<Uuid>,
    Json(input): Json<network::UpdateInterface>,
) -> Result<Json<network::Interface>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_interface(&state.db, context.tenant_id, interface_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "interface not found".into()))?;
    Ok(Json(item))
}

async fn delete_interface(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(interface_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_interface(&state.db, context.tenant_id, interface_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "interface not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn get_interface_port_binding(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(interface_id): Path<Uuid>,
) -> Result<Json<Option<network::InterfacePortBinding>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    Ok(Json(
        network::get_interface_port_binding(&state.db, context.tenant_id, interface_id)
            .await
            .map_err(network_api_error)?,
    ))
}

async fn set_interface_port_binding(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(interface_id): Path<Uuid>,
    Json(input): Json<network::SetInterfacePortBinding>,
) -> Result<Json<network::InterfacePortBinding>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    Ok(Json(
        network::set_interface_port_binding(&state.db, context.tenant_id, interface_id, input)
            .await
            .map_err(network_api_error)?,
    ))
}

async fn delete_interface_port_binding(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(interface_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_interface_port_binding(&state.db, context.tenant_id, interface_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "interface port binding not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_ports(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::Port>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_ports(
        &state.db,
        context.tenant_id,
        query.resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_port(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(port_id): Path<Uuid>,
) -> Result<Json<network::Port>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_port(&state.db, context.tenant_id, port_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "port not found".into()))?;
    Ok(Json(item))
}

async fn create_port(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreatePort>,
) -> Result<(StatusCode, Json<network::Port>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_port(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn list_port_links(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::PortLink>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_port_links(
        &state.db,
        context.tenant_id,
        query.port_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn create_port_link(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreatePortLink>,
) -> Result<(StatusCode, Json<network::PortLink>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin PortLink transaction failed"))?;
    let item = network::create_port_link(&transaction, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "network.port_link_created",
        serde_json::json!({
            "port_link_id": item.id,
            "source_port_id": item.source_port_id,
            "target_port_id": item.target_port_id,
            "kind": item.kind
        }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit PortLink creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit PortLink transaction failed"))?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn delete_port_link(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(link_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin PortLink transaction failed"))?;
    if !network::delete_port_link(&transaction, context.tenant_id, link_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "PortLink not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "network.port_link_deleted",
        serde_json::json!({ "port_link_id": link_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit PortLink deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit PortLink transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn update_port_link(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(link_id): Path<Uuid>,
    Json(input): Json<network::UpdatePortLink>,
) -> Result<Json<network::PortLink>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin PortLink transaction failed"))?;
    let item = network::update_port_link(&transaction, context.tenant_id, link_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "PortLink not found".into()))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "network.port_link_updated",
        serde_json::json!({
            "port_link_id": item.id,
            "source_port_id": item.source_port_id,
            "target_port_id": item.target_port_id,
            "kind": item.kind
        }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit PortLink update failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit PortLink transaction failed"))?;
    Ok(Json(item))
}

async fn list_racks(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ItemList<racks::RackDetails>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = racks::list_racks(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(rack_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_rack(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(rack_id): Path<Uuid>,
) -> Result<Json<racks::RackDetails>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = racks::get_rack(&state.db, context.tenant_id, rack_id)
        .await
        .map_err(rack_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "Rack not found".into()))?;
    Ok(Json(item))
}

async fn create_rack(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<racks::CreateRack>,
) -> Result<(StatusCode, Json<racks::RackDetails>), ApiError> {
    require_action(
        &state.db,
        &context,
        "network:write",
        Some(input.resource_id),
    )
    .await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin Rack transaction failed"))?;
    let item = racks::create_rack(&transaction, context.tenant_id, input)
        .await
        .map_err(rack_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(item.resource_id),
        "rack.created",
        serde_json::json!({ "rack_id": item.id, "total_units": item.total_units }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Rack creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Rack transaction failed"))?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_rack(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(rack_id): Path<Uuid>,
    Json(input): Json<racks::UpdateRack>,
) -> Result<Json<racks::RackDetails>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin Rack transaction failed"))?;
    let item = racks::update_rack(&transaction, context.tenant_id, rack_id, input)
        .await
        .map_err(rack_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "Rack not found".into()))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(item.resource_id),
        "rack.updated",
        serde_json::json!({ "rack_id": item.id, "total_units": item.total_units }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Rack update failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Rack transaction failed"))?;
    Ok(Json(item))
}

async fn delete_rack(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(rack_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin Rack transaction failed"))?;
    if !racks::delete_rack(&transaction, context.tenant_id, rack_id)
        .await
        .map_err(rack_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "Rack not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "rack.deleted",
        serde_json::json!({ "rack_id": rack_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Rack deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Rack transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn add_rack_mount(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(rack_id): Path<Uuid>,
    Json(input): Json<racks::CreateRackMount>,
) -> Result<(StatusCode, Json<racks::RackMount>), ApiError> {
    require_action(
        &state.db,
        &context,
        "network:write",
        Some(input.resource_id),
    )
    .await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin Rack mount transaction failed"))?;
    let item = racks::add_mount(&transaction, context.tenant_id, rack_id, input)
        .await
        .map_err(rack_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(item.mounted_resource_id),
        "rack.resource_mounted",
        serde_json::json!({
            "rack_id": rack_id,
            "mount_id": item.id,
            "start_u": item.start_u,
            "height_u": item.height_u,
            "side": item.side
        }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Rack mount failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Rack mount transaction failed"))?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn remove_rack_mount(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((rack_id, mount_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin Rack mount transaction failed"))?;
    if !racks::remove_mount(&transaction, context.tenant_id, rack_id, mount_id)
        .await
        .map_err(rack_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "Rack mount not found".into(),
        ));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "rack.resource_unmounted",
        serde_json::json!({ "rack_id": rack_id, "mount_id": mount_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Rack unmount failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Rack mount transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn update_port(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(port_id): Path<Uuid>,
    Json(input): Json<network::UpdatePort>,
) -> Result<Json<network::Port>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_port(&state.db, context.tenant_id, port_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "port not found".into()))?;
    Ok(Json(item))
}

async fn delete_port(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(port_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_port(&state.db, context.tenant_id, port_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "port not found".into()));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_interface_relations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::InterfaceRelation>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_interface_relations(
        &state.db,
        context.tenant_id,
        query.interface_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_interface_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(relation_id): Path<Uuid>,
) -> Result<Json<network::InterfaceRelation>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_interface_relation(&state.db, context.tenant_id, relation_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "interface relation not found".into()))?;
    Ok(Json(item))
}

async fn create_interface_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateInterfaceRelation>,
) -> Result<(StatusCode, Json<network::InterfaceRelation>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_interface_relation(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_interface_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(relation_id): Path<Uuid>,
    Json(input): Json<network::UpdateInterfaceRelation>,
) -> Result<Json<network::InterfaceRelation>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_interface_relation(&state.db, context.tenant_id, relation_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "interface relation not found".into()))?;
    Ok(Json(item))
}

async fn delete_interface_relation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(relation_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_interface_relation(&state.db, context.tenant_id, relation_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "interface relation not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_vrfs(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::Vrf>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_vrfs(
        &state.db,
        context.tenant_id,
        query.resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_vrf(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vrf_id): Path<Uuid>,
) -> Result<Json<network::Vrf>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_vrf(&state.db, context.tenant_id, vrf_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "VRF not found".into()))?;
    Ok(Json(item))
}

async fn create_vrf(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateVrf>,
) -> Result<(StatusCode, Json<network::Vrf>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_vrf(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_vrf(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vrf_id): Path<Uuid>,
    Json(input): Json<network::UpdateVrf>,
) -> Result<Json<network::Vrf>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_vrf(&state.db, context.tenant_id, vrf_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "VRF not found".into()))?;
    Ok(Json(item))
}

async fn delete_vrf(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vrf_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_vrf(&state.db, context.tenant_id, vrf_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "VRF not found".into()));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_vrf_domains(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::VrfDomain>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_vrf_domains(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_vrf_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
) -> Result<Json<network::VrfDomain>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_vrf_domain(&state.db, context.tenant_id, domain_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "VRF Domain not found".into()))?;
    Ok(Json(item))
}

async fn create_vrf_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateVrfDomain>,
) -> Result<(StatusCode, Json<network::VrfDomain>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_vrf_domain(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_vrf_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
    Json(input): Json<network::UpdateVrfDomain>,
) -> Result<Json<network::VrfDomain>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_vrf_domain(&state.db, context.tenant_id, domain_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "VRF Domain not found".into()))?;
    Ok(Json(item))
}

async fn delete_vrf_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_vrf_domain(&state.db, context.tenant_id, domain_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "VRF Domain not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_l2_domains(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ItemList<network::L2Domain>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_l2_domains(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_l2_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
) -> Result<Json<network::L2Domain>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_l2_domain(&state.db, context.tenant_id, domain_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "L2 domain not found".into()))?;
    Ok(Json(item))
}

async fn create_l2_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateL2Domain>,
) -> Result<(StatusCode, Json<network::L2Domain>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_l2_domain(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_l2_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
    Json(input): Json<network::UpdateL2Domain>,
) -> Result<Json<network::L2Domain>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_l2_domain(&state.db, context.tenant_id, domain_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "L2 domain not found".into()))?;
    Ok(Json(item))
}

async fn delete_l2_domain(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_l2_domain(&state.db, context.tenant_id, domain_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "L2 domain not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_l2_domain_vlans(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ItemList<network::L2DomainVlan>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_l2_domain_vlans(
        &state.db,
        context.tenant_id,
        domain_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn add_l2_domain_vlan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(domain_id): Path<Uuid>,
    Json(input): Json<network::AddL2DomainVlan>,
) -> Result<(StatusCode, Json<network::L2DomainVlan>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::add_l2_domain_vlan(&state.db, context.tenant_id, domain_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn remove_l2_domain_vlan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((domain_id, vlan_record_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::remove_l2_domain_vlan(&state.db, context.tenant_id, domain_id, vlan_record_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "L2 domain VLAN mapping not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_vlans(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::Vlan>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_vlans(
        &state.db,
        context.tenant_id,
        query.resource_id,
        query.scope_interface_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_vlan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vlan_record_id): Path<Uuid>,
) -> Result<Json<network::Vlan>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_vlan(&state.db, context.tenant_id, vlan_record_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "VLAN not found".into()))?;
    Ok(Json(item))
}

async fn create_vlan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateVlan>,
) -> Result<(StatusCode, Json<network::Vlan>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_vlan(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_vlan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vlan_record_id): Path<Uuid>,
    Json(input): Json<network::UpdateVlan>,
) -> Result<Json<network::Vlan>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_vlan(&state.db, context.tenant_id, vlan_record_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "VLAN not found".into()))?;
    Ok(Json(item))
}

async fn delete_vlan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vlan_record_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_vlan(&state.db, context.tenant_id, vlan_record_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "VLAN not found".into()));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_interface_l2_domain_memberships(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::InterfaceL2DomainMembership>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_interface_l2_domain_memberships(
        &state.db,
        context.tenant_id,
        query.interface_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn create_interface_l2_domain_membership(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateInterfaceL2DomainMembership>,
) -> Result<(StatusCode, Json<network::InterfaceL2DomainMembership>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_interface_l2_domain_membership(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn delete_interface_l2_domain_membership(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(membership_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_interface_l2_domain_membership(&state.db, context.tenant_id, membership_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "interface L2 domain membership not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_bridge_vlan_memberships(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::BridgeVlanMembership>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_bridge_vlan_memberships(
        &state.db,
        context.tenant_id,
        query.bridge_interface_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn create_bridge_vlan_membership(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateBridgeVlanMembership>,
) -> Result<(StatusCode, Json<network::BridgeVlanMembership>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_bridge_vlan_membership(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_bridge_vlan_membership(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(membership_id): Path<Uuid>,
    Json(input): Json<network::UpdateBridgeVlanMembership>,
) -> Result<Json<network::BridgeVlanMembership>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item =
        network::update_bridge_vlan_membership(&state.db, context.tenant_id, membership_id, input)
            .await
            .map_err(network_api_error)?
            .ok_or_else(|| {
                ApiError(
                    StatusCode::NOT_FOUND,
                    "bridge VLAN membership not found".into(),
                )
            })?;
    Ok(Json(item))
}

async fn delete_bridge_vlan_membership(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(membership_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_bridge_vlan_membership(&state.db, context.tenant_id, membership_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "bridge VLAN membership not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_cables(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ItemList<network::Cable>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_cables(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_cable(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(cable_id): Path<Uuid>,
) -> Result<Json<network::Cable>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_cable(&state.db, context.tenant_id, cable_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "cable not found".into()))?;
    Ok(Json(item))
}

async fn create_cable(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateCable>,
) -> Result<(StatusCode, Json<network::Cable>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_cable(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_cable(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(cable_id): Path<Uuid>,
    Json(input): Json<network::UpdateCable>,
) -> Result<Json<network::Cable>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_cable(&state.db, context.tenant_id, cable_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "cable not found".into()))?;
    Ok(Json(item))
}

async fn delete_cable(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(cable_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_cable(&state.db, context.tenant_id, cable_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "cable not found".into()));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_connections(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<NetworkListQuery>,
) -> Result<Json<ItemList<network::Connection>>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let items = network::list_connections(
        &state.db,
        context.tenant_id,
        query.port_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(network_api_error)?;
    Ok(Json(ItemList { items }))
}

async fn get_connection(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(connection_id): Path<Uuid>,
) -> Result<Json<network::Connection>, ApiError> {
    require_action(&state.db, &context, "network:read", None).await?;
    let item = network::get_connection(&state.db, context.tenant_id, connection_id)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "connection not found".into()))?;
    Ok(Json(item))
}

async fn create_connection(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<network::CreateConnection>,
) -> Result<(StatusCode, Json<network::Connection>), ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::create_connection(&state.db, context.tenant_id, input)
        .await
        .map_err(network_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn update_connection(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(connection_id): Path<Uuid>,
    Json(input): Json<network::UpdateConnection>,
) -> Result<Json<network::Connection>, ApiError> {
    require_action(&state.db, &context, "network:write", None).await?;
    let item = network::update_connection(&state.db, context.tenant_id, connection_id, input)
        .await
        .map_err(network_api_error)?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "connection not found".into()))?;
    Ok(Json(item))
}

async fn delete_connection(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(connection_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "network:delete", None).await?;
    if !network::delete_connection(&state.db, context.tenant_id, connection_id)
        .await
        .map_err(network_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "connection not found".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_maps(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<MapList>, ApiError> {
    require_action(&state.db, &context, "maps:read", None).await?;
    let items = maps::list_maps(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list maps failed"))?;
    Ok(Json(MapList { items }))
}

async fn create_map(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<CreateMap>,
) -> Result<(StatusCode, Json<maps::Map>), ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin map transaction failed"))?;
    let created = maps::create_map(&transaction, context.tenant_id, input)
        .await
        .map_err(map_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "map.created",
        serde_json::json!({ "map_id": created.id, "name": created.name }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit map creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit map transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn list_views(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(map_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ViewList>, ApiError> {
    require_action(&state.db, &context, "maps:read", None).await?;
    let items = maps::list_views(
        &state.db,
        context.tenant_id,
        map_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(map_api_error)?;
    Ok(Json(ViewList { items }))
}

async fn create_view(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(map_id): Path<Uuid>,
    Json(input): Json<CreateView>,
) -> Result<(StatusCode, Json<maps::View>), ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin map view transaction failed"))?;
    let created = maps::create_view(&transaction, context.tenant_id, map_id, input)
        .await
        .map_err(map_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "map.view_created",
        serde_json::json!({ "map_id": map_id, "view_id": created.id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit map view creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit map view transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn upsert_layout_item(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(view_id): Path<Uuid>,
    Json(input): Json<UpsertLayoutItem>,
) -> Result<Json<maps::LayoutItem>, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin layout transaction failed"))?;
    let item = maps::upsert_layout_item(&transaction, context.tenant_id, view_id, input)
        .await
        .map_err(map_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(item.resource_id),
        "map.layout_updated",
        serde_json::json!({ "view_id": view_id, "x": item.x, "y": item.y, "pinned": item.pinned }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit layout update failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit layout transaction failed"))?;
    Ok(Json(item))
}

async fn get_map_graph(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((map_id, view_id)): Path<(Uuid, Uuid)>,
    Query(query): Query<GraphQuery>,
) -> Result<Json<maps::Graph>, ApiError> {
    require_action(&state.db, &context, "maps:read", None).await?;
    let graph = maps::graph(
        &state.db,
        context.tenant_id,
        map_id,
        view_id,
        GraphLimits {
            resource_limit: query.resource_limit.unwrap_or(1_000),
            relation_limit: query.relation_limit.unwrap_or(2_000),
        },
    )
    .await
    .map_err(map_api_error)?;
    Ok(Json(graph))
}

async fn delete_layout_item(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((view_id, resource_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin layout deletion transaction failed")
        })?;
    if !maps::delete_layout_item(&transaction, context.tenant_id, view_id, resource_id)
        .await
        .map_err(map_api_error)?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "layout item not found".into(),
        ));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource_id),
        "map.layout_deleted",
        serde_json::json!({ "view_id": view_id, "resource_id": resource_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit layout deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit layout deletion transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_view(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((map_id, view_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin map view deletion transaction failed")
        })?;
    if !maps::delete_view(&transaction, context.tenant_id, map_id, view_id)
        .await
        .map_err(map_api_error)?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "map view not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "map.view_deleted",
        serde_json::json!({ "map_id": map_id, "view_id": view_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit map view deletion failed"))?;
    transaction.commit().await.map_err(|error| {
        database_api_error(error, "commit map view deletion transaction failed")
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_map(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(map_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin map deletion transaction failed"))?;
    if !maps::delete_map(&transaction, context.tenant_id, map_id)
        .await
        .map_err(|error| database_api_error(error, "delete map failed"))?
    {
        return Err(ApiError(StatusCode::NOT_FOUND, "map not found".into()));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "map.deleted",
        serde_json::json!({ "map_id": map_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit map deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit map deletion transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_map_groups(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(view_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "maps:read", None).await?;
    let items = map_groups::list_groups(&state.db, context.tenant_id, view_id)
        .await
        .map_err(map_group_api_error)?;
    Ok(Json(serde_json::json!({ "items": items })))
}

async fn create_map_group(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(view_id): Path<Uuid>,
    Json(input): Json<map_groups::CreateGroup>,
) -> Result<(StatusCode, Json<map_groups::GroupDetails>), ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let group = map_groups::create_group(
        &state.db,
        context.tenant_id,
        context.principal_id,
        view_id,
        input,
    )
    .await
    .map_err(map_group_api_error)?;
    Ok((StatusCode::CREATED, Json(group)))
}

async fn get_map_group(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(group_id): Path<Uuid>,
) -> Result<Json<map_groups::GroupDetails>, ApiError> {
    require_action(&state.db, &context, "maps:read", None).await?;
    let group = map_groups::get_group(&state.db, context.tenant_id, group_id)
        .await
        .map_err(map_group_api_error)?;
    Ok(Json(group))
}

async fn add_map_group_member(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(group_id): Path<Uuid>,
    Json(input): Json<map_groups::AddMember>,
) -> Result<Json<map_groups::GroupDetails>, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    let group = map_groups::add_member(
        &state.db,
        context.tenant_id,
        context.principal_id,
        group_id,
        input,
    )
    .await
    .map_err(map_group_api_error)?;
    Ok(Json(group))
}

async fn remove_map_group_member(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((group_id, member_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    map_groups::remove_member(
        &state.db,
        context.tenant_id,
        context.principal_id,
        group_id,
        member_id,
    )
    .await
    .map_err(map_group_api_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_map_group(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(group_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "maps:write", None).await?;
    map_groups::delete_group(&state.db, context.tenant_id, context.principal_id, group_id)
        .await
        .map_err(map_group_api_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_policies(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<PolicyList>, ApiError> {
    require_action(&state.db, &context, "policies:read", None).await?;
    let items = auth::list_policy_rules(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list policies failed"))?;
    Ok(Json(PolicyList { items }))
}

async fn create_policy(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<auth::CreatePolicyRule>,
) -> Result<(StatusCode, Json<auth::PolicyRule>), ApiError> {
    require_action(&state.db, &context, "policies:write", None).await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "begin policy transaction failed"))?;
    let created = auth::create_policy_rule(&transaction, context.tenant_id, input)
        .await
        .map_err(auth_error_to_api)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        created.resource_id,
        "policy.created",
        serde_json::json!({ "policy_id": created.id, "principal_id": created.principal_id, "action": created.action, "effect": created.effect }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit policy creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit policy transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn delete_policy(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(policy_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "policies:write", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin policy deletion transaction failed")
        })?;
    if !auth::delete_policy_rule(&transaction, context.tenant_id, policy_id)
        .await
        .map_err(|error| database_api_error(error, "delete policy failed"))?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "policy rule not found".into(),
        ));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "policy.deleted",
        serde_json::json!({ "policy_id": policy_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit policy deletion failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit policy deletion transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_audit_events(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<AuditList>, ApiError> {
    require_action(&state.db, &context, "audit:read", None).await?;
    let items = auth::list_audit_events(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list audit events failed"))?;
    Ok(Json(AuditList { items }))
}

async fn list_reconciliations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ReconciliationListQuery>,
) -> Result<Json<crate::reconciliation_read::ReconciliationPage>, ApiError> {
    let limit = query.limit.unwrap_or(50);
    let offset = query.offset.unwrap_or(0);
    if !(1..=100).contains(&limit) || offset < 0 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be 1..100 and offset must be non-negative".into(),
        ));
    }
    let read_query = crate::reconciliation_read::ReconciliationListQuery {
        limit: limit as u64,
        offset: offset as u64,
        status: query.status.filter(|status| !status.trim().is_empty()),
        resource_id: query.resource_id,
    };
    let resource_ids =
        crate::reconciliation_read::resource_ids(&state.db, context.tenant_id, &read_query)
            .await
            .map_err(reconciliation_read_api_error)?;
    // With no matching Reconciliation there is no Resource against which to
    // evaluate a scoped Policy. Preserve the existing global Operations read
    // gate (including system-admin and global-deny behavior) for that case.
    if resource_ids.is_empty() {
        require_action(&state.db, &context, "operations:read", None).await?;
    }
    let mut permissions =
        reconciliation_read_permissions(&state.db, &context, &resource_ids).await?;
    extend_reconciliation_linked_permissions(
        &state.db,
        &context,
        context.tenant_id,
        &resource_ids,
        &mut permissions,
    )
    .await?;
    let page = crate::reconciliation_read::list_with_permissions(
        &state.db,
        context.tenant_id,
        read_query,
        &permissions,
    )
    .await
    .map_err(reconciliation_read_api_error)?;
    Ok(Json(page))
}

async fn get_reconciliation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(reconciliation_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let current =
        match crate::reconciliation::get(&state.db, context.tenant_id, reconciliation_id).await {
            Ok(current) => current,
            Err(crate::reconciliation::ReconciliationError::NotFound) => {
                // Do not disclose whether an unknown ID exists in another scope.
                // A caller without even the tenant-wide read capability receives
                // the same denial used for an existing but unauthorized record.
                require_action(&state.db, &context, "operations:read", None).await?;
                return Err(ApiError(
                    StatusCode::NOT_FOUND,
                    "Reconciliation not found".into(),
                ));
            }
            Err(error) => return Err(reconciliation_api_error(error)),
        };
    let mut permissions =
        reconciliation_read_permissions(&state.db, &context, &[current.resource_id]).await?;
    extend_reconciliation_linked_permissions(
        &state.db,
        &context,
        context.tenant_id,
        &[current.resource_id],
        &mut permissions,
    )
    .await?;
    if !permissions.operations.contains(&current.resource_id) {
        return Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into()));
    }
    let mut detail =
        crate::reconciliation_read::get(&state.db, context.tenant_id, reconciliation_id)
            .await
            .map_err(reconciliation_read_api_error)?;
    crate::reconciliation_read::redact_detail(
        &mut detail,
        permissions.discovery.contains(&current.resource_id),
        current
            .work_plan_id
            .is_some_and(|id| permissions.work_plan_ids.contains(&id)),
        current.work_plan_id.map_or_else(
            || permissions.jobs.contains(&current.resource_id),
            |id| permissions.jobs_work_plan_ids.contains(&id),
        ) && current
            .work_plan_id
            .is_none_or(|id| permissions.work_plan_ids.contains(&id)),
    );
    Ok(Json(detail))
}

async fn list_reconciliation_events(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(reconciliation_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let current =
        match crate::reconciliation::get(&state.db, context.tenant_id, reconciliation_id).await {
            Ok(current) => current,
            Err(crate::reconciliation::ReconciliationError::NotFound) => {
                // A missing ID must not reveal whether a Reconciliation exists
                // outside the caller's authorized Resource scope.
                require_action(&state.db, &context, "audit:read", None).await?;
                return Err(ApiError(
                    StatusCode::NOT_FOUND,
                    "Reconciliation not found".into(),
                ));
            }
            Err(error) => return Err(reconciliation_api_error(error)),
        };
    let mut permissions =
        reconciliation_read_permissions(&state.db, &context, &[current.resource_id]).await?;
    extend_reconciliation_linked_permissions(
        &state.db,
        &context,
        context.tenant_id,
        &[current.resource_id],
        &mut permissions,
    )
    .await?;
    if !permissions.audit.contains(&current.resource_id) {
        return Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into()));
    }
    let events = crate::reconciliation_read::events_with_permissions(
        &state.db,
        context.tenant_id,
        reconciliation_id,
        permissions.discovery.contains(&current.resource_id),
        current
            .work_plan_id
            .is_some_and(|id| permissions.work_plan_ids.contains(&id)),
        current.work_plan_id.map_or_else(
            || permissions.jobs.contains(&current.resource_id),
            |id| permissions.jobs_work_plan_ids.contains(&id),
        ) && current
            .work_plan_id
            .is_none_or(|id| permissions.work_plan_ids.contains(&id)),
    )
    .await
    .map_err(reconciliation_read_api_error)?;
    Ok(Json(events))
}

async fn cancel_reconciliation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(reconciliation_id): Path<Uuid>,
    Json(input): Json<CancelReconciliationInput>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let current = crate::reconciliation::get(&state.db, context.tenant_id, reconciliation_id)
        .await
        .map_err(reconciliation_api_error)?;
    require_action(
        &state.db,
        &context,
        "operations:approve",
        Some(current.resource_id),
    )
    .await?;
    require_action(
        &state.db,
        &context,
        "discovery:read",
        Some(current.resource_id),
    )
    .await?;
    crate::reconciliation_read::cancel_before_execution(
        &state.db,
        context.tenant_id,
        context.principal_id,
        reconciliation_id,
        input.expected_revision,
        input.reason,
    )
    .await
    .map_err(reconciliation_read_api_error)?;
    let detail = crate::reconciliation_read::get(&state.db, context.tenant_id, reconciliation_id)
        .await
        .map_err(reconciliation_read_api_error)?;
    Ok(Json(detail))
}

async fn list_operation_plans(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<operations::PlanList>, ApiError> {
    require_action(&state.db, &context, "operations:read", None).await?;
    let items = operations::list_plans(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(operations_api_error)?;
    Ok(Json(operations::PlanList { items }))
}

async fn create_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<operations::CreatePlan>,
) -> Result<(StatusCode, Json<operations::PlanDetails>), ApiError> {
    require_resource_actions(&state.db, &context, "operations:plan", &input.resource_ids).await?;
    require_resource_actions(&state.db, &context, "discovery:read", &input.resource_ids).await?;
    let plan = operations::create_plan(&state.db, context.tenant_id, context.principal_id, input)
        .await
        .map_err(operations_api_error)?;
    Ok((StatusCode::CREATED, Json(plan)))
}

async fn get_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(plan_id): Path<Uuid>,
) -> Result<Json<operations::PlanDetails>, ApiError> {
    require_action(&state.db, &context, "operations:read", None).await?;
    let plan = operations::get_plan(&state.db, context.tenant_id, plan_id)
        .await
        .map_err(operations_api_error)?;
    Ok(Json(plan))
}

async fn preview_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(plan_id): Path<Uuid>,
) -> Result<Json<operations::PlanDetails>, ApiError> {
    let existing = operations::get_plan(&state.db, context.tenant_id, plan_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(
        &state.db,
        &context,
        "operations:plan",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(
        &state.db,
        &context,
        "discovery:read",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(&state.db, &context, "devices:plan", &existing.resource_ids).await?;
    let plan = operations::preview_plan(
        &state.db,
        state.adapter_bridge.as_ref(),
        context.tenant_id,
        context.principal_id,
        plan_id,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(Json(plan))
}

async fn approve_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(plan_id): Path<Uuid>,
    Json(input): Json<operations::ApprovePlan>,
) -> Result<Json<operations::PlanDetails>, ApiError> {
    let existing = operations::get_plan(&state.db, context.tenant_id, plan_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(
        &state.db,
        &context,
        "operations:approve",
        &existing.resource_ids,
    )
    .await?;
    let plan = operations::approve_plan(
        &state.db,
        context.tenant_id,
        context.principal_id,
        plan_id,
        input,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(Json(plan))
}

async fn apply_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(plan_id): Path<Uuid>,
    Json(input): Json<operations::ExecutePlan>,
) -> Result<Json<operations::ExecutionResponse>, ApiError> {
    let existing = operations::get_plan(&state.db, context.tenant_id, plan_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(
        &state.db,
        &context,
        "operations:apply",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(
        &state.db,
        &context,
        "discovery:read",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(&state.db, &context, "devices:apply", &existing.resource_ids).await?;
    require_resource_actions(
        &state.db,
        &context,
        "devices:config",
        &existing.resource_ids,
    )
    .await?;
    if existing.plan.backup_supported {
        require_resource_actions(
            &state.db,
            &context,
            "devices:backup",
            &existing.resource_ids,
        )
        .await?;
    }
    let result = operations::apply_plan(
        &state.db,
        state.adapter_bridge.as_ref(),
        context.tenant_id,
        context.principal_id,
        plan_id,
        input,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(Json(result))
}

async fn verify_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(plan_id): Path<Uuid>,
    Json(input): Json<operations::ExecutePlan>,
) -> Result<Json<operations::ExecutionResponse>, ApiError> {
    let existing = operations::get_plan(&state.db, context.tenant_id, plan_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(
        &state.db,
        &context,
        "operations:verify",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(
        &state.db,
        &context,
        "devices:verify",
        &existing.resource_ids,
    )
    .await?;
    let result = operations::verify_plan(
        &state.db,
        state.adapter_bridge.as_ref(),
        context.tenant_id,
        context.principal_id,
        plan_id,
        input,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(Json(result))
}

async fn rollback_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(plan_id): Path<Uuid>,
    Json(input): Json<operations::ExecutePlan>,
) -> Result<Json<operations::ExecutionResponse>, ApiError> {
    let existing = operations::get_plan(&state.db, context.tenant_id, plan_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(
        &state.db,
        &context,
        "operations:rollback",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(
        &state.db,
        &context,
        "discovery:read",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(&state.db, &context, "devices:apply", &existing.resource_ids).await?;
    require_resource_actions(
        &state.db,
        &context,
        "devices:config",
        &existing.resource_ids,
    )
    .await?;
    require_resource_actions(
        &state.db,
        &context,
        "devices:backup",
        &existing.resource_ids,
    )
    .await?;
    let result = operations::rollback_plan(
        &state.db,
        state.adapter_bridge.as_ref(),
        context.tenant_id,
        context.principal_id,
        plan_id,
        input,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(Json(result))
}

async fn list_operation_run_resolutions(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(run_id): Path<Uuid>,
) -> Result<Json<Vec<operations::OperationRunResolution>>, ApiError> {
    let resource_ids = operations::operation_run_resource_ids(&state.db, context.tenant_id, run_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(&state.db, &context, "operations:read", &resource_ids).await?;
    let items = operations::list_operation_run_resolutions(&state.db, context.tenant_id, run_id)
        .await
        .map_err(operations_api_error)?;
    Ok(Json(items))
}

async fn resolve_operation_run(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(run_id): Path<Uuid>,
    Json(input): Json<operations::ResolveOperationRun>,
) -> Result<Json<operations::OperationRun>, ApiError> {
    let resource_ids = operations::operation_run_resource_ids(&state.db, context.tenant_id, run_id)
        .await
        .map_err(operations_api_error)?;
    require_resource_actions(&state.db, &context, "operations:resolve", &resource_ids).await?;
    let run = operations::resolve_indeterminate_run(&state.db, &context, run_id, input)
        .await
        .map_err(operations_api_error)?;
    Ok(Json(run))
}

async fn list_resource_protections(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "operations:read", None).await?;
    let items = operations::list_protections(
        &state.db,
        context.tenant_id,
        false,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(Json(serde_json::json!({ "items": items })))
}

async fn get_effective_protection_decision(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<EffectiveProtectionQuery>,
) -> Result<Json<protection::EffectiveActionDecision>, ApiError> {
    if query.action.trim().is_empty() || query.action.len() > 100 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "action must be a non-empty namespace:verb value of at most 100 bytes".into(),
        ));
    }
    require_action(
        &state.db,
        &context,
        "operations:read",
        Some(query.resource_id),
    )
    .await?;
    let decision = protection::evaluate_action(
        &state.db,
        context.tenant_id,
        query.resource_id,
        &query.action,
    )
    .await
    .map_err(|error| database_api_error(error, "evaluate effective Protection failed"))?;
    Ok(Json(decision))
}

async fn create_resource_protection(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<operations::CreateProtection>,
) -> Result<(StatusCode, Json<operations::ResourceProtection>), ApiError> {
    require_action(
        &state.db,
        &context,
        "operations:protect",
        Some(input.resource_id),
    )
    .await?;
    let protection =
        operations::create_protection(&state.db, context.tenant_id, context.principal_id, input)
            .await
            .map_err(operations_api_error)?;
    Ok((StatusCode::CREATED, Json(protection)))
}

async fn release_resource_protection(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(protection_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let protection = operations::get_protection(&state.db, context.tenant_id, protection_id)
        .await
        .map_err(|error| database_api_error(error, "load resource protection failed"))?
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                "resource protection not found".into(),
            )
        })?;
    require_action(
        &state.db,
        &context,
        "operations:protect",
        Some(protection.resource_id),
    )
    .await?;
    operations::release_protection(
        &state.db,
        context.tenant_id,
        context.principal_id,
        protection_id,
    )
    .await
    .map_err(operations_api_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_sources(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<SourceList>, ApiError> {
    require_action(&state.db, &context, "discovery:read", None).await?;
    let items = discovery::list_sources(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list discovery sources failed"))?;
    Ok(Json(SourceList { items }))
}

async fn create_source(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<discovery::CreateSource>,
) -> Result<(StatusCode, Json<discovery::Source>), ApiError> {
    require_action(&state.db, &context, "discovery:manage", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin discovery source transaction failed")
        })?;
    let created =
        discovery::create_source(&transaction, context.tenant_id, context.principal_id, input)
            .await
            .map_err(discovery_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "discovery.source_created",
        serde_json::json!({ "source_id": created.id, "name": created.name, "driver": created.driver }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit discovery source creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit discovery source transaction failed"))?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn ingest_observation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(source_id): Path<Uuid>,
    Json(input): Json<discovery::IngestObservation>,
) -> Result<(StatusCode, Json<ObservationResponse>), ApiError> {
    require_action(&state.db, &context, "discovery:ingest", None).await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(error, "begin discovery ingestion transaction failed")
    })?;
    let (candidate, observation) =
        discovery::ingest_observation(&transaction, context.tenant_id, source_id, input)
            .await
            .map_err(discovery_api_error)?;
    transaction.commit().await.map_err(|error| {
        database_api_error(error, "commit discovery ingestion transaction failed")
    })?;
    Ok((
        StatusCode::CREATED,
        Json(ObservationResponse {
            candidate,
            observation,
        }),
    ))
}

async fn list_candidates(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<CandidateList>, ApiError> {
    require_action(&state.db, &context, "discovery:read", None).await?;
    let items = discovery::list_candidates(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list discovery candidates failed"))?;
    Ok(Json(CandidateList { items }))
}

async fn list_observations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(candidate_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ObservationList>, ApiError> {
    require_action(&state.db, &context, "discovery:read", None).await?;
    let items = discovery::list_observations(
        &state.db,
        context.tenant_id,
        candidate_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(discovery_api_error)?;
    Ok(Json(ObservationList { items }))
}

async fn register_candidate(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(candidate_id): Path<Uuid>,
    Json(input): Json<discovery::RegisterCandidate>,
) -> Result<(StatusCode, Json<resources::Resource>), ApiError> {
    require_action(&state.db, &context, "discovery:register", None).await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(error, "begin candidate registration transaction failed")
    })?;
    let resource =
        discovery::register_candidate(&transaction, context.tenant_id, candidate_id, input)
            .await
            .map_err(discovery_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource.id),
        "discovery.candidate_registered",
        serde_json::json!({ "candidate_id": candidate_id, "resource_id": resource.id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit candidate registration failed"))?;
    transaction.commit().await.map_err(|error| {
        database_api_error(error, "commit candidate registration transaction failed")
    })?;
    Ok((StatusCode::CREATED, Json(resource)))
}

async fn create_jam_enrollment(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<jam::CreateEnrollment>,
) -> Result<(StatusCode, Json<jam::EnrollmentResponse>), ApiError> {
    require_action(&state.db, &context, "jam:manage", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin Jam enrollment transaction failed")
        })?;
    let enrollment =
        jam::create_enrollment(&transaction, context.tenant_id, context.principal_id, input)
            .await
            .map_err(jam_api_error)?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "jam.enrollment_created",
        serde_json::json!({ "expires_at": enrollment.expires_at }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Jam enrollment creation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Jam enrollment transaction failed"))?;
    Ok((StatusCode::CREATED, Json(enrollment)))
}

async fn enroll_jam(
    State(state): State<AppState>,
    Json(input): Json<jam::EnrollRequest>,
) -> Result<Json<jam::EnrolledAgent>, ApiError> {
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin Jam enrollment transaction failed")
        })?;
    let enrolled = jam::enroll(&transaction, input)
        .await
        .map_err(jam_api_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Jam enrollment transaction failed"))?;
    Ok(Json(enrolled))
}

async fn list_jam_agents(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<AgentList>, ApiError> {
    require_action(&state.db, &context, "jam:manage", None).await?;
    let items = jam::list_agents(&state.db, context.tenant_id, parse_limit(query.limit)?)
        .await
        .map_err(|error| database_api_error(error, "list Jam agents failed"))?;
    Ok(Json(AgentList { items }))
}

async fn revoke_jam_agent(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "jam:manage", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin Jam revocation transaction failed")
        })?;
    if !jam::revoke_agent(&transaction, context.tenant_id, principal_id)
        .await
        .map_err(|error| database_api_error(error, "revoke Jam agent failed"))?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "Jam agent not found or already revoked".into(),
        ));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "jam.agent_revoked",
        serde_json::json!({ "principal_id": principal_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Jam revocation failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Jam revocation transaction failed"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn revoke_jam_enrollment(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(enrollment_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state.db, &context, "jam:manage", None).await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(error, "begin Jam enrollment revocation transaction failed")
    })?;
    if !jam::revoke_enrollment(&transaction, context.tenant_id, enrollment_id)
        .await
        .map_err(|error| database_api_error(error, "revoke Jam enrollment failed"))?
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "active Jam enrollment not found".into(),
        ));
    }
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "jam.enrollment_revoked",
        serde_json::json!({ "enrollment_id": enrollment_id }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Jam enrollment revocation failed"))?;
    transaction.commit().await.map_err(|error| {
        database_api_error(error, "commit Jam enrollment revocation transaction failed")
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn jam_heartbeat(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> Result<StatusCode, ApiError> {
    if context.kind != "jam" {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "Jam agent principal required".into(),
        ));
    }
    require_action(&state.db, &context, "jam:heartbeat", None).await?;
    if !jam::heartbeat(&state.db, context.tenant_id, context.principal_id)
        .await
        .map_err(|error| database_api_error(error, "Jam heartbeat failed"))?
    {
        return Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "Jam agent is revoked".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn jam_capabilities(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<jam::UpdateCapabilities>,
) -> Result<Json<jam::Agent>, ApiError> {
    if context.kind != "jam" {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "Jam agent principal required".into(),
        ));
    }
    require_action(&state.db, &context, "jam:capabilities", None).await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "begin Jam capability transaction failed")
        })?;
    let agent =
        jam::update_capabilities(&transaction, context.tenant_id, context.principal_id, input)
            .await
            .map_err(jam_api_error)?
            .ok_or_else(|| ApiError(StatusCode::UNAUTHORIZED, "Jam agent is revoked".into()))?;
    auth::append_audit(
        &transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "jam.capabilities_updated",
        serde_json::json!({ "capability_version": agent.capability_version }),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Jam capabilities failed"))?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "commit Jam capability transaction failed"))?;
    Ok(Json(agent))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateDeviceCredentialBody {
    credential_type: String,
    description: Option<String>,
    credential: serde_json::Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdapterTargetBody {
    target: serde_json::Value,
}

async fn list_adapters(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "adapters:read", None).await?;
    let mut items = Vec::new();
    for adapter in state.adapters.list() {
        let capabilities = adapter.get_capabilities().await;
        items.push(serde_json::json!({
            "id": adapter.id(),
            "available": true,
            "capability_scope": "adapter_process",
            "target_capability_discovery_required": true,
            "capabilities": capabilities,
        }));
    }
    Ok(Json(serde_json::json!({"items": items})))
}

async fn get_adapter_capabilities(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(adapter_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "adapters:read", None).await?;
    let capabilities = adapters::adapter_capabilities(&state.adapters, &adapter_id)
        .await
        .map_err(adapter_api_error)?;
    Ok(Json(
        serde_json::json!({"adapter_id": adapter_id, "available": true, "capability_scope": "adapter_process", "target_capability_discovery_required": true, "capabilities": capabilities}),
    ))
}

async fn get_resource_adapter_capabilities(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((resource_id, adapter_id)): Path<(Uuid, String)>,
    Json(input): Json<AdapterTargetBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "adapters:read", Some(resource_id)).await?;
    let resource = crate::entities::resource::Entity::find_by_id(resource_id)
        .filter(crate::entities::resource::Column::TenantId.eq(context.tenant_id))
        .one(&state.db)
        .await
        .map_err(|error| database_api_error(error, "failed to load target Resource"))?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "Resource not found".into()))?;
    if !input.target.is_object() || input.target.to_string().len() > 16 * 1024 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "target must be an object no larger than 16 KiB".into(),
        ));
    }
    let adapter = state.adapters.get(&adapter_id).ok_or_else(|| {
        ApiError(
            StatusCode::NOT_FOUND,
            format!("Adapter '{adapter_id}' is not registered"),
        )
    })?;
    let mut target = input.target;
    if let Some(object) = target.as_object_mut() {
        object.insert("tenant_id".into(), serde_json::json!(context.tenant_id));
        object.insert("resource_id".into(), serde_json::json!(resource_id));
    }
    if adapter_id == "ansible-runner" {
        device_discovery::validate_ansible_resource_target_binding(
            &state.db,
            context.tenant_id,
            resource_id,
            &target,
        )
        .await
        .map_err(device_discovery_api_error)?;
    }
    let capabilities = adapter
        .get_capabilities_for(&AdapterRequest {
            tenant_id: context.tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::default(),
            protocols: Vec::new(),
            target,
            credential: None,
        })
        .await;
    Ok(Json(serde_json::json!({
        "adapter_id": adapter_id,
        "resource_id": resource.id,
        "available": !capabilities.0.is_empty(),
        "capability_scope": "resource",
        "capabilities": capabilities,
    })))
}

async fn create_device_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<CreateDeviceCredentialBody>,
) -> Result<(StatusCode, Json<device_discovery::CredentialSummary>), ApiError> {
    require_action(&state.db, &context, "discovery:manage", None).await?;
    let vault = state.credential_vault.as_deref().ok_or_else(|| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "credential vault is not configured".into(),
        )
    })?;
    let summary = device_discovery::create_credential(
        &state.db,
        context.tenant_id,
        context.principal_id,
        input.credential_type,
        input.description,
        input.credential,
        vault,
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        None,
        "device_credential.created",
        serde_json::json!({"credential_id": summary.id, "credential_type": summary.credential_type}),
    ).await.map_err(|error| database_api_error(error, "audit credential creation failed"))?;
    Ok((StatusCode::CREATED, Json(summary)))
}

async fn list_discovery_authorizations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", None).await?;
    let items = device_discovery::list_authorizations(
        &state.db,
        context.tenant_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(|error| database_api_error(error, "list discovery authorizations failed"))?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn create_discovery_authorization(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<device_discovery::CreateDiscoveryAuthorization>,
) -> Result<(StatusCode, Json<device_discovery::DiscoveryAuthorization>), ApiError> {
    require_action(&state.db, &context, "discovery:manage", None).await?;
    let resource_id = input.resource_id;
    let read_allowed = input.read_allowed.unwrap_or(true);
    let config_change_allowed = input.config_change_allowed.unwrap_or(false);
    if read_allowed {
        require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    }
    if config_change_allowed {
        require_action(&state.db, &context, "devices:config", Some(resource_id)).await?;
    }
    let authorization = device_discovery::create_authorization(
        &state.db,
        context.tenant_id,
        context.principal_id,
        input,
        &state.adapters,
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(authorization.resource_id),
        "discovery.authorization_created",
        serde_json::json!({"authorization_id": authorization.id, "source_id": authorization.source_id, "adapter_id": authorization.adapter_id, "capabilities": authorization.capabilities, "config_change_allowed": authorization.config_change_allowed}),
    ).await.map_err(|error| database_api_error(error, "audit Discovery authorization failed"))?;
    Ok((StatusCode::CREATED, Json(authorization)))
}

async fn update_discovery_authorization(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(authorization_id): Path<Uuid>,
    Json(input): Json<device_discovery::UpdateDiscoveryAuthorization>,
) -> Result<Json<device_discovery::DiscoveryAuthorization>, ApiError> {
    let current =
        device_discovery::get_authorization(&state.db, context.tenant_id, authorization_id)
            .await
            .map_err(device_discovery_api_error)?;
    require_action(
        &state.db,
        &context,
        "discovery:manage",
        Some(current.resource_id),
    )
    .await?;
    if input
        .config_change_allowed
        .unwrap_or(current.config_change_allowed)
    {
        require_action(
            &state.db,
            &context,
            "devices:config",
            Some(current.resource_id),
        )
        .await?;
    }
    let authorization = device_discovery::update_authorization(
        &state.db,
        context.tenant_id,
        authorization_id,
        input,
        &state.adapters,
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(authorization.resource_id),
        "discovery.authorization_updated",
        serde_json::json!({"authorization_id": authorization.id, "enabled": authorization.enabled, "read_allowed": authorization.read_allowed, "config_change_allowed": authorization.config_change_allowed, "poll_interval_seconds": authorization.poll_interval_seconds}),
    ).await.map_err(|error| database_api_error(error, "audit Discovery authorization update failed"))?;
    Ok(Json(authorization))
}

async fn run_discovery_authorization(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(authorization_id): Path<Uuid>,
) -> Result<Json<device_discovery::DiscoveryRunResult>, ApiError> {
    let authorization =
        device_discovery::get_authorization(&state.db, context.tenant_id, authorization_id)
            .await
            .map_err(device_discovery_api_error)?;
    require_action(
        &state.db,
        &context,
        "discovery:read",
        Some(authorization.resource_id),
    )
    .await?;
    let run = device_discovery::run_authorization(
        &state.db,
        context.tenant_id,
        authorization_id,
        &state.adapters,
        state.credential_vault.as_deref(),
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(authorization.resource_id),
        "discovery.device_run",
        serde_json::json!({"authorization_id": authorization_id, "observation_id": run.observation.id, "success": run.observation.success, "drift_count": run.drift_count}),
    ).await.map_err(|error| database_api_error(error, "audit Discovery execution failed"))?;
    Ok(Json(run))
}

async fn list_device_observations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    let items = device_discovery::list_observations(
        &state.db,
        context.tenant_id,
        resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(|error| database_api_error(error, "list device observations failed"))?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn list_device_snapshots(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    let items = device_discovery::list_snapshots(
        &state.db,
        context.tenant_id,
        resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(|error| database_api_error(error, "list device snapshots failed"))?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn get_resource_desired_state(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    let desired = device_discovery::get_desired_state(&state.db, context.tenant_id, resource_id)
        .await
        .map_err(|error| database_api_error(error, "get Desired State failed"))?;
    Ok(Json(desired.unwrap_or(serde_json::Value::Null)))
}

async fn put_resource_desired_state(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
    Json(input): Json<device_discovery::SetDesiredState>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "desired:write", Some(resource_id)).await?;
    let desired = device_discovery::set_desired_state(
        &state.db,
        context.tenant_id,
        resource_id,
        context.principal_id,
        input.state,
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource_id),
        "device.desired_state_updated",
        serde_json::json!({"version": desired["version"]}),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Desired State update failed"))?;
    Ok(Json(desired))
}

async fn list_resource_drift(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    let items = device_discovery::list_drift(
        &state.db,
        context.tenant_id,
        resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(|error| database_api_error(error, "list drift candidates failed"))?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn decide_resource_drift(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(drift_id): Path<Uuid>,
    Json(input): Json<device_discovery::DriftDecision>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let drift = crate::entities::drift_candidate::Entity::find_by_id(drift_id)
        .filter(crate::entities::drift_candidate::Column::TenantId.eq(context.tenant_id))
        .one(&state.db)
        .await
        .map_err(|error| database_api_error(error, "load drift candidate failed"))?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "drift candidate not found".into()))?;
    require_action(
        &state.db,
        &context,
        "discovery:manage",
        Some(drift.resource_id),
    )
    .await?;
    let action = input.action.clone();
    let result = device_discovery::decide_drift(
        &state.db,
        context.tenant_id,
        context.principal_id,
        drift_id,
        input,
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(drift.resource_id),
        "device.drift_decided",
        serde_json::json!({"drift_id": drift_id, "action": action}),
    )
    .await
    .map_err(|error| database_api_error(error, "audit drift decision failed"))?;
    Ok(Json(result))
}

async fn create_reconciliation_operation_plan(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(reconciliation_id): Path<Uuid>,
    body: Bytes,
) -> Result<Json<operations::PlanDetails>, ApiError> {
    ensure_empty_reconciliation_plan_request_body(&body)?;
    let plan = crate::reconciliation_plan::create_typed_mtu_plan(
        &state.db,
        &state.adapters,
        state.credential_vault.as_deref(),
        context.tenant_id,
        context.principal_id,
        &context.kind,
        context.is_system_admin,
        reconciliation_id,
    )
    .await
    .map_err(reconciliation_plan_api_error)?;
    Ok(Json(plan))
}

async fn create_reconciliation_work_plan_task(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(reconciliation_id): Path<Uuid>,
    Json(input): Json<crate::reconciliation_execution::CreateReconciliationTask>,
) -> Result<(StatusCode, Json<crate::workplans::WorkPlanTask>), ApiError> {
    let task = crate::reconciliation_execution::create_work_plan_task(
        &state.db,
        &context,
        reconciliation_id,
        input,
    )
    .await
    .map_err(reconciliation_execution_api_error)?;
    Ok((StatusCode::CREATED, Json(task)))
}

fn ensure_empty_reconciliation_plan_request_body(body: &[u8]) -> Result<(), ApiError> {
    if body.is_empty() {
        Ok(())
    } else {
        Err(ApiError(
            StatusCode::BAD_REQUEST,
            "this endpoint does not accept a request body. Plan contents are derived from the immutable Reconciliation evidence".into(),
        ))
    }
}

async fn plan_device_change(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((resource_id, adapter_id)): Path<(Uuid, String)>,
    Json(input): Json<AdapterTargetBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    require_action(&state.db, &context, "devices:plan", Some(resource_id)).await?;
    let adapter = state
        .adapters
        .get(&adapter_id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "adapter not found".into()))?;
    adapters::require_capability(adapter.as_ref(), "config.validate")
        .await
        .map_err(adapter_api_error)?;
    let request = AdapterRequest {
        tenant_id: context.tenant_id,
        resource_id,
        requested_capabilities: CapabilitySet::new(["config.validate"]),
        protocols: Vec::new(),
        target: input.target,
        credential: None,
    };
    let result = adapter.plan(&request).await.map_err(adapter_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource_id),
        "device.adapter_plan_previewed",
        serde_json::json!({"adapter_id": adapter_id}),
    )
    .await
    .map_err(|error| database_api_error(error, "audit Adapter plan preview failed"))?;
    Ok(Json(
        serde_json::json!({"adapter_id": adapter_id, "result": result}),
    ))
}

async fn verify_device_change(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((resource_id, adapter_id)): Path<(Uuid, String)>,
    Json(input): Json<AdapterTargetBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    require_action(&state.db, &context, "devices:verify", Some(resource_id)).await?;
    let adapter = state
        .adapters
        .get(&adapter_id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "adapter not found".into()))?;
    adapters::require_capability(adapter.as_ref(), "config.verify")
        .await
        .map_err(adapter_api_error)?;
    let request = AdapterRequest {
        tenant_id: context.tenant_id,
        resource_id,
        requested_capabilities: CapabilitySet::new(["state.read"]),
        protocols: Vec::new(),
        target: input.target,
        credential: None,
    };
    let result = adapter.verify(&request).await.map_err(adapter_api_error)?;
    Ok(Json(
        serde_json::json!({"adapter_id": adapter_id, "result": result}),
    ))
}

async fn list_resource_config_backups(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "devices:backup", Some(resource_id)).await?;
    let items = device_discovery::list_config_backups(
        &state.db,
        context.tenant_id,
        resource_id,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(|error| database_api_error(error, "list configuration backups failed"))?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn get_resource_config_backup(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((resource_id, backup_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state.db, &context, "devices:backup", Some(resource_id)).await?;
    let backup =
        device_discovery::get_config_backup(&state.db, context.tenant_id, resource_id, backup_id)
            .await
            .map_err(device_discovery_api_error)?;
    Ok(Json(backup))
}

async fn backup_device_config(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((resource_id, adapter_id)): Path<(Uuid, String)>,
    Json(input): Json<AdapterTargetBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    require_action(&state.db, &context, "discovery:read", Some(resource_id)).await?;
    require_action(&state.db, &context, "devices:backup", Some(resource_id)).await?;
    let adapter = state
        .adapters
        .get(&adapter_id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "adapter not found".into()))?;
    adapters::require_capability(adapter.as_ref(), "config.backup")
        .await
        .map_err(adapter_api_error)?;
    let request = AdapterRequest {
        tenant_id: context.tenant_id,
        resource_id,
        requested_capabilities: CapabilitySet::new(["config.backup"]),
        protocols: Vec::new(),
        target: input.target,
        credential: None,
    };
    let result = adapter
        .backup_config(&request)
        .await
        .map_err(adapter_api_error)?;
    let backup = device_discovery::create_config_backup(
        &state.db,
        context.tenant_id,
        context.principal_id,
        resource_id,
        &adapter_id,
        result.data.clone(),
    )
    .await
    .map_err(device_discovery_api_error)?;
    auth::append_audit(
        &state.db,
        context.tenant_id,
        Some(context.principal_id),
        Some(resource_id),
        "device.config_backup_created",
        serde_json::json!({"backup_id": backup["id"], "adapter_id": adapter_id}),
    )
    .await
    .map_err(|error| database_api_error(error, "audit configuration backup failed"))?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({"backup": backup, "metadata": result.metadata})),
    ))
}

fn adapter_api_error(error: adapters::AdapterError) -> ApiError {
    let status = match error.code.as_str() {
        "permission_denied" => StatusCode::FORBIDDEN,
        "adapter_not_found" => StatusCode::NOT_FOUND,
        "capability_unavailable"
        | "unsupported_operation"
        | "network_manager_conflict"
        | "network_manager_unknown" => StatusCode::CONFLICT,
        "timeout" => StatusCode::GATEWAY_TIMEOUT,
        "ansible_unavailable" | "ansible_not_configured" | "command_not_found" => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        "invalid_input" | "unsupported_configuration" | "invalid_credential" => {
            StatusCode::BAD_REQUEST
        }
        _ => StatusCode::BAD_GATEWAY,
    };
    ApiError(status, error.message)
}

fn device_discovery_api_error(error: DeviceDiscoveryError) -> ApiError {
    match error {
        DeviceDiscoveryError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message),
        DeviceDiscoveryError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "discovery authorization or target not found".into(),
        ),
        DeviceDiscoveryError::Disabled => ApiError(
            StatusCode::CONFLICT,
            "discovery authorization is disabled".into(),
        ),
        DeviceDiscoveryError::AlreadyRunning => ApiError(
            StatusCode::CONFLICT,
            "discovery is already running for this Resource".into(),
        ),
        DeviceDiscoveryError::NotAuthorized => ApiError(
            StatusCode::FORBIDDEN,
            "authorization does not allow this operation".into(),
        ),
        DeviceDiscoveryError::VaultUnavailable => ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "credential vault is not configured".into(),
        ),
        DeviceDiscoveryError::Adapter(error) => adapter_api_error(error),
        DeviceDiscoveryError::Database(error) => {
            database_api_error(error, "device discovery operation failed")
        }
    }
}

fn reconciliation_plan_api_error(
    error: crate::reconciliation_plan::ReconciliationPlanError,
) -> ApiError {
    use crate::reconciliation_plan::ReconciliationPlanError as Error;
    match error {
        Error::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message),
        Error::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "Reconciliation or bound Interface not found".into(),
        ),
        Error::PermissionDenied => ApiError(StatusCode::FORBIDDEN, "permission denied".into()),
        Error::Unsupported(message) => ApiError(StatusCode::UNPROCESSABLE_ENTITY, message),
        Error::Conflict(message) => ApiError(StatusCode::CONFLICT, message),
        Error::Database(error) => {
            database_api_error(error, "create Reconciliation Operations Plan failed")
        }
    }
}

fn reconciliation_execution_api_error(
    error: crate::reconciliation_execution::ReconciliationExecutionError,
) -> ApiError {
    use crate::reconciliation_execution::ReconciliationExecutionError as Error;
    match error {
        Error::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        Error::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "Reconciliation or WorkPlan not found".into(),
        ),
        Error::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        Error::PermissionDenied => ApiError(StatusCode::FORBIDDEN, "permission denied".into()),
        Error::Database(error) => {
            database_api_error(error, "create Reconciliation WorkPlan Task failed")
        }
        Error::Jobs(error) => ApiError(StatusCode::CONFLICT, error.to_string()),
        Error::Reconciliation(error) => ApiError(StatusCode::CONFLICT, error.to_string()),
        Error::Operations(error) => operations_api_error(error),
    }
}

async fn require_action(
    db: &DatabaseConnection,
    context: &AuthContext,
    action: &str,
    resource_id: Option<Uuid>,
) -> Result<(), ApiError> {
    match auth::authorize(db, context, action, resource_id).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into())),
        Err(error) => {
            error!(%error, %action, "policy evaluation failed");
            Err(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not evaluate policy".into(),
            ))
        }
    }
}

async fn reconciliation_read_permissions(
    db: &DatabaseConnection,
    context: &AuthContext,
    resource_ids: &[Uuid],
) -> Result<crate::reconciliation_read::ReconciliationReadPermissions, ApiError> {
    const ACTIONS: &[&str] = &[
        "operations:read",
        "discovery:read",
        "workplans:read",
        "jobs:read",
        "audit:read",
    ];
    let decisions = auth::authorize_resource_actions(db, context, ACTIONS, resource_ids)
        .await
        .map_err(|error| {
            error!(%error, "Reconciliation read Policy evaluation failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not evaluate policy".into(),
            )
        })?;
    let mut permissions = crate::reconciliation_read::ReconciliationReadPermissions::default();
    for resource_id in resource_ids {
        for (action, destination) in [
            ("operations:read", &mut permissions.operations),
            ("discovery:read", &mut permissions.discovery),
            ("workplans:read", &mut permissions.workplans),
            ("jobs:read", &mut permissions.jobs),
            ("audit:read", &mut permissions.audit),
        ] {
            if decisions
                .get(&(action.to_owned(), *resource_id))
                .copied()
                .unwrap_or(false)
            {
                destination.insert(*resource_id);
            }
        }
    }
    Ok(permissions)
}

async fn extend_reconciliation_linked_permissions(
    db: &DatabaseConnection,
    context: &AuthContext,
    tenant_id: Uuid,
    candidate_resource_ids: &[Uuid],
    permissions: &mut crate::reconciliation_read::ReconciliationReadPermissions,
) -> Result<(), ApiError> {
    let scopes =
        crate::reconciliation_read::linked_resource_scopes(db, tenant_id, candidate_resource_ids)
            .await
            .map_err(reconciliation_read_api_error)?;
    if scopes.is_empty() {
        return Ok(());
    }
    let related_resource_ids = scopes
        .iter()
        .map(|scope| scope.resource_id)
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let decisions = auth::authorize_resource_actions(
        db,
        context,
        &["workplans:read", "jobs:read"],
        &related_resource_ids,
    )
    .await
    .map_err(|error| {
        error!(%error, "Reconciliation linked Resource Policy evaluation failed");
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not evaluate policy".into(),
        )
    })?;
    let mut grouped = HashMap::<Uuid, (bool, bool)>::new();
    for scope in scopes {
        let workplans_allowed = decisions
            .get(&("workplans:read".into(), scope.resource_id))
            .copied()
            .unwrap_or(false);
        let jobs_allowed = decisions
            .get(&("jobs:read".into(), scope.resource_id))
            .copied()
            .unwrap_or(false);
        grouped
            .entry(scope.work_plan_id)
            .and_modify(|allowed| {
                allowed.0 &= workplans_allowed;
                allowed.1 &= jobs_allowed;
            })
            .or_insert((workplans_allowed, jobs_allowed));
    }
    for (work_plan_id, (workplans_allowed, jobs_allowed)) in grouped {
        if workplans_allowed {
            permissions.work_plan_ids.insert(work_plan_id);
        }
        if jobs_allowed {
            permissions.jobs_work_plan_ids.insert(work_plan_id);
        }
    }
    Ok(())
}

async fn require_resource_actions(
    db: &DatabaseConnection,
    context: &AuthContext,
    action: &str,
    resource_ids: &[Uuid],
) -> Result<(), ApiError> {
    if resource_ids.is_empty() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "operation has no target resources".into(),
        ));
    }
    for resource_id in resource_ids {
        require_action(db, context, action, Some(*resource_id)).await?;
    }
    Ok(())
}

fn discovery_api_error(error: DiscoveryError) -> ApiError {
    match error {
        DiscoveryError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        DiscoveryError::MissingSource => {
            ApiError(StatusCode::NOT_FOUND, "discovery source not found".into())
        }
        DiscoveryError::MissingCandidate => ApiError(
            StatusCode::NOT_FOUND,
            "discovery candidate not found".into(),
        ),
        DiscoveryError::SourceDisabled => {
            ApiError(StatusCode::CONFLICT, "discovery source is disabled".into())
        }
        DiscoveryError::AlreadyRegistered => ApiError(
            StatusCode::CONFLICT,
            "candidate is already registered".into(),
        ),
        DiscoveryError::Database(error) => database_api_error(error, "discovery operation failed"),
    }
}

fn jam_api_error(error: JamError) -> ApiError {
    match error {
        JamError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        JamError::InvalidEnrollment => ApiError(
            StatusCode::UNAUTHORIZED,
            "invalid or expired enrollment token".into(),
        ),
        JamError::Database(error) => database_api_error(error, "Jam operation failed"),
    }
}

fn operations_api_error(error: operations::OperationsError) -> ApiError {
    match error {
        operations::OperationsError::Invalid(message) => {
            ApiError(StatusCode::BAD_REQUEST, message.into())
        }
        operations::OperationsError::NotFound => {
            ApiError(StatusCode::NOT_FOUND, "Operations record not found".into())
        }
        operations::OperationsError::PermissionDenied => {
            ApiError(StatusCode::FORBIDDEN, "permission denied".into())
        }
        operations::OperationsError::Conflict(message) => {
            ApiError(StatusCode::CONFLICT, message.into())
        }
        operations::OperationsError::Protected(resource_id, reason) => ApiError(
            StatusCode::CONFLICT,
            format!("resource {resource_id} is protected: {reason}"),
        ),
        operations::OperationsError::MissingCapability(capability) => ApiError(
            StatusCode::CONFLICT,
            format!("required capability is unavailable: {capability}"),
        ),
        operations::OperationsError::Adapter(error) => {
            ApiError(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
        }
        operations::OperationsError::Database(database_error) => {
            database_api_error(database_error, "Operations request failed")
        }
    }
}

fn reconciliation_api_error(error: crate::reconciliation::ReconciliationError) -> ApiError {
    use crate::reconciliation::ReconciliationError as Error;
    match error {
        Error::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message),
        Error::NotFound => ApiError(StatusCode::NOT_FOUND, "Reconciliation not found".into()),
        Error::Conflict(message) | Error::Unsupported(message) => {
            ApiError(StatusCode::CONFLICT, message)
        }
        Error::StaleRevision | Error::AlreadyActive => {
            ApiError(StatusCode::CONFLICT, error.to_string())
        }
        Error::Database(database_error) => {
            database_api_error(database_error, "Reconciliation request failed")
        }
    }
}

fn reconciliation_read_api_error(
    error: crate::reconciliation_read::ReconciliationReadError,
) -> ApiError {
    use crate::reconciliation_read::ReconciliationReadError as Error;
    match error {
        Error::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        Error::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        Error::NotFound => ApiError(StatusCode::NOT_FOUND, "Reconciliation not found".into()),
        Error::Database(database_error) => {
            database_api_error(database_error, "Reconciliation read failed")
        }
        Error::Reconciliation(error) => reconciliation_api_error(error),
        Error::Operations(error) => operations_api_error(error),
        Error::WorkPlan(error) => match error {
            crate::workplans::WorkPlanError::Invalid(message) => {
                ApiError(StatusCode::BAD_REQUEST, message.into())
            }
            crate::workplans::WorkPlanError::NotFound => {
                ApiError(StatusCode::NOT_FOUND, "WorkPlan or Task not found".into())
            }
            crate::workplans::WorkPlanError::Conflict(message) => {
                ApiError(StatusCode::CONFLICT, message.into())
            }
            crate::workplans::WorkPlanError::Database(database_error) => {
                database_api_error(database_error, "WorkPlan read failed")
            }
            crate::workplans::WorkPlanError::Reconciliation(error) => {
                reconciliation_api_error(error)
            }
        },
        Error::Jobs(error) => match error {
            crate::jobs::JobsError::Invalid(message) => {
                ApiError(StatusCode::BAD_REQUEST, message.into())
            }
            crate::jobs::JobsError::NotFound => {
                ApiError(StatusCode::NOT_FOUND, "Job not found".into())
            }
            crate::jobs::JobsError::PermissionDenied => {
                ApiError(StatusCode::FORBIDDEN, "permission denied".into())
            }
            crate::jobs::JobsError::ResourceProtected(resource_id, reason) => ApiError(
                StatusCode::CONFLICT,
                format!("Resource {resource_id} is protected: {reason}"),
            ),
            crate::jobs::JobsError::LeaseLost
            | crate::jobs::JobsError::IdempotencyConflict
            | crate::jobs::JobsError::EventKeyConflict => {
                ApiError(StatusCode::CONFLICT, error.to_string())
            }
            crate::jobs::JobsError::Database(database_error) => {
                database_api_error(database_error, "Job read failed")
            }
        },
    }
}

fn map_group_api_error(error: GroupError) -> ApiError {
    match error {
        GroupError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        GroupError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "map group or member not found".into(),
        ),
        GroupError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        GroupError::Database(database_error) => {
            database_api_error(database_error, "map group operation failed")
        }
    }
}

fn parse_limit(limit: Option<i64>) -> Result<u64, ApiError> {
    let limit = limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be between 1 and 500".into(),
        ));
    }
    Ok(limit as u64)
}

fn auth_error_to_api(error: auth::AuthError) -> ApiError {
    match error {
        auth::AuthError::InvalidInput(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        auth::AuthError::AlreadyExists => {
            ApiError(StatusCode::CONFLICT, "username already exists".into())
        }
        auth::AuthError::Database(database_error) => {
            database_api_error(database_error, "authentication operation failed")
        }
        auth::AuthError::PasswordHash => ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "password hashing operation failed".into(),
        ),
    }
}

fn relation_create_error(error: RelationCreateError) -> ApiError {
    match error {
        RelationCreateError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        RelationCreateError::MissingResource => ApiError(
            StatusCode::NOT_FOUND,
            "source or target resource not found".into(),
        ),
        RelationCreateError::Duplicate => {
            ApiError(StatusCode::CONFLICT, "relation already exists".into())
        }
        RelationCreateError::Database(database_error) => {
            database_api_error(database_error, "relation operation failed")
        }
    }
}

fn map_api_error(error: MapError) -> ApiError {
    match error {
        MapError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        MapError::MissingMap => ApiError(StatusCode::NOT_FOUND, "map not found".into()),
        MapError::MissingView => ApiError(StatusCode::NOT_FOUND, "map view not found".into()),
        MapError::MissingResource => ApiError(StatusCode::NOT_FOUND, "resource not found".into()),
        MapError::Database(database_error) => {
            database_api_error(database_error, "map operation failed")
        }
    }
}

fn network_api_error(error: NetworkError) -> ApiError {
    match error {
        NetworkError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        NetworkError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "network resource not found in tenant".into(),
        ),
        NetworkError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        NetworkError::Database(database_error) => {
            database_api_error(database_error, "network operation failed")
        }
    }
}

fn rack_api_error(error: RackError) -> ApiError {
    match error {
        RackError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        RackError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "Rack or Resource not found in tenant".into(),
        ),
        RackError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        RackError::Database(database_error) => {
            database_api_error(database_error, "Rack operation failed")
        }
    }
}

fn database_api_error(error: DbErr, message: &str) -> ApiError {
    let status = match error.sql_err() {
        Some(SqlErr::UniqueConstraintViolation(_) | SqlErr::ForeignKeyConstraintViolation(_)) => {
            StatusCode::CONFLICT
        }
        Some(_) => StatusCode::INTERNAL_SERVER_ERROR,
        None => match &error {
            DbErr::Exec(RuntimeErr::SqlxError(sqlx_error))
            | DbErr::Query(RuntimeErr::SqlxError(sqlx_error)) => {
                match sqlx_error
                    .as_database_error()
                    .and_then(|database_error| database_error.code())
                {
                    Some(code) if matches!(code.as_ref(), "23001" | "23503" | "23505") => {
                        StatusCode::CONFLICT
                    }
                    Some(code)
                        if matches!(code.as_ref(), "23502" | "23514" | "22P02" | "22001") =>
                    {
                        StatusCode::BAD_REQUEST
                    }
                    _ => StatusCode::INTERNAL_SERVER_ERROR,
                }
            }
            DbErr::Custom(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        },
    };
    error!(%error, %message, "database operation failed");
    ApiError(status, message.into())
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use sea_orm::{DatabaseBackend, MockDatabase};
    use tower::ServiceExt;

    use super::{LoginRateLimiter, ensure_empty_reconciliation_plan_request_body, router};

    fn test_router() -> axum::Router {
        let db = MockDatabase::new(DatabaseBackend::Postgres).into_connection();
        router(db)
    }

    #[tokio::test]
    async fn liveness_is_independent_of_database() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn protected_resource_api_requires_authentication() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/resources")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn login_is_public_but_does_not_accept_unknown_fields() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"username":"operator","password":"secret","admin":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn login_limiter_blocks_after_five_attempts_and_resets_on_success() {
        let limiter = LoginRateLimiter::default();
        for _ in 0..5 {
            assert!(limiter.reserve("Operator").await);
        }
        assert!(!limiter.reserve("operator").await);
        limiter.clear("operator").await;
        assert!(limiter.reserve("operator").await);
    }

    #[test]
    fn reconciliation_plan_endpoint_rejects_caller_supplied_json_fields() {
        assert!(ensure_empty_reconciliation_plan_request_body(&[]).is_ok());
        let error = ensure_empty_reconciliation_plan_request_body(
            br#"{"operation":"arbitrary-command","mtu":9000}"#,
        )
        .expect_err("caller-supplied fields must be rejected");
        assert_eq!(error.0, StatusCode::BAD_REQUEST);
    }
}
