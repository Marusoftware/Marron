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
    workplans,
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
struct ReconciliationPageQuery {
    limit: Option<i64>,
    offset: Option<i64>,
    resource_id: Option<Uuid>,
    status: Option<String>,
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
        .route("/api/v1/reconciliations", get(list_reconciliations))
        .route(
            "/api/v1/reconciliations/{reconciliation_id}",
            get(get_reconciliation),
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
        .merge(…30203 tokens truncated…put): Json<AdapterTargetBody>,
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
