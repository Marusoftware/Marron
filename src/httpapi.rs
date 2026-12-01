use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post, put},
};
use sea_orm::{DatabaseConnection, DbErr, RuntimeErr, SqlErr, TransactionTrait};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::time::timeout;
use tower_http::{limit::RequestBodyLimitLayer, trace::TraceLayer};
use tracing::error;
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    discovery::{self, DiscoveryError},
    jam::{self, JamError},
    map_groups::{self, GroupError},
    maps::{self, CreateMap, CreateView, GraphLimits, MapError, UpsertLayoutItem},
    operations::{
        self,
        adapter::{OperationsAdapterBridge, UnavailableOperationsAdapterBridge},
    },
    relations::{self, CreateError as RelationCreateError, CreateRelation, UpdateRelation},
    resources::{self, CreateResource, UpdateResource},
};

#[derive(Clone)]
struct AppState {
    db: DatabaseConnection,
    login_limiter: LoginRateLimiter,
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
struct GraphQuery {
    resource_limit: Option<u64>,
    relation_limit: Option<u64>,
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

pub fn router(db: DatabaseConnection) -> Router {
    router_with_adapter_bridge(db, Arc::new(UnavailableOperationsAdapterBridge))
}

pub fn router_with_adapter_bridge(
    db: DatabaseConnection,
    adapter_bridge: Arc<dyn OperationsAdapterBridge>,
) -> Router {
    let state = AppState {
        db,
        login_limiter: LoginRateLimiter::default(),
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
            "/api/v1/operations/protections",
            get(list_resource_protections).post(create_resource_protection),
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

    Router::new()
        .route("/healthz", get(liveness))
        .route("/readyz", get(readiness))
        .route("/api/v1/auth/login", post(auth_login))
        .route("/api/v1/jam/enroll", post(enroll_jam))
        .merge(protected)
        .layer(RequestBodyLimitLayer::new(1024 * 1024))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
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

    use super::{LoginRateLimiter, router};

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
}
