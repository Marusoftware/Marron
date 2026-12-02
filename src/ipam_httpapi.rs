//! Authenticated HTTP surface for IPAM.

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use sea_orm::{DatabaseConnection, DatabaseTransaction, DbErr, TransactionTrait};
use serde::{Deserialize, Serialize};
use tracing::error;
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    ipam::{self, IpamError, SpecialGroupKind},
};

#[derive(Clone)]
struct IpamState {
    db: DatabaseConnection,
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
struct IpamListQuery {
    limit: Option<i64>,
    family: Option<i32>,
    l2_domain_id: Option<Uuid>,
    interface_id: Option<Uuid>,
    #[serde(rename = "vrf_domain_id", alias = "vrf_id")]
    vrf_id: Option<String>,
    q: Option<String>,
}

pub fn router(db: DatabaseConnection) -> Router {
    let state = IpamState { db };
    let protected = Router::new()
        .route(
            "/api/v1/ipam/prefixes",
            get(list_prefixes).post(create_prefix),
        )
        .route(
            "/api/v1/ipam/prefixes/{prefix_id}",
            get(get_prefix).patch(update_prefix).delete(delete_prefix),
        )
        .route("/api/v1/ipam/prefixes/{prefix_id}/usage", get(prefix_usage))
        .route(
            "/api/v1/ipam/addresses",
            get(list_addresses).post(create_address),
        )
        .route(
            "/api/v1/ipam/addresses/{address_id}",
            get(get_address)
                .patch(update_address)
                .delete(delete_address),
        )
        .route(
            "/api/v1/ipam/assignments",
            get(list_assignments).post(create_assignment),
        )
        .route(
            "/api/v1/ipam/assignments/{assignment_id}",
            get(get_assignment)
                .patch(update_assignment)
                .delete(delete_assignment),
        )
        .route("/api/v1/ipam/search", get(search))
        .merge(special_group_routes(
            "/api/v1/ipam/vrrp-groups",
            SpecialGroupKind::Vrrp,
        ))
        .merge(special_group_routes(
            "/api/v1/ipam/anycast-groups",
            SpecialGroupKind::Anycast,
        ))
        .merge(special_group_routes(
            "/api/v1/ipam/multicast-groups",
            SpecialGroupKind::Multicast,
        ))
        .route(
            "/api/v1/ipam/vrrp-groups/{group_id}/addresses",
            post(add_vrrp_address),
        )
        .route(
            "/api/v1/ipam/vrrp-groups/{group_id}/addresses/{address_id}",
            delete(delete_vrrp_address),
        )
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    Router::new().merge(protected).with_state(state)
}

fn special_group_routes(path: &'static str, kind: SpecialGroupKind) -> Router<IpamState> {
    Router::new()
        .route(path, get(list_special_groups).post(create_special_group))
        .route(
            &format!("{path}/{{group_id}}"),
            get(get_special_group).delete(delete_special_group),
        )
        .route(
            &format!("{path}/{{group_id}}/members"),
            get(list_group_members).post(add_group_member),
        )
        .route(
            &format!("{path}/{{group_id}}/members/{{interface_id}}"),
            delete(delete_group_member),
        )
        .layer(Extension(kind))
}

async fn require_auth(
    State(state): State<IpamState>,
    mut request: Request,
    next: Next,
) -> Response {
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
            error!(%database_error, "authenticate IPAM request failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not authenticate request".into(),
            )
            .into_response()
        }
    }
}

async fn require_action(
    state: &IpamState,
    context: &AuthContext,
    action: &str,
) -> Result<(), ApiError> {
    match auth::authorize(&state.db, context, action, None).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into())),
        Err(database_error) => {
            error!(%database_error, %action, "IPAM policy evaluation failed");
            Err(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not evaluate policy".into(),
            ))
        }
    }
}

async fn append_audit(
    transaction: &DatabaseTransaction,
    context: &AuthContext,
    event_type: &str,
    metadata: serde_json::Value,
) -> Result<(), ApiError> {
    auth::append_audit(
        transaction,
        context.tenant_id,
        Some(context.principal_id),
        None,
        event_type,
        metadata,
    )
    .await
    .map_err(|error| database_api_error(error, "could not record IPAM audit event"))
}

fn parse_limit(limit: Option<i64>) -> Result<u64, ApiError> {
    let limit = limit.unwrap_or(100);
    if limit < 1 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be positive".into(),
        ));
    }
    Ok((limit as u64).min(500))
}

fn parse_family(family: Option<i32>) -> Result<Option<i32>, ApiError> {
    match family {
        Some(4 | 6) | None => Ok(family),
        Some(_) => Err(ApiError(
            StatusCode::BAD_REQUEST,
            "family must be 4 or 6".into(),
        )),
    }
}

fn parse_vrf_filter(value: Option<String>) -> Result<Option<Option<Uuid>>, ApiError> {
    let Some(value) = value else { return Ok(None) };
    if matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "default" | "none" | "null"
    ) {
        return Ok(Some(None));
    }
    Uuid::parse_str(value.trim())
        .map(Some)
        .map(Some)
        .map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "vrf_domain_id must be a UUID or 'default'".into(),
            )
        })
}

fn ipam_api_error(error: IpamError) -> ApiError {
    match error {
        IpamError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        IpamError::NotFound => ApiError(StatusCode::NOT_FOUND, "IPAM record not found".into()),
        IpamError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        IpamError::Database(error) => database_api_error(error, "IPAM operation failed"),
    }
}

fn database_api_error(error: DbErr, message: &'static str) -> ApiError {
    error!(%error, "{message}");
    ApiError(StatusCode::INTERNAL_SERVER_ERROR, message.into())
}

fn db_to_ipam_error(error: DbErr) -> ApiError {
    ipam_api_error(error.into())
}

async fn list_prefixes(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<IpamListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    let items = ipam::list_prefixes(
        &state.db,
        context.tenant_id,
        parse_family(query.family)?,
        query.l2_domain_id,
        parse_vrf_filter(query.vrf_id)?,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(ipam_api_error)?;
    Ok(Json(serde_json::json!({"items":items})))
}

async fn create_prefix(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<ipam::CreatePrefix>,
) -> Result<(StatusCode, Json<ipam::Prefix>), ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "could not start Prefix transaction"))?;
    let item = ipam::create_prefix(&transaction, context.tenant_id, input)
        .await
        .map_err(ipam_api_error)?;
    append_audit(
        &transaction,
        &context,
        "ipam.prefix_created",
        serde_json::json!({"prefix_id":item.id,"prefix":item.prefix}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit Prefix transaction"))?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_prefix(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(prefix_id): Path<Uuid>,
) -> Result<Json<ipam::Prefix>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    ipam::get_prefix(&state.db, context.tenant_id, prefix_id)
        .await
        .map_err(db_to_ipam_error)?
        .map(Json)
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))
}

async fn update_prefix(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(prefix_id): Path<Uuid>,
    Json(input): Json<ipam::UpdatePrefix>,
) -> Result<Json<ipam::Prefix>, ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "could not start Prefix transaction"))?;
    let item = ipam::update_prefix(&transaction, context.tenant_id, prefix_id, input)
        .await
        .map_err(ipam_api_error)?
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))?;
    append_audit(
        &transaction,
        &context,
        "ipam.prefix_updated",
        serde_json::json!({"prefix_id":prefix_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit Prefix transaction"))?;
    Ok(Json(item))
}

async fn delete_prefix(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(prefix_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state, &context, "ipam:delete").await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "could not start Prefix transaction"))?;
    if !ipam::delete_prefix(&transaction, context.tenant_id, prefix_id)
        .await
        .map_err(db_to_ipam_error)?
    {
        return Err(ipam_api_error(IpamError::NotFound));
    }
    append_audit(
        &transaction,
        &context,
        "ipam.prefix_deleted",
        serde_json::json!({"prefix_id":prefix_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit Prefix transaction"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn prefix_usage(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(prefix_id): Path<Uuid>,
) -> Result<Json<ipam::PrefixUsage>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    ipam::prefix_usage(&state.db, context.tenant_id, prefix_id)
        .await
        .map_err(db_to_ipam_error)?
        .map(Json)
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))
}

async fn list_addresses(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<IpamListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    let items = ipam::list_ip_addresses(
        &state.db,
        context.tenant_id,
        parse_family(query.family)?,
        query.q.as_deref(),
        parse_limit(query.limit)?,
    )
    .await
    .map_err(db_to_ipam_error)?;
    Ok(Json(serde_json::json!({"items":items})))
}

async fn create_address(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<ipam::CreateIpAddress>,
) -> Result<(StatusCode, Json<ipam::IpAddress>), ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "could not start IP address transaction"))?;
    let item = ipam::create_ip_address(&transaction, context.tenant_id, input)
        .await
        .map_err(ipam_api_error)?;
    append_audit(
        &transaction,
        &context,
        "ipam.address_created",
        serde_json::json!({"address_id":item.id,"address":item.address}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit IP address transaction"))?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_address(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(address_id): Path<Uuid>,
) -> Result<Json<ipam::IpAddress>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    ipam::get_ip_address(&state.db, context.tenant_id, address_id)
        .await
        .map_err(db_to_ipam_error)?
        .map(Json)
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))
}

async fn update_address(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(address_id): Path<Uuid>,
    Json(input): Json<ipam::UpdateIpAddress>,
) -> Result<Json<ipam::IpAddress>, ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "could not start IP address transaction"))?;
    let item = ipam::update_ip_address(&transaction, context.tenant_id, address_id, input)
        .await
        .map_err(ipam_api_error)?
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))?;
    append_audit(
        &transaction,
        &context,
        "ipam.address_updated",
        serde_json::json!({"address_id":address_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit IP address transaction"))?;
    Ok(Json(item))
}

async fn delete_address(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(address_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state, &context, "ipam:delete").await?;
    let transaction = state
        .db
        .begin()
        .await
        .map_err(|error| database_api_error(error, "could not start IP address transaction"))?;
    if !ipam::delete_ip_address(&transaction, context.tenant_id, address_id)
        .await
        .map_err(db_to_ipam_error)?
    {
        return Err(ipam_api_error(IpamError::NotFound));
    }
    append_audit(
        &transaction,
        &context,
        "ipam.address_deleted",
        serde_json::json!({"address_id":address_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit IP address transaction"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_assignments(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<IpamListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    let items = ipam::list_ip_assignments(
        &state.db,
        context.tenant_id,
        query.interface_id,
        query.l2_domain_id,
        parse_vrf_filter(query.vrf_id)?,
        parse_family(query.family)?,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(db_to_ipam_error)?;
    Ok(Json(serde_json::json!({"items":items})))
}

async fn create_assignment(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<ipam::CreateIpAssignment>,
) -> Result<(StatusCode, Json<ipam::IpAssignment>), ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "could not start IP assignment transaction")
        })?;
    let item = ipam::create_ip_assignment(&transaction, context.tenant_id, input)
        .await
        .map_err(ipam_api_error)?;
    append_audit(&transaction, &context, "ipam.assignment_created", serde_json::json!({"assignment_id":item.id,"address":item.address,"interface_id":item.interface_id,"l2_domain_id":item.l2_domain_id,"vrf_domain_id":item.vrf_id})).await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit IP assignment transaction"))?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_assignment(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(assignment_id): Path<Uuid>,
) -> Result<Json<ipam::IpAssignment>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    ipam::get_ip_assignment(&state.db, context.tenant_id, assignment_id)
        .await
        .map_err(db_to_ipam_error)?
        .map(Json)
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))
}

async fn update_assignment(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(assignment_id): Path<Uuid>,
    Json(input): Json<ipam::UpdateIpAssignment>,
) -> Result<Json<ipam::IpAssignment>, ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "could not start IP assignment transaction")
        })?;
    let item = ipam::update_ip_assignment(&transaction, context.tenant_id, assignment_id, input)
        .await
        .map_err(ipam_api_error)?
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))?;
    append_audit(
        &transaction,
        &context,
        "ipam.assignment_updated",
        serde_json::json!({"assignment_id":assignment_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit IP assignment transaction"))?;
    Ok(Json(item))
}

async fn delete_assignment(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(assignment_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state, &context, "ipam:delete").await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "could not start IP assignment transaction")
        })?;
    if !ipam::delete_ip_assignment(&transaction, context.tenant_id, assignment_id)
        .await
        .map_err(db_to_ipam_error)?
    {
        return Err(ipam_api_error(IpamError::NotFound));
    }
    append_audit(
        &transaction,
        &context,
        "ipam.assignment_deleted",
        serde_json::json!({"assignment_id":assignment_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit IP assignment transaction"))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn search(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<IpamListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    let query_text = query
        .q
        .as_deref()
        .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, "q is required".into()))?;
    let items = ipam::search(
        &state.db,
        context.tenant_id,
        query_text,
        parse_family(query.family)?,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(ipam_api_error)?;
    Ok(Json(serde_json::json!({"items":items})))
}

async fn list_special_groups(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Query(query): Query<IpamListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    let items = ipam::list_special_groups(
        &state.db,
        context.tenant_id,
        kind,
        parse_limit(query.limit)?,
    )
    .await
    .map_err(db_to_ipam_error)?;
    Ok(Json(serde_json::json!({"items":items})))
}

async fn create_special_group(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Json(input): Json<ipam::CreateSpecialGroup>,
) -> Result<(StatusCode, Json<ipam::SpecialGroup>), ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(error, "could not start special address group transaction")
    })?;
    let item = match kind {
        SpecialGroupKind::Vrrp => {
            ipam::create_vrrp_group(&transaction, context.tenant_id, input).await
        }
        SpecialGroupKind::Anycast => {
            ipam::create_anycast_group(&transaction, context.tenant_id, input).await
        }
        SpecialGroupKind::Multicast => {
            ipam::create_multicast_group(&transaction, context.tenant_id, input).await
        }
    }
    .map_err(ipam_api_error)?;
    append_audit(
        &transaction,
        &context,
        "ipam.special_group_created",
        serde_json::json!({"kind":format!("{kind:?}").to_ascii_lowercase(),"group_id":item.id}),
    )
    .await?;
    transaction.commit().await.map_err(|error| {
        database_api_error(error, "could not commit special address group transaction")
    })?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_special_group(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Path(group_id): Path<Uuid>,
) -> Result<Json<ipam::SpecialGroup>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    ipam::get_special_group(&state.db, context.tenant_id, group_id, kind)
        .await
        .map_err(db_to_ipam_error)?
        .map(Json)
        .ok_or_else(|| ipam_api_error(IpamError::NotFound))
}

async fn delete_special_group(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Path(group_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_action(&state, &context, "ipam:delete").await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(error, "could not start special address group transaction")
    })?;
    if !ipam::delete_special_group(&transaction, context.tenant_id, group_id, kind)
        .await
        .map_err(db_to_ipam_error)?
    {
        return Err(ipam_api_error(IpamError::NotFound));
    }
    append_audit(
        &transaction,
        &context,
        "ipam.special_group_deleted",
        serde_json::json!({"kind":format!("{kind:?}").to_ascii_lowercase(),"group_id":group_id}),
    )
    .await?;
    transaction.commit().await.map_err(|error| {
        database_api_error(error, "could not commit special address group transaction")
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_group_members(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Path(group_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "ipam:read").await?;
    let items = ipam::list_special_group_members(&state.db, context.tenant_id, group_id, kind)
        .await
        .map_err(db_to_ipam_error)?;
    Ok(Json(serde_json::json!({"items":items})))
}

async fn add_group_member(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Path(group_id): Path<Uuid>,
    Json(input): Json<ipam::CreateSpecialGroupMember>,
) -> Result<(StatusCode, Json<ipam::SpecialGroupMember>), ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(
            error,
            "could not start special address membership transaction",
        )
    })?;
    let item =
        ipam::add_special_group_member(&transaction, context.tenant_id, group_id, kind, input)
            .await
            .map_err(ipam_api_error)?;
    append_audit(&transaction, &context, "ipam.special_group_member_added", serde_json::json!({"kind":format!("{kind:?}").to_ascii_lowercase(),"group_id":group_id,"interface_id":item.interface_id})).await?;
    transaction.commit().await.map_err(|error| {
        database_api_error(
            error,
            "could not commit special address membership transaction",
        )
    })?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn delete_group_member(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Extension(kind): Extension<SpecialGroupKind>,
    Path((group_id, interface_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state, &context, "ipam:delete").await?;
    let transaction = state.db.begin().await.map_err(|error| {
        database_api_error(
            error,
            "could not start special address membership transaction",
        )
    })?;
    if !ipam::delete_special_group_member(
        &transaction,
        context.tenant_id,
        group_id,
        interface_id,
        kind,
    )
    .await
    .map_err(db_to_ipam_error)?
    {
        return Err(ipam_api_error(IpamError::NotFound));
    }
    append_audit(&transaction, &context, "ipam.special_group_member_deleted", serde_json::json!({"kind":format!("{kind:?}").to_ascii_lowercase(),"group_id":group_id,"interface_id":interface_id})).await?;
    transaction.commit().await.map_err(|error| {
        database_api_error(
            error,
            "could not commit special address membership transaction",
        )
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn add_vrrp_address(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path(group_id): Path<Uuid>,
    Json(input): Json<ipam::CreateSpecialGroupAddress>,
) -> Result<Json<ipam::SpecialGroup>, ApiError> {
    require_action(&state, &context, "ipam:write").await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "could not start VRRP address transaction")
        })?;
    let item =
        ipam::add_vrrp_group_address(&transaction, context.tenant_id, group_id, &input.address)
            .await
            .map_err(ipam_api_error)?;
    append_audit(
        &transaction,
        &context,
        "ipam.vrrp_address_added",
        serde_json::json!({"group_id":group_id,"address":input.address}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit VRRP address transaction"))?;
    Ok(Json(item))
}

async fn delete_vrrp_address(
    State(state): State<IpamState>,
    Extension(context): Extension<AuthContext>,
    Path((group_id, address_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    require_action(&state, &context, "ipam:delete").await?;
    let transaction =
        state.db.begin().await.map_err(|error| {
            database_api_error(error, "could not start VRRP address transaction")
        })?;
    if !ipam::delete_vrrp_group_address(&transaction, context.tenant_id, group_id, address_id)
        .await
        .map_err(db_to_ipam_error)?
    {
        return Err(ipam_api_error(IpamError::NotFound));
    }
    append_audit(
        &transaction,
        &context,
        "ipam.vrrp_address_deleted",
        serde_json::json!({"group_id":group_id,"address_id":address_id}),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| database_api_error(error, "could not commit VRRP address transaction"))?;
    Ok(StatusCode::NO_CONTENT)
}
