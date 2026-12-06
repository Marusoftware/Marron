//! Authenticated HTTP API for Resource-scoped Maintenance.

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use sea_orm::{DatabaseConnection, DbErr, RuntimeErr, SqlErr};
use serde::Deserialize;
use tracing::error;
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    maintenance::{self, *},
};

#[derive(Clone)]
struct MaintenanceState {
    db: DatabaseConnection,
}

#[derive(serde::Serialize)]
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
    offset: Option<i64>,
    status: Option<String>,
}

pub fn router(db: DatabaseConnection) -> Router {
    let state = MaintenanceState { db };
    let protected = Router::new()
        .route(
            "/api/v1/work-plans/{work_plan_id}/maintenances",
            get(list_maintenances).post(create_maintenance),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}",
            get(get_maintenance),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/confirm-start",
            post(confirm_start),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/start",
            post(confirm_start),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/start-immediately",
            post(start_immediately),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/confirm-end",
            post(confirm_end),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/end",
            post(confirm_end),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/interrupt",
            post(interrupt),
        )
        .route("/api/v1/maintenances/{maintenance_id}/resume", post(resume))
        .route("/api/v1/maintenances/{maintenance_id}/cancel", post(cancel))
        .route(
            "/api/v1/maintenances/{maintenance_id}/mark-missed",
            post(mark_missed),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/reschedule",
            post(reschedule),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/participants",
            post(add_participant),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/participants/{principal_id}",
            delete(remove_participant).post(remove_participant),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/handovers",
            post(propose_handover),
        )
        .route(
            "/api/v1/maintenances/{maintenance_id}/handovers/{handover_id}/accept",
            post(accept_handover),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/conflicts",
            get(list_conflicts),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/conflicts/{conflict_id}/acknowledge",
            post(acknowledge_conflict),
        )
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));
    Router::new().merge(protected).with_state(state)
}

async fn require_auth(
    State(state): State<MaintenanceState>,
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
            error!(%database_error, "Maintenance authentication failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not authenticate request".into(),
            )
            .into_response()
        }
    }
}

async fn require_policy(
    state: &MaintenanceState,
    context: &AuthContext,
    action: &str,
    resource_id: Uuid,
) -> Result<(), ApiError> {
    match auth::authorize(&state.db, context, action, Some(resource_id)).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into())),
        Err(database_error) => {
            error!(%database_error, %action, %resource_id, "Maintenance Policy evaluation failed");
            Err(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not evaluate Policy".into(),
            ))
        }
    }
}

fn maintenance_api_error(error: MaintenanceError) -> ApiError {
    match error {
        MaintenanceError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        MaintenanceError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "Maintenance or related record not found in this Tenant".into(),
        ),
        MaintenanceError::PermissionDenied => {
            ApiError(StatusCode::FORBIDDEN, "permission denied".into())
        }
        MaintenanceError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        MaintenanceError::Database(error) => database_api_error(error),
        MaintenanceError::Outbox(error) => {
            error!(%error, "Maintenance Outbox write failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Maintenance operation failed".into(),
            )
        }
    }
}

fn database_api_error(error: DbErr) -> ApiError {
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
                    .as_deref()
                {
                    Some("23001" | "23503" | "23505" | "23514" | "23P01") => StatusCode::CONFLICT,
                    Some("23502" | "22P02" | "22001") => StatusCode::BAD_REQUEST,
                    _ => StatusCode::INTERNAL_SERVER_ERROR,
                }
            }
            DbErr::Custom(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        },
    };
    error!(%error, "Maintenance database operation failed");
    ApiError(status, "Maintenance operation failed".into())
}

fn parse_page(query: &ListQuery) -> Result<(u64, u64), ApiError> {
    let limit = query.limit.unwrap_or(100);
    let offset = query.offset.unwrap_or(0);
    if !(1..=500).contains(&limit) || offset < 0 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be 1-500 and offset must be non-negative".into(),
        ));
    }
    Ok((limit as u64, offset as u64))
}

async fn list_maintenances(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let read = auth::authorize(&state.db, &context, "workplans:read", None)
        .await
        .map_err(|error| database_api_error(error))?;
    if !read {
        return Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into()));
    }
    let (limit, offset) = parse_page(&query)?;
    let items = maintenance::list_maintenances(
        &state.db,
        context.tenant_id,
        work_plan_id,
        query.status.as_deref(),
        limit,
        offset,
    )
    .await
    .map_err(maintenance_api_error)?;
    for item in &items {
        require_policy(&state, &context, "maintenance:read", item.resource_id).await?;
    }
    Ok(Json(
        serde_json::json!({"items":items,"limit":limit,"offset":offset}),
    ))
}

async fn create_maintenance(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<CreateMaintenance>,
) -> Result<(StatusCode, Json<MaintenanceDetails>), ApiError> {
    let item = maintenance::create_maintenance(&state.db, &context, work_plan_id, input)
        .await
        .map_err(maintenance_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_maintenance(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    let item = maintenance::get_maintenance(&state.db, context.tenant_id, maintenance_id)
        .await
        .map_err(maintenance_api_error)?;
    require_policy(
        &state,
        &context,
        "maintenance:read",
        item.maintenance.resource_id,
    )
    .await?;
    Ok(Json(item))
}

async fn confirm_start(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::confirm_start(&state.db, &context, maintenance_id, input.expected_version)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn start_immediately(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::start_immediately(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn confirm_end(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ConfirmEnd>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::confirm_end(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn interrupt(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::interrupt(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn resume(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::resume(&state.db, &context, maintenance_id, input.expected_version)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn cancel(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::cancel(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn mark_missed(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::mark_missed(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn reschedule(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<Reschedule>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::reschedule(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn add_participant(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<AddParticipant>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::add_participant(&state.db, &context, maintenance_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn remove_participant(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path((maintenance_id, principal_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<RemoveParticipant>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::remove_participant(&state.db, &context, maintenance_id, principal_id, input)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn propose_handover(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(maintenance_id): Path<Uuid>,
    Json(input): Json<ProposeHandover>,
) -> Result<(StatusCode, Json<MaintenanceDetails>), ApiError> {
    let item = maintenance::propose_handover(&state.db, &context, maintenance_id, input)
        .await
        .map_err(maintenance_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn accept_handover(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path((maintenance_id, handover_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<MaintenanceDetails>, ApiError> {
    maintenance::accept_handover(
        &state.db,
        &context,
        maintenance_id,
        handover_id,
        input.expected_version,
    )
    .await
    .map(Json)
    .map_err(maintenance_api_error)
}

async fn list_conflicts(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
) -> Result<Json<Vec<MaintenanceConflict>>, ApiError> {
    let plan =
        crate::workplans::list_resource_target_ids(&state.db, context.tenant_id, work_plan_id)
            .await
            .map_err(|_| {
                ApiError(
                    StatusCode::NOT_FOUND,
                    "WorkPlan not found in this Tenant".into(),
                )
            })?;
    let allowed = if plan.is_empty() {
        auth::authorize(&state.db, &context, "workplans:read", None)
            .await
            .map_err(database_api_error)?
    } else {
        let mut allowed = true;
        for resource_id in plan {
            if !auth::authorize(&state.db, &context, "maintenance:read", Some(resource_id))
                .await
                .map_err(database_api_error)?
            {
                allowed = false;
                break;
            }
        }
        allowed
    };
    if !allowed {
        return Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into()));
    }
    maintenance::refresh_work_plan_conflicts(&state.db, context.tenant_id, work_plan_id)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}

async fn acknowledge_conflict(
    State(state): State<MaintenanceState>,
    Extension(context): Extension<AuthContext>,
    Path((work_plan_id, conflict_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<AcknowledgeConflict>,
) -> Result<Json<MaintenanceConflict>, ApiError> {
    maintenance::acknowledge_conflict(&state.db, &context, work_plan_id, conflict_id, input.reason)
        .await
        .map(Json)
        .map_err(maintenance_api_error)
}
