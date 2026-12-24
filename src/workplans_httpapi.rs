//! Authenticated HTTP API for WorkPlan Core and Manual Tasks.

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use sea_orm::{DatabaseConnection, DbErr, RuntimeErr, SqlErr};
use serde::{Deserialize, Serialize};
use tracing::error;
use uuid::Uuid;

use crate::{
    auth::{self, AuthContext},
    jobs::{self, IndeterminateDecision, JobRegistry, ResolveIndeterminateJob},
    operations::OperationsError,
    protection::{self, CloseOutWorkPlanProtections, CreateWorkPlanProtection, ReleaseRequest},
    workplan_jobs::{self, WorkPlanJobError},
    workplans::{self, *},
};

#[derive(Clone)]
struct WorkPlansState {
    db: DatabaseConnection,
    job_registry: JobRegistry,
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
    offset: Option<i64>,
    status: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelTaskJobInput {
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveTaskJobInput {
    rationale: String,
    evidence: serde_json::Value,
    decision: ResolveTaskJobDecision,
}

#[derive(Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
enum ResolveTaskJobDecision {
    ConfirmSucceeded {
        result: serde_json::Value,
    },
    ConfirmNotApplied,
    AuthorizeReplay {
        acknowledge_duplicate_side_effect_risk: bool,
    },
    ConfirmFailed {
        code: String,
        message: String,
    },
}

#[cfg(test)]
pub fn router(db: DatabaseConnection) -> Router {
    router_with_registry(db, JobRegistry::new())
}

pub fn router_with_registry(db: DatabaseConnection, job_registry: JobRegistry) -> Router {
    let state = WorkPlansState { db, job_registry };
    let protected = Router::new()
        .route(
            "/api/v1/work-plans",
            get(list_work_plans).post(create_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}",
            get(get_work_plan).patch(update_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/plan",
            post(plan_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/start",
            post(start_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/suspend",
            post(suspend_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/resume",
            post(resume_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/fail",
            post(fail_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/cancel",
            post(cancel_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/complete",
            post(complete_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/complete-override",
            post(complete_work_plan_override),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/completion-exceptions",
            post(grant_completion_exceptions),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/assignments",
            post(assign_work_plan),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/targets",
            post(add_resource_target),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/protection-requests",
            get(list_work_plan_protection_requests).post(create_work_plan_protection_request),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/protection-requests/close-out",
            post(close_out_work_plan_protection_requests),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/protection-requests/{request_id}/activate",
            post(activate_work_plan_protection_request),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/protection-requests/{request_id}/release",
            post(release_work_plan_protection_request),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/tasks",
            get(list_tasks).post(create_task),
        )
        .route(
            "/api/v1/work-plans/{work_plan_id}/progress",
            post(set_manual_progress),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}",
            get(get_task).patch(update_task),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/dependencies",
            post(add_task_dependency),
        )
        .route("/api/v1/work-plan-tasks/{task_id}/start", post(start_task))
        .route(
            "/api/v1/work-plan-tasks/{task_id}/complete",
            post(complete_task),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/verify",
            post(verify_task),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/skip",
            post(skip_optional_task),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/skip-requests",
            post(request_required_task_skip),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/reopen",
            post(reopen_task),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/resolve",
            post(resolve_task),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs",
            get(list_task_jobs).post(enqueue_task_job),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs/retry",
            post(retry_task_job),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs/{job_id}/attempts",
            get(list_task_job_attempts),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs/{job_id}/events",
            get(list_task_job_events),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs/{job_id}/resolutions",
            get(list_task_job_resolutions),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs/{job_id}/cancel",
            post(cancel_task_job),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/jobs/{job_id}/resolve",
            post(resolve_task_job),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/attempts",
            get(list_attempts),
        )
        .route(
            "/api/v1/work-plan-tasks/{task_id}/attempts/{attempt_id}/evidence",
            get(list_evidence).post(add_evidence),
        )
        .route(
            "/api/v1/work-plan-skip-requests/{request_id}/decision",
            post(decide_required_task_skip),
        )
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    Router::new().merge(protected).with_state(state)
}

async fn require_auth(
    State(state): State<WorkPlansState>,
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
            error!(%database_error, "WorkPlan authentication failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not authenticate request".into(),
            )
            .into_response()
        }
    }
}

async fn require_action(
    state: &WorkPlansState,
    context: &AuthContext,
    action: &str,
) -> Result<(), ApiError> {
    match auth::authorize(&state.db, context, action, None).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into())),
        Err(database_error) => {
            error!(%database_error, %action, "WorkPlan Policy evaluation failed");
            Err(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not evaluate Policy".into(),
            ))
        }
    }
}

async fn require_action_for_resources(
    state: &WorkPlansState,
    context: &AuthContext,
    action: &str,
    resource_ids: &[Uuid],
) -> Result<(), ApiError> {
    if resource_ids.is_empty() {
        return require_action(state, context, action).await;
    }
    for resource_id in resource_ids {
        match auth::authorize(&state.db, context, action, Some(*resource_id)).await {
            Ok(true) => {}
            Ok(false) => {
                return Err(ApiError(StatusCode::FORBIDDEN, "permission denied".into()));
            }
            Err(database_error) => {
                error!(%database_error, %action, %resource_id, "WorkPlan Resource Policy evaluation failed");
                return Err(ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "could not evaluate Policy".into(),
                ));
            }
        }
    }
    Ok(())
}

async fn require_work_plan_action(
    state: &WorkPlansState,
    context: &AuthContext,
    action: &str,
    work_plan_id: Uuid,
) -> Result<(), ApiError> {
    let resource_ids =
        workplans::list_resource_target_ids(&state.db, context.tenant_id, work_plan_id)
            .await
            .map_err(workplan_api_error)?;
    require_action_for_resources(state, context, action, &resource_ids).await
}

async fn require_task_action(
    state: &WorkPlansState,
    context: &AuthContext,
    action: &str,
    task_id: Uuid,
) -> Result<(), ApiError> {
    let task = workplans::get_task(&state.db, context.tenant_id, task_id)
        .await
        .map_err(workplan_api_error)?;
    require_work_plan_action(state, context, action, task.work_plan_id).await
}

async fn require_skip_request_action(
    state: &WorkPlansState,
    context: &AuthContext,
    action: &str,
    request_id: Uuid,
) -> Result<(), ApiError> {
    let request = workplans::get_skip_request(&state.db, context.tenant_id, request_id)
        .await
        .map_err(workplan_api_error)?;
    require_work_plan_action(state, context, action, request.work_plan_id).await
}

fn workplan_api_error(error: WorkPlanError) -> ApiError {
    match error {
        WorkPlanError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        WorkPlanError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "WorkPlan or Task not found in this Tenant".into(),
        ),
        WorkPlanError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        WorkPlanError::Database(error) => database_api_error(error),
        WorkPlanError::Reconciliation(error) => ApiError(StatusCode::CONFLICT, error.to_string()),
    }
}

fn workplan_job_api_error(error: WorkPlanJobError) -> ApiError {
    match error {
        WorkPlanJobError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        WorkPlanJobError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "WorkPlan Task Job not found in this Tenant".into(),
        ),
        WorkPlanJobError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        WorkPlanJobError::PermissionDenied => {
            ApiError(StatusCode::FORBIDDEN, "permission denied".into())
        }
        WorkPlanJobError::Database(error) => database_api_error(error),
        WorkPlanJobError::Job(error) => job_api_error(error),
        WorkPlanJobError::Reconciliation(error) => match error {
            crate::reconciliation_execution::ReconciliationExecutionError::Invalid(message) => {
                ApiError(StatusCode::BAD_REQUEST, message.into())
            }
            crate::reconciliation_execution::ReconciliationExecutionError::NotFound => ApiError(
                StatusCode::NOT_FOUND,
                "Reconciliation Task binding not found".into(),
            ),
            crate::reconciliation_execution::ReconciliationExecutionError::Conflict(message) => {
                ApiError(StatusCode::CONFLICT, message.into())
            }
            crate::reconciliation_execution::ReconciliationExecutionError::PermissionDenied => {
                ApiError(StatusCode::FORBIDDEN, "permission denied".into())
            }
            crate::reconciliation_execution::ReconciliationExecutionError::Database(error) => {
                database_api_error(error)
            }
            crate::reconciliation_execution::ReconciliationExecutionError::Jobs(error) => {
                job_api_error(error)
            }
            crate::reconciliation_execution::ReconciliationExecutionError::Reconciliation(
                error,
            ) => ApiError(StatusCode::CONFLICT, error.to_string()),
            crate::reconciliation_execution::ReconciliationExecutionError::Operations(error) => {
                ApiError(StatusCode::CONFLICT, error.to_string())
            }
        },
    }
}

fn job_api_error(error: jobs::JobsError) -> ApiError {
    match error {
        jobs::JobsError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        jobs::JobsError::NotFound => ApiError(StatusCode::NOT_FOUND, "Job not found".into()),
        jobs::JobsError::PermissionDenied => {
            ApiError(StatusCode::FORBIDDEN, "permission denied".into())
        }
        jobs::JobsError::ResourceProtected(resource_id, reason) => ApiError(
            StatusCode::CONFLICT,
            format!("Resource {resource_id} is protected: {reason}"),
        ),
        jobs::JobsError::LeaseLost
        | jobs::JobsError::IdempotencyConflict
        | jobs::JobsError::EventKeyConflict => ApiError(StatusCode::CONFLICT, error.to_string()),
        jobs::JobsError::Database(error) => database_api_error(error),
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
    error!(%error, "WorkPlan database operation failed");
    ApiError(status, "WorkPlan operation failed".into())
}

fn protection_api_error(error: OperationsError) -> ApiError {
    match error {
        OperationsError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
        OperationsError::NotFound => ApiError(
            StatusCode::NOT_FOUND,
            "Protection Request not found in this Tenant or WorkPlan".into(),
        ),
        OperationsError::PermissionDenied => {
            ApiError(StatusCode::FORBIDDEN, "permission denied".into())
        }
        OperationsError::Conflict(message) => ApiError(StatusCode::CONFLICT, message.into()),
        OperationsError::Protected(resource_id, reason) => ApiError(
            StatusCode::CONFLICT,
            format!("Resource {resource_id} is protected: {reason}"),
        ),
        OperationsError::MissingCapability(capability) => ApiError(
            StatusCode::CONFLICT,
            format!("required capability is unavailable: {capability}"),
        ),
        OperationsError::Adapter(error) => ApiError(StatusCode::BAD_GATEWAY, error.to_string()),
        OperationsError::Database(error) => database_api_error(error),
    }
}

async fn list_work_plan_protection_requests(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:read", work_plan_id).await?;
    let items = protection::list_work_plan_requests(&state.db, context.tenant_id, work_plan_id)
        .await
        .map_err(database_api_error)?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn create_work_plan_protection_request(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<CreateWorkPlanProtection>,
) -> Result<(StatusCode, Json<protection::ProtectionRequestSummary>), ApiError> {
    require_work_plan_action(&state, &context, "workplans:protection", work_plan_id).await?;
    require_action_for_resources(&state, &context, "operations:protect", &[input.resource_id])
        .await?;
    let item = protection::create_work_plan_request(&state.db, &context, work_plan_id, input)
        .await
        .map_err(protection_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn activate_work_plan_protection_request(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((work_plan_id, request_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<protection::ProtectionRequestSummary>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:protection", work_plan_id).await?;
    let request =
        protection::get_work_plan_request(&state.db, context.tenant_id, work_plan_id, request_id)
            .await
            .map_err(database_api_error)?
            .ok_or_else(|| {
                ApiError(
                    StatusCode::NOT_FOUND,
                    "Protection Request not found in this WorkPlan".into(),
                )
            })?;
    require_action_for_resources(
        &state,
        &context,
        "operations:protect",
        &[request.resource_id],
    )
    .await?;
    protection::activate_work_plan_request(&state.db, &context, work_plan_id, request_id)
        .await
        .map(Json)
        .map_err(protection_api_error)
}

async fn release_work_plan_protection_request(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((work_plan_id, request_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<ReleaseRequest>,
) -> Result<StatusCode, ApiError> {
    require_work_plan_action(&state, &context, "workplans:protection", work_plan_id).await?;
    let request =
        protection::get_work_plan_request(&state.db, context.tenant_id, work_plan_id, request_id)
            .await
            .map_err(database_api_error)?
            .ok_or_else(|| {
                ApiError(
                    StatusCode::NOT_FOUND,
                    "Protection Request not found in this WorkPlan".into(),
                )
            })?;
    require_action_for_resources(
        &state,
        &context,
        "operations:protect",
        &[request.resource_id],
    )
    .await?;
    let changed = protection::release_work_plan_request(
        &state.db,
        &context,
        work_plan_id,
        request_id,
        input.reason,
    )
    .await
    .map_err(protection_api_error)?;
    if !changed {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "Protection Request is already closed or expired".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn close_out_work_plan_protection_requests(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<CloseOutWorkPlanProtections>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:protection", work_plan_id).await?;
    let resource_ids = protection::list_work_plan_protection_resource_ids(
        &state.db,
        context.tenant_id,
        work_plan_id,
    )
    .await
    .map_err(database_api_error)?;
    require_action_for_resources(&state, &context, "operations:protect", &resource_ids).await?;
    let count = protection::close_out_work_plan_requests(&state.db, &context, work_plan_id, input)
        .await
        .map_err(protection_api_error)?;
    Ok(Json(serde_json::json!({"closed_out": count})))
}

fn parse_page(query: &ListQuery) -> Result<(u64, u64), ApiError> {
    let limit = query.limit.unwrap_or(100);
    let offset = query.offset.unwrap_or(0);
    if !(1..=500).contains(&limit) || offset < 0 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be 1..500 and offset must be non-negative".into(),
        ));
    }
    Ok((limit as u64, offset as u64))
}

async fn list_work_plans(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_action(&state, &context, "workplans:read").await?;
    let (limit, offset) = parse_page(&query)?;
    let items = workplans::list_work_plans(
        &state.db,
        context.tenant_id,
        query.status.as_deref(),
        limit,
        offset,
    )
    .await
    .map_err(workplan_api_error)?;
    Ok(Json(
        serde_json::json!({"items":items,"limit":limit,"offset":offset}),
    ))
}

async fn create_work_plan(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Json(input): Json<CreateWorkPlan>,
) -> Result<(StatusCode, Json<WorkPlan>), ApiError> {
    require_action(&state, &context, "workplans:write").await?;
    let item = workplans::create_work_plan(&state.db, &context, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_work_plan(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<WorkPlanDetails>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:read", work_plan_id).await?;
    let (limit, offset) = parse_page(&query)?;
    workplans::get_work_plan(&state.db, context.tenant_id, work_plan_id, limit, offset)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn update_work_plan(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<UpdateWorkPlan>,
) -> Result<Json<WorkPlan>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:write", work_plan_id).await?;
    workplans::update_work_plan(&state.db, &context, work_plan_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn transition(
    state: &WorkPlansState,
    context: &AuthContext,
    work_plan_id: Uuid,
    action: &'static str,
    input: ExpectedVersion,
) -> Result<Json<WorkPlan>, ApiError> {
    let policy_action = match action {
        "plan" => "workplans:plan",
        "start" => "workplans:start",
        "suspend" => "workplans:suspend",
        "resume" => "workplans:resume",
        "fail" => "workplans:fail",
        "cancel" => "workplans:cancel",
        _ => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "unknown WorkPlan command".into(),
            ));
        }
    };
    require_work_plan_action(state, context, policy_action, work_plan_id).await?;
    workplans::transition_work_plan(
        &state.db,
        context,
        work_plan_id,
        input.expected_version,
        action,
        input.reason,
    )
    .await
    .map(Json)
    .map_err(workplan_api_error)
}

macro_rules! transition_handler {
    ($name:ident,$action:literal) => {
        async fn $name(
            State(state): State<WorkPlansState>,
            Extension(context): Extension<AuthContext>,
            Path(id): Path<Uuid>,
            Json(input): Json<ExpectedVersion>,
        ) -> Result<Json<WorkPlan>, ApiError> {
            transition(&state, &context, id, $action, input).await
        }
    };
}
transition_handler!(plan_work_plan, "plan");
transition_handler!(start_work_plan, "start");
transition_handler!(suspend_work_plan, "suspend");
transition_handler!(resume_work_plan, "resume");
transition_handler!(fail_work_plan, "fail");
transition_handler!(cancel_work_plan, "cancel");

async fn complete_work_plan(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<CompleteWorkPlan>,
) -> Result<Json<WorkPlan>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:complete", work_plan_id).await?;
    workplans::complete_work_plan(&state.db, &context, work_plan_id, input, None, None)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn complete_work_plan_override(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<CompleteWorkPlanOverride>,
) -> Result<Json<WorkPlan>, ApiError> {
    require_work_plan_action(
        &state,
        &context,
        "workplans:complete_override",
        work_plan_id,
    )
    .await?;
    let base = CompleteWorkPlan {
        expected_version: input.expected_version,
        result_summary: input.result_summary,
        completion_notes: input.completion_notes,
    };
    workplans::complete_work_plan(
        &state.db,
        &context,
        work_plan_id,
        base,
        Some(input.task_ids),
        Some(input.reason),
    )
    .await
    .map(Json)
    .map_err(workplan_api_error)
}

async fn grant_completion_exceptions(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<GrantCompletionExceptions>,
) -> Result<Json<WorkPlan>, ApiError> {
    require_work_plan_action(
        &state,
        &context,
        "workplans:complete_override",
        work_plan_id,
    )
    .await?;
    workplans::grant_completion_exceptions(&state.db, &context, work_plan_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn assign_work_plan(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<AssignWorkPlan>,
) -> Result<(StatusCode, Json<WorkPlanAssignment>), ApiError> {
    require_work_plan_action(&state, &context, "workplans:assign", work_plan_id).await?;
    let item = workplans::assign_work_plan(&state.db, &context, work_plan_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn add_resource_target(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<AddResourceTarget>,
) -> Result<(StatusCode, Json<WorkPlanTarget>), ApiError> {
    let mut resource_ids =
        workplans::list_resource_target_ids(&state.db, context.tenant_id, work_plan_id)
            .await
            .map_err(workplan_api_error)?;
    resource_ids.push(input.resource_id);
    resource_ids.sort_unstable();
    resource_ids.dedup();
    require_action_for_resources(&state, &context, "workplans:write", &resource_ids).await?;
    let item = workplans::add_resource_target(&state.db, &context, work_plan_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn list_tasks(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:read", work_plan_id).await?;
    let (limit, offset) = parse_page(&query)?;
    let items =
        workplans::list_task_details(&state.db, context.tenant_id, work_plan_id, limit, offset)
            .await
            .map_err(workplan_api_error)?;
    Ok(Json(
        serde_json::json!({"items":items,"limit":limit,"offset":offset}),
    ))
}

async fn create_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<CreateTask>,
) -> Result<(StatusCode, Json<WorkPlanTask>), ApiError> {
    require_work_plan_action(&state, &context, "workplans:write", work_plan_id).await?;
    let item = workplans::create_task(&state.db, &context, work_plan_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn get_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
) -> Result<Json<WorkPlanTaskDetails>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    workplans::get_task_details(&state.db, context.tenant_id, task_id)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn update_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<UpdateTask>,
) -> Result<Json<WorkPlanTask>, ApiError> {
    require_task_action(&state, &context, "workplans:write", task_id).await?;
    workplans::update_task(&state.db, &context, task_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn add_task_dependency(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<AddTaskDependency>,
) -> Result<StatusCode, ApiError> {
    require_task_action(&state, &context, "workplans:write", task_id).await?;
    let task = workplans::get_task(&state.db, context.tenant_id, task_id)
        .await
        .map_err(workplan_api_error)?;
    workplans::add_task_dependency(&state.db, &context, task.work_plan_id, task_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_task_jobs(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    require_task_action(&state, &context, "jobs:read", task_id).await?;
    let items = workplan_jobs::list_task_jobs(&state.db, context.tenant_id, task_id)
        .await
        .map_err(workplan_job_api_error)?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn enqueue_task_job(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<(StatusCode, Json<workplan_jobs::TaskJobExecution>), ApiError> {
    require_task_action(&state, &context, "workplans:task_start", task_id).await?;
    require_task_action(&state, &context, "jobs:execute", task_id).await?;
    let item = workplan_jobs::enqueue_task_job(
        &state.db,
        &context,
        task_id,
        input.expected_version,
        input.reason.as_deref(),
        false,
        &state.job_registry,
    )
    .await
    .map_err(workplan_job_api_error)?;
    Ok((StatusCode::ACCEPTED, Json(item)))
}

async fn retry_task_job(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<(StatusCode, Json<workplan_jobs::TaskJobExecution>), ApiError> {
    require_task_action(&state, &context, "workplans:task_start", task_id).await?;
    require_task_action(&state, &context, "jobs:retry", task_id).await?;
    let item = workplan_jobs::enqueue_task_job(
        &state.db,
        &context,
        task_id,
        input.expected_version,
        input.reason.as_deref(),
        true,
        &state.job_registry,
    )
    .await
    .map_err(workplan_job_api_error)?;
    Ok((StatusCode::ACCEPTED, Json(item)))
}

async fn list_task_job_attempts(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, job_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    require_task_action(&state, &context, "jobs:read", task_id).await?;
    let items =
        workplan_jobs::list_task_job_attempts(&state.db, context.tenant_id, task_id, job_id)
            .await
            .map_err(workplan_job_api_error)?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn list_task_job_events(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, job_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    require_task_action(&state, &context, "jobs:read", task_id).await?;
    let items = workplan_jobs::list_task_job_events(&state.db, context.tenant_id, task_id, job_id)
        .await
        .map_err(workplan_job_api_error)?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn list_task_job_resolutions(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, job_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    require_task_action(&state, &context, "jobs:read", task_id).await?;
    let items =
        workplan_jobs::list_task_job_resolutions(&state.db, context.tenant_id, task_id, job_id)
            .await
            .map_err(workplan_job_api_error)?;
    Ok(Json(serde_json::json!({"items": items})))
}

async fn cancel_task_job(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, job_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<CancelTaskJobInput>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "jobs:cancel", task_id).await?;
    let outcome =
        workplan_jobs::cancel_task_job(&state.db, &context, task_id, job_id, &input.reason)
            .await
            .map_err(workplan_job_api_error)?;
    let name = match outcome {
        jobs::CancellationOutcome::CancelledBeforeStart => "cancelled_before_start",
        jobs::CancellationOutcome::Requested => "requested",
        jobs::CancellationOutcome::AlreadyRequested => "already_requested",
        jobs::CancellationOutcome::IndeterminateRequiresResolution => {
            "indeterminate_requires_resolution"
        }
        jobs::CancellationOutcome::AlreadyFinished => "already_finished",
    };
    Ok(Json(serde_json::json!({"outcome": name})))
}

async fn resolve_task_job(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, job_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<ResolveTaskJobInput>,
) -> Result<Json<jobs::JobRecord>, ApiError> {
    require_task_action(&state, &context, "jobs:resolve", task_id).await?;
    let decision = match input.decision {
        ResolveTaskJobDecision::ConfirmSucceeded { result } => {
            IndeterminateDecision::ConfirmSucceeded { result }
        }
        ResolveTaskJobDecision::ConfirmNotApplied => IndeterminateDecision::ConfirmNotApplied,
        ResolveTaskJobDecision::AuthorizeReplay {
            acknowledge_duplicate_side_effect_risk,
        } => IndeterminateDecision::AuthorizeReplay {
            acknowledge_duplicate_side_effect_risk,
        },
        ResolveTaskJobDecision::ConfirmFailed { code, message } => {
            IndeterminateDecision::ConfirmFailed { code, message }
        }
    };
    let item = workplan_jobs::resolve_task_job(
        &state.db,
        &context,
        task_id,
        job_id,
        ResolveIndeterminateJob {
            actor_principal_id: context.principal_id,
            rationale: input.rationale,
            evidence: input.evidence,
            decision,
        },
    )
    .await
    .map_err(workplan_job_api_error)?;
    Ok(Json(item))
}

async fn start_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<(StatusCode, Json<TaskAttempt>), ApiError> {
    require_task_action(&state, &context, "workplans:task_start", task_id).await?;
    let item = workplans::start_task(&state.db, &context, task_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn complete_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<CompleteTask>,
) -> Result<Json<WorkPlanTask>, ApiError> {
    require_task_action(&state, &context, "workplans:task_complete", task_id).await?;
    workplans::complete_task(&state.db, &context, task_id, input, false)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn verify_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<CompleteTask>,
) -> Result<Json<WorkPlanTask>, ApiError> {
    require_task_action(&state, &context, "workplans:task_verify", task_id).await?;
    workplans::complete_task(&state.db, &context, task_id, input, true)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn skip_optional_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<SkipTask>,
) -> Result<Json<WorkPlanTask>, ApiError> {
    require_task_action(&state, &context, "workplans:task_skip", task_id).await?;
    workplans::skip_optional_task(&state.db, &context, task_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn request_required_task_skip(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<SkipTask>,
) -> Result<(StatusCode, Json<TaskSkipRequest>), ApiError> {
    require_task_action(&state, &context, "workplans:task_skip_required", task_id).await?;
    let item = workplans::request_required_task_skip(&state.db, &context, task_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn decide_required_task_skip(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(request_id): Path<Uuid>,
    Json(input): Json<DecideSkip>,
) -> Result<(StatusCode, Json<TaskSkipDecision>), ApiError> {
    require_skip_request_action(
        &state,
        &context,
        "workplans:task_skip_required_approve",
        request_id,
    )
    .await?;
    let item = workplans::decide_required_task_skip(&state.db, &context, request_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn reopen_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<ExpectedVersion>,
) -> Result<Json<WorkPlanTask>, ApiError> {
    require_task_action(&state, &context, "workplans:task_reopen", task_id).await?;
    workplans::reopen_task(&state.db, &context, task_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn resolve_task(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Json(input): Json<ResolveTask>,
) -> Result<Json<WorkPlanTask>, ApiError> {
    require_task_action(&state, &context, "workplans:task_resolve", task_id).await?;
    workplans::resolve_task(&state.db, &context, task_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}

async fn list_attempts(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(task_id): Path<Uuid>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    let (limit, offset) = parse_page(&query)?;
    let items = workplans::list_attempts(&state.db, context.tenant_id, task_id, limit, offset)
        .await
        .map_err(workplan_api_error)?;
    Ok(Json(
        serde_json::json!({"items":items,"limit":limit,"offset":offset}),
    ))
}

async fn add_evidence(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, attempt_id)): Path<(Uuid, Uuid)>,
    Json(input): Json<AddEvidence>,
) -> Result<(StatusCode, Json<TaskEvidence>), ApiError> {
    require_task_action(&state, &context, "workplans:write", task_id).await?;
    let item = workplans::add_evidence(&state.db, &context, task_id, attempt_id, input)
        .await
        .map_err(workplan_api_error)?;
    Ok((StatusCode::CREATED, Json(item)))
}

async fn list_evidence(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path((task_id, attempt_id)): Path<(Uuid, Uuid)>,
    Query(query): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_task_action(&state, &context, "workplans:read", task_id).await?;
    let (limit, offset) = parse_page(&query)?;
    let items = workplans::list_evidence(
        &state.db,
        context.tenant_id,
        task_id,
        attempt_id,
        limit,
        offset,
    )
    .await
    .map_err(workplan_api_error)?;
    Ok(Json(
        serde_json::json!({"items":items,"limit":limit,"offset":offset}),
    ))
}

async fn set_manual_progress(
    State(state): State<WorkPlansState>,
    Extension(context): Extension<AuthContext>,
    Path(work_plan_id): Path<Uuid>,
    Json(input): Json<SetManualProgress>,
) -> Result<Json<WorkPlan>, ApiError> {
    require_work_plan_action(&state, &context, "workplans:progress", work_plan_id).await?;
    workplans::set_manual_progress(&state.db, &context, work_plan_id, input)
        .await
        .map(Json)
        .map_err(workplan_api_error)
}
