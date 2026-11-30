use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::time::timeout;
use tower_http::{limit::RequestBodyLimitLayer, trace::TraceLayer};
use tracing::error;

use crate::resources::{self, CreateResource, Resource};

#[derive(Clone)]
struct AppState {
    pool: PgPool,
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

#[derive(Serialize)]
struct ResourceList {
    items: Vec<Resource>,
}

pub fn router(pool: PgPool) -> Router {
    Router::new()
        .route("/healthz", get(liveness))
        .route("/readyz", get(readiness))
        .route(
            "/api/v1/resources",
            get(list_resources).post(create_resource),
        )
        .layer(RequestBodyLimitLayer::new(1024 * 1024))
        .layer(TraceLayer::new_for_http())
        .with_state(AppState { pool })
}

async fn liveness() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn readiness(State(state): State<AppState>) -> Result<Json<serde_json::Value>, ApiError> {
    let check = timeout(
        Duration::from_secs(2),
        sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&state.pool),
    )
    .await;

    match check {
        Ok(Ok(_)) => Ok(Json(serde_json::json!({"status": "ready"}))),
        Ok(Err(error)) => {
            error!(%error, "database readiness check failed");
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

async fn list_resources(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ResourceList>, ApiError> {
    let limit = query.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be between 1 and 500".into(),
        ));
    }

    let items = resources::list(&state.pool, limit).await.map_err(|error| {
        error!(%error, "list resources failed");
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not list resources".into(),
        )
    })?;
    Ok(Json(ResourceList { items }))
}

async fn create_resource(
    State(state): State<AppState>,
    Json(input): Json<CreateResource>,
) -> Result<(StatusCode, Json<Resource>), ApiError> {
    let input = resources::validate(input)
        .map_err(|message| ApiError(StatusCode::BAD_REQUEST, message.into()))?;
    let created = resources::create(&state.pool, input)
        .await
        .map_err(|error| {
            error!(%error, "create resource failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not create resource".into(),
            )
        })?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use sqlx::postgres::PgPoolOptions;
    use tower::ServiceExt;

    use super::router;

    fn test_router() -> axum::Router {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://marron:marron@127.0.0.1:1/marron")
            .expect("lazy pool config should parse");
        router(pool)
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
    async fn list_rejects_out_of_range_limit() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/resources?limit=501")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn create_rejects_unknown_fields() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/resources")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"kind":"server","name":"host-01","lifecycle":"managed"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }
}
