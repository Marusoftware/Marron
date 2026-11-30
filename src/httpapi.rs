use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use tokio::time::timeout;
use tower_http::{limit::RequestBodyLimitLayer, trace::TraceLayer};
use tracing::error;

use crate::{
    relations::{self, CreateError, CreateRelation, Relation},
    resources::{self, CreateResource, Resource},
};

#[derive(Clone)]
struct AppState {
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
struct ListQuery {
    limit: Option<i64>,
}

#[derive(Serialize)]
struct ResourceList {
    items: Vec<Resource>,
}

#[derive(Serialize)]
struct RelationList {
    items: Vec<Relation>,
}

pub fn router(db: DatabaseConnection) -> Router {
    Router::new()
        .route("/healthz", get(liveness))
        .route("/readyz", get(readiness))
        .route(
            "/api/v1/resources",
            get(list_resources).post(create_resource),
        )
        .route(
            "/api/v1/relations",
            get(list_relations).post(create_relation),
        )
        .layer(RequestBodyLimitLayer::new(1024 * 1024))
        .layer(TraceLayer::new_for_http())
        .with_state(AppState { db })
}

async fn liveness() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn readiness(State(state): State<AppState>) -> Result<Json<serde_json::Value>, ApiError> {
    let check = timeout(Duration::from_secs(2), state.db.ping()).await;

    match check {
        Ok(Ok(())) => Ok(Json(serde_json::json!({"status": "ready"}))),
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

    let items = resources::list(&state.db, limit as u64)
        .await
        .map_err(|error| {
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
    let created = resources::create(&state.db, input).await.map_err(|error| {
        error!(%error, "create resource failed");
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not create resource".into(),
        )
    })?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn list_relations(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<RelationList>, ApiError> {
    let limit = query.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be between 1 and 500".into(),
        ));
    }

    let items = relations::list(&state.db, limit as u64)
        .await
        .map_err(|error| {
            error!(%error, "list relations failed");
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not list relations".into(),
            )
        })?;
    Ok(Json(RelationList { items }))
}

async fn create_relation(
    State(state): State<AppState>,
    Json(input): Json<CreateRelation>,
) -> Result<(StatusCode, Json<Relation>), ApiError> {
    let created = relations::create(&state.db, input)
        .await
        .map_err(|error| match error {
            CreateError::Invalid(message) => ApiError(StatusCode::BAD_REQUEST, message.into()),
            CreateError::MissingResource => ApiError(
                StatusCode::NOT_FOUND,
                "source or target resource not found".into(),
            ),
            CreateError::Duplicate => {
                ApiError(StatusCode::CONFLICT, "relation already exists".into())
            }
            CreateError::Database(error) => {
                error!(%error, "create relation failed");
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "could not create relation".into(),
                )
            }
        })?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use sea_orm::{DatabaseBackend, MockDatabase};
    use tower::ServiceExt;

    use super::router;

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

    #[tokio::test]
    async fn relation_rejects_self_link() {
        let id = uuid::Uuid::new_v4();
        let body = serde_json::json!({
            "source_resource_id": id,
            "target_resource_id": id,
            "kind": "depends_on",
            "plane": "logical"
        });
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/relations")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
