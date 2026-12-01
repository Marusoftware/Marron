//! Optional observer-only Jam enrollment and lifecycle.

use chrono::{DateTime, Duration, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, sea_query::Expr,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    auth::{self, SessionResponse},
    entities::{bearer_session, jam_agent, jam_enrollment_token, principal},
};

const DEFAULT_ENROLLMENT_TTL_SECONDS: i64 = 900;
const MAX_ENROLLMENT_TTL_SECONDS: i64 = 86_400;
const MAX_CAPABILITIES_BYTES: usize = 32 * 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateEnrollment {
    pub name: String,
    pub ttl_seconds: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrollRequest {
    pub enrollment_token: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateCapabilities {
    pub capabilities: Value,
    pub capability_version: String,
}

#[derive(Debug, Serialize)]
pub struct EnrollmentResponse {
    pub id: Uuid,
    pub enrollment_token: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct EnrolledAgent {
    pub session: SessionResponse,
    pub observer_only: bool,
}

#[derive(Debug, Serialize)]
pub struct Agent {
    pub principal_id: Uuid,
    pub name: String,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub capabilities: Value,
    pub capability_version: String,
    pub created_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub enum JamError {
    Invalid(&'static str),
    InvalidEnrollment,
    Database(DbErr),
}

impl From<DbErr> for JamError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<auth::AuthError> for JamError {
    fn from(error: auth::AuthError) -> Self {
        match error {
            auth::AuthError::Database(database_error) => Self::Database(database_error),
            auth::AuthError::InvalidInput(message) => Self::Invalid(message),
            auth::AuthError::AlreadyExists => Self::Invalid("username already exists"),
            auth::AuthError::PasswordHash => Self::Invalid("could not create Jam session"),
        }
    }
}

impl From<jam_agent::Model> for Agent {
    fn from(model: jam_agent::Model) -> Self {
        Self {
            principal_id: model.principal_id,
            name: model.name,
            last_seen_at: model.last_seen_at,
            capabilities: model.capabilities,
            capability_version: model.capability_version,
            created_at: model.created_at,
            revoked_at: model.revoked_at,
        }
    }
}

pub async fn create_enrollment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    created_by: Uuid,
    input: CreateEnrollment,
) -> Result<EnrollmentResponse, JamError> {
    let name = validate_name(input.name)?;
    let ttl = input.ttl_seconds.unwrap_or(DEFAULT_ENROLLMENT_TTL_SECONDS);
    if !(60..=MAX_ENROLLMENT_TTL_SECONDS).contains(&ttl) {
        return Err(JamError::Invalid(
            "ttl_seconds must be between 60 and 86400",
        ));
    }
    let now = Utc::now();
    let expires_at = now + Duration::seconds(ttl);
    let id = Uuid::new_v4();
    let token = auth::generate_secret("mre_");
    jam_enrollment_token::ActiveModel {
        id: Set(id),
        tenant_id: Set(tenant_id),
        token_hash: Set(auth::digest_secret(&token)),
        agent_name: Set(name),
        created_by_principal_id: Set(created_by),
        expires_at: Set(expires_at),
        consumed_at: Set(None),
        revoked_at: Set(None),
        created_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(EnrollmentResponse {
        id,
        enrollment_token: token,
        expires_at,
    })
}

pub async fn enroll(
    db: &impl ConnectionTrait,
    input: EnrollRequest,
) -> Result<EnrolledAgent, JamError> {
    if !auth::has_secret_shape(&input.enrollment_token, "mre_") {
        return Err(JamError::InvalidEnrollment);
    }
    let token_hash = auth::digest_secret(&input.enrollment_token);
    let now = Utc::now();
    let consumed = jam_enrollment_token::Entity::update_many()
        .col_expr(jam_enrollment_token::Column::ConsumedAt, Expr::value(now))
        .filter(jam_enrollment_token::Column::TokenHash.eq(token_hash.clone()))
        .filter(jam_enrollment_token::Column::ConsumedAt.is_null())
        .filter(jam_enrollment_token::Column::RevokedAt.is_null())
        .filter(jam_enrollment_token::Column::ExpiresAt.gt(now))
        .exec(db)
        .await?;
    if consumed.rows_affected != 1 {
        return Err(JamError::InvalidEnrollment);
    }
    let enrollment = jam_enrollment_token::Entity::find()
        .filter(jam_enrollment_token::Column::TokenHash.eq(token_hash))
        .one(db)
        .await?
        .ok_or(JamError::InvalidEnrollment)?;

    let principal_id = Uuid::new_v4();
    principal::ActiveModel {
        id: Set(principal_id),
        tenant_id: Set(enrollment.tenant_id),
        kind: Set("jam".into()),
        is_system_admin: Set(false),
        created_at: Set(now),
    }
    .insert(db)
    .await?;
    let agent = jam_agent::ActiveModel {
        principal_id: Set(principal_id),
        tenant_id: Set(enrollment.tenant_id),
        name: Set(enrollment.agent_name.clone()),
        last_seen_at: Set(Some(now)),
        capabilities: Set(serde_json::json!({})),
        capability_version: Set("1".into()),
        created_at: Set(now),
        updated_at: Set(now),
        revoked_at: Set(None),
    }
    .insert(db)
    .await?;
    let principal = principal::Model {
        id: principal_id,
        tenant_id: enrollment.tenant_id,
        kind: "jam".into(),
        is_system_admin: false,
        created_at: now,
    };
    let session = auth::issue_session(db, &principal).await?;
    auth::append_audit(
        db,
        enrollment.tenant_id,
        Some(principal_id),
        None,
        "jam.enrolled",
        serde_json::json!({ "agent_name": agent.name, "enrollment_id": enrollment.id, "created_by": enrollment.created_by_principal_id }),
    )
    .await?;
    Ok(EnrolledAgent {
        session,
        observer_only: true,
    })
}

pub async fn heartbeat(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
) -> Result<bool, DbErr> {
    let now = Utc::now();
    let result = jam_agent::Entity::update_many()
        .col_expr(jam_agent::Column::LastSeenAt, Expr::value(now))
        .col_expr(jam_agent::Column::UpdatedAt, Expr::value(now))
        .filter(jam_agent::Column::TenantId.eq(tenant_id))
        .filter(jam_agent::Column::PrincipalId.eq(principal_id))
        .filter(jam_agent::Column::RevokedAt.is_null())
        .exec(db)
        .await?;
    Ok(result.rows_affected == 1)
}

pub async fn update_capabilities(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: UpdateCapabilities,
) -> Result<Option<Agent>, JamError> {
    let version = input.capability_version.trim();
    if version.is_empty() || version.len() > 100 {
        return Err(JamError::Invalid(
            "capability_version is required (up to 100 bytes)",
        ));
    }
    if !input.capabilities.is_object() {
        return Err(JamError::Invalid("capabilities must be a JSON object"));
    }
    if serde_json::to_vec(&input.capabilities)
        .map_or(true, |value| value.len() > MAX_CAPABILITIES_BYTES)
    {
        return Err(JamError::Invalid(
            "capabilities must be at most 32768 bytes",
        ));
    }
    let Some(model) = jam_agent::Entity::find_by_id(principal_id)
        .filter(jam_agent::Column::TenantId.eq(tenant_id))
        .filter(jam_agent::Column::RevokedAt.is_null())
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let mut active: jam_agent::ActiveModel = model.into();
    active.capabilities = Set(input.capabilities);
    active.capability_version = Set(version.into());
    active.updated_at = Set(Utc::now());
    Ok(Some(active.update(db).await?.into()))
}

pub async fn list_agents(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Agent>, DbErr> {
    let models = jam_agent::Entity::find()
        .filter(jam_agent::Column::TenantId.eq(tenant_id))
        .order_by_desc(jam_agent::Column::CreatedAt)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn revoke_agent(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
) -> Result<bool, DbErr> {
    let now = Utc::now();
    let agent_result = jam_agent::Entity::update_many()
        .col_expr(jam_agent::Column::RevokedAt, Expr::value(now))
        .col_expr(jam_agent::Column::UpdatedAt, Expr::value(now))
        .filter(jam_agent::Column::TenantId.eq(tenant_id))
        .filter(jam_agent::Column::PrincipalId.eq(principal_id))
        .filter(jam_agent::Column::RevokedAt.is_null())
        .exec(db)
        .await?;
    if agent_result.rows_affected == 0 {
        return Ok(false);
    }
    bearer_session::Entity::update_many()
        .col_expr(bearer_session::Column::RevokedAt, Expr::value(now))
        .filter(bearer_session::Column::PrincipalId.eq(principal_id))
        .filter(bearer_session::Column::RevokedAt.is_null())
        .exec(db)
        .await?;
    Ok(true)
}

pub async fn revoke_enrollment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    enrollment_id: Uuid,
) -> Result<bool, DbErr> {
    let now = Utc::now();
    let result = jam_enrollment_token::Entity::update_many()
        .col_expr(jam_enrollment_token::Column::RevokedAt, Expr::value(now))
        .filter(jam_enrollment_token::Column::TenantId.eq(tenant_id))
        .filter(jam_enrollment_token::Column::Id.eq(enrollment_id))
        .filter(jam_enrollment_token::Column::ConsumedAt.is_null())
        .filter(jam_enrollment_token::Column::RevokedAt.is_null())
        .exec(db)
        .await?;
    Ok(result.rows_affected == 1)
}

fn validate_name(name: String) -> Result<String, JamError> {
    let name = name.trim().to_owned();
    if name.is_empty() || name.chars().count() > 255 {
        return Err(JamError::Invalid("name is required (up to 255 characters)"));
    }
    Ok(name)
}
